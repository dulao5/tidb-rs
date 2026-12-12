//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec.go
//!
//! Statement clock, `SYSDATE`, UTC clock, and TiDB TSO / bounded staleness functions
//! (block D08.7, slice `TIME8` of `specs/D08.7-time-funcs/spec.md`):
//!
//! - `nowFunctionClass` (`NOW`, `CURRENT_TIMESTAMP`, `LOCALTIME`, `LOCALTIMESTAMP`) /
//!   `builtinNowWithArgSig`, `builtinNowWithoutArgSig`
//! - `currentDateFunctionClass` (`CURDATE`, `CURRENT_DATE`) / `builtinCurrentDateSig`
//! - `currentTimeFunctionClass` (`CURTIME`, `CURRENT_TIME`) /
//!   `builtinCurrentTime0ArgSig`, `builtinCurrentTime1ArgSig`
//! - `utcDateFunctionClass` / `builtinUTCDateSig`
//! - `utcTimeFunctionClass` / `builtinUTCTimeWithArgSig`, `builtinUTCTimeWithoutArgSig`
//! - `utcTimestampFunctionClass` / `builtinUTCTimestampWithArgSig`, `builtinUTCTimestampWithoutArgSig`
//! - `sysDateFunctionClass` / `builtinSysDateWithFspSig`, `builtinSysDateWithoutFspSig`
//! - `tidbParseTsoFunctionClass` / `builtinTidbParseTsoSig`
//! - `tidbParseTsoLogicalFunctionClass` / `builtinTidbParseTsoLogicalSig`
//! - `tidbBoundedStalenessFunctionClass` / `builtinTiDBBoundedStalenessSig`
//! - `tidbCurrentTsoFunctionClass` / `builtinTiDBCurrentTsoSig`
//! - Free helpers: `GetStmtTimestamp`, `evalNowWithFsp`, `evalUTCTimestampWithFsp`,
//!   `GetStmtMinSafeTime`, `CalAppropriateTime`, `calAppropriateTime`, `getFspByIntArg`

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::config::get_txn_scope_from_config;
use tidb_base::errors::errorf;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::strconv::parse_int;
use tidb_base::gostd::time::{
    Location, Time as GoTime, date as go_date, local, now as go_now, unix, utc,
};
use tidb_base::mysql;
use tidb_chunk::{Chunk, Column, Row};
use tidb_expression_macros::eval_fn;
use tidb_kv::kv::Storage;
use tidb_kv::txn::extract_logical;
use tidb_parser::types::{ETDatetime, ETDuration, ETInt};
use tidb_sessionctx::expropt::{KVStorePropReader, SessionVarsPropReader};
use tidb_sessionctx::stmtctx::StmtSafeTSCacheKey;
use tidb_sessionctx::variable::expr_vars::ExprSessionVars;
use tidb_types::errors::{DateTimeStr, ErrSyntax, ErrTooBigPrecision, ErrWrongValue};
use tidb_types::fsp::{DefaultFsp, MaxFsp, MinFsp, UnspecifiedFsp};
use tidb_types::mydecimal::{MODE_HALF_UP, MODE_TRUNCATE};
use tidb_types::time::{Duration, Time, from_date, from_go_time, new_time, parse_duration};
use zerocopy::little_endian::U64;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::builtin_time::{convert_time_to_mysql_time, get_time_zone};
use crate::context::{BuildContext, EvalContext, location, type_ctx};
use crate::errors::handle_invalid_time_error;
use crate::eval::{ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigView, rt};
use crate::expression::{EvalState, Expr, ExprRef};
use crate::helper::get_stmt_timestamp;

/// Go `util.SyntaxErrorPrefix` (`pkg/util/misc.go:151`).
const SYNTAX_ERROR_PREFIX: &str = "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use";

// ---------------------------------------------------------------- shared helpers

// glue: unreachable placeholder for OwnArgs vector drivers
fn own_args_placeholder(
    _f: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _cols: &[&Column],
    _result: &mut Column,
) -> Result<(), Error> {
    unreachable!("dispatched through ArgsFallback::OwnArgs")
}

// glue: Go `oracle.GetTimeFromTS` returning a `gostd::time::Time` in `time.Local`
fn oracle_go_time_from_ts(ts: u64) -> GoTime {
    const PHYSICAL_SHIFT_BITS: u64 = 18;
    let ms = (ts >> PHYSICAL_SHIFT_BITS) as i64;
    unix(ms / 1000, (ms % 1000) * 1_000_000).in_loc(&local())
}

// glue: Go `t.Format(types.TimeFormat)` ("2006-01-02 15:04:05")
fn format_go_time(t: &GoTime) -> String {
    let (y, m, d) = t.date();
    let (h, min, s) = t.clock();
    format!("{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{s:02}")
}

// glue: Go `t.Format(types.TimeFSPFormat)` ("2006-01-02 15:04:05.000000")
fn format_go_time_fsp(t: &GoTime) -> String {
    let (y, m, d) = t.date();
    let (h, min, s) = t.clock();
    let micros = t.nanosecond() / 1000;
    format!("{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{s:02}.{micros:06}")
}

// go: GetStmtTimestamp L1
pub fn get_stmt_timestamp_tz(ctx: &dyn EvalContext) -> Result<GoTime, Error> {
    let tz = get_time_zone(ctx);
    let t_val = get_stmt_timestamp(ctx)?;
    Ok(t_val.in_loc(&tz))
}

// go: evalNowWithFsp L1
fn eval_now_with_fsp(ctx: &dyn EvalContext, fsp: isize) -> Result<Option<Time>, Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let mut result = convert_time_to_mysql_time(&now_ts, fsp, MODE_TRUNCATE)?;
    result.convert_time_zone(&now_ts.location(), &location(ctx))?;
    Ok(Some(result))
}

// go: evalUTCTimestampWithFsp L1
fn eval_utc_timestamp_with_fsp(ctx: &dyn EvalContext, fsp: isize) -> Result<Option<Time>, Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let result = convert_time_to_mysql_time(&now_ts.in_loc(&utc()), fsp, MODE_HALF_UP)?;
    Ok(Some(result))
}

// go: GetStmtMinSafeTime L2 (reads StmtSafeTSCacheKey through N2 ExprSessionVars shared StmtCache; injectSafeTS failpoint omitted)
pub fn get_stmt_min_safe_time(
    vars: &dyn ExprSessionVars,
    store: Option<&dyn Storage>,
    time_zone: &Arc<Location>,
) -> GoTime {
    let mut min_safe_ts = 0u64;
    let txn_scope = get_txn_scope_from_config();
    if let Some(s) = store {
        min_safe_ts = s.get_min_safe_ts(&txn_scope);
    }
    let cached = vars.get_or_store_stmt_cache(StmtSafeTSCacheKey, Arc::new(min_safe_ts));
    let ts = cached.downcast_ref::<u64>().copied().unwrap_or(min_safe_ts);
    oracle_go_time_from_ts(ts).in_loc(time_zone)
}

// go: CalAppropriateTime L1
pub fn cal_appropriate_time_pub(
    min_time: GoTime,
    max_time: GoTime,
    min_safe_time: GoTime,
) -> GoTime {
    cal_appropriate_time(min_time, max_time, min_safe_time)
}

// go: calAppropriateTime L1
fn cal_appropriate_time(min_time: GoTime, max_time: GoTime, min_safe_time: GoTime) -> GoTime {
    if min_safe_time.before(&min_time) || min_safe_time.after(&max_time) {
        if min_safe_time.before(&min_time) {
            return min_time;
        } else if min_safe_time.after(&max_time) {
            return max_time;
        }
    }
    min_safe_time
}

// go: getFspByIntArg L1
fn get_fsp_by_int_arg(
    ctx: &dyn BuildContext,
    exps: &[ExprRef],
    func_name: &str,
) -> Result<i32, Error> {
    if exps.is_empty() {
        return Ok(0);
    }
    if exps.len() != 1 {
        return Err(errorf(
            format!(
                "Should not happen, the num of argument should be 1, but got {}",
                exps.len()
            ),
            &[],
        ));
    }
    if matches!(exps[0].as_ref(), Expr::Constant(_)) {
        let eval_ctx = ctx.get_eval_ctx();
        let Some(fsp) = exps[0].eval_int(&*eval_ctx, &EvalState::default(), Row::default())? else {
            return Ok(0);
        };
        if fsp > i32::MAX as i64 || fsp < MinFsp as i64 {
            return Err(ErrSyntax.gen_with_stack(SYNTAX_ERROR_PREFIX, Vec::new()));
        } else if fsp > MaxFsp as i64 {
            return Err(ErrTooBigPrecision.gen_with_stack_by_args(vec![
                Arg::from(fsp),
                Arg::from(func_name.to_owned()),
                Arg::from(MaxFsp as i64),
            ]));
        }
        return Ok(fsp as i32);
    }
    Ok(0)
}

// ---------------------------------------------------------------- SYSDATE

/// `sysDateFunctionClass`.
#[derive(Debug)]
pub struct SysDateFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `SYSDATE` function class singleton (`builtin.go`).
pub static SYS_DATE_CLASS: SysDateFunctionClass = SysDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Sysdate,
        min_args: 0,
        max_args: 1,
    },
};

impl FunctionClass for SysDateFunctionClass {
    // go: sysDateFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let fsp = get_fsp_by_int_arg(ctx, &args, self.base.func_name)?;
        let arg_len = args.len();
        let arg_tps: &[tidb_parser::types::EvalType] = if arg_len == 1 { &[ETInt] } else { &[] };
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDatetime, arg_tps)?;
        bf.set_decimal_and_flen_for_datetime(fsp);
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flag(tp.get_flag() | mysql::NotNullFlag);
        if arg_len == 1 {
            Ok(bf.with_sig(&builtinSysDateWithFspSig))
        } else {
            Ok(bf.with_sig(&builtinSysDateWithoutFspSig))
        }
    }
}

// go: builtinSysDateWithFspSig.evalTime L1
fn sys_date_with_fsp_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Time>, Error> {
    let Some(fsp) = b.arg(0).eval_int(ctx, st, row)? else {
        return Ok(None);
    };
    let loc = location(ctx);
    let now = go_now().in_loc(&loc);
    let result = convert_time_to_mysql_time(&now, fsp as isize, MODE_HALF_UP)?;
    Ok(Some(result))
}

// go: pkg/expression/builtin_time_vec.go builtinSysDateWithFspSig.vecEvalTime L1
fn sys_date_with_fsp_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let buf = cols[0];
    let loc = location(ctx);
    let now = go_now().in_loc(&loc);
    result.resize_time(n, false);
    result.merge_nulls(&[buf]);
    let ds = buf.int64s();
    for (i, d) in ds.iter().enumerate().take(n) {
        if result.is_null(i) {
            continue;
        }
        let t = convert_time_to_mysql_time(&now, d.get() as isize, MODE_HALF_UP)?;
        result.times_mut()[i] = U64::new(t.raw().0);
    }
    Ok(())
}

/// `builtinSysDateWithFspSig` (go-tipb `ScalarFuncSig_SysDateWithFsp` = 6033).
// go: builtinSysDateWithFspSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinSysDateWithFspSig.vectorized L1
pub static builtinSysDateWithFspSig: SigDesc = SigDesc {
    name: "builtinSysDateWithFspSig",
    pb_code: 6033,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: sys_date_with_fsp_row,
        vec: sys_date_with_fsp_vec,
        args: &[ETInt],
    },
    args_fallback: ArgsFallback::None,
};

// go: builtinSysDateWithoutFspSig.evalTime L1
fn sys_date_without_fsp_row(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Time>, Error> {
    let tz = location(ctx);
    let now = go_now().in_loc(&tz);
    let result = convert_time_to_mysql_time(&now, 0, MODE_HALF_UP)?;
    Ok(Some(result))
}

// go: pkg/expression/builtin_time_vec.go builtinSysDateWithoutFspSig.vecEvalTime L1
fn sys_date_without_fsp_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    _cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let loc = location(ctx);
    let now = go_now().in_loc(&loc);
    result.resize_time(n, false);
    let t = convert_time_to_mysql_time(&now, 0, MODE_HALF_UP)?;
    for i in 0..n {
        result.times_mut()[i] = U64::new(t.raw().0);
    }
    Ok(())
}

/// `builtinSysDateWithoutFspSig` (go-tipb `ScalarFuncSig_SysDateWithoutFsp` = 6034).
// go: builtinSysDateWithoutFspSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinSysDateWithoutFspSig.vectorized L1
pub static builtinSysDateWithoutFspSig: SigDesc = SigDesc {
    name: "builtinSysDateWithoutFspSig",
    pb_code: 6034,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: sys_date_without_fsp_row,
        vec: sys_date_without_fsp_vec,
        args: &[],
    },
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- CURDATE / CURRENT_DATE

/// `currentDateFunctionClass`.
#[derive(Debug)]
pub struct CurrentDateFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `CURDATE` function class singleton (`builtin.go`).
pub static CURDATE_CLASS: CurrentDateFunctionClass = CurrentDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Curdate,
        min_args: 0,
        max_args: 0,
    },
};

/// `CURRENT_DATE` function class singleton (`builtin.go`).
pub static CURRENT_DATE_CLASS: CurrentDateFunctionClass = CurrentDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::CurrentDate,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for CurrentDateFunctionClass {
    // go: currentDateFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDatetime, &[])?;
        bf.set_decimal_and_flen_for_date();
        Ok(bf.with_sig(&builtinCurrentDateSig))
    }
}

// go: builtinCurrentDateSig.evalTime L1
fn current_date_row(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Time>, Error> {
    let tz = location(ctx);
    let now_ts = get_stmt_timestamp(ctx)?;
    let (year, month, day) = now_ts.in_loc(&tz).date();
    let result = new_time(
        from_date(year as isize, month as isize, day as isize, 0, 0, 0, 0),
        mysql::TypeDate,
        0,
    );
    Ok(Some(result))
}

// go: pkg/expression/builtin_time_vec.go builtinCurrentDateSig.vecEvalTime L1
fn current_date_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    _cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let tz = location(ctx);
    let (year, month, day) = now_ts.in_loc(&tz).date();
    let time_value = new_time(
        from_date(year as isize, month as isize, day as isize, 0, 0, 0, 0),
        mysql::TypeDate,
        0,
    );
    result.resize_time(n, false);
    for i in 0..n {
        result.times_mut()[i] = U64::new(time_value.raw().0);
    }
    Ok(())
}

/// `builtinCurrentDateSig` (Go `currentDateFunctionClass.getFunction` leaves `pb_code = 0`).
// go: builtinCurrentDateSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinCurrentDateSig.vectorized L1
pub static builtinCurrentDateSig: SigDesc = SigDesc {
    name: "builtinCurrentDateSig",
    pb_code: 0,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: current_date_row,
        vec: current_date_vec,
        args: &[],
    },
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- CURTIME / CURRENT_TIME

/// `currentTimeFunctionClass`.
#[derive(Debug)]
pub struct CurrentTimeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `CURTIME` function class singleton (`builtin.go`).
pub static CURTIME_CLASS: CurrentTimeFunctionClass = CurrentTimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Curtime,
        min_args: 0,
        max_args: 1,
    },
};

/// `CURRENT_TIME` function class singleton (`builtin.go`).
pub static CURRENT_TIME_CLASS: CurrentTimeFunctionClass = CurrentTimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::CurrentTime,
        min_args: 0,
        max_args: 1,
    },
};

impl FunctionClass for CurrentTimeFunctionClass {
    // go: currentTimeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let fsp = get_fsp_by_int_arg(ctx, &args, self.base.func_name)?;
        let arg_len = args.len();
        let arg_tps: &[tidb_parser::types::EvalType] = if arg_len == 1 { &[ETInt] } else { &[] };
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDuration, arg_tps)?;
        bf.set_decimal_and_flen_for_time(fsp);
        let tp = Arc::make_mut(&mut bf.tp);
        let flen = tp.get_flen();
        tp.set_flen(flen - 2);
        if arg_len == 0 {
            Ok(bf.with_sig(&builtinCurrentTime0ArgSig))
        } else {
            Ok(bf.with_sig(&builtinCurrentTime1ArgSig))
        }
    }
}

// go: builtinCurrentTime0ArgSig.evalDuration L1
fn current_time_0arg_row(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Duration>, Error> {
    let tz = location(ctx);
    let now_ts = get_stmt_timestamp(ctx)?;
    let dur = format_go_time(&now_ts.in_loc(&tz));
    let (res, _, err) = parse_duration(&type_ctx(ctx), dur.as_bytes(), MinFsp);
    err?;
    Ok(Some(res))
}

// go: pkg/expression/builtin_time_vec.go builtinCurrentTime0ArgSig.vecEvalDuration L1
fn current_time_0arg_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    _cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let tz = location(ctx);
    let dur = format_go_time(&now_ts.in_loc(&tz));
    let (res, _, err) = parse_duration(&type_ctx(ctx), dur.as_bytes(), MinFsp);
    err?;
    result.resize_go_duration(n, false);
    for d in result.go_durations_mut().iter_mut().take(n) {
        *d = res.duration.into();
    }
    Ok(())
}

/// `builtinCurrentTime0ArgSig` (go-tipb `ScalarFuncSig_CurrentTime0Arg` = 6036).
// go: builtinCurrentTime0ArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinCurrentTime0ArgSig.vectorized L1
pub static builtinCurrentTime0ArgSig: SigDesc = SigDesc {
    name: "builtinCurrentTime0ArgSig",
    pb_code: 6036,
    vectorized: true,
    drivers: SigDrivers::Duration {
        row: current_time_0arg_row,
        vec: current_time_0arg_vec,
        args: &[],
    },
    args_fallback: ArgsFallback::None,
};

// go: builtinCurrentTime1ArgSig.evalDuration L1
fn current_time_1arg_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Duration>, Error> {
    // Go ignores isNull on args[0]: `fsp, _, err := b.args[0].EvalInt(ctx, row)`.
    let fsp = b.arg(0).eval_int(ctx, st, row)?.unwrap_or(0);
    let tz = location(ctx);
    let now_ts = get_stmt_timestamp(ctx)?;
    let dur = format_go_time_fsp(&now_ts.in_loc(&tz));
    let (res, _, err) = parse_duration(&type_ctx(ctx), dur.as_bytes(), fsp as isize);
    err?;
    Ok(Some(res))
}

// go: pkg/expression/builtin_time_vec.go builtinCurrentTime1ArgSig.vecEvalDuration L1
fn current_time_1arg_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    eval_arg(0, &mut buf)?;
    let now_ts = get_stmt_timestamp(ctx)?;
    let tz = location(ctx);
    let dur = format_go_time_fsp(&now_ts.in_loc(&tz));
    let tc = type_ctx(ctx);
    let i64s = buf.int64s();
    result.resize_go_duration(n, false);
    for (i, fsp_raw) in i64s.iter().enumerate().take(n) {
        let (res, _, err) = parse_duration(&tc, dur.as_bytes(), fsp_raw.get() as isize);
        err?;
        result.go_durations_mut()[i] = res.duration.into();
    }
    Ok(())
}

/// `builtinCurrentTime1ArgSig` (go-tipb `ScalarFuncSig_CurrentTime1Arg` = 6037).
// go: builtinCurrentTime1ArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinCurrentTime1ArgSig.vectorized L1
pub static builtinCurrentTime1ArgSig: SigDesc = SigDesc {
    name: "builtinCurrentTime1ArgSig",
    pb_code: 6037,
    vectorized: true,
    drivers: SigDrivers::Duration {
        row: current_time_1arg_row,
        vec: own_args_placeholder,
        args: &[ETInt],
    },
    args_fallback: ArgsFallback::OwnArgs(current_time_1arg_vec),
};

// ---------------------------------------------------------------- UTC_DATE

/// `utcDateFunctionClass`.
#[derive(Debug)]
pub struct UtcDateFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `UTC_DATE` function class singleton (`builtin.go`).
pub static UTC_DATE_CLASS: UtcDateFunctionClass = UtcDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::UTCDate,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for UtcDateFunctionClass {
    // go: utcDateFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDatetime, &[])?;
        bf.set_decimal_and_flen_for_date();
        Ok(bf.with_sig(&builtinUTCDateSig))
    }
}

// go: builtinUTCDateSig.evalTime L1
fn utc_date_row(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Time>, Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let (year, month, day) = now_ts.in_loc(&utc()).date();
    let d = go_date(year, month, day, 0, 0, 0, 0, &utc());
    let result = new_time(from_go_time(&d), mysql::TypeDate, UnspecifiedFsp);
    Ok(Some(result))
}

// go: pkg/expression/builtin_time_vec.go builtinUTCDateSig.vecEvalTime L1
fn utc_date_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    _cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let (year, month, day) = now_ts.in_loc(&utc()).date();
    let d = go_date(year, month, day, 0, 0, 0, 0, &utc());
    let utc_date = new_time(from_go_time(&d), mysql::TypeDate, UnspecifiedFsp);
    result.resize_time(n, false);
    for i in 0..n {
        result.times_mut()[i] = U64::new(utc_date.raw().0);
    }
    Ok(())
}

/// `builtinUTCDateSig` (Go `utcDateFunctionClass.getFunction` leaves `pb_code = 0`).
// go: builtinUTCDateSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinUTCDateSig.vectorized L1
pub static builtinUTCDateSig: SigDesc = SigDesc {
    name: "builtinUTCDateSig",
    pb_code: 0,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: utc_date_row,
        vec: utc_date_vec,
        args: &[],
    },
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- UTC_TIMESTAMP

/// `utcTimestampFunctionClass`.
#[derive(Debug)]
pub struct UtcTimestampFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `UTC_TIMESTAMP` function class singleton (`builtin.go`).
pub static UTC_TIMESTAMP_CLASS: UtcTimestampFunctionClass = UtcTimestampFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::UTCTimestamp,
        min_args: 0,
        max_args: 1,
    },
};

impl FunctionClass for UtcTimestampFunctionClass {
    // go: utcTimestampFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_len = args.len();
        let arg_tps: &[tidb_parser::types::EvalType] = if arg_len == 1 { &[ETInt] } else { &[] };
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDatetime, arg_tps)?;
        let fsp = get_fsp_by_int_arg(ctx, &bf.args, self.base.func_name)?;
        bf.set_decimal_and_flen_for_datetime(fsp);
        if arg_len == 1 {
            Ok(bf.with_sig(&builtinUTCTimestampWithArgSig))
        } else {
            Ok(bf.with_sig(&builtinUTCTimestampWithoutArgSig))
        }
    }
}

// go: builtinUTCTimestampWithArgSig.evalTime L1
fn utc_timestamp_with_arg_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Time>, Error> {
    let fsp = match b.arg(0).eval_int(ctx, st, row)? {
        Some(fsp) => {
            if fsp > i32::MAX as i64 || fsp < MinFsp as i64 {
                return Err(ErrSyntax.gen_with_stack(SYNTAX_ERROR_PREFIX, Vec::new()));
            } else if fsp > MaxFsp as i64 {
                return Err(ErrTooBigPrecision.gen_with_stack_by_args(vec![
                    Arg::from(fsp),
                    Arg::from("utc_timestamp"),
                    Arg::from(MaxFsp as i64),
                ]));
            }
            fsp as isize
        }
        // Go row mode treats NULL fsp as 0 and returns non-NULL!
        None => 0,
    };
    eval_utc_timestamp_with_fsp(ctx, fsp)
}

// go: pkg/expression/builtin_time_vec.go builtinUTCTimestampWithArgSig.vecEvalTime L1
fn utc_timestamp_with_arg_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    eval_arg(0, &mut buf)?;
    result.resize_time(n, false);
    // Go vec mode merges NULLs from args[0] (returns NULL on NULL fsp).
    result.merge_nulls(&[&buf]);
    let i64s = buf.int64s();
    for (i, fsp_raw) in i64s.iter().enumerate().take(n) {
        if result.is_null(i) {
            continue;
        }
        let fsp = fsp_raw.get();
        if fsp > i32::MAX as i64 || fsp < MinFsp as i64 {
            return Err(ErrSyntax.gen_with_stack(SYNTAX_ERROR_PREFIX, Vec::new()));
        }
        if fsp > MaxFsp as i64 {
            return Err(ErrTooBigPrecision.gen_with_stack_by_args(vec![
                Arg::from(fsp),
                Arg::from("utc_timestamp"),
                Arg::from(MaxFsp as i64),
            ]));
        }
        match eval_utc_timestamp_with_fsp(ctx, fsp as isize)? {
            Some(t) => result.times_mut()[i] = U64::new(t.raw().0),
            None => result.set_null(i, true),
        }
    }
    Ok(())
}

/// `builtinUTCTimestampWithArgSig` (go-tipb `ScalarFuncSig_UTCTimestampWithArg` = 6041).
// go: builtinUTCTimestampWithArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinUTCTimestampWithArgSig.vectorized L1
pub static builtinUTCTimestampWithArgSig: SigDesc = SigDesc {
    name: "builtinUTCTimestampWithArgSig",
    pb_code: 6041,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: utc_timestamp_with_arg_row,
        vec: own_args_placeholder,
        args: &[ETInt],
    },
    args_fallback: ArgsFallback::OwnArgs(utc_timestamp_with_arg_vec),
};

// go: builtinUTCTimestampWithoutArgSig.evalTime L1
fn utc_timestamp_without_arg_row(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Time>, Error> {
    eval_utc_timestamp_with_fsp(ctx, 0)
}

// go: pkg/expression/builtin_time_vec.go builtinUTCTimestampWithoutArgSig.vecEvalTime L1
fn utc_timestamp_without_arg_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    _cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    match eval_utc_timestamp_with_fsp(ctx, DefaultFsp)? {
        Some(res) => {
            result.resize_time(n, false);
            for i in 0..n {
                result.times_mut()[i] = U64::new(res.raw().0);
            }
        }
        None => result.resize_time(n, true),
    }
    Ok(())
}

/// `builtinUTCTimestampWithoutArgSig` (go-tipb `ScalarFuncSig_UTCTimestampWithoutArg` = 6042).
// go: builtinUTCTimestampWithoutArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinUTCTimestampWithoutArgSig.vectorized L1
pub static builtinUTCTimestampWithoutArgSig: SigDesc = SigDesc {
    name: "builtinUTCTimestampWithoutArgSig",
    pb_code: 6042,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: utc_timestamp_without_arg_row,
        vec: utc_timestamp_without_arg_vec,
        args: &[],
    },
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- NOW / CURRENT_TIMESTAMP / LOCALTIME / LOCALTIMESTAMP

/// `nowFunctionClass`.
#[derive(Debug)]
pub struct NowFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `NOW` function class singleton (`builtin.go`).
pub static NOW_CLASS: NowFunctionClass = NowFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Now,
        min_args: 0,
        max_args: 1,
    },
};

/// `CURRENT_TIMESTAMP` function class singleton (`builtin.go`).
pub static CURRENT_TIMESTAMP_CLASS: NowFunctionClass = NowFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::CurrentTimestamp,
        min_args: 0,
        max_args: 1,
    },
};

/// `LOCALTIME` function class singleton (`builtin.go`).
pub static LOCALTIME_CLASS: NowFunctionClass = NowFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::LocalTime,
        min_args: 0,
        max_args: 1,
    },
};

/// `LOCALTIMESTAMP` function class singleton (`builtin.go`).
pub static LOCALTIMESTAMP_CLASS: NowFunctionClass = NowFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::LocalTimestamp,
        min_args: 0,
        max_args: 1,
    },
};

impl FunctionClass for NowFunctionClass {
    // go: nowFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_len = args.len();
        let arg_tps: &[tidb_parser::types::EvalType] = if arg_len == 1 { &[ETInt] } else { &[] };
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDatetime, arg_tps)?;
        let fsp = get_fsp_by_int_arg(ctx, &bf.args, self.base.func_name)?;
        bf.set_decimal_and_flen_for_datetime(fsp);
        if arg_len == 1 {
            Ok(bf.with_sig(&builtinNowWithArgSig))
        } else {
            Ok(bf.with_sig(&builtinNowWithoutArgSig))
        }
    }
}

// go: builtinNowWithArgSig.evalTime L1
fn now_with_arg_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Time>, Error> {
    let fsp = match b.arg(0).eval_int(ctx, st, row)? {
        None => 0,
        Some(fsp) => {
            if fsp > i32::MAX as i64 || fsp < MinFsp as i64 {
                return Err(ErrSyntax.gen_with_stack(SYNTAX_ERROR_PREFIX, Vec::new()));
            } else if fsp > MaxFsp as i64 {
                return Err(ErrTooBigPrecision.gen_with_stack_by_args(vec![
                    Arg::from(fsp),
                    Arg::from("now"),
                    Arg::from(MaxFsp as i64),
                ]));
            }
            fsp as isize
        }
    };
    eval_now_with_fsp(ctx, fsp)
}

// go: pkg/expression/builtin_time_vec.go builtinNowWithArgSig.vecEvalTime L1
fn now_with_arg_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf_fsp = rt::empty_column();
    eval_arg(0, &mut buf_fsp)?;
    result.resize_time(n, false);
    let fsps = buf_fsp.int64s();
    for (i, fsp_raw) in fsps.iter().enumerate().take(n) {
        let mut fsp = 0isize;
        if !buf_fsp.is_null(i) {
            let v = fsp_raw.get();
            if v > i32::MAX as i64 || v < MinFsp as i64 {
                return Err(ErrSyntax.gen_with_stack(SYNTAX_ERROR_PREFIX, Vec::new()));
            }
            if v > MaxFsp as i64 {
                return Err(ErrTooBigPrecision.gen_with_stack_by_args(vec![
                    Arg::from(v),
                    Arg::from("now"),
                    Arg::from(MaxFsp as i64),
                ]));
            }
            fsp = v as isize;
        }
        match eval_now_with_fsp(ctx, fsp)? {
            Some(t) => result.times_mut()[i] = U64::new(t.raw().0),
            None => result.set_null(i, true),
        }
    }
    Ok(())
}

/// `builtinNowWithArgSig` (go-tipb `ScalarFuncSig_NowWithArg` = 6019).
// go: builtinNowWithArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinNowWithArgSig.vectorized L1
pub static builtinNowWithArgSig: SigDesc = SigDesc {
    name: "builtinNowWithArgSig",
    pb_code: 6019,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: now_with_arg_row,
        vec: own_args_placeholder,
        args: &[ETInt],
    },
    args_fallback: ArgsFallback::OwnArgs(now_with_arg_vec),
};

// go: builtinNowWithoutArgSig.evalTime L1
fn now_without_arg_row(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Time>, Error> {
    eval_now_with_fsp(ctx, 0)
}

// go: pkg/expression/builtin_time_vec.go builtinNowWithoutArgSig.vecEvalTime L1
fn now_without_arg_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    _cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    match eval_now_with_fsp(ctx, 0)? {
        Some(now_ts) => {
            result.resize_time(n, false);
            for i in 0..n {
                result.times_mut()[i] = U64::new(now_ts.raw().0);
            }
        }
        None => result.resize_time(n, true),
    }
    Ok(())
}

/// `builtinNowWithoutArgSig` (go-tipb `ScalarFuncSig_NowWithoutArg` = 6020).
// go: builtinNowWithoutArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinNowWithoutArgSig.vectorized L1
pub static builtinNowWithoutArgSig: SigDesc = SigDesc {
    name: "builtinNowWithoutArgSig",
    pb_code: 6020,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: now_without_arg_row,
        vec: now_without_arg_vec,
        args: &[],
    },
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- UTC_TIME

/// `utcTimeFunctionClass`.
#[derive(Debug)]
pub struct UtcTimeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `UTC_TIME` function class singleton (`builtin.go`).
pub static UTC_TIME_CLASS: UtcTimeFunctionClass = UtcTimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::UTCTime,
        min_args: 0,
        max_args: 1,
    },
};

impl FunctionClass for UtcTimeFunctionClass {
    // go: utcTimeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_len = args.len();
        let arg_tps: &[tidb_parser::types::EvalType] = if arg_len == 1 { &[ETInt] } else { &[] };
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDuration, arg_tps)?;
        let fsp = get_fsp_by_int_arg(ctx, &bf.args, self.base.func_name)?;
        bf.set_decimal_and_flen_for_time(fsp);
        let tp = Arc::make_mut(&mut bf.tp);
        let flen = tp.get_flen();
        tp.set_flen(flen - 2);
        if arg_len == 1 {
            Ok(bf.with_sig(&builtinUTCTimeWithArgSig))
        } else {
            Ok(bf.with_sig(&builtinUTCTimeWithoutArgSig))
        }
    }
}

// go: builtinUTCTimeWithoutArgSig.evalDuration L1
fn utc_time_without_arg_row(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Duration>, Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let s = format_go_time(&now_ts.in_loc(&utc()));
    let (v, _, err) = parse_duration(&type_ctx(ctx), s.as_bytes(), 0);
    err?;
    Ok(Some(v))
}

// go: pkg/expression/builtin_time_vec.go builtinUTCTimeWithoutArgSig.vecEvalDuration L1
fn utc_time_without_arg_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    _cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let s = format_go_time(&now_ts.in_loc(&utc()));
    let (res, _, err) = parse_duration(&type_ctx(ctx), s.as_bytes(), DefaultFsp);
    err?;
    result.resize_go_duration(n, false);
    for d in result.go_durations_mut().iter_mut().take(n) {
        *d = res.duration.into();
    }
    Ok(())
}

/// `builtinUTCTimeWithoutArgSig` (go-tipb `ScalarFuncSig_UTCTimeWithoutArg` = 6080).
// go: builtinUTCTimeWithoutArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinUTCTimeWithoutArgSig.vectorized L1
pub static builtinUTCTimeWithoutArgSig: SigDesc = SigDesc {
    name: "builtinUTCTimeWithoutArgSig",
    pb_code: 6080,
    vectorized: true,
    drivers: SigDrivers::Duration {
        row: utc_time_without_arg_row,
        vec: utc_time_without_arg_vec,
        args: &[],
    },
    args_fallback: ArgsFallback::None,
};

// go: builtinUTCTimeWithArgSig.evalDuration L1
fn utc_time_with_arg_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Duration>, Error> {
    let Some(fsp) = b.arg(0).eval_int(ctx, st, row)? else {
        return Ok(None);
    };
    if fsp > i32::MAX as i64 || fsp < MinFsp as i64 {
        return Err(ErrSyntax.gen_with_stack(SYNTAX_ERROR_PREFIX, Vec::new()));
    } else if fsp > MaxFsp as i64 {
        return Err(ErrTooBigPrecision.gen_with_stack_by_args(vec![
            Arg::from(fsp),
            Arg::from("utc_time"),
            Arg::from(MaxFsp as i64),
        ]));
    }
    let now_ts = get_stmt_timestamp(ctx)?;
    let s = format_go_time_fsp(&now_ts.in_loc(&utc()));
    let (v, _, err) = parse_duration(&type_ctx(ctx), s.as_bytes(), fsp as isize);
    err?;
    Ok(Some(v))
}

// go: pkg/expression/builtin_time_vec.go builtinUTCTimeWithArgSig.vecEvalDuration L1
fn utc_time_with_arg_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let buf = cols[0];
    let now_ts = get_stmt_timestamp(ctx)?;
    let utc_str = format_go_time_fsp(&now_ts.in_loc(&utc()));
    let tc = type_ctx(ctx);
    result.resize_go_duration(n, false);
    result.merge_nulls(&[buf]);
    let i64s = buf.int64s();
    for (i, fsp_raw) in i64s.iter().enumerate().take(n) {
        if result.is_null(i) {
            continue;
        }
        let fsp = fsp_raw.get();
        if fsp > i32::MAX as i64 || fsp < MinFsp as i64 {
            return Err(ErrSyntax.gen_with_stack(SYNTAX_ERROR_PREFIX, Vec::new()));
        }
        if fsp > MaxFsp as i64 {
            return Err(ErrTooBigPrecision.gen_with_stack_by_args(vec![
                Arg::from(fsp),
                Arg::from("utc_time"),
                Arg::from(MaxFsp as i64),
            ]));
        }
        let (res, _, err) = parse_duration(&tc, utc_str.as_bytes(), fsp as isize);
        err?;
        result.go_durations_mut()[i] = res.duration.into();
    }
    Ok(())
}

/// `builtinUTCTimeWithArgSig` (go-tipb `ScalarFuncSig_UTCTimeWithArg` = 6079).
// go: builtinUTCTimeWithArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinUTCTimeWithArgSig.vectorized L1
pub static builtinUTCTimeWithArgSig: SigDesc = SigDesc {
    name: "builtinUTCTimeWithArgSig",
    pb_code: 6079,
    vectorized: true,
    drivers: SigDrivers::Duration {
        row: utc_time_with_arg_row,
        vec: utc_time_with_arg_vec,
        args: &[ETInt],
    },
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIDB_PARSE_TSO

/// `tidbParseTsoFunctionClass`.
#[derive(Debug)]
pub struct TidbParseTsoFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIDB_PARSE_TSO` function class singleton (`builtin.go`).
pub static TIDB_PARSE_TSO_CLASS: TidbParseTsoFunctionClass = TidbParseTsoFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TiDBParseTso,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for TidbParseTsoFunctionClass {
    // go: tidbParseTsoFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_tp = args[0].get_type(&*eval_ctx).eval_type();
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, arg_tp, &[ETInt])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_type(mysql::TypeDatetime);
        tp.set_flen(mysql::MaxDateWidth);
        tp.set_decimal(DefaultFsp);
        Ok(bf.with_sig(&builtinTidbParseTsoSig))
    }
}

// go: builtinTidbParseTsoSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinTidbParseTsoSig.vecEvalTime L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalInt error, M-EVAL)
#[eval_fn(Time, lazy)]
pub fn tidb_parse_tso_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let arg = match args.int(ctx, 0) {
        Ok(Some(v)) => v,
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    if arg <= 0 {
        return Ok(None);
    }
    let t = oracle_go_time_from_ts(arg as u64);
    let mut result = new_time(from_go_time(&t), mysql::TypeDatetime, MaxFsp);
    result.convert_time_zone(&local(), &location(ctx))?;
    Ok(Some(result))
}

/// `builtinTidbParseTsoSig` (Go `tidbParseTsoFunctionClass.getFunction` leaves `pb_code = 0`).
// go: builtinTidbParseTsoSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinTidbParseTsoSig.vectorized L1
pub static builtinTidbParseTsoSig: SigDesc = SigDesc {
    name: "builtinTidbParseTsoSig",
    pb_code: 0,
    vectorized: true,
    drivers: TIDB_PARSE_TSO_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIDB_PARSE_TSO_LOGICAL

/// `tidbParseTsoLogicalFunctionClass`.
#[derive(Debug)]
pub struct TidbParseTsoLogicalFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIDB_PARSE_TSO_LOGICAL` function class singleton (`builtin.go`).
pub static TIDB_PARSE_TSO_LOGICAL_CLASS: TidbParseTsoLogicalFunctionClass =
    TidbParseTsoLogicalFunctionClass {
        base: BaseFunctionClass {
            func_name: ast::TiDBParseTsoLogical,
            min_args: 1,
            max_args: 1,
        },
    };

impl FunctionClass for TidbParseTsoLogicalFunctionClass {
    // go: tidbParseTsoLogicalFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETInt])?;
        Ok(bf.with_sig(&builtinTidbParseTsoLogicalSig))
    }
}

// go: builtinTidbParseTsoLogicalSig.evalInt L1
#[eval_fn(Int, novec)]
pub fn tidb_parse_tso_logical_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    arg: i64,
) -> Result<Option<i64>, Error> {
    if arg <= 0 {
        return Ok(None);
    }
    Ok(Some(extract_logical(arg as u64)))
}

/// `builtinTidbParseTsoLogicalSig` (not vectorized in Go; `pb_code = 0`).
// go: builtinTidbParseTsoLogicalSig.Clone L2 (clone_from_base)
pub static builtinTidbParseTsoLogicalSig: SigDesc = SigDesc {
    name: "builtinTidbParseTsoLogicalSig",
    pb_code: 0,
    vectorized: false,
    drivers: TIDB_PARSE_TSO_LOGICAL_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIDB_BOUNDED_STALENESS

/// `tidbBoundedStalenessFunctionClass`.
#[derive(Debug)]
pub struct TidbBoundedStalenessFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIDB_BOUNDED_STALENESS` function class singleton (`builtin.go`).
pub static TIDB_BOUNDED_STALENESS_CLASS: TidbBoundedStalenessFunctionClass =
    TidbBoundedStalenessFunctionClass {
        base: BaseFunctionClass {
            func_name: ast::TiDBBoundedStaleness,
            min_args: 2,
            max_args: 2,
        },
    };

impl FunctionClass for TidbBoundedStalenessFunctionClass {
    // go: tidbBoundedStalenessFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            ETDatetime,
            &[ETDatetime, ETDatetime],
        )?;
        bf.set_decimal_and_flen_for_datetime(3);
        Ok(bf.with_sig(&builtinTiDBBoundedStalenessSig))
    }
}

// go: builtinTiDBBoundedStalenessSig.evalTime L1
fn tidb_bounded_staleness_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Time>, Error> {
    let store = KVStorePropReader.get_kv_store(ctx)?;
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;

    let left_time = match b.arg(0).eval_time(ctx, st, row) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    let right_time = match b.arg(1).eval_time(ctx, st, row) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    let invalid_left = left_time.invalid_zero();
    let invalid_right = right_time.invalid_zero();
    if invalid_left || invalid_right {
        let mut last_err: Result<(), Error> = Ok(());
        if invalid_left {
            last_err = handle_invalid_time_error(
                ctx,
                ErrWrongValue.gen_with_stack_by_args(vec![
                    Arg::from(DateTimeStr),
                    Arg::Bytes(left_time.string()),
                ]),
            );
        }
        if invalid_right {
            last_err = handle_invalid_time_error(
                ctx,
                ErrWrongValue.gen_with_stack_by_args(vec![
                    Arg::from(DateTimeStr),
                    Arg::Bytes(right_time.string()),
                ]),
            );
        }
        last_err?;
        return Ok(None);
    }
    let time_zone = get_time_zone(ctx);
    let (min_time, err) = left_time.go_time(&time_zone);
    err?;
    let (max_time, err) = right_time.go_time(&time_zone);
    err?;
    if min_time.after(&max_time) {
        return Ok(None);
    }
    let min_safe_time = get_stmt_min_safe_time(&*vars, Some(&*store), &time_zone);
    let res = cal_appropriate_time(min_time, max_time, min_safe_time);
    Ok(Some(new_time(from_go_time(&res), mysql::TypeDatetime, 3)))
}

// go: pkg/expression/builtin_time_vec.go builtinTiDBBoundedStalenessSig.vecEvalTime L1
fn tidb_bounded_staleness_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let store = KVStorePropReader.get_kv_store(ctx)?;
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;

    let n = input.num_rows();
    let mut buf0 = rt::empty_column();
    eval_arg(0, &mut buf0)?;
    let mut buf1 = rt::empty_column();
    eval_arg(1, &mut buf1)?;

    let time_zone = get_time_zone(ctx);
    let min_safe_time = get_stmt_min_safe_time(&*vars, Some(&*store), &time_zone);
    result.resize_time(n, false);
    result.merge_nulls(&[&buf0, &buf1]);
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        let arg0 = buf0.get_time(i);
        let arg1 = buf1.get_time(i);
        let invalid0 = arg0.invalid_zero();
        let invalid1 = arg1.invalid_zero();
        if invalid0 || invalid1 {
            let mut last_err: Result<(), Error> = Ok(());
            if invalid0 {
                last_err = handle_invalid_time_error(
                    ctx,
                    ErrWrongValue.gen_with_stack_by_args(vec![
                        Arg::from(DateTimeStr),
                        Arg::Bytes(arg0.string()),
                    ]),
                );
            }
            if invalid1 {
                last_err = handle_invalid_time_error(
                    ctx,
                    ErrWrongValue.gen_with_stack_by_args(vec![
                        Arg::from(DateTimeStr),
                        Arg::Bytes(arg1.string()),
                    ]),
                );
            }
            last_err?;
            result.set_null(i, true);
            continue;
        }
        let (min_time, err) = arg0.go_time(&time_zone);
        err?;
        let (max_time, err) = arg1.go_time(&time_zone);
        err?;
        if min_time.after(&max_time) {
            result.set_null(i, true);
            continue;
        }
        let res = cal_appropriate_time(min_time, max_time, min_safe_time.clone());
        let out_time = new_time(from_go_time(&res), mysql::TypeDatetime, 3);
        result.times_mut()[i] = U64::new(out_time.raw().0);
    }
    Ok(())
}

/// `builtinTiDBBoundedStalenessSig` (`pb_code = 0`; requires `SessionVars` and `KVStore`).
// go: builtinTiDBBoundedStalenessSig.RequiredOptionalEvalProps L2 (dispatched in BuiltinFunc::required_optional_eval_props in builtin.rs)
// go: builtinTiDBBoundedStalenessSig.Clone L2 (go-bug-fixed #999: clone_from_base preserves builtinTiDBBoundedStalenessSig instead of Go's typo builtinTidbParseTsoSig)
// go: pkg/expression/builtin_time_vec.go builtinTiDBBoundedStalenessSig.vectorized L1
pub static builtinTiDBBoundedStalenessSig: SigDesc = SigDesc {
    name: "builtinTiDBBoundedStalenessSig",
    pb_code: 0,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: tidb_bounded_staleness_row,
        vec: own_args_placeholder,
        args: &[ETDatetime, ETDatetime],
    },
    args_fallback: ArgsFallback::OwnArgs(tidb_bounded_staleness_vec),
};

// ---------------------------------------------------------------- TIDB_CURRENT_TSO

/// `tidbCurrentTsoFunctionClass`.
#[derive(Debug)]
pub struct TidbCurrentTsoFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIDB_CURRENT_TSO` function class singleton (`builtin.go`).
pub static TIDB_CURRENT_TSO_CLASS: TidbCurrentTsoFunctionClass = TidbCurrentTsoFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TiDBCurrentTso,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for TidbCurrentTsoFunctionClass {
    // go: tidbCurrentTsoFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[])?;
        Ok(bf.with_sig(&builtinTiDBCurrentTsoSig))
    }
}

// go: builtinTiDBCurrentTsoSig.evalInt L1
#[eval_fn(Int, novec)]
pub fn tidb_current_tso_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
) -> Result<Option<i64>, Error> {
    let session_vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let (tso, _) = session_vars.get_system_var("tidb_current_ts");
    let (itso, _) = parse_int(tso.as_bytes(), "ParseInt");
    Ok(Some(itso))
}

/// `builtinTiDBCurrentTsoSig` (not vectorized in Go; `pb_code = 0`).
// go: builtinTiDBCurrentTsoSig.RequiredOptionalEvalProps L2 (dispatched in BuiltinFunc::required_optional_eval_props in builtin.rs)
// go: builtinTiDBCurrentTsoSig.Clone L2 (clone_from_base)
pub static builtinTiDBCurrentTsoSig: SigDesc = SigDesc {
    name: "builtinTiDBCurrentTsoSig",
    pb_code: 0,
    vectorized: false,
    drivers: TIDB_CURRENT_TSO_EVAL,
    args_fallback: ArgsFallback::None,
};
