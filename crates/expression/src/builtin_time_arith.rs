//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec.go
//!
//! Timestamp and day arithmetic functions (block D08.7, slice `TIME5` of
//! `specs/D08.7-time-funcs/spec.md`):
//!
//! - `timestampAddFunctionClass` / `builtinTimestampAddSig` + `addUnitToTime`, `validAddTime`, `validAddMonth`
//! - `timestampDiffFunctionClass` / `builtinTimestampDiffSig`
//! - `timestampFunctionClass` / `builtinTimestamp1ArgSig`, `builtinTimestamp2ArgsSig`
//! - `dateDiffFunctionClass` / `builtinDateDiffSig`
//! - `fromDaysFunctionClass` / `builtinFromDaysSig`
//! - `toDaysFunctionClass` / `builtinToDaysSig`
//! - `toSecondsFunctionClass` / `builtinToSecondsSig`
//! - `lastDayFunctionClass` / `builtinLastDaySig`

#![allow(non_upper_case_globals)]

use std::sync::LazyLock;

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql;
use tidb_chunk::Row;
use tidb_expression_macros::eval_fn;
use tidb_parser::types::{ETDatetime, ETInt, ETReal, ETString};
use tidb_types::core_time::{add_date, date_diff, get_last_day};
use tidb_types::errors::{DateTimeStr, ErrDatetimeFunctionOverflow, ErrWrongValue, TimeStr};
use tidb_types::fsp::{DefaultFsp, MaxFsp};
use tidb_types::time::{
    MaxDatetime, MinDatetime, Time, ZeroDate, from_date, from_go_time, get_fsp, new_time,
    parse_duration, parse_time, parse_time_from_float_string, time_from_days, timestamp_diff_of,
};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::builtin_time::{get_expression_fsp, is_duration};
use crate::context::{BuildContext, EvalContext, sql_mode, type_ctx};
use crate::errors::handle_invalid_time_error;
use crate::eval::{Args, ArgsFallback, BuiltinFunc, SigDesc, SigExtra, SigView};
use crate::expression::{EvalState, Expr, ExprRef};

// ---------------------------------------------------------------- TIMESTAMPADD

static MIN_DATETIME_NANOS: LazyLock<f64> = LazyLock::new(|| {
    let (t, _) = new_time(MinDatetime, mysql::TypeDatetime, 0).go_time(&gotime::local());
    (t.unix() as f64) * 1e9 + (t.nanosecond() as f64)
});

static MAX_DATETIME_NANOS: LazyLock<f64> = LazyLock::new(|| {
    let (t, _) = new_time(MaxDatetime, mysql::TypeDatetime, MaxFsp).go_time(&gotime::local());
    (t.unix() as f64) * 1e9 + (t.nanosecond() as f64)
});

const MIN_DATETIME_MONTHS: f64 = 1.0 * 12.0 + 0.0; // 0001-01-01 00:00:00
const MAX_DATETIME_MONTHS: f64 = 9999.0 * 12.0 + 11.0; // 9999-12-31 00:00:00

// go: validAddTime L1
fn valid_add_time(nano1: f64, nano2: f64) -> bool {
    let sum = nano1 + nano2;
    sum >= *MIN_DATETIME_NANOS && sum <= *MAX_DATETIME_NANOS
}

// go: validAddMonth L1
fn valid_add_month(month1: f64, year: i64, month: i64) -> bool {
    let tmp = month1 + (year as f64) * 12.0 + ((month - 1) as f64);
    (MIN_DATETIME_MONTHS..=MAX_DATETIME_MONTHS).contains(&tmp)
}

/// addUnitToTime adds `v` units of `unit` to `t`, returning `(result, overflow)`.
// go: addUnitToTime L1
fn add_unit_to_time(unit: &[u8], t: &gotime::Time, v: f64) -> Result<(gotime::Time, bool), Error> {
    let s = (v * 1_000_000.0).trunc();
    // round to the nearest int
    let v = v.round();
    let nano = (t.unix() as f64) * 1e9 + (t.nanosecond() as f64);
    let tb = match unit {
        b"MICROSECOND" => {
            if !valid_add_time(v * (gotime::MICROSECOND as f64), nano) {
                return Ok((gotime::Time::zero(), true));
            }
            t.add((v as i64).wrapping_mul(gotime::MICROSECOND))
        }
        b"SECOND" => {
            if !valid_add_time(s * (gotime::MICROSECOND as f64), nano) {
                return Ok((gotime::Time::zero(), true));
            }
            t.add((s as i64).wrapping_mul(gotime::MICROSECOND))
        }
        b"MINUTE" => {
            if !valid_add_time(v * (gotime::MINUTE as f64), nano) {
                return Ok((gotime::Time::zero(), true));
            }
            t.add((v as i64).wrapping_mul(gotime::MINUTE))
        }
        b"HOUR" => {
            if !valid_add_time(v * (gotime::HOUR as f64), nano) {
                return Ok((gotime::Time::zero(), true));
            }
            t.add((v as i64).wrapping_mul(gotime::HOUR))
        }
        b"DAY" => {
            if !valid_add_time(v * 24.0 * (gotime::HOUR as f64), nano) {
                return Ok((gotime::Time::zero(), true));
            }
            t.add_date(0, 0, v as i64)
        }
        b"WEEK" => {
            if !valid_add_time(v * 24.0 * 7.0 * (gotime::HOUR as f64), nano) {
                return Ok((gotime::Time::zero(), true));
            }
            t.add_date(0, 0, 7i64.wrapping_mul(v as i64))
        }
        b"MONTH" => {
            if !valid_add_month(v, t.year(), t.month()) {
                return Ok((gotime::Time::zero(), true));
            }
            let (tb, err) = add_date(0, v as i64, 0, t);
            err?;
            tb
        }
        b"QUARTER" => {
            if !valid_add_month(v * 3.0, t.year(), t.month()) {
                return Ok((gotime::Time::zero(), true));
            }
            t.add_date(0, 3i64.wrapping_mul(v as i64), 0)
        }
        b"YEAR" => {
            if !valid_add_month(v * 12.0, t.year(), t.month()) {
                return Ok((gotime::Time::zero(), true));
            }
            t.add_date(v as i64, 0, 0)
        }
        _ => {
            return Err(ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(TimeStr), Arg::Bytes(unit.to_vec())]));
        }
    };
    Ok((tb, false))
}

// go: builtinTimestampAddSig.resolveType L1
fn timestamp_add_resolve_type(typ: u8, unit: &[u8]) -> u8 {
    if typ == mysql::TypeDate && matches!(unit, b"HOUR" | b"MINUTE" | b"SECOND" | b"MICROSECOND") {
        return mysql::TypeDatetime;
    }
    typ
}

/// `timestampAddFunctionClass`.
#[derive(Debug)]
pub struct TimestampAddFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIMESTAMPADD` function class singleton (`builtin.go`).
pub static TIMESTAMP_ADD_CLASS: TimestampAddFunctionClass = TimestampAddFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TimestampAdd,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for TimestampAddFunctionClass {
    // go: timestampAddFunctionClass.getFunction L1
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
            ETString,
            &[ETString, ETReal, ETDatetime],
        )?;
        let mut flen = mysql::MaxDatetimeWidthNoFsp;
        let Expr::Constant(con) = bf.args[0].as_ref() else {
            return Err(Error::plain("should not happened"));
        };
        let eval_ctx = ctx.get_eval_ctx();
        let st = EvalState::new();
        let unit = match con.eval_string(&*eval_ctx, &st, Row::default()) {
            Ok(Some(u)) => u,
            Ok(None) | Err(_) => return Err(Error::plain("should not happened")),
        };
        if unit.as_slice() == b"MICROSECOND" {
            flen = mysql::MaxDatetimeWidthWithFsp;
        }
        std::sync::Arc::make_mut(&mut bf.tp).set_flen(flen);
        Ok(bf.with_sig(&builtinTimestampAddSig))
    }
}

// go: builtinTimestampAddSig.evalString L1
// go: pkg/expression/builtin_time_vec.go builtinTimestampAddSig.vecEvalString L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(String)]
pub fn timestamp_add_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    unit: &[u8],
    v: f64,
    arg: Time,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let (tm1, err) = arg.go_time(&gotime::local());
    if let Err(e) = err {
        let tc = type_ctx(ctx);
        tc.append_warning(e);
        return Ok(None);
    }
    let (tb, overflow) = add_unit_to_time(unit, &tm1, v)?;
    if overflow {
        handle_invalid_time_error(
            ctx,
            ErrDatetimeFunctionOverflow.gen_with_stack_by_args(vec![Arg::from("datetime")]),
        )?;
        return Ok(None);
    }
    let fsp = if tb.nanosecond() / 1000 != 0 {
        MaxFsp
    } else {
        DefaultFsp
    };
    let r = new_time(
        from_go_time(&tb),
        timestamp_add_resolve_type(arg.tp(), unit),
        fsp,
    );
    if let Err(err) = r.check(&type_ctx(ctx)) {
        handle_invalid_time_error(ctx, err)?;
        return Ok(None);
    }
    out.extend_from_slice(&r.string());
    Ok(Some(()))
}

/// `builtinTimestampAddSig` (go-tipb `ScalarFuncSig_TimestampAdd` = 6076).
// go: builtinTimestampAddSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinTimestampAddSig.vectorized L1
pub static builtinTimestampAddSig: SigDesc = SigDesc {
    name: "builtinTimestampAddSig",
    pb_code: 6076,
    vectorized: true,
    drivers: TIMESTAMP_ADD_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIMESTAMPDIFF

/// `timestampDiffFunctionClass`.
#[derive(Debug)]
pub struct TimestampDiffFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIMESTAMPDIFF` function class singleton (`builtin.go`).
pub static TIMESTAMP_DIFF_CLASS: TimestampDiffFunctionClass = TimestampDiffFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TimestampDiff,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for TimestampDiffFunctionClass {
    // go: timestampDiffFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            ETInt,
            &[ETString, ETDatetime, ETDatetime],
        )?;
        Ok(bf.with_sig(&builtinTimestampDiffSig))
    }
}

// go: builtinTimestampDiffSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinTimestampDiffSig.vecEvalInt L2 (row wraps EvalTime arg errors via handleInvalidTimeError; vec propagates VecEvalTime errors directly, D08.7 spec §12.2 A+B)
#[eval_fn(Int, lazy)]
pub fn timestamp_diff_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let unit = match args.string(ctx, 0)? {
        Some(u) => u.into_owned(),
        None => return Ok(None),
    };
    let lhs = match args.time(ctx, 1) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    let rhs = match args.time(ctx, 2) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    let invalid_lhs = lhs.invalid_zero();
    let invalid_rhs = rhs.invalid_zero();
    if invalid_lhs || invalid_rhs {
        let mut last_err = Ok(());
        if invalid_lhs {
            last_err = handle_invalid_time_error(
                ctx,
                ErrWrongValue
                    .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(lhs.string())]),
            );
        }
        if invalid_rhs {
            last_err = handle_invalid_time_error(
                ctx,
                ErrWrongValue
                    .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(rhs.string())]),
            );
        }
        last_err?;
        return Ok(None);
    }
    Ok(Some(timestamp_diff_of(&unit, lhs, rhs)))
}

/// `builtinTimestampDiffSig` (go-tipb `ScalarFuncSig_TimestampDiff` = 6108).
// go: builtinTimestampDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinTimestampDiffSig.vectorized L1
pub static builtinTimestampDiffSig: SigDesc = SigDesc {
    name: "builtinTimestampDiffSig",
    pb_code: 6108,
    vectorized: true,
    drivers: TIMESTAMP_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIMESTAMP

/// `timestampFunctionClass`.
#[derive(Debug)]
pub struct TimestampFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIMESTAMP` function class singleton (`builtin.go`).
pub static TIMESTAMP_CLASS: TimestampFunctionClass = TimestampFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Timestamp,
        min_args: 1,
        max_args: 2,
    },
};

impl FunctionClass for TimestampFunctionClass {
    // go: timestampFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_len = args.len();
        let eval_tps: &[tidb_parser::types::EvalType] = if arg_len == 2 {
            &[ETString, ETString]
        } else {
            &[ETString]
        };
        let mut fsp = get_expression_fsp(ctx, &args[0])?;
        if arg_len == 2 {
            let fsp2 = get_expression_fsp(ctx, &args[1])?;
            if fsp2 > fsp {
                fsp = fsp2;
            }
        }
        let eval_ctx = ctx.get_eval_ctx();
        let is_float = matches!(
            args[0].get_type(&*eval_ctx).get_type(),
            mysql::TypeFloat | mysql::TypeDouble | mysql::TypeNewDecimal | mysql::TypeLonglong
        );
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDatetime, eval_tps)?;
        bf.set_decimal_and_flen_for_datetime(fsp as i32);
        let mut bf = if arg_len == 2 {
            bf.with_sig(&builtinTimestamp2ArgsSig)
        } else {
            bf.with_sig(&builtinTimestamp1ArgSig)
        };
        bf.extra = SigExtra::Timestamp { is_float };
        Ok(bf)
    }
}

// glue: SigExtra::Timestamp accessor for builtinTimestamp1ArgSig / builtinTimestamp2ArgsSig
fn timestamp_is_float(extra: &SigExtra) -> bool {
    match extra {
        SigExtra::Timestamp { is_float } => *is_float,
        _ => unreachable!("expected SigExtra::Timestamp"),
    }
}

// go: builtinTimestamp1ArgSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinTimestamp1ArgSig.vecEvalTime L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Time)]
pub fn timestamp_1arg_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    s: &[u8],
) -> Result<Option<Time>, Error> {
    let tc = type_ctx(ctx);
    let fsp = get_fsp(s);
    let (tm, err) = if timestamp_is_float(&f.extra) {
        parse_time_from_float_string(&tc, s, mysql::TypeDatetime, fsp)
    } else {
        parse_time(&tc, s, mysql::TypeDatetime, fsp)
    };
    if let Err(e) = err {
        handle_invalid_time_error(ctx, e)?;
        return Ok(None);
    }
    Ok(Some(tm))
}

/// `builtinTimestamp1ArgSig` (go-tipb `ScalarFuncSig_Timestamp1Arg` = 6081).
// go: builtinTimestamp1ArgSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Timestamp)
// go: pkg/expression/builtin_time_vec.go builtinTimestamp1ArgSig.vectorized L1
pub static builtinTimestamp1ArgSig: SigDesc = SigDesc {
    name: "builtinTimestamp1ArgSig",
    pb_code: 6081,
    vectorized: true,
    drivers: TIMESTAMP_1ARG_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinTimestamp2ArgsSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinTimestamp2ArgsSig.vecEvalTime L2 (row evaluates/parses arg0 before checking arg1 NULL; vec merges buf0/buf1 NULLs up front, D08.7 spec §12.2 B)
#[eval_fn(Time, lazy)]
pub fn timestamp_2args_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let arg0 = match args.string(ctx, 0)? {
        Some(s) => s.into_owned(),
        None => return Ok(None),
    };
    let mut vec_arg1 = None;
    if f.vector() {
        let Some(s) = args.string(ctx, 1)? else {
            return Ok(None);
        };
        vec_arg1 = Some(s.into_owned());
    }
    let tc = type_ctx(ctx);
    let fsp0 = get_fsp(&arg0);
    let (tm, err) = if timestamp_is_float(&f.extra) {
        parse_time_from_float_string(&tc, &arg0, mysql::TypeDatetime, fsp0)
    } else {
        parse_time(&tc, &arg0, mysql::TypeDatetime, fsp0)
    };
    if let Err(e) = err {
        handle_invalid_time_error(ctx, e)?;
        return Ok(None);
    }
    if tm.year() == 0 {
        // MySQL won't evaluate add for date with zero year.
        return Ok(None);
    }
    let arg1 = match vec_arg1 {
        Some(s) => s,
        None => match args.string(ctx, 1)? {
            Some(s) => s.into_owned(),
            None => return Ok(None),
        },
    };
    if !is_duration(&arg1) {
        return Ok(None);
    }
    let (duration, _, err) = parse_duration(&tc, &arg1, get_fsp(&arg1));
    if let Err(e) = err {
        handle_invalid_time_error(ctx, e)?;
        return Ok(None);
    }
    let (tmp, err) = tm.add(&tc, duration);
    err?;
    Ok(Some(tmp))
}

/// `builtinTimestamp2ArgsSig` (go-tipb `ScalarFuncSig_Timestamp2Args` = 6082).
// go: builtinTimestamp2ArgsSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Timestamp)
// go: pkg/expression/builtin_time_vec.go builtinTimestamp2ArgsSig.vectorized L1
pub static builtinTimestamp2ArgsSig: SigDesc = SigDesc {
    name: "builtinTimestamp2ArgsSig",
    pb_code: 6082,
    vectorized: true,
    drivers: TIMESTAMP_2ARGS_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- DATEDIFF

/// `dateDiffFunctionClass`.
#[derive(Debug)]
pub struct DateDiffFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `DATEDIFF` function class singleton (`builtin.go`).
pub static DATE_DIFF_CLASS: DateDiffFunctionClass = DateDiffFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::DateDiff,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for DateDiffFunctionClass {
    // go: dateDiffFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            ETInt,
            &[ETDatetime, ETDatetime],
        )?;
        Ok(bf.with_sig(&builtinDateDiffSig))
    }
}

// go: builtinDateDiffSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinDateDiffSig.vecEvalInt L2 (row wraps EvalTime arg errors via handleInvalidTimeError; vec propagates VecEvalTime errors directly, D08.7 spec §12.2 A+B)
#[eval_fn(Int, lazy)]
pub fn date_diff_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let lhs = match args.time(ctx, 0) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    let rhs = match args.time(ctx, 1) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    let invalid_lhs = lhs.invalid_zero();
    let invalid_rhs = rhs.invalid_zero();
    if invalid_lhs || invalid_rhs {
        let mut last_err = Ok(());
        if invalid_lhs {
            last_err = handle_invalid_time_error(
                ctx,
                ErrWrongValue
                    .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(lhs.string())]),
            );
        }
        if invalid_rhs {
            last_err = handle_invalid_time_error(
                ctx,
                ErrWrongValue
                    .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(rhs.string())]),
            );
        }
        last_err?;
        return Ok(None);
    }
    Ok(Some(date_diff(lhs.core_time(), rhs.core_time()) as i64))
}

/// `builtinDateDiffSig` (go-tipb `ScalarFuncSig_DateDiff` = 6003).
// go: builtinDateDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinDateDiffSig.vectorized L1
pub static builtinDateDiffSig: SigDesc = SigDesc {
    name: "builtinDateDiffSig",
    pb_code: 6003,
    vectorized: true,
    drivers: DATE_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- FROM_DAYS

/// `fromDaysFunctionClass`.
#[derive(Debug)]
pub struct FromDaysFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `FROM_DAYS` function class singleton (`builtin.go`).
pub static FROM_DAYS_CLASS: FromDaysFunctionClass = FromDaysFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::FromDays,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for FromDaysFunctionClass {
    // go: fromDaysFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDatetime, &[ETInt])?;
        bf.set_decimal_and_flen_for_date();
        Ok(bf.with_sig(&builtinFromDaysSig))
    }
}

// go: builtinFromDaysSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinFromDaysSig.vecEvalTime L2 (row checks ret.Year() > 9999; vec omits it, D08.7 spec §12.2 B)
#[eval_fn(Time)]
pub fn from_days_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    n: i64,
) -> Result<Option<Time>, Error> {
    let ret = time_from_days(n);
    if !f.vector() && ret.year() > 9999 {
        return Ok(None);
    }
    Ok(Some(ret))
}

/// `builtinFromDaysSig` (go-tipb `ScalarFuncSig_FromDays` = 6106).
// go: builtinFromDaysSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinFromDaysSig.vectorized L1
pub static builtinFromDaysSig: SigDesc = SigDesc {
    name: "builtinFromDaysSig",
    pb_code: 6106,
    vectorized: true,
    drivers: FROM_DAYS_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TO_DAYS

/// `toDaysFunctionClass`.
#[derive(Debug)]
pub struct ToDaysFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TO_DAYS` function class singleton (`builtin.go`).
pub static TO_DAYS_CLASS: ToDaysFunctionClass = ToDaysFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::ToDays,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for ToDaysFunctionClass {
    // go: toDaysFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        Ok(bf.with_sig(&builtinToDaysSig))
    }
}

// go: builtinToDaysSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinToDaysSig.vecEvalInt L2 (row checks InvalidZero and wraps EvalTime error; vec propagates VecEvalTime error and omits InvalidZero, D08.7 spec §12.2 A+B)
#[eval_fn(Int, lazy)]
pub fn to_days_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let arg = match args.time(ctx, 0) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    if !f.vector() && arg.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(arg.string())]),
        )?;
        return Ok(None);
    }
    let ret = timestamp_diff_of(b"DAY", *ZeroDate, arg);
    if ret == 0 {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(arg.string())]),
        )?;
        return Ok(None);
    }
    Ok(Some(ret))
}

/// `builtinToDaysSig` (go-tipb `ScalarFuncSig_ToDays` = 6077).
// go: builtinToDaysSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinToDaysSig.vectorized L1
pub static builtinToDaysSig: SigDesc = SigDesc {
    name: "builtinToDaysSig",
    pb_code: 6077,
    vectorized: true,
    drivers: TO_DAYS_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TO_SECONDS

/// `toSecondsFunctionClass`.
#[derive(Debug)]
pub struct ToSecondsFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TO_SECONDS` function class singleton (`builtin.go`).
pub static TO_SECONDS_CLASS: ToSecondsFunctionClass = ToSecondsFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::ToSeconds,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for ToSecondsFunctionClass {
    // go: toSecondsFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        Ok(bf.with_sig(&builtinToSecondsSig))
    }
}

// go: builtinToSecondsSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinToSecondsSig.vecEvalInt L2 (row checks InvalidZero and wraps EvalTime error; vec propagates VecEvalTime error and omits InvalidZero, D08.7 spec §12.2 A+B)
#[eval_fn(Int, lazy)]
pub fn to_seconds_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let arg = match args.time(ctx, 0) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    if !f.vector() && arg.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(arg.string())]),
        )?;
        return Ok(None);
    }
    let ret = timestamp_diff_of(b"SECOND", *ZeroDate, arg);
    if ret == 0 {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(arg.string())]),
        )?;
        return Ok(None);
    }
    Ok(Some(ret))
}

/// `builtinToSecondsSig` (go-tipb `ScalarFuncSig_ToSeconds` = 6078).
// go: builtinToSecondsSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinToSecondsSig.vectorized L1
pub static builtinToSecondsSig: SigDesc = SigDesc {
    name: "builtinToSecondsSig",
    pb_code: 6078,
    vectorized: true,
    drivers: TO_SECONDS_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- LAST_DAY

/// `lastDayFunctionClass`.
#[derive(Debug)]
pub struct LastDayFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `LAST_DAY` function class singleton (`builtin.go`).
pub static LAST_DAY_CLASS: LastDayFunctionClass = LastDayFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::LastDay,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for LastDayFunctionClass {
    // go: lastDayFunctionClass.getFunction L1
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
            &[ETDatetime],
        )?;
        bf.set_decimal_and_flen_for_date();
        Ok(bf.with_sig(&builtinLastDaySig))
    }
}

// go: builtinLastDaySig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinLastDaySig.vecEvalTime L2 (row wraps EvalTime arg error via handleInvalidTimeError; vec propagates VecEvalTime error directly, D08.7 spec §12.2 A+B)
#[eval_fn(Time, lazy)]
pub fn last_day_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let arg = match args.time(ctx, 0) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    let year = arg.year();
    let month = arg.month();
    if month == 0 || (arg.day() == 0 && sql_mode(ctx).has_no_zero_date_mode()) {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(arg.string())]),
        )?;
        return Ok(None);
    }
    let last_day = get_last_day(year, month);
    let ret = new_time(
        from_date(year, month, last_day, 0, 0, 0, 0),
        mysql::TypeDate,
        DefaultFsp,
    );
    Ok(Some(ret))
}

/// `builtinLastDaySig` (go-tipb `ScalarFuncSig_LastDay` = 6084).
// go: builtinLastDaySig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinLastDaySig.vectorized L1
pub static builtinLastDaySig: SigDesc = SigDesc {
    name: "builtinLastDaySig",
    pb_code: 6084,
    vectorized: true,
    drivers: LAST_DAY_EVAL,
    args_fallback: ArgsFallback::None,
};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};
    use tidb_base::gostd::time as gotime;
    use tidb_base::mysql;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::Datum;
    use tidb_types::field_type::new_field_type;
    use tidb_types::time::{from_date, new_time};

    use crate::ast_funcs as ast;
    use crate::constant::Constant;
    use crate::context::BuildContext;
    use crate::eval::{RpnState, rt};
    use crate::expression::{EvalState, Expr, eval_expr};
    use crate::scalar_function::new_function_base;

    fn str_const(s: &str) -> crate::expression::ExprRef {
        let mut d = Datum::default();
        d.set_string(s.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
        Expr::Constant(Constant::new(d, new_field_type(mysql::TypeVarchar))).into_ref()
    }

    fn int_const(v: i64) -> crate::expression::ExprRef {
        let mut d = Datum::default();
        d.set_int64(v);
        Expr::Constant(Constant::new(d, new_field_type(mysql::TypeLonglong))).into_ref()
    }

    fn dt_const(
        y: isize,
        m: isize,
        day: isize,
        h: isize,
        min: isize,
        s: isize,
    ) -> crate::expression::ExprRef {
        let mut d = Datum::default();
        d.set_mysql_time(new_time(
            from_date(y, m, day, h, min, s, 0),
            mysql::TypeDatetime,
            0,
        ));
        Expr::Constant(Constant::new(d, new_field_type(mysql::TypeDatetime))).into_ref()
    }

    /// Verifies `TIMESTAMPADD` boundary checks under the process `gotime::local()` (including
    /// `0001`/`9999` overflow and `TZ=America/Sao_Paulo` DST gap warning/NULL handling).
    #[test]
    fn timestamp_add_local_boundaries_and_dst_gap() {
        let wh = Arc::new(new_static_warn_handler(0));
        let mut lm = tidb_sessionctx::errctx::LevelMap::default();
        lm.fill(tidb_sessionctx::errctx::LevelWarn);
        let ev = es::new_eval_context(vec![
            es::with_warn_handler(Some(Arc::clone(&wh) as _)),
            es::with_err_level_map(lm),
        ]);
        let ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        let ectx = ctx.get_eval_ctx();
        let st = EvalState::new();
        let mut input = new_chunk_with_capacity(&[new_field_type(mysql::TypeLonglong)], 1);
        input.append_int64(0, 1);

        // 1. Overflow beyond 9999-12-31 -> NULL + datetime overflow warning in both row & vec.
        let expr_hi = new_function_base(
            &*ctx,
            ast::TimestampAdd,
            new_field_type(mysql::TypeUnspecified),
            vec![
                str_const("YEAR"),
                int_const(1),
                dt_const(9999, 6, 15, 12, 0, 0),
            ],
        )
        .unwrap();
        for on in [false, true] {
            let _ = wh.truncate_warnings(0);
            let mut rpn = RpnState::default();
            let mut col = rt::empty_column();
            eval_expr(
                &*ectx, &st, &mut rpn, on, &expr_hi, ETString, &input, &mut col,
            )
            .unwrap();
            assert!(col.is_null(0), "expected NULL on >9999 overflow (vec={on})");
            assert_eq!(
                wh.warning_count(),
                1,
                "expected 1 overflow warning (vec={on})"
            );
        }

        // 2. Underflow below 0001-01-01 -> NULL + datetime overflow warning.
        let expr_lo = new_function_base(
            &*ctx,
            ast::TimestampAdd,
            new_field_type(mysql::TypeUnspecified),
            vec![str_const("YEAR"), int_const(-1), dt_const(1, 1, 1, 0, 0, 0)],
        )
        .unwrap();
        for on in [false, true] {
            let _ = wh.truncate_warnings(0);
            let mut rpn = RpnState::default();
            let mut col = rt::empty_column();
            eval_expr(
                &*ectx, &st, &mut rpn, on, &expr_lo, ETString, &input, &mut col,
            )
            .unwrap();
            assert!(
                col.is_null(0),
                "expected NULL on <0001 underflow (vec={on})"
            );
            assert_eq!(
                wh.warning_count(),
                1,
                "expected 1 underflow warning (vec={on})"
            );
        }

        // 3. Sao Paulo DST spring-forward gap (`2018-11-04 00:30:00`):
        //    verify row == vec parity and exact Go `time.Local` match under both UTC and
        //    `TZ=America/Sao_Paulo`.
        let expr_gap = new_function_base(
            &*ctx,
            ast::TimestampAdd,
            new_field_type(mysql::TypeUnspecified),
            vec![
                str_const("HOUR"),
                int_const(2),
                dt_const(2018, 11, 4, 0, 30, 0),
            ],
        )
        .unwrap();
        let mut rpn = RpnState::default();
        let mut col_row = rt::empty_column();
        let mut col_vec = rt::empty_column();
        let _ = wh.truncate_warnings(0);
        eval_expr(
            &*ectx,
            &st,
            &mut rpn,
            false,
            &expr_gap,
            ETString,
            &input,
            &mut col_row,
        )
        .unwrap();
        eval_expr(
            &*ectx,
            &st,
            &mut rpn,
            true,
            &expr_gap,
            ETString,
            &input,
            &mut col_vec,
        )
        .unwrap();
        assert_eq!(col_row.is_null(0), col_vec.is_null(0));
        // Check Go's exact local-zone behavior directly: in `TZ=America/Sao_Paulo`,
        // `2018-11-04 00:30:00` is inside the DST spring-forward gap so `GoTime(time.Local)`
        // returns an error -> warning + NULL; in `UTC`, it succeeds and adds 2 hours.
        let (local_t, err) = new_time(from_date(2018, 11, 4, 0, 30, 0, 0), mysql::TypeDatetime, 0)
            .go_time(&gotime::local());
        if err.is_err() {
            assert!(col_row.is_null(0), "expected NULL on local DST gap (row)");
            assert!(col_vec.is_null(0), "expected NULL on local DST gap (vec)");
            assert_eq!(wh.warning_count(), 2, "expected 1 warning per row/vec eval");
        } else {
            assert!(!col_row.is_null(0));
            assert_eq!(col_row.get_bytes(0), col_vec.get_bytes(0));
            let expected = local_t.add(2 * gotime::HOUR);
            let (eh, em, es) = expected.clock();
            assert_eq!(
                std::str::from_utf8(col_row.get_bytes(0)).unwrap(),
                format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                    expected.year(),
                    expected.month(),
                    expected.day(),
                    eh,
                    em,
                    es
                )
            );
        }
    }
}
