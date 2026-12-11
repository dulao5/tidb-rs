//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec.go
//!
//! Calendar constructor, period arithmetic, seconds conversion, and week/yearweek functions
//! (block D08.7, slice `TIME7` of `specs/D08.7-time-funcs/spec.md`):
//!
//! - `makeDateFunctionClass` / `builtinMakeDateSig`
//! - `makeTimeFunctionClass` / `builtinMakeTimeSig` (`makeTime`, `getVecIntParam`)
//! - `periodAddFunctionClass` / `builtinPeriodAddSig` + `validPeriod`, `period2Month`, `month2Period`
//! - `periodDiffFunctionClass` / `builtinPeriodDiffSig`
//! - `secToTimeFunctionClass` / `builtinSecToTimeSig`
//! - `timeToSecFunctionClass` / `builtinTimeToSecSig`
//! - `weekFunctionClass` / `builtinWeekWithModeSig`, `builtinWeekWithoutModeSig`
//! - `yearWeekFunctionClass` / `builtinYearWeekWithModeSig`, `builtinYearWeekWithoutModeSig`

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::conv::{f64_to_i64, f64_to_u64};
use tidb_base::gostd::strconv::{atoi, format_float};
use tidb_base::mysql;
use tidb_chunk::{Chunk, Column, Row};
use tidb_expression_macros::eval_fn;
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETReal, ETString, UnspecifiedLength,
};
use tidb_types::context::Context as TypesContext;
use tidb_types::errors::{DateTimeStr, ErrInvalidWeekModeFormat, ErrWrongValue};
use tidb_types::fsp::{MaxFsp, MinFsp, UnspecifiedFsp};
use tidb_types::time::{
    Duration, Time, ZeroDate, from_date, new_time, parse_duration, time_from_days,
    timestamp_diff_of,
};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, type_ctx};
use crate::errors::{errIncorrectArgs, errTruncatedWrongValue, handle_invalid_time_error};
use crate::eval::{ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigView, rt};
use crate::expression::{EvalState, ExprRef};

// ---------------------------------------------------------------- shared OwnArgs placeholders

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

// ---------------------------------------------------------------- WEEK

/// `weekFunctionClass`.
#[derive(Debug)]
pub struct WeekFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `WEEK` function class singleton (`builtin.go`).
pub static WEEK_CLASS: WeekFunctionClass = WeekFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Week,
        min_args: 1,
        max_args: 2,
    },
};

impl FunctionClass for WeekFunctionClass {
    // go: weekFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_len = args.len();
        let arg_tps: &[tidb_parser::types::EvalType] = if arg_len == 2 {
            &[ETDatetime, ETInt]
        } else {
            &[ETDatetime]
        };
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, arg_tps)?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(2);
        tp.set_decimal(0);
        if arg_len == 2 {
            Ok(bf.with_sig(&builtinWeekWithModeSig))
        } else {
            Ok(bf.with_sig(&builtinWeekWithoutModeSig))
        }
    }
}

// go: builtinWeekWithModeSig.evalInt L1
fn week_with_mode_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let date = match b.arg(0).eval_time(ctx, st, row) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    if date.is_zero() || date.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(date.string())]),
        )?;
        return Ok(None);
    }
    let Some(mode) = b.arg(1).eval_int(ctx, st, row)? else {
        return Ok(None);
    };
    Ok(Some(date.week(mode as isize) as i64))
}

// go: pkg/expression/builtin_time_vec.go builtinWeekWithModeSig.vecEvalInt L1
fn week_with_mode_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf1 = rt::empty_column();
    eval_arg(0, &mut buf1)?;
    let mut buf2 = rt::empty_column();
    eval_arg(1, &mut buf2)?;

    result.resize_int64(n, false);
    let ms = buf2.int64s();
    for (i, m) in ms.iter().enumerate().take(n) {
        if buf1.is_null(i) {
            result.set_null(i, true);
            continue;
        }
        let date = buf1.get_time(i);
        if date.is_zero() {
            handle_invalid_time_error(
                ctx,
                ErrWrongValue.gen_with_stack_by_args(vec![
                    Arg::from(DateTimeStr),
                    Arg::Bytes(date.string()),
                ]),
            )?;
            result.set_null(i, true);
            continue;
        }
        if buf2.is_null(i) {
            result.set_null(i, true);
            continue;
        }
        let mode = m.get() as isize;
        result.int64s_mut()[i] = (date.week(mode) as i64).into();
    }
    Ok(())
}

/// `builtinWeekWithModeSig` (go-tipb `ScalarFuncSig_WeekWithMode` = 6025).
// go: builtinWeekWithModeSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinWeekWithModeSig.vectorized L1
pub static builtinWeekWithModeSig: SigDesc = SigDesc {
    name: "builtinWeekWithModeSig",
    pb_code: 6025,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: week_with_mode_row,
        vec: own_args_placeholder,
        args: &[ETDatetime, ETInt],
    },
    args_fallback: ArgsFallback::OwnArgs(week_with_mode_vec),
};

// go: builtinWeekWithoutModeSig.evalInt L1
fn week_without_mode_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let date = match b.arg(0).eval_time(ctx, st, row) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    if date.is_zero() || date.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(date.string())]),
        )?;
        return Ok(None);
    }
    let mut mode = 0isize;
    let mode_str = ctx.get_default_week_format_mode();
    if !mode_str.is_empty() {
        let (parsed, err) = atoi(mode_str.as_bytes());
        if err.is_err() {
            handle_invalid_time_error(
                ctx,
                ErrInvalidWeekModeFormat.gen_with_stack_by_args(vec![Arg::from(mode_str)]),
            )?;
            return Ok(None);
        }
        mode = parsed as isize;
    }
    Ok(Some(date.week(mode) as i64))
}

// go: pkg/expression/builtin_time_vec.go builtinWeekWithoutModeSig.vecEvalInt L1
fn week_without_mode_vec(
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

    result.resize_int64(n, false);
    result.merge_nulls(&[&buf]);

    let mut mode = 0isize;
    let mode_str = ctx.get_default_week_format_mode();
    if !mode_str.is_empty() {
        let (parsed, err) = atoi(mode_str.as_bytes());
        if err.is_err() {
            return handle_invalid_time_error(
                ctx,
                ErrInvalidWeekModeFormat.gen_with_stack_by_args(vec![Arg::from(mode_str)]),
            );
        }
        mode = parsed as isize;
    }
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        let date = buf.get_time(i);
        if date.is_zero() {
            handle_invalid_time_error(
                ctx,
                ErrWrongValue.gen_with_stack_by_args(vec![
                    Arg::from(DateTimeStr),
                    Arg::Bytes(date.string()),
                ]),
            )?;
            result.set_null(i, true);
            continue;
        }
        result.int64s_mut()[i] = (date.week(mode) as i64).into();
    }
    Ok(())
}

/// `builtinWeekWithoutModeSig` (go-tipb `ScalarFuncSig_WeekWithoutMode` = 6026).
// go: builtinWeekWithoutModeSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinWeekWithoutModeSig.vectorized L1
pub static builtinWeekWithoutModeSig: SigDesc = SigDesc {
    name: "builtinWeekWithoutModeSig",
    pb_code: 6026,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: week_without_mode_row,
        vec: own_args_placeholder,
        args: &[ETDatetime],
    },
    args_fallback: ArgsFallback::OwnArgs(week_without_mode_vec),
};

// ---------------------------------------------------------------- YEARWEEK

/// `yearWeekFunctionClass`.
#[derive(Debug)]
pub struct YearWeekFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `YEARWEEK` function class singleton (`builtin.go`).
pub static YEAR_WEEK_CLASS: YearWeekFunctionClass = YearWeekFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::YearWeek,
        min_args: 1,
        max_args: 2,
    },
};

impl FunctionClass for YearWeekFunctionClass {
    // go: yearWeekFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_len = args.len();
        let arg_tps: &[tidb_parser::types::EvalType] = if arg_len == 2 {
            &[ETDatetime, ETInt]
        } else {
            &[ETDatetime]
        };
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, arg_tps)?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(6);
        tp.set_decimal(0);
        if arg_len == 2 {
            Ok(bf.with_sig(&builtinYearWeekWithModeSig))
        } else {
            Ok(bf.with_sig(&builtinYearWeekWithoutModeSig))
        }
    }
}

// go: builtinYearWeekWithModeSig.evalInt L1
fn year_week_with_mode_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let date = match b.arg(0).eval_time(ctx, st, row) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    if date.is_zero() || date.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(date.string())]),
        )?;
        return Ok(None);
    }
    let mode = b.arg(1).eval_int(ctx, st, row)?.unwrap_or(0);
    let (year, week) = date.year_week(mode as isize);
    let res = (week + year * 100) as i64;
    if res < 0 {
        return Ok(Some(u32::MAX as i64));
    }
    Ok(Some(res))
}

// go: pkg/expression/builtin_time_vec.go builtinYearWeekWithModeSig.vecEvalInt L1
fn year_week_with_mode_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf1 = rt::empty_column();
    eval_arg(0, &mut buf1)?;
    let mut buf2 = rt::empty_column();
    eval_arg(1, &mut buf2)?;

    result.resize_int64(n, false);
    result.merge_nulls(&[&buf1]);
    let ms = buf2.int64s();
    for (i, m) in ms.iter().enumerate().take(n) {
        if result.is_null(i) {
            continue;
        }
        let date = buf1.get_time(i);
        if date.is_zero() {
            handle_invalid_time_error(
                ctx,
                ErrWrongValue.gen_with_stack_by_args(vec![
                    Arg::from(DateTimeStr),
                    Arg::Bytes(date.string()),
                ]),
            )?;
            result.set_null(i, true);
            continue;
        }
        let mode = if buf2.is_null(i) { 0 } else { m.get() as isize };
        let (year, week) = date.year_week(mode);
        let mut res = (week + year * 100) as i64;
        if res < 0 {
            res = u32::MAX as i64;
        }
        result.int64s_mut()[i] = res.into();
    }
    Ok(())
}

/// `builtinYearWeekWithModeSig` (go-tipb `ScalarFuncSig_YearWeekWithMode` = 6030).
// go: builtinYearWeekWithModeSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinYearWeekWithModeSig.vectorized L1
pub static builtinYearWeekWithModeSig: SigDesc = SigDesc {
    name: "builtinYearWeekWithModeSig",
    pb_code: 6030,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: year_week_with_mode_row,
        vec: own_args_placeholder,
        args: &[ETDatetime, ETInt],
    },
    args_fallback: ArgsFallback::OwnArgs(year_week_with_mode_vec),
};

// go: builtinYearWeekWithoutModeSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinYearWeekWithoutModeSig.vecEvalInt L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error, M-EVAL)
#[eval_fn(Int, lazy)]
pub fn year_week_without_mode_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let date = match args.time(ctx, 0) {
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
    if date.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(date.string())]),
        )?;
        return Ok(None);
    }
    let (year, week) = date.year_week(0);
    let res = (week + year * 100) as i64;
    if res < 0 {
        return Ok(Some(u32::MAX as i64));
    }
    Ok(Some(res))
}

/// `builtinYearWeekWithoutModeSig` (go-tipb `ScalarFuncSig_YearWeekWithoutMode` = 6031).
// go: builtinYearWeekWithoutModeSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinYearWeekWithoutModeSig.vectorized L1
pub static builtinYearWeekWithoutModeSig: SigDesc = SigDesc {
    name: "builtinYearWeekWithoutModeSig",
    pb_code: 6031,
    vectorized: true,
    drivers: YEAR_WEEK_WITHOUT_MODE_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- MAKEDATE

/// `makeDateFunctionClass`.
#[derive(Debug)]
pub struct MakeDateFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `MAKEDATE` function class singleton (`builtin.go`).
pub static MAKE_DATE_CLASS: MakeDateFunctionClass = MakeDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::MakeDate,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for MakeDateFunctionClass {
    // go: makeDateFunctionClass.getFunction L1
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
            &[ETInt, ETInt],
        )?;
        bf.set_decimal_and_flen_for_date();
        Ok(bf.with_sig(&builtinMakeDateSig))
    }
}

// go: builtinMakeDateSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinMakeDateSig.vecEvalTime L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Time)]
pub fn make_date_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    mut year: i64,
    day_of_year: i64,
) -> Result<Option<Time>, Error> {
    if day_of_year <= 0 || !(0..=9999).contains(&year) {
        return Ok(None);
    }
    if year < 70 {
        year += 2000;
    } else if year < 100 {
        year += 1900;
    }
    let start_time = new_time(
        from_date(year as isize, 1, 1, 0, 0, 0, 0),
        mysql::TypeDate,
        0,
    );
    let ret_timestamp = timestamp_diff_of(b"DAY", *ZeroDate, start_time);
    if ret_timestamp == 0 {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue.gen_with_stack_by_args(vec![
                Arg::from(DateTimeStr),
                Arg::Bytes(start_time.string()),
            ]),
        )?;
        return Ok(None);
    }
    let ret = time_from_days(ret_timestamp.wrapping_add(day_of_year).wrapping_sub(1));
    if ret.is_zero() || ret.year() > 9999 {
        return Ok(None);
    }
    Ok(Some(ret))
}

/// `builtinMakeDateSig` (go-tipb `ScalarFuncSig_MakeDate` = 6069).
// go: builtinMakeDateSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinMakeDateSig.vectorized L1
pub static builtinMakeDateSig: SigDesc = SigDesc {
    name: "builtinMakeDateSig",
    pb_code: 6069,
    vectorized: true,
    drivers: MAKE_DATE_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- MAKETIME

/// `makeTimeFunctionClass`.
#[derive(Debug)]
pub struct MakeTimeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `MAKETIME` function class singleton (`builtin.go`).
pub static MAKE_TIME_CLASS: MakeTimeFunctionClass = MakeTimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::MakeTime,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for MakeTimeFunctionClass {
    // go: makeTimeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg2_tp = args[2].get_type(&*eval_ctx);
        let decimal = match arg2_tp.eval_type() {
            ETInt => 0,
            ETReal | ETDecimal => {
                let d = arg2_tp.get_decimal();
                if d > 6 || d == UnspecifiedLength {
                    6
                } else {
                    d
                }
            }
            _ => 6,
        };
        drop(arg2_tp);
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            ETDuration,
            &[ETInt, ETInt, ETReal],
        )?;
        bf.set_decimal_and_flen_for_time(decimal as i32);
        Ok(bf.with_sig(&builtinMakeTimeSig))
    }
}

// go: builtinMakeTimeSig.makeTime L1
fn make_time(
    b: &BuiltinFunc,
    tc: &TypesContext,
    mut hour: i64,
    mut minute: i64,
    mut second: f64,
    hour_unsigned_flag: bool,
) -> Result<Duration, Error> {
    let mut overflow = false;
    if hour < 0 && hour_unsigned_flag {
        hour = 838;
        overflow = true;
    }
    if hour < -838 {
        hour = -838;
        overflow = true;
    } else if hour > 838 {
        hour = 838;
        overflow = true;
    }
    if (hour == -838 || hour == 838) && minute == 59 && second > 59.0 {
        overflow = true;
    }
    if overflow {
        minute = 59;
        second = 59.0;
    }
    let fsp = b.tp.get_decimal();
    let sec_str = format_float(second, b'g', -1, 64);
    let formatted = format!("{hour:02}:{minute:02}:{sec_str}");
    let (d, _, err) = parse_duration(tc, formatted.as_bytes(), fsp);
    err?;
    Ok(d)
}

// go: builtinMakeTimeSig.evalDuration L1
fn make_time_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Duration>, Error> {
    let Some(hour) = b.arg(0).eval_int(ctx, st, row)? else {
        return Ok(None);
    };
    let Some(minute) = b.arg(1).eval_int(ctx, st, row)? else {
        return Ok(None);
    };
    if !(0..60).contains(&minute) {
        return Ok(None);
    }
    let Some(second) = b.arg(2).eval_real(ctx, st, row)? else {
        return Ok(None);
    };
    if !(0.0..60.0).contains(&second) {
        return Ok(None);
    }
    let hour_unsigned = mysql::has_unsigned_flag(b.arg(0).get_type(ctx).get_flag());
    let dur = make_time(b, &type_ctx(ctx), hour, minute, second, hour_unsigned)?;
    Ok(Some(dur))
}

// go: pkg/expression/builtin_time_vec.go builtinMakeTimeSig.getVecIntParam L1
fn get_vec_int_param(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    idx: usize,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    col: &mut Column,
) -> Result<(), Error> {
    if b.arg(idx).get_type(ctx).eval_type() == ETReal {
        let mut real_buf = rt::empty_column();
        eval_arg(idx, &mut real_buf)?;
        let n = input.num_rows();
        col.resize_int64(n, false);
        col.merge_nulls(&[&real_buf]);
        let f64s = real_buf.float64s();
        for (i, f) in f64s.iter().enumerate().take(n) {
            col.int64s_mut()[i] = f64_to_i64(f.get()).into();
        }
        return Ok(());
    }
    eval_arg(idx, col)
}

// go: pkg/expression/builtin_time_vec.go builtinMakeTimeSig.vecEvalDuration L1
fn make_time_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut hours_buf = rt::empty_column();
    get_vec_int_param(b, ctx, 0, eval_arg, input, &mut hours_buf)?;
    let mut minutes_buf = rt::empty_column();
    get_vec_int_param(b, ctx, 1, eval_arg, input, &mut minutes_buf)?;
    let mut seconds_buf = rt::empty_column();
    eval_arg(2, &mut seconds_buf)?;

    result.resize_go_duration(n, false);
    result.merge_nulls(&[&hours_buf, &minutes_buf, &seconds_buf]);
    let hours = hours_buf.int64s();
    let minutes = minutes_buf.int64s();
    let seconds = seconds_buf.float64s();
    let hour_unsigned_flag = mysql::has_unsigned_flag(b.arg(0).get_type(ctx).get_flag());
    let tc = type_ctx(ctx);
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        let minute = minutes[i].get();
        let second = seconds[i].get();
        if !(0..60).contains(&minute) || !(0.0..60.0).contains(&second) {
            result.set_null(i, true);
            continue;
        }
        let dur = make_time(b, &tc, hours[i].get(), minute, second, hour_unsigned_flag)?;
        result.go_durations_mut()[i] = dur.duration.into();
    }
    Ok(())
}

/// `builtinMakeTimeSig` (go-tipb `ScalarFuncSig_MakeTime` = 6070).
// go: builtinMakeTimeSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinMakeTimeSig.vectorized L1
pub static builtinMakeTimeSig: SigDesc = SigDesc {
    name: "builtinMakeTimeSig",
    pb_code: 6070,
    vectorized: true,
    drivers: SigDrivers::Duration {
        row: make_time_row,
        vec: own_args_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(make_time_vec),
};

// ---------------------------------------------------------------- PERIOD_ADD / PERIOD_DIFF

// go: validPeriod L1
fn valid_period(p: i64) -> bool {
    !(p < 0 || p % 100 == 0 || p % 100 > 12)
}

// go: period2Month L1
fn period2_month(period: u64) -> u64 {
    if period == 0 {
        return 0;
    }
    let (mut year, month) = (period / 100, period % 100);
    if year < 70 {
        year += 2000;
    } else if year < 100 {
        year += 1900;
    }
    year.wrapping_mul(12).wrapping_add(month).wrapping_sub(1)
}

// go: month2Period L1
fn month2_period(month: u64) -> u64 {
    if month == 0 {
        return 0;
    }
    let mut year = month / 12;
    if year < 70 {
        year += 2000;
    } else if year < 100 {
        year += 1900;
    }
    year.wrapping_mul(100)
        .wrapping_add(month % 12)
        .wrapping_add(1)
}

/// `periodAddFunctionClass`.
#[derive(Debug)]
pub struct PeriodAddFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `PERIOD_ADD` function class singleton (`builtin.go`).
pub static PERIOD_ADD_CLASS: PeriodAddFunctionClass = PeriodAddFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::PeriodAdd,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for PeriodAddFunctionClass {
    // go: periodAddFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETInt, ETInt])?;
        Arc::make_mut(&mut bf.tp).set_flen(6);
        Ok(bf.with_sig(&builtinPeriodAddSig))
    }
}

// go: builtinPeriodAddSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinPeriodAddSig.vecEvalInt L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Int)]
pub fn period_add_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    p: i64,
    n: i64,
) -> Result<Option<i64>, Error> {
    if !valid_period(p) {
        return Err(errIncorrectArgs.gen_with_stack_by_args(vec![Arg::from("period_add")]));
    }
    let sum_month = (period2_month(p as u64) as i64).wrapping_add(n);
    Ok(Some(month2_period(sum_month as u64) as i64))
}

/// `builtinPeriodAddSig` (Go `periodAddFunctionClass.getFunction` leaves `pb_code = 0`).
// go: builtinPeriodAddSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinPeriodAddSig.vectorized L1
pub static builtinPeriodAddSig: SigDesc = SigDesc {
    name: "builtinPeriodAddSig",
    pb_code: 0,
    vectorized: true,
    drivers: PERIOD_ADD_EVAL,
    args_fallback: ArgsFallback::None,
};

/// `periodDiffFunctionClass`.
#[derive(Debug)]
pub struct PeriodDiffFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `PERIOD_DIFF` function class singleton (`builtin.go`).
pub static PERIOD_DIFF_CLASS: PeriodDiffFunctionClass = PeriodDiffFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::PeriodDiff,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for PeriodDiffFunctionClass {
    // go: periodDiffFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETInt, ETInt])?;
        Arc::make_mut(&mut bf.tp).set_flen(6);
        Ok(bf.with_sig(&builtinPeriodDiffSig))
    }
}

// go: builtinPeriodDiffSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinPeriodDiffSig.vecEvalInt L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Int)]
pub fn period_diff_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    p1: i64,
    p2: i64,
) -> Result<Option<i64>, Error> {
    if !valid_period(p1) || !valid_period(p2) {
        return Err(errIncorrectArgs.gen_with_stack_by_args(vec![Arg::from("period_diff")]));
    }
    Ok(Some(
        period2_month(p1 as u64).wrapping_sub(period2_month(p2 as u64)) as i64,
    ))
}

/// `builtinPeriodDiffSig` (Go `periodDiffFunctionClass.getFunction` leaves `pb_code = 0`).
// go: builtinPeriodDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinPeriodDiffSig.vectorized L1
pub static builtinPeriodDiffSig: SigDesc = SigDesc {
    name: "builtinPeriodDiffSig",
    pb_code: 0,
    vectorized: true,
    drivers: PERIOD_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- SEC_TO_TIME

/// `secToTimeFunctionClass`.
#[derive(Debug)]
pub struct SecToTimeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `SEC_TO_TIME` function class singleton (`builtin.go`).
pub static SEC_TO_TIME_CLASS: SecToTimeFunctionClass = SecToTimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::SecToTime,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for SecToTimeFunctionClass {
    // go: secToTimeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_type = args[0].get_type(&*eval_ctx);
        let mut ret_fsp = if arg_type.eval_type() == ETString {
            UnspecifiedLength
        } else {
            arg_type.get_decimal()
        };
        drop(arg_type);
        if ret_fsp > MaxFsp || ret_fsp == UnspecifiedFsp {
            ret_fsp = MaxFsp;
        } else if ret_fsp < MinFsp {
            ret_fsp = MinFsp;
        }
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDuration, &[ETReal])?;
        bf.set_decimal_and_flen_for_time(ret_fsp as i32);
        Ok(bf.with_sig(&builtinSecToTimeSig))
    }
}

// go: builtinSecToTimeSig.evalDuration L1
// go: pkg/expression/builtin_time_vec.go builtinSecToTimeSig.vecEvalDuration L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Duration)]
pub fn sec_to_time_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    mut seconds_float: f64,
) -> Result<Option<Duration>, Error> {
    let negative = if seconds_float < 0.0 {
        seconds_float = seconds_float.abs();
        "-"
    } else {
        ""
    };
    let seconds = f64_to_u64(seconds_float);
    let mut demical = seconds_float - (seconds as f64);
    let mut hour = seconds / 3600;
    let (minute, second) = if hour > 838 {
        hour = 838;
        demical = 0.0;
        let tc = type_ctx(ctx);
        tc.handle_truncate(Err(errTruncatedWrongValue.gen_with_stack_by_args(vec![
            Arg::from("time"),
            Arg::from(format_float(seconds_float, b'f', -1, 64)),
        ])))?;
        (59u64, 59u64)
    } else {
        (seconds % 3600 / 60, seconds % 60)
    };
    let second_demical = (second as f64) + demical;
    let s = format!(
        "{negative}{hour:02}:{minute:02}:{}",
        format_float(second_demical, b'f', -1, 64)
    );
    let (dur, _, err) = parse_duration(&type_ctx(ctx), s.as_bytes(), f.tp.get_decimal());
    err?;
    Ok(Some(dur))
}

/// `builtinSecToTimeSig` (go-tipb `ScalarFuncSig_SecToTime` = 6074).
// go: builtinSecToTimeSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinSecToTimeSig.vectorized L1
pub static builtinSecToTimeSig: SigDesc = SigDesc {
    name: "builtinSecToTimeSig",
    pb_code: 6074,
    vectorized: true,
    drivers: SEC_TO_TIME_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIME_TO_SEC

/// `timeToSecFunctionClass`.
#[derive(Debug)]
pub struct TimeToSecFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIME_TO_SEC` function class singleton (`builtin.go`).
pub static TIME_TO_SEC_CLASS: TimeToSecFunctionClass = TimeToSecFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TimeToSec,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for TimeToSecFunctionClass {
    // go: timeToSecFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDuration])?;
        Arc::make_mut(&mut bf.tp).set_flen(10);
        Ok(bf.with_sig(&builtinTimeToSecSig))
    }
}

// go: builtinTimeToSecSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinTimeToSecSig.vecEvalInt L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Int)]
pub fn time_to_sec_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    duration: Duration,
) -> Result<Option<i64>, Error> {
    let sign = if duration.duration >= 0 { 1i64 } else { -1i64 };
    Ok(Some(
        sign * (duration.hour() as i64 * 3600
            + duration.minute() as i64 * 60
            + duration.second() as i64),
    ))
}

/// `builtinTimeToSecSig` (go-tipb `ScalarFuncSig_TimeToSec` = 6075).
// go: builtinTimeToSecSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinTimeToSecSig.vectorized L1
pub static builtinTimeToSecSig: SigDesc = SigDesc {
    name: "builtinTimeToSecSig",
    pb_code: 6075,
    vectorized: true,
    drivers: TIME_TO_SEC_EVAL,
    args_fallback: ArgsFallback::None,
};
