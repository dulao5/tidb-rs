//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec.go
//!
//! Date/time part extraction & weekday/month name functions (block D08.7, slice `TIME3` of
//! `specs/D08.7-time-funcs/spec.md`):
//!
//! - `dateFunctionClass` / `builtinDateSig`
//! - `hourFunctionClass` / `builtinHourSig`
//! - `minuteFunctionClass` / `builtinMinuteSig`
//! - `secondFunctionClass` / `builtinSecondSig`
//! - `microSecondFunctionClass` / `builtinMicroSecondSig`
//! - `monthFunctionClass` / `builtinMonthSig`
//! - `monthNameFunctionClass` / `builtinMonthNameSig`
//! - `dayNameFunctionClass` / `builtinDayNameSig`
//! - `dayOfMonthFunctionClass` / `builtinDayOfMonthSig` (`DAY`, `DAYOFMONTH`)
//! - `dayOfWeekFunctionClass` / `builtinDayOfWeekSig`
//! - `dayOfYearFunctionClass` / `builtinDayOfYearSig`
//! - `weekDayFunctionClass` / `builtinWeekDaySig`
//! - `weekOfYearFunctionClass` / `builtinWeekOfYearSig`
//! - `yearFunctionClass` / `builtinYearSig`
//! - `timeFunctionClass` / `builtinTimeSig`
//! - `quarterFunctionClass` / `builtinQuarterSig`

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::mysql;
use tidb_chunk::{Chunk, Column, Row};
use tidb_expression_macros::eval_fn;
use tidb_parser::types::{ETDatetime, ETDuration, ETInt, ETString};
use tidb_types::errors::{DateTimeStr, ErrTruncatedWrongVal, ErrWrongValue};
use tidb_types::fsp::{UnspecifiedFsp, check_fsp};
use tidb_types::time::{Duration, MonthNames, Time, WeekdayNames, from_date, parse_duration};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, sql_mode, type_ctx};
use crate::errors::handle_invalid_time_error;
use crate::eval::{
    ArgColumnFn, Args, ArgsFallback, BuiltinFunc, ImplicitNumericDrivers, SigDesc, SigDrivers,
    SigView, rt,
};
use crate::expression::{EvalState, ExprRef};

/// Shared `ArgsFallback::OwnArgs` vector driver for `HOUR`/`MINUTE`/`SECOND`/`MICROSECOND`:
/// evaluates `args[0]` as `ETDuration` and falls back to row-by-row `eval_int` on error
/// (matching Go `vecEvalIntByRows`).
// glue: shared vector driver for HOUR / MINUTE / SECOND / MICROSECOND (D08.7 spec §12.2 A)
fn eval_duration_part_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
    extract: fn(Duration) -> isize,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    if eval_arg(0, &mut buf).is_err() {
        result.resize_int64(n, false);
        for i in 0..n {
            match b.eval_int(ctx, st, input.get_row(i))? {
                Some(v) => result.int64s_mut()[i] = v.into(),
                None => result.set_null(i, true),
            }
        }
        return Ok(());
    }
    result.resize_int64(n, false);
    result.merge_nulls(&[&buf]);
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        result.int64s_mut()[i] = (extract(buf.get_duration(i, UnspecifiedFsp)) as i64).into();
    }
    Ok(())
}

/// Unreachable placeholder for `SigDrivers::Int::vec` on `ArgsFallback::OwnArgs` signatures
/// (dispatched via `RpnNode::RowFallback` -> `OwnArgs`).
// glue: placeholder vector fn for OwnArgs signatures
fn own_args_int_vec_placeholder(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _cols: &[&Column],
    _result: &mut Column,
) -> Result<(), Error> {
    unreachable!("OwnArgs signature must be dispatched via RpnNode::RowFallback")
}

// ---------------------------------------------------------------- DATE

/// `dateFunctionClass`.
#[derive(Debug)]
pub struct DateFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `DATE` function class singleton (`builtin.go`).
pub static DATE_CLASS: DateFunctionClass = DateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Date,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for DateFunctionClass {
    // go: dateFunctionClass.getFunction L1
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
        Ok(bf.with_sig(&builtinDateSig))
    }
}

// go: builtinDateSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinDateSig.vecEvalTime L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error directly)
#[eval_fn(Time, lazy)]
pub fn date_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let mut expr = match args.time(ctx, 0) {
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
    if expr.is_zero() && sql_mode(ctx).has_no_zero_date_mode() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(expr.string())]),
        )?;
        return Ok(None);
    }
    expr.set_core_time(from_date(expr.year(), expr.month(), expr.day(), 0, 0, 0, 0));
    expr.set_type(mysql::TypeDate);
    Ok(Some(expr))
}

/// `builtinDateSig` (go-tipb `ScalarFuncSig_Date` = 6012).
// go: builtinDateSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinDateSig.vectorized L1
pub static builtinDateSig: SigDesc = SigDesc {
    name: "builtinDateSig",
    pb_code: 6012,
    vectorized: true,
    drivers: DATE_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- HOUR

/// `hourFunctionClass`.
#[derive(Debug)]
pub struct HourFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `HOUR` function class singleton (`builtin.go`).
pub static HOUR_CLASS: HourFunctionClass = HourFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Hour,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for HourFunctionClass {
    // go: hourFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDuration])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(3);
        tp.set_decimal(0);
        Ok(bf.with_sig(&builtinHourSig))
    }
}

// go: builtinHourSig.evalInt L1
fn hour_eval_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    // ignore error and return NULL
    match b.arg(0).eval_duration(ctx, st, row) {
        Ok(Some(dur)) => Ok(Some(dur.hour() as i64)),
        Ok(None) | Err(_) => Ok(None),
    }
}

// go: pkg/expression/builtin_time_vec.go builtinHourSig.vecEvalInt L1
fn hour_eval_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    eval_duration_part_vec(b, ctx, st, eval_arg, input, result, Duration::hour)
}

/// `builtinHourSig` (go-tipb `ScalarFuncSig_Hour` = 6013).
// go: builtinHourSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinHourSig.vectorized L1
pub static builtinHourSig: SigDesc = SigDesc {
    name: "builtinHourSig",
    pb_code: 6013,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: hour_eval_row,
        vec: own_args_int_vec_placeholder,
        args: &[ETDuration],
    },
    args_fallback: ArgsFallback::OwnArgs(hour_eval_vec),
};

// ---------------------------------------------------------------- MINUTE

/// `minuteFunctionClass`.
#[derive(Debug)]
pub struct MinuteFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `MINUTE` function class singleton (`builtin.go`).
pub static MINUTE_CLASS: MinuteFunctionClass = MinuteFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Minute,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for MinuteFunctionClass {
    // go: minuteFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDuration])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(2);
        tp.set_decimal(0);
        Ok(bf.with_sig(&builtinMinuteSig))
    }
}

// go: builtinMinuteSig.evalInt L1
fn minute_eval_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    // ignore error and return NULL
    match b.arg(0).eval_duration(ctx, st, row) {
        Ok(Some(dur)) => Ok(Some(dur.minute() as i64)),
        Ok(None) | Err(_) => Ok(None),
    }
}

// go: pkg/expression/builtin_time_vec.go builtinMinuteSig.vecEvalInt L1
fn minute_eval_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    eval_duration_part_vec(b, ctx, st, eval_arg, input, result, Duration::minute)
}

/// `builtinMinuteSig` (go-tipb `ScalarFuncSig_Minute` = 6014).
// go: builtinMinuteSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinMinuteSig.vectorized L1
pub static builtinMinuteSig: SigDesc = SigDesc {
    name: "builtinMinuteSig",
    pb_code: 6014,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: minute_eval_row,
        vec: own_args_int_vec_placeholder,
        args: &[ETDuration],
    },
    args_fallback: ArgsFallback::OwnArgs(minute_eval_vec),
};

// ---------------------------------------------------------------- SECOND

/// `secondFunctionClass`.
#[derive(Debug)]
pub struct SecondFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `SECOND` function class singleton (`builtin.go`).
pub static SECOND_CLASS: SecondFunctionClass = SecondFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Second,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for SecondFunctionClass {
    // go: secondFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDuration])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(2);
        tp.set_decimal(0);
        Ok(bf.with_sig(&builtinSecondSig))
    }
}

// go: builtinSecondSig.evalInt L1
fn second_eval_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    // ignore error and return NULL
    match b.arg(0).eval_duration(ctx, st, row) {
        Ok(Some(dur)) => Ok(Some(dur.second() as i64)),
        Ok(None) | Err(_) => Ok(None),
    }
}

// go: pkg/expression/builtin_time_vec.go builtinSecondSig.vecEvalInt L1
fn second_eval_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    eval_duration_part_vec(b, ctx, st, eval_arg, input, result, Duration::second)
}

/// `builtinSecondSig` (go-tipb `ScalarFuncSig_Second` = 6015).
// go: builtinSecondSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinSecondSig.vectorized L1
pub static builtinSecondSig: SigDesc = SigDesc {
    name: "builtinSecondSig",
    pb_code: 6015,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: second_eval_row,
        vec: own_args_int_vec_placeholder,
        args: &[ETDuration],
    },
    args_fallback: ArgsFallback::OwnArgs(second_eval_vec),
};

// ---------------------------------------------------------------- MICROSECOND

/// `microSecondFunctionClass`.
#[derive(Debug)]
pub struct MicroSecondFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `MICROSECOND` function class singleton (`builtin.go`).
pub static MICRO_SECOND_CLASS: MicroSecondFunctionClass = MicroSecondFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::MicroSecond,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for MicroSecondFunctionClass {
    // go: microSecondFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDuration])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(6);
        tp.set_decimal(0);
        Ok(bf.with_sig(&builtinMicroSecondSig))
    }
}

// go: builtinMicroSecondSig.evalInt L1
fn micro_second_eval_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    // ignore error and return NULL
    match b.arg(0).eval_duration(ctx, st, row) {
        Ok(Some(dur)) => Ok(Some(dur.micro_second() as i64)),
        Ok(None) | Err(_) => Ok(None),
    }
}

// go: pkg/expression/builtin_time_vec.go builtinMicroSecondSig.vecEvalInt L1
fn micro_second_eval_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    eval_duration_part_vec(b, ctx, st, eval_arg, input, result, Duration::micro_second)
}

/// `builtinMicroSecondSig` (go-tipb `ScalarFuncSig_MicroSecond` = 6016).
// go: builtinMicroSecondSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinMicroSecondSig.vectorized L1
pub static builtinMicroSecondSig: SigDesc = SigDesc {
    name: "builtinMicroSecondSig",
    pb_code: 6016,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: micro_second_eval_row,
        vec: own_args_int_vec_placeholder,
        args: &[ETDuration],
    },
    args_fallback: ArgsFallback::OwnArgs(micro_second_eval_vec),
};

// ---------------------------------------------------------------- MONTH

/// `monthFunctionClass`.
#[derive(Debug)]
pub struct MonthFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `MONTH` function class singleton (`builtin.go`).
pub static MONTH_CLASS: MonthFunctionClass = MonthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Month,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for MonthFunctionClass {
    // go: monthFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(2);
        tp.set_decimal(0);
        Ok(bf.with_sig(&builtinMonthSig))
    }
}

// go: builtinMonthSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinMonthSig.vecEvalInt L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error directly)
#[eval_fn(Int, lazy)]
pub fn month_eval(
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
    Ok(Some(date.month() as i64))
}

/// `builtinMonthSig` (go-tipb `ScalarFuncSig_Month` = 6017).
// go: builtinMonthSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinMonthSig.vectorized L1
pub static builtinMonthSig: SigDesc = SigDesc {
    name: "builtinMonthSig",
    pb_code: 6017,
    vectorized: true,
    drivers: MONTH_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- MONTHNAME

/// `monthNameFunctionClass`.
#[derive(Debug)]
pub struct MonthNameFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `MONTHNAME` function class singleton (`builtin.go`).
pub static MONTH_NAME_CLASS: MonthNameFunctionClass = MonthNameFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::MonthName,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for MonthNameFunctionClass {
    // go: monthNameFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETDatetime])?;
        let (chs, coll) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&coll);
        tp.set_flen(10);
        Ok(bf.with_sig(&builtinMonthNameSig))
    }
}

// go: builtinMonthNameSig.evalString L1
// go: pkg/expression/builtin_time_vec.go builtinMonthNameSig.vecEvalString L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error directly)
#[eval_fn(String, lazy)]
pub fn month_name_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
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
    let mon = arg.month();
    if (arg.is_zero() && sql_mode(ctx).has_no_zero_date_mode())
        || mon < 0
        || (mon as usize) > MonthNames.len()
    {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(arg.string())]),
        )?;
        return Ok(None);
    } else if mon == 0 || arg.is_zero() {
        return Ok(None);
    }
    out.extend_from_slice(MonthNames[(mon - 1) as usize].as_bytes());
    Ok(Some(()))
}

/// `builtinMonthNameSig` (go-tipb `ScalarFuncSig_MonthName` = 6018).
// go: builtinMonthNameSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinMonthNameSig.vectorized L1
pub static builtinMonthNameSig: SigDesc = SigDesc {
    name: "builtinMonthNameSig",
    pb_code: 6018,
    vectorized: true,
    drivers: MONTH_NAME_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- DAYNAME

/// `dayNameFunctionClass`.
#[derive(Debug)]
pub struct DayNameFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `DAYNAME` function class singleton (`builtin.go`).
pub static DAY_NAME_CLASS: DayNameFunctionClass = DayNameFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::DayName,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for DayNameFunctionClass {
    // go: dayNameFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETDatetime])?;
        let (chs, coll) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&coll);
        tp.set_flen(10);
        Ok(bf.with_sig(&builtinDayNameSig))
    }
}

// go: builtinDayNameSig.evalIndex L1
fn day_name_eval_index(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let Some(arg) = b.arg(0).eval_time(ctx, st, row)? else {
        return Ok(None);
    };
    if arg.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(arg.string())]),
        )?;
        return Ok(None);
    }
    // Monday is 0, ... Sunday = 6 in MySQL,
    // but in Go Sunday is 0, ... Saturday is 6.
    Ok(Some((arg.weekday() + 6) % 7))
}

// go: builtinDayNameSig.evalString L1
fn day_name_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(idx) = day_name_eval_index(b, ctx, st, row)? else {
        return Ok(None);
    };
    Ok(Some(WeekdayNames[idx as usize].as_bytes().to_vec()))
}

// go: builtinDayNameSig.evalReal L1
fn day_name_eval_real(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<f64>, Error> {
    let Some(idx) = day_name_eval_index(b, ctx, st, row)? else {
        return Ok(None);
    };
    Ok(Some(idx as f64))
}

// go: builtinDayNameSig.evalInt L1
fn day_name_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    day_name_eval_index(b, ctx, st, row)
}

// go: pkg/expression/builtin_time_vec.go builtinDayNameSig.vecEvalIndex L1
fn day_name_vec_eval_index(
    ctx: &dyn EvalContext,
    n: usize,
    buf: &Column,
    mut emit: impl FnMut(usize, Option<usize>),
) -> Result<(), Error> {
    for i in 0..n {
        if buf.is_null(i) {
            emit(i, None);
            continue;
        }
        let d = buf.get_time(i);
        if d.invalid_zero() {
            handle_invalid_time_error(
                ctx,
                ErrWrongValue
                    .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(d.string())]),
            )?;
            emit(i, None);
            continue;
        }
        let res = ((d.weekday() + 6) % 7) as usize;
        emit(i, Some(res));
    }
    Ok(())
}

// go: pkg/expression/builtin_time_vec.go builtinDayNameSig.vecEvalString L1
fn day_name_vec_eval_string(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    result.reserve_string(n);
    day_name_vec_eval_index(ctx, n, cols[0], |_i, res| match res {
        Some(idx) => result.append_string(WeekdayNames[idx].as_bytes()),
        None => result.append_null(),
    })
}

// go: pkg/expression/builtin_time_vec.go builtinDayNameSig.vecEvalReal L1
fn day_name_vec_eval_real(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    result.resize_float64(n, false);
    day_name_vec_eval_index(ctx, n, cols[0], |i, res| match res {
        Some(idx) => result.float64s_mut()[i] = (idx as f64).into(),
        None => result.set_null(i, true),
    })
}

// go: pkg/expression/builtin_time_vec.go builtinDayNameSig.vecEvalInt L1
fn day_name_vec_eval_int(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    result.resize_int64(n, false);
    day_name_vec_eval_index(ctx, n, cols[0], |i, res| match res {
        Some(idx) => result.int64s_mut()[i] = (idx as i64).into(),
        None => result.set_null(i, true),
    })
}

static DAY_NAME_IMPLICIT: ImplicitNumericDrivers = ImplicitNumericDrivers {
    int_row: day_name_eval_int,
    int_vec: day_name_vec_eval_int,
    real_row: day_name_eval_real,
    real_vec: day_name_vec_eval_real,
};

/// `builtinDayNameSig` (go-tipb `ScalarFuncSig_DayName` = 6021).
// go: builtinDayNameSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinDayNameSig.vectorized L1
pub static builtinDayNameSig: SigDesc = SigDesc {
    name: "builtinDayNameSig",
    pb_code: 6021,
    vectorized: true,
    drivers: SigDrivers::StringWithImplicitNumeric {
        row: day_name_eval_string,
        vec: day_name_vec_eval_string,
        args: &[ETDatetime],
        implicit: &DAY_NAME_IMPLICIT,
    },
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- DAY / DAYOFMONTH

/// `dayOfMonthFunctionClass`.
#[derive(Debug)]
pub struct DayOfMonthFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `DAY` function class singleton (`builtin.go`).
pub static DAY_CLASS: DayOfMonthFunctionClass = DayOfMonthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Day,
        min_args: 1,
        max_args: 1,
    },
};

/// `DAYOFMONTH` function class singleton (`builtin.go`).
pub static DAY_OF_MONTH_CLASS: DayOfMonthFunctionClass = DayOfMonthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::DayOfMonth,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for DayOfMonthFunctionClass {
    // go: dayOfMonthFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        Arc::make_mut(&mut bf.tp).set_flen(2);
        Ok(bf.with_sig(&builtinDayOfMonthSig))
    }
}

// go: builtinDayOfMonthSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinDayOfMonthSig.vecEvalInt L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error directly)
#[eval_fn(Int, lazy)]
pub fn day_of_month_eval(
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
    Ok(Some(arg.day() as i64))
}

/// `builtinDayOfMonthSig` (go-tipb `ScalarFuncSig_DayOfMonth` = 6022).
// go: builtinDayOfMonthSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinDayOfMonthSig.vectorized L1
pub static builtinDayOfMonthSig: SigDesc = SigDesc {
    name: "builtinDayOfMonthSig",
    pb_code: 6022,
    vectorized: true,
    drivers: DAY_OF_MONTH_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- DAYOFWEEK

/// `dayOfWeekFunctionClass`.
#[derive(Debug)]
pub struct DayOfWeekFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `DAYOFWEEK` function class singleton (`builtin.go`).
pub static DAY_OF_WEEK_CLASS: DayOfWeekFunctionClass = DayOfWeekFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::DayOfWeek,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for DayOfWeekFunctionClass {
    // go: dayOfWeekFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinDayOfWeekSig))
    }
}

// go: builtinDayOfWeekSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinDayOfWeekSig.vecEvalInt L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error directly)
#[eval_fn(Int, lazy)]
pub fn day_of_week_eval(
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
    if arg.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(arg.string())]),
        )?;
        return Ok(None);
    }
    // 1 is Sunday, 2 is Monday, ..., 7 is Saturday
    Ok(Some(arg.weekday() + 1))
}

/// `builtinDayOfWeekSig` (go-tipb `ScalarFuncSig_DayOfWeek` = 6023).
// go: builtinDayOfWeekSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinDayOfWeekSig.vectorized L1
pub static builtinDayOfWeekSig: SigDesc = SigDesc {
    name: "builtinDayOfWeekSig",
    pb_code: 6023,
    vectorized: true,
    drivers: DAY_OF_WEEK_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- DAYOFYEAR

/// `dayOfYearFunctionClass`.
#[derive(Debug)]
pub struct DayOfYearFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `DAYOFYEAR` function class singleton (`builtin.go`).
pub static DAY_OF_YEAR_CLASS: DayOfYearFunctionClass = DayOfYearFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::DayOfYear,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for DayOfYearFunctionClass {
    // go: dayOfYearFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        Arc::make_mut(&mut bf.tp).set_flen(3);
        Ok(bf.with_sig(&builtinDayOfYearSig))
    }
}

// go: builtinDayOfYearSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinDayOfYearSig.vecEvalInt L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error directly)
#[eval_fn(Int, lazy)]
pub fn day_of_year_eval(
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
    if arg.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(arg.string())]),
        )?;
        return Ok(None);
    }
    Ok(Some(arg.year_day() as i64))
}

/// `builtinDayOfYearSig` (go-tipb `ScalarFuncSig_DayOfYear` = 6024).
// go: builtinDayOfYearSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinDayOfYearSig.vectorized L1
pub static builtinDayOfYearSig: SigDesc = SigDesc {
    name: "builtinDayOfYearSig",
    pb_code: 6024,
    vectorized: true,
    drivers: DAY_OF_YEAR_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- WEEKDAY

/// `weekDayFunctionClass`.
#[derive(Debug)]
pub struct WeekDayFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `WEEKDAY` function class singleton (`builtin.go`).
pub static WEEK_DAY_CLASS: WeekDayFunctionClass = WeekDayFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Weekday,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for WeekDayFunctionClass {
    // go: weekDayFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinWeekDaySig))
    }
}

// go: builtinWeekDaySig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinWeekDaySig.vecEvalInt L2 (row checks IsZero||InvalidZero and downgrades args[0] error; vec checks only IsZero and propagates VecEvalTime error, D08.7 spec §12.2 B)
#[eval_fn(Int, lazy)]
pub fn week_day_eval(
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
    let is_invalid = if f.vector() {
        date.is_zero()
    } else {
        date.is_zero() || date.invalid_zero()
    };
    if is_invalid {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(date.string())]),
        )?;
        return Ok(None);
    }
    Ok(Some((date.weekday() + 6) % 7))
}

/// `builtinWeekDaySig` (go-tipb `ScalarFuncSig_WeekDay` = 6027).
// go: builtinWeekDaySig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinWeekDaySig.vectorized L1
pub static builtinWeekDaySig: SigDesc = SigDesc {
    name: "builtinWeekDaySig",
    pb_code: 6027,
    vectorized: true,
    drivers: WEEK_DAY_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- WEEKOFYEAR

/// `weekOfYearFunctionClass`.
#[derive(Debug)]
pub struct WeekOfYearFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `WEEKOFYEAR` function class singleton (`builtin.go`).
pub static WEEK_OF_YEAR_CLASS: WeekOfYearFunctionClass = WeekOfYearFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::WeekOfYear,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for WeekOfYearFunctionClass {
    // go: weekOfYearFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(2);
        tp.set_decimal(0);
        Ok(bf.with_sig(&builtinWeekOfYearSig))
    }
}

// go: builtinWeekOfYearSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinWeekOfYearSig.vecEvalInt L2 (row checks IsZero||InvalidZero and downgrades args[0] error; vec checks only IsZero and propagates VecEvalTime error, D08.7 spec §12.2 B)
#[eval_fn(Int, lazy)]
pub fn week_of_year_eval(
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
    let is_invalid = if f.vector() {
        date.is_zero()
    } else {
        date.is_zero() || date.invalid_zero()
    };
    if is_invalid {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(date.string())]),
        )?;
        return Ok(None);
    }
    Ok(Some(date.week(3) as i64))
}

/// `builtinWeekOfYearSig` (go-tipb `ScalarFuncSig_WeekOfYear` = 6028).
// go: builtinWeekOfYearSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinWeekOfYearSig.vectorized L1
pub static builtinWeekOfYearSig: SigDesc = SigDesc {
    name: "builtinWeekOfYearSig",
    pb_code: 6028,
    vectorized: true,
    drivers: WEEK_OF_YEAR_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- YEAR

/// `yearFunctionClass`.
#[derive(Debug)]
pub struct YearFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `YEAR` function class singleton (`builtin.go`).
pub static YEAR_CLASS: YearFunctionClass = YearFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Year,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for YearFunctionClass {
    // go: yearFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(4);
        tp.set_decimal(0);
        Ok(bf.with_sig(&builtinYearSig))
    }
}

// go: builtinYearSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinYearSig.vecEvalInt L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error directly)
#[eval_fn(Int, lazy)]
pub fn year_eval(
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
    Ok(Some(date.year() as i64))
}

/// `builtinYearSig` (go-tipb `ScalarFuncSig_Year` = 6029).
// go: builtinYearSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinYearSig.vectorized L1
pub static builtinYearSig: SigDesc = SigDesc {
    name: "builtinYearSig",
    pb_code: 6029,
    vectorized: true,
    drivers: YEAR_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIME

/// `timeFunctionClass`.
#[derive(Debug)]
pub struct TimeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIME` function class singleton (`builtin.go`).
pub static TIME_CLASS: TimeFunctionClass = TimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Time,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for TimeFunctionClass {
    // go: timeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let fsp = crate::builtin_time::get_expression_fsp(ctx, &args[0])?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETDuration, &[ETString])?;
        bf.set_decimal_and_flen_for_time(fsp as i32);
        Ok(bf.with_sig(&builtinTimeSig))
    }
}

// go: builtinTimeSig.evalDuration L1
// go: pkg/expression/builtin_time_vec.go builtinTimeSig.vecEvalDuration L2 (the vector driver of this body, M-EVAL)
#[eval_fn(Duration)]
pub fn time_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    expr: &[u8],
) -> Result<Option<Duration>, Error> {
    let fsp = expr
        .iter()
        .position(|&b| b == b'.')
        .map_or(0, |idx| expr.len() - idx - 1);
    let (fsp, err) = check_fsp(fsp as isize);
    err?;

    let tc = type_ctx(ctx);
    let (res, _is_null, err) = parse_duration(&tc, expr, fsp);
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.handle_truncate(Err(e))?;
        } else {
            return Err(e);
        }
    }
    Ok(Some(res))
}

/// `builtinTimeSig` (go-tipb `ScalarFuncSig_Time` = 6038).
// go: builtinTimeSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinTimeSig.vectorized L1
pub static builtinTimeSig: SigDesc = SigDesc {
    name: "builtinTimeSig",
    pb_code: 6038,
    vectorized: true,
    drivers: TIME_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- QUARTER

/// `quarterFunctionClass`.
#[derive(Debug)]
pub struct QuarterFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `QUARTER` function class singleton (`builtin.go`).
pub static QUARTER_CLASS: QuarterFunctionClass = QuarterFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Quarter,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for QuarterFunctionClass {
    // go: quarterFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETDatetime])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinQuarterSig))
    }
}

// go: builtinQuarterSig.evalInt L1
// go: pkg/expression/builtin_time_vec.go builtinQuarterSig.vecEvalInt L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error directly)
#[eval_fn(Int, lazy)]
pub fn quarter_eval(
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
    Ok(Some(((date.month() + 2) / 3) as i64))
}

/// `builtinQuarterSig` (go-tipb `ScalarFuncSig_Quarter` = 6073).
// go: builtinQuarterSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinQuarterSig.vectorized L1
pub static builtinQuarterSig: SigDesc = SigDesc {
    name: "builtinQuarterSig",
    pb_code: 6073,
    vectorized: true,
    drivers: QUARTER_EVAL,
    args_fallback: ArgsFallback::None,
};
