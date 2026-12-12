//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec.go
//!
//! The time functions (`pkg/expression/builtin_time.go`, block D08.7), work item "EXTRACT and
//! DATE_ADD / DATE_SUB expression functions" (specs/D08.7-time-funcs/spec.md):
//!
//! - EXTRACT: `extractFunctionClass` and its three signatures
//!   `builtinExtractDatetimeFromStringSig`, `builtinExtractDatetimeSig`,
//!   `builtinExtractDurationSig` with their vector versions (spec §1–§5);
//! - DATE_ADD / DATE_SUB: `addSubDateFunctionClass` (ADDDATE, DATE_ADD, SUBDATE, DATE_SUB),
//!   `baseDateArithmetical` and its helper functions, and the signatures
//!   `builtinAddSubDateAsStringSig`, `builtinAddSubDateDatetimeAnySig`,
//!   `builtinAddSubDateDurationAnySig` with their vector versions (spec §6–§9).
//!
//! The other time functions are later parts of D08.7.
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::bytes::trim_space;
use tidb_base::gostd::strconv::format_float;
use tidb_base::gostd::time::utc;
use tidb_base::gostd::to_upper;
use tidb_base::mysql;
use tidb_base::mysql::has_unsigned_flag;
use tidb_chunk::{Chunk, Column, Row};
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
};
use tidb_sessionctx::errctx::Context as ErrCtx;
use tidb_types::core_time::add_date;
use tidb_types::errors::{
    DateTimeStr, ErrDatetimeFunctionOverflow, ErrTruncatedWrongVal, ErrWrongValue,
};
use tidb_types::fsp::{MaxFsp, MinFsp};
use tidb_types::mydecimal::{MODE_HALF_UP, MyDecimal};
use tidb_types::time::{
    Duration, Time, date_time_is_overflow, extract_datetime_num, extract_duration_num,
    extract_duration_value, from_date, from_go_time, get_fsp, is_clock_unit, is_date_format,
    is_date_unit, is_microsecond_unit, parse_datetime_str, parse_duration, parse_duration_value,
    parse_time, parse_time_from_decimal, parse_time_from_float64, parse_time_from_int64,
};
use zerocopy::little_endian::{I64, U64};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_cast::{with_type_mut, wrap_with_cast_as_string};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, err_ctx, sql_mode, type_ctx};
use crate::errors::handle_invalid_time_error;
use crate::eval::rt;
use crate::eval::{ArgColumnFn, Args, BuiltinFunc, SigDesc, SigExtra, SigView};
use crate::expression::{EvalState, ExprRef};
use tidb_expression_macros::eval_fn;

// ---------------------------------------------------------------- EXTRACT

/// `extractFunctionClass`.
#[derive(Debug)]
pub struct ExtractFunctionClass {
    /// The embedded baseFunctionClass.
    pub base: BaseFunctionClass,
}

/// The function class of `extract`.
pub static EXTRACT_CLASS: ExtractFunctionClass = ExtractFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Extract,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for ExtractFunctionClass {
    /// The unit (`args[0]`, cast to a string) is evaluated once, on an empty row, when the
    /// signature is built: a date unit reads the second argument as a DATETIME, a clock unit
    /// as a TIME, and the four `DAY_*` units (both a date and a clock unit) by the evaluation
    /// type of the second argument. The result is a BIGINT.
    // go: extractFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        mut args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;

        args[0] = wrap_with_cast_as_string(ctx, Arc::clone(&args[0]))?;
        // Go returns "" with isNull for a NULL unit: neither a clock nor a date unit.
        let unit = args[0]
            .eval_string(&*ctx.get_eval_ctx(), &EvalState::new(), Row::default())?
            .unwrap_or_default();
        let is_clock_unit = is_clock_unit(&unit);
        let is_date_unit = is_date_unit(&unit);
        let (bf, sig): (BuiltinFunc, &'static SigDesc) = if is_clock_unit && is_date_unit {
            // For unit DAY_MICROSECOND/DAY_SECOND/DAY_MINUTE/DAY_HOUR, the interpretation of the second argument depends on its evaluation type:
            // 1. Datetime/timestamp are interpreted as datetime. For example:
            // extract(day_second from datetime('2001-01-01 02:03:04')) = 120304
            // Note that MySQL 5.5+ has a bug of no day portion in the result (20304) for this case, see https://bugs.mysql.com/bug.php?id=73240.
            // 2. Time is interpreted as is. For example:
            // extract(day_second from time('02:03:04')) = 20304
            // Note that time shouldn't be implicitly cast to datetime, or else the date portion will be padded with the current date and this will adjust time portion accordingly.
            // 3. Otherwise, string/int/float are interpreted as arbitrarily either datetime or time, depending on which fits. For example:
            // extract(day_second from '2001-01-01 02:03:04') = 1020304 // datetime
            // extract(day_second from 20010101020304) = 1020304 // datetime
            // extract(day_second from '01 02:03:04') = 260304 // time
            let arg1_tp = args[1].get_type(&*ctx.get_eval_ctx()).eval_type();
            if arg1_tp == ETDatetime || arg1_tp == ETTimestamp {
                let bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETInt,
                    &[ETString, ETDatetime],
                )?;
                (bf, &builtinExtractDatetimeSig)
            } else if arg1_tp == ETDuration {
                let bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETInt,
                    &[ETString, ETDuration],
                )?;
                (bf, &builtinExtractDurationSig)
            } else {
                let mut bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETInt,
                    &[ETString, ETString],
                )?;
                // Go sets the decimal of the argument's own *FieldType; a node shared with
                // other holders is copied first (spec §4, item 1).
                with_type_mut(&mut bf.args[1], |t| t.set_decimal(MaxFsp));
                (bf, &builtinExtractDatetimeFromStringSig)
            }
        } else if is_clock_unit {
            // Clock units interpret the second argument as time.
            let bf = new_base_builtin_func_with_tp(
                ctx,
                self.base.func_name,
                args,
                ETInt,
                &[ETString, ETDuration],
            )?;
            (bf, &builtinExtractDurationSig)
        } else {
            // Date units interpret the second argument as datetime.
            let bf = new_base_builtin_func_with_tp(
                ctx,
                self.base.func_name,
                args,
                ETInt,
                &[ETString, ETDatetime],
            )?;
            (bf, &builtinExtractDatetimeSig)
        };
        Ok(bf.with_sig(sig))
    }
}

/// evalInt evals a builtinExtractDatetimeFromStringSig.
/// See https://dev.mysql.com/doc/refman/5.7/en/date-and-time-functions.html#function_extract
///
/// The string is read as a TIME first (an error if it is not one); when it also reads as a
/// DATETIME with the same clock and a year above 0, the DATETIME reading wins.
///
/// `novec`: Go's `vecEvalInt` is unreachable in v8.5.8 — `vectorized()` is false, so
/// `ScalarFunction.Vectorized()` is false for this node and every node above it, and the
/// evaluation runs the row version (its `vecEvalInt` would read the string argument as a
/// time column). The vector driver therefore returns the `baseBuiltinFunc.vecEvalInt` error,
/// so Rust has no vector path that no Go record checks (spec §2.3).
// go: builtinExtractDatetimeFromStringSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinExtractDatetimeFromStringSig.evalInt L1
// go: builtinExtractDatetimeFromStringSig.vectorized L2 (SigDesc.vectorized = false)
// go: builtinExtractDatetimeFromStringSig.vecEvalInt L2 (unreachable in v8.5.8: novec, the base error)
#[eval_fn(Int, novec)]
pub fn extract_datetime_from_string(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    unit: &[u8],
    dt_str: &[u8],
) -> Result<Option<i64>, Error> {
    let tc = type_ctx(ctx);
    if is_clock_unit(unit) && is_date_unit(unit) {
        let (dur, _, err) = parse_duration(&tc, dt_str, get_fsp(dt_str));
        err?;
        let mut res = extract_duration_num(&dur, unit)?;
        let (dt, err) = parse_datetime_str(&tc, dt_str);
        if err.is_err() {
            return Ok(Some(res));
        }
        if dt.hour() == dur.hour()
            && dt.minute() == dur.minute()
            && dt.second() == dur.second()
            && dt.year() > 0
        {
            res = extract_datetime_num(&dt, unit)?;
        }
        return Ok(Some(res));
    }

    panic!("Unexpected unit for extract")
}

/// evalInt evals a builtinExtractDatetimeSig.
/// See https://dev.mysql.com/doc/refman/5.7/en/date-and-time-functions.html#function_extract
// go: builtinExtractDatetimeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinExtractDatetimeSig.evalInt L1
// go: builtinExtractDatetimeSig.vectorized L2 (SigDesc.vectorized)
// go: builtinExtractDatetimeSig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
#[eval_fn(Int)]
pub fn extract_datetime(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    unit: &[u8],
    dt: Time,
) -> Result<Option<i64>, Error> {
    let res = extract_datetime_num(&dt, unit)?;
    Ok(Some(res))
}

/// evalInt evals a builtinExtractDurationSig.
/// See https://dev.mysql.com/doc/refman/5.7/en/date-and-time-functions.html#function_extract
///
/// The vector version gives the durations the declared fsp of the argument, as the vector
/// driver does; the fsp does not change the result.
// go: builtinExtractDurationSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinExtractDurationSig.evalInt L1
// go: builtinExtractDurationSig.vectorized L2 (SigDesc.vectorized)
// go: builtinExtractDurationSig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
#[eval_fn(Int)]
pub fn extract_duration(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    unit: &[u8],
    dur: Duration,
) -> Result<Option<i64>, Error> {
    let res = extract_duration_num(&dur, unit)?;
    Ok(Some(res))
}

/// `builtinExtractDatetimeFromStringSig` (go-tipb `ScalarFuncSig_ExtractDatetimeFromString`
/// = 6127); not vectorized in Go.
pub static builtinExtractDatetimeFromStringSig: SigDesc = SigDesc {
    name: "builtinExtractDatetimeFromStringSig",
    pb_code: 6127,
    vectorized: false,
    drivers: EXTRACT_DATETIME_FROM_STRING,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `builtinExtractDatetimeSig` (go-tipb `ScalarFuncSig_ExtractDatetime` = 6090).
pub static builtinExtractDatetimeSig: SigDesc = SigDesc {
    name: "builtinExtractDatetimeSig",
    pb_code: 6090,
    vectorized: true,
    drivers: EXTRACT_DATETIME,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `builtinExtractDurationSig` (go-tipb `ScalarFuncSig_ExtractDuration` = 6091).
pub static builtinExtractDurationSig: SigDesc = SigDesc {
    name: "builtinExtractDurationSig",
    pb_code: 6091,
    vectorized: true,
    drivers: EXTRACT_DURATION,
    args_fallback: crate::eval::ArgsFallback::None,
};

// ---------------------------------------------------------------- DATE_ADD / DATE_SUB

/// baseDateArithmetical is the base class for all "builtinAddDateXXXSig" and "builtinSubDateXXXSig",
/// which provides parameter getter and date arithmetical calculate functions.
///
/// Go's only field, `intervalRegexp` (`^[+-]?[\d]+`, compiled by `newDateArithmeticalUtil`),
/// is the fixed matcher [`BaseDateArithmetical::interval_regexp_find_string`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BaseDateArithmetical;

// go: newDateArithmeticalUtil L2 (the regexp ^[+-]?[\d]+ is a fixed matcher, no compiled state)
fn new_date_arithmetical_util() -> BaseDateArithmetical {
    BaseDateArithmetical
}

/// `funcGetDateForDateAddSub` of `builtinAddSubDateAsStringSig`: how the first argument is
/// read (the evaluation type of `args[0]` picked by `getFunction`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateArithGetDate {
    /// `getDateFromString` / `vecGetDateFromString`.
    String,
    /// `getDateFromInt` / `vecGetDateFromInt`.
    Int,
    /// `getDateFromReal` / `vecGetDateFromReal`.
    Real,
    /// `getDateFromDecimal` / `vecGetDateFromDecimal`.
    Decimal,
}

/// `funcGetIntervalForDateAddSub`: how the interval (`args[1]`) is read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateArithGetInterval {
    /// `getIntervalFromString` / `vecGetIntervalFromString`.
    String,
    /// `getIntervalFromInt` / `vecGetIntervalFromInt`.
    Int,
    /// `getIntervalFromReal` / `vecGetIntervalFromReal`.
    Real,
    /// `getIntervalFromDecimal` / `vecGetIntervalFromDecimal`.
    Decimal,
}

/// The function-pointer fields of the three `builtinAddSubDate*Sig` structs, set by
/// `addSubDateFunctionClass.getFunction` and copied by their `Clone` (D08.1 spec §3.5 (a)):
/// `getDate`/`vecGetDate` (only `builtinAddSubDateAsStringSig`), `getInterval`/
/// `vecGetInterval`, and `timeOp`/`durationOp`, which are `addTime`/`addDuration` for
/// ADDDATE / DATE_ADD and `subTime`/`subDuration` for SUBDATE / DATE_SUB.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DateArithFns {
    /// The embedded `baseDateArithmetical` (`newDateArithmeticalUtil()`).
    pub da: BaseDateArithmetical,
    /// `getDate` / `vecGetDate`; `None` for the DATETIME and TIME signatures, which read
    /// `args[0]` themselves.
    pub get_date: Option<DateArithGetDate>,
    /// `getInterval` / `vecGetInterval`.
    pub get_interval: DateArithGetInterval,
    /// `timeOp` / `durationOp` subtract (`subTime` / `subDuration`).
    pub sub: bool,
}

/// The fields of a DATE_ADD / DATE_SUB signature.
// glue: field read of SigExtra::DateArith (D08.1 spec §3.5 (a))
fn date_arith_fns(b: &BuiltinFunc) -> DateArithFns {
    match b.extra {
        SigExtra::DateArith(fns) => fns,
        _ => unreachable!("{} is not a DATE_ADD / DATE_SUB signature", b.sig.name),
    }
}

/// `strings.ToUpper(unit)` where only the comparison with the (ASCII) unit names matters:
/// a unit that is not valid UTF-8 has U+FFFD in Go's upper case and matches none of them.
// glue: strings.ToUpper(unit) compared with unit names (tidb_base::gostd::to_upper on a Go string)
fn upper_unit(unit: &[u8]) -> String {
    std::str::from_utf8(unit).map(to_upper).unwrap_or_default()
}

/// `handleInvalidTimeError(ctx, err)` where Go's `err` may be nil (`nil` is returned as is).
// glue: handleInvalidTimeError of a possibly nil error (M-ERRVAL)
fn handle_invalid_time_result(ctx: &dyn EvalContext, r: Result<(), Error>) -> Result<(), Error> {
    match r {
        Ok(()) => Ok(()),
        Err(e) => handle_invalid_time_error(ctx, e),
    }
}

/// The word of row `i` of a time column (`result.Times()[i]`).
// glue: Column.Times()[i] = t
fn set_time(result: &mut Column, i: usize, t: Time) {
    result.times_mut()[i] = U64::new(t.raw().0);
}

impl BaseDateArithmetical {
    /// `du.intervalRegexp.FindString(str)` for `^[+-]?[\d]+` (RE2's `\d` is `[0-9]`): an
    /// optional sign and at least one digit at the start, or "".
    // go-std: regexp.Regexp.FindString L2 (the pattern ^[+-]?[\d]+ as a fixed matcher)
    fn interval_regexp_find_string(&self, s: &[u8]) -> Vec<u8> {
        let sign = usize::from(matches!(s.first(), Some(b'+' | b'-')));
        let digits = s[sign..].iter().take_while(|c| c.is_ascii_digit()).count();
        if digits == 0 {
            return Vec::new();
        }
        s[..sign + digits].to_vec()
    }

    // go: baseDateArithmetical.getDateFromString L1 [M-ERRVAL]
    fn get_date_from_string(
        &self,
        ctx: &dyn EvalContext,
        args: &mut impl Args,
        unit: &[u8],
    ) -> Result<Option<Time>, Error> {
        let Some(date_str) = args.string(ctx, 0)? else {
            return Ok(None);
        };
        let date_str = date_str.into_owned();

        let mut date_tp = mysql::TypeDate;
        if !is_date_format(&date_str) || is_clock_unit(unit) {
            date_tp = mysql::TypeDatetime;
        }

        let tc = type_ctx(ctx);
        let (date, err) = parse_time(&tc, &date_str, date_tp, MaxFsp);
        if let Err(e) = err {
            // Go: err = handleInvalidTimeError(ctx, err); a warning leaves err nil, so the
            // second handleInvalidTimeError(ctx, err) returns nil.
            handle_invalid_time_error(ctx, e)?;
            return Ok(None);
        } else if sql_mode(ctx).has_no_zero_date_mode()
            && (date.year() == 0 || date.month() == 0 || date.day() == 0)
        {
            handle_invalid_time_error(
                ctx,
                ErrWrongValue
                    .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(date_str)]),
            )?;
            return Ok(None);
        }
        Ok(Some(date))
    }

    // go: baseDateArithmetical.getDateFromInt L1 [M-ERRVAL]
    fn get_date_from_int(
        &self,
        ctx: &dyn EvalContext,
        args: &mut impl Args,
        unit: &[u8],
    ) -> Result<Option<Time>, Error> {
        let Some(date_int) = args.int(ctx, 0)? else {
            return Ok(None);
        };

        let tc = type_ctx(ctx);
        let (mut date, err) = parse_time_from_int64(&tc, date_int);
        if let Err(e) = err {
            handle_invalid_time_error(ctx, e)?;
            return Ok(None);
        }

        // The actual date.Type() might be date or datetime.
        // When the unit contains clock, the date part is treated as datetime even though it might be actually a date.
        if is_clock_unit(unit) {
            date.set_type(mysql::TypeDatetime);
        }
        Ok(Some(date))
    }

    // go: baseDateArithmetical.getDateFromReal L1 [M-ERRVAL]
    fn get_date_from_real(
        &self,
        ctx: &dyn EvalContext,
        args: &mut impl Args,
        unit: &[u8],
    ) -> Result<Option<Time>, Error> {
        let Some(date_real) = args.real(ctx, 0)? else {
            return Ok(None);
        };

        let tc = type_ctx(ctx);
        let (mut date, err) = parse_time_from_float64(&tc, date_real);
        if let Err(e) = err {
            handle_invalid_time_error(ctx, e)?;
            return Ok(None);
        }

        // The actual date.Type() might be date or datetime.
        // When the unit contains clock, the date part is treated as datetime even though it might be actually a date.
        if is_clock_unit(unit) {
            date.set_type(mysql::TypeDatetime);
        }
        Ok(Some(date))
    }

    // go: baseDateArithmetical.getDateFromDecimal L1 [M-ERRVAL]
    fn get_date_from_decimal(
        &self,
        ctx: &dyn EvalContext,
        args: &mut impl Args,
        unit: &[u8],
    ) -> Result<Option<Time>, Error> {
        let Some(date_dec) = args.decimal(ctx, 0)? else {
            return Ok(None);
        };

        let tc = type_ctx(ctx);
        let (mut date, err) = parse_time_from_decimal(&tc, &date_dec);
        if let Err(e) = err {
            handle_invalid_time_error(ctx, e)?;
            return Ok(None);
        }

        // The actual date.Type() might be date or datetime.
        // When the unit contains clock, the date part is treated as datetime even though it might be actually a date.
        if is_clock_unit(unit) {
            date.set_type(mysql::TypeDatetime);
        }
        Ok(Some(date))
    }

    // go: baseDateArithmetical.getDateFromDatetime L1
    fn get_date_from_datetime(
        &self,
        ctx: &dyn EvalContext,
        args: &mut impl Args,
        unit: &[u8],
    ) -> Result<Option<Time>, Error> {
        let Some(mut date) = args.time(ctx, 0)? else {
            return Ok(None);
        };

        // The actual date.Type() might be date, datetime or timestamp.
        // Datetime is treated as is.
        // Timestamp is treated as datetime, as MySQL manual says: https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_date-add
        // When the unit contains clock, the date part is treated as datetime even though it might be actually a date.
        if is_clock_unit(unit) || date.tp() == mysql::TypeTimestamp {
            date.set_type(mysql::TypeDatetime);
        }
        Ok(Some(date))
    }

    // go: baseDateArithmetical.getIntervalFromString L1
    fn get_interval_from_string(
        &self,
        ctx: &dyn EvalContext,
        _b: &BuiltinFunc,
        args: &mut impl Args,
        unit: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some(interval) = args.string(ctx, 1)? else {
            return Ok(None);
        };
        let interval = interval.into_owned();

        let ec = err_ctx(ctx);
        let (interval, err) = self.interval_reformat_string(&ec, &interval, unit);
        err?;
        Ok(Some(interval))
    }

    // go: baseDateArithmetical.intervalReformatString L1 [M-ERRVAL]
    fn interval_reformat_string(
        &self,
        ec: &ErrCtx,
        str: &[u8],
        unit: &[u8],
    ) -> (Vec<u8>, Result<(), Error>) {
        let mut err = Ok(());
        let interval = match upper_unit(unit).as_str() {
            "MICROSECOND" | "MINUTE" | "HOUR" | "DAY" | "WEEK" | "MONTH" | "QUARTER" | "YEAR" => {
                let str = trim_space(str);
                // a single unit value has to be specially handled.
                let mut found = self.interval_regexp_find_string(str);
                if found.is_empty() {
                    found = b"0".to_vec();
                }

                if found != str {
                    err = ec.handle_error(ErrTruncatedWrongVal.gen_with_stack_by_args(vec![
                        Arg::from("DECIMAL"),
                        Arg::Bytes(str.to_vec()),
                    ]));
                }
                found
            }
            "SECOND" => {
                // The unit SECOND is specially handled, for example:
                // date + INTERVAL "1e2" SECOND = date + INTERVAL 100 second
                // date + INTERVAL "1.6" SECOND = date + INTERVAL 1.6 second
                // But:
                // date + INTERVAL "1e2" MINUTE = date + INTERVAL 1 MINUTE
                // date + INTERVAL "1.6" MINUTE = date + INTERVAL 1 MINUTE
                let mut dec = MyDecimal::default();
                if let Err(e) = dec.from_string(str) {
                    let truncated_err = ErrTruncatedWrongVal.gen_with_stack_by_args(vec![
                        Arg::from("DECIMAL"),
                        Arg::Bytes(str.to_vec()),
                    ]);
                    err = ec.handle_error_with_alias(e, truncated_err.clone(), truncated_err);
                }
                dec.to_string()
            }
            _ => str.to_vec(),
        };
        (interval, err)
    }

    // go: baseDateArithmetical.intervalDecimalToString L1
    fn interval_decimal_to_string(&self, ec: &ErrCtx, dec: &MyDecimal) -> Result<Vec<u8>, Error> {
        let mut rounded = MyDecimal::default();
        dec.round(&mut rounded, 0, MODE_HALF_UP)?;

        let (int_val, err) = rounded.to_int();
        if err.is_err() {
            ec.handle_error(
                ErrTruncatedWrongVal
                    .gen_with_stack_by_args(vec![Arg::from("DECIMAL"), Arg::from(dec.string())]),
            )?;
        }

        Ok(int_val.to_string().into_bytes())
    }

    // go: baseDateArithmetical.getIntervalFromDecimal L1
    fn get_interval_from_decimal(
        &self,
        ctx: &dyn EvalContext,
        _b: &BuiltinFunc,
        args: &mut impl Args,
        unit: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some(decimal) = args.decimal(ctx, 1)? else {
            return Ok(None);
        };
        let mut interval = decimal.string().into_bytes();

        match upper_unit(unit).as_str() {
            "HOUR_MINUTE" | "MINUTE_SECOND" | "YEAR_MONTH" | "DAY_HOUR" | "DAY_MINUTE"
            | "DAY_SECOND" | "DAY_MICROSECOND" | "HOUR_MICROSECOND" | "HOUR_SECOND"
            | "MINUTE_MICROSECOND" | "SECOND_MICROSECOND" => {
                let mut neg = false;
                if !interval.is_empty() && interval[0] == b'-' {
                    neg = true;
                    interval = interval[1..].to_vec();
                }
                interval = amend_compound_interval(&upper_unit(unit), interval);
                if neg {
                    interval.insert(0, b'-');
                }
            }
            "SECOND" => {
                // interval is already like the %f format.
            }
            _ => {
                // YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, MICROSECOND
                let ec = err_ctx(ctx);
                interval = self.interval_decimal_to_string(&ec, &decimal)?;
            }
        }

        Ok(Some(interval))
    }

    // go: baseDateArithmetical.getIntervalFromInt L1
    fn get_interval_from_int(
        &self,
        ctx: &dyn EvalContext,
        b: &BuiltinFunc,
        args: &mut impl Args,
        _unit: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some(interval) = args.int(ctx, 1)? else {
            return Ok(None);
        };

        if has_unsigned_flag(b.args[1].get_type(ctx).get_flag()) {
            return Ok(Some((interval as u64).to_string().into_bytes()));
        }

        Ok(Some(interval.to_string().into_bytes()))
    }

    // go: baseDateArithmetical.getIntervalFromReal L1
    fn get_interval_from_real(
        &self,
        ctx: &dyn EvalContext,
        b: &BuiltinFunc,
        args: &mut impl Args,
        _unit: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some(interval) = args.real(ctx, 1)? else {
            return Ok(None);
        };
        Ok(Some(
            format_float(interval, b'f', b.args[1].get_type(ctx).get_decimal(), 64).into_bytes(),
        ))
    }

    // go: baseDateArithmetical.add L1 [M-ERRVAL]
    fn add(
        &self,
        ctx: &dyn EvalContext,
        date: Time,
        interval: &[u8],
        unit: &[u8],
        result_fsp: isize,
    ) -> Result<Option<Time>, Error> {
        let ((year, month, day, nano, _), err) = parse_duration_value(unit, interval);
        handle_invalid_time_result(ctx, err)?;
        self.add_date(ctx, date, year, month, day, nano, result_fsp)
    }

    #[allow(clippy::too_many_arguments)]
    // go: baseDateArithmetical.addDate L1 [M-ERRVAL]
    fn add_date(
        &self,
        ctx: &dyn EvalContext,
        mut date: Time,
        year: i64,
        month: i64,
        day: i64,
        nano: i64,
        result_fsp: isize,
    ) -> Result<Option<Time>, Error> {
        let (go_time, err) = date.go_time(&utc());
        if let Err(e) = err {
            handle_invalid_time_error(ctx, e)?;
            return Ok(None);
        }

        let go_time = go_time.add(nano);
        let (go_time, err) = add_date(year, month, day, &go_time);
        if err.is_err() {
            handle_invalid_time_error(
                ctx,
                ErrDatetimeFunctionOverflow.gen_with_stack_by_args(vec![Arg::from("datetime")]),
            )?;
            return Ok(None);
        }

        // Adjust fsp as required by outer - always respect type inference.
        date.set_fsp(result_fsp);

        // fix upstream issue `11329` (Go comment)
        if go_time.year() == 0 {
            let (hour, minute, second) = go_time.clock();
            date.set_core_time(from_date(
                0,
                0,
                0,
                hour as isize,
                minute as isize,
                second as isize,
                (go_time.nanosecond() / 1000) as isize,
            ));
            return Ok(Some(date));
        }

        date.set_core_time(from_go_time(&go_time));
        let tc = type_ctx(ctx);
        let overflow = match date_time_is_overflow(&tc, date) {
            Ok(overflow) => overflow,
            Err(e) => {
                handle_invalid_time_error(ctx, e)?;
                false
            }
        };
        if overflow {
            handle_invalid_time_error(
                ctx,
                ErrDatetimeFunctionOverflow.gen_with_stack_by_args(vec![Arg::from("datetime")]),
            )?;
            return Ok(None);
        }
        Ok(Some(date))
    }

    /// `op` is `d.Add(interval)` or `d.Sub(interval)` (`funcDurationOp`).
    // go: baseDateArithmetical.opDuration L1
    fn op_duration(
        &self,
        ctx: &dyn EvalContext,
        op: fn(Duration, Duration) -> Result<Duration, Error>,
        d: Duration,
        interval: &[u8],
        unit: &[u8],
        result_fsp: isize,
    ) -> Result<Option<Duration>, Error> {
        let dur = match extract_duration_value(unit, interval) {
            Ok(dur) => dur,
            Err(e) => {
                handle_invalid_time_error(ctx, e)?;
                return Ok(None);
            }
        };
        let mut ret_dur = op(d, dur)?;
        // Adjust fsp as required by outer - always respect type inference.
        ret_dur.fsp = result_fsp;
        Ok(Some(ret_dur))
    }

    // go: baseDateArithmetical.addDuration L1
    fn add_duration(
        &self,
        ctx: &dyn EvalContext,
        d: Duration,
        interval: &[u8],
        unit: &[u8],
        result_fsp: isize,
    ) -> Result<Option<Duration>, Error> {
        let add = |d: Duration, interval: Duration| d.add(interval);
        self.op_duration(ctx, add, d, interval, unit, result_fsp)
    }

    // go: baseDateArithmetical.subDuration L1
    fn sub_duration(
        &self,
        ctx: &dyn EvalContext,
        d: Duration,
        interval: &[u8],
        unit: &[u8],
        result_fsp: isize,
    ) -> Result<Option<Duration>, Error> {
        let sub = |d: Duration, interval: Duration| d.sub(interval);
        self.op_duration(ctx, sub, d, interval, unit, result_fsp)
    }

    // go: baseDateArithmetical.sub L1 [M-ERRVAL]
    fn sub(
        &self,
        ctx: &dyn EvalContext,
        date: Time,
        interval: &[u8],
        unit: &[u8],
        result_fsp: isize,
    ) -> Result<Option<Time>, Error> {
        let ((year, month, day, nano, _), err) = parse_duration_value(unit, interval);
        handle_invalid_time_result(ctx, err)?;
        // Go's unary minus wraps (-MinInt64 is MinInt64).
        self.add_date(
            ctx,
            date,
            year.wrapping_neg(),
            month.wrapping_neg(),
            day.wrapping_neg(),
            nano.wrapping_neg(),
            result_fsp,
        )
    }

    // go: baseDateArithmetical.vecGetDateFromInt L1 [M-ERRVAL]
    fn vec_get_date_from_int(
        &self,
        _b: &BuiltinFunc,
        ctx: &dyn EvalContext,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        let n = input.num_rows();
        let mut buf = rt::empty_column();
        eval_arg(0, &mut buf)?;

        result.resize_time(n, false);
        result.merge_nulls(&[&buf]);
        let tc = type_ctx(ctx);
        let is_clock_unit = is_clock_unit(unit);
        for i in 0..n {
            if result.is_null(i) {
                continue;
            }

            let (mut date, err) = parse_time_from_int64(&tc, buf.get_int64(i));
            if let Err(e) = err {
                handle_invalid_time_error(ctx, e)?;
                result.set_null(i, true);
                continue;
            }

            // The actual date.Type() might be date or datetime.
            // When the unit contains clock, the date part is treated as datetime even though it might be actually a date.
            if is_clock_unit {
                date.set_type(mysql::TypeDatetime);
            }
            set_time(result, i, date);
        }
        Ok(())
    }

    // go: baseDateArithmetical.vecGetDateFromReal L1 [M-ERRVAL]
    fn vec_get_date_from_real(
        &self,
        _b: &BuiltinFunc,
        ctx: &dyn EvalContext,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        let n = input.num_rows();
        let mut buf = rt::empty_column();
        eval_arg(0, &mut buf)?;

        result.resize_time(n, false);
        result.merge_nulls(&[&buf]);
        let tc = type_ctx(ctx);
        let is_clock_unit = is_clock_unit(unit);
        for i in 0..n {
            if result.is_null(i) {
                continue;
            }

            let (mut date, err) = parse_time_from_float64(&tc, buf.get_float64(i));
            if let Err(e) = err {
                handle_invalid_time_error(ctx, e)?;
                result.set_null(i, true);
                continue;
            }

            // The actual date.Type() might be date or datetime.
            // When the unit contains clock, the date part is treated as datetime even though it might be actually a date.
            if is_clock_unit {
                date.set_type(mysql::TypeDatetime);
            }
            set_time(result, i, date);
        }
        Ok(())
    }

    // go: baseDateArithmetical.vecGetDateFromDecimal L1 [M-ERRVAL]
    fn vec_get_date_from_decimal(
        &self,
        _b: &BuiltinFunc,
        ctx: &dyn EvalContext,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        let n = input.num_rows();
        let mut buf = rt::empty_column();
        eval_arg(0, &mut buf)?;

        result.resize_time(n, false);
        result.merge_nulls(&[&buf]);
        let tc = type_ctx(ctx);
        let is_clock_unit = is_clock_unit(unit);
        for i in 0..n {
            if result.is_null(i) {
                continue;
            }

            let dec = buf.get_decimal(i);
            let (mut date, err) = parse_time_from_decimal(&tc, &dec);
            if let Err(e) = err {
                handle_invalid_time_error(ctx, e)?;
                result.set_null(i, true);
                continue;
            }

            // The actual date.Type() might be date or datetime.
            // When the unit contains clock, the date part is treated as datetime even though it might be actually a date.
            if is_clock_unit {
                date.set_type(mysql::TypeDatetime);
            }
            set_time(result, i, date);
        }
        Ok(())
    }

    // go: baseDateArithmetical.vecGetDateFromString L1 [M-ERRVAL]
    fn vec_get_date_from_string(
        &self,
        _b: &BuiltinFunc,
        ctx: &dyn EvalContext,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        let n = input.num_rows();
        let mut buf = rt::empty_column();
        eval_arg(0, &mut buf)?;

        result.resize_time(n, false);
        result.merge_nulls(&[&buf]);
        let tc = type_ctx(ctx);
        let is_clock_unit = is_clock_unit(unit);
        for i in 0..n {
            if result.is_null(i) {
                continue;
            }

            let date_str = buf.get_string(i);
            let mut date_tp = mysql::TypeDate;
            if !is_date_format(date_str) || is_clock_unit {
                date_tp = mysql::TypeDatetime;
            }

            let (date, err) = parse_time(&tc, date_str, date_tp, MaxFsp);
            if let Err(e) = err {
                handle_invalid_time_error(ctx, e)?;
                result.set_null(i, true);
            } else if sql_mode(ctx).has_no_zero_date_mode()
                && (date.year() == 0 || date.month() == 0 || date.day() == 0)
            {
                handle_invalid_time_error(
                    ctx,
                    ErrWrongValue.gen_with_stack_by_args(vec![
                        Arg::from(DateTimeStr),
                        Arg::Bytes(date_str.to_vec()),
                    ]),
                )?;
                result.set_null(i, true);
            } else {
                set_time(result, i, date);
            }
        }
        Ok(())
    }

    // go: baseDateArithmetical.vecGetDateFromDatetime L1
    fn vec_get_date_from_datetime(
        &self,
        _b: &BuiltinFunc,
        _ctx: &dyn EvalContext,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        let n = input.num_rows();
        result.resize_time(n, false);
        eval_arg(0, result)?;

        let is_clock_unit = is_clock_unit(unit);
        for i in 0..n {
            if result.is_null(i) {
                continue;
            }

            // The actual date[i].Type() might be date, datetime or timestamp.
            // Datetime is treated as is.
            // Timestamp is treated as datetime, as MySQL manual says: https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_date-add
            // When the unit contains clock, the date part is treated as datetime even though it might be actually a date.
            let mut date = result.get_time(i);
            if is_clock_unit || date.tp() == mysql::TypeTimestamp {
                date.set_type(mysql::TypeDatetime);
                set_time(result, i, date);
            }
        }
        Ok(())
    }

    // go: baseDateArithmetical.vecGetIntervalFromString L1
    #[allow(clippy::too_many_arguments)]
    fn vec_get_interval_from_string(
        &self,
        _b: &BuiltinFunc,
        ctx: &dyn EvalContext,
        _st: &EvalState,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        let n = input.num_rows();
        let mut buf = rt::empty_column();
        eval_arg(1, &mut buf)?;

        let ec = err_ctx(ctx);
        result.reserve_string(n);
        for i in 0..n {
            if buf.is_null(i) {
                result.append_null();
                continue;
            }

            let (interval, err) = self.interval_reformat_string(&ec, buf.get_string(i), unit);
            err?;
            result.append_bytes(&interval);
        }
        Ok(())
    }

    // go: baseDateArithmetical.vecGetIntervalFromDecimal L1
    #[allow(clippy::too_many_arguments)]
    fn vec_get_interval_from_decimal(
        &self,
        b: &BuiltinFunc,
        ctx: &dyn EvalContext,
        st: &EvalState,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        let n = input.num_rows();
        let mut buf = rt::empty_column();
        eval_arg(1, &mut buf)?;

        // amendInterval: keep the value (the default), rewrite a compound unit's value, or
        // read args[1] again on the row (YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE,
        // MICROSECOND).
        enum Amend {
            Keep,
            Compound,
            Reeval,
        }
        let mut is_compound_unit = false;
        let mut amend = Amend::Keep;
        let unit_upper = upper_unit(unit);
        match unit_upper.as_str() {
            "HOUR_MINUTE" | "MINUTE_SECOND" | "YEAR_MONTH" | "DAY_HOUR" | "DAY_MINUTE"
            | "DAY_SECOND" | "DAY_MICROSECOND" | "HOUR_MICROSECOND" | "HOUR_SECOND"
            | "MINUTE_MICROSECOND" | "SECOND_MICROSECOND" => {
                is_compound_unit = true;
                if unit_upper != "SECOND_MICROSECOND" {
                    amend = Amend::Compound;
                }
                /* SECOND_MICROSECOND: keep interval as original decimal */
            }
            "SECOND" => { /* keep interval as original decimal */ }
            _ => {
                // YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, MICROSECOND
                amend = Amend::Reeval;
            }
        }
        let amend_interval = |val: Vec<u8>, i: usize| -> Result<Option<Vec<u8>>, Error> {
            match amend {
                Amend::Keep => Ok(Some(val)),
                Amend::Compound => Ok(Some(amend_compound_interval(&unit_upper, val))),
                Amend::Reeval => {
                    let Some(dec) = b.args[1].eval_decimal(ctx, st, input.get_row(i))? else {
                        return Ok(None);
                    };

                    let s = self.interval_decimal_to_string(&err_ctx(ctx), &dec)?;

                    Ok(Some(s))
                }
            }
        };

        result.reserve_string(n);
        for i in 0..n {
            if buf.is_null(i) {
                result.append_null();
                continue;
            }

            let mut interval = buf.get_decimal(i).string().into_bytes();
            let mut is_neg = false;
            if is_compound_unit && !interval.is_empty() && interval[0] == b'-' {
                is_neg = true;
                interval = interval[1..].to_vec();
            }
            let Some(mut interval) = amend_interval(interval, i)? else {
                result.append_null();
                continue;
            };
            if is_compound_unit && is_neg {
                interval.insert(0, b'-');
            }
            result.append_bytes(&interval);
        }
        Ok(())
    }

    // go: baseDateArithmetical.vecGetIntervalFromInt L1
    #[allow(clippy::too_many_arguments)]
    fn vec_get_interval_from_int(
        &self,
        b: &BuiltinFunc,
        ctx: &dyn EvalContext,
        _st: &EvalState,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        _unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        let n = input.num_rows();
        let mut buf = rt::empty_column();
        eval_arg(1, &mut buf)?;

        result.reserve_string(n);
        let unsigned = has_unsigned_flag(b.args[1].get_type(ctx).get_flag());
        for i in 0..n {
            if buf.is_null(i) {
                result.append_null();
            } else if unsigned {
                result.append_bytes((buf.get_int64(i) as u64).to_string().as_bytes());
            } else {
                result.append_bytes(buf.get_int64(i).to_string().as_bytes());
            }
        }
        Ok(())
    }

    // go: baseDateArithmetical.vecGetIntervalFromReal L1
    #[allow(clippy::too_many_arguments)]
    fn vec_get_interval_from_real(
        &self,
        b: &BuiltinFunc,
        ctx: &dyn EvalContext,
        _st: &EvalState,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        _unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        let n = input.num_rows();
        let mut buf = rt::empty_column();
        eval_arg(1, &mut buf)?;

        result.reserve_string(n);
        let prec = b.args[1].get_type(ctx).get_decimal();
        for i in 0..n {
            if buf.is_null(i) {
                result.append_null();
            } else {
                result.append_bytes(format_float(buf.get_float64(i), b'f', prec, 64).as_bytes());
            }
        }
        Ok(())
    }
}

/// The rewriting of a compound unit's decimal interval (without its sign) shared by
/// `getIntervalFromDecimal` and `vecGetIntervalFromDecimal` (the inner `switch` and the
/// `amendInterval` closures): `.` becomes the unit's separator and the missing leading parts
/// are added.
// go-part: baseDateArithmetical.getIntervalFromDecimal L1
fn amend_compound_interval(unit_upper: &str, interval: Vec<u8>) -> Vec<u8> {
    let replace = |sep: &[u8]| -> Vec<u8> {
        let mut out = Vec::with_capacity(interval.len());
        for &c in &interval {
            if c == b'.' {
                out.extend_from_slice(sep);
            } else {
                out.push(c);
            }
        }
        out
    };
    let prefixed = |prefix: &[u8], rest: Vec<u8>| -> Vec<u8> {
        let mut out = prefix.to_vec();
        out.extend_from_slice(&rest);
        out
    };
    match unit_upper {
        "HOUR_MINUTE" | "MINUTE_SECOND" => replace(b":"),
        "YEAR_MONTH" => replace(b"-"),
        "DAY_HOUR" => replace(b" "),
        "DAY_MINUTE" => prefixed(b"0 ", replace(b":")),
        "DAY_SECOND" => prefixed(b"0 00:", replace(b":")),
        "DAY_MICROSECOND" => prefixed(b"0 00:00:", interval.clone()),
        "HOUR_MICROSECOND" => prefixed(b"00:00:", interval.clone()),
        "HOUR_SECOND" => prefixed(b"00:", replace(b":")),
        "MINUTE_MICROSECOND" => prefixed(b"00:", interval.clone()),
        /* SECOND_MICROSECOND: keep interval as original decimal */
        _ => interval.clone(),
    }
}

// go: addTime L1
fn add_time(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    date: Time,
    interval: &[u8],
    unit: &[u8],
    result_fsp: isize,
) -> Result<Option<Time>, Error> {
    da.add(ctx, date, interval, unit, result_fsp)
}

// go: subTime L1
fn sub_time(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    date: Time,
    interval: &[u8],
    unit: &[u8],
    result_fsp: isize,
) -> Result<Option<Time>, Error> {
    da.sub(ctx, date, interval, unit, result_fsp)
}

// go: addDuration L1
fn add_duration(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    d: Duration,
    interval: &[u8],
    unit: &[u8],
    result_fsp: isize,
) -> Result<Option<Duration>, Error> {
    da.add_duration(ctx, d, interval, unit, result_fsp)
}

// go: subDuration L1
fn sub_duration(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    d: Duration,
    interval: &[u8],
    unit: &[u8],
    result_fsp: isize,
) -> Result<Option<Duration>, Error> {
    da.sub_duration(ctx, d, interval, unit, result_fsp)
}

// go: setAdd L1
fn set_add(b: &mut BuiltinFunc, add: i32, _sub: i32) {
    b.set_pb_code(add);
}

// go: setSub L1
fn set_sub(b: &mut BuiltinFunc, _add: i32, sub: i32) {
    b.set_pb_code(sub);
}

// go: getDateFromString L1
fn get_date_from_string(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    args: &mut impl Args,
    unit: &[u8],
) -> Result<Option<Time>, Error> {
    da.get_date_from_string(ctx, args, unit)
}

// go: getDateFromInt L1
fn get_date_from_int(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    args: &mut impl Args,
    unit: &[u8],
) -> Result<Option<Time>, Error> {
    da.get_date_from_int(ctx, args, unit)
}

// go: getDateFromReal L1
fn get_date_from_real(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    args: &mut impl Args,
    unit: &[u8],
) -> Result<Option<Time>, Error> {
    da.get_date_from_real(ctx, args, unit)
}

// go: getDateFromDecimal L1
fn get_date_from_decimal(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    args: &mut impl Args,
    unit: &[u8],
) -> Result<Option<Time>, Error> {
    da.get_date_from_decimal(ctx, args, unit)
}

// go: vecGetDateFromString L1
fn vec_get_date_from_string(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    unit: &[u8],
    result: &mut Column,
) -> Result<(), Error> {
    da.vec_get_date_from_string(b, ctx, eval_arg, input, unit, result)
}

// go: vecGetDateFromInt L1
fn vec_get_date_from_int(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    unit: &[u8],
    result: &mut Column,
) -> Result<(), Error> {
    da.vec_get_date_from_int(b, ctx, eval_arg, input, unit, result)
}

// go: vecGetDateFromReal L1
fn vec_get_date_from_real(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    unit: &[u8],
    result: &mut Column,
) -> Result<(), Error> {
    da.vec_get_date_from_real(b, ctx, eval_arg, input, unit, result)
}

// go: vecGetDateFromDecimal L1
fn vec_get_date_from_decimal(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    unit: &[u8],
    result: &mut Column,
) -> Result<(), Error> {
    da.vec_get_date_from_decimal(b, ctx, eval_arg, input, unit, result)
}

// go: getIntervalFromString L1
fn get_interval_from_string(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    args: &mut impl Args,
    unit: &[u8],
) -> Result<Option<Vec<u8>>, Error> {
    da.get_interval_from_string(ctx, b, args, unit)
}

// go: getIntervalFromInt L1
fn get_interval_from_int(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    args: &mut impl Args,
    unit: &[u8],
) -> Result<Option<Vec<u8>>, Error> {
    da.get_interval_from_int(ctx, b, args, unit)
}

// go: getIntervalFromReal L1
fn get_interval_from_real(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    args: &mut impl Args,
    unit: &[u8],
) -> Result<Option<Vec<u8>>, Error> {
    da.get_interval_from_real(ctx, b, args, unit)
}

// go: getIntervalFromDecimal L1
fn get_interval_from_decimal(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    args: &mut impl Args,
    unit: &[u8],
) -> Result<Option<Vec<u8>>, Error> {
    da.get_interval_from_decimal(ctx, b, args, unit)
}

#[allow(clippy::too_many_arguments)]
// go: vecGetIntervalFromString L1
fn vec_get_interval_from_string(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    unit: &[u8],
    result: &mut Column,
) -> Result<(), Error> {
    da.vec_get_interval_from_string(b, ctx, st, eval_arg, input, unit, result)
}

#[allow(clippy::too_many_arguments)]
// go: vecGetIntervalFromInt L1
fn vec_get_interval_from_int(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    unit: &[u8],
    result: &mut Column,
) -> Result<(), Error> {
    da.vec_get_interval_from_int(b, ctx, st, eval_arg, input, unit, result)
}

#[allow(clippy::too_many_arguments)]
// go: vecGetIntervalFromReal L1
fn vec_get_interval_from_real(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    unit: &[u8],
    result: &mut Column,
) -> Result<(), Error> {
    da.vec_get_interval_from_real(b, ctx, st, eval_arg, input, unit, result)
}

#[allow(clippy::too_many_arguments)]
// go: vecGetIntervalFromDecimal L1
fn vec_get_interval_from_decimal(
    da: &BaseDateArithmetical,
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    unit: &[u8],
    result: &mut Column,
) -> Result<(), Error> {
    da.vec_get_interval_from_decimal(b, ctx, st, eval_arg, input, unit, result)
}

impl DateArithFns {
    /// `b.getDate(&b.baseDateArithmetical, ctx, b.args, row, unit)`.
    // glue: call through the getDate function-pointer field (SigExtra::DateArith)
    fn get_date(
        &self,
        da: &BaseDateArithmetical,
        ctx: &dyn EvalContext,
        args: &mut impl Args,
        unit: &[u8],
    ) -> Result<Option<Time>, Error> {
        match self
            .get_date
            .expect("getDate of builtinAddSubDateAsStringSig")
        {
            DateArithGetDate::String => get_date_from_string(da, ctx, args, unit),
            DateArithGetDate::Int => get_date_from_int(da, ctx, args, unit),
            DateArithGetDate::Real => get_date_from_real(da, ctx, args, unit),
            DateArithGetDate::Decimal => get_date_from_decimal(da, ctx, args, unit),
        }
    }

    /// `b.vecGetDate(&b.baseDateArithmetical, ctx, &b.baseBuiltinFunc, input, unit, result)`.
    #[allow(clippy::too_many_arguments)]
    // glue: call through the vecGetDate function-pointer field (SigExtra::DateArith)
    fn vec_get_date(
        &self,
        da: &BaseDateArithmetical,
        ctx: &dyn EvalContext,
        b: &BuiltinFunc,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        match self
            .get_date
            .expect("vecGetDate of builtinAddSubDateAsStringSig")
        {
            DateArithGetDate::String => {
                vec_get_date_from_string(da, ctx, b, eval_arg, input, unit, result)
            }
            DateArithGetDate::Int => {
                vec_get_date_from_int(da, ctx, b, eval_arg, input, unit, result)
            }
            DateArithGetDate::Real => {
                vec_get_date_from_real(da, ctx, b, eval_arg, input, unit, result)
            }
            DateArithGetDate::Decimal => {
                vec_get_date_from_decimal(da, ctx, b, eval_arg, input, unit, result)
            }
        }
    }

    /// `b.getInterval(&b.baseDateArithmetical, ctx, b.args, row, unit)`.
    // glue: call through the getInterval function-pointer field (SigExtra::DateArith)
    fn get_interval(
        &self,
        da: &BaseDateArithmetical,
        ctx: &dyn EvalContext,
        b: &BuiltinFunc,
        args: &mut impl Args,
        unit: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        match self.get_interval {
            DateArithGetInterval::String => get_interval_from_string(da, ctx, b, args, unit),
            DateArithGetInterval::Int => get_interval_from_int(da, ctx, b, args, unit),
            DateArithGetInterval::Real => get_interval_from_real(da, ctx, b, args, unit),
            DateArithGetInterval::Decimal => get_interval_from_decimal(da, ctx, b, args, unit),
        }
    }

    /// `b.vecGetInterval(&b.baseDateArithmetical, ctx, &b.baseBuiltinFunc, input, unit, result)`.
    #[allow(clippy::too_many_arguments)]
    // glue: call through the vecGetInterval function-pointer field (SigExtra::DateArith)
    fn vec_get_interval(
        &self,
        da: &BaseDateArithmetical,
        ctx: &dyn EvalContext,
        b: &BuiltinFunc,
        st: &EvalState,
        eval_arg: &mut ArgColumnFn<'_>,
        input: &Chunk,
        unit: &[u8],
        result: &mut Column,
    ) -> Result<(), Error> {
        match self.get_interval {
            DateArithGetInterval::String => {
                vec_get_interval_from_string(da, ctx, b, st, eval_arg, input, unit, result)
            }
            DateArithGetInterval::Int => {
                vec_get_interval_from_int(da, ctx, b, st, eval_arg, input, unit, result)
            }
            DateArithGetInterval::Real => {
                vec_get_interval_from_real(da, ctx, b, st, eval_arg, input, unit, result)
            }
            DateArithGetInterval::Decimal => {
                vec_get_interval_from_decimal(da, ctx, b, st, eval_arg, input, unit, result)
            }
        }
    }

    /// `b.timeOp(&b.baseDateArithmetical, ctx, date, interval, unit, resultFsp)`.
    // glue: call through the timeOp function-pointer field (SigExtra::DateArith)
    fn time_op(
        &self,
        da: &BaseDateArithmetical,
        ctx: &dyn EvalContext,
        date: Time,
        interval: &[u8],
        unit: &[u8],
        result_fsp: isize,
    ) -> Result<Option<Time>, Error> {
        if self.sub {
            sub_time(da, ctx, date, interval, unit, result_fsp)
        } else {
            add_time(da, ctx, date, interval, unit, result_fsp)
        }
    }

    /// `b.durationOp(&b.baseDateArithmetical, ctx, d, interval, unit, resultFsp)`.
    // glue: call through the durationOp function-pointer field (SigExtra::DateArith)
    fn duration_op(
        &self,
        da: &BaseDateArithmetical,
        ctx: &dyn EvalContext,
        d: Duration,
        interval: &[u8],
        unit: &[u8],
        result_fsp: isize,
    ) -> Result<Option<Duration>, Error> {
        if self.sub {
            sub_duration(da, ctx, d, interval, unit, result_fsp)
        } else {
            add_duration(da, ctx, d, interval, unit, result_fsp)
        }
    }
}

/// `addSubDateFunctionClass`: ADDDATE / DATE_ADD (`addTime`, `addDuration`, `setAdd`) and
/// SUBDATE / DATE_SUB (`subTime`, `subDuration`, `setSub`).
#[derive(Debug)]
pub struct AddSubDateFunctionClass {
    /// The embedded baseFunctionClass.
    pub base: BaseFunctionClass,
    /// `timeOp`, `durationOp` and `setPbCodeOp` are the subtracting functions (`subTime`,
    /// `subDuration`, `setSub`).
    pub sub: bool,
}

/// `ast.AddDate: &addSubDateFunctionClass{baseFunctionClass{ast.AddDate, 3, 3}, addTime, addDuration, setAdd}`.
pub static ADDDATE_CLASS: AddSubDateFunctionClass = AddSubDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::AddDate,
        min_args: 3,
        max_args: 3,
    },
    sub: false,
};

/// `ast.DateAdd: &addSubDateFunctionClass{baseFunctionClass{ast.DateAdd, 3, 3}, addTime, addDuration, setAdd}`.
pub static DATE_ADD_CLASS: AddSubDateFunctionClass = AddSubDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::DateAdd,
        min_args: 3,
        max_args: 3,
    },
    sub: false,
};

/// `ast.SubDate: &addSubDateFunctionClass{baseFunctionClass{ast.SubDate, 3, 3}, subTime, subDuration, setSub}`.
pub static SUBDATE_CLASS: AddSubDateFunctionClass = AddSubDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::SubDate,
        min_args: 3,
        max_args: 3,
    },
    sub: true,
};

/// `ast.DateSub: &addSubDateFunctionClass{baseFunctionClass{ast.DateSub, 3, 3}, subTime, subDuration, setSub}`.
pub static DATE_SUB_CLASS: AddSubDateFunctionClass = AddSubDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::DateSub,
        min_args: 3,
        max_args: 3,
    },
    sub: true,
};

impl AddSubDateFunctionClass {
    /// `c.setPbCodeOp(sig, add, sub)`.
    // glue: call through the setPbCodeOp function-pointer field
    fn set_pb_code_op(&self, b: &mut BuiltinFunc, add: i32, sub: i32) {
        if self.sub {
            set_sub(b, add, sub);
        } else {
            set_add(b, add, sub);
        }
    }
}

impl FunctionClass for AddSubDateFunctionClass {
    /// The evaluation type of the date (`args[0]`, a TIMESTAMP read as a DATETIME and a JSON
    /// as a string) and of the interval (`args[1]`: a string, decimal or real, a JSON read as
    /// a string, anything else as an integer) pick one of 28 signatures; the unit (`args[2]`)
    /// is evaluated once on an empty row and decides the result type and its fsp.
    ///
    /// A VECTOR date matches no case: Go returns a nil signature, which panics when the
    /// function is built (`ScalarFunction` reads the nil signature), so Rust panics too.
    // go: addSubDateFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;

        let mut date_eval_tp = args[0].get_type(&*ctx.get_eval_ctx()).eval_type();
        // Some special evaluation type treatment.
        // Note that it could be more elegant if we always evaluate datetime for int, real, decimal and string, by leveraging existing implicit casts.
        // However, MySQL has a weird behavior for date_add(string, ...), whose result depends on the content of the first argument.
        // E.g., date_add('2000-01-02 00:00:00', interval 1 day) evaluates to '2021-01-03 00:00:00' (which is normal),
        // whereas date_add('2000-01-02', interval 1 day) evaluates to '2000-01-03' instead of '2021-01-03 00:00:00'.
        // This requires a customized parsing of the content of the first argument, by recognizing if it is a pure date format or contains HMS part.
        // So implicit casts are not viable here.
        if date_eval_tp == ETTimestamp {
            date_eval_tp = ETDatetime;
        } else if date_eval_tp == ETJson {
            date_eval_tp = ETString;
        }

        let mut interval_eval_tp = args[1].get_type(&*ctx.get_eval_ctx()).eval_type();
        if interval_eval_tp == ETJson {
            interval_eval_tp = ETString;
        } else if interval_eval_tp != ETString
            && interval_eval_tp != ETDecimal
            && interval_eval_tp != ETReal
        {
            interval_eval_tp = ETInt;
        }

        // Go returns "" with isNull for a NULL unit.
        let unit = args[2]
            .eval_string(&*ctx.get_eval_ctx(), &EvalState::new(), Row::default())?
            .unwrap_or_default();

        let mut result_tp = mysql::TypeVarString;
        let mut result_eval_tp = ETString;
        if args[0].get_type(&*ctx.get_eval_ctx()).get_type() == mysql::TypeDate {
            if !is_clock_unit(&unit) {
                // First arg is date and unit contains no HMS, return date.
                result_tp = mysql::TypeDate;
                result_eval_tp = ETDatetime;
            } else {
                // First arg is date and unit contains HMS, return datetime.
                result_tp = mysql::TypeDatetime;
                result_eval_tp = ETDatetime;
            }
        } else if date_eval_tp == ETDuration {
            if is_date_unit(&unit) && unit != b"DAY_MICROSECOND" {
                // First arg is time and unit contains YMD (except DAY_MICROSECOND), return datetime.
                result_tp = mysql::TypeDatetime;
                result_eval_tp = ETDatetime;
            } else {
                // First arg is time and unit contains no YMD or is DAY_MICROSECOND, return time.
                result_tp = mysql::TypeDuration;
                result_eval_tp = ETDuration;
            }
        } else if date_eval_tp == ETDatetime {
            // First arg is datetime or timestamp, return datetime.
            result_tp = mysql::TypeDatetime;
            result_eval_tp = ETDatetime;
        }

        let arg_tps = [date_eval_tp, interval_eval_tp, ETString];
        // Go's newBaseBuiltinFuncWithTp wraps the casts into the caller's args slice: the
        // reads of args[0] and args[1] below see the wrapped arguments (bf.args).
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            result_eval_tp,
            &arg_tps,
        )?;
        Arc::make_mut(&mut bf.tp).set_type(result_tp);

        let result_fsp = if is_microsecond_unit(&unit) {
            MaxFsp
        } else {
            let mut interval_fsp = MinFsp;
            if unit == b"SECOND" {
                if interval_eval_tp == ETString || interval_eval_tp == ETReal {
                    interval_fsp = MaxFsp;
                } else {
                    interval_fsp =
                        MaxFsp.min(bf.args[1].get_type(&*ctx.get_eval_ctx()).get_decimal());
                }
            }
            MaxFsp.min(
                bf.args[0]
                    .get_type(&*ctx.get_eval_ctx())
                    .get_decimal()
                    .max(interval_fsp),
            )
        };
        match result_tp {
            mysql::TypeDate => bf.set_decimal_and_flen_for_date(),
            mysql::TypeDuration => bf.set_decimal_and_flen_for_time(result_fsp as i32),
            mysql::TypeDatetime => bf.set_decimal_and_flen_for_datetime(result_fsp as i32),
            mysql::TypeVarString => {
                let tp = Arc::make_mut(&mut bf.tp);
                tp.set_flen(mysql::MaxDatetimeFullWidth);
                tp.set_decimal(MinFsp);
            }
            _ => {}
        }

        use DateArithGetDate as D;
        use DateArithGetInterval as I;
        let interval = match interval_eval_tp {
            ETString => I::String,
            ETInt => I::Int,
            ETReal => I::Real,
            _ => I::Decimal,
        };
        let fns = |get_date: Option<D>| DateArithFns {
            da: new_date_arithmetical_util(),
            get_date,
            get_interval: interval,
            sub: self.sub,
        };
        // (signature, getDate, AddDate code, SubDate code) of each case of Go's switch.
        let (sig, get_date, add, sub): (&'static SigDesc, Option<D>, i32, i32) =
            match (date_eval_tp, interval_eval_tp) {
                (ETString, ETString) => {
                    (&builtinAddSubDateAsStringSig, Some(D::String), 6092, 6099)
                }
                (ETString, ETInt) => (&builtinAddSubDateAsStringSig, Some(D::String), 6093, 6100),
                (ETString, ETReal) => (&builtinAddSubDateAsStringSig, Some(D::String), 6118, 6109),
                (ETString, ETDecimal) => {
                    (&builtinAddSubDateAsStringSig, Some(D::String), 6094, 6101)
                }
                (ETInt, ETString) => (&builtinAddSubDateAsStringSig, Some(D::Int), 6095, 6102),
                (ETInt, ETInt) => (&builtinAddSubDateAsStringSig, Some(D::Int), 6096, 6103),
                (ETInt, ETReal) => (&builtinAddSubDateAsStringSig, Some(D::Int), 6119, 6110),
                (ETInt, ETDecimal) => (&builtinAddSubDateAsStringSig, Some(D::Int), 6120, 6111),
                (ETReal, ETString) => (&builtinAddSubDateAsStringSig, Some(D::Real), 6128, 6136),
                (ETReal, ETInt) => (&builtinAddSubDateAsStringSig, Some(D::Real), 6129, 6137),
                (ETReal, ETReal) => (&builtinAddSubDateAsStringSig, Some(D::Real), 6130, 6138),
                (ETReal, ETDecimal) => (&builtinAddSubDateAsStringSig, Some(D::Real), 6131, 6139),
                (ETDecimal, ETString) => {
                    (&builtinAddSubDateAsStringSig, Some(D::Decimal), 6132, 6140)
                }
                (ETDecimal, ETInt) => (&builtinAddSubDateAsStringSig, Some(D::Decimal), 6133, 6141),
                (ETDecimal, ETReal) => {
                    (&builtinAddSubDateAsStringSig, Some(D::Decimal), 6134, 6142)
                }
                (ETDecimal, ETDecimal) => {
                    (&builtinAddSubDateAsStringSig, Some(D::Decimal), 6135, 6143)
                }
                (ETDatetime, ETString) => (&builtinAddSubDateDatetimeAnySig, None, 6097, 6104),
                (ETDatetime, ETInt) => (&builtinAddSubDateDatetimeAnySig, None, 6098, 6105),
                (ETDatetime, ETReal) => (&builtinAddSubDateDatetimeAnySig, None, 6121, 6112),
                (ETDatetime, ETDecimal) => (&builtinAddSubDateDatetimeAnySig, None, 6122, 6113),
                (ETDuration, ETString) if result_tp == mysql::TypeDuration => {
                    (&builtinAddSubDateDurationAnySig, None, 6123, 6114)
                }
                (ETDuration, ETInt) if result_tp == mysql::TypeDuration => {
                    (&builtinAddSubDateDurationAnySig, None, 6124, 6115)
                }
                (ETDuration, ETReal) if result_tp == mysql::TypeDuration => {
                    (&builtinAddSubDateDurationAnySig, None, 6125, 6116)
                }
                (ETDuration, ETDecimal) if result_tp == mysql::TypeDuration => {
                    (&builtinAddSubDateDurationAnySig, None, 6126, 6117)
                }
                (ETDuration, ETString) if result_tp == mysql::TypeDatetime => {
                    (&builtinAddSubDateDurationAnyAsDatetimeSig, None, 6144, 6148)
                }
                (ETDuration, ETInt) if result_tp == mysql::TypeDatetime => {
                    (&builtinAddSubDateDurationAnyAsDatetimeSig, None, 6145, 6149)
                }
                (ETDuration, ETReal) if result_tp == mysql::TypeDatetime => {
                    (&builtinAddSubDateDurationAnyAsDatetimeSig, None, 6146, 6150)
                }
                (ETDuration, ETDecimal) if result_tp == mysql::TypeDatetime => {
                    (&builtinAddSubDateDurationAnyAsDatetimeSig, None, 6147, 6151)
                }
                // Go: no case matches and sig stays nil (a VECTOR date).
                _ => panic!("runtime error: invalid memory address or nil pointer dereference"),
            };
        let mut sig = bf.with_sig(sig);
        sig.extra = SigExtra::DateArith(fns(get_date));
        self.set_pb_code_op(&mut sig, add, sub);
        Ok(sig)
    }
}

/// evalString evals a builtinAddSubDateAsStringSig: the date read by `getDate` (a string,
/// integer, real or decimal), the result formatted as a string with fsp 0 or 6.
// go: builtinAddSubDateAsStringSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::DateArith)
// go: builtinAddSubDateAsStringSig.evalString L1
// go: builtinAddSubDateAsStringSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy)]
pub fn add_sub_date_as_string(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let fns = date_arith_fns(f);
    let Some(unit) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let unit = unit.into_owned();

    let Some(date) = fns.get_date(&fns.da, ctx, args, &unit)? else {
        return Ok(None);
    };
    if date.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(date.string())]),
        )?;
        return Ok(None);
    }

    let Some(interval) = fns.get_interval(&fns.da, ctx, f, args, &unit)? else {
        return Ok(None);
    };

    let Some(mut result) = fns.time_op(&fns.da, ctx, date, &interval, &unit, f.tp.get_decimal())?
    else {
        return Ok(None);
    };
    if result.microsecond() == 0 {
        result.set_fsp(MinFsp);
    } else {
        result.set_fsp(MaxFsp);
    }

    out.extend_from_slice(&result.string());
    Ok(Some(()))
}

/// The vector version (`ArgsFallback::OwnArgs`): the unit is read once on an empty row, the
/// interval column is evaluated before the date column, and — unlike the row version — a
/// zero date in NO_ZERO_DATE / NO_ZERO_IN_DATE mode is not rejected (no `InvalidZero`
/// check). A NULL unit sets the rows of an empty string column to NULL, which panics for
/// a non-empty chunk as in Go (`Column.SetNulls` on a column of length 0).
// go: pkg/expression/builtin_time_vec.go builtinAddSubDateAsStringSig.vecEvalString L1
fn add_sub_date_as_string_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let Some(unit) = b.args[2].eval_string(ctx, st, Row::default())? else {
        result.reserve_string(n);
        result.set_nulls(0, n, true);
        return Ok(());
    };
    let fns = date_arith_fns(b);

    let mut interval_buf = rt::empty_column();
    fns.vec_get_interval(
        &fns.da,
        ctx,
        b,
        st,
        eval_arg,
        input,
        &unit,
        &mut interval_buf,
    )?;

    let mut date_buf = rt::empty_column();
    fns.vec_get_date(&fns.da, ctx, b, eval_arg, input, &unit, &mut date_buf)?;

    result.reserve_string(n);

    date_buf.merge_nulls(&[&interval_buf]);
    for i in 0..n {
        if date_buf.is_null(i) {
            result.append_null();
            continue;
        }
        let res_date = fns.time_op(
            &fns.da,
            ctx,
            date_buf.get_time(i),
            interval_buf.get_string(i),
            &unit,
            b.tp.get_decimal(),
        )?;
        match res_date {
            None => result.append_null(),
            Some(mut res_date) => {
                if res_date.microsecond() == 0 {
                    res_date.set_fsp(MinFsp);
                } else {
                    res_date.set_fsp(MaxFsp);
                }
                result.append_string(&res_date.string());
            }
        }
    }
    Ok(())
}

/// evalTime evals a builtinAddSubDateDatetimeAnySig: a DATETIME, TIMESTAMP or DATE date.
// go: builtinAddSubDateDatetimeAnySig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::DateArith)
// go: builtinAddSubDateDatetimeAnySig.evalTime L1
// go: builtinAddSubDateDatetimeAnySig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Time, lazy)]
pub fn add_sub_date_datetime_any(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let fns = date_arith_fns(f);
    let Some(unit) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let unit = unit.into_owned();

    let Some(date) = fns.da.get_date_from_datetime(ctx, args, &unit)? else {
        return Ok(None);
    };

    let Some(interval) = fns.get_interval(&fns.da, ctx, f, args, &unit)? else {
        return Ok(None);
    };

    fns.time_op(&fns.da, ctx, date, &interval, &unit, f.tp.get_decimal())
}

/// The vector version (`ArgsFallback::OwnArgs`): the unit is read once on an empty row and
/// the interval column is evaluated before the date column (into the result).
// go: pkg/expression/builtin_time_vec.go builtinAddSubDateDatetimeAnySig.vecEvalTime L1
fn add_sub_date_datetime_any_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let Some(unit) = b.args[2].eval_string(ctx, st, Row::default())? else {
        result.resize_time(n, true);
        return Ok(());
    };
    let fns = date_arith_fns(b);

    let mut interval_buf = rt::empty_column();
    fns.vec_get_interval(
        &fns.da,
        ctx,
        b,
        st,
        eval_arg,
        input,
        &unit,
        &mut interval_buf,
    )?;

    fns.da
        .vec_get_date_from_datetime(b, ctx, eval_arg, input, &unit, result)?;

    result.merge_nulls(&[&interval_buf]);
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        let res_date = fns.time_op(
            &fns.da,
            ctx,
            result.get_time(i),
            interval_buf.get_string(i),
            &unit,
            b.tp.get_decimal(),
        )?;
        match res_date {
            None => result.set_null(i, true),
            Some(res_date) => set_time(result, i, res_date),
        }
    }
    Ok(())
}

/// evalTime evals a builtinAddSubDateDurationAnySig whose result is a DATETIME (a date unit
/// other than `DAY_MICROSECOND`): the TIME is converted to a DATETIME on the current date
/// (the wall clock, `Duration.ConvertToTime`) first.
///
/// Go's `evalDuration` of this signature is never called (its result type is DATETIME); its
/// descriptor has the evalTime driver only (D08.1 spec §3.5).
// go: builtinAddSubDateDurationAnySig.evalTime L1
#[eval_fn(Time, lazy)]
pub fn add_sub_date_duration_any_as_datetime(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let fns = date_arith_fns(f);
    let Some(unit) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let unit = unit.into_owned();

    let Some(d) = args.duration(ctx, 0)? else {
        return Ok(None);
    };

    let Some(interval) = fns.get_interval(&fns.da, ctx, f, args, &unit)? else {
        return Ok(None);
    };

    let tc = type_ctx(ctx);
    let (t, err) = d.convert_to_time(&tc, mysql::TypeDatetime);
    err?;
    fns.time_op(&fns.da, ctx, t, &interval, &unit, f.tp.get_decimal())
}

/// The vector version (`ArgsFallback::OwnArgs`): the interval column is evaluated before the
/// duration column. Unlike the row version, a failed conversion to DATETIME sets the row
/// to NULL and still runs `timeOp` on the converted value: a non-NULL result is written
/// under the NULL bit.
// go: pkg/expression/builtin_time_vec.go builtinAddSubDateDurationAnySig.vecEvalTime L1
fn add_sub_date_duration_any_as_datetime_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let Some(unit) = b.args[2].eval_string(ctx, st, Row::default())? else {
        result.resize_time(n, true);
        return Ok(());
    };
    let fns = date_arith_fns(b);

    let mut interval_buf = rt::empty_column();
    fns.vec_get_interval(
        &fns.da,
        ctx,
        b,
        st,
        eval_arg,
        input,
        &unit,
        &mut interval_buf,
    )?;

    let mut dur_buf = rt::empty_column();
    eval_arg(0, &mut dur_buf)?;

    result.resize_time(n, false);
    result.merge_nulls(&[&dur_buf, &interval_buf]);
    let mut iter_duration = Duration {
        duration: 0,
        fsp: MaxFsp,
    };
    let tc = type_ctx(ctx);
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        iter_duration.duration = dur_buf.go_durations()[i].get();
        let (t, err) = iter_duration.convert_to_time(&tc, mysql::TypeDatetime);
        if err.is_err() {
            result.set_null(i, true);
        }
        let res_date = fns.time_op(
            &fns.da,
            ctx,
            t,
            interval_buf.get_string(i),
            &unit,
            b.tp.get_decimal(),
        )?;
        match res_date {
            None => result.set_null(i, true),
            Some(res_date) => set_time(result, i, res_date),
        }
    }
    Ok(())
}

/// evalDuration evals a builtinAddSubDateDurationAnySig whose result is a TIME (a clock
/// unit, or `DAY_MICROSECOND`).
///
/// Go's `evalTime` of this signature is never called (its result type is TIME); its
/// descriptor has the evalDuration driver only (D08.1 spec §3.5).
// go: builtinAddSubDateDurationAnySig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::DateArith)
// go: builtinAddSubDateDurationAnySig.evalDuration L1
// go: builtinAddSubDateDurationAnySig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Duration, lazy)]
pub fn add_sub_date_duration_any(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Duration>, Error> {
    let fns = date_arith_fns(f);
    let Some(unit) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let unit = unit.into_owned();

    let Some(dur) = args.duration(ctx, 0)? else {
        return Ok(None);
    };

    let Some(interval) = fns.get_interval(&fns.da, ctx, f, args, &unit)? else {
        return Ok(None);
    };

    fns.duration_op(&fns.da, ctx, dur, &interval, &unit, f.tp.get_decimal())
}

/// The vector version (`ArgsFallback::OwnArgs`): the interval column is evaluated before the
/// duration column (into the result); the durations are read with fsp 6.
// go: pkg/expression/builtin_time_vec.go builtinAddSubDateDurationAnySig.vecEvalDuration L1
fn add_sub_date_duration_any_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let Some(unit) = b.args[2].eval_string(ctx, st, Row::default())? else {
        result.resize_go_duration(n, true);
        return Ok(());
    };
    let fns = date_arith_fns(b);

    let mut interval_buf = rt::empty_column();
    fns.vec_get_interval(
        &fns.da,
        ctx,
        b,
        st,
        eval_arg,
        input,
        &unit,
        &mut interval_buf,
    )?;

    result.resize_go_duration(n, false);
    eval_arg(0, result)?;

    result.merge_nulls(&[&interval_buf]);
    let mut iter_duration = Duration {
        duration: 0,
        fsp: MaxFsp,
    };
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        iter_duration.duration = result.go_durations()[i].get();
        let res_duration = fns.duration_op(
            &fns.da,
            ctx,
            iter_duration,
            interval_buf.get_string(i),
            &unit,
            b.tp.get_decimal(),
        )?;
        match res_duration {
            None => result.set_null(i, true),
            Some(res_duration) => {
                result.go_durations_mut()[i] = I64::new(res_duration.duration);
            }
        }
    }
    Ok(())
}

/// `builtinAddSubDateAsStringSig`; its pb code is set by `setAdd` / `setSub` (go-tipb
/// `ScalarFuncSig_AddDate{String,Int,Real,Decimal}{String,Int,Real,Decimal}` and the
/// `SubDate` ones).
pub static builtinAddSubDateAsStringSig: SigDesc = SigDesc {
    name: "builtinAddSubDateAsStringSig",
    pb_code: 0,
    vectorized: true,
    drivers: ADD_SUB_DATE_AS_STRING,
    args_fallback: crate::eval::ArgsFallback::OwnArgs(add_sub_date_as_string_vec),
};

/// `builtinAddSubDateDatetimeAnySig`; its pb code is set by `setAdd` / `setSub` (go-tipb
/// `ScalarFuncSig_AddDateDatetime{String,Int,Real,Decimal}` and the `SubDate` ones).
pub static builtinAddSubDateDatetimeAnySig: SigDesc = SigDesc {
    name: "builtinAddSubDateDatetimeAnySig",
    pb_code: 0,
    vectorized: true,
    drivers: ADD_SUB_DATE_DATETIME_ANY,
    args_fallback: crate::eval::ArgsFallback::OwnArgs(add_sub_date_datetime_any_vec),
};

/// `builtinAddSubDateDurationAnySig` with a TIME result (go-tipb
/// `ScalarFuncSig_AddDateDuration{String,Int,Real,Decimal}` and the `SubDate` ones, set by
/// `setAdd` / `setSub`): the evalDuration / vecEvalDuration drivers.
pub static builtinAddSubDateDurationAnySig: SigDesc = SigDesc {
    name: "builtinAddSubDateDurationAnySig",
    pb_code: 0,
    vectorized: true,
    drivers: ADD_SUB_DATE_DURATION_ANY,
    args_fallback: crate::eval::ArgsFallback::OwnArgs(add_sub_date_duration_any_vec),
};

/// `builtinAddSubDateDurationAnySig` with a DATETIME result (go-tipb
/// `ScalarFuncSig_AddDateDuration{String,Int,Real,Decimal}Datetime` and the `SubDate` ones,
/// set by `setAdd` / `setSub`): the evalTime / vecEvalTime drivers. One Go type, so the
/// same name.
pub static builtinAddSubDateDurationAnyAsDatetimeSig: SigDesc = SigDesc {
    name: "builtinAddSubDateDurationAnySig",
    pb_code: 0,
    vectorized: true,
    drivers: ADD_SUB_DATE_DURATION_ANY_AS_DATETIME,
    args_fallback: crate::eval::ArgsFallback::OwnArgs(add_sub_date_duration_any_as_datetime_vec),
};

// ---------------------------------------------------------------- Shared D08.7 helpers

/// RE2 `\s` character class (`[\t\n\f\r ]`), matching Go `regexp`.
// glue: RE2 ASCII whitespace predicate for builtin_time.go regex matchers
#[inline]
pub(crate) fn is_re2_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\x0c' | b'\r')
}

/// Match `0*\d{min_d, max_d}` against the entire leading ASCII-digit run of `s`.
// glue: RE2 `0*\d{min,max}` digit-run matcher for builtin_time.go regex matchers
pub(crate) fn consume_zero_padded_digits(s: &[u8], min_d: usize, max_d: usize) -> Option<&[u8]> {
    let run_len = s.iter().take_while(|b| b.is_ascii_digit()).count();
    if run_len < min_d {
        return None;
    }
    let zeros = s[..run_len].iter().take_while(|&&b| b == b'0').count();
    if run_len - zeros > max_d {
        return None;
    }
    Some(&s[run_len..])
}

/// Match `0*\d{0,3}(:0*\d{1,2}){0,2}` against all of `s`.
// glue: helper for RE2 durationPattern matcher
fn match_duration_hms(s: &[u8]) -> bool {
    let Some(mut rest) = consume_zero_padded_digits(s, 0, 3) else {
        return false;
    };
    for _ in 0..2 {
        if let Some(after_colon) = rest.strip_prefix(b":") {
            let Some(next) = consume_zero_padded_digits(after_colon, 1, 2) else {
                return false;
            };
            rest = next;
        } else {
            break;
        }
    }
    rest.is_empty()
}

/// Exact matcher for Go `durationPattern`:
/// `^\s*[-]?(((\d{1,2}\s+)?0*\d{0,3}(:0*\d{1,2}){0,2})|(\d{1,7}))?(\.\d*)?\s*$`.
// glue: fixed RE2 matcher for durationPattern (pkg/expression/builtin_time.go:67)
fn match_duration_pattern(s: &[u8]) -> bool {
    let mut s = s;
    while let Some(&first) = s.first() {
        if is_re2_space(first) {
            s = &s[1..];
        } else {
            break;
        }
    }
    if let Some(rest) = s.strip_prefix(b"-") {
        s = rest;
    }
    while let Some(&last) = s.last() {
        if is_re2_space(last) {
            s = &s[..s.len() - 1];
        } else {
            break;
        }
    }
    let body = if let Some(dot) = s.iter().position(|&b| b == b'.') {
        if !s[dot + 1..].iter().all(u8::is_ascii_digit) {
            return false;
        }
        &s[..dot]
    } else {
        s
    };
    if body.is_empty() {
        return true;
    }
    if body.len() <= 7 && body.iter().all(u8::is_ascii_digit) {
        return true;
    }
    if match_duration_hms(body) {
        return true;
    }
    for dlen in 1..=2 {
        if body.len() > dlen
            && body[..dlen].iter().all(u8::is_ascii_digit)
            && is_re2_space(body[dlen])
        {
            let ws_end = dlen
                + body[dlen..]
                    .iter()
                    .take_while(|&&b| is_re2_space(b))
                    .count();
            if match_duration_hms(&body[ws_end..]) {
                return true;
            }
        }
    }
    false
}

/// isDuration returns a boolean indicating whether the str matches the format of duration.
// go: isDuration L1
pub(crate) fn is_duration(str: &[u8]) -> bool {
    match_duration_pattern(str)
}

/// getExpressionFsp calculates the fsp from given expression.
/// This function must be called before calling `new_base_builtin_func_with_tp`.
// go: getExpressionFsp L1
pub fn get_expression_fsp(ctx: &dyn BuildContext, expr: &ExprRef) -> Result<isize, Error> {
    if let crate::expression::Expr::Constant(const_exp) = expr.as_ref() {
        let eval_ctx = ctx.get_eval_ctx();
        let st = EvalState::new();
        return match const_exp.eval_string(&*eval_ctx, &st, Row::default())? {
            None => Ok(0),
            Some(s) => Ok(tidb_types::time::get_fsp(&s)),
        };
    }
    let warp_expr = crate::builtin_cast::wrap_with_cast_as_time(
        ctx,
        Arc::clone(expr),
        tidb_types::field_type::new_field_type(mysql::TypeDatetime),
    )?;
    let eval_ctx = ctx.get_eval_ctx();
    Ok(warp_expr.get_type(&*eval_ctx).get_decimal().min(MaxFsp))
}

/// convertTimeToMysqlTime converts a `gostd::time::Time` into `tidb_types::time::Time` with
/// `fsp` rounding or truncation.
// go: convertTimeToMysqlTime L1
pub(crate) fn convert_time_to_mysql_time(
    t: &tidb_base::gostd::time::Time,
    fsp: isize,
    round_mode: tidb_types::mydecimal::RoundMode,
) -> Result<tidb_types::time::Time, Error> {
    let (tr, err) = if round_mode == tidb_types::mydecimal::MODE_TRUNCATE {
        tidb_types::time::truncate_frac(t, fsp)
    } else {
        tidb_types::time::round_frac(t, fsp)
    };
    err?;
    Ok(tidb_types::time::new_time(
        tidb_types::time::from_go_time(&tr),
        mysql::TypeDatetime,
        fsp,
    ))
}

/// getTimeZone returns the session time zone from `ctx` (falling back to `local()` if unset).
// go: getTimeZone L1
pub(crate) fn get_time_zone(
    ctx: &dyn EvalContext,
) -> std::sync::Arc<tidb_base::gostd::time::Location> {
    crate::context::location(ctx)
}
