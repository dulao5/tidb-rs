//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec.go
//!
//! The time functions (`pkg/expression/builtin_time.go`, block D08.7): EXTRACT
//! (`extractFunctionClass` and its three signatures `builtinExtractDatetimeFromStringSig`,
//! `builtinExtractDatetimeSig`, `builtinExtractDurationSig` with their vector versions; work
//! item "EXTRACT and DATE_ADD / DATE_SUB expression functions",
//! specs/D08.7-time-funcs/spec.md). The DATE_ADD / DATE_SUB family and the other time
//! functions are later parts of D08.7.
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_chunk::Row;
use tidb_parser::types::{ETDatetime, ETDuration, ETInt, ETString, ETTimestamp};
use tidb_types::fsp::MaxFsp;
use tidb_types::time::{
    Duration, Time, extract_datetime_num, extract_duration_num, get_fsp, is_clock_unit,
    is_date_unit, parse_datetime_str, parse_duration,
};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_cast::{with_type_mut, wrap_with_cast_as_string};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, type_ctx};
use crate::eval::{BuiltinFunc, SigDesc, SigView};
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
