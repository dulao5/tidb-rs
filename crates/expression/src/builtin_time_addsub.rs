//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec_generated.go
//!
//! `ADDTIME`, `SUBTIME`, and `TIMEDIFF` built-in functions (block D08.7, slice `TIME6` of
//! `specs/D08.7-time-funcs/spec.md`, covering 100% of `builtin_time_vec_generated.go`):
//!
//! - `addTimeFunctionClass` (11 signatures)
//! - `subTimeFunctionClass` (11 signatures)
//! - `timeDiffFunctionClass` (`getArgEvalTp`, `getFunction`, 8 signatures)
//! - 9 free helpers: `getBf4TimeAddSub`, `getFsp4TimeAddSub`, `strDatetimeAddDuration`,
//!   `strDurationAddDuration`, `strDatetimeSubDuration`, `strDurationSubDuration`,
//!   `calculateTimeDiff`, `calculateDurationTimeDiff`, `convertStringToDuration`

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql;
use tidb_chunk::{Chunk, Column, Row};
use tidb_expression_macros::eval_fn;
use tidb_parser::types::{
    ETDatetime, ETDuration, ETString, ETTimestamp, EvalType, FieldType, UnspecifiedLength,
};
use tidb_types::context::Context as TypesContext;
use tidb_types::convert::str_to_duration;
use tidb_types::errors::ErrTruncatedWrongVal;
use tidb_types::fsp::{MaxFsp, MinFsp};
use tidb_types::overflow::{add_duration, sub_duration};
use tidb_types::time::{
    Duration, Time, get_fsp, parse_duration, parse_time, truncate_overflow_mysql_time,
};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::builtin_time::{get_expression_fsp, is_duration};
use crate::context::{BuildContext, EvalContext, type_ctx};
use crate::eval::{ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigView, rt};
use crate::expression::{EvalState, ExprRef};

// ---------------------------------------------------------------- lightweight util/parser helpers

// go-dep: pkg/util/parser.Space0 L1
fn parser_space0(buf: &[u8]) -> &[u8] {
    let mut i = 0;
    while i < buf.len() && char::from(buf[i]).is_whitespace() {
        i += 1;
    }
    &buf[i..]
}

// go-dep: pkg/util/parser.Number L1
fn parser_number(buf: &[u8]) -> Option<(i64, &[u8])> {
    let mut i = 0;
    while i < buf.len() && buf[i].is_ascii_digit() {
        i += 1;
    }
    if i == 0 {
        return None;
    }
    let digits = std::str::from_utf8(&buf[..i]).ok()?;
    let num = digits.parse::<i64>().ok()?;
    Some((num, &buf[i..]))
}

// go-dep: pkg/util/parser.Char L1
fn parser_char(buf: &[u8], c: u8) -> Option<&[u8]> {
    if buf.first() == Some(&c) {
        Some(&buf[1..])
    } else {
        None
    }
}

// ---------------------------------------------------------------- shared helpers

// go: getFsp4TimeAddSub L1
fn get_fsp4_time_add_sub(s: &[u8]) -> isize {
    let Some(dot) = s.iter().position(|&b| b == b'.') else {
        return MinFsp;
    };
    for &c in &s[dot + 1..] {
        if c != b'0' {
            return MaxFsp;
        }
    }
    MinFsp
}

// go: getBf4TimeAddSub L1
fn get_bf4_time_add_sub(
    ctx: &dyn BuildContext,
    func_name: &'static str,
    args: Vec<ExprRef>,
) -> Result<(FieldType, FieldType, BuiltinFunc), Error> {
    let eval_ctx = ctx.get_eval_ctx();
    let tp1 = args[0].get_type(&*eval_ctx).into_owned();
    let tp2 = args[1].get_type(&*eval_ctx).into_owned();
    let (arg_tp1, ret_tp) = match tp1.get_type() {
        mysql::TypeDatetime | mysql::TypeTimestamp => (ETDatetime, ETDatetime),
        mysql::TypeDuration => (ETDuration, ETDuration),
        mysql::TypeDate => (ETDatetime, ETString),
        _ => (ETString, ETString),
    };
    let arg_tp2 = match tp2.get_type() {
        mysql::TypeDatetime | mysql::TypeDuration => ETDuration,
        _ => ETString,
    };
    let arg0_dec = get_expression_fsp(ctx, &args[0])?;
    let arg1_dec = get_expression_fsp(ctx, &args[1])?;
    let mut bf = new_base_builtin_func_with_tp(ctx, func_name, args, ret_tp, &[arg_tp1, arg_tp2])?;
    match ret_tp {
        ETDatetime => {
            bf.set_decimal_and_flen_for_datetime(arg0_dec.max(arg1_dec).min(MaxFsp) as i32)
        }
        ETDuration => bf.set_decimal_and_flen_for_time(arg0_dec.max(arg1_dec).min(MaxFsp) as i32),
        ETString => {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_type(mysql::TypeString);
            tp.set_flen(mysql::MaxDatetimeWidthWithFsp);
            tp.set_decimal(UnspecifiedLength);
        }
        _ => {}
    }
    Ok((tp1, tp2, bf))
}

// go: strDatetimeAddDuration L1
fn str_datetime_add_duration(
    tc: &TypesContext,
    d: &[u8],
    arg1: Duration,
) -> Result<Option<Vec<u8>>, Error> {
    let (arg0, err) = parse_time(tc, d, mysql::TypeDatetime, MaxFsp);
    if let Err(e) = err {
        // Return a warning regardless of the sql_mode, this is compatible with MySQL.
        tc.append_warning(e);
        return Ok(None);
    }
    let (mut ret, err) = arg0.add(tc, arg1);
    err?;
    let fsp = if ret.microsecond() == 0 {
        MinFsp
    } else {
        MaxFsp
    };
    ret.set_fsp(fsp);
    Ok(Some(ret.string()))
}

// go: strDurationAddDuration L1
fn str_duration_add_duration(
    tc: &TypesContext,
    d: &[u8],
    arg1: Duration,
) -> Result<Vec<u8>, Error> {
    let (arg0, _, err) = parse_duration(tc, d, MaxFsp);
    err?;
    let mut tmp = arg0.add(arg1)?;
    tmp.fsp = if tmp.micro_second() == 0 {
        MinFsp
    } else {
        MaxFsp
    };
    Ok(tmp.string())
}

// go: strDatetimeSubDuration L1
fn str_datetime_sub_duration(
    tc: &TypesContext,
    d: &[u8],
    arg1: Duration,
) -> Result<Option<Vec<u8>>, Error> {
    let (arg0, err) = parse_time(tc, d, mysql::TypeDatetime, MaxFsp);
    if let Err(e) = err {
        // Return a warning regardless of the sql_mode, this is compatible with MySQL.
        tc.append_warning(e);
        return Ok(None);
    }
    let (mut ret, err) = arg0.add(tc, arg1.neg());
    err?;
    let fsp = if ret.microsecond() == 0 {
        MinFsp
    } else {
        MaxFsp
    };
    ret.set_fsp(fsp);
    Ok(Some(ret.string()))
}

// go: strDurationSubDuration L1
fn str_duration_sub_duration(
    tc: &TypesContext,
    d: &[u8],
    arg1: Duration,
) -> Result<Vec<u8>, Error> {
    let (arg0, _, err) = parse_duration(tc, d, MaxFsp);
    err?;
    let mut tmp = arg0.sub(arg1)?;
    tmp.fsp = if tmp.micro_second() == 0 {
        MinFsp
    } else {
        MaxFsp
    };
    Ok(tmp.string())
}

// go: convertStringToDuration L1
fn convert_string_to_duration(
    tc: &TypesContext,
    s: &[u8],
    mut fsp: isize,
) -> (Duration, Time, bool, Result<(), Error>) {
    if let Some(n) = s.iter().position(|&b| b == b'.') {
        let len_str_fsp = (s.len() - n - 1) as isize;
        if len_str_fsp <= MaxFsp {
            fsp = len_str_fsp.max(fsp);
        }
    }
    str_to_duration(tc, s, fsp)
}

// go: calculateTimeDiff L1
fn calculate_time_diff(tc: &TypesContext, lhs: Time, rhs: Time) -> Result<Option<Duration>, Error> {
    let mut d = lhs.sub(tc, &rhs);
    let (dur, err) = truncate_overflow_mysql_time(d.duration);
    d.duration = dur;
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.handle_truncate(Err(e))?;
        } else {
            return Err(e);
        }
    }
    Ok(Some(d))
}

// go: calculateDurationTimeDiff L1
fn calculate_duration_time_diff(
    ctx: &dyn EvalContext,
    lhs: Duration,
    rhs: Duration,
) -> Result<Option<Duration>, Error> {
    let mut d = lhs.sub(rhs)?;
    let (dur, err) = truncate_overflow_mysql_time(d.duration);
    d.duration = dur;
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            let tc = type_ctx(ctx);
            tc.handle_truncate(Err(e))?;
        } else {
            return Err(e);
        }
    }
    Ok(Some(d))
}

// ---------------------------------------------------------------- shared OwnArgs helpers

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

// glue: shared all-NULL row/vec drivers (do not evaluate any child arguments, D08.7 spec §12.2 A)
fn all_null_time_row(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Time>, Error> {
    Ok(None)
}

// glue: shared all-NULL vec driver for Time signatures
fn all_null_time_vec(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    result.resize_time(input.num_rows(), true);
    Ok(())
}

// glue: shared all-NULL row driver for Duration signatures
fn all_null_duration_row(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Duration>, Error> {
    Ok(None)
}

// glue: shared all-NULL vec driver for Duration signatures
fn all_null_duration_vec(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    result.resize_go_duration(input.num_rows(), true);
    Ok(())
}

// glue: shared all-NULL row driver for String signatures
fn all_null_string_row(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    Ok(None)
}

// glue: shared all-NULL vec driver for String signatures
fn all_null_string_vec(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    result.reserve_string(n);
    for _ in 0..n {
        result.append_null();
    }
    Ok(())
}

// ---------------------------------------------------------------- ADDTIME

/// `addTimeFunctionClass`.
#[derive(Debug)]
pub struct AddTimeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `ADDTIME` function class singleton (`builtin.go`).
pub static ADD_TIME_CLASS: AddTimeFunctionClass = AddTimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::AddTime,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for AddTimeFunctionClass {
    // go: addTimeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let (tp1, tp2, mut bf) = get_bf4_time_add_sub(ctx, self.base.func_name, args)?;
        let sig = match tp1.get_type() {
            mysql::TypeDatetime | mysql::TypeTimestamp => match tp2.get_type() {
                mysql::TypeDuration => &builtinAddDatetimeAndDurationSig,
                mysql::TypeDatetime | mysql::TypeTimestamp => &builtinAddTimeDateTimeNullSig,
                _ => &builtinAddDatetimeAndStringSig,
            },
            mysql::TypeDate => {
                let (chs, coll) = ctx.get_charset_info();
                let tp = Arc::make_mut(&mut bf.tp);
                tp.set_charset(&chs);
                tp.set_collate(&coll);
                match tp2.get_type() {
                    mysql::TypeDuration => &builtinAddDateAndDurationSig,
                    mysql::TypeDatetime | mysql::TypeTimestamp => &builtinAddTimeStringNullSig,
                    _ => &builtinAddDateAndStringSig,
                }
            }
            mysql::TypeDuration => match tp2.get_type() {
                mysql::TypeDuration => &builtinAddDurationAndDurationSig,
                mysql::TypeDatetime | mysql::TypeTimestamp => &builtinAddTimeDurationNullSig,
                _ => &builtinAddDurationAndStringSig,
            },
            _ => match tp2.get_type() {
                mysql::TypeDuration => &builtinAddStringAndDurationSig,
                mysql::TypeDatetime | mysql::TypeTimestamp => &builtinAddTimeStringNullSig,
                _ => &builtinAddStringAndStringSig,
            },
        };
        Ok(bf.with_sig(sig))
    }
}

/// `builtinAddTimeDateTimeNullSig` (go-tipb `ScalarFuncSig_AddTimeDateTimeNull` = 6045).
// go: builtinAddTimeDateTimeNullSig.Clone L2 (clone_from_base)
// go: builtinAddTimeDateTimeNullSig.evalTime L2 (all_null_time_row)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddTimeDateTimeNullSig.vectorized L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddTimeDateTimeNullSig.vecEvalTime L2 (all_null_time_vec via OwnArgs, skips child arg evaluation per D08.7 spec §12.2 A)
pub static builtinAddTimeDateTimeNullSig: SigDesc = SigDesc {
    name: "builtinAddTimeDateTimeNullSig",
    pb_code: 6045,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: all_null_time_row,
        vec: own_args_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(all_null_time_vec),
};

/// `builtinAddTimeDurationNullSig` (go-tipb `ScalarFuncSig_AddTimeDurationNull` = 6051).
// go: builtinAddTimeDurationNullSig.Clone L2 (clone_from_base)
// go: builtinAddTimeDurationNullSig.evalDuration L2 (all_null_duration_row)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddTimeDurationNullSig.vectorized L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddTimeDurationNullSig.vecEvalDuration L2 (all_null_duration_vec via OwnArgs, skips child arg evaluation per D08.7 spec §12.2 A)
pub static builtinAddTimeDurationNullSig: SigDesc = SigDesc {
    name: "builtinAddTimeDurationNullSig",
    pb_code: 6051,
    vectorized: true,
    drivers: SigDrivers::Duration {
        row: all_null_duration_row,
        vec: own_args_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(all_null_duration_vec),
};

/// `builtinAddTimeStringNullSig` (go-tipb `ScalarFuncSig_AddTimeStringNull` = 6048).
// go: builtinAddTimeStringNullSig.Clone L2 (clone_from_base)
// go: builtinAddTimeStringNullSig.evalString L2 (all_null_string_row)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddTimeStringNullSig.vectorized L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddTimeStringNullSig.vecEvalString L2 (all_null_string_vec via OwnArgs, skips child arg evaluation per D08.7 spec §12.2 A)
pub static builtinAddTimeStringNullSig: SigDesc = SigDesc {
    name: "builtinAddTimeStringNullSig",
    pb_code: 6048,
    vectorized: true,
    drivers: SigDrivers::String {
        row: all_null_string_row,
        vec: own_args_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(all_null_string_vec),
};

// go: builtinAddDatetimeAndDurationSig.evalTime L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDatetimeAndDurationSig.vecEvalTime L2 (vec passes Fsp=-1 on Duration while row keeps arg1.Fsp, matching Go builtin_time_vec_generated.go:70)
#[eval_fn(Time, lazy)]
pub fn add_datetime_and_duration_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let Some(arg0) = args.time(ctx, 0)? else {
        return Ok(None);
    };
    if !f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let Some(arg1) = args.duration(ctx, 1)? else {
        return Ok(None);
    };
    if f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let dur = if f.vector() {
        Duration {
            duration: arg1.duration,
            fsp: -1,
        }
    } else {
        arg1
    };
    let (result, err) = arg0.add(&type_ctx(ctx), dur);
    err?;
    Ok(Some(result))
}

/// `builtinAddDatetimeAndDurationSig` (go-tipb `ScalarFuncSig_AddDatetimeAndDuration` = 6043).
// go: builtinAddDatetimeAndDurationSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDatetimeAndDurationSig.vectorized L1
pub static builtinAddDatetimeAndDurationSig: SigDesc = SigDesc {
    name: "builtinAddDatetimeAndDurationSig",
    pb_code: 6043,
    vectorized: true,
    drivers: ADD_DATETIME_AND_DURATION_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinAddDatetimeAndStringSig.evalTime L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDatetimeAndStringSig.vecEvalTime L2 (row checks arg0.IsZero before arg1; vec merges nulls upfront, M-EVAL)
#[eval_fn(Time, lazy)]
pub fn add_datetime_and_string_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let Some(arg0) = args.time(ctx, 0)? else {
        return Ok(None);
    };
    if !f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let Some(s) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    if f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    if !is_duration(&s) {
        return Ok(None);
    }
    let tc = type_ctx(ctx);
    let (arg1, _, err) = parse_duration(&tc, &s, get_fsp(&s));
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    let (result, err) = arg0.add(&tc, arg1);
    err?;
    Ok(Some(result))
}

/// `builtinAddDatetimeAndStringSig` (go-tipb `ScalarFuncSig_AddDatetimeAndString` = 6044).
// go: builtinAddDatetimeAndStringSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDatetimeAndStringSig.vectorized L1
pub static builtinAddDatetimeAndStringSig: SigDesc = SigDesc {
    name: "builtinAddDatetimeAndStringSig",
    pb_code: 6044,
    vectorized: true,
    drivers: ADD_DATETIME_AND_STRING_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinAddDurationAndDurationSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDurationAndDurationSig.vecEvalDuration L2 (vec uses types.AddDuration on GoDurations, M-EVAL)
#[eval_fn(Duration)]
pub fn add_duration_and_duration_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    arg0: Duration,
    arg1: Duration,
) -> Result<Option<Duration>, Error> {
    if f.vector() {
        let out = add_duration(arg0.duration, arg1.duration)?;
        return Ok(Some(Duration {
            duration: out,
            fsp: f.tp.get_decimal(),
        }));
    }
    let res = arg0.add(arg1)?;
    Ok(Some(res))
}

/// `builtinAddDurationAndDurationSig` (go-tipb `ScalarFuncSig_AddDurationAndDuration` = 6049).
// go: builtinAddDurationAndDurationSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDurationAndDurationSig.vectorized L1
pub static builtinAddDurationAndDurationSig: SigDesc = SigDesc {
    name: "builtinAddDurationAndDurationSig",
    pb_code: 6049,
    vectorized: true,
    drivers: ADD_DURATION_AND_DURATION_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinAddDurationAndStringSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDurationAndStringSig.vecEvalDuration L2 (vec uses types.AddDuration on GoDurations, M-EVAL)
#[eval_fn(Duration)]
pub fn add_duration_and_string_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    arg0: Duration,
    s: &[u8],
) -> Result<Option<Duration>, Error> {
    if !is_duration(s) {
        return Ok(None);
    }
    let tc = type_ctx(ctx);
    let (arg1, _, err) = parse_duration(&tc, s, get_fsp(s));
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    if f.vector() {
        let out = add_duration(arg0.duration, arg1.duration)?;
        return Ok(Some(Duration {
            duration: out,
            fsp: f.tp.get_decimal(),
        }));
    }
    let res = arg0.add(arg1)?;
    Ok(Some(res))
}

/// `builtinAddDurationAndStringSig` (go-tipb `ScalarFuncSig_AddDurationAndString` = 6050).
// go: builtinAddDurationAndStringSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDurationAndStringSig.vectorized L1
pub static builtinAddDurationAndStringSig: SigDesc = SigDesc {
    name: "builtinAddDurationAndStringSig",
    pb_code: 6050,
    vectorized: true,
    drivers: ADD_DURATION_AND_STRING_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinAddStringAndDurationSig.evalString L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddStringAndDurationSig.vecEvalString L2 (does not append Go's erroneous nil warning on strDatetimeAddDuration NULL per #998 / Art. 9.3)
#[eval_fn(String)]
pub fn add_string_and_duration_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    arg0: &[u8],
    mut arg1: Duration,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if f.vector() {
        arg1.fsp = f.arg_type(1).get_decimal();
    }
    let tc = type_ctx(ctx);
    if is_duration(arg0) {
        match str_duration_add_duration(&tc, arg0, arg1) {
            Ok(res) => {
                out.extend_from_slice(&res);
                return Ok(Some(()));
            }
            Err(e) => {
                if ErrTruncatedWrongVal.equal(&e) {
                    tc.append_warning(e);
                    return Ok(None);
                }
                return Err(e);
            }
        }
    }
    match str_datetime_add_duration(&tc, arg0, arg1)? {
        Some(res) => {
            out.extend_from_slice(&res);
            Ok(Some(()))
        }
        None => Ok(None),
    }
}

/// `builtinAddStringAndDurationSig` (go-tipb `ScalarFuncSig_AddStringAndDuration` = 6046).
// go: builtinAddStringAndDurationSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddStringAndDurationSig.vectorized L1
pub static builtinAddStringAndDurationSig: SigDesc = SigDesc {
    name: "builtinAddStringAndDurationSig",
    pb_code: 6046,
    vectorized: true,
    drivers: ADD_STRING_AND_DURATION_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinAddStringAndStringSig.evalString L1
fn add_string_and_string_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(arg0) = b.arg(0).eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let arg1_type = b.arg(1).get_type(ctx);
    if mysql::has_binary_flag(arg1_type.get_flag()) {
        return Ok(None);
    }
    let Some(arg1_str) = b.arg(1).eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let tc = type_ctx(ctx);
    let (arg1, _, err) = parse_duration(&tc, &arg1_str, get_fsp4_time_add_sub(&arg1_str));
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    if let Some((_, rest)) = parser_number(parser_space0(&arg1_str))
        && let Some(after_dash) = parser_char(rest, b'-')
        && !after_dash.is_empty()
    {
        return Ok(None);
    }
    if is_duration(&arg0) {
        match str_duration_add_duration(&tc, &arg0, arg1) {
            Ok(res) => return Ok(Some(res)),
            Err(e) => {
                if ErrTruncatedWrongVal.equal(&e) {
                    tc.append_warning(e);
                    return Ok(None);
                }
                return Err(e);
            }
        }
    }
    str_datetime_add_duration(&tc, &arg0, arg1)
}

// go: pkg/expression/builtin_time_vec_generated.go builtinAddStringAndStringSig.vecEvalString L2 (OwnArgs checks binary flag before evaluating args[1]; omits row's parser.Number/- check; does not append Go's nil warning per #998 / Art. 9.3)
fn add_string_and_string_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf0 = rt::empty_column();
    eval_arg(0, &mut buf0)?;
    let arg1_type = b.arg(1).get_type(ctx);
    if mysql::has_binary_flag(arg1_type.get_flag()) {
        result.reserve_string(n);
        for _ in 0..n {
            result.append_null();
        }
        return Ok(());
    }
    let mut buf1 = rt::empty_column();
    eval_arg(1, &mut buf1)?;
    result.reserve_string(n);
    let tc = type_ctx(ctx);
    for i in 0..n {
        if buf0.is_null(i) || buf1.is_null(i) {
            result.append_null();
            continue;
        }
        let arg0 = buf0.get_bytes(i);
        let arg1_str = buf1.get_bytes(i);
        let (arg1_dur, _, err) = parse_duration(&tc, arg1_str, get_fsp4_time_add_sub(arg1_str));
        if let Err(e) = err {
            if ErrTruncatedWrongVal.equal(&e) {
                tc.append_warning(e);
                result.append_null();
                continue;
            }
            return Err(e);
        }
        if is_duration(arg0) {
            match str_duration_add_duration(&tc, arg0, arg1_dur) {
                Ok(output) => result.append_bytes(&output),
                Err(e) => {
                    if ErrTruncatedWrongVal.equal(&e) {
                        tc.append_warning(e);
                        result.append_null();
                    } else {
                        return Err(e);
                    }
                }
            }
        } else {
            match str_datetime_add_duration(&tc, arg0, arg1_dur)? {
                Some(output) => result.append_bytes(&output),
                None => result.append_null(),
            }
        }
    }
    Ok(())
}

/// `builtinAddStringAndStringSig` (go-tipb `ScalarFuncSig_AddStringAndString` = 6047).
// go: builtinAddStringAndStringSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddStringAndStringSig.vectorized L1
pub static builtinAddStringAndStringSig: SigDesc = SigDesc {
    name: "builtinAddStringAndStringSig",
    pb_code: 6047,
    vectorized: true,
    drivers: SigDrivers::String {
        row: add_string_and_string_row,
        vec: own_args_placeholder,
        args: &[ETString, ETString],
    },
    args_fallback: ArgsFallback::OwnArgs(add_string_and_string_vec),
};

// go: builtinAddDateAndDurationSig.evalString L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDateAndDurationSig.vecEvalString L2 (row returns arg0.Add error; vec appends warning and returns NULL, D08.7 spec §12.5)
#[eval_fn(String, lazy)]
pub fn add_date_and_duration_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(mut arg0) = args.time(ctx, 0)? else {
        return Ok(None);
    };
    if !f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let Some(mut arg1) = args.duration(ctx, 1)? else {
        return Ok(None);
    };
    if f.vector() {
        if arg0.is_zero() {
            return Ok(None);
        }
        arg1.fsp = f.arg_type(1).get_decimal();
    }
    let tc = type_ctx(ctx);
    arg0.set_type(mysql::TypeDatetime);
    let (res, err) = arg0.add(&tc, arg1);
    if let Err(e) = err {
        if f.vector() {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    out.extend_from_slice(&res.string());
    Ok(Some(()))
}

/// `builtinAddDateAndDurationSig` (go-tipb `ScalarFuncSig_AddDateAndDuration` = 6052).
// go: builtinAddDateAndDurationSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDateAndDurationSig.vectorized L1
pub static builtinAddDateAndDurationSig: SigDesc = SigDesc {
    name: "builtinAddDateAndDurationSig",
    pb_code: 6052,
    vectorized: true,
    drivers: ADD_DATE_AND_DURATION_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinAddDateAndStringSig.evalString L1
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDateAndStringSig.vecEvalString L2 (row returns arg0.Add error; vec appends warning and returns NULL, D08.7 spec §12.5)
#[eval_fn(String, lazy)]
pub fn add_date_and_string_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(mut arg0) = args.time(ctx, 0)? else {
        return Ok(None);
    };
    if !f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let Some(s) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    if f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    if !is_duration(&s) {
        return Ok(None);
    }
    let tc = type_ctx(ctx);
    let (arg1, _, err) = parse_duration(&tc, &s, get_fsp4_time_add_sub(&s));
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    arg0.set_type(mysql::TypeDatetime);
    let (res, err) = arg0.add(&tc, arg1);
    if let Err(e) = err {
        if f.vector() {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    out.extend_from_slice(&res.string());
    Ok(Some(()))
}

/// `builtinAddDateAndStringSig` (go-tipb `ScalarFuncSig_AddDateAndString` = 6053).
// go: builtinAddDateAndStringSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinAddDateAndStringSig.vectorized L1
pub static builtinAddDateAndStringSig: SigDesc = SigDesc {
    name: "builtinAddDateAndStringSig",
    pb_code: 6053,
    vectorized: true,
    drivers: ADD_DATE_AND_STRING_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- SUBTIME

/// `subTimeFunctionClass`.
#[derive(Debug)]
pub struct SubTimeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `SUBTIME` function class singleton (`builtin.go`).
pub static SUB_TIME_CLASS: SubTimeFunctionClass = SubTimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::SubTime,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for SubTimeFunctionClass {
    // go: subTimeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let (tp1, tp2, mut bf) = get_bf4_time_add_sub(ctx, self.base.func_name, args)?;
        let sig = match tp1.get_type() {
            mysql::TypeDatetime | mysql::TypeTimestamp => match tp2.get_type() {
                mysql::TypeDuration => &builtinSubDatetimeAndDurationSig,
                mysql::TypeDatetime | mysql::TypeTimestamp => &builtinSubTimeDateTimeNullSig,
                _ => &builtinSubDatetimeAndStringSig,
            },
            mysql::TypeDate => {
                let (chs, coll) = ctx.get_charset_info();
                let tp = Arc::make_mut(&mut bf.tp);
                tp.set_charset(&chs);
                tp.set_collate(&coll);
                match tp2.get_type() {
                    mysql::TypeDuration => &builtinSubDateAndDurationSig,
                    mysql::TypeDatetime | mysql::TypeTimestamp => &builtinSubTimeStringNullSig,
                    _ => &builtinSubDateAndStringSig,
                }
            }
            mysql::TypeDuration => match tp2.get_type() {
                mysql::TypeDuration => &builtinSubDurationAndDurationSig,
                mysql::TypeDatetime | mysql::TypeTimestamp => &builtinSubTimeDurationNullSig,
                _ => &builtinSubDurationAndStringSig,
            },
            _ => match tp2.get_type() {
                mysql::TypeDuration => &builtinSubStringAndDurationSig,
                mysql::TypeDatetime | mysql::TypeTimestamp => &builtinSubTimeStringNullSig,
                _ => &builtinSubStringAndStringSig,
            },
        };
        Ok(bf.with_sig(sig))
    }
}

/// `builtinSubTimeDateTimeNullSig` (go-tipb `ScalarFuncSig_SubTimeDateTimeNull` = 6056).
// go: builtinSubTimeDateTimeNullSig.Clone L2 (clone_from_base)
// go: builtinSubTimeDateTimeNullSig.evalTime L2 (all_null_time_row)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubTimeDateTimeNullSig.vectorized L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubTimeDateTimeNullSig.vecEvalTime L2 (all_null_time_vec via OwnArgs, skips child arg evaluation per D08.7 spec §12.2 A)
pub static builtinSubTimeDateTimeNullSig: SigDesc = SigDesc {
    name: "builtinSubTimeDateTimeNullSig",
    pb_code: 6056,
    vectorized: true,
    drivers: SigDrivers::Time {
        row: all_null_time_row,
        vec: own_args_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(all_null_time_vec),
};

/// `builtinSubTimeDurationNullSig` (go-tipb `ScalarFuncSig_SubTimeDurationNull` = 6062).
// go: builtinSubTimeDurationNullSig.Clone L2 (clone_from_base)
// go: builtinSubTimeDurationNullSig.evalDuration L2 (all_null_duration_row)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubTimeDurationNullSig.vectorized L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubTimeDurationNullSig.vecEvalDuration L2 (all_null_duration_vec via OwnArgs, skips child arg evaluation per D08.7 spec §12.2 A)
pub static builtinSubTimeDurationNullSig: SigDesc = SigDesc {
    name: "builtinSubTimeDurationNullSig",
    pb_code: 6062,
    vectorized: true,
    drivers: SigDrivers::Duration {
        row: all_null_duration_row,
        vec: own_args_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(all_null_duration_vec),
};

/// `builtinSubTimeStringNullSig` (go-tipb `ScalarFuncSig_SubTimeStringNull` = 6059).
// go: builtinSubTimeStringNullSig.Clone L2 (clone_from_base)
// go: builtinSubTimeStringNullSig.evalString L2 (all_null_string_row)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubTimeStringNullSig.vectorized L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubTimeStringNullSig.vecEvalString L2 (all_null_string_vec via OwnArgs, skips child arg evaluation per D08.7 spec §12.2 A)
pub static builtinSubTimeStringNullSig: SigDesc = SigDesc {
    name: "builtinSubTimeStringNullSig",
    pb_code: 6059,
    vectorized: true,
    drivers: SigDrivers::String {
        row: all_null_string_row,
        vec: own_args_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(all_null_string_vec),
};

// go: builtinSubDatetimeAndDurationSig.evalTime L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDatetimeAndDurationSig.vecEvalTime L2 (vec passes Fsp=-1 on Duration while row keeps arg1.Fsp, matching Go builtin_time_vec_generated.go:711)
#[eval_fn(Time, lazy)]
pub fn sub_datetime_and_duration_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let Some(arg0) = args.time(ctx, 0)? else {
        return Ok(None);
    };
    if !f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let Some(arg1) = args.duration(ctx, 1)? else {
        return Ok(None);
    };
    if f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let dur = if f.vector() {
        Duration {
            duration: arg1.duration,
            fsp: -1,
        }
    } else {
        arg1
    };
    let (result, err) = arg0.add(&type_ctx(ctx), dur.neg());
    err?;
    Ok(Some(result))
}

/// `builtinSubDatetimeAndDurationSig` (go-tipb `ScalarFuncSig_SubDatetimeAndDuration` = 6054).
// go: builtinSubDatetimeAndDurationSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDatetimeAndDurationSig.vectorized L1
pub static builtinSubDatetimeAndDurationSig: SigDesc = SigDesc {
    name: "builtinSubDatetimeAndDurationSig",
    pb_code: 6054,
    vectorized: true,
    drivers: SUB_DATETIME_AND_DURATION_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinSubDatetimeAndStringSig.evalTime L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDatetimeAndStringSig.vecEvalTime L2 (row checks arg0.IsZero before arg1; vec merges nulls upfront, M-EVAL)
#[eval_fn(Time, lazy)]
pub fn sub_datetime_and_string_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let Some(arg0) = args.time(ctx, 0)? else {
        return Ok(None);
    };
    if !f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let Some(s) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    if f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    if !is_duration(&s) {
        return Ok(None);
    }
    let tc = type_ctx(ctx);
    let (arg1, _, err) = parse_duration(&tc, &s, get_fsp(&s));
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    let (result, err) = arg0.add(&tc, arg1.neg());
    err?;
    Ok(Some(result))
}

/// `builtinSubDatetimeAndStringSig` (go-tipb `ScalarFuncSig_SubDatetimeAndString` = 6055).
// go: builtinSubDatetimeAndStringSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDatetimeAndStringSig.vectorized L1
pub static builtinSubDatetimeAndStringSig: SigDesc = SigDesc {
    name: "builtinSubDatetimeAndStringSig",
    pb_code: 6055,
    vectorized: true,
    drivers: SUB_DATETIME_AND_STRING_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinSubDurationAndDurationSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDurationAndDurationSig.vecEvalDuration L2 (vec uses types.SubDuration on GoDurations, M-EVAL)
#[eval_fn(Duration)]
pub fn sub_duration_and_duration_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    arg0: Duration,
    arg1: Duration,
) -> Result<Option<Duration>, Error> {
    if f.vector() {
        let out = sub_duration(arg0.duration, arg1.duration)?;
        return Ok(Some(Duration {
            duration: out,
            fsp: f.tp.get_decimal(),
        }));
    }
    let res = arg0.sub(arg1)?;
    Ok(Some(res))
}

/// `builtinSubDurationAndDurationSig` (go-tipb `ScalarFuncSig_SubDurationAndDuration` = 6060).
// go: builtinSubDurationAndDurationSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDurationAndDurationSig.vectorized L1
pub static builtinSubDurationAndDurationSig: SigDesc = SigDesc {
    name: "builtinSubDurationAndDurationSig",
    pb_code: 6060,
    vectorized: true,
    drivers: SUB_DURATION_AND_DURATION_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinSubDurationAndStringSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDurationAndStringSig.vecEvalDuration L2 (vec uses types.SubDuration on GoDurations, M-EVAL)
#[eval_fn(Duration)]
pub fn sub_duration_and_string_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    arg0: Duration,
    s: &[u8],
) -> Result<Option<Duration>, Error> {
    if !is_duration(s) {
        return Ok(None);
    }
    let tc = type_ctx(ctx);
    let (arg1, _, err) = parse_duration(&tc, s, get_fsp(s));
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    if f.vector() {
        let out = sub_duration(arg0.duration, arg1.duration)?;
        return Ok(Some(Duration {
            duration: out,
            fsp: f.tp.get_decimal(),
        }));
    }
    let res = arg0.sub(arg1)?;
    Ok(Some(res))
}

/// `builtinSubDurationAndStringSig` (go-tipb `ScalarFuncSig_SubDurationAndString` = 6061).
// go: builtinSubDurationAndStringSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDurationAndStringSig.vectorized L1
pub static builtinSubDurationAndStringSig: SigDesc = SigDesc {
    name: "builtinSubDurationAndStringSig",
    pb_code: 6061,
    vectorized: true,
    drivers: SUB_DURATION_AND_STRING_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinSubStringAndDurationSig.evalString L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubStringAndDurationSig.vecEvalString L2 (does not append Go's erroneous nil warning on strDatetimeSubDuration NULL per #998 / Art. 9.3)
#[eval_fn(String)]
pub fn sub_string_and_duration_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    arg0: &[u8],
    mut arg1: Duration,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if f.vector() {
        arg1.fsp = f.arg_type(1).get_decimal();
    }
    let tc = type_ctx(ctx);
    if is_duration(arg0) {
        match str_duration_sub_duration(&tc, arg0, arg1) {
            Ok(res) => {
                out.extend_from_slice(&res);
                return Ok(Some(()));
            }
            Err(e) => {
                if ErrTruncatedWrongVal.equal(&e) {
                    tc.append_warning(e);
                    return Ok(None);
                }
                return Err(e);
            }
        }
    }
    match str_datetime_sub_duration(&tc, arg0, arg1)? {
        Some(res) => {
            out.extend_from_slice(&res);
            Ok(Some(()))
        }
        None => Ok(None),
    }
}

/// `builtinSubStringAndDurationSig` (go-tipb `ScalarFuncSig_SubStringAndDuration` = 6057).
// go: builtinSubStringAndDurationSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubStringAndDurationSig.vectorized L1
pub static builtinSubStringAndDurationSig: SigDesc = SigDesc {
    name: "builtinSubStringAndDurationSig",
    pb_code: 6057,
    vectorized: true,
    drivers: SUB_STRING_AND_DURATION_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinSubStringAndStringSig.evalString L1
fn sub_string_and_string_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(arg0) = b.arg(0).eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let arg1_type = b.arg(1).get_type(ctx);
    if mysql::has_binary_flag(arg1_type.get_flag()) {
        return Ok(None);
    }
    let Some(s) = b.arg(1).eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let tc = type_ctx(ctx);
    let (arg1, _, err) = parse_duration(&tc, &s, get_fsp4_time_add_sub(&s));
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    if is_duration(&arg0) {
        match str_duration_sub_duration(&tc, &arg0, arg1) {
            Ok(res) => return Ok(Some(res)),
            Err(e) => {
                if ErrTruncatedWrongVal.equal(&e) {
                    tc.append_warning(e);
                    return Ok(None);
                }
                return Err(e);
            }
        }
    }
    str_datetime_sub_duration(&tc, &arg0, arg1)
}

// go: pkg/expression/builtin_time_vec_generated.go builtinSubStringAndStringSig.vecEvalString L2 (OwnArgs checks binary flag before evaluating args[1]; does not append Go's nil warning per #998 / Art. 9.3)
fn sub_string_and_string_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf0 = rt::empty_column();
    eval_arg(0, &mut buf0)?;
    let arg1_type = b.arg(1).get_type(ctx);
    if mysql::has_binary_flag(arg1_type.get_flag()) {
        result.reserve_string(n);
        for _ in 0..n {
            result.append_null();
        }
        return Ok(());
    }
    let mut buf1 = rt::empty_column();
    eval_arg(1, &mut buf1)?;
    result.reserve_string(n);
    let tc = type_ctx(ctx);
    for i in 0..n {
        if buf0.is_null(i) || buf1.is_null(i) {
            result.append_null();
            continue;
        }
        let arg0 = buf0.get_bytes(i);
        let arg1_str = buf1.get_bytes(i);
        let (arg1_dur, _, err) = parse_duration(&tc, arg1_str, get_fsp4_time_add_sub(arg1_str));
        if let Err(e) = err {
            if ErrTruncatedWrongVal.equal(&e) {
                tc.append_warning(e);
                result.append_null();
                continue;
            }
            return Err(e);
        }
        if is_duration(arg0) {
            match str_duration_sub_duration(&tc, arg0, arg1_dur) {
                Ok(output) => result.append_bytes(&output),
                Err(e) => {
                    if ErrTruncatedWrongVal.equal(&e) {
                        tc.append_warning(e);
                        result.append_null();
                    } else {
                        return Err(e);
                    }
                }
            }
        } else {
            match str_datetime_sub_duration(&tc, arg0, arg1_dur)? {
                Some(output) => result.append_bytes(&output),
                None => result.append_null(),
            }
        }
    }
    Ok(())
}

/// `builtinSubStringAndStringSig` (go-tipb `ScalarFuncSig_SubStringAndString` = 6058).
// go: builtinSubStringAndStringSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubStringAndStringSig.vectorized L1
pub static builtinSubStringAndStringSig: SigDesc = SigDesc {
    name: "builtinSubStringAndStringSig",
    pb_code: 6058,
    vectorized: true,
    drivers: SigDrivers::String {
        row: sub_string_and_string_row,
        vec: own_args_placeholder,
        args: &[ETString, ETString],
    },
    args_fallback: ArgsFallback::OwnArgs(sub_string_and_string_vec),
};

// go: builtinSubDateAndDurationSig.evalString L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDateAndDurationSig.vecEvalString L2 (row returns arg0.Add error; vec appends warning and returns NULL, D08.7 spec §12.5)
#[eval_fn(String, lazy)]
pub fn sub_date_and_duration_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(mut arg0) = args.time(ctx, 0)? else {
        return Ok(None);
    };
    if !f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let Some(mut arg1) = args.duration(ctx, 1)? else {
        return Ok(None);
    };
    if f.vector() {
        if arg0.is_zero() {
            return Ok(None);
        }
        arg1.fsp = f.arg_type(1).get_decimal();
    }
    let tc = type_ctx(ctx);
    arg0.set_type(mysql::TypeDatetime);
    let (res, err) = arg0.add(&tc, arg1.neg());
    if let Err(e) = err {
        if f.vector() {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    out.extend_from_slice(&res.string());
    Ok(Some(()))
}

/// `builtinSubDateAndDurationSig` (go-tipb `ScalarFuncSig_SubDateAndDuration` = 6063).
// go: builtinSubDateAndDurationSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDateAndDurationSig.vectorized L1
pub static builtinSubDateAndDurationSig: SigDesc = SigDesc {
    name: "builtinSubDateAndDurationSig",
    pb_code: 6063,
    vectorized: true,
    drivers: SUB_DATE_AND_DURATION_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinSubDateAndStringSig.evalString L1
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDateAndStringSig.vecEvalString L2 (row returns arg0.Add error; vec appends warning and returns NULL, D08.7 spec §12.5)
#[eval_fn(String, lazy)]
pub fn sub_date_and_string_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(mut arg0) = args.time(ctx, 0)? else {
        return Ok(None);
    };
    if !f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    let Some(s) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    if f.vector() && arg0.is_zero() {
        return Ok(None);
    }
    if !is_duration(&s) {
        return Ok(None);
    }
    let tc = type_ctx(ctx);
    let (arg1, _, err) = parse_duration(&tc, &s, get_fsp4_time_add_sub(&s));
    if let Err(e) = err {
        if ErrTruncatedWrongVal.equal(&e) {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    arg0.set_type(mysql::TypeDatetime);
    let (res, err) = arg0.add(&tc, arg1.neg());
    if let Err(e) = err {
        if f.vector() {
            tc.append_warning(e);
            return Ok(None);
        }
        return Err(e);
    }
    out.extend_from_slice(&res.string());
    Ok(Some(()))
}

/// `builtinSubDateAndStringSig` (go-tipb `ScalarFuncSig_SubDateAndString` = 6064).
// go: builtinSubDateAndStringSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinSubDateAndStringSig.vectorized L1
pub static builtinSubDateAndStringSig: SigDesc = SigDesc {
    name: "builtinSubDateAndStringSig",
    pb_code: 6064,
    vectorized: true,
    drivers: SUB_DATE_AND_STRING_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIMEDIFF

/// `timeDiffFunctionClass`.
#[derive(Debug)]
pub struct TimeDiffFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIMEDIFF` function class singleton (`builtin.go`).
pub static TIME_DIFF_CLASS: TimeDiffFunctionClass = TimeDiffFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TimeDiff,
        min_args: 2,
        max_args: 2,
    },
};

impl TimeDiffFunctionClass {
    // go: timeDiffFunctionClass.getArgEvalTp L1
    fn get_arg_eval_tp(&self, field_tp: &FieldType) -> EvalType {
        match field_tp.eval_type() {
            ETDuration | ETDatetime | ETTimestamp => field_tp.eval_type(),
            _ => ETString,
        }
    }
}

impl FunctionClass for TimeDiffFunctionClass {
    // go: timeDiffFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg0_field_tp = args[0].get_type(&*eval_ctx).into_owned();
        let arg1_field_tp = args[1].get_type(&*eval_ctx).into_owned();
        let arg0_tp = self.get_arg_eval_tp(&arg0_field_tp);
        let arg1_tp = self.get_arg_eval_tp(&arg1_field_tp);
        let arg0_dec = get_expression_fsp(ctx, &args[0])?;
        let arg1_dec = get_expression_fsp(ctx, &args[1])?;
        let fsp = arg0_dec.max(arg1_dec);
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            ETDuration,
            &[arg0_tp, arg1_tp],
        )?;
        bf.set_decimal_and_flen_for_time(fsp as i32);

        let sig = match arg0_tp {
            ETDuration => match arg1_tp {
                ETDuration => &builtinDurationDurationTimeDiffSig,
                ETDatetime | ETTimestamp => &builtinNullTimeDiffSig,
                _ => &builtinDurationStringTimeDiffSig,
            },
            ETDatetime | ETTimestamp => match arg1_tp {
                ETDuration => &builtinNullTimeDiffSig,
                ETDatetime | ETTimestamp => &builtinTimeTimeTimeDiffSig,
                _ => &builtinTimeStringTimeDiffSig,
            },
            _ => match arg1_tp {
                ETDuration => &builtinStringDurationTimeDiffSig,
                ETDatetime | ETTimestamp => &builtinStringTimeTimeDiffSig,
                _ => &builtinStringStringTimeDiffSig,
            },
        };
        Ok(bf.with_sig(sig))
    }
}

/// `builtinNullTimeDiffSig` (go-tipb `ScalarFuncSig_NullTimeDiff` = 6004).
// go: builtinNullTimeDiffSig.Clone L2 (clone_from_base)
// go: builtinNullTimeDiffSig.evalDuration L2 (all_null_duration_row)
// go: pkg/expression/builtin_time_vec_generated.go builtinNullTimeDiffSig.vectorized L1
// go: pkg/expression/builtin_time_vec_generated.go builtinNullTimeDiffSig.vecEvalDuration L2 (all_null_duration_vec via OwnArgs, skips child arg evaluation per D08.7 spec §12.2 A)
pub static builtinNullTimeDiffSig: SigDesc = SigDesc {
    name: "builtinNullTimeDiffSig",
    pb_code: 6004,
    vectorized: true,
    drivers: SigDrivers::Duration {
        row: all_null_duration_row,
        vec: own_args_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(all_null_duration_vec),
};

// go: builtinDurationDurationTimeDiffSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinDurationDurationTimeDiffSig.vecEvalDuration L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Duration)]
pub fn duration_duration_time_diff_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    lhs: Duration,
    rhs: Duration,
) -> Result<Option<Duration>, Error> {
    calculate_duration_time_diff(ctx, lhs, rhs)
}

/// `builtinDurationDurationTimeDiffSig` (go-tipb `ScalarFuncSig_DurationDurationTimeDiff` = 6007).
// go: builtinDurationDurationTimeDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinDurationDurationTimeDiffSig.vectorized L1
pub static builtinDurationDurationTimeDiffSig: SigDesc = SigDesc {
    name: "builtinDurationDurationTimeDiffSig",
    pb_code: 6007,
    vectorized: true,
    drivers: DURATION_DURATION_TIME_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinTimeTimeTimeDiffSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinTimeTimeTimeDiffSig.vecEvalDuration L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Duration)]
pub fn time_time_time_diff_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    lhs: Time,
    rhs: Time,
) -> Result<Option<Duration>, Error> {
    let tc = type_ctx(ctx);
    calculate_time_diff(&tc, lhs, rhs)
}

/// `builtinTimeTimeTimeDiffSig` (go-tipb `ScalarFuncSig_TimeTimeTimeDiff` = 6011).
// go: builtinTimeTimeTimeDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinTimeTimeTimeDiffSig.vectorized L1
pub static builtinTimeTimeTimeDiffSig: SigDesc = SigDesc {
    name: "builtinTimeTimeTimeDiffSig",
    pb_code: 6011,
    vectorized: true,
    drivers: TIME_TIME_TIME_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinDurationStringTimeDiffSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinDurationStringTimeDiffSig.vecEvalDuration L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Duration)]
pub fn duration_string_time_diff_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    lhs: Duration,
    rhs_str: &[u8],
) -> Result<Option<Duration>, Error> {
    let tc = type_ctx(ctx);
    let (rhs, _, is_dur, err) = convert_string_to_duration(&tc, rhs_str, f.tp.get_decimal());
    err?;
    if !is_dur {
        return Ok(None);
    }
    calculate_duration_time_diff(ctx, lhs, rhs)
}

/// `builtinDurationStringTimeDiffSig` (go-tipb `ScalarFuncSig_DurationStringTimeDiff` = 6006).
// go: builtinDurationStringTimeDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinDurationStringTimeDiffSig.vectorized L1
pub static builtinDurationStringTimeDiffSig: SigDesc = SigDesc {
    name: "builtinDurationStringTimeDiffSig",
    pb_code: 6006,
    vectorized: true,
    drivers: DURATION_STRING_TIME_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinStringDurationTimeDiffSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinStringDurationTimeDiffSig.vecEvalDuration L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Duration)]
pub fn string_duration_time_diff_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    lhs_str: &[u8],
    rhs: Duration,
) -> Result<Option<Duration>, Error> {
    let tc = type_ctx(ctx);
    let (lhs, _, is_dur, err) = convert_string_to_duration(&tc, lhs_str, f.tp.get_decimal());
    err?;
    if !is_dur {
        return Ok(None);
    }
    calculate_duration_time_diff(ctx, lhs, rhs)
}

/// `builtinStringDurationTimeDiffSig` (go-tipb `ScalarFuncSig_StringDurationTimeDiff` = 6009).
// go: builtinStringDurationTimeDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinStringDurationTimeDiffSig.vectorized L1
pub static builtinStringDurationTimeDiffSig: SigDesc = SigDesc {
    name: "builtinStringDurationTimeDiffSig",
    pb_code: 6009,
    vectorized: true,
    drivers: STRING_DURATION_TIME_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinTimeStringTimeDiffSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinTimeStringTimeDiffSig.vecEvalDuration L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Duration)]
pub fn time_string_time_diff_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    lhs: Time,
    rhs_str: &[u8],
) -> Result<Option<Duration>, Error> {
    let tc = type_ctx(ctx);
    let (_, rhs, is_dur, err) = convert_string_to_duration(&tc, rhs_str, f.tp.get_decimal());
    err?;
    if is_dur {
        return Ok(None);
    }
    calculate_time_diff(&tc, lhs, rhs)
}

/// `builtinTimeStringTimeDiffSig` (go-tipb `ScalarFuncSig_TimeStringTimeDiff` = 6005).
// go: builtinTimeStringTimeDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinTimeStringTimeDiffSig.vectorized L1
pub static builtinTimeStringTimeDiffSig: SigDesc = SigDesc {
    name: "builtinTimeStringTimeDiffSig",
    pb_code: 6005,
    vectorized: true,
    drivers: TIME_STRING_TIME_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinStringTimeTimeDiffSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinStringTimeTimeDiffSig.vecEvalDuration L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Duration)]
pub fn string_time_time_diff_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    lhs_str: &[u8],
    rhs: Time,
) -> Result<Option<Duration>, Error> {
    let tc = type_ctx(ctx);
    let (_, lhs, is_dur, err) = convert_string_to_duration(&tc, lhs_str, f.tp.get_decimal());
    err?;
    if is_dur {
        return Ok(None);
    }
    calculate_time_diff(&tc, lhs, rhs)
}

/// `builtinStringTimeTimeDiffSig` (go-tipb `ScalarFuncSig_StringTimeTimeDiff` = 6008).
// go: builtinStringTimeTimeDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinStringTimeTimeDiffSig.vectorized L1
pub static builtinStringTimeTimeDiffSig: SigDesc = SigDesc {
    name: "builtinStringTimeTimeDiffSig",
    pb_code: 6008,
    vectorized: true,
    drivers: STRING_TIME_TIME_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinStringStringTimeDiffSig.evalDuration L1
// go: pkg/expression/builtin_time_vec_generated.go builtinStringStringTimeDiffSig.vecEvalDuration L2 (vectorized driver of this body, M-EVAL)
#[eval_fn(Duration)]
pub fn string_string_time_diff_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    lhs_str: &[u8],
    rhs_str: &[u8],
) -> Result<Option<Duration>, Error> {
    let tc = type_ctx(ctx);
    let fsp = f.tp.get_decimal();
    let (lhs_dur, lhs_time, lhs_is_dur, err) = convert_string_to_duration(&tc, lhs_str, fsp);
    err?;
    let (rhs_dur, rhs_time, rhs_is_dur, err) = convert_string_to_duration(&tc, rhs_str, fsp);
    err?;
    if lhs_is_dur != rhs_is_dur {
        return Ok(None);
    }
    if lhs_is_dur {
        calculate_duration_time_diff(ctx, lhs_dur, rhs_dur)
    } else {
        calculate_time_diff(&tc, lhs_time, rhs_time)
    }
}

/// `builtinStringStringTimeDiffSig` (go-tipb `ScalarFuncSig_StringStringTimeDiff` = 6010).
// go: builtinStringStringTimeDiffSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec_generated.go builtinStringStringTimeDiffSig.vectorized L1
pub static builtinStringStringTimeDiffSig: SigDesc = SigDesc {
    name: "builtinStringStringTimeDiffSig",
    pb_code: 6010,
    vectorized: true,
    drivers: STRING_STRING_TIME_DIFF_EVAL,
    args_fallback: ArgsFallback::None,
};
