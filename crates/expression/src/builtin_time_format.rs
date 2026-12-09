//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec.go
//!
//! Date/time formatting & parsing functions (block D08.7, slice `TIME2` of
//! `specs/D08.7-time-funcs/spec.md`):
//!
//! - `dateFormatFunctionClass` / `builtinDateFormatSig`
//! - `getFormatFunctionClass` / `builtinGetFormatSig`
//! - `strToDateFunctionClass` / `builtinStrToDate{Date,Datetime,Duration}Sig`
//! - `timeFormatFunctionClass` / `builtinTimeFormatSig`

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::strconv::format_float;
use tidb_base::mysql;
use tidb_chunk::{Chunk, Column, Row};
use tidb_expression_macros::eval_fn;
use tidb_parser::types::{ETDatetime, ETDuration, ETString};
use tidb_types::errors::{DateTimeStr, ErrTruncatedWrongVal, ErrWrongValue, ErrWrongValueForType};
use tidb_types::fsp::{MaxFsp, MinFsp};
use tidb_types::json::{
    JSONTypeCodeDate, JSONTypeCodeDatetime, JSONTypeCodeDuration, JSONTypeCodeString,
    JSONTypeCodeTimestamp,
};
use tidb_types::time::{Duration, Time, ZeroDuration, get_format_type, parse_duration};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_cast::wrap_with_cast_as_string;
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, err_ctx, location, sql_mode, type_ctx};
use crate::errors::handle_invalid_time_error;
use crate::eval::{ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigView, rt};
use crate::expression::{EvalState, Expr, ExprRef};

// GET_FORMAT format and location constants (pkg/expression/builtin_time.go:51-63).
const DATE_FORMAT_NAME: &[u8] = b"DATE";
const DATETIME_FORMAT_NAME: &[u8] = b"DATETIME";
const TIMESTAMP_FORMAT_NAME: &[u8] = b"TIMESTAMP";
const TIME_FORMAT_NAME: &[u8] = b"TIME";

const USA_LOCATION: &[u8] = b"USA";
const JIS_LOCATION: &[u8] = b"JIS";
const ISO_LOCATION: &[u8] = b"ISO";
const EUR_LOCATION: &[u8] = b"EUR";
const INTERNAL_LOCATION: &[u8] = b"INTERNAL";

// ---------------------------------------------------------------- DATE_FORMAT

/// `dateFormatFunctionClass`.
#[derive(Debug)]
pub struct DateFormatFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `DATE_FORMAT` function class singleton (`builtin.go:699`).
pub static DATE_FORMAT_CLASS: DateFormatFunctionClass = DateFormatFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::DateFormat,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for DateFormatFunctionClass {
    // go: dateFormatFunctionClass.getFunction L1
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
            &[ETDatetime, ETString],
        )?;
        // worst case: formatMask=%r%r%r...%r, each %r takes 11 characters
        let arg1_flen = bf.args[1].get_type(&*ctx.get_eval_ctx()).get_flen();
        Arc::make_mut(&mut bf.tp).set_flen((arg1_flen + 1) / 2 * 11);
        Ok(bf.with_sig(&builtinDateFormatSig))
    }
}

// go: builtinDateFormatSig.evalString L1
// go: pkg/expression/builtin_time_vec.go builtinDateFormatSig.vecEvalString L2 (row downgrades args[0] error via handleInvalidTimeError; vec propagates VecEvalTime error directly)
#[eval_fn(String, lazy)]
pub fn date_format(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let t = match args.time(ctx, 0) {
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
    let Some(format_mask) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    // MySQL compatibility: if format mask is "0" then return "0" without warnings.
    if format_mask.as_ref() == b"0" {
        out.extend_from_slice(b"0");
        return Ok(Some(()));
    }
    if t.invalid_zero() {
        // MySQL compatibility: 0 | 0.0 should be converted to null without warnings.
        let (n, err) = t.to_number().to_int();
        let is_orig_int_or_dec_zero = err.is_ok() && n == 0;
        // Args like "0000-00-00", "0000-00-00 00:00:00" set Fsp to 6.
        let is_orig_str_zero = t.fsp() > 0;
        if is_orig_int_or_dec_zero && !is_orig_str_zero {
            return Ok(None);
        }
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(t.string())]),
        )?;
        return Ok(None);
    }
    let res = t.date_format(&format_mask)?;
    out.extend_from_slice(&res);
    Ok(Some(()))
}

/// `builtinDateFormatSig` (go-tipb `ScalarFuncSig_DateFormatSig` = 6001).
// go: builtinDateFormatSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinDateFormatSig.vectorized L1
pub static builtinDateFormatSig: SigDesc = SigDesc {
    name: "builtinDateFormatSig",
    pb_code: 6001,
    vectorized: true,
    drivers: DATE_FORMAT,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- GET_FORMAT

/// `getFormatFunctionClass`.
#[derive(Debug)]
pub struct GetFormatFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `GET_FORMAT` function class singleton (`builtin.go:709`).
pub static GET_FORMAT_CLASS: GetFormatFunctionClass = GetFormatFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::GetFormat,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for GetFormatFunctionClass {
    // go: getFormatFunctionClass.getFunction L1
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
            &[ETString, ETString],
        )?;
        Arc::make_mut(&mut bf.tp).set_flen(17);
        Ok(bf.with_sig(&builtinGetFormatSig))
    }
}

// go: pkg/expression/builtin_time_vec.go builtinGetFormatSig.getFormat L1
fn get_format_pattern(format: &[u8], location: &[u8]) -> &'static [u8] {
    match format {
        DATE_FORMAT_NAME => match location {
            USA_LOCATION => b"%m.%d.%Y",
            JIS_LOCATION | ISO_LOCATION => b"%Y-%m-%d",
            EUR_LOCATION => b"%d.%m.%Y",
            INTERNAL_LOCATION => b"%Y%m%d",
            _ => b"",
        },
        DATETIME_FORMAT_NAME | TIMESTAMP_FORMAT_NAME => match location {
            USA_LOCATION | EUR_LOCATION => b"%Y-%m-%d %H.%i.%s",
            JIS_LOCATION | ISO_LOCATION => b"%Y-%m-%d %H:%i:%s",
            INTERNAL_LOCATION => b"%Y%m%d%H%i%s",
            _ => b"",
        },
        TIME_FORMAT_NAME => match location {
            USA_LOCATION => b"%h:%i:%s %p",
            JIS_LOCATION | ISO_LOCATION => b"%H:%i:%s",
            EUR_LOCATION => b"%H.%i.%s",
            INTERNAL_LOCATION => b"%H%i%s",
            _ => b"",
        },
        _ => b"",
    }
}

// go: builtinGetFormatSig.evalString L1
// go: pkg/expression/builtin_time_vec.go builtinGetFormatSig.vecEvalString L2 (row driver via #[eval_fn])
#[eval_fn(String)]
pub fn get_format(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    t: &[u8],
    l: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(get_format_pattern(t, l));
    Ok(Some(()))
}

/// `builtinGetFormatSig` (go-tipb `ScalarFuncSig_GetFormat` = 6032).
// go: builtinGetFormatSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinGetFormatSig.vectorized L1
pub static builtinGetFormatSig: SigDesc = SigDesc {
    name: "builtinGetFormatSig",
    pb_code: 6032,
    vectorized: true,
    drivers: GET_FORMAT,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- STR_TO_DATE

/// `strToDateFunctionClass`.
#[derive(Debug)]
pub struct StrToDateFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `STR_TO_DATE` function class singleton (`builtin.go:725`).
pub static STR_TO_DATE_CLASS: StrToDateFunctionClass = StrToDateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::StrToDate,
        min_args: 2,
        max_args: 2,
    },
};

impl StrToDateFunctionClass {
    // go: strToDateFunctionClass.getRetTp L1
    fn get_ret_tp(&self, ctx: &dyn BuildContext, arg: &ExprRef) -> (u8, isize) {
        let mut tp = mysql::TypeDatetime;
        if !matches!(arg.as_ref(), Expr::Constant(_)) {
            return (tp, MaxFsp);
        }
        let Ok(str_arg) = wrap_with_cast_as_string(ctx, Arc::clone(arg)) else {
            return (tp, 0);
        };
        let eval_ctx = ctx.get_eval_ctx();
        let st = EvalState::new();
        let Ok(Some(format)) = str_arg.eval_string(&*eval_ctx, &st, Row::default()) else {
            return (tp, 0);
        };
        let (is_duration, is_date) = get_format_type(&format);
        if is_duration && !is_date {
            tp = mysql::TypeDuration;
        } else if !is_duration && is_date {
            tp = mysql::TypeDate;
        }
        let mut fsp = 0;
        if format.windows(2).any(|w| w == b"%f") {
            fsp = MaxFsp;
        }
        (tp, fsp)
    }
}

impl FunctionClass for StrToDateFunctionClass {
    // go: strToDateFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let (ret_tp, fsp) = self.get_ret_tp(ctx, &args[1]);
        match ret_tp {
            mysql::TypeDate => {
                let mut bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETDatetime,
                    &[ETString, ETString],
                )?;
                bf.set_decimal_and_flen_for_date();
                Ok(bf.with_sig(&builtinStrToDateDateSig))
            }
            mysql::TypeDatetime => {
                let mut bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETDatetime,
                    &[ETString, ETString],
                )?;
                bf.set_decimal_and_flen_for_datetime(fsp as i32);
                Ok(bf.with_sig(&builtinStrToDateDatetimeSig))
            }
            mysql::TypeDuration => {
                let mut bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETDuration,
                    &[ETString, ETString],
                )?;
                bf.set_decimal_and_flen_for_time(fsp as i32);
                Ok(bf.with_sig(&builtinStrToDateDurationSig))
            }
            _ => unreachable!("get_ret_tp only returns TypeDate, TypeDatetime, or TypeDuration"),
        }
    }
}

// go: builtinStrToDateDateSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinStrToDateDateSig.vecEvalTime L2 (row uses ErrWrongValueForType on zero-date; vec uses ErrWrongValue)
#[eval_fn(Time)]
pub fn str_to_date_date(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    date: &[u8],
    format: &[u8],
) -> Result<Option<Time>, Error> {
    let mut t = Time::default();
    let tc = type_ctx(ctx);
    if !t.str_to_date(&tc, date, format) {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(t.string())]),
        )?;
        return Ok(None);
    }
    if sql_mode(ctx).has_no_zero_date_mode() && (t.year() == 0 || t.month() == 0 || t.day() == 0) {
        let err = if f.vector() {
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(t.string())])
        } else {
            ErrWrongValueForType.gen_with_stack_by_args(vec![
                Arg::from(DateTimeStr),
                Arg::Bytes(date.to_vec()),
                Arg::from(ast::StrToDate),
            ])
        };
        handle_invalid_time_error(ctx, err)?;
        return Ok(None);
    }
    t.set_type(mysql::TypeDate);
    t.set_fsp(MinFsp);
    Ok(Some(t))
}

/// `builtinStrToDateDateSig` (go-tipb `ScalarFuncSig_StrToDateDate` = 6085).
// go: builtinStrToDateDateSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinStrToDateDateSig.vectorized L1
pub static builtinStrToDateDateSig: SigDesc = SigDesc {
    name: "builtinStrToDateDateSig",
    pb_code: 6085,
    vectorized: true,
    drivers: STR_TO_DATE_DATE,
    args_fallback: ArgsFallback::None,
};

// go: builtinStrToDateDatetimeSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinStrToDateDatetimeSig.vecEvalTime L2 (row driver via #[eval_fn])
#[eval_fn(Time)]
pub fn str_to_date_datetime(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    date: &[u8],
    format: &[u8],
) -> Result<Option<Time>, Error> {
    let mut t = Time::default();
    let tc = type_ctx(ctx);
    if !t.str_to_date(&tc, date, format) {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(t.string())]),
        )?;
        return Ok(None);
    }
    if sql_mode(ctx).has_no_zero_date_mode() && (t.year() == 0 || t.month() == 0 || t.day() == 0) {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(t.string())]),
        )?;
        return Ok(None);
    }
    t.set_type(mysql::TypeDatetime);
    t.set_fsp(f.tp.get_decimal());
    Ok(Some(t))
}

/// `builtinStrToDateDatetimeSig` (go-tipb `ScalarFuncSig_StrToDateDatetime` = 6086).
// go: builtinStrToDateDatetimeSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinStrToDateDatetimeSig.vectorized L1
pub static builtinStrToDateDatetimeSig: SigDesc = SigDesc {
    name: "builtinStrToDateDatetimeSig",
    pb_code: 6086,
    vectorized: true,
    drivers: STR_TO_DATE_DATETIME,
    args_fallback: ArgsFallback::None,
};

// go: builtinStrToDateDurationSig.evalDuration L1
// go: pkg/expression/builtin_time_vec.go builtinStrToDateDurationSig.vecEvalDuration L2 (row driver via #[eval_fn])
#[eval_fn(Duration)]
pub fn str_to_date_duration(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    date: &[u8],
    format: &[u8],
) -> Result<Option<Duration>, Error> {
    let mut t = Time::default();
    let tc = type_ctx(ctx);
    if !t.str_to_date(&tc, date, format) {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(t.string())]),
        )?;
        return Ok(None);
    }
    t.set_fsp(f.tp.get_decimal());
    let dur = t.convert_to_duration()?;
    Ok(Some(dur))
}

/// `builtinStrToDateDurationSig` (go-tipb `ScalarFuncSig_StrToDateDuration` = 6087).
// go: builtinStrToDateDurationSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinStrToDateDurationSig.vectorized L1
pub static builtinStrToDateDurationSig: SigDesc = SigDesc {
    name: "builtinStrToDateDurationSig",
    pb_code: 6087,
    vectorized: true,
    drivers: STR_TO_DATE_DURATION,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIME_FORMAT

/// `timeFormatFunctionClass`.
#[derive(Debug)]
pub struct TimeFormatFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `TIME_FORMAT` function class singleton (`builtin.go:730`).
pub static TIME_FORMAT_CLASS: TimeFormatFunctionClass = TimeFormatFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TimeFormat,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for TimeFormatFunctionClass {
    // go: timeFormatFunctionClass.getFunction L1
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
            &[ETDuration, ETString],
        )?;
        // worst case: formatMask=%r%r%r...%r, each %r takes 11 characters
        let arg1_flen = bf.args[1].get_type(&*ctx.get_eval_ctx()).get_flen();
        Arc::make_mut(&mut bf.tp).set_flen((arg1_flen + 1) / 2 * 11);
        Ok(bf.with_sig(&builtinTimeFormatSig))
    }
}

// go: builtinTimeFormatSig.formatTime L1
fn format_time(t: Duration, format_mask: &[u8]) -> Result<Vec<u8>, Error> {
    t.duration_format(format_mask)
}

// glue: evaluate `TIME_FORMAT` arg 0 top-down preserving Go's `(dur, isNull, err)` triple in a single pass.
// Go `builtinTimeFormatSig.evalString` continues formatting `dur` whenever `!isNull` even if `err != nil`
// (e.g. `ParseDuration` overflow truncation or `CAST(JSON_STR AS TIME)`), whereas `Expr::eval_duration`
// collapses `(dur, false, err)` into `Err(err)`. Evaluating cast/forwarding wrappers top-down avoids
// double-evaluating `args[0]` and preserves Go `builtin_cast.go` `isNull` semantics for every cast wrapper.
fn eval_duration_go_triple(
    expr: &ExprRef,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> (Duration, bool, Option<Error>) {
    if let Expr::ScalarFunction(sf) = expr.as_ref() {
        let fsp = sf.function.tp.get_decimal();
        match sf.function.sig.name {
            "builtinCastStringAsDurationSig" => {
                let val = match sf.function.args[0].eval_string(ctx, st, row) {
                    Ok(Some(v)) => v,
                    Ok(None) => return (ZeroDuration, true, None),
                    Err(e) => return (ZeroDuration, true, Some(e)),
                };
                let (res, is_null, err) = parse_duration(&type_ctx(ctx), &val, fsp);
                let err = match err {
                    Err(e) if ErrTruncatedWrongVal.equal(&e) => err_ctx(ctx).handle_error(e).err(),
                    other => other.err(),
                };
                return (res, is_null, err);
            }
            "builtinCastTimeAsDurationSig" => {
                let val = match sf.function.args[0].eval_time(ctx, st, row) {
                    Ok(Some(v)) => v,
                    Ok(None) => return (ZeroDuration, true, None),
                    Err(e) => return (ZeroDuration, true, Some(e)),
                };
                let res = match val.convert_to_duration() {
                    Ok(d) => d,
                    Err(e) => return (ZeroDuration, false, Some(e)),
                };
                let (res, err) = res.round_frac(fsp, &location(ctx));
                return (res, false, err.err());
            }
            "builtinCastDurationAsDurationSig" => {
                let (res, is_null, err) =
                    eval_duration_go_triple(&sf.function.args[0], ctx, st, row);
                if is_null || err.is_some() {
                    return (res, is_null, err);
                }
                let (res, err) = res.round_frac(fsp, &location(ctx));
                return (res, false, err.err());
            }
            "builtinCastJSONAsDurationSig" => {
                let val = match sf.function.args[0].eval_json(ctx, st, row) {
                    Ok(Some(v)) => v,
                    Ok(None) => return (ZeroDuration, true, None),
                    Err(e) => return (ZeroDuration, true, Some(e)),
                };
                let tc = type_ctx(ctx);
                match val.type_code {
                    JSONTypeCodeDate | JSONTypeCodeDatetime | JSONTypeCodeTimestamp => {
                        let time = val.get_time_with_fsp(fsp);
                        let res = match time.convert_to_duration() {
                            Ok(d) => d,
                            Err(e) => return (ZeroDuration, false, Some(e)),
                        };
                        let (res, err) = res.round_frac(fsp, &location(ctx));
                        return (res, false, err.err());
                    }
                    JSONTypeCodeDuration => return (val.get_duration(), false, None),
                    JSONTypeCodeString => {
                        let s = match val.unquote() {
                            Ok(s) => s,
                            Err(e) => return (ZeroDuration, false, Some(e)),
                        };
                        let (res, _, err) = parse_duration(&tc, &s, fsp);
                        let err = match err {
                            Err(e) if ErrTruncatedWrongVal.equal(&e) => {
                                tc.handle_truncate(Err(e)).err()
                            }
                            other => other.err(),
                        };
                        return (res, false, err);
                    }
                    _ => {
                        let err = ErrTruncatedWrongVal.gen_with_stack_by_args(vec![
                            Arg::from("TIME"),
                            Arg::go_string(val.string()),
                        ]);
                        return (ZeroDuration, true, tc.handle_truncate(Err(err)).err());
                    }
                }
            }
            "builtinCastRealAsDurationSig" => {
                let val = match sf.function.args[0].eval_real(ctx, st, row) {
                    Ok(Some(v)) => v,
                    Ok(None) => return (ZeroDuration, true, None),
                    Err(e) => return (ZeroDuration, true, Some(e)),
                };
                let tc = type_ctx(ctx);
                let (res, _, err) =
                    parse_duration(&tc, format_float(val, b'f', -1, 64).as_bytes(), fsp);
                if let Err(e) = err {
                    if ErrTruncatedWrongVal.equal(&e) {
                        return (res, true, tc.handle_truncate(Err(e)).err());
                    }
                    return (res, false, Some(e));
                }
                return (res, false, None);
            }
            "builtinCastDecimalAsDurationSig" => {
                let val = match sf.function.args[0].eval_decimal(ctx, st, row) {
                    Ok(Some(v)) => v,
                    Ok(None) => return (ZeroDuration, true, None),
                    Err(e) => return (ZeroDuration, true, Some(e)),
                };
                let (res, _, err) = parse_duration(&type_ctx(ctx), &val.to_string(), fsp);
                if let Err(e) = err {
                    if ErrTruncatedWrongVal.equal(&e) {
                        return (res, true, err_ctx(ctx).handle_error(e).err());
                    }
                    return (res, false, Some(e));
                }
                return (res, false, None);
            }
            "builtinDurationAnyValueSig" => {
                return eval_duration_go_triple(&sf.function.args[0], ctx, st, row);
            }
            "builtinNameConstDurationSig" if sf.function.args.len() > 1 => {
                return eval_duration_go_triple(&sf.function.args[1], ctx, st, row);
            }
            _ => {}
        }
    }
    match expr.eval_duration(ctx, st, row) {
        Ok(Some(d)) => (d, false, None),
        Ok(None) => (ZeroDuration, true, None),
        Err(err) => (ZeroDuration, true, Some(err)),
    }
}

// go: builtinTimeFormatSig.evalString L1
fn time_format_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let (dur, is_null, err) = eval_duration_go_triple(&b.args[0], ctx, st, row);
    if let Some(ref e) = err {
        tidb_base::log_warn!("time_format.args[0].EvalDuration failed", "error" => e);
    }
    if is_null {
        return match err {
            Some(e) => Err(e),
            None => Ok(None),
        };
    }
    let Some(format_mask) = b.args[1].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let res = format_time(dur, &format_mask)?;
    Ok(Some(res))
}

// glue: unreachable vec placeholder; builtinTimeFormatSig dispatches through ArgsFallback::OwnArgs(time_format_vec)
fn time_format_vec_placeholder(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _args: &[&Column],
    _out: &mut Column,
) -> Result<(), Error> {
    unreachable!("builtinTimeFormatSig uses ArgsFallback::OwnArgs(time_format_vec)")
}

/// Vectorized `TIME_FORMAT` (`ArgsFallback::OwnArgs`): evaluates `args[0]` first and falls back to
/// row-by-row `eval_string` if `VecEvalDuration` fails (matching Go `vecEvalStringByRows`).
// go: pkg/expression/builtin_time_vec.go builtinTimeFormatSig.vecEvalString L1
fn time_format_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    if eval_arg(0, &mut buf).is_err() {
        result.reserve_string(n);
        for i in 0..n {
            match b.eval_string(ctx, st, input.get_row(i))? {
                Some(v) => result.append_string(&v),
                None => result.append_null(),
            }
        }
        return Ok(());
    }
    let mut buf1 = rt::empty_column();
    eval_arg(1, &mut buf1)?;
    result.reserve_string(n);
    for i in 0..n {
        if buf.is_null(i) || buf1.is_null(i) {
            result.append_null();
            continue;
        }
        let dur = buf.get_duration(i, 0);
        let res = format_time(dur, buf1.get_string(i))?;
        result.append_string(&res);
    }
    Ok(())
}

/// `builtinTimeFormatSig` (go-tipb `ScalarFuncSig_TimeFormat` = 6107).
// go: builtinTimeFormatSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinTimeFormatSig.vectorized L1
pub static builtinTimeFormatSig: SigDesc = SigDesc {
    name: "builtinTimeFormatSig",
    pb_code: 6107,
    vectorized: true,
    drivers: SigDrivers::String {
        row: time_format_row,
        vec: time_format_vec_placeholder,
        args: &[ETDuration, ETString],
    },
    args_fallback: ArgsFallback::OwnArgs(time_format_vec),
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constant::Constant;
    use crate::scalar_function::new_function;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::Datum;
    use tidb_types::field_type::new_field_type;

    fn str_const(s: &str) -> ExprRef {
        let mut d = Datum::default();
        d.set_string(s.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
        Expr::Constant(Constant::new(d, new_field_type(mysql::TypeVarchar))).into_ref()
    }

    #[test]
    fn get_expression_fsp_const_and_expr() {
        let bctx = es::new_expr_context(vec![]);
        assert_eq!(
            crate::builtin_time::get_expression_fsp(&*bctx, &str_const("2020-01-02 03:04:05.123"))
                .unwrap(),
            3
        );
        assert_eq!(
            crate::builtin_time::get_expression_fsp(&*bctx, &str_const("2020-01-02")).unwrap(),
            0
        );
        let null_const = Expr::Constant(Constant::new(
            Datum::default(),
            new_field_type(mysql::TypeNull),
        ))
        .into_ref();
        assert_eq!(
            crate::builtin_time::get_expression_fsp(&*bctx, &null_const).unwrap(),
            0
        );
    }

    #[test]
    fn str_to_date_date_format_time_format_get_format_smoke() {
        let bctx = es::new_expr_context(vec![]);
        let ectx = bctx.get_eval_ctx();
        let st = EvalState::new();

        // STR_TO_DATE -> DATE
        let e = new_function(
            &*bctx,
            ast::StrToDate,
            new_field_type(mysql::TypeUnspecified),
            vec![str_const("01,5,2013"), str_const("%d,%m,%Y")],
        )
        .unwrap();
        assert_eq!(e.get_type(&*ectx).get_type(), mysql::TypeDate);
        let tm = e.eval_time(&*ectx, &st, Row::default()).unwrap().unwrap();
        assert_eq!(tm.string(), b"2013-05-01");

        // DATE_FORMAT
        let df = new_function(
            &*bctx,
            ast::DateFormat,
            new_field_type(mysql::TypeUnspecified),
            vec![
                str_const("2020-01-02 03:04:05"),
                str_const("%Y/%m/%d %H:%i"),
            ],
        )
        .unwrap();
        assert_eq!(
            df.eval_string(&*ectx, &st, Row::default()).unwrap(),
            Some(b"2020/01/02 03:04".to_vec())
        );

        // TIME_FORMAT
        let tf = new_function(
            &*bctx,
            ast::TimeFormat,
            new_field_type(mysql::TypeUnspecified),
            vec![str_const("100:00:00"), str_const("%H %k %h %I %l")],
        )
        .unwrap();
        assert_eq!(
            tf.eval_string(&*ectx, &st, Row::default()).unwrap(),
            Some(b"100 100 04 04 4".to_vec())
        );

        // GET_FORMAT
        let gf = new_function(
            &*bctx,
            ast::GetFormat,
            new_field_type(mysql::TypeUnspecified),
            vec![str_const("DATE"), str_const("USA")],
        )
        .unwrap();
        assert_eq!(
            gf.eval_string(&*ectx, &st, Row::default()).unwrap(),
            Some(b"%m.%d.%Y".to_vec())
        );
    }
}
