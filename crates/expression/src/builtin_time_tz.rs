//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec.go
//!
//! Unix timestamp & time zone conversion functions (block D08.7, slice `TIME4` of
//! `specs/D08.7-time-funcs/spec.md`):
//!
//! - `unixTimestampFunctionClass` / `builtinUnixTimestamp{Current,Int,Dec}Sig`
//! - `fromUnixTimeFunctionClass` / `builtinFromUnixTime{1Arg,2Arg}Sig`
//! - `convertTzFunctionClass` / `builtinConvertTzSig`
//! - Free helpers: `goTimeToMysqlUnixTimestamp`, `evalFromUnixTime`, `fieldString`
//!   (`getTimeZone` and `convertTimeToMysqlTime` live in `builtin_time.rs`, and `P1-1`
//!   `timeZone2int` lives in `util.rs`).

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql;
use tidb_base::terror;
use tidb_chunk::{Chunk, Column, Row};
use tidb_expression_macros::eval_fn;
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETInt, ETReal, ETString, EvalType, UnspecifiedLength,
};
use tidb_types::MyDecimal;
use tidb_types::errors::{DateTimeStr, ErrOverflow, ErrTruncated, ErrWrongValue};
use tidb_types::fsp::{MaxFsp, MinFsp};
use tidb_types::mydecimal::{MODE_HALF_UP, MODE_TRUNCATE, decimal_mul, decimal_sub};
use tidb_types::time::{Time, date_fsp, from_go_time, new_time};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_cast::with_type_mut;
use crate::builtin_registry::FunctionClass;
use crate::builtin_time::{convert_time_to_mysql_time, get_time_zone};
use crate::context::{BuildContext, EvalContext, location, type_ctx};
use crate::errors::handle_invalid_time_error;
use crate::eval::{ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigView, rt};
use crate::expression::{EvalState, Expr, ExprRef};
use crate::helper::get_stmt_timestamp;
use crate::util::time_zone2int;

/// Exact ASCII byte matcher for Go's `convertTz` offset regexp
/// `(^[-+](0?[0-9]|1[0-3]):[0-5]?\d$)|(^\+14:00?$)`.
// go-std: regexp.Regexp.MatchString L2 (fixed byte matcher for convertTz timezone offset pattern)
fn is_valid_tz_offset(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 4 || (b[0] != b'+' && b[0] != b'-') {
        return false;
    }
    let Some(colon) = b.iter().position(|&c| c == b':') else {
        return false;
    };
    let h = &b[1..colon];
    let m = &b[colon + 1..];
    if b[0] == b'+' && h == b"14" {
        return m == b"0" || m == b"00";
    }
    let hour_ok = match h {
        [d] => d.is_ascii_digit(),
        [b'0', d] => d.is_ascii_digit(),
        [b'1', d] => (b'0'..=b'3').contains(d),
        _ => false,
    };
    let min_ok = match m {
        [d] => d.is_ascii_digit(),
        [d0, d1] => (b'0'..=b'5').contains(d0) && d1.is_ascii_digit(),
        _ => false,
    };
    hour_ok && min_ok
}

// ---------------------------------------------------------------- shared helpers

/// fieldString reports whether `field_type` is one of Go's string/blob types checked by
/// `fromUnixTimeFunctionClass.getFunction` (`builtin_time.go:1744`).
// go: fieldString L1
fn field_string(field_type: u8) -> bool {
    matches!(
        field_type,
        mysql::TypeString
            | mysql::TypeVarchar
            | mysql::TypeTinyBlob
            | mysql::TypeMediumBlob
            | mysql::TypeLongBlob
            | mysql::TypeBlob
    )
}

/// goTimeToMysqlUnixTimestamp converts a `gostd::time::Time` to a truncated MySQL Unix
/// timestamp decimal in `[1970-01-01 00:00:01.000000 UTC, 3001-01-18 23:59:59.999999 UTC]`.
// go: goTimeToMysqlUnixTimestamp L1
fn go_time_to_mysql_unix_timestamp(t: &gotime::Time, decimal: isize) -> Result<MyDecimal, Error> {
    let micro_seconds = t.unix() * 1_000_000 + t.nanosecond() / 1_000;
    if !(1_000_000..=32_536_771_199_999_999).contains(&micro_seconds) {
        return Ok(MyDecimal::default());
    }
    let mut dec = MyDecimal::default();
    dec.from_uint(micro_seconds as u64);
    dec.shift(-6)?;
    dec.round_in_place(decimal, MODE_TRUNCATE)?;
    Ok(dec)
}

/// evalFromUnixTime converts a decimal Unix timestamp into a `Time` in `typeCtx(ctx).Location()`.
// go: evalFromUnixTime L1
fn eval_from_unix_time(
    ctx: &dyn EvalContext,
    mut fsp: isize,
    unix_ts: &MyDecimal,
) -> Result<Option<Time>, Error> {
    if unix_ts.is_negative() {
        return Ok(None);
    }
    let (integral_part, err) = unix_ts.to_int();
    if let Err(e) = err
        && !ErrTruncated.equal(&e)
        && !ErrOverflow.equal(&e)
    {
        return Err(e);
    }
    if integral_part > 32_536_771_199 {
        return Ok(None);
    }
    let mut integer_dec = MyDecimal::default();
    integer_dec.from_int(integral_part);
    let mut frac_dec = MyDecimal::default();
    decimal_sub(unix_ts, &integer_dec, &mut frac_dec)?;
    let mut nano = MyDecimal::default();
    nano.from_int(gotime::SECOND);
    let mut x = MyDecimal::default();
    decimal_mul(&frac_dec, &nano, &mut x)?;
    let (fractional_part, err) = x.to_int();
    if let Err(e) = err
        && !ErrTruncated.equal(&e)
    {
        return Err(e);
    }
    if fsp < 0 {
        fsp = MaxFsp;
    }
    let tc = type_ctx(ctx);
    let tmp = gotime::unix(integral_part, fractional_part).in_loc(&tc.location());
    let t = convert_time_to_mysql_time(&tmp, fsp, MODE_HALF_UP)?;
    Ok(Some(t))
}

// ---------------------------------------------------------------- FROM_UNIXTIME

/// `fromUnixTimeFunctionClass`.
#[derive(Debug)]
pub struct FromUnixTimeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `FROM_UNIXTIME` function class singleton (`builtin.go`).
pub static FROM_UNIX_TIME_CLASS: FromUnixTimeFunctionClass = FromUnixTimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::FromUnixTime,
        min_args: 1,
        max_args: 2,
    },
};

impl FunctionClass for FromUnixTimeFunctionClass {
    // go: fromUnixTimeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let (ret_tp, arg_tps): (EvalType, &[EvalType]) = if args.len() == 2 {
            (ETString, &[ETDecimal, ETString])
        } else {
            (ETDatetime, &[ETDecimal])
        };

        let eval_ctx = ctx.get_eval_ctx();
        let arg0_tp = args[0].get_type(&*eval_ctx).into_owned();
        let is_arg0_str = arg0_tp.eval_type() == ETString;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ret_tp, arg_tps)?;

        if field_string(arg0_tp.get_type()) {
            // Improve string cast Unix Time precision (#Fixbug35184), N13-safe copy-on-write.
            let should_adjust = matches!(
                bf.args[0].as_ref(),
                Expr::ScalarFunction(sf)
                    if sf.func_name.l == ast::Cast
                        && sf.ret_type().get_decimal() == 0
                        && sf.ret_type().get_type() == mysql::TypeNewDecimal
            );
            if should_adjust {
                with_type_mut(&mut bf.args[0], |tp| {
                    tp.set_decimal(6);
                    let field_len = (tp.get_flen() + 6).min(mysql::MaxDecimalWidth);
                    tp.set_flen(field_len);
                });
            }
        }

        if bf.args.len() > 1 {
            return Ok(bf.with_sig(&builtinFromUnixTime2ArgSig));
        }

        let mut fsp = MaxFsp;
        if !is_arg0_str && arg0_tp.get_decimal() != UnspecifiedLength {
            fsp = bf.tp.get_decimal().min(arg0_tp.get_decimal());
        }
        bf.set_decimal_and_flen_for_datetime(fsp as i32);
        Ok(bf.with_sig(&builtinFromUnixTime1ArgSig))
    }
}

// go: builtinFromUnixTime1ArgSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinFromUnixTime1ArgSig.vecEvalTime L2 (the vector driver of this body, M-EVAL)
#[eval_fn(Time)]
pub fn from_unix_time_1arg(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    unix_ts: &MyDecimal,
) -> Result<Option<Time>, Error> {
    eval_from_unix_time(ctx, f.tp.get_decimal(), unix_ts)
}

/// `builtinFromUnixTime1ArgSig` (go-tipb `ScalarFuncSig_FromUnixTime1Arg` = 6088).
// go: builtinFromUnixTime1ArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinFromUnixTime1ArgSig.vectorized L1
pub static builtinFromUnixTime1ArgSig: SigDesc = SigDesc {
    name: "builtinFromUnixTime1ArgSig",
    pb_code: 6088,
    vectorized: true,
    drivers: FROM_UNIX_TIME_1ARG,
    args_fallback: ArgsFallback::None,
};

// go: builtinFromUnixTime2ArgSig.evalString L1
fn from_unix_time_2arg_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    // Go evaluates args[1] (format) before args[0] (decimal) in row mode.
    let Some(format) = b.arg(1).eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let Some(unix_ts) = b.arg(0).eval_decimal(ctx, st, row)? else {
        return Ok(None);
    };
    let Some(t) = eval_from_unix_time(ctx, b.tp.get_decimal(), &unix_ts)? else {
        return Ok(None);
    };
    let res = t.date_format(&format)?;
    Ok(Some(res))
}

// go: pkg/expression/builtin_time_vec.go builtinFromUnixTime2ArgSig.vecEvalString L1
fn from_unix_time_2arg_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    // Go evaluates args[0] (decimal) before args[1] (format) in vector mode.
    let n = input.num_rows();
    let mut buf1 = rt::empty_column();
    eval_arg(0, &mut buf1)?;
    let mut buf2 = rt::empty_column();
    eval_arg(1, &mut buf2)?;

    result.reserve_string(n);
    let fsp = b.tp.get_decimal();
    for i in 0..n {
        if buf1.is_null(i) || buf2.is_null(i) {
            result.append_null();
            continue;
        }
        let d = buf1.get_decimal(i);
        let Some(t) = eval_from_unix_time(ctx, fsp, &d)? else {
            result.append_null();
            continue;
        };
        let res = t.date_format(buf2.get_string(i))?;
        result.append_string(&res);
    }
    Ok(())
}

// glue: placeholder vector fn for OwnArgs signatures
fn own_args_vec_placeholder(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _cols: &[&Column],
    _result: &mut Column,
) -> Result<(), Error> {
    unreachable!("OwnArgs signature must be dispatched via RpnNode::RowFallback")
}

/// `builtinFromUnixTime2ArgSig` (go-tipb `ScalarFuncSig_FromUnixTime2Arg` = 6089).
// go: builtinFromUnixTime2ArgSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinFromUnixTime2ArgSig.vectorized L1
pub static builtinFromUnixTime2ArgSig: SigDesc = SigDesc {
    name: "builtinFromUnixTime2ArgSig",
    pb_code: 6089,
    vectorized: true,
    drivers: SigDrivers::String {
        row: from_unix_time_2arg_row,
        vec: own_args_vec_placeholder,
        args: &[ETDecimal, ETString],
    },
    args_fallback: ArgsFallback::OwnArgs(from_unix_time_2arg_vec),
};

// ---------------------------------------------------------------- UNIX_TIMESTAMP

/// `unixTimestampFunctionClass`.
#[derive(Debug)]
pub struct UnixTimestampFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `UNIX_TIMESTAMP` function class singleton (`builtin.go`).
pub static UNIX_TIMESTAMP_CLASS: UnixTimestampFunctionClass = UnixTimestampFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::UnixTimestamp,
        min_args: 0,
        max_args: 1,
    },
};

impl FunctionClass for UnixTimestampFunctionClass {
    // go: unixTimestampFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let (arg_tps, ret_tp, ret_decimal): (&[EvalType], EvalType, isize) = if args.is_empty() {
            (&[], ETInt, 0)
        } else {
            let arg_type = args[0].get_type(&*eval_ctx);
            let mut dec = if arg_type.eval_type() == ETString {
                if let Expr::Constant(cnst) = args[0].as_ref() {
                    let st = EvalState::new();
                    let tmp = cnst.eval_string(&*eval_ctx, &st, Row::default())?;
                    let bytes = tmp.as_deref().unwrap_or(b"");
                    bytes
                        .iter()
                        .rposition(|&b| b == b'.')
                        .map_or(0, |dot| (bytes.len() - dot - 1) as isize)
                } else {
                    UnspecifiedLength
                }
            } else {
                arg_type.get_decimal()
            };
            if dec > 6 || dec == UnspecifiedLength {
                dec = 6;
            }
            let rtp = if dec == 0 { ETInt } else { ETDecimal };
            (&[ETDatetime], rtp, dec)
        };

        let ret_flen = if ret_tp == ETInt {
            11
        } else if ret_tp == ETDecimal {
            12 + ret_decimal
        } else {
            panic!("Unexpected retTp")
        };

        let is_zero_args = args.is_empty();
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ret_tp, arg_tps)?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen_under_limit(ret_flen);
        tp.set_decimal_under_limit(ret_decimal);

        if is_zero_args {
            Ok(bf.with_sig(&builtinUnixTimestampCurrentSig))
        } else if ret_tp == ETInt {
            Ok(bf.with_sig(&builtinUnixTimestampIntSig))
        } else {
            Ok(bf.with_sig(&builtinUnixTimestampDecSig))
        }
    }
}

// go: builtinUnixTimestampCurrentSig.evalInt L1
fn unix_timestamp_current_row(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let dec = go_time_to_mysql_unix_timestamp(&now_ts, 1)?;
    let (int_val, err) = dec.to_int();
    if let Err(e) = err
        && !ErrTruncated.equal(&e)
    {
        terror::log(Some(&e));
    }
    Ok(Some(int_val))
}

// go: pkg/expression/builtin_time_vec.go builtinUnixTimestampCurrentSig.vecEvalInt L1
fn unix_timestamp_current_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    _cols: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let now_ts = get_stmt_timestamp(ctx)?;
    let dec = go_time_to_mysql_unix_timestamp(&now_ts, 1)?;
    let (int_val, err) = dec.to_int();
    if let Err(e) = err
        && !ErrTruncated.equal(&e)
    {
        terror::log(Some(&e));
    }
    result.resize_int64(n, false);
    for slot in result.int64s_mut().iter_mut().take(n) {
        *slot = int_val.into();
    }
    Ok(())
}

/// `builtinUnixTimestampCurrentSig` (go-tipb `ScalarFuncSig_UnixTimestampCurrent` = 6065).
// go: builtinUnixTimestampCurrentSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinUnixTimestampCurrentSig.vectorized L1
pub static builtinUnixTimestampCurrentSig: SigDesc = SigDesc {
    name: "builtinUnixTimestampCurrentSig",
    pb_code: 6065,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: unix_timestamp_current_row,
        vec: unix_timestamp_current_vec,
        args: &[],
    },
    args_fallback: ArgsFallback::None,
};

// go: builtinUnixTimestampIntSig.evalInt L1
fn unix_timestamp_int_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let val = match b.arg(0).eval_time(ctx, st, row) {
        Ok(Some(v)) => v,
        Ok(None) => return Ok(None),
        Err(err) => {
            if ErrWrongValue.equal(&err) {
                // Return 0 for invalid date time.
                return Ok(Some(0));
            }
            return Ok(None);
        }
    };
    let tz = location(ctx);
    let (t, err) = val.adjusted_go_time(&tz);
    if err.is_err() {
        return Ok(Some(0));
    }
    let dec = go_time_to_mysql_unix_timestamp(&t, 1)?;
    let (int_val, err) = dec.to_int();
    if let Err(e) = err
        && !ErrTruncated.equal(&e)
    {
        terror::log(Some(&e));
    }
    Ok(Some(int_val))
}

// go: pkg/expression/builtin_time_vec.go builtinUnixTimestampIntSig.vecEvalInt L1
fn unix_timestamp_int_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    result.resize_int64(n, false);
    if eval_arg(0, &mut buf).is_err() {
        for i in 0..n {
            match b.eval_int(ctx, st, input.get_row(i))? {
                Some(v) => result.int64s_mut()[i] = v.into(),
                None => result.set_null(i, true),
            }
        }
        return Ok(());
    }
    result.merge_nulls(&[&buf]);
    let tz = get_time_zone(ctx);
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        let (t, err) = buf.get_time(i).adjusted_go_time(&tz);
        if err.is_err() {
            result.int64s_mut()[i] = 0i64.into();
            continue;
        }
        let dec = go_time_to_mysql_unix_timestamp(&t, 1)?;
        let (int_val, err) = dec.to_int();
        if let Err(e) = err
            && !ErrTruncated.equal(&e)
        {
            terror::log(Some(&e));
        }
        result.int64s_mut()[i] = int_val.into();
    }
    Ok(())
}

/// `builtinUnixTimestampIntSig` (go-tipb `ScalarFuncSig_UnixTimestampInt` = 6066).
// go: builtinUnixTimestampIntSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinUnixTimestampIntSig.vectorized L1
pub static builtinUnixTimestampIntSig: SigDesc = SigDesc {
    name: "builtinUnixTimestampIntSig",
    pb_code: 6066,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: unix_timestamp_int_row,
        vec: own_args_vec_placeholder,
        args: &[ETDatetime],
    },
    args_fallback: ArgsFallback::OwnArgs(unix_timestamp_int_vec),
};

// go: builtinUnixTimestampDecSig.evalDecimal L1
fn unix_timestamp_dec_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<MyDecimal>, Error> {
    let val = match b.arg(0).eval_time(ctx, st, row) {
        Ok(Some(v)) => v,
        Ok(None) | Err(_) => return Ok(None),
    };
    let tz = get_time_zone(ctx);
    let (t, err) = val.go_time(&tz);
    if err.is_err() {
        return Ok(Some(MyDecimal::default()));
    }
    let res = go_time_to_mysql_unix_timestamp(&t, b.tp.get_decimal())?;
    Ok(Some(res))
}

// go: pkg/expression/builtin_time_vec.go builtinUnixTimestampDecSig.vecEvalDecimal L1
fn unix_timestamp_dec_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    result.resize_decimal(n, false);
    let mut time_buf = rt::empty_column();
    if eval_arg(0, &mut time_buf).is_err() {
        for i in 0..n {
            match b.eval_decimal(ctx, st, input.get_row(i))? {
                Some(v) => result.decimals_mut()[i] = v.as_wire(),
                None => result.set_null(i, true),
            }
        }
        return Ok(());
    }
    result.merge_nulls(&[&time_buf]);
    let tz = get_time_zone(ctx);
    let dec_prec = b.tp.get_decimal();
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        let (t, err) = time_buf.get_time(i).go_time(&tz);
        if err.is_err() {
            result.decimals_mut()[i] = MyDecimal::default().as_wire();
            continue;
        }
        let tmp = go_time_to_mysql_unix_timestamp(&t, dec_prec)?;
        result.decimals_mut()[i] = tmp.as_wire();
    }
    Ok(())
}

/// `builtinUnixTimestampDecSig` (go-tipb `ScalarFuncSig_UnixTimestampDec` = 6067).
// go: builtinUnixTimestampDecSig.Clone L2 (clone_from_base)
// go: pkg/expression/builtin_time_vec.go builtinUnixTimestampDecSig.vectorized L1
pub static builtinUnixTimestampDecSig: SigDesc = SigDesc {
    name: "builtinUnixTimestampDecSig",
    pb_code: 6067,
    vectorized: true,
    drivers: SigDrivers::Decimal {
        row: unix_timestamp_dec_row,
        vec: own_args_vec_placeholder,
        args: &[ETDatetime],
    },
    args_fallback: ArgsFallback::OwnArgs(unix_timestamp_dec_vec),
};

// ---------------------------------------------------------------- CONVERT_TZ

/// `convertTzFunctionClass`.
#[derive(Debug)]
pub struct ConvertTzFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `CONVERT_TZ` function class singleton (`builtin.go`).
pub static CONVERT_TZ_CLASS: ConvertTzFunctionClass = ConvertTzFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::ConvertTz,
        min_args: 3,
        max_args: 3,
    },
};

impl ConvertTzFunctionClass {
    // go: convertTzFunctionClass.getDecimal L1
    fn get_decimal(&self, ctx: &dyn BuildContext, arg: &ExprRef) -> isize {
        let mut decimal = MaxFsp;
        if let Expr::Constant(dt) = arg.as_ref() {
            let eval_ctx = ctx.get_eval_ctx();
            let tp = arg.get_type(&*eval_ctx);
            match tp.eval_type() {
                ETInt => decimal = 0,
                ETReal | ETDecimal => decimal = tp.get_decimal(),
                ETString => {
                    let st = EvalState::new();
                    if let Ok(Some(s)) = dt.eval_string(&*eval_ctx, &st, Row::default()) {
                        decimal = date_fsp(&s);
                    }
                }
                _ => {}
            }
        }
        decimal.clamp(MinFsp, MaxFsp)
    }
}

impl FunctionClass for ConvertTzFunctionClass {
    // go: convertTzFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let decimal = self.get_decimal(ctx, &args[0]);
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            ETDatetime,
            &[ETDatetime, ETString, ETString],
        )?;
        bf.set_decimal_and_flen_for_datetime(decimal as i32);
        Ok(bf.with_sig(&builtinConvertTzSig))
    }
}

// go: builtinConvertTzSig.convertTz L1
fn convert_tz_inner(
    fsp: isize,
    dt: Time,
    from_tz_bytes: &[u8],
    to_tz_bytes: &[u8],
) -> Option<Time> {
    if from_tz_bytes.is_empty() || to_tz_bytes.is_empty() {
        return None;
    }
    let Ok(from_tz_str) = std::str::from_utf8(from_tz_bytes) else {
        return None;
    };
    let Ok(to_tz_str) = std::str::from_utf8(to_tz_bytes) else {
        return None;
    };

    let from_tz = if is_valid_tz_offset(from_tz_str) {
        gotime::fixed_zone(from_tz_str, time_zone2int(from_tz_str))
    } else {
        let name = if from_tz_str.eq_ignore_ascii_case("SYSTEM") {
            "Local"
        } else {
            from_tz_str
        };
        gotime::load_location(name).ok()?
    };

    let (t, err) = dt.adjusted_go_time(&from_tz);
    if err.is_err() {
        return None;
    }
    let t = t.in_loc(&gotime::utc());

    let to_tz = if is_valid_tz_offset(to_tz_str) {
        gotime::fixed_zone(to_tz_str, time_zone2int(to_tz_str))
    } else {
        let name = if to_tz_str.eq_ignore_ascii_case("SYSTEM") {
            "Local"
        } else {
            to_tz_str
        };
        gotime::load_location(name).ok()?
    };

    Some(new_time(
        from_go_time(&t.in_loc(&to_tz)),
        mysql::TypeDatetime,
        fsp,
    ))
}

// go: builtinConvertTzSig.evalTime L1
// go: pkg/expression/builtin_time_vec.go builtinConvertTzSig.vecEvalTime L2 (row swallows arg errors and checks InvalidZero; vec propagates VecEval* errors and omits InvalidZero, D08.7 spec §12.2 A+B)
#[eval_fn(Time, lazy)]
pub fn convert_tz_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let dt = match args.time(ctx, 0) {
        Ok(Some(t)) => t,
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            return Ok(None);
        }
    };
    if !f.vector() && dt.invalid_zero() {
        handle_invalid_time_error(
            ctx,
            ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(dt.string())]),
        )?;
        return Ok(None);
    }
    let from_tz = match args.string(ctx, 1) {
        Ok(Some(s)) => s.into_owned(),
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            return Ok(None);
        }
    };
    let to_tz = match args.string(ctx, 2) {
        Ok(Some(s)) => s.into_owned(),
        Ok(None) => return Ok(None),
        Err(err) => {
            if f.vector() {
                return Err(err);
            }
            return Ok(None);
        }
    };
    Ok(convert_tz_inner(f.tp.get_decimal(), dt, &from_tz, &to_tz))
}

/// `builtinConvertTzSig` (go-tipb `ScalarFuncSig_ConvertTz` = 6068).
// go: builtinConvertTzSig.Clone L2 (clone_from_base; static TIMEZONE_REGEX)
// go: pkg/expression/builtin_time_vec.go builtinConvertTzSig.vectorized L1
pub static builtinConvertTzSig: SigDesc = SigDesc {
    name: "builtinConvertTzSig",
    pb_code: 6068,
    vectorized: true,
    drivers: CONVERT_TZ_EVAL,
    args_fallback: ArgsFallback::None,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constant::Constant;
    use crate::scalar_function::new_function_base;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::Datum;
    use tidb_types::field_type::new_field_type;

    fn str_const(s: &str) -> ExprRef {
        let mut d = Datum::default();
        d.set_string(s.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
        Expr::Constant(Constant::new(d, new_field_type(mysql::TypeVarchar))).into_ref()
    }

    #[test]
    fn convert_tz_and_time_zone2int_offsets() {
        assert_eq!(time_zone2int("+00:00"), 0);
        assert_eq!(time_zone2int("-00:00"), 0);
        assert_eq!(time_zone2int("+08:00"), 8 * 3600);
        assert_eq!(time_zone2int("+8:30"), 8 * 3600 + 30 * 60);
        assert_eq!(time_zone2int("-13:59"), -(13 * 3600 + 59 * 60));
        assert_eq!(time_zone2int("+14:00"), 14 * 3600);
        assert_eq!(time_zone2int("+14:0"), 14 * 3600);

        let bctx = es::new_expr_context(vec![]);
        let ectx = bctx.get_eval_ctx();
        let st = EvalState::new();

        // Valid offsets +14:00 / -13:59 and invalid out-of-range +14:01 -> silent NULL.
        let e_valid = new_function_base(
            &*bctx,
            ast::ConvertTz,
            new_field_type(mysql::TypeUnspecified),
            vec![
                str_const("2020-06-15 12:00:00"),
                str_const("+00:00"),
                str_const("+14:00"),
            ],
        )
        .unwrap();
        assert_eq!(
            e_valid
                .eval_time(&*ectx, &st, Row::default())
                .unwrap()
                .unwrap()
                .string(),
            b"2020-06-16 02:00:00"
        );

        let e_invalid = new_function_base(
            &*bctx,
            ast::ConvertTz,
            new_field_type(mysql::TypeUnspecified),
            vec![
                str_const("2020-06-15 12:00:00"),
                str_const("+00:00"),
                str_const("+14:01"),
            ],
        )
        .unwrap();
        assert!(
            e_invalid
                .eval_time(&*ectx, &st, Row::default())
                .unwrap()
                .is_none()
        );

        // SYSTEM (case-insensitive) resolves via load_location("Local") and matches host TZ
        // (tested in both UTC and TZ=America/Sao_Paulo).
        let e_sys = new_function_base(
            &*bctx,
            ast::ConvertTz,
            new_field_type(mysql::TypeUnspecified),
            vec![
                str_const("2020-06-15 12:00:00"),
                str_const("UTC"),
                str_const("system"),
            ],
        )
        .unwrap();
        let got = e_sys
            .eval_time(&*ectx, &st, Row::default())
            .unwrap()
            .unwrap();
        let local_loc = gotime::load_location("Local").unwrap();
        let expected_go = gotime::unix(1_592_222_400, 0).in_loc(&local_loc);
        let expected = new_time(from_go_time(&expected_go), mysql::TypeDatetime, 0);
        assert_eq!(got.string(), expected.string());
    }
}
