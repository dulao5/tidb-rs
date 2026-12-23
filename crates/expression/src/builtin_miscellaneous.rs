//! go-file: pkg/expression/builtin_miscellaneous.go
//! go-file: pkg/expression/builtin_miscellaneous_vec.go
//!
//! D08.9 miscellaneous built-in functions (`MISC2a` + `MISC2b`, complete port of
//! `builtin_miscellaneous.go` and `builtin_miscellaneous_vec.go`):
//! `ANY_VALUE`, `INET_ATON`, `INET_NTOA`, `INET6_ATON`, `INET6_NTOA`, `IS_IPV4`,
//! `IS_IPV4_COMPAT`, `IS_IPV4_MAPPED`, `IS_IPV6`, `SLEEP`, `GET_LOCK`, `RELEASE_LOCK`,
//! `IS_FREE_LOCK`, `IS_USED_LOCK`, `RELEASE_ALL_LOCKS`, `UUID`, `IS_UUID`, `UUID_TO_BIN`,
//! `BIN_TO_UUID`, `UUID_SHORT`, `NAME_CONST`, `VITESS_HASH`, `TIDB_SHARD`, `DEFAULT`,
//! `MASTER_POS_WAIT`, and `TIDB_ROW_CHECKSUM`.
//!
//! `builtinInetAtonSig` and `builtinInet6AtonSig` preserve Go v8.5.8's row-vs-vector difference on
//! invalid IP strings (`eval*` returns `ErrWrongValueForType` with `"inet_aton"` / `"inet_aton6"`,
//! while `vecEval*` returns `NULL`). `builtinInet6AtonSig.vecEvalString` fixes Go v8.5.8's stale
//! `resv6[0..10]` buffer reuse corruption on IPv4-mapped IPv6 rows under Constitution Art. 9.3
//! Ruling `R83` (`#1143`).

#![allow(non_upper_case_globals)]

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher as _, Hasher as _};
use std::io::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex};
use std::time::{Duration as StdDuration, Instant, SystemTime, UNIX_EPOCH};

use tidb_base::errors::ErrCode;
use tidb_base::gofmt::Arg;
use tidb_base::gostd;
use tidb_base::mysql::{DefaultCharset, DefaultCollationName, UnsignedFlag};
use tidb_base::{Error, errno};
use tidb_chunk::{Chunk, Column};
use tidb_expression_macros::eval_fn;
use tidb_parser::ast::funcs as ast;
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
    ETVectorFloat32, EvalType, UnspecifiedLength,
};
use tidb_sessionctx::expropt::{AdvisoryLockPropReader, SessionVarsPropReader};
use tidb_sessionctx::variable::expr_vars::ExprSessionVars;
use tidb_sessionctx::variable::variable::get_sys_var;
use tidb_types::field_type::set_bin_chs_cln_flag;
use tidb_types::json::BinaryJSON;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::time::{Duration, Time};
use tidb_types::vector::VectorFloat32;

use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, err_ctx, type_ctx};
use crate::errors::{
    ErrFunctionNotExists, ErrNotSupportedYet, errBadNull, errIncorrectArgs, errTruncatedWrongValue,
    errUserLockDeadlock, errUserLockWrongName, errWrongValueForType,
};
use crate::eval::{ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigView, rt};
use crate::expression::{EvalState, ExprRef};

const IPV4_LEN: usize = 4;
const IPV6_LEN: usize = 16;
const TIDB_SHARD_BUCKET_COUNT: u64 = 256;

// ---------------------------------------------------------------- ANY_VALUE

/// `anyValueFunctionClass`.
pub struct AnyValueFunctionClass(pub BaseFunctionClass);

/// Static instance of `anyValueFunctionClass`.
pub static ANY_VALUE_CLASS: AnyValueFunctionClass = AnyValueFunctionClass(BaseFunctionClass {
    func_name: ast::AnyValue,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for AnyValueFunctionClass {
    // go: anyValueFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_tp = args[0].get_type(eval_ctx.as_ref()).eval_type();
        let mut bf = new_base_builtin_func_with_tp(ctx, self.0.func_name, args, arg_tp, &[arg_tp])?;
        let mut ft = bf.args[0].get_type(eval_ctx.as_ref()).into_owned();
        ft.add_flag(bf.tp.get_flag());
        *Arc::make_mut(&mut bf.tp) = ft;
        let sig = match arg_tp {
            ETDecimal => &builtinDecimalAnyValueSig,
            ETDuration => &builtinDurationAnyValueSig,
            ETInt => {
                Arc::make_mut(&mut bf.tp).set_decimal(0);
                &builtinIntAnyValueSig
            }
            ETJson => &builtinJSONAnyValueSig,
            ETVectorFloat32 => &builtinVectorFloat32AnyValueSig,
            ETReal => &builtinRealAnyValueSig,
            ETString => {
                Arc::make_mut(&mut bf.tp).set_decimal(UnspecifiedLength);
                &builtinStringAnyValueSig
            }
            ETDatetime | ETTimestamp => {
                let tp = Arc::make_mut(&mut bf.tp);
                tp.set_charset(DefaultCharset);
                tp.set_collate(DefaultCollationName);
                tp.set_flag(0);
                &builtinTimeAnyValueSig
            }
            other => {
                return Err(Error::plain(format!(
                    "{} is not supported for ANY_VALUE()",
                    other.to_string()
                )));
            }
        };
        Ok(bf.with_sig(sig))
    }
}

/// `builtinDecimalAnyValueSig` (`ScalarFuncSig_DecimalAnyValue` = 4554).
// go: builtinDecimalAnyValueSig.evalDecimal L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinDecimalAnyValueSig.vecEvalDecimal L1
// go: builtinDecimalAnyValueSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinDecimalAnyValueSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Decimal)]
pub fn decimal_any_value(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &MyDecimal,
) -> Result<Option<MyDecimal>, Error> {
    Ok(Some(*val))
}

pub static builtinDecimalAnyValueSig: SigDesc = SigDesc {
    name: "builtinDecimalAnyValueSig",
    pb_code: 4554,
    vectorized: true,
    drivers: DECIMAL_ANY_VALUE,
    args_fallback: ArgsFallback::None,
};

/// `builtinDurationAnyValueSig` (`ScalarFuncSig_DurationAnyValue` = 4555).
// go: builtinDurationAnyValueSig.evalDuration L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinDurationAnyValueSig.vecEvalDuration L1
// go: builtinDurationAnyValueSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinDurationAnyValueSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Duration)]
pub fn duration_any_value(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: Duration,
) -> Result<Option<Duration>, Error> {
    Ok(Some(val))
}

pub static builtinDurationAnyValueSig: SigDesc = SigDesc {
    name: "builtinDurationAnyValueSig",
    pb_code: 4555,
    vectorized: true,
    drivers: DURATION_ANY_VALUE,
    args_fallback: ArgsFallback::None,
};

/// `builtinIntAnyValueSig` (`ScalarFuncSig_IntAnyValue` = 4556).
// go: builtinIntAnyValueSig.evalInt L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIntAnyValueSig.vecEvalInt L1
// go: builtinIntAnyValueSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIntAnyValueSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn int_any_value(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: i64,
) -> Result<Option<i64>, Error> {
    Ok(Some(val))
}

pub static builtinIntAnyValueSig: SigDesc = SigDesc {
    name: "builtinIntAnyValueSig",
    pb_code: 4556,
    vectorized: true,
    drivers: INT_ANY_VALUE,
    args_fallback: ArgsFallback::None,
};

/// `builtinJSONAnyValueSig` (`ScalarFuncSig_JSONAnyValue` = 4557).
// go: builtinJSONAnyValueSig.evalJSON L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinJSONAnyValueSig.vecEvalJSON L1
// go: builtinJSONAnyValueSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinJSONAnyValueSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Json)]
pub fn json_any_value(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &BinaryJSON<'_>,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    Ok(Some(val.copy()))
}

pub static builtinJSONAnyValueSig: SigDesc = SigDesc {
    name: "builtinJSONAnyValueSig",
    pb_code: 4557,
    vectorized: true,
    drivers: JSON_ANY_VALUE,
    args_fallback: ArgsFallback::None,
};

/// `builtinVectorFloat32AnyValueSig` (`ScalarFuncSig_VectorFloat32AnyValue` = 5144).
/// Go defines no `vecEvalVectorFloat32` / `vectorized()` for this signature (`novec`).
// go: builtinVectorFloat32AnyValueSig.evalVectorFloat32 L1
// go: builtinVectorFloat32AnyValueSig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(VectorFloat32, lazy, novec)]
pub fn vector_float32_any_value(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<VectorFloat32<'static>>, Error> {
    Ok(args.vector_float32(ctx, 0)?.map(|v| v.clone()))
}

pub static builtinVectorFloat32AnyValueSig: SigDesc = SigDesc {
    name: "builtinVectorFloat32AnyValueSig",
    pb_code: 5144,
    vectorized: false,
    drivers: VECTOR_FLOAT32_ANY_VALUE,
    args_fallback: ArgsFallback::None,
};

/// `builtinRealAnyValueSig` (`ScalarFuncSig_RealAnyValue` = 4558).
// go: builtinRealAnyValueSig.evalReal L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinRealAnyValueSig.vecEvalReal L1
// go: builtinRealAnyValueSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinRealAnyValueSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Real)]
pub fn real_any_value(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: f64,
) -> Result<Option<f64>, Error> {
    Ok(Some(val))
}

pub static builtinRealAnyValueSig: SigDesc = SigDesc {
    name: "builtinRealAnyValueSig",
    pb_code: 4558,
    vectorized: true,
    drivers: REAL_ANY_VALUE,
    args_fallback: ArgsFallback::None,
};

/// `builtinStringAnyValueSig` (`ScalarFuncSig_StringAnyValue` = 4559).
// go: builtinStringAnyValueSig.evalString L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinStringAnyValueSig.vecEvalString L1
// go: builtinStringAnyValueSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinStringAnyValueSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn string_any_value(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(val);
    Ok(Some(()))
}

pub static builtinStringAnyValueSig: SigDesc = SigDesc {
    name: "builtinStringAnyValueSig",
    pb_code: 4559,
    vectorized: true,
    drivers: STRING_ANY_VALUE,
    args_fallback: ArgsFallback::None,
};

/// `builtinTimeAnyValueSig` (`ScalarFuncSig_TimeAnyValue` = 4560).
// go: builtinTimeAnyValueSig.evalTime L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinTimeAnyValueSig.vecEvalTime L1
// go: builtinTimeAnyValueSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinTimeAnyValueSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Time)]
pub fn time_any_value(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: Time,
) -> Result<Option<Time>, Error> {
    Ok(Some(val))
}

pub static builtinTimeAnyValueSig: SigDesc = SigDesc {
    name: "builtinTimeAnyValueSig",
    pb_code: 4560,
    vectorized: true,
    drivers: TIME_ANY_VALUE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- INET_ATON

/// `inetAtonFunctionClass`.
pub struct InetAtonFunctionClass(pub BaseFunctionClass);

/// Static instance of `inetAtonFunctionClass`.
pub static INET_ATON_CLASS: InetAtonFunctionClass = InetAtonFunctionClass(BaseFunctionClass {
    func_name: ast::InetAton,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for InetAtonFunctionClass {
    // go: inetAtonFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_flen(21);
            tp.add_flag(UnsignedFlag);
        }
        Ok(bf.with_sig(&builtinInetAtonSig))
    }
}

/// `builtinInetAtonSig` (`ScalarFuncSig_InetAton` = 4561).
/// Row mode returns `ErrWrongValueForType("string", val, "inet_aton")` on invalid strings;
/// vector mode returns `NULL`, matching Go v8.5.8 (`builtin_miscellaneous.go:556` vs `_vec.go:544`).
// go: builtinInetAtonSig.evalInt L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinInetAtonSig.vecEvalInt L2 (row errors on invalid IP; vec returns NULL)
// go: builtinInetAtonSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinInetAtonSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn inet_aton(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    val: &[u8],
) -> Result<Option<i64>, Error> {
    let invalid = || {
        if f.vector() {
            Ok(None)
        } else {
            Err(errWrongValueForType.gen_with_stack_by_args(vec![
                Arg::from("string"),
                Arg::Bytes(val.to_vec()),
                Arg::from("inet_aton"),
            ]))
        }
    };
    // ip address should not end with '.'.
    if val.is_empty() || val[val.len() - 1] == b'.' {
        return invalid();
    }
    let mut byte_result: u64 = 0;
    let mut result: u64 = 0;
    let mut dot_count: usize = 0;
    for &c in val {
        if c.is_ascii_digit() {
            let digit = u64::from(c - b'0');
            byte_result = byte_result * 10 + digit;
            if byte_result > 255 {
                return invalid();
            }
        } else if c == b'.' {
            dot_count += 1;
            if dot_count > 3 {
                return invalid();
            }
            result = (result << 8) + byte_result;
            byte_result = 0;
        } else {
            return invalid();
        }
    }
    // 127      -> 0.0.0.127
    // 127.255  -> 127.0.0.255
    // 127.256  -> NULL / err
    // 127.2.1  -> 127.2.0.1
    match dot_count {
        1 => result <<= 16,
        2 => result <<= 8,
        _ => {}
    }
    Ok(Some(((result << 8) + byte_result) as i64))
}

pub static builtinInetAtonSig: SigDesc = SigDesc {
    name: "builtinInetAtonSig",
    pb_code: 4561,
    vectorized: true,
    drivers: INET_ATON,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- INET_NTOA

/// `inetNtoaFunctionClass`.
pub struct InetNtoaFunctionClass(pub BaseFunctionClass);

/// Static instance of `inetNtoaFunctionClass`.
pub static INET_NTOA_CLASS: InetNtoaFunctionClass = InetNtoaFunctionClass(BaseFunctionClass {
    func_name: ast::InetNtoa,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for InetNtoaFunctionClass {
    // go: inetNtoaFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETInt])?;
        let (charset, collate) = ctx.get_charset_info();
        {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_charset(&charset);
            tp.set_collate(&collate);
            tp.set_flen(93);
            tp.set_decimal(0);
        }
        Ok(bf.with_sig(&builtinInetNtoaSig))
    }
}

/// `builtinInetNtoaSig` (`ScalarFuncSig_InetNtoa` = 4562).
// go: builtinInetNtoaSig.evalString L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinInetNtoaSig.vecEvalString L1
// go: builtinInetNtoaSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinInetNtoaSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn inet_ntoa(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if val < 0 || (val as u64) > u64::from(u32::MAX) {
        return Ok(None);
    }
    let ip = Ipv4Addr::from(val as u32);
    let _ = write!(out, "{ip}");
    Ok(Some(()))
}

pub static builtinInetNtoaSig: SigDesc = SigDesc {
    name: "builtinInetNtoaSig",
    pb_code: 4562,
    vectorized: true,
    drivers: INET_NTOA,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- INET6_ATON

/// `inet6AtonFunctionClass`.
pub struct Inet6AtonFunctionClass(pub BaseFunctionClass);

/// Static instance of `inet6AtonFunctionClass`.
pub static INET6_ATON_CLASS: Inet6AtonFunctionClass = Inet6AtonFunctionClass(BaseFunctionClass {
    func_name: ast::Inet6Aton,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for Inet6AtonFunctionClass {
    // go: inet6AtonFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETString])?;
        {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_flen(16);
            set_bin_chs_cln_flag(tp);
            tp.set_decimal(0);
        }
        Ok(bf.with_sig(&builtinInet6AtonSig))
    }
}

/// `builtinInet6AtonSig` (`ScalarFuncSig_Inet6Aton` = 4563).
/// Row mode returns `ErrWrongValueForType("string", val, "inet_aton6")` on invalid strings
/// (note Go's literal `"inet_aton6"` name); vector mode returns `NULL`.
/// Ruling `R83` (`#1143`): always writes clean zero-prefixed 16 bytes for IPv4-mapped IPv6
/// addresses, avoiding Go v8.5.8 `vecEvalString`'s stale `resv6[0..10]` buffer reuse corruption.
// go: builtinInet6AtonSig.evalString L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinInet6AtonSig.vecEvalString L2 (row errors on invalid IP; vec returns NULL; R83 fixes Go resv6[0..10] reuse bug)
// go: builtinInet6AtonSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinInet6AtonSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn inet6_aton(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let invalid = || {
        if f.vector() {
            Ok(None)
        } else {
            Err(errWrongValueForType.gen_with_stack_by_args(vec![
                Arg::from("string"),
                Arg::Bytes(val.to_vec()),
                Arg::from("inet_aton6"),
            ]))
        }
    };
    if val.is_empty() {
        return invalid();
    }
    let Ok(s) = std::str::from_utf8(val) else {
        return invalid();
    };
    let Ok(ip) = s.parse::<IpAddr>() else {
        return invalid();
    };
    match ip {
        IpAddr::V4(v4) => out.extend_from_slice(&v4.octets()),
        IpAddr::V6(v6) => out.extend_from_slice(&v6.octets()),
    }
    Ok(Some(()))
}

pub static builtinInet6AtonSig: SigDesc = SigDesc {
    name: "builtinInet6AtonSig",
    pb_code: 4563,
    vectorized: true,
    drivers: INET6_ATON,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- INET6_NTOA

/// `inet6NtoaFunctionClass`.
pub struct Inet6NtoaFunctionClass(pub BaseFunctionClass);

/// Static instance of `inet6NtoaFunctionClass`.
pub static INET6_NTOA_CLASS: Inet6NtoaFunctionClass = Inet6NtoaFunctionClass(BaseFunctionClass {
    func_name: ast::Inet6Ntoa,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for Inet6NtoaFunctionClass {
    // go: inet6NtoaFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETString])?;
        let (charset, collate) = ctx.get_charset_info();
        {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_charset(&charset);
            tp.set_collate(&collate);
            tp.set_flen(117);
            tp.set_decimal(0);
        }
        Ok(bf.with_sig(&builtinInet6NtoaSig))
    }
}

/// `builtinInet6NtoaSig` (`ScalarFuncSig_Inet6Ntoa` = 4564).
// go: builtinInet6NtoaSig.evalString L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinInet6NtoaSig.vecEvalString L1
// go: builtinInet6NtoaSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinInet6NtoaSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn inet6_ntoa(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    match val.len() {
        IPV4_LEN => {
            let ip = Ipv4Addr::new(val[0], val[1], val[2], val[3]);
            let _ = write!(out, "{ip}");
            Ok(Some(()))
        }
        IPV6_LEN => {
            let octets: [u8; IPV6_LEN] = val.try_into().unwrap();
            let ip = Ipv6Addr::from(octets);
            let _ = write!(out, "{ip}");
            Ok(Some(()))
        }
        _ => Ok(None),
    }
}

pub static builtinInet6NtoaSig: SigDesc = SigDesc {
    name: "builtinInet6NtoaSig",
    pb_code: 4564,
    vectorized: true,
    drivers: INET6_NTOA,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- IS_IPV4

/// `isIPv4FunctionClass`.
pub struct IsIPv4FunctionClass(pub BaseFunctionClass);

/// Static instance of `isIPv4FunctionClass`.
pub static IS_IPV4_CLASS: IsIPv4FunctionClass = IsIPv4FunctionClass(BaseFunctionClass {
    func_name: ast::IsIPv4,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for IsIPv4FunctionClass {
    // go: isIPv4FunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinIsIPv4Sig))
    }
}

/// `builtinIsIPv4Sig` (`ScalarFuncSig_IsIPv4` = 4565).
/// Note: returns `0` (not NULL) when the input is NULL.
// go: builtinIsIPv4Sig.evalInt L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsIPv4Sig.vecEvalInt L1
// go: builtinIsIPv4Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsIPv4Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(String))]
pub fn is_ipv4_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(val) = args.string(ctx, 0)? else {
        return Ok(Some(0));
    };
    Ok(Some(i64::from(is_ipv4(&val))))
}

pub static builtinIsIPv4Sig: SigDesc = SigDesc {
    name: "builtinIsIPv4Sig",
    pb_code: 4565,
    vectorized: true,
    drivers: IS_IPV4_EVAL,
    args_fallback: ArgsFallback::None,
};

/// Checks an IPv4 address satisfying `A.B.C.D` (`0 <= A, B, C, D <= 255`), matching Go `isIPv4`
/// (accepts leading zeros like `"01.02.03.04"`, rejects mapped IPv6 like `"::ffff:1.2.3.4"`).
// go: isIPv4 L1 [M-INT]
fn is_ipv4(ip: &[u8]) -> bool {
    let (mut dots, mut acc, mut pd) = (0usize, 0isize, true);
    for &c in ip {
        if c.is_ascii_digit() {
            acc = acc.wrapping_mul(10).wrapping_add(isize::from(c - b'0'));
            pd = false;
        } else if c == b'.' {
            dots += 1;
            if dots > 3 || acc > 255 || pd {
                return false;
            }
            acc = 0;
            pd = true;
        } else {
            return false;
        }
    }
    !(dots != 3 || acc > 255 || pd)
}

// ---------------------------------------------------------------- IS_IPV4_COMPAT

/// `isIPv4CompatFunctionClass`.
pub struct IsIPv4CompatFunctionClass(pub BaseFunctionClass);

/// Static instance of `isIPv4CompatFunctionClass`.
pub static IS_IPV4_COMPAT_CLASS: IsIPv4CompatFunctionClass =
    IsIPv4CompatFunctionClass(BaseFunctionClass {
        func_name: ast::IsIPv4Compat,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for IsIPv4CompatFunctionClass {
    // go: isIPv4CompatFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinIsIPv4CompatSig))
    }
}

/// `builtinIsIPv4CompatSig` (`ScalarFuncSig_IsIPv4Compat` = 4566).
/// Note: returns `0` (not NULL) when the input is NULL.
// go: builtinIsIPv4CompatSig.evalInt L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsIPv4CompatSig.vecEvalInt L1
// go: builtinIsIPv4CompatSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsIPv4CompatSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(String))]
pub fn is_ipv4_compat(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    const PREFIX_COMPAT: [u8; 12] = [0; 12];
    let Some(val) = args.string(ctx, 0)? else {
        return Ok(Some(0));
    };
    if val.len() != IPV6_LEN || !val.starts_with(&PREFIX_COMPAT) {
        return Ok(Some(0));
    }
    Ok(Some(1))
}

pub static builtinIsIPv4CompatSig: SigDesc = SigDesc {
    name: "builtinIsIPv4CompatSig",
    pb_code: 4566,
    vectorized: true,
    drivers: IS_IPV4_COMPAT,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- IS_IPV4_MAPPED

/// `isIPv4MappedFunctionClass`.
pub struct IsIPv4MappedFunctionClass(pub BaseFunctionClass);

/// Static instance of `isIPv4MappedFunctionClass`.
pub static IS_IPV4_MAPPED_CLASS: IsIPv4MappedFunctionClass =
    IsIPv4MappedFunctionClass(BaseFunctionClass {
        func_name: ast::IsIPv4Mapped,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for IsIPv4MappedFunctionClass {
    // go: isIPv4MappedFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinIsIPv4MappedSig))
    }
}

/// `builtinIsIPv4MappedSig` (`ScalarFuncSig_IsIPv4Mapped` = 4567).
/// Note: returns `0` (not NULL) when the input is NULL.
// go: builtinIsIPv4MappedSig.evalInt L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsIPv4MappedSig.vecEvalInt L1
// go: builtinIsIPv4MappedSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsIPv4MappedSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(String))]
pub fn is_ipv4_mapped(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    const PREFIX_MAPPED: [u8; 12] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff];
    let Some(val) = args.string(ctx, 0)? else {
        return Ok(Some(0));
    };
    if val.len() != IPV6_LEN || !val.starts_with(&PREFIX_MAPPED) {
        return Ok(Some(0));
    }
    Ok(Some(1))
}

pub static builtinIsIPv4MappedSig: SigDesc = SigDesc {
    name: "builtinIsIPv4MappedSig",
    pb_code: 4567,
    vectorized: true,
    drivers: IS_IPV4_MAPPED,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- IS_IPV6

/// `isIPv6FunctionClass`.
pub struct IsIPv6FunctionClass(pub BaseFunctionClass);

/// Static instance of `isIPv6FunctionClass`.
pub static IS_IPV6_CLASS: IsIPv6FunctionClass = IsIPv6FunctionClass(BaseFunctionClass {
    func_name: ast::IsIPv6,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for IsIPv6FunctionClass {
    // go: isIPv6FunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinIsIPv6Sig))
    }
}

/// `builtinIsIPv6Sig` (`ScalarFuncSig_IsIPv6` = 4568).
/// Note: returns `0` (not NULL) when the input is NULL.
// go: builtinIsIPv6Sig.evalInt L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsIPv6Sig.vecEvalInt L1
// go: builtinIsIPv6Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsIPv6Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(String))]
pub fn is_ipv6(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(val) = args.string(ctx, 0)? else {
        return Ok(Some(0));
    };
    let ok = std::str::from_utf8(&val)
        .ok()
        .and_then(|s| s.parse::<IpAddr>().ok())
        .is_some()
        && !is_ipv4(&val);
    Ok(Some(i64::from(ok)))
}

pub static builtinIsIPv6Sig: SigDesc = SigDesc {
    name: "builtinIsIPv6Sig",
    pb_code: 4568,
    vectorized: true,
    drivers: IS_IPV6,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- SLEEP

/// `sleepFunctionClass`.
pub struct SleepFunctionClass(pub BaseFunctionClass);

/// Static instance of `sleepFunctionClass`.
pub static SLEEP_CLASS: SleepFunctionClass = SleepFunctionClass(BaseFunctionClass {
    func_name: ast::Sleep,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for SleepFunctionClass {
    // go: sleepFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETReal])?;
        Arc::make_mut(&mut bf.tp).set_flen(21);
        Ok(bf.with_sig(&builtinSleepSig))
    }
}

#[allow(
    clippy::disallowed_methods,
    reason = "KNOWN HAZARD: SLEEP() goes through run_sleep_blocking, wrapped in block_in_place only under the steal topology; under --runtime-topology no-steal (current-thread workers) it blocks the worker and stalls other connections (tidb-rs#1270)"
)]
/// `doSleep` (Go `pkg/expression/builtin_miscellaneous_vec.go`).
///
/// Sleeps for `secs` seconds while polling `vars.handle_sleep_kill()` every 10ms.
/// Returns `true` if interrupted by a kill signal, `false` if the sleep completed normally.
// go: pkg/expression/builtin_miscellaneous_vec.go doSleep L1
fn do_sleep(secs: f64, vars: &dyn ExprSessionVars) -> bool {
    if secs <= 0.0 || secs.is_nan() {
        return false;
    }
    let total = StdDuration::from_secs_f64(secs.min(1e15));
    vars.run_sleep_blocking(&mut || {
        let start = Instant::now();
        let tick = StdDuration::from_millis(10);
        loop {
            let elapsed = start.elapsed();
            if elapsed >= total {
                return false;
            }
            let rem = total - elapsed;
            if rem <= tick {
                std::thread::sleep(rem);
                return false;
            }
            std::thread::sleep(tick);
            if vars.handle_sleep_kill() {
                return true;
            }
        }
    })
}

/// Validates one `SLEEP(secs)` argument according to Go `builtinSleepSig.{evalInt,vecEvalInt}`.
///
/// Returns:
/// - `Ok(None)` when `val` is `NULL` or `< 0.0` and `err_ctx` handled it as a warning (output `0`),
/// - `Ok(Some(secs))` when `val` is `>= 0.0` (`<= f64::MAX / 1e9`) or `NaN` (matching Go's
///   `isNull || val < 0`, which passes `NaN` to `doSleep` -> returns `0` with no warning),
/// - `Err(...)` when strict mode rejects `NULL`/`< 0.0` or `val > f64::MAX / 1e9`.
// glue: shared SLEEP argument validator for sync builtin and async executor path (#1270)
pub fn validate_sleep_arg(ctx: &dyn EvalContext, val: Option<f64>) -> Result<Option<f64>, Error> {
    let ec = err_ctx(ctx);
    // Match Go's `isNull || val < 0`: `NaN < 0` is false, so `NaN` passes through to
    // `do_sleep`/`async_do_sleep` (which returns `0` immediately without warning).
    let Some(secs) = val.filter(|&v| v >= 0.0 || v.is_nan()) else {
        ec.handle_error_with_alias(
            errBadNull.clone(),
            errIncorrectArgs.gen_with_stack_by_args(vec![Arg::from("sleep")]),
            errIncorrectArgs.fast_gen_by_args(vec![Arg::from("sleep")]),
        )?;
        return Ok(None);
    };
    if secs > f64::MAX / 1e9 {
        return Err(errIncorrectArgs.gen_with_stack_by_args(vec![Arg::from("sleep")]));
    }
    Ok(Some(secs))
}

/// `builtinSleepSig` (`ScalarFuncSig_Sleep` = 4551 via `distsql_builtin`, `pb_code = 0` from `getFunction`).
// go: builtinSleepSig.evalInt L1
// go: builtinSleepSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinSleepSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinSleepSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(Real))]
pub fn sleep_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let val = args.real(ctx, 0)?;
    let Some(secs) = validate_sleep_arg(ctx, val)? else {
        return Ok(Some(0));
    };
    if do_sleep(secs, vars.as_ref()) {
        return Ok(Some(1));
    }
    Ok(Some(0))
}

/// Vectorized `SLEEP`: preserves Go's kill short-circuit (`i64s[j] = 1` for all `j >= i`
/// immediately upon kill, skipping remaining rows' sleeps and validation).
// go: pkg/expression/builtin_miscellaneous_vec.go builtinSleepSig.vecEvalInt L1
fn sleep_vec_eval_int(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    eval_arg(0, &mut buf)?;
    result.resize_int64(n, false);
    let i64s = result.int64s_mut();
    for i in 0..n {
        let arg_val = (!buf.is_null(i)).then(|| buf.get_float64(i));
        let Some(secs) = validate_sleep_arg(ctx, arg_val)? else {
            continue;
        };
        if do_sleep(secs, vars.as_ref()) {
            for slot in &mut i64s[i..n] {
                *slot = 1i64.into();
            }
            return Ok(());
        }
    }
    Ok(())
}

pub static builtinSleepSig: SigDesc = SigDesc {
    name: "builtinSleepSig",
    pb_code: 0,
    vectorized: true,
    drivers: SLEEP_EVAL,
    args_fallback: ArgsFallback::OwnArgs(sleep_vec_eval_int),
};

// ---------------------------------------------------------------- Advisory Locks

/// Pre-lowercase lock-name validation (`NULL`, empty, or `> 64` runes -> `errUserLockWrongName`).
// glue: shared pre-lowercase lock-name validation helper across advisory lock builtins
fn validate_lock_name_pre(val: Option<&[u8]>) -> Result<&[u8], Error> {
    let Some(raw) = val else {
        return Err(errUserLockWrongName.gen_with_stack_by_args(vec![Arg::from("NULL")]));
    };
    if raw.is_empty() || gostd::rune_count(raw) > 64 {
        return Err(errUserLockWrongName.gen_with_stack_by_args(vec![Arg::Bytes(raw.to_vec())]));
    }
    Ok(raw)
}

/// Case-folds a validated lock name and checks post-lowercase `> 64` runes (`errIncorrectArgs`).
// glue: shared post-lowercase lock-name helper across advisory lock builtins
fn lower_and_check_lock_name(raw: &[u8], func_name: &'static str) -> Result<String, Error> {
    let lowered = match std::str::from_utf8(raw) {
        Ok(s) => gostd::to_lower(s),
        Err(_) => gostd::runes(raw).map(gostd::to_lower_rune).collect(),
    };
    if gostd::rune_count(lowered.as_bytes()) > 64 {
        return Err(errIncorrectArgs.gen_with_stack_by_args(vec![Arg::from(func_name)]));
    }
    Ok(lowered)
}

/// Shared lock-name validation and case-folding for 1-arg advisory lock builtins
/// (`RELEASE_LOCK`, `IS_FREE_LOCK`, and `IS_USED_LOCK`).
// glue: shared lock-name validation helper across advisory lock builtins
fn validate_and_lower_lock_name(
    val: Option<&[u8]>,
    func_name: &'static str,
) -> Result<String, Error> {
    let raw = validate_lock_name_pre(val)?;
    lower_and_check_lock_name(raw, func_name)
}

/// `lockFunctionClass`.
pub struct LockFunctionClass(pub BaseFunctionClass);

/// Static instance of `lockFunctionClass`.
pub static LOCK_CLASS: LockFunctionClass = LockFunctionClass(BaseFunctionClass {
    func_name: ast::GetLock,
    min_args: 2,
    max_args: 2,
});

impl FunctionClass for LockFunctionClass {
    // go: lockFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString, ETInt])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinLockSig))
    }
}

/// `builtinLockSig` (`GET_LOCK`, `novec`).
// go: builtinLockSig.evalInt L1
// go: builtinLockSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLockSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
#[eval_fn(Int, lazy, novec, args(String, Int))]
pub fn get_lock_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let lock_ctx = AdvisoryLockPropReader.advisory_lock_ctx(ctx)?;
    let pre_name = {
        let raw_name = args.string(ctx, 0)?;
        validate_lock_name_pre(raw_name.as_deref())?.to_vec()
    };
    let max_timeout = get_sys_var("innodb_lock_wait_timeout")
        .map(|sv| sv.max_value as i64)
        .unwrap_or(3600);
    let mut timeout = args.int(ctx, 1)?.unwrap_or(0);
    if timeout < 0 || timeout > max_timeout {
        let warn = errTruncatedWrongValue
            .fast_gen_by_args(vec![Arg::from("get_lock"), Arg::from(timeout.to_string())]);
        type_ctx(ctx).append_warning(warn);
        timeout = max_timeout;
    }
    let lock_name = lower_and_check_lock_name(&pre_name, "get_lock")?;
    match lock_ctx.get_advisory_lock(&lock_name, timeout) {
        Ok(()) => Ok(Some(1)),
        Err(err) if err.code() == errno::ErrLockWaitTimeout as ErrCode => Ok(Some(0)),
        Err(err) if err.code() == errno::ErrLockDeadlock as ErrCode => {
            Err(errUserLockDeadlock.clone())
        }
        Err(err) => Err(err),
    }
}

pub static builtinLockSig: SigDesc = SigDesc {
    name: "builtinLockSig",
    pb_code: 0,
    vectorized: false,
    drivers: GET_LOCK_EVAL,
    args_fallback: ArgsFallback::None,
};

/// `releaseLockFunctionClass`.
pub struct ReleaseLockFunctionClass(pub BaseFunctionClass);

/// Static instance of `releaseLockFunctionClass`.
pub static RELEASE_LOCK_CLASS: ReleaseLockFunctionClass =
    ReleaseLockFunctionClass(BaseFunctionClass {
        func_name: ast::ReleaseLock,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for ReleaseLockFunctionClass {
    // go: releaseLockFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinReleaseLockSig))
    }
}

/// `builtinReleaseLockSig` (`RELEASE_LOCK`, `novec`).
// go: builtinReleaseLockSig.evalInt L1
// go: builtinReleaseLockSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinReleaseLockSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
#[eval_fn(Int, lazy, novec, args(String))]
pub fn release_lock_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let lock_ctx = AdvisoryLockPropReader.advisory_lock_ctx(ctx)?;
    let raw_name = args.string(ctx, 0)?;
    let lock_name = validate_and_lower_lock_name(raw_name.as_deref(), "release_lock")?;
    let released = i64::from(lock_ctx.release_advisory_lock(&lock_name));
    Ok(Some(released))
}

pub static builtinReleaseLockSig: SigDesc = SigDesc {
    name: "builtinReleaseLockSig",
    pb_code: 0,
    vectorized: false,
    drivers: RELEASE_LOCK_EVAL,
    args_fallback: ArgsFallback::None,
};

/// `isFreeLockFunctionClass`.
pub struct IsFreeLockFunctionClass(pub BaseFunctionClass);

/// Static instance of `isFreeLockFunctionClass`.
pub static IS_FREE_LOCK_CLASS: IsFreeLockFunctionClass =
    IsFreeLockFunctionClass(BaseFunctionClass {
        func_name: ast::IsFreeLock,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for IsFreeLockFunctionClass {
    // go: isFreeLockFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinFreeLockSig))
    }
}

/// `builtinFreeLockSig` (`IS_FREE_LOCK`, `novec`).
// go: builtinFreeLockSig.evalInt L1
// go: builtinFreeLockSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFreeLockSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
#[eval_fn(Int, lazy, novec, args(String))]
pub fn is_free_lock_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let lock_ctx = AdvisoryLockPropReader.advisory_lock_ctx(ctx)?;
    let raw_name = args.string(ctx, 0)?;
    let lock_name = validate_and_lower_lock_name(raw_name.as_deref(), "is_free_lock")?;
    let lock = lock_ctx.is_used_advisory_lock(&lock_name)?;
    Ok(Some(if lock > 0 { 0 } else { 1 }))
}

pub static builtinFreeLockSig: SigDesc = SigDesc {
    name: "builtinFreeLockSig",
    pb_code: 0,
    vectorized: false,
    drivers: IS_FREE_LOCK_EVAL,
    args_fallback: ArgsFallback::None,
};

/// `isUsedLockFunctionClass`.
pub struct IsUsedLockFunctionClass(pub BaseFunctionClass);

/// Static instance of `isUsedLockFunctionClass`.
pub static IS_USED_LOCK_CLASS: IsUsedLockFunctionClass =
    IsUsedLockFunctionClass(BaseFunctionClass {
        func_name: ast::IsUsedLock,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for IsUsedLockFunctionClass {
    // go: isUsedLockFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinUsedLockSig))
    }
}

/// `builtinUsedLockSig` (`IS_USED_LOCK`, `novec`).
// go: builtinUsedLockSig.evalInt L1
// go: builtinUsedLockSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinUsedLockSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
#[eval_fn(Int, lazy, novec, args(String))]
pub fn is_used_lock_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let lock_ctx = AdvisoryLockPropReader.advisory_lock_ctx(ctx)?;
    let raw_name = args.string(ctx, 0)?;
    let lock_name = validate_and_lower_lock_name(raw_name.as_deref(), "is_used_lock")?;
    let lock = lock_ctx.is_used_advisory_lock(&lock_name)?;
    if lock == 0 {
        Ok(None)
    } else {
        Ok(Some(lock as i64))
    }
}

pub static builtinUsedLockSig: SigDesc = SigDesc {
    name: "builtinUsedLockSig",
    pb_code: 0,
    vectorized: false,
    drivers: IS_USED_LOCK_EVAL,
    args_fallback: ArgsFallback::None,
};

/// `releaseAllLocksFunctionClass`.
pub struct ReleaseAllLocksFunctionClass(pub BaseFunctionClass);

/// Static instance of `releaseAllLocksFunctionClass`.
pub static RELEASE_ALL_LOCKS_CLASS: ReleaseAllLocksFunctionClass =
    ReleaseAllLocksFunctionClass(BaseFunctionClass {
        func_name: ast::ReleaseAllLocks,
        min_args: 0,
        max_args: 0,
    });

impl FunctionClass for ReleaseAllLocksFunctionClass {
    // go: releaseAllLocksFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinReleaseAllLocksSig))
    }
}

/// `builtinReleaseAllLocksSig` (`RELEASE_ALL_LOCKS`, `novec`).
// go: builtinReleaseAllLocksSig.evalInt L1
// go: builtinReleaseAllLocksSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinReleaseAllLocksSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
#[eval_fn(Int, lazy, novec)]
pub fn release_all_locks_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let lock_ctx = AdvisoryLockPropReader.advisory_lock_ctx(ctx)?;
    Ok(Some(lock_ctx.release_all_advisory_locks()))
}

pub static builtinReleaseAllLocksSig: SigDesc = SigDesc {
    name: "builtinReleaseAllLocksSig",
    pb_code: 0,
    vectorized: false,
    drivers: RELEASE_ALL_LOCKS_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- UUID helpers (google/uuid v1.6.0)

const G1582_NS100: u64 = 122_192_928_000_000_000;

struct UuidV1State {
    last_time: u64,
    clock_seq: u16,
    node_id: [u8; 6],
    initialized: bool,
}

static UUID_V1_STATE: Mutex<UuidV1State> = Mutex::new(UuidV1State {
    last_time: 0,
    clock_seq: 0,
    node_id: [0; 6],
    initialized: false,
});

/// Generates an RFC 4122 Version 1 UUID matching `github.com/google/uuid.NewUUID`.
// go-dep: github.com/google/uuid@v1.6.0.NewUUID L2 (RFC 4122 v1 timestamp + clockSeq + random multicast node ID)
fn new_uuid_v1() -> [u8; 16] {
    let mut state = UUID_V1_STATE.lock().unwrap_or_else(|e| e.into_inner());
    if !state.initialized {
        let mut h = RandomState::new().build_hasher();
        h.write_u64(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0),
        );
        let seed = h.finish();
        let bytes = seed.to_le_bytes();
        state.clock_seq = (u16::from_le_bytes([bytes[0], bytes[1]]) & 0x3fff) | 0x8000;
        state.node_id = [
            bytes[2] | 0x01, // RFC 4122 §4.5 multicast bit set on random node ID
            bytes[3],
            bytes[4],
            bytes[5],
            bytes[6],
            bytes[7],
        ];
        state.initialized = true;
    }
    let unix_100ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| (d.as_nanos() / 100) as u64)
        .unwrap_or(0);
    let now = unix_100ns.wrapping_add(G1582_NS100);
    if now <= state.last_time {
        state.clock_seq = ((state.clock_seq.wrapping_add(1)) & 0x3fff) | 0x8000;
    }
    state.last_time = now;

    let time_low = (now & 0xffff_ffff) as u32;
    let time_mid = ((now >> 32) & 0xffff) as u16;
    let time_hi = (((now >> 48) & 0x0fff) as u16) | 0x1000; // Version 1

    let mut u = [0u8; 16];
    u[0..4].copy_from_slice(&time_low.to_be_bytes());
    u[4..6].copy_from_slice(&time_mid.to_be_bytes());
    u[6..8].copy_from_slice(&time_hi.to_be_bytes());
    u[8..10].copy_from_slice(&state.clock_seq.to_be_bytes());
    u[10..16].copy_from_slice(&state.node_id);
    u
}

// glue: hex nibble helper for google/uuid Parse
#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

// glue: hex byte helper for google/uuid Parse
#[inline]
fn hex_byte(hi: u8, lo: u8) -> Option<u8> {
    Some((hex_nibble(hi)? << 4) | hex_nibble(lo)?)
}

/// Parses a UUID string matching `github.com/google/uuid@v1.6.0.Parse` exactly:
/// supports 36-byte canonical, 45-byte `urn:uuid:...` (ASCII case-insensitive),
/// 38-byte `{...}` (middle 36 bytes examined, matching `google/uuid#60`), and
/// 32-byte unhyphenated hex.
// go-dep: github.com/google/uuid@v1.6.0.Parse L1
fn parse_go_uuid(s: &[u8]) -> Result<[u8; 16], ()> {
    let mut uuid = [0u8; 16];
    let slice = match s.len() {
        36 => s,
        45 => {
            if !s[..9].eq_ignore_ascii_case(b"urn:uuid:") {
                return Err(());
            }
            &s[9..]
        }
        38 => &s[1..],
        32 => {
            for (i, dst) in uuid.iter_mut().enumerate() {
                *dst = hex_byte(s[i * 2], s[i * 2 + 1]).ok_or(())?;
            }
            return Ok(uuid);
        }
        _ => return Err(()),
    };
    if slice[8] != b'-' || slice[13] != b'-' || slice[18] != b'-' || slice[23] != b'-' {
        return Err(());
    }
    const OFFSETS: [usize; 16] = [0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34];
    for (i, &x) in OFFSETS.iter().enumerate() {
        uuid[i] = hex_byte(slice[x], slice[x + 1]).ok_or(())?;
    }
    Ok(uuid)
}

/// Formats a 16-byte UUID as lowercase canonical `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`.
// go-dep: github.com/google/uuid@v1.6.0.UUID.String L1
fn format_uuid(u: &[u8; 16]) -> [u8; 36] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = [0u8; 36];
    const POS: [usize; 16] = [0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34];
    for (i, &p) in POS.iter().enumerate() {
        out[p] = HEX[(u[i] >> 4) as usize];
        out[p + 1] = HEX[(u[i] & 0x0f) as usize];
    }
    out[8] = b'-';
    out[13] = b'-';
    out[18] = b'-';
    out[23] = b'-';
    out
}

/// `swapBinaryUUID` rearranges time-low/time-mid/time-hi bytes of a 16-byte UUID.
// go: swapBinaryUUID L1
fn swap_binary_uuid(bin: &[u8; 16]) -> [u8; 16] {
    let mut buf = [0u8; 16];
    buf[0..2].copy_from_slice(&bin[6..8]);
    buf[2..4].copy_from_slice(&bin[4..6]);
    buf[4..8].copy_from_slice(&bin[0..4]);
    buf[8..16].copy_from_slice(&bin[8..16]);
    buf
}

/// `swapStringUUID` reverses `swapBinaryUUID` on a 36-byte canonical UUID string.
// go: swapStringUUID L1
fn swap_string_uuid(s: &[u8; 36]) -> [u8; 36] {
    let mut buf = [0u8; 36];
    buf[0..4].copy_from_slice(&s[9..13]);
    buf[4..8].copy_from_slice(&s[14..18]);
    buf[8] = s[8];
    buf[9..13].copy_from_slice(&s[4..8]);
    buf[13] = s[13];
    buf[14..18].copy_from_slice(&s[0..4]);
    buf[18..36].copy_from_slice(&s[18..36]);
    buf
}

// ---------------------------------------------------------------- UUID

/// `uuidFunctionClass`.
pub struct UuidFunctionClass(pub BaseFunctionClass);

/// Static instance of `uuidFunctionClass`.
pub static UUID_CLASS: UuidFunctionClass = UuidFunctionClass(BaseFunctionClass {
    func_name: ast::UUID,
    min_args: 0,
    max_args: 0,
});

impl FunctionClass for UuidFunctionClass {
    // go: uuidFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[])?;
        let (charset, collate) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&charset);
        tp.set_collate(&collate);
        tp.set_flen(36);
        Ok(bf.with_sig(&builtinUUIDSig))
    }
}

/// `builtinUUIDSig` (`ScalarFuncSig_UUID` = 4569).
// go: builtinUUIDSig.evalString L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinUUIDSig.vecEvalString L1
// go: builtinUUIDSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinUUIDSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy)]
pub fn uuid_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let u = new_uuid_v1();
    out.extend_from_slice(&format_uuid(&u));
    Ok(Some(()))
}

pub static builtinUUIDSig: SigDesc = SigDesc {
    name: "builtinUUIDSig",
    pb_code: 4569,
    vectorized: true,
    drivers: UUID_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- IS_UUID

/// `isUUIDFunctionClass`.
pub struct IsUuidFunctionClass(pub BaseFunctionClass);

/// Static instance of `isUUIDFunctionClass`.
pub static IS_UUID_CLASS: IsUuidFunctionClass = IsUuidFunctionClass(BaseFunctionClass {
    func_name: ast::IsUUID,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for IsUuidFunctionClass {
    // go: isUUIDFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinIsUUIDSig))
    }
}

/// `builtinIsUUIDSig` (`ScalarFuncSig_IsUUID` = 4571).
// go: builtinIsUUIDSig.evalInt L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsUUIDSig.vecEvalInt L1
// go: builtinIsUUIDSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinIsUUIDSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn is_uuid_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
) -> Result<Option<i64>, Error> {
    Ok(Some(i64::from(parse_go_uuid(val).is_ok())))
}

pub static builtinIsUUIDSig: SigDesc = SigDesc {
    name: "builtinIsUUIDSig",
    pb_code: 4571,
    vectorized: true,
    drivers: IS_UUID_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- UUID_TO_BIN

/// `uuidToBinFunctionClass`.
pub struct UuidToBinFunctionClass(pub BaseFunctionClass);

/// Static instance of `uuidToBinFunctionClass`.
pub static UUID_TO_BIN_CLASS: UuidToBinFunctionClass = UuidToBinFunctionClass(BaseFunctionClass {
    func_name: ast::UUIDToBin,
    min_args: 1,
    max_args: 2,
});

impl FunctionClass for UuidToBinFunctionClass {
    // go: uuidToBinFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let arg_tps: &[EvalType] = if args.len() == 2 {
            &[ETString, ETInt]
        } else {
            &[ETString]
        };
        let mut bf = new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, arg_tps)?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(16);
        set_bin_chs_cln_flag(tp);
        tp.set_decimal(0);
        Ok(bf.with_sig(&builtinUUIDToBinSig))
    }
}

/// `builtinUUIDToBinSig` (`UUID_TO_BIN`).
// go: builtinUUIDToBinSig.evalString L1
// go: builtinUUIDToBinSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinUUIDToBinSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, Int))]
pub fn uuid_to_bin_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(val) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let bin = parse_go_uuid(&val).map_err(|()| {
        errWrongValueForType.gen_with_stack_by_args(vec![
            Arg::from("string"),
            Arg::Bytes(val.to_vec()),
            Arg::from("uuid_to_bin"),
        ])
    })?;
    let flag = if f.args.len() == 2 {
        args.int(ctx, 1)?.unwrap_or(0)
    } else {
        0
    };
    if flag != 0 {
        out.extend_from_slice(&swap_binary_uuid(&bin));
    } else {
        out.extend_from_slice(&bin);
    }
    Ok(Some(()))
}

/// Vectorized `UUID_TO_BIN`: evaluates `args[0]` and (if present) `args[1]` upfront across all
/// rows before looping, matching Go `builtinUUIDToBinSig.vecEvalString`.
// go: pkg/expression/builtin_miscellaneous_vec.go builtinUUIDToBinSig.vecEvalString L1
fn uuid_to_bin_vec_eval_string(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut val_buf = rt::empty_column();
    eval_arg(0, &mut val_buf)?;
    let flag_buf = if b.args.len() == 2 {
        let mut fb = rt::empty_column();
        eval_arg(1, &mut fb)?;
        Some(fb)
    } else {
        None
    };
    result.reserve_string(n);
    for i in 0..n {
        if val_buf.is_null(i) {
            result.append_null();
            continue;
        }
        let val = val_buf.get_bytes(i);
        let bin = parse_go_uuid(val).map_err(|()| {
            errWrongValueForType.gen_with_stack_by_args(vec![
                Arg::from("string"),
                Arg::Bytes(val.to_vec()),
                Arg::from("uuid_to_bin"),
            ])
        })?;
        let swap = match &flag_buf {
            Some(fb) if !fb.is_null(i) => fb.get_int64(i) != 0,
            _ => false,
        };
        if swap {
            result.append_bytes(&swap_binary_uuid(&bin));
        } else {
            result.append_bytes(&bin);
        }
    }
    Ok(())
}

pub static builtinUUIDToBinSig: SigDesc = SigDesc {
    name: "builtinUUIDToBinSig",
    pb_code: 0,
    vectorized: true,
    drivers: UUID_TO_BIN_EVAL,
    args_fallback: ArgsFallback::OwnArgs(uuid_to_bin_vec_eval_string),
};

// ---------------------------------------------------------------- BIN_TO_UUID

/// `binToUUIDFunctionClass`.
pub struct BinToUuidFunctionClass(pub BaseFunctionClass);

/// Static instance of `binToUUIDFunctionClass`.
pub static BIN_TO_UUID_CLASS: BinToUuidFunctionClass = BinToUuidFunctionClass(BaseFunctionClass {
    func_name: ast::BinToUUID,
    min_args: 1,
    max_args: 2,
});

impl FunctionClass for BinToUuidFunctionClass {
    // go: binToUUIDFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let arg_tps: &[EvalType] = if args.len() == 2 {
            &[ETString, ETInt]
        } else {
            &[ETString]
        };
        let mut bf = new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, arg_tps)?;
        let (charset, collate) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&charset);
        tp.set_collate(&collate);
        tp.set_flen(32);
        tp.set_decimal(0);
        Ok(bf.with_sig(&builtinBinToUUIDSig))
    }
}

/// `builtinBinToUUIDSig` (`BIN_TO_UUID`).
// go: builtinBinToUUIDSig.evalString L1
// go: builtinBinToUUIDSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinBinToUUIDSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, Int))]
pub fn bin_to_uuid_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(val) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let bin: &[u8; 16] = val.as_ref().try_into().map_err(|_| {
        errWrongValueForType.gen_with_stack_by_args(vec![
            Arg::from("string"),
            Arg::Bytes(val.to_vec()),
            Arg::from("bin_to_uuid"),
        ])
    })?;
    let formatted = format_uuid(bin);
    let flag = if f.args.len() == 2 {
        args.int(ctx, 1)?.unwrap_or(0)
    } else {
        0
    };
    if flag != 0 {
        out.extend_from_slice(&swap_string_uuid(&formatted));
    } else {
        out.extend_from_slice(&formatted);
    }
    Ok(Some(()))
}

/// Vectorized `BIN_TO_UUID`: evaluates `args[0]` and (if present) `args[1]` upfront across all
/// rows before looping, matching Go `builtinBinToUUIDSig.vecEvalString`.
// go: pkg/expression/builtin_miscellaneous_vec.go builtinBinToUUIDSig.vecEvalString L1
fn bin_to_uuid_vec_eval_string(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut val_buf = rt::empty_column();
    eval_arg(0, &mut val_buf)?;
    let flag_buf = if b.args.len() == 2 {
        let mut fb = rt::empty_column();
        eval_arg(1, &mut fb)?;
        Some(fb)
    } else {
        None
    };
    result.reserve_string(n);
    for i in 0..n {
        if val_buf.is_null(i) {
            result.append_null();
            continue;
        }
        let val = val_buf.get_bytes(i);
        let bin: &[u8; 16] = val.try_into().map_err(|_| {
            errWrongValueForType.gen_with_stack_by_args(vec![
                Arg::from("string"),
                Arg::Bytes(val.to_vec()),
                Arg::from("bin_to_uuid"),
            ])
        })?;
        let formatted = format_uuid(bin);
        let swap = match &flag_buf {
            Some(fb) if !fb.is_null(i) => fb.get_int64(i) != 0,
            _ => false,
        };
        if swap {
            result.append_bytes(&swap_string_uuid(&formatted));
        } else {
            result.append_bytes(&formatted);
        }
    }
    Ok(())
}

pub static builtinBinToUUIDSig: SigDesc = SigDesc {
    name: "builtinBinToUUIDSig",
    pb_code: 0,
    vectorized: true,
    drivers: BIN_TO_UUID_EVAL,
    args_fallback: ArgsFallback::OwnArgs(bin_to_uuid_vec_eval_string),
};

// ---------------------------------------------------------------- UUID_SHORT

/// `uuidShortFunctionClass`.
pub struct UuidShortFunctionClass(pub BaseFunctionClass);

/// Static instance of `uuidShortFunctionClass`.
pub static UUID_SHORT_CLASS: UuidShortFunctionClass = UuidShortFunctionClass(BaseFunctionClass {
    func_name: ast::UUIDShort,
    min_args: 0,
    max_args: 0,
});

impl FunctionClass for UuidShortFunctionClass {
    // go: uuidShortFunctionClass.getFunction L1
    fn get_function(
        &self,
        _ctx: &dyn BuildContext,
        _args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        Err(ErrFunctionNotExists
            .gen_with_stack_by_args(vec![Arg::from("FUNCTION"), Arg::from("UUID_SHORT")]))
    }
}

// ---------------------------------------------------------------- NAME_CONST

/// `nameConstFunctionClass`.
pub struct NameConstFunctionClass(pub BaseFunctionClass);

/// Static instance of `nameConstFunctionClass`.
pub static NAME_CONST_CLASS: NameConstFunctionClass = NameConstFunctionClass(BaseFunctionClass {
    func_name: ast::NameConst,
    min_args: 2,
    max_args: 2,
});

impl FunctionClass for NameConstFunctionClass {
    // go: nameConstFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_tp = args[1].get_type(eval_ctx.as_ref()).eval_type();
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.0.func_name,
            args,
            arg_tp,
            &[ETString, arg_tp],
        )?;
        *Arc::make_mut(&mut bf.tp) = bf.args[1].get_type(eval_ctx.as_ref()).into_owned();
        let sig = match arg_tp {
            ETDecimal => &builtinNameConstDecimalSig,
            ETDuration => &builtinNameConstDurationSig,
            ETInt => {
                Arc::make_mut(&mut bf.tp).set_decimal(0);
                &builtinNameConstIntSig
            }
            ETJson => &builtinNameConstJSONSig,
            ETVectorFloat32 => &builtinNameConstVectorFloat32Sig,
            ETReal => &builtinNameConstRealSig,
            ETString => {
                Arc::make_mut(&mut bf.tp).set_decimal(UnspecifiedLength);
                &builtinNameConstStringSig
            }
            ETDatetime | ETTimestamp => {
                let tp = Arc::make_mut(&mut bf.tp);
                tp.set_charset(DefaultCharset);
                tp.set_collate(DefaultCollationName);
                tp.set_flag(0);
                &builtinNameConstTimeSig
            }
            other => {
                return Err(Error::plain(format!(
                    "{} is not supported for NAME_CONST()",
                    other.to_string()
                )));
            }
        };
        Ok(bf.with_sig(sig))
    }
}

/// Shared vectorized forwarder for the 7 vectorized `NAME_CONST` signatures: evaluates `args[1]`
/// directly into `result` without ever evaluating `args[0]`, matching Go's `b.args[1].VecEval*`.
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstDecimalSig.vecEvalDecimal L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstDurationSig.vecEvalDuration L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstIntSig.vecEvalInt L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstJSONSig.vecEvalJSON L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstRealSig.vecEvalReal L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstStringSig.vecEvalString L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstTimeSig.vecEvalTime L1
fn name_const_vec_eval_arg1(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    _input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    eval_arg(1, result)
}

/// `builtinNameConstDecimalSig`.
// go: builtinNameConstDecimalSig.evalDecimal L1
// go: builtinNameConstDecimalSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstDecimalSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Decimal, lazy, args(String, Decimal))]
pub fn name_const_decimal(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<MyDecimal>, Error> {
    args.decimal(ctx, 1)
}

pub static builtinNameConstDecimalSig: SigDesc = SigDesc {
    name: "builtinNameConstDecimalSig",
    pb_code: 0,
    vectorized: true,
    drivers: NAME_CONST_DECIMAL,
    args_fallback: ArgsFallback::OwnArgs(name_const_vec_eval_arg1),
};

/// `builtinNameConstIntSig`.
// go: builtinNameConstIntSig.evalInt L1
// go: builtinNameConstIntSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstIntSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(String, Int))]
pub fn name_const_int(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    args.int(ctx, 1)
}

pub static builtinNameConstIntSig: SigDesc = SigDesc {
    name: "builtinNameConstIntSig",
    pb_code: 0,
    vectorized: true,
    drivers: NAME_CONST_INT,
    args_fallback: ArgsFallback::OwnArgs(name_const_vec_eval_arg1),
};

/// `builtinNameConstRealSig`.
// go: builtinNameConstRealSig.evalReal L1
// go: builtinNameConstRealSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstRealSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Real, lazy, args(String, Real))]
pub fn name_const_real(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<f64>, Error> {
    args.real(ctx, 1)
}

pub static builtinNameConstRealSig: SigDesc = SigDesc {
    name: "builtinNameConstRealSig",
    pb_code: 0,
    vectorized: true,
    drivers: NAME_CONST_REAL,
    args_fallback: ArgsFallback::OwnArgs(name_const_vec_eval_arg1),
};

/// `builtinNameConstStringSig`.
// go: builtinNameConstStringSig.evalString L1
// go: builtinNameConstStringSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstStringSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, String))]
pub fn name_const_string(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(s) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    out.extend_from_slice(&s);
    Ok(Some(()))
}

pub static builtinNameConstStringSig: SigDesc = SigDesc {
    name: "builtinNameConstStringSig",
    pb_code: 0,
    vectorized: true,
    drivers: NAME_CONST_STRING,
    args_fallback: ArgsFallback::OwnArgs(name_const_vec_eval_arg1),
};

/// `builtinNameConstJSONSig`.
// go: builtinNameConstJSONSig.evalJSON L1
// go: builtinNameConstJSONSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstJSONSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Json, lazy, args(String, Json))]
pub fn name_const_json(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    Ok(args.json(ctx, 1)?.map(|j| j.copy()))
}

pub static builtinNameConstJSONSig: SigDesc = SigDesc {
    name: "builtinNameConstJSONSig",
    pb_code: 0,
    vectorized: true,
    drivers: NAME_CONST_JSON,
    args_fallback: ArgsFallback::OwnArgs(name_const_vec_eval_arg1),
};

/// `builtinNameConstVectorFloat32Sig` (`novec`, matching Go).
// go: builtinNameConstVectorFloat32Sig.evalVectorFloat32 L1
// go: builtinNameConstVectorFloat32Sig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(VectorFloat32, lazy, novec, args(String, VectorFloat32))]
pub fn name_const_vector_float32(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<VectorFloat32<'static>>, Error> {
    Ok(args.vector_float32(ctx, 1)?.map(|v| v.clone()))
}

pub static builtinNameConstVectorFloat32Sig: SigDesc = SigDesc {
    name: "builtinNameConstVectorFloat32Sig",
    pb_code: 0,
    vectorized: false,
    drivers: NAME_CONST_VECTOR_FLOAT32,
    args_fallback: ArgsFallback::None,
};

/// `builtinNameConstDurationSig`.
// go: builtinNameConstDurationSig.evalDuration L1
// go: builtinNameConstDurationSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstDurationSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Duration, lazy, args(String, Duration))]
pub fn name_const_duration(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Duration>, Error> {
    args.duration(ctx, 1)
}

pub static builtinNameConstDurationSig: SigDesc = SigDesc {
    name: "builtinNameConstDurationSig",
    pb_code: 0,
    vectorized: true,
    drivers: NAME_CONST_DURATION,
    args_fallback: ArgsFallback::OwnArgs(name_const_vec_eval_arg1),
};

/// `builtinNameConstTimeSig`.
// go: builtinNameConstTimeSig.evalTime L1
// go: builtinNameConstTimeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinNameConstTimeSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Time, lazy, args(String, Time))]
pub fn name_const_time(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    args.time(ctx, 1)
}

pub static builtinNameConstTimeSig: SigDesc = SigDesc {
    name: "builtinNameConstTimeSig",
    pb_code: 0,
    vectorized: true,
    drivers: NAME_CONST_TIME,
    args_fallback: ArgsFallback::OwnArgs(name_const_vec_eval_arg1),
};

// ---------------------------------------------------------------- Vitess Hash (DES-ECB null key)

/// Standard FIPS 46-3 DES single-block encryption with the all-zero 64-bit key
/// (all 16 round subkeys are zero), matching Go `pkg/util/vitess.HashUint64`.
// go: pkg/util/vitess/vitess_hash.go HashUint64 L1
fn vitess_hash_uint64(shard_key: u64) -> u64 {
    const IP: [u8; 64] = [
        58, 50, 42, 34, 26, 18, 10, 2, 60, 52, 44, 36, 28, 20, 12, 4, 62, 54, 46, 38, 30, 22, 14,
        6, 64, 56, 48, 40, 32, 24, 16, 8, 57, 49, 41, 33, 25, 17, 9, 1, 59, 51, 43, 35, 27, 19, 11,
        3, 61, 53, 45, 37, 29, 21, 13, 5, 63, 55, 47, 39, 31, 23, 15, 7,
    ];
    const FP: [u8; 64] = [
        40, 8, 48, 16, 56, 24, 64, 32, 39, 7, 47, 15, 55, 23, 63, 31, 38, 6, 46, 14, 54, 22, 62,
        30, 37, 5, 45, 13, 53, 21, 61, 29, 36, 4, 44, 12, 52, 20, 60, 28, 35, 3, 43, 11, 51, 19,
        59, 27, 34, 2, 42, 10, 50, 18, 58, 26, 33, 1, 41, 9, 49, 17, 57, 25,
    ];
    const E: [u8; 48] = [
        32, 1, 2, 3, 4, 5, 4, 5, 6, 7, 8, 9, 8, 9, 10, 11, 12, 13, 12, 13, 14, 15, 16, 17, 16, 17,
        18, 19, 20, 21, 20, 21, 22, 23, 24, 25, 24, 25, 26, 27, 28, 29, 28, 29, 30, 31, 32, 1,
    ];
    const P: [u8; 32] = [
        16, 7, 20, 21, 29, 12, 28, 17, 1, 15, 23, 26, 5, 18, 31, 10, 2, 8, 24, 14, 32, 27, 3, 9,
        19, 13, 30, 6, 22, 11, 4, 25,
    ];
    const SBOX: [[u8; 64]; 8] = [
        [
            14, 4, 13, 1, 2, 15, 11, 8, 3, 10, 6, 12, 5, 9, 0, 7, 0, 15, 7, 4, 14, 2, 13, 1, 10, 6,
            12, 11, 9, 5, 3, 8, 4, 1, 14, 8, 13, 6, 2, 11, 15, 12, 9, 7, 3, 10, 5, 0, 15, 12, 8, 2,
            4, 9, 1, 7, 5, 11, 3, 14, 10, 0, 6, 13,
        ],
        [
            15, 1, 8, 14, 6, 11, 3, 4, 9, 7, 2, 13, 12, 0, 5, 10, 3, 13, 4, 7, 15, 2, 8, 14, 12, 0,
            1, 10, 6, 9, 11, 5, 0, 14, 7, 11, 10, 4, 13, 1, 5, 8, 12, 6, 9, 3, 2, 15, 13, 8, 10, 1,
            3, 15, 4, 2, 11, 6, 7, 12, 0, 5, 14, 9,
        ],
        [
            10, 0, 9, 14, 6, 3, 15, 5, 1, 13, 12, 7, 11, 4, 2, 8, 13, 7, 0, 9, 3, 4, 6, 10, 2, 8,
            5, 14, 12, 11, 15, 1, 13, 6, 4, 9, 8, 15, 3, 0, 11, 1, 2, 12, 5, 10, 14, 7, 1, 10, 13,
            0, 6, 9, 8, 7, 4, 15, 14, 3, 11, 5, 2, 12,
        ],
        [
            7, 13, 14, 3, 0, 6, 9, 10, 1, 2, 8, 5, 11, 12, 4, 15, 13, 8, 11, 5, 6, 15, 0, 3, 4, 7,
            2, 12, 1, 10, 14, 9, 10, 6, 9, 0, 12, 11, 7, 13, 15, 1, 3, 14, 5, 2, 8, 4, 3, 15, 0, 6,
            10, 1, 13, 8, 9, 4, 5, 11, 12, 7, 2, 14,
        ],
        [
            2, 12, 4, 1, 7, 10, 11, 6, 8, 5, 3, 15, 13, 0, 14, 9, 14, 11, 2, 12, 4, 7, 13, 1, 5, 0,
            15, 10, 3, 9, 8, 6, 4, 2, 1, 11, 10, 13, 7, 8, 15, 9, 12, 5, 6, 3, 0, 14, 11, 8, 12, 7,
            1, 14, 2, 13, 6, 15, 0, 9, 10, 4, 5, 3,
        ],
        [
            12, 1, 10, 15, 9, 2, 6, 8, 0, 13, 3, 4, 14, 7, 5, 11, 10, 15, 4, 2, 7, 12, 9, 5, 6, 1,
            13, 14, 0, 11, 3, 8, 9, 14, 15, 5, 2, 8, 12, 3, 7, 0, 4, 10, 1, 13, 11, 6, 4, 3, 2, 12,
            9, 5, 15, 10, 11, 14, 1, 7, 6, 0, 8, 13,
        ],
        [
            4, 11, 2, 14, 15, 0, 8, 13, 3, 12, 9, 7, 5, 10, 6, 1, 13, 0, 11, 7, 4, 9, 1, 10, 14, 3,
            5, 12, 2, 15, 8, 6, 1, 4, 11, 13, 12, 3, 7, 14, 10, 15, 6, 8, 0, 5, 9, 2, 6, 11, 13, 8,
            1, 4, 10, 7, 9, 5, 0, 15, 14, 2, 3, 12,
        ],
        [
            13, 2, 8, 4, 6, 15, 11, 1, 10, 9, 3, 14, 5, 0, 12, 7, 1, 15, 13, 8, 10, 3, 7, 4, 12, 5,
            6, 11, 0, 14, 9, 2, 7, 11, 4, 1, 9, 12, 14, 2, 0, 6, 10, 13, 15, 3, 5, 8, 2, 1, 14, 7,
            4, 10, 8, 13, 15, 12, 9, 0, 3, 5, 6, 11,
        ],
    ];

    let mut permuted: u64 = 0;
    for (i, &bit) in IP.iter().enumerate() {
        permuted |= ((shard_key >> (64 - bit)) & 1) << (63 - i);
    }
    let mut left = (permuted >> 32) as u32;
    let mut right = permuted as u32;

    for _ in 0..16 {
        let mut expanded: u64 = 0;
        for (i, &bit) in E.iter().enumerate() {
            expanded |= (u64::from((right >> (32 - bit)) & 1)) << (47 - i);
        }
        // Null key => all 16 DES subkeys are 0, so expanded ^ K_i == expanded.
        let mut s_out: u32 = 0;
        for (b, sbox) in SBOX.iter().enumerate() {
            let chunk = ((expanded >> (42 - 6 * b)) & 0x3f) as usize;
            let row = ((chunk & 0x20) >> 4) | (chunk & 0x01);
            let col = (chunk >> 1) & 0x0f;
            s_out = (s_out << 4) | u32::from(sbox[row * 16 + col]);
        }
        let mut f_out: u32 = 0;
        for (i, &bit) in P.iter().enumerate() {
            f_out |= ((s_out >> (32 - bit)) & 1) << (31 - i);
        }
        let next_right = left ^ f_out;
        left = right;
        right = next_right;
    }

    let preoutput = (u64::from(right) << 32) | u64::from(left);
    let mut out: u64 = 0;
    for (i, &bit) in FP.iter().enumerate() {
        out |= ((preoutput >> (64 - bit)) & 1) << (63 - i);
    }
    out
}

// ---------------------------------------------------------------- VITESS_HASH

/// `vitessHashFunctionClass`.
pub struct VitessHashFunctionClass(pub BaseFunctionClass);

/// Static instance of `vitessHashFunctionClass`.
pub static VITESS_HASH_CLASS: VitessHashFunctionClass =
    VitessHashFunctionClass(BaseFunctionClass {
        func_name: ast::VitessHash,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for VitessHashFunctionClass {
    // go: vitessHashFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETInt])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(20);
        tp.add_flag(UnsignedFlag);
        set_bin_chs_cln_flag(tp);
        Ok(bf.with_sig(&builtinVitessHashSig))
    }
}

/// `builtinVitessHashSig` (`ScalarFuncSig_VitessHash` = 4570).
// go: builtinVitessHashSig.evalInt L1
// go: pkg/expression/builtin_miscellaneous_vec.go builtinVitessHashSig.vecEvalInt L1
// go: builtinVitessHashSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_miscellaneous_vec.go builtinVitessHashSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn vitess_hash_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    shard_key_int: i64,
) -> Result<Option<i64>, Error> {
    Ok(Some(vitess_hash_uint64(shard_key_int as u64) as i64))
}

pub static builtinVitessHashSig: SigDesc = SigDesc {
    name: "builtinVitessHashSig",
    pb_code: 4570,
    vectorized: true,
    drivers: VITESS_HASH_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIDB_SHARD

/// `tidbShardFunctionClass`.
pub struct TidbShardFunctionClass(pub BaseFunctionClass);

/// Static instance of `tidbShardFunctionClass`.
pub static TIDB_SHARD_CLASS: TidbShardFunctionClass = TidbShardFunctionClass(BaseFunctionClass {
    func_name: ast::TiDBShard,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for TidbShardFunctionClass {
    // go: tidbShardFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETInt])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(4);
        tp.add_flag(UnsignedFlag);
        set_bin_chs_cln_flag(tp);
        Ok(bf.with_sig(&builtinTidbShardSig))
    }
}

/// `builtinTidbShardSig` (`ScalarFuncSig_TiDBShard` = 4572, `novec`).
// go: builtinTidbShardSig.evalInt L1
// go: builtinTidbShardSig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(Int, novec)]
pub fn tidb_shard_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    shard_key_int: i64,
) -> Result<Option<i64>, Error> {
    Ok(Some(
        (vitess_hash_uint64(shard_key_int as u64) % TIDB_SHARD_BUCKET_COUNT) as i64,
    ))
}

pub static builtinTidbShardSig: SigDesc = SigDesc {
    name: "builtinTidbShardSig",
    pb_code: 4572,
    vectorized: false,
    drivers: TIDB_SHARD_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- DEFAULT / MASTER_POS_WAIT / TIDB_ROW_CHECKSUM

/// `defaultFunctionClass`.
pub struct DefaultFunctionClass(pub BaseFunctionClass);

/// Static instance of `defaultFunctionClass`.
pub static DEFAULT_CLASS: DefaultFunctionClass = DefaultFunctionClass(BaseFunctionClass {
    func_name: ast::DefaultFunc,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for DefaultFunctionClass {
    // go: defaultFunctionClass.getFunction L1
    fn get_function(
        &self,
        _ctx: &dyn BuildContext,
        _args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        Err(ErrFunctionNotExists
            .gen_with_stack_by_args(vec![Arg::from("FUNCTION"), Arg::from("DEFAULT")]))
    }
}

/// `masterPosWaitFunctionClass`.
pub struct MasterPosWaitFunctionClass(pub BaseFunctionClass);

/// Static instance of `masterPosWaitFunctionClass`.
pub static MASTER_POS_WAIT_CLASS: MasterPosWaitFunctionClass =
    MasterPosWaitFunctionClass(BaseFunctionClass {
        func_name: ast::MasterPosWait,
        min_args: 2,
        max_args: 4,
    });

impl FunctionClass for MasterPosWaitFunctionClass {
    // go: masterPosWaitFunctionClass.getFunction L1
    fn get_function(
        &self,
        _ctx: &dyn BuildContext,
        _args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        Err(ErrFunctionNotExists
            .gen_with_stack_by_args(vec![Arg::from("FUNCTION"), Arg::from("MASTER_POS_WAIT")]))
    }
}

/// `tidbRowChecksumFunctionClass`.
pub struct TidbRowChecksumFunctionClass(pub BaseFunctionClass);

/// Static instance of `tidbRowChecksumFunctionClass`.
pub static TIDB_ROW_CHECKSUM_CLASS: TidbRowChecksumFunctionClass =
    TidbRowChecksumFunctionClass(BaseFunctionClass {
        func_name: ast::TiDBRowChecksum,
        min_args: 0,
        max_args: 0,
    });

impl FunctionClass for TidbRowChecksumFunctionClass {
    // go: tidbRowChecksumFunctionClass.getFunction L1
    fn get_function(
        &self,
        _ctx: &dyn BuildContext,
        _args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        Err(ErrNotSupportedYet.gen_with_stack(
            "FUNCTION tidb_row_checksum can only be used as a select field in a fast point plan",
            vec![],
        ))
    }
}
