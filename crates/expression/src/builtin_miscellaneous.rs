//! go-file: pkg/expression/builtin_miscellaneous.go
//! go-file: pkg/expression/builtin_miscellaneous_vec.go
//!
//! D08.9 miscellaneous built-in functions (`MISC2a`: `ANY_VALUE`, `INET_ATON`, `INET_NTOA`,
//! `INET6_ATON`, `INET6_NTOA`, `IS_IPV4`, `IS_IPV4_COMPAT`, `IS_IPV4_MAPPED`, `IS_IPV6`).
//!
//! `builtinInetAtonSig` and `builtinInet6AtonSig` preserve Go v8.5.8's row-vs-vector difference on
//! invalid IP strings (`eval*` returns `ErrWrongValueForType` with `"inet_aton"` / `"inet_aton6"`,
//! while `vecEval*` returns `NULL`). `builtinInet6AtonSig.vecEvalString` fixes Go v8.5.8's stale
//! `resv6[0..10]` buffer reuse corruption on IPv4-mapped IPv6 rows under Constitution Art. 9.3
//! Ruling `R83` (`#1143`).

#![allow(non_upper_case_globals)]

use std::io::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::mysql::{DefaultCharset, DefaultCollationName, UnsignedFlag};
use tidb_expression_macros::eval_fn;
use tidb_parser::ast::funcs as ast;
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
    ETVectorFloat32, UnspecifiedLength,
};
use tidb_types::field_type::set_bin_chs_cln_flag;
use tidb_types::json::BinaryJSON;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::time::{Duration, Time};
use tidb_types::vector::VectorFloat32;

use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext};
use crate::errors::errWrongValueForType;
use crate::eval::{Args, ArgsFallback, BuiltinFunc, SigDesc, SigView};
use crate::expression::ExprRef;

const IPV4_LEN: usize = 4;
const IPV6_LEN: usize = 16;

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
