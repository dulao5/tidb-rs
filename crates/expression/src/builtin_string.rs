//! go-file: pkg/expression/builtin_string.go
//! go-file: pkg/expression/builtin_string_vec.go
//! go-file: pkg/expression/builtin_string_vec_generated.go
//!
//! String functions (`pkg/expression/builtin_string.go`, block D08.6,
//! `specs/D08.6-string-funcs/spec.md`):
//! - `SetBinFlagOrBinStr`, `addBinFlag`
//! - `CONCAT` / `CONCAT_WS`: `concatFunctionClass`, `concatWSFunctionClass`,
//!   `builtinConcatSig`, `builtinConcatWSSig` (STR1)
//! - `SUBSTRING` / `SUBSTR` / `MID`: `substringFunctionClass` and its four signatures
//!   `builtinSubstring2ArgsSig`, `builtinSubstring2ArgsUTF8Sig`, `builtinSubstring3ArgsSig`,
//!   `builtinSubstring3ArgsUTF8Sig` with their row and vector versions.
//!
//! The remaining string functions are later parts of D08.6.
#![allow(non_upper_case_globals)]

use std::borrow::Cow;
use std::sync::Arc;

use tidb_base::gofmt::Arg;
use tidb_base::gostd::decode_rune;
use tidb_base::gostd::strconv::format_float;
use tidb_base::{Error, errors, log_debug, mysql};
use tidb_chunk::{Chunk, Column, Row};
use tidb_parser::ast::TrimDirectionType;
use tidb_parser::gocharset;
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp, EvalType,
    FieldType, UnspecifiedLength,
};
use tidb_types::collate;
use tidb_types::etc::{is_binary_str, is_non_binary_str, is_type_bit, is_type_numeric};
use tidb_types::field_type::set_bin_chs_cln_flag;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, type_ctx};
use crate::errors::{
    ErrIncorrectParameterCount, ErrIncorrectType, errTruncatedWrongValue, errUnknownLocale,
    handle_allowed_packet_overflowed,
};
use crate::eval::{
    ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigExtra, SigView, rt,
};
use crate::expression::{EvalState, Expr, ExprRef};
use tidb_expression_macros::eval_fn;

/// `SetBinFlagOrBinStr` sets `res_tp` to binary string if `arg_tp` is a binary string;
/// if not, sets the binary flag of `res_tp` to true if `arg_tp` has binary flag or is a
/// non-string type other than ENUM/SET.
// go: SetBinFlagOrBinStr L1
pub fn set_bin_flag_or_bin_str(arg_tp: &FieldType, res_tp: &mut FieldType) {
    let non_enum_or_set =
        !(arg_tp.get_type() == mysql::TypeEnum || arg_tp.get_type() == mysql::TypeSet);
    if is_binary_str(arg_tp) {
        set_bin_chs_cln_flag(res_tp);
    } else if mysql::has_binary_flag(arg_tp.get_flag())
        || (!is_non_binary_str(arg_tp) && non_enum_or_set)
    {
        res_tp.add_flag(mysql::BinaryFlag);
    }
}

/// `addBinFlag` adds the binary flag to `tp` if its charset is binary.
// go: addBinFlag L1
pub(crate) fn add_bin_flag(tp: &mut FieldType) {
    let arg_tp = tp.clone();
    set_bin_flag_or_bin_str(&arg_tp, tp);
}

/// Reads `maxAllowedPacket` from `SigExtra::MaxAllowedPacket`.
// glue: field read of SigExtra::MaxAllowedPacket (D08.1 spec §3.5 (a))
#[inline]
pub(crate) fn max_allowed_packet_of(f: &BuiltinFunc) -> u64 {
    match f.extra {
        SigExtra::MaxAllowedPacket { max_allowed_packet } => max_allowed_packet,
        _ => unreachable!("expected SigExtra::MaxAllowedPacket on {}", f.sig.name),
    }
}

/// `concatFunctionClass`.
#[derive(Debug)]
pub struct ConcatFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `concat`.
pub static CONCAT_CLASS: ConcatFunctionClass = ConcatFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Concat,
        min_args: 1,
        max_args: -1,
    },
};

impl FunctionClass for ConcatFunctionClass {
    // go: concatFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tps = vec![ETString; args.len()];
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let eval_ctx = ctx.get_eval_ctx();
        let tp = Arc::make_mut(&mut bf.tp);
        add_bin_flag(tp);
        tp.set_flen(0);
        for (i, arg) in bf.args.iter().enumerate() {
            let arg_type = arg.get_type(&*eval_ctx);
            if arg_type.get_flen() < 0 {
                tp.set_flen(mysql::MaxBlobWidth);
                log_debug!(
                    "unexpected `Flen` value(-1) in CONCAT's args",
                    "arg's index" => i,
                );
            }
            tp.set_flen(tp.get_flen() + arg_type.get_flen());
        }
        if tp.get_flen() >= mysql::MaxBlobWidth {
            tp.set_flen(mysql::MaxBlobWidth);
        }
        bf.extra = SigExtra::MaxAllowedPacket {
            max_allowed_packet: eval_ctx.get_max_allowed_packet(),
        };
        Ok(bf.with_sig(&builtinConcatSig))
    }
}

/// evalString evals `CONCAT(str1, str2, ...)`.
// go: builtinConcatSig.evalString L1
// go: builtinConcatSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinConcatSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinConcatSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String))]
pub fn concat(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let max_allowed_packet = max_allowed_packet_of(f);
    for i in 0..args.len() {
        let Some(d) = args.string(ctx, i)? else {
            return Ok(None);
        };
        if (out.len() + d.len()) as u64 > max_allowed_packet {
            handle_allowed_packet_overflowed(ctx, "concat", max_allowed_packet)?;
            return Ok(None);
        }
        out.extend_from_slice(&d);
    }
    Ok(Some(()))
}

/// `builtinConcatSig` (go-tipb `ScalarFuncSig_Concat` = 7006).
pub static builtinConcatSig: SigDesc = SigDesc {
    name: "builtinConcatSig",
    pb_code: 7006,
    vectorized: true,
    drivers: CONCAT,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `concatWSFunctionClass`.
#[derive(Debug)]
pub struct ConcatWSFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `concat_ws`.
pub static CONCAT_WS_CLASS: ConcatWSFunctionClass = ConcatWSFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::ConcatWS,
        min_args: 2,
        max_args: -1,
    },
};

impl FunctionClass for ConcatWSFunctionClass {
    // go: concatWSFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tps = vec![ETString; args.len()];
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let eval_ctx = ctx.get_eval_ctx();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(0);
        add_bin_flag(tp);
        for (i, arg) in bf.args.iter().enumerate() {
            if i != 0 {
                let arg_type = arg.get_type(&*eval_ctx);
                if arg_type.get_flen() < 0 {
                    tp.set_flen(mysql::MaxBlobWidth);
                    log_debug!(
                        "unexpected `Flen` value(-1) in CONCAT_WS's args",
                        "arg's index" => i,
                    );
                }
                tp.set_flen(tp.get_flen() + arg_type.get_flen());
            }
        }
        let seps_len = (bf.args.len() as i64 - 2) as isize;
        let sep_flen = bf.args[0].get_type(&*eval_ctx).get_flen();
        tp.set_flen(tp.get_flen() + seps_len * sep_flen);
        if tp.get_flen() >= mysql::MaxBlobWidth {
            tp.set_flen(mysql::MaxBlobWidth);
        }
        bf.extra = SigExtra::MaxAllowedPacket {
            max_allowed_packet: eval_ctx.get_max_allowed_packet(),
        };
        Ok(bf.with_sig(&builtinConcatWSSig))
    }
}

/// evalString evals `CONCAT_WS(separator, str1, str2, ...)`.
///
/// Both row and vector paths count separator length on argument index `i > 1` (matching Go's row
/// path and MySQL; Go v8.5.8's `vecEvalString` checks row index `i > 1` by mistake, #969 / R65).
// go: builtinConcatWSSig.evalString L1
// go: builtinConcatWSSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinConcatWSSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL; fixes #969 / R65)
// go: builtinConcatWSSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String))]
pub fn concat_ws(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let max_allowed_packet = max_allowed_packet_of(f);
    let n = args.len();
    let sep = if n > 0 {
        let Some(val) = args.string(ctx, 0)? else {
            // If the separator is NULL, the result is NULL.
            return Ok(None);
        };
        val.into_owned()
    } else {
        Vec::new()
    };
    let mut target_length: usize = 0;
    let mut has_part = false;
    for i in 1..n {
        let Some(val) = args.string(ctx, i)? else {
            // CONCAT_WS() does not skip empty strings, only NULL values after the separator.
            continue;
        };
        target_length += val.len();
        if i > 1 {
            target_length += sep.len();
        }
        if target_length as u64 > max_allowed_packet {
            handle_allowed_packet_overflowed(ctx, "concat_ws", max_allowed_packet)?;
            return Ok(None);
        }
        if has_part {
            out.extend_from_slice(&sep);
        }
        out.extend_from_slice(&val);
        has_part = true;
    }
    Ok(Some(()))
}

/// `builtinConcatWSSig` (go-tipb `ScalarFuncSig_ConcatWS` = 7007).
pub static builtinConcatWSSig: SigDesc = SigDesc {
    name: "builtinConcatWSSig",
    pb_code: 7007,
    vectorized: true,
    drivers: CONCAT_WS,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `substringFunctionClass`.
#[derive(Debug)]
pub struct SubstringFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `substring`.
pub static SUBSTRING_CLASS: SubstringFunctionClass = SubstringFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Substring,
        min_args: 2,
        max_args: 3,
    },
};

/// The function class of `substr`.
pub static SUBSTR_CLASS: SubstringFunctionClass = SubstringFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Substr,
        min_args: 2,
        max_args: 3,
    },
};

/// The function class of `mid`.
pub static MID_CLASS: SubstringFunctionClass = SubstringFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Mid,
        min_args: 2,
        max_args: 3,
    },
};

impl FunctionClass for SubstringFunctionClass {
    // go: substringFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_len = args.len();
        let arg_tps: &[EvalType] = if arg_len == 3 {
            &[ETString, ETInt, ETInt]
        } else {
            &[ETString, ETInt]
        };
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, arg_tps)?;
        let arg_type = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg_type.get_flen());
        set_bin_flag_or_bin_str(&arg_type, tp);
        let binary = is_binary_str(&arg_type);
        let sig = match (arg_len, binary) {
            (3, true) => &builtinSubstring3ArgsSig,
            (3, false) => &builtinSubstring3ArgsUTF8Sig,
            (2, true) => &builtinSubstring2ArgsSig,
            (2, false) => &builtinSubstring2ArgsUTF8Sig,
            _ => {
                return Err(errors::errorf(
                    "SUBSTR invalid arg length, expect 2 or 3 but got: %v",
                    &[Arg::from(arg_len)],
                ));
            }
        };
        Ok(bf.with_sig(sig))
    }
}

/// Computes the 0-based start offset for Go's `SUBSTR(str, pos)` over a sequence of length `len`.
// glue: shared start-offset normalization for builtinSubstring*Sig
#[inline]
fn normalize_substr_pos(pos: i64, len: i64) -> i64 {
    let pos = if pos < 0 {
        pos.wrapping_add(len)
    } else {
        pos.wrapping_sub(1)
    };
    if pos > len || pos < 0 { len } else { pos }
}

/// Appends the Go rune slice `string([]rune(str_val)[start..end])` (or `[start..]` when `end`
/// is `None`) to `out`, matching Go's `[]rune(str)` UTF-8 decoding (invalid bytes map to U+FFFD
/// one byte at a time via `decode_rune`).
// glue: Go []rune(str) slicing helper for builtinSubstring{2,3}ArgsUTF8Sig
fn append_utf8_rune_slice(str_val: &[u8], pos: i64, length: Option<i64>, out: &mut Vec<u8>) {
    if let Ok(s) = std::str::from_utf8(str_val) {
        if s.is_ascii() {
            let total = s.len() as i64;
            let start = normalize_substr_pos(pos, total);
            match length {
                None => out.extend_from_slice(&str_val[start as usize..]),
                Some(len) => {
                    let end = start.wrapping_add(len);
                    if end < start {
                        return;
                    } else if end < total {
                        out.extend_from_slice(&str_val[start as usize..end as usize]);
                    } else {
                        out.extend_from_slice(&str_val[start as usize..]);
                    }
                }
            }
            return;
        }
        let total = s.chars().count() as i64;
        let start = normalize_substr_pos(pos, total);
        let slice_end = match length {
            None => total,
            Some(len) => {
                let end = start.wrapping_add(len);
                if end < start {
                    return;
                } else if end < total {
                    end
                } else {
                    total
                }
            }
        };
        if start >= slice_end {
            return;
        }
        let start_idx = start as usize;
        let end_idx = slice_end as usize;
        let mut byte_start = s.len();
        let mut byte_end = s.len();
        for (i, (b, _)) in s.char_indices().enumerate() {
            if i == start_idx {
                byte_start = b;
            }
            if i == end_idx {
                byte_end = b;
                break;
            }
        }
        out.extend_from_slice(&s.as_bytes()[byte_start..byte_end]);
        return;
    }

    // Invalid UTF-8: match Go's `[]rune(str)` via `utf8.DecodeRuneInString`.
    let mut runes = Vec::with_capacity(str_val.len());
    let mut rem = str_val;
    while !rem.is_empty() {
        let (ch, width) = decode_rune(rem);
        runes.push(ch);
        rem = &rem[width..];
    }
    let total = runes.len() as i64;
    let start = normalize_substr_pos(pos, total);
    let slice_end = match length {
        None => total,
        Some(len) => {
            let end = start.wrapping_add(len);
            if end < start {
                return;
            } else if end < total {
                end
            } else {
                total
            }
        }
    };
    let mut buf = [0u8; 4];
    for &ch in &runes[start as usize..slice_end as usize] {
        out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
    }
}

/// evalString evals `SUBSTR(str, pos)` on a binary string (byte-indexed).
// go: builtinSubstring2ArgsSig.evalString L1
// go: builtinSubstring2ArgsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinSubstring2ArgsSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinSubstring2ArgsSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn substring_2_args(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    pos: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let length = str_val.len() as i64;
    let pos = normalize_substr_pos(pos, length);
    out.extend_from_slice(&str_val[pos as usize..]);
    Ok(Some(()))
}

/// `builtinSubstring2ArgsSig` (go-tipb `ScalarFuncSig_Substring2Args` = 7055).
pub static builtinSubstring2ArgsSig: SigDesc = SigDesc {
    name: "builtinSubstring2ArgsSig",
    pb_code: 7055,
    vectorized: true,
    drivers: SUBSTRING_2_ARGS,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// evalString evals `SUBSTR(str, pos)` on a non-binary string (UTF-8 rune-indexed).
// go: builtinSubstring2ArgsUTF8Sig.evalString L1
// go: builtinSubstring2ArgsUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinSubstring2ArgsUTF8Sig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinSubstring2ArgsUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn substring_2_args_utf8(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    pos: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    append_utf8_rune_slice(str_val, pos, None, out);
    Ok(Some(()))
}

/// `builtinSubstring2ArgsUTF8Sig` (go-tipb `ScalarFuncSig_Substring2ArgsUTF8` = 7053).
pub static builtinSubstring2ArgsUTF8Sig: SigDesc = SigDesc {
    name: "builtinSubstring2ArgsUTF8Sig",
    pb_code: 7053,
    vectorized: true,
    drivers: SUBSTRING_2_ARGS_UTF8,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// evalString evals `SUBSTR(str, pos, len)` on a binary string (byte-indexed).
// go: builtinSubstring3ArgsSig.evalString L1
// go: builtinSubstring3ArgsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinSubstring3ArgsSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinSubstring3ArgsSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn substring_3_args(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    pos: i64,
    length: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let byte_len = str_val.len() as i64;
    let pos = normalize_substr_pos(pos, byte_len);
    let end = pos.wrapping_add(length);
    if end < pos {
        return Ok(Some(()));
    } else if end < byte_len {
        out.extend_from_slice(&str_val[pos as usize..end as usize]);
        return Ok(Some(()));
    }
    out.extend_from_slice(&str_val[pos as usize..]);
    Ok(Some(()))
}

/// `builtinSubstring3ArgsSig` (go-tipb `ScalarFuncSig_Substring3Args` = 7056).
pub static builtinSubstring3ArgsSig: SigDesc = SigDesc {
    name: "builtinSubstring3ArgsSig",
    pb_code: 7056,
    vectorized: true,
    drivers: SUBSTRING_3_ARGS,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// evalString evals `SUBSTR(str, pos, len)` on a non-binary string (UTF-8 rune-indexed).
// go: builtinSubstring3ArgsUTF8Sig.evalString L1
// go: builtinSubstring3ArgsUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinSubstring3ArgsUTF8Sig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinSubstring3ArgsUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn substring_3_args_utf8(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    pos: i64,
    length: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    append_utf8_rune_slice(str_val, pos, Some(length), out);
    Ok(Some(()))
}

/// `builtinSubstring3ArgsUTF8Sig` (go-tipb `ScalarFuncSig_Substring3ArgsUTF8` = 7054).
pub static builtinSubstring3ArgsUTF8Sig: SigDesc = SigDesc {
    name: "builtinSubstring3ArgsUTF8Sig",
    pb_code: 7054,
    vectorized: true,
    drivers: SUBSTRING_3_ARGS_UTF8,
    args_fallback: crate::eval::ArgsFallback::None,
};

// ---------------------------------------------------------------------------
// STR2: LENGTH / OCTET_LENGTH, BIT_LENGTH, CHAR_LENGTH / CHARACTER_LENGTH, HEX, UNHEX
// ---------------------------------------------------------------------------

/// Counts Go runes (`len([]rune(val))`): valid UTF-8 code points plus 1 per invalid byte
/// via `decode_rune` (matching Go `unicode/utf8.DecodeRuneInString`).
// glue: Go []rune(val) length helper for builtinCharLengthUTF8Sig
#[inline]
fn go_rune_count(bytes: &[u8]) -> i64 {
    if let Ok(s) = std::str::from_utf8(bytes) {
        return s.chars().count() as i64;
    }
    let mut rest = bytes;
    let mut n: i64 = 0;
    while !rest.is_empty() {
        let (_, size) = decode_rune(rest);
        rest = &rest[size..];
        n += 1;
    }
    n
}

/// `lengthFunctionClass`.
#[derive(Debug)]
pub struct LengthFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `length`.
pub static LENGTH_CLASS: LengthFunctionClass = LengthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Length,
        min_args: 1,
        max_args: 1,
    },
};

/// The function class of `octet_length`.
pub static OCTET_LENGTH_CLASS: LengthFunctionClass = LengthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::OctetLength,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for LengthFunctionClass {
    // go: lengthFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(10);
        Ok(bf.with_sig(&builtinLengthSig))
    }
}

/// `evalInt` evaluates `LENGTH(str)` / `OCTET_LENGTH(str)` in bytes.
// go: builtinLengthSig.evalInt L1
// go: builtinLengthSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLengthSig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinLengthSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn length_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
) -> Result<Option<i64>, Error> {
    Ok(Some(val.len() as i64))
}

/// `builtinLengthSig` (go-tipb `ScalarFuncSig_Length` = 7029).
pub static builtinLengthSig: SigDesc = SigDesc {
    name: "builtinLengthSig",
    pb_code: 7029,
    vectorized: true,
    drivers: LENGTH_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `bitLengthFunctionClass`.
#[derive(Debug)]
pub struct BitLengthFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `bit_length`.
pub static BIT_LENGTH_CLASS: BitLengthFunctionClass = BitLengthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::BitLength,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for BitLengthFunctionClass {
    // go: bitLengthFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(10);
        Ok(bf.with_sig(&builtinBitLengthSig))
    }
}

/// `evalInt` evaluates `BIT_LENGTH(str)` (`len(val) * 8`).
// go: builtinBitLengthSig.evalInt L1
// go: builtinBitLengthSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinBitLengthSig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinBitLengthSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn bit_length_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
) -> Result<Option<i64>, Error> {
    Ok(Some((val.len() as i64).wrapping_mul(8)))
}

/// `builtinBitLengthSig` (go-tipb `ScalarFuncSig_BitLength` = 7001).
pub static builtinBitLengthSig: SigDesc = SigDesc {
    name: "builtinBitLengthSig",
    pb_code: 7001,
    vectorized: true,
    drivers: BIT_LENGTH_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `charLengthFunctionClass`.
#[derive(Debug)]
pub struct CharLengthFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `char_length`.
pub static CHAR_LENGTH_CLASS: CharLengthFunctionClass = CharLengthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::CharLength,
        min_args: 1,
        max_args: 1,
    },
};

/// The function class of `character_length`.
pub static CHARACTER_LENGTH_CLASS: CharLengthFunctionClass = CharLengthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::CharacterLength,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for CharLengthFunctionClass {
    // go: charLengthFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETString])?;
        if is_binary_str(&bf.args[0].get_type(&*ctx.get_eval_ctx())) {
            Ok(bf.with_sig(&builtinCharLengthBinarySig))
        } else {
            Ok(bf.with_sig(&builtinCharLengthUTF8Sig))
        }
    }
}

/// `evalInt` evaluates `CHAR_LENGTH(str)` for binary string types (byte count).
// go: builtinCharLengthBinarySig.evalInt L1
// go: builtinCharLengthBinarySig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCharLengthBinarySig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinCharLengthBinarySig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn char_length_binary_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
) -> Result<Option<i64>, Error> {
    Ok(Some(val.len() as i64))
}

/// `builtinCharLengthBinarySig` (go-tipb `ScalarFuncSig_CharLength` = 7065).
pub static builtinCharLengthBinarySig: SigDesc = SigDesc {
    name: "builtinCharLengthBinarySig",
    pb_code: 7065,
    vectorized: true,
    drivers: CHAR_LENGTH_BINARY_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `evalInt` evaluates `CHAR_LENGTH(str)` for non-binary string types (Go rune count).
// go: builtinCharLengthUTF8Sig.evalInt L1
// go: builtinCharLengthUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCharLengthUTF8Sig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinCharLengthUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn char_length_utf8_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
) -> Result<Option<i64>, Error> {
    Ok(Some(go_rune_count(val)))
}

/// `builtinCharLengthUTF8Sig` (go-tipb `ScalarFuncSig_CharLengthUTF8` = 7005).
pub static builtinCharLengthUTF8Sig: SigDesc = SigDesc {
    name: "builtinCharLengthUTF8Sig",
    pb_code: 7005,
    vectorized: true,
    drivers: CHAR_LENGTH_UTF8_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `hexFunctionClass`.
#[derive(Debug)]
pub struct HexFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `hex`.
pub static HEX_CLASS: HexFunctionClass = HexFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Hex,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for HexFunctionClass {
    // go: hexFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tp = args[0].get_type(&*ctx.get_eval_ctx()).eval_type();
        match arg_tp {
            ETString | ETDatetime | ETTimestamp | ETDuration | ETJson => {
                let mut bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETString,
                    &[ETString],
                )?;
                let arg_len = bf.args[0].get_type(&*ctx.get_eval_ctx()).get_flen();
                let tp = Arc::make_mut(&mut bf.tp);
                tp.set_flen(UnspecifiedLength);
                // Use UTF8MB4 as default.
                if arg_len != UnspecifiedLength {
                    tp.set_flen(arg_len.wrapping_mul(4).wrapping_mul(2));
                }
                Ok(bf.with_sig(&builtinHexStrArgSig))
            }
            ETInt | ETReal | ETDecimal => {
                let mut bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETString,
                    &[ETInt],
                )?;
                let arg_len = bf.args[0].get_type(&*ctx.get_eval_ctx()).get_flen();
                let (chs, coll) = ctx.get_charset_info();
                let tp = Arc::make_mut(&mut bf.tp);
                tp.set_flen(UnspecifiedLength);
                if arg_len != UnspecifiedLength {
                    tp.set_flen(arg_len.wrapping_mul(2));
                }
                tp.set_charset(&chs);
                tp.set_collate(&coll);
                Ok(bf.with_sig(&builtinHexIntArgSig))
            }
            _ => Err(errors::errorf(
                "Hex invalid args, need int or string but get %s",
                &[Arg::from("*types.FieldType")],
            )),
        }
    }
}

/// Uppercase hexadecimal digits.
// glue: lookup table for HEX encoding
const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

/// `evalString` evaluates `HEX(str)` as uppercase hexadecimal bytes.
// go: builtinHexStrArgSig.evalString L1
// go: builtinHexStrArgSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinHexStrArgSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinHexStrArgSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn hex_str_arg_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.reserve(val.len() * 2);
    for &b in val {
        out.push(HEX_UPPER[(b >> 4) as usize]);
        out.push(HEX_UPPER[(b & 0x0f) as usize]);
    }
    Ok(Some(()))
}

/// `builtinHexStrArgSig` (go-tipb `ScalarFuncSig_HexStrArg` = 7021).
pub static builtinHexStrArgSig: SigDesc = SigDesc {
    name: "builtinHexStrArgSig",
    pb_code: 7021,
    vectorized: true,
    drivers: HEX_STR_ARG_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `evalString` evaluates `HEX(N)` as uppercase unsigned 64-bit hex (`%X`).
// go: builtinHexIntArgSig.evalString L1
// go: builtinHexIntArgSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinHexIntArgSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinHexIntArgSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn hex_int_arg_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    x: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let mut u = x as u64;
    if u == 0 {
        out.push(b'0');
        return Ok(Some(()));
    }
    let mut buf = [0u8; 16];
    let mut i = 16;
    while u != 0 {
        i -= 1;
        buf[i] = HEX_UPPER[(u & 0x0f) as usize];
        u >>= 4;
    }
    out.extend_from_slice(&buf[i..]);
    Ok(Some(()))
}

/// `builtinHexIntArgSig` (go-tipb `ScalarFuncSig_HexIntArg` = 7020).
pub static builtinHexIntArgSig: SigDesc = SigDesc {
    name: "builtinHexIntArgSig",
    pb_code: 7020,
    vectorized: true,
    drivers: HEX_INT_ARG_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `unhexFunctionClass`.
#[derive(Debug)]
pub struct UnhexFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `unhex`.
pub static UNHEX_CLASS: UnhexFunctionClass = UnhexFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Unhex,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for UnhexFunctionClass {
    // go: unhexFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_type = args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let arg_flen = arg_type.get_flen();
        let mut ret_flen = match arg_type.eval_type() {
            ETString | ETDatetime | ETTimestamp | ETDuration | ETJson => {
                // Use UTF8MB4 as default charset, so there're (flen * 4 + 1) / 2 byte-pairs.
                arg_flen.wrapping_mul(4).wrapping_add(1) / 2
            }
            ETInt | ETReal | ETDecimal => {
                // For number value, there're (flen + 1) / 2 byte-pairs.
                arg_flen.wrapping_add(1) / 2
            }
            _ => {
                return Err(errors::errorf(
                    "Unhex invalid args, need int or string but get %s",
                    &[Arg::from(arg_type.to_string())],
                ));
            }
        };
        if arg_flen == UnspecifiedLength {
            ret_flen = UnspecifiedLength;
        }
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(ret_flen);
        set_bin_chs_cln_flag(tp);
        Ok(bf.with_sig(&builtinUnHexSig))
    }
}

/// Decodes a single ASCII hex nibble, returning `None` for non-hex bytes.
// glue: nibble decoder for builtinUnHexSig
#[inline]
fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// `evalString` evaluates `UNHEX(str)`, prepending `'0'` on odd length and returning NULL on invalid hex.
// go: builtinUnHexSig.evalString L1
// go: builtinUnHexSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinUnHexSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinUnHexSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn unhex_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let start_len = out.len();
    out.reserve(val.len().div_ceil(2));
    let mut i = 0;
    if !val.len().is_multiple_of(2) {
        let Some(lo) = decode_hex_nibble(val[0]) else {
            return Ok(None);
        };
        out.push(lo);
        i = 1;
    }
    while i < val.len() {
        let (Some(hi), Some(lo)) = (decode_hex_nibble(val[i]), decode_hex_nibble(val[i + 1]))
        else {
            out.truncate(start_len);
            return Ok(None);
        };
        out.push((hi << 4) | lo);
        i += 2;
    }
    Ok(Some(()))
}

/// `builtinUnHexSig` (go-tipb `ScalarFuncSig_UnHex` = 7062).
pub static builtinUnHexSig: SigDesc = SigDesc {
    name: "builtinUnHexSig",
    pb_code: 7062,
    vectorized: true,
    drivers: UNHEX_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

// ---------------------------------------------------------------------------
// STR3a: LOWER / LCASE, UPPER / UCASE
// ---------------------------------------------------------------------------

/// `lowerFunctionClass`.
#[derive(Debug)]
pub struct LowerFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `lower`.
pub static LOWER_CLASS: LowerFunctionClass = LowerFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Lower,
        min_args: 1,
        max_args: 1,
    },
};

/// The function class of `lcase`.
pub static LCASE_CLASS: LowerFunctionClass = LowerFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Lcase,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for LowerFunctionClass {
    // go: lowerFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let arg_tp = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg_tp.get_flen());
        set_bin_flag_or_bin_str(&arg_tp, tp);
        if is_binary_str(&arg_tp) {
            Ok(bf.with_sig(&builtinLowerSig))
        } else {
            Ok(bf.with_sig(&builtinLowerUTF8Sig))
        }
    }
}

/// `evalString` evaluates `LOWER(str)` for non-binary strings using `args[0]`'s charset encoding.
// go: builtinLowerUTF8Sig.evalString L1
// go: builtinLowerUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLowerUTF8Sig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinLowerUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn lower_utf8_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let enc = tidb_parser::gocharset::encoding::find_encoding(f.arg_type(0).get_charset());
    out.extend_from_slice(&enc.to_lower(val));
    Ok(Some(()))
}

/// `builtinLowerUTF8Sig` (go-tipb `ScalarFuncSig_LowerUTF8` = 7066).
pub static builtinLowerUTF8Sig: SigDesc = SigDesc {
    name: "builtinLowerUTF8Sig",
    pb_code: 7066,
    vectorized: true,
    drivers: LOWER_UTF8_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `evalString` evaluates `LOWER(str)` for binary strings (returns bytes unchanged).
// go: builtinLowerSig.evalString L1
// go: builtinLowerSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLowerSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinLowerSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn lower_bin_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(val);
    Ok(Some(()))
}

/// `builtinLowerSig` (go-tipb `ScalarFuncSig_Lower` = 7034).
pub static builtinLowerSig: SigDesc = SigDesc {
    name: "builtinLowerSig",
    pb_code: 7034,
    vectorized: true,
    drivers: LOWER_BIN_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `upperFunctionClass`.
#[derive(Debug)]
pub struct UpperFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `upper`.
pub static UPPER_CLASS: UpperFunctionClass = UpperFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Upper,
        min_args: 1,
        max_args: 1,
    },
};

/// The function class of `ucase`.
pub static UCASE_CLASS: UpperFunctionClass = UpperFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Ucase,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for UpperFunctionClass {
    // go: upperFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let arg_tp = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg_tp.get_flen());
        set_bin_flag_or_bin_str(&arg_tp, tp);
        if is_binary_str(&arg_tp) {
            Ok(bf.with_sig(&builtinUpperSig))
        } else {
            Ok(bf.with_sig(&builtinUpperUTF8Sig))
        }
    }
}

/// `evalString` evaluates `UPPER(str)` for non-binary strings using `args[0]`'s charset encoding.
// go: builtinUpperUTF8Sig.evalString L1
// go: builtinUpperUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinUpperUTF8Sig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinUpperUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn upper_utf8_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let enc = tidb_parser::gocharset::encoding::find_encoding(f.arg_type(0).get_charset());
    out.extend_from_slice(&enc.to_upper(val));
    Ok(Some(()))
}

/// `builtinUpperUTF8Sig` (go-tipb `ScalarFuncSig_UpperUTF8` = 7063).
pub static builtinUpperUTF8Sig: SigDesc = SigDesc {
    name: "builtinUpperUTF8Sig",
    pb_code: 7063,
    vectorized: true,
    drivers: UPPER_UTF8_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `evalString` evaluates `UPPER(str)` for binary strings (returns bytes unchanged).
// go: builtinUpperSig.evalString L1
// go: builtinUpperSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinUpperSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinUpperSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn upper_bin_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(val);
    Ok(Some(()))
}

/// `builtinUpperSig` (go-tipb `ScalarFuncSig_Upper` = 7064).
pub static builtinUpperSig: SigDesc = SigDesc {
    name: "builtinUpperSig",
    pb_code: 7064,
    vectorized: true,
    drivers: UPPER_BIN_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

// ---------------------------------------------------------------------------
// STR3b: LOCATE / POSITION, INSTR
// ---------------------------------------------------------------------------

/// Returns `string([]rune(bytes)[start..])` matching Go's UTF-8 rune decoding (each invalid
/// byte decodes to U+FFFD).
// glue: Go []rune(str)[pos:] helper for builtinLocate3ArgsUTF8Sig
fn go_rune_slice_from(bytes: &[u8], start: usize) -> Vec<u8> {
    if let Ok(s) = std::str::from_utf8(bytes) {
        let byte_off = s.char_indices().nth(start).map_or(bytes.len(), |(i, _)| i);
        return bytes[byte_off..].to_vec();
    }
    let mut rest = bytes;
    let mut skipped = 0usize;
    while skipped < start && !rest.is_empty() {
        let (_, size) = decode_rune(rest);
        rest = &rest[size..];
        skipped += 1;
    }
    let mut out = Vec::with_capacity(rest.len());
    let mut buf = [0u8; 4];
    while !rest.is_empty() {
        let (r, size) = decode_rune(rest);
        out.extend_from_slice(r.encode_utf8(&mut buf).as_bytes());
        rest = &rest[size..];
    }
    out
}

/// `locateFunctionClass`.
#[derive(Debug)]
pub struct LocateFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `locate`.
pub static LOCATE_CLASS: LocateFunctionClass = LocateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Locate,
        min_args: 2,
        max_args: 3,
    },
};

/// The function class of `position` (2-arg alias of `locate`).
pub static POSITION_CLASS: LocateFunctionClass = LocateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Position,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for LocateFunctionClass {
    // go: locateFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let has_start_pos = args.len() == 3;
        let arg_tps: &[EvalType] = if has_start_pos {
            &[ETString, ETString, ETInt]
        } else {
            &[ETString, ETString]
        };
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, arg_tps)?;
        // Locate is multibyte safe.
        let use_binary = bf.collation_info.collation == tidb_parser::gocharset::CollationBin;
        let sig = match (has_start_pos, use_binary) {
            (true, true) => &builtinLocate3ArgsSig,
            (true, false) => &builtinLocate3ArgsUTF8Sig,
            (false, true) => &builtinLocate2ArgsSig,
            (false, false) => &builtinLocate2ArgsUTF8Sig,
        };
        Ok(bf.with_sig(sig))
    }
}

/// `evalInt` evaluates `LOCATE(substr, str)` for binary collation (byte-indexed).
// go: builtinLocate2ArgsSig.evalInt L1
// go: builtinLocate2ArgsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLocate2ArgsSig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinLocate2ArgsSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn locate_2_args_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    sub_str: &[u8],
    str_val: &[u8],
) -> Result<Option<i64>, Error> {
    if sub_str.is_empty() {
        return Ok(Some(1));
    }
    let ret = match crate::util::find_bytes(str_val, sub_str) {
        Some(idx) => (idx as i64) + 1,
        None => 0,
    };
    Ok(Some(ret))
}

/// `builtinLocate2ArgsSig` (go-tipb `ScalarFuncSig_Locate2Args` = 7032).
pub static builtinLocate2ArgsSig: SigDesc = SigDesc {
    name: "builtinLocate2ArgsSig",
    pb_code: 7032,
    vectorized: true,
    drivers: LOCATE_2_ARGS_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `evalInt` evaluates `LOCATE(substr, str)` using `locate_string_with_collation`.
/// Uses the collation-aware path in both row and vectorized modes (R67 / #970).
// go: builtinLocate2ArgsUTF8Sig.evalInt L1
// go: builtinLocate2ArgsUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLocate2ArgsUTF8Sig.vecEvalInt L2 (unified collation-aware driver, R67 / #970)
// go: builtinLocate2ArgsUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn locate_2_args_utf8_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    sub_str: &[u8],
    str_val: &[u8],
) -> Result<Option<i64>, Error> {
    if go_rune_count(sub_str) == 0 {
        return Ok(Some(1));
    }
    Ok(Some(crate::util::locate_string_with_collation(
        str_val,
        sub_str,
        &f.collation_info.collation,
    )))
}

/// `builtinLocate2ArgsUTF8Sig` (go-tipb `ScalarFuncSig_Locate2ArgsUTF8` = 7030).
pub static builtinLocate2ArgsUTF8Sig: SigDesc = SigDesc {
    name: "builtinLocate2ArgsUTF8Sig",
    pb_code: 7030,
    vectorized: true,
    drivers: LOCATE_2_ARGS_UTF8_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `evalInt` evaluates `LOCATE(substr, str, pos)` for binary collation (byte-indexed).
// go: builtinLocate3ArgsSig.evalInt L1
// go: builtinLocate3ArgsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLocate3ArgsSig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinLocate3ArgsSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn locate_3_args_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    sub_str: &[u8],
    str_val: &[u8],
    pos: i64,
) -> Result<Option<i64>, Error> {
    let pos = pos.wrapping_sub(1);
    let sub_len = sub_str.len() as i64;
    let str_len = str_val.len() as i64;
    if pos < 0 || pos > str_len - sub_len {
        return Ok(Some(0));
    } else if sub_len == 0 {
        return Ok(Some(pos + 1));
    }
    let slice = &str_val[pos as usize..];
    let ret = match crate::util::find_bytes(slice, sub_str) {
        Some(idx) => pos + (idx as i64) + 1,
        None => 0,
    };
    Ok(Some(ret))
}

/// `builtinLocate3ArgsSig` (go-tipb `ScalarFuncSig_Locate3Args` = 7033).
pub static builtinLocate3ArgsSig: SigDesc = SigDesc {
    name: "builtinLocate3ArgsSig",
    pb_code: 7033,
    vectorized: true,
    drivers: LOCATE_3_ARGS_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `evalInt` evaluates `LOCATE(substr, str, pos)` using `locate_string_with_collation`.
/// Uses the collation-aware path in both row and vectorized modes (R67 / #970).
// go: builtinLocate3ArgsUTF8Sig.evalInt L1
// go: builtinLocate3ArgsUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLocate3ArgsUTF8Sig.vecEvalInt L2 (unified collation-aware driver, R67 / #970)
// go: builtinLocate3ArgsUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn locate_3_args_utf8_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    sub_str: &[u8],
    str_val: &[u8],
    pos: i64,
) -> Result<Option<i64>, Error> {
    let coll = f.collation_info.collation.as_str();
    let (sub_owned, str_owned);
    let (sub_bytes, str_bytes) = if tidb_types::collate::is_ci_collation(coll) {
        sub_owned = tidb_parser::gocharset::encoding::Encoding::UTF8.to_lower(sub_str);
        str_owned = tidb_parser::gocharset::encoding::Encoding::UTF8.to_lower(str_val);
        (sub_owned.as_slice(), str_owned.as_slice())
    } else {
        (sub_str, str_val)
    };
    let pos = pos.wrapping_sub(1);
    let sub_len = go_rune_count(sub_bytes);
    let str_len = go_rune_count(str_bytes);
    if pos < 0 || pos > str_len - sub_len {
        return Ok(Some(0));
    } else if sub_len == 0 {
        return Ok(Some(pos + 1));
    }
    let slice = go_rune_slice_from(str_bytes, pos as usize);
    let idx = crate::util::locate_string_with_collation(&slice, sub_bytes, coll);
    if idx != 0 {
        Ok(Some(pos + idx))
    } else {
        Ok(Some(0))
    }
}

/// `builtinLocate3ArgsUTF8Sig` (go-tipb `ScalarFuncSig_Locate3ArgsUTF8` = 7031).
pub static builtinLocate3ArgsUTF8Sig: SigDesc = SigDesc {
    name: "builtinLocate3ArgsUTF8Sig",
    pb_code: 7031,
    vectorized: true,
    drivers: LOCATE_3_ARGS_UTF8_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `instrFunctionClass`.
#[derive(Debug)]
pub struct InstrFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `instr`.
pub static INSTR_CLASS: InstrFunctionClass = InstrFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Instr,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for InstrFunctionClass {
    // go: instrFunctionClass.getFunction L1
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
            ETInt,
            &[ETString, ETString],
        )?;
        Arc::make_mut(&mut bf.tp).set_flen(11);
        if bf.collation_info.collation == tidb_parser::gocharset::CollationBin {
            Ok(bf.with_sig(&builtinInstrSig))
        } else {
            Ok(bf.with_sig(&builtinInstrUTF8Sig))
        }
    }
}

/// `evalInt` evaluates `INSTR(str, substr)` for non-binary collations.
// go: builtinInstrUTF8Sig.evalInt L1
// go: builtinInstrUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinInstrUTF8Sig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinInstrUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn instr_utf8_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    str_val: &[u8],
    sub_str: &[u8],
) -> Result<Option<i64>, Error> {
    let (str_owned, sub_owned);
    let (str_bytes, sub_bytes) =
        if tidb_types::collate::is_ci_collation(&f.collation_info.collation) {
            str_owned = tidb_parser::gocharset::encoding::Encoding::UTF8.to_lower(str_val);
            sub_owned = tidb_parser::gocharset::encoding::Encoding::UTF8.to_lower(sub_str);
            (str_owned.as_slice(), sub_owned.as_slice())
        } else {
            (str_val, sub_str)
        };
    let Some(idx) = crate::util::find_bytes(str_bytes, sub_bytes) else {
        return Ok(Some(0));
    };
    Ok(Some(go_rune_count(&str_bytes[..idx]) + 1))
}

/// `builtinInstrUTF8Sig` (go-tipb `ScalarFuncSig_InstrUTF8` = 7024).
pub static builtinInstrUTF8Sig: SigDesc = SigDesc {
    name: "builtinInstrUTF8Sig",
    pb_code: 7024,
    vectorized: true,
    drivers: INSTR_UTF8_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `evalInt` evaluates `INSTR(str, substr)` for binary collation (byte-indexed).
// go: builtinInstrSig.evalInt L1
// go: builtinInstrSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinInstrSig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinInstrSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn instr_bin_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    sub_str: &[u8],
) -> Result<Option<i64>, Error> {
    let Some(idx) = crate::util::find_bytes(str_val, sub_str) else {
        return Ok(Some(0));
    };
    Ok(Some((idx as i64) + 1))
}

/// `builtinInstrSig` (go-tipb `ScalarFuncSig_Instr` = 7025).
pub static builtinInstrSig: SigDesc = SigDesc {
    name: "builtinInstrSig",
    pb_code: 7025,
    vectorized: true,
    drivers: INSTR_BIN_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

// ---------------------------------------------------------------------------
// STR4a: FROM_BASE64, TO_BASE64, QUOTE, REVERSE, LEFT, RIGHT, TRIM, LTRIM, RTRIM
// ---------------------------------------------------------------------------

/// `reverseBytes` reverses a byte slice in place and appends it to `out`.
// go: reverseBytes L1
fn reverse_bytes(origin: &[u8], out: &mut Vec<u8>) {
    out.extend(origin.iter().rev().copied());
}

/// `reverseRunes` reverses a UTF-8 rune sequence (matching Go's `[]rune(str)` for invalid UTF-8)
/// and appends the UTF-8 encoded result to `out`.
// go: reverseRunes L1
fn reverse_runes(origin: &[u8], out: &mut Vec<u8>) {
    if let Ok(s) = std::str::from_utf8(origin) {
        if s.is_ascii() {
            out.extend(origin.iter().rev().copied());
            return;
        }
        let mut buf = [0u8; 4];
        for ch in s.chars().rev() {
            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
        }
        return;
    }
    let mut runes = Vec::with_capacity(origin.len());
    let mut rem = origin;
    while !rem.is_empty() {
        let (ch, width) = decode_rune(rem);
        runes.push(ch);
        rem = &rem[width..];
    }
    let mut buf = [0u8; 4];
    for &ch in runes.iter().rev() {
        out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
    }
}

/// `leftFunctionClass`.
#[derive(Debug)]
pub struct LeftFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `left`.
pub static LEFT_CLASS: LeftFunctionClass = LeftFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Left,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for LeftFunctionClass {
    // go: leftFunctionClass.getFunction L1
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
            &[ETString, ETInt],
        )?;
        let arg_type = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg_type.get_flen());
        set_bin_flag_or_bin_str(&arg_type, tp);
        let sig = if is_binary_str(&arg_type) {
            &builtinLeftSig
        } else {
            &builtinLeftUTF8Sig
        };
        Ok(bf.with_sig(sig))
    }
}

/// evalString evals `LEFT(str, len)` on a binary string (byte-indexed).
// go: builtinLeftSig.evalString L1
// go: builtinLeftSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLeftSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinLeftSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn left(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    left: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let left_len = left.clamp(0, str_val.len() as i64) as usize;
    out.extend_from_slice(&str_val[..left_len]);
    Ok(Some(()))
}

/// `builtinLeftSig` (go-tipb `ScalarFuncSig_Left` = 7028).
pub static builtinLeftSig: SigDesc = SigDesc {
    name: "builtinLeftSig",
    pb_code: 7028,
    vectorized: true,
    drivers: LEFT,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// evalString evals `LEFT(str, len)` on a non-binary string (UTF-8 rune-indexed).
// go: builtinLeftUTF8Sig.evalString L1
// go: builtinLeftUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLeftUTF8Sig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinLeftUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn left_utf8(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    left: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if left <= 0 {
        return Ok(Some(()));
    }
    let left_len = left as usize;
    if let Ok(s) = std::str::from_utf8(str_val) {
        if s.is_ascii() {
            let take = left_len.min(str_val.len());
            out.extend_from_slice(&str_val[..take]);
            return Ok(Some(()));
        }
        let byte_end = s
            .char_indices()
            .nth(left_len)
            .map_or(str_val.len(), |(idx, _)| idx);
        out.extend_from_slice(&str_val[..byte_end]);
        return Ok(Some(()));
    }
    let mut rem = str_val;
    let mut count = 0;
    let mut buf = [0u8; 4];
    while !rem.is_empty() && count < left_len {
        let (ch, width) = decode_rune(rem);
        out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
        rem = &rem[width..];
        count += 1;
    }
    Ok(Some(()))
}

/// `builtinLeftUTF8Sig` (go-tipb `ScalarFuncSig_LeftUTF8` = 7027).
pub static builtinLeftUTF8Sig: SigDesc = SigDesc {
    name: "builtinLeftUTF8Sig",
    pb_code: 7027,
    vectorized: true,
    drivers: LEFT_UTF8,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `rightFunctionClass`.
#[derive(Debug)]
pub struct RightFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `right`.
pub static RIGHT_CLASS: RightFunctionClass = RightFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Right,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for RightFunctionClass {
    // go: rightFunctionClass.getFunction L1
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
            &[ETString, ETInt],
        )?;
        let arg_type = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg_type.get_flen());
        set_bin_flag_or_bin_str(&arg_type, tp);
        let sig = if is_binary_str(&arg_type) {
            &builtinRightSig
        } else {
            &builtinRightUTF8Sig
        };
        Ok(bf.with_sig(sig))
    }
}

/// evalString evals `RIGHT(str, len)` on a binary string (byte-indexed).
// go: builtinRightSig.evalString L1
// go: builtinRightSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinRightSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinRightSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn right(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    right: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let str_len = str_val.len();
    let right_len = right.clamp(0, str_len as i64) as usize;
    out.extend_from_slice(&str_val[str_len - right_len..]);
    Ok(Some(()))
}

/// `builtinRightSig` (go-tipb `ScalarFuncSig_Right` = 7048).
pub static builtinRightSig: SigDesc = SigDesc {
    name: "builtinRightSig",
    pb_code: 7048,
    vectorized: true,
    drivers: RIGHT,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// evalString evals `RIGHT(str, len)` on a non-binary string (UTF-8 rune-indexed).
// go: builtinRightUTF8Sig.evalString L1
// go: builtinRightUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinRightUTF8Sig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinRightUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn right_utf8(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    right: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if right <= 0 {
        return Ok(Some(()));
    }
    let right_len = right as usize;
    if let Ok(s) = std::str::from_utf8(str_val) {
        if s.is_ascii() {
            let take = right_len.min(str_val.len());
            out.extend_from_slice(&str_val[str_val.len() - take..]);
            return Ok(Some(()));
        }
        let total = s.chars().count();
        let take = right_len.min(total);
        let skip = total - take;
        let byte_start = if skip == 0 {
            0
        } else {
            s.char_indices()
                .nth(skip)
                .map_or(str_val.len(), |(idx, _)| idx)
        };
        out.extend_from_slice(&str_val[byte_start..]);
        return Ok(Some(()));
    }
    let mut runes = Vec::with_capacity(str_val.len());
    let mut rem = str_val;
    while !rem.is_empty() {
        let (ch, width) = decode_rune(rem);
        runes.push(ch);
        rem = &rem[width..];
    }
    let take = right_len.min(runes.len());
    let mut buf = [0u8; 4];
    for &ch in &runes[runes.len() - take..] {
        out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
    }
    Ok(Some(()))
}

/// `builtinRightUTF8Sig` (go-tipb `ScalarFuncSig_RightUTF8` = 7047).
pub static builtinRightUTF8Sig: SigDesc = SigDesc {
    name: "builtinRightUTF8Sig",
    pb_code: 7047,
    vectorized: true,
    drivers: RIGHT_UTF8,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `reverseFunctionClass`.
#[derive(Debug)]
pub struct ReverseFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `reverse`.
pub static REVERSE_CLASS: ReverseFunctionClass = ReverseFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Reverse,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for ReverseFunctionClass {
    // go: reverseFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let arg_tp = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg_tp.get_flen());
        add_bin_flag(tp);
        let sig = if is_binary_str(&arg_tp) || is_type_bit(&arg_tp) {
            &builtinReverseSig
        } else {
            &builtinReverseUTF8Sig
        };
        Ok(bf.with_sig(sig))
    }
}

/// evalString evals `REVERSE(str)` on a binary/bit string (byte-reversed).
// go: builtinReverseSig.evalString L1
// go: builtinReverseSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinReverseSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinReverseSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn reverse(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    reverse_bytes(str_val, out);
    Ok(Some(()))
}

/// `builtinReverseSig` (go-tipb `ScalarFuncSig_Reverse` = 7046).
pub static builtinReverseSig: SigDesc = SigDesc {
    name: "builtinReverseSig",
    pb_code: 7046,
    vectorized: true,
    drivers: REVERSE,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// evalString evals `REVERSE(str)` on a non-binary string (UTF-8 rune-reversed).
// go: builtinReverseUTF8Sig.evalString L1
// go: builtinReverseUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinReverseUTF8Sig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinReverseUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn reverse_utf8(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    reverse_runes(str_val, out);
    Ok(Some(()))
}

/// `builtinReverseUTF8Sig` (go-tipb `ScalarFuncSig_ReverseUTF8` = 7045).
pub static builtinReverseUTF8Sig: SigDesc = SigDesc {
    name: "builtinReverseUTF8Sig",
    pb_code: 7045,
    vectorized: true,
    drivers: REVERSE_UTF8,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// Strips leading ASCII `' '` bytes (Go `strings.TrimLeft(s, " ")`).
// glue: Go strings.TrimLeft(s, spaceChars) helper
#[inline]
fn trim_left_spaces(mut s: &[u8]) -> &[u8] {
    while let Some(rest) = s.strip_prefix(b" ") {
        s = rest;
    }
    s
}

/// Strips trailing ASCII `' '` bytes (Go `strings.TrimRight(s, " ")`).
// glue: Go strings.TrimRight(s, spaceChars) helper
#[inline]
fn trim_right_spaces(mut s: &[u8]) -> &[u8] {
    while let Some(rest) = s.strip_suffix(b" ") {
        s = rest;
    }
    s
}

/// `trimLeft` repeatedly strips prefix `remstr` from `str_val`.
// go: trimLeft L1
fn trim_left<'a>(mut str_val: &'a [u8], remstr: &[u8]) -> &'a [u8] {
    if remstr.is_empty() {
        return str_val;
    }
    while let Some(rest) = str_val.strip_prefix(remstr) {
        str_val = rest;
    }
    str_val
}

/// `trimRight` repeatedly strips suffix `remstr` from `str_val`.
// go: trimRight L1
fn trim_right<'a>(mut str_val: &'a [u8], remstr: &[u8]) -> &'a [u8] {
    if remstr.is_empty() {
        return str_val;
    }
    while let Some(rest) = str_val.strip_suffix(remstr) {
        str_val = rest;
    }
    str_val
}

/// `trimFunctionClass`.
#[derive(Debug)]
pub struct TrimFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `trim`.
pub static TRIM_CLASS: TrimFunctionClass = TrimFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Trim,
        min_args: 1,
        max_args: 3,
    },
};

impl FunctionClass for TrimFunctionClass {
    // go: trimFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        match args.len() {
            1 => {
                let mut bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETString,
                    &[ETString],
                )?;
                let arg_type = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
                let tp = Arc::make_mut(&mut bf.tp);
                tp.set_flen(arg_type.get_flen());
                set_bin_flag_or_bin_str(&arg_type, tp);
                Ok(bf.with_sig(&builtinTrim1ArgSig))
            }
            2 => {
                let mut bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETString,
                    &[ETString, ETString],
                )?;
                let arg_type = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
                let tp = Arc::make_mut(&mut bf.tp);
                // Go's 2-arg TRIM intentionally does not call bf.tp.SetFlen(argType.GetFlen()).
                set_bin_flag_or_bin_str(&arg_type, tp);
                Ok(bf.with_sig(&builtinTrim2ArgsSig))
            }
            3 => {
                let mut bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETString,
                    &[ETString, ETString, ETInt],
                )?;
                let arg_type = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
                let tp = Arc::make_mut(&mut bf.tp);
                tp.set_flen(arg_type.get_flen());
                set_bin_flag_or_bin_str(&arg_type, tp);
                Ok(bf.with_sig(&builtinTrim3ArgsSig))
            }
            _ => {
                self.base.verify_args(&args)?;
                unreachable!("verify_args enforces 1..=3 args for trim")
            }
        }
    }
}

/// evalString evals `TRIM(str)`.
// go: builtinTrim1ArgSig.evalString L1
// go: builtinTrim1ArgSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTrim1ArgSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinTrim1ArgSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn trim_1_arg(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(trim_right_spaces(trim_left_spaces(str_val)));
    Ok(Some(()))
}

/// `builtinTrim1ArgSig` (go-tipb `ScalarFuncSig_Trim1Arg` = 7059).
pub static builtinTrim1ArgSig: SigDesc = SigDesc {
    name: "builtinTrim1ArgSig",
    pb_code: 7059,
    vectorized: true,
    drivers: TRIM_1_ARG,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// evalString evals `TRIM(str, remstr)`.
// go: builtinTrim2ArgsSig.evalString L1
// go: builtinTrim2ArgsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTrim2ArgsSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinTrim2ArgsSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn trim_2_args(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    remstr: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let trimmed = trim_right(trim_left(str_val, remstr), remstr);
    out.extend_from_slice(trimmed);
    Ok(Some(()))
}

/// `builtinTrim2ArgsSig` (go-tipb `ScalarFuncSig_Trim2Args` = 7060).
pub static builtinTrim2ArgsSig: SigDesc = SigDesc {
    name: "builtinTrim2ArgsSig",
    pb_code: 7060,
    vectorized: true,
    drivers: TRIM_2_ARGS,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// evalString evals `TRIM(str, remstr, direction)`.
// go: builtinTrim3ArgsSig.evalString L1
// go: builtinTrim3ArgsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTrim3ArgsSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinTrim3ArgsSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn trim_3_args(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    remstr: &[u8],
    direction: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    const LEADING: i64 = TrimDirectionType::Leading as i64;
    const TRAILING: i64 = TrimDirectionType::Trailing as i64;
    let trimmed = match direction {
        LEADING => trim_left(str_val, remstr),
        TRAILING => trim_right(str_val, remstr),
        _ => trim_right(trim_left(str_val, remstr), remstr),
    };
    out.extend_from_slice(trimmed);
    Ok(Some(()))
}

/// `builtinTrim3ArgsSig` (go-tipb `ScalarFuncSig_Trim3Args` = 7061).
pub static builtinTrim3ArgsSig: SigDesc = SigDesc {
    name: "builtinTrim3ArgsSig",
    pb_code: 7061,
    vectorized: true,
    drivers: TRIM_3_ARGS,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `lTrimFunctionClass`.
#[derive(Debug)]
pub struct LTrimFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `ltrim`.
pub static LTRIM_CLASS: LTrimFunctionClass = LTrimFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::LTrim,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for LTrimFunctionClass {
    // go: lTrimFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let arg_type = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg_type.get_flen());
        set_bin_flag_or_bin_str(&arg_type, tp);
        Ok(bf.with_sig(&builtinLTrimSig))
    }
}

/// evalString evals `LTRIM(str)`.
// go: builtinLTrimSig.evalString L1
// go: builtinLTrimSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLTrimSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinLTrimSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn ltrim(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(trim_left_spaces(str_val));
    Ok(Some(()))
}

/// `builtinLTrimSig` (go-tipb `ScalarFuncSig_LTrim` = 7026).
pub static builtinLTrimSig: SigDesc = SigDesc {
    name: "builtinLTrimSig",
    pb_code: 7026,
    vectorized: true,
    drivers: LTRIM,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `rTrimFunctionClass`.
#[derive(Debug)]
pub struct RTrimFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `rtrim`.
pub static RTRIM_CLASS: RTrimFunctionClass = RTrimFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::RTrim,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for RTrimFunctionClass {
    // go: rTrimFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let arg_type = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg_type.get_flen());
        set_bin_flag_or_bin_str(&arg_type, tp);
        Ok(bf.with_sig(&builtinRTrimSig))
    }
}

/// evalString evals `RTRIM(str)`.
// go: builtinRTrimSig.evalString L1
// go: builtinRTrimSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinRTrimSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinRTrimSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn rtrim(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(trim_right_spaces(str_val));
    Ok(Some(()))
}

/// `builtinRTrimSig` (go-tipb `ScalarFuncSig_RTrim` = 7042).
pub static builtinRTrimSig: SigDesc = SigDesc {
    name: "builtinRTrimSig",
    pb_code: 7042,
    vectorized: true,
    drivers: RTRIM,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `quoteFunctionClass`.
#[derive(Debug)]
pub struct QuoteFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `quote`.
pub static QUOTE_CLASS: QuoteFunctionClass = QuoteFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Quote,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for QuoteFunctionClass {
    // go: quoteFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let arg_type = bf.args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let tp = Arc::make_mut(&mut bf.tp);
        set_bin_flag_or_bin_str(&arg_type, tp);
        let flen = arg_type.get_flen();
        let new_flen = if flen == UnspecifiedLength {
            UnspecifiedLength
        } else {
            2 * flen + 2
        };
        tp.set_flen(new_flen);
        if tp.get_flen() > mysql::MaxBlobWidth {
            tp.set_flen(mysql::MaxBlobWidth);
        }
        Ok(bf.with_sig(&builtinQuoteSig))
    }
}

/// `Quote` produces a SQL single-quoted string with `\\`, `\'`, `\0`, and `\032` (`\Z`) escaped,
/// iterating over runes (mapping invalid UTF-8 bytes to `U+FFFD` as in Go's `[]rune(str)`).
// go: Quote L1
pub fn quote_into(str_val: &[u8], out: &mut Vec<u8>) {
    out.push(b'\'');
    let mut write_rune = |ch: char| match ch {
        '\\' | '\'' => {
            out.push(b'\\');
            out.push(ch as u8);
        }
        '\0' => out.extend_from_slice(b"\\0"),
        '\x1a' => out.extend_from_slice(b"\\Z"),
        _ => {
            let mut buf = [0u8; 4];
            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
        }
    };
    if let Ok(s) = std::str::from_utf8(str_val) {
        for ch in s.chars() {
            write_rune(ch);
        }
    } else {
        let mut rem = str_val;
        while !rem.is_empty() {
            let (ch, width) = decode_rune(rem);
            write_rune(ch);
            rem = &rem[width..];
        }
    }
    out.push(b'\'');
}

/// evalString evals `QUOTE(str)`. When `str` is NULL, returns `"NULL"` (non-NULL).
// go: builtinQuoteSig.evalString L1
// go: builtinQuoteSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinQuoteSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinQuoteSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String))]
pub fn quote(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(str_val) = args.string(ctx, 0)? else {
        out.extend_from_slice(b"NULL");
        return Ok(Some(()));
    };
    quote_into(&str_val, out);
    Ok(Some(()))
}

/// `builtinQuoteSig` (go-tipb `ScalarFuncSig_Quote` = 7041).
pub static builtinQuoteSig: SigDesc = SigDesc {
    name: "builtinQuoteSig",
    pb_code: 7041,
    vectorized: true,
    drivers: QUOTE,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `fromBase64FunctionClass`.
#[derive(Debug)]
pub struct FromBase64FunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `from_base64`.
pub static FROM_BASE64_CLASS: FromBase64FunctionClass = FromBase64FunctionClass {
    base: BaseFunctionClass {
        func_name: ast::FromBase64,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for FromBase64FunctionClass {
    // go: fromBase64FunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_flen = bf.args[0].get_type(&*eval_ctx).get_flen();
        let tp = Arc::make_mut(&mut bf.tp);
        if arg_flen == UnspecifiedLength {
            tp.set_flen(UnspecifiedLength);
        } else {
            tp.set_flen(arg_flen * 3);
            if tp.get_flen() > mysql::MaxBlobWidth {
                tp.set_flen(mysql::MaxBlobWidth);
            }
        }
        set_bin_chs_cln_flag(tp);
        bf.extra = SigExtra::MaxAllowedPacket {
            max_allowed_packet: eval_ctx.get_max_allowed_packet(),
        };
        Ok(bf.with_sig(&builtinFromBase64Sig))
    }
}

/// `base64NeededDecodedLength` returns the base64 decoded byte length, or `-1` on overflow.
// go: base64NeededDecodedLength L1
fn base64_needed_decoded_length(n: isize) -> isize {
    if n > isize::MAX / 3 {
        return -1;
    }
    n * 3 / 4
}

/// Standard base64 decode lookup table (0xff = invalid).
// glue: Go encoding/base64.StdEncoding decode map
const BASE64_DECODE_MAP: [u8; 256] = {
    let mut table = [0xffu8; 256];
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut i = 0;
    while i < 64 {
        table[alphabet[i] as usize] = i as u8;
        i += 1;
    }
    table
};

/// Decodes standard base64 matching Go's `fromBase64` (`strings.ReplaceAll` of `\t` and `' '`
/// followed by `base64.StdEncoding.DecodeString`, which ignores `\r`/`\n`, requires `=` padding,
/// and does not reject non-zero trailing bits). Returns `false` on corrupt input.
// glue: Go encoding/base64.StdEncoding.DecodeString after stripping '\t' and ' '
fn decode_base64_std(src: &[u8], out: &mut Vec<u8>) -> bool {
    let start_len = out.len();
    let mut si = 0;
    let is_ignored = |b: u8| matches!(b, b' ' | b'\t' | b'\r' | b'\n');
    while si < src.len() {
        let mut dbuf = [0u8; 4];
        let mut dlen = 4usize;
        let mut j = 0usize;
        let mut padded = false;
        while j < 4 {
            if si == src.len() {
                if j == 0 {
                    return true;
                }
                out.truncate(start_len);
                return false;
            }
            let b = src[si];
            si += 1;
            let v = BASE64_DECODE_MAP[b as usize];
            if v != 0xff {
                dbuf[j] = v;
                j += 1;
                continue;
            }
            if is_ignored(b) {
                continue;
            }
            if b != b'=' {
                out.truncate(start_len);
                return false;
            }
            // Padding '=' reached.
            match j {
                0 | 1 => {
                    out.truncate(start_len);
                    return false;
                }
                2 => {
                    while si < src.len() && is_ignored(src[si]) {
                        si += 1;
                    }
                    if si == src.len() || src[si] != b'=' {
                        out.truncate(start_len);
                        return false;
                    }
                    si += 1;
                }
                _ => {} // j == 3: single '=' already consumed.
            }
            while si < src.len() && is_ignored(src[si]) {
                si += 1;
            }
            if si < src.len() {
                out.truncate(start_len);
                return false;
            }
            dlen = j;
            padded = true;
            break;
        }
        let val = ((dbuf[0] as u32) << 18)
            | ((dbuf[1] as u32) << 12)
            | ((dbuf[2] as u32) << 6)
            | (dbuf[3] as u32);
        match dlen {
            4 => {
                out.push((val >> 16) as u8);
                out.push((val >> 8) as u8);
                out.push(val as u8);
            }
            3 => {
                out.push((val >> 16) as u8);
                out.push((val >> 8) as u8);
            }
            2 => {
                out.push((val >> 16) as u8);
            }
            _ => unreachable!(),
        }
        if padded {
            break;
        }
    }
    true
}

/// evalString evals `FROM_BASE64(str)`.
// go: builtinFromBase64Sig.evalString L1
// go: builtinFromBase64Sig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinFromBase64Sig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinFromBase64Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn from_base64(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    str_val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let need_decode_len = base64_needed_decoded_length(str_val.len() as isize);
    if need_decode_len == -1 {
        return Ok(None);
    }
    let max_allowed_packet = max_allowed_packet_of(f);
    if need_decode_len > max_allowed_packet as isize {
        handle_allowed_packet_overflowed(ctx, "from_base64", max_allowed_packet)?;
        return Ok(None);
    }
    if !decode_base64_std(str_val, out) {
        return Ok(None);
    }
    Ok(Some(()))
}

/// `builtinFromBase64Sig` (go-tipb `ScalarFuncSig_FromBase64` = 7019).
pub static builtinFromBase64Sig: SigDesc = SigDesc {
    name: "builtinFromBase64Sig",
    pb_code: 7019,
    vectorized: true,
    drivers: FROM_BASE64,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `toBase64FunctionClass`.
#[derive(Debug)]
pub struct ToBase64FunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `to_base64`.
pub static TO_BASE64_CLASS: ToBase64FunctionClass = ToBase64FunctionClass {
    base: BaseFunctionClass {
        func_name: ast::ToBase64,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for ToBase64FunctionClass {
    // go: toBase64FunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let (chs, cln) = ctx.get_charset_info();
        let eval_ctx = ctx.get_eval_ctx();
        let arg_flen = bf.args[0].get_type(&*eval_ctx).get_flen();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&cln);
        if arg_flen == UnspecifiedLength {
            tp.set_flen(UnspecifiedLength);
        } else {
            tp.set_flen(base64_needed_encoded_length(arg_flen));
        }
        bf.extra = SigExtra::MaxAllowedPacket {
            max_allowed_packet: eval_ctx.get_max_allowed_packet(),
        };
        Ok(bf.with_sig(&builtinToBase64Sig))
    }
}

/// `base64NeededEncodedLength` returns the base64 encoded length (including `\n` line breaks
/// every 76 characters), or `-1` on overflow.
// go: base64NeededEncodedLength L1
fn base64_needed_encoded_length(n: isize) -> isize {
    #[cfg(target_pointer_width = "64")]
    const MAX_N: isize = 6_827_690_988_321_067_803;
    #[cfg(target_pointer_width = "32")]
    const MAX_N: isize = 1_589_695_686;
    if n > MAX_N {
        return -1;
    }
    let length = (n + 2) / 3 * 4;
    length + (length - 1) / 76
}

/// `splitToSubN` appends `s` to `out` with `'\n'` inserted every `n` bytes (for ASCII base64
/// output, every `n` runes equals every `n` bytes).
// go: splitToSubN L1
fn split_to_sub_n(mut s: &[u8], n: usize, out: &mut Vec<u8>) {
    while s.len() > n {
        out.extend_from_slice(&s[..n]);
        out.push(b'\n');
        s = &s[n..];
    }
    out.extend_from_slice(s);
}

/// Encodes `src` using standard base64 (`A-Z`, `a-z`, `0-9`, `+`, `/`, `=` padding).
// glue: Go encoding/base64.StdEncoding.EncodeToString
fn encode_base64_std(src: &[u8]) -> Vec<u8> {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut dst = Vec::with_capacity(src.len().div_ceil(3) * 4);
    let (chunks, rem) = src.as_chunks::<3>();
    for c in chunks {
        let v = ((c[0] as u32) << 16) | ((c[1] as u32) << 8) | (c[2] as u32);
        dst.push(ALPHABET[((v >> 18) & 0x3f) as usize]);
        dst.push(ALPHABET[((v >> 12) & 0x3f) as usize]);
        dst.push(ALPHABET[((v >> 6) & 0x3f) as usize]);
        dst.push(ALPHABET[(v & 0x3f) as usize]);
    }
    match rem.len() {
        1 => {
            let v = (rem[0] as u32) << 16;
            dst.push(ALPHABET[((v >> 18) & 0x3f) as usize]);
            dst.push(ALPHABET[((v >> 12) & 0x3f) as usize]);
            dst.push(b'=');
            dst.push(b'=');
        }
        2 => {
            let v = ((rem[0] as u32) << 16) | ((rem[1] as u32) << 8);
            dst.push(ALPHABET[((v >> 18) & 0x3f) as usize]);
            dst.push(ALPHABET[((v >> 12) & 0x3f) as usize]);
            dst.push(ALPHABET[((v >> 6) & 0x3f) as usize]);
            dst.push(b'=');
        }
        _ => {}
    }
    dst
}

/// evalString evals `TO_BASE64(str)`.
///
/// Note: per `N13` §8 (`M-FT` / `M-EXPR`), `BuiltinFunc.tp` is immutable during evaluation; the
/// `MaxBlobWidth` flen normalization that Go performs on `b.tp` during evaluation is mirrored in
/// `constant_fold.rs` when folding `ast::ToBase64` so folded and unfolded outputs match Go 100%.
// go: builtinToBase64Sig.evalString L1
// go: builtinToBase64Sig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinToBase64Sig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinToBase64Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn to_base64(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    str_val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let need_encode_len = base64_needed_encoded_length(str_val.len() as isize);
    if need_encode_len == -1 {
        return Ok(None);
    }
    let max_allowed_packet = max_allowed_packet_of(f);
    if need_encode_len > max_allowed_packet as isize {
        handle_allowed_packet_overflowed(ctx, "to_base64", max_allowed_packet)?;
        return Ok(None);
    }
    let encoded = encode_base64_std(str_val);
    if encoded.len() > 76 {
        split_to_sub_n(&encoded, 76, out);
    } else {
        out.extend_from_slice(&encoded);
    }
    Ok(Some(()))
}

/// `builtinToBase64Sig` (go-tipb `ScalarFuncSig_ToBase64` = 7058).
pub static builtinToBase64Sig: SigDesc = SigDesc {
    name: "builtinToBase64Sig",
    pb_code: 7058,
    vectorized: true,
    drivers: TO_BASE64,
    args_fallback: crate::eval::ArgsFallback::None,
};

// ---------------------------------------------------------------- FIND_IN_SET (STR4b)

/// `findInSetFunctionClass`.
#[derive(Debug)]
pub struct FindInSetFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `find_in_set`.
pub static FIND_IN_SET_CLASS: FindInSetFunctionClass = FindInSetFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::FindInSet,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for FindInSetFunctionClass {
    // go: findInSetFunctionClass.getFunction L1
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
            ETInt,
            &[ETString, ETString],
        )?;
        Arc::make_mut(&mut bf.tp).set_flen(3);
        Ok(bf.with_sig(&builtinFindInSetSig))
    }
}

/// evalInt evals `FIND_IN_SET(str, strlist)`.
///
/// Both row and vector paths stop at the first match (`break`), matching Go's row path, TiKV,
/// and MySQL (Go v8.5.8 `vecEvalInt` omits `break` and returns the last match, #971 / R70).
// go: builtinFindInSetSig.evalInt L1
// go: builtinFindInSetSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFindInSetSig.vecEvalInt L2 (the vector driver of this body, M-EVAL; fixes #971 / R70)
// go: builtinFindInSetSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn find_in_set(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    str_val: &[u8],
    strlist: &[u8],
) -> Result<Option<i64>, Error> {
    if strlist.is_empty() {
        return Ok(Some(0));
    }
    let ctor = f.collator();
    for (i, str_in_set) in strlist.split(|&b| b == b',').enumerate() {
        if ctor.compare(str_val, str_in_set) == 0 {
            return Ok(Some((i + 1) as i64));
        }
    }
    Ok(Some(0))
}

/// `builtinFindInSetSig` (go-tipb `ScalarFuncSig_FindInSet` = 7016).
pub static builtinFindInSetSig: SigDesc = SigDesc {
    name: "builtinFindInSetSig",
    pb_code: 7016,
    vectorized: true,
    drivers: FIND_IN_SET,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- FIELD (STR4b)

/// `fieldFunctionClass`.
#[derive(Debug)]
pub struct FieldFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `field`.
pub static FIELD_CLASS: FieldFunctionClass = FieldFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Field,
        min_args: 2,
        max_args: -1,
    },
};

impl FunctionClass for FieldFunctionClass {
    // go: fieldFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let mut is_all_string = true;
        let mut is_all_number = true;
        for arg in &args {
            let arg_tp = arg.get_type(&*eval_ctx).eval_type();
            is_all_string = is_all_string && arg_tp == ETString;
            is_all_number = is_all_number && arg_tp == ETInt;
        }
        drop(eval_ctx);
        let arg_tp = if is_all_string {
            ETString
        } else if is_all_number {
            ETInt
        } else {
            ETReal
        };
        let arg_tps = vec![arg_tp; args.len()];
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &arg_tps)?;
        let sig = match arg_tp {
            ETReal => &builtinFieldRealSig,
            ETInt => &builtinFieldIntSig,
            ETString => &builtinFieldStringSig,
            _ => unreachable!("FIELD arg_tp is always Real, Int, or String"),
        };
        Ok(bf.with_sig(sig))
    }
}

/// evalInt evals `FIELD(n, n1, n2, ...)` on integers. When `args[0]` is NULL, returns `0`
/// (non-NULL).
// go: builtinFieldIntSig.evalInt L1
// go: builtinFieldIntSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFieldIntSig.vecEvalInt L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinFieldIntSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(Int))]
pub fn field_int(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(target) = args.int(ctx, 0)? else {
        return Ok(Some(0));
    };
    for i in 1..args.len() {
        if let Some(v) = args.int(ctx, i)?
            && target == v
        {
            return Ok(Some(i as i64));
        }
    }
    Ok(Some(0))
}

/// `builtinFieldIntSig` (go-tipb `ScalarFuncSig_FieldInt` = 7013).
pub static builtinFieldIntSig: SigDesc = SigDesc {
    name: "builtinFieldIntSig",
    pb_code: 7013,
    vectorized: true,
    drivers: FIELD_INT,
    args_fallback: ArgsFallback::None,
};

/// evalInt evals `FIELD(x, x1, x2, ...)` on floats. When `args[0]` is NULL, returns `0`
/// (non-NULL).
// go: builtinFieldRealSig.evalInt L1
// go: builtinFieldRealSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFieldRealSig.vecEvalInt L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinFieldRealSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(Real))]
pub fn field_real(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(target) = args.real(ctx, 0)? else {
        return Ok(Some(0));
    };
    for i in 1..args.len() {
        if let Some(v) = args.real(ctx, i)?
            && target == v
        {
            return Ok(Some(i as i64));
        }
    }
    Ok(Some(0))
}

/// `builtinFieldRealSig` (go-tipb `ScalarFuncSig_FieldReal` = 7014).
pub static builtinFieldRealSig: SigDesc = SigDesc {
    name: "builtinFieldRealSig",
    pb_code: 7014,
    vectorized: true,
    drivers: FIELD_REAL,
    args_fallback: ArgsFallback::None,
};

/// evalInt evals `FIELD(s, s1, s2, ...)` on strings using the signature's collator. When
/// `args[0]` is NULL, returns `0` (non-NULL).
// go: builtinFieldStringSig.evalInt L1
// go: builtinFieldStringSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFieldStringSig.vecEvalInt L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinFieldStringSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(String))]
pub fn field_string(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(target) = args.string(ctx, 0)? else {
        return Ok(Some(0));
    };
    let target = target.into_owned();
    let ctor = f.collator();
    for i in 1..args.len() {
        if let Some(v) = args.string(ctx, i)?
            && ctor.compare(&target, &v) == 0
        {
            return Ok(Some(i as i64));
        }
    }
    Ok(Some(0))
}

/// `builtinFieldStringSig` (go-tipb `ScalarFuncSig_FieldString` = 7015).
pub static builtinFieldStringSig: SigDesc = SigDesc {
    name: "builtinFieldStringSig",
    pb_code: 7015,
    vectorized: true,
    drivers: FIELD_STRING,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- ELT (STR4b)

/// Placeholder `SigDrivers::String.vec` slot for `ArgsFallback::OwnArgs` string signatures.
// glue: SigDrivers::String requires a VecFn; OwnArgs signatures dispatch via ArgsFallback::OwnArgs
pub(crate) fn own_args_string_vec_unreachable(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _args: &[&Column],
    _result: &mut Column,
) -> Result<(), Error> {
    unreachable!("OwnArgs signature {} dispatched via vec slot", b.sig.name)
}

/// `eltFunctionClass`.
#[derive(Debug)]
pub struct EltFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `elt`.
pub static ELT_CLASS: EltFunctionClass = EltFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Elt,
        min_args: 2,
        max_args: -1,
    },
};

impl FunctionClass for EltFunctionClass {
    // go: eltFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut arg_tps = vec![ETString; args.len()];
        arg_tps[0] = ETInt;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let eval_ctx = ctx.get_eval_ctx();
        let tp = Arc::make_mut(&mut bf.tp);
        for arg in &bf.args[1..] {
            let arg_type = arg.get_type(&*eval_ctx);
            if is_binary_str(&arg_type) {
                set_bin_chs_cln_flag(tp);
            }
            let flen = arg_type.get_flen();
            if flen == UnspecifiedLength || flen > tp.get_flen() {
                tp.set_flen(flen);
            }
        }
        Ok(bf.with_sig(&builtinEltSig))
    }
}

/// evalString evals `ELT(N, str1, str2, ...)`.
// go: builtinEltSig.evalString L1
// go: builtinEltSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinEltSig.vectorized L2 (SigDesc.vectorized)
fn elt_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(idx) = b.args[0].eval_int(ctx, st, row)? else {
        return Ok(None);
    };
    if idx < 1 || idx >= b.args.len() as i64 {
        return Ok(None);
    }
    b.args[idx as usize].eval_string(ctx, st, row)
}

/// Vectorized `ELT(N, str1, str2, ...)`: evaluates `args[0]` once and lazily evaluates each
/// selected `args[j]` column on demand, matching Go `builtinEltSig.vecEvalString`.
// go: builtinEltSig.vecEvalString L1
fn elt_vec_eval_string(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf0 = rt::empty_column();
    eval_arg(0, &mut buf0)?;
    result.reserve_string(n);
    let arg_len = b.args.len();
    let mut bufs: Vec<Option<Column>> = (0..arg_len).map(|_| None).collect();
    for i in 0..n {
        if buf0.is_null(i) {
            result.append_null();
            continue;
        }
        let j = buf0.get_int64(i);
        if j < 1 || j >= arg_len as i64 {
            result.append_null();
            continue;
        }
        let ju = j as usize;
        if bufs[ju].is_none() {
            let mut col = rt::empty_column();
            eval_arg(ju, &mut col)?;
            bufs[ju] = Some(col);
        }
        let col = bufs[ju].as_ref().unwrap();
        if col.is_null(i) {
            result.append_null();
            continue;
        }
        result.append_bytes(col.get_bytes(i));
    }
    Ok(())
}

/// `builtinEltSig` (go-tipb `ScalarFuncSig_Elt` = 7009).
pub static builtinEltSig: SigDesc = SigDesc {
    name: "builtinEltSig",
    pb_code: 7009,
    vectorized: true,
    drivers: SigDrivers::String {
        row: elt_eval_string,
        vec: own_args_string_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(elt_vec_eval_string),
};

// ---------------------------------------------------------------- FORMAT (STR4b)

/// `formatMaxDecimals` (`FORMAT_MAX_DECIMALS` in MySQL).
const FORMAT_MAX_DECIMALS: i64 = 30;

/// `formatFunctionClass`.
#[derive(Debug)]
pub struct FormatFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `format`.
pub static FORMAT_CLASS: FormatFunctionClass = FormatFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Format,
        min_args: 2,
        max_args: 3,
    },
};

impl FunctionClass for FormatFunctionClass {
    // go: formatFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg0_et = args[0].get_type(&*eval_ctx).eval_type();
        drop(eval_ctx);
        let mut arg_tps = Vec::with_capacity(args.len());
        if arg0_et == ETDecimal || arg0_et == ETInt {
            arg_tps.push(ETDecimal);
        } else {
            arg_tps.push(ETReal);
        }
        arg_tps.push(ETInt);
        if args.len() == 3 {
            arg_tps.push(ETString);
        }
        let is_with_locale = args.len() == 3;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let (chs, cln) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&cln);
        tp.set_flen(mysql::MaxBlobWidth);
        let sig = if is_with_locale {
            &builtinFormatWithLocaleSig
        } else {
            &builtinFormatSig
        };
        Ok(bf.with_sig(sig))
    }
}

/// `roundFormatArgs` rounds a decimal/float string to `max_num_decimals` fractional digits
/// (half-up) while preserving Go's `integerPart + "." + decimalPart` format.
// go: roundFormatArgs L1
fn round_format_args(x_str: &str, max_num_decimals: usize) -> String {
    if !x_str.contains('.') {
        return x_str.to_owned();
    }
    let (sign, rest) = if x_str.starts_with('-') {
        (true, x_str.trim_matches('-'))
    } else {
        (false, x_str)
    };
    let mut parts = rest.split('.');
    let mut integer_part = parts.next().unwrap_or("").to_owned();
    let mut decimal_part = parts.next().unwrap_or("").to_owned();
    if decimal_part.len() > max_num_decimals {
        let mut t = decimal_part.into_bytes();
        let mut carry = t[max_num_decimals] >= b'5';
        let mut i = max_num_decimals;
        while i > 0 && carry {
            i -= 1;
            if t[i] == b'9' {
                t[i] = b'0';
            } else {
                t[i] += 1;
                carry = false;
            }
        }
        decimal_part = String::from_utf8(t).unwrap();
        let mut int_bytes = integer_part.into_bytes();
        let mut j = int_bytes.len();
        while j > 0 && carry {
            j -= 1;
            if int_bytes[j] == b'9' {
                int_bytes[j] = b'0';
            } else {
                int_bytes[j] += 1;
                carry = false;
            }
        }
        let int_str = String::from_utf8(int_bytes).unwrap();
        integer_part = if carry {
            format!("1{int_str}")
        } else {
            int_str
        };
    }
    if sign {
        format!("-{integer_part}.{decimal_part}")
    } else {
        format!("{integer_part}.{decimal_part}")
    }
}

/// `evalNumDecArgsForFormat` evaluates `args[0]` (Decimal or Real) and `args[1]` (Int) for
/// `FORMAT`.
// go: evalNumDecArgsForFormat L1
fn eval_num_dec_args_for_format(
    ctx: &dyn EvalContext,
    b: &BuiltinFunc,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<(String, String)>, Error> {
    let x_raw = if b.args[0].get_type(ctx).eval_type() == ETDecimal {
        let Some(x) = b.args[0].eval_decimal(ctx, st, row)? else {
            return Ok(None);
        };
        String::from_utf8(x.to_string()).unwrap()
    } else {
        let Some(x) = b.args[0].eval_real(ctx, st, row)? else {
            return Ok(None);
        };
        format_float(x, b'f', -1, 64)
    };
    let Some(d) = b.args[1].eval_int(ctx, st, row)? else {
        return Ok(None);
    };
    let d = d.clamp(0, FORMAT_MAX_DECIMALS);
    let x_str = round_format_args(&x_raw, d as usize);
    let d_str = d.to_string();
    Ok(Some((x_str, d_str)))
}

/// evalString evals `FORMAT(X, D, locale)`.
// go: builtinFormatWithLocaleSig.evalString L1
// go: builtinFormatWithLocaleSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFormatWithLocaleSig.vectorized L2 (SigDesc.vectorized)
fn format_with_locale_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some((x, d)) = eval_num_dec_args_for_format(ctx, b, st, row)? else {
        return Ok(None);
    };
    let locale = b.args[2].eval_string(ctx, st, row)?;
    let tc = type_ctx(ctx);
    match locale {
        None => {
            tc.append_warning(errUnknownLocale.fast_gen_by_args(vec![Arg::from("NULL")]));
        }
        Some(loc) if !loc.eq_ignore_ascii_case(b"en_US") => {
            tc.append_warning(errUnknownLocale.fast_gen_by_args(vec![Arg::Str(Cow::Owned(loc))]));
        }
        _ => {}
    }
    let formatted = mysql::get_locale_format_function("en_US")(x.as_bytes(), d.as_bytes())?;
    Ok(Some(formatted))
}

/// evalString evals `FORMAT(X, D)`.
// go: builtinFormatSig.evalString L1
// go: builtinFormatSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFormatSig.vectorized L2 (SigDesc.vectorized)
fn format_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some((x, d)) = eval_num_dec_args_for_format(ctx, b, st, row)? else {
        return Ok(None);
    };
    let formatted = mysql::get_locale_format_function("en_US")(x.as_bytes(), d.as_bytes())?;
    Ok(Some(formatted))
}

/// `formatDecimal` formats a decimal column for `builtinFormat{,WithLocale}Sig.vecEvalString`.
// go: formatDecimal L1
fn format_decimal(
    ctx: &dyn EvalContext,
    x_buf: &Column,
    d_buf: &Column,
    result: &mut Column,
    locale_buf: Option<&Column>,
) -> Result<(), Error> {
    let n = x_buf.rows();
    let format_fn = mysql::get_locale_format_function("en_US");
    for i in 0..n {
        if x_buf.is_null(i) {
            result.append_null();
            continue;
        }
        let x = x_buf.get_decimal(i);
        let d = d_buf.get_int64(i).clamp(0, FORMAT_MAX_DECIMALS);
        if let Some(lbuf) = locale_buf {
            if lbuf.is_null(i) {
                type_ctx(ctx)
                    .append_warning(errUnknownLocale.fast_gen_by_args(vec![Arg::from("NULL")]));
            } else {
                let loc = lbuf.get_bytes(i);
                if !loc.eq_ignore_ascii_case(b"en_US") {
                    type_ctx(ctx).append_warning(
                        errUnknownLocale.fast_gen_by_args(vec![Arg::Str(Cow::Owned(loc.to_vec()))]),
                    );
                }
            }
        }
        let x_raw = String::from_utf8(x.to_string()).unwrap();
        let x_str = round_format_args(&x_raw, d as usize);
        let d_str = d.to_string();
        let formatted = format_fn(x_str.as_bytes(), d_str.as_bytes())?;
        result.append_bytes(&formatted);
    }
    Ok(())
}

/// `formatReal` formats a float64 column for `builtinFormat{,WithLocale}Sig.vecEvalString`.
// go: formatReal L1
fn format_real(
    ctx: &dyn EvalContext,
    x_buf: &Column,
    d_buf: &Column,
    result: &mut Column,
    locale_buf: Option<&Column>,
) -> Result<(), Error> {
    let n = x_buf.rows();
    let format_fn = mysql::get_locale_format_function("en_US");
    for i in 0..n {
        if x_buf.is_null(i) {
            result.append_null();
            continue;
        }
        let x = x_buf.get_float64(i);
        let d = d_buf.get_int64(i).clamp(0, FORMAT_MAX_DECIMALS);
        if let Some(lbuf) = locale_buf {
            if lbuf.is_null(i) {
                type_ctx(ctx)
                    .append_warning(errUnknownLocale.fast_gen_by_args(vec![Arg::from("NULL")]));
            } else {
                let loc = lbuf.get_bytes(i);
                if !loc.eq_ignore_ascii_case(b"en_US") {
                    type_ctx(ctx).append_warning(
                        errUnknownLocale.fast_gen_by_args(vec![Arg::Str(Cow::Owned(loc.to_vec()))]),
                    );
                }
            }
        }
        let x_str = round_format_args(&format_float(x, b'f', -1, 64), d as usize);
        let d_str = d.to_string();
        let formatted = format_fn(x_str.as_bytes(), d_str.as_bytes())?;
        result.append_bytes(&formatted);
    }
    Ok(())
}

/// Vectorized `FORMAT(X, D)` matching Go's `d` -> `x` evaluation order.
// go: builtinFormatSig.vecEvalString L1
fn format_vec_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut d_buf = rt::empty_column();
    eval_arg(1, &mut d_buf)?;
    let mut x_buf = rt::empty_column();
    eval_arg(0, &mut x_buf)?;
    result.reserve_string(n);
    x_buf.merge_nulls(&[&d_buf]);
    if b.args[0].get_type(ctx).eval_type() == ETDecimal {
        format_decimal(ctx, &x_buf, &d_buf, result, None)
    } else {
        format_real(ctx, &x_buf, &d_buf, result, None)
    }
}

/// Vectorized `FORMAT(X, D, locale)` matching Go's `d` -> `locale` -> `x` evaluation order.
// go: builtinFormatWithLocaleSig.vecEvalString L1
fn format_with_locale_vec_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut d_buf = rt::empty_column();
    eval_arg(1, &mut d_buf)?;
    let mut locale_buf = rt::empty_column();
    eval_arg(2, &mut locale_buf)?;
    let mut x_buf = rt::empty_column();
    eval_arg(0, &mut x_buf)?;
    result.reserve_string(n);
    x_buf.merge_nulls(&[&d_buf]);
    if b.args[0].get_type(ctx).eval_type() == ETDecimal {
        format_decimal(ctx, &x_buf, &d_buf, result, Some(&locale_buf))
    } else {
        format_real(ctx, &x_buf, &d_buf, result, Some(&locale_buf))
    }
}

/// `builtinFormatSig` (go-tipb `ScalarFuncSig_Format` = 7017).
pub static builtinFormatSig: SigDesc = SigDesc {
    name: "builtinFormatSig",
    pb_code: 7017,
    vectorized: true,
    drivers: SigDrivers::String {
        row: format_eval_string,
        vec: own_args_string_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(format_vec_eval_string),
};

/// `builtinFormatWithLocaleSig` (go-tipb `ScalarFuncSig_FormatWithLocale` = 7018).
pub static builtinFormatWithLocaleSig: SigDesc = SigDesc {
    name: "builtinFormatWithLocaleSig",
    pb_code: 7018,
    vectorized: true,
    drivers: SigDrivers::String {
        row: format_with_locale_eval_string,
        vec: own_args_string_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(format_with_locale_vec_eval_string),
};

// ---------------------------------------------------------------- WEIGHT_STRING (STR4b)

/// `weightStringPadding` mode for `WEIGHT_STRING(expr [AS (CHAR|BINARY)(N)])`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WeightStringPadding {
    /// 1-argument `WEIGHT_STRING(expr)` on non-numeric type.
    None = 0,
    /// `WEIGHT_STRING(expr AS CHAR(N))` on non-numeric type.
    AsChar = 1,
    /// `WEIGHT_STRING(expr AS BINARY(N))` (including numeric inputs).
    AsBinary = 2,
    /// Numeric input with 1-arg or `AS CHAR(N)` (always returns NULL without evaluating `args[0]`).
    Null = 3,
}

/// `weightStringFunctionClass`.
#[derive(Debug)]
pub struct WeightStringFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `weight_string`.
pub static WEIGHT_STRING_CLASS: WeightStringFunctionClass = WeightStringFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::WeightString,
        min_args: 1,
        max_args: 3,
    },
};

impl WeightStringFunctionClass {
    // go: weightStringFunctionClass.verifyArgs L1
    fn verify_args(
        &self,
        ctx: &dyn EvalContext,
        args: &[ExprRef],
    ) -> Result<(WeightStringPadding, isize), Error> {
        let mut padding = WeightStringPadding::None;
        let l = args.len();
        if l != 1 && l != 3 {
            return Err(ErrIncorrectParameterCount
                .gen_with_stack_by_args(vec![Arg::from(self.base.func_name)]));
        }
        if is_type_numeric(args[0].get_type(ctx).get_type()) {
            padding = WeightStringPadding::Null;
        }
        let mut length: isize = 0;
        if l == 3 {
            if args[1].get_type(ctx).eval_type() != ETString {
                return Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                    Arg::Str(Cow::Owned(
                        args[1].string_with_ctx(ctx, errors::RedactLogDisable),
                    )),
                    Arg::from(self.base.func_name),
                ]));
            }
            let Expr::Constant(c1) = args[1].as_ref() else {
                return Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                    Arg::Str(Cow::Owned(
                        args[1].string_with_ctx(ctx, errors::RedactLogDisable),
                    )),
                    Arg::from(self.base.func_name),
                ]));
            };
            let x = c1.value.get_string();
            match x {
                b"CHAR" => {
                    if padding == WeightStringPadding::None {
                        padding = WeightStringPadding::AsChar;
                    }
                }
                b"BINARY" => {
                    padding = WeightStringPadding::AsBinary;
                }
                _ => {
                    return Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                        Arg::Str(Cow::Owned(x.to_vec())),
                        Arg::from(self.base.func_name),
                    ]));
                }
            }
            if args[2].get_type(ctx).eval_type() != ETInt {
                return Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                    Arg::Str(Cow::Owned(
                        args[2].string_with_ctx(ctx, errors::RedactLogDisable),
                    )),
                    Arg::from(self.base.func_name),
                ]));
            }
            let Expr::Constant(c2) = args[2].as_ref() else {
                // Match Go builtin_string.go:3904 which formats args[1] here.
                return Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                    Arg::Str(Cow::Owned(
                        args[1].string_with_ctx(ctx, errors::RedactLogDisable),
                    )),
                    Arg::from(self.base.func_name),
                ]));
            };
            length = c2.value.get_int64() as isize;
            if length == 0 {
                return Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                    Arg::Str(Cow::Owned(
                        args[2].string_with_ctx(ctx, errors::RedactLogDisable),
                    )),
                    Arg::from(self.base.func_name),
                ]));
            }
        }
        Ok((padding, length))
    }
}

impl FunctionClass for WeightStringFunctionClass {
    // go: weightStringFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        let eval_ctx = ctx.get_eval_ctx();
        let (padding, length) = self.verify_args(&*eval_ctx, &args)?;
        let arg_tps: &[EvalType] = if args.len() == 3 {
            &[ETString, ETString, ETInt]
        } else {
            &[ETString]
        };
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, arg_tps)?;
        set_bin_chs_cln_flag(Arc::make_mut(&mut bf.tp));
        if padding == WeightStringPadding::Null {
            Ok(bf.with_sig(&builtinWeightStringNullSig))
        } else {
            bf.extra = SigExtra::WeightString {
                padding,
                length,
                max_allowed_packet: eval_ctx.get_max_allowed_packet(),
            };
            Ok(bf.with_sig(&builtinWeightStringSig))
        }
    }
}

/// evalString evals `WEIGHT_STRING(expr [AS CHAR(N)])` for numeric inputs: always returns NULL
/// without evaluating `args[0]`.
// go: builtinWeightStringNullSig.evalString L1
// go: builtinWeightStringNullSig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(String, novec, lazy)]
pub fn weight_string_null(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
    _out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    Ok(None)
}

/// `builtinWeightStringNullSig` (`pb_code = 0`, non-vectorized).
pub static builtinWeightStringNullSig: SigDesc = SigDesc {
    name: "builtinWeightStringNullSig",
    pb_code: 0,
    vectorized: false,
    drivers: WEIGHT_STRING_NULL,
    args_fallback: ArgsFallback::None,
};

/// Reads `(padding, length, max_allowed_packet)` from `SigExtra::WeightString`.
// glue: field read of SigExtra::WeightString (D08.1 spec §3.5 (a))
#[inline]
fn weight_string_extra_of(f: &BuiltinFunc) -> (WeightStringPadding, isize, u64) {
    match f.extra {
        SigExtra::WeightString {
            padding,
            length,
            max_allowed_packet,
        } => (padding, length, max_allowed_packet),
        _ => unreachable!("expected SigExtra::WeightString on {}", f.sig.name),
    }
}

/// evalString evals `WEIGHT_STRING(expr [AS (CHAR|BINARY)(N)])` for non-numeric (or `AS BINARY`)
/// inputs.
// go: builtinWeightStringSig.evalString L1
// go: builtinWeightStringSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::WeightString)
#[eval_fn(String, novec)]
pub fn weight_string(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    str_val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let (padding, length, max_allowed_packet) = weight_string_extra_of(f);
    let (padded_buf, ctor): (Cow<'_, [u8]>, &'static dyn collate::Collator) = match padding {
        WeightStringPadding::AsChar => {
            if length < 0 {
                // R71 (#996): Go v8.5.8 panics with `slice bounds out of range` here when
                // FieldLen wraps a u64 > i64::MAX (e.g. AS CHAR(18446744073709551615) -> -1).
                return Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                    Arg::from(length.to_string()),
                    Arg::from(ast::WeightString),
                ]));
            }
            let len_u = length as usize;
            let mut buf = Vec::new();
            let mut rune_count = 0usize;
            if let Ok(s) = std::str::from_utf8(str_val) {
                rune_count = s.chars().count();
                if len_u < rune_count {
                    let byte_end = s
                        .char_indices()
                        .nth(len_u)
                        .map_or(str_val.len(), |(idx, _)| idx);
                    buf.extend_from_slice(&str_val[..byte_end]);
                } else {
                    buf.extend_from_slice(str_val);
                }
            } else {
                let mut rem = str_val;
                let mut enc = [0u8; 4];
                while !rem.is_empty() {
                    let (ch, width) = decode_rune(rem);
                    if rune_count < len_u {
                        buf.extend_from_slice(ch.encode_utf8(&mut enc).as_bytes());
                    }
                    rem = &rem[width..];
                    rune_count += 1;
                }
                if len_u >= rune_count {
                    // Match Go: when `b.length >= lenRunes`, `str` is NOT re-encoded via
                    // `string(runes)` — original raw bytes are kept and spaces appended.
                    buf.clear();
                    buf.extend_from_slice(str_val);
                }
            }
            if len_u > rune_count {
                let pad = len_u - rune_count;
                if (pad as u64) > max_allowed_packet {
                    handle_allowed_packet_overflowed(ctx, "weight_string", max_allowed_packet)?;
                    return Ok(None);
                }
                buf.resize(buf.len() + pad, b' ');
            }
            let cln = f.args[0].get_type(ctx).get_collate().to_owned();
            (Cow::Owned(buf), collate::get_collator(&cln))
        }
        WeightStringPadding::AsBinary => {
            if length < 0 {
                // R71 (#996): Go v8.5.8 panics with `slice bounds out of range` here when
                // FieldLen wraps a u64 > i64::MAX (e.g. AS BINARY(18446744073709551615) -> -1).
                return Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                    Arg::from(length.to_string()),
                    Arg::from(ast::WeightString),
                ]));
            }
            let len_u = length as usize;
            let len_str = str_val.len();
            let padded = if len_u < len_str {
                let tp_info = format!("BINARY({length})");
                type_ctx(ctx).append_warning(errTruncatedWrongValue.fast_gen_by_args(vec![
                    Arg::from(tp_info),
                    Arg::Str(Cow::Owned(str_val.to_vec())),
                ]));
                Cow::Borrowed(&str_val[..len_u])
            } else if len_u > len_str {
                let pad = len_u - len_str;
                if (pad as u64) > max_allowed_packet {
                    handle_allowed_packet_overflowed(ctx, "cast_as_binary", max_allowed_packet)?;
                    return Ok(None);
                }
                let mut buf = Vec::with_capacity(len_u);
                buf.extend_from_slice(str_val);
                buf.resize(len_u, 0u8);
                Cow::Owned(buf)
            } else {
                Cow::Borrowed(str_val)
            };
            (padded, collate::get_collator(gocharset::CollationBin))
        }
        WeightStringPadding::None => {
            let cln = f.args[0].get_type(ctx).get_collate().to_owned();
            (Cow::Borrowed(str_val), collate::get_collator(&cln))
        }
        WeightStringPadding::Null => {
            return Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                Arg::from(ast::WeightString),
                Arg::from(format!("{}", padding as u8)),
            ]));
        }
    };
    out.extend_from_slice(&ctor.key(&padded_buf));
    Ok(Some(()))
}

/// `builtinWeightStringSig` (`pb_code = 0`, non-vectorized).
pub static builtinWeightStringSig: SigDesc = SigDesc {
    name: "builtinWeightStringSig",
    pb_code: 0,
    vectorized: false,
    drivers: WEIGHT_STRING,
    args_fallback: ArgsFallback::None,
};

/// `getFlen4LpadAndRpad` computes the initial result `Flen` of `LPAD`/`RPAD` from `args[1]`.
// go: getFlen4LpadAndRpad L1
fn get_flen_for_lpad_and_rpad(ctx: &dyn BuildContext, arg: &Expr) -> isize {
    if let Expr::Constant(con) = arg {
        let eval_ctx = ctx.get_eval_ctx();
        match con.eval_int(&*eval_ctx, &EvalState::new(), Row::default()) {
            Ok(Some(length)) if length <= mysql::MaxBlobWidth as i64 => length as isize,
            Ok(_) => mysql::MaxBlobWidth,
            Err(err) => {
                let msg = err.to_string();
                log_debug!("eval `Flen` for LPAD/RPAD", "error" => msg.as_str());
                mysql::MaxBlobWidth
            }
        }
    } else {
        mysql::MaxBlobWidth
    }
}

/// Appends the byte-indexed `LPAD` (`left = true`) or `RPAD` (`left = false`) result of
/// `str_val` padded with `pad_str` to `target_len` bytes. Caller has already checked that
/// `target_len <= str_val.len() || !pad_str.is_empty()`.
// glue: shared byte-padding helper for builtinLpadSig and builtinRpadSig
fn pad_bytes_into(
    str_val: &[u8],
    target_len: usize,
    pad_str: &[u8],
    left: bool,
    out: &mut Vec<u8>,
) {
    if target_len <= str_val.len() {
        out.extend_from_slice(&str_val[..target_len]);
        return;
    }
    let tail_len = target_len - str_val.len();
    out.reserve(target_len);
    let full = tail_len / pad_str.len();
    let rem = tail_len % pad_str.len();
    if left {
        for _ in 0..full {
            out.extend_from_slice(pad_str);
        }
        out.extend_from_slice(&pad_str[..rem]);
        out.extend_from_slice(str_val);
    } else {
        out.extend_from_slice(str_val);
        for _ in 0..full {
            out.extend_from_slice(pad_str);
        }
        out.extend_from_slice(&pad_str[..rem]);
    }
}

/// Appends the first `n` Go UTF-8 runes decoded from `bytes` (replacing each invalid byte
/// with U+FFFD, matching Go `string([]rune(s)[:n])`) into `out`.
// glue: Go []rune slice helper for invalid-UTF-8 fallback in builtinLpadUTF8Sig / builtinRpadUTF8Sig
fn append_go_runes_prefix(bytes: &[u8], n: usize, out: &mut Vec<u8>) {
    let mut rem = bytes;
    let mut count = 0;
    let mut buf = [0u8; 4];
    while !rem.is_empty() && count < n {
        let (ch, width) = decode_rune(rem);
        out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
        rem = &rem[width..];
        count += 1;
    }
}

/// Appends the UTF-8 rune-indexed `LPAD` (`left = true`) or `RPAD` (`left = false`) result of
/// `str_val` padded with `pad_str` to `target_len` runes. Caller has already checked that
/// `target_len <= rune_len || pad_rune_len > 0`.
// glue: shared UTF-8 rune-padding helper for builtinLpadUTF8Sig and builtinRpadUTF8Sig
fn pad_utf8_into(
    str_val: &[u8],
    rune_len: usize,
    target_len: usize,
    pad_str: &[u8],
    pad_rune_len: usize,
    left: bool,
    out: &mut Vec<u8>,
) {
    if target_len == 0 {
        return;
    }
    if let (Ok(s), Ok(p)) = (std::str::from_utf8(str_val), std::str::from_utf8(pad_str)) {
        if target_len <= rune_len {
            let end = s
                .char_indices()
                .nth(target_len)
                .map_or(s.len(), |(idx, _)| idx);
            out.extend_from_slice(&str_val[..end]);
            return;
        }
        let tail_len = target_len - rune_len;
        let full = tail_len / pad_rune_len;
        let rem = tail_len % pad_rune_len;
        let rem_end = p.char_indices().nth(rem).map_or(p.len(), |(idx, _)| idx);
        if left {
            for _ in 0..full {
                out.extend_from_slice(pad_str);
            }
            out.extend_from_slice(&pad_str[..rem_end]);
            out.extend_from_slice(str_val);
        } else {
            out.extend_from_slice(str_val);
            for _ in 0..full {
                out.extend_from_slice(pad_str);
            }
            out.extend_from_slice(&pad_str[..rem_end]);
        }
        return;
    }

    // Invalid UTF-8 fallback: mirror Go's exact `strings.Repeat(padStr, repeatCount)` and
    // `[]rune(...)` boundary decoding so cross-boundary invalid byte sequences match Go.
    if target_len <= rune_len {
        append_go_runes_prefix(str_val, target_len, out);
        return;
    }
    let tail_len = target_len - rune_len;
    let repeat_count = tail_len / pad_rune_len + 1;
    let repeated = pad_str.repeat(repeat_count);
    let mut combined = Vec::with_capacity(str_val.len() + repeated.len());
    if left {
        append_go_runes_prefix(&repeated, tail_len, &mut combined);
        combined.extend_from_slice(str_val);
    } else {
        combined.extend_from_slice(str_val);
        combined.extend_from_slice(&repeated);
    }
    append_go_runes_prefix(&combined, target_len, out);
}

/// `lpadFunctionClass`.
#[derive(Debug)]
pub struct LpadFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `lpad`.
pub static LPAD_CLASS: LpadFunctionClass = LpadFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Lpad,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for LpadFunctionClass {
    // go: lpadFunctionClass.getFunction L1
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
            &[ETString, ETInt, ETString],
        )?;
        let flen = get_flen_for_lpad_and_rpad(ctx, &bf.args[1]);
        let eval_ctx = ctx.get_eval_ctx();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(flen);
        add_bin_flag(tp);

        let max_allowed_packet = eval_ctx.get_max_allowed_packet();
        let is_bin = is_binary_str(&bf.args[0].get_type(&*eval_ctx))
            || is_binary_str(&bf.args[2].get_type(&*eval_ctx));
        bf.extra = SigExtra::MaxAllowedPacket { max_allowed_packet };
        if is_bin {
            return Ok(bf.with_sig(&builtinLpadSig));
        }
        let tp = Arc::make_mut(&mut bf.tp);
        let scaled = tp.get_flen().wrapping_mul(4);
        tp.set_flen(if scaled > mysql::MaxBlobWidth {
            mysql::MaxBlobWidth
        } else {
            scaled
        });
        Ok(bf.with_sig(&builtinLpadUTF8Sig))
    }
}

/// evalString evals `LPAD(str, len, padstr)` on binary strings (byte-indexed).
// go: builtinLpadSig.evalString L1
// go: builtinLpadSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinLpadSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinLpadSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, Int, String))]
pub fn lpad(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(str_val) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let str_val = str_val.into_owned();
    let Some(target_length) = args.int(ctx, 1)? else {
        return Ok(None);
    };
    let max_allowed_packet = max_allowed_packet_of(f);
    if (target_length as u64) > max_allowed_packet {
        handle_allowed_packet_overflowed(ctx, "lpad", max_allowed_packet)?;
        return Ok(None);
    }
    let Some(pad_str) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    if target_length < 0
        || target_length > f.tp.get_flen() as i64
        || (str_val.len() < target_length as usize && pad_str.is_empty())
    {
        return Ok(None);
    }
    pad_bytes_into(&str_val, target_length as usize, &pad_str, true, out);
    Ok(Some(()))
}

/// `builtinLpadSig` (go-tipb `ScalarFuncSig_Lpad` = 7036).
pub static builtinLpadSig: SigDesc = SigDesc {
    name: "builtinLpadSig",
    pb_code: 7036,
    vectorized: true,
    drivers: LPAD,
    args_fallback: ArgsFallback::None,
};

/// evalString evals `LPAD(str, len, padstr)` on non-binary strings (UTF-8 rune-indexed).
/// Keeps Go's `wrapping_mul` check for negative lengths (so negative wrapping lengths like `-2^62`
/// or `i64::MIN` still return plain `NULL` without warning 1301), and diverts only non-negative
/// wrapping lengths (`>= 2^62`) to `handle_allowed_packet_overflowed` instead of Go v8.5.8's
/// `strings.Repeat` panic (tidb-rs#1021, R77).
// go: builtinLpadUTF8Sig.evalString L1
// go: builtinLpadUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinLpadUTF8Sig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL; fixes #1021 / R77)
// go: builtinLpadUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, Int, String))]
pub fn lpad_utf8(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(str_val) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let str_val = str_val.into_owned();
    let Some(target_length) = args.int(ctx, 1)? else {
        return Ok(None);
    };
    let max_allowed_packet = max_allowed_packet_of(f);
    let t = target_length as u64;
    let overflowed = t.wrapping_mul(mysql::MaxBytesOfCharacter as u64) > max_allowed_packet
        // R77 (#1021): Go wraps a non-negative len >= 2^62 to a small value and panics in strings.Repeat.
        || (target_length >= 0 && t.checked_mul(mysql::MaxBytesOfCharacter as u64).is_none());
    if overflowed {
        handle_allowed_packet_overflowed(ctx, "lpad", max_allowed_packet)?;
        return Ok(None);
    }
    let Some(pad_str) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let rune_len = go_rune_count(&str_val) as usize;
    let pad_rune_len = go_rune_count(&pad_str) as usize;
    if target_length < 0
        || target_length.saturating_mul(4) > f.tp.get_flen() as i64
        || (rune_len < target_length as usize && pad_rune_len == 0)
    {
        return Ok(None);
    }
    pad_utf8_into(
        &str_val,
        rune_len,
        target_length as usize,
        &pad_str,
        pad_rune_len,
        true,
        out,
    );
    Ok(Some(()))
}

/// `builtinLpadUTF8Sig` (go-tipb `ScalarFuncSig_LpadUTF8` = 7035).
pub static builtinLpadUTF8Sig: SigDesc = SigDesc {
    name: "builtinLpadUTF8Sig",
    pb_code: 7035,
    vectorized: true,
    drivers: LPAD_UTF8,
    args_fallback: ArgsFallback::None,
};

/// `rpadFunctionClass`.
#[derive(Debug)]
pub struct RpadFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `rpad`.
pub static RPAD_CLASS: RpadFunctionClass = RpadFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Rpad,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for RpadFunctionClass {
    // go: rpadFunctionClass.getFunction L1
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
            &[ETString, ETInt, ETString],
        )?;
        let flen = get_flen_for_lpad_and_rpad(ctx, &bf.args[1]);
        let eval_ctx = ctx.get_eval_ctx();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(flen);
        add_bin_flag(tp);

        let max_allowed_packet = eval_ctx.get_max_allowed_packet();
        let is_bin = is_binary_str(&bf.args[0].get_type(&*eval_ctx))
            || is_binary_str(&bf.args[2].get_type(&*eval_ctx));
        bf.extra = SigExtra::MaxAllowedPacket { max_allowed_packet };
        if is_bin {
            return Ok(bf.with_sig(&builtinRpadSig));
        }
        let tp = Arc::make_mut(&mut bf.tp);
        let scaled = tp.get_flen().wrapping_mul(4);
        tp.set_flen(if scaled > mysql::MaxBlobWidth {
            mysql::MaxBlobWidth
        } else {
            scaled
        });
        Ok(bf.with_sig(&builtinRpadUTF8Sig))
    }
}

/// evalString evals `RPAD(str, len, padstr)` on binary strings (byte-indexed).
// go: builtinRpadSig.evalString L1
// go: builtinRpadSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinRpadSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinRpadSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, Int, String))]
pub fn rpad(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(str_val) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let str_val = str_val.into_owned();
    let Some(target_length) = args.int(ctx, 1)? else {
        return Ok(None);
    };
    let max_allowed_packet = max_allowed_packet_of(f);
    if (target_length as u64) > max_allowed_packet {
        handle_allowed_packet_overflowed(ctx, "rpad", max_allowed_packet)?;
        return Ok(None);
    }
    let Some(pad_str) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    if target_length < 0
        || target_length > f.tp.get_flen() as i64
        || (str_val.len() < target_length as usize && pad_str.is_empty())
    {
        return Ok(None);
    }
    pad_bytes_into(&str_val, target_length as usize, &pad_str, false, out);
    Ok(Some(()))
}

/// `builtinRpadSig` (go-tipb `ScalarFuncSig_Rpad` = 7050).
pub static builtinRpadSig: SigDesc = SigDesc {
    name: "builtinRpadSig",
    pb_code: 7050,
    vectorized: true,
    drivers: RPAD,
    args_fallback: ArgsFallback::None,
};

/// evalString evals `RPAD(str, len, padstr)` on non-binary strings (UTF-8 rune-indexed).
/// Keeps Go's `wrapping_mul` check for negative lengths (so negative wrapping lengths like `-2^62`
/// or `i64::MIN` still return plain `NULL` without warning 1301), and diverts only non-negative
/// wrapping lengths (`>= 2^62`) to `handle_allowed_packet_overflowed` instead of Go v8.5.8's
/// `strings.Repeat` panic (tidb-rs#1021, R77).
// go: builtinRpadUTF8Sig.evalString L1
// go: builtinRpadUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinRpadUTF8Sig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL; fixes #1021 / R77)
// go: builtinRpadUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, Int, String))]
pub fn rpad_utf8(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(str_val) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let str_val = str_val.into_owned();
    let Some(target_length) = args.int(ctx, 1)? else {
        return Ok(None);
    };
    let max_allowed_packet = max_allowed_packet_of(f);
    let t = target_length as u64;
    let overflowed = t.wrapping_mul(mysql::MaxBytesOfCharacter as u64) > max_allowed_packet
        // R77 (#1021): Go wraps a non-negative len >= 2^62 to a small value and panics in strings.Repeat.
        || (target_length >= 0 && t.checked_mul(mysql::MaxBytesOfCharacter as u64).is_none());
    if overflowed {
        handle_allowed_packet_overflowed(ctx, "rpad", max_allowed_packet)?;
        return Ok(None);
    }
    let Some(pad_str) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let rune_len = go_rune_count(&str_val) as usize;
    let pad_rune_len = go_rune_count(&pad_str) as usize;
    if target_length < 0
        || target_length.saturating_mul(4) > f.tp.get_flen() as i64
        || (rune_len < target_length as usize && pad_rune_len == 0)
    {
        return Ok(None);
    }
    pad_utf8_into(
        &str_val,
        rune_len,
        target_length as usize,
        &pad_str,
        pad_rune_len,
        false,
        out,
    );
    Ok(Some(()))
}

/// `builtinRpadUTF8Sig` (go-tipb `ScalarFuncSig_RpadUTF8` = 7049).
pub static builtinRpadUTF8Sig: SigDesc = SigDesc {
    name: "builtinRpadUTF8Sig",
    pb_code: 7049,
    vectorized: true,
    drivers: RPAD_UTF8,
    args_fallback: ArgsFallback::None,
};
