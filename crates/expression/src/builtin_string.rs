//! go-file: pkg/expression/builtin_string.go
//! go-file: pkg/expression/builtin_string_vec.go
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

use std::sync::Arc;

use tidb_base::gofmt::Arg;
use tidb_base::gostd::decode_rune;
use tidb_base::{Error, errors, log_debug, mysql};
use tidb_parser::types::{ETInt, ETString, EvalType, FieldType};
use tidb_types::etc::{is_binary_str, is_non_binary_str};
use tidb_types::field_type::set_bin_chs_cln_flag;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext};
use crate::errors::handle_allowed_packet_overflowed;
use crate::eval::{Args, BuiltinFunc, SigDesc, SigExtra, SigView};
use crate::expression::ExprRef;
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
