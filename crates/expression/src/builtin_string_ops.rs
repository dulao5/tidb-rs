//! go-file: pkg/expression/builtin_string.go
//! go-file: pkg/expression/builtin_string_vec.go
//!
//! String functions (`STR5b`, block D08.6, `specs/D08.6-string-funcs/spec.md`):
//! - `INSERT`: `insertFunctionClass`, `builtinInsertSig`, `builtinInsertUTF8Sig`
//! - `EXPORT_SET`: `exportSetFunctionClass`, `exportSet`, `builtinExportSet{3,4,5}ArgSig`
//! - `MAKE_SET`: `makeSetFunctionClass`, `builtinMakeSetSig`
//! - `STRCMP`: `strcmpFunctionClass`, `builtinStrcmpSig`
//! - `TRANSLATE`: `translateFunctionClass`, `buildTranslateMap4Binary`, `buildTranslateMap4UTF8`,
//!   `builtinTranslateBinarySig`, `builtinTranslateUTF8Sig`
//! - `CONVERT`: `convertFunctionClass`, `builtinConvertSig`, `vecEvalStringConvertBinary`
//! - `LOAD_FILE`: `loadFileFunctionClass`, `builtinLoadFileSig`
#![allow(non_upper_case_globals)]

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::gostd::decode_rune;
use tidb_base::{Error, go_args, mysql};
use tidb_chunk::{Chunk, Column, Row};
use tidb_parser::gocharset;
use tidb_parser::gocharset::encoding::{
    OpDecode, OpDecodeReplace, OpEncode, OpReplaceNoErr, find_encoding, is_supported_encoding,
};
use tidb_parser::types::{ETInt, ETString};
use tidb_types::etc::{FieldType, is_binary_str};
use tidb_types::field_type::set_bin_chs_cln_flag;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::builtin_string::{
    add_bin_flag, max_allowed_packet_of, own_args_string_vec_unreachable, set_bin_flag_or_bin_str,
};
use crate::collation::{ASCII, CoercibilityImplicit, UNICODE};
use crate::context::{BuildContext, EvalContext};
use crate::errors::{errIncorrectArgs, errUnknownCharacterSet, handle_allowed_packet_overflowed};
use crate::eval::{
    ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigExtra, SigView, rt,
};
use crate::expression::{EvalState, Expr, ExprRef};
use tidb_expression_macros::eval_fn;

/// Decodes raw bytes into Go runes (`[]rune(str)`), mapping invalid UTF-8 bytes to `U+FFFD`
/// one byte at a time via `decode_rune`.
// glue: Go []rune(str) decoder shared by INSERT UTF8 and TRANSLATE UTF8
fn decode_go_runes(bytes: &[u8]) -> Vec<char> {
    if let Ok(s) = std::str::from_utf8(bytes) {
        return s.chars().collect();
    }
    let mut runes = Vec::with_capacity(bytes.len());
    let mut rem = bytes;
    while !rem.is_empty() {
        let (ch, width) = decode_rune(rem);
        runes.push(ch);
        rem = &rem[width.max(1)..];
    }
    runes
}

// ---------------------------------------------------------------- INSERT (STR5b)

/// `insertFunctionClass`.
#[derive(Debug)]
pub struct InsertFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `insert_func`.
pub static INSERT_CLASS: InsertFunctionClass = InsertFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::InsertFunc,
        min_args: 4,
        max_args: 4,
    },
};

impl FunctionClass for InsertFunctionClass {
    // go: insertFunctionClass.getFunction L1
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
            &[ETString, ETInt, ETInt, ETString],
        )?;
        {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_flen(mysql::MaxBlobWidth);
            add_bin_flag(tp);
        }
        bf.extra = SigExtra::MaxAllowedPacket {
            max_allowed_packet: ctx.get_eval_ctx().get_max_allowed_packet(),
        };
        let sig = if is_binary_str(&bf.tp) {
            &builtinInsertSig
        } else {
            &builtinInsertUTF8Sig
        };
        Ok(bf.with_sig(sig))
    }
}

/// `evalString` evaluates `INSERT(str, pos, len, newstr)` on binary strings (byte-indexed).
// go: builtinInsertSig.evalString L1
// go: builtinInsertSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinInsertSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinInsertSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, Int, Int, String))]
pub fn insert_bytes(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(str_val) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let str_val = str_val.into_owned();
    let Some(pos) = args.int(ctx, 1)? else {
        return Ok(None);
    };
    let Some(mut length) = args.int(ctx, 2)? else {
        return Ok(None);
    };
    let Some(newstr) = args.string(ctx, 3)? else {
        return Ok(None);
    };
    let str_length = str_val.len() as i64;
    if pos < 1 || pos > str_length {
        out.extend_from_slice(&str_val);
        return Ok(Some(()));
    }
    if length > str_length - pos + 1 || length < 0 {
        length = str_length - pos + 1;
    }
    let max_allowed_packet = max_allowed_packet_of(f);
    let total = ((str_length - length) as u64).checked_add(newstr.len() as u64);
    if total.is_none_or(|n| n > max_allowed_packet) {
        handle_allowed_packet_overflowed(ctx, "insert", max_allowed_packet)?;
        return Ok(None);
    }
    let head_end = (pos - 1) as usize;
    let tail_start = (pos + length - 1) as usize;
    out.reserve(head_end + newstr.len() + (str_val.len() - tail_start));
    out.extend_from_slice(&str_val[..head_end]);
    out.extend_from_slice(&newstr);
    out.extend_from_slice(&str_val[tail_start..]);
    Ok(Some(()))
}

/// `builtinInsertSig` (go-tipb `ScalarFuncSig_Insert` = 7023).
pub static builtinInsertSig: SigDesc = SigDesc {
    name: "builtinInsertSig",
    pb_code: 7023,
    vectorized: true,
    drivers: INSERT_BYTES,
    args_fallback: ArgsFallback::None,
};

/// `evalString` evaluates `INSERT(str, pos, len, newstr)` on non-binary strings (rune-indexed).
// go: builtinInsertUTF8Sig.evalString L1
// go: builtinInsertUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinInsertUTF8Sig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinInsertUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, Int, Int, String))]
pub fn insert_utf8(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(str_val) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let str_val = str_val.into_owned();
    let Some(pos) = args.int(ctx, 1)? else {
        return Ok(None);
    };
    let Some(mut length) = args.int(ctx, 2)? else {
        return Ok(None);
    };
    let Some(newstr) = args.string(ctx, 3)? else {
        return Ok(None);
    };
    let runes = decode_go_runes(&str_val);
    let rune_length = runes.len() as i64;
    if pos < 1 || pos > rune_length {
        out.extend_from_slice(&str_val);
        return Ok(Some(()));
    }
    if length > rune_length - pos + 1 || length < 0 {
        length = rune_length - pos + 1;
    }
    let head_end = (pos - 1) as usize;
    let tail_start = (pos + length - 1) as usize;
    let str_head: String = runes[..head_end].iter().collect();
    let str_tail: String = runes[tail_start..].iter().collect();
    let max_allowed_packet = max_allowed_packet_of(f);
    let total = (str_head.len() as u64)
        .checked_add(newstr.len() as u64)
        .and_then(|n| n.checked_add(str_tail.len() as u64));
    if total.is_none_or(|n| n > max_allowed_packet) {
        handle_allowed_packet_overflowed(ctx, "insert", max_allowed_packet)?;
        return Ok(None);
    }
    out.reserve(str_head.len() + newstr.len() + str_tail.len());
    out.extend_from_slice(str_head.as_bytes());
    out.extend_from_slice(&newstr);
    out.extend_from_slice(str_tail.as_bytes());
    Ok(Some(()))
}

/// `builtinInsertUTF8Sig` (go-tipb `ScalarFuncSig_InsertUTF8` = 7022).
pub static builtinInsertUTF8Sig: SigDesc = SigDesc {
    name: "builtinInsertUTF8Sig",
    pb_code: 7022,
    vectorized: true,
    drivers: INSERT_UTF8,
    args_fallback: ArgsFallback::None,
};

// ------------------------------------------------------------ EXPORT_SET (STR5b)

/// `exportSetFunctionClass`.
#[derive(Debug)]
pub struct ExportSetFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `export_set`.
pub static EXPORT_SET_CLASS: ExportSetFunctionClass = ExportSetFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::ExportSet,
        min_args: 3,
        max_args: 5,
    },
};

impl FunctionClass for ExportSetFunctionClass {
    // go: exportSetFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut arg_tps = Vec::with_capacity(5);
        arg_tps.extend_from_slice(&[ETInt, ETString, ETString]);
        if args.len() > 3 {
            arg_tps.push(ETString);
        }
        if args.len() > 4 {
            arg_tps.push(ETInt);
        }
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let ev = ctx.get_eval_ctx();
        let ev = &*ev;
        let mut l = bf.args[1].get_type(ev).get_flen();
        let l2 = bf.args[2].get_type(ev).get_flen();
        if l2 > l {
            l = l2;
        }
        let sep_l = if bf.args.len() > 3 {
            bf.args[3].get_type(ev).get_flen()
        } else {
            1
        };
        Arc::make_mut(&mut bf.tp).set_flen(
            l.wrapping_mul(64)
                .wrapping_add(sep_l.wrapping_mul(63))
                .wrapping_mul(4),
        );
        let sig = match bf.args.len() {
            3 => &builtinExportSet3ArgSig,
            4 => &builtinExportSet4ArgSig,
            _ => &builtinExportSet5ArgSig,
        };
        Ok(bf.with_sig(sig))
    }
}

/// `exportSet` evaluates `EXPORT_SET(bits, on, off, separator, number_of_bits)`.
///
/// Uses unsigned bit test `((bits as u64) & (1u64 << i)) != 0` so bit 63 is tested accurately
/// instead of Go TiDB v8.5.8's signed `(bits & (1 << i)) > 0` bug (ruling R78 / #1130).
// go: exportSet L2 (R78 / #1130: unsigned bit 63 test != 0 instead of signed > 0)
fn export_set(
    bits: i64,
    on: &[u8],
    off: &[u8],
    separator: &[u8],
    number_of_bits: i64,
    out: &mut Vec<u8>,
) {
    let n = number_of_bits as u64;
    let bits_u = bits as u64;
    for i in 0..n {
        if (bits_u & (1u64 << i)) != 0 {
            out.extend_from_slice(on);
        } else {
            out.extend_from_slice(off);
        }
        if i + 1 < n {
            out.extend_from_slice(separator);
        }
    }
}

/// `evalString` evaluates 3-arg `EXPORT_SET(bits, on, off)`.
// go: builtinExportSet3ArgSig.evalString L1
// go: builtinExportSet3ArgSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinExportSet3ArgSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinExportSet3ArgSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(Int, String, String))]
pub fn export_set_3arg(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(bits) = args.int(ctx, 0)? else {
        return Ok(None);
    };
    let Some(on) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let on = on.into_owned();
    let Some(off) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    export_set(bits, &on, &off, b",", 64, out);
    Ok(Some(()))
}

/// `builtinExportSet3ArgSig` (go-tipb `ScalarFuncSig_ExportSet3Arg` = 7010).
pub static builtinExportSet3ArgSig: SigDesc = SigDesc {
    name: "builtinExportSet3ArgSig",
    pb_code: 7010,
    vectorized: true,
    drivers: EXPORT_SET_3ARG,
    args_fallback: ArgsFallback::None,
};

/// `evalString` evaluates 4-arg `EXPORT_SET(bits, on, off, separator)`.
// go: builtinExportSet4ArgSig.evalString L1
// go: builtinExportSet4ArgSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinExportSet4ArgSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinExportSet4ArgSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(Int, String, String, String))]
pub fn export_set_4arg(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(bits) = args.int(ctx, 0)? else {
        return Ok(None);
    };
    let Some(on) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let on = on.into_owned();
    let Some(off) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let off = off.into_owned();
    let Some(separator) = args.string(ctx, 3)? else {
        return Ok(None);
    };
    export_set(bits, &on, &off, &separator, 64, out);
    Ok(Some(()))
}

/// `builtinExportSet4ArgSig` (go-tipb `ScalarFuncSig_ExportSet4Arg` = 7011).
pub static builtinExportSet4ArgSig: SigDesc = SigDesc {
    name: "builtinExportSet4ArgSig",
    pb_code: 7011,
    vectorized: true,
    drivers: EXPORT_SET_4ARG,
    args_fallback: ArgsFallback::None,
};

/// `evalString` evaluates 5-arg `EXPORT_SET(bits, on, off, separator, number_of_bits)`.
// go: builtinExportSet5ArgSig.evalString L1
// go: builtinExportSet5ArgSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinExportSet5ArgSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinExportSet5ArgSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(Int, String, String, String, Int))]
pub fn export_set_5arg(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(bits) = args.int(ctx, 0)? else {
        return Ok(None);
    };
    let Some(on) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let on = on.into_owned();
    let Some(off) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let off = off.into_owned();
    let Some(separator) = args.string(ctx, 3)? else {
        return Ok(None);
    };
    let separator = separator.into_owned();
    let Some(mut number_of_bits) = args.int(ctx, 4)? else {
        return Ok(None);
    };
    if !(0..=64).contains(&number_of_bits) {
        number_of_bits = 64;
    }
    export_set(bits, &on, &off, &separator, number_of_bits, out);
    Ok(Some(()))
}

/// `builtinExportSet5ArgSig` (go-tipb `ScalarFuncSig_ExportSet5Arg` = 7012).
pub static builtinExportSet5ArgSig: SigDesc = SigDesc {
    name: "builtinExportSet5ArgSig",
    pb_code: 7012,
    vectorized: true,
    drivers: EXPORT_SET_5ARG,
    args_fallback: ArgsFallback::None,
};

// -------------------------------------------------------------- MAKE_SET (STR5b)

/// `makeSetFunctionClass`.
#[derive(Debug)]
pub struct MakeSetFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `make_set`.
pub static MAKE_SET_CLASS: MakeSetFunctionClass = MakeSetFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::MakeSet,
        min_args: 2,
        max_args: -1,
    },
};

impl MakeSetFunctionClass {
    // go: makeSetFunctionClass.getFlen L1
    fn get_flen(&self, ctx: &dyn BuildContext, args: &[ExprRef]) -> isize {
        let ev = ctx.get_eval_ctx();
        let ev = &*ev;
        let mut flen: isize = 0;
        let mut count: isize = 0;
        if let Expr::Constant(c) = args[0].as_ref()
            && let Ok(Some(bits)) = c.eval_int(ev, &EvalState::new(), Row::default())
        {
            let bits_u = bits as u64;
            for (j, arg) in args[1..].iter().enumerate() {
                if 1u64
                    .checked_shl(j as u32)
                    .is_some_and(|mask| (bits_u & mask) != 0)
                {
                    flen = flen.wrapping_add(arg.get_type(ev).get_flen());
                    count += 1;
                }
            }
            if count > 0 {
                flen = flen.wrapping_add(count - 1);
            }
            return flen;
        }
        for arg in &args[1..] {
            flen = flen.wrapping_add(arg.get_type(ev).get_flen());
        }
        flen.wrapping_add(args.len() as isize - 2)
    }
}

impl FunctionClass for MakeSetFunctionClass {
    // go: makeSetFunctionClass.getFunction L1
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
        let flen = self.get_flen(ctx, &bf.args);
        {
            let tp = Arc::make_mut(&mut bf.tp);
            add_bin_flag(tp);
            tp.set_flen(flen.min(mysql::MaxBlobWidth));
        }
        Ok(bf.with_sig(&builtinMakeSetSig))
    }
}

/// `evalString` evaluates `MAKE_SET(bits, str1, str2, ...)`.
// go: builtinMakeSetSig.evalString L1
// go: builtinMakeSetSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinMakeSetSig.vectorized L2 (SigDesc.vectorized)
fn make_set_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(bits) = b.args[0].eval_int(ctx, st, row)? else {
        return Ok(None);
    };
    let bits_u = bits as u64;
    let mut out = Vec::new();
    let mut first = true;
    for (j, arg) in b.args[1..].iter().enumerate() {
        let Some(mask) = 1u64.checked_shl(j as u32) else {
            break;
        };
        if (bits_u & mask) == 0 {
            continue;
        }
        if let Some(s) = arg.eval_string(ctx, st, row)? {
            if !first {
                out.push(b',');
            }
            out.extend_from_slice(&s);
            first = false;
        }
    }
    Ok(Some(out))
}

/// `vecEvalString` evaluates `MAKE_SET(bits, str1, str2, ...)` eagerly across all arguments.
// go: builtinMakeSetSig.vecEvalString L1
fn make_set_vec_eval_string(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let nr = input.num_rows();
    let mut bits_col = rt::empty_column();
    eval_arg(0, &mut bits_col)?;
    let n_strs = b.args.len() - 1;
    let mut str_cols: Vec<Column> = Vec::with_capacity(n_strs);
    for j in 0..n_strs {
        let mut col = rt::empty_column();
        eval_arg(j + 1, &mut col)?;
        str_cols.push(col);
    }
    result.reserve_string(nr);
    let mut buf = Vec::new();
    for i in 0..nr {
        if bits_col.is_null(i) {
            result.append_null();
            continue;
        }
        let bits_u = bits_col.get_int64(i) as u64;
        buf.clear();
        let mut first = true;
        for (j, col) in str_cols.iter().enumerate() {
            let Some(mask) = 1u64.checked_shl(j as u32) else {
                break;
            };
            if col.is_null(i) || (bits_u & mask) == 0 {
                continue;
            }
            if !first {
                buf.push(b',');
            }
            buf.extend_from_slice(col.get_bytes(i));
            first = false;
        }
        result.append_bytes(&buf);
    }
    Ok(())
}

/// `builtinMakeSetSig` (go-tipb `ScalarFuncSig_MakeSet` = 7037).
pub static builtinMakeSetSig: SigDesc = SigDesc {
    name: "builtinMakeSetSig",
    pb_code: 7037,
    vectorized: true,
    drivers: SigDrivers::String {
        row: make_set_eval_string,
        vec: own_args_string_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(make_set_vec_eval_string),
};

// ---------------------------------------------------------------- STRCMP (STR5b)

/// `strcmpFunctionClass`.
#[derive(Debug)]
pub struct StrcmpFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `strcmp`.
pub static STRCMP_CLASS: StrcmpFunctionClass = StrcmpFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Strcmp,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for StrcmpFunctionClass {
    // go: strcmpFunctionClass.getFunction L1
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
        {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_flen(2);
            set_bin_chs_cln_flag(tp);
        }
        Ok(bf.with_sig(&builtinStrcmpSig))
    }
}

/// `evalInt` evaluates `STRCMP(expr1, expr2)` under the derived collation.
// go: builtinStrcmpSig.evalInt L1
// go: builtinStrcmpSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinStrcmpSig.vecEvalInt L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinStrcmpSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(String, String))]
pub fn strcmp(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(left) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let left = left.into_owned();
    let Some(right) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let res = tidb_types::compare::compare_string(&left, &right, &f.collation_info.collation);
    Ok(Some(res as i64))
}

/// `builtinStrcmpSig` (go-tipb `ScalarFuncSig_Strcmp` = 7052).
pub static builtinStrcmpSig: SigDesc = SigDesc {
    name: "builtinStrcmpSig",
    pb_code: 7052,
    vectorized: true,
    drivers: STRCMP,
    args_fallback: ArgsFallback::None,
};

// ------------------------------------------------------------- TRANSLATE (STR5b)

/// Sentinel value for deleted bytes in `build_translate_map_4_binary` (Go `invalidByte = 256`).
const INVALID_BYTE: u16 = 256;
/// Sentinel value for unmapped bytes in `build_translate_map_4_binary`.
const UNMAPPED_BYTE: u16 = 257;

/// `translateFunctionClass`.
#[derive(Debug)]
pub struct TranslateFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `translate`.
pub static TRANSLATE_CLASS: TranslateFunctionClass = TranslateFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Translate,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for TranslateFunctionClass {
    // go: translateFunctionClass.getFunction L1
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
            &[ETString, ETString, ETString],
        )?;
        let ev = ctx.get_eval_ctx();
        let ev = &*ev;
        let arg0_tp = bf.args[0].get_type(ev).into_owned();
        let is_bin = is_binary_str(&arg0_tp)
            || is_binary_str(&bf.args[1].get_type(ev))
            || is_binary_str(&bf.args[2].get_type(ev));
        {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_flen(arg0_tp.get_flen());
            set_bin_flag_or_bin_str(&arg0_tp, tp);
        }
        let sig = if is_bin {
            &builtinTranslateBinarySig
        } else {
            &builtinTranslateUTF8Sig
        };
        Ok(bf.with_sig(sig))
    }
}

/// Builds the byte translation table (`from[i] -> to[i]`, or `INVALID_BYTE` to delete), scanning
/// backwards so the first occurrence of a byte in `from` wins.
// go: buildTranslateMap4Binary L1
fn build_translate_map_4_binary(from: &[u8], to: &[u8]) -> [u16; 256] {
    let mut mp = [UNMAPPED_BYTE; 256];
    let len_from = from.len();
    let len_to = to.len();
    let min_len = len_from.min(len_to);
    for &b in from[min_len..len_from].iter().rev() {
        mp[b as usize] = INVALID_BYTE;
    }
    for idx in (0..min_len).rev() {
        mp[from[idx] as usize] = u16::from(to[idx]);
    }
    mp
}

/// Builds the Unicode rune translation map (`from[i] -> Some(to[i])`, or `None` to delete),
/// scanning backwards so the first occurrence of a rune in `from` wins.
// go: buildTranslateMap4UTF8 L1
fn build_translate_map_4_utf8(from: &[char], to: &[char]) -> HashMap<char, Option<char>> {
    let len_from = from.len();
    let len_to = to.len();
    let min_len = len_from.min(len_to);
    let mut mp = HashMap::with_capacity(len_from);
    for &ch in from[min_len..len_from].iter().rev() {
        mp.insert(ch, None);
    }
    for idx in (0..min_len).rev() {
        mp.insert(from[idx], Some(to[idx]));
    }
    mp
}

/// `evalString` evaluates `TRANSLATE(expr, from_string, to_string)` for binary strings.
///
/// Ruling R79 (#1132): Go v8.5.8's `builtinTranslateBinarySig.vecEvalString` unconditionally
/// indexes `buf1.GetString(0)` / `buf2.GetString(0)` when `from` and `to` are non-NULL constants,
/// panicking on empty chunks (`n == 0`); the `#[eval_fn]` vectorized driver loops `0..n` and
/// returns an empty result cleanly without panicking.
// go: builtinTranslateBinarySig.evalString L1
// go: builtinTranslateBinarySig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTranslateBinarySig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinTranslateBinarySig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, String, String))]
pub fn translate_binary(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(src) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let src = src.into_owned();
    let Some(from) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let from = from.into_owned();
    let Some(to) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let mp = build_translate_map_4_binary(&from, &to);
    out.reserve(src.len());
    for &b in &src {
        match mp[b as usize] {
            UNMAPPED_BYTE => out.push(b),
            INVALID_BYTE => {}
            mapped => out.push(mapped as u8),
        }
    }
    Ok(Some(()))
}

/// `builtinTranslateBinarySig` (`pbCode = 0`, never pushed to TiKV).
pub static builtinTranslateBinarySig: SigDesc = SigDesc {
    name: "builtinTranslateBinarySig",
    pb_code: 0,
    vectorized: true,
    drivers: TRANSLATE_BINARY,
    args_fallback: ArgsFallback::None,
};

/// `evalString` evaluates `TRANSLATE(expr, from_string, to_string)` for UTF-8 strings.
///
/// Ruling R79 (#1132): avoids Go v8.5.8's empty-chunk `buf1.GetString(0)` panic in
/// `builtinTranslateUTF8Sig.vecEvalString` (same as `translate_binary` above).
// go: builtinTranslateUTF8Sig.evalString L1
// go: builtinTranslateUTF8Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTranslateUTF8Sig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinTranslateUTF8Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, String, String))]
pub fn translate_utf8(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(src) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let src = src.into_owned();
    let Some(from) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let from = from.into_owned();
    let Some(to) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let from_runes = decode_go_runes(&from);
    let to_runes = decode_go_runes(&to);
    let mp = build_translate_map_4_utf8(&from_runes, &to_runes);
    let mut rem = src.as_slice();
    let mut utf8_buf = [0u8; 4];
    while !rem.is_empty() {
        let (ch, width) = decode_rune(rem);
        rem = &rem[width.max(1)..];
        match mp.get(&ch) {
            Some(Some(mapped)) => {
                out.extend_from_slice(mapped.encode_utf8(&mut utf8_buf).as_bytes())
            }
            Some(None) => {}
            None => out.extend_from_slice(ch.encode_utf8(&mut utf8_buf).as_bytes()),
        }
    }
    Ok(Some(()))
}

/// `builtinTranslateUTF8Sig` (`pbCode = 0`, never pushed to TiKV).
pub static builtinTranslateUTF8Sig: SigDesc = SigDesc {
    name: "builtinTranslateUTF8Sig",
    pb_code: 0,
    vectorized: true,
    drivers: TRANSLATE_UTF8,
    args_fallback: ArgsFallback::None,
};

// --------------------------------------------------------------- CONVERT (STR5b)

/// `convertFunctionClass` (`CONVERT(expr USING transcoding_name)`).
#[derive(Debug)]
pub struct ConvertFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `convert`.
pub static CONVERT_CLASS: ConvertFunctionClass = ConvertFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Convert,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for ConvertFunctionClass {
    // go: convertFunctionClass.getFunction L1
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
        let Expr::Constant(charset_arg) = bf.args[1].as_ref() else {
            return Err(errIncorrectArgs.gen_with_stack_by_args(go_args!["charset"]));
        };
        let transcoding_bytes = charset_arg.value.get_string();
        let lower = String::from_utf8_lossy(transcoding_bytes).to_ascii_lowercase();
        let default_collate = match gocharset::get_default_collation(&lower) {
            Ok(col) => col,
            Err(_) => {
                return Err(errUnknownCharacterSet.gen_with_stack_by_args(vec![
                    tidb_base::gofmt::Arg::Str(std::borrow::Cow::Owned(transcoding_bytes.to_vec())),
                ]));
            }
        };
        {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_charset(&lower);
            tp.set_collate(&default_collate);
            if is_binary_str(tp) {
                set_bin_chs_cln_flag(tp);
            } else {
                tp.del_flag(mysql::BinaryFlag);
            }
            tp.set_flen(mysql::MaxBlobWidth);
        }
        bf.collation_info.set_coercibility(CoercibilityImplicit);
        if lower == gocharset::CharsetASCII {
            bf.collation_info.set_repertoire(ASCII);
        } else {
            bf.collation_info.set_repertoire(UNICODE);
        }
        Ok(bf.with_sig(&builtinConvertSig))
    }
}

/// Helper for vectorized `CONVERT` when either source or target is binary (Go `vecEvalStringConvertBinary`).
///
/// Returns `None` if neither `arg_tp` nor `result_tp` is binary; otherwise returns `Some(Some(bytes))`
/// or `Some(None)` (which maps to SQL `NULL` in vectorized mode, matching Go `builtin_string_vec.go:759-764`).
// go: vecEvalStringConvertBinary L1
fn vec_eval_string_convert_binary(
    expr: &[u8],
    arg_tp: &FieldType,
    result_tp: &FieldType,
) -> Option<Option<Vec<u8>>> {
    let (chs, op) = if is_binary_str(arg_tp) {
        (result_tp.get_charset(), OpDecode)
    } else if is_binary_str(result_tp) {
        (arg_tp.get_charset(), OpEncode)
    } else {
        return None;
    };
    let enc = find_encoding(chs);
    let (val, err) = enc.transform(expr, op);
    if err.is_err() {
        Some(None)
    } else {
        Some(Some(val.into_owned()))
    }
}

/// `evalString` / `vecEvalString` evaluates `CONVERT(expr USING transcoding_name)`.
// go: builtinConvertSig.evalString L1
// go: builtinConvertSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinConvertSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinConvertSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String))]
pub fn convert_using(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(expr) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let arg_tp = f.arg_type(0);
    let result_tp = &*f.tp;
    if !f.vector() {
        if !is_supported_encoding(result_tp.get_charset()) {
            return Err(errUnknownCharacterSet
                .gen_with_stack_by_args(go_args![result_tp.get_charset().to_owned()]));
        }
        if is_binary_str(&arg_tp) {
            let enc = find_encoding(result_tp.get_charset());
            let (ret, err) = enc.transform(&expr, OpDecodeReplace);
            if err.is_err() {
                return Ok(None);
            }
            out.extend_from_slice(&ret);
            return Ok(Some(()));
        }
        if is_binary_str(result_tp) {
            let enc = find_encoding(arg_tp.get_charset());
            let (ret, err) = enc.transform(&expr, OpEncode);
            err?;
            out.extend_from_slice(&ret);
            return Ok(Some(()));
        }
    } else if let Some(converted) = vec_eval_string_convert_binary(&expr, &arg_tp, result_tp) {
        let Some(bytes) = converted else {
            return Ok(None);
        };
        out.extend_from_slice(&bytes);
        return Ok(Some(()));
    }
    let enc = find_encoding(result_tp.get_charset());
    if !enc.is_valid(&expr) {
        let (replaced, _) = enc.transform(&expr, OpReplaceNoErr);
        out.extend_from_slice(&replaced);
    } else {
        out.extend_from_slice(&expr);
    }
    Ok(Some(()))
}

/// `builtinConvertSig` (go-tipb `ScalarFuncSig_Convert` = 7008).
pub static builtinConvertSig: SigDesc = SigDesc {
    name: "builtinConvertSig",
    pb_code: 7008,
    vectorized: true,
    drivers: CONVERT_USING,
    args_fallback: ArgsFallback::None,
};

// ------------------------------------------------------------- LOAD_FILE (STR5b)

/// `loadFileFunctionClass`.
#[derive(Debug)]
pub struct LoadFileFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `load_file`.
pub static LOAD_FILE_CLASS: LoadFileFunctionClass = LoadFileFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::LoadFile,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for LoadFileFunctionClass {
    // go: loadFileFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let (chs, cln) = ctx.get_charset_info();
        {
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_charset(&chs);
            tp.set_collate(&cln);
            tp.set_flen(64);
        }
        Ok(bf.with_sig(&builtinLoadFileSig))
    }
}

/// `evalString` evaluates `LOAD_FILE(file_name)`.
///
/// Go TiDB v8.5.8 (`pkg/expression/builtin_string.go:3840-3846`) intentionally disables server
/// filesystem access in `LOAD_FILE` (there is no `secure_file_priv` sysvar and no `FILE`
/// privilege check): it evaluates `args[0]` to propagate any argument evaluation error and
/// unconditionally returns `NULL`.
// go: builtinLoadFileSig.evalString L1
// go: builtinLoadFileSig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(String, lazy, args(String), novec)]
pub fn load_file(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    _out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(_path) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    Ok(None)
}

/// `builtinLoadFileSig` (`pbCode = 0`, non-vectorized, never pushed to TiKV).
pub static builtinLoadFileSig: SigDesc = SigDesc {
    name: "builtinLoadFileSig",
    pb_code: 0,
    vectorized: false,
    drivers: LOAD_FILE,
    args_fallback: ArgsFallback::None,
};
