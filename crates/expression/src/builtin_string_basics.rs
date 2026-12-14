//! go-file: pkg/expression/builtin_string.go
//! go-file: pkg/expression/builtin_string_vec.go
//!
//! String functions (`STR5a`, block D08.6, `specs/D08.6-string-funcs/spec.md`):
//! - `ASCII`: `asciiFunctionClass`, `builtinASCIISig`
//! - `ORD`: `ordFunctionClass`, `builtinOrdSig`, `calcOrd`
//! - `BIN`: `binFunctionClass`, `builtinBinSig`
//! - `OCT`: `octFunctionClass`, `builtinOctIntSig`, `builtinOctStringSig`
//! - `CHAR`: `charFunctionClass`, `builtinCharSig`
//! - `SPACE`: `spaceFunctionClass`, `builtinSpaceSig`
//! - `REPEAT`: `repeatFunctionClass`, `builtinRepeatSig`
//! - `REPLACE`: `replaceFunctionClass`, `builtinReplaceSig`
//! - `SUBSTRING_INDEX`: `substringIndexFunctionClass`, `builtinSubstringIndexSig`
#![allow(non_upper_case_globals)]

use std::io::Write;
use std::sync::Arc;

use tidb_base::gostd::bytes::trim_space;
use tidb_base::{Error, log_warn, mysql};
use tidb_chunk::{Chunk, Column, Row};
use tidb_parser::gocharset;
use tidb_parser::gocharset::encoding::{EncodingUTF8Impl, OpDecode, OpEncode, find_encoding};
use tidb_parser::types::{ETInt, ETString, UnspecifiedLength};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::builtin_string::{
    max_allowed_packet_of, own_args_string_vec_unreachable, set_bin_flag_or_bin_str,
};
use crate::context::{BuildContext, EvalContext, sql_mode, type_ctx};
use crate::errors::{errIncorrectArgs, handle_allowed_packet_overflowed};
use crate::eval::{
    ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigExtra, SigView, rt,
};
use crate::expression::{EvalState, Expr, ExprRef, is_binary_literal};
use tidb_expression_macros::eval_fn;

// ---------------------------------------------------------------- ASCII (STR5a)

/// `asciiFunctionClass`.
#[derive(Debug)]
pub struct AsciiFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `ascii`.
pub static ASCII_CLASS: AsciiFunctionClass = AsciiFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::ASCII,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for AsciiFunctionClass {
    // go: asciiFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(3);
        Ok(bf.with_sig(&builtinASCIISig))
    }
}

/// evalInt evals a `builtinASCIISig`.
// go: builtinASCIISig.evalInt L1
// go: builtinASCIISig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinASCIISig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinASCIISig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn ascii(_ctx: &dyn EvalContext, _f: &impl SigView, val: &[u8]) -> Result<Option<i64>, Error> {
    if val.is_empty() {
        return Ok(Some(0));
    }
    Ok(Some(i64::from(val[0])))
}

/// `builtinASCIISig` (go-tipb `ScalarFuncSig_ASCII` = 7003).
pub static builtinASCIISig: SigDesc = SigDesc {
    name: "builtinASCIISig",
    pb_code: 7003,
    vectorized: true,
    drivers: ASCII,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- ORD (STR5a)

/// `ordFunctionClass`.
#[derive(Debug)]
pub struct OrdFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `ord`.
pub static ORD_CLASS: OrdFunctionClass = OrdFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Ord,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for OrdFunctionClass {
    // go: ordFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(10);
        Ok(bf.with_sig(&builtinOrdSig))
    }
}

/// `calcOrd` computes the big-endian numeric code of the leftmost encoded character bytes.
// go: calcOrd L1
fn calc_ord(left_most: &[u8]) -> i64 {
    let mut result: i64 = 0;
    let mut factor: i64 = 1;
    for &b in left_most.iter().rev() {
        result = result.wrapping_add(i64::from(b).wrapping_mul(factor));
        factor = factor.wrapping_mul(256);
    }
    result
}

/// evalInt evals a `builtinOrdSig`.
// go: builtinOrdSig.evalInt L1
// go: builtinOrdSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinOrdSig.vecEvalInt L2 (the vector driver of this body, M-EVAL)
// go: builtinOrdSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn ord(_ctx: &dyn EvalContext, f: &impl SigView, val: &[u8]) -> Result<Option<i64>, Error> {
    let arg0_tp = f.arg_type(0);
    let enc = find_encoding(arg0_tp.get_charset());
    let w = EncodingUTF8Impl.peek(val).len();
    let (res, err) = enc.transform(&val[..w], OpEncode);
    if err.is_err() {
        // Fallback to the first byte (w > 0 whenever transform errors).
        return Ok(Some(calc_ord(&val[..1])));
    }
    // Only the first character is considered.
    let peek_len = enc.peek(&res).len();
    Ok(Some(calc_ord(&res[..peek_len])))
}

/// `builtinOrdSig` (go-tipb `ScalarFuncSig_Ord` = 7040).
pub static builtinOrdSig: SigDesc = SigDesc {
    name: "builtinOrdSig",
    pb_code: 7040,
    vectorized: true,
    drivers: ORD,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- BIN (STR5a)

/// `binFunctionClass`.
#[derive(Debug)]
pub struct BinFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `bin`.
pub static BIN_CLASS: BinFunctionClass = BinFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Bin,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for BinFunctionClass {
    // go: binFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETInt])?;
        let (chs, cln) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&cln);
        tp.set_flen(64);
        Ok(bf.with_sig(&builtinBinSig))
    }
}

/// evalString evals `BIN(N)`.
// go: builtinBinSig.evalString L1
// go: builtinBinSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinBinSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinBinSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn bin(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let _ = write!(out, "{:b}", val as u64);
    Ok(Some(()))
}

/// `builtinBinSig` (go-tipb `ScalarFuncSig_Bin` = 7002).
pub static builtinBinSig: SigDesc = SigDesc {
    name: "builtinBinSig",
    pb_code: 7002,
    vectorized: true,
    drivers: BIN,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- OCT (STR5a)

/// `octFunctionClass`.
#[derive(Debug)]
pub struct OctFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `oct`.
pub static OCT_CLASS: OctFunctionClass = OctFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Oct,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for OctFunctionClass {
    // go: octFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let is_int = is_binary_literal(&args[0])
            || args[0].get_type(&*ctx.get_eval_ctx()).eval_type() == ETInt;
        let (chs, cln) = ctx.get_charset_info();
        if is_int {
            let mut bf =
                new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETInt])?;
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_charset(&chs);
            tp.set_collate(&cln);
            tp.set_flen(64);
            tp.set_decimal(UnspecifiedLength);
            Ok(bf.with_sig(&builtinOctIntSig))
        } else {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                self.base.func_name,
                args,
                ETString,
                &[ETString],
            )?;
            let tp = Arc::make_mut(&mut bf.tp);
            tp.set_charset(&chs);
            tp.set_collate(&cln);
            tp.set_flen(64);
            tp.set_decimal(UnspecifiedLength);
            Ok(bf.with_sig(&builtinOctStringSig))
        }
    }
}

/// evalString evals `OCT(N)` on integer / binary-literal arguments.
// go: builtinOctIntSig.evalString L1
// go: builtinOctIntSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinOctIntSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinOctIntSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn oct_int(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let _ = write!(out, "{:o}", val as u64);
    Ok(Some(()))
}

/// `builtinOctIntSig` (go-tipb `ScalarFuncSig_OctInt` = 7038).
pub static builtinOctIntSig: SigDesc = SigDesc {
    name: "builtinOctIntSig",
    pb_code: 7038,
    vectorized: true,
    drivers: OCT_INT,
    args_fallback: ArgsFallback::None,
};

/// evalString evals `OCT(N)` on string / non-integer arguments.
// go: builtinOctStringSig.evalString L1
// go: builtinOctStringSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinOctStringSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinOctStringSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn oct_string(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let mut s = crate::util::get_valid_prefix(trim_space(val), 10);
    if s.is_empty() {
        out.push(b'0');
        return Ok(Some(()));
    }
    let mut negative = false;
    if s[0] == b'-' {
        negative = true;
        s = &s[1..];
    }
    // Mirror Go `strconv.ParseUint(val, 10, 64)`: on range overflow, `numVal` is `u64::MAX`
    // and `overflow = true` (skipping the subsequent negation).
    let mut num_val: u64 = 0;
    let mut overflow = false;
    for &b in s {
        let d = u64::from(b - b'0');
        match num_val.checked_mul(10).and_then(|v| v.checked_add(d)) {
            Some(v) => num_val = v,
            None => {
                num_val = u64::MAX;
                overflow = true;
                break;
            }
        }
    }
    if negative && !overflow {
        num_val = num_val.wrapping_neg();
    }
    let _ = write!(out, "{num_val:o}");
    Ok(Some(()))
}

/// `builtinOctStringSig` (go-tipb `ScalarFuncSig_OctString` = 7039).
pub static builtinOctStringSig: SigDesc = SigDesc {
    name: "builtinOctStringSig",
    pb_code: 7039,
    vectorized: true,
    drivers: OCT_STRING,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- CHAR (STR5a)

/// `charFunctionClass`.
#[derive(Debug)]
pub struct CharFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `char_func`.
pub static CHAR_CLASS: CharFunctionClass = CharFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::CharFunc,
        min_args: 2,
        max_args: -1,
    },
};

impl FunctionClass for CharFunctionClass {
    // go: charFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let n_args = args.len();
        let mut arg_tps = vec![ETInt; n_args];
        arg_tps[n_args - 1] = ETString;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let eval_ctx = ctx.get_eval_ctx();
        let last = &bf.args[n_args - 1];
        if !matches!(last.as_ref(), Expr::Constant(_)) {
            let got = format!("{last:?}");
            log_warn!(
                "The last argument in char function must be constant",
                "got" => got.as_str()
            );
            return Err(errIncorrectArgs.clone());
        }
        let charset_opt = last.eval_string(&*eval_ctx, &EvalState::new(), Row::default())?;
        let tp = Arc::make_mut(&mut bf.tp);
        match charset_opt {
            None => {
                tp.set_charset(gocharset::CharsetBin);
                tp.set_collate(gocharset::CollationBin);
                tp.add_flag(mysql::BinaryFlag);
            }
            Some(bytes) => {
                let charset_name = String::from_utf8_lossy(&bytes).into_owned();
                tp.set_charset(&charset_name);
                let default_collate = gocharset::get_default_collation(&charset_name)?;
                tp.set_collate(&default_collate);
            }
        }
        tp.set_flen(4 * (n_args as isize - 1));
        Ok(bf.with_sig(&builtinCharSig))
    }
}

/// `builtinCharSig.convertToBytes` encodes each non-NULL integer argument into 1..=4 big-endian
/// bytes using signed arithmetic right shift, matching Go `builtin_string.go:2358-2369`.
// go: builtinCharSig.convertToBytes L1
fn char_convert_to_bytes(ints: &[i64]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(ints.len());
    for &n in ints.iter().rev() {
        let mut val = n;
        for _ in 0..4 {
            buf.push((val & 0xff) as u8);
            val >>= 8;
            if val == 0 {
                break;
            }
        }
    }
    buf.reverse();
    buf
}

/// evalString evals `CHAR(N,... [USING charset_name])`.
// go: builtinCharSig.evalString L1
// go: builtinCharSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCharSig.vectorized L2 (SigDesc.vectorized)
fn char_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let n_ints = b.args.len() - 1;
    let mut bigints = Vec::with_capacity(n_ints);
    for arg in &b.args[..n_ints] {
        if let Some(val) = arg.eval_int(ctx, st, row)? {
            bigints.push(val);
        }
    }
    let d_bytes = char_convert_to_bytes(&bigints);
    let enc = find_encoding(b.tp.get_charset());
    let (res, err) = enc.transform(&d_bytes, OpDecode);
    if let Err(err) = err {
        type_ctx(ctx).append_warning(err);
        if sql_mode(ctx).has_strict_mode() {
            return Ok(None);
        }
    }
    Ok(Some(res.into_owned()))
}

/// Vectorized `CHAR(N,... [USING charset_name])`: evaluates only `args[0..len-1]` as integers.
// go: builtinCharSig.vecEvalString L1
fn char_vec_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let n_ints = b.args.len() - 1;
    let mut cols: Vec<Column> = Vec::with_capacity(n_ints);
    for j in 0..n_ints {
        let mut col = rt::empty_column();
        eval_arg(j, &mut col)?;
        cols.push(col);
    }
    result.reserve_string(n);
    let enc = find_encoding(b.tp.get_charset());
    let has_strict_mode = sql_mode(ctx).has_strict_mode();
    let mut bigints = Vec::with_capacity(n_ints);
    for i in 0..n {
        bigints.clear();
        for col in &cols {
            if !col.is_null(i) {
                bigints.push(col.get_int64(i));
            }
        }
        let d_bytes = char_convert_to_bytes(&bigints);
        let (res, err) = enc.transform(&d_bytes, OpDecode);
        if let Err(err) = err {
            type_ctx(ctx).append_warning(err);
            if has_strict_mode {
                result.append_null();
                continue;
            }
        }
        result.append_bytes(&res);
    }
    Ok(())
}

/// `builtinCharSig` (go-tipb `ScalarFuncSig_Char` = 7004).
pub static builtinCharSig: SigDesc = SigDesc {
    name: "builtinCharSig",
    pb_code: 7004,
    vectorized: true,
    drivers: SigDrivers::String {
        row: char_eval_string,
        vec: own_args_string_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(char_vec_eval_string),
};

// ---------------------------------------------------------------- SPACE (STR5a)

/// `spaceFunctionClass`.
#[derive(Debug)]
pub struct SpaceFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `space`.
pub static SPACE_CLASS: SpaceFunctionClass = SpaceFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Space,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for SpaceFunctionClass {
    // go: spaceFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETInt])?;
        let (chs, cln) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&cln);
        tp.set_flen(mysql::MaxBlobWidth);
        let max_allowed_packet = ctx.get_eval_ctx().get_max_allowed_packet();
        bf.extra = SigExtra::MaxAllowedPacket { max_allowed_packet };
        Ok(bf.with_sig(&builtinSpaceSig))
    }
}

/// evalString evals `SPACE(N)`.
// go: builtinSpaceSig.evalString L1
// go: builtinSpaceSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinSpaceSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinSpaceSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn space(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    mut x: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if x < 0 {
        x = 0;
    }
    let max_allowed_packet = max_allowed_packet_of(f);
    if (x as u64) > max_allowed_packet {
        handle_allowed_packet_overflowed(ctx, "space", max_allowed_packet)?;
        return Ok(None);
    }
    if x > mysql::MaxBlobWidth as i64 {
        return Ok(None);
    }
    out.resize(out.len() + x as usize, b' ');
    Ok(Some(()))
}

/// `builtinSpaceSig` (go-tipb `ScalarFuncSig_Space` = 7051).
pub static builtinSpaceSig: SigDesc = SigDesc {
    name: "builtinSpaceSig",
    pb_code: 7051,
    vectorized: true,
    drivers: SPACE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- REPEAT (STR5a)

/// `repeatFunctionClass`.
#[derive(Debug)]
pub struct RepeatFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `repeat`.
pub static REPEAT_CLASS: RepeatFunctionClass = RepeatFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Repeat,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for RepeatFunctionClass {
    // go: repeatFunctionClass.getFunction L1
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
        let eval_ctx = ctx.get_eval_ctx();
        let arg0_tp = bf.args[0].get_type(&*eval_ctx);
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(mysql::MaxBlobWidth);
        set_bin_flag_or_bin_str(&arg0_tp, tp);
        let max_allowed_packet = eval_ctx.get_max_allowed_packet();
        bf.extra = SigExtra::MaxAllowedPacket { max_allowed_packet };
        Ok(bf.with_sig(&builtinRepeatSig))
    }
}

/// evalString evals `REPEAT(str, count)`.
/// In vectorized mode (`f.vector()`), mirrors Go `builtin_string_vec.go:117`'s `GetFlen()/num`
/// NULL guard while keeping Go `builtin_string.go:645`'s row-mode behavior unchanged.
// go: builtinRepeatSig.evalString L1
// go: builtinRepeatSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::MaxAllowedPacket)
// go: builtinRepeatSig.vecEvalString L2 (the vector driver of this lazy body, M-EVAL)
// go: builtinRepeatSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, Int))]
pub fn repeat(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(str_val) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let str_val = str_val.into_owned();
    let Some(mut num) = args.int(ctx, 1)? else {
        return Ok(None);
    };
    if num < 1 {
        return Ok(Some(()));
    }
    if num > i32::MAX as i64 {
        num = i32::MAX as i64;
    }
    let byte_len = str_val.len();
    let max_allowed_packet = max_allowed_packet_of(f);
    if (byte_len as u64)
        .checked_mul(num as u64)
        .is_none_or(|total| total > max_allowed_packet)
    {
        handle_allowed_packet_overflowed(ctx, "repeat", max_allowed_packet)?;
        return Ok(None);
    }
    if f.vector() && (byte_len as i64) > (f.tp.get_flen() as i64) / num {
        return Ok(None);
    }
    if byte_len > 0 {
        let count = num as usize;
        out.reserve(byte_len * count);
        for _ in 0..count {
            out.extend_from_slice(&str_val);
        }
    }
    Ok(Some(()))
}

/// `builtinRepeatSig` (go-tipb `ScalarFuncSig_Repeat` = 7043).
pub static builtinRepeatSig: SigDesc = SigDesc {
    name: "builtinRepeatSig",
    pb_code: 7043,
    vectorized: true,
    drivers: REPEAT,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- REPLACE (STR5a)

/// `replaceFunctionClass`.
#[derive(Debug)]
pub struct ReplaceFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `replace`.
pub static REPLACE_CLASS: ReplaceFunctionClass = ReplaceFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Replace,
        min_args: 3,
        max_args: 3,
    },
};

impl ReplaceFunctionClass {
    /// `fixLength` calculates the `flen` of the `REPLACE` return type.
    // go: replaceFunctionClass.fixLength L1
    fn fix_length(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> isize {
        let mut char_len = args[0].get_type(ctx).get_flen();
        let old_str_len = args[1].get_type(ctx).get_flen();
        let diff = args[2].get_type(ctx).get_flen().wrapping_sub(old_str_len);
        if diff > 0 && old_str_len > 0 {
            char_len = char_len.wrapping_add((char_len / old_str_len).wrapping_mul(diff));
        }
        char_len
    }
}

impl FunctionClass for ReplaceFunctionClass {
    // go: replaceFunctionClass.getFunction L1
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
        let eval_ctx = ctx.get_eval_ctx();
        let flen = self.fix_length(&*eval_ctx, &bf.args);
        let arg_tps: Vec<_> = bf.args.iter().map(|a| a.get_type(&*eval_ctx)).collect();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(flen);
        for arg_tp in &arg_tps {
            set_bin_flag_or_bin_str(arg_tp, tp);
        }
        Ok(bf.with_sig(&builtinReplaceSig))
    }
}

/// Finds the first occurrence of non-empty `needle` in `haystack`.
// glue: raw byte substring search for builtinReplaceSig and builtinSubstringIndexSig
fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// evalString evals `REPLACE(str, from_str, to_str)`.
// go: builtinReplaceSig.evalString L1
// go: builtinReplaceSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinReplaceSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinReplaceSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn replace(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    str_val: &[u8],
    old_str: &[u8],
    new_str: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if old_str.is_empty() {
        out.extend_from_slice(str_val);
        return Ok(Some(()));
    }
    let mut rem = str_val;
    while let Some(idx) = find_bytes(rem, old_str) {
        out.extend_from_slice(&rem[..idx]);
        out.extend_from_slice(new_str);
        rem = &rem[idx + old_str.len()..];
    }
    out.extend_from_slice(rem);
    Ok(Some(()))
}

/// `builtinReplaceSig` (go-tipb `ScalarFuncSig_Replace` = 7044).
pub static builtinReplaceSig: SigDesc = SigDesc {
    name: "builtinReplaceSig",
    pb_code: 7044,
    vectorized: true,
    drivers: REPLACE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- SUBSTRING_INDEX (STR5a)

/// `substringIndexFunctionClass`.
#[derive(Debug)]
pub struct SubstringIndexFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `substring_index`.
pub static SUBSTRING_INDEX_CLASS: SubstringIndexFunctionClass = SubstringIndexFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::SubstringIndex,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for SubstringIndexFunctionClass {
    // go: substringIndexFunctionClass.getFunction L1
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
            &[ETString, ETString, ETInt],
        )?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_type = bf.args[0].get_type(&*eval_ctx);
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg_type.get_flen());
        set_bin_flag_or_bin_str(&arg_type, tp);
        Ok(bf.with_sig(&builtinSubstringIndexSig))
    }
}

/// evalString evals `SUBSTRING_INDEX(str, delim, count)`.
// go: builtinSubstringIndexSig.evalString L1
// go: builtinSubstringIndexSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinSubstringIndexSig.vecEvalString L2 (the vector driver of this body, M-EVAL)
// go: builtinSubstringIndexSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn substring_index(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    str_val: &[u8],
    delim: &[u8],
    mut count: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if delim.is_empty() {
        return Ok(Some(()));
    }
    // When count > i64::MAX (unsigned), returns whole string.
    if count < 0 && mysql::has_unsigned_flag(f.arg_type(2).get_flag()) {
        out.extend_from_slice(str_val);
        return Ok(Some(()));
    }
    let mut parts = Vec::new();
    let mut rem = str_val;
    while let Some(idx) = find_bytes(rem, delim) {
        parts.push(&rem[..idx]);
        rem = &rem[idx + delim.len()..];
    }
    parts.push(rem);

    let mut start: usize = 0;
    let mut end: usize = parts.len();
    if count > 0 {
        if (count as usize) < end {
            end = count as usize;
        }
    } else {
        count = count.wrapping_neg();
        if count < 0 {
            // -count overflows i64 (i64::MIN), returns whole string.
            out.extend_from_slice(str_val);
            return Ok(Some(()));
        }
        if (count as usize) < end {
            start = end - (count as usize);
        }
    }
    for (i, part) in parts[start..end].iter().enumerate() {
        if i > 0 {
            out.extend_from_slice(delim);
        }
        out.extend_from_slice(part);
    }
    Ok(Some(()))
}

/// `builtinSubstringIndexSig` (go-tipb `ScalarFuncSig_SubstringIndex` = 7057).
pub static builtinSubstringIndexSig: SigDesc = SigDesc {
    name: "builtinSubstringIndexSig",
    pb_code: 7057,
    vectorized: true,
    drivers: SUBSTRING_INDEX,
    args_fallback: ArgsFallback::None,
};
