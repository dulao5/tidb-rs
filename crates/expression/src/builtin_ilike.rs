//! go-file: pkg/expression/builtin_ilike.go
//! go-file: pkg/expression/builtin_ilike_vec.go
//!
//! `ILIKE` (block D08.6 `STR6a`, `specs/D08.6-string-funcs/spec.md`):
//! `ilikeFunctionClass` and `builtinIlikeSig` (row + vectorized evaluation using
//! ASCII-only lowering and binary wildcard matching).
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::{Error, go_args};
use tidb_chunk::{Chunk, Column, Row};
use tidb_parser::types::{ETInt, ETString};
use tidb_types::collate::{self, WildcardPattern};
use tidb_types::stringutil;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_regexp::{
    FuncParam, build_string_param, own_args_int_vec_unreachable, release_buffers,
};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext};
use crate::errors::ErrRegexp;
use crate::eval::{ArgColumnFn, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, rt};
use crate::expression::{ConstStrict, EvalState, ExprRef};

/// `ilikeFunctionClass`.
#[derive(Debug)]
pub struct IlikeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `ilike`.
pub static ILIKE_CLASS: IlikeFunctionClass = IlikeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Ilike,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for IlikeFunctionClass {
    // go: pkg/expression/builtin_ilike.go ilikeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tp = [ETString, ETString, ETInt];
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &arg_tp)?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinIlikeSig))
    }
}

/// Lowers ASCII alphabetic bytes across a string column (`LowerAlphaASCII`).
// go: pkg/expression/builtin_ilike_vec.go LowerAlphaASCII L1
fn lower_alpha_ascii(src: &Column, row_num: usize) -> Column {
    let mut out = rt::empty_column();
    out.reserve_string(row_num);
    for i in 0..row_num {
        if src.is_null(i) {
            out.append_null();
        } else {
            let mut bytes = src.get_bytes(i).to_vec();
            stringutil::lower_one_string(&mut bytes);
            out.append_bytes(&bytes);
        }
    }
    out
}

/// Lowers ASCII alphabetic bytes across a pattern column excluding the escape char
/// (`LowerAlphaASCIIExcludeEscapeChar`).
// go: pkg/expression/builtin_ilike_vec.go LowerAlphaASCIIExcludeEscapeChar L2 (skips calling lower_one_string_exclude_escape_char on NULL rows; unobservable because merge_nulls masks NULL pattern rows)
fn lower_alpha_ascii_exclude_escape_char(
    src: &Column,
    row_num: usize,
    excluded_char: i64,
) -> (Column, i64) {
    let mut actual_escape = excluded_char;
    let mut out = rt::empty_column();
    out.reserve_string(row_num);
    for i in 0..row_num {
        if src.is_null(i) {
            out.append_null();
        } else {
            let mut bytes = src.get_bytes(i).to_vec();
            actual_escape = i64::from(stringutil::lower_one_string_exclude_escape_char(
                &mut bytes,
                excluded_char as u8,
            ));
            out.append_bytes(&bytes);
        }
    }
    (out, actual_escape)
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.canMemorize L1
fn can_memorize(param: &FuncParam) -> bool {
    param.get_col().is_none()
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.tryToVecMemorize L2 (compiles WildcardPattern once per chunk without cross-chunk patternCache; WildcardPattern::compile is infallible and pure)
fn try_to_vec_memorize(
    b: &BuiltinFunc,
    param: &FuncParam,
    escape: i64,
) -> Option<Box<dyn WildcardPattern>> {
    if !can_memorize(param) {
        return None;
    }
    let mut pattern = collate::convert_and_get_bin_collator(&b.collation_info.collation).pattern();
    pattern.compile(param.get_string_val(0), escape as u8);
    Some(pattern)
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.getEscape L2 (uses resize_int64(row_num, true) instead of Go's fillNullStringIntoResult on an Int64 column; Result<Option<i64>, Error> propagates Err via M-ERR)
fn get_escape(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row_num: usize,
    result: &mut Column,
) -> Result<(i64, bool), Error> {
    if b.args[2].const_level() != ConstStrict {
        return Err(Error::plain("escape should be const"));
    }
    match b.args[2].eval_int(ctx, st, Row::default())? {
        None => {
            result.resize_int64(row_num, true);
            Ok((i64::from(b'\\'), true))
        }
        Some(escape) => Ok((escape, false)),
    }
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.lowerExpr L1
fn lower_expr(param: &mut FuncParam, row_num: usize) {
    if let Some(col) = param.get_col() {
        let lowered = lower_alpha_ascii(col, row_num);
        param.set_col(lowered);
    } else {
        let mut bytes = param.get_string_val(0).to_vec();
        stringutil::lower_one_string(&mut bytes);
        param.set_str_val(bytes);
    }
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.lowerPattern L1
fn lower_pattern(param: &mut FuncParam, row_num: usize, escape: i64) -> i64 {
    if let Some(col) = param.get_col() {
        let (lowered, actual_escape) = lower_alpha_ascii_exclude_escape_char(col, row_num, escape);
        param.set_col(lowered);
        actual_escape
    } else {
        let mut bytes = param.get_string_val(0).to_vec();
        let actual_escape = i64::from(stringutil::lower_one_string_exclude_escape_char(
            &mut bytes,
            escape as u8,
        ));
        param.set_str_val(bytes);
        actual_escape
    }
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.vecVec L1
fn vec_vec(
    pattern: &mut dyn WildcardPattern,
    params: &[FuncParam],
    row_num: usize,
    escape: i64,
    result: &mut Column,
) {
    result.resize_int64(row_num, false);
    let col0 = params[0].get_col().expect("vecVec expects expr column");
    let col1 = params[1].get_col().expect("vecVec expects pattern column");
    result.merge_nulls(&[col0, col1]);
    for i in 0..row_num {
        if result.is_null(i) {
            continue;
        }
        pattern.compile(params[1].get_string_val(i), escape as u8);
        let matched = pattern.do_match(params[0].get_string_val(i));
        result.int64s_mut()[i] = i64::from(matched).into();
    }
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.constVec L1
fn const_vec(
    pattern: &mut dyn WildcardPattern,
    expr: &[u8],
    param: &FuncParam,
    row_num: usize,
    escape: i64,
    result: &mut Column,
) {
    result.resize_int64(row_num, false);
    if let Some(col) = param.get_col() {
        result.merge_nulls(&[col]);
    }
    for i in 0..row_num {
        if result.is_null(i) {
            continue;
        }
        pattern.compile(param.get_string_val(i), escape as u8);
        let matched = pattern.do_match(expr);
        result.int64s_mut()[i] = i64::from(matched).into();
    }
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.ilikeWithMemorization L2 (ruling R81 #1139: guard MergeNulls when expr_param is const with no backing column, avoiding Go's nil-pointer panic)
fn ilike_with_memorization(
    pattern: &mut dyn WildcardPattern,
    expr_param: &FuncParam,
    row_num: usize,
    result: &mut Column,
) {
    result.resize_int64(row_num, false);
    if let Some(col) = expr_param.get_col() {
        result.merge_nulls(&[col]);
    }
    for i in 0..row_num {
        if result.is_null(i) {
            continue;
        }
        let matched = pattern.do_match(expr_param.get_string_val(i));
        result.int64s_mut()[i] = i64::from(matched).into();
    }
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.ilikeWithoutMemorization L1
fn ilike_without_memorization(
    pattern: &mut dyn WildcardPattern,
    params: &[FuncParam],
    row_num: usize,
    escape: i64,
    result: &mut Column,
) {
    if params[0].get_col().is_none() {
        const_vec(
            pattern,
            params[0].get_string_val(0),
            &params[1],
            row_num,
            escape,
            result,
        );
    } else {
        vec_vec(pattern, params, row_num, escape, result);
    }
}

// go: pkg/expression/builtin_ilike.go builtinIlikeSig.evalInt L2 (no cross-row patternCache; WildcardPattern::compile is pure and infallible)
// go: pkg/expression/builtin_ilike.go builtinIlikeSig.Clone L2 (BuiltinFunc::clone_from_base; Go's clone starts with an empty patternCache, and tidb-rs has none)
// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.vectorized L2 (SigDesc.vectorized)
fn ilike_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let Some(mut val_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let Some(mut pat_bytes) = b.args[1].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let Some(mut escape) = b.args[2].eval_int(ctx, st, row)? else {
        return Ok(None);
    };

    stringutil::lower_one_string(&mut val_bytes);
    if stringutil::is_upper_ascii(escape as u8) || stringutil::is_lower_ascii(escape as u8) {
        escape = i64::from(stringutil::lower_one_string_exclude_escape_char(
            &mut pat_bytes,
            escape as u8,
        ));
    } else {
        stringutil::lower_one_string(&mut pat_bytes);
    }

    let mut pattern = collate::convert_and_get_bin_collator(&b.collation_info.collation).pattern();
    pattern.compile(&pat_bytes, escape as u8);
    Ok(Some(i64::from(pattern.do_match(&val_bytes))))
}

// go: pkg/expression/builtin_ilike_vec.go builtinIlikeSig.vecEvalInt L2 (uses resize_int64(row_num, true) instead of Go's fillNullStringIntoResult on an Int64 column)
fn ilike_vec_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let row_num = input.num_rows();
    let mut params = Vec::with_capacity(2);
    for i in 0..2 {
        let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, i, false)
            .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
        if is_const_null {
            result.resize_int64(row_num, true);
            release_buffers(params);
            return Ok(());
        }
        params.push(param);
    }

    let (escape, early_ret) = get_escape(b, ctx, st, row_num, result)?;
    if early_ret {
        release_buffers(params);
        return Ok(());
    }

    lower_expr(&mut params[0], row_num);
    let escape = lower_pattern(&mut params[1], row_num, escape);

    if let Some(mut pattern) = try_to_vec_memorize(b, &params[1], escape) {
        ilike_with_memorization(&mut *pattern, &params[0], row_num, result);
    } else {
        let mut pattern =
            collate::convert_and_get_bin_collator(&b.collation_info.collation).pattern();
        ilike_without_memorization(&mut *pattern, &params, row_num, escape, result);
    }
    release_buffers(params);
    Ok(())
}

/// `builtinIlikeSig` (go-tipb `ScalarFuncSig_IlikeSig` = 4309).
pub static builtinIlikeSig: SigDesc = SigDesc {
    name: "builtinIlikeSig",
    pb_code: 4309,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: ilike_eval_int,
        vec: own_args_int_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(ilike_vec_eval_int),
};
