//! go-file: pkg/expression/builtin_info.go
//!
//! Information functions (`pkg/expression/builtin_info.go`, block D08.9,
//! `specs/D08.9-misc-funcs/spec.md` §9.1 `MISC1a`):
//! - `CHARSET`: `charsetFunctionClass`, `builtinCharsetSig`
//! - `COERCIBILITY`: `coercibilityFunctionClass`, `builtinCoercibilitySig`
//! - `COLLATION`: `collationFunctionClass`, `builtinCollationSig`
//!
//! All three read only static expression metadata (`args[0].get_type(ctx)` / `coercibility()`),
//! never evaluate `args[0]`, are non-vectorized (`novec`), and have `pbCode = 0` (never pushed).
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_parser::types::{ETInt, ETString};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext};
use crate::eval::{Args, BuiltinFunc, SigDesc, SigView};
use crate::expression::ExprRef;
use tidb_expression_macros::eval_fn;

/// `charsetFunctionClass`.
#[derive(Debug)]
pub struct CharsetFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `charset`.
pub static CHARSET_CLASS: CharsetFunctionClass = CharsetFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Charset,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for CharsetFunctionClass {
    // go: charsetFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_tps: Vec<_> = args
            .iter()
            .map(|arg| arg.get_type(&*eval_ctx).eval_type())
            .collect();
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let (chs, coll) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&coll);
        tp.set_flen(64);
        Ok(bf.with_sig(&builtinCharsetSig))
    }
}

/// `evalString` evaluates `CHARSET(expr)` from `args[0]`'s static type without evaluating `args[0]`.
// go: builtinCharsetSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCharsetSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn charset_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(f.arg_type(0).get_charset().as_bytes());
    Ok(Some(()))
}

/// `builtinCharsetSig` (`pbCode = 0`, non-vectorized).
pub static builtinCharsetSig: SigDesc = SigDesc {
    name: "builtinCharsetSig",
    pb_code: 0,
    vectorized: false,
    drivers: CHARSET_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `coercibilityFunctionClass`.
#[derive(Debug)]
pub struct CoercibilityFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `coercibility`.
pub static COERCIBILITY_CLASS: CoercibilityFunctionClass = CoercibilityFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Coercibility,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for CoercibilityFunctionClass {
    // go: coercibilityFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tp = args[0].get_type(&*ctx.get_eval_ctx()).eval_type();
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[arg_tp])?;
        Ok(bf.with_sig(&builtinCoercibilitySig))
    }
}

/// `evalInt` evaluates `COERCIBILITY(expr)` from `args[0]`'s static coercibility without evaluating `args[0]`.
// go: builtinCoercibilitySig.evalInt L1
// go: builtinCoercibilitySig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(Int, lazy, novec)]
pub fn coercibility_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    Ok(Some(i64::from(f.args[0].coercibility().0)))
}

/// `builtinCoercibilitySig` (`pbCode = 0`, non-vectorized).
pub static builtinCoercibilitySig: SigDesc = SigDesc {
    name: "builtinCoercibilitySig",
    pb_code: 0,
    vectorized: false,
    drivers: COERCIBILITY_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `collationFunctionClass`.
#[derive(Debug)]
pub struct CollationFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `collation`.
pub static COLLATION_CLASS: CollationFunctionClass = CollationFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Collation,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for CollationFunctionClass {
    // go: collationFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_tps: Vec<_> = args
            .iter()
            .map(|arg| arg.get_type(&*eval_ctx).eval_type())
            .collect();
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let (chs, coll) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&coll);
        tp.set_flen(64);
        Ok(bf.with_sig(&builtinCollationSig))
    }
}

/// `evalString` evaluates `COLLATION(expr)` from `args[0]`'s static type without evaluating `args[0]`.
// go: builtinCollationSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCollationSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn collation_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(f.arg_type(0).get_collate().as_bytes());
    Ok(Some(()))
}

/// `builtinCollationSig` (`pbCode = 0`, non-vectorized).
pub static builtinCollationSig: SigDesc = SigDesc {
    name: "builtinCollationSig",
    pb_code: 0,
    vectorized: false,
    drivers: COLLATION_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};
