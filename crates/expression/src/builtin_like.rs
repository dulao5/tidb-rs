//! go-file: pkg/expression/builtin_like.go
//! go-file: pkg/expression/builtin_like_vec.go
//!
//! `LIKE` (block D08.6, the string functions; work item "LIKE and IN expression functions",
//! specs/D08.6-string-funcs/spec.md): `likeFunctionClass` and its one signature
//! `builtinLikeSig`. `ILIKE` and the rest of the string functions are later parts of D08.6.
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_parser::types::{ETInt, ETString};
use tidb_types::collate::WildcardPattern;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext};
use crate::eval::{BuiltinFunc, SigDesc, SigView};
use crate::expression::ExprRef;
use tidb_expression_macros::eval_fn;

/// `likeFunctionClass`.
#[derive(Debug)]
pub struct LikeFunctionClass {
    /// The embedded baseFunctionClass.
    pub base: BaseFunctionClass,
}

/// The function class of `like`.
pub static LIKE_CLASS: LikeFunctionClass = LikeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Like,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for LikeFunctionClass {
    // go: likeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tp = [ETString, ETString, ETInt];
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &arg_tp)?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        Ok(bf.with_sig(&builtinLikeSig))
    }
}

/// evalInt evals a builtinLikeSig.
/// See https://dev.mysql.com/doc/refman/5.7/en/string-comparison-functions.html#operator_like
///
/// Go keeps the compiled pattern in `patternCache` when the pattern and the escape are
/// constants in the context (`ConstLevel() >= ConstOnlyInContext`), and compiles it on every
/// row otherwise. Compiling never fails and gives the same pattern for the same input, so the
/// cache changes nothing the caller sees: the row driver compiles on every row, into one
/// `WildcardPattern` per driver call (`SigView::scratch`; spec §2, the pattern cache). The
/// vector version is the vector driver of this body: Go's `vecEvalInt` evaluates the three
/// arguments as columns, merges their NULLs into the result, and compiles each row's pattern
/// into one `WildcardPattern` it creates for the chunk, which is what the driver does with
/// the scratch object of its call.
// go: builtinLikeSig.evalInt L2 (no patternCache: the pattern is compiled on each row, spec §2)
// go: builtinLikeSig.Clone L2 (BuiltinFunc::clone_from_base; Go's clone starts with an empty patternCache, and tidb-rs has none)
// go: builtinLikeSig.vecEvalInt L2 (the vector driver of this body, M-EVAL; the scratch pattern is created once per chunk)
// go: builtinLikeSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int)]
pub fn like(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    val_str: &[u8],
    pattern_str: &[u8],
    escape: i64,
) -> Result<Option<i64>, Error> {
    let mut pattern = f.scratch::<Box<dyn WildcardPattern>>(|| f.collator().pattern());
    pattern.compile(pattern_str, escape as u8);
    Ok(Some(i64::from(pattern.do_match(val_str))))
}

/// `builtinLikeSig` (go-tipb `ScalarFuncSig_LikeSig` = 4310).
pub static builtinLikeSig: SigDesc = SigDesc {
    name: "builtinLikeSig",
    pb_code: 4310,
    vectorized: true,
    drivers: LIKE,
    args_fallback: crate::eval::ArgsFallback::None,
};
