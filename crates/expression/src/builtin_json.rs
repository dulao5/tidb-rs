//! go-file: pkg/expression/builtin_json.go
//! go-file: pkg/expression/builtin_json_vec.go
//!
//! JSON built-in functions (block `D08.10`, `specs/exceptions/A4-json/spec.md` §5.6–5.7):
//!
//! Slice `JSON1` (scaffolding + MVIndex-critical functions):
//! - `verifyJSONArgsType` + per-signature lazy constant-path cache (`JsonPathCache`)
//! - `jsonExtractFunctionClass` / `builtinJSONExtractSig`
//! - `jsonArrayFunctionClass` / `builtinJSONArraySig`
//! - `jsonMemberOfFunctionClass` / `builtinJSONMemberOfSig`
//! - `jsonContainsFunctionClass` / `builtinJSONContainsSig`
//! - `jsonOverlapsFunctionClass` / `builtinJSONOverlapsSig`

#![allow(non_upper_case_globals)]

use std::sync::{Arc, OnceLock};

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::mysql;
use tidb_expression_macros::eval_fn;
use tidb_parser::gocharset::CharsetBin;
use tidb_parser::types::{ETInt, ETJson, ETString};
use tidb_types::json::{
    BinaryJSON, ErrInvalidJSONCharset, ErrInvalidJSONPathMultipleSelection, JSONPathExpression,
    JSONTypeCodeArray, JSONValue, compare_binary_json, contains_binary_json,
    create_binary_json_with_check, overlaps_binary_json, parse_json_path_expr,
};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext};
use crate::errors::{ErrIncorrectType, ErrInvalidTypeForJSON};
use crate::eval::{Args, ArgsFallback, BuiltinFunc, SigDesc, SigExtra, SigView};
use crate::expression::{ConstStrict, ExprRef};
use crate::util::disable_parse_json_flag4_expr;

// ---------------------------------------------------------------- shared helpers

/// Per-signature lazy cache for `ConstStrict` JSON path arguments
/// (`specs/exceptions/A4-json/spec.md` §5.6: replaces Go's global `peCache`).
///
/// Each slot is `Some(OnceLock)` when the corresponding path argument has `ConstStrict`,
/// or `None` when the argument is dynamic or plan-cache parameterized. Parsing happens
/// lazily on the first row that reaches that path argument, preserving Go's exact error
/// timing when an earlier argument is `NULL` or errors.
#[derive(Debug)]
pub struct JsonPathCache {
    slots: Vec<Option<OnceLock<Result<JSONPathExpression, Error>>>>,
}

impl JsonPathCache {
    /// Builds a lazy path cache for `path_args` (`ConstStrict` args get a `OnceLock` slot).
    // glue: per-signature constant JSON path cache replacing Go's global peCache (A4 §5.6)
    pub(crate) fn from_path_args(path_args: &[ExprRef]) -> Option<Arc<JsonPathCache>> {
        let mut any_const = false;
        let slots = path_args
            .iter()
            .map(|a| {
                if a.const_level() == ConstStrict {
                    any_const = true;
                    Some(OnceLock::new())
                } else {
                    None
                }
            })
            .collect();
        any_const.then(|| Arc::new(JsonPathCache { slots }))
    }

    /// Parses `raw` as a [`JSONPathExpression`], caching the `Result` in slot `idx` when constant.
    // glue: lazy lookup/parse in per-signature JsonPathCache (A4 §5.6)
    pub(crate) fn parse(&self, idx: usize, raw: &[u8]) -> Result<JSONPathExpression, Error> {
        if let Some(Some(cell)) = self.slots.get(idx) {
            return cell.get_or_init(|| parse_json_path_expr(raw)).clone();
        }
        parse_json_path_expr(raw)
    }
}

/// Parses a JSON path argument `idx` (0-based among path arguments), consulting `f`'s
/// [`SigExtra::JsonPathCache`] when present.
// glue: helper reading SigExtra::JsonPathCache for JSON path functions (A4 §5.6)
pub(crate) fn parse_cached_json_path(
    f: &impl SigView,
    idx: usize,
    raw: &[u8],
) -> Result<JSONPathExpression, Error> {
    if let SigExtra::JsonPathCache(cache) = &f.extra {
        return cache.parse(idx, raw);
    }
    parse_json_path_expr(raw)
}

/// `verifyJSONArgsType` (`pkg/expression/builtin_json.go:135`): verifies that all args
/// specified in `json_args_index` (or every arg when empty) are JSON, non-binary string,
/// or NULL.
// go: verifyJSONArgsType L1
pub(crate) fn verify_json_args_type(
    ctx: &dyn EvalContext,
    func_name: &'static str,
    use_json_err: bool,
    args: &[ExprRef],
    json_args_index: &[usize],
) -> Result<(), Error> {
    let check_one = |arg_index: usize| -> Result<(), Error> {
        let typ = args[arg_index].get_type(ctx);
        if typ.get_type() == mysql::TypeNull {
            return Ok(());
        }
        match typ.eval_type() {
            ETString => {
                let cs = typ.get_charset();
                if cs == CharsetBin {
                    return Err(ErrInvalidJSONCharset.gen_with_stack_by_args(vec![Arg::from(cs)]));
                }
                Ok(())
            }
            ETJson => Ok(()),
            _ => {
                if use_json_err {
                    Err(ErrInvalidTypeForJSON.gen_with_stack_by_args(vec![
                        Arg::from((arg_index + 1) as i64),
                        Arg::from(func_name),
                    ]))
                } else {
                    Err(ErrIncorrectType.gen_with_stack_by_args(vec![
                        Arg::from((arg_index + 1).to_string()),
                        Arg::from(func_name),
                    ]))
                }
            }
        }
    };

    if json_args_index.is_empty() {
        for i in 0..args.len() {
            check_one(i)?;
        }
    } else {
        for &arg_index in json_args_index {
            check_one(arg_index)?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- JSON_EXTRACT

/// `jsonExtractFunctionClass`.
#[derive(Debug)]
pub struct JsonExtractFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_EXTRACT` function class singleton (`builtin.go:931`).
pub static JSON_EXTRACT_CLASS: JsonExtractFunctionClass = JsonExtractFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONExtract,
        min_args: 2,
        max_args: -1,
    },
};

impl JsonExtractFunctionClass {
    // go: jsonExtractFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[0])
    }
}

impl FunctionClass for JsonExtractFunctionClass {
    // go: jsonExtractFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&*ctx.get_eval_ctx(), &args)?;
        let mut arg_tps = Vec::with_capacity(args.len());
        arg_tps.push(ETJson);
        arg_tps.resize(args.len(), ETString);
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETJson, &arg_tps)?;
        if let Some(cache) = JsonPathCache::from_path_args(&bf.args[1..]) {
            bf.extra = SigExtra::JsonPathCache(cache);
        }
        Ok(bf.with_sig(&builtinJSONExtractSig))
    }
}

// go: builtinJSONExtractSig.evalJSON L1
// go: pkg/expression/builtin_json_vec.go builtinJSONExtractSig.vecEvalJSON L1
#[eval_fn(Json, lazy, args(Json, String))]
pub fn json_extract(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let Some(res) = args.json(ctx, 0)? else {
        return Ok(None);
    };
    let res = res.into_owned();
    let mut path_exprs = Vec::with_capacity(args.len().saturating_sub(1));
    for k in 1..args.len() {
        let Some(s) = args.string(ctx, k)? else {
            return Ok(None);
        };
        path_exprs.push(parse_cached_json_path(f, k - 1, &s)?);
    }
    let (extracted, found) = res.extract(&path_exprs);
    if !found {
        return Ok(None);
    }
    Ok(Some(extracted.into_owned()))
}

/// `builtinJSONExtractSig` (go-tipb `ScalarFuncSig_JsonExtractSig` = 5001).
// go: builtinJSONExtractSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONExtractSig.vectorized L1
pub static builtinJSONExtractSig: SigDesc = SigDesc {
    name: "builtinJSONExtractSig",
    pb_code: 5001,
    vectorized: true,
    drivers: JSON_EXTRACT,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_ARRAY

/// `jsonArrayFunctionClass`.
#[derive(Debug)]
pub struct JsonArrayFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_ARRAY` function class singleton (`builtin.go:939`).
pub static JSON_ARRAY_CLASS: JsonArrayFunctionClass = JsonArrayFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONArray,
        min_args: 0,
        max_args: -1,
    },
};

impl FunctionClass for JsonArrayFunctionClass {
    // go: jsonArrayFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tps = vec![ETJson; args.len()];
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETJson, &arg_tps)?;
        let ectx = ctx.get_eval_ctx();
        for arg in &mut bf.args {
            disable_parse_json_flag4_expr(&*ectx, arg);
        }
        Ok(bf.with_sig(&builtinJSONArraySig))
    }
}

// go: builtinJSONArraySig.evalJSON L1
// go: pkg/expression/builtin_json_vec.go builtinJSONArraySig.vecEvalJSON L1
#[eval_fn(Json, lazy, args(Json))]
pub fn json_array(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let mut jsons = Vec::with_capacity(args.len());
    for i in 0..args.len() {
        match args.json(ctx, i)? {
            Some(j) => jsons.push(JSONValue::BinaryJSON(j.into_owned())),
            None => jsons.push(JSONValue::Nil),
        }
    }
    let bj = create_binary_json_with_check(&JSONValue::Array(jsons))?;
    Ok(Some(bj))
}

/// `builtinJSONArraySig` (go-tipb `ScalarFuncSig_JsonArraySig` = 5010).
// go: builtinJSONArraySig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONArraySig.vectorized L1
pub static builtinJSONArraySig: SigDesc = SigDesc {
    name: "builtinJSONArraySig",
    pb_code: 5010,
    vectorized: true,
    drivers: JSON_ARRAY,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- MEMBER OF (JSON_MEMBER_OF)

/// `jsonMemberOfFunctionClass`.
#[derive(Debug)]
pub struct JsonMemberOfFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_MEMBER_OF` (`MEMBER OF`) function class singleton (`builtin.go:940`).
pub static JSON_MEMBER_OF_CLASS: JsonMemberOfFunctionClass = JsonMemberOfFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONMemberOf,
        min_args: 2,
        max_args: 2,
    },
};

impl JsonMemberOfFunctionClass {
    // go: jsonMemberOfFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, "member of", true, args, &[1])
    }
}

impl FunctionClass for JsonMemberOfFunctionClass {
    // go: jsonMemberOfFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&*ctx.get_eval_ctx(), &args)?;
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            ETInt,
            &[ETJson, ETJson],
        )?;
        disable_parse_json_flag4_expr(&*ctx.get_eval_ctx(), &mut bf.args[0]);
        Ok(bf.with_sig(&builtinJSONMemberOfSig))
    }
}

// go: builtinJSONMemberOfSig.evalInt L1
// go: pkg/expression/builtin_json_vec.go builtinJSONMemberOfSig.vecEvalInt L1
#[eval_fn(Int, lazy, args(Json, Json))]
pub fn json_member_of(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(target) = args.json(ctx, 0)? else {
        return Ok(None);
    };
    let target = target.into_owned();
    let Some(obj) = args.json(ctx, 1)? else {
        return Ok(None);
    };
    if obj.type_code != JSONTypeCodeArray {
        return Ok(Some(i64::from(
            compare_binary_json(obj, target.as_ref()) == 0,
        )));
    }
    let elem_count = obj.get_elem_count();
    for i in 0..elem_count {
        if compare_binary_json(obj.array_get_elem(i), target.as_ref()) == 0 {
            return Ok(Some(1));
        }
    }
    Ok(Some(0))
}

/// `builtinJSONMemberOfSig` (go-tipb `ScalarFuncSig_JsonMemberOfSig` = 5029).
// go: builtinJSONMemberOfSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONMemberOfSig.vectorized L1
pub static builtinJSONMemberOfSig: SigDesc = SigDesc {
    name: "builtinJSONMemberOfSig",
    pb_code: 5029,
    vectorized: true,
    drivers: JSON_MEMBER_OF,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_CONTAINS

/// `jsonContainsFunctionClass`.
#[derive(Debug)]
pub struct JsonContainsFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_CONTAINS` function class singleton (`builtin.go:941`).
pub static JSON_CONTAINS_CLASS: JsonContainsFunctionClass = JsonContainsFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONContains,
        min_args: 2,
        max_args: 3,
    },
};

impl JsonContainsFunctionClass {
    // go: jsonContainsFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[0, 1])
    }
}

impl FunctionClass for JsonContainsFunctionClass {
    // go: jsonContainsFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&*ctx.get_eval_ctx(), &args)?;
        let arg_tps: &[tidb_parser::types::EvalType] = if args.len() == 3 {
            &[ETJson, ETJson, ETString]
        } else {
            &[ETJson, ETJson]
        };
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, arg_tps)?;
        if bf.args.len() == 3
            && let Some(cache) = JsonPathCache::from_path_args(&bf.args[2..])
        {
            bf.extra = SigExtra::JsonPathCache(cache);
        }
        Ok(bf.with_sig(&builtinJSONContainsSig))
    }
}

// go: builtinJSONContainsSig.evalInt L1
// go: pkg/expression/builtin_json_vec.go builtinJSONContainsSig.vecEvalInt L1
#[eval_fn(Int, lazy, args(Json, Json, String))]
pub fn json_contains(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(obj) = args.json(ctx, 0)? else {
        return Ok(None);
    };
    let obj = obj.into_owned();
    let Some(target) = args.json(ctx, 1)? else {
        return Ok(None);
    };
    let target = target.into_owned();
    if args.len() == 3 {
        let Some(path) = args.string(ctx, 2)? else {
            return Ok(None);
        };
        let path_expr = parse_cached_json_path(f, 0, &path)?;
        if path_expr.could_match_multiple_values() {
            return Err(ErrInvalidJSONPathMultipleSelection.clone());
        }
        let (extracted, exists) = obj.extract(std::slice::from_ref(&path_expr));
        if !exists {
            return Ok(None);
        }
        return Ok(Some(i64::from(contains_binary_json(
            extracted,
            target.as_ref(),
        ))));
    }
    Ok(Some(i64::from(contains_binary_json(
        obj.as_ref(),
        target.as_ref(),
    ))))
}

/// `builtinJSONContainsSig` (go-tipb `ScalarFuncSig_JsonContainsSig` = 5012).
// go: builtinJSONContainsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONContainsSig.vectorized L1
pub static builtinJSONContainsSig: SigDesc = SigDesc {
    name: "builtinJSONContainsSig",
    pb_code: 5012,
    vectorized: true,
    drivers: JSON_CONTAINS,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_OVERLAPS

/// `jsonOverlapsFunctionClass`.
#[derive(Debug)]
pub struct JsonOverlapsFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_OVERLAPS` function class singleton (`builtin.go:942`).
pub static JSON_OVERLAPS_CLASS: JsonOverlapsFunctionClass = JsonOverlapsFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONOverlaps,
        min_args: 2,
        max_args: 2,
    },
};

impl JsonOverlapsFunctionClass {
    // go: jsonOverlapsFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[0, 1])
    }
}

impl FunctionClass for JsonOverlapsFunctionClass {
    // go: jsonOverlapsFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&*ctx.get_eval_ctx(), &args)?;
        let bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            ETInt,
            &[ETJson, ETJson],
        )?;
        Ok(bf.with_sig(&builtinJSONOverlapsSig))
    }
}

// go: builtinJSONOverlapsSig.evalInt L1
// go: pkg/expression/builtin_json_vec.go builtinJSONOverlapsSig.vecEvalInt L1
#[eval_fn(Int, lazy, args(Json, Json))]
pub fn json_overlaps(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(obj) = args.json(ctx, 0)? else {
        return Ok(None);
    };
    let obj = obj.into_owned();
    let Some(target) = args.json(ctx, 1)? else {
        return Ok(None);
    };
    Ok(Some(i64::from(overlaps_binary_json(obj.as_ref(), target))))
}

/// `builtinJSONOverlapsSig` (no TiPB `ScalarFuncSig` in Go v8.5.8).
// go: builtinJSONOverlapsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONOverlapsSig.vectorized L1
pub static builtinJSONOverlapsSig: SigDesc = SigDesc {
    name: "builtinJSONOverlapsSig",
    pb_code: 0,
    vectorized: true,
    drivers: JSON_OVERLAPS,
    args_fallback: ArgsFallback::None,
};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_base::mysql;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_parser::types::FieldType;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::Datum;
    use tidb_types::field_type::new_field_type;
    use tidb_types::json::parse_binary_json_from_string;

    use super::*;
    use crate::column::Column;
    use crate::constant::Constant;
    use crate::eval::{RpnState, rt};
    use crate::expression::{EvalState, Expr, eval_expr};
    use crate::scalar_function::new_function_base;

    #[test]
    fn json_path_cache_is_lazy_and_preserves_null_short_circuit() {
        let ev = es::new_eval_context(vec![]);
        let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);

        let json_ft = new_field_type(mysql::TypeJSON);
        let str_ft = new_field_type(mysql::TypeVarchar);
        let col0 = Expr::Column(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(json_ft.clone()),
            ..Column::default()
        })
        .into_ref();
        let str_datum = |s: &[u8]| {
            let mut d = Datum::default();
            d.set_string(s.to_vec(), "utf8mb4_bin".to_owned());
            d
        };
        let bad_path =
            Expr::Constant(Constant::new(str_datum(b"bad_path"), str_ft.clone())).into_ref();
        let good_path = Expr::Constant(Constant::new(str_datum(b"$.a"), str_ft.clone())).into_ref();
        let dyn_path = Expr::Column(Column {
            unique_id: 2,
            index: 1,
            ret_type: Arc::new(str_ft.clone()),
            ..Column::default()
        })
        .into_ref();

        // Building JSON_EXTRACT(col0, 'bad_path') does NOT eagerly parse the path (A4 §5.6).
        let e_bad = new_function_base(
            &*ctx,
            ast::JSONExtract,
            new_field_type(mysql::TypeUnspecified),
            vec![Arc::clone(&col0), bad_path],
        )
        .unwrap();
        let Expr::ScalarFunction(sf_bad) = e_bad.as_ref() else {
            panic!("expected ScalarFunction");
        };
        let SigExtra::JsonPathCache(cache_bad) = &sf_bad.function.extra else {
            panic!("expected JsonPathCache on constant path");
        };
        assert!(
            cache_bad.slots[0].as_ref().unwrap().get().is_none(),
            "constant path must not be parsed eagerly at build time"
        );

        // Evaluating against a NULL JSON row still leaves the cache unpopulated and returns NULL.
        let mut null_chk = new_chunk_with_capacity(&[json_ft.clone(), str_ft.clone()], 1);
        null_chk.append_null(0);
        null_chk.append_string(1, b"$.a");
        let st = EvalState::new();
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, true, &e_bad, ETJson, &null_chk, &mut out,
        )
        .unwrap();
        assert!(out.is_null(0));
        assert!(
            cache_bad.slots[0].as_ref().unwrap().get().is_none(),
            "NULL doc row must not populate invalid-path cache"
        );

        // Evaluating against a non-NULL JSON row populates the Err cache and returns the error.
        let mut non_null_chk = new_chunk_with_capacity(&[json_ft.clone(), str_ft.clone()], 2);
        let bj = parse_binary_json_from_string(br#"{"a":42}"#).unwrap();
        non_null_chk.append_json(0, &bj);
        non_null_chk.append_string(1, b"$.a");
        non_null_chk.append_json(0, &bj);
        non_null_chk.append_string(1, b"$.a");
        let err = eval_expr(
            &*ev,
            &st,
            &mut rpn,
            true,
            &e_bad,
            ETJson,
            &non_null_chk,
            &mut out,
        )
        .unwrap_err();
        assert_eq!(tidb_base::terror::to_sql_error(&err).code, 3143);
        assert!(cache_bad.slots[0].as_ref().unwrap().get().unwrap().is_err());

        // Dynamic path column has no JsonPathCache; mixed (const, dyn) caches only const slot.
        let e_dyn = new_function_base(
            &*ctx,
            ast::JSONExtract,
            new_field_type(mysql::TypeUnspecified),
            vec![Arc::clone(&col0), Arc::clone(&dyn_path)],
        )
        .unwrap();
        let Expr::ScalarFunction(sf_dyn) = e_dyn.as_ref() else {
            panic!("expected ScalarFunction");
        };
        assert!(matches!(sf_dyn.function.extra, SigExtra::None));

        let e_mixed = new_function_base(
            &*ctx,
            ast::JSONExtract,
            new_field_type(mysql::TypeUnspecified),
            vec![col0, good_path, dyn_path],
        )
        .unwrap();
        let Expr::ScalarFunction(sf_mixed) = e_mixed.as_ref() else {
            panic!("expected ScalarFunction");
        };
        let SigExtra::JsonPathCache(cache_mixed) = &sf_mixed.function.extra else {
            panic!("expected JsonPathCache on mixed paths");
        };
        assert!(cache_mixed.slots[0].is_some());
        assert!(cache_mixed.slots[1].is_none());
        let _ft_check: &FieldType = sf_mixed.ret_type();
    }
}
