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
//!
//! Slice `JSON2` (constructors, inspection, and formatting):
//! - `jsonTypeFunctionClass` / `builtinJSONTypeSig`
//! - `jsonUnquoteFunctionClass` / `builtinJSONUnquoteSig`
//! - `jsonObjectFunctionClass` / `builtinJSONObjectSig`
//! - `jsonValidFunctionClass` / `builtinJSONValid{JSON,String,Others}Sig`
//! - `jsonPrettyFunctionClass` / `builtinJSONSPrettySig`
//! - `jsonQuoteFunctionClass` / `builtinJSONQuoteSig`
//! - `jsonStorageFreeFunctionClass` / `builtinJSONStorageFreeSig`
//! - `jsonStorageSizeFunctionClass` / `builtinJSONStorageSizeSig`
//! - `jsonDepthFunctionClass` / `builtinJSONDepthSig`
//!
//! Slice `JSON3` (keys, length, path search, and merge):
//! - `jsonMergeFunctionClass` / `jsonMergePreserveFunctionClass` / `builtinJSONMergeSig`
//! - `jsonMergePatchFunctionClass` / `builtinJSONMergePatchSig`
//! - `jsonContainsPathFunctionClass` / `builtinJSONContainsPathSig`
//! - `jsonSearchFunctionClass` / `builtinJSONSearchSig`
//! - `jsonKeysFunctionClass` / `builtinJSONKeysSig` / `builtinJSONKeys2ArgsSig`
//! - `jsonLengthFunctionClass` / `builtinJSONLengthSig`
//!
//! Slice `JSON4` (mutations + `JSON_SCHEMA_VALID`):
//! - `jsonSetFunctionClass` / `builtinJSONSetSig`
//! - `jsonInsertFunctionClass` / `builtinJSONInsertSig`
//! - `jsonReplaceFunctionClass` / `builtinJSONReplaceSig`
//! - `jsonRemoveFunctionClass` / `builtinJSONRemoveSig`
//! - `jsonArrayAppendFunctionClass` / `builtinJSONArrayAppendSig`
//! - `jsonArrayInsertFunctionClass` / `builtinJSONArrayInsertSig`
//! - `jsonModify` / `vecJSONModify`
//! - `jsonSchemaValidFunctionClass` / `builtinJSONSchemaValidSig`
//!   (Draft 2019-09 validator matching Go v8.5.8 `qri-io/jsonschema v0.2.1`).

#![allow(non_upper_case_globals)]

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::mysql;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::column::Column;
use tidb_chunk::row::Row;
use tidb_expression_macros::eval_fn;
use tidb_parser::gocharset::CharsetBin;
use tidb_parser::types::{ETInt, ETJson, ETString};
use tidb_types::errors::ErrJSONBadOneOrAllArg;
use tidb_types::json::{
    BinaryJSON, ErrInvalidJSONCharset, ErrInvalidJSONContainsPathType,
    ErrInvalidJSONPathMultipleSelection, ErrInvalidJSONText, ErrInvalidJSONTextInParam,
    ErrInvalidJSONType, ErrJSONDocumentNULLKey, JSONContainsPathAll, JSONContainsPathOne,
    JSONModifyInsert, JSONModifyReplace, JSONModifySet, JSONModifyType, JSONPathExpression,
    JSONTypeCodeArray, JSONTypeCodeObject, JSONValue, compare_binary_json, contains_binary_json,
    create_binary_json, create_binary_json_with_check, json_valid, merge_binary_json,
    merge_patch_binary_json, overlaps_binary_json, parse_json_path_expr, unquote_string,
};

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, BuiltinFuncCache, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, type_ctx};
use crate::errors::{
    ErrIncorrectParameterCount, ErrIncorrectType, ErrInvalidTypeForJSON,
    errDeprecatedSyntaxNoReplacement, errIncorrectArgs,
};
use crate::eval::{
    ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigExtra, SigView, rt,
};
use crate::expression::{ConstOnlyInContext, ConstStrict, EvalState, Expr, ExprRef};
use crate::json_schema::JsonSchema;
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

    /// Owned heap bytes of the slot table in this cache.
    // glue: A3 (recursive Expr heap accounting for SigExtra::JsonPathCache)
    pub(crate) fn heap_size(&self) -> usize {
        self.slots.capacity()
            * std::mem::size_of::<Option<OnceLock<Result<JSONPathExpression, Error>>>>()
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

/// Parses a JSON path argument `idx` (0-based among path arguments), consulting `b`'s
/// [`SigExtra::JsonPathCache`] when present.
// glue: helper reading SigExtra::JsonPathCache from BuiltinFunc for OwnArgs JSON path functions (A4 §5.6)
fn parse_cached_json_path_bf(
    b: &BuiltinFunc,
    idx: usize,
    raw: &[u8],
) -> Result<JSONPathExpression, Error> {
    if let SigExtra::JsonPathCache(cache) = &b.extra {
        return cache.parse(idx, raw);
    }
    parse_json_path_expr(raw)
}

/// Parses a JSON path argument `idx` (0-based among path arguments), consulting `f`'s
/// [`SigExtra::JsonPathCache`] when present.
// glue: helper reading SigExtra::JsonPathCache for JSON path functions (A4 §5.6)
pub(crate) fn parse_cached_json_path(
    f: &impl SigView,
    idx: usize,
    raw: &[u8],
) -> Result<JSONPathExpression, Error> {
    parse_cached_json_path_bf(f, idx, raw)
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

// ---------------------------------------------------------------- JSON_TYPE

/// `jsonTypeFunctionClass`.
#[derive(Debug)]
pub struct JsonTypeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_TYPE` function class singleton (`builtin.go:931`).
pub static JSON_TYPE_CLASS: JsonTypeFunctionClass = JsonTypeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONType,
        min_args: 1,
        max_args: 1,
    },
};

impl JsonTypeFunctionClass {
    // go: jsonTypeFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[0])
    }
}

impl FunctionClass for JsonTypeFunctionClass {
    // go: jsonTypeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&*ctx.get_eval_ctx(), &args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETJson])?;
        let (cs, coll) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&cs);
        tp.set_collate(&coll);
        tp.set_flen(51); // flen of JSON_TYPE is length of UNSIGNED INTEGER.
        tp.add_flag(mysql::BinaryFlag);
        Ok(bf.with_sig(&builtinJSONTypeSig))
    }
}

// go: builtinJSONTypeSig.evalString L1
// go: pkg/expression/builtin_json_vec.go builtinJSONTypeSig.vecEvalString L1
#[eval_fn(String)]
pub fn json_type(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    j: &BinaryJSON<'_>,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(j.r#type().as_bytes());
    Ok(Some(()))
}

/// `builtinJSONTypeSig` (go-tipb `ScalarFuncSig_JsonTypeSig` = 5003).
// go: builtinJSONTypeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONTypeSig.vectorized L1
pub static builtinJSONTypeSig: SigDesc = SigDesc {
    name: "builtinJSONTypeSig",
    pb_code: 5003,
    vectorized: true,
    drivers: JSON_TYPE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_UNQUOTE

/// `jsonUnquoteFunctionClass`.
#[derive(Debug)]
pub struct JsonUnquoteFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_UNQUOTE` function class singleton (`builtin.go:933`).
pub static JSON_UNQUOTE_CLASS: JsonUnquoteFunctionClass = JsonUnquoteFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONUnquote,
        min_args: 1,
        max_args: 1,
    },
};

impl JsonUnquoteFunctionClass {
    // go: jsonUnquoteFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, false, args, &[0])
    }
}

impl FunctionClass for JsonUnquoteFunctionClass {
    // go: jsonUnquoteFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        let eval_ctx = ctx.get_eval_ctx();
        self.verify_args(&*eval_ctx, &args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        let flen = bf.args[0].get_type(&*eval_ctx).get_flen();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(flen);
        tp.add_flag(mysql::BinaryFlag);
        disable_parse_json_flag4_expr(&*eval_ctx, &mut bf.args[0]);
        Ok(bf.with_sig(&builtinJSONUnquoteSig))
    }
}

// go: builtinJSONUnquoteSig.evalString L1
// go: pkg/expression/builtin_json_vec.go builtinJSONUnquoteSig.vecEvalString L1
#[eval_fn(String)]
pub fn json_unquote(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    s: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if s.len() >= 2 && s[0] == b'"' && s[s.len() - 1] == b'"' && !json_valid(s) {
        return Err(ErrInvalidJSONText.gen_with_stack_by_args(vec![Arg::from(
            "The document root must not be followed by other values.",
        )]));
    }
    let unquoted = unquote_string(s)?;
    out.extend_from_slice(&unquoted);
    Ok(Some(()))
}

/// `builtinJSONUnquoteSig` (go-tipb `ScalarFuncSig_JsonUnquoteSig` = 5002).
// go: builtinJSONUnquoteSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONUnquoteSig.vectorized L1
pub static builtinJSONUnquoteSig: SigDesc = SigDesc {
    name: "builtinJSONUnquoteSig",
    pb_code: 5002,
    vectorized: true,
    drivers: JSON_UNQUOTE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_OBJECT

/// `jsonObjectFunctionClass`.
#[derive(Debug)]
pub struct JsonObjectFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_OBJECT` function class singleton (`builtin.go:939`).
pub static JSON_OBJECT_CLASS: JsonObjectFunctionClass = JsonObjectFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONObject,
        min_args: 0,
        max_args: -1,
    },
};

impl FunctionClass for JsonObjectFunctionClass {
    // go: jsonObjectFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        if args.len() & 1 != 0 {
            return Err(ErrIncorrectParameterCount
                .gen_with_stack_by_args(vec![Arg::from(self.base.func_name)]));
        }
        let eval_ctx = ctx.get_eval_ctx();
        let mut arg_tps = Vec::with_capacity(args.len());
        let mut i = 0;
        while i + 1 < args.len() {
            let kt = args[i].get_type(&*eval_ctx);
            if kt.eval_type() == ETString && kt.get_charset() == CharsetBin {
                return Err(
                    ErrInvalidJSONCharset.gen_with_stack_by_args(vec![Arg::from(kt.get_charset())])
                );
            }
            arg_tps.push(ETString);
            arg_tps.push(ETJson);
            i += 2;
        }
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETJson, &arg_tps)?;
        let mut i = 1;
        while i < bf.args.len() {
            disable_parse_json_flag4_expr(&*eval_ctx, &mut bf.args[i]);
            i += 2;
        }
        Ok(bf.with_sig(&builtinJSONObjectSig))
    }
}

// go: builtinJSONObjectSig.evalJSON L1
fn json_object_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    if b.args.len() & 1 == 1 {
        return Err(
            ErrIncorrectParameterCount.gen_with_stack_by_args(vec![Arg::from(ast::JSONObject)])
        );
    }
    let mut jsons: BTreeMap<Vec<u8>, JSONValue<'static>> = BTreeMap::new();
    let mut key: Vec<u8> = Vec::new();
    for (i, arg) in b.args.iter().enumerate() {
        if i & 1 == 0 {
            let Some(k) = arg.eval_string(ctx, st, row)? else {
                return Err(ErrJSONDocumentNULLKey.clone());
            };
            key = k;
        } else {
            let v = match arg.eval_json(ctx, st, row)? {
                Some(val) => val.into_owned(),
                None => create_binary_json(JSONValue::Nil),
            };
            jsons.insert(std::mem::take(&mut key), JSONValue::BinaryJSON(v));
        }
    }
    let bj = create_binary_json_with_check(&JSONValue::Object(jsons))?;
    Ok(Some(bj))
}

// go: pkg/expression/builtin_json_vec.go builtinJSONObjectSig.vecEvalJSON L1
fn json_object_vec(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let nr = input.num_rows();
    if b.args.len() & 1 == 1 {
        return Err(
            ErrIncorrectParameterCount.gen_with_stack_by_args(vec![Arg::from(ast::JSONObject)])
        );
    }
    let mut arg_buffers: Vec<Column> = Vec::with_capacity(b.args.len());
    for i in 0..b.args.len() {
        let mut buf = rt::empty_column();
        eval_arg(i, &mut buf)?;
        arg_buffers.push(buf);
    }
    let mut jsons: Vec<BTreeMap<Vec<u8>, JSONValue<'static>>> =
        (0..nr).map(|_| BTreeMap::new()).collect();
    let mut i = 1;
    while i < b.args.len() {
        let key_col = &arg_buffers[i - 1];
        let val_col = &arg_buffers[i];
        for (j, map) in jsons.iter_mut().enumerate().take(nr) {
            if key_col.is_null(j) {
                return Err(ErrJSONDocumentNULLKey.clone());
            }
            let key = key_col.get_string(j).to_vec();
            let val = if val_col.is_null(j) {
                create_binary_json(JSONValue::Nil)
            } else {
                val_col.get_json(j).into_owned()
            };
            map.insert(key, JSONValue::BinaryJSON(val));
        }
        i += 2;
    }
    result.reserve_json(nr);
    for map in jsons {
        let bj = create_binary_json_with_check(&JSONValue::Object(map))?;
        result.append_json(&bj);
    }
    Ok(())
}

// glue: placeholder vector fn for OwnArgs / non-vectorized JSON signatures
fn json_own_args_vec_placeholder(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _cols: &[&Column],
    _result: &mut Column,
) -> Result<(), Error> {
    unreachable!("OwnArgs / non-vectorized signature must not be called via standard vector path")
}

/// `builtinJSONObjectSig` (go-tipb `ScalarFuncSig_JsonObjectSig` = 5009).
// go: builtinJSONObjectSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONObjectSig.vectorized L1
pub static builtinJSONObjectSig: SigDesc = SigDesc {
    name: "builtinJSONObjectSig",
    pb_code: 5009,
    vectorized: true,
    drivers: SigDrivers::Json {
        row: json_object_row,
        vec: json_own_args_vec_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(json_object_vec),
};

// ---------------------------------------------------------------- JSON_VALID

/// `jsonValidFunctionClass`.
#[derive(Debug)]
pub struct JsonValidFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_VALID` function class singleton (`builtin.go:945`).
pub static JSON_VALID_CLASS: JsonValidFunctionClass = JsonValidFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONValid,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for JsonValidFunctionClass {
    // go: jsonValidFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_type = args[0].get_type(&*ctx.get_eval_ctx()).eval_type();
        match arg_type {
            ETJson => {
                let bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETInt,
                    &[ETJson],
                )?;
                Ok(bf.with_sig(&builtinJSONValidJSONSig))
            }
            ETString => {
                let bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETInt,
                    &[ETString],
                )?;
                Ok(bf.with_sig(&builtinJSONValidStringSig))
            }
            _ => {
                let bf = new_base_builtin_func_with_tp(
                    ctx,
                    self.base.func_name,
                    args,
                    ETInt,
                    &[arg_type],
                )?;
                Ok(bf.with_sig(&builtinJSONValidOthersSig))
            }
        }
    }
}

// go: builtinJSONValidJSONSig.evalInt L1
#[eval_fn(Int)]
pub fn json_valid_json(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    _j: &BinaryJSON<'_>,
) -> Result<Option<i64>, Error> {
    Ok(Some(1))
}

/// `builtinJSONValidJSONSig` (go-tipb `ScalarFuncSig_JsonValidJsonSig` = 5011; not vectorized in Go).
// go: builtinJSONValidJSONSig.Clone L2 (BuiltinFunc::clone_from_base)
pub static builtinJSONValidJSONSig: SigDesc = SigDesc {
    name: "builtinJSONValidJSONSig",
    pb_code: 5011,
    vectorized: false,
    drivers: JSON_VALID_JSON,
    args_fallback: ArgsFallback::None,
};

// go: builtinJSONValidStringSig.evalInt L1
#[eval_fn(Int)]
pub fn json_valid_string(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: &[u8],
) -> Result<Option<i64>, Error> {
    Ok(Some(i64::from(json_valid(val))))
}

/// `builtinJSONValidStringSig` (go-tipb `ScalarFuncSig_JsonValidStringSig` = 5026; not vectorized in Go).
// go: builtinJSONValidStringSig.Clone L2 (BuiltinFunc::clone_from_base)
pub static builtinJSONValidStringSig: SigDesc = SigDesc {
    name: "builtinJSONValidStringSig",
    pb_code: 5026,
    vectorized: false,
    drivers: JSON_VALID_STRING,
    args_fallback: ArgsFallback::None,
};

// go: builtinJSONValidOthersSig.evalInt L1
fn json_valid_others_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let datum = b.args[0].eval(ctx, st, row)?;
    if datum.is_null() {
        Ok(None)
    } else {
        Ok(Some(0))
    }
}

/// `builtinJSONValidOthersSig` (go-tipb `ScalarFuncSig_JsonValidOthersSig` = 5027; not vectorized in Go).
// go: builtinJSONValidOthersSig.Clone L2 (BuiltinFunc::clone_from_base)
pub static builtinJSONValidOthersSig: SigDesc = SigDesc {
    name: "builtinJSONValidOthersSig",
    pb_code: 5027,
    vectorized: false,
    drivers: SigDrivers::Int {
        row: json_valid_others_row,
        vec: json_own_args_vec_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_PRETTY

/// Indents a valid compact JSON byte slice matching Go `encoding/json.Indent(dst, src, "", "  ")`.
// glue: Go stdlib encoding/json.Indent("", "  ") helper for builtinJSONSPrettySig
fn json_indent_two_spaces(src: &[u8]) -> Vec<u8> {
    let mut dst = Vec::with_capacity(src.len().saturating_mul(2));
    let mut in_string = false;
    let mut escaped = false;
    let mut need_indent = false;
    let mut depth: usize = 0;

    let append_newline = |out: &mut Vec<u8>, d: usize| {
        out.push(b'\n');
        for _ in 0..d {
            out.extend_from_slice(b"  ");
        }
    };

    for &c in src {
        if in_string {
            dst.push(c);
            if escaped {
                escaped = false;
            } else if c == b'\\' {
                escaped = true;
            } else if c == b'"' {
                in_string = false;
            }
            continue;
        }
        if matches!(c, b' ' | b'\t' | b'\r' | b'\n') {
            continue;
        }
        if need_indent && c != b'}' && c != b']' {
            need_indent = false;
            depth += 1;
            append_newline(&mut dst, depth);
        }
        match c {
            b'"' => {
                in_string = true;
                dst.push(c);
            }
            b'{' | b'[' => {
                need_indent = true;
                dst.push(c);
            }
            b',' => {
                dst.push(c);
                append_newline(&mut dst, depth);
            }
            b':' => {
                dst.extend_from_slice(b": ");
            }
            b'}' | b']' => {
                if need_indent {
                    need_indent = false;
                } else {
                    depth = depth.saturating_sub(1);
                    append_newline(&mut dst, depth);
                }
                dst.push(c);
            }
            _ => dst.push(c),
        }
    }
    dst
}

/// `jsonPrettyFunctionClass`.
#[derive(Debug)]
pub struct JsonPrettyFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_PRETTY` function class singleton (`builtin.go:950`).
pub static JSON_PRETTY_CLASS: JsonPrettyFunctionClass = JsonPrettyFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONPretty,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for JsonPrettyFunctionClass {
    // go: jsonPrettyFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETJson])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.add_flag(mysql::BinaryFlag);
        tp.set_flen(mysql::MaxBlobWidth * 4);
        Ok(bf.with_sig(&builtinJSONSPrettySig))
    }
}

// go: builtinJSONSPrettySig.evalString L1
// go: pkg/expression/builtin_json_vec.go builtinJSONSPrettySig.vecEvalString L1
#[eval_fn(String)]
pub fn json_pretty(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    obj: &BinaryJSON<'_>,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let buf = obj.marshal_json()?;
    out.extend_from_slice(&json_indent_two_spaces(&buf));
    Ok(Some(()))
}

/// `builtinJSONSPrettySig` (go-tipb `ScalarFuncSig_JsonPrettySig` = 5018).
// go: builtinJSONSPrettySig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONSPrettySig.vectorized L1
pub static builtinJSONSPrettySig: SigDesc = SigDesc {
    name: "builtinJSONSPrettySig",
    pb_code: 5018,
    vectorized: true,
    drivers: JSON_PRETTY,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_QUOTE

/// `jsonQuoteFunctionClass`.
#[derive(Debug)]
pub struct JsonQuoteFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_QUOTE` function class singleton (`builtin.go:951`).
pub static JSON_QUOTE_CLASS: JsonQuoteFunctionClass = JsonQuoteFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONQuote,
        min_args: 1,
        max_args: 1,
    },
};

impl JsonQuoteFunctionClass {
    // go: jsonQuoteFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        if args[0].get_type(ctx).eval_type() != ETString {
            return Err(ErrIncorrectType
                .gen_with_stack_by_args(vec![Arg::from("1"), Arg::from("json_quote")]));
        }
        Ok(())
    }
}

impl FunctionClass for JsonQuoteFunctionClass {
    // go: jsonQuoteFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        let eval_ctx = ctx.get_eval_ctx();
        self.verify_args(&*eval_ctx, &args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        disable_parse_json_flag4_expr(&*eval_ctx, &mut bf.args[0]);
        let arg_flen = bf.args[0].get_type(&*eval_ctx).get_flen();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.add_flag(mysql::BinaryFlag);
        tp.set_flen(arg_flen.wrapping_mul(6).wrapping_add(2));
        Ok(bf.with_sig(&builtinJSONQuoteSig))
    }
}

/// Encodes a byte slice as a JSON string matching Go 1.25 `encoding/json.Encoder` with
/// `SetEscapeHTML(false)` (used by `builtinJSONQuoteSig`: escapes `\\`, `\"`, `\b`, `\f`, `\n`,
/// `\r`, `\t`, other `< 0x20` bytes as `\u00xx`, U+2028/U+2029, and invalid UTF-8 as `\ufffd`).
// glue: Go stdlib encoding/json.Encoder(escapeHTML=false) helper for builtinJSONQuoteSig
fn json_quote_encode_string(s: &[u8], out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve(s.len() + 2);
    out.push(b'"');
    let mut start = 0;
    let mut i = 0;
    while i < s.len() {
        let b = s[i];
        if b < 0x80 {
            if b >= 0x20 && b != b'"' && b != b'\\' {
                i += 1;
                continue;
            }
            if start < i {
                out.extend_from_slice(&s[start..i]);
            }
            match b {
                b'\\' | b'"' => out.extend_from_slice(&[b'\\', b]),
                0x08 => out.extend_from_slice(b"\\b"),
                0x0c => out.extend_from_slice(b"\\f"),
                b'\n' => out.extend_from_slice(b"\\n"),
                b'\r' => out.extend_from_slice(b"\\r"),
                b'\t' => out.extend_from_slice(b"\\t"),
                _ => {
                    out.extend_from_slice(b"\\u00");
                    out.push(HEX[(b >> 4) as usize]);
                    out.push(HEX[(b & 0xF) as usize]);
                }
            }
            i += 1;
            start = i;
            continue;
        }
        let (c, size) = tidb_base::gostd::decode_rune(&s[i..]);
        if c == '\u{FFFD}' && size == 1 {
            if start < i {
                out.extend_from_slice(&s[start..i]);
            }
            out.extend_from_slice(b"\\ufffd");
            i += size;
            start = i;
            continue;
        }
        if c == '\u{2028}' || c == '\u{2029}' {
            if start < i {
                out.extend_from_slice(&s[start..i]);
            }
            out.extend_from_slice(b"\\u202");
            out.push(HEX[(c as u32 & 0xF) as usize]);
            i += size;
            start = i;
            continue;
        }
        i += size;
    }
    if start < s.len() {
        out.extend_from_slice(&s[start..]);
    }
    out.push(b'"');
}

// go: builtinJSONQuoteSig.evalString L1
// go: pkg/expression/builtin_json_vec.go builtinJSONQuoteSig.vecEvalString L1
#[eval_fn(String)]
pub fn json_quote(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    s: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    json_quote_encode_string(s, out);
    Ok(Some(()))
}

/// `builtinJSONQuoteSig` (go-tipb `ScalarFuncSig_JsonQuoteSig` = 5019).
// go: builtinJSONQuoteSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONQuoteSig.vectorized L1
pub static builtinJSONQuoteSig: SigDesc = SigDesc {
    name: "builtinJSONQuoteSig",
    pb_code: 5019,
    vectorized: true,
    drivers: JSON_QUOTE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_STORAGE_FREE

/// `jsonStorageFreeFunctionClass`.
#[derive(Debug)]
pub struct JsonStorageFreeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_STORAGE_FREE` function class singleton (`builtin.go:954`).
pub static JSON_STORAGE_FREE_CLASS: JsonStorageFreeFunctionClass = JsonStorageFreeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONStorageFree,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for JsonStorageFreeFunctionClass {
    // go: jsonStorageFreeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETJson])?;
        Ok(bf.with_sig(&builtinJSONStorageFreeSig))
    }
}

// go: builtinJSONStorageFreeSig.evalInt L1
// go: pkg/expression/builtin_json_vec.go builtinJSONStorageFreeSig.vecEvalInt L1
#[eval_fn(Int)]
pub fn json_storage_free(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    _obj: &BinaryJSON<'_>,
) -> Result<Option<i64>, Error> {
    Ok(Some(0))
}

/// `builtinJSONStorageFreeSig` (go-tipb `ScalarFuncSig_JsonStorageFreeSig` = 5028).
// go: builtinJSONStorageFreeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONStorageFreeSig.vectorized L1
pub static builtinJSONStorageFreeSig: SigDesc = SigDesc {
    name: "builtinJSONStorageFreeSig",
    pb_code: 5028,
    vectorized: true,
    drivers: JSON_STORAGE_FREE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_STORAGE_SIZE

/// `jsonStorageSizeFunctionClass`.
#[derive(Debug)]
pub struct JsonStorageSizeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_STORAGE_SIZE` function class singleton (`builtin.go:955`).
pub static JSON_STORAGE_SIZE_CLASS: JsonStorageSizeFunctionClass = JsonStorageSizeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONStorageSize,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for JsonStorageSizeFunctionClass {
    // go: jsonStorageSizeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETJson])?;
        Ok(bf.with_sig(&builtinJSONStorageSizeSig))
    }
}

// go: builtinJSONStorageSizeSig.evalInt L1
// go: pkg/expression/builtin_json_vec.go builtinJSONStorageSizeSig.vecEvalInt L1
#[eval_fn(Int)]
pub fn json_storage_size(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    obj: &BinaryJSON<'_>,
) -> Result<Option<i64>, Error> {
    Ok(Some(obj.value.len() as i64 + 1))
}

/// `builtinJSONStorageSizeSig` (go-tipb `ScalarFuncSig_JsonStorageSizeSig` = 5021).
// go: builtinJSONStorageSizeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONStorageSizeSig.vectorized L1
pub static builtinJSONStorageSizeSig: SigDesc = SigDesc {
    name: "builtinJSONStorageSizeSig",
    pb_code: 5021,
    vectorized: true,
    drivers: JSON_STORAGE_SIZE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_DEPTH

/// `jsonDepthFunctionClass`.
#[derive(Debug)]
pub struct JsonDepthFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_DEPTH` function class singleton (`builtin.go:956`).
pub static JSON_DEPTH_CLASS: JsonDepthFunctionClass = JsonDepthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONDepth,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for JsonDepthFunctionClass {
    // go: jsonDepthFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETJson])?;
        Ok(bf.with_sig(&builtinJSONDepthSig))
    }
}

// go: builtinJSONDepthSig.evalInt L1
// go: pkg/expression/builtin_json_vec.go builtinJSONDepthSig.vecEvalInt L1
#[eval_fn(Int)]
pub fn json_depth(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    obj: &BinaryJSON<'_>,
) -> Result<Option<i64>, Error> {
    Ok(Some(obj.get_elem_depth() as i64))
}

/// `builtinJSONDepthSig` (go-tipb `ScalarFuncSig_JsonDepthSig` = 5022).
// go: builtinJSONDepthSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONDepthSig.vectorized L1
pub static builtinJSONDepthSig: SigDesc = SigDesc {
    name: "builtinJSONDepthSig",
    pb_code: 5022,
    vectorized: true,
    drivers: JSON_DEPTH,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_MERGE & JSON_MERGE_PRESERVE

/// `tipb.ScalarFuncSig_JsonMergeSig`.
const PB_CODE_JSON_MERGE: i32 = 5008;
/// `tipb.ScalarFuncSig_JsonMergePreserveSig`.
const PB_CODE_JSON_MERGE_PRESERVE: i32 = 5016;

/// `jsonMergeFunctionClass`.
#[derive(Debug)]
pub struct JsonMergeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_MERGE` function class singleton (`builtin.go:938`).
pub static JSON_MERGE_CLASS: JsonMergeFunctionClass = JsonMergeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONMerge,
        min_args: 2,
        max_args: -1,
    },
};

impl JsonMergeFunctionClass {
    // go: jsonMergeFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[])
    }
}

impl FunctionClass for JsonMergeFunctionClass {
    // go: jsonMergeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&*ctx.get_eval_ctx(), &args)?;
        let arg_tps = vec![ETJson; args.len()];
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETJson, &arg_tps)?;
        Ok(bf.with_sig(&builtinJSONMergeSig))
    }
}

/// `jsonMergePreserveFunctionClass`.
#[derive(Debug)]
pub struct JsonMergePreserveFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_MERGE_PRESERVE` function class singleton (`builtin.go:949`).
pub static JSON_MERGE_PRESERVE_CLASS: JsonMergePreserveFunctionClass =
    JsonMergePreserveFunctionClass {
        base: BaseFunctionClass {
            func_name: ast::JSONMergePreserve,
            min_args: 2,
            max_args: -1,
        },
    };

impl JsonMergePreserveFunctionClass {
    // go: jsonMergePreserveFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[])
    }
}

impl FunctionClass for JsonMergePreserveFunctionClass {
    // go: jsonMergePreserveFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&*ctx.get_eval_ctx(), &args)?;
        let arg_tps = vec![ETJson; args.len()];
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETJson, &arg_tps)?;
        let mut sig = bf.with_sig(&builtinJSONMergeSig);
        sig.pb_code = PB_CODE_JSON_MERGE_PRESERVE;
        Ok(sig)
    }
}

// go: builtinJSONMergeSig.evalJSON L1
// go: pkg/expression/builtin_json_vec.go builtinJSONMergeSig.vecEvalJSON L1
#[eval_fn(Json, lazy, args(Json))]
pub fn json_merge(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let mut values = Vec::with_capacity(args.len());
    for i in 0..args.len() {
        let Some(v) = args.json(ctx, i)? else {
            return Ok(None);
        };
        values.push(v.into_owned());
    }
    let refs: Vec<BinaryJSON<'_>> = values.iter().map(|v| v.as_ref()).collect();
    let res = merge_binary_json(&refs);
    if f.pb_code == PB_CODE_JSON_MERGE {
        type_ctx(ctx).append_warning(
            errDeprecatedSyntaxNoReplacement
                .fast_gen_by_args(vec![Arg::from("JSON_MERGE"), Arg::from("")]),
        );
    }
    Ok(Some(res))
}

/// `builtinJSONMergeSig` (go-tipb `ScalarFuncSig_JsonMergeSig` = 5008, also used by
/// `JSON_MERGE_PRESERVE` with `ScalarFuncSig_JsonMergePreserveSig` = 5016).
// go: builtinJSONMergeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONMergeSig.vectorized L1
pub static builtinJSONMergeSig: SigDesc = SigDesc {
    name: "builtinJSONMergeSig",
    pb_code: PB_CODE_JSON_MERGE,
    vectorized: true,
    drivers: JSON_MERGE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_MERGE_PATCH

/// `jsonMergePatchFunctionClass`.
#[derive(Debug)]
pub struct JsonMergePatchFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_MERGE_PATCH` function class singleton (`builtin.go:948`).
pub static JSON_MERGE_PATCH_CLASS: JsonMergePatchFunctionClass = JsonMergePatchFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONMergePatch,
        min_args: 2,
        max_args: -1,
    },
};

impl JsonMergePatchFunctionClass {
    // go: jsonMergePatchFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[])
    }
}

impl FunctionClass for JsonMergePatchFunctionClass {
    // go: jsonMergePatchFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&*ctx.get_eval_ctx(), &args)?;
        let arg_tps = vec![ETJson; args.len()];
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETJson, &arg_tps)?;
        Ok(bf.with_sig(&builtinJSONMergePatchSig))
    }
}

// go: builtinJSONMergePatchSig.evalJSON L1
// go: pkg/expression/builtin_json_vec.go builtinJSONMergePatchSig.vecEvalJSON L1
#[eval_fn(Json, lazy, args(Json))]
pub fn json_merge_patch(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let mut owned: Vec<Option<BinaryJSON<'static>>> = Vec::with_capacity(args.len());
    for i in 0..args.len() {
        owned.push(args.json(ctx, i)?.map(|v| v.into_owned()));
    }
    let refs: Vec<Option<BinaryJSON<'_>>> = owned
        .iter()
        .map(|opt| opt.as_ref().map(|v| v.as_ref()))
        .collect();
    merge_patch_binary_json(&refs)
}

/// `builtinJSONMergePatchSig` (go-tipb `ScalarFuncSig_JsonMergePatchSig` = 5015).
// go: builtinJSONMergePatchSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONMergePatchSig.vectorized L1
pub static builtinJSONMergePatchSig: SigDesc = SigDesc {
    name: "builtinJSONMergePatchSig",
    pb_code: 5015,
    vectorized: true,
    drivers: JSON_MERGE_PATCH,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_CONTAINS_PATH

/// Case-insensitively matches Go's `strings.ToLower(s) == "all" | "one"`.
// glue: ASCII case-insensitive match for JSON_CONTAINS_PATH / JSON_SEARCH one_or_all arg
#[inline]
fn normalize_one_or_all(raw: &[u8]) -> Option<&'static str> {
    if raw.eq_ignore_ascii_case(b"all") {
        Some(JSONContainsPathAll)
    } else if raw.eq_ignore_ascii_case(b"one") {
        Some(JSONContainsPathOne)
    } else {
        None
    }
}

/// `jsonContainsPathFunctionClass`.
#[derive(Debug)]
pub struct JsonContainsPathFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_CONTAINS_PATH` function class singleton (`builtin.go:944`).
pub static JSON_CONTAINS_PATH_CLASS: JsonContainsPathFunctionClass =
    JsonContainsPathFunctionClass {
        base: BaseFunctionClass {
            func_name: ast::JSONContainsPath,
            min_args: 3,
            max_args: -1,
        },
    };

impl JsonContainsPathFunctionClass {
    // go: jsonContainsPathFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[0])
    }
}

impl FunctionClass for JsonContainsPathFunctionClass {
    // go: jsonContainsPathFunctionClass.getFunction L1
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
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &arg_tps)?;
        if let Some(cache) = JsonPathCache::from_path_args(&bf.args[2..]) {
            bf.extra = SigExtra::JsonPathCache(cache);
        }
        Ok(bf.with_sig(&builtinJSONContainsPathSig))
    }
}

// go: builtinJSONContainsPathSig.evalInt L1
// go: pkg/expression/builtin_json_vec.go builtinJSONContainsPathSig.vecEvalInt L1
#[eval_fn(Int, lazy, args(Json, String))]
pub fn json_contains_path(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(obj) = args.json(ctx, 0)? else {
        return Ok(None);
    };
    let obj = obj.into_owned();
    let Some(contain_type_raw) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let Some(contain_type) = normalize_one_or_all(&contain_type_raw) else {
        return Err(
            ErrJSONBadOneOrAllArg.gen_with_stack_by_args(vec![Arg::from("json_contains_path")])
        );
    };
    let mut contains = 1_i64;
    for i in 2..args.len() {
        let Some(path) = args.string(ctx, i)? else {
            return Ok(None);
        };
        let path_expr = parse_cached_json_path(f, i - 2, &path)?;
        let (_, exists) = obj.extract(std::slice::from_ref(&path_expr));
        if exists && contain_type == JSONContainsPathOne {
            return Ok(Some(1));
        } else if !exists && contain_type == JSONContainsPathOne {
            contains = 0;
        } else if !exists && contain_type == JSONContainsPathAll {
            return Ok(Some(0));
        }
    }
    Ok(Some(contains))
}

/// `builtinJSONContainsPathSig` (go-tipb `ScalarFuncSig_JsonContainsPathSig` = 5017).
// go: builtinJSONContainsPathSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONContainsPathSig.vectorized L1
pub static builtinJSONContainsPathSig: SigDesc = SigDesc {
    name: "builtinJSONContainsPathSig",
    pb_code: 5017,
    vectorized: true,
    drivers: JSON_CONTAINS_PATH,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_SEARCH

/// `jsonSearchFunctionClass`.
#[derive(Debug)]
pub struct JsonSearchFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_SEARCH` function class singleton (`builtin.go:953`).
pub static JSON_SEARCH_CLASS: JsonSearchFunctionClass = JsonSearchFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONSearch,
        min_args: 3,
        max_args: -1,
    },
};

impl JsonSearchFunctionClass {
    // go: jsonSearchFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[0])
    }
}

impl FunctionClass for JsonSearchFunctionClass {
    // go: jsonSearchFunctionClass.getFunction L1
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
        if bf.args.len() >= 5
            && let Some(cache) = JsonPathCache::from_path_args(&bf.args[4..])
        {
            bf.extra = SigExtra::JsonPathCache(cache);
        }
        Ok(bf.with_sig(&builtinJSONSearchSig))
    }
}

// go: builtinJSONSearchSig.evalJSON L1
// go: pkg/expression/builtin_json_vec.go builtinJSONSearchSig.vecEvalJSON L1
#[eval_fn(Json, lazy, args(Json, String))]
pub fn json_search(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let Some(obj) = args.json(ctx, 0)? else {
        return Ok(None);
    };
    let obj = obj.into_owned();
    let Some(contain_type_raw) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let contain_type = if f.vector() {
        // Go vecEvalJSON checks json/search/type NULLs first, then lets obj.Search
        // validate containType (returning ErrJSONBadOneOrAllArg after escape/paths).
        normalize_one_or_all(&contain_type_raw).unwrap_or("")
    } else {
        let Some(ct) = normalize_one_or_all(&contain_type_raw) else {
            return Err(ErrInvalidJSONContainsPathType.clone());
        };
        ct
    };
    let Some(search_str) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    let search_bytes = search_str.into_owned();

    let mut escape = b'\\';
    if args.len() >= 4
        && let Some(escape_str) = args.string(ctx, 3)?
    {
        if escape_str.is_empty() {
            escape = b'\\';
        } else if escape_str.len() == 1 {
            escape = escape_str[0];
        } else {
            return Err(errIncorrectArgs.gen_with_stack_by_args(vec![Arg::from("ESCAPE")]));
        }
    }

    let mut path_exprs = Vec::new();
    if args.len() >= 5 {
        path_exprs.reserve(args.len() - 4);
        for i in 4..args.len() {
            let Some(s) = args.string(ctx, i)? else {
                if f.vector() {
                    // Go builtin_json_vec.go:572 breaks on NULL path rather than returning NULL.
                    break;
                }
                return Ok(None);
            };
            path_exprs.push(parse_cached_json_path(f, i - 4, &s)?);
        }
    }

    let (bj, is_null) = obj.search(contain_type, &search_bytes, escape, &path_exprs)?;
    if is_null { Ok(None) } else { Ok(Some(bj)) }
}

/// `builtinJSONSearchSig` (go-tipb `ScalarFuncSig_JsonSearchSig` = 5020).
// go: builtinJSONSearchSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONSearchSig.vectorized L1
pub static builtinJSONSearchSig: SigDesc = SigDesc {
    name: "builtinJSONSearchSig",
    pb_code: 5020,
    vectorized: true,
    drivers: JSON_SEARCH,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_KEYS

/// `jsonKeysFunctionClass`.
#[derive(Debug)]
pub struct JsonKeysFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_KEYS` function class singleton (`builtin.go:957`).
pub static JSON_KEYS_CLASS: JsonKeysFunctionClass = JsonKeysFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONKeys,
        min_args: 1,
        max_args: 2,
    },
};

impl JsonKeysFunctionClass {
    // go: jsonKeysFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[0])
    }
}

impl FunctionClass for JsonKeysFunctionClass {
    // go: jsonKeysFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&*ctx.get_eval_ctx(), &args)?;
        let mut arg_tps = vec![ETJson];
        if args.len() == 2 {
            arg_tps.push(ETString);
        }
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETJson, &arg_tps)?;
        if bf.args.len() == 2 {
            if let Some(cache) = JsonPathCache::from_path_args(&bf.args[1..2]) {
                bf.extra = SigExtra::JsonPathCache(cache);
            }
            Ok(bf.with_sig(&builtinJSONKeys2ArgsSig))
        } else {
            Ok(bf.with_sig(&builtinJSONKeysSig))
        }
    }
}

// go: builtinJSONKeysSig.evalJSON L1
// go: pkg/expression/builtin_json_vec.go builtinJSONKeysSig.vecEvalJSON L1
#[eval_fn(Json)]
pub fn json_keys(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    res: &BinaryJSON<'_>,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    if res.type_code != JSONTypeCodeObject {
        return Ok(None);
    }
    Ok(Some(res.get_keys()))
}

/// `builtinJSONKeysSig` (go-tipb `ScalarFuncSig_JsonKeysSig` = 5023).
// go: builtinJSONKeysSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONKeysSig.vectorized L1
pub static builtinJSONKeysSig: SigDesc = SigDesc {
    name: "builtinJSONKeysSig",
    pb_code: 5023,
    vectorized: true,
    drivers: JSON_KEYS,
    args_fallback: ArgsFallback::None,
};

// go: builtinJSONKeys2ArgsSig.evalJSON L1
// go: pkg/expression/builtin_json_vec.go builtinJSONKeys2ArgsSig.vecEvalJSON L1
#[eval_fn(Json, lazy, args(Json, String))]
pub fn json_keys_2args(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let Some(res) = args.json(ctx, 0)? else {
        return Ok(None);
    };
    let res = res.into_owned();
    let Some(path) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let path_expr = parse_cached_json_path(f, 0, &path)?;
    if path_expr.could_match_multiple_values() {
        return Err(ErrInvalidJSONPathMultipleSelection.clone());
    }
    if f.vector() && res.type_code != JSONTypeCodeObject {
        // Go builtin_json_vec.go:799 returns NULL before Extract when top-level doc is not an object.
        return Ok(None);
    }
    let (extracted, exists) = res.extract(std::slice::from_ref(&path_expr));
    if !exists || extracted.type_code != JSONTypeCodeObject {
        return Ok(None);
    }
    Ok(Some(extracted.get_keys()))
}

/// `builtinJSONKeys2ArgsSig` (go-tipb `ScalarFuncSig_JsonKeys2ArgsSig` = 5025).
// go: builtinJSONKeys2ArgsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONKeys2ArgsSig.vectorized L1
pub static builtinJSONKeys2ArgsSig: SigDesc = SigDesc {
    name: "builtinJSONKeys2ArgsSig",
    pb_code: 5025,
    vectorized: true,
    drivers: JSON_KEYS_2ARGS,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_LENGTH

/// `jsonLengthFunctionClass`.
#[derive(Debug)]
pub struct JsonLengthFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_LENGTH` function class singleton (`builtin.go:958`).
pub static JSON_LENGTH_CLASS: JsonLengthFunctionClass = JsonLengthFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONLength,
        min_args: 1,
        max_args: 2,
    },
};

impl FunctionClass for JsonLengthFunctionClass {
    // go: jsonLengthFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut arg_tps = Vec::with_capacity(args.len());
        arg_tps.push(ETJson);
        if args.len() == 2 {
            arg_tps.push(ETString);
        }
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &arg_tps)?;
        if bf.args.len() == 2
            && let Some(cache) = JsonPathCache::from_path_args(&bf.args[1..2])
        {
            bf.extra = SigExtra::JsonPathCache(cache);
        }
        Ok(bf.with_sig(&builtinJSONLengthSig))
    }
}

// go: builtinJSONLengthSig.evalInt L1
// go: pkg/expression/builtin_json_vec.go builtinJSONLengthSig.vecEvalInt L1
#[eval_fn(Int, lazy, args(Json, String))]
pub fn json_length(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(obj) = args.json(ctx, 0)? else {
        return Ok(None);
    };
    let obj = obj.into_owned();
    let target = if args.len() == 2 {
        let Some(path) = args.string(ctx, 1)? else {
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
        extracted
    } else {
        obj.as_ref()
    };
    if target.type_code != JSONTypeCodeObject && target.type_code != JSONTypeCodeArray {
        return Ok(Some(1));
    }
    Ok(Some(target.get_elem_count() as i64))
}

/// `builtinJSONLengthSig` (go-tipb `ScalarFuncSig_JsonLengthSig` = 5024).
// go: builtinJSONLengthSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONLengthSig.vectorized L1
pub static builtinJSONLengthSig: SigDesc = SigDesc {
    name: "builtinJSONLengthSig",
    pb_code: 5024,
    vectorized: true,
    drivers: JSON_LENGTH,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_SET / JSON_INSERT / JSON_REPLACE

/// Shared argument preparation for `(json_doc, path, val[, path, val]...)` mutation functions.
// glue: shared builder helper for jsonSet/jsonInsert/jsonReplace/jsonArrayAppend/jsonArrayInsert
fn build_json_path_value_func(
    ctx: &dyn BuildContext,
    func_name: &'static str,
    args: Vec<ExprRef>,
    sig: &'static SigDesc,
) -> Result<BuiltinFunc, Error> {
    let mut arg_tps = Vec::with_capacity(args.len());
    arg_tps.push(ETJson);
    let mut i = 1;
    while i + 1 < args.len() {
        arg_tps.push(ETString);
        arg_tps.push(ETJson);
        i += 2;
    }
    let mut bf = new_base_builtin_func_with_tp(ctx, func_name, args, ETJson, &arg_tps)?;
    let eval_ctx = ctx.get_eval_ctx();
    for i in (2..bf.args.len()).step_by(2) {
        disable_parse_json_flag4_expr(&*eval_ctx, &mut bf.args[i]);
    }
    let path_args: Vec<ExprRef> = bf.args.iter().skip(1).step_by(2).cloned().collect();
    if let Some(cache) = JsonPathCache::from_path_args(&path_args) {
        bf.extra = SigExtra::JsonPathCache(cache);
    }
    Ok(bf.with_sig(sig))
}

// go: jsonModify L1
fn json_modify_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
    mt: JSONModifyType,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let Some(res) = b.args[0].eval_json(ctx, st, row)? else {
        return Ok(None);
    };
    let res = res.into_owned();
    let pairs = (b.args.len() - 1) / 2;
    let mut path_exprs = Vec::with_capacity(pairs);
    for (slot, i) in (1..b.args.len()).step_by(2).enumerate() {
        let Some(s) = b.args[i].eval_string(ctx, st, row)? else {
            return Ok(None);
        };
        path_exprs.push(parse_cached_json_path_bf(b, slot, &s)?);
    }
    let mut values = Vec::with_capacity(pairs);
    for i in (2..b.args.len()).step_by(2) {
        let value = match b.args[i].eval_json(ctx, st, row)? {
            Some(v) => v.into_owned(),
            None => create_binary_json(JSONValue::Nil),
        };
        values.push(value);
    }
    let value_refs: Vec<BinaryJSON<'_>> = values.iter().map(|v| v.as_ref()).collect();
    let out = res.modify(&path_exprs, &value_refs, mt)?;
    Ok(Some(out))
}

// go: pkg/expression/builtin_json_vec.go vecJSONModify L1
fn json_modify_vec(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
    mt: JSONModifyType,
) -> Result<(), Error> {
    let nr = input.num_rows();
    let mut json_buf = rt::empty_column();
    eval_arg(0, &mut json_buf)?;

    let pairs = (b.args.len() - 1) / 2;
    let mut str_bufs = Vec::with_capacity(pairs);
    for i in (1..b.args.len()).step_by(2) {
        let mut buf = rt::empty_column();
        eval_arg(i, &mut buf)?;
        str_bufs.push(buf);
    }
    let mut val_bufs = Vec::with_capacity(pairs);
    for i in (2..b.args.len()).step_by(2) {
        let mut buf = rt::empty_column();
        eval_arg(i, &mut buf)?;
        val_bufs.push(buf);
    }

    result.reserve_json(nr);
    let mut path_exprs = Vec::with_capacity(pairs);
    let mut values = Vec::with_capacity(pairs);
    for i in 0..nr {
        if json_buf.is_null(i) {
            result.append_null();
            continue;
        }
        path_exprs.clear();
        values.clear();
        let mut is_null = false;
        for (slot, sbuf) in str_bufs.iter().enumerate() {
            if sbuf.is_null(i) {
                is_null = true;
                break;
            }
            path_exprs.push(parse_cached_json_path_bf(b, slot, sbuf.get_string(i))?);
        }
        if is_null {
            result.append_null();
            continue;
        }
        for vbuf in &val_bufs {
            if vbuf.is_null(i) {
                values.push(create_binary_json(JSONValue::Nil));
            } else {
                values.push(vbuf.get_json(i).into_owned());
            }
        }
        let value_refs: Vec<BinaryJSON<'_>> = values.iter().map(|v| v.as_ref()).collect();
        let res = json_buf.get_json(i).modify(&path_exprs, &value_refs, mt)?;
        result.append_json(&res);
    }
    Ok(())
}

/// `jsonSetFunctionClass`.
#[derive(Debug)]
pub struct JsonSetFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_SET` function class singleton (`builtin.go:934`).
pub static JSON_SET_CLASS: JsonSetFunctionClass = JsonSetFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONSet,
        min_args: 3,
        max_args: -1,
    },
};

impl FunctionClass for JsonSetFunctionClass {
    // go: jsonSetFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        if args.len() & 1 != 1 {
            return Err(ErrIncorrectParameterCount
                .gen_with_stack_by_args(vec![Arg::from(self.base.func_name)]));
        }
        build_json_path_value_func(ctx, self.base.func_name, args, &builtinJSONSetSig)
    }
}

// go: builtinJSONSetSig.evalJSON L1
fn json_set_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    json_modify_row(b, ctx, st, row, JSONModifySet)
}

// go: pkg/expression/builtin_json_vec.go builtinJSONSetSig.vecEvalJSON L1
fn json_set_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    json_modify_vec(b, ctx, st, eval_arg, input, result, JSONModifySet)
}

/// `builtinJSONSetSig` (go-tipb `ScalarFuncSig_JsonSetSig` = 5004).
// go: builtinJSONSetSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONSetSig.vectorized L1
pub static builtinJSONSetSig: SigDesc = SigDesc {
    name: "builtinJSONSetSig",
    pb_code: 5004,
    vectorized: true,
    drivers: SigDrivers::Json {
        row: json_set_row,
        vec: json_own_args_vec_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(json_set_vec),
};

/// `jsonInsertFunctionClass`.
#[derive(Debug)]
pub struct JsonInsertFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_INSERT` function class singleton (`builtin.go:935`).
pub static JSON_INSERT_CLASS: JsonInsertFunctionClass = JsonInsertFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONInsert,
        min_args: 3,
        max_args: -1,
    },
};

impl FunctionClass for JsonInsertFunctionClass {
    // go: jsonInsertFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        if args.len() & 1 != 1 {
            return Err(ErrIncorrectParameterCount
                .gen_with_stack_by_args(vec![Arg::from(self.base.func_name)]));
        }
        build_json_path_value_func(ctx, self.base.func_name, args, &builtinJSONInsertSig)
    }
}

// go: builtinJSONInsertSig.evalJSON L1
fn json_insert_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    json_modify_row(b, ctx, st, row, JSONModifyInsert)
}

// go: pkg/expression/builtin_json_vec.go builtinJSONInsertSig.vecEvalJSON L1
fn json_insert_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    json_modify_vec(b, ctx, st, eval_arg, input, result, JSONModifyInsert)
}

/// `builtinJSONInsertSig` (go-tipb `ScalarFuncSig_JsonInsertSig` = 5005).
// go: builtinJSONInsertSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONInsertSig.vectorized L1
pub static builtinJSONInsertSig: SigDesc = SigDesc {
    name: "builtinJSONInsertSig",
    pb_code: 5005,
    vectorized: true,
    drivers: SigDrivers::Json {
        row: json_insert_row,
        vec: json_own_args_vec_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(json_insert_vec),
};

/// `jsonReplaceFunctionClass`.
#[derive(Debug)]
pub struct JsonReplaceFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_REPLACE` function class singleton (`builtin.go:936`).
pub static JSON_REPLACE_CLASS: JsonReplaceFunctionClass = JsonReplaceFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONReplace,
        min_args: 3,
        max_args: -1,
    },
};

impl FunctionClass for JsonReplaceFunctionClass {
    // go: jsonReplaceFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        if args.len() & 1 != 1 {
            return Err(ErrIncorrectParameterCount
                .gen_with_stack_by_args(vec![Arg::from(self.base.func_name)]));
        }
        build_json_path_value_func(ctx, self.base.func_name, args, &builtinJSONReplaceSig)
    }
}

// go: builtinJSONReplaceSig.evalJSON L1
fn json_replace_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    json_modify_row(b, ctx, st, row, JSONModifyReplace)
}

// go: pkg/expression/builtin_json_vec.go builtinJSONReplaceSig.vecEvalJSON L1
fn json_replace_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    json_modify_vec(b, ctx, st, eval_arg, input, result, JSONModifyReplace)
}

/// `builtinJSONReplaceSig` (go-tipb `ScalarFuncSig_JsonReplaceSig` = 5006).
// go: builtinJSONReplaceSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONReplaceSig.vectorized L1
pub static builtinJSONReplaceSig: SigDesc = SigDesc {
    name: "builtinJSONReplaceSig",
    pb_code: 5006,
    vectorized: true,
    drivers: SigDrivers::Json {
        row: json_replace_row,
        vec: json_own_args_vec_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(json_replace_vec),
};

// ---------------------------------------------------------------- JSON_REMOVE

/// `jsonRemoveFunctionClass`.
#[derive(Debug)]
pub struct JsonRemoveFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_REMOVE` function class singleton (`builtin.go:937`).
pub static JSON_REMOVE_CLASS: JsonRemoveFunctionClass = JsonRemoveFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONRemove,
        min_args: 2,
        max_args: -1,
    },
};

impl FunctionClass for JsonRemoveFunctionClass {
    // go: jsonRemoveFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut arg_tps = Vec::with_capacity(args.len());
        arg_tps.push(ETJson);
        arg_tps.resize(args.len(), ETString);
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETJson, &arg_tps)?;
        if let Some(cache) = JsonPathCache::from_path_args(&bf.args[1..]) {
            bf.extra = SigExtra::JsonPathCache(cache);
        }
        Ok(bf.with_sig(&builtinJSONRemoveSig))
    }
}

// go: builtinJSONRemoveSig.evalJSON L1
// go: pkg/expression/builtin_json_vec.go builtinJSONRemoveSig.vecEvalJSON L1
#[eval_fn(Json, lazy, args(Json, String))]
pub fn json_remove(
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
    let out = res.remove(&path_exprs)?;
    Ok(Some(out))
}

/// `builtinJSONRemoveSig` (go-tipb `ScalarFuncSig_JsonRemoveSig` = 5007).
// go: builtinJSONRemoveSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONRemoveSig.vectorized L1
pub static builtinJSONRemoveSig: SigDesc = SigDesc {
    name: "builtinJSONRemoveSig",
    pb_code: 5007,
    vectorized: true,
    drivers: JSON_REMOVE,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- JSON_ARRAY_APPEND

/// `jsonArrayAppendFunctionClass`.
#[derive(Debug)]
pub struct JsonArrayAppendFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_ARRAY_APPEND` function class singleton (`builtin.go:946`).
pub static JSON_ARRAY_APPEND_CLASS: JsonArrayAppendFunctionClass = JsonArrayAppendFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONArrayAppend,
        min_args: 3,
        max_args: -1,
    },
};

impl JsonArrayAppendFunctionClass {
    // go: jsonArrayAppendFunctionClass.verifyArgs L1
    fn verify_args(&self, args: &[ExprRef]) -> Result<(), Error> {
        if args.len() < 3 || (args.len() & 1 != 1) {
            return Err(ErrIncorrectParameterCount
                .gen_with_stack_by_args(vec![Arg::from(self.base.func_name)]));
        }
        Ok(())
    }
}

impl FunctionClass for JsonArrayAppendFunctionClass {
    // go: jsonArrayAppendFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.verify_args(&args)?;
        build_json_path_value_func(ctx, self.base.func_name, args, &builtinJSONArrayAppendSig)
    }
}

// go: builtinJSONArrayAppendSig.appendJSONArray L1
fn append_json_array(
    b: &BuiltinFunc,
    slot: usize,
    res: BinaryJSON<'static>,
    p: &[u8],
    v: BinaryJSON<'_>,
) -> Result<BinaryJSON<'static>, Error> {
    let path_expr = parse_cached_json_path_bf(b, slot, p)?;
    if path_expr.could_match_multiple_values() {
        return Err(ErrInvalidJSONPathMultipleSelection.clone());
    }
    let (obj, exists) = res.extract(std::slice::from_ref(&path_expr));
    if !exists {
        return Ok(res);
    }
    let obj_owned = if obj.type_code != JSONTypeCodeArray {
        create_binary_json_with_check(&JSONValue::Array(vec![JSONValue::BinaryJSON(
            obj.into_owned(),
        )]))?
    } else {
        obj.into_owned()
    };
    let merged = merge_binary_json(&[obj_owned.as_ref(), v]);
    res.modify(
        std::slice::from_ref(&path_expr),
        &[merged.as_ref()],
        JSONModifySet,
    )
}

// go: builtinJSONArrayAppendSig.evalJSON L1
fn json_array_append_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let Some(res) = b.args[0].eval_json(ctx, st, row)? else {
        return Ok(None);
    };
    let mut res = res.into_owned();
    for (slot, i) in (1..b.args.len() - 1).step_by(2).enumerate() {
        let Some(s) = b.args[i].eval_string(ctx, st, row)? else {
            return Ok(None);
        };
        let value = match b.args[i + 1].eval_json(ctx, st, row)? {
            Some(v) => v.into_owned(),
            None => create_binary_json(JSONValue::Nil),
        };
        res = append_json_array(b, slot, res, &s, value.as_ref())?;
    }
    Ok(Some(res))
}

// go: pkg/expression/builtin_json_vec.go builtinJSONArrayAppendSig.vecEvalJSON L1
fn json_array_append_vec(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let nr = input.num_rows();
    let m = (b.args.len() - 1) / 2;
    let mut json_buf = rt::empty_column();
    eval_arg(0, &mut json_buf)?;

    let mut path_bufs = Vec::with_capacity(m);
    let mut val_bufs = Vec::with_capacity(m);
    for i in (1..b.args.len() - 1).step_by(2) {
        let mut pbuf = rt::empty_column();
        eval_arg(i, &mut pbuf)?;
        path_bufs.push(pbuf);
        let mut vbuf = rt::empty_column();
        eval_arg(i + 1, &mut vbuf)?;
        val_bufs.push(vbuf);
    }

    result.reserve_json(nr);
    for i in 0..nr {
        if json_buf.is_null(i) {
            result.append_null();
            continue;
        }
        let mut res = json_buf.get_json(i).into_owned();
        let mut is_null = false;
        for j in 0..m {
            if path_bufs[j].is_null(i) {
                is_null = true;
                break;
            }
            let s = path_bufs[j].get_string(i);
            let v = if val_bufs[j].is_null(i) {
                create_binary_json(JSONValue::Nil)
            } else {
                val_bufs[j].get_json(i).into_owned()
            };
            res = append_json_array(b, j, res, s, v.as_ref())?;
        }
        if is_null {
            result.append_null();
        } else {
            result.append_json(&res);
        }
    }
    Ok(())
}

/// `builtinJSONArrayAppendSig` (go-tipb `ScalarFuncSig_JsonArrayAppendSig` = 5013).
// go: builtinJSONArrayAppendSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONArrayAppendSig.vectorized L1
pub static builtinJSONArrayAppendSig: SigDesc = SigDesc {
    name: "builtinJSONArrayAppendSig",
    pb_code: 5013,
    vectorized: true,
    drivers: SigDrivers::Json {
        row: json_array_append_row,
        vec: json_own_args_vec_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(json_array_append_vec),
};

// ---------------------------------------------------------------- JSON_ARRAY_INSERT

/// `jsonArrayInsertFunctionClass`.
#[derive(Debug)]
pub struct JsonArrayInsertFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `JSON_ARRAY_INSERT` function class singleton (`builtin.go:947`).
pub static JSON_ARRAY_INSERT_CLASS: JsonArrayInsertFunctionClass = JsonArrayInsertFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONArrayInsert,
        min_args: 3,
        max_args: -1,
    },
};

impl FunctionClass for JsonArrayInsertFunctionClass {
    // go: jsonArrayInsertFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        if args.len() & 1 != 1 {
            return Err(ErrIncorrectParameterCount
                .gen_with_stack_by_args(vec![Arg::from(self.base.func_name)]));
        }
        build_json_path_value_func(ctx, self.base.func_name, args, &builtinJSONArrayInsertSig)
    }
}

// go: builtinJSONArrayInsertSig.evalJSON L1
fn json_array_insert_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let Some(res) = b.args[0].eval_json(ctx, st, row)? else {
        return Ok(None);
    };
    let mut res = res.into_owned();
    for (slot, i) in (1..b.args.len() - 1).step_by(2).enumerate() {
        let Some(s) = b.args[i].eval_string(ctx, st, row)? else {
            return Ok(None);
        };
        let path_expr = parse_cached_json_path_bf(b, slot, &s)?;
        if path_expr.could_match_multiple_values() {
            return Err(ErrInvalidJSONPathMultipleSelection.clone());
        }
        let value = match b.args[i + 1].eval_json(ctx, st, row)? {
            Some(v) => v.into_owned(),
            None => create_binary_json(JSONValue::Nil),
        };
        res = res.array_insert(&path_expr, &value.as_ref())?;
    }
    Ok(Some(res))
}

// go: pkg/expression/builtin_json_vec.go builtinJSONArrayInsertSig.vecEvalJSON L1
fn json_array_insert_vec(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let nr = input.num_rows();
    let m = (b.args.len() - 1) / 2;
    let mut json_buf = rt::empty_column();
    eval_arg(0, &mut json_buf)?;

    let mut path_bufs = Vec::with_capacity(m);
    let mut val_bufs = Vec::with_capacity(m);
    for i in 1..b.args.len() {
        let mut buf = rt::empty_column();
        eval_arg(i, &mut buf)?;
        if i & 1 == 0 {
            val_bufs.push(buf);
        } else {
            path_bufs.push(buf);
        }
    }

    result.reserve_json(nr);
    for i in 0..nr {
        if json_buf.is_null(i) {
            result.append_null();
            continue;
        }
        let mut res = json_buf.get_json(i).into_owned();
        let mut is_null = false;
        for j in 0..m {
            if path_bufs[j].is_null(i) {
                is_null = true;
                break;
            }
            let path_expr = parse_cached_json_path_bf(b, j, path_bufs[j].get_string(i))?;
            if path_expr.could_match_multiple_values() {
                return Err(ErrInvalidJSONPathMultipleSelection.clone());
            }
            let value = if val_bufs[j].is_null(i) {
                create_binary_json(JSONValue::Nil)
            } else {
                val_bufs[j].get_json(i).into_owned()
            };
            res = res.array_insert(&path_expr, &value.as_ref())?;
        }
        if is_null {
            result.append_null();
        } else {
            result.append_json(&res);
        }
    }
    Ok(())
}

/// `builtinJSONArrayInsertSig` (go-tipb `ScalarFuncSig_JsonArrayInsertSig` = 5014).
// go: builtinJSONArrayInsertSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_json_vec.go builtinJSONArrayInsertSig.vectorized L1
pub static builtinJSONArrayInsertSig: SigDesc = SigDesc {
    name: "builtinJSONArrayInsertSig",
    pb_code: 5014,
    vectorized: true,
    drivers: SigDrivers::Json {
        row: json_array_insert_row,
        vec: json_own_args_vec_placeholder,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(json_array_insert_vec),
};

// ---------------------------------------------------------------- JSON_SCHEMA_VALID

/// `jsonSchemaValidFunctionClass` (`pkg/expression/builtin_json.go:1812`).
pub struct JsonSchemaValidFunctionClass {
    /// Embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// Singleton function class for `JSON_SCHEMA_VALID`.
pub static JSON_SCHEMA_VALID_CLASS: JsonSchemaValidFunctionClass = JsonSchemaValidFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::JSONSchemaValid,
        min_args: 2,
        max_args: 2,
    },
};

impl JsonSchemaValidFunctionClass {
    // go: jsonSchemaValidFunctionClass.verifyArgs L1
    fn verify_args(&self, ctx: &dyn EvalContext, args: &[ExprRef]) -> Result<(), Error> {
        self.base.verify_args(args)?;
        verify_json_args_type(ctx, self.base.func_name, true, args, &[0, 1])?;
        if let Expr::Constant(c0) = args[0].as_ref()
            && !c0.value.is_null()
        {
            if c0.value.get_bytes().is_empty() {
                return Err(ErrInvalidJSONTextInParam.gen_with_stack_by_args(vec![
                    Arg::from(1i64),
                    Arg::from("json_schema_valid"),
                    Arg::from("The document is empty."),
                    Arg::from(0i64),
                ]));
            }
            if let Expr::Constant(c1) = args[1].as_ref()
                && !c1.value.is_null()
                && c1.value.get_bytes().is_empty()
            {
                return Err(ErrInvalidJSONTextInParam.gen_with_stack_by_args(vec![
                    Arg::from(2i64),
                    Arg::from("json_schema_valid"),
                    Arg::from("The document is empty."),
                    Arg::from(0i64),
                ]));
            }
        }
        Ok(())
    }
}

impl FunctionClass for JsonSchemaValidFunctionClass {
    // go: jsonSchemaValidFunctionClass.getFunction L1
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
        bf.extra = SigExtra::JsonSchemaCache(BuiltinFuncCache::new());
        Ok(bf.with_sig(&builtinJSONSchemaValidSig))
    }
}

/// Parses a JSON schema from `schema_data`, mapping unmarshal errors identically to Go
/// `pkg/expression/builtin_json.go:1887-1898`.
// glue: shared helper for cached and uncached schema compilation in builtinJSONSchemaValidSig.evalInt
fn compile_json_schema(schema_data: &BinaryJSON<'_>) -> Result<Arc<JsonSchema>, Error> {
    let data_bin = schema_data.marshal_json()?;
    JsonSchema::unmarshal_json(&data_bin)
        .map(Arc::new)
        .map_err(|e| {
            ErrInvalidJSONType.gen_with_stack_by_args(vec![
                Arg::from(1i64),
                Arg::from("json_schema_valid"),
                Arg::from(e.into_err_type_arg()),
            ])
        })
}

// go: builtinJSONSchemaValidSig.evalInt L1
// go: builtinJSONSchemaValidSig.Clone L2 (BuiltinFunc::clone_from_base resets BuiltinFuncCache)
fn json_schema_valid_row(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let Some(schema_data) = b.args[0].eval_json(ctx, st, row)? else {
        return Ok(None);
    };

    let schema = if b.args[0].const_level() >= ConstOnlyInContext {
        if let SigExtra::JsonSchemaCache(cache) = &b.extra {
            cache.get_or_init_cache(ctx, || compile_json_schema(&schema_data))?
        } else {
            compile_json_schema(&schema_data)?
        }
    } else {
        compile_json_schema(&schema_data)?
    };

    let Some(doc_data) = b.args[1].eval_json(ctx, st, row)? else {
        return Ok(None);
    };
    let doc_data_bin = doc_data.marshal_json()?;
    let valid = schema.validate_bytes(&doc_data_bin).map_err(|e| match e {
        crate::json_schema::SchemaValidateError::CyclicRef(r) => ErrInvalidJSONType
            .gen_with_stack_by_args(vec![
                Arg::from(1i64),
                Arg::from("json_schema_valid"),
                Arg::from(format!("acyclic $ref schema (cyclic $ref {r:?} detected)")),
            ]),
        crate::json_schema::SchemaValidateError::InvalidDocument(msg) => {
            tidb_base::errors::new(msg)
        }
    })?;
    Ok(Some(i64::from(valid)))
}

/// `builtinJSONSchemaValidSig` (`pkg/expression/builtin_json.go:1858`, not pushed down / non-vectorized).
pub static builtinJSONSchemaValidSig: SigDesc = SigDesc {
    name: "builtinJSONSchemaValidSig",
    pb_code: 0,
    vectorized: false,
    drivers: SigDrivers::Int {
        row: json_schema_valid_row,
        vec: json_own_args_vec_placeholder,
        args: &[],
    },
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

    #[test]
    fn json_schema_valid_core_and_error_parity() {
        let ev = es::new_eval_context(vec![]);
        let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
        let str_ft = new_field_type(mysql::TypeVarchar);
        let null_ft = new_field_type(mysql::TypeNull);

        let mk_arg = |val: Option<&str>| -> ExprRef {
            match val {
                None => {
                    let mut d = Datum::default();
                    d.set_null();
                    Expr::Constant(Constant::new(d, null_ft.clone())).into_ref()
                }
                Some(s) => {
                    let mut d = Datum::default();
                    d.set_string(s.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
                    Expr::Constant(Constant::new(d, str_ft.clone())).into_ref()
                }
            }
        };

        let eval_one = |schema: Option<&str>, doc: Option<&str>| -> Result<Option<i64>, Error> {
            let e = new_function_base(
                &*ctx,
                ast::JSONSchemaValid,
                new_field_type(mysql::TypeUnspecified),
                vec![mk_arg(schema), mk_arg(doc)],
            )?;
            let st = EvalState::new();
            e.eval_int(&*ev, &st, Row::default())
        };

        // NULL propagation & empty-string build errors (3141)
        assert_eq!(eval_one(None, None).unwrap(), None);
        assert_eq!(eval_one(None, Some("")).unwrap(), None);
        assert_eq!(eval_one(None, Some("{}")).unwrap(), None);
        assert_eq!(eval_one(Some("{}"), None).unwrap(), None);

        let err_empty1 = eval_one(Some(""), None).unwrap_err();
        let se1 = tidb_base::terror::to_sql_error(&err_empty1);
        assert_eq!(se1.code, 3141);
        assert_eq!(
            String::from_utf8_lossy(&se1.message),
            "Invalid JSON text in argument 1 to function json_schema_valid: \"The document is empty.\" at position 0."
        );

        let err_empty2 = eval_one(Some("{}"), Some("")).unwrap_err();
        let se2 = tidb_base::terror::to_sql_error(&err_empty2);
        assert_eq!(se2.code, 3141);
        assert_eq!(
            String::from_utf8_lossy(&se2.message),
            "Invalid JSON text in argument 2 to function json_schema_valid: \"The document is empty.\" at position 0."
        );

        // Invalid JSON syntax in schema (3140)
        let err_syntax = eval_one(Some("invalid"), None).unwrap_err();
        assert_eq!(tidb_base::terror::to_sql_error(&err_syntax).code, 3140);

        // Invalid schema JSON type (3853, evaluated before NULL doc short-circuit)
        for bad in ["123", "[]", "\"str\"", r#"{"$id": 123}"#] {
            let err = eval_one(Some(bad), Some("{}")).unwrap_err();
            let se = tidb_base::terror::to_sql_error(&err);
            assert_eq!(se.code, 3853, "case {bad}");
            assert_eq!(
                String::from_utf8_lossy(&se.message),
                "Invalid JSON type in argument 1 to function json_schema_valid; an object is required.",
                "case {bad}"
            );
        }
        let err_123_null = eval_one(Some("123"), None).unwrap_err();
        assert_eq!(tidb_base::terror::to_sql_error(&err_123_null).code, 3853);

        // Invalid keyword values (3853 with keyword unmarshal error text)
        for (bad_schema, expected_substr) in [
            (r#"{"type": 123}"#, "error unmarshaling type from json:"),
            (
                r#"{"type": "bogus"}"#,
                r#"error unmarshaling type from json: "bogus" is not a valid type"#,
            ),
            (
                r#"{"type": null}"#,
                r#"error unmarshaling type from json: "" is not a valid type"#,
            ),
            (
                r#"{"minimum": "abc"}"#,
                "error unmarshaling minimum from json:",
            ),
            (
                r#"{"pattern": "["}"#,
                "error unmarshaling pattern from json: error parsing regexp: missing closing ]: `[`",
            ),
        ] {
            let err = eval_one(Some(bad_schema), Some("{}")).unwrap_err();
            let se = tidb_base::terror::to_sql_error(&err);
            let msg = String::from_utf8_lossy(&se.message);
            assert_eq!(se.code, 3853, "case {bad_schema}");
            assert!(
                msg.contains(expected_substr),
                "case {bad_schema}: got {msg}"
            );
        }

        // Go v8.5.8 qri-io/jsonschema parity matrix
        let cases: &[(&str, &str, i64)] = &[
            ("null", "{}", 0),
            ("true", "123", 1),
            ("false", "123", 0),
            ("{}", "{}", 1),
            (r#"{"required": ["a","b"]}"#, r#"{"a": 5}"#, 0),
            (r#"{"required": ["a","b"]}"#, r#"{"a": 5, "b": 6}"#, 1),
            (r#"{"type": ["string"]}"#, "{}", 0),
            (r#"{"type": ["string"]}"#, r#""foobar""#, 1),
            (r#"{"type": ["object"]}"#, "{}", 1),
            (r#"{"type": ["object"]}"#, r#""foobar""#, 0),
            (r#"{"type": "boolean"}"#, r#""true""#, 1),
            (r#"{"type": "boolean"}"#, r#""1""#, 1),
            (r#"{"type": "boolean"}"#, r#""yes""#, 0),
            (r#"{"properties": {"a": {"type": "number"}}}"#, "{}", 1),
            (
                r#"{"properties": {"a": {"type": "number"}}}"#,
                r#"{"a": "foobar"}"#,
                0,
            ),
            (
                r#"{"properties": {"a": {"type": "number"}}}"#,
                r#"{"a": 5}"#,
                1,
            ),
            (
                r#"{"properties": {"a": {"type": "number", "minimum": 6}}}"#,
                r#"{"a": 5}"#,
                0,
            ),
            (r#"{"minimum": null}"#, "5", 1),
            (
                r#"{"properties": {"a": {"type": "string", "pattern": "^a"}}}"#,
                r#"{"a": "abc"}"#,
                1,
            ),
            (
                r#"{"properties": {"a": {"type": "string", "pattern": "^a"}}}"#,
                r#"{"a": "cba"}"#,
                0,
            ),
            (r#"{"uniqueItems": false}"#, "[1, 1]", 0),
            (r#"{"uniqueItems": true}"#, "[1, 1]", 0),
            (r#"{"uniqueItems": true}"#, "[1, 2]", 1),
            (
                r##"{"$defs": {"a": {"type": "integer"}}, "$ref": "#/$defs/a"}"##,
                "42",
                1,
            ),
            (
                r##"{"$defs": {"a": {"type": "integer"}}, "$ref": "#/$defs/a"}"##,
                r#""hi""#,
                0,
            ),
            (
                r##"{"definitions": {"a": {"type": "integer"}}, "$ref": "#/definitions/a"}"##,
                "42",
                0,
            ),
            (
                r##"{"$id": "https://example.com/root.json", "$defs": {"a": {"$anchor": "foo", "type": "integer"}}, "$ref": "#foo"}"##,
                "42",
                1,
            ),
            (
                r##"{"$id": "https://example.com/root.json", "$defs": {"a": {"$anchor": "foo", "type": "integer"}}, "$ref": "#foo"}"##,
                r#""x""#,
                0,
            ),
            (
                r#"{"dependentRequired": {"a": ["b"]}}"#,
                r#"{"a": null}"#,
                1,
            ),
            (
                r#"{"dependentRequired": {"a": ["b"]}}"#,
                r#"{"a": 1, "b": null}"#,
                0,
            ),
            (
                r#"{"dependentRequired": {"a": ["b"]}}"#,
                r#"{"a": 1, "b": 2}"#,
                1,
            ),
            (
                r#"{"dependentSchemas": {"a": {"required": ["b"]}}}"#,
                r#"{"a": null}"#,
                0,
            ),
            (r#"{"format": "email"}"#, r#""foo@bar.com""#, 1),
            (r#"{"format": "email"}"#, r#""Foo <foo@bar.com>""#, 1),
            (r#"{"format": "email"}"#, r#""not-an-email""#, 0),
            (r#"{"format": "ipv4"}"#, r#""::ffff:192.0.2.1""#, 1),
            (r#"{"format": "ipv6"}"#, r#""192.0.2.1""#, 0),
            (r#"{"format": "date-time"}"#, r#""2020-01-01t00:00:00z""#, 1),
            (r#"{"format": "date"}"#, r#""2020-02-29""#, 1),
            (r#"{"format": "date"}"#, r#""2021-02-29""#, 0),
            (r#"{"format": "time"}"#, r#""12:34:56Z""#, 1),
            (
                r#"{"properties": {"a": {"type": "integer"}}, "additionalProperties": false}"#,
                r#"{"a": 1, "b": 2}"#,
                0,
            ),
            (
                r#"{"allOf": [{"properties": {"a": true}}], "unevaluatedProperties": false}"#,
                r#"{"a": 1}"#,
                1,
            ),
            (
                r#"{"allOf": [{"properties": {"a": true}}], "unevaluatedProperties": false}"#,
                r#"{"a": 1, "b": 2}"#,
                0,
            ),
            (
                r#"{"items": [{"type": "integer"}], "additionalItems": false}"#,
                "[1, 2]",
                0,
            ),
            (
                r#"{"items": [{"type": "integer"}], "additionalItems": false}"#,
                "[1]",
                1,
            ),
            (
                r#"{"items": {"type": "integer"}, "additionalItems": false}"#,
                "[1, 2]",
                1,
            ),
            (
                r#"{"contains": {"type": "integer"}, "minContains": 2, "maxContains": 3}"#,
                r#"[1, "a", 2]"#,
                1,
            ),
            (
                r#"{"contains": {"type": "integer"}, "minContains": 2, "maxContains": 3}"#,
                r#"[1, "a"]"#,
                0,
            ),
            (
                r#"{"if": {"type": "integer"}, "then": {"minimum": 10}, "else": {"type": "string"}}"#,
                "5",
                0,
            ),
            (
                r#"{"if": {"type": "integer"}, "then": {"minimum": 10}, "else": {"type": "string"}}"#,
                "15",
                1,
            ),
            (
                r#"{"if": {"type": "integer"}, "then": {"minimum": 10}, "else": {"type": "string"}}"#,
                r#""ok""#,
                1,
            ),
            (
                r#"{"if": {"type": "integer"}, "then": {"minimum": 10}, "else": {"type": "string"}}"#,
                "true",
                0,
            ),
            (r#"{"const": 1}"#, "1.0", 1),
            (r#"{"const": true}"#, "1", 0),
            (r#"{"enum": [1, "a", null]}"#, "1.0", 1),
            (r#"{"multipleOf": 0.5}"#, "1.5", 1),
            (r#"{"multipleOf": 0.5}"#, "1.2", 0),
            (r#"{"minLength": 2, "maxLength": 3}"#, r#""你好""#, 1),
            (r#"{"minLength": 2, "maxLength": 3}"#, r#""你好世界""#, 0),
        ];

        for (schema, doc, expected) in cases {
            let got = eval_one(Some(schema), Some(doc))
                .unwrap_or_else(|e| panic!("JSON_SCHEMA_VALID({schema}, {doc}) failed: {e}"));
            assert_eq!(got, Some(*expected), "JSON_SCHEMA_VALID({schema}, {doc})");
        }
    }

    #[test]
    fn json_schema_valid_cache_and_clone_reset() {
        let ev = es::new_eval_context(vec![]);
        let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
        let str_ft = new_field_type(mysql::TypeVarchar);
        let mut d = Datum::default();
        d.set_string(
            br#"{"type": "integer", "minimum": 10}"#.to_vec(),
            "utf8mb4_bin".to_owned(),
        );
        let schema_const = Expr::Constant(Constant::new(d, str_ft.clone())).into_ref();
        let doc_col = Expr::Column(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(str_ft.clone()),
            ..Column::default()
        })
        .into_ref();

        let e = new_function_base(
            &*ctx,
            ast::JSONSchemaValid,
            new_field_type(mysql::TypeUnspecified),
            vec![schema_const, doc_col],
        )
        .unwrap();
        let e_clone = (*e).clone().into_ref();

        let mut chk = new_chunk_with_capacity(&[str_ft], 2);
        chk.append_string(0, b"5");
        chk.append_string(0, b"15");

        let st = EvalState::new();
        assert_eq!(e.eval_int(&*ev, &st, chk.get_row(0)).unwrap(), Some(0));
        assert_eq!(e.eval_int(&*ev, &st, chk.get_row(1)).unwrap(), Some(1));

        // Original populated its schema cache; clone starts with an empty cache.
        let Expr::ScalarFunction(sf_orig) = e.as_ref() else {
            panic!("expected ScalarFunction");
        };
        let SigExtra::JsonSchemaCache(orig_cache) = &sf_orig.function.extra else {
            panic!("expected JsonSchemaCache");
        };
        assert!(orig_cache.get_cache(ev.ctx_id()).is_some());

        let Expr::ScalarFunction(sf_clone) = e_clone.as_ref() else {
            panic!("expected ScalarFunction");
        };
        let SigExtra::JsonSchemaCache(clone_cache) = &sf_clone.function.extra else {
            panic!("expected JsonSchemaCache");
        };
        assert!(clone_cache.get_cache(ev.ctx_id()).is_none());
        assert_eq!(
            e_clone.eval_int(&*ev, &st, chk.get_row(1)).unwrap(),
            Some(1)
        );
        assert!(clone_cache.get_cache(ev.ctx_id()).is_some());
    }
}
