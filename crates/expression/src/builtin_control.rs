//! go-file: pkg/expression/builtin_control.go
//! go-file: pkg/expression/builtin_control_vec_generated.go
//!
//! The control functions (`pkg/expression/builtin_control.go`, block D08.9): the type
//! inference `InferType4ControlFuncs` and its helpers (ported ahead of the control functions
//! because COALESCE, D08.4 batch 2, uses it), CASE WHEN (`caseWhenFunctionClass` and the
//! eight `builtinCaseWhen*Sig` signatures with their vector versions; work item "CASE WHEN
//! expression function", specs/D08.9-misc-funcs/spec.md §7), and IF / IFNULL (`ifFunctionClass`,
//! `ifNullFunctionClass`, and their sixteen `builtinIf*Sig` / `builtinIfNull*Sig` signatures;
//! specs/D08.9-misc-funcs/spec.md §9.2). NULLIF, LEAD and LAG are later parts of D08.9.

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{
    self, BinaryFlag, DefaultCharset, DefaultCollationName, MaxRealWidth, NotNullFlag,
};
use tidb_parser::ast::funcs as ast;
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
    ETVectorFloat32, EvalType, UnspecifiedLength,
};
use tidb_types::etc::{FieldType, is_binary_str, is_non_binary_str, is_string};
use tidb_types::field_type::{
    agg_field_type, aggregate_eval_type, set_bin_chs_cln_flag, set_type_flag,
    try_to_fix_flen_of_datetime,
};
use tidb_types::json::BinaryJSON;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::time::{Duration, Time};
use tidb_types::vector::VectorFloat32;

use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_field_types};
use crate::builtin_registry::FunctionClass;
use crate::collation::check_and_derive_collation_from_exprs;
use crate::context::{BuildContext, EvalContext};
use crate::eval::{Args, BuiltinFunc, SigDesc, SigView};
use crate::expression::{ExprRef, wrap_with_is_true};
use tidb_expression_macros::eval_fn;

/// The larger of two display widths; -1 (unknown, e.g. an expression) gives `MaxRealWidth`.
// go: maxlen L1
pub(crate) fn maxlen(lhs_flen: isize, rhs_flen: isize) -> isize {
    // -1 indicates that the length is unknown, such as the case for expressions.
    if lhs_flen < 0 || rhs_flen < 0 {
        return MaxRealWidth;
    }
    lhs_flen.max(rhs_flen)
}

// go: setFlenFromArgs L1
fn set_flen_from_args(
    eval_type: EvalType,
    result_field_type: &mut FieldType,
    arg_tps: &[&FieldType],
) {
    if eval_type == ETDecimal || eval_type == ETInt {
        let mut max_arg_flen = 0;
        for tp in arg_tps {
            let mut flag_len = 0;
            if !mysql::has_unsigned_flag(tp.get_flag()) {
                flag_len = 1;
            }
            let mut flen = tp.get_flen() - flag_len;
            if tp.get_decimal() != UnspecifiedLength {
                flen -= tp.get_decimal();
            }
            max_arg_flen = maxlen(max_arg_flen, flen);
        }
        // For a decimal field, the `length` and `flen` are not the same.
        // `length` only holds the binary data, while `flen` represents the number of digits required to display the field, including the negative sign.
        // In the current implementation of TiDB, `flen` and `length` are treated as the same, so the `length` of a decimal may be inconsistent with that of MySQL.
        let result_flen = max_arg_flen + result_field_type.get_decimal() + 1; // account for -1 len fields
        result_field_type.set_flen_under_limit(result_flen);
    } else if eval_type == ETString {
        let mut max_len = 0;
        for tp in arg_tps {
            match tp.get_type() {
                mysql::TypeTiny => max_len = maxlen(4, max_len),
                mysql::TypeShort => max_len = maxlen(6, max_len),
                mysql::TypeInt24 => max_len = maxlen(9, max_len),
                mysql::TypeLong => max_len = maxlen(11, max_len),
                mysql::TypeLonglong => max_len = maxlen(20, max_len),
                _ => {
                    let arg_flen = tp.get_flen();
                    if arg_flen == UnspecifiedLength {
                        result_field_type.set_flen(UnspecifiedLength);
                        return;
                    }
                    max_len = maxlen(arg_flen, max_len);
                }
            }
        }
        result_field_type.set_flen(max_len);
    } else {
        let mut max_len = 0;
        for tp in arg_tps {
            max_len = maxlen(tp.get_flen(), max_len);
        }
        result_field_type.set_flen(max_len);
    }
}

// go: setDecimalFromArgs L1
fn set_decimal_from_args(
    eval_type: EvalType,
    result_field_type: &mut FieldType,
    arg_tps: &[&FieldType],
) {
    if eval_type == ETInt {
        result_field_type.set_decimal(0);
    } else {
        let mut max_decimal = 0;
        for tp in arg_tps {
            if tp.get_decimal() == UnspecifiedLength {
                result_field_type.set_decimal(UnspecifiedLength);
                return;
            }
            max_decimal = max_decimal.max(tp.get_decimal());
        }
        result_field_type.set_decimal_under_limit(max_decimal);
    }
}

/// NonBinaryStr means the arg is a string but not binary string
// go: hasNonBinaryStr L1
fn has_non_binary_str(args: &[&FieldType]) -> bool {
    args.iter().any(|a| is_non_binary_str(a))
}

// go: hasBinaryStr L1
fn has_binary_str(args: &[&FieldType]) -> bool {
    args.iter().any(|a| is_binary_str(a))
}

// go: addCollateAndCharsetAndFlagFromArgs L1
fn add_collate_and_charset_and_flag_from_args(
    ctx: &dyn BuildContext,
    func_name: &str,
    eval_type: EvalType,
    result_field_type: &mut FieldType,
    args: &[ExprRef],
) -> Result<(), Error> {
    let ectx = ctx.get_eval_ctx();
    match func_name {
        ast::If | ast::Ifnull | ast::WindowFuncLead | ast::WindowFuncLag => {
            if args.len() != 2 {
                panic!("unexpected length of args for if/ifnull/lead/lag");
            }
            let lhs = args[0].get_type(&*ectx).into_owned();
            let rhs = args[1].get_type(&*ectx).into_owned();
            if is_non_binary_str(&lhs) && !is_binary_str(&rhs) {
                let ec = check_and_derive_collation_from_exprs(ctx, func_name, eval_type, args)?;
                result_field_type.set_collate(&ec.collation);
                result_field_type.set_charset(&ec.charset);
                result_field_type.set_flag(0);
                if mysql::has_binary_flag(lhs.get_flag()) || !is_non_binary_str(&rhs) {
                    result_field_type.add_flag(BinaryFlag);
                }
            } else if is_non_binary_str(&rhs) && !is_binary_str(&lhs) {
                let ec = check_and_derive_collation_from_exprs(ctx, func_name, eval_type, args)?;
                result_field_type.set_collate(&ec.collation);
                result_field_type.set_charset(&ec.charset);
                result_field_type.set_flag(0);
                if mysql::has_binary_flag(rhs.get_flag()) || !is_non_binary_str(&lhs) {
                    result_field_type.add_flag(BinaryFlag);
                }
            } else if is_binary_str(&lhs) || is_binary_str(&rhs) || !eval_type.is_string_kind() {
                set_bin_chs_cln_flag(result_field_type);
            } else {
                result_field_type.set_charset(DefaultCharset);
                result_field_type.set_collate(DefaultCollationName);
                result_field_type.set_flag(0);
            }
        }
        ast::Case => {
            if args.is_empty() {
                panic!("unexpected length 0 of args for casewhen");
            }
            let ec = check_and_derive_collation_from_exprs(ctx, func_name, eval_type, args)?;
            result_field_type.set_collate(&ec.collation);
            result_field_type.set_charset(&ec.charset);
            for a in args {
                let tp = a.get_type(&*ectx);
                if mysql::has_binary_flag(tp.get_flag()) || !is_non_binary_str(&tp) {
                    result_field_type.add_flag(BinaryFlag);
                    break;
                }
            }
        }
        ast::Coalesce => {
            // TODO ast.Case and ast.Coalesce should be merged into the same branch
            let owned: Vec<FieldType> = args
                .iter()
                .map(|a| a.get_type(&*ectx).into_owned())
                .collect();
            let arg_types: Vec<&FieldType> = owned.iter().collect();

            let non_binary_str_exist = has_non_binary_str(&arg_types);
            let binary_str_exist = has_binary_str(&arg_types);
            if !binary_str_exist && non_binary_str_exist {
                let ec = check_and_derive_collation_from_exprs(ctx, func_name, eval_type, args)?;
                result_field_type.set_collate(&ec.collation);
                result_field_type.set_charset(&ec.charset);
                result_field_type.set_flag(0);

                // hasNonStringType means that there is a type that is not string
                let has_non_string_type = arg_types.iter().any(|t| !is_string(t.get_type()));
                if has_non_string_type {
                    result_field_type.add_flag(BinaryFlag);
                }
            } else if binary_str_exist || !eval_type.is_string_kind() {
                set_bin_chs_cln_flag(result_field_type);
            } else {
                result_field_type.set_charset(DefaultCharset);
                result_field_type.set_collate(DefaultCollationName);
                result_field_type.set_flag(0);
            }
        }
        _ => panic!("unexpected function: {func_name}"),
    }
    Ok(())
}

/// InferType4ControlFuncs infer result type for builtin IF, IFNULL, NULLIF, CASEWHEN, COALESCE, LEAD and LAG.
// go: InferType4ControlFuncs L1
pub fn infer_type4_control_funcs(
    ctx: &dyn BuildContext,
    func_name: &str,
    args: &[ExprRef],
) -> Result<FieldType, Error> {
    let args_num = args.len();
    if args_num == 0 {
        panic!("unexpected length 0 of args");
    }
    let ectx = ctx.get_eval_ctx();
    let types: Vec<FieldType> = args
        .iter()
        .map(|a| a.get_type(&*ectx).into_owned())
        .collect();
    drop(ectx);
    let mut null_fields: Vec<&FieldType> = Vec::with_capacity(args_num);
    let mut not_null_fields: Vec<&FieldType> = Vec::with_capacity(args_num);
    for t in &types {
        if t.get_type() == mysql::TypeNull {
            null_fields.push(t);
        } else {
            not_null_fields.push(t);
        }
    }
    let mut result_field_type;
    if null_fields.len() == args_num {
        // all field is TypeNull
        result_field_type = null_fields[0].clone();
        // If any of arg is NULL, result type need unset NotNullFlag.
        let mut temp_flag = result_field_type.get_flag();
        set_type_flag(&mut temp_flag, NotNullFlag, false);
        result_field_type.set_flag(temp_flag);

        result_field_type.set_type(mysql::TypeNull);
        result_field_type.set_flen(0);
        result_field_type.set_decimal(0);
        set_bin_chs_cln_flag(&mut result_field_type);
    } else {
        if not_null_fields.len() == 1 {
            result_field_type = not_null_fields[0].clone();
        } else {
            result_field_type = agg_field_type(&not_null_fields);
            let mut temp_flag = 0;
            let eval_type = aggregate_eval_type(&not_null_fields, &mut temp_flag);
            result_field_type.set_flag(temp_flag);
            set_decimal_from_args(eval_type, &mut result_field_type, &not_null_fields);
            add_collate_and_charset_and_flag_from_args(
                ctx,
                func_name,
                eval_type,
                &mut result_field_type,
                args,
            )?;
            set_flen_from_args(eval_type, &mut result_field_type, &not_null_fields);
        }

        // If any of arg is NULL, result type need unset NotNullFlag.
        if !null_fields.is_empty() {
            let mut temp_flag = result_field_type.get_flag();
            set_type_flag(&mut temp_flag, NotNullFlag, false);
            result_field_type.set_flag(temp_flag);
        }

        let result_eval_type = result_field_type.eval_type();
        // fix decimal for int and string.
        if result_eval_type == ETInt {
            result_field_type.set_decimal(0);
        } else if result_eval_type == ETString {
            result_field_type.set_decimal(UnspecifiedLength);
        }
        // fix type for enum and set
        if result_field_type.get_type() == mysql::TypeEnum
            || result_field_type.get_type() == mysql::TypeSet
        {
            match result_eval_type {
                ETInt => result_field_type.set_type(mysql::TypeLonglong),
                ETString => result_field_type.set_type(mysql::TypeVarchar),
                _ => {}
            }
        }
        // fix flen for datetime
        try_to_fix_flen_of_datetime(&mut result_field_type);
    }
    Ok(result_field_type)
}

// ---------------------------------------------------------------- CASE WHEN

/// `caseWhenFunctionClass`.
#[derive(Debug)]
pub struct CaseWhenFunctionClass {
    /// The embedded baseFunctionClass.
    pub base: BaseFunctionClass,
}

/// The function class of `case`.
pub static CASE_WHEN_CLASS: CaseWhenFunctionClass = CaseWhenFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Case,
        min_args: 1,
        max_args: -1,
    },
};

impl FunctionClass for CaseWhenFunctionClass {
    /// The arguments are `when1, then1, when2, then2, ..[, else]`. The result type is
    /// inferred from the THEN and ELSE arguments, always nullable; each WHEN is wrapped in
    /// `istrue_with_null` unless it is already an integer, and each THEN / ELSE is cast to the
    /// result type.
    // go: caseWhenFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        mut args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let l = args.len();
        // Fill in each 'THEN' clause parameter type.
        let mut then_args: Vec<ExprRef> = Vec::with_capacity(l.div_ceil(2));
        let mut i = 1;
        while i < l {
            then_args.push(Arc::clone(&args[i]));
            i += 2;
        }
        if l % 2 == 1 {
            then_args.push(Arc::clone(&args[l - 1]));
        }
        let mut field_tp = infer_type4_control_funcs(ctx, self.base.func_name, &then_args)?;
        // Here we turn off NotNullFlag. Because if all when-clauses are false,
        // the result of case-when expr is NULL.
        let mut temp_flag = field_tp.get_flag();
        set_type_flag(&mut temp_flag, NotNullFlag, false);
        field_tp.set_flag(temp_flag);
        let tp = field_tp.eval_type();

        let mut arg_tps: Vec<FieldType> = Vec::with_capacity(l);
        let mut i = 0;
        while i + 1 < l {
            args[i] = wrap_with_is_true(ctx, true, Arc::clone(&args[i]), false)?;
            arg_tps.push(args[i].get_type(&*ctx.get_eval_ctx()).into_owned());
            arg_tps.push(field_tp.clone());
            i += 2;
        }
        if l % 2 == 1 {
            arg_tps.push(field_tp.clone());
        }
        let arg_tp_refs: Vec<&FieldType> = arg_tps.iter().collect();
        let mut bf = new_base_builtin_func_with_field_types(
            ctx,
            self.base.func_name,
            args,
            tp,
            &arg_tp_refs,
        )?;
        field_tp.set_charset(bf.tp.get_charset());
        field_tp.set_collate(bf.tp.get_collate());
        bf.tp = Arc::new(field_tp);

        let sig: &'static SigDesc = match tp {
            ETInt => {
                Arc::make_mut(&mut bf.tp).set_decimal(0);
                &builtinCaseWhenIntSig
            }
            ETReal => &builtinCaseWhenRealSig,
            ETDecimal => &builtinCaseWhenDecimalSig,
            ETString => {
                Arc::make_mut(&mut bf.tp).set_decimal(UnspecifiedLength);
                &builtinCaseWhenStringSig
            }
            ETDatetime | ETTimestamp => &builtinCaseWhenTimeSig,
            ETDuration => &builtinCaseWhenDurationSig,
            ETJson => &builtinCaseWhenJSONSig,
            ETVectorFloat32 => &builtinCaseWhenVectorFloat32Sig,
            other => {
                return Err(Error::plain(format!(
                    "{} is not supported for CASE WHEN",
                    other.to_string()
                )));
            }
        };
        Ok(bf.with_sig(sig))
    }
}

// The bodies are the row versions (`evalXxx`): the THEN argument of the first WHEN that is
// true (not NULL and not 0), else the ELSE argument when there is one (an odd number of
// arguments), else NULL; an error of a WHEN or of the chosen argument is returned. The vector
// versions (`vecEvalXxx`) evaluate every argument column in order (`when1, then1, ..,
// else`) and fall back to the row version (`fallbackEvalXxx`) when one of them fails or warns,
// truncating the warnings (ArgsFallback::EveryArg); their merge is the lazy body over the
// evaluated columns.

/// The index of the argument a CASE WHEN row takes its value from: the THEN after the first
/// true WHEN, else the ELSE; `None` when no WHEN is true and there is no ELSE (the result is
/// NULL). The WHENs are evaluated in order, up to the first true one. This is the loop that
/// the eight `evalXxx` bodies share; each body then evaluates the chosen argument as its type.
// go-part: builtinCaseWhenIntSig.evalInt
// go-part: builtinCaseWhenRealSig.evalReal
// go-part: builtinCaseWhenDecimalSig.evalDecimal
// go-part: builtinCaseWhenStringSig.evalString
// go-part: builtinCaseWhenTimeSig.evalTime
// go-part: builtinCaseWhenDurationSig.evalDuration
// go-part: builtinCaseWhenJSONSig.evalJSON
// go-part: builtinCaseWhenVectorFloat32Sig.evalVectorFloat32
fn case_when_pick(ctx: &dyn EvalContext, args: &mut impl Args) -> Result<Option<usize>, Error> {
    let l = args.len();
    let mut i = 0;
    while i + 1 < l {
        let condition = args.int(ctx, i)?;
        if condition.is_none_or(|c| c == 0) {
            i += 2;
            continue;
        }
        return Ok(Some(i + 1));
    }
    // when clause(condition, result) -> args[i], args[i+1]; (i >= 0 && i+1 < l-1)
    // else clause -> args[l-1]
    // If case clause has else clause, l%2 == 1.
    if l % 2 == 1 {
        return Ok(Some(l - 1));
    }
    Ok(None)
}

/// CASE WHEN with an integer result.
// go: builtinCaseWhenIntSig.evalInt L1
// go: builtinCaseWhenIntSig.vecEvalInt L2 (RpnNode::RowFallback with ArgsFallback::EveryArg; the merge is this lazy body's vector driver)
// go: builtinCaseWhenIntSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCaseWhenIntSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn case_when_int(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    match case_when_pick(ctx, args)? {
        Some(i) => args.int(ctx, i),
        None => Ok(None),
    }
}

/// CASE WHEN with a real result.
// go: builtinCaseWhenRealSig.evalReal L1
// go: builtinCaseWhenRealSig.vecEvalReal L2 (RpnNode::RowFallback with ArgsFallback::EveryArg; the merge is this lazy body's vector driver)
// go: builtinCaseWhenRealSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCaseWhenRealSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Real, lazy)]
pub fn case_when_real(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<f64>, Error> {
    match case_when_pick(ctx, args)? {
        Some(i) => args.real(ctx, i),
        None => Ok(None),
    }
}

/// CASE WHEN with a decimal result.
// go: builtinCaseWhenDecimalSig.evalDecimal L1
// go: builtinCaseWhenDecimalSig.vecEvalDecimal L2 (RpnNode::RowFallback with ArgsFallback::EveryArg; the merge is this lazy body's vector driver)
// go: builtinCaseWhenDecimalSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCaseWhenDecimalSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Decimal, lazy)]
pub fn case_when_decimal(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<MyDecimal>, Error> {
    match case_when_pick(ctx, args)? {
        Some(i) => args.decimal(ctx, i),
        None => Ok(None),
    }
}

/// CASE WHEN with a string result.
// go: builtinCaseWhenStringSig.evalString L1
// go: builtinCaseWhenStringSig.vecEvalString L2 (RpnNode::RowFallback with ArgsFallback::EveryArg; the merge is this lazy body's vector driver)
// go: builtinCaseWhenStringSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCaseWhenStringSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy)]
pub fn case_when_string(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(i) = case_when_pick(ctx, args)? else {
        return Ok(None);
    };
    Ok(args.string(ctx, i)?.map(|v| out.extend_from_slice(&v)))
}

/// CASE WHEN with a DATETIME / DATE / TIMESTAMP result: the value of the chosen argument as
/// it is (its type and fsp are the result's, by the CAST of `getFunction`).
// go: builtinCaseWhenTimeSig.evalTime L1
// go: builtinCaseWhenTimeSig.vecEvalTime L2 (RpnNode::RowFallback with ArgsFallback::EveryArg; the merge is this lazy body's vector driver)
// go: builtinCaseWhenTimeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCaseWhenTimeSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Time, lazy)]
pub fn case_when_time(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    match case_when_pick(ctx, args)? {
        Some(i) => args.time(ctx, i),
        None => Ok(None),
    }
}

/// CASE WHEN with a TIME result. Go returns `isNull = true` with the error of a WHEN; only
/// the error is read.
// go: builtinCaseWhenDurationSig.evalDuration L1
// go: builtinCaseWhenDurationSig.vecEvalDuration L2 (RpnNode::RowFallback with ArgsFallback::EveryArg; the merge is this lazy body's vector driver)
// go: builtinCaseWhenDurationSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCaseWhenDurationSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Duration, lazy)]
pub fn case_when_duration(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Duration>, Error> {
    match case_when_pick(ctx, args)? {
        Some(i) => args.duration(ctx, i),
        None => Ok(None),
    }
}

/// CASE WHEN with a JSON result.
// go: builtinCaseWhenJSONSig.evalJSON L1
// go: builtinCaseWhenJSONSig.vecEvalJSON L2 (RpnNode::RowFallback with ArgsFallback::EveryArg; the merge is this lazy body's vector driver)
// go: builtinCaseWhenJSONSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCaseWhenJSONSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Json, lazy)]
pub fn case_when_json(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let Some(i) = case_when_pick(ctx, args)? else {
        return Ok(None);
    };
    Ok(args.json(ctx, i)?.map(|v| v.into_owned()))
}

/// CASE WHEN with a VECTOR(FLOAT32) result (no vector version in Go).
// go: builtinCaseWhenVectorFloat32Sig.evalVectorFloat32 L1
// go: builtinCaseWhenVectorFloat32Sig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(VectorFloat32, lazy, novec)]
pub fn case_when_vector_float32(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<VectorFloat32<'static>>, Error> {
    let Some(i) = case_when_pick(ctx, args)? else {
        return Ok(None);
    };
    Ok(args.vector_float32(ctx, i)?.map(|v| v.clone()))
}

// ---------------------------------------------------------------- signature descriptors

macro_rules! case_when_sig {
    ($name:ident, $pb:expr, $vec:expr, $drivers:ident, $fallback:ident) => {
        #[doc = concat!("`", stringify!($name), "`.")]
        pub static $name: SigDesc = SigDesc {
            name: stringify!($name),
            pb_code: $pb,
            vectorized: $vec,
            drivers: $drivers,
            args_fallback: crate::eval::ArgsFallback::$fallback,
        };
    };
}

// go-tipb ScalarFuncSig_CaseWhen*; the VECTOR signature has no code (Go comments its
// setPbCode out) and no vector version.
case_when_sig!(builtinCaseWhenIntSig, 4208, true, CASE_WHEN_INT, EveryArg);
case_when_sig!(builtinCaseWhenRealSig, 4209, true, CASE_WHEN_REAL, EveryArg);
case_when_sig!(
    builtinCaseWhenDecimalSig,
    4210,
    true,
    CASE_WHEN_DECIMAL,
    EveryArg
);
case_when_sig!(
    builtinCaseWhenStringSig,
    4211,
    true,
    CASE_WHEN_STRING,
    EveryArg
);
case_when_sig!(builtinCaseWhenTimeSig, 4212, true, CASE_WHEN_TIME, EveryArg);
case_when_sig!(
    builtinCaseWhenDurationSig,
    4213,
    true,
    CASE_WHEN_DURATION,
    EveryArg
);
case_when_sig!(builtinCaseWhenJSONSig, 4214, true, CASE_WHEN_JSON, EveryArg);
case_when_sig!(
    builtinCaseWhenVectorFloat32Sig,
    0,
    false,
    CASE_WHEN_VECTOR_FLOAT32,
    None
);

// ---------------------------------------------------------------- IF

/// `ifFunctionClass`.
#[derive(Debug)]
pub struct IfFunctionClass {
    /// The embedded baseFunctionClass.
    pub base: BaseFunctionClass,
}

/// The function class of `if`.
pub static IF_CLASS: IfFunctionClass = IfFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::If,
        min_args: 3,
        max_args: 3,
    },
};

impl FunctionClass for IfFunctionClass {
    /// `IF(expr1, expr2, expr3)`: result type is inferred from `expr2` and `expr3`; `expr1` is
    /// wrapped in `istrue_with_null`, and `expr2`/`expr3` are cast to the result type.
    // go: ifFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        mut args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut ret_tp = infer_type4_control_funcs(ctx, self.base.func_name, &args[1..3])?;
        let eval_tps = ret_tp.eval_type();
        args[0] = wrap_with_is_true(ctx, true, Arc::clone(&args[0]), false)?;

        let arg0_tp = args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let mut bf = new_base_builtin_func_with_field_types(
            ctx,
            self.base.func_name,
            args,
            eval_tps,
            &[&arg0_tp, &ret_tp, &ret_tp],
        )?;
        ret_tp.add_flag(bf.tp.get_flag());
        bf.tp = Arc::new(ret_tp);

        let sig: &'static SigDesc = match eval_tps {
            ETInt => &builtinIfIntSig,
            ETReal => &builtinIfRealSig,
            ETDecimal => &builtinIfDecimalSig,
            ETString => &builtinIfStringSig,
            ETDatetime | ETTimestamp => &builtinIfTimeSig,
            ETDuration => &builtinIfDurationSig,
            ETJson => &builtinIfJSONSig,
            ETVectorFloat32 => &builtinIfVectorFloat32Sig,
            other => {
                return Err(Error::plain(format!(
                    "{} is not supported for IF()",
                    other.to_string()
                )));
            }
        };
        Ok(bf.with_sig(sig))
    }
}

/// Evaluates `args[0]` and returns branch index `1` when it is non-NULL and non-zero, else `2`.
// go-part: builtinIfIntSig.evalInt
// go-part: builtinIfRealSig.evalReal
// go-part: builtinIfDecimalSig.evalDecimal
// go-part: builtinIfStringSig.evalString
// go-part: builtinIfTimeSig.evalTime
// go-part: builtinIfDurationSig.evalDuration
// go-part: builtinIfJSONSig.evalJSON
// go-part: builtinIfVectorFloat32Sig.evalVectorFloat32
fn if_pick(ctx: &dyn EvalContext, args: &mut impl Args) -> Result<usize, Error> {
    let arg0 = args.int(ctx, 0)?;
    Ok(if arg0.is_some_and(|v| v != 0) { 1 } else { 2 })
}

/// `IF` with an integer result.
// go: builtinIfIntSig.evalInt L1
// go: builtinIfIntSig.vecEvalInt L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfIntSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfIntSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn if_int(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let i = if_pick(ctx, args)?;
    args.int(ctx, i)
}

/// `IF` with a real result.
// go: builtinIfRealSig.evalReal L1
// go: builtinIfRealSig.vecEvalReal L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfRealSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfRealSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Real, lazy)]
pub fn if_real(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<f64>, Error> {
    let i = if_pick(ctx, args)?;
    args.real(ctx, i)
}

/// `IF` with a decimal result.
// go: builtinIfDecimalSig.evalDecimal L1
// go: builtinIfDecimalSig.vecEvalDecimal L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfDecimalSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfDecimalSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Decimal, lazy)]
pub fn if_decimal(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<MyDecimal>, Error> {
    let i = if_pick(ctx, args)?;
    args.decimal(ctx, i)
}

/// `IF` with a string result.
// go: builtinIfStringSig.evalString L1
// go: builtinIfStringSig.vecEvalString L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfStringSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfStringSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy)]
pub fn if_string(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let i = if_pick(ctx, args)?;
    Ok(args.string(ctx, i)?.map(|v| out.extend_from_slice(&v)))
}

/// `IF` with a DATETIME / DATE / TIMESTAMP result.
// go: builtinIfTimeSig.evalTime L1
// go: builtinIfTimeSig.vecEvalTime L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfTimeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfTimeSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Time, lazy)]
pub fn if_time(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let i = if_pick(ctx, args)?;
    args.time(ctx, i)
}

/// `IF` with a TIME (Duration) result.
// go: builtinIfDurationSig.evalDuration L1
// go: builtinIfDurationSig.vecEvalDuration L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfDurationSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfDurationSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Duration, lazy)]
pub fn if_duration(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Duration>, Error> {
    let i = if_pick(ctx, args)?;
    args.duration(ctx, i)
}

/// `IF` with a JSON result.
// go: builtinIfJSONSig.evalJSON L1
// go: builtinIfJSONSig.vecEvalJSON L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfJSONSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfJSONSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Json, lazy)]
pub fn if_json(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    let i = if_pick(ctx, args)?;
    Ok(args.json(ctx, i)?.map(|v| v.into_owned()))
}

/// `IF` with a VECTOR(FLOAT32) result (no vector version in Go).
// go: builtinIfVectorFloat32Sig.evalVectorFloat32 L1
// go: builtinIfVectorFloat32Sig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(VectorFloat32, lazy, novec)]
pub fn if_vector_float32(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<VectorFloat32<'static>>, Error> {
    let i = if_pick(ctx, args)?;
    Ok(args.vector_float32(ctx, i)?.map(|v| v.clone()))
}

// go-tipb ScalarFuncSig_If*; the VECTOR signature has no code (Go comments its setPbCode
// out) and no vector version.
case_when_sig!(builtinIfIntSig, 4107, true, IF_INT, AfterFirstArg);
case_when_sig!(builtinIfRealSig, 4108, true, IF_REAL, AfterFirstArg);
case_when_sig!(builtinIfDecimalSig, 4109, true, IF_DECIMAL, AfterFirstArg);
case_when_sig!(builtinIfStringSig, 4110, true, IF_STRING, AfterFirstArg);
case_when_sig!(builtinIfTimeSig, 4111, true, IF_TIME, AfterFirstArg);
case_when_sig!(builtinIfDurationSig, 4112, true, IF_DURATION, AfterFirstArg);
case_when_sig!(builtinIfJSONSig, 4114, true, IF_JSON, AfterFirstArg);
case_when_sig!(builtinIfVectorFloat32Sig, 0, false, IF_VECTOR_FLOAT32, None);

// ---------------------------------------------------------------- IFNULL

/// `ifNullFunctionClass`.
#[derive(Debug)]
pub struct IfNullFunctionClass {
    /// The embedded baseFunctionClass.
    pub base: BaseFunctionClass,
}

/// The function class of `ifnull`.
pub static IF_NULL_CLASS: IfNullFunctionClass = IfNullFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Ifnull,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for IfNullFunctionClass {
    /// `IFNULL(expr1, expr2)`: result type is inferred from both arguments with `NotNullFlag`
    /// preserved if either argument is non-nullable; two `TypeNull` arguments yield `TypeNull`.
    // go: ifNullFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let ectx = ctx.get_eval_ctx();
        let lhs = args[0].get_type(&*ectx).into_owned();
        let rhs = args[1].get_type(&*ectx).into_owned();
        drop(ectx);
        let mut ret_tp = infer_type4_control_funcs(ctx, self.base.func_name, &args)?;

        ret_tp.add_flag((lhs.get_flag() & NotNullFlag) | (rhs.get_flag() & NotNullFlag));
        if lhs.get_type() == mysql::TypeNull && rhs.get_type() == mysql::TypeNull {
            ret_tp.set_type(mysql::TypeNull);
            ret_tp.set_flen(0);
            ret_tp.set_decimal(0);
            set_bin_chs_cln_flag(&mut ret_tp);
        }
        let eval_tps = ret_tp.eval_type();
        let mut bf = new_base_builtin_func_with_field_types(
            ctx,
            self.base.func_name,
            args,
            eval_tps,
            &[&ret_tp, &ret_tp],
        )?;
        bf.tp = Arc::new(ret_tp);

        let sig: &'static SigDesc = match eval_tps {
            ETInt => &builtinIfNullIntSig,
            ETReal => &builtinIfNullRealSig,
            ETDecimal => &builtinIfNullDecimalSig,
            ETString => &builtinIfNullStringSig,
            ETDatetime | ETTimestamp => &builtinIfNullTimeSig,
            ETDuration => &builtinIfNullDurationSig,
            ETJson => &builtinIfNullJSONSig,
            ETVectorFloat32 => &builtinIfNullVectorFloat32Sig,
            other => {
                return Err(Error::plain(format!(
                    "{} is not supported for IFNULL()",
                    other.to_string()
                )));
            }
        };
        Ok(bf.with_sig(sig))
    }
}

/// `IFNULL` with an integer result.
// go: builtinIfNullIntSig.evalInt L1
// go: builtinIfNullIntSig.vecEvalInt L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfNullIntSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfNullIntSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn if_null_int(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    if let Some(v) = args.int(ctx, 0)? {
        return Ok(Some(v));
    }
    args.int(ctx, 1)
}

/// `IFNULL` with a real result.
// go: builtinIfNullRealSig.evalReal L1
// go: builtinIfNullRealSig.vecEvalReal L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfNullRealSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfNullRealSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Real, lazy)]
pub fn if_null_real(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<f64>, Error> {
    if let Some(v) = args.real(ctx, 0)? {
        return Ok(Some(v));
    }
    args.real(ctx, 1)
}

/// `IFNULL` with a decimal result.
// go: builtinIfNullDecimalSig.evalDecimal L1
// go: builtinIfNullDecimalSig.vecEvalDecimal L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfNullDecimalSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfNullDecimalSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Decimal, lazy)]
pub fn if_null_decimal(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<MyDecimal>, Error> {
    if let Some(v) = args.decimal(ctx, 0)? {
        return Ok(Some(v));
    }
    args.decimal(ctx, 1)
}

/// `IFNULL` with a string result.
// go: builtinIfNullStringSig.evalString L1
// go: builtinIfNullStringSig.vecEvalString L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfNullStringSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfNullStringSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy)]
pub fn if_null_string(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if let Some(v) = args.string(ctx, 0)? {
        out.extend_from_slice(&v);
        return Ok(Some(()));
    }
    Ok(args.string(ctx, 1)?.map(|v| out.extend_from_slice(&v)))
}

/// `IFNULL` with a DATETIME / DATE / TIMESTAMP result.
// go: builtinIfNullTimeSig.evalTime L1
// go: builtinIfNullTimeSig.vecEvalTime L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfNullTimeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfNullTimeSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Time, lazy)]
pub fn if_null_time(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    if let Some(v) = args.time(ctx, 0)? {
        return Ok(Some(v));
    }
    args.time(ctx, 1)
}

/// `IFNULL` with a TIME (Duration) result.
// go: builtinIfNullDurationSig.evalDuration L1
// go: builtinIfNullDurationSig.vecEvalDuration L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfNullDurationSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfNullDurationSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Duration, lazy)]
pub fn if_null_duration(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<Duration>, Error> {
    if let Some(v) = args.duration(ctx, 0)? {
        return Ok(Some(v));
    }
    args.duration(ctx, 1)
}

/// `IFNULL` with a JSON result. Propagates `args[0]` errors immediately (Go v8.5.8's row
/// path omits `|| err != nil` and swallows `(zero, true, err)`; fixed per issue #984 / Art. 9.3,
/// matching Go's own `vecEvalJSON` and the other six `IFNULL` types).
// go: builtinIfNullJSONSig.evalJSON L2 (propagates arg0 errors when isNull=true instead of swallowing them; #984, Art. 9.3)
// go: builtinIfNullJSONSig.vecEvalJSON L2 (RpnNode::RowFallback with ArgsFallback::AfterFirstArg; the merge is this lazy body's vector driver)
// go: builtinIfNullJSONSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinIfNullJSONSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Json, lazy)]
pub fn if_null_json(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<BinaryJSON<'static>>, Error> {
    if let Some(v) = args.json(ctx, 0)? {
        return Ok(Some(v.into_owned()));
    }
    Ok(args.json(ctx, 1)?.map(|v| v.into_owned()))
}

/// `IFNULL` with a VECTOR(FLOAT32) result (no vector version in Go). Propagates `args[0]`
/// errors immediately (Go v8.5.8 omits `|| err != nil` and swallows `(zero, true, err)`; fixed
/// per issue #984 / Art. 9.3).
// go: builtinIfNullVectorFloat32Sig.evalVectorFloat32 L2 (propagates arg0 errors when isNull=true instead of swallowing them; #984, Art. 9.3)
// go: builtinIfNullVectorFloat32Sig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(VectorFloat32, lazy, novec)]
pub fn if_null_vector_float32(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<VectorFloat32<'static>>, Error> {
    if let Some(v) = args.vector_float32(ctx, 0)? {
        return Ok(Some(v.clone()));
    }
    Ok(args.vector_float32(ctx, 1)?.map(|v| v.clone()))
}

// go-tipb ScalarFuncSig_IfNull*; the VECTOR signature has no code (Go comments its setPbCode
// out) and no vector version.
case_when_sig!(builtinIfNullIntSig, 4101, true, IF_NULL_INT, AfterFirstArg);
case_when_sig!(
    builtinIfNullRealSig,
    4102,
    true,
    IF_NULL_REAL,
    AfterFirstArg
);
case_when_sig!(
    builtinIfNullDecimalSig,
    4103,
    true,
    IF_NULL_DECIMAL,
    AfterFirstArg
);
case_when_sig!(
    builtinIfNullStringSig,
    4104,
    true,
    IF_NULL_STRING,
    AfterFirstArg
);
case_when_sig!(
    builtinIfNullTimeSig,
    4105,
    true,
    IF_NULL_TIME,
    AfterFirstArg
);
case_when_sig!(
    builtinIfNullDurationSig,
    4106,
    true,
    IF_NULL_DURATION,
    AfterFirstArg
);
case_when_sig!(
    builtinIfNullJSONSig,
    4113,
    true,
    IF_NULL_JSON,
    AfterFirstArg
);
case_when_sig!(
    builtinIfNullVectorFloat32Sig,
    0,
    false,
    IF_NULL_VECTOR_FLOAT32,
    None
);
