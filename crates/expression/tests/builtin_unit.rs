//! Unit tests of block D08.2 part 1 that govec cannot reach: `builtinFuncCache` is generic
//! (no linkname into Go), its users (LIKE, ILIKE, REGEXP, JSON_SCHEMA_VALID) come with their
//! function families. Also a directed test of the CASE WHEN fallback (D08.9).

use std::cell::Cell;

use tidb_base::Error;
use tidb_expression::builtin::BuiltinFuncCache;
use tidb_sessionctx::exprstatic as es;

#[test]
fn builtin_func_cache_per_context() {
    let c1 = es::new_eval_context(vec![]);
    let c2 = es::new_eval_context(vec![]);
    assert_ne!(
        tidb_expression::EvalContext::ctx_id(&*c1),
        tidb_expression::EvalContext::ctx_id(&*c2)
    );
    let cache: BuiltinFuncCache<i64> = BuiltinFuncCache::new();
    let built = Cell::new(0);
    let mk = |v: i64| {
        built.set(built.get() + 1);
        Ok::<i64, Error>(v)
    };

    assert_eq!(
        cache.get_cache(tidb_expression::EvalContext::ctx_id(&*c1)),
        None
    );
    assert_eq!(cache.get_or_init_cache(&*c1, || mk(1)).unwrap(), 1);
    // Same context: cached, not built again.
    assert_eq!(cache.get_or_init_cache(&*c1, || mk(9)).unwrap(), 1);
    assert_eq!(built.get(), 1);
    assert_eq!(
        cache.get_cache(tidb_expression::EvalContext::ctx_id(&*c1)),
        Some(1)
    );
    // Another context replaces the item (Go keeps one item, for the last context).
    assert_eq!(cache.get_or_init_cache(&*c2, || mk(2)).unwrap(), 2);
    assert_eq!(
        cache.get_cache(tidb_expression::EvalContext::ctx_id(&*c1)),
        None
    );
    assert_eq!(built.get(), 2);
    // An error is returned and not cached.
    let e = cache.get_or_init_cache(&*c1, || Err::<i64, Error>(Error::plain("boom")));
    assert!(e.is_err());
    assert_eq!(
        cache.get_cache(tidb_expression::EvalContext::ctx_id(&*c2)),
        Some(2)
    );
    // A signature's clone starts with an empty cache (Go's Clone copies only baseBuiltinFunc).
    let cl = cache.clone();
    assert_eq!(
        cl.get_cache(tidb_expression::EvalContext::ctx_id(&*c2)),
        None
    );
}

/// CASE WHEN (the control functions, D08.9): Go's vector version evaluates every argument
/// column, so an ELSE that fails on rows where a WHEN is true makes it fall back to the row
/// version (`fallbackEvalXxx`), which evaluates the ELSE only on the rows that reach it. With
/// the default (strict) context `c / 0` is an error: no row reaches the ELSE when every `c` is
/// true, so both drivers return the THEN values; a row with `c = 0` makes both drivers return
/// the error; a CASE without ELSE is NULL there.
#[test]
fn case_when_vector_version_falls_back_when_an_unchosen_branch_fails() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::eval_expr;
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, Constant, EvalState, Expr, ExprRef};
    use tidb_types::datum::new_int_datum;
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let ift = new_field_type(TypeLonglong);
    let col = Expr::Column(Column {
        unique_id: 1,
        index: 0,
        ret_type: Arc::new(ift.clone()),
        orig_name: "c".into(),
        ..Column::default()
    })
    .into_ref();
    let int_const = |v: i64| -> ExprRef {
        Expr::Constant(Constant::new(new_int_datum(v), ift.clone())).into_ref()
    };
    let build = |name: &str, args: Vec<ExprRef>| {
        new_function_base(&*ctx, name, new_field_type(TypeUnspecified), args).unwrap()
    };
    let div = build("div", vec![Arc::clone(&col), int_const(0)]);
    let with_else = build("case", vec![Arc::clone(&col), int_const(7), div]);
    let without_else = build("case", vec![Arc::clone(&col), int_const(7)]);
    let st = EvalState::new();
    let eval = |x: &ExprRef, vectorized: bool, input: &[i64]| {
        let mut chk = new_chunk_with_capacity(std::slice::from_ref(&ift), input.len());
        for &v in input {
            chk.append_datum(0, &new_int_datum(v));
        }
        let et = x.get_type(&*ev).eval_type();
        let mut out = rt::empty_column();
        let mut rpn = RpnState::default();
        eval_expr(&*ev, &st, &mut rpn, vectorized, x, et, &chk, &mut out)
            .map(|()| {
                (0..input.len())
                    .map(|i| {
                        (!out.is_null(i)).then(|| {
                            if x.get_type(&*ev).get_type() == TypeLonglong {
                                out.get_int64(i).to_string()
                            } else {
                                String::from_utf8(out.get_decimal(i).to_string()).unwrap()
                            }
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .map_err(|e| e.to_string())
    };
    let seven = || Some("7".to_owned());
    // The result is DECIMAL with the scale of `c / 0` (4) when there is an ELSE.
    let seven_dec = || Some("7.0000".to_owned());
    for vectorized in [false, true] {
        let what = format!("vectorized {vectorized}");
        assert_eq!(
            eval(&with_else, vectorized, &[1, 5, 3]),
            Ok(vec![seven_dec(), seven_dec(), seven_dec()]),
            "{what}"
        );
        let err = eval(&with_else, vectorized, &[1, 0, 3]).unwrap_err();
        assert!(err.contains("Division by 0"), "{what}: {err}");
        assert_eq!(
            eval(&without_else, vectorized, &[1, 0, 3]),
            Ok(vec![seven(), None, seven()]),
            "{what}"
        );
    }
}

/// TryPushCastIntoControlFunctionForHybridType over CASE (D08.9 spec §7.4): a CAST to INT of a
/// CASE with an ENUM THEN wraps every THEN and the ELSE with WrapWithCastAsInt (the ENUM
/// column gets EnumSetAsIntFlag, a string ELSE a CAST) and rebuilds the CASE; a CASE without a
/// hybrid THEN is left as it is.
#[test]
fn cast_of_case_with_enum_branch_is_pushed_into_the_branches() {
    use std::sync::Arc;
    use tidb_base::mysql::{
        EnumSetAsIntFlag, TypeEnum, TypeLonglong, TypeUnspecified, TypeVarchar,
    };
    use tidb_expression::builtin_cast::build_cast_function;
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, Constant, Expr, ExprRef};
    use tidb_parser::types::ETInt;
    use tidb_types::datum::new_int_datum;
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let col = |id: i64, ft: tidb_types::etc::FieldType| -> ExprRef {
        Expr::Column(Column {
            unique_id: id,
            index: id as isize,
            ret_type: Arc::new(ft),
            orig_name: format!("c{id}"),
            ..Column::default()
        })
        .into_ref()
    };
    let mut eft = new_field_type(TypeEnum);
    eft.set_charset("utf8mb4");
    eft.set_collate("utf8mb4_bin");
    eft.set_flen(1);
    eft.set_elems(Some(vec![b"x".to_vec(), b"y".to_vec()]));
    let mut sft = new_field_type(TypeVarchar);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");
    sft.set_flen(10);
    let cond = col(0, new_field_type(TypeLonglong));
    let three = Expr::Constant(Constant::new(
        new_int_datum(3),
        new_field_type(TypeLonglong),
    ))
    .into_ref();
    let case = |then: ExprRef, with_else: bool| {
        let mut args = vec![Arc::clone(&cond), then];
        if with_else {
            args.push(Arc::clone(&three));
        }
        new_function_base(&*ctx, "case", new_field_type(TypeUnspecified), args).unwrap()
    };
    let sig = |e: &ExprRef| e.as_scalar_function().unwrap().function.sig.name;
    let int_tp = new_field_type(TypeLonglong);
    let pushed = |c: &ExprRef| {
        let cast = build_cast_function(&*ctx, Arc::clone(c), int_tp.clone()).unwrap();
        Arc::clone(&cast.as_scalar_function().unwrap().get_args()[0])
    };

    // CASE c WHEN .. THEN enum END: the only THEN is an ENUM read as INT, so the CASE is INT.
    let enum_case = case(col(1, eft.clone()), false);
    assert_eq!(sig(&enum_case), "builtinCaseWhenStringSig");
    let inner = pushed(&enum_case);
    assert_eq!(sig(&inner), "builtinCaseWhenIntSig");
    assert_eq!(inner.get_type(&*ev).eval_type(), ETInt);
    let then = &inner.as_scalar_function().unwrap().get_args()[1];
    assert!(then.as_column().is_some());
    assert_ne!(then.get_type(&*ev).get_flag() & EnumSetAsIntFlag, 0);
    // The CASE node was shared with `enum_case`: tidb-rs changes a copy.
    assert_eq!(sig(&enum_case), "builtinCaseWhenStringSig");

    // With an INT ELSE: AggFieldType of the ENUM read as INT and BIGINT is still VARCHAR, so
    // the rebuilt CASE is a string CASE again, whose own WrapWithCastAsString casts the ENUM
    // column (now flagged as INT) to a string.
    let with_else = case(col(1, eft), true);
    let inner = pushed(&with_else);
    assert!(!Arc::ptr_eq(&inner, &with_else));
    assert_eq!(sig(&inner), "builtinCaseWhenStringSig");
    let then = &inner.as_scalar_function().unwrap().get_args()[1];
    let then_arg = &then.as_scalar_function().unwrap().get_args()[0];
    assert_ne!(then_arg.get_type(&*ev).get_flag() & EnumSetAsIntFlag, 0);

    // No hybrid THEN: unchanged.
    let str_case = case(col(2, sft), true);
    let inner = pushed(&str_case);
    assert!(Arc::ptr_eq(&inner, &str_case));
}

#[test]
fn row_function_get_builtin_list_and_type_inference() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeNull, TypeUnspecified, TypeVarString};
    use tidb_expression::builtin_registry::{function_class, get_builtin_list};
    use tidb_expression::constant::Constant;
    use tidb_expression::expression::{Expr, ExprRef};
    use tidb_expression::scalar_function::{new_function, new_function_base};
    use tidb_types::datum::{Datum, new_int_datum};
    use tidb_types::field_type::new_field_type;

    assert!(function_class("row").is_some());
    assert!(
        !get_builtin_list().contains(&"row"),
        "GetBuiltinList still skips ast.RowFunc as Go does"
    );

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let one: ExprRef = Expr::Constant(Constant::new(
        new_int_datum(1),
        new_field_type(TypeLonglong),
    ))
    .into_ref();
    let null_arg: ExprRef =
        Expr::Constant(Constant::new(Datum::default(), new_field_type(TypeNull))).into_ref();

    // Fewer than 2 arguments -> ErrIncorrectParameterCount("row").
    let err0 =
        new_function_base(&*ctx, "row", new_field_type(TypeUnspecified), vec![]).unwrap_err();
    assert_eq!(err0.code(), 1582);
    let err1 = new_function_base(
        &*ctx,
        "row",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&one)],
    )
    .unwrap_err();
    assert_eq!(err1.code(), 1582);

    // Construction skips typeInferForNull: NULL keeps TypeNull rather than taking sibling's INT.
    let row_expr = new_function(
        &*ctx,
        "row",
        new_field_type(TypeLonglong),
        vec![Arc::clone(&null_arg), Arc::clone(&one)],
    )
    .unwrap();
    let sf = row_expr.as_scalar_function().expect("row stays unfolded");
    assert_eq!(sf.function.sig.name, "builtinRowSig");
    assert_eq!(sf.function.pb_code(), 0);
    assert!(sf.vectorized());
    assert_eq!(sf.ret_type().get_type(), TypeVarString);
    assert_eq!(sf.get_args()[0].get_type(&*ev).get_type(), TypeNull);
    assert_eq!(sf.get_args()[1].get_type(&*ev).get_type(), TypeLonglong);

    // Clone copies the signature and arguments cleanly.
    let cloned = Arc::new((*row_expr).clone());
    assert_eq!(
        cloned.as_scalar_function().unwrap().function.sig.name,
        "builtinRowSig"
    );
    assert_eq!(cloned.as_scalar_function().unwrap().get_args().len(), 2);
}

#[test]
fn row_function_eval_panic_parity_across_row_and_vec_modes() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeTiDBVectorFloat32, TypeUnspecified};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::column::Column as ExprColumn;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, ExprRef, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_types::datum::new_int_datum;
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let st = EvalState::new();

    // Child 0 is `1 / 0` (would error/warn if pre-evaluated); neither mode may evaluate it.
    let one: ExprRef = Expr::Constant(Constant::new(
        new_int_datum(1),
        new_field_type(TypeLonglong),
    ))
    .into_ref();
    let zero: ExprRef = Expr::Constant(Constant::new(
        new_int_datum(0),
        new_field_type(TypeLonglong),
    ))
    .into_ref();
    let div_zero = new_function_base(
        &*ctx,
        "div",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&one), zero],
    )
    .unwrap();
    let row_expr = new_function_base(
        &*ctx,
        "row",
        new_field_type(TypeUnspecified),
        vec![div_zero, Arc::clone(&one)],
    )
    .unwrap();

    let ift = new_field_type(TypeLonglong);
    let empty_chk = new_chunk_with_capacity(std::slice::from_ref(&ift), 0);
    let mut non_empty_chk = new_chunk_with_capacity(std::slice::from_ref(&ift), 1);
    non_empty_chk.append_int64(0, 7);

    let panic_msg = |res: std::thread::Result<_>| -> String {
        let payload = res.unwrap_err();
        if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_owned()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            "<non-string panic>".to_owned()
        }
    };

    // 0-row chunk: row mode returns empty column without panic; vec mode panics immediately.
    let mut rpn = RpnState::default();
    let mut col = rt::empty_column();
    eval_expr(
        &*ev, &st, &mut rpn, false, &row_expr, ETString, &empty_chk, &mut col,
    )
    .unwrap();
    assert_eq!(col.rows(), 0);

    let vec_empty = catch_unwind(AssertUnwindSafe(|| {
        let mut rpn = RpnState::default();
        let mut col = rt::empty_column();
        let _ = eval_expr(
            &*ev, &st, &mut rpn, true, &row_expr, ETString, &empty_chk, &mut col,
        );
    }));
    assert_eq!(
        panic_msg(vec_empty),
        "builtinRowSig.vecEvalString() should never be called."
    );

    // Non-empty chunk: both modes panic with Go's exact messages.
    let row_non_empty = catch_unwind(AssertUnwindSafe(|| {
        let mut rpn = RpnState::default();
        let mut col = rt::empty_column();
        let _ = eval_expr(
            &*ev,
            &st,
            &mut rpn,
            false,
            &row_expr,
            ETString,
            &non_empty_chk,
            &mut col,
        );
    }));
    assert_eq!(
        panic_msg(row_non_empty),
        "builtinRowSig.evalString() should never be called."
    );

    let vec_non_empty = catch_unwind(AssertUnwindSafe(|| {
        let mut rpn = RpnState::default();
        let mut col = rt::empty_column();
        let _ = eval_expr(
            &*ev,
            &st,
            &mut rpn,
            true,
            &row_expr,
            ETString,
            &non_empty_chk,
            &mut col,
        );
    }));
    assert_eq!(
        panic_msg(vec_non_empty),
        "builtinRowSig.vecEvalString() should never be called."
    );

    // Non-vectorized child (CASE over VECTOR) drops ROW to row mode: 0-row succeeds even with vec=true.
    let vcol = Expr::Column(ExprColumn {
        index: 0,
        unique_id: 1,
        ret_type: Arc::new(new_field_type(TypeTiDBVectorFloat32)),
        ..Default::default()
    })
    .into_ref();
    let case_vec = new_function_base(
        &*ctx,
        "case",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&one), vcol],
    )
    .unwrap();
    assert!(!case_vec.vectorized());
    let row_non_vec = new_function_base(
        &*ctx,
        "row",
        new_field_type(TypeUnspecified),
        vec![case_vec, one],
    )
    .unwrap();
    assert!(!row_non_vec.vectorized());
    let mut rpn = RpnState::default();
    let mut col = rt::empty_column();
    eval_expr(
        &*ev,
        &st,
        &mut rpn,
        true,
        &row_non_vec,
        ETString,
        &empty_chk,
        &mut col,
    )
    .unwrap();
    assert_eq!(col.rows(), 0);
}

#[test]
fn substring_family_multibyte_binary_negative_null_overflow_and_flags() {
    use std::sync::Arc;
    use tidb_base::mysql::{
        BinaryFlag, TypeEnum, TypeLonglong, TypeSet, TypeUnspecified, TypeVarString, TypeVarchar,
        has_binary_flag,
    };
    use tidb_chunk::Chunk;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::BuildContext;
    use tidb_expression::Column;
    use tidb_expression::builtin_registry::get_builtin_list;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{new_bytes_datum, new_int_datum, new_string_datum};
    use tidb_types::etc::is_binary_str;
    use tidb_types::field_type::new_field_type;
    use tidb_types::field_type_builder::new_field_type_builder;

    let ctx = es::new_expr_context(vec![]);
    let ev = BuildContext::get_eval_ctx(&*ctx);
    let st = EvalState::new();

    // All three aliases are present in GetBuiltinList.
    let builtins = get_builtin_list();
    for name in ["substring", "substr", "mid"] {
        assert!(builtins.contains(&name), "{name} missing from builtin list");
    }

    let utf8_ft = new_field_type_builder()
        .set_type(TypeVarchar)
        .set_flen(32)
        .set_charset("utf8mb4")
        .set_collate("utf8mb4_general_ci")
        .build_p();
    let bin_ft = new_field_type_builder()
        .set_type(TypeVarString)
        .set_flen(32)
        .set_flag(BinaryFlag)
        .set_charset("binary")
        .set_collate("binary")
        .build_p();
    let int_ft = new_field_type_builder()
        .set_type(TypeLonglong)
        .set_flen(20)
        .build_p();
    let enum_ft = new_field_type_builder()
        .set_type(TypeEnum)
        .set_flen(5)
        .set_charset("utf8mb4")
        .set_collate("utf8mb4_general_ci")
        .build_p();
    let set_ft = new_field_type_builder()
        .set_type(TypeSet)
        .set_flen(5)
        .set_charset("utf8mb4")
        .set_collate("utf8mb4_general_ci")
        .build_p();

    let eval_both = |expr: &tidb_expression::ExprRef, chk: &Chunk| -> Vec<Option<Vec<u8>>> {
        let mut rpn_row = RpnState::default();
        let mut col_row = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn_row,
            false,
            expr,
            ETString,
            chk,
            &mut col_row,
        )
        .expect("row eval");
        let mut rpn_vec = RpnState::default();
        let mut col_vec = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn_vec,
            true,
            expr,
            ETString,
            chk,
            &mut col_vec,
        )
        .expect("vec eval");
        assert_eq!(col_row.rows(), col_vec.rows());
        let mut out = Vec::with_capacity(col_row.rows());
        for i in 0..col_row.rows() {
            let r = if col_row.is_null(i) {
                None
            } else {
                Some(col_row.get_bytes(i).to_vec())
            };
            let v = if col_vec.is_null(i) {
                None
            } else {
                Some(col_vec.get_bytes(i).to_vec())
            };
            assert_eq!(r, v, "row vs vec mismatch at row {i}");
            out.push(r);
        }
        out
    };

    // 1. SetBinFlagOrBinStr & flen propagation across string, binary, INT, ENUM, SET.
    let col0_utf8 = Expr::Column(Column {
        index: 0,
        unique_id: 1,
        ret_type: Arc::new(utf8_ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let col0_bin = Expr::Column(Column {
        index: 0,
        unique_id: 2,
        ret_type: Arc::new(bin_ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let col1_int = Expr::Column(Column {
        index: 1,
        unique_id: 3,
        ret_type: Arc::new(int_ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let col2_int = Expr::Column(Column {
        index: 2,
        unique_id: 4,
        ret_type: Arc::new(int_ft.clone()),
        ..Default::default()
    })
    .into_ref();

    let fn_utf8_3 = new_function(
        &*ctx,
        "substring",
        new_field_type(TypeUnspecified),
        vec![
            Arc::clone(&col0_utf8),
            Arc::clone(&col1_int),
            Arc::clone(&col2_int),
        ],
    )
    .unwrap();
    let fn_utf8_2 = new_function(
        &*ctx,
        "substr",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col0_utf8), Arc::clone(&col1_int)],
    )
    .unwrap();
    let fn_bin_3 = new_function(
        &*ctx,
        "mid",
        new_field_type(TypeUnspecified),
        vec![
            Arc::clone(&col0_bin),
            Arc::clone(&col1_int),
            Arc::clone(&col2_int),
        ],
    )
    .unwrap();
    let fn_bin_2 = new_function(
        &*ctx,
        "substring",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col0_bin), Arc::clone(&col1_int)],
    )
    .unwrap();

    assert_eq!(fn_utf8_3.get_type(&*ev).get_flen(), 32);
    assert!(!is_binary_str(&fn_utf8_3.get_type(&*ev)));
    assert!(!has_binary_flag(fn_utf8_3.get_type(&*ev).get_flag()));
    assert!(is_binary_str(&fn_bin_3.get_type(&*ev)));
    assert_eq!(fn_bin_3.get_type(&*ev).get_flen(), 32);

    // Non-string (INT) is wrapped by CastIntAsString (utf8mb4 non-binary string, flag=0),
    // matching Go's in-place `args[0]` mutation in `newBaseBuiltinFuncWithTp`; direct
    // `set_bin_flag_or_bin_str` on an INT FieldType sets BinaryFlag while ENUM/SET do not.
    let fn_int = new_function(
        &*ctx,
        "substring",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col1_int), Arc::clone(&col2_int)],
    )
    .unwrap();
    assert!(!has_binary_flag(fn_int.get_type(&*ev).get_flag()));
    assert!(!is_binary_str(&fn_int.get_type(&*ev)));

    let mut direct_int_res = new_field_type(TypeVarString);
    tidb_expression::builtin_string::set_bin_flag_or_bin_str(&int_ft, &mut direct_int_res);
    assert!(has_binary_flag(direct_int_res.get_flag()));
    for ft in [enum_ft, set_ft] {
        let mut direct_res = new_field_type(TypeVarString);
        tidb_expression::builtin_string::set_bin_flag_or_bin_str(&ft, &mut direct_res);
        assert!(!has_binary_flag(direct_res.get_flag()));
    }

    // 2. UTF-8 multibyte, invalid UTF-8, negative pos, zero, overflow, NULLs (row + vec + clone).
    let mut chk = new_chunk_with_capacity(&[utf8_ft.clone(), int_ft.clone(), int_ft.clone()], 12);
    type SubstrCase<'a> = (
        Option<&'a [u8]>,
        Option<i64>,
        Option<i64>,
        Option<&'a [u8]>,
        Option<&'a [u8]>,
    );
    let utf8_rows: Vec<SubstrCase<'_>> = vec![
        // (str, pos, len, want_3arg, want_2arg)
        (
            Some(b"13-727-687-7367"),
            Some(1),
            Some(2),
            Some(b"13"),
            Some(b"13-727-687-7367"),
        ),
        (
            Some("中文测试字符串".as_bytes()),
            Some(2),
            Some(3),
            Some("文测试".as_bytes()),
            Some("文测试字符串".as_bytes()),
        ),
        (
            Some("a😀b🚀c".as_bytes()),
            Some(-3),
            Some(2),
            Some("b🚀".as_bytes()),
            Some("b🚀c".as_bytes()),
        ),
        (
            Some("caféß".as_bytes()),
            Some(0),
            Some(3),
            Some(b""),
            Some(b""),
        ),
        (
            Some("caféß".as_bytes()),
            Some(-10),
            Some(2),
            Some(b""),
            Some(b""),
        ),
        (
            Some("caféß".as_bytes()),
            Some(2),
            Some(-1),
            Some(b""),
            Some("aféß".as_bytes()),
        ),
        (
            Some("caféß".as_bytes()),
            Some(2),
            Some(0),
            Some(b""),
            Some("aféß".as_bytes()),
        ),
        // Wrapping pos + len overflow: pos=2 -> 0-based 1, 1 + i64::MAX wraps negative -> ""
        (
            Some("a😀b".as_bytes()),
            Some(2),
            Some(i64::MAX),
            Some(b""),
            Some("😀b".as_bytes()),
        ),
        (
            Some("a😀b".as_bytes()),
            Some(i64::MIN),
            Some(2),
            Some(b""),
            Some(b""),
        ),
        // Invalid UTF-8: Go []rune maps each invalid byte to U+FFFD (\xef\xbf\xbd)
        (
            Some(b"a\xff\xfez"),
            Some(2),
            Some(2),
            Some("\u{fffd}\u{fffd}".as_bytes()),
            Some("\u{fffd}\u{fffd}z".as_bytes()),
        ),
        // NULLs in each arg position
        (None, Some(1), Some(2), None, None),
        (Some(b"abc"), None, Some(2), None, None),
        (Some(b"abc"), Some(1), None, None, Some(b"abc")),
    ];
    for &(s, p, l, _, _) in &utf8_rows {
        match s {
            Some(b) => chk.append_bytes(0, b),
            None => chk.append_null(0),
        }
        match p {
            Some(v) => chk.append_int64(1, v),
            None => chk.append_null(1),
        }
        match l {
            Some(v) => chk.append_int64(2, v),
            None => chk.append_null(2),
        }
    }
    let got_3 = eval_both(&fn_utf8_3, &chk);
    let got_2 = eval_both(&fn_utf8_2, &chk);
    let clone_3: tidb_expression::ExprRef = Arc::new((*fn_utf8_3).clone());
    assert_eq!(got_3, eval_both(&clone_3, &chk));
    for (i, &(_, _, _, w3, w2)) in utf8_rows.iter().enumerate() {
        assert_eq!(got_3[i].as_deref(), w3, "utf8 3-arg row {i}");
        assert_eq!(got_2[i].as_deref(), w2, "utf8 2-arg row {i}");
    }

    // 3. Binary string: byte-indexed (splits UTF-8 bytes without U+FFFD replacement).
    let mut bchk = new_chunk_with_capacity(&[bin_ft.clone(), int_ft.clone(), int_ft.clone()], 6);
    let bin_rows: Vec<SubstrCase<'_>> = vec![
        (
            Some(b"\xff\xfe\x00abc"),
            Some(1),
            Some(3),
            Some(b"\xff\xfe\x00"),
            Some(b"\xff\xfe\x00abc"),
        ),
        (
            Some("中文".as_bytes()),
            Some(1),
            Some(2),
            Some(&"中".as_bytes()[..2]),
            Some("中文".as_bytes()),
        ),
        (
            Some(b"abcdef"),
            Some(-2),
            Some(10),
            Some(b"ef"),
            Some(b"ef"),
        ),
        (
            Some(b"abcdef"),
            Some(2),
            Some(i64::MAX),
            Some(b""),
            Some(b"bcdef"),
        ),
        (Some(b"abcdef"), Some(0), Some(2), Some(b""), Some(b"")),
        (None, Some(1), Some(2), None, None),
    ];
    for &(s, p, l, _, _) in &bin_rows {
        match s {
            Some(b) => bchk.append_bytes(0, b),
            None => bchk.append_null(0),
        }
        match p {
            Some(v) => bchk.append_int64(1, v),
            None => bchk.append_null(1),
        }
        match l {
            Some(v) => bchk.append_int64(2, v),
            None => bchk.append_null(2),
        }
    }
    let bgot_3 = eval_both(&fn_bin_3, &bchk);
    let bgot_2 = eval_both(&fn_bin_2, &bchk);
    let bclone_2: tidb_expression::ExprRef = Arc::new((*fn_bin_2).clone());
    assert_eq!(bgot_2, eval_both(&bclone_2, &bchk));
    for (i, &(_, _, _, w3, w2)) in bin_rows.iter().enumerate() {
        assert_eq!(bgot_3[i].as_deref(), w3, "bin 3-arg row {i}");
        assert_eq!(bgot_2[i].as_deref(), w2, "bin 2-arg row {i}");
    }

    // 4. Constant folding + wrong arg counts.
    let s_const = Expr::Constant(Constant::new(
        new_string_datum("hello中文".as_bytes().to_vec()),
        utf8_ft,
    ))
    .into_ref();
    let b_const = Expr::Constant(Constant::new(
        new_bytes_datum(b"\xde\xad\xbe\xef".to_vec()),
        bin_ft,
    ))
    .into_ref();
    let p_const = Expr::Constant(Constant::new(new_int_datum(5), int_ft.clone())).into_ref();
    let l_const = Expr::Constant(Constant::new(new_int_datum(2), int_ft)).into_ref();

    let folded = new_function(
        &*ctx,
        "substring",
        new_field_type(TypeUnspecified),
        vec![
            Arc::clone(&s_const),
            Arc::clone(&p_const),
            Arc::clone(&l_const),
        ],
    )
    .unwrap();
    assert_eq!(
        folded
            .eval_string(&*ev, &st, tidb_chunk::Row::default())
            .unwrap()
            .as_deref(),
        Some("o中".as_bytes())
    );
    let bfolded = new_function(
        &*ctx,
        "mid",
        new_field_type(TypeUnspecified),
        vec![b_const, Arc::clone(&p_const)],
    )
    .unwrap();
    assert_eq!(
        bfolded
            .eval_string(&*ev, &st, tidb_chunk::Row::default())
            .unwrap()
            .as_deref(),
        Some(&b""[..])
    );

    assert!(new_function(&*ctx, "substring", new_field_type(TypeUnspecified), vec![]).is_err());
    assert!(
        new_function(
            &*ctx,
            "substring",
            new_field_type(TypeUnspecified),
            vec![s_const]
        )
        .is_err()
    );
}

#[test]
fn concat_and_concat_ws_row_vec_and_metadata() {
    use std::sync::Arc;
    use tidb_base::mysql::{
        BinaryFlag, MaxBlobWidth, TypeBlob, TypeLonglong, TypeUnspecified, TypeVarString,
        TypeVarchar, has_binary_flag,
    };
    use tidb_chunk::Chunk;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::BuildContext;
    use tidb_expression::Column;
    use tidb_expression::builtin_registry::get_builtin_list;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function;
    use tidb_parser::types::{ETString, UnspecifiedLength};
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{Datum, new_bytes_datum, new_int_datum, new_string_datum};
    use tidb_types::etc::is_binary_str;
    use tidb_types::field_type::new_field_type;
    use tidb_types::field_type_builder::new_field_type_builder;

    let ctx = es::new_expr_context(vec![]);
    let ev = BuildContext::get_eval_ctx(&*ctx);
    let st = EvalState::new();

    let builtins = get_builtin_list();
    for name in ["concat", "concat_ws"] {
        assert!(builtins.contains(&name), "{name} missing from builtin list");
    }

    let utf8_ft = new_field_type_builder()
        .set_type(TypeVarchar)
        .set_flen(10)
        .set_charset("utf8mb4")
        .set_collate("utf8mb4_general_ci")
        .build_p();
    let bin_ft = new_field_type_builder()
        .set_type(TypeBlob)
        .set_flen(8)
        .set_flag(BinaryFlag)
        .set_charset("binary")
        .set_collate("binary")
        .build_p();
    let int_ft = new_field_type_builder()
        .set_type(TypeLonglong)
        .set_flen(20)
        .build_p();
    let unspec_ft = new_field_type_builder()
        .set_type(TypeVarString)
        .set_flen(UnspecifiedLength)
        .set_charset("utf8mb4")
        .set_collate("utf8mb4_general_ci")
        .build_p();

    let eval_both = |expr: &tidb_expression::ExprRef, chk: &Chunk| -> Vec<Option<Vec<u8>>> {
        let mut rpn_row = RpnState::default();
        let mut col_row = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn_row,
            false,
            expr,
            ETString,
            chk,
            &mut col_row,
        )
        .expect("row eval");
        let mut rpn_vec = RpnState::default();
        let mut col_vec = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn_vec,
            true,
            expr,
            ETString,
            chk,
            &mut col_vec,
        )
        .expect("vec eval");
        assert_eq!(col_row.rows(), col_vec.rows());
        let mut out = Vec::with_capacity(col_row.rows());
        for i in 0..col_row.rows() {
            let r = if col_row.is_null(i) {
                None
            } else {
                Some(col_row.get_bytes(i).to_vec())
            };
            let v = if col_vec.is_null(i) {
                None
            } else {
                Some(col_vec.get_bytes(i).to_vec())
            };
            assert_eq!(r, v, "row vs vec mismatch at row {i}");
            out.push(r);
        }
        out
    };

    // 1. Metadata: flen, binary flag, pb_code, Clone.
    let col_a = Expr::Column(Column {
        index: 0,
        unique_id: 1,
        ret_type: Arc::new(utf8_ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let col_b = Expr::Column(Column {
        index: 1,
        unique_id: 2,
        ret_type: Arc::new(utf8_ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let col_bin = Expr::Column(Column {
        index: 2,
        unique_id: 3,
        ret_type: Arc::new(bin_ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let col_unspec = Expr::Column(Column {
        index: 3,
        unique_id: 4,
        ret_type: Arc::new(unspec_ft.clone()),
        ..Default::default()
    })
    .into_ref();

    let c_utf8 = new_function(
        &*ctx,
        "concat",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col_a), Arc::clone(&col_b)],
    )
    .unwrap();
    let c_utf8_tp = c_utf8.get_type(&*ev);
    assert_eq!(c_utf8_tp.get_flen(), 20);
    assert!(!is_binary_str(&c_utf8_tp));
    assert!(!has_binary_flag(c_utf8_tp.get_flag()));
    assert_eq!(
        c_utf8.as_scalar_function().unwrap().function.pb_code(),
        7006
    );

    let c_bin = new_function(
        &*ctx,
        "concat",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col_a), Arc::clone(&col_bin)],
    )
    .unwrap();
    assert!(is_binary_str(&c_bin.get_type(&*ev)));
    assert!(has_binary_flag(c_bin.get_type(&*ev).get_flag()));

    // Go flen arithmetic for UnspecifiedLength (-1): sets MaxBlobWidth then adds -1.
    let c_unspec = new_function(
        &*ctx,
        "concat",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col_unspec), Arc::clone(&col_b)],
    )
    .unwrap();
    assert_eq!(c_unspec.get_type(&*ev).get_flen(), MaxBlobWidth);

    let c_unspec_only = new_function(
        &*ctx,
        "concat",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col_unspec)],
    )
    .unwrap();
    assert_eq!(c_unspec_only.get_type(&*ev).get_flen(), MaxBlobWidth - 1);

    // CONCAT_WS flen: sum(args[1..]) + (len(args)-2)*args[0].flen.
    let cws = new_function(
        &*ctx,
        "concat_ws",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col_a), Arc::clone(&col_b), Arc::clone(&col_b)],
    )
    .unwrap();
    assert_eq!(cws.get_type(&*ev).get_flen(), 30);
    assert_eq!(cws.as_scalar_function().unwrap().function.pb_code(), 7007);

    // Clone preserves SigExtra::MaxAllowedPacket and evaluates identically.
    let c_cloned: tidb_expression::ExprRef = Arc::new((*c_utf8).clone());
    let cws_cloned: tidb_expression::ExprRef = Arc::new((*cws).clone());

    // 2. Row vs vector parity (NULL propagation in CONCAT, NULL skip in CONCAT_WS, empty strings).
    let mut chk = new_chunk_with_capacity(&[utf8_ft.clone(), utf8_ft.clone()], 4);
    chk.append_bytes(0, b",");
    chk.append_bytes(1, b"a");
    chk.append_bytes(0, b"");
    chk.append_null(1);
    chk.append_null(0);
    chk.append_bytes(1, b"b");
    chk.append_bytes(0, "中文".as_bytes());
    chk.append_bytes(1, b"");

    let got_c = eval_both(&c_utf8, &chk);
    assert_eq!(got_c, eval_both(&c_cloned, &chk));
    assert_eq!(
        got_c,
        vec![
            Some(b",a".to_vec()),
            None,
            None,
            Some("中文".as_bytes().to_vec()),
        ]
    );

    let got_ws = eval_both(&cws, &chk);
    assert_eq!(got_ws, eval_both(&cws_cloned, &chk));
    assert_eq!(
        got_ws,
        vec![
            Some(b"a,a".to_vec()),
            Some(b"".to_vec()),
            None,
            Some("中文".as_bytes().to_vec()),
        ]
    );

    // Check exact CONCAT_WS semantics with NULL middle arg and empty string.
    let cws_vals = new_function(
        &*ctx,
        "concat_ws",
        new_field_type(TypeUnspecified),
        vec![
            Expr::Constant(Constant::new(
                new_string_datum(b"-".to_vec()),
                utf8_ft.clone(),
            ))
            .into_ref(),
            Expr::Constant(Constant::new(Datum::default(), utf8_ft.clone())).into_ref(),
            Expr::Constant(Constant::new(
                new_string_datum(b"".to_vec()),
                utf8_ft.clone(),
            ))
            .into_ref(),
            Expr::Constant(Constant::new(
                new_string_datum(b"x".to_vec()),
                utf8_ft.clone(),
            ))
            .into_ref(),
        ],
    )
    .unwrap();
    assert_eq!(
        cws_vals
            .eval_string(&*ev, &st, tidb_chunk::Row::default())
            .unwrap()
            .as_deref(),
        Some(b"-x".as_slice())
    );

    // Non-string + binary constant folding & wrong arg counts.
    let c_int = new_function(
        &*ctx,
        "concat",
        new_field_type(TypeUnspecified),
        vec![
            Expr::Constant(Constant::new(new_int_datum(42), int_ft)).into_ref(),
            Expr::Constant(Constant::new(new_bytes_datum(b"\xde\xad".to_vec()), bin_ft)).into_ref(),
        ],
    )
    .unwrap();
    assert_eq!(
        c_int
            .eval_string(&*ev, &st, tidb_chunk::Row::default())
            .unwrap()
            .as_deref(),
        Some(&b"42\xde\xad"[..])
    );

    assert!(new_function(&*ctx, "concat", new_field_type(TypeUnspecified), vec![]).is_err());
    assert!(new_function(&*ctx, "concat_ws", new_field_type(TypeUnspecified), vec![]).is_err());
    assert!(
        new_function(
            &*ctx,
            "concat_ws",
            new_field_type(TypeUnspecified),
            vec![col_a]
        )
        .is_err()
    );
}

/// Pins ruling R65 (#969, Constitution Art. 9.3): Go TiDB v8.5.8 `builtinConcatWSSig.vecEvalString`
/// checks row index `i > 1` instead of arg index `j > 1` when counting separator bytes toward
/// `max_allowed_packet`, letting rows 0 and 1 bypass the limit. tidb-rs enforces `max_allowed_packet`
/// identically on every row in both row and vector modes.
#[test]
fn concat_ws_max_allowed_packet_enforced_on_every_row_in_vec_mode() {
    use std::sync::Arc;
    use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};
    use tidb_base::mysql::{TypeUnspecified, TypeVarchar};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::BuildContext;
    use tidb_expression::Column;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::context::FlagTruncateAsWarning;
    use tidb_types::field_type::new_field_type;
    use tidb_types::field_type_builder::new_field_type_builder;

    let wh = Arc::new(new_static_warn_handler(0));
    let ev = es::new_eval_context(vec![
        es::with_max_allowed_packet(1024),
        es::with_type_flags(FlagTruncateAsWarning),
        es::with_warn_handler(Some(Arc::clone(&wh) as Arc<dyn WarnHandler + Send + Sync>)),
    ]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
    let ev = BuildContext::get_eval_ctx(&*ctx);
    let st = EvalState::new();

    let ft = new_field_type_builder()
        .set_type(TypeVarchar)
        .set_flen(500)
        .set_charset("utf8mb4")
        .set_collate("utf8mb4_general_ci")
        .build_p();

    let expr = new_function(
        &*ctx,
        "concat_ws",
        new_field_type(TypeUnspecified),
        vec![
            Expr::Column(Column {
                index: 0,
                unique_id: 1,
                ret_type: Arc::new(ft.clone()),
                ..Default::default()
            })
            .into_ref(),
            Expr::Column(Column {
                index: 1,
                unique_id: 2,
                ret_type: Arc::new(ft.clone()),
                ..Default::default()
            })
            .into_ref(),
            Expr::Column(Column {
                index: 2,
                unique_id: 3,
                ret_type: Arc::new(ft.clone()),
                ..Default::default()
            })
            .into_ref(),
        ],
    )
    .unwrap();

    // 3 identical rows: sep=400B, a=400B, b=400B -> 1200B > 1024B.
    let mut chk = new_chunk_with_capacity(&[ft.clone(), ft.clone(), ft.clone()], 3);
    let sep = vec![b'x'; 400];
    let a = vec![b'a'; 400];
    let b = vec![b'b'; 400];
    for _ in 0..3 {
        chk.append_bytes(0, &sep);
        chk.append_bytes(1, &a);
        chk.append_bytes(2, &b);
    }

    for vec_mode in [false, true] {
        wh.truncate_warnings(0);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &expr, ETString, &chk, &mut out,
        )
        .unwrap();
        assert_eq!(out.rows(), 3, "vec_mode={vec_mode}");
        for row in 0..3 {
            assert!(
                out.is_null(row),
                "vec_mode={vec_mode}: row {row} must be NULL on max_allowed_packet overflow (#969 / R65)"
            );
        }
        let warns = wh.truncate_warnings(0);
        assert_eq!(
            warns.len(),
            3,
            "vec_mode={vec_mode}: expected 3 warning 1301 entries"
        );
        for w in &warns {
            assert!(
                w.err.to_string().contains("1301") && w.err.to_string().contains("concat_ws"),
                "unexpected warning: {}",
                w.err
            );
        }
    }

    // Direction 2 of #969 / R65: 4 identical rows of sep=300B, a=800B, b=NULL (800B <= 1024B).
    // Go v8.5.8 vecEvalString over-counts sep on rows >= 2 for j == 1 (1100B > 1024B -> false NULL
    // + 2 spurious warnings 1301). tidb-rs returns 800B on all 4 rows with 0 warnings in both modes.
    let mut chk2 = new_chunk_with_capacity(&[ft.clone(), ft.clone(), ft.clone()], 4);
    let sep2 = vec![b's'; 300];
    let a2 = vec![b'a'; 800];
    for _ in 0..4 {
        chk2.append_bytes(0, &sep2);
        chk2.append_bytes(1, &a2);
        chk2.append_null(2);
    }

    for vec_mode in [false, true] {
        wh.truncate_warnings(0);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &expr, ETString, &chk2, &mut out,
        )
        .unwrap();
        assert_eq!(out.rows(), 4, "vec_mode={vec_mode}");
        for row in 0..4 {
            assert!(
                !out.is_null(row),
                "vec_mode={vec_mode}: row {row} must NOT falsely overflow (#969 / R65 direction 2)"
            );
            assert_eq!(
                out.get_bytes(row),
                a2.as_slice(),
                "vec_mode={vec_mode} row {row}"
            );
        }
        let warns = wh.truncate_warnings(0);
        assert!(
            warns.is_empty(),
            "vec_mode={vec_mode}: expected 0 warnings for direction 2, got {warns:?}"
        );
    }
}

#[test]
fn charset_collation_coercibility_metadata_and_no_arg_eval() {
    use std::sync::Arc;
    use tidb_base::mysql::{BinaryFlag, TypeLonglong, TypeNull, TypeUnspecified, TypeVarchar};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::BuildContext;
    use tidb_expression::Column;
    use tidb_expression::builtin_registry::get_builtin_list;
    use tidb_expression::collation::{
        CoercibilityIgnorable, CoercibilityImplicit, CoercibilityNumeric,
    };
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::{new_function, new_function_base};
    use tidb_parser::types::{ETInt, ETString};
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{Datum, new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;
    use tidb_types::field_type_builder::new_field_type_builder;

    let ctx = es::new_expr_context(vec![]);
    let ev = BuildContext::get_eval_ctx(&*ctx);
    let st = EvalState::new();

    let builtins = get_builtin_list();
    for name in ["charset", "collation", "coercibility"] {
        assert!(builtins.contains(&name), "{name} missing from builtin list");
    }

    let utf8_ft = new_field_type_builder()
        .set_type(TypeVarchar)
        .set_flen(16)
        .set_charset("utf8mb4")
        .set_collate("utf8mb4_unicode_ci")
        .build_p();
    let gbk_ft = new_field_type_builder()
        .set_type(TypeVarchar)
        .set_flen(16)
        .set_charset("gbk")
        .set_collate("gbk_chinese_ci")
        .build_p();
    let bin_ft = new_field_type_builder()
        .set_type(TypeVarchar)
        .set_flen(16)
        .set_flag(BinaryFlag)
        .set_charset("binary")
        .set_collate("binary")
        .build_p();
    let int_ft = new_field_type_builder()
        .set_type(TypeLonglong)
        .set_flen(20)
        .set_charset("binary")
        .set_collate("binary")
        .build_p();
    let null_ft = new_field_type_builder()
        .set_type(TypeNull)
        .set_charset("binary")
        .set_collate("binary")
        .build_p();

    // 1. Metadata: flen=64, pbCode=0, vectorized=false, Clone.
    let col_utf8 = Expr::Column(Column {
        index: 0,
        unique_id: 1,
        ret_type: Arc::new(utf8_ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let col_gbk = Expr::Column(Column {
        index: 1,
        unique_id: 2,
        ret_type: Arc::new(gbk_ft.clone()),
        ..Default::default()
    })
    .into_ref();

    let f_chs = new_function_base(
        &*ctx,
        "charset",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col_utf8)],
    )
    .unwrap();
    assert_eq!(f_chs.get_type(&*ev).get_flen(), 64);
    assert_eq!(f_chs.as_scalar_function().unwrap().function.pb_code(), 0);
    assert!(!f_chs.as_scalar_function().unwrap().function.vectorized());

    let f_coll = new_function_base(
        &*ctx,
        "collation",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col_gbk)],
    )
    .unwrap();
    assert_eq!(f_coll.get_type(&*ev).get_flen(), 64);
    assert_eq!(f_coll.as_scalar_function().unwrap().function.pb_code(), 0);
    assert!(!f_coll.as_scalar_function().unwrap().function.vectorized());

    let f_coer = new_function_base(
        &*ctx,
        "coercibility",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col_utf8)],
    )
    .unwrap();
    assert_eq!(f_coer.as_scalar_function().unwrap().function.pb_code(), 0);
    assert!(!f_coer.as_scalar_function().unwrap().function.vectorized());

    // 2. Chunk eval (both row & vec flags fall back cleanly because novec) + Clone parity.
    let mut chk = new_chunk_with_capacity(&[utf8_ft.clone(), gbk_ft.clone()], 2);
    chk.append_bytes(0, b"abc");
    chk.append_bytes(1, b"xyz");
    chk.append_null(0);
    chk.append_null(1);

    for (expr, want_str) in [
        (&f_chs, b"utf8mb4".as_slice()),
        (&Arc::new((*f_chs).clone()), b"utf8mb4".as_slice()),
        (&f_coll, b"gbk_chinese_ci".as_slice()),
        (&Arc::new((*f_coll).clone()), b"gbk_chinese_ci".as_slice()),
    ] {
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(
                &*ev, &st, &mut rpn, vec_mode, expr, ETString, &chk, &mut out,
            )
            .unwrap();
            assert_eq!(out.rows(), 2);
            for i in 0..2 {
                assert!(!out.is_null(i));
                assert_eq!(out.get_bytes(i), want_str);
            }
        }
    }
    for expr in [&f_coer, &Arc::new((*f_coer).clone())] {
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(&*ev, &st, &mut rpn, vec_mode, expr, ETInt, &chk, &mut out).unwrap();
            assert_eq!(out.rows(), 2);
            for i in 0..2 {
                assert!(!out.is_null(i));
                assert_eq!(out.get_int64(i), i64::from(CoercibilityImplicit.0));
            }
        }
    }

    // 3. NULL, numeric, binary, explicit COLLATE, and non-evaluated arg (1/0).
    let null_c = Expr::Constant(Constant::new(Datum::default(), null_ft)).into_ref();
    let int_c = Expr::Constant(Constant::new(new_int_datum(1), int_ft.clone())).into_ref();
    let bin_c = Expr::Constant(Constant::new(new_string_datum(b"x".to_vec()), bin_ft)).into_ref();

    assert_eq!(
        new_function(
            &*ctx,
            "charset",
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&null_c)]
        )
        .unwrap()
        .eval_string(&*ev, &st, tidb_chunk::Row::default())
        .unwrap()
        .as_deref(),
        Some(b"binary".as_slice())
    );
    assert_eq!(
        new_function(
            &*ctx,
            "collation",
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&null_c)]
        )
        .unwrap()
        .eval_string(&*ev, &st, tidb_chunk::Row::default())
        .unwrap()
        .as_deref(),
        Some(b"binary".as_slice())
    );
    assert_eq!(
        new_function(
            &*ctx,
            "coercibility",
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&null_c)]
        )
        .unwrap()
        .eval_int(&*ev, &st, tidb_chunk::Row::default())
        .unwrap(),
        Some(i64::from(CoercibilityIgnorable.0))
    );
    assert_eq!(
        new_function(
            &*ctx,
            "charset",
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&int_c)]
        )
        .unwrap()
        .eval_string(&*ev, &st, tidb_chunk::Row::default())
        .unwrap()
        .as_deref(),
        Some(b"binary".as_slice())
    );
    assert_eq!(
        new_function(
            &*ctx,
            "coercibility",
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&int_c)]
        )
        .unwrap()
        .eval_int(&*ev, &st, tidb_chunk::Row::default())
        .unwrap(),
        Some(i64::from(CoercibilityNumeric.0))
    );
    assert_eq!(
        new_function(
            &*ctx,
            "collation",
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&bin_c)]
        )
        .unwrap()
        .eval_string(&*ev, &st, tidb_chunk::Row::default())
        .unwrap()
        .as_deref(),
        Some(b"binary".as_slice())
    );

    // Wrong arg counts (0 and 2) return error.
    for name in ["charset", "collation", "coercibility"] {
        assert!(new_function(&*ctx, name, new_field_type(TypeUnspecified), vec![]).is_err());
        assert!(
            new_function(
                &*ctx,
                name,
                new_field_type(TypeUnspecified),
                vec![Arc::clone(&int_c), Arc::clone(&bin_c)]
            )
            .is_err()
        );
    }
}

#[test]
fn str2_length_bit_length_char_length_hex_unhex() {
    use std::sync::Arc;
    use tidb_base::mysql::{
        BinaryFlag, TypeDouble, TypeLonglong, TypeNewDecimal, TypeTiDBVectorFloat32,
        TypeUnspecified, TypeVarchar,
    };
    use tidb_chunk::Chunk;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::eval_expr;
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, EvalState, Expr, ExprRef};
    use tidb_parser::types::{ETInt, ETString, UnspecifiedLength};
    use tidb_types::datum::{new_bytes_datum, new_int_datum, new_string_datum};
    use tidb_types::field_type::{new_field_type, set_bin_chs_cln_flag};

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let st = EvalState::new();

    let mut utf8_ft = new_field_type(TypeVarchar);
    utf8_ft.set_charset("utf8mb4");
    utf8_ft.set_collate("utf8mb4_bin");
    utf8_ft.set_flen(16);

    let mut bin_ft = new_field_type(TypeVarchar);
    set_bin_chs_cln_flag(&mut bin_ft);
    bin_ft.set_flen(16);

    let mut unspec_ft = utf8_ft.clone();
    unspec_ft.set_flen(UnspecifiedLength);

    let mut int_ft = new_field_type(TypeLonglong);
    int_ft.set_flen(20);

    let col = |id: i64, idx: isize, ft: tidb_types::etc::FieldType| -> ExprRef {
        Expr::Column(Column {
            unique_id: id,
            index: idx,
            ret_type: Arc::new(ft),
            orig_name: format!("c{id}"),
            ..Column::default()
        })
        .into_ref()
    };

    let eval_i64 = |e: &ExprRef, chk: &Chunk| -> (Vec<Option<i64>>, Vec<Option<i64>>) {
        let mut res = Vec::new();
        for vec_on in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(&*ev, &st, &mut rpn, vec_on, e, ETInt, chk, &mut out).unwrap();
            let mut vals = Vec::with_capacity(chk.num_rows());
            for i in 0..chk.num_rows() {
                if out.is_null(i) {
                    vals.push(None);
                } else {
                    vals.push(Some(out.get_int64(i)));
                }
            }
            res.push(vals);
        }
        (res.remove(0), res.remove(0))
    };

    type BytesRows = Vec<Option<Vec<u8>>>;
    let eval_bytes = |e: &ExprRef, chk: &Chunk| -> (BytesRows, BytesRows) {
        let mut res = Vec::new();
        for vec_on in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(&*ev, &st, &mut rpn, vec_on, e, ETString, chk, &mut out).unwrap();
            let mut vals = Vec::with_capacity(chk.num_rows());
            for i in 0..chk.num_rows() {
                if out.is_null(i) {
                    vals.push(None);
                } else {
                    vals.push(Some(out.get_bytes(i).to_vec()));
                }
            }
            res.push(vals);
        }
        (res.remove(0), res.remove(0))
    };

    let mut chk = new_chunk_with_capacity(&[utf8_ft.clone(), bin_ft.clone(), int_ft.clone()], 5);
    let rows: [(&[u8], &[u8], Option<i64>); 5] = [
        (b"", b"", Some(0)),
        ("中文".as_bytes(), "中文".as_bytes(), Some(255)),
        (b"a\xff\xfeb", b"a\xff\xfeb", Some(-1)),
        (b"4d7953514c", b"abc", Some(i64::MIN)),
        (b"zz", b"1", None),
    ];
    for (u, b, n) in rows {
        chk.append_datum(0, &new_string_datum(u.to_vec()));
        chk.append_datum(1, &new_bytes_datum(b.to_vec()));
        match n {
            Some(v) => chk.append_datum(2, &new_int_datum(v)),
            None => chk.append_null(2),
        }
    }

    // LENGTH / OCTET_LENGTH
    for name in ["length", "octet_length"] {
        let f = new_function_base(
            &*ctx,
            name,
            new_field_type(TypeUnspecified),
            vec![col(1, 0, utf8_ft.clone())],
        )
        .unwrap();
        assert_eq!(f.get_type(&*ev).get_flen(), 10);
        let (r, v) = eval_i64(&f, &chk);
        assert_eq!(r, vec![Some(0), Some(6), Some(4), Some(10), Some(2)]);
        assert_eq!(r, v);
    }

    // BIT_LENGTH
    let bl = new_function_base(
        &*ctx,
        "bit_length",
        new_field_type(TypeUnspecified),
        vec![col(1, 0, utf8_ft.clone())],
    )
    .unwrap();
    assert_eq!(bl.get_type(&*ev).get_flen(), 10);
    let (r, v) = eval_i64(&bl, &chk);
    assert_eq!(r, vec![Some(0), Some(48), Some(32), Some(80), Some(16)]);
    assert_eq!(r, v);

    // CHAR_LENGTH / CHARACTER_LENGTH (UTF8 vs Binary)
    for name in ["char_length", "character_length"] {
        let f_utf8 = new_function_base(
            &*ctx,
            name,
            new_field_type(TypeUnspecified),
            vec![col(1, 0, utf8_ft.clone())],
        )
        .unwrap();
        assert_eq!(
            f_utf8.as_scalar_function().unwrap().function.sig.name,
            "builtinCharLengthUTF8Sig"
        );
        let (r, v) = eval_i64(&f_utf8, &chk);
        // "中文" -> 2 runes; b"a\xff\xfeb" -> 4 runes (each invalid byte is 1 U+FFFD rune)
        assert_eq!(r, vec![Some(0), Some(2), Some(4), Some(10), Some(2)]);
        assert_eq!(r, v);

        let f_bin = new_function_base(
            &*ctx,
            name,
            new_field_type(TypeUnspecified),
            vec![col(2, 1, bin_ft.clone())],
        )
        .unwrap();
        assert_eq!(
            f_bin.as_scalar_function().unwrap().function.sig.name,
            "builtinCharLengthBinarySig"
        );
        let (r, v) = eval_i64(&f_bin, &chk);
        assert_eq!(r, vec![Some(0), Some(6), Some(4), Some(3), Some(1)]);
        assert_eq!(r, v);
    }

    // HEX(str) and HEX(int)
    let h_str = new_function_base(
        &*ctx,
        "hex",
        new_field_type(TypeUnspecified),
        vec![col(2, 1, bin_ft.clone())],
    )
    .unwrap();
    assert_eq!(h_str.get_type(&*ev).get_flen(), 16 * 8);
    let (r, v) = eval_bytes(&h_str, &chk);
    assert_eq!(
        r,
        vec![
            Some(b"".to_vec()),
            Some(b"E4B8ADE69687".to_vec()),
            Some(b"61FFFE62".to_vec()),
            Some(b"616263".to_vec()),
            Some(b"31".to_vec()),
        ]
    );
    assert_eq!(r, v);

    let h_int = new_function_base(
        &*ctx,
        "hex",
        new_field_type(TypeUnspecified),
        vec![col(3, 2, int_ft.clone())],
    )
    .unwrap();
    assert_eq!(h_int.get_type(&*ev).get_flen(), 40);
    let (r, v) = eval_bytes(&h_int, &chk);
    assert_eq!(
        r,
        vec![
            Some(b"0".to_vec()),
            Some(b"FF".to_vec()),
            Some(b"FFFFFFFFFFFFFFFF".to_vec()),
            Some(b"8000000000000000".to_vec()),
            None,
        ]
    );
    assert_eq!(r, v);

    // HEX(UnspecifiedLength) -> UnspecifiedLength
    let h_unspec = new_function_base(
        &*ctx,
        "hex",
        new_field_type(TypeUnspecified),
        vec![col(4, 0, unspec_ft.clone())],
    )
    .unwrap();
    assert_eq!(h_unspec.get_type(&*ev).get_flen(), UnspecifiedLength);

    // UNHEX
    let uh = new_function_base(
        &*ctx,
        "unhex",
        new_field_type(TypeUnspecified),
        vec![col(1, 0, utf8_ft.clone())],
    )
    .unwrap();
    assert_eq!(uh.get_type(&*ev).get_flen(), (16 * 4 + 1) / 2);
    assert_eq!(uh.get_type(&*ev).get_charset(), "binary");
    assert_ne!(uh.get_type(&*ev).get_flag() & BinaryFlag, 0);
    let (r, v) = eval_bytes(&uh, &chk);
    assert_eq!(
        r,
        vec![
            Some(b"".to_vec()),
            None,
            None,
            Some(b"MySQL".to_vec()),
            None
        ]
    );
    assert_eq!(r, v);

    let uh_odd = new_function_base(
        &*ctx,
        "unhex",
        new_field_type(TypeUnspecified),
        vec![col(2, 1, bin_ft.clone())],
    )
    .unwrap();
    let (r, v) = eval_bytes(&uh_odd, &chk);
    assert_eq!(
        r,
        vec![
            Some(b"".to_vec()),
            None,
            None,
            Some(vec![0x0a, 0xbc]),
            Some(vec![0x01]),
        ]
    );
    assert_eq!(r, v);

    // Numeric / VectorFloat32 type dispatch checks for HEX & UNHEX
    let dec_ft = new_field_type(TypeNewDecimal);
    let dbl_ft = new_field_type(TypeDouble);
    assert_eq!(
        new_function_base(
            &*ctx,
            "hex",
            new_field_type(TypeUnspecified),
            vec![col(5, 0, dec_ft)]
        )
        .unwrap()
        .as_scalar_function()
        .unwrap()
        .function
        .sig
        .name,
        "builtinHexIntArgSig"
    );
    assert_eq!(
        new_function_base(
            &*ctx,
            "hex",
            new_field_type(TypeUnspecified),
            vec![col(6, 0, dbl_ft)]
        )
        .unwrap()
        .as_scalar_function()
        .unwrap()
        .function
        .sig
        .name,
        "builtinHexIntArgSig"
    );
    let vec_ft = new_field_type(TypeTiDBVectorFloat32);
    assert!(
        new_function_base(
            &*ctx,
            "hex",
            new_field_type(TypeUnspecified),
            vec![col(7, 0, vec_ft.clone())]
        )
        .is_err()
    );
    assert!(
        new_function_base(
            &*ctx,
            "unhex",
            new_field_type(TypeUnspecified),
            vec![col(8, 0, vec_ft)]
        )
        .is_err()
    );
}

#[test]
fn str3a_upper_lower_utf8_gbk_binary() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeUnspecified, TypeVarchar};
    use tidb_chunk::Chunk;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::eval_expr;
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, EvalState, Expr, ExprRef};
    use tidb_parser::types::ETString;
    use tidb_types::datum::{new_bytes_datum, new_string_datum};
    use tidb_types::field_type::{new_field_type, set_bin_chs_cln_flag};

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let st = EvalState::new();

    let mut utf8_ft = new_field_type(TypeVarchar);
    utf8_ft.set_charset("utf8mb4");
    utf8_ft.set_collate("utf8mb4_bin");
    utf8_ft.set_flen(32);

    let mut gbk_ft = new_field_type(TypeVarchar);
    gbk_ft.set_charset("gbk");
    gbk_ft.set_collate("gbk_chinese_ci");
    gbk_ft.set_flen(32);

    let mut bin_ft = new_field_type(TypeVarchar);
    set_bin_chs_cln_flag(&mut bin_ft);
    bin_ft.set_flen(32);

    let col = |id: i64, idx: isize, ft: tidb_types::etc::FieldType| -> ExprRef {
        Expr::Column(Column {
            unique_id: id,
            index: idx,
            ret_type: Arc::new(ft),
            orig_name: format!("c{id}"),
            ..Column::default()
        })
        .into_ref()
    };

    type BytesRows = Vec<Option<Vec<u8>>>;
    let eval_bytes = |e: &ExprRef, chk: &Chunk| -> (BytesRows, BytesRows) {
        let mut res = Vec::new();
        for vec_on in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(&*ev, &st, &mut rpn, vec_on, e, ETString, chk, &mut out).unwrap();
            let mut vals = Vec::with_capacity(chk.num_rows());
            for i in 0..chk.num_rows() {
                if out.is_null(i) {
                    vals.push(None);
                } else {
                    vals.push(Some(out.get_bytes(i).to_vec()));
                }
            }
            res.push(vals);
        }
        (res.remove(0), res.remove(0))
    };

    let mut chk = new_chunk_with_capacity(&[utf8_ft.clone(), gbk_ft.clone(), bin_ft.clone()], 4);
    for (u, g, b) in [
        (
            Some("AbC café Ω".as_bytes()),
            Some("AbC".as_bytes()),
            Some(b"AbC".as_slice()),
        ),
        (
            Some("ßİı".as_bytes()),
            Some("hello WORLD".as_bytes()),
            Some(b"xYz".as_slice()),
        ),
        (
            Some(b"a\xffB".as_slice()),
            Some("".as_bytes()),
            Some(b"\xffAb".as_slice()),
        ),
        (None, None, None),
    ] {
        match u {
            Some(v) => chk.append_datum(0, &new_string_datum(v.to_vec())),
            None => chk.append_null(0),
        }
        match g {
            Some(v) => chk.append_datum(1, &new_string_datum(v.to_vec())),
            None => chk.append_null(1),
        }
        match b {
            Some(v) => chk.append_datum(2, &new_bytes_datum(v.to_vec())),
            None => chk.append_null(2),
        }
    }

    // UPPER / UCASE on UTF8MB4
    for name in ["upper", "ucase"] {
        let f = new_function_base(
            &*ctx,
            name,
            new_field_type(TypeUnspecified),
            vec![col(1, 0, utf8_ft.clone())],
        )
        .unwrap();
        assert_eq!(
            f.as_scalar_function().unwrap().function.sig.name,
            "builtinUpperUTF8Sig"
        );
        assert_eq!(f.get_type(&*ev).get_flen(), 32);
        let (r, v) = eval_bytes(&f, &chk);
        assert_eq!(r, v);
        assert_eq!(r[0].as_deref(), Some("ABC CAFÉ Ω".as_bytes()));
        assert_eq!(r[2].as_deref(), Some("A\u{FFFD}B".as_bytes()));
        assert_eq!(r[3], None);
    }

    // LOWER / LCASE on UTF8MB4
    for name in ["lower", "lcase"] {
        let f = new_function_base(
            &*ctx,
            name,
            new_field_type(TypeUnspecified),
            vec![col(1, 0, utf8_ft.clone())],
        )
        .unwrap();
        assert_eq!(
            f.as_scalar_function().unwrap().function.sig.name,
            "builtinLowerUTF8Sig"
        );
        let (r, v) = eval_bytes(&f, &chk);
        assert_eq!(r, v);
        assert_eq!(r[0].as_deref(), Some("abc café ω".as_bytes()));
        assert_eq!(r[2].as_deref(), Some("a\u{FFFD}b".as_bytes()));
        assert_eq!(r[3], None);
    }

    // Binary strings pass through unchanged
    let ub = new_function_base(
        &*ctx,
        "upper",
        new_field_type(TypeUnspecified),
        vec![col(3, 2, bin_ft.clone())],
    )
    .unwrap();
    assert_eq!(
        ub.as_scalar_function().unwrap().function.sig.name,
        "builtinUpperSig"
    );
    let (r, v) = eval_bytes(&ub, &chk);
    assert_eq!(r, v);
    assert_eq!(r[0].as_deref(), Some(b"AbC".as_slice()));
    assert_eq!(r[2].as_deref(), Some(b"\xffAb".as_slice()));

    let lb = new_function_base(
        &*ctx,
        "lower",
        new_field_type(TypeUnspecified),
        vec![col(3, 2, bin_ft)],
    )
    .unwrap();
    assert_eq!(
        lb.as_scalar_function().unwrap().function.sig.name,
        "builtinLowerSig"
    );
    let (r, v) = eval_bytes(&lb, &chk);
    assert_eq!(r, v);
    assert_eq!(r[0].as_deref(), Some(b"AbC".as_slice()));
    assert_eq!(r[2].as_deref(), Some(b"\xffAb".as_slice()));

    // GBK case folding
    let ug = new_function_base(
        &*ctx,
        "upper",
        new_field_type(TypeUnspecified),
        vec![col(2, 1, gbk_ft.clone())],
    )
    .unwrap();
    let (r, v) = eval_bytes(&ug, &chk);
    assert_eq!(r, v);
    assert_eq!(r[0].as_deref(), Some(b"ABC".as_slice()));
    assert_eq!(r[1].as_deref(), Some(b"HELLO WORLD".as_slice()));

    let lg = new_function_base(
        &*ctx,
        "lower",
        new_field_type(TypeUnspecified),
        vec![col(2, 1, gbk_ft)],
    )
    .unwrap();
    let (r, v) = eval_bytes(&lg, &chk);
    assert_eq!(r, v);
    assert_eq!(r[0].as_deref(), Some(b"abc".as_slice()));
    assert_eq!(r[1].as_deref(), Some(b"hello world".as_slice()));
}

#[test]
fn str3b_locate_and_instr_collation_and_vec_parity() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarchar};
    use tidb_chunk::Chunk;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::eval_expr;
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, EvalState, Expr, ExprRef};
    use tidb_parser::types::ETInt;
    use tidb_types::datum::{new_bytes_datum, new_int_datum, new_string_datum};
    use tidb_types::field_type::{new_field_type, set_bin_chs_cln_flag};

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let st = EvalState::new();

    let mut uni_ft = new_field_type(TypeVarchar);
    uni_ft.set_charset("utf8mb4");
    uni_ft.set_collate("utf8mb4_unicode_ci");
    uni_ft.set_flen(32);

    let mut gen_ft = new_field_type(TypeVarchar);
    gen_ft.set_charset("utf8mb4");
    gen_ft.set_collate("utf8mb4_general_ci");
    gen_ft.set_flen(32);

    let mut bin_ft = new_field_type(TypeVarchar);
    set_bin_chs_cln_flag(&mut bin_ft);
    bin_ft.set_flen(32);

    let int_ft = new_field_type(TypeLonglong);

    let col = |id: i64, idx: isize, ft: tidb_types::etc::FieldType| -> ExprRef {
        Expr::Column(Column {
            unique_id: id,
            index: idx,
            ret_type: Arc::new(ft),
            orig_name: format!("c{id}"),
            ..Column::default()
        })
        .into_ref()
    };

    let eval_i64 = |e: &ExprRef, chk: &Chunk| -> (Vec<Option<i64>>, Vec<Option<i64>>) {
        let mut res = Vec::new();
        for vec_on in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(&*ev, &st, &mut rpn, vec_on, e, ETInt, chk, &mut out).unwrap();
            let mut vals = Vec::with_capacity(chk.num_rows());
            for i in 0..chk.num_rows() {
                if out.is_null(i) {
                    vals.push(None);
                } else {
                    vals.push(Some(out.get_int64(i)));
                }
            }
            res.push(vals);
        }
        (res.remove(0), res.remove(0))
    };

    // 1. R67 / #970 regression: LOCATE 2-arg and 3-arg under utf8mb4_unicode_ci must be
    //    collation-aware in BOTH row and vectorized modes (Go vec mode wrongly returns 0).
    let mut chk = new_chunk_with_capacity(&[uni_ft.clone(), uni_ft.clone(), int_ft.clone()], 5);
    for (sub, s, pos) in [
        (Some("e"), Some("café"), Some(1)),
        (Some("ss"), Some("aßb"), Some(1)),
        (Some("E"), Some("café"), Some(3)),
        (Some(""), Some("abc"), Some(4)),
        (Some("e"), None, Some(1)),
    ] {
        match sub {
            Some(v) => chk.append_datum(0, &new_string_datum(v.as_bytes().to_vec())),
            None => chk.append_null(0),
        }
        match s {
            Some(v) => chk.append_datum(1, &new_string_datum(v.as_bytes().to_vec())),
            None => chk.append_null(1),
        }
        match pos {
            Some(v) => chk.append_datum(2, &new_int_datum(v)),
            None => chk.append_null(2),
        }
    }

    let loc2 = new_function_base(
        &*ctx,
        "locate",
        new_field_type(TypeUnspecified),
        vec![col(1, 0, uni_ft.clone()), col(2, 1, uni_ft.clone())],
    )
    .unwrap();
    assert_eq!(
        loc2.as_scalar_function().unwrap().function.sig.name,
        "builtinLocate2ArgsUTF8Sig"
    );
    let (r, v) = eval_i64(&loc2, &chk);
    assert_eq!(r, vec![Some(4), Some(2), Some(4), Some(1), None]);
    assert_eq!(r, v);

    let loc3 = new_function_base(
        &*ctx,
        "locate",
        new_field_type(TypeUnspecified),
        vec![
            col(1, 0, uni_ft.clone()),
            col(2, 1, uni_ft),
            col(3, 2, int_ft.clone()),
        ],
    )
    .unwrap();
    assert_eq!(
        loc3.as_scalar_function().unwrap().function.sig.name,
        "builtinLocate3ArgsUTF8Sig"
    );
    let (r, v) = eval_i64(&loc3, &chk);
    assert_eq!(r, vec![Some(4), Some(2), Some(4), Some(4), None]);
    assert_eq!(r, v);

    // 2. Lucky spec note: locate('i', 'İxi', 2) = 3 (ToLower before 3-arg rune slice).
    let mut chk_dot = new_chunk_with_capacity(&[gen_ft.clone(), gen_ft.clone(), int_ft.clone()], 1);
    chk_dot.append_datum(0, &new_string_datum(b"i".to_vec()));
    chk_dot.append_datum(1, &new_string_datum("İxi".as_bytes().to_vec()));
    chk_dot.append_datum(2, &new_int_datum(2));
    let loc3_gen = new_function_base(
        &*ctx,
        "locate",
        new_field_type(TypeUnspecified),
        vec![
            col(1, 0, gen_ft.clone()),
            col(2, 1, gen_ft.clone()),
            col(3, 2, int_ft.clone()),
        ],
    )
    .unwrap();
    let (r, v) = eval_i64(&loc3_gen, &chk_dot);
    assert_eq!(r, vec![Some(3)]);
    assert_eq!(r, v);

    // 3. POSITION (2-arg alias) and INSTR (flen=11, ToLower+find on CI, byte-indexed on binary).
    let pos_fn = new_function_base(
        &*ctx,
        "position",
        new_field_type(TypeUnspecified),
        vec![col(1, 0, gen_ft.clone()), col(2, 1, gen_ft.clone())],
    )
    .unwrap();
    assert_eq!(
        pos_fn.as_scalar_function().unwrap().function.sig.name,
        "builtinLocate2ArgsUTF8Sig"
    );
    assert!(
        new_function_base(
            &*ctx,
            "position",
            new_field_type(TypeUnspecified),
            vec![
                col(1, 0, gen_ft.clone()),
                col(2, 1, gen_ft.clone()),
                col(3, 2, int_ft),
            ],
        )
        .is_err()
    );

    let instr_utf8 = new_function_base(
        &*ctx,
        "instr",
        new_field_type(TypeUnspecified),
        vec![col(2, 1, gen_ft.clone()), col(1, 0, gen_ft)],
    )
    .unwrap();
    assert_eq!(instr_utf8.get_type(&*ev).get_flen(), 11);
    let (r, v) = eval_i64(&instr_utf8, &chk_dot);
    assert_eq!(r, vec![Some(1)]);
    assert_eq!(r, v);

    // Binary collation LOCATE & INSTR (byte-indexed)
    let mut chk_bin = new_chunk_with_capacity(&[bin_ft.clone(), bin_ft.clone()], 2);
    chk_bin.append_datum(0, &new_bytes_datum("文".as_bytes().to_vec()));
    chk_bin.append_datum(1, &new_bytes_datum("中文".as_bytes().to_vec()));
    chk_bin.append_datum(0, &new_bytes_datum(b"B".to_vec()));
    chk_bin.append_datum(1, &new_bytes_datum(b"abc".to_vec()));

    let loc_bin = new_function_base(
        &*ctx,
        "locate",
        new_field_type(TypeUnspecified),
        vec![col(1, 0, bin_ft.clone()), col(2, 1, bin_ft.clone())],
    )
    .unwrap();
    assert_eq!(
        loc_bin.as_scalar_function().unwrap().function.sig.name,
        "builtinLocate2ArgsSig"
    );
    let (r, v) = eval_i64(&loc_bin, &chk_bin);
    // "中" is 3 UTF-8 bytes so "文" starts at byte index 4 (1-based); binary is case-sensitive
    assert_eq!(r, vec![Some(4), Some(0)]);
    assert_eq!(r, v);

    let instr_bin = new_function_base(
        &*ctx,
        "instr",
        new_field_type(TypeUnspecified),
        vec![col(2, 1, bin_ft.clone()), col(1, 0, bin_ft)],
    )
    .unwrap();
    assert_eq!(
        instr_bin.as_scalar_function().unwrap().function.sig.name,
        "builtinInstrSig"
    );
    let (r, v) = eval_i64(&instr_bin, &chk_bin);
    assert_eq!(r, vec![Some(4), Some(0)]);
    assert_eq!(r, v);
}

/// P1-3 guard test (specs/D08.9-misc-funcs/spec.md §9.2): every one of the 30 Go v8.5.8
/// signatures with a `fallbackEval*` method in `pkg/expression/*_vec*.go` is ported and
/// declares its matching `ArgsFallback` variant (never `ArgsFallback::None`).
#[test]
fn fallback_eval_signatures_all_declare_args_fallback() {
    use tidb_expression::builtin_compare::{
        builtinCoalesceDecimalSig, builtinCoalesceDurationSig, builtinCoalesceIntSig,
        builtinCoalesceJSONSig, builtinCoalesceRealSig, builtinCoalesceStringSig,
        builtinCoalesceTimeSig,
    };
    use tidb_expression::builtin_control::{
        builtinCaseWhenDecimalSig, builtinCaseWhenDurationSig, builtinCaseWhenIntSig,
        builtinCaseWhenJSONSig, builtinCaseWhenRealSig, builtinCaseWhenStringSig,
        builtinCaseWhenTimeSig, builtinIfDecimalSig, builtinIfDurationSig, builtinIfIntSig,
        builtinIfJSONSig, builtinIfNullDecimalSig, builtinIfNullDurationSig, builtinIfNullIntSig,
        builtinIfNullJSONSig, builtinIfNullRealSig, builtinIfNullStringSig, builtinIfNullTimeSig,
        builtinIfRealSig, builtinIfStringSig, builtinIfTimeSig,
    };
    use tidb_expression::builtin_op::{builtinLogicAndSig, builtinLogicOrSig};
    use tidb_expression::eval::{ArgsFallback, SigDesc};

    let expected: &[(&SigDesc, ArgsFallback)] = &[
        // builtin_op_vec.go (2)
        (&builtinLogicAndSig, ArgsFallback::SecondArg),
        (&builtinLogicOrSig, ArgsFallback::SecondArg),
        // builtin_compare_vec_generated.go (7)
        (&builtinCoalesceIntSig, ArgsFallback::EveryArg),
        (&builtinCoalesceRealSig, ArgsFallback::EveryArg),
        (&builtinCoalesceDecimalSig, ArgsFallback::EveryArg),
        (&builtinCoalesceStringSig, ArgsFallback::EveryArg),
        (&builtinCoalesceTimeSig, ArgsFallback::EveryArg),
        (&builtinCoalesceDurationSig, ArgsFallback::EveryArg),
        (&builtinCoalesceJSONSig, ArgsFallback::EveryArg),
        // builtin_control_vec_generated.go: CASE WHEN (7)
        (&builtinCaseWhenIntSig, ArgsFallback::EveryArg),
        (&builtinCaseWhenRealSig, ArgsFallback::EveryArg),
        (&builtinCaseWhenDecimalSig, ArgsFallback::EveryArg),
        (&builtinCaseWhenStringSig, ArgsFallback::EveryArg),
        (&builtinCaseWhenTimeSig, ArgsFallback::EveryArg),
        (&builtinCaseWhenDurationSig, ArgsFallback::EveryArg),
        (&builtinCaseWhenJSONSig, ArgsFallback::EveryArg),
        // builtin_control_vec_generated.go: IFNULL (7)
        (&builtinIfNullIntSig, ArgsFallback::AfterFirstArg),
        (&builtinIfNullRealSig, ArgsFallback::AfterFirstArg),
        (&builtinIfNullDecimalSig, ArgsFallback::AfterFirstArg),
        (&builtinIfNullStringSig, ArgsFallback::AfterFirstArg),
        (&builtinIfNullTimeSig, ArgsFallback::AfterFirstArg),
        (&builtinIfNullDurationSig, ArgsFallback::AfterFirstArg),
        (&builtinIfNullJSONSig, ArgsFallback::AfterFirstArg),
        // builtin_control_vec_generated.go: IF (7)
        (&builtinIfIntSig, ArgsFallback::AfterFirstArg),
        (&builtinIfRealSig, ArgsFallback::AfterFirstArg),
        (&builtinIfDecimalSig, ArgsFallback::AfterFirstArg),
        (&builtinIfStringSig, ArgsFallback::AfterFirstArg),
        (&builtinIfTimeSig, ArgsFallback::AfterFirstArg),
        (&builtinIfDurationSig, ArgsFallback::AfterFirstArg),
        (&builtinIfJSONSig, ArgsFallback::AfterFirstArg),
    ];
    assert_eq!(expected.len(), 30);
    for (sig, want) in expected {
        assert!(sig.vectorized, "{} must be vectorized", sig.name);
        assert_ne!(
            sig.args_fallback,
            ArgsFallback::None,
            "{} must not use ArgsFallback::None",
            sig.name
        );
        assert_eq!(
            sig.args_fallback, *want,
            "{} has wrong ArgsFallback",
            sig.name
        );
    }
}

/// `ArgsFallback::AfterFirstArg` semantics for `IF` and `IFNULL` (D08.9 spec §9.2):
/// - Unchosen branch error triggers row fallback and succeeds on rows that don't take it.
/// - `args[0]` error returns immediately without falling back.
/// - Warnings produced by `args[0]` are kept before `beforeWarns`, so when `args[1]`/`args[2]`
///   triggers fallback, `args[0]` is re-evaluated row-by-row and its warnings appear twice in
///   vectorized mode (matching Go `builtin_control_vec_generated.go`).
#[test]
fn if_and_ifnull_after_first_arg_fallback_and_warning_parity() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarchar};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::eval_expr;
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, Constant, EvalState, Expr, ExprRef};
    use tidb_types::datum::{new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    let ift = new_field_type(TypeLonglong);
    let mut sft = new_field_type(TypeVarchar);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");
    sft.set_flen(16);

    let col_i = Expr::Column(Column {
        unique_id: 1,
        index: 0,
        ret_type: Arc::new(ift.clone()),
        orig_name: "c".into(),
        ..Column::default()
    })
    .into_ref();
    let col_s = Expr::Column(Column {
        unique_id: 2,
        index: 1,
        ret_type: Arc::new(sft.clone()),
        orig_name: "s".into(),
        ..Column::default()
    })
    .into_ref();
    let int_const = |v: i64| -> ExprRef {
        Expr::Constant(Constant::new(new_int_datum(v), ift.clone())).into_ref()
    };

    let make_ctx = || {
        use tidb_base::contextutil::new_static_warn_handler;
        use tidb_sessionctx::errctx::{ErrGroupDividedByZero, LevelWarn};
        use tidb_types::context::Flags;
        let mut levels = [tidb_sessionctx::errctx::LevelError; 7];
        levels[ErrGroupDividedByZero.0 as usize] = LevelWarn;
        let flags = Flags(0).with_truncate_as_warning(true);
        es::new_expr_context(vec![es::with_eval_ctx(es::new_eval_context(vec![
            es::with_warn_handler(Some(Arc::new(new_static_warn_handler(0)))),
            es::with_type_flags(flags),
            es::with_err_level_map(levels),
        ]))])
    };
    let build_ctx = make_ctx();
    let build = |name: &str, args: Vec<ExprRef>| {
        new_function_base(&*build_ctx, name, new_field_type(TypeUnspecified), args).unwrap()
    };

    // 1. IF(c, 7, c + i64::MAX): when c = 1, branch 2 overflows in vec mode, falls back to row
    //    mode, and returns 7 without error. When c = 0, branch 2 is taken and returns 1690.
    let overflow = build("plus", vec![Arc::clone(&col_i), int_const(i64::MAX)]);
    let if_expr = build("if", vec![Arc::clone(&col_i), int_const(7), overflow]);

    // 2. IF(s, 7, c / 0): `s = "1a"` warns on cast-to-int in args[0], and `c / 0` warns in
    //    args[2] (triggering AfterFirstArg fallback after recording beforeWarns).
    //    In row mode: 1 warning (from `s` on row 0; `c / 0` is never evaluated).
    //    In vec mode: 2 warnings (1 from vec args[0], kept across truncate_warnings(before),
    //    plus 1 from row fallback re-evaluating args[0]).
    let div_zero = build("div", vec![Arc::clone(&col_i), int_const(0)]);
    let if_warn = build("if", vec![Arc::clone(&col_s), int_const(7), div_zero]);

    // 3. IFNULL(c, c + i64::MAX): when c is non-NULL (1), args[1] overflows in vec mode,
    //    falls back to row mode, and returns 1 without error.
    let overflow2 = build("plus", vec![Arc::clone(&col_i), int_const(i64::MAX)]);
    let ifnull_expr = build("ifnull", vec![Arc::clone(&col_i), overflow2]);

    let st = EvalState::new();
    let run_eval = |expr: &ExprRef, vectorized: bool, rows: &[(Option<i64>, &str)]| {
        let ctx = make_ctx();
        let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
        let mut chk = new_chunk_with_capacity(&[ift.clone(), sft.clone()], rows.len());
        for &(ci, cs) in rows {
            match ci {
                Some(v) => chk.append_datum(0, &new_int_datum(v)),
                None => chk.append_null(0),
            }
            chk.append_datum(1, &new_string_datum(cs.as_bytes().to_vec()));
        }
        let et = expr.get_type(&*ev).eval_type();
        let mut out = rt::empty_column();
        let mut rpn = RpnState::default();
        let res = eval_expr(&*ev, &st, &mut rpn, vectorized, expr, et, &chk, &mut out);
        let warns = ev.warning_count();
        (res, warns, out)
    };

    for vectorized in [false, true] {
        let (res, _, out) = run_eval(&if_expr, vectorized, &[(Some(1), "1"), (Some(2), "1")]);
        assert!(res.is_ok(), "vec={vectorized}: {res:?}");
        assert_eq!(out.get_int64(0), 7);
        assert_eq!(out.get_int64(1), 7);

        let (res, _, _) = run_eval(&if_expr, vectorized, &[(Some(0), "1"), (Some(1), "1")]);
        // Row 0 takes branch 2: `0 + i64::MAX` succeeds; row with `c = 1` takes branch 1!
        assert!(res.is_ok(), "vec={vectorized}: {res:?}");

        let (res, _, out) = run_eval(&ifnull_expr, vectorized, &[(Some(1), "1"), (Some(2), "1")]);
        assert!(res.is_ok(), "vec={vectorized}: {res:?}");
        assert_eq!(out.get_int64(0), 1);
        assert_eq!(out.get_int64(1), 2);
    }

    // Verify AfterFirstArg warning count difference: 1 warning in row mode, 2 in vec mode.
    let (res_row, warns_row, _) = run_eval(&if_warn, false, &[(Some(1), "1a")]);
    assert!(res_row.is_ok(), "row: {res_row:?}");
    let (res_vec, warns_vec, _) = run_eval(&if_warn, true, &[(Some(1), "1a")]);
    assert!(res_vec.is_ok(), "vec: {res_vec:?}");
    assert_eq!(warns_row, 1, "row mode should keep 1 warning from args[0]");
    assert_eq!(
        warns_vec, 2,
        "vec mode AfterFirstArg should keep args[0] warning across fallback (1 + 1)"
    );
}

/// Pinning test for #984 (Art. 9.3): `IFNULL` over JSON and VECTOR(FLOAT32)
/// propagates an error from `args[0]` in both row and vectorized drivers instead of copying
/// Go v8.5.8's missing `|| err != nil` check (which swallows the error when `isNull == true`
/// and returns `args[1]`).
#[test]
fn ifnull_json_and_vector_propagate_arg0_error_in_both_drivers() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeJSON, TypeLonglong, TypeTiDBVectorFloat32, TypeUnspecified};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::builtin_cast::build_cast_function;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::eval_expr;
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, Constant, EvalState, Expr};
    use tidb_types::datum::{new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let ift = new_field_type(TypeLonglong);
    let col = Expr::Column(Column {
        unique_id: 1,
        index: 0,
        ret_type: Arc::new(ift.clone()),
        orig_name: "a".into(),
        ..Column::default()
    })
    .into_ref();
    let one = Expr::Constant(Constant::new(new_int_datum(1), ift.clone())).into_ref();
    let overflow = new_function_base(
        &*ctx,
        "plus",
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col), one],
    )
    .unwrap();

    let cast_str = |s: &str, tp: u8| {
        let mut sft = new_field_type(tidb_base::mysql::TypeVarchar);
        sft.set_charset("utf8mb4");
        sft.set_collate("utf8mb4_bin");
        let c =
            Expr::Constant(Constant::new(new_string_datum(s.as_bytes().to_vec()), sft)).into_ref();
        build_cast_function(&*ctx, c, new_field_type(tp)).unwrap()
    };

    let if_json = new_function_base(
        &*ctx,
        "if",
        new_field_type(TypeUnspecified),
        vec![
            Arc::clone(&overflow),
            cast_str("1", TypeJSON),
            cast_str("2", TypeJSON),
        ],
    )
    .unwrap();
    let ifnull_json = new_function_base(
        &*ctx,
        "ifnull",
        new_field_type(TypeUnspecified),
        vec![if_json, cast_str("3", TypeJSON)],
    )
    .unwrap();

    let if_vec = new_function_base(
        &*ctx,
        "if",
        new_field_type(TypeUnspecified),
        vec![
            overflow,
            cast_str("[1]", TypeTiDBVectorFloat32),
            cast_str("[2]", TypeTiDBVectorFloat32),
        ],
    )
    .unwrap();
    let ifnull_vec = new_function_base(
        &*ctx,
        "ifnull",
        new_field_type(TypeUnspecified),
        vec![if_vec, cast_str("[3]", TypeTiDBVectorFloat32)],
    )
    .unwrap();

    let mut chk = new_chunk_with_capacity(std::slice::from_ref(&ift), 1);
    chk.append_datum(0, &new_int_datum(i64::MAX));
    let st = EvalState::new();

    for (label, expr) in [("JSON", &ifnull_json), ("VECTOR", &ifnull_vec)] {
        let et = expr.get_type(&*ev).eval_type();
        for vectorized in [false, true] {
            let mut out = rt::empty_column();
            let mut rpn = RpnState::default();
            let err = eval_expr(&*ev, &st, &mut rpn, vectorized, expr, et, &chk, &mut out)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("BIGINT value is out of range"),
                "{label} vec={vectorized}: expected BIGINT overflow error, got {err}"
            );
        }
    }
}

/// `TryPushCastIntoControlFunctionForHybridType` over `IF` (D08.9 spec §9.2): a CAST to INT
/// of `IF(cond, enum_col, enum_col)` wraps both branches with `WrapWithCastAsInt` and rebuilds
/// `IF` as `builtinIfIntSig` on a copy of the shared node.
#[test]
fn cast_of_if_with_enum_branch_is_pushed_into_the_branches() {
    use std::sync::Arc;
    use tidb_base::mysql::{
        EnumSetAsIntFlag, TypeEnum, TypeLonglong, TypeUnspecified, TypeVarchar,
    };
    use tidb_expression::builtin_cast::build_cast_function;
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, Constant, Expr, ExprRef};
    use tidb_types::datum::new_int_datum;
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let col = |id: i64, ft: tidb_types::etc::FieldType| -> ExprRef {
        Expr::Column(Column {
            unique_id: id,
            index: id as isize,
            ret_type: Arc::new(ft),
            orig_name: format!("c{id}"),
            ..Column::default()
        })
        .into_ref()
    };
    let mut eft = new_field_type(TypeEnum);
    eft.set_charset("utf8mb4");
    eft.set_collate("utf8mb4_bin");
    eft.set_flen(1);
    eft.set_elems(Some(vec![b"x".to_vec(), b"y".to_vec()]));
    let mut sft = new_field_type(TypeVarchar);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");
    sft.set_flen(10);
    let cond = col(0, new_field_type(TypeLonglong));
    let three = Expr::Constant(Constant::new(
        new_int_datum(3),
        new_field_type(TypeLonglong),
    ))
    .into_ref();
    let mk_if = |a1: ExprRef, a2: ExprRef| {
        new_function_base(
            &*ctx,
            "if",
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&cond), a1, a2],
        )
        .unwrap()
    };
    let sig = |e: &ExprRef| e.as_scalar_function().unwrap().function.sig.name;
    let int_tp = new_field_type(TypeLonglong);
    let pushed = |e: &ExprRef| {
        let cast = build_cast_function(&*ctx, Arc::clone(e), int_tp.clone()).unwrap();
        Arc::clone(&cast.as_scalar_function().unwrap().get_args()[0])
    };

    // IF(c, enum, enum) cast to INT: `wrap_with_cast_as_int` sets `EnumSetAsIntFlag` on both
    // ENUM columns; `AggFieldType` of two ENUMs is still VARCHAR, so the rebuilt IF stays
    // `builtinIfStringSig` whose own `WrapWithCastAsString` wraps each ENUM (now carrying
    // `EnumSetAsIntFlag`), so the outer CAST reads the ENUM integer index instead of its label.
    let enum_if = mk_if(col(1, eft.clone()), col(2, eft));
    assert_eq!(sig(&enum_if), "builtinIfStringSig");
    let orig_arg1 = &enum_if.as_scalar_function().unwrap().get_args()[1];
    assert_eq!(orig_arg1.get_type(&*ev).get_flag() & EnumSetAsIntFlag, 0);

    let inner = pushed(&enum_if);
    assert!(!Arc::ptr_eq(&inner, &enum_if));
    assert_eq!(sig(&inner), "builtinIfStringSig");
    for idx in [1, 2] {
        let arg = &inner.as_scalar_function().unwrap().get_args()[idx];
        let wrapped = &arg.as_scalar_function().unwrap().get_args()[0];
        assert_ne!(wrapped.get_type(&*ev).get_flag() & EnumSetAsIntFlag, 0);
    }
    // Original shared node is unchanged (copy-on-write).
    assert_eq!(
        enum_if.as_scalar_function().unwrap().get_args()[1]
            .get_type(&*ev)
            .get_flag()
            & EnumSetAsIntFlag,
        0
    );

    // Non-hybrid IF is unchanged.
    let str_if = mk_if(col(3, sft), three);
    let inner = pushed(&str_if);
    assert!(Arc::ptr_eq(&inner, &str_if));
}

/// Pins ruling R69 (#985, Constitution Art. 9.3): Go TiDB v8.5.8 `builtinReverseUTF8Sig.vecEvalString`
/// overwrites `result` in place with `SetRaw`, truncating invalid UTF-8 strings expanded to `U+FFFD`
/// back to their original byte length (dropping trailing characters or slicing `U+FFFD` mid-rune).
/// tidb-rs returns the full row-consistent reversed string in both row and vector modes.
#[test]
fn reverse_utf8_does_not_truncate_invalid_utf8_in_vec_mode() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function;
    use tidb_expression::{BuildContext, Column};
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;

    let bctx = es::new_expr_context(vec![]);
    let ev = BuildContext::get_eval_ctx(&*bctx);
    let st = EvalState::new();

    let mut ft = new_field_type(TypeVarString);
    ft.set_flen(64);
    ft.set_charset("utf8mb4");
    ft.set_collate("utf8mb4_bin");

    let col = Expr::Column(Column {
        index: 0,
        unique_id: 1,
        ret_type: Arc::new(ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let rev = new_function(
        &*bctx,
        ast::Reverse,
        new_field_type(TypeUnspecified),
        vec![col],
    )
    .unwrap();

    let mut chk = new_chunk_with_capacity(&[ft], 3);
    chk.append_bytes(0, b"abc\xc3(xyz");
    chk.append_bytes(0, b"a\xffb");
    chk.append_bytes(0, b"\xff\xfe\x80abc");

    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &rev, ETString, &chk, &mut out,
        )
        .unwrap();
        assert_eq!(
            out.get_bytes(0),
            "zyx(\u{FFFD}cba".as_bytes(),
            "vec_mode={vec_mode}: must not drop 'ba' (#985)"
        );
        assert_eq!(
            out.get_bytes(1),
            "b\u{FFFD}a".as_bytes(),
            "vec_mode={vec_mode}: must not slice U+FFFD mid-rune or drop 'a' (#985)"
        );
        assert_eq!(
            out.get_bytes(2),
            "cba\u{FFFD}\u{FFFD}\u{FFFD}".as_bytes(),
            "vec_mode={vec_mode}: must keep all three U+FFFD runes (#985)"
        );
    }
}

/// Pins ruling R70 (#971, Constitution Art. 9.3): Go TiDB v8.5.8 `builtinFindInSetSig.vecEvalInt`
/// is missing `break` on match and returns the last matching index instead of the first.
/// tidb-rs returns the first match in both row and vector modes.
#[test]
fn find_in_set_returns_first_match_in_both_row_and_vec_modes() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function;
    use tidb_expression::{BuildContext, Column};
    use tidb_parser::types::ETInt;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;

    let bctx = es::new_expr_context(vec![]);
    let ev = BuildContext::get_eval_ctx(&*bctx);
    let st = EvalState::new();

    let mut ft = new_field_type(TypeVarString);
    ft.set_flen(64);
    ft.set_charset("utf8mb4");
    ft.set_collate("utf8mb4_general_ci");

    let c0 = Expr::Column(Column {
        index: 0,
        unique_id: 1,
        ret_type: Arc::new(ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let c1 = Expr::Column(Column {
        index: 1,
        unique_id: 2,
        ret_type: Arc::new(ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let fis = new_function(
        &*bctx,
        ast::FindInSet,
        new_field_type(TypeUnspecified),
        vec![c0, c1],
    )
    .unwrap();

    let mut chk = new_chunk_with_capacity(&[ft.clone(), ft], 4);
    chk.append_string(0, b"a");
    chk.append_string(1, b"a,b,a");
    chk.append_string(0, b"B");
    chk.append_string(1, b"b,a,b");
    chk.append_string(0, b"x");
    chk.append_string(1, b"");
    chk.append_string(0, b"a");
    chk.append_null(1);

    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(&*ev, &st, &mut rpn, vec_mode, &fis, ETInt, &chk, &mut out).unwrap();
        assert_eq!(out.get_int64(0), 1, "vec_mode={vec_mode}");
        assert_eq!(out.get_int64(1), 1, "vec_mode={vec_mode}");
        assert_eq!(out.get_int64(2), 0, "vec_mode={vec_mode}");
        assert!(out.is_null(3), "vec_mode={vec_mode}");
    }
}

#[test]
fn str4b_field_elt_format_weight_string_edge_cases() {
    use std::sync::Arc;
    use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};
    use tidb_base::mysql::{self, TypeEnum, TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_chunk::Row;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::builtin_cast::build_cast_function;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::{new_function, new_function_base};
    use tidb_expression::{BuildContext, Column, Constant};
    use tidb_parser::types::{ETInt, ETString};
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::context::FlagTruncateAsWarning;
    use tidb_types::datum as dm;
    use tidb_types::field_type::new_field_type;

    let wh = Arc::new(new_static_warn_handler(0));
    let ev = es::new_eval_context(vec![
        es::with_type_flags(FlagTruncateAsWarning),
        es::with_warn_handler(Some(Arc::clone(&wh) as Arc<dyn WarnHandler + Send + Sync>)),
        es::with_max_allowed_packet(64),
    ]);
    let bctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
    let ev = BuildContext::get_eval_ctx(&*bctx);
    let st = EvalState::new();

    let mut ft_str = new_field_type(TypeVarString);
    ft_str.set_flen(32);
    ft_str.set_charset("utf8mb4");
    ft_str.set_collate("utf8mb4_general_ci");
    let ft_int = new_field_type(TypeLonglong);

    // 1. FIELD(NULL, ...) returns 0 (non-NULL) in both row and vector modes.
    let col_int = Expr::Column(Column {
        index: 0,
        unique_id: 1,
        ret_type: Arc::new(ft_int.clone()),
        ..Default::default()
    })
    .into_ref();
    let field_int = new_function(
        &*bctx,
        ast::Field,
        new_field_type(TypeUnspecified),
        vec![
            Arc::clone(&col_int),
            Expr::Constant(Constant::new(dm::new_int_datum(10), ft_int.clone())).into_ref(),
            Expr::Constant(Constant::new(dm::new_int_datum(20), ft_int.clone())).into_ref(),
        ],
    )
    .unwrap();
    let mut ichk = new_chunk_with_capacity(std::slice::from_ref(&ft_int), 3);
    ichk.append_null(0);
    ichk.append_int64(0, 20);
    ichk.append_int64(0, 99);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &field_int, ETInt, &ichk, &mut out,
        )
        .unwrap();
        assert!(!out.is_null(0));
        assert_eq!(out.get_int64(0), 0);
        assert_eq!(out.get_int64(1), 2);
        assert_eq!(out.get_int64(2), 0);
    }

    // 2. ELT hybrid cast pushdown (ENUM branch receives EnumSetAsIntFlag when cast to INT).
    let mut ft_enum = new_field_type(TypeEnum);
    ft_enum.set_charset("utf8mb4");
    ft_enum.set_collate("utf8mb4_bin");
    ft_enum.set_elems(Some(vec!["one".into(), "two".into()]));
    let col_enum = Expr::Column(Column {
        index: 1,
        unique_id: 2,
        ret_type: Arc::new(ft_enum),
        ..Default::default()
    })
    .into_ref();
    let elt = new_function_base(
        &*bctx,
        ast::Elt,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col_int), Arc::clone(&col_enum)],
    )
    .unwrap();
    let cast_elt = build_cast_function(&*bctx, elt, ft_int.clone()).unwrap();
    let Expr::ScalarFunction(outer_cast) = cast_elt.as_ref() else {
        panic!("expected outer cast");
    };
    let Expr::ScalarFunction(pushed_elt) = outer_cast.get_args()[0].as_ref() else {
        panic!("expected inner elt");
    };
    let branch_cast = pushed_elt.get_args()[1].as_ref();
    // WrapWithCastAsString(WrapWithCastAsInt(col_enum)): find the inner Column and check EnumSetAsIntFlag.
    fn has_enum_as_int(e: &Expr) -> bool {
        match e {
            Expr::Column(c) => mysql::has_enum_set_as_int_flag(c.ret_type.get_flag()),
            Expr::ScalarFunction(sf) => sf.get_args().iter().any(|a| has_enum_as_int(a)),
            _ => false,
        }
    }
    assert!(
        has_enum_as_int(branch_cast),
        "CAST(ELT(idx, enum_col) AS SIGNED) must push EnumSetAsIntFlag into ENUM branch"
    );

    // 3. FORMAT with case-insensitive en_US (no warning) vs unknown / NULL locale (warning 1649).
    let col_loc = Expr::Column(Column {
        index: 0,
        unique_id: 1,
        ret_type: Arc::new(ft_str.clone()),
        ..Default::default()
    })
    .into_ref();
    let fmt_loc = new_function_base(
        &*bctx,
        ast::Format,
        new_field_type(TypeUnspecified),
        vec![
            Expr::Constant(Constant::new(dm::new_int_datum(12345), ft_int.clone())).into_ref(),
            Expr::Constant(Constant::new(dm::new_int_datum(2), ft_int.clone())).into_ref(),
            Arc::clone(&col_loc),
        ],
    )
    .unwrap();
    let mut lchk = new_chunk_with_capacity(&[ft_str.clone()], 3);
    lchk.append_string(0, b"EN_US");
    lchk.append_string(0, b"zh_CN");
    lchk.append_null(0);
    for vec_mode in [false, true] {
        wh.truncate_warnings(0);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &fmt_loc, ETString, &lchk, &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), b"12,345.00");
        assert_eq!(out.get_bytes(1), b"12,345.00");
        assert_eq!(out.get_bytes(2), b"12,345.00");
        let warns = wh.truncate_warnings(0);
        assert_eq!(
            warns.len(),
            2,
            "vec_mode={vec_mode}: expected 2 warnings (zh_CN + NULL)"
        );
        assert!(warns[0].err.to_string().contains("1649"));
        assert!(warns[1].err.to_string().contains("1649"));
    }

    // 4. WEIGHT_STRING: numeric -> NULL, numeric AS BINARY(4) -> "123\0", string AS CHAR(4) / BINARY(2).
    let c_num = Expr::Constant(Constant::new(dm::new_int_datum(123), ft_int.clone())).into_ref();
    let ws_null = new_function_base(
        &*bctx,
        ast::WeightString,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&c_num)],
    )
    .unwrap();
    assert!(
        ws_null
            .eval_string(&*ev, &st, Row::default())
            .unwrap()
            .is_none()
    );
    let c_bin_kw = Expr::Constant(Constant::new(
        dm::new_string_datum("BINARY".to_owned()),
        ft_str.clone(),
    ))
    .into_ref();
    let c_4 = Expr::Constant(Constant::new(dm::new_int_datum(4), ft_int.clone())).into_ref();
    let ws_num_bin = new_function_base(
        &*bctx,
        ast::WeightString,
        new_field_type(TypeUnspecified),
        vec![c_num, c_bin_kw, c_4],
    )
    .unwrap();
    assert_eq!(
        ws_num_bin
            .eval_string(&*ev, &st, Row::default())
            .unwrap()
            .as_deref(),
        Some(b"123\x00".as_slice())
    );
}

/// Regression / ruling pin for dulao5/tidb-rs#999 (D08.7 TIME8):
/// `builtinTiDBBoundedStalenessSig.Clone` in Go TiDB v8.5.8 returns `&builtinTidbParseTsoSig{}`
/// (causing `SELECT TIDB_BOUNDED_STALENESS(a, b) FROM t` to return bogus year-2245 timestamps).
/// `tidb-rs` preserves `builtinTiDBBoundedStalenessSig` and its optional eval props on clone.
#[test]
fn tidb_bounded_staleness_clone_preserves_signature() {
    use std::sync::Arc;
    use tidb_base::Error;
    use tidb_base::mysql::{TypeDatetime, TypeUnspecified};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_kv::kv::{
        Client, KvFuture, Oracle, Snapshot, Storage, Transaction, TsFuture, TxnOption,
    };
    use tidb_kv::version::{Version, new_version};
    use tidb_parser::types::ETDatetime;
    use tidb_sessionctx::exprctx::{OptPropKVStore, OptPropSessionVars};
    use tidb_sessionctx::expropt::{
        KVStorePropProvider, StaticExprSessionVars, new_session_vars_provider,
    };
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;
    use tidb_types::time::{from_date, new_time};

    struct FixedSafeTsStore(u64);
    impl Oracle for FixedSafeTsStore {
        fn get_timestamp_async(&self, _: &str) -> TsFuture {
            Box::pin(async { Ok(1) })
        }
        fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
            Box::pin(async { Ok(1) })
        }
    }
    impl Storage for FixedSafeTsStore {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unreachable!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unreachable!()
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mock".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            Box::pin(async { Ok(new_version(1)) })
        }
        fn name(&self) -> String {
            "mock".to_owned()
        }
        fn describe(&self) -> String {
            "mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            self.0
        }
    }

    // 2023-11-14 22:13:20.000 UTC -> 1_700_000_000_000 ms << 18
    let safe_ts: u64 = 1_700_000_000_000u64 << 18;
    let store: Arc<dyn Storage> = Arc::new(FixedSafeTsStore(safe_ts));
    let kv_prov = Arc::new(KVStorePropProvider(Arc::new(move || Arc::clone(&store))));
    let vars_prov = Arc::new(new_session_vars_provider(Arc::new(
        StaticExprSessionVars::with_defaults(),
    )));
    let ev = es::new_eval_context(vec![
        es::with_location(Some(tidb_base::gostd::time::utc())),
        es::with_optional_property(vec![kv_prov, vars_prov]),
    ]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);

    let dt_ft = new_field_type(TypeDatetime);
    let col = |idx: isize| {
        Expr::Column(tidb_expression::column::Column {
            index: idx,
            unique_id: idx as i64 + 1,
            ret_type: Arc::new(dt_ft.clone()),
            ..Default::default()
        })
        .into_ref()
    };

    let orig = new_function_base(
        &*ctx,
        ast::TiDBBoundedStaleness,
        new_field_type(TypeUnspecified),
        vec![col(0), col(1)],
    )
    .unwrap();
    let cloned = Arc::new((*orig).clone());

    let orig_sf = orig.as_scalar_function().unwrap();
    let cloned_sf = cloned.as_scalar_function().unwrap();
    assert_eq!(orig_sf.function.sig.name, "builtinTiDBBoundedStalenessSig");
    assert_eq!(
        cloned_sf.function.sig.name, "builtinTiDBBoundedStalenessSig",
        "cloned expression must keep builtinTiDBBoundedStalenessSig (#999)"
    );
    let props = cloned_sf.function.required_optional_eval_props();
    assert!(props.contains(OptPropSessionVars));
    assert!(props.contains(OptPropKVStore));

    let mut chk = new_chunk_with_capacity(&[dt_ft.clone(), dt_ft], 1);
    chk.append_time(
        0,
        new_time(from_date(2023, 11, 14, 22, 13, 10, 0), TypeDatetime, 0),
    );
    chk.append_time(
        1,
        new_time(from_date(2023, 11, 14, 22, 13, 30, 0), TypeDatetime, 0),
    );

    let st = EvalState::new();
    for vec_mode in [false, true] {
        for (label, expr) in [("orig", &orig), ("cloned", &cloned)] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(
                &*ev, &st, &mut rpn, vec_mode, expr, ETDatetime, &chk, &mut out,
            )
            .unwrap();
            assert!(!out.is_null(0));
            assert_eq!(
                String::from_utf8(out.get_time(0).string()).unwrap(),
                "2023-11-14 22:13:20.000",
                "{label} vec={vec_mode}: cloned TIDB_BOUNDED_STALENESS must return bounded safeTS, not year 2245"
            );
        }
    }
}

/// Pins ruling R73 (#998, owner approved 2026-12-12): Go TiDB v8.5.8 `builtin_time_vec_generated.go:353,451,994,1092`
/// appends a second `nil` warning (`tc.AppendWarning(err)` when `err == nil && isNull`) after
/// `strDatetime{Add,Sub}Duration` has already appended the `ParseTime` warning, producing a spurious
/// blank `Warning 1105` row and doubling `warning_count` / `@@warning_count` (`2` in Go vs `1`
/// in tidb-rs per invalid row). Both row and vector paths in tidb-rs return NULL with exactly 1
/// real warning per invalid row, matching Go's row-eval path.
#[test]
fn addtime_subtime_string_vec_does_not_append_nil_warning() {
    use std::sync::Arc;
    use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};
    use tidb_base::mysql::{TypeDuration, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;
    use tidb_types::time::Duration;

    let wh = Arc::new(new_static_warn_handler(0));
    let ev = es::new_eval_context(vec![es::with_warn_handler(Some(Arc::clone(&wh) as _))]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);

    let sft = new_field_type(TypeVarString);
    let dft = new_field_type(TypeDuration);
    let col_str = |idx: isize| {
        Expr::Column(tidb_expression::column::Column {
            index: idx,
            unique_id: (idx + 1) as i64,
            ret_type: Arc::new(sft.clone()),
            ..Default::default()
        })
        .into_ref()
    };
    let col_dur = Expr::Column(tidb_expression::column::Column {
        index: 2,
        unique_id: 3,
        ret_type: Arc::new(dft.clone()),
        ..Default::default()
    })
    .into_ref();

    let mut chk = new_chunk_with_capacity(&[sft.clone(), sft.clone(), dft], 1);
    chk.append_string(0, b"not-a-datetime");
    chk.append_string(1, b"01:02:03");
    chk.append_duration(
        2,
        Duration {
            duration: 3600 * 1_000_000_000,
            fsp: 0,
        },
    );

    let cases = [
        (
            ast::AddTime,
            vec![col_str(0), Arc::clone(&col_dur)],
            "AddStringAndDuration",
        ),
        (
            ast::AddTime,
            vec![col_str(0), col_str(1)],
            "AddStringAndString",
        ),
        (
            ast::SubTime,
            vec![col_str(0), col_dur],
            "SubStringAndDuration",
        ),
        (
            ast::SubTime,
            vec![col_str(0), col_str(1)],
            "SubStringAndString",
        ),
    ];
    let st = EvalState::new();
    for (func, args, label) in cases {
        let expr = new_function_base(&*ctx, func, new_field_type(TypeUnspecified), args).unwrap();
        for vec_mode in [false, true] {
            let _ = wh.truncate_warnings(0);
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(
                &*ev, &st, &mut rpn, vec_mode, &expr, ETString, &chk, &mut out,
            )
            .unwrap();
            assert!(out.is_null(0), "{label} vec={vec_mode}: expected NULL");
            let ws = wh.truncate_warnings(0);
            assert_eq!(
                ws.len(),
                1,
                "{label} vec={vec_mode}: must emit only the 1 real ParseTime warning (no nil warning, #998)"
            );
            assert!(
                !ws[0].err.error().is_empty(),
                "{label} vec={vec_mode}: warning text must be non-empty"
            );
        }
    }
}

/// Regression test for #1021 (R77) and D08.6 LPAD/RPAD parity (scalar + vectorized, UTF8 + binary).
#[test]
fn lpad_rpad_2_pow_62_overflow_and_edge_cases() {
    use std::sync::Arc;
    use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};
    use tidb_base::mysql::{BinaryFlag, TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::constant::{new_int64_const, new_str_const};
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::{new_field_type, set_bin_chs_cln_flag};

    let wh = Arc::new(new_static_warn_handler(0));
    let ev = es::new_eval_context(vec![
        es::with_warn_handler(Some(Arc::clone(&wh) as _)),
        es::with_max_allowed_packet(1024),
        es::with_type_flags(tidb_types::context::FlagTruncateAsWarning),
    ]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let ev_strict = es::new_eval_context(vec![
        es::with_warn_handler(Some(Arc::clone(&wh) as _)),
        es::with_max_allowed_packet(1024),
    ]);

    let sft = new_field_type(TypeVarString);
    let mut bft = new_field_type(TypeVarString);
    set_bin_chs_cln_flag(&mut bft);
    let ift = new_field_type(TypeLonglong);

    let col = |idx: isize, ft: &tidb_parser::types::FieldType| {
        Expr::Column(tidb_expression::column::Column {
            index: idx,
            unique_id: (idx + 1) as i64,
            ret_type: Arc::new(ft.clone()),
            ..Default::default()
        })
        .into_ref()
    };

    // 1. UTF-8 scalar & vectorized: normal, truncate, zero, negative (including Go-wrapping
    //    negative lengths -2^62 / i64::MIN / -2^62+100 -> plain NULL, no 1301), empty pad,
    //    multibyte, invalid UTF-8, NULL args, and #1021 non-negative 2^62 / i64::MAX overflow.
    let mut chk = new_chunk_with_capacity(&[sft.clone(), ift.clone(), sft.clone()], 20);
    type PadCase<'a> = (
        Option<&'a [u8]>,
        Option<i64>,
        Option<&'a [u8]>,
        Option<&'a [u8]>,
        Option<&'a [u8]>,
        bool,
    );
    let utf8_rows: &[PadCase<'_>] = &[
        // (str, len, pad, expected_lpad, expected_rpad, expect_1301_warn)
        (
            Some(b"hi"),
            Some(5),
            Some(b"?"),
            Some(b"???hi"),
            Some(b"hi???"),
            false,
        ),
        (
            Some(b"hi"),
            Some(1),
            Some(b"?"),
            Some(b"h"),
            Some(b"h"),
            false,
        ),
        (
            Some(b"hi"),
            Some(0),
            Some(b"?"),
            Some(b""),
            Some(b""),
            false,
        ),
        (Some(b"hi"), Some(0), Some(b""), Some(b""), Some(b""), false),
        (
            Some(b"hi"),
            Some(1),
            Some(b""),
            Some(b"h"),
            Some(b"h"),
            false,
        ),
        (Some(b"hi"), Some(5), Some(b""), None, None, false),
        (
            Some(b"hi"),
            Some(5),
            Some(b"ab"),
            Some(b"abahi"),
            Some(b"hiaba"),
            false,
        ),
        (Some(b"hi"), Some(-1), Some(b"?"), None, None, true),
        (
            Some("中文".as_bytes()),
            Some(5),
            Some("字符".as_bytes()),
            Some("字符字中文".as_bytes()),
            Some("中文字符字".as_bytes()),
            false,
        ),
        (
            Some("中文".as_bytes()),
            Some(1),
            Some(b"a"),
            Some("中".as_bytes()),
            Some("中".as_bytes()),
            false,
        ),
        (
            Some(b"\x80\x81"),
            Some(4),
            Some(b"x"),
            Some("xx\u{FFFD}\u{FFFD}".as_bytes()),
            Some("\u{FFFD}\u{FFFD}xx".as_bytes()),
            false,
        ),
        (None, Some(5), Some(b"?"), None, None, false),
        (Some(b"hi"), None, Some(b"?"), None, None, false),
        (Some(b"hi"), Some(5), None, None, None, false),
        // Negative lengths where Go's uint64(len)*4 wraps to <= max_allowed_packet (1024):
        // Go does not panic and falls through to `targetLength < 0` -> plain NULL, NO warning 1301.
        (
            Some(b"1"),
            Some(-(1i64 << 62)),
            Some(b"1"),
            None,
            None,
            false,
        ),
        (Some(b"1"), Some(i64::MIN), Some(b"1"), None, None, false),
        (
            Some(b"1"),
            Some(-(1i64 << 62) + 100),
            Some(b"1"),
            None,
            None,
            false,
        ),
        // Negative boundary where uint64(len)*4 wraps to 2^64 - 4 > max_allowed_packet -> NULL + 1301.
        (
            Some(b"1"),
            Some(-(1i64 << 62) - 1),
            Some(b"1"),
            None,
            None,
            true,
        ),
        // #1021 (R77): non-negative 2^62 = 4611686018427387904 wraps uint64(len)*4 to 0 in Go v8.5.8 and panics.
        (Some(b"1"), Some(1i64 << 62), Some(b"1"), None, None, true),
        (Some(b"1"), Some(i64::MAX), Some(b"1"), None, None, true),
    ];
    for &(s, l, p, _, _, _) in utf8_rows {
        match s {
            Some(v) => chk.append_string(0, v),
            None => chk.append_null(0),
        }
        match l {
            Some(v) => chk.append_int64(1, v),
            None => chk.append_null(1),
        }
        match p {
            Some(v) => chk.append_string(2, v),
            None => chk.append_null(2),
        }
    }

    let st = EvalState::new();
    for (func, is_left, name) in [(ast::Lpad, true, "lpad"), (ast::Rpad, false, "rpad")] {
        let expr = new_function_base(
            &*ctx,
            func,
            new_field_type(TypeUnspecified),
            vec![col(0, &sft), col(1, &ift), col(2, &sft)],
        )
        .unwrap();
        let cloned = Arc::new(expr.as_ref().clone());
        for (label, target) in [("orig", &expr), ("cloned", &cloned)] {
            for vec_mode in [false, true] {
                let _ = wh.truncate_warnings(0);
                let mut rpn = RpnState::default();
                let mut out = rt::empty_column();
                eval_expr(
                    &*ev, &st, &mut rpn, vec_mode, target, ETString, &chk, &mut out,
                )
                .unwrap();
                let mut expected_warns = 0usize;
                for (i, &(_, _, _, exp_l, exp_r, warn)) in utf8_rows.iter().enumerate() {
                    if warn {
                        expected_warns += 1;
                    }
                    let exp = if is_left { exp_l } else { exp_r };
                    match exp {
                        Some(bytes) => {
                            assert!(
                                !out.is_null(i),
                                "{name}/{label} vec={vec_mode} row {i}: expected non-NULL"
                            );
                            assert_eq!(
                                out.get_bytes(i),
                                bytes,
                                "{name}/{label} vec={vec_mode} row {i}"
                            );
                        }
                        None => {
                            assert!(
                                out.is_null(i),
                                "{name}/{label} vec={vec_mode} row {i}: expected NULL"
                            );
                        }
                    }
                }
                let ws = wh.truncate_warnings(0);
                assert_eq!(
                    ws.len(),
                    expected_warns,
                    "{name}/{label} vec={vec_mode}: 1301 warning count"
                );
            }
        }
    }

    // 2. Binary sig (builtinLpadSig / builtinRpadSig): byte-indexed, preserves raw bytes, #1021 2^62 -> NULL + 1301.
    let mut bchk = new_chunk_with_capacity(&[bft.clone(), ift.clone(), bft.clone()], 4);
    bchk.append_string(0, &[0x61, 0x62]);
    bchk.append_int64(1, 3);
    bchk.append_string(2, &[0xFF]);
    bchk.append_string(0, &[0x61, 0x62, 0xFF]);
    bchk.append_int64(1, 2);
    bchk.append_string(2, &[0x00]);
    bchk.append_string(0, b"1");
    bchk.append_int64(1, 1i64 << 62);
    bchk.append_string(2, b"1");
    bchk.append_string(0, b"ab");
    bchk.append_int64(1, 5);
    bchk.append_string(2, b"");

    for (func, exp0, name) in [
        (ast::Lpad, &[0xFFu8, 0x61, 0x62][..], "lpad_bin"),
        (ast::Rpad, &[0x61u8, 0x62, 0xFF][..], "rpad_bin"),
    ] {
        let expr = new_function_base(
            &*ctx,
            func,
            new_field_type(TypeUnspecified),
            vec![col(0, &bft), col(1, &ift), col(2, &bft)],
        )
        .unwrap();
        assert!(expr.get_type(&*ev).get_flag() & BinaryFlag != 0);
        for vec_mode in [false, true] {
            let _ = wh.truncate_warnings(0);
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(
                &*ev, &st, &mut rpn, vec_mode, &expr, ETString, &bchk, &mut out,
            )
            .unwrap();
            assert_eq!(out.get_bytes(0), exp0, "{name} vec={vec_mode} row 0");
            assert_eq!(
                out.get_bytes(1),
                &[0x61, 0x62],
                "{name} vec={vec_mode} row 1"
            );
            assert!(out.is_null(2), "{name} vec={vec_mode} row 2 (2^62)");
            assert!(out.is_null(3), "{name} vec={vec_mode} row 3 (empty pad)");
            let ws = wh.truncate_warnings(0);
            assert_eq!(ws.len(), 1, "{name} vec={vec_mode}: 1301 warning for 2^62");
        }
    }

    // 3. Constant-argument evaluation (mirrors SELECT lpad('1', 4611686018427387904, '1') constant folding).
    let const_str = |s: &[u8]| Expr::Constant(new_str_const(s)).into_ref();
    let const_int = |v: i64| Expr::Constant(new_int64_const(v)).into_ref();
    for func in [ast::Lpad, ast::Rpad] {
        let expr = new_function_base(
            &*ctx,
            func,
            new_field_type(TypeUnspecified),
            vec![const_str(b"1"), const_int(1i64 << 62), const_str(b"1")],
        )
        .unwrap();
        let _ = wh.truncate_warnings(0);
        let res = expr
            .eval_string(&*ev, &st, tidb_chunk::Row::default())
            .unwrap();
        assert!(
            res.is_none(),
            "{func} constant 2^62 must return NULL, not panic"
        );
        let ws = wh.truncate_warnings(0);
        assert_eq!(ws.len(), 1, "{func} constant 2^62 must emit warning 1301");
        let err = expr
            .eval_string(&*ev_strict, &st, tidb_chunk::Row::default())
            .unwrap_err();
        assert!(
            err.to_string().contains("1301"),
            "{func} strict 2^62 must return error 1301, got {err}"
        );

        // Negative wrapping lengths must return plain NULL (no warning, no strict error 1301),
        // matching Go v8.5.8 and MySQL, while -2^62 - 1 wraps to 2^64 - 4 > max_allowed_packet -> 1301.
        for neg_no_warn in [-(1i64 << 62), i64::MIN, -(1i64 << 62) + 100] {
            let neg_expr = new_function_base(
                &*ctx,
                func,
                new_field_type(TypeUnspecified),
                vec![const_str(b"1"), const_int(neg_no_warn), const_str(b"1")],
            )
            .unwrap();
            let _ = wh.truncate_warnings(0);
            let res = neg_expr
                .eval_string(&*ev, &st, tidb_chunk::Row::default())
                .unwrap();
            assert!(res.is_none(), "{func} len={neg_no_warn} must return NULL");
            assert!(
                wh.truncate_warnings(0).is_empty(),
                "{func} len={neg_no_warn} must emit 0 warnings"
            );
            let strict_res = neg_expr
                .eval_string(&*ev_strict, &st, tidb_chunk::Row::default())
                .unwrap();
            assert!(
                strict_res.is_none(),
                "{func} strict len={neg_no_warn} must return plain NULL without error 1301"
            );
        }
        let neg_over_expr = new_function_base(
            &*ctx,
            func,
            new_field_type(TypeUnspecified),
            vec![
                const_str(b"1"),
                const_int(-(1i64 << 62) - 1),
                const_str(b"1"),
            ],
        )
        .unwrap();
        let err = neg_over_expr
            .eval_string(&*ev_strict, &st, tidb_chunk::Row::default())
            .unwrap_err();
        assert!(
            err.to_string().contains("1301"),
            "{func} strict -2^62 - 1 must return error 1301, got {err}"
        );
    }
}

/// Unit tests for D08.6 STR5a string functions (`ASCII`, `ORD`, `BIN`, `OCT`, `CHAR`, `SPACE`,
/// `REPEAT`, `REPLACE`, `SUBSTRING_INDEX`), covering scalar, vectorized, and cloned drivers.
#[test]
fn str5a_string_basics_edge_cases() {
    use std::sync::Arc;
    use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};
    use tidb_base::mysql::{
        ModeStrictTransTables, TypeLonglong, TypeNull, TypeUnspecified, TypeVarString, UnsignedFlag,
    };
    use tidb_chunk::Row;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::constant::{Constant, new_int64_const, new_str_const};
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::{ETInt, ETString};
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::context::FlagTruncateAsWarning;
    use tidb_types::field_type::new_field_type;

    let wh = Arc::new(new_static_warn_handler(0));
    let ev = es::new_eval_context(vec![
        es::with_warn_handler(Some(Arc::clone(&wh) as _)),
        es::with_max_allowed_packet(32),
        es::with_type_flags(FlagTruncateAsWarning),
        es::with_sql_mode(tidb_parser::SQLMode(0)),
    ]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let ev_strict = es::new_eval_context(vec![
        es::with_warn_handler(Some(Arc::clone(&wh) as _)),
        es::with_max_allowed_packet(32),
        es::with_sql_mode(ModeStrictTransTables),
    ]);
    let st = EvalState::new();

    let mut sft = new_field_type(TypeVarString);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");
    sft.set_flen(64);
    let mut gbk_ft = new_field_type(TypeVarString);
    gbk_ft.set_charset("gbk");
    gbk_ft.set_collate("gbk_bin");
    gbk_ft.set_flen(64);
    let ift = new_field_type(TypeLonglong);
    let mut uft = new_field_type(TypeLonglong);
    uft.add_flag(UnsignedFlag);

    let col = |idx: isize, ft: &tidb_parser::types::FieldType| {
        Expr::Column(tidb_expression::column::Column {
            index: idx,
            unique_id: (idx + 1) as i64,
            ret_type: Arc::new(ft.clone()),
            ..Default::default()
        })
        .into_ref()
    };
    let cstr = |b: &[u8]| Expr::Constant(new_str_const(b)).into_ref();
    let cint = |v: i64| Expr::Constant(new_int64_const(v)).into_ref();
    let cnull = || {
        Expr::Constant(Constant::new(
            tidb_types::datum::Datum::default(),
            new_field_type(TypeNull),
        ))
        .into_ref()
    };

    // 1. ASCII & ORD (including UTF-8 multibyte, GBK encoding, and invalid UTF-8 fallback).
    let ascii_expr = new_function_base(
        &*ctx,
        ast::ASCII,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft)],
    )
    .unwrap();
    let ord_utf8 = new_function_base(
        &*ctx,
        ast::Ord,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft)],
    )
    .unwrap();
    let ord_gbk = new_function_base(
        &*ctx,
        ast::Ord,
        new_field_type(TypeUnspecified),
        vec![col(1, &gbk_ft)],
    )
    .unwrap();
    let mut chk = new_chunk_with_capacity(&[sft.clone(), gbk_ft.clone()], 4);
    for s in [b"".as_slice(), b"A", "中".as_bytes(), b"\xff\x80"] {
        chk.append_string(0, s);
        chk.append_string(1, s);
    }
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &ascii_expr,
            ETInt,
            &chk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_int64(0), 0);
        assert_eq!(out.get_int64(1), 65);
        assert_eq!(out.get_int64(2), 0xE4);
        assert_eq!(out.get_int64(3), 0xFF);

        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &ord_utf8, ETInt, &chk, &mut out,
        )
        .unwrap();
        assert_eq!(out.get_int64(0), 0);
        assert_eq!(out.get_int64(1), 65);
        assert_eq!(out.get_int64(2), 0xE4B8AD);
        assert_eq!(out.get_int64(3), 0xFF);

        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &ord_gbk, ETInt, &chk, &mut out,
        )
        .unwrap();
        assert_eq!(out.get_int64(0), 0);
        assert_eq!(out.get_int64(1), 65);
        assert_eq!(out.get_int64(2), 0xD6D0); // GBK encoding of '中'
        assert_eq!(out.get_int64(3), 0xFF);
    }

    // 2. OCT(string) exact Go strconv.ParseUint overflow boundary (-u64::MAX -> "1", -(u64::MAX+1) -> u64::MAX octal).
    let oct_str = new_function_base(
        &*ctx,
        ast::Oct,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft)],
    )
    .unwrap();
    let mut ochk = new_chunk_with_capacity(&[sft.clone()], 5);
    ochk.append_string(0, b"-18446744073709551615");
    ochk.append_string(0, b"-18446744073709551616");
    ochk.append_string(0, b"99999999999999999999999");
    ochk.append_string(0, b"  -1 ");
    ochk.append_string(0, b"abc");
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &oct_str, ETString, &ochk, &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), b"1");
        assert_eq!(out.get_bytes(1), b"1777777777777777777777");
        assert_eq!(out.get_bytes(2), b"1777777777777777777777");
        assert_eq!(out.get_bytes(3), b"1777777777777777777777");
        assert_eq!(out.get_bytes(4), b"0");
    }

    // 3. CHAR: NULL skipping, negative arithmetic shift, strict vs non-strict decode error, non-const charset error.
    let char_bad = new_function_base(
        &*ctx,
        ast::CharFunc,
        new_field_type(TypeUnspecified),
        vec![col(0, &ift), col(1, &sft)],
    );
    assert!(
        char_bad.is_err(),
        "CHAR with non-constant charset must fail with errIncorrectArgs"
    );
    let char_utf8 = new_function_base(
        &*ctx,
        ast::CharFunc,
        new_field_type(TypeUnspecified),
        vec![cint(0xff), cnull(), cstr(b"utf8mb4")],
    )
    .unwrap();
    let _ = wh.truncate_warnings(0);
    let non_strict = char_utf8.eval_string(&*ev, &st, Row::default()).unwrap();
    assert!(
        non_strict.is_some(),
        "non-strict CHAR invalid UTF-8 returns decoded bytes with warning"
    );
    assert_eq!(wh.truncate_warnings(0).len(), 1);
    let strict_res = char_utf8
        .eval_string(&*ev_strict, &st, Row::default())
        .unwrap();
    assert!(
        strict_res.is_none(),
        "strict CHAR invalid UTF-8 returns NULL with warning"
    );
    assert_eq!(wh.truncate_warnings(0).len(), 1);

    // 4. SPACE & REPEAT max_allowed_packet (32) overflow in warning & strict mode.
    let sp = new_function_base(
        &*ctx,
        ast::Space,
        new_field_type(TypeUnspecified),
        vec![cint(33)],
    )
    .unwrap();
    let _ = wh.truncate_warnings(0);
    assert!(sp.eval_string(&*ev, &st, Row::default()).unwrap().is_none());
    assert_eq!(wh.truncate_warnings(0).len(), 1);
    assert!(
        sp.eval_string(&*ev_strict, &st, Row::default())
            .unwrap_err()
            .to_string()
            .contains("1301")
    );

    let rep = new_function_base(
        &*ctx,
        ast::Repeat,
        new_field_type(TypeUnspecified),
        vec![cstr(b"ab"), cint(17)],
    )
    .unwrap();
    let _ = wh.truncate_warnings(0);
    assert!(
        rep.eval_string(&*ev, &st, Row::default())
            .unwrap()
            .is_none()
    );
    assert_eq!(wh.truncate_warnings(0).len(), 1);
    assert!(
        rep.eval_string(&*ev_strict, &st, Row::default())
            .unwrap_err()
            .to_string()
            .contains("1301")
    );

    // 5. SUBSTRING_INDEX with unsigned > i64::MAX, signed i64::MIN, plus BIN/REPLACE/Clone parity.
    let subidx_u = new_function_base(
        &*ctx,
        ast::SubstringIndex,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cstr(b"."), col(1, &uft)],
    )
    .unwrap();
    let mut uchk = new_chunk_with_capacity(&[sft.clone(), uft.clone()], 2);
    uchk.append_string(0, b"a.b.c");
    uchk.append_uint64(1, (i64::MAX as u64) + 1);
    uchk.append_string(0, b"a.b.c");
    uchk.append_uint64(1, 2);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &subidx_u.clone(),
            ETString,
            &uchk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), b"a.b.c");
        assert_eq!(out.get_bytes(1), b"a.b");
    }

    let subidx_s = new_function_base(
        &*ctx,
        ast::SubstringIndex,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cstr(b"."), col(1, &ift)],
    )
    .unwrap();
    let mut schk = new_chunk_with_capacity(&[sft.clone(), ift.clone()], 2);
    schk.append_string(0, b"a.b.c");
    schk.append_int64(1, i64::MIN);
    schk.append_string(0, b"a.b.c");
    schk.append_int64(1, -1);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &subidx_s, ETString, &schk, &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), b"a.b.c");
        assert_eq!(out.get_bytes(1), b"c");
    }

    let bin_fn = new_function_base(
        &*ctx,
        ast::Bin,
        new_field_type(TypeUnspecified),
        vec![col(0, &ift)],
    )
    .unwrap();
    let mut ichk = new_chunk_with_capacity(std::slice::from_ref(&ift), 2);
    ichk.append_int64(0, 12);
    ichk.append_int64(0, -1);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &bin_fn.clone(),
            ETString,
            &ichk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), b"1100");
        assert_eq!(
            out.get_bytes(1),
            b"1111111111111111111111111111111111111111111111111111111111111111"
        );
    }

    let rep_fn = new_function_base(
        &*ctx,
        ast::Replace,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cstr(b"a"), cstr(b"ZZ")],
    )
    .unwrap();
    let mut rchk = new_chunk_with_capacity(std::slice::from_ref(&sft), 2);
    rchk.append_string(0, b"abaca");
    rchk.append_null(0);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &rep_fn.clone(),
            ETString,
            &rchk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), b"ZZbZZcZZ");
        assert!(out.is_null(1));
    }

    // Also verify CHAR / SPACE / REPEAT in vectorized mode.
    let mut one_row = new_chunk_with_capacity(std::slice::from_ref(&ift), 1);
    one_row.append_int64(0, 0);
    for (expr_fn, expected) in [(&sp, None::<&[u8]>), (&rep, None::<&[u8]>)] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        let _ = wh.truncate_warnings(0);
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            true,
            &expr_fn.clone(),
            ETString,
            &one_row,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.is_null(0), expected.is_none());
        assert_eq!(wh.truncate_warnings(0).len(), 1);
    }
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    let _ = wh.truncate_warnings(0);
    eval_expr(
        &*ev_strict,
        &st,
        &mut rpn,
        true,
        &char_utf8.clone(),
        ETString,
        &one_row,
        &mut out,
    )
    .unwrap();
    assert!(out.is_null(0));
    assert_eq!(wh.truncate_warnings(0).len(), 1);

    // 6. Vectorized REPEAT flen guard: byte_len > flen / num returns NULL in vec mode even when
    // byte_len * num <= max_allowed_packet (Go builtin_string_vec.go:117 vs builtin_string.go:645).
    let wh_big = Arc::new(new_static_warn_handler(0));
    let ev_big = es::new_eval_context(vec![
        es::with_warn_handler(Some(Arc::clone(&wh_big) as _)),
        es::with_max_allowed_packet(64 * 1024 * 1024),
        es::with_type_flags(FlagTruncateAsWarning),
        es::with_sql_mode(tidb_parser::SQLMode(0)),
    ]);
    let ctx_big = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev_big))]);
    let rep_flen = new_function_base(
        &*ctx_big,
        ast::Repeat,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cint(10_000_000)],
    )
    .unwrap();
    // 2 * 10_000_000 = 20_000_000 <= 64 MiB max_allowed_packet, but > MaxBlobWidth (16_777_216).
    let mut flen_chk = new_chunk_with_capacity(std::slice::from_ref(&sft), 1);
    flen_chk.append_string(0, b"ab");
    let scalar_big = rep_flen
        .eval_string(&*ev_big, &st, flen_chk.get_row(0))
        .unwrap();
    assert_eq!(scalar_big.as_deref().map(<[u8]>::len), Some(20_000_000));
    assert!(wh_big.truncate_warnings(0).is_empty());
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(
        &*ev_big, &st, &mut rpn, true, &rep_flen, ETString, &flen_chk, &mut out,
    )
    .unwrap();
    assert!(
        out.is_null(0),
        "vectorized REPEAT must return NULL when byte_len > flen / num"
    );
    assert!(wh_big.truncate_warnings(0).is_empty());
}

/// Regression test for ruling R78 (#1130, Constitution Art. 9.3, go-bug-fixed):
/// `EXPORT_SET` must test bit 63 using unsigned `!= 0` instead of Go v8.5.8's signed `> 0`,
/// across 3-, 4-, and 5-arg signatures in both scalar and vectorized drivers.
#[test]
fn r78_export_set_bit_63_tested_as_nonzero() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, UnsignedFlag};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column;
    use tidb_expression::constant::{new_int64_const, new_str_const};
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, ExprRef, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::etc::FieldType;
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    let ift = new_field_type(TypeLonglong);
    let mut uft = new_field_type(TypeLonglong);
    uft.add_flag(UnsignedFlag);
    let col = |idx: usize, ft: &FieldType| -> ExprRef {
        Arc::new(Expr::Column(Column {
            ret_type: Arc::new(ft.clone()),
            index: idx as isize,
            unique_id: (idx + 1) as i64,
            ..Default::default()
        }))
    };
    let cstr = |b: &[u8]| Arc::new(Expr::Constant(new_str_const(b)));
    let cint = |v: i64| Arc::new(Expr::Constant(new_int64_const(v)));

    let all_y_comma = std::iter::repeat_n("Y", 64).collect::<Vec<_>>().join(",");
    let only_bit63_comma = std::iter::repeat_n("N", 63)
        .chain(std::iter::once("Y"))
        .collect::<Vec<_>>()
        .join(",");
    let all_y_pipe = std::iter::repeat_n("Y", 64).collect::<Vec<_>>().join("|");
    let only_bit63_pipe = std::iter::repeat_n("N", 63)
        .chain(std::iter::once("Y"))
        .collect::<Vec<_>>()
        .join("|");

    // 3-arg and 4-arg signed BIGINT (-1, i64::MIN).
    let mut ichk = new_chunk_with_capacity(std::slice::from_ref(&ift), 2);
    ichk.append_int64(0, -1);
    ichk.append_int64(0, i64::MIN);

    let es3 = new_function_base(
        &*ctx,
        ast::ExportSet,
        new_field_type(TypeUnspecified),
        vec![col(0, &ift), cstr(b"Y"), cstr(b"N")],
    )
    .unwrap();
    let es4 = new_function_base(
        &*ctx,
        ast::ExportSet,
        new_field_type(TypeUnspecified),
        vec![col(0, &ift), cstr(b"Y"), cstr(b"N"), cstr(b"|")],
    )
    .unwrap();
    for vec_mode in [false, true] {
        for (expr_fn, exp0, exp1) in [
            (&es3, all_y_comma.as_bytes(), only_bit63_comma.as_bytes()),
            (&es4, all_y_pipe.as_bytes(), only_bit63_pipe.as_bytes()),
        ] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(
                &*ev,
                &st,
                &mut rpn,
                vec_mode,
                &expr_fn.clone(),
                ETString,
                &ichk,
                &mut out,
            )
            .unwrap();
            assert_eq!(out.get_bytes(0), exp0);
            assert_eq!(out.get_bytes(1), exp1);
        }
    }

    // 5-arg BIGINT UNSIGNED (u64::MAX, 1 << 63) with number_of_bits = 64.
    let mut uchk = new_chunk_with_capacity(std::slice::from_ref(&uft), 2);
    uchk.append_uint64(0, u64::MAX);
    uchk.append_uint64(0, 1u64 << 63);
    let es5 = new_function_base(
        &*ctx,
        ast::ExportSet,
        new_field_type(TypeUnspecified),
        vec![col(0, &uft), cstr(b"Y"), cstr(b"N"), cstr(b"|"), cint(64)],
    )
    .unwrap();
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &es5.clone(),
            ETString,
            &uchk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), all_y_pipe.as_bytes());
        assert_eq!(out.get_bytes(1), only_bit63_pipe.as_bytes());
    }
}

/// Directed unit tests for D08.6 STR5b string ops (`INSERT`, `MAKE_SET`, `STRCMP`, `TRANSLATE`,
/// `CONVERT`, `LOAD_FILE`) covering scalar, vectorized, and cloned drivers plus edge cases.
#[test]
fn str5b_string_ops_edge_cases() {
    use std::sync::Arc;
    use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};
    use tidb_base::mysql::{
        BinaryFlag, ModeStrictTransTables, TypeLonglong, TypeUnspecified, TypeVarString,
    };
    use tidb_chunk::Row;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column;
    use tidb_expression::constant::{new_int64_const, new_str_const};
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, ExprRef, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::{ETInt, ETString};
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::context::FlagTruncateAsWarning;
    use tidb_types::etc::FieldType;
    use tidb_types::field_type::new_field_type;

    let wh = Arc::new(new_static_warn_handler(0));
    let ev = es::new_eval_context(vec![
        es::with_warn_handler(Some(Arc::clone(&wh) as _)),
        es::with_max_allowed_packet(16),
        es::with_type_flags(FlagTruncateAsWarning),
        es::with_sql_mode(tidb_parser::SQLMode(0)),
    ]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let ev_strict = es::new_eval_context(vec![
        es::with_warn_handler(Some(Arc::clone(&wh) as _)),
        es::with_max_allowed_packet(16),
        es::with_sql_mode(ModeStrictTransTables),
    ]);
    let st = EvalState::new();

    let mut sft = new_field_type(TypeVarString);
    sft.set_flen(64);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");
    let mut bft = new_field_type(TypeVarString);
    bft.set_flen(64);
    bft.set_charset("binary");
    bft.set_collate("binary");
    bft.add_flag(BinaryFlag);
    let ift = new_field_type(TypeLonglong);

    let col = |idx: usize, ft: &FieldType| -> ExprRef {
        Arc::new(Expr::Column(Column {
            ret_type: Arc::new(ft.clone()),
            index: idx as isize,
            unique_id: (idx + 1) as i64,
            ..Default::default()
        }))
    };
    let cstr = |b: &[u8]| Arc::new(Expr::Constant(new_str_const(b)));
    let cint = |v: i64| Arc::new(Expr::Constant(new_int64_const(v)));

    // 1. INSERT UTF-8 & binary + max_allowed_packet (16) overflow warning vs strict error.
    let ins_utf8 = new_function_base(
        &*ctx,
        ast::InsertFunc,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cint(2), cint(1), cstr("中".as_bytes())],
    )
    .unwrap();
    let mut schk = new_chunk_with_capacity(std::slice::from_ref(&sft), 2);
    schk.append_string(0, "a文c".as_bytes());
    schk.append_string(0, b"1234567890123456"); // 16 - 1 + 3 = 18 > 16
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        let _ = wh.truncate_warnings(0);
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &ins_utf8.clone(),
            ETString,
            &schk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), "a中c".as_bytes());
        assert!(out.is_null(1));
        assert_eq!(wh.truncate_warnings(0).len(), 1);
    }
    assert!(
        ins_utf8
            .eval_string(&*ev_strict, &st, schk.get_row(1))
            .unwrap_err()
            .to_string()
            .contains("1301")
    );
    let ins_bin = new_function_base(
        &*ctx,
        ast::InsertFunc,
        new_field_type(TypeUnspecified),
        vec![col(0, &bft), cint(2), cint(2), cstr(b"XY")],
    )
    .unwrap();
    assert_eq!(
        ins_bin.as_scalar_function().unwrap().function.sig.name,
        "builtinInsertSig"
    );
    let mut ins_bchk = new_chunk_with_capacity(std::slice::from_ref(&bft), 2);
    ins_bchk.append_bytes(0, b"abcd");
    ins_bchk.append_bytes(0, b"z"); // pos=2 > len=1 -> unchanged
    assert_eq!(
        ins_bin
            .eval_string(&*ev, &st, ins_bchk.get_row(0))
            .unwrap()
            .as_deref(),
        Some(b"aXYd".as_slice())
    );
    assert_eq!(
        ins_bin
            .eval_string(&*ev, &st, ins_bchk.get_row(1))
            .unwrap()
            .as_deref(),
        Some(b"z".as_slice())
    );

    // 2. MAKE_SET with constant bits (getFlen), NULL args, and bit 63.
    let ms_const = new_function_base(
        &*ctx,
        ast::MakeSet,
        new_field_type(TypeUnspecified),
        vec![cint(0b101), cstr(b"aa"), cstr(b"bbbb"), cstr(b"ccc")],
    )
    .unwrap();
    assert_eq!(ms_const.get_type(&*ev).get_flen(), 6); // "aa" + "," + "ccc"
    let ms = new_function_base(
        &*ctx,
        ast::MakeSet,
        new_field_type(TypeUnspecified),
        vec![col(0, &ift), cstr(b"a"), col(1, &sft), cstr(b"c")],
    )
    .unwrap();
    let mut mchk = new_chunk_with_capacity(&[ift.clone(), sft.clone()], 3);
    mchk.append_int64(0, 0b111);
    mchk.append_null(1);
    mchk.append_int64(0, -1);
    mchk.append_string(1, b"b");
    mchk.append_null(0);
    mchk.append_string(1, b"b");
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &ms.clone(),
            ETString,
            &mchk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), b"a,c");
        assert_eq!(out.get_bytes(1), b"a,b,c");
        assert!(out.is_null(2));
    }

    // 3. STRCMP across utf8mb4_bin, utf8mb4_general_ci, and binary + NULL + Clone.
    let sc = new_function_base(
        &*ctx,
        ast::Strcmp,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cstr(b"b")],
    )
    .unwrap();
    let mut cmp_chk = new_chunk_with_capacity(std::slice::from_ref(&sft), 4);
    cmp_chk.append_string(0, b"a");
    cmp_chk.append_string(0, b"b");
    cmp_chk.append_string(0, b"c");
    cmp_chk.append_null(0);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &sc.clone(),
            ETInt,
            &cmp_chk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_int64(0), -1);
        assert_eq!(out.get_int64(1), 0);
        assert_eq!(out.get_int64(2), 1);
        assert!(out.is_null(3));
    }
    let mut ci_ft = sft.clone();
    ci_ft.set_collate("utf8mb4_general_ci");
    let sc_ci = new_function_base(
        &*ctx,
        ast::Strcmp,
        new_field_type(TypeUnspecified),
        vec![col(0, &ci_ft), col(1, &ci_ft)],
    )
    .unwrap();
    let mut ci_chk = new_chunk_with_capacity(&[ci_ft.clone(), ci_ft.clone()], 1);
    ci_chk.append_string(0, b"AbC ");
    ci_chk.append_string(1, b"abc");
    assert_eq!(
        sc_ci.eval_int(&*ev, &st, ci_chk.get_row(0)).unwrap(),
        Some(0)
    );
    let sc_bin = new_function_base(
        &*ctx,
        ast::Strcmp,
        new_field_type(TypeUnspecified),
        vec![col(0, &bft), col(1, &bft)],
    )
    .unwrap();
    let mut bcmp_chk = new_chunk_with_capacity(&[bft.clone(), bft.clone()], 1);
    bcmp_chk.append_bytes(0, b"a ");
    bcmp_chk.append_bytes(1, b"a");
    assert_eq!(
        sc_bin.eval_int(&*ev, &st, bcmp_chk.get_row(0)).unwrap(),
        Some(1)
    );

    // 4. TRANSLATE UTF-8 (duplicate `from` -> first wins, deletion) & binary.
    let tr = new_function_base(
        &*ctx,
        ast::Translate,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cstr("aba中".as_bytes()), cstr(b"XY")],
    )
    .unwrap();
    let mut tr_chk = new_chunk_with_capacity(std::slice::from_ref(&sft), 2);
    tr_chk.append_string(0, "a中b".as_bytes());
    tr_chk.append_null(0);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &tr.clone(),
            ETString,
            &tr_chk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), b"XY");
        assert!(out.is_null(1));
    }
    let tr_bin = new_function_base(
        &*ctx,
        ast::Translate,
        new_field_type(TypeUnspecified),
        vec![col(0, &bft), cstr(b"ab\xff"), cstr(b"12")],
    )
    .unwrap();
    assert_eq!(
        tr_bin.as_scalar_function().unwrap().function.sig.name,
        "builtinTranslateBinarySig"
    );
    let mut tr_bchk = new_chunk_with_capacity(std::slice::from_ref(&bft), 1);
    tr_bchk.append_bytes(0, b"a\xffb");
    assert_eq!(
        tr_bin
            .eval_string(&*ev, &st, tr_bchk.get_row(0))
            .unwrap()
            .as_deref(),
        Some(b"12".as_slice())
    );

    // 5. CONVERT binary -> utf8mb4 (valid & invalid), utf8mb3 (row err vs vec pass), non-const & unknown charset err.
    let conv_bad = new_function_base(
        &*ctx,
        ast::Convert,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), col(1, &sft)],
    );
    assert!(conv_bad.is_err());
    let conv_unknown = new_function_base(
        &*ctx,
        ast::Convert,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cstr(b"no_such_cs")],
    );
    assert!(conv_unknown.unwrap_err().to_string().contains("1115"));

    let conv_utf8mb3 = new_function_base(
        &*ctx,
        ast::Convert,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cstr(b"utf8mb3")],
    )
    .unwrap();
    let mut emoji_chk = new_chunk_with_capacity(std::slice::from_ref(&sft), 1);
    emoji_chk.append_string(0, "😀".as_bytes());
    // Go parity: evalString rejects 4-byte UTF-8 under utf8mb3 (1366), while vecEvalString passes through.
    assert!(
        conv_utf8mb3
            .eval_string(&*ev, &st, emoji_chk.get_row(0))
            .is_err()
    );
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(
        &*ev,
        &st,
        &mut rpn,
        true,
        &conv_utf8mb3,
        ETString,
        &emoji_chk,
        &mut out,
    )
    .unwrap();
    assert_eq!(out.get_bytes(0), "😀".as_bytes());

    let conv_bin = new_function_base(
        &*ctx,
        ast::Convert,
        new_field_type(TypeUnspecified),
        vec![col(0, &bft), cstr(b"utf8mb4")],
    )
    .unwrap();
    let mut bchk = new_chunk_with_capacity(std::slice::from_ref(&bft), 2);
    bchk.append_bytes(0, "中".as_bytes());
    bchk.append_bytes(0, &[0xff, 0xfe]);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &conv_bin.clone(),
            ETString,
            &bchk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), "中".as_bytes());
        assert!(out.is_null(1));
    }

    // 6. LOAD_FILE: unconditionally returns NULL (no filesystem access), non-vectorized, preserves Clone.
    let lf = new_function_base(
        &*ctx,
        ast::LoadFile,
        new_field_type(TypeUnspecified),
        vec![cstr(b"/etc/passwd")],
    )
    .unwrap();
    assert!(!lf.vectorized());
    assert!(
        lf.clone()
            .eval_string(&*ev, &st, Row::default())
            .unwrap()
            .is_none()
    );
    let mut one_row = new_chunk_with_capacity(std::slice::from_ref(&ift), 1);
    one_row.append_int64(0, 0);
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(&*ev, &st, &mut rpn, true, &lf, ETString, &one_row, &mut out).unwrap();
    assert!(out.is_null(0));
}

#[test]
fn r79_translate_vec_empty_chunk_does_not_panic() {
    use std::sync::Arc;
    use tidb_base::mysql::{BinaryFlag, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::new_string_datum;
    use tidb_types::etc::FieldType;
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    let mut sft = new_field_type(TypeVarString);
    sft.set_flen(64);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");
    let mut bft = new_field_type(TypeVarString);
    bft.set_flen(64);
    bft.set_charset("binary");
    bft.set_collate("binary");
    bft.add_flag(BinaryFlag);

    let col = |idx: isize, ft: &FieldType| {
        Arc::new(Expr::Column(Column {
            index: idx,
            unique_id: (idx + 1) as i64,
            ret_type: Arc::new(ft.clone()),
            ..Default::default()
        }))
    };
    let cstr = |s: &[u8], ft: &FieldType| {
        Arc::new(Expr::Constant(Constant::new(
            new_string_datum(s.to_vec()),
            ft.clone(),
        )))
    };

    // Both UTF8 and Binary TRANSLATE with non-NULL constant `from`/`to` on (1) 0-row chunk
    // and (2) non-empty chunk with empty selection slice `sel = []`.
    let utf8_tr = new_function_base(
        &*ctx,
        ast::Translate,
        new_field_type(TypeUnspecified),
        vec![col(0, &sft), cstr(b"abc", &sft), cstr(b"123", &sft)],
    )
    .unwrap();
    assert_eq!(
        utf8_tr.as_scalar_function().unwrap().function.sig.name,
        "builtinTranslateUTF8Sig"
    );

    let bin_tr = new_function_base(
        &*ctx,
        ast::Translate,
        new_field_type(TypeUnspecified),
        vec![col(0, &bft), cstr(b"abc", &bft), cstr(b"123", &bft)],
    )
    .unwrap();
    assert_eq!(
        bin_tr.as_scalar_function().unwrap().function.sig.name,
        "builtinTranslateBinarySig"
    );

    for (expr, ft) in [(utf8_tr, &sft), (bin_tr, &bft)] {
        let empty_chk = new_chunk_with_capacity(std::slice::from_ref(ft), 0);
        let mut sel_empty_chk = new_chunk_with_capacity(std::slice::from_ref(ft), 2);
        sel_empty_chk.append_bytes(0, b"abc");
        sel_empty_chk.append_bytes(0, b"xyz");
        sel_empty_chk.set_sel(Some(vec![]));

        for chk in [&empty_chk, &sel_empty_chk] {
            for vec_mode in [false, true] {
                let mut rpn = RpnState::default();
                let mut out = rt::empty_column();
                eval_expr(
                    &*ev, &st, &mut rpn, vec_mode, &expr, ETString, chk, &mut out,
                )
                .unwrap();
                assert_eq!(out.rows(), 0);
            }
        }
    }
}

#[test]
fn r80_regexp_instr_empty_string_pos_bounds_check() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETInt;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::new_string_datum;
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    let mut sft = new_field_type(TypeVarString);
    sft.set_flen(64);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");
    let ift = new_field_type(TypeLonglong);

    let expr_col = Arc::new(Expr::Column(Column {
        index: 0,
        unique_id: 1,
        ret_type: Arc::new(sft.clone()),
        ..Default::default()
    }));
    let pos_col = Arc::new(Expr::Column(Column {
        index: 1,
        unique_id: 2,
        ret_type: Arc::new(ift.clone()),
        ..Default::default()
    }));
    let pat_const = Arc::new(Expr::Constant(Constant::new(
        new_string_datum(b"^$".to_vec()),
        sft.clone(),
    )));

    let fn_3arg = new_function_base(
        &*ctx,
        ast::RegexpInStr,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&expr_col), Arc::clone(&pat_const), pos_col],
    )
    .unwrap();
    let fn_2arg = new_function_base(
        &*ctx,
        ast::RegexpInStr,
        new_field_type(TypeUnspecified),
        vec![expr_col, pat_const],
    )
    .unwrap();

    // Case 1: empty string with pos = 1 (explicit and omitted) must return 1 in both row and vec modes.
    let mut chk_pos1 = new_chunk_with_capacity(&[sft.clone(), ift.clone()], 1);
    chk_pos1.append_bytes(0, b"");
    chk_pos1.append_int64(1, 1);
    for func in [&fn_3arg, &fn_2arg] {
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(
                &*ev, &st, &mut rpn, vec_mode, func, ETInt, &chk_pos1, &mut out,
            )
            .unwrap();
            assert_eq!(out.rows(), 1);
            assert!(!out.is_null(0));
            assert_eq!(out.get_int64(0), 1, "vec_mode={vec_mode}");
        }
    }

    // Case 2: empty string with pos = 2 must return ErrRegexp 1139 in both row and vec modes.
    let mut chk_pos2 = new_chunk_with_capacity(&[sft, ift], 1);
    chk_pos2.append_bytes(0, b"");
    chk_pos2.append_int64(1, 2);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        let err = eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &fn_3arg, ETInt, &chk_pos2, &mut out,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "[expression:1139]Got error 'Index out of bounds in regular expression search' from regexp",
            "vec_mode={vec_mode}"
        );
    }
}

#[test]
fn r81_ilike_vec_const_expr_with_memorization_does_not_panic() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETInt;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    let mut sft = new_field_type(TypeVarString);
    sft.set_flen(64);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");
    let ift = new_field_type(TypeLonglong);

    let cstr = |s: &[u8]| {
        Arc::new(Expr::Constant(Constant::new(
            new_string_datum(s.to_vec()),
            sft.clone(),
        )))
    };
    let cint = |v: i64| Arc::new(Expr::Constant(Constant::new(new_int_datum(v), ift.clone())));

    // Unfolded constant expr + constant pattern (as in `PREPARE s FROM 'SELECT id, ? ILIKE ? FROM t'`).
    let ilike_match = new_function_base(
        &*ctx,
        ast::Ilike,
        new_field_type(TypeUnspecified),
        vec![cstr(b"AbC"), cstr(b"a%c"), cint(i64::from(b'\\'))],
    )
    .unwrap();
    let ilike_esc = new_function_base(
        &*ctx,
        ast::Ilike,
        new_field_type(TypeUnspecified),
        vec![cstr(b"aaaa"), cstr(b"AAAA"), cint(i64::from(b'A'))],
    )
    .unwrap();

    let mut chk = new_chunk_with_capacity(&[ift], 3);
    chk.append_int64(0, 1);
    chk.append_int64(0, 2);
    chk.append_int64(0, 3);

    for (expr, want) in [(&ilike_match, 1i64), (&ilike_esc, 0i64)] {
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(&*ev, &st, &mut rpn, vec_mode, expr, ETInt, &chk, &mut out).unwrap();
            assert_eq!(out.rows(), 3);
            for i in 0..3 {
                assert!(!out.is_null(i));
                assert_eq!(out.get_int64(i), want, "vec_mode={vec_mode} row={i}");
            }
        }
    }
}

#[test]
fn regexp_memorized_sig_and_cache_clone_reset() {
    use std::sync::Arc;
    use tidb_base::Error;
    use tidb_base::gostd::regexp::Regexp as GoRegexp;
    use tidb_expression::builtin_regexp::RegexpMemorizedSig;

    let mut sig = RegexpMemorizedSig::default();
    assert!(!sig.is_memorized_regexp_initialized());

    sig.memorize(|p| Ok(Arc::new(GoRegexp::compile(p).unwrap())), b"a+");
    assert!(sig.is_memorized_regexp_initialized());
    assert!(sig.memorized_regexp.as_ref().unwrap().is_match(b"aaa"));
    assert!(sig.memorized_err.is_none());

    sig.memorize(|_| Err(Error::plain("bad")), b"[");
    assert!(sig.is_memorized_regexp_initialized());
    assert!(sig.memorized_regexp.is_none());
    assert!(sig.memorized_err.is_some());
}

#[test]
fn r82_regexp_replace_unmatched_optional_capture_group_returns_1139() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column as ExprCol;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::new_string_datum;
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    let mut sft = new_field_type(TypeVarString);
    sft.set_flen(64);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");

    let cstr = |s: &[u8]| {
        Arc::new(Expr::Constant(Constant::new(
            new_string_datum(s.to_vec()),
            sft.clone(),
        )))
    };
    let col0 = Arc::new(Expr::Column(ExprCol {
        ret_type: Arc::new(sft.clone()),
        index: 0,
        unique_id: 1,
        ..Default::default()
    }));

    // Ruling R82 (#1141, Option A): unmatched optional/alternation capture group (`(a)?(b)` on
    // `"b"`, `(a)|(b)` on `"b"`) returns ErrRegexp(1139) matching TiKV `impl_regexp.rs:402-409`
    // instead of Go v8.5.8's `str[-1:-1]` slice-bounds panic.
    let f_opt = new_function_base(
        &*ctx,
        ast::RegexpReplace,
        new_field_type(TypeUnspecified),
        vec![col0.clone(), cstr(b"(a)?(b)"), cstr(br"\1")],
    )
    .unwrap();
    let f_alt = new_function_base(
        &*ctx,
        ast::RegexpReplace,
        new_field_type(TypeUnspecified),
        vec![col0, cstr(b"(a)|(b)"), cstr(br"\1-\2")],
    )
    .unwrap();

    let mut chk = new_chunk_with_capacity(&[sft.clone()], 1);
    chk.append_bytes(0, b"b");

    for f in [&f_opt, &f_alt] {
        // Row eval -> single ErrRegexp(1139)
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        let err = eval_expr(&*ev, &st, &mut rpn, false, f, ETString, &chk, &mut out)
            .expect_err("R82 must return 1139 instead of panicking on unmatched capture group");
        assert!(
            err.to_string().contains(
                "[expression:1139]Got error 'Substitution number is out of range' from regexp"
            ),
            "unexpected row err: {err}"
        );

        // Vec eval -> double-wrapped ErrRegexp(1139) matching Go `vecEvalString:1434`
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        let err = eval_expr(&*ev, &st, &mut rpn, true, f, ETString, &chk, &mut out)
            .expect_err("R82 vec must return 1139 instead of panicking on unmatched capture group");
        assert!(
            err.to_string()
                .contains("Substitution number is out of range"),
            "unexpected vec err: {err}"
        );
    }

    // Matched optional capture group succeeds cleanly in both row and vec modes.
    let mut chk_ok = new_chunk_with_capacity(&[sft], 1);
    chk_ok.append_bytes(0, b"ab");
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &f_opt, ETString, &chk_ok, &mut out,
        )
        .unwrap();
        assert_eq!(out.rows(), 1);
        assert_eq!(out.get_bytes(0), b"a");
    }
}

#[test]
fn regexp_replace_cache_clone_reset() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column as ExprCol;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::new_string_datum;
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    let mut sft = new_field_type(TypeVarString);
    sft.set_flen(64);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");

    let cstr = |s: &[u8]| {
        Arc::new(Expr::Constant(Constant::new(
            new_string_datum(s.to_vec()),
            sft.clone(),
        )))
    };
    let col0 = Arc::new(Expr::Column(ExprCol {
        ret_type: Arc::new(sft.clone()),
        index: 0,
        unique_id: 1,
        ..Default::default()
    }));

    let f = new_function_base(
        &*ctx,
        ast::RegexpReplace,
        new_field_type(TypeUnspecified),
        vec![col0, cstr(b"([a-z]+)([0-9]+)"), cstr(br"\2-\1")],
    )
    .unwrap();
    let cloned = Arc::new((*f).clone());

    let mut chk = new_chunk_with_capacity(&[sft], 2);
    chk.append_bytes(0, b"abc123");
    chk.append_bytes(0, b"xy9");

    for expr in [&f, &cloned] {
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(
                &*ev, &st, &mut rpn, vec_mode, expr, ETString, &chk, &mut out,
            )
            .unwrap();
            assert_eq!(out.get_bytes(0), b"123-abc");
            assert_eq!(out.get_bytes(1), b"9-xy");
        }
    }
}

/// Ruling R83 (#1143, Rule 17 regression test): Go v8.5.8 `builtinInet6AtonSig.vecEvalString`
/// (`pkg/expression/builtin_miscellaneous_vec.go:484-505`) reuses `resv6` across rows without
/// zeroing `res[0..10]` when formatting an IPv4-mapped IPv6 row (`::ffff:...`), silently leaking
/// the previous IPv6 row's high 10 bytes. Verify both row and vectorized paths return the clean
/// zero-prefixed 16-byte mapped IPv6 address `[0; 10, 0xff, 0xff, a, b, c, d]`.
#[test]
fn r83_inet6_aton_vec_does_not_leak_prev_ipv6_prefix_into_mapped_row() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column as ExprCol;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    let mut sft = new_field_type(TypeVarString);
    sft.set_flen(64);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");

    let col0 = Arc::new(Expr::Column(ExprCol {
        ret_type: Arc::new(sft.clone()),
        index: 0,
        unique_id: 1,
        ..Default::default()
    }));

    let f = new_function_base(
        &*ctx,
        ast::Inet6Aton,
        new_field_type(TypeUnspecified),
        vec![col0],
    )
    .unwrap();

    let mut chk = new_chunk_with_capacity(&[sft], 4);
    chk.append_bytes(0, b"2001:db8::1");
    chk.append_bytes(0, b"::ffff:1.2.3.4");
    chk.append_bytes(0, b"fdfe::5a55:caff:fefa:9089");
    chk.append_bytes(0, b"::ffff:0102:0304");

    let expected_mapped: [u8; 16] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 1, 2, 3, 4];
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(&*ev, &st, &mut rpn, vec_mode, &f, ETString, &chk, &mut out).unwrap();
        assert_eq!(
            out.get_bytes(0),
            &[0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
            "vec_mode={vec_mode}"
        );
        assert_eq!(
            out.get_bytes(1),
            &expected_mapped,
            "vec_mode={vec_mode}: mapped IPv6 must have clean zero prefix [0..10]"
        );
        assert_eq!(
            out.get_bytes(3),
            &expected_mapped,
            "vec_mode={vec_mode}: hex mapped IPv6 must have clean zero prefix [0..10]"
        );
    }
}

/// Verifies `MISC2a` key contracts:
/// - `INET_ATON` / `INET6_ATON` row-mode 1411 error (`"inet_aton"` / `"inet_aton6"`) vs vec-mode NULL
/// - `IS_IPV4` / `IS_IPV4_COMPAT` / `IS_IPV4_MAPPED` / `IS_IPV6` return `0` (not NULL) on NULL input
///   and `IS_IPV4` accepts leading zeros like Go's `isIPv4`
/// - `ANY_VALUE` on `VectorFloat32` is non-vectorized (`novec`) with `pb_code = 5144`.
#[test]
fn misc2a_any_value_and_inet_row_vec_parity() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column as ExprCol;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::{ETInt, ETString, ETVectorFloat32};
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;
    use tidb_types::vector::parse_vector_float32;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    let mut sft = new_field_type(TypeVarString);
    sft.set_flen(64);
    sft.set_charset("utf8mb4");
    sft.set_collate("utf8mb4_bin");
    let col0 = Arc::new(Expr::Column(ExprCol {
        ret_type: Arc::new(sft.clone()),
        index: 0,
        unique_id: 1,
        ..Default::default()
    }));

    // 1. INET_ATON & INET6_ATON: row errors with 1411, vec returns NULL.
    let mut bad_chk = new_chunk_with_capacity(&[sft.clone()], 2);
    bad_chk.append_bytes(0, b"127.0.0.1");
    bad_chk.append_bytes(0, b"bad");

    for (fn_name, et, err_fn) in [
        (ast::InetAton, ETInt, "inet_aton"),
        (ast::Inet6Aton, ETString, "inet_aton6"),
    ] {
        let f = new_function_base(
            &*ctx,
            fn_name,
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&col0)],
        )
        .unwrap();
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        let row_err = eval_expr(&*ev, &st, &mut rpn, false, &f, et, &bad_chk, &mut out)
            .unwrap_err()
            .to_string();
        assert!(
            row_err.contains("1411") && row_err.contains(err_fn),
            "{fn_name}: unexpected row err: {row_err}"
        );
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(&*ev, &st, &mut rpn, true, &f, et, &bad_chk, &mut out).unwrap();
        assert!(!out.is_null(0));
        assert!(out.is_null(1), "{fn_name}: vec mode must return NULL");
    }

    // 2. IS_IPV4 / IS_IPV6 / IS_IPV4_COMPAT / IS_IPV4_MAPPED: NULL -> 0 (not NULL); IS_IPV4 leading zeros -> 1.
    let mut ip_chk = new_chunk_with_capacity(&[sft], 3);
    ip_chk.append_null(0);
    ip_chk.append_bytes(0, b"01.02.03.04");
    ip_chk.append_bytes(0, b"::ffff:1.2.3.4");
    for (fn_name, expected) in [
        (ast::IsIPv4, [0i64, 1, 0]),
        (ast::IsIPv6, [0i64, 0, 1]),
        (ast::IsIPv4Compat, [0i64, 0, 0]),
        (ast::IsIPv4Mapped, [0i64, 0, 0]),
    ] {
        let f = new_function_base(
            &*ctx,
            fn_name,
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&col0)],
        )
        .unwrap();
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(&*ev, &st, &mut rpn, vec_mode, &f, ETInt, &ip_chk, &mut out).unwrap();
            for (i, want) in expected.iter().enumerate() {
                assert!(!out.is_null(i), "{fn_name} row {i} must not be NULL");
                assert_eq!(out.get_int64(i), *want, "{fn_name} row {i} vec={vec_mode}");
            }
        }
    }

    // 3. ANY_VALUE(VECTOR) is non-vectorized (novec) with pb_code = 5144.
    let vft = new_field_type(tidb_base::mysql::TypeTiDBVectorFloat32);
    let vcol = Arc::new(Expr::Column(ExprCol {
        ret_type: Arc::new(vft.clone()),
        index: 0,
        unique_id: 2,
        ..Default::default()
    }));
    let vf = new_function_base(
        &*ctx,
        ast::AnyValue,
        new_field_type(TypeUnspecified),
        vec![vcol],
    )
    .unwrap();
    assert!(!vf.vectorized());
    let Expr::ScalarFunction(ref sf) = *vf else {
        panic!("expected ScalarFunction");
    };
    assert_eq!(sf.function.pb_code(), 5144);
    let mut vchk = new_chunk_with_capacity(&[vft], 2);
    vchk.append_vector_float32(0, &parse_vector_float32(b"[1,2.5]").unwrap());
    vchk.append_null(0);
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(
        &*ev,
        &st,
        &mut rpn,
        true,
        &vf,
        ETVectorFloat32,
        &vchk,
        &mut out,
    )
    .unwrap();
    assert_eq!(out.get_vector_float32(0).string(), "[1,2.5]");
    assert!(out.is_null(1));
}

#[test]
fn misc2b_sleep_kill_short_circuit_and_reset() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tidb_base::contextutil::WarnHandler as _;
    use tidb_base::mysql::{TypeDouble, TypeUnspecified};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column as ExprCol;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETInt;
    use tidb_sessionctx::expropt::new_session_vars_provider;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::stmtctx::{StmtCacheKey, StmtCacheValue};
    use tidb_sessionctx::variable::expr_vars::ExprSessionVars;
    use tidb_sessionctx::variable::uservars::{UserVars, new_user_vars};
    use tidb_types::field_type::new_field_type;

    struct MockSleepVars {
        uv: Arc<UserVars>,
        killed: Arc<AtomicBool>,
        reset_on_kill: bool,
    }

    impl ExprSessionVars for MockSleepVars {
        fn prev_last_insert_id(&self) -> u64 {
            0
        }
        fn prev_affected_rows(&self) -> i64 {
            0
        }
        fn set_last_insert_id(&self, _insert_id: u64) {}
        fn user_vars(&self) -> Arc<UserVars> {
            Arc::clone(&self.uv)
        }
        fn get_system_var(&self, _name: &str) -> (String, bool) {
            (String::new(), false)
        }
        fn get_charset_info(&self) -> (String, String) {
            ("utf8mb4".to_owned(), "utf8mb4_bin".to_owned())
        }
        fn get_or_store_stmt_cache(
            &self,
            _key: StmtCacheKey,
            value: StmtCacheValue,
        ) -> StmtCacheValue {
            value
        }
        fn handle_sleep_kill(&self) -> bool {
            if self.killed.load(Ordering::SeqCst) {
                if self.reset_on_kill {
                    self.killed.store(false, Ordering::SeqCst);
                }
                return true;
            }
            false
        }
        fn get_global_sys_var(&self, name: &str) -> Result<String, tidb_base::Error> {
            Err(tidb_base::errors::new(format!(
                "MockSleepVars does not implement get_global_sys_var({name})"
            )))
        }
        fn mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>> {
            None
        }
        fn curr_insert_values(&self) -> Option<tidb_chunk::Row<'_>> {
            None
        }
        fn connection_id(&self) -> u64 {
            0
        }
        fn last_found_rows(&self) -> u64 {
            0
        }
        fn hint_resource_group_name(&self) -> String {
            String::new()
        }
        fn max_execution_time(&self) -> u64 {
            0
        }
        fn user(&self) -> Option<tidb_parser::auth::UserIdentity> {
            None
        }
        fn sequence_state(&self) -> Arc<tidb_sessionctx::variable::sequence_state::SequenceState> {
            Arc::new(tidb_sessionctx::variable::sequence_state::SequenceState::new())
        }
    }

    // 1. Vectorized SLEEP short-circuits remaining rows to 1 upon kill (`[0.0, 2.0, 2.0] -> [0, 1, 1]`),
    //    and resets the kill signal when `reset_on_kill` is true.
    let killed = Arc::new(AtomicBool::new(true));
    let vars = Arc::new(MockSleepVars {
        uv: new_user_vars(),
        killed: Arc::clone(&killed),
        reset_on_kill: true,
    });
    let ev = es::new_eval_context(vec![es::with_optional_property(vec![Arc::new(
        new_session_vars_provider(vars),
    )])]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    let rft = new_field_type(TypeDouble);
    let rcol = Arc::new(Expr::Column(ExprCol {
        ret_type: Arc::new(rft.clone()),
        index: 0,
        unique_id: 1,
        ..Default::default()
    }));
    let f = new_function_base(
        &*ctx,
        ast::Sleep,
        new_field_type(TypeUnspecified),
        vec![rcol],
    )
    .unwrap();
    let mut chk = new_chunk_with_capacity(std::slice::from_ref(&rft), 3);
    chk.append_float64(0, 0.0); // secs <= 0 returns 0 immediately without checking killer
    chk.append_float64(0, 2.0); // killed at first 10ms tick -> fills rows 1..3 with 1
    chk.append_float64(0, 2.0); // skipped by vectorized short-circuit!

    let t0 = std::time::Instant::now();
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(&*ev, &st, &mut rpn, true, &f, ETInt, &chk, &mut out).unwrap();
    assert!(
        t0.elapsed() < std::time::Duration::from_millis(500),
        "killed SLEEP must return promptly, elapsed={:?}",
        t0.elapsed()
    );
    assert_eq!(out.get_int64(0), 0);
    assert_eq!(out.get_int64(1), 1);
    assert_eq!(out.get_int64(2), 1);
    assert!(
        !killed.load(Ordering::SeqCst),
        "reset_on_kill=true must reset kill flag"
    );

    // 2. When `reset_on_kill` is false (e.g. DML / touches tables), kill flag stays set.
    let killed2 = Arc::new(AtomicBool::new(true));
    let vars2 = Arc::new(MockSleepVars {
        uv: new_user_vars(),
        killed: Arc::clone(&killed2),
        reset_on_kill: false,
    });
    let ev2 = es::new_eval_context(vec![es::with_optional_property(vec![Arc::new(
        new_session_vars_provider(vars2),
    )])]);
    let mut chk2 = new_chunk_with_capacity(&[rft], 1);
    chk2.append_float64(0, 2.0);
    let mut rpn2 = RpnState::default();
    let mut out2 = rt::empty_column();
    eval_expr(&*ev2, &st, &mut rpn2, false, &f, ETInt, &chk2, &mut out2).unwrap();
    assert_eq!(out2.get_int64(0), 1);
    assert!(
        killed2.load(Ordering::SeqCst),
        "reset_on_kill=false must keep kill flag set"
    );

    // 3. SLEEP(NaN) returns 0 with no error or warning in both row and vectorized modes,
    //    matching Go `isNull || val < 0` (false for NaN) and `doSleep`.
    let vars3 = Arc::new(MockSleepVars {
        uv: new_user_vars(),
        killed: Arc::new(AtomicBool::new(false)),
        reset_on_kill: true,
    });
    let ev3 = es::new_eval_context(vec![es::with_optional_property(vec![Arc::new(
        new_session_vars_provider(vars3),
    )])]);
    let mut chk_nan = new_chunk_with_capacity(std::slice::from_ref(&new_field_type(TypeDouble)), 1);
    chk_nan.append_float64(0, f64::NAN);
    for vec_mode in [false, true] {
        let mut rpn_nan = RpnState::default();
        let mut out_nan = rt::empty_column();
        eval_expr(
            &*ev3,
            &st,
            &mut rpn_nan,
            vec_mode,
            &f,
            ETInt,
            &chk_nan,
            &mut out_nan,
        )
        .unwrap();
        assert_eq!(out_nan.get_int64(0), 0, "vec_mode={vec_mode}");
        assert_eq!(ev3.warning_count(), 0, "vec_mode={vec_mode}");
    }

    // 4. SLEEP(+Inf) rejects with errIncorrectArgs (1210) in both row and vectorized modes.
    let mut chk_inf = new_chunk_with_capacity(std::slice::from_ref(&new_field_type(TypeDouble)), 1);
    chk_inf.append_float64(0, f64::INFINITY);
    for vec_mode in [false, true] {
        let mut rpn_inf = RpnState::default();
        let mut out_inf = rt::empty_column();
        let err = eval_expr(
            &*ev3,
            &st,
            &mut rpn_inf,
            vec_mode,
            &f,
            ETInt,
            &chk_inf,
            &mut out_inf,
        )
        .unwrap_err();
        assert_eq!(err.code(), 1210, "vec_mode={vec_mode}: {err}");
    }
}

#[test]
fn misc2b_uuid_vitess_shard_and_name_const_edge_cases() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column as ExprCol;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::{ETInt, ETString};
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();

    // 1. Known Go test vectors: VITESS_HASH(1) and TIDB_SHARD("abc") == 167.
    let vh = new_function_base(
        &*ctx,
        ast::VitessHash,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_int_datum(1),
            new_field_type(TypeLonglong),
        )))],
    )
    .unwrap();
    let mut chk0 = new_chunk_with_capacity::<tidb_parser::types::FieldType>(&[], 1);
    chk0.set_num_virtual_rows(1);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(&*ev, &st, &mut rpn, vec_mode, &vh, ETInt, &chk0, &mut out).unwrap();
        assert_eq!(out.get_uint64(0), 0x166b_40b4_4aba_4bd6);
    }

    let ts = new_function_base(
        &*ctx,
        ast::TiDBShard,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_int_datum(0),
            new_field_type(TypeLonglong),
        )))],
    )
    .unwrap();
    assert!(!ts.vectorized());
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(&*ev, &st, &mut rpn, false, &ts, ETInt, &chk0, &mut out).unwrap();
    assert_eq!(out.get_int64(0), 167);

    // 2. NAME_CONST ignores failing args[0] in BOTH row and vector modes.
    let bad_arg0 = new_function_base(
        &*ctx,
        ast::UUIDToBin,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_string_datum("not-a-uuid".to_owned()),
            new_field_type(TypeVarString),
        )))],
    )
    .unwrap();
    let nc = new_function_base(
        &*ctx,
        ast::NameConst,
        new_field_type(TypeUnspecified),
        vec![
            bad_arg0,
            Arc::new(Expr::Constant(Constant::new(
                new_int_datum(42),
                new_field_type(TypeLonglong),
            ))),
        ],
    )
    .unwrap();
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(&*ev, &st, &mut rpn, vec_mode, &nc, ETInt, &chk0, &mut out).unwrap();
        assert_eq!(out.get_int64(0), 42, "vec={vec_mode}");
    }

    // 3. UUID_TO_BIN row vs vec args[1] evaluation order matches Go:
    //    When args[0] is NULL, row mode returns NULL without evaluating failing args[1],
    //    while vector mode evaluates args[1] upfront and returns the error.
    let sft = new_field_type(TypeVarString);
    let scol = Arc::new(Expr::Column(ExprCol {
        ret_type: Arc::new(sft.clone()),
        index: 0,
        unique_id: 1,
        ..Default::default()
    }));
    let failing_flag = new_function_base(
        &*ctx,
        ast::InetAton,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_string_datum("not-an-ip".to_owned()),
            new_field_type(TypeVarString),
        )))],
    )
    .unwrap();
    let u2b = new_function_base(
        &*ctx,
        ast::UUIDToBin,
        new_field_type(TypeUnspecified),
        vec![scol, failing_flag],
    )
    .unwrap();
    let mut nchk = new_chunk_with_capacity(&[sft], 1);
    nchk.append_null(0);
    // Row mode: short-circuits on NULL args[0] -> Ok(NULL)
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(&*ev, &st, &mut rpn, false, &u2b, ETString, &nchk, &mut out).unwrap();
    assert!(out.is_null(0));
}

/// Ruling R85 (#1150, Rule 17 regression test): Go v8.5.8 `builtinPasswordSig.vecEvalString`
/// mistakenly calls `result.AppendString("")` on NULL rows instead of `result.AppendNull()`.
/// Both scalar and vectorized evaluation must return NULL for NULL input without emitting warnings,
/// while returning `""` (no warning) for empty string and `*UPPER_HEX` (+1681 warning) otherwise.
#[test]
fn r85_password_vec_null_returns_null() {
    use std::sync::Arc;
    use tidb_base::contextutil::WarnHandler as _;
    use tidb_base::errno;
    use tidb_base::mysql::{TypeUnspecified, TypeVarString};
    use tidb_base::terror::to_sql_error;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column as ExprCol;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let sft = new_field_type(TypeVarString);
    let col = Arc::new(Expr::Column(ExprCol {
        ret_type: Arc::new(sft.clone()),
        index: 0,
        unique_id: 1,
        ..Default::default()
    }));
    let expr = new_function_base(
        &*ctx,
        ast::PasswordFunc,
        new_field_type(TypeUnspecified),
        vec![col],
    )
    .unwrap();

    let mut chk = new_chunk_with_capacity(&[sft], 4);
    chk.append_null(0);
    chk.append_string(0, b"");
    chk.append_string(0, b"abc");
    chk.append_null(0);

    let st = EvalState::new();
    for vec_mode in [false, true] {
        ev.truncate_warnings(0);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &expr, ETString, &chk, &mut out,
        )
        .unwrap();
        assert!(out.is_null(0), "vec={vec_mode}: row 0 NULL must stay NULL");
        assert!(!out.is_null(1), "vec={vec_mode}: row 1 '' must be non-NULL");
        assert_eq!(out.get_bytes(1), b"", "vec={vec_mode}");
        assert!(
            !out.is_null(2),
            "vec={vec_mode}: row 2 'abc' must be non-NULL"
        );
        assert_eq!(
            out.get_bytes(2),
            b"*0D3CED9BEC10A777AEC23CCC353A8C08A633045E",
            "vec={vec_mode}"
        );
        assert!(out.is_null(3), "vec={vec_mode}: row 3 NULL must stay NULL");
        let warns = ev.truncate_warnings(0);
        assert_eq!(
            warns.len(),
            1,
            "vec={vec_mode}: only non-empty 'abc' emits 1681 warning"
        );
        assert_eq!(
            to_sql_error(&warns[0].err).code,
            errno::ErrWarnDeprecatedSyntaxNoReplacement
        );
    }
}

/// Ruling R86 (#1151, Rule 17 regression test): Go v8.5.8
/// `builtinValidatePasswordStrengthSig.vecEvalInt` omits the `len([]rune(str)) < 4` guard
/// present in scalar `evalInt`, returning `25` instead of `0` for `''` and `'abc'` when
/// `validate_password.enable = ON`. Both scalar and vectorized evaluation must return `0`.
#[test]
fn r86_validate_password_strength_vec_short_input_returns_zero() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column as ExprCol;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::types::ETInt;
    use tidb_sessionctx::expropt::{
        CurrentUserPropProvider, StaticExprSessionVars, new_session_vars_provider,
    };
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::names::{
        ValidatePasswordCheckUserName, ValidatePasswordDictionary, ValidatePasswordEnable,
        ValidatePasswordLength, ValidatePasswordMixedCaseCount, ValidatePasswordNumberCount,
        ValidatePasswordSpecialCharCount,
    };
    use tidb_types::field_type::new_field_type;

    let sv = Arc::new(
        StaticExprSessionVars::with_defaults()
            .with_global_sys_var(ValidatePasswordEnable, "ON")
            .with_global_sys_var(ValidatePasswordCheckUserName, "ON")
            .with_global_sys_var(ValidatePasswordLength, "8")
            .with_global_sys_var(ValidatePasswordMixedCaseCount, "1")
            .with_global_sys_var(ValidatePasswordNumberCount, "1")
            .with_global_sys_var(ValidatePasswordSpecialCharCount, "1")
            .with_global_sys_var(ValidatePasswordDictionary, "secret;forbidden"),
    );
    let user = UserIdentity {
        username: "alice".to_owned(),
        hostname: "localhost".to_owned(),
        auth_username: "authbob".to_owned(),
        auth_hostname: "%".to_owned(),
        current_user: false,
        ..Default::default()
    };
    let u_clone = user.clone();
    let ev = es::new_eval_context(vec![es::with_optional_property(vec![
        Arc::new(new_session_vars_provider(sv)),
        Arc::new(CurrentUserPropProvider(Arc::new(move || {
            (Some(u_clone.clone()), Vec::new())
        }))),
    ])]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);

    let sft = new_field_type(TypeVarString);
    let col = Arc::new(Expr::Column(ExprCol {
        ret_type: Arc::new(sft.clone()),
        index: 0,
        unique_id: 1,
        ..Default::default()
    }));
    let expr = new_function_base(
        &*ctx,
        ast::ValidatePasswordStrength,
        new_field_type(TypeUnspecified),
        vec![col],
    )
    .unwrap();

    let mut chk = new_chunk_with_capacity(&[sft], 11);
    chk.append_null(0);
    chk.append_string(0, b"");
    chk.append_string(0, b"abc");
    chk.append_string(0, "你好啊".as_bytes()); // 3 runes (< 4) -> 0
    chk.append_string(0, b"xxalicexx1A!"); // contains username -> 0
    chk.append_string(0, b"Ab1!"); // 4 runes (< 8) -> 25
    chk.append_string(0, b"abcdefgh"); // no upper -> 50
    chk.append_string(0, b"Ab1!SeCrEt"); // dictionary match -> 75
    chk.append_string(0, b"StrongP@ss1"); // strong -> 100
    chk.append_string(0, "Pa\u{0663}sword!".as_bytes()); // non-ASCII Unicode digit only -> 100
    chk.append_string(0, "Ää\u{0662}!€ßðþ".as_bytes()); // non-ASCII Lu/Ll/Nd/special only -> 100

    let st = EvalState::new();
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(&*ev, &st, &mut rpn, vec_mode, &expr, ETInt, &chk, &mut out).unwrap();
        assert!(out.is_null(0), "vec={vec_mode}: NULL");
        let expected = [0i64, 0, 0, 0, 25, 50, 75, 100, 100, 100];
        for (idx, &want) in expected.iter().enumerate() {
            assert_eq!(
                out.get_int64(idx + 1),
                want,
                "vec={vec_mode}: row {}",
                idx + 1
            );
        }
    }
}

/// D08.9 MISC3a unit tests: known hash vectors (MD5, SHA1/SHA, SHA2, SM3), 1305 error stubs
/// (DES_DECRYPT, DES_ENCRYPT, ENCRYPT, OLD_PASSWORD), and RANDOM_BYTES length/overflow checks.
#[test]
fn misc3a_hash_stubs_and_random_bytes() {
    use std::sync::Arc;
    use tidb_base::errno;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_base::terror::to_sql_error;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();
    let mut chk = new_chunk_with_capacity(&[new_field_type(TypeLonglong)], 1);
    chk.append_int64(0, 0);

    // 1. 1305 ErrFunctionNotExists stubs.
    for (func, expected_name) in [
        (ast::DesDecrypt, "DES_DECRYPT"),
        (ast::DesEncrypt, "DES_ENCRYPT"),
        (ast::Encrypt, "ENCRYPT"),
        (ast::OldPassword, "OLD_PASSWORD"),
    ] {
        let err = new_function_base(
            &*ctx,
            func,
            new_field_type(TypeUnspecified),
            vec![Arc::new(Expr::Constant(Constant::new(
                new_string_datum("abc".to_owned()),
                new_field_type(TypeVarString),
            )))],
        )
        .unwrap_err();
        assert_eq!(to_sql_error(&err).code, errno::ErrSpDoesNotExist);
        assert!(
            err.to_string().contains(expected_name),
            "expected {expected_name} in {err}"
        );
    }

    // 2. Known GM/T 0004-2012 SM3 vector for "abc" & MD5/SHA1/SHA2-256.
    for (func, args, want) in [
        (
            ast::MD5,
            vec![Arc::new(Expr::Constant(Constant::new(
                new_string_datum("abc".to_owned()),
                new_field_type(TypeVarString),
            )))],
            "900150983cd24fb0d6963f7d28e17f72",
        ),
        (
            ast::SHA1,
            vec![Arc::new(Expr::Constant(Constant::new(
                new_string_datum("abc".to_owned()),
                new_field_type(TypeVarString),
            )))],
            "a9993e364706816aba3e25717850c26c9cd0d89d",
        ),
        (
            ast::SHA,
            vec![Arc::new(Expr::Constant(Constant::new(
                new_string_datum("abc".to_owned()),
                new_field_type(TypeVarString),
            )))],
            "a9993e364706816aba3e25717850c26c9cd0d89d",
        ),
        (
            ast::SM3,
            vec![Arc::new(Expr::Constant(Constant::new(
                new_string_datum("abc".to_owned()),
                new_field_type(TypeVarString),
            )))],
            "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0",
        ),
        (
            ast::SHA2,
            vec![
                Arc::new(Expr::Constant(Constant::new(
                    new_string_datum("abc".to_owned()),
                    new_field_type(TypeVarString),
                ))),
                Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(256),
                    new_field_type(TypeLonglong),
                ))),
            ],
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        ),
    ] {
        let e = new_function_base(&*ctx, func, new_field_type(TypeUnspecified), args).unwrap();
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(&*ev, &st, &mut rpn, vec_mode, &e, ETString, &chk, &mut out).unwrap();
            assert_eq!(out.get_bytes(0), want.as_bytes(), "{func} vec={vec_mode}");
        }
    }

    // 3. RANDOM_BYTES valid length + overflow bounds (0, -1, 1025).
    for valid_len in [1i64, 16, 1024] {
        let e = new_function_base(
            &*ctx,
            ast::RandomBytes,
            new_field_type(TypeUnspecified),
            vec![Arc::new(Expr::Constant(Constant::new(
                new_int_datum(valid_len),
                new_field_type(TypeLonglong),
            )))],
        )
        .unwrap();
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(&*ev, &st, &mut rpn, vec_mode, &e, ETString, &chk, &mut out).unwrap();
            assert_eq!(out.get_bytes(0).len(), valid_len as usize);
        }
    }
    for bad_len in [0i64, -1, 1025] {
        let e = new_function_base(
            &*ctx,
            ast::RandomBytes,
            new_field_type(TypeUnspecified),
            vec![Arc::new(Expr::Constant(Constant::new(
                new_int_datum(bad_len),
                new_field_type(TypeLonglong),
            )))],
        )
        .unwrap();
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            let err =
                eval_expr(&*ev, &st, &mut rpn, vec_mode, &e, ETString, &chk, &mut out).unwrap_err();
            assert_eq!(
                to_sql_error(&err).code,
                errno::ErrDataOutOfRange,
                "bad_len={bad_len} vec={vec_mode}"
            );
        }
    }
}

// ---------------------------------------------------------------- D08.9 MISC3b (AES, ENCODE/DECODE, COMPRESS/UNCOMPRESS/UNCOMPRESSED_LENGTH)

/// Ruling `R87` (Constitution Art. 9.1(a), `pending-owner`):
/// `COMPRESS()` uses `flate2` C `zlib` (matching MySQL 8.0 and TiKV `impl_encryption.rs`
/// byte-for-byte) rather than Go's `compress/zlib`, and interoperates 100% with Go `UNCOMPRESS()`.
#[test]
fn r87_compress_uses_mysql_tikv_zlib_and_interoperates_with_go() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::Constant;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::context::BuildContext;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{new_bytes_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let ev = ctx.get_eval_ctx();
    let st = EvalState::new();
    let mut chk = new_chunk_with_capacity(&[new_field_type(TypeLonglong)], 1);
    chk.append_int64(0, 0);

    let decode_hex = |s: &str| -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    };

    // 1. COMPRESS('hello world') matches MySQL 8.0 & TiKV impl_encryption.rs byte-for-byte (23 bytes).
    let mysql_hello = decode_hex("0B000000789CCB48CDC9C95728CF2FCA4901001A0B045D");
    let go_hello = decode_hex("0B000000789CCA48CDC9C95728CF2FCA4901040000FFFF1A0B045D");
    let comp_expr = new_function_base(
        &*ctx,
        ast::Compress,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_string_datum("hello world".to_owned()),
            new_field_type(TypeVarString),
        )))],
    )
    .unwrap();
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &comp_expr, ETString, &chk, &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), mysql_hello.as_slice(), "vec={vec_mode}");
    }

    // 2. UNCOMPRESS decodes BOTH MySQL/TiKV C zlib output AND Go compress/zlib output identically.
    for (label, payload) in [("mysql_zlib", mysql_hello), ("go_zlib", go_hello)] {
        let uncomp_expr = new_function_base(
            &*ctx,
            ast::Uncompress,
            new_field_type(TypeUnspecified),
            vec![Arc::new(Expr::Constant(Constant::new(
                new_bytes_datum(payload),
                new_field_type(TypeVarString),
            )))],
        )
        .unwrap();
        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(
                &*ev,
                &st,
                &mut rpn,
                vec_mode,
                &uncomp_expr,
                ETString,
                &chk,
                &mut out,
            )
            .unwrap();
            assert_eq!(out.get_bytes(0), b"hello world", "{label} vec={vec_mode}");
        }
    }
}

#[test]
fn misc3b_encrypt_aes_and_crypt_helpers() {
    use tidb_expression::encrypt::aes::{
        aes_decrypt_with_cbc, aes_decrypt_with_cfb, aes_decrypt_with_ctr, aes_decrypt_with_ecb,
        aes_decrypt_with_ofb, aes_encrypt_with_cbc, aes_encrypt_with_cfb, aes_encrypt_with_ctr,
        aes_encrypt_with_ecb, aes_encrypt_with_ofb, derive_key_mysql, pkcs7_pad, pkcs7_unpad,
    };
    use tidb_expression::encrypt::crypt::{sql_decode, sql_encode};

    // DeriveKeyMySQL: empty, short, exact, and > key_size XOR folding.
    assert_eq!(derive_key_mysql(b"", 16), vec![0u8; 16]);
    let mut expected_fold = vec![0u8; 16];
    expected_fold[0] = b'a' ^ b'q';
    for (i, slot) in expected_fold.iter_mut().enumerate().skip(1) {
        *slot = b'a' + (i as u8);
    }
    assert_eq!(derive_key_mysql(b"abcdefghijklmnopq", 16), expected_fold);

    // PKCS7 pad / unpad edge cases.
    let padded = pkcs7_pad(b"abc", 16).unwrap();
    assert_eq!(padded.len(), 16);
    assert_eq!(&padded[3..], &[13u8; 13]);
    assert_eq!(pkcs7_unpad(&padded, 16).unwrap(), b"abc");
    assert!(pkcs7_unpad(b"", 16).is_err());
    assert!(pkcs7_unpad(b"short", 16).is_err());
    assert!(pkcs7_unpad(&[0u8; 16], 16).is_err());
    let mut bad_pad = padded.clone();
    bad_pad[4] = 99;
    assert!(pkcs7_unpad(&bad_pad, 16).is_err());

    // All key sizes (16, 24, 32) across ECB, CBC, OFB, CFB-128, CTR.
    let iv = b"0123456789abcdef";
    for key_len in [16usize, 24, 32] {
        let key = derive_key_mysql(b"secret-key-material", key_len);
        for msg in [
            b"".as_slice(),
            b"a",
            b"0123456789abcdef",
            b"the quick brown fox jumps over the lazy dog 12345",
        ] {
            let ct = aes_encrypt_with_ecb(msg, &key).unwrap();
            assert_eq!(aes_decrypt_with_ecb(&ct, &key).unwrap(), msg);

            let ct = aes_encrypt_with_cbc(msg, &key, iv).unwrap();
            assert_eq!(aes_decrypt_with_cbc(&ct, &key, iv).unwrap(), msg);

            let ct = aes_encrypt_with_ofb(msg, &key, iv).unwrap();
            assert_eq!(ct.len(), msg.len());
            assert_eq!(aes_decrypt_with_ofb(&ct, &key, iv).unwrap(), msg);

            let ct = aes_encrypt_with_cfb(msg, &key, iv).unwrap();
            assert_eq!(ct.len(), msg.len());
            assert_eq!(aes_decrypt_with_cfb(&ct, &key, iv).unwrap(), msg);

            let ct = aes_encrypt_with_ctr(msg, &key, iv).unwrap();
            assert_eq!(ct.len(), msg.len());
            assert_eq!(aes_decrypt_with_ctr(&ct, &key, iv).unwrap(), msg);
        }
        // CTR counter wrap: iv = [0xff; 16] wraps to [0x00; 16] on the 2nd block.
        let wrap_iv = [0xffu8; 16];
        let wrap_msg = b"0123456789abcdef0123456789abcdefX";
        let ct = aes_encrypt_with_ctr(wrap_msg, &key, &wrap_iv).unwrap();
        assert_eq!(ct.len(), wrap_msg.len());
        assert_eq!(aes_decrypt_with_ctr(&ct, &key, &wrap_iv).unwrap(), wrap_msg);
    }
    assert!(aes_encrypt_with_ecb(b"x", b"bad-key-len").is_err());
    assert!(aes_decrypt_with_ecb(b"not-multiple-16", &[0u8; 16]).is_err());

    // SQLEncode / SQLDecode: exact Go TiDB v8.5.8 golden hex + whitespace stripping in password.
    let enc = sql_encode(b"hello", b"pass").unwrap();
    assert_eq!(enc, [0x1e, 0x61, 0xde, 0x47, 0x9f]);
    assert_eq!(sql_encode(b"hello", b"p a\ts s").unwrap(), enc);
    assert_eq!(sql_decode(&enc, b"pass").unwrap(), b"hello");
    assert_eq!(sql_encode(b"", b"pass").unwrap(), b"");
    assert_eq!(sql_decode(b"", b"").unwrap(), b"");
}

#[test]
fn misc3b_aes_ecb_iv_modes_and_warnings() {
    use std::sync::Arc;
    use tidb_base::contextutil::WarnHandler;
    use tidb_base::errno;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_base::terror::to_sql_error;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::context::BuildContext;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, Constant};
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    let st = EvalState::new();
    let str_ft = new_field_type(TypeVarString);

    // 1. All 12 supported block_encryption_mode values (including mixed case) round-trip in scalar & vec.
    let all_modes = [
        ("aes-128-ecb", false),
        ("aes-192-ecb", false),
        ("aes-256-ecb", false),
        ("AES-128-CBC", true),
        ("aes-192-cbc", true),
        ("aes-256-cbc", true),
        ("aes-128-ofb", true),
        ("aes-192-ofb", true),
        ("aes-256-ofb", true),
        ("aes-128-cfb", true),
        ("aes-192-cfb", true),
        ("aes-256-cfb", true),
    ];
    let iv_const = Arc::new(Expr::Constant(Constant::new(
        new_string_datum("0123456789abcdefEXTRA_IGNORED".to_owned()),
        str_ft.clone(),
    )));
    let key_const = Arc::new(Expr::Constant(Constant::new(
        new_string_datum("mykey".to_owned()),
        str_ft.clone(),
    )));
    let plain_col = Arc::new(Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(str_ft.clone()),
        ..Column::default()
    }));
    let mut chk = new_chunk_with_capacity(std::slice::from_ref(&str_ft), 4);
    chk.append_bytes(0, b"");
    chk.append_bytes(0, b"hello world");
    chk.append_bytes(0, b"0123456789abcdef0123456789abcdef");
    chk.append_null(0);

    for (mode, needs_iv) in all_modes {
        let ctx = es::new_expr_context(vec![es::with_block_encryption_mode(mode.to_owned())]);
        let ev = ctx.get_eval_ctx();
        let mut enc_args = vec![Arc::clone(&plain_col), Arc::clone(&key_const)];
        if needs_iv {
            enc_args.push(Arc::clone(&iv_const));
        }
        let enc_expr = new_function_base(
            &*ctx,
            ast::AesEncrypt,
            new_field_type(TypeUnspecified),
            enc_args,
        )
        .unwrap();
        // Verify Clone preserves AesModeAttr.
        let enc_cloned = Arc::new((*enc_expr).clone());
        let mut dec_args = vec![enc_cloned, Arc::clone(&key_const)];
        if needs_iv {
            dec_args.push(Arc::clone(&iv_const));
        }
        let dec_expr = new_function_base(
            &*ctx,
            ast::AesDecrypt,
            new_field_type(TypeUnspecified),
            dec_args,
        )
        .unwrap();

        for vec_mode in [false, true] {
            let mut rpn = RpnState::default();
            let mut out = rt::empty_column();
            eval_expr(
                &*ev, &st, &mut rpn, vec_mode, &dec_expr, ETString, &chk, &mut out,
            )
            .unwrap();
            assert_eq!(out.get_bytes(0), b"", "{mode} row0 vec={vec_mode}");
            assert_eq!(
                out.get_bytes(1),
                b"hello world",
                "{mode} row1 vec={vec_mode}"
            );
            assert_eq!(
                out.get_bytes(2),
                b"0123456789abcdef0123456789abcdef",
                "{mode} row2 vec={vec_mode}"
            );
            assert!(out.is_null(3), "{mode} row3 vec={vec_mode}");
        }

        // 0-row chunk with constant key must succeed (no Go vec panic).
        let empty_chk = new_chunk_with_capacity(std::slice::from_ref(&str_ft), 0);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, true, &enc_expr, ETString, &empty_chk, &mut out,
        )
        .unwrap();
        assert_eq!(out.rows(), 0);
    }

    // 2. ECB mode with 3rd arg: emits warning 1618 (IV ignored) and NEVER evaluates args[2].
    let ecb_ctx = es::new_expr_context(vec![es::with_block_encryption_mode(
        "aes-128-ecb".to_owned(),
    )]);
    // Use an erroring 3rd arg (RANDOM_BYTES(0) overflows at eval time) to prove args[2] is never evaluated!
    let bad_arg2 = new_function_base(
        &*ecb_ctx,
        ast::RandomBytes,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_int_datum(0),
            new_field_type(TypeLonglong),
        )))],
    )
    .unwrap();
    let ecb_3arg = new_function_base(
        &*ecb_ctx,
        ast::AesEncrypt,
        new_field_type(TypeUnspecified),
        vec![
            Arc::clone(&plain_col),
            Arc::clone(&key_const),
            Arc::clone(&bad_arg2),
        ],
    )
    .unwrap();
    for vec_mode in [false, true] {
        let ev = es::new_eval_context(vec![]);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &ecb_3arg, ETString, &chk, &mut out,
        )
        .unwrap();
        assert!(!out.is_null(0) && !out.is_null(1) && !out.is_null(2) && out.is_null(3));
        // 3 non-NULL rows => 3 WarnOptionIgnored (1618) warnings.
        let warns = ev.copy_warnings(Vec::new());
        assert_eq!(warns.len(), 3, "vec={vec_mode}");
        for w in warns {
            assert_eq!(to_sql_error(&w.err).code, errno::WarnOptionIgnored);
        }
    }

    // 3. Error cases: unsupported mode, missing IV in CBC mode, short IV error (1210).
    let bad_mode_ctx = es::new_expr_context(vec![es::with_block_encryption_mode(
        "aes-999-ecb".to_owned(),
    )]);
    assert!(
        new_function_base(
            &*bad_mode_ctx,
            ast::AesEncrypt,
            new_field_type(TypeUnspecified),
            vec![Arc::clone(&plain_col), Arc::clone(&key_const)],
        )
        .is_err()
    );

    let cbc_ctx = es::new_expr_context(vec![es::with_block_encryption_mode(
        "aes-128-cbc".to_owned(),
    )]);
    let err = new_function_base(
        &*cbc_ctx,
        ast::AesEncrypt,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&plain_col), Arc::clone(&key_const)],
    )
    .unwrap_err();
    assert_eq!(
        to_sql_error(&err).code,
        errno::ErrWrongParamcountToNativeFct
    );

    let short_iv = Arc::new(Expr::Constant(Constant::new(
        new_string_datum("short".to_owned()),
        str_ft.clone(),
    )));
    let short_iv_expr = new_function_base(
        &*cbc_ctx,
        ast::AesEncrypt,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&plain_col), Arc::clone(&key_const), short_iv],
    )
    .unwrap();
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        let err = eval_expr(
            &*cbc_ctx.get_eval_ctx(),
            &st,
            &mut rpn,
            vec_mode,
            &short_iv_expr,
            ETString,
            &chk,
            &mut out,
        )
        .unwrap_err();
        assert_eq!(to_sql_error(&err).code, errno::ErrWrongArguments);
    }

    // 4. Post-cast Flen on non-string args[0] (TINYINT 4 -> 20, DOUBLE 22 -> 370).
    let tiny_col = Arc::new(Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(new_field_type(tidb_base::mysql::TypeTiny)),
        ..Column::default()
    }));
    let dbl_col = Arc::new(Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(new_field_type(tidb_base::mysql::TypeDouble)),
        ..Column::default()
    }));
    let enc_tiny = new_function_base(
        &*ecb_ctx,
        ast::AesEncrypt,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&tiny_col), Arc::clone(&key_const)],
    )
    .unwrap();
    assert_eq!(enc_tiny.get_type(&*ecb_ctx.get_eval_ctx()).get_flen(), 32);
    let enc_dbl = new_function_base(
        &*ecb_ctx,
        ast::AesEncrypt,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&dbl_col), Arc::clone(&key_const)],
    )
    .unwrap();
    assert_eq!(enc_dbl.get_type(&*ecb_ctx.get_eval_ctx()).get_flen(), 384);
    let dec_dbl = new_function_base(
        &*ecb_ctx,
        ast::AesDecrypt,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&dbl_col), Arc::clone(&key_const)],
    )
    .unwrap();
    assert_eq!(dec_dbl.get_type(&*ecb_ctx.get_eval_ctx()).get_flen(), 370);
    let comp_dbl = new_function_base(
        &*ecb_ctx,
        ast::Compress,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&dbl_col)],
    )
    .unwrap();
    assert_eq!(comp_dbl.get_type(&*ecb_ctx.get_eval_ctx()).get_flen(), 383);
}

#[test]
fn misc3b_compress_uncompress_uncompressed_length_and_mem_tracker() {
    use std::sync::Arc;
    use tidb_base::contextutil::WarnHandler;
    use tidb_base::errno;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_base::terror::to_sql_error;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::context::BuildContext;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, Constant};
    use tidb_memory::action::PanicOnExceed;
    use tidb_memory::sqlkiller::SqlKiller;
    use tidb_memory::tracker::new_tracker;
    use tidb_parser::types::{ETInt, ETString};
    use tidb_sessionctx::exprctx::OptPropSessionVars;
    use tidb_sessionctx::expropt::{StaticExprSessionVars, new_session_vars_provider};
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::new_bytes_datum;
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let st = EvalState::new();
    let str_ft = new_field_type(TypeVarString);

    // 1. Trailing-space Adler-32 (b"aa]" has s1=0x0120 => last byte 0x20 == ' ') appends '.'.
    let space_input = b"aa]";
    let comp_expr = new_function_base(
        &*ctx,
        ast::Compress,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_bytes_datum(space_input.to_vec()),
            str_ft.clone(),
        )))],
    )
    .unwrap();
    let mut chk1 = new_chunk_with_capacity(&[new_field_type(TypeLonglong)], 1);
    chk1.append_int64(0, 0);
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(
        &*ctx.get_eval_ctx(),
        &st,
        &mut rpn,
        false,
        &comp_expr,
        ETString,
        &chk1,
        &mut out,
    )
    .unwrap();
    let compressed = out.get_bytes(0).to_vec();
    assert_eq!(
        compressed.last(),
        Some(&b'.'),
        "must append '.' when zlib ends in 0x20"
    );
    assert_eq!(compressed[compressed.len() - 2], b' ');

    // Round-trip UNCOMPRESS and UNCOMPRESSED_LENGTH on the '.'-suffixed payload.
    let uncomp_space = new_function_base(
        &*ctx,
        ast::Uncompress,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_bytes_datum(compressed.clone()),
            str_ft.clone(),
        )))],
    )
    .unwrap();
    assert!(
        uncomp_space
            .as_scalar_function()
            .unwrap()
            .function
            .required_optional_eval_props()
            .contains(OptPropSessionVars)
    );
    let ulen_space = new_function_base(
        &*ctx,
        ast::UncompressedLength,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_bytes_datum(compressed.clone()),
            str_ft.clone(),
        )))],
    )
    .unwrap();
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ctx.get_eval_ctx(),
            &st,
            &mut rpn,
            vec_mode,
            &uncomp_space,
            ETString,
            &chk1,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), space_input, "vec={vec_mode}");

        let mut out_len = rt::empty_column();
        eval_expr(
            &*ctx.get_eval_ctx(),
            &st,
            &mut rpn,
            vec_mode,
            &ulen_space,
            ETInt,
            &chk1,
            &mut out_len,
        )
        .unwrap();
        assert_eq!(out_len.get_int64(0), 3, "vec={vec_mode}");
    }

    // 2. UNCOMPRESS MemTracker accounting, release on exit, quota error propagation, and
    //    eager RFC 1950 header check before tracker.consume (invalid header with huge length
    //    produces errZlibZData warning rather than OOM).
    let tracker = new_tracker(100, 1024);
    let sv = StaticExprSessionVars::with_defaults().with_mem_tracker(Arc::clone(&tracker));
    let ev_with_tracker = es::new_eval_context(vec![es::with_optional_property(vec![Arc::new(
        new_session_vars_provider(Arc::new(sv)),
    )])]);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev_with_tracker,
            &st,
            &mut rpn,
            vec_mode,
            &uncomp_space,
            ETString,
            &chk1,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), space_input);
        assert_eq!(
            tracker.bytes_consumed(),
            0,
            "tracker must release after inflate"
        );
        assert!(
            tracker.max_consumed() >= 3,
            "tracker must record declared_length"
        );
    }

    // Valid zlib header with declaredLength exceeding hard quota (500B > 64B) MUST propagate
    // ErrMemExceedThreshold rather than swallowing it as an errZlibZData warning, and MUST
    // release the consumed bytes.
    let mut big_decl = compressed.clone();
    big_decl[0..4].copy_from_slice(&500u32.to_le_bytes());
    let uncomp_big = new_function_base(
        &*ctx,
        ast::Uncompress,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_bytes_datum(big_decl),
            str_ft.clone(),
        )))],
    )
    .unwrap();
    for vec_mode in [false, true] {
        let tight = new_tracker(102, 64);
        tight.set_action_on_exceed(Some(PanicOnExceed::new(
            Some(Arc::new(SqlKiller::default())),
            0,
        )));
        let sv = StaticExprSessionVars::with_defaults().with_mem_tracker(Arc::clone(&tight));
        let ev = es::new_eval_context(vec![es::with_optional_property(vec![Arc::new(
            new_session_vars_provider(Arc::new(sv)),
        )])]);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        let err = eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &uncomp_big,
            ETString,
            &chk1,
            &mut out,
        )
        .unwrap_err();
        assert_eq!(
            to_sql_error(&err).code,
            errno::ErrMemoryExceedForQuery,
            "vec={vec_mode}: {err}"
        );
        assert_eq!(tight.bytes_consumed(), 0, "must release on quota error");
    }

    // Invalid zlib header with declaredLength = 0x34333231 (~875 MB >> 1024B quota) must fail
    // header validation BEFORE tracker.consume -> returns NULL + warning 1259, NOT Err!
    let col0 = Arc::new(Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(str_ft.clone()),
        ..Column::default()
    }));
    let uncomp_col = new_function_base(
        &*ctx,
        ast::Uncompress,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col0)],
    )
    .unwrap();
    let ulen_col = new_function_base(
        &*ctx,
        ast::UncompressedLength,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col0)],
    )
    .unwrap();

    // Build chunk with: empty, 1..4 bytes, invalid zlib with huge header, oversized bomb (ZBuf 1258), NULL.
    let mut bomb = compressed.clone();
    bomb[0..4].copy_from_slice(&1u32.to_le_bytes()); // declaredLength=1 < actual 3
    let mut chk = new_chunk_with_capacity(std::slice::from_ref(&str_ft), 5);
    chk.append_bytes(0, b"");
    chk.append_bytes(0, b"1234");
    chk.append_bytes(0, b"12345");
    chk.append_bytes(0, &bomb);
    chk.append_null(0);

    for vec_mode in [false, true] {
        let t = new_tracker(101, 1024);
        t.set_action_on_exceed(Some(PanicOnExceed::new(
            Some(Arc::new(SqlKiller::default())),
            0,
        )));
        let sv = StaticExprSessionVars::with_defaults().with_mem_tracker(Arc::clone(&t));
        let ev = es::new_eval_context(vec![es::with_optional_property(vec![Arc::new(
            new_session_vars_provider(Arc::new(sv)),
        )])]);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut rpn,
            vec_mode,
            &uncomp_col,
            ETString,
            &chk,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.get_bytes(0), b"");
        assert!(out.is_null(1));
        assert!(out.is_null(2));
        assert!(out.is_null(3));
        assert!(out.is_null(4));
        assert_eq!(t.bytes_consumed(), 0);
        let codes: Vec<u16> = ev
            .copy_warnings(Vec::new())
            .into_iter()
            .map(|w| to_sql_error(&w.err).code)
            .collect();
        assert_eq!(
            codes,
            vec![errno::ErrZlibZData, errno::ErrZlibZData, errno::ErrZlibZBuf],
            "vec={vec_mode}"
        );

        let ev2 = es::new_eval_context(vec![]);
        let mut out_len = rt::empty_column();
        eval_expr(
            &*ev2,
            &st,
            &mut rpn,
            vec_mode,
            &ulen_col,
            ETInt,
            &chk,
            &mut out_len,
        )
        .unwrap();
        assert_eq!(out_len.get_int64(0), 0);
        assert!(!out_len.is_null(1) && out_len.get_int64(1) == 0);
        assert_eq!(
            out_len.get_int64(2),
            i64::from(u32::from_le_bytes(*b"1234"))
        );
        assert_eq!(out_len.get_int64(3), 1);
        assert!(out_len.is_null(4));
        let w2: Vec<u16> = ev2
            .copy_warnings(Vec::new())
            .into_iter()
            .map(|w| to_sql_error(&w.err).code)
            .collect();
        assert_eq!(w2, vec![errno::ErrZlibZData], "vec={vec_mode}");
    }
}

#[test]
fn misc3b_uncompress_rejects_truncated_zlib_streams() {
    use std::sync::Arc;
    use tidb_base::contextutil::WarnHandler;
    use tidb_base::errno;
    use tidb_base::mysql::{TypeUnspecified, TypeVarString};
    use tidb_base::terror::to_sql_error;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::Column;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let str_ft = new_field_type(TypeVarString);
    let col = Arc::new(Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(str_ft.clone()),
        ..Column::default()
    }));
    let uncomp = new_function_base(
        &*ctx,
        ast::Uncompress,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col)],
    )
    .unwrap();

    let comp = new_function_base(
        &*ctx,
        ast::Compress,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&col)],
    )
    .unwrap();
    let plaintext = b"hello world hello world hello world";
    let mut chk0 = new_chunk_with_capacity(std::slice::from_ref(&str_ft), 1);
    chk0.append_bytes(0, plaintext);
    let mut full_col = rt::empty_column();
    eval_expr(
        &*es::new_eval_context(vec![]),
        &EvalState::default(),
        &mut RpnState::default(),
        false,
        &comp,
        ETString,
        &chk0,
        &mut full_col,
    )
    .unwrap();
    let full_payload = full_col.get_bytes(0).to_vec();
    // Case 1: missing last 3 bytes of Adler-32 trailer.
    let trunc_trailer = full_payload[..full_payload.len() - 3].to_vec();
    // Case 2: first 10 bytes (truncated mid-DEFLATE stream).
    let trunc_mid = full_payload[..10].to_vec();
    // Case 3: only 4-byte header + 2-byte zlib header (0 deflate bytes).
    let trunc_header_only = full_payload[..6].to_vec();
    // Case 4: valid payload followed by trailing garbage bytes (matches Go zlib.NewReader).
    let mut with_trailing = full_payload.clone();
    with_trailing.extend_from_slice(b"junk");

    let mut chk = new_chunk_with_capacity(&[str_ft], 5);
    chk.append_bytes(0, &full_payload);
    chk.append_bytes(0, &trunc_trailer);
    chk.append_bytes(0, &trunc_mid);
    chk.append_bytes(0, &trunc_header_only);
    chk.append_bytes(0, &with_trailing);

    let st = EvalState::default();
    for vec_mode in [false, true] {
        let ev = es::new_eval_context(vec![]);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &uncomp, ETString, &chk, &mut out,
        )
        .unwrap();
        assert!(
            !out.is_null(0),
            "full payload should succeed (vec={vec_mode})"
        );
        assert_eq!(out.get_bytes(0), b"hello world hello world hello world");
        assert!(
            out.is_null(1),
            "truncated Adler-32 trailer must return NULL (vec={vec_mode}), got {:?}",
            String::from_utf8_lossy(out.get_bytes(1))
        );
        assert!(
            out.is_null(2),
            "truncated mid-DEFLATE stream must return NULL (vec={vec_mode}), got {:?}",
            String::from_utf8_lossy(out.get_bytes(2))
        );
        assert!(
            out.is_null(3),
            "header-only zlib stream must return NULL (vec={vec_mode}), got {:?}",
            String::from_utf8_lossy(out.get_bytes(3))
        );
        assert!(
            !out.is_null(4),
            "valid zlib stream with trailing bytes should succeed (vec={vec_mode})"
        );
        assert_eq!(out.get_bytes(4), b"hello world hello world hello world");
        let codes: Vec<u16> = ev
            .copy_warnings(Vec::new())
            .into_iter()
            .map(|w| to_sql_error(&w.err).code)
            .collect();
        assert_eq!(
            codes,
            vec![
                errno::ErrZlibZData,
                errno::ErrZlibZData,
                errno::ErrZlibZData
            ],
            "expected three 1259 warnings (vec={vec_mode})"
        );
    }

    // Multi-chunk (>4096 byte) inflate round-trip and truncated trailer rejection.
    let big_plain = vec![b'x'; 10_000];
    let mut chk_big_in = new_chunk_with_capacity(&[new_field_type(TypeVarString)], 1);
    chk_big_in.append_bytes(0, &big_plain);
    let mut big_comp_col = rt::empty_column();
    eval_expr(
        &*es::new_eval_context(vec![]),
        &st,
        &mut RpnState::default(),
        false,
        &comp,
        ETString,
        &chk_big_in,
        &mut big_comp_col,
    )
    .unwrap();
    let big_comp = big_comp_col.get_bytes(0).to_vec();
    let big_trunc = big_comp[..big_comp.len() - 1].to_vec();
    let mut chk_big = new_chunk_with_capacity(&[new_field_type(TypeVarString)], 2);
    chk_big.append_bytes(0, &big_comp);
    chk_big.append_bytes(0, &big_trunc);
    for vec_mode in [false, true] {
        let ev = es::new_eval_context(vec![]);
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &uncomp, ETString, &chk_big, &mut out,
        )
        .unwrap();
        assert!(!out.is_null(0));
        assert_eq!(out.get_bytes(0), big_plain.as_slice());
        assert!(out.is_null(1), "1-byte truncated Adler-32 must be NULL");
        let codes: Vec<u16> = ev
            .copy_warnings(Vec::new())
            .into_iter()
            .map(|w| to_sql_error(&w.err).code)
            .collect();
        assert_eq!(codes, vec![errno::ErrZlibZData], "vec={vec_mode}");
    }
}

#[test]
fn misc4_in_json_and_vector_row_and_vec() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeJSON, TypeTiDBVectorFloat32, TypeUnspecified};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{BuildContext, Column, Constant, EvalState, Expr, eval_expr};
    use tidb_parser::types::ETInt;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::Datum;
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let st = EvalState::new();
    let json_ft = new_field_type(TypeJSON);
    let vec_ft = new_field_type(TypeTiDBVectorFloat32);

    // IN(JSON): pb_code = 4007, vectorized = true; numeric equality 1 == 1.0, key order invariance, NULL handling.
    let c0 = Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(json_ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let c1 = Expr::Column(Column {
        index: 1,
        ret_type: Arc::new(json_ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let mut j_datum = Datum::default();
    j_datum.set_mysql_json(tidb_types::json::parse_binary_json_from_string(b"\"abc\"").unwrap());
    let j_abc = Expr::Constant(Constant::new(j_datum, json_ft.clone())).into_ref();
    let expr_j = new_function_base(
        &*ctx,
        ast_funcs::In,
        new_field_type(TypeUnspecified),
        vec![c0, c1, j_abc],
    )
    .unwrap();
    assert!(expr_j.vectorized());
    if let Expr::ScalarFunction(sf) = &*expr_j {
        assert_eq!(sf.function.sig.name, "builtinInJSONSig");
        assert_eq!(sf.function.pb_code(), 4007);
    } else {
        panic!("expected ScalarFunction");
    }

    let mut chk = new_chunk_with_capacity(&[json_ft.clone(), json_ft.clone()], 4);
    chk.append_json(
        0,
        &tidb_types::json::parse_binary_json_from_string(b"1").unwrap(),
    );
    chk.append_json(
        1,
        &tidb_types::json::parse_binary_json_from_string(b"1.0").unwrap(),
    );
    chk.append_json(
        0,
        &tidb_types::json::parse_binary_json_from_string(b"{\"a\":1,\"b\":2}").unwrap(),
    );
    chk.append_json(
        1,
        &tidb_types::json::parse_binary_json_from_string(b"{\"b\":2,\"a\":1}").unwrap(),
    );
    chk.append_json(
        0,
        &tidb_types::json::parse_binary_json_from_string(b"\"xyz\"").unwrap(),
    );
    chk.append_null(1);
    chk.append_null(0);
    chk.append_json(
        1,
        &tidb_types::json::parse_binary_json_from_string(b"1").unwrap(),
    );

    let ev = ctx.get_eval_ctx();
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &expr_j, ETInt, &chk, &mut out,
        )
        .unwrap();
        assert_eq!((out.is_null(0), out.get_int64(0)), (false, 1));
        assert_eq!((out.is_null(1), out.get_int64(1)), (false, 1));
        assert!(out.is_null(2));
        assert!(out.is_null(3));
    }

    // IN(VECTOR): pb_code = 0, novec.
    let v0 = Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(vec_ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let v1 = Expr::Column(Column {
        index: 1,
        ret_type: Arc::new(vec_ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let expr_v = new_function_base(
        &*ctx,
        ast_funcs::In,
        new_field_type(TypeUnspecified),
        vec![v0, v1],
    )
    .unwrap();
    assert!(!expr_v.vectorized());
    if let Expr::ScalarFunction(sf) = &*expr_v {
        assert_eq!(sf.function.sig.name, "builtinInVectorFloat32Sig");
        assert_eq!(sf.function.pb_code(), 0);
    }
    let mut vchk = new_chunk_with_capacity(&[vec_ft.clone(), vec_ft.clone()], 3);
    vchk.append_vector_float32(
        0,
        &tidb_types::vector::parse_vector_float32(b"[1,2]").unwrap(),
    );
    vchk.append_vector_float32(
        1,
        &tidb_types::vector::parse_vector_float32(b"[1,2]").unwrap(),
    );
    vchk.append_vector_float32(
        0,
        &tidb_types::vector::parse_vector_float32(b"[1,3]").unwrap(),
    );
    vchk.append_vector_float32(
        1,
        &tidb_types::vector::parse_vector_float32(b"[1,2]").unwrap(),
    );
    vchk.append_vector_float32(
        0,
        &tidb_types::vector::parse_vector_float32(b"[1,3]").unwrap(),
    );
    vchk.append_null(1);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &expr_v, ETInt, &vchk, &mut out,
        )
        .unwrap();
        assert_eq!((out.is_null(0), out.get_int64(0)), (false, 1));
        assert_eq!((out.is_null(1), out.get_int64(1)), (false, 0));
        assert!(out.is_null(2));
    }
}

#[test]
fn misc4_bit_count_overflow_and_swar_parity() {
    use std::sync::Arc;
    use tidb_base::mysql::{ModeStrictTransTables, TypeUnspecified, TypeVarchar};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, EvalState, Expr, eval_expr};
    use tidb_parser::types::ETInt;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;

    // Verify bit_count matches Go's SWAR formula across signed/unsigned edge values.
    fn go_swar(mut value: i64) -> i64 {
        value = value.wrapping_sub((value >> 1) & 0x5555_5555_5555_5555);
        value = (value & 0x3333_3333_3333_3333).wrapping_add((value >> 2) & 0x3333_3333_3333_3333);
        value = (value & 0x0f0f_0f0f_0f0f_0f0f).wrapping_add((value >> 4) & 0x0f0f_0f0f_0f0f_0f0f);
        value = value.wrapping_add(value >> 8);
        value = value.wrapping_add(value >> 16);
        value = value.wrapping_add(value >> 32);
        value & 0x7f
    }
    for v in [
        0i64,
        1,
        -1,
        29,
        i64::MIN,
        i64::MAX,
        0x5555_5555_5555_5555,
        -0x5555_5555_5555_5556,
    ] {
        assert_eq!(
            tidb_expression::builtin_other::bit_count(v),
            go_swar(v),
            "value={v:#x}"
        );
    }

    // Strict mode: CAST('999999999999999999999999' AS SIGNED) returns ErrOverflow -> BIT_COUNT returns 64
    // in both row and vectorized modes.
    let ev = es::new_eval_context(vec![
        es::with_sql_mode(ModeStrictTransTables),
        es::with_err_level_map(Default::default()),
    ]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();
    let str_ft = new_field_type(TypeVarchar);
    let col0 = Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(str_ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let expr = new_function_base(
        &*ctx,
        ast_funcs::BitCount,
        new_field_type(TypeUnspecified),
        vec![col0],
    )
    .unwrap();
    assert!(expr.vectorized());
    assert_eq!(expr.get_type(&*ev).get_flen(), 2);

    let mut chk = new_chunk_with_capacity(&[str_ft], 4);
    chk.append_string(0, b"29");
    chk.append_string(0, b"999999999999999999999999");
    chk.append_null(0);
    chk.append_string(0, b"-1");

    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(&*ev, &st, &mut rpn, vec_mode, &expr, ETInt, &chk, &mut out).unwrap();
        assert_eq!((out.is_null(0), out.get_int64(0)), (false, 4));
        assert_eq!((out.is_null(1), out.get_int64(1)), (false, 64));
        assert!(out.is_null(2));
        assert_eq!((out.is_null(3), out.get_int64(3)), (false, 64));
    }
}

#[test]
fn misc4_get_param_values_and_errors() {
    use std::sync::Arc;
    use tidb_base::mysql::{MaxFieldVarCharLength, TypeLonglong, TypeUnspecified};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, EvalState, Expr, eval_expr};
    use tidb_parser::types::ETString;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{Datum, new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    let params = vec![
        new_int_datum(-7),
        new_string_datum(b"abc".to_vec()),
        Datum::default(), // KindNull -> ""
    ];
    let ev = es::new_eval_context(vec![es::with_param_list(&params)]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();
    let int_ft = new_field_type(TypeLonglong);
    let col0 = Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(int_ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let expr = new_function_base(
        &*ctx,
        ast_funcs::GetParam,
        new_field_type(TypeUnspecified),
        vec![col0],
    )
    .unwrap();
    assert!(expr.vectorized());
    assert_eq!(expr.get_type(&*ev).get_flen(), MaxFieldVarCharLength);

    let mut chk = new_chunk_with_capacity(std::slice::from_ref(&int_ft), 4);
    chk.append_int64(0, 0);
    chk.append_int64(0, 1);
    chk.append_int64(0, 2);
    chk.append_null(0);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        eval_expr(
            &*ev, &st, &mut rpn, vec_mode, &expr, ETString, &chk, &mut out,
        )
        .unwrap();
        assert_eq!(out.get_string(0), b"-7");
        assert_eq!(out.get_string(1), b"abc");
        assert_eq!(out.get_string(2), b"");
        assert!(out.is_null(3));
    }

    let mut chk_oob = new_chunk_with_capacity(&[int_ft], 1);
    chk_oob.append_int64(0, 9);
    for vec_mode in [false, true] {
        let mut rpn = RpnState::default();
        let mut out = rt::empty_column();
        assert!(
            eval_expr(
                &*ev, &st, &mut rpn, vec_mode, &expr, ETString, &chk_oob, &mut out
            )
            .is_err()
        );
    }
}

#[test]
fn misc4_values_and_grouping_direct_vec() {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, UnsignedFlag};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs;
    use tidb_expression::builtin_grouping::{
        GROUPING_MODE_BIT_AND, GROUPING_MODE_NUMERIC_CMP, GROUPING_MODE_NUMERIC_SET,
        grouping_vec_eval_int,
    };
    use tidb_expression::builtin_other::new_values_func;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::scalar_function::{new_function, new_function_with_init};
    use tidb_expression::{Column, EvalState, Expr, eval_expr};
    use tidb_parser::types::ETInt;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::etc::FieldType;
    use tidb_types::field_type::new_field_type;

    // 1. VALUES() requires OptPropSessionVars, novec, reads CurrInsertValues or returns NULL when empty.
    let int_ft = new_field_type(TypeLonglong);
    let mut curr_chk = new_chunk_with_capacity(std::slice::from_ref(&int_ft), 1);
    curr_chk.append_int64(0, 42);
    let sv = tidb_sessionctx::expropt::StaticExprSessionVars::with_defaults()
        .with_curr_insert_values(tidb_chunk::RowHandle::new(Arc::new(curr_chk), 0));
    let ev = es::new_eval_context(vec![es::with_optional_property(vec![Arc::new(
        tidb_sessionctx::expropt::new_session_vars_provider(Arc::new(sv)),
    )])]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();
    let sf = new_values_func(&*ctx, 0, int_ft.clone()).unwrap();
    assert_eq!(
        sf.function.required_optional_eval_props(),
        tidb_sessionctx::exprctx::OptPropSessionVars.as_prop_key_set()
    );
    let expr = Expr::ScalarFunction(sf).into_ref();
    assert!(!expr.vectorized());
    let mut in_chk = new_chunk_with_capacity::<FieldType>(&[], 2);
    in_chk.set_num_virtual_rows(2);
    let mut out = rt::empty_column();
    eval_expr(
        &*ev,
        &st,
        &mut RpnState::default(),
        false,
        &expr,
        ETInt,
        &in_chk,
        &mut out,
    )
    .unwrap();
    assert_eq!(out.get_int64(0), 42);
    assert_eq!(out.get_int64(1), 42);

    // 2. GROUPING: default_scalar_function_check rejects uninitialized NewFunction;
    //    ReHashCode distinguishes mode & marks; direct grouping_vec_eval_int covers all 3 modes.
    let uint_ft = tidb_types::field_type_builder::new_field_type_builder()
        .set_type(TypeLonglong)
        .set_flag(UnsignedFlag)
        .build_p();
    let c0 = Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(uint_ft.clone()),
        ..Column::default()
    })
    .into_ref();
    let err = new_function(
        &*ctx,
        ast_funcs::Grouping,
        new_field_type(TypeUnspecified),
        vec![Arc::clone(&c0)],
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("grouping meta data hasn't been initialized"),
        "unexpected error: {err}"
    );

    let base_expr = new_function_with_init(
        &*ctx,
        ast_funcs::Grouping,
        new_field_type(TypeUnspecified),
        None,
        vec![c0],
    )
    .unwrap();
    let Expr::ScalarFunction(mut sf1) = (*base_expr).clone() else {
        panic!("expected ScalarFunction");
    };
    let mut sf2 = sf1.clone();
    sf1.function
        .set_grouping_metadata(
            GROUPING_MODE_BIT_AND,
            vec![BTreeSet::from([2u64]), BTreeSet::from([1u64])],
        )
        .unwrap();
    sf2.function
        .set_grouping_metadata(
            GROUPING_MODE_NUMERIC_CMP,
            vec![BTreeSet::from([2u64]), BTreeSet::from([1u64])],
        )
        .unwrap();
    assert_ne!(sf1.hash_code(), sf2.hash_code());

    let mut gchk = new_chunk_with_capacity(&[uint_ft], 4);
    for gid in [0u64, 1, 2, 3] {
        gchk.append_uint64(0, gid);
    }
    let mut gcol = rt::empty_column();
    grouping_vec_eval_int(&sf1.function, &*ev, &st, &gchk, &mut gcol).unwrap();
    assert_eq!(
        (0..4).map(|i| gcol.get_int64(i)).collect::<Vec<_>>(),
        vec![3, 2, 1, 0]
    );
    grouping_vec_eval_int(&sf2.function, &*ev, &st, &gchk, &mut gcol).unwrap();
    assert_eq!(
        (0..4).map(|i| gcol.get_int64(i)).collect::<Vec<_>>(),
        vec![3, 3, 2, 0]
    );

    let mut sf3 = sf1.clone();
    sf3.function
        .set_grouping_metadata(
            GROUPING_MODE_NUMERIC_SET,
            vec![BTreeSet::from([1u64, 3]), BTreeSet::from([2, 3])],
        )
        .unwrap();
    grouping_vec_eval_int(&sf3.function, &*ev, &st, &gchk, &mut gcol).unwrap();
    assert_eq!(
        (0..4).map(|i| gcol.get_int64(i)).collect::<Vec<_>>(),
        vec![3, 1, 2, 0]
    );
}

#[test]
fn misc5a_sql_digest_text_retriever_mock_and_batch_paths() {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use tidb_expression::util::SQLDigestTextRetriever;
    use tidb_sessionctx::expropt::SQLExecutor;

    // 1. Mock local + global retrieval (`run_mock_query`, `retrieve_local`, `retrieve_global`).
    let mut r = SQLDigestTextRetriever::new();
    r.mock_local_data = Some(HashMap::from([
        ("d1".to_owned(), "select ?".to_owned()),
        ("d2".to_owned(), "select ? + ?".to_owned()),
    ]));
    r.mock_global_data = Some(HashMap::from([(
        "d3".to_owned(),
        "select * from t".to_owned(),
    )]));
    r.sql_digests_map.insert("d1".to_owned(), String::new());
    r.sql_digests_map.insert("d3".to_owned(), String::new());
    r.sql_digests_map.insert("d4".to_owned(), String::new());
    r.retrieve_global(None).unwrap();
    assert_eq!(r.sql_digests_map["d1"], "select ?");
    assert_eq!(r.sql_digests_map["d3"], "select * from t");
    assert_eq!(r.sql_digests_map["d4"], "");

    // 2. Exceeding fetch_all_limit runs full query without WHERE IN (...).
    struct RecordingExec(Mutex<Vec<(String, Vec<String>)>>);
    impl SQLExecutor for RecordingExec {
        fn exec_restricted_sql(
            &self,
            sql: &str,
            args: &[String],
        ) -> Result<Vec<Vec<String>>, tidb_base::Error> {
            self.0.lock().unwrap().push((sql.to_owned(), args.to_vec()));
            if sql.contains("cluster_statements_summary") {
                Ok(vec![vec!["k2".to_owned(), "global sql".to_owned()]])
            } else {
                Ok(vec![vec!["k1".to_owned(), "local sql".to_owned()]])
            }
        }
    }
    let exec = RecordingExec(Mutex::new(Vec::new()));
    let mut r2 = SQLDigestTextRetriever::new();
    r2.fetch_all_limit = 1;
    r2.sql_digests_map.insert("k1".to_owned(), String::new());
    r2.sql_digests_map.insert("k2".to_owned(), String::new());
    r2.retrieve_global(Some(&exec)).unwrap();
    assert_eq!(r2.sql_digests_map["k1"], "local sql");
    assert_eq!(r2.sql_digests_map["k2"], "global sql");
    let calls = exec.0.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(!calls[0].0.contains("where digest in"));
    assert!(calls[0].1.is_empty());
    assert!(calls[1].0.contains("cluster_statements_summary"));
    assert!(calls[1].1.is_empty());
}

#[test]
fn misc5a_benchmark_last_insert_id_and_decode_sql_digests() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tidb_base::mysql::{
        PrivilegeType, ProcessPriv, TypeLonglong, TypeTiDBVectorFloat32, TypeUnspecified,
        TypeVarchar,
    };
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs;
    use tidb_expression::column::Column as ExprColumn;
    use tidb_expression::constant::Constant;
    use tidb_expression::eval::rt;
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function;
    use tidb_sessionctx::expropt::{
        PrivilegeChecker, PrivilegeCheckerProvider, SQLExecutor, SQLExecutorPropProvider,
        StaticExprSessionVars, new_session_vars_provider,
    };
    use tidb_sessionctx::exprstatic::{
        new_eval_context, new_expr_context, with_eval_ctx, with_optional_property,
    };
    use tidb_types::datum::new_int_datum;
    use tidb_types::field_type::new_field_type;

    // 1. BENCHMARK dynamic vectorized() (`const > 0` => true; `const == 0` / non-const => false).
    let ev = new_eval_context(vec![]);
    let ctx = new_expr_context(vec![with_eval_ctx(Arc::clone(&ev))]);
    let int_ft = new_field_type(TypeLonglong);
    let c3 = Expr::Constant(Constant::new(new_int_datum(3), int_ft.clone())).into_ref();
    let c0 = Expr::Constant(Constant::new(new_int_datum(0), int_ft.clone())).into_ref();
    let col0 = Expr::Column(ExprColumn {
        index: 0,
        ret_type: Arc::new(int_ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let bm_pos = new_function(
        &*ctx,
        ast_funcs::Benchmark,
        new_field_type(TypeUnspecified),
        vec![c3, col0.clone()],
    )
    .unwrap();
    assert!(bm_pos.vectorized());
    let bm_zero = new_function(
        &*ctx,
        ast_funcs::Benchmark,
        new_field_type(TypeUnspecified),
        vec![c0.clone(), col0.clone()],
    )
    .unwrap();
    assert!(!bm_zero.vectorized());
    let bm_col = new_function(
        &*ctx,
        ast_funcs::Benchmark,
        new_field_type(TypeUnspecified),
        vec![col0.clone(), col0.clone()],
    )
    .unwrap();
    assert!(!bm_col.vectorized());
    // Unsupported EvalType (ETVectorFloat32) still errors even when loop_count == 0 (Go parity).
    let vec_col = Expr::Column(ExprColumn {
        index: 0,
        ret_type: Arc::new(new_field_type(TypeTiDBVectorFloat32)),
        ..Default::default()
    })
    .into_ref();
    let bm_vec_err = new_function(
        &*ctx,
        ast_funcs::Benchmark,
        new_field_type(TypeUnspecified),
        vec![c0, vec_col],
    )
    .unwrap();
    let st = EvalState::new();
    let mut rpn = tidb_expression::eval::RpnState::default();
    let mut vchk = new_chunk_with_capacity(&[new_field_type(TypeTiDBVectorFloat32)], 1);
    vchk.append_null(0);
    let mut out = rt::empty_column();
    let err = eval_expr(
        &*ev,
        &st,
        &mut rpn,
        false,
        &bm_vec_err,
        tidb_parser::types::ETInt,
        &vchk,
        &mut out,
    )
    .unwrap_err();
    assert!(String::from_utf8_lossy(&err.error()).contains("is not supported for BENCHMARK()"));

    // 2. LAST_INSERT_ID(expr) vec reverse-scan writes the last non-NULL row value.
    let sv = Arc::new(StaticExprSessionVars::with_defaults());
    let ev_sv = new_eval_context(vec![with_optional_property(vec![Arc::new(
        new_session_vars_provider(Arc::clone(&sv) as _),
    )])]);
    let ctx_sv = new_expr_context(vec![with_eval_ctx(Arc::clone(&ev_sv))]);
    let lid = new_function(
        &*ctx_sv,
        ast_funcs::LastInsertId,
        new_field_type(TypeUnspecified),
        vec![col0],
    )
    .unwrap();
    let mut ichk = new_chunk_with_capacity(&[int_ft], 4);
    ichk.append_int64(0, 11);
    ichk.append_null(0);
    ichk.append_int64(0, 42);
    ichk.append_null(0);
    let mut iout = rt::empty_column();
    eval_expr(
        &*ev_sv,
        &st,
        &mut rpn,
        true,
        &lid,
        tidb_parser::types::ETInt,
        &ichk,
        &mut iout,
    )
    .unwrap();
    assert_eq!(sv.last_insert_id(), 42);

    // 3. TIDB_DECODE_SQL_DIGESTS: ProcessPriv denied at build & eval, raw byte UTF-8 truncation,
    //    and HTML escaping via gostd::json.
    struct TogglePriv(Arc<AtomicBool>);
    impl PrivilegeChecker for TogglePriv {
        fn request_verification(&self, _: &str, _: &str, _: &str, p: PrivilegeType) -> bool {
            if p == ProcessPriv {
                self.0.load(Ordering::SeqCst)
            } else {
                true
            }
        }
        fn request_dynamic_verification(&self, _: &str, _: bool) -> bool {
            true
        }
    }
    struct MockExec;
    impl SQLExecutor for MockExec {
        fn exec_restricted_sql(
            &self,
            _sql: &str,
            _args: &[String],
        ) -> Result<Vec<Vec<String>>, tidb_base::Error> {
            Ok(vec![vec![
                "d1".to_owned(),
                "select '你好' where a < b & c > d".to_owned(),
            ]])
        }
    }
    let allow = Arc::new(AtomicBool::new(false));
    let priv_c: Arc<dyn PrivilegeChecker> = Arc::new(TogglePriv(Arc::clone(&allow)));
    let exec: Arc<dyn SQLExecutor> = Arc::new(MockExec);
    let ev_p = new_eval_context(vec![with_optional_property(vec![
        Arc::new(new_session_vars_provider(Arc::new(
            StaticExprSessionVars::with_defaults(),
        ))),
        Arc::new(PrivilegeCheckerProvider(Arc::new({
            let pc = Arc::clone(&priv_c);
            move || Arc::clone(&pc)
        }))),
        Arc::new(SQLExecutorPropProvider(Arc::new({
            let ex = Arc::clone(&exec);
            move || Ok(Arc::clone(&ex))
        }))),
    ])]);
    let ctx_p = new_expr_context(vec![with_eval_ctx(Arc::clone(&ev_p))]);
    let str_ft = new_field_type(TypeVarchar);
    let str_col = Expr::Column(ExprColumn {
        index: 0,
        ret_type: Arc::new(str_ft.clone()),
        ..Default::default()
    })
    .into_ref();
    let trunc_c = Expr::Constant(Constant::new(
        new_int_datum(10),
        new_field_type(TypeLonglong),
    ))
    .into_ref();
    // Denied at getFunction -> errno 1227.
    let err = new_function(
        &*ctx_p,
        ast_funcs::TiDBDecodeSQLDigests,
        new_field_type(TypeUnspecified),
        vec![str_col.clone()],
    )
    .unwrap_err();
    assert!(String::from_utf8_lossy(&err.error()).contains("1227"));
    // Allowed at build, then revoked before eval -> errno 1227 at eval.
    allow.store(true, Ordering::SeqCst);
    let dec = new_function(
        &*ctx_p,
        ast_funcs::TiDBDecodeSQLDigests,
        new_field_type(TypeUnspecified),
        vec![str_col.clone(), trunc_c],
    )
    .unwrap();
    let mut schk = new_chunk_with_capacity(std::slice::from_ref(&str_ft), 1);
    schk.append_string(0, br#"["d1", null]"#);
    allow.store(false, Ordering::SeqCst);
    let err = eval_expr(
        &*ev_p,
        &st,
        &mut rpn,
        false,
        &dec,
        tidb_parser::types::ETString,
        &schk,
        &mut out,
    )
    .unwrap_err();
    assert!(String::from_utf8_lossy(&err.error()).contains("1227"));
    // Allowed at eval: byte-offset 10 cuts mid-UTF-8 of '你' -> no panic, lossy \uFFFD + "..." + JSON array.
    allow.store(true, Ordering::SeqCst);
    eval_expr(
        &*ev_p,
        &st,
        &mut rpn,
        false,
        &dec,
        tidb_parser::types::ETString,
        &schk,
        &mut out,
    )
    .unwrap();
    let got = std::str::from_utf8(out.get_string(0)).unwrap();
    assert_eq!(got, r#"["select '\ufffd\ufffd...",null]"#);
    // Full text (no truncation) escapes <, >, & per Go encoding/json.
    let dec_full = new_function(
        &*ctx_p,
        ast_funcs::TiDBDecodeSQLDigests,
        new_field_type(TypeUnspecified),
        vec![str_col],
    )
    .unwrap();
    eval_expr(
        &*ev_p,
        &st,
        &mut rpn,
        false,
        &dec_full,
        tidb_parser::types::ETString,
        &schk,
        &mut out,
    )
    .unwrap();
    assert_eq!(
        std::str::from_utf8(out.get_string(0)).unwrap(),
        r#"["select '你好' where a \u003c b \u0026 c \u003e d",null]"#
    );
    // Invalid JSON > 32 bytes cutting mid-UTF-8 emits raw bytes in the warning (Go `digestsStr[:32] + "..."`).
    use tidb_base::contextutil::WarnHandler;
    let mut bad_chk = new_chunk_with_capacity(std::slice::from_ref(&str_ft), 1);
    bad_chk.append_string(0, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa你好".as_bytes());
    let before_warns = ev_p.warning_count();
    eval_expr(
        &*ev_p,
        &st,
        &mut rpn,
        false,
        &dec_full,
        tidb_parser::types::ETString,
        &bad_chk,
        &mut out,
    )
    .unwrap();
    assert!(out.is_null(0));
    let warns = ev_p.truncate_warnings(before_warns);
    assert_eq!(warns.len(), 1);
    let mut expected_msg = b"[expression:1210]The argument can't be unmarshalled as JSON array: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_vec();
    expected_msg.push(0xe4);
    expected_msg.extend_from_slice(b"...'");
    assert_eq!(warns[0].err.error(), expected_msg);
}

#[test]
fn misc5b1_pop_row_first_arg() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified};
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::constant::Constant;
    use tidb_expression::expression::{Expr, ExprRef};
    use tidb_expression::scalar_function::new_function;
    use tidb_expression::util::pop_row_first_arg;
    use tidb_sessionctx::exprctx::BuildContext;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::new_int_datum;
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let c = |v: i64| -> ExprRef {
        Arc::new(Expr::Constant(Constant::new(
            new_int_datum(v),
            new_field_type(TypeLonglong),
        )))
    };

    // Non-ROW expressions return None.
    assert!(pop_row_first_arg(&*ctx, &c(1)).unwrap().is_none());
    let add = new_function(
        &*ctx,
        ast::Plus,
        new_field_type(TypeLonglong),
        vec![c(1), c(2)],
    )
    .unwrap();
    assert!(pop_row_first_arg(&*ctx, &add).unwrap().is_none());

    // 2-arg ROW(1, 2) -> 2 (unwrapped).
    let row2 = new_function(
        &*ctx,
        ast::RowFunc,
        new_field_type(TypeUnspecified),
        vec![c(1), c(2)],
    )
    .unwrap();
    let popped2 = pop_row_first_arg(&*ctx, &row2).unwrap().unwrap();
    assert_eq!(
        popped2.string_with_ctx(&*ctx.get_eval_ctx(), tidb_base::errors::RedactLogDisable),
        b"2"
    );

    // 3-arg ROW(1, 2, 3) -> ROW(2, 3).
    let row3 = new_function(
        &*ctx,
        ast::RowFunc,
        new_field_type(TypeUnspecified),
        vec![c(1), c(2), c(3)],
    )
    .unwrap();
    let popped3 = pop_row_first_arg(&*ctx, &row3).unwrap().unwrap();
    let Expr::ScalarFunction(sf) = &*popped3 else {
        panic!("expected ScalarFunction for 3-arg ROW pop");
    };
    assert_eq!(sf.func_name.l, ast::RowFunc);
    assert_eq!(sf.get_args().len(), 2);
}

#[test]
fn misc5b2_tidb_mvcc_info_json_wire_and_temp_index() {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use tidb_base::mysql::{SuperPriv, TypeUnspecified, TypeVarchar};
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::constant::Constant;
    use tidb_expression::expression::{EvalState, Expr, ExprRef};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_kv::kv::{
        Client, KvFuture, MvccGetByKeyResponse, MvccInfo, MvccInfoDetail, MvccLockDetail,
        MvccStorage, MvccValueDetail, MvccWriteDetail, Snapshot, Storage, Transaction, TxnOption,
    };
    use tidb_kv::version::Version;
    use tidb_sessionctx::exprctx::{OptPropKVStore, OptPropPrivilegeChecker};
    use tidb_sessionctx::expropt::{
        KVStorePropProvider, PrivilegeChecker, PrivilegeCheckerProvider,
    };
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::new_string_datum;
    use tidb_types::field_type::new_field_type;

    struct AllowSuper(bool);
    impl PrivilegeChecker for AllowSuper {
        fn request_verification(
            &self,
            _db: &str,
            _table: &str,
            _column: &str,
            priv_: tidb_base::mysql::PrivilegeType,
        ) -> bool {
            priv_ != SuperPriv || self.0
        }
        fn request_dynamic_verification(&self, _: &str, _: bool) -> bool {
            true
        }
    }

    struct MockMvccStore {
        entries: HashMap<Vec<u8>, MvccGetByKeyResponse>,
        calls: Mutex<Vec<Vec<u8>>>,
    }
    impl Storage for MockMvccStore {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unimplemented!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mock-mvcc".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            unimplemented!()
        }
        fn name(&self) -> String {
            "mock-mvcc".to_owned()
        }
        fn describe(&self) -> String {
            "mock-mvcc".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
        fn mvcc_storage(&self) -> Option<&dyn MvccStorage> {
            Some(self)
        }
    }
    impl MvccStorage for MockMvccStore {
        fn get_mvcc_by_encoded_key_with_ts<'a>(
            &'a self,
            _: &'a [u8],
            _: u64,
        ) -> KvFuture<'a, MvccInfo> {
            unimplemented!()
        }
        fn get_mvcc_by_encoded_key<'a>(
            &'a self,
            encoded_key: &'a [u8],
        ) -> KvFuture<'a, MvccGetByKeyResponse> {
            self.calls.lock().unwrap().push(encoded_key.to_vec());
            let resp = self
                .entries
                .get(encoded_key)
                .cloned()
                .unwrap_or(MvccGetByKeyResponse {
                    error: String::new(),
                    info: Some(MvccInfoDetail::default()),
                });
            Box::pin(async move { Ok(resp) })
        }
    }

    // 1. Record key (uppercase hex preserved; Op::Put == 0 omitted, Op::Del == 1 emitted;
    //    lock/write/value fields match Go kvrpcpb.pb.go JSON tags verbatim).
    let rec_key = tidb_tablecodec::encode_record_key(
        &tidb_tablecodec::gen_table_record_prefix(100),
        &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(1)),
    );
    let rec_hex_upper: String = rec_key.iter().map(|b| format!("{b:02X}")).collect();

    // 2. Non-temp index key + its temp index key counterpart.
    let mut idx_key = tidb_tablecodec::gen_table_index_prefix(100).to_vec();
    tidb_codec::encode_int(&mut idx_key, 2);
    idx_key.extend_from_slice(&[0x01, 0x02]);
    let idx_hex: String = idx_key.iter().map(|b| format!("{b:02x}")).collect();
    let mut temp_idx_key = idx_key.clone();
    tidb_tablecodec::index_key2_temp_index_key(&mut temp_idx_key);
    let temp_idx_hex: String = temp_idx_key.iter().map(|b| format!("{b:02x}")).collect();

    // 3. Second non-temp index key whose temp index key has empty MVCC info (must be omitted).
    let mut idx_key_no_temp = tidb_tablecodec::gen_table_index_prefix(100).to_vec();
    tidb_codec::encode_int(&mut idx_key_no_temp, 3);
    idx_key_no_temp.extend_from_slice(&[0x03]);
    let idx_hex_no_temp: String = idx_key_no_temp.iter().map(|b| format!("{b:02x}")).collect();

    // 4. Third non-temp index key whose temp index key has ONLY a lock (no writes/values).
    let mut idx_key_lock_only_temp = tidb_tablecodec::gen_table_index_prefix(100).to_vec();
    tidb_codec::encode_int(&mut idx_key_lock_only_temp, 4);
    idx_key_lock_only_temp.extend_from_slice(&[0x04]);
    let idx_hex_lock_only: String = idx_key_lock_only_temp
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let mut temp_idx_key_lock_only = idx_key_lock_only_temp.clone();
    tidb_tablecodec::index_key2_temp_index_key(&mut temp_idx_key_lock_only);
    let temp_idx_hex_lock_only: String = temp_idx_key_lock_only
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();

    let mut entries = HashMap::new();
    entries.insert(
        rec_key.as_ref().to_vec(),
        MvccGetByKeyResponse {
            error: String::new(),
            info: Some(MvccInfoDetail {
                lock: Some(MvccLockDetail {
                    op: 2, // Op_Lock
                    start_ts: 100,
                    primary: b"pk".to_vec(),
                    short_value: b"sv".to_vec(),
                    ttl: 3000,
                    for_update_ts: 101,
                    txn_size: 2,
                    use_async_commit: true,
                    secondaries: vec![b"s1".to_vec()],
                    rollback_ts: vec![88, 99],
                    last_change_ts: 77,
                    versions_to_last_change: 1,
                }),
                writes: vec![
                    MvccWriteDetail {
                        op: 0, // Op_Put -> MUST be omitted by omitempty!
                        start_ts: 10,
                        commit_ts: 20,
                        short_value: b"abc".to_vec(),
                        ..Default::default()
                    },
                    MvccWriteDetail {
                        op: 1, // Op_Del -> MUST be emitted as 1
                        start_ts: 30,
                        commit_ts: 40,
                        has_overlapped_rollback: true,
                        has_gc_fence: true,
                        gc_fence: 50,
                        last_change_ts: 20,
                        versions_to_last_change: 2,
                        ..Default::default()
                    },
                ],
                values: vec![MvccValueDetail {
                    start_ts: 10,
                    value: b"big".to_vec(),
                }],
            }),
        },
    );
    entries.insert(
        idx_key.clone(),
        MvccGetByKeyResponse {
            error: String::new(),
            info: Some(MvccInfoDetail {
                writes: vec![MvccWriteDetail {
                    op: 0,
                    start_ts: 11,
                    commit_ts: 21,
                    ..Default::default()
                }],
                ..Default::default()
            }),
        },
    );
    entries.insert(
        temp_idx_key.clone(),
        MvccGetByKeyResponse {
            error: String::new(),
            info: Some(MvccInfoDetail {
                writes: vec![MvccWriteDetail {
                    op: 0,
                    start_ts: 12,
                    commit_ts: 22,
                    ..Default::default()
                }],
                ..Default::default()
            }),
        },
    );
    entries.insert(
        temp_idx_key_lock_only.clone(),
        MvccGetByKeyResponse {
            error: String::new(),
            info: Some(MvccInfoDetail {
                lock: Some(MvccLockDetail {
                    op: 2,
                    start_ts: 55,
                    primary: b"p".to_vec(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        },
    );

    let store = Arc::new(MockMvccStore {
        entries,
        calls: Mutex::new(Vec::new()),
    });
    let st_ref: Arc<dyn Storage> = store.clone();
    let pc: Arc<dyn PrivilegeChecker> = Arc::new(AllowSuper(true));
    let ev = es::new_eval_context(vec![es::with_optional_property(vec![
        Arc::new(KVStorePropProvider(Arc::new(move || Arc::clone(&st_ref)))),
        Arc::new(PrivilegeCheckerProvider(Arc::new(move || Arc::clone(&pc)))),
    ])]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);

    let eval_mvcc = |hex: &str| -> String {
        let arg: ExprRef = Arc::new(Expr::Constant(Constant::new(
            new_string_datum(hex.as_bytes().to_vec()),
            new_field_type(TypeVarchar),
        )));
        let f = new_function_base(
            &*ctx,
            ast::TiDBMVCCInfo,
            new_field_type(TypeUnspecified),
            vec![arg],
        )
        .unwrap();
        let Expr::ScalarFunction(sf) = &*f else {
            panic!("expected ScalarFunction");
        };
        let props = sf.function.required_optional_eval_props();
        assert!(props.contains(OptPropKVStore));
        assert!(props.contains(OptPropPrivilegeChecker));
        assert!(!f.vectorized());
        let st = EvalState::default();
        let out = f
            .eval_string(&*ctx.get_static_eval_ctx(), &st, tidb_chunk::Row::default())
            .unwrap()
            .unwrap();
        String::from_utf8(out).unwrap()
    };

    // Case 1: Record key exact JSON wire format matching Go kvrpcpb.pb.go.
    let json_rec = eval_mvcc(&rec_hex_upper);
    assert_eq!(
        json_rec,
        format!(
            r#"[{{"key":"{rec_hex_upper}","mvcc":{{"info":{{"lock":{{"type":2,"start_ts":100,"primary":"cGs=","short_value":"c3Y=","ttl":3000,"for_update_ts":101,"txn_size":2,"use_async_commit":true,"secondaries":["czE="],"rollback_ts":[88,99],"last_change_ts":77,"versions_to_last_change":1}},"writes":[{{"start_ts":10,"commit_ts":20,"short_value":"YWJj"}},{{"type":1,"start_ts":30,"commit_ts":40,"has_overlapped_rollback":true,"has_gc_fence":true,"gc_fence":50,"last_change_ts":20,"versions_to_last_change":2}}],"values":[{{"start_ts":10,"value":"Ymln"}}]}}}}}}]"#
        )
    );
    assert_eq!(store.calls.lock().unwrap().len(), 1);

    // Case 2: Non-temp index key with non-empty temp index MVCC appends 2nd object.
    store.calls.lock().unwrap().clear();
    let json_idx = eval_mvcc(&idx_hex);
    assert_eq!(
        json_idx,
        format!(
            r#"[{{"key":"{idx_hex}","mvcc":{{"info":{{"writes":[{{"start_ts":11,"commit_ts":21}}]}}}}}},{{"key":"{temp_idx_hex}","mvcc":{{"info":{{"writes":[{{"start_ts":12,"commit_ts":22}}]}}}}}}]"#
        )
    );
    assert_eq!(store.calls.lock().unwrap().len(), 2);

    // Case 3: Non-temp index key with empty temp index MVCC omits 2nd object.
    store.calls.lock().unwrap().clear();
    let json_idx_no_temp = eval_mvcc(&idx_hex_no_temp);
    assert_eq!(
        json_idx_no_temp,
        format!(r#"[{{"key":"{idx_hex_no_temp}","mvcc":{{"info":{{}}}}}}]"#)
    );
    assert_eq!(store.calls.lock().unwrap().len(), 2);

    // Case 4: Already-temp index key does NOT perform a second lookup.
    store.calls.lock().unwrap().clear();
    let json_temp = eval_mvcc(&temp_idx_hex);
    assert_eq!(
        json_temp,
        format!(
            r#"[{{"key":"{temp_idx_hex}","mvcc":{{"info":{{"writes":[{{"start_ts":12,"commit_ts":22}}]}}}}}}]"#
        )
    );
    assert_eq!(store.calls.lock().unwrap().len(), 1);

    // Case 5: Lock-only temp index entry (no writes/values) still appends 2nd object.
    store.calls.lock().unwrap().clear();
    let json_lock_only = eval_mvcc(&idx_hex_lock_only);
    assert_eq!(
        json_lock_only,
        format!(
            r#"[{{"key":"{idx_hex_lock_only}","mvcc":{{"info":{{}}}}}},{{"key":"{temp_idx_hex_lock_only}","mvcc":{{"info":{{"lock":{{"type":2,"start_ts":55,"primary":"cA=="}}}}}}}}]"#
        )
    );
    assert_eq!(store.calls.lock().unwrap().len(), 2);

    // Case 6: Privilege checker granting EVERY privilege except SUPER must fail with 1227.
    let st_ref_deny: Arc<dyn Storage> = store.clone();
    let pc_no_super: Arc<dyn PrivilegeChecker> = Arc::new(AllowSuper(false));
    let ev_deny = es::new_eval_context(vec![es::with_optional_property(vec![
        Arc::new(KVStorePropProvider(Arc::new(move || {
            Arc::clone(&st_ref_deny)
        }))),
        Arc::new(PrivilegeCheckerProvider(Arc::new(move || {
            Arc::clone(&pc_no_super)
        }))),
    ])]);
    let ctx_deny = es::new_expr_context(vec![es::with_eval_ctx(ev_deny)]);
    let arg_deny: ExprRef = Arc::new(Expr::Constant(Constant::new(
        new_string_datum(rec_hex_upper.as_bytes().to_vec()),
        new_field_type(TypeVarchar),
    )));
    let f_deny = new_function_base(
        &*ctx_deny,
        ast::TiDBMVCCInfo,
        new_field_type(TypeUnspecified),
        vec![arg_deny],
    )
    .unwrap();
    let deny_err = f_deny
        .eval_string(
            &*ctx_deny.get_static_eval_ctx(),
            &EvalState::default(),
            tidb_chunk::Row::default(),
        )
        .unwrap_err();
    let deny_msg = deny_err.to_string();
    assert!(
        deny_msg.contains("1227") || deny_msg.contains("SUPER"),
        "expected SUPER 1227 error, got: {deny_msg}"
    );

    // Case 7: Wrong argument count returns 1582 (ErrIncorrectParameterCount) instead of panicking (#1177).
    let a1: ExprRef = Arc::new(Expr::Constant(Constant::new(
        new_string_datum(b"74".to_vec()),
        new_field_type(TypeVarchar),
    )));
    let a2: ExprRef = Arc::new(Expr::Constant(Constant::new(
        new_string_datum(b"x".to_vec()),
        new_field_type(TypeVarchar),
    )));
    let argc_err = new_function_base(
        &*ctx,
        ast::TiDBMVCCInfo,
        new_field_type(TypeUnspecified),
        vec![a1, a2],
    )
    .unwrap_err();
    assert_eq!(argc_err.code(), 1582, "{argc_err}");

    // Case 8 (R92, #1177): 12..=18-byte index key returns MVCC info JSON cleanly without panicking.
    // Go `builtinTiDBMVCCInfoSig.evalString` (`pkg/expression/builtin_info.go:971`) echoes the input
    // string `s` verbatim as `"key"` (`mvccInfoResult{s, resp}`), preserving lowercase hex.
    store.calls.lock().unwrap().clear();
    let short_idx_hex = "7480000000000002e65f6980";
    let json_short = eval_mvcc(short_idx_hex);
    assert_eq!(
        json_short,
        r#"[{"key":"7480000000000002e65f6980","mvcc":{"info":{}}}]"#
    );
    assert_eq!(store.calls.lock().unwrap().len(), 1);
}

/// IF, IFNULL, CASE and COALESCE over BIT columns are int signatures whose result type is read as
/// a string. Go answers with the base error of the missing `evalString`; the vector driver must
/// not hand the int column to the parent, which reads it as bytes and panics.
#[test]
fn control_function_over_bit_read_as_string_is_an_error() {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeBit, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::column::Column;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_parser::types::ETString;
    use tidb_types::field_type::new_field_type;

    let ev = es::new_eval_context(vec![]);
    let ctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
    let st = EvalState::new();
    let mut bit = new_field_type(TypeBit);
    bit.set_flen(10);
    let mut string = new_field_type(TypeVarString);
    string.set_flen(8);
    let column = |i: usize, tp: &tidb_types::etc::FieldType| {
        Arc::new(Expr::Column(Column {
            index: i as isize,
            unique_id: i as i64 + 1,
            ret_type: Arc::new(tp.clone()),
            ..Default::default()
        }))
    };
    let function = |name: &str, args| {
        new_function_base(&*ctx, name, new_field_type(TypeUnspecified), args).unwrap()
    };
    let (b, s) = (column(0, &bit), column(1, &string));

    let mut chk = new_chunk_with_capacity(&[bit.clone(), string.clone()], 2);
    for _ in 0..2 {
        chk.append_bytes(0, &[0, 7]);
        chk.append_bytes(1, b"x");
    }
    let eval = |e: &Arc<Expr>, vec_mode| {
        let mut out = rt::empty_column();
        eval_expr(
            &*ev,
            &st,
            &mut RpnState::default(),
            vec_mode,
            e,
            ETString,
            &chk,
            &mut out,
        )
        .map(|()| out.get_string(1).to_owned())
        .map_err(|e| e.to_string())
    };
    let error = |name: &str| {
        Err(format!(
            "baseBuiltinFunc.{name}() should never be called, please contact the TiDB team for help"
        ))
    };
    for inner in [
        function(ast::Ifnull, vec![b.clone(), b.clone()]),
        function(ast::If, vec![b.clone(), b.clone(), b.clone()]),
        function(ast::Case, vec![b.clone(), b.clone()]),
        function(ast::Coalesce, vec![b.clone(), b.clone()]),
    ] {
        let concat = function(ast::Concat, vec![inner.clone()]);
        assert_eq!(eval(&concat, true), error("vecEvalString"), "{inner:?}");
        assert_eq!(eval(&concat, false), error("evalString"), "{inner:?}");
        // The row version never reaches the argument when the first one has a value.
        let coalesce = function(ast::Coalesce, vec![s.clone(), inner]);
        assert_eq!(eval(&coalesce, true), Ok("x".into()));
    }
}
