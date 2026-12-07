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

/// Evaluates `value LIKE '_'` (escape `\`) under `collation` on the built signature and on
/// its clone, with both drivers; returns (original, clone).
fn like_underscore_original_and_clone(collation: &str, value: &str) -> (i64, i64) {
    use std::sync::Arc;
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::eval_expr;
    use tidb_expression::scalar_function::new_function_base;
    use tidb_expression::{Column, Constant, EvalState, Expr, ExprRef};
    use tidb_parser::types::ETInt;
    use tidb_types::datum::{new_collation_string_datum, new_int_datum};
    use tidb_types::field_type::new_field_type;

    let ctx = es::new_expr_context(vec![]);
    let ev = tidb_expression::BuildContext::get_eval_ctx(&*ctx);
    let mut sft = new_field_type(TypeVarString);
    sft.set_charset("utf8mb4");
    sft.set_collate(collation);
    let col = Expr::Column(Column {
        unique_id: 1,
        index: 0,
        ret_type: Arc::new(sft.clone()),
        orig_name: "c".into(),
        ..Column::default()
    })
    .into_ref();
    let pat = Expr::Constant(Constant::new(
        new_collation_string_datum("_", collation.to_owned()),
        sft.clone(),
    ))
    .into_ref();
    let esc = Expr::Constant(Constant::new(
        new_int_datum(i64::from(b'\\')),
        new_field_type(TypeLonglong),
    ))
    .into_ref();
    let e = new_function_base(
        &*ctx,
        "like",
        new_field_type(TypeUnspecified),
        vec![col, pat, esc],
    )
    .unwrap();
    // The clone, as Expression.Clone makes it.
    let c: ExprRef = Arc::new((*e).clone());
    let mut chk = new_chunk_with_capacity(&[sft], 1);
    chk.append_datum(0, &new_collation_string_datum(value, collation.to_owned()));
    let st = EvalState::new();
    let eval = |x: &ExprRef| {
        let mut got = vec![];
        for vectorized in [false, true] {
            let mut out = rt::empty_column();
            let mut rpn = RpnState::default();
            eval_expr(&*ev, &st, &mut rpn, vectorized, x, ETInt, &chk, &mut out).unwrap();
            got.push(out.get_int64(0));
        }
        assert_eq!(
            got[0], got[1],
            "{value} LIKE '_' under {collation}: drivers differ"
        );
        got[0]
    };
    // The original first, then the clone, as Go's likeinclone vectors do.
    (eval(&e), eval(&c))
}

/// The clone of a LIKE signature keeps the collator of the original (ruling R54, #766):
/// `'ß' LIKE '_'` and `'é' LIKE '_'` are 1 under `utf8mb4_0900_bin` on both, as in MySQL and
/// TiKV. Go v8.5.8's `cloneFrom` turns `derivedBinCollator` into `binCollator` (its inherited
/// `Clone()`), so the clone matches `_` byte by byte and returns 0. With the new collations
/// disabled every collation is `derivedBinCollator` in Go, so the same holds for
/// `utf8mb4_general_ci` there. This test binary has no other test that reads the collation
/// mode, so switching it here is serial.
#[test]
fn like_clone_keeps_the_collator_of_the_original() {
    use tidb_types::collate;
    for value in ["ß", "é"] {
        assert_eq!(
            like_underscore_original_and_clone("utf8mb4_0900_bin", value),
            (1, 1),
            "{value}"
        );
    }
    let prev = collate::new_collation_enabled();
    collate::set_new_collation_enabled_for_test(false);
    let old: Vec<_> = ["ß", "é"]
        .iter()
        .map(|v| like_underscore_original_and_clone("utf8mb4_general_ci", v))
        .collect();
    collate::set_new_collation_enabled_for_test(prev);
    assert_eq!(old, vec![(1, 1), (1, 1)], "new collations disabled");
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
