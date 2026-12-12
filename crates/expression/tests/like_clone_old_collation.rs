//! The LIKE clone test (ruling R54, #766), on its own: it switches the process-global
//! new-collation mode off and back on, and every test that builds a collator reads that mode.
//! Cargo runs each integration-test file as its own process, so keeping this the only test of
//! this file keeps the switch away from every other test (#1049).

use tidb_sessionctx::exprstatic as es;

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
/// `utf8mb4_general_ci` there. The switch is serial because this is the only test of its
/// file, hence of its process (the file's header): add no other test here.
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
