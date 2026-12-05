//! Unit tests of block D08.2 part 1 that govec cannot reach: `builtinFuncCache` is generic
//! (no linkname into Go), its users (LIKE, ILIKE, REGEXP, JSON_SCHEMA_VALID) come with their
//! function families.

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
