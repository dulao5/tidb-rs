//! go-file: pkg/planner/util/funcdep_misc.go
//!
//! Functional dependency extraction helpers over CNF conditions (`ExtractNotNullFromConds`,
//! `ExtractConstantCols`, `ExtractEquivalenceCols`).

use tidb_base::Error;
use tidb_base::intset::{FastIntSet, new_fast_int_set};
use tidb_expression::util::{
    extract_columns_from_expressions, extract_constant_eq_columns_or_scalar,
    extract_equivalence_columns,
};
use tidb_expression::{Expr, ExprRef, Schema};

use crate::funcdep::FDSet;
use crate::planctx::PlanCtx;
use crate::util::null_misc::is_null_rejected;

/// ExtractNotNullFromConds extracts not-null columns from conditions.
// go: ExtractNotNullFromConds L2 (propagates blocked errors from is_null_rejected)
pub fn extract_not_null_from_conds(
    conditions: &[ExprRef],
    ctx: &PlanCtx<'_>,
    schema: &Schema,
) -> Result<FastIntSet, Error> {
    // extract the column NOT NULL rejection characteristic from selection condition.
    // CNF considered only, DNF doesn't have its meanings (cause that condition's eval may don't take effect)
    //
    // Take this case: select * from t where (a = 1) and (b is null):
    //
    // If we wanna where phrase eval to true, two pre-condition: {a=1} and {b is null} both need to be true.
    // Hence, we assert that:
    //
    // 1: `a` must not be null since `NULL = 1` is evaluated as NULL.
    // 2: `b` must be null since only `NULL is NULL` is evaluated as true.
    //
    // As a result, `a` will be extracted as not-null column to abound the FDSet.
    let mut notnull_cols_unique_ids = new_fast_int_set(&[]);
    for condition in conditions {
        let cols =
            extract_columns_from_expressions(Vec::new(), std::slice::from_ref(condition), None);
        if cols.is_empty() {
            continue;
        }
        if is_null_rejected(ctx, schema, condition, true)? {
            for col in cols {
                notnull_cols_unique_ids.insert(col.unique_id as isize);
            }
        }
    }
    Ok(notnull_cols_unique_ids)
}

/// ExtractConstantCols extracts constant columns from conditions.
// go: ExtractConstantCols L1
pub fn extract_constant_cols(
    conditions: &[ExprRef],
    ctx: &PlanCtx<'_>,
    fds: &mut FDSet,
) -> FastIntSet {
    // extract constant cols
    // eg: where a=1 and b is null and (1+c)=5.
    // TODO: Some columns can only be determined to be constant from multiple constraints (e.g. x <= 1 AND x >= 1)
    let mut const_unique_ids = new_fast_int_set(&[]);
    let const_objs = extract_constant_eq_columns_or_scalar(&*ctx.expr_ctx, Vec::new(), conditions);
    for const_obj in const_objs {
        match &*const_obj {
            Expr::Column(x) => {
                const_unique_ids.insert(x.unique_id as isize);
            }
            Expr::ScalarFunction(x) => {
                let hash_code = x.hash_code();
                let (unique_id, ok) = fds.is_hash_code_registered(hash_code);
                if ok {
                    const_unique_ids.insert(unique_id);
                } else {
                    let scalar_unique_id = ctx.vars.alloc_plan_column_id() as isize;
                    fds.register_unique_id(hash_code, scalar_unique_id);
                    const_unique_ids.insert(scalar_unique_id);
                }
            }
            _ => {}
        }
    }
    const_unique_ids
}

/// ExtractEquivalenceCols extracts equivalence columns from conditions.
// go: ExtractEquivalenceCols L1
pub fn extract_equivalence_cols(
    conditions: &[ExprRef],
    ctx: &PlanCtx<'_>,
    fds: &mut FDSet,
) -> Vec<[FastIntSet; 2]> {
    let equiv_objs_pair = extract_equivalence_columns(Vec::new(), conditions);
    let mut equiv_unique_ids = Vec::with_capacity(equiv_objs_pair.len());
    for equiv_obj_pair in equiv_objs_pair {
        // lhs of equivalence.
        let mut lhs_unique_id = 0isize;
        match &*equiv_obj_pair[0] {
            Expr::Column(x) => {
                lhs_unique_id = x.unique_id as isize;
            }
            Expr::ScalarFunction(x) => {
                let hash_code = x.hash_code();
                let (unique_id, ok) = fds.is_hash_code_registered(hash_code);
                if ok {
                    lhs_unique_id = unique_id;
                } else {
                    let scalar_unique_id = ctx.vars.alloc_plan_column_id() as isize;
                    fds.register_unique_id(hash_code, scalar_unique_id);
                    lhs_unique_id = scalar_unique_id;
                }
            }
            _ => {}
        }
        // rhs of equivalence.
        let mut rhs_unique_id = 0isize;
        match &*equiv_obj_pair[1] {
            Expr::Column(x) => {
                rhs_unique_id = x.unique_id as isize;
            }
            Expr::ScalarFunction(x) => {
                let hash_code = x.hash_code();
                let (unique_id, ok) = fds.is_hash_code_registered(hash_code);
                if ok {
                    rhs_unique_id = unique_id;
                } else {
                    let scalar_unique_id = ctx.vars.alloc_plan_column_id() as isize;
                    fds.register_unique_id(hash_code, scalar_unique_id);
                    rhs_unique_id = scalar_unique_id;
                }
            }
            _ => {}
        }
        equiv_unique_ids.push([
            new_fast_int_set(&[lhs_unique_id]),
            new_fast_int_set(&[rhs_unique_id]),
        ]);
    }
    equiv_unique_ids
}
