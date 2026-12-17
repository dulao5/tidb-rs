//! go-file: pkg/planner/core/partidx/check_constraint.go
//!
//! Partial index constraint matching (`D09.12`, A3 `PART5`): checks whether query filter
//! predicates satisfy (and always satisfy, for plan-cache safety) a partial index's
//! `WHERE` condition (`IndexInfo.condition_expr_string`).

use std::sync::Arc;

use tidb_expression::ast_funcs as ast;
use tidb_expression::util::is_compare_op;
use tidb_expression::{Column, Expr, ExprRef, ScalarFunction};
use tidb_sessionctx::exprctx::EvalContext;
use tidb_sessionctx::ranger::Range;
use tidb_sessionctx::ranger::context::RangerContext;

use crate::planctx::PlanCtx;
use crate::ranger::{build_column_range, extract_access_conditions_for_column, union_ranges};

/// CheckConstraints checks whether the filters can meet the constraints from the predefined
/// predicates in index meta.
/// If the prePredicates has comparison filters like `=`, `>`, `<`, `>=`, `<=`, `IN`, `IS NULL`,
/// `IS NOT NULL` on single column, we try our best to match them.
/// If the prePredicates has other filters like `sin(a) > 0`, we only try to match them exactly.
// go: CheckConstraints L1
pub fn check_constraints(
    sctx: &PlanCtx<'_>,
    pre_predicates: &[ExprRef],
    filters: &[ExprRef],
) -> bool {
    if pre_predicates.is_empty() {
        return true;
    }
    debug_assert_eq!(pre_predicates.len(), 1);
    let eval_ctx = sctx.expr_ctx.get_eval_ctx();
    if exact_match(eval_ctx.as_ref(), pre_predicates, filters) {
        return true;
    }
    let ranger_ctx = sctx.ranger_ctx();
    if can_be_implied_from_exprs(&ranger_ctx, &pre_predicates[0], filters) {
        return true;
    }
    false
}

// go: exactMatch L1
fn exact_match(
    eval_ctx: &dyn EvalContext,
    pre_predicates: &[ExprRef],
    filters: &[ExprRef],
) -> bool {
    let mut matched = vec![false; filters.len()];
    for pre in pre_predicates {
        let mut found = false;
        for (i, filter) in filters.iter().enumerate() {
            if matched[i] {
                continue;
            }
            if pre.equal(eval_ctx, filter) {
                matched[i] = true;
                found = true;
                break;
            }
        }
        if !found {
            return false;
        }
    }
    true
}

// go: canBeImpliedFromExprs L1
fn can_be_implied_from_exprs(
    ranger_ctx: &RangerContext,
    pre: &ExprRef,
    filters: &[ExprRef],
) -> bool {
    let Expr::ScalarFunction(sf) = pre.as_ref() else {
        return false;
    };
    let func_name = sf.func_name.l.as_str();
    if func_name == ast::UnaryNot {
        let Some(Expr::ScalarFunction(nf)) = sf.get_args().first().map(Arc::as_ref) else {
            return false;
        };
        if nf.func_name.l.as_str() != ast::IsNull {
            return false;
        }
        let Some(Expr::Column(col)) = nf.get_args().first().map(Arc::as_ref) else {
            return false;
        };
        return impl_is_not_null(ranger_ctx, col, filters);
    }
    if !is_compare_op(func_name) {
        return false;
    }
    impl_compare_expr(ranger_ctx, pre, sf, filters)
}

// go: implCompareExpr L1
fn impl_compare_expr(
    ranger_ctx: &RangerContext,
    pre_expr: &ExprRef,
    pre: &ScalarFunction,
    filters: &[ExprRef],
) -> bool {
    let args = pre.get_args();
    let col: &Column = if let Some(Expr::Column(c)) = args.first().map(Arc::as_ref) {
        c
    } else if let Some(Expr::Column(c)) = args.get(1).map(Arc::as_ref) {
        c
    } else {
        return false;
    };
    let Ok((ranges, _, _)) =
        build_column_range(vec![Arc::clone(pre_expr)], ranger_ctx, &col.ret_type, -1, 0)
    else {
        return false;
    };
    if ranges.is_empty() {
        return false;
    }
    let column_conds = extract_access_conditions_for_column(ranger_ctx, filters, col);
    if column_conds.is_empty() {
        return false;
    }
    let Ok((ranges_from_filters, _, _)) =
        build_column_range(column_conds, ranger_ctx, &col.ret_type, -1, 0)
    else {
        return false;
    };
    if ranges_from_filters.is_empty() {
        return false;
    }
    let mut unioned_buff: Vec<Range> = Vec::with_capacity(ranges_from_filters.len() + ranges.len());
    unioned_buff.extend(ranges_from_filters);
    unioned_buff.extend(ranges.iter().cloned());
    let Ok(unioned_range) = union_ranges(ranger_ctx, unioned_buff, false) else {
        return false;
    };
    if unioned_range.len() != ranges.len() {
        return false;
    }
    for (i, ran) in unioned_range.iter().enumerate() {
        if !ran.equal(&ranges[i]) {
            return false;
        }
    }
    true
}

// go: implIsNotNull L1
fn impl_is_not_null(ranger_ctx: &RangerContext, target_col: &Column, filters: &[ExprRef]) -> bool {
    let column_conds = extract_access_conditions_for_column(ranger_ctx, filters, target_col);
    if column_conds.is_empty() {
        return false;
    }
    let Ok((ranges_from_filters, _, _)) =
        build_column_range(column_conds, ranger_ctx, &target_col.ret_type, -1, 0)
    else {
        return false;
    };
    if ranges_from_filters.is_empty() {
        return false;
    }
    for ran in &ranges_from_filters {
        if ran.low_val[0].is_null() && !ran.low_exclude {
            return false;
        }
    }
    true
}

/// AlwaysMeetConstraints checks whether the filters always meet the constraints from the
/// predefined predicates in index meta. This check is only applied to the pre condition
/// that is single `IS NOT NULL`.
// go: AlwaysMeetConstraints L1
pub fn always_meet_constraints(
    sctx: &PlanCtx<'_>,
    pre_predicates: &[ExprRef],
    filters: &[ExprRef],
) -> bool {
    if pre_predicates.len() != 1 {
        return false;
    }
    let Expr::ScalarFunction(sf) = pre_predicates[0].as_ref() else {
        return false;
    };
    if sf.func_name.l.as_str() != ast::UnaryNot {
        return false;
    }
    let Some(Expr::ScalarFunction(inner_sf)) = sf.get_args().first().map(Arc::as_ref) else {
        return false;
    };
    if inner_sf.func_name.l.as_str() != ast::IsNull {
        return false;
    }
    let Some(Expr::Column(col)) = inner_sf.get_args().first().map(Arc::as_ref) else {
        return false;
    };
    // When the index is chosen, the given filters can not be empty.
    for filter in filters {
        let Expr::ScalarFunction(fsf) = filter.as_ref() else {
            continue;
        };
        if check_is_null_rejected(sctx, col, fsf) {
            return true;
        }
    }
    false
}

// go: checkIsNullRejected L1
fn check_is_null_rejected(
    sctx: &PlanCtx<'_>,
    target_col: &Column,
    filter: &ScalarFunction,
) -> bool {
    let fname = filter.func_name.l.as_str();
    if fname == ast::LogicOr {
        let mut leaves_all_rejected = true;
        for arg in filter.get_args() {
            let Expr::ScalarFunction(sf) = arg.as_ref() else {
                leaves_all_rejected = false;
                break;
            };
            if !check_is_null_rejected(sctx, target_col, sf) {
                leaves_all_rejected = false;
                break;
            }
        }
        return leaves_all_rejected;
    }
    if fname == ast::LogicAnd {
        for arg in filter.get_args() {
            if let Expr::ScalarFunction(sf) = arg.as_ref()
                && check_is_null_rejected(sctx, target_col, sf)
            {
                return true;
            }
        }
        return false;
    }
    let target_expr = Expr::Column(target_col.clone());
    if fname == ast::IsNull
        && let Some(Expr::Column(col)) = filter.get_args().first().map(Arc::as_ref)
        && col.equal(&target_expr)
    {
        return false;
    }
    if fname == ast::UnaryNot {
        let Some(Expr::ScalarFunction(inner_sf)) = filter.get_args().first().map(Arc::as_ref)
        else {
            return false;
        };
        if inner_sf.func_name.l.as_str() != ast::IsNull {
            return false;
        }
        return matches!(
            inner_sf.get_args().first().map(Arc::as_ref),
            Some(Expr::Column(col)) if col.equal(&target_expr)
        );
    }
    if is_compare_op(fname) {
        if fname == ast::NullEQ {
            return false;
        }
        let args = filter.get_args();
        let col = match args.first().map(Arc::as_ref) {
            Some(Expr::Column(c)) => Some(c),
            _ => match args.get(1).map(Arc::as_ref) {
                Some(Expr::Column(c)) => Some(c),
                _ => None,
            },
        };
        if let Some(c) = col
            && c.equal(&target_expr)
        {
            return true;
        }
    }
    let _ = sctx;
    false
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_base::mysql::TypeLong;
    use tidb_expression::{Column, Expr, ExprRef, new_int64_const, new_schema, scalar_function};
    use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::field_type::new_field_type;

    use crate::logicalop::DataSource;
    use crate::planctx::PlanCtx;
    use crate::util::path::AccessPath;

    struct NoGlobal;
    impl GlobalVarAccessor for NoGlobal {
        fn get_global_sys_var(&self, _: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(
            &mut self,
            _: &str,
            _: &str,
            _: bool,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
    }

    #[test]
    fn check_partial_indexes_syncs_not_always_valid_on_both_path_vecs_under_use_cache() {
        crate::core::expression_rewriter::register_expression_hooks();
        let mut vars = SessionVars::new(Box::new(NoGlobal));
        vars.stmt_ctx_mut()
            .plan_cache_tracker
            .restore(tidb_base::contextutil::PlanCacheState {
                use_cache: true,
                ..Default::default()
            });
        let expr_ctx = es::new_expr_context(vec![]);
        let ctx = PlanCtx::new(&mut vars, expr_ctx);

        let col_a = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("a"),
            offset: 0,
            field_type: new_field_type(TypeLong),
            state: StatePublic,
            ..Default::default()
        });
        let col_b = Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("b"),
            offset: 1,
            field_type: new_field_type(TypeLong),
            state: StatePublic,
            ..Default::default()
        });
        let idx_nn = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_nn"),
            table: CIStr::new("t"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("b"),
                offset: 1,
                length: -1,
                ..Default::default()
            }]),
            condition_expr_string: "`a` IS NOT NULL".to_owned(),
            state: StatePublic,
            ..Default::default()
        });
        let idx_gt10 = Arc::new(IndexInfo {
            id: 2,
            name: CIStr::new("idx_gt10"),
            table: CIStr::new("t"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("b"),
                offset: 1,
                length: -1,
                ..Default::default()
            }]),
            condition_expr_string: "`a` > 10".to_owned(),
            state: StatePublic,
            ..Default::default()
        });
        let tbl_info = Arc::new(TableInfo {
            id: 100,
            name: CIStr::new("t"),
            columns: Some(vec![Arc::clone(&col_a), Arc::clone(&col_b)]),
            indices: Some(vec![Arc::clone(&idx_nn), Arc::clone(&idx_gt10)]),
            state: StatePublic,
            ..Default::default()
        });
        let schema_cols = vec![
            Arc::new(Column {
                id: 1,
                unique_id: 1,
                index: 0,
                ret_type: Arc::new(new_field_type(TypeLong)),
                orig_name: "test.t.a".to_owned(),
                ..Default::default()
            }),
            Arc::new(Column {
                id: 2,
                unique_id: 2,
                index: 1,
                ret_type: Arc::new(new_field_type(TypeLong)),
                orig_name: "test.t.b".to_owned(),
                ..Default::default()
            }),
        ];
        // Filter: `a > 20` implies BOTH `a IS NOT NULL` (always_meet=true -> not_always_valid=false)
        // and `a > 10` (always_meet=false because condition is not IS NOT NULL -> not_always_valid=true).
        let gt_20: ExprRef = scalar_function::new_function(
            ctx.expr_ctx.as_ref(),
            super::ast::GT,
            new_field_type(TypeLong),
            vec![
                Arc::new(Expr::Column((*schema_cols[0]).clone())),
                Arc::new(Expr::Constant(new_int64_const(20))),
            ],
        )
        .unwrap();
        let make_paths = || {
            vec![
                AccessPath {
                    index: Some(Arc::clone(&idx_nn)),
                    ..Default::default()
                },
                AccessPath {
                    index: Some(Arc::clone(&idx_gt10)),
                    ..Default::default()
                },
            ]
        };
        let mut ds = DataSource::init(
            &ctx,
            tbl_info,
            CIStr::new("test"),
            vec![col_a, col_b],
            new_schema(schema_cols),
            0,
        );
        ds.pushed_down_conds = vec![gt_20];
        ds.possible_access_paths = make_paths();
        ds.all_possible_access_paths = make_paths();

        ds.check_partial_indexes(&ctx);

        assert_eq!(ds.possible_access_paths.len(), 2);
        assert_eq!(ds.all_possible_access_paths.len(), 2);
        assert!(!ds.possible_access_paths[0].part_idx_cond_not_always_valid);
        assert!(ds.possible_access_paths[1].part_idx_cond_not_always_valid);
        // Critical: all_possible_access_paths MUST also be updated before PathAliases::rebuild.
        assert!(!ds.all_possible_access_paths[0].part_idx_cond_not_always_valid);
        assert!(ds.all_possible_access_paths[1].part_idx_cond_not_always_valid);
    }

    #[test]
    fn check_partial_indexes_forced_hint_prunes_non_forced_paths() {
        crate::core::expression_rewriter::register_expression_hooks();
        let mut vars = SessionVars::new(Box::new(NoGlobal));
        let expr_ctx = es::new_expr_context(vec![]);
        let ctx = PlanCtx::new(&mut vars, expr_ctx);

        let col_a = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("a"),
            offset: 0,
            field_type: new_field_type(TypeLong),
            state: StatePublic,
            ..Default::default()
        });
        let col_b = Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("b"),
            offset: 1,
            field_type: new_field_type(TypeLong),
            state: StatePublic,
            ..Default::default()
        });
        let idx_nn = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_nn"),
            table: CIStr::new("t"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("b"),
                offset: 1,
                length: -1,
                ..Default::default()
            }]),
            condition_expr_string: "`a` IS NOT NULL".to_owned(),
            state: StatePublic,
            ..Default::default()
        });
        let idx_full = Arc::new(IndexInfo {
            id: 2,
            name: CIStr::new("idx_full"),
            table: CIStr::new("t"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("b"),
                offset: 1,
                length: -1,
                ..Default::default()
            }]),
            state: StatePublic,
            ..Default::default()
        });
        let tbl_info = Arc::new(TableInfo {
            id: 101,
            name: CIStr::new("t"),
            columns: Some(vec![Arc::clone(&col_a), Arc::clone(&col_b)]),
            indices: Some(vec![Arc::clone(&idx_nn), Arc::clone(&idx_full)]),
            state: StatePublic,
            ..Default::default()
        });
        let schema_cols = vec![
            Arc::new(Column {
                id: 1,
                unique_id: 1,
                index: 0,
                ret_type: Arc::new(new_field_type(TypeLong)),
                orig_name: "test.t.a".to_owned(),
                ..Default::default()
            }),
            Arc::new(Column {
                id: 2,
                unique_id: 2,
                index: 1,
                ret_type: Arc::new(new_field_type(TypeLong)),
                orig_name: "test.t.b".to_owned(),
                ..Default::default()
            }),
        ];
        let gt_5: ExprRef = scalar_function::new_function(
            ctx.expr_ctx.as_ref(),
            super::ast::GT,
            new_field_type(TypeLong),
            vec![
                Arc::new(Expr::Column((*schema_cols[0]).clone())),
                Arc::new(Expr::Constant(new_int64_const(5))),
            ],
        )
        .unwrap();
        let make_paths = || {
            vec![
                AccessPath {
                    index: Some(Arc::clone(&idx_nn)),
                    forced: true,
                    ..Default::default()
                },
                AccessPath {
                    index: Some(Arc::clone(&idx_full)),
                    forced: false,
                    ..Default::default()
                },
            ]
        };
        let mut ds = DataSource::init(
            &ctx,
            tbl_info,
            CIStr::new("test"),
            vec![col_a, col_b],
            new_schema(schema_cols),
            0,
        );
        ds.pushed_down_conds = vec![gt_5];
        ds.possible_access_paths = make_paths();
        ds.all_possible_access_paths = make_paths();

        ds.check_partial_indexes(&ctx);

        // Forced valid partial index must prune non-forced paths from BOTH path Vecs.
        assert_eq!(ds.possible_access_paths.len(), 1);
        assert_eq!(ds.possible_access_paths[0].index.as_ref().unwrap().id, 1);
        assert_eq!(ds.all_possible_access_paths.len(), 1);
        assert_eq!(
            ds.all_possible_access_paths[0].index.as_ref().unwrap().id,
            1
        );
    }
}
