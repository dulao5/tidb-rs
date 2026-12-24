//! go-file: pkg/planner/core/rule_correlate.go
//!
//! `CorrelateSolver` (`D09.6`): converts a semi-join `LogicalJoin` marked `prefer_correlate` back
//! into a correlated `LogicalApply` so an index lookup per outer row can be compared against a
//! hash semi-join in the correlate alternative round.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{self, TypeTiny};
use tidb_expression::scalar_function::new_function_internal;
use tidb_expression::util::extract_cor_columns;
use tidb_expression::{Column, CorrelatedColumn, Expr, ExprRef, Schema, ast_funcs};
use tidb_types::field_type::new_field_type;

use crate::arena::{PlanId, with_detached};
use crate::base::{LogicalKind, LogicalOptRule, LogicalPlan};
use crate::core::expression_rewriter::has_limit;
use crate::core::plan_clone_utils::{clone_logical_subtree, fresh_access_path, update_children};
use crate::logicalop::{
    DataSource, JoinType, LogicalApply, LogicalJoin, LogicalLimit, LogicalSelection,
};
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// CorrelateSolver tries to convert semi-join LogicalJoin back to correlated LogicalApply.
/// This is the reverse of DecorrelateSolver and is useful when a correlated nested-loop
/// (index lookup per outer row) might be more efficient than a hash semi-join.
#[derive(Clone, Copy, Debug, Default)]
pub struct CorrelateSolver;

impl LogicalOptRule for CorrelateSolver {
    /// Optimize implements base.LogicalOptRule.<0th> interface.
    // go: CorrelateSolver.Optimize L2 (Go's recover() panic guard is omitted; Rust unwinds)
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        self.correlate(ctx, p)
    }

    /// Name implements base.LogicalOptRule.<1st> interface.
    // go: CorrelateSolver.Name L1
    fn name(&self) -> &'static str {
        "correlate"
    }
}

impl CorrelateSolver {
    // go: CorrelateSolver.correlate L1 [M-PLAN, M-CTX]
    fn correlate(&self, ctx: &mut PlanCtx<'_>, p: PlanId) -> Result<(PlanId, bool), Error> {
        // CTE's logical optimization is independent.
        if ctx.arena.get(p).kind() == LogicalKind::CTE {
            return Ok((p, false));
        }
        // First recurse into children.
        let child_ids: Vec<PlanId> = ctx.arena.get(p).children().to_vec();
        let mut plan_changed = false;
        let mut new_children = Vec::with_capacity(child_ids.len());
        for child in child_ids {
            let (np, changed) = self.correlate(ctx, child)?;
            plan_changed |= changed;
            new_children.push(np);
        }
        update_children(ctx, p, new_children);

        // Skip LogicalApply (already correlated) and non-Join nodes.
        if ctx.arena.get(p).kind() != LogicalKind::Join {
            return Ok((p, plan_changed));
        }

        // Snapshot join metadata needed for guard checks and correlation.
        let (
            join_type,
            prefer_correlate,
            equal_conditions,
            na_eq_conditions,
            left_conditions,
            right_conditions,
            other_conditions,
            hint_info,
            prefer_join_type,
            prefer_join_order,
            left_prefer_join_type,
            right_prefer_join_type,
            qb_offset,
            left_child,
            right_child,
            join_schema,
            join_names,
        ) = {
            let node = ctx.arena.get(p);
            let join = node
                .as_any()
                .downcast_ref::<LogicalJoin>()
                .expect("LogicalKind::Join");
            let children = join.children();
            (
                join.join_type,
                join.prefer_correlate,
                join.equal_conditions.clone(),
                join.na_eq_conditions.clone(),
                join.left_conditions.clone(),
                join.right_conditions.clone(),
                join.other_conditions.clone(),
                join.hint_info.clone(),
                join.prefer_join_type,
                join.prefer_join_order,
                join.left_prefer_join_type,
                join.right_prefer_join_type,
                join.query_block_offset(),
                children[0],
                children[1],
                join.schema(&ctx.arena).clone_schema(),
                join.output_names(&ctx.arena).to_vec(),
            )
        };

        if !join_type.is_semi_join() || !prefer_correlate {
            return Ok((p, plan_changed));
        }

        // Must have EqualConditions to correlate (skip if only NAEQConditions).
        if equal_conditions.is_empty() {
            return Ok((p, plan_changed));
        }

        // For v1: skip null-aware conditions, LeftConditions, and OtherConditions.
        if !na_eq_conditions.is_empty()
            || !left_conditions.is_empty()
            || !other_conditions.is_empty()
        {
            return Ok((p, plan_changed));
        }

        let left_schema = ctx.arena.get(left_child).schema(&ctx.arena).clone_schema();
        let right_schema = ctx.arena.get(right_child).schema(&ctx.arena).clone_schema();

        // Left outer semi joins (scalar IN / NOT IN) require 3-valued NULL semantics:
        // skip unless ALL equality columns on both sides are proven NOT NULL.
        if matches!(
            join_type,
            JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin
        ) {
            for eq_cond in &equal_conditions {
                let Some((col0, col1)) = is_col_eq_col(eq_cond) else {
                    return Ok((p, plan_changed));
                };
                let (mut left_col, mut right_col) = (
                    left_schema.retrieve_column(&col0),
                    right_schema.retrieve_column(&col1),
                );
                if left_col.is_none() || right_col.is_none() {
                    left_col = left_schema.retrieve_column(&col1);
                    right_col = right_schema.retrieve_column(&col0);
                }
                let (Some(left_col), Some(right_col)) = (left_col, right_col) else {
                    return Ok((p, plan_changed));
                };
                if !mysql::has_not_null_flag(left_col.ret_type.get_flag())
                    || !mysql::has_not_null_flag(right_col.ret_type.get_flag())
                {
                    return Ok((p, plan_changed));
                }
            }
        }

        let mut sel_conds = Vec::with_capacity(equal_conditions.len() + right_conditions.len());
        let mut cor_cols = Vec::with_capacity(equal_conditions.len());

        // Convert EqualConditions to correlated conditions.
        for eq_cond in &equal_conditions {
            let Some((cond, cor_col)) =
                self.build_correlated_cond(ctx, eq_cond, &left_schema, &right_schema)
            else {
                return Ok((p, plan_changed));
            };
            sel_conds.push(cond);
            cor_cols.push(cor_col);
        }

        // Move RightConditions to the selection (they reference only the inner side).
        sel_conds.extend(right_conditions);

        // Clone the inner subtree so PPD can modify the clone without affecting the Join's inner child.
        let Some(mut cloned_inner) = clone_logical_subtree(ctx, right_child) else {
            return Ok((p, plan_changed));
        };

        // Lift DataSource conditions back into Selection nodes so re-running PPD redistributes them.
        cloned_inner = lift_data_source_conds(ctx, cloned_inner);

        let mut sel = LogicalSelection::init(sel_conds, ctx, qb_offset);
        sel.set_children(vec![cloned_inner]);
        let sel_id = ctx.arena.alloc(Box::new(sel));

        // Run predicate push-down on the inner subtree so correlated predicates reach DataSource.
        let opt = LogicalOptimizeOp::default();
        let (_, mut inner_plan) = crate::base::predicate_push_down(ctx, sel_id, Vec::new(), &opt)?;

        // Reset stats on DataSources that received correlated conditions so DeriveStats re-runs.
        reset_stats_for_correlated_ds(ctx, inner_plan);

        // Add Limit 1 on the inner side for semi-join early exit.
        if !has_limit(&ctx.arena, inner_plan) {
            let mut limit = LogicalLimit::init(0, 1, ctx, qb_offset);
            limit.set_children(vec![inner_plan]);
            inner_plan = ctx.arena.alloc(Box::new(limit));
        }

        // Build the LogicalApply.
        let mut ap = LogicalApply::init(ctx, qb_offset);
        ap.join.join_type = join_type;
        ap.cor_cols = cor_cols;
        ap.join.hint_info = hint_info;
        ap.join.prefer_join_type = prefer_join_type;
        ap.join.prefer_join_order = prefer_join_order;
        ap.join.left_prefer_join_type = left_prefer_join_type;
        ap.join.right_prefer_join_type = right_prefer_join_type;
        ap.set_children(vec![left_child, inner_plan]);
        ap.join.sp.set_schema(Some(join_schema));
        ap.join.sp.set_output_names(join_names.into());
        let ap_id = ctx.arena.alloc(Box::new(ap));

        Ok((ap_id, true))
    }

    // go: CorrelateSolver.buildCorrelatedCond L1 [M-PLAN, M-CTX]
    fn build_correlated_cond(
        &self,
        ctx: &PlanCtx<'_>,
        eq_cond: &ExprRef,
        left_schema: &Schema,
        right_schema: &Schema,
    ) -> Option<(ExprRef, Arc<CorrelatedColumn>)> {
        let (col0, col1) = is_col_eq_col(eq_cond)?;
        let (mut left_col, mut right_col) = (
            left_schema.retrieve_column(&col0),
            right_schema.retrieve_column(&col1),
        );
        if left_col.is_none() || right_col.is_none() {
            left_col = left_schema.retrieve_column(&col1);
            right_col = right_schema.retrieve_column(&col0);
        }
        let (left_col, right_col) = (left_col?, right_col?);

        let cor_col = Arc::new(CorrelatedColumn::new((**left_col).clone()));
        let func_name = eq_cond.as_scalar_function()?.func_name.l.as_str();
        let cond = new_function_internal(
            &*ctx.expr_ctx,
            func_name,
            new_field_type(TypeTiny),
            vec![
                Expr::Column((**right_col).clone()).into_ref(),
                Expr::CorrelatedColumn((*cor_col).clone()).into_ref(),
            ],
        )?;
        Some((cond, cor_col))
    }
}

// go: isColEqCol L1
fn is_col_eq_col(expr: &ExprRef) -> Option<(Column, Column)> {
    let sf = expr.as_scalar_function()?;
    if sf.func_name.l != ast_funcs::EQ {
        return None;
    }
    let args = sf.get_args();
    if args.len() != 2 {
        return None;
    }
    let l_col = args[0].as_column()?.clone();
    let r_col = args[1].as_column()?.clone();
    Some((l_col, r_col))
}

// go: liftDataSourceConds L1 [M-PLAN]
fn lift_data_source_conds(ctx: &mut PlanCtx<'_>, p: PlanId) -> PlanId {
    let child_ids: Vec<PlanId> = ctx.arena.get(p).children().to_vec();
    let mut changed = false;
    let mut new_children = Vec::with_capacity(child_ids.len());
    for child in child_ids {
        let nc = lift_data_source_conds(ctx, child);
        if nc != child {
            changed = true;
        }
        new_children.push(nc);
    }
    if changed {
        update_children(ctx, p, new_children);
    }

    if ctx.arena.get(p).kind() == LogicalKind::DataSource {
        let taken = with_detached(ctx, p, |node, _ctx| {
            let ds = node
                .as_any_mut()
                .downcast_mut::<DataSource>()
                .expect("LogicalKind::DataSource");
            if ds.all_conds.is_empty() {
                None
            } else {
                let conds = std::mem::take(&mut ds.all_conds);
                ds.pushed_down_conds.clear();
                Some((conds, ds.query_block_offset()))
            }
        });
        if let Some((conds, qb_offset)) = taken {
            let mut sel = LogicalSelection::init(conds, ctx, qb_offset);
            sel.set_children(vec![p]);
            return ctx.arena.alloc(Box::new(sel));
        }
    }

    p
}

// go: resetStatsForCorrelatedDS L1 [M-PLAN]
fn reset_stats_for_correlated_ds(ctx: &mut PlanCtx<'_>, p: PlanId) -> bool {
    let mut has_correlated = false;

    if ctx.arena.get(p).kind() == LogicalKind::DataSource {
        has_correlated = with_detached(ctx, p, |node, _ctx| {
            let ds = node
                .as_any_mut()
                .downcast_mut::<DataSource>()
                .expect("LogicalKind::DataSource");
            let corr = ds
                .all_conds
                .iter()
                .any(|cond| !extract_cor_columns(cond).is_empty());
            if corr {
                let fresh: Vec<_> = ds
                    .all_possible_access_paths
                    .iter()
                    .map(fresh_access_path)
                    .collect();
                ds.possible_access_paths = fresh.iter().map(|ap| ap.clone_path()).collect();
                ds.all_possible_access_paths = fresh;
            }
            corr
        });
    }

    let child_ids: Vec<PlanId> = ctx.arena.get(p).children().to_vec();
    for child in child_ids {
        if reset_stats_for_correlated_ds(ctx, child) {
            has_correlated = true;
        }
    }

    if has_correlated {
        with_detached(ctx, p, |node, _ctx| {
            node.base_mut().plan.set_stats(None);
        });
    }

    has_correlated
}
