//! go-file: pkg/planner/core/rule_decorrelate.go
//!
//! `DecorrelateSolver`: tries to convert `LogicalApply` plans into regular `LogicalJoin` plans,
//! plus `extract_outer_apply_correlated_cols` for physical plans.

use std::collections::BTreeMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::RedactLogDisable;
use tidb_base::mysql::{NotNullFlag, TypeLonglong};
use tidb_expression::aggregation::{AggFuncDesc, new_agg_func_desc};
use tidb_expression::constant::{Constant, new_zero};
use tidb_expression::scalar_function::new_function;
use tidb_expression::util::{extract_column_set, extract_columns, extract_cor_columns};
use tidb_expression::{
    CorrelatedColumn, Expr, ExprRef, Schema, column2_exprs, merge_schema, new_schema,
};
use tidb_parser::ast::funcs as ast_funcs;
use tidb_types::datum::new_uint_datum;
use tidb_types::field_type::new_field_type;

use crate::arena::{PlanArena, PlanId, with_detached};
use crate::base::{LogicalKind, LogicalOptRule, LogicalPlan, PhysicalKind, PhysicalPlan};
use crate::core::logical_plan_builder::find_join_full_schema;
use crate::core::physical_plans::PhysicalApply;
use crate::logicalop::logical_apply::TYPE_APPLY;
use crate::logicalop::logical_join::TYPE_JOIN;
use crate::logicalop::{
    JoinType, LogicalAggregation, LogicalApply, LogicalLimit, LogicalMaxOneRow, LogicalProjection,
    LogicalSelection, LogicalSort,
};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::util::coreusage::extract_cor_columns_by_schema4_logical_plan;
use crate::util::null_misc::reset_not_null_flag;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// ExtractOuterApplyCorrelatedCols only extracts the correlated columns whose corresponding
/// Apply operator is outside the plan.
// go: ExtractOuterApplyCorrelatedCols L1
pub fn extract_outer_apply_correlated_cols(p: &PhysicalPlanRef) -> Vec<Arc<CorrelatedColumn>> {
    let (cor_cols, _) = extract_outer_apply_correlated_cols_helper(p);
    cor_cols
}

// go: extractOuterApplyCorrelatedColsHelper L1
fn extract_outer_apply_correlated_cols_helper(
    p: &PhysicalPlanRef,
) -> (Vec<Arc<CorrelatedColumn>>, Vec<Schema>) {
    let mut all_cor_cols = p.extract_correlated_cols();
    let mut all_outer_schemas: Vec<Schema> = Vec::new();

    if p.kind() == PhysicalKind::Apply {
        let v = p
            .as_any()
            .downcast_ref::<PhysicalApply>()
            .expect("PhysicalApply");
        let outer_plan = if v.inner_child_idx == 0 {
            &v.children()[1]
        } else {
            &v.children()[0]
        };
        all_outer_schemas.push(outer_plan.schema().clone());
        for child in [&v.children()[0], &v.children()[1]] {
            let (child_cor_cols, child_outer_schemas) =
                extract_outer_apply_correlated_cols_helper(child);
            all_cor_cols.extend(child_cor_cols);
            all_outer_schemas.extend(child_outer_schemas);
        }
    } else if p.kind() == PhysicalKind::CTE {
        let v = p
            .as_any()
            .downcast_ref::<crate::core::physical_plans::PhysicalCTE>()
            .expect("PhysicalCTE");
        for child in v.seed_plan.iter().chain(v.recur_plan.iter()) {
            let (child_cor_cols, child_outer_schemas) =
                extract_outer_apply_correlated_cols_helper(child);
            all_cor_cols.extend(child_cor_cols);
            all_outer_schemas.extend(child_outer_schemas);
        }
    } else {
        for child in p.children() {
            let (child_cor_cols, child_outer_schemas) =
                extract_outer_apply_correlated_cols_helper(child);
            all_cor_cols.extend(child_cor_cols);
            all_outer_schemas.extend(child_outer_schemas);
        }
    }

    let mut res_cor_cols = Vec::with_capacity(all_cor_cols.len());
    for cor_col in all_cor_cols {
        let found = all_outer_schemas
            .iter()
            .any(|outer_schema| outer_schema.column_index(&cor_col.column) != -1);
        if !found {
            res_cor_cols.push(cor_col);
        }
    }
    (res_cor_cols, all_outer_schemas)
}

/// DecorrelateSolver tries to convert apply plan to join plan.
#[derive(Clone, Copy, Debug, Default)]
pub struct DecorrelateSolver;

impl DecorrelateSolver {
    // go: DecorrelateSolver.aggDefaultValueMap L1
    fn agg_default_value_map(&self, agg: &LogicalAggregation) -> BTreeMap<usize, Constant> {
        let mut default_value_map = BTreeMap::new();
        for (i, f) in agg.agg_funcs.iter().enumerate() {
            match f.base.name.as_str() {
                ast_funcs::AggFuncBitOr | ast_funcs::AggFuncBitXor | ast_funcs::AggFuncCount => {
                    default_value_map.insert(i, new_zero());
                }
                ast_funcs::AggFuncBitAnd => {
                    default_value_map.insert(
                        i,
                        Constant::new(new_uint_datum(u64::MAX), new_field_type(TypeLonglong)),
                    );
                }
                _ => {}
            }
        }
        default_value_map
    }
}

impl LogicalOptRule for DecorrelateSolver {
    /// Optimize implements `base.LogicalOptRule`.
    // go: DecorrelateSolver.Optimize L1 [M-PLAN, M-CTX]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        if ctx.arena.get(p).kind() == LogicalKind::Apply {
            let (outer_plan, inner_plan, is_lateral, no_decorrelate, join_type) = {
                let apply = ctx
                    .arena
                    .downcast_ref::<LogicalApply>(p)
                    .expect("LogicalApply");
                (
                    apply.children()[0],
                    apply.children()[1],
                    apply.is_lateral,
                    apply.no_decorrelate,
                    apply.join.join_type,
                )
            };
            // For LATERAL joins, use FullSchema when the outer plan is a USING/NATURAL
            // join, so we capture correlated columns that reference the redundant
            // (merged) join columns.
            let outer_schema = if is_lateral
                && let Some((full_schema, _)) = find_join_full_schema(&ctx.arena, outer_plan)
            {
                full_schema.clone()
            } else {
                ctx.arena.get(outer_plan).schema(&ctx.arena).clone()
            };
            let cor_cols =
                extract_cor_columns_by_schema4_logical_plan(&ctx.arena, inner_plan, &outer_schema);
            let cor_cols_empty = cor_cols.is_empty();
            ctx.arena
                .downcast_mut::<LogicalApply>(p)
                .expect("LogicalApply")
                .cor_cols = cor_cols;

            if cor_cols_empty {
                // If the inner plan is non-correlated, the apply will be simplified to join.
                let node = ctx.arena.take(p);
                let apply = (node as Box<dyn std::any::Any>)
                    .downcast::<LogicalApply>()
                    .expect("LogicalApply");
                let apply_id = apply.id();
                let apply_tp = apply.tp();
                let mut join = apply.join;
                join.base.plan.set_tp(TYPE_JOIN);
                if ctx.vars.enable_alternative_logical_plans {
                    ctx.vars
                        .stmt_ctx_mut()
                        .mark_alternative_logical_plan_decorrelated_apply();
                    join.from_decorrelated_apply = true;
                }
                let join_id = join.id();
                ctx.arena.put(p, Box::new(join));
                append_apply_simplified_trace_step(apply_id, apply_tp, join_id, opt);
            } else if no_decorrelate {
                // goto NoOptimize
            } else {
                match ctx.arena.get(inner_plan).kind() {
                    LogicalKind::Selection => {
                        // If the inner plan is a selection, we add this condition to join predicates.
                        // Notice that no matter what kind of join is, it's always right.
                        let (sel_id, sel_tp, sel_child, new_conds) = {
                            let sel = ctx
                                .arena
                                .downcast_ref::<LogicalSelection>(inner_plan)
                                .expect("LogicalSelection");
                            let new_conds: Vec<ExprRef> = sel
                                .conditions
                                .iter()
                                .map(|c| c.decorrelate(&outer_schema))
                                .collect();
                            (sel.id(), sel.tp(), sel.children()[0], new_conds)
                        };
                        let (apply_id, apply_tp) = with_detached(ctx, p, |node, ctx| {
                            let apply = node
                                .as_any_mut()
                                .downcast_mut::<LogicalApply>()
                                .expect("LogicalApply");
                            apply.join.attach_on_conds(ctx, &new_conds)?;
                            apply.set_children(vec![outer_plan, sel_child]);
                            Ok::<_, Error>((apply.id(), apply.tp()))
                        })?;
                        append_remove_selection_trace_step(apply_id, apply_tp, sel_id, sel_tp, opt);
                        return self.optimize(ctx, p, opt);
                    }
                    LogicalKind::MaxOneRow => {
                        let (m_id, m_tp, m_child, child_max_one_row) = {
                            let m = ctx
                                .arena
                                .downcast_ref::<LogicalMaxOneRow>(inner_plan)
                                .expect("LogicalMaxOneRow");
                            let m_child = m.children()[0];
                            let child_max_one_row = ctx.arena.get(m_child).max_one_row();
                            (m.id(), m.tp(), m_child, child_max_one_row)
                        };
                        if child_max_one_row {
                            ctx.arena
                                .downcast_mut::<LogicalApply>(p)
                                .expect("LogicalApply")
                                .set_children(vec![outer_plan, m_child]);
                            append_remove_max_one_row_trace_step(m_id, m_tp, opt);
                            return self.optimize(ctx, p, opt);
                        }
                    }
                    LogicalKind::Projection => {
                        let skip = join_type == JoinType::LeftOuterJoin
                            && skip_decorrelate_projection_for_left_outer_apply(
                                &ctx.arena, p, inner_plan,
                            );
                        if !skip {
                            let (proj_schema, proj_exprs) = {
                                let proj = ctx
                                    .arena
                                    .downcast_ref::<LogicalProjection>(inner_plan)
                                    .expect("LogicalProjection");
                                (proj.schema(&ctx.arena).clone(), proj.exprs.clone())
                            };
                            let has_fail = with_detached(ctx, p, |node, ctx| {
                                node.as_any_mut()
                                    .downcast_mut::<LogicalApply>()
                                    .expect("LogicalApply")
                                    .join
                                    .column_substitute_all(ctx, &proj_schema, &proj_exprs)
                            });
                            if !has_fail {
                                let (proj_id, proj_tp, proj_child) = {
                                    let proj = ctx
                                        .arena
                                        .downcast_mut::<LogicalProjection>(inner_plan)
                                        .expect("LogicalProjection");
                                    for expr in &mut proj.exprs {
                                        *expr = expr.decorrelate(&outer_schema);
                                    }
                                    (proj.id(), proj.tp(), proj.children()[0])
                                };
                                let (apply_id, apply_tp, apply_schema) = {
                                    let apply = ctx
                                        .arena
                                        .downcast_mut::<LogicalApply>(p)
                                        .expect("LogicalApply");
                                    apply.join.decorrelate(&outer_schema);
                                    apply.set_children(vec![outer_plan, proj_child]);
                                    (apply.id(), apply.tp(), apply.join.sp.schema_opt().cloned())
                                };
                                if !matches!(
                                    join_type,
                                    JoinType::SemiJoin
                                        | JoinType::LeftOuterSemiJoin
                                        | JoinType::AntiSemiJoin
                                        | JoinType::AntiLeftOuterSemiJoin
                                ) {
                                    let outer_cols_exprs = column2_exprs(
                                        &ctx.arena
                                            .get(outer_plan)
                                            .schema(&ctx.arena)
                                            .clone_schema()
                                            .columns,
                                    );
                                    let merged_schema = merge_schema(
                                        Some(ctx.arena.get(outer_plan).schema(&ctx.arena)),
                                        Some(ctx.arena.get(proj_child).schema(&ctx.arena)),
                                    );
                                    {
                                        let proj = ctx
                                            .arena
                                            .downcast_mut::<LogicalProjection>(inner_plan)
                                            .expect("LogicalProjection");
                                        proj.sp.set_schema(apply_schema);
                                        let mut new_exprs = outer_cols_exprs;
                                        new_exprs.append(&mut proj.exprs);
                                        proj.exprs = new_exprs;
                                    }
                                    ctx.arena
                                        .downcast_mut::<LogicalApply>(p)
                                        .expect("LogicalApply")
                                        .join
                                        .sp
                                        .set_schema(merged_schema);
                                    let (np, plan_changed) = self.optimize(ctx, p, opt)?;
                                    let (np_id, np_tp) = {
                                        let n = ctx.arena.get(np);
                                        (n.id(), n.tp())
                                    };
                                    ctx.arena
                                        .downcast_mut::<LogicalProjection>(inner_plan)
                                        .expect("LogicalProjection")
                                        .set_children(vec![np]);
                                    append_move_proj_trace_step(
                                        apply_id, apply_tp, join_type, np_id, np_tp, proj_id,
                                        proj_tp, opt,
                                    );
                                    return Ok((inner_plan, plan_changed));
                                }
                                append_remove_proj_trace_step(
                                    apply_id, apply_tp, proj_id, proj_tp, opt,
                                );
                                return self.optimize(ctx, p, opt);
                            }
                        }
                    }
                    LogicalKind::Limit => {
                        let is_semi = matches!(
                            join_type,
                            JoinType::SemiJoin
                                | JoinType::LeftOuterSemiJoin
                                | JoinType::AntiSemiJoin
                                | JoinType::AntiLeftOuterSemiJoin
                        );
                        let has_conds = {
                            let apply = ctx
                                .arena
                                .downcast_ref::<LogicalApply>(p)
                                .expect("LogicalApply");
                            !apply.join.left_conditions.is_empty()
                                || !apply.join.right_conditions.is_empty()
                                || !apply.join.other_conditions.is_empty()
                                || !apply.join.equal_conditions.is_empty()
                        };
                        if is_semi && !has_conds {
                            let (li_id, li_tp, li_offset, li_child) = {
                                let li = ctx
                                    .arena
                                    .downcast_ref::<LogicalLimit>(inner_plan)
                                    .expect("LogicalLimit");
                                (li.id(), li.tp(), li.offset, li.children()[0])
                            };
                            if li_offset == 0 {
                                ctx.arena
                                    .downcast_mut::<LogicalApply>(p)
                                    .expect("LogicalApply")
                                    .set_children(vec![outer_plan, li_child]);
                                append_remove_limit_trace_step(li_id, li_tp, opt);
                                return self.optimize(ctx, p, opt);
                            }
                        }
                    }
                    LogicalKind::Aggregation => {
                        let can_pull_up_apply = ctx
                            .arena
                            .downcast_ref::<LogicalApply>(p)
                            .expect("LogicalApply")
                            .can_pull_up_agg(&ctx.arena);
                        let can_pull_up_agg = if can_pull_up_apply {
                            ctx.arena
                                .downcast_ref::<LogicalAggregation>(inner_plan)
                                .expect("LogicalAggregation")
                                .can_pull_up(ctx)?
                        } else {
                            false
                        };
                        if can_pull_up_apply && can_pull_up_agg {
                            let (agg_id, agg_tp, agg_child, old_agg_funcs) = {
                                let agg = ctx
                                    .arena
                                    .downcast_ref::<LogicalAggregation>(inner_plan)
                                    .expect("LogicalAggregation");
                                (agg.id(), agg.tp(), agg.children()[0], agg.agg_funcs.clone())
                            };
                            let (apply_id, apply_tp, apply_schema) = {
                                let apply = ctx
                                    .arena
                                    .downcast_mut::<LogicalApply>(p)
                                    .expect("LogicalApply");
                                apply.join.join_type = JoinType::LeftOuterJoin;
                                apply.set_children(vec![outer_plan, agg_child]);
                                (apply.id(), apply.tp(), apply.join.sp.schema_opt().cloned())
                            };
                            let outer_schema_cur =
                                ctx.arena.get(outer_plan).schema(&ctx.arena).clone();
                            let inner_schema_cur =
                                ctx.arena.get(agg_child).schema(&ctx.arena).clone();
                            let gby_items = column2_exprs(&outer_schema_cur.keys[0]);

                            let mut new_agg_funcs =
                                Vec::with_capacity(outer_schema_cur.len() + old_agg_funcs.len());
                            let mut outer_cols_in_schema =
                                Vec::with_capacity(outer_schema_cur.len());
                            for col in &outer_schema_cur.columns {
                                let first = new_agg_func_desc(
                                    &*ctx.expr_ctx,
                                    ast_funcs::AggFuncFirstRow,
                                    vec![Expr::Column((**col).clone()).into_ref()],
                                    false,
                                )?;
                                let mut outer_col = (**col).clone();
                                outer_col.ret_type = Arc::clone(&first.base.ret_tp);
                                new_agg_funcs.push(first);
                                outer_cols_in_schema.push(Arc::new(outer_col));
                            }
                            let mut new_apply_schema = merge_schema(
                                Some(&new_schema(outer_cols_in_schema)),
                                Some(&inner_schema_cur),
                            )
                            .expect("merged apply schema");
                            let new_apply_len = new_apply_schema.len();
                            reset_not_null_flag(
                                &mut new_apply_schema,
                                outer_schema_cur.len(),
                                new_apply_len,
                            );
                            for agg_func in &old_agg_funcs {
                                let mut agg_args = Vec::with_capacity(agg_func.base.args.len());
                                for arg in &agg_func.base.args {
                                    match arg.as_ref() {
                                        Expr::Column(c) => {
                                            let idx = new_apply_schema.column_index(c);
                                            if idx != -1 {
                                                agg_args.push(
                                                    Expr::Column(
                                                        (*new_apply_schema.columns[idx as usize])
                                                            .clone(),
                                                    )
                                                    .into_ref(),
                                                );
                                            } else {
                                                agg_args.push(Arc::clone(arg));
                                            }
                                        }
                                        Expr::ScalarFunction(sf) => {
                                            let mut sf_clone = sf.clone();
                                            sf_clone.ret_type_mut().del_flag(NotNullFlag);
                                            agg_args
                                                .push(Expr::ScalarFunction(sf_clone).into_ref());
                                        }
                                        _ => agg_args.push(Arc::clone(arg)),
                                    }
                                }
                                let desc = new_agg_func_desc(
                                    &*ctx.expr_ctx,
                                    &agg_func.base.name,
                                    agg_args,
                                    agg_func.has_distinct,
                                )?;
                                new_agg_funcs.push(desc);
                            }
                            ctx.arena
                                .downcast_mut::<LogicalApply>(p)
                                .expect("LogicalApply")
                                .join
                                .sp
                                .set_schema(Some(new_apply_schema));
                            {
                                let agg = ctx
                                    .arena
                                    .downcast_mut::<LogicalAggregation>(inner_plan)
                                    .expect("LogicalAggregation");
                                agg.sp.set_schema(apply_schema);
                                agg.group_by_items = gby_items;
                                agg.agg_funcs = new_agg_funcs;
                            }
                            let (np, plan_changed) = self.optimize(ctx, p, opt)?;
                            let (np_id, np_tp) = {
                                let n = ctx.arena.get(np);
                                (n.id(), n.tp())
                            };
                            ctx.arena
                                .downcast_mut::<LogicalAggregation>(inner_plan)
                                .expect("LogicalAggregation")
                                .set_children(vec![np]);
                            append_pull_up_agg_trace_step(
                                apply_id,
                                apply_tp,
                                JoinType::LeftOuterJoin,
                                np_id,
                                np_tp,
                                agg_id,
                                agg_tp,
                                opt,
                            );
                            return Ok((inner_plan, plan_changed));
                        }

                        // We can pull up the equal conditions below the aggregation as the join
                        // key of the apply, if only the equal conditions contain the correlated
                        // column of this apply.
                        let agg_child = ctx.arena.get(inner_plan).children()[0];
                        if join_type == JoinType::LeftOuterJoin
                            && ctx.arena.get(agg_child).kind() == LogicalKind::Selection
                        {
                            let sel_conds = ctx
                                .arena
                                .downcast_ref::<LogicalSelection>(agg_child)
                                .expect("LogicalSelection")
                                .conditions
                                .clone();
                            let mut eq_cond_with_cor_col: Vec<ExprRef> = Vec::new();
                            let mut remained_expr: Vec<ExprRef> = Vec::new();
                            {
                                let apply = ctx
                                    .arena
                                    .downcast_ref::<LogicalApply>(p)
                                    .expect("LogicalApply");
                                for cond in &sel_conds {
                                    if let Some(expr) = apply.decor_col_from_eq_expr(ctx, cond) {
                                        debug_assert!(expr.as_scalar_function().is_some());
                                        eq_cond_with_cor_col.push(expr);
                                    } else {
                                        remained_expr.push(Arc::clone(cond));
                                    }
                                }
                            }
                            if !eq_cond_with_cor_col.is_empty() {
                                let original_expr = sel_conds;
                                ctx.arena
                                    .downcast_mut::<LogicalSelection>(agg_child)
                                    .expect("LogicalSelection")
                                    .conditions = remained_expr;
                                let outer_schema_exact =
                                    ctx.arena.get(outer_plan).schema(&ctx.arena).clone();
                                let new_cor_cols = extract_cor_columns_by_schema4_logical_plan(
                                    &ctx.arena,
                                    inner_plan,
                                    &outer_schema_exact,
                                );
                                let no_more_cor = new_cor_cols.is_empty();
                                ctx.arena
                                    .downcast_mut::<LogicalApply>(p)
                                    .expect("LogicalApply")
                                    .cor_cols = new_cor_cols;

                                if no_more_cor {
                                    let mut group_by_cols = new_schema(
                                        ctx.arena
                                            .downcast_ref::<LogicalAggregation>(inner_plan)
                                            .expect("LogicalAggregation")
                                            .get_group_by_cols(),
                                    );
                                    let mut appended_group_by_cols = new_schema(Vec::new());
                                    let mut appended_agg_funcs: Vec<AggFuncDesc> = Vec::new();

                                    ctx.arena
                                        .downcast_mut::<LogicalApply>(p)
                                        .expect("LogicalApply")
                                        .join
                                        .equal_conditions
                                        .extend(eq_cond_with_cor_col.iter().cloned());

                                    for eq_cond in &eq_cond_with_cor_col {
                                        let cloned_col = Arc::new(
                                            eq_cond
                                                .as_scalar_function()
                                                .expect("eq cond")
                                                .get_args()[1]
                                                .as_column()
                                                .expect("inner col")
                                                .clone(),
                                        );
                                        let in_agg_schema = ctx
                                            .arena
                                            .get(inner_plan)
                                            .schema(&ctx.arena)
                                            .column_index(&cloned_col)
                                            != -1;
                                        if !in_agg_schema {
                                            let new_func = new_agg_func_desc(
                                                &*ctx.expr_ctx,
                                                ast_funcs::AggFuncFirstRow,
                                                vec![
                                                    Expr::Column((*cloned_col).clone()).into_ref(),
                                                ],
                                                false,
                                            )?;
                                            let ret_tp = Arc::clone(&new_func.base.ret_tp);
                                            let agg = ctx
                                                .arena
                                                .downcast_mut::<LogicalAggregation>(inner_plan)
                                                .expect("LogicalAggregation");
                                            agg.agg_funcs.push(new_func.clone());
                                            let mut col_with_ret = (*cloned_col).clone();
                                            col_with_ret.ret_type = ret_tp;
                                            agg.sp
                                                .schema_cell_mut()
                                                .append([Arc::new(col_with_ret)]);
                                            appended_agg_funcs.push(new_func);
                                        }
                                        if !group_by_cols.contains(&cloned_col) {
                                            let agg = ctx
                                                .arena
                                                .downcast_mut::<LogicalAggregation>(inner_plan)
                                                .expect("LogicalAggregation");
                                            agg.group_by_items.push(
                                                Expr::Column((*cloned_col).clone()).into_ref(),
                                            );
                                            group_by_cols.append([Arc::clone(&cloned_col)]);
                                            appended_group_by_cols.append([cloned_col]);
                                        }
                                    }

                                    let (sel_id, sel_tp, sel_empty, sel_child) = {
                                        let sel = ctx
                                            .arena
                                            .downcast_ref::<LogicalSelection>(agg_child)
                                            .expect("LogicalSelection");
                                        (
                                            sel.id(),
                                            sel.tp(),
                                            sel.conditions.is_empty(),
                                            sel.children()[0],
                                        )
                                    };
                                    let (agg_id, agg_tp, agg_qb_offset, default_value_map) = {
                                        let agg = ctx
                                            .arena
                                            .downcast_mut::<LogicalAggregation>(inner_plan)
                                            .expect("LogicalAggregation");
                                        if sel_empty {
                                            agg.set_children(vec![sel_child]);
                                        }
                                        (
                                            agg.id(),
                                            agg.tp(),
                                            agg.query_block_offset(),
                                            self.agg_default_value_map(agg),
                                        )
                                    };
                                    if sel_empty {
                                        append_remove_selection_trace_step(
                                            agg_id, agg_tp, sel_id, sel_tp, opt,
                                        );
                                    }

                                    let (apply_id, apply_tp, apply_schema) = {
                                        let apply = ctx
                                            .arena
                                            .downcast_ref::<LogicalApply>(p)
                                            .expect("LogicalApply");
                                        (apply.id(), apply.tp(), apply.schema(&ctx.arena).clone())
                                    };
                                    if !default_value_map.is_empty() {
                                        let agg_schema_cols = ctx
                                            .arena
                                            .get(inner_plan)
                                            .schema(&ctx.arena)
                                            .columns
                                            .clone();
                                        let mut proj = LogicalProjection::init(
                                            column2_exprs(&apply_schema.columns),
                                            ctx,
                                            agg_qb_offset,
                                        );
                                        for (i, val) in default_value_map {
                                            let pos =
                                                apply_schema.column_index(&agg_schema_cols[i]);
                                            if pos >= 0 {
                                                let if_null_func = new_function(
                                                    &*ctx.expr_ctx,
                                                    ast_funcs::Ifnull,
                                                    new_field_type(TypeLonglong),
                                                    vec![
                                                        Expr::Column((*agg_schema_cols[i]).clone())
                                                            .into_ref(),
                                                        Expr::Constant(val).into_ref(),
                                                    ],
                                                )?;
                                                proj.exprs[pos as usize] = if_null_func;
                                            }
                                        }
                                        proj.sp.set_schema(Some(apply_schema));
                                        proj.set_children(vec![p]);
                                        let proj_id = proj.id();
                                        let proj_tp = proj.tp();
                                        let proj_plan_id = ctx.arena.alloc(Box::new(proj));
                                        append_add_proj_trace_step(
                                            apply_id, apply_tp, proj_id, proj_tp, opt,
                                        );
                                        p = proj_plan_id;
                                    }
                                    let (outer_id, outer_tp) = {
                                        let o = ctx.arena.get(outer_plan);
                                        (o.id(), o.tp())
                                    };
                                    append_modify_agg_trace_step(
                                        ctx,
                                        outer_id,
                                        outer_tp,
                                        apply_id,
                                        apply_tp,
                                        agg_id,
                                        agg_tp,
                                        sel_id,
                                        sel_tp,
                                        &appended_group_by_cols,
                                        &appended_agg_funcs,
                                        &eq_cond_with_cor_col,
                                        opt,
                                    );
                                    return self.optimize(ctx, p, opt);
                                }

                                // Roll back temporary removal of equal conditions.
                                ctx.arena
                                    .downcast_mut::<LogicalSelection>(agg_child)
                                    .expect("LogicalSelection")
                                    .conditions = original_expr;
                                let restored_cor_cols = extract_cor_columns_by_schema4_logical_plan(
                                    &ctx.arena,
                                    inner_plan,
                                    &outer_schema_exact,
                                );
                                ctx.arena
                                    .downcast_mut::<LogicalApply>(p)
                                    .expect("LogicalApply")
                                    .cor_cols = restored_cor_cols;
                            }
                        }
                    }
                    LogicalKind::Sort => {
                        // Since we only pull up Selection, Projection, Aggregation, MaxOneRow,
                        // the top level Sort has no effect on the subquery's result.
                        let (sort_id, sort_tp, sort_child) = {
                            let sort = ctx
                                .arena
                                .downcast_ref::<LogicalSort>(inner_plan)
                                .expect("LogicalSort");
                            (sort.id(), sort.tp(), sort.children()[0])
                        };
                        ctx.arena
                            .downcast_mut::<LogicalApply>(p)
                            .expect("LogicalApply")
                            .set_children(vec![outer_plan, sort_child]);
                        append_remove_sort_trace_step(sort_id, sort_tp, opt);
                        return self.optimize(ctx, p, opt);
                    }
                    _ => {}
                }
            }
        }

        // NoOptimize:
        // CTE's logical optimization is independent.
        if ctx.arena.get(p).kind() == LogicalKind::CTE {
            return Ok((p, plan_changed));
        }
        let children: Vec<PlanId> = ctx.arena.get(p).children().to_vec();
        let mut new_children = Vec::with_capacity(children.len());
        let mut changed = plan_changed;
        for child in children {
            let (np, child_changed) = self.optimize(ctx, child, opt)?;
            changed = child_changed;
            new_children.push(np);
        }
        ctx.arena.get_mut(p).set_children(new_children);
        Ok((p, changed))
    }

    /// Name implements `base.LogicalOptRule`.
    // go: DecorrelateSolver.Name L1
    fn name(&self) -> &'static str {
        "decorrelate"
    }
}

// go: appendApplySimplifiedTraceStep L1
fn append_apply_simplified_trace_step(
    apply_id: i32,
    apply_tp: &str,
    join_id: i32,
    opt: &LogicalOptimizeOp,
) {
    let action = || format!("{TYPE_APPLY}_{apply_id} simplified into {TYPE_JOIN}_{join_id}");
    let reason = || {
        format!(
            "{apply_tp}_{apply_id} hasn't any corelated column, thus the inner plan is non-correlated"
        )
    };
    opt.append_step_to_current(apply_id as isize, apply_tp, reason, action);
}

// go: appendRemoveSelectionTraceStep L1
fn append_remove_selection_trace_step(
    parent_id: i32,
    parent_tp: &str,
    sel_id: i32,
    sel_tp: &str,
    opt: &LogicalOptimizeOp,
) {
    let action = || format!("{sel_tp}_{sel_id} removed from plan tree");
    let reason =
        || format!("{sel_tp}_{sel_id}'s conditions have been pushed into {parent_tp}_{parent_id}");
    opt.append_step_to_current(sel_id as isize, sel_tp, reason, action);
}

// go: appendRemoveMaxOneRowTraceStep L1
fn append_remove_max_one_row_trace_step(m_id: i32, m_tp: &str, opt: &LogicalOptimizeOp) {
    let action = || format!("{m_tp}_{m_id} removed from plan tree");
    let reason = String::new;
    opt.append_step_to_current(m_id as isize, m_tp, reason, action);
}

// go: appendRemoveLimitTraceStep L1
fn append_remove_limit_trace_step(limit_id: i32, limit_tp: &str, opt: &LogicalOptimizeOp) {
    let action = || format!("{limit_tp}_{limit_id} removed from plan tree");
    let reason = || {
        format!(
            "{limit_tp}_{limit_id} in 'exists' subquery need to remove in order to keep plan optimal"
        )
    };
    opt.append_step_to_current(limit_id as isize, limit_tp, reason, action);
}

// go: appendRemoveProjTraceStep L1
fn append_remove_proj_trace_step(
    apply_id: i32,
    apply_tp: &str,
    proj_id: i32,
    proj_tp: &str,
    opt: &LogicalOptimizeOp,
) {
    let action = || format!("{proj_tp}_{proj_id} removed from plan tree");
    let reason =
        || format!("{proj_tp}_{proj_id}'s columns all substituted into {apply_tp}_{apply_id}");
    opt.append_step_to_current(proj_id as isize, proj_tp, reason, action);
}

// go: appendMoveProjTraceStep L1
#[allow(clippy::too_many_arguments)]
fn append_move_proj_trace_step(
    apply_id: i32,
    apply_tp: &str,
    join_type: JoinType,
    np_id: i32,
    np_tp: &str,
    proj_id: i32,
    proj_tp: &str,
    opt: &LogicalOptimizeOp,
) {
    let action = || format!("{proj_tp}_{proj_id} is moved as {np_tp}_{np_id}'s parent");
    let reason = || {
        format!(
            "{apply_tp}_{apply_id}'s join type is {}, not semi join",
            join_type.string()
        )
    };
    opt.append_step_to_current(proj_id as isize, proj_tp, reason, action);
}

// go: appendRemoveSortTraceStep L1
fn append_remove_sort_trace_step(sort_id: i32, sort_tp: &str, opt: &LogicalOptimizeOp) {
    let action = || format!("{sort_tp}_{sort_id} removed from plan tree");
    let reason = String::new;
    opt.append_step_to_current(sort_id as isize, sort_tp, reason, action);
}

// go: appendPullUpAggTraceStep L1
#[allow(clippy::too_many_arguments)]
fn append_pull_up_agg_trace_step(
    apply_id: i32,
    apply_tp: &str,
    apply_join_type: JoinType,
    np_id: i32,
    np_tp: &str,
    agg_id: i32,
    agg_tp: &str,
    opt: &LogicalOptimizeOp,
) {
    let action = || {
        format!(
            "{agg_tp}_{agg_id} pulled up as {np_tp}_{np_id}'s parent, and {apply_tp}_{apply_id}'s join type becomes {}",
            apply_join_type.string()
        )
    };
    let reason = || {
        format!(
            "{agg_tp}_{agg_id}'s functions haven't any group by items and {apply_tp}_{apply_id}'s join type isn't {} or {}, and hasn't any conditions",
            JoinType::InnerJoin.string(),
            JoinType::LeftOuterJoin.string()
        )
    };
    opt.append_step_to_current(agg_id as isize, agg_tp, reason, action);
}

// go: appendAddProjTraceStep L1
fn append_add_proj_trace_step(
    apply_id: i32,
    apply_tp: &str,
    proj_id: i32,
    proj_tp: &str,
    opt: &LogicalOptimizeOp,
) {
    let action = || format!("{proj_tp}_{proj_id} is added as {apply_tp}_{apply_id}'s parent");
    let reason = String::new;
    opt.append_step_to_current(proj_id as isize, proj_tp, reason, action);
}

// go: appendModifyAggTraceStep L1
#[allow(clippy::too_many_arguments)]
fn append_modify_agg_trace_step(
    ctx: &PlanCtx<'_>,
    outer_id: i32,
    outer_tp: &str,
    apply_id: i32,
    apply_tp: &str,
    agg_id: i32,
    agg_tp: &str,
    sel_id: i32,
    sel_tp: &str,
    appended_group_by_cols: &Schema,
    appended_agg_funcs: &[AggFuncDesc],
    eq_cond_with_cor_col: &[ExprRef],
    opt: &LogicalOptimizeOp,
) {
    let eval_ctx = ctx.eval_ctx();
    let action = || {
        let mut buf = format!("{agg_tp}_{agg_id}'s groupby items added [");
        for (i, col) in appended_group_by_cols.columns.iter().enumerate() {
            if i > 0 {
                buf.push(',');
            }
            buf.push_str(&String::from_utf8_lossy(
                &col.string_with_ctx(&*eval_ctx, RedactLogDisable),
            ));
        }
        buf.push_str("], and functions added [");
        for (i, f) in appended_agg_funcs.iter().enumerate() {
            if i > 0 {
                buf.push(',');
            }
            buf.push_str(&String::from_utf8_lossy(
                &f.string_with_ctx(&*eval_ctx, RedactLogDisable),
            ));
        }
        buf.push_str(&format!(
            "], and {apply_tp}_{apply_id}'s conditions added ["
        ));
        for (i, cond) in eq_cond_with_cor_col.iter().enumerate() {
            if i > 0 {
                buf.push(',');
            }
            buf.push_str(&String::from_utf8_lossy(
                &cond.string_with_ctx(&*eval_ctx, RedactLogDisable),
            ));
        }
        buf.push(']');
        buf
    };
    let reason = || {
        let mut buf = format!("{sel_tp}_{sel_id}'s equal conditions [");
        for (i, cond) in eq_cond_with_cor_col.iter().enumerate() {
            if i > 0 {
                buf.push(',');
            }
            buf.push_str(&String::from_utf8_lossy(
                &cond.string_with_ctx(&*eval_ctx, RedactLogDisable),
            ));
        }
        buf.push_str(&format!(
            "] are correlated to {outer_tp}_{outer_id} and pulled up as {apply_tp}_{apply_id}'s join key"
        ));
        buf
    };
    opt.append_step_to_current(agg_id as isize, agg_tp, reason, action);
}

/// Return true if we should skip decorrelation for LeftOuterApply + Projection.
// go: skipDecorrelateProjectionForLeftOuterApply L1 [M-PLAN]
fn skip_decorrelate_projection_for_left_outer_apply(
    arena: &PlanArena,
    apply_id: PlanId,
    proj_id: PlanId,
) -> bool {
    let proj = arena
        .downcast_ref::<LogicalProjection>(proj_id)
        .expect("LogicalProjection");
    let mut all_const = !proj.exprs.is_empty();
    for expr in &proj.exprs {
        if !extract_cor_columns(expr).is_empty()
            || !extract_column_set(std::slice::from_ref(expr)).is_empty()
        {
            all_const = false;
            break;
        }
    }
    if all_const {
        return true;
    }

    let outer_plan = arena.get(apply_id).children()[0];
    let outer_schema = arena.get(outer_plan).schema(arena);
    for expr in &proj.exprs {
        let cols = extract_columns(expr);
        if outer_schema.columns_indices(&cols).is_some() {
            return true;
        }
    }
    false
}
