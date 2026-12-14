//! go-file: pkg/planner/core/rule_generate_column_substitute.go
//!
//! `GcSubstituter`: substitutes expressions matching an indexed virtual generated column
//! in `WHERE` (`LogicalSelection`), `SELECT` (`LogicalProjection`), `ORDER BY`
//! (`LogicalSort`), and `GROUP BY` / aggregates (`LogicalAggregation`) so index paths
//! over the generated column can be used (block `D09.13`).

use std::collections::HashSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::RedactLogDisable;
use tidb_expression::ast_funcs as ast;
use tidb_expression::constant_fold::maybe_over_optimized4_plan_cache;
use tidb_expression::{Column, Expr, ExprRef, Schema};
use tidb_parser::types::EvalType;

use crate::arena::PlanId;
use crate::base::{LogicalKind, LogicalOptRule, LogicalPlan};
use crate::hint::hint::PreferTiFlash;
use crate::logicalop::{
    DataSource, LogicalAggregation, LogicalProjection, LogicalSelection, LogicalSort,
};
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// GcSubstituter is used to substitute expressions to indexed virtual generated columns
/// in `WHERE`, `GROUP BY`, `ORDER BY`, and field list clauses.
#[derive(Clone, Copy, Debug, Default)]
pub struct GcSubstituter;

/// ExprColumnMap maps each indexed virtual generated column's expression to that column.
/// Stored as an insertion-ordered `Vec` deduplicated by column `unique_id` for deterministic
/// iteration order (`M-MAPORDER`).
pub type ExprColumnMap = Vec<(ExprRef, Arc<Column>)>;

impl LogicalOptRule for GcSubstituter {
    /// Optimize implements `base.LogicalOptRule`.
    // go: GcSubstituter.Optimize L1 [M-PLAN, M-CTX, M-MAPORDER]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        lp: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        let mut expr_to_column: ExprColumnMap = Vec::new();
        collect_generate_column(ctx, lp, &mut expr_to_column);
        if expr_to_column.is_empty() {
            return Ok((lp, plan_changed));
        }
        let lp = self.substitute(ctx, lp, &expr_to_column, opt);
        Ok((lp, plan_changed))
    }

    /// Name implements `base.LogicalOptRule`.
    // go: GcSubstituter.Name L1
    fn name(&self) -> &'static str {
        "generate_column_substitute"
    }
}

/// collectGenerateColumn collects indexed virtual generated columns from every `DataSource`
/// below `lp` (stopping at `LogicalCTE` and skipping `PreferTiFlash` sources).
// go: collectGenerateColumn L1 [M-PLAN, M-CTX, M-MAPORDER]
pub(crate) fn collect_generate_column(
    ctx: &PlanCtx<'_>,
    lp: PlanId,
    expr_to_column: &mut ExprColumnMap,
) {
    let mut seen_col_uids: HashSet<i64> = expr_to_column.iter().map(|(_, c)| c.unique_id).collect();
    collect_generate_column_inner(ctx, lp, expr_to_column, &mut seen_col_uids);
}

// glue: recursive helper for collectGenerateColumn over LogicalPlan
fn collect_generate_column_inner(
    ctx: &PlanCtx<'_>,
    lp: PlanId,
    expr_to_column: &mut ExprColumnMap,
    seen_col_uids: &mut HashSet<i64>,
) {
    let node = ctx.arena.get(lp);
    if node.kind() == LogicalKind::CTE {
        return;
    }
    for &child in node.children() {
        collect_generate_column_inner(ctx, child, expr_to_column, seen_col_uids);
    }
    let Some(ds) = node.as_any().downcast_ref::<DataSource>() else {
        return;
    };
    if ds.prefer_store_type & PreferTiFlash != 0 {
        return;
    }
    let ectx = ctx.eval_ctx();
    let table_cols = ds.table_info.columns.as_deref().unwrap_or(&[]);
    let ds_schema_cols = &ds.schema(&ctx.arena).columns;
    for p in &ds.all_possible_access_paths {
        if p.is_table_path() {
            continue;
        }
        let Some(idx_info) = p.index.as_deref() else {
            continue;
        };
        for idx_part in idx_info.columns.as_deref().unwrap_or(&[]) {
            let Some(col_info) = table_cols.get(idx_part.offset as usize) else {
                continue;
            };
            if col_info.is_generated() && !col_info.generated_stored {
                let Some(col) = ds_schema_cols.iter().find(|c| c.id == col_info.id) else {
                    continue;
                };
                if let Some(virtual_expr) = &col.virtual_expr
                    && col.get_type().partial_equal(
                        &virtual_expr.get_type(&*ectx),
                        ctx.vars.enable_unsafe_substitute,
                    )
                    && seen_col_uids.insert(col.unique_id)
                {
                    expr_to_column.push((Arc::clone(virtual_expr), Arc::clone(col)));
                }
            }
        }
    }
}

// go: tryToSubstituteExpr L1 [M-PLAN, M-CTX]
#[allow(clippy::too_many_arguments)]
fn try_to_substitute_expr(
    ctx: &PlanCtx<'_>,
    expr: &mut ExprRef,
    lp_id: isize,
    lp_tp: &str,
    candidate_expr: &ExprRef,
    tp: EvalType,
    schema: &Schema,
    col: &Arc<Column>,
    opt: &LogicalOptimizeOp,
) -> bool {
    let ectx = ctx.eval_ctx();
    if expr.equal(&*ectx, candidate_expr)
        && candidate_expr.get_type(&*ectx).eval_type() == tp
        && schema.column_index(col) != -1
    {
        if maybe_over_optimized4_plan_cache(&*ctx.expr_ctx, std::slice::from_ref(expr)) {
            ctx.expr_ctx.set_skip_plan_cache(
                "generated column substitution with mutable constants can affect index selection",
            );
        }
        *expr = Arc::new(Expr::Column((**col).clone()));
        append_substitute_column_step(ctx, lp_id, lp_tp, candidate_expr, col, opt);
        return true;
    }
    false
}

// go: appendSubstituteColumnStep L1 [M-PLAN, M-CTX]
fn append_substitute_column_step(
    ctx: &PlanCtx<'_>,
    lp_id: isize,
    lp_tp: &str,
    candidate_expr: &ExprRef,
    col: &Column,
    opt: &LogicalOptimizeOp,
) {
    let ectx = ctx.eval_ctx();
    let reason = String::new;
    let action = || {
        let mut buf = String::from("expression:");
        buf.push_str(&String::from_utf8_lossy(
            &candidate_expr.string_with_ctx(&*ectx, RedactLogDisable),
        ));
        buf.push_str(" substituted by");
        buf.push_str(" column:");
        buf.push_str(&String::from_utf8_lossy(
            &col.string_with_ctx(&*ectx, RedactLogDisable),
        ));
        buf
    };
    opt.append_step_to_current(lp_id, lp_tp, reason, action);
}

/// SubstituteExpression is exported for tests/benchmarks.
// go: SubstituteExpression L1 [M-PLAN, M-CTX, M-MAPORDER]
pub fn substitute_expression_exported(
    ctx: &PlanCtx<'_>,
    cond: &mut ExprRef,
    lp_id: isize,
    lp_tp: &str,
    expr_to_column: &ExprColumnMap,
    schema: &Schema,
    opt: &LogicalOptimizeOp,
) -> bool {
    substitute_expression(ctx, cond, lp_id, lp_tp, expr_to_column, schema, opt)
}

// go: substituteExpression L1 [M-PLAN, M-CTX, M-MAPORDER]
fn substitute_expression(
    ctx: &PlanCtx<'_>,
    cond: &mut ExprRef,
    lp_id: isize,
    lp_tp: &str,
    expr_to_column: &ExprColumnMap,
    schema: &Schema,
    opt: &LogicalOptimizeOp,
) -> bool {
    let Expr::ScalarFunction(sf) = cond.as_ref() else {
        return false;
    };
    let mut args = sf.get_args().to_vec();
    let mut changed = false;
    let ectx = ctx.eval_ctx();
    match sf.func_name.l.as_str() {
        ast::EQ | ast::LT | ast::LE | ast::GT | ast::GE => {
            if args.len() >= 2 {
                let tp0 = args[0].get_type(&*ectx).eval_type();
                for (candidate_expr, column) in expr_to_column {
                    if try_to_substitute_expr(
                        ctx,
                        &mut args[1],
                        lp_id,
                        lp_tp,
                        candidate_expr,
                        tp0,
                        schema,
                        column,
                        opt,
                    ) {
                        changed = true;
                    }
                }
                let tp1 = args[1].get_type(&*ectx).eval_type();
                for (candidate_expr, column) in expr_to_column {
                    if try_to_substitute_expr(
                        ctx,
                        &mut args[0],
                        lp_id,
                        lp_tp,
                        candidate_expr,
                        tp1,
                        schema,
                        column,
                        opt,
                    ) {
                        changed = true;
                    }
                }
            }
        }
        ast::In => {
            if args.len() >= 2 {
                let tp = args[1].get_type(&*ectx).eval_type();
                let can_substitute = args[1..]
                    .iter()
                    .all(|a| a.get_type(&*ectx).eval_type() == tp);
                if can_substitute {
                    for (candidate_expr, column) in expr_to_column {
                        if try_to_substitute_expr(
                            ctx,
                            &mut args[0],
                            lp_id,
                            lp_tp,
                            candidate_expr,
                            tp,
                            schema,
                            column,
                            opt,
                        ) {
                            changed = true;
                        }
                    }
                }
            }
        }
        ast::Like => {
            if args.len() >= 2 {
                let tp = args[1].get_type(&*ectx).eval_type();
                for (candidate_expr, column) in expr_to_column {
                    if try_to_substitute_expr(
                        ctx,
                        &mut args[0],
                        lp_id,
                        lp_tp,
                        candidate_expr,
                        tp,
                        schema,
                        column,
                        opt,
                    ) {
                        changed = true;
                    }
                }
            }
        }
        ast::LogicOr | ast::LogicAnd => {
            if args.len() >= 2 {
                if substitute_expression(
                    ctx,
                    &mut args[0],
                    lp_id,
                    lp_tp,
                    expr_to_column,
                    schema,
                    opt,
                ) {
                    changed = true;
                }
                if substitute_expression(
                    ctx,
                    &mut args[1],
                    lp_id,
                    lp_tp,
                    expr_to_column,
                    schema,
                    opt,
                ) {
                    changed = true;
                }
            }
        }
        ast::UnaryNot if !args.is_empty() => {
            changed =
                substitute_expression(ctx, &mut args[0], lp_id, lp_tp, expr_to_column, schema, opt);
        }
        _ => {}
    }
    if changed {
        let mut new_sf = sf.clone();
        new_sf.function.args = args;
        new_sf.clean_hash_code();
        *cond = Arc::new(Expr::ScalarFunction(new_sf));
    }
    changed
}

impl GcSubstituter {
    // go: GcSubstituter.substitute L1 [M-PLAN, M-CTX, M-MAPORDER]
    fn substitute(
        &self,
        ctx: &mut PlanCtx<'_>,
        lp: PlanId,
        expr_to_column: &ExprColumnMap,
        opt: &LogicalOptimizeOp,
    ) -> PlanId {
        let (kind, lp_id, lp_tp, children) = {
            let node = ctx.arena.get(lp);
            (
                node.kind(),
                node.id() as isize,
                node.tp().to_owned(),
                node.children().to_vec(),
            )
        };
        match kind {
            LogicalKind::Selection => {
                let schema = ctx.arena.get(lp).schema(&ctx.arena).clone_schema();
                let mut conds = ctx
                    .arena
                    .downcast_ref::<LogicalSelection>(lp)
                    .expect("LogicalSelection")
                    .conditions
                    .clone();
                for cond in &mut conds {
                    substitute_expression(ctx, cond, lp_id, &lp_tp, expr_to_column, &schema, opt);
                }
                ctx.arena
                    .downcast_mut::<LogicalSelection>(lp)
                    .expect("LogicalSelection")
                    .conditions = conds;
            }
            LogicalKind::Projection => {
                if let Some(&child) = children.first() {
                    let child_schema = ctx.arena.get(child).schema(&ctx.arena).clone_schema();
                    let mut exprs = ctx
                        .arena
                        .downcast_ref::<LogicalProjection>(lp)
                        .expect("LogicalProjection")
                        .exprs
                        .clone();
                    let ectx = ctx.eval_ctx();
                    for expr in &mut exprs {
                        let tp = expr.get_type(&*ectx).eval_type();
                        for (candidate_expr, column) in expr_to_column {
                            try_to_substitute_expr(
                                ctx,
                                expr,
                                lp_id,
                                &lp_tp,
                                candidate_expr,
                                tp,
                                &child_schema,
                                column,
                                opt,
                            );
                        }
                    }
                    ctx.arena
                        .downcast_mut::<LogicalProjection>(lp)
                        .expect("LogicalProjection")
                        .exprs = exprs;
                }
            }
            LogicalKind::Sort => {
                let schema = ctx.arena.get(lp).schema(&ctx.arena).clone_schema();
                let mut by_items = ctx
                    .arena
                    .downcast_ref::<LogicalSort>(lp)
                    .expect("LogicalSort")
                    .by_items
                    .clone();
                let ectx = ctx.eval_ctx();
                for item in &mut by_items {
                    let tp = item.expr.get_type(&*ectx).eval_type();
                    for (candidate_expr, column) in expr_to_column {
                        try_to_substitute_expr(
                            ctx,
                            &mut item.expr,
                            lp_id,
                            &lp_tp,
                            candidate_expr,
                            tp,
                            &schema,
                            column,
                            opt,
                        );
                    }
                }
                ctx.arena
                    .downcast_mut::<LogicalSort>(lp)
                    .expect("LogicalSort")
                    .by_items = by_items;
            }
            LogicalKind::Aggregation => {
                let schema = ctx.arena.get(lp).schema(&ctx.arena).clone_schema();
                let (mut agg_funcs, mut group_by_items) = {
                    let agg = ctx
                        .arena
                        .downcast_ref::<LogicalAggregation>(lp)
                        .expect("LogicalAggregation");
                    (agg.agg_funcs.clone(), agg.group_by_items.clone())
                };
                let ectx = ctx.eval_ctx();
                for agg_func in &mut agg_funcs {
                    for arg in &mut agg_func.args {
                        let tp = arg.get_type(&*ectx).eval_type();
                        for (candidate_expr, column) in expr_to_column {
                            try_to_substitute_expr(
                                ctx,
                                arg,
                                lp_id,
                                &lp_tp,
                                candidate_expr,
                                tp,
                                &schema,
                                column,
                                opt,
                            );
                        }
                    }
                }
                for item in &mut group_by_items {
                    let tp = item.get_type(&*ectx).eval_type();
                    for (candidate_expr, column) in expr_to_column {
                        try_to_substitute_expr(
                            ctx,
                            item,
                            lp_id,
                            &lp_tp,
                            candidate_expr,
                            tp,
                            &schema,
                            column,
                            opt,
                        );
                    }
                }
                let agg = ctx
                    .arena
                    .downcast_mut::<LogicalAggregation>(lp)
                    .expect("LogicalAggregation");
                agg.agg_funcs = agg_funcs;
                agg.group_by_items = group_by_items;
            }
            _ => {}
        }
        for child in children {
            self.substitute(ctx, child, expr_to_column, opt);
        }
        lp
    }
}
