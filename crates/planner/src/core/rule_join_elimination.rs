//! go-file: pkg/planner/core/rule_join_elimination.go
//!
//! `OuterJoinEliminator` (block D09.10, join reorder and join elimination; spec
//! `specs/D09.10-join-reorder/spec.md` §1).
//!
//! - Go reuses the `parentCols` / `aggCols` buffers across the recursion (`parentCols[:0]`,
//!   `GetDupAgnosticAggCols`'s `oldAggCols[:0]`); each level here owns its vectors. The
//!   aliasing is not observable (spec §4.7).
//! - `LogicalCTE` is not in `LogicalKind` yet (D09.5): Go's CTE check at the top of
//!   `doOptimize` comes with that operator (spec §2).

use std::collections::HashSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::RedactLogDisable;
use tidb_expression::util::extract_columns;
use tidb_expression::{Column, Schema, new_schema};
use tidb_parser::ast::funcs as ast;

use crate::arena::PlanId;
use crate::base::{LogicalKind, LogicalOptRule, LogicalPlan};
use crate::logicalop::{DataSource, JoinType, LogicalAggregation, LogicalJoin, LogicalProjection};
use crate::planctx::PlanCtx;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::optimizetrace::LogicalOptimizeOp;

/// OuterJoinEliminator is used to eliminate outer join.
#[derive(Clone, Copy, Debug, Default)]
pub struct OuterJoinEliminator;

impl OuterJoinEliminator {
    /// tryToEliminateOuterJoin will eliminate outer join plan base on the following rules
    ///  1. outer join elimination: For example left outer join, if the parent doesn't use the
    ///     columns from right table and the join key of right table(the inner table) is a unique
    ///     key of the right table. the left outer join can be eliminated.
    ///  2. outer join elimination with duplicate agnostic aggregate functions: For example left outer join.
    ///     If the parent only use the columns from left table with 'distinct' label. The left outer join can
    ///     be eliminated.
    // go: OuterJoinEliminator.tryToEliminateOuterJoin L1 [M-PLAN]
    fn try_to_eliminate_outer_join(
        &self,
        ctx: &PlanCtx<'_>,
        p: PlanId,
        agg_cols: &[Arc<Column>],
        parent_cols: &[Arc<Column>],
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let join = ctx
            .arena
            .get(p)
            .as_any()
            .downcast_ref::<LogicalJoin>()
            .expect("a LogicalJoin");
        let inner_child_idx = match join.join_type {
            JoinType::LeftOuterJoin => 1,
            JoinType::RightOuterJoin => 0,
            _ => return Ok((p, false)),
        };

        let outer_plan = join.children()[1 ^ inner_child_idx];
        let inner_plan = join.children()[inner_child_idx];

        // in case of count(*) FROM R LOJ S, the parentCols is empty, but
        // still need to proceed to check whether we can eliminate outer join.
        // In fact, we only care about whether there is any column from inner
        // table, if there is none, we are good.
        if !parent_cols.is_empty() {
            let mut outer_unique_ids = HashSet::new();
            for outer_col in &ctx.arena.get(outer_plan).schema(&ctx.arena).columns {
                outer_unique_ids.insert(outer_col.unique_id);
            }
            let matched = is_cols_all_from_outer_table(parent_cols, &outer_unique_ids);
            if !matched {
                return Ok((p, false));
            }
        }

        if !agg_cols.is_empty() {
            let mut inner_unique_ids = HashSet::new();
            for inner_col in &ctx.arena.get(inner_plan).schema(&ctx.arena).columns {
                inner_unique_ids.insert(inner_col.unique_id);
            }
            // Check if any column is from the inner table.
            // If any column is from the inner table, we cannot eliminate the outer join.
            let inner_found = is_col_from_inner_table(agg_cols, &inner_unique_ids);
            if !inner_found {
                append_outer_join_eliminate_aggregation_trace_step(
                    ctx,
                    trace_id(join),
                    trace_id(ctx.arena.get(outer_plan)),
                    agg_cols,
                    opt,
                );
                return Ok((outer_plan, true));
            }
        }
        // outer join elimination without duplicate agnostic aggregate functions
        let inner_join_keys = self.extract_inner_join_keys(join, inner_child_idx);
        let contain =
            self.is_inner_join_keys_contain_unique_key(ctx, inner_plan, &inner_join_keys)?;
        if contain {
            append_outer_join_eliminate_trace_step(
                ctx,
                trace_id(join),
                trace_id(ctx.arena.get(outer_plan)),
                parent_cols,
                &inner_join_keys,
                opt,
            );
            return Ok((outer_plan, true));
        }
        let contain = self.is_inner_join_keys_contain_index(ctx, inner_plan, &inner_join_keys)?;
        if contain {
            append_outer_join_eliminate_trace_step(
                ctx,
                trace_id(join),
                trace_id(ctx.arena.get(outer_plan)),
                parent_cols,
                &inner_join_keys,
                opt,
            );
            return Ok((outer_plan, true));
        }

        Ok((p, false))
    }

    /// extract join keys as a schema for inner child of a outer join
    // go: OuterJoinEliminator.extractInnerJoinKeys L1
    fn extract_inner_join_keys(&self, join: &LogicalJoin, inner_child_idx: usize) -> Schema {
        let mut join_keys = Vec::with_capacity(join.equal_conditions.len());
        for eq_cond in &join.equal_conditions {
            let arg = &eq_cond
                .as_scalar_function()
                .expect("an equal condition is a scalar function")
                .get_args()[inner_child_idx];
            join_keys.push(Arc::new(
                arg.as_column()
                    .expect("an equal condition argument is a column")
                    .clone(),
            ));
        }
        new_schema(join_keys)
    }

    /// check whether one of unique keys sets is contained by inner join keys
    // go: OuterJoinEliminator.isInnerJoinKeysContainUniqueKey L1 [M-PLAN]
    fn is_inner_join_keys_contain_unique_key(
        &self,
        ctx: &PlanCtx<'_>,
        inner_plan: PlanId,
        join_keys: &Schema,
    ) -> Result<bool, Error> {
        for key_info in &ctx.arena.get(inner_plan).schema(&ctx.arena).keys {
            let mut join_keys_contain_key_info = true;
            for col in key_info {
                if !join_keys.contains(col) {
                    join_keys_contain_key_info = false;
                    break;
                }
            }
            if join_keys_contain_key_info {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// check whether one of index sets is contained by inner join index
    // go: OuterJoinEliminator.isInnerJoinKeysContainIndex L1 [M-PLAN]
    fn is_inner_join_keys_contain_index(
        &self,
        ctx: &PlanCtx<'_>,
        inner_plan: PlanId,
        join_keys: &Schema,
    ) -> Result<bool, Error> {
        let Some(ds) = ctx
            .arena
            .get(inner_plan)
            .as_any()
            .downcast_ref::<DataSource>()
        else {
            return Ok(false);
        };
        for path in &ds.all_possible_access_paths {
            if path.is_int_handle_path
                || !path.index.as_ref().is_some_and(|idx| idx.unique)
                || path.idx_cols.is_empty()
            {
                continue;
            }
            let mut join_keys_contain_index = true;
            for idx_col in &path.idx_cols {
                if !join_keys.contains(idx_col) {
                    join_keys_contain_index = false;
                    break;
                }
            }
            if join_keys_contain_index {
                return Ok(true);
            }
        }
        Ok(false)
    }

    // go: OuterJoinEliminator.doOptimize L2 (each level owns its parentCols / aggCols vectors, spec §4.7)
    fn do_optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        mut agg_cols: Vec<Arc<Column>>,
        mut parent_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        // CTE's logical optimization is independent.
        if ctx.arena.get(p).kind() == LogicalKind::CTE {
            return Ok(p);
        }
        while ctx.arena.get(p).kind() == LogicalKind::Join {
            let (new_p, is_eliminated) =
                self.try_to_eliminate_outer_join(ctx, p, &agg_cols, &parent_cols, opt)?;
            p = new_p;
            if !is_eliminated {
                break;
            }
        }

        let node = ctx.arena.get(p);
        match node.kind() {
            LogicalKind::Projection => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalProjection>()
                    .expect("a LogicalProjection");
                parent_cols.clear();
                for expr in &x.exprs {
                    parent_cols.extend(extract_columns(expr));
                }
            }
            LogicalKind::Aggregation => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalAggregation>()
                    .expect("a LogicalAggregation");
                parent_cols.clear();
                for group_by_item in &x.group_by_items {
                    parent_cols.extend(extract_columns(group_by_item));
                }
                for agg_desc in &x.agg_funcs {
                    for expr in &agg_desc.base.args {
                        parent_cols.extend(extract_columns(expr));
                    }
                    for by_item in &agg_desc.order_by_items {
                        parent_cols.extend(extract_columns(&by_item.expr));
                    }
                }
            }
            _ => {
                parent_cols.clear();
                parent_cols.extend(node.schema(&ctx.arena).columns.iter().cloned());
            }
        }

        if let (true, new_cols) = get_dup_agnostic_agg_cols(ctx, p, agg_cols.clone()) {
            agg_cols = new_cols;
        }

        let children = ctx.arena.get(p).children().to_vec();
        for (i, child) in children.into_iter().enumerate() {
            let new_child =
                self.do_optimize(ctx, child, agg_cols.clone(), parent_cols.clone(), opt)?;
            ctx.arena.get_mut(p).set_child(i, new_child);
        }
        Ok(p)
    }
}

/// IsColsAllFromOuterTable check whether the cols all from outer plan
// go: IsColsAllFromOuterTable L1
pub fn is_cols_all_from_outer_table(cols: &[Arc<Column>], outer_unique_ids: &HashSet<i64>) -> bool {
    // There are two cases "return false" here:
    // 1. If cols represents aggCols, then "len(cols) == 0" means not all aggregate functions are duplicate agnostic before.
    // 2. If cols represents parentCols, then "len(cols) == 0" means no parent logical plan of this join plan.
    if cols.is_empty() {
        return false;
    }
    for col in cols {
        if !outer_unique_ids.contains(&col.unique_id) {
            return false;
        }
    }
    true
}

/// IsColFromInnerTable checks whether any column is from inner table.
// go: IsColFromInnerTable L1
pub fn is_col_from_inner_table(cols: &[Arc<Column>], inner_unique_ids: &HashSet<i64>) -> bool {
    for col in cols {
        if inner_unique_ids.contains(&col.unique_id) {
            return true;
        }
    }
    false
}

/// GetDupAgnosticAggCols checks whether a base.LogicalPlan is LogicalAggregation.
/// It extracts all the columns from the duplicate agnostic aggregate functions.
/// The returned column set is empty if not all the aggregate functions are duplicate agnostic.
/// Only the following functions are considered to be duplicate agnostic:
///  1. MAX(arg)
///  2. MIN(arg)
///  3. FIRST_ROW(arg)
///  4. Other agg functions with DISTINCT flag, like SUM(DISTINCT arg)
// go: GetDupAgnosticAggCols L2 (the old buffer is taken by value and cleared; spec §4.7)
pub fn get_dup_agnostic_agg_cols(
    ctx: &PlanCtx<'_>,
    p: PlanId,
    old_agg_cols: Vec<Arc<Column>>, // Reuse the original buffer.
) -> (bool, Vec<Arc<Column>>) {
    let Some(agg) = ctx
        .arena
        .get(p)
        .as_any()
        .downcast_ref::<LogicalAggregation>()
    else {
        return (false, Vec::new());
    };
    let mut new_agg_cols = old_agg_cols;
    new_agg_cols.clear();
    for agg_desc in &agg.agg_funcs {
        if !agg_desc.has_distinct
            && agg_desc.base.name != ast::AggFuncFirstRow
            && agg_desc.base.name != ast::AggFuncMax
            && agg_desc.base.name != ast::AggFuncMin
            && agg_desc.base.name != ast::AggFuncApproxCountDistinct
        {
            // If not all aggregate functions are duplicate agnostic,
            // we should clean the aggCols, so `return true, newAggCols[:0]`.
            new_agg_cols.clear();
            return (true, new_agg_cols);
        }
        for expr in &agg_desc.base.args {
            new_agg_cols.extend(extract_columns(expr));
        }
    }
    (true, new_agg_cols)
}

impl LogicalOptRule for OuterJoinEliminator {
    /// Optimize implements base.LogicalOptRule.<0th> interface.
    // go: OuterJoinEliminator.Optimize L1 [M-PLAN, M-CTX]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        let p = self.do_optimize(ctx, p, Vec::new(), Vec::new(), opt)?;
        Ok((p, plan_changed))
    }

    /// Name implements base.LogicalOptRule.<1st> interface.
    // go: OuterJoinEliminator.Name L1
    fn name(&self) -> &'static str {
        "outer_join_eliminate"
    }
}

// go: appendOuterJoinEliminateTraceStep L1 [M-CTX]
fn append_outer_join_eliminate_trace_step(
    ctx: &PlanCtx<'_>,
    join: TraceId,
    outer_plan: TraceId,
    parent_cols: &[Arc<Column>],
    inner_join_keys: &Schema,
    opt: &LogicalOptimizeOp,
) {
    let ectx = ctx.eval_ctx();
    let reason = || {
        let mut buffer = String::from("The columns[");
        for (i, col) in parent_cols.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            buffer.push_str(&String::from_utf8_lossy(
                &col.string_with_ctx(&*ectx, RedactLogDisable),
            ));
        }
        buffer.push_str("] are from outer table, and the inner join keys[");
        for (i, key) in inner_join_keys.columns.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            buffer.push_str(&String::from_utf8_lossy(
                &key.string_with_ctx(&*ectx, RedactLogDisable),
            ));
        }
        buffer.push_str("] are unique");
        buffer
    };
    let action = || {
        format!(
            "Outer {}_{} is eliminated and become {}_{}",
            join.0, join.1, outer_plan.0, outer_plan.1
        )
    };
    opt.append_step_to_current(join.1 as isize, join.0, reason, action);
}

// go: appendOuterJoinEliminateAggregationTraceStep L1 [M-CTX]
fn append_outer_join_eliminate_aggregation_trace_step(
    ctx: &PlanCtx<'_>,
    join: TraceId,
    outer_plan: TraceId,
    agg_cols: &[Arc<Column>],
    opt: &LogicalOptimizeOp,
) {
    let ectx = ctx.eval_ctx();
    let reason = || {
        let mut buffer = String::from("The columns[");
        for (i, col) in agg_cols.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            buffer.push_str(&String::from_utf8_lossy(
                &col.string_with_ctx(&*ectx, RedactLogDisable),
            ));
        }
        buffer.push_str(
            "] in agg are from outer table, and the agg functions are duplicate agnostic",
        );
        buffer
    };
    let action = || {
        format!(
            "Outer {}_{} is eliminated and become {}_{}",
            join.0, join.1, outer_plan.0, outer_plan.1
        )
    };
    opt.append_step_to_current(join.1 as isize, join.0, reason, action);
}
