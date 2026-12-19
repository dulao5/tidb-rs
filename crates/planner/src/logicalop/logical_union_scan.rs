//! go-file: pkg/planner/core/operator/logicalop/logical_union_scan.go
//!
//! `LogicalUnionScan`, wrapping a `DataSource` over a cached table (D06.4 part 2),
//! a local temporary table, or a dirty transaction.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::RedactLogDisable;
use tidb_expression::util::{contain_virtual_column, extract_columns_from_expressions};
use tidb_expression::{Column, ExprRef};
use tidb_model::ExtraPhysTblID;

use crate::arena::{PlanId, with_detached};
use crate::base::LogicalPlan;
use crate::logicalop::{BaseLogicalPlan, new_base_logical_plan};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::PhysicalProperty;
use crate::util::HandleCols;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// LogicalUnionScan is used in non read-only txn or for scanning a local temporary table
/// or cached table whose snapshot data is located in memory.
pub struct LogicalUnionScan {
    /// The embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// Conditions evaluated on added / cached rows.
    pub conditions: Vec<ExprRef>,
    /// Handle column specification of the underlying table.
    pub handle_cols: Option<HandleCols>,
}

impl LogicalUnionScan {
    /// Init initializes LogicalUnionScan.
    // go: LogicalUnionScan.Init L1 [M-SELF]
    pub fn init(
        ctx: &PlanCtx<'_>,
        qb_offset: isize,
        handle_cols: Option<HandleCols>,
    ) -> LogicalUnionScan {
        LogicalUnionScan {
            base: new_base_logical_plan(ctx, "UnionScan", qb_offset),
            conditions: Vec::new(),
            handle_cols,
        }
    }
}

impl LogicalPlan for LogicalUnionScan {
    crate::logical_plan_boilerplate!(UnionScan);

    /// ExplainInfo implements Plan interface.
    // go: LogicalUnionScan.ExplainInfo L1
    fn explain_info(&self, ctx: &PlanCtx<'_>) -> Result<String, Error> {
        let eval_ctx = ctx.eval_ctx();
        let conds =
            tidb_expression::explain::sorted_explain_expression_list(&*eval_ctx, &self.conditions);
        let conds_str = String::from_utf8_lossy(&conds);
        let handle_str = match &self.handle_cols {
            Some(hc) => String::from_utf8_lossy(&hc.string_with_ctx(&*eval_ctx, RedactLogDisable))
                .into_owned(),
            None => "<nil>".to_owned(),
        };
        Ok(format!("conds:{conds_str}, handle:{handle_str}"))
    }

    /// PredicatePushDown implements base.LogicalPlan.<1st> interface.
    // go: LogicalUnionScan.PredicatePushDown L1 [M-PLAN]
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<ExprRef>,
        opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        let mut predicates_with_vcol = Vec::new();
        let mut predicates_without_vcol = Vec::new();
        // predicates with virtual columns can't be pushed down to TiKV/TiFlash so they'll be put
        // into a Projection below the UnionScan, but the current UnionScan doesn't support placing
        // Projection below it, see #53951.
        for expr in predicates {
            if contain_virtual_column(std::slice::from_ref(&expr)) {
                predicates_with_vcol.push(expr);
            } else {
                predicates_without_vcol.push(expr);
            }
        }
        let child = self.children()[0];
        let (mut retained_predicates, _) = with_detached(ctx, child, |c, ctx| {
            c.predicate_push_down(ctx, child, predicates_without_vcol.clone(), opt)
        })?;
        self.conditions = predicates_without_vcol;
        // The conditions in UnionScan is only used for added rows, so parent Selection should not be removed.
        retained_predicates.extend(predicates_with_vcol);
        Ok((retained_predicates, this))
    }

    /// PruneColumns implements base.LogicalPlan.<2nd> interface.
    // go: LogicalUnionScan.PruneColumns L1 [M-PLAN]
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        if let Some(ref hc) = self.handle_cols {
            for i in 0..hc.num_cols() {
                if let Some(col) = hc.get_col(i) {
                    parent_used_cols.push(Arc::clone(col));
                }
            }
        }
        for col in &self.schema(&ctx.arena).columns {
            if col.id == ExtraPhysTblID as i64 {
                parent_used_cols.push(Arc::clone(col));
            }
        }
        let cond_cols = extract_columns_from_expressions(Vec::new(), &self.conditions, None);
        parent_used_cols.extend(cond_cols);
        let child = self.children()[0];
        let new_child = with_detached(ctx, child, |c, ctx| {
            c.prune_columns(ctx, child, parent_used_cols, opt)
        })?;
        self.base.set_child(0, new_child);
        Ok(this)
    }

    /// ExhaustPhysicalPlans implements base.LogicalPlan.<14th> interface.
    // go: LogicalUnionScan.ExhaustPhysicalPlans L1 [M-CTX, M-PLAN]
    fn exhaust_physical_plans(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        prop: &PhysicalProperty,
    ) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
        crate::core::exhaust_physical_plans::exhaust_physical_plans4_logical_union_scan(
            self, ctx, prop,
        )
    }
}
