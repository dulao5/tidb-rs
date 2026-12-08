//! go-file: pkg/planner/core/operator/logicalop/logical_max_one_row.go
//!
//! `LogicalMaxOneRow`: checks if a subquery returns at most one row (block D09.6).

use std::cell::OnceCell;
use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::{Column, ExprRef, Schema};

use crate::arena::{PlanArena, PlanId};
use crate::base::LogicalPlan;
use crate::logicalop::base_logical_plan::{self, BaseLogicalPlan, new_base_logical_plan};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo};
use crate::util::null_misc::reset_not_null_flag;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// `plancodec.TypeMaxOneRow`.
pub const TYPE_MAX_ONE_ROW: &str = "MaxOneRow";

/// LogicalMaxOneRow checks if a query returns no more than one row.
#[derive(Debug)]
pub struct LogicalMaxOneRow {
    /// Embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// Cached cloned child schema with NotNull flags reset (invalidated whenever children
    /// or child schema change).
    schema_cache: OnceCell<Schema>,
}

impl LogicalMaxOneRow {
    /// Init initializes LogicalMaxOneRow.
    // go: LogicalMaxOneRow.Init L1 [M-SELF, M-CTX]
    pub fn init(ctx: &PlanCtx<'_>, offset: isize) -> LogicalMaxOneRow {
        LogicalMaxOneRow {
            base: new_base_logical_plan(ctx, TYPE_MAX_ONE_ROW, offset),
            schema_cache: OnceCell::new(),
        }
    }

    /// Stores a freshly cloned nullable schema in `schema_cache` and returns `&mut Schema`
    /// so mutations through `PlanArena::schema_mut` cannot modify the child's real schema.
    // glue: PlanArena::schema_mut helper for LogicalMaxOneRow
    pub(crate) fn set_schema_cache_mut(&mut self, s: Schema) -> &mut Schema {
        self.schema_cache = OnceCell::new();
        let _ = self.schema_cache.set(s);
        self.schema_cache.get_mut().expect("just set")
    }
}

/// Exists and MaxOneRow produce at most one row, so we set the RowCount of stats to one.
// go: getSingletonStats L1
pub fn get_singleton_stats(schema: &Schema) -> StatsInfo {
    let mut col_ndvs = HashMap::with_capacity(schema.len());
    for col in &schema.columns {
        col_ndvs.insert(col.unique_id, 1.0);
    }
    StatsInfo {
        row_count: 1.0,
        col_ndvs,
        ..Default::default()
    }
}

impl LogicalPlan for LogicalMaxOneRow {
    crate::logical_plan_boilerplate!(MaxOneRow);

    // glue: invalidate cached schema on child change
    fn set_children(&mut self, children: Vec<PlanId>) {
        self.schema_cache = OnceCell::new();
        self.base.set_children(children);
    }

    // glue: invalidate cached schema on child change
    fn set_child(&mut self, i: usize, child: PlanId) {
        self.schema_cache = OnceCell::new();
        self.base.set_child(i, child);
    }

    // glue: invalidate cached schema when children slice may be mutated
    fn children_mut(&mut self) -> &mut [PlanId] {
        self.schema_cache = OnceCell::new();
        &mut self.base.children
    }

    /// Schema implements the Plan.Schema interface.
    // go: LogicalMaxOneRow.Schema L1 [M-PLAN]
    fn schema<'a>(&'a self, arena: &'a PlanArena) -> &'a Schema {
        self.schema_cache.get_or_init(|| {
            let mut s = arena
                .get(self.base.children[0])
                .schema(arena)
                .clone_schema();
            let len = s.len();
            reset_not_null_flag(&mut s, 0, len);
            s
        })
    }

    // glue: materialize nullable cloned schema into cache so callers cannot mutate child's real schema
    fn schema_mut<'a>(&'a mut self, arena: &'a mut PlanArena) -> &'a mut Schema {
        let mut s = arena
            .get(self.base.children[0])
            .schema(arena)
            .clone_schema();
        let len = s.len();
        reset_not_null_flag(&mut s, 0, len);
        self.schema_cache = OnceCell::new();
        let _ = self.schema_cache.set(s);
        self.schema_cache.get_mut().expect("just set")
    }

    // glue: invalidate cached schema when child keys change during BuildKeyInfo
    fn build_key_info(&mut self, ctx: &mut PlanCtx<'_>, _this: PlanId) -> Result<(), Error> {
        self.schema_cache = OnceCell::new();
        base_logical_plan::build_key_info(self, &ctx.arena);
        Ok(())
    }

    /// PredicatePushDown implements base.LogicalPlan.<1st> interface.
    // go: LogicalMaxOneRow.PredicatePushDown L1 [M-PLAN]
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<ExprRef>,
        opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        // MaxOneRow forbids any condition to push down.
        let _ = base_logical_plan::predicate_push_down(self, ctx, this, Vec::new(), opt)?;
        Ok((predicates, this))
    }

    /// PruneColumns delegates to BaseLogicalPlan and invalidates the cached nullable schema.
    // glue: Go inherited BaseLogicalPlan.PruneColumns (refreshes cached schema)
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let res = base_logical_plan::prune_columns(self, ctx, this, parent_used_cols, opt)?;
        self.schema_cache = OnceCell::new();
        Ok(res)
    }

    /// DeriveStats implements base.LogicalPlan.<11th> interface.
    // go: LogicalMaxOneRow.DeriveStats L1 [M-PLAN]
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _child_stats: &[Arc<StatsInfo>],
        _col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<StatsInfo>, Error> {
        if let Some(s) = self.base.plan.stats_info() {
            return Ok(Arc::clone(s));
        }
        let stats = Arc::new(get_singleton_stats(self.schema(&ctx.arena)));
        self.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }

    /// ExhaustPhysicalPlans implements base.LogicalPlan.<14th> interface.
    // go: LogicalMaxOneRow.ExhaustPhysicalPlans L1 [M-CTX]
    fn exhaust_physical_plans(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        prop: &PhysicalProperty,
    ) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
        crate::core::exhaust_physical_plans::exhaust_physical_plans4_logical_max_one_row(
            self, ctx, prop,
        )
    }
}
