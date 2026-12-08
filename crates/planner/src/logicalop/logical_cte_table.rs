//! go-file: pkg/planner/core/operator/logicalop/logical_cte_table.go
//!
//! `LogicalCTETable` represents the recursive self-reference scan inside a recursive CTE
//! (block D09.5).

use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::{Column, Schema};
use tidb_sessionctx::planbase::PlanCounterTp;

use crate::arena::PlanId;
use crate::base::LogicalPlan;
use crate::core::task_base::Task;
use crate::logicalop::base_logical_plan::TaskMap;
use crate::logicalop::{
    BaseLogicalPlan, LogicalSchemaProducer, SeedStatRef, new_base_logical_plan,
};
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo};
use crate::util::optimizetrace::PhysicalOptimizeOp;

/// `plancodec.TypeCTETable`.
pub const TYPE_CTE_TABLE: &str = "CTETable";

/// `LogicalCTETable` is for the recursive self-reference table inside a recursive CTE.
pub struct LogicalCTETable {
    /// Embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// Embedded `LogicalSchemaProducer`.
    pub sp: LogicalSchemaProducer,
    /// Shared seed stats pointer updated when `LogicalCTE::derive_stats` runs.
    pub seed_stat: SeedStatRef,
    /// CTE name.
    pub name: String,
    /// `IDForStorage`: storage ID of the CTE.
    pub id_for_storage: isize,
    /// `SeedSchema` is only used in `columnStatsUsageCollector` to get column mapping.
    pub seed_schema: Schema,
}

impl LogicalCTETable {
    /// `Init` only assigns type and context.
    // go: LogicalCTETable.Init L1
    pub fn init(
        ctx: &mut PlanCtx<'_>,
        offset: isize,
        name: String,
        id_for_storage: isize,
        seed_stat: SeedStatRef,
        seed_schema: Schema,
    ) -> Self {
        Self {
            base: new_base_logical_plan(ctx, TYPE_CTE_TABLE, offset),
            sp: LogicalSchemaProducer::default(),
            seed_stat,
            name,
            id_for_storage,
            seed_schema,
        }
    }
}

impl LogicalPlan for LogicalCTETable {
    crate::logical_plan_boilerplate!(CTETable, producer);

    /// `FindBestTask` implements `base.LogicalPlan.<3rd>` interface.
    // go: LogicalCTETable.FindBestTask L1
    fn find_best_task(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _memo: &mut TaskMap,
        prop: &PhysicalProperty,
        _plan_counter: &mut PlanCounterTp,
        _opt: &PhysicalOptimizeOp,
    ) -> Result<(Task, i64), Error> {
        crate::core::find_best_task::find_best_task4_logical_cte_table(self, ctx, prop)
    }

    /// `DeriveStats` implements `base.LogicalPlan.<11th>` interface.
    // go: LogicalCTETable.DeriveStats L1
    fn derive_stats(
        &mut self,
        _ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _child_stats: &[Arc<StatsInfo>],
        _col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<StatsInfo>, Error> {
        if let Some(stats) = self.base.plan.stats_info() {
            return Ok(Arc::clone(stats));
        }
        let seed_stat = self
            .seed_stat
            .lock()
            .clone()
            .unwrap_or_else(|| Arc::new(StatsInfo::default()));
        self.base.plan.set_stats(Some(Arc::clone(&seed_stat)));
        Ok(seed_stat)
    }
}
