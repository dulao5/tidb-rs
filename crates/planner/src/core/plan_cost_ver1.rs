//! go-file: pkg/planner/core/plan_cost_ver1.go
//!
//! The cost model v1 (`tidb_cost_model_version=1`) is not ported: it is exception B5 (a
//! non-default path; `getPlanCost` returns a boundary error for it, `plan_cost_ver2.rs`).
//! This file holds the helpers of `plan_cost_ver1.go` that the cost model v2 calls
//! (`hasCostFlag`, `getOperatorActRows`, `getCardinality`, the model version constants) and
//! the row size of the point gets that the executors' closest-adaptive replica read adjuster
//! uses (`GetAvgRowSize`, executor/point_get.go:97-98, builder.go:5591-5592). The FMA sites of the file (mapping rule `M-FMA`)
//! are all in the v1 formulas; none is in the functions ported here
//! (`specs/D10.5-cost-model/spec.md` §5).

// The model version constants keep their Go names (M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::gostd::math;
use tidb_base::kv::TiKV;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_statistics::HistColl;

use crate::base::{PhysicalKind, PhysicalPlan};
use crate::cardinality::row_size::{
    get_avg_row_size_with_vars, get_index_avg_row_size, get_table_avg_row_size,
};
use crate::core::physical_plans::{
    PhysicalIndexMergeReader, PhysicalIndexReader, PhysicalIndexScan, PhysicalTableReader,
    PhysicalTableScan,
};
use crate::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
use crate::planctx::PlanCtx;
use crate::util::costusage::CostFlagUseTrueCardinality;

/// The cost model v1.
pub const modelVer1: i64 = 1;
/// The cost model v2.
pub const modelVer2: i64 = 2;

// go: hasCostFlag L1
pub fn has_cost_flag(cost_flag: u64, flag: u64) -> bool {
    (cost_flag & flag) > 0
}

/// `p.StatsInfo().HistColl` of a point get. Intentional, as `get_net_data_size` below: a missing
/// statistics collection is an empty `HistColl` instead of Go's nil dereference (unreachable
/// for a planned point get, whose statistics are the data source's table statistics).
// glue: HistColl of a point get's StatsInfo (Go dereferences the pointers)
fn point_get_hist_coll(p: &dyn PhysicalPlan) -> Arc<HistColl> {
    p.stats_info()
        .and_then(|s| s.hist_coll.clone())
        .unwrap_or_default()
}

impl BatchPointGetPlan {
    /// GetAvgRowSize return the average row size.
    ///
    /// Go reads the session variables through `p.SCtx()`; the executor builder passes them
    /// (M-CTX). An empty `accessCols` is Go's nil (as in `GetPlanCostVer2`).
    // go: BatchPointGetPlan.GetAvgRowSize L1 [M-CTX]
    pub fn get_avg_row_size(&self, vars: &SessionVars) -> f64 {
        let cols = &self.access_cols;
        if cols.is_empty() {
            return 0.0; // the cost of BatchGet generated in fast plan optimization is always 0
        }
        let coll = point_get_hist_coll(self);
        match &self.index_info {
            None => get_table_avg_row_size(vars, &coll, cols, TiKV, true),
            Some(index_info) => get_index_avg_row_size(vars, &coll, cols, index_info.unique),
        }
    }
}

impl PointGetPlan {
    /// GetAvgRowSize return the average row size.
    ///
    /// As the batch point get's: the session variables are passed (M-CTX), an empty
    /// `accessCols` is Go's nil.
    // go: PointGetPlan.GetAvgRowSize L1 [M-CTX]
    pub fn get_avg_row_size(&self, vars: &SessionVars) -> f64 {
        let cols = &self.access_cols;
        if cols.is_empty() {
            return 0.0; // the cost of PointGet generated in fast plan optimization is always 0
        }
        let coll = point_get_hist_coll(self);
        match &self.index_info {
            None => get_table_avg_row_size(vars, &coll, cols, TiKV, true),
            Some(index_info) => get_index_avg_row_size(vars, &coll, cols, index_info.unique),
        }
    }
}

/// `getOperatorActRows`: the actual rows of the operator from the statement's runtime stats.
///
/// Go's nil `operator` returns 0; a `&dyn PhysicalPlan` is never nil. Go dereferences a nil
/// `RuntimeStatsColl` (no EXPLAIN ANALYZE); so does this.
// go: getOperatorActRows L1 [M-CTX]
pub fn get_operator_act_rows(ctx: &PlanCtx<'_>, operator: &dyn PhysicalPlan) -> f64 {
    let runtime_info = ctx
        .vars
        .stmt_ctx()
        .runtime_stats_coll
        .as_ref()
        .expect("runtime error: invalid memory address or nil pointer dereference");
    let id = i64::from(operator.id());
    if runtime_info.exists_root_stats(id) {
        runtime_info.get_root_stats(id).get_act_rows() as f64
    } else if runtime_info.exists_cop_stats(id) {
        let cop = runtime_info
            .get_cop_stats(id)
            .expect("runtime error: invalid memory address or nil pointer dereference");
        cop.lock().unwrap_or_else(|e| e.into_inner()).get_act_rows() as f64
    } else {
        0.0 // no data for this operator
    }
}

/// `getCardinality`: the estimated rows of the operator (with `CostFlagUseTrueCardinality`,
/// the actual rows per probe from the runtime stats).
///
/// Go reads the session's `StmtCtx.RuntimeStatsColl` and passes it to `GetActualProbeCnt`
/// even when it is nil (the probe parents do not dereference it when there are none, and
/// `getOperatorActRows` then dereferences it); the Rust method takes a reference, so a nil
/// collection panics before the probe count, with the same result (the count of an operator
/// without probe parents is 1, never 0).
// go: getCardinality L1 [M-CTX]
pub fn get_cardinality(ctx: &PlanCtx<'_>, operator: &dyn PhysicalPlan, cost_flag: u64) -> f64 {
    if has_cost_flag(cost_flag, CostFlagUseTrueCardinality) {
        let stats_coll = ctx
            .vars
            .stmt_ctx()
            .runtime_stats_coll
            .as_ref()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        let actual_probe_cnt = operator.get_actual_probe_cnt(stats_coll);
        if actual_probe_cnt == 0 {
            return 0.0;
        }
        return math::max(
            0.0,
            get_operator_act_rows(ctx, operator) / actual_probe_cnt as f64,
        );
    }
    let mut rows = operator.stats_count();
    if rows <= 0.0 && ctx.vars.cost_model_version == modelVer2 {
        // 0 est-row can lead to 0 operator cost which makes plan choice unstable.
        rows = 1.0;
    }
    rows
}

/// getTblStats returns the tbl-stats of this plan, which contains all columns before pruning.
// go: getTblStats L1 [M-IFACE]
pub fn get_tbl_stats(cop_task_plan: &dyn PhysicalPlan) -> Option<&Arc<HistColl>> {
    match cop_task_plan.kind() {
        PhysicalKind::TableScan => cop_task_plan
            .as_any()
            .downcast_ref::<PhysicalTableScan>()
            .expect("PhysicalTableScan")
            .tbl_col_hists
            .as_ref(),
        PhysicalKind::IndexScan => cop_task_plan
            .as_any()
            .downcast_ref::<PhysicalIndexScan>()
            .expect("PhysicalIndexScan")
            .tbl_col_hists
            .as_ref(),
        _ => get_tbl_stats(cop_task_plan.children()[0].as_ref()),
    }
}

impl PhysicalIndexReader {
    /// GetNetDataSize calculates the cost of the plan in network data transfer.
    // go: PhysicalIndexReader.GetNetDataSize L1 [M-CTX]
    pub fn get_net_data_size(&self, vars: &SessionVars) -> f64 {
        let index_plan = self
            .index_plan
            .as_deref()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        // Intentional: default missing tbl_stats to an empty HistColl instead of Go's nil-deref
        // (unreachable for initialized scans; avoids an unnecessary panic).
        let default_coll = HistColl::default();
        let tbl_stats = get_tbl_stats(index_plan)
            .map(Arc::as_ref)
            .unwrap_or(&default_coll);
        let row_size =
            get_avg_row_size_with_vars(vars, tbl_stats, &index_plan.schema().columns, true, false);
        index_plan.stats_count() * row_size
    }
}

impl PhysicalTableReader {
    /// GetNetDataSize calculates the estimated total data size fetched from storage.
    // go: PhysicalTableReader.GetNetDataSize L1 [M-CTX]
    pub fn get_net_data_size(&self, vars: &SessionVars) -> f64 {
        let table_plan = self
            .table_plan
            .as_deref()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        // Intentional: default missing tbl_stats to an empty HistColl instead of Go's nil-deref
        // (unreachable for initialized scans; avoids an unnecessary panic).
        let default_coll = HistColl::default();
        let tbl_stats = get_tbl_stats(table_plan)
            .map(Arc::as_ref)
            .unwrap_or(&default_coll);
        let row_size =
            get_avg_row_size_with_vars(vars, tbl_stats, &table_plan.schema().columns, false, false);
        table_plan.stats_count() * row_size
    }
}

impl PhysicalIndexMergeReader {
    /// GetPartialReaderNetDataSize returns the estimated total response data size of a partial read.
    // go: PhysicalIndexMergeReader.GetPartialReaderNetDataSize L1 [M-CTX]
    pub fn get_partial_reader_net_data_size(
        &self,
        vars: &SessionVars,
        plan: &dyn PhysicalPlan,
    ) -> f64 {
        let is_idx_scan = plan.kind() == PhysicalKind::IndexScan;
        let default_coll = HistColl::default();
        let tbl_stats = get_tbl_stats(plan)
            .map(Arc::as_ref)
            .unwrap_or(&default_coll);
        plan.stats_count()
            * get_avg_row_size_with_vars(
                vars,
                tbl_stats,
                &plan.schema().columns,
                is_idx_scan,
                false,
            )
    }
}
