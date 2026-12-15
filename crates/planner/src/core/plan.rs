//! go-file: pkg/planner/core/plan.go
//!
//! `AsSctx` (a boundary stub), `enforceProperty` and the probe-count helpers `BasePhysicalPlan` calls (Go reaches them through
//! `utilfuncp` function pointers to break an import cycle; here they are called directly).
//!
//! Only `PhysicalApply`, `PhysicalIndexJoin`, `PhysicalIndexHashJoin` and
//! `PhysicalIndexMergeJoin` count as probe parents. A probe parent is a record of the
//! parent's type and outer child (`ProbeParent`, the optimizer spec D09.13 decision), set by
//! `propagateProbeParents`; Apply is not ported, so only the index joins are recorded.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::gostd::conv::f64_to_i64;
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_expression::{Column, Expr, ExprRef};

use crate::base::{PhysicalKind, PhysicalPlan};
use crate::cardinality::ndv::estimate_cols_ndv_with_matched_len;
use crate::core::physical_plans::{
    PartitionSplitterType, PhysicalMergeJoin, PhysicalShuffle, PhysicalSort, PhysicalStreamAgg,
    PhysicalWindow,
};
use crate::core::task::attach2_task;
use crate::core::task_base::Task;
use crate::physicalop::PhysicalPlanRef;
use crate::physicalop::base_physical_plan::ProbeParent;
use crate::planctx::PlanCtx;
use crate::property::{MppTaskType, PhysicalProperty, RootTaskType};
use crate::util::ByItems;
use crate::util::misc::clone_exprs;

/// AsSctx converts PlanContext to sessionctx.Context.
///
/// The planner gets `PlanCtx` (N2), never the session; the callers that need the session
/// (plan replayer, `EXPLAIN ANALYZE`, `IMPORT INTO`) come with D05.3 / D12.12.
// glue: stub of AsSctx, blocked-by:D05.3 (sessionctx.Context)
pub fn as_sctx() -> Result<(), Error> {
    Err(blocked("D05.3", "AsSctx (sessionctx.Context)"))
}

/// `enforceProperty` adds a `PhysicalSort` (and MPP exchangers) on top of a task to give it
/// the property `p`.
///
/// The MPP exchanger (`MppTask.enforceExchanger`) is outside the first vertical slice: a
/// boundary stub on that branch.
// go: enforceProperty L2 (the MPP exchanger is blocked-by:D10.1)
pub fn enforce_property(
    p: &PhysicalProperty,
    mut tsk: Task,
    ctx: &PlanCtx<'_>,
) -> Result<Task, Error> {
    if p.task_tp == MppTaskType {
        let Task::Mpp(mpp) = &tsk else {
            return Ok(Task::invalid_task());
        };
        if mpp.invalid() {
            return Ok(Task::invalid_task());
        }
        if !p.is_sort_item_all_for_partition() {
            ctx.vars.raise_warning_when_mpp_enforced(
                "MPP mode may be blocked because operator `Sort` is not supported now.",
            );
            return Ok(Task::invalid_task());
        }
        // glue: blocked-by:D10.1 (MppTask.enforceExchanger; MPP is outside the first slice)
        return Err(blocked(
            "D10.1",
            "enforceProperty of an MPP task (enforceExchanger)",
        ));
    }
    // when task is double cop task warping a index merge reader, tsk.plan() may be nil when indexPlanFinished is marked
    // as false, while the real plan is in idxMergePartPlans. tsk.plan()==nil is not right here.
    if p.is_sort_item_empty() || tsk.invalid() {
        return Ok(tsk);
    }
    if p.task_tp != MppTaskType {
        tsk = tsk.convert_to_root_task(ctx)?;
    }
    let sort_req_prop = PhysicalProperty {
        task_tp: RootTaskType,
        sort_items: p.sort_items.clone(),
        expected_cnt: f64::MAX,
        ..Default::default()
    };
    let plan = tsk
        .plan()
        .expect("runtime error: invalid memory address or nil pointer dereference");
    let mut sort = PhysicalSort {
        by_items: Vec::with_capacity(p.sort_items.len()),
        is_partial_sort: p.is_sort_item_all_for_partition(),
        ..Default::default()
    }
    .init(
        ctx,
        plan.stats_info().map(Arc::clone),
        plan.query_block_offset(),
        vec![Some(Arc::new(sort_req_prop))],
    );
    for col in &p.sort_items {
        sort.by_items.push(ByItems {
            expr: Arc::new(Expr::Column((*col.col).clone())),
            desc: col.desc,
        });
    }
    attach2_task(ctx, Arc::new(sort), &[tsk])
}

/// The probe parents are records of the parent's type and outer child
/// ([`ProbeParent`]); the type switch reads the recorded type.
// go: getEstimatedProbeCntFromProbeParents L1 [M-IFACE]
pub fn get_estimated_probe_cnt_from_probe_parents(probe_parents: &[ProbeParent]) -> f64 {
    let mut res = 1.0f64;
    for pp in probe_parents {
        match pp.kind {
            PhysicalKind::Apply
            | PhysicalKind::IndexHashJoin
            | PhysicalKind::IndexMergeJoin
            | PhysicalKind::IndexJoin => {
                let outer_stats = pp
                    .outer_child_stats
                    .as_ref()
                    .expect("runtime error: invalid memory address or nil pointer dereference");
                res *= outer_stats.row_count;
            }
            _ => {}
        }
    }
    res
}

/// The probe parents are records of the parent's type and outer child ([`ProbeParent`]).
// go: getActualProbeCntFromProbeParents L1 [M-IFACE]
pub fn get_actual_probe_cnt_from_probe_parents(
    pps: &[ProbeParent],
    stats_coll: &RuntimeStatsColl,
) -> i64 {
    let mut res = 1i64;
    for pp in pps {
        match pp.kind {
            PhysicalKind::Apply
            | PhysicalKind::IndexHashJoin
            | PhysicalKind::IndexMergeJoin
            | PhysicalKind::IndexJoin => {
                let outer_child_id = i64::from(pp.outer_child_id);
                let mut act_rows = 1i64;
                if stats_coll.exists_root_stats(outer_child_id) {
                    act_rows = stats_coll.get_root_stats(outer_child_id).get_act_rows();
                }
                if stats_coll.exists_cop_stats(outer_child_id) {
                    act_rows = stats_coll
                        .get_cop_stats(outer_child_id)
                        .expect("exists")
                        .lock()
                        .expect("cop stats lock")
                        .get_act_rows();
                }
                // TODO: For PhysicalApply, we need to consider cache hit ratio in JoinRuntimeStats and use actRows/(1-ratio) here.
                res = res.wrapping_mul(act_rows);
            }
            _ => {}
        }
    }
    res
}

/// `optimizeByShuffle` inserts a `PhysicalShuffle` to optimize performance by running in a
/// parallel manner.
// go: optimizeByShuffle L1 [M-CTX]
pub fn optimize_by_shuffle(tsk: Task, ctx: &PlanCtx<'_>) -> Result<Task, Error> {
    let Some(p) = tsk.plan() else {
        return Ok(tsk);
    };

    match p.kind() {
        PhysicalKind::Window => {
            if let Some(win) = p.as_any().downcast_ref::<PhysicalWindow>()
                && let Some(shuffle) = optimize_by_shuffle4_window(win, ctx)
            {
                return attach2_task(ctx, Arc::new(shuffle), &[tsk]);
            }
        }
        PhysicalKind::MergeJoin => {
            if let Some(mj) = p.as_any().downcast_ref::<PhysicalMergeJoin>()
                && let Some(shuffle) = optimize_by_shuffle4_merge_join(mj, ctx)
            {
                return attach2_task(ctx, Arc::new(shuffle), &[tsk]);
            }
        }
        PhysicalKind::StreamAgg => {
            if let Some(sa) = p.as_any().downcast_ref::<PhysicalStreamAgg>()
                && let Some(shuffle) = optimize_by_shuffle4_stream_agg(sa, ctx)
            {
                return attach2_task(ctx, Arc::new(shuffle), &[tsk]);
            }
        }
        _ => {}
    }
    Ok(tsk)
}

// go: optimizeByShuffle4Window L1 [M-CTX]
pub fn optimize_by_shuffle4_window(
    pp: &PhysicalWindow,
    ctx: &PlanCtx<'_>,
) -> Option<PhysicalShuffle> {
    let mut concurrency = ctx.vars.window_concurrency();
    if concurrency <= 1 {
        return None;
    }

    let tail = Arc::clone(&pp.children()[0]);
    if tail.kind() != PhysicalKind::Sort {
        // Multi-thread executing on SORTED data source is not effective enough by current implementation.
        // TODO: Implement a better one.
        return None;
    }
    let data_source = Arc::clone(&tail.children()[0]);

    let partition_by: Vec<Arc<Column>> = pp
        .partition_by
        .iter()
        .map(|item| Arc::clone(&item.col))
        .collect();
    let ds_stats = data_source
        .stats_info()
        .expect("runtime error: invalid memory address or nil pointer dereference");
    let (ndv, _) =
        estimate_cols_ndv_with_matched_len(&partition_by, data_source.schema(), ds_stats);
    if ndv <= 1.0 {
        return None;
    }
    if ndv < concurrency as f64 {
        concurrency = f64_to_i64(ndv);
    }

    let by_items: Vec<ExprRef> = pp
        .partition_by
        .iter()
        .map(|item| Arc::new(Expr::Column((*item.col).clone())))
        .collect();
    let req_prop = PhysicalProperty {
        expected_cnt: f64::MAX,
        ..Default::default()
    };
    let shuffle = PhysicalShuffle {
        concurrency: concurrency as usize,
        tails: vec![tail],
        data_sources: vec![data_source],
        splitter_type: PartitionSplitterType::PartitionHashSplitterType,
        by_item_arrays: vec![by_items],
        ..Default::default()
    }
    .init(
        ctx,
        pp.stats_info().cloned(),
        pp.query_block_offset(),
        vec![Some(Arc::new(req_prop))],
    );
    Some(shuffle)
}

// go: optimizeByShuffle4StreamAgg L1 [M-CTX]
pub fn optimize_by_shuffle4_stream_agg(
    pp: &PhysicalStreamAgg,
    ctx: &PlanCtx<'_>,
) -> Option<PhysicalShuffle> {
    let mut concurrency = ctx.vars.stream_agg_concurrency();
    if concurrency <= 1 {
        return None;
    }

    let tail = Arc::clone(&pp.children()[0]);
    if tail.kind() != PhysicalKind::Sort {
        // Multi-thread executing on SORTED data source is not effective enough by current implementation.
        // TODO: Implement a better one.
        return None;
    }
    let data_source = Arc::clone(&tail.children()[0]);

    let mut partition_by = Vec::with_capacity(pp.group_by_items.len());
    for item in &pp.group_by_items {
        if let Expr::Column(col) = &**item {
            partition_by.push(Arc::new(col.clone()));
        }
    }
    let ds_stats = data_source
        .stats_info()
        .expect("runtime error: invalid memory address or nil pointer dereference");
    let (ndv, _) =
        estimate_cols_ndv_with_matched_len(&partition_by, data_source.schema(), ds_stats);
    if ndv <= 1.0 {
        return None;
    }
    if ndv < concurrency as f64 {
        concurrency = f64_to_i64(ndv);
    }

    let req_prop = PhysicalProperty {
        expected_cnt: f64::MAX,
        ..Default::default()
    };
    let shuffle = PhysicalShuffle {
        concurrency: concurrency as usize,
        tails: vec![tail],
        data_sources: vec![data_source],
        splitter_type: PartitionSplitterType::PartitionHashSplitterType,
        by_item_arrays: vec![clone_exprs(&pp.group_by_items)],
        ..Default::default()
    }
    .init(
        ctx,
        pp.stats_info().cloned(),
        pp.query_block_offset(),
        vec![Some(Arc::new(req_prop))],
    );
    Some(shuffle)
}

/// `optimizeByShuffle4MergeJoin`: the `PhysicalShuffle` running a merge join over sorted
/// children in parallel, or none.
// go: optimizeByShuffle4MergeJoin L1 [M-CTX]
pub fn optimize_by_shuffle4_merge_join(
    pp: &PhysicalMergeJoin,
    ctx: &PlanCtx<'_>,
) -> Option<PhysicalShuffle> {
    let concurrency = ctx.vars.merge_join_concurrency();
    if concurrency <= 1 {
        return None;
    }

    let children = pp.children();
    let mut data_sources: Vec<PhysicalPlanRef> = Vec::with_capacity(children.len());
    let mut tails: Vec<PhysicalPlanRef> = Vec::with_capacity(children.len());

    for child in children {
        if child.kind() != PhysicalKind::Sort {
            // Multi-thread executing on SORTED data source is not effective enough by current implementation.
            // TODO: Implement a better one.
            return None;
        }
        tails.push(Arc::clone(child));
        data_sources.push(Arc::clone(&child.children()[0]));
    }

    let left_by_item_array: Vec<ExprRef> = pp
        .left_join_keys
        .iter()
        .map(|col| Arc::new(Expr::Column((**col).clone())))
        .collect();
    let right_by_item_array: Vec<ExprRef> = pp
        .right_join_keys
        .iter()
        .map(|col| Arc::new(Expr::Column((**col).clone())))
        .collect();
    let req_prop = PhysicalProperty {
        expected_cnt: f64::MAX,
        ..Default::default()
    };
    let shuffle = PhysicalShuffle {
        concurrency: concurrency as usize,
        tails,
        data_sources,
        splitter_type: PartitionSplitterType::PartitionHashSplitterType,
        by_item_arrays: vec![left_by_item_array, right_by_item_array],
        ..Default::default()
    }
    .init(
        ctx,
        pp.stats_info().cloned(),
        pp.query_block_offset(),
        vec![Some(Arc::new(req_prop))],
    );
    Some(shuffle)
}
