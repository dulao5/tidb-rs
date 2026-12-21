//! go-file: pkg/planner/core/task.go
//!
//! `Attach2Task` of the operators of the first vertical slice (Selection, Projection,
//! Limit, TopN, Sort, NominalSort and the `BasePhysicalPlan` default) and the cop task
//! helpers they use. The join, aggregation, window, union, expand, CTE and MPP parts of the
//! file are outside the slice and not ported yet.
//!
//! - Go's interface method `p.Attach2Task(tasks...)` is the dispatch function
//!   [`attach2_task`] over `p.kind()` (`M-IFACE`). The plan is passed as an owned
//!   [`PhysicalPlanRef`]: `exhaustPhysicalPlans` builds a fresh candidate for every call, so
//!   `make_mut_plan` writes it in place (Go writes `p` in place).
//! - `Attach2Task` returns a `Result`: the index readers, the index merge reader and the
//!   MPP exchange are boundary stubs on the branch Go takes (`blocked`, error 1235), and the
//!   push-down checks read the push-down context, which is a boundary until the planning
//!   context has a store client (D09.13).
//! - The context is the planning context argument (`M-CTX`).

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::{blocked, blocked_by};
use tidb_base::gostd::math;
use tidb_base::kv::{self, StoreType};
use tidb_base::mysql::{NotNullFlag, TypeLonglong, TypeString};
use tidb_chunk::codec::estimate_type_width;
use tidb_expr_pushdown::aggregation::{agg_func_to_pb_expr, check_agg_push_down};
use tidb_expr_pushdown::infer_pushdown::{
    can_exprs_push_down, can_exprs_push_down_with_extra_info,
};
use tidb_expression::aggregation::{
    AggFuncDesc, AggFunctionMode, BaseFuncDesc, need_count, need_value, new_agg_func_desc,
};
use tidb_expression::ast_funcs as ast;
use tidb_expression::util::{contain_correlated_column, contain_virtual_column, extract_columns};
use tidb_expression::{Column, Expr, ExprRef, Schema, merge_schema, new_schema};
use tidb_parser::gocharset::{CharsetBin, CollationBin};
use tidb_store::util::paging::calculate_seek_cnt;
use tidb_types::field_type::new_field_type;

use crate::base::{PhysicalKind, PhysicalPlan};
use crate::cardinality::row_size::get_avg_row_size_data_in_disk_by_rows;
use crate::cardinality::selectivity::selectivity;
use crate::core::find_best_task::get_prop_by_order_by_items;
use crate::core::initialize::TypeStreamAgg;
use crate::core::physical_plans::{
    BasePhysicalAgg, NominalSort, PhysicalHashAgg, PhysicalHashJoin, PhysicalIndexHashJoin,
    PhysicalIndexJoin, PhysicalIndexMergeJoin, PhysicalLimit, PhysicalMergeJoin,
    PhysicalProjection, PhysicalSelection, PhysicalSort, PhysicalStreamAgg, PhysicalTableScan,
    PhysicalTopN, PhysicalWindow, expand_virtual_column,
};
use crate::core::task_base::{CopTask, MppTask, RootTask, Task};
use crate::physicalop::{PhysicalPlanRef, make_mut_plan};
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, SortItem, StatsInfo};
use crate::util::ByItems;
use crate::util::misc::derive_limit_stats;

/// `cost.SelectionFactor`: the default selectivity of a filter.
const SELECTION_FACTOR: f64 = 0.8;

/// `infoschema.ClusterTableSlowLog`.
const CLUSTER_TABLE_SLOW_LOG: &str = "CLUSTER_SLOW_QUERY";

/// The plan of a task or node, which Go dereferences without a check.
// glue: Go's nil pointer dereference
fn deref<T>(p: Option<T>) -> T {
    p.expect("runtime error: invalid memory address or nil pointer dereference")
}

/// The stats of a plan, which Go dereferences without a check.
// glue: Go's nil pointer dereference
fn stats_of(p: &dyn PhysicalPlan) -> &Arc<StatsInfo> {
    deref(p.stats_info())
}

/// `p.(*T)` on a plan of kind `T` (`M-IFACE`).
// glue: Go type assertion
fn downcast<T: 'static>(p: &dyn PhysicalPlan) -> &T {
    p.as_any().downcast_ref::<T>().expect("type assertion")
}

/// `p.(*T)` for writing: the node in place while the caller owns it (`M-PLAN`).
// glue: Go type assertion
fn downcast_mut<T: 'static>(p: &mut PhysicalPlanRef) -> &mut T {
    make_mut_plan(p)
        .as_any_mut()
        .downcast_mut::<T>()
        .expect("type assertion")
}

/// `p.Attach2Task(tasks...)` (`base.PhysicalPlan.Attach2Task`): makes the current physical
/// plan the father of the task's physical plan and updates the cost of the current task.
/// If the child's task is cop task, some operator may close this task and return a new
/// rootTask.
///
/// Go's `PointGetPlan.Attach2Task` and `BatchPointGetPlan.Attach2Task` return a nil task (a
/// point get is never attached: it is a task of its own); a nil task has no value here, so that arm panics, as the caller's first
/// use of Go's nil task would.
// glue: dispatch (Go base.PhysicalPlan.Attach2Task)
pub fn attach2_task(ctx: &PlanCtx<'_>, p: PhysicalPlanRef, tasks: &[Task]) -> Result<Task, Error> {
    match p.kind() {
        PhysicalKind::Selection => attach2_task_selection(ctx, p, tasks),
        PhysicalKind::Projection => attach2_task_projection(ctx, p, tasks),
        PhysicalKind::Limit => attach2_task_limit(ctx, p, tasks),
        PhysicalKind::TopN => attach2_task_top_n(ctx, p, tasks),
        PhysicalKind::Sort => Ok(attach2_task_sort(p, tasks)),
        PhysicalKind::NominalSort => Ok(attach2_task_nominal_sort(p, tasks)),
        PhysicalKind::StreamAgg => attach2_task_stream_agg(ctx, p, tasks),
        PhysicalKind::HashAgg => attach2_task_hash_agg(ctx, p, tasks),
        PhysicalKind::HashJoin => attach2_task_hash_join(ctx, p, tasks),
        PhysicalKind::Apply => attach2_task_apply(ctx, p, tasks),
        PhysicalKind::MergeJoin => attach2_task_merge_join(ctx, p, tasks),
        PhysicalKind::IndexMergeJoin => attach2_task_index_merge_join(ctx, p, tasks),
        PhysicalKind::IndexHashJoin => attach2_task_index_hash_join(ctx, p, tasks),
        PhysicalKind::IndexJoin => attach2_task_index_join(ctx, p, tasks),
        PhysicalKind::UnionAll => attach2_task_union_all(ctx, p, tasks),
        PhysicalKind::Window => attach2_task_window(ctx, p, tasks),
        PhysicalKind::UnionScan => attach2_task_union_scan(ctx, p, tasks),
        PhysicalKind::Expand => attach2_task_expand(ctx, p, tasks),
        PhysicalKind::PointGet | PhysicalKind::BatchPointGet => {
            panic!("runtime error: invalid memory address or nil pointer dereference")
        }
        _ => crate::physicalop::base_physical_plan::attach2_task(ctx, p, tasks),
    }
}

/// `attachPlan2Task`: puts `p` on top of the task's plan (the table or index side of a cop
/// task, as `indexPlanFinished` says).
///
/// The task's plan is moved into `p`'s children, so it keeps its reference count.
// go: attachPlan2Task L1 [M-PLAN, M-IFACE]
pub fn attach_plan2_task(mut p: PhysicalPlanRef, mut t: Task) -> Task {
    match &mut t {
        Task::Cop(v) => {
            if v.index_plan_finished {
                let child = deref(v.table_plan.take());
                make_mut_plan(&mut p).set_children(vec![child]);
                v.table_plan = Some(p);
            } else {
                let child = deref(v.index_plan.take());
                make_mut_plan(&mut p).set_children(vec![child]);
                v.index_plan = Some(p);
            }
        }
        Task::Root(v) => {
            let child = Arc::clone(deref(v.get_plan()));
            make_mut_plan(&mut p).set_children(vec![child]);
            v.set_plan(p);
        }
        Task::Mpp(v) => {
            let child = deref(v.p.take());
            make_mut_plan(&mut p).set_children(vec![child]);
            v.p = Some(p);
        }
    }
    t
}

impl CopTask {
    /// finishIndexPlan means we no longer add plan to index plan, and compute the network cost for it.
    ///
    /// Preserves `origin_stats.stats_version` in a cloned `StatsInfo` for the table scan without
    /// mutating the index plan's shared `StatsInfo` (N1 §3.4, D10.2 spec §11.4).
    // go: CopTask.finishIndexPlan L1 [M-PLAN]
    pub fn finish_index_plan(&mut self) -> Result<(), Error> {
        if self.index_plan_finished {
            return Ok(());
        }
        self.index_plan_finished = true;
        // index merge case is specially handled for now.
        // We need a elegant way to solve the stats of index merge in this case.
        if let (Some(table_plan), Some(index_plan)) = (&mut self.table_plan, &self.index_plan) {
            let index_stats = index_plan.stats_info().map(Arc::clone);
            let ts = make_mut_plan(table_plan)
                .as_any_mut()
                .downcast_mut::<PhysicalTableScan>()
                .expect("interface conversion: base.PhysicalPlan is not *core.PhysicalTableScan");
            let origin_stats_version = ts.stats_info().map(|s| s.stats_version);
            if let Some(stats) = index_stats {
                let mut new_stats = (*stats).clone();
                if let Some(ver) = origin_stats_version {
                    // keep the original stats version
                    new_stats.stats_version = ver;
                }
                ts.set_stats(Some(Arc::new(new_stats)));
            } else {
                ts.set_stats(None);
            }
        }
        Ok(())
    }

    /// `getStoreType`.
    // go: CopTask.getStoreType L1 [M-IFACE]
    pub fn get_store_type(&self) -> StoreType {
        let Some(table_plan) = &self.table_plan else {
            return kv::TiKV;
        };
        let mut tp = table_plan;
        while !tp.children().is_empty() {
            if tp.children().len() > 1 {
                return kv::TiFlash;
            }
            tp = &tp.children()[0];
        }
        if tp.kind() == PhysicalKind::TableScan {
            return downcast::<PhysicalTableScan>(tp.as_ref()).store_type;
        }
        kv::TiKV
    }
}

/// Attach2Task implements PhysicalPlan interface.
// go: PhysicalIndexMergeJoin.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_index_merge_join(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let x = downcast::<PhysicalIndexMergeJoin>(p.as_ref());
    let inner_child_idx = x.inner_child_idx;
    let inner_plan = deref(x.inner_plan.clone());
    let outer_task = tasks[(1 - inner_child_idx) as usize].convert_to_root_task(ctx)?;
    if inner_child_idx == 1 {
        make_mut_plan(&mut p).set_children(vec![deref(outer_task.plan().cloned()), inner_plan]);
    } else {
        make_mut_plan(&mut p).set_children(vec![inner_plan, deref(outer_task.plan().cloned())]);
    }
    let mut t = RootTask::default();
    t.set_plan(p);
    Ok(Task::Root(t))
}

/// Attach2Task implements PhysicalPlan interface.
// go: PhysicalIndexHashJoin.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_index_hash_join(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let x = downcast::<PhysicalIndexHashJoin>(p.as_ref());
    let inner_child_idx = x.inner_child_idx;
    let inner_plan = deref(x.inner_plan.clone());
    let outer_task = tasks[(1 - inner_child_idx) as usize].convert_to_root_task(ctx)?;
    if inner_child_idx == 1 {
        make_mut_plan(&mut p).set_children(vec![deref(outer_task.plan().cloned()), inner_plan]);
    } else {
        make_mut_plan(&mut p).set_children(vec![inner_plan, deref(outer_task.plan().cloned())]);
    }
    let mut t = RootTask::default();
    t.set_plan(p);
    Ok(Task::Root(t))
}

/// Attach2Task implements PhysicalPlan interface.
// go: PhysicalIndexJoin.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_index_join(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let x = downcast::<PhysicalIndexJoin>(p.as_ref());
    let inner_child_idx = x.inner_child_idx;
    let from_decorrelated_apply = x.from_decorrelated_apply;
    let inner_plan = deref(x.inner_plan.clone());
    let outer_task = tasks[(1 - inner_child_idx) as usize].convert_to_root_task(ctx)?;
    if from_decorrelated_apply {
        ctx.vars
            .stmt_ctx()
            .mark_alternative_logical_plan_same_order_index_join();
    }
    if inner_child_idx == 1 {
        make_mut_plan(&mut p).set_children(vec![deref(outer_task.plan().cloned()), inner_plan]);
    } else {
        make_mut_plan(&mut p).set_children(vec![inner_plan, deref(outer_task.plan().cloned())]);
    }
    let mut t = RootTask::default();
    t.set_plan(p);
    Ok(Task::Root(t))
}

/// RowSize for cost model ver2 is simplified, always use this function to calculate row size.
// go: getAvgRowSize L1
pub fn get_avg_row_size(stats: &StatsInfo, cols: &[Arc<Column>]) -> f64 {
    let mut size = 0.0;
    if let Some(hist_coll) = &stats.hist_coll {
        size = math::max(get_avg_row_size_data_in_disk_by_rows(hist_coll, cols), 0.0);
    } else {
        // Estimate using just the type info.
        for col in cols {
            size += math::max(estimate_type_width(col.get_static_type()) as f64, 0.0);
        }
    }
    size
}

/// `getProj`: a projection of all columns of `p`, on top of `p`.
// go: getProj L1 [M-CTX]
pub fn get_proj(ctx: &PlanCtx<'_>, p: PhysicalPlanRef) -> PhysicalProjection {
    let mut proj = PhysicalProjection {
        exprs: Vec::with_capacity(p.schema().columns.len()),
        ..Default::default()
    }
    .init(
        ctx,
        p.stats_info().map(Arc::clone),
        p.query_block_offset(),
        Vec::new(),
    );
    for col in &p.schema().columns {
        proj.exprs.push(Arc::new(Expr::Column((**col).clone())));
    }
    proj.set_schema(p.schema().clone_schema());
    proj.set_children(vec![p]);
    proj
}

/// `appendExpr`: appends `expr` to the projection and a new column for it to its schema.
///
/// Go's column shares the expression's `*FieldType`; the column gets a copy (`M-FT`).
// go: appendExpr L1 [M-CTX, M-FT]
pub fn append_expr(ctx: &PlanCtx<'_>, p: &mut PhysicalProjection, expr: ExprRef) -> Arc<Column> {
    p.exprs.push(Arc::clone(&expr));

    let ectx = ctx.eval_ctx();
    let col = Column {
        unique_id: ctx.vars.alloc_plan_column_id(),
        ret_type: Arc::new(expr.get_type(&*ectx).into_owned()),
        ..Column::default()
    };
    col.collation_info.set_coercibility(expr.coercibility());
    let col = Arc::new(col);
    let mut schema = p.schema().clone_schema();
    schema.append(vec![Arc::clone(&col)]);
    p.set_schema(schema);
    col
}

/// `extractRows`: the row count of the leaves under `p`'s children.
// go: extractRows L1
pub fn extract_rows(p: &dyn PhysicalPlan) -> f64 {
    let mut f = 0.0;
    for c in p.children() {
        if !c.children().is_empty() {
            f += extract_rows(c.as_ref());
        } else {
            f += stats_of(c.as_ref()).row_count;
        }
    }
    f
}

/// calcPagingCost calculates the cost for paging processing which may increase the seekCnt and reduce scanned rows.
// go: calcPagingCost L1 [M-CTX, M-F2I, M-FMA]
pub fn calc_paging_cost(
    ctx: &PlanCtx<'_>,
    index_plan: &dyn PhysicalPlan,
    mut expect_cnt: u64,
) -> f64 {
    let sess_vars = &*ctx.vars;
    let index_rows = index_plan.stats_count();
    let source_rows = extract_rows(index_plan);
    // with paging, the scanned rows is always less than or equal to source rows.
    if tidb_base::gostd::conv::f64_to_u64(source_rows) < expect_cnt {
        // [M-F2I]
        expect_cnt = tidb_base::gostd::conv::f64_to_u64(source_rows); // [M-F2I]
    }
    let seek_cnt = calculate_seek_cnt(expect_cnt);
    let mut index_selectivity = 1.0;
    if source_rows > index_rows {
        index_selectivity = index_rows / source_rows;
    }
    let seek_factor = sess_vars.get_seek_factor(None);
    let cpu_factor = sess_vars.get_cpu_factor();
    // [M-FMA] task.go:583
    let mut paging_cst = paging_madd(expect_cnt as f64, cpu_factor, seek_cnt * seek_factor);
    // pagingCst *= indexSelectivity (fused with the subtraction below where Go fuses it)

    // we want the diff between idxCst and pagingCst here,
    // however, the idxCst does not contain seekFactor, so a seekFactor needs to be removed
    // [M-FMA] task.go:588
    paging_cst = paging_msub(
        paging_cst,
        index_selectivity,
        sess_vars.get_seek_factor(None),
    );
    math::max(paging_cst, 0.0)
}

/// `x * y + z` the way Go gc compiles task.go:583 (gc multiplies `seekCnt*seekFactor` first
/// and fuses the second product): fused on arm64, ppc64le, s390x, riscv64,
/// loong64, not on amd64 (GOAMD64=v1) (mapping rule `M-FMA`, tracker
/// `data/go_fma_sites.tsv`). Rust never contracts by itself.
// glue: M-FMA helper
#[inline(always)]
fn paging_madd(x: f64, y: f64, z: f64) -> f64 {
    #[cfg(any(
        target_arch = "aarch64",
        all(target_arch = "powerpc64", target_endian = "little"),
        target_arch = "s390x",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    ))]
    {
        x.mul_add(y, z)
    }
    #[cfg(not(any(
        target_arch = "aarch64",
        all(target_arch = "powerpc64", target_endian = "little"),
        target_arch = "s390x",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    )))]
    {
        x * y + z
    }
}

/// `(x * y) - z` the way Go gc compiles `pagingCst *= indexSelectivity` with task.go:588
/// (`pagingCst-seekFactor`): fused on the same targets as task.go:583 (`FNMSUBD` on arm64),
/// a separate multiply and subtract on amd64 (GOAMD64=v1) (mapping rule `M-FMA`).
// glue: M-FMA helper
#[inline(always)]
fn paging_msub(x: f64, y: f64, z: f64) -> f64 {
    #[cfg(any(
        target_arch = "aarch64",
        all(target_arch = "powerpc64", target_endian = "little"),
        target_arch = "s390x",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    ))]
    {
        x.mul_add(y, -z)
    }
    #[cfg(not(any(
        target_arch = "aarch64",
        all(target_arch = "powerpc64", target_endian = "little"),
        target_arch = "s390x",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    )))]
    {
        let p = x * y;
        p - z
    }
}

impl CopTask {
    /// `handleRootTaskConds`: a Selection of the conditions that cannot be pushed to the
    /// store, on top of the root task.
    ///
    /// Go falls back to `SelectionFactor` on any selectivity error; a boundary stub
    /// (`blocked`) of the selectivity code is returned instead, so that the fallback is not
    /// taken silently.
    // go: CopTask.handleRootTaskConds L1 [M-CTX]
    pub fn handle_root_task_conds(
        &self,
        ctx: &PlanCtx<'_>,
        new_task: &mut RootTask,
    ) -> Result<(), Error> {
        if !self.root_task_conds.is_empty() {
            let coll = deref(self.tbl_col_hists.as_ref());
            let sel_factor = match selectivity(ctx, coll, &self.root_task_conds, &[]) {
                Ok((s, _)) => s,
                Err(err) if blocked_by(&err).is_some() => return Err(err),
                Err(err) => {
                    tidb_base::log_debug!(
                        "calculate selectivity failed, use selection factor",
                        "error" => &err,
                    );
                    SELECTION_FACTOR
                }
            };
            let plan = Arc::clone(deref(new_task.get_plan()));
            let mut sel = PhysicalSelection {
                conditions: self.root_task_conds.clone(),
                ..Default::default()
            }
            .init(
                ctx,
                Some(Arc::new(stats_of(plan.as_ref()).scale(sel_factor))),
                plan.query_block_offset(),
                Vec::new(),
            );
            sel.from_data_source = true;
            sel.set_children(vec![plan]);
            new_task.set_plan(Arc::new(sel));
        }
        Ok(())
    }
}

/// Attach2Task attach limit to different cases.
/// For Normal Index Lookup
/// 1: attach the limit to table side or index side of normal index lookup cop task. (normal case, old code, no more
/// explanation here)
///
/// For Index Merge:
/// 2: attach the limit to **table** side for index merge intersection case, cause intersection will invalidate the
/// fetched limit+offset rows from each partial index plan, you can not decide how many you want in advance for partial
/// index path, actually. After we sink limit to table side, we still need an upper root limit to control the real limit
/// count admission.
///
/// 3: attach the limit to **index** side for index merge union case, because each index plan will output the fetched
/// limit+offset (* N path) rows, you still need an embedded pushedLimit inside index merge reader to cut it down.
///
/// 4: attach the limit to the TOP of root index merge operator if there is some root condition exists for index merge
/// intersection/union case.
///
/// The index merge cases (2, 3, 4) are outside the first slice: a cop task with partial
/// index merge plans is a boundary stub. Go's pushed-down Limit shares its child's schema
/// object ("don't use clone()"); it gets a copy here, which is equal: the virtual column
/// expansion that would change the shared schema is itself a boundary stub
/// (`convertToRootTaskImpl`).
// go: PhysicalLimit.Attach2Task L2 (the index merge branches are blocked-by:D10.1)
fn attach2_task_limit(
    ctx: &PlanCtx<'_>,
    p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let limit = downcast::<PhysicalLimit>(p.as_ref());
    let mut t = tasks[0].copy();
    let mut new_partition_by: Vec<SortItem> = Vec::with_capacity(limit.get_partition_by().len());
    for expr in limit.get_partition_by() {
        new_partition_by.push(expr.clone_item());
    }

    let mut sunk = false;
    if let Task::Cop(cop) = &t {
        let mut cop = cop.clone();
        if cop.idx_merge_part_plans_len() == 0 {
            // For double read which requires order being kept, the limit cannot be pushed down to the table side,
            // because handles would be reordered before being sent to table scan.
            if (!cop.keep_order || !cop.index_plan_finished || cop.index_plan.is_none())
                && cop.root_task_conds.is_empty()
            {
                // When limit is pushed down, we should remove its offset.
                let new_count = limit.offset.wrapping_add(limit.count);
                let child = Arc::clone(deref(cop.plan()));
                let child_profile = stats_of(child.as_ref());
                // Strictly speaking, for the row count of stats, we should multiply newCount with "regionNum",
                // but "regionNum" is unknown since the copTask can be a double read, so we ignore it now.
                let stats = derive_limit_stats(child_profile, new_count as f64);
                let mut pushed_down_limit = PhysicalLimit {
                    partition_by: new_partition_by.clone(),
                    count: new_count,
                    ..Default::default()
                }
                .init(
                    ctx,
                    Some(Arc::new(stats)),
                    limit.query_block_offset(),
                    Vec::new(),
                );
                // Don't use clone() so that Limit and its children share the same schema. Otherwise the virtual generated column may not be resolved right.
                // (Go sets it after attaching, from the same child.)
                pushed_down_limit.set_schema(child.schema().clone_schema());
                drop(child);
                let Task::Cop(c) = attach_plan2_task(Arc::new(pushed_down_limit), Task::Cop(cop))
                else {
                    unreachable!("attachPlan2Task returns the task it is given")
                };
                cop = c;
            }
            t = cop.convert_to_root_task(ctx)?;
            sunk = sink_into_index_look_up(ctx, limit, &mut t);
        } else if !cop.idx_merge_is_intersection {
            // We only support push part of the order prop down to index merge build case.
            if cop.root_task_conds.is_empty() {
                // For double read which requires order being kept, the limit cannot be pushed down to the table side,
                // because handles would be reordered before being sent to table scan.
                if cop.index_plan_finished && !cop.keep_order {
                    // when the index plan is finished and index plan is not ordered, sink the limit to the index merge table side.
                    t = suspend_limit_above_table_plan(ctx, limit, &mut cop, &new_partition_by)?;
                } else if !cop.index_plan_finished {
                    // cop.indexPlanFinished = false indicates the table side is a pure table-scan, sink the limit to the index merge index side.
                    let new_count = limit.offset.wrapping_add(limit.count);
                    let part_plans = cop.idx_merge_part_plans.take().unwrap_or_default();
                    let mut limit_children = Vec::with_capacity(part_plans.len());
                    for partial_scan in part_plans {
                        let child_profile = stats_of(partial_scan.as_ref());
                        let stats = derive_limit_stats(child_profile, new_count as f64);
                        let mut pushed_down_limit = PhysicalLimit {
                            partition_by: new_partition_by.clone(),
                            count: new_count,
                            ..Default::default()
                        }
                        .init(
                            ctx,
                            Some(Arc::new(stats)),
                            limit.query_block_offset(),
                            Vec::new(),
                        );
                        pushed_down_limit.set_schema(partial_scan.schema().clone_schema());
                        pushed_down_limit.set_children(vec![partial_scan]);
                        limit_children.push(Arc::new(pushed_down_limit) as PhysicalPlanRef);
                    }
                    cop.idx_merge_part_plans = Some(limit_children);
                    t = cop.convert_to_root_task(ctx)?;
                    sunk = sink_into_index_merge(ctx, limit, &mut t);
                } else {
                    // when there are some limitations, just sink the limit upon the index merge reader.
                    t = cop.convert_to_root_task(ctx)?;
                    sunk = sink_into_index_merge(ctx, limit, &mut t);
                }
            } else {
                // when there are some root conditions, just sink the limit upon the index merge reader.
                t = cop.convert_to_root_task(ctx)?;
                sunk = sink_into_index_merge(ctx, limit, &mut t);
            }
        } else {
            // cop.idx_merge_is_intersection == true:
            // In the index merge with intersection case, only the limit can be pushed down to the index merge table side.
            if cop.root_task_conds.is_empty() {
                if cop.index_plan_finished {
                    // indicates the table side is not a pure table-scan, so we could only append the limit upon the table plan.
                    t = suspend_limit_above_table_plan(ctx, limit, &mut cop, &new_partition_by)?;
                } else {
                    t = cop.convert_to_root_task(ctx)?;
                    sunk = sink_into_index_merge(ctx, limit, &mut t);
                }
            } else {
                // Otherwise, suspend the limit out of index merge reader.
                t = cop.convert_to_root_task(ctx)?;
                sunk = sink_into_index_merge(ctx, limit, &mut t);
            }
        }
    } else if let Task::Mpp(mpp) = &t {
        let new_count = limit.offset.wrapping_add(limit.count);
        let child = Arc::clone(deref(mpp.plan()));
        let child_profile = stats_of(child.as_ref());
        let stats = derive_limit_stats(child_profile, new_count as f64);
        let mut pushed_down_limit = PhysicalLimit {
            count: new_count,
            partition_by: new_partition_by,
            ..Default::default()
        }
        .init(
            ctx,
            Some(Arc::new(stats)),
            limit.query_block_offset(),
            Vec::new(),
        );
        pushed_down_limit.set_schema(child.schema().clone_schema());
        drop(child);
        let mpp = attach_plan2_task(Arc::new(pushed_down_limit), Task::Mpp(mpp.clone()));
        t = mpp.convert_to_root_task(ctx)?;
    }
    if sunk {
        return Ok(t);
    }
    // Skip limit with partition on the root. This is a derived topN and window function
    // will take care of the filter.
    if !limit.get_partition_by().is_empty() {
        return Ok(t);
    }
    Ok(attach_plan2_task(p, t))
}

/// `buildIndexLookUpTask`.
// go: buildIndexLookUpTask L1 [M-CTX, M-PLAN]
pub(crate) fn build_index_look_up_task(ctx: &PlanCtx<'_>, t: &CopTask) -> RootTask {
    let mut new_task = RootTask::default();
    let table_plan = Arc::clone(deref(t.table_plan.as_ref()));
    let index_plan = Arc::clone(deref(t.index_plan.as_ref()));
    let qb_offset = table_plan.query_block_offset();
    let p = crate::core::physical_plans::PhysicalIndexLookUpReader {
        table_plan: Some(table_plan),
        index_plan: Some(index_plan),
        extra_handle_col: t.extra_handle_col.clone(),
        common_handle_cols: t.common_handle_cols.clone(),
        expected_cnt: t.expect_cnt,
        keep_order: t.keep_order,
        plan_part_info: t.phys_plan_part_info.clone(),
        ..Default::default()
    }
    .init(ctx, qb_offset, t.index_look_up_push_down_by);
    // Do not inject the extra Projection even if t.needExtraProj is set, or the schema between the phase-1 agg and
    // the final agg would be broken. Please reference comments for the similar logic in
    // (*copTask).convertToRootTaskImpl() for the PhysicalTableReader case.
    let agg_pushed_down = matches!(
        p.table_plan.as_ref().map(|tp| tp.kind()),
        Some(PhysicalKind::HashAgg | PhysicalKind::StreamAgg)
    );

    if t.need_extra_proj && !agg_pushed_down {
        let schema = t
            .origin_schema
            .as_ref()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        let p_stats = p.stats_info().map(Arc::clone);
        let mut proj = PhysicalProjection {
            exprs: tidb_expression::column2_exprs(&schema.columns),
            ..Default::default()
        }
        .init(ctx, p_stats, qb_offset, Vec::new());
        proj.set_schema((**schema).clone_schema());
        proj.set_children(vec![Arc::new(p)]);
        new_task.set_plan(Arc::new(proj));
    } else {
        new_task.set_plan(Arc::new(p));
    }
    new_task
}

/// setTableScanToTableRowIDScan is to update the isChildOfIndexLookUp attribute of PhysicalTableScan child.
// go: setTableScanToTableRowIDScan L1 [M-PLAN]
pub(crate) fn set_table_scan_to_table_row_id_scan(p: &mut PhysicalPlanRef) {
    if p.kind() == PhysicalKind::TableScan {
        let ts = make_mut_plan(p)
            .as_any_mut()
            .downcast_mut::<PhysicalTableScan>()
            .expect("PhysicalTableScan");
        ts.set_is_child_of_index_look_up(true);
    } else {
        crate::map_children(p, |mut child| {
            set_table_scan_to_table_row_id_scan(&mut child);
            child
        });
    }
}

/// `sinkIntoIndexLookUp`.
///
/// Mutates `reader` (clearing `table_plans` before writing `table_plan`'s `TableScan` stats and
/// rebuilding `table_plans` afterwards) BEFORE optionally wrapping `root` in `extraProj` so `Arc`
/// refcounts stay unique (N1 §3.4, D10.2 spec §11.3 item 4).
// go: PhysicalLimit.sinkIntoIndexLookUp L1 [M-CTX, M-PLAN]
fn sink_into_index_look_up(ctx: &PlanCtx<'_>, limit: &PhysicalLimit, t: &mut Task) -> bool {
    let Task::Root(root) = t else {
        panic!("interface conversion: base.Task is not *core.RootTask");
    };
    let is_double_read;
    let is_proj;
    let need_extra_proj;
    {
        let plan = deref(root.get_plan());
        let reader_ref: &crate::core::physical_plans::PhysicalIndexLookUpReader = if let Some(r) =
            plan.as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
        {
            is_double_read = true;
            is_proj = false;
            r
        } else if plan.kind() == PhysicalKind::Projection {
            is_proj = true;
            let Some(r) = plan.children().first().and_then(|c| {
                c.as_any()
                    .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
            }) else {
                return false;
            };
            is_double_read = true;
            r
        } else {
            return false;
        };
        let _ = is_double_read;
        // We can sink Limit into IndexLookUpReader only if tablePlan contains no Selection.
        let Some(tp) = reader_ref.table_plan.as_ref() else {
            return false;
        };
        if tp.kind() != PhysicalKind::TableScan {
            return false;
        }
        need_extra_proj = limit.schema().len() != reader_ref.schema().len();
    }

    let limit_stats = limit.stats_info().map(Arc::clone);
    let pushed_limit = crate::core::physical_plans::PushedDownLimit {
        offset: limit.offset,
        count: limit.count,
    };

    let apply_to_reader = |reader_plan: &mut PhysicalPlanRef| {
        let reader = make_mut_plan(reader_plan)
            .as_any_mut()
            .downcast_mut::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
            .expect("PhysicalIndexLookUpReader");
        reader.pushed_limit = Some(pushed_limit);
        // Clear table_plans BEFORE mutating table_plan to avoid CoW splitting TableRowIDScan.
        reader.table_plans.clear();
        let tp = reader.table_plan.as_mut().expect("tablePlan");
        let ts = make_mut_plan(tp)
            .as_any_mut()
            .downcast_mut::<PhysicalTableScan>()
            .expect("PhysicalTableScan");
        let origin_stats = ts.stats_info().map(Arc::clone);
        let origin_rc = origin_stats
            .as_ref()
            .expect("runtime error: invalid memory address or nil pointer dereference")
            .row_count;
        let limit_rc = limit_stats
            .as_ref()
            .expect("runtime error: invalid memory address or nil pointer dereference")
            .row_count;
        if origin_rc >= limit_rc {
            // Only reset the table scan stats when its row estimation is larger than the limit count.
            // When indexLookUp push down is enabled, some rows have been looked up in TiKV side,
            // and the rows processed by the TiDB table scan may be less than the limit count.
            let mut new_stats = (**limit_stats.as_ref().expect("stats")).clone();
            if let Some(orig) = origin_stats {
                // keep the original stats version
                new_stats.stats_version = orig.stats_version;
            }
            ts.set_stats(Some(Arc::new(new_stats)));
        }
        reader.table_plans = crate::core::initialize::flatten_list_push_down_plan(tp);
        reader.set_stats(limit_stats.clone());
    };

    let root_plan = root.p.as_mut().expect("root plan");
    if is_proj {
        let proj = make_mut_plan(root_plan);
        apply_to_reader(&mut proj.children_mut()[0]);
        proj.set_stats(limit_stats.clone());
    } else {
        apply_to_reader(root_plan);
    }

    if need_extra_proj {
        let limit_schema = limit.schema().clone_schema();
        let mut extra_proj = PhysicalProjection {
            exprs: tidb_expression::column2_exprs(&limit_schema.columns),
            ..Default::default()
        }
        .init(ctx, limit_stats, limit.query_block_offset(), Vec::new());
        extra_proj.set_schema(limit_schema);
        // If the root.p is already a Projection. We left the optimization for the later Projection Elimination.
        let prev = root.p.take().expect("root plan");
        extra_proj.set_children(vec![prev]);
        root.set_plan(Arc::new(extra_proj));
    }

    true
}

/// Helper matching the `suspendLimitAboveTablePlan` closure in `PhysicalLimit.Attach2Task`.
// go-part: PhysicalLimit.Attach2Task (suspendLimitAboveTablePlan)
fn suspend_limit_above_table_plan(
    ctx: &PlanCtx<'_>,
    limit: &PhysicalLimit,
    cop: &mut CopTask,
    new_partition_by: &[SortItem],
) -> Result<Task, Error> {
    let new_count = limit.offset.wrapping_add(limit.count);
    let child = cop
        .table_plan
        .take()
        .expect("runtime error: invalid memory address or nil pointer dereference");
    let child_profile = stats_of(child.as_ref());
    // but "regionNum" is unknown since the copTask can be a double read, so we ignore it now.
    let stats = derive_limit_stats(child_profile, new_count as f64);
    let mut pushed_down_limit = PhysicalLimit {
        partition_by: new_partition_by.to_vec(),
        count: new_count,
        ..Default::default()
    }
    .init(
        ctx,
        Some(Arc::new(stats)),
        limit.query_block_offset(),
        Vec::new(),
    );
    pushed_down_limit.set_schema(child.schema().clone_schema());
    pushed_down_limit.set_children(vec![child]);
    cop.table_plan = Some(Arc::new(pushed_down_limit));
    cop.convert_to_root_task(ctx)
}

/// `sinkIntoIndexMerge`.
///
/// Matches Go `task.go:801-852`: embeds `PushedDownLimit` on `PhysicalIndexMergeReader` when
/// `tablePlan` is a pure `*PhysicalTableScan` (leaving `ts.StatsInfo()` unchanged, as Go's
/// lines 825-832 compare `ts.StatsInfo()` against itself), and wraps in an extra
/// `PhysicalProjection` whenever any output column differs by `EqualColumn`.
// go: PhysicalLimit.sinkIntoIndexMerge L1 [M-CTX, M-PLAN]
fn sink_into_index_merge(ctx: &PlanCtx<'_>, limit: &PhysicalLimit, t: &mut Task) -> bool {
    let Task::Root(root) = t else {
        panic!("interface conversion: base.Task is not *core.RootTask");
    };
    let is_proj;
    let need_proj;
    {
        let plan = deref(root.get_plan());
        let reader_ref: &crate::core::physical_plans::PhysicalIndexMergeReader = if let Some(r) =
            plan.as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
        {
            is_proj = false;
            r
        } else if plan.kind() == PhysicalKind::Projection {
            is_proj = true;
            let Some(r) = plan.children().first().and_then(|c| {
                c.as_any()
                    .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
            }) else {
                return false;
            };
            r
        } else {
            return false;
        };
        let Some(tp) = reader_ref.table_plan.as_ref() else {
            return false;
        };
        if tp.kind() != PhysicalKind::TableScan {
            return false;
        }
        let root_schema = plan.schema();
        let mut np = limit.schema().len() != root_schema.len();
        if !np {
            for i in 0..limit.schema().len() {
                if !limit.schema().columns[i]
                    .equal_column(&Expr::Column(Column::clone(&root_schema.columns[i])))
                {
                    np = true;
                    break;
                }
            }
        }
        need_proj = np;
    }

    let pushed_limit = crate::core::physical_plans::PushedDownLimit {
        count: limit.count,
        offset: limit.offset,
    };
    let apply_to_reader = |reader_plan: &mut PhysicalPlanRef| {
        let reader = make_mut_plan(reader_plan)
            .as_any_mut()
            .downcast_mut::<crate::core::physical_plans::PhysicalIndexMergeReader>()
            .expect("PhysicalIndexMergeReader");
        reader.pushed_limit = Some(pushed_limit);
    };
    let root_plan = root.p.as_mut().expect("root plan");
    if is_proj {
        let mut child = Arc::clone(&root_plan.children()[0]);
        apply_to_reader(&mut child);
        make_mut_plan(root_plan).set_children(vec![child]);
    } else {
        apply_to_reader(root_plan);
    }

    if need_proj {
        let limit_schema = limit.schema().clone_schema();
        let mut extra_proj = PhysicalProjection {
            exprs: tidb_expression::column2_exprs(&limit_schema.columns),
            ..Default::default()
        }
        .init(
            ctx,
            limit.stats_info().map(Arc::clone),
            limit.query_block_offset(),
            Vec::new(),
        );
        extra_proj.set_schema(limit_schema);
        // If the root.p is already a Projection. We left the optimization for the later Projection Elimination.
        let prev = root.p.take().expect("root plan");
        extra_proj.set_children(vec![prev]);
        root.set_plan(Arc::new(extra_proj));
    }
    true
}

/// handleAdvisorySortItemsForIndexMerge handles TopN pushdown when IndexMerge
/// has advisory sort items satisfaction info. It pushes Limit to partial paths that
/// satisfy the sort order and TopN to those that do not, then keeps a root TopN
/// for the final merge.
// go: handleAdvisorySortItemsForIndexMerge L1 [M-CTX, M-PLAN]
fn handle_advisory_sort_items_for_index_merge(
    ctx: &PlanCtx<'_>,
    p: PhysicalPlanRef,
    top_n: &PhysicalTopN,
    cop_task: &mut CopTask,
) -> Result<Task, Error> {
    let new_count = top_n.offset.wrapping_add(top_n.count);
    let mut cols: Vec<Arc<Column>> = Vec::with_capacity(top_n.by_items.len());
    for item in &top_n.by_items {
        cols.extend(tidb_expression::util::extract_columns(&item.expr));
    }
    let mut new_partition_by: Vec<SortItem> = Vec::with_capacity(top_n.get_partition_by().len());
    for expr in top_n.get_partition_by() {
        new_partition_by.push(expr.clone_item());
    }

    let match_results = cop_task.idx_merge_part_plans_match_results.clone();
    if let Some(part_plans) = cop_task.idx_merge_part_plans.as_mut() {
        for (i, partial_plan) in part_plans.iter_mut().enumerate() {
            if match_results.get(i).is_some_and(|r| r.matched()) {
                // This partial path satisfies the sort order, push Limit.
                let child_profile = stats_of(partial_plan.as_ref());
                let stats = derive_limit_stats(child_profile, new_count as f64);
                let mut pushed_down_limit = PhysicalLimit {
                    count: new_count,
                    partition_by: new_partition_by.clone(),
                    ..Default::default()
                }
                .init(
                    ctx,
                    Some(Arc::new(stats)),
                    top_n.query_block_offset(),
                    Vec::new(),
                );
                pushed_down_limit.set_schema(partial_plan.schema().clone_schema());
                pushed_down_limit.set_children(vec![Arc::clone(partial_plan)]);
                *partial_plan = Arc::new(pushed_down_limit);
            } else if PhysicalTopN::can_push_to_index_plan(Some(partial_plan), &cols) {
                // This partial path does not satisfy the sort order, push TopN.
                let pushed_top_n = top_n.get_pushed_down_top_n(ctx, Arc::clone(partial_plan));
                *partial_plan = Arc::new(pushed_top_n);
            }
        }
    }

    // Push TopN to the table plan side if it exists.
    if let Some(table_plan) = cop_task.table_plan.take() {
        let pushed_top_n = top_n.get_pushed_down_top_n(ctx, table_plan);
        cop_task.table_plan = Some(Arc::new(pushed_top_n));
    }

    // Keep the root TopN as the final merge layer.
    let root_task = cop_task.convert_to_root_task(ctx)?;
    if !top_n.get_partition_by().is_empty() {
        return Ok(root_task);
    }
    Ok(attach_plan2_task(p, root_task))
}

/// Attach2Task implements PhysicalPlan interface.
// go: PhysicalSort.Attach2Task L1 [M-PLAN]
fn attach2_task_sort(p: PhysicalPlanRef, tasks: &[Task]) -> Task {
    debug_assert!(p.as_any().is::<PhysicalSort>());
    let mut t = tasks[0].copy();
    t = attach_plan2_task(p, t);
    t
}

/// Attach2Task implements PhysicalPlan interface.
// go: NominalSort.Attach2Task L1 [M-PLAN]
fn attach2_task_nominal_sort(p: PhysicalPlanRef, tasks: &[Task]) -> Task {
    if downcast::<NominalSort>(p.as_ref()).only_column {
        return tasks[0].clone();
    }
    let mut t = tasks[0].copy();
    t = attach_plan2_task(p, t);
    t
}

/// Attach2Task implements PhysicalPlan interface.
///
/// The TiFlash branch (`attach2TaskForTiFlash`) is MPP-only and not ported (X): it is
/// blocked. `exhaust_physical_plans4_logical_join` already blocks before any MPP join is
/// built, so the branch is unreachable today.
// go: PhysicalHashJoin.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_hash_join(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    if downcast::<PhysicalHashJoin>(p.as_ref()).store_tp == kv::TiFlash {
        // glue: stub of PhysicalHashJoin.attach2TaskForTiFlash, blocked-by:DEF.MPP (MPP join tasks are not ported)
        return Err(blocked(
            "DEF.MPP",
            "PhysicalHashJoin.attach2TaskForTiFlash: TiFlash (MPP) hash join tasks are not ported",
        ));
    }
    let l_task = tasks[0].convert_to_root_task(ctx)?;
    let r_task = tasks[1].convert_to_root_task(ctx)?;
    make_mut_plan(&mut p).set_children(vec![
        deref(l_task.plan().cloned()),
        deref(r_task.plan().cloned()),
    ]);
    let mut task = RootTask::default();
    task.set_plan(p);
    Ok(Task::Root(task))
}

/// Attach2Task implements PhysicalPlan interface for `PhysicalUnionAll`.
// go: PhysicalUnionAll.Attach2Task L2 (MPP TiFlash union is DEF.MPP; converts child tasks to root tasks)
fn attach2_task_union_all(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let mut child_plans = Vec::with_capacity(tasks.len());
    for t in tasks {
        let rt = t.convert_to_root_task(ctx)?;
        child_plans.push(deref(rt.plan().cloned()));
    }
    make_mut_plan(&mut p).set_children(child_plans);
    let mut root = RootTask::default();
    root.set_plan(p);
    Ok(Task::Root(root))
}

/// Attach2Task implements PhysicalPlan interface.
// go: PhysicalApply.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_apply(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let l_task = tasks[0].convert_to_root_task(ctx)?;
    let r_task = tasks[1].convert_to_root_task(ctx)?;
    make_mut_plan(&mut p).set_children(vec![
        deref(l_task.plan().cloned()),
        deref(r_task.plan().cloned()),
    ]);
    let join_type = downcast::<crate::core::physical_plans::PhysicalApply>(p.as_ref())
        .hash_join
        .base_join
        .join_type;
    let schema = crate::core::util::build_physical_join_schema(join_type, p.as_ref());
    make_mut_plan(&mut p).set_schema(schema);
    let mut t = RootTask::default();
    t.set_plan(p);
    Ok(Task::Root(t))
}

/// Attach2Task implements PhysicalPlan interface.
// go: PhysicalMergeJoin.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_merge_join(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    debug_assert!(p.as_any().is::<PhysicalMergeJoin>());
    let l_task = tasks[0].convert_to_root_task(ctx)?;
    let r_task = tasks[1].convert_to_root_task(ctx)?;
    make_mut_plan(&mut p).set_children(vec![
        deref(l_task.plan().cloned()),
        deref(r_task.plan().cloned()),
    ]);
    let mut t = RootTask::default();
    t.set_plan(p);
    Ok(Task::Root(t))
}

impl PhysicalTopN {
    /// `getPushedDownTopN`: a copy of this TopN with `Count` = offset + count, on top of
    /// `child_plan`.
    // go: PhysicalTopN.getPushedDownTopN L1 [M-CTX]
    fn get_pushed_down_top_n(
        &self,
        ctx: &PlanCtx<'_>,
        child_plan: PhysicalPlanRef,
    ) -> PhysicalTopN {
        let mut new_by_items: Vec<ByItems> = Vec::with_capacity(self.by_items.len());
        for expr in &self.by_items {
            new_by_items.push(expr.clone_item());
        }
        let mut new_partition_by: Vec<SortItem> = Vec::with_capacity(self.get_partition_by().len());
        for expr in self.get_partition_by() {
            new_partition_by.push(expr.clone_item());
        }
        let new_count = self.offset.wrapping_add(self.count);
        let child_profile = stats_of(child_plan.as_ref());
        // Strictly speaking, for the row count of pushed down TopN, we should multiply newCount with "regionNum",
        // but "regionNum" is unknown since the copTask can be a double read, so we ignore it now.
        let stats = derive_limit_stats(child_profile, new_count as f64);
        let mut top_n = PhysicalTopN {
            by_items: new_by_items,
            partition_by: new_partition_by,
            count: new_count,
            ..Default::default()
        }
        .init(
            ctx,
            Some(Arc::new(stats)),
            self.query_block_offset(),
            vec![self.get_child_req_props(0).map(Arc::clone)],
        );
        top_n.set_children(vec![child_plan]);
        top_n
    }

    /// canPushToIndexPlan checks if this TopN can be pushed to the index side of copTask.
    /// It can be pushed to the index side when all columns used by ByItems are available from the index side and there's no prefix index column.
    // go: PhysicalTopN.canPushToIndexPlan L1
    fn can_push_to_index_plan(
        index_plan: Option<&PhysicalPlanRef>,
        by_item_cols: &[Arc<Column>],
    ) -> bool {
        // If we call canPushToIndexPlan and there's no index plan, we should go into the index merge case.
        // Index merge case is specially handled for now. So we directly return false here.
        // So we directly return false.
        let Some(index_plan) = index_plan else {
            return false;
        };
        let schema = index_plan.schema();
        for col in by_item_cols {
            let pos = schema.column_index(col);
            if pos == -1 {
                return false;
            }
            if schema.columns[pos as usize].is_prefix {
                return false;
            }
        }
        true
    }

    /// canExpressionConvertedToPB checks whether each of the the expression in TopN can be converted to pb.
    // go: PhysicalTopN.canExpressionConvertedToPB L1 [M-CTX]
    fn can_expression_converted_to_pb(
        &self,
        ctx: &PlanCtx<'_>,
        store_tp: StoreType,
    ) -> Result<bool, Error> {
        let mut exprs = Vec::with_capacity(self.by_items.len());
        for item in &self.by_items {
            exprs.push(Arc::clone(&item.expr));
        }
        Ok(can_exprs_push_down(&ctx.push_down_ctx()?, &exprs, store_tp))
    }

    /// containVirtualColumn checks whether TopN.ByItems contains virtual generated columns.
    // go: PhysicalTopN.containVirtualColumn L1
    fn contain_virtual_column(&self, t_cols: &[Arc<Column>]) -> bool {
        let mut t_col_set = std::collections::HashSet::with_capacity(t_cols.len());
        for t_col in t_cols {
            if t_col.id > 0 && t_col.virtual_expr.is_some() {
                t_col_set.insert(t_col.id);
            }
        }
        for by in &self.by_items {
            let cols = extract_columns(&by.expr);
            for col in cols {
                if t_col_set.contains(&col.id) {
                    // A column with ID > 0 indicates that the column can be resolved by data source.
                    return true;
                }
            }
        }
        false
    }

    /// canPushDownToTiKV checks whether this topN can be pushed down to TiKV.
    // go: PhysicalTopN.canPushDownToTiKV L1 [M-CTX]
    fn can_push_down_to_ti_kv(&self, ctx: &PlanCtx<'_>, cop_task: &CopTask) -> Result<bool, Error> {
        if !self.can_expression_converted_to_pb(ctx, kv::TiKV)? {
            return Ok(false);
        }
        if !cop_task.root_task_conds.is_empty() {
            return Ok(false);
        }
        if !cop_task.index_plan_finished && cop_task.idx_merge_part_plans_len() > 0 {
            for partial_plan in cop_task.idx_merge_part_plans.iter().flatten() {
                if self.contain_virtual_column(&partial_plan.schema().columns) {
                    return Ok(false);
                }
            }
        } else if self.contain_virtual_column(&deref(cop_task.plan()).schema().columns) {
            return Ok(false);
        }
        Ok(true)
    }

    /// canPushDownToTiFlash checks whether this topN can be pushed down to TiFlash.
    // go: PhysicalTopN.canPushDownToTiFlash L1 [M-CTX]
    fn can_push_down_to_ti_flash(
        &self,
        ctx: &PlanCtx<'_>,
        mpp_task: &MppTask,
    ) -> Result<bool, Error> {
        if !self.can_expression_converted_to_pb(ctx, kv::TiFlash)? {
            return Ok(false);
        }
        if self.contain_virtual_column(&deref(mpp_task.plan()).schema().columns) {
            return Ok(false);
        }
        Ok(true)
    }
}

/// The leaf of a cop task's table plan for writing, and whether its parent is a Selection
/// (Go's `selOnTblScan` after the walk down `Children()[0]`).
// glue: the leaf walk of PhysicalTopN.pushLimitDownToTiDBCop
fn leaf_of(p: &PhysicalPlanRef) -> (&PhysicalPlanRef, Option<&PhysicalPlanRef>) {
    let mut sel_on_tbl_scan = None;
    let mut final_tbl_scan_plan = p;
    while !final_tbl_scan_plan.children().is_empty() {
        sel_on_tbl_scan =
            (final_tbl_scan_plan.kind() == PhysicalKind::Selection).then_some(final_tbl_scan_plan);
        final_tbl_scan_plan = &final_tbl_scan_plan.children()[0];
    }
    (final_tbl_scan_plan, sel_on_tbl_scan)
}

/// `f` on the leaf of `p` for writing (copy-on-write along the path, `M-PLAN`).
// glue: the in-place writes of PhysicalTopN.pushLimitDownToTiDBCop
fn with_leaf_mut(p: &mut PhysicalPlanRef, f: &mut dyn FnMut(&mut PhysicalPlanRef)) {
    if p.children().is_empty() {
        f(p);
        return;
    }
    crate::map_children(p, |mut child| {
        with_leaf_mut(&mut child, f);
        child
    });
}

impl PhysicalTopN {
    /// For upstream issue `51723`,
    /// This function only supports `CLUSTER_SLOW_QUERY`,
    /// it will change plan from
    /// TopN -> TableReader -> TableFullScan[cop] to
    /// TopN -> TableReader -> Limit[cop] -> TableFullScan[cop] + keepOrder
    ///
    /// Go's `(nil, false)` is `None`. Go replaces `copTsk.tablePlan` by its clone before
    /// any check, so the caller's task holds the clone even when nothing is pushed: `cop_tsk`
    /// is changed in place likewise.
    // go: PhysicalTopN.pushLimitDownToTiDBCop L1 [M-CTX, M-PLAN]
    fn push_limit_down_to_ti_db_cop(
        &self,
        ctx: &PlanCtx<'_>,
        this: &PhysicalPlanRef,
        cop_tsk: &mut CopTask,
    ) -> Result<Option<Task>, Error> {
        if cop_tsk.index_plan.is_some() || cop_tsk.table_plan.is_none() {
            return Ok(None);
        }

        let mut sel_selectivity = 0.0;

        cop_tsk.table_plan = match deref(cop_tsk.table_plan.as_ref()).clone_plan() {
            Ok(p) => Some(p),
            Err(_) => return Ok(None),
        };
        let table_plan = deref(cop_tsk.table_plan.as_ref());
        let (final_tbl_scan_plan, sel_on_tbl_scan) = leaf_of(table_plan);

        if final_tbl_scan_plan.kind() != PhysicalKind::TableScan {
            return Ok(None);
        }
        let tbl_scan = downcast::<PhysicalTableScan>(final_tbl_scan_plan.as_ref());

        // Check the table is `CLUSTER_SLOW_QUERY` or not.
        if tbl_scan.table.name.o != CLUSTER_TABLE_SLOW_LOG {
            return Ok(None);
        }

        let Some(cols_prop) = get_prop_by_order_by_items(&self.by_items) else {
            return Ok(None);
        };
        let handle_col = deref(deref(tbl_scan.handle_cols.as_ref()).get_col(0));
        if cols_prop.sort_items.len() != 1
            || !cols_prop.sort_items[0]
                .col
                .equal(&Expr::Column((**handle_col).clone()))
        {
            return Ok(None);
        }
        let tbl_scan_rows = stats_of(tbl_scan).row_count;
        if let Some(sel) = sel_on_tbl_scan
            && tbl_scan_rows > 0.0
        {
            sel_selectivity = stats_of(sel.as_ref()).row_count / tbl_scan_rows;
        }
        let desc = cols_prop.sort_items[0].desc;
        with_leaf_mut(deref(cop_tsk.table_plan.as_mut()), &mut |leaf| {
            let ts = downcast_mut::<PhysicalTableScan>(leaf);
            ts.desc = desc;
            ts.keep_order = true;
        });

        let child_profile = stats_of(deref(cop_tsk.plan()).as_ref());
        let new_count = self.offset.wrapping_add(self.count);
        let stats = derive_limit_stats(child_profile, new_count as f64);
        let mut pushed_limit = PhysicalLimit {
            count: new_count,
            ..Default::default()
        }
        .init(
            ctx,
            Some(Arc::new(stats)),
            self.query_block_offset(),
            Vec::new(),
        );
        pushed_limit.set_schema(deref(cop_tsk.table_plan.as_ref()).schema().clone_schema());
        // Go's copTsk is the caller's task: it holds the pushed limit from here on.
        let Task::Cop(mut c) =
            attach_plan2_task(Arc::new(pushed_limit), Task::Cop(std::mem::take(cop_tsk)))
        else {
            unreachable!("attachPlan2Task returns the task it is given")
        };
        {
            // child := pushedLimit.Children()[0]
            let limit = make_mut_plan(deref(c.table_plan.as_mut()));
            let child = &mut limit.children_mut()[0];
            let scaled = stats_of(child.as_ref()).scale_by_expect_cnt(new_count as f64);
            make_mut_plan(child).set_stats(Some(scaled));
        }
        if sel_selectivity > 0.0 && sel_selectivity < 1.0 {
            let limit_child = Arc::clone(&deref(c.table_plan.as_ref()).children()[0]);
            let scaled_row_count = stats_of(limit_child.as_ref()).row_count / sel_selectivity;
            with_leaf_mut(deref(c.table_plan.as_mut()), &mut |leaf| {
                let scaled = stats_of(leaf.as_ref()).scale_by_expect_cnt(scaled_row_count);
                make_mut_plan(leaf).set_stats(Some(scaled));
            });
        }
        let root_task = c.convert_to_root_task(ctx)?;
        Ok(Some(attach_plan2_task(Arc::clone(this), root_task)))
    }
}

/// Attach2Task implements the PhysicalPlan interface.
///
/// The index merge reader with advisory sort items (`handleAdvisorySortItemsForIndexMerge`)
/// is outside the first slice: a boundary stub on that branch.
// go: PhysicalTopN.Attach2Task L2 (the index merge branch is blocked-by:D10.1)
fn attach2_task_top_n(
    ctx: &PlanCtx<'_>,
    p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let mut t = tasks[0].copy();
    if let Task::Cop(cop_task) = &t
        && cop_task
            .partial_order_match_result
            .as_ref()
            .is_some_and(|m| m.matched)
    {
        let cop_task = cop_task.clone();
        return handle_partial_order_top_n(ctx, p, cop_task);
    }
    let top_n = downcast::<PhysicalTopN>(p.as_ref());
    let mut cols = Vec::with_capacity(top_n.by_items.len());
    for item in &top_n.by_items {
        cols.extend(extract_columns(&item.expr));
    }
    let need_push_down = !cols.is_empty();
    if let Task::Cop(cop_task) = &mut t
        && need_push_down
        && cop_task.get_store_type() == kv::TiDB
        && cop_task.root_task_conds.is_empty()
    {
        let new_task = top_n.push_limit_down_to_ti_db_cop(ctx, &p, cop_task)?;
        if let Some(new_task) = new_task {
            return Ok(new_task);
        }
    }
    let push_to_ti_kv = match &t {
        Task::Cop(cop_task) if need_push_down => {
            top_n.can_push_down_to_ti_kv(ctx, cop_task)? && cop_task.root_task_conds.is_empty()
        }
        _ => false,
    };
    if push_to_ti_kv {
        let Task::Cop(cop_task) = &mut t else {
            unreachable!("checked above")
        };
        // Handle IndexMerge with advisory sort items when some (but not all)
        // partial paths satisfy the sort order. When all paths satisfy, the
        // existing Limit pushdown via attach2Task4PhysicalLimit gives a better plan.
        if cop_task.idx_merge_part_plans_len() > 0
            && !cop_task.index_plan_finished
            && !cop_task.idx_merge_is_intersection
            && cop_task.idx_merge_match_with_advisory_sort_items
        {
            let all_satisfy = cop_task
                .idx_merge_part_plans_match_results
                .iter()
                .all(|r| r.matched());
            if !all_satisfy {
                return handle_advisory_sort_items_for_index_merge(
                    ctx,
                    Arc::clone(&p),
                    top_n,
                    cop_task,
                );
            }
        }
        // If all columns in topN are from index plan, we push it to index plan, otherwise we finish the index plan and
        // push it to table plan.
        if !cop_task.index_plan_finished
            && PhysicalTopN::can_push_to_index_plan(cop_task.index_plan.as_ref(), &cols)
        {
            let index_plan = deref(cop_task.index_plan.take());
            let pushed_down_top_n = top_n.get_pushed_down_top_n(ctx, index_plan);
            cop_task.index_plan = Some(Arc::new(pushed_down_top_n));
        } else {
            // It works for both normal index scan and index merge scan.
            cop_task.finish_index_plan()?;
            let table_plan = deref(cop_task.table_plan.take());
            let pushed_down_top_n = top_n.get_pushed_down_top_n(ctx, table_plan);
            cop_task.table_plan = Some(Arc::new(pushed_down_top_n));
        }
    } else if let Task::Mpp(mpp_task) = &mut t
        && need_push_down
        && top_n.can_push_down_to_ti_flash(ctx, mpp_task)?
    {
        let child = deref(mpp_task.p.take());
        let pushed_down_top_n = top_n.get_pushed_down_top_n(ctx, child);
        mpp_task.p = Some(Arc::new(pushed_down_top_n));
    }
    let root_task = t.convert_to_root_task(ctx)?;
    // Skip TopN with partition on the root. This is a derived topN and window function
    // will take care of the filter.
    if !top_n.get_partition_by().is_empty() {
        return Ok(t);
    }
    Ok(attach_plan2_task(p, root_task))
}

/// handlePartialOrderTopN handles the partial order TopN scenario.
///
/// Case 1: two-phase TopN, where TiDB keeps TopN and TiKV applies a partial-order Limit:
///
/// ```text
/// TopN(with partial info)
///   └─IndexLookUp
///      └─Limit(with partial info)
/// ```
///
/// Case 2: one-phase TopN, where the whole TopN can be executed in the coprocessor:
///
/// ```text
/// TopN(with partial info)
///   ├─IndexPlan
///   └─TablePlan
/// ```
// go: handlePartialOrderTopN L1 [M-CTX, M-PLAN]
fn handle_partial_order_top_n(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    mut cop_task: CopTask,
) -> Result<Task, Error> {
    let match_result = Arc::clone(deref(cop_task.partial_order_match_result.as_ref()));
    let (partial_ordered_limit, qb_offset) = {
        let top_n = downcast_mut::<PhysicalTopN>(&mut p);
        let partial_ordered_limit = top_n.count.wrapping_add(top_n.offset);
        top_n.prefix_col = match_result.prefix_col.as_ref().map(Arc::clone);
        top_n.prefix_len = match_result.prefix_len;
        (partial_ordered_limit, top_n.query_block_offset())
    };

    let can_push_limit = cop_task.idx_merge_part_plans_len() == 0
        && !cop_task.index_plan_finished
        && cop_task.root_task_conds.is_empty()
        && cop_task.index_plan.is_some();
    if can_push_limit {
        let max_x = estimate_max_x_for_partial_order(ctx, &cop_task);
        let estimated_rows = partial_ordered_limit as f64 + max_x as f64;
        let index_plan = deref(cop_task.index_plan.take());
        let child_profile = stats_of(index_plan.as_ref());
        let limit_stats = derive_limit_stats(child_profile, estimated_rows);

        let mut pushed_down_limit = PhysicalLimit {
            count: partial_ordered_limit,
            prefix_col: match_result.prefix_col.as_ref().map(Arc::clone),
            prefix_len: match_result.prefix_len,
            ..Default::default()
        }
        .init(ctx, Some(Arc::new(limit_stats)), qb_offset, Vec::new());
        pushed_down_limit.set_schema(index_plan.schema().clone_schema());
        pushed_down_limit.set_children(vec![index_plan]);
        cop_task.index_plan = Some(Arc::new(pushed_down_limit));
    }
    let root_task = cop_task.convert_to_root_task(ctx)?;
    Ok(attach_plan2_task(p, root_task))
}

/// estimateMaxXForPartialOrder estimates the extra rows X to read for partial order optimization.
// go: estimateMaxXForPartialOrder L1 [M-CTX]
fn estimate_max_x_for_partial_order(_ctx: &PlanCtx<'_>, _cop_task: &CopTask) -> u64 {
    0
}

/// Attach2Task implements PhysicalPlan interface.
// go: PhysicalProjection.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_projection(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let mut t = tasks[0].copy();
    let pushed = {
        let exprs = &downcast::<PhysicalProjection>(p.as_ref()).exprs;
        match &t {
            Task::Cop(cop) => {
                (cop.root_task_conds.is_empty() && cop.idx_merge_part_plans_len() == 0)
                    && can_exprs_push_down(&ctx.push_down_ctx()?, exprs, cop.get_store_type())
            }
            Task::Mpp(_) => can_exprs_push_down(&ctx.push_down_ctx()?, exprs, kv::TiFlash),
            Task::Root(_) => false,
        }
    };
    if pushed {
        match t {
            Task::Cop(_) => {
                let cop_task = attach_plan2_task(p, t);
                return Ok(cop_task);
            }
            Task::Mpp(mut mpp) => {
                let child = deref(mpp.p.take());
                make_mut_plan(&mut p).set_children(vec![child]);
                mpp.p = Some(p);
                return Ok(Task::Mpp(mpp));
            }
            Task::Root(_) => unreachable!("a root task is not pushed"),
        }
    }
    t = t.convert_to_root_task(ctx)?;
    t = attach_plan2_task(p, t);
    if let Task::Root(root) = &tasks[0]
        && root.is_empty()
    {
        let Task::Root(t) = &mut t else {
            panic!("interface conversion: base.Task is not *core.RootTask");
        };
        t.set_empty(true);
    }
    Ok(t)
}

/// Attach2Task implements the PhysicalPlan interface.
// go: PhysicalExpand.Attach2Task L1 [M-PLAN, M-CTX]
fn attach2_task_expand(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let t = tasks[0].copy();
    // current expand can only be run in MPP TiFlash mode or Root Tidb mode.
    // if expr inside could not be pushed down to tiFlash, it will error in converting to pb side.
    if let Task::Mpp(mut mpp) = t {
        let child = deref(mpp.p.take());
        make_mut_plan(&mut p).set_children(vec![child]);
        mpp.p = Some(p);
        return Ok(Task::Mpp(mpp));
    }
    // For root task
    // since expand should be in root side accordingly, convert to root task now.
    let root = t.convert_to_root_task(ctx)?;
    let mut t = attach_plan2_task(p, root);
    if let Task::Root(root) = &tasks[0]
        && root.is_empty()
    {
        let Task::Root(t) = &mut t else {
            panic!("interface conversion: base.Task is not *core.RootTask");
        };
        t.set_empty(true);
    }
    Ok(t)
}

/// Attach2Task implements PhysicalPlan interface.
// go: PhysicalSelection.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_selection(
    ctx: &PlanCtx<'_>,
    p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    if let Task::Mpp(mpp_task) = &tasks[0] {
        // always push to mpp task.
        let sel = downcast::<PhysicalSelection>(p.as_ref());
        if can_exprs_push_down(&ctx.push_down_ctx()?, &sel.conditions, kv::TiFlash) {
            return Ok(attach_plan2_task(p, Task::Mpp(mpp_task.copy())));
        }
    }
    let t = tasks[0].convert_to_root_task(ctx)?;
    Ok(attach_plan2_task(p, t))
}

/// CheckAggCanPushCop checks whether the aggFuncs and groupByItems can
/// be pushed down to coprocessor.
// go: CheckAggCanPushCop L1 [M-CTX]
pub fn check_agg_can_push_cop(
    ctx: &PlanCtx<'_>,
    agg_funcs: &[AggFuncDesc],
    group_by_items: &[ExprRef],
    store_type: StoreType,
) -> Result<bool, Error> {
    let mut ret = true;
    let mut reason = String::new();
    let push_down_ctx = ctx.push_down_ctx()?;
    let eval_ctx = ctx.eval_ctx();
    for agg_func in agg_funcs {
        // if the aggFunc contain VirtualColumn or CorrelatedColumn, it can not be pushed down.
        if contain_virtual_column(&agg_func.args) || contain_correlated_column(&agg_func.args) {
            reason = format!(
                "expressions of AggFunc `{}` contain virtual column or correlated column, which is not supported now",
                agg_func.name
            );
            ret = false;
            break;
        }
        if !check_agg_push_down(&*eval_ctx, agg_func, store_type) {
            reason = format!("AggFunc `{}` is not supported now", agg_func.name);
            ret = false;
            break;
        }
        if !can_exprs_push_down_with_extra_info(
            &push_down_ctx,
            &agg_func.args,
            store_type,
            agg_func.name == ast::AggFuncSum,
        ) {
            reason = format!(
                "arguments of AggFunc `{}` contains unsupported exprs",
                agg_func.name
            );
            ret = false;
            break;
        }
        let order_by_size = agg_func.order_by_items.len();
        if order_by_size > 0 {
            let mut exprs = Vec::with_capacity(order_by_size);
            for item in &agg_func.order_by_items {
                exprs.push(Arc::clone(&item.expr));
            }
            if !can_exprs_push_down_with_extra_info(&push_down_ctx, &exprs, store_type, false) {
                reason = format!(
                    "arguments of AggFunc `{}` contains unsupported exprs in order-by clause",
                    agg_func.name
                );
                ret = false;
                break;
            }
        }
        if agg_func_to_pb_expr(&push_down_ctx, agg_func, store_type).is_err() {
            reason = format!(
                "AggFunc `{}` can not be converted to pb expr",
                agg_func.name
            );
            ret = false;
            break;
        }
    }
    if ret && contain_virtual_column(group_by_items) {
        reason = "groupByItems contain virtual columns, which is not supported now".to_owned();
        ret = false;
    }
    if ret && !can_exprs_push_down(&push_down_ctx, group_by_items, store_type) {
        reason = "groupByItems contain unsupported exprs".to_owned();
        ret = false;
    }

    if !ret {
        let storage_name = if store_type == kv::UnSpecified {
            "storage layer"
        } else {
            store_type.name()
        };
        let warn_err = Error::plain(format!(
            "Aggregation can not be pushed to {storage_name} because {reason}"
        ));
        let sc = ctx.vars.stmt_ctx();
        if sc.in_explain_stmt {
            sc.append_warning(warn_err);
        } else {
            sc.append_extra_warning(warn_err);
        }
    }
    Ok(ret)
}

/// AggInfo stores the information of an Aggregation.
#[derive(Clone, Debug)]
pub struct AggInfo {
    /// AggFuncs.
    pub agg_funcs: Vec<AggFuncDesc>,
    /// GroupByItems.
    pub group_by_items: Vec<ExprRef>,
    /// Schema.
    pub schema: Schema,
}

/// BuildFinalModeAggregation splits either LogicalAggregation or PhysicalAggregation to finalAgg and partial1Agg,
/// returns the information of partial and final agg.
/// partialIsCop means whether partial agg is a cop task. When partialIsCop is false,
/// we do not set the AggMode for partialAgg cause it may be split further when
/// building the aggregate executor(e.g. buildHashAgg will split the AggDesc further for parallel executing).
/// firstRowFuncMap maps each partial `first_row` index in `partial.agg_funcs` to its corresponding
/// final `first_row` index in `final.agg_funcs`, used in `RemoveUnnecessaryFirstRow`.
// go: BuildFinalModeAggregation L1 [M-CTX, M-EXPR, M-FT]
pub fn build_final_mode_aggregation(
    ctx: &PlanCtx<'_>,
    original: AggInfo,
    partial_is_cop: bool,
    is_mpp_task: bool,
) -> (Option<AggInfo>, AggInfo, HashMap<usize, usize>) {
    let ectx = ctx.eval_ctx();

    let mut first_row_func_map = HashMap::with_capacity(original.agg_funcs.len());
    let mut partial = AggInfo {
        agg_funcs: Vec::with_capacity(original.agg_funcs.len()),
        group_by_items: original.group_by_items.clone(),
        schema: new_schema(Vec::new()),
    };
    let mut partial_cursor: usize = 0;
    let mut final_info = AggInfo {
        agg_funcs: Vec::with_capacity(original.agg_funcs.len()),
        group_by_items: Vec::with_capacity(original.group_by_items.len()),
        schema: original.schema.clone_schema(),
    };

    let mut partial_gby_schema = new_schema(Vec::new());
    // add group by columns
    for gby_expr in &partial.group_by_items {
        let gby_col = if let Expr::Column(col) = &**gby_expr {
            Arc::new(col.clone())
        } else {
            Arc::new(Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                ret_type: Arc::new(gby_expr.get_type(&*ectx).into_owned()),
                ..Default::default()
            })
        };
        partial_gby_schema.append([Arc::clone(&gby_col)]);
        final_info
            .group_by_items
            .push(Arc::new(Expr::Column((*gby_col).clone())));
    }

    for (i, agg_func) in original.agg_funcs.iter().enumerate() {
        let ret_tp = (!agg_func.base.ret_tp_is_nil()).then(|| Arc::clone(&agg_func.ret_tp));
        let mut final_agg_func = AggFuncDesc::from_base(
            BaseFuncDesc::from_parts(agg_func.name.clone(), Vec::new(), ret_tp),
            false,
        );
        final_agg_func.order_by_items = agg_func.order_by_items.clone();
        let mut args: Vec<ExprRef> = Vec::with_capacity(agg_func.args.len());
        if agg_func.has_distinct {
            // onlyAddFirstRow means if the distinctArg does not occur in group by items,
            // it should be replaced with a firstrow() agg function, needed for the order by items of group_concat()
            let mut get_distinct_expr = |distinct_arg: &ExprRef,
                                         only_add_first_row: bool|
             -> ExprRef {
                // 1. add all args to partial.GroupByItems
                let mut found_in_group_by = false;
                let mut ret: Option<ExprRef> = None;
                for (j, gby_expr) in partial.group_by_items.iter().enumerate() {
                    if gby_expr.equal(&*ectx, distinct_arg)
                        && gby_expr
                            .get_type(&*ectx)
                            .equal(&distinct_arg.get_type(&*ectx))
                    {
                        // if the two expressions exactly the same in terms of data types and collation, then can avoid it.
                        found_in_group_by = true;
                        ret = Some(Arc::new(Expr::Column(
                            (*partial_gby_schema.columns[j]).clone(),
                        )));
                        break;
                    }
                }
                if !found_in_group_by {
                    let gby_col = if let Expr::Column(col) = &**distinct_arg {
                        Arc::new(col.clone())
                    } else {
                        Arc::new(Column {
                            unique_id: ctx.vars.alloc_plan_column_id(),
                            ret_type: Arc::new(distinct_arg.get_type(&*ectx).into_owned()),
                            ..Default::default()
                        })
                    };
                    // 2. add group by items if needed
                    if !only_add_first_row {
                        partial.group_by_items.push(Arc::clone(distinct_arg));
                        partial_gby_schema.append([Arc::clone(&gby_col)]);
                        ret = Some(Arc::new(Expr::Column((*gby_col).clone())));
                    }
                    // 3. add firstrow() if needed
                    if !partial_is_cop || only_add_first_row {
                        let first_row = new_agg_func_desc(
                            &*ctx.expr_ctx,
                            ast::AggFuncFirstRow,
                            vec![Arc::clone(distinct_arg)],
                            false,
                        )
                        .unwrap_or_else(|err| panic!("NewAggFuncDesc FirstRow meets error: {err}"));
                        let mut new_col = (*gby_col).clone();
                        new_col.ret_type = Arc::clone(&first_row.ret_tp);
                        let new_col_arc = Arc::new(new_col);
                        partial.agg_funcs.push(first_row);
                        partial.schema.append([Arc::clone(&new_col_arc)]);
                        if only_add_first_row {
                            ret = Some(Arc::new(Expr::Column((*new_col_arc).clone())));
                        }
                        partial_cursor += 1;
                    }
                }
                ret.expect("getDistinctExpr always produces an expression")
            };

            for (j, distinct_arg) in agg_func.args.iter().enumerate() {
                // the last arg of ast.AggFuncGroupConcat is the separator, so just put it into the final agg
                if agg_func.name == ast::AggFuncGroupConcat && j + 1 == agg_func.args.len() {
                    args.push(Arc::clone(distinct_arg));
                    continue;
                }
                args.push(get_distinct_expr(distinct_arg, false));
            }

            let mut by_items = Vec::with_capacity(agg_func.order_by_items.len());
            for by_item in &agg_func.order_by_items {
                by_items.push(ByItems {
                    expr: get_distinct_expr(&by_item.expr, true),
                    desc: by_item.desc,
                });
            }

            if agg_func.has_distinct && is_mpp_task && agg_func.grouping_id > 0 {
                // keep the groupingID as it was, otherwise the new split final aggregate's ganna lost its groupingID info.
                final_agg_func.grouping_id = agg_func.grouping_id;
            }

            final_agg_func.order_by_items = by_items;
            final_agg_func.has_distinct = agg_func.has_distinct;
            if agg_func.mode == AggFunctionMode::CompleteMode {
                final_agg_func.mode = AggFunctionMode::CompleteMode;
            } else if matches!(
                agg_func.mode,
                AggFunctionMode::Partial1Mode | AggFunctionMode::Partial2Mode
            ) {
                final_agg_func.mode = AggFunctionMode::Partial2Mode;
            }
        } else {
            if agg_func.name == ast::AggFuncGroupConcat && !agg_func.order_by_items.is_empty() {
                // group_concat can only run in one phase if it has order by items but without distinct property
                return (None, original, first_row_func_map);
            }
            if need_count(&final_agg_func.name) {
                // only Avg and Count need count
                if is_mpp_task && final_agg_func.name == ast::AggFuncCount {
                    final_agg_func.name = ast::AggFuncSum.to_owned();
                } else {
                    // avg branch
                    let mut ft = new_field_type(TypeLonglong);
                    ft.set_flen(21);
                    ft.set_charset(CharsetBin);
                    ft.set_collate(CollationBin);
                    let col = Arc::new(Column {
                        unique_id: ctx.vars.alloc_plan_column_id(),
                        ret_type: Arc::new(ft),
                        ..Default::default()
                    });
                    partial.schema.append([Arc::clone(&col)]);
                    args.push(Arc::new(Expr::Column((*col).clone())));
                    partial_cursor += 1;
                }
            }
            if final_agg_func.name == ast::AggFuncApproxCountDistinct {
                let mut ft = new_field_type(TypeString);
                ft.set_charset(CharsetBin);
                ft.set_collate(CollationBin);
                ft.add_flag(NotNullFlag);
                let col = Arc::new(Column {
                    unique_id: ctx.vars.alloc_plan_column_id(),
                    ret_type: Arc::new(ft),
                    ..Default::default()
                });
                partial.schema.append([Arc::clone(&col)]);
                args.push(Arc::new(Expr::Column((*col).clone())));
                partial_cursor += 1;
            }
            if need_value(&final_agg_func.name) {
                let col = Arc::new(Column {
                    unique_id: ctx.vars.alloc_plan_column_id(),
                    ret_type: Arc::clone(&original.schema.columns[i].ret_type),
                    ..Default::default()
                });
                partial.schema.append([Arc::clone(&col)]);
                args.push(Arc::new(Expr::Column((*col).clone())));
                partial_cursor += 1;
            }
            if agg_func.name == ast::AggFuncAvg {
                let mut cnt_agg = agg_func.clone_desc();
                cnt_agg.name = ast::AggFuncCount.to_owned();
                if cnt_agg.type_infer(&*ctx.expr_ctx).is_err() {
                    return (None, original, first_row_func_map);
                }
                Arc::make_mut(&mut partial.schema.columns[partial_cursor - 2]).ret_type =
                    Arc::clone(&cnt_agg.ret_tp);
                // we must call deep clone in this case, to avoid sharing the arguments.
                let mut sum_agg = agg_func.clone_desc();
                sum_agg.name = ast::AggFuncSum.to_owned();
                let avg_ret_tp = Arc::clone(&sum_agg.ret_tp);
                sum_agg.type_infer4_avg_sum(&avg_ret_tp);
                Arc::make_mut(&mut partial.schema.columns[partial_cursor - 1]).ret_type =
                    Arc::clone(&sum_agg.ret_tp);
                // Go's `args` holds the same `*expression.Column` pointers that live in
                // `partial.Schema.Columns[partialCursor-2..partialCursor]` (M-EXPR): propagate
                // the updated `RetType`s into `args` too.
                let args_len = args.len();
                args[args_len - 2] = Arc::new(Expr::Column(
                    (*partial.schema.columns[partial_cursor - 2]).clone(),
                ));
                args[args_len - 1] = Arc::new(Expr::Column(
                    (*partial.schema.columns[partial_cursor - 1]).clone(),
                ));
                partial.agg_funcs.push(cnt_agg);
                partial.agg_funcs.push(sum_agg);
            } else if agg_func.name == ast::AggFuncApproxCountDistinct
                || agg_func.name == ast::AggFuncGroupConcat
            {
                let mut new_agg_func = agg_func.clone_desc();
                new_agg_func.name = agg_func.name.clone();
                new_agg_func.ret_tp =
                    Arc::clone(&partial.schema.columns[partial_cursor - 1].ret_type);
                partial.agg_funcs.push(new_agg_func);
                if agg_func.name == ast::AggFuncGroupConcat {
                    // append the last separator arg
                    args.push(Arc::clone(&agg_func.args[agg_func.args.len() - 1]));
                }
            } else {
                // other agg desc just split into two parts
                let partial_func_desc = agg_func.clone_desc();
                let partial_idx = partial.agg_funcs.len();
                partial.agg_funcs.push(partial_func_desc);
                if agg_func.name == ast::AggFuncFirstRow {
                    first_row_func_map.insert(partial_idx, i);
                }
            }

            if agg_func.mode == AggFunctionMode::CompleteMode {
                final_agg_func.mode = AggFunctionMode::FinalMode;
            } else if matches!(
                agg_func.mode,
                AggFunctionMode::Partial1Mode | AggFunctionMode::Partial2Mode
            ) {
                final_agg_func.mode = AggFunctionMode::Partial2Mode;
            }
        }

        final_agg_func.args = args;
        final_agg_func.ret_tp = Arc::clone(&agg_func.ret_tp);
        final_info.agg_funcs.push(final_agg_func);
    }
    partial.schema.append(partial_gby_schema.columns);
    if partial_is_cop {
        for f in &mut partial.agg_funcs {
            f.mode = AggFunctionMode::Partial1Mode;
        }
    }
    (Some(partial), final_info, first_row_func_map)
}

/// Access `BasePhysicalAgg` mutably from either `PhysicalHashAgg` or `PhysicalStreamAgg`.
// glue: Go's basePhysicalAgg receiver with p.Self back-pointer (M-SELF)
fn agg_mut(p: &mut PhysicalPlanRef) -> &mut BasePhysicalAgg {
    match p.kind() {
        PhysicalKind::HashAgg => downcast_mut::<PhysicalHashAgg>(p).get_pointer_mut(),
        PhysicalKind::StreamAgg => downcast_mut::<PhysicalStreamAgg>(p).get_pointer_mut(),
        k => panic!("expected physical aggregation, got {k:?}"),
    }
}

/// `basePhysicalAgg.newPartialAggregate`: splits a physical aggregation into `(partial, final)`
/// when it can be pushed down to the coprocessor.
// go: basePhysicalAgg.newPartialAggregate L1 [M-SELF, M-CTX, M-PLAN]
pub fn new_partial_aggregate(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    cop_task_type: StoreType,
    is_mpp_task: bool,
) -> Result<(Option<PhysicalPlanRef>, PhysicalPlanRef), Error> {
    let (agg_funcs, group_by_items, schema, tp, mpp_run_mode, stats, qb_offset) = {
        let base = match p.kind() {
            PhysicalKind::HashAgg => downcast::<PhysicalHashAgg>(p.as_ref()).get_pointer(),
            PhysicalKind::StreamAgg => downcast::<PhysicalStreamAgg>(p.as_ref()).get_pointer(),
            k => panic!("expected physical aggregation, got {k:?}"),
        };
        (
            base.agg_funcs.clone(),
            base.group_by_items.clone(),
            p.schema().clone_schema(),
            p.tp(),
            base.mpp_run_mode,
            p.stats_info().map(Arc::clone),
            p.query_block_offset(),
        )
    };
    // Check if this aggregation can push down.
    if !check_agg_can_push_cop(ctx, &agg_funcs, &group_by_items, cop_task_type)? {
        return Ok((None, p));
    }
    let (partial_pref, mut final_pref, first_row_func_map) = build_final_mode_aggregation(
        ctx,
        AggInfo {
            agg_funcs,
            group_by_items,
            schema,
        },
        true,
        is_mpp_task,
    );
    let Some(mut partial_pref) = partial_pref else {
        return Ok((None, p));
    };
    if tp == TypeStreamAgg && partial_pref.group_by_items.len() != final_pref.group_by_items.len() {
        return Ok((None, p));
    }
    // Remove unnecessary FirstRow.
    partial_pref.agg_funcs = remove_unnecessary_first_row(
        ctx,
        &final_pref.group_by_items,
        partial_pref.agg_funcs,
        &partial_pref.group_by_items,
        &mut partial_pref.schema,
        &first_row_func_map,
        &mut final_pref.agg_funcs,
    );
    if cop_task_type == kv::TiDB {
        // For partial agg of TiDB cop task, since TiDB coprocessor reuse the TiDB executor,
        // and TiDB aggregation executor won't output the group by value,
        // so we need add `firstrow` aggregation function to output the group by value.
        let Ok(agg_funcs) = gen_first_row_agg_for_group_by(ctx, &partial_pref.group_by_items)
        else {
            return Ok((None, p));
        };
        partial_pref.agg_funcs.extend(agg_funcs);
    }
    {
        let base = agg_mut(&mut p);
        base.agg_funcs = partial_pref.agg_funcs;
        base.group_by_items = partial_pref.group_by_items;
        base.sp.set_schema(Some(partial_pref.schema));
    }
    let partial_agg = p;
    // Create physical "final" aggregation.
    let prop = Arc::new(PhysicalProperty {
        expected_cnt: f64::MAX,
        ..Default::default()
    });
    if tp == TypeStreamAgg {
        let mut final_agg = BasePhysicalAgg {
            agg_funcs: final_pref.agg_funcs,
            group_by_items: final_pref.group_by_items,
            mpp_run_mode,
            ..Default::default()
        }
        .init_for_stream(ctx, stats, qb_offset, vec![Some(prop)]);
        final_agg.set_schema(final_pref.schema);
        return Ok((Some(partial_agg), Arc::new(final_agg)));
    }

    let mut final_agg = BasePhysicalAgg {
        agg_funcs: final_pref.agg_funcs,
        group_by_items: final_pref.group_by_items,
        mpp_run_mode,
        ..Default::default()
    }
    .init_for_hash(ctx, stats, qb_offset, vec![Some(prop)]);
    final_agg.set_schema(final_pref.schema);
    // partialAgg and finalAgg use the same ref of stats
    Ok((Some(partial_agg), Arc::new(final_agg)))
}

/// Generates `FIRST_ROW` aggregate descriptors for each group-by expression.
// go: genFirstRowAggForGroupBy L1 [M-CTX]
pub fn gen_first_row_agg_for_group_by(
    ctx: &PlanCtx<'_>,
    group_by_items: &[ExprRef],
) -> Result<Vec<AggFuncDesc>, Error> {
    let mut agg_funcs = Vec::with_capacity(group_by_items.len());
    for group_by in group_by_items {
        let agg = new_agg_func_desc(
            &*ctx.expr_ctx,
            ast::AggFuncFirstRow,
            vec![Arc::clone(group_by)],
            false,
        )?;
        agg_funcs.push(agg);
    }
    Ok(agg_funcs)
}

/// RemoveUnnecessaryFirstRow removes unnecessary FirstRow of the aggregation. This function can be
/// used for both LogicalAggregation and PhysicalAggregation.
/// When the select column is same with the group by key, the column can be removed and gets value from the group by key.
// go: RemoveUnnecessaryFirstRow L1 [M-CTX]
pub fn remove_unnecessary_first_row(
    ctx: &PlanCtx<'_>,
    final_gby_items: &[ExprRef],
    partial_agg_funcs: Vec<AggFuncDesc>,
    partial_gby_items: &[ExprRef],
    partial_schema: &mut Schema,
    first_row_func_map: &HashMap<usize, usize>,
    final_agg_funcs: &mut [AggFuncDesc],
) -> Vec<AggFuncDesc> {
    let ectx = ctx.eval_ctx();
    let mut partial_cursor: isize = 0;
    let mut new_agg_funcs = Vec::with_capacity(partial_agg_funcs.len());
    for (p_idx, agg_func) in partial_agg_funcs.into_iter().enumerate() {
        if agg_func.name == ast::AggFuncFirstRow {
            let mut can_optimize = false;
            for (j, gby_expr) in partial_gby_items.iter().enumerate() {
                if j >= final_gby_items.len() {
                    // after distinct push, len(partialGbyItems) may larger than len(finalGbyItems)
                    break;
                }
                // Skip if it's a constant.
                // For SELECT DISTINCT SQRT(1) FROM t.
                // We shouldn't remove the firstrow(SQRT(1)).
                if matches!(&**gby_expr, Expr::Constant(_)) {
                    continue;
                }
                if gby_expr.equal(&*ectx, &agg_func.args[0]) {
                    can_optimize = true;
                    let final_idx = *first_row_func_map
                        .get(&p_idx)
                        .expect("firstRowFuncMap entry for partial first_row");
                    final_agg_funcs[final_idx].args[0] = Arc::clone(&final_gby_items[j]);
                    break;
                }
            }
            if can_optimize {
                partial_schema.columns.remove(partial_cursor as usize);
                continue;
            }
        }
        partial_cursor += compute_partial_cursor_offset(&agg_func.name);
        new_agg_funcs.push(agg_func);
    }
    new_agg_funcs
}

// go: computePartialCursorOffset L1
pub fn compute_partial_cursor_offset(name: &str) -> isize {
    let mut offset = 0;
    if need_count(name) {
        offset += 1;
    }
    if need_value(name) {
        offset += 1;
    }
    if name == ast::AggFuncApproxCountDistinct {
        offset += 1;
    }
    offset
}

/// Attach2Task implements PhysicalPlan interface.
// go: PhysicalStreamAgg.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_stream_agg(
    ctx: &PlanCtx<'_>,
    p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let mut t = tasks[0].copy();
    match t {
        Task::Cop(mut cop) => {
            // We should not push agg down across
            //  1. double read, since the data of second read is ordered by handle instead of index. The `extraHandleCol` is added
            //     if the double read needs to keep order. So we just use it to decided
            //     whether the following plan is double read with order reserved.
            //  2. the case that there's filters should be calculated on TiDB side.
            //  3. the case of index merge
            if (cop.index_plan.is_some() && cop.table_plan.is_some() && cop.keep_order)
                || !cop.root_task_conds.is_empty()
                || cop.idx_merge_part_plans_len() > 0
            {
                t = cop.convert_to_root_task(ctx)?;
                t = attach_plan2_task(p, t);
            } else {
                let store_type = cop.get_store_type();
                // TiFlash doesn't support Stream Aggregation
                if store_type == kv::TiFlash
                    && !downcast::<PhysicalStreamAgg>(p.as_ref())
                        .group_by_items
                        .is_empty()
                {
                    return Ok(Task::invalid_task());
                }
                let (partial_agg, final_agg) = new_partial_aggregate(ctx, p, store_type, false)?;
                if let Some(mut partial_agg) = partial_agg {
                    if cop.table_plan.is_some() {
                        cop.finish_index_plan()?;
                        let table_plan = cop
                            .table_plan
                            .take()
                            .expect("cop.table_plan checked Some above");
                        make_mut_plan(&mut partial_agg).set_children(vec![table_plan]);
                        cop.table_plan = Some(partial_agg);
                        cop.need_extra_proj = false;
                    } else {
                        let index_plan = deref(cop.index_plan.take());
                        make_mut_plan(&mut partial_agg).set_children(vec![index_plan]);
                        cop.index_plan = Some(partial_agg);
                    }
                }
                t = cop.convert_to_root_task(ctx)?;
                t = attach_plan2_task(final_agg, t);
            }
        }
        Task::Mpp(mpp) => {
            t = mpp.convert_to_root_task(ctx)?;
            t = attach_plan2_task(p, t);
        }
        Task::Root(_) => {
            t = attach_plan2_task(p, t);
        }
    }
    Ok(t)
}

impl PhysicalHashAgg {
    /// cpuCostDivisor computes the concurrency to which we would amortize CPU cost
    /// for hash aggregation.
    // go: PhysicalHashAgg.cpuCostDivisor L1 [M-CTX]
    pub fn cpu_cost_divisor(&self, ctx: &PlanCtx<'_>, has_distinct: bool) -> (f64, f64) {
        if has_distinct {
            return (0.0, 0.0);
        }
        let final_con = ctx.vars.hash_agg_final_concurrency();
        let partial_con = ctx.vars.hash_agg_partial_concurrency();
        // According to `ValidateSetSystemVar`, `finalCon` and `partialCon` cannot be less than or equal to 0.
        if final_con == 1 && partial_con == 1 {
            return (0.0, 0.0);
        }
        // It is tricky to decide which concurrency we should use to amortize CPU cost. Since cost of hash
        // aggregation is tend to be under-estimated as explained in `attach2Task`, we choose the smaller
        // concurrency to make some compensation.
        (
            math::min(final_con as f64, partial_con as f64),
            (final_con + partial_con) as f64,
        )
    }
}

/// Attach2Task implements the PhysicalPlan interface.
// go: PhysicalHashAgg.Attach2Task L2 (the MPP branch attach2TaskForMpp is blocked-by:DEF.MPP)
fn attach2_task_hash_agg(
    ctx: &PlanCtx<'_>,
    p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let mut t = tasks[0].copy();
    match t {
        Task::Cop(mut cop) => {
            if cop.root_task_conds.is_empty() && cop.idx_merge_part_plans_len() == 0 {
                let cop_task_type = cop.get_store_type();
                let (partial_agg, final_agg) = new_partial_aggregate(ctx, p, cop_task_type, false)?;
                if let Some(mut partial_agg) = partial_agg {
                    if cop.table_plan.is_some() {
                        cop.finish_index_plan()?;
                        let table_plan = cop
                            .table_plan
                            .take()
                            .expect("cop.table_plan checked Some above");
                        make_mut_plan(&mut partial_agg).set_children(vec![table_plan]);
                        cop.table_plan = Some(partial_agg);
                        cop.need_extra_proj = false;
                    } else {
                        let index_plan = deref(cop.index_plan.take());
                        make_mut_plan(&mut partial_agg).set_children(vec![index_plan]);
                        cop.index_plan = Some(partial_agg);
                    }
                }
                t = cop.convert_to_root_task(ctx)?;
                t = attach_plan2_task(final_agg, t);
            } else {
                t = cop.convert_to_root_task(ctx)?;
                t = attach_plan2_task(p, t);
            }
        }
        Task::Mpp(_) => {
            return Err(blocked(
                "DEF.MPP",
                "PhysicalHashAgg.attach2TaskForMpp (MPP hash aggregation)",
            ));
        }
        Task::Root(_) => {
            t = attach_plan2_task(p, t);
        }
    }
    Ok(t)
}

/// `tryExpandVirtualColumn`: expands the virtual columns of the table scans under `p` (the
/// MPP gather in disaggregated TiFlash).
///
/// Go writes the scans in place, which every task sharing them sees; here the scans on the
/// path are copied when shared (`make_mut_plan`). Only `MppTask.ConvertToRootTaskImpl`, a
/// boundary stub, calls it.
// go: tryExpandVirtualColumn L1 [M-PLAN]
pub fn try_expand_virtual_column(p: &mut PhysicalPlanRef) {
    if p.kind() == PhysicalKind::TableScan {
        let ts = downcast_mut::<PhysicalTableScan>(p);
        if !ts.schema().columns.iter().any(|c| c.virtual_expr.is_some()) {
            return;
        }
        let table = Arc::clone(&ts.table);
        let mut schema = ts.schema().clone_schema();
        ts.columns = tidb_model::ColInfos::from(expand_virtual_column(
            &ts.columns,
            &mut schema,
            table.columns.as_deref().unwrap_or(&[]),
        ));
        ts.set_schema(schema);
        return;
    }
    crate::map_children(p, |mut child| {
        try_expand_virtual_column(&mut child);
        child
    });
}

// go: PhysicalWindow.attach2TaskForMPP L1 [M-PLAN]
fn attach2_task_for_mpp_window(mut p: PhysicalPlanRef, mpp: MppTask) -> Task {
    // FIXME: currently, tiflash's join has different schema with TiDB,
    // so we have to rebuild the schema of join and operators which may inherit schema from join.
    // for window, we take the sub-plan's schema, and the schema generated by windowDescs.
    let mpp_schema = deref(mpp.p.as_ref()).schema().clone_schema();
    {
        let win = downcast_mut::<PhysicalWindow>(&mut p);
        let n_cols = win.schema().columns.len();
        let n_descs = win.window_func_descs.len();
        let win_cols = win.schema().clone_schema().columns[n_cols - n_descs..].to_vec();
        let merged = merge_schema(Some(&mpp_schema), Some(&new_schema(win_cols)))
            .expect("both schemas are non-None");
        win.set_schema(merged);
    }
    attach_plan2_task(p, Task::Mpp(mpp))
}

/// Attach2Task implements the PhysicalPlan interface.
// go: PhysicalWindow.Attach2Task L1 [M-PLAN, M-CTX]
fn attach2_task_window(
    ctx: &PlanCtx<'_>,
    p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    let store_tp = downcast::<PhysicalWindow>(p.as_ref()).store_tp;
    if let Task::Mpp(mpp) = tasks[0].clone()
        && store_tp == kv::TiFlash
    {
        return Ok(attach2_task_for_mpp_window(p, mpp));
    }
    let t = tasks[0].convert_to_root_task(ctx)?;
    Ok(attach_plan2_task(p, t))
}

/// Attach2Task implements PhysicalPlan interface (`task.go:103`).
// go: PhysicalUnionScan.Attach2Task L1 [M-CTX, M-PLAN]
fn attach2_task_union_scan(
    ctx: &PlanCtx<'_>,
    mut p: PhysicalPlanRef,
    tasks: &[Task],
) -> Result<Task, Error> {
    // We need to pull the projection under unionScan upon unionScan.
    // Since the projection only prunes columns, it's ok to put it upon unionScan.
    if let Some(plan0) = tasks[0].plan()
        && plan0.kind() == PhysicalKind::Selection
        && let Some(grandchild) = plan0.children().first()
        && grandchild.kind() == PhysicalKind::Projection
    {
        // Convert unionScan->selection->projection to projection->unionScan->selection.
        let mut sel = Arc::clone(plan0);
        let mut pj = Arc::clone(grandchild);
        let pj_children = pj.children().to_vec();
        make_mut_plan(&mut sel).set_children(pj_children);
        let stats = plan0.stats_info().cloned();
        {
            let pm = make_mut_plan(&mut p);
            pm.set_children(vec![sel]);
            pm.base_physical_mut().plan.set_stats(stats);
        }
        let mut t0 = tasks[0].clone();
        if let Task::Root(rt) = &mut t0 {
            rt.set_plan(Arc::clone(&p));
        }
        make_mut_plan(&mut pj).set_children(vec![p]);
        return attach2_task(ctx, pj, &[t0]);
    }
    if let Some(plan0) = tasks[0].plan()
        && plan0.kind() == PhysicalKind::Projection
    {
        // Convert unionScan->projection to projection->unionScan, because unionScan can't handle
        // projection as its children.
        let mut pj = Arc::clone(plan0);
        let pj_children = pj.children().to_vec();
        let stats = plan0.stats_info().cloned();
        {
            let pm = make_mut_plan(&mut p);
            pm.set_children(pj_children.clone());
            pm.base_physical_mut().plan.set_stats(stats);
        }
        let mut t0 = tasks[0].clone();
        if let Task::Root(rt) = &mut t0
            && let Some(first) = pj_children.into_iter().next()
        {
            rt.set_plan(first);
        }
        let us_task = crate::physicalop::base_physical_plan::attach2_task(ctx, p, &[t0])?;
        if let Some(us_plan) = us_task.plan() {
            make_mut_plan(&mut pj).set_children(vec![Arc::clone(us_plan)]);
        }
        return attach2_task(ctx, pj, &[us_task]);
    }
    if let Some(plan0) = tasks[0].plan() {
        let stats = plan0.stats_info().cloned();
        make_mut_plan(&mut p)
            .base_physical_mut()
            .plan
            .set_stats(stats);
    }
    crate::physicalop::base_physical_plan::attach2_task(ctx, p, tasks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::physical_plans::{
        BasePhysicalAgg, PhysicalIndexLookUpReader, PhysicalIndexScan, PhysicalTableScan,
    };
    use crate::property::{PhysicalProperty, StatsInfo};
    use tidb_base::mysql;
    use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, BaseFuncDesc};
    use tidb_expression::{Column, Expr, new_schema};
    use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
    use tidb_model::{ColumnInfo, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::ast::funcs as ast;
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::field_type::new_field_type;

    struct DummyAcc;
    impl GlobalVarAccessor for DummyAcc {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    struct MockClient;
    impl Client for MockClient {
        fn send(
            &self,
            _: &tidb_kv::Context,
            _: &Request,
            _: Option<tidb_kv::kv::OptionValue>,
            _: &ClientSendOption,
        ) -> Box<dyn Response> {
            unreachable!("MockClient.send")
        }

        fn is_request_type_supported(&self, _req_type: i64, _sub_type: i64) -> bool {
            true
        }
    }

    #[test]
    fn agg_attach2_task_double_read_finishes_index_plan_before_taking_table_plan() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
        ctx.client = Some(Arc::new(MockClient));
        let col_id = Arc::new(Column {
            unique_id: 1,
            id: 1,
            ret_type: Arc::new(new_field_type(mysql::TypeLong)),
            orig_name: "test.sbtest1.id".to_owned(),
            ..Column::default()
        });
        let col_pad = Arc::new(Column {
            unique_id: 2,
            id: 2,
            ret_type: Arc::new(new_field_type(mysql::TypeLong)),
            orig_name: "test.sbtest1.pad".to_owned(),
            ..Column::default()
        });
        let tbl = Arc::new(TableInfo {
            id: 100,
            name: CIStr::new("sbtest1"),
            pk_is_handle: true,
            columns: Some(vec![
                Arc::new(ColumnInfo {
                    id: 1,
                    name: CIStr::new("id"),
                    offset: 0,
                    field_type: new_field_type(mysql::TypeLong),
                    state: StatePublic,
                    ..ColumnInfo::default()
                }),
                Arc::new(ColumnInfo {
                    id: 2,
                    name: CIStr::new("pad"),
                    offset: 1,
                    field_type: new_field_type(mysql::TypeLong),
                    state: StatePublic,
                    ..ColumnInfo::default()
                }),
            ]),
            state: StatePublic,
            ..TableInfo::default()
        });
        let idx = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("k_1"),
            ..IndexInfo::default()
        });

        for use_hash in [false, true] {
            let idx_stats = StatsInfo {
                row_count: 123.0,
                stats_version: 7,
                ..StatsInfo::default()
            };
            let mut idx_scan = PhysicalIndexScan {
                table: Arc::clone(&tbl),
                index: Arc::clone(&idx),
                double_read: true,
                ..PhysicalIndexScan::default()
            }
            .init(&ctx, 0);
            idx_scan.set_schema(new_schema(vec![Arc::clone(&col_id)]));
            idx_scan.set_stats(Some(Arc::new(idx_stats)));
            let idx_plan: PhysicalPlanRef = Arc::new(idx_scan);

            // Double-read table scan starts with only StatsVersion and row_count = 0.0.
            let tbl_stats = StatsInfo {
                row_count: 0.0,
                stats_version: 9,
                ..StatsInfo::default()
            };
            let mut tbl_scan = PhysicalTableScan {
                table: Arc::clone(&tbl),
                columns: tbl.columns.clone().unwrap().into(),
                ..PhysicalTableScan::default()
            }
            .init(&ctx, 0);
            tbl_scan.set_schema(new_schema(vec![Arc::clone(&col_id), Arc::clone(&col_pad)]));
            tbl_scan.set_stats(Some(Arc::new(tbl_stats)));
            let tbl_plan: PhysicalPlanRef = Arc::new(tbl_scan);

            let cop = CopTask {
                index_plan: Some(idx_plan),
                table_plan: Some(tbl_plan),
                index_plan_finished: false,
                tbl_col_hists: Some(Arc::new(tidb_statistics::HistColl::default())),
                ..CopTask::default()
            };

            let mut max_desc = AggFuncDesc::from_base(
                BaseFuncDesc::from_parts(
                    ast::AggFuncMax.to_owned(),
                    vec![Expr::Column((*col_pad).clone()).into_ref()],
                    Some(Arc::new(new_field_type(mysql::TypeLong))),
                ),
                false,
            );
            max_desc.mode = AggFunctionMode::CompleteMode;
            let agg_schema = new_schema(vec![Arc::new(Column {
                unique_id: 3,
                ret_type: Arc::new(new_field_type(mysql::TypeLong)),
                ..Column::default()
            })]);
            let mut base_agg = BasePhysicalAgg {
                agg_funcs: vec![max_desc],
                ..BasePhysicalAgg::default()
            };
            base_agg.sp.set_schema(Some(agg_schema));
            let agg_plan: PhysicalPlanRef = if use_hash {
                Arc::new(base_agg.init_for_hash(
                    &ctx,
                    Some(Arc::new(StatsInfo::default())),
                    0,
                    vec![Some(Arc::new(PhysicalProperty::default()))],
                ))
            } else {
                Arc::new(base_agg.init_for_stream(
                    &ctx,
                    Some(Arc::new(StatsInfo::default())),
                    0,
                    vec![Some(Arc::new(PhysicalProperty::default()))],
                ))
            };

            let out = attach2_task(&ctx, agg_plan, &[Task::Cop(cop)])
                .expect("attach2_task on double-read CopTask must succeed");
            let root = out.plan().expect("root task plan");
            // Root agg -> PhysicalIndexLookUpReader -> table_plan (partial agg -> TableRowIDScan)
            let lookup = root.children()[0]
                .as_any()
                .downcast_ref::<PhysicalIndexLookUpReader>()
                .expect("child of final agg must be PhysicalIndexLookUpReader");
            let partial_agg = lookup
                .table_plan
                .as_ref()
                .expect("partial agg on table side");
            let row_id_scan = partial_agg.children()[0]
                .as_any()
                .downcast_ref::<PhysicalTableScan>()
                .expect("child of partial agg must be PhysicalTableScan");
            assert_eq!(
                row_id_scan.stats_info().expect("stats").row_count,
                123.0,
                "use_hash={use_hash}: finish_index_plan must copy index row_count onto TableRowIDScan"
            );
            assert_eq!(
                row_id_scan.stats_info().expect("stats").stats_version,
                9,
                "use_hash={use_hash}: finish_index_plan must preserve TableRowIDScan StatsVersion"
            );
        }
    }
}
