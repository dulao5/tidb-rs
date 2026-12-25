//! go-file: pkg/planner/core/find_best_task.go
//!
//! FindBestTask (block D10.2, specs/D10.2-find-best-task): the physical plan enumeration of
//! the logical plan with its memo (`findBestTask`, `enumeratePhysicalPlans4Task`,
//! `compareTaskCost`), the `TableDual` and `DataSource` tasks, the skyline pruning of the
//! access paths and the table paths (`convertToTableScan`, `convertToPointGet`,
//! `convertToBatchPointGet` of VS-Join work item VSJ-06).
//!
//! Index paths (`convertToIndexScan`: IndexReader / IndexLookUp) and index merge paths
//! (`convertToIndexMergeScan`, index merge planning D10.7) are ported. Remaining boundaries:
//! TiFlash and MPP tasks (TiFlash/MPP planning, D10.1) and the other logical operators' tasks
//! that come with their own blocks.
//!
//! Mapping (spec §4):
//! - the memo (`taskMap`) is [`TaskMap`], a side table that only lives inside
//!   `physicalOptimize` (N1 §3 item 9.3);
//! - the candidates of `exhaustPhysicalPlans` are moved into `Attach2Task` one by one
//!   (N1 §3 item 9.2): no `Arc` of a candidate is cloned;
//! - a `candidatePath` owns a copy of its access path (Go points into the DataSource's
//!   path); `matchProperty`'s writes to the path are written back to the DataSource's path.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::gostd::conv::f64_to_u64;
use tidb_base::gostd::time::utc;
use tidb_base::kv;
use tidb_base::mysql::{TypeLonglong, has_binary_flag, has_pri_key_flag, has_unsigned_flag};
use tidb_expr_pushdown::infer_pushdown::{can_exprs_push_down, push_down_exprs};
use tidb_expression::column::col_info_to_col;
use tidb_expression::expression::{compose_cnf_condition, compose_dnf_condition};
use tidb_expression::{Column, Expr, ExprRef, Schema, new_schema};
use tidb_kv::key::{Handle, IntHandle};
use tidb_model::{
    ExtraHandleID, ExtraHandleName, ExtraPhysTblID, ExtraPhysTblIDName, StatePublic,
    find_column_info_by_id,
};
use tidb_parser::types::UnspecifiedLength;
use tidb_sessionctx::planbase::PlanCounterTp;
use tidb_sessionctx::ranger::Range;
use tidb_statistics::Table;
use tidb_types::CowVec;
use tidb_types::datum::Datum;
use tidb_types::field_type::new_field_type;

use crate::arena::PlanId;
use crate::base::{self, LogicalPlan, PhysicalKind, PhysicalPlan};
use crate::core::cost::{SelectionFactor, ToleranceFactor};
use crate::core::indexmerge_path::is_mv_index_path;
use crate::core::physical_plans::{
    PhysPlanPartInfo, PhysicalIndexScan, PhysicalSelection, PhysicalTableDual, PhysicalTableScan,
};
use crate::core::plan::enforce_property;
use crate::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
use crate::core::task::attach2_task;
use crate::core::task_base::{CopTask, RootTask, Task};
use crate::logicalop::base_logical_plan::{
    TaskMap, get_logical_ts4_task_map, get_task, roll_back_task_map, store_task,
};
use crate::logicalop::{DataSource, LogicalTableDual};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::{
    AnyType, CopMultiReadTaskType, CopSingleReadTaskType, MppTaskType, PartialOrderInfo,
    PartialOrderMatchResult, PhysicalPropMatchResult, PhysicalProperty, PropMatched,
    PropMatchedNeedMergeSort, PropNotMatched, RootTaskType, SortItem, StatsInfo, TaskType,
};
use crate::util::fixcontrol;
use crate::util::handle_cols::new_int_handle_cols;
use crate::util::optimizetrace::{PhysicalOptimizeOp, new_default_plan_cost_option};
use crate::util::path::{Col2Len, compare_col2_len, extract_col2_len};
use crate::util::{AccessPath, ByItems};

/// GetPropByOrderByItems will check if this sort property can be pushed or not. In order to simplify the problem, we only
/// consider the case that all expression are columns.
///
/// Go's `(nil, false)` is `None`.
// go: GetPropByOrderByItems L1
pub fn get_prop_by_order_by_items(items: &[ByItems]) -> Option<PhysicalProperty> {
    let mut prop_items = Vec::with_capacity(items.len());
    for item in items {
        let Expr::Column(col) = &*item.expr else {
            return None;
        };
        prop_items.push(SortItem {
            col: Arc::new(col.clone()),
            desc: item.desc,
        });
    }
    Some(PhysicalProperty {
        sort_items: prop_items,
        ..Default::default()
    })
}

/// GetPropByOrderByItemsContainScalarFunc will check if this sort property can be pushed or not. In order to simplify the
/// problem, we only consider the case that all expression are columns or some special scalar functions.
///
/// Go's `(nil, false, false)` is `None`; otherwise the property and `onlyColumn`.
// go: GetPropByOrderByItemsContainScalarFunc L1
pub fn get_prop_by_order_by_items_contain_scalar_func(
    items: &[ByItems],
) -> Option<(PhysicalProperty, bool)> {
    let mut prop_items = Vec::with_capacity(items.len());
    let mut only_column = true;
    for item in items {
        match &*item.expr {
            Expr::Column(expr) => prop_items.push(SortItem {
                col: Arc::new(expr.clone()),
                desc: item.desc,
            }),
            Expr::ScalarFunction(expr) => {
                let (col, desc) = expr.get_single_column(item.desc);
                let col = col?;
                prop_items.push(SortItem {
                    col: Arc::new(col.clone()),
                    desc,
                });
                only_column = false;
            }
            _ => return None,
        }
    }
    Some((
        PhysicalProperty {
            sort_items: prop_items,
            ..Default::default()
        },
        only_column,
    ))
}

/// The `PlanCounterDisabled` of the children's searches (`base.PlanCounterTp(-1)`).
// glue: PlanCounterDisabled (core_init.go)
const PLAN_COUNTER_DISABLED: PlanCounterTp = PlanCounterTp(-1);

// go: findBestTask4LogicalTableDual L1 [M-CTX]
pub fn find_best_task4_logical_table_dual(
    p: &LogicalTableDual,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    plan_counter: &mut PlanCounterTp,
    opt: &PhysicalOptimizeOp,
) -> Result<(Task, i64), Error> {
    // If the required property is not empty and the row count > 1,
    // we cannot ensure this required property.
    // But if the row count is 0 or 1, we don't need to care about the property.
    if (!prop.is_sort_item_empty() && p.row_count > 1) || plan_counter.empty() {
        return Ok((Task::invalid_task(), 0));
    }
    let mut dual = PhysicalTableDual {
        row_count: p.row_count,
        ..Default::default()
    }
    .init(
        ctx,
        p.base.plan.stats_info().cloned(),
        p.query_block_offset(),
    );
    dual.set_schema(p.schema(&ctx.arena).clone_schema());
    plan_counter.dec(1);
    let dual: PhysicalPlanRef = Arc::new(dual);
    append_candidate4_physical_optimize_op(ctx, opt, p, Some(&dual), prop);
    let mut rt = RootTask::default();
    rt.set_plan(dual);
    rt.set_empty(p.row_count == 0);
    Ok((Task::Root(rt), 1))
}

// go: findBestTask4LogicalShow L1 [M-CTX]
pub fn find_best_task4_logical_show(
    p: &crate::logicalop::LogicalShow,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    plan_counter: &mut PlanCounterTp,
    _opt: &PhysicalOptimizeOp,
) -> Result<(Task, i64), Error> {
    if !prop.is_sort_item_empty() || plan_counter.empty() {
        return Ok((Task::invalid_task(), 0));
    }
    let mut p_show = crate::core::physical_plans::PhysicalShow {
        contents: p.contents.clone(),
        extractor: p.extractor.clone(),
        ..Default::default()
    }
    .init(ctx);
    p_show.set_schema(p.schema(&ctx.arena).clone_schema());
    plan_counter.dec(1);
    let mut rt = RootTask::default();
    rt.set_plan(Arc::new(p_show));
    Ok((Task::Root(rt), 1))
}

// go: findBestTask4LogicalShowDDLJobs L1 [M-CTX]
pub fn find_best_task4_logical_show_ddl_jobs(
    p: &crate::logicalop::LogicalShowDDLJobs,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    plan_counter: &mut PlanCounterTp,
    _opt: &PhysicalOptimizeOp,
) -> Result<(Task, i64), Error> {
    if !prop.is_sort_item_empty() || plan_counter.empty() {
        return Ok((Task::invalid_task(), 0));
    }
    let mut p_show = crate::core::physical_plans::PhysicalShowDDLJobs {
        job_number: p.job_number,
        ..Default::default()
    }
    .init(ctx);
    p_show.set_schema(p.schema(&ctx.arena).clone_schema());
    plan_counter.dec(1);
    let mut rt = RootTask::default();
    rt.set_plan(Arc::new(p_show));
    Ok((Task::Root(rt), 1))
}

/// findBestTask4LogicalMemTable. Go mutates `prop` around its recursive call and restores
/// it; here the recursion gets a copy.
// go: findBestTask4LogicalMemTable L2 (the property is copied instead of mutated and restored)
pub fn find_best_task4_logical_mem_table(
    p: &crate::logicalop::LogicalMemTable,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    plan_counter: &mut PlanCounterTp,
    opt: &PhysicalOptimizeOp,
) -> Result<(Task, i64), Error> {
    if prop.mpp_partition_tp != AnyType {
        return Ok((Task::invalid_task(), 0));
    }

    // If prop.CanAddEnforcer is true, the prop.SortItems need to be set nil for p.findBestTask.
    // Before function return, reset it for enforcing task prop.
    let mut cur = prop.clone();
    if prop.can_add_enforcer {
        // First, get the bestTask without enforced prop
        cur.can_add_enforcer = false;
        let (t, cnt) = find_best_task4_logical_mem_table(p, ctx, &cur, plan_counter, opt)?;
        cur.can_add_enforcer = true;
        if !t.invalid() {
            return Ok((t, cnt));
        }
        // Next, get the bestTask with enforced prop
        cur.sort_items = Vec::new();
    }

    let (mut t, cnt_plan) = if !cur.is_sort_item_empty() || plan_counter.empty() {
        (Task::invalid_task(), 0)
    } else {
        let mut mem_table = crate::core::physical_plans::PhysicalMemTable {
            db_name: p.db_name.clone(),
            table: Arc::clone(&p.table_info),
            columns: p.columns.clone(),
            extractor: p.extractor.as_ref().map(|e| Arc::from(e.clone_box())),
            query_time_range: p.query_time_range.clone(),
            ..Default::default()
        }
        .init(
            ctx,
            p.base.plan.stats_info().cloned(),
            p.query_block_offset(),
        );
        mem_table.set_schema(p.schema(&ctx.arena).clone_schema());
        plan_counter.dec(1);
        let mem_table: PhysicalPlanRef = Arc::new(mem_table);
        append_candidate4_physical_optimize_op(ctx, opt, p, Some(&mem_table), prop);
        let mut rt = RootTask::default();
        rt.set_plan(mem_table);
        (Task::Root(rt), 1)
    };

    // The deferred function of Go:
    if prop.can_add_enforcer {
        // *prop = *oldProp
        t = enforce_property(prop, t, ctx)?;
    }
    Ok((t, cnt_plan))
}

/// rebuildChildTasks rebuilds the childTasks to make the clock_th combination.
// go: rebuildChildTasks L1 [M-PLAN]
#[allow(clippy::too_many_arguments)]
fn rebuild_child_tasks(
    children: &[PlanId],
    ctx: &mut PlanCtx<'_>,
    memo: &mut TaskMap,
    child_tasks: &mut Vec<Task>,
    pp: &PhysicalPlanRef,
    child_cnts: &[i64],
    mut plan_counter: i64,
    ts: u64,
    opt: &PhysicalOptimizeOp,
) -> Result<(), Error> {
    // The taskMap of children nodes should be rolled back first.
    for &child in children {
        roll_back_task_map(memo, ctx, child, ts);
    }

    let mut mult_all: i64 = 1;
    for &x in child_cnts {
        mult_all = mult_all.wrapping_mul(x);
    }
    child_tasks.clear();
    for (j, &child) in children.iter().enumerate() {
        mult_all /= child_cnts[j];
        let mut cur_clock = PlanCounterTp((plan_counter - 1) / mult_all + 1);
        let r = find_best_task_of_child_prop(ctx, child, memo, pp, j, &mut cur_clock, opt);
        plan_counter = (plan_counter - 1) % mult_all + 1;
        let (child_task, _) = r?;
        if cur_clock.0 != 0 {
            return Err(Error::plain("PlanCounterTp planCounter is not handled"));
        }
        if let Some(child_task) = &child_task
            && child_task.invalid()
        {
            return Err(Error::plain(
                "The current plan is invalid, please skip this plan",
            ));
        }
        child_tasks.push(child_task.unwrap_or_else(Task::invalid_task));
    }
    Ok(())
}

/// `child.FindBestTask(pp.GetChildReqProps(j), planCounter, opt)`. Go's nil property is
/// the inner side of an index join, which builds its inner plan itself: the child returns
/// `(nil, 1, nil)` for it. `findBestTask4LogicalDataSource` decrements the plan counter
/// first (`find_best_task.go:1762-1765`); the other plans' `findBestTask` does not
/// (`:512-514`). Go's nil task is `None`; the callers put a placeholder task in its slot,
/// which the index join's `Attach2Task` never reads (it reads only the outer task).
// go-part: findBestTask (the nil property check)
// go-part: findBestTask4LogicalDataSource (the nil property check)
fn find_best_task_of_child_prop(
    ctx: &mut PlanCtx<'_>,
    child: PlanId,
    memo: &mut TaskMap,
    pp: &PhysicalPlanRef,
    j: usize,
    plan_counter: &mut PlanCounterTp,
    opt: &PhysicalOptimizeOp,
) -> Result<(Option<Task>, i64), Error> {
    // If p is an inner plan in an IndexJoin, the IndexJoin will generate an inner plan by itself,
    // and set inner child prop nil, so here we do nothing.
    let Some(child_prop) = pp.get_child_req_props(j as isize).map(Arc::clone) else {
        if ctx.arena.downcast_ref::<DataSource>(child).is_some() {
            plan_counter.dec(1);
        }
        return Ok((None, 1));
    };
    let (task, cnt) = base::find_best_task(ctx, child, memo, &child_prop, plan_counter, opt)?;
    Ok((Some(task), cnt))
}

/// `enumeratePhysicalPlans4Task`. The candidates are moved into `Attach2Task` (N1 §3
/// item 9.2). `LogicalSequence` (CTEs, D09.5) is not ported: the iteration is always
/// `iteratePhysicalPlan4BaseLogical`.
// go: enumeratePhysicalPlans4Task L2 (iterateChildPlan4LogicalSequence comes with LogicalSequence, D09.5)
#[allow(clippy::too_many_arguments)]
fn enumerate_physical_plans4_task<P: LogicalPlan + ?Sized>(
    p: &P,
    ctx: &mut PlanCtx<'_>,
    memo: &mut TaskMap,
    physical_plans: Vec<PhysicalPlanRef>,
    prop: &PhysicalProperty,
    add_enforcer: bool,
    plan_counter: &mut PlanCounterTp,
    opt: &PhysicalOptimizeOp,
) -> Result<(Task, i64), Error> {
    let mut best_task = Task::invalid_task();
    let mut cnt_plan: i64 = 0;
    let children = p.children().to_vec();
    let mut child_cnts = vec![0i64; children.len()];

    for pp in physical_plans {
        let time_stamp_now = get_logical_ts4_task_map(ctx);
        let saved_plan_id = ctx.vars.state.plan_id.0.load(SeqCst);

        let (mut child_tasks, mut cur_cnt_plan) =
            iterate_physical_plan4_base_logical(&children, ctx, memo, &pp, &mut child_cnts, opt)?;

        // This check makes sure that there is no invalid child task.
        if child_tasks.len() != children.len() {
            continue;
        }

        // If the target plan can be found in this physicalPlan(pp), rebuild childTasks to build the corresponding combination.
        if plan_counter.is_force() && plan_counter.0 <= cur_cnt_plan {
            ctx.vars.state.plan_id.0.store(saved_plan_id, SeqCst);
            cur_cnt_plan = plan_counter.0;
            rebuild_child_tasks(
                &children,
                ctx,
                memo,
                &mut child_tasks,
                &pp,
                &child_cnts,
                plan_counter.0,
                time_stamp_now,
                opt,
            )?;
        }

        // Combine the best child tasks with parent physical plan.
        let mut cur_task = attach2_task(ctx, pp, &child_tasks)?;
        if cur_task.invalid() {
            continue;
        }

        // An optimal task could not satisfy the property, so it should be converted here.
        if !matches!(cur_task, Task::Root(_)) && prop.task_tp == RootTaskType {
            cur_task = cur_task.convert_to_root_task(ctx)?;
        }

        // Enforce curTask property
        if add_enforcer {
            cur_task = enforce_property(prop, cur_task, ctx)?;
        }

        // Optimize by shuffle executor to running in parallel manner.
        if !matches!(cur_task, Task::Mpp(_)) && prop.is_sort_item_empty() {
            // Currently, we do not regard shuffled plan as a new plan.
            cur_task = crate::core::plan::optimize_by_shuffle(cur_task, ctx)?;
        }

        cnt_plan += cur_cnt_plan;
        plan_counter.dec(cur_cnt_plan);

        if plan_counter.empty() {
            best_task = cur_task;
            break;
        }
        append_candidate4_physical_optimize_op(ctx, opt, p, cur_task.plan(), prop);
        // Get the most efficient one.
        if compare_task_cost(ctx, &cur_task, &best_task, opt)? {
            best_task = cur_task;
        }
    }
    Ok((best_task, cnt_plan))
}

/// iteratePhysicalPlan4BaseLogical is used to iterate the physical plan and get all child
/// tasks. Go's `(nil, 0, childCnts, nil)` for an invalid child is an empty task list.
// go: iteratePhysicalPlan4BaseLogical L1 [M-PLAN]
fn iterate_physical_plan4_base_logical(
    children: &[PlanId],
    ctx: &mut PlanCtx<'_>,
    memo: &mut TaskMap,
    self_physical_plan: &PhysicalPlanRef,
    child_cnts: &mut [i64],
    opt: &PhysicalOptimizeOp,
) -> Result<(Vec<Task>, i64), Error> {
    // Find best child tasks firstly.
    let mut child_tasks = Vec::with_capacity(children.len());
    // The curCntPlan records the number of possible plans for pp
    let mut cur_cnt_plan: i64 = 1;
    for (j, &child) in children.iter().enumerate() {
        let mut counter = PLAN_COUNTER_DISABLED;
        let (child_task, cnt) = find_best_task_of_child_prop(
            ctx,
            child,
            memo,
            self_physical_plan,
            j,
            &mut counter,
            opt,
        )?;
        child_cnts[j] = cnt;
        cur_cnt_plan = cur_cnt_plan.wrapping_mul(cnt);
        if let Some(child_task) = &child_task
            && child_task.invalid()
        {
            return Ok((Vec::new(), 0));
        }
        child_tasks.push(child_task.unwrap_or_else(Task::invalid_task));
    }

    // This check makes sure that there is no invalid child task.
    if child_tasks.len() != children.len() {
        return Ok((Vec::new(), 0));
    }
    Ok((child_tasks, cur_cnt_plan))
}

/// compareTaskCost compares cost of curTask and bestTask and returns whether curTask's cost
/// is smaller than bestTask's.
// go: compareTaskCost L1 [M-CTX]
pub fn compare_task_cost(
    ctx: &PlanCtx<'_>,
    cur_task: &Task,
    best_task: &Task,
    op: &PhysicalOptimizeOp,
) -> Result<bool, Error> {
    let (cur_cost, cur_invalid) = get_task_plan_cost(ctx, cur_task, op)?;
    let (best_cost, best_invalid) = get_task_plan_cost(ctx, best_task, op)?;
    if cur_invalid {
        return Ok(false);
    }
    if best_invalid {
        return Ok(true);
    }
    Ok(cur_cost < best_cost)
}

/// getTaskPlanCost returns the cost of this task.
/// The new cost interface will be used if EnableNewCostInterface is true.
/// The second returned value indicates whether this task is valid.
// go: getTaskPlanCost L1 [M-CTX]
fn get_task_plan_cost(
    ctx: &PlanCtx<'_>,
    t: &Task,
    pop: &PhysicalOptimizeOp,
) -> Result<(f64, bool), Error> {
    if t.invalid() {
        return Ok((f64::MAX, true));
    }

    // use the new cost interface
    let mut index_partial_cost = 0.0;
    let mut option = new_default_plan_cost_option();
    option.with_optimize_tracer(Some(pop.clone()));
    let cost = |p: &PhysicalPlanRef, tt: TaskType| {
        crate::core::plan_cost_ver2::get_plan_cost_impl(ctx, &**p, tt, &option)
    };
    let task_type: TaskType = match t {
        Task::Root(_) => RootTaskType,
        // no need to know whether the task is single-read or double-read, so both CopSingleReadTaskType and CopDoubleReadTaskType are OK
        Task::Cop(cop) => {
            if let (Some(index_plan), Some(table_plan)) = (&cop.index_plan, &cop.table_plan) {
                // handle IndexLookup specially
                let tt = CopMultiReadTaskType;
                // keep compatible with the old cost interface, for CopMultiReadTask, the cost is idxCost + tblCost.
                if !cop.index_plan_finished {
                    // only consider index cost in this case
                    let idx_cost = cost(index_plan, tt)?;
                    return Ok((idx_cost, false));
                }
                // consider both sides
                let idx_cost = cost(index_plan, tt)?;
                let tbl_cost = cost(table_plan, tt)?;
                return Ok((idx_cost + tbl_cost, false));
            }

            let mut tt = CopSingleReadTaskType;

            // TiFlash can run cop task as well, check whether this cop task will run on TiKV or TiFlash.
            if let Some(table_plan) = &cop.table_plan {
                let mut leaf_node = table_plan;
                while !leaf_node.children().is_empty() {
                    leaf_node = &leaf_node.children()[0];
                }
                if let Some(tbl_scan) = leaf_node.as_any().downcast_ref::<PhysicalTableScan>()
                    && tbl_scan.store_type == kv::TiFlash
                {
                    tt = MppTaskType;
                }
            }

            // Detail reason ref about comment in function `convertToIndexMergeScan`
            // for cop task with {indexPlan=nil, tablePlan=xxx, idxMergePartPlans=[x,x,x], indexPlanFinished=true} we should
            // plus the partial index plan cost into the final cost. Because t.plan() the below code used only calculate the
            // cost about table plan.
            if cop.index_plan_finished
                && let Some(parts) = &cop.idx_merge_part_plans
                && !parts.is_empty()
            {
                for partial_scan in parts {
                    index_partial_cost += cost(partial_scan, tt)?;
                }
            }
            tt
        }
        Task::Mpp(_) => MppTaskType,
    };
    let Some(plan) = t.plan() else {
        // It's a very special case for index merge case.
        // t.plan() == nil in index merge COP case, it means indexPlanFinished is false in other words.
        let mut c = 0.0;
        if let Task::Cop(cop) = t {
            for partial_scan in cop.idx_merge_part_plans.iter().flatten() {
                c += cost(partial_scan, task_type)?;
            }
        }
        return Ok((c, false));
    };
    let c = cost(plan, task_type)?;
    Ok((c + index_partial_cost, false))
}

/// `appendCandidate4PhysicalOptimizeOp`: records a physical candidate in the optimizer trace.
// go: appendCandidate4PhysicalOptimizeOp L1 [M-CTX]
fn append_candidate4_physical_optimize_op<LP: LogicalPlan + ?Sized>(
    ctx: &PlanCtx<'_>,
    pop: &PhysicalOptimizeOp,
    lp: &LP,
    pp: Option<&PhysicalPlanRef>,
    prop: &PhysicalProperty,
) {
    let Some(tracer) = pop.get_tracer() else {
        return;
    };
    let Some(pp) = pp else {
        return;
    };
    let prop_str = String::from_utf8_lossy(&prop.to_string()).into_owned();
    let mut pt = tidb_execdetails::tracing::opt_trace::PlanTrace::default();
    pt.tp = pp.tp().to_owned();
    pt.id = pp.id() as i64;
    pt.explain_info = pp.explain_info(ctx);
    pt.proper_type = prop_str.clone();
    let candidate = tidb_execdetails::tracing::opt_trace::CandidatePlanTrace {
        plan_trace: Some(pt),
        mapping_logical_plan: tidb_execdetails::tracing::opt_trace::codec_plan_name(
            lp.tp(),
            lp.id() as i64,
        ),
    };
    tracer.lock().append_candidate(candidate);

    // for PhysicalIndexMergeJoin/PhysicalIndexHashJoin/PhysicalIndexJoin, it will use innerTask
    // as a child instead of calling findBestTask, and innerTask.plan() will be appended to
    // planTree in appendChildCandidate using empty MappingLogicalPlan field, so it won't map
    // with the logic plan, that will cause no physical plan when the logic plan got selected.
    // the fix to add innerTask.plan() to planTree and mapping correct logic plan
    let inner: Option<(isize, &PhysicalPlanRef)> = if let Some(j) =
        pp.as_any()
            .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeJoin>()
    {
        j.index_join
            .inner_plan
            .as_ref()
            .map(|p| (j.index_join.inner_child_idx, p))
    } else if let Some(j) = pp
        .as_any()
        .downcast_ref::<crate::core::physical_plans::PhysicalIndexHashJoin>()
    {
        j.index_join
            .inner_plan
            .as_ref()
            .map(|p| (j.index_join.inner_child_idx, p))
    } else if let Some(j) = pp
        .as_any()
        .downcast_ref::<crate::core::physical_plans::PhysicalIndexJoin>()
    {
        j.inner_plan.as_ref().map(|p| (j.inner_child_idx, p))
    } else {
        None
    };
    if let Some((index, plan)) = inner
        && index >= 0
        && let Some(&child_id) = lp.children().get(index as usize)
    {
        let child = ctx.arena.get(child_id);
        let mut child_pt = tidb_execdetails::tracing::opt_trace::PlanTrace::default();
        child_pt.tp = plan.tp().to_owned();
        child_pt.id = plan.id() as i64;
        child_pt.explain_info = plan.explain_info(ctx);
        child_pt.proper_type = prop_str;
        let candidate = tidb_execdetails::tracing::opt_trace::CandidatePlanTrace {
            plan_trace: Some(child_pt),
            mapping_logical_plan: tidb_execdetails::tracing::opt_trace::codec_plan_name(
                child.tp(),
                child.id() as i64,
            ),
        };
        tracer.lock().append_candidate(candidate);
    }
    pp.append_child_candidate(ctx, pop);
}

/// `appendPlanCostDetail4PhysicalOptimizeOp`: records a physical plan cost detail in the
/// optimizer trace.
// go: appendPlanCostDetail4PhysicalOptimizeOp L1
pub fn append_plan_cost_detail4_physical_optimize_op(
    pop: &PhysicalOptimizeOp,
    detail: tidb_execdetails::tracing::opt_trace::PhysicalPlanCostDetail,
) {
    let Some(tracer) = pop.get_tracer() else {
        return;
    };
    let key = format!("{}_{}", detail.get_plan_type(), detail.get_plan_id());
    if let Some(details) = tracer.lock().physical_plan_cost_details.as_mut() {
        details.insert(key, detail);
    }
}

/// findBestTask is key workflow that drive logic plan tree to generate optimal physical
/// ones. The logic inside it is mainly about physical plan numeration and task
/// encapsulation, it should be defined in core pkg, and be called by logic plan in their
/// logic interface implementation.
///
/// Go's nil `prop` (the inner side of an index join) is checked by the caller
/// ([`find_best_task_of_child_prop`]). The candidates are moved into the enumeration (N1 §3
/// item 9.2).
// go: findBestTask L1 [M-SELF, M-PLAN]
pub fn find_best_task<P: LogicalPlan + ?Sized>(
    p: &mut P,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    memo: &mut TaskMap,
    prop: &PhysicalProperty,
    plan_counter: &mut PlanCounterTp,
    opt: &PhysicalOptimizeOp,
) -> Result<(Task, i64), Error> {
    // Look up the task with this prop in the task map.
    // It's used to reduce double counting.
    if let Some(best_task) = get_task(memo, this, prop) {
        plan_counter.dec(1);
        return Ok((best_task, 1));
    }

    let mut can_add_enforcer = prop.can_add_enforcer;

    if prop.task_tp != RootTaskType && !prop.is_flash_prop() {
        // Currently all plan cannot totally push down to TiKV.
        store_task(memo, ctx, this, prop, Task::invalid_task());
        return Ok((Task::invalid_task(), 0));
    }

    let mut cnt_plan: i64 = 0;
    // prop should be read only because its cached hashcode might be not consistent
    // when it is changed. So we clone a new one for the temporary changes.
    let mut new_prop = prop.clone_essential_fields();
    // Maybe the plan can satisfy the required property,
    // so we try to get the task without the enforced sort first.
    let (mut plans_fits_prop, hint_works_with_prop) =
        p.exhaust_physical_plans(ctx, this, &new_prop)?;
    let mut plans_need_enforce = Vec::new();
    if !hint_works_with_prop && !new_prop.is_sort_item_empty() {
        // If there is a hint in the plan and the hint cannot satisfy the property,
        // we enforce this property and try to generate the PhysicalPlan again to
        // make sure the hint can work.
        can_add_enforcer = true;
    }

    let enum_prop: &PhysicalProperty = if can_add_enforcer {
        // Then, we use the empty property to get physicalPlans and
        // try to get the task with an enforced sort.
        new_prop.sort_items = Vec::new();
        new_prop.sort_items_for_partition = Vec::new();
        new_prop.expected_cnt = f64::MAX;
        new_prop.mpp_partition_cols = Vec::new();
        new_prop.mpp_partition_tp = AnyType;
        let (need_enforce, hint_can_work) = p.exhaust_physical_plans(ctx, this, &new_prop)?;
        plans_need_enforce = need_enforce;
        if hint_can_work && !hint_works_with_prop {
            // If the hint can work with the empty property, but cannot work with
            // the required property, we give up `plansFitProp` to make sure the hint
            // can work.
            plans_fits_prop = Vec::new();
        }
        if !hint_can_work && !hint_works_with_prop && !prop.can_add_enforcer {
            // If the original property is not enforced and hint cannot
            // work anyway, we give up `plansNeedEnforce` for efficiency,
            plans_need_enforce = Vec::new();
        }
        prop
    } else {
        &new_prop
    };

    let (mut best_task, cnt) = enumerate_physical_plans4_task(
        p,
        ctx,
        memo,
        plans_fits_prop,
        enum_prop,
        false,
        plan_counter,
        opt,
    )?;
    cnt_plan += cnt;
    if !plan_counter.empty() {
        let (cur_task, cnt) = enumerate_physical_plans4_task(
            p,
            ctx,
            memo,
            plans_need_enforce,
            enum_prop,
            true,
            plan_counter,
            opt,
        )?;
        cnt_plan += cnt;
        if plan_counter.empty() {
            best_task = cur_task;
        } else {
            append_candidate4_physical_optimize_op(ctx, opt, p, cur_task.plan(), prop);
            if compare_task_cost(ctx, &cur_task, &best_task, opt)? {
                best_task = cur_task;
            }
        }
    }

    // END:
    store_task(memo, ctx, this, prop, best_task.clone());
    Ok((best_task, cnt_plan))
}

/// tryToGetDualTask will check if the push down predicate has false constant. If so, it
/// will return table dual.
// go: tryToGetDualTask L1 [M-CTX]
fn try_to_get_dual_task(ds: &DataSource, ctx: &PlanCtx<'_>) -> Result<Option<Task>, Error> {
    for cond in &ds.pushed_down_conds {
        if let Expr::Constant(con) = &**cond
            && con.deferred_expr.is_none()
            && con.param_marker.is_none()
        {
            let (result, _) = tidb_expression::expression::eval_bool(
                &*ctx.eval_ctx(),
                &tidb_expression::EvalState::new(),
                std::slice::from_ref(cond),
                tidb_chunk::Row::default(),
            )?;
            if !result {
                let mut dual = PhysicalTableDual::default().init(
                    ctx,
                    ds.base.plan.stats_info().cloned(),
                    ds.query_block_offset(),
                );
                dual.set_schema(ds.schema(&ctx.arena).clone_schema());
                let mut rt = RootTask::default();
                rt.set_plan(Arc::new(dual));
                return Ok(Some(Task::Root(rt)));
            }
        }
    }
    Ok(None)
}

/// candidatePath is used to maintain required info for skyline pruning.
///
/// Go points `path` into the DataSource's access path; here the candidate owns a copy
/// (module doc).
#[derive(Clone, Debug, Default)]
pub struct CandidatePath {
    /// path.
    pub path: AccessPath,
    /// accessCondsColMap maps Column.UniqueID to column length for the columns in AccessConds.
    pub access_conds_col_map: Col2Len,
    /// indexCondsColMap maps Column.UniqueID to column length for the columns in AccessConds and indexFilters.
    pub index_conds_col_map: Col2Len,
    /// matchPropResult.
    pub match_prop_result: PhysicalPropMatchResult,
    /// partialOrderMatchResult records whether this path can provide partial order using prefix index.
    pub partial_order_match_result: PartialOrderMatchResult,
    /// matchWithAdvisorySortItems indicates whether the path matched using AdvisorySortItems.
    pub match_with_advisory_sort_items: bool,
    /// partialPathMatchResults stores matchProperty result for each partial path in IndexMerge.
    pub partial_path_match_results: Vec<PhysicalPropMatchResult>,
    /// how many index columns are used in access conditions in this IndexJoin.
    pub index_join_cols: isize,
    /// cached result of whether this path covers the full scan range.
    pub is_full_range: bool,
    /// cached result of equalPredicateCount().
    pub eq_or_in_count: isize,
}

// go: compareBool L1
pub(crate) fn compare_bool(l: bool, r: bool) -> isize {
    if l == r {
        return 0;
    }
    if !l {
        return -1;
    }
    1
}

// go: compareIndexBack L1
fn compare_index_back(lhs: &CandidatePath, rhs: &CandidatePath) -> (isize, bool) {
    let result = compare_bool(lhs.path.is_single_scan, rhs.path.is_single_scan);
    if result == 0 && !lhs.path.is_single_scan {
        // if both lhs and rhs need to access table after IndexScan, we utilize the set of columns that occurred in AccessConds and IndexFilters
        // to compare how many table rows will be accessed.
        return compare_col2_len(&lhs.index_conds_col_map, &rhs.index_conds_col_map);
    }
    (result, true)
}

// go: compareGlobalIndex L1
fn compare_global_index(lhs: &CandidatePath, rhs: &CandidatePath) -> isize {
    if lhs.path.is_table_path()
        || rhs.path.is_table_path()
        || !lhs.path.partial_index_paths.is_empty()
        || !rhs.path.partial_index_paths.is_empty()
    {
        return 0;
    }
    compare_bool(
        lhs.path.index.as_ref().expect("index path").global,
        rhs.path.index.as_ref().expect("index path").global,
    )
}

/// compareCandidates is the core of skyline pruning, which is used to decide which
/// candidate path is better. The return value is 1 if lhs is better, -1 if rhs is better,
/// 0 if they are equivalent or not comparable.
// go: compareCandidates L1 [M-CTX]
pub(crate) fn compare_candidates(
    sctx: &PlanCtx<'_>,
    stats_tbl: Option<&Table>,
    prop: &PhysicalProperty,
    lhs: &CandidatePath,
    rhs: &CandidatePath,
    prefer_range: bool,
) -> (isize, bool) {
    // Due to #50125, full scan on MVIndex has been disabled, so MVIndex path might lead to 'can't find a proper plan' error at the end.
    // Avoid MVIndex path to exclude all other paths and leading to 'can't find a proper plan' error, see #49438 for an example.
    if is_mv_index_path(&lhs.path) || is_mv_index_path(&rhs.path) {
        return (0, false);
    }
    // lhsPseudo == lhs has pseudo (no) stats for the table or index for the lhs path.
    // rhsPseudo == rhs has pseudo (no) stats for the table or index for the rhs path.
    //
    // For the return value - if lhs wins (1), we return lhsPseudo. If rhs wins (-1), we return rhsPseudo.
    // If there is no winner (0), we return false.
    //
    // This return value is used later in SkyLinePruning to determine whether we should preference an index scan
    // over a table scan. Allowing indexes without statistics to survive means they can win via heuristics where
    // they otherwise would have lost on cost.
    let (mut lhs_pseudo, mut rhs_pseudo, mut table_pseudo) = (false, false, false);
    if let Some(stats_tbl) = stats_tbl {
        table_pseudo = stats_tbl.hist_coll.pseudo;
        (lhs_pseudo, rhs_pseudo) = is_candidates_pseudo(lhs, rhs, stats_tbl);
    }
    // matchResult: comparison result of whether LHS vs RHS matches the required properties (1=LHS better, -1=RHS better, 0=equal)
    // globalResult: comparison result of global index vs local index preference (1=LHS better, -1=RHS better, 0=equal)
    let match_result = compare_bool(
        lhs.match_prop_result.matched(),
        rhs.match_prop_result.matched(),
    );
    let global_result = compare_global_index(lhs, rhs);
    // accessResult: comparison result of access condition coverage (1=LHS better, -1=RHS better, 0=equal)
    // comparable1: whether the access conditions are comparable between LHS and RHS
    let (access_result, comparable1) =
        compare_col2_len(&lhs.access_conds_col_map, &rhs.access_conds_col_map);
    // scanResult: comparison result of index back scan efficiency (1=LHS better, -1=RHS better, 0=equal)
    //             scanResult will always be true for a table scan (because it is a single scan).
    //             This has the effect of allowing the table scan plan to not be pruned.
    // comparable2: whether the index back scan characteristics are comparable between LHS and RHS
    let (scan_result, comparable2) = compare_index_back(lhs, rhs);
    // eqOrInResult: comparison result of equal/IN predicate coverage (1=LHS better, -1=RHS better, 0=equal)
    let eq_or_in_result = compare_eq_or_in(lhs, rhs);

    // totalSum is the aggregate score of all comparison metrics
    // riskResult is excluded because more work is required.
    // TODO: - extend riskResult such that risk factors can be integrated into the aggregate score. Risk should
    // consider what "type" of risk is being evaluated (eg. out of range, implied independence, data skew, whether a
    // bound was applied, etc.)
    let total_sum = access_result + scan_result + match_result + global_result + eq_or_in_result;

    // Determine winner if one index doesn't have statistics and another has statistics
    if (lhs_pseudo || rhs_pseudo) && !table_pseudo // At least one index doesn't have statistics
        && (lhs.eq_or_in_count > 0 || rhs.eq_or_in_count > 0)
    // At least one index has equal/IN predicates
    {
        let lhs_full_match = is_full_index_match(lhs);
        let rhs_full_match = is_full_index_match(rhs);
        let pseudo_result = compare_pseudo(
            lhs_pseudo,
            rhs_pseudo,
            lhs_full_match,
            rhs_full_match,
            eq_or_in_result,
            lhs.eq_or_in_count,
            rhs.eq_or_in_count,
            prefer_range,
        );
        if pseudo_result > 0 && total_sum >= 0 {
            return (pseudo_result, lhs_pseudo);
        }
        if pseudo_result < 0 && total_sum <= 0 {
            return (pseudo_result, rhs_pseudo);
        }
    }

    // This rule is empirical but not always correct.
    // If x's range row count is significantly lower than y's, for example, 1000 times, we think x is better.
    if lhs.path.count_after_access > 100.0 && rhs.path.count_after_access > 100.0 // to prevent some extreme cases, e.g. 0.01 : 10
        && lhs.path.partial_index_paths.is_empty() && rhs.path.partial_index_paths.is_empty() // not IndexMerge since its row count estimation is not accurate enough
        && prop.expected_cnt == f64::MAX
    // Limit may affect access row count
    {
        let threshold = fixcontrol::get_int_with_default(
            sctx.vars.get_optimizer_fix_control_map(),
            fixcontrol::Fix45132,
            1000,
        ) as f64;
        if threshold > 0.0 {
            // set it to 0 to disable this rule
            if lhs.path.count_after_access / rhs.path.count_after_access > threshold {
                return (-1, rhs_pseudo); // right wins - also return whether it has statistics (pseudo) or not
            }
            if rhs.path.count_after_access / lhs.path.count_after_access > threshold {
                return (1, lhs_pseudo); // left wins - also return whether it has statistics (pseudo) or not
            }
        }
    }

    if !comparable1 || !comparable2 {
        return (0, false); // No winner (0). Do not return the pseudo result
    }
    if access_result >= 0
        && scan_result >= 0
        && match_result >= 0
        && global_result >= 0
        && eq_or_in_result >= 0
        && total_sum > 0
    {
        return (1, lhs_pseudo); // left wins - also return whether it has statistics (pseudo) or not
    }
    if access_result <= 0
        && scan_result <= 0
        && match_result <= 0
        && global_result <= 0
        && eq_or_in_result <= 0
        && total_sum < 0
    {
        return (-1, rhs_pseudo); // right wins - also return whether it has statistics (pseudo) or not
    }
    (0, false) // No winner (0). Do not return the pseudo result
}

// go: isCandidatesPseudo L1
fn is_candidates_pseudo(
    lhs: &CandidatePath,
    rhs: &CandidatePath,
    stats_tbl: &Table,
) -> (bool, bool) {
    let (mut lhs_pseudo, mut rhs_pseudo) = (stats_tbl.hist_coll.pseudo, stats_tbl.hist_coll.pseudo);
    let analyzed = |id: i64| {
        stats_tbl
            .col_and_idx_existence_map
            .as_ref()
            .is_some_and(|m| m.has_analyzed(id, true))
    };
    if lhs.path.partial_index_paths.is_empty() && rhs.path.partial_index_paths.is_empty() {
        if !lhs.path.is_table_path()
            && let Some(index) = &lhs.path.index
        {
            // We have statistics for the lhs index, or not.
            lhs_pseudo = !analyzed(index.id);
        }
        if !rhs.path.is_table_path()
            && let Some(index) = &rhs.path.index
        {
            // We have statistics on the rhs index, or not.
            rhs_pseudo = !analyzed(index.id);
        }
    }
    (lhs_pseudo, rhs_pseudo)
}

// go: comparePseudo L1
#[allow(clippy::too_many_arguments)]
fn compare_pseudo(
    lhs_pseudo: bool,
    rhs_pseudo: bool,
    lhs_full_match: bool,
    rhs_full_match: bool,
    eq_or_in_result: isize,
    lhs_eq_or_in_count: isize,
    rhs_eq_or_in_count: isize,
    prefer_range: bool,
) -> isize {
    // TO-DO: Consider a separate set of rules for global indexes.
    // If one index has statistics and the other does not, choose the index with statistics if it
    // has the same or higher number of equal/IN predicates.
    if !lhs_pseudo && lhs_eq_or_in_count > 0 && eq_or_in_result >= 0 {
        return 1; // left wins
    }
    if !rhs_pseudo && rhs_eq_or_in_count > 0 && eq_or_in_result <= 0 {
        return -1; // right wins
    }
    if prefer_range {
        // keep an index without statistics if that index has more equal/IN predicates, AND:
        // 1) there are at least 2 equal/INs
        // 2) OR - it's a full index match for all index predicates
        if lhs_pseudo && eq_or_in_result > 0 && (lhs_eq_or_in_count > 1 || lhs_full_match) {
            return 1; // left wins
        }
        if rhs_pseudo && eq_or_in_result < 0 && (rhs_eq_or_in_count > 1 || rhs_full_match) {
            return -1; // right wins
        }
    }
    0
}

/// Return the index with the higher EqOrInCondCount as winner (1 for lhs, -1 for rhs, 0 for tie).
// go: compareEqOrIn L1
fn compare_eq_or_in(lhs: &CandidatePath, rhs: &CandidatePath) -> isize {
    if !lhs.path.partial_index_paths.is_empty() || !rhs.path.partial_index_paths.is_empty() {
        // If either path has partial index paths, we cannot reliably compare EqOrIn conditions.
        return 0;
    }
    if lhs.eq_or_in_count > rhs.eq_or_in_count {
        return 1;
    }
    if lhs.eq_or_in_count < rhs.eq_or_in_count {
        return -1;
    }
    // We didn't find a winner
    0
}

// go: isFullIndexMatch L1
fn is_full_index_match(candidate: &CandidatePath) -> bool {
    let index_cols = candidate
        .path
        .index
        .as_ref()
        .and_then(|i| i.columns.as_deref())
        .map_or(0, <[_]>::len) as isize;
    // Check if the DNF condition is a full match
    if candidate.path.is_dnf_cond && candidate.has_only_equal_predicates_in_dnf() {
        return candidate.path.min_access_conds_for_dnf_cond >= index_cols;
    }
    // Check if the index covers all access conditions for non-DNF conditions
    candidate.path.eq_or_in_cond_count > 0
        && candidate.index_conds_col_map.len() as isize >= index_cols
}

/// `matchProperty`. The vector property (vector indexes) is not ported (TiFlash ANN
/// indexes, `DEF.MPP`): a property with a vector helper is a boundary.
// go: matchProperty L2 (the vector index property is a boundary of DEF.MPP)
pub(crate) fn match_property(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    path: &mut AccessPath,
    prop: &PhysicalProperty,
) -> Result<PhysicalPropMatchResult, Error> {
    // This function may set the two fields below for the PropMatchedNeedMergeSort case, so we reset them here to
    // avoid leaving the AccessPath with an inconsistent state when there are multiple calls to matchProperty with
    // different properties.
    path.grouped_ranges = Vec::new();
    path.group_by_col_idxs = Vec::new();

    if ds.is_cluster_table && !prop.is_sort_item_empty() {
        // TableScan with cluster table can't keep order.
        return Ok(PropNotMatched);
    }
    if prop.vector_prop.vector_helper.is_some()
        && path.index.as_ref().is_some_and(|i| i.vector_info.is_some())
    {
        // glue: blocked-by:DEF.MPP (vector index properties: TiFlash ANN indexes)
        return Err(blocked(
            "DEF.MPP",
            "a vector index property (TiFlash ANN index)",
        ));
    }
    if path.is_int_handle_path {
        let pk_col = ds.get_pk_is_handle_col(ctx);
        if prop.sort_items.len() != 1 || pk_col.is_none() {
            return Ok(PropNotMatched);
        }
        let item = &prop.sort_items[0];
        let pk_col = pk_col.expect("checked");
        if !item.col.equal_column(&Expr::Column(Column::clone(&pk_col)))
            || path.store_type == kv::TiFlash && item.desc
        {
            return Ok(PropNotMatched);
        }
        return Ok(PropMatched);
    }
    let (all, _) = prop.all_same_order();
    // When the prop is empty or `all` is false, `matchProperty` is better to be `PropNotMatched` because
    // it needs not to keep order for index scan.
    if prop.is_sort_item_empty() || !all || path.idx_cols.len() < prop.sort_items.len() {
        return Ok(PropNotMatched);
    }

    // Basically, if `prop.SortItems` is the prefix of `path.IdxCols`, then the property is matched.
    // However, we need to consider the situations when some columns of `path.IdxCols` are evaluated as constant.
    // For example:
    // ```text
    // create table t(a int, b int, c int, d int, index idx_a_b_c(a, b, c), index idx_d_c_b_a(d, c, b, a));
    // select * from t where a = 1 order by b, c;
    // select * from t where b = 1 order by a, c;
    // select * from t where d = 1 and b = 2 order by c, a;
    // select * from t where d = 1 and b = 2 order by c, b, a;
    // ```
    // In the first two `SELECT` statements, `idx_a_b_c` matches the sort order.
    // In the last two `SELECT` statements, `idx_d_c_b_a` matches the sort order.
    // Hence, we use `path.ConstCols` to deal with the above situations. This corresponds to Case 2 in the code below.
    //
    // Moreover, we also need to consider the situation when some columns of `path.IdxCols` are a list of constant
    // values. For example, for query `SELECT * FROM t WHERE a IN (1,2,3) ORDER BY b, c`, we can use `idx_a_b_c` to
    // access 3 ranges and use a merge sort to satisfy `ORDER BY b, c`. This corresponds to Case 3 in the code below.
    let mut match_result = PropMatched;
    let mut group_by_col_idxs: Vec<isize> = Vec::new();
    let mut col_idx = 0usize;
    let tc = ctx.vars.stmt_ctx().type_ctx();
    for sort_item in &prop.sort_items {
        let mut found = false;
        while col_idx < path.idx_cols.len() {
            // Case 1: this sort item is satisfied by the index column, go to match the next sort item.
            if path.idx_col_lens[col_idx] == UnspecifiedLength
                && sort_item
                    .col
                    .equal_column(&Expr::Column(Column::clone(&path.idx_cols[col_idx])))
            {
                found = true;
                col_idx += 1;
                break;
            }
            // Below: this sort item is not satisfied by the index column

            // Case 2: the accessed range on this index column is a single constant value, so we can skip this
            // column and try to use the next index column to satisfy this sort item.
            if !path.const_cols.is_empty()
                && col_idx < path.const_cols.len()
                && path.const_cols[col_idx]
            {
                col_idx += 1;
                continue;
            }

            // Check if the accessed range on this index column is a single constant value **for each range**.
            let mut all_ranges_point = true;
            for ran in &path.ranges {
                if ran.low_val.len() <= col_idx || ran.high_val.len() <= col_idx {
                    all_ranges_point = false;
                    break;
                }
                let (cmp_result, err) = ran.low_val[col_idx].compare(
                    &tc,
                    &ran.high_val[col_idx],
                    ran.collators[col_idx],
                );
                if err.is_err() || cmp_result != 0 {
                    all_ranges_point = false;
                    break;
                }
            }
            // Case 3: the accessed range on this index column is a constant value in each range respectively,
            // we can also skip this column and try the next index column. But we need to record this column
            // as a "group by" column, because we need to do a merge sort on these ranges later.
            // So `len(groupByColIdxs) > 0` means we need to do a merge sort to satisfy the required property.
            if all_ranges_point {
                group_by_col_idxs.push(col_idx as isize);
                col_idx += 1;
                continue;
            }
            // Case 4: cannot satisfy this sort item, the path cannot match the required property.
            break;
        }
        if !found {
            match_result = PropNotMatched;
            break;
        }
    }
    if !group_by_col_idxs.is_empty() && match_result == PropMatched {
        let Ok(groups) = group_ranges_by_cols(&path.ranges, &group_by_col_idxs) else {
            return Ok(PropNotMatched);
        };
        const MAX_GROUP_COUNT: usize = 2048;
        if groups.len() > MAX_GROUP_COUNT {
            return Ok(PropNotMatched);
        }
        if !groups.is_empty() {
            path.grouped_ranges = groups;
            path.group_by_col_idxs = group_by_col_idxs;
            return Ok(PropMatchedNeedMergeSort);
        }
    }
    Ok(match_result)
}

/// GroupRangesByCols groups the ranges by the values of the columns specified by groupByColIdxs.
///
/// Go collects values from a `map[string][]*ranger.Range` in random order; Rust groups in
/// deterministic first-appearance order (`M-MAPORDER`), which is always one of Go's valid outputs.
// go: GroupRangesByCols L2 (M-MAPORDER: groups in deterministic first-appearance order instead of Go map iteration order)
pub fn group_ranges_by_cols(
    ranges: &[Range],
    group_by_col_idxs: &[isize],
) -> Result<Vec<Vec<Range>>, Error> {
    let mut group_idx_by_key: HashMap<Vec<u8>, usize> = HashMap::new();
    let mut result: Vec<Vec<Range>> = Vec::new();
    let utc_loc = utc();
    for ran in ranges {
        let mut datums: Vec<Datum> = Vec::with_capacity(group_by_col_idxs.len());
        for &idx in group_by_col_idxs {
            datums.push(ran.low_val[idx as usize].clone());
        }
        // We just use it to group the values, so any time zone is ok.
        let mut key_bytes = Vec::new();
        tidb_codec::encode_value(&utc_loc, &mut key_bytes, &datums)?;
        if let Some(&pos) = group_idx_by_key.get(&key_bytes) {
            result[pos].push(ran.clone());
        } else {
            let pos = result.len();
            group_idx_by_key.insert(key_bytes, pos);
            result.push(vec![ran.clone()]);
        }
    }
    Ok(result)
}

/// matchPartialOrderProperty checks if the index can provide partial order for TopN
/// optimization. Unlike matchProperty, this function allows a prefix index to match ORDER BY
/// columns.
// go: matchPartialOrderProperty L1
fn match_partial_order_property(
    path: &AccessPath,
    partial_order_info: Option<&PartialOrderInfo>,
) -> PartialOrderMatchResult {
    let empty_result = PartialOrderMatchResult::default();
    let Some(partial_order_info) = partial_order_info else {
        return empty_result;
    };
    let Some(index) = &path.index else {
        return empty_result;
    };
    if path.idx_cols.is_empty() {
        return empty_result;
    }

    let sort_items = &partial_order_info.sort_items;
    if sort_items.is_empty() {
        return empty_result;
    }

    let (all_same_order, _) = partial_order_info.all_same_order();
    if !all_same_order {
        return empty_result;
    }

    let index_columns = index.columns.as_deref().unwrap_or_default();
    let index_col_count = index_columns.len();
    if path.full_idx_cols.len() < index_col_count || path.full_idx_col_lens.len() < index_col_count
    {
        return empty_result;
    }
    if index_col_count > sort_items.len() {
        return empty_result;
    }
    if index_columns[index_col_count - 1].length == UnspecifiedLength {
        return empty_result;
    }

    for (i, sort_item) in sort_items.iter().enumerate().take(index_col_count) {
        let Some(idx_col) = &path.full_idx_cols[i] else {
            return empty_result;
        };
        if !sort_item
            .col
            .equal_column(&Expr::Column(Column::clone(idx_col)))
        {
            return empty_result;
        }
        if path.full_idx_col_lens[i] != UnspecifiedLength {
            if i != index_col_count - 1 {
                return empty_result;
            }
            return PartialOrderMatchResult {
                matched: true,
                prefix_col: Some(Arc::clone(idx_col)),
                prefix_len: path.full_idx_col_lens[i],
            };
        }
    }
    empty_result
}

// go: getTableCandidate L1 [M-CTX]
fn get_table_candidate(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    mut path: AccessPath,
    prop: &PhysicalProperty,
) -> Result<CandidatePath, Error> {
    let match_prop_result = match_property(ds, ctx, &mut path, prop)?;
    let mut candidate = CandidatePath {
        match_prop_result,
        access_conds_col_map: extract_col2_len(&*ctx.eval_ctx(), &path.access_conds, None, &[]),
        is_full_range: path.is_full_scan_range(&ds.table_info),
        path,
        ..Default::default()
    };
    candidate.eq_or_in_count = candidate.equal_predicate_count();
    Ok(candidate)
}

// go: getIndexCandidate L1 [M-CTX]
fn get_index_candidate(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    mut path: AccessPath,
    prop: &PhysicalProperty,
) -> Result<CandidatePath, Error> {
    let match_prop_result = match_property(ds, ctx, &mut path, prop)?;
    let mut partial_order_match_result = PartialOrderMatchResult::default();
    if ctx.vars.is_partial_ordered_index_for_top_n_enabled() && prop.partial_order_info.is_some() {
        partial_order_match_result =
            match_partial_order_property(&path, prop.partial_order_info.as_deref());
    }
    let ectx = ctx.eval_ctx();
    let access_conds_col_map = extract_col2_len(
        &*ectx,
        &path.access_conds,
        Some(&path.idx_cols),
        &path.idx_col_lens,
    );
    let mut conds = path.access_conds.clone();
    conds.extend(path.index_filters.iter().map(Arc::clone));
    let full_cols: Vec<Arc<Column>> = path
        .full_idx_cols
        .iter()
        .flatten()
        .map(Arc::clone)
        .collect();
    // Go passes FullIdxCols with nil entries; extractCol2Len skips them with their lengths.
    let full_lens: Vec<isize> = path
        .full_idx_cols
        .iter()
        .zip(&path.full_idx_col_lens)
        .filter(|(c, _)| c.is_some())
        .map(|(_, l)| *l)
        .collect();
    let index_conds_col_map = extract_col2_len(&*ectx, &conds, Some(&full_cols), &full_lens);
    let mut candidate = CandidatePath {
        match_prop_result,
        partial_order_match_result,
        access_conds_col_map,
        index_conds_col_map,
        is_full_range: path.is_full_scan_range(&ds.table_info),
        path,
        ..Default::default()
    };
    candidate.eq_or_in_count = candidate.equal_predicate_count();
    Ok(candidate)
}

/// The candidate of an index join's inner access path, for skyline pruning among the
/// index join paths (`indexJoinPathCompare`).
// go: getIndexCandidateForIndexJoin L1 [M-CTX]
pub(crate) fn get_index_candidate_for_index_join(
    sctx: &PlanCtx<'_>,
    path: &AccessPath,
    index_join_cols: usize,
) -> CandidatePath {
    let mut candidate = CandidatePath {
        path: path.clone(),
        index_join_cols: index_join_cols as isize,
        ..Default::default()
    };
    // cherry-pick from the master: false instead of property.PropNotMatched in PR#63958
    candidate.match_prop_result = PropNotMatched;
    let ectx = sctx.eval_ctx();
    candidate.access_conds_col_map = extract_col2_len(
        &*ectx,
        &path.access_conds,
        Some(&path.idx_cols),
        &path.idx_col_lens,
    );
    let mut conds = path.access_conds.clone();
    conds.extend(path.index_filters.iter().map(Arc::clone));
    let full_cols: Vec<Arc<Column>> = path
        .full_idx_cols
        .iter()
        .flatten()
        .map(Arc::clone)
        .collect();
    // Go passes FullIdxCols with nil entries; extractCol2Len skips them with their lengths.
    let full_lens: Vec<isize> = path
        .full_idx_cols
        .iter()
        .zip(&path.full_idx_col_lens)
        .filter(|(c, _)| c.is_some())
        .map(|(_, l)| *l)
        .collect();
    candidate.index_conds_col_map = extract_col2_len(&*ectx, &conds, Some(&full_cols), &full_lens);
    // AccessConds could miss some predicates since the DataSource can't see join predicates.
    // For example, `where t1.a=t2.a and t2.b=1`, `t1=a=t2.a` is not pushed down to t2's accessConds since it's a join
    // predicate. We need to set columns used as join keys to accessCondsColMap/indexCondsColMap manually.
    for i in 0..index_join_cols {
        candidate
            .access_conds_col_map
            .insert(path.idx_cols[i].unique_id, path.idx_col_lens[i]);
        candidate
            .index_conds_col_map
            .insert(path.idx_cols[i].unique_id, path.idx_col_lens[i]);
    }
    candidate.is_full_range = tidb_sessionctx::ranger::types::has_full_range(&path.ranges, false);
    candidate.eq_or_in_count = candidate.equal_predicate_count();
    candidate
}

// go: matchPropForIndexMergeAlternatives L1 [M-CTX]
#[allow(clippy::type_complexity)]
fn match_prop_for_index_merge_alternatives(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    path: &AccessPath,
    prop: &PhysicalProperty,
) -> Result<
    (
        Option<AccessPath>,
        Vec<PhysicalPropMatchResult>,
        bool,
        PhysicalPropMatchResult,
    ),
    Error,
> {
    // target:
    //  1: index merge case, try to match the every alternative partial path to the order property as long as
    //  possible, and generate that property-matched index merge path out if any.
    //  2: If the prop is empty (means no sort requirement) but AdvisorySortItems is set, prefer alternatives
    //  that can satisfy the advisory sort items for potential Limit pushdown.
    //  3: If neither, generate a random index partial combination path from all alternatives.

    // Execution part doesn't support the merge operation for intersection case yet.
    if path.index_merge_is_intersection {
        return Ok((None, Vec::new(), false, PropNotMatched));
    }

    let no_sort_item = prop.is_sort_item_empty();
    let (all_same, _) = prop.all_same_order();
    if !all_same {
        return Ok((None, Vec::new(), false, PropNotMatched));
    }

    // When SortItems is empty and AdvisorySortItems is set, use advisory items
    // as soft sort requirements. Alternatives that satisfy AdvisorySortItems
    // can benefit from Limit pushdown.
    let use_advisory_sort_items = no_sort_item && !prop.advisory_sort_items.is_empty();
    let advisory_prop = if use_advisory_sort_items {
        let mut ap = prop.clone_essential_fields();
        ap.sort_items = ap.advisory_sort_items.clone();
        Some(ap)
    } else {
        None
    };

    // step1: match the property from all the index partial alternative paths.
    let mut determined_index_partial_paths: Vec<AccessPath> =
        Vec::with_capacity(path.partial_alternative_index_paths.len());
    let mut partial_path_match_results: Vec<PhysicalPropMatchResult> =
        Vec::with_capacity(path.partial_alternative_index_paths.len());
    let mut used_index_map: HashSet<i64> = HashSet::with_capacity(1);
    for one_or_branch_orig in &path.partial_alternative_index_paths {
        let mut one_or_branch: Vec<AccessPath> = one_or_branch_orig.clone();
        let mut match_idxes: Vec<usize> = Vec::with_capacity(1);
        // altMatchResults[i] stores the matchProperty result for
        // oneORBranch[i]. It is populated during advisory or fallback matching.
        let mut alt_match_results: Vec<PhysicalPropMatchResult> =
            vec![PropNotMatched; one_or_branch.len()];

        if let Some(ref ap) = advisory_prop {
            // First pass: prefer alternatives that satisfy AdvisorySortItems.
            for (i, one_alternative) in one_or_branch.iter_mut().enumerate() {
                let result = match_property(ds, ctx, one_alternative, ap)?;
                alt_match_results[i] = result;
                if result.matched() {
                    match_idxes.push(i);
                }
            }
        }

        // If no matches are found with advisory items, fall back to the default
        // matching logic.
        if match_idxes.is_empty() {
            for (i, one_alternative) in one_or_branch.iter_mut().enumerate() {
                // if there is some sort items and this path doesn't match this prop, continue.
                let result = if !no_sort_item {
                    match_property(ds, ctx, one_alternative, prop)?
                } else {
                    PropNotMatched
                };
                alt_match_results[i] = result;
                if !no_sort_item && !result.matched() {
                    continue;
                }
                // two possibilities here:
                // 1. no sort items requirement.
                // 2. matched with sorted items.
                match_idxes.push(i);
            }
        }
        if match_idxes.is_empty() {
            // if all index alternative of one of the cnf item's couldn't match the sort property,
            // the entire index merge union path can be ignored for this sort property, return false.
            return Ok((None, Vec::new(), false, PropNotMatched));
        }
        if match_idxes.len() > 1 {
            // if matchIdxes greater than 1, we should sort this match alternative path by its CountAfterAccess.
            let tmp_one_item_alternatives = &one_or_branch;
            match_idxes.sort_by(|&a, &b| {
                let lhs_count_after = if !tmp_one_item_alternatives[a].index_filters.is_empty() {
                    tmp_one_item_alternatives[a].count_after_index
                } else {
                    tmp_one_item_alternatives[a].count_after_access
                };
                let rhs_count_after = if !tmp_one_item_alternatives[b].index_filters.is_empty() {
                    tmp_one_item_alternatives[b].count_after_index
                } else {
                    tmp_one_item_alternatives[b].count_after_access
                };
                let res = lhs_count_after.total_cmp(&rhs_count_after);
                if res != std::cmp::Ordering::Equal {
                    return res;
                }
                // If CountAfterAccess is same, any path is global index should be the first one.
                let l_is_global_index: i32 = if !tmp_one_item_alternatives[a].is_table_path()
                    && tmp_one_item_alternatives[a]
                        .index
                        .as_ref()
                        .is_some_and(|i| i.global)
                {
                    1
                } else {
                    0
                };
                let r_is_global_index: i32 = if !tmp_one_item_alternatives[b].is_table_path()
                    && tmp_one_item_alternatives[b]
                        .index
                        .as_ref()
                        .is_some_and(|i| i.global)
                {
                    1
                } else {
                    0
                };
                r_is_global_index.cmp(&l_is_global_index)
            });
        }
        let lowest_count_after_access_idx = match_idxes[0];
        let chosen = one_or_branch[lowest_count_after_access_idx].clone();
        // record the index usage info to avoid choosing a single index for all partial paths
        let index_id = if chosen.is_table_path() {
            -1
        } else {
            chosen.index.as_ref().expect("index path").id
        };
        // record the lowestCountAfterAccessIdx's chosen index.
        used_index_map.insert(index_id);
        determined_index_partial_paths.push(chosen);
        partial_path_match_results.push(alt_match_results[lowest_count_after_access_idx]);
    }
    // since all the choice is done, check the all single index limitation, skip check for mv index.
    // since ds index merge hints will prune other path ahead, lift the all single index limitation here.
    if used_index_map.len() == 1 && ds.index_merge_hints.is_empty() {
        // if all partial path are using a same index, meaningless and fail over.
        return Ok((None, Vec::new(), false, PropNotMatched));
    }

    // Some top-level AND filters have already been used to build every chosen partial path.
    // For example, `a = 1 AND (b = 2 OR c = 3)` for index (a,b) and (a,c) doesn't need any global Selection.
    // Remove them after the alternatives are fixed, so the global Selection only keeps predicates that are not
    // guaranteed by all partial paths.
    let mut table_filters = remove_covered_index_merge_top_level_filters(
        ds,
        ctx,
        &path.table_filters,
        &determined_index_partial_paths,
    );

    // step2: gen a new **concrete** index merge path.
    // path.ShouldBeKeptCurrentFilter record that whether there are some part of the cnf item couldn't be pushed down to tikv already.
    let mut should_keep_current_filter = path.keep_index_merge_or_source_filter;
    let push_down_ctx = ctx.push_down_ctx()?;
    for partial_path in &mut determined_index_partial_paths {
        // If any partial path contains table filters, we need to keep the whole DNF filter in the Selection.
        if !partial_path.table_filters.is_empty() {
            if !can_exprs_push_down(&push_down_ctx, &partial_path.table_filters, kv::TiKV) {
                // if this table filters can't be pushed down, all of them should be kept in the table side, cleaning the lookup side here.
                partial_path.table_filters.clear();
            }
            should_keep_current_filter = true;
        }
        // If any partial path's index filter cannot be pushed to TiKV, we should keep the whole DNF filter.
        if !partial_path.index_filters.is_empty()
            && !can_exprs_push_down(&push_down_ctx, &partial_path.index_filters, kv::TiKV)
        {
            should_keep_current_filter = true;
            // Clear IndexFilter, the whole filter will be put in indexMergePath.TableFilters.
            partial_path.index_filters.clear();
        }
    }
    // Keep this filter as a part of table filters for safety if it has any parameter.
    if let Some(ref src_filter) = path.index_merge_or_source_filter {
        if tidb_expression::constant_fold::maybe_over_optimized4_plan_cache(
            &*ctx.expr_ctx,
            std::slice::from_ref(src_filter),
        ) {
            should_keep_current_filter = true;
        }
        if should_keep_current_filter {
            // add the cnf expression back as table filter.
            table_filters.push(Arc::clone(src_filter));
        }
    }

    // step3: after the index merge path is determined, compute the countAfterAccess as usual.
    let mut access_conds: Vec<ExprRef> = Vec::with_capacity(determined_index_partial_paths.len());
    for p in &determined_index_partial_paths {
        let mut index_conds_for_p = p.access_conds.clone();
        index_conds_for_p.extend(p.index_filters.iter().map(Arc::clone));
        if !index_conds_for_p.is_empty()
            && let Some(composed) = compose_cnf_condition(&*ctx.expr_ctx, &index_conds_for_p)
        {
            access_conds.push(composed);
        }
    }
    let table_stats = ds.table_stats.as_ref().expect("initStats");
    let default_coll = tidb_statistics::HistColl::default();
    let hist_coll = table_stats.hist_coll.as_deref().unwrap_or(&default_coll);
    let sel = if let Some(access_dnf) = compose_dnf_condition(&*ctx.expr_ctx, &access_conds) {
        match crate::cardinality::selectivity::selectivity(ctx, hist_coll, &[access_dnf], &[]) {
            Ok((s, _)) => s,
            Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => return Err(e),
            Err(e) => {
                tidb_base::log_debug!(
                    "something wrong happened, use the default selectivity",
                    "error" => &e,
                );
                SelectionFactor
            }
        }
    } else {
        1.0
    };
    let index_merge_path = AccessPath {
        partial_index_paths: determined_index_partial_paths,
        index_merge_is_intersection: false,
        table_filters,
        count_after_access: sel * table_stats.row_count,
        ..Default::default()
    };
    if no_sort_item {
        // since there is no sort property, index merge case is generated by random combination, each alternative with the lower/lowest
        // countAfterAccess, here the returned matchProperty should be PropNotMatched.
        return Ok((
            Some(index_merge_path),
            partial_path_match_results,
            use_advisory_sort_items,
            PropNotMatched,
        ));
    }
    Ok((
        Some(index_merge_path),
        partial_path_match_results,
        use_advisory_sort_items,
        PropMatched,
    ))
}

// go: removeCoveredIndexMergeTopLevelFilters L1 [M-CTX]
fn remove_covered_index_merge_top_level_filters(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    filters: &[ExprRef],
    partial_paths: &[AccessPath],
) -> Vec<ExprRef> {
    if filters.is_empty() || partial_paths.is_empty() {
        return filters.to_vec();
    }
    let mut remaining = Vec::with_capacity(filters.len());
    for filter in filters {
        if index_merge_top_level_filter_covered(ds, ctx, filter, partial_paths) {
            continue;
        }
        remaining.push(Arc::clone(filter));
    }
    remaining
}

// go: indexMergeTopLevelFilterCovered L1 [M-CTX]
fn index_merge_top_level_filter_covered(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    filter: &ExprRef,
    partial_paths: &[AccessPath],
) -> bool {
    if tidb_expression::constant_fold::maybe_over_optimized4_plan_cache(
        &*ctx.expr_ctx,
        std::slice::from_ref(filter),
    ) {
        return false;
    }
    for path in partial_paths {
        if !index_merge_partial_path_covers_filter(ds, ctx, path, filter) {
            return false;
        }
    }
    true
}

// go: indexMergePartialPathCoversFilter L1 [M-CTX]
fn index_merge_partial_path_covers_filter(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    partial_path: &AccessPath,
    filter: &ExprRef,
) -> bool {
    let filter_hash = filter.hash_code();
    // Be conservative: only remove a filter when a normal index partial path
    // carries the exact predicate in AccessConds. Filters handled by table/MV
    // paths or by residual TableFilters still need the global Selection.
    if partial_path.is_table_path() || is_mv_index_path(partial_path) {
        return false;
    }
    if !is_index_covering_condition(
        ds,
        ctx,
        filter,
        &partial_path.full_idx_cols,
        &partial_path.full_idx_col_lens,
    ) {
        return false;
    }
    if expression_contains_hash(&partial_path.table_filters, filter_hash) {
        return false;
    }
    expression_contains_hash(&partial_path.access_conds, filter_hash)
}

// go: expressionContainsHash L1
fn expression_contains_hash(exprs: &[ExprRef], hash: &[u8]) -> bool {
    for expr in exprs {
        if expr.hash_code() == hash {
            return true;
        }
    }
    false
}

// go: isMatchPropForIndexMerge L1 [M-CTX]
fn is_match_prop_for_index_merge(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    path: &mut AccessPath,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPropMatchResult>, PhysicalPropMatchResult), Error> {
    // Execution part doesn't support the merge operation for intersection case yet.
    if path.index_merge_is_intersection {
        return Ok((Vec::new(), PropNotMatched));
    }
    let (all_same, _) = prop.all_same_order();
    if !all_same {
        return Ok((Vec::new(), PropNotMatched));
    }
    let mut results = Vec::with_capacity(path.partial_index_paths.len());
    for partial_path in &mut path.partial_index_paths {
        let result = match_property(ds, ctx, partial_path, prop)?;
        results.push(result);
        if !result.matched() {
            return Ok((Vec::new(), PropNotMatched));
        }
    }
    Ok((results, PropMatched))
}

// go: convergeIndexMergeCandidate L1 [M-CTX]
fn converge_index_merge_candidate(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    path: &AccessPath,
    prop: &PhysicalProperty,
) -> Result<Option<CandidatePath>, Error> {
    // since the all index path alternative paths is collected and undetermined, and we should determine a possible and concrete path for this prop.
    let (possible_path, partial_match_results, match_with_advisory, matched) =
        match_prop_for_index_merge_alternatives(ds, ctx, path, prop)?;
    let Some(possible_path) = possible_path else {
        return Ok(None);
    };
    let mut candidate = CandidatePath {
        is_full_range: possible_path.is_full_scan_range(&ds.table_info),
        path: possible_path,
        match_prop_result: matched,
        match_with_advisory_sort_items: match_with_advisory,
        partial_path_match_results: partial_match_results,
        ..Default::default()
    };
    candidate.eq_or_in_count = candidate.equal_predicate_count();
    Ok(Some(candidate))
}

// go: getIndexMergeCandidate L1 [M-CTX]
fn get_index_merge_candidate(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    mut path: AccessPath,
    prop: &PhysicalProperty,
) -> Result<CandidatePath, Error> {
    let table_filters = remove_covered_index_merge_top_level_filters(
        ds,
        ctx,
        &path.table_filters,
        &path.partial_index_paths,
    );
    if table_filters.len() != path.table_filters.len() {
        path.table_filters = table_filters;
    }

    let (all_same_order, _) = prop.all_same_order();
    let (match_with_advisory, partial_path_match_results, match_prop_result) =
        // When SortItems is empty and AdvisorySortItems is set, check which partial
        // paths satisfy the advisory items for Limit pushdown.
        if prop.is_sort_item_empty()
            && !prop.advisory_sort_items.is_empty()
            && !path.index_merge_is_intersection
            && all_same_order
        {
            let mut advisory_prop = prop.clone_essential_fields();
            advisory_prop.sort_items = advisory_prop.advisory_sort_items.clone();
            let (partial_results, _) =
                is_match_prop_for_index_merge(ds, ctx, &mut path, &advisory_prop)?;
            // When using advisory items, there are no real sort items, so the
            // overall match against the original property is PropNotMatched.
            (true, partial_results, PropNotMatched)
        } else {
            let (partial_results, match_res) =
                is_match_prop_for_index_merge(ds, ctx, &mut path, prop)?;
            (false, partial_results, match_res)
        };
    let mut candidate = CandidatePath {
        is_full_range: path.is_full_scan_range(&ds.table_info),
        path,
        match_prop_result,
        match_with_advisory_sort_items: match_with_advisory,
        partial_path_match_results,
        ..Default::default()
    };
    candidate.eq_or_in_count = candidate.equal_predicate_count();
    Ok(candidate)
}

// glue: stub of PhysicalTableScan.addPushedDownSelectionToMppTask, blocked-by:DEF.MPP (the MPP task of a TiFlash table scan)
/// The functions of MPP that FindBestTask does not reach:
/// the table path returns its boundary (TiFlash scans) before them.
pub fn find_best_task_boundary(what: &str, block: &str) -> Error {
    blocked(block, what)
}

impl PhysicalTableScan {
    // go: PhysicalTableScan.appendExtraHandleCol L1 [M-CTX]
    pub(crate) fn append_extra_handle_col(
        &mut self,
        ds: &DataSource,
        ctx: &PlanCtx<'_>,
    ) -> (Arc<Column>, bool) {
        if let Some(hc) = &ds.handle_cols {
            return (
                Arc::clone(
                    hc.get_col(0)
                        .expect("runtime error: index out of range [0] with length 0"),
                ),
                false,
            );
        }
        let handle_col = Arc::new(ds.new_extra_handle_schema_col(ctx));
        self.sp.schema_mut().append([Arc::clone(&handle_col)]);
        self.columns
            .push(Arc::new(tidb_model::new_extra_handle_col_info()));
        (handle_col, true)
    }
}

/// skylinePruning prunes access paths according to different factors. An access path can be
/// pruned only if there exists a path that is not worse than it at all factors and there is
/// at least one better factor.
// go: skylinePruning L1 [M-CTX]
pub fn skyline_pruning(
    ds: &mut DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<Vec<CandidatePath>, Error> {
    let mut candidates: Vec<CandidatePath> = Vec::with_capacity(4);
    let mut idx_missing_stats = false;
    // tidb_opt_prefer_range_scan is the master switch to control index preferencing
    let mut prefer_range = ctx.vars.get_allow_prefer_range_scan();
    for i in 0..ds.possible_access_paths.len() {
        let path = &ds.possible_access_paths[i];
        // We should check whether the possible access path is valid first.
        if path.store_type != kv::TiFlash && prop.is_flash_prop() {
            continue;
        }
        if !path.partial_alternative_index_paths.is_empty() {
            // OR normal index merge path, try to determine every index partial path for this property.
            if let Some(candidate) = converge_index_merge_candidate(ds, ctx, path, prop)? {
                candidates.push(candidate);
            }
            continue;
        }
        if !path.partial_index_paths.is_empty() {
            let candidate = get_index_merge_candidate(ds, ctx, path.clone(), prop)?;
            candidates.push(candidate);
            continue;
        }
        // if we already know the range of the scan is empty, just return a TableDual
        if path.ranges.is_empty() {
            return Ok(vec![CandidatePath {
                path: path.clone_path(),
                ..Default::default()
            }]);
        }
        let current_candidate = if path.is_table_path() {
            if prop.partial_order_info.is_some() {
                continue;
            }
            let c = get_table_candidate(ds, ctx, path.clone_path(), prop)?;
            // matchProperty writes the path (Go's pointer): keep the DataSource's path in step.
            ds.possible_access_paths[i].grouped_ranges = c.path.grouped_ranges.clone();
            ds.possible_access_paths[i].group_by_col_idxs = c.path.group_by_col_idxs.clone();
            c
        } else {
            let mut match_partial_order_index = false;
            if ctx.vars.is_partial_ordered_index_for_top_n_enabled()
                && prop.partial_order_info.is_some()
            {
                if !match_partial_order_property(path, prop.partial_order_info.as_deref()).matched {
                    continue;
                }
                match_partial_order_index = true;
                if path.forced && !path.force_no_keep_order {
                    ds.possible_access_paths[i].force_partial_order = true;
                }
            }
            let path = &ds.possible_access_paths[i];
            let keep_index = !path.access_conds.is_empty()
                || !prop.is_sort_item_empty()
                || path.forced
                || path.is_single_scan
                || match_partial_order_index;
            if !keep_index {
                continue;
            }
            // We will use index to generate physical plan if any of the following conditions is satisfied:
            // 1. This path's access cond is not nil.
            // 2. We have a non-empty prop to match.
            // 3. This index is forced to choose.
            // 4. The needed columns are all covered by index columns(and handleCol).
            // 5. It matches PartialOrderInfo physical property for partial order optimization.
            let c = get_index_candidate(ds, ctx, path.clone_path(), prop)?;
            ds.possible_access_paths[i].grouped_ranges = c.path.grouped_ranges.clone();
            ds.possible_access_paths[i].group_by_col_idxs = c.path.group_by_col_idxs.clone();
            c
        };
        let mut pruned = false;
        let mut j = candidates.len();
        while j > 0 {
            j -= 1;
            if candidates[j].path.store_type == kv::TiFlash {
                continue;
            }
            let (result, missing_stats) = compare_candidates(
                ctx,
                ds.statistic_table.as_deref(),
                prop,
                &candidates[j],
                &current_candidate,
                prefer_range,
            );
            if missing_stats {
                idx_missing_stats = true; // Ensure that we track idxMissingStats across all iterations
            }
            if result == 1 {
                pruned = true;
                // We can break here because the current candidate lost to another plan.
                // This means that we won't add it to the candidates below.
                break;
            } else if result == -1 {
                // The current candidate is better - so remove the old one from "candidates"
                candidates.remove(j);
            }
        }
        if !pruned {
            candidates.push(current_candidate);
        }
    }

    // If we've forced an index merge - we want to keep these plans
    let prefer_merge = crate::core::rule::rule_prune_indexes::should_prefer_index_merge(ds, ctx);
    if prefer_range {
        // Override preferRange with the following limitations to scope
        let table_stats = ds.table_stats.as_ref().expect("initStats");
        prefer_range = prefer_merge
            || idx_missing_stats
            || table_stats.hist_coll.as_ref().is_some_and(|h| h.pseudo)
            || table_stats.row_count < 1.0;
    }
    if prefer_range && candidates.len() > 1 {
        // If a candidate path is TiFlash-path or forced-path or MV index, we just keep them. For other candidate paths, if there exists
        // any range scan path, we remove full scan paths and keep range scan paths.
        let mut preferred_paths = Vec::with_capacity(candidates.len());
        let mut has_range_scan_path = false;
        for c in &candidates {
            if c.path.forced
                || c.path.store_type == kv::TiFlash
                || c.path
                    .index
                    .as_ref()
                    .is_some_and(|i| i.global || i.mv_index)
            {
                preferred_paths.push(c.clone());
                continue;
            }
            // Preference plans with equals/IN predicates or where there is more filtering in the index than against the table
            let index_filters =
                c.eq_or_in_count > 0 || c.path.table_filters.len() < c.path.index_filters.len();
            if (prefer_merge
                || ((c.path.is_single_scan || index_filters)
                    && (prop.is_sort_item_empty() || c.match_prop_result.matched())))
                && !c.is_full_range
            {
                preferred_paths.push(c.clone());
                has_range_scan_path = true;
            }
        }
        if has_range_scan_path {
            return Ok(preferred_paths);
        }
    }

    Ok(candidates)
}

impl CandidatePath {
    /// hasOnlyEqualPredicatesInDNF checks if all access conditions in DNF form contain at
    /// least one equal predicate
    // go: candidatePath.hasOnlyEqualPredicatesInDNF L1
    fn has_only_equal_predicates_in_dnf(&self) -> bool {
        // Helper function to check if a condition is an equal/IN predicate or a LogicOr of equal/IN predicates
        // go-part: candidatePath.hasOnlyEqualPredicatesInDNF
        fn is_equal_predicate_or_or(expr: &Expr) -> bool {
            let Expr::ScalarFunction(sf) = expr else {
                return false;
            };

            // Reject NOT operators - they can make predicates non-equal
            if sf.func_name.l == tidb_expression::scalar_function::ast_func::UnaryNot {
                return false;
            }

            if sf.func_name.l == tidb_expression::scalar_function::ast_func::LogicOr
                || sf.func_name.l == tidb_expression::scalar_function::ast_func::LogicAnd
            {
                for arg in sf.get_args() {
                    if !is_equal_predicate_or_or(arg) {
                        return false;
                    }
                }
                return true;
            }

            // Check if it's an equal predicate (eq) or IN predicate (in)
            // Also reject any other comparison operators that are not equal/IN
            if sf.func_name.l == tidb_expression::scalar_function::ast_func::EQ
                || sf.func_name.l == tidb_expression::scalar_function::ast_func::In
            {
                return true;
            }

            // Reject all other comparison operators (LT, GT, LE, GE, NE, etc.)
            // and any other functions that are not equal/IN predicates
            false
        }

        // Check all access conditions
        for cond in &self.path.access_conds {
            if !is_equal_predicate_or_or(cond) {
                return false;
            }
        }
        true
    }

    // go: candidatePath.equalPredicateCount L1
    fn equal_predicate_count(&self) -> isize {
        if self.index_join_cols > 0 {
            // this candidate path is for Index Join
            // Specially handle indexes under Index Join, since these indexes can't see the join key themselves, we can't
            // use path.EqOrInCondCount here.
            // For example, for "where t1.a=t2.a and t2.b=1" and index "idx(t2, a, b)", since the DataSource of t2 can't
            // see the join key "t1.a=t2.a", it only considers "t2.b=1" as access condition, so its EqOrInCondCount is 0,
            // but actually it should be 2.
            return self.index_join_cols;
        }
        // Exit if this isn't a DNF condition or has no access conditions
        if !self.path.is_dnf_cond || self.path.access_conds.is_empty() {
            return self.path.eq_or_in_cond_count;
        }
        if self.has_only_equal_predicates_in_dnf() {
            return self.path.min_access_conds_for_dnf_cond;
        }
        0.max(self.path.min_access_conds_for_dnf_cond - 1)
    }
}

/// `getPruningInfo`. Go's `item.String()` of a sort item and `TaskTp`'s `%s`.
// go: getPruningInfo L1
fn get_pruning_info(
    ds: &DataSource,
    candidates: &[CandidatePath],
    prop: &PhysicalProperty,
) -> String {
    if candidates.len() == ds.possible_access_paths.len() {
        return String::new();
    }
    if candidates.len() == 1 && candidates[0].path.ranges.is_empty() {
        // For TableDual, we don't need to output pruning info.
        return String::new();
    }
    let mut names = Vec::with_capacity(candidates.len());
    let table_name = match &ds.table_as_name {
        Some(n) if !n.o.is_empty() => n.o.clone(),
        _ => ds.table_info.name.o.clone(),
    };
    let get_simple_path_name = |path: &AccessPath| -> String {
        if path.is_table_path() {
            if path.store_type == kv::TiFlash {
                return format!("{table_name}(tiflash)");
            }
            return table_name.clone();
        }
        path.index.as_ref().expect("index path").name.o.clone()
    };
    for cand in candidates {
        if !cand.path.partial_index_paths.is_empty() {
            let partial_names: Vec<String> = cand
                .path
                .partial_index_paths
                .iter()
                .map(get_simple_path_name)
                .collect();
            names.push(format!("IndexMerge{{{}}}", partial_names.join(",")));
        } else {
            names.push(get_simple_path_name(&cand.path));
        }
    }
    let items: Vec<String> = prop
        .sort_items
        .iter()
        .map(|i| String::from_utf8_lossy(&i.to_string()).into_owned())
        .collect();
    format!(
        "[{}] remain after pruning paths for {} given Prop{{SortItems: [{}], TaskTp: {}}}",
        names.join(","),
        table_name,
        items.join(" "),
        prop.task_tp.to_string()
    )
}

// go: isPointGetConvertableSchema L1
fn is_point_get_convertable_schema(ds: &DataSource) -> bool {
    for col in &ds.columns {
        if col.name.l == ExtraHandleName.l {
            continue;
        }

        // Only handle tables that all columns are public.
        if col.state != StatePublic {
            return false;
        }
    }
    true
}

/// exploreEnforcedPlan determines whether to explore enforced plans for this DataSource if
/// it has already found an unenforced plan. See #46177 for more information.
// go: exploreEnforcedPlan L1 [M-CTX]
fn explore_enforced_plan(ctx: &PlanCtx<'_>) -> bool {
    // default value is true which is different than original implementation.
    fixcontrol::get_bool_with_default(
        ctx.vars.get_optimizer_fix_control_map(),
        fixcontrol::Fix46177,
        true,
    )
}

/// `findBestTask4LogicalDataSource`. `prop` is Go's pointer argument: Go clears its sort items while exploring the
/// enforced plans and restores it afterwards; here the explored property is a copy that
/// keeps the cached hash code (Go's cached `hashcode` field survives the temporary changes,
/// so the memo key is the original one).
// go: findBestTask4LogicalDataSource L1 [M-PLAN, M-CTX]
pub fn find_best_task4_logical_data_source(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    memo: &mut TaskMap,
    prop: &PhysicalProperty,
    plan_counter: &mut PlanCounterTp,
    opt: &PhysicalOptimizeOp,
) -> Result<(Task, i64), Error> {
    // If ds is an inner plan in an IndexJoin, the IndexJoin will generate an inner plan by itself,
    // and set inner child prop nil, so here we do nothing: a nil prop is not representable
    // (child_req_prop returns its boundary).
    let isolation_read_engines_has_tikv = ctx.vars.get_isolation_read_engines().contains(&kv::TiKV);
    if ds.is_for_update_read
        && ctx.vars.state.txn_ctx.is_explicit
        && isolation_read_engines_has_tikv
    {
        let mut has_point_get_path = false;
        for path in &ds.possible_access_paths {
            if is_point_get_path(ds, ctx, path) {
                has_point_get_path = true;
                break;
            }
        }
        let tbl_name = ds.table_info.name.clone();
        let paths = std::mem::take(&mut ds.possible_access_paths);
        ds.possible_access_paths = crate::core::planbuilder::filter_path_by_isolation_read(
            ctx.vars,
            paths,
            &tbl_name,
            &ds.db_name,
        )?;
        if has_point_get_path {
            // if the path is the point get range path with for update lock, we should forbid tiflash as it's store path (#39543)
            ds.possible_access_paths
                .retain(|p| p.store_type != kv::TiFlash);
        }
    }
    if let Some(t) = get_task(memo, this, prop) {
        plan_counter.dec(1);
        return Ok((t, 1));
    }
    let _ = prop.hash_code();
    let mut unenforced_task: Option<Task> = None;
    // If prop.CanAddEnforcer is true, the prop.SortItems need to be set nil for ds.findBestTask.
    // Before function return, reset it for enforcing task prop and storing map<prop,task>.
    let explored: PhysicalProperty = if prop.can_add_enforcer {
        // First, get the bestTask without enforced prop
        let mut unenforced_prop = prop.clone();
        unenforced_prop.can_add_enforcer = false;
        let (t, _cnt) = find_best_task4_logical_data_source(
            ds,
            ctx,
            this,
            memo,
            &unenforced_prop,
            plan_counter,
            opt,
        )?;
        if !t.invalid() && !explore_enforced_plan(ctx) {
            store_task(memo, ctx, this, prop, t.clone());
            return Ok((t, _cnt));
        }
        unenforced_task = Some(t);

        // Then, explore the bestTask with enforced prop
        let mut p = prop.clone();
        p.sort_items = Vec::new();
        p.mpp_partition_tp = AnyType;
        p
    } else if prop.mpp_partition_tp != AnyType {
        return Ok((Task::invalid_task(), 0));
    } else {
        prop.clone()
    };

    let (mut t, cnt_plan) =
        find_best_task4_data_source_paths(ds, ctx, &explored, plan_counter, opt)?;

    // The deferred function of Go:
    if prop.can_add_enforcer {
        // *prop = *oldProp
        t = enforce_property(prop, t, ctx)?;
    }
    if let Some(unenforced_task) = unenforced_task
        && !unenforced_task.invalid()
        && compare_task_cost(ctx, &unenforced_task, &t, opt)?
    {
        t = unenforced_task;
    }
    store_task(memo, ctx, this, prop, t.clone());
    validate_table_sample_plan(ds, &t)?;
    Ok((t, cnt_plan))
}

/// The body of `findBestTask4LogicalDataSource` after its deferred function is registered:
/// the dual task and the candidates of the skyline pruning. Returns Go's `(t, cntPlan)`.
// go-part: findBestTask4LogicalDataSource
fn find_best_task4_data_source_paths(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    plan_counter: &mut PlanCounterTp,
    opt: &PhysicalOptimizeOp,
) -> Result<(Task, i64), Error> {
    if let Some(t) = try_to_get_dual_task(ds, ctx)? {
        plan_counter.dec(1);
        append_candidate(ctx, ds, Some(&t), prop, opt);
        return Ok((t, 1));
    }

    let mut t = Task::invalid_task();
    let candidates = skyline_pruning(ds, ctx, prop)?;
    let pruning_info = get_pruning_info(ds, &candidates, prop);
    let r = convert_candidates(ds, ctx, prop, candidates, &mut t, plan_counter, opt);
    // The deferred note of the pruning information.
    if let Ok(_) = &r
        && !t.invalid()
        && !pruning_info.is_empty()
    {
        let warn_err = tidb_base::errors::new_no_stack_error(pruning_info.clone());
        let sc = ctx.vars.stmt_ctx();
        if sc.in_verbose_explain {
            sc.append_note(warn_err);
        } else {
            sc.append_extra_note(warn_err);
        }
    }
    let cnt_plan = r?;
    Ok((t, cnt_plan))
}

/// The loop of `findBestTask4LogicalDataSource` over the candidates; `t` is Go's named
/// result, the count is returned.
// go-part: findBestTask4LogicalDataSource
fn convert_candidates(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    candidates: Vec<CandidatePath>,
    t: &mut Task,
    plan_counter: &mut PlanCounterTp,
    opt: &PhysicalOptimizeOp,
) -> Result<i64, Error> {
    let mut cnt_plan: i64 = 0;
    for candidate in candidates {
        let path = &candidate.path;
        if !path.partial_index_paths.is_empty() {
            // prefer tiflash, while current table path is tikv, skip it.
            if ds.prefer_store_type & crate::hint::hint::PreferTiFlash != 0
                && path.store_type == kv::TiKV
            {
                continue;
            }
            // prefer tikv, while current table path is tiflash, skip it.
            if ds.prefer_store_type & crate::hint::hint::PreferTiKV != 0
                && path.store_type == kv::TiFlash
            {
                continue;
            }
            let idx_merge_task = convert_to_index_merge_scan(ds, ctx, prop, &candidate, opt)?;
            if !idx_merge_task.invalid() {
                cnt_plan += 1;
                plan_counter.dec(1);
            }
            append_candidate(ctx, ds, Some(&idx_merge_task), prop, opt);

            let cur_is_better = compare_task_cost(ctx, &idx_merge_task, t, opt)?;
            if cur_is_better || plan_counter.empty() {
                *t = idx_merge_task;
            }
            if plan_counter.empty() {
                return Ok(cnt_plan);
            }
            continue;
        }
        // if we already know the range of the scan is empty, just return a TableDual
        if path.ranges.is_empty() {
            // We should uncache the tableDual plan.
            if tidb_expression::constant_fold::maybe_over_optimized4_plan_cache(
                &*ctx.expr_ctx,
                &path.access_conds,
            ) {
                ctx.expr_ctx.set_skip_plan_cache("get a TableDual plan");
            }
            let mut dual = PhysicalTableDual::default().init(
                ctx,
                ds.base.plan.stats_info().cloned(),
                ds.query_block_offset(),
            );
            dual.set_schema(ds.schema(&ctx.arena).clone_schema());
            cnt_plan += 1;
            plan_counter.dec(1);
            let mut rt = RootTask::default();
            rt.set_plan(Arc::new(dual));
            let task = Task::Root(rt);
            append_candidate(ctx, ds, Some(&task), prop, opt);
            *t = task;
            return Ok(cnt_plan);
        }

        let mut can_convert_point_get = !path.ranges.is_empty()
            && path.store_type == kv::TiKV
            && is_point_get_convertable_schema(ds);
        if fixcontrol::get_bool_with_default(
            ctx.vars.get_optimizer_fix_control_map(),
            fixcontrol::Fix52592,
            false,
        ) {
            can_convert_point_get = false;
        }

        if can_convert_point_get && path.index.as_ref().is_some_and(|i| i.mv_index) {
            can_convert_point_get = false; // cannot use PointGet upon MVIndex
        }

        if can_convert_point_get && !path.is_int_handle_path {
            let index = path.index.as_ref().expect("an index path");
            // We simply do not build [batch] point get for prefix indexes. This can be optimized.
            can_convert_point_get = index.unique && !index.has_prefix_index();
            // If any range cannot cover all columns of the index, we cannot build [batch] point get.
            let idx_cols_len = index.columns.as_deref().map_or(0, <[_]>::len);
            for ran in &path.ranges {
                if ran.low_val.len() != idx_cols_len {
                    can_convert_point_get = false;
                    break;
                }
            }
        }
        if can_convert_point_get && ds.table_info.get_partition_info().is_some() {
            // partition table with dynamic prune not support batchPointGet
            // Due to sorting?
            // Please make sure handle `where _tidb_rowid in (xx, xx)` correctly when delete this if statements.
            if can_convert_point_get
                && path.ranges.len() > 1
                && ctx.vars.stmt_ctx().use_dynamic_partition_prune()
            {
                can_convert_point_get = false;
            }
            if can_convert_point_get && path.ranges.len() > 1 {
                let hash_part_col_name =
                    crate::core::point_get_plan::get_hash_or_key_partition_column_name(
                        ctx,
                        &ds.table_info,
                    )?;
                if hash_part_col_name.is_none() {
                    can_convert_point_get = false;
                }
            }
            // Partition table can't use `_tidb_rowid` to generate PointGet Plan unless one partition is explicitly specified.
            if can_convert_point_get
                && path.is_int_handle_path
                && !ds.table_info.pk_is_handle
                && ds.partition_names.len() != 1
            {
                can_convert_point_get = false;
            }
        }
        if can_convert_point_get {
            let mut all_range_is_point = true;
            let tc = ctx.vars.stmt_ctx().type_ctx();
            for ran in &path.ranges {
                if !ran.is_point_non_nullable(&tc) {
                    // unique indexes can have duplicated NULL rows so we cannot use PointGet if there is NULL
                    all_range_is_point = false;
                    break;
                }
            }
            if all_range_is_point {
                let point_get_task = if path.ranges.len() == 1 {
                    convert_to_point_get(ds, ctx, prop, &candidate)?
                } else {
                    convert_to_batch_point_get(ds, ctx, prop, &candidate)
                };

                // Batch/PointGet plans may be over-optimized, like `a>=1(?) and a<=1(?)` --> `a=1` --> PointGet(a=1).
                // For safety, prevent these plans from the plan cache here.
                if !point_get_task.invalid()
                    && tidb_expression::constant_fold::maybe_over_optimized4_plan_cache(
                        &*ctx.expr_ctx,
                        &candidate.path.access_conds,
                    )
                    && !crate::core::plan_cache_utils::is_safe_point_get_path4_plan_cache(
                        ctx,
                        &candidate.path,
                    )
                {
                    ctx.expr_ctx
                        .set_skip_plan_cache("Batch/PointGet plans may be over-optimized");
                }

                append_candidate(ctx, ds, Some(&point_get_task), prop, opt);
                if !point_get_task.invalid() {
                    cnt_plan += 1;
                    plan_counter.dec(1);
                }
                let cur_is_better = compare_task_cost(ctx, &point_get_task, t, opt)?;
                if cur_is_better || plan_counter.empty() {
                    *t = point_get_task;
                    if plan_counter.empty() {
                        return Ok(cnt_plan);
                    }
                    continue;
                }
            }
        }
        if path.is_table_path() {
            // prefer tiflash, while current table path is tikv, skip it.
            if ds.prefer_store_type & crate::hint::hint::PreferTiFlash != 0
                && path.store_type == kv::TiKV
            {
                continue;
            }
            // prefer tikv, while current table path is tiflash, skip it.
            if ds.prefer_store_type & crate::hint::hint::PreferTiKV != 0
                && path.store_type == kv::TiFlash
            {
                continue;
            }
            let tbl_task = if ds.sample_info.is_some() {
                convert_to_sample_table(ds, ctx, prop, &candidate, opt)?
            } else {
                convert_to_table_scan(ds, ctx, prop, &candidate, opt)?
            };
            if !tbl_task.invalid() {
                cnt_plan += 1;
                plan_counter.dec(1);
            }
            append_candidate(ctx, ds, Some(&tbl_task), prop, opt);
            let cur_is_better = compare_task_cost(ctx, &tbl_task, t, opt)?;
            if cur_is_better || plan_counter.empty() {
                *t = tbl_task;
            }
            if plan_counter.empty() {
                return Ok(cnt_plan);
            }
            continue;
        }
        // TiFlash storage do not support index scan.
        if ds.prefer_store_type & crate::hint::hint::PreferTiFlash != 0 {
            continue;
        }
        // TableSample do not support index scan.
        if ds.sample_info.is_some() {
            continue;
        }
        let idx_task = convert_to_index_scan(ds, ctx, prop, &candidate, opt)?;
        if !idx_task.invalid() {
            cnt_plan += 1;
            plan_counter.dec(1);
        }
        append_candidate(ctx, ds, Some(&idx_task), prop, opt);
        let cur_is_better = compare_task_cost(ctx, &idx_task, t, opt)?;
        if cur_is_better || plan_counter.empty() {
            *t = idx_task;
        }
        if plan_counter.empty() {
            return Ok(cnt_plan);
        }
    }
    Ok(cnt_plan)
}

/// convertToIndexMergeScan builds the index merge scan for intersection or union cases.
// go: convertToIndexMergeScan L1 [M-CTX]
fn convert_to_index_merge_scan(
    ds: &mut DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    candidate: &CandidatePath,
    _opt: &PhysicalOptimizeOp,
) -> Result<Task, Error> {
    if prop.is_flash_prop() || prop.task_tp == CopSingleReadTaskType {
        return Ok(Task::invalid_task());
    }
    // lift the limitation of that double read can not build index merge **COP** task with intersection.
    // that means we can output a cop task here without encapsulating it as root task, for the convenience of attaching limit to its table side.

    debug_assert_ne!(
        candidate.match_prop_result, PropMatchedNeedMergeSort,
        "index merge path should not match property using merge sort"
    );

    if !prop.is_sort_item_empty() && !candidate.match_prop_result.matched() {
        return Ok(Task::invalid_task());
    }
    // while for now, we still can not push the sort prop to the intersection index plan side, temporarily banned here.
    if !prop.is_sort_item_empty() && candidate.path.index_merge_is_intersection {
        return Ok(Task::invalid_task());
    }
    let path = &candidate.path;
    let mut scans: Vec<PhysicalPlanRef> = Vec::with_capacity(path.partial_index_paths.len());
    let mut cop = CopTask {
        index_plan_finished: false,
        tbl_col_hists: ds.tbl_col_hists.clone(),
        ..Default::default()
    };
    let pruning_conds = push_down_not_conds(ctx, &mut ds.all_conds);
    cop.phys_plan_part_info = Some(Arc::new(PhysPlanPartInfo {
        pruning_conds,
        partition_names: ds.partition_names.clone(),
        columns: ds.tbl_cols.clone(),
        column_names: ds.part_column_names(&ctx.arena),
    }));

    let advisory_prop = if candidate.match_with_advisory_sort_items {
        let mut ap = prop.clone_essential_fields();
        ap.sort_items = ap.advisory_sort_items.clone();
        Some(ap)
    } else {
        None
    };
    // Add sort items for index scan for merge-sort operation between partitions.
    let by_items: Vec<ByItems> = prop
        .sort_items
        .iter()
        .map(|si| ByItems {
            expr: Arc::new(Expr::Column(Column::clone(&si.col))),
            desc: si.desc,
        })
        .collect();
    let mut global_remaining_filters: Vec<ExprRef> = Vec::with_capacity(3);
    for (i, part_path) in path.partial_index_paths.iter().enumerate() {
        let part_match_prop_result =
            if candidate.partial_path_match_results.len() == path.partial_index_paths.len() {
                candidate.partial_path_match_results[i]
            } else {
                PropNotMatched
            };
        // If matchWithAdvisorySortItems is true and this partial path can match the property,
        // it means it actually matches the advisory property.
        let effective_prop = if candidate.match_with_advisory_sort_items
            && part_match_prop_result.matched()
            && let Some(ref ap) = advisory_prop
        {
            ap
        } else {
            prop
        };
        let scan = if part_path.is_table_path() {
            convert_to_partial_table_scan(
                ds,
                ctx,
                effective_prop,
                part_path,
                part_match_prop_result,
                &by_items,
            )?
        } else {
            let (scan, remaining_filters) = convert_to_partial_index_scan(
                ds,
                ctx,
                cop.phys_plan_part_info.as_deref(),
                effective_prop,
                part_path,
                part_match_prop_result,
                &by_items,
            )?;
            if prop.task_tp != RootTaskType && !remaining_filters.is_empty() {
                return Ok(Task::invalid_task());
            }
            global_remaining_filters.extend(remaining_filters);
            scan
        };
        scans.push(scan);
    }
    let mut total_row_count = path.count_after_access;
    // Add an arbitrary tolerance factor to account for comparison with floating point
    let ds_stats = ds_stats_of(ds);
    if (prop.expected_cnt + ToleranceFactor) < ds_stats.row_count {
        total_row_count *= prop.expected_cnt / ds_stats.row_count;
    }
    let (ts, remaining_filters2, more_column) = build_index_merge_table_scan(
        ds,
        ctx,
        &path.table_filters,
        total_row_count,
        candidate.match_prop_result == PropMatched,
    )?;
    if prop.task_tp != RootTaskType && !remaining_filters2.is_empty() {
        return Ok(Task::invalid_task());
    }
    global_remaining_filters.extend(remaining_filters2);
    cop.keep_order = candidate.match_prop_result == PropMatched;
    let pure_table_scan = ts.kind() == PhysicalKind::TableScan;
    cop.table_plan = Some(ts);
    cop.idx_merge_part_plans = Some(scans);
    cop.idx_merge_is_intersection = path.index_merge_is_intersection;
    cop.idx_merge_access_mv_index = path.index_merge_access_mv_index;
    cop.idx_merge_part_plans_match_results = candidate.partial_path_match_results.clone();
    cop.idx_merge_match_with_advisory_sort_items = candidate.match_with_advisory_sort_items;
    if more_column {
        cop.need_extra_proj = true;
        cop.origin_schema = Some(Arc::new(ds.schema(&ctx.arena).clone_schema()));
    }
    if !global_remaining_filters.is_empty() {
        cop.root_task_conds = global_remaining_filters;
    }
    // after we lift the limitation of intersection and cop-type task in the code in this
    // function above, we could set its index plan finished as true once we found its table
    // plan is pure table scan below.
    // And this will cause cost underestimation when we estimate the cost of the entire cop
    // task plan in function `getTaskPlanCost`.
    if prop.task_tp == RootTaskType {
        cop.index_plan_finished = true;
        return Task::Cop(cop).convert_to_root_task(ctx);
    }
    if !pure_table_scan {
        cop.index_plan_finished = true;
    }
    Ok(Task::Cop(cop))
}

// go: convertToPartialIndexScan L1 [M-CTX]
fn convert_to_partial_index_scan(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    phys_plan_part_info: Option<&PhysPlanPartInfo>,
    prop: &PhysicalProperty,
    path: &AccessPath,
    match_prop: PhysicalPropMatchResult,
    by_items: &[ByItems],
) -> Result<(PhysicalPlanRef, Vec<ExprRef>), Error> {
    let mut is =
        get_original_physical_index_scan(ds, ctx, prop, path, match_prop.matched(), false)?;
    // TODO: Consider using isIndexCoveringColumns() to avoid another TableRead
    let index_conds = path.index_filters.clone();
    if match_prop.matched() {
        if is.table.get_partition_info().is_some()
            && !is.index.global
            && ctx.vars.stmt_ctx().use_dynamic_partition_prune()
        {
            let cols = std::mem::take(&mut is.columns);
            let schema = is.sp.schema().clone_schema();
            let (new_cols, new_schema, _) =
                crate::core::physical_plans::add_extra_phys_tbl_id_column(ctx, cols, schema);
            is.columns = new_cols;
            is.sp.set_schema(Some(new_schema));
        }
        // Add sort items for index scan for merge-sort operation between partitions or range groups.
        is.by_items = by_items.to_vec();
        // Copy GroupedRanges for merge sort within this partial path (for IN conditions).
        if !path.grouped_ranges.is_empty() {
            is.grouped_ranges = path.grouped_ranges.clone();
            is.group_by_col_idxs = path.group_by_col_idxs.clone();
        }
    }

    // Add a `Selection` for `IndexScan` with global index.
    // It should pushdown to TiKV, DataSource schema doesn't contain partition id column.
    let index_conds =
        is.add_selection_condition_for_global_index(ctx, ds, phys_plan_part_info, index_conds)?;

    if !index_conds.is_empty() {
        let pctx = ctx.push_down_ctx()?;
        let (pushed_filters, remaining_filter) =
            extract_filters_for_index_merge(&pctx, &index_conds);
        let selectivity = if path.count_after_access > 0.0 {
            path.count_after_index / path.count_after_access
        } else {
            0.0
        };
        let row_count = is.stats_info().expect("the scan's stats").row_count * selectivity;
        let stat_tbl = ds.statistic_table.as_deref().expect("initStats");
        let stats_version = if stat_tbl.hist_coll.pseudo {
            tidb_statistics::table::PseudoVersion
        } else {
            stat_tbl.version
        };
        let stats = Arc::new(StatsInfo {
            row_count,
            stats_version,
            ..Default::default()
        });
        let mut index_plan = PhysicalSelection {
            conditions: pushed_filters.into(),
            ..Default::default()
        }
        .init(ctx, Some(stats), ds.query_block_offset(), Vec::new());
        index_plan.set_children(vec![Arc::new(is)]);
        return Ok((Arc::new(index_plan), remaining_filter));
    }
    Ok((Arc::new(is), Vec::new()))
}

// go: checkColinSchema L1
fn check_col_in_schema(cols: &[Arc<Column>], schema: &Schema) -> bool {
    for col in cols {
        if schema.column_index(col) == -1 {
            return false;
        }
    }
    true
}

// go: convertToPartialTableScan L1 [M-CTX]
fn convert_to_partial_table_scan(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    path: &AccessPath,
    match_prop: PhysicalPropMatchResult,
    by_items: &[ByItems],
) -> Result<PhysicalPlanRef, Error> {
    let (mut ts, row_count) =
        get_original_physical_table_scan(ds, ctx, prop, path, match_prop.matched())?;
    overwrite_partial_table_scan_schema(ds, ctx, &mut ts);
    // remove ineffective filter condition after overwriting physicalscan schema
    let mut new_filter_conds: Vec<ExprRef> = Vec::with_capacity(path.table_filters.len());
    for cond in &ts.filter_condition {
        let cols = tidb_expression::util::extract_columns(cond);
        if check_col_in_schema(&cols, ts.sp.schema()) {
            new_filter_conds.push(Arc::clone(cond));
        }
    }
    ts.filter_condition = new_filter_conds.into();
    if match_prop.matched() {
        if ts.table.get_partition_info().is_some()
            && ctx.vars.stmt_ctx().use_dynamic_partition_prune()
        {
            let cols = std::mem::take(&mut ts.columns);
            let schema = ts.sp.schema().clone_schema();
            let (new_cols, new_schema, _) =
                crate::core::physical_plans::add_extra_phys_tbl_id_column(ctx, cols, schema);
            ts.columns = new_cols;
            ts.sp.set_schema(Some(new_schema));
        }
        ts.by_items = by_items.to_vec();
        if !path.grouped_ranges.is_empty() {
            ts.grouped_ranges = path.grouped_ranges.clone();
            ts.group_by_col_idxs = path.group_by_col_idxs.clone();
        }
    }
    if !ts.filter_condition.is_empty() {
        let table_stats = ds.table_stats.as_ref().expect("initStats");
        let default_coll = tidb_statistics::HistColl::default();
        let hist_coll = table_stats.hist_coll.as_deref().unwrap_or(&default_coll);
        let selectivity = match crate::cardinality::selectivity::selectivity(
            ctx,
            hist_coll,
            &ts.filter_condition,
            &[],
        ) {
            Ok((s, _)) => s,
            Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => return Err(e),
            Err(e) => {
                tidb_base::log_debug!(
                    "calculate selectivity failed, use selection factor",
                    "error" => &e,
                );
                SelectionFactor
            }
        };
        let sel_stats = ts
            .stats_info()
            .expect("the scan's stats")
            .scale_by_expect_cnt(selectivity * row_count);
        let mut table_plan = PhysicalSelection {
            conditions: ts.filter_condition.clone(),
            ..Default::default()
        }
        .init(ctx, Some(sel_stats), ds.query_block_offset(), Vec::new());
        table_plan.set_children(vec![Arc::new(ts)]);
        return Ok(Arc::new(table_plan));
    }
    Ok(Arc::new(ts))
}

/// overwritePartialTableScanSchema change the schema of partial table scan to handle columns.
// go: overwritePartialTableScanSchema L1 [M-CTX]
fn overwrite_partial_table_scan_schema(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    ts: &mut PhysicalTableScan,
) {
    let handle_cols = ds
        .handle_cols
        .clone()
        .unwrap_or_else(|| new_int_handle_cols(Arc::new(ds.new_extra_handle_schema_col(ctx))));
    let hd_col_num = handle_cols.num_cols();
    let mut expr_cols: Vec<Arc<Column>> = Vec::with_capacity(hd_col_num as usize);
    let mut info_cols: Vec<Arc<tidb_model::ColumnInfo>> = Vec::with_capacity(hd_col_num as usize);
    let table_cols = ds.table_info.columns.as_deref().unwrap_or(&[]);
    for i in 0..hd_col_num {
        let col = Arc::clone(handle_cols.get_col(i).expect("handle col"));
        if let Some(c) = find_column_info_by_id(table_cols, col.id) {
            info_cols.push(Arc::clone(c));
        } else {
            info_cols.push(Arc::new(col.to_info()));
        }
        expr_cols.push(col);
    }
    ts.sp.set_schema(Some(new_schema(expr_cols)));
    ts.columns = tidb_model::ColInfos::from(info_cols);
}

/// setIndexMergeTableScanHandleCols set the handle columns of the table scan.
// go: setIndexMergeTableScanHandleCols L1 [M-CTX]
fn set_index_merge_table_scan_handle_cols(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    ts: &mut PhysicalTableScan,
) -> Result<(), Error> {
    let handle_cols = ds
        .handle_cols
        .clone()
        .unwrap_or_else(|| new_int_handle_cols(Arc::new(ds.new_extra_handle_schema_col(ctx))));
    let hd_col_num = handle_cols.num_cols();
    let mut expr_cols: Vec<Arc<Column>> = Vec::with_capacity(hd_col_num as usize);
    for i in 0..hd_col_num {
        expr_cols.push(Arc::clone(handle_cols.get_col(i).expect("handle col")));
    }
    ts.handle_cols = Some(handle_cols.resolve_indices(&new_schema(expr_cols))?);
    Ok(())
}

/// buildIndexMergeTableScan() returns Selection that will be pushed to TiKV.
/// Filters that cannot be pushed to TiKV are also returned, and an extra Selection above IndexMergeReader will be constructed later.
// go: buildIndexMergeTableScan L1 [M-CTX]
fn build_index_merge_table_scan(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    table_filters: &[ExprRef],
    total_row_count: f64,
    match_prop: bool,
) -> Result<(PhysicalPlanRef, Vec<ExprRef>, bool), Error> {
    let mut ts = PhysicalTableScan {
        table: Arc::clone(&ds.table_info),
        columns: ds.columns.clone(),
        table_as_name: ds.table_as_name.clone(),
        db_name: ds.db_name.clone(),
        is_partition: ds.partition_def_idx.is_some(),
        physical_table_id: ds.physical_table_id,
        handle_cols: ds.handle_cols.clone(),
        tbl_cols: ds.tbl_cols.clone(),
        tbl_col_hists: ds.tbl_col_hists.clone(),
        ..Default::default()
    }
    .init(ctx, ds.query_block_offset());
    ts.set_schema(ds.schema(&ctx.arena).clone_schema());
    set_index_merge_table_scan_handle_cols(ds, ctx, &mut ts)?;
    let table_stats = ds.table_stats.as_ref().expect("initStats");
    let mut ts_stats = (*table_stats.scale_by_expect_cnt(total_row_count)).clone();
    if ds
        .statistic_table
        .as_deref()
        .expect("initStats")
        .hist_coll
        .pseudo
    {
        ts_stats.stats_version = tidb_statistics::table::PseudoVersion;
    }
    ts.set_stats(Some(Arc::new(ts_stats)));
    if let Some(used_stats) = ctx.vars.stmt_ctx().get_used_stats_info(false)
        && let Some(used_info) = used_stats.get_used_info(ts.physical_table_id)
    {
        ts.used_stats_info = Some(used_info);
    }

    let mut pushed_filters: Vec<ExprRef> = Vec::new();
    let mut remaining_filters: Vec<ExprRef> = Vec::new();
    let mut sel_stats: Option<Arc<StatsInfo>> = None;
    if !table_filters.is_empty() {
        let pctx = ctx.push_down_ctx()?;
        let (pf, mut rf) = extract_filters_for_index_merge(&pctx, table_filters);
        let (pf1, rf1) = split_sel_conds_with_virtual_column(&pf);
        rf.extend(rf1);
        if !pf1.is_empty() {
            let default_coll = tidb_statistics::HistColl::default();
            let hist_coll = table_stats.hist_coll.as_deref().unwrap_or(&default_coll);
            let selectivity =
                match crate::cardinality::selectivity::selectivity(ctx, hist_coll, &pf1, &[]) {
                    Ok((s, _)) => s,
                    Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => return Err(e),
                    Err(e) => {
                        tidb_base::log_debug!(
                            "calculate selectivity failed, use selection factor",
                            "error" => &e,
                        );
                        SelectionFactor
                    }
                };
            sel_stats = Some(
                ts.stats_info()
                    .expect("the scan's stats")
                    .scale_by_expect_cnt(selectivity * total_row_count),
            );
            pushed_filters = pf1;
        }
        remaining_filters = rf;
    }

    // Mutate `ts` BEFORE wrapping it in `Arc` / `PhysicalSelection` (N1 §3.4): in Go,
    // `sel.SetChildren(ts)` holds a pointer to `ts`, so lines below mutate `ts.schema` and
    // `ts.Columns` in place (only when `remainingFilters` is empty and `matchProp` is true).
    let mut column_added = false;
    if remaining_filters.is_empty() && match_prop {
        // Add the row handle into the schema.
        if ts.table.pk_is_handle {
            let pk = Arc::clone(
                ts.table
                    .get_pk_col_info()
                    .expect("PKIsHandle table must have PK column"),
            );
            let pk_col =
                Arc::clone(col_info_to_col(&ts.tbl_cols, &pk).expect("PK column in tblCols"));
            if !ts.sp.schema().contains(&pk_col) {
                ts.sp.schema_mut().append([pk_col]);
                ts.columns.push(pk);
                column_added = true;
            }
        } else if ts.table.is_common_handle {
            let idx_info = ts
                .table
                .get_primary_key()
                .expect("IsCommonHandle table must have primary key");
            if let Some(idx_cols) = &idx_info.columns {
                for idx_col in idx_cols {
                    let col = Arc::clone(&ts.tbl_cols[idx_col.offset as usize]);
                    if !ts.sp.schema().contains(&col) {
                        column_added = true;
                        ts.sp.schema_mut().append([Arc::clone(&col)]);
                        ts.columns.push(Arc::new(col.to_info()));
                    }
                }
            }
        } else {
            let handle_col = Arc::clone(
                ts.handle_cols
                    .as_ref()
                    .and_then(|hc| hc.get_col(0))
                    .expect("setIndexMergeTableScanHandleCols sets handleCols"),
            );
            if !ts.sp.schema().contains(&handle_col) {
                ts.sp.schema_mut().append([handle_col]);
                ts.columns
                    .push(Arc::new(tidb_model::new_extra_handle_col_info()));
                column_added = true;
            }
        }

        // For the global index of the partitioned table, we also need the PhysicalTblID to identify the rows from each partition.
        if ts.table.get_partition_info().is_some()
            && ctx.vars.stmt_ctx().use_dynamic_partition_prune()
        {
            let cols = std::mem::take(&mut ts.columns);
            let schema = ts.sp.schema().clone_schema();
            let (new_cols, new_schema, new_col_added) =
                crate::core::physical_plans::add_extra_phys_tbl_id_column(ctx, cols, schema);
            ts.columns = new_cols;
            ts.sp.set_schema(Some(new_schema));
            column_added = column_added || new_col_added;
        }
    }

    let ts_qb_offset = ts.query_block_offset();
    let current_top_plan: PhysicalPlanRef = if !pushed_filters.is_empty() {
        let mut sel = PhysicalSelection {
            conditions: pushed_filters.into(),
            ..Default::default()
        }
        .init(ctx, sel_stats, ts_qb_offset, Vec::new());
        sel.set_children(vec![Arc::new(ts)]);
        Arc::new(sel)
    } else {
        Arc::new(ts)
    };

    if !remaining_filters.is_empty() {
        return Ok((current_top_plan, remaining_filters, false));
    }
    Ok((current_top_plan, Vec::new(), column_added))
}

/// extractFiltersForIndexMerge returns:
/// `pushed`: exprs that can be pushed to TiKV.
/// `remaining`: exprs that can NOT be pushed to TiKV but can be pushed to other storage engines.
/// Why do we need this func?
/// IndexMerge only works on TiKV, so we need to find all exprs that cannot be pushed to TiKV, and add a new Selection above IndexMergeReader.
/// But the new Selection should exclude the exprs that can NOT be pushed to ALL the storage engines.
/// Because these exprs have already been put in another Selection(check rule_predicate_push_down).
// go: extractFiltersForIndexMerge L1
fn extract_filters_for_index_merge(
    ctx: &tidb_expr_pushdown::PushDownContext<'_>,
    filters: &[ExprRef],
) -> (Vec<ExprRef>, Vec<ExprRef>) {
    let mut pushed = Vec::new();
    let mut remaining = Vec::new();
    for expr in filters {
        if can_exprs_push_down(ctx, std::slice::from_ref(expr), kv::TiKV) {
            pushed.push(Arc::clone(expr));
            continue;
        }
        if can_exprs_push_down(ctx, std::slice::from_ref(expr), kv::UnSpecified) {
            remaining.push(Arc::clone(expr));
        }
    }
    (pushed, remaining)
}

/// convertToIndexScan converts the DataSource to index scan with idx.
// go: convertToIndexScan L1 [M-CTX]
fn convert_to_index_scan(
    ds: &mut DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    candidate: &CandidatePath,
    _opt: &PhysicalOptimizeOp,
) -> Result<Task, Error> {
    let path = &candidate.path;
    if path.index.as_ref().is_some_and(|i| i.mv_index) {
        // MVIndex is special since different index rows may return the same _row_id and this can break some assumptions of IndexReader.
        // Currently only support using IndexMerge to access MVIndex instead of IndexReader.
        // TODO: make IndexReader support accessing MVIndex directly.
        return Ok(Task::invalid_task());
    }
    if !path.is_single_scan {
        // If it's parent requires single read task, return max cost.
        if prop.task_tp == CopSingleReadTaskType {
            return Ok(Task::invalid_task());
        }
    } else if prop.task_tp == CopMultiReadTaskType {
        // If it's parent requires double read task, return max cost.
        return Ok(Task::invalid_task());
    }
    if !prop.is_sort_item_empty() && !candidate.match_prop_result.matched() {
        return Ok(Task::invalid_task());
    }
    // If we need to keep order for the index scan, we should forbid the non-keep-order index scan when we try to generate the path.
    if !prop.need_keep_order() && path.force_keep_order {
        return Ok(Task::invalid_task());
    }
    // If we don't need to keep order for the index scan, we should forbid the non-keep-order index scan when we try to generate the path.
    if prop.need_keep_order() && path.force_no_keep_order {
        return Ok(Task::invalid_task());
    }
    // If partial order is forced, reject normal full-order or no-order candidates.
    if path.force_partial_order && prop.partial_order_info.is_none() {
        return Ok(Task::invalid_task());
    }
    let mut is = get_original_physical_index_scan(
        ds,
        ctx,
        prop,
        path,
        candidate.match_prop_result.matched(),
        path.is_single_scan,
    )?;
    let mut cop = CopTask {
        tbl_col_hists: ds.tbl_col_hists.clone(),
        tbl_cols: ds.tbl_cols.clone(),
        expect_cnt: f64_to_u64(prop.expected_cnt), // [M-F2I]
        ..Default::default()
    };
    if candidate.partial_order_match_result.matched {
        cop.partial_order_match_result =
            Some(Arc::new(candidate.partial_order_match_result.clone()));
    }
    let pruning_conds = push_down_not_conds(ctx, &mut ds.all_conds);
    cop.phys_plan_part_info = Some(Arc::new(PhysPlanPartInfo {
        pruning_conds,
        partition_names: ds.partition_names.clone(),
        columns: ds.tbl_cols.clone(),
        column_names: ds.part_column_names(&ctx.arena),
    }));
    let mut ts: Option<PhysicalTableScan> = if !path.is_single_scan {
        // On this way, it's double read case.
        let mut ts = PhysicalTableScan {
            columns: ds.columns.clone(),
            table: Arc::clone(&is.table),
            table_as_name: ds.table_as_name.clone(),
            db_name: ds.db_name.clone(),
            is_partition: ds.partition_def_idx.is_some(),
            physical_table_id: ds.physical_table_id,
            tbl_cols: ds.tbl_cols.clone(),
            tbl_col_hists: ds.tbl_col_hists.clone(),
            ..Default::default()
        }
        .init(ctx, is.query_block_offset());
        ts.set_schema(ds.schema(&ctx.arena).clone_schema());
        // We set `StatsVersion` here and fill other fields in `(*copTask).finishIndexPlan`. Since `copTask.indexPlan` may
        // change before calling `(*copTask).finishIndexPlan`, we don't know the stats information of `ts` currently and on
        // the other hand, it may be hard to identify `StatsVersion` of `ts` in `(*copTask).finishIndexPlan`.
        ts.set_stats(Some(Arc::new(StatsInfo {
            stats_version: ds.table_stats.as_ref().expect("initStats").stats_version,
            ..Default::default()
        })));
        if let Some(used_stats) = ctx.vars.stmt_ctx().get_used_stats_info(false)
            && let Some(used_info) = used_stats.get_used_info(ts.physical_table_id)
        {
            ts.used_stats_info = Some(used_info);
        }
        cop.index_look_up_push_down_by = path.index_look_up_push_down_by;
        Some(ts)
    } else {
        None
    };
    if let Some(ts_mut) = &mut ts
        && ds.table_info.is_common_handle
    {
        cop.common_handle_cols = ds.common_handle_cols.clone();
        let Some(crate::util::HandleCols::Common(common_handle)) = &ds.handle_cols else {
            panic!("interface conversion: util.HandleCols is not *util.CommonHandleCols");
        };
        let ds_schema = ds.schema(&ctx.arena);
        for col in common_handle.get_columns() {
            if ds_schema.column_index(col) == -1 {
                ts_mut.sp.schema_mut().append([Arc::clone(col)]);
                ts_mut.columns.push(Arc::new(col.to_info()));
                cop.need_extra_proj = true;
            }
        }
    }
    if prop.need_keep_order() {
        cop.keep_order = true;
        if let Some(ts_mut) = &mut ts
            && !ds.table_info.is_common_handle
        {
            let (col, is_new) = ts_mut.append_extra_handle_col(ds, ctx);
            cop.extra_handle_col = Some(col);
            cop.need_extra_proj = cop.need_extra_proj || is_new;
        }

        // Add sort items for index scan for the merge-sort operation
        // Case 1: keep order between partitions (only required for local index)
        // Case 2: keep order between range groups (see comments of PropMatchedNeedMergeSort and
        // AccessPath.GroupedRanges for details)
        // Case 3: both
        if (ds.table_info.get_partition_info().is_some() && !is.index.global)
            || candidate.match_prop_result == PropMatchedNeedMergeSort
        {
            is.by_items = prop
                .get_sort_items_for_keep_order()
                .into_iter()
                .map(|si| ByItems {
                    expr: Arc::new(Expr::Column(Column::clone(&si.col))),
                    desc: si.desc,
                })
                .collect();
        }
        if candidate.match_prop_result == PropMatchedNeedMergeSort {
            is.grouped_ranges = path.grouped_ranges.clone();
            is.group_by_col_idxs = path.group_by_col_idxs.clone();
        }
        if ds.table_info.get_partition_info().is_some()
            && let Some(ts_mut) = &mut ts
            && ctx.vars.stmt_ctx().use_dynamic_partition_prune()
        {
            if !is.index.global {
                let is_cols = std::mem::take(&mut is.columns);
                let is_schema = is.sp.schema().clone_schema();
                let (new_cols, new_schema, _) =
                    crate::core::physical_plans::add_extra_phys_tbl_id_column(
                        ctx, is_cols, is_schema,
                    );
                is.columns = new_cols;
                is.sp.set_schema(Some(new_schema));
            }
            // global index for tableScan with keepOrder also need PhysicalTblID
            let ts_cols = std::mem::take(&mut ts_mut.columns);
            let ts_schema = ts_mut.sp.schema().clone_schema();
            let (new_cols, new_schema, succ) =
                crate::core::physical_plans::add_extra_phys_tbl_id_column(ctx, ts_cols, ts_schema);
            ts_mut.columns = new_cols;
            ts_mut.sp.set_schema(Some(new_schema));
            cop.need_extra_proj = cop.need_extra_proj || succ;
        }
    }
    if let Some(ts_owned) = ts {
        cop.table_plan = Some(Arc::new(ts_owned));
    }
    if cop.need_extra_proj {
        cop.origin_schema = Some(Arc::new(ds.schema(&ctx.arena).clone_schema()));
    }
    // prop.IsSortItemEmpty() would always return true when coming to here,
    // so we can just use prop.ExpectedCnt as parameter of addPushedDownSelection.
    let final_stats = ds_stats_of(ds).scale_by_expect_cnt(prop.expected_cnt);
    is.add_pushed_down_selection(ctx, &mut cop, ds, path, final_stats)?;
    let mut task = Task::Cop(cop);
    if prop.task_tp == RootTaskType {
        task = task.convert_to_root_task(ctx)?;
    } else if matches!(task, Task::Root(_)) {
        return Ok(Task::invalid_task());
    }
    Ok(task)
}

impl PhysicalIndexScan {
    /// NeedExtraOutputCol indicates whether this index scan needs an extra physical table ID column.
    // go: PhysicalIndexScan.NeedExtraOutputCol L1 [M-CTX]
    pub fn need_extra_output_col(&self, ctx: &PlanCtx<'_>) -> bool {
        self.need_extra_output_col_with_vars(ctx.vars)
    }

    /// `NeedExtraOutputCol` taking `&SessionVars` directly (used by `tidb-executor`).
    // glue: PhysicalIndexScan.NeedExtraOutputCol for &SessionVars callers
    pub fn need_extra_output_col_with_vars(
        &self,
        vars: &tidb_sessionctx::variable::session::SessionVars,
    ) -> bool {
        if self.table.partition.is_none() {
            return false;
        }
        if self.index.global {
            return true;
        }
        if !self.by_items.is_empty() && vars.stmt_ctx().use_dynamic_partition_prune() {
            return true;
        }
        false
    }

    // go: PhysicalIndexScan.getScanRowSize L1 [M-CTX]
    pub fn get_scan_row_size(&self, ctx: &PlanCtx<'_>) -> f64 {
        let idx = &self.index;
        let idx_cols_len = idx.columns.as_deref().map_or(0, <[_]>::len);
        let mut scan_cols: Vec<Arc<Column>> = Vec::with_capacity(idx_cols_len + 1);
        // If `initSchema` has already appended the handle column in schema, just use schema columns, otherwise, add extra handle column.
        if idx_cols_len == self.schema().columns.len() {
            scan_cols.extend(self.schema().columns.iter().map(Arc::clone));
            if let Some(handle_col) = &self.pk_is_handle_col {
                scan_cols.push(Arc::clone(handle_col));
            }
        } else {
            scan_cols.extend(self.schema().columns.iter().map(Arc::clone));
        }
        let default_coll = tidb_statistics::HistColl::default();
        let coll = self.tbl_col_hists.as_deref().unwrap_or(&default_coll);
        crate::cardinality::row_size::get_index_avg_row_size(ctx.vars, coll, &scan_cols, idx.unique)
    }

    /// initSchema is used to set the schema of PhysicalIndexScan.
    // go: PhysicalIndexScan.initSchema L1 [M-CTX]
    pub fn init_schema(
        &mut self,
        ctx: &PlanCtx<'_>,
        idx_expr_cols: &[Option<Arc<Column>>],
        is_double_read: bool,
    ) {
        let idx_meta_cols = self.index.columns.as_deref().unwrap_or(&[]);
        let idx_cols_len = idx_meta_cols.len();
        let table_cols = self.table.columns.as_deref().unwrap_or(&[]);
        let mut index_cols: Vec<Arc<Column>> = Vec::with_capacity(idx_cols_len + 1);
        index_cols.extend(self.idx_cols.iter().map(Arc::clone));

        for i in self.idx_cols.len()..idx_cols_len {
            if let Some(col) = idx_expr_cols.get(i).and_then(|c| c.as_ref()) {
                index_cols.push(Arc::clone(col));
            } else {
                let tbl_col = &table_cols[idx_meta_cols[i].offset as usize];
                index_cols.push(Arc::new(Column {
                    id: tbl_col.id,
                    ret_type: Arc::new(tbl_col.field_type.clone()),
                    unique_id: ctx.vars.alloc_plan_column_id(),
                    ..Default::default()
                }));
            }
        }
        self.need_common_handle = self.table.is_common_handle;

        if self.need_common_handle {
            for c in idx_expr_cols.iter().skip(idx_cols_len).flatten() {
                index_cols.push(Arc::clone(c));
            }
        }
        let mut set_handle = index_cols.len() > idx_cols_len;
        let ds_schema = self
            .data_source_schema
            .as_ref()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        if !set_handle {
            for (i, col) in self.columns.iter().enumerate() {
                if (has_pri_key_flag(col.get_flag()) && self.table.pk_is_handle)
                    || col.id == ExtraHandleID as i64
                {
                    index_cols.push(Arc::clone(&ds_schema.columns[i]));
                    set_handle = true;
                    break;
                }
            }
        }

        let mut extra_phys_tbl_col: Option<Arc<Column>> = None;
        // If `dataSourceSchema` contains `model.ExtraPhysTblID`, we should add it into `indexScan.schema`
        for col in &ds_schema.columns {
            if col.id == ExtraPhysTblID as i64 {
                extra_phys_tbl_col = Some(Arc::new(Column::clone(col)));
                break;
            }
        }

        if is_double_read || self.index.global {
            // If it's double read case, the first index must return handle. So we should add extra handle column
            // if there isn't a handle column.
            if !set_handle && !self.table.is_common_handle {
                index_cols.push(Arc::new(Column {
                    ret_type: Arc::new(new_field_type(TypeLonglong)),
                    id: ExtraHandleID as i64,
                    unique_id: ctx.vars.alloc_plan_column_id(),
                    orig_name: ExtraHandleName.o.to_owned(),
                    ..Default::default()
                }));
            }
            // If it's global index, handle and PhysTblID columns has to be added, so that needed pids can be filtered.
            if self.index.global && extra_phys_tbl_col.is_none() {
                index_cols.push(Arc::new(Column {
                    ret_type: Arc::new(new_field_type(TypeLonglong)),
                    id: ExtraPhysTblID as i64,
                    unique_id: ctx.vars.alloc_plan_column_id(),
                    orig_name: ExtraPhysTblIDName.o.to_owned(),
                    ..Default::default()
                }));
            }
        }

        if let Some(col) = extra_phys_tbl_col {
            index_cols.push(col);
        }

        self.set_schema(new_schema(index_cols));
    }

    // go: PhysicalIndexScan.addSelectionConditionForGlobalIndex L2 (returns Err instead of Go's unguarded nil deref if phys_plan_part_info or ds.table is None)
    pub fn add_selection_condition_for_global_index(
        &self,
        ctx: &PlanCtx<'_>,
        ds: &DataSource,
        phys_plan_part_info: Option<&PhysPlanPartInfo>,
        mut conditions: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        if !self.index.global {
            return Ok(conditions);
        }
        let mut args: Vec<ExprRef> = Vec::with_capacity(ds.partition_names.len() + 1);
        for col in &self.sp.schema().columns {
            if col.id == ExtraPhysTblID as i64 {
                args.push(Arc::new(Expr::Column((**col).clone())));
                break;
            }
        }
        if args.len() != 1 {
            return Err(Error::plain(format!(
                "Can't find column {} in schema {}",
                ExtraPhysTblIDName.o,
                String::from_utf8_lossy(&self.sp.schema().to_string())
            )));
        }
        let Some(part_info) = phys_plan_part_info else {
            return Err(Error::plain(
                "addSelectionConditionForGlobalIndex: physPlanPartInfo must not be nil",
            ));
        };
        let Some(pt) = ds.table.as_deref().and_then(|t| t.get_partitioned_table()) else {
            return Err(Error::plain(format!(
                "addSelectionConditionForGlobalIndex: table {} is not partitioned",
                ds.table_info.id
            )));
        };

        // For SQL like 'select x from t partition(p0, p1) use index(idx)',
        // we will add a `Selection` like `in(t._tidb_pid, p0, p1)` into the plan.
        // For truncate/drop partitions, we should only return indexes where partitions still in public state.
        let idx_arr = crate::core::partition_prune::partition_pruning(
            ctx,
            pt,
            &part_info.pruning_conds,
            &part_info.partition_names,
            &part_info.columns,
            &part_info.column_names,
        )?;
        let mut need_not = false;
        let Some(p_info) = ds.table_info.get_partition_info() else {
            return Err(Error::plain(format!(
                "addSelectionConditionForGlobalIndex: missing PartitionInfo for table {}",
                ds.table_info.id
            )));
        };
        if idx_arr.len() == 1 && idx_arr[0] == crate::core::rule_partition_processor::FullRange {
            // Filter away partitions that may exists in Global Index,
            // but should not be seen.
            need_not = true;
            for id in p_info.ids_in_ddl_to_ignore().unwrap_or_default() {
                args.push(Arc::new(Expr::Constant(tidb_expression::new_int64_const(
                    id,
                ))));
            }
        } else if idx_arr.is_empty() {
            // Add an invalid pid as param for `IN` function
            args.push(Arc::new(Expr::Constant(tidb_expression::new_int64_const(
                -1,
            ))));
        } else {
            let ignore_set: HashSet<i64> = p_info
                .ids_in_ddl_to_ignore()
                .unwrap_or_default()
                .into_iter()
                .collect();
            let defs = p_info.definitions.as_deref().unwrap_or(&[]);
            for idx in idx_arr {
                let id = defs[idx as usize].id;
                if !ignore_set.contains(&id) {
                    args.push(Arc::new(Expr::Constant(tidb_expression::new_int64_const(
                        id,
                    ))));
                }
            }
        }
        if args.len() == 1 {
            return Ok(conditions);
        }
        let mut condition = tidb_expression::scalar_function::new_function(
            ctx.expr_ctx.as_ref(),
            tidb_expression::ast_funcs::In,
            tidb_types::field_type::new_field_type(tidb_base::mysql::TypeLonglong),
            args,
        )?;
        if need_not {
            condition = tidb_expression::scalar_function::new_function(
                ctx.expr_ctx.as_ref(),
                tidb_expression::ast_funcs::UnaryNot,
                tidb_types::field_type::new_field_type(tidb_base::mysql::TypeLonglong),
                vec![condition],
            )?;
        }
        conditions.push(condition);
        Ok(conditions)
    }

    // go: PhysicalIndexScan.addPushedDownSelection L1 [M-PLAN, M-CTX]
    pub fn add_pushed_down_selection(
        self,
        ctx: &PlanCtx<'_>,
        cop_task: &mut CopTask,
        ds: &DataSource,
        path: &AccessPath,
        final_stats: Arc<StatsInfo>,
    ) -> Result<(), Error> {
        // Add filter condition to table plan now.
        let (mut index_conds, mut table_conds) =
            (path.index_filters.clone(), path.table_filters.clone());
        (table_conds, cop_task.root_task_conds) = split_sel_conds_with_virtual_column(&table_conds);

        let pctx = ctx.push_down_ctx()?;
        let new_root_conds;
        (index_conds, new_root_conds) = push_down_exprs(&pctx, &index_conds, kv::TiKV);
        cop_task.root_task_conds.extend(new_root_conds);

        let new_root_conds;
        (table_conds, new_root_conds) = push_down_exprs(&pctx, &table_conds, kv::TiKV);
        cop_task.root_task_conds.extend(new_root_conds);

        // Add a `Selection` for `IndexScan` with global index.
        // It should pushdown to TiKV, DataSource schema doesn't contain partition id column.
        index_conds = self.add_selection_condition_for_global_index(
            ctx,
            ds,
            cop_task.phys_plan_part_info.as_deref(),
            index_conds,
        )?;

        let is_qb_offset = self.query_block_offset();
        let is_row_count = self.stats_info().expect("the scan's stats").row_count;
        let is_arc: PhysicalPlanRef = Arc::new(self);
        if !index_conds.is_empty() {
            let selectivity = if path.count_after_access > 0.0 {
                path.count_after_index / path.count_after_access
            } else {
                0.0
            };
            let count = is_row_count * selectivity;
            let stats = ds
                .table_stats
                .as_ref()
                .expect("initStats")
                .scale_by_expect_cnt(count);
            let mut index_sel = PhysicalSelection {
                conditions: index_conds.into(),
                ..Default::default()
            }
            .init(ctx, Some(stats), is_qb_offset, Vec::new());
            index_sel.set_children(vec![is_arc]);
            cop_task.index_plan = Some(Arc::new(index_sel));
        } else {
            cop_task.index_plan = Some(is_arc);
        }
        if !table_conds.is_empty() {
            cop_task.finish_index_plan()?;
            let mut table_sel = PhysicalSelection {
                conditions: table_conds.clone().into(),
                ..Default::default()
            }
            .init(ctx, Some(final_stats), is_qb_offset, Vec::new());
            if !cop_task.root_task_conds.is_empty() {
                let coll = cop_task
                    .tbl_col_hists
                    .as_deref()
                    .cloned()
                    .unwrap_or_default();
                let selectivity = match crate::cardinality::selectivity::selectivity(
                    ctx,
                    &coll,
                    &table_conds,
                    &[],
                ) {
                    Ok((s, _)) => s,
                    Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => return Err(e),
                    Err(e) => {
                        tidb_base::log_debug!(
                            "calculate selectivity failed, use selection factor",
                            "error" => &e,
                        );
                        SelectionFactor
                    }
                };
                let plan_stats = cop_task
                    .plan()
                    .expect("cop task plan")
                    .stats_info()
                    .expect("plan stats");
                table_sel.set_stats(Some(Arc::new(plan_stats.scale(selectivity))));
            }
            let table_plan = cop_task.table_plan.take().expect("tablePlan");
            table_sel.set_children(vec![table_plan]);
            cop_task.table_plan = Some(Arc::new(table_sel));
        }
        Ok(())
    }
}

/// `getOriginalPhysicalIndexScan`. The used statistics record (`usedStatsInfo`) is not carried
/// (stats.rs module doc). Returns a `Result` for the boundary of the row count under a limit.
// go: getOriginalPhysicalIndexScan L2 (Result for the boundary of AdjustRowCountForIndexScanByLimit)
fn get_original_physical_index_scan(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    path: &AccessPath,
    is_match_prop: bool,
    is_single_scan: bool,
) -> Result<PhysicalIndexScan, Error> {
    let idx = Arc::clone(
        path.index
            .as_ref()
            .expect("runtime error: invalid memory address or nil pointer dereference"),
    );
    let mut is = PhysicalIndexScan {
        table: Arc::clone(&ds.table_info),
        table_as_name: ds.table_as_name.clone(),
        db_name: ds.db_name.clone(),
        columns: ds.columns.clone(),
        index: Arc::clone(&idx),
        idx_cols: CowVec::from(path.idx_cols.clone()),
        idx_col_lens: CowVec::from(path.idx_col_lens.clone()),
        access_condition: CowVec::from(path.access_conds.clone()),
        ranges: path.ranges.clone(),
        data_source_schema: Some(ds.schema(&ctx.arena).clone_schema()),
        is_partition: ds.partition_def_idx.is_some(),
        physical_table_id: ds.physical_table_id,
        tbl_col_hists: ds.tbl_col_hists.clone(),
        pk_is_handle_col: ds.get_pk_is_handle_col(ctx),
        const_cols_by_cond: path.const_cols.clone(),
        prop: Some(Arc::new(prop.clone())),
        not_always_valid: path.part_idx_cond_not_always_valid,
        ..Default::default()
    }
    .init(ctx, ds.query_block_offset());
    let mut row_count = path.count_after_access;
    let mut idx_expr_cols = path.full_idx_cols.clone();
    idx_expr_cols.extend(ds.common_handle_cols.iter().map(|c| Some(Arc::clone(c))));
    is.init_schema(ctx, &idx_expr_cols, !is_single_scan);

    // If (1) tidb_opt_ordering_index_selectivity_threshold is enabled (not 0)
    // and (2) there exists an index whose selectivity is smaller than or equal to the threshold,
    // and (3) there is Selection on the IndexScan, we don't use the ExpectedCnt to
    // adjust the estimated row count of the IndexScan.
    let ignore_expected_cnt = ctx.vars.opt_ordering_idx_sel_thresh != 0.0
        && ds.access_path_min_selectivity <= ctx.vars.opt_ordering_idx_sel_thresh
        && (!path.index_filters.is_empty() || !path.table_filters.is_empty());

    let ds_stats = ds_stats_of(ds);
    let table_stats = ds.table_stats.as_ref().expect("initStats");
    if (is_match_prop || prop.is_sort_item_empty())
        && prop.expected_cnt < ds_stats.row_count
        && !ignore_expected_cnt
    {
        row_count = crate::cardinality::cross_estimation::adjust_row_count_for_index_scan_by_limit(
            ctx,
            ds_stats,
            table_stats,
            ds.statistic_table.as_deref().expect("initStats"),
            path,
            prop.expected_cnt,
            is_match_prop && prop.sort_items[0].desc,
        )?;
    }
    // ScaleByExpectCnt only allows to scale the row count smaller than the table total row count.
    // But for MV index, it's possible that the IndexRangeScan row count is larger than the table total row count.
    if idx.mv_index && row_count > table_stats.row_count {
        is.set_stats(Some(Arc::new(
            table_stats.scale(row_count / table_stats.row_count),
        )));
    } else {
        is.set_stats(Some(table_stats.scale_by_expect_cnt(row_count)));
    }
    if let Some(used_stats) = ctx.vars.stmt_ctx().get_used_stats_info(false)
        && let Some(used_info) = used_stats.get_used_info(is.physical_table_id)
    {
        is.used_stats_info = Some(used_info);
    }
    if prop.need_keep_order() {
        is.desc = prop.get_sort_desc_for_keep_order();
        is.keep_order = true;
    }
    Ok(is)
}

// go: isIndexColsCoveringCol L1
fn is_index_cols_covering_col(
    sctx: &dyn tidb_sessionctx::exprctx::EvalContext,
    col: &Column,
    index_cols: &[Option<Arc<Column>>],
    idx_col_lens: &[isize],
    ignore_len: bool,
) -> bool {
    for (i, index_col) in index_cols.iter().enumerate() {
        let Some(index_col) = index_col else { continue };
        if !col.equal_by_expr_and_id(sctx, index_col) {
            continue;
        }
        if ignore_len
            || idx_col_lens[i] == UnspecifiedLength
            || idx_col_lens[i] == col.ret_type.get_flen()
        {
            return true;
        }
    }
    false
}

// go: indexCoveringColumn L1 [M-CTX]
fn index_covering_column(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    column: &Column,
    index_columns: &[Option<Arc<Column>>],
    idx_col_lens: &[isize],
    ignore_len: bool,
) -> bool {
    if ds.table_info.pk_is_handle && has_pri_key_flag(column.ret_type.get_flag()) {
        return true;
    }
    if column.id == ExtraHandleID as i64 || column.id == ExtraPhysTblID as i64 {
        return true;
    }
    let eval_ctx = ctx.eval_ctx();
    let covered_by_plain_index =
        is_index_cols_covering_col(&*eval_ctx, column, index_columns, idx_col_lens, ignore_len);
    let common: Vec<Option<Arc<Column>>> = ds
        .common_handle_cols
        .iter()
        .map(|c| Some(Arc::clone(c)))
        .collect();
    let covered_by_clustered_index = is_index_cols_covering_col(
        &*eval_ctx,
        column,
        &common,
        &ds.common_handle_lens,
        ignore_len,
    );
    if !covered_by_plain_index && !covered_by_clustered_index {
        return false;
    }
    let tp = &column.ret_type;
    let is_clustered_new_collation_idx = tidb_types::collate::new_collation_enabled()
        && tp.eval_type() == tidb_parser::types::ETString
        && !has_binary_flag(tp.get_flag());
    if !covered_by_plain_index
        && covered_by_clustered_index
        && is_clustered_new_collation_idx
        && ds.table_info.common_handle_version == 0
    {
        return false;
    }
    true
}

// go: isIndexCoveringColumns L1
pub(crate) fn is_index_covering_columns(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    columns: &[Arc<Column>],
    index_columns: &[Option<Arc<Column>>],
    idx_col_lens: &[isize],
) -> bool {
    for col in columns {
        if !index_covering_column(ds, ctx, col, index_columns, idx_col_lens, false) {
            return false;
        }
    }
    true
}

// go: isIndexCoveringCondition L1
pub(crate) fn is_index_covering_condition(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    condition: &Expr,
    index_columns: &[Option<Arc<Column>>],
    idx_col_lens: &[isize],
) -> bool {
    match condition {
        Expr::Column(v) => index_covering_column(ds, ctx, v, index_columns, idx_col_lens, false),
        Expr::ScalarFunction(v) => {
            // Even if the index only contains prefix `col`, the index can cover `col is null`.
            if v.func_name.l == tidb_expression::scalar_function::ast_func::IsNull
                && let Expr::Column(col) = &*v.get_args()[0]
            {
                return index_covering_column(ds, ctx, col, index_columns, idx_col_lens, true);
            }
            for arg in v.get_args() {
                if !is_index_covering_condition(ds, ctx, arg, index_columns, idx_col_lens) {
                    return false;
                }
            }
            true
        }
        _ => true,
    }
}

// go: splitIndexFilterConditions L1
pub(crate) fn split_index_filter_conditions(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    conditions: &[ExprRef],
    index_columns: &[Option<Arc<Column>>],
    idx_col_lens: &[isize],
) -> (Vec<ExprRef>, Vec<ExprRef>) {
    let mut index_conditions = Vec::new();
    let mut table_conditions = Vec::new();
    for cond in conditions {
        let covered = if ctx.vars.opt_prefix_index_single_scan {
            is_index_covering_condition(ds, ctx, cond, index_columns, idx_col_lens)
        } else {
            is_index_covering_columns(
                ds,
                ctx,
                &tidb_expression::util::extract_columns(cond),
                index_columns,
                idx_col_lens,
            )
        };
        if covered {
            index_conditions.push(Arc::clone(cond));
        } else {
            table_conditions.push(Arc::clone(cond));
        }
    }
    (index_conditions, table_conditions)
}

/// `isSingleScan` (`DataSource.IsSingleScan`).
// go: isSingleScan L1 [M-CTX]
pub fn is_single_scan(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    index_columns: &[Option<Arc<Column>>],
    idx_col_lens: &[isize],
) -> bool {
    // Go's `ds.ColsRequiringFullLen == nil` (not set by column pruning) is the flag
    // `cols_requiring_full_len_set`.
    if !ctx.vars.opt_prefix_index_single_scan || !ds.cols_requiring_full_len_set {
        // ds.ColsRequiringFullLen is set at (*DataSource).PruneColumns. In some cases we don't reach (*DataSource).PruneColumns
        // and ds.ColsRequiringFullLen is nil, so we fall back to ds.isIndexCoveringColumns(ds.schema.Columns, indexColumns, idxColLens).
        return is_index_covering_columns(
            ds,
            ctx,
            &ds.schema(&ctx.arena).columns,
            index_columns,
            idx_col_lens,
        );
    }
    if !is_index_covering_columns(
        ds,
        ctx,
        &ds.cols_requiring_full_len,
        index_columns,
        idx_col_lens,
    ) {
        return false;
    }
    for cond in &ds.all_conds {
        if !is_index_covering_condition(ds, ctx, cond, index_columns, idx_col_lens) {
            return false;
        }
    }
    true
}

/// SplitSelCondsWithVirtualColumn filter the select conditions which contain virtual column
// go: SplitSelCondsWithVirtualColumn L1
pub fn split_sel_conds_with_virtual_column(conds: &[ExprRef]) -> (Vec<ExprRef>, Vec<ExprRef>) {
    let mut without_virt = Vec::new();
    let mut with_virt = Vec::new();
    for i in 0..conds.len() {
        if tidb_expression::util::contain_virtual_column(&conds[i..i + 1]) {
            with_virt.push(Arc::clone(&conds[i]));
        } else {
            without_virt.push(Arc::clone(&conds[i]));
        }
    }
    (without_virt, with_virt)
}

// go-exception: EXC.B3 GetPhysicalScan4LogicalTableScan (LogicalTableScan is built only by the old cascades planner, exception B3)

// go: isPointGetPath L1 [M-CTX]
fn is_point_get_path(ds: &DataSource, ctx: &PlanCtx<'_>, path: &AccessPath) -> bool {
    let _ = ds;
    if path.ranges.is_empty() {
        return false;
    }
    if !path.is_int_handle_path {
        let Some(index) = &path.index else {
            return false;
        };
        if !index.unique || index.has_prefix_index() {
            return false;
        }
        let idx_cols_len = index.columns.as_deref().map_or(0, <[_]>::len);
        for ran in &path.ranges {
            if ran.low_val.len() != idx_cols_len {
                return false;
            }
        }
    }
    let tc = ctx.vars.stmt_ctx().type_ctx();
    for ran in &path.ranges {
        if !ran.is_point_non_nullable(&tc) {
            return false;
        }
    }
    true
}

// go: convertToSampleTable L1
fn convert_to_sample_table(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    candidate: &CandidatePath,
    _opt: &PhysicalOptimizeOp,
) -> Result<Task, Error> {
    if prop.task_tp == CopMultiReadTaskType {
        return Ok(Task::invalid_task());
    }
    if !prop.is_sort_item_empty() && !candidate.match_prop_result.matched() {
        return Ok(Task::invalid_task());
    }
    if candidate.match_prop_result.matched() {
        // Disable keep order property for sample table path.
        return Ok(Task::invalid_task());
    }
    let mut p = crate::core::physical_plans::PhysicalTableSample {
        table_sample_info: ds.sample_info.clone(),
        table_info: Some(Arc::clone(&ds.table_info)),
        physical_table_id: ds.physical_table_id,
        desc: candidate.match_prop_result.matched() && prop.sort_items[0].desc,
        ..Default::default()
    }
    .init(ctx, ds.query_block_offset());
    p.set_schema(ds.schema(&ctx.arena).clone_schema());
    let mut rt = RootTask::default();
    rt.set_plan(Arc::new(p));
    Ok(Task::Root(rt))
}

// go: validateTableSamplePlan L2 (Go's err argument is the caller's error, returned first by `?`)
fn validate_table_sample_plan(ds: &DataSource, t: &Task) -> Result<(), Error> {
    if ds.sample_info.is_some()
        && !t.invalid()
        && t.plan()
            .is_none_or(|p| p.kind() != crate::base::PhysicalKind::TableSample)
    {
        return Err(tidb_expression::errors::ErrInvalidTableSample
            .gen_with_stack_by_args(tidb_base::go_args!["plan not supported"]));
    }
    Ok(())
}

/// convertToTableScan converts the DataSource to table scan. TiFlash table scans (the MPP
/// task, the batch cop of TiFlash) belong to `DEF.MPP`: a boundary.
// go: convertToTableScan L2 (TiFlash and MPP table scans are a boundary of DEF.MPP)
fn convert_to_table_scan(
    ds: &mut DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    candidate: &CandidatePath,
    _opt: &PhysicalOptimizeOp,
) -> Result<Task, Error> {
    // It will be handled in convertToIndexScan.
    if prop.task_tp == CopMultiReadTaskType {
        return Ok(Task::invalid_task());
    }
    if !prop.is_sort_item_empty() && !candidate.match_prop_result.matched() {
        return Ok(Task::invalid_task());
    }
    // If we need to keep order for the index scan, we should forbid the non-keep-order index scan when we try to generate the path.
    if prop.is_sort_item_empty() && candidate.path.force_keep_order {
        return Ok(Task::invalid_task());
    }
    // If we don't need to keep order for the index scan, we should forbid the non-keep-order index scan when we try to generate the path.
    if !prop.is_sort_item_empty() && candidate.path.force_no_keep_order {
        return Ok(Task::invalid_task());
    }
    let (mut ts, _) = get_original_physical_table_scan(
        ds,
        ctx,
        prop,
        &candidate.path,
        candidate.match_prop_result.matched(),
    )?;
    if ts.keep_order && ts.store_type == kv::TiFlash && (ts.desc || ctx.vars.tiflash_fast_scan) {
        // TiFlash fast mode(https://github.com/pingcap/tidb/pull/35851) does not keep order in TableScan
        return Ok(Task::invalid_task());
    }

    // In disaggregated tiflash mode, only MPP is allowed, cop and batchCop is deprecated.
    // So if prop.TaskTp is RootTaskType, have to use mppTask then convert to rootTask.
    let is_tiflash_path = ts.store_type == kv::TiFlash;
    if prop.task_tp == MppTaskType || is_tiflash_path {
        // glue: blocked-by:DEF.MPP (TiFlash table scans: the MPP task and the TiFlash cop / batch cop reads)
        return Err(blocked("DEF.MPP", "a TiFlash table scan (MPP / batch cop)"));
    }
    let mut cop_task = CopTask {
        index_plan_finished: true,
        tbl_col_hists: ds.tbl_col_hists.clone(),
        ..Default::default()
    };
    let pruning_conds = push_down_not_conds(ctx, &mut ds.all_conds);
    let part_info = Arc::new(PhysPlanPartInfo {
        pruning_conds,
        partition_names: ds.partition_names.clone(),
        columns: ds.tbl_cols.clone(),
        column_names: ds.part_column_names(&ctx.arena),
    });
    cop_task.phys_plan_part_info = Some(Arc::clone(&part_info));
    ts.plan_part_info = Some(part_info);
    if candidate.match_prop_result.matched() {
        cop_task.keep_order = true;
        if ds.table_info.get_partition_info().is_some() && ts.store_type == tidb_base::kv::TiFlash {
            // TableScan on partition table on TiFlash can't keep order.
            return Ok(Task::invalid_task());
        }
        if ds.table_info.get_partition_info().is_some()
            || candidate.match_prop_result == PropMatchedNeedMergeSort
        {
            // Add sort items for table scan for merge-sort operation between partitions.
            ts.by_items = prop
                .sort_items
                .iter()
                .map(|si| ByItems {
                    expr: Arc::new(Expr::Column(Column::clone(&si.col))),
                    desc: si.desc,
                })
                .collect();
        }
        if candidate.match_prop_result == PropMatchedNeedMergeSort {
            ts.grouped_ranges = candidate.path.grouped_ranges.clone();
            ts.group_by_col_idxs = candidate.path.group_by_col_idxs.clone();
        }
    }
    let stats = ds_stats_of(ds).scale_by_expect_cnt(prop.expected_cnt);
    add_pushed_down_selection(ts, ctx, &mut cop_task, stats)?;
    if prop.is_flash_prop() && !cop_task.root_task_conds.is_empty() {
        return Ok(Task::invalid_task());
    }
    let task = Task::Cop(cop_task);
    if prop.task_tp == RootTaskType {
        return task.convert_to_root_task(ctx);
    }
    Ok(task)
}

/// `ds.StatsInfo()`.
// glue: Go reads ds.StatsInfo() directly (set by DeriveStats)
fn ds_stats_of(ds: &DataSource) -> &Arc<StatsInfo> {
    ds.base
        .plan
        .stats_info()
        .expect("DeriveStats sets the DataSource's stats")
}

/// `convertToPointGet`.
// go: convertToPointGet L1 [M-CTX]
fn convert_to_point_get(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    candidate: &CandidatePath,
) -> Result<Task, Error> {
    if !prop.is_sort_item_empty() && !candidate.match_prop_result.matched() {
        return Ok(Task::invalid_task());
    }
    if prop.task_tp == CopMultiReadTaskType && candidate.path.is_single_scan
        || prop.task_tp == CopSingleReadTaskType && !candidate.path.is_single_scan
    {
        return Ok(Task::invalid_task());
    }

    if tidb_infoschema::metadef::is_mem_db(&ds.db_name.l) {
        return Ok(Task::invalid_task());
    }

    let access_cnt = candidate.path.count_after_access.min(1.0);
    let table_stats = ds.table_stats.as_ref().expect("initStats");
    let mut point_get_plan = PointGetPlan {
        access_conditions: CowVec::from(candidate.path.access_conds.clone()),
        schema: ds.schema(&ctx.arena).clone_schema(),
        db_name: ds.db_name.l.clone(),
        tbl_info: Arc::clone(&ds.table_info),
        output_names: ds.output_names(&ctx.arena).clone(),
        lock_wait_time: ctx.vars.lock_wait_timeout,
        columns: ds.columns.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        Some(table_stats.scale_by_expect_cnt(access_cnt)),
        ds.query_block_offset(),
    );
    if let Some(idx) = ds.partition_def_idx {
        point_get_plan.partition_idx = Some(idx as isize);
    }
    point_get_plan.partition_names = ds.partition_names.clone();
    let mut sel_conds: Option<Vec<ExprRef>> = None;
    if candidate.path.is_int_handle_path {
        point_get_plan.handle = Some(Handle::Int(IntHandle(
            candidate.path.ranges[0].low_val[0].get_int64(),
        )));
        let handle_col = Arc::clone(
            ds.handle_cols
                .as_ref()
                .and_then(|h| h.get_col(0))
                .expect("the int handle column"),
        );
        point_get_plan.unsigned_handle = has_unsigned_flag(handle_col.ret_type.get_flag());
        point_get_plan.access_cols = ds.tbl_cols.clone();
        let mut found = false;
        for c in &ds.columns {
            if c.id == handle_col.id {
                point_get_plan.handle_col_offset = c.offset as usize;
                found = true;
                break;
            }
        }
        if !found {
            return Ok(Task::invalid_task());
        }
        // Add filter condition to table plan now.
        if !candidate.path.table_filters.is_empty() {
            sel_conds = Some(candidate.path.table_filters.clone());
        }
    } else {
        point_get_plan.index_info = candidate.path.index.clone();
        point_get_plan.idx_cols = CowVec::from(candidate.path.idx_cols.clone());
        point_get_plan.idx_col_lens = CowVec::from(candidate.path.idx_col_lens.clone());
        point_get_plan.index_values = candidate.path.ranges[0].low_val.clone();
        if candidate.path.is_single_scan {
            point_get_plan.access_cols = CowVec::from(candidate.path.idx_cols.clone());
        } else {
            point_get_plan.access_cols = ds.tbl_cols.clone();
        }
        // Add index condition to table plan now.
        if candidate.path.index_filters.len() + candidate.path.table_filters.len() > 0 {
            let mut conds = candidate.path.index_filters.clone();
            conds.extend(candidate.path.table_filters.iter().map(Arc::clone));
            sel_conds = Some(conds);
        }
    }
    let point_get: PhysicalPlanRef = Arc::new(point_get_plan);
    let mut r_tsk = RootTask::default();
    match sel_conds {
        None => r_tsk.set_plan(point_get),
        Some(conditions) => {
            let mut sel = PhysicalSelection {
                conditions: conditions.into(),
                ..Default::default()
            }
            .init(
                ctx,
                Some(ds_stats_of(ds).scale_by_expect_cnt(prop.expected_cnt)),
                ds.query_block_offset(),
                Vec::new(),
            );
            sel.set_children(vec![point_get]);
            r_tsk.set_plan(Arc::new(sel));
        }
    }
    Ok(Task::Root(r_tsk))
}

/// `convertToBatchPointGet`.
// go: convertToBatchPointGet L1 [M-CTX]
fn convert_to_batch_point_get(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    candidate: &CandidatePath,
) -> Task {
    // For batch point get, we don't try to satisfy the sort property with an extra merge sort,
    // so only PropMatched is allowed.
    if !prop.is_sort_item_empty() && candidate.match_prop_result != PropMatched {
        return Task::invalid_task();
    }
    if prop.task_tp == CopMultiReadTaskType && candidate.path.is_single_scan
        || prop.task_tp == CopSingleReadTaskType && !candidate.path.is_single_scan
    {
        return Task::invalid_task();
    }

    let access_cnt = candidate
        .path
        .count_after_access
        .min(candidate.path.ranges.len() as f64);
    let table_stats = ds.table_stats.as_ref().expect("initStats");
    let mut batch_point_get_plan = BatchPointGetPlan {
        db_name: ds.db_name.l.clone(),
        access_conditions: CowVec::from(candidate.path.access_conds.clone()),
        tbl_info: Arc::clone(&ds.table_info),
        keep_order: !prop.is_sort_item_empty(),
        columns: ds.columns.clone(),
        partition_names: ds.partition_names.clone(),
        ..Default::default()
    };
    if let Some(idx) = ds.partition_def_idx {
        batch_point_get_plan.single_partition = true;
        batch_point_get_plan.partition_idxs = vec![idx as isize];
    }
    if batch_point_get_plan.keep_order {
        batch_point_get_plan.desc = prop.sort_items[0].desc;
    }
    // Go calls Init on the plan before it puts a Selection on top, or at the end: once,
    // with the same arguments either way.
    let mut sel_conds: Option<Vec<ExprRef>> = None;
    if candidate.path.is_int_handle_path {
        for ran in &candidate.path.ranges {
            batch_point_get_plan
                .handles
                .push(Handle::Int(IntHandle(ran.low_val[0].get_int64())));
        }
        batch_point_get_plan.access_cols = ds.tbl_cols.clone();
        let handle_col_id = ds
            .handle_cols
            .as_ref()
            .and_then(|h| h.get_col(0))
            .expect("the int handle column")
            .id;
        let mut found = false;
        for c in &ds.columns {
            if c.id == handle_col_id {
                batch_point_get_plan.handle_col_offset = c.offset as usize;
                found = true;
                break;
            }
        }
        if !found {
            return Task::invalid_task();
        }

        // Add filter condition to table plan now.
        if !candidate.path.table_filters.is_empty() {
            sel_conds = Some(candidate.path.table_filters.clone());
        }
    } else {
        batch_point_get_plan.index_info = candidate.path.index.clone();
        batch_point_get_plan.idx_cols = CowVec::from(candidate.path.idx_cols.clone());
        batch_point_get_plan.idx_col_lens = CowVec::from(candidate.path.idx_col_lens.clone());
        for ran in &candidate.path.ranges {
            batch_point_get_plan.index_values.push(ran.low_val.clone());
        }
        if !prop.is_sort_item_empty() {
            batch_point_get_plan.keep_order = true;
            batch_point_get_plan.desc = prop.sort_items[0].desc;
        }
        if candidate.path.is_single_scan {
            batch_point_get_plan.access_cols = CowVec::from(candidate.path.idx_cols.clone());
        } else {
            batch_point_get_plan.access_cols = ds.tbl_cols.clone();
        }
        // Add index condition to table plan now.
        if candidate.path.index_filters.len() + candidate.path.table_filters.len() > 0 {
            let mut conds = candidate.path.index_filters.clone();
            conds.extend(candidate.path.table_filters.iter().map(Arc::clone));
            sel_conds = Some(conds);
        }
    }
    let batch_point_get: PhysicalPlanRef = Arc::new(batch_point_get_plan.init(
        ctx,
        Some(table_stats.scale_by_expect_cnt(access_cnt)),
        ds.schema(&ctx.arena).clone_schema(),
        ds.output_names(&ctx.arena).clone(),
        ds.query_block_offset(),
    ));
    let mut r_tsk = RootTask::default();
    match sel_conds {
        None => r_tsk.set_plan(batch_point_get),
        Some(conditions) => {
            let mut sel = PhysicalSelection {
                conditions: conditions.into(),
                ..Default::default()
            }
            .init(
                ctx,
                Some(ds_stats_of(ds).scale_by_expect_cnt(prop.expected_cnt)),
                ds.query_block_offset(),
                Vec::new(),
            );
            sel.set_children(vec![batch_point_get]);
            r_tsk.set_plan(Arc::new(sel));
        }
    }
    Task::Root(r_tsk)
}

impl PhysicalTableScan {
    // go: PhysicalTableScan.getScanRowSize L1 [M-CTX]
    pub fn get_scan_row_size(&self, ctx: &PlanCtx<'_>) -> f64 {
        let coll = self.tbl_col_hists.as_deref().cloned().unwrap_or_default();
        if self.store_type == kv::TiKV {
            return crate::cardinality::row_size::get_table_avg_row_size(
                ctx.vars,
                &coll,
                &self.tbl_cols,
                self.store_type,
                true,
            );
        }
        // If `ts.handleCol` is nil, then the schema of tableScan doesn't have handle column.
        // This logic can be ensured in column pruning.
        crate::cardinality::row_size::get_table_avg_row_size(
            ctx.vars,
            &coll,
            &self.schema().columns,
            self.store_type,
            self.handle_cols.is_some(),
        )
    }
}

/// `addPushedDownSelection`: the table scan (Go's receiver) goes into the cop task, under a
/// selection of the conditions that can be pushed down.
// go: PhysicalTableScan.addPushedDownSelection L1 [M-PLAN, M-CTX]
pub(crate) fn add_pushed_down_selection(
    mut ts: PhysicalTableScan,
    ctx: &PlanCtx<'_>,
    cop_task: &mut CopTask,
    stats: Arc<StatsInfo>,
) -> Result<(), Error> {
    let (new_filter, root_conds) = split_sel_conds_with_virtual_column(&ts.filter_condition);
    cop_task.root_task_conds = root_conds;
    let (pushed_filter, new_root_conds) =
        push_down_exprs(&ctx.push_down_ctx()?, &new_filter, ts.store_type);
    ts.filter_condition = pushed_filter.into();
    cop_task.root_task_conds.extend(new_root_conds);

    // Add filter condition to table plan now.
    if !ts.filter_condition.is_empty() {
        let conditions = ts.filter_condition.clone();
        let mut sel = PhysicalSelection {
            conditions: conditions.clone(),
            ..Default::default()
        }
        .init(ctx, Some(stats), ts.query_block_offset(), Vec::new());
        if !cop_task.root_task_conds.is_empty() {
            let coll = cop_task
                .tbl_col_hists
                .as_deref()
                .cloned()
                .unwrap_or_default();
            let selectivity =
                match crate::cardinality::selectivity::selectivity(ctx, &coll, &conditions, &[]) {
                    Ok((s, _)) => s,
                    Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => return Err(e),
                    Err(e) => {
                        tidb_base::log_debug!(
                            "calculate selectivity failed, use selection factor",
                            "error" => &e,
                        );
                        SelectionFactor
                    }
                };
            let ts_stats = ts.stats_info().expect("the scan's stats");
            sel.set_stats(Some(Arc::new(ts_stats.scale(selectivity))));
        }
        sel.set_children(vec![Arc::new(ts)]);
        cop_task.table_plan = Some(Arc::new(sel));
    } else {
        cop_task.table_plan = Some(Arc::new(ts));
    }
    Ok(())
}

/// `getOriginalPhysicalTableScan`. The used statistics record (`usedStatsInfo`) is not
/// carried (stats.rs module doc); the vector property stops in `matchProperty`. Returns a
/// `Result` for the boundary of the row count under a limit.
// go: getOriginalPhysicalTableScan L2 (Result for the boundary of AdjustRowCountForTableScanByLimit)
fn get_original_physical_table_scan(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    path: &AccessPath,
    is_match_prop: bool,
) -> Result<(PhysicalTableScan, f64), Error> {
    let mut ts = PhysicalTableScan {
        table: Arc::clone(&ds.table_info),
        columns: ds.columns.clone(),
        table_as_name: ds.table_as_name.clone(),
        db_name: ds.db_name.clone(),
        is_partition: ds.partition_def_idx.is_some(),
        physical_table_id: ds.physical_table_id,
        ranges: path.ranges.clone(),
        access_condition: CowVec::from(path.access_conds.clone()),
        store_type: path.store_type,
        handle_cols: ds.handle_cols.clone(),
        tbl_cols: ds.tbl_cols.clone(),
        tbl_col_hists: ds.tbl_col_hists.clone(),
        const_cols_by_cond: path.const_cols.clone(),
        prop: Some(Arc::new(prop.clone())),
        filter_condition: path.table_filters.clone().into(),
        ..Default::default()
    }
    .init(ctx, ds.query_block_offset());
    ts.set_schema(ds.schema(&ctx.arena).clone_schema());
    let mut row_count = path.count_after_access;
    let ds_stats = ds_stats_of(ds);
    let table_stats = ds.table_stats.as_ref().expect("initStats");
    // Add an arbitrary tolerance factor to account for comparison with floating point
    if (prop.expected_cnt + ToleranceFactor) < ds_stats.row_count {
        row_count = crate::cardinality::cross_estimation::adjust_row_count_for_table_scan_by_limit(
            ctx,
            ds_stats,
            table_stats,
            ds.statistic_table.as_deref().expect("initStats"),
            path,
            prop.expected_cnt,
            is_match_prop && prop.sort_items[0].desc,
        )?;
    }
    // We need NDV of columns since it may be used in cost estimation of join. Precisely speaking,
    // we should track NDV of each histogram bucket, and sum up the NDV of buckets we actually need
    // to scan, but this would only help improve accuracy of NDV for one column, for other columns,
    // we still need to assume values are uniformly distributed. For simplicity, we use uniform-assumption
    // for all columns now, as we do in `deriveStatsByFilter`.
    ts.set_stats(Some(table_stats.scale_by_expect_cnt(row_count)));
    if let Some(used_stats) = ctx.vars.stmt_ctx().get_used_stats_info(false)
        && let Some(used_info) = used_stats.get_used_info(ts.physical_table_id)
    {
        ts.used_stats_info = Some(used_info);
    }
    if is_match_prop && prop.vector_prop.vector_helper.is_none() {
        ts.desc = prop.sort_items[0].desc;
        ts.keep_order = true;
    }
    Ok((ts, row_count))
}

// go: appendCandidate L1 [M-CTX]
fn append_candidate<LP: LogicalPlan + ?Sized>(
    ctx: &PlanCtx<'_>,
    lp: &LP,
    task: Option<&Task>,
    prop: &PhysicalProperty,
    opt: &PhysicalOptimizeOp,
) {
    let Some(task) = task else { return };
    if task.invalid() {
        return;
    }
    append_candidate4_physical_optimize_op(ctx, opt, lp, task.plan(), prop);
}

/// PushDownNot here can convert condition 'not (a != 1)' to 'a = 1'. When we build range from
/// conds, the condition like 'not (a != 1)' would not be handled so we need to convert it to
/// 'a = 1', which can be handled when building range. Go writes the result into the given
/// slice (here `ds.AllConds`, through its shared backing array) and returns it.
// go: pushDownNot L1 [M-CTX]
fn push_down_not_conds(ctx: &PlanCtx<'_>, conds: &mut [ExprRef]) -> Vec<ExprRef> {
    for cond in conds.iter_mut() {
        *cond = tidb_expression::util::push_down_not(&*ctx.expr_ctx, cond)
            .expect("runtime error: invalid memory address or nil pointer dereference");
    }
    conds.to_vec()
}

/// `findBestTask4LogicalCTE` converts a `LogicalCTE` to a `PhysicalCTE` task.
// go: findBestTask4LogicalCTE L2 (MPP CTE reader receiver is blocked-by:DEF.MPP)
pub fn find_best_task4_logical_cte(
    p: &mut crate::logicalop::LogicalCTE,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    memo: &mut TaskMap,
    prop: &PhysicalProperty,
    counter: &mut PlanCounterTp,
    pop: &PhysicalOptimizeOp,
) -> Result<(Task, i64), Error> {
    if !p.children().is_empty() {
        return crate::logicalop::base_logical_plan::find_best_task(
            p, ctx, this, memo, prop, counter, pop,
        );
    }
    if !prop.is_sort_item_empty() && !prop.can_add_enforcer {
        return Ok((Task::invalid_task(), 1));
    }
    let (seed_plan, recur_plan) = {
        let cte = p.cte.lock();
        (
            cte.seed_part_physical_plan.clone(),
            cte.recursive_part_physical_plan.clone(),
        )
    };
    let mut pcte = crate::core::physical_plans::PhysicalCTE {
        sp: Default::default(),
        seed_plan,
        recur_plan,
        cte: Arc::clone(&p.cte),
        cte_as_name: p.cte_as_name.clone(),
        cte_name: p.cte_name.clone(),
    }
    .init(ctx, p.base.plan.stats_info().cloned());
    pcte.set_schema(p.schema(&ctx.arena).clone_schema());

    if prop.is_flash_prop() && prop.cte_producer_status == crate::property::AllCTECanMpp {
        unreachable!(
            "AllCTECanMpp is only set by LogicalSequence, rejected at try_to_build_sequence"
        );
    }
    let mut rt = RootTask::default();
    rt.set_plan(Arc::new(pcte));
    rt.set_empty(false);
    let mut t = Task::Root(rt);
    if prop.can_add_enforcer {
        t = crate::core::plan::enforce_property(prop, t, ctx)?;
    }
    Ok((t, 1))
}

/// `findBestTask4LogicalCTETable` converts a `LogicalCTETable` to a `PhysicalCTETable` root task.
// go: findBestTask4LogicalCTETable L1
pub fn find_best_task4_logical_cte_table(
    p: &crate::logicalop::LogicalCTETable,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Task, i64), Error> {
    if !prop.is_sort_item_empty() {
        return Ok((Task::invalid_task(), 0));
    }
    let mut pcte_table = crate::core::physical_plans::PhysicalCTETable {
        sp: Default::default(),
        id_for_storage: p.id_for_storage,
    }
    .init(ctx, p.base.plan.stats_info().cloned());
    pcte_table.set_schema(p.schema(&ctx.arena).clone_schema());
    let mut rt = RootTask::default();
    rt.set_plan(Arc::new(pcte_table));
    Ok((Task::Root(rt), 1))
}
