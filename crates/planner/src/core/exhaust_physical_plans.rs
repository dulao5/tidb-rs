//! go-file: pkg/planner/core/exhaust_physical_plans.go
//!
//! `exhaustPhysicalPlans` of the logical operators of the first vertical slice (Selection,
//! Projection, Limit, TopN, Sort): the physical candidates of an operator for a required
//! property, each with the properties it requires from its child. The join, aggregation,
//! window, apply, union, lock, CTE, sequence and max-one-row parts of the file are outside
//! the slice and not ported yet.
//!
//! - Go's `exhaustPhysicalPlans4LogicalXxx(lp base.LogicalPlan, ...)` type-asserts `lp`;
//!   here the operator's `ExhaustPhysicalPlans` passes itself, detached from the arena
//!   (N1 §4), so the type assertion is gone (`M-IFACE`). Its children are read from the
//!   arena (`ctx.arena`).
//! - The candidates are new physical operators in `Arc`s, owned only by the returned
//!   `Vec` (`Attach2Task` changes them in place). Go's nil slice is an empty `Vec`.
//! - Go's candidates share the logical operator's expression slices and schema object
//!   (`Exprs: p.Exprs`, `proj.SetSchema(p.Schema())`); here the expression `Arc`s are
//!   shared and the schema is copied (spec §5, schema sharing).
//! - The push-down checks read the push-down context, which is a boundary until the
//!   planning context has a store client (D09.13): an `Err` is that boundary stub.
//! - `Offset + Count` wraps like Go's `uint64` addition.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::math;
use tidb_base::kv;
use tidb_expr_pushdown::infer_pushdown::can_exprs_push_down;
use tidb_expression::Expr;
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, new_agg_func_desc};
use tidb_expression::ast_funcs as ast;
use tidb_expression::builtin_vec::extract_vector_helper;
use tidb_expression::util::{contain_virtual_column, projection_benefits_from_pushed_down};

use crate::arena::{PlanArena, PlanId};
use crate::base::{LogicalKind, LogicalPlan, PhysicalPlan};
use crate::core::find_best_task::{
    get_prop_by_order_by_items, get_prop_by_order_by_items_contain_scalar_func,
};
use crate::core::physical_plans::{
    AggMppRunMode, BasePhysicalAgg, NominalSort, PhysicalHashAgg, PhysicalLimit,
    PhysicalProjection, PhysicalSelection, PhysicalSort, PhysicalTopN, new_physical_hash_agg,
};
use crate::core::task::check_agg_can_push_cop;
use crate::hint::hint::{PreferMPP1PhaseAgg, PreferMPP2PhaseAgg, PreferStreamAgg};
use crate::logicalop::logical_plans_misc::can_push_to_cop_impl;
use crate::logicalop::{
    DataSource, LogicalAggregation, LogicalLimit, LogicalProjection, LogicalSelection, LogicalSort,
    LogicalTopN,
};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::{
    AnyType, BroadcastType, CopMultiReadTaskType, CopSingleReadTaskType, HashType,
    MPPPartitionColumn, MppTaskType, PartialOrderInfo, PhysicalProperty, RootTaskType, SortItem,
    StatsInfo, TaskType, sort_items_from_cols,
};
use crate::util::ByItems;

/// The logical operator's stats, which Go dereferences without a check (derived before the
/// physical optimization).
// glue: Go's nil pointer dereference
fn stats_of(p: &dyn LogicalPlan) -> &Arc<StatsInfo> {
    p.base()
        .plan
        .stats_info()
        .expect("runtime error: invalid memory address or nil pointer dereference")
}

/// `exhaustPhysicalPlans4LogicalProjection`.
// go: exhaustPhysicalPlans4LogicalProjection L1 [M-IFACE, M-CTX]
pub fn exhaust_physical_plans4_logical_projection(
    p: &mut LogicalProjection,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    let Some(new_prop) = p.try_to_get_child_prop(ctx, prop) else {
        return Ok((Vec::new(), true));
    };
    let new_prop_task_tp = new_prop.task_tp;
    let mut new_props = vec![new_prop];
    // generate a mpp task candidate if mpp mode is allowed
    // (Go builds the push-down context here; it is built where it is first read, see the
    // module doc.)
    if new_prop_task_tp != MppTaskType
        && ctx.vars.is_mpp_allowed()
        && p.can_push_to_cop(ctx, kv::TiFlash)
        && can_exprs_push_down(&ctx.push_down_ctx()?, &p.exprs, kv::TiFlash)
    {
        let mut mpp_prop = new_props[0].clone_essential_fields();
        mpp_prop.task_tp = MppTaskType;
        new_props.push(mpp_prop);
    }
    if new_prop_task_tp != CopSingleReadTaskType
        && ctx.vars.allow_projection_push_down
        && p.can_push_to_cop(ctx, kv::TiKV)
        && can_exprs_push_down(&ctx.push_down_ctx()?, &p.exprs, kv::TiKV)
        && !contain_virtual_column(&p.exprs)
        && projection_benefits_from_pushed_down(
            &p.exprs,
            ctx.arena.get(p.children()[0]).schema(&ctx.arena).len(),
        )
    {
        let mut cop_prop = new_props[0].clone_essential_fields();
        cop_prop.task_tp = CopSingleReadTaskType;
        new_props.push(cop_prop);
    }

    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(new_props.len());
    for new_prop in new_props {
        let mut proj = PhysicalProjection {
            exprs: p.exprs.clone(),
            calculate_no_delay: p.calculate_no_delay,
            ..Default::default()
        }
        .init(
            ctx,
            Some(stats_of(p).scale_by_expect_cnt(prop.expected_cnt)),
            p.query_block_offset(),
            vec![Some(Arc::new(new_prop))],
        );
        proj.set_schema(p.schema(&ctx.arena).clone_schema());
        ret.push(Arc::new(proj));
    }
    Ok((ret, true))
}

/// `pushLimitOrTopNForcibly`: whether the Limit / TopN must be pushed to TiKV (the
/// `LIMIT_TO_COP` hint, or a small enough limit). An inapplicable hint is reset with a
/// warning.
// go: pushLimitOrTopNForcibly L1 [M-IFACE, M-CTX]
fn push_limit_or_top_n_forcibly(
    p: &mut dyn LogicalPlan,
    ctx: &PlanCtx<'_>,
    is_physical_limit: bool,
) -> bool {
    let meet_threshold;
    let prefer_push_down;
    match p.kind() {
        LogicalKind::TopN => {
            let lp = p
                .as_any()
                .downcast_ref::<LogicalTopN>()
                .expect("LogicalTopN");
            prefer_push_down = lp.prefer_limit_to_cop;
            if is_physical_limit {
                // For query using orderby + limit, the physicalop can be PhysicalLimit
                // when its corresponding logicalop is LogicalTopn.
                // And for PhysicalLimit, it's always better to let it pushdown to tikv.
                meet_threshold = true;
            } else {
                meet_threshold =
                    lp.count.wrapping_add(lp.offset) <= ctx.vars.limit_push_down_threshold as u64;
            }
        }
        LogicalKind::Limit => {
            let lp = p
                .as_any()
                .downcast_ref::<LogicalLimit>()
                .expect("LogicalLimit");
            prefer_push_down = lp.prefer_limit_to_cop;
            // Always push Limit down in this case since it has no side effect
            meet_threshold = true;
        }
        _ => return false,
    }

    if prefer_push_down || meet_threshold {
        if p.can_push_to_cop(ctx, kv::TiKV) {
            return true;
        }
        if prefer_push_down {
            ctx.vars
                .stmt_ctx()
                .set_hint_warning("Optimizer Hint LIMIT_TO_COP is inapplicable");
            // *preferPushDown = false
            match p.kind() {
                LogicalKind::TopN => {
                    p.as_any_mut()
                        .downcast_mut::<LogicalTopN>()
                        .expect("LogicalTopN")
                        .prefer_limit_to_cop = false;
                }
                _ => {
                    p.as_any_mut()
                        .downcast_mut::<LogicalLimit>()
                        .expect("LogicalLimit")
                        .prefer_limit_to_cop = false;
                }
            }
        }
    }

    false
}

/// The `PhysicalTopN` candidate of `lt` for the required child property `result_prop`.
// glue: the struct literal and Init repeated by getPhysTopN / getPhysTopNWithPartialOrderProperty
fn new_phys_top_n(
    lt: &LogicalTopN,
    ctx: &PlanCtx<'_>,
    result_prop: PhysicalProperty,
) -> PhysicalPlanRef {
    Arc::new(
        PhysicalTopN {
            by_items: lt.by_items.clone(),
            partition_by: lt.partition_by.clone(),
            count: lt.count,
            offset: lt.offset,
            ..Default::default()
        }
        .init(
            ctx,
            Some(Arc::clone(stats_of(lt))),
            lt.query_block_offset(),
            vec![Some(Arc::new(result_prop))],
        ),
    )
}

/// `getPhysTopN`.
// go: getPhysTopN L1 [M-IFACE, M-CTX]
fn get_phys_top_n(
    lt: &mut LogicalTopN,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Vec<PhysicalPlanRef> {
    let mut all_task_types: Vec<TaskType> = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    if !push_limit_or_top_n_forcibly(lt, ctx, false) {
        all_task_types.push(RootTaskType);
    }
    let mpp_allowed = ctx.vars.is_mpp_allowed();
    if mpp_allowed {
        all_task_types.push(MppTaskType);
    }
    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(all_task_types.len() + 1);

    // The AdvisorySortItems optimization may not fully succeed (e.g. the global filter blocks the LIMIT pushdown),
    // in this case, it may generate a plan with unnecessary `keep order: true`. So we add this plan as an extra
    // candidate instead of replacing the original plan.
    let mut advisory_sort_items: Vec<SortItem> = Vec::new();
    let child_is_data_source = ctx.arena.get(lt.children()[0]).kind() == LogicalKind::DataSource;
    if child_is_data_source && !lt.by_items.is_empty() {
        advisory_sort_items = Vec::with_capacity(lt.by_items.len());
        for by_item in &lt.by_items {
            let Expr::Column(col) = &*by_item.expr else {
                advisory_sort_items = Vec::new();
                break;
            };
            advisory_sort_items.push(SortItem {
                col: Arc::new(col.clone()),
                desc: by_item.desc,
            });
        }
    }

    if can_use_partial_order4_top_n(lt, ctx) {
        ret.extend(get_phys_top_n_with_partial_order_property(lt, ctx, prop));
    }
    for tp in all_task_types {
        let result_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let advisory_prop = (tp == CopMultiReadTaskType && !advisory_sort_items.is_empty())
            .then(|| result_prop.clone_essential_fields());
        ret.push(new_phys_top_n(lt, ctx, result_prop));

        // The AdvisorySortItems optimization may not fully succeed, for
        // example when the global filter blocks LIMIT pushdown. In that case,
        // it may generate a plan with unnecessary keep order, so add this plan
        // as an extra candidate instead of replacing the original plan.
        if let Some(mut result_prop) = advisory_prop {
            result_prop.advisory_sort_items = advisory_sort_items.clone();
            ret.push(new_phys_top_n(lt, ctx, result_prop));
        }
    }
    // If we can generate MPP task and there's vector distance function in the order by column.
    // We will try to generate a property for possible vector indexes.
    if mpp_allowed {
        if lt.by_items.len() != 1 {
            return ret;
        }
        let Some(vs) = extract_vector_helper(&lt.by_items[0].expr) else {
            return ret;
        };
        // Currently vector index only accept ascending order.
        if lt.by_items[0].desc {
            return ret;
        }
        // Currently, we only deal with the case the TopN is directly above a DataSource.
        let child = ctx.arena.get(lt.children()[0]);
        let Some(ds) = child.as_any().downcast_ref::<DataSource>() else {
            return ret;
        };
        // Reject any filters.
        if !ds.pushed_down_conds.is_empty() {
            return ret;
        }
        let mut result_prop = PhysicalProperty {
            task_tp: MppTaskType,
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        result_prop.vector_prop.vector_helper = Some(Arc::new(vs));
        result_prop.vector_prop.top_k = lt.count.wrapping_add(lt.offset) as u32;
        ret.push(new_phys_top_n(lt, ctx, result_prop));
    }
    ret
}

/// canUsePartialOrder4TopN checks if the TopN's child tree satisfies the supported partial-order pattern.
// go: canUsePartialOrder4TopN L1 [M-CTX]
fn can_use_partial_order4_top_n(lt: &LogicalTopN, ctx: &PlanCtx<'_>) -> bool {
    if !ctx.vars.is_partial_ordered_index_for_top_n_enabled() {
        return false;
    }
    if lt.by_items.is_empty() {
        return false;
    }
    check_partial_order_pattern(&ctx.arena, lt.children()[0])
}

/// `checkPartialOrderPattern`: DataSource, under only Selections and Projections.
// go: checkPartialOrderPattern L1 [M-IFACE, M-PLAN]
fn check_partial_order_pattern(arena: &PlanArena, plan: PlanId) -> bool {
    let p = arena.get(plan);
    match p.kind() {
        LogicalKind::DataSource => true,
        LogicalKind::Selection | LogicalKind::Projection => {
            p.children().len() == 1 && check_partial_order_pattern(arena, p.children()[0])
        }
        _ => false,
    }
}

/// `getPhysTopNWithPartialOrderProperty`.
// go: getPhysTopNWithPartialOrderProperty L1 [M-CTX]
fn get_phys_top_n_with_partial_order_property(
    lt: &LogicalTopN,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Vec<PhysicalPlanRef> {
    let mut sort_items = Vec::with_capacity(lt.by_items.len());
    for by_item in &lt.by_items {
        let Expr::Column(col) = &*by_item.expr else {
            return Vec::new();
        };
        sort_items.push(SortItem {
            col: Arc::new(col.clone()),
            desc: by_item.desc,
        });
    }
    let partial_order_prop = PhysicalProperty {
        task_tp: CopMultiReadTaskType,
        expected_cnt: f64::MAX,
        partial_order_info: Some(Arc::new(PartialOrderInfo { sort_items })),
        cte_producer_status: prop.cte_producer_status,
        ..Default::default()
    };
    vec![new_phys_top_n(lt, ctx, partial_order_prop)]
}

/// `getPhysLimits`: the Limit candidates of a TopN whose order the child provides.
// go: getPhysLimits L1 [M-CTX]
fn get_phys_limits(
    lt: &mut LogicalTopN,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Vec<PhysicalPlanRef> {
    let Some(p) = get_prop_by_order_by_items(&lt.by_items) else {
        return Vec::new();
    };

    let mut all_task_types: Vec<TaskType> = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    if !push_limit_or_top_n_forcibly(lt, ctx, true) {
        all_task_types.push(RootTaskType);
    }
    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(all_task_types.len());
    for tp in all_task_types {
        let result_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: lt.count.wrapping_add(lt.offset) as f64,
            sort_items: p.sort_items.clone(),
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let mut limit = PhysicalLimit {
            count: lt.count,
            offset: lt.offset,
            partition_by: lt.get_partition_by().to_vec(),
            ..Default::default()
        }
        .init(
            ctx,
            Some(Arc::clone(stats_of(lt))),
            lt.query_block_offset(),
            vec![Some(Arc::new(result_prop))],
        );
        limit.set_schema(lt.schema(&ctx.arena).clone_schema());
        ret.push(Arc::new(limit));
    }
    ret
}

/// MatchItems checks if this prop's columns can match by items totally.
// go: MatchItems L1
pub fn match_items(p: &PhysicalProperty, items: &[ByItems]) -> bool {
    if items.len() < p.sort_items.len() {
        return false;
    }
    for (i, col) in p.sort_items.iter().enumerate() {
        let sort_item = &items[i];
        if sort_item.desc != col.desc || !col.col.equal_column(&sort_item.expr) {
            return false;
        }
    }
    true
}

/// `exhaustPhysicalPlans4LogicalSelection`.
// go: exhaustPhysicalPlans4LogicalSelection L1 [M-IFACE, M-CTX]
pub fn exhaust_physical_plans4_logical_selection(
    p: &mut LogicalSelection,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    let mut new_props = Vec::with_capacity(2);
    let child_prop = prop.clone_essential_fields();
    new_props.push(child_prop);

    if prop.task_tp != MppTaskType
        && ctx.vars.is_mpp_allowed()
        && p.can_push_down(ctx, kv::TiFlash)?
    {
        let mut child_prop_mpp = prop.clone_essential_fields();
        child_prop_mpp.task_tp = MppTaskType;
        new_props.push(child_prop_mpp);
    }

    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(new_props.len());
    for new_prop in new_props {
        let sel = PhysicalSelection {
            conditions: p.conditions.clone(),
            ..Default::default()
        }
        .init(
            ctx,
            Some(stats_of(p).scale_by_expect_cnt(prop.expected_cnt)),
            p.query_block_offset(),
            vec![Some(Arc::new(new_prop))],
        );
        ret.push(Arc::new(sel));
    }
    Ok((ret, true))
}

/// `exhaustPhysicalPlans4LogicalLimit`.
// go: exhaustPhysicalPlans4LogicalLimit L1 [M-IFACE]
pub fn exhaust_physical_plans4_logical_limit(
    p: &mut LogicalLimit,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    get_limit_physical_plans(p, ctx, prop)
}

/// `getLimitPhysicalPlans`.
// go: getLimitPhysicalPlans L1 [M-CTX]
fn get_limit_physical_plans(
    p: &mut LogicalLimit,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    if !prop.is_sort_item_empty() {
        return Ok((Vec::new(), true));
    }

    let mut all_task_types: Vec<TaskType> = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    if !push_limit_or_top_n_forcibly(p, ctx, true) {
        all_task_types.push(RootTaskType);
    }
    if p.can_push_to_cop(ctx, kv::TiFlash) && ctx.vars.is_mpp_allowed() {
        all_task_types.push(MppTaskType);
    }
    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(all_task_types.len());
    for tp in all_task_types {
        let result_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: p.count.wrapping_add(p.offset) as f64,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let mut limit = PhysicalLimit {
            offset: p.offset,
            count: p.count,
            partition_by: p.get_partition_by().to_vec(),
            ..Default::default()
        }
        .init(
            ctx,
            Some(Arc::clone(stats_of(p))),
            p.query_block_offset(),
            vec![Some(Arc::new(result_prop))],
        );
        limit.set_schema(p.schema(&ctx.arena).clone_schema());
        ret.push(Arc::new(limit));
    }
    Ok((ret, true))
}

/// `exhaustPhysicalPlans4LogicalTopN`.
// go: exhaustPhysicalPlans4LogicalTopN L1 [M-IFACE]
pub fn exhaust_physical_plans4_logical_top_n(
    lt: &mut LogicalTopN,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    if match_items(prop, &lt.by_items) {
        let mut ret = get_phys_top_n(lt, ctx, prop);
        ret.extend(get_phys_limits(lt, ctx, prop));
        return Ok((ret, true));
    }
    Ok((Vec::new(), true))
}

/// `exhaustPhysicalPlans4LogicalSort`.
///
/// Go checks `CanPushToCopImpl(&ls.BaseLogicalPlan, ...)`; the embedded base is not an
/// operator of its own here, the sort is passed (the function reads only its children and
/// whether it is a TopN / Limit, which neither is).
// go: exhaustPhysicalPlans4LogicalSort L1 [M-IFACE, M-SELF]
pub fn exhaust_physical_plans4_logical_sort(
    ls: &mut LogicalSort,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    if prop.task_tp == RootTaskType {
        if match_items(prop, &ls.by_items) {
            let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(2);
            ret.push(get_physical_sort(ls, ctx, prop));
            if let Some(ns) = get_nominal_sort(ls, ctx, prop) {
                ret.push(ns);
            }
            return Ok((ret, true));
        }
    } else if prop.task_tp == MppTaskType
        && prop.reject_sort
        && can_push_to_cop_impl(ls, ctx, kv::TiFlash, true)
    {
        let ps = get_nominal_sort_simple(ls, ctx, prop);
        return Ok((vec![ps], true));
    }
    Ok((Vec::new(), true))
}

/// `getPhysicalSort`.
// go: getPhysicalSort L1 [M-CTX]
fn get_physical_sort(
    ls: &LogicalSort,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> PhysicalPlanRef {
    let ps = PhysicalSort {
        by_items: ls.by_items.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_of(ls).scale_by_expect_cnt(prop.expected_cnt)),
        ls.query_block_offset(),
        vec![Some(Arc::new(PhysicalProperty {
            task_tp: prop.task_tp,
            expected_cnt: f64::MAX,
            reject_sort: true,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        }))],
    );
    Arc::new(ps)
}

/// `getNominalSort`. Go's nil is `None`.
// go: getNominalSort L1 [M-CTX]
fn get_nominal_sort(
    ls: &LogicalSort,
    ctx: &PlanCtx<'_>,
    req_prop: &PhysicalProperty,
) -> Option<PhysicalPlanRef> {
    let (mut prop, only_column) = get_prop_by_order_by_items_contain_scalar_func(&ls.by_items)?;
    prop.reject_sort = true;
    prop.expected_cnt = req_prop.expected_cnt;
    let expected_cnt = prop.expected_cnt;
    let ps = NominalSort {
        only_column,
        by_items: ls.by_items.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_of(ls).scale_by_expect_cnt(expected_cnt)),
        ls.query_block_offset(),
        vec![Some(Arc::new(prop))],
    );
    Some(Arc::new(ps))
}

/// `getNominalSortSimple`.
// go: getNominalSortSimple L1 [M-CTX]
fn get_nominal_sort_simple(
    ls: &LogicalSort,
    ctx: &PlanCtx<'_>,
    req_prop: &PhysicalProperty,
) -> PhysicalPlanRef {
    let mut new_prop = req_prop.clone_essential_fields();
    new_prop.reject_sort = true;
    let ps = NominalSort {
        only_column: true,
        by_items: ls.by_items.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_of(ls).scale_by_expect_cnt(req_prop.expected_cnt)),
        ls.query_block_offset(),
        vec![Some(Arc::new(new_prop))],
    );
    Arc::new(ps)
}

// go: disableAggPushDownToCop L1 [M-PLAN]
pub fn disable_agg_push_down_to_cop(arena: &mut PlanArena, p: PlanId) {
    let children: Vec<PlanId> = arena.get(p).children().to_vec();
    for child in children {
        disable_agg_push_down_to_cop(arena, child);
    }
    if let Some(agg) = arena
        .get_mut(p)
        .as_any_mut()
        .downcast_mut::<LogicalAggregation>()
    {
        agg.no_cop_push_down = true;
    }
}

// go: getEnforcedStreamAggs L1 [M-CTX]
fn get_enforced_stream_aggs(
    la: &LogicalAggregation,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Vec<PhysicalPlanRef> {
    if prop.is_flash_prop() {
        return Vec::new();
    }
    let (_, desc) = prop.all_same_order();
    let all_task_types = prop.get_all_possible_child_task_types();
    let mut enforced_aggs = Vec::with_capacity(all_task_types.len());
    let child_prop = PhysicalProperty {
        expected_cnt: math::max(
            prop.expected_cnt * la.input_count / stats_of(la).row_count,
            prop.expected_cnt,
        ),
        can_add_enforcer: true,
        sort_items: sort_items_from_cols(&la.get_group_by_cols(), desc),
        ..Default::default()
    };
    if !prop.is_prefix(&child_prop) {
        return enforced_aggs;
    }
    let mut task_types = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    if la.has_distinct() {
        if !la.can_push_to_cop(ctx, kv::TiKV) || !ctx.vars.allow_distinct_agg_push_down {
            task_types = vec![RootTaskType];
        }
    } else if !la.prefer_agg_to_cop {
        task_types.push(RootTaskType);
    }
    for task_tp in task_types {
        let mut copied_child_property = child_prop.clone();
        copied_child_property.task_tp = task_tp;

        let new_gby_items = la.group_by_items.clone();
        let new_agg_funcs = la.agg_funcs.clone();

        let mut agg = BasePhysicalAgg {
            group_by_items: new_gby_items,
            agg_funcs: new_agg_funcs,
            ..Default::default()
        }
        .init_for_stream(
            ctx,
            Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
            la.query_block_offset(),
            vec![Some(Arc::new(copied_child_property))],
        );
        agg.set_schema(la.schema(&ctx.arena).clone_schema());
        enforced_aggs.push(Arc::new(agg));
    }
    enforced_aggs
}

// go: getStreamAggs L1 [M-IFACE, M-CTX]
fn get_stream_aggs(
    la: &LogicalAggregation,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Option<Vec<PhysicalPlanRef>> {
    // TODO: support CopTiFlash task type in stream agg
    if prop.is_flash_prop() {
        return None;
    }
    let (all, desc) = prop.all_same_order();
    if !all {
        return None;
    }

    for agg_func in &la.agg_funcs {
        if agg_func.mode == AggFunctionMode::FinalMode {
            return None;
        }
    }
    // group by a + b is not interested in any order.
    let group_by_cols = la.get_group_by_cols();
    if group_by_cols.len() != la.group_by_items.len() {
        return None;
    }

    let all_task_types = prop.get_all_possible_child_task_types();
    let mut stream_aggs: Vec<PhysicalPlanRef> = Vec::with_capacity(
        la.possible_properties.len() * all_task_types.len().saturating_sub(1)
            + all_task_types.len(),
    );
    let mut child_prop = PhysicalProperty {
        expected_cnt: math::max(
            prop.expected_cnt * la.input_count / stats_of(la).row_count,
            prop.expected_cnt,
        ),
        ..Default::default()
    };

    for possible_child_property in &la.possible_properties {
        child_prop.sort_items =
            sort_items_from_cols(&possible_child_property[..group_by_cols.len()], desc);
        if !prop.is_prefix(&child_prop) {
            continue;
        }
        // The table read of "CopDoubleReadTaskType" can't promises the sort
        // property that the stream aggregation required, no need to consider.
        let mut task_types = vec![CopSingleReadTaskType];
        if la.has_distinct() {
            if !ctx.vars.allow_distinct_agg_push_down || !la.can_push_to_cop(ctx, kv::TiKV) {
                // if variable doesn't allow DistinctAggPushDown, just produce root task type.
                // if variable does allow DistinctAggPushDown, but OP itself can't be pushed down to tikv, just produce root task type.
                task_types = vec![RootTaskType];
            } else if !la.distinct_args_meets_property(ctx) {
                continue;
            }
        } else if !la.prefer_agg_to_cop {
            task_types.push(RootTaskType);
        }
        if !la.can_push_to_cop(ctx, kv::TiKV) && !la.can_push_to_cop(ctx, kv::TiFlash) {
            task_types = vec![RootTaskType];
        }
        for task_tp in task_types {
            let mut copied_child_property = child_prop.clone();
            copied_child_property.task_tp = task_tp;

            let new_gby_items = la.group_by_items.clone();
            let new_agg_funcs = la.agg_funcs.clone();

            let mut agg = BasePhysicalAgg {
                group_by_items: new_gby_items,
                agg_funcs: new_agg_funcs,
                ..Default::default()
            }
            .init_for_stream(
                ctx,
                Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
                la.query_block_offset(),
                vec![Some(Arc::new(copied_child_property))],
            );
            agg.set_schema(la.schema(&ctx.arena).clone_schema());
            stream_aggs.push(Arc::new(agg));
        }
    }
    // If STREAM_AGG hint is existed, it should consider enforce stream aggregation,
    // because we can't trust possibleChildProperty completely.
    if (la.prefer_agg_type & PreferStreamAgg) > 0 {
        stream_aggs.extend(get_enforced_stream_aggs(la, ctx, prop));
    }
    Some(stream_aggs)
}

// go: checkCanPushDownToMPP L1 [M-CTX]
fn check_can_push_down_to_mpp(la: &LogicalAggregation, ctx: &PlanCtx<'_>) -> Result<bool, Error> {
    let mut has_unsupported_distinct = false;
    for agg in &la.agg_funcs {
        // MPP does not support distinct except count distinct now
        if agg.has_distinct && agg.name != ast::AggFuncCount && agg.name != ast::AggFuncGroupConcat
        {
            has_unsupported_distinct = true;
        }
        // MPP does not support AggFuncApproxCountDistinct now
        if agg.name == ast::AggFuncApproxCountDistinct {
            has_unsupported_distinct = true;
        }
    }
    if has_unsupported_distinct {
        let warn_err = Error::plain(
            "Aggregation can not be pushed to storage layer in mpp mode because it contains agg function with distinct",
        );
        let sc = ctx.vars.stmt_ctx();
        if sc.in_explain_stmt {
            sc.append_warning(warn_err);
        } else {
            sc.append_extra_warning(warn_err);
        }
        return Ok(false);
    }
    check_agg_can_push_cop(ctx, &la.agg_funcs, &la.group_by_items, kv::TiFlash)
}

// go: choosePartitionKeys L1
fn choose_partition_keys(
    keys: &[Arc<MPPPartitionColumn>],
    matches: &[isize],
) -> Vec<Arc<MPPPartitionColumn>> {
    let mut new_keys = Vec::with_capacity(matches.len());
    for &id in matches {
        new_keys.push(Arc::clone(&keys[id as usize]));
    }
    new_keys
}

// go: tryToGetMppHashAggs L2 (M-CTX, M-ERR; propagates new_agg_func_desc error instead of panicking on nil)
fn try_to_get_mpp_hash_aggs(
    la: &LogicalAggregation,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<Vec<PhysicalPlanRef>, Error> {
    if !prop.is_sort_item_empty() {
        return Ok(Vec::new());
    }
    if prop.task_tp != RootTaskType && prop.task_tp != MppTaskType {
        return Ok(Vec::new());
    }
    if prop.mpp_partition_tp == BroadcastType {
        return Ok(Vec::new());
    }

    let mut hash_aggs: Vec<PhysicalPlanRef> = Vec::new();

    // Is this aggregate a final stage aggregate?
    // Final agg can't be split into multi-stage aggregate
    let has_final_agg =
        !la.agg_funcs.is_empty() && la.agg_funcs[0].mode == AggFunctionMode::FinalMode;
    let final_agg_adjust = |agg_funcs: &mut [AggFuncDesc]| -> Result<(), Error> {
        for agg in agg_funcs.iter_mut() {
            if agg.mode == AggFunctionMode::FinalMode && agg.name == ast::AggFuncCount {
                let old_ft = Arc::clone(&agg.ret_tp);
                let mut new_agg =
                    new_agg_func_desc(&*ctx.expr_ctx, ast::AggFuncSum, agg.args.clone(), false)?;
                new_agg.type_infer4_final_count(&old_ft);
                *agg = new_agg;
            }
        }
        Ok(())
    };
    let valid_mpp_agg = |mpp_agg: &PhysicalHashAgg| -> bool {
        let is_final_agg = matches!(
            mpp_agg.agg_funcs[0].mode,
            AggFunctionMode::FinalMode | AggFunctionMode::CompleteMode
        );
        for one in &mpp_agg.agg_funcs[1..] {
            let other_is_final_agg = matches!(
                one.mode,
                AggFunctionMode::FinalMode | AggFunctionMode::CompleteMode
            );
            if is_final_agg != other_is_final_agg {
                return false;
            }
        }
        true
    };

    if !la.group_by_items.is_empty() {
        let mut partition_cols = la.get_potential_partition_keys();
        // trying to match the required partitions.
        if prop.mpp_partition_tp == HashType {
            let Some(matches) = prop.is_subset_of(&partition_cols) else {
                return Ok(Vec::new());
            };
            if matches.is_empty() {
                return Ok(Vec::new());
            }
            partition_cols = choose_partition_keys(&partition_cols, &matches);
        } else if prop.mpp_partition_tp != AnyType {
            return Ok(Vec::new());
        }
        if !partition_cols.is_empty() && !ctx.vars.enable_skew_distinct_agg {
            let child_prop = PhysicalProperty {
                task_tp: MppTaskType,
                expected_cnt: f64::MAX,
                mpp_partition_tp: HashType,
                mpp_partition_cols: partition_cols.clone(),
                can_add_enforcer: true,
                reject_sort: true,
                cte_producer_status: prop.cte_producer_status,
                ..Default::default()
            };
            let mut agg = new_physical_hash_agg(
                ctx,
                la,
                Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
                Some(Arc::new(child_prop)),
            );
            agg.set_schema(la.schema(&ctx.arena).clone_schema());
            agg.mpp_run_mode = AggMppRunMode::Mpp1Phase;
            final_agg_adjust(&mut agg.agg_funcs)?;
            if valid_mpp_agg(&agg) {
                hash_aggs.push(Arc::new(agg));
            }
        }

        // Final agg can't be split into multi-stage aggregate, so exit early
        if has_final_agg {
            return Ok(hash_aggs);
        }

        // 2-phase agg
        let child_prop = PhysicalProperty {
            task_tp: MppTaskType,
            expected_cnt: f64::MAX,
            mpp_partition_tp: AnyType,
            reject_sort: true,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let mut agg = new_physical_hash_agg(
            ctx,
            la,
            Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
            Some(Arc::new(child_prop)),
        );
        agg.set_schema(la.schema(&ctx.arena).clone_schema());
        agg.mpp_run_mode = AggMppRunMode::Mpp2Phase;
        agg.mpp_partition_cols = partition_cols;
        if valid_mpp_agg(&agg) {
            hash_aggs.push(Arc::new(agg));
        }

        // agg runs on TiDB with a partial agg on TiFlash if possible
        if prop.task_tp == RootTaskType {
            let child_prop = PhysicalProperty {
                task_tp: MppTaskType,
                expected_cnt: f64::MAX,
                reject_sort: true,
                cte_producer_status: prop.cte_producer_status,
                ..Default::default()
            };
            let mut agg = new_physical_hash_agg(
                ctx,
                la,
                Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
                Some(Arc::new(child_prop)),
            );
            agg.set_schema(la.schema(&ctx.arena).clone_schema());
            agg.mpp_run_mode = AggMppRunMode::MppTiDB;
            hash_aggs.push(Arc::new(agg));
        }
    } else if !has_final_agg {
        let child_prop = PhysicalProperty {
            task_tp: MppTaskType,
            expected_cnt: f64::MAX,
            reject_sort: true,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let mut agg = new_physical_hash_agg(
            ctx,
            la,
            Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
            Some(Arc::new(child_prop)),
        );
        agg.set_schema(la.schema(&ctx.arena).clone_schema());
        if la.has_distinct() || la.has_order_by() {
            agg.mpp_run_mode = AggMppRunMode::MppScalar;
        } else {
            agg.mpp_run_mode = AggMppRunMode::MppTiDB;
        }
        hash_aggs.push(Arc::new(agg));
    }

    // handle MPP Agg hints
    let prefer_mode = if (la.prefer_agg_type & PreferMPP1PhaseAgg) > 0 {
        Some(AggMppRunMode::Mpp1Phase)
    } else if (la.prefer_agg_type & PreferMPP2PhaseAgg) > 0 {
        Some(AggMppRunMode::Mpp2Phase)
    } else {
        None
    };
    if let Some(prefer_mode) = prefer_mode {
        hash_aggs.retain(|agg| {
            agg.as_any()
                .downcast_ref::<PhysicalHashAgg>()
                .is_some_and(|hg| hg.mpp_run_mode == prefer_mode)
        });
    }
    Ok(hash_aggs)
}

// go: getHashAggs L1 [M-IFACE, M-CTX]
fn get_hash_aggs(
    la: &LogicalAggregation,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<Option<Vec<PhysicalPlanRef>>, Error> {
    if !prop.is_sort_item_empty() {
        return Ok(None);
    }
    if prop.task_tp == MppTaskType && !check_can_push_down_to_mpp(la, ctx)? {
        return Ok(None);
    }
    let mut hash_aggs: Vec<PhysicalPlanRef> =
        Vec::with_capacity(prop.get_all_possible_child_task_types().len());
    let mut task_types = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    let can_push_down_to_ti_flash = la.can_push_to_cop(ctx, kv::TiFlash);
    let can_push_down_to_mpp = can_push_down_to_ti_flash
        && ctx.vars.is_mpp_allowed()
        && check_can_push_down_to_mpp(la, ctx)?;
    if la.has_distinct() {
        if !ctx.vars.allow_distinct_agg_push_down || !la.can_push_to_cop(ctx, kv::TiKV) {
            // if variable doesn't allow DistinctAggPushDown, just produce root task type.
            // if variable does allow DistinctAggPushDown, but OP itself can't be pushed down to tikv, just produce root task type.
            task_types = vec![RootTaskType];
        }
    } else if !la.prefer_agg_to_cop {
        task_types.push(RootTaskType);
    }
    if !la.can_push_to_cop(ctx, kv::TiKV) && !can_push_down_to_ti_flash {
        task_types = vec![RootTaskType];
    }
    if can_push_down_to_mpp {
        task_types.push(MppTaskType);
    } else {
        let mut has_mpp_hints = false;
        let mut err_msg = "";
        if (la.prefer_agg_type & PreferMPP1PhaseAgg) > 0 {
            err_msg =
                "The agg can not push down to the MPP side, the MPP_1PHASE_AGG() hint is invalid";
            has_mpp_hints = true;
        }
        if (la.prefer_agg_type & PreferMPP2PhaseAgg) > 0 {
            err_msg =
                "The agg can not push down to the MPP side, the MPP_2PHASE_AGG() hint is invalid";
            has_mpp_hints = true;
        }
        if has_mpp_hints {
            ctx.vars.stmt_ctx().set_hint_warning(err_msg);
        }
    }
    if prop.is_flash_prop() {
        task_types = vec![prop.task_tp];
    }

    for task_tp in task_types {
        if task_tp == MppTaskType {
            let mpp_aggs = try_to_get_mpp_hash_aggs(la, ctx, prop)?;
            if !mpp_aggs.is_empty() {
                hash_aggs.extend(mpp_aggs);
            }
        } else {
            let mut agg = new_physical_hash_agg(
                ctx,
                la,
                Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
                Some(Arc::new(PhysicalProperty {
                    expected_cnt: f64::MAX,
                    task_tp,
                    cte_producer_status: prop.cte_producer_status,
                    ..Default::default()
                })),
            );
            agg.set_schema(la.schema(&ctx.arena).clone_schema());
            hash_aggs.push(Arc::new(agg));
        }
    }
    Ok(Some(hash_aggs))
}

// go: exhaustPhysicalPlans4LogicalAggregation L1 [M-IFACE, M-CTX]
pub fn exhaust_physical_plans4_logical_aggregation(
    la: &mut LogicalAggregation,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    if la.prefer_agg_to_cop && !la.can_push_to_cop(ctx, kv::TiKV) {
        ctx.vars
            .stmt_ctx()
            .set_hint_warning("Optimizer Hint AGG_TO_COP is inapplicable");
        la.prefer_agg_to_cop = false;
    }
    let (prefer_hash, prefer_stream) = la.reset_hint_if_conflicted(ctx);
    let hash_aggs = get_hash_aggs(la, ctx, prop)?;
    if prefer_hash && let Some(hash_aggs) = hash_aggs {
        return Ok((hash_aggs, true));
    }
    let stream_aggs = get_stream_aggs(la, ctx, prop);
    if prefer_stream && let Some(stream_aggs) = stream_aggs {
        return Ok((stream_aggs, true));
    }
    let stream_is_nil = stream_aggs.is_none();
    let mut aggs = hash_aggs.unwrap_or_default();
    if let Some(sa) = stream_aggs {
        aggs.extend(sa);
    }

    if stream_is_nil && prefer_stream && !prop.is_sort_item_empty() {
        ctx.vars
            .stmt_ctx()
            .set_hint_warning("Optimizer Hint STREAM_AGG is inapplicable");
    }
    Ok((aggs, !(prefer_stream || prefer_hash)))
}
