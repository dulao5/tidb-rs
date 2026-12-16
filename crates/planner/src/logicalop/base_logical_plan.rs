//! go-file: pkg/planner/core/operator/logicalop/base_logical_plan.go
//!
//! `BaseLogicalPlan`, the structure every logical operator embeds, and its methods: the
//! default implementations of `base.LogicalPlan` (the trait's default methods dispatch here).
//!
//! Mapping:
//! - `BaseLogicalPlan` embeds `baseimpl.Plan` as Go does (the open question of the VS1 tasks
//!   list: one `Plan` for both sides, and the query block offset is `isize` as on the
//!   physical side, `M-INT`).
//! - Go's `self` back-pointer is gone (`M-SELF`): a method that needs the outer operator is a
//!   generic function over `P: LogicalPlan`, called by the trait's default method with the
//!   operator itself; `p.self` as a return value is the node's own arena id `this`.
//! - `taskMap` / `taskMapBak` / `taskMapBakTS` are the memo of `FindBestTask` (D10.2): one
//!   side table keyed by `PlanId` ([`TaskMap`], N1 §3.2) that lives only inside
//!   `physicalOptimize` (N1 §3 item 9.3).
//! - `fdSet` is the functional dependency set of `pkg/planner/funcdep` (`crate::funcdep::FDSet`).

use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::{CorrelatedColumn, ExprRef, Schema};
use tidb_types::field_name::NameSlice;

use crate::arena::{PlanArena, PlanId};
use crate::base::{self, LogicalPlan};
use crate::baseimpl::{self, Plan};
use crate::funcdep::FDSet;
use crate::logicalop::logical_plans_misc::{
    add_selection, has_max_one_row, push_down_top_n_for_base_logical_plan,
};
use crate::planctx::PlanCtx;
use crate::util::misc::encode_int_as_uint32;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// BaseLogicalPlan is the common structure that used in logical plan.
#[derive(Debug)]
pub struct BaseLogicalPlan {
    /// The embedded `baseimpl.Plan`.
    pub plan: Plan,
    /// maxOneRow.
    pub max_one_row: bool,
    /// children.
    pub children: Vec<PlanId>,
    /// Functional dependency set cached on this logical plan node (`fdSet`).
    pub fd_set: Option<FDSet>,
}

// go-exception: EXC.B BaseLogicalPlan.Hash64 (cascades base.HashEquals; D08.1 spec §4 item 2)
// go-exception: EXC.B BaseLogicalPlan.Equals (cascades base.HashEquals; D08.1 spec §4 item 2)

/// ExplainInfo implements Plan interface.
// go: BaseLogicalPlan.ExplainInfo L1
pub fn explain_info() -> String {
    String::new()
}

/// Schema implements Plan Schema interface.
// go: BaseLogicalPlan.Schema L1 [M-PLAN]
pub fn schema<'a>(p: &BaseLogicalPlan, arena: &'a PlanArena) -> &'a Schema {
    arena.get(p.children[0]).schema(arena)
}

/// OutputNames implements Plan Schema interface.
// go: BaseLogicalPlan.OutputNames L1 [M-PLAN]
pub fn output_names<'a>(p: &BaseLogicalPlan, arena: &'a PlanArena) -> &'a NameSlice {
    arena.get(p.children[0]).output_names(arena)
}

/// SetOutputNames implements Plan Schema interface: writes the names of the child (or the
/// first descendant that owns them).
// go: BaseLogicalPlan.SetOutputNames L1 [M-PLAN]
pub fn set_output_names(p: &BaseLogicalPlan, arena: &mut PlanArena, names: NameSlice) {
    arena.set_output_names(p.children[0], names);
}

/// BuildPlanTrace implements Plan. An `Err` is the boundary of an operator's
/// `ExplainInfo` (D10.9).
// go: BaseLogicalPlan.BuildPlanTrace L1 [M-SELF]
pub fn build_plan_trace(
    ctx: &PlanCtx<'_>,
    p: PlanId,
) -> Result<tidb_execdetails::tracing::opt_trace::PlanTrace, Error> {
    let node = ctx.arena.get(p);
    let mut plan_trace = tidb_execdetails::tracing::opt_trace::PlanTrace::default();
    plan_trace.id = i64::from(node.id());
    plan_trace.tp = node.tp().to_string();
    plan_trace.explain_info = node.explain_info(ctx)?;
    for &child in node.children() {
        plan_trace.children.push(build_plan_trace(ctx, child)?);
    }
    Ok(plan_trace)
}

impl BaseLogicalPlan {
    /// HashCode implements LogicalPlan.<0th> interface.
    // go: BaseLogicalPlan.HashCode L1
    pub fn hash_code(&self) -> Vec<u8> {
        // We use PlanID for the default hash, so if two plans do not have
        // the same id, the hash value will never be the same.
        let mut result = Vec::with_capacity(4);
        encode_int_as_uint32(&mut result, self.plan.id() as isize);
        result
    }

    /// MaxOneRow implements the LogicalPlan.<16th> interface.
    // go: BaseLogicalPlan.MaxOneRow L1
    pub fn max_one_row(&self) -> bool {
        self.max_one_row
    }

    /// Children implements LogicalPlan.<17th> interface.
    // go: BaseLogicalPlan.Children L1 [M-PLAN]
    pub fn children(&self) -> &[PlanId] {
        &self.children
    }

    /// SetChildren implements LogicalPlan.<18th> interface.
    // go: BaseLogicalPlan.SetChildren L1 [M-PLAN]
    pub fn set_children(&mut self, children: Vec<PlanId>) {
        self.children = children;
    }

    /// SetChild implements LogicalPlan.<19th> interface.
    // go: BaseLogicalPlan.SetChild L1 [M-PLAN]
    pub fn set_child(&mut self, i: usize, child: PlanId) {
        self.children[i] = child;
    }

    /// ChildLen returns the child length of BaseLogicalPlan.
    // go: BaseLogicalPlan.ChildLen L1
    pub fn child_len(&self) -> usize {
        self.children.len()
    }

    /// SetMaxOneRow sets the maxOneRow of BaseLogicalPlan.
    // go: BaseLogicalPlan.SetMaxOneRow L1
    pub fn set_max_one_row(&mut self, b: bool) {
        self.max_one_row = b;
    }
}

/// PredicatePushDown implements LogicalPlan.<1st> interface.
// go: BaseLogicalPlan.PredicatePushDown L1 [M-SELF, M-PLAN]
pub fn predicate_push_down<P: LogicalPlan + ?Sized>(
    p: &mut P,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    predicates: Vec<ExprRef>,
    opt: &LogicalOptimizeOp,
) -> Result<(Vec<ExprRef>, PlanId), Error> {
    if p.children().is_empty() {
        return Ok((predicates, this));
    }
    let child = p.children()[0];
    let (rest, new_child) = base::predicate_push_down(ctx, child, predicates, opt)?;
    add_selection(p, ctx, new_child, rest, 0, opt);
    Ok((Vec::new(), this))
}

/// PruneColumns implements LogicalPlan.<2nd> interface.
// go: BaseLogicalPlan.PruneColumns L1 [M-SELF, M-PLAN]
pub fn prune_columns<P: LogicalPlan + ?Sized>(
    p: &mut P,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    parent_used_cols: Vec<Arc<tidb_expression::Column>>,
    opt: &LogicalOptimizeOp,
) -> Result<PlanId, Error> {
    if p.children().is_empty() {
        return Ok(this);
    }
    let child = p.children()[0];
    p.children_mut()[0] = base::prune_columns(ctx, child, parent_used_cols, opt)?;
    Ok(this)
}

/// BuildKeyInfo implements LogicalPlan.<4th> interface: the `maxOneRow` part (the operators
/// build their schema keys themselves). The child flags are read from the arena.
// go: BaseLogicalPlan.BuildKeyInfo L1 [M-SELF, M-PLAN]
pub fn build_key_info<P: LogicalPlan + ?Sized>(p: &mut P, arena: &PlanArena) {
    let child_max_one_row: Vec<bool> = p
        .children()
        .iter()
        .map(|&c| arena.get(c).max_one_row())
        .collect();
    let v = has_max_one_row(&*p, &child_max_one_row);
    p.base_mut().max_one_row = v;
}

/// PushDownTopN implements the LogicalPlan.<5th> interface.
// go: BaseLogicalPlan.PushDownTopN L1 [M-SELF]
pub fn push_down_top_n<P: LogicalPlan + ?Sized>(
    p: &mut P,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    top_n: Option<PlanId>,
    opt: &LogicalOptimizeOp,
) -> Result<PlanId, Error> {
    push_down_top_n_for_base_logical_plan(p, ctx, this, top_n, opt)
}

/// DeriveTopN implements the LogicalPlan.<6th> interface.
// go: BaseLogicalPlan.DeriveTopN L1 [M-SELF]
pub fn derive_top_n<P: LogicalPlan + ?Sized>(
    p: &mut P,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    opt: &LogicalOptimizeOp,
) -> Result<PlanId, Error> {
    if ctx.vars.allow_derive_top_n {
        for i in 0..p.children().len() {
            let child = p.children()[i];
            let new_child = base::derive_top_n(ctx, child, opt)?;
            p.set_child(i, new_child);
        }
    }
    Ok(this)
}

/// PredicateSimplification implements the LogicalPlan.<7th> interface.
// go: BaseLogicalPlan.PredicateSimplification L1 [M-SELF]
pub fn predicate_simplification<P: LogicalPlan + ?Sized>(
    p: &mut P,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    opt: &LogicalOptimizeOp,
) -> Result<PlanId, Error> {
    for i in 0..p.children().len() {
        let child = p.children()[i];
        let new_child = base::predicate_simplification(ctx, child, opt)?;
        p.set_child(i, new_child);
    }
    Ok(this)
}

/// ConstantPropagation implements the LogicalPlan.<8th> interface.
// go: BaseLogicalPlan.ConstantPropagation L1
pub fn constant_propagation() -> Option<PlanId> {
    // Only LogicalJoin can apply constant propagation
    // Other Logical plan do nothing
    None
}

/// PullUpConstantPredicates implements the LogicalPlan.<9th> interface.
// go: BaseLogicalPlan.PullUpConstantPredicates L1
pub fn pull_up_constant_predicates() -> Vec<ExprRef> {
    // Only LogicalProjection and LogicalSelection can get constant predicates
    // Other Logical plan return nil
    Vec::new()
}

/// ExhaustPhysicalPlans implements LogicalPlan.<14th> interface.
// go: BaseLogicalPlan.ExhaustPhysicalPlans L1
pub fn exhaust_physical_plans() -> ! {
    panic!("baseLogicalPlan.ExhaustPhysicalPlans() should never be called.");
}

/// ExtractCorrelatedCols implements LogicalPlan.<15th> interface.
// go: BaseLogicalPlan.ExtractCorrelatedCols L1
pub fn extract_correlated_cols() -> Vec<Arc<CorrelatedColumn>> {
    Vec::new()
}

/// CanPushToCop implements LogicalPlan.<21st> interface.
/// it checks if it can be pushed to some stores. For TiKV, it only checks datasource.
/// For TiFlash, it will check whether the operator is supported, but note that the check
/// might be inaccurate.
// go: BaseLogicalPlan.CanPushToCop L1 [M-SELF]
pub fn can_push_to_cop<P: LogicalPlan + ?Sized>(
    p: &P,
    ctx: &PlanCtx<'_>,
    store_tp: tidb_base::kv::StoreType,
) -> bool {
    crate::logicalop::logical_plans_misc::can_push_to_cop_impl(p, ctx, store_tp, false)
}

/// ExtractFD implements LogicalPlan.<22nd> interface.
/// It returns the children[0]'s fdSet if there are no adding/removing fd in this logic plan.
// go: BaseLogicalPlan.ExtractFD L1 [M-PLAN]
pub fn extract_fd<P: LogicalPlan + ?Sized>(
    p: &mut P,
    ctx: &mut PlanCtx<'_>,
    _this: PlanId,
) -> Result<FDSet, Error> {
    if let Some(fds) = p.base().fds() {
        return Ok(fds.clone());
    }
    let mut fds = FDSet::default();
    let children = p.children().to_vec();
    for ch in children {
        let child_fd = base::extract_fd(ctx, ch)?;
        fds.add_from(&child_fd);
    }
    Ok(fds)
}

// go: BaseLogicalPlan.GetBaseLogicalPlan L1 [M-SELF]
// GetBaseLogicalPlan returns the embedded BaseLogicalPlan: `LogicalPlan::base`.

/// ConvertOuterToInnerJoin implements LogicalPlan.<24th> interface.
// go: BaseLogicalPlan.ConvertOuterToInnerJoin L1 [M-SELF]
pub fn convert_outer_to_inner_join<P: LogicalPlan + ?Sized>(
    p: &mut P,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    predicates: Vec<ExprRef>,
) -> Result<PlanId, Error> {
    for i in 0..p.children().len() {
        let child = p.children()[i];
        let new_child = base::convert_outer_to_inner_join(ctx, child, predicates.clone())?;
        p.set_child(i, new_child);
    }
    Ok(this)
}

/// The memo of `FindBestTask` (Go's `taskMap`, `taskMapBak` and `taskMapBakTS` fields of
/// every `BaseLogicalPlan`), as one side table keyed by the node's arena id (N1 §3.2): the
/// best task found for a node under a required property (`prop.HashCode()`), and the
/// rollback log of the `nth_plan` hint. Go's `taskMap[key] = nil` after a rollback is a
/// `None` entry.
///
/// N1 §3 item 9.3: the memo lives only inside `physicalOptimize` (it is created there and
/// dropped before the best plan is written), never on the arena nodes: every entry holds an
/// `Arc` of a winning plan, so a memo alive during `postOptimize` would make every node look
/// shared and get copied.
// glue: N1 §3.2 (the taskMap fields of BaseLogicalPlan as one side table)
#[derive(Default)]
pub struct TaskMap {
    tasks: std::collections::HashMap<(PlanId, Vec<u8>), Option<crate::core::task_base::Task>>,
    /// Per node: Go's `taskMapBak` (the keys) and `taskMapBakTS` (their time stamps).
    bak: std::collections::HashMap<PlanId, Vec<(Vec<u8>, u64)>>,
}

impl TaskMap {
    /// An empty memo (Go's `make(map[string]base.Task)` of every new logical plan).
    // glue: N1 §3.2
    pub fn new() -> TaskMap {
        TaskMap::default()
    }

    /// The number of entries (for the tests of the memo's lifetime).
    // glue: N1 §3.2
    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    /// Whether the memo is empty.
    // glue: N1 §3.2
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }
}

/// GetLogicalTS4TaskMap get the logical TimeStamp now to help rollback the TaskMap changes after that.
// go: BaseLogicalPlan.GetLogicalTS4TaskMap L1 [M-CTX]
pub fn get_logical_ts4_task_map(ctx: &mut PlanCtx<'_>) -> u64 {
    let sc = ctx.vars.stmt_ctx_mut();
    sc.task_map_bak_ts += 1;
    sc.task_map_bak_ts
}

/// GetTask returns the history recorded Task for specified property. Go returns the stored
/// task pointer (or nil); the stored `Task` is cloned, which clones its plan's `Arc` (the
/// same node, as Go's pointer).
// go: BaseLogicalPlan.GetTask L1 [M-PLAN]
pub fn get_task(
    memo: &TaskMap,
    p: PlanId,
    prop: &crate::property::PhysicalProperty,
) -> Option<crate::core::task_base::Task> {
    let key = prop.hash_code();
    memo.tasks
        .get(&(p, key.to_vec()))
        .and_then(|t| t.as_ref().cloned())
}

/// StoreTask records Task for specified property as <k,v>.
// go: BaseLogicalPlan.StoreTask L1 [M-PLAN, M-CTX]
pub fn store_task(
    memo: &mut TaskMap,
    ctx: &mut PlanCtx<'_>,
    p: PlanId,
    prop: &crate::property::PhysicalProperty,
    task: crate::core::task_base::Task,
) {
    let key = prop.hash_code().to_vec();
    if ctx.vars.stmt_ctx().stmt_hints.task_map_need_back_up() {
        // Empty string for useless change.
        let ts = get_logical_ts4_task_map(ctx);
        memo.bak.entry(p).or_default().push((key.clone(), ts));
    }
    memo.tasks.insert((p, key), Some(task));
}

/// RollBackTaskMap implements LogicalPlan.<20th> interface.
// go: BaseLogicalPlan.RollBackTaskMap L1 [M-PLAN, M-CTX]
pub fn roll_back_task_map(memo: &mut TaskMap, ctx: &PlanCtx<'_>, p: PlanId, ts: u64) {
    if !ctx.vars.stmt_ctx().stmt_hints.task_map_need_back_up() {
        return;
    }
    if let Some(bak) = memo.bak.get_mut(&p)
        && !bak.is_empty()
    {
        // Rollback all the logs with TimeStamp TS.
        let mut i = 0;
        while i < bak.len() {
            if bak[i].1 < ts {
                i += 1;
                continue;
            }
            // Remove the i_th log.
            let (cur, _) = bak.remove(i);
            // Roll back taskMap.
            memo.tasks.insert((p, cur), None);
        }
    }
    for &child in ctx.arena.get(p).children() {
        roll_back_task_map(memo, ctx, child, ts);
    }
}

/// FindBestTask implements LogicalPlan.<3rd> interface: `findBestTask` of
/// `find_best_task.go` (`utilfuncp.FindBestTask`).
// go: BaseLogicalPlan.FindBestTask L1 [M-SELF]
pub fn find_best_task<P: LogicalPlan + ?Sized>(
    p: &mut P,
    ctx: &mut PlanCtx<'_>,
    this: PlanId,
    memo: &mut TaskMap,
    prop: &crate::property::PhysicalProperty,
    plan_counter: &mut tidb_sessionctx::planbase::PlanCounterTp,
    opt: &crate::util::optimizetrace::PhysicalOptimizeOp,
) -> Result<(crate::core::task_base::Task, i64), Error> {
    crate::core::find_best_task::find_best_task(p, ctx, this, memo, prop, plan_counter, opt)
}

/// RecursiveDeriveStats implements LogicalPlan.<10th> interface.
// go: BaseLogicalPlan.RecursiveDeriveStats L1 [M-SELF, M-PLAN]
pub fn recursive_derive_stats(
    ctx: &mut PlanCtx<'_>,
    p: PlanId,
    col_groups: &[Vec<Arc<tidb_expression::Column>>],
) -> Result<Arc<crate::property::StatsInfo>, Error> {
    let children = ctx.arena.get(p).children().to_vec();
    let mut child_stats = Vec::with_capacity(children.len());
    let cum_col_groups = ctx.arena.get(p).extract_col_groups(&ctx.arena, col_groups);
    for child in children {
        let child_profile = recursive_derive_stats(ctx, child, &cum_col_groups)?;
        child_stats.push(child_profile);
    }
    base::derive_stats(ctx, p, &child_stats, col_groups)
}

/// DeriveStats implements LogicalPlan.<11th> interface.
///
/// Go also receives `selfSchema` and the children's schemas; the operator reads its own
/// schema (and its children's) from the arena.
// go: BaseLogicalPlan.DeriveStats L1 [M-SELF, M-PLAN]
pub fn derive_stats<P: LogicalPlan + ?Sized>(
    p: &mut P,
    arena: &PlanArena,
    child_stats: &[Arc<crate::property::StatsInfo>],
) -> Result<Arc<crate::property::StatsInfo>, Error> {
    if child_stats.len() == 1 {
        p.base_mut()
            .plan
            .set_stats(Some(Arc::clone(&child_stats[0])));
        return Ok(Arc::clone(&child_stats[0]));
    }
    if child_stats.len() > 1 {
        let err = tidb_base::dbterror::plannererrors::ErrInternal.gen_with_stack(
            "LogicalPlans with more than one child should implement their own DeriveStats().",
            Vec::new(),
        );
        return Err(err);
    }
    if let Some(s) = p.base().plan.stats_info() {
        return Ok(Arc::clone(s));
    }
    let self_schema = p.schema(arena);
    let mut profile = crate::property::StatsInfo {
        row_count: 1.0,
        col_ndvs: std::collections::HashMap::with_capacity(self_schema.len()),
        ..Default::default()
    };
    for col in &self_schema.columns {
        profile.col_ndvs.insert(col.unique_id, 1.0);
    }
    let profile = Arc::new(profile);
    p.base_mut().plan.set_stats(Some(Arc::clone(&profile)));
    Ok(profile)
}

/// ExtractColGroups implements LogicalPlan.<12th> interface.
// go: BaseLogicalPlan.ExtractColGroups L1
pub fn extract_col_groups() -> Vec<Vec<Arc<tidb_expression::Column>>> {
    Vec::new()
}

/// PreparePossibleProperties implements LogicalPlan.<13th> interface.
// go: BaseLogicalPlan.PreparePossibleProperties L1
pub fn prepare_possible_properties() -> Vec<Vec<Arc<tidb_expression::Column>>> {
    Vec::new()
}

// go: BaseLogicalPlan.Self L1 [M-SELF]
// go: BaseLogicalPlan.SetSelf L1 [M-SELF]
// Self / SetSelf: the back-pointer is gone (M-SELF); the node's own arena id is the `this`
// argument of every method that needs it.

impl BaseLogicalPlan {
    /// SetFDs sets the FDSet of BaseLogicalPlan.
    // go: BaseLogicalPlan.SetFDs L1
    pub fn set_fds(&mut self, fd: FDSet) {
        self.fd_set = Some(fd);
    }

    /// FDs returns the FDSet of BaseLogicalPlan.
    // go: BaseLogicalPlan.FDs L1
    pub fn fds(&self) -> Option<&FDSet> {
        self.fd_set.as_ref()
    }
}

/// NewBaseLogicalPlan is the basic constructor of BaseLogicalPlan.
// go: NewBaseLogicalPlan L1 [M-SELF, M-CTX]
pub fn new_base_logical_plan(
    ctx: &PlanCtx<'_>,
    tp: &'static str,
    qb_offset: isize,
) -> BaseLogicalPlan {
    BaseLogicalPlan {
        plan: baseimpl::new_base_plan(ctx, tp, qb_offset),
        max_one_row: false,
        children: Vec::new(),
        fd_set: None,
    }
}
