//! The plan interfaces of `pkg/planner/core/base/plan_base.go` in N1's representation.
//!
//! - `base.LogicalPlan` is the [`LogicalPlan`] trait. Nodes live in the [`PlanArena`] and
//!   refer to each other by [`PlanId`] (`M-PLAN`). Each Go interface method becomes a trait
//!   method `fn xxx(&mut self, ctx: &mut PlanCtx<'_>, this: PlanId, ...)` plus a dispatch
//!   function of the same name ([`crate::logical_dispatch!`]); `this` is the node's own id
//!   (Go's `return p` is `Ok(this)`).
//! - Go's `BaseLogicalPlan.self` back-pointer and struct embedding become trait default
//!   methods plus the accessors `base()` / `schema_producer()` (`M-SELF`, N1 §3.7), generated
//!   by [`crate::logical_plan_boilerplate!`].
//! - `base.PhysicalPlan` is the [`PhysicalPlan`] trait over `Arc` trees (N1 §3.4).
//!
//! The Go methods of `BaseLogicalPlan` / `LogicalSchemaProducer` are ported in
//! `logicalop/base_logical_plan.rs` / `logicalop/logical_schema_producer.rs`; the trait's
//! default methods dispatch to them.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::kv::StoreType;
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_execdetails::tracing::opt_trace::PlanTrace;
use tidb_expression::{Column, CorrelatedColumn, ExprRef, Schema};
use tidb_sessionctx::planctx::BuildPBContext;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_types::field_name::NameSlice;

use crate::arena::{PlanArena, PlanId};
use crate::core::task_base::Task;
use crate::logicalop::base_logical_plan::TaskMap;
use crate::logicalop::{self, BaseLogicalPlan, LogicalSchemaProducer};
use crate::physicalop::PhysicalPlanRef;
use crate::physicalop::base_physical_plan::{self, BasePhysicalPlan};
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo, TaskType};
use crate::util::costusage::CostVer2;
use crate::util::optimizetrace::{LogicalOptimizeOp, PhysicalOptimizeOp, PlanCostOption};
use tidb_sessionctx::planbase::PlanCounterTp;

/// Logical operator kinds, for Go's `switch x := p.(type)` (`M-IFACE`, N1 §6.2). Variants
/// are added with the operators.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum LogicalKind {
    /// `*logicalop.DataSource`.
    DataSource,
    /// `*logicalop.LogicalSelection`.
    Selection,
    /// `*logicalop.LogicalProjection`.
    Projection,
    /// `*logicalop.LogicalLimit`.
    Limit,
    /// `*logicalop.LogicalSort`.
    Sort,
    /// `*logicalop.LogicalTopN`.
    TopN,
    /// `*logicalop.LogicalTableDual`.
    TableDual,
    /// `*logicalop.LogicalAggregation`.
    Aggregation,
    /// `*logicalop.LogicalWindow`.
    Window,
    /// `*logicalop.LogicalJoin`.
    Join,
    /// `*logicalop.LogicalApply`.
    Apply,
    /// `*logicalop.LogicalMaxOneRow`.
    MaxOneRow,
    /// `*logicalop.LogicalLock`.
    Lock,
    /// `*logicalop.LogicalMemTable`.
    MemTable,
    /// `*logicalop.LogicalShow`.
    Show,
    /// `*logicalop.LogicalShowDDLJobs`.
    ShowDDLJobs,
    /// `*logicalop.LogicalUnionAll`.
    UnionAll,
    /// `*logicalop.LogicalUnionScan`.
    UnionScan,
    /// `*logicalop.LogicalCTE`.
    CTE,
    /// `*logicalop.LogicalCTETable`.
    CTETable,
    /// `*logicalop.LogicalExpand`.
    Expand,
}

/// Physical operator kinds (`M-IFACE`). Variants are added with the operators.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PhysicalKind {
    /// `*PointGetPlan`.
    PointGet,
    /// `*BatchPointGetPlan`.
    BatchPointGet,
    /// `*PhysicalTableReader`.
    TableReader,
    /// `*PhysicalTableScan`.
    TableScan,
    /// `*PhysicalIndexReader`.
    IndexReader,
    /// `*PhysicalIndexLookUpReader`.
    IndexLookUpReader,
    /// `*PhysicalIndexMergeReader`.
    IndexMergeReader,
    /// `*PhysicalIndexScan`.
    IndexScan,
    /// `*PhysicalLocalIndexLookUp`.
    LocalIndexLookUp,
    /// `*PhysicalSelection`.
    Selection,
    /// `*PhysicalProjection`.
    Projection,
    /// `*PhysicalLimit`.
    Limit,
    /// `*PhysicalSort`.
    Sort,
    /// `*PhysicalTopN`.
    TopN,
    /// `*PhysicalTableDual`.
    TableDual,
    /// `*NominalSort`.
    NominalSort,
    /// `*PhysicalHashAgg`.
    HashAgg,
    /// `*PhysicalStreamAgg`.
    StreamAgg,
    /// `*PhysicalHashJoin`.
    HashJoin,
    /// `*PhysicalMergeJoin`.
    MergeJoin,
    /// `*PhysicalIndexJoin`.
    IndexJoin,
    /// `*PhysicalIndexHashJoin`.
    IndexHashJoin,
    /// `*PhysicalIndexMergeJoin`.
    IndexMergeJoin,
    /// `*PhysicalApply`.
    Apply,
    /// `*PhysicalMaxOneRow`.
    MaxOneRow,
    /// `*PhysicalUnionScan`.
    UnionScan,
    /// `*PhysicalExpand`.
    Expand,
    /// `*Simple`.
    Simple,
    /// `*Set`.
    Set,
    /// `*Prepare`.
    Prepare,
    /// `*Deallocate`.
    Deallocate,
    /// `*DDL` (session-only hypothetical index DDL).
    DDL,
    /// `*Explain`.
    Explain,
    /// `*PhysicalMemTable`.
    MemTable,
    /// `*PhysicalTableSample`.
    TableSample,
    /// `*PhysicalShow`.
    Show,
    /// `*PhysicalShowDDLJobs`.
    ShowDDLJobs,
    /// `*ShowDDL`.
    ShowDDL,
    /// `*ShowDDLJobQueries`.
    ShowDDLJobQueries,
    /// `*ShowDDLJobQueriesWithRange`.
    ShowDDLJobQueriesWithRange,
    /// `*AdminShowBDRRole`.
    AdminShowBDRRole,
    /// `*ShowSlow`.
    ShowSlow,
    /// `*ReloadExprPushdownBlacklist`.
    ReloadExprPushdownBlacklist,
    /// `*ReloadOptRuleBlacklist`.
    ReloadOptRuleBlacklist,
    /// `*SQLBindPlan`.
    SQLBindPlan,
    /// `*ShowNextRowID`.
    ShowNextRowID,
    /// `*Trace`.
    Trace,
    /// `*PhysicalUnionAll`.
    UnionAll,
    /// `*PhysicalCTE`.
    CTE,
    /// `*CTEDefinition`.
    CTEDefinition,
    /// `*PhysicalCTETable`.
    CTETable,
    /// `*PhysicalWindow`.
    Window,
    /// `*PhysicalShuffle`.
    Shuffle,
    /// `*PhysicalShuffleReceiverStub`.
    ShuffleReceiverStub,
    /// `*ScalarSubqueryEvalCtx`.
    ScalarSubQuery,
}

/// The map of `ReplaceExprColumns` / projection elimination: `string(col.HashCode())` →
/// column.
pub type ReplaceMap = HashMap<Vec<u8>, Arc<Column>>;

/// LogicalPlan is a tree of logical operators (`base.LogicalPlan`).
///
/// The default methods are Go's promoted methods of `BaseLogicalPlan` /
/// `LogicalSchemaProducer`: each one dispatches to the ported function in
/// `logicalop/base_logical_plan.rs` or `logicalop/logical_schema_producer.rs`, and an
/// operator overrides the ones Go overrides. A method that changes the tree takes the node's
/// own id `this` (Go's `p.self`) and returns the new root; call it on a node in the arena
/// through the dispatch function of the same name below (N1 §4).
pub trait LogicalPlan: Any + Send {
    // ---- per-type boilerplate (M-IFACE / M-SELF), generated by logical_plan_boilerplate! ----

    /// The operator kind (`M-IFACE`).
    // glue: N1
    fn kind(&self) -> LogicalKind;
    /// For type assertions.
    // glue: N1
    fn as_any(&self) -> &dyn Any;
    /// For type assertions.
    // glue: N1
    fn as_any_mut(&mut self) -> &mut dyn Any;
    /// The embedded `BaseLogicalPlan`.
    // glue: N1 (Go struct embedding)
    fn base(&self) -> &BaseLogicalPlan;
    /// The embedded `BaseLogicalPlan`.
    // glue: N1 (Go struct embedding)
    fn base_mut(&mut self) -> &mut BaseLogicalPlan;
    /// The embedded `LogicalSchemaProducer`, for operators that embed one.
    // glue: N1 (Go struct embedding)
    fn schema_producer(&self) -> Option<&LogicalSchemaProducer> {
        None
    }
    /// The embedded `LogicalSchemaProducer`, for operators that embed one.
    // glue: N1 (Go struct embedding)
    fn schema_producer_mut(&mut self) -> Option<&mut LogicalSchemaProducer> {
        None
    }

    // ---- base.Plan ----

    /// Go's plan id (`Plan.ID()`), not the arena index (N1 §3.6).
    // glue: dispatch (Go baseimpl.Plan.ID)
    fn id(&self) -> i32 {
        self.base().plan.id()
    }

    /// `Plan.TP()`.
    // glue: dispatch (Go baseimpl.Plan.TP)
    fn tp(&self) -> &'static str {
        self.base().plan.tp()
    }

    /// `Plan.QueryBlockOffset()`.
    // glue: dispatch (Go baseimpl.Plan.QueryBlockOffset)
    fn query_block_offset(&self) -> isize {
        self.base().plan.query_block_offset()
    }

    /// `ExplainInfo()`. An `Err` is a boundary stub: the expression's EXPLAIN text is
    /// block D10.9.
    // glue: dispatch (Go BaseLogicalPlan.ExplainInfo)
    fn explain_info(&self, ctx: &PlanCtx<'_>) -> Result<String, Error> {
        let _ = ctx;
        Ok(logicalop::base_logical_plan::explain_info())
    }

    /// `Children()`.
    // glue: dispatch (Go BaseLogicalPlan.Children)
    fn children(&self) -> &[PlanId] {
        self.base().children()
    }

    /// `p.Children()[i] = ...` (Go writes through the returned slice).
    // glue: accessor (Go writes through the slice BaseLogicalPlan.Children returns)
    fn children_mut(&mut self) -> &mut [PlanId] {
        &mut self.base_mut().children
    }

    /// `SetChildren`.
    // glue: dispatch (Go BaseLogicalPlan.SetChildren)
    fn set_children(&mut self, children: Vec<PlanId>) {
        self.base_mut().set_children(children);
    }

    /// `SetChild`.
    // glue: dispatch (Go BaseLogicalPlan.SetChild)
    fn set_child(&mut self, i: usize, child: PlanId) {
        self.base_mut().set_child(i, child);
    }

    /// `Schema()`: `BaseLogicalPlan` returns its child's schema, `LogicalSchemaProducer` its
    /// own (lazily cloned from the only child).
    // glue: dispatch (Go BaseLogicalPlan.Schema / LogicalSchemaProducer.Schema)
    fn schema<'a>(&'a self, arena: &'a PlanArena) -> &'a Schema {
        match self.schema_producer() {
            Some(sp) => sp.schema(self.children(), arena),
            None => logicalop::base_logical_plan::schema(self.base(), arena),
        }
    }

    /// `p.Schema()` for writing (Go writes through the returned `*Schema`): the own schema,
    /// or the child's for operators without one (N1 §3.3, `PlanArena::schema_mut`).
    // glue: accessor (Go writes through the *Schema Schema() returns)
    fn schema_mut<'a>(&'a mut self, arena: &'a mut PlanArena) -> &'a mut Schema {
        if self.schema_producer().is_some() {
            self.schema_producer()
                .expect("producer")
                .schema(self.children(), arena);
            return self
                .schema_producer_mut()
                .expect("producer")
                .schema_cell_mut();
        }
        let child = self.children()[0];
        arena.schema_mut(child)
    }

    /// `OutputNames()`.
    // glue: dispatch (Go BaseLogicalPlan.OutputNames / LogicalSchemaProducer.OutputNames)
    fn output_names<'a>(&'a self, arena: &'a PlanArena) -> &'a NameSlice {
        match self.schema_producer() {
            Some(sp) => sp.output_names(self.children(), arena),
            None => logicalop::base_logical_plan::output_names(self.base(), arena),
        }
    }

    /// `ReplaceExprColumns` (Go's `baseimpl.Plan` does nothing).
    // glue: dispatch (Go baseimpl.Plan.ReplaceExprColumns)
    fn replace_expr_columns(&mut self, replace: &ReplaceMap) {
        let _ = replace;
    }

    // ---- base.LogicalPlan ----

    /// `HashCode`. An `Err` is a boundary stub (see the operators).
    // glue: dispatch (Go BaseLogicalPlan.HashCode)
    fn hash_code(&self) -> Result<Vec<u8>, Error> {
        Ok(self.base().hash_code())
    }

    /// `PredicatePushDown`: returns the predicates that stay above and the new root. An
    /// `Err` is a boundary stub (Go returns no error).
    // glue: dispatch (Go BaseLogicalPlan.PredicatePushDown)
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<ExprRef>,
        opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        logicalop::base_logical_plan::predicate_push_down(self, ctx, this, predicates, opt)
    }

    /// `PruneColumns`: returns the new root.
    // glue: dispatch (Go BaseLogicalPlan.PruneColumns)
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        logicalop::base_logical_plan::prune_columns(self, ctx, this, parent_used_cols, opt)
    }

    /// `BuildKeyInfo`: builds unique/not-null key info and `maxOneRow` on this node.
    /// Returns `Err` on `N0` synchronous SIEVE cache miss (`ErrLatestTableNotResident`) or
    /// metadata / boundary errors from `DataSource::build_key_info` (`L2`).
    // glue: dispatch (Go BaseLogicalPlan.BuildKeyInfo / LogicalSchemaProducer.BuildKeyInfo)
    fn build_key_info(&mut self, ctx: &mut PlanCtx<'_>, _this: PlanId) -> Result<(), Error> {
        if self.schema_producer().is_some() {
            logicalop::logical_schema_producer::build_key_info(self, &mut ctx.arena);
        } else {
            logicalop::base_logical_plan::build_key_info(self, &ctx.arena);
        }
        Ok(())
    }

    /// `PushDownTopN`: `top_n` is a `LogicalTopN` in the arena (Go's `nil` is `None`);
    /// returns the new root. An `Err` is a boundary stub (Go returns no error).
    // glue: dispatch (Go BaseLogicalPlan.PushDownTopN)
    fn push_down_top_n(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        top_n: Option<PlanId>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        logicalop::base_logical_plan::push_down_top_n(self, ctx, this, top_n, opt)
    }

    /// `DeriveTopN`.
    // glue: dispatch (Go BaseLogicalPlan.DeriveTopN)
    fn derive_top_n(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        logicalop::base_logical_plan::derive_top_n(self, ctx, this, opt)
    }

    /// `PredicateSimplification`.
    // glue: dispatch (Go BaseLogicalPlan.PredicateSimplification)
    fn predicate_simplification(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        logicalop::base_logical_plan::predicate_simplification(self, ctx, this, opt)
    }

    /// `ConstantPropagation` (only `LogicalJoin` does something; Go's `nil` is `None`).
    /// `this` is the node's own id (`M-SELF`: the join puts a selection above itself). An
    /// `Err` is a boundary stub (Go returns no error).
    // glue: dispatch (Go BaseLogicalPlan.ConstantPropagation)
    fn constant_propagation(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        parent: Option<PlanId>,
        current_child_idx: usize,
        opt: &LogicalOptimizeOp,
    ) -> Result<Option<PlanId>, Error> {
        let _ = (ctx, this, parent, current_child_idx, opt);
        Ok(logicalop::base_logical_plan::constant_propagation())
    }

    /// `PullUpConstantPredicates`.
    // glue: dispatch (Go BaseLogicalPlan.PullUpConstantPredicates)
    fn pull_up_constant_predicates(&self, ctx: &PlanCtx<'_>) -> Vec<ExprRef> {
        let _ = ctx;
        logicalop::base_logical_plan::pull_up_constant_predicates()
    }

    /// `ExhaustPhysicalPlans` generates all possible plans that can match the required
    /// property: Go's `(physicalPlans, hintCanWork, err)`. A nil slice is an empty `Vec`.
    /// Operators without their own implementation panic, as Go's `BaseLogicalPlan` does.
    // glue: dispatch (Go BaseLogicalPlan.ExhaustPhysicalPlans)
    fn exhaust_physical_plans(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        prop: &PhysicalProperty,
    ) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
        let _ = (ctx, this, prop);
        logicalop::base_logical_plan::exhaust_physical_plans()
    }

    /// `DeriveStats` derives statistic info for current plan node given child stats; Go
    /// also passes `selfSchema` and the children's schemas, which the operator reads from
    /// the arena.
    // glue: dispatch (Go BaseLogicalPlan.DeriveStats)
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        child_stats: &[Arc<StatsInfo>],
        col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<StatsInfo>, Error> {
        let _ = (this, col_groups);
        logicalop::base_logical_plan::derive_stats(self, &ctx.arena, child_stats)
    }

    /// `ExtractColGroups` extracts column groups from child operator whose DNVs are required
    /// by the current operator.
    // glue: dispatch (Go BaseLogicalPlan.ExtractColGroups)
    fn extract_col_groups(
        &self,
        arena: &PlanArena,
        col_groups: &[Vec<Arc<Column>>],
    ) -> Vec<Vec<Arc<Column>>> {
        let _ = (arena, col_groups);
        logicalop::base_logical_plan::extract_col_groups()
    }

    /// `PreparePossibleProperties` is only used for join and aggregation. Like group by a,b,c,
    /// all permutation of (a,b,c) is right. So we only need to know the column sets of the
    /// possible properties.
    // glue: dispatch (Go BaseLogicalPlan.PreparePossibleProperties)
    fn prepare_possible_properties(
        &mut self,
        arena: &PlanArena,
        children_properties: Vec<Vec<Vec<Arc<Column>>>>,
    ) -> Vec<Vec<Arc<Column>>> {
        let _ = (arena, children_properties);
        logicalop::base_logical_plan::prepare_possible_properties()
    }

    /// `FindBestTask` converts the logical plan to the physical plan. It's a new interface.
    /// It is called recursively from the parent to the children to create the result
    /// physical plan. `memo` is the side table of Go's `taskMap` (N1 §3.2).
    // glue: dispatch (Go BaseLogicalPlan.FindBestTask)
    fn find_best_task(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        memo: &mut TaskMap,
        prop: &PhysicalProperty,
        plan_counter: &mut PlanCounterTp,
        opt: &PhysicalOptimizeOp,
    ) -> Result<(Task, i64), Error> {
        logicalop::base_logical_plan::find_best_task(self, ctx, this, memo, prop, plan_counter, opt)
    }

    /// `ExtractCorrelatedCols`.
    // glue: dispatch (Go BaseLogicalPlan.ExtractCorrelatedCols)
    fn extract_correlated_cols(&self) -> Vec<Arc<CorrelatedColumn>> {
        logicalop::base_logical_plan::extract_correlated_cols()
    }

    /// `ExtractCorrelatedCols` with arena access (needed by `LogicalApply` to filter out
    /// columns already present in `children[0].schema()`).
    // glue: M-PLAN (Go LogicalApply.ExtractCorrelatedCols reads la.Children()[0].Schema())
    fn extract_correlated_cols_in(&self, _arena: &PlanArena) -> Vec<Arc<CorrelatedColumn>> {
        self.extract_correlated_cols()
    }

    /// `MaxOneRow`.
    // glue: dispatch (Go BaseLogicalPlan.MaxOneRow)
    fn max_one_row(&self) -> bool {
        self.base().max_one_row()
    }

    /// `CanPushToCop`.
    // glue: dispatch (Go BaseLogicalPlan.CanPushToCop)
    fn can_push_to_cop(&self, ctx: &PlanCtx<'_>, store_tp: StoreType) -> bool {
        logicalop::logical_plans_misc::can_push_to_cop_impl(self, ctx, store_tp, false)
    }

    /// `FDs`.
    // glue: dispatch (Go BaseLogicalPlan.FDs)
    fn fds(&self) -> Option<&crate::funcdep::FDSet> {
        self.base().fds()
    }

    /// `SetFDs`.
    // glue: dispatch (Go BaseLogicalPlan.SetFDs)
    fn set_fds(&mut self, fd: crate::funcdep::FDSet) {
        self.base_mut().set_fds(fd);
    }

    /// `ExtractFD`.
    // glue: dispatch (Go BaseLogicalPlan.ExtractFD)
    fn extract_fd(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
    ) -> Result<crate::funcdep::FDSet, Error> {
        logicalop::base_logical_plan::extract_fd(self, ctx, this)
    }

    /// `ConvertOuterToInnerJoin`. An `Err` is a boundary stub (Go returns no error).
    // glue: dispatch (Go BaseLogicalPlan.ConvertOuterToInnerJoin)
    fn convert_outer_to_inner_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<ExprRef>,
    ) -> Result<PlanId, Error> {
        logicalop::base_logical_plan::convert_outer_to_inner_join(self, ctx, this, predicates)
    }

    /// A stand-in interface method for the pinned-idiom tests (`idiom_tests.rs`): the shape of
    /// `PredicatePushDown` (process the child, replace it with the returned root, write own
    /// fields, return `this` or a new root). Test builds only.
    #[cfg(test)]
    fn push_down(
        &mut self,
        ctx: &mut crate::PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<String>,
    ) -> Result<PlanId, tidb_base::Error> {
        let _ = (ctx, predicates);
        Ok(this)
    }
}

// The dispatch functions of the interface methods that change the tree (N1 §4).

crate::logical_dispatch!(
    /// `p.PredicatePushDown(predicates, opt)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn predicate_push_down(predicates: Vec<ExprRef>, opt: &LogicalOptimizeOp)
        -> Result<(Vec<ExprRef>, PlanId), Error>
);
crate::logical_dispatch!(
    /// `p.PruneColumns(parentUsedCols, opt)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn prune_columns(parent_used_cols: Vec<Arc<Column>>, opt: &LogicalOptimizeOp)
        -> Result<PlanId, Error>
);
crate::logical_dispatch!(
    /// `p.PushDownTopN(topN, opt)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn push_down_top_n(top_n: Option<PlanId>, opt: &LogicalOptimizeOp)
        -> Result<PlanId, Error>
);
crate::logical_dispatch!(
    /// `p.DeriveTopN(opt)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn derive_top_n(opt: &LogicalOptimizeOp) -> Result<PlanId, Error>
);
crate::logical_dispatch!(
    /// `p.PredicateSimplification(opt)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn predicate_simplification(opt: &LogicalOptimizeOp) -> Result<PlanId, Error>
);
crate::logical_dispatch!(
    /// `p.ExhaustPhysicalPlans(prop)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn exhaust_physical_plans(prop: &PhysicalProperty)
        -> Result<(Vec<PhysicalPlanRef>, bool), Error>
);
crate::logical_dispatch!(
    /// `p.DeriveStats(childStats, ...)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn derive_stats(child_stats: &[Arc<StatsInfo>], col_groups: &[Vec<Arc<Column>>])
        -> Result<Arc<StatsInfo>, Error>
);
crate::logical_dispatch!(
    /// `p.FindBestTask(prop, planCounter, opt)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn find_best_task(memo: &mut TaskMap, prop: &PhysicalProperty,
        plan_counter: &mut PlanCounterTp, opt: &PhysicalOptimizeOp) -> Result<(Task, i64), Error>
);
crate::logical_dispatch!(
    /// `p.ConvertOuterToInnerJoin(predicates)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn convert_outer_to_inner_join(predicates: Vec<ExprRef>) -> Result<PlanId, Error>
);
crate::logical_dispatch!(
    /// `p.BuildKeyInfo(selfSchema, childSchema)` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn build_key_info() -> Result<(), Error>
);
crate::logical_dispatch!(
    /// `p.ExtractFD()` on a node in the arena.
    // glue: N1 (interface dispatch)
    pub fn extract_fd() -> Result<crate::funcdep::FDSet, Error>
);

/// `LogicalOptRule` (`base.LogicalOptRule`): a logical optimizing rule, which contains
/// decorrelation, predicate push down, column pruning, etc. The rule list and the driver
/// (`logicalOptimize`) are block D09.13 (VS1-24).
pub trait LogicalOptRule {
    /// `Optimize`: returns the new root and whether the plan changed.
    // glue: interface method of base.LogicalOptRule
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error>;
    /// `Name`.
    // glue: interface method of base.LogicalOptRule
    fn name(&self) -> &'static str;
}

/// AccessObject represents what is accessed by an operator (`base.AccessObject`,
/// `base/misc_base.go`). It corresponds to the "access object" column in an EXPLAIN
/// statement result. The implementations are in `core/access_object.rs`.
pub trait AccessObject: std::fmt::Debug {
    /// `String`.
    // glue: interface method of base.AccessObject
    fn to_string(&self) -> String;
    /// `NormalizedString`.
    // glue: interface method of base.AccessObject
    fn normalized_string(&self) -> String;
    /// `SetIntoPB` transforms itself into a protobuf message and sets it into the binary
    /// plan; `None` is Go's nil `*tipb.ExplainOperator`.
    // glue: interface method of base.AccessObject
    fn set_into_pb(&self, pb: Option<&mut tipb::ExplainOperator>);
}

/// PhysicalPlan is a tree of the physical operators (`base.PhysicalPlan`), shared as an
/// `Arc` tree from the start (N1 §3.4): `Send + Sync`, so a plan can go into the instance
/// plan cache and to executor workers as is.
///
/// Every operator embeds a [`BasePhysicalPlan`] (Go's struct embedding, `M-SELF`); the
/// per-type methods are generated by [`crate::physical_plan_boilerplate!`]. The default
/// methods are Go's promoted methods of `BasePhysicalPlan` / `baseimpl.Plan` (ported in
/// `physicalop/base_physical_plan.rs` and `baseimpl.rs`); an operator overrides the ones Go
/// overrides. `Attach2Task` is the dispatch function `core::task::attach2_task` over
/// [`PhysicalKind`] (the plan is passed as an owned `Arc`).
pub trait PhysicalPlan: Any + Send + Sync {
    // ---- per-type boilerplate (M-IFACE / M-SELF), generated by physical_plan_boilerplate! ----

    /// The operator kind (`M-IFACE`).
    // glue: N1
    fn kind(&self) -> PhysicalKind;
    /// For type assertions.
    // glue: N1
    fn as_any(&self) -> &dyn Any;
    /// For type assertions.
    // glue: N1
    fn as_any_mut(&mut self) -> &mut dyn Any;
    /// The node as a trait object (Go's `p.Self`), for the default methods.
    // glue: M-SELF
    fn as_dyn(&self) -> &dyn PhysicalPlan;
    /// The embedded `BasePhysicalPlan`.
    // glue: N1 (Go struct embedding)
    fn base_physical(&self) -> &BasePhysicalPlan;
    /// The embedded `BasePhysicalPlan`.
    // glue: N1 (Go struct embedding)
    fn base_physical_mut(&mut self) -> &mut BasePhysicalPlan;
    /// A shallow copy of this node: fields copied, children and expressions shared. Replaces
    /// Go's generated deep `CloneForPlanCache` for path copying (N1 §3.5).
    // glue: N1 §3.5
    fn clone_node(&self) -> PhysicalPlanRef;

    // ---- base.Plan ----

    /// `Schema()`.
    // glue: dispatch (Go BasePhysicalPlan.Schema)
    fn schema(&self) -> &Schema {
        self.base_physical().schema()
    }
    /// Frozen output `RetFieldTypes` (`Arc<[Arc<FieldType>]>`) populated once when this plan is
    /// finalized after optimization (`rs-native-opt`).
    // glue: immutable post-planning RetFieldTypes accessor (rs-native-opt)
    fn sealed_ret_field_types(&self) -> Option<&Arc<[Arc<tidb_parser::types::FieldType>]>> {
        self.base_physical().sealed_ret_field_types()
    }
    /// Freezes read-only execution metadata (`sealed_ret_field_types`, and `ChunkDecoderMeta`
    /// on point-get plans) once after planning completes (`rs-native-opt`).
    // glue: immutable post-planning execution metadata finalizer (rs-native-opt)
    fn seal_exec_meta(&self) {
        self.base_physical().seal_ret_field_types(self.schema());
    }
    /// Seals this node into the instance plan cache, consolidating immutable metadata (including
    /// `PhysicalSchemaProducer`'s schema when present) into one `Arc` (`rs-native-opt`).
    // glue: consolidated plan-cache node sealer (rs-native-opt)
    fn seal_node(&self) {
        self.base_physical().seal();
    }
    /// `SetSchema()` of the operators that own a schema (`physicalSchemaProducer`).
    /// `BasePhysicalPlan` has none: Go has no such method on it.
    // glue: dispatch (Go physicalSchemaProducer.SetSchema, VS1-10)
    fn set_schema(&mut self, schema: Schema) {
        let _ = schema;
        panic!("{} has no schema of its own", self.tp());
    }
    /// Go's plan id (`Plan.ID()`).
    // glue: dispatch (Go baseimpl.Plan.ID)
    fn id(&self) -> i32 {
        self.base_physical().plan.id()
    }
    /// `SetID`.
    // glue: dispatch (Go baseimpl.Plan.SetID)
    fn set_id(&mut self, id: i32) {
        self.base_physical_mut().plan.set_id(id);
    }
    /// `TP()`.
    // glue: dispatch (Go baseimpl.Plan.TP)
    fn tp(&self) -> &'static str {
        self.base_physical().plan.tp()
    }
    /// `ExplainID()`; `sc` is the statement context of Go's stored `ctx` (`M-CTX`).
    // glue: dispatch (Go baseimpl.Plan.ExplainID)
    fn explain_id(&self, sc: Option<&StatementContext>) -> String {
        self.base_physical().plan.explain_id(sc)
    }
    /// `ExplainInfo()`; `ctx` is Go's `p.SCtx()` (`M-CTX`).
    // glue: dispatch (Go BasePhysicalPlan.ExplainInfo)
    fn explain_info(&self, _ctx: &PlanCtx<'_>) -> String {
        self.base_physical().explain_info()
    }
    /// `ReplaceExprColumns`.
    // glue: dispatch (Go baseimpl.Plan.ReplaceExprColumns)
    fn replace_expr_columns(&mut self, replace: &HashMap<String, Arc<Column>>) {
        self.base_physical_mut().plan.replace_expr_columns(replace);
    }
    /// `StatsInfo()`.
    // glue: dispatch (Go baseimpl.Plan.StatsInfo)
    fn stats_info(&self) -> Option<&Arc<StatsInfo>> {
        self.base_physical().stats_info()
    }
    /// `OutputNames()`.
    // glue: dispatch (Go baseimpl.Plan.OutputNames)
    fn output_names(&self) -> NameSlice {
        self.base_physical().plan.output_names()
    }
    /// `SetOutputNames()`.
    // glue: dispatch (Go baseimpl.Plan.SetOutputNames)
    fn set_output_names(&mut self, names: NameSlice) {
        self.base_physical_mut().plan.set_output_names(names);
    }
    /// `QueryBlockOffset()`.
    // glue: dispatch (Go baseimpl.Plan.QueryBlockOffset)
    fn query_block_offset(&self) -> isize {
        self.base_physical().plan.query_block_offset()
    }
    /// `BuildPlanTrace()`; `ctx` is Go's `p.SCtx()` (`M-CTX`).
    // glue: dispatch (Go BasePhysicalPlan.BuildPlanTrace)
    fn build_plan_trace(&self, ctx: &PlanCtx<'_>) -> PlanTrace {
        base_physical_plan::build_plan_trace(self.as_dyn(), ctx)
    }
    /// `CloneForPlanCache()`; Go's `(nil, false)` is `None`.
    // glue: dispatch (Go baseimpl.Plan.CloneForPlanCache)
    fn clone_for_plan_cache(&self) -> Option<PhysicalPlanRef> {
        // baseimpl.Plan's answer, (nil, false), for any operator that does not override it.
        self.base_physical().plan.clone_for_plan_cache()?;
        None
    }

    /// Whether the plan can go into the instance plan cache (Go: its `CloneForPlanCache`
    /// succeeds). `false` by default, as Go's `baseimpl.Plan.CloneForPlanCache`: only the
    /// operators Go generates a clone for override it (A3 spec §3.3).
    // glue: dispatch (Go baseimpl.Plan.CloneForPlanCache's success, A3 spec §3.3)
    fn instance_cacheable(&self) -> bool {
        false
    }

    // ---- base.PhysicalPlan ----

    /// `GetPlanCostVer1`; `ctx` is Go's `p.SCtx()` (`M-CTX`).
    // glue: dispatch (Go BasePhysicalPlan.GetPlanCostVer1)
    fn get_plan_cost_ver1(
        &self,
        ctx: &PlanCtx<'_>,
        task_type: TaskType,
        option: &PlanCostOption,
    ) -> Result<f64, Error> {
        self.base_physical()
            .get_plan_cost_ver1(ctx, task_type, option)
    }
    /// `GetPlanCostVer2`; `ctx` is Go's `p.SCtx()` (`M-CTX`). The operators of the cost model
    /// (`core/plan_cost_ver2.rs`) override it.
    // glue: dispatch (Go BasePhysicalPlan.GetPlanCostVer2)
    fn get_plan_cost_ver2(
        &self,
        ctx: &PlanCtx<'_>,
        task_type: TaskType,
        option: &PlanCostOption,
    ) -> Result<CostVer2, Error> {
        self.base_physical()
            .get_plan_cost_ver2(ctx, task_type, option)
    }
    /// `ToPB`.
    // glue: dispatch (Go BasePhysicalPlan.ToPB)
    fn to_pb(&self, ctx: &BuildPBContext, store_type: StoreType) -> Result<tipb::Executor, Error> {
        self.base_physical().to_pb(ctx, store_type)
    }
    /// `GetChildReqProps`.
    // glue: dispatch (Go BasePhysicalPlan.GetChildReqProps)
    fn get_child_req_props(&self, idx: isize) -> Option<&Arc<PhysicalProperty>> {
        self.base_physical().get_child_req_props(idx)
    }
    /// `StatsCount`.
    // glue: dispatch (Go BasePhysicalPlan.StatsCount)
    fn stats_count(&self) -> f64 {
        self.base_physical().stats_count()
    }
    /// `ExtractCorrelatedCols`.
    // glue: dispatch (Go BasePhysicalPlan.ExtractCorrelatedCols)
    fn extract_correlated_cols(&self) -> Vec<Arc<CorrelatedColumn>> {
        self.base_physical().extract_correlated_cols()
    }
    /// `Children()`.
    // glue: dispatch (Go BasePhysicalPlan.Children)
    fn children(&self) -> &[PhysicalPlanRef] {
        self.base_physical().children()
    }
    /// `p.Children()[i] = ...`; use [`crate::map_children`] to rewrite children.
    // glue: accessor (Go writes through the slice BasePhysicalPlan.Children returns)
    fn children_mut(&mut self) -> &mut Vec<PhysicalPlanRef> {
        &mut self.base_physical_mut().children
    }
    /// `SetChildren`.
    // glue: dispatch (Go BasePhysicalPlan.SetChildren)
    fn set_children(&mut self, children: Vec<PhysicalPlanRef>) {
        self.base_physical_mut().set_children(children);
    }
    /// `SetChild`.
    // glue: dispatch (Go BasePhysicalPlan.SetChild)
    fn set_child(&mut self, i: isize, child: PhysicalPlanRef) {
        self.base_physical_mut().set_child(i, child);
    }
    /// `ResolveIndices`; `ctx` is Go's `p.SCtx()` (`M-CTX`).
    // glue: dispatch (Go BasePhysicalPlan.ResolveIndices)
    fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.base_physical_mut().resolve_indices(ctx)
    }
    /// `SetStats`.
    // glue: dispatch (Go baseimpl.Plan.SetStats)
    fn set_stats(&mut self, s: Option<Arc<StatsInfo>>) {
        self.base_physical_mut().plan.set_stats(s);
    }
    /// `ExplainNormalizedInfo`; `ctx` is Go's `p.SCtx()` (`M-CTX`).
    // glue: dispatch (Go BasePhysicalPlan.ExplainNormalizedInfo)
    fn explain_normalized_info(&self, _ctx: &PlanCtx<'_>) -> String {
        self.base_physical().explain_normalized_info()
    }
    /// `Clone`.
    // glue: dispatch (Go BasePhysicalPlan.Clone)
    fn clone_plan(&self) -> Result<PhysicalPlanRef, Error> {
        base_physical_plan::clone_plan(self.as_dyn())
    }
    /// `AppendChildCandidate`; `ctx` is Go's `p.SCtx()` (`M-CTX`).
    // glue: dispatch (Go BasePhysicalPlan.AppendChildCandidate)
    fn append_child_candidate(&self, ctx: &PlanCtx<'_>, op: &PhysicalOptimizeOp) {
        base_physical_plan::append_child_candidate(self.as_dyn(), ctx, op);
    }
    /// `MemoryUsage`.
    // glue: dispatch (Go BasePhysicalPlan.MemoryUsage)
    fn memory_usage(&self) -> i64 {
        self.base_physical().memory_usage()
    }
    /// `SetProbeParents`.
    // glue: dispatch (Go BasePhysicalPlan.SetProbeParents)
    fn set_probe_parents(
        &mut self,
        probe_parents: Vec<crate::physicalop::base_physical_plan::ProbeParent>,
    ) {
        self.base_physical_mut().set_probe_parents(probe_parents);
    }
    /// `GetEstRowCountForDisplay`.
    // glue: dispatch (Go BasePhysicalPlan.GetEstRowCountForDisplay)
    fn get_est_row_count_for_display(&self) -> f64 {
        self.base_physical().get_est_row_count_for_display()
    }
    /// `GetActualProbeCnt`.
    // glue: dispatch (Go BasePhysicalPlan.GetActualProbeCnt)
    fn get_actual_probe_cnt(&self, stats_coll: &RuntimeStatsColl) -> i64 {
        self.base_physical().get_actual_probe_cnt(stats_coll)
    }
}
