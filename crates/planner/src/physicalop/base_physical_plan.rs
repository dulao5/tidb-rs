//! go-file: pkg/planner/core/operator/physicalop/base_physical_plan.go
//!
//! `BasePhysicalPlan`, the structure every physical operator embeds, in N1's representation:
//!
//! - Go's `Self base.PhysicalPlan` back-pointer is gone (`M-SELF`): the methods that call
//!   back into the concrete operator (`p.Self.TP()`, `child.ResolveIndices()`) are the
//!   [`PhysicalPlan`] trait's default methods, which dispatch to the functions here with the
//!   node as `&dyn PhysicalPlan`; the ones that only read embedded fields are methods of
//!   [`BasePhysicalPlan`].
//! - Children are `Arc`s (N1 §3.4). `ResolveIndices` changes children and reaches them with
//!   [`make_mut_plan`] (in place while the statement owns the tree).
//! - The cost memo (`PlanCostInit` / `PlanCost` / `PlanCostVer2`) is written through `&self`:
//!   in `FindBestTask` a child is shared by many candidates and the `taskMap`, and Go fills
//!   the memo once on the shared node for all of them. Writing through `make_mut_plan` would
//!   copy every shared node on the costed path and leave the memo on the copy (review of
//!   #223). The memo is a `parking_lot::Mutex<PlanCostCache>` (`M-LOCK`): the node must stay
//!   `Sync`; `CostFlagRecalculate` overwrites a filled memo, which rules out `OnceLock`; the
//!   memo holds a `CostVer2` (a float and an `Arc` trace), too large for atomics; the lock is
//!   uncontended (one planning task) and never held while children are costed.
//! - `childrenReqProps []*PhysicalProperty` (nil entries allowed) is
//!   `Vec<Option<Arc<PhysicalProperty>>>`.
//! - `probeParents` (the IndexJoin / Apply operators above this one) keeps Go's type; nothing
//!   sets it before `propagateProbeParents` (D09.13, VS1-24), which decides how to refer to
//!   ancestors without a cycle (N1 §3.4: no parent pointers, no `Weak`).
//! - The context argument of `Clone` / `CloneWithSelf` / `CloneForPlanCacheWithSelf`
//!   (`newCtx`) is dropped (`M-CTX`, the node keeps none).

use std::sync::{Arc, OnceLock};

use tidb_base::kv::StoreType;
use tidb_base::{Error, errors};
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_execdetails::tracing::opt_trace::{CandidatePlanTrace, PlanTrace};
use tidb_expression::{CorrelatedColumn, Schema};
use tidb_sessionctx::planctx::BuildPBContext;
use tidb_types::CowVec;

use parking_lot::Mutex;

use super::{PhysicalPlanRef, make_mut_plan};
use crate::base::PhysicalPlan;
use crate::baseimpl::{self, Plan};
use crate::core::plan::{
    get_actual_probe_cnt_from_probe_parents, get_estimated_probe_cnt_from_probe_parents,
};
use crate::core::task::attach_plan2_task;
use crate::core::task_base::Task;
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, TaskType};
use crate::util::costusage::{
    CostFlagRecalculate, CostVer2, has_cost_flag, new_zero_cost_ver2, sum_cost_ver2, trace_cost,
};
use crate::util::optimizetrace::{PhysicalOptimizeOp, PlanCostOption};

/// `size.SizeOfSlice`.
const SIZE_OF_SLICE: i64 = 24;
/// `size.SizeOfPointer`.
const SIZE_OF_POINTER: i64 = 8;
/// `size.SizeOfInterface`.
const SIZE_OF_INTERFACE: i64 = 16;
/// `size.SizeOfFloat64`.
const SIZE_OF_FLOAT64: i64 = 8;
/// `size.SizeOfUint64`.
const SIZE_OF_UINT64: i64 = 8;
/// `size.SizeOfBool`.
const SIZE_OF_BOOL: i64 = 1;

/// Go's `PlanCostInit`, `PlanCost` and `PlanCostVer2` fields of `BasePhysicalPlan`: the cost
/// memo `GetPlanCostVer1/2` fill.
#[derive(Clone, Debug, Default)]
pub struct PlanCostCache {
    /// PlanCostInit.
    pub plan_cost_init: bool,
    /// PlanCost.
    pub plan_cost: f64,
    /// PlanCostVer2.
    pub plan_cost_ver2: CostVer2,
}

/// Frozen read-only metadata shared across path-copied clones of a sealed cached plan node
/// (`rs-native-opt`). Consolidates `cost`, `stats`, `children_req_props`, `ret_field_types`,
/// and `row_decoder_meta` behind a single `Arc` so `plan_cache_rebuild` bounces 1 refcount
/// instead of 3–4 per path-copied node.
// glue: consolidated immutable sealed node metadata for plan_cache_rebuild (rs-native-opt)
#[derive(Debug)]
pub(crate) struct SealedNodeMeta {
    pub(crate) cost: PlanCostCache,
    pub(crate) stats: Option<Arc<crate::property::StatsInfo>>,
    pub(crate) children_req_props: CowVec<Option<Arc<PhysicalProperty>>>,
    pub(crate) schema: Option<Arc<Schema>>,
    pub(crate) ret_field_types: Option<Arc<[Arc<tidb_parser::types::FieldType>]>>,
    pub(crate) row_decoder_meta: Option<Arc<tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta>>,
}

/// BasePhysicalPlan is the common structure that used in physical plan.
#[derive(Debug, Default)]
pub struct BasePhysicalPlan {
    /// The embedded `baseimpl.Plan`.
    pub plan: Plan,

    children_req_props: CowVec<Option<Arc<PhysicalProperty>>>,
    /// children.
    pub children: Vec<PhysicalPlanRef>,

    /// used by the new cost interface: `PlanCostInit`, `PlanCost`, `PlanCostVer2`. Written
    /// through `&self` (see the module doc), never on a sealed node.
    // interior: (c) the cost memo (A3 spec §3.6: not written once the node is sealed)
    pub cost: Mutex<PlanCostCache>,

    /// Consolidated immutable snapshot populated by [`Self::seal`] before publication into the
    /// instance plan cache; clones of a sealed node share this single `Arc` (`rs-native-opt`).
    // interior: (a) written once in seal() before publication, read lock-free afterwards
    sealed_node_meta: OnceLock<Arc<SealedNodeMeta>>,

    /// Frozen output `RetFieldTypes` (`Arc<[Arc<FieldType>]>`) populated on non-cached finalized
    /// plans via `seal_exec_meta_tree` (`rs-native-opt`). For cached sealed plans, consolidated
    /// inside `sealed_node_meta`.
    // interior: (a) written once after planning completes, immutable afterwards
    sealed_ret_field_types: OnceLock<Arc<[Arc<tidb_parser::types::FieldType>]>>,

    /// Frozen [`tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta`] populated on non-cached
    /// finalized `PointGetPlan` / `BatchPointGetPlan` (`rs-native-opt`). For cached sealed plans,
    /// consolidated inside `sealed_node_meta`.
    // interior: (a) written once after planning completes, immutable afterwards
    sealed_row_decoder_meta: OnceLock<Arc<tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta>>,

    /// Set when the plan goes into the instance plan cache (A3 spec §3.6): from then on the
    /// node is shared by sessions, and a cost computed on it is returned without being
    /// written into the memo (Go writes it into a clone it then drops). A copy made by
    /// `clone_node` is not sealed.
    // interior: (a) written once before the plan is published, read afterwards
    sealed: std::sync::atomic::AtomicBool,

    /// probeParents records the IndexJoins and Applys with this operator in their inner children.
    /// Please see comments in op.PhysicalPlan for details.
    probe_parents: Vec<ProbeParent>,

    /// Only for MPP. If TiFlashFineGrainedShuffleStreamCount > 0:
    /// 1. For ExchangeSender, means its output will be partitioned by hash key.
    /// 2. For ExchangeReceiver/Window/Sort, means its input is already partitioned.
    pub tiflash_fine_grained_shuffle_stream_count: u64,
}

/// One of Go's `probeParents`: an Apply or an index join that has the operator in its inner
/// child. Go keeps the parent node; only its type and its outer child's plan id and
/// statistics are read (`getEstimatedProbeCntFromProbeParents`,
/// `getActualProbeCntFromProbeParents`), so those are kept, not an `Arc` of the parent,
/// which would make a cycle through the parent's inner child (the optimizer spec D09.13,
/// the probe parents decision).
#[derive(Clone, Debug)]
pub struct ProbeParent {
    /// The parent's type.
    pub kind: crate::base::PhysicalKind,
    /// `pp.Children()[1-join.getInnerChildIdx()].ID()`.
    pub outer_child_id: i32,
    /// `pp.Children()[1-join.getInnerChildIdx()].StatsInfo()`.
    pub outer_child_stats: Option<Arc<crate::property::StatsInfo>>,
}

impl Clone for BasePhysicalPlan {
    /// Go's struct copy: the cost memo is copied with the other fields.
    // glue: Clone of a struct with a lock (Go copies the fields; lock-free on sealed nodes)
    fn clone(&self) -> BasePhysicalPlan {
        self.clone_with_children(self.children.clone())
    }
}

impl BasePhysicalPlan {
    /// Structural path-copy clone replacing `children` directly, avoiding cloning and immediately
    /// dropping the old child `Arc`s during plan-cache rebuild (`rs-native-opt`).
    // glue: copy-on-write path-copy helper replacing children without cloning old children (rs-native-opt)
    pub(crate) fn clone_with_children(&self, children: Vec<PhysicalPlanRef>) -> BasePhysicalPlan {
        if let Some(meta) = self.sealed_node_meta.get() {
            let sealed_ret_field_types = if !self.is_sealed()
                && let Some(fts) = self.sealed_ret_field_types.get()
            {
                OnceLock::from(Arc::clone(fts))
            } else {
                OnceLock::new()
            };
            let sealed_row_decoder_meta = if !self.is_sealed()
                && let Some(dm) = self.sealed_row_decoder_meta.get()
            {
                OnceLock::from(Arc::clone(dm))
            } else {
                OnceLock::new()
            };
            let cost = if self.is_sealed() {
                meta.cost.clone()
            } else {
                self.cost.lock().clone()
            };
            return BasePhysicalPlan {
                plan: self.plan.clone_without_stats(),
                children_req_props: self.children_req_props.clone(),
                children,
                cost: Mutex::new(cost),
                sealed_node_meta: OnceLock::from(Arc::clone(meta)),
                sealed_ret_field_types,
                sealed_row_decoder_meta,
                sealed: std::sync::atomic::AtomicBool::new(false),
                probe_parents: self.probe_parents.clone(),
                tiflash_fine_grained_shuffle_stream_count: self
                    .tiflash_fine_grained_shuffle_stream_count,
            };
        }
        let cost = self.cost.lock().clone();
        let sealed_ret_field_types = match self.sealed_ret_field_types.get() {
            Some(fts) => OnceLock::from(Arc::clone(fts)),
            None => OnceLock::new(),
        };
        let sealed_row_decoder_meta = match self.sealed_row_decoder_meta.get() {
            Some(meta) => OnceLock::from(Arc::clone(meta)),
            None => OnceLock::new(),
        };
        BasePhysicalPlan {
            plan: self.plan.clone(),
            children_req_props: self.children_req_props.clone(),
            children,
            cost: Mutex::new(cost),
            sealed_node_meta: OnceLock::new(),
            sealed_ret_field_types,
            sealed_row_decoder_meta,
            sealed: std::sync::atomic::AtomicBool::new(false),
            probe_parents: self.probe_parents.clone(),
            tiflash_fine_grained_shuffle_stream_count: self
                .tiflash_fine_grained_shuffle_stream_count,
        }
    }
}

impl std::fmt::Debug for dyn PhysicalPlan {
    // glue: Debug of a plan node (its explain id)
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.explain_id(None))
    }
}

// ******************************* start implementation of Plan interface *******************************

impl BasePhysicalPlan {
    /// Seals the node (A3 spec §3.6): it is in the instance plan cache.
    ///
    /// Freezes the current cost memo into `sealed_cost` before publishing `sealed = true`
    /// so concurrent cache hits read or clone the cost without locking `self.cost`
    /// (`rs-native-opt`).
    // glue: A3 spec §3.6
    pub fn seal(&self) {
        self.seal_with_schema(None);
    }

    /// Seals the node along with an optional `PhysicalSchemaProducer` `Arc<Schema>` so path-copied
    /// clones share `schema` inside the same `SealedNodeMeta` `Arc` (`rs-native-opt`).
    // glue: consolidated seal including PhysicalSchemaProducer schema (rs-native-opt)
    pub fn seal_with_schema(&self, schema: Option<Arc<Schema>>) {
        let _ = self.sealed_node_meta.get_or_init(|| {
            Arc::new(SealedNodeMeta {
                cost: self.cost.lock().clone(),
                stats: self.stats_info().cloned(),
                children_req_props: self.effective_children_req_props().clone(),
                schema,
                ret_field_types: self.sealed_ret_field_types().cloned(),
                row_decoder_meta: self.sealed_row_decoder_meta().cloned(),
            })
        });
        self.sealed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Returns the consolidated sealed metadata snapshot if present (`rs-native-opt`).
    // glue: heap-size accounting accessor for SealedNodeMeta (rs-native-opt)
    #[inline]
    pub(crate) fn sealed_node_meta(&self) -> Option<&Arc<SealedNodeMeta>> {
        self.sealed_node_meta.get()
    }

    /// Returns the frozen `PhysicalSchemaProducer` schema if consolidated inside `sealed_node_meta`
    /// (`rs-native-opt`).
    // glue: lock-free sealed schema accessor (rs-native-opt)
    #[inline]
    pub fn sealed_schema(&self) -> Option<&Arc<Schema>> {
        self.sealed_node_meta.get().and_then(|m| m.schema.as_ref())
    }

    /// Returns the node's `StatsInfo`, falling back to `sealed_node_meta` on path-copied clones
    /// of sealed plans (`rs-native-opt`).
    // glue: stats_info accessor supporting SealedNodeMeta (rs-native-opt)
    #[inline]
    pub fn stats_info(&self) -> Option<&Arc<crate::property::StatsInfo>> {
        self.plan
            .stats_info()
            .or_else(|| self.sealed_node_meta.get().and_then(|m| m.stats.as_ref()))
    }

    #[inline]
    fn effective_children_req_props(&self) -> &CowVec<Option<Arc<PhysicalProperty>>> {
        if !self.children_req_props.is_empty() {
            &self.children_req_props
        } else if let Some(m) = self.sealed_node_meta.get() {
            &m.children_req_props
        } else {
            &self.children_req_props
        }
    }

    /// Freezes this node's output `RetFieldTypes` once after planning is complete
    /// (`rs-native-opt`).
    // glue: immutable post-planning RetFieldTypes snapshot (rs-native-opt)
    pub fn seal_ret_field_types(&self, schema: &Schema) {
        if self
            .sealed_node_meta
            .get()
            .is_some_and(|m| m.ret_field_types.is_some())
        {
            return;
        }
        let _ = self.sealed_ret_field_types.get_or_init(|| {
            schema
                .columns
                .iter()
                .map(|c| Arc::clone(&c.ret_type))
                .collect()
        });
    }

    /// Returns the frozen output `RetFieldTypes` if this plan has been finalized (`rs-native-opt`).
    // glue: lock-free post-planning RetFieldTypes accessor (rs-native-opt)
    #[inline]
    pub fn sealed_ret_field_types(&self) -> Option<&Arc<[Arc<tidb_parser::types::FieldType>]>> {
        self.sealed_ret_field_types.get().or_else(|| {
            self.sealed_node_meta
                .get()
                .and_then(|m| m.ret_field_types.as_ref())
        })
    }

    /// Freezes [`tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta`] once after planning is
    /// complete (`rs-native-opt`).
    // glue: immutable post-planning ChunkDecoderMeta snapshot (rs-native-opt)
    pub fn seal_row_decoder_meta(
        &self,
        build: impl FnOnce() -> tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta,
    ) {
        if self
            .sealed_node_meta
            .get()
            .is_some_and(|m| m.row_decoder_meta.is_some())
        {
            return;
        }
        let _ = self
            .sealed_row_decoder_meta
            .get_or_init(|| Arc::new(build()));
    }

    /// Returns the frozen [`tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta`] if populated
    /// (`rs-native-opt`).
    // glue: lock-free post-planning ChunkDecoderMeta accessor (rs-native-opt)
    #[inline]
    pub fn sealed_row_decoder_meta(
        &self,
    ) -> Option<&Arc<tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta>> {
        self.sealed_row_decoder_meta.get().or_else(|| {
            self.sealed_node_meta
                .get()
                .and_then(|m| m.row_decoder_meta.as_ref())
        })
    }

    /// Detaches `sealed_node_meta` on an unsealed copy before clearing a field (such as
    /// `PhysicalSchemaProducer::set_schema(None)`) that would otherwise fall back to frozen
    /// metadata (`rs-native-opt`).
    // glue: field-faithful unsealed mutation helper (rs-native-opt)
    pub(crate) fn detach_sealed_node_meta(&mut self) {
        if let Some(meta) = self.sealed_node_meta.take() {
            if self.plan.stats_info().is_none()
                && let Some(stats) = meta.stats.as_ref()
            {
                self.plan.set_stats(Some(Arc::clone(stats)));
            }
            if self.children_req_props.is_empty() && !meta.children_req_props.is_empty() {
                self.children_req_props = meta.children_req_props.clone();
            }
            if self.sealed_ret_field_types.get().is_none()
                && let Some(fts) = meta.ret_field_types.as_ref()
            {
                let _ = self.sealed_ret_field_types.set(Arc::clone(fts));
            }
            if self.sealed_row_decoder_meta.get().is_none()
                && let Some(dm) = meta.row_decoder_meta.as_ref()
            {
                let _ = self.sealed_row_decoder_meta.set(Arc::clone(dm));
            }
        }
    }

    /// Reads the cost memo lock-free when sealed, or via `self.cost.lock()` otherwise.
    ///
    /// Unsealed copies of sealed nodes keep `sealed_node_meta` for shared read-only fields
    /// (`stats`, `schema`, `ret_field_types`), but write any recalculated costs (e.g.
    /// `EXPLAIN ANALYZE FORMAT='true_card_cost'`) into `self.cost`, so only `is_sealed()` nodes
    /// read `meta.cost`.
    // glue: lock-free sealed cost memo accessor (rs-native-opt)
    #[inline]
    pub fn with_cost<R>(&self, f: impl FnOnce(&PlanCostCache) -> R) -> R {
        if self.is_sealed()
            && let Some(m) = self.sealed_node_meta.get()
        {
            f(&m.cost)
        } else {
            f(&self.cost.lock())
        }
    }

    /// Whether the node is in the instance plan cache (A3 spec §3.6): its cost memo is not
    /// written.
    // glue: A3 spec §3.6
    pub fn is_sealed(&self) -> bool {
        self.sealed.load(std::sync::atomic::Ordering::Acquire)
    }

    /// ExplainInfo implements Plan ExplainInfo interface.
    // go: BasePhysicalPlan.ExplainInfo L1
    pub fn explain_info(&self) -> String {
        String::new()
    }

    /// Schema implements Plan Schema interface.
    // go: BasePhysicalPlan.Schema L1
    pub fn schema(&self) -> &Schema {
        self.children[0].schema()
    }
}

/// BuildPlanTrace implements Plan BuildPlanTrace interface.
///
/// `p` is the operator (Go's `p.Self`, never nil here).
// go: BasePhysicalPlan.BuildPlanTrace L1 [M-SELF, M-CTX]
pub fn build_plan_trace(p: &dyn PhysicalPlan, ctx: &PlanCtx<'_>) -> PlanTrace {
    let tp = p.tp().to_string();
    let info = p.explain_info(ctx);

    let mut plan_trace = PlanTrace::default();
    plan_trace.id = i64::from(p.id());
    plan_trace.tp = tp;
    plan_trace.explain_info = info;
    for child in p.children() {
        plan_trace.children.push(child.build_plan_trace(ctx));
    }
    plan_trace
}

// ******************************* end implementation of Plan interface *********************************

// *************************** start implementation of PhysicalPlan interface ***************************

impl BasePhysicalPlan {
    /// GetPlanCostVer1 implements the base.PhysicalPlan.<0th> interface.
    /// which calculates the cost of the plan if it has not been calculated yet and returns the cost.
    // go: BasePhysicalPlan.GetPlanCostVer1 L1 [M-LOCK, M-CTX]
    pub fn get_plan_cost_ver1(
        &self,
        ctx: &PlanCtx<'_>,
        task_type: TaskType,
        option: &PlanCostOption,
    ) -> Result<f64, Error> {
        let cost_flag = option.cost_flag;
        if let Some(cost) = self.with_cost(|c| {
            (c.plan_cost_init && !has_cost_flag(cost_flag, CostFlagRecalculate))
                .then_some(c.plan_cost)
        }) {
            // just calculate the cost once and always reuse it
            return Ok(cost);
        }
        let mut plan_cost = 0.0; // the default implementation, the operator have no cost
        for child in &self.children {
            let child_cost = child.get_plan_cost_ver1(ctx, task_type, option)?;
            plan_cost += child_cost;
        }
        if self.is_sealed() {
            return Ok(plan_cost); // A3 spec §3.6: computed, not written
        }
        let mut c = self.cost.lock();
        c.plan_cost = plan_cost;
        c.plan_cost_init = true;
        Ok(c.plan_cost)
    }

    /// GetPlanCostVer2 implements the base.PhysicalPlan.<1st> interface.
    /// which calculates the cost of the plan if it has not been calculated yet and returns the cost.
    // go: BasePhysicalPlan.GetPlanCostVer2 L1 [M-LOCK, M-CTX]
    pub fn get_plan_cost_ver2(
        &self,
        ctx: &PlanCtx<'_>,
        task_type: TaskType,
        option: &PlanCostOption,
    ) -> Result<CostVer2, Error> {
        if let Some(cost) = self.with_cost(|c| {
            (c.plan_cost_init && !has_cost_flag(option.cost_flag, CostFlagRecalculate))
                .then(|| c.plan_cost_ver2.clone())
        }) {
            return Ok(cost);
        }
        let mut child_costs = Vec::with_capacity(self.children.len());
        for child in &self.children {
            let child_cost = child.get_plan_cost_ver2(ctx, task_type, option)?;
            child_costs.push(child_cost);
        }
        let cost = if child_costs.is_empty() {
            new_zero_cost_ver2(trace_cost(Some(option)))
        } else {
            sum_cost_ver2(&child_costs)
        };
        if self.is_sealed() {
            return Ok(cost); // A3 spec §3.6: computed, not written
        }
        let mut c = self.cost.lock();
        c.plan_cost_ver2 = cost;
        c.plan_cost_init = true;
        Ok(c.plan_cost_ver2.clone())
    }
}

/// Attach2Task implements the base.PhysicalPlan.<2nd> interface.
///
/// `p` is the operator (Go's `p.Self`), owned by the caller (see `core::task::attach2_task`,
/// the interface dispatch).
// go: BasePhysicalPlan.Attach2Task L1 [M-SELF, M-CTX]
pub fn attach2_task(ctx: &PlanCtx<'_>, p: PhysicalPlanRef, tasks: &[Task]) -> Result<Task, Error> {
    let t = tasks[0].convert_to_root_task(ctx)?;
    Ok(attach_plan2_task(p, t))
}

impl BasePhysicalPlan {
    /// ToPB implements the base.PhysicalPlan.<3rd> interface.
    ///
    /// Go formats `p.Plan.ExplainID()` with the node's stored context; the node keeps none
    /// (`M-CTX`) and `BuildPBContext` carries no statement context, so the id is formatted as
    /// with a nil context (`<tp>_<id>`; Go drops the suffix only under
    /// `IgnoreExplainIDSuffix`, which no ToPB caller sets).
    // go: BasePhysicalPlan.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        _ctx: &BuildPBContext,
        _store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        Err(errors::errorf(
            "plan %s fails converts to PB",
            &[tidb_base::gofmt::Arg::go_string(
                self.plan.explain_id(None).into_bytes(),
            )],
        ))
    }

    /// GetChildReqProps implements the base.PhysicalPlan.<4th> interface.
    // go: BasePhysicalPlan.GetChildReqProps L1
    pub fn get_child_req_props(&self, idx: isize) -> Option<&Arc<PhysicalProperty>> {
        self.effective_children_req_props()[idx as usize].as_ref()
    }

    /// StatsCount implements the base.PhysicalPlan.<5th> interface.
    ///
    /// Panics without stats, as Go dereferences the nil pointer.
    // go: BasePhysicalPlan.StatsCount L1
    pub fn stats_count(&self) -> f64 {
        self.stats_info()
            .expect("runtime error: invalid memory address or nil pointer dereference")
            .row_count
    }

    /// ExtractCorrelatedCols implements the base.PhysicalPlan.<6th> interface.
    // go: BasePhysicalPlan.ExtractCorrelatedCols L1
    pub fn extract_correlated_cols(&self) -> Vec<Arc<CorrelatedColumn>> {
        Vec::new()
    }

    /// Children implements the base.PhysicalPlan.<7th> interface.
    // go: BasePhysicalPlan.Children L1
    pub fn children(&self) -> &[PhysicalPlanRef] {
        &self.children
    }

    /// SetChildren implements the base.PhysicalPlan.<8th> interface.
    // go: BasePhysicalPlan.SetChildren L1
    pub fn set_children(&mut self, children: Vec<PhysicalPlanRef>) {
        self.children = children;
    }

    /// SetChild implements the base.PhysicalPlan.<9th> interface.
    // go: BasePhysicalPlan.SetChild L1
    pub fn set_child(&mut self, i: isize, child: PhysicalPlanRef) {
        self.children[i as usize] = child;
    }

    /// ResolveIndices implements the base.PhysicalPlan.<10th> interface.
    // go: BasePhysicalPlan.ResolveIndices L1 [M-PLAN, M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        for child in &mut self.children {
            make_mut_plan(child).resolve_indices(ctx)?;
        }
        Ok(())
    }

    // StatsInfo inherits the BasePhysicalPlan.Plan's implementation for <11th>.

    // SetStats inherits the BasePhysicalPlan.Plan's implementation for <12th>.

    /// ExplainNormalizedInfo implements the base.PhysicalPlan.<13th> interface.
    // go: BasePhysicalPlan.ExplainNormalizedInfo L1
    pub fn explain_normalized_info(&self) -> String {
        String::new()
    }
}

/// Clone implements the base.PhysicalPlan.<14th> interface.
///
/// Go's message names the operator's Go type (`%T` of `p.Self`, e.g.
/// `*core.PhysicalSelection`); Rust has no Go type names and uses the operator's TP.
// go: BasePhysicalPlan.Clone L2 (%T of the Go type is the operator's TP)
pub fn clone_plan(p: &dyn PhysicalPlan) -> Result<PhysicalPlanRef, Error> {
    Err(errors::errorf(
        "%s doesn't support cloning",
        &[tidb_base::gofmt::Arg::from(p.tp())],
    ))
}

/// AppendChildCandidate implements the base.PhysicalPlan.<15th> interface.
///
/// Panics like Go (nil pointer dereference) when the tracer has no candidate for `p`.
// go: BasePhysicalPlan.AppendChildCandidate L1 [M-SELF, M-CTX]
pub fn append_child_candidate(p: &dyn PhysicalPlan, ctx: &PlanCtx<'_>, op: &PhysicalOptimizeOp) {
    if p.children().is_empty() {
        return;
    }
    let mut children_id = Vec::new();
    for child in p.children() {
        let mut trace = PlanTrace::default();
        trace.tp = child.tp().to_string();
        trace.id = i64::from(child.id());
        trace.explain_info = child.explain_info(ctx);
        let child_candidate = CandidatePlanTrace {
            plan_trace: Some(trace),
            ..Default::default()
        };
        op.append_candidate(child_candidate);
        child.append_child_candidate(ctx, op);
        children_id.push(i64::from(child.id()));
    }
    let tracer = op
        .get_tracer()
        .expect("runtime error: invalid memory address or nil pointer dereference");
    let mut tracer = tracer.lock();
    tracer
        .candidates
        .as_mut()
        .and_then(|c| c.get_mut(&i64::from(p.id())))
        .and_then(|c| c.plan_trace.as_mut())
        .expect("runtime error: invalid memory address or nil pointer dereference")
        .append_children_id(&children_id);
}

impl BasePhysicalPlan {
    /// MemoryUsage implements the base.PhysicalPlan.<16th> interface.
    // go: BasePhysicalPlan.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        let req_props = self.effective_children_req_props();
        let mut sum = self.plan.memory_usage()
            + SIZE_OF_SLICE
            + req_props.capacity() as i64 * SIZE_OF_POINTER
            + SIZE_OF_SLICE
            + (self.children.capacity() as i64 + 1) * SIZE_OF_INTERFACE
            + SIZE_OF_FLOAT64
            + SIZE_OF_UINT64
            + SIZE_OF_BOOL;

        for prop in req_props.iter().flatten() {
            sum += prop.memory_usage();
        }
        for plan in &self.children {
            sum += plan.memory_usage();
        }
        sum
    }

    /// The probe parents (Go reads the unexported field `probeParents`).
    // glue: accessor of BasePhysicalPlan.probeParents
    pub fn probe_parents(&self) -> &[ProbeParent] {
        &self.probe_parents
    }

    /// SetProbeParents implements base.PhysicalPlan.<17th> interface.
    // go: BasePhysicalPlan.SetProbeParents L1
    pub fn set_probe_parents(&mut self, probe_parents: Vec<ProbeParent>) {
        self.probe_parents = probe_parents;
    }

    /// GetEstRowCountForDisplay implements base.PhysicalPlan.<18th> interface.
    ///
    /// Panics without stats, as Go dereferences the nil pointer.
    // go: BasePhysicalPlan.GetEstRowCountForDisplay L1
    pub fn get_est_row_count_for_display(&self) -> f64 {
        self.stats_count() * get_estimated_probe_cnt_from_probe_parents(&self.probe_parents)
    }

    /// GetActualProbeCnt implements base.PhysicalPlan.<19th> interface.
    // go: BasePhysicalPlan.GetActualProbeCnt L1
    pub fn get_actual_probe_cnt(&self, stats_coll: &RuntimeStatsColl) -> i64 {
        get_actual_probe_cnt_from_probe_parents(&self.probe_parents, stats_coll)
    }

    // *************************** end implementation of PhysicalPlan interface *****************************

    /// CloneForPlanCacheWithSelf clones the plan with new self.
    ///
    /// Go's `(nil, false)` is `None`.
    // go: BasePhysicalPlan.CloneForPlanCacheWithSelf L1 [M-SELF, M-CTX]
    pub fn clone_for_plan_cache_with_self(&self) -> Option<BasePhysicalPlan> {
        let mut cloned = self.clone();
        cloned.children = Vec::with_capacity(self.children.len());
        for child in &self.children {
            let cloned_child = child.clone_for_plan_cache()?;
            cloned.children.push(cloned_child);
        }
        Some(cloned)
    }

    /// CloneWithSelf clones the plan with new self.
    // go: BasePhysicalPlan.CloneWithSelf L1 [M-SELF, M-CTX]
    pub fn clone_with_self(&self) -> Result<BasePhysicalPlan, Error> {
        let mut base = BasePhysicalPlan {
            plan: self.plan.clone(),
            tiflash_fine_grained_shuffle_stream_count: self
                .tiflash_fine_grained_shuffle_stream_count,
            probe_parents: self.probe_parents.clone(),
            ..Default::default()
        };
        for child in &self.children {
            let cloned = child.clone_plan()?;
            base.children.push(cloned);
        }
        for prop in self.children_req_props.iter().flatten() {
            base.children_req_props
                .push(Some(Arc::new(prop.clone_essential_fields())));
        }
        Ok(base)
    }

    /// SetChildrenReqProps set the BasePhysicalPlan's childrenReqProps.
    // go: BasePhysicalPlan.SetChildrenReqProps L1
    pub fn set_children_req_props(&mut self, req_props: Vec<Option<Arc<PhysicalProperty>>>) {
        self.children_req_props = CowVec::from(req_props);
    }

    /// SetXthChildReqProps set the BasePhysicalPlan's x-th child as required property.
    // go: BasePhysicalPlan.SetXthChildReqProps L1
    pub fn set_xth_child_req_props(&mut self, x: isize, req_props: Option<Arc<PhysicalProperty>>) {
        self.children_req_props[x as usize] = req_props;
    }
}

/// NewBasePhysicalPlan creates a new BasePhysicalPlan.
// go: NewBasePhysicalPlan L1 [M-SELF, M-CTX]
pub fn new_base_physical_plan(
    ctx: &PlanCtx<'_>,
    tp: &'static str,
    offset: isize,
) -> BasePhysicalPlan {
    BasePhysicalPlan {
        plan: baseimpl::new_base_plan(ctx, tp, offset),
        ..Default::default()
    }
}

#[cfg(test)]
mod sealed_copy_tests {
    use std::sync::Arc;

    use tidb_expression::{Column, new_schema};
    use tidb_parser::types::FieldType;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    use crate::core::util::PhysicalSchemaProducer;
    use crate::physicalop::BasePhysicalPlan;
    use crate::util::costusage::{
        CostFlagRecalculate, CostFlagTrace, CostVer2, CostVer2Factor, new_cost_ver2,
    };
    use crate::util::optimizetrace::PlanCostOption;

    struct NoopGlobalAcc;
    impl GlobalVarAccessor for NoopGlobalAcc {
        fn get_global_sys_var(&self, _: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(
            &mut self,
            _: &str,
            _: &str,
            _: bool,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
    }

    #[test]
    fn sealed_node_copy_reads_recalculated_cost_not_frozen_meta() {
        let mut vars = SessionVars::new(Box::new(NoopGlobalAcc));
        let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(es::new_eval_context(vec![]))]);
        let ctx = crate::PlanCtx::new(&mut vars, expr_ctx);

        let base = BasePhysicalPlan::default();
        // Seed an initial cached cost before sealing (simulating plan-cache put).
        {
            let mut c = base.cost.lock();
            c.plan_cost = 42.0;
            c.plan_cost_ver2 = new_cost_ver2(
                None,
                &CostVer2Factor {
                    name: "est".to_owned(),
                    value: 1.0,
                },
                123.5,
                String::new,
            );
            c.plan_cost_init = true;
        }
        base.seal();
        assert!(base.is_sealed());

        // Clone the sealed node (simulating deep_clone_unsealed for EXPLAIN ANALYZE FORMAT='true_card_cost').
        let copy = base.clone();
        assert!(!copy.is_sealed());

        // Initially seeded with the sealed cost.
        let initial = copy
            .get_plan_cost_ver2(
                &ctx,
                crate::property::RootTaskType,
                &PlanCostOption::default(),
            )
            .unwrap();
        assert_eq!(initial.get_cost(), 123.5);
        assert!(initial.get_trace().is_none());

        // Recalculate with Trace on the unsealed copy (writes into copy.cost, NOT sealed_node_meta).
        let mut recalc_opt = PlanCostOption::default();
        recalc_opt.cost_flag = CostFlagRecalculate | CostFlagTrace;
        let recalc = copy
            .get_plan_cost_ver2(&ctx, crate::property::RootTaskType, &recalc_opt)
            .unwrap();
        assert_eq!(recalc.get_cost(), 0.0);
        assert!(recalc.get_trace().is_some());

        // Read back with default flags (the RenderResult path in common_plans.rs): MUST observe
        // the recalculated cost + trace, not the frozen meta.cost (123.5).
        let read_back = copy
            .get_plan_cost_ver2(
                &ctx,
                crate::property::RootTaskType,
                &PlanCostOption::default(),
            )
            .unwrap();
        assert_eq!(read_back.get_cost(), 0.0);
        assert!(
            read_back.get_trace().is_some(),
            "read-back on unsealed copy must return recalculated trace, not frozen meta"
        );

        // Also verify cloning the unsealed copy carries the copy's recalculated cost, not meta.cost.
        let copy2 = copy.clone();
        let copy2_cost: CostVer2 = copy2
            .get_plan_cost_ver2(
                &ctx,
                crate::property::RootTaskType,
                &PlanCostOption::default(),
            )
            .unwrap();
        assert_eq!(copy2_cost.get_cost(), 0.0);
        assert!(copy2_cost.get_trace().is_some());

        // Original sealed node remains untouched with its frozen cost (123.5, no trace).
        let orig = base
            .get_plan_cost_ver2(
                &ctx,
                crate::property::RootTaskType,
                &PlanCostOption::default(),
            )
            .unwrap();
        assert_eq!(orig.get_cost(), 123.5);
        assert!(orig.get_trace().is_none());
    }

    #[test]
    fn sealed_schema_producer_copy_set_schema_preserved_across_clones() {
        let make_col = |id: i64| {
            Arc::new(Column {
                unique_id: id,
                ret_type: Arc::new(FieldType::new(tidb_base::mysql::TypeLonglong)),
                ..Default::default()
            })
        };

        let mut producer = PhysicalSchemaProducer::new(BasePhysicalPlan::default());
        producer.set_schema(Some(new_schema(vec![make_col(1)])));
        producer.seal();
        assert_eq!(producer.schema().columns.len(), 1);
        assert_eq!(producer.schema().columns[0].unique_id, 1);

        // Unsealed copy mutated via set_schema(Some(...)) must preserve the override when cloned again.
        let mut copy = producer.clone();
        copy.set_schema(Some(new_schema(vec![make_col(2), make_col(3)])));
        let copy2 = copy.clone();
        assert_eq!(copy2.schema().columns.len(), 2);
        assert_eq!(copy2.schema().columns[0].unique_id, 2);

        // set_schema(None) on an unsealed copy must NOT fall back to the old sealed schema.
        let mut copy_cleared = producer.clone();
        copy_cleared.set_schema(None);
        assert!(
            copy_cleared.schema().columns.is_empty(),
            "set_schema(None) must clear sealed schema fallback"
        );
    }
}
