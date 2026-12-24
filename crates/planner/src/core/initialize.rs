//! go-file: pkg/planner/core/initialize.go
//!
//! The `Init` functions of the physical operators of the first vertical slice and the plan
//! flattening helpers.
//!
//! - Go's `Init` is a method on a struct literal (`PhysicalSelection{...}.Init(ctx, ...)`)
//!   that fills the embedded `BasePhysicalPlan` and returns a pointer; here it consumes the
//!   literal (`PhysicalSelection { .., ..Default::default() }.init(ctx, ...)`) and returns
//!   the operator, which the caller puts into an `Arc` when it enters the tree. The context
//!   is the planning context argument (`M-CTX`), used for the plan id and the session
//!   variables.
//! - `props ...*property.PhysicalProperty` is a `Vec` of required child properties (Go's
//!   nil entries are `None`).
//! - The joins' `Init` (hash join, merge join) came with the physical join plans (VS-Join
//!   work item VSJ-03). The other operators' `Init` come with the operators; `PointGetPlan.Init` is the point
//!   get's (D10.8).

// Plan type names and read request types keep their Go names (M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::kv;

use crate::base::{PhysicalKind, PhysicalPlan};
use crate::core::physical_plans::{
    BasePhysicalAgg, BatchCop, Cop, MPP, NominalSort, PhysicalApply, PhysicalExpand,
    PhysicalHashAgg, PhysicalHashJoin, PhysicalIndexHashJoin, PhysicalIndexJoin,
    PhysicalIndexLookUpReader, PhysicalIndexMergeJoin, PhysicalIndexMergeReader,
    PhysicalIndexReader, PhysicalIndexScan, PhysicalLimit, PhysicalMaxOneRow, PhysicalMergeJoin,
    PhysicalProjection, PhysicalSelection, PhysicalShow, PhysicalShowDDLJobs, PhysicalShuffle,
    PhysicalShuffleReceiverStub, PhysicalSort, PhysicalStreamAgg, PhysicalTableDual,
    PhysicalTableReader, PhysicalTableScan, PhysicalTopN, PhysicalUnionAll, PhysicalWindow,
    set_mpp_or_batch_cop_for_table_scan,
};
use crate::core::task::set_table_scan_to_table_row_id_scan;
use crate::physicalop::{PhysicalPlanRef, new_base_physical_plan};
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo};
use crate::util::path::IndexLookUpPushDownByType;

/// `plancodec.TypeSel`.
const TypeSel: &str = "Selection";
/// `plancodec.TypeProj`.
const TypeProj: &str = "Projection";
/// `plancodec.TypeSort`.
const TypeSort: &str = "Sort";
/// `plancodec.TypeApply`.
const TypeApply: &str = "Apply";
/// `plancodec.TypeMaxOneRow`.
const TypeMaxOneRow: &str = "MaxOneRow";
/// `plancodec.TypeTopN`.
const TypeTopN: &str = "TopN";
/// `plancodec.TypeLimit`.
const TypeLimit: &str = "Limit";
/// `plancodec.TypeDual`.
const TypeDual: &str = "TableDual";
/// `plancodec.TypeTableScan`.
const TypeTableScan: &str = "TableScan";
/// `plancodec.TypeTableReader`.
const TypeTableReader: &str = "TableReader";
/// `plancodec.TypeIdxScan`.
const TypeIdxScan: &str = "IndexScan";
/// `plancodec.TypeIndexReader`.
const TypeIndexReader: &str = "IndexReader";
/// `plancodec.TypeIndexLookUp`.
const TypeIndexLookUp: &str = "IndexLookUp";
/// `plancodec.TypeIndexMerge`.
const TypeIndexMerge: &str = "IndexMerge";
/// `plancodec.TypeLocalIndexLookUp`.
pub(crate) const TypeLocalIndexLookUp: &str = "LocalIndexLookUp";
/// `plancodec.TypeHashJoin`.
pub(crate) const TypeHashJoin: &str = "HashJoin";
/// `plancodec.TypeMergeJoin`.
pub(crate) const TypeMergeJoin: &str = "MergeJoin";
/// `plancodec.TypeIndexJoin`.
pub(crate) const TypeIndexJoin: &str = "IndexJoin";
/// `plancodec.TypeIndexMergeJoin`.
pub(crate) const TypeIndexMergeJoin: &str = "IndexMergeJoin";
/// `plancodec.TypeIndexHashJoin`.
pub(crate) const TypeIndexHashJoin: &str = "IndexHashJoin";
/// `plancodec.TypeHashAgg`.
pub(crate) const TypeHashAgg: &str = "HashAgg";
/// `plancodec.TypeStreamAgg`.
pub(crate) const TypeStreamAgg: &str = "StreamAgg";
/// `plancodec.TypeWindow`.
pub(crate) const TypeWindow: &str = "Window";
/// `plancodec.TypeShuffle`.
pub(crate) const TypeShuffle: &str = "Shuffle";
/// `plancodec.TypeShuffleReceiver`.
pub(crate) const TypeShuffleReceiver: &str = "ShuffleReceiver";
/// `plancodec.TypeUnionScan`.
pub(crate) const TypeUnionScan: &str = "UnionScan";

impl PhysicalSelection {
    /// Init initializes PhysicalSelection.
    // go: PhysicalSelection.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        qb_offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalSelection {
        self.base = new_base_physical_plan(ctx, TypeSel, qb_offset);
        self.base.set_children_req_props(props);
        self.base.plan.set_stats(stats);
        self
    }
}

impl crate::core::physical_plans::PhysicalUnionScan {
    /// Init initializes PhysicalUnionScan.
    // go: PhysicalUnionScan.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        qb_offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> crate::core::physical_plans::PhysicalUnionScan {
        self.base = new_base_physical_plan(ctx, TypeUnionScan, qb_offset);
        self.base.set_children_req_props(props);
        self.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalExpand {
    /// Init only assigns type and context.
    // go: pkg/planner/core/physical_plans.go PhysicalExpand.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalExpand {
        self.sp.base =
            new_base_physical_plan(ctx, crate::logicalop::logical_expand::TYPE_EXPAND, offset);
        self.sp.base.set_children_req_props(props);
        self.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalProjection {
    /// Init initializes PhysicalProjection.
    // go: PhysicalProjection.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalProjection {
        self.sp.base = new_base_physical_plan(ctx, TypeProj, offset);
        self.sp.base.set_children_req_props(props);
        self.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalSort {
    /// Init initializes PhysicalSort.
    // go: PhysicalSort.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalSort {
        self.base = new_base_physical_plan(ctx, TypeSort, offset);
        self.base.set_children_req_props(props);
        self.base.plan.set_stats(stats);
        self
    }
}

impl NominalSort {
    /// Init initializes NominalSort.
    // go: NominalSort.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> NominalSort {
        self.base = new_base_physical_plan(ctx, TypeSort, offset);
        self.base.set_children_req_props(props);
        self.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalTopN {
    /// Init initializes PhysicalTopN.
    // go: PhysicalTopN.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalTopN {
        self.base = new_base_physical_plan(ctx, TypeTopN, offset);
        self.base.set_children_req_props(props);
        self.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalLimit {
    /// Init initializes PhysicalLimit.
    // go: PhysicalLimit.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalLimit {
        self.sp.base = new_base_physical_plan(ctx, TypeLimit, offset);
        self.sp.base.set_children_req_props(props);
        self.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalShow {
    /// Init initializes PhysicalShow.
    // go: PhysicalShow.Init L1 [M-SELF, M-CTX]
    pub fn init(mut self, ctx: &PlanCtx<'_>) -> PhysicalShow {
        self.sp.base = new_base_physical_plan(ctx, tidb_observe::plancodec::id::TypeShow, 0);
        // Just use pseudo stats to avoid panic.
        self.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 1.0,
            ..Default::default()
        })));
        self
    }
}

impl PhysicalShowDDLJobs {
    /// Init initializes PhysicalShowDDLJobs.
    // go: PhysicalShowDDLJobs.Init L1 [M-SELF, M-CTX]
    pub fn init(mut self, ctx: &PlanCtx<'_>) -> PhysicalShowDDLJobs {
        self.sp.base = new_base_physical_plan(ctx, tidb_observe::plancodec::id::TypeShowDDLJobs, 0);
        // Just use pseudo stats to avoid panic.
        self.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 1.0,
            ..Default::default()
        })));
        self
    }
}

impl PhysicalHashJoin {
    /// Init initializes PhysicalHashJoin.
    // go: PhysicalHashJoin.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalHashJoin {
        let tp = TypeHashJoin;
        self.base_join.sp.base = new_base_physical_plan(ctx, tp, offset);
        self.base_join.sp.base.set_children_req_props(props);
        self.base_join.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalApply {
    /// Init initializes PhysicalApply.
    // go: PhysicalApply.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalApply {
        self.hash_join.base_join.sp.base = new_base_physical_plan(ctx, TypeApply, offset);
        self.hash_join
            .base_join
            .sp
            .base
            .set_children_req_props(props);
        self.hash_join.base_join.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalMaxOneRow {
    /// Init initializes PhysicalMaxOneRow.
    // go: PhysicalMaxOneRow.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalMaxOneRow {
        self.base = new_base_physical_plan(ctx, TypeMaxOneRow, offset);
        self.base.set_children_req_props(props);
        self.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalUnionAll {
    /// Init initializes PhysicalUnionAll.
    // go: PhysicalUnionAll.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalUnionAll {
        self.sp.base = new_base_physical_plan(ctx, "Union", offset);
        self.sp.base.set_children_req_props(props);
        self.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalMergeJoin {
    /// Init initializes PhysicalMergeJoin.
    // go: PhysicalMergeJoin.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
    ) -> PhysicalMergeJoin {
        self.base_join.sp.base = new_base_physical_plan(ctx, TypeMergeJoin, offset);
        self.base_join.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalIndexJoin {
    /// Init initializes PhysicalIndexJoin.
    // go: PhysicalIndexJoin.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalIndexJoin {
        self.base_join.sp.base = new_base_physical_plan(ctx, TypeIndexJoin, offset);
        self.base_join.sp.base.set_children_req_props(props);
        self.base_join.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalIndexMergeJoin {
    /// Init initializes PhysicalIndexMergeJoin: a new type and plan id on the embedded
    /// index join's plan (Go's `Self` is the value itself here, `M-SELF`).
    // go: PhysicalIndexMergeJoin.Init L1 [M-SELF, M-CTX]
    pub fn init(mut self, ctx: &PlanCtx<'_>) -> PhysicalIndexMergeJoin {
        self.index_join
            .base_join
            .sp
            .base
            .plan
            .set_tp(TypeIndexMergeJoin);
        self.index_join
            .base_join
            .sp
            .base
            .plan
            .set_id(ctx.alloc_plan_id());
        self
    }
}

impl PhysicalIndexHashJoin {
    /// Init initializes PhysicalIndexHashJoin: a new type and plan id on the embedded
    /// index join's plan (Go's `Self` is the value itself here, `M-SELF`).
    // go: PhysicalIndexHashJoin.Init L1 [M-SELF, M-CTX]
    pub fn init(mut self, ctx: &PlanCtx<'_>) -> PhysicalIndexHashJoin {
        self.index_join
            .base_join
            .sp
            .base
            .plan
            .set_tp(TypeIndexHashJoin);
        self.index_join
            .base_join
            .sp
            .base
            .plan
            .set_id(ctx.alloc_plan_id());
        self
    }
}

impl BasePhysicalAgg {
    /// Init initializes basePhysicalAgg.
    // go: basePhysicalAgg.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
    ) -> BasePhysicalAgg {
        self.sp.base = new_base_physical_plan(ctx, TypeHashAgg, offset);
        self.sp.base.plan.set_stats(stats);
        self
    }

    // go: basePhysicalAgg.initForHash L1 [M-SELF, M-CTX]
    pub fn init_for_hash(
        self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalHashAgg {
        let mut p = PhysicalHashAgg {
            base_agg: self,
            tiflash_pre_agg_mode: String::new(),
        };
        p.base_agg.sp.base = new_base_physical_plan(ctx, TypeHashAgg, offset);
        p.base_agg.sp.base.set_children_req_props(props);
        p.base_agg.sp.base.plan.set_stats(stats);
        p
    }

    // go: basePhysicalAgg.initForStream L1 [M-SELF, M-CTX]
    pub fn init_for_stream(
        self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> PhysicalStreamAgg {
        let mut p = PhysicalStreamAgg { base_agg: self };
        p.base_agg.sp.base = new_base_physical_plan(ctx, TypeStreamAgg, offset);
        p.base_agg.sp.base.set_children_req_props(props);
        p.base_agg.sp.base.plan.set_stats(stats);
        p
    }
}

impl PhysicalTableDual {
    /// Init initializes PhysicalTableDual.
    // go: PhysicalTableDual.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
    ) -> PhysicalTableDual {
        self.sp.base = new_base_physical_plan(ctx, TypeDual, offset);
        self.sp.base.plan.set_stats(stats);
        self
    }
}

impl crate::core::physical_plans::PhysicalTableSample {
    /// Init initializes PhysicalTableSample.
    // go: PhysicalTableSample.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        offset: isize,
    ) -> crate::core::physical_plans::PhysicalTableSample {
        self.sp.base =
            new_base_physical_plan(ctx, tidb_observe::plancodec::id::TypeTableSample, offset);
        self.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 1.0,
            ..Default::default()
        })));
        self
    }
}

impl crate::core::physical_plans::PhysicalMemTable {
    /// Init initializes PhysicalMemTable.
    // go: PhysicalMemTable.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
    ) -> crate::core::physical_plans::PhysicalMemTable {
        self.sp.base =
            new_base_physical_plan(ctx, tidb_observe::plancodec::id::TypeMemTableScan, offset);
        self.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalTableScan {
    /// Init initializes PhysicalTableScan.
    // go: PhysicalTableScan.Init L1 [M-SELF, M-CTX]
    pub fn init(mut self, ctx: &PlanCtx<'_>, offset: isize) -> PhysicalTableScan {
        self.sp.base = new_base_physical_plan(ctx, TypeTableScan, offset);
        self
    }
}

impl PhysicalIndexScan {
    /// Init initializes PhysicalIndexScan.
    // go: PhysicalIndexScan.Init L1 [M-SELF, M-CTX]
    pub fn init(mut self, ctx: &PlanCtx<'_>, offset: isize) -> PhysicalIndexScan {
        self.sp.base = new_base_physical_plan(ctx, TypeIdxScan, offset);
        self
    }
}

impl PhysicalIndexReader {
    /// Init initializes PhysicalIndexReader.
    // go: PhysicalIndexReader.Init L1 [M-SELF, M-CTX]
    pub fn init(mut self, ctx: &PlanCtx<'_>, offset: isize) -> PhysicalIndexReader {
        self.sp.base = new_base_physical_plan(ctx, TypeIndexReader, offset);
        crate::base::PhysicalPlan::set_schema(&mut self, tidb_expression::Schema::default());
        self
    }
}

impl PhysicalIndexLookUpReader {
    /// Init initializes PhysicalIndexLookUpReader.
    ///
    /// Runs `set_table_scan_to_table_row_id_scan` BEFORE `flatten_list_push_down_plan` so the
    /// flattened `table_plans` shares the mutated `PhysicalTableScan` `Arc` without copy-on-write
    /// divergence (N1 §3.4).
    // go: PhysicalIndexLookUpReader.Init L1 [M-SELF, M-CTX, M-PLAN]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        offset: isize,
        index_look_up_push_down_by: IndexLookUpPushDownByType,
    ) -> PhysicalIndexLookUpReader {
        self.sp.base = new_base_physical_plan(ctx, TypeIndexLookUp, offset);
        let (schema, stats) = {
            let tp = self
                .table_plan
                .as_ref()
                .expect("runtime error: invalid memory address or nil pointer dereference");
            (tp.schema().clone_schema(), tp.stats_info().map(Arc::clone))
        };
        self.sp.set_schema(Some(schema));
        self.set_stats(stats);
        self.try_push_down_look_up(ctx, index_look_up_push_down_by);
        set_table_scan_to_table_row_id_scan(
            self.table_plan
                .as_mut()
                .expect("runtime error: invalid memory address or nil pointer dereference"),
        );
        self.table_plans = flatten_list_push_down_plan(
            self.table_plan
                .as_ref()
                .expect("runtime error: invalid memory address or nil pointer dereference"),
        )
        .into();
        let (index_plans, uno) = flatten_tree_push_down_plan(
            self.index_plan
                .as_ref()
                .expect("runtime error: invalid memory address or nil pointer dereference"),
        );
        self.index_plans = index_plans;
        self.index_plans_un_nature_orders = uno.unwrap_or_default();
        self
    }
}

impl PhysicalIndexMergeReader {
    /// Init initializes PhysicalIndexMergeReader.
    // go: PhysicalIndexMergeReader.Init L1 [M-SELF, M-CTX, M-PLAN]
    pub fn init(mut self, ctx: &PlanCtx<'_>, offset: isize) -> PhysicalIndexMergeReader {
        self.sp.base = new_base_physical_plan(ctx, TypeIndexMerge, offset);
        if let Some(tp) = &self.table_plan {
            self.set_stats(tp.stats_info().map(Arc::clone));
        } else {
            let mut total_row_count = 0.0_f64;
            for part_plan in &self.partial_plans {
                total_row_count += part_plan.stats_count();
            }
            let first_stats = self.partial_plans[0]
                .stats_info()
                .expect("runtime error: invalid memory address or nil pointer dereference");
            let mut scaled = first_stats.scale_by_expect_cnt(total_row_count);
            Arc::make_mut(&mut scaled).stats_version = first_stats.stats_version;
            self.set_stats(Some(scaled));
        }
        self.partial_plans_flat = Vec::with_capacity(self.partial_plans.len());
        for partial_plan in &self.partial_plans {
            let temp_plans = flatten_list_push_down_plan(partial_plan);
            self.partial_plans_flat.push(temp_plans);
        }
        if let Some(tp) = &self.table_plan {
            self.table_plans = flatten_list_push_down_plan(tp);
            self.sp.set_schema(Some(tp.schema().clone_schema()));
            let ts = self.table_plans[0]
                .as_any()
                .downcast_ref::<PhysicalTableScan>()
                .expect("interface conversion: base.PhysicalPlan is not *core.PhysicalTableScan");
            self.handle_cols = ts.handle_cols.clone();
        } else {
            let first_leaf = &self.partial_plans_flat[0][0];
            if first_leaf.kind() == PhysicalKind::TableScan {
                self.sp.set_schema(Some(first_leaf.schema().clone_schema()));
            } else {
                let is = first_leaf
                    .as_any()
                    .downcast_ref::<PhysicalIndexScan>()
                    .expect(
                        "interface conversion: base.PhysicalPlan is not *core.PhysicalIndexScan",
                    );
                self.sp
                    .set_schema(is.data_source_schema.as_ref().map(|s| s.clone_schema()));
            }
        }
        if self.keep_order {
            let first_leaf = &self.partial_plans_flat[0][0];
            if let Some(ts) = first_leaf.as_any().downcast_ref::<PhysicalTableScan>() {
                self.by_items = ts.by_items.clone();
            } else if let Some(is) = first_leaf.as_any().downcast_ref::<PhysicalIndexScan>() {
                self.by_items = is.by_items.clone();
            }
        }
        self
    }
}

impl PhysicalTableReader {
    /// `adjustReadReqType`. `PhysicalExchangeSender` is not ported (MPP is `DEF.MPP`);
    /// `PhysicalHashAgg`, `PhysicalStreamAgg`, and `PhysicalTopN` are handled below.
    // go: PhysicalTableReader.adjustReadReqType L1 [M-CTX, M-IFACE]
    fn adjust_read_req_type(&mut self, ctx: &PlanCtx<'_>) {
        if self.store_type == kv::TiFlash {
            // `p.tablePlan.(*PhysicalExchangeSender)`: not ported (see the doc).
            let table_scans = self.get_table_scans();
            // When PhysicalTableReader's store type is tiflash, has table scan
            // and all table scans contained are not keepOrder, try to use batch cop.
            if !table_scans.is_empty() {
                for table_scan in &table_scans {
                    if table_scan.keep_order {
                        return;
                    }
                }

                // When allow batch cop is 1, only agg / topN uses batch cop.
                // When allow batch cop is 2, every query uses batch cop.
                match ctx.vars.allow_batch_cop {
                    1 => {
                        for plan in &self.table_plans {
                            if matches!(
                                plan.kind(),
                                PhysicalKind::HashAgg
                                    | PhysicalKind::StreamAgg
                                    | PhysicalKind::TopN
                            ) {
                                self.read_req_type = BatchCop;
                                return;
                            }
                        }
                    }
                    2 => {
                        self.read_req_type = BatchCop;
                    }
                    _ => {}
                }
            }
        }
    }

    /// Init initializes PhysicalTableReader.
    ///
    /// Go points the reader's schema at the table plan's (`p.schema = p.tablePlan.Schema()`);
    /// the reader gets a copy (spec §5, schema sharing). `setMppOrBatchCopForTableScan`
    /// rewrites the scans of the table plan; Go's `TablePlans` hold the same scan pointers,
    /// here the list is flattened again from the rewritten plan.
    // go: PhysicalTableReader.Init L1 [M-SELF, M-CTX, M-PLAN]
    pub fn init(mut self, ctx: &PlanCtx<'_>, offset: isize) -> PhysicalTableReader {
        self.sp.base = new_base_physical_plan(ctx, TypeTableReader, offset);
        self.read_req_type = Cop;
        let Some(table_plan) = &self.table_plan else {
            return self;
        };
        self.table_plans = flatten_list_push_down_plan(table_plan);
        self.sp.set_schema(Some(table_plan.schema().clone_schema()));
        self.adjust_read_req_type(ctx);
        if self.read_req_type == BatchCop || self.read_req_type == MPP {
            self.table_plans.clear();
            let table_plan = self.table_plan.as_mut().expect("table plan");
            set_mpp_or_batch_cop_for_table_scan(table_plan);
            self.table_plans = flatten_list_push_down_plan(table_plan);
        }
        self
    }
}

impl crate::core::point_get_plan::PointGetPlan {
    /// Init initializes PointGetPlan (the point get of FindBestTask; the fast path builds
    /// with `newPointGetPlan`).
    // go: PointGetPlan.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
    ) -> crate::core::point_get_plan::PointGetPlan {
        self.base = crate::physicalop::BasePhysicalPlan::default();
        self.base.plan =
            crate::baseimpl::new_base_plan(ctx, crate::core::point_get_plan::TypePointGet, offset);
        self.base.plan.set_stats(stats);
        if self.schema.columns.iter().any(|c| c.virtual_expr.is_some()) {
            let tbl_columns = self.tbl_info.columns.as_deref().unwrap_or(&[]);
            self.columns =
                tidb_model::ColInfos::from(crate::core::physical_plans::expand_virtual_column(
                    &self.columns,
                    &mut self.schema,
                    tbl_columns,
                ));
        }
        self
    }
}

impl crate::core::point_get_plan::BatchPointGetPlan {
    /// Init initializes BatchPointGetPlan.
    // go: BatchPointGetPlan.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        schema: tidb_expression::Schema,
        names: tidb_types::field_name::NameSlice,
        offset: isize,
    ) -> crate::core::point_get_plan::BatchPointGetPlan {
        self.base = crate::physicalop::BasePhysicalPlan::default();
        self.base.plan = crate::baseimpl::new_base_plan(
            ctx,
            crate::core::point_get_plan::TypeBatchPointGet,
            offset,
        );
        self.schema = schema;
        self.names = names;
        self.base.plan.set_stats(stats);
        if self.schema.columns.iter().any(|c| c.virtual_expr.is_some()) {
            let tbl_columns = self.tbl_info.columns.as_deref().unwrap_or(&[]);
            self.columns =
                tidb_model::ColInfos::from(crate::core::physical_plans::expand_virtual_column(
                    &self.columns,
                    &mut self.schema,
                    tbl_columns,
                ));
        }
        self
    }
}

/// flattenPlanWithPreorderTraversal flattens a plan tree to a list with preorder traversal.
// go: flattenPlanWithPreorderTraversal L1
fn flatten_plan_with_preorder_traversal(plan: &PhysicalPlanRef, plans: &mut Vec<PhysicalPlanRef>) {
    plans.push(Arc::clone(plan));
    for child in plan.children() {
        flatten_plan_with_preorder_traversal(child, plans);
    }
}

/// flattenListPushDownPlan converts a plan tree to a list, whose head is the leaf node like table scan.
/// It is used to flatten the plan tree that all parents have only one child.
// go: flattenListPushDownPlan L1
pub fn flatten_list_push_down_plan(p: &PhysicalPlanRef) -> Vec<PhysicalPlanRef> {
    let mut plans = Vec::with_capacity(5);
    flatten_plan_with_preorder_traversal(p, &mut plans);
    for i in 0..plans.len() / 2 {
        let j = plans.len() - i - 1;
        plans.swap(i, j);
    }
    plans
}

/// flattenPlanWithPostorderTraversal flattens a plan tree to a list with postorder traversal.
/// The unNatureOrdersMaps the childPlanIndex => parentPlanIndex for those plans whose parent's index
/// is not equal to the child's index + 1.
///
/// Go's nil map is `None`.
// go: flattenPlanWithPostorderTraversal L1 [M-INT]
fn flatten_plan_with_postorder_traversal(
    plan: &PhysicalPlanRef,
    mut plans: Vec<PhysicalPlanRef>,
    mut un_nature_orders_map: Option<HashMap<isize, isize>>,
) -> (Vec<PhysicalPlanRef>, Option<HashMap<isize, isize>>) {
    let mut un_nature_order_children: Vec<isize> = Vec::new();
    let children = plan.children();
    if children.len() > 1 && un_nature_orders_map.is_none() {
        un_nature_orders_map = Some(HashMap::new());
        un_nature_order_children = Vec::with_capacity(children.len());
    }
    for child in children {
        (plans, un_nature_orders_map) =
            flatten_plan_with_postorder_traversal(child, plans, un_nature_orders_map);
        un_nature_order_children.push(plans.len() as isize - 1);
    }
    plans.push(Arc::clone(plan));
    for child_index in un_nature_order_children {
        let parent_index = plans.len() as isize - 1;
        if parent_index != child_index + 1 {
            un_nature_orders_map
                .as_mut()
                .expect("assignment to entry in nil map")
                .insert(child_index, parent_index);
        }
    }
    (plans, un_nature_orders_map)
}

/// flattenTreePushDownPlan converts a plan tree to a list, whose head is the leaf node like table scan.
/// The returned list follows the order of depth-first search with post-order traversal.
/// That is: left child first, then right child, then parent.
/// For example, a DAG:
///
/// ```text
///          A
///         /
///        B
///      /   \
///     C     D
///    /     / \
///   E     F   G
///  /
/// H
/// ```
///
/// Its order should be: [H, E, C, F, G, D, B, A]
/// This function also returns a map which records the childPlanIndex => parentPlanIndex if
/// the child's index + 1 is not equal to the parent's index.
/// This function should NOT be used by TiFlash
// go: flattenTreePushDownPlan L1
pub fn flatten_tree_push_down_plan(
    p: &PhysicalPlanRef,
) -> (Vec<PhysicalPlanRef>, Option<HashMap<isize, isize>>) {
    flatten_plan_with_postorder_traversal(p, Vec::with_capacity(5), None)
}

impl PhysicalWindow {
    /// Init initializes PhysicalWindow.
    // go: PhysicalWindow.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> Self {
        self.sp.base = new_base_physical_plan(ctx, TypeWindow, offset);
        self.sp.base.set_children_req_props(props);
        self.sp.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalShuffle {
    /// Init initializes PhysicalShuffle.
    // go: PhysicalShuffle.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> Self {
        self.base = new_base_physical_plan(ctx, TypeShuffle, offset);
        self.base.set_children_req_props(props);
        self.base.plan.set_stats(stats);
        self
    }
}

impl PhysicalShuffleReceiverStub {
    /// Init initializes PhysicalShuffleReceiverStub.
    // go: PhysicalShuffleReceiverStub.Init L1 [M-SELF, M-CTX]
    pub fn init(
        mut self,
        ctx: &PlanCtx<'_>,
        stats: Option<Arc<StatsInfo>>,
        offset: isize,
        props: Vec<Option<Arc<PhysicalProperty>>>,
    ) -> Self {
        self.sp.base = new_base_physical_plan(ctx, TypeShuffleReceiver, offset);
        self.sp.base.set_children_req_props(props);
        self.sp.base.plan.set_stats(stats);
        self
    }
}

impl crate::core::scalar_subq_expression::ScalarSubqueryEvalCtx {
    /// Init initializes ScalarSubqueryEvalCtx.
    // go: ScalarSubqueryEvalCtx.Init L1 [M-SELF, M-CTX]
    pub fn init(mut self, ctx: &PlanCtx<'_>, offset: isize) -> Self {
        self.base =
            new_base_physical_plan(ctx, tidb_observe::plancodec::id::TypeScalarSubQuery, offset);
        self
    }
}
