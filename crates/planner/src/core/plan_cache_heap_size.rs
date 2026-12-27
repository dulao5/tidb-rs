//! The instance plan cache's walks over a cached plan (the plan-cache exception A3):
//!
//! - [`seal_plan`]: sets the `sealed` bit of every node (spec §3.6), so that a cost computed
//!   on a shared node is not written into its memo;
//! - [`plan_cache_value_heap_size`]: the bytes a cache entry holds (decision 4, spec §3.5):
//!   the nodes' structs and heap buffers (`Vec` capacities, strings), the expressions, the
//!   schemas, ranges and output names. Every `Arc` is counted once (by address), and the
//!   long-lived metadata the InfoSchema owns (`TableInfo`, `IndexInfo`, `ColumnInfo`, N13)
//!   is not counted, as in Go.
//!
//! Spec §3.5 asks for a derive macro (`#[derive(HeapSize)]`); the first stage writes the walk
//! by hand for the operators that can be cached (the others never reach it,
//! `instance_cacheable` is false). The accuracy test is `plan_cache_tests`'s comparison with
//! the bytes freed when the entry is dropped.

use std::collections::HashSet;
use std::mem::size_of;
use std::sync::Arc;

use tidb_expression::aggregation::AggFuncDesc;
use tidb_expression::expression::ExprRef;
use tidb_expression::{Column, Expr, Schema};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_sessionctx::ranger::types::Range;
use tidb_types::datum::{Datum, EmptyDatumSize};
use tidb_types::field_name::NameSlice;

use crate::PhysicalKind;
use crate::base::PhysicalPlan;
use crate::core::physical_plans::{
    BasePhysicalAgg, BasePhysicalJoin, PhysicalHashAgg, PhysicalHashJoin, PhysicalIndexHashJoin,
    PhysicalIndexJoin, PhysicalIndexMergeJoin, PhysicalIndexReader, PhysicalIndexScan,
    PhysicalLimit, PhysicalMergeJoin, PhysicalProjection, PhysicalSelection, PhysicalSort,
    PhysicalStreamAgg, PhysicalTableDual, PhysicalTableReader, PhysicalTableScan, PhysicalTopN,
};
use crate::core::plan_cache_utils::PlanCacheValue;
use crate::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
use crate::property::MPPPartitionColumn;
use crate::util::ByItems;

/// The reference counts in front of an `Arc`'s value.
const ARC_HEADER: i64 = 2 * size_of::<usize>() as i64;

/// Whether every child of `p` can go into the instance plan cache (Go's
/// `BasePhysicalPlan.CloneForPlanCacheWithSelf`, which clones the children via
/// `clonePhysicalPlansForPlanCache`).
// go: pkg/planner/core/plan_clone_generated.go clonePhysicalPlansForPlanCache L2 (A3 spec §3.3: instance plan cache shares immutable Arc plans and only checks children admissibility)
pub fn children_instance_cacheable(p: &dyn PhysicalPlan) -> bool {
    p.children().iter().all(|c| c.instance_cacheable())
}

/// The plans below `p` that are not its children: a reader's pushed-down plan(s).
// glue: N1 §3 item 9 (the reader's chain is not a child)
fn inner_plans(p: &dyn PhysicalPlan) -> Vec<&crate::PhysicalPlanRef> {
    match p.kind() {
        PhysicalKind::TableReader => p
            .as_any()
            .downcast_ref::<PhysicalTableReader>()
            .and_then(|r| r.table_plan.as_ref())
            .into_iter()
            .collect(),
        PhysicalKind::IndexReader => p
            .as_any()
            .downcast_ref::<PhysicalIndexReader>()
            .and_then(|r| r.index_plan.as_ref())
            .into_iter()
            .collect(),
        PhysicalKind::IndexLookUpReader => {
            let mut out = Vec::with_capacity(2);
            if let Some(r) = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
            {
                if let Some(ip) = r.index_plan.as_ref() {
                    out.push(ip);
                }
                if let Some(tp) = r.table_plan.as_ref() {
                    out.push(tp);
                }
            }
            out
        }
        PhysicalKind::IndexMergeReader => {
            let mut out = Vec::new();
            if let Some(r) = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
            {
                out.reserve(r.partial_plans.len() + usize::from(r.table_plan.is_some()));
                out.extend(r.partial_plans.iter());
                if let Some(tp) = r.table_plan.as_ref() {
                    out.push(tp);
                }
            }
            out
        }
        _ => Vec::new(),
    }
}

/// Freezes immutable execution metadata (`sealed_ret_field_types`, and `ChunkDecoderMeta` on
/// point-get plans) across every node of a finalized physical plan without flipping `is_sealed()`
/// (`rs-native-opt`).
// glue: immutable post-planning execution metadata finalizer (rs-native-opt)
pub fn seal_exec_meta_tree(p: &dyn PhysicalPlan) {
    p.seal_exec_meta();
    for c in p.children() {
        seal_exec_meta_tree(c.as_ref());
    }
    for inner in inner_plans(p) {
        seal_exec_meta_tree(inner.as_ref());
    }
}

/// Seals every node of the plan (A3 spec §3.6): the children, the probe parents and the
/// reader's pushed-down plan(s).
// glue: A3 spec §3.6
pub fn seal_plan(p: &dyn PhysicalPlan) {
    p.seal_exec_meta();
    p.seal_node();
    for c in p.children() {
        seal_plan(c.as_ref());
    }
    for inner in inner_plans(p) {
        seal_plan(inner.as_ref());
    }
}

/// The bytes a [`PlanCacheValue`] holds (A3 decision 4).
// glue: A3 spec §3.5
pub fn plan_cache_value_heap_size(v: &PlanCacheValue) -> i64 {
    let mut h = HeapSizer::default();
    h.bytes += size_of::<PlanCacheValue>() as i64 + ARC_HEADER;
    h.plan(&v.plan);
    h.names(&v.output_columns);
    h.bytes += (v.param_types.capacity() * size_of::<FieldType>()) as i64;
    for ft in &v.param_types {
        h.field_type_heap(ft);
    }
    h.bytes += v.stmt_hints.set_vars.capacity() as i64 * (2 * size_of::<String>() as i64 + 8)
        + v.stmt_hints
            .set_vars
            .iter()
            .map(|(k, val)| (k.capacity() + val.capacity()) as i64)
            .sum::<i64>();
    h.bytes += v.normalized_plan.capacity() as i64
        + v.plan_digest
            .as_ref()
            .map_or(0, |d| (d.bytes().len() + d.string().len()) as i64);
    if let Some(vis) = &v.visit_infos
        && h.first(vis)
    {
        h.bytes += (vis.len() * size_of::<crate::core::planbuilder::VisitInfo>()) as i64;
        for vi in vis.iter() {
            h.bytes += (vi.db.capacity() + vi.table.capacity() + vi.column.capacity()) as i64;
        }
    }
    if let Some(dvis) = &v.definer_visit_infos
        && h.first(dvis)
    {
        h.bytes +=
            (dvis.len() * size_of::<crate::core::planbuilder::DefinerViewVisitInfo>()) as i64;
        for dv in dvis.iter() {
            h.bytes += (dv.db.capacity() + dv.view.capacity()) as i64
                + (dv.visit_infos.capacity() * size_of::<crate::core::planbuilder::VisitInfo>())
                    as i64;
            for vi in &dv.visit_infos {
                h.bytes += (vi.db.capacity() + vi.table.capacity() + vi.column.capacity()) as i64;
            }
        }
    }
    h.server_col_cache(&v.output_columns);
    h.bytes
}

/// Conservative upper bound on `size_of::<tidb_server::column::Info>()` (kept in planner without
/// depending on `tidb-server`; asserted `>= size_of::<Info>()` in `tidb-server` tests).
const SERVER_COL_INFO_STRUCT_BYTES: i64 = 184;
/// Matches `tidb_server::column::MAX_CACHED_WIRE_CHARSETS`.
const SERVER_COL_WIRE_MAX_CHARSETS: i64 = 1;
/// Upper bound on `CachedColumnMeta` + `Arc` + `ArcSwap` + `Vec<Info>` control overhead.
const SERVER_COL_META_OVERHEAD_BYTES: i64 = 128;
/// Upper bound on one `CachedColumnWire` struct + `Arc` + charset name buffer.
const SERVER_COL_WIRE_OVERHEAD_BYTES: i64 = 80;
/// Fallback padding when `db_name` is empty with non-empty `tbl_name` (`current_db` substitution),
/// shared with `tidb-server` via `PlanCacheColSlot::MAX_CACHED_DEFAULT_DB_LEN`.
const SERVER_COL_DEFAULT_DB_PAD: i64 =
    tidb_sessionctx::stmtctx::PlanCacheColSlot::MAX_CACHED_DEFAULT_DB_LEN as i64;

/// Bytes reserved upfront in [`plan_cache_value_heap_size`] for the lazily populated
/// `tidb-server` `CachedColumnMeta` + bounded `CachedColumnWire` payload inside
/// [`PlanCacheValue::server_col_cache`] (excluding the `PlanCacheColSlot` struct + `Arc` header
/// itself, which is always allocated on the `PlanCacheValue`).
#[doc(hidden)]
// glue: upfront lazy payload reservation introspection for memory-accounting tests (#658)
pub fn server_col_cache_lazy_payload_reserved_bytes(v: &PlanCacheValue) -> i64 {
    server_col_cache_lazy_payload_bytes(&v.output_columns)
}

// glue: computes deterministic lazy payload bytes for server_col_cache (#658)
fn server_col_cache_lazy_payload_bytes(names: &tidb_types::field_name::NameSlice) -> i64 {
    let n = names.len();
    if n == 0 {
        return 0;
    }
    let n_i64 = n as i64;
    let mut info_str_bytes: i64 = 0;
    let mut wire_payload_bytes: i64 = 13; // 4B header + up to 9B column-count lenenc
    let mut depends_on_default_db = false;
    for name in names.iter() {
        let db_pad = if name.db_name.l.is_empty() && !name.tbl_name.l.is_empty() {
            depends_on_default_db = true;
            SERVER_COL_DEFAULT_DB_PAD
        } else {
            0
        };
        let db_len = name.db_name.o.len() as i64 + db_pad;
        let tbl_len = name.tbl_name.o.len() as i64;
        let orig_tbl_len = name.orig_tbl_name.o.len() as i64;
        let col_len = name.col_name.o.len().min(256) as i64;
        let orig_col_len = name.orig_col_name.o.len().min(256) as i64;
        let raw_len = name
            .raw_col_name
            .as_ref()
            .map_or(0, |r| r.len().min(256) as i64);
        let col_strs = db_len + tbl_len + orig_tbl_len + col_len + orig_col_len + raw_len;
        info_str_bytes += col_strs;
        // 4B packet header + 4B "def" + 13B fixed tail + 5B lenenc prefixes + name bytes
        // (all supported MySQL `@@character_set_results` encodings are <= UTF-8 byte length).
        wire_payload_bytes +=
            26 + db_len + tbl_len + orig_tbl_len + col_len.max(raw_len) + orig_col_len;
    }
    // CachedColumnMeta: struct + default_db + Arc<Vec<Info>> + Info strings.
    let meta_bytes = SERVER_COL_META_OVERHEAD_BYTES
        + if depends_on_default_db {
            SERVER_COL_DEFAULT_DB_PAD
        } else {
            0
        }
        + ARC_HEADER
        + n_i64 * SERVER_COL_INFO_STRUCT_BYTES
        + info_str_bytes;
    // Bounded wire cache: up to SERVER_COL_WIRE_MAX_CHARSETS framed packet buffers + offsets.
    let one_wire_bytes =
        SERVER_COL_WIRE_OVERHEAD_BYTES + wire_payload_bytes + (n_i64 + 1) * size_of::<u32>() as i64;
    meta_bytes + SERVER_COL_WIRE_MAX_CHARSETS * one_wire_bytes
}

/// The walk of [`plan_cache_value_heap_size`]: the bytes so far and the `Arc`s already
/// counted.
#[derive(Default)]
struct HeapSizer {
    bytes: i64,
    seen: HashSet<usize>,
}

impl HeapSizer {
    /// Deterministic upfront memory accounting for [`PlanCacheValue::server_col_cache`]
    /// (`PlanCacheColSlot` + `CachedColumnMeta` + bounded `CachedColumnWire` charset buffer)
    /// so `PlanCacheValue::memory_usage()` remains immutable after `InstancePlanCache::put`
    /// while covering the server column-metadata cache's heap footprint (`#658`).
    // glue: upfront plan-cache memory accounting for server column-definition cache (#658)
    fn server_col_cache(&mut self, names: &tidb_types::field_name::NameSlice) {
        self.bytes += size_of::<tidb_sessionctx::stmtctx::PlanCacheColSlot>() as i64 + ARC_HEADER;
        self.bytes += server_col_cache_lazy_payload_bytes(names);
    }

    /// Whether the `Arc` at `addr` is counted for the first time.
    // glue: A3 spec §3.5 (an Arc is counted once)
    fn first<T: ?Sized>(&mut self, a: &Arc<T>) -> bool {
        self.seen.insert(Arc::as_ptr(a) as *const () as usize)
    }

    // glue: A3 spec §3.5
    fn plan(&mut self, p: &crate::PhysicalPlanRef) {
        if !self.first(p) {
            return;
        }
        self.bytes += std::mem::size_of_val(p.as_ref()) as i64 + ARC_HEADER;
        self.node(p.as_ref());
    }

    // glue: A3 spec §3.5 (the heap of one node)
    fn node(&mut self, p: &dyn PhysicalPlan) {
        let base = p.base_physical();
        self.bytes += (base.children.capacity() * size_of::<crate::PhysicalPlanRef>()) as i64;
        for c in &base.children {
            self.plan(c);
        }
        if let Some(stats) = p.stats_info()
            && self.first(stats)
        {
            self.bytes += std::mem::size_of_val(stats.as_ref()) as i64 + ARC_HEADER;
        }
        if let Some(meta) = base.sealed_node_meta()
            && self.first(meta)
        {
            self.bytes += size_of::<crate::physicalop::base_physical_plan::SealedNodeMeta>() as i64
                + ARC_HEADER;
        }
        if let Some(fts) = base.sealed_ret_field_types()
            && self.first(fts)
        {
            self.bytes += (fts.len() * size_of::<Arc<FieldType>>()) as i64 + ARC_HEADER;
            for ft in fts.iter() {
                self.field_type(ft);
            }
        }
        if let Some(dec) = base.sealed_row_decoder_meta()
            && self.first(dec)
        {
            self.bytes += size_of::<tidb_tablecodec::rowcodec::decoder::ChunkDecoderMeta>() as i64
                + ARC_HEADER
                + (dec.columns.len() * size_of::<tidb_tablecodec::rowcodec::decoder::ColInfo>())
                    as i64
                + (dec.handle_col_ids.len() * size_of::<i64>()) as i64;
            for col in dec.columns.iter() {
                self.field_type(&col.ft);
            }
        }
        let any = p.as_any();
        match p.kind() {
            PhysicalKind::PointGet => {
                let Some(x) = any.downcast_ref::<PointGetPlan>() else {
                    return; // a test double of the kind
                };
                self.point_get(x);
            }
            PhysicalKind::BatchPointGet => {
                let Some(x) = any.downcast_ref::<BatchPointGetPlan>() else {
                    return; // a test double of the kind
                };
                self.batch_point_get(x);
            }
            PhysicalKind::TableReader => {
                let Some(x) = any.downcast_ref::<PhysicalTableReader>() else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                if let Some(tp) = &x.table_plan {
                    self.plan(tp);
                }
                self.bytes +=
                    (x.table_plans.capacity() * size_of::<crate::PhysicalPlanRef>()) as i64;
                for tp in &x.table_plans {
                    self.plan(tp);
                }
            }
            PhysicalKind::IndexReader => {
                let Some(x) = any.downcast_ref::<PhysicalIndexReader>() else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                if let Some(ip) = &x.index_plan {
                    self.plan(ip);
                }
                self.bytes +=
                    (x.index_plans.capacity() * size_of::<crate::PhysicalPlanRef>()) as i64;
                for ip in &x.index_plans {
                    self.plan(ip);
                }
                self.bytes += (x.output_columns.capacity() * size_of::<usize>()) as i64;
                for c in &x.output_columns {
                    self.column(c);
                }
            }
            PhysicalKind::IndexLookUpReader => {
                let Some(x) =
                    any.downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
                else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                if let Some(ip) = &x.index_plan {
                    self.plan(ip);
                }
                if let Some(tp) = &x.table_plan {
                    self.plan(tp);
                }
                self.bytes +=
                    (x.index_plans.capacity() * size_of::<crate::PhysicalPlanRef>()) as i64;
                for ip in &x.index_plans {
                    self.plan(ip);
                }
                self.bytes +=
                    (x.table_plans.capacity() * size_of::<crate::PhysicalPlanRef>()) as i64;
                for tp in &x.table_plans {
                    self.plan(tp);
                }
                self.bytes +=
                    (x.index_plans_un_nature_orders.capacity() * (2 * size_of::<isize>())) as i64;
                if let Some(c) = &x.extra_handle_col {
                    self.column(c);
                }
                self.bytes += (x.common_handle_cols.capacity() * size_of::<usize>()) as i64;
                for c in &x.common_handle_cols {
                    self.column(c);
                }
            }
            PhysicalKind::IndexMergeReader => {
                let Some(x) =
                    any.downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
                else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                self.bytes +=
                    (x.partial_plans.capacity() * size_of::<crate::PhysicalPlanRef>()) as i64;
                for pp in &x.partial_plans {
                    self.plan(pp);
                }
                if let Some(tp) = &x.table_plan {
                    self.plan(tp);
                }
                self.bytes += (x.partial_plans_flat.capacity()
                    * size_of::<Vec<crate::PhysicalPlanRef>>())
                    as i64;
                for flat in &x.partial_plans_flat {
                    self.bytes += (flat.capacity() * size_of::<crate::PhysicalPlanRef>()) as i64;
                    for pp in flat {
                        self.plan(pp);
                    }
                }
                self.bytes +=
                    (x.table_plans.capacity() * size_of::<crate::PhysicalPlanRef>()) as i64;
                for tp in &x.table_plans {
                    self.plan(tp);
                }
                self.bytes += (x.by_items.capacity() * size_of::<crate::util::ByItems>()) as i64;
                for item in &x.by_items {
                    self.expr(&item.expr);
                }
            }
            PhysicalKind::LocalIndexLookUp => {
                let Some(x) =
                    any.downcast_ref::<crate::core::physical_plans::PhysicalLocalIndexLookUp>()
                else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                self.bytes += (x.index_handle_offsets.capacity() * size_of::<u32>()) as i64;
            }
            PhysicalKind::IndexScan => {
                let Some(x) = any.downcast_ref::<PhysicalIndexScan>() else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                self.exprs(&x.access_condition);
                self.bytes += (x.idx_cols.capacity() * size_of::<usize>()) as i64;
                for c in &x.idx_cols {
                    self.column(c);
                }
                self.bytes += (x.idx_col_lens.capacity() * size_of::<isize>()) as i64;
                self.ranges(&x.ranges);
                self.bytes += (x.columns.capacity() * size_of::<usize>()) as i64;
                self.cistr(&x.db_name);
                if let Some(n) = &x.table_as_name {
                    self.cistr(n);
                }
                if let Some(s) = &x.data_source_schema {
                    self.schema(s);
                }
                self.bytes += x.range_info.capacity() as i64;
                self.by_items(&x.by_items);
                if let Some(c) = &x.pk_is_handle_col {
                    self.column(c);
                }
                self.bytes += x.const_cols_by_cond.capacity() as i64;
                for g in &x.grouped_ranges {
                    self.ranges(g);
                }
                self.bytes += (x.group_by_col_idxs.capacity() * size_of::<isize>()) as i64;
            }
            PhysicalKind::TableScan => {
                let Some(x) = any.downcast_ref::<PhysicalTableScan>() else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                self.exprs(&x.access_condition);
                self.exprs(&x.filter_condition);
                self.exprs(&x.late_materialization_filter_condition);
                self.bytes += (x.columns.capacity() * size_of::<usize>()) as i64;
                self.cistr(&x.db_name);
                self.ranges(&x.ranges);
                if let Some(n) = &x.table_as_name {
                    self.cistr(n);
                }
                self.bytes += x.range_info.capacity() as i64;
                self.bytes += (x.handle_idx.capacity() * size_of::<isize>()) as i64;
                self.by_items(&x.by_items);
                self.bytes += (x.tbl_cols.capacity() * size_of::<usize>()) as i64;
                for c in &x.tbl_cols {
                    self.column(c);
                }
                self.bytes += x.const_cols_by_cond.capacity() as i64;
                for g in &x.grouped_ranges {
                    self.ranges(g);
                }
            }
            PhysicalKind::Selection => {
                let Some(x) = any.downcast_ref::<PhysicalSelection>() else {
                    return; // a test double of the kind
                };
                self.exprs(&x.conditions);
            }
            PhysicalKind::Projection => {
                let Some(x) = any.downcast_ref::<PhysicalProjection>() else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                self.exprs(&x.exprs);
            }
            PhysicalKind::Sort => {
                let Some(x) = any.downcast_ref::<PhysicalSort>() else {
                    return; // a test double of the kind
                };
                self.by_items(&x.by_items);
            }
            PhysicalKind::TopN => {
                let Some(x) = any.downcast_ref::<PhysicalTopN>() else {
                    return; // a test double of the kind
                };
                self.by_items(&x.by_items);
                self.bytes += (x.partition_by.capacity() * size_of::<usize>() * 2) as i64;
            }
            PhysicalKind::Limit => {
                let Some(x) = any.downcast_ref::<PhysicalLimit>() else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                self.bytes += (x.partition_by.capacity() * size_of::<usize>() * 2) as i64;
            }
            PhysicalKind::TableDual => {
                let Some(x) = any.downcast_ref::<PhysicalTableDual>() else {
                    return; // a test double of the kind
                };
                self.schema(p.schema());
                self.names(&x.names);
            }
            PhysicalKind::HashAgg => {
                let Some(x) = any.downcast_ref::<PhysicalHashAgg>() else {
                    return; // a test double of the kind
                };
                self.base_agg(&x.base_agg);
                self.bytes += x.tiflash_pre_agg_mode.capacity() as i64;
            }
            PhysicalKind::StreamAgg => {
                let Some(x) = any.downcast_ref::<PhysicalStreamAgg>() else {
                    return; // a test double of the kind
                };
                self.base_agg(&x.base_agg);
            }
            PhysicalKind::HashJoin => {
                let Some(x) = any.downcast_ref::<PhysicalHashJoin>() else {
                    return; // a test double of the kind
                };
                self.base_join(&x.base_join);
                self.exprs(&x.equal_conditions);
                self.exprs(&x.na_equal_conditions);
            }
            PhysicalKind::MergeJoin => {
                let Some(x) = any.downcast_ref::<PhysicalMergeJoin>() else {
                    return; // a test double of the kind
                };
                self.base_join(&x.base_join);
                self.bytes += (x.compare_funcs.capacity()
                    * size_of::<tidb_expression::builtin_compare::CompareFunc>())
                    as i64;
            }
            PhysicalKind::IndexJoin => {
                let Some(x) = any.downcast_ref::<PhysicalIndexJoin>() else {
                    return; // a test double of the kind
                };
                self.index_join(x);
            }
            PhysicalKind::IndexHashJoin => {
                let Some(x) = any.downcast_ref::<PhysicalIndexHashJoin>() else {
                    return; // a test double of the kind
                };
                self.index_join(&x.index_join);
            }
            PhysicalKind::IndexMergeJoin => {
                let Some(x) = any.downcast_ref::<PhysicalIndexMergeJoin>() else {
                    return; // a test double of the kind
                };
                self.index_join(&x.index_join);
                self.bytes += x.key_off2_key_off_order_by_idx.capacity() as i64 * 8;
                self.bytes += ((x.compare_funcs.capacity() + x.outer_compare_funcs.capacity())
                    * size_of::<tidb_expression::builtin_compare::CompareFunc>())
                    as i64;
            }
            // MaxOneRow holds only BasePhysicalPlan (children walked by visit).
            PhysicalKind::MaxOneRow => {}
            PhysicalKind::UnionScan => {
                if let Some(x) =
                    any.downcast_ref::<crate::core::physical_plans::PhysicalUnionScan>()
                {
                    self.exprs(&x.conditions);
                    if let Some(ref hc) = x.handle_cols {
                        self.bytes += hc.memory_usage();
                    }
                }
            }
            PhysicalKind::UnionAll => {
                if let Some(x) = any.downcast_ref::<crate::core::physical_plans::PhysicalUnionAll>()
                {
                    self.schema(x.sp.schema());
                }
            }
            // Not cacheable yet (instance_cacheable is false): never walked.
            PhysicalKind::Apply
            | PhysicalKind::NominalSort
            | PhysicalKind::Simple
            | PhysicalKind::Set
            | PhysicalKind::Prepare
            | PhysicalKind::Deallocate
            | PhysicalKind::DDL
            | PhysicalKind::ShowNextRowID
            | PhysicalKind::Trace
            | PhysicalKind::ShowDDL
            | PhysicalKind::ShowDDLJobs
            | PhysicalKind::ShowDDLJobQueries
            | PhysicalKind::ShowDDLJobQueriesWithRange
            | PhysicalKind::AdminShowBDRRole
            | PhysicalKind::ShowSlow
            | PhysicalKind::ReloadExprPushdownBlacklist
            | PhysicalKind::ReloadOptRuleBlacklist
            | PhysicalKind::SQLBindPlan
            | PhysicalKind::Explain
            | PhysicalKind::MemTable
            | PhysicalKind::TableSample
            | PhysicalKind::Show
            | PhysicalKind::CTE
            | PhysicalKind::CTEDefinition
            | PhysicalKind::CTETable
            | PhysicalKind::Window
            | PhysicalKind::Expand
            | PhysicalKind::Shuffle
            | PhysicalKind::ShuffleReceiverStub
            | PhysicalKind::ScalarSubQuery => {}
        }
    }

    // glue: A3 spec §3.5
    fn base_join(&mut self, x: &BasePhysicalJoin) {
        self.schema(x.sp.schema());
        self.exprs(&x.left_conditions);
        self.exprs(&x.right_conditions);
        self.exprs(&x.other_conditions);
        for keys in [
            &x.outer_join_keys,
            &x.inner_join_keys,
            &x.left_join_keys,
            &x.right_join_keys,
            &x.left_na_join_keys,
            &x.right_na_join_keys,
        ] {
            self.bytes += (keys.capacity() * size_of::<Arc<Column>>()) as i64;
            for c in keys {
                self.column(c);
            }
        }
        self.bytes += x.is_null_eq.capacity() as i64;
        self.datums(&x.default_values);
    }

    /// The index join's own fields: `innerPlan` is the inner child (walked with the
    /// children), the ranges, the offsets and the hash keys; the compare filters' manager
    /// is counted with its Go memory usage.
    // glue: A3 spec §3.5
    fn index_join(&mut self, x: &PhysicalIndexJoin) {
        self.base_join(&x.base_join);
        if let crate::core::index_join_path::IndexJoinRanges::Mutable(m) = &x.ranges {
            self.bytes += m.range_info.capacity() as i64;
        }
        self.ranges(x.ranges.range());
        self.bytes += ((x.key_off2_idx_off.capacity() + x.idx_col_lens.capacity()) * 8) as i64;
        if let Some(cf) = &x.compare_filters {
            self.bytes += cf.memory_usage();
        }
        for keys in [&x.outer_hash_keys, &x.inner_hash_keys] {
            self.bytes += (keys.capacity() * size_of::<Arc<Column>>()) as i64;
            for c in keys {
                self.column(c);
            }
        }
    }

    // glue: A3 spec §3.5
    fn base_agg(&mut self, x: &BasePhysicalAgg) {
        self.schema(x.sp.schema());
        self.bytes += (x.agg_funcs.capacity() * size_of::<AggFuncDesc>()) as i64;
        for f in &x.agg_funcs {
            self.bytes += f.base.name.capacity() as i64;
            self.exprs(&f.base.args);
            if self.first(&f.base.ret_tp) {
                self.bytes += size_of::<FieldType>() as i64 + ARC_HEADER;
                self.field_type_heap(&f.base.ret_tp);
            }
            self.bytes += (f.order_by_items.capacity()
                * size_of::<tidb_expression::byitem::ByItems>()) as i64;
            for item in &f.order_by_items {
                self.expr(&item.expr);
            }
        }
        self.exprs(&x.group_by_items);
        self.bytes +=
            (x.mpp_partition_cols.capacity() * size_of::<Arc<MPPPartitionColumn>>()) as i64;
        for c in &x.mpp_partition_cols {
            if self.first(c) {
                self.bytes += size_of::<MPPPartitionColumn>() as i64 + ARC_HEADER;
                self.column(&c.col);
            }
        }
    }

    // glue: A3 spec §3.5
    fn point_get(&mut self, x: &PointGetPlan) {
        self.bytes += (x.probe_parents.capacity()
            * size_of::<crate::physicalop::base_physical_plan::ProbeParent>())
            as i64;
        for pp in &x.probe_parents {
            if let Some(stats) = &pp.outer_child_stats
                && self.first(stats)
            {
                self.bytes += std::mem::size_of_val(stats.as_ref()) as i64 + ARC_HEADER;
            }
        }
        self.bytes += (x.partition_names.capacity() * size_of::<CIStr>()) as i64;
        for n in &x.partition_names {
            self.cistr(n);
        }
        self.bytes += x.db_name.capacity() as i64;
        self.schema(&x.schema);
        if let Some(c) = &x.handle_constant
            && self.first(c)
        {
            self.bytes += size_of::<tidb_expression::constant::Constant>() as i64 + ARC_HEADER;
            self.datum_heap(&c.value);
            self.field_type_heap(&c.ret_type);
        }
        if let Some(ft) = &x.handle_field_type
            && self.first(ft)
        {
            self.bytes += size_of::<FieldType>() as i64 + ARC_HEADER;
            self.field_type_heap(ft);
        }
        self.datums(&x.index_values);
        self.bytes += (x.index_constants.capacity() * size_of::<usize>()) as i64;
        for c in x.index_constants.iter().flatten() {
            if self.first(c) {
                self.bytes += size_of::<tidb_expression::constant::Constant>() as i64 + ARC_HEADER;
                self.datum_heap(&c.value);
                self.field_type_heap(&c.ret_type);
            }
        }
        self.bytes += (x.cols_field_type.capacity() * size_of::<usize>()) as i64;
        for ft in &x.cols_field_type {
            if self.first(ft) {
                self.bytes += size_of::<FieldType>() as i64 + ARC_HEADER;
                self.field_type_heap(ft);
            }
        }
        self.bytes += (x.idx_cols.capacity() * size_of::<usize>()) as i64;
        for c in &x.idx_cols {
            self.column(c);
        }
        self.bytes += (x.idx_col_lens.capacity() * size_of::<isize>()) as i64;
        self.exprs(&x.access_conditions);
        self.names(&x.output_names);
        // `columns` are the table's ColumnInfos (InfoSchema metadata): only the vector.
        self.bytes += (x.columns.capacity() * size_of::<usize>()) as i64;
        self.bytes += x.unfold_from_wild_card.capacity() as i64;
        self.bytes += (x.cols_in_where_clause.capacity() * size_of::<String>()) as i64;
        for s in &x.cols_in_where_clause {
            self.bytes += s.capacity() as i64;
        }
        self.bytes += (x.access_cols.capacity() * size_of::<usize>()) as i64;
        for c in &x.access_cols {
            self.column(c);
        }
    }

    // glue: A3 spec §3.5
    fn constant(&mut self, c: &Arc<tidb_expression::constant::Constant>) {
        if self.first(c) {
            self.bytes += size_of::<tidb_expression::constant::Constant>() as i64 + ARC_HEADER;
            self.datum_heap(&c.value);
            self.field_type_heap(&c.ret_type);
        }
    }

    // glue: A3 spec §3.5
    fn field_type(&mut self, ft: &Arc<FieldType>) {
        if self.first(ft) {
            self.bytes += size_of::<FieldType>() as i64 + ARC_HEADER;
            self.field_type_heap(ft);
        }
    }

    // glue: A3 spec §3.5 (the heap of a BatchPointGetPlan)
    fn batch_point_get(&mut self, x: &BatchPointGetPlan) {
        self.bytes += (x.probe_parents.capacity()
            * size_of::<crate::physicalop::base_physical_plan::ProbeParent>())
            as i64;
        for pp in &x.probe_parents {
            if let Some(stats) = &pp.outer_child_stats
                && self.first(stats)
            {
                self.bytes += std::mem::size_of_val(stats.as_ref()) as i64 + ARC_HEADER;
            }
        }
        self.bytes += (x.partition_names.capacity() * size_of::<CIStr>()) as i64;
        for n in &x.partition_names {
            self.cistr(n);
        }
        self.bytes += x.db_name.capacity() as i64;
        self.schema(&x.schema);
        self.names(&x.names);
        // The handles of a batch point get are int handles (no heap of their own).
        self.bytes += (x.handles.capacity() * size_of::<tidb_kv::key::Handle>()) as i64;
        if let Some(ft) = &x.handle_type {
            self.field_type(ft);
        }
        self.bytes += (x.handle_params.capacity() * size_of::<usize>()) as i64;
        for c in x.handle_params.iter().flatten() {
            self.constant(c);
        }
        self.bytes += (x.index_values.capacity() * size_of::<Vec<Datum>>()) as i64;
        for vals in &x.index_values {
            self.datums(vals);
        }
        self.bytes += (x.index_value_params.capacity() * size_of::<Vec<usize>>()) as i64;
        for params in &x.index_value_params {
            self.bytes += (params.capacity() * size_of::<usize>()) as i64;
            for c in params.iter().flatten() {
                self.constant(c);
            }
        }
        self.bytes += (x.index_col_types.capacity() * size_of::<usize>()) as i64;
        for ft in x.index_col_types.iter().flatten() {
            self.field_type(ft);
        }
        self.exprs(&x.access_conditions);
        self.bytes += (x.idx_cols.capacity() * size_of::<usize>()) as i64;
        for c in &x.idx_cols {
            self.column(c);
        }
        self.bytes += (x.idx_col_lens.capacity() * size_of::<isize>()) as i64;
        self.bytes += (x.partition_idxs.capacity() * size_of::<isize>()) as i64;
        // `columns` are the table's ColumnInfos (InfoSchema metadata): only the vector.
        self.bytes += (x.columns.capacity() * size_of::<usize>()) as i64;
        self.bytes += x.unfold_from_wild_card.capacity() as i64;
        self.bytes += (x.cols_in_where_clause.capacity() * size_of::<String>()) as i64;
        for s in &x.cols_in_where_clause {
            self.bytes += s.capacity() as i64;
        }
        self.bytes += (x.access_cols.capacity() * size_of::<usize>()) as i64;
        for c in &x.access_cols {
            self.column(c);
        }
    }

    // glue: A3 spec §3.5
    fn schema(&mut self, s: &Schema) {
        self.bytes += (s.columns.capacity() * size_of::<usize>()) as i64;
        for c in &s.columns {
            self.column(c);
        }
        for keys in [&s.keys, &s.unique_keys] {
            self.bytes += (keys.capacity() * size_of::<Vec<usize>>()) as i64;
            for k in keys.iter() {
                self.bytes += (k.capacity() * size_of::<usize>()) as i64;
                for c in k.iter() {
                    self.column(c);
                }
            }
        }
    }

    // glue: A3 spec §3.5
    fn column(&mut self, c: &Arc<Column>) {
        if !self.first(c) {
            return;
        }
        self.bytes += size_of::<Column>() as i64 + ARC_HEADER;
        self.column_heap(c);
    }

    // glue: A3 spec §3.5
    fn column_heap(&mut self, c: &Column) {
        if self.first(&c.ret_type) {
            self.bytes += size_of::<FieldType>() as i64 + ARC_HEADER;
            self.field_type_heap(&c.ret_type);
        }
        self.bytes += c.orig_name.capacity() as i64;
        if let Some(h) = c.hashcode.get() {
            self.bytes += h.capacity() as i64;
        }
        if let Some(e) = &c.virtual_expr {
            self.expr(e);
        }
    }

    // glue: A3 spec §3.5
    fn exprs(&mut self, es: &[ExprRef]) {
        self.bytes += std::mem::size_of_val(es) as i64;
        for e in es {
            self.expr(e);
        }
    }

    // glue: A3 spec §3.5
    fn by_items(&mut self, items: &[ByItems]) {
        self.bytes += std::mem::size_of_val(items) as i64;
        for i in items {
            self.expr(&i.expr);
        }
    }

    // glue: A3 spec §3.5 (an expression tree, shared nodes once)
    fn expr(&mut self, e: &ExprRef) {
        if !self.first(e) {
            return;
        }
        self.bytes += size_of::<Expr>() as i64 + ARC_HEADER;
        match &**e {
            Expr::Column(c) => self.column_heap(c),
            Expr::CorrelatedColumn(c) => self.column_heap(&c.column),
            Expr::Constant(c) => {
                self.datum_heap(&c.value);
                self.field_type_heap(&c.ret_type);
                if let Some(d) = &c.deferred_expr {
                    self.expr(d);
                }
            }
            Expr::ScalarSubQuery(s) => {
                self.field_type_heap(&s.constant.ret_type);
            }
            Expr::ScalarFunction(f) => {
                self.cistr(&f.func_name);
                if let Some(h) = f.hashcode.get() {
                    self.bytes += h.capacity() as i64;
                }
                if let Some(h) = f.canonicalhashcode.get() {
                    self.bytes += h.capacity() as i64;
                }
                let func = &f.function;
                if self.first(&func.tp) {
                    self.bytes += size_of::<FieldType>() as i64 + ARC_HEADER;
                    self.field_type_heap(&func.tp);
                }
                self.exprs(&func.args);
            }
        }
    }

    // glue: A3 spec §3.5
    fn ranges(&mut self, rs: &[Range]) {
        self.bytes += std::mem::size_of_val(rs) as i64;
        for r in rs {
            self.datums(&r.low_val);
            self.datums(&r.high_val);
            self.bytes += (r.collators.capacity() * 2 * size_of::<usize>()) as i64;
        }
    }

    // glue: A3 spec §3.5
    fn datums(&mut self, ds: &Vec<Datum>) {
        self.bytes += (ds.capacity() * size_of::<Datum>()) as i64;
        for d in ds {
            self.datum_heap(d);
        }
    }

    /// The heap of a datum: its byte buffer and an owned collation name (`Datum.MemUsage`
    /// less the struct).
    // glue: A3 spec §3.5
    fn datum_heap(&mut self, d: &Datum) {
        self.bytes += (d.mem_usage() - EmptyDatumSize).max(0);
    }

    // glue: A3 spec §3.5
    fn field_type_heap(&mut self, ft: &FieldType) {
        for e in ft.get_elems().into_iter().flatten() {
            self.bytes += (size_of::<Vec<u8>>() + e.len()) as i64;
        }
    }

    // glue: A3 spec §3.5
    fn cistr(&mut self, s: &CIStr) {
        self.bytes += (s.o.capacity() + s.l.capacity()) as i64;
    }

    // glue: A3 spec §3.5
    fn names(&mut self, names: &NameSlice) {
        self.bytes += (names.capacity() * size_of::<usize>()) as i64;
        for n in names {
            if !self.first(n) {
                continue;
            }
            self.bytes += std::mem::size_of_val(n.as_ref()) as i64 + ARC_HEADER;
            for s in [
                &n.orig_tbl_name,
                &n.orig_col_name,
                &n.db_name,
                &n.tbl_name,
                &n.col_name,
            ] {
                self.cistr(s);
            }
            if let Some(raw) = &n.raw_col_name {
                self.bytes += raw.capacity() as i64;
            }
        }
    }
}

/// A hash of what a cached plan holds that execution or a later statement could change:
/// for every node (children, the reader's chain, probe parents) its kind and id, its
/// `sealed` bit and cost memo, the point get's handle and index values, and the table
/// scan's ranges. The regression tests of the plan-cache exception A3 (spec §2.3 rows 9a
/// and 9b, §5.2) compare it before and after executing a cached plan.
// glue: A3 spec §5.2 (the structural hash of a cached plan)
pub fn plan_structure_hash(p: &dyn PhysicalPlan) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    structure_into(p, &mut h);
    // glue: A3 spec §5.2 (the walk of plan_structure_hash)
    fn structure_into(p: &dyn PhysicalPlan, h: &mut std::collections::hash_map::DefaultHasher) {
        format!("{:?}", p.kind()).hash(h);
        p.id().hash(h);
        let base = p.base_physical();
        base.is_sealed().hash(h);
        base.with_cost(|c| {
            c.plan_cost_init.hash(h);
            c.plan_cost.to_bits().hash(h);
            c.plan_cost_ver2.get_cost().to_bits().hash(h);
        });
        format!("{:?}", p.schema().columns.len()).hash(h);
        if let Some(x) = p.as_any().downcast_ref::<PointGetPlan>() {
            format!("{:?}", x.handle).hash(h);
            format!("{:?}", x.index_values).hash(h);
            for pp in &x.probe_parents {
                format!("{:?}/{}", pp.kind, pp.outer_child_id).hash(h);
            }
        }
        if let Some(x) = p.as_any().downcast_ref::<PhysicalTableScan>() {
            format!("{:?}", x.ranges).hash(h);
            format!("{:?}", x.grouped_ranges).hash(h);
        }
        if let Some(x) = p.as_any().downcast_ref::<PhysicalTableReader>() {
            x.table_plans.len().hash(h);
        }
        if let Some(x) = p.as_any().downcast_ref::<PhysicalIndexScan>() {
            format!("{:?}", x.ranges).hash(h);
            format!("{:?}", x.grouped_ranges).hash(h);
        }
        if let Some(x) = p.as_any().downcast_ref::<PhysicalIndexReader>() {
            x.index_plans.len().hash(h);
        }
        if let Some(x) = p
            .as_any()
            .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
        {
            x.index_look_up_push_down.hash(h);
            x.paging.load(std::sync::atomic::Ordering::Relaxed).hash(h);
            x.pushed_limit.map(|l| (l.offset, l.count)).hash(h);
            x.index_plans.len().hash(h);
            x.table_plans.len().hash(h);
        }
        if let Some(x) = p
            .as_any()
            .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
        {
            x.is_intersection_type.hash(h);
            x.access_mv_index.hash(h);
            x.keep_order.hash(h);
            x.pushed_limit.map(|l| (l.offset, l.count)).hash(h);
            x.partial_plans.len().hash(h);
            x.partial_plans_flat.len().hash(h);
            x.table_plans.len().hash(h);
        }
        if let Some(x) = p
            .as_any()
            .downcast_ref::<crate::core::physical_plans::PhysicalLocalIndexLookUp>()
        {
            x.index_handle_offsets.hash(h);
        }
        for inner in inner_plans(p) {
            structure_into(inner.as_ref(), h);
        }
        for c in p.children() {
            structure_into(c.as_ref(), h);
        }
    }
    h.finish()
}

#[cfg(test)]
mod seal_exec_meta_tests {
    use std::sync::Arc;

    use tidb_base::mysql::{PriKeyFlag, TypeLonglong, TypeVarchar};
    use tidb_expression::{Column, new_schema};
    use tidb_model::{ColumnInfo, TableInfo};
    use tidb_types::field_type::new_field_type;

    use crate::PhysicalPlan;
    use crate::core::physical_plans::{PhysicalProjection, PhysicalTableReader, PhysicalTableScan};
    use crate::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};

    use super::{seal_exec_meta_tree, seal_plan};

    fn make_wide_schema(ncols: usize) -> tidb_expression::Schema {
        let mut pk_ft = new_field_type(TypeLonglong);
        pk_ft.add_flag(PriKeyFlag);
        let mut cols = Vec::with_capacity(ncols);
        for i in 0..ncols {
            let ft = if i == 0 {
                pk_ft.clone()
            } else {
                new_field_type(TypeVarchar)
            };
            cols.push(Arc::new(Column {
                id: (i + 1) as i64,
                unique_id: (i + 1) as i64,
                index: i as isize,
                ret_type: Arc::new(ft),
                ..Column::default()
            }));
        }
        new_schema(cols)
    }

    fn make_wide_table(ncols: usize) -> Arc<TableInfo> {
        let mut cols = Vec::with_capacity(ncols);
        for i in 0..ncols {
            cols.push(Arc::new(ColumnInfo {
                id: (i + 1) as i64,
                offset: i as isize,
                ..ColumnInfo::default()
            }));
        }
        Arc::new(TableInfo {
            id: 42,
            pk_is_handle: true,
            columns: Some(cols),
            ..TableInfo::default()
        })
    }

    #[test]
    fn seal_exec_meta_tree_populates_ret_field_types_and_decoder_meta_and_preserves_across_clone() {
        let schema = make_wide_schema(16);
        let tbl = make_wide_table(16);

        // 1. PointGetPlan: seal_exec_meta_tree populates both OnceLocks without flipping is_sealed.
        let pg = PointGetPlan {
            schema: schema.clone(),
            tbl_info: Arc::clone(&tbl),
            ..PointGetPlan::default()
        };
        assert!(!pg.base.is_sealed());
        assert!(pg.sealed_ret_field_types().is_none());
        assert!(pg.sealed_row_decoder_meta().is_none());

        seal_exec_meta_tree(&pg);
        assert!(!pg.base.is_sealed());
        let pg_ret = pg.sealed_ret_field_types().expect("ret_field_types sealed");
        let pg_meta = pg.sealed_row_decoder_meta().expect("decoder_meta sealed");
        assert_eq!(pg_ret.len(), 16);
        assert_eq!(pg_meta.columns.len(), 16);
        assert_eq!(&*pg_meta.handle_col_ids, &[1]);
        for (ft, col) in pg_ret.iter().zip(&schema.columns) {
            assert!(Arc::ptr_eq(ft, &col.ret_type));
        }
        for (ci, col) in pg_meta.columns.iter().zip(&schema.columns) {
            assert_eq!(ci.id, col.id);
            assert!(Arc::ptr_eq(&ci.ft, &col.ret_type));
        }

        // Cloning preserves both frozen Arcs in O(1) (same Arc pointer).
        let pg_clone = pg.clone();
        assert!(Arc::ptr_eq(
            pg_ret,
            pg_clone.sealed_ret_field_types().unwrap()
        ));
        assert!(Arc::ptr_eq(
            pg_meta,
            pg_clone.sealed_row_decoder_meta().unwrap()
        ));

        // 2. BatchPointGetPlan: seal_plan flips is_sealed and populates both OnceLocks.
        let bpg = BatchPointGetPlan {
            schema: schema.clone(),
            tbl_info: Arc::clone(&tbl),
            ..BatchPointGetPlan::default()
        };
        seal_plan(&bpg);
        assert!(bpg.base.is_sealed());
        assert_eq!(bpg.sealed_ret_field_types().unwrap().len(), 16);
        assert_eq!(bpg.sealed_row_decoder_meta().unwrap().columns.len(), 16);
        assert_eq!(
            &*bpg.sealed_row_decoder_meta().unwrap().handle_col_ids,
            &[1]
        );

        // 3. Projection -> TableReader -> inner TableScan: walks children and inner_plans.
        let mut scan = PhysicalTableScan::default();
        scan.set_schema(schema.clone());
        let scan_ref: crate::PhysicalPlanRef = Arc::new(scan);

        let mut reader = PhysicalTableReader::default();
        reader.set_schema(schema.clone());
        reader.table_plan = Some(Arc::clone(&scan_ref));
        reader.table_plans = vec![Arc::clone(&scan_ref)];
        let reader_ref: crate::PhysicalPlanRef = Arc::new(reader);

        let mut proj = PhysicalProjection::default();
        proj.set_schema(schema);
        proj.set_children(vec![Arc::clone(&reader_ref)]);

        seal_exec_meta_tree(&proj);
        assert_eq!(proj.sealed_ret_field_types().unwrap().len(), 16);
        assert_eq!(reader_ref.sealed_ret_field_types().unwrap().len(), 16);
        assert_eq!(scan_ref.sealed_ret_field_types().unwrap().len(), 16);
    }

    #[test]
    fn seal_exec_meta_tree_populates_physical_union_scan_decoder_meta_and_logical_table_id() {
        use crate::core::physical_plans::{
            PhysicalIndexLookUpReader, PhysicalIndexReader, PhysicalSelection, PhysicalTableReader,
            PhysicalTableScan, PhysicalUnionAll, PhysicalUnionScan,
        };
        use tidb_model::{PartitionDefinition, PartitionInfo};

        let mut tbl_val = (*make_wide_table(16)).clone();
        tbl_val.id = 2000;
        tbl_val.revision = 7;
        tbl_val.update_ts = 123456;
        tbl_val.partition = Some(Box::new(PartitionInfo {
            enable: true,
            definitions: Some(vec![
                PartitionDefinition {
                    id: 2001,
                    ..PartitionDefinition::default()
                },
                PartitionDefinition {
                    id: 2002,
                    ..PartitionDefinition::default()
                },
            ]),
            ..PartitionInfo::default()
        }));
        let tbl = Arc::new(tbl_val);
        let schema = make_wide_schema(16);

        // 1. UnionScan -> TableReader -> TableScan
        let mut ts = PhysicalTableScan {
            table: Arc::clone(&tbl),
            physical_table_id: 2001,
            ..PhysicalTableScan::default()
        };
        ts.set_schema(schema.clone());
        let ts_ref: crate::PhysicalPlanRef = Arc::new(ts);

        let mut tr = PhysicalTableReader::default();
        tr.set_schema(schema.clone());
        tr.table_plan = Some(Arc::clone(&ts_ref));
        tr.table_plans = vec![Arc::clone(&ts_ref)];
        let tr_ref: crate::PhysicalPlanRef = Arc::new(tr);

        let mut us_tr = PhysicalUnionScan::default();
        us_tr.base.set_children(vec![Arc::clone(&tr_ref)]);
        seal_exec_meta_tree(&us_tr);
        let dm = us_tr
            .sealed_row_decoder_meta()
            .expect("UnionScan->TableReader seals ChunkDecoderMeta");
        assert_eq!(dm.columns.len(), 16);
        assert_eq!(&*dm.handle_col_ids, &[1]);
        assert_eq!(
            dm.table_id, 2000,
            "table_id must be logical TableInfo.id (2000), not physical partition id (2001)"
        );
        assert_eq!(dm.table_revision, 7);
        assert_eq!(dm.table_update_ts, 123456);
        assert_eq!(us_tr.sealed_ret_field_types().unwrap().len(), 16);

        // 2. UnionScan -> Selection -> IndexLookUpReader -> TableScan
        let mut il = PhysicalIndexLookUpReader::default();
        il.set_schema(schema.clone());
        il.table_plan = Some(Arc::clone(&ts_ref));
        il.table_plans = vec![Arc::clone(&ts_ref)].into();
        let il_ref: crate::PhysicalPlanRef = Arc::new(il);

        let mut sel = PhysicalSelection::default();
        sel.base.set_children(vec![Arc::clone(&il_ref)]);
        let sel_ref: crate::PhysicalPlanRef = Arc::new(sel);

        let mut us_il = PhysicalUnionScan::default();
        us_il.base.set_children(vec![sel_ref]);
        seal_plan(&us_il);
        assert!(us_il.base.is_sealed());
        let dm_il = us_il
            .sealed_row_decoder_meta()
            .expect("UnionScan->Selection->IndexLookUp seals ChunkDecoderMeta");
        assert_eq!(dm_il.table_id, 2000);
        assert_eq!(dm_il.table_revision, 7);
        let us_il_clone = us_il.clone();
        assert!(Arc::ptr_eq(
            dm_il,
            us_il_clone.sealed_row_decoder_meta().unwrap()
        ));

        // 3. UnionScan -> UnionAll -> [TableReader(p1), TableReader(p2)] (static partition prune)
        let mut ts2 = PhysicalTableScan {
            table: Arc::clone(&tbl),
            physical_table_id: 2002,
            ..PhysicalTableScan::default()
        };
        ts2.set_schema(schema.clone());
        let ts2_ref: crate::PhysicalPlanRef = Arc::new(ts2);
        let mut tr2 = PhysicalTableReader::default();
        tr2.set_schema(schema.clone());
        tr2.table_plan = Some(Arc::clone(&ts2_ref));
        tr2.table_plans = vec![ts2_ref];
        let tr2_ref: crate::PhysicalPlanRef = Arc::new(tr2);

        let mut ua = PhysicalUnionAll::default();
        ua.set_schema(schema.clone());
        ua.sp.base.set_children(vec![tr_ref, tr2_ref]);
        let ua_ref: crate::PhysicalPlanRef = Arc::new(ua);

        let mut us_part = PhysicalUnionScan::default();
        us_part.base.set_children(vec![ua_ref]);
        seal_exec_meta_tree(&us_part);
        let dm_part = us_part
            .sealed_row_decoder_meta()
            .expect("UnionScan->UnionAll->TableReader seals ChunkDecoderMeta");
        assert_eq!(dm_part.table_id, 2000);
        assert_eq!(dm_part.table_revision, 7);

        // 4. UnionScan -> IndexReader has no TableScan, so row_decoder_meta stays None.
        let mut ir = PhysicalIndexReader::default();
        ir.sp.set_schema(Some(schema));
        let mut us_ir = PhysicalUnionScan::default();
        us_ir.base.set_children(vec![Arc::new(ir)]);
        seal_exec_meta_tree(&us_ir);
        assert!(us_ir.sealed_row_decoder_meta().is_none());
        assert_eq!(us_ir.sealed_ret_field_types().unwrap().len(), 16);
    }
}
