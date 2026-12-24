//! go-file: pkg/planner/core/plan_to_pb.go
//!
//! `ToPB` of the operators of the ported vertical slices (VS1 + VS2 physical aggregation) that
//! run in the coprocessor (block D10.9): the pushed-down part of a table reader becomes a list
//! (TiKV) or a tree (TiFlash) of `tipb.Executor`s, the DAG request the table reader executor sends.
//!
//! - The protobuf encoding must equal Go's byte for byte. gogoproto marshals the
//!   non-nullable proto2 fields of `tipb.Executor` (`tp`, `fine_grained_shuffle_stream_count`,
//!   `fine_grained_shuffle_batch_size`), `tipb.TopN.limit` and `tipb.Limit.limit` always, and
//!   Go sets the pointer fields `executor_id` (to `""` when there is none), `keep_order` and
//!   `is_fast_scan` always; the Rust messages set them explicitly, as `expr_to_pb.rs` does for
//!   `tipb.Expr` (`new_executor`).
//! - Expressions are converted with the evaluation state carried by `BuildPBContext.corr_values`
//!   (empty while planning; populated with the current outer row's correlated values when an
//!   Apply inner reader rebuilds its DAG request).
//! - The operators' `ToPB` are inherent methods here; the `PhysicalPlan` trait methods in
//!   `core/physical_plans.rs` dispatch to them.
//! - Fields the slice does not carry (D10.1 spec §3): `runtimeFilterList` and
//!   `maxWaitTimeMs` (TiFlash runtime filters: `RuntimeFilterListToPB` of a nil list gives an
//!   empty list, the wait time is 0) and `AnnIndexExtra` (vector indexes, nil).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_base::kv::{StoreType, TiFlash, TiKV};
use tidb_expr_pushdown::aggregation::agg_func_to_pb_expr;
use tidb_expr_pushdown::aggregation::window_func::window_func_to_pb_expr;
use tidb_expr_pushdown::expr_to_pb::{
    expressions_to_pb_list, projection_expressions_to_pb_list, sort_by_item_to_pb,
};
use tidb_expr_pushdown::grouping_sets::grouping_sets_to_pb;
use tidb_expression::{EvalState, Expr, ExprRef};
use tidb_infoschema::tables::{
    build_table_scan_from_infos, set_pb_columns_default_value, try_get_common_pk_column_ids,
};
use tidb_infoschema::util::misc::columns_to_proto;
use tidb_model::{
    ColumnInfo, ExtraHandleID, ExtraPhysTblID, IndexInfo, new_extra_handle_col_info,
    new_extra_phys_tbl_id_col_info,
};
use tidb_sessionctx::planctx::BuildPBContext;
use tidb_sessionctx::ranger::Range;
use tidb_sessionctx::variable::session_methods::to_tipb_tiflash_pre_agg_mode;
use tipb::ExecType;

use crate::base::PhysicalPlan;
use crate::core::physical_plans::{
    PhysicalExpand, PhysicalHashAgg, PhysicalIndexScan, PhysicalLimit, PhysicalProjection,
    PhysicalSelection, PhysicalSort, PhysicalStreamAgg, PhysicalTableScan, PhysicalTopN,
    PhysicalWindow,
};
use crate::util::misc::get_push_down_ctx_from_build_pb_context;

/// `&tipb.Executor{Tp: tp, ExecutorId: &executorID, ...}`: the fields gogoproto always
/// marshals are set (see the module doc).
// glue: the struct literal of tipb.Executor (gogoproto non-nullable fields)
fn new_executor(tp: ExecType, executor_id: String) -> tipb::Executor {
    let mut e = tipb::Executor::default();
    e.set_tp(tp);
    e.set_executor_id(executor_id);
    e.set_fine_grained_shuffle_stream_count(0);
    e.set_fine_grained_shuffle_batch_size(0);
    e
}

/// Reconstructs the `EvalState` carried by `ctx` (empty at plan time, populated under Apply).
// glue: N4 §3.4 bridge from BuildPBContext.corr_values into EvalState
fn eval_state_of(ctx: &BuildPBContext) -> EvalState {
    EvalState::from_corr_values(ctx.corr_values.clone())
}

/// `expression.SortByItemToPB` of an item the push down check accepted. Go appends a nil
/// `*tipb.ByItem` when the conversion fails, and marshalling the DAG then dereferences it;
/// Rust panics here (spec §5 item 5).
// glue: SortByItemToPB's nil result (Go panics when the DAG is marshalled)
fn sort_by_item(ctx: &BuildPBContext, expr: &Expr, desc: bool) -> tipb::ByItem {
    let client = ctx.get_client();
    let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
    let eval_state = eval_state_of(ctx);
    sort_by_item_to_pb(&*eval_ctx, &eval_state, &*client, expr, desc)
        .expect("SortByItemToPB of a pushed-down item")
}

impl PhysicalHashAgg {
    /// ToPB implements PhysicalPlan ToPB interface.
    // go: PhysicalHashAgg.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        let client = ctx.get_client();
        let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
        let eval_state = eval_state_of(ctx);
        let group_by_exprs =
            expressions_to_pb_list(&*eval_ctx, &eval_state, &self.group_by_items, &*client)?;
        let mut agg_exec = tipb::Aggregation::default();
        agg_exec.set_group_by(group_by_exprs.into());
        // gogoproto non-nullable bool field: Go always marshals streamed = false.
        agg_exec.set_streamed(false);
        let push_down_ctx = get_push_down_ctx_from_build_pb_context(ctx);
        for agg_func in &self.agg_funcs {
            let agg = agg_func_to_pb_expr(&push_down_ctx, agg_func, store_type)?;
            agg_exec.mut_agg_func().push(agg);
        }
        let mut executor_id = String::new();
        if store_type == TiFlash {
            agg_exec.set_child(self.children()[0].to_pb(ctx, store_type)?);
            executor_id = self.explain_id(None);
            // If p.tiflashPreAggMode is empty, means no need to consider preagg mode.
            // For example it's the second stage of hashagg.
            if !self.tiflash_pre_agg_mode.is_empty() {
                let (pre_agg_mode_val, ok) =
                    to_tipb_tiflash_pre_agg_mode(&self.tiflash_pre_agg_mode);
                if !ok {
                    return Err(errors::errorf(
                        "unexpected tiflash pre agg mode: %v",
                        &[Arg::from(self.tiflash_pre_agg_mode.clone())],
                    ));
                }
                agg_exec.set_pre_agg_mode(pre_agg_mode_val);
            }
        }
        let mut e = new_executor(ExecType::TypeAggregation, executor_id);
        e.set_aggregation(agg_exec);
        e.set_fine_grained_shuffle_stream_count(
            self.base_agg
                .sp
                .base
                .tiflash_fine_grained_shuffle_stream_count,
        );
        e.set_fine_grained_shuffle_batch_size(ctx.tiflash_fine_grained_shuffle_batch_size);
        Ok(e)
    }
}

impl PhysicalStreamAgg {
    /// ToPB implements PhysicalPlan ToPB interface.
    // go: PhysicalStreamAgg.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        let client = ctx.get_client();
        let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
        let push_down_ctx = get_push_down_ctx_from_build_pb_context(ctx);
        let eval_state = eval_state_of(ctx);
        let group_by_exprs =
            expressions_to_pb_list(&*eval_ctx, &eval_state, &self.group_by_items, &*client)?;
        let mut agg_exec = tipb::Aggregation::default();
        agg_exec.set_group_by(group_by_exprs.into());
        // gogoproto non-nullable bool field: Go always marshals streamed = false.
        agg_exec.set_streamed(false);
        for agg_func in &self.agg_funcs {
            let agg = agg_func_to_pb_expr(&push_down_ctx, agg_func, store_type)?;
            agg_exec.mut_agg_func().push(agg);
        }
        let mut executor_id = String::new();
        if store_type == TiFlash {
            agg_exec.set_child(self.children()[0].to_pb(ctx, store_type)?);
            executor_id = self.explain_id(None);
        }
        let mut e = new_executor(ExecType::TypeStreamAgg, executor_id);
        e.set_aggregation(agg_exec);
        Ok(e)
    }
}

impl PhysicalSelection {
    /// ToPB implements PhysicalPlan ToPB interface.
    // go: PhysicalSelection.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        let client = ctx.get_client();
        let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
        let eval_state = eval_state_of(ctx);
        let conditions =
            expressions_to_pb_list(&*eval_ctx, &eval_state, &self.conditions, &*client)?;
        let mut sel_exec = tipb::Selection::default();
        sel_exec.set_conditions(conditions.into());
        let mut executor_id = String::new();
        if store_type == TiFlash {
            sel_exec.set_child(self.children()[0].to_pb(ctx, store_type)?);
            executor_id = self.explain_id(None);
        }
        let mut e = new_executor(ExecType::TypeSelection, executor_id);
        e.set_selection(sel_exec);
        Ok(e)
    }
}

impl PhysicalExpand {
    /// ToPB implements PhysicalPlan ToPB interface.
    // go: PhysicalExpand.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        if !self.level_exprs.is_empty() {
            return self.to_pb_v2(ctx, store_type);
        }
        let client = ctx.get_client();
        let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
        let eval_state = eval_state_of(ctx);
        let grouping_sets_pb =
            grouping_sets_to_pb(&self.grouping_sets, &*eval_ctx, &eval_state, &*client)?;
        let mut expand = tipb::Expand::default();
        expand.set_grouping_sets(grouping_sets_pb.into());
        let mut executor_id = String::new();
        if store_type == TiFlash {
            expand.set_child(self.children()[0].to_pb(ctx, store_type)?);
            executor_id = self.explain_id(None);
        }
        let mut e = new_executor(ExecType::TypeExpand, executor_id);
        e.set_expand(expand);
        Ok(e)
    }

    // go: PhysicalExpand.toPBV2 L1 [M-CTX]
    fn to_pb_v2(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        let client = ctx.get_client();
        let mut proj_exprs_pb = Vec::with_capacity(self.level_exprs.len());
        let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
        let eval_state = eval_state_of(ctx);
        for exprs in &self.level_exprs {
            let expressions_pb = expressions_to_pb_list(&*eval_ctx, &eval_state, exprs, &*client)?;
            let mut slice = tipb::ExprSlice::default();
            slice.set_exprs(expressions_pb.into());
            proj_exprs_pb.push(slice);
        }
        let mut expand2 = tipb::Expand2::default();
        expand2.set_proj_exprs(proj_exprs_pb.into());
        expand2.set_generated_output_names(self.extra_grouping_col_names.clone().into());
        let mut executor_id = String::new();
        if store_type == TiFlash {
            expand2.set_child(self.children()[0].to_pb(ctx, store_type)?);
            executor_id = self.explain_id(None);
        }
        let mut e = new_executor(ExecType::TypeExpand2, executor_id);
        e.set_expand2(expand2);
        Ok(e)
    }
}

impl PhysicalProjection {
    /// ToPB implements PhysicalPlan ToPB interface.
    // go: PhysicalProjection.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        let client = ctx.get_client();
        let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
        let eval_state = eval_state_of(ctx);
        let exprs =
            projection_expressions_to_pb_list(&*eval_ctx, &eval_state, &self.exprs, &*client)?;
        let mut proj_exec = tipb::Projection::default();
        proj_exec.set_exprs(exprs.into());
        if !(store_type == TiFlash || store_type == TiKV) {
            return Err(errors::errorf(
                "the projection can only be pushed down to TiFlash or TiKV now, not %s",
                &[Arg::from(store_type.name())],
            ));
        }
        proj_exec.set_child(self.children()[0].to_pb(ctx, store_type)?);
        let executor_id = self.explain_id(None);
        let mut e = new_executor(ExecType::TypeProjection, executor_id);
        e.set_projection(proj_exec);
        Ok(e)
    }
}

impl PhysicalTopN {
    /// ToPB implements PhysicalPlan ToPB interface.
    // go: PhysicalTopN.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        let mut top_n_exec = tipb::TopN::default();
        top_n_exec.set_limit(self.count);
        for item in &self.by_items {
            top_n_exec
                .mut_order_by()
                .push(sort_by_item(ctx, &item.expr, item.desc));
        }
        for item in &self.partition_by {
            let col = Expr::Column((*item.col).clone());
            top_n_exec
                .mut_partition_by()
                .push(sort_by_item(ctx, &col, item.desc));
        }
        let mut executor_id = String::new();
        if store_type == TiFlash {
            top_n_exec.set_child(self.children()[0].to_pb(ctx, store_type)?);
            executor_id = self.explain_id(None);
        }
        let mut e = new_executor(ExecType::TypeTopN, executor_id);
        e.set_top_n(top_n_exec);
        Ok(e)
    }
}

impl PhysicalLimit {
    /// ToPB implements PhysicalPlan ToPB interface.
    // go: PhysicalLimit.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        let client = ctx.get_client();
        let mut limit_exec = tipb::Limit::default();
        limit_exec.set_limit(self.count);
        let mut executor_id = String::new();
        for item in &self.partition_by {
            let col = Expr::Column((*item.col).clone());
            limit_exec
                .mut_partition_by()
                .push(sort_by_item(ctx, &col, item.desc));
        }
        if let Some(prefix_col) = &self.prefix_col {
            let truncate_key_exprs: Vec<ExprRef> =
                vec![Arc::new(Expr::Column((**prefix_col).clone()))];
            let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
            let eval_state = eval_state_of(ctx);
            let truncate_key_exprs_pb =
                expressions_to_pb_list(&*eval_ctx, &eval_state, &truncate_key_exprs, &*client)?;
            limit_exec.set_truncate_key_expr(truncate_key_exprs_pb.into());
        }
        if store_type == TiFlash {
            limit_exec.set_child(self.children()[0].to_pb(ctx, store_type)?);
            executor_id = self.explain_id(None);
        }
        let mut e = new_executor(ExecType::TypeLimit, executor_id);
        e.set_limit(limit_exec);
        Ok(e)
    }
}

impl PhysicalTableScan {
    /// ToPB implements PhysicalPlan ToPB interface.
    ///
    /// Go's first branch (`partitionTableScanToPBForFlash`, block DEF.MPP) is TiFlash-only and
    /// also checks `StmtCtx.UseDynamicPartitionPrune()`, which `ToPB` cannot read here (the
    /// context argument is a `BuildPBContext`); TiFlash table scans are already blocked earlier
    /// by D10.1/DEF.MPP, so this branch returns `blocked-by:DEF.MPP` for both pruning modes. The
    /// TiFlash table scan counters (`telemetry`) are not ported.
    // go: PhysicalTableScan.ToPB L2 (the TiFlash partition branch is blocked-by:DEF.MPP; no telemetry counters)
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        if store_type == TiFlash
            && self.table.get_partition_info().is_some()
            && self.is_mpp_or_batch_cop
        {
            // glue: blocked-by:DEF.MPP (partitionTableScanToPBForFlash: the TiFlash scan of a partitioned table)
            return Err(blocked(
                "DEF.MPP",
                "the TiFlash table scan of a partitioned table (partitionTableScanToPBForFlash)",
            ));
        }
        let columns: Vec<&ColumnInfo> = self.columns.iter().map(|c| &**c).collect();
        let mut ts_exec =
            build_table_scan_from_infos(&self.table, &columns, self.store_type == TiFlash);
        ts_exec.set_desc(self.desc);
        let keep_order = self.keep_order;
        ts_exec.set_keep_order(keep_order);
        ts_exec.set_is_fast_scan(ctx.tiflash_fast_scan);

        if !self.late_materialization_filter_condition.is_empty() {
            let client = ctx.get_client();
            let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
            let eval_state = eval_state_of(ctx);
            let conditions = expressions_to_pb_list(
                &*eval_ctx,
                &eval_state,
                &self.late_materialization_filter_condition,
                &*client,
            )?;
            ts_exec.set_pushed_down_filter_conditions(conditions.into());
        }

        // p.AnnIndexExtra is not carried (nil); RuntimeFilterListToPB of the nil
        // runtimeFilterList is an empty list; int32(p.maxWaitTimeMs) is 0 (module doc).
        ts_exec.set_max_wait_time_ms(0);

        if self.is_partition {
            ts_exec.set_table_id(self.physical_table_id);
        }
        let mut executor_id = String::new();
        if store_type == TiFlash {
            executor_id = self.explain_id(None);
        }
        let err = set_pb_columns_default_value(
            &*ctx.get_expr_ctx(),
            ts_exec.mut_columns().as_mut_slice(),
            &columns,
        );
        let mut e = new_executor(ExecType::TypeTableScan, executor_id);
        e.set_tbl_scan(ts_exec);
        err?;
        Ok(e)
    }
}

/// checkCoverIndex checks whether we can pass unique info to TiKV. We should push it if and only
/// if the length of range and index are equal.
// go: checkCoverIndex L1
pub fn check_cover_index(idx: &IndexInfo, ranges: &[Range]) -> bool {
    // If the index is (c1, c2) but the query range only contains c1, it is not a unique get.
    if !idx.unique {
        return false;
    }
    let idx_cols_len = idx.columns.as_deref().map_or(0, <[_]>::len);
    for rg in ranges {
        if rg.low_val.len() != idx_cols_len {
            return false;
        }
        for v in &rg.low_val {
            if v.is_null() {
                // a unique index may have duplicated rows with NULLs, so we cannot set the unique
                // attribute to true when the range has NULL (upstream issue `29650`).
                return false;
            }
        }
        for v in &rg.high_val {
            if v.is_null() {
                return false;
            }
        }
    }
    true
}

impl PhysicalIndexScan {
    /// ToPB implements PhysicalPlan ToPB interface.
    ///
    /// Does NOT call `new_executor`: Go returns `&tipb.Executor{Tp: ..., IdxScan: ...}` with
    /// `ExecutorId == nil`, while gogoproto still encodes the non-nullable 0-valued
    /// `FineGrainedShuffleStreamCount` and `FineGrainedShuffleBatchSize` fields.
    // go: PhysicalIndexScan.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        _ctx: &BuildPBContext,
        _store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        // Borrow `&ColumnInfo` directly instead of cloning `Arc<ColumnInfo>` per column
        // (`rs-native-opt`); lazily synthesize extra handle/phys-id infos only when present.
        let extra_handle_info = std::cell::LazyCell::new(new_extra_handle_col_info);
        let extra_phys_tbl_id_info = std::cell::LazyCell::new(new_extra_phys_tbl_id_col_info);
        let mut col_refs: Vec<&ColumnInfo> = Vec::with_capacity(self.schema().len());
        let public_cols = self.table.cols();
        for col in &self.schema().columns {
            if col.id == ExtraHandleID as i64 {
                col_refs.push(&*extra_handle_info);
            } else if col.id == ExtraPhysTblID as i64 {
                col_refs.push(&*extra_phys_tbl_id_info);
            } else {
                let info = public_cols
                    .iter()
                    .flatten()
                    .find(|info| info.id == col.id)
                    .expect("runtime error: invalid memory address or nil pointer dereference");
                col_refs.push(info.as_ref());
            }
        }
        let mut pk_col_ids: Vec<i64> = Vec::new();
        if self.need_common_handle {
            pk_col_ids = try_get_common_pk_column_ids(&self.table).unwrap_or_default();
        }
        let mut idx_exec = tipb::IndexScan::default();
        idx_exec.set_table_id(self.table.id);
        idx_exec.set_index_id(self.index.id);
        idx_exec
            .set_columns(columns_to_proto(&col_refs, self.table.pk_is_handle, true, false).into());
        idx_exec.set_desc(self.desc);
        if !pk_col_ids.is_empty() {
            idx_exec.set_primary_column_ids(pk_col_ids);
        }
        if self.is_partition {
            idx_exec.set_table_id(self.physical_table_id);
        }
        let unique = check_cover_index(&self.index, &self.ranges);
        idx_exec.set_unique(unique);

        let mut e = tipb::Executor::default();
        e.set_tp(ExecType::TypeIndexScan);
        e.set_idx_scan(idx_exec);
        e.set_fine_grained_shuffle_stream_count(0);
        e.set_fine_grained_shuffle_batch_size(0);
        Ok(e)
    }
}

impl crate::core::physical_plans::PhysicalLocalIndexLookUp {
    /// ToPB implements PhysicalPlan ToPB interface (`physical_plans.go:3204`).
    ///
    /// Does NOT call `new_executor`: Go returns `&tipb.Executor{Tp: ..., IndexLookup: ...}` with
    /// `ExecutorId == nil` and `KeepOrder == nil`, while gogoproto still encodes the non-nullable
    /// 0-valued `FineGrainedShuffleStreamCount` and `FineGrainedShuffleBatchSize` fields.
    // go: pkg/planner/core/physical_plans.go PhysicalLocalIndexLookUp.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        _ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        if store_type != tidb_base::kv::TiKV {
            return Err(errors::errorf(
                "unsupported store type %v for LocalIndexLookUp",
                &[Arg::from(store_type.name())],
            ));
        }
        let mut il = tipb::IndexLookUp::default();
        il.set_index_handle_offsets(self.index_handle_offsets.clone());
        let mut e = tipb::Executor::default();
        e.set_tp(ExecType::TypeIndexLookUp);
        e.set_index_lookup(il);
        e.set_fine_grained_shuffle_stream_count(0);
        e.set_fine_grained_shuffle_batch_size(0);
        Ok(e)
    }
}

/// FindColumnInfoByID finds ColumnInfo in cols by ID.
// go: FindColumnInfoByID L1
pub fn find_column_info_by_id(col_infos: &[Arc<ColumnInfo>], id: i64) -> Option<&Arc<ColumnInfo>> {
    col_infos.iter().find(|info| info.id == id)
}

impl PhysicalSort {
    /// ToPB implements PhysicalPlan ToPB interface.
    // go: PhysicalSort.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        if !self.is_partial_sort {
            return Err(errors::errorf(
                "sort %s can't convert to pb, because it isn't a partial sort",
                &[Arg::from(self.base.plan.explain_id(None))],
            ));
        }

        let mut sort_exec = tipb::Sort::default();
        for item in &self.by_items {
            sort_exec
                .mut_by_items()
                .push(sort_by_item(ctx, &item.expr, item.desc));
        }
        let is_partial_sort = self.is_partial_sort;
        sort_exec.set_is_partial_sort(is_partial_sort);

        sort_exec.set_child(self.children()[0].to_pb(ctx, store_type)?);
        let executor_id = self.explain_id(None);
        let mut e = new_executor(ExecType::TypeSort, executor_id);
        e.set_sort(sort_exec);
        e.set_fine_grained_shuffle_stream_count(
            self.base.tiflash_fine_grained_shuffle_stream_count,
        );
        e.set_fine_grained_shuffle_batch_size(ctx.tiflash_fine_grained_shuffle_batch_size);
        Ok(e)
    }
}

impl PhysicalWindow {
    /// ToPB implements PhysicalPlan ToPB interface.
    // go: PhysicalWindow.ToPB L1 [M-CTX]
    pub fn to_pb(
        &self,
        ctx: &BuildPBContext,
        store_type: StoreType,
    ) -> Result<tipb::Executor, Error> {
        let client = ctx.get_client();
        let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
        let eval_state = eval_state_of(ctx);

        let mut window_exec = tipb::Window::default();
        for desc in &self.window_func_descs {
            if let Some(pb) = window_func_to_pb_expr(&*eval_ctx, &eval_state, &*client, desc) {
                window_exec.mut_func_desc().push(pb);
            }
        }
        for item in &self.partition_by {
            let expr = Expr::Column((*item.col).clone());
            window_exec
                .mut_partition_by()
                .push(sort_by_item(ctx, &expr, item.desc));
        }
        for item in &self.order_by {
            let expr = Expr::Column((*item.col).clone());
            window_exec
                .mut_order_by()
                .push(sort_by_item(ctx, &expr, item.desc));
        }

        if let Some(frame) = &self.frame {
            let mut pb_frame = tipb::WindowFrame::default();
            pb_frame.set_type(match frame.tp {
                tidb_parser::ast::FrameType::Rows => tipb::WindowFrameType::Rows,
                tidb_parser::ast::FrameType::Ranges => tipb::WindowFrameType::Ranges,
                tidb_parser::ast::FrameType::Groups => tipb::WindowFrameType::Groups,
            });
            if let Some(start) = &frame.start {
                pb_frame.set_start(start.to_pb(ctx)?);
            }
            if let Some(end) = &frame.end {
                pb_frame.set_end(end.to_pb(ctx)?);
            }
            window_exec.set_frame(pb_frame);
        }

        window_exec.set_child(self.children()[0].to_pb(ctx, store_type)?);
        let executor_id = self.explain_id(None);
        let mut e = new_executor(ExecType::TypeWindow, executor_id);
        e.set_window(window_exec);
        e.set_fine_grained_shuffle_stream_count(
            self.sp.base.tiflash_fine_grained_shuffle_stream_count,
        );
        e.set_fine_grained_shuffle_batch_size(ctx.tiflash_fine_grained_shuffle_batch_size);
        Ok(e)
    }
}
