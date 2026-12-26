//! go-file: pkg/executor/index_merge_reader.go
//!
//! Asynchronous executor shell for `IndexMergeReaderExecutor` (D12.11).
//!
//! Pure synchronous algorithms (`IndexMergeRuntimeStat`, `ExtractHandlesCore`,
//! `UnionProcessCore`, `OrderByUnionCore`, `IntersectionShardCore`, `IntersectionLimitCore`,
//! `reorder_and_verify_table_task_rows`, `pushed_limit_counting_down`) live in
//! [`crate::index_merge_core`].

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::kv::TiKV;
use tidb_base::mysql::TypeLonglong;
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_chunk::row::RowHandle;
use tidb_execdetails::execdetails::{RuntimeStats, RuntimeStatsColl};
use tidb_infoschema::table::{PhysicalTable, TableRef};
use tidb_kv::key::{Handle, HandleMap, KeyRange};
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_model::{ExtraPhysTblID, IndexInfo};
use tidb_parser::types::FieldType;
use tidb_planner::base::PhysicalPlan;
use tidb_planner::core::find_best_task::group_ranges_by_cols;
use tidb_planner::core::physical_plans::{PhysicalIndexScan, PhysicalTableScan, PushedDownLimit};
use tidb_planner::util::byitem::ByItems;
use tidb_planner::util::handle_cols::HandleCols;
use tidb_sessionctx::ranger::Range;
use tidb_store::distsql::shared_dag::SharedDag;
use tidb_store::distsql::{
    RequestBuilder, SelectResult, index_ranges_to_kv_ranges, new_sorted_select_results,
    split_ranges_across_int64_boundary, table_handle_ranges_to_kv_ranges,
};
use tidb_types::field_type::new_field_type;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::builder::{
    DataReaderBuilder, KvRangeBuilderFromRangeAndPartition, get_physical_table_id,
    new_closest_read_adjuster,
};
use crate::distsql::{
    IndexLookUpBaseSnapshot, LookupTableTaskChannelSize, calculate_batch_size,
    get_physical_plan_ids, rebuild_index_ranges, spawn_lookup_worker,
};
use crate::exec::ExecCtx;
use crate::glue::{Plan, SessionContext};
use crate::index_merge_core::{
    ExtractHandlesCore, IndexMergeRuntimeStat, IntersectionLimitCore, IntersectionLimitOutcome,
    IntersectionShardCore, OrderByPushOutcome, OrderByUnionCore, UnionProcessCore,
    prune_table_worker_task_idx_rows, reorder_and_verify_table_task_rows,
};
use crate::internal::builder::builder_utils::construct_list_based_dist_exec;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};
use crate::internal::exec::indexusage::IndexUsageReporter;
use crate::sortexec::sort_util::get_recover_error;
use crate::table_reader::{
    SelectResultHook, TableReaderExecutor, TableReaderExecutorContext, kv_ctx_from_dctx_with_span,
    new_table_reader_executor_context,
};

// ============================================================================
// Context & task types
// ============================================================================

/// Frozen execution context for [`IndexMergeReaderExecutor`] (N2/N3: captures session settings
/// at build time so background workers never touch `SessionContext`).
#[derive(Clone)]
pub struct IndexMergeExecutorContext {
    pub table_ctx: TableReaderExecutorContext,
    pub stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
    pub index_lookup_size: usize,
    pub index_lookup_concurrency: usize,
    pub index_merge_intersection_concurrency: usize,
}

/// Builds the frozen execution context for [`IndexMergeReaderExecutor`].
// glue: N2/N3 frozen session context builder for IndexMergeReaderExecutor
pub fn new_index_merge_executor_context(
    sctx: &dyn SessionContext,
) -> Result<IndexMergeExecutorContext, Error> {
    let table_ctx = new_table_reader_executor_context(sctx)?;
    let vars = sctx.get_session_vars();
    let stmt_ctx = vars.stmt_ctx();
    Ok(IndexMergeExecutorContext {
        table_ctx,
        stmt_runtime_stats_coll: stmt_ctx.runtime_stats_coll.as_ref().map(Arc::clone),
        index_lookup_size: vars.index_lookup_size.max(1) as usize,
        index_lookup_concurrency: vars.index_lookup_concurrency().max(1) as usize,
        index_merge_intersection_concurrency: vars.index_merge_intersection_concurrency().max(1)
            as usize,
    })
}

/// Per-group × per-partition KV range slice with explicit partition index (avoids `G * P`
/// flat-index bugs when `grouped_ranges.len() > 1` on a partitioned table).
#[derive(Clone, Debug)]
pub struct PartialWorkerKvRange {
    pub physical_table_id: i64,
    pub par_tbl_idx: usize,
    pub key_ranges: Vec<KeyRange>,
}

/// One partial-scan handle batch sent from `partialIndexWorker` / `partialTableWorker`
/// to `indexMergeProcessWorker`.
enum FetchMsg {
    Batch {
        handles: Vec<Handle>,
        idx_rows: Option<Chunk>,
        par_tbl_idx: usize,
        partial_plan_id: usize,
        partition_table: Option<Arc<dyn PhysicalTable>>,
    },
    Err(Error),
}

/// Completed table-scan task delivered to `IndexMergeReaderExecutor::next_impl`.
struct IndexMergeResultTask {
    rows: Vec<RowHandle>,
    cursor: usize,
    mem_tracker: Option<Arc<Tracker>>,
    mem_usage: i64,
}

type ResultTaskHandle = oneshot::Receiver<Result<IndexMergeResultTask, Error>>;

/// Work item dispatched from `indexMergeProcessWorker` to `indexMergeTableScanWorker`.
struct IndexMergeWorkTask {
    handles: Vec<Handle>,
    index_order: Option<HandleMap<usize>>,
    partition_table: Option<Arc<dyn PhysicalTable>>,
    done_tx: oneshot::Sender<Result<IndexMergeResultTask, Error>>,
}

/// Immutable snapshot shared across `IndexMergeReaderExecutor` background workers.
struct IndexMergeShared {
    ctx: IndexMergeExecutorContext,
    base: IndexLookUpBaseSnapshot,
    max_chunk_size: usize,
    has_runtime_stats: bool,
    table: TableRef,
    descs: Vec<bool>,
    dag_pbs: Vec<SharedDag>,
    table_request: SharedDag,
    columns: tidb_model::ColInfos,
    partial_plans: Vec<Vec<Plan>>,
    tbl_plans: Vec<Plan>,
    ranges: Vec<Vec<Range>>,
    partial_net_data_sizes: Vec<f64>,
    data_avg_row_size: f64,
    start_ts: u64,
    txn_scope: String,
    read_replica_scope: String,
    is_staleness: bool,
    data_reader_builder: DataReaderBuilder,
    handle_cols: HandleCols,
    partition_table_mode: bool,
    pruned_partitions: Vec<Arc<dyn PhysicalTable>>,
    has_global_index: bool,
    partition_id_map: HashMap<i64, usize>,
    is_intersection: bool,
    by_items: Vec<ByItems>,
    pushed_limit: Option<PushedDownLimit>,
    keep_order: bool,
    mem_tracker: Arc<Tracker>,
    stats: Option<Arc<IndexMergeRuntimeStat>>,
    select_result_hook: SelectResultHook,
}

impl IndexMergeShared {
    // go: IndexMergeReaderExecutor.getPartitalPlanID L1
    fn get_partial_plan_id(&self, work_id: usize) -> isize {
        self.partial_plans
            .get(work_id)
            .and_then(|ps| ps.last())
            .map_or(0, |p| p.id() as isize)
    }

    // go: IndexMergeReaderExecutor.getTablePlanRootID L1
    fn get_table_plan_root_id(&self) -> isize {
        self.tbl_plans
            .last()
            .map_or(self.base.id, |p| p.id() as isize)
    }

    // go: IndexMergeReaderExecutor.buildFinalTableReader L1 [M-GOCTX]
    async fn build_final_table_reader(
        &self,
        kv_ctx: &tidb_kv::Context,
        tbl: TableRef,
        handles: Vec<Handle>,
    ) -> Result<TableReaderExecutor, Error> {
        let base = self.base.build_new_base_executor_v2(
            if self.has_runtime_stats {
                self.ctx.stmt_runtime_stats_coll.as_ref()
            } else {
                None
            },
            Some(self.base.schema.clone()),
            self.get_table_plan_root_id(),
        );
        let mut table_reader_exec = TableReaderExecutor {
            ctx: self.ctx.table_ctx.clone(),
            base,
            index_usage_reporter: None,
            table: Some(tbl),
            kv_range_builder: None,
            ranges: Vec::new(),
            grouped_ranges: Vec::new(),
            group_by_col_idxs: Vec::new(),
            kv_ranges: Vec::new(),
            dag_pb: self.table_request.clone(),
            start_ts: self.start_ts,
            txn_scope: self.txn_scope.clone(),
            read_replica_scope: self.read_replica_scope.clone(),
            is_staleness: self.is_staleness,
            net_data_size: self.data_avg_row_size * (handles.len() as f64),
            columns: self.columns.clone(),
            result_handler: None,
            plans: self.tbl_plans.clone(),
            table_plan: self.tbl_plans.first().map(Arc::clone),
            mem_tracker: Some(Arc::clone(&self.mem_tracker)),
            select_result_hook: self.select_result_hook.clone(),
            keep_order: false,
            desc: false,
            by_items: Vec::new(),
            paging: false,
            store_type: TiKV,
            cor_col_in_filter: false,
            cor_col_in_access: false,
            virtual_column_index: Vec::new(),
            virtual_column_ret_field_types: Vec::new(),
            batch_cop: false,
            dummy: false,
        };
        table_reader_exec.build_virtual_column_info();
        match self
            .data_reader_builder
            .build_table_reader_from_handles(kv_ctx, table_reader_exec, handles, true)
            .await
        {
            Ok(tr) => Ok(tr),
            Err(err) => {
                tidb_base::log_error!("build table reader from handles failed", "error" => &err);
                Err(err)
            }
        }
    }
}

// ============================================================================
// IndexMergeReaderExecutor
// ============================================================================

/// IndexMergeReaderExecutor accesses a table with multiple index/table scans and merges handles
/// via Union (unordered or `ORDER BY` heap) or Intersection before double-reading table rows.
pub struct IndexMergeReaderExecutor {
    pub ctx: IndexMergeExecutorContext,
    pub base: BaseExecutorV2,
    pub index_usage_reporter: Option<IndexUsageReporter>,

    pub table: TableRef,
    pub indexes: Vec<Option<Arc<IndexInfo>>>,
    pub descs: Vec<bool>,
    pub ranges: Vec<Vec<Range>>,
    pub dag_pbs: Vec<SharedDag>,
    pub start_ts: u64,
    pub txn_scope: String,
    pub read_replica_scope: String,
    pub is_staleness: bool,
    pub table_request: SharedDag,
    pub columns: tidb_model::ColInfos,
    pub partial_plans: Vec<Vec<Plan>>,
    pub tbl_plans: Vec<Plan>,
    pub partial_net_data_sizes: Vec<f64>,
    pub data_avg_row_size: f64,
    pub data_reader_builder: DataReaderBuilder,
    pub handle_cols: HandleCols,

    pub is_cor_col_in_partial_filters: Vec<bool>,
    pub is_cor_col_in_table_filter: bool,
    pub is_cor_col_in_partial_access: Vec<bool>,
    pub is_intersection: bool,
    pub by_items: Vec<ByItems>,
    pub pushed_limit: Option<PushedDownLimit>,
    pub keep_order: bool,
    pub has_global_index: bool,

    pub partition_table_mode: bool,
    pub pruned_partitions: Vec<Arc<dyn PhysicalTable>>,
    pub partition_id_map: HashSet<i64>,

    pub partial_worker_kv_ranges: Vec<Vec<PartialWorkerKvRange>>,
    pub mem_tracker: Option<Arc<Tracker>>,
    pub stats: Option<Arc<IndexMergeRuntimeStat>>,
    pub select_result_hook: SelectResultHook,

    // Runtime state managed between Open / Next / Close / Drop.
    worker_started: bool,
    finished_tx: Option<watch::Sender<bool>>,
    result_rx: Option<mpsc::Receiver<ResultTaskHandle>>,
    result_curr: Option<IndexMergeResultTask>,
    partial_worker_handles: Vec<JoinHandle<()>>,
    process_worker_handle: Option<JoinHandle<()>>,
    table_worker_handles: Vec<JoinHandle<()>>,
}

impl IndexMergeReaderExecutor {
    /// Constructs an un-opened `IndexMergeReaderExecutor` with default runtime state.
    // glue: constructor for IndexMergeReaderExecutor
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ctx: IndexMergeExecutorContext,
        base: BaseExecutorV2,
        index_usage_reporter: Option<IndexUsageReporter>,
        table: TableRef,
        indexes: Vec<Option<Arc<IndexInfo>>>,
        descs: Vec<bool>,
        dag_pbs: Vec<SharedDag>,
        start_ts: u64,
        txn_scope: String,
        read_replica_scope: String,
        is_staleness: bool,
        table_request: SharedDag,
        columns: impl Into<tidb_model::ColInfos>,
        partial_plans: Vec<Vec<Plan>>,
        tbl_plans: Vec<Plan>,
        partial_net_data_sizes: Vec<f64>,
        data_avg_row_size: f64,
        data_reader_builder: DataReaderBuilder,
        handle_cols: HandleCols,
        is_cor_col_in_partial_filters: Vec<bool>,
        is_cor_col_in_table_filter: bool,
        is_cor_col_in_partial_access: Vec<bool>,
        is_intersection: bool,
        by_items: Vec<ByItems>,
        pushed_limit: Option<PushedDownLimit>,
        keep_order: bool,
        has_global_index: bool,
    ) -> Self {
        Self {
            ctx,
            base,
            index_usage_reporter,
            table,
            indexes,
            descs,
            ranges: Vec::new(),
            dag_pbs,
            start_ts,
            txn_scope,
            read_replica_scope,
            is_staleness,
            table_request,
            columns: columns.into(),
            partial_plans,
            tbl_plans,
            partial_net_data_sizes,
            data_avg_row_size,
            data_reader_builder,
            handle_cols,
            is_cor_col_in_partial_filters,
            is_cor_col_in_table_filter,
            is_cor_col_in_partial_access,
            is_intersection,
            by_items,
            pushed_limit,
            keep_order,
            has_global_index,
            partition_table_mode: false,
            pruned_partitions: Vec::new(),
            partition_id_map: HashSet::new(),
            partial_worker_kv_ranges: Vec::new(),
            mem_tracker: None,
            stats: None,
            select_result_hook: SelectResultHook::default(),
            worker_started: false,
            finished_tx: None,
            result_rx: None,
            result_curr: None,
            partial_worker_handles: Vec::new(),
            process_worker_handle: None,
            table_worker_handles: Vec::new(),
        }
    }

    // go: IndexMergeReaderExecutor.Table L1
    pub fn table(&self) -> &TableRef {
        &self.table
    }

    // go: IndexMergeReaderExecutor.initRuntimeStats L1
    fn init_runtime_stats(&mut self) {
        if self.base.stats.runtime_stats().is_some() {
            self.stats = Some(Arc::new(IndexMergeRuntimeStat::new(
                self.ctx.index_lookup_concurrency as isize,
            )));
        }
    }

    /// Open implements the Executor Open interface.
    // go: IndexMergeReaderExecutor.Open L2 (watch channel + correlated column refresh in Open, M-GOCTX, N4 §3.4)
    // go: IndexMergeReaderExecutor.rebuildRangeForCorCol L2 (folded into Open for correlated columns)
    pub async fn open_impl(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.init_runtime_stats();

        // 1. Rebuild ranges for any partial plan with correlated columns in access conditions.
        let mut rebuilt_grouped: Vec<Option<Vec<Vec<Range>>>> =
            vec![None; self.partial_plans.len()];
        for (i, rebuilt_slot) in rebuilt_grouped.iter_mut().enumerate() {
            if !self
                .is_cor_col_in_partial_access
                .get(i)
                .copied()
                .unwrap_or(false)
            {
                continue;
            }
            if let Some(is) = self.partial_plans[i]
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
            {
                let new_ranges = rebuild_index_ranges(
                    self.ctx.table_ctx.ectx.as_ref(),
                    &ctx.eval_state,
                    &self.ctx.table_ctx.rctx,
                    is,
                    &is.idx_cols,
                    &is.idx_col_lens,
                )?;
                if !is.group_by_col_idxs.is_empty() {
                    *rebuilt_slot = Some(group_ranges_by_cols(&new_ranges, &is.group_by_col_idxs)?);
                }
                self.ranges[i] = new_ranges;
            } else if let Some(ts) = self.partial_plans[i]
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
            {
                let new_ranges =
                    ts.resolve_correlated_columns(&self.ctx.table_ctx.rctx, &ctx.eval_state)?;
                if !ts.group_by_col_idxs.is_empty() {
                    *rebuilt_slot = Some(group_ranges_by_cols(&new_ranges, &ts.group_by_col_idxs)?);
                }
                self.ranges[i] = new_ranges;
            }
        }

        // 2. Refresh correlated columns in partial and table filters before spawning workers.
        let pb_ctx = self
            .ctx
            .table_ctx
            .build_pb_ctx
            .with_corr_values(ctx.eval_state.corr_values());
        for i in 0..self.partial_plans.len() {
            if self
                .is_cor_col_in_partial_filters
                .get(i)
                .copied()
                .unwrap_or(false)
            {
                let execs = construct_list_based_dist_exec(&pb_ctx, &self.partial_plans[i])?;
                self.dag_pbs[i].update(|dag| dag.set_executors(execs.into()));
            }
        }
        if self.is_cor_col_in_table_filter {
            let execs = construct_list_based_dist_exec(&pb_ctx, &self.tbl_plans)?;
            self.table_request
                .update(|dag| dag.set_executors(execs.into()));
        }

        // 3. Reset or create MemoryTracker and attach to statement tracker.
        let tracker = match &self.mem_tracker {
            Some(t) => {
                t.reset()?;
                Arc::clone(t)
            }
            None => {
                let t = new_tracker(self.base.meta.id(), -1);
                self.mem_tracker = Some(Arc::clone(&t));
                t
            }
        };
        if let Some(parent) = &self.ctx.table_ctx.stmt_mem_tracker {
            tracker.attach_to(parent)?;
        }

        // 4. Build unified per-partial-worker KV ranges.
        self.build_partial_worker_kv_ranges(&rebuilt_grouped)?;

        self.worker_started = false;
        self.result_curr = None;
        self.finished_tx = None;
        self.result_rx = None;
        self.partial_worker_handles.clear();
        self.process_worker_handle = None;
        self.table_worker_handles.clear();
        Ok(())
    }

    // go: IndexMergeReaderExecutor.buildPartialWorkerKVRanges L1
    fn build_partial_worker_kv_ranges(
        &mut self,
        rebuilt_grouped: &[Option<Vec<Vec<Range>>>],
    ) -> Result<(), Error> {
        let dctx = &self.ctx.table_ctx.dctx;
        self.partial_worker_kv_ranges = vec![Vec::new(); self.partial_plans.len()];

        for (i, plan) in self.partial_plans.iter().enumerate() {
            let (is_idx_scan, plan_grouped) = if let Some(is) = plan
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
            {
                (true, &is.grouped_ranges)
            } else if let Some(ts) = plan
                .first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
            {
                (false, &ts.grouped_ranges)
            } else {
                return Err(Error::plain(
                    "IndexMergeReaderExecutor: partial plan root is neither PhysicalIndexScan nor PhysicalTableScan",
                ));
            };

            let grouped_ranges: Vec<Vec<Range>> = if let Some(Some(rg)) = rebuilt_grouped.get(i) {
                rg.clone()
            } else if !plan_grouped.is_empty() {
                plan_grouped.clone()
            } else {
                vec![self.ranges[i].clone()]
            };

            let mut tables: Vec<(i64, bool, usize)> =
                Vec::with_capacity(self.pruned_partitions.len().max(1));
            if is_idx_scan
                && self.partition_table_mode
                && self.indexes[i].as_ref().is_some_and(|idx| idx.global)
            {
                tables.push((self.table.meta().id, self.table.meta().is_common_handle, 0));
            } else if self.partition_table_mode {
                for (par_idx, p) in self.pruned_partitions.iter().enumerate() {
                    tables.push((p.get_physical_id(), p.meta().is_common_handle, par_idx));
                }
            } else {
                tables.push((
                    get_physical_table_id(self.table.as_ref()),
                    self.table.meta().is_common_handle,
                    0,
                ));
            }

            for ranges in &grouped_ranges {
                for &(phys_tbl_id, is_common_hdl, par_tbl_idx) in &tables {
                    if is_idx_scan {
                        let idx_info = self.indexes[i].as_ref().ok_or_else(|| {
                            Error::plain(
                                "IndexMergeReaderExecutor: missing IndexInfo for PhysicalIndexScan",
                            )
                        })?;
                        let kv_range = index_ranges_to_kv_ranges(
                            Some(dctx),
                            phys_tbl_id,
                            idx_info.id,
                            ranges,
                        )?;
                        self.partial_worker_kv_ranges[i].push(PartialWorkerKvRange {
                            physical_table_id: phys_tbl_id,
                            par_tbl_idx,
                            key_ranges: kv_range.first_partition_range().to_vec(),
                        });
                    } else {
                        let (first_part, second_part) = split_ranges_across_int64_boundary(
                            ranges,
                            false,
                            self.descs[i],
                            is_common_hdl,
                        );
                        let first_kv = table_handle_ranges_to_kv_ranges(
                            Some(dctx),
                            &[phys_tbl_id],
                            is_common_hdl,
                            &first_part,
                        )?;
                        let second_kv = table_handle_ranges_to_kv_ranges(
                            Some(dctx),
                            &[phys_tbl_id],
                            is_common_hdl,
                            &second_part,
                        )?;
                        let mut combined = first_kv.first_partition_range().to_vec();
                        combined.extend_from_slice(second_kv.first_partition_range());
                        self.partial_worker_kv_ranges[i].push(PartialWorkerKvRange {
                            physical_table_id: phys_tbl_id,
                            par_tbl_idx,
                            key_ranges: combined,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    // go: IndexMergeReaderExecutor.startWorkers L2 (tokio watch/mpsc channels + spawn_lookup_worker, M-GO, M-CH)
    // go: IndexMergeReaderExecutor.waitPartialWorkersAndCloseFetchChan L2 (folded into startWorkers waiter task dropping fetch_tx)
    fn start_workers(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let (finished_tx, finished_rx) = watch::channel(false);
        let ch_size = LookupTableTaskChannelSize.load(Ordering::Relaxed).max(1) as usize;
        let (result_tx, result_rx) = mpsc::channel::<ResultTaskHandle>(ch_size);
        let (work_tx, work_rx) = mpsc::channel::<IndexMergeWorkTask>(1);
        let (fetch_tx, fetch_rx) = mpsc::channel::<FetchMsg>(self.partial_plans.len().max(1));

        let mut local_dag_pbs = self.dag_pbs.clone();
        if self.base.stats.runtime_stats().is_some() {
            for dag in &mut local_dag_pbs {
                dag.collect_execution_summaries();
            }
        }

        let mem_tracker = self
            .mem_tracker
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(|| new_tracker(self.base.meta.id(), -1));

        let shared = Arc::new(IndexMergeShared {
            ctx: self.ctx.clone(),
            base: IndexLookUpBaseSnapshot::from_base(&self.base),
            max_chunk_size: self.base.alloc.max_chunk_size().max(1) as usize,
            has_runtime_stats: self.base.stats.runtime_stats().is_some(),
            table: Arc::clone(&self.table),
            descs: self.descs.clone(),
            dag_pbs: local_dag_pbs,
            table_request: self.table_request.clone(),
            columns: self.columns.clone(),
            partial_plans: self.partial_plans.clone(),
            tbl_plans: self.tbl_plans.clone(),
            ranges: self.ranges.clone(),
            partial_net_data_sizes: self.partial_net_data_sizes.clone(),
            data_avg_row_size: self.data_avg_row_size,
            start_ts: self.start_ts,
            txn_scope: self.txn_scope.clone(),
            read_replica_scope: self.read_replica_scope.clone(),
            is_staleness: self.is_staleness,
            data_reader_builder: self.data_reader_builder.clone(),
            handle_cols: self.handle_cols.clone(),
            partition_table_mode: self.partition_table_mode,
            pruned_partitions: self.pruned_partitions.clone(),
            has_global_index: self.has_global_index,
            partition_id_map: if self.has_global_index {
                self.pruned_partitions
                    .iter()
                    .enumerate()
                    .map(|(i, p)| (p.get_physical_id(), i))
                    .collect()
            } else {
                HashMap::new()
            },
            is_intersection: self.is_intersection,
            by_items: self.by_items.clone(),
            pushed_limit: self.pushed_limit,
            keep_order: self.keep_order,
            mem_tracker,
            stats: self.stats.as_ref().map(Arc::clone),
            select_result_hook: self.select_result_hook.clone(),
        });

        // 1. Start process worker (owns work_tx and result_tx; drops work_tx on exit).
        self.process_worker_handle = Some(start_process_worker(
            ctx,
            Arc::clone(&shared),
            fetch_rx,
            work_tx,
            result_tx,
            finished_rx.clone(),
        ));

        // 2. Start partial index / table workers (each holds a clone of fetch_tx; when all drop
        //    fetch_tx, fetch_rx closes automatically — replacing Go's waitPartialWorkersAndCloseFetchChan).
        for work_id in 0..self.partial_plans.len() {
            let worker_handle = if self.indexes[work_id].is_some() {
                let kv_ranges = self.partial_worker_kv_ranges[work_id].clone();
                start_partial_index_worker(
                    ctx,
                    Arc::clone(&shared),
                    work_id,
                    kv_ranges,
                    fetch_tx.clone(),
                    finished_rx.clone(),
                )
            } else {
                start_partial_table_worker(
                    ctx,
                    Arc::clone(&shared),
                    work_id,
                    fetch_tx.clone(),
                    finished_rx.clone(),
                )
            };
            self.partial_worker_handles.push(worker_handle);
        }
        // Drop the coordinator's fetch_tx so fetch_rx closes once all partial workers finish.
        drop(fetch_tx);

        // 3. Start table scan workers (shared work_rx via Arc<tokio::sync::Mutex>).
        self.table_worker_handles = start_table_scan_workers(ctx, shared, work_rx, finished_rx);

        self.finished_tx = Some(finished_tx);
        self.result_rx = Some(result_rx);
        self.worker_started = true;
        Ok(())
    }

    // go: IndexMergeReaderExecutor.getResultTask L2 (oneshot receiver + memory release of previous task, M-CH, M-GOCTX)
    async fn get_result_task(
        &mut self,
        ctx: &ExecCtx,
    ) -> Result<Option<&mut IndexMergeResultTask>, Error> {
        if let Some(curr) = &self.result_curr
            && curr.cursor < curr.rows.len()
        {
            return Ok(self.result_curr.as_mut());
        }
        let Some(rx) = &mut self.result_rx else {
            return Ok(None);
        };
        let handle = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => {
                ctx.killer.handle_signal()?;
                return Err(Error::plain("context canceled"));
            }
            item = rx.recv() => match item {
                Some(h) => h,
                None => return Ok(None),
            }
        };
        let task = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => {
                ctx.killer.handle_signal()?;
                return Err(Error::plain("context canceled"));
            }
            res = handle => match res {
                Ok(Ok(t)) => t,
                Ok(Err(e)) => return Err(e),
                Err(_) => return Ok(None),
            }
        };
        if let Some(prev) = self.result_curr.take()
            && let Some(tracker) = prev.mem_tracker
        {
            let _ = tracker.consume(-prev.mem_usage);
        }
        self.result_curr = Some(task);
        Ok(self.result_curr.as_mut())
    }

    /// Next implements the Executor Next interface.
    // go: IndexMergeReaderExecutor.Next L1 [M-GOCTX]
    pub async fn next_impl(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if !self.worker_started {
            self.start_workers(ctx)?;
        }
        req.reset();
        let max_chunk_size = self.base.alloc.max_chunk_size().max(1) as usize;
        loop {
            let Some(result_task) = self.get_result_task(ctx).await? else {
                return Ok(());
            };
            if result_task.cursor < result_task.rows.len() {
                let remaining = result_task.rows.len() - result_task.cursor;
                let room = max_chunk_size.saturating_sub(req.num_rows());
                let num_to_append = remaining.min(room);
                for rh in &result_task.rows[result_task.cursor..result_task.cursor + num_to_append]
                {
                    req.append_row(rh.row());
                }
                result_task.cursor += num_to_append;
                if req.num_rows() >= max_chunk_size {
                    return Ok(());
                }
            }
        }
    }

    /// Close implements the Executor Close interface.
    // go: IndexMergeReaderExecutor.Close L2 (watch broadcast + join all worker handles, M-GO, M-CH)
    pub async fn close_impl(&mut self) -> Result<(), Error> {
        if let Some(stats) = &self.stats
            && let Some(coll) = &self.ctx.stmt_runtime_stats_coll
        {
            coll.register_stats(self.base.meta.id() as i64, stats.clone_stats());
        }
        if let Some(reporter) = &self.index_usage_reporter {
            for p in &self.partial_plans {
                if let Some(ts) = p
                    .first()
                    .and_then(|plan| plan.as_any().downcast_ref::<PhysicalTableScan>())
                {
                    reporter.report_cop_index_usage_for_handle(
                        self.table.meta(),
                        None,
                        ts.id() as isize,
                    );
                } else if let Some(is) = p
                    .first()
                    .and_then(|plan| plan.as_any().downcast_ref::<PhysicalIndexScan>())
                {
                    reporter.report_cop_index_usage_for_table(
                        self.table.meta(),
                        None,
                        is.index.id,
                        is.id() as isize,
                    );
                }
            }
        }
        if let Some(prev) = self.result_curr.take()
            && let Some(tracker) = prev.mem_tracker
        {
            let _ = tracker.consume(-prev.mem_usage);
        }
        let Some(tx) = self.finished_tx.take() else {
            return Ok(());
        };
        let _ = tx.send(true);
        self.result_rx = None;

        for h in self.table_worker_handles.drain(..) {
            let _ = h.await;
        }
        for h in self.partial_worker_handles.drain(..) {
            let _ = h.await;
        }
        if let Some(h) = self.process_worker_handle.take() {
            let _ = h.await;
        }
        self.worker_started = false;
        Ok(())
    }
}

impl Drop for IndexMergeReaderExecutor {
    // glue: Drop safety net stops and aborts worker tasks if dropped without Close
    fn drop(&mut self) {
        if let Some(tx) = self.finished_tx.take() {
            let _ = tx.send(true);
        }
        for h in self.table_worker_handles.drain(..) {
            h.abort();
        }
        for h in self.partial_worker_handles.drain(..) {
            h.abort();
        }
        if let Some(h) = self.process_worker_handle.take() {
            h.abort();
        }
        if let Some(prev) = self.result_curr.take()
            && let Some(tracker) = prev.mem_tracker
        {
            let _ = tracker.consume(-prev.mem_usage);
        }
        self.result_rx = None;
    }
}

#[async_trait]
impl Executor for IndexMergeReaderExecutor {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.IndexMergeReaderExecutor"
    }

    // glue: M-SELF embedded BaseExecutorV2
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    // glue: M-IFACE
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    // glue: M-IFACE
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    // glue: M-SELF embedded BaseExecutorV2
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    // glue: Executor::open delegates to open_impl
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.open_impl(ctx).await
    }

    // glue: Executor::next delegates to next_impl
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        self.next_impl(ctx, req).await
    }

    // glue: Executor::close delegates to close_impl
    async fn close(&mut self) -> Result<(), Error> {
        self.close_impl().await
    }
}

// ============================================================================
// Sync error & panic helpers
// ============================================================================

// go: syncErr L2 (typed fetch_tx / result_tx error channels with tokio::select cancellation, M-CH, M-GOCTX)
async fn sync_fetch_err(
    ctx: &ExecCtx,
    finished_rx: &watch::Receiver<bool>,
    fetch_tx: &mpsc::Sender<FetchMsg>,
    err: Error,
) {
    tidb_base::log_error!("IndexMergeReaderExecutor.syncErr", "error" => &err);
    let mut fin = finished_rx.clone();
    tokio::select! {
        biased;
        _ = ctx.cancel.cancelled() => {}
        _ = fin.changed() => {}
        _ = fetch_tx.send(FetchMsg::Err(err)) => {}
    }
}

// go-part: syncErr
async fn sync_result_err(
    ctx: &ExecCtx,
    finished_rx: &watch::Receiver<bool>,
    result_tx: &mpsc::Sender<ResultTaskHandle>,
    err: Error,
) {
    tidb_base::log_error!("IndexMergeReaderExecutor.syncErr", "error" => &err);
    let (done_tx, done_rx) = oneshot::channel();
    let _ = done_tx.send(Err(err));
    let mut fin = finished_rx.clone();
    tokio::select! {
        biased;
        _ = ctx.cancel.cancelled() => {}
        _ = fin.changed() => {}
        _ = result_tx.send(done_rx) => {}
    }
}

// glue: watch-channel helper replacing Go non-blocking select on e.finished
fn is_finished(finished_rx: &watch::Receiver<bool>) -> bool {
    *finished_rx.borrow()
}

// ============================================================================
// Partial Index Worker
// ============================================================================

// go: partialIndexWorker.needPartitionHandle L1
fn partial_index_need_partition_handle(
    plan: &[Plan],
    dag_pb: &tipb::DagRequest,
    partition_table_mode: bool,
    by_items: &[ByItems],
) -> Result<bool, Error> {
    let is = plan
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
        .ok_or_else(|| Error::plain("partialIndexWorker: plan[0] is not PhysicalIndexScan"))?;
    let cols = &is.schema().columns;
    let offsets = dag_pb.get_output_offsets();
    let last_offset = *offsets
        .last()
        .ok_or_else(|| Error::plain("partialIndexWorker: empty dagPB.OutputOffsets"))?
        as usize;
    let col = cols
        .get(last_offset)
        .ok_or_else(|| Error::plain("partialIndexWorker: output offset out of bounds"))?;
    let need = (partition_table_mode && !by_items.is_empty()) || is.index.global;
    let has_extra_col = col.id == ExtraPhysTblID as i64;
    if need && !has_extra_col {
        return Err(Error::plain("Internal error, needPartitionHandle != ret"));
    }
    Ok(need)
}

// go: partialIndexWorker.getRetTpsForIndexScan L1
fn get_ret_tps_for_index_scan(
    by_items: &[ByItems],
    handle_cols: &HandleCols,
    need_part_handle: bool,
    eval_ctx: &dyn tidb_expression::EvalContext,
) -> Vec<Arc<FieldType>> {
    let mut tps = Vec::new();
    for item in by_items {
        tps.push(Arc::new(item.expr.get_type(eval_ctx).into_owned()));
    }
    for ft in handle_cols.get_fields_types() {
        tps.push(ft);
    }
    if need_part_handle {
        tps.push(Arc::new(new_field_type(TypeLonglong)));
    }
    tps
}

// go: IndexMergeReaderExecutor.startPartialIndexWorker L2 (async task on ExecPool; catch_unwind converts panic to FetchMsg::Err)
// go: handleWorkerPanic L2 (catch_unwind_future converts worker panics to FetchMsg::Err / result error)
fn start_partial_index_worker(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    work_id: usize,
    kv_ranges: Vec<PartialWorkerKvRange>,
    fetch_tx: mpsc::Sender<FetchMsg>,
    finished_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let worker_ctx = ctx.clone();
    spawn_lookup_worker(ctx, "IndexMergePartialIndexWorker", async move {
        let panic_tx = fetch_tx.clone();
        let panic_fin = finished_rx.clone();
        let panic_ctx = worker_ctx.clone();
        let res = tidb_base::panic_guard::catch_unwind_future(run_partial_index_worker(
            &worker_ctx,
            shared,
            work_id,
            kv_ranges,
            fetch_tx,
            finished_rx,
        ))
        .await;
        if let Err((payload, _bt)) = res {
            let err = get_recover_error(payload);
            sync_fetch_err(&panic_ctx, &panic_fin, &panic_tx, err).await;
        }
    })
}

// go: partialIndexWorker.fetchHandles L2 (async loop over distsql SelectResult batches, M-GOCTX, M-CH)
// go: partialIndexWorker.extractTaskHandles L2 (folded into run_partial_index_worker handle extraction)
// go: partialIndexWorker.buildTableTask L2 (folded into run_partial_index_worker PartialBatch construction)
async fn run_partial_index_worker(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    work_id: usize,
    kv_ranges: Vec<PartialWorkerKvRange>,
    fetch_tx: mpsc::Sender<FetchMsg>,
    finished_rx: watch::Receiver<bool>,
) {
    let Some(is) = shared.partial_plans[work_id]
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalIndexScan>())
    else {
        sync_fetch_err(
            ctx,
            &finished_rx,
            &fetch_tx,
            Error::plain("startPartialIndexWorker: partial plan[0] is not PhysicalIndexScan"),
        )
        .await;
        return;
    };

    let pushed_index_limit = if shared.is_intersection {
        None
    } else {
        shared.pushed_limit
    };
    let idx_id = shared.get_partial_plan_id(work_id);
    let init_batch_size = calculate_batch_size(
        is.stats_count() as isize,
        shared.max_chunk_size as isize,
        shared.ctx.index_lookup_size as isize,
    )
    .max(1) as usize;

    let need_part_handle = match partial_index_need_partition_handle(
        &shared.partial_plans[work_id],
        &shared.dag_pbs[work_id],
        shared.partition_table_mode,
        &is.by_items,
    ) {
        Ok(v) => v,
        Err(err) => {
            sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
            return;
        }
    };

    let eval_ctx_arc = shared.ctx.table_ctx.ectx.get_eval_ctx();
    let eval_ctx = eval_ctx_arc.as_ref();
    let tps = get_ret_tps_for_index_scan(
        &is.by_items,
        &shared.handle_cols,
        need_part_handle,
        eval_ctx,
    );
    let dctx = &shared.ctx.table_ctx.dctx;
    let kv_ctx = kv_ctx_from_dctx_with_span(dctx, ctx);

    let mut results: Vec<(Box<dyn SelectResult>, usize)> = Vec::with_capacity(kv_ranges.len());
    for kr_entry in kv_ranges {
        if ctx.cancel.is_killed() || is_finished(&finished_rx) {
            close_select_results(&mut results);
            return;
        }
        let mut builder = RequestBuilder::default();
        builder
            .set_dag_request(shared.dag_pbs[work_id].clone())
            .set_start_ts(shared.start_ts)
            .set_desc(shared.descs[work_id])
            .set_keep_order(shared.keep_order)
            .set_txn_scope(shared.txn_scope.clone())
            .set_read_replica_scope(shared.read_replica_scope.clone())
            .set_is_staleness(shared.is_staleness)
            .set_from_session_vars(dctx)
            .set_mem_tracker(Some(Arc::clone(&shared.mem_tracker)))
            .set_conn_id_and_conn_alias(dctx.connection_id, dctx.session_alias.clone());
        if let Some(info_schema) = shared.ctx.table_ctx.get_info_schema() {
            builder.set_from_info_schema(info_schema);
        }
        let adjuster = new_closest_read_adjuster(
            dctx,
            &builder.request,
            shared.partial_net_data_sizes[work_id],
        );
        builder.set_closest_replica_read_adjuster(adjuster);
        if builder.request.paging.enable
            && builder.request.paging.min_paging_size < init_batch_size as u64
        {
            builder.request.paging.min_paging_size = init_batch_size as u64;
            if builder.request.paging.max_paging_size < init_batch_size as u64 {
                builder.request.paging.max_paging_size = init_batch_size as u64;
            }
        }
        let mut sorted_kr = kr_entry.key_ranges;
        sorted_kr.sort_by(|a, b| a.start_key.cmp(&b.start_key).cmp(&0));
        let kv_req = match builder.set_key_ranges(sorted_kr).build() {
            Ok(req) => req,
            Err(err) => {
                close_select_results(&mut results);
                sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
                return;
            }
        };
        let result = match shared
            .select_result_hook
            .select_result(
                &kv_ctx,
                Arc::clone(dctx),
                &kv_req,
                tps.clone(),
                get_physical_plan_ids(&shared.partial_plans[work_id]),
                idx_id,
            )
            .await
        {
            Ok(r) => r,
            Err(err) => {
                close_select_results(&mut results);
                sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
                return;
            }
        };
        results.push((result, kr_entry.par_tbl_idx));
    }

    if results.len() > 1 && !shared.by_items.is_empty() {
        let plain_results: Vec<Box<dyn SelectResult>> =
            results.into_iter().map(|(r, _)| r).collect();
        match new_sorted_select_results(
            eval_ctx,
            plain_results,
            None,
            shared.by_items.clone(),
            Some(Arc::clone(&shared.mem_tracker)),
            dctx.sql_killer.as_ref().map(Arc::clone),
            dctx.kill_cancel.clone(),
        ) {
            Ok(ssr) => {
                results = vec![(ssr, 0)];
            }
            Err(err) => {
                sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
                return;
            }
        }
    }

    let mut core = ExtractHandlesCore::new(
        init_batch_size,
        shared.ctx.index_lookup_size,
        shared.max_chunk_size,
        pushed_index_limit,
    );
    let mut chk = new_chunk_with_capacity(&tps, shared.max_chunk_size);
    let stmt_ctx = ctx.stmt.as_ref();

    for (result, par_tbl_idx) in &mut results {
        loop {
            let batch_start = Instant::now();
            let mut handles = Vec::with_capacity(core.batch_size);
            let mut ret_chk = if !is.by_items.is_empty() {
                Some(new_chunk_with_capacity(&tps, core.batch_size))
            } else {
                None
            };
            let mut batch_mem_usage: i64 = 0;
            let mut exhausted = false;

            while let Some(required_rows) = core.next_required_rows(handles.len()) {
                chk.set_required_rows(required_rows as isize, shared.max_chunk_size);
                let rpc_start = Instant::now();
                let next_res = result.next(&kv_ctx, &mut chk).await;
                if let Err(err) = next_res {
                    let _ = shared.mem_tracker.consume(-batch_mem_usage);
                    close_select_results(&mut results);
                    sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
                    return;
                }
                if shared.stats.is_some()
                    && idx_id != 0
                    && let Some(coll) = &shared.ctx.stmt_runtime_stats_coll
                {
                    coll.get_basic_runtime_stats(idx_id as i64)
                        .record(rpc_start.elapsed().as_nanos() as i64, chk.num_rows() as i64);
                }
                if chk.num_rows() == 0 {
                    exhausted = true;
                    break;
                }
                let mem_delta = chk.memory_usage();
                batch_mem_usage += mem_delta;
                if let Err(err) = shared.mem_tracker.consume(mem_delta) {
                    let _ = shared.mem_tracker.consume(-batch_mem_usage);
                    close_select_results(&mut results);
                    sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
                    return;
                }
                if let Err(err) = core.extract_from_chunk(
                    &chk,
                    &shared.handle_cols,
                    stmt_ctx,
                    need_part_handle,
                    &mut handles,
                    ret_chk.as_mut(),
                ) {
                    let _ = shared.mem_tracker.consume(-batch_mem_usage);
                    close_select_results(&mut results);
                    sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
                    return;
                }
            }

            let _ = shared.mem_tracker.consume(-batch_mem_usage);
            if !exhausted && handles.len() >= core.batch_size {
                core.grow_batch_size();
            }

            if handles.is_empty() {
                break;
            }
            if let Some(stats) = &shared.stats {
                stats
                    .fetch_idx_time
                    .fetch_add(batch_start.elapsed().as_nanos() as i64, Ordering::Relaxed);
            }

            let partition_table = if shared.partition_table_mode {
                shared.pruned_partitions.get(*par_tbl_idx).map(Arc::clone)
            } else {
                None
            };
            let msg = FetchMsg::Batch {
                handles,
                idx_rows: ret_chk,
                par_tbl_idx: *par_tbl_idx,
                partial_plan_id: work_id,
                partition_table,
            };
            let mut fin = finished_rx.clone();
            tokio::select! {
                biased;
                _ = ctx.cancel.cancelled() => {
                    close_select_results(&mut results);
                    return;
                }
                _ = fin.changed() => {
                    close_select_results(&mut results);
                    return;
                }
                send_res = fetch_tx.send(msg) => {
                    if send_res.is_err() {
                        close_select_results(&mut results);
                        return;
                    }
                }
            }
            if exhausted {
                break;
            }
        }
    }
    close_select_results(&mut results);
}

// glue: close helper for open SelectResult handles on worker exit
fn close_select_results(results: &mut [(Box<dyn SelectResult>, usize)]) {
    for (r, _) in results.iter_mut() {
        if let Err(err) = r.close() {
            tidb_base::log_error!("close Select result failed", "error" => &err);
        }
    }
}

// ============================================================================
// Partial Table Worker
// ============================================================================

// go: partialTableWorker.needPartitionHandle L1
fn partial_table_need_partition_handle(
    plan: &[Plan],
    dag_pb: &tipb::DagRequest,
    partition_table_mode: bool,
    by_items: &[ByItems],
) -> Result<bool, Error> {
    let ts = plan
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
        .ok_or_else(|| Error::plain("partialTableWorker: plan[0] is not PhysicalTableScan"))?;
    let cols = &ts.schema().columns;
    let offsets = dag_pb.get_output_offsets();
    let last_offset = *offsets
        .last()
        .ok_or_else(|| Error::plain("partialTableWorker: empty dagPB.OutputOffsets"))?
        as usize;
    let col = cols
        .get(last_offset)
        .ok_or_else(|| Error::plain("partialTableWorker: output offset out of bounds"))?;
    let need = partition_table_mode && !by_items.is_empty();
    let has_extra_col = col.id == ExtraPhysTblID as i64;
    if need && !has_extra_col {
        return Err(Error::plain("Internal error, needPartitionHandle != ret"));
    }
    Ok(need)
}

// go: IndexMergeReaderExecutor.startPartialTableWorker L2 (reuses TableReaderExecutor; local clone+sort of pruned_partitions when ORDER BY active)
fn start_partial_table_worker(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    work_id: usize,
    fetch_tx: mpsc::Sender<FetchMsg>,
    finished_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let worker_ctx = ctx.clone();
    spawn_lookup_worker(ctx, "IndexMergePartialTableWorker", async move {
        let panic_tx = fetch_tx.clone();
        let panic_fin = finished_rx.clone();
        let panic_ctx = worker_ctx.clone();
        let res = tidb_base::panic_guard::catch_unwind_future(run_partial_table_worker(
            &worker_ctx,
            shared,
            work_id,
            fetch_tx,
            finished_rx,
        ))
        .await;
        if let Err((payload, _bt)) = res {
            let err = get_recover_error(payload);
            sync_fetch_err(&panic_ctx, &panic_fin, &panic_tx, err).await;
        }
    })
}

// go: partialTableWorker.fetchHandles L2 (async loop over TableReaderExecutor batches, M-GOCTX, M-CH)
// go: partialTableWorker.getRetTpsForTableScan L2 (folded into run_partial_table_worker output schema setup)
// go: partialTableWorker.extractTaskHandles L2 (folded into run_partial_table_worker handle extraction)
// go: partialTableWorker.buildTableTask L2 (folded into run_partial_table_worker PartialBatch construction)
async fn run_partial_table_worker(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    work_id: usize,
    fetch_tx: mpsc::Sender<FetchMsg>,
    finished_rx: watch::Receiver<bool>,
) {
    let Some(ts) = shared.partial_plans[work_id]
        .first()
        .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
    else {
        sync_fetch_err(
            ctx,
            &finished_rx,
            &fetch_tx,
            Error::plain("startPartialTableWorker: partial plan[0] is not PhysicalTableScan"),
        )
        .await;
        return;
    };

    let pushed_table_limit = if shared.is_intersection {
        None
    } else {
        shared.pushed_limit
    };

    let need_part_handle = match partial_table_need_partition_handle(
        &shared.partial_plans[work_id],
        &shared.dag_pbs[work_id],
        shared.partition_table_mode,
        &ts.by_items,
    ) {
        Ok(v) => v,
        Err(err) => {
            sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
            return;
        }
    };

    let tbls: Vec<TableRef> = if shared.partition_table_mode && shared.by_items.is_empty() {
        shared
            .pruned_partitions
            .iter()
            .map(|p| Arc::clone(p) as TableRef)
            .collect()
    } else {
        vec![Arc::clone(&shared.table)]
    };

    let base = shared.base.build_new_base_executor_v2(
        if shared.has_runtime_stats {
            shared.ctx.stmt_runtime_stats_coll.as_ref()
        } else {
            None
        },
        Some(ts.schema().clone()),
        shared.get_partial_plan_id(work_id),
    );
    let ret_tps = base.meta.ret_field_types().to_vec();

    // Local clone + sort of pruned_partitions when by_items is non-empty (never mutates shared state).
    let kv_range_builder: Option<Arc<dyn crate::table_reader::KvRangeBuilder>> =
        if !shared.pruned_partitions.is_empty() && !shared.by_items.is_empty() {
            let mut sorted_parts = shared.pruned_partitions.clone();
            sorted_parts.sort_by_key(|p| p.get_physical_id());
            Some(Arc::new(KvRangeBuilderFromRangeAndPartition {
                partitions: sorted_parts,
            }))
        } else {
            None
        };

    let mut partial_table_reader = TableReaderExecutor {
        ctx: shared.ctx.table_ctx.clone(),
        base,
        index_usage_reporter: None,
        table: None,
        kv_range_builder,
        ranges: shared.ranges[work_id].clone(),
        grouped_ranges: ts.grouped_ranges.clone(),
        group_by_col_idxs: ts.group_by_col_idxs.clone(),
        kv_ranges: Vec::new(),
        dag_pb: shared.dag_pbs[work_id].clone(),
        start_ts: shared.start_ts,
        txn_scope: shared.txn_scope.clone(),
        read_replica_scope: shared.read_replica_scope.clone(),
        is_staleness: shared.is_staleness,
        net_data_size: shared.partial_net_data_sizes[work_id],
        columns: ts.columns.clone(),
        result_handler: None,
        plans: shared.partial_plans[work_id].clone(),
        table_plan: shared.partial_plans[work_id].first().map(Arc::clone),
        mem_tracker: Some(Arc::clone(&shared.mem_tracker)),
        select_result_hook: shared.select_result_hook.clone(),
        keep_order: ts.keep_order,
        desc: ts.desc,
        by_items: ts.by_items.clone(),
        paging: false,
        store_type: TiKV,
        cor_col_in_filter: false,
        cor_col_in_access: false,
        virtual_column_index: Vec::new(),
        virtual_column_ret_field_types: Vec::new(),
        batch_cop: false,
        dummy: false,
    };

    let mut core = ExtractHandlesCore::new(
        shared
            .max_chunk_size
            .min(shared.ctx.index_lookup_size)
            .max(1),
        shared.ctx.index_lookup_size,
        shared.max_chunk_size,
        pushed_table_limit,
    );
    let mut chk = new_chunk_with_capacity(&ret_tps, shared.max_chunk_size);
    let stmt_ctx = ctx.stmt.as_ref();

    for (par_tbl_idx, tbl) in tbls.into_iter().enumerate() {
        if ctx.cancel.is_killed() || is_finished(&finished_rx) {
            return;
        }
        partial_table_reader.table = Some(tbl);
        if let Err(err) = partial_table_reader.open_impl(ctx).await {
            tidb_base::log_error!("open Select result failed:", "error" => &err);
            sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
            return;
        }
        core.batch_size = shared
            .max_chunk_size
            .min(shared.ctx.index_lookup_size)
            .max(1);

        let mut fetch_failed = false;
        loop {
            let batch_start = Instant::now();
            let mut handles = Vec::with_capacity(core.batch_size);
            let mut ret_chk = if !ts.by_items.is_empty() {
                Some(new_chunk_with_capacity(&ret_tps, core.batch_size))
            } else {
                None
            };
            let mut batch_mem_usage: i64 = 0;
            let mut exhausted = false;

            while let Some(required_rows) = core.next_required_rows(handles.len()) {
                chk.set_required_rows(required_rows as isize, shared.max_chunk_size);
                let rpc_start = Instant::now();
                if let Err(err) = partial_table_reader.next_impl(ctx, &mut chk).await {
                    let _ = shared.mem_tracker.consume(-batch_mem_usage);
                    let _ = partial_table_reader.close_impl().await;
                    sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
                    return;
                }
                if let Some(rt) = partial_table_reader.base.stats.runtime_stats() {
                    rt.record(rpc_start.elapsed().as_nanos() as i64, chk.num_rows() as i64);
                }
                if chk.num_rows() == 0 {
                    exhausted = true;
                    break;
                }
                let mem_delta = chk.memory_usage();
                batch_mem_usage += mem_delta;
                if let Err(err) = shared.mem_tracker.consume(mem_delta) {
                    let _ = shared.mem_tracker.consume(-batch_mem_usage);
                    let _ = partial_table_reader.close_impl().await;
                    sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
                    return;
                }
                if let Err(err) = core.extract_from_chunk(
                    &chk,
                    &shared.handle_cols,
                    stmt_ctx,
                    need_part_handle,
                    &mut handles,
                    ret_chk.as_mut(),
                ) {
                    let _ = shared.mem_tracker.consume(-batch_mem_usage);
                    let _ = partial_table_reader.close_impl().await;
                    sync_fetch_err(ctx, &finished_rx, &fetch_tx, err).await;
                    return;
                }
            }

            let _ = shared.mem_tracker.consume(-batch_mem_usage);
            if !exhausted && handles.len() >= core.batch_size {
                core.grow_batch_size();
            }
            if handles.is_empty() {
                break;
            }
            if let Some(stats) = &shared.stats {
                stats
                    .fetch_idx_time
                    .fetch_add(batch_start.elapsed().as_nanos() as i64, Ordering::Relaxed);
            }

            let partition_table = if shared.partition_table_mode {
                shared.pruned_partitions.get(par_tbl_idx).map(Arc::clone)
            } else {
                None
            };
            let msg = FetchMsg::Batch {
                handles,
                idx_rows: ret_chk,
                par_tbl_idx,
                partial_plan_id: work_id,
                partition_table,
            };
            let mut fin = finished_rx.clone();
            tokio::select! {
                biased;
                _ = ctx.cancel.cancelled() => {
                    fetch_failed = true;
                    break;
                }
                _ = fin.changed() => {
                    fetch_failed = true;
                    break;
                }
                send_res = fetch_tx.send(msg) => {
                    if send_res.is_err() {
                        fetch_failed = true;
                        break;
                    }
                }
            }
            if exhausted {
                break;
            }
        }

        if let Err(err) = partial_table_reader.close_impl().await {
            tidb_base::log_error!("close Select result failed", "error" => &err);
        }
        if fetch_failed {
            break;
        }
    }
}

// ============================================================================
// Process Worker (Union / OrderBy Union / Intersection)
// ============================================================================

// go: IndexMergeReaderExecutor.startIndexMergeProcessWorker L2 (async task on ExecPool; catch_unwind converts panic to result error; explicit Err on intersection+keepOrder)
// go: indexMergeProcessWorker.fetchLoopIntersectionWithOrderBy L2 (returns explicit not-supported Err in start_process_worker matching Go)
fn start_process_worker(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    fetch_rx: mpsc::Receiver<FetchMsg>,
    work_tx: mpsc::Sender<IndexMergeWorkTask>,
    result_tx: mpsc::Sender<ResultTaskHandle>,
    finished_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let worker_ctx = ctx.clone();
    spawn_lookup_worker(ctx, "IndexMergeProcessWorker", async move {
        let panic_result_tx = result_tx.clone();
        let panic_fin = finished_rx.clone();
        let panic_ctx = worker_ctx.clone();
        let res = tidb_base::panic_guard::catch_unwind_future(async move {
            if shared.is_intersection {
                if shared.keep_order {
                    sync_result_err(
                        &worker_ctx,
                        &finished_rx,
                        &result_tx,
                        Error::plain("Not support intersection with keepOrder = true"),
                    )
                    .await;
                    return;
                }
                fetch_loop_intersection(
                    &worker_ctx,
                    shared,
                    fetch_rx,
                    work_tx,
                    result_tx,
                    finished_rx,
                )
                .await;
            } else if !shared.by_items.is_empty() {
                fetch_loop_union_with_order_by(
                    &worker_ctx,
                    shared,
                    fetch_rx,
                    work_tx,
                    result_tx,
                    finished_rx,
                )
                .await;
            } else {
                fetch_loop_union(
                    &worker_ctx,
                    shared,
                    fetch_rx,
                    work_tx,
                    result_tx,
                    finished_rx,
                )
                .await;
            }
        })
        .await;
        if let Err((payload, _bt)) = res {
            let err = get_recover_error(payload);
            sync_result_err(&panic_ctx, &panic_fin, &panic_result_tx, err).await;
        }
    })
}

async fn dispatch_task_result_then_work(
    ctx: &ExecCtx,
    finished_rx: &watch::Receiver<bool>,
    result_tx: &mpsc::Sender<ResultTaskHandle>,
    work_tx: &mpsc::Sender<IndexMergeWorkTask>,
    handles: Vec<Handle>,
    index_order: Option<HandleMap<usize>>,
    partition_table: Option<Arc<dyn PhysicalTable>>,
) -> bool {
    let (done_tx, done_rx) = oneshot::channel();
    let task = IndexMergeWorkTask {
        handles,
        index_order,
        partition_table,
        done_tx,
    };
    let mut fin = finished_rx.clone();
    tokio::select! {
        biased;
        _ = ctx.cancel.cancelled() => return false,
        _ = fin.changed() => return false,
        res = result_tx.send(done_rx) => {
            if res.is_err() {
                return false;
            }
        }
    }
    tokio::select! {
        biased;
        _ = ctx.cancel.cancelled() => false,
        _ = fin.changed() => false,
        res = work_tx.send(task) => res.is_ok(),
    }
}

// go: indexMergeProcessWorker.fetchLoopUnion L2 (delegates dedup + pushedLimit to UnionProcessCore)
async fn fetch_loop_union(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    mut fetch_rx: mpsc::Receiver<FetchMsg>,
    work_tx: mpsc::Sender<IndexMergeWorkTask>,
    result_tx: mpsc::Sender<ResultTaskHandle>,
    finished_rx: watch::Receiver<bool>,
) {
    let tracker = new_tracker(shared.base.id, -1);
    if let Err(err) = tracker.attach_to(&shared.mem_tracker) {
        sync_result_err(ctx, &finished_rx, &result_tx, err).await;
        return;
    }
    let mut core = UnionProcessCore::new(
        shared.pushed_limit,
        shared.partition_table_mode,
        Some(Arc::clone(&tracker)),
    );

    let mut fin = finished_rx.clone();
    loop {
        if core.is_done() {
            break;
        }
        let msg = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => break,
            _ = fin.changed() => break,
            item = fetch_rx.recv() => match item {
                Some(m) => m,
                None => break,
            }
        };
        let (handles, partition_table) = match msg {
            FetchMsg::Err(err) => {
                sync_result_err(ctx, &finished_rx, &result_tx, err).await;
                break;
            }
            FetchMsg::Batch {
                handles,
                partition_table,
                ..
            } => (handles, partition_table),
        };
        let start = Instant::now();
        let pid = partition_table.as_ref().map(|p| p.get_physical_id());
        let fhs = match core.process_batch(handles, pid) {
            Ok(Some(fhs)) => fhs,
            Ok(None) => continue,
            Err(err) => {
                sync_result_err(ctx, &finished_rx, &result_tx, err).await;
                break;
            }
        };
        if let Some(stats) = &shared.stats {
            stats
                .index_merge_process
                .fetch_add(start.elapsed().as_nanos() as i64, Ordering::Relaxed);
        }
        if !dispatch_task_result_then_work(
            ctx,
            &finished_rx,
            &result_tx,
            &work_tx,
            fhs,
            None,
            partition_table,
        )
        .await
        {
            break;
        }
    }
    let _ = tracker.detach();
}

// go: indexMergeProcessWorker.fetchLoopUnionWithOrderBy L2 (delegates top-K heap + #988 fix to OrderByUnionCore)
async fn fetch_loop_union_with_order_by(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    mut fetch_rx: mpsc::Receiver<FetchMsg>,
    work_tx: mpsc::Sender<IndexMergeWorkTask>,
    result_tx: mpsc::Sender<ResultTaskHandle>,
    finished_rx: watch::Receiver<bool>,
) {
    let start = Instant::now();
    let tracker = new_tracker(shared.base.id, -1);
    if let Err(err) = tracker.attach_to(&shared.mem_tracker) {
        sync_result_err(ctx, &finished_rx, &result_tx, err).await;
        return;
    }

    let eval_ctx_arc = shared.ctx.table_ctx.ectx.get_eval_ctx();
    let eval_ctx = eval_ctx_arc.as_ref();
    let key_types: Vec<FieldType> = shared
        .by_items
        .iter()
        .map(|item| item.expr.get_type(eval_ctx).into_owned())
        .collect();
    let key_type_refs: Vec<&FieldType> = key_types.iter().collect();

    let mut core = match OrderByUnionCore::new(
        &shared.by_items,
        &key_type_refs,
        shared.pushed_limit,
        shared.partial_plans.len(),
        Some(Arc::clone(&tracker)),
    ) {
        Ok(c) => c,
        Err(err) => {
            let _ = tracker.detach();
            sync_result_err(ctx, &finished_rx, &result_tx, err).await;
            return;
        }
    };

    // Precompute column-prune indices for any PhysicalTableScan partial plans.
    let table_prune_cols: Vec<Option<Vec<usize>>> = shared
        .partial_plans
        .iter()
        .map(|plan| {
            plan.first()
                .and_then(|p| p.as_any().downcast_ref::<PhysicalTableScan>())
                .map(|ts| {
                    ts.by_items
                        .iter()
                        .map(|item| {
                            let col = match &*item.expr {
                                tidb_expression::Expr::Column(c) => c,
                                _ => unreachable!("assert_by_items_are_columns guarantees Column"),
                            };
                            let idx = ts.schema().column_index(col);
                            assert!(
                                idx >= 0,
                                "by_item column must exist in partial TableScan schema"
                            );
                            idx as usize
                        })
                        .collect::<Vec<usize>>()
                })
        })
        .collect();

    let mut fin = finished_rx.clone();
    loop {
        let msg = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => {
                let _ = tracker.detach();
                return;
            }
            _ = fin.changed() => {
                let _ = tracker.detach();
                return;
            }
            item = fetch_rx.recv() => match item {
                Some(m) => m,
                None => break,
            }
        };
        let (handles, idx_rows, partial_plan_id) = match msg {
            FetchMsg::Err(err) => {
                let _ = tracker.detach();
                sync_result_err(ctx, &finished_rx, &result_tx, err).await;
                return;
            }
            FetchMsg::Batch {
                handles,
                idx_rows,
                partial_plan_id,
                ..
            } => (handles, idx_rows, partial_plan_id),
        };
        let Some(mut rows_chk) = idx_rows else {
            let _ = tracker.detach();
            sync_result_err(
                ctx,
                &finished_rx,
                &result_tx,
                Error::plain("fetchLoopUnionWithOrderBy: missing idxRows for ORDER BY task"),
            )
            .await;
            return;
        };
        if let Some(Some(prune_idxs)) = table_prune_cols.get(partial_plan_id) {
            rows_chk = prune_table_worker_task_idx_rows(&rows_chk, prune_idxs);
        }
        match core.push_task(partial_plan_id, handles, rows_chk) {
            Ok(OrderByPushOutcome::Continue) => {}
            Ok(OrderByPushOutcome::AllUseless) => {
                // Drop fetch_rx so any remaining partial workers terminate on send failure.
                drop(fetch_rx);
                break;
            }
            Err(err) => {
                let _ = tracker.detach();
                sync_result_err(ctx, &finished_rx, &result_tx, err).await;
                return;
            }
        }
    }

    let batches = core.finish(shared.ctx.index_lookup_size);
    if let Some(stats) = &shared.stats {
        stats
            .index_merge_process
            .fetch_add(start.elapsed().as_nanos() as i64, Ordering::Relaxed);
    }

    for batch in batches {
        if !dispatch_task_result_then_work(
            ctx,
            &finished_rx,
            &result_tx,
            &work_tx,
            batch.handles,
            Some(batch.index_order),
            None,
        )
        .await
        {
            break;
        }
    }
    let _ = tracker.detach();
}

// go: indexMergeProcessWorker.fetchLoopIntersection L2 (delegates counting + limit to IntersectionShardCore & IntersectionLimitCore; guards worker_cnt == 0 when pruned_partitions is empty)
async fn fetch_loop_intersection(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    mut fetch_rx: mpsc::Receiver<FetchMsg>,
    work_tx: mpsc::Sender<IndexMergeWorkTask>,
    result_tx: mpsc::Sender<ResultTaskHandle>,
    finished_rx: watch::Receiver<bool>,
) {
    let start = Instant::now();
    let max_worker_cnt = shared.ctx.index_merge_intersection_concurrency;
    // To avoid multi-threaded access to the handle map, use only one worker when a global index is present.
    let part_cnt = if shared.partition_table_mode && !shared.has_global_index {
        shared.pruned_partitions.len()
    } else {
        1
    };
    let worker_cnt = part_cnt.min(max_worker_cnt);
    if worker_cnt == 0 {
        // All partitions pruned: safely return empty without dividing by zero.
        if let Some(stats) = &shared.stats {
            stats
                .index_merge_process
                .fetch_add(start.elapsed().as_nanos() as i64, Ordering::Relaxed);
        }
        return;
    }

    let tracker = new_tracker(shared.base.id, -1);
    if let Err(err) = tracker.attach_to(&shared.mem_tracker) {
        sync_result_err(ctx, &finished_rx, &result_tx, err).await;
        return;
    }

    let mut shards: Vec<IntersectionShardCore> = (0..worker_cnt)
        .map(|_| {
            IntersectionShardCore::new(
                shared.partial_plans.len(),
                shared.ctx.index_lookup_size,
                Some(Arc::clone(&tracker)),
                shared.has_global_index,
                shared.partition_id_map.clone(),
            )
        })
        .collect();

    let mut fin = finished_rx.clone();
    loop {
        let msg = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => {
                let _ = tracker.detach();
                return;
            }
            _ = fin.changed() => {
                let _ = tracker.detach();
                return;
            }
            item = fetch_rx.recv() => match item {
                Some(m) => m,
                None => break,
            }
        };
        let (handles, par_tbl_idx, task_partition_id) = match msg {
            FetchMsg::Err(err) => {
                let _ = tracker.detach();
                sync_result_err(ctx, &finished_rx, &result_tx, err).await;
                return;
            }
            FetchMsg::Batch {
                handles,
                par_tbl_idx,
                partition_table,
                ..
            } => (
                handles,
                par_tbl_idx,
                partition_table.as_ref().map(|p| p.get_physical_id()),
            ),
        };
        if let Err(err) =
            shards[par_tbl_idx % worker_cnt].add_task(par_tbl_idx, task_partition_id, &handles)
        {
            let _ = tracker.detach();
            sync_result_err(ctx, &finished_rx, &result_tx, err).await;
            return;
        }
    }

    let mut limit_core = shared.pushed_limit.map(IntersectionLimitCore::new);

    'outer: for shard in shards {
        let tasks = match shard.finish() {
            Ok(t) => t,
            Err(err) => {
                let _ = tracker.detach();
                sync_result_err(ctx, &finished_rx, &result_tx, err).await;
                return;
            }
        };
        for (par_tbl_idx, mut handles) in tasks {
            if let Some(lim) = &mut limit_core {
                match lim.apply(handles) {
                    IntersectionLimitOutcome::LimitReached => break 'outer,
                    IntersectionLimitOutcome::Skip => continue,
                    IntersectionLimitOutcome::Emit(h) => handles = h,
                }
            }
            let partition_table = if shared.partition_table_mode {
                shared.pruned_partitions.get(par_tbl_idx).map(Arc::clone)
            } else {
                None
            };
            if !dispatch_task_result_then_work(
                ctx,
                &finished_rx,
                &result_tx,
                &work_tx,
                handles,
                None,
                partition_table,
            )
            .await
            {
                break 'outer;
            }
        }
    }

    if let Some(stats) = &shared.stats {
        stats
            .index_merge_process
            .fetch_add(start.elapsed().as_nanos() as i64, Ordering::Relaxed);
    }
    let _ = tracker.detach();
}

// ============================================================================
// Table Scan Workers
// ============================================================================

// go: IndexMergeReaderExecutor.startIndexMergeTableScanWorker L2 (async tasks on ExecPool sharing work_rx; catch_unwind sends panic error to task.done_tx)
// go: indexMergeTableScanWorker.handleTableScanWorkerPanic L2 (catch_unwind_future delivers panic error via task.done_tx)
fn start_table_scan_workers(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    work_rx: mpsc::Receiver<IndexMergeWorkTask>,
    finished_rx: watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    let concurrency = shared.ctx.index_lookup_concurrency.max(1);
    let shared_rx = Arc::new(tokio::sync::Mutex::new(work_rx));
    let mut handles = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let worker_ctx = ctx.clone();
        let shared = Arc::clone(&shared);
        let rx = Arc::clone(&shared_rx);
        let fin = finished_rx.clone();
        let h = spawn_lookup_worker(ctx, "IndexMergeTableScanWorker", async move {
            run_table_scan_worker(&worker_ctx, shared, rx, fin).await;
        });
        handles.push(h);
    }
    handles
}

// go: indexMergeTableScanWorker.pickAndExecTask L2 (catches panic per task so task.done_tx always receives error)
async fn run_table_scan_worker(
    ctx: &ExecCtx,
    shared: Arc<IndexMergeShared>,
    work_rx: Arc<tokio::sync::Mutex<mpsc::Receiver<IndexMergeWorkTask>>>,
    finished_rx: watch::Receiver<bool>,
) {
    let mut fin = finished_rx.clone();
    loop {
        let wait_start = Instant::now();
        let task = {
            let mut guard = work_rx.lock().await;
            tokio::select! {
                biased;
                _ = ctx.cancel.cancelled() => return,
                _ = fin.changed() => return,
                item = guard.recv() => match item {
                    Some(t) => t,
                    None => return,
                }
            }
        };
        let exec_start = Instant::now();
        let IndexMergeWorkTask {
            handles,
            index_order,
            partition_table,
            done_tx,
        } = task;
        let res = tidb_base::panic_guard::catch_unwind_future(execute_table_task(
            ctx,
            &shared,
            handles,
            index_order.as_ref(),
            partition_table,
        ))
        .await;
        if let Some(stats) = &shared.stats {
            stats.wait_time.fetch_add(
                exec_start.duration_since(wait_start).as_nanos() as i64,
                Ordering::Relaxed,
            );
            stats
                .fetch_row
                .fetch_add(exec_start.elapsed().as_nanos() as i64, Ordering::Relaxed);
            stats.table_task_num.fetch_add(1, Ordering::Relaxed);
        }
        let outcome = match res {
            Ok(inner) => inner,
            Err((payload, _bt)) => Err(get_recover_error(payload)),
        };
        let _ = done_tx.send(outcome);
    }
}

// go: indexMergeTableScanWorker.executeTask L1 [M-GOCTX, M-ROW]
async fn execute_table_task(
    ctx: &ExecCtx,
    shared: &IndexMergeShared,
    handles: Vec<Handle>,
    index_order: Option<&HandleMap<usize>>,
    partition_table: Option<Arc<dyn PhysicalTable>>,
) -> Result<IndexMergeResultTask, Error> {
    let tbl: TableRef = if shared.partition_table_mode
        && let Some(pt) = partition_table
    {
        pt as TableRef
    } else {
        Arc::clone(&shared.table)
    };
    let handle_cnt = handles.len();
    let initial_mem_usage = (handles.capacity().saturating_mul(8)) as i64;
    let kv_ctx = kv_ctx_from_dctx_with_span(&shared.ctx.table_ctx.dctx, ctx);
    let mut table_reader = shared
        .build_final_table_reader(&kv_ctx, tbl, handles)
        .await?;

    let mut total_mem_usage = initial_mem_usage;
    if let Err(err) = shared.mem_tracker.consume(initial_mem_usage) {
        let _ = table_reader.close_impl().await;
        return Err(err);
    }

    let mut rows = Vec::with_capacity(handle_cnt);
    loop {
        let mut chk = new_chunk_with_capacity(&shared.base.ret_field_types, shared.max_chunk_size);
        if let Err(err) = table_reader.next_impl(ctx, &mut chk).await {
            tidb_base::log_warn!("table reader fetch next chunk failed", "error" => &err);
            let _ = shared.mem_tracker.consume(-total_mem_usage);
            let _ = table_reader.close_impl().await;
            return Err(err);
        }
        let n = chk.num_rows();
        if n == 0 {
            break;
        }
        let chunk_mem = chk.memory_usage();
        total_mem_usage += chunk_mem;
        if let Err(err) = shared.mem_tracker.consume(chunk_mem) {
            let _ = shared.mem_tracker.consume(-total_mem_usage);
            let _ = table_reader.close_impl().await;
            return Err(err);
        }
        let arc_chk = Arc::new(chk);
        for row_idx in 0..n {
            rows.push(RowHandle::new(Arc::clone(&arc_chk), row_idx));
        }
    }
    if let Err(err) = table_reader.close_impl().await {
        tidb_base::log_error!("close table reader failed", "error" => &err);
    }

    if let Err(err) = reorder_and_verify_table_task_rows(
        &mut rows,
        &shared.handle_cols,
        ctx.stmt.as_ref(),
        &shared.base.schema,
        shared.partition_table_mode,
        shared.keep_order,
        index_order,
        handle_cnt,
        shared.tbl_plans.len(),
    ) {
        let _ = shared.mem_tracker.consume(-total_mem_usage);
        return Err(err);
    }

    let rows_vec_mem = (rows
        .capacity()
        .saturating_mul(std::mem::size_of::<RowHandle>())) as i64;
    total_mem_usage += rows_vec_mem;
    if let Err(err) = shared.mem_tracker.consume(rows_vec_mem) {
        let _ = shared.mem_tracker.consume(-total_mem_usage);
        return Err(err);
    }

    Ok(IndexMergeResultTask {
        rows,
        cursor: 0,
        mem_tracker: Some(Arc::clone(&shared.mem_tracker)),
        mem_usage: total_mem_usage,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;

    use async_trait::async_trait;
    use tidb_base::mysql::PriKeyFlag;
    use tidb_expression::{Column, Expr, new_schema};
    use tidb_infoschema::tables::mock_table_from_meta;
    use tidb_kv::kv::Request;
    use tidb_model::{
        ColumnInfo, IndexColumn, StatePublic, TableCacheStatusDisable, TableCacheStatusEnable,
        TableInfo,
    };
    use tidb_parser::model::CIStr;
    use tidb_planner::core::physical_plans::{
        PhysicalIndexMergeReader, PhysicalIndexScan, PhysicalTableScan, PushedDownLimit,
    };
    use tidb_planner::core::util::PhysicalSchemaProducer;
    use tidb_planner::physicalop::PhysicalPlanRef;
    use tidb_planner::util::byitem::ByItems;
    use tidb_planner::util::handle_cols::new_int_handle_cols;
    use tidb_sessionctx::distsql_ctx::DistSQLContext;
    use tidb_store::distsql::{SelectResult, SelectResultIter};
    use tidb_types::datum::new_int_datum;

    use super::*;
    use crate::adapter::TelemetryInfo;
    use crate::adapter::tests::MockSession;
    use crate::builder::{DataReaderBuilder, new_executor_builder};
    use crate::internal::exec::executor::new_base_executor_v2;

    struct VecMockSelectResult {
        rows: Vec<Vec<i64>>,
        pos: usize,
    }

    #[async_trait]
    impl SelectResult for VecMockSelectResult {
        async fn next_raw(&mut self, _ctx: &tidb_kv::Context) -> Result<Option<Vec<u8>>, Error> {
            Ok(None)
        }

        async fn next(&mut self, _ctx: &tidb_kv::Context, chk: &mut Chunk) -> Result<(), Error> {
            chk.reset();
            let take = chk
                .required_rows()
                .min(self.rows.len().saturating_sub(self.pos));
            for r in &self.rows[self.pos..self.pos + take] {
                for (c, &v) in r.iter().enumerate() {
                    chk.append_int64(c, v);
                }
            }
            self.pos += take;
            Ok(())
        }

        fn into_iter(
            &mut self,
            _intermediate_field_types: Vec<Vec<Arc<FieldType>>>,
        ) -> Result<Box<dyn SelectResultIter>, Error> {
            Err(Error::plain("not implemented"))
        }

        fn close(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    fn int_col(id: i64, index: isize) -> Arc<Column> {
        Arc::new(Column {
            id,
            unique_id: id,
            index,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        })
    }

    fn test_table_with_two_indexes(
        table_id: i64,
        global_idx: bool,
        cached: bool,
    ) -> Arc<TableInfo> {
        let mut pk_ft = new_field_type(TypeLonglong);
        pk_ft.set_flag(PriKeyFlag);
        let c1 = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: pk_ft,
            state: StatePublic,
            ..ColumnInfo::default()
        });
        let c2 = Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("a"),
            offset: 1,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..ColumnInfo::default()
        });
        let c3 = Arc::new(ColumnInfo {
            id: 3,
            name: CIStr::new("b"),
            offset: 2,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..ColumnInfo::default()
        });
        let idx_a = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_a"),
            table: CIStr::new("t"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("a"),
                offset: 1,
                length: -1,
                ..IndexColumn::default()
            }]),
            state: StatePublic,
            global: global_idx,
            ..IndexInfo::default()
        });
        let idx_b = Arc::new(IndexInfo {
            id: 2,
            name: CIStr::new("idx_b"),
            table: CIStr::new("t"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("b"),
                offset: 2,
                length: -1,
                ..IndexColumn::default()
            }]),
            state: StatePublic,
            ..IndexInfo::default()
        });
        Arc::new(TableInfo {
            id: table_id,
            name: CIStr::new("t"),
            columns: Some(vec![c1, c2, c3]),
            indices: Some(vec![idx_a, idx_b]),
            pk_is_handle: true,
            state: StatePublic,
            table_cache_status_type: if cached {
                TableCacheStatusEnable
            } else {
                TableCacheStatusDisable
            },
            partition: if global_idx {
                Some(Box::new(tidb_model::PartitionInfo {
                    enable: true,
                    ..tidb_model::PartitionInfo::default()
                }))
            } else {
                None
            },
            ..TableInfo::default()
        })
    }

    fn make_index_merge_exec_with_hook(
        sctx: &MockSession,
        tbl_info: Arc<TableInfo>,
        is_intersection: bool,
        keep_order: bool,
        by_items: Vec<ByItems>,
        pushed_limit: Option<PushedDownLimit>,
        hook: SelectResultHook,
    ) -> IndexMergeReaderExecutor {
        let tbl = mock_table_from_meta(Arc::clone(&tbl_info)).unwrap();
        let cols = tbl_info.columns.clone().unwrap();
        let indices = tbl_info.indices.clone().unwrap();
        let schema = new_schema(vec![int_col(1, 0), int_col(2, 1), int_col(3, 2)]);
        let handle_cols = new_int_handle_cols(int_col(1, 0));

        let make_idx_scan = |plan_id: usize, idx: Arc<IndexInfo>, by: Vec<ByItems>| -> Plan {
            let mut is = PhysicalIndexScan::default();
            is.set_id(plan_id as i32);
            is.table = Arc::clone(&tbl_info);
            is.index = idx;
            is.by_items = by;
            is.set_schema(new_schema(vec![int_col(1, 0)]));
            is.set_stats(Some(Arc::new(tidb_planner::property::StatsInfo {
                row_count: 100.0,
                ..tidb_planner::property::StatsInfo::default()
            })));
            is.ranges = vec![Range {
                low_val: vec![new_int_datum(0)],
                high_val: vec![new_int_datum(100_000)],
                ..Range::default()
            }];
            Arc::new(is)
        };

        let mut ts = PhysicalTableScan::default();
        ts.set_id(10);
        ts.table = Arc::clone(&tbl_info);
        ts.columns = cols.clone().into();
        ts.set_schema(schema.clone());
        let ts_plan: Plan = Arc::new(ts);

        let p0 = make_idx_scan(2, Arc::clone(&indices[0]), by_items.clone());
        let p1 = make_idx_scan(3, Arc::clone(&indices[1]), by_items.clone());

        let mut dag0 = tipb::DagRequest::default();
        dag0.set_output_offsets(vec![0]);
        let mut dag1 = tipb::DagRequest::default();
        dag1.set_output_offsets(vec![0]);
        let mut tbl_req = tipb::DagRequest::default();
        tbl_req.set_output_offsets(vec![0, 1, 2]);

        let im_ctx = new_index_merge_executor_context(sctx).unwrap();
        let base = new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(schema),
            1,
            Vec::new(),
        );
        let builder = new_executor_builder(sctx, None, Arc::new(TelemetryInfo::default()));
        let drb = DataReaderBuilder {
            plan: None,
            builder,
            dctx: sctx.get_dist_sql_ctx(),
            select_result_hook: hook.clone(),
            index_join_inner: None,
            sql_digest_prefetch: None,
        };

        let mut exec = IndexMergeReaderExecutor::new(
            im_ctx,
            base,
            None,
            tbl,
            vec![Some(Arc::clone(&indices[0])), Some(Arc::clone(&indices[1]))],
            vec![false, false],
            vec![dag0.into(), dag1.into()],
            42,
            "global".to_owned(),
            "global".to_owned(),
            false,
            tbl_req.into(),
            cols,
            vec![vec![p0], vec![p1]],
            vec![ts_plan],
            vec![100.0, 100.0],
            24.0,
            drb,
            handle_cols,
            vec![false, false],
            false,
            vec![false, false],
            is_intersection,
            by_items,
            pushed_limit,
            keep_order,
            false,
        );
        exec.ranges = vec![
            vec![Range {
                low_val: vec![new_int_datum(0)],
                high_val: vec![new_int_datum(100_000)],
                ..Range::default()
            }],
            vec![Range {
                low_val: vec![new_int_datum(0)],
                high_val: vec![new_int_datum(100_000)],
                ..Range::default()
            }],
        ];
        exec.select_result_hook = hook;
        exec
    }

    fn make_mock_hook(
        idx_rows_by_plan: HashMap<isize, Vec<Vec<i64>>>,
        table_rows_by_handle: HashMap<i64, Vec<i64>>,
    ) -> SelectResultHook {
        let idx_map = Arc::new(idx_rows_by_plan);
        let tbl_map = Arc::new(table_rows_by_handle);
        let tbl_calls = Arc::new(AtomicUsize::new(0));
        SelectResultHook {
            select_result_func: Some(Arc::new(
                move |_ctx: &tidb_kv::Context,
                      _dctx: Arc<DistSQLContext>,
                      kv_req: &Request,
                      _tps: Vec<Arc<FieldType>>,
                      cop_plan_ids: Vec<isize>| {
                    let idx_map = Arc::clone(&idx_map);
                    let tbl_map = Arc::clone(&tbl_map);
                    let _tbl_calls = Arc::clone(&tbl_calls);
                    let plan_id = cop_plan_ids.first().copied().unwrap_or(0);
                    // Extract handle IDs from KV key ranges for table-scan requests (plan_id == 10).
                    let table_rows: Vec<Vec<i64>> = if plan_id == 10 {
                        let mut out = Vec::new();
                        let mut keys: Vec<i64> = tbl_map.keys().copied().collect();
                        keys.sort_unstable();
                        for kr in kv_req
                            .key_ranges
                            .as_ref()
                            .into_iter()
                            .flat_map(|krs| krs.ranges().iter())
                            .flat_map(|part| part.iter())
                        {
                            for &k in &keys {
                                let enc = tidb_kv::key::IntHandle(k).encoded();
                                let rec_key = tidb_tablecodec::encode_row_key(100, &enc);
                                if rec_key.0 >= kr.start_key.0 && rec_key.0 < kr.end_key.0 {
                                    out.push(tbl_map[&k].clone());
                                }
                            }
                        }
                        out
                    } else {
                        idx_map.get(&plan_id).cloned().unwrap_or_default()
                    };
                    Box::pin(async move {
                        Ok(Box::new(VecMockSelectResult {
                            rows: table_rows,
                            pos: 0,
                        }) as Box<dyn SelectResult>)
                    })
                },
            )),
        }
    }

    async fn drain_all_rows(
        exec: &mut IndexMergeReaderExecutor,
        ctx: &ExecCtx,
    ) -> Result<Vec<(i64, i64, i64)>, Error> {
        let tps = exec.base.meta.ret_field_types().to_vec();
        let mut chk = new_chunk_with_capacity(&tps, 64);
        let mut out = Vec::new();
        loop {
            exec.next_impl(ctx, &mut chk).await?;
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let r = chk.get_row(i);
                out.push((r.get_int64(0), r.get_int64(1), r.get_int64(2)));
            }
        }
        Ok(out)
    }

    #[tokio::test]
    async fn index_merge_union_intersection_and_order_by_over_1024_e2e() {
        let tbl_info = test_table_with_two_indexes(100, false, false);

        // 1. Unordered Union with duplicates across 2 index scans.
        {
            let sctx = MockSession::new(100);
            let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
            let mut idx_map = HashMap::new();
            idx_map.insert(2isize, vec![vec![1], vec![2], vec![3]]);
            idx_map.insert(3isize, vec![vec![2], vec![3], vec![4]]);
            let mut tbl_map = HashMap::new();
            for id in 1..=4 {
                tbl_map.insert(id, vec![id, id * 10, id * 100]);
            }
            let mut exec = make_index_merge_exec_with_hook(
                &sctx,
                Arc::clone(&tbl_info),
                false,
                false,
                vec![],
                None,
                make_mock_hook(idx_map, tbl_map),
            );
            exec.open_impl(&ctx).await.unwrap();
            let mut rows = drain_all_rows(&mut exec, &ctx).await.unwrap();
            exec.close_impl().await.unwrap();
            rows.sort_by_key(|r| r.0);
            assert_eq!(
                rows,
                vec![(1, 10, 100), (2, 20, 200), (3, 30, 300), (4, 40, 400)]
            );
        }

        // 2. Intersection across 2 index scans with pushedLimit OFFSET 1 COUNT 2.
        {
            let sctx = MockSession::new(100);
            let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
            let mut idx_map = HashMap::new();
            idx_map.insert(2isize, vec![vec![1], vec![2], vec![3], vec![4], vec![5]]);
            idx_map.insert(3isize, vec![vec![2], vec![3], vec![4], vec![6]]);
            let mut tbl_map = HashMap::new();
            for id in 1..=6 {
                tbl_map.insert(id, vec![id, id * 10, id * 100]);
            }
            let mut exec = make_index_merge_exec_with_hook(
                &sctx,
                Arc::clone(&tbl_info),
                true,
                false,
                vec![],
                Some(PushedDownLimit {
                    offset: 1,
                    count: 2,
                }),
                make_mock_hook(idx_map, tbl_map),
            );
            exec.open_impl(&ctx).await.unwrap();
            let rows = drain_all_rows(&mut exec, &ctx).await.unwrap();
            exec.close_impl().await.unwrap();
            assert_eq!(rows.len(), 2);
            for r in &rows {
                assert!(matches!(r.0, 2..=4));
            }
        }

        // 3. Ordered Union with LIMIT 10 OFFSET 1024 (#988 end-to-end through async executor).
        {
            let sctx = MockSession::new(100);
            let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
            // Each index row has leading sort key column (= id) followed by handle column (= id).
            let mut idx_map = HashMap::new();
            let p0_rows: Vec<Vec<i64>> = (0..1100).step_by(2).map(|v| vec![v, v]).collect();
            let p1_rows: Vec<Vec<i64>> = (0..1100).map(|v| vec![v, v]).collect();
            idx_map.insert(2isize, p0_rows);
            idx_map.insert(3isize, p1_rows);
            let mut tbl_map = HashMap::new();
            for id in 0..1100 {
                tbl_map.insert(id, vec![id, id * 2, id * 3]);
            }
            let by_items = vec![ByItems {
                expr: Arc::new(Expr::Column((*int_col(1, 0)).clone())),
                desc: false,
            }];
            let mut exec = make_index_merge_exec_with_hook(
                &sctx,
                Arc::clone(&tbl_info),
                false,
                true,
                by_items,
                Some(PushedDownLimit {
                    offset: 1024,
                    count: 10,
                }),
                make_mock_hook(idx_map, tbl_map),
            );
            exec.open_impl(&ctx).await.unwrap();
            let rows = drain_all_rows(&mut exec, &ctx).await.unwrap();
            exec.close_impl().await.unwrap();
            let ids: Vec<i64> = rows.into_iter().map(|r| r.0).collect();
            assert_eq!(ids, (1024..1034).collect::<Vec<_>>());
        }

        // 4. Intersection + keepOrder returns clean error (no panic).
        {
            let sctx = MockSession::new(100);
            let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
            let mut exec = make_index_merge_exec_with_hook(
                &sctx,
                Arc::clone(&tbl_info),
                true,
                true,
                vec![],
                None,
                make_mock_hook(HashMap::new(), HashMap::new()),
            );
            exec.open_impl(&ctx).await.unwrap();
            let err = drain_all_rows(&mut exec, &ctx).await.unwrap_err();
            exec.close_impl().await.unwrap();
            assert!(
                err.to_string()
                    .contains("Not support intersection with keepOrder = true")
            );
        }

        // 5. Row-count consistency check when table_plans.len() == 1 and table misses a row.
        {
            let sctx = MockSession::new(100);
            let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
            let mut idx_map = HashMap::new();
            idx_map.insert(2isize, vec![vec![1], vec![2]]);
            idx_map.insert(3isize, vec![]);
            let mut tbl_map = HashMap::new();
            tbl_map.insert(1, vec![1, 10, 100]); // handle 2 missing from table!
            let mut exec = make_index_merge_exec_with_hook(
                &sctx,
                Arc::clone(&tbl_info),
                false,
                false,
                vec![],
                None,
                make_mock_hook(idx_map, tbl_map),
            );
            exec.open_impl(&ctx).await.unwrap();
            let err = drain_all_rows(&mut exec, &ctx).await.unwrap_err();
            exec.close_impl().await.unwrap();
            assert!(
                err.to_string()
                    .contains("handle count 2 isn't equal to value count 1")
            );
        }
    }

    #[tokio::test]
    async fn build_index_merge_reader_guards_do_not_mutate_state() {
        // Guard 1: global index is no longer blocked-by:D09.12; missing InfoSchema table in
        // minimal mock returns an error and rolls back TelemetryInfo/StmtCtx cleanly.
        {
            let mut sctx = MockSession::new(100);
            let tbl_info = test_table_with_two_indexes(100, true, false);
            let indices = tbl_info.indices.clone().unwrap();
            let is = PhysicalIndexScan {
                table: Arc::clone(&tbl_info),
                index: Arc::clone(&indices[0]),
                ..PhysicalIndexScan::default()
            };
            let ts = PhysicalTableScan {
                table: Arc::clone(&tbl_info),
                ..PhysicalTableScan::default()
            };
            let mut im = PhysicalIndexMergeReader {
                sp: PhysicalSchemaProducer::default(),
                is_intersection_type: false,
                access_mv_index: false,
                pushed_limit: None,
                by_items: vec![],
                partial_plans: vec![Arc::new(is.clone()) as PhysicalPlanRef],
                table_plan: Some(Arc::new(ts.clone()) as PhysicalPlanRef),
                partial_plans_flat: vec![vec![Arc::new(is) as PhysicalPlanRef]],
                table_plans: vec![Arc::new(ts) as PhysicalPlanRef],
                plan_part_info: None,
                keep_order: false,
                handle_cols: None,
            };
            im.sp.set_schema(Some(new_schema(vec![int_col(1, 0)])));
            let ti = Arc::new(TelemetryInfo::default());
            let mut b = new_executor_builder(&sctx, None, Arc::clone(&ti));
            let res = b.build_index_merge_reader(&mut sctx, &im).await;
            assert!(res.is_none());
            assert!(!b.err.unwrap().to_string().contains("blocked-by:D09.12"));
            assert!(!ti.use_index_merge.load(Ordering::SeqCst));
            assert_eq!(sctx.get_session_vars().stmt_ctx().table_ids_len(), 0);
        }

        // Guard 2: cached table is no longer blocked by D06.4 (IndexMerge bypasses cache and
        // reads TiKV directly per Go `builder.go:1517`). Without InfoSchema, build fails with
        // table-not-found rather than blocked-by:D06.4 and restores TelemetryInfo/StmtCtx.
        {
            let mut sctx = MockSession::new(100);
            let tbl_info = test_table_with_two_indexes(100, false, true);
            let indices = tbl_info.indices.clone().unwrap();
            let is = PhysicalIndexScan {
                table: Arc::clone(&tbl_info),
                index: Arc::clone(&indices[0]),
                ..PhysicalIndexScan::default()
            };
            let ts = PhysicalTableScan {
                table: Arc::clone(&tbl_info),
                ..PhysicalTableScan::default()
            };
            let im = PhysicalIndexMergeReader {
                sp: PhysicalSchemaProducer::default(),
                is_intersection_type: false,
                access_mv_index: false,
                pushed_limit: None,
                by_items: vec![],
                partial_plans: vec![Arc::new(is.clone()) as PhysicalPlanRef],
                table_plan: Some(Arc::new(ts.clone()) as PhysicalPlanRef),
                partial_plans_flat: vec![vec![Arc::new(is) as PhysicalPlanRef]],
                table_plans: vec![Arc::new(ts) as PhysicalPlanRef],
                plan_part_info: None,
                keep_order: false,
                handle_cols: None,
            };
            let ti = Arc::new(TelemetryInfo::default());
            let mut b = new_executor_builder(&sctx, None, Arc::clone(&ti));
            let res = b.build_index_merge_reader(&mut sctx, &im).await;
            assert!(res.is_none());
            assert!(
                !b.err.unwrap().to_string().contains("blocked-by:D06.4"),
                "IndexMerge on cached table must not be blocked by D06.4"
            );
            assert!(!ti.use_index_merge.load(Ordering::SeqCst));
            assert_eq!(sctx.get_session_vars().stmt_ctx().table_ids_len(), 0);
        }

        // Guard 3: static partition stops with blocked-by:EXC.B (B1) before mutating TelemetryInfo/StmtCtx.
        {
            let mut sctx = MockSession::new(100);
            let tbl_info = test_table_with_two_indexes(100, false, false);
            let indices = tbl_info.indices.clone().unwrap();
            let is = PhysicalIndexScan {
                table: Arc::clone(&tbl_info),
                index: Arc::clone(&indices[0]),
                is_partition: true,
                physical_table_id: 999,
                ..PhysicalIndexScan::default()
            };
            let ts = PhysicalTableScan {
                table: Arc::clone(&tbl_info),
                is_partition: true,
                physical_table_id: 999,
                ..PhysicalTableScan::default()
            };
            let im = PhysicalIndexMergeReader {
                sp: PhysicalSchemaProducer::default(),
                is_intersection_type: false,
                access_mv_index: false,
                pushed_limit: None,
                by_items: vec![],
                partial_plans: vec![Arc::new(is.clone()) as PhysicalPlanRef],
                table_plan: Some(Arc::new(ts.clone()) as PhysicalPlanRef),
                partial_plans_flat: vec![vec![Arc::new(is) as PhysicalPlanRef]],
                table_plans: vec![Arc::new(ts) as PhysicalPlanRef],
                plan_part_info: None,
                keep_order: false,
                handle_cols: None,
            };
            let ti = Arc::new(TelemetryInfo::default());
            let mut b = new_executor_builder(&sctx, None, Arc::clone(&ti));
            let res = b.build_index_merge_reader(&mut sctx, &im).await;
            assert!(res.is_none());
            assert_eq!(
                tidb_base::blocked::blocked_by(&b.err.unwrap()),
                Some("EXC.B")
            );
            assert!(!ti.use_index_merge.load(Ordering::SeqCst));
            assert_eq!(sctx.get_session_vars().stmt_ctx().table_ids_len(), 0);
        }
    }
}
