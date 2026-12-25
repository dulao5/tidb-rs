//! go-file: pkg/executor/batch_point_get.go
//!
//! The batch point get executor (block D12.1, the executor part of VSJ-06 "batch point get
//! plan and executor"): reads a batch of rows by their handles (or by unique index keys,
//! then the handles) from the statement's snapshot with one `BatchGet` per step and decodes
//! them into the chunk. The plan is the planner's [`BatchPointGetPlan`] (D10.8).
//!
//! Carriers (as the point get executor's, `point_get.rs`):
//! - **The session (N2).** Go's executor keeps `e.Ctx()` and reads the session in `Open` and
//!   `Next`. Here what they read is taken when the builder builds the executor: the
//!   expression context, the time zone, the pessimistic-read-consistency flag,
//!   `tidb_enable_point_get_cache`, and whether the transaction is valid (`Txn(false)`).
//!   The statement context is the executor's `ExecCtx`.
//! - **The shared plan (N1).** Go's `PrunePartitionsAndValues` writes the pruned handles,
//!   index values and partition indexes into the plan; here it returns them
//!   ([`BatchPointGetValues`]) and the executor owns them.
//! - **No locking.** `SELECT ... FOR UPDATE` (`plan.Lock`) is the write path (block X): the
//!   for-update snapshot of `getSnapshot` stops the build with `blocked-by:X`; the locking
//!   branches of `Open` and `initialize` are the same boundary.
//! - **The transaction's mem buffer**: a tidb-rs transaction never writes (the node is
//!   read-only, N11), so Go's `driver.NewBufferBatchGetter(txn.GetMemBuffer(), nil, snapshot)`
//!   over an empty buffer reads the snapshot: the batch getter is the snapshot.
//! - **Cached tables** (`cacheTableSnapshot` / `getCacheTable`, D06.4 part 2 C2): a hit wraps
//!   `e.snapshot` in [`CacheTableSnapshot`], serving `Get` / `BatchGet` from the lock-free
//!   `ImmutableKvCache` while rejecting `WithReturnCommitTS` with Go's exact error text.
//!   The store's memory cache of a `LOCK TABLES ... READ` table (`newCacheBatchGetter`) remains
//!   an `X` stub in `Open` (Go `pkg/kv/cachedb.go` `cacheDB.UnionGet` is `X`, matching `point_get.rs`).

use std::collections::{HashMap, HashSet};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::mysql;
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::table::ImmutableKvCache;
use tidb_infoschema::table::column::fill_virtual_column_value;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::{Handle, Key};
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, GetOption, Getter, KvFuture, OptionValue, Retriever, Snapshot,
    ValueEntry, new_value_entry,
};
use tidb_kv::option as kvopt;
use tidb_model::{IndexInfo, TableCacheStatusEnable, TableInfo, TempTableNone};
use tidb_parser::model::{CIStr, TableLockRead, TableLockReadOnly};
use tidb_parser::types::FieldType;
use tidb_planner::PhysicalPlan;
use tidb_planner::core::point_get_plan::{BatchPointGetPlan, BatchPointGetValues};
use tidb_planner::core::util::encode_unique_index_key;
use tidb_tablecodec::rowcodec::decoder::ChunkDecoder;
use tidb_tablecodec::tablecodec;
use tidb_types::datum::Datum;

use crate::builder::{
    ExecutorBuilder, is_common_handle_read, new_replica_read_adjuster, new_row_decoder_with_meta,
};
use crate::consistency::Reporter;
use crate::exec::ExecCtx;
use crate::glue::{SessionContext, SnapshotRuntimeStats};
use crate::internal::exec::executor::{
    BaseExecutor, BaseExecutorV2, Executor, new_base_executor_v2_with_ret_types,
    new_base_executor_with_ret_types,
};
use crate::internal::exec::indexusage::IndexUsageReporter;
use crate::point_get::{
    RuntimeStatsWithSnapshot, SessionState, decode_row_val_to_chunk, fill_row_checksum,
    match_partition_names, should_fill_row_checksum,
};
use crate::select::{TableDualExec, set_option_for_top_sql};
use crate::table_reader::build_virtual_column_index;

/// Go's `defer func() { b.inSelectLockStmt = false }()` in `buildBatchPointGet`: the builder
/// is reached through the guard while it lives, and dropping it resets the flag on every
/// return (and on a panic), as the deferred call does.
// glue: drop guard of the deferred inSelectLockStmt reset in executorBuilder.buildBatchPointGet
struct InSelectLockStmtReset<'a> {
    builder: &'a mut ExecutorBuilder,
    /// Whether this build set the flag (`plan.Lock && !b.inSelectLockStmt`): only then is
    /// the reset deferred.
    reset: bool,
}

impl Deref for InSelectLockStmtReset<'_> {
    type Target = ExecutorBuilder;
    // glue: drop guard access
    fn deref(&self) -> &ExecutorBuilder {
        self.builder
    }
}

impl DerefMut for InSelectLockStmtReset<'_> {
    // glue: drop guard access
    fn deref_mut(&mut self) -> &mut ExecutorBuilder {
        self.builder
    }
}

impl Drop for InSelectLockStmtReset<'_> {
    // glue: the deferred reset
    fn drop(&mut self) {
        if self.reset {
            self.builder.in_select_lock_stmt = false;
        }
    }
}

impl ExecutorBuilder {
    /// The batch point get executor of `plan` (`None` with `b.err` set on failure, as Go).
    ///
    /// Differences from Go (all because of the carriers in the module comment):
    /// - the pruned handles, index values and partition indexes come back from
    ///   `PrunePartitionsAndValues` instead of being written into the shared plan;
    /// - the snapshot is taken before the executor is made, so that `StmtCtx.IndexNames`
    ///   is still written only after `getSnapshot` succeeds yet before the executor shares
    ///   the statement context (Go makes the executor first; making it has no effect a
    ///   failed build can observe);
    /// - `e.Ctx().Txn(false)` of `Open` is read here, at the end of the build (N2);
    /// - the closest-adaptive replica read sets Go's `ReplicaReadAdjuster`, which the
    ///   snapshot does not apply yet: the read goes to the leader, as the point get's does.
    // go: pkg/executor/builder.go executorBuilder.buildBatchPointGet L2 (the pruned values are returned, not written into the shared plan, N1; the snapshot is taken before the executor is made; Txn(false) is read at build, N2)
    pub async fn build_batch_point_get(
        &mut self,
        sctx: &mut dyn SessionContext,
        plan: &BatchPointGetPlan,
    ) -> Option<Box<dyn Executor>> {
        if let Err(err) = self.valid_can_read_temporary_or_cache_table(sctx, &plan.tbl_info) {
            self.err = Some(err);
            return None;
        }

        let mut b = InSelectLockStmtReset {
            builder: self,
            reset: false,
        };
        if plan.lock && !b.in_select_lock_stmt {
            b.in_select_lock_stmt = true;
            b.reset = true;
        }
        let tbl_ref = if plan.tbl_info.get_partition_info().is_some() {
            match &b.is {
                Some(is) => match is
                    .table_by_id_checked(
                        tidb_infoschema::infoschema_v2::Ctx::background(),
                        plan.tbl_info.id,
                    )
                    .await
                {
                    Ok(t) => t,
                    Err(err) => {
                        b.err = Some(err);
                        return None;
                    }
                },
                None => None,
            }
        } else {
            None
        };
        let pt_override = tbl_ref.as_deref().and_then(|t| t.get_partitioned_table());
        let pruned = {
            let parts = sctx.get_plan_ctx();
            let vars = sctx.get_session_vars_mut();
            let plan_ctx = parts.into_plan_ctx(vars);
            plan.prune_partitions_and_values(&plan_ctx, pt_override)
        };
        let (values, is_table_dual) = match pruned {
            Ok(r) => r,
            Err(err) => {
                b.err = Some(err);
                return None;
            }
        };
        if is_table_dual {
            // No matching partitions
            return Some(Box::new(TableDualExec {
                base: new_base_executor_v2_with_ret_types(
                    sctx.get_session_vars(),
                    &sctx.sql_killer(),
                    Some(plan.schema().clone()),
                    plan.sealed_ret_field_types().cloned(),
                    plan.id() as isize,
                    Vec::new(),
                ),
                num_dual_rows: 0,
                num_returned: 0,
            }));
        }

        sctx.get_session_vars()
            .stmt_ctx()
            .is_tikv
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let snapshot = match b.get_snapshot(sctx).await {
            Ok(s) => s,
            Err(err) => {
                b.err = Some(err);
                return None;
            }
        };

        if let Some(idx) = &plan.index_info {
            let name = format!("{}:{}", plan.tbl_info.name.o, idx.name.o);
            sctx.get_session_vars().stmt_ctx().append_index_name(name);
        }

        let index_usage_reporter = b.build_index_usage_reporter(sctx, plan);
        let mut e = BatchPointGetExec::new(sctx, plan, values, index_usage_reporter);

        if sctx.get_session_vars().is_replica_read_closest_adaptive()
            || sctx.get_session_vars().get_replica_read() == kvopt::ReplicaReadClosestAdaptive
        {
            snapshot.set_option(
                kvopt::ReplicaReadAdjuster,
                Box::new(new_replica_read_adjuster(
                    sctx,
                    plan.get_avg_row_size(sctx.get_session_vars()),
                )),
            );
            // As the point get's go-gap (`specs/D07.1-store/client-go-parity.md` §3.1.4 item
            // 2): the snapshot does not apply `ReplicaReadAdjuster` yet, so the closest-adaptive
            // read goes to the leader (routing only, the same results).
            snapshot.set_option(kvopt::ReplicaRead, Box::new(kvopt::ReplicaReadLeader));
        }
        if e.runtime_stats().is_some() {
            let snap_stats = Arc::new(SnapshotRuntimeStats::new());
            e.stats = Some(RuntimeStatsWithSnapshot {
                snapshot_runtime_stats: Some(Arc::clone(&snap_stats)),
            });
            snapshot.set_option(kvopt::CollectRuntimeStats, Box::new(Some(snap_stats)));
        }
        e.snapshot = Some(snapshot);

        // The "assertBatchPointReplicaOption" failpoint is not ported.

        let snapshot_ts = match b.get_snapshot_ts(sctx).await {
            Ok(ts) => ts,
            Err(err) => {
                b.err = Some(err);
                return None;
            }
        };
        if plan.tbl_info.table_cache_status_type == TableCacheStatusEnable {
            if let Some(cache_table) = b.get_cache_table(sctx, &plan.tbl_info, snapshot_ts).await {
                // rs-native-opt (#658): keep the cached table snapshot directly on the executor
                // instead of wrapping `e.snapshot` in `CacheTableSnapshot` so `initialize` and
                // `next` avoid `HashMap` + key-clone + double value-clone overhead.
                e.cache_table = Some(cache_table);
            } else if b.err.is_some() {
                return None;
            }
        }

        if plan.tbl_info.temp_table_type != TempTableNone {
            // Temporary table should not do any lock operations
            e.lock = false;
            e.wait_time = 0;
        }

        if e.lock {
            b.has_lock = true;
        }
        if let Some(pi) = plan.tbl_info.get_partition_info()
            && !e.partition_idxs.is_empty()
        {
            let defs = pi.definitions.as_deref().unwrap_or(&[]);
            if plan.single_partition {
                e.single_part_id = defs[e.partition_idxs[0] as usize].id;
            } else {
                e.plan_phys_ids = e
                    .partition_idxs
                    .iter()
                    .map(|&idx| defs[idx as usize].id)
                    .collect();
            }
        }

        let mut capacity = e.handles.len();
        if capacity == 0 {
            capacity = e.idx_vals.len();
        }
        e.base.base.alloc.set_init_cap(capacity as isize);
        e.base.base.alloc.set_max_chunk_size(capacity as isize);
        e.build_virtual_column_info();
        // `e.Ctx().Txn(false)` of Open (N2).
        e.txn_valid = sctx.txn_start_ts().map(|ts| ts.is_some());
        Some(Box::new(e))
    }
}

/// Wraps an underlying [`Snapshot`] with a cached table's [`ImmutableKvCache`]
/// (`pkg/executor/batch_point_get.go:125` `cacheTableSnapshot`, D12.1 / D06.4 part 2 C2).
///
/// Serves `Get` and `BatchGet` directly from `cache` with zero TiKV RPCs, rejecting
/// `WithReturnCommitTS` with Go's exact error strings; `SetOption` and range iterators delegate
/// to the embedded snapshot (matching Go's embedded `kv.Snapshot`).
pub struct CacheTableSnapshot {
    snapshot: Arc<dyn Snapshot>,
    cache: Option<Arc<ImmutableKvCache>>,
}

impl CacheTableSnapshot {
    /// Creates a [`CacheTableSnapshot`] wrapping `snapshot` and `cache`.
    // glue: constructor for CacheTableSnapshot
    pub fn new(snapshot: Arc<dyn Snapshot>, cache: Option<Arc<ImmutableKvCache>>) -> Self {
        Self { snapshot, cache }
    }
}

impl BatchGetter for CacheTableSnapshot {
    // go: cacheTableSnapshot.BatchGet L1
    fn batch_get<'a>(
        &'a self,
        _ctx: &'a tidb_kv::Context,
        keys: &'a [Key],
        options: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        if options.contains(&BatchGetOption::ReturnCommitTS) {
            return Box::pin(async {
                Err(tidb_base::errors::new(
                    "WithReturnCommitTS option is not supported for cacheTableSnapshot.BatchGet",
                ))
            });
        }
        let mut values = HashMap::with_capacity(keys.len());
        if let Some(cache) = self.cache.as_deref() {
            for key in keys {
                if let Some(val) = cache.get(&key.0)
                    && !val.is_empty()
                {
                    values.insert(key.0.clone(), new_value_entry(val.to_vec(), 0));
                }
            }
        }
        Box::pin(async move { Ok(values) })
    }
}

impl Getter for CacheTableSnapshot {
    // go: cacheTableSnapshot.Get L1
    fn get<'a>(
        &'a self,
        _ctx: &'a tidb_kv::Context,
        key: &'a Key,
        options: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        if options.contains(&GetOption::ReturnCommitTS) {
            return Box::pin(async {
                Err(tidb_base::errors::new(
                    "WithReturnCommitTS option is not supported for cacheTableSnapshot.Get",
                ))
            });
        }
        let res = match self.cache.as_deref().and_then(|c| c.get(&key.0)) {
            Some(val) => Ok(new_value_entry(val.to_vec(), 0)),
            None => Err(ErrNotExist.clone()),
        };
        Box::pin(async move { res })
    }
}

/// `MockNewCacheTableSnapShot` only serves for test (`batch_point_get.go:176`).
// go: MockNewCacheTableSnapShot L1
pub fn mock_new_cache_table_snapshot(
    snapshot: Arc<dyn Snapshot>,
    cache: Option<Arc<ImmutableKvCache>>,
) -> CacheTableSnapshot {
    CacheTableSnapshot::new(snapshot, cache)
}

impl Retriever for CacheTableSnapshot {
    // glue: embedded kv.Snapshot.Iter
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        self.snapshot.iter(k, upper_bound)
    }

    // glue: embedded kv.Snapshot.IterReverse
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        lower_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        self.snapshot.iter_reverse(k, lower_bound)
    }
}

impl Snapshot for CacheTableSnapshot {
    // glue: embedded kv.Snapshot.SetOption
    fn set_option(&self, opt: isize, val: OptionValue) {
        self.snapshot.set_option(opt, val);
    }
}

/// BatchPointGetExec executes a bunch of point select queries.
pub struct BatchPointGetExec {
    base: BaseExecutor,
    index_usage_reporter: Option<IndexUsageReporter>,

    tbl_info: Arc<TableInfo>,
    idx_info: Option<Arc<IndexInfo>>,
    handles: Vec<Handle>,
    /// table/partition IDs for handle or index read
    /// (can be secondary unique key,
    /// and need lookup through handle)
    plan_phys_ids: Vec<i64>,
    /// If != 0 then it is a single partition under Static Prune mode.
    single_part_id: i64,
    partition_names: Vec<CIStr>,
    idx_vals: Vec<Vec<Datum>>,
    /// The pruned partition indexes (Go reads `plan.PartitionIdxs` after pruning).
    partition_idxs: Vec<isize>,
    /// `txn.Valid()` of `e.Ctx().Txn(false)` (Go's `e.txn`), taken by the builder (N2).
    txn_valid: Result<bool, Error>,
    lock: bool,
    wait_time: i64,
    /// Go's atomic `inited` (`Next` takes `&mut self`: no race to guard).
    inited: bool,
    values: Vec<Vec<u8>>,
    /// Direct handle to a cached table's immutable KV snapshot (`rs-native-opt`, #658).
    cache_table: Option<Arc<ImmutableKvCache>>,
    /// Entry indices into `cache_table` matching `self.handles` 1-to-1 on cached reads (`rs-native-opt`, #658).
    cached_value_indices: Vec<usize>,
    index: usize,
    row_decoder: ChunkDecoder,
    keep_order: bool,
    desc: bool,
    /// The batch getter of `Open`: the snapshot (see the module comment).
    batch_getter: Option<Arc<dyn Snapshot>>,

    columns: tidb_model::ColInfos,
    /// virtualColumnIndex records all the indices of virtual columns and sort them in
    /// definition to make sure we can compute the virtual column in right order.
    virtual_column_index: Vec<usize>,

    /// virtualColumnRetFieldTypes records the RetFieldTypes of virtual columns.
    virtual_column_ret_field_types: Vec<Arc<FieldType>>,

    snapshot: Option<Arc<dyn Snapshot>>,
    stats: Option<RuntimeStatsWithSnapshot>,

    sess: SessionState,
}

impl BatchPointGetExec {
    /// The executor before the snapshot is set (Go's struct literal in
    /// `buildBatchPointGet`).
    // glue: Go struct literal of BatchPointGetExec in buildBatchPointGet
    fn new(
        sctx: &mut dyn SessionContext,
        plan: &BatchPointGetPlan,
        values: BatchPointGetValues,
        index_usage_reporter: Option<IndexUsageReporter>,
    ) -> BatchPointGetExec {
        let sess = SessionState::of(sctx);
        let decoder = new_row_decoder_with_meta(
            &sess.expr_ctx,
            Arc::clone(&sess.location),
            &plan.schema,
            &plan.tbl_info,
            plan.sealed_row_decoder_meta().cloned(),
        );
        let killer = sctx.sql_killer();
        BatchPointGetExec {
            base: new_base_executor_with_ret_types(
                sctx.get_session_vars(),
                &killer,
                Some(plan.schema.clone()),
                plan.sealed_ret_field_types().cloned(),
                plan.id() as isize,
                Vec::new(),
            ),
            index_usage_reporter,
            tbl_info: Arc::clone(&plan.tbl_info),
            idx_info: plan.index_info.clone(),
            handles: values.handles,
            plan_phys_ids: Vec::new(),
            single_part_id: 0,
            partition_names: plan.partition_names.clone(),
            idx_vals: values.index_values,
            partition_idxs: values.partition_idxs,
            txn_valid: Ok(false),
            lock: plan.lock,
            wait_time: plan.lock_wait_time,
            inited: false,
            values: Vec::new(),
            cache_table: None,
            cached_value_indices: Vec::new(),
            index: 0,
            row_decoder: decoder,
            keep_order: plan.keep_order,
            desc: plan.desc,
            batch_getter: None,
            columns: plan.columns.clone(),
            virtual_column_index: Vec::new(),
            virtual_column_ret_field_types: Vec::new(),
            snapshot: None,
            stats: None,
            sess,
        }
    }

    /// buildVirtualColumnInfo saves virtual column indices and sort them in definition order
    // go: BatchPointGetExec.buildVirtualColumnInfo L1 [M-SHARE]
    fn build_virtual_column_info(&mut self) {
        let Some(schema) = self.base.base.meta.get_schema() else {
            self.virtual_column_index.clear();
            self.virtual_column_ret_field_types.clear();
            return;
        };
        self.virtual_column_index = build_virtual_column_index(schema, &self.columns);
        self.virtual_column_ret_field_types.clear();
        if !self.virtual_column_index.is_empty() {
            self.virtual_column_ret_field_types = self
                .virtual_column_index
                .iter()
                .map(|&idx| Arc::clone(&schema.columns[idx].ret_type))
                .collect();
        }
    }

    #[cfg(test)]
    pub(crate) fn set_cache_table_for_bench(&mut self, cache: Arc<ImmutableKvCache>) {
        self.cache_table = Some(cache);
    }

    // go: BatchPointGetExec.initialize L2 (locking is blocked-by:X; the repeatable-read failpoints are not ported; Go's ctx carries ExecDetails/Cancel, M-GOCTX)
    async fn initialize(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let kv_ctx = ctx.kv_context();
        let mut index_keys: Vec<Key> = Vec::new();
        self.values.clear();
        self.cached_value_indices.clear();
        let rc = self.sess.pessimistic_read_consistency;
        if let Some(idx_info) = self.idx_info.clone()
            && !is_common_handle_read(&self.tbl_info, &idx_info)
        {
            // `SELECT a, b FROM t WHERE (a, b) IN ((1, 2), (1, 2), (2, 1), (1, 2))` should not return duplicated rows
            let mut dedup: HashSet<Vec<u8>> = HashSet::new();
            let mut to_fetch_index_keys: Vec<Key> = Vec::with_capacity(self.idx_vals.len());
            for i in 0..self.idx_vals.len() {
                let mut phys_id = self.tbl_info.id;
                if self.single_part_id != 0 {
                    phys_id = self.single_part_id;
                } else if self.plan_phys_ids.len() > i {
                    phys_id = self.plan_phys_ids[i];
                }
                let idx_key = match encode_unique_index_key(
                    &ctx.stmt,
                    self.sess.sql_mode,
                    self.sess.connection_id,
                    &self.tbl_info,
                    &idx_info,
                    &mut self.idx_vals[i],
                    phys_id,
                ) {
                    Ok(k) => Some(k),
                    Err(err) => {
                        if !ErrNotExist.equal(&err) {
                            return Err(err);
                        }
                        None
                    }
                };
                let Some(idx_key) = idx_key else {
                    continue;
                };
                if dedup.contains(&idx_key) {
                    continue;
                }
                dedup.insert(idx_key.clone());
                to_fetch_index_keys.push(Key(idx_key));
            }
            if self.keep_order {
                // TODO: if multiple partitions, then the IDs needs to be
                // in the same order as the index keys
                // and should skip table id part when comparing
                debug_assert!(
                    self.single_part_id != 0 || self.plan_phys_ids.len() <= 1 || idx_info.global
                );
                let desc = self.desc;
                to_fetch_index_keys.sort_by(|i, j| {
                    if desc {
                        j.cmp(i).cmp(&0)
                    } else {
                        i.cmp(j).cmp(&0)
                    }
                });
            }

            // lock all keys in repeatable read isolation.
            // for read consistency, only lock exist keys,
            // indexKeys will be generated after getting handles.
            if !rc {
                index_keys = to_fetch_index_keys.clone();
            } else {
                index_keys = Vec::with_capacity(to_fetch_index_keys.len());
            }

            // SELECT * FROM t WHERE x IN (null), in this case there is no key.
            if to_fetch_index_keys.is_empty() {
                return Ok(());
            }

            // Fetch all handles.
            let handle_vals = if self.cache_table.is_some() {
                None
            } else {
                let batch_getter = Arc::clone(
                    self.batch_getter
                        .as_ref()
                        .expect("Open set the batch getter"),
                );
                Some(
                    batch_getter
                        .batch_get(&kv_ctx, &to_fetch_index_keys, &[])
                        .await?,
                )
            };

            self.handles = Vec::with_capacity(to_fetch_index_keys.len());
            if self.tbl_info.partition.is_some() {
                self.plan_phys_ids.clear();
            }
            for key in &to_fetch_index_keys {
                let handle_val: &[u8] = if let Some(cache) = self.cache_table.as_deref() {
                    let Some(v) = cache.get(&key.0).filter(|v| !v.is_empty()) else {
                        continue;
                    };
                    v
                } else {
                    let Some(v) = handle_vals
                        .as_ref()
                        .unwrap()
                        .get(&key.0)
                        .filter(|v| !v.value.is_empty())
                    else {
                        continue;
                    };
                    &v.value
                };
                // Go keeps a nil handle and dereferences it when encoding the row key.
                let handle = tablecodec::decode_handle_in_index_value(handle_val)?
                    .expect("a unique index value holds the handle of its row");
                if self.tbl_info.partition.is_some() {
                    let pid;
                    if idx_info.global {
                        // Go's nil PartitionID decodes to an error, as an empty slice does.
                        (_, pid) = tidb_codec::decode_int(
                            tablecodec::split_index_value(handle_val)
                                .partition_id
                                .unwrap_or(&[]),
                        )?;
                        if self.single_part_id != 0 && self.single_part_id != pid {
                            continue;
                        }
                        let pi = self
                            .tbl_info
                            .get_partition_info()
                            .expect("a partitioned table has its partition info");
                        if !match_partition_names(pid, &self.partition_names, pi) {
                            continue;
                        }
                        self.plan_phys_ids.push(pid);
                    } else {
                        pid = tablecodec::decode_table_id(&key.0);
                        self.plan_phys_ids.push(pid);
                    }
                    if self.lock {
                        self.base.update_delta_for_table_id(pid)?;
                    }
                }
                self.handles.push(handle);
                if rc {
                    index_keys.push(key.clone());
                }
            }

            // The "batchPointGetRepeatableReadTest" failpoints are not ported.
        } else if self.keep_order {
            let desc = self.desc;
            if self.tbl_info.pk_is_handle
                && mysql::has_unsigned_flag(
                    self.tbl_info
                        .get_pk_col_info()
                        .expect("PKIsHandle has a PK column")
                        .get_flag(),
                )
            {
                let uint_comparator = |i: &Handle, h: &Handle| -> std::cmp::Ordering {
                    if !i.is_int() || !h.is_int() {
                        panic!("both handles need be IntHandle, but got {i:?} and {h:?} ");
                    }
                    let ih_val = i.int_value() as u64;
                    let h_val = h.int_value() as u64;
                    ih_val.cmp(&h_val)
                };
                self.handles.sort_by(|i, j| {
                    if desc {
                        uint_comparator(j, i)
                    } else {
                        uint_comparator(i, j)
                    }
                });
            } else {
                self.handles.sort_by(|i, j| {
                    if desc {
                        j.compare(i).cmp(&0)
                    } else {
                        i.compare(j).cmp(&0)
                    }
                });
            }
            // TODO: if partitioned table, sorting the handles would also
            //  need to have the physIDs rearranged in the same order!
            debug_assert!(self.single_part_id != 0 || self.plan_phys_ids.len() <= 1);
        }

        let mut keys: Vec<Key> = Vec::with_capacity(self.handles.len());
        let mut new_handles: Vec<Handle> = Vec::with_capacity(self.handles.len());
        for (i, handle) in self.handles.iter().enumerate() {
            let mut t_id = self.tbl_info.id;
            if self.single_part_id != 0 {
                t_id = self.single_part_id;
            } else if !self.plan_phys_ids.is_empty() {
                // Direct handle read
                t_id = self.plan_phys_ids[i];
            }
            if t_id <= 0 {
                // not matching any partition
                continue;
            }
            let key = tablecodec::encode_row_key_with_handle(t_id, handle);
            keys.push(key);
            new_handles.push(handle.clone());
        }
        self.handles = new_handles;

        // Lock keys (include exists and non-exists keys) before fetch all values for Repeatable Read Isolation.
        if self.lock && !rc {
            let mut lock_keys = Vec::with_capacity(keys.len() + index_keys.len());
            lock_keys.extend_from_slice(&keys);
            lock_keys.extend_from_slice(&index_keys);
            lock_keys_of_batch_point_get(self.wait_time, lock_keys)?;
        }
        // Fetch all values.
        if let Some(cache) = self.cache_table.as_deref() {
            let mut handles: Vec<Handle> = Vec::with_capacity(keys.len());
            let mut exist_keys: Vec<Key> = Vec::new();
            if self.lock && rc {
                exist_keys = Vec::with_capacity(2 * keys.len());
            }
            self.cached_value_indices = Vec::with_capacity(keys.len());
            for (i, key) in keys.iter().enumerate() {
                let Some(cache_idx) = cache
                    .find_index(&key.0)
                    .filter(|&idx| !cache.val_at(idx).is_empty())
                else {
                    if let Some(idx_info) = &self.idx_info
                        && (!self.tbl_info.is_common_handle || !idx_info.primary)
                        && !ctx.stmt.weak_consistency
                    {
                        return Err(Reporter {
                            tbl: &self.tbl_info,
                            idx: idx_info,
                            enable_redact_log: self.sess.enable_redact_log.clone(),
                        }
                        .report_lookup_inconsistent(
                            1,
                            0,
                            &self.handles[i..i + 1],
                            &self.handles,
                            1,
                        ));
                    }
                    continue;
                };
                self.cached_value_indices.push(cache_idx);
                handles.push(self.handles[i].clone());
                if self.lock && rc {
                    exist_keys.push(key.clone());
                    if !index_keys.is_empty() {
                        exist_keys.push(index_keys[i].clone());
                    }
                }
            }
            if self.lock && rc {
                lock_keys_of_batch_point_get(self.wait_time, exist_keys)?;
            }
            self.handles = handles;
            return Ok(());
        }

        let batch_getter = Arc::clone(
            self.batch_getter
                .as_ref()
                .expect("Open set the batch getter"),
        );
        let values = batch_getter.batch_get(&kv_ctx, &keys, &[]).await?;
        let mut handles: Vec<Handle> = Vec::with_capacity(values.len());
        let mut exist_keys: Vec<Key> = Vec::new();
        if self.lock && rc {
            exist_keys = Vec::with_capacity(2 * values.len());
        }
        self.values = Vec::with_capacity(values.len());
        for (i, key) in keys.iter().enumerate() {
            let Some(val) = values.get(&key.0).filter(|v| !v.value.is_empty()) else {
                if let Some(idx_info) = &self.idx_info
                    && (!self.tbl_info.is_common_handle || !idx_info.primary)
                    && !ctx.stmt.weak_consistency
                {
                    // Go's HandleEncode / IndexEncode / Storage feed the MVCC dump only (see
                    // crate::consistency).
                    return Err(Reporter {
                        tbl: &self.tbl_info,
                        idx: idx_info,
                        enable_redact_log: self.sess.enable_redact_log.clone(),
                    }
                    .report_lookup_inconsistent(
                        1,
                        0,
                        &self.handles[i..i + 1],
                        &self.handles,
                        1,
                    ));
                }
                continue;
            };
            self.values.push(val.value.clone());
            handles.push(self.handles[i].clone());
            if self.lock && rc {
                exist_keys.push(key.clone());
                // when e.handles is set in builder directly, index should be primary key and the plan is CommonHandleRead
                // with clustered index enabled, indexKeys is empty in this situation
                // lock primary key for clustered index table is redundant
                if !index_keys.is_empty() {
                    exist_keys.push(index_keys[i].clone());
                }
            }
        }
        // Lock exists keys only for Read Committed Isolation.
        if self.lock && rc {
            lock_keys_of_batch_point_get(self.wait_time, exist_keys)?;
        }
        self.handles = handles;
        Ok(())
    }
}

/// LockKeys locks the keys for pessimistic transaction: the write path (block X).
// glue: stub of LockKeys, blocked-by:X (the pessimistic lock of a locking read)
fn lock_keys_of_batch_point_get(lock_wait_time: i64, keys: Vec<Key>) -> Result<(), Error> {
    let _ = (lock_wait_time, keys);
    Err(blocked(
        "X",
        "the pessimistic lock of SELECT ... FOR UPDATE",
    ))
}

#[async_trait]
impl Executor for BatchPointGetExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.BatchPointGetExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }
    // glue: M-IFACE
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    // glue: M-IFACE
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Open implements the Executor interface.
    // go: BatchPointGetExec.Open L2 (Txn(false) is read at build, N2; the transaction's mem buffer is empty, so the buffer getter is the snapshot)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        // sessVars.TxnCtx: the pessimistic lock cache of a locking read (below).
        let txn_valid = self.txn_valid.clone()?;

        set_option_for_top_sql(&ctx.stmt, self.snapshot.as_deref());
        if txn_valid {
            let lock = &self.tbl_info.lock;
            if self.lock {
                // driver.NewBufferBatchGetter(txn.GetMemBuffer(), &PessimisticLockCacheGetter{...}, e.snapshot)
                return Err(blocked(
                    "X",
                    "the pessimistic lock cache of SELECT ... FOR UPDATE",
                ));
            } else if let Some(lock) = lock
                && (lock.tp == TableLockRead || lock.tp == TableLockReadOnly)
                && self.sess.enable_point_get_cache
            {
                // newCacheBatchGetter: cacheDB.UnionGet (X), the store's memory cache of a table
                // under LOCK TABLES READ (matching point_get.rs).
                return Err(blocked(
                    "X",
                    "the batch point get cache of a table locked by LOCK TABLES",
                ));
            }
        }
        if self.cache_table.is_none() {
            // driver.NewBufferBatchGetter(txn.GetMemBuffer(), nil, e.snapshot): the mem
            // buffer of a tidb-rs transaction is empty, so it reads the snapshot.
            let snapshot = Arc::clone(
                self.snapshot
                    .as_ref()
                    .expect("buildBatchPointGet set the snapshot"),
            );
            self.batch_getter = Some(snapshot);
        }
        Ok(())
    }

    /// Close implements the Executor interface.
    // go: BatchPointGetExec.Close L2 (the registered stats are a copy: Go registers its pointer)
    async fn close(&mut self) -> Result<(), Error> {
        if let Some(stats) = &self.stats
            && self.runtime_stats().is_some()
        {
            if let Some(sc) = self.base.ctx()
                && let Some(coll) = &sc.runtime_stats_coll
            {
                // deferred in Go (after the index usage report): the order is not observable.
                coll.register_stats(self.base.base.meta.id() as i64, Box::new(stats.clone()));
            }
            if let Some(snap_stats) = &stats.snapshot_runtime_stats {
                let td = snap_stats.get_time_detail();
                if td.process_time > 0 {
                    self.sess
                        .sql_cpu_usages
                        .merge_tikv_cpu_time(std::time::Duration::from_nanos(
                            td.process_time as u64,
                        ));
                }
            }
        }

        if self.runtime_stats().is_some()
            && let Some(snapshot) = &self.snapshot
        {
            snapshot.set_option(
                kvopt::CollectRuntimeStats,
                Box::new(None::<Arc<SnapshotRuntimeStats>>),
            );
        }
        if let Some(reporter) = &self.index_usage_reporter
            && let Some(stats) = &self.stats
        {
            let kv_req_total = stats
                .snapshot_runtime_stats
                .as_ref()
                .map(|s| s.get_cmd_rpc_count_batch_get())
                .unwrap_or(0);
            // We cannot distinguish how many rows are coming from each partition. Here, we calculate all index usages
            // percentage according to the row counts for the whole table.
            let rows = self.runtime_stats().map(|s| s.get_act_rows()).unwrap_or(0);
            if let Some(idx_info) = &self.idx_info {
                reporter.report_point_get_index_usage(
                    self.tbl_info.id,
                    self.tbl_info.id,
                    idx_info.id,
                    kv_req_total,
                    rows,
                );
            } else {
                reporter.report_point_get_index_usage_for_handle(
                    &self.tbl_info,
                    self.tbl_info.id,
                    kv_req_total,
                    rows,
                );
            }
        }
        self.inited = false;
        self.index = 0;
        self.values.clear();
        self.cached_value_indices.clear();
        Ok(())
    }

    /// Next implements the Executor interface.
    // go: BatchPointGetExec.Next L1 [M-CTX]
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if !self.inited {
            self.inited = true;
            self.initialize(ctx).await?;
            if self.lock {
                self.base.update_delta_for_table_id(self.tbl_info.id)?;
            }
        }

        let total_rows = if self.cache_table.is_some() {
            self.cached_value_indices.len()
        } else {
            self.values.len()
        };
        if self.index >= total_rows {
            return Ok(());
        }

        let schema = self.base.base.meta.schema();
        let expr_ctx = Arc::clone(&self.sess.expr_ctx);
        let start = self.index;
        while !req.is_full() && self.index < total_rows {
            let handle = &self.handles[self.index];
            let val: &[u8] = if let Some(cache) = self.cache_table.as_deref() {
                cache.val_at(self.cached_value_indices[self.index])
            } else {
                &self.values[self.index]
            };
            decode_row_val_to_chunk(
                &*expr_ctx,
                &self.sess.location,
                &schema,
                &self.tbl_info,
                handle,
                val,
                req,
                &self.row_decoder,
            )?;
            self.index += 1;
        }

        if should_fill_row_checksum(&schema).1 {
            let values: Vec<&[u8]> = if let Some(cache) = self.cache_table.as_deref() {
                self.cached_value_indices
                    .iter()
                    .map(|&idx| cache.val_at(idx))
                    .collect()
            } else {
                self.values.iter().map(Vec::as_slice).collect()
            };
            let handles: Vec<&Handle> = self.handles.iter().collect();
            // Go: `sctx.GetSessionVars().TimeZone`; `Location()` here (see fill_row_checksum).
            fill_row_checksum(
                &*expr_ctx,
                &self.sess.location,
                start,
                self.index,
                &schema,
                &self.tbl_info,
                &values,
                &handles,
                req,
                Vec::new(),
            )?;
        }
        fill_virtual_column_value(
            &self.virtual_column_ret_field_types,
            &self.virtual_column_index,
            &schema.columns,
            &self.columns,
            &*expr_ctx,
            req,
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
