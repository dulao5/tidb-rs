//! go-file: pkg/executor/sortexec/sort.go
//!
//! `SortExec`, the sorting executor.
//!
//! Go has two paths: the unparallel one (all rows of the child in sort partitions, sorted in
//! memory, merged when more than one partition was spilled) and the parallel one (a fetcher,
//! workers and a result generator, `fetchChunksParallel`). Go's `Open` always picks the
//! parallel one (`e.IsUnparallel = false`, sort.go:170); its unit tests switch to the
//! unparallel one after `Open` ([`SortExec::set_unparallel_for_test`] here).
//!
//! - The unparallel path (VS1-36 + D01.10 SP5a) spills partitions to `DataInDiskByChunks` via
//!   `BlockingPool::spawn_blocking` and merges spilled partitions with `external_sorting`.
//! - The parallel path (D12.5 + D01.10 SP5a) runs Go's goroutines as tasks (N3-A1: M-GO, M-CH,
//!   M-WG): the chunk fetcher ([`ChunkFetcher`]) owns the child while it runs, the workers
//!   ([`ParallelSortWorker`]) sort, and the result generator ([`ResultGenerator`]) merges the
//!   workers' rows into the result channel that `Next` reads. Spill actions attach to the session
//!   memory tracker (`ctx.session_mem_tracker()`) and coordinate via `tokio::sync::Notify` and
//!   `BlockingPool::spawn_blocking` (`D01.10 §3.4`).
//! - `Close` stops them through `finishCh`, drains the channels in Go's order, then awaits every
//!   task and gets the child back before it closes it (N3 3.5); dropping the executor without
//!   `Close` aborts the tasks. The order of rows with equal sort keys depends on the scheduling
//!   of the workers, as in Go.
//! - The executor and every task hold a share of the final zero-and-detach of the trackers
//!   (`FinalDetach`, glue): `Close` runs it after joining the tasks, and an executor dropped
//!   without `Close` leaves it to the last of them to go, when no task can still record.

// Go identifiers for package constants (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::compare::{CompareFunc, get_compare_func};
use tidb_chunk::row::{Row, RowSize};
use tidb_expression::{EvalContext, Expr, Schema};
use tidb_memory::action::ActionOnExceed;
use tidb_memory::tracker::{LabelForRowChunks, Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_parser::types::type_str;
use tidb_planner::util::byitem::ByItems;
use tidb_runtime::CheckpointStride;
use tidb_sessionctx::exprctx::ExprContextRef;
use tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM;

use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use super::multi_way_merge::{
    DiskSource, MemorySource, MultiWayMerger, SortPartitionSource, new_multi_way_merger,
};
use super::parallel_sort_spill_helper::{ParallelSortSpillHelper, new_parallel_sort_spill_helper};
use super::parallel_sort_worker::{
    ChunkReceiver, MERGE_CHECKPOINT_STRIDE, ParallelSortWorker, ResultSender,
    SharedWorkerSpillBuffers, WorkerSpillBuffers, new_parallel_sort_worker,
};
use super::sort_partition::{SortPartition, new_sort_partition};
use super::sort_spill::{
    ParallelSortSpillAction, SortPartitionSpillDiskAction, SortSpillSlot,
    new_parallel_sort_spill_disk_action,
};
use super::sort_util::{
    ChunkWithMemoryUsage, DoneGuard, FinishCh, RowWithError, SharedSortedRowsIter, WaitGroup,
    err_fail_to_add_chunk, inject_parallel_sort_random_fail, new_finish_ch, new_sorted_rows_iter,
    process_panic_and_log,
};
use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::{FinalDetach, Owned, OwnedTask};
use crate::internal::exec::executor::{
    self as exec, BaseExecutor, BaseExecutorV2, Executor, ret_types, try_new_cache_chunk,
};

/// The capacity, in chunks, of the result channel of the parallel sort (Go's
/// `ResultChannelCapacity` counts rows). One chunk waits while the reader uses another.
pub const ResultChannelCapacity: usize = 2;

/// The sort keys a comparison reads: Go's `e.keyColumns`, `e.keyCmpFuncs` and
/// `e.ByItems[i].Desc`, read through the executor in Go (`lessRow`, `compareRow`,
/// `greaterRow` are its methods). They are bundled so that the top-n heap can hold them
/// without a reference to its executor.
///
/// `key_cmp_funcs` and `descs` have one entry per by-item, `key_columns` one per column
/// by-item (constants are skipped), and the comparisons index all three by the position in
/// `key_columns`, as Go does.
#[derive(Clone)]
pub struct SortKeys {
    pub key_columns: Arc<[usize]>,
    pub key_cmp_funcs: Arc<[CompareFunc]>,
    pub descs: Arc<[bool]>,
}

impl SortKeys {
    // go: SortExec.lessRow L2 (a method of the sort keys, see SortKeys)
    pub fn less_row(&self, row_i: Row<'_>, row_j: Row<'_>) -> isize {
        for (i, &col_idx) in self.key_columns.iter().enumerate() {
            let cmp_func = &self.key_cmp_funcs[i];
            let mut cmp = cmp_func(row_i, col_idx, row_j, col_idx);
            if self.descs[i] {
                cmp = cmp.wrapping_neg();
            }
            if cmp != 0 {
                return cmp;
            }
        }
        0
    }

    // go: SortExec.compareRow L2 (a method of the sort keys, see SortKeys)
    pub fn compare_row(&self, row_i: Row<'_>, row_j: Row<'_>) -> isize {
        for (i, &col_idx) in self.key_columns.iter().enumerate() {
            let cmp_func = &self.key_cmp_funcs[i];
            let mut cmp = cmp_func(row_i, col_idx, row_j, col_idx);
            if self.descs[i] {
                cmp = cmp.wrapping_neg();
            }
            if cmp != 0 {
                return cmp;
            }
        }
        0
    }
}

/// `SortExec.Unparallel`.
#[derive(Default)]
pub struct Unparallel {
    pub idx: usize,
    /// sortPartitions is the chunks to store row values for partitions. Every partition is a
    /// sorted list.
    pub sort_partitions: Vec<SortPartition>,
    pub spill_action: Option<Arc<SortPartitionSpillDiskAction>>,
    pub multi_way_merge: Option<MultiWayMerger<SortPartitionSource>>,
}

/// `SortExec.Parallel`: the channels, workers and merger of the parallel sort, made in
/// `Open`.
///
/// The senders of the channels are `None` once `closeChannels` closed them or once
/// `fetchChunksParallel` handed them to the tasks (a channel is closed when its last sender is
/// dropped; Go closes it explicitly).
#[derive(Default)]
pub struct Parallel {
    chunk_channel_tx: Option<mpsc::Sender<ChunkWithMemoryUsage>>,
    chunk_channel: Option<ChunkReceiver>,
    /// It's useful when spill is triggered and the fetcher could know when workers finish
    /// their works.
    fetcher_and_worker_syncer: Option<Arc<WaitGroup>>,
    /// A worker is `None` while its task runs (the task owns it) and after `Open`.
    workers: Vec<Option<ParallelSortWorker>>,
    /// Worker-local sort buffers shared with `spill_helper` (`D01.10` SP5a).
    worker_buffers: Vec<SharedWorkerSpillBuffers>,

    /// Each worker will put their results into the given iter.
    sorted_rows_iters: Vec<SharedSortedRowsIter>,
    merger: Option<MultiWayMerger<MemorySource>>,

    result_channel_tx: Option<ResultSender>,
    result_channel: Option<mpsc::Receiver<RowWithError<Chunk>>>,
    /// The received chunk whose rows from the given one on are not returned yet.
    received: Option<(Chunk, usize)>,

    spill_helper: Option<Arc<ParallelSortSpillHelper>>,
    spill_action: Option<Arc<ParallelSortSpillAction>>,
    /// The tasks Go starts as goroutines; `Close` awaits them (N3 3.5).
    tasks: ParallelTasks,
}

/// The tasks of a parallel sort (Go's goroutines, which cannot be joined): `Close` takes and
/// awaits them; dropping them without `Close` aborts them (the safety net of N3 3.5, which
/// also drops the child the fetcher owns). Each task hands its value back with its share of
/// the final detach ([`Owned`]).
#[derive(Default)]
struct ParallelTasks {
    fetcher: Option<JoinHandle<Owned<Box<dyn Executor>>>>,
    workers: Vec<JoinHandle<Owned<ParallelSortWorker>>>,
    generator: Option<JoinHandle<Owned<()>>>,
}

impl ParallelTasks {
    // glue: N3 3.5 (abort on drop)
    fn abort_all(&self) {
        if let Some(h) = &self.fetcher {
            h.abort();
        }
        for h in &self.workers {
            h.abort();
        }
        if let Some(h) = &self.generator {
            h.abort();
        }
    }
}

impl Drop for ParallelTasks {
    // glue: N3 3.5 (the executor dropped without Close: its tasks are aborted)
    fn drop(&mut self) {
        self.abort_all();
    }
}

/// SortExec represents sorting executor.
pub struct SortExec {
    pub base: BaseExecutor,

    pub by_items: Vec<ByItems>,
    /// `fetched` (Go makes a new `atomic.Bool` in `Open`; one owner here).
    pub(crate) fetched: bool,
    pub exec_schema: Schema,

    /// keyColumns is the column index of the by items.
    pub(crate) key_columns: Arc<[usize]>,
    /// keyCmpFuncs is used to compare each ByItem.
    pub(crate) key_cmp_funcs: Arc<[CompareFunc]>,

    cur_partition: Option<SortPartition>,

    /// We can't spill if size of data is lower than the limit.
    spill_limit: i64,

    pub(crate) mem_tracker: Option<Arc<Tracker>>,
    pub(crate) disk_tracker: Option<Arc<Tracker>>,

    /// TODO delete this variable in the future and remove the unparallel sort.
    pub is_unparallel: bool,

    /// `finishCh`: the sender `Close` closes (`nil` until `Open`); the tasks hold receivers.
    finish_ch: Option<watch::Sender<bool>>,

    pub file_name_prefix_for_test: String,

    pub unparallel: Unparallel,

    pub parallel: Parallel,

    enable_tmp_storage_on_oom: bool,

    /// The session's expression context: Go reads `e.Ctx().GetExprCtx()` when `Next` starts.
    expr_ctx: ExprContextRef,
    /// The byte limit of the session memory tracker when the executor was built: Go reads
    /// `e.Ctx().GetSessionVars().MemTracker.GetBytesLimit()` in `Open`. The Rust session has
    /// no memory tracker (the memory exception A1); its limit is `tidb_mem_quota_query`, the value the
    /// statement set it to.
    session_mem_bytes_limit: i64,
    /// `tidb_executor_concurrency` when the executor was built: Go reads
    /// `e.Ctx().GetSessionVars().ExecutorConcurrency` in `Open`.
    executor_concurrency: i64,
    /// Optional session-level memory tracker override for unit tests; production resolves
    /// `ctx.session_mem_tracker()` in `open` / `switch_to_new_sort_partition` (`D01.10`).
    pub(crate) session_mem_tracker: Option<Arc<Tracker>>,
    /// Set by [`SortExec::set_unparallel_for_test`].
    unparallel_for_test: bool,
    /// Set when a parallel-configured `SortExec` took the `<= max_chunk_size` rows inline fast
    /// path (reusing [`Unparallel`] / [`SortPartition`], `rs-native-opt`, #658) instead of
    /// spawning parallel fetcher/worker/generator tasks. Kept separate from `is_unparallel` so
    /// callers observing `is_unparallel` after `open()` see unchanged state.
    inline_fast_path: bool,
    /// Open-time `ActionOnExceed` slot registered on `session_tracker` **before** opening the
    /// child (matching Go `sortexec/sort.go:181-183` so child spill actions stay ahead of `Sort`
    /// in `reArrangeFallback`), bound lazily to either `SortPartitionSpillDiskAction` (inline
    /// fast path) or `ParallelSortSpillAction` (parallel promotion) (`rs-native-opt`, #658).
    spill_slot: Option<Arc<SortSpillSlot>>,
    /// Set across non-cancel-safe async spill / external-sort `.await` points; if a `next()`
    /// future is dropped before completing, subsequent `next()` calls return an interrupted error
    /// instead of silently rebuilding `multi_way_merge` from chunk 0 or emitting partial rows.
    interrupted: bool,
    /// Tests: the sender handed to the next [`FinalDetach`], which sends once it has run and
    /// is gone (see [`SortExec::last_owner_gone`]).
    #[cfg(test)]
    last_owner_gone_tx: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    /// The executor's share of the final zero-and-detach of `mem_tracker` and `disk_tracker`
    /// (made by `Open`, run and dropped by `Close`; every task of the parallel sort holds a
    /// share too). It must stay the **last field**: fields are dropped in declaration order,
    /// so the executor's share goes only after everything else it owns.
    pub(super) final_detach: Option<Arc<FinalDetach>>,
}

/// A sort executor of `by_items` over the base executor `base` (Go's composite literal in
/// `buildSort`, with the session values `Open` and `Next` read).
// glue: Go composite literal sortexec.SortExec{...} (buildSort / buildTopN)
pub fn new_sort_exec(
    base: BaseExecutor,
    by_items: Vec<ByItems>,
    exec_schema: Schema,
    expr_ctx: ExprContextRef,
    session_mem_bytes_limit: i64,
    executor_concurrency: i64,
) -> SortExec {
    SortExec {
        base,
        by_items,
        fetched: false,
        exec_schema,
        key_columns: Arc::from(Vec::new()),
        key_cmp_funcs: Arc::from(Vec::new()),
        cur_partition: None,
        spill_limit: 0,
        mem_tracker: None,
        disk_tracker: None,
        is_unparallel: false,
        finish_ch: None,
        file_name_prefix_for_test: String::new(),
        unparallel: Unparallel::default(),
        parallel: Parallel::default(),
        enable_tmp_storage_on_oom: false,
        expr_ctx,
        session_mem_bytes_limit,
        executor_concurrency,
        session_mem_tracker: None,
        unparallel_for_test: false,
        inline_fast_path: false,
        spill_slot: None,
        interrupted: false,
        #[cfg(test)]
        last_owner_gone_tx: parking_lot::Mutex::new(None),
        final_detach: None,
    }
}

impl SortExec {
    /// Makes `Open` take the unparallel path. Go's tests set `IsUnparallel = true` and call
    /// `InitUnparallelModeForTest` after `Open` (which has made the parallel channels by
    /// then, unused); here the switch is made before `Open`, which then makes the unparallel
    /// state only.
    // glue: test hook (Go's tests write SortExec.IsUnparallel after Open)
    pub fn set_unparallel_for_test(&mut self) {
        self.unparallel_for_test = true;
    }

    /// The sort keys of the comparisons (see [`SortKeys`]).
    // glue: bundles e.keyColumns, e.keyCmpFuncs and e.ByItems[i].Desc (see SortKeys)
    pub fn sort_keys(&self) -> SortKeys {
        SortKeys {
            key_columns: Arc::clone(&self.key_columns),
            key_cmp_funcs: Arc::clone(&self.key_cmp_funcs),
            descs: self.by_items.iter().map(|b| b.desc).collect(),
        }
    }

    /// When fetcher and workers are not created, we need to initiatively close these
    /// channels. A channel is closed by dropping its sender (the senders the executor still
    /// holds; mapping rule M-CH).
    // go: SortExec.closeChannels L1 [M-CH]
    fn close_channels(&mut self) {
        self.parallel.result_channel_tx = None;
        self.parallel.chunk_channel_tx = None;
    }

    // go: SortExec.InitUnparallelModeForTest L1
    pub fn init_unparallel_mode_for_test(&mut self) {
        self.unparallel.idx = 0;
        self.unparallel.sort_partitions.clear();
        self.unparallel.multi_way_merge = None;
    }

    // go: SortExec.appendResultToChunkInParallelMode L2 (the rows arrive in chunks, see ResultSender [M-CH, M-ROW])
    async fn append_result_to_chunk_in_parallel_mode(
        &mut self,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        let result_channel = self
            .parallel
            .result_channel
            .as_mut()
            .expect("Open made the result channel");
        while !req.is_full() {
            let (mut chk, begin) = match self.parallel.received.take() {
                Some(received) => received,
                None => {
                    let Some(rows) = result_channel.recv().await else {
                        return Ok(());
                    };
                    if let Some(err) = rows.err {
                        return Err(err);
                    }
                    (rows.row.expect("a result without an error has rows"), 0)
                }
            };
            let wanted = req.required_rows() - req.num_rows();
            let end = chk.num_rows().min(begin + wanted);
            if begin == 0 && end == chk.num_rows() && req.num_rows() == 0 {
                req.swap_columns(&mut chk);
                continue;
            }
            req.append(&chk, begin, end);
            if end < chk.num_rows() {
                self.parallel.received = Some((chk, end));
            }
        }
        Ok(())
    }

    // go: SortExec.appendResultToChunkInUnparallelMode L2 (async so spilled disk reads offload via BlockingPool)
    async fn append_result_to_chunk_in_unparallel_mode(
        &mut self,
        ctx: &ExecCtx,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        let sort_partition_list_len = self.unparallel.sort_partitions.len();
        if sort_partition_list_len == 0 {
            return Ok(());
        }

        if sort_partition_list_len == 1 {
            self.one_partition_sorting(ctx, req).await?;
        } else {
            self.external_sorting(ctx, req).await?;
        }
        Ok(())
    }

    // go: SortExec.onePartitionSorting L2 (async disk chunk reload and skip offload via BlockingPool)
    async fn one_partition_sorting(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        let partition = &mut self.unparallel.sort_partitions[0];
        partition.check_error()?;
        partition.append_sorted_rows_async(ctx, req).await
    }

    /// Multi-way merge of spilled (and optional final in-memory) partitions in unparallel mode.
    // go: SortExec.externalSorting L2 (offloads disk-backed multi-way merge batches onto BlockingPool; shares SortPartitionCore with sort_partitions; marks interrupted if future is dropped mid-await)
    async fn external_sorting(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        // We only need to check error for the last partition as previous partitions
        // have been checked when we call `switchToNewSortPartition` function.
        if let Some(last) = self.unparallel.sort_partitions.last() {
            last.check_error()?;
        }

        if self.unparallel.multi_way_merge.is_none() {
            let source = SortPartitionSource {
                sort_partitions: self
                    .unparallel
                    .sort_partitions
                    .iter()
                    .map(SortPartition::shallow_clone)
                    .collect(),
            };
            let mut merger = new_multi_way_merger(source, self.sort_keys());
            self.interrupted = true;
            let (merger, init_res) = spawn_spill_blocking(ctx, move || {
                let r = merger.init();
                (merger, r)
            })
            .await?;
            self.interrupted = false;
            init_res?;
            self.unparallel.multi_way_merge = Some(merger);
        }

        let need = req.required_rows().saturating_sub(req.num_rows());
        if need == 0 {
            return Ok(());
        }

        let mut merger = self
            .unparallel
            .multi_way_merge
            .take()
            .expect("external_sorting initialized multi_way_merge");
        self.interrupted = true;
        let (merger, batch_res) = spawn_spill_blocking(ctx, move || {
            let mut rows = Vec::with_capacity(need);
            for _ in 0..need {
                match merger.next() {
                    Ok(Some(row)) => rows.push(row),
                    Ok(None) => break,
                    Err(err) => return (merger, Err(err)),
                }
            }
            (merger, Ok(rows))
        })
        .await?;
        self.unparallel.multi_way_merge = Some(merger);
        self.interrupted = false;
        for row in batch_res? {
            req.append_row(row.row());
        }
        Ok(())
    }

    // go: SortExec.fetchChunks L2 (adaptive <=max_chunk_size-rows inline fast path reusing Unparallel/SortPartition before promoting to parallel tasks; rs-native-opt, #658)
    async fn fetch_chunks(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.is_unparallel {
            return self.fetch_chunks_unparallel(ctx).await;
        }

        // Shell-level adaptive fast path (Rule 14: all sort/spill state stays in SortPartition):
        // probe chunks from the child until EOF or total buffered rows exceed `max_chunk_size`
        // before initializing parallel channels/workers. Inputs with total rows <= max_chunk_size
        // (including small multi-chunk outputs from partitioned HashAgg above small OLTP queries)
        // sort inline via the existing Unparallel SortPartition with zero Tokio task spawns or
        // channel wakeups, binding its spill action into the `SortSpillSlot` already registered
        // in `Open`. Larger inputs promote immediately to the full parallel pipeline with the
        // prefetched chunks fed into ChunkFetcher.
        let max_chunk_size = self.base.base.alloc.max_chunk_size() as usize;
        let mut prefetched: VecDeque<Chunk> = VecDeque::new();
        let mut total_rows: usize = 0;

        loop {
            ctx.checkpoint().await?;
            let mut chk = try_new_cache_chunk(self.base.base.meta.all_children()[0].as_ref());
            match tidb_base::panic_guard::catch_unwind_future(exec::next(
                ctx,
                self.base.base.meta.children(0).as_mut(),
                &mut chk,
            ))
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return Err(err),
                Err((payload, _bt)) => return Err(super::sort_util::get_recover_error(payload)),
            }
            let rows = chk.num_rows();
            if rows == 0 {
                break;
            }
            total_rows += rows;
            prefetched.push_back(chk);
            if total_rows > max_chunk_size {
                self.init_parallel_state(ctx);
                return self.fetch_chunks_parallel(ctx, prefetched);
            }
        }

        if prefetched.is_empty() {
            self.inline_fast_path = true;
            return Ok(());
        }

        // Total input rows <= max_chunk_size: sort inline reusing the existing Unparallel
        // SortPartition core.
        self.inline_fast_path = true;
        let fields: Vec<Arc<FieldType>> = ret_types(self).to_vec();
        let by_items_desc: Arc<[bool]> = self.by_items.iter().map(|b| b.desc).collect();
        self.switch_to_new_sort_partition(ctx, &fields, &by_items_desc, false)?;
        for chk in prefetched {
            self.store_chunk(ctx, chk, &fields, &by_items_desc).await?;
        }
        self.handle_current_partition_before_exit(ctx).await?;
        let cur = self
            .cur_partition
            .take()
            .expect("invalid memory address or nil pointer dereference");
        self.unparallel.sort_partitions.push(cur);
        Ok(())
    }

    // go: SortExec.switchToNewSortPartition L1
    fn switch_to_new_sort_partition(
        &mut self,
        ctx: &ExecCtx,
        fields: &[Arc<FieldType>],
        by_items_desc: &Arc<[bool]>,
        append_partition: bool,
    ) -> Result<(), Error> {
        if append_partition {
            // Put the full partition into list
            let full = self
                .cur_partition
                .take()
                .expect("invalid memory address or nil pointer dereference");
            self.unparallel.sort_partitions.push(full);
        }

        let cur = if append_partition {
            self.unparallel.sort_partitions.last()
        } else {
            self.cur_partition.as_ref()
        };
        if let Some(cur) = cur {
            cur.check_error()?;
        }

        let mut cur = new_sort_partition(
            fields.to_vec(),
            Arc::clone(by_items_desc),
            Arc::clone(&self.key_columns),
            Arc::clone(&self.key_cmp_funcs),
            self.spill_limit,
            self.file_name_prefix_for_test.clone(),
        );
        let mem_tracker = self
            .mem_tracker
            .as_ref()
            .expect("Open made the memory tracker");
        cur.get_mem_tracker().attach_to(mem_tracker)?;
        cur.get_mem_tracker().set_label(LabelForRowChunks)?;
        let action = cur.action_spill();
        self.unparallel.spill_action = Some(Arc::clone(&action));
        if self.enable_tmp_storage_on_oom {
            let disk_tracker = self
                .disk_tracker
                .as_ref()
                .expect("Open made the disk tracker");
            cur.get_disk_tracker().attach_to(disk_tracker)?;
            cur.get_disk_tracker().set_label(LabelForRowChunks)?;
            if let Some(slot) = &self.spill_slot {
                // Inline fast path: bind into the Open-time slot so fallback-chain order matches Go.
                slot.bind_partition(action);
            } else {
                let session_tracker = self
                    .session_mem_tracker
                    .clone()
                    .or_else(|| ctx.session_mem_tracker());
                if let Some(session_tracker) = session_tracker {
                    session_tracker.fallback_old_and_set_new_action(Some(action));
                }
            }
        }
        self.cur_partition = Some(cur);
        Ok(())
    }

    // go: SortExec.checkError L1
    fn check_error(&self) -> Result<(), Error> {
        for partition in &self.unparallel.sort_partitions {
            partition.check_error()?;
        }
        Ok(())
    }

    // go: SortExec.storeChunk L2 (async safepoint checks cur_partition.is_spill_needed() and offloads spill_to_disk via BlockingPool [M-ROW])
    async fn store_chunk(
        &mut self,
        ctx: &ExecCtx,
        chk: Chunk,
        fields: &[Arc<FieldType>],
        by_items_desc: &Arc<[bool]>,
    ) -> Result<(), Error> {
        self.cur_partition().check_error()?;

        let chk = Arc::new(chk);
        if !self.cur_partition_mut().add(&chk)? {
            self.switch_to_new_sort_partition(ctx, fields, by_items_desc, true)?;

            if !self.cur_partition_mut().add(&chk)? {
                return Err(err_fail_to_add_chunk());
            }
        }
        if self.cur_partition().is_spill_needed() {
            let detach = self.final_detach.clone();
            self.cur_partition_mut()
                .spill_to_disk_async(ctx, detach)
                .await?;
            self.cur_partition().finish_spill_action();
        }
        Ok(())
    }

    // glue: e.curPartition (a nil pointer dereference panics in Go)
    fn cur_partition(&self) -> &SortPartition {
        self.cur_partition
            .as_ref()
            .expect("invalid memory address or nil pointer dereference")
    }

    // glue: e.curPartition (a nil pointer dereference panics in Go)
    fn cur_partition_mut(&mut self) -> &mut SortPartition {
        self.cur_partition
            .as_mut()
            .expect("invalid memory address or nil pointer dereference")
    }

    // go: SortExec.handleCurrentPartitionBeforeExit L2 (drains pending write-phase spill or transitions final sorted in-memory partition to ReadOnly)
    async fn handle_current_partition_before_exit(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.check_error()?;

        if self.cur_partition().is_spill_needed() {
            let detach = self.final_detach.clone();
            self.cur_partition_mut()
                .spill_to_disk_async(ctx, detach)
                .await?;
            self.cur_partition().finish_spill_action();
            return Ok(());
        }

        self.cur_partition_mut().sort()?;
        if !self.cur_partition().is_spill_triggered() {
            let detach = self.final_detach.as_ref().map(Arc::downgrade);
            self.cur_partition()
                .mark_read_only(ctx.blocking_handle(), detach);
        }

        Ok(())
    }

    // go: SortExec.fetchChunksUnparallel L2 (failpoints unholdSyncLock, waitForSpill and SignalCheckpointForSort not ported: no failpoints [M-ROW])
    async fn fetch_chunks_unparallel(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let fields: Vec<Arc<FieldType>> = ret_types(self).to_vec();
        let by_items_desc: Arc<[bool]> = self.by_items.iter().map(|b| b.desc).collect();

        self.switch_to_new_sort_partition(ctx, &fields, &by_items_desc, false)?;

        loop {
            ctx.checkpoint().await?;
            let mut chk = try_new_cache_chunk(self.base.base.meta.all_children()[0].as_ref());
            exec::next(ctx, self.base.base.meta.children(0).as_mut(), &mut chk).await?;
            if chk.num_rows() == 0 {
                break;
            }

            self.store_chunk(ctx, chk, &fields, &by_items_desc).await?;
        }

        self.handle_current_partition_before_exit(ctx).await?;

        let cur = self
            .cur_partition
            .take()
            .expect("invalid memory address or nil pointer dereference");
        self.unparallel.sort_partitions.push(cur);
        Ok(())
    }

    /// Initializes channels, worker spill buffers, merger, and spill helper for parallel sort
    /// mode (deferred from `Open` until multi-chunk / near-spill promotion, `#658`).
    // glue: parallel state setup extracted from SortExec.Open for lazy promotion
    fn init_parallel_state(&mut self, ctx: &ExecCtx) {
        let concurrency = self.executor_concurrency.max(1) as usize;
        self.parallel = Parallel::default();
        self.parallel.workers = (0..concurrency).map(|_| None).collect();
        self.parallel.worker_buffers = (0..concurrency)
            .map(|_| Arc::new(parking_lot::Mutex::new(WorkerSpillBuffers::default())))
            .collect();
        let (chunk_channel_tx, chunk_channel) = mpsc::channel(concurrency);
        self.parallel.chunk_channel_tx = Some(chunk_channel_tx);
        self.parallel.chunk_channel = Some(Arc::new(tokio::sync::Mutex::new(chunk_channel)));
        self.parallel.fetcher_and_worker_syncer = Some(Arc::new(WaitGroup::default()));
        self.parallel.sorted_rows_iters = (0..self.parallel.workers.len())
            .map(|_| Arc::new(parking_lot::Mutex::new(new_sorted_rows_iter(Vec::new()))))
            .collect();
        let (result_channel_tx, result_channel) = mpsc::channel(ResultChannelCapacity);
        self.parallel.result_channel_tx = Some(result_channel_tx);
        self.parallel.result_channel = Some(result_channel);
        self.parallel.merger = Some(new_multi_way_merger(
            MemorySource {
                sorted_rows_iters: self.parallel.sorted_rows_iters.clone(),
            },
            self.sort_keys(),
        ));
        let finish_rx = FinishCh::from_sender(
            self.finish_ch
                .as_ref()
                .expect("Open made the finish channel"),
        );
        let spill_helper = Arc::new(new_parallel_sort_spill_helper(
            self.parallel.worker_buffers.clone(),
            Arc::clone(self.mem_tracker.as_ref().expect("Open made mem_tracker")),
            Arc::clone(self.disk_tracker.as_ref().expect("Open made disk_tracker")),
            ret_types(self).to_vec(),
            finish_rx,
            self.sort_keys(),
            self.file_name_prefix_for_test.clone(),
        ));
        let spill_action = new_parallel_sort_spill_disk_action(Arc::clone(&spill_helper));
        self.parallel.spill_helper = Some(spill_helper);
        self.parallel.spill_action = Some(Arc::clone(&spill_action));
        if self.enable_tmp_storage_on_oom {
            if let Some(slot) = &self.spill_slot {
                // Bind into the Open-time slot so Sort's fallback-chain order matches Go exactly.
                slot.bind_parallel(spill_action);
            } else {
                let session_tracker = self
                    .session_mem_tracker
                    .clone()
                    .or_else(|| ctx.session_mem_tracker());
                if let Some(session_tracker) = session_tracker {
                    session_tracker.fallback_old_and_set_new_action(Some(spill_action));
                }
            }
        }
    }

    /// Starts the workers, the chunk fetcher and the result generator.
    ///
    /// The tasks are kept for `Close`, which awaits them (Go's goroutines are not joined).
    /// The child moves into the fetcher until `Close` gets it back. The merger `Open` made
    /// gets the sort keys `Next` has just built: Go's merger calls the method value
    /// `e.lessRow`, which reads them when it compares.
    // go: SortExec.fetchChunksParallel L2 (tasks kept for Close and holding a share of the final detach; the child moves into the fetcher; the merger gets the sort keys built by Next, see the comment [M-GO, M-WG])
    fn fetch_chunks_parallel(
        &mut self,
        ctx: &ExecCtx,
        prefetched: VecDeque<Chunk>,
    ) -> Result<(), Error> {
        let spawner = match Spawner::new(ctx) {
            Ok(spawner) => spawner,
            Err(err) => {
                self.close_channels();
                return Err(err);
            }
        };
        // Wait for the finish of all workers
        let workers_waiter = Arc::new(WaitGroup::default());
        // Wait for the finish of chunk fetcher
        let fetcher_waiter = Arc::new(WaitGroup::default());

        let less_row = self.sort_keys();
        let finish_ch = FinishCh::from_sender(
            self.finish_ch
                .as_ref()
                .expect("Open made the finish channel"),
        );
        let mem_tracker = Arc::clone(
            self.mem_tracker
                .as_ref()
                .expect("Open made the memory tracker"),
        );
        let syncer = Arc::clone(
            self.parallel
                .fetcher_and_worker_syncer
                .as_ref()
                .expect("Open made the syncer"),
        );
        let spill_helper = Arc::clone(
            self.parallel
                .spill_helper
                .as_ref()
                .expect("Open made the spill helper"),
        );
        spill_helper.set_less_row_func(less_row.clone());
        let chunk_channel = Arc::clone(
            self.parallel
                .chunk_channel
                .as_ref()
                .expect("Open made the chunk channel"),
        );
        let result_channel = self
            .parallel
            .result_channel_tx
            .take()
            .expect("Open made the result channel");
        let chunk_channel_tx = self
            .parallel
            .chunk_channel_tx
            .take()
            .expect("Open made the chunk channel");
        let max_chunk_size = self.max_chunk_size() as usize;
        let share = self.final_detach.clone();

        for i in 0..self.parallel.workers.len() {
            let mut worker = new_parallel_sort_worker(
                i,
                less_row.clone(),
                Arc::clone(&chunk_channel),
                Arc::clone(&syncer),
                result_channel.clone(),
                finish_ch.clone(),
                Arc::clone(&mem_tracker),
                Arc::clone(&self.parallel.sorted_rows_iters[i]),
                max_chunk_size,
                Arc::clone(&spill_helper),
                Arc::clone(&self.parallel.worker_buffers[i]),
                ctx.clone(),
            );
            let worker = async move {
                worker.run().await;
                worker.exit();
                worker
            };
            let handle = spawner.run_in(
                &workers_waiter,
                "parallel sort worker",
                OwnedTask::new(worker, share.clone()),
            );
            self.parallel.tasks.workers.push(handle);
        }

        // Fetch chunks from child and put chunks into chunkChannel
        let mut children = self.base.base.meta.take_all_children();
        let child = children.remove(0);
        self.base.base.meta.set_all_children(children);
        let fetcher = ChunkFetcher {
            ctx: ctx.clone(),
            child,
            prefetched,
            chunk_channel: Some(chunk_channel_tx),
            fetcher_and_worker_syncer: syncer,
            result_channel: result_channel.clone(),
            finish_ch: finish_ch.clone(),
            mem_tracker,
            spill_helper: Arc::clone(&spill_helper),
            final_detach: share.as_ref().map(Arc::downgrade),
        };
        self.parallel.tasks.fetcher = Some(spawner.run_in(
            &fetcher_waiter,
            "parallel sort fetcher",
            OwnedTask::new(fetcher.run(), share.clone()),
        ));

        let mut merger = self.parallel.merger.take();
        if let Some(merger) = &mut merger {
            merger.multi_way_merge.less_row_function = less_row.clone();
        }
        let generator = ResultGenerator {
            ctx: ctx.clone(),
            less_row: self.sort_keys(),
            merger,
            sorted_rows_iters: self.parallel.sorted_rows_iters.clone(),
            result_channel: Some(result_channel),
            finish_ch,
            spill_helper,
            max_chunk_size,
            fields: ret_types(self).to_vec(),
            final_detach: share.as_ref().map(Arc::downgrade),
        };
        self.parallel.tasks.generator = Some(spawner.spawn(
            "parallel sort result generator",
            OwnedTask::new(
                generator.generate_result(vec![workers_waiter, fetcher_waiter]),
                share,
            ),
        ));
        Ok(())
    }

    // go: SortExec.initCompareFuncs L2 (failpoint ParallelSortRandomFail not ported: no failpoints)
    pub(crate) fn init_compare_funcs(&mut self, ctx: &dyn EvalContext) -> Result<(), Error> {
        let mut key_cmp_funcs = Vec::with_capacity(self.by_items.len());
        for by_item in &self.by_items {
            let key_type = by_item.expr.get_type(ctx);
            match get_compare_func(&key_type) {
                Some(f) => key_cmp_funcs.push(f),
                None => {
                    return Err(Error::plain(format!(
                        "Sort executor not supports type {}",
                        type_str(key_type.get_type())
                    )));
                }
            }
        }
        self.key_cmp_funcs = Arc::from(key_cmp_funcs);
        Ok(())
    }

    // go: SortExec.buildKeyColumns L1 [M-IFACE]
    pub(crate) fn build_key_columns(&mut self) -> Result<(), Error> {
        let mut key_columns = Vec::with_capacity(self.by_items.len());
        for by in &self.by_items {
            match by.expr.as_ref() {
                Expr::Column(col) => key_columns.push(col.index as usize),
                Expr::Constant(_) => {
                    // Ignore constant as constant can not affect the sorted result
                }
                _ => {
                    return Err(tidb_base::errors::new_no_stack_error(
                        "Get unexpected expression",
                    ));
                }
            }
        }
        self.key_columns = Arc::from(key_columns);
        Ok(())
    }

    /// `IsSpillTriggeredInOnePartitionForTest`.
    // go: SortExec.IsSpillTriggeredInOnePartitionForTest L1
    pub fn is_spill_triggered_in_one_partition_for_test(&self, idx: usize) -> bool {
        self.unparallel.sort_partitions[idx].is_spill_triggered()
    }

    /// `GetRowNumInOnePartitionDiskForTest`.
    // go: SortExec.GetRowNumInOnePartitionDiskForTest L1
    pub fn get_row_num_in_one_partition_disk_for_test(&self, idx: usize) -> i64 {
        self.unparallel.sort_partitions[idx].num_row_in_disk_for_test()
    }

    /// `GetRowNumInOnePartitionMemoryForTest`.
    // go: SortExec.GetRowNumInOnePartitionMemoryForTest L1
    pub fn get_row_num_in_one_partition_memory_for_test(&self, idx: usize) -> i64 {
        self.unparallel.sort_partitions[idx].num_row_in_memory_for_test()
    }

    /// `GetSortPartitionListLenForTest`.
    // go: SortExec.GetSortPartitionListLenForTest L1
    pub fn get_sort_partition_list_len_for_test(&self) -> usize {
        self.unparallel.sort_partitions.len()
    }

    /// IsSpillTriggeredInParallelSortForTest tells if spill is triggered in parallel sort.
    // go: SortExec.IsSpillTriggeredInParallelSortForTest L1
    pub fn is_spill_triggered_in_parallel_sort_for_test(&self) -> bool {
        if let Some(spill_helper) = self.parallel.spill_helper.as_ref() {
            spill_helper.is_spill_triggered()
        } else {
            self.unparallel
                .sort_partitions
                .iter()
                .any(SortPartition::is_spill_triggered)
        }
    }

    /// GetSpilledRowNumInParallelSortForTest tells if spill is triggered in parallel sort.
    // go: SortExec.GetSpilledRowNumInParallelSortForTest L1
    pub fn get_spilled_row_num_in_parallel_sort_for_test(&self) -> i64 {
        let mut total_spilled_rows = 0;
        if let Some(spill_helper) = self.parallel.spill_helper.as_ref() {
            for disk in spill_helper.sorted_rows_in_disk() {
                total_spilled_rows += disk.num_rows();
            }
        } else {
            for p in &self.unparallel.sort_partitions {
                total_spilled_rows += p.num_row_in_disk_for_test();
            }
        }
        total_spilled_rows
    }

    /// Tests: whether this run took the `<= 1 chunk` inline fast path instead of spawning
    /// parallel sort tasks (`#658`).
    #[cfg(test)]
    pub(crate) fn used_inline_fast_path_for_test(&self) -> bool {
        self.inline_fast_path
    }

    /// GetSortMetaForTest returns some sort meta, it's only used in test.
    // go: SortExec.GetSortMetaForTest L1
    pub fn get_sort_meta_for_test(&self) -> (Arc<[usize]>, Arc<[CompareFunc]>, Vec<bool>) {
        let key_columns = Arc::clone(&self.key_columns);
        let key_cmp_funcs = Arc::clone(&self.key_cmp_funcs);
        let by_items_desc = self.by_items.iter().map(|b| b.desc).collect();
        (key_columns, key_cmp_funcs, by_items_desc)
    }

    /// Puts the child back after the fetcher task handed it back (see `fetchChunksParallel`).
    // glue: M-GO (the child returns from the task that read it)
    fn put_child_back(&mut self, child: Box<dyn Executor>) {
        let mut children = self.base.base.meta.take_all_children();
        children.insert(0, child);
        self.base.base.meta.set_all_children(children);
    }

    /// The session's expression context (Go's `e.Ctx().GetExprCtx()`).
    // glue: e.Ctx().GetExprCtx()
    pub fn expr_ctx(&self) -> &ExprContextRef {
        &self.expr_ctx
    }

    /// The memory tracker of the executor (`e.memTracker`), for tests.
    // glue: accessor
    pub fn mem_tracker(&self) -> Option<&Arc<Tracker>> {
        self.mem_tracker.as_ref()
    }
}

#[async_trait]
impl Executor for SortExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*sortexec.SortExec"
    }

    // glue: M-SELF (Go struct embedding)
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }
    // glue: M-SELF (Go struct embedding)
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Open implements the Executor Open interface.
    // go: SortExec.Open L2 (session values from build + live ctx.session_mem_tracker() wiring; resets & re-attaches trackers on reopen; iterators made before merger)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        // Reopen without prior Close: retire prior spill actions and release stale partition/detach state.
        if let Some(slot) = self.spill_slot.take() {
            slot.set_finished();
        }
        if let Some(action) = self.unparallel.spill_action.take() {
            action.set_finished();
        }
        if let Some(action) = self.parallel.spill_action.take() {
            action.set_finished();
        }
        self.unparallel.multi_way_merge = None;
        if let Some(mut cur) = self.cur_partition.take() {
            let _ = cur.close();
            cur.wait_for_background_spill().await;
        }
        for partition in &mut self.unparallel.sort_partitions {
            let _ = partition.close();
            partition.wait_for_background_spill().await;
        }
        self.unparallel.sort_partitions.clear();
        if let Some(old_detach) = self.final_detach.take() {
            let _ = old_detach.zero_and_detach();
        }

        self.fetched = false;
        self.interrupted = false;
        self.enable_tmp_storage_on_oom = EnableTmpStorageOnOOM.load(Ordering::SeqCst);
        let (finish_ch, _) = new_finish_ch();
        self.finish_ch = Some(finish_ch);

        // Create or reset & re-attach trackers (handles reopen after Close's FinalDetach).
        let mem_tracker = match &self.mem_tracker {
            Some(mt) => {
                mt.reset()?;
                Arc::clone(mt)
            }
            None => {
                let mt = new_tracker(self.base.base.meta.id(), -1);
                self.mem_tracker = Some(Arc::clone(&mt));
                mt
            }
        };
        if let Some(stmt_tracker) = &ctx.stmt.mem_tracker {
            mem_tracker.attach_to(stmt_tracker)?;
        }

        let bytes_limit = self
            .session_mem_tracker
            .as_ref()
            .map(|t| t.get_bytes_limit())
            .or_else(|| ctx.session_mem_tracker().map(|t| t.get_bytes_limit()))
            .filter(|&l| l > 0)
            .unwrap_or(self.session_mem_bytes_limit);
        self.spill_limit = bytes_limit / 10;

        let disk_tracker = match &self.disk_tracker {
            Some(dt) => {
                dt.reset()?;
                Arc::clone(dt)
            }
            None => {
                let dt = new_tracker(self.base.base.meta.id(), -1);
                self.disk_tracker = Some(Arc::clone(&dt));
                dt
            }
        };
        if let Some(stmt_tracker) = &ctx.stmt.disk_tracker {
            disk_tracker.attach_to(stmt_tracker)?;
        }

        // The guard of this run (`Close` runs and drops the guard of the run before).
        self.final_detach = Some(self.new_final_detach());

        self.inline_fast_path = false;
        self.is_unparallel = self.unparallel_for_test;
        self.unparallel.idx = 0;
        self.unparallel.sort_partitions.clear();
        self.unparallel.multi_way_merge = None;
        self.parallel = Parallel::default();

        // Register Sort's spill-action slot in Open BEFORE opening children (Go sort.go:181-183)
        // so `reArrangeFallback` keeps equal-priority child spill actions (e.g. HashJoin) ahead of
        // Sort, while keeping channels/workers/spill-helper deferred until `next()` (`#658`).
        if !self.is_unparallel && self.enable_tmp_storage_on_oom {
            let session_tracker = self
                .session_mem_tracker
                .clone()
                .or_else(|| ctx.session_mem_tracker());
            if let Some(session_tracker) = session_tracker {
                let slot = SortSpillSlot::new();
                let slot_action: tidb_memory::action::ActionRef =
                    Arc::clone(&slot) as tidb_memory::action::ActionRef;
                session_tracker.fallback_old_and_set_new_action(Some(slot_action));
                self.spill_slot = Some(slot);
            }
        }

        exec::open(ctx, self.base.base.meta.children(0).as_mut()).await
    }

    /// Next implements the Executor Next interface. See Go's comment for the steps of the
    /// unparallel and the parallel modes.
    // go: SortExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if self.interrupted {
            return Err(tidb_base::errors::new(
                "SortExec.Next called after interrupted spill or external sort",
            ));
        }
        if !self.fetched {
            self.fetched = true;
            let eval_ctx = self.expr_ctx.get_eval_ctx();
            if let Err(err) = self.init_compare_funcs(eval_ctx.as_ref()) {
                self.close_channels();
                return Err(err);
            }

            if let Err(err) = self.build_key_columns() {
                self.close_channels();
                return Err(err);
            }
            self.interrupted = true;
            let fetch_res = self.fetch_chunks(ctx).await;
            self.interrupted = false;
            fetch_res?;
        }

        req.reset();
        if self.is_unparallel || self.inline_fast_path {
            return self
                .append_result_to_chunk_in_unparallel_mode(ctx, req)
                .await;
        }
        self.append_result_to_chunk_in_parallel_mode(req).await
    }

    /// Close implements the Executor Close interface.
    ///
    /// The parallel branch follows Go's order (close `finishCh`, drain the chunk channel, drain
    /// the result channel until the generator closes it, reset the workers, close the spill
    /// helper), with one step Go does not have: after the result channel is drained, every
    /// task is awaited, and the fetcher hands the child back, before the child is closed
    /// (N3 3.5). All cleanup steps run to completion even if an earlier step returns an error;
    /// the first error encountered is returned at the end.
    // go: SortExec.Close L2 (the tasks are awaited and the child taken back from the fetcher; records first error and completes all remaining cleanup [M-CH, M-WG])
    async fn close(&mut self) -> Result<(), Error> {
        let mut first_err: Option<Error> = None;
        let record_err = |first: &mut Option<Error>, res: Result<(), Error>| {
            if let Err(err) = res {
                first.get_or_insert(err);
            }
        };

        // TopN not initializes `e.finishCh` but it will call the Close function
        if let Some(finish_ch) = &self.finish_ch {
            finish_ch.send_replace(true);
        }
        if let Some(slot) = self.spill_slot.take() {
            slot.set_finished();
        }
        if let Some(spill_action) = &self.unparallel.spill_action {
            spill_action.set_finished();
        }
        if let Some(spill_action) = &self.parallel.spill_action {
            spill_action.set_finished();
        }

        if self.is_unparallel || self.inline_fast_path {
            self.unparallel.multi_way_merge = None;
            if let Some(mut cur) = self.cur_partition.take() {
                record_err(&mut first_err, cur.close());
                cur.wait_for_background_spill().await;
            }
            for partition in &mut self.unparallel.sort_partitions {
                record_err(&mut first_err, partition.close());
                partition.wait_for_background_spill().await;
            }
        } else if self.finish_ch.is_some() {
            if !self.fetched {
                self.fetched = true;
                self.close_channels();
            } else if let Some(chunk_channel) = &self.parallel.chunk_channel {
                let syncer = self
                    .parallel
                    .fetcher_and_worker_syncer
                    .as_ref()
                    .expect("Open made the syncer");
                let mut chunk_channel = chunk_channel.lock().await;
                while chunk_channel.recv().await.is_some() {
                    syncer.done();
                }
            }

            // Ensure that `generateResult()` has exited,
            // or data race may happen as `generateResult()`
            // will use `e.Parallel.workers` and `e.Parallel.merger`.
            if let Some(result_channel) = &mut self.parallel.result_channel {
                while result_channel.recv().await.is_some() {}
            }
            if let Some(err) = self.join_parallel_tasks().await {
                first_err.get_or_insert(err);
            }
            for worker in self.parallel.workers.iter_mut().flatten() {
                record_err(&mut first_err, worker.reset());
            }
            self.parallel.merger = None;
            if let Some(spill_action) = self.parallel.spill_action.take() {
                spill_action.set_finished();
            }
            if let Some(spill_helper) = &self.parallel.spill_helper {
                spill_helper.close();
            }
        }

        // Every task has been joined: the executor is the last owner of the trackers, so the
        // final zero-and-detach runs here. A failure keeps the guard, so that its last owner
        // tries again.
        let final_detach = self
            .final_detach
            .take()
            .unwrap_or_else(|| self.new_final_detach());
        if let Err(err) = final_detach.zero_and_detach() {
            self.final_detach = Some(final_detach);
            first_err.get_or_insert(err);
        } else {
            drop(final_detach);
        }

        // A task that did not complete (join_err) may have taken the child with it; the
        // child is closed when it is back, and any earlier error comes first.
        if self.base.base.meta.children_len() > 0 {
            record_err(
                &mut first_err,
                exec::close(self.base.base.meta.children(0).as_mut()).await,
            );
        }

        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

/// Aborts in-flight parallel tasks when `SortExec` is dropped without `close` (e.g. a
/// statement future cancelled mid-`.await`). `abort()` does not wait for a task to end (one in
/// the middle of a poll on another thread runs on until its next `.await`, and an aborted
/// task's future is dropped later on the runtime), so the trackers are not zeroed and
/// detached here: the executor's share of the [`FinalDetach`] (its last field) goes after the
/// rest of its fields, and the last of the executor and its tasks to go runs it, without
/// resetting `SqlKiller`. Go has no such path (a goroutine is never dropped).
impl Drop for SortExec {
    // glue: N3 §3.1/§3.5 & A1 (drop-safety guard; the tracker detach is left to the last owner)
    fn drop(&mut self) {
        if let Some(finish_ch) = &self.finish_ch {
            finish_ch.send_replace(true);
        }
        if let Some(slot) = self.spill_slot.take() {
            slot.set_finished();
        }
        if let Some(spill_action) = &self.unparallel.spill_action {
            spill_action.set_finished();
        }
        if let Some(spill_action) = &self.parallel.spill_action {
            spill_action.set_finished();
        }
        self.parallel.tasks.abort_all();
        self.unparallel.multi_way_merge = None;
        for partition in &mut self.unparallel.sort_partitions {
            let _ = partition.close();
        }
        self.unparallel.sort_partitions.clear();
        if let Some(mut cur) = self.cur_partition.take() {
            let _ = cur.close();
        }
        if let Some(spill_helper) = self.parallel.spill_helper.take() {
            spill_helper.close();
        }
        self.parallel.workers.clear();
        self.parallel.worker_buffers.clear();
        self.parallel.sorted_rows_iters.clear();
        self.parallel.merger = None;
        self.parallel.chunk_channel = None;
        self.parallel.chunk_channel_tx = None;
        self.parallel.result_channel = None;
        self.parallel.received = None;
        self.parallel.result_channel_tx = None;
        // After `Close`, or without `Open` (the trackers of a top-n, which does not run the
        // sort's `Open`), the trackers are zeroed and detached once more, by a guard of its
        // own; no task exists then.
        if self.final_detach.is_none() {
            self.final_detach = Some(self.new_final_detach());
        }
    }
}

impl SortExec {
    /// The guard of the final zero-and-detach of the executor's trackers (the memory
    /// tracker, then the disk tracker).
    // glue: constructor of the executor's FinalDetach (M-DEFER, A1)
    fn new_final_detach(&self) -> Arc<FinalDetach> {
        let trackers = [&self.mem_tracker, &self.disk_tracker]
            .into_iter()
            .flatten()
            .map(Arc::clone)
            .collect();
        let final_detach = FinalDetach::new(trackers, None);
        #[cfg(test)]
        let final_detach = final_detach.notifying(self.last_owner_gone_tx.lock().take());
        Arc::new(final_detach)
    }
}

impl SortExec {
    /// Awaits the tasks of the parallel sort (they have ended or are ending once the result
    /// channel is closed), puts the workers back for `reset` and the child back for `Close`.
    /// A task that did not complete (the runtime shut down) is an error, returned after the
    /// other steps of `Close`.
    // glue: N3 3.5 (Close joins the tasks)
    async fn join_parallel_tasks(&mut self) -> Option<Error> {
        let mut first_err = None;
        let tasks = &mut self.parallel.tasks;
        let fetcher = tasks.fetcher.take();
        let workers = std::mem::take(&mut tasks.workers);
        let generator = tasks.generator.take();
        // The executor keeps its own share while it takes the values back.
        if let Some(h) = generator
            && let Err(e) = h.await
        {
            first_err.get_or_insert(join_error(e));
        }
        if let Some(h) = fetcher {
            match h.await.map(Owned::into_value) {
                Ok(child) => self.put_child_back(child),
                Err(e) => {
                    first_err.get_or_insert(join_error(e));
                }
            }
        }
        for (i, h) in workers.into_iter().enumerate() {
            match h.await.map(Owned::into_value) {
                Ok(worker) => self.parallel.workers[i] = Some(worker),
                Err(e) => {
                    first_err.get_or_insert(join_error(e));
                }
            }
        }
        first_err
    }
}

#[cfg(test)]
impl SortExec {
    /// The parallel sort's tasks not yet awaited, the counter of the chunks sent and not yet
    /// processed, and the largest strong count of a worker's sorted rows (1 once every task
    /// and worker has let go of them).
    // glue: test accessor
    pub(crate) fn parallel_state_for_test(&self) -> (usize, i64, usize) {
        let t = &self.parallel.tasks;
        let tasks =
            t.workers.len() + usize::from(t.fetcher.is_some()) + usize::from(t.generator.is_some());
        let syncer = self
            .parallel
            .fetcher_and_worker_syncer
            .as_ref()
            .map_or(0, |s| s.count());
        let iters = self
            .parallel
            .sorted_rows_iters
            .iter()
            .map(Arc::strong_count)
            .max()
            .unwrap_or(1);
        (tasks, syncer, iters)
    }

    /// The shares of the guard of the final zero-and-detach (0 before `Open` and after
    /// `Close`): the executor's, and one for each task that holds it.
    // glue: test accessor
    pub(crate) fn final_detach_shares_for_test(&self) -> usize {
        self.final_detach.as_ref().map_or(0, Arc::strong_count)
    }

    /// A receiver that completes once the final zero-and-detach of the next guard (made by
    /// `Open`, or by the drop) has run and its last owner (the executor, or the last task of
    /// the parallel sort once its future has been dropped) is gone.
    // glue: test hook of FinalDetach
    pub(crate) fn last_owner_gone(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self.last_owner_gone_tx.lock() = Some(tx);
        rx
    }
}

/// The error of a task that did not complete.
// glue: tokio JoinError as an error
fn join_error(e: tokio::task::JoinError) -> Error {
    Error::plain(format!("a task of the parallel sort did not complete: {e}"))
}

/// Where the tasks of the parallel sort are spawned (mapping rule M-GO): the `ExecPool` of
/// the execution context, or the current tokio runtime when the context has none.
pub(super) struct Spawner {
    pool: Option<tidb_runtime::pool::ExecPool>,
    handle: Option<tokio::runtime::Handle>,
}

impl Spawner {
    /// Fails outside a tokio runtime when the context has no pool (Go can always start a
    /// goroutine; nothing is spawned then).
    // glue: M-GO
    pub(super) fn new(ctx: &ExecCtx) -> Result<Spawner, Error> {
        if let Some(pool) = &ctx.pool {
            return Ok(Spawner {
                pool: Some(pool.clone()),
                handle: None,
            });
        }
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => Ok(Spawner {
                pool: None,
                handle: Some(handle),
            }),
            Err(_) => Err(Error::plain(
                "the parallel sort needs a tokio runtime to run its tasks",
            )),
        }
    }

    /// `go f()`.
    // glue: go f() on the N3 ExecPool (M-GO)
    fn spawn<T: Send + 'static>(
        &self,
        name: &'static str,
        fut: impl Future<Output = T> + Send + 'static,
    ) -> JoinHandle<T> {
        match (&self.pool, &self.handle) {
            (Some(pool), _) => pool.spawn(name, fut),
            (None, Some(handle)) => handle.spawn(fut),
            (None, None) => unreachable!("a spawner has a pool or a runtime"),
        }
    }

    /// `util.WaitGroupWrapper.Run`: `wg` counts the task until it ends (also when it panics
    /// or is cancelled).
    // glue: util.WaitGroupWrapper.Run as a task (M-GO, M-WG)
    pub(super) fn run_in<T: Send + 'static>(
        &self,
        wg: &Arc<WaitGroup>,
        name: &'static str,
        fut: impl Future<Output = T> + Send + 'static,
    ) -> JoinHandle<T> {
        wg.add(1);
        let done = DoneGuard(Arc::clone(wg));
        self.spawn(name, async move {
            let _done = done;
            fut.await
        })
    }
}

/// `select { case <-finishCh: return; case ch <- row: }`: false when `finishCh` is closed
/// first, or when the receiver is gone (the executor was dropped, which aborts this task
/// too).
// glue: select on finishCh and a send to the result channel (M-CH)
async fn send_or_finish(finish_ch: &mut FinishCh, ch: &ResultSender, rows: Chunk) -> bool {
    let rows = RowWithError {
        row: Some(rows),
        err: None,
    };
    tokio::select! {
        _ = finish_ch.closed() => false,
        sent = ch.send(rows) => sent.is_ok(),
    }
}

/// An empty chunk for the sorted rows of one send.
// glue: the unit of the result channel (see ResultSender)
fn new_result_chunk(fields: &[Arc<FieldType>], rows: usize) -> Chunk {
    let fields: Vec<&FieldType> = fields.iter().map(|f| f.as_ref()).collect();
    tidb_chunk::chunk::new(&fields, rows, rows)
}

/// A result chunk is sent before it has `max_chunk_size` rows once its rows take this many
/// bytes. The chunks between the generator and the reader hold copies that no memory tracker
/// counts, so wide rows must not pile up there.
// glue: the unit of the result channel (see ResultSender)
const ResultChunkBytes: usize = 1 << 20;

/// Whether the rows of `rows` take [`ResultChunkBytes`]. Asked after each row: that is little next
/// to copying the row, which goes through the same columns.
// glue: the unit of the result channel (see ResultSender)
fn result_chunk_is_large(rows: &Chunk) -> bool {
    let bytes = (0..rows.num_cols())
        .map(|i| rows.column(i).data_bytes().len())
        .sum::<usize>();
    bytes >= ResultChunkBytes
}

/// The state of the chunk fetcher's task (Go's goroutine reads `e.Children(0)` and
/// `e.Parallel`): it owns the child while it runs and hands it back when it ends.
struct ChunkFetcher {
    ctx: ExecCtx,
    child: Box<dyn Executor>,
    /// Chunks already pulled from `child` during the adaptive inline-vs-parallel probe (`#658`),
    /// fed through the exact same memory-accounting and spill loop before pulling further chunks.
    prefetched: VecDeque<Chunk>,
    /// `None` once closed.
    chunk_channel: Option<mpsc::Sender<ChunkWithMemoryUsage>>,
    fetcher_and_worker_syncer: Arc<WaitGroup>,
    result_channel: ResultSender,
    finish_ch: FinishCh,
    mem_tracker: Arc<Tracker>,
    spill_helper: Arc<ParallelSortSpillHelper>,
    final_detach: Option<Weak<FinalDetach>>,
}

impl ChunkFetcher {
    /// Fetch chunks from child and put chunks into chunkChannel.
    ///
    /// Go's deferred function runs after the loop: a panic of the task (or the error of a
    /// memory quota, which Go panics with) is sent, then the fetcher waits for the workers,
    /// spills what remains if needed and closes the chunk channel. The child is returned.
    // go: SortExec.fetchChunksFromChild L2 (a method of the fetcher task's state, which returns the child; failpoint SignalCheckpointForSort not ported: no failpoints [M-PANIC, M-CH])
    async fn run(mut self) -> Box<dyn Executor> {
        let ret = tidb_base::panic_guard::catch_unwind_future(self.fetch_loop()).await;
        let (r, aborted) = match ret {
            Ok(Ok(aborted)) => (None, aborted),
            Ok(Err(err)) => (Some((Box::new(err) as Box<dyn Any + Send>, None)), true),
            Err((payload, bt)) => (Some((payload, bt)), true),
        };
        if let Some((r, bt)) = r {
            process_panic_and_log(&self.result_channel, r, bt).await;
        }

        self.fetcher_and_worker_syncer.wait().await;
        if !aborted
            && !self.finish_ch.is_closed()
            && let Err(err) = self.spill_remaining_rows_when_needed().await
        {
            let _ = self
                .result_channel
                .send(RowWithError {
                    row: None,
                    err: Some(err),
                })
                .await;
        }

        // We must place it after the spill as workers will process its received
        // chunks after channel is closed and this will cause data race.
        self.chunk_channel = None;
        self.child
    }

    /// The loop of `fetchChunksFromChild`. Returns `Ok(true)` if an error was already sent to
    /// `result_channel` (so trailing spill is skipped), `Ok(false)` on normal EOF/finish, or
    /// `Err` for the error Go panics with (a memory quota exceeded while consuming).
    // glue: the body of fetchChunksFromChild under its deferred recover (M-PANIC)
    async fn fetch_loop(&mut self) -> Result<bool, Error> {
        loop {
            // D01.10 §3.4(4): park if a spill is active and execute any pending spill before
            // fetching another chunk from child.
            if self.spill_helper.is_in_spilling()
                && !self
                    .spill_helper
                    .wait_for_spill_done(&mut self.finish_ch)
                    .await
            {
                return Ok(false);
            }
            if let Err(err) = self.check_spill_and_execute().await {
                let _ = self
                    .result_channel
                    .send(RowWithError {
                        row: None,
                        err: Some(err),
                    })
                    .await;
                return Ok(true);
            }

            let chk = if let Some(prefetched) = self.prefetched.pop_front() {
                prefetched
            } else {
                let mut chk = try_new_cache_chunk(self.child.as_ref());
                if let Err(err) = exec::next(&self.ctx, self.child.as_mut(), &mut chk).await {
                    let _ = self
                        .result_channel
                        .send(RowWithError {
                            row: None,
                            err: Some(err),
                        })
                        .await;
                    return Ok(true);
                }
                chk
            };

            let row_count = chk.num_rows();
            if row_count == 0 {
                break;
            }

            let memory_usage = chk.memory_usage() + RowSize * row_count as i64;
            let chk_with_memory_usage = ChunkWithMemoryUsage {
                chk: Arc::new(chk),
                memory_usage,
            };

            self.mem_tracker
                .consume(chk_with_memory_usage.memory_usage)?;

            self.fetcher_and_worker_syncer.add(1);

            let chunk_channel = self
                .chunk_channel
                .as_ref()
                .expect("the chunk channel is open while the fetcher runs");
            tokio::select! {
                _ = self.finish_ch.closed() => {
                    self.fetcher_and_worker_syncer.done();
                    return Ok(false);
                }
                sent = chunk_channel.send(chk_with_memory_usage) => {
                    if sent.is_err() {
                        // glue: every receiver is gone (the executor was dropped, which
                        // aborts this task too): nothing will process the chunk.
                        self.fetcher_and_worker_syncer.done();
                        return Ok(false);
                    }
                }
            }

            if let Err(err) = self.check_spill_and_execute().await {
                let _ = self
                    .result_channel
                    .send(RowWithError {
                        row: None,
                        err: Some(err),
                    })
                    .await;
                return Ok(true);
            }
            inject_parallel_sort_random_fail(3);
        }
        Ok(false)
    }

    // go: SortExec.spillRemainingRowsWhenNeeded L2 (async BlockingPool offload for spill_helper.spill)
    async fn spill_remaining_rows_when_needed(&mut self) -> Result<(), Error> {
        if self.spill_helper.is_spill_triggered() {
            return self
                .spill_helper
                .spill_async(
                    &self.ctx,
                    self.final_detach.as_ref().and_then(Weak::upgrade),
                )
                .await;
        }
        Ok(())
    }

    // go: SortExec.checkSpillAndExecute L2 (async BlockingPool offload for spill_helper.spill [M-WG])
    async fn check_spill_and_execute(&mut self) -> Result<(), Error> {
        if self.spill_helper.is_spill_needed() {
            // Wait for the stop of all workers
            self.fetcher_and_worker_syncer.wait().await;
            return self
                .spill_helper
                .spill_async(
                    &self.ctx,
                    self.final_detach.as_ref().and_then(Weak::upgrade),
                )
                .await;
        }
        Ok(())
    }
}

/// The state of the result generator's task (Go's goroutine reads `e.Parallel` and
/// `e.finishCh`).
struct ResultGenerator {
    ctx: ExecCtx,
    merger: Option<MultiWayMerger<MemorySource>>,
    sorted_rows_iters: Vec<SharedSortedRowsIter>,
    /// `None` once closed.
    result_channel: Option<ResultSender>,
    finish_ch: FinishCh,
    spill_helper: Arc<ParallelSortSpillHelper>,
    max_chunk_size: usize,
    /// The types of the sorted rows' columns.
    fields: Vec<Arc<FieldType>>,
    /// `e.lessRow` (the merge of spilled rows reads it).
    less_row: SortKeys,
    final_detach: Option<Weak<FinalDetach>>,
}

impl ResultGenerator {
    // glue: e.Parallel.resultChannel while the generator runs
    fn result_channel(&self) -> &ResultSender {
        self.result_channel
            .as_ref()
            .expect("the result channel is open while the generator runs")
    }

    /// Sends an error to the result channel and waits for room, as Go's send does.
    // glue: e.Parallel.resultChannel <- rowWithError{err: err}
    async fn send_error(&self, err: Error) {
        let _ = self
            .result_channel()
            .send(RowWithError {
                row: None,
                err: Some(err),
            })
            .await;
    }

    /// Waits for the workers and the fetcher, then sends the sorted rows. Go's deferred
    /// function resets the iterators, drops the merger and closes the result channel (here
    /// by dropping its last sender).
    // go: SortExec.generateResult L2 (a method of the generator task's state; the channel closes with its last sender [M-WG, M-PANIC, M-CH])
    async fn generate_result(mut self, wait_groups: Vec<Arc<WaitGroup>>) {
        for wait_group in &wait_groups {
            wait_group.wait().await;
        }

        let ret = tidb_base::panic_guard::catch_unwind_future(self.generate_result_body()).await;
        if let Err((r, bt)) = ret {
            process_panic_and_log(self.result_channel(), r, bt).await;
        }

        for iter in &self.sorted_rows_iters {
            iter.lock().reset(Vec::new());
        }
        self.merger = None;
        self.result_channel = None;
    }

    // glue: the body of generateResult under its deferred recover (M-PANIC)
    async fn generate_result_body(&mut self) {
        if !self.spill_helper.is_spill_triggered() {
            let spill_triggered = match self.generate_result_from_memory().await {
                Ok(t) => t,
                Err(err) => {
                    self.send_error(err).await;
                    return;
                }
            };

            if !spill_triggered {
                return;
            }

            if let Err(err) = self.spill_sorted_rows_in_memory().await {
                self.send_error(err).await;
                return;
            }
        }

        if let Err(err) = self.generate_result_from_disk().await {
            self.send_error(err).await;
        }
    }

    /// We call this function to generate result when sorted rows are in memory. Return true
    /// when spill is triggered.
    // go: SortExec.generateResultFromMemory L2 (a method of the generator task's state; awaits inSpilling if active; a time-sliced checkpoint every 100 merged rows [M-CH])
    async fn generate_result_from_memory(&mut self) -> Result<bool, Error> {
        if self.spill_helper.is_in_spilling()
            && !self
                .spill_helper
                .wait_for_spill_done(&mut self.finish_ch)
                .await
        {
            return Ok(false);
        }
        let Some(merger) = &mut self.merger else {
            // Sort has been closed
            return Ok(false);
        };
        merger.init()?;

        let max_chunk_size = self.max_chunk_size;
        let idx: i64 = 0;
        let result_channel = self
            .result_channel
            .as_ref()
            .expect("the result channel is open while the generator runs");
        let mut stride = CheckpointStride::new(MERGE_CHECKPOINT_STRIDE);
        loop {
            let mut rows = new_result_chunk(&self.fields, max_chunk_size);
            for _ in 0..max_chunk_size {
                // glue: N3-A1 §3.1 item 5 (a time slice + kill check via ExecCtx CheckpointHook)
                stride.checkpoint(&self.ctx).await?;
                // It's impossible to return error here as rows are in memory
                let row = merger.next().unwrap_or_default();
                let Some(row) = row else {
                    break;
                };
                rows.append_row(row.row());
                if result_chunk_is_large(&rows) {
                    break;
                }
            }

            if rows.num_rows() == 0
                || !send_or_finish(&mut self.finish_ch, result_channel, rows).await
            {
                return Ok(false);
            }

            inject_parallel_sort_random_fail(3);

            if idx % 1000 == 0 && self.spill_helper.is_spill_needed() {
                return Ok(true);
            }
        }
    }

    /// We call this function when sorted rows are in disk.
    // go: SortExec.generateResultFromDisk L2 (a method of the generator task's state; disk chunk reads offloaded via BlockingPool [M-CH, M-ROW])
    async fn generate_result_from_disk(&mut self) -> Result<(), Error> {
        let sorted_rows_in_disk = self.spill_helper.sorted_rows_in_disk();
        let in_disk_num = sorted_rows_in_disk.len();
        if in_disk_num == 0 {
            return Ok(());
        }

        // Spill is triggered only once
        if in_disk_num == 1 {
            let in_disk = Arc::clone(&sorted_rows_in_disk[0]);
            let chunk_num = in_disk.num_chunks();
            for i in 0..chunk_num {
                self.ctx.checkpoint().await?;
                let disk_ref = Arc::clone(&in_disk);
                let chk = spawn_spill_blocking(&self.ctx, move || disk_ref.get_chunk(i)).await??;

                inject_parallel_sort_random_fail(1);

                let result_channel = self
                    .result_channel
                    .as_ref()
                    .expect("the result channel is open while the generator runs");
                if !send_or_finish(&mut self.finish_ch, result_channel, chk).await {
                    return Ok(());
                }
            }
            return Ok(());
        }
        self.generate_result_with_multi_way_merge(sorted_rows_in_disk)
            .await
    }

    // go: SortExec.generateResultWithMultiWayMerge L2 (a method of the generator task's state; batches disk merge reads on BlockingPool [M-CH])
    async fn generate_result_with_multi_way_merge(
        &mut self,
        sorted_rows_in_disk: Vec<Arc<super::sort_util::DataInDiskByChunks>>,
    ) -> Result<(), Error> {
        let mut multi_way_merge = new_multi_way_merger(
            DiskSource {
                sorted_rows_in_disk,
                cursors: Vec::new(),
            },
            self.less_row.clone(),
        );

        let (mut multi_way_merge, init_res) = spawn_spill_blocking(&self.ctx, move || {
            let r = multi_way_merge.init();
            (multi_way_merge, r)
        })
        .await?;
        init_res?;

        let batch_size = self.max_chunk_size.max(1);
        loop {
            self.ctx.checkpoint().await?;
            let mut rows = new_result_chunk(&self.fields, batch_size);
            let (m, batch_res) = spawn_spill_blocking(&self.ctx, move || {
                for _ in 0..batch_size {
                    match multi_way_merge.next() {
                        Ok(Some(row)) => rows.append_row(row.row()),
                        Ok(None) => break,
                        Err(err) => return (multi_way_merge, Err(err)),
                    }
                    if result_chunk_is_large(&rows) {
                        break;
                    }
                }
                (multi_way_merge, Ok(rows))
            })
            .await?;
            multi_way_merge = m;

            let rows = batch_res?;
            if rows.num_rows() == 0 {
                return Ok(());
            }

            let result_channel = self
                .result_channel
                .as_ref()
                .expect("the result channel is open while the generator runs");
            if !send_or_finish(&mut self.finish_ch, result_channel, rows).await {
                return Ok(());
            }
            inject_parallel_sort_random_fail(1);
        }
    }

    /// Spill rows that are in memory.
    // go: SortExec.spillSortedRowsInMemory L2 (async BlockingPool offload; clears sorted_rows_iters immediately after spilling to free chunks)
    async fn spill_sorted_rows_in_memory(&mut self) -> Result<(), Error> {
        let merger = self
            .merger
            .take()
            .expect("invalid memory address or nil pointer dereference");
        let res = self
            .spill_helper
            .spill_merger_async(
                &self.ctx,
                merger,
                self.final_detach.as_ref().and_then(Weak::upgrade),
            )
            .await;
        for iter in &self.sorted_rows_iters {
            iter.lock().reset(Vec::new());
        }
        res
    }
}

#[cfg(test)]
mod generator_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::sortexec::sort_util::yield_test::{PollCount, int_keys, runtime, sorted_runs};

    /// A generator of the rows of `runs`, whose first column is the sort key.
    fn memory_generator(
        runs: Vec<SharedSortedRowsIter>,
        types: &[u8],
        max_chunk_size: usize,
        result_channel: ResultSender,
        finish_ch: FinishCh,
    ) -> ResultGenerator {
        ResultGenerator {
            ctx: ExecCtx::new(Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx())),
            merger: Some(new_multi_way_merger(
                MemorySource {
                    sorted_rows_iters: runs.clone(),
                },
                int_keys(),
            )),
            sorted_rows_iters: runs,
            result_channel: Some(result_channel),
            finish_ch: finish_ch.clone(),
            spill_helper: Arc::new(new_parallel_sort_spill_helper(
                Vec::new(),
                new_tracker(-1, -1),
                new_tracker(-1, -1),
                Vec::new(),
                finish_ch,
                int_keys(),
                String::new(),
            )),
            max_chunk_size,
            fields: types
                .iter()
                .map(|&tp| Arc::new(tidb_types::field_type::new_field_type(tp)))
                .collect(),
            less_row: int_keys(),
            final_detach: None,
        }
    }

    /// Wide rows are sent in chunks of about [`ResultChunkBytes`], not of `max_chunk_size` rows.
    #[test]
    fn wide_rows_are_sent_in_small_chunks() {
        const ROWS: usize = 100;
        const WIDTH: usize = 100_000;
        let types = [
            tidb_base::mysql::TypeLonglong,
            tidb_base::mysql::TypeVarString,
        ];
        let fields = types.map(tidb_types::field_type::new_field_type);
        let mut chk = tidb_chunk::chunk::new(&fields.each_ref(), ROWS, ROWS);
        for i in 0..ROWS {
            chk.append_int64(0, i as i64);
            chk.append_bytes(1, &vec![i as u8; WIDTH]);
        }
        let chk = Arc::new(chk);
        let rows = (0..ROWS)
            .map(|i| tidb_chunk::row::RowHandle::new(Arc::clone(&chk), i))
            .collect();
        let run = Arc::new(parking_lot::Mutex::new(new_sorted_rows_iter(rows)));
        let (result_tx, mut result_rx) = mpsc::channel(ROWS);
        let (_finish_tx, finish_ch) = new_finish_ch();
        let mut generator = memory_generator(vec![run], &types, 1024, result_tx, finish_ch);
        runtime()
            .block_on(async move { generator.generate_result_from_memory().await })
            .unwrap();
        let mut n = 0;
        while let Ok(r) = result_rx.try_recv() {
            let rows = r.row.unwrap();
            let bytes = rows.column(1).data_bytes().len();
            assert!(bytes < ResultChunkBytes + WIDTH, "{bytes}");
            for i in 0..rows.num_rows() {
                assert_eq!(rows.get_row(i).get_int64(0), n);
                assert_eq!(rows.get_row(i).get_bytes(1), vec![n as u8; WIDTH]);
                n += 1;
            }
        }
        assert_eq!(n, ROWS as i64);
    }

    /// The generator's merge yields at its time-sliced checkpoints (N3-A1 §3.1 item 5) in an
    /// instrumented task, also when every send finds room in the result channel (here the
    /// channel holds all the rows, and the task runs unconstrained: no tokio budget).
    #[test]
    fn generate_result_from_memory_yields() {
        let rt = runtime();
        let pool = rt.pool().clone();
        let runs = sorted_runs(8, 40_000);
        let (result_tx, mut result_rx) = mpsc::channel(10_001);
        let (_finish_tx, finish_ch) = new_finish_ch();
        let mut generator = memory_generator(
            runs,
            &[tidb_base::mysql::TypeLonglong],
            32,
            result_tx,
            finish_ch,
        );
        let polls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&polls);
        let spill = rt.block_on(async move {
            pool.spawn(
                "test-generate",
                tokio::task::unconstrained(PollCount {
                    inner: Box::pin(async move {
                        generator.generate_result_from_memory().await.unwrap()
                    }),
                    polls: counted,
                }),
            )
            .await
            .unwrap()
        });
        assert!(!spill);
        let mut n = 0i64;
        while let Ok(r) = result_rx.try_recv() {
            let rows = r.row.unwrap();
            for i in 0..rows.num_rows() {
                assert_eq!(rows.get_row(i).get_int64(0), n);
                n += 1;
            }
        }
        assert_eq!(n, 320_000);
        assert!(polls.load(Ordering::SeqCst) > 1, "the merge never yielded");
    }
}
