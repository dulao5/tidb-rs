//! go-file: pkg/executor/aggregate/agg_hash_executor.go
//!
//! The hash aggregation executor (`D12.3` parts B & C, `D01.10` SP2 & SP7).
//!
//! Implements both single-threaded (`unparallelExec`) and parallel (`parallelExec`) execution
//! paths plus full spill-to-disk through [`DataInDiskByChunks`] (`D01.10` SP2 single-threaded,
//! SP7 parallel 256-partition spill & restore with `tokio::sync::Notify` backpressure and
//! `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)` I/O offload).
//! The synchronous single-threaded algorithm state (group set, group keys, group table) is in
//! [`HashAggUnparallelCore`] (N6 step 1, Rule 14 split).
//!
//! Differences from Go (spec §4, §6):
//! - Memory accounting follows A1 (`TrackedAlloc`): `group_set`, `group_keys`,
//!   `partial_result_map`, and growing partial-result state allocate through `ColAlloc::Tracked`
//!   backed by `mem_tracker`, replacing Go's manual delta estimates. `mem_tracker.checkpoint()?`
//!   runs quota/soft-limit actions at Go's positive `Consume` sites.
//! - Parallel tasks are spawned on `ExecCtx.pool` (or the current tokio runtime when `pool`
//!   is `None`, mapping rule M-GO). `finishCh` is a `watch::channel(false)`. `Drop` sends
//!   finish and aborts all live tasks (including if `Close`'s future is dropped mid-await,
//!   spec §4.4).
//! - `HashAggInput` carries the target `worker_idx` instead of a channel sender so dropping
//!   `partial_input_txs` in the fetcher closes every partial worker's input channel (spec §4.3).
//! - Session values (`enable_vectorized_expression`, `track_aggregate_memory_usage`,
//!   `enable_parallel_hashagg_spill`, partial/final concurrency) are captured when the
//!   executor is built (N2); statement trackers, `RuntimeStatsColl`, `ErrCtx`, and time zone
//!   come from `ExecCtx`.
//! - The Rust session does not yet carry a session-level `MemTracker` (A1 follow-up, spec
//!   §6 item 11, §8.2 decision 6); when `session_mem_tracker` is supplied (e.g. by tests or
//!   once A1 wires it into `SessionVars`), soft-limit spill actions are registered on it.
//! - `prepared` and `executed` are plain `bool` (accessed only by `&mut self`, spec §4.1).
//! - Failpoints and test-only hook methods (spec §2.4, §6 item 14) are not ported.

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;

use allocator_api2::boxed::Box as AllocBox;
use allocator_api2::vec::Vec as AllocVec;
use async_trait::async_trait;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::mysql;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::chunk_in_disk::{DataInDiskByChunks, new_data_in_disk_by_chunks};
use tidb_execdetails::execdetails::{RuntimeStats, RuntimeStatsColl};
use tidb_expression::ExprRef;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_memory::TrackedAlloc;
use tidb_memory::action::ActionOnExceed;
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_runtime::channel::clear as channel_clear;
use tidb_runtime::pool::ExecPool;
use tidb_runtime::{DoneGuard, WaitGroup};
use tidb_sessionctx::exprctx::EvalContextRef;
use tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM;
use tidb_types::field_type::new_field_type;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::aggfuncs::AggFunc;
use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::{FinalDetach, Owned, OwnedTask};
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};

use super::agg_hash_base_worker::{new_base_hash_agg_worker, wait_finish};
use super::agg_hash_final_worker::{AfFinalResult, HashAggFinalWorker};
use super::agg_hash_partial_worker::{HashAggPartialWorker, PartialSpillHandle, PartialSpillState};
use super::agg_spill::{
    AggSpillDiskAction, HashAggSpillSlot, ParallelHashAggSpillHelper, new_spill_helper,
};
use super::agg_util::{AggWorkerStat, HashAggRuntimeStats, get_buffer, recovery_hash_agg};
use super::core::final_::EmitSrc;
use super::core::{
    AggCtx, CoreErr, HashAggFinalCore, HashAggPartialCore, HashAggUnparallelCore, KernelCtx,
    KernelTable, Partitions,
};

/// `HashAggInput` indicates the input chunk recycled between the data fetcher and a specific
/// partial worker.
///
/// Carries `worker_idx` instead of a channel sender so the fetcher exclusively owns all
/// `partial_input_txs` and closes them when exiting (spec §4.3).
pub struct HashAggInput {
    pub(crate) chk: Chunk,
    pub(crate) worker_idx: usize,
}

/// Return value of the fetcher task: the child executor and `input_rx` handed back to `Close`.
type FetcherReturn = (Box<dyn Executor>, mpsc::Receiver<HashAggInput>);

/// Owned task handles of a running parallel `HashAggExec`; `Drop` signals `finish_tx` and
/// aborts every remaining live task (spec §4.4, N3 3.5).
#[derive(Default)]
struct ParallelTasks {
    finish_tx: Option<watch::Sender<bool>>,
    fetcher: Option<JoinHandle<Owned<FetcherReturn>>>,
    partial_workers: Vec<JoinHandle<Owned<()>>>,
    final_workers: Vec<JoinHandle<Owned<()>>>,
    aux_tasks: Vec<JoinHandle<()>>,
}

impl ParallelTasks {
    // glue: N3 3.5 (abort on drop)
    fn abort_all(&mut self) {
        if let Some(tx) = &self.finish_tx {
            tx.send_replace(true);
        }
        if let Some(h) = &self.fetcher {
            h.abort();
        }
        for h in &self.partial_workers {
            h.abort();
        }
        for h in &self.final_workers {
            h.abort();
        }
        for h in &self.aux_tasks {
            h.abort();
        }
    }
}

impl Drop for ParallelTasks {
    // glue: N3 3.5 (executor dropped without Close, or Close future dropped mid-await)
    fn drop(&mut self) {
        self.abort_all();
    }
}

/// Helper that spawns tasks on `ExecCtx.pool` when present, or the current tokio runtime
/// otherwise (same pattern as D12.2 / D12.5, mapping rule M-GO).
struct TaskSpawner {
    pool: Option<ExecPool>,
}

impl TaskSpawner {
    // glue: N3 ExecPool or current tokio runtime spawn (M-GO)
    fn spawn<F, R>(&self, name: &'static str, fut: F) -> JoinHandle<R>
    where
        F: Future<Output = R> + Send + 'static,
        R: Send + 'static,
    {
        match &self.pool {
            Some(pool) => pool.spawn(name, fut),
            None => tokio::spawn(fut),
        }
    }
}

/// Partitioned inline emit cursor for the `<= 1 chunk` fast path of parallel-configured
/// `HashAggExec` (`rs-native-opt`, #658).
///
/// Holds the `C = final_concurrency` [`KernelTable`] partitions produced by
/// [`HashAggPartialCore`] and drains them one partition at a time through [`HashAggFinalCore`]
/// (`final_agg_funcs`), preserving Go's per-partition chunk boundaries (`loops`) and
/// `HashAggRuntimeStats` (`partial_worker` / `final_worker` `concurrency` and `task_num`)
/// without spawning Tokio tasks or channels.
struct InlinePartitionState {
    partitions: VecDeque<KernelTable>,
    cur_core: HashAggFinalCore,
    cur_emit: Option<EmitSrc>,
    next_partition_idx: usize,
}

/// HashAggExec deals with all the aggregate functions.
/// It is built from the Aggregate Plan. When Next() is called, it reads all the data from Src
/// and updates all the items in PartialAggFuncs.
pub struct HashAggExec {
    pub(crate) base: BaseExecutor,

    pub partial_agg_funcs: Vec<Option<Arc<dyn AggFunc>>>,
    pub final_agg_funcs: Vec<Option<Arc<dyn AggFunc>>>,
    /// The single-threaded algorithm state (`partialResultMap`, `groupSet`, `groupKeys`,
    /// `cursor4GroupKey`).
    unparallel_core: HashAggUnparallelCore,
    /// The group-table kernel and its hash seed, both set in `Open` (N6).
    pub(crate) kernel: KernelCtx,
    pub group_by_items: Vec<ExprRef>,

    // Parallel execution channels and workers (populated in initForParallelExec, moved into
    // tasks in prepare4ParallelExec).
    finish_rx: Option<watch::Receiver<bool>>,
    final_output_tx: Option<mpsc::Sender<AfFinalResult>>,
    final_output_rx: Option<mpsc::Receiver<AfFinalResult>>,
    input_tx: Option<mpsc::Sender<HashAggInput>>,
    input_rx: Option<mpsc::Receiver<HashAggInput>>,
    partial_input_txs: Vec<mpsc::Sender<Chunk>>,
    partial_workers: Vec<HashAggPartialWorker>,
    pub(crate) partial_spill_handles: Vec<PartialSpillHandle>,
    final_workers: Vec<HashAggFinalWorker>,
    tasks: ParallelTasks,

    pub default_val: Option<Chunk>,
    child_result: Option<Chunk>,

    /// IsChildReturnEmpty indicates whether the child executor only returns an empty input.
    pub is_child_return_empty: bool,
    /// Whether this executor runs single-threaded instead of in parallel.
    pub is_unparallel_exec: bool,
    /// Set when a parallel-configured `HashAggExec` took the `<= 1 chunk` inline fast path
    /// (reusing [`HashAggPartialCore`] + [`HashAggFinalCore`] across `C = final_concurrency`
    /// partitions, `rs-native-opt`, #658) instead of spawning parallel fetcher/partial/final
    /// tasks. Kept separate from `is_unparallel_exec` so external callers observe unchanged mode
    /// and `emit` uses `final_agg_funcs`.
    inline_fast_path: bool,
    inline_partitions: Option<InlinePartitionState>,
    parallel_exec_valid: bool,
    prepared: bool,
    executed: bool,

    pub(crate) mem_tracker: Arc<Tracker>,
    pub(crate) alloc: TrackedAlloc,
    pub(crate) disk_tracker: Option<Arc<Tracker>>,

    pub(crate) stats: Option<Arc<HashAggRuntimeStats>>,
    runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,

    data_in_disk: Option<Arc<DataInDiskByChunks>>,
    num_of_spilled_chks: usize,
    offset_of_spilled_chks: usize,
    pub(crate) in_spill_mode: Arc<AtomicU32>,
    tmp_chk_for_spill: Option<Chunk>,
    inflight_chunk_sync: Option<Arc<WaitGroup>>,
    pub(crate) spill_action: Option<Arc<AggSpillDiskAction>>,
    pub(crate) parallel_agg_spill_action: Option<Arc<HashAggSpillSlot>>,
    pub(crate) spill_helper: Option<Arc<ParallelHashAggSpillHelper>>,
    is_child_drained: bool,

    pub file_name_prefix_for_test: String,

    // Session values captured when built (N2).
    pub(crate) eval_ctx: EvalContextRef,
    pub(crate) enable_vectorized_expression: bool,
    pub(crate) track_aggregate_memory_usage: bool,
    pub(crate) enable_parallel_hashagg_spill: bool,
    pub(crate) partial_concurrency: usize,
    pub(crate) final_concurrency: usize,
    /// Optional session-level memory tracker override (`SessionVars.MemTracker` in Go).
    /// Both unparallel (`D01.10` SP2) and parallel (`D01.10` SP7) paths resolve
    /// `ctx.session_mem_tracker()` when this is `None`.
    pub(crate) session_mem_tracker: Option<Arc<Tracker>>,

    eval_state: EvalState,
    rpn: RpnState,

    /// Tests: the sender handed to the next [`FinalDetach`], which sends once it has run and
    /// is being dropped.
    #[cfg(test)]
    final_detach_gone_tx: Option<tokio::sync::oneshot::Sender<()>>,

    /// Last field (dropped after all other fields): zeroes and detaches `mem_tracker` and
    /// `disk_tracker` once this executor and every spawned task have exited on drop-without-Close
    /// (`N3 §3.5`, `A1`).
    final_detach: Option<Arc<FinalDetach>>,
}

impl Drop for HashAggExec {
    // glue: N3 3.5 abort live tasks first, mark spill actions finished, non-blocking spill teardown (NoSteal-safe)
    fn drop(&mut self) {
        // 1. Signal finishCh and abort all spawned tasks before tearing down spill state.
        self.tasks = ParallelTasks::default();
        // 2. Retire registered OOM/spill actions immediately.
        if let Some(action) = self.spill_action.take() {
            action.set_finished();
        }
        if let Some(action) = self.parallel_agg_spill_action.take() {
            action.set_finished();
        }
        // 3. Non-blocking spill file teardown (mark helper closed first so any active or queued
        //    spill exits promptly; try_lock + spawn_blocking offload keeps NoSteal workers unblocked
        //    and holds `self.final_detach` until every blocking close/detach finishes, `#1422`).
        self.drop_unparallel_tracked_state();
        if let Some(data_in_disk) = self.data_in_disk.take() {
            data_in_disk.mark_closed();
            if Arc::strong_count(&data_in_disk) > 1
                && let Ok(handle) = tokio::runtime::Handle::try_current()
            {
                let detach = self.final_detach.clone();
                handle.spawn_blocking(move || {
                    let _detach = detach;
                    {
                        let data_in_disk = data_in_disk;
                        data_in_disk.close();
                        let _ =
                            Tracker::zero_and_detach_keeping_max(data_in_disk.get_disk_tracker());
                    }
                });
            }
        }
        if let Some(helper) = self.spill_helper.take() {
            helper.mark_closed(self.final_detach.clone());
        }
        for handle in self.partial_spill_handles.drain(..) {
            handle.mark_closed_remaining_spilled_chunks_io(self.final_detach.clone());
        }
        // 4. `self.final_detach` (last field) runs zero-and-detach once all aborted tasks and
        //    blocking spill/restore/teardown jobs drop their shares.
    }
}

/// Constructs a `HashAggExec` from its base executor and session values captured at build
/// time (N2). Creates `mem_tracker` and `TrackedAlloc` up front so aggregate functions
/// receive the allocator before being wrapped in `Arc` (A1).
// glue: Go composite literal &aggregate.HashAggExec{...}
#[allow(clippy::too_many_arguments)]
pub fn new_hash_agg_exec(
    base: BaseExecutor,
    group_by_items: Vec<ExprRef>,
    eval_ctx: EvalContextRef,
    enable_vectorized_expression: bool,
    track_aggregate_memory_usage: bool,
    enable_parallel_hashagg_spill: bool,
    partial_concurrency: usize,
    final_concurrency: usize,
) -> HashAggExec {
    let mem_tracker = new_tracker(base.base.meta.id(), -1);
    let alloc = TrackedAlloc::new(Arc::clone(&mem_tracker));
    HashAggExec {
        base,
        partial_agg_funcs: Vec::new(),
        final_agg_funcs: Vec::new(),
        unparallel_core: HashAggUnparallelCore::new(),
        kernel: KernelCtx::Faithful,
        group_by_items,
        finish_rx: None,
        final_output_tx: None,
        final_output_rx: None,
        input_tx: None,
        input_rx: None,
        partial_input_txs: Vec::new(),
        partial_workers: Vec::new(),
        partial_spill_handles: Vec::new(),
        final_workers: Vec::new(),
        tasks: ParallelTasks::default(),
        default_val: None,
        child_result: None,
        is_child_return_empty: false,
        is_unparallel_exec: false,
        inline_fast_path: false,
        inline_partitions: None,
        parallel_exec_valid: false,
        prepared: false,
        executed: false,
        mem_tracker,
        alloc,
        disk_tracker: None,
        stats: None,
        runtime_stats_coll: None,
        data_in_disk: None,
        num_of_spilled_chks: 0,
        offset_of_spilled_chks: 0,
        in_spill_mode: Arc::new(AtomicU32::new(0)),
        tmp_chk_for_spill: None,
        inflight_chunk_sync: None,
        spill_action: None,
        parallel_agg_spill_action: None,
        spill_helper: None,
        is_child_drained: false,
        file_name_prefix_for_test: String::new(),
        eval_ctx,
        enable_vectorized_expression,
        track_aggregate_memory_usage,
        enable_parallel_hashagg_spill,
        partial_concurrency,
        final_concurrency,
        session_mem_tracker: None,
        eval_state: EvalState::default(),
        rpn: RpnState::default(),
        #[cfg(test)]
        final_detach_gone_tx: None,
        final_detach: None,
    }
}

/// Go's panic when a nil `AggFunc` (from `aggfuncs.Build`) is called, as an error (M-PANIC).
// glue: a method call on Go's nil AggFunc interface
pub(crate) fn nil_agg_func(f: &Option<Arc<dyn AggFunc>>) -> Result<&dyn AggFunc, Error> {
    f.as_deref().ok_or_else(|| {
        Error::plain("runtime error: invalid memory address or nil pointer dereference")
    })
}

/// Copies a key byte slice into a `ColAlloc`-backed boxed slice so its bytes are tracked
/// under A1 `TrackedAlloc`.
// glue: A1 tracked byte-key copy (Go `string(key)`)
pub(crate) fn tracked_key_box(key: &[u8], alloc: ColAlloc) -> AllocBox<[u8], ColAlloc> {
    let mut v = AllocVec::with_capacity_in(key.len(), alloc);
    v.extend_from_slice(key);
    v.into_boxed_slice()
}

/// Drop guard that registers `HashAggRuntimeStats` on every return path of `Close` (spec
/// §4.4, §4.5: Go's `defer RegisterStats(e.ID(), e.stats)`).
struct RegisterStatsGuard {
    id: i64,
    coll: Option<Arc<RuntimeStatsColl>>,
    stats: Option<Arc<HashAggRuntimeStats>>,
}

impl Drop for RegisterStatsGuard {
    // glue: defer e.Ctx().GetSessionVars().StmtCtx.RuntimeStatsColl.RegisterStats(e.ID(), e.stats) (M-DEFER, spec §4.5)
    fn drop(&mut self) {
        if let (Some(coll), Some(stats)) = (self.coll.take(), self.stats.take()) {
            coll.register_stats(self.id, stats.clone_stats());
        }
    }
}

#[async_trait]
impl Executor for HashAggExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*aggregate.HashAggExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// `IsChildReturnEmpty` for `aggExecutorTreeInputEmpty` (D12.6).
    // glue: M-IFACE (type assertion in aggExecutorTreeInputEmpty)
    fn agg_is_child_return_empty(&self) -> Option<bool> {
        Some(self.is_child_return_empty)
    }

    /// Close implements the Executor Close interface.
    ///
    /// In parallel mode, signals `finish_tx`, drains `final_output_rx` via `channel::clear`,
    /// awaits all worker/fetcher/helper tasks (taking back the child executor and draining
    /// `input_rx`), flushes `TrackedAlloc`, and closes `BaseExecutor`. Runtime stats are
    /// registered on every exit path via [`RegisterStatsGuard`] (spec §4.4, §4.5).
    // go: HashAggExec.Close L2 (awaits JoinHandles and puts child back; A1 tracked release; no failpoint [M-CH, M-WG])
    async fn close(&mut self) -> Result<(), Error> {
        let _stats_guard = RegisterStatsGuard {
            id: self.base.base.meta.id() as i64,
            coll: self.runtime_stats_coll.clone(),
            stats: self.stats.clone(),
        };

        if self.is_unparallel_exec {
            if let Some(child_result) = self.child_result.take() {
                let _ = self.mem_tracker.consume(-child_result.memory_usage());
            }
            self.drop_unparallel_tracked_state();
            let _ = self.mem_tracker.replace_bytes_used(0);
            if let Some(data_in_disk) = self.data_in_disk.take() {
                data_in_disk.close();
                let _ = Tracker::zero_and_detach_keeping_max(data_in_disk.get_disk_tracker());
            }
            if let Some(dt) = &self.disk_tracker {
                let _ = Tracker::zero_and_detach_keeping_max(dt);
            }
            if let Some(spill_action) = self.spill_action.take() {
                spill_action.set_finished();
            }
            self.tmp_chk_for_spill = None;
            if let Some(fd) = self.final_detach.take() {
                fd.leave_attached();
            }
            return self.base.base.close().await;
        }

        if self.inline_fast_path {
            if let Some(action) = self.parallel_agg_spill_action.take() {
                action.set_finished();
            }
            self.drop_unparallel_tracked_state();
            let _ = self.mem_tracker.replace_bytes_used(0);
            if let Some(dt) = &self.disk_tracker {
                let _ = Tracker::zero_and_detach_keeping_max(dt);
            }
            self.executed = false;
            self.prepared = false;
            self.inline_fast_path = false;
            if let Some(fd) = self.final_detach.take() {
                fd.leave_attached();
            }
            return self.base.base.close().await;
        }

        if self.parallel_exec_valid {
            // `Close` may be called after `Open` without calling `Next`.
            if !self.prepared {
                self.prepared = true;
                self.input_tx = None;
                self.partial_input_txs.clear();
                self.final_output_tx = None;
                self.finish_rx = None;
                // Release chunks stored in unstarted partial workers and inputCh.
                for w in self.partial_workers.drain(..) {
                    let _ = self.mem_tracker.consume(-w.chk.memory_usage());
                }
                for handle in self.partial_spill_handles.drain(..) {
                    handle.close_remaining_spilled_chunks_io();
                }
                self.final_workers.clear();
                if let Some(mut input_rx) = self.input_rx.take() {
                    while let Some(input) = input_rx.recv().await {
                        let _ = self.mem_tracker.consume(-input.chk.memory_usage());
                    }
                }
            }

            if let Some(tx) = &self.tasks.finish_tx {
                tx.send_replace(true);
            }

            // Drain finalOutputCh until waitAllWorkersAndCloseFinalOutputCh closes it.
            if let Some(mut final_rx) = self.final_output_rx.take() {
                channel_clear(&mut final_rx).await;
            }

            // Join all tasks; keep each handle in `self.tasks` until its await finishes so
            // dropping the `Close` future mid-await still lets `ParallelTasks::drop` abort
            // any remaining task (spec §4.4).
            let mut returned_input_rx: Option<mpsc::Receiver<HashAggInput>> = None;
            if let Some(h) = self.tasks.fetcher.as_mut() {
                match h.await {
                    Ok(owned) => {
                        let (child, input_rx) = owned.into_value();
                        let mut children = self.base.base.meta.take_all_children();
                        children.insert(0, child);
                        self.base.base.meta.set_all_children(children);
                        returned_input_rx = Some(input_rx);
                    }
                    Err(join_err) => {
                        let err_str = join_err.to_string();
                        tidb_base::log_error!(
                            "HashAggExec fetcher task failed to join",
                            "error" => err_str.as_str(),
                        );
                    }
                }
                self.tasks.fetcher = None;
            }
            while let Some(h) = self.tasks.partial_workers.first_mut() {
                let _ = h.await;
                self.tasks.partial_workers.remove(0);
            }
            while let Some(h) = self.tasks.final_workers.first_mut() {
                let _ = h.await;
                self.tasks.final_workers.remove(0);
            }
            while let Some(h) = self.tasks.aux_tasks.first_mut() {
                let _ = h.await;
                self.tasks.aux_tasks.remove(0);
            }
            self.tasks.finish_tx = None;

            // Drain remaining chunks from inputCh after all partial workers have exited
            // (spec §4.3 item 2).
            if let Some(mut input_rx) = returned_input_rx {
                while let Some(input) = input_rx.recv().await {
                    let _ = self.mem_tracker.consume(-input.chk.memory_usage());
                }
            }

            // Retire spill action and drop all partial_spill_handles (which hold
            // `Arc<Mutex<PartialSpillState>>` with worker `TrackedAlloc`s) BEFORE flushing
            // `self.alloc` and zeroing `self.mem_tracker`, so no freed bytes flush afterward.
            if let Some(action) = self.parallel_agg_spill_action.take() {
                action.set_finished();
            }
            // Skip `tokio::task::spawn_blocking` completely when 0 bytes were spilled to disk
            // (`rs-native-opt`, #658). When any disk files exist, close and detach all of them
            // in a single offloaded blocking call so NoSteal Tokio workers never block on I/O.
            let mut spilled_partial_disks = Vec::new();
            for handle in self.partial_spill_handles.drain(..) {
                let disks = handle.take_spilled_chunks_io();
                if !disks.is_empty() {
                    spilled_partial_disks.extend(disks);
                }
            }
            let spilled_helper_ios = if let Some(helper) = self.spill_helper.take() {
                helper.wait_for_in_spilling_finish().await;
                let ios = helper.close_and_take_spilled_io();
                if ios.iter().any(|part| !part.is_empty()) {
                    Some(ios)
                } else {
                    None
                }
            } else {
                None
            };
            if !spilled_partial_disks.is_empty() || spilled_helper_ios.is_some() {
                let _ = tokio::task::spawn_blocking(move || {
                    for disk in spilled_partial_disks {
                        disk.close();
                        let _ = Tracker::zero_and_detach_keeping_max(disk.get_disk_tracker());
                    }
                    if let Some(ios) = spilled_helper_ios {
                        ParallelHashAggSpillHelper::close_spilled_io(ios);
                    }
                })
                .await;
            }
            if let Some(dt) = &self.disk_tracker {
                let _ = Tracker::zero_and_detach_keeping_max(dt);
            }

            self.alloc.flush();

            self.executed = false;
            let consumed = self.mem_tracker.bytes_consumed();
            if consumed < 0 {
                tidb_base::log_warn!(
                    "Memory tracker's counter is invalid",
                    "counter" => consumed,
                );
            }
            let _ = self.mem_tracker.replace_bytes_used(0);
            self.parallel_exec_valid = false;
            if let Some(fd) = self.final_detach.take() {
                fd.leave_attached();
            }
        } else {
            // `Open` followed by `Close` without `Next` (deferred parallel init).
            if let Some(action) = self.parallel_agg_spill_action.take() {
                action.set_finished();
            }
            self.drop_unparallel_tracked_state();
            if let Some(dt) = &self.disk_tracker {
                let _ = Tracker::zero_and_detach_keeping_max(dt);
            }
            let _ = self.mem_tracker.replace_bytes_used(0);
            if let Some(fd) = self.final_detach.take() {
                fd.leave_attached();
            }
        }

        self.base.base.close().await
    }

    /// Open implements the Executor Open interface.
    // go: HashAggExec.Open L2 (no failpoint)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.base.open(ctx).await?;
        self.open_self(ctx)
    }

    /// Next implements the Executor Next interface.
    // go: HashAggExec.Next L2 (adaptive <=1-chunk inline fast path reusing HashAggUnparallelCore before promoting to parallel workers; rs-native-opt, #658)
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.is_unparallel_exec {
            return self.unparallel_exec(ctx, req).await;
        }
        if self.inline_fast_path {
            return self.inline_fast_path_next(req);
        }
        if self.parallel_exec_valid {
            return self.parallel_exec(ctx, req).await;
        }
        self.try_inline_or_promote_parallel(ctx, req).await
    }
}

impl HashAggExec {
    /// Installs `TrackedAlloc` on `agg_func` before wrapping it in `Arc` and appending to
    /// `partial_agg_funcs` (A1: avoids relying on `Arc::get_mut` after sharing).
    // glue: A1 TrackedAlloc wiring before Arc::from
    pub fn push_partial_agg_func(&mut self, mut agg_func: Option<Box<dyn AggFunc>>) {
        if let Some(f) = &mut agg_func {
            f.set_alloc(ColAlloc::Tracked(self.alloc.clone()));
        }
        self.partial_agg_funcs.push(agg_func.map(Arc::from));
    }

    /// Installs `TrackedAlloc` on `agg_func` before wrapping it in `Arc` and appending to
    /// `final_agg_funcs` (A1: avoids relying on `Arc::get_mut` after sharing).
    // glue: A1 TrackedAlloc wiring before Arc::from
    pub fn push_final_agg_func(&mut self, mut agg_func: Option<Box<dyn AggFunc>>) {
        if let Some(f) = &mut agg_func {
            f.set_alloc(ColAlloc::Tracked(self.alloc.clone()));
        }
        self.final_agg_funcs.push(agg_func.map(Arc::from));
    }

    /// OpenSelf just opens the hash aggregation executor.
    // go: HashAggExec.OpenSelf L2 (A1: tracker and TrackedAlloc set up at construction; resets tracker before init)
    pub fn open_self(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.base.base.meta.children_len() == 0 {
            return Err(Error::plain(
                "HashAggExec child executor missing after aborted task",
            ));
        }
        self.prepared = false;
        self.executed = false;
        self.inline_fast_path = false;
        self.parallel_exec_valid = false;
        self.is_child_drained = false;
        // Go sets it in initForParallelExec only: an unparallel HashAgg never reports an empty
        // input (the Apply above it then runs its inner side).
        self.is_child_return_empty = !self.is_unparallel_exec;
        self.eval_state = ctx.eval_state.clone();
        self.runtime_stats_coll = ctx.stmt.runtime_stats_coll.clone();

        // Drop any tracked state left by an earlier Open without Close before resetting the
        // tracker, so TrackedAlloc does not later subtract already-reset bytes.
        self.drop_unparallel_tracked_state();
        if let Some(child_result) = self.child_result.take() {
            let _ = self.mem_tracker.consume(-child_result.memory_usage());
        }

        self.mem_tracker.reset()?;
        self.kernel.open().map_err(Error::plain)?;

        if self.track_aggregate_memory_usage
            && let Some(parent) = &ctx.stmt.mem_tracker
        {
            self.mem_tracker.attach_to(parent)?;
        }

        if self.is_unparallel_exec {
            return self.init_for_unparallel_exec(ctx);
        }
        self.init_for_deferred_parallel_exec(ctx)
    }

    /// Returns the `ColAlloc` tied to `self.mem_tracker`.
    // glue: A1 TrackedAlloc accessor
    fn col_alloc(&self) -> ColAlloc {
        ColAlloc::Tracked(self.alloc.clone())
    }

    /// Drops unparallel and inline-partitioned `TrackedAlloc`-backed containers and flushes
    /// the pending counter so every released byte is recorded in `mem_tracker` before
    /// reset/close.
    // glue: A1 release of unparallel/inline tracked containers
    fn drop_unparallel_tracked_state(&mut self) {
        self.unparallel_core.drop_tracked_state();
        self.inline_partitions = None;
        self.alloc.flush();
    }

    /// Flushes `TrackedAlloc` and runs the tracker's action checkpoint (Go's positive
    /// `Consume`).
    // glue: A1 checkpoint at Go's positive Consume sites
    fn checkpoint_mem(&self) -> Result<(), Error> {
        self.alloc.flush();
        self.mem_tracker.checkpoint()
    }

    // go: HashAggExec.initForUnparallelExec L2 (A1: TrackedAlloc containers; resolves session tracker via ctx.session_mem_tracker(); no failpoint)
    fn init_for_unparallel_exec(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        // Reopen without prior Close: finish any previous spill action and close old spill file.
        if let Some(old_action) = self.spill_action.take() {
            old_action.set_finished();
        }
        if let Some(old_disk) = self.data_in_disk.take() {
            old_disk.close();
        }
        if let Some(old_fd) = self.final_detach.take() {
            old_fd.leave_attached();
        }

        let alloc = self.col_alloc();
        self.unparallel_core.reset(alloc, &self.kernel);
        self.checkpoint_mem()?;

        let child_result = exec::try_new_cache_chunk(self.base.base.meta.children(0).as_ref());
        let child_mem = child_result.memory_usage();
        self.child_result = Some(child_result);
        self.mem_tracker.consume(child_mem)?;

        self.offset_of_spilled_chks = 0;
        self.num_of_spilled_chks = 0;
        self.executed = false;
        self.is_child_drained = false;
        self.in_spill_mode.store(0, Ordering::SeqCst);

        let (data_in_disk, tmp_chk_for_spill) = {
            let child = self.base.base.meta.children(0);
            let child_ret_types = exec::ret_types(child.as_ref());
            (
                Arc::new(new_data_in_disk_by_chunks(
                    child_ret_types,
                    self.file_name_prefix_for_test.clone(),
                )),
                exec::try_new_cache_chunk(child.as_ref()),
            )
        };
        self.tmp_chk_for_spill = Some(tmp_chk_for_spill);

        if self.track_aggregate_memory_usage && EnableTmpStorageOnOOM.load(Ordering::SeqCst) {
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
            if let Some(stmt_disk) = &ctx.stmt.disk_tracker {
                disk_tracker.attach_to(stmt_disk)?;
            }
            data_in_disk.get_disk_tracker().attach_to(&disk_tracker)?;
            let session_tracker = self
                .session_mem_tracker
                .clone()
                .or_else(|| ctx.session_mem_tracker());
            if let Some(session_tracker) = session_tracker {
                let action = self.action_spill();
                session_tracker.fallback_old_and_set_new_action_for_soft_limit(Some(action));
            }
        }
        self.data_in_disk = Some(data_in_disk);
        let mut detach_trackers = vec![Arc::clone(&self.mem_tracker)];
        if let Some(dt) = &self.disk_tracker {
            detach_trackers.push(Arc::clone(dt));
        }
        let fd = FinalDetach::new(detach_trackers, Some(self.alloc.clone()));
        #[cfg(test)]
        let fd = fd.notifying(self.final_detach_gone_tx.take());
        self.final_detach = Some(Arc::new(fd));
        Ok(())
    }

    // go: HashAggExec.initPartialWorkers L2 (A1 TrackedAlloc; mpsc channels; no failpoint [M-CH])
    fn init_partial_workers(
        &mut self,
        partial_concurrency: usize,
        final_concurrency: usize,
        partial_input_rxs: Vec<mpsc::Receiver<Chunk>>,
        partial_output_txs: &[mpsc::Sender<KernelTable>],
    ) -> Result<(), Error> {
        let mut mem_usage: i64 = 0;
        let mem_tracker = Arc::clone(&self.mem_tracker);
        let alloc = self.alloc.clone();
        let finish_rx = self
            .finish_rx
            .clone()
            .expect("initForParallelExec initialized finishCh");
        let final_output_tx = self
            .final_output_tx
            .clone()
            .expect("initForParallelExec initialized finalOutputCh");
        let input_tx = self
            .input_tx
            .clone()
            .expect("initForParallelExec initialized inputCh");
        let spill_helper = Arc::clone(
            self.spill_helper
                .as_ref()
                .expect("initForParallelExec initialized spillHelper"),
        );
        let inflight_chunk_sync = Arc::clone(
            self.inflight_chunk_sync
                .as_ref()
                .expect("initForParallelExec initialized inflightChunkSync"),
        );
        let child_ret_types: Vec<_> = {
            let child = self.base.base.meta.children(0);
            exec::ret_types(child.as_ref()).to_vec()
        };
        let max_chunk_size = self.base.base.alloc.max_chunk_size() as usize;

        self.partial_workers = Vec::with_capacity(partial_concurrency);
        self.partial_spill_handles = Vec::with_capacity(partial_concurrency);
        let mut worker_stats = Vec::new();

        for (i, input_rx) in partial_input_rxs.into_iter().enumerate() {
            // Each worker allocates through its own account of the operator's tracker, and
            // flushes it before its checkpoints (N6 step 0b).
            let alloc = alloc.new_account();
            let partial_results_map = Partitions::new_in(
                &self.kernel,
                final_concurrency,
                ColAlloc::Tracked(alloc.clone()),
            );
            let (partial_results_buffer, group_key_buf) = get_buffer();
            let mut base_worker = new_base_hash_agg_worker(
                finish_rx.clone(),
                self.partial_agg_funcs.clone(),
                max_chunk_size,
                Arc::clone(&mem_tracker),
                alloc.clone(),
            );
            if self.stats.is_some() {
                let st = Arc::new(AggWorkerStat::default());
                base_worker.stats = Some(Arc::clone(&st));
                worker_stats.push(st);
            }
            let partial_result_num_in_row =
                base_worker.get_partial_result_slice_len_consider_byte_align();
            let chk = self.base.base.alloc.new_chunk_with_capacity(
                &child_ret_types,
                0,
                max_chunk_size as isize,
            );
            mem_usage += chk.memory_usage();

            let core = HashAggPartialCore {
                eval_ctx: Arc::clone(&self.eval_ctx),
                enable_vectorized_expression: self.enable_vectorized_expression,
                partial_results_buffer,
                partial_result_num_in_row,
                partial_results_map,
                group_by_items: self.group_by_items.clone(),
                group_key_buf,
                eval_state: self.eval_state.clone(),
                rpn: RpnState::default(),
            };
            let state = Arc::new(Mutex::new(PartialSpillState::new(core, alloc.clone())));
            let spill_handle = PartialSpillHandle {
                state: Arc::clone(&state),
                agg_funcs: self.partial_agg_funcs.clone(),
                exec_alloc: self.alloc.clone(),
                spill_helper: Arc::clone(&spill_helper),
                file_name_prefix_for_test: self.file_name_prefix_for_test.clone(),
            };
            self.partial_spill_handles.push(spill_handle);

            let worker = HashAggPartialWorker {
                base: base_worker,
                worker_id: i,
                state,
                input_rx,
                output_txs: partial_output_txs.to_vec(),
                global_output_tx: final_output_tx.clone(),
                give_back_tx: input_tx.clone(),
                chk,
                spill_helper: Arc::clone(&spill_helper),
                inflight_chunk_sync: Arc::clone(&inflight_chunk_sync),
            };
            self.partial_workers.push(worker);

            self.checkpoint_mem()?;

            let input_chk = chunk::new(&child_ret_types, 0, max_chunk_size);
            mem_usage += input_chk.memory_usage();
            let input = HashAggInput {
                chk: input_chk,
                worker_idx: i,
            };
            // Channel capacity equals partial_concurrency, so try_send never blocks.
            input_tx
                .try_send(input)
                .expect("inputCh has capacity partial_concurrency");
        }

        if let Some(stats) = self.stats.as_mut().and_then(Arc::get_mut) {
            stats.partial_stats = worker_stats;
        }
        mem_tracker.consume(mem_usage)
    }

    // go: HashAggExec.initFinalWorkers L2 (A1 TrackedAlloc; mpsc channels [M-CH])
    fn init_final_workers(
        &mut self,
        ctx: &ExecCtx,
        final_concurrency: usize,
        partial_output_rxs: Vec<mpsc::Receiver<KernelTable>>,
    ) -> Result<(), Error> {
        let mem_tracker = Arc::clone(&self.mem_tracker);
        let alloc = self.alloc.clone();
        let finish_rx = self
            .finish_rx
            .clone()
            .expect("initForParallelExec initialized finishCh");
        let final_output_tx = self
            .final_output_tx
            .clone()
            .expect("initForParallelExec initialized finalOutputCh");
        let spill_helper = Arc::clone(
            self.spill_helper
                .as_ref()
                .expect("initForParallelExec initialized spillHelper"),
        );
        let ret_types = exec::ret_types(self).to_vec();
        let max_chunk_size = self.base.base.alloc.max_chunk_size() as usize;

        self.final_workers = Vec::with_capacity(final_concurrency);
        let mut worker_stats = Vec::new();

        for input_rx in partial_output_rxs {
            // Its own account, like the partial workers' (N6 step 0b).
            let alloc = alloc.new_account();
            let mut base_worker = new_base_hash_agg_worker(
                finish_rx.clone(),
                self.final_agg_funcs.clone(),
                max_chunk_size,
                Arc::clone(&mem_tracker),
                alloc.clone(),
            );
            if self.stats.is_some() {
                let st = Arc::new(AggWorkerStat::default());
                base_worker.stats = Some(Arc::clone(&st));
                worker_stats.push(st);
            }
            let (holder_tx, holder_rx) = mpsc::channel(1);
            holder_tx
                .try_send(chunk::new(&ret_types, 0, max_chunk_size))
                .expect("finalResultHolderCh has capacity 1");

            let worker = HashAggFinalWorker {
                base: base_worker,
                core: HashAggFinalCore::new_in(ColAlloc::Tracked(alloc.clone()), &self.kernel),
                input_rx,
                output_tx: final_output_tx.clone(),
                final_result_holder_rx: holder_rx,
                final_result_holder_tx: holder_tx,
                spill_helper: Arc::clone(&spill_helper),
                exec_alloc: self.alloc.clone(),
                eval_ctx: Arc::clone(&self.eval_ctx),
                exec_ctx: ctx.clone(),
                final_detach: None,
            };
            self.final_workers.push(worker);
            self.checkpoint_mem()?;
        }

        if let Some(stats) = self.stats.as_mut().and_then(Arc::get_mut) {
            stats.final_stats = worker_stats;
        }
        Ok(())
    }

    /// Lightweight `Open` initialization for parallel-configured `HashAggExec`: validates
    /// concurrency, retires any stale state from reopen-without-Close, sets up `disk_tracker`,
    /// registers `HashAggSpillSlot` on the session soft-limit action chain at exact Go timing
    /// and priority, sets up `FinalDetach`, and defers channel/worker/spill-helper allocation
    /// until `next()` sees >1 chunk or a mid-chunk soft-limit spill (`rs-native-opt`, #658).
    // glue: deferred parallel setup for <=1-chunk inline fast path
    fn init_for_deferred_parallel_exec(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.partial_concurrency == 0 || self.final_concurrency == 0 {
            return Err(Error::plain("partialConcurrency or finalConcurrency is 0"));
        }

        // Retire any leftover parallel state if reopened without a prior Close.
        self.tasks = ParallelTasks::default();
        if let Some(old_action) = self.parallel_agg_spill_action.take() {
            old_action.set_finished();
        }
        for handle in self.partial_spill_handles.drain(..) {
            handle.mark_closed_remaining_spilled_chunks_io(None);
        }
        if let Some(old_helper) = self.spill_helper.take() {
            old_helper.mark_closed(None);
        }
        if let Some(old_fd) = self.final_detach.take() {
            old_fd.leave_attached();
        }

        let is_tracker_enabled =
            self.track_aggregate_memory_usage && EnableTmpStorageOnOOM.load(Ordering::SeqCst);
        if is_tracker_enabled && self.enable_parallel_hashagg_spill {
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
            if let Some(stmt_disk) = &ctx.stmt.disk_tracker {
                disk_tracker.attach_to(stmt_disk)?;
            }
            let session_tracker = self
                .session_mem_tracker
                .clone()
                .or_else(|| ctx.session_mem_tracker());
            if let Some(session_tracker) = session_tracker {
                let action = self.action_spill();
                session_tracker.fallback_old_and_set_new_action_for_soft_limit(Some(action));
            }
        }

        self.init_runtime_stats();
        let mut detach_trackers = vec![Arc::clone(&self.mem_tracker)];
        if let Some(dt) = &self.disk_tracker {
            detach_trackers.push(Arc::clone(dt));
        }
        let fd = FinalDetach::new(detach_trackers, Some(self.alloc.clone()));
        #[cfg(test)]
        let fd = fd.notifying(self.final_detach_gone_tx.take());
        self.final_detach = Some(Arc::new(fd));
        Ok(())
    }

    // go: HashAggExec.initForParallelExec L2 (N2 session values; watch finishCh + mpsc; reuses Open-registered HashAggSpillSlot without re-registering; session tracker optional per spec §8.2 decision 6)
    fn init_for_parallel_exec(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let partial_concurrency = self.partial_concurrency;
        let final_concurrency = self.final_concurrency;
        if partial_concurrency == 0 || final_concurrency == 0 {
            return Err(Error::plain("partialConcurrency or finalConcurrency is 0"));
        }

        // Retire any leftover parallel tasks/helpers if reopened without a prior Close, while
        // keeping a live Open-registered `HashAggSpillSlot` in place so fallback-chain order
        // stays identical to Go.
        self.tasks = ParallelTasks::default();
        if self
            .parallel_agg_spill_action
            .as_ref()
            .is_some_and(|slot| slot.is_finished())
        {
            self.parallel_agg_spill_action = None;
        }
        for handle in self.partial_spill_handles.drain(..) {
            handle.mark_closed_remaining_spilled_chunks_io(None);
        }
        if let Some(old_helper) = self.spill_helper.take() {
            old_helper.mark_closed(None);
        }

        self.is_child_return_empty = true;
        let (final_output_tx, final_output_rx) =
            mpsc::channel(final_concurrency + partial_concurrency + 1);
        let (input_tx, input_rx) = mpsc::channel(partial_concurrency);
        let (finish_tx, finish_rx) = watch::channel(false);

        self.final_output_tx = Some(final_output_tx);
        self.final_output_rx = Some(final_output_rx);
        self.input_tx = Some(input_tx);
        self.input_rx = Some(input_rx);
        self.tasks.finish_tx = Some(finish_tx);
        self.finish_rx = Some(finish_rx);

        let mut partial_input_txs = Vec::with_capacity(partial_concurrency);
        let mut partial_input_rxs = Vec::with_capacity(partial_concurrency);
        for _ in 0..partial_concurrency {
            let (tx, rx) = mpsc::channel(1);
            partial_input_txs.push(tx);
            partial_input_rxs.push(rx);
        }
        self.partial_input_txs = partial_input_txs;

        let mut partial_output_txs = Vec::with_capacity(final_concurrency);
        let mut partial_output_rxs = Vec::with_capacity(final_concurrency);
        for _ in 0..final_concurrency {
            let (tx, rx) = mpsc::channel(partial_concurrency);
            partial_output_txs.push(tx);
            partial_output_rxs.push(rx);
        }

        self.inflight_chunk_sync = Some(Arc::new(WaitGroup::new()));

        let is_tracker_enabled =
            self.track_aggregate_memory_usage && EnableTmpStorageOnOOM.load(Ordering::SeqCst);
        let is_parallel_hash_agg_spill_enabled = self.enable_parallel_hashagg_spill;

        let base_ret_type_num = exec::ret_types(self).len();
        // Intermediate result for aggregate functions plus group key column.
        let mut spill_chunk_field_types = Vec::with_capacity(base_ret_type_num + 1);
        for _ in 0..base_ret_type_num {
            spill_chunk_field_types.push(new_field_type(mysql::TypeVarString));
        }
        spill_chunk_field_types.push(new_field_type(mysql::TypeString));

        let init_cap = self.base.base.alloc.init_cap() as usize;
        let max_chunk_size = self.base.base.alloc.max_chunk_size() as usize;
        let fts_for_closure = spill_chunk_field_types.clone();
        let mem_tracker = Arc::clone(&self.mem_tracker);
        let spill_helper = new_spill_helper(
            mem_tracker,
            self.partial_agg_funcs.clone(),
            self.final_agg_funcs.clone(),
            Box::new(move || chunk::new(&fts_for_closure, init_cap, max_chunk_size)),
            spill_chunk_field_types,
        )?;
        let spill_helper = Arc::new(spill_helper);
        self.spill_helper = Some(Arc::clone(&spill_helper));

        if is_tracker_enabled && is_parallel_hash_agg_spill_enabled {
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
            if let Some(stmt_disk) = &ctx.stmt.disk_tracker {
                disk_tracker.attach_to(stmt_disk)?;
            }
            spill_helper.set_disk_tracker(disk_tracker);
            let already_registered = self.parallel_agg_spill_action.is_some();
            let action = self.action_spill();
            if !already_registered {
                let session_tracker = self
                    .session_mem_tracker
                    .clone()
                    .or_else(|| ctx.session_mem_tracker());
                if let Some(session_tracker) = session_tracker {
                    session_tracker.fallback_old_and_set_new_action_for_soft_limit(Some(action));
                }
            }
        }

        self.init_runtime_stats();
        self.init_partial_workers(
            partial_concurrency,
            final_concurrency,
            partial_input_rxs,
            &partial_output_txs,
        )?;
        self.init_final_workers(ctx, final_concurrency, partial_output_rxs)?;
        if self.final_detach.is_none() {
            let mut detach_trackers = vec![Arc::clone(&self.mem_tracker)];
            if let Some(dt) = &self.disk_tracker {
                detach_trackers.push(Arc::clone(dt));
            }
            let fd = FinalDetach::new(detach_trackers, Some(self.alloc.clone()));
            #[cfg(test)]
            let fd = fd.notifying(self.final_detach_gone_tx.take());
            self.final_detach = Some(Arc::new(fd));
        }
        self.parallel_exec_valid = true;
        self.executed = false;
        Ok(())
    }

    /// Reads chunks from the child executor and dispatches them to partial workers.
    /// Returns `(child, input_rx)` so `Close` puts the child back and drains `input_rx`
    /// after partial workers exit (spec §4.3, §4.5).
    // go: HashAggExec.fetchChildData L2 (async task; takes and returns child + input_rx; Notify backpressure + BlockingPool spill offload; ordered cleanup matching Go defer; no failpoint)
    #[allow(clippy::too_many_arguments)]
    async fn fetch_child_data(
        ctx: ExecCtx,
        mut child: Box<dyn Executor>,
        mut prefetched: VecDeque<Chunk>,
        mut input_rx: mpsc::Receiver<HashAggInput>,
        mut partial_input_txs: Vec<mpsc::Sender<Chunk>>,
        partial_spill_handles: Vec<PartialSpillHandle>,
        mut finish_rx: watch::Receiver<bool>,
        final_output_tx: mpsc::Sender<AfFinalResult>,
        mem_tracker: Arc<Tracker>,
        inflight_chunk_sync: Arc<WaitGroup>,
        spill_helper: Arc<ParallelHashAggSpillHelper>,
        wait_group: Arc<WaitGroup>,
        final_detach: Option<Weak<FinalDetach>>,
    ) -> (Box<dyn Executor>, mpsc::Receiver<HashAggInput>) {
        let wg_guard = DoneGuard(wait_group);

        let res = tidb_base::panic_guard::catch_unwind_future(async {
            loop {
                if !spill_helper.wait_for_the_end_of_spill(&mut finish_rx).await {
                    return;
                }
                if Self::spill_if_need(
                    &ctx,
                    &partial_spill_handles,
                    &inflight_chunk_sync,
                    &spill_helper,
                    &final_output_tx,
                    &mut finish_rx,
                    final_detach.as_ref(),
                )
                .await
                {
                    return;
                }

                let input = tokio::select! {
                    _ = wait_finish(&mut finish_rx) => return,
                    res = input_rx.recv() => match res {
                        Some(inp) => inp,
                        None => return,
                    },
                };
                let mut chk = input.chk;
                let worker_idx = input.worker_idx;

                let m_size = chk.memory_usage();
                if Self::spill_if_need(
                    &ctx,
                    &partial_spill_handles,
                    &inflight_chunk_sync,
                    &spill_helper,
                    &final_output_tx,
                    &mut finish_rx,
                    final_detach.as_ref(),
                )
                .await
                {
                    let _ = mem_tracker.consume(-m_size);
                    return;
                }

                if let Some(pre) = prefetched.pop_front() {
                    chk = pre;
                } else if let Err(err) = exec::next(&ctx, child.as_mut(), &mut chk).await {
                    spill_helper.set_error();
                    tokio::select! {
                        _ = wait_finish(&mut finish_rx) => {}
                        _ = final_output_tx.send(AfFinalResult::err(err)) => {}
                    }
                    let _ = mem_tracker.consume(-m_size);
                    return;
                }

                if chk.num_rows() == 0 {
                    let _ = mem_tracker.consume(-m_size);
                    return;
                }

                let new_size = chk.memory_usage();
                if let Err(err) = mem_tracker.consume(new_size - m_size) {
                    spill_helper.set_error();
                    // Quota action error in task is treated like Go's panic (spec §4.5).
                    recovery_hash_agg(&final_output_tx, Box::new(err), None).await;
                    let _ = mem_tracker.consume(-new_size);
                    return;
                }

                inflight_chunk_sync.add(1);
                let sent = tokio::select! {
                    _ = wait_finish(&mut finish_rx) => false,
                    res = partial_input_txs[worker_idx].send(chk) => res.is_ok(),
                };
                if !sent {
                    inflight_chunk_sync.done();
                    let _ = mem_tracker.consume(-new_size);
                    return;
                }

                if Self::spill_if_need(
                    &ctx,
                    &partial_spill_handles,
                    &inflight_chunk_sync,
                    &spill_helper,
                    &final_output_tx,
                    &mut finish_rx,
                    final_detach.as_ref(),
                )
                .await
                {
                    return;
                }
            }
        })
        .await;

        // Ordered cleanup matching Go's defer (spec §4.5):
        // 1. Recover panic -> mark spill_helper errored and send to finalOutputCh.
        if let Err((payload, bt)) = res {
            spill_helper.set_error();
            recovery_hash_agg(&final_output_tx, payload, bt).await;
        }
        // 2. Wait for all in-flight chunks to finish in partial workers.
        inflight_chunk_sync.wait().await;
        // 3. Spill remaining partial worker data and transfer 256-partition disk handles to
        //    spillHelper before closing partialInputChs so final workers observe spilled files.
        if !spill_helper.is_no_spill() && !spill_helper.check_error() && !*finish_rx.borrow() {
            Self::spill(
                &ctx,
                &partial_spill_handles,
                &spill_helper,
                &final_output_tx,
                &mut finish_rx,
                final_detach.as_ref(),
            )
            .await;

            if !spill_helper.check_error() {
                for handle in &partial_spill_handles {
                    let disks = handle.take_spilled_chunks_io();
                    if !disks.is_empty() {
                        spill_helper.add_list_in_disks(disks);
                    }
                }
            }
        }
        // 4. Close any leftover per-worker disk handles (error / early-stop path).
        for handle in &partial_spill_handles {
            handle.close_remaining_spilled_chunks_io();
        }
        // 5. Close all partialInputChs by dropping their senders.
        partial_input_txs.clear();
        // 6. waitGroup.Done().
        drop(wg_guard);

        (child, input_rx)
    }

    // go: HashAggExec.spillIfNeed L2 (async wait on inflightChunkSync; calls BlockingPool-offloaded spill)
    async fn spill_if_need(
        ctx: &ExecCtx,
        partial_spill_handles: &[PartialSpillHandle],
        inflight_chunk_sync: &WaitGroup,
        spill_helper: &Arc<ParallelHashAggSpillHelper>,
        final_output_tx: &mpsc::Sender<AfFinalResult>,
        finish_rx: &mut watch::Receiver<bool>,
        final_detach: Option<&Weak<FinalDetach>>,
    ) -> bool {
        if spill_helper.check_error() {
            return true;
        }

        if !spill_helper.check_need_spill() {
            return false;
        }

        // Wait for the finish of all partial workers.
        inflight_chunk_sync.wait().await;
        Self::spill(
            ctx,
            partial_spill_handles,
            spill_helper,
            final_output_tx,
            finish_rx,
            final_detach,
        )
        .await;
        spill_helper.check_error()
    }

    /// Spills every partial worker's accumulated groups into 256 partitioned `DataInDiskByChunks`
    /// files in parallel on `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`.
    // go: HashAggExec.spill L2 (parallel BlockingPool offload per partial worker with pre-spawn SpillEndGuard and FinalDetach shares [M-GO, M-WG, N3 §3.6])
    async fn spill(
        ctx: &ExecCtx,
        partial_spill_handles: &[PartialSpillHandle],
        spill_helper: &Arc<ParallelHashAggSpillHelper>,
        final_output_tx: &mpsc::Sender<AfFinalResult>,
        finish_rx: &mut watch::Receiver<bool>,
        final_detach: Option<&Weak<FinalDetach>>,
    ) {
        struct SpillEndGuard(Arc<ParallelHashAggSpillHelper>);
        impl Drop for SpillEndGuard {
            // glue: Go defer e.spillHelper.setSpillTriggered() (panic- and cancel-safe)
            fn drop(&mut self) {
                self.0.set_spill_triggered();
            }
        }

        struct AbortHandlesOnDrop(Vec<JoinHandle<Owned<Result<(), Error>>>>);
        impl Drop for AbortHandlesOnDrop {
            // glue: cancel spawned spill wrapper tasks if fetch_child_data is aborted mid-spill
            fn drop(&mut self) {
                for h in &self.0 {
                    h.abort();
                }
            }
        }

        spill_helper.set_in_spilling();
        let end_guard = Arc::new(SpillEndGuard(Arc::clone(spill_helper)));
        let spill_detach = final_detach.and_then(Weak::upgrade);

        let spawner = TaskSpawner {
            pool: ctx.pool.clone(),
        };
        let mut handles = AbortHandlesOnDrop(Vec::with_capacity(partial_spill_handles.len()));
        for handle in partial_spill_handles {
            let handle = handle.clone();
            let ctx = ctx.clone();
            let guard = Arc::clone(&end_guard);
            let task_detach = spill_detach.clone();
            let blocking_detach = spill_detach.clone();
            handles.0.push(spawner.spawn(
                "hash agg spill worker",
                OwnedTask::new(
                    async move {
                        let killer = Arc::clone(&ctx.killer);
                        let owned = spawn_spill_blocking(&ctx, move || {
                            let final_detach = blocking_detach;
                            let res = {
                                let _guard = guard;
                                let handle = handle;
                                let killer = killer;
                                handle.spill_data_to_disk(&killer)
                            };
                            Owned::new(res, final_detach)
                        })
                        .await?;
                        owned.into_value()
                    },
                    task_detach,
                ),
            ));
        }
        drop(end_guard);

        while let Some(h) = handles.0.first_mut() {
            let res = h.await;
            handles.0.remove(0);
            let err = match res {
                Ok(owned) => match owned.into_value() {
                    Ok(()) => continue,
                    Err(err) => err,
                },
                Err(join_err) => Error::plain(format!(
                    "parallel hash agg spill worker did not complete: {join_err}"
                )),
            };
            spill_helper.set_error();
            tokio::select! {
                _ = wait_finish(finish_rx) => {}
                _ = final_output_tx.send(AfFinalResult::err(err)) => {}
            }
        }
    }

    /// Waits for all partial workers to finish (their `output_txs` drop with them, closing
    /// `partialOutputChs`; remaining `inputCh` chunks are drained once the fetcher returns
    /// `input_rx` in `Close`, spec §4.3 item 2).
    // go: HashAggExec.waitPartialWorkerAndCloseOutputChs L2 (partialOutputChs close on sender drop; inputCh drained in Close after fetcher returns input_rx [M-CH, M-WG])
    async fn wait_partial_worker_and_close_output_chs(wait_group: Arc<WaitGroup>) {
        wait_group.wait().await;
    }

    /// Waits for fetcher, partial, and final workers, then drops the final sender of
    /// `finalOutputCh` so `parallelExec` / `Close` observes channel closure.
    // go: HashAggExec.waitAllWorkersAndCloseFinalOutputCh L2 (drops final_output_tx to close mpsc channel [M-CH, M-WG])
    async fn wait_all_workers_and_close_final_output_ch(
        wait_groups: Vec<Arc<WaitGroup>>,
        final_output_tx: mpsc::Sender<AfFinalResult>,
    ) {
        for wg in &wait_groups {
            wg.wait().await;
        }
        drop(final_output_tx);
    }

    // go: HashAggExec.prepare4ParallelExec L2 (spawns tasks on ExecCtx.pool / current runtime; saves JoinHandles for Close/Drop [M-GO, M-WG])
    fn prepare4_parallel_exec(&mut self, ctx: &ExecCtx, prefetched: VecDeque<Chunk>) {
        let spawner = TaskSpawner {
            pool: ctx.pool.clone(),
        };

        let fetch_child_worker_wg = Arc::new(WaitGroup::new());
        fetch_child_worker_wg.add(1);

        let mut children = self.base.base.meta.take_all_children();
        let child = children.remove(0);
        self.base.base.meta.set_all_children(children);

        let input_rx = self
            .input_rx
            .take()
            .expect("initForParallelExec initialized inputCh");
        // Drop HashAggExec's own sender so inputCh closes once all partial workers finish.
        self.input_tx = None;

        let partial_input_txs = std::mem::take(&mut self.partial_input_txs);
        let partial_spill_handles = self.partial_spill_handles.clone();
        let final_detach = self.final_detach.clone();
        let finish_rx = self
            .finish_rx
            .take()
            .expect("initForParallelExec initialized finishCh");
        let final_output_tx = self
            .final_output_tx
            .take()
            .expect("initForParallelExec initialized finalOutputCh");
        let mem_tracker = Arc::clone(&self.mem_tracker);
        let inflight_chunk_sync = Arc::clone(
            self.inflight_chunk_sync
                .as_ref()
                .expect("initForParallelExec initialized inflightChunkSync"),
        );
        let spill_helper = Arc::clone(
            self.spill_helper
                .as_ref()
                .expect("initForParallelExec initialized spillHelper"),
        );

        let final_detach_weak = final_detach.as_ref().map(Arc::downgrade);
        let fetcher_fut = Self::fetch_child_data(
            ctx.clone(),
            child,
            prefetched,
            input_rx,
            partial_input_txs,
            partial_spill_handles,
            finish_rx,
            final_output_tx.clone(),
            mem_tracker,
            inflight_chunk_sync,
            spill_helper,
            Arc::clone(&fetch_child_worker_wg),
            final_detach_weak.clone(),
        );
        let fetcher_handle = spawner.spawn(
            "hash agg fetcher",
            OwnedTask::new(fetcher_fut, final_detach.clone()),
        );
        self.tasks.fetcher = Some(fetcher_handle);

        let partial_workers = std::mem::take(&mut self.partial_workers);
        let final_workers = std::mem::take(&mut self.final_workers);
        let final_concurrency = final_workers.len();

        let partial_worker_wg = Arc::new(WaitGroup::new());
        partial_worker_wg.add(partial_workers.len() as i64);
        let partial_start = Instant::now();
        for worker in partial_workers {
            let fut = worker.run(
                ctx.clone(),
                Arc::clone(&partial_worker_wg),
                final_concurrency,
                final_detach_weak.clone(),
            );
            let h = spawner.spawn(
                "hash agg partial worker",
                OwnedTask::new(fut, final_detach.clone()),
            );
            self.tasks.partial_workers.push(h);
        }

        let stats_for_partial = self.stats.clone();
        let partial_wg_for_aux = Arc::clone(&partial_worker_wg);
        self.tasks
            .aux_tasks
            .push(spawner.spawn("hash agg partial waiter", async move {
                Self::wait_partial_worker_and_close_output_chs(partial_wg_for_aux).await;
                if let Some(stats) = stats_for_partial {
                    stats
                        .partial_wall_time
                        .fetch_add(partial_start.elapsed().as_nanos() as i64, Ordering::SeqCst);
                }
            }));

        let final_worker_wg = Arc::new(WaitGroup::new());
        final_worker_wg.add(final_workers.len() as i64);
        let final_start = Instant::now();
        for worker in final_workers {
            let fut = worker.run(
                Arc::clone(&final_worker_wg),
                Arc::clone(&partial_worker_wg),
                final_detach_weak.clone(),
            );
            let h = spawner.spawn(
                "hash agg final worker",
                OwnedTask::new(fut, final_detach.clone()),
            );
            self.tasks.final_workers.push(h);
        }

        let stats_for_final = self.stats.clone();
        let final_wg_for_aux = Arc::clone(&final_worker_wg);
        self.tasks
            .aux_tasks
            .push(spawner.spawn("hash agg final waiter", async move {
                final_wg_for_aux.wait().await;
                if let Some(stats) = stats_for_final {
                    stats
                        .final_wall_time
                        .fetch_add(final_start.elapsed().as_nanos() as i64, Ordering::SeqCst);
                }
            }));

        // All workers may send errors to finalOutputCh; close it after every task exits.
        self.tasks.aux_tasks.push(spawner.spawn(
            "hash agg close final output",
            Self::wait_all_workers_and_close_final_output_ch(
                vec![fetch_child_worker_wg, partial_worker_wg, final_worker_wg],
                final_output_tx,
            ),
        ));
    }

    /// Converts a caught inline panic into an `Error` and emits the same warning log as
    /// `recovery_hash_agg` (matching Go `agg_util.go:93`).
    // glue: inline panic recovery matching parallel recovery_hash_agg (M-PANIC)
    fn recover_inline_panic(payload: Box<dyn Any + Send>, bt: Option<String>) -> Error {
        let err = crate::sortexec::sort_util::get_recover_error(payload);
        let stack = bt.unwrap_or_else(|| {
            tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture())
        });
        tidb_base::log_warn!(
            "parallel hash aggregation panicked",
            "error" => &err,
            "stack" => &stack,
        );
        err
    }

    /// Adaptive shell-level dispatch for parallel-configured `HashAggExec` (`rs-native-opt`,
    /// #658; Rule 14: all aggregation state stays in [`HashAggPartialCore`] and
    /// [`HashAggFinalCore`]): probes up to 2 chunks from `child` before allocating parallel
    /// channels/workers.
    /// - 0 chunks: emits `default_val` (if any) with zero tasks/channels and records `P` partial
    ///   (`task_num = 0`) and `C` final (`task_num = 1` each) worker stats matching Go.
    /// - 1 chunk: aggregates inline via [`HashAggPartialCore`] into `C = final_concurrency`
    ///   partitions (using the exact same hash/partition kernel as parallel workers) and drains
    ///   each partition lazily through [`HashAggFinalCore`] (`final_agg_funcs`), preserving Go's
    ///   exact per-partition chunk boundaries (`loops`) and `HashAggRuntimeStats`. If the
    ///   Open-registered `HashAggSpillSlot` signals a soft-limit spill mid-chunk, drops the
    ///   inline tables and promotes cleanly to the full parallel spill pipeline with `chk1`
    ///   intact.
    /// - Two or more chunks: initializes and starts the full parallel pipeline with the
    ///   prefetched chunks fed into `fetch_child_data`.
    // glue: <=1-chunk partitioned inline fast path shell dispatch (Rule 14)
    async fn try_inline_or_promote_parallel(
        &mut self,
        ctx: &ExecCtx,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        ctx.checkpoint().await?;
        let mut chk1 = exec::try_new_cache_chunk(self.base.base.meta.children(0).as_ref());
        match tidb_base::panic_guard::catch_unwind_future(exec::next(
            ctx,
            self.base.base.meta.children(0).as_mut(),
            &mut chk1,
        ))
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err((payload, bt)) => return Err(Self::recover_inline_panic(payload, bt)),
        }

        if chk1.num_rows() == 0 {
            // Count the probe chunk as the 1-chunk path does, so the statement's peak memory
            // (`Mem_max`, `MAX_MEM`) is not 0 on empty input.
            let chk1_mem = chk1.memory_usage();
            self.mem_tracker.consume(chk1_mem)?;
            let _ = self.mem_tracker.consume(-chk1_mem);
            self.inline_fast_path = true;
            self.is_child_return_empty = true;
            self.is_child_drained = true;
            self.prepared = true;
            self.executed = true;
            if let Some(default_val) = &self.default_val {
                req.append(default_val, 0, 1);
            }
            if let Some(stats) = self.stats.as_mut().and_then(Arc::get_mut) {
                stats.partial_stats = (0..self.partial_concurrency)
                    .map(|_| Arc::new(AggWorkerStat::default()))
                    .collect();
                // Each final worker calls `update_exec_time` once in `send_final_result` even
                // when all partitions are empty, yielding `final_worker.task_num = C`.
                stats.final_stats = (0..self.final_concurrency)
                    .map(|_| Arc::new(AggWorkerStat::new(1, 0, 0, 0)))
                    .collect();
            }
            return Ok(());
        }

        ctx.checkpoint().await?;
        let mut chk2 = exec::try_new_cache_chunk(self.base.base.meta.children(0).as_ref());
        match tidb_base::panic_guard::catch_unwind_future(exec::next(
            ctx,
            self.base.base.meta.children(0).as_mut(),
            &mut chk2,
        ))
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err((payload, bt)) => return Err(Self::recover_inline_panic(payload, bt)),
        }
        if chk2.num_rows() > 0 {
            self.init_for_parallel_exec(ctx)?;
            self.prepared = true;
            self.prepare4_parallel_exec(ctx, VecDeque::from([chk1, chk2]));
            return self.parallel_exec(ctx, req).await;
        }

        // Exact 1 chunk: aggregate inline via HashAggPartialCore across `C = final_concurrency`
        // partitions, promoting cleanly to parallel spill if the Open-registered soft-limit slot
        // fires mid-chunk.
        let need_promote = Arc::new(AtomicBool::new(false));
        if let Some(slot) = &self.parallel_agg_spill_action {
            slot.bind_inline_promote(Arc::clone(&self.mem_tracker), Arc::clone(&need_promote));
        }

        let chk1_mem = chk1.memory_usage();
        if let Err(err) = self.mem_tracker.consume(chk1_mem) {
            if let Some(slot) = &self.parallel_agg_spill_action {
                slot.clear_target();
            }
            return Err(err);
        }
        if need_promote.load(Ordering::SeqCst) {
            let _ = self.mem_tracker.consume(-chk1_mem);
            if let Some(slot) = &self.parallel_agg_spill_action {
                slot.clear_target();
            }
            self.init_for_parallel_exec(ctx)?;
            self.prepared = true;
            self.prepare4_parallel_exec(ctx, VecDeque::from([chk1]));
            return self.parallel_exec(ctx, req).await;
        }

        let partial_start = self.stats.is_some().then(Instant::now);
        let partial_result_num_in_row = {
            let length = self.partial_agg_funcs.len();
            if length == 1 {
                1
            } else {
                length + (length & 1)
            }
        };
        let mut partial_core = HashAggPartialCore {
            eval_ctx: Arc::clone(&self.eval_ctx),
            enable_vectorized_expression: self.enable_vectorized_expression,
            partial_results_buffer: Vec::with_capacity(chk1.num_rows()),
            partial_result_num_in_row,
            partial_results_map: Partitions::new_in(
                &self.kernel,
                self.final_concurrency,
                self.col_alloc(),
            ),
            group_by_items: self.group_by_items.clone(),
            group_key_buf: Vec::new(),
            eval_state: self.eval_state.clone(),
            rpn: std::mem::take(&mut self.rpn),
        };

        let final_concurrency = self.final_concurrency;
        let agg_partial = AggCtx {
            agg_funcs: &self.partial_agg_funcs,
            alloc: &self.alloc,
            mem_tracker: &self.mem_tracker,
        };
        let update_res =
            tidb_base::panic_guard::catch_unwind_capture(std::panic::AssertUnwindSafe(|| {
                partial_core.update_partial_result(ctx, &chk1, &agg_partial, final_concurrency)
            }));
        self.rpn = std::mem::take(&mut partial_core.rpn);

        let update_err = match update_res {
            Ok(Ok(())) => None,
            Ok(Err(CoreErr::Regular(err) | CoreErr::MemQuota(err))) => Some(err),
            Err((payload, bt)) => Some(Self::recover_inline_panic(payload, bt)),
        };

        if let Some(slot) = &self.parallel_agg_spill_action {
            slot.clear_target();
        }

        if let Some(err) = update_err {
            drop(partial_core);
            self.alloc.flush();
            let _ = self.mem_tracker.consume(-chk1_mem);
            return Err(err);
        }

        if need_promote.load(Ordering::SeqCst) {
            drop(partial_core);
            self.alloc.flush();
            let _ = self.mem_tracker.consume(-chk1_mem);
            self.init_for_parallel_exec(ctx)?;
            self.prepared = true;
            self.prepare4_parallel_exec(ctx, VecDeque::from([chk1]));
            return self.parallel_exec(ctx, req).await;
        }

        let partitions = VecDeque::from(partial_core.take_partitions());
        drop(partial_core);
        drop(chk1);
        let _ = self.mem_tracker.consume(-chk1_mem);

        if let Some(t0) = partial_start {
            let elapsed = t0.elapsed().as_nanos() as i64;
            if let Some(stats) = self.stats.as_mut().and_then(Arc::get_mut) {
                let mut partial_stats = Vec::with_capacity(self.partial_concurrency);
                for i in 0..self.partial_concurrency {
                    let st = Arc::new(AggWorkerStat::default());
                    if i == 0 {
                        st.task_num.store(1, Ordering::Relaxed);
                        st.exec_time.store(elapsed, Ordering::Relaxed);
                        st.worker_time.store(elapsed, Ordering::Relaxed);
                    }
                    partial_stats.push(st);
                }
                stats.partial_wall_time.store(elapsed, Ordering::SeqCst);
                stats.partial_stats = partial_stats;
                stats.final_stats = (0..self.final_concurrency)
                    .map(|_| Arc::new(AggWorkerStat::default()))
                    .collect();
            }
        }

        let cur_core = HashAggFinalCore::new_in(self.col_alloc(), &self.kernel);
        if let KernelCtx::Compare(c) = &self.kernel {
            // `HashAggFinalCore::new_in` registered 1 final worker; register the remaining
            // `C - 1` partitions so compare-mode statement group-count checking triggers on the
            // final partition identically to parallel final workers.
            for _ in 1..self.final_concurrency {
                c.register_final_worker();
            }
        }
        self.inline_partitions = Some(InlinePartitionState {
            partitions,
            cur_core,
            cur_emit: None,
            next_partition_idx: 0,
        });
        self.inline_fast_path = true;
        self.is_child_return_empty = false;
        self.is_child_drained = true;
        self.prepared = true;
        self.inline_fast_path_next(req)
    }

    /// Emits the next non-empty partition chunk from [`InlinePartitionState`] using
    /// [`HashAggFinalCore`] and `final_agg_funcs` for the `<= 1 chunk` inline fast path of a
    /// parallel-configured `HashAggExec` (`rs-native-opt`, #658).
    // glue: partitioned emit step of <=1-chunk inline fast path (Rule 14)
    fn inline_fast_path_next(&mut self, req: &mut Chunk) -> Result<(), Error> {
        if self.executed {
            return Ok(());
        }
        let Some(state) = self.inline_partitions.as_mut() else {
            self.executed = true;
            return Ok(());
        };

        // Match parallel `HashAggFinalWorker`'s holder chunk (`max_chunk_size` required rows) so
        // per-partition chunk boundaries and `loops` match Go even when callers pass an initial
        // `init_cap` chunk (e.g. `required_rows = 32`).
        let max_chunk_size = self.base.base.alloc.max_chunk_size() as usize;
        let orig_required = req.required_rows();
        req.set_required_rows(max_chunk_size as isize, max_chunk_size);
        let res = Self::inline_emit_next_partition(
            state,
            req,
            &self.final_agg_funcs,
            &*self.eval_ctx,
            &self.alloc,
            self.stats.as_ref(),
        );
        req.set_required_rows(orig_required as isize, max_chunk_size);

        let done = res?;
        if done {
            self.executed = true;
            self.inline_partitions = None;
            self.alloc.flush();
        }
        Ok(())
    }

    // glue: inner partition drain loop for inline_fast_path_next
    fn inline_emit_next_partition(
        state: &mut InlinePartitionState,
        req: &mut Chunk,
        final_agg_funcs: &[Option<Arc<dyn AggFunc>>],
        eval_ctx: &dyn tidb_expression::context::EvalContext,
        alloc: &tidb_memory::TrackedAlloc,
        stats: Option<&Arc<HashAggRuntimeStats>>,
    ) -> Result<bool, Error> {
        loop {
            if let Some(emit_src) = state.cur_emit.as_mut() {
                let p_idx = state.next_partition_idx - 1;
                let t0 = stats.is_some().then(Instant::now);
                let emit_res = tidb_base::panic_guard::catch_unwind_capture(
                    std::panic::AssertUnwindSafe(|| {
                        state.cur_core.emit_step(
                            emit_src,
                            req,
                            usize::MAX,
                            final_agg_funcs,
                            eval_ctx,
                        )
                    }),
                );
                let (_, full) = match emit_res {
                    Ok(Ok(v)) => v,
                    Ok(Err(err)) => return Err(err),
                    Err((payload, bt)) => return Err(Self::recover_inline_panic(payload, bt)),
                };
                if let Some(t0) = t0 {
                    let elapsed = t0.elapsed().as_nanos() as i64;
                    if let Some(stats) = stats {
                        stats.final_wall_time.fetch_add(elapsed, Ordering::SeqCst);
                        if let Some(st) = stats.final_stats.get(p_idx) {
                            st.exec_time.fetch_add(elapsed, Ordering::Relaxed);
                            st.worker_time.fetch_add(elapsed, Ordering::Relaxed);
                        }
                    }
                }
                if emit_src.len() == 0 {
                    state.cur_emit = None;
                    state.cur_core.clear_and_shrink();
                }
                if req.num_rows() > 0 || full {
                    return Ok(false);
                }
            }

            let Some(table) = state.partitions.pop_front() else {
                return Ok(true);
            };
            let p_idx = state.next_partition_idx;
            state.next_partition_idx += 1;

            // Every partition runs its final step (`task_num += 1`), matching
            // `HashAggFinalWorker::send_final_result` which records `update_exec_time` once per
            // final worker even when the partition is empty.
            if let Some(stats) = stats
                && let Some(st) = stats.final_stats.get(p_idx)
            {
                st.task_num.fetch_add(1, Ordering::Relaxed);
            }

            let t0 = stats.is_some().then(Instant::now);
            let _ = state.cur_core.begin_merge(table);
            let emit_src = state.cur_core.take_groups(ColAlloc::Tracked(alloc.clone()));
            if emit_src.len() == 0 {
                if let Some(t0) = t0 {
                    let elapsed = t0.elapsed().as_nanos() as i64;
                    if let Some(stats) = stats {
                        stats.final_wall_time.fetch_add(elapsed, Ordering::SeqCst);
                        if let Some(st) = stats.final_stats.get(p_idx) {
                            st.exec_time.fetch_add(elapsed, Ordering::Relaxed);
                            st.worker_time.fetch_add(elapsed, Ordering::Relaxed);
                        }
                    }
                }
                continue;
            }
            state.cur_emit = Some(emit_src);
        }
    }

    /// Executes hash aggregation in parallel using one fetcher, P partial workers, and F
    /// final workers.
    // go: HashAggExec.parallelExec L2 (async mpsc recv; no failpoint)
    async fn parallel_exec(&mut self, ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        if !self.prepared {
            self.prepared = true;
            self.prepare4_parallel_exec(ctx, VecDeque::new());
        }

        if self.executed {
            return Ok(());
        }

        loop {
            let result = self
                .final_output_rx
                .as_mut()
                .expect("initForParallelExec initialized finalOutputCh")
                .recv()
                .await;
            let Some(result) = result else {
                self.executed = true;
                if self.is_child_return_empty
                    && let Some(default_val) = &self.default_val
                {
                    chk.append(default_val, 0, 1);
                }
                return Ok(());
            };
            if let Some(err) = result.err {
                return Err(err);
            }
            let mut result_chk = result.chk.expect("non-error AfFinalResult carries a chunk");
            chk.swap_columns(&mut result_chk);
            result_chk.reset();

            // Return the chunk so the final worker can reuse it.
            if let Some(give_back_tx) = result.give_back_tx {
                let _ = give_back_tx.send(result_chk).await;
            }
            if chk.num_rows() > 0 {
                self.is_child_return_empty = false;
                return Ok(());
            }
        }
    }

    /// unparallelExec executes hash aggregation algorithm in single thread.
    // go: HashAggExec.unparallelExec L2 (A1: TrackedAlloc checkpoint instead of memDelta Consume; guards against Next after interrupted blocking spill)
    async fn unparallel_exec(&mut self, ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        if self.child_result.is_none()
            || self.tmp_chk_for_spill.is_none()
            || self.data_in_disk.is_none()
        {
            return Err(Error::plain(
                "HashAggExec unparallel spill was interrupted and cannot resume",
            ));
        }
        loop {
            if self.prepared {
                let agg = AggCtx {
                    agg_funcs: &self.partial_agg_funcs,
                    alloc: &self.alloc,
                    mem_tracker: &self.mem_tracker,
                };
                if self.unparallel_core.emit(chk, &agg, &*self.eval_ctx)? {
                    return Ok(());
                }
                self.reset_spill_mode();
            }
            if self.executed {
                return Ok(());
            }
            self.execute(ctx).await?;
            let group_count = self.unparallel_core.group_count();
            if group_count == 0 && self.group_by_items.is_empty() {
                // If no groupby and no data, we should add an empty group.
                // For example:
                // "select count(c) from t;" should return one row [0]
                // "select count(c) from t group by c1;" should return empty result set.
                let alloc = self.col_alloc();
                self.unparallel_core.add_empty_group(alloc);
                self.checkpoint_mem()?;
            }
            self.prepared = true;
        }
    }

    // go: HashAggExec.resetSpillMode L2 (A1: drops old tracked containers and flushes without OOM checkpoint, matching Go ReplaceBytesUsed)
    fn reset_spill_mode(&mut self) {
        self.unparallel_core.rewind();
        self.drop_unparallel_tracked_state();
        let alloc = self.col_alloc();
        self.unparallel_core.reset(alloc, &self.kernel);
        self.prepared = false;
        let num_chunks = self
            .data_in_disk
            .as_ref()
            .expect("Open initialized dataInDisk")
            .num_chunks();
        // No data is spilling again, all data have been processed.
        self.executed = self.num_of_spilled_chks == num_chunks;
        self.num_of_spilled_chks = num_chunks;
        self.alloc.flush();
        self.in_spill_mode.store(0, Ordering::SeqCst);
    }

    /// execute fetches Chunks from src and updates each aggregate function for each row in Chunk.
    // go: HashAggExec.execute L2 (A1: TrackedAlloc checkpoint; blocking disk spill offloaded via BlockingPool; defer flush of tmpChkForSpill on Ok; no failpoints)
    async fn execute(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let mut res = self.execute_loop(ctx).await;
        if res.is_ok()
            && let Some(tmp) = self.tmp_chk_for_spill.take()
        {
            if tmp.num_rows() > 0 {
                let data_in_disk = Arc::clone(
                    self.data_in_disk
                        .as_ref()
                        .expect("Open initialized dataInDisk"),
                );
                let detach = self.final_detach.clone();
                match spawn_spill_blocking(ctx, move || {
                    let final_detach = detach;
                    let out = {
                        let data_in_disk = data_in_disk;
                        let r = data_in_disk.add(&tmp);
                        (r, tmp)
                    };
                    Owned::new(out, final_detach)
                })
                .await
                {
                    Ok(owned) => {
                        let (add_res, mut tmp_back) = owned.into_value();
                        tmp_back.reset();
                        self.tmp_chk_for_spill = Some(tmp_back);
                        res = add_res;
                    }
                    Err(err) => {
                        res = Err(err);
                    }
                }
            } else {
                self.tmp_chk_for_spill = Some(tmp);
            }
        }
        res
    }

    // glue: body of HashAggExec.execute so the deferred spill flush runs on every Ok return
    async fn execute_loop(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        loop {
            ctx.checkpoint().await?;
            let m_size = self
                .child_result
                .as_ref()
                .expect(CHILD_RESULT)
                .memory_usage();
            self.get_next_chunk(ctx).await?;
            let new_size = self
                .child_result
                .as_ref()
                .expect(CHILD_RESULT)
                .memory_usage();
            self.mem_tracker.consume(new_size - m_size)?;

            let num_rows = self.child_result.as_ref().expect(CHILD_RESULT).num_rows();
            // no more data.
            if num_rows == 0 {
                return Ok(());
            }

            let mut sel: Vec<usize> = Vec::with_capacity(num_rows);
            let child_ref = self.child_result.as_ref().expect(CHILD_RESULT);
            let agg = AggCtx {
                agg_funcs: &self.partial_agg_funcs,
                alloc: &self.alloc,
                mem_tracker: &self.mem_tracker,
            };
            self.unparallel_core.update_chunk(
                ctx,
                child_ref,
                &self.group_by_items,
                self.enable_vectorized_expression,
                &mut self.rpn,
                &self.in_spill_mode,
                &agg,
                &*self.eval_ctx,
                &self.eval_state,
                &mut sel,
            )?;

            // spill unprocessed data when exceeded.
            if !sel.is_empty() {
                let is_full_chk = sel.len() == sel.capacity();
                self.child_result
                    .as_mut()
                    .expect(CHILD_RESULT)
                    .set_sel(Some(sel));
                self.spill_unprocessed_data(ctx, is_full_chk).await?;
            }

            self.checkpoint_mem()?;
        }
    }

    // go: HashAggExec.spillUnprocessedData L2 (blocking DataInDiskByChunks.Add offloaded via BlockingPool)
    async fn spill_unprocessed_data(
        &mut self,
        ctx: &ExecCtx,
        is_full_chk: bool,
    ) -> Result<(), Error> {
        let data_in_disk = Arc::clone(
            self.data_in_disk
                .as_ref()
                .expect("Open initialized dataInDisk"),
        );
        if is_full_chk {
            let child_result = self.child_result.take().expect(CHILD_RESULT);
            let detach = self.final_detach.clone();
            let (add_res, child_back) = spawn_spill_blocking(ctx, move || {
                let final_detach = detach;
                let out = {
                    let data_in_disk = data_in_disk;
                    let r = data_in_disk.add(&child_result);
                    (r, child_result)
                };
                Owned::new(out, final_detach)
            })
            .await?
            .into_value();
            self.child_result = Some(child_back);
            return add_res;
        }
        let num_rows = self.child_result.as_ref().expect(CHILD_RESULT).num_rows();
        for i in 0..num_rows {
            let is_full = {
                let child_result = self.child_result.as_ref().expect(CHILD_RESULT);
                let tmp = self
                    .tmp_chk_for_spill
                    .as_mut()
                    .expect("Open initialized tmpChkForSpill");
                tmp.append_row(child_result.get_row(i));
                tmp.is_full()
            };
            if is_full {
                let tmp = self
                    .tmp_chk_for_spill
                    .take()
                    .expect("Open initialized tmpChkForSpill");
                let disk = Arc::clone(&data_in_disk);
                let detach = self.final_detach.clone();
                let (add_res, mut tmp_back) = spawn_spill_blocking(ctx, move || {
                    let final_detach = detach;
                    let out = {
                        let disk = disk;
                        let r = disk.add(&tmp);
                        (r, tmp)
                    };
                    Owned::new(out, final_detach)
                })
                .await?
                .into_value();
                tmp_back.reset();
                self.tmp_chk_for_spill = Some(tmp_back);
                add_res?;
            }
        }
        Ok(())
    }

    // go: HashAggExec.getNextChunk L2 (blocking DataInDiskByChunks.GetChunk offloaded via BlockingPool)
    async fn get_next_chunk(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let child_result = self.child_result.as_mut().expect(CHILD_RESULT);
        child_result.reset();
        if !self.is_child_drained {
            exec::next(ctx, self.base.base.meta.children(0).as_mut(), child_result).await?;
            if child_result.num_rows() != 0 {
                return Ok(());
            }
            self.is_child_drained = true;
        }
        if self.offset_of_spilled_chks < self.num_of_spilled_chks {
            let data_in_disk = Arc::clone(
                self.data_in_disk
                    .as_ref()
                    .expect("Open initialized dataInDisk"),
            );
            let idx = self.offset_of_spilled_chks;
            let detach = self.final_detach.clone();
            let chk = spawn_spill_blocking(ctx, move || {
                let final_detach = detach;
                let res = {
                    let data_in_disk = data_in_disk;
                    data_in_disk.get_chunk(idx)
                };
                Owned::new(res, final_detach)
            })
            .await?
            .into_value()?;
            self.child_result = Some(chk);
            self.offset_of_spilled_chks += 1;
        }
        Ok(())
    }

    // go: HashAggExec.initRuntimeStats L1
    fn init_runtime_stats(&mut self) {
        if self.base.base.stats.runtime_stats().is_some() {
            let stats = HashAggRuntimeStats {
                partial_concurrency: self.partial_concurrency,
                partial_wall_time: AtomicI64::new(0),
                final_concurrency: self.final_concurrency,
                final_wall_time: AtomicI64::new(0),
                partial_stats: Vec::with_capacity(self.partial_concurrency),
                final_stats: Vec::with_capacity(self.final_concurrency),
            };
            self.stats = Some(Arc::new(stats));
        }
    }

    /// Returns whether parallel HashAgg spill was triggered during execution
    /// (matches Go's `HashAggExec.IsSpillTriggeredForTest`, block `X`).
    // glue: D01.10 SP7 test helper matching Go IsSpillTriggeredForTest
    #[cfg(test)]
    pub(crate) fn is_spill_triggered_for_test(&self) -> bool {
        self.spill_helper.as_ref().is_some_and(|h| !h.is_no_spill())
    }

    /// Tests: whether this parallel-configured `HashAggExec` took the `<= 1 chunk` inline fast
    /// path instead of spawning parallel workers (`#658`).
    #[cfg(test)]
    pub(crate) fn used_inline_fast_path_for_test(&self) -> bool {
        self.inline_fast_path
    }

    /// Tests: eagerly initializes parallel workers/spill handles after `open()` for white-box
    /// tests that lock `partial_spill_handles` without calling `next()`.
    #[cfg(test)]
    pub(crate) fn init_for_parallel_exec_for_test(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.init_for_parallel_exec(ctx)
    }

    /// Tests: returns a receiver notified once this executor's next `FinalDetach` has run
    /// its final zero-and-detach and is being dropped.
    // glue: test hook of FinalDetach
    #[cfg(test)]
    pub(crate) fn on_final_detach_for_test(&mut self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.final_detach_gone_tx = Some(tx);
        rx
    }
}

const CHILD_RESULT: &str = "HashAggExec.Next before Open or after Close (Go: nil chunk)";
