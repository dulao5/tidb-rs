//! go-file: pkg/executor/aggregate/agg_spill.go
//!
//! Spill actions, spill-trigger state machine, and 256-partition disk restore for
//! `HashAggExec` (`D12.3` parts B & C, `D01.10` SP7).
//!
//! - Unparallel: `hasEnoughDataToSpill`, `AggSpillDiskAction.{Action, GetPriority}`.
//! - Parallel: `newSpillHelper`, `parallelHashAggSpillHelper.{close, isSpilledChunksIOEmpty,
//!   getNextPartition, addListInDisks, getListInDisks, setInSpilling, isNoSpill,
//!   setSpillTriggered, checkNeedSpill, setNeedSpill, waitForTheEndOfSpill, checkError,
//!   setError, restoreOnePartition, restoreFromOneSpillFile, processRow}`,
//!   `ParallelAggSpillDiskAction.{Action, actionImpl, GetPriority}`.
//!
//! Replaces Go's blocking `sync.Cond.Wait()` in `ParallelAggSpillDiskAction.actionImpl` with a
//! short `parking_lot::Mutex` + `tokio::sync::Notify` (`D01.10 §3.4(1)(3)`):
//! - `ParallelAggSpillDiskAction::action` never blocks a Tokio worker thread or falls back on
//!   stale pre-spill bytes while `NeedSpill`/`InSpilling` is active.
//! - Partial workers and `fetch_child_data` park at `wait_for_the_end_of_spill(&mut finish_rx).await`
//!   outside `DoneGuard` so peak memory stays below the hard quota under both `Topology::Steal`
//!   and `Topology::NoSteal`.

// Go identifiers for package constants (M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use allocator_api2::vec::Vec as AllocVec;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_in_disk::DataInDiskByChunks;
use tidb_expression::context::EvalContext;
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefSpillPriority};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::{QueryForceDisk, Tracker};
use tidb_parser::types::FieldType;
use tokio::sync::{Notify, watch};

use crate::aggfuncs::{AggFunc, PartialResult};
use crate::final_detach::FinalDetach;

use super::agg_hash_base_worker::wait_finish;
use super::agg_hash_executor::nil_agg_func;
use super::core::GroupTable;
use super::core::faithful::FaithfulGroupTable;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub(crate) enum SpillStatus {
    NoSpill = 0,
    NeedSpill = 1,
    InSpilling = 2,
    SpillTriggered = 3,
}

/// maxSpillTimes indicates how many times the data can spill at most.
pub(crate) const maxSpillTimes: u32 = 10;

/// Number of disk partitions for parallel HashAgg spill.
pub(crate) const spilledPartitionNum: usize = 256;

pub(crate) const spillLogInfo: &str = "memory exceeds quota, set aggregate mode to spill-mode";

struct SpillHelperLock {
    next_partition_idx: isize,
    spilled_chunks_io: Vec<Vec<Arc<DataInDiskByChunks>>>,
    status: SpillStatus,
    closed: bool,
    memory_consumption: i64,
    memory_quota: i64,
}

/// Context passed into [`ParallelHashAggSpillHelper::process_row`] during disk restore.
struct ProcessRowContext<'a> {
    eval_ctx: &'a dyn EvalContext,
    alloc: &'a ColAlloc,
    chunk: &'a Chunk,
    row_pos: usize,
    key_col_pos: usize,
    agg_func_num: usize,
    restored_data: &'a mut FaithfulGroupTable,
    partial_results_restored: &'a mut [Vec<Option<PartialResult>>],
}

/// State machine coordinating parallel HashAgg spill triggers and spilled disk partitions.
pub struct ParallelHashAggSpillHelper {
    lock: Mutex<SpillHelperLock>,
    /// Async wakeup broadcast replacing Go's `sync.Cond` (`D01.10 §3.4(1)`).
    spill_done: Arc<Notify>,

    pub(crate) disk_tracker: Mutex<Option<Arc<Tracker>>>,
    has_error: AtomicBool,

    pub(crate) agg_funcs_for_restoring: Vec<Option<Arc<dyn AggFunc>>>,
    pub(crate) final_worker_agg_funcs: Vec<Option<Arc<dyn AggFunc>>>,
    pub(crate) get_new_spill_chunk_func: Box<dyn Fn() -> Chunk + Send + Sync>,
    pub(crate) spill_chunk_field_types: Vec<FieldType>,
    /// Tests: optional gate invoked inside `restore_one_partition` after restoring a partition.
    #[cfg(test)]
    pub(crate) restore_gate: Mutex<Option<Arc<crate::final_detach::testutil::Gate>>>,
    /// Tests: optional gate invoked inside `PartialSpillHandle::spill_data_to_disk` mid-spill.
    #[cfg(test)]
    pub(crate) spill_gate: Mutex<Option<Arc<crate::final_detach::testutil::Gate>>>,
}

// go: newSpillHelper L2 (tokio::sync::Notify replaces sync.Cond [D01.10 §3.4(1)]; A1 TrackedAlloc replaces manual memTracker)
pub(crate) fn new_spill_helper(
    _tracker: Arc<Tracker>,
    agg_funcs_for_restoring: Vec<Option<Arc<dyn AggFunc>>>,
    final_worker_agg_funcs: Vec<Option<Arc<dyn AggFunc>>>,
    get_new_spill_chunk_func: Box<dyn Fn() -> Chunk + Send + Sync>,
    spill_chunk_field_types: Vec<FieldType>,
) -> Result<ParallelHashAggSpillHelper, Error> {
    if agg_funcs_for_restoring.len() != final_worker_agg_funcs.len() {
        return Err(tidb_base::errors::new_no_stack_error(
            "len(aggFuncsForRestoring) != len(finalWorkerAggFuncs)",
        ));
    }

    Ok(ParallelHashAggSpillHelper {
        lock: Mutex::new(SpillHelperLock {
            next_partition_idx: (spilledPartitionNum as isize) - 1,
            spilled_chunks_io: (0..spilledPartitionNum).map(|_| Vec::new()).collect(),
            status: SpillStatus::NoSpill,
            closed: false,
            memory_consumption: 0,
            memory_quota: 0,
        }),
        spill_done: Arc::new(Notify::new()),
        disk_tracker: Mutex::new(None),
        has_error: AtomicBool::new(false),
        agg_funcs_for_restoring,
        final_worker_agg_funcs,
        get_new_spill_chunk_func,
        spill_chunk_field_types,
        #[cfg(test)]
        restore_gate: Mutex::new(None),
        #[cfg(test)]
        spill_gate: Mutex::new(None),
    })
}

impl ParallelHashAggSpillHelper {
    /// Marks the spill helper closed, wakes any waiting tasks, and returns any spilled disk
    /// containers so the caller can skip `spawn_blocking` when nothing was spilled (`#658`).
    // go: parallelHashAggSpillHelper.close L2 (marks closed, wakes waiters, returns spilled disk containers for optional blocking close)
    pub(crate) fn close_and_take_spilled_io(&self) -> Vec<Vec<Arc<DataInDiskByChunks>>> {
        let ios = {
            let mut lock = self.lock.lock();
            lock.closed = true;
            std::mem::replace(
                &mut lock.spilled_chunks_io,
                (0..spilledPartitionNum).map(|_| Vec::new()).collect(),
            )
        };
        self.spill_done.notify_waiters();
        ios
    }

    /// Closes and detaches disk trackers for spilled containers taken by
    /// [`Self::close_and_take_spilled_io`].
    // glue: blocking disk close helper offloaded only when spilled_chunks_io is non-empty
    pub(crate) fn close_spilled_io(ios: Vec<Vec<Arc<DataInDiskByChunks>>>) {
        for part in ios {
            for io in part {
                io.close();
                let _ = Tracker::zero_and_detach_keeping_max(io.get_disk_tracker());
            }
        }
    }

    /// Returns whether this spill helper has been closed/dropped.
    // glue: N3 §3.5 late-task guard in PartialSpillHandle::prepare_for_spill
    pub(crate) fn is_closed(&self) -> bool {
        self.lock.lock().closed
    }

    /// Non-blocking teardown for `HashAggExec::drop` (`N3 §3.5`): marks the helper closed and
    /// marks spill files closed without acquiring `DataInDiskByChunks.inner.lock()`, then
    /// offloads physical `close`/`unlink` and child disk-tracker detaches onto `spawn_blocking`
    /// while holding `final_detach` so `NoSteal` threads never block and `FinalDetach` waits
    /// until every disk container is closed. Skips `spawn_blocking` when nothing was spilled.
    // glue: N3 §3.5 non-blocking Drop teardown
    pub(crate) fn mark_closed(&self, final_detach: Option<Arc<FinalDetach>>) {
        let ios = self.close_and_take_spilled_io();
        let has_spilled = ios.iter().any(|part| !part.is_empty());
        if !has_spilled {
            return;
        }
        for part in &ios {
            for io in part {
                io.mark_closed();
            }
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                let _detach = final_detach;
                {
                    let ios = ios;
                    Self::close_spilled_io(ios);
                }
            });
        } else {
            Self::close_spilled_io(ios);
        }
    }

    // go: parallelHashAggSpillHelper.isSpilledChunksIOEmpty L1
    pub(crate) fn is_spilled_chunks_io_empty(&self) -> bool {
        let lock = self.lock.lock();
        for ios in &lock.spilled_chunks_io {
            if !ios.is_empty() {
                return false;
            }
        }
        true
    }

    // go: parallelHashAggSpillHelper.getNextPartition L1
    pub(crate) fn get_next_partition(&self) -> (isize, bool) {
        let mut lock = self.lock.lock();
        let partition_idx = lock.next_partition_idx;
        if partition_idx < 0 {
            return (-1, false);
        }
        lock.next_partition_idx -= 1;
        (partition_idx, true)
    }

    // go: parallelHashAggSpillHelper.addListInDisks L2 (closes late disks if helper already closed)
    pub(crate) fn add_list_in_disks(&self, data_in_disk: Vec<Arc<DataInDiskByChunks>>) {
        let mut lock = self.lock.lock();
        if lock.closed {
            drop(lock);
            for data in data_in_disk {
                data.close();
                let _ = data.get_disk_tracker().detach();
            }
            return;
        }
        for (i, data) in data_in_disk.into_iter().enumerate() {
            if i < lock.spilled_chunks_io.len() {
                lock.spilled_chunks_io[i].push(data);
            }
        }
    }

    // go: parallelHashAggSpillHelper.getListInDisks L1
    pub(crate) fn get_list_in_disks(&self, partition_num: usize) -> Vec<Arc<DataInDiskByChunks>> {
        let lock = self.lock.lock();
        lock.spilled_chunks_io[partition_num].clone()
    }

    // go: parallelHashAggSpillHelper.setInSpilling L1
    pub(crate) fn set_in_spilling(&self) {
        let (consumed, quota) = {
            let mut lock = self.lock.lock();
            lock.status = SpillStatus::InSpilling;
            (lock.memory_consumption, lock.memory_quota)
        };
        tidb_base::log_info!(
            spillLogInfo,
            "consumed" => consumed,
            "quota" => quota,
        );
    }

    // go: parallelHashAggSpillHelper.isNoSpill L1
    pub(crate) fn is_no_spill(&self) -> bool {
        let lock = self.lock.lock();
        lock.status == SpillStatus::NoSpill
    }

    // go: parallelHashAggSpillHelper.setSpillTriggered L2 (Notify::notify_waiters replaces sync.Cond.Broadcast)
    pub(crate) fn set_spill_triggered(&self) {
        {
            let mut lock = self.lock.lock();
            lock.status = SpillStatus::SpillTriggered;
        }
        self.spill_done.notify_waiters();
    }

    // go: parallelHashAggSpillHelper.checkNeedSpill L1
    pub(crate) fn check_need_spill(&self) -> bool {
        let lock = self.lock.lock();
        lock.status == SpillStatus::NeedSpill
    }

    /// Returns whether a spill is currently active (`InSpilling`) and the helper is still open.
    // glue: D01.10 §3.4(4) worker/fetcher backpressure check
    pub(crate) fn is_in_spilling(&self) -> bool {
        let lock = self.lock.lock();
        !lock.closed && lock.status == SpillStatus::InSpilling
    }

    /// Returns raw `status == InSpilling` regardless of `closed` for `Close` drain.
    // glue: raw InSpilling check for Close drain
    fn is_in_spilling_raw(&self) -> bool {
        self.lock.lock().status == SpillStatus::InSpilling
    }

    /// Returns true if the `NeedSpill` flag was successfully set (or a spill is already pending
    /// or active, so callers must not fall back on stale pre-spill bytes).
    // go: parallelHashAggSpillHelper.setNeedSpill L2 (non-blocking: preserves NeedSpill/InSpilling and requires executor_tracker > 0 [D01.10 §3.4(3)])
    pub(crate) fn set_need_spill(
        &self,
        executor_tracker: &Tracker,
        triggered_tracker: &Tracker,
    ) -> bool {
        let mut lock = self.lock.lock();
        if lock.closed {
            return false;
        }
        if lock.status == SpillStatus::InSpilling || lock.status == SpillStatus::NeedSpill {
            return true;
        }
        if executor_tracker.bytes_consumed() > 0
            && has_enough_data_to_spill(executor_tracker, triggered_tracker)
        {
            lock.status = SpillStatus::NeedSpill;
            lock.memory_consumption = triggered_tracker.bytes_consumed();
            lock.memory_quota = triggered_tracker.get_bytes_limit();
            return true;
        }
        false
    }

    /// Parks an async task while `InSpilling` is active, waking on spill completion or
    /// `finish_ch` close (`D01.10 §3.4(1)`). Returns `false` if `finish_ch` closed.
    // go: parallelHashAggSpillHelper.waitForTheEndOfSpill L2 (async Notify wait replacing sync.Cond.Wait [D01.10 §3.4(1)])
    pub(crate) async fn wait_for_the_end_of_spill(
        &self,
        finish_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        loop {
            let notified = self.spill_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.is_in_spilling() {
                return !*finish_rx.borrow();
            }
            tokio::select! {
                biased;
                _ = wait_finish(finish_rx) => return false,
                _ = notified => {}
            }
        }
    }

    /// Waits until any active `BlockingPool` spill finishes (`status != InSpilling`).
    // glue: N3 §3.5 Close drain for in-flight BlockingPool spill
    pub(crate) async fn wait_for_in_spilling_finish(&self) {
        loop {
            let notified = self.spill_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.is_in_spilling_raw() {
                return;
            }
            notified.await;
        }
    }

    /// Checks the error flag atomically as multiple partial workers may access it.
    // go: parallelHashAggSpillHelper.checkError L1
    pub(crate) fn check_error(&self) -> bool {
        self.has_error.load(Ordering::SeqCst)
    }

    /// Sets the error flag atomically as multiple partial workers may access it.
    // go: parallelHashAggSpillHelper.setError L1
    pub(crate) fn set_error(&self) {
        self.has_error.store(true, Ordering::SeqCst);
    }

    /// Stores the disk tracker for this spill helper.
    // glue: field write e.spillHelper.diskTracker = e.diskTracker
    pub(crate) fn set_disk_tracker(&self, disk_tracker: Arc<Tracker>) {
        *self.disk_tracker.lock() = Some(disk_tracker);
    }

    /// Clones the attached disk tracker, if any.
    // glue: field read e.spillHelper.diskTracker
    pub(crate) fn disk_tracker(&self) -> Option<Arc<Tracker>> {
        self.disk_tracker.lock().clone()
    }

    /// Restores the next spilled partition (`255..=0`) into a [`FaithfulGroupTable`] allocated
    /// in `alloc`, merging duplicate group keys across spill files. Returns `Ok(None)` once all
    /// 256 partitions have been claimed.
    // go: parallelHashAggSpillHelper.restoreOnePartition L2 (runs on BlockingPool; A1 TrackedAlloc replaces manual memDelta; checks SqlKiller & mem_tracker per chunk [A1, N3 §3.6])
    pub(crate) fn restore_one_partition(
        &self,
        eval_ctx: &dyn EvalContext,
        alloc: &ColAlloc,
        exec_alloc: &tidb_memory::TrackedAlloc,
        mem_tracker: &Arc<Tracker>,
        killer: &SqlKiller,
    ) -> Result<Option<FaithfulGroupTable>, Error> {
        let (partition_idx, ok) = self.get_next_partition();
        if !ok {
            return Ok(None);
        }

        let mut restored_data = FaithfulGroupTable::new_in(alloc.clone(), &());
        let spilled_files = self.get_list_in_disks(partition_idx as usize);
        for spilled_file in spilled_files {
            self.restore_from_one_spill_file(
                eval_ctx,
                alloc,
                exec_alloc,
                mem_tracker,
                killer,
                &mut restored_data,
                &spilled_file,
            )?;
        }
        #[cfg(test)]
        if let Some(gate) = self.restore_gate.lock().clone() {
            gate.pass();
        }
        Ok(Some(restored_data))
    }

    // go: parallelHashAggSpillHelper.restoreFromOneSpillFile L2 (A1 TrackedAlloc; checks SqlKiller and mem_tracker.checkpoint per chunk)
    #[allow(clippy::too_many_arguments)]
    fn restore_from_one_spill_file(
        &self,
        eval_ctx: &dyn EvalContext,
        alloc: &ColAlloc,
        exec_alloc: &tidb_memory::TrackedAlloc,
        mem_tracker: &Arc<Tracker>,
        killer: &SqlKiller,
        restored_data: &mut FaithfulGroupTable,
        disk_io: &DataInDiskByChunks,
    ) -> Result<(), Error> {
        let chunk_num = disk_io.num_chunks();
        let agg_func_num = self.agg_funcs_for_restoring.len();
        for i in 0..chunk_num {
            killer.handle_signal()?;
            let chunk = disk_io.get_chunk(i)?;
            let row_num = chunk.num_rows();
            if row_num == 0 {
                continue;
            }

            let mut partial_results_restored: Vec<Vec<Option<PartialResult>>> =
                Vec::with_capacity(agg_func_num);
            for agg_func in &self.agg_funcs_for_restoring {
                let f = nil_agg_func(agg_func)?;
                let prs = f.deserialize_partial_result(&chunk);
                if prs.len() != row_num {
                    return Err(Error::plain(format!(
                        "parallel hash agg spill restore row count mismatch: deserialized {} partial results for {} rows",
                        prs.len(),
                        row_num
                    )));
                }
                partial_results_restored.push(prs.into_iter().map(Some).collect());
            }

            let mut ctx = ProcessRowContext {
                eval_ctx,
                alloc,
                chunk: &chunk,
                row_pos: 0,
                key_col_pos: agg_func_num,
                agg_func_num,
                restored_data,
                partial_results_restored: &mut partial_results_restored,
            };
            for row_pos in 0..row_num {
                if row_pos.is_multiple_of(128) {
                    killer.handle_signal()?;
                }
                ctx.row_pos = row_pos;
                self.process_row(&mut ctx)?;
            }

            if let ColAlloc::Tracked(t) = alloc {
                t.flush();
            }
            exec_alloc.flush();
            mem_tracker.checkpoint()?;
        }
        Ok(())
    }

    // go: parallelHashAggSpillHelper.processRow L2 (raw key bytes; A1 TrackedAlloc insert/merge)
    fn process_row(&self, ctx: &mut ProcessRowContext<'_>) -> Result<(), Error> {
        let key = ctx.chunk.get_row(ctx.row_pos).get_bytes(ctx.key_col_pos);
        let mut results: AllocVec<PartialResult, ColAlloc> =
            AllocVec::with_capacity_in(ctx.agg_func_num, ctx.alloc.clone());
        for agg_pos in 0..ctx.agg_func_num {
            let pr = ctx.partial_results_restored[agg_pos][ctx.row_pos]
                .take()
                .expect("each restored row is consumed once");
            results.push(pr);
        }
        ctx.restored_data
            .insert_or_merge_restored(key, results, |src, dst| {
                for agg_pos in 0..ctx.agg_func_num {
                    nil_agg_func(&self.final_worker_agg_funcs[agg_pos])?.merge_partial_result(
                        ctx.eval_ctx,
                        &mut src[agg_pos],
                        &mut dst[agg_pos],
                    )?;
                }
                Ok(())
            })
    }
}

/// Guarantee that processed data is at least 20% of the threshold, to avoid spilling too
/// frequently.
// go: hasEnoughDataToSpill L1
pub(crate) fn has_enough_data_to_spill(agg_tracker: &Tracker, passed_in_tracker: &Tracker) -> bool {
    agg_tracker.bytes_consumed() >= passed_in_tracker.get_bytes_limit() / 5
}

/// AggSpillDiskAction implements `memory.ActionOnExceed` for unparallel HashAgg.
/// If the memory quota of a query is exceeded, `AggSpillDiskAction.Action` is triggered.
///
/// Instead of holding `*HashAggExec` (which is exclusively owned by `&mut self` in Rust),
/// the action holds shared handles to the two fields it reads/writes: `in_spill_mode` and
/// `mem_tracker` (spec §4.1).
pub struct AggSpillDiskAction {
    base: BaseOOMAction,
    in_spill_mode: Arc<AtomicU32>,
    mem_tracker: Arc<Tracker>,
    spill_times: Mutex<u32>,
}

impl AggSpillDiskAction {
    // glue: Go composite literal &AggSpillDiskAction{e: e}
    pub(crate) fn new(in_spill_mode: Arc<AtomicU32>, mem_tracker: Arc<Tracker>) -> Self {
        Self {
            base: BaseOOMAction::default(),
            in_spill_mode,
            mem_tracker,
            spill_times: Mutex::new(0),
        }
    }

    /// Runs the unparallel spill trigger check without invoking `self.get_fallback()`, returning
    /// `true` if spill mode was activated and `false` if the caller should trigger fallback.
    // go-part: AggSpillDiskAction.Action
    pub(crate) fn try_action_without_fallback(&self, t: &Arc<Tracker>) -> bool {
        let mut spill_times = self.spill_times.lock();
        if self.in_spill_mode.load(Ordering::SeqCst) == 0
            && has_enough_data_to_spill(&self.mem_tracker, t)
            && *spill_times < maxSpillTimes
        {
            *spill_times += 1;
            tidb_base::log_info!(
                spillLogInfo,
                "spillTimes" => u64::from(*spill_times),
                "consumed" => t.bytes_consumed(),
                "quota" => t.get_bytes_limit(),
            );
            self.in_spill_mode.store(1, Ordering::SeqCst);
            QueryForceDisk.fetch_add(1, Ordering::SeqCst);
            return true;
        }
        false
    }
}

impl ActionOnExceed for AggSpillDiskAction {
    /// Action sets HashAggExec spill mode.
    // go: AggSpillDiskAction.Action L1
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        if self.try_action_without_fallback(t) {
            return Ok(());
        }
        if let Some(fallback) = self.get_fallback() {
            fallback.action(t)?;
        }
        Ok(())
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFallback
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.set_fallback(a)
    }

    // glue: Go embeds BaseOOMAction; forwarded to its GetFallback
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.get_fallback()
    }

    /// GetPriority gets the priority of the Action.
    // go: AggSpillDiskAction.GetPriority L1
    fn get_priority(&self) -> i64 {
        DefSpillPriority
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFinished
    fn set_finished(&self) {
        self.base.set_finished()
    }

    // glue: Go embeds BaseOOMAction; forwarded to its IsFinished
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

/// ParallelAggSpillDiskAction implements `memory.ActionOnExceed` for parallel HashAgg.
pub struct ParallelAggSpillDiskAction {
    base: BaseOOMAction,
    mem_tracker: Arc<Tracker>,
    spill_helper: Arc<ParallelHashAggSpillHelper>,
}

impl ParallelAggSpillDiskAction {
    // glue: Go composite literal &ParallelAggSpillDiskAction{e: e, spillHelper: e.spillHelper}
    pub(crate) fn new(
        mem_tracker: Arc<Tracker>,
        spill_helper: Arc<ParallelHashAggSpillHelper>,
    ) -> Self {
        Self {
            base: BaseOOMAction::default(),
            mem_tracker,
            spill_helper,
        }
    }

    /// Returns true if the spill flag was successfully set (or a spill is already pending/active).
    // go: ParallelAggSpillDiskAction.actionImpl L2 (non-blocking: removes Condvar::wait; async tasks park on Notify [D01.10 §3.4(1)(3)])
    fn action_impl(&self, t: &Arc<Tracker>) -> bool {
        self.spill_helper.set_need_spill(&self.mem_tracker, t)
    }
}

impl ActionOnExceed for ParallelAggSpillDiskAction {
    /// Action sets parallel HashAgg spill mode or triggers the fallback action.
    // go: ParallelAggSpillDiskAction.Action L2 (forwards fallback if already finished)
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        if self.is_finished() {
            return self.base.trigger_fall_back_action(t);
        }
        if self.action_impl(t) {
            return Ok(());
        }
        self.base.trigger_fall_back_action(t)
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFallback
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.set_fallback(a)
    }

    // glue: Go embeds BaseOOMAction; forwarded to its GetFallback
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.get_fallback()
    }

    /// GetPriority gets the priority of the Action.
    // go: ParallelAggSpillDiskAction.GetPriority L1
    fn get_priority(&self) -> i64 {
        DefSpillPriority
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFinished
    fn set_finished(&self) {
        self.base.set_finished()
    }

    // glue: Go embeds BaseOOMAction; forwarded to its IsFinished
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

#[derive(Clone)]
enum HashAggSpillTarget {
    InlinePromote {
        mem_tracker: Arc<Tracker>,
        need_promote: Arc<AtomicBool>,
    },
    Parallel(Arc<ParallelAggSpillDiskAction>),
}

/// Lightweight soft-limit `ActionOnExceed` slot registered in `HashAggExec::open_self` at the
/// exact Go timing and priority (`DefSpillPriority`), while allowing channels, workers, and
/// `ParallelHashAggSpillHelper` to stay deferred until `next()` decides between the inline
/// fast path and parallel execution (`rs-native-opt`, #658).
// glue: open-time soft-limit ActionOnExceed slot preserving Go fallback-chain registration order
pub(crate) struct HashAggSpillSlot {
    base: BaseOOMAction,
    target: Mutex<Option<HashAggSpillTarget>>,
}

impl HashAggSpillSlot {
    // glue: constructor
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            base: BaseOOMAction::default(),
            target: Mutex::new(None),
        })
    }

    /// Binds an inline soft-limit promotion flag so a mid-chunk soft-limit hit during inline
    /// `HashAggPartialCore` processing cleanly promotes to the full parallel spill pipeline
    /// without re-registering on the session tracker.
    // glue: bind inline promotion trigger into Open-registered slot
    pub(crate) fn bind_inline_promote(
        &self,
        mem_tracker: Arc<Tracker>,
        need_promote: Arc<AtomicBool>,
    ) {
        if self.is_finished() {
            return;
        }
        *self.target.lock() = Some(HashAggSpillTarget::InlinePromote {
            mem_tracker,
            need_promote,
        });
    }

    /// Clears a temporary inline target once inline partial aggregation finishes.
    // glue: unbind inline promotion trigger from Open-registered slot
    pub(crate) fn clear_target(&self) {
        *self.target.lock() = None;
    }

    /// Binds a `ParallelAggSpillDiskAction` without re-registering on the session tracker.
    // glue: bind parallel HashAgg spill action into Open-registered slot
    pub(crate) fn bind_parallel(&self, action: Arc<ParallelAggSpillDiskAction>) {
        if self.is_finished() {
            action.set_finished();
            return;
        }
        *self.target.lock() = Some(HashAggSpillTarget::Parallel(action));
    }
}

impl ActionOnExceed for HashAggSpillSlot {
    // glue: delegates to bound inline/parallel HashAgg spill action or forwards fallback when HashAgg has 0 buffered bytes
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        if self.is_finished() {
            return self.base.trigger_fall_back_action(t);
        }
        let target = self.target.lock().clone();
        match target {
            None => self.base.trigger_fall_back_action(t),
            Some(HashAggSpillTarget::InlinePromote {
                mem_tracker,
                need_promote,
            }) => {
                if need_promote.load(Ordering::SeqCst) {
                    return Ok(());
                }
                if mem_tracker.bytes_consumed() > 0 && has_enough_data_to_spill(&mem_tracker, t) {
                    need_promote.store(true, Ordering::SeqCst);
                    return Ok(());
                }
                self.base.trigger_fall_back_action(t)
            }
            Some(HashAggSpillTarget::Parallel(act)) => {
                if act.action_impl(t) {
                    return Ok(());
                }
                self.base.trigger_fall_back_action(t)
            }
        }
    }

    // glue: forwards SetFallback to BaseOOMAction
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.set_fallback(a)
    }

    // glue: forwards GetFallback to BaseOOMAction
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.get_fallback()
    }

    // glue: matches ParallelAggSpillDiskAction / AggSpillDiskAction priority (DefSpillPriority)
    fn get_priority(&self) -> i64 {
        DefSpillPriority
    }

    // glue: marks slot and any bound inner action finished
    fn set_finished(&self) {
        self.base.set_finished();
        if let Some(HashAggSpillTarget::Parallel(a)) = self.target.lock().as_ref() {
            a.set_finished();
        }
    }

    // glue: forwards IsFinished to BaseOOMAction
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}
