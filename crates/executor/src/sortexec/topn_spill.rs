//! go-file: pkg/executor/sortexec/topn_spill.go
//!
//! Spill helper and OOM action for `TopNExec` (`D12.5` + `D01.10` SP5b).
//!
//! Replaces Go's blocking `sync.Cond.Wait()` in `topNSpillAction.Action` with a short
//! `parking_lot::Mutex` + `tokio::sync::Notify` (`D01.10 §3.4(1)`):
//! - `TopNSpillAction::action` transitions `notSpilled -> needSpill` under the short mutex and
//!   never blocks or falls back on stale pre-spill bytes while `needSpill`/`inSpilling` is active.
//! - `TopNExec` offloads `spill()` and `spill_heap()` onto `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`,
//!   which sorts and writes heaps to `DataInDiskByChunks`, clears heap memory, and transitions
//!   `inSpilling -> notSpilled` + `notify_waiters()` via a pre-spawn RAII guard.
//! - `TopNWorker` tasks park at `wait_for_spill_done(&mut finish_ch).await` outside `DoneGuard`
//!   so peak memory stays bounded under both `Topology::Steal` and `Topology::NoSteal`.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::{Mutex, MutexGuard};
use tidb_base::Error;
use tidb_base::gostd::sort::sort;
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::chunk_in_disk::new_data_in_disk_by_chunks;
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefSpillPriority};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::Tracker;
use tidb_parser::types::FieldType;
use tokio::sync::Notify;

use super::sort_spill::{has_enough_data_to_spill, spillInfo};
use super::sort_util::{DataInDiskByChunks, FinishCh, inSpilling, needSpill, notSpilled};
use super::topn::inject_top_n_random_fail;
use super::topn_chunk_heap::TopNChunkHeap;
use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::FinalDetach;

/// Shared handle to a worker's [`TopNChunkHeap`]. Never locked across `.await` or disk I/O
/// while workers are active: `TopNExec::check_spill_and_execute` waits for
/// `fetcher_and_worker_syncer` to reach 0 before invoking `spill_async`.
pub type SharedTopNHeap = Arc<Mutex<TopNChunkHeap>>;

/// The fields of `topNSpillHelper` its state lock protects.
pub(crate) struct SpillState {
    pub(crate) spill_status: i32,
    pub(crate) closed: bool,
    pub(crate) sorted_rows_in_disk: Vec<Arc<DataInDiskByChunks>>,
}

/// RAII guard constructed *before* spawning a blocking spill job so `inSpilling -> notSpilled`
/// and `spill_done.notify_waiters()` always run even if the runtime drops the closure without
/// executing it or the job unwinds on panic.
struct SpillResetGuard {
    helper: Arc<TopNSpillHelper>,
    _detach: Option<Arc<FinalDetach>>,
}

impl Drop for SpillResetGuard {
    // glue: Go defer setNotSpilled + cond.Broadcast (drop- and panic-safe)
    fn drop(&mut self) {
        self.helper.set_not_spilled();
        self.helper.spill_done.notify_waiters();
    }
}

/// `topNSpillHelper`: coordinates `TopNExec` heap spills and spilled disk containers.
pub struct TopNSpillHelper {
    /// Short state mutex protecting `spill_status`, `closed`, and `sorted_rows_in_disk`.
    cond: Mutex<SpillState>,
    /// Async wakeup broadcast replacing Go's `sync.Cond.Broadcast()` (`D01.10 §3.4(1)`).
    spill_done: Arc<Notify>,
    finish_ch: Option<FinishCh>,
    mem_tracker: Option<Arc<Tracker>>,
    disk_tracker: Option<Arc<Tracker>>,
    field_types: Vec<Arc<FieldType>>,
    max_chunk_size: usize,
    tmp_spill_chunks: Mutex<Vec<Chunk>>,
    worker_heaps: Vec<SharedTopNHeap>,
    pub(crate) bytes_consumed: AtomicI64,
    pub(crate) bytes_limit: AtomicI64,
    sql_killer: Option<Arc<SqlKiller>>,
    file_name_prefix_for_test: String,
}

/// Creates a `TopNSpillHelper` in `notSpilled` state (either full spill-enabled or lightweight
/// disabled mode when `tidb_enable_tmp_storage_on_oom` is off).
// go: newTopNSpillerHelper L2 (Notify replaces sync.Cond; owns SharedTopNHeap handles instead of *TopNExec back-pointer)
#[allow(clippy::too_many_arguments)]
pub fn new_top_n_spiller_helper(
    finish_ch: Option<FinishCh>,
    mem_tracker: Option<Arc<Tracker>>,
    disk_tracker: Option<Arc<Tracker>>,
    field_types: Vec<Arc<FieldType>>,
    max_chunk_size: usize,
    worker_heaps: Vec<SharedTopNHeap>,
    sql_killer: Option<Arc<SqlKiller>>,
    file_name_prefix_for_test: String,
) -> TopNSpillHelper {
    let raw_types: Vec<FieldType> = field_types.iter().map(|ft| (**ft).clone()).collect();
    let cap = max_chunk_size.max(1);
    let mut tmp_chunks = Vec::with_capacity(worker_heaps.len());
    if !raw_types.is_empty() {
        for _ in 0..worker_heaps.len() {
            tmp_chunks.push(chunk::new(&raw_types, cap, cap));
        }
    }
    TopNSpillHelper {
        cond: Mutex::new(SpillState {
            spill_status: notSpilled,
            closed: false,
            sorted_rows_in_disk: Vec::new(),
        }),
        spill_done: Arc::new(Notify::new()),
        finish_ch,
        mem_tracker,
        disk_tracker,
        field_types,
        max_chunk_size: cap,
        tmp_spill_chunks: Mutex::new(tmp_chunks),
        worker_heaps,
        bytes_consumed: AtomicI64::new(0),
        bytes_limit: AtomicI64::new(0),
        sql_killer,
        file_name_prefix_for_test,
    }
}

impl TopNSpillHelper {
    /// Creates a minimal spill helper seeded with one pre-built `DataInDiskByChunks` for
    /// [`super::topn::init_top_n_exec_for_test`].
    // glue: Go composite literal &topNSpillHelper{sortedRowsInDisk: ...} in InitTopNExecForTest
    pub(crate) fn new_for_test_with_disk(sorted_rows_in_disk: Arc<DataInDiskByChunks>) -> Self {
        TopNSpillHelper {
            cond: Mutex::new(SpillState {
                spill_status: notSpilled,
                closed: false,
                sorted_rows_in_disk: vec![sorted_rows_in_disk],
            }),
            spill_done: Arc::new(Notify::new()),
            finish_ch: None,
            mem_tracker: None,
            disk_tracker: None,
            field_types: Vec::new(),
            max_chunk_size: 1024,
            tmp_spill_chunks: Mutex::new(Vec::new()),
            worker_heaps: Vec::new(),
            bytes_consumed: AtomicI64::new(0),
            bytes_limit: AtomicI64::new(0),
            sql_killer: None,
            file_name_prefix_for_test: String::new(),
        }
    }

    // glue: state lock accessor for TopNSpillAction
    pub(crate) fn lock_state(&self) -> MutexGuard<'_, SpillState> {
        self.cond.lock()
    }

    // glue: mem_tracker accessor for TopNSpillAction
    pub(crate) fn mem_tracker(&self) -> Option<&Arc<Tracker>> {
        self.mem_tracker.as_ref()
    }

    // glue: worker heap handles shared between TopNSpillHelper and TopNWorker
    pub(crate) fn worker_heaps(&self) -> &[SharedTopNHeap] {
        &self.worker_heaps
    }

    // glue: snapshot of spilled DataInDiskByChunks containers
    pub(crate) fn sorted_rows_in_disk(&self) -> Vec<Arc<DataInDiskByChunks>> {
        self.cond.lock().sorted_rows_in_disk.clone()
    }

    // go: topNSpillHelper.close L1
    pub fn close(&self) {
        let disks = {
            let mut st = self.cond.lock();
            st.closed = true;
            std::mem::take(&mut st.sorted_rows_in_disk)
        };
        for in_disk in disks {
            in_disk.close();
            let _ = in_disk.get_disk_tracker().detach();
        }
        self.tmp_spill_chunks.lock().clear();
        self.spill_done.notify_waiters();
    }

    // go: topNSpillHelper.isNotSpilledNoLock L1
    pub(crate) fn is_not_spilled_no_lock(st: &SpillState) -> bool {
        st.spill_status == notSpilled
    }

    // go: topNSpillHelper.isInSpillingNoLock L1
    pub(crate) fn is_in_spilling_no_lock(st: &SpillState) -> bool {
        st.spill_status == inSpilling
    }

    // go: topNSpillHelper.isSpillNeeded L1
    pub fn is_spill_needed(&self) -> bool {
        self.cond.lock().spill_status == needSpill
    }

    /// Returns whether a spill is currently active (`inSpilling`) and the helper has not been closed.
    // glue: D01.10 §3.4(4) worker/fetcher backpressure check
    pub fn is_in_spilling(&self) -> bool {
        let st = self.cond.lock();
        !st.closed && Self::is_in_spilling_no_lock(&st)
    }

    /// Returns raw `spill_status == inSpilling` regardless of `closed`, used by
    /// [`Self::wait_for_in_spilling_finish`] so `Close` waits for an active `BlockingPool` spill
    /// to drop its [`SpillResetGuard`] before zeroing/detaching trackers.
    // glue: raw inSpilling check for Close drain
    fn is_in_spilling_raw(&self) -> bool {
        Self::is_in_spilling_no_lock(&self.cond.lock())
    }

    /// Waits until any active `BlockingPool` spill (`spill_status == inSpilling`) finishes and
    /// drops its [`SpillResetGuard`].
    // glue: N3 §3.5 Close drain for in-flight BlockingPool spill
    pub async fn wait_for_in_spilling_finish(&self) {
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

    // go: topNSpillHelper.isSpillTriggered L1
    pub fn is_spill_triggered(&self) -> bool {
        !self.cond.lock().sorted_rows_in_disk.is_empty()
    }

    // go: topNSpillHelper.setInSpilling L1
    pub fn set_in_spilling(&self) {
        self.cond.lock().spill_status = inSpilling;
        let consumed = self.bytes_consumed.load(Ordering::Relaxed);
        let quota = self.bytes_limit.load(Ordering::Relaxed);
        tidb_base::log_info!(spillInfo, "consumed" => consumed, "quota" => quota);
    }

    // go: topNSpillHelper.setNotSpilled L1
    pub fn set_not_spilled(&self) {
        self.cond.lock().spill_status = notSpilled;
    }

    // go: topNSpillHelper.setNeedSpillNoLock L1
    pub(crate) fn set_need_spill_no_lock(st: &mut SpillState) {
        st.spill_status = needSpill;
    }

    // go: topNSpillHelper.addInDisk L1
    pub(crate) fn add_in_disk(&self, in_disk: Arc<DataInDiskByChunks>) {
        let mut st = self.cond.lock();
        if st.closed {
            drop(st);
            in_disk.close();
            let _ = in_disk.get_disk_tracker().detach();
            return;
        }
        st.sorted_rows_in_disk.push(in_disk);
    }

    /// Parks an async task while `inSpilling` is active, waking on spill completion or
    /// `finish_ch` close (`D01.10 §3.4(1)`). Returns `false` if `finish_ch` closed.
    // glue: async Notify backpressure replacing Go sync.Cond.Wait()
    pub async fn wait_for_spill_done(&self, finish_ch: &mut FinishCh) -> bool {
        loop {
            let notified = self.spill_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.is_in_spilling() {
                return !finish_ch.is_closed();
            }
            tokio::select! {
                _ = finish_ch.closed() => return false,
                _ = notified => {}
            }
        }
    }

    // go: topNSpillHelper.spillTmpSpillChunk L1
    fn spill_tmp_spill_chunk(
        in_disk: &DataInDiskByChunks,
        tmp_spill_chunk: &mut Chunk,
    ) -> Result<(), Error> {
        in_disk.add(tmp_spill_chunk)?;
        tmp_spill_chunk.reset();
        Ok(())
    }

    // glue: borrow a reusable temp chunk (or allocate one if pool is empty)
    fn take_tmp_spill_chunk(&self) -> Chunk {
        if let Some(mut chk) = self.tmp_spill_chunks.lock().pop() {
            chk.reset();
            return chk;
        }
        let raw_types: Vec<FieldType> = self.field_types.iter().map(|ft| (**ft).clone()).collect();
        chunk::new(&raw_types, self.max_chunk_size, self.max_chunk_size)
    }

    // glue: return a reusable temp chunk if helper is still open
    fn put_tmp_spill_chunk(&self, mut chk: Chunk) {
        chk.reset();
        if !self.cond.lock().closed {
            self.tmp_spill_chunks.lock().push(chk);
        }
    }

    /// Offloads [`Self::spill`] onto `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`,
    /// transitioning `inSpilling` and constructing [`SpillResetGuard`] before spawning.
    // glue: N3 §3.6 async blocking offload for topNSpillHelper.spill
    pub(crate) async fn spill_async(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        if self.finish_ch.as_ref().is_some_and(FinishCh::is_closed) {
            return Ok(());
        }
        self.set_in_spilling();
        let guard = SpillResetGuard {
            helper: Arc::clone(self),
            _detach: final_detach,
        };
        let helper = Arc::clone(self);
        let killer = Arc::clone(&ctx.killer);
        spawn_spill_blocking(ctx, move || {
            let _guard = guard;
            helper.spill_workers_body(&killer)
        })
        .await?
    }

    /// Offloads spilling the executor's main [`TopNChunkHeap`] onto
    /// `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`, returning the cleared heap.
    // glue: N3 §3.6 async blocking offload for TopNExec.spillTopNExecHeap
    pub(crate) async fn spill_main_heap_async(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        mut chk_heap: TopNChunkHeap,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(TopNChunkHeap, Result<(), Error>), Error> {
        self.set_in_spilling();
        let guard = SpillResetGuard {
            helper: Arc::clone(self),
            _detach: final_detach,
        };
        let helper = Arc::clone(self);
        let killer = Arc::clone(&ctx.killer);
        spawn_spill_blocking(ctx, move || {
            let _guard = guard;
            let res = helper.spill_heap(&mut chk_heap, &killer);
            (chk_heap, res)
        })
        .await
    }

    // go: topNSpillHelper.spill L2 (spills all worker heaps synchronously inside BlockingPool task; pre-spawn SpillResetGuard replaces sync.Cond.Broadcast [M-GO, M-PANIC])
    pub fn spill(&self, killer: &SqlKiller) -> Result<(), Error> {
        if self.finish_ch.as_ref().is_some_and(FinishCh::is_closed) {
            return Ok(());
        }
        self.set_in_spilling();
        struct LocalGuard<'a>(&'a TopNSpillHelper);
        impl Drop for LocalGuard<'_> {
            // glue: Go defer setNotSpilled + cond.Broadcast
            fn drop(&mut self) {
                self.0.set_not_spilled();
                self.0.spill_done.notify_waiters();
            }
        }
        let _guard = LocalGuard(self);
        self.spill_workers_body(killer)
    }

    // glue: worker-heap spill loop shared by sync spill() and async spill_async()
    fn spill_workers_body(&self, killer: &SqlKiller) -> Result<(), Error> {
        for worker_heap in &self.worker_heaps {
            let mut heap = worker_heap.lock();
            self.spill_heap(&mut heap, killer)?;
        }
        Ok(())
    }

    // go: topNSpillHelper.spillHeap L2 (returns Result on kill/disk error; skips re-sort when already sorted to preserve equal-key multiset across mid-output idx [M-MEM, M-PANIC])
    pub fn spill_heap(
        &self,
        chk_heap: &mut TopNChunkHeap,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        let chunks_len = chk_heap.row_chunks.as_ref().map_or(0, |c| c.len());
        if chk_heap.row_ptrs.is_empty() && chunks_len == 0 {
            return Ok(());
        }

        if !chk_heap.is_row_ptrs_init {
            // Do not consume memory here, as it could re-trigger OOM action during spill.
            chk_heap.init_ptrs_impl();
        }
        if !chk_heap.is_sorted {
            let mut row_ptrs = std::mem::take(&mut chk_heap.row_ptrs);
            sort(&mut row_ptrs, |&a, &b| {
                chk_heap.key_columns_compare(a, b) < 0
            });
            chk_heap.row_ptrs = row_ptrs;
            chk_heap.is_sorted = true;
        }

        let row_ptr_num = chk_heap.row_ptrs.len();
        if chk_heap.idx >= row_ptr_num {
            chk_heap.clear()?;
            return Ok(());
        }

        let mut tmp_spill_chunk = self.take_tmp_spill_chunk();
        let raw_types: Vec<FieldType> = self.field_types.iter().map(|ft| (**ft).clone()).collect();
        let in_disk = Arc::new(new_data_in_disk_by_chunks(
            &raw_types,
            self.file_name_prefix_for_test.clone(),
        ));
        if let Some(disk_tracker) = &self.disk_tracker {
            in_disk.get_disk_tracker().attach_to(disk_tracker)?;
        }

        let mut aborted = false;
        let write_res: Result<(), Error> = (|| {
            while chk_heap.idx < row_ptr_num {
                if chk_heap.idx.is_multiple_of(100) {
                    if let Some(k) = &self.sql_killer {
                        k.handle_signal()?;
                    } else {
                        killer.handle_signal()?;
                    }
                    if self.finish_ch.as_ref().is_some_and(FinishCh::is_closed)
                        || self.cond.lock().closed
                    {
                        aborted = true;
                        return Ok(());
                    }
                }
                if tmp_spill_chunk.is_full() {
                    Self::spill_tmp_spill_chunk(&in_disk, &mut tmp_spill_chunk)?;
                }
                let ptr = chk_heap.row_ptrs[chk_heap.idx];
                tmp_spill_chunk.append_row(chk_heap.chunks().get_row(ptr));
                chk_heap.idx += 1;
            }

            if tmp_spill_chunk.num_rows() > 0 {
                Self::spill_tmp_spill_chunk(&in_disk, &mut tmp_spill_chunk)?;
            }

            inject_top_n_random_fail(200);
            Ok(())
        })();

        self.put_tmp_spill_chunk(tmp_spill_chunk);

        if let Err(err) = write_res {
            in_disk.close();
            let _ = in_disk.get_disk_tracker().detach();
            return Err(err);
        }
        if aborted {
            in_disk.close();
            let _ = in_disk.get_disk_tracker().detach();
            let _ = chk_heap.clear();
            return Ok(());
        }

        self.add_in_disk(in_disk);
        chk_heap.clear()?;
        Ok(())
    }
}

/// `topNSpillAction` implements `memory.ActionOnExceed` for [`super::topn::TopNExec`].
pub struct TopNSpillAction {
    base: BaseOOMAction,
    spill_helper: Weak<TopNSpillHelper>,
}

impl TopNSpillAction {
    // glue: Go composite literal &topNSpillAction{spillHelper: e.spillHelper}
    pub fn new(spill_helper: &Arc<TopNSpillHelper>) -> Arc<Self> {
        Arc::new(Self {
            base: BaseOOMAction::default(),
            spill_helper: Arc::downgrade(spill_helper),
        })
    }
}

impl ActionOnExceed for TopNSpillAction {
    /// GetPriority get the priority of the Action.
    // go: topNSpillAction.GetPriority L1
    fn get_priority(&self) -> i64 {
        DefSpillPriority
    }

    // go: topNSpillAction.Action L2 (non-blocking: sets needSpill under short mutex, never waits on Condvar or falls back on stale pre-spill bytes while needSpill/inSpilling; forwards fallback when finished/closed/empty [N3 §3.6])
    fn action(&self, tracker: &Arc<Tracker>) -> Result<(), Error> {
        if self.is_finished() {
            return if tracker.check_exceed() {
                self.base.trigger_fall_back_action(tracker)
            } else {
                Ok(())
            };
        }
        let Some(helper) = self.spill_helper.upgrade() else {
            self.set_finished();
            return if tracker.check_exceed() {
                self.base.trigger_fall_back_action(tracker)
            } else {
                Ok(())
            };
        };
        let Some(topn_tracker) = helper.mem_tracker() else {
            self.set_finished();
            return if tracker.check_exceed() {
                self.base.trigger_fall_back_action(tracker)
            } else {
                Ok(())
            };
        };

        let should_fallback = {
            let mut st = helper.lock_state();
            if st.closed {
                self.set_finished();
                tracker.check_exceed()
            } else if TopNSpillHelper::is_in_spilling_no_lock(&st) || st.spill_status == needSpill {
                // Never block on Condvar::wait and never fall back on stale pre-spill bytes.
                return Ok(());
            } else {
                let has_enough_data = topn_tracker.bytes_consumed() > 0
                    && has_enough_data_to_spill(topn_tracker, tracker);
                if tracker.check_exceed()
                    && TopNSpillHelper::is_not_spilled_no_lock(&st)
                    && has_enough_data
                {
                    TopNSpillHelper::set_need_spill_no_lock(&mut st);
                    helper
                        .bytes_consumed
                        .store(tracker.bytes_consumed(), Ordering::Relaxed);
                    helper
                        .bytes_limit
                        .store(tracker.get_bytes_limit(), Ordering::Relaxed);
                    return Ok(());
                }
                tracker.check_exceed() && !has_enough_data
            }
        };

        if should_fallback {
            return self.base.trigger_fall_back_action(tracker);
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

    // glue: Go embeds BaseOOMAction; forwarded to its SetFinished
    fn set_finished(&self) {
        self.base.set_finished()
    }

    // glue: Go embeds BaseOOMAction; forwarded to its IsFinished
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}
