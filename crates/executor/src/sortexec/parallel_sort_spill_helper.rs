//! go-file: pkg/executor/sortexec/parallel_sort_spill_helper.go
//!
//! Spill helper for parallel `SortExec` (`D12.5` + `D01.10` SP5a).
//!
//! Replaces Go's blocking `sync.Cond` with a short `parking_lot::Mutex` + `tokio::sync::Notify`
//! (`D01.10 §3.4(1)`):
//! - `ParallelSortSpillAction` sets `needSpill` under the short mutex and never blocks or falls
//!   back while `needSpill`/`inSpilling` is active.
//! - `ChunkFetcher` waits for `fetcher_and_worker_syncer` to reach 0 and offloads `spill()` onto
//!   `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`, which sorts and merges all
//!   workers' `WorkerSpillBuffers` into a new `DataInDiskByChunks`, releases `mem_tracker`, and
//!   transitions `inSpilling -> notSpilled` + `notify_waiters()`.
//! - Workers park at `wait_for_spill_done(&mut finish_ch).await` during `inSpilling` (outside
//!   `DoneGuard` so `fetcher_and_worker_syncer.wait()` never deadlocks under `Steal` or
//!   `NoSteal`).

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use parking_lot::{Mutex, MutexGuard};
use tidb_base::Error;
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::chunk_in_disk::new_data_in_disk_by_chunks;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::Tracker;
use tidb_parser::types::FieldType;
use tokio::sync::Notify;

use super::multi_way_merge::{MemorySource, MultiWayMerger, new_multi_way_merger};
use super::parallel_sort_worker::{SharedWorkerSpillBuffers, sort_worker_buffers_blocking};
use super::sort::SortKeys;
use super::sort_spill::spillInfo;
use super::sort_util::{
    DataInDiskByChunks, FinishCh, inSpilling, needSpill, new_sorted_rows_iter, notSpilled,
    spill_chunk_size,
};
use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::FinalDetach;

/// The fields of `parallelSortSpillHelper` its state lock protects.
pub(crate) struct SpillState {
    pub(crate) spill_status: i32,
    pub(crate) closed: bool,
    /// Shared with the disk source of the result generator (Go shares the pointers).
    pub(crate) sorted_rows_in_disk: Vec<Arc<DataInDiskByChunks>>,
}

/// `parallelSortSpillHelper`: coordinates parallel sort spills and disk containers.
pub struct ParallelSortSpillHelper {
    /// Short state mutex protecting `spill_status` and `sorted_rows_in_disk` (never held across I/O).
    cond: Mutex<SpillState>,
    /// Async wakeup broadcast replacing Go's `sync.Cond.Broadcast()` (`D01.10 §3.4(1)`).
    spill_done: Arc<Notify>,
    worker_buffers: Vec<SharedWorkerSpillBuffers>,
    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<Tracker>,
    less_row_func: Mutex<SortKeys>,
    finish_ch: FinishCh,
    field_types: Vec<Arc<FieldType>>,
    tmp_spill_chunk: Mutex<Option<Chunk>>,
    pub(crate) bytes_consumed: AtomicI64,
    pub(crate) bytes_limit: AtomicI64,
    file_name_prefix_for_test: String,
}

// go: newParallelSortSpillHelper L2 (Notify replaces sync.Cond; borrows worker_buffers and trackers instead of *SortExec back-pointer)
#[allow(clippy::too_many_arguments)] // matches Go parameter set plus Rust ownership handles
pub fn new_parallel_sort_spill_helper(
    worker_buffers: Vec<SharedWorkerSpillBuffers>,
    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<Tracker>,
    field_types: Vec<Arc<FieldType>>,
    finish_ch: FinishCh,
    less_row_func: SortKeys,
    file_name_prefix_for_test: String,
) -> ParallelSortSpillHelper {
    ParallelSortSpillHelper {
        cond: Mutex::new(SpillState {
            spill_status: notSpilled,
            closed: false,
            sorted_rows_in_disk: Vec::new(),
        }),
        spill_done: Arc::new(Notify::new()),
        worker_buffers,
        mem_tracker,
        disk_tracker,
        less_row_func: Mutex::new(less_row_func),
        finish_ch,
        field_types,
        tmp_spill_chunk: Mutex::new(None),
        bytes_consumed: AtomicI64::new(0),
        bytes_limit: AtomicI64::new(0),
        file_name_prefix_for_test,
    }
}

impl ParallelSortSpillHelper {
    /// Updates `less_row_func` once `SortExec::next` has built key columns and compare funcs.
    // glue: Go reads e.lessRow through *SortExec after Next builds keys
    pub(crate) fn set_less_row_func(&self, less_row: SortKeys) {
        *self.less_row_func.lock() = less_row;
    }

    // glue: accessor for ParallelSortSpillAction
    pub(crate) fn lock_state(&self) -> MutexGuard<'_, SpillState> {
        self.cond.lock()
    }

    // glue: accessor for ParallelSortSpillAction
    pub(crate) fn mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }

    // go: parallelSortSpillHelper.close L1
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
        *self.tmp_spill_chunk.lock() = None;
        self.spill_done.notify_waiters();
    }

    // go: parallelSortSpillHelper.isNotSpilledNoLock L1
    pub(crate) fn is_not_spilled_no_lock(st: &SpillState) -> bool {
        st.spill_status == notSpilled
    }

    // go: parallelSortSpillHelper.isInSpillingNoLock L1
    pub(crate) fn is_in_spilling_no_lock(st: &SpillState) -> bool {
        st.spill_status == inSpilling
    }

    // go: parallelSortSpillHelper.isSpillNeeded L1
    pub fn is_spill_needed(&self) -> bool {
        self.cond.lock().spill_status == needSpill
    }

    /// Returns whether a spill is currently in progress (`inSpilling`).
    // glue: D01.10 §3.4(4) worker/generator backpressure check
    pub fn is_in_spilling(&self) -> bool {
        Self::is_in_spilling_no_lock(&self.cond.lock())
    }

    // go: parallelSortSpillHelper.isSpillTriggered L1
    pub fn is_spill_triggered(&self) -> bool {
        !self.cond.lock().sorted_rows_in_disk.is_empty()
    }

    // go: parallelSortSpillHelper.setInSpilling L1
    pub fn set_in_spilling(&self) {
        self.cond.lock().spill_status = inSpilling;
    }

    // go: parallelSortSpillHelper.setNeedSpillNoLock L1
    pub(crate) fn set_need_spill_no_lock(st: &mut SpillState) {
        st.spill_status = needSpill;
    }

    // go: parallelSortSpillHelper.setNotSpilled L1
    pub fn set_not_spilled(&self) {
        self.cond.lock().spill_status = notSpilled;
    }

    /// Parks an async task while `inSpilling` is active, waking immediately on spill completion
    /// or `finish_ch` close (`D01.10 §3.4(1)`). Returns `false` if `finish_ch` closed.
    // glue: async Notify backpressure replacing Go sync.Cond.Wait()
    pub async fn wait_for_spill_done(&self, finish_ch: &mut FinishCh) -> bool {
        loop {
            let notified = self.spill_done.notified();
            tokio::pin!(notified);
            // Enable registration BEFORE checking the condition to avoid lost wakeups.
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

    /// The containers of the spilled rows (Go reads `sortedRowsInDisk` directly).
    // glue: e.Parallel.spillHelper.sortedRowsInDisk
    pub fn sorted_rows_in_disk(&self) -> Vec<Arc<DataInDiskByChunks>> {
        self.cond.lock().sorted_rows_in_disk.clone()
    }

    /// Offloads [`Self::spill`] onto `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`,
    /// holding a share of `final_detach` so trackers stay attached until the blocking task ends.
    // glue: N3 §3.6 Q3 async blocking offload for parallelSortSpillHelper.spill
    pub(crate) async fn spill_async(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        let helper = Arc::clone(self);
        let killer = Arc::clone(&ctx.killer);
        spawn_spill_blocking(ctx, move || {
            let _detach = final_detach;
            helper.spill(&killer)
        })
        .await?
    }

    /// Offloads output-phase [`Self::spill_impl`] onto `BlockingPool::spawn_blocking`, holding a
    /// share of `final_detach` so trackers stay attached until the blocking task ends.
    // glue: N3 §3.6 Q3 async blocking offload for ResultGenerator::spill_sorted_rows_in_memory
    pub(crate) async fn spill_merger_async(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        mut merger: MultiWayMerger<MemorySource>,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        let helper = Arc::clone(self);
        let killer = Arc::clone(&ctx.killer);
        spawn_spill_blocking(ctx, move || {
            let _detach = final_detach;
            helper.set_in_spilling();
            struct ResetGuard<'a>(&'a ParallelSortSpillHelper);
            impl Drop for ResetGuard<'_> {
                // glue: Go defer setNotSpilled + cond.Broadcast
                fn drop(&mut self) {
                    self.0.set_not_spilled();
                    self.0.spill_done.notify_waiters();
                }
            }
            let _guard = ResetGuard(&helper);
            let res = helper.spill_impl(&mut merger, &killer);
            // If merger was already drained right as spill was requested, still release any
            // residual tracked worker bytes before returning.
            if res.is_ok() {
                helper.release_memory();
            }
            res
        })
        .await?
    }

    // go: parallelSortSpillHelper.spill L2 (sorts & merges WorkerSpillBuffers synchronously inside BlockingPool task; RAII Notify broadcast replaces sync.Cond.Broadcast; failpoints omitted)
    pub fn spill(&self, killer: &SqlKiller) -> Result<(), Error> {
        self.set_in_spilling();

        struct ResetGuard<'a>(&'a ParallelSortSpillHelper);
        impl Drop for ResetGuard<'_> {
            // glue: Go defer setNotSpilled + cond.Broadcast
            fn drop(&mut self) {
                self.0.set_not_spilled();
                self.0.spill_done.notify_waiters();
            }
        }
        let _guard = ResetGuard(self);

        if self.finish_ch.is_closed() {
            return Ok(());
        }

        let less_row = self.less_row_func.lock().clone();
        let mut sorted_rows_iters = Vec::with_capacity(self.worker_buffers.len());
        for buf_arc in &self.worker_buffers {
            if self.finish_ch.is_closed() {
                return Ok(());
            }
            let mut buf = buf_arc.lock();
            let sorted_rows = sort_worker_buffers_blocking(&mut buf, &less_row, killer)?;
            sorted_rows_iters.push(Arc::new(Mutex::new(new_sorted_rows_iter(sorted_rows))));
        }

        let source = MemorySource { sorted_rows_iters };
        let mut merger = new_multi_way_merger(source, less_row);
        merger.init()?;
        self.spill_impl(&mut merger, killer)
    }

    // go: parallelSortSpillHelper.releaseMemory L1
    pub fn release_memory(&self) {
        let mut total_released_memory: i64 = 0;
        for buf_arc in &self.worker_buffers {
            let mut buf = buf_arc.lock();
            total_released_memory += buf.total_memory_usage;
            buf.total_memory_usage = 0;
        }
        if total_released_memory != 0 {
            let _ = self.mem_tracker.consume(-total_released_memory);
        }
    }

    // go: parallelSortSpillHelper.spillTmpSpillChunk L1
    fn spill_tmp_spill_chunk(
        tmp_chk: &mut Chunk,
        in_disk: &DataInDiskByChunks,
    ) -> Result<(), Error> {
        in_disk.add(tmp_chk)?;
        tmp_chk.reset();
        Ok(())
    }

    // go: parallelSortSpillHelper.initForSpill L1
    fn init_for_spill(&self) {
        let mut guard = self.tmp_spill_chunk.lock();
        if guard.is_none() {
            *guard = Some(chunk::new_chunk_with_capacity(
                &self.field_types,
                spill_chunk_size(),
            ));
        }
    }

    // go: parallelSortSpillHelper.spillImpl L2 (runs inside BlockingPool task without spawning extra channel goroutine; cleans up unappended in_disk on error/cancel; failpoints omitted)
    pub fn spill_impl(
        &self,
        merger: &mut MultiWayMerger<MemorySource>,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        tidb_base::log_info!(
            spillInfo,
            "consumed" => self.bytes_consumed.load(Ordering::Relaxed),
            "quota" => self.bytes_limit.load(Ordering::Relaxed),
        );
        self.init_for_spill();
        let mut tmp_chk = self.tmp_spill_chunk.lock().take().unwrap_or_else(|| {
            chunk::new_chunk_with_capacity(&self.field_types, spill_chunk_size())
        });
        tmp_chk.reset();

        let in_disk = Arc::new(new_data_in_disk_by_chunks(
            &self.field_types,
            self.file_name_prefix_for_test.clone(),
        ));
        in_disk.get_disk_tracker().attach_to(&self.disk_tracker)?;

        let mut is_in_disk_appended = false;
        let mut res: Result<(), Error> = Ok(());

        loop {
            if self.finish_ch.is_closed() {
                break;
            }
            let row = match merger.next() {
                Ok(Some(r)) => r,
                Ok(None) => {
                    if tmp_chk.num_rows() > 0
                        && let Err(err) = Self::spill_tmp_spill_chunk(&mut tmp_chk, &in_disk)
                    {
                        res = Err(err);
                        break;
                    }
                    if in_disk.num_rows() > 0 {
                        let appended = {
                            let mut st = self.cond.lock();
                            if !st.closed && !self.finish_ch.is_closed() {
                                st.sorted_rows_in_disk.push(Arc::clone(&in_disk));
                                true
                            } else {
                                false
                            }
                        };
                        if appended {
                            is_in_disk_appended = true;
                            self.release_memory();
                        }
                    }
                    break;
                }
                Err(err) => {
                    res = Err(err);
                    break;
                }
            };

            tmp_chk.append_row(row.row());
            if tmp_chk.is_full() {
                if let Err(err) = Self::spill_tmp_spill_chunk(&mut tmp_chk, &in_disk) {
                    res = Err(err);
                    break;
                }
                if let Err(err) = killer.handle_signal() {
                    res = Err(err);
                    break;
                }
            }
        }

        tmp_chk.reset();
        *self.tmp_spill_chunk.lock() = Some(tmp_chk);

        if !is_in_disk_appended {
            in_disk.close();
            let _ = in_disk.get_disk_tracker().detach();
        }
        res
    }
}
