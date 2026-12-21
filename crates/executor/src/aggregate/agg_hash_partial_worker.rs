//! go-file: pkg/executor/aggregate/agg_hash_partial_worker.go
//!
//! Partial worker of parallel `HashAggExec` (`D12.3` parts B2 & C, `D01.10` SP7). The worker
//! is a shell (N6 step 1, Rule 14 split): channels, the input chunk, error reporting, stats,
//! and spill coordination; the synchronous `updatePartialResult` is in [`HashAggPartialCore`].
//!
//! Mapping differences from Go (spec §4):
//! - `giveBackCh` carries `HashAggInput { chk, worker_idx }` back to the fetcher (worker
//!   index instead of a channel sender so dropping `partial_input_txs` in the fetcher closes
//!   every partial worker's input channel, spec §4.3).
//! - Spillable worker state (`core`, `tmp_chks_for_spill`, `serialize_helpers`,
//!   `spilled_chunks_io`, `alloc`) lives in a shared `Arc<parking_lot::Mutex<PartialSpillState>>`
//!   (never locked across `.await`) so `HashAggExec::spill` can offload per-worker
//!   `spill_data_to_disk()` onto `BlockingPool` once `inflight_chunk_sync` reaches 0, without
//!   holding a raw pointer to the moved worker task (`D01.10 §3.4`).
//! - Failpoint hooks (`intestDuringPartialWorkerRun`, `intestBeforePartialWorkerRun`, spec
//!   §2.4) are not ported.

use std::sync::{Arc, Weak};
use std::time::Instant;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_in_disk::{DataInDiskByChunks, new_data_in_disk_by_chunks};
use tidb_memory::TrackedAlloc;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_runtime::{DoneGuard, WaitGroup};
use tokio::sync::mpsc;

use crate::aggfuncs::{AggFunc, SerializeHelper, new_serialize_helper};
use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::{FinalDetach, Owned};

use super::agg_hash_base_worker::{BaseHashAggWorker, wait_finish};
use super::agg_hash_executor::{HashAggInput, nil_agg_func};
use super::agg_hash_final_worker::AfFinalResult;
use super::agg_spill::{ParallelHashAggSpillHelper, spilledPartitionNum};
use super::agg_util::{
    murmur3_sum32, recovery_hash_agg, try_recycle_buffer, update_exec_time, update_wait_time,
    update_worker_time,
};
use super::core::{AggCtx, CoreErr, HashAggPartialCore, KernelTable};

/// Spillable partial-worker state shared with `HashAggExec::fetch_child_data` via
/// [`PartialSpillHandle`] (never locked across `.await`).
pub(crate) struct PartialSpillState {
    /// The synchronous algorithm state (group tables, group keys, evaluation state).
    pub(crate) core: HashAggPartialCore,
    pub(crate) is_spill_prepared: bool,
    pub(crate) tmp_chks_for_spill: Vec<Chunk>,
    pub(crate) serialize_helpers: SerializeHelper,
    pub(crate) spilled_chunks_io: Vec<Arc<DataInDiskByChunks>>,
    pub(crate) alloc: TrackedAlloc,
}

impl PartialSpillState {
    // glue: construct shared spill state for a HashAggPartialWorker
    pub(crate) fn new(core: HashAggPartialCore, alloc: TrackedAlloc) -> Self {
        Self {
            core,
            is_spill_prepared: false,
            tmp_chks_for_spill: Vec::new(),
            serialize_helpers: new_serialize_helper(),
            spilled_chunks_io: Vec::new(),
            alloc,
        }
    }
}

/// Handle passed to `HashAggExec::fetch_child_data` so `HashAggExec::spill` can serialize and
/// flush each partial worker's `partial_results_map` on `BlockingPool` once
/// `inflight_chunk_sync` reaches 0.
#[derive(Clone)]
pub(crate) struct PartialSpillHandle {
    pub(crate) state: Arc<Mutex<PartialSpillState>>,
    pub(crate) agg_funcs: Vec<Option<Arc<dyn AggFunc>>>,
    pub(crate) exec_alloc: TrackedAlloc,
    pub(crate) spill_helper: Arc<ParallelHashAggSpillHelper>,
    pub(crate) file_name_prefix_for_test: String,
}

impl PartialSpillHandle {
    // go: HashAggPartialWorker.prepareForSpill L2 (returns Result on disk tracker attach or closed helper; initializes 256 DataInDiskByChunks lazily)
    fn prepare_for_spill(&self, st: &mut PartialSpillState) -> Result<(), Error> {
        if self.spill_helper.is_closed() {
            return Err(Error::plain("hash agg spill helper closed"));
        }
        if !st.is_spill_prepared {
            st.tmp_chks_for_spill = Vec::with_capacity(spilledPartitionNum);
            st.spilled_chunks_io = Vec::with_capacity(spilledPartitionNum);
            let disk_tracker = self.spill_helper.disk_tracker();
            for _ in 0..spilledPartitionNum {
                st.tmp_chks_for_spill
                    .push((self.spill_helper.get_new_spill_chunk_func)());
                let in_disk = Arc::new(new_data_in_disk_by_chunks(
                    &self.spill_helper.spill_chunk_field_types,
                    self.file_name_prefix_for_test.clone(),
                ));
                if let Some(dt) = &disk_tracker {
                    in_disk.get_disk_tracker().attach_to(dt)?;
                }
                st.spilled_chunks_io.push(in_disk);
            }
            st.is_spill_prepared = true;
        }
        Ok(())
    }

    // go: HashAggPartialWorker.spillDataToDisk L2 (failpointError not ported: no failpoints; runs inside BlockingPool [N3 §3.6])
    pub(crate) fn spill_data_to_disk(&self, killer: &SqlKiller) -> Result<(), Error> {
        self.spill_data_to_disk_impl(killer)
    }

    // go: HashAggPartialWorker.spillDataToDiskImpl L2 (RAII post-spill map reset + A1 TrackedAlloc flush; checks SqlKiller [M-PANIC, A1])
    fn spill_data_to_disk_impl(&self, killer: &SqlKiller) -> Result<(), Error> {
        let mut st = self.state.lock();
        if st.core.partial_results_map.is_empty() {
            return Ok(());
        }

        // Always reset partial_results_map and flush TrackedAlloc on exit (even on error),
        // matching Go's defer cleanup.
        struct MapResetGuard<'a> {
            st: &'a mut PartialSpillState,
            exec_alloc: &'a TrackedAlloc,
        }
        impl Drop for MapResetGuard<'_> {
            // glue: Go defer clear partialResultsMap + flush A1 TrackedAlloc (worker + shared aggfunc alloc)
            fn drop(&mut self) {
                let alloc = ColAlloc::Tracked(self.st.alloc.clone());
                self.st.core.partial_results_map.reset_empty(alloc);
                self.st.alloc.flush();
                self.exec_alloc.flush();
            }
        }
        let guard = MapResetGuard {
            st: &mut st,
            exec_alloc: &self.exec_alloc,
        };

        self.prepare_for_spill(guard.st)?;

        let agg_funcs = &self.agg_funcs;
        let key_col_idx = agg_funcs.len();
        let PartialSpillState {
            core,
            tmp_chks_for_spill,
            serialize_helpers,
            spilled_chunks_io,
            ..
        } = &mut *guard.st;

        let mut seen: usize = 0;
        core.partial_results_map
            .for_each_group(|key, partial_results| {
                if seen.is_multiple_of(256) {
                    killer.handle_signal()?;
                    if self.spill_helper.is_closed() {
                        return Err(Error::plain("hash agg spill helper closed"));
                    }
                }
                seen += 1;

                let partition_num = (murmur3_sum32(key) as usize) % spilledPartitionNum;
                if tmp_chks_for_spill[partition_num].is_full() {
                    spilled_chunks_io[partition_num].add(&tmp_chks_for_spill[partition_num])?;
                    tmp_chks_for_spill[partition_num].reset();
                }

                for (i, agg_func) in agg_funcs.iter().enumerate() {
                    nil_agg_func(agg_func)?.serialize_partial_result(
                        &partial_results[i],
                        &mut tmp_chks_for_spill[partition_num],
                        serialize_helpers,
                    );
                }

                tmp_chks_for_spill[partition_num].append_bytes(key_col_idx, key);
                Ok(())
            })?;

        #[cfg(test)]
        if let Some(gate) = self.spill_helper.spill_gate.lock().clone() {
            gate.pass();
        }

        Self::spill_remaining_data_to_disk(guard.st)
    }

    /// Some tmp chunks may not be full, so we need to manually trigger the spill action.
    // go: HashAggPartialWorker.spillRemainingDataToDisk L1
    fn spill_remaining_data_to_disk(st: &mut PartialSpillState) -> Result<(), Error> {
        for i in 0..spilledPartitionNum {
            if st.tmp_chks_for_spill[i].num_rows() > 0 {
                st.spilled_chunks_io[i].add(&st.tmp_chks_for_spill[i])?;
                st.tmp_chks_for_spill[i].reset();
            }
        }
        Ok(())
    }

    /// Takes ownership of this worker's spilled disk containers for transfer to
    /// [`ParallelHashAggSpillHelper::add_list_in_disks`].
    // glue: transfer worker.spilledChunksIO to spillHelper in fetchChildData cleanup
    pub(crate) fn take_spilled_chunks_io(&self) -> Vec<Arc<DataInDiskByChunks>> {
        std::mem::take(&mut self.state.lock().spilled_chunks_io)
    }

    /// Closes any remaining spilled disk containers owned by this worker on error/cancel.
    // glue: error-path disk cleanup in fetchChildData defer
    pub(crate) fn close_remaining_spilled_chunks_io(&self) {
        let disks = self.take_spilled_chunks_io();
        for disk in disks {
            disk.close();
            let _ =
                tidb_memory::tracker::Tracker::zero_and_detach_keeping_max(disk.get_disk_tracker());
        }
    }

    /// Non-blocking teardown for `HashAggExec::drop` (`N3 §3.5`): tries `state.try_lock()`
    /// first so a `NoSteal` worker never blocks on an active spill thread holding `self.state`;
    /// when contended, offloads the full teardown onto `spawn_blocking`. When uncontended,
    /// marks spill files closed immediately and offloads physical `close`/`unlink` and child
    /// disk-tracker detaches onto `spawn_blocking`. Both offloads hold `final_detach` and drop
    /// all tracked state before releasing it.
    // glue: N3 §3.5 non-blocking Drop teardown (try_lock + spawn_blocking offload)
    pub(crate) fn mark_closed_remaining_spilled_chunks_io(
        self,
        final_detach: Option<Arc<FinalDetach>>,
    ) {
        let maybe_disks = self
            .state
            .try_lock()
            .map(|mut st| std::mem::take(&mut st.spilled_chunks_io));
        let disks = match maybe_disks {
            Some(disks) => disks,
            None => {
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn_blocking(move || {
                        let _detach = final_detach;
                        {
                            let this = self;
                            this.close_remaining_spilled_chunks_io();
                        }
                    });
                } else {
                    self.close_remaining_spilled_chunks_io();
                }
                return;
            }
        };
        if disks.is_empty() {
            return;
        }
        for disk in &disks {
            disk.mark_closed();
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                let _detach = final_detach;
                {
                    let disks = disks;
                    for disk in disks {
                        disk.close();
                        let _ = tidb_memory::tracker::Tracker::zero_and_detach_keeping_max(
                            disk.get_disk_tracker(),
                        );
                    }
                }
            });
        } else {
            for disk in disks {
                disk.close();
                let _ = tidb_memory::tracker::Tracker::zero_and_detach_keeping_max(
                    disk.get_disk_tracker(),
                );
            }
        }
    }
}

/// `HashAggPartialWorker` indicates the partial workers of parallel hash agg execution,
/// the number of which is controlled by `tidb_hashagg_partial_concurrency`.
pub struct HashAggPartialWorker {
    pub(crate) base: BaseHashAggWorker,
    pub(crate) worker_id: usize,
    /// Shared spillable algorithm state (group tables, group keys, spill buffers).
    pub(crate) state: Arc<Mutex<PartialSpillState>>,

    pub(crate) input_rx: mpsc::Receiver<Chunk>,
    pub(crate) output_txs: Vec<mpsc::Sender<KernelTable>>,
    pub(crate) global_output_tx: mpsc::Sender<AfFinalResult>,

    /// Transmits `HashAggInput` back to the data fetcher.
    pub(crate) give_back_tx: mpsc::Sender<HashAggInput>,

    /// Input chunk swapped with chunks received from the fetcher.
    pub(crate) chk: Chunk,

    pub(crate) spill_helper: Arc<ParallelHashAggSpillHelper>,

    pub(crate) inflight_chunk_sync: Arc<WaitGroup>,
}

impl HashAggPartialWorker {
    // go: HashAggPartialWorker.getChildInput L2 (async tokio::select! on watch finishCh + mpsc, M-CH)
    async fn get_child_input(&mut self) -> Option<Chunk> {
        tokio::select! {
            _ = wait_finish(&mut self.base.finish_ch) => None,
            chk = self.input_rx.recv() => chk,
        }
    }

    // go: HashAggPartialWorker.fetchChunkAndProcess L2 (async; parks on Notify while InSpilling outside DoneGuard; DoneGuard for inflightChunkSync; no failpoints)
    async fn fetch_chunk_and_process(
        &mut self,
        ctx: &ExecCtx,
        has_error: &mut bool,
        need_shuffle: &mut bool,
    ) -> bool {
        if self.spill_helper.check_error() {
            *has_error = true;
            return false;
        }

        // Park outside DoneGuard while a spill is active (`D01.10 §3.4(4)`).
        if !self
            .spill_helper
            .wait_for_the_end_of_spill(&mut self.base.finish_ch)
            .await
        {
            return false;
        }

        let wait_start = Instant::now();
        let Some(mut chk) = self.get_child_input().await else {
            return false;
        };

        let _inflight_done = DoneGuard(Arc::clone(&self.inflight_chunk_sync));
        update_wait_time(self.base.stats.as_deref(), wait_start);

        self.chk.swap_columns(&mut chk);
        let give_back_mem = chk.memory_usage();
        let input = HashAggInput {
            chk,
            worker_idx: self.worker_id,
        };
        let sent = tokio::select! {
            _ = wait_finish(&mut self.base.finish_ch) => false,
            res = self.give_back_tx.send(input) => res.is_ok(),
        };
        if !sent {
            // Fetcher will not receive this chunk; release its tracked bytes now.
            let _ = self.base.mem_tracker.consume(-give_back_mem);
            return false;
        }

        let exec_start = Instant::now();
        let update_res = {
            let mut st = self.state.lock();
            let final_concurrency = st.core.partial_results_map.len();
            let agg = AggCtx {
                agg_funcs: &self.base.agg_funcs,
                alloc: &self.base.alloc,
                mem_tracker: &self.base.mem_tracker,
            };
            st.core
                .update_partial_result(ctx, &self.chk, &agg, final_concurrency)
        };
        match update_res {
            Ok(()) => {}
            Err(CoreErr::Regular(err)) => {
                *has_error = true;
                self.process_error(err).await;
                return false;
            }
            Err(CoreErr::MemQuota(err)) => {
                // Mark spill_helper errored so fetcher skips redundant EOF spill on an already-failed
                // query, then report the quota error on globalOutputCh.
                self.spill_helper.set_error();
                tokio::select! {
                    _ = wait_finish(&mut self.base.finish_ch) => {}
                    _ = self.global_output_tx.send(AfFinalResult::err(err)) => {}
                }
                return false;
            }
        }
        update_exec_time(self.base.stats.as_deref(), exec_start);

        // The intermData is guaranteed non-empty if reaching here.
        *need_shuffle = true;
        true
    }

    // go: HashAggPartialWorker.finalizeWorkerProcess L2 (async drain & shuffle; releases drained chunk memory)
    async fn finalize_worker_process(
        &mut self,
        need_shuffle: bool,
        final_concurrency: usize,
        has_error: bool,
    ) {
        // Consume all remaining chunks to avoid hanging the fetcher.
        while let Some(chk) = self.input_rx.recv().await {
            let _ = self.base.mem_tracker.consume(-chk.memory_usage());
            self.inflight_chunk_sync.done();
        }

        if self.base.check_finish_ch_closed() {
            return;
        }

        if has_error {
            return;
        }

        if need_shuffle && self.spill_helper.is_spilled_chunks_io_empty() {
            self.shuffle_interm_data(final_concurrency).await;
        }
    }

    // go: HashAggPartialWorker.run L2 (async task; catch_unwind + ordered cleanup matching Go defer, spec §4.5)
    pub(crate) async fn run(
        mut self,
        ctx: ExecCtx,
        wait_group: Arc<WaitGroup>,
        final_concurrency: usize,
        final_detach: Option<Weak<FinalDetach>>,
    ) {
        let start = Instant::now();
        // Ensures wait_group.done() runs even if the task is aborted on Drop.
        let wg_guard = DoneGuard(wait_group);
        let mut has_error = false;
        let mut need_shuffle = false;

        let res = tidb_base::panic_guard::catch_unwind_future(async {
            while self
                .fetch_chunk_and_process(&ctx, &mut has_error, &mut need_shuffle)
                .await
            {}
        })
        .await;

        if let Err((payload, bt)) = res {
            recovery_hash_agg(&self.global_output_tx, payload, bt).await;
        }

        self.finalize_worker_process(need_shuffle, final_concurrency, has_error)
            .await;

        // Close any leftover spilled disk handles and drop any unshuffled maps so TrackedAlloc
        // returns their bytes before signalling Done. Use `try_lock` first so an early finish
        // while a `BlockingPool` spill thread still holds `self.state.lock()` never blocks the
        // async Tokio/NoSteal worker thread, and hold a `FinalDetach` share across any blocking
        // offload (`#1422`).
        let maybe_disks = self.state.try_lock().map(|mut st| {
            let disks = std::mem::take(&mut st.spilled_chunks_io);
            st.tmp_chks_for_spill.clear();
            st.core.partial_results_map.clear();
            st.alloc.flush();
            let core = &mut st.core;
            try_recycle_buffer(&mut core.partial_results_buffer, &mut core.group_key_buf);
            disks
        });
        match maybe_disks {
            Some(disks) if !disks.is_empty() => {
                let detach = final_detach.as_ref().and_then(Weak::upgrade);
                let _ = spawn_spill_blocking(&ctx, move || {
                    let final_detach = detach;
                    {
                        let disks = disks;
                        for disk in disks {
                            disk.close();
                            let _ = tidb_memory::tracker::Tracker::zero_and_detach_keeping_max(
                                disk.get_disk_tracker(),
                            );
                        }
                    }
                    Owned::new((), final_detach)
                })
                .await;
            }
            Some(_) => {}
            None => {
                let state = Arc::clone(&self.state);
                let detach = final_detach.as_ref().and_then(Weak::upgrade);
                let _ = spawn_spill_blocking(&ctx, move || {
                    let final_detach = detach;
                    {
                        let state = state;
                        let mut st = state.lock();
                        for disk in st.spilled_chunks_io.drain(..) {
                            disk.close();
                            let _ = tidb_memory::tracker::Tracker::zero_and_detach_keeping_max(
                                disk.get_disk_tracker(),
                            );
                        }
                        st.tmp_chks_for_spill.clear();
                        st.core.partial_results_map.clear();
                        st.alloc.flush();
                        let core = &mut st.core;
                        try_recycle_buffer(
                            &mut core.partial_results_buffer,
                            &mut core.group_key_buf,
                        );
                    }
                    Owned::new((), final_detach)
                })
                .await;
            }
        }
        self.base.alloc.flush();

        let _ = self.base.mem_tracker.consume(-self.chk.memory_usage());
        update_worker_time(self.base.stats.as_deref(), start);

        // Drop output senders before Done so partialOutputChs close once the last worker exits.
        self.output_txs.clear();
        drop(wg_guard);
    }

    // go: HashAggPartialWorker.shuffleIntermData L2 (async mpsc send with finishCh select, M-CH)
    async fn shuffle_interm_data(&mut self, final_concurrency: usize) {
        let maps = self.state.lock().core.take_partitions();
        for (i, map) in maps.into_iter().take(final_concurrency).enumerate() {
            tokio::select! {
                _ = wait_finish(&mut self.base.finish_ch) => return,
                res = self.output_txs[i].send(map) => {
                    if res.is_err() {
                        return;
                    }
                }
            }
        }
    }

    // go: HashAggPartialWorker.processError L2 (async mpsc send with finishCh select, M-CH)
    pub(crate) async fn process_error(&mut self, err: Error) {
        tokio::select! {
            _ = wait_finish(&mut self.base.finish_ch) => {}
            _ = self.global_output_tx.send(AfFinalResult::err(err)) => {}
        }
        self.spill_helper.set_error();
    }
}
