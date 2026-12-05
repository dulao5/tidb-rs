//! go-file: pkg/executor/aggregate/agg_hash_partial_worker.go
//!
//! Partial worker of parallel `HashAggExec` (D12.3 part B2). The worker is a shell (N6 step 1,
//! Rule 14 split): channels, the input chunk, error reporting and stats; the synchronous
//! `updatePartialResult` is in [`HashAggPartialCore`].
//!
//! Mapping differences from Go (spec §4):
//! - `giveBackCh` carries `HashAggInput { chk, worker_idx }` back to the fetcher (worker
//!   index instead of a channel sender so dropping `partial_input_txs` in the fetcher closes
//!   every partial worker's input channel, spec §4.3).
//! - `partialResultsBuffer` and the memory accounting: see [`HashAggPartialCore`].
//! - Failpoint hooks (`intestDuringPartialWorkerRun`, `intestBeforePartialWorkerRun`, spec
//!   §2.4) are not ported; spill-to-disk methods (`prepareForSpill`, `spillDataToDisk`,
//!   `spillDataToDiskImpl`, `spillRemainingDataToDisk`) belong to Part C (D01.10).

use std::sync::Arc;
use std::sync::atomic::AtomicI64;
use std::time::Instant;

use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_in_disk::DataInDiskByChunks;
use tidb_runtime::{DoneGuard, WaitGroup};
use tokio::sync::mpsc;

use crate::exec::ExecCtx;

use super::agg_hash_base_worker::{BaseHashAggWorker, wait_finish};
use super::agg_hash_executor::HashAggInput;
use super::agg_hash_final_worker::AfFinalResult;
use super::agg_spill::ParallelHashAggSpillHelper;
use super::agg_util::{
    recovery_hash_agg, try_recycle_buffer, update_exec_time, update_wait_time, update_worker_time,
};
use super::core::{AggCtx, CoreErr, HashAggPartialCore, L1GroupTable};

/// `HashAggPartialWorker` indicates the partial workers of parallel hash agg execution,
/// the number of which is controlled by `tidb_hashagg_partial_concurrency`.
pub struct HashAggPartialWorker {
    pub(crate) base: BaseHashAggWorker,
    pub(crate) worker_id: usize,
    /// The synchronous algorithm state (group tables, group keys, evaluation state).
    pub(crate) core: HashAggPartialCore<L1GroupTable>,

    pub(crate) input_rx: mpsc::Receiver<Chunk>,
    pub(crate) output_txs: Vec<mpsc::Sender<L1GroupTable>>,
    pub(crate) global_output_tx: mpsc::Sender<AfFinalResult>,

    /// Transmits `HashAggInput` back to the data fetcher.
    pub(crate) give_back_tx: mpsc::Sender<HashAggInput>,

    #[allow(dead_code)] // Retained for Part C spill.
    pub(crate) partial_results_map_mem: AtomicI64,

    /// Input chunk swapped with chunks received from the fetcher.
    pub(crate) chk: Chunk,

    pub(crate) spill_helper: Arc<ParallelHashAggSpillHelper>,
    pub(crate) spilled_chunks_io: Vec<Arc<DataInDiskByChunks>>,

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

    // go: HashAggPartialWorker.fetchChunkAndProcess L2 (async; DoneGuard for inflightChunkSync; no failpoints)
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
        let final_concurrency = self.core.partial_results_map.len();
        let agg = AggCtx {
            agg_funcs: &self.base.agg_funcs,
            alloc: &self.base.alloc,
            mem_tracker: &self.base.mem_tracker,
        };
        match self
            .core
            .update_partial_result(ctx, &self.chk, &agg, final_concurrency)
        {
            Ok(()) => {}
            Err(CoreErr::Regular(err)) => {
                *has_error = true;
                self.process_error(err).await;
                return false;
            }
            Err(CoreErr::MemQuota(err)) => {
                // Go's Consume panics and is recovered by recoveryHashAgg: reports the error
                // to globalOutputCh without calling spillHelper.setError() or setting hasError
                // (consistent with fetchChildData and spec §4.5).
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

        // Close any spilled disk handles (empty in Part B) and drop any unshuffled maps so
        // TrackedAlloc returns their bytes before signalling Done.
        for disk in self.spilled_chunks_io.drain(..) {
            disk.close();
        }
        self.core.partial_results_map.clear();
        self.base.alloc.flush();

        let _ = self.base.mem_tracker.consume(-self.chk.memory_usage());
        update_worker_time(self.base.stats.as_deref(), start);

        // Drop output senders before Done so partialOutputChs close once the last worker exits.
        self.output_txs.clear();
        drop(wg_guard);

        try_recycle_buffer(
            &mut self.core.partial_results_buffer,
            &mut self.core.group_key_buf,
        );
    }

    // go: HashAggPartialWorker.shuffleIntermData L2 (async mpsc send with finishCh select, M-CH)
    async fn shuffle_interm_data(&mut self, final_concurrency: usize) {
        let maps = self.core.take_partitions();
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
