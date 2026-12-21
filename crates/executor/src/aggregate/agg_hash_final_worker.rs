//! go-file: pkg/executor/aggregate/agg_hash_final_worker.go
//!
//! Final worker of parallel `HashAggExec` (`D12.3` parts B2 & C, `D01.10` SP7). The worker
//! is a shell (N6 step 1, Rule 14 split): channels, error reporting, stats, disk restore, and
//! the `CheckpointStride` awaits; the merge and the emission run as budgeted synchronous steps
//! of [`HashAggFinalCore`].
//!
//! Mapping differences from Go (spec §4):
//! - Per-row loops (`mergeInputIntoResultMap` and `generateResultAndSend`) include
//!   `CheckpointStride` (N3-A1 §3.1 item 5, spec §4.7) so long merges and emissions yield
//!   cooperatively.
//! - Memory accounting uses A1 `TrackedAlloc` + `mem_tracker.checkpoint()?` (spec §4.6).
//! - Disk-restore (`getInputFromDisk` / `restoreDataFromDisk`) offloads `restoreOnePartition`
//!   onto `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)` (`N3 §3.6`), releasing the
//!   previous partition via `clear_and_shrink()` + `alloc.flush()` before restoring the next.
//! - Failpoint hooks (`intestBeforeFinalWorkerStart`, `intestDuringFinalWorkerRun`, spec
//!   §2.4) are not ported.

use std::any::Any;
use std::sync::{Arc, Weak};
use std::time::Instant;

use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_runtime::{CheckpointStride, DoneGuard, WaitGroup};
use tidb_sessionctx::exprctx::EvalContextRef;
use tokio::sync::mpsc;

use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::{FinalDetach, Owned};

use super::agg_hash_base_worker::{BaseHashAggWorker, wait_finish};
use super::agg_spill::ParallelHashAggSpillHelper;
use super::agg_util::{
    AggWorkerStat, recovery_hash_agg, update_exec_time, update_wait_time, update_worker_time,
};
use super::core::faithful::FaithfulGroupTable;
use super::core::{HashAggFinalCore, KernelTable};

/// Checkpoint stride for per-group loops in the final worker (spec §4.7, N3-A1 §3.1 item 5):
/// the KILL check (and cooperative yield) runs before group 0, 100, 200, ... of each loop.
const FINAL_WORKER_CHECKPOINT_STRIDE: usize = 100;

/// `AfFinalResult` carries either a finalized result chunk (with its give-back channel) or
/// an error from a worker/fetcher to the main `parallelExec` loop.
pub struct AfFinalResult {
    pub(crate) chk: Option<Chunk>,
    pub(crate) err: Option<Error>,
    pub(crate) give_back_tx: Option<mpsc::Sender<Chunk>>,
}

impl AfFinalResult {
    // glue: Go composite literal &AfFinalResult{err: err}
    pub(crate) fn err(err: Error) -> Self {
        Self {
            chk: None,
            err: Some(err),
            give_back_tx: None,
        }
    }

    // glue: Go composite literal &AfFinalResult{chk: chk, giveBackCh: giveBackCh}
    pub(crate) fn chunk(chk: Chunk, give_back_tx: mpsc::Sender<Chunk>) -> Self {
        Self {
            chk: Some(chk),
            err: None,
            give_back_tx: Some(give_back_tx),
        }
    }
}

/// Drop guard recording wait time on every exit path of `getPartialInput` (spec §4.5).
struct WaitTimeGuard<'a> {
    stats: Option<&'a AggWorkerStat>,
    start: Instant,
}

impl Drop for WaitTimeGuard<'_> {
    // glue: defer updateWaitTime(w.stats, waitStart) (M-DEFER, spec §4.5)
    fn drop(&mut self) {
        update_wait_time(self.stats, self.start);
    }
}

/// `HashAggFinalWorker` indicates the final workers of parallel hash agg execution,
/// the number of which is controlled by `tidb_hashagg_final_concurrency`.
pub struct HashAggFinalWorker {
    pub(crate) base: BaseHashAggWorker,

    /// The synchronous algorithm state (the result table).
    pub(crate) core: HashAggFinalCore,
    pub(crate) input_rx: mpsc::Receiver<KernelTable>,
    pub(crate) output_tx: mpsc::Sender<AfFinalResult>,
    pub(crate) final_result_holder_rx: mpsc::Receiver<Chunk>,
    pub(crate) final_result_holder_tx: mpsc::Sender<Chunk>,

    pub(crate) spill_helper: Arc<ParallelHashAggSpillHelper>,
    /// Shared `HashAggExec.alloc` used by `Arc<dyn AggFunc>` instances; flushed alongside
    /// `base.alloc` at quota checkpoints and cleanup (A1).
    pub(crate) exec_alloc: tidb_memory::TrackedAlloc,
    pub(crate) eval_ctx: EvalContextRef,
    pub(crate) exec_ctx: ExecCtx,
    /// Weak handle to the executor's [`FinalDetach`] guard (upgraded before offloading
    /// blocking partition restores so `FinalDetach` cannot run while `restore_one_partition`
    /// or its returned `FaithfulGroupTable` is still alive, `#1422`).
    pub(crate) final_detach: Option<Weak<FinalDetach>>,
}

impl HashAggFinalWorker {
    // go: HashAggFinalWorker.getInputFromDisk L2 (offloads restoreOnePartition onto BlockingPool with FinalDetach share; A1 TrackedAlloc replaces manual restoredMem [N3 §3.6])
    async fn get_input_from_disk(&mut self) -> Result<Option<FaithfulGroupTable>, Error> {
        let spill_helper = Arc::clone(&self.spill_helper);
        let eval_ctx = Arc::clone(&self.eval_ctx);
        let alloc = ColAlloc::Tracked(self.base.alloc.clone());
        let exec_alloc = self.exec_alloc.clone();
        let mem_tracker = Arc::clone(&self.base.mem_tracker);
        let killer = Arc::clone(&self.exec_ctx.killer);
        let final_detach = self.final_detach.as_ref().and_then(Weak::upgrade);
        let owned = spawn_spill_blocking(&self.exec_ctx, move || {
            let final_detach = final_detach;
            let res = {
                let spill_helper = spill_helper;
                let eval_ctx = eval_ctx;
                let alloc = alloc;
                let exec_alloc = exec_alloc;
                let mem_tracker = mem_tracker;
                let killer = killer;
                spill_helper.restore_one_partition(
                    &*eval_ctx,
                    &alloc,
                    &exec_alloc,
                    &mem_tracker,
                    &killer,
                )
            };
            Owned::new(res, final_detach)
        })
        .await?;
        let restored = owned.into_value()?;
        self.base.alloc.flush();
        self.exec_alloc.flush();
        self.base.mem_tracker.checkpoint()?;
        Ok(restored)
    }

    // go: HashAggFinalWorker.getPartialInput L2 (async tokio::select!; WaitTimeGuard for defer updateWaitTime)
    async fn get_partial_input(&mut self) -> Option<KernelTable> {
        let _wait_guard = WaitTimeGuard {
            stats: self.base.stats.as_deref(),
            start: Instant::now(),
        };
        tokio::select! {
            _ = wait_finish(&mut self.base.finish_ch) => None,
            input = self.input_rx.recv() => input,
        }
    }

    // go: HashAggFinalWorker.mergeInputIntoResultMap L2 (async: CheckpointStride in merge loop per spec §4.7; A1 TrackedAlloc checkpoint; fast path skips empty input maps)
    async fn merge_input_into_result_map(&mut self, input: KernelTable) -> Result<(), Error> {
        // Fast paths (empty input; first input becomes the result table) in `begin_merge`.
        let Some(mut src) = self.core.begin_merge(input) else {
            return Ok(());
        };

        let exec_start = Instant::now();
        let eval_ctx = &*self.eval_ctx;
        let exec_ctx = self.exec_ctx.clone();
        // Every call checks; `until` counts the groups left before the next check, so the
        // check runs before group 0, 100, 200, ... and never after the last group.
        let mut stride = CheckpointStride::new(1);
        let mut until = 0;

        while src.len() > 0 {
            if until == 0 {
                stride.checkpoint(&exec_ctx).await?;
                until = FINAL_WORKER_CHECKPOINT_STRIDE;
            }
            until -= self
                .core
                .merge_step(&mut src, until, &self.base.agg_funcs, eval_ctx)?;
        }

        self.base.alloc.flush();
        self.base.mem_tracker.checkpoint()?;
        update_exec_time(self.base.stats.as_deref(), exec_start);
        Ok(())
    }

    // go: HashAggFinalWorker.consumeIntermData L2 (async; no failpoint)
    async fn consume_interm_data(&mut self) -> Result<(), Error> {
        while let Some(input) = self.get_partial_input().await {
            self.merge_input_into_result_map(input).await?;
        }
        Ok(())
    }

    /// Appends finalized results to `result`, flushing whenever `result.is_full()`. Returns
    /// `Some(result)` with the remaining unflushed chunk, or `None` if `finish_ch` closed
    /// while waiting for a fresh result holder.
    // go: HashAggFinalWorker.generateResultAndSend L2 (async: CheckpointStride with KillerHook M-KILL per spec §4.7; finishCh-aware sends; R21 / #384: propagates AppendFinalResult2Chunk errors instead of swallowing them)
    async fn generate_result_and_send(
        &mut self,
        mut result: Chunk,
    ) -> Result<Option<Chunk>, Error> {
        // Every call checks; `until` counts the groups left before the next check, so the
        // check runs before group 0, 100, 200, ... (counting across full chunks) and never
        // after the last group.
        let mut stride = CheckpointStride::new(1);
        let mut until = 0;

        // Drain keys/values out of the map so partial results are freed as rows are emitted.
        let mut groups = self
            .core
            .take_groups(ColAlloc::Tracked(self.base.alloc.clone()));
        let exec_ctx = self.exec_ctx.clone();
        while groups.len() > 0 {
            if until == 0 {
                stride.checkpoint(&exec_ctx).await?;
                until = FINAL_WORKER_CHECKPOINT_STRIDE;
            }
            let eval_ctx = &*self.eval_ctx;
            // Ruling R21 (#384, owner 2026-11-25): propagate AppendFinalResult2Chunk errors
            // instead of Go v8.5.8's log-and-continue (which misaligns chunk columns or
            // panics on out-of-range reads), matching unparallelExec and StreamAggExec.
            // log-skip: HashAggFinalWorker.generateResultAndSend:127 Ruling R21 (#384) propagates AppendFinalResult2Chunk errors instead of log-and-continue
            let (n, full) = self.core.emit_step(
                &mut groups,
                &mut result,
                until,
                &self.base.agg_funcs,
                eval_ctx,
            )?;
            until -= n;

            if full {
                let send_msg = AfFinalResult::chunk(result, self.final_result_holder_tx.clone());
                let sent = tokio::select! {
                    _ = wait_finish(&mut self.base.finish_ch) => false,
                    res = self.output_tx.send(send_msg) => res.is_ok(),
                };
                if !sent {
                    return Ok(None);
                }
                let Some(next_result) = self.receive_final_result_holder().await else {
                    return Ok(None);
                };
                result = next_result;
            }
        }
        Ok(Some(result))
    }

    // go: HashAggFinalWorker.sendFinalResult L2 (async; streams either in-memory map or partition-by-partition disk restore; no failpoint)
    async fn send_final_result(&mut self) {
        let wait_start = Instant::now();
        let Some(mut result) = self.receive_final_result_holder().await else {
            update_wait_time(self.base.stats.as_deref(), wait_start);
            return;
        };
        update_wait_time(self.base.stats.as_deref(), wait_start);

        let exec_start = Instant::now();
        update_exec_time(self.base.stats.as_deref(), exec_start);

        if self.spill_helper.is_spilled_chunks_io_empty() {
            match self.generate_result_and_send(result).await {
                Ok(Some(rem)) => result = rem,
                Ok(None) => return,
                Err(err) => {
                    tokio::select! {
                        _ = wait_finish(&mut self.base.finish_ch) => {}
                        _ = self.output_tx.send(AfFinalResult::err(err)) => {}
                    }
                    return;
                }
            }
        } else {
            loop {
                if self.base.check_finish_ch_closed() {
                    return;
                }
                let (eof, has_error) = self.restore_data_from_disk().await;
                if has_error {
                    return;
                }
                if eof {
                    break;
                }
                match self.generate_result_and_send(result).await {
                    Ok(Some(rem)) => result = rem,
                    Ok(None) => return,
                    Err(err) => {
                        tokio::select! {
                            _ = wait_finish(&mut self.base.finish_ch) => {}
                            _ = self.output_tx.send(AfFinalResult::err(err)) => {}
                        }
                        return;
                    }
                }
            }
        }

        let send_msg = AfFinalResult::chunk(result, self.final_result_holder_tx.clone());
        tokio::select! {
            _ = wait_finish(&mut self.base.finish_ch) => {}
            _ = self.output_tx.send(send_msg) => {}
        }
    }

    // go: HashAggFinalWorker.restoreDataFromDisk L2 (async BlockingPool restore; releases previous partition via A1 TrackedAlloc flush before loading next partition)
    async fn restore_data_from_disk(&mut self) -> (bool, bool) {
        // Release the memory used by the previous partition before restoring the next one.
        self.core.clear_and_shrink();
        self.base.alloc.flush();
        self.exec_alloc.flush();

        match self.get_input_from_disk().await {
            Ok(Some(restored)) => {
                self.core.set_restored_table(restored);
                (false, false)
            }
            Ok(None) => {
                // All 256 partitions have been restored.
                (true, false)
            }
            Err(err) => {
                tokio::select! {
                    _ = wait_finish(&mut self.base.finish_ch) => {}
                    _ = self.output_tx.send(AfFinalResult::err(err)) => {}
                }
                (false, true)
            }
        }
    }

    // go: HashAggFinalWorker.receiveFinalResultHolder L2 (async tokio::select! on watch finishCh + mpsc, M-CH)
    async fn receive_final_result_holder(&mut self) -> Option<Chunk> {
        tokio::select! {
            _ = wait_finish(&mut self.base.finish_ch) => None,
            result = self.final_result_holder_rx.recv() => result,
        }
    }

    // go: HashAggFinalWorker.run L2 (async task; catch_unwind + cleanup matching Go defer)
    pub(crate) async fn run(
        mut self,
        wait_group: Arc<WaitGroup>,
        partial_worker_waiter: Arc<WaitGroup>,
        final_detach: Option<Weak<FinalDetach>>,
    ) {
        self.final_detach = final_detach;
        let start = Instant::now();
        let wg_guard = DoneGuard(wait_group);

        let res = tidb_base::panic_guard::catch_unwind_future(async {
            partial_worker_waiter.wait().await;

            if self.spill_helper.check_error() {
                return;
            }
            if self.spill_helper.is_spilled_chunks_io_empty()
                && let Err(err) = self.consume_interm_data().await
            {
                tokio::select! {
                    _ = wait_finish(&mut self.base.finish_ch) => {}
                    _ = self.output_tx.send(AfFinalResult::err(err)) => {}
                }
                return;
            }
            self.send_final_result().await;
        })
        .await;

        self.cleanup(start, res.err(), wg_guard).await;
    }

    // go: HashAggFinalWorker.cleanup L2 (async panic recovery send; drops tracked map before Done)
    async fn cleanup(
        mut self,
        start: Instant,
        panic_info: Option<(Box<dyn Any + Send>, Option<String>)>,
        wg_guard: DoneGuard,
    ) {
        if let Some((r, bt)) = panic_info {
            recovery_hash_agg(&self.output_tx, r, bt).await;
        }
        // Release partialResultMap bytes into TrackedAlloc before Done.
        self.core.clear_and_shrink();
        self.base.alloc.flush();
        self.exec_alloc.flush();
        update_worker_time(self.base.stats.as_deref(), start);
        drop(wg_guard);
    }
}
