//! go-file: pkg/executor/join/hash_join_base.go
//!
//! The worker shell's common part (spec `specs/D12.6-hash-join/spec.md` §4.4–§4.6): the
//! build side fetcher, the probe side fetcher with its wait for the build, the channels
//! between them and the runtime statistics.
//!
//! Mapping (M-GO, M-CH, M-WG): goroutines are tasks (`hash_join_v1.rs` spawns them); the
//! channels are tokio `mpsc` channels with Go's capacities; a Go `close` is the drop of the
//! last sender (each task holds its own clone, dropped when it ends); `closeCh` and `doneCh`
//! are watch channels (`FinishCh`). Go's `recover` handlers run after the body
//! (`catch_unwind_future`, M-PANIC).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use tidb_base::Error;
use tidb_chunk::alloc::Allocator;
use tidb_chunk::chunk::{self, Chunk};
use tidb_execdetails::execdetails::{RuntimeStats, TpHashJoinRuntimeStats, format_duration};
use tidb_memory::tracker::Tracker;
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_runtime::WaitGroup;
use tokio::sync::mpsc;

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, Executor};
use crate::sortexec::sort_util::{FinishCh, get_recover_error};

/// hashjoinWorkerResult stores the result of join workers,
/// `src` is for Chunk reuse: the main goroutine will get the join result chunk `chk`,
/// and push `chk` into `src` after processing, join worker goroutines get the empty chunk from `src`
/// and push new data into this chunk.
#[derive(Debug, Default)]
pub struct HashjoinWorkerResult {
    pub chk: Option<Chunk>,
    pub err: Option<Error>,
    pub src: Option<mpsc::Sender<Chunk>>,
}

/// The shared runtime part of Go's `hashJoinCtxBase` (its configuration is in
/// `HashJoinCtxV1`): each task holds a clone; the senders it holds are dropped when the task
/// ends.
#[derive(Clone, Debug)]
pub struct HashJoinCtxBase {
    /// Concurrency is the number of partition, build and join workers.
    pub concurrency: usize,
    pub join_result_ch: mpsc::Sender<HashjoinWorkerResult>,
    /// closeCh add a lock for closing executor.
    pub close_ch: FinishCh,
    pub finished: Arc<AtomicBool>,
    /// `buildFinished`: received by the probe side fetcher (`wait4BuildSide`) and drained by
    /// `Close`, hence shared.
    pub build_finished: Arc<tokio::sync::Mutex<mpsc::Receiver<Error>>>,
    pub join_type: JoinType,
    /// track memory usage.
    pub mem_tracker: Arc<Tracker>,
    /// track disk usage.
    pub disk_tracker: Arc<Tracker>,
    /// `SessCtx.GetSessionVars().InitChunkSize` / `MaxChunkSize` (N2).
    pub init_chunk_size: usize,
    pub max_chunk_size: usize,
    /// ChunkAllocPool: the executor's `AllocPool` (`executorBuilder.buildHashJoin`).
    pub chunk_alloc_pool: Arc<dyn Allocator>,
}

/// probeChkResource stores the result of the join probe side fetch worker,
/// `dest` is for Chunk reuse: after join workers process the probe side chunk which is read from `dest`,
/// they'll store the used chunk as `chk`, and then the probe side fetch worker will put new data into `chk` and write `chk` into dest.
#[derive(Debug)]
///
/// `dest` is a weak sender: the resource circulates between the fetcher and the workers,
/// and must not keep the worker's channel open after the fetcher closes it (Go closes it
/// explicitly, M-CH).
pub struct ProbeChkResource {
    pub chk: Chunk,
    pub dest: mpsc::WeakSender<Chunk>,
}

/// The probe side fetcher (Go's `probeSideTupleFetcherBase`): it owns the probe side child
/// while its task runs.
pub struct ProbeSideTupleFetcherBase {
    pub probe_side_exec: Box<dyn Executor>,
    pub probe_chk_resource_ch: Option<mpsc::Receiver<ProbeChkResource>>,
    /// `None` once closed (`handleProbeSideFetcherPanic`).
    pub probe_result_chs: Vec<mpsc::Sender<Chunk>>,
    pub required_rows: Arc<AtomicI64>,
    pub join_result_channel: Option<mpsc::Sender<HashjoinWorkerResult>>,
    pub(crate) fetch_errored: bool,
}

/// The other ends of the channels `initializeForProbeBase` makes: the senders of
/// `probeChkResourceCh` (kept by the executor and given to the workers) and the receivers
/// of `probeResultChs` (one per worker).
pub struct ProbeBaseChannels {
    pub probe_chk_resource_ch: mpsc::Sender<ProbeChkResource>,
    pub probe_result_chs: Vec<mpsc::Receiver<Chunk>>,
}

impl ProbeSideTupleFetcherBase {
    /// The weak sender of worker `i`'s `probeResultCh` (its resources' `dest`).
    // glue: probeResultChs[i] as a resource destination (M-CH)
    pub fn probe_result_dest(&self, i: usize) -> mpsc::WeakSender<Chunk> {
        self.probe_result_chs[i].downgrade()
    }

    /// A fetcher of the probe side child (Go: the builder sets `ProbeSideExec`).
    // glue: Go struct literal probeSideTupleFetcherBase{ProbeSideExec: ...}
    pub fn new(probe_side_exec: Box<dyn Executor>) -> ProbeSideTupleFetcherBase {
        ProbeSideTupleFetcherBase {
            probe_side_exec,
            probe_chk_resource_ch: None,
            probe_result_chs: Vec::new(),
            required_rows: Arc::new(AtomicI64::new(0)),
            join_result_channel: None,
            fetch_errored: false,
        }
    }

    /// The channels' other ends are returned (module doc).
    // go: probeSideTupleFetcherBase.initializeForProbeBase L2 (returns the other ends of the channels [M-CH])
    pub fn initialize_for_probe_base(
        &mut self,
        concurrency: usize,
        join_result_channel: mpsc::Sender<HashjoinWorkerResult>,
    ) -> ProbeBaseChannels {
        // fetcher.probeResultChs is for transmitting the chunks which store the data of
        // ProbeSideExec, it'll be written by probe side worker goroutine, and read by join
        // workers.
        let mut probe_result_rxs = Vec::with_capacity(concurrency);
        self.probe_result_chs = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let (tx, rx) = mpsc::channel(1);
            self.probe_result_chs.push(tx);
            probe_result_rxs.push(rx);
        }
        // fetcher.probeChkResourceCh is for transmitting the used ProbeSideExec chunks from
        // join workers to ProbeSideExec worker.
        let (tx, rx) = mpsc::channel(concurrency);
        for i in 0..concurrency {
            tx.try_send(ProbeChkResource {
                chk: exec::new_first_chunk(self.probe_side_exec.as_ref()),
                dest: self.probe_result_chs[i].downgrade(),
            })
            .expect("the channel has room for every resource");
        }
        self.probe_chk_resource_ch = Some(rx);
        self.join_result_channel = Some(join_result_channel);
        ProbeBaseChannels {
            probe_chk_resource_ch: tx,
            probe_result_chs: probe_result_rxs,
        }
    }

    /// The fetcher's recover handler: closes `probeResultChs` (always, Go's handler runs on
    /// every exit) and sends the panic's error.
    // go: probeSideTupleFetcherBase.handleProbeSideFetcherPanic L1 [M-PANIC]
    pub async fn handle_probe_side_fetcher_panic(
        &mut self,
        r: Option<Box<dyn std::any::Any + Send>>,
    ) {
        self.probe_result_chs.clear();
        if let Some(r) = r
            && let Some(ch) = &self.join_result_channel
        {
            let _ = ch
                .send(HashjoinWorkerResult {
                    err: Some(get_recover_error(r)),
                    ..HashjoinWorkerResult::default()
                })
                .await;
        }
        self.join_result_channel = None;
    }

    // go: probeSideTupleFetcherBase.getProbeSideResource L1
    async fn get_probe_side_resource(
        &mut self,
        should_limit_probe_fetch_size: bool,
        max_chunk_size: usize,
        hash_join_ctx: &HashJoinCtxBase,
    ) -> Option<ProbeChkResource> {
        if hash_join_ctx.finished.load(Ordering::SeqCst) {
            return None;
        }

        let mut close_ch = hash_join_ctx.close_ch.clone();
        let rx = self.probe_chk_resource_ch.as_mut()?;
        let mut probe_side_resource = tokio::select! {
            _ = close_ch.closed() => return None,
            r = rx.recv() => r?,
        };
        if should_limit_probe_fetch_size {
            let required = self.required_rows.load(Ordering::SeqCst);
            probe_side_resource
                .chk
                .set_required_rows(required as isize, max_chunk_size);
        }
        Some(probe_side_resource)
    }

    /// fetchProbeSideChunks get chunks from fetches chunks from the big table in a background goroutine
    /// and sends the chunks to multiple channels which will be read by multiple join workers.
    ///
    /// `triggerIntest` and the failpoints are not ported (test hooks).
    #[allow(clippy::too_many_arguments)]
    // go: probeSideTupleFetcherBase.fetchProbeSideChunks L2 (triggerIntest and failpoints not ported; the closures are &dyn Fn)
    pub async fn fetch_probe_side_chunks(
        &mut self,
        ctx: &ExecCtx,
        max_chunk_size: usize,
        is_build_empty: &(dyn Fn() -> bool + Send + Sync),
        check_spill: &(dyn Fn() -> bool + Send + Sync),
        can_skip_if_build_empty: bool,
        need_scan_after_probe_done: bool,
        should_limit_probe_fetch_size: bool,
        hash_join_ctx: &HashJoinCtxBase,
    ) {
        let mut has_waited_for_build = false;
        loop {
            let Some(probe_side_resource) = self
                .get_probe_side_resource(
                    should_limit_probe_fetch_size,
                    max_chunk_size,
                    hash_join_ctx,
                )
                .await
            else {
                return;
            };
            let ProbeChkResource {
                chk: mut probe_side_result,
                dest,
            } = probe_side_resource;
            if let Err(err) =
                exec::next(ctx, self.probe_side_exec.as_mut(), &mut probe_side_result).await
            {
                self.fetch_errored = true;
                let _ = hash_join_ctx
                    .join_result_ch
                    .send(HashjoinWorkerResult {
                        err: Some(err),
                        ..HashjoinWorkerResult::default()
                    })
                    .await;
                return;
            }

            if !has_waited_for_build {
                let skip_probe = wait4_build_side(
                    is_build_empty,
                    check_spill,
                    can_skip_if_build_empty,
                    need_scan_after_probe_done,
                    hash_join_ctx,
                )
                .await;
                if skip_probe {
                    // there is no need to probe, so just return
                    return;
                }
                has_waited_for_build = true;
            }

            if probe_side_result.num_rows() == 0 {
                return;
            }

            // The channel is open while this fetcher runs (it closes it when it returns); the
            // worker is gone only when the executor is dropped (its tasks are aborted).
            if let Some(dest) = dest.upgrade() {
                let _ = dest.send(probe_side_result).await;
            }
        }
    }
}

/// wait4BuildSide waits for the build: `skipProbe` when the executor is closed, the build
/// failed (the error is sent to the result channel), or the build side is empty and the
/// join can skip the probe.
// go: wait4BuildSide L2 (the closures are &dyn Fn; buildFinished is shared with Close [M-CH])
pub async fn wait4_build_side(
    is_build_empty: &(dyn Fn() -> bool + Send + Sync),
    check_spill: &(dyn Fn() -> bool + Send + Sync),
    can_skip_if_build_empty: bool,
    need_scan_after_probe_done: bool,
    hash_join_ctx: &HashJoinCtxBase,
) -> bool {
    let mut err = None;
    let mut skip_probe = false;
    let mut build_finishes = false;
    let mut close_ch = hash_join_ctx.close_ch.clone();
    {
        let mut build_finished = hash_join_ctx.build_finished.lock().await;
        tokio::select! {
            _ = close_ch.closed() => {
                // current executor is closed, no need to probe
                skip_probe = true;
            }
            r = build_finished.recv() => {
                match r {
                    Some(e) => {
                        // build meet error, no need to probe
                        err = Some(e);
                        skip_probe = true;
                    }
                    None => build_finishes = true,
                }
            }
        }
    }
    // only check build empty if build finishes
    if build_finishes && is_build_empty() && !check_spill() && can_skip_if_build_empty {
        // if build side is empty, can skip probe if canSkipIfBuildEmpty is true(e.g. inner join)
        skip_probe = true;
    }
    if let Some(err) = err {
        // if err is not nil, send out the error
        let _ = hash_join_ctx
            .join_result_ch
            .send(HashjoinWorkerResult {
                err: Some(err),
                ..HashjoinWorkerResult::default()
            })
            .await;
    } else if skip_probe {
        // if skipProbe is true and there is no need to scan hash table after probe, just the whole hash join is finished
        if !need_scan_after_probe_done {
            hash_join_ctx.finished.store(true, Ordering::SeqCst);
        }
    }
    skip_probe
}

/// The channels of one probe worker (Go's `probeWorkerBase` fields).
#[derive(Debug)]
pub struct ProbeWorkerBase {
    pub worker_id: usize,
    pub probe_chk_resource_ch: mpsc::Sender<ProbeChkResource>,
    pub join_chk_resource_ch: mpsc::Receiver<Chunk>,
    /// The sender of `joinChkResourceCh` (`hashjoinWorkerResult.src`).
    pub join_chk_resource_tx: mpsc::Sender<Chunk>,
    pub probe_result_ch: mpsc::Receiver<Chunk>,
    /// The `dest` of the resources this worker gives back (a weak sender of
    /// `probe_result_ch`, see `ProbeChkResource`).
    pub probe_result_dest: mpsc::WeakSender<Chunk>,
}

/// worker.joinChkResourceCh is for transmitting the reused join result chunks
/// from the main thread to probe worker goroutines.
// go: probeWorkerBase.initializeForProbe L2 (makes the probeWorkerBase [M-CH])
pub fn initialize_for_probe(
    worker_id: usize,
    probe_chk_resource_ch: mpsc::Sender<ProbeChkResource>,
    probe_result_ch: mpsc::Receiver<Chunk>,
    probe_result_dest: mpsc::WeakSender<Chunk>,
    join_exec: &dyn Executor,
) -> ProbeWorkerBase {
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(exec::new_first_chunk(join_exec))
        .expect("the channel has room for the chunk");
    ProbeWorkerBase {
        worker_id,
        probe_chk_resource_ch,
        join_chk_resource_ch: rx,
        join_chk_resource_tx: tx,
        probe_result_ch,
        probe_result_dest,
    }
}

/// The build side fetcher (Go's `buildWorkerBase`): it owns the build side child while its
/// task runs.
pub struct BuildWorkerBase {
    pub build_side_exec: Box<dyn Executor>,
}

// go: syncerAdd L1
pub fn syncer_add(syncer: Option<&WaitGroup>) {
    if let Some(syncer) = syncer {
        syncer.add(1);
    }
}

// go: syncerDone L1
pub fn syncer_done(syncer: Option<&WaitGroup>) {
    if let Some(syncer) = syncer {
        syncer.done();
    }
}

/// The spill helper of hash join v2 (`*hashJoinSpillHelper`).
pub use super::hash_join_spill_helper::{HashJoinSpillHelper, WorkerRowTablesSlot};

/// Waits for all Phase-1 build workers to finish their in-flight chunks and spills selected
/// partitions to disk whenever `spill_helper.is_spill_needed()` is true
/// (Go `checkAndSpillRowTableIfNeeded`).
// go: checkAndSpillRowTableIfNeeded L2 (selects on done_ch/close_ch alongside syncer.wait to stay deadlock-free on worker error/panic; offloads disk I/O to BlockingPool)
#[allow(clippy::too_many_arguments)]
pub(crate) async fn check_and_spill_row_table_if_needed(
    ctx: &ExecCtx,
    fetcher_and_worker_syncer: Option<&WaitGroup>,
    spill_helper: Option<&Arc<HashJoinSpillHelper>>,
    worker_slots: Option<&[WorkerRowTablesSlot]>,
    done_ch: &mut FinishCh,
    close_ch: &mut FinishCh,
    final_detach: Option<Arc<crate::final_detach::FinalDetach>>,
) -> Result<(), Error> {
    let (Some(syncer), Some(helper), Some(slots)) =
        (fetcher_and_worker_syncer, spill_helper, worker_slots)
    else {
        return Ok(());
    };
    if helper.is_spill_needed() {
        tokio::select! {
            biased;
            _ = done_ch.closed() => return Ok(()),
            _ = close_ch.closed() => return Ok(()),
            _ = syncer.wait() => {}
        }
        return helper
            .spill_row_table_from_slots(ctx, slots, &ctx.killer, final_detach)
            .await;
    }
    Ok(())
}

impl BuildWorkerBase {
    /// fetchBuildSideRows fetches all rows from build side executor, and append them
    /// to e.buildSideResult.
    ///
    /// `chk_ch` is dropped (closed) when the function returns, after the deferred spill of
    /// remaining rows for already-spilled partitions (Go `hash_join_base.go:262-285`). A panic
    /// of the body is sent to `err_ch`, as Go's deferred `recover` does. Failpoints and
    /// `triggerIntest` are not ported.
    #[allow(clippy::too_many_arguments)]
    // go: buildWorkerBase.fetchBuildSideRows L2 (failpoints and triggerIntest not ported; chkCh is closed by its drop after spillRemainingRows [M-CH, M-DEFER, M-PANIC])
    pub(crate) async fn fetch_build_side_rows(
        &mut self,
        ctx: &ExecCtx,
        hash_join_ctx: &HashJoinCtxBase,
        fetcher_and_worker_syncer: Option<&WaitGroup>,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        worker_slots: Option<&[WorkerRowTablesSlot]>,
        final_detach: Option<Arc<crate::final_detach::FinalDetach>>,
        chk_ch: mpsc::Sender<Chunk>,
        err_ch: &mpsc::Sender<Error>,
        done_ch: FinishCh,
    ) {
        // We must put the close of chkCh after the place of spilling remaining rows or there will be data race
        let chk_ch = chk_ch;
        let mut done_check = done_ch.clone();
        let mut close_check = hash_join_ctx.close_ch.clone();
        let mut has_error = false;

        let ret = tidb_base::panic_guard::catch_unwind_future(self.fetch_build_side_rows_body(
            ctx,
            hash_join_ctx,
            fetcher_and_worker_syncer,
            spill_helper,
            worker_slots,
            final_detach.clone(),
            &chk_ch,
            err_ch,
            done_ch,
            &mut has_error,
        ))
        .await;
        if let Err((r, _)) = ret {
            has_error = true;
            let _ = err_ch.try_send(get_recover_error(r));
        }

        if !has_error
            && !hash_join_ctx.finished.load(Ordering::SeqCst)
            && !done_check.is_closed()
            && !close_check.is_closed()
            && let (Some(syncer), Some(helper), Some(slots)) =
                (fetcher_and_worker_syncer, spill_helper, worker_slots)
            && helper.is_spill_triggered()
        {
            let synced = tokio::select! {
                biased;
                _ = done_check.closed() => false,
                _ = close_check.closed() => false,
                _ = syncer.wait() => true,
            };
            if synced
                && let Err(err) = helper
                    .spill_remaining_rows(ctx, slots, &ctx.killer, final_detach)
                    .await
            {
                let _ = err_ch.try_send(err);
            }
        }
        drop(chk_ch);
    }

    /// The loop of `fetchBuildSideRows` under its deferred `recover`.
    // glue: the body of fetchBuildSideRows under its deferred recover (M-PANIC)
    #[allow(clippy::too_many_arguments)]
    async fn fetch_build_side_rows_body(
        &mut self,
        ctx: &ExecCtx,
        hash_join_ctx: &HashJoinCtxBase,
        fetcher_and_worker_syncer: Option<&WaitGroup>,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        worker_slots: Option<&[WorkerRowTablesSlot]>,
        final_detach: Option<Arc<crate::final_detach::FinalDetach>>,
        chk_ch: &mpsc::Sender<Chunk>,
        err_ch: &mpsc::Sender<Error>,
        mut done_ch: FinishCh,
        has_error: &mut bool,
    ) {
        let mut next_chunk_cap = hash_join_ctx.init_chunk_size;
        let max_chunk_size = hash_join_ctx.max_chunk_size;
        if next_chunk_cap == 0 {
            next_chunk_cap = chunk::InitialCapacity;
        }
        let mut close_ch = hash_join_ctx.close_ch.clone();
        loop {
            if let Err(err) = check_and_spill_row_table_if_needed(
                ctx,
                fetcher_and_worker_syncer,
                spill_helper,
                worker_slots,
                &mut done_ch,
                &mut close_ch,
                final_detach.clone(),
            )
            .await
            {
                *has_error = true;
                let _ = err_ch.try_send(err);
                return;
            }
            if hash_join_ctx.finished.load(Ordering::SeqCst) {
                return;
            }

            let chk_cap = next_chunk_cap.min(max_chunk_size);
            let mut chk = hash_join_ctx.chunk_alloc_pool.alloc(
                self.build_side_exec.ret_field_types(),
                chk_cap,
                max_chunk_size,
            );
            if let Err(err) = exec::next(ctx, self.build_side_exec.as_mut(), &mut chk).await {
                *has_error = true;
                let _ = err_ch.try_send(err);
                return;
            }

            let rows = chk.num_rows();
            if rows == 0 {
                return;
            }

            if rows >= chk_cap && next_chunk_cap < max_chunk_size {
                next_chunk_cap = (next_chunk_cap * 2).max(rows).min(max_chunk_size);
            }
            syncer_add(fetcher_and_worker_syncer);
            tokio::select! {
                _ = done_ch.closed() => {
                    syncer_done(fetcher_and_worker_syncer);
                    return;
                }
                _ = close_ch.closed() => {
                    syncer_done(fetcher_and_worker_syncer);
                    return;
                }
                sent = chk_ch.send(chk) => {
                    if sent.is_err() {
                        syncer_done(fetcher_and_worker_syncer);
                        // glue: the build task is gone (the executor was dropped, which
                        // aborts this task too).
                        return;
                    }
                }
            }
        }
    }
}

/// `hashStatistic`: shared by a hash row container, its shallow copies and the probe
/// tasks. NOTE: probeCollision may be accessed from multiple goroutines concurrently.
#[derive(Debug, Default)]
pub struct HashStatistic {
    pub probe_collision: AtomicI64,
    /// `buildTableElapse`, in nanoseconds.
    pub build_table_elapse: AtomicI64,
}

/// The values of a `hashStatistic` (Go copies the struct).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HashStatisticValues {
    pub probe_collision: i64,
    /// `buildTableElapse` (a Go `time.Duration`: nanoseconds).
    pub build_table_elapse: i64,
}

impl HashStatistic {
    /// A copy of the values (`*e.RowContainer.stat`).
    // glue: Go struct copy of hashStatistic
    pub fn values(&self) -> HashStatisticValues {
        HashStatisticValues {
            probe_collision: self.probe_collision.load(Ordering::Relaxed),
            build_table_elapse: self.build_table_elapse.load(Ordering::Relaxed),
        }
    }

    // glue: Go struct copy of hashStatistic
    pub fn from_values(v: HashStatisticValues) -> HashStatistic {
        HashStatistic {
            probe_collision: AtomicI64::new(v.probe_collision),
            build_table_elapse: AtomicI64::new(v.build_table_elapse),
        }
    }

    // go: hashStatistic.String L1
    pub fn string(&self) -> String {
        let v = self.values();
        format!(
            "probe_collision:{}, build:{}",
            v.probe_collision,
            format_duration(v.build_table_elapse)
        )
    }
}

/// The runtime stats of hash join v1. The fields the tasks write are atomics (Go adds them
/// atomically, or writes them from one goroutine before `Close` reads them).
#[derive(Debug, Default)]
pub struct HashJoinRuntimeStats {
    /// `fetchAndBuildHashTable`, in nanoseconds.
    pub fetch_and_build_hash_table: AtomicI64,
    pub hash_stat: HashStatisticValues,
    pub fetch_and_probe: AtomicI64,
    pub probe: AtomicI64,
    pub concurrent: usize,
    pub max_fetch_and_probe: AtomicI64,
    // fetchAndBuildStartTime: only hash join v2 sets it.
}

impl HashJoinRuntimeStats {
    /// A copy of the values (the body of Go's `Clone`).
    // glue: Go struct copy of hashJoinRuntimeStats
    pub fn snapshot(&self) -> HashJoinRuntimeStats {
        HashJoinRuntimeStats {
            fetch_and_build_hash_table: AtomicI64::new(
                self.fetch_and_build_hash_table.load(Ordering::SeqCst),
            ),
            hash_stat: self.hash_stat,
            fetch_and_probe: AtomicI64::new(self.fetch_and_probe.load(Ordering::SeqCst)),
            probe: AtomicI64::new(self.probe.load(Ordering::SeqCst)),
            concurrent: self.concurrent,
            max_fetch_and_probe: AtomicI64::new(self.max_fetch_and_probe.load(Ordering::SeqCst)),
        }
    }

    // go: hashJoinRuntimeStats.setMaxFetchAndProbeTime L1
    pub fn set_max_fetch_and_probe_time(&self, t: i64) {
        loop {
            let value = self.max_fetch_and_probe.load(Ordering::SeqCst);
            if t <= value {
                return;
            }
            if self
                .max_fetch_and_probe
                .compare_exchange(value, t, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }
}

/// `time.Duration(v)`: the durations are Go's (nanoseconds, `execdetails`'s `Duration`).
// glue: time.Duration(int64)
fn nanos(v: i64) -> i64 {
    v
}

impl RuntimeStats for HashJoinRuntimeStats {
    // go: hashJoinRuntimeStats.String L1
    fn string(&self) -> String {
        let mut buf = String::with_capacity(128);
        let fetch_and_build_hash_table = self.fetch_and_build_hash_table.load(Ordering::SeqCst);
        if fetch_and_build_hash_table > 0 {
            buf.push_str("build_hash_table:{total:");
            buf.push_str(&format_duration(fetch_and_build_hash_table));
            buf.push_str(", fetch:");
            buf.push_str(&format_duration(
                fetch_and_build_hash_table - self.hash_stat.build_table_elapse,
            ));
            buf.push_str(", build:");
            buf.push_str(&format_duration(self.hash_stat.build_table_elapse));
            buf.push('}');
        }
        let probe = self.probe.load(Ordering::SeqCst);
        if probe > 0 {
            let fetch_and_probe = self.fetch_and_probe.load(Ordering::SeqCst);
            buf.push_str(", probe:{concurrency:");
            buf.push_str(&self.concurrent.to_string());
            buf.push_str(", total:");
            buf.push_str(&format_duration(nanos(fetch_and_probe)));
            buf.push_str(", max:");
            buf.push_str(&format_duration(nanos(
                self.max_fetch_and_probe.load(Ordering::SeqCst),
            )));
            buf.push_str(", probe:");
            buf.push_str(&format_duration(nanos(probe)));
            // fetch time is the time wait fetch result from its child executor,
            // wait time is the time wait its parent executor to fetch the joined result
            buf.push_str(", fetch and wait:");
            buf.push_str(&format_duration(nanos(fetch_and_probe - probe)));
            if self.hash_stat.probe_collision > 0 {
                buf.push_str(", probe_collision:");
                buf.push_str(&self.hash_stat.probe_collision.to_string());
            }
            buf.push('}');
        }
        buf
    }

    // go: hashJoinRuntimeStats.Clone L1
    fn clone_stats(&self) -> Box<dyn RuntimeStats> {
        Box::new(self.snapshot())
    }

    /// Merge implements the RuntimeStats interface.
    // go: hashJoinRuntimeStats.Merge L1
    fn merge(&mut self, rs: &dyn RuntimeStats) {
        let Some(tmp) = rs.as_any().downcast_ref::<HashJoinRuntimeStats>() else {
            return;
        };
        let add = |a: &AtomicI64, b: &AtomicI64| {
            a.fetch_add(b.load(Ordering::SeqCst), Ordering::SeqCst);
        };
        add(
            &self.fetch_and_build_hash_table,
            &tmp.fetch_and_build_hash_table,
        );
        self.hash_stat.build_table_elapse += tmp.hash_stat.build_table_elapse;
        self.hash_stat.probe_collision += tmp.hash_stat.probe_collision;
        add(&self.fetch_and_probe, &tmp.fetch_and_probe);
        add(&self.probe, &tmp.probe);
        let tmp_max = tmp.max_fetch_and_probe.load(Ordering::SeqCst);
        if self.max_fetch_and_probe.load(Ordering::SeqCst) < tmp_max {
            self.max_fetch_and_probe.store(tmp_max, Ordering::SeqCst);
        }
    }

    /// Tp implements the RuntimeStats interface.
    // go: hashJoinRuntimeStats.Tp L1
    fn tp(&self) -> i64 {
        TpHashJoinRuntimeStats
    }

    // glue: type assertion support
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}
