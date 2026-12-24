//! go-file: pkg/executor/join/hash_join_v1.go
//!
//! `HashJoinV1Exec`, the worker shell of hash join v1 (CLAUDE.md rule 14; spec
//! `specs/D12.6-hash-join/spec.md` §4.2–§4.7). It keeps Go's goroutines and channels: a
//! build task (with its build side fetcher), a probe side fetcher, `Concurrency` probe
//! workers and a waiter that closes the result channel; the computation is the
//! `HashJoinCore` of `hash_join_v1_core.rs`.
//!
//! Mapping (spec §4.4–§4.6):
//! - goroutines are tasks on the statement's `ExecPool` (or the current runtime); Go's
//!   `workerWg` / `waiterWg` are a `WaitGroup` and the waiter's `JoinHandle`.
//! - The children move into the fetcher tasks and come back through their `JoinHandle`s;
//!   `Close` awaits every task (Go's `channel.Clear` of the result channel already waits for
//!   the goroutines) and puts the children back before closing them.
//! - The build task owns the hash row container and publishes it (`BuildSideSlot`) before
//!   it closes `buildFinished`; the probe workers take their shallow copies after the build.
//! - Dropping the executor without `Close` aborts the tasks (N3 §3.5). The executor and every
//!   task hold a share of the final zero-and-detach of the trackers (`FinalDetach`, glue):
//!   the last of them to go runs it, when no task can still record.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::bitmap::ConcurrentBitmap;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::row_container::SpillDiskAction;
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_memory::action::{ActionOnExceed, ActionRef};
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_runtime::{DoneGuard, WaitGroup};
use tokio::sync::{mpsc, watch};
use tokio::task::{AbortHandle, JoinHandle};

use super::hash_join_base::{
    BuildWorkerBase, HashJoinCtxBase, HashJoinRuntimeStats, HashjoinWorkerResult, ProbeChkResource,
    ProbeSideTupleFetcherBase, ProbeWorkerBase, initialize_for_probe,
};
use super::hash_join_v1_core::{
    BuildSide, BuildSideSlot, BuildWorkerV1, HashJoinCtxV1, ProbeStep, ProbeWorkerV1,
};
use super::hash_table_v1::{HashContext, HashRowContainer, new_hash_row_container};
use crate::exec::ExecCtx;
use crate::final_detach::{FinalDetach, Owned, OwnedTask};
use crate::internal::exec::executor::{BaseExecutor, BaseExecutorV2, Executor};
use crate::sortexec::sort_util::{FinishCh, get_recover_error, new_finish_ch};

/// `go f()` (M-GO) counted in `wg` until it ends (also when it panics or is aborted): on
/// the statement's `ExecPool` when the context has one, else on the current runtime.
// glue: util.WaitGroupWrapper.Run as a task on the N3 ExecPool (M-GO, M-WG)
pub(crate) fn run_in<T: Send + 'static>(
    ctx: &ExecCtx,
    wg: &Arc<WaitGroup>,
    name: &'static str,
    fut: impl Future<Output = T> + Send + 'static,
) -> JoinHandle<T> {
    wg.add(1);
    let done = DoneGuard(Arc::clone(wg));
    let fut = async move {
        let _done = done;
        fut.await
    };
    match &ctx.pool {
        Some(pool) => pool.spawn(name, fut),
        None => tokio::spawn(fut),
    }
}

/// The tasks of one execution: `Close` takes and awaits them; dropping them aborts them.
/// What the build task gives back: the build side child and the build worker.
/// Each task hands its value back with its share of the final detach ([`Owned`]).
type BuildTaskOutput = (Option<Box<dyn Executor>>, BuildWorkerV1);

#[derive(Default)]
struct HashJoinTasks {
    build: Option<JoinHandle<Owned<BuildTaskOutput>>>,
    probe_fetcher: Option<JoinHandle<Owned<Box<dyn Executor>>>>,
    waiter: Option<JoinHandle<Owned<Vec<Option<ProbeWorkerV1>>>>>,
    /// Every task, also those the tasks spawn (the build side fetcher, the probe workers,
    /// the scans of the unmatched rows): Go's goroutines have no parent, but a Rust task must
    /// not outlive the executor (N3 §3.5).
    aborts: TaskAborts,
}

/// The abort handles of an execution's tasks, shared with the tasks that spawn others.
type TaskAborts = Arc<parking_lot::Mutex<Vec<AbortHandle>>>;

impl Drop for HashJoinTasks {
    // glue: N3 3.5 (the executor dropped without Close: its tasks are aborted)
    fn drop(&mut self) {
        for h in self.aborts.lock().iter() {
            h.abort();
        }
    }
}

/// The state `Next` makes when it starts the execution (Go's channels and the build
/// side).
struct RunState {
    join_result_ch: mpsc::Receiver<HashjoinWorkerResult>,
    build_finished: Arc<tokio::sync::Mutex<mpsc::Receiver<Error>>>,
    /// The executor's sender of `probeChkResourceCh` (Go closes it in `Close`).
    probe_chk_resource_ch: Option<mpsc::Sender<ProbeChkResource>>,
    build_side: BuildSideSlot,
    required_rows: Arc<std::sync::atomic::AtomicI64>,
    tasks: HashJoinTasks,
    /// Registered build-side `SpillDiskAction` and the session tracker it was bound to (`D01.10` SP8).
    spill_action: Arc<parking_lot::Mutex<Option<Arc<SpillDiskAction>>>>,
    session_mem_tracker: Option<Arc<Tracker>>,
}

impl RunState {
    // glue: D01.10 SP8 retire registered SpillDiskAction on Close and Drop
    fn retire_spill_action(&self) {
        if let Some(action) = self.spill_action.lock().take() {
            action.set_finished();
            if let Some(sess) = &self.session_mem_tracker {
                let action_ref: ActionRef = action;
                sess.unbind_action_from_hard_limit(&action_ref);
            }
        }
    }
}

impl Drop for RunState {
    // glue: N3 §3.5 abort live tasks and retire SpillDiskAction when dropped without Close
    fn drop(&mut self) {
        self.tasks = HashJoinTasks::default();
        self.retire_spill_action();
    }
}

/// HashJoinV1Exec implements the hash join algorithm.
pub struct HashJoinV1Exec {
    pub base: BaseExecutor,
    pub ctx_v1: Arc<HashJoinCtxV1>,

    /// The index of the build side child (`BuildWorker.BuildSideExec`); the other child is
    /// the probe side (`ProbeSideTupleFetcher.ProbeSideExec`).
    pub build_side_child: usize,
    /// `ProbeWorkers`: in their tasks while the join runs.
    pub probe_workers: Vec<Option<ProbeWorkerV1>>,
    /// `BuildWorker`: in the build task while it runs.
    pub build_worker: Option<BuildWorkerV1>,

    pub prepared: bool,

    mem_tracker: Option<Arc<Tracker>>,
    disk_tracker: Option<Arc<Tracker>>,
    close_ch: Option<watch::Sender<bool>>,
    finished: Arc<AtomicBool>,
    stats: Option<Arc<HashJoinRuntimeStats>>,
    stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
    run: Option<RunState>,
    worker_wg: Arc<WaitGroup>,
    /// Tests: the sender handed to the next [`FinalDetach`], which sends once it has run and
    /// is gone (see [`HashJoinV1Exec::last_owner_gone`]).
    #[cfg(test)]
    last_owner_gone_tx: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    /// The executor's share of the final zero-and-detach of `mem_tracker` and `disk_tracker`
    /// (made by `Open`; every task holds a share too). It must stay the **last field**:
    /// fields are dropped in declaration order, so the executor's share goes only after
    /// everything else it owns.
    final_detach: Option<Arc<FinalDetach>>,
}

/// A hash join v1 executor over `base` (whose children are the two sides) (Go: the
/// builder, `buildHashJoin`, fills the struct).
// glue: Go struct literal HashJoinV1Exec{...} (filled by executorBuilder.buildHashJoin)
pub fn new_hash_join_v1_exec(
    base: BaseExecutor,
    ctx_v1: HashJoinCtxV1,
    build_side_child: usize,
    build_worker: BuildWorkerV1,
    probe_workers: Vec<ProbeWorkerV1>,
) -> HashJoinV1Exec {
    HashJoinV1Exec {
        base,
        ctx_v1: Arc::new(ctx_v1),
        build_side_child,
        probe_workers: probe_workers.into_iter().map(Some).collect(),
        build_worker: Some(build_worker),
        prepared: false,
        mem_tracker: None,
        disk_tracker: None,
        close_ch: None,
        finished: Arc::new(AtomicBool::new(false)),
        stats: None,
        stmt_runtime_stats_coll: None,
        run: None,
        worker_wg: Arc::new(WaitGroup::new()),
        #[cfg(test)]
        last_owner_gone_tx: parking_lot::Mutex::new(None),
        final_detach: None,
    }
}

impl HashJoinV1Exec {
    /// The executor's `hashJoinCtxBase` for a task.
    // glue: the shared hashJoinCtxBase (M-CH)
    fn ctx_base(
        &self,
        join_result_ch: &mpsc::Sender<HashjoinWorkerResult>,
        build_finished: &Arc<tokio::sync::Mutex<mpsc::Receiver<Error>>>,
    ) -> HashJoinCtxBase {
        HashJoinCtxBase {
            concurrency: self.ctx_v1.concurrency,
            join_result_ch: join_result_ch.clone(),
            close_ch: FinishCh::from_sender(self.close_ch.as_ref().expect("Open made closeCh")),
            finished: Arc::clone(&self.finished),
            build_finished: Arc::clone(build_finished),
            join_type: self.ctx_v1.join_type,
            mem_tracker: Arc::clone(self.mem_tracker.as_ref().expect("Open made the tracker")),
            disk_tracker: Arc::clone(self.disk_tracker.as_ref().expect("Open made the tracker")),
            init_chunk_size: self.ctx_v1.sess_ctx.init_chunk_size,
            max_chunk_size: self.ctx_v1.sess_ctx.max_chunk_size,
            // Go: executorBuilder.buildHashJoin sets e.HashJoinCtxV1.ChunkAllocPool = e.AllocPool.
            chunk_alloc_pool: Arc::clone(self.base.base.alloc.alloc_pool()),
        }
    }

    /// The first part of `Next`: the hash row container, the build task, and the probe
    /// (`fetchAndProbeHashTable`).
    ///
    /// The probe workers take their shallow copies of the row container after the build
    /// (spec §4.4).
    // go-part: HashJoinV1Exec.Next L2 (the start of the execution; the shallow copies are taken after the build, spec §4.4)
    fn start(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if ctx.pool.is_none() && tokio::runtime::Handle::try_current().is_err() {
            return Err(Error::plain(
                "the hash join needs a tokio runtime to run its tasks",
            ));
        }
        if self.build_worker.is_none() || self.probe_workers.iter().any(Option::is_none) {
            return Err(Error::plain(
                "internal error: a hash join worker did not come back from its task",
            ));
        }
        let (build_finished_tx, build_finished_rx) = mpsc::channel::<Error>(1);
        let build_finished = Arc::new(tokio::sync::Mutex::new(build_finished_rx));

        let mut children = self.base.base.meta.take_all_children();
        if children.len() != 2 {
            self.base.base.meta.set_all_children(children);
            return Err(Error::plain("internal error: a hash join has two children"));
        }
        let c1 = children.pop().expect("two children");
        let c0 = children.pop().expect("two children");
        let (build_child, probe_child) = if self.build_side_child == 0 {
            (c0, c1)
        } else {
            (c1, c0)
        };

        let mut build_worker = self.build_worker.take().expect("checked by start");
        build_worker.eval_state = ctx.eval_state.clone();
        let h_ctx = HashContext {
            all_types: self.ctx_v1.build_types.clone(),
            key_col_idx: build_worker.build_key_col_idx.clone(),
            na_key_col_idx: build_worker.build_na_key_col_idx.clone(),
            ..HashContext::default()
        };
        let row_container = new_hash_row_container(
            ctx.stmt.type_ctx(),
            self.ctx_v1.sess_ctx.max_chunk_size,
            h_ctx,
            build_child
                .ret_field_types()
                .iter()
                .map(|f| (**f).clone())
                .collect(),
        );
        let build_side: BuildSideSlot = Arc::new(OnceLock::new());

        // e.joinResultCh is for transmitting the join result chunks to the main
        // thread.
        let (join_result_tx, join_result_rx) =
            mpsc::channel::<HashjoinWorkerResult>(self.ctx_v1.concurrency + 1);
        let base = self.ctx_base(&join_result_tx, &build_finished);
        let mut tasks = HashJoinTasks::default();
        let share = self.final_detach.clone();

        let spill_action: Arc<parking_lot::Mutex<Option<Arc<SpillDiskAction>>>> =
            Arc::new(parking_lot::Mutex::new(None));
        // The build.
        let build = run_in(
            ctx,
            &self.worker_wg,
            "hash join build",
            OwnedTask::new(
                fetch_and_build_hash_table(
                    ctx.clone(),
                    base.clone(),
                    Arc::clone(&self.ctx_v1),
                    build_worker,
                    build_child,
                    row_container,
                    Arc::clone(&build_side),
                    build_finished_tx,
                    self.stats.clone(),
                    Arc::clone(&self.worker_wg),
                    Arc::clone(&tasks.aborts),
                    share.clone(),
                    Arc::clone(&spill_action),
                ),
                share.clone(),
            ),
        );
        tasks.aborts.lock().push(build.abort_handle());
        tasks.build = Some(build);

        let (probe_chk_resource_ch, required_rows) = self.fetch_and_probe_hash_table(
            ctx,
            probe_child,
            base,
            join_result_tx,
            &build_side,
            &mut tasks,
            share,
        );

        self.run = Some(RunState {
            join_result_ch: join_result_rx,
            build_finished,
            probe_chk_resource_ch: Some(probe_chk_resource_ch),
            build_side,
            required_rows,
            tasks,
            spill_action,
            session_mem_tracker: ctx.session_mem_tracker(),
        });
        Ok(())
    }

    /// The probe side's channels: the fetcher's (`initializeForProbeBase`) and each probe
    /// worker's (`initializeForProbe`). `joinResultCh` is made in `start`, before the build
    /// task that needs it (Go makes it here).
    // go: HashJoinV1Exec.initializeForProbe L2 (joinResultCh is made before the build task, see the comment [M-CH])
    fn initialize_for_probe(
        &self,
        probe_child: Box<dyn Executor>,
        join_result_tx: &mpsc::Sender<HashjoinWorkerResult>,
    ) -> (
        ProbeSideTupleFetcherBase,
        mpsc::Sender<ProbeChkResource>,
        Vec<ProbeWorkerBase>,
    ) {
        let mut fetcher = ProbeSideTupleFetcherBase::new(probe_child);
        let probe_channels =
            fetcher.initialize_for_probe_base(self.ctx_v1.concurrency, join_result_tx.clone());
        let mut worker_bases = Vec::with_capacity(self.ctx_v1.concurrency);
        for (i, probe_result_ch) in probe_channels.probe_result_chs.into_iter().enumerate() {
            let dest = fetcher.probe_result_dest(i);
            worker_bases.push(initialize_for_probe(
                i,
                probe_channels.probe_chk_resource_ch.clone(),
                probe_result_ch,
                dest,
                self,
            ));
        }
        (fetcher, probe_channels.probe_chk_resource_ch, worker_bases)
    }

    /// The probe side fetcher, the probe workers and the waiter. Returns the executor's
    /// sender of `probeChkResourceCh` and the fetcher's `requiredRows`.
    #[allow(clippy::too_many_arguments)]
    // go: HashJoinV1Exec.fetchAndProbeHashTable L2 (the tasks are registered for Close and Drop and hold a share of the final detach; the workers take the published build side [M-GO, M-WG])
    fn fetch_and_probe_hash_table(
        &mut self,
        ctx: &ExecCtx,
        probe_child: Box<dyn Executor>,
        base: HashJoinCtxBase,
        join_result_tx: mpsc::Sender<HashjoinWorkerResult>,
        build_side: &BuildSideSlot,
        tasks: &mut HashJoinTasks,
        share: Option<Arc<FinalDetach>>,
    ) -> (
        mpsc::Sender<ProbeChkResource>,
        Arc<std::sync::atomic::AtomicI64>,
    ) {
        let (mut fetcher, probe_chk_resource_ch, worker_bases) =
            self.initialize_for_probe(probe_child, &join_result_tx);
        let required_rows = Arc::clone(&fetcher.required_rows);

        // The probe side fetcher.
        let probe_fetcher = {
            let ctx2 = ctx.clone();
            let base2 = base.clone();
            let slot = Arc::clone(build_side);
            let max_chunk_size = self.max_chunk_size() as usize;
            let join_type = self.ctx_v1.join_type;
            let is_outer_join = self.ctx_v1.is_outer_join;
            run_in(
                ctx,
                &self.worker_wg,
                "hash join probe side fetcher",
                OwnedTask::new(
                    async move {
                        let is_build_empty =
                            move || slot.get().is_none_or(|s| s.row_container.is_empty());
                        let check_spill = || false;
                        let ret = tidb_base::panic_guard::catch_unwind_future(
                            fetcher.fetch_probe_side_chunks(
                                &ctx2,
                                max_chunk_size,
                                &is_build_empty,
                                &check_spill,
                                join_type == JoinType::InnerJoin || join_type == JoinType::SemiJoin,
                                false,
                                is_outer_join,
                                &base2,
                            ),
                        )
                        .await;
                        fetcher
                            .handle_probe_side_fetcher_panic(ret.err().map(|(r, _)| r))
                            .await;
                        drop(base2);
                        fetcher.probe_side_exec
                    },
                    share.clone(),
                ),
            )
        };
        tasks.aborts.lock().push(probe_fetcher.abort_handle());
        tasks.probe_fetcher = Some(probe_fetcher);

        // The probe workers.
        let mut worker_handles = Vec::with_capacity(self.ctx_v1.concurrency);
        for (i, wb) in worker_bases.into_iter().enumerate() {
            let mut w = self.probe_workers[i]
                .take()
                .expect("the probe workers are back after Close");
            w.set_eval_state(ctx.eval_state.clone());
            w.begin(&self.ctx_v1, Arc::clone(build_side));
            let ctx2 = ctx.clone();
            let base2 = base.clone();
            let ctx_v1 = Arc::clone(&self.ctx_v1);
            let stats = self.stats.clone();
            let worker = async move {
                let mut wb = wb;
                let mut w_slot = Some(w);
                let ret = tidb_base::panic_guard::catch_unwind_future(run_join_worker(
                    &mut w_slot,
                    &mut wb,
                    &ctx2,
                    &ctx_v1,
                    &base2,
                    stats.as_deref(),
                ))
                .await;
                handle_probe_worker_panic(&base2, ret.err().map(|(r, _)| r)).await;
                drop(base2);
                (w_slot, wb)
            };
            let h = run_in(
                ctx,
                &self.worker_wg,
                "hash join probe worker",
                OwnedTask::new(worker, share.clone()),
            );
            tasks.aborts.lock().push(h.abort_handle());
            worker_handles.push(h);
        }

        // The waiter (waiterWg).
        let waiter = {
            let ctx2 = ctx.clone();
            let wg = Arc::clone(&self.worker_wg);
            let ctx_v1 = Arc::clone(&self.ctx_v1);
            let concurrency = self.ctx_v1.concurrency;
            let fut = OwnedTask::new(
                wait_join_workers_and_close_result_chan(
                    ctx2,
                    wg,
                    worker_handles,
                    ctx_v1,
                    base,
                    join_result_tx,
                    concurrency,
                    Arc::clone(&tasks.aborts),
                    share.clone(),
                ),
                share,
            );
            match &ctx.pool {
                Some(pool) => pool.spawn("hash join waiter", fut),
                None => tokio::spawn(fut),
            }
        };
        tasks.aborts.lock().push(waiter.abort_handle());
        tasks.waiter = Some(waiter);

        (probe_chk_resource_ch, required_rows)
    }

    /// Awaits the tasks (they have ended or are ending once the result channel is closed),
    /// puts the children, the build worker and the probe workers back. A task that did not
    /// complete (the runtime shut down) is an error, returned after the other steps of
    /// `Close`.
    // glue: N3 3.5 (Close joins the tasks)
    async fn join_tasks(&mut self, tasks: &mut HashJoinTasks) -> Option<Error> {
        let mut first_err = None;
        let mut children: [Option<Box<dyn Executor>>; 2] = [None, None];
        if let Some(h) = tasks.build.take() {
            match h.await.map(Owned::into_value) {
                Ok((child, bw)) => {
                    children[self.build_side_child] = child;
                    self.build_worker = Some(bw);
                }
                Err(e) => {
                    first_err.get_or_insert(join_error(e));
                }
            }
        }
        if let Some(h) = tasks.probe_fetcher.take() {
            match h.await.map(Owned::into_value) {
                Ok(child) => children[1 - self.build_side_child] = Some(child),
                Err(e) => {
                    first_err.get_or_insert(join_error(e));
                }
            }
        }
        if let Some(h) = tasks.waiter.take() {
            match h.await.map(Owned::into_value) {
                Ok(workers) => {
                    for (i, w) in workers.into_iter().enumerate() {
                        if w.is_some() {
                            self.probe_workers[i] = w;
                        }
                    }
                }
                Err(e) => {
                    first_err.get_or_insert(join_error(e));
                }
            }
        }
        self.base
            .base
            .meta
            .set_all_children(children.into_iter().flatten().collect());
        first_err
    }
}

/// The error of a task that did not complete.
// glue: tokio JoinError as an error
fn join_error(e: tokio::task::JoinError) -> Error {
    Error::plain(format!("a task of the hash join did not complete: {e}"))
}

/// The build task: `fetchAndBuildHashTable` and its recover handler. The build side
/// fetcher's task is awaited at the end to take the child back (Go's goroutine ends there:
/// the build has drained `buildSideResultCh` and received `fetchBuildSideRowsOk`); the
/// build side is published before `buildFinished` is closed (spec §4.4).
#[allow(clippy::too_many_arguments)]
// go: HashJoinV1Exec.fetchAndBuildHashTable L2 (a task that owns the build; the fetcher's child is taken back at the end, see the comment; the fetcher holds a share of the final detach [M-GO, M-CH, M-DEFER])
async fn fetch_and_build_hash_table(
    ctx: ExecCtx,
    base: HashJoinCtxBase,
    ctx_v1: Arc<HashJoinCtxV1>,
    mut build_worker: BuildWorkerV1,
    build_child: Box<dyn Executor>,
    mut row_container: HashRowContainer,
    build_side: BuildSideSlot,
    build_finished: mpsc::Sender<Error>,
    stats: Option<Arc<HashJoinRuntimeStats>>,
    worker_wg: Arc<WaitGroup>,
    aborts: TaskAborts,
    share: Option<Arc<FinalDetach>>,
    spill_action: Arc<parking_lot::Mutex<Option<Arc<SpillDiskAction>>>>,
) -> (Option<Box<dyn Executor>>, BuildWorkerV1) {
    let start = Instant::now();
    let mut outer_matched_status: Vec<ConcurrentBitmap> = Vec::new();
    let mut fetcher: Option<JoinHandle<Owned<Box<dyn Executor>>>> = None;
    let ret = tidb_base::panic_guard::catch_unwind_future(fetch_and_build_hash_table_body(
        &ctx,
        &base,
        &ctx_v1,
        &mut build_worker,
        build_child,
        &mut row_container,
        &mut outer_matched_status,
        &build_finished,
        &worker_wg,
        &aborts,
        &share,
        &spill_action,
        &mut fetcher,
    ))
    .await;
    if let Some(stats) = &stats {
        stats
            .fetch_and_build_hash_table
            .store(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
    }
    // Transition build-side RowContainer to ReadOnly before publishing to probe workers
    // (without calling set_finished, so probe-phase / parent-operator memory pressure can
    // spill it in the background via BlockingPool::try_spawn_blocking, spec §3.4(2)).
    row_container.mark_read_only(ctx.blocking_handle());
    let _ = build_side.set(BuildSide {
        row_container,
        outer_matched_status,
    });
    handle_fetch_and_build_hash_table_panic(build_finished, ret.err().map(|(r, _)| r)).await;
    // The build side fetcher (counted in workerWg like Go's goroutine) gives the child back.
    // This task keeps its own share while it holds the child.
    let child = match fetcher {
        Some(h) => h.await.ok().map(Owned::into_value),
        None => None,
    };
    drop(base);
    (child, build_worker)
}

/// The build task's recover handler: sends the panic's error and closes `buildFinished`
/// (the drop of its sender). The build side is published before (spec §4.4).
// go: HashJoinV1Exec.handleFetchAndBuildHashTablePanic L1 [M-PANIC, M-CH]
async fn handle_fetch_and_build_hash_table_panic(
    build_finished: mpsc::Sender<Error>,
    r: Option<Box<dyn std::any::Any + Send>>,
) {
    if let Some(r) = r {
        let _ = build_finished.send(get_recover_error(r)).await;
    }
    drop(build_finished);
}

/// A probe worker's recover handler.
// go: ProbeWorkerV1.handleProbeWorkerPanic L1 [M-PANIC]
async fn handle_probe_worker_panic(
    base: &HashJoinCtxBase,
    r: Option<Box<dyn std::any::Any + Send>>,
) {
    if let Some(r) = r {
        let _ = base
            .join_result_ch
            .send(HashjoinWorkerResult {
                err: Some(get_recover_error(r)),
                ..HashjoinWorkerResult::default()
            })
            .await;
    }
}

/// The recover handler of the scans of the unmatched rows.
// go: HashJoinV1Exec.handleJoinWorkerPanic L1 [M-PANIC]
async fn handle_join_worker_panic(
    base: &HashJoinCtxBase,
    r: Option<Box<dyn std::any::Any + Send>>,
) {
    if let Some(r) = r {
        let _ = base
            .join_result_ch
            .send(HashjoinWorkerResult {
                err: Some(get_recover_error(r)),
                ..HashjoinWorkerResult::default()
            })
            .await;
    }
}

/// The body of `fetchAndBuildHashTable` under its recover handler.
#[allow(clippy::too_many_arguments)]
// glue: the body of fetchAndBuildHashTable under its recover handler (M-PANIC)
async fn fetch_and_build_hash_table_body(
    ctx: &ExecCtx,
    base: &HashJoinCtxBase,
    ctx_v1: &HashJoinCtxV1,
    build_worker: &mut BuildWorkerV1,
    build_child: Box<dyn Executor>,
    row_container: &mut HashRowContainer,
    outer_matched_status: &mut Vec<ConcurrentBitmap>,
    build_finished: &mpsc::Sender<Error>,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: &Option<Arc<FinalDetach>>,
    spill_action: &Arc<parking_lot::Mutex<Option<Arc<SpillDiskAction>>>>,
    fetcher_handle: &mut Option<JoinHandle<Owned<Box<dyn Executor>>>>,
) {
    // buildSideResultCh transfers build side chunk from build side fetch to build hash table.
    let (build_side_result_tx, mut build_side_result_ch) = mpsc::channel::<Chunk>(1);
    let (done_tx, done_ch) = new_finish_ch();
    let (ok_tx, mut fetch_build_side_rows_ok) = mpsc::channel::<Error>(1);
    let mut build_worker_base = BuildWorkerBase {
        build_side_exec: build_child,
    };
    let ctx2 = ctx.clone();
    let base2 = base.clone();
    let build_side_fetcher = async move {
        let ret =
            tidb_base::panic_guard::catch_unwind_future(build_worker_base.fetch_build_side_rows(
                &ctx2,
                &base2,
                None,
                None,
                None,
                None,
                build_side_result_tx,
                &ok_tx,
                done_ch,
            ))
            .await;
        if let Err((r, _)) = ret {
            let _ = ok_tx.send(get_recover_error(r)).await;
        }
        // close(fetchBuildSideRowsOk)
        drop(ok_tx);
        drop(base2);
        build_worker_base.build_side_exec
    };
    let h = run_in(
        ctx,
        worker_wg,
        "hash join build side fetcher",
        OwnedTask::new(build_side_fetcher, share.clone()),
    );
    aborts.lock().push(h.abort_handle());
    *fetcher_handle = Some(h);

    // TODO: Parallel build hash table. Currently not support because `unsafeHashTable` is not thread-safe.
    let mut err = build_hash_table_for_list(
        ctx,
        build_worker,
        ctx_v1,
        base,
        row_container,
        outer_matched_status,
        &mut build_side_result_ch,
        spill_action,
    )
    .await
    .err();
    if let Some(e) = &err {
        let _ = build_finished.send(e.clone()).await;
        // close(doneCh)
        done_tx.send_replace(true);
    }
    // Wait fetchBuildSideRows be Finished.
    // 1. if BuildHashTableForList fails
    // 2. if probeSideResult.NumRows() == 0, fetchProbeSideChunks will not wait for the build side.
    tidb_runtime::channel::clear(&mut build_side_result_ch).await;
    // Check whether err is nil to avoid sending redundant error into buildFinished.
    if err.is_none() {
        err = fetch_build_side_rows_ok.recv().await;
        if let Some(e) = err {
            let _ = build_finished.send(e).await;
        }
    }
    drop(done_tx);
    // The fetcher ends here; its handle is awaited by the caller.
}

/// BuildHashTableForList builds hash table from `list`.
#[allow(clippy::too_many_arguments)]
// go: BuildWorkerV1.BuildHashTableForList L2 (the loop over buildSideResultCh with async BlockingPool spill; tracker setup and loop body are go-parts in hash_join_v1_core.rs)
async fn build_hash_table_for_list(
    ctx: &ExecCtx,
    w: &mut BuildWorkerV1,
    ctx_v1: &HashJoinCtxV1,
    base: &HashJoinCtxBase,
    row_container: &mut HashRowContainer,
    outer_matched_status: &mut Vec<ConcurrentBitmap>,
    build_side_result_ch: &mut mpsc::Receiver<Chunk>,
    spill_action: &Arc<parking_lot::Mutex<Option<Arc<SpillDiskAction>>>>,
) -> Result<(), Error> {
    let sess_tracker = ctx.session_mem_tracker();
    if let Some(action) = w.prepare_row_container(
        row_container,
        &base.mem_tracker,
        &base.disk_tracker,
        sess_tracker.as_ref(),
    )? {
        *spill_action.lock() = Some(action);
    }
    let pool = ctx.blocking_pool();
    while let Some(chk) = build_side_result_ch.recv().await {
        if base.finished.load(Ordering::SeqCst) {
            return Ok(());
        }
        w.build_hash_table_for_chunk_async(
            ctx_v1,
            row_container,
            outer_matched_status,
            &base.mem_tracker,
            chk,
            pool,
        )
        .await?;
    }
    // Drain any pending write-phase spill before transitioning to ReadOnly.
    row_container.spill_if_needed(pool).await
}

type ProbeWorkerHandle = JoinHandle<Owned<(Option<ProbeWorkerV1>, ProbeWorkerBase)>>;

/// The waiter: waits for the build, the fetchers and the probe workers, runs the scan of
/// the unmatched build rows with `UseOuterToBuild`, then closes the result channel (drops
/// the last sender). Returns the probe workers for `Close`.
#[allow(clippy::too_many_arguments)]
// go: HashJoinV1Exec.waitJoinWorkersAndCloseResultChan L2 (the workers come back through their handles; close is the drop of the last sender; the scans hold a share of the final detach [M-CH, M-WG])
async fn wait_join_workers_and_close_result_chan(
    ctx: ExecCtx,
    worker_wg: Arc<WaitGroup>,
    worker_handles: Vec<ProbeWorkerHandle>,
    ctx_v1: Arc<HashJoinCtxV1>,
    base: HashJoinCtxBase,
    join_result_ch: mpsc::Sender<HashjoinWorkerResult>,
    concurrency: usize,
    aborts: TaskAborts,
    share: Option<Arc<FinalDetach>>,
) -> Vec<Option<ProbeWorkerV1>> {
    let n = worker_handles.len();
    worker_wg.wait().await;
    // This task keeps its own share while it holds the workers.
    let mut workers: Vec<Option<(ProbeWorkerV1, ProbeWorkerBase)>> = Vec::with_capacity(n);
    for h in worker_handles {
        workers.push(
            h.await
                .ok()
                .map(Owned::into_value)
                .and_then(|(w, wb)| w.map(|w| (w, wb))),
        );
    }
    if ctx_v1.use_outer_to_build {
        // Concurrently handling unmatched rows from the hash table at the tail
        let mut handles = Vec::with_capacity(n);
        for w in workers.drain(..) {
            let Some((w, mut wb)) = w else {
                handles.push(None);
                continue;
            };
            let base2 = base.clone();
            let ctx2 = ctx.clone();
            let scan = async move {
                let mut w_slot = Some(w);
                let ret = tidb_base::panic_guard::catch_unwind_future(
                    handle_unmatched_rows_from_hash_table(
                        &mut w_slot,
                        &mut wb,
                        &ctx2,
                        &base2,
                        concurrency,
                    ),
                )
                .await;
                handle_join_worker_panic(&base2, ret.err().map(|(r, _)| r)).await;
                drop(base2);
                (w_slot, wb)
            };
            let h = run_in(
                &ctx,
                &worker_wg,
                "hash join unmatched rows",
                OwnedTask::new(scan, share.clone()),
            );
            aborts.lock().push(h.abort_handle());
            handles.push(Some(h));
        }
        worker_wg.wait().await;
        for h in handles {
            workers.push(match h {
                Some(h) => h
                    .await
                    .ok()
                    .map(Owned::into_value)
                    .and_then(|(w, wb)| w.map(|w| (w, wb))),
                None => None,
            });
        }
    }
    drop(base);
    // close(e.joinResultCh)
    drop(join_result_ch);
    workers.into_iter().map(|w| w.map(|(w, _)| w)).collect()
}

/// The probe worker's loop: receive a probe chunk, join it, give the chunk back.
///
/// The worker's statistics are added when it returns (Go's deferred function).
// go: ProbeWorkerV1.runJoinWorker L2 (the join of a chunk is driven over the resumable core; failpoint ConsumeRandomPanic not ported [M-CH, M-DEFER])
async fn run_join_worker(
    w: &mut Option<ProbeWorkerV1>,
    wb: &mut ProbeWorkerBase,
    ctx: &ExecCtx,
    ctx_v1: &Arc<HashJoinCtxV1>,
    base: &HashJoinCtxBase,
    stats: Option<&HashJoinRuntimeStats>,
) {
    let start = Instant::now();
    let mut probe_time = 0i64;
    run_join_worker_body(w, wb, ctx, ctx_v1, base, &mut probe_time).await;
    if let Some(stats) = stats {
        let t = start.elapsed().as_nanos() as i64;
        stats.probe.fetch_add(probe_time, Ordering::SeqCst);
        stats.fetch_and_probe.fetch_add(t, Ordering::SeqCst);
        stats.set_max_fetch_and_probe_time(t);
    }
}

/// The body of `runJoinWorker` under its deferred statistics.
// glue: the body of runJoinWorker under its deferred function (M-DEFER)
async fn run_join_worker_body(
    w: &mut Option<ProbeWorkerV1>,
    wb: &mut ProbeWorkerBase,
    ctx: &ExecCtx,
    ctx_v1: &Arc<HashJoinCtxV1>,
    base: &HashJoinCtxBase,
    probe_time: &mut i64,
) {
    let mut close_ch = base.close_ch.clone();
    let (ok, mut join_result) = get_new_join_result(wb, &mut close_ch).await;
    if !ok {
        return;
    }

    // Read and filter probeSideResult, and join the probeSideResult with the build side rows.
    loop {
        if base.finished.load(Ordering::SeqCst) {
            break;
        }
        let probe_side_result = tokio::select! {
            _ = close_ch.closed() => return,
            r = wb.probe_result_ch.recv() => r,
        };
        let Some(mut probe_side_result) = probe_side_result else {
            break;
        };
        let start = Instant::now();
        // waitTime is the time cost on w.sendingResult(), it should not be added to probe time, because if
        // parent executor does not call `e.Next()`, `sendingResult()` will hang, and this hang has nothing to do
        // with the probe
        let (ok, wait_time, jr) = join2_chunk_shell(
            w,
            wb,
            ctx,
            ctx_v1,
            base,
            &mut probe_side_result,
            join_result,
        )
        .await;
        join_result = jr;
        *probe_time += start.elapsed().as_nanos() as i64 - wait_time;
        if !ok {
            break;
        }
        // A yield and kill check between two probe chunks (N3 §3.1 item 5).
        if let Err(err) = ctx.checkpoint().await {
            join_result.err = Some(err);
            break;
        }
        probe_side_result.reset();
        let empty_probe_side_result = ProbeChkResource {
            chk: probe_side_result,
            dest: wb.probe_result_dest.clone(),
        };
        let _ = wb.probe_chk_resource_ch.send(empty_probe_side_result).await;
    }
    // note joinResult.chk may be nil when getNewJoinResult fails in loops
    let chk_rows = join_result.chk.as_ref().map(Chunk::num_rows);
    if join_result.err.is_some() || chk_rows.is_some_and(|n| n > 0) {
        let _ = base.join_result_ch.send(join_result).await;
    } else if chk_rows == Some(0) {
        let chk = join_result.chk.take().expect("checked");
        let _ = wb.join_chk_resource_tx.send(chk).await;
    }
}

/// `join2Chunk` / `join2ChunkForOuterHashJoin` driven over the resumable core: where the
/// core returns `Full`, the result is sent (`sendingResultAndCheckSignal`). Returns Go's
/// `(ok, waitTime, joinResult)`.
// glue: the shell side of join2Chunk / join2ChunkForOuterHashJoin (rule 14: the core returns Full where Go sends)
async fn join2_chunk_shell(
    w: &mut Option<ProbeWorkerV1>,
    wb: &mut ProbeWorkerBase,
    ctx: &ExecCtx,
    ctx_v1: &Arc<HashJoinCtxV1>,
    base: &HashJoinCtxBase,
    probe_side_chk: &mut Chunk,
    mut join_result: HashjoinWorkerResult,
) -> (bool, i64, HashjoinWorkerResult) {
    let type_ctx = ctx.stmt.type_ctx();
    let mut wait_time = 0i64;
    loop {
        let step = if w.as_ref().is_some_and(ProbeWorkerV1::is_build_spilled)
            && let Some(pool) = ctx.blocking_pool()
        {
            // Build side is spilled: offload disk-backed probe lookups onto `BlockingPool` so
            // `Topology::NoSteal` Tokio workers never stall on file I/O (D01.10 SP8).
            let mut w_owned = w.take().expect("probe worker present");
            let mut chk_owned = join_result
                .chk
                .take()
                .expect("getNewJoinResult gave a chunk");
            let mut probe_owned = std::mem::take(probe_side_chk);
            let ctx_v1_bg = Arc::clone(ctx_v1);
            let type_ctx_bg = type_ctx.clone();
            let killer_bg = Arc::clone(&ctx.killer);
            let joined = pool
                .spawn_blocking(tidb_runtime::BlockingKind::Spill, move || {
                    let s = if ctx_v1_bg.use_outer_to_build {
                        w_owned.join2_chunk_for_outer_hash_join(
                            &type_ctx_bg,
                            &killer_bg,
                            &probe_owned,
                            &mut chk_owned,
                        )
                    } else {
                        w_owned.join2_chunk(
                            &ctx_v1_bg,
                            &type_ctx_bg,
                            &killer_bg,
                            &mut probe_owned,
                            &mut chk_owned,
                        )
                    };
                    (w_owned, probe_owned, chk_owned, s)
                })
                .await;
            match joined {
                Ok((w_back, probe_back, chk_back, s)) => {
                    *w = Some(w_back);
                    *probe_side_chk = probe_back;
                    join_result.chk = Some(chk_back);
                    s
                }
                Err(e) => Err(Error::plain(format!(
                    "hash join spilled probe blocking task failed: {e}"
                ))),
            }
        } else {
            let chk = join_result
                .chk
                .as_mut()
                .expect("getNewJoinResult gave a chunk");
            let w_ref = w.as_mut().expect("probe worker present");
            if ctx_v1.use_outer_to_build {
                w_ref.join2_chunk_for_outer_hash_join(&type_ctx, &ctx.killer, probe_side_chk, chk)
            } else {
                w_ref.join2_chunk(ctx_v1, &type_ctx, &ctx.killer, probe_side_chk, chk)
            }
        };
        match step {
            Err(err) => {
                if let Some(w_ref) = w.as_mut() {
                    w_ref.abandon_probe();
                }
                join_result.err = Some(err);
                return (false, wait_time, join_result);
            }
            Ok(ProbeStep::Done) => return (true, wait_time, join_result),
            Ok(ProbeStep::Full) => {
                let (ok, one_wait_time, new_join_result) =
                    sending_result_and_check_signal(wb, ctx, base, join_result).await;
                wait_time += one_wait_time;
                join_result = new_join_result;
                if !ok {
                    if let Some(w_ref) = w.as_mut() {
                        w_ref.abandon_probe();
                    }
                    return (false, wait_time, join_result);
                }
            }
        }
    }
}

// go: ProbeWorkerV1.getNewJoinResult L2 (src is the sender of joinChkResourceCh [M-CH])
async fn get_new_join_result(
    wb: &mut ProbeWorkerBase,
    close_ch: &mut FinishCh,
) -> (bool, HashjoinWorkerResult) {
    let mut join_result = HashjoinWorkerResult {
        src: Some(wb.join_chk_resource_tx.clone()),
        ..HashjoinWorkerResult::default()
    };
    let ok = tokio::select! {
        _ = close_ch.closed() => false,
        r = wb.join_chk_resource_ch.recv() => match r {
            Some(chk) => {
                join_result.chk = Some(chk);
                true
            }
            None => false,
        },
    };
    (ok, join_result)
}

// go: ProbeWorkerV1.sendingResult L1
async fn sending_result(
    wb: &mut ProbeWorkerBase,
    base: &HashJoinCtxBase,
    join_result: HashjoinWorkerResult,
) -> (bool, i64, HashjoinWorkerResult) {
    let start = Instant::now();
    let _ = base.join_result_ch.send(join_result).await;
    let mut close_ch = base.close_ch.clone();
    let (ok, new_join_result) = get_new_join_result(wb, &mut close_ch).await;
    let cost = start.elapsed().as_nanos() as i64;
    (ok, cost, new_join_result)
}

// go: ProbeWorkerV1.sendingResultAndCheckSignal L1
async fn sending_result_and_check_signal(
    wb: &mut ProbeWorkerBase,
    ctx: &ExecCtx,
    base: &HashJoinCtxBase,
    join_result: HashjoinWorkerResult,
) -> (bool, i64, HashjoinWorkerResult) {
    let (ok, wait_time, mut new_join_result) = sending_result(wb, base, join_result).await;
    if !ok {
        return (false, wait_time, new_join_result);
    }
    if let Err(err) = ctx.killer.handle_signal() {
        new_join_result.err = Some(err);
        return (false, wait_time, new_join_result);
    }
    (true, wait_time, new_join_result)
}

/// Concurrently handling unmatched rows from the hash table
// go: ProbeWorkerV1.handleUnmatchedRowsFromHashTable L2 (the sends; the scan is a go-part in the core, hash_join_v1_core.rs; offloads spilled disk reads to BlockingPool [M-CH, M-BLOCK])
async fn handle_unmatched_rows_from_hash_table(
    w: &mut Option<ProbeWorkerV1>,
    wb: &mut ProbeWorkerBase,
    ctx: &ExecCtx,
    base: &HashJoinCtxBase,
    concurrency: usize,
) {
    let mut close_ch = base.close_ch.clone();
    let (ok, mut join_result) = get_new_join_result(wb, &mut close_ch).await;
    if !ok {
        return;
    }
    loop {
        let step = if w.as_ref().is_some_and(ProbeWorkerV1::is_build_spilled)
            && let Some(pool) = ctx.blocking_pool()
        {
            let mut w_owned = w.take().expect("probe worker present");
            let mut chk_owned = join_result
                .chk
                .take()
                .expect("getNewJoinResult gave a chunk");
            let joined = pool
                .spawn_blocking(tidb_runtime::BlockingKind::Spill, move || {
                    let s =
                        w_owned.handle_unmatched_rows_from_hash_table(concurrency, &mut chk_owned);
                    (w_owned, chk_owned, s)
                })
                .await;
            match joined {
                Ok((w_back, chk_back, s)) => {
                    *w = Some(w_back);
                    join_result.chk = Some(chk_back);
                    s
                }
                Err(e) => Err(Error::plain(format!(
                    "hash join spilled unmatched scan blocking task failed: {e}"
                ))),
            }
        } else {
            let chk = join_result
                .chk
                .as_mut()
                .expect("getNewJoinResult gave a chunk");
            w.as_mut()
                .expect("probe worker present")
                .handle_unmatched_rows_from_hash_table(concurrency, chk)
        };
        match step {
            Err(err) => {
                // Catching the error and send it
                join_result.err = Some(err);
                let _ = base.join_result_ch.send(join_result).await;
                return;
            }
            Ok(ProbeStep::Done) => break,
            Ok(ProbeStep::Full) => {
                let _ = base.join_result_ch.send(join_result).await;
                let (ok, jr) = get_new_join_result(wb, &mut close_ch).await;
                join_result = jr;
                if !ok {
                    return;
                }
            }
        }
    }

    if join_result.err.is_some() || join_result.chk.as_ref().is_some_and(|c| c.num_rows() > 0) {
        let _ = base.join_result_ch.send(join_result).await;
    }
}

#[async_trait]
impl Executor for HashJoinV1Exec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*join.HashJoinV1Exec"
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
    ///
    /// The statement's trackers and runtime statistics are in the execution context (Go
    /// reads them from the session's statement context).
    // go: HashJoinV1Exec.Open L2 (the statement's trackers from ExecCtx, N2)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if let Err(err) = self.base.base.open(ctx).await {
            self.close_ch = None;
            self.prepared = false;
            return Err(err);
        }
        self.prepared = false;
        let id = self.base.base.meta.id();
        let mem_tracker = match &self.mem_tracker {
            Some(t) => {
                t.reset()?;
                Arc::clone(t)
            }
            None => new_tracker(id, -1),
        };
        if let Some(stmt_tracker) = &ctx.stmt.mem_tracker {
            mem_tracker.attach_to(stmt_tracker)?;
        }
        self.mem_tracker = Some(mem_tracker);

        let disk_tracker = match &self.disk_tracker {
            Some(t) => {
                t.reset()?;
                Arc::clone(t)
            }
            None => new_tracker(id, -1),
        };
        if let Some(stmt_tracker) = &ctx.stmt.disk_tracker {
            disk_tracker.attach_to(stmt_tracker)?;
        }
        self.disk_tracker = Some(disk_tracker);
        // The trackers are the same on every `Open` (reset and attached again above), so one
        // guard serves every run: `Close` does not detach them (as in Go), the guard runs
        // when the last of the executor and its tasks goes.
        if self.final_detach.is_none() {
            self.final_detach = Some(self.new_final_detach());
        }

        self.worker_wg = Arc::new(WaitGroup::new());
        let (close_ch, _) = new_finish_ch();
        self.close_ch = Some(close_ch);
        self.finished = Arc::new(AtomicBool::new(false));

        if self.base.base.stats.runtime_stats().is_some() {
            self.stats = Some(Arc::new(HashJoinRuntimeStats {
                concurrent: self.ctx_v1.concurrency,
                ..HashJoinRuntimeStats::default()
            }));
        }
        self.stmt_runtime_stats_coll = ctx.stmt.runtime_stats_coll.clone();
        Ok(())
    }

    /// Next implements the Executor Next interface.
    /// hash join constructs the result following these steps:
    /// step 1. fetch data from build side child and build a hash table;
    /// step 2. fetch data from probe child in a background goroutine and probe the hash table in multiple join workers.
    // go: HashJoinV1Exec.Next L2 (the start is HashJoinV1Exec.start [M-CH])
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if !self.prepared {
            self.start(ctx)?;
            self.prepared = true;
        }
        let run = self.run.as_mut().expect("start made the run state");
        if self.ctx_v1.is_outer_join {
            run.required_rows
                .store(req.required_rows() as i64, Ordering::SeqCst);
        }
        req.reset();

        let Some(result) = run.join_result_ch.recv().await else {
            return Ok(());
        };
        if let Some(err) = result.err {
            self.finished.store(true, Ordering::SeqCst);
            return Err(err);
        }
        let mut chk = result.chk.expect("a result without error has a chunk");
        req.swap_columns(&mut chk);
        if let Some(src) = result.src {
            let _ = src.send(chk).await;
        }
        Ok(())
    }

    /// Close implements the Executor Close interface.
    ///
    /// Go's order (spec §4.5), with one step Go does not have: after the result channel is
    /// drained, every task is awaited and the children are taken back before they are
    /// closed. Go's `util.WithRecovery` around `RowContainer.Close` is not ported (it does
    /// not panic); its error is logged as in Go. The build-side spill action is retired and
    /// unbound before closing `row_container`.
    // go: HashJoinV1Exec.Close L2 (the tasks are awaited and the children taken back, see the comment; IsChildCloseCalledForTest not ported [M-CH, M-WG, M-DEFER])
    async fn close(&mut self) -> Result<(), Error> {
        if let Some(close_ch) = &self.close_ch {
            close_ch.send_replace(true);
        }
        self.finished.store(true, Ordering::SeqCst);
        let mut join_err = None;
        let mut hash_stat = None;
        if self.prepared
            && let Some(mut run) = self.run.take()
        {
            {
                let mut build_finished = run.build_finished.lock().await;
                tidb_runtime::channel::clear(&mut build_finished).await;
            }
            tidb_runtime::channel::clear(&mut run.join_result_ch).await;
            let mut tasks = std::mem::take(&mut run.tasks);
            join_err = self.join_tasks(&mut tasks).await;
            // close(probeChkResourceCh) and the clears of the other resource channels: they
            // are dropped with the tasks' state.
            run.probe_chk_resource_ch = None;
            for w in self.probe_workers.iter_mut().flatten() {
                w.release_build_side();
            }
            run.retire_spill_action();
            let mut build_side = Arc::clone(&run.build_side);
            // Drop `run`'s reference to `build_side` so `Arc::get_mut` succeeds below.
            drop(run);
            if Arc::get_mut(&mut build_side).is_none() {
                // Every task has been joined and every probe worker released its handle, so
                // the build side must be unshared here; otherwise its row container would be
                // left unclosed and its memory still charged.
                debug_assert!(false, "hash join build side still shared at Close");
                // glue: A1 (diagnostic for a row container that cannot be closed; not in Go)
                tidb_base::log_warn!("hash join build side still shared at Close, row container not closed",
                    "references" => Arc::strong_count(&build_side));
            }
            if let Some(side) = Arc::get_mut(&mut build_side).and_then(OnceLock::get_mut) {
                if let Err(err) = side.row_container.close_async().await {
                    let stack = tidb_base::errors::format_backtrace_string(
                        &std::backtrace::Backtrace::force_capture(),
                    );
                    tidb_base::log_warn!("RowContainer encounters error",
                        "error" => &err, "stack trace" => &stack);
                }
                hash_stat = Some(side.row_container.stat.values());
            }
            // e.outerMatchedStatus = e.outerMatchedStatus[:0]: dropped with the build side.
            drop(build_side);
        }
        for w in self.probe_workers.iter_mut().flatten() {
            w.reset_buffers();
        }

        let registered = self.stats.as_ref().map(|stats| {
            let mut s = stats.snapshot();
            if let Some(v) = hash_stat {
                s.hash_stat = v;
            }
            s
        });

        let closed = self.base.base.close().await;
        if let Some(s) = registered
            && let Some(coll) = &self.stmt_runtime_stats_coll
        {
            coll.register_stats(self.base.base.meta.id() as i64, Box::new(s));
        }
        match join_err {
            Some(err) => Err(err),
            None => closed,
        }
    }
}

impl HashJoinV1Exec {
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

/// Aborts the tasks when the executor is dropped without `Close` (a statement future
/// cancelled mid-`.await`). `abort()` does not wait for a task to end (one in the middle of a
/// poll on another thread runs on until its next `.await`, and an aborted task's future is
/// dropped later on the runtime), so the trackers are not zeroed and detached here: the
/// executor's share of the [`FinalDetach`] (its last field) goes after the rest of its
/// fields, and the last of the executor and its tasks to go runs it (the `SqlKiller` signal
/// is preserved). Go has no such path (a goroutine is never dropped).
impl Drop for HashJoinV1Exec {
    // glue: N3 §3.1/§3.5 & A1 (drop-safety guard; the tracker detach is left to the last owner)
    fn drop(&mut self) {
        if let Some(close_ch) = &self.close_ch {
            close_ch.send_replace(true);
        }
        self.finished.store(true, Ordering::SeqCst);
        self.run = None;
        // An executor whose `Open` failed before it made the guard still has trackers to
        // release; no task exists then.
        if self.final_detach.is_none() {
            self.final_detach = Some(self.new_final_detach());
        }
    }
}

#[cfg(test)]
impl HashJoinV1Exec {
    /// The tasks not yet awaited (0 after `Close`).
    // glue: test accessor
    pub(crate) fn pending_tasks_for_test(&self) -> usize {
        self.run.as_ref().map_or(0, |r| r.tasks.aborts.lock().len())
    }

    /// Whether the build task has published the build side (its row container) for the
    /// probe side.
    // glue: test accessor
    pub(crate) fn build_side_published_for_test(&self) -> bool {
        self.run
            .as_ref()
            .is_some_and(|r| r.build_side.get().is_some())
    }

    /// The executor's memory tracker.
    // glue: test accessor
    pub(crate) fn mem_tracker_for_test(&self) -> Option<&Arc<Tracker>> {
        self.mem_tracker.as_ref()
    }

    /// The executor's disk tracker.
    // glue: test accessor
    pub(crate) fn disk_tracker_for_test(&self) -> Option<&Arc<Tracker>> {
        self.disk_tracker.as_ref()
    }

    /// The shares of the guard of the final zero-and-detach (0 before the first `Open`): the
    /// executor's, and one for each task that holds it.
    // glue: test accessor
    pub(crate) fn final_detach_shares_for_test(&self) -> usize {
        self.final_detach.as_ref().map_or(0, Arc::strong_count)
    }

    /// A receiver that completes once the final zero-and-detach of the guard the next `Open`
    /// makes has run and its last owner (the executor, or the last task once its future has
    /// been dropped) is gone. Call it before the first `Open`.
    // glue: test hook of FinalDetach
    pub(crate) fn last_owner_gone(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self.last_owner_gone_tx.lock() = Some(tx);
        rx
    }

    /// Returns the registered build-side `SpillDiskAction`, if any.
    // glue: test hook for deterministic ReadOnly background spill observation
    pub(crate) fn spill_action_for_test(&self) -> Option<Arc<SpillDiskAction>> {
        self.run
            .as_ref()
            .and_then(|r| r.spill_action.lock().clone())
    }
}
