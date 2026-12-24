//! go-file: pkg/executor/projection.go
//!
//! The physical Projection operator (the basic executors, D12.2): un-parallel, or parallel
//! with one input fetcher and `tidb_projection_concurrency` workers.
//!
//! The goroutines are tokio tasks and the Go channels tokio channels of the same capacities
//! (mapping rules M-GO, M-CH):
//! - `finishCh` (closed by `Close`) is a `watch` channel set to `true`;
//! - the fetcher, the workers and `Next` pass `projectionInput` by value and share each
//!   `projectionOutput` (Go passes pointers): its chunk is behind a mutex that nobody holds
//!   across an `.await` (M-LOCK), its `done` channel has capacity 1 as in Go;
//! - `wg` is the tasks' join handles, awaited by `Close` (M-WG); each task gives back what Go
//!   leaves in the executor's fields after the goroutine exits (its channels, and for the
//!   fetcher the child executor it ran), so that `Close` drains the channels as Go does and
//!   the base executor closes the child;
//! - the deferred `recover()` of each goroutine is a `catch_unwind` around the task's loop
//!   (M-PANIC); an error of a memory tracker's action (Go: a panic) takes the same path;
//! - the final zero-and-detach of the memory tracker is a [`FinalDetach`] shared by the
//!   executor, its tasks and its allocator's account (`TrackedAlloc::new_holding`): `Close`
//!   runs it after joining the tasks (Go: after `e.wg.Wait()`), and an executor dropped
//!   without `Close` leaves it to the last of them to go (glue). The account is among them
//!   because the output columns are allocated through it and `swap_columns` hands them to the
//!   parent: a parallel parent (the hash join's row container or probe workers, the sort's
//!   workers) may free them on a task of its own after the executor and its tasks are gone,
//!   and each free records on the projection's tracker. The account lets its share go only
//!   after its last record, when the last of those columns is gone.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::{self, Chunk};
use tidb_execdetails::execdetails::{
    ConcurrencyInfo, RuntimeStatsColl, RuntimeStatsWithConcurrencyInfo,
};
use tidb_expression::eval::RpnState;
use tidb_expression::evaluator::EvaluatorSuite;
use tidb_expression::expression::EvalState;
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_sessionctx::exprctx::EvalContextRef;
use tidb_sessionctx::expropt::{PrefetchedSqlDigests, SQLExecutorRef};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::exec::ExecCtx;
use crate::final_detach::{FinalDetach, Owned, OwnedTask};
use crate::glue::SessionContext;
use crate::internal::exec::executor::{self as exec, BaseExecutorV2, Executor};

// This file contains the implementation of the physical Projection Operator:
// https://en.wikipedia.org/wiki/Projection_(relational_algebra)
//
// NOTE:
// 1. The number of "projectionWorker" is controlled by the global session
//    variable "tidb_projection_concurrency".
// 2. Unparallel version is used when one of the following situations occurs:
//    a. "tidb_projection_concurrency" is set to 0.
//    b. The estimated input size is smaller than "tidb_max_chunk_size".
//    c. This projection can not be executed vectorially.

/// Go `projectionInput`; `targetWorker` is the worker's index in `ProjectionExec.workers`.
pub(crate) struct ProjectionInput {
    chk: Chunk,
    target_worker: usize,
}

/// Go `projectionOutput`, shared by the fetcher, a worker and `Next` (Go: a pointer).
pub(crate) struct ProjectionOutput {
    chk: parking_lot::Mutex<Chunk>,
    /// `done chan error` (capacity 1): both ends, the output being shared.
    done_tx: mpsc::Sender<Result<(), Error>>,
    done_rx: tokio::sync::Mutex<mpsc::Receiver<Result<(), Error>>>,
}

type OutputRef = Arc<ProjectionOutput>;

impl ProjectionOutput {
    /// `&projectionOutput{chk: chk, done: make(chan error, 1)}`.
    // glue: constructor (Go composite literal)
    fn new(chk: Chunk) -> OutputRef {
        let (done_tx, done_rx) = mpsc::channel(1);
        Arc::new(ProjectionOutput {
            chk: parking_lot::Mutex::new(chk),
            done_tx,
            done_rx: tokio::sync::Mutex::new(done_rx),
        })
    }
}

/// projectionExecutorContext is the execution context for the `ProjectionExec`
#[derive(Clone)]
pub struct ProjectionExecutorContext {
    /// `nil` (no statement tracker: contexts that did not run `ResetContextOfStmt`) is `None`.
    pub(crate) stmt_mem_tracker: Option<Arc<Tracker>>,
    pub(crate) stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
    pub(crate) eval_ctx: EvalContextRef,
    pub(crate) enable_vectorized_expression: bool,
    pub(crate) restricted_sql_executor: Option<SQLExecutorRef>,
    pub(crate) prefetched_sql_digests: Option<Arc<PrefetchedSqlDigests>>,
}

// go: newProjectionExecutorContext L1 [M-CTX]
pub fn new_projection_executor_context(sctx: &dyn SessionContext) -> ProjectionExecutorContext {
    ProjectionExecutorContext {
        stmt_mem_tracker: sctx.get_session_vars().stmt_ctx().mem_tracker.clone(),
        stmt_runtime_stats_coll: sctx
            .get_session_vars()
            .stmt_ctx()
            .runtime_stats_coll
            .clone(),
        eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
        enable_vectorized_expression: sctx.get_session_vars().enable_vectorized_expression,
        restricted_sql_executor: sctx.get_restricted_sql_executor(),
        prefetched_sql_digests: sctx.prefetched_sql_digests(),
    }
}

/// ProjectionExec implements the physical Projection Operator:
/// https://en.wikipedia.org/wiki/Projection_(relational_algebra)
///
/// The evaluation state of the un-parallel execution (`eval_state`, `rpn`) belongs to the
/// executor; each worker has its own (N4 §3.4: no correlated values, Apply is not ported).
pub struct ProjectionExec {
    pub(crate) ctx: ProjectionExecutorContext,
    pub(crate) base: BaseExecutorV2,

    pub(crate) evaluator_suit: Arc<EvaluatorSuite>,

    /// `finishCh`: `true` is Go's `close(finishCh)`.
    finish_tx: Option<watch::Sender<bool>>,
    /// `outputCh`, the receiving end (`Next`); the fetcher holds the sending end.
    output_rx: Option<mpsc::Receiver<OutputRef>>,
    /// `fetcher.outputCh`, the sending end (`Next` gives outputs back to the fetcher).
    fetcher_output_tx: Option<mpsc::Sender<OutputRef>>,
    pub(crate) num_workers: i64,
    /// The fetcher's and the workers' tasks (Go: `fetcher`, `workers` and `wg`).
    fetcher_handle: Option<JoinHandle<Owned<ProjectionInputFetcher>>>,
    worker_handles: Vec<JoinHandle<Owned<ProjectionWorker>>>,
    pub(crate) child_result: Option<Chunk>,

    /// parentReqRows indicates how many rows the parent executor is
    /// requiring. It is set when parallelExecute() is called and used by the
    /// concurrent projectionInputFetcher.
    ///
    /// NOTE: It should be protected by atomic operations.
    parent_req_rows: Arc<AtomicI64>,

    pub(crate) mem_tracker: Option<Arc<Tracker>>,
    pub(crate) alloc: Option<TrackedAlloc>,

    pub(crate) calculate_no_delay: bool,
    pub(crate) prepared: bool,

    pub(crate) eval_state: EvalState,
    pub(crate) rpn: RpnState,

    /// Tests: the sender handed to the next [`FinalDetach`], which sends once it has run and
    /// is gone (see [`ProjectionExec::last_owner_gone`]).
    #[cfg(test)]
    last_owner_gone_tx: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    /// The executor's share of the final zero-and-detach of `mem_tracker` (set by `Open`;
    /// the tasks and the account of `alloc` hold the other shares).
    /// It must stay the **last field**: fields are dropped in declaration order, so the
    /// executor's share goes only after everything else it owns.
    final_detach: Option<Arc<FinalDetach>>,
}

impl ProjectionExec {
    /// The executor as the builder makes it (Go: the composite literal of `buildProjection`).
    // glue: constructor (Go composite literal)
    pub fn new(
        ctx: ProjectionExecutorContext,
        base: BaseExecutorV2,
        num_workers: i64,
        evaluator_suit: EvaluatorSuite,
        calculate_no_delay: bool,
    ) -> ProjectionExec {
        ProjectionExec {
            ctx,
            base,
            evaluator_suit: Arc::new(evaluator_suit),
            finish_tx: None,
            output_rx: None,
            fetcher_output_tx: None,
            num_workers,
            fetcher_handle: None,
            worker_handles: Vec::new(),
            child_result: None,
            parent_req_rows: Arc::new(AtomicI64::new(0)),
            mem_tracker: None,
            alloc: None,
            calculate_no_delay,
            prepared: false,
            eval_state: EvalState::new(),
            rpn: RpnState::default(),
            #[cfg(test)]
            last_owner_gone_tx: parking_lot::Mutex::new(None),
            final_detach: None,
        }
    }

    /// Tests: a receiver that completes once the final zero-and-detach of the next `Open` has
    /// run and its last owner (the executor, the last fetcher/worker task once its future
    /// has been dropped, or the allocator's account once the last column allocated through it
    /// is freed) is gone. It is closed without a value when the executor goes before
    /// any `Open` made the guard: no task exists then either.
    // glue: test hook of FinalDetach
    #[cfg(test)]
    pub(crate) fn last_owner_gone(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self.last_owner_gone_tx.lock() = Some(tx);
        rx
    }
}

#[async_trait]
impl Executor for ProjectionExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ProjectionExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    // glue: M-IFACE (type assertion to *ProjectionExec)
    fn as_projection(&self) -> Option<&ProjectionExec> {
        Some(self)
    }
    // glue: N13 live schema accessor propagating dynamic VARCHAR flen across direct column projections
    fn runtime_schema(&self) -> tidb_expression::Schema {
        let mut schema = self.schema();
        if let ([child], Some(helper)) =
            (self.all_children(), &self.evaluator_suit.column_swap_helper)
        {
            let child_schema = child.runtime_schema();
            for (&input_idx, output_idxes) in &helper.input_idx_to_output_idxes {
                if let Some(c_col) = child_schema.columns.get(input_idx)
                    && tidb_types::etc::is_type_varchar(c_col.ret_type.get_type())
                {
                    let flen = c_col.ret_type.get_flen();
                    for &out_idx in output_idxes {
                        if let Some(out_col) = schema.columns.get_mut(out_idx)
                            && tidb_types::etc::is_type_varchar(out_col.ret_type.get_type())
                            && flen > out_col.ret_type.get_flen()
                        {
                            let c = Arc::make_mut(out_col);
                            Arc::make_mut(&mut c.ret_type).set_flen(flen);
                        }
                    }
                }
            }
        }
        schema
    }

    /// Open implements the Executor Open interface.
    // go: ProjectionExec.Open L2 (no failpoint)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.open(ctx).await?;
        self.open_inner(ctx)
    }

    /// Next implements the Executor Next interface.
    ///
    /// Here we explain the execution flow of the parallel projection implementation.
    /// There are 3 main components:
    ///   1. "projectionInputFetcher": Fetch input "Chunk" from child.
    ///   2. "projectionWorker":       Do the projection work.
    ///   3. "ProjectionExec.Next":    Return result to parent.
    ///
    /// 1. "projectionInputFetcher" gets its input and output resources from its
    ///    "inputCh" and "outputCh" channel, once the input and output resources are
    ///    obtained, it fetches child's result into "input.chk" and:
    ///    a. Dispatches this input to the worker specified in "input.targetWorker"
    ///    b. Dispatches this output to the main thread: "ProjectionExec.Next"
    ///    c. Dispatches this output to the worker specified in "input.targetWorker"
    ///
    ///    It is finished and exited once:
    ///    a. There is no more input from child.
    ///    b. "ProjectionExec" close the "globalFinishCh"
    ///
    /// 2. "projectionWorker" gets its input and output resources from its
    ///    "inputCh" and "outputCh" channel, once the input and output resources are
    ///    abtained, it calculates the projection result use "input.chk" as the input
    ///    and "output.chk" as the output, once the calculation is done, it:
    ///    a. Sends "nil" or error to "output.done" to mark this input is finished.
    ///    b. Returns the "input" resource to "projectionInputFetcher.inputCh"
    ///
    ///    They are finished and exited once:
    ///    a. "ProjectionExec" closes the "globalFinishCh"
    ///
    /// 3. "ProjectionExec.Next" gets its output resources from its "outputCh" channel.
    ///    After receiving an output from "outputCh", it should wait to receive a "nil"
    ///    or error from "output.done" channel. Once a "nil" or error is received:
    ///    a. Returns this output to its parent
    ///    b. Returns the "output" resource to "projectionInputFetcher.outputCh"
    // go: ProjectionExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);
        if self.is_unparallel_exec() {
            return self.un_parallel_execute(ctx, req).await;
        }
        self.parallel_execute(ctx, req).await
    }

    /// Close implements the Executor Close interface.
    // go: ProjectionExec.Close L2 (the tasks give back their channels and the child: M-WG)
    async fn close(&mut self) -> Result<(), Error> {
        // Drop internal buffered chunk before flushing TrackedAlloc.
        self.child_result = None;
        if self.prepared {
            if let Some(finish) = &self.finish_tx {
                finish.send_replace(true);
            }
            self.output_rx = None;
            self.fetcher_output_tx = None;
            // Wait for fetcher and workers to finish and exit. Each handle leaves `self`
            // only once its task has ended, so a close dropped halfway still leaves the
            // running tasks to `Drop`, which aborts them. A task's future has been dropped
            // when its handle completes; the executor keeps its own share of the final
            // detach, so the tasks' shares can go in any order here.
            let fetcher = match self.fetcher_handle.as_mut() {
                Some(h) => {
                    let r = h.await;
                    self.fetcher_handle = None;
                    joined(r, "fetcher").map(Owned::into_value)
                }
                None => None,
            };
            let mut workers = Vec::with_capacity(self.worker_handles.len());
            while let Some(h) = self.worker_handles.first_mut() {
                let r = h.await;
                self.worker_handles.remove(0);
                workers.push(joined(r, "worker").map(Owned::into_value));
            }

            // clear fetcher
            if let Some(fetcher) = fetcher {
                self.base.meta.set_all_children(vec![fetcher.child]);
                self.drain_input_ch(fetcher.input_rx);
                self.drain_output_ch(fetcher.output_rx);
            }

            // clear workers
            for w in workers.into_iter().flatten() {
                self.drain_input_ch(w.input_rx);
                self.drain_output_ch(w.output_rx);
            }
        }
        // Every task has been joined and its channels drained: the final zero-and-detach runs
        // here, once. The executor's handle shares the account of every handle of this run,
        // so its flush records the last pending bytes (the guard flushes no allocator: the
        // account holds a share of it). Output columns the parent still holds are freed
        // later on the detached tracker; the parent has joined its own tasks before it closes
        // its children, so no free runs during the detach.
        if let Some(final_detach) = &self.final_detach {
            if let Some(alloc) = &self.alloc {
                alloc.flush();
            }
            final_detach.zero_and_detach()?;
        }
        if self.base.stats.runtime_stats().is_some() {
            let runtime_stats = RuntimeStatsWithConcurrencyInfo::default();
            if self.is_unparallel_exec() {
                runtime_stats.set_concurrency_info(&[ConcurrencyInfo::new("Concurrency", 0)]);
            } else {
                runtime_stats
                    .set_concurrency_info(&[ConcurrencyInfo::new("Concurrency", self.num_workers)]);
            }
            if let Some(coll) = &self.ctx.stmt_runtime_stats_coll {
                coll.register_stats(self.base.meta.id() as i64, Box::new(runtime_stats));
            }
        }
        self.base.close().await
    }

    // glue: Go interface method Executor.Detach
    fn detach(&self) -> Option<Box<dyn Executor>> {
        crate::detach::projection_exec_detach(self)
    }

    // glue: 2-phase detachability check for ProjectionExec
    fn can_detach(&self) -> bool {
        self.can_detach_impl()
    }

    // glue: 2-phase opened-state transfer for ProjectionExec
    fn detach_opened(&mut self) -> Option<Box<dyn Executor>> {
        crate::detach::projection_exec_detach_opened(self)
    }
}

impl ProjectionExec {
    // glue: shared detachability check (Go ProjectionExec.Detach optional-prop gate + !prepared)
    pub(crate) fn can_detach_impl(&self) -> bool {
        self.evaluator_suit
            .required_optional_eval_props()
            .is_empty()
            && !self.prepared
    }

    // glue: shared ProjectionExec detached clone helper (leaves original untouched and usable)
    pub(crate) fn detach_struct(&self, ctx: ProjectionExecutorContext) -> ProjectionExec {
        ProjectionExec {
            ctx,
            base: self.base.clone_without_children(),
            evaluator_suit: Arc::clone(&self.evaluator_suit),
            finish_tx: None,
            output_rx: None,
            fetcher_output_tx: None,
            num_workers: self.num_workers,
            fetcher_handle: None,
            worker_handles: Vec::new(),
            child_result: None,
            parent_req_rows: Arc::new(AtomicI64::new(self.parent_req_rows.load(Ordering::SeqCst))),
            mem_tracker: None,
            alloc: None,
            calculate_no_delay: self.calculate_no_delay,
            prepared: false,
            eval_state: self.eval_state.clone(),
            rpn: RpnState::default(),
            #[cfg(test)]
            last_owner_gone_tx: parking_lot::Mutex::new(None),
            final_detach: None,
        }
    }

    // glue: phase-2 opened-state transfer for ProjectionExec (called only after can_detach_tree)
    pub(crate) fn detach_opened_struct(
        &mut self,
        ctx: ProjectionExecutorContext,
    ) -> ProjectionExec {
        let mut new_exec = self.detach_struct(ctx);
        new_exec.child_result = self.child_result.take();
        new_exec.mem_tracker = self.mem_tracker.take();
        new_exec.alloc = self.alloc.take();
        new_exec.final_detach = self.final_detach.take();
        new_exec.rpn = std::mem::take(&mut self.rpn);
        new_exec
    }

    // go: ProjectionExec.open L1
    pub(crate) fn open_inner(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.eval_state = ctx.eval_state.clone();
        self.prepared = false;
        self.parent_req_rows
            .store(self.max_chunk_size() as i64, Ordering::SeqCst);
        // The guard of an earlier run goes before the tracker is reset and attached again.
        // Its Close ran it, unless Close failed before; it runs now in that case (as when it
        // was let go here before the allocator's account held a share), and is marked done
        // either way, so that a column of the earlier run that the parent frees later cannot
        // run it against the tracker attached again below.
        if let Some(old) = self.final_detach.take() {
            let _ = old.zero_and_detach();
            old.leave_attached();
        }

        let mem_tracker = match &self.mem_tracker {
            Some(t) => {
                t.reset()?;
                Arc::clone(t)
            }
            None => {
                let t = new_tracker(self.base.meta.id(), -1);
                self.mem_tracker = Some(Arc::clone(&t));
                t
            }
        };
        if let Some(parent) = &self.ctx.stmt_mem_tracker {
            mem_tracker.attach_to(parent)?;
        }
        let final_detach = FinalDetach::new(vec![Arc::clone(&mem_tracker)], None);
        #[cfg(test)]
        let final_detach = final_detach.notifying(self.last_owner_gone_tx.lock().take());
        let final_detach = Arc::new(final_detach);
        // Every handle of this run (the executor's, the tasks', the columns') shares one
        // account, which holds a share of the guard until its last record.
        let alloc = TrackedAlloc::new_holding(
            Arc::clone(&mem_tracker),
            Arc::clone(&final_detach) as Arc<dyn Send + Sync>,
        );
        self.alloc = Some(alloc.clone());
        self.final_detach = Some(final_detach);

        // For now a Projection can not be executed vectorially only because it
        // contains "SetVar" or "GetVar" functions, in this scenario this
        // Projection can not be executed parallelly.
        // Rust runtime choice (intentional timing difference vs Go, which only checks
        // `!Vectorizable()` and may run parallel projection workers on large tables):
        // force projections containing `SLEEP()` to run serially so top-level sleeps use
        // the pure-async timer path without blocking worker threads (#1270).
        if self.num_workers > 0
            && (!self.evaluator_suit.vectorizable()
                || self.evaluator_suit.has_sleep()
                || self.evaluator_suit.has_decode_sql_digests())
        {
            self.num_workers = 0;
        }

        if self.is_unparallel_exec() {
            // Go: e.childResult = exec.TryNewCacheChunk(e.Children(0)).
            let child = self.base.meta.children(0);
            let child_result = child
                .base()
                .alloc
                .new_chunk_in(ColAlloc::Tracked(alloc.clone()));
            alloc.flush();
            mem_tracker.checkpoint()?;
            self.child_result = Some(child_result);
        }

        // e.wg = &sync.WaitGroup{}: no task of an earlier run is left (Close joined them).
        self.fetcher_handle = None;
        self.worker_handles = Vec::new();

        Ok(())
    }

    // go: ProjectionExec.isUnparallelExec L1
    fn is_unparallel_exec(&self) -> bool {
        self.num_workers <= 0
    }

    // go: ProjectionExec.unParallelExecute L2 (no failpoint)
    async fn un_parallel_execute(&mut self, ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        let max_chunk_size = self.max_chunk_size().max(0) as usize;
        let child_result = self
            .child_result
            .as_mut()
            .expect("ProjectionExec.Next before Open or after Close (Go: nil chunk)");
        // transmit the requiredRows
        child_result.set_required_rows(chk.required_rows() as isize, max_chunk_size);
        let err = exec::next(ctx, self.base.meta.children(0).as_mut(), child_result).await;
        if let Some(alloc) = &self.alloc {
            alloc.flush();
        }
        if let Some(t) = &self.mem_tracker {
            t.checkpoint()?;
        }
        err?;
        if child_result.num_rows() == 0 {
            return Ok(());
        }
        let _digest_guard = if self.evaluator_suit.has_decode_sql_digests() {
            let exprs = self
                .evaluator_suit
                .default_eval_items()
                .map(|(_, e, _)| e)
                .unwrap_or(&[]);
            crate::decode_sql_digests::prefetch_for_chunk(
                &self.ctx.eval_ctx,
                &self.eval_state,
                self.ctx.prefetched_sql_digests.as_ref(),
                self.ctx.restricted_sql_executor.as_ref(),
                self.ctx.stmt_mem_tracker.as_ref(),
                exprs,
                child_result,
                &ctx.cancel,
            )
            .await?
        } else {
            None
        };
        if self.evaluator_suit.has_sleep() {
            return run_evaluator_suite_with_async_sleep(
                &self.evaluator_suit,
                &self.ctx,
                &self.eval_state,
                &mut self.rpn,
                child_result,
                chk,
                ctx,
            )
            .await;
        }
        self.evaluator_suit.run(
            &*self.ctx.eval_ctx,
            &self.eval_state,
            &mut self.rpn,
            self.ctx.enable_vectorized_expression,
            child_result,
            chk,
        )
    }

    // go: ProjectionExec.parallelExecute L2 (no failpoint; M-CH, M-LOCK)
    async fn parallel_execute(&mut self, ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        self.parent_req_rows
            .store(chk.required_rows() as i64, Ordering::SeqCst);
        if !self.prepared {
            self.prepare(ctx)?;
            self.prepared = true;
        }

        let output_rx = self
            .output_rx
            .as_mut()
            .expect("prepared ProjectionExec without its output channel");
        let Some(output) = output_rx.recv().await else {
            return Ok(());
        };

        // A `None` (every sender gone) cannot happen: the output holds its own sender.
        if let Some(Err(err)) = output.done_rx.lock().await.recv().await {
            return Err(err);
        }
        {
            let mut output_chk = output.chk.lock();
            chk.swap_columns(&mut output_chk);
        }
        if let Some(alloc) = &self.alloc {
            alloc.flush();
        }
        if let Some(t) = &self.mem_tracker {
            t.checkpoint()?;
        }
        if let Some(tx) = &self.fetcher_output_tx {
            // The fetcher's receiver lives until Close joins the fetcher.
            let _ = tx.send(output).await;
        }
        Ok(())
    }

    /// Go starts the goroutines with `go`; a tracker's action (Go: a panic out of `Next`)
    /// is an error, returned before any task starts.
    // go: ProjectionExec.prepare L2 (no failpoint; tracker actions are errors, M-PANIC; M-GO, M-CH; A1 TrackedAlloc)
    fn prepare(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let num_workers = self.num_workers as usize;
        let mem_tracker = Arc::clone(
            self.mem_tracker
                .as_ref()
                .expect("ProjectionExec.prepare before Open"),
        );
        // Open made the handle with the tracker; it holds the account's share of the guard.
        let alloc = self
            .alloc
            .clone()
            .expect("ProjectionExec.prepare before Open");
        let (finish_tx, finish_rx) = watch::channel(false);
        let (output_tx, output_rx) = mpsc::channel(num_workers);

        // Initialize projectionInputFetcher.
        let (fetcher_input_tx, fetcher_input_rx) = mpsc::channel(num_workers);
        let (fetcher_output_tx, fetcher_output_rx) = mpsc::channel(num_workers);

        // Initialize projectionWorker.
        let (child_types, child_init_cap, child_max_chunk) = {
            let child = self.base.meta.children(0);
            let child_ref = child.as_ref();
            (
                child_ref.ret_field_types().to_vec(),
                child_ref.init_cap().max(0) as usize,
                child_ref.max_chunk_size().max(0) as usize,
            )
        };
        let self_types = self.ret_field_types();
        let self_init_cap = self.init_cap().max(0) as usize;
        let self_max_chunk = self.max_chunk_size().max(0) as usize;
        let mut workers = Vec::with_capacity(num_workers);
        let mut worker_chs = Vec::with_capacity(num_workers);
        for i in 0..num_workers {
            let (input_tx, input_rx) = mpsc::channel(1);
            let (worker_output_tx, worker_output_rx) = mpsc::channel(1);
            workers.push(ProjectionWorker {
                ctx: self.ctx.clone(),
                evaluator_suit: Arc::clone(&self.evaluator_suit),
                global_finish_rx: finish_rx.clone(),
                input_give_back_tx: fetcher_input_tx.clone(),
                input_rx,
                output_rx: worker_output_rx,
                mem_tracker: Arc::clone(&mem_tracker),
                alloc: alloc.clone(),
                eval_state: ctx.eval_state.clone(),
                rpn: RpnState::default(),
            });
            worker_chs.push((input_tx, worker_output_tx));

            let input_chk = chunk::new_in(
                &child_types,
                child_init_cap,
                child_max_chunk,
                ColAlloc::Tracked(alloc.clone()),
            );
            // Capacity numWorkers, numWorkers inputs: never full.
            let _ = fetcher_input_tx.try_send(ProjectionInput {
                chk: input_chk,
                target_worker: i,
            });

            let output_chk = chunk::new_in(
                self_types,
                self_init_cap,
                self_max_chunk,
                ColAlloc::Tracked(alloc.clone()),
            );
            let _ = fetcher_output_tx.try_send(ProjectionOutput::new(output_chk));
        }
        alloc.flush();
        mem_tracker.checkpoint()?;

        let child = self
            .base
            .meta
            .take_all_children()
            .into_iter()
            .next()
            .expect("ProjectionExec without a child");
        let fetcher = ProjectionInputFetcher {
            child,
            global_finish_rx: finish_rx,
            global_output_tx: Some(output_tx),
            input_rx: fetcher_input_rx,
            output_rx: fetcher_output_rx,
            workers: worker_chs,
            mem_tracker,
            alloc,
            parent_req_rows: Arc::clone(&self.parent_req_rows),
            max_chunk_size: self.max_chunk_size().max(0) as usize,
        };
        // The fetcher's own sender of its input channel is the workers' (inputGiveBackCh).
        drop(fetcher_input_tx);

        self.finish_tx = Some(finish_tx);
        self.output_rx = Some(output_rx);
        self.fetcher_output_tx = Some(fetcher_output_tx);

        let share = || self.final_detach.as_ref().map(Arc::clone);
        let fetcher_task = OwnedTask::new(fetcher.run(ctx.clone()), share());
        let worker_tasks: Vec<_> = workers
            .into_iter()
            .map(|w| OwnedTask::new(w.run(ctx.clone()), share()))
            .collect();
        self.fetcher_handle = Some(spawn(ctx, "ProjectionFetcher", fetcher_task));
        for w in worker_tasks {
            self.worker_handles.push(spawn(ctx, "ProjectionWorker", w));
        }
        Ok(())
    }

    // go: ProjectionExec.drainInputCh L1 [M-CH]
    fn drain_input_ch(&self, mut ch: mpsc::Receiver<ProjectionInput>) {
        ch.close();
        while let Ok(item) = ch.try_recv() {
            drop(item);
        }
    }

    // go: ProjectionExec.drainOutputCh L1 [M-CH]
    fn drain_output_ch(&self, mut ch: mpsc::Receiver<OutputRef>) {
        ch.close();
        while let Ok(item) = ch.try_recv() {
            drop(item);
        }
    }
}

/// Evaluates an [`EvaluatorSuite`] that contains `SLEEP()` without blocking the Tokio worker:
/// top-level `SLEEP(arg)` runs on a pure-async Tokio timer + [`KillCancel`], while nested
/// `SLEEP(...)` expressions offload to `tokio::task::spawn_blocking` (`#1270`).
// glue: async SLEEP execution path for ProjectionExec (#1270)
async fn run_evaluator_suite_with_async_sleep(
    suite: &Arc<EvaluatorSuite>,
    proj_ctx: &ProjectionExecutorContext,
    eval_state: &EvalState,
    rpn: &mut RpnState,
    input: &mut Chunk,
    output: &mut Chunk,
    ctx: &ExecCtx,
) -> Result<(), Error> {
    use tidb_expression::chunk_executor::{eval_one_cell, eval_one_column, eval_one_vec};
    use tidb_expression::util::{expr_has_sleep, sleep_arg};

    if let Some((output_idxes, exprs, progs)) = suite.default_eval_items() {
        if suite.vectorizable() {
            for i in 0..output_idxes.len() {
                let out_idx = output_idxes[i];
                let expr = &exprs[i];
                if let Some(arg) = sleep_arg(expr) {
                    crate::sleep::eval_async_sleep_column(
                        &proj_ctx.eval_ctx,
                        eval_state,
                        rpn,
                        proj_ctx.enable_vectorized_expression,
                        arg,
                        input,
                        output,
                        out_idx,
                        &ctx.cancel,
                    )
                    .await?;
                } else if expr_has_sleep(expr) {
                    let suite_c = Arc::clone(suite);
                    let eval_ctx_c = Arc::clone(&proj_ctx.eval_ctx);
                    let eval_state_c = eval_state.clone();
                    let vec_enabled = proj_ctx.enable_vectorized_expression;
                    let mut rpn_owned = std::mem::take(rpn);
                    let input_owned = std::mem::take(input);
                    let mut output_owned = std::mem::take(output);
                    let (res, rpn_back, input_back, output_back) =
                        crate::sleep::spawn_blocking_eval(move || {
                            let Some((idxs, exprs, progs)) = suite_c.default_eval_items() else {
                                return (Ok(()), rpn_owned, input_owned, output_owned);
                            };
                            let r = if vec_enabled && exprs[i].vectorized() {
                                eval_one_vec(
                                    &*eval_ctx_c,
                                    &eval_state_c,
                                    &mut rpn_owned,
                                    &progs[i],
                                    &exprs[i],
                                    &input_owned,
                                    &mut output_owned,
                                    idxs[i],
                                )
                            } else {
                                eval_one_column(
                                    &*eval_ctx_c,
                                    &eval_state_c,
                                    &exprs[i],
                                    &input_owned,
                                    &mut output_owned,
                                    idxs[i],
                                )
                            };
                            (r, rpn_owned, input_owned, output_owned)
                        })
                        .await?;
                    *rpn = rpn_back;
                    *input = input_back;
                    *output = output_back;
                    res?;
                } else if proj_ctx.enable_vectorized_expression && expr.vectorized() {
                    eval_one_vec(
                        &*proj_ctx.eval_ctx,
                        eval_state,
                        rpn,
                        &progs[i],
                        expr,
                        input,
                        output,
                        out_idx,
                    )?;
                } else {
                    eval_one_column(
                        &*proj_ctx.eval_ctx,
                        eval_state,
                        expr,
                        input,
                        output,
                        out_idx,
                    )?;
                }
            }
        } else {
            for r in 0..input.num_rows() {
                for i in 0..output_idxes.len() {
                    let out_idx = output_idxes[i];
                    let expr = &exprs[i];
                    if let Some(arg) = sleep_arg(expr)
                        && !expr_has_sleep(arg)
                    {
                        crate::sleep::eval_async_sleep_cell(
                            &proj_ctx.eval_ctx,
                            eval_state,
                            arg,
                            input,
                            r,
                            output,
                            out_idx,
                            &ctx.cancel,
                        )
                        .await?;
                    } else if expr_has_sleep(expr) {
                        let suite_c = Arc::clone(suite);
                        let eval_ctx_c = Arc::clone(&proj_ctx.eval_ctx);
                        let eval_state_c = eval_state.clone();
                        let input_owned = std::mem::take(input);
                        let mut output_owned = std::mem::take(output);
                        let (res, input_back, output_back) =
                            crate::sleep::spawn_blocking_eval(move || {
                                let Some((idxs, exprs, _)) = suite_c.default_eval_items() else {
                                    return (Ok(()), input_owned, output_owned);
                                };
                                let row = input_owned.get_row(r);
                                let res = eval_one_cell(
                                    &*eval_ctx_c,
                                    &eval_state_c,
                                    &exprs[i],
                                    row,
                                    &mut output_owned,
                                    idxs[i],
                                );
                                (res, input_owned, output_owned)
                            })
                            .await?;
                        *input = input_back;
                        *output = output_back;
                        res?;
                    } else {
                        let row = input.get_row(r);
                        eval_one_cell(&*proj_ctx.eval_ctx, eval_state, expr, row, output, out_idx)?;
                    }
                }
            }
        }
    }

    if let Some(h) = &suite.column_swap_helper {
        return h.swap_columns(input, output);
    }
    Ok(())
}

/// A statement dropped without `Close` (a cancelled future, M-DEFER): the tasks are told to
/// finish and stopped. `abort()` does not wait for a task to end (one in the middle of a poll
/// on another thread runs on until its next `.await`, and its future is dropped later on the
/// runtime), and the parent may still hold output columns allocated through `alloc`, so the
/// tracker is not zeroed and detached here: the executor's share of the [`FinalDetach`] (its
/// last field) goes after the rest of its fields, and the last of the executor, its tasks and
/// the allocator's account (once the last column is freed) to go runs it. Go has no such path
/// (a goroutine is never dropped).
impl Drop for ProjectionExec {
    // glue: cancellation of the tasks on a drop without Close (M-DEFER)
    fn drop(&mut self) {
        if let Some(finish) = &self.finish_tx {
            finish.send_replace(true);
        }
        if let Some(h) = &self.fetcher_handle {
            h.abort();
        }
        for h in &self.worker_handles {
            h.abort();
        }
        self.child_result = None;
        self.output_rx = None;
        self.fetcher_output_tx = None;
    }
}

/// `go f()` (M-GO): on the statement's `ExecPool` when the context has one, else on the
/// current tokio runtime (the one the statement runs on).
// glue: go f() on the N3 ExecPool
fn spawn<F>(ctx: &ExecCtx, name: &'static str, fut: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match &ctx.pool {
        Some(pool) => pool.spawn(name, fut),
        None => tokio::spawn(fut),
    }
}

/// Go `projectionInputFetcher`. Its `proj` (the executor) gives it the memory tracker, the
/// parent's required rows and the max chunk size; `targetWorker.inputCh` / `.outputCh` are
/// the senders in `workers`.
pub(crate) struct ProjectionInputFetcher {
    child: Box<dyn Executor>,
    global_finish_rx: watch::Receiver<bool>,
    /// `globalOutputCh`: dropping it is Go's `close(f.globalOutputCh)`.
    global_output_tx: Option<mpsc::Sender<OutputRef>>,

    input_rx: mpsc::Receiver<ProjectionInput>,
    output_rx: mpsc::Receiver<OutputRef>,

    workers: Vec<(mpsc::Sender<ProjectionInput>, mpsc::Sender<OutputRef>)>,
    mem_tracker: Arc<Tracker>,
    alloc: TrackedAlloc,
    parent_req_rows: Arc<AtomicI64>,
    max_chunk_size: usize,
}

impl ProjectionInputFetcher {
    /// run gets projectionInputFetcher's input and output resources from its
    /// "inputCh" and "outputCh" channel, once the input and output resources are
    /// abtained, it fetches child's result into "input.chk" and:
    ///
    ///  a. Dispatches this input to the worker specified in "input.targetWorker"
    ///  b. Dispatches this output to the main thread: "ProjectionExec.Next"
    ///  c. Dispatches this output to the worker specified in "input.targetWorker"
    ///
    /// It is finished and exited once:
    ///
    ///  a. There is no more input from child.
    ///  b. "ProjectionExec" close the "globalFinishCh"
    ///
    /// The fetcher is given back when the task ends (Close drains its channels and puts the
    /// child back).
    // go: projectionInputFetcher.run L2 (the deferred recover is a catch_unwind; no trace region; M-PANIC, M-WG)
    async fn run(mut self, ctx: ExecCtx) -> ProjectionInputFetcher {
        let mut output: Option<OutputRef> = None;
        let r = tidb_base::panic_guard::catch_unwind_future(self.run_loop(&ctx, &mut output)).await;
        if let Some((err, bt)) = recovered(r) {
            recovery_projection(output.as_ref(), err, bt).await;
        }
        self.global_output_tx = None;
        self
    }

    /// The loop of `run`; an `Err` is a tracker's action (Go: a panic).
    // go-part: projectionInputFetcher.run
    async fn run_loop(
        &mut self,
        ctx: &ExecCtx,
        output: &mut Option<OutputRef>,
    ) -> Result<(), Error> {
        loop {
            let Some(mut input) =
                read_projection(&mut self.input_rx, &mut self.global_finish_rx).await
            else {
                return Ok(());
            };
            let target_worker = input.target_worker;

            *output = read_projection(&mut self.output_rx, &mut self.global_finish_rx).await;
            let Some(out) = output.clone() else {
                drop(input);
                self.alloc.flush();
                return Ok(());
            };

            if let Some(tx) = &self.global_output_tx {
                let _ = tx.send(Arc::clone(&out)).await;
            }

            let required_rows = self.parent_req_rows.load(Ordering::SeqCst);
            input
                .chk
                .set_required_rows(required_rows as isize, self.max_chunk_size);
            let err = exec::next(ctx, self.child.as_mut(), &mut input.chk).await;
            self.alloc.flush();
            self.mem_tracker.checkpoint()?;
            if err.is_err() || input.chk.num_rows() == 0 {
                let _ = out.done_tx.send(err).await;
                drop(input);
                self.alloc.flush();
                return Ok(());
            }

            let (input_tx, output_tx) = &self.workers[target_worker];
            let _ = input_tx.send(input).await;
            let _ = output_tx.send(out).await;
        }
    }
}

/// Go `projectionWorker`. Its `proj` gives it the memory tracker; the evaluation state is
/// its own (N4 §3.4).
pub(crate) struct ProjectionWorker {
    ctx: ProjectionExecutorContext,
    evaluator_suit: Arc<EvaluatorSuite>,
    global_finish_rx: watch::Receiver<bool>,
    input_give_back_tx: mpsc::Sender<ProjectionInput>,

    // channel "input" and "output" is :
    // a. initialized by "ProjectionExec.prepare"
    // b. written	  by "projectionInputFetcher.run"
    // c. read    	  by "projectionWorker.run"
    input_rx: mpsc::Receiver<ProjectionInput>,
    output_rx: mpsc::Receiver<OutputRef>,

    mem_tracker: Arc<Tracker>,
    alloc: TrackedAlloc,
    eval_state: EvalState,
    rpn: RpnState,
}

impl ProjectionWorker {
    /// run gets projectionWorker's input and output resources from its
    /// "inputCh" and "outputCh" channel, once the input and output resources are
    /// abtained, it calculate the projection result use "input.chk" as the input
    /// and "output.chk" as the output, once the calculation is done, it:
    ///
    ///  a. Sends "nil" or error to "output.done" to mark this input is finished.
    ///  b. Returns the "input" resource to "projectionInputFetcher.inputCh".
    ///
    /// It is finished and exited once:
    ///
    ///  a. "ProjectionExec" closes the "globalFinishCh".
    ///
    /// The worker is given back when the task ends (Close drains its channels).
    // go: projectionWorker.run L2 (the deferred recover is a catch_unwind; no trace region; M-PANIC, M-WG)
    async fn run(mut self, _ctx: ExecCtx) -> ProjectionWorker {
        let mut output: Option<OutputRef> = None;
        let r = tidb_base::panic_guard::catch_unwind_future(self.run_loop(&mut output)).await;
        if let Some((err, bt)) = recovered(r) {
            recovery_projection(output.as_ref(), err, bt).await;
        }
        self
    }

    /// The loop of `run`; an `Err` is a tracker's action (Go: a panic).
    // go-part: projectionWorker.run
    async fn run_loop(&mut self, output: &mut Option<OutputRef>) -> Result<(), Error> {
        loop {
            let Some(mut input) =
                read_projection(&mut self.input_rx, &mut self.global_finish_rx).await
            else {
                return Ok(());
            };

            *output = read_projection(&mut self.output_rx, &mut self.global_finish_rx).await;
            let Some(out) = output.clone() else {
                return Ok(());
            };

            let err = {
                let mut output_chk = out.chk.lock();
                let err = self.evaluator_suit.run(
                    &*self.ctx.eval_ctx,
                    &self.eval_state,
                    &mut self.rpn,
                    self.ctx.enable_vectorized_expression,
                    &mut input.chk,
                    &mut output_chk,
                );
                self.alloc.flush();
                self.mem_tracker.checkpoint()?;
                err
            };
            let failed = err.is_err();
            let _ = out.done_tx.send(err).await;

            if failed {
                return Ok(());
            }

            let _ = self.input_give_back_tx.send(input).await;
        }
    }
}

type WorkerOutcome = Result<Result<(), Error>, (Box<dyn std::any::Any + Send>, Option<String>)>;

/// What the deferred `recover()` of a goroutine gets: the panic (with its captured backtrace),
/// or the error of a tracker's action (Go panics there too). `None`: the loop returned.
// glue: recover() of the deferred function (M-PANIC)
fn recovered(r: WorkerOutcome) -> Option<(Error, Option<String>)> {
    match r {
        Ok(Ok(())) => None,
        Ok(Err(err)) => Some((err, None)),
        Err((payload, bt)) => Some((get_recover_error(payload), bt)),
    }
}

/// `util.GetRecoverError(r)`: the panic's message as an error.
// glue: recover() value to error (Go util.GetRecoverError)
fn get_recover_error(p: Box<dyn std::any::Any + Send>) -> Error {
    let msg = p
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "panic".to_string());
    Error::plain(msg)
}

/// Logs `"projection executor panicked"` with `"error"` and `"stack"` (matching Go
/// `projection.go:488`).
// go: recoveryProjection L2 (the recovered value is already an error; captured stack logged)
async fn recovery_projection(output: Option<&OutputRef>, r: Error, bt: Option<String>) {
    let msg = r.to_string();
    if let Some(output) = output {
        let _ = output.done_tx.send(Err(r)).await;
    }
    let stack = bt.unwrap_or_else(|| {
        tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture())
    });
    tidb_base::log_warn!(
        "projection executor panicked",
        "error" => &msg,
        "stack" => &stack,
    );
}

/// The value a fetcher or worker task handed back. A task that ended without one (it
/// panicked outside `catch_unwind`, or the runtime is shutting down) is logged: the
/// fetcher's child is then lost and not closed. Go's goroutines cannot end this way.
// glue: Rust only (JoinHandle)
fn joined<T>(r: Result<T, tokio::task::JoinError>, task: &str) -> Option<T> {
    match r {
        Ok(v) => Some(v),
        Err(e) => {
            let err_str = e.to_string();
            tidb_base::log_warn!(
                "projection task ended without returning",
                "task" => task,
                "error" => err_str.as_str(),
            );
            None
        }
    }
}

/// A dropped `watch` sender (the executor dropped without `Close`) also reads as finished.
// go: readProjection L2 (the finish channel is a watch channel; M-CH)
async fn read_projection<T>(
    ch: &mut mpsc::Receiver<T>,
    finish_rx: &mut watch::Receiver<bool>,
) -> Option<T> {
    tokio::select! {
        _ = finish_rx.wait_for(|finished| *finished) => None,
        t = ch.recv() => t,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::task::{Context, Poll};

    use tidb_base::mysql::TypeLonglong;
    use tidb_expression::evaluator::new_evaluator_suite;
    use tidb_expression::expression::Expr;
    use tidb_expression::schema::new_schema;
    use tidb_expression::{BuildContext, Column};
    use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
    use tidb_memory::tracker::{LabelForSQLText, new_tracker};
    use tidb_sessionctx::stmtctx::new_stmt_ctx;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::field_type::new_field_type;

    use super::*;
    use crate::internal::exec::executor::{new_base_executor_v2, new_first_chunk};

    struct NoGlobals;

    impl GlobalVarAccessor for NoGlobals {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    struct YieldingSource {
        base: BaseExecutorV2,
        total: usize,
        sent: usize,
        _alive: Arc<()>,
        yield_on_next: bool,
        closed: Arc<AtomicBool>,
    }

    #[async_trait]
    impl Executor for YieldingSource {
        // glue: Go reflect.TypeOf(e).String() for Next tracing span name
        fn go_type_name(&self) -> &'static str {
            "*test.YieldingSource"
        }

        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        async fn next(&mut self, _ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
            if self.yield_on_next {
                tokio::task::yield_now().await;
            }
            chk.reset();
            while self.sent < self.total && chk.num_rows() < chk.required_rows() {
                chk.append_int64(0, self.sent as i64);
                self.sent += 1;
            }
            Ok(())
        }
        async fn close(&mut self) -> Result<(), Error> {
            self.closed.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    /// How long a test waits for the last owner of a projection's memory to go. The signal is
    /// deterministic; the bound only keeps a broken executor from hanging the test run.
    const LAST_OWNER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

    /// Waits until the final zero-and-detach has run and its last owner is gone (a closed
    /// receiver: the executor went before any `Open` made the guard, so no task exists).
    pub(crate) async fn wait_last_owner_gone(gone: tokio::sync::oneshot::Receiver<()>) {
        let _ = tokio::time::timeout(LAST_OWNER_TIMEOUT, gone)
            .await
            .expect("the last owner of the projection's memory never went");
    }

    async fn poll_until_suspension<F: Future + Unpin>(
        mut fut: F,
        max_polls: usize,
    ) -> Option<F::Output> {
        let mut suspensions = 0usize;
        std::future::poll_fn(
            |cx: &mut Context<'_>| match std::pin::Pin::new(&mut fut).poll(cx) {
                Poll::Ready(out) => Poll::Ready(Some(out)),
                Poll::Pending => {
                    suspensions += 1;
                    if suspensions >= max_polls {
                        Poll::Ready(None)
                    } else {
                        Poll::Pending
                    }
                }
            },
        )
        .await
    }

    /// Drop-at-every-`.await` safety net for `ProjectionExec`: dropping a parallel projection
    /// at any suspension point aborts fetcher/workers, cleans up child resources without leaking,
    /// zeroes `stmt_tracker`, and preserves an in-flight `SqlKiller` signal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn parallel_projection_drop_at_every_await_zeroes_memory_and_preserves_killer() {
        let col = Arc::new(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        });
        let schema = new_schema(vec![Arc::clone(&col)]);
        let mut vars = SessionVars::new(Box::new(NoGlobals));
        vars.init_chunk_size = 32;
        vars.max_chunk_size = 32;

        let mut completed = false;
        for max_polls in 1..=256 {
            let killer = SqlKiller::new();
            let sess_tracker = new_tracker(LabelForSQLText, -1);
            let stmt_tracker = new_tracker(LabelForSQLText, -1);
            stmt_tracker.attach_to(&sess_tracker).unwrap();
            let mut stmt = new_stmt_ctx();
            stmt.mem_tracker = Some(Arc::clone(&stmt_tracker));
            let cancel = tidb_runtime::cancel::KillCancel::new(killer.signal_handle());
            let ctx = ExecCtx::with_killer(Arc::new(stmt), Arc::clone(&killer), cancel);

            let alive = Arc::new(());
            let child_closed = Arc::new(AtomicBool::new(false));
            let child = Box::new(YieldingSource {
                base: new_base_executor_v2(&vars, &killer, Some(schema.clone()), 1, Vec::new()),
                total: 1024,
                sent: 0,
                _alive: Arc::clone(&alive),
                yield_on_next: true,
                closed: Arc::clone(&child_closed),
            });

            let suite = new_evaluator_suite(&[Expr::Column((*col).clone()).into_ref()], true);
            let proj_ctx = ProjectionExecutorContext {
                stmt_mem_tracker: Some(Arc::clone(&stmt_tracker)),
                stmt_runtime_stats_coll: None,
                eval_ctx: tidb_sessionctx::exprstatic::new_expr_context(Vec::new()).get_eval_ctx(),
                enable_vectorized_expression: true,
                restricted_sql_executor: None,
                prefetched_sql_digests: None,
            };
            let mut exe = ProjectionExec::new(
                proj_ctx,
                new_base_executor_v2(&vars, &killer, Some(schema.clone()), 2, vec![child]),
                4,
                suite,
                false,
            );

            let gone = exe.last_owner_gone();
            let killer_ref = Arc::clone(&killer);
            let ctx_ref = ctx.clone();
            let fut = Box::pin(async move {
                exe.open(&ctx_ref).await?;
                let mut chk = new_first_chunk(&exe);
                let mut rows = 0usize;
                loop {
                    if rows > 0 {
                        killer_ref.send_kill_signal(QueryInterrupted);
                    }
                    exe.next(&ctx_ref, &mut chk).await?;
                    if chk.num_rows() == 0 {
                        break;
                    }
                    rows += chk.num_rows();
                }
                exe.close().await
            });

            let finished = poll_until_suspension(fut, max_polls).await;
            // The executor is gone; wait until the last of its tasks is too (its future
            // dropped) and the final zero-and-detach has run.
            wait_last_owner_gone(gone).await;
            assert_eq!(
                Arc::strong_count(&alive),
                1,
                "projection worker/fetcher leaked child at max_polls={max_polls}"
            );
            assert_eq!(
                stmt_tracker.bytes_consumed(),
                0,
                "projection memory leaked at max_polls={max_polls}"
            );
            if max_polls > 2 && killer.get_kill_signal() != 0 {
                assert_eq!(killer.get_kill_signal(), QueryInterrupted);
            }
            if let Some(res) = finished {
                assert!(
                    res.is_ok()
                        || tidb_base::dbterror::exeerrors::ErrQueryInterrupted
                            .equal(res.as_ref().unwrap_err())
                );
                completed = true;
                break;
            }
        }
        assert!(
            completed,
            "expected projection future to finish within 256 suspensions"
        );
    }
}
