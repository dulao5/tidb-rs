//! go-file: pkg/executor/join/index_lookup_join.go
//!
//! `IndexLookUpJoin`, the worker shell of the index lookup join (CLAUDE.md rule 14; spec
//! `specs/D12.7-index-join-exec/spec.md` §4.2–§4.6). It keeps Go's goroutines and channels:
//! one outer worker, `IndexLookupJoinConcurrency` inner workers, and the main thread
//! (`Next`); the computation is the core of `index_lookup_join_core.rs`.
//!
//! Mapping (spec §4.4):
//! - goroutines are tasks counted in a `WaitGroup` (Go's `WorkerWg`); `Close` awaits them,
//!   `Drop` aborts them. The outer worker and the first inner worker run inside `Next` until
//!   there is a large task or work for a second inner worker, or `Next` returns a full chunk; then
//!   they move to the statement's `ExecPool` (N3 §3.1 item 3). Go starts all inner workers at once; here the
//!   outer worker starts one when a task finds the started ones busy.
//! - A `lookUpJoinTask` moves from the outer worker (with a `oneshot` sender, Go's `doneCh`)
//!   to an inner worker over `innerCh`, and then to the main thread through the `oneshot`;
//!   `resultCh` carries the `oneshot` receivers in the outer order.
//! - The workers' context (`cancelFunc`) is a `FinishCh` that `Close` closes.
//! - The outer child moves into the outer worker's task and comes back through a `oneshot`;
//!   `Close` puts it back before closing it.
//! - Dropping the executor without `Close` aborts the tasks (N3 §3.5). The executor and every
//!   task hold a share of the final zero-and-detach of the tracker (`FinalDetach`, glue): the
//!   last of them to go runs it, when no task can still record.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use futures::future::BoxFuture;
use tidb_base::Error;
use tidb_base::terror;
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::list::new_list as chunk_new_list;
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_expression::Constant;
use tidb_expression::expression::EvalState;
use tidb_memory::tracker::{
    LabelForBuildSideResult, LabelForIndexJoinInnerWorker, Tracker, new_tracker,
};
use tidb_planner::core::index_join_path::ColWithCmpFuncManager;
use tidb_runtime::WaitGroup;
use tidb_runtime::home_tasks::HomeTasks;
use tidb_sessionctx::ranger::Range;
use tidb_types::datum::{Datum, estimated_mem_usage};
use tokio::sync::{mpsc, oneshot, watch};

use super::index_lookup_join_core::{
    IndexJoinLookUpContent, IndexLookUpJoinCore, IndexLookUpJoinRuntimeStats, InnerCtx,
    InnerWorkerCore, LookUpJoinTask, OuterCtx, OuterFilterCtx, finish_outer_task, new_list,
    task_has_rows_left,
};
use crate::exec::ExecCtx;
use crate::final_detach::{FinalDetach, Owned, OwnedTask, hand_back};
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};
use crate::lazy_workers::{LazyWorkers, TasksInHand};
use crate::sortexec::sort_util::{FinishCh, get_recover_error, new_finish_ch};

/// IndexJoinExecutorBuilder is the interface used by index lookup join to build the executor, this interface
/// is added to avoid cycle import
///
/// The method returns a boxed future (`M-IFACE`, `M-GOCTX`); it also takes the execution
/// context (to open the executor it builds) and the evaluation state of
/// `ColWithCmpFuncManager.BuildRangesByRow` (N4 §3.4). `index_ranges` is the inner worker's
/// copy, which Go's builder overwrites in place.
pub trait IndexJoinExecutorBuilder: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    // glue: Go interface method IndexJoinExecutorBuilder.BuildExecutorForIndexJoin
    fn build_executor_for_index_join<'a>(
        &'a self,
        ctx: &'a ExecCtx,
        lookup_contents: &'a [IndexJoinLookUpContent<'a>],
        index_ranges: &'a mut [Range],
        key_off2_idx_off: &'a [isize],
        cwc: Option<&'a mut ColWithCmpFuncManager>,
        st: &'a EvalState,
        can_reorder_handles: bool,
        mem_tracker: Option<&'a Arc<Tracker>>,
        interrupt_signal: &'a Arc<AtomicBool>,
    ) -> BoxFuture<'a, Result<Box<dyn Executor>, Error>>;
}

/// What the main thread receives for a task (Go's `doneCh` value with the task).
pub(crate) type TaskResult = Result<Box<LookUpJoinTask>, Error>;
/// The sending end of a task's `doneCh`.
type TaskDone = oneshot::Sender<TaskResult>;
/// An element of `innerCh`: the task and its `doneCh`.
type InnerItem = (Box<LookUpJoinTask>, TaskDone);
/// The shared receiving end of `innerCh` (Go's N inner workers receive from one channel).
type SharedInnerCh = Arc<tokio::sync::Mutex<mpsc::Receiver<InnerItem>>>;

/// The outer child on its way back from the outer worker, with the worker's share of the final
/// detach.
pub(crate) type OuterChildBack = oneshot::Receiver<Owned<Box<dyn Executor>>>;

/// The state `Next` makes when it starts the workers.
struct RunState {
    result_ch: mpsc::Receiver<oneshot::Receiver<TaskResult>>,
    /// `Close` awaits them; dropping them aborts them (N3 §3.5).
    workers: HomeTasks,
    outer_child: OuterChildBack,
}

/// Starts the inner workers for the outer worker, see [`LazyWorkers`].
struct InnerWorkerStarter {
    workers: LazyWorkers,
    /// Made up front like Go's, so that a memory quota error comes at the same time.
    idle: std::vec::IntoIter<InnerWorker>,
    task_ch: SharedInnerCh,
    ctx: ExecCtx,
    cancel: FinishCh,
    share: Option<Arc<FinalDetach>>,
    worker_wg: Arc<WaitGroup>,
}

impl InnerWorkerStarter {
    /// To be called before each task (of `outer_rows` rows) is sent to the inner workers.
    // glue: go e.newInnerWorker(...).run(...) for one worker, when a task needs it (rs-native)
    fn before_send(&mut self, outer_rows: usize) {
        let Self {
            workers,
            idle,
            task_ch,
            ctx,
            cancel,
            share,
            worker_wg,
        } = self;
        workers.before_task_of(outer_rows);
        workers.before_send("index lookup join inner worker", |_, tasks_in_hand| {
            let worker = inner_worker_run(
                idle.next().expect("one worker for each of the limit"),
                Arc::clone(task_ch),
                ctx.clone(),
                cancel.clone(),
                tasks_in_hand,
            );
            hand_back(worker_wg, OwnedTask::new(worker, share.clone()), drop)
        });
    }
}

/// IndexLookUpJoin employs one outer worker and N innerWorkers to execute concurrently.
/// It preserves the order of the outer table and support batch lookup.
///
/// The execution flow is very similar to IndexLookUpReader:
/// 1. outerWorker read N outer rows, build a task and send it to result channel and inner worker channel.
/// 2. The innerWorker receives the task, builds key ranges from outer rows and fetch inner rows, builds inner row hash map.
/// 3. main thread receives the task, waits for inner worker finish handling the task.
/// 4. main thread join each outer row by look up the inner rows hash map in the task.
///
/// The session values the workers read are taken by the builder (N2): `concurrency`,
/// `max_batch_size`, the chunk sizes and the outer filter's context.
pub struct IndexLookUpJoin {
    pub base: BaseExecutor,

    pub outer_ctx: Arc<OuterCtx>,
    pub inner_ctx: Arc<InnerCtx>,
    /// `InnerCtx.ReaderBuilder`.
    pub reader_builder: Arc<dyn IndexJoinExecutorBuilder>,

    pub join_result: Chunk,
    pub core: IndexLookUpJoinCore,
    pub is_outer_join: bool,

    /// `IndexRanges.Range()`.
    pub index_ranges: Vec<Range>,
    pub key_off2_idx_off: Arc<[isize]>,
    /// LastColHelper store the information for last col if there's complicated filter like col > x_col and col < x_col + 100.
    pub last_col_helper: Option<Arc<ColWithCmpFuncManager>>,

    /// `IndexLookupJoinConcurrency()`.
    pub concurrency: usize,
    /// `IndexJoinBatchSize`.
    pub max_batch_size: usize,
    /// `InitChunkSize` / `MaxChunkSize` of the session (the inner result lists).
    pub init_chunk_size: usize,
    pub max_chunk_size: usize,
    pub outer_filter_ctx: OuterFilterCtx,

    pub finished: Arc<AtomicBool>,
    pub(crate) required_rows: Arc<AtomicI64>,
    pub(crate) mem_tracker: Option<Arc<Tracker>>,
    pub(crate) stats: Option<Arc<IndexLookUpJoinRuntimeStats>>,
    pub(crate) stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
    prepared: bool,
    task: Option<Box<LookUpJoinTask>>,
    cancel: Option<watch::Sender<bool>>,
    run: Option<RunState>,
    pub(crate) worker_wg: Arc<WaitGroup>,
    /// Tests: the sender handed to the next [`FinalDetach`], which sends once it has run and
    /// is gone (see [`IndexLookUpJoin::last_owner_gone`]).
    #[cfg(test)]
    last_owner_gone_tx: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    /// The executor's share of the final zero-and-detach of `mem_tracker` (made by `Open`
    /// with the tracker; every task holds a share too). It must stay the **last field**:
    /// fields are dropped in declaration order, so the executor's share goes only after
    /// everything else it owns.
    final_detach: Option<Arc<FinalDetach>>,
}

/// The fields of `IndexLookUpJoin` the builder fills (Go's struct literal in
/// `buildIndexLookUpJoin`).
pub struct IndexLookUpJoinParts {
    pub base: BaseExecutor,
    pub outer_ctx: OuterCtx,
    pub inner_ctx: InnerCtx,
    pub reader_builder: Arc<dyn IndexJoinExecutorBuilder>,
    pub joiner: Box<dyn super::joiner::Joiner>,
    pub is_outer_join: bool,
    pub index_ranges: Vec<Range>,
    pub key_off2_idx_off: Vec<isize>,
    pub last_col_helper: Option<Arc<ColWithCmpFuncManager>>,
    pub concurrency: usize,
    pub max_batch_size: usize,
    pub init_chunk_size: usize,
    pub max_chunk_size: usize,
    pub outer_filter_ctx: OuterFilterCtx,
}

/// The executor from the builder's fields.
// glue: Go struct literal join.IndexLookUpJoin{...} (buildIndexLookUpJoin)
pub fn new_index_look_up_join(p: IndexLookUpJoinParts) -> IndexLookUpJoin {
    // e.JoinResult = exec.TryNewCacheChunk(e): the executor's allocator's chunk.
    let join_result = p.base.base.alloc.new_chunk();
    IndexLookUpJoin {
        base: p.base,
        outer_ctx: Arc::new(p.outer_ctx),
        inner_ctx: Arc::new(p.inner_ctx),
        reader_builder: p.reader_builder,
        join_result,
        core: IndexLookUpJoinCore::new(p.joiner),
        is_outer_join: p.is_outer_join,
        index_ranges: p.index_ranges,
        key_off2_idx_off: Arc::from(p.key_off2_idx_off),
        last_col_helper: p.last_col_helper,
        concurrency: p.concurrency,
        max_batch_size: p.max_batch_size,
        init_chunk_size: p.init_chunk_size,
        max_chunk_size: p.max_chunk_size,
        outer_filter_ctx: p.outer_filter_ctx,
        finished: Arc::new(AtomicBool::new(false)),
        required_rows: Arc::new(AtomicI64::new(0)),
        mem_tracker: None,
        stats: None,
        stmt_runtime_stats_coll: None,
        prepared: false,
        task: None,
        cancel: None,
        run: None,
        worker_wg: Arc::new(WaitGroup::new()),
        #[cfg(test)]
        last_owner_gone_tx: parking_lot::Mutex::new(None),
        final_detach: None,
    }
}

/// The outer worker's state without its channels (`outerWorker`; index hash join's outer
/// worker embeds it with other channels).
pub(crate) struct OuterWorker {
    pub(crate) outer_ctx: Arc<OuterCtx>,
    pub(crate) filter_ctx: OuterFilterCtx,
    pub(crate) executor: Box<dyn Executor>,
    pub(crate) max_batch_size: usize,
    pub(crate) batch_size: usize,
    pub(crate) parent_mem_tracker: Arc<Tracker>,
    /// `ow.lookup.IsOuterJoin` / `ow.lookup.requiredRows`.
    pub(crate) is_outer_join: bool,
    pub(crate) required_rows: Arc<AtomicI64>,
}

impl IndexLookUpJoin {
    /// The executor's tracker (made by `Open`).
    // glue: e.memTracker after Open
    pub(crate) fn tracker(&self) -> Result<&Arc<Tracker>, Error> {
        self.mem_tracker
            .as_ref()
            .ok_or_else(|| Error::plain("internal error: IndexLookUpJoin.Next before Open"))
    }

    // go: IndexLookUpJoin.startWorkers L2 (HomeTasks, each with a share of the final detach; the inner workers are made here and started by the outer worker; the workers' context is a FinishCh [M-GO, M-CH, M-GOCTX])
    fn start_workers(&mut self, ctx: &ExecCtx, init_batch_size: usize) -> Result<(), Error> {
        if ctx.pool.is_none() && tokio::runtime::Handle::try_current().is_err() {
            return Err(Error::plain(
                "the index lookup join needs a tokio runtime to run its tasks",
            ));
        }
        let concurrency = self.concurrency;
        if let Some(stats) = &self.stats {
            stats
                .concurrency
                .store(concurrency as isize, Ordering::SeqCst);
        }
        let (result_tx, result_rx) = mpsc::channel(concurrency.max(1));
        let (cancel_tx, cancel) = new_finish_ch();
        self.cancel = Some(cancel_tx);
        let (inner_tx, inner_rx) = mpsc::channel::<InnerItem>(concurrency.max(1));
        let inner_rx: SharedInnerCh = Arc::new(tokio::sync::Mutex::new(inner_rx));
        // Go's newInnerWorker panics here on the memory quota, with its outer worker already started.
        // Here nothing has started yet, so there is nothing to cancel.
        let inner_workers = (0..concurrency.max(1))
            .map(|_| self.new_inner_worker(ctx))
            .collect::<Result<Vec<_>, _>>()?;

        let ow = self.new_outer_worker(init_batch_size)?;
        let share = self.final_detach.clone();
        let workers = HomeTasks::new(ctx.pool.clone());
        let inner_starter = InnerWorkerStarter {
            workers: LazyWorkers::new(inner_workers.len(), workers.starter()),
            idle: inner_workers.into_iter(),
            task_ch: inner_rx,
            ctx: ctx.clone(),
            cancel: cancel.clone(),
            share: share.clone(),
            worker_wg: Arc::clone(&self.worker_wg),
        };
        let (child_tx, outer_child) = oneshot::channel();
        let outer = outer_worker_run(
            ow,
            ctx.clone(),
            result_tx,
            inner_tx,
            inner_starter,
            cancel,
            Arc::clone(&self.finished),
        );
        workers.start(
            "index lookup join outer worker",
            hand_back(&self.worker_wg, OwnedTask::new(outer, share), |child| {
                let _ = child_tx.send(child);
            }),
        );
        self.run = Some(RunState {
            result_ch: result_rx,
            workers,
            outer_child,
        });
        Ok(())
    }

    /// The outer worker over the outer child (moved into its task).
    // go: IndexLookUpJoin.newOuterWorker L2 (the channels are the run's arguments; the child moves into the worker [M-GO])
    pub(crate) fn new_outer_worker(
        &mut self,
        init_batch_size: usize,
    ) -> Result<OuterWorker, Error> {
        let max_batch_size = self.max_batch_size;
        let batch_size = init_batch_size.min(max_batch_size);
        let mut children = self.base.base.meta.take_all_children();
        if children.len() != 1 {
            self.base.base.meta.set_all_children(children);
            return Err(Error::plain(
                "internal error: an index lookup join has one child",
            ));
        }
        let executor = children.pop().expect("one child");
        Ok(OuterWorker {
            outer_ctx: Arc::clone(&self.outer_ctx),
            filter_ctx: self.outer_filter_ctx.clone(),
            executor,
            batch_size,
            max_batch_size,
            parent_mem_tracker: Arc::clone(self.tracker()?),
            is_outer_join: self.is_outer_join,
            required_rows: Arc::clone(&self.required_rows),
        })
    }

    // go: IndexLookUpJoin.newInnerWorker L2 (the statement tracker from ExecCtx; failpoint inlNewInnerPanic not ported [M-MEM])
    pub(crate) fn new_inner_worker(&self, ctx: &ExecCtx) -> Result<InnerWorker, Error> {
        // Since multiple inner workers run concurrently, we should copy join's IndexRanges for every worker to avoid data race.
        let copied_ranges: Vec<Range> = self.index_ranges.to_vec();

        let mem_tracker = new_tracker(LabelForIndexJoinInnerWorker, -1);
        mem_tracker.attach_to(self.tracker()?)?;
        if let Some(first) = copied_ranges.first() {
            // We should not consume this memory usage in `iw.memTracker`. The
            // memory usage of inner worker will be reset the end of iw.handleTask.
            // While the life cycle of this memory consumption exists throughout the
            // whole active period of inner worker.
            if let Some(stmt_tracker) = &ctx.stmt.mem_tracker {
                stmt_tracker.consume(
                    2 * estimated_mem_usage(&first.low_val, copied_ranges.len() as isize),
                )?;
            }
        }
        let next_col_compare_filters = self.last_col_helper.as_ref().map(|helper| {
            // nextCwf.TmpConstant needs to be reset for every individual
            // inner worker to avoid data race when the inner workers is running
            // concurrently.
            let mut next_cwf = ColWithCmpFuncManager::clone(helper);
            let ret_type = next_cwf
                .target_col
                .as_ref()
                .map(|c| (*c.ret_type).clone())
                .unwrap_or_default();
            next_cwf.tmp_constant = (0..helper.tmp_constant.len())
                .map(|_| Arc::new(Constant::new(Datum::default(), ret_type.clone())))
                .collect();
            next_cwf
        });
        Ok(InnerWorker {
            core: InnerWorkerCore {
                inner_ctx: Arc::clone(&self.inner_ctx),
                outer_ctx: Arc::clone(&self.outer_ctx),
                index_ranges: copied_ranges,
                next_col_compare_filters,
                key_off2_idx_off: Arc::clone(&self.key_off2_idx_off),
                max_fetch_size: 0,
                stats: self.stats.clone(),
                mem_tracker,
                stmt: Arc::clone(&ctx.stmt),
                eval_state: ctx.eval_state.clone(),
            },
            reader_builder: Arc::clone(&self.reader_builder),
            finished: Arc::clone(&self.finished),
            init_chunk_size: self.init_chunk_size,
            max_chunk_size: self.max_chunk_size,
        })
    }

    /// The current task, or the next one once the inner worker has handled it; `false` when
    /// there are no more tasks. Go's `select` on the session context's `Done` is the drop of
    /// the `Next` future here (`M-GOCTX`).
    // go: IndexLookUpJoin.getFinishedTask L2 (the task arrives with its doneCh value; ctx.Done is the future's drop [M-CH, M-GOCTX])
    async fn get_finished_task(&mut self) -> Result<bool, Error> {
        if let Some(task) = &self.task
            && task_has_rows_left(task)
        {
            return Ok(true);
        }

        // The previous task has been processed, so release the occupied memory
        if let Some(task) = self.task.take() {
            task.mem_tracker.detach()?;
        }
        let run = self.run.as_mut().expect("startWorkers made the run state");
        let Some(done_ch) = run.workers.run(run.result_ch.recv()).await else {
            return Ok(false);
        };

        let task = match run.workers.run(done_ch).await {
            Ok(Ok(task)) => task,
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                return Err(Error::plain(
                    "internal error: an index lookup join task ended without its result",
                ));
            }
        };

        self.task = Some(task);
        Ok(true)
    }

    /// Awaits the tasks and puts the outer child back. An outer worker that did not complete
    /// (the runtime shut down) is an error, returned after the other steps of `Close`. The
    /// executor keeps its own share of the final detach while it takes the child back.
    // glue: N3 3.5 (Close joins the tasks; WorkerWg.Wait)
    pub(crate) async fn join_workers(
        &mut self,
        workers: HomeTasks,
        outer_child: OuterChildBack,
    ) -> Result<(), Error> {
        workers.join().await;
        let child = outer_child
            .await
            .map_err(|_| Error::plain("a task of the index join did not complete"))?;
        self.base
            .base
            .meta
            .set_all_children(vec![child.into_value()]);
        Ok(())
    }
}

/// `ctx.Err()` of a cancelled worker context.
// glue: context.Canceled (M-GOCTX)
pub(crate) fn context_canceled() -> Error {
    tidb_base::errors::new("context canceled")
}

/// A yield point between two synchronous phases of an inner task (spec §4.2): building the
/// lookup contents, building the inner reader, building the lookup map or the hash table.
/// It yields only when the current poll has used up its time slice (N3 §3.1 item 5), so one
/// task no longer holds a runtime thread for all its synchronous phases in one poll (#792).
/// It runs no KILL or memory check: where Go checks them is unchanged. Go needs nothing
/// here, its scheduler preempts a long-running goroutine.
// glue: N3 §3.1 item 5 time-sliced yield (the checkpoint without a hook)
pub(crate) async fn yield_between_phases() {
    let Ok(()) = tidb_runtime::checkpoint(&()).await;
}

/// `pushToChan`: sends `item` unless the workers' context is cancelled first (or the
/// receiver is gone: the executor was dropped). Returns whether the worker should stop.
// go: outerWorker.pushToChan L2 (generic over the channel's element; a closed receiver also stops the worker [M-CH])
pub(crate) async fn push_to_chan<T>(cancel: &mut FinishCh, item: T, dst: &mpsc::Sender<T>) -> bool {
    tokio::select! {
        _ = cancel.closed() => true,
        r = dst.send(item) => r.is_err(),
    }
}

/// The outer worker's goroutine: builds tasks and sends each to an inner worker and to the
/// main thread, until the outer rows end, an error, or the cancel. Returns the outer child.
// go: outerWorker.run L2 (the recover handler after catch_unwind_future; closing the channels is the drop of the senders; no trace region; failpoints not ported [M-PANIC, M-CH])
async fn outer_worker_run(
    mut ow: OuterWorker,
    ctx: ExecCtx,
    result_ch: mpsc::Sender<oneshot::Receiver<TaskResult>>,
    inner_ch: mpsc::Sender<InnerItem>,
    mut inner_workers: InnerWorkerStarter,
    mut cancel: FinishCh,
    finished: Arc<AtomicBool>,
) -> Box<dyn Executor> {
    let ret = tidb_base::panic_guard::catch_unwind_future(outer_worker_loop(
        &mut ow,
        &ctx,
        &result_ch,
        &inner_ch,
        &mut inner_workers,
        &mut cancel,
    ))
    .await;
    if let Err((r, bt)) = ret {
        finished.store(true, Ordering::SeqCst);
        tidb_base::log_warn!("outerWorker panicked",
            "recover" => tidb_base::panic_guard::panic_payload_log_value(r.as_ref()),
            "stack" => bt.as_deref().unwrap_or(""));
        let (done_tx, done_rx) = oneshot::channel();
        let _ = done_tx.send(Err(get_recover_error(r)));
        push_to_chan(&mut cancel, done_rx, &result_ch).await;
    }
    // close(ow.resultCh); close(ow.innerCh)
    drop(result_ch);
    drop(inner_ch);
    ow.executor
}

/// The loop of `outerWorker.run` under its recover handler.
// glue: the body of outerWorker.run under its deferred recover (M-PANIC)
async fn outer_worker_loop(
    ow: &mut OuterWorker,
    ctx: &ExecCtx,
    result_ch: &mpsc::Sender<oneshot::Receiver<TaskResult>>,
    inner_ch: &mpsc::Sender<InnerItem>,
    inner_workers: &mut InnerWorkerStarter,
    cancel: &mut FinishCh,
) {
    loop {
        let task = match ow.build_task(ctx).await {
            Ok(task) => task,
            Err(err) => {
                let (done_tx, done_rx) = oneshot::channel();
                let _ = done_tx.send(Err(err));
                push_to_chan(cancel, done_rx, result_ch).await;
                return;
            }
        };
        let Some(task) = task else {
            return;
        };

        let (done_tx, done_rx) = oneshot::channel();
        inner_workers.before_send(task.outer_result.len());
        if push_to_chan(cancel, (task, done_tx), inner_ch).await {
            return;
        }

        if push_to_chan(cancel, done_rx, result_ch).await {
            return;
        }
    }
}

impl OuterWorker {
    /// buildTask builds a lookUpJoinTask and read Outer rows.
    /// When err is not nil, task must not be nil to send the error to the main thread via task.
    ///
    /// The error is returned alone: the caller sends it through a new `doneCh` (the task's
    /// rows are not needed with it).
    // go: outerWorker.buildTask L2 (the read loop; the filter and the key chunks are the core's finish_outer_task; the error is sent without the task [M-CH]; failpoint not ported)
    pub(crate) async fn build_task(
        &mut self,
        ctx: &ExecCtx,
    ) -> Result<Option<Box<LookUpJoinTask>>, Error> {
        let mut task = Box::new(LookUpJoinTask {
            outer_result: new_list(self.executor.as_ref()),
            outer_match: None,
            inner_result: None,
            encoded_lookup_keys: Vec::new(),
            lookup_map: tidb_base::mvmap::new_mv_map(),
            matched_inners: Vec::new(),
            inner_exec: None,
            cursor: Default::default(),
            has_match: false,
            has_null: false,
            mem_tracker: new_tracker(-1, -1),
        });
        task.outer_result
            .get_mem_tracker()
            .attach_to(&task.mem_tracker)?;
        task.mem_tracker.attach_to(&self.parent_mem_tracker)?;

        self.increase_batch_size();
        let mut required_rows = self.batch_size;
        if self.is_outer_join {
            // If it is outerJoin, push the requiredRows down.
            // Note: buildTask is triggered when `Open` is called, but
            // ow.lookup.requiredRows is set when `Next` is called. Thus we check
            // whether it's 0 here.
            let parent_required = self.required_rows.load(Ordering::SeqCst);
            if parent_required != 0 {
                required_rows = parent_required as usize;
            }
        }
        let mut next_chunk_cap = self.executor.init_cap();
        let max_chunk_size = self.executor.max_chunk_size();
        if next_chunk_cap <= 0 {
            next_chunk_cap = chunk::InitialCapacity as isize;
        }
        let mut remaining_rows = required_rows as isize - task.outer_result.len() as isize;
        while remaining_rows > 0 {
            let fetch_required_rows = remaining_rows.min(max_chunk_size);
            let chk_cap = next_chunk_cap.min(fetch_required_rows);
            let mut chk = self.executor.base().alloc.new_chunk_with_capacity(
                &self.outer_ctx.row_types,
                chk_cap,
                max_chunk_size,
            );
            chk.set_required_rows(fetch_required_rows, max_chunk_size.max(0) as usize);
            exec::next(ctx, self.executor.as_mut(), &mut chk).await?;
            let rows = chk.num_rows() as isize;
            if rows == 0 {
                break;
            }

            task.outer_result.add(chk)?;
            if rows >= chk_cap && next_chunk_cap < max_chunk_size {
                next_chunk_cap = next_chunk_cap
                    .saturating_mul(2)
                    .max(rows)
                    .min(max_chunk_size);
            }
            remaining_rows = required_rows as isize - task.outer_result.len() as isize;
        }
        if task.outer_result.is_empty() {
            return Ok(None);
        }
        finish_outer_task(
            &mut task,
            &self.outer_ctx,
            &self.filter_ctx,
            self.executor.as_ref(),
            &ctx.eval_state,
        )?;
        Ok(Some(task))
    }

    // go: outerWorker.increaseBatchSize L1
    pub(crate) fn increase_batch_size(&mut self) {
        if self.batch_size < self.max_batch_size {
            self.batch_size *= 2;
        }
        if self.batch_size > self.max_batch_size {
            self.batch_size = self.max_batch_size;
        }
    }
}

/// The inner worker: the core and what it needs from the executor.
pub(crate) struct InnerWorker {
    pub(crate) core: InnerWorkerCore,
    pub(crate) reader_builder: Arc<dyn IndexJoinExecutorBuilder>,
    /// `iw.lookup.Finished`: the interrupt signal of the kv range building.
    pub(crate) finished: Arc<AtomicBool>,
    pub(crate) init_chunk_size: usize,
    pub(crate) max_chunk_size: usize,
}

/// Zeroes the inner worker's tracker when `handleTask` returns (Go's deferred
/// `iw.memTracker.Consume(-iw.memTracker.BytesConsumed())`).
// glue: M-DEFER guard
pub(crate) struct ReleaseWorkerMemory<'a>(pub(crate) &'a Arc<Tracker>);

impl Drop for ReleaseWorkerMemory<'_> {
    // glue: M-DEFER
    fn drop(&mut self) {
        // Releasing memory never runs an action.
        let _ = self.0.consume(-self.0.bytes_consumed());
    }
}

/// The inner worker's goroutine.
// go: innerWorker.run L2 (the recover handler after catch_unwind_future sends the panic's error through the current task's doneCh; no trace region [M-PANIC, M-CH])
async fn inner_worker_run(
    mut iw: InnerWorker,
    task_ch: SharedInnerCh,
    ctx: ExecCtx,
    cancel: FinishCh,
    tasks_in_hand: TasksInHand,
) {
    let mut current: Option<TaskDone> = None;
    let ret = tidb_base::panic_guard::catch_unwind_future(inner_worker_loop(
        &mut iw,
        &task_ch,
        &ctx,
        &cancel,
        &tasks_in_hand,
        &mut current,
    ))
    .await;
    if let Err((r, bt)) = ret {
        iw.finished.store(true, Ordering::SeqCst);
        tidb_base::log_warn!("innerWorker panicked",
            "recover" => tidb_base::panic_guard::panic_payload_log_value(r.as_ref()),
            "stack" => bt.as_deref().unwrap_or(""));
        let err = get_recover_error(r);
        // "task != nil" is guaranteed when panic happened.
        if let Some(done) = current.take() {
            let _ = done.send(Err(err));
        }
    }
}

/// The loop of `innerWorker.run` under its recover handler. `current` holds the `doneCh`
/// of the task being handled, for the recover handler.
// glue: the body of innerWorker.run under its deferred recover (M-PANIC)
async fn inner_worker_loop(
    iw: &mut InnerWorker,
    task_ch: &SharedInnerCh,
    ctx: &ExecCtx,
    cancel: &FinishCh,
    tasks_in_hand: &TasksInHand,
    current: &mut Option<TaskDone>,
) {
    let mut cancel_wait = cancel.clone();
    loop {
        let item = {
            let task_ch = Arc::clone(task_ch);
            let mut task_ch = tokio::select! {
                _ = cancel_wait.closed() => return,
                g = task_ch.lock_owned() => g,
            };
            tokio::select! {
                _ = cancel_wait.closed() => return,
                item = task_ch.recv() => item,
            }
        };
        let Some((mut task, done)) = item else {
            return;
        };
        *current = Some(done);

        let err = iw.handle_task(ctx, cancel, &mut task).await;
        let done = current.take().expect("set above");
        tasks_in_hand.finish_one();
        let _ = done.send(match err {
            Ok(()) => Ok(task),
            Err(err) => Err(err),
        });
    }
}

impl InnerWorker {
    // go: innerWorker.handleTask L2 (the deferred statistics and the tracker reset are guards [M-DEFER])
    pub(crate) async fn handle_task(
        &mut self,
        ctx: &ExecCtx,
        cancel: &FinishCh,
        task: &mut LookUpJoinTask,
    ) -> Result<(), Error> {
        let start = self.core.stats.as_ref().map(|_| Instant::now());
        let tracker = Arc::clone(&self.core.mem_tracker);
        let ret = {
            let _release = ReleaseWorkerMemory(&tracker);
            self.handle_task_body(ctx, cancel, task).await
        };
        if let (Some(stats), Some(start)) = (&self.core.stats, start) {
            stats
                .inner_worker
                .total_time
                .fetch_add(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
        }
        ret
    }

    /// The body of `handleTask` under its deferred functions. A yield point
    /// ([`yield_between_phases`]) comes before each synchronous phase: the lookup contents,
    /// the inner reader (the first await of `fetchInnerResults`) and the lookup map.
    // glue: the body of innerWorker.handleTask under its defers (M-DEFER); the yield points between its phases (N3 §3.1 item 5)
    async fn handle_task_body(
        &mut self,
        ctx: &ExecCtx,
        cancel: &FinishCh,
        task: &mut LookUpJoinTask,
    ) -> Result<(), Error> {
        let LookUpJoinTask {
            outer_result,
            outer_match,
            inner_result,
            encoded_lookup_keys,
            lookup_map,
            inner_exec,
            mem_tracker,
            ..
        } = task;
        {
            // The previous task's lookup map and this task's lookup contents in separate
            // polls: a task waiting on the inner channel is received without a suspension.
            yield_between_phases().await;
            let lookup_contents = self.core.construct_lookup_content(
                outer_result,
                outer_match.as_deref(),
                encoded_lookup_keys,
                mem_tracker,
            )?;
            yield_between_phases().await;
            self.fetch_inner_results(
                ctx,
                cancel,
                inner_exec,
                inner_result,
                mem_tracker,
                &lookup_contents,
            )
            .await?;
        }
        let inner_result = inner_result
            .as_ref()
            .expect("fetchInnerResults made the inner result");
        yield_between_phases().await;
        self.core.build_lookup_map(inner_result, lookup_map)?;
        Ok(())
    }

    /// Builds the task's inner executor (the first time) and reads its rows into the task's
    /// inner result. The deferred close of the inner executor runs after the loop (it is
    /// asynchronous): on a panic the executor is dropped with the task instead.
    #[allow(clippy::too_many_arguments)]
    // go: innerWorker.fetchInnerResults L2 (the task's fields are passed apart; ctx.Done is the workers' FinishCh; needClose runs after the loop, see the comment [M-DEFER, M-GOCTX])
    pub(crate) async fn fetch_inner_results<'a>(
        &mut self,
        ctx: &ExecCtx,
        cancel: &FinishCh,
        inner_exec: &mut Option<Box<dyn Executor>>,
        inner_result: &mut Option<tidb_chunk::list::List>,
        task_mem_tracker: &Arc<Tracker>,
        lookup_content: &[IndexJoinLookUpContent<'a>],
    ) -> Result<(), Error> {
        let start = self.core.stats.as_ref().map(|_| Instant::now());
        let ret = self
            .fetch_inner_results_body(
                ctx,
                cancel,
                inner_exec,
                inner_result,
                task_mem_tracker,
                lookup_content,
            )
            .await;
        if let (Some(stats), Some(start)) = (&self.core.stats, start) {
            stats
                .inner_worker
                .fetch
                .fetch_add(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
        }
        ret
    }

    /// The body of `fetchInnerResults` under its deferred statistics.
    // glue: the body of innerWorker.fetchInnerResults under its defers (M-DEFER)
    async fn fetch_inner_results_body<'a>(
        &mut self,
        ctx: &ExecCtx,
        cancel: &FinishCh,
        inner_exec: &mut Option<Box<dyn Executor>>,
        inner_result: &mut Option<tidb_chunk::list::List>,
        task_mem_tracker: &Arc<Tracker>,
        lookup_content: &[IndexJoinLookUpContent<'a>],
    ) -> Result<(), Error> {
        // Fetch for the task first time, need to build the innerExec.
        if inner_exec.is_none() {
            let e = self
                .reader_builder
                .build_executor_for_index_join(
                    ctx,
                    lookup_content,
                    &mut self.core.index_ranges,
                    &self.core.key_off2_idx_off,
                    self.core.next_col_compare_filters.as_mut(),
                    &self.core.eval_state,
                    true,
                    Some(&self.core.mem_tracker),
                    &self.finished,
                )
                .await?;
            let list = chunk_new_list(
                exec::ret_types(e.as_ref())
                    .iter()
                    .map(|f| (**f).clone())
                    .collect(),
                self.init_chunk_size,
                self.max_chunk_size,
            );
            *inner_exec = Some(e);
            list.get_mem_tracker().set_label(LabelForBuildSideResult)?;
            list.get_mem_tracker().attach_to(task_mem_tracker)?;
            *inner_result = Some(list);
        } else if let Some(r) = inner_result {
            r.reset()?;
        }

        // If don't need to use innerExec any more, close it.
        let mut need_close = false;
        let ret = self
            .fetch_loop(ctx, cancel, inner_exec, inner_result, &mut need_close)
            .await;
        if need_close && let Some(mut e) = inner_exec.take() {
            terror::log(exec::close(e.as_mut()).await.err().as_ref());
        }
        ret
    }

    /// The read loop of `fetchInnerResults`.
    // glue: the loop of innerWorker.fetchInnerResults (needClose is set as Go sets it)
    async fn fetch_loop(
        &mut self,
        ctx: &ExecCtx,
        cancel: &FinishCh,
        inner_exec: &mut Option<Box<dyn Executor>>,
        inner_result: &mut Option<tidb_chunk::list::List>,
        need_close: &mut bool,
    ) -> Result<(), Error> {
        let inner_exec = inner_exec.as_mut().expect("built above");
        let inner_result = inner_result.as_mut().expect("made above");
        loop {
            if cancel.is_closed() {
                *need_close = true;
                return Err(context_canceled());
            }

            let mut executor_chk = inner_result.alloc_chunk()?;
            if let Err(err) = exec::next(ctx, inner_exec.as_mut(), &mut executor_chk).await {
                *need_close = true;
                return Err(err);
            }
            if executor_chk.num_rows() == 0 {
                *need_close = true;
                break;
            }
            inner_result.add(executor_chk)?;
            // If maxFetchSize is set, we need to break the loop when the fetched rows reach the max.
            if self.core.max_fetch_size > 0 && inner_result.len() >= self.core.max_fetch_size {
                break;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for IndexLookUpJoin {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*join.IndexLookUpJoin"
    }

    // glue: M-SELF (Go struct embedding)
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }
    // glue: M-SELF (Go struct embedding)
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Open implements the Executor interface.
    ///
    /// Each `Open` makes a new tracker, with a new guard of its final zero-and-detach; a
    /// guard left from an earlier `Open` without `Close` lets its tracker go attached, as
    /// Go's does.
    // go: IndexLookUpJoin.Open L2 (the statement's tracker and statistics from ExecCtx, N2; the guard of the final detach is glue, N3 §3.5)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        {
            let child = self
                .all_children_mut()
                .first_mut()
                .ok_or_else(|| Error::plain("internal error: an index join has one child"))?;
            exec::open(ctx, child.as_mut()).await?;
        }
        let mem_tracker = new_tracker(self.base.base.meta.id(), -1);
        if let Some(stmt_tracker) = &ctx.stmt.mem_tracker {
            mem_tracker.attach_to(stmt_tracker)?;
        }
        self.mem_tracker = Some(mem_tracker);
        if let Some(old) = self.final_detach.take() {
            old.leave_attached();
        }
        self.final_detach = Some(self.new_final_detach());
        self.finished.store(false, Ordering::SeqCst);
        if self.base.base.stats.runtime_stats().is_some() {
            let stats = Arc::new(IndexLookUpJoinRuntimeStats::default());
            self.core.stats = Some(Arc::clone(&stats));
            self.stats = Some(stats);
        }
        self.stmt_runtime_stats_coll = ctx.stmt.runtime_stats_coll.clone();
        self.core.joiner.set_eval_state(ctx.eval_state.clone());
        self.cancel = None;
        Ok(())
    }

    /// Next implements the Executor interface.
    // go: IndexLookUpJoin.Next L2 (each iteration of the loop is the core's join_one_step)
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if !self.prepared {
            self.start_workers(ctx, req.required_rows())?;
            self.prepared = true;
        }
        if self.is_outer_join {
            self.required_rows
                .store(req.required_rows() as i64, Ordering::SeqCst);
        }
        req.reset();
        self.join_result.reset();
        loop {
            if !self.get_finished_task().await? {
                return Ok(());
            }
            let task = self.task.as_mut().expect("get_finished_task set the task");
            self.core.join_one_step(task, req)?;
            if req.is_full() {
                // The workers go on while the caller uses these rows.
                let run = self.run.as_ref().expect("startWorkers made the run state");
                run.workers.send_away();
                return Ok(());
            }
        }
    }

    /// Close implements the Executor interface.
    ///
    /// Go's `WorkerWg.Wait` awaits the tasks; the outer child comes back from its task
    /// before `BaseExecutor.Close` closes it. Go's `e.memTracker = nil` leaves the tracker
    /// attached to the statement's: the tasks are joined, so the guard of its final detach
    /// is let go without running.
    // go: IndexLookUpJoin.Close L2 (the tasks are awaited and the outer child taken back; the guard of the final detach is let go without running; the deferred RegisterStats runs at the end [M-WG, M-DEFER])
    async fn close(&mut self) -> Result<(), Error> {
        if let Some(cancel) = &self.cancel {
            cancel.send_replace(true);
        }
        let mut joined = Ok(());
        if let Some(run) = self.run.take() {
            joined = self.join_workers(run.workers, run.outer_child).await;
        }
        self.worker_wg.wait().await;
        self.mem_tracker = None;
        if let Some(guard) = self.final_detach.take() {
            guard.leave_attached();
        }
        self.task = None;
        self.core.reset_iter();
        self.finished.store(false, Ordering::SeqCst);
        self.prepared = false;
        let closed = self.base.base.close().await;
        if let Some(stats) = &self.stats
            && let Some(coll) = &self.stmt_runtime_stats_coll
        {
            coll.register_stats(self.base.base.meta.id() as i64, Box::new(stats.snapshot()));
        }
        joined.and(closed)
    }
}

impl IndexLookUpJoin {
    /// The guard of the final zero-and-detach of the executor's tracker.
    // glue: constructor of the executor's FinalDetach (M-DEFER, A1)
    fn new_final_detach(&self) -> Arc<FinalDetach> {
        let final_detach =
            FinalDetach::new(self.mem_tracker.iter().map(Arc::clone).collect(), None);
        #[cfg(test)]
        let final_detach = final_detach.notifying(self.last_owner_gone_tx.lock().take());
        Arc::new(final_detach)
    }
}

/// Aborts the tasks when the executor is dropped without `Close` (a statement future
/// cancelled mid-`.await`). `abort()` does not wait for a task to end (one in the middle of a
/// poll on another thread runs on until its next `.await`, and an aborted task's future is
/// dropped later on the runtime), so the tracker is not zeroed and detached here: the
/// executor's share of the [`FinalDetach`] (its last field) goes after the rest of its
/// fields, and the last of the executor and its tasks to go runs it (the `SqlKiller` signal
/// is preserved). Go has no such path (a goroutine is never dropped).
impl Drop for IndexLookUpJoin {
    // glue: N3 §3.1/§3.5 & A1 (drop-safety guard; the tracker detach is left to the last owner)
    fn drop(&mut self) {
        if let Some(cancel) = &self.cancel {
            cancel.send_replace(true);
        }
        self.finished.store(true, Ordering::SeqCst);
        self.run = None;
        self.task = None;
        // A tracker never lacks its guard here: `Open` makes both with nothing in between
        // that can fail, `Close` clears both, and the index hash join takes the tracker of
        // its embedded lookup into its own guard before the lookup is dropped.
        debug_assert!(
            self.final_detach.is_some() || self.mem_tracker.is_none(),
            "an index lookup join tracker without the guard of its final detach"
        );
    }
}

#[cfg(test)]
impl IndexLookUpJoin {
    /// The tasks that have not ended (0 after `Close`).
    // glue: test accessor
    pub(crate) fn pending_tasks_for_test(&self) -> usize {
        self.worker_wg.count() as usize
    }

    /// What the first `Next` does before it waits, with the workers on the pool: where they are
    /// when there is work for several of them.
    // glue: test accessor
    pub(crate) fn start_workers_away_for_test(&mut self, ctx: &ExecCtx, rows: usize) {
        self.start_workers(ctx, rows).unwrap();
        self.prepared = true;
        self.run.as_ref().unwrap().workers.send_away();
    }

    /// The executor's memory tracker.
    // glue: test accessor
    pub(crate) fn mem_tracker_for_test(&self) -> Option<&Arc<Tracker>> {
        self.mem_tracker.as_ref()
    }

    /// The shares of the guard of the final zero-and-detach (0 without one): the
    /// executor's, and one for each task that holds it.
    // glue: test accessor
    pub(crate) fn final_detach_shares_for_test(&self) -> usize {
        self.final_detach.as_ref().map_or(0, Arc::strong_count)
    }

    /// A receiver that completes once the final zero-and-detach of the guard the next `Open`
    /// makes has run (or been let go by `Close`) and its last owner (the executor, or the
    /// last task once its future has been dropped) is gone. Call it before that `Open`.
    // glue: test hook of FinalDetach
    pub(crate) fn last_owner_gone(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self.last_owner_gone_tx.lock() = Some(tx);
        rx
    }
}
