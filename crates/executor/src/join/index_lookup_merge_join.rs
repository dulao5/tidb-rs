//! go-file: pkg/executor/join/index_lookup_merge_join.go
//!
//! `IndexLookUpMergeJoin` realizes `IndexLookUpJoin` by merge join: it preserves the order of
//! the outer table and supports batch lookup (block D12.7).
//!
//! Mapping:
//! - Goroutines are tasks on the statement's `ExecPool` (or the current tokio runtime) counted in
//!   a `WaitGroup` (`WorkerWg`); `Close` awaits them and restores the outer child and joiners,
//!   while `Drop` aborts them (N3 §3.5).
//! - Each `lookUpMergeJoinTask` moves from the outer worker to an inner worker via `innerCh`,
//!   while its `results` receiver moves to the main thread via `resultCh` in outer task order.
//!   Task completion errors (`doneErr`) are sent as a terminal `MergeTaskMsg::DoneErr` item on
//!   `results` before closing it, avoiding shared mutable state across tasks.
//! - Multi-chunk `sameKeyInnerRows` keeps referenced chunks in `task.inner_chunks` and indexes
//!   them by `RowPtr`, dropping earlier chunks immediately when advancing to the next key group.
//! - Dropping without `Close` aborts tasks and lets the last [`FinalDetach`] holder zero-and-detach
//!   the executor's memory tracker.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::{TypeEnum, TypeSet};
use tidb_base::terror;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::iterator::{Iterator, new_iterator4_slice};
use tidb_chunk::list::{List, RowPtr, new_list as chunk_new_list};
use tidb_chunk::row::Row;
use tidb_execdetails::execdetails::{
    ConcurrencyInfo, RuntimeStats as _, RuntimeStatsColl, RuntimeStatsWithConcurrencyInfo,
};
use tidb_expression::builtin_compare::CompareFunc;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::column::Column;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::{EvalState, ExprRef};
use tidb_memory::tracker::{LabelForSimpleTask, Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_planner::core::index_join_path::ColWithCmpFuncManager;
use tidb_runtime::WaitGroup;
use tidb_sessionctx::ranger::Range;
use tidb_types::collate::Collator;
use tidb_types::errors::{ErrOverflow, ErrTruncated, ErrWarnDataOutOfRange};
use tokio::sync::{mpsc, watch};
use tokio::task::{AbortHandle, JoinHandle};

use super::hash_join_v1::run_in;
use super::index_lookup_hash_join_core::numResChkHold;
use super::index_lookup_join::{IndexJoinExecutorBuilder, context_canceled};
use super::index_lookup_join_core::{IndexJoinLookUpContent, OuterFilterCtx, compare_row};
use super::joiner::Joiner;
use crate::exec::ExecCtx;
use crate::final_detach::{FinalDetach, Owned, OwnedTask};
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};
use crate::sortexec::sort_util::{FinishCh, get_recover_error, new_finish_ch};

/// OuterMergeCtx is the outer side ctx of merge join.
#[derive(Clone)]
pub struct OuterMergeCtx {
    pub row_types: Vec<FieldType>,
    pub join_keys: Vec<Arc<Column>>,
    pub join_key_exprs: Vec<ExprRef>,
    pub key_cols: Vec<usize>,
    pub filter: Vec<ExprRef>,
    pub need_outer_sort: bool,
    pub compare_funcs: Vec<CompareFunc>,
}

/// InnerMergeCtx is the inner side ctx of merge join.
#[derive(Clone)]
pub struct InnerMergeCtx {
    pub reader_builder: Arc<dyn IndexJoinExecutorBuilder>,
    pub row_types: Vec<FieldType>,
    pub join_keys: Vec<Arc<Column>>,
    pub join_key_exprs: Vec<ExprRef>,
    pub key_cols: Arc<[usize]>,
    /// Original column IDs in the inner table, used by dynamic partition pruning.
    pub key_col_ids: Arc<[i64]>,
    pub key_collators: Vec<&'static dyn Collator>,
    pub compare_funcs: Vec<CompareFunc>,
    pub col_lens: Vec<isize>,
    pub desc: bool,
    pub key_off2_key_off_order_by_idx: Vec<usize>,
}

/// A message sent on a task's `results` channel (`indexMergeJoinResult` or terminal `doneErr`).
enum MergeTaskMsg {
    Chunk(Chunk, mpsc::Sender<Chunk>),
    DoneErr(Error),
}

/// Main-thread handle for one `lookUpMergeJoinTask`: receives chunks / terminal error in order.
struct TaskHandle {
    results: mpsc::Receiver<MergeTaskMsg>,
}

/// Worker-side `lookUpMergeJoinTask`: owns the outer rows and inner merge scan state.
struct LookUpMergeJoinTask {
    outer_result: List,
    outer_match: Option<Vec<Vec<bool>>>,
    outer_order_idx: Vec<RowPtr>,

    /// Active inner chunks; the last entry is the current `innerResult` chunk, and any earlier
    /// entries are retained only while `same_key_ptrs` points into them.
    inner_chunks: Vec<Chunk>,
    /// Current row cursor inside `inner_chunks.last()`.
    inner_row_idx: usize,
    /// `RowPtr`s into `inner_chunks` for all inner rows matching the current key group.
    same_key_ptrs: Vec<RowPtr>,

    results: mpsc::Sender<MergeTaskMsg>,
    mem_tracker: Arc<Tracker>,
}

impl LookUpMergeJoinTask {
    // glue: current innerResult chunk (always the tail of inner_chunks)
    fn cur_inner_chunk(&self) -> Option<&Chunk> {
        self.inner_chunks.last()
    }

    // glue: whether the current innerResult chunk is empty
    fn inner_result_is_empty(&self) -> bool {
        self.cur_inner_chunk().is_none_or(|c| c.num_rows() == 0)
    }

    // glue: current row of innerIter (None if at End)
    fn cur_inner_row(&self) -> Option<Row<'_>> {
        let chk = self.cur_inner_chunk()?;
        if self.inner_row_idx < chk.num_rows() {
            Some(chk.get_row(self.inner_row_idx))
        } else {
            None
        }
    }

    // glue: first row of sameKeyInnerRows
    fn first_same_key_row(&self) -> Option<Row<'_>> {
        let ptr = *self.same_key_ptrs.first()?;
        Some(self.inner_chunks[ptr.chk_idx as usize].get_row(ptr.row_idx as usize))
    }

    // glue: release earlier inner chunks once sameKeyInnerRows is cleared
    fn clear_same_key_rows(&mut self) {
        self.same_key_ptrs.clear();
        if self.inner_chunks.len() > 1 {
            let last = self.inner_chunks.pop().expect("non-empty");
            self.inner_chunks.clear();
            self.inner_chunks.push(last);
        }
    }
}

/// Shared receiving end of `innerCh` (N inner workers receive from one channel).
type SharedInnerCh = Arc<tokio::sync::Mutex<mpsc::Receiver<LookUpMergeJoinTask>>>;

/// The abort handles of an execution's tasks.
type TaskAborts = Arc<parking_lot::Mutex<Vec<AbortHandle>>>;

/// Running tasks of one execution: `Close` awaits them; `Drop` aborts them (N3 §3.5).
#[derive(Default)]
struct MergeJoinTasks {
    outer: Option<JoinHandle<Owned<Box<dyn Executor>>>>,
    inners: Vec<JoinHandle<Owned<Box<dyn Joiner>>>>,
    aborts: TaskAborts,
}

impl Drop for MergeJoinTasks {
    // glue: N3 3.5 (the executor dropped without Close: its tasks are aborted)
    fn drop(&mut self) {
        for h in self.aborts.lock().iter() {
            h.abort();
        }
    }
}

/// Runtime state created when `startWorkers` spawns the outer and inner workers.
struct RunState {
    result_ch: mpsc::Receiver<TaskHandle>,
    /// Keep senders alive until `Close` drops them (Go's `joinChkResourceCh`).
    join_chk_resource_ch: Vec<mpsc::Sender<Chunk>>,
    tasks: MergeJoinTasks,
}

/// Builder-provided fields for [`IndexLookUpMergeJoin`].
pub struct IndexLookUpMergeJoinParts {
    pub base: BaseExecutor,
    pub outer_merge_ctx: OuterMergeCtx,
    pub inner_merge_ctx: InnerMergeCtx,
    pub joiners: Vec<Box<dyn Joiner>>,
    pub is_outer_join: bool,
    pub index_ranges: Vec<Range>,
    pub key_off2_idx_off: Vec<isize>,
    pub last_col_helper: Option<Arc<ColWithCmpFuncManager>>,
    pub concurrency: usize,
    pub max_batch_size: usize,
    pub outer_filter_ctx: OuterFilterCtx,
}

/// IndexLookUpMergeJoin realizes IndexLookUpJoin by merge join.
/// It preserves the order of the outer table and supports batch lookup.
pub struct IndexLookUpMergeJoin {
    pub base: BaseExecutor,

    pub outer_merge_ctx: Arc<OuterMergeCtx>,
    pub inner_merge_ctx: Arc<InnerMergeCtx>,

    pub joiners: Vec<Box<dyn Joiner>>,
    pub is_outer_join: bool,

    pub index_ranges: Vec<Range>,
    pub key_off2_idx_off: Arc<[isize]>,
    pub last_col_helper: Option<Arc<ColWithCmpFuncManager>>,

    pub concurrency: usize,
    pub max_batch_size: usize,
    pub outer_filter_ctx: OuterFilterCtx,

    required_rows: Arc<AtomicI64>,
    mem_tracker: Option<Arc<Tracker>>,
    stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
    prepared: bool,
    task: Option<TaskHandle>,
    cancel_func: Option<Arc<watch::Sender<bool>>>,
    run: Option<RunState>,
    worker_wg: Arc<WaitGroup>,
    /// Executor's share of final zero-and-detach of `mem_tracker`; MUST stay the last field so
    /// it drops after everything else.
    final_detach: Option<Arc<FinalDetach>>,
}

/// Constructs [`IndexLookUpMergeJoin`] from builder parts.
// glue: Go struct literal join.IndexLookUpMergeJoin{...} (buildIndexLookUpMergeJoin)
pub fn new_index_look_up_merge_join(p: IndexLookUpMergeJoinParts) -> IndexLookUpMergeJoin {
    IndexLookUpMergeJoin {
        base: p.base,
        outer_merge_ctx: Arc::new(p.outer_merge_ctx),
        inner_merge_ctx: Arc::new(p.inner_merge_ctx),
        joiners: p.joiners,
        is_outer_join: p.is_outer_join,
        index_ranges: p.index_ranges,
        key_off2_idx_off: Arc::from(p.key_off2_idx_off),
        last_col_helper: p.last_col_helper,
        concurrency: p.concurrency,
        max_batch_size: p.max_batch_size,
        outer_filter_ctx: p.outer_filter_ctx,
        required_rows: Arc::new(AtomicI64::new(0)),
        mem_tracker: None,
        stmt_runtime_stats_coll: None,
        prepared: false,
        task: None,
        cancel_func: None,
        run: None,
        worker_wg: Arc::new(WaitGroup::new()),
        final_detach: None,
    }
}

struct OuterMergeWorker {
    outer_merge_ctx: Arc<OuterMergeCtx>,
    is_outer_join: bool,
    required_rows: Arc<AtomicI64>,
    executor: Box<dyn Executor>,
    max_batch_size: usize,
    batch_size: usize,
    parent_mem_tracker: Arc<Tracker>,
    result_ch: mpsc::Sender<TaskHandle>,
    inner_ch: mpsc::Sender<LookUpMergeJoinTask>,
}

struct InnerMergeWorker {
    inner_merge_ctx: Arc<InnerMergeCtx>,
    outer_merge_ctx: Arc<OuterMergeCtx>,
    filter_ctx: OuterFilterCtx,
    task_ch: SharedInnerCh,
    join_chk_resource_rx: mpsc::Receiver<Chunk>,
    join_chk_resource_tx: mpsc::Sender<Chunk>,
    inner_exec: Option<Box<dyn Executor>>,
    joiner: Box<dyn Joiner>,
    index_ranges: Vec<Range>,
    next_col_compare_filters: Option<ColWithCmpFuncManager>,
    key_off2_idx_off: Arc<[isize]>,
    eval_state: EvalState,
    rpn: RpnState,
}

impl IndexLookUpMergeJoin {
    // glue: e.memTracker after Open
    fn tracker(&self) -> Result<&Arc<Tracker>, Error> {
        self.mem_tracker
            .as_ref()
            .ok_or_else(|| Error::plain("internal error: IndexLookUpMergeJoin.Next before Open"))
    }

    // go: IndexLookUpMergeJoin.startWorkers L2 (tasks on ExecPool with FinalDetach; context cancellation via FinishCh [M-GO, M-CH, M-GOCTX])
    fn start_workers(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if ctx.pool.is_none() && tokio::runtime::Handle::try_current().is_err() {
            return Err(Error::plain(
                "the index lookup merge join needs a tokio runtime to run its tasks",
            ));
        }
        let concurrency = self.concurrency.max(1);
        if self.runtime_stats().is_some()
            && let Some(coll) = &self.stmt_runtime_stats_coll
        {
            let runtime_stats = RuntimeStatsWithConcurrencyInfo::default();
            runtime_stats
                .set_concurrency_info(&[ConcurrencyInfo::new("Concurrency", concurrency as i64)]);
            coll.register_stats(self.base.base.meta.id() as i64, Box::new(runtime_stats));
        }

        let (result_tx, result_rx) = mpsc::channel::<TaskHandle>(concurrency);
        let (inner_tx, inner_rx) = mpsc::channel::<LookUpMergeJoinTask>(concurrency);
        let inner_rx: SharedInnerCh = Arc::new(tokio::sync::Mutex::new(inner_rx));

        let (cancel_tx, cancel) = new_finish_ch();
        let cancel_tx = Arc::new(cancel_tx);
        self.cancel_func = Some(Arc::clone(&cancel_tx));

        let mut join_chk_resource_txs = Vec::with_capacity(concurrency);
        let mut join_chk_resource_rxs = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let (tx, rx) = mpsc::channel::<Chunk>(numResChkHold);
            for _ in 0..numResChkHold {
                let _ = tx.try_send(self.base.base.alloc.new_chunk());
            }
            join_chk_resource_txs.push(tx);
            join_chk_resource_rxs.push(rx);
        }

        let mut tasks = MergeJoinTasks::default();
        let share = self.final_detach.clone();

        let omw = self.new_outer_worker(result_tx, inner_tx)?;
        let outer = run_in(
            ctx,
            &self.worker_wg,
            "index lookup merge join outer worker",
            OwnedTask::new(
                omw.run(ctx.clone(), cancel.clone(), Arc::clone(&cancel_tx)),
                share.clone(),
            ),
        );
        tasks.aborts.lock().push(outer.abort_handle());
        tasks.outer = Some(outer);

        let mut joiners = std::mem::take(&mut self.joiners);
        if !joiners.is_empty() {
            while joiners.len() < concurrency {
                let cloned = joiners[0].clone_joiner();
                joiners.push(cloned);
            }
        }
        let mut joiners_iter = joiners.into_iter();
        for (i, rx) in join_chk_resource_rxs.into_iter().enumerate() {
            let joiner = joiners_iter
                .next()
                .ok_or_else(|| Error::plain("internal error: missing joiner for inner worker"))?;
            let imw = self.new_inner_merge_worker(
                Arc::clone(&inner_rx),
                i,
                joiner,
                rx,
                join_chk_resource_txs[i].clone(),
            );
            let h = run_in(
                ctx,
                &self.worker_wg,
                "index lookup merge join inner worker",
                OwnedTask::new(
                    imw.run(ctx.clone(), cancel.clone(), Arc::clone(&cancel_tx)),
                    share.clone(),
                ),
            );
            tasks.aborts.lock().push(h.abort_handle());
            tasks.inners.push(h);
        }

        self.run = Some(RunState {
            result_ch: result_rx,
            join_chk_resource_ch: join_chk_resource_txs,
            tasks,
        });
        Ok(())
    }

    // go: IndexLookUpMergeJoin.newOuterWorker L2 (outer child moves into worker; failpoint testIssue18068 not ported [M-GO])
    fn new_outer_worker(
        &mut self,
        result_ch: mpsc::Sender<TaskHandle>,
        inner_ch: mpsc::Sender<LookUpMergeJoinTask>,
    ) -> Result<OuterMergeWorker, Error> {
        let mut children = self.base.base.meta.take_all_children();
        if children.len() != 1 {
            self.base.base.meta.set_all_children(children);
            return Err(Error::plain(
                "internal error: an index lookup merge join has one child",
            ));
        }
        let executor = children.pop().expect("one child");
        Ok(OuterMergeWorker {
            outer_merge_ctx: Arc::clone(&self.outer_merge_ctx),
            is_outer_join: self.is_outer_join,
            required_rows: Arc::clone(&self.required_rows),
            executor,
            max_batch_size: self.max_batch_size,
            batch_size: 32,
            parent_mem_tracker: Arc::clone(self.tracker()?),
            result_ch,
            inner_ch,
        })
    }

    // go: IndexLookUpMergeJoin.newInnerMergeWorker L1 [M-GO, M-CH]
    fn new_inner_merge_worker(
        &self,
        task_ch: SharedInnerCh,
        _work_id: usize,
        joiner: Box<dyn Joiner>,
        join_chk_resource_rx: mpsc::Receiver<Chunk>,
        join_chk_resource_tx: mpsc::Sender<Chunk>,
    ) -> InnerMergeWorker {
        // Copy join's IndexRanges for every worker to avoid data races.
        let copied_ranges: Vec<Range> = self.index_ranges.iter().map(Range::clone).collect();
        let next_col_compare_filters = self.last_col_helper.as_ref().map(|h| h.copy());
        InnerMergeWorker {
            inner_merge_ctx: Arc::clone(&self.inner_merge_ctx),
            outer_merge_ctx: Arc::clone(&self.outer_merge_ctx),
            filter_ctx: self.outer_filter_ctx.clone(),
            task_ch,
            join_chk_resource_rx,
            join_chk_resource_tx,
            inner_exec: None,
            joiner,
            index_ranges: copied_ranges,
            next_col_compare_filters,
            key_off2_idx_off: Arc::clone(&self.key_off2_idx_off),
            eval_state: EvalState::default(),
            rpn: RpnState::default(),
        }
    }

    // go: IndexLookUpMergeJoin.loadFinishedTask L1 [M-CH, M-GOCTX]
    async fn load_finished_task(&mut self, ctx: &ExecCtx) {
        let Some(run) = self.run.as_mut() else {
            self.task = None;
            return;
        };
        tokio::select! {
            biased;
            t = run.result_ch.recv() => {
                self.task = t;
            }
            _ = ctx.cancel.cancelled() => {
                self.task = None;
            }
        }
    }
}

impl OuterMergeWorker {
    // go: outerMergeWorker.run L2 (returns outer child so Close can close it; failpoint mockIndexMergeJoinOOMPanic not ported [M-GO, M-CH])
    async fn run(
        mut self,
        ctx: ExecCtx,
        cancel: FinishCh,
        cancel_func: Arc<watch::Sender<bool>>,
    ) -> Box<dyn Executor> {
        let result_ch = self.result_ch.clone();
        let res = tidb_base::panic_guard::catch_unwind_future(async {
            loop {
                match self.build_task(&ctx).await {
                    Ok(None) => return,
                    Ok(Some((task, handle))) => {
                        if Self::push_to_chan(&ctx, &cancel, task, &self.inner_ch).await {
                            return;
                        }
                        if Self::push_to_chan(&ctx, &cancel, handle, &self.result_ch).await {
                            return;
                        }
                    }
                    Err(err) => {
                        let (tx, rx) = mpsc::channel::<MergeTaskMsg>(numResChkHold);
                        let _ = tx.try_send(MergeTaskMsg::DoneErr(err));
                        drop(tx);
                        let _ = Self::push_to_chan(
                            &ctx,
                            &cancel,
                            TaskHandle { results: rx },
                            &self.result_ch,
                        )
                        .await;
                        return;
                    }
                }
            }
        })
        .await;

        if let Err((r, _bt)) = res {
            let err = get_recover_error(r);
            let (tx, rx) = mpsc::channel::<MergeTaskMsg>(numResChkHold);
            let _ = tx.try_send(MergeTaskMsg::DoneErr(err));
            drop(tx);
            let _ = result_ch.send(TaskHandle { results: rx }).await;
            let _ = cancel_func.send(true);
        }
        // Dropping `self.result_ch` and `self.inner_ch` closes both channels.
        self.executor
    }

    // go: outerMergeWorker.pushToChan L1 [M-CH, M-GOCTX]
    async fn push_to_chan<T>(
        ctx: &ExecCtx,
        cancel: &FinishCh,
        item: T,
        dst: &mpsc::Sender<T>,
    ) -> bool {
        let mut cancel = cancel.clone();
        tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => true,
            _ = cancel.closed() => true,
            res = dst.send(item) => res.is_err(),
        }
    }

    // go: outerMergeWorker.buildTask L1 [M-CH, M-GOCTX]
    async fn build_task(
        &mut self,
        ctx: &ExecCtx,
    ) -> Result<Option<(LookUpMergeJoinTask, TaskHandle)>, Error> {
        let (results_tx, results_rx) = mpsc::channel::<MergeTaskMsg>(numResChkHold);
        let mem_tracker = new_tracker(LabelForSimpleTask, -1);
        let outer_result = chunk_new_list(
            self.outer_merge_ctx.row_types.clone(),
            self.executor.init_cap().max(0) as usize,
            self.executor.max_chunk_size().max(0) as usize,
        );
        let mut task = LookUpMergeJoinTask {
            outer_result,
            outer_match: None,
            outer_order_idx: Vec::new(),
            inner_chunks: Vec::new(),
            inner_row_idx: 0,
            same_key_ptrs: Vec::new(),
            results: results_tx,
            mem_tracker,
        };
        let handle = TaskHandle {
            results: results_rx,
        };
        task.mem_tracker.attach_to(&self.parent_mem_tracker)?;

        self.increase_batch_size();
        let mut required_rows = self.batch_size as isize;
        if self.is_outer_join {
            required_rows = self.required_rows.load(Ordering::SeqCst) as isize;
        }
        let max_batch = self.max_batch_size as isize;
        if required_rows <= 0 || required_rows > max_batch {
            required_rows = max_batch;
        }

        while required_rows > 0 {
            let mut exec_chk = exec::try_new_cache_chunk(self.executor.as_ref());
            exec::next(ctx, self.executor.as_mut(), &mut exec_chk).await?;
            if exec_chk.num_rows() == 0 {
                break;
            }
            let n = exec_chk.num_rows() as isize;
            let mem = exec_chk.memory_usage();
            task.outer_result.add(exec_chk)?;
            required_rows -= n;
            task.mem_tracker.consume(mem)?;
        }

        if task.outer_result.is_empty() {
            return Ok(None);
        }
        Ok(Some((task, handle)))
    }

    // go: outerMergeWorker.increaseBatchSize L1
    fn increase_batch_size(&mut self) {
        if self.batch_size < self.max_batch_size {
            self.batch_size = self.batch_size.saturating_mul(2);
        }
        if self.batch_size > self.max_batch_size {
            self.batch_size = self.max_batch_size;
        }
    }
}

impl InnerMergeWorker {
    // go: innerMergeWorker.run L2 (returns joiner so Close can keep it for reopen [M-GO, M-CH])
    async fn run(
        mut self,
        ctx: ExecCtx,
        mut cancel: FinishCh,
        cancel_func: Arc<watch::Sender<bool>>,
    ) -> Box<dyn Joiner> {
        loop {
            let next_task = {
                let mut rx = self.task_ch.lock().await;
                tokio::select! {
                    biased;
                    _ = ctx.cancel.cancelled() => None,
                    _ = cancel.closed() => None,
                    t = rx.recv() => t,
                }
            };
            let Some(mut task) = next_task else {
                break;
            };
            let results_tx = task.results.clone();
            let res = tidb_base::panic_guard::catch_unwind_future(
                self.handle_task(&ctx, &cancel, &mut task),
            )
            .await;
            match res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    let _ = results_tx.send(MergeTaskMsg::DoneErr(err)).await;
                }
                Err((r, bt)) => {
                    tidb_base::log_error!(
                        "innerMergeWorker panicked",
                        "recover" => tidb_base::panic_guard::panic_payload_log_value(r.as_ref()),
                        "stack" => bt.as_deref().unwrap_or("")
                    );
                    let panic_err = get_recover_error(r);
                    let _ = results_tx.send(MergeTaskMsg::DoneErr(panic_err)).await;
                    let _ = cancel_func.send(true);
                    drop(task);
                    break;
                }
            }
            drop(task);
        }
        self.joiner
    }

    // go: innerMergeWorker.handleTask L1 [M-CTX, M-CH]
    async fn handle_task(
        &mut self,
        ctx: &ExecCtx,
        cancel: &FinishCh,
        task: &mut LookUpMergeJoinTask,
    ) -> Result<(), Error> {
        let num_outer_chks = task.outer_result.num_chunks();
        if !self.outer_merge_ctx.filter.is_empty() {
            let mut outer_match = vec![Vec::new(); num_outer_chks];
            for (i, slot) in outer_match.iter_mut().enumerate() {
                let chk = task.outer_result.get_chunk_mut(i);
                let selected = vec![false; chk.num_rows()];
                let selected = vectorized_filter(
                    &*self.filter_ctx.eval_ctx,
                    &self.eval_state,
                    &mut self.rpn,
                    self.filter_ctx.enable_vectorized_expression,
                    &self.outer_merge_ctx.filter,
                    chk,
                    selected,
                )?;
                *slot = selected;
            }
            task.mem_tracker.consume(outer_match.capacity() as i64)?;
            task.outer_match = Some(outer_match);
        }
        task.outer_order_idx = Vec::with_capacity(task.outer_result.len());
        for i in 0..num_outer_chks {
            let num_row = task.outer_result.get_chunk(i).num_rows();
            for j in 0..num_row {
                task.outer_order_idx.push(RowPtr {
                    chk_idx: i as u32,
                    row_idx: j as u32,
                });
            }
        }
        task.mem_tracker
            .consume(task.outer_order_idx.capacity() as i64)?;

        // NeedOuterSort means the outer side property items can't guarantee the order of join keys.
        // Because the necessary condition of merge join is both outer and inner keep order of join
        // keys, we need to sort the outer side in this case.
        if self.outer_merge_ctx.need_outer_sort {
            let outer_result = &task.outer_result;
            let key_order = &self.inner_merge_ctx.key_off2_key_off_order_by_idx;
            let outer_keys = &self.outer_merge_ctx.join_key_exprs;
            let outer_cmp_funcs = &self.outer_merge_ctx.compare_funcs;
            let eval_ctx = &*self.filter_ctx.eval_ctx;
            let eval_state = &self.eval_state;
            let desc = self.inner_merge_ctx.desc;
            let next_col = self.next_col_compare_filters.as_ref();
            task.outer_order_idx.sort_by(|&idx_i, &idx_j| {
                let row_i = outer_result.get_row(idx_i);
                let row_j = outer_result.get_row(idx_j);
                let mut c = 0i64;
                for &key_off in key_order {
                    let join_key = &outer_keys[key_off];
                    match outer_cmp_funcs[key_off]
                        .call(eval_ctx, eval_state, join_key, join_key, row_i, row_j)
                    {
                        Ok((cmp, _)) => c = cmp,
                        Err(err) => {
                            terror::log(Some(&err));
                            c = 0;
                        }
                    }
                    if c != 0 {
                        break;
                    }
                }
                if c != 0 || next_col.is_none() {
                    let v = if desc { -c } else { c };
                    return v.cmp(&0);
                }
                let c2 = next_col.expect("checked").compare_row(row_i, row_j);
                let v = if desc { -c2 } else { c2 };
                v.cmp(&0)
            });
        }

        let build_res: Result<Box<dyn Executor>, Error> = {
            let mut d_lookup_keys = self.construct_datum_lookup_keys(ctx, task)?;
            d_lookup_keys = self.dedup_datum_lookup_keys(ctx, d_lookup_keys);
            // If the order requires descending, the deduped keys are in descending order;
            // reverse them to ascending order to build the inner read ranges.
            if self.inner_merge_ctx.desc {
                d_lookup_keys.reverse();
            }
            let interrupt = AtomicBool::new(false);
            let interrupt_arc = Arc::new(interrupt);
            self.inner_merge_ctx
                .reader_builder
                .build_executor_for_index_join(
                    ctx,
                    &d_lookup_keys,
                    &mut self.index_ranges,
                    &self.key_off2_idx_off,
                    self.next_col_compare_filters.as_mut(),
                    &self.eval_state,
                    false,
                    None,
                    &interrupt_arc,
                )
                .await
        };

        let inner_exec = match build_res {
            Ok(exec) => exec,
            Err(err) => return Err(err),
        };
        self.inner_exec = Some(inner_exec);

        let work_res = async {
            self.fetch_next_inner_result(ctx, task).await?;
            self.do_merge_join(ctx, cancel, task).await
        }
        .await;

        if let Some(mut inner_exec) = self.inner_exec.take() {
            let close_res = exec::close(inner_exec.as_mut()).await;
            terror::log(close_res.err().as_ref());
        }
        work_res
    }

    // go: innerMergeWorker.fetchNewChunkWhenFull L1 [M-CH, M-GOCTX]
    async fn fetch_new_chunk_when_full(
        &mut self,
        ctx: &ExecCtx,
        cancel: &FinishCh,
        task: &LookUpMergeJoinTask,
        chk: &mut Option<Chunk>,
    ) -> bool {
        let is_full = chk.as_ref().is_some_and(Chunk::is_full);
        if !is_full {
            return true;
        }
        let full_chk = chk.take().expect("checked");
        let mut cancel_send = cancel.clone();
        let sent = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => false,
            _ = cancel_send.closed() => false,
            res = task.results.send(MergeTaskMsg::Chunk(full_chk, self.join_chk_resource_tx.clone())) => res.is_ok(),
        };
        if !sent {
            return false;
        }
        let mut cancel_recv = cancel.clone();
        let next_chk = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => None,
            _ = cancel_recv.closed() => None,
            c = self.join_chk_resource_rx.recv() => c,
        };
        match next_chk {
            Some(mut c) => {
                c.reset();
                *chk = Some(c);
                true
            }
            None => false,
        }
    }

    // go: innerMergeWorker.doMergeJoin L1 [M-CH, M-GOCTX]
    async fn do_merge_join(
        &mut self,
        ctx: &ExecCtx,
        cancel: &FinishCh,
        task: &mut LookUpMergeJoinTask,
    ) -> Result<(), Error> {
        let mut cancel_init = cancel.clone();
        let mut chk: Option<Chunk> = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => return Ok(()),
            _ = cancel_init.closed() => return Ok(()),
            c = self.join_chk_resource_rx.recv() => match c {
                Some(mut c) => {
                    c.reset();
                    Some(c)
                }
                None => return Ok(()),
            },
        };

        let res = self.do_merge_join_loop(ctx, cancel, task, &mut chk).await;

        // Go's defer: flush non-empty chunk to task.results or recycle empty chunk.
        if let Some(c) = chk.take() {
            if c.num_rows() > 0 {
                let mut cancel_flush = cancel.clone();
                tokio::select! {
                    biased;
                    _ = ctx.cancel.cancelled() => {}
                    _ = cancel_flush.closed() => {}
                    _ = task.results.send(MergeTaskMsg::Chunk(c, self.join_chk_resource_tx.clone())) => {}
                }
            } else {
                let _ = self.join_chk_resource_tx.try_send(c);
            }
        }
        res
    }

    // go-part: innerMergeWorker.doMergeJoin L1 (main outerOrderIdx loop)
    async fn do_merge_join_loop(
        &mut self,
        ctx: &ExecCtx,
        cancel: &FinishCh,
        task: &mut LookUpMergeJoinTask,
        chk: &mut Option<Chunk>,
    ) -> Result<(), Error> {
        let desc = self.inner_merge_ctx.desc;
        let init_cmp_result = if desc { -1 } else { 1 };
        let mut none_inner_rows_remain = task.inner_result_is_empty();

        for idx_pos in 0..task.outer_order_idx.len() {
            let outer_idx = task.outer_order_idx[idx_pos];
            let mut has_match = false;
            let mut has_null = false;
            let mut cmp_result = init_cmp_result;

            let mut skip_match = false;
            if let Some(outer_match) = &task.outer_match
                && !outer_match[outer_idx.chk_idx as usize][outer_idx.row_idx as usize]
            {
                skip_match = true;
            }
            if !skip_match && none_inner_rows_remain && task.same_key_ptrs.is_empty() {
                skip_match = true;
            }

            if !skip_match {
                if let Some(first_inner) = task.first_same_key_row() {
                    let outer_row = task.outer_result.get_row(outer_idx);
                    cmp_result = self.compare(outer_row, first_inner)?;
                }
                if (cmp_result > 0 && !desc) || (cmp_result < 0 && desc) {
                    if none_inner_rows_remain {
                        task.clear_same_key_rows();
                        skip_match = true;
                    } else {
                        none_inner_rows_remain = self
                            .fetch_inner_rows_with_same_key(ctx, task, outer_idx)
                            .await?;
                    }
                }
            }

            if !skip_match && !task.same_key_ptrs.is_empty() {
                let mut pos = 0usize;
                let total = task.same_key_ptrs.len();
                while pos < total {
                    let (matched, is_null, consumed) = {
                        let outer_row = task.outer_result.get_row(outer_idx);
                        let rows: Vec<Row<'_>> = task.same_key_ptrs[pos..]
                            .iter()
                            .map(|p| {
                                task.inner_chunks[p.chk_idx as usize].get_row(p.row_idx as usize)
                            })
                            .collect();
                        let rows_len = rows.len();
                        let mut iter = new_iterator4_slice(rows);
                        iter.begin();
                        let out_chk = chk.as_mut().expect("chunk held");
                        let (m, n) = self
                            .joiner
                            .try_to_match_inners(outer_row, &mut iter, out_chk)?;
                        let adv = if iter.current() == iter.end() {
                            rows_len
                        } else {
                            let mut rem = 0usize;
                            while iter.current() != iter.end() {
                                rem += 1;
                                iter.next();
                            }
                            rows_len - rem
                        };
                        (m, n, adv)
                    };
                    pos += consumed;
                    has_match = has_match || matched;
                    has_null = has_null || is_null;
                    if !self.fetch_new_chunk_when_full(ctx, cancel, task, chk).await {
                        return Ok(());
                    }
                }
            }

            if !has_match {
                let outer_row = task.outer_result.get_row(outer_idx);
                let out_chk = chk.as_mut().expect("chunk held");
                self.joiner.on_miss_match(has_null, outer_row, out_chk);
                if !self.fetch_new_chunk_when_full(ctx, cancel, task, chk).await {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    // go: innerMergeWorker.fetchInnerRowsWithSameKey L1 [M-ROW, M-GOCTX]
    async fn fetch_inner_rows_with_same_key(
        &mut self,
        ctx: &ExecCtx,
        task: &mut LookUpMergeJoinTask,
        outer_idx: RowPtr,
    ) -> Result<bool, Error> {
        task.clear_same_key_rows();
        let desc = self.inner_merge_ctx.desc;
        while let Some(cur_row) = task.cur_inner_row() {
            let outer_row = task.outer_result.get_row(outer_idx);
            let cmp_res = self.compare(outer_row, cur_row)?;
            if !((cmp_res >= 0 && !desc) || (cmp_res <= 0 && desc)) {
                break;
            }
            if cmp_res == 0 {
                let chk_idx = (task.inner_chunks.len() - 1) as u32;
                let row_idx = task.inner_row_idx as u32;
                task.same_key_ptrs.push(RowPtr { chk_idx, row_idx });
            }
            task.inner_row_idx += 1;
            let at_end = task
                .cur_inner_chunk()
                .is_none_or(|c| task.inner_row_idx >= c.num_rows());
            if at_end {
                self.fetch_next_inner_result(ctx, task).await?;
                if task.inner_result_is_empty() {
                    break;
                }
            }
        }
        Ok(task.inner_result_is_empty())
    }

    // go: innerMergeWorker.compare L1 [M-CTX]
    fn compare(&self, outer_row: Row<'_>, inner_row: Row<'_>) -> Result<isize, Error> {
        let eval_ctx = &*self.filter_ctx.eval_ctx;
        for &key_off in &self.inner_merge_ctx.key_off2_key_off_order_by_idx {
            let (cmp, _) = self.inner_merge_ctx.compare_funcs[key_off].call(
                eval_ctx,
                &self.eval_state,
                &self.outer_merge_ctx.join_key_exprs[key_off],
                &self.inner_merge_ctx.join_key_exprs[key_off],
                outer_row,
                inner_row,
            )?;
            if cmp != 0 {
                return Ok(cmp as isize);
            }
        }
        Ok(0)
    }

    // go: innerMergeWorker.constructDatumLookupKeys L1 [M-CTX]
    fn construct_datum_lookup_keys<'a>(
        &self,
        ctx: &ExecCtx,
        task: &'a LookUpMergeJoinTask,
    ) -> Result<Vec<IndexJoinLookUpContent<'a>>, Error> {
        let num_rows = task.outer_order_idx.len();
        let mut d_lookup_keys = Vec::with_capacity(num_rows);
        for &idx in &task.outer_order_idx {
            if let Some(key) = self.construct_datum_lookup_key(ctx, task, idx)? {
                d_lookup_keys.push(key);
            }
        }
        Ok(d_lookup_keys)
    }

    // go: innerMergeWorker.constructDatumLookupKey L1 [M-CTX]
    fn construct_datum_lookup_key<'a>(
        &self,
        ctx: &ExecCtx,
        task: &'a LookUpMergeJoinTask,
        idx: RowPtr,
    ) -> Result<Option<IndexJoinLookUpContent<'a>>, Error> {
        if let Some(outer_match) = &task.outer_match
            && !outer_match[idx.chk_idx as usize][idx.row_idx as usize]
        {
            return Ok(None);
        }
        let outer_row = task.outer_result.get_row(idx);
        let tc = ctx.stmt.type_ctx_ref();
        let key_len = self.inner_merge_ctx.key_cols.len();
        let mut d_lookup_key = Vec::with_capacity(key_len);
        for (i, &key_col) in self.outer_merge_ctx.key_cols.iter().enumerate() {
            let mut outer_value =
                outer_row.get_datum(key_col, &self.outer_merge_ctx.row_types[key_col]);
            // Join-on-condition is an equality in IndexNestedLoopJoin, so NULL never matches.
            if outer_value.is_null() {
                return Ok(None);
            }
            let inner_col_type = &self.inner_merge_ctx.row_types[self.inner_merge_ctx.key_cols[i]];
            let (inner_value, err) = outer_value.convert_to(tc, inner_col_type);
            if let Err(err) = err {
                if terror::error_equal(Some(&err), Some(&ErrOverflow))
                    || terror::error_equal(Some(&err), Some(&ErrWarnDataOutOfRange))
                {
                    return Ok(None);
                }
                if terror::error_equal(Some(&err), Some(&ErrTruncated))
                    && (inner_col_type.get_type() == TypeSet
                        || inner_col_type.get_type() == TypeEnum)
                {
                    return Ok(None);
                }
                return Err(err);
            }
            let (cmp, err) =
                outer_value.compare(tc, &inner_value, self.inner_merge_ctx.key_collators[i]);
            err?;
            if cmp != 0 {
                return Ok(None);
            }
            d_lookup_key.push(inner_value);
        }
        Ok(Some(IndexJoinLookUpContent {
            keys: d_lookup_key,
            row: outer_row,
            key_cols: Arc::clone(&self.inner_merge_ctx.key_cols),
            key_col_ids: Arc::clone(&self.inner_merge_ctx.key_col_ids),
        }))
    }

    // go: innerMergeWorker.dedupDatumLookUpKeys L1 [M-CTX]
    fn dedup_datum_lookup_keys<'a>(
        &self,
        ctx: &ExecCtx,
        look_up_contents: Vec<IndexJoinLookUpContent<'a>>,
    ) -> Vec<IndexJoinLookUpContent<'a>> {
        if look_up_contents.len() < 2 {
            return look_up_contents;
        }
        let mut iter = look_up_contents.into_iter();
        let mut deduped = Vec::new();
        deduped.push(iter.next().expect("len >= 2"));
        for cur in iter {
            let prev = deduped.last().expect("non-empty");
            let cmp = compare_row(
                &ctx.stmt,
                &cur.keys,
                &prev.keys,
                &self.inner_merge_ctx.key_collators,
            );
            if cmp != 0
                || self
                    .next_col_compare_filters
                    .as_ref()
                    .is_some_and(|f| f.compare_row(cur.row, prev.row) != 0)
            {
                deduped.push(cur);
            }
        }
        deduped
    }

    // go: innerMergeWorker.fetchNextInnerResult L1 [M-ROW, M-GOCTX]
    async fn fetch_next_inner_result(
        &mut self,
        ctx: &ExecCtx,
        task: &mut LookUpMergeJoinTask,
    ) -> Result<(), Error> {
        let inner_exec = self
            .inner_exec
            .as_mut()
            .ok_or_else(|| Error::plain("internal error: innerExec not initialized"))?;
        let mut next_chk = inner_exec.new_chunk_with_capacity(
            inner_exec.ret_field_types(),
            inner_exec.init_cap(),
            inner_exec.max_chunk_size(),
        );
        let res = exec::next(ctx, inner_exec.as_mut(), &mut next_chk).await;
        if task.same_key_ptrs.is_empty() {
            task.inner_chunks.clear();
        }
        task.inner_chunks.push(next_chk);
        task.inner_row_idx = 0;
        res
    }
}

#[async_trait]
impl Executor for IndexLookUpMergeJoin {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*join.IndexLookUpMergeJoin"
    }

    // glue: promoted BaseExecutor.Base
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: promoted BaseExecutor.Base (mutable)
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    // go: IndexLookUpMergeJoin.Open L1 [M-CTX, M-GOCTX]
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let child = self.base.base.meta.children(0);
        exec::open(ctx, child.as_mut()).await?;
        let tracker = new_tracker(self.base.base.meta.id(), -1);
        if let Some(parent) = &ctx.stmt.mem_tracker {
            tracker.attach_to(parent)?;
        }
        self.final_detach = Some(Arc::new(FinalDetach::new(vec![Arc::clone(&tracker)], None)));
        self.mem_tracker = Some(tracker);
        self.stmt_runtime_stats_coll = ctx.stmt.runtime_stats_coll.clone();
        Ok(())
    }

    // go: IndexLookUpMergeJoin.Next L1 [M-CH, M-GOCTX]
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if !self.prepared {
            self.start_workers(ctx)?;
            self.prepared = true;
        }
        if self.is_outer_join {
            self.required_rows
                .store(req.required_rows() as i64, Ordering::SeqCst);
        }
        req.reset();
        if self.task.is_none() {
            self.load_finished_task(ctx).await;
        }
        while self.task.is_some() {
            let msg = {
                let task = self.task.as_mut().expect("checked");
                tokio::select! {
                    biased;
                    m = task.results.recv() => Ok(m),
                    _ = ctx.cancel.cancelled() => Err(context_canceled()),
                }
            }?;
            match msg {
                None => {
                    self.load_finished_task(ctx).await;
                }
                Some(MergeTaskMsg::DoneErr(err)) => {
                    return Err(err);
                }
                Some(MergeTaskMsg::Chunk(mut chk, src)) => {
                    req.swap_columns(&mut chk);
                    let _ = src.try_send(chk);
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    // go: IndexLookUpMergeJoin.Close L2 (restores outer child and joiners from completed tasks; final zero-and-detach on last FinalDetach drop [M-GO, M-CH])
    async fn close(&mut self) -> Result<(), Error> {
        if let Some(cancel) = self.cancel_func.take() {
            let _ = cancel.send(true);
        }
        self.task = None;
        if let Some(mut run) = self.run.take() {
            run.result_ch.close();
            while run.result_ch.recv().await.is_some() {}
            drop(run.join_chk_resource_ch);
            if let Some(outer) = run.tasks.outer.take()
                && let Ok(child) = outer.await
            {
                self.base
                    .base
                    .meta
                    .set_all_children(vec![child.into_value()]);
            }
            for inner in run.tasks.inners.drain(..) {
                if let Ok(joiner) = inner.await {
                    self.joiners.push(joiner.into_value());
                }
            }
        }
        self.worker_wg.wait().await;
        self.mem_tracker = None;
        self.final_detach = None;
        self.prepared = false;
        let res = self.base.base.close().await;
        // Match Go's `defer e.Ctx().GetSessionVars().StmtCtx.RuntimeStatsColl.RegisterStats(e.ID(), e.RuntimeStats())`
        // so `EXPLAIN ANALYZE` prints `time:..., loops:N, Concurrency:C, time:..., loops:N`.
        if let Some(rs) = self.runtime_stats()
            && let Some(coll) = &self.stmt_runtime_stats_coll
        {
            coll.register_stats(self.base.base.meta.id() as i64, rs.clone_stats());
        }
        res
    }

    // glue: dynamic downcast
    fn as_any(&self) -> Option<&dyn Any> {
        Some(self)
    }

    // glue: dynamic downcast (mutable)
    fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
        Some(self)
    }
}
