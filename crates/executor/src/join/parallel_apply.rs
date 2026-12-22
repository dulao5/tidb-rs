//! go-file: pkg/executor/parallel_apply.go
//!
//! `ParallelNestedLoopApplyExec`: the concurrent worker shell of Apply (CLAUDE.md rule 14;
//! block D12.10; spec `specs/D12.10-apply/spec.md`).
//!
//! Mapping:
//! - One `outer_worker` task reads chunks from `outer_exec`, evaluates `outer_filter` under
//!   the enclosing `EvalState`, wraps each chunk in an `Arc` (tracked under
//!   `LabelForOuterList`), and feeds `(Arc<Chunk>, row_idx, selected)` messages into a
//!   multi-consumer bounded `outer_row_ch`.
//! - `concurrency` `inner_worker` tasks pull free output chunks from `free_chk_ch`, pull
//!   outer rows from `outer_row_ch`, bind correlated values into their own isolated
//!   [`EvalState`] (cloned from the enclosing `EvalState`, rule 9 / N4 §3.4), consult the
//!   shared `Arc<ApplyCache>`, execute their own isolated `inner_exec` on miss, run their
//!   own `joiner`, and send filled chunks to `result_chk_ch`.
//! - One `notify_worker` task waits for all worker tasks on `WaitGroup` and sends a `None`
//!   sentinel to `result_chk_ch`.
//! - Workers run on `ctx.pool` via `run_in` (or the current tokio runtime), recover panics
//!   via `catch_unwind_future`, hold a share of [`FinalDetach`], return `outer_exec` and
//!   their per-worker state on `Close`, and are aborted on `Drop` if dropped without `Close`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::list::{List, new_list, new_list_with_mem_tracker};
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_expression::{CorrelatedColumn, ExprRef};
use tidb_memory::tracker::{LabelForInnerList, LabelForOuterList, Tracker, new_tracker};
use tidb_runtime::WaitGroup;
use tokio::sync::{Mutex as AsyncMutex, mpsc, watch};
use tokio::task::{AbortHandle, JoinHandle};

use super::apply_join_core::{
    ApplyExecCtx, ListCursor, ListCursorIter, bind_outer_row_and_encode_key,
    build_apply_runtime_stats, filter_and_append_inner_chunk,
};
use super::hash_join_v1::run_in;
use super::joiner::Joiner;
use crate::exec::ExecCtx;
use crate::final_detach::{FinalDetach, Owned, OwnedTask};
use crate::internal::applycache::{ApplyCache, new_apply_cache};
use crate::internal::exec::executor::{self as exec, BaseExecutorV2, Executor};
use crate::sortexec::sort_util::get_recover_error;

/// Result message sent from outer/inner/notify workers to `Next`.
struct ApplyResult {
    chk: Option<Chunk>,
    err: Option<Error>,
}

/// An outer chunk held alive by `Arc` while any inner worker references its rows, releasing
/// its `LabelForOuterList` memory accounting automatically when the last reference drops.
struct TrackedOuterChunk {
    chunk: Chunk,
    mem_bytes: i64,
    tracker: Arc<Tracker>,
}

impl Drop for TrackedOuterChunk {
    // glue: releases LabelForOuterList memory when the last worker finishes with this outer chunk
    fn drop(&mut self) {
        if self.mem_bytes != 0 {
            let _ = self.tracker.consume(-self.mem_bytes);
        }
    }
}

/// Outer row dispatched from `outer_worker` to `inner_worker`s.
struct OuterRowMsg {
    chunk: Arc<TrackedOuterChunk>,
    row_idx: usize,
    selected: bool,
}

/// Per-worker isolated state owned by one `inner_worker` (moved into its task while running
/// and returned to `ParallelNestedLoopApplyExec` on `Close`).
pub struct ParallelApplyInnerWorker {
    pub inner_exec: Box<dyn Executor>,
    pub joiner: Box<dyn Joiner>,
    pub inner_filter: Vec<ExprRef>,
    pub cor_cols: Vec<Arc<CorrelatedColumn>>,

    inner_chunk: Option<Chunk>,
    inner_selected: Vec<bool>,
    inner_list_tracker: Option<Arc<Tracker>>,
    reusable_inner_list: Option<Arc<List>>,

    active_inner_list: Option<Arc<List>>,
    inner_cursor: ListCursor,
    active_outer: Option<(Arc<TrackedOuterChunk>, usize)>,
    has_match: bool,
    has_null: bool,
    rpn: RpnState,
}

impl ParallelApplyInnerWorker {
    /// Creates an isolated inner worker for `ParallelNestedLoopApplyExec`.
    // glue: Go per-worker slices in ParallelNestedLoopApplyExec (buildApply)
    pub fn new(
        inner_exec: Box<dyn Executor>,
        joiner: Box<dyn Joiner>,
        inner_filter: Vec<ExprRef>,
        cor_cols: Vec<Arc<CorrelatedColumn>>,
    ) -> ParallelApplyInnerWorker {
        ParallelApplyInnerWorker {
            inner_exec,
            joiner,
            inner_filter,
            cor_cols,
            inner_chunk: None,
            inner_selected: Vec::with_capacity(chunk::InitialCapacity),
            inner_list_tracker: None,
            reusable_inner_list: None,
            active_inner_list: None,
            inner_cursor: ListCursor::default(),
            active_outer: None,
            has_match: false,
            has_null: false,
            rpn: RpnState::default(),
        }
    }

    // glue: per-worker state initialization in ParallelNestedLoopApplyExec.Open
    fn reset_for_open(
        &mut self,
        parent_eval_state: EvalState,
        mem_tracker: &Arc<Tracker>,
        init_cap: usize,
        max_chunk_size: usize,
    ) -> Result<(), Error> {
        self.joiner.set_eval_state(parent_eval_state);
        self.inner_chunk = Some(exec::try_new_cache_chunk(self.inner_exec.as_ref()));
        self.inner_selected.clear();
        let tracker = new_tracker(LabelForInnerList, -1);
        tracker.attach_to(mem_tracker)?;
        let inner_types: Vec<_> = exec::ret_types(self.inner_exec.as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();
        self.reusable_inner_list = Some(Arc::new(new_list_with_mem_tracker(
            inner_types,
            init_cap,
            max_chunk_size,
            Arc::clone(&tracker),
        )));
        self.inner_list_tracker = Some(tracker);
        self.active_inner_list = None;
        self.inner_cursor = ListCursor::default();
        self.active_outer = None;
        self.has_match = false;
        self.has_null = false;
        Ok(())
    }

    // glue: checks inner_cursor == End() in ParallelNestedLoopApplyExec.fillInnerChunk
    fn inner_exhausted(&self) -> bool {
        match &self.active_inner_list {
            None => true,
            Some(list) => self.inner_cursor.is_end(list),
        }
    }
}

/// Shared immutable/atomic state passed to all worker tasks of one execution.
struct SharedState {
    apply_ctx: ApplyExecCtx,
    outer_filter: Vec<ExprRef>,
    outer: bool,
    use_cache: bool,
    cache: Option<Arc<ApplyCache>>,
    cache_hit_counter: Arc<AtomicU64>,
    cache_access_counter: Arc<AtomicU64>,
    init_cap: usize,
    max_chunk_size: usize,
}

/// Handles for one active execution; `Drop` aborts all tasks if dropped without `Close`.
#[derive(Default)]
struct ParallelApplyTasks {
    outer: Option<JoinHandle<Owned<Box<dyn Executor>>>>,
    inners: Vec<JoinHandle<Owned<ParallelApplyInnerWorker>>>,
    notify: Option<JoinHandle<Owned<()>>>,
    aborts: Vec<AbortHandle>,
}

impl Drop for ParallelApplyTasks {
    // glue: N3 §3.5 (abort tasks if executor is dropped without Close)
    fn drop(&mut self) {
        for h in &self.aborts {
            h.abort();
        }
    }
}

struct RunState {
    free_chk_tx: mpsc::Sender<Chunk>,
    result_chk_rx: mpsc::Receiver<ApplyResult>,
    exit_tx: watch::Sender<bool>,
    tasks: ParallelApplyTasks,
}

impl Drop for RunState {
    // glue: signal exit cooperatively before ParallelApplyTasks::drop aborts task handles (N3 §3.5)
    fn drop(&mut self) {
        self.exit_tx.send_replace(true);
    }
}

/// Parts required to build a [`ParallelNestedLoopApplyExec`] (Go's struct literal in `buildApply`).
pub struct ParallelNestedLoopApplyParts {
    /// Base executor whose child 0 is `outer_exec`.
    pub base: BaseExecutorV2,
    pub ctx: ApplyExecCtx,
    pub outer_filter: Vec<ExprRef>,
    pub outer: bool,
    pub inner_workers: Vec<ParallelApplyInnerWorker>,
    pub use_cache: bool,
}

/// ParallelNestedLoopApplyExec is the parallel executor for apply.
pub struct ParallelNestedLoopApplyExec {
    pub base: BaseExecutorV2,
    pub apply_ctx: ApplyExecCtx,
    pub outer_filter: Vec<ExprRef>,
    pub outer: bool,
    pub concurrency: usize,
    pub use_cache: bool,

    /// Per-worker state (moved into tasks on `start`, returned on `Close`).
    inner_workers: Vec<Option<ParallelApplyInnerWorker>>,

    started: AtomicBool,
    drained: AtomicBool,
    cache: Option<Arc<ApplyCache>>,
    cache_hit_counter: Arc<AtomicU64>,
    cache_access_counter: Arc<AtomicU64>,

    mem_tracker: Option<Arc<Tracker>>,
    outer_list_tracker: Option<Arc<Tracker>>,
    stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
    run: Option<RunState>,
    worker_wg: Arc<WaitGroup>,
    /// Executor's share of `FinalDetach`; MUST remain the last field (drop order).
    final_detach: Option<Arc<FinalDetach>>,
}

/// Constructs a [`ParallelNestedLoopApplyExec`].
// glue: Go struct literal ParallelNestedLoopApplyExec{...} (buildApply)
pub fn new_parallel_nested_loop_apply_exec(
    parts: ParallelNestedLoopApplyParts,
) -> ParallelNestedLoopApplyExec {
    let concurrency = parts.inner_workers.len().max(1);
    ParallelNestedLoopApplyExec {
        base: parts.base,
        apply_ctx: parts.ctx,
        outer_filter: parts.outer_filter,
        outer: parts.outer,
        concurrency,
        use_cache: parts.use_cache,
        inner_workers: parts.inner_workers.into_iter().map(Some).collect(),
        started: AtomicBool::new(false),
        drained: AtomicBool::new(false),
        cache: None,
        cache_hit_counter: Arc::new(AtomicU64::new(0)),
        cache_access_counter: Arc::new(AtomicU64::new(0)),
        mem_tracker: None,
        outer_list_tracker: None,
        stmt_runtime_stats_coll: None,
        run: None,
        worker_wg: Arc::new(WaitGroup::new()),
        final_detach: None,
    }
}

/// Sends `res` on `result_chk_tx`, returning `true` if `exit_rx` fired before send completed.
// go: ParallelNestedLoopApplyExec.putResult L1 [M-CH]
async fn put_result(
    result_chk_tx: &mpsc::Sender<ApplyResult>,
    exit_rx: &mut watch::Receiver<bool>,
    chk: Option<Chunk>,
    err: Option<Error>,
) -> bool {
    if *exit_rx.borrow() {
        return true;
    }
    tokio::select! {
        biased;
        _ = exit_rx.changed() => true,
        res = result_chk_tx.send(ApplyResult { chk, err }) => res.is_err(),
    }
}

/// Logs a recovered worker panic and forwards the error to `result_chk_tx`.
// go: ParallelNestedLoopApplyExec.handleWorkerPanic L2 (called from catch_unwind_future on panic; WaitGroup guard drops in caller [M-PANIC, M-WG])
async fn handle_worker_panic(
    payload: Box<dyn std::any::Any + Send>,
    bt: Option<String>,
    result_chk_tx: &mpsc::Sender<ApplyResult>,
    exit_rx: &mut watch::Receiver<bool>,
) {
    let err = get_recover_error(payload);
    let stack = bt.as_deref().unwrap_or("");
    tidb_base::log_error!(
        "parallel nested loop join worker panicked",
        "error" => &err,
        "stack" => stack
    );
    let _ = put_result(result_chk_tx, exit_rx, None, Some(err)).await;
}

// go: ParallelNestedLoopApplyExec.outerWorker L2 (tracks outer chunks via TrackedOuterChunk; panic recovery via catch_unwind_future [M-GO, M-PANIC, M-CH])
async fn outer_worker_task(
    mut outer_exec: Box<dyn Executor>,
    ctx: ExecCtx,
    shared: Arc<SharedState>,
    outer_list_tracker: Arc<Tracker>,
    outer_row_tx: mpsc::Sender<OuterRowMsg>,
    result_chk_tx: mpsc::Sender<ApplyResult>,
    mut exit_rx: watch::Receiver<bool>,
) -> Box<dyn Executor> {
    let body = async {
        let mut selected = Vec::with_capacity(chunk::InitialCapacity);
        let mut rpn = RpnState::default();
        loop {
            if *exit_rx.borrow() {
                return;
            }
            let mut chk = exec::try_new_cache_chunk(outer_exec.as_ref());
            if let Err(err) = exec::next(&ctx, outer_exec.as_mut(), &mut chk).await {
                let _ = put_result(&result_chk_tx, &mut exit_rx, None, Some(err)).await;
                return;
            }
            if chk.num_rows() == 0 {
                // Closing outer_row_tx happens when this task drops it on return.
                return;
            }
            selected = match vectorized_filter(
                &*shared.apply_ctx.eval_ctx,
                &ctx.eval_state,
                &mut rpn,
                shared.apply_ctx.enable_vectorized_expression,
                &shared.outer_filter,
                &mut chk,
                std::mem::take(&mut selected),
            ) {
                Ok(s) => s,
                Err(err) => {
                    let _ = put_result(&result_chk_tx, &mut exit_rx, None, Some(err)).await;
                    return;
                }
            };
            let mem_bytes = chk.memory_usage();
            if let Err(err) = outer_list_tracker.consume(mem_bytes) {
                let _ = put_result(&result_chk_tx, &mut exit_rx, None, Some(err)).await;
                return;
            }
            let tracked = Arc::new(TrackedOuterChunk {
                chunk: chk,
                mem_bytes,
                tracker: Arc::clone(&outer_list_tracker),
            });
            for (row_idx, &is_sel) in selected.iter().enumerate().take(tracked.chunk.num_rows()) {
                let msg = OuterRowMsg {
                    chunk: Arc::clone(&tracked),
                    row_idx,
                    selected: is_sel,
                };
                tokio::select! {
                    biased;
                    _ = exit_rx.changed() => return,
                    res = outer_row_tx.send(msg) => {
                        if res.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    };

    if let Err((payload, bt)) = tidb_base::panic_guard::catch_unwind_future(body).await {
        handle_worker_panic(payload, bt, &result_chk_tx, &mut exit_rx).await;
    }
    drop(outer_row_tx);
    outer_exec
}

/// Fetches the next selected outer row for one inner worker.
// go: ParallelNestedLoopApplyExec.fetchNextOuterRow L2 (returns Option<(Arc<TrackedOuterChunk>, usize)> instead of *chunk.Row [M-ROW, M-CH])
async fn fetch_next_outer_row(
    worker: &mut ParallelApplyInnerWorker,
    outer: bool,
    outer_row_rx: &Arc<AsyncMutex<mpsc::Receiver<OuterRowMsg>>>,
    exit_rx: &mut watch::Receiver<bool>,
    req: &mut Chunk,
) -> (Option<(Arc<TrackedOuterChunk>, usize)>, bool) {
    loop {
        if *exit_rx.borrow() {
            return (None, true);
        }
        let msg = {
            let mut rx = tokio::select! {
                biased;
                _ = exit_rx.changed() => return (None, true),
                guard = outer_row_rx.lock() => guard,
            };
            tokio::select! {
                biased;
                _ = exit_rx.changed() => return (None, true),
                item = rx.recv() => item,
            }
        };
        let Some(msg) = msg else {
            return (None, false);
        };
        if !msg.selected {
            if outer {
                let row = msg.chunk.chunk.get_row(msg.row_idx);
                worker.joiner.on_miss_match(false, row, req);
                if req.is_full() {
                    return (None, false);
                }
            }
            continue;
        }
        return (Some((msg.chunk, msg.row_idx)), false);
    }
}

/// Fetches all inner rows for `worker.active_outer` (consulting `ApplyCache` if enabled).
// go: ParallelNestedLoopApplyExec.fetchAllInners L2 (isolated EvalState per worker [N4 §3.4, rule 9]; closes inner_exec on every path [M-DEFER])
async fn fetch_all_inners_for_worker(
    worker: &mut ParallelApplyInnerWorker,
    ctx: &ExecCtx,
    shared: &SharedState,
) -> Result<EvalState, Error> {
    let (inner_eval_state, key) = {
        let (outer_chk, row_idx) = worker
            .active_outer
            .as_ref()
            .expect("active_outer set before fetch_all_inners");
        let outer_row = outer_chk.chunk.get_row(*row_idx);
        bind_outer_row_and_encode_key(
            &ctx.eval_state,
            &worker.cor_cols,
            outer_row,
            &ctx.stmt,
            shared.use_cache,
        )?
    };

    if shared.use_cache {
        shared.cache_access_counter.fetch_add(1, Ordering::Relaxed);
        let cache = shared.cache.as_ref().expect("cache initialized");
        if let Some(cached) = cache.get(&key)? {
            shared.cache_hit_counter.fetch_add(1, Ordering::Relaxed);
            worker.active_inner_list = Some(cached);
            return Ok(inner_eval_state);
        }
    }

    let child_ctx = ctx.with_eval_state(inner_eval_state.clone());
    if let Err(err) = exec::open(&child_ctx, worker.inner_exec.as_mut()).await {
        tidb_base::terror::log(exec::close(worker.inner_exec.as_mut()).await.err().as_ref());
        return Err(err);
    }

    // Release active reference so reusable_inner_list can be reused in place when uncached.
    worker.active_inner_list = None;
    let inner_types: Vec<_> = exec::ret_types(worker.inner_exec.as_ref())
        .iter()
        .map(|f| (**f).clone())
        .collect();
    let mut target_list = if shared.use_cache {
        // Create a fresh unattached List (memory tracked by ApplyCache on Set, matching Go parallel_apply.go:315).
        new_list(inner_types, shared.init_cap, shared.max_chunk_size)
    } else {
        let mut list = match worker.reusable_inner_list.take().and_then(Arc::into_inner) {
            Some(l) => l,
            None => {
                let tracker = Arc::clone(
                    worker
                        .inner_list_tracker
                        .as_ref()
                        .expect("inner_list_tracker initialized"),
                );
                new_list_with_mem_tracker(
                    inner_types,
                    shared.init_cap,
                    shared.max_chunk_size,
                    tracker,
                )
            }
        };
        if let Err(err) = list.reset() {
            tidb_base::terror::log(exec::close(worker.inner_exec.as_mut()).await.err().as_ref());
            return Err(err);
        }
        list
    };

    let fetch_res: Result<(), Error> = async {
        let inner_chunk = worker
            .inner_chunk
            .as_mut()
            .expect("inner_chunk initialized");
        loop {
            exec::next(&child_ctx, worker.inner_exec.as_mut(), inner_chunk).await?;
            if inner_chunk.num_rows() == 0 {
                return Ok(());
            }
            filter_and_append_inner_chunk(
                &shared.apply_ctx,
                &child_ctx.eval_state,
                &mut worker.rpn,
                &worker.inner_filter,
                inner_chunk,
                &mut worker.inner_selected,
                &mut target_list,
            )?;
        }
    }
    .await;

    tidb_base::terror::log(exec::close(worker.inner_exec.as_mut()).await.err().as_ref());
    fetch_res?;

    let arc_list = Arc::new(target_list);
    if shared.use_cache {
        let cache = shared.cache.as_ref().expect("cache initialized");
        let _ = cache.set(key, Arc::clone(&arc_list))?;
    } else {
        worker.reusable_inner_list = Some(Arc::clone(&arc_list));
    }
    worker.active_inner_list = Some(arc_list);
    Ok(inner_eval_state)
}

/// Fills one output chunk for an inner worker.
// go: ParallelNestedLoopApplyExec.fillInnerChunk L2 (uses ListCursor + TrackedOuterChunk [M-ROW])
async fn fill_inner_chunk(
    worker: &mut ParallelApplyInnerWorker,
    ctx: &ExecCtx,
    shared: &SharedState,
    outer_row_rx: &Arc<AsyncMutex<mpsc::Receiver<OuterRowMsg>>>,
    exit_rx: &mut watch::Receiver<bool>,
    req: &mut Chunk,
) -> Result<(), Error> {
    req.reset();
    loop {
        if worker.inner_exhausted() {
            if let Some((outer_chk, row_idx)) = &worker.active_outer
                && !worker.has_match
            {
                let row = outer_chk.chunk.get_row(*row_idx);
                worker.joiner.on_miss_match(worker.has_null, row, req);
            }
            worker.active_outer = None;
            if req.is_full() {
                return Ok(());
            }

            let (next_outer, exit) =
                fetch_next_outer_row(worker, shared.outer, outer_row_rx, exit_rx, req).await;
            if exit || req.is_full() || next_outer.is_none() {
                return Ok(());
            }
            worker.active_outer = next_outer;
            worker.has_match = false;
            worker.has_null = false;

            let inner_eval_state = fetch_all_inners_for_worker(worker, ctx, shared).await?;
            let list = worker
                .active_inner_list
                .as_ref()
                .expect("fetch_all_inners populated active_inner_list");
            worker.inner_cursor = ListCursor::begin(list);
            worker.joiner.set_eval_state(inner_eval_state);
        }

        let (matched, is_null) = {
            let (outer_chk, row_idx) = worker
                .active_outer
                .as_ref()
                .expect("active_outer set before matching");
            let outer_row = outer_chk.chunk.get_row(*row_idx);
            let list = worker
                .active_inner_list
                .as_ref()
                .expect("active_inner_list set before matching");
            let mut iter = ListCursorIter::new(list, &mut worker.inner_cursor);
            worker
                .joiner
                .try_to_match_inners(outer_row, &mut iter, req)?
        };
        worker.has_match = worker.has_match || matched;
        worker.has_null = worker.has_null || is_null;

        if req.is_full() {
            return Ok(());
        }
    }
}

// go: ParallelNestedLoopApplyExec.innerWorker L2 (panic recovery via catch_unwind_future [M-GO, M-PANIC, M-CH])
async fn inner_worker_task(
    mut worker: ParallelApplyInnerWorker,
    ctx: ExecCtx,
    shared: Arc<SharedState>,
    free_chk_rx: Arc<AsyncMutex<mpsc::Receiver<Chunk>>>,
    outer_row_rx: Arc<AsyncMutex<mpsc::Receiver<OuterRowMsg>>>,
    result_chk_tx: mpsc::Sender<ApplyResult>,
    mut exit_rx: watch::Receiver<bool>,
) -> ParallelApplyInnerWorker {
    let body = async {
        loop {
            if *exit_rx.borrow() {
                return;
            }
            let chk = {
                let mut rx = tokio::select! {
                    biased;
                    _ = exit_rx.changed() => return,
                    guard = free_chk_rx.lock() => guard,
                };
                tokio::select! {
                    biased;
                    _ = exit_rx.changed() => return,
                    item = rx.recv() => item,
                }
            };
            let Some(mut chk) = chk else {
                return;
            };
            match fill_inner_chunk(
                &mut worker,
                &ctx,
                &shared,
                &outer_row_rx,
                &mut exit_rx,
                &mut chk,
            )
            .await
            {
                Ok(()) => {
                    if chk.num_rows() == 0 {
                        // No more data, this worker can exit.
                        return;
                    }
                    if put_result(&result_chk_tx, &mut exit_rx, Some(chk), None).await {
                        return;
                    }
                }
                Err(err) => {
                    let _ = put_result(&result_chk_tx, &mut exit_rx, None, Some(err)).await;
                    return;
                }
            }
        }
    };

    if let Err((payload, bt)) = tidb_base::panic_guard::catch_unwind_future(body).await {
        handle_worker_panic(payload, bt, &result_chk_tx, &mut exit_rx).await;
    }
    worker.active_outer = None;
    worker.active_inner_list = None;
    worker
}

// go: ParallelNestedLoopApplyExec.notifyWorker L2 (awaits WaitGroup then sends None sentinel; panic recovery via catch_unwind_future [M-WG, M-CH, M-PANIC])
async fn notify_worker_task(
    worker_wg: Arc<WaitGroup>,
    result_chk_tx: mpsc::Sender<ApplyResult>,
    mut exit_rx: watch::Receiver<bool>,
) {
    let body = async {
        worker_wg.wait().await;
        let _ = put_result(&result_chk_tx, &mut exit_rx, None, None).await;
    };
    if let Err((payload, bt)) = tidb_base::panic_guard::catch_unwind_future(body).await {
        handle_worker_panic(payload, bt, &result_chk_tx, &mut exit_rx).await;
    }
}

impl ParallelNestedLoopApplyExec {
    /// Spawns outer, inner, and notify tasks on the first `Next` call.
    // go-part: ParallelNestedLoopApplyExec.Next L2 (spawns worker tasks on ExecPool / tokio [M-GO, M-CH])
    fn start(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if ctx.pool.is_none() && tokio::runtime::Handle::try_current().is_err() {
            return Err(Error::plain(
                "the parallel apply executor needs a tokio runtime to run its tasks",
            ));
        }
        if self.inner_workers.is_empty() {
            return Err(Error::plain(
                "internal error: parallel apply executor requires at least one inner worker",
            ));
        }
        if self.inner_workers.iter().any(Option::is_none) {
            return Err(Error::plain(
                "internal error: a parallel apply worker did not come back from its task",
            ));
        }
        let mut children = self.base.meta.take_all_children();
        if children.is_empty() {
            return Err(Error::plain(
                "internal error: parallel apply executor missing outer child",
            ));
        }
        let outer_exec = children.remove(0);

        let (free_chk_tx, free_chk_rx) = mpsc::channel::<Chunk>(self.concurrency);
        let (result_chk_tx, result_chk_rx) = mpsc::channel::<ApplyResult>(self.concurrency + 1);
        let (outer_row_tx, outer_row_rx) = mpsc::channel::<OuterRowMsg>(self.concurrency.max(1));
        let (exit_tx, exit_rx) = watch::channel(false);

        for _ in 0..self.concurrency {
            let chk = exec::new_first_chunk(self);
            let _ = free_chk_tx.try_send(chk);
        }

        let free_chk_rx = Arc::new(AsyncMutex::new(free_chk_rx));
        let outer_row_rx = Arc::new(AsyncMutex::new(outer_row_rx));

        let shared = Arc::new(SharedState {
            apply_ctx: self.apply_ctx.clone(),
            outer_filter: self.outer_filter.clone(),
            outer: self.outer,
            use_cache: self.use_cache,
            cache: self.cache.clone(),
            cache_hit_counter: Arc::clone(&self.cache_hit_counter),
            cache_access_counter: Arc::clone(&self.cache_access_counter),
            init_cap: self.init_cap().max(0) as usize,
            max_chunk_size: self.max_chunk_size().max(0) as usize,
        });

        let share = Arc::clone(
            self.final_detach
                .as_ref()
                .expect("ParallelNestedLoopApplyExec.Open initialized final_detach"),
        );
        let outer_list_tracker = Arc::clone(
            self.outer_list_tracker
                .as_ref()
                .expect("ParallelNestedLoopApplyExec.Open initialized outer_list_tracker"),
        );

        let mut tasks = ParallelApplyTasks::default();

        let outer_handle = run_in(
            ctx,
            &self.worker_wg,
            "parallel apply outer worker",
            OwnedTask::new(
                outer_worker_task(
                    outer_exec,
                    ctx.clone(),
                    Arc::clone(&shared),
                    outer_list_tracker,
                    outer_row_tx,
                    result_chk_tx.clone(),
                    exit_rx.clone(),
                ),
                Some(Arc::clone(&share)),
            ),
        );
        tasks.aborts.push(outer_handle.abort_handle());
        tasks.outer = Some(outer_handle);

        for slot in &mut self.inner_workers {
            let worker = slot.take().expect("checked above");
            let h = run_in(
                ctx,
                &self.worker_wg,
                "parallel apply inner worker",
                OwnedTask::new(
                    inner_worker_task(
                        worker,
                        ctx.clone(),
                        Arc::clone(&shared),
                        Arc::clone(&free_chk_rx),
                        Arc::clone(&outer_row_rx),
                        result_chk_tx.clone(),
                        exit_rx.clone(),
                    ),
                    Some(Arc::clone(&share)),
                ),
            );
            tasks.aborts.push(h.abort_handle());
            tasks.inners.push(h);
        }

        // Notify task waits on worker_wg (does not add itself to worker_wg).
        let notify_wg = Arc::new(WaitGroup::new());
        let notify_handle = run_in(
            ctx,
            &notify_wg,
            "parallel apply notify worker",
            OwnedTask::new(
                notify_worker_task(Arc::clone(&self.worker_wg), result_chk_tx, exit_rx),
                Some(share),
            ),
        );
        tasks.aborts.push(notify_handle.abort_handle());
        tasks.notify = Some(notify_handle);

        self.run = Some(RunState {
            free_chk_tx,
            result_chk_rx,
            exit_tx,
            tasks,
        });
        Ok(())
    }
}

#[async_trait]
impl Executor for ParallelNestedLoopApplyExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ParallelNestedLoopApplyExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor interface.
    // go: ParallelNestedLoopApplyExec.Open L2 (opens outerExec; sets up FinalDetach, trackers, inner workers and ApplyCache [N3 §3.5, N4 §3.4])
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        {
            let outer_exec = self.base.meta.children(0);
            exec::open(ctx, outer_exec.as_mut()).await?;
        }
        self.started.store(false, Ordering::SeqCst);
        self.drained.store(false, Ordering::SeqCst);
        self.cache_hit_counter.store(0, Ordering::SeqCst);
        self.cache_access_counter.store(0, Ordering::SeqCst);
        self.stmt_runtime_stats_coll = ctx
            .stmt
            .runtime_stats_coll
            .clone()
            .or_else(|| self.apply_ctx.stmt_runtime_stats_coll.clone());

        if let Some(old) = self.final_detach.take() {
            let _ = old.zero_and_detach();
            old.leave_attached();
        }
        let mem_tracker = new_tracker(self.base.meta.id(), -1);
        if let Some(stmt_tracker) = ctx
            .stmt
            .mem_tracker
            .as_ref()
            .or(self.apply_ctx.stmt_mem_tracker.as_ref())
        {
            mem_tracker.attach_to(stmt_tracker)?;
        }
        // Install FinalDetach immediately after attach_to so mid-Open errors cannot leak mem_tracker.
        self.final_detach = Some(Arc::new(FinalDetach::new(
            vec![Arc::clone(&mem_tracker)],
            None,
        )));
        self.mem_tracker = Some(Arc::clone(&mem_tracker));

        let outer_list_tracker = new_tracker(LabelForOuterList, -1);
        outer_list_tracker.attach_to(&mem_tracker)?;
        self.outer_list_tracker = Some(outer_list_tracker);

        let init_cap = self.init_cap().max(0) as usize;
        let max_chunk_size = self.max_chunk_size().max(0) as usize;
        for slot in &mut self.inner_workers {
            if let Some(w) = slot.as_mut() {
                w.reset_for_open(
                    ctx.eval_state.clone(),
                    &mem_tracker,
                    init_cap,
                    max_chunk_size,
                )?;
            }
        }

        if self.use_cache {
            let cache = Arc::new(new_apply_cache(self.apply_ctx.mem_quota_apply_cache)?);
            cache.get_mem_tracker().attach_to(&mem_tracker)?;
            self.cache = Some(cache);
        } else {
            self.cache = None;
        }
        Ok(())
    }

    /// Next implements the Executor interface.
    // go: ParallelNestedLoopApplyExec.Next L1 [M-CH]
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if self.drained.load(Ordering::SeqCst) {
            req.reset();
            return Ok(());
        }

        if self
            .started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
            && let Err(err) = self.start(ctx)
        {
            self.started.store(false, Ordering::SeqCst);
            return Err(err);
        }

        let run = self
            .run
            .as_mut()
            .expect("started == true implies run is Some");
        let Some(res) = run.result_chk_rx.recv().await else {
            req.reset();
            self.drained.store(true, Ordering::SeqCst);
            return Ok(());
        };
        if let Some(err) = res.err {
            return Err(err);
        }
        let Some(mut chk) = res.chk else {
            req.reset();
            self.drained.store(true, Ordering::SeqCst);
            return Ok(());
        };
        req.swap_columns(&mut chk);
        let _ = run.free_chk_tx.send(chk).await;
        Ok(())
    }

    /// Close implements the Executor interface.
    // go: ParallelNestedLoopApplyExec.Close L2 (signals exit, awaits all tasks, restores outer_exec and inner_workers, registers ConcurrencyInfo("Concurrency", concurrency) [M-WG, M-CH])
    async fn close(&mut self) -> Result<(), Error> {
        self.mem_tracker = None;
        self.outer_list_tracker = None;
        self.cache = None;

        let mut join_err: Option<Error> = None;
        if self.started.swap(false, Ordering::SeqCst)
            && let Some(mut run) = self.run.take()
        {
            run.exit_tx.send_replace(true);
            // Close receiver after signaling exit so workers do not stall waiting on sends.
            run.result_chk_rx.close();
            if let Some(h) = run.tasks.notify.take()
                && let Err(e) = h.await
                && join_err.is_none()
            {
                join_err = Some(Error::plain(format!(
                    "parallel apply notify worker failed: {e}"
                )));
            }
            if let Some(h) = run.tasks.outer.take() {
                match h.await {
                    Ok(owned) => {
                        self.base.meta.set_all_children(vec![owned.into_value()]);
                    }
                    Err(e) if join_err.is_none() => {
                        join_err = Some(Error::plain(format!(
                            "parallel apply outer worker failed: {e}"
                        )));
                    }
                    Err(_) => {}
                }
            }
            for (i, h) in run.tasks.inners.drain(..).enumerate() {
                match h.await {
                    Ok(owned) => {
                        if i < self.inner_workers.len() {
                            self.inner_workers[i] = Some(owned.into_value());
                        }
                    }
                    Err(e) if join_err.is_none() => {
                        join_err = Some(Error::plain(format!(
                            "parallel apply inner worker {i} failed: {e}"
                        )));
                    }
                    Err(_) => {}
                }
            }
        }

        for slot in &mut self.inner_workers {
            if let Some(w) = slot.as_mut() {
                w.reusable_inner_list = None;
                w.active_inner_list = None;
                w.active_outer = None;
                w.inner_list_tracker = None;
            }
        }

        // All worker tasks have finished and dropped their allocations: zero and detach tracker.
        if let Some(fd) = self.final_detach.take() {
            let _ = fd.zero_and_detach();
            fd.leave_attached();
        }

        // Wait for all workers to finish before Close() is called to avoid data races.
        let err = if self.base.meta.children_len() > 0 {
            let outer_exec = self.base.meta.children(0);
            exec::close(outer_exec.as_mut()).await
        } else {
            Ok(())
        };

        if self.base.stats.runtime_stats().is_some()
            && let Some(coll) = &self.stmt_runtime_stats_coll
        {
            let runtime_stats = build_apply_runtime_stats(
                self.use_cache,
                self.cache_hit_counter.load(Ordering::Relaxed),
                self.cache_access_counter.load(Ordering::Relaxed),
                "Concurrency",
                self.concurrency as i64,
            );
            coll.register_stats(self.base.meta.id() as i64, Box::new(runtime_stats));
        }

        err.and_then(|()| match join_err {
            Some(e) => Err(e),
            None => Ok(()),
        })
    }
}
