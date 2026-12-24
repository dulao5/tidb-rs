//! go-file: pkg/executor/unionexec/union.go
//!
//! `UnionExec` (D09.5 / set operations): pulls all children's results concurrently using up to
//! `tidb_executor_concurrency` (`union_concurrency()`) worker tasks and streams chunks to the
//! parent via `result_pool` with chunk reuse through per-worker `resource_pools`.
//!
//! Concurrency mapping (M-GO, M-CH, M-LOCK, M-WG, M-PANIC):
//! - `finished` (closed by `Close`) is a `watch` channel set to `true`;
//! - each worker pulls `(child_id, Box<dyn Executor>)` from a shared `VecDeque` guarded by a
//!   `parking_lot::Mutex` (never held across `.await`), opens and drains the child, and hands
//!   every processed child back through its `JoinHandle` so `next` (at EOF) and `close`
//!   restore all children into `BaseExecutorV2` in original order and close only opened ones;
//! - `result_pool` closes automatically once all workers finish and drop their senders.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, BaseExecutorV2, Executor};

/// `unionWorkerResult` stores the result for a union worker.
///
/// `src` is used for Chunk reuse: after pulling a result from `result_pool`, the main thread
/// returns a valid unused Chunk to `src` so the corresponding `result_puller` can continue.
struct UnionWorkerResult {
    chk: Option<Chunk>,
    err: Option<Error>,
    src: mpsc::Sender<Chunk>,
}

/// Child executor with its original index and whether `open` was attempted on it.
type TrackedChild = (usize, Box<dyn Executor>, bool);

/// Shared work queue of unopened `(child_id, child_exec)` pairs pulled by `result_puller` tasks.
type ChildQueue = Arc<parking_lot::Mutex<VecDeque<(usize, Box<dyn Executor>)>>>;

/// `UnionExec` pulls all its children's results concurrently and returns them directly.
pub struct UnionExec {
    pub(crate) base: BaseExecutorV2,
    pub(crate) concurrency: usize,

    stop_fetch_data: Arc<AtomicBool>,
    finished_tx: Option<watch::Sender<bool>>,
    result_rx: Option<mpsc::Receiver<UnionWorkerResult>>,
    child_queue: Option<ChildQueue>,
    worker_handles: Vec<JoinHandle<Vec<TrackedChild>>>,
    opened_children: Vec<bool>,
    initialized: bool,
}

impl UnionExec {
    // glue: constructor for ExecutorBuilder::build_union_all
    pub fn new(base: BaseExecutorV2, concurrency: usize) -> Self {
        Self {
            base,
            concurrency,
            stop_fetch_data: Arc::new(AtomicBool::new(false)),
            finished_tx: None,
            result_rx: None,
            child_queue: None,
            worker_handles: Vec::new(),
            opened_children: Vec::new(),
            initialized: false,
        }
    }

    // go: UnionExec.initialize L1 [M-GO, M-CH, M-WG]
    fn initialize(&mut self, ctx: &ExecCtx) {
        let children = self.base.meta.take_all_children();
        let num_children = children.len();
        self.opened_children = vec![false; num_children];
        if num_children == 0 {
            let (_tx, rx) = mpsc::channel(1);
            self.result_rx = Some(rx);
            return;
        }
        let concurrency = self.concurrency.max(1).min(num_children);
        self.concurrency = concurrency;

        let mut initial_chunks = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            initial_chunks.push(exec::new_first_chunk(children[0].as_ref()));
        }

        let queue: VecDeque<(usize, Box<dyn Executor>)> =
            children.into_iter().enumerate().collect();
        let child_queue = Arc::new(parking_lot::Mutex::new(queue));
        self.child_queue = Some(Arc::clone(&child_queue));

        let (result_tx, result_rx) = mpsc::channel(concurrency);
        self.result_rx = Some(result_rx);

        let finished_rx_base = self
            .finished_tx
            .as_ref()
            .expect("UnionExec::open must run before initialize")
            .subscribe();

        self.worker_handles.clear();
        self.worker_handles.reserve(concurrency);
        for chk in initial_chunks {
            let (res_tx, res_rx) = mpsc::channel(1);
            res_tx
                .try_send(chk)
                .expect("fresh resource pool channel has capacity 1");
            let task = result_puller(
                ctx.clone(),
                Arc::clone(&child_queue),
                Arc::clone(&self.stop_fetch_data),
                finished_rx_base.clone(),
                res_tx,
                res_rx,
                result_tx.clone(),
            );
            self.worker_handles
                .push(spawn(ctx, "UnionResultPuller", task));
        }
        // Dropping `result_tx` here ensures `result_rx` closes once all worker tasks exit
        // (equivalent to Go's `waitAllFinished`).
    }

    /// Joins all worker tasks and restores all children into `self.base.meta` in original
    /// index order, updating `self.opened_children`. Safe to call multiple times (no-op once
    /// workers have been joined and `child_queue` drained).
    // go: UnionExec.waitAllFinished L2 (M-WG: joins worker handles and restores children; dropping result_tx closes result_rx once all workers exit)
    async fn join_and_restore_children(&mut self) {
        if self.worker_handles.is_empty() && self.child_queue.is_none() {
            return;
        }
        let mut recovered: Vec<TrackedChild> = Vec::new();
        for handle in self.worker_handles.drain(..) {
            if let Ok(mut items) = handle.await {
                recovered.append(&mut items);
            }
        }
        if let Some(queue) = self.child_queue.take() {
            let mut guard = queue.lock();
            while let Some((id, child)) = guard.pop_front() {
                recovered.push((id, child, false));
            }
        }
        recovered.sort_by_key(|(id, _, _)| *id);
        let mut restored = Vec::with_capacity(recovered.len());
        for (id, child, opened) in recovered {
            if id < self.opened_children.len() {
                self.opened_children[id] = opened;
            }
            restored.push(child);
        }
        if !restored.is_empty() {
            self.base.meta.set_all_children(restored);
        }
    }
}

impl Drop for UnionExec {
    // glue: signal workers to stop if UnionExec is dropped without Close
    fn drop(&mut self) {
        self.stop_fetch_data.store(true, Ordering::Release);
        if let Some(tx) = self.finished_tx.take() {
            let _ = tx.send(true);
        }
    }
}

// go: UnionExec.resultPuller L1 [M-GO, M-CH, M-PANIC]
async fn result_puller(
    ctx: ExecCtx,
    child_queue: ChildQueue,
    stop_fetch_data: Arc<AtomicBool>,
    mut finished_rx: watch::Receiver<bool>,
    res_tx: mpsc::Sender<Chunk>,
    mut res_rx: mpsc::Receiver<Chunk>,
    result_tx: mpsc::Sender<UnionWorkerResult>,
) -> Vec<TrackedChild> {
    let mut returned: Vec<TrackedChild> = Vec::new();
    let mut in_flight: Option<TrackedChild> = None;

    let run = tidb_base::panic_guard::catch_unwind_future(result_puller_loop(
        &ctx,
        &child_queue,
        &stop_fetch_data,
        &mut finished_rx,
        &res_tx,
        &mut res_rx,
        &result_tx,
        &mut returned,
        &mut in_flight,
    ))
    .await;

    if let Some(child) = in_flight.take() {
        returned.push(child);
    }

    if let Err((payload, backtrace)) = run {
        let msg = payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_else(|| "panic".to_owned());
        let stack = backtrace.unwrap_or_else(|| {
            tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture())
        });
        tidb_base::log_warn!(
            "resultPuller panicked",
            "recover" => &msg,
            "stack" => &stack,
        );
        stop_fetch_data.store(true, Ordering::Release);
        let err_res = UnionWorkerResult {
            chk: None,
            err: Some(Error::plain(msg)),
            src: res_tx.clone(),
        };
        let _ = send_result(err_res, &result_tx, &mut finished_rx).await;
    }

    returned
}

// go-part: UnionExec.resultPuller
#[allow(clippy::too_many_arguments)]
async fn result_puller_loop(
    ctx: &ExecCtx,
    child_queue: &ChildQueue,
    stop_fetch_data: &Arc<AtomicBool>,
    finished_rx: &mut watch::Receiver<bool>,
    res_tx: &mpsc::Sender<Chunk>,
    res_rx: &mut mpsc::Receiver<Chunk>,
    result_tx: &mpsc::Sender<UnionWorkerResult>,
    returned: &mut Vec<TrackedChild>,
    in_flight: &mut Option<TrackedChild>,
) {
    loop {
        if stop_fetch_data.load(Ordering::Acquire) || *finished_rx.borrow() {
            return;
        }
        let next_child = {
            let mut guard = child_queue.lock();
            guard.pop_front()
        };
        let Some((child_id, child)) = next_child else {
            return;
        };
        if stop_fetch_data.load(Ordering::Acquire) || *finished_rx.borrow() {
            returned.push((child_id, child, false));
            return;
        }
        *in_flight = Some((child_id, child, true));
        let open_res = {
            let (_, ch, _) = in_flight.as_mut().expect("in_flight child");
            exec::open(ctx, ch.as_mut()).await
        };
        if let Err(err) = open_res {
            stop_fetch_data.store(true, Ordering::Release);
            let res = UnionWorkerResult {
                chk: None,
                err: Some(err),
                src: res_tx.clone(),
            };
            let _ = send_result(res, result_tx, finished_rx).await;
            return;
        }

        loop {
            if stop_fetch_data.load(Ordering::Acquire) {
                return;
            }
            let mut chk = tokio::select! {
                biased;
                _ = wait_finished(finished_rx) => return,
                maybe_chk = res_rx.recv() => match maybe_chk {
                    Some(c) => c,
                    None => return,
                },
            };
            let next_res = {
                let (_, ch, _) = in_flight.as_mut().expect("in_flight child");
                exec::next(ctx, ch.as_mut(), &mut chk).await
            };
            if next_res.is_ok() && chk.num_rows() == 0 {
                let _ = res_tx.try_send(chk);
                break;
            }
            let had_err = next_res.is_err();
            let res = UnionWorkerResult {
                chk: Some(chk),
                err: next_res.err(),
                src: res_tx.clone(),
            };
            if !send_result(res, result_tx, finished_rx).await {
                return;
            }
            if had_err {
                stop_fetch_data.store(true, Ordering::Release);
                return;
            }
        }
        if let Some(done_child) = in_flight.take() {
            returned.push(done_child);
        }
    }
}

// go: UnionExec.sendResult L1 [M-CH]
async fn send_result(
    result: UnionWorkerResult,
    result_tx: &mpsc::Sender<UnionWorkerResult>,
    finished_rx: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        _ = wait_finished(finished_rx) => false,
        send_res = result_tx.send(result) => send_res.is_ok(),
    }
}

// glue: watch receiver helper for `<-e.finished`
async fn wait_finished(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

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

#[async_trait]
impl Executor for UnionExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*unionexec.UnionExec"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    // glue: M-IFACE
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    // glue: M-IFACE
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    // go: UnionExec.Open L1 [M-GO, M-CH]
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.stop_fetch_data = Arc::new(AtomicBool::new(false));
        self.initialized = false;
        let (tx, _rx) = watch::channel(false);
        self.finished_tx = Some(tx);
        self.opened_children.clear();
        Ok(())
    }

    // go: UnionExec.Next L1 [M-CH]
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);
        if !self.initialized {
            self.initialize(ctx);
            self.initialized = true;
        }
        let Some(result) = self
            .result_rx
            .as_mut()
            .expect("result_rx initialized")
            .recv()
            .await
        else {
            // All workers have exited; restore children immediately so post-EOF callers such as
            // `agg_executor_tree_input_empty` see `all_children()`.
            self.join_and_restore_children().await;
            return Ok(());
        };
        if let Some(err) = result.err {
            return Err(err);
        }
        let mut chk = result.chk.expect("UnionWorkerResult chunk on Ok");
        if chk.num_cols() != req.num_cols() {
            return Err(Error::plain(format!(
                "Internal error: UnionExec chunk column count mismatch, req: {}, result: {}",
                req.num_cols(),
                chk.num_cols()
            )));
        }
        req.swap_columns(&mut chk);
        let _ = result.src.try_send(chk);
        Ok(())
    }

    // go: UnionExec.Close L1 [M-GO, M-CH, M-WG]
    async fn close(&mut self) -> Result<(), Error> {
        if let Some(tx) = self.finished_tx.take() {
            self.stop_fetch_data.store(true, Ordering::Release);
            let _ = tx.send(true);
        }
        if let Some(mut rx) = self.result_rx.take() {
            rx.close();
            while rx.recv().await.is_some() {}
        }
        self.join_and_restore_children().await;

        let mut first_err: Option<Error> = None;
        let opened = std::mem::take(&mut self.opened_children);
        let num_children = self.base.meta.children_len() as usize;
        for i in 0..num_children {
            if opened.get(i).copied().unwrap_or(false)
                && let Err(err) = exec::close(self.base.meta.children(i as isize).as_mut()).await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        self.initialized = false;
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn is_union_exec(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use tidb_base::Error;
    use tidb_base::mysql::TypeLonglong;
    use tidb_chunk::chunk::Chunk;
    use tidb_expression::{Column, Schema, new_schema};
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::field_type::new_field_type;

    use super::*;
    use crate::internal::exec::executor::{new_base_executor_v2, new_first_chunk};

    struct TestAcc;
    impl GlobalVarAccessor for TestAcc {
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

    fn int_schema() -> Schema {
        new_schema(vec![Arc::new(Column {
            unique_id: 1,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        })])
    }

    struct MockChild {
        base: BaseExecutorV2,
        batches: Vec<Vec<i64>>,
        pos: usize,
        fail_open: Option<String>,
        fail_next: Option<String>,
        opens: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Executor for MockChild {
        // glue: Go reflect.TypeOf(e).String() for Next tracing span name
        fn go_type_name(&self) -> &'static str {
            "*test.MockChild"
        }

        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
            self.opens.fetch_add(1, Ordering::SeqCst);
            self.pos = 0;
            if let Some(msg) = &self.fail_open {
                return Err(Error::plain(msg.clone()));
            }
            Ok(())
        }
        async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
            req.reset();
            if let Some(msg) = &self.fail_next {
                return Err(Error::plain(msg.clone()));
            }
            if self.pos >= self.batches.len() {
                return Ok(());
            }
            for &v in &self.batches[self.pos] {
                req.append_int64(0, v);
            }
            self.pos += 1;
            Ok(())
        }
        async fn close(&mut self) -> Result<(), Error> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn make_child(
        vars: &SessionVars,
        killer: &Arc<tidb_memory::sqlkiller::SqlKiller>,
        id: isize,
        batches: Vec<Vec<i64>>,
        fail_open: Option<&str>,
        fail_next: Option<&str>,
    ) -> (Box<dyn Executor>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let opens = Arc::new(AtomicUsize::new(0));
        let closes = Arc::new(AtomicUsize::new(0));
        let base = new_base_executor_v2(vars, killer, Some(int_schema()), id, Vec::new());
        let exec = Box::new(MockChild {
            base,
            batches,
            pos: 0,
            fail_open: fail_open.map(str::to_owned),
            fail_next: fail_next.map(str::to_owned),
            opens: Arc::clone(&opens),
            closes: Arc::clone(&closes),
        });
        (exec, opens, closes)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn union_exec_concurrent_reopen_and_restores_children() {
        let vars = SessionVars::new(Box::new(TestAcc));
        let ctx = ExecCtx::new(vars.stmt_ctx_arc());
        let killer = Arc::clone(&ctx.killer);

        let mut children = Vec::new();
        let mut opens = Vec::new();
        let mut closes = Vec::new();
        for i in 0..5i64 {
            let (c, o, cl) = make_child(
                &vars,
                &killer,
                i as isize + 1,
                vec![vec![i * 10 + 1, i * 10 + 2], vec![i * 10 + 3]],
                None,
                None,
            );
            children.push(c);
            opens.push(o);
            closes.push(cl);
        }
        let base = new_base_executor_v2(&vars, &killer, Some(int_schema()), 100, children);
        let mut union = UnionExec::new(base, 2);
        assert!(union.is_union_exec());

        // Run twice to verify re-openability (e.g. inner side of ApplyExec).
        for run in 1..=2usize {
            exec::open(&ctx, &mut union).await.unwrap();
            let mut chk = new_first_chunk(&union);
            let mut got = Vec::new();
            loop {
                exec::next(&ctx, &mut union, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                for r in 0..chk.num_rows() {
                    got.push(chk.get_row(r).get_int64(0));
                }
            }
            got.sort_unstable();
            let expected: Vec<i64> = (0..5)
                .flat_map(|i| [i * 10 + 1, i * 10 + 2, i * 10 + 3])
                .collect();
            assert_eq!(got, expected, "run {run}");
            // At EOF, all children are restored so `all_children()` is immediately visible.
            assert_eq!(union.all_children().len(), 5, "run {run}");
            exec::close(&mut union).await.unwrap();
            for i in 0..5 {
                assert_eq!(opens[i].load(Ordering::SeqCst), run);
                assert_eq!(closes[i].load(Ordering::SeqCst), run);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn union_exec_early_close_and_error_propagation() {
        let vars = SessionVars::new(Box::new(TestAcc));
        let ctx = ExecCtx::new(vars.stmt_ctx_arc());
        let killer = Arc::clone(&ctx.killer);

        // 1. Early close after first chunk (simulating LIMIT).
        let mut children = Vec::new();
        let mut counters = Vec::new();
        for i in 0..4i64 {
            let (c, o, cl) = make_child(
                &vars,
                &killer,
                i as isize + 1,
                vec![vec![i], vec![i + 100], vec![i + 200]],
                None,
                None,
            );
            children.push(c);
            counters.push((o, cl));
        }
        let base = new_base_executor_v2(&vars, &killer, Some(int_schema()), 200, children);
        let mut union = UnionExec::new(base, 2);
        exec::open(&ctx, &mut union).await.unwrap();
        let mut chk = new_first_chunk(&union);
        exec::next(&ctx, &mut union, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 1);
        exec::close(&mut union).await.unwrap();
        assert_eq!(union.all_children().len(), 4);
        for (o, cl) in &counters {
            assert_eq!(
                o.load(Ordering::SeqCst),
                cl.load(Ordering::SeqCst),
                "every opened child must be closed exactly once"
            );
        }

        // 2. Child open error propagates cleanly.
        let (c1, _, _) = make_child(&vars, &killer, 1, vec![], Some("boom open"), None);
        let base = new_base_executor_v2(&vars, &killer, Some(int_schema()), 201, vec![c1]);
        let mut union = UnionExec::new(base, 1);
        exec::open(&ctx, &mut union).await.unwrap();
        let mut chk = new_first_chunk(&union);
        let err = exec::next(&ctx, &mut union, &mut chk).await.unwrap_err();
        assert!(err.to_string().contains("boom open"), "{err}");
        exec::close(&mut union).await.unwrap();

        // 3. Child next error propagates cleanly.
        let (c2, _, _) = make_child(&vars, &killer, 2, vec![vec![1]], None, Some("boom next"));
        let base = new_base_executor_v2(&vars, &killer, Some(int_schema()), 202, vec![c2]);
        let mut union = UnionExec::new(base, 1);
        exec::open(&ctx, &mut union).await.unwrap();
        let mut chk = new_first_chunk(&union);
        let err = exec::next(&ctx, &mut union, &mut chk).await.unwrap_err();
        assert!(err.to_string().contains("boom next"), "{err}");
        exec::close(&mut union).await.unwrap();
    }
}
