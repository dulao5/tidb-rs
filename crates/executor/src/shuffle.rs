//! go-file: pkg/executor/shuffle.go
//!
//! `ShuffleExec`, `ShuffleReceiver`, `shuffleWorker`, and the hash/range partition splitters
//! (block D12.10).
//!
//! Concurrency mapping (M-GO, M-CH, M-WG, M-PANIC):
//! - Go's `finishCh` (`chan struct{}`) is a `tokio::sync::watch::Sender<bool>` set to `true`
//!   in `Close` (and `Drop`).
//! - Each `ShuffleReceiverExec` shares a `parking_lot::Mutex<Option<ReceiverChannels>>` handle
//!   with its owning `ShuffleWorker` so `ShuffleExec::open` can wire fresh bounded `mpsc`
//!   channels on every `Open` without unsafe pointers.
//! - Every spawned `fetch_data_and_split` and `shuffle_worker_run` task owns its executors and
//!   returns them via its `JoinHandle` so `Close` restores and closes every `DataSource` and
//!   every worker `child_exec`, matching Go's `Close` contract.
//! - Panics in worker and splitter tasks are caught via `catch_unwind_future` and reported on
//!   `output_tx` (`recovery_shuffle_exec`), matching Go's deferred `recover()`.

use std::any::Any;
use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::gostd::time::Location;
use tidb_chunk::chunk::Chunk;
use tidb_execdetails::execdetails::{
    ConcurrencyInfo, RuntimeStatsColl, RuntimeStatsWithConcurrencyInfo,
};
use tidb_expression::ExprRef;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_sessionctx::errctx::Context as ErrCtx;
use tidb_sessionctx::exprctx::EvalContextRef;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::aggregate::agg_util::{get_group_key, murmur3_sum32};
use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};
use crate::internal::vecgroupchecker::VecGroupChecker;
use crate::internal::vecgroupchecker::vec_group_checker::new_vec_group_checker;
use crate::sortexec::sort_util::get_recover_error;

/// Channels handed from `ShuffleExec::open` to a `ShuffleReceiverExec`.
pub(crate) struct ReceiverChannels {
    input_rx: mpsc::Receiver<Chunk>,
    input_holder_tx: mpsc::Sender<Chunk>,
    finish_rx: watch::Receiver<bool>,
}

/// Shared slot between `ShuffleWorker` and its leaf `ShuffleReceiverExec` (safe replacement for
/// Go's `unsafe.Pointer` receiver wiring).
pub(crate) type ReceiverChannelSlot = Arc<Mutex<Option<ReceiverChannels>>>;

/// Per-worker channel endpoints held by `fetch_data_and_split` for one `DataSource`.
struct DataSourceWorkerChan {
    input_tx: mpsc::Sender<Chunk>,
    input_holder_rx: mpsc::Receiver<Chunk>,
}

struct ShuffleOutput {
    chk: Option<Chunk>,
    err: Option<Error>,
    give_back_tx: Option<mpsc::Sender<Chunk>>,
}

/// Handle returned by a `fetch_data_and_split` task so `Close` can restore and close each source.
type DataSourceTaskHandle = JoinHandle<(usize, Box<dyn Executor>, PartitionSplitter)>;

/// `ShuffleExec` is the executor to run other executors in a parallel manner.
pub struct ShuffleExec {
    pub(crate) base: BaseExecutor,
    pub(crate) concurrency: usize,
    workers: Vec<ShuffleWorker>,

    prepared: bool,
    executed: bool,

    /// Each `data_source` has a corresponding `splitter`.
    expected_data_sources: usize,
    splitters: Vec<PartitionSplitter>,
    data_sources: Vec<Box<dyn Executor>>,

    /// Per-`DataSource` per-worker channels prepared in `open` and consumed by
    /// `prepare4_parallel_exec`.
    ds_worker_channels: Vec<Vec<DataSourceWorkerChan>>,

    finish_tx: Option<watch::Sender<bool>>,
    output_tx: Option<mpsc::Sender<ShuffleOutput>>,
    output_rx: Option<mpsc::Receiver<ShuffleOutput>>,

    data_source_handles: Vec<DataSourceTaskHandle>,
    worker_handles: Vec<JoinHandle<(usize, ShuffleWorker)>>,

    /// Statement `RuntimeStatsColl` captured at build time for `Close` concurrency reporting (N2).
    stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
}

impl ShuffleExec {
    /// Constructs a new [`ShuffleExec`].
    // glue: ShuffleExec composite literal (executorBuilder.buildShuffle)
    pub(crate) fn new(
        base: BaseExecutor,
        concurrency: usize,
        splitters: Vec<PartitionSplitter>,
        data_sources: Vec<Box<dyn Executor>>,
        workers: Vec<ShuffleWorker>,
        stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
    ) -> Self {
        let expected_data_sources = data_sources.len();
        Self {
            base,
            concurrency,
            workers,
            prepared: false,
            executed: false,
            expected_data_sources,
            splitters,
            data_sources,
            ds_worker_channels: Vec::new(),
            finish_tx: None,
            output_tx: None,
            output_rx: None,
            data_source_handles: Vec::new(),
            worker_handles: Vec::new(),
            stmt_runtime_stats_coll,
        }
    }

    // go: ShuffleExec.prepare4ParallelExec L1 [M-GO, M-CH, M-WG]
    fn prepare4_parallel_exec(&mut self, ctx: &ExecCtx) {
        let output_tx = self
            .output_tx
            .clone()
            .expect("ShuffleExec::open must run before prepare4_parallel_exec");
        let finish_rx_base = self
            .finish_tx
            .as_ref()
            .expect("ShuffleExec::open must run before prepare4_parallel_exec")
            .subscribe();

        let data_sources = std::mem::take(&mut self.data_sources);
        let splitters = std::mem::take(&mut self.splitters);
        let ds_worker_channels = std::mem::take(&mut self.ds_worker_channels);

        self.data_source_handles.clear();
        self.data_source_handles.reserve(data_sources.len());
        for (i, ((data_source, splitter), worker_chans)) in data_sources
            .into_iter()
            .zip(splitters)
            .zip(ds_worker_channels)
            .enumerate()
        {
            let task = fetch_data_and_split(
                ctx.clone(),
                i,
                data_source,
                splitter,
                worker_chans,
                finish_rx_base.clone(),
                output_tx.clone(),
            );
            self.data_source_handles
                .push(spawn(ctx, "ShuffleFetchDataAndSplit", task));
        }

        let workers = std::mem::take(&mut self.workers);
        self.worker_handles.clear();
        self.worker_handles.reserve(workers.len());
        for (i, worker) in workers.into_iter().enumerate() {
            let task = shuffle_worker_run(ctx.clone(), i, worker);
            self.worker_handles.push(spawn(ctx, "ShuffleWorker", task));
        }

        // Drop the parent's `output_tx` so `output_rx` closes once all tasks finish.
        drop(output_tx);
        self.wait_worker_and_close_output();
    }

    // go: ShuffleExec.waitWorkerAndCloseOutput L2 (dropping the parent output_tx closes output_rx once all spawned tasks exit, M-WG, M-CH)
    fn wait_worker_and_close_output(&mut self) {
        self.output_tx = None;
    }

    /// Joins all spawned tasks and restores `data_sources`, `splitters`, and `workers` in index
    /// order so `Close` can close every child executor cleanly. Any `JoinError` (panic outside
    /// `catch_unwind` or task cancellation) is logged and returned rather than swallowed.
    // glue: M-WG restore owned executors from spawned tasks before closing
    async fn join_and_restore(&mut self) -> Option<Error> {
        let mut first_err: Option<Error> = None;
        if !self.data_source_handles.is_empty() {
            let mut recovered = Vec::with_capacity(self.data_source_handles.len());
            for handle in self.data_source_handles.drain(..) {
                match handle.await {
                    Ok(item) => recovered.push(item),
                    Err(e) => {
                        let err_str = e.to_string();
                        tidb_base::log_warn!(
                            "shuffle task ended without returning",
                            "task" => "ShuffleFetchDataAndSplit",
                            "error" => err_str.as_str(),
                        );
                        if first_err.is_none() {
                            first_err = Some(Error::plain(format!(
                                "shuffle data source task failed: {err_str}"
                            )));
                        }
                    }
                }
            }
            recovered.sort_by_key(|(idx, _, _)| *idx);
            self.data_sources = Vec::with_capacity(recovered.len());
            self.splitters = Vec::with_capacity(recovered.len());
            for (_, ds, splitter) in recovered {
                self.data_sources.push(ds);
                self.splitters.push(splitter);
            }
        }
        if !self.worker_handles.is_empty() {
            let mut recovered = Vec::with_capacity(self.worker_handles.len());
            for handle in self.worker_handles.drain(..) {
                match handle.await {
                    Ok(item) => recovered.push(item),
                    Err(e) => {
                        let err_str = e.to_string();
                        tidb_base::log_warn!(
                            "shuffle task ended without returning",
                            "task" => "ShuffleWorker",
                            "error" => err_str.as_str(),
                        );
                        if first_err.is_none() {
                            first_err = Some(Error::plain(format!(
                                "shuffle worker task failed: {err_str}"
                            )));
                        }
                    }
                }
            }
            recovered.sort_by_key(|(idx, _)| *idx);
            self.workers = recovered.into_iter().map(|(_, w)| w).collect();
        }
        first_err
    }
}

impl Drop for ShuffleExec {
    // glue: signal workers to stop if ShuffleExec is dropped without Close
    fn drop(&mut self) {
        if let Some(tx) = self.finish_tx.take() {
            let _ = tx.send(true);
        }
    }
}

#[async_trait]
impl Executor for ShuffleExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ShuffleExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Open implements the Executor Open interface.
    // go: ShuffleExec.Open L1 [M-GO, M-CH]
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.data_sources.len() != self.expected_data_sources
            || self.splitters.len() != self.expected_data_sources
            || self.workers.len() != self.concurrency
        {
            return Err(Error::plain(format!(
                "internal error: ShuffleExec cannot reopen after failed task join (data_sources={}/{}, splitters={}/{}, workers={}/{})",
                self.data_sources.len(),
                self.expected_data_sources,
                self.splitters.len(),
                self.expected_data_sources,
                self.workers.len(),
                self.concurrency,
            )));
        }
        for s in &mut self.data_sources {
            exec::open(ctx, s.as_mut()).await?;
        }
        self.base.base.open(ctx).await?;

        self.prepared = false;
        self.executed = false;
        let (finish_tx, finish_rx) = watch::channel(false);
        let (output_tx, output_rx) = mpsc::channel(self.concurrency + self.data_sources.len());

        let num_ds = self.data_sources.len();
        let num_workers = self.workers.len();
        let mut worker_first_chunks: Vec<Chunk> = (0..num_workers)
            .map(|_| exec::new_first_chunk(self))
            .collect();
        let mut ds_worker_channels: Vec<Vec<DataSourceWorkerChan>> = (0..num_ds)
            .map(|_| Vec::with_capacity(num_workers))
            .collect();

        for (w, first_chk) in self.workers.iter_mut().zip(worker_first_chunks.drain(..)) {
            w.finish_rx = Some(finish_rx.clone());
            w.output_tx = Some(output_tx.clone());
            let (output_holder_tx, output_holder_rx) = mpsc::channel(1);
            output_holder_tx
                .try_send(first_chk)
                .expect("fresh output_holder_ch has capacity 1");
            w.output_holder_tx = Some(output_holder_tx);
            w.output_holder_rx = Some(output_holder_rx);

            for (j, ds) in self.data_sources.iter().enumerate() {
                let (input_tx, input_rx) = mpsc::channel(1);
                let (input_holder_tx, input_holder_rx) = mpsc::channel(1);
                input_holder_tx
                    .try_send(exec::new_first_chunk(ds.as_ref()))
                    .expect("fresh input_holder_ch has capacity 1");
                *w.receiver_slots[j].lock() = Some(ReceiverChannels {
                    input_rx,
                    input_holder_tx,
                    finish_rx: finish_rx.clone(),
                });
                ds_worker_channels[j].push(DataSourceWorkerChan {
                    input_tx,
                    input_holder_rx,
                });
            }

            exec::open(ctx, w.child_exec.as_mut()).await?;
        }

        self.ds_worker_channels = ds_worker_channels;
        self.finish_tx = Some(finish_tx);
        self.output_tx = Some(output_tx);
        self.output_rx = Some(output_rx);
        Ok(())
    }

    /// Close implements the Executor Close interface.
    // go: ShuffleExec.Close L1 [M-GO, M-CH, M-WG]
    async fn close(&mut self) -> Result<(), Error> {
        let mut first_err: Option<Error> = None;
        if let Some(tx) = self.finish_tx.take() {
            let _ = tx.send(true);
        }
        if !self.prepared {
            self.ds_worker_channels.clear();
            self.output_tx = None;
        }
        // Drop output_rx so any worker trying to send on output_tx unblocks immediately.
        self.output_rx = None;

        if let Some(err) = self.join_and_restore().await
            && first_err.is_none()
        {
            first_err = Some(err);
        }

        for w in &mut self.workers {
            w.finish_rx = None;
            w.output_tx = None;
            w.output_holder_tx = None;
            w.output_holder_rx = None;
            if let Err(err) = exec::close(w.child_exec.as_mut()).await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        self.executed = false;

        if self.base.base.stats.runtime_stats().is_some() {
            let runtime_stats = RuntimeStatsWithConcurrencyInfo::default();
            runtime_stats.set_concurrency_info(&[ConcurrencyInfo::new(
                "ShuffleConcurrency",
                self.concurrency as i64,
            )]);
            if let Some(coll) = &self.stmt_runtime_stats_coll {
                coll.register_stats(self.base.base.meta.id() as i64, Box::new(runtime_stats));
            }
        }

        // Close dataSources.
        for data_source in &mut self.data_sources {
            if let Err(err) = exec::close(data_source.as_mut()).await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        // Close baseExecutor.
        if let Err(err) = self.base.base.close().await
            && first_err.is_none()
        {
            first_err = Some(err);
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Next implements the Executor Next interface.
    // go: ShuffleExec.Next L1 [M-CH]
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if !self.prepared {
            self.prepare4_parallel_exec(ctx);
            self.prepared = true;
        }

        if self.executed {
            return Ok(());
        }

        let Some(output_rx) = self.output_rx.as_mut() else {
            self.executed = true;
            return Ok(());
        };
        let Some(result) = output_rx.recv().await else {
            self.executed = true;
            return Ok(());
        };
        if let Some(err) = result.err {
            return Err(err);
        }
        let mut chk = result
            .chk
            .expect("non-error shuffleOutput always carries a chunk");
        req.swap_columns(&mut chk);
        if let Some(give_back_tx) = result.give_back_tx {
            let _ = give_back_tx.send(chk).await;
        }
        Ok(())
    }
}

// go: recoveryShuffleExec L2 (catch_unwind payload + captured stack; async mpsc send; M-PANIC, M-CH)
async fn recovery_shuffle_exec(
    output: &mpsc::Sender<ShuffleOutput>,
    r: Box<dyn Any + Send>,
    bt: Option<String>,
) {
    let err = get_recover_error(r);
    let _ = output
        .send(ShuffleOutput {
            chk: None,
            err: Some(err.clone()),
            give_back_tx: None,
        })
        .await;
    let stack = bt.unwrap_or_else(|| {
        tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture())
    });
    tidb_base::log_warn!(
        "shuffle panicked",
        "error" => &err,
        "stack" => &stack,
    );
}

// go: ShuffleExec.fetchDataAndSplit L1 [M-GO, M-CH, M-PANIC]
async fn fetch_data_and_split(
    ctx: ExecCtx,
    data_source_index: usize,
    mut data_source: Box<dyn Executor>,
    mut splitter: PartitionSplitter,
    mut worker_chans: Vec<DataSourceWorkerChan>,
    mut finish_rx: watch::Receiver<bool>,
    output_tx: mpsc::Sender<ShuffleOutput>,
) -> (usize, Box<dyn Executor>, PartitionSplitter) {
    let run = tidb_base::panic_guard::catch_unwind_future(fetch_data_and_split_inner(
        &ctx,
        &mut data_source,
        &mut splitter,
        &mut worker_chans,
        &mut finish_rx,
        &output_tx,
    ))
    .await;
    if let Err((payload, backtrace)) = run {
        recovery_shuffle_exec(&output_tx, payload, backtrace).await;
    }
    // Dropping `worker_chans` closes every worker's `input_rx` for this `data_source_index`.
    drop(worker_chans);
    (data_source_index, data_source, splitter)
}

// go-part: ShuffleExec.fetchDataAndSplit
async fn fetch_data_and_split_inner(
    ctx: &ExecCtx,
    data_source: &mut Box<dyn Executor>,
    splitter: &mut PartitionSplitter,
    worker_chans: &mut [DataSourceWorkerChan],
    finish_rx: &mut watch::Receiver<bool>,
    output_tx: &mpsc::Sender<ShuffleOutput>,
) {
    let num_workers = worker_chans.len();
    let mut results: Vec<Option<Chunk>> = (0..num_workers).map(|_| None).collect();
    let mut worker_indices: Vec<usize> = Vec::new();
    let mut chk = exec::try_new_cache_chunk(data_source.as_ref());

    loop {
        if let Err(err) = exec::next(ctx, data_source.as_mut(), &mut chk).await {
            let _ = output_tx
                .send(ShuffleOutput {
                    chk: None,
                    err: Some(err),
                    give_back_tx: None,
                })
                .await;
            return;
        }
        if chk.num_rows() == 0 {
            break;
        }

        if let Err(err) = splitter.split(&ctx.eval_state, &chk, &mut worker_indices) {
            let _ = output_tx
                .send(ShuffleOutput {
                    chk: None,
                    err: Some(err),
                    give_back_tx: None,
                })
                .await;
            return;
        }
        let num_rows = chk.num_rows();
        for (i, &worker_idx) in worker_indices.iter().enumerate().take(num_rows) {
            if results[worker_idx].is_none() {
                let got = tokio::select! {
                    biased;
                    _ = wait_finished(finish_rx) => return,
                    maybe_chk = worker_chans[worker_idx].input_holder_rx.recv() => match maybe_chk {
                        Some(c) => c,
                        None => return,
                    },
                };
                results[worker_idx] = Some(got);
            }
            let target = results[worker_idx].as_mut().expect("filled above");
            target.append_row(chk.get_row(i));
            if target.is_full() {
                let full_chk = results[worker_idx].take().expect("filled above");
                let sent = tokio::select! {
                    biased;
                    _ = wait_finished(finish_rx) => false,
                    res = worker_chans[worker_idx].input_tx.send(full_chk) => res.is_ok(),
                };
                if !sent {
                    return;
                }
            }
        }
    }

    for (i, slot) in results.into_iter().enumerate() {
        if let Some(rem_chk) = slot {
            let sent = tokio::select! {
                biased;
                _ = wait_finished(finish_rx) => false,
                res = worker_chans[i].input_tx.send(rem_chk) => res.is_ok(),
            };
            if !sent {
                return;
            }
        }
    }
}

/// `ShuffleReceiverExec` receives chunks from a `DataSource` through `input_rx`.
pub struct ShuffleReceiverExec {
    pub(crate) base: BaseExecutor,
    slot: ReceiverChannelSlot,
    finish_rx: Option<watch::Receiver<bool>>,
    executed: bool,
    input_rx: Option<mpsc::Receiver<Chunk>>,
    input_holder_tx: Option<mpsc::Sender<Chunk>>,
}

impl ShuffleReceiverExec {
    /// Constructs a new [`ShuffleReceiverExec`] paired with `slot`.
    // glue: shuffleReceiver composite literal (executorBuilder.buildShuffle)
    pub(crate) fn new(base: BaseExecutor, slot: ReceiverChannelSlot) -> Self {
        Self {
            base,
            slot,
            finish_rx: None,
            executed: false,
            input_rx: None,
            input_holder_tx: None,
        }
    }
}

#[async_trait]
impl Executor for ShuffleReceiverExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.shuffleReceiver"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Open implements the Executor Open interface.
    // go: shuffleReceiver.Open L1 [M-CH]
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.base.open(ctx).await?;
        self.executed = false;
        if let Some(ch) = self.slot.lock().take() {
            self.input_rx = Some(ch.input_rx);
            self.input_holder_tx = Some(ch.input_holder_tx);
            self.finish_rx = Some(ch.finish_rx);
        }
        Ok(())
    }

    /// Close implements the Executor Close interface.
    // go: shuffleReceiver.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        self.input_rx = None;
        self.input_holder_tx = None;
        self.finish_rx = None;
        self.base.base.close().await
    }

    /// Next implements the Executor Next interface.
    /// It is called by `Tail` executor within "shuffle", to fetch data from `DataSource` by `inputCh`.
    // go: shuffleReceiver.Next L1 [M-CH]
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.executed {
            return Ok(());
        }
        let (Some(finish_rx), Some(input_rx)) = (self.finish_rx.as_mut(), self.input_rx.as_mut())
        else {
            self.executed = true;
            return Ok(());
        };
        let maybe_chunk = tokio::select! {
            biased;
            _ = wait_finished(finish_rx) => {
                self.executed = true;
                return Ok(());
            }
            res = input_rx.recv() => res,
        };
        let Some(mut result) = maybe_chunk else {
            self.executed = true;
            return Ok(());
        };
        if result.num_rows() == 0 {
            self.executed = true;
            return Ok(());
        }
        req.swap_columns(&mut result);
        if let Some(holder_tx) = &self.input_holder_tx {
            let _ = holder_tx.try_send(result);
        }
        Ok(())
    }
}

/// `ShuffleWorker` is the multi-task worker executing child executors within one partition.
pub(crate) struct ShuffleWorker {
    pub(crate) child_exec: Box<dyn Executor>,
    pub(crate) receiver_slots: Vec<ReceiverChannelSlot>,
    finish_rx: Option<watch::Receiver<bool>>,
    output_tx: Option<mpsc::Sender<ShuffleOutput>>,
    output_holder_tx: Option<mpsc::Sender<Chunk>>,
    output_holder_rx: Option<mpsc::Receiver<Chunk>>,
}

impl ShuffleWorker {
    // glue: shuffleWorker composite literal (executorBuilder.buildShuffle)
    pub(crate) fn new(
        child_exec: Box<dyn Executor>,
        receiver_slots: Vec<ReceiverChannelSlot>,
    ) -> Self {
        Self {
            child_exec,
            receiver_slots,
            finish_rx: None,
            output_tx: None,
            output_holder_tx: None,
            output_holder_rx: None,
        }
    }
}

// go: shuffleWorker.run L1 [M-GO, M-CH, M-PANIC]
async fn shuffle_worker_run(
    ctx: ExecCtx,
    worker_idx: usize,
    mut worker: ShuffleWorker,
) -> (usize, ShuffleWorker) {
    let output_tx = worker
        .output_tx
        .clone()
        .expect("ShuffleExec::open must set output_tx");
    let run = tidb_base::panic_guard::catch_unwind_future(shuffle_worker_run_inner(
        &ctx,
        &mut worker,
        &output_tx,
    ))
    .await;
    if let Err((payload, backtrace)) = run {
        recovery_shuffle_exec(&output_tx, payload, backtrace).await;
    }
    // Drop `output_tx` held inside `worker` so `output_rx` closes when all workers exit.
    worker.output_tx = None;
    (worker_idx, worker)
}

// go-part: shuffleWorker.run
async fn shuffle_worker_run_inner(
    ctx: &ExecCtx,
    worker: &mut ShuffleWorker,
    output_tx: &mpsc::Sender<ShuffleOutput>,
) {
    let (Some(finish_rx), Some(output_holder_rx), Some(output_holder_tx)) = (
        worker.finish_rx.as_mut(),
        worker.output_holder_rx.as_mut(),
        worker.output_holder_tx.as_ref(),
    ) else {
        return;
    };

    loop {
        let mut chk = tokio::select! {
            biased;
            _ = wait_finished(finish_rx) => return,
            maybe_chk = output_holder_rx.recv() => match maybe_chk {
                Some(c) => c,
                None => return,
            },
        };
        if let Err(err) = exec::next(ctx, worker.child_exec.as_mut(), &mut chk).await {
            let _ = output_tx
                .send(ShuffleOutput {
                    chk: None,
                    err: Some(err),
                    give_back_tx: None,
                })
                .await;
            return;
        }
        // Should not send an empty `chk` to `output_tx`.
        if chk.num_rows() == 0 {
            return;
        }
        let sent = tokio::select! {
            biased;
            _ = wait_finished(finish_rx) => false,
            res = output_tx.send(ShuffleOutput {
                chk: Some(chk),
                err: None,
                give_back_tx: Some(output_holder_tx.clone()),
            }) => res.is_ok(),
        };
        if !sent {
            return;
        }
    }
}

/// Partition splitter dispatch enum (Go `partitionSplitter` interface).
pub(crate) enum PartitionSplitter {
    Hash(PartitionHashSplitter),
    Range(PartitionRangeSplitter),
}

impl PartitionSplitter {
    // glue: partitionSplitter.split dispatch
    fn split(
        &mut self,
        eval_state: &EvalState,
        input: &Chunk,
        worker_indices: &mut Vec<usize>,
    ) -> Result<(), Error> {
        match self {
            PartitionSplitter::Hash(s) => s.split(eval_state, input, worker_indices),
            PartitionSplitter::Range(s) => s.split(eval_state, input, worker_indices),
        }
    }
}

/// Hash-based partition splitter (`murmur3::Sum32(groupKey) % numWorkers`).
pub(crate) struct PartitionHashSplitter {
    by_items: Vec<ExprRef>,
    num_workers: usize,
    hash_keys: Vec<Vec<u8>>,
    eval_ctx: EvalContextRef,
    err_ctx: ErrCtx,
    loc: Arc<Location>,
    vec_enabled: bool,
    rpn: RpnState,
}

impl PartitionHashSplitter {
    // go: partitionHashSplitter.split L1 [M-CTX]
    fn split(
        &mut self,
        eval_state: &EvalState,
        input: &Chunk,
        worker_indices: &mut Vec<usize>,
    ) -> Result<(), Error> {
        let keys = std::mem::take(&mut self.hash_keys);
        self.hash_keys = get_group_key(
            &*self.eval_ctx,
            &self.err_ctx,
            &self.loc,
            self.vec_enabled,
            eval_state,
            &mut self.rpn,
            input,
            keys,
            &self.by_items,
        )?;
        worker_indices.clear();
        let num_rows = input.num_rows();
        worker_indices.reserve(num_rows);
        for key in self.hash_keys.iter().take(num_rows) {
            worker_indices.push((murmur3_sum32(key) as usize) % self.num_workers);
        }
        Ok(())
    }
}

// go: buildPartitionHashSplitter L1 [M-CTX]
pub(crate) fn build_partition_hash_splitter(
    concurrency: usize,
    by_items: Vec<ExprRef>,
    eval_ctx: EvalContextRef,
    err_ctx: ErrCtx,
    loc: Arc<Location>,
    vec_enabled: bool,
) -> PartitionHashSplitter {
    PartitionHashSplitter {
        by_items,
        num_workers: concurrency,
        hash_keys: Vec::new(),
        eval_ctx,
        err_ctx,
        loc,
        vec_enabled,
        rpn: RpnState::default(),
    }
}

/// Range-based partition splitter (round-robin per contiguous group on sorted input).
pub(crate) struct PartitionRangeSplitter {
    num_workers: usize,
    group_checker: VecGroupChecker,
    idx: usize,
}

// go: buildPartitionRangeSplitter L1 [M-CTX]
pub(crate) fn build_partition_range_splitter(
    eval_ctx: EvalContextRef,
    vec_enabled: bool,
    concurrency: usize,
    by_items: Vec<ExprRef>,
) -> PartitionRangeSplitter {
    PartitionRangeSplitter {
        num_workers: concurrency,
        group_checker: new_vec_group_checker(eval_ctx, vec_enabled, by_items),
        idx: 0,
    }
}

impl PartitionRangeSplitter {
    /// Splits sorted `input` into contiguous groups, assigning each group round-robin to workers.
    // go: partitionRangeSplitter.split L1
    fn split(
        &mut self,
        eval_state: &EvalState,
        input: &Chunk,
        worker_indices: &mut Vec<usize>,
    ) -> Result<(), Error> {
        let _ = self.group_checker.split_into_groups(eval_state, input)?;
        worker_indices.clear();
        worker_indices.reserve(input.num_rows());
        while !self.group_checker.is_exhausted() {
            let (begin, end) = self.group_checker.get_next_group();
            for _ in begin..end {
                worker_indices.push(self.idx);
            }
            self.idx = (self.idx + 1) % self.num_workers;
        }
        Ok(())
    }
}

// glue: watch receiver helper for `<-e.finishCh`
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

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql::TypeLonglong;
    use tidb_expression::context::BuildContext;
    use tidb_expression::{Column, Expr};
    use tidb_types::field_type::new_field_type;

    #[test]
    fn partition_range_splitter_round_robins_contiguous_groups() {
        let ctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]).get_eval_ctx();
        let ft = Arc::new(new_field_type(TypeLonglong));
        let col = Column {
            index: 0,
            ret_type: Arc::clone(&ft),
            ..Column::default()
        };
        let by_items = vec![Expr::Column(col).into_ref()];
        let mut splitter = build_partition_range_splitter(ctx, true, 3, by_items);

        let mut chk = tidb_chunk::chunk::new_chunk_with_capacity(&[ft], 8);
        for v in [10, 10, 20, 30, 30, 30, 40] {
            chk.append_int64(0, v);
        }
        let mut indices = Vec::new();
        splitter
            .split(&EvalState::default(), &chk, &mut indices)
            .unwrap();
        // Contiguous groups: [10,10]->0, [20]->1, [30,30,30]->2, [40]->0 (wraps mod 3).
        assert_eq!(indices, vec![0, 0, 1, 2, 2, 2, 0]);
    }
}
