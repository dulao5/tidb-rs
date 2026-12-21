//! go-file: pkg/util/topsql/reporter/reporter.go
//!
//! `TopSqlReporter` trait and `RemoteTopSqlReporter` background workers that aggregate
//! per-second CPU time and statement stats, apply two-stage Top-N eviction, convert
//! SQL/plan metadata to protobuf, and dispatch batches to registered [`DataSink`]s.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use tidb_sessionctx::topsql_state;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};

use super::datamodel::{
    Collecting, CpuRecords, NormalizedPlanMap, NormalizedSqlMap, PlanBinaryCompressFunc,
    PlanBinaryDecodeFunc, new_collecting, new_normalized_plan_map, new_normalized_sql_map,
};
use super::datasink::{
    DataSink, DataSinkRegisterer, DefaultDataSinkRegisterer, ReportData,
    new_default_data_sink_registerer,
};
use super::metrics::reporter_metrics;
use crate::topsql::collector::{
    Collector as CpuCollector, CpuCollectorController, ProcessCpuTimeUpdater, SqlCpuTimeRecord,
    cpu::new_sql_cpu_collector_weak,
};
use crate::topsql::stmtstats::{Collector as StmtStatsCollector, StatementStatsMap};

/// Default per-report delivery timeout (Go `reportTimeout = 40 * time.Second`).
pub const REPORT_TIMEOUT: Duration = Duration::from_secs(40);

/// Bounded capacity of CPU and stmtstats ingress channels (Go `collectChanBufferSize = 2`).
pub const COLLECT_CHAN_BUFFER_SIZE: usize = 2;

/// Grace period before converting taken metadata maps to protobuf (Go `reporter.go:319`).
const META_WRITE_GRACE_PERIOD: Duration = Duration::from_millis(100);

// glue: current Unix timestamp in seconds (matching Go `uint64(nowFunc().Unix())`)
fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// glue: Go util.Recover("top-sql", funcInfo, nil, false) error log + panic counter helper
fn record_topsql_panic(
    func_info: &str,
    payload: Box<dyn std::any::Any + Send>,
    bt: Option<String>,
) {
    let r = tidb_base::panic_guard::panic_payload_message(payload.as_ref());
    let stack = bt.unwrap_or_else(|| std::backtrace::Backtrace::force_capture().to_string());
    tidb_base::log_error!(
        "panic in the recoverable goroutine",
        "label" => "top-sql",
        "funcInfo" => func_info,
        "r" => r.as_str(),
        "stack" => stack.as_str(),
    );
    tidb_metrics::panicked("top-sql");
}

// glue: synchronous Go `defer util.Recover("top-sql", funcInfo, nil, false)` boundary
fn recover_topsql_sync(func_info: &str, f: impl FnOnce()) {
    if let Err((payload, bt)) =
        tidb_base::panic_guard::catch_unwind_capture(std::panic::AssertUnwindSafe(f))
    {
        record_topsql_panic(func_info, payload, bt);
    }
}

/// TopSqlReporter collects Top SQL CPU records, statement stats, and SQL/plan metadata.
///
/// Mirrors Go `reporter.TopSQLReporter`.
pub trait TopSqlReporter: CpuCollector + StmtStatsCollector + Send + Sync {
    /// Starts the reporter background workers.
    // glue: TopSqlReporter trait method
    fn start(&self);

    /// Starts the reporter background workers on an explicit Tokio runtime handle
    /// (typically `ControlRuntime`).
    // glue: ControlRuntime handle injection on TopSqlReporter trait
    fn start_on(&self, handle: &Handle) {
        let _ = handle;
        self.start();
    }

    /// Registers a normalized SQL byte slice for `sql_digest`.
    // glue: TopSqlReporter trait method
    fn register_sql(&self, sql_digest: &[u8], normalized_sql: &[u8], is_internal: bool);

    /// Registers a normalized plan for `plan_digest`.
    // glue: TopSqlReporter trait method
    fn register_plan(&self, plan_digest: &[u8], normalized_plan: &str, is_large: bool);

    /// Binds a [`ProcessCpuTimeUpdater`] to the underlying CPU collector.
    // glue: TopSqlReporter trait method
    fn bind_process_cpu_time_updater(&self, updater: Option<Arc<dyn ProcessCpuTimeUpdater>>);

    /// Stops background workers and notifies all registered data sinks.
    // glue: TopSqlReporter trait method
    fn close(&self);
}

struct CollectedData {
    collected: Collecting,
    normalized_sql_map: NormalizedSqlMap,
    normalized_plan_map: NormalizedPlanMap,
}

struct WorkerChannels {
    collect_cpu_time_rx: mpsc::Receiver<Vec<SqlCpuTimeRecord>>,
    collect_stmt_stats_rx: mpsc::Receiver<StatementStatsMap>,
    report_collected_data_rx: mpsc::Receiver<CollectedData>,
}

struct WorkerHandles {
    collect_join: tokio::task::JoinHandle<()>,
    report_join: tokio::task::JoinHandle<()>,
}

/// RemoteTopSqlReporter aggregates Top SQL data and dispatches [`ReportData`] batches to
/// registered [`DataSink`]s (PubSub streams and/or legacy `SingleTargetDataSink`).
pub struct RemoteTopSqlReporter {
    inner: Arc<ReporterInner>,
}

struct ReporterInner {
    closed: Arc<AtomicBool>,
    stop_tx: watch::Sender<bool>,
    collect_cpu_time_tx: mpsc::Sender<Vec<SqlCpuTimeRecord>>,
    collect_stmt_stats_tx: mpsc::Sender<StatementStatsMap>,
    report_collected_data_tx: mpsc::Sender<CollectedData>,
    worker_channels: Mutex<Option<WorkerChannels>>,
    worker_handles: Mutex<Option<WorkerHandles>>,
    cpu_collector: Mutex<Option<Arc<dyn CpuCollectorController>>>,
    pending_updater: Mutex<Option<Arc<dyn ProcessCpuTimeUpdater>>>,
    collecting: Mutex<Collecting>,
    normalized_sql_map: NormalizedSqlMap,
    normalized_plan_map: NormalizedPlanMap,
    stmt_stats_buffer: Mutex<HashMap<u64, StatementStatsMap>>,
    decode_plan: PlanBinaryDecodeFunc,
    compress_plan: PlanBinaryCompressFunc,
    registerer: DefaultDataSinkRegisterer,
    report_timeout_override: Mutex<Option<Duration>>,
}

/// NewRemoteTopSQLReporter creates a new [`RemoteTopSqlReporter`].
// go: NewRemoteTopSQLReporter L1
pub fn new_remote_top_sql_reporter(
    decode_plan: PlanBinaryDecodeFunc,
    compress_plan: PlanBinaryCompressFunc,
) -> Arc<RemoteTopSqlReporter> {
    let closed = Arc::new(AtomicBool::new(false));
    let (stop_tx, _) = watch::channel(false);
    let (collect_cpu_time_tx, collect_cpu_time_rx) = mpsc::channel(COLLECT_CHAN_BUFFER_SIZE);
    let (collect_stmt_stats_tx, collect_stmt_stats_rx) = mpsc::channel(COLLECT_CHAN_BUFFER_SIZE);
    let (report_collected_data_tx, report_collected_data_rx) = mpsc::channel(1);
    let reporter = Arc::new(RemoteTopSqlReporter {
        inner: Arc::new(ReporterInner {
            registerer: new_default_data_sink_registerer(Arc::clone(&closed)),
            closed,
            stop_tx,
            collect_cpu_time_tx,
            collect_stmt_stats_tx,
            report_collected_data_tx,
            worker_channels: Mutex::new(Some(WorkerChannels {
                collect_cpu_time_rx,
                collect_stmt_stats_rx,
                report_collected_data_rx,
            })),
            worker_handles: Mutex::new(None),
            cpu_collector: Mutex::new(None),
            pending_updater: Mutex::new(None),
            collecting: Mutex::new(new_collecting()),
            normalized_sql_map: new_normalized_sql_map(),
            normalized_plan_map: new_normalized_plan_map(),
            stmt_stats_buffer: Mutex::new(HashMap::new()),
            decode_plan,
            compress_plan,
            report_timeout_override: Mutex::new(None),
        }),
    });
    // Go `reporter.go:108`: `tsr.sqlCPUCollector = collector.NewSQLCPUCollector(tsr)`.
    // Uses a Weak reference so dropping `RemoteTopSqlReporter` never leaks a cycle.
    let weak_collector: std::sync::Weak<dyn CpuCollector> = Arc::downgrade(&reporter) as _;
    reporter.set_cpu_collector(new_sql_cpu_collector_weak(weak_collector));
    reporter
}

impl RemoteTopSqlReporter {
    /// Attaches the 1s [`CpuCollectorController`] (wired by Slice T-4's `SQLCPUCollector`).
    // glue: attach SQLCPUCollector controller and forward any pending ProcessCpuTimeUpdater
    pub fn set_cpu_collector(&self, controller: Arc<dyn CpuCollectorController>) {
        let pending = self.inner.pending_updater.lock().clone();
        if pending.is_some() {
            controller.set_process_cpu_updater(pending);
        }
        *self.inner.cpu_collector.lock() = Some(controller);
    }

    /// Starts background workers on the current Tokio runtime (`Handle::try_current`).
    /// Production callers should prefer [`Self::start_on`] with `ControlRuntime`.
    // go: RemoteTopSQLReporter.Start L2 (spawns async Tokio tasks instead of Go goroutines)
    pub fn start(&self) {
        match Handle::try_current() {
            Ok(handle) => self.start_on(&handle),
            Err(_) => {
                // log-skip: Rust-only warning when start() is invoked outside a Tokio runtime
                tidb_base::log_warn!(
                    "topsql reporter start called without active tokio runtime; use start_on",
                    "category" => "top-sql",
                );
            }
        }
    }

    /// Starts background workers on an explicit Tokio runtime handle (typically `ControlRuntime`).
    // glue: ControlRuntime handle injection for RemoteTopSqlReporter
    pub fn start_on(&self, handle: &Handle) {
        if self.inner.closed.load(Ordering::SeqCst) {
            return;
        }
        let Some(channels) = self.inner.worker_channels.lock().take() else {
            return;
        };
        if let Some(collector) = self.inner.cpu_collector.lock().clone() {
            collector.start_on(handle);
        }

        let mut stop_rx_collect = self.inner.stop_tx.subscribe();
        let mut stop_rx_report = self.inner.stop_tx.subscribe();
        let this_collect = RemoteTopSqlReporter {
            inner: Arc::clone(&self.inner),
        };
        let this_report = RemoteTopSqlReporter {
            inner: Arc::clone(&self.inner),
        };
        let mut collect_cpu_rx = channels.collect_cpu_time_rx;
        let mut collect_stmt_rx = channels.collect_stmt_stats_rx;
        let mut report_rx = channels.report_collected_data_rx;

        let collect_join = handle.spawn(async move {
            if let Err((payload, bt)) =
                tidb_base::panic_guard::catch_unwind_future(this_collect.collect_worker(
                    &mut collect_cpu_rx,
                    &mut collect_stmt_rx,
                    &mut stop_rx_collect,
                ))
                .await
            {
                record_topsql_panic("collectWorker", payload, bt);
            }
        });
        let report_join = handle.spawn(async move {
            if let Err((payload, bt)) = tidb_base::panic_guard::catch_unwind_future(
                this_report.report_worker(&mut report_rx, &mut stop_rx_report),
            )
            .await
            {
                record_topsql_panic("reportWorker", payload, bt);
            }
        });
        *self.inner.worker_handles.lock() = Some(WorkerHandles {
            collect_join,
            report_join,
        });
    }

    /// Non-blocking ingress for 1s SQL CPU time records; drops and increments metric when full.
    // go: RemoteTopSQLReporter.Collect L1
    pub fn collect(&self, data: Vec<SqlCpuTimeRecord>) {
        if data.is_empty() {
            return;
        }
        if self.inner.collect_cpu_time_tx.try_send(data).is_err() {
            reporter_metrics().ignore_collect_channel_full_counter.inc();
        }
    }

    /// Binds a [`ProcessCpuTimeUpdater`] to the CPU collector.
    // go: RemoteTopSQLReporter.BindProcessCPUTimeUpdater L1
    pub fn bind_process_cpu_time_updater(&self, updater: Option<Arc<dyn ProcessCpuTimeUpdater>>) {
        *self.inner.pending_updater.lock() = updater.clone();
        if let Some(collector) = self.inner.cpu_collector.lock().clone() {
            collector.set_process_cpu_updater(updater);
        }
    }

    /// Non-blocking ingress for 1s aggregated statement stats; drops and increments metric when full.
    // go: RemoteTopSQLReporter.CollectStmtStatsMap L1
    pub fn collect_stmt_stats_map(&self, data: StatementStatsMap) {
        if data.is_empty() {
            return;
        }
        if self.inner.collect_stmt_stats_tx.try_send(data).is_err() {
            reporter_metrics()
                .ignore_collect_stmt_channel_full_counter
                .inc();
        }
    }

    /// Registers a normalized SQL byte slice under `sql_digest`.
    // go: RemoteTopSQLReporter.RegisterSQL L1
    pub fn register_sql(&self, sql_digest: &[u8], normalized_sql: &[u8], is_internal: bool) {
        self.inner
            .normalized_sql_map
            .register(sql_digest, normalized_sql, is_internal);
    }

    /// Registers a binary normalized plan string under `plan_digest`.
    // go: RemoteTopSQLReporter.RegisterPlan L1
    pub fn register_plan(&self, plan_digest: &[u8], normalized_plan: &str, is_large: bool) {
        self.inner
            .normalized_plan_map
            .register(plan_digest, normalized_plan, is_large);
    }

    /// Closes the reporter, stops the CPU collector, aborts background tasks, and notifies all
    /// registered data sinks.
    // go: RemoteTopSQLReporter.Close L1
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        let _ = self.inner.stop_tx.send(true);
        if let Some(collector) = self.inner.cpu_collector.lock().clone() {
            collector.stop();
        }
        if let Some(handles) = self.inner.worker_handles.lock().take() {
            handles.collect_join.abort();
            handles.report_join.abort();
        }
        self.on_reporter_closing();
    }

    /// Async counterpart to [`Self::close`] that awaits full worker task shutdown.
    // glue: async shutdown helper for Tokio callers
    pub async fn close_async(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        let _ = self.inner.stop_tx.send(true);
        let collector = self.inner.cpu_collector.lock().clone();
        if let Some(collector) = collector {
            collector.stop_async().await;
        }
        let handles = self.inner.worker_handles.lock().take();
        if let Some(handles) = handles {
            let _ = handles.collect_join.await;
            let _ = handles.report_join.await;
        }
        self.on_reporter_closing();
    }

    /// Registers a [`DataSink`] on the embedded [`DefaultDataSinkRegisterer`].
    // glue: delegate to embedded DefaultDataSinkRegisterer
    pub fn register(&self, data_sink: Arc<dyn DataSink>) -> Result<(), String> {
        self.inner.registerer.register(data_sink)
    }

    /// Deregisters a [`DataSink`] from the embedded [`DefaultDataSinkRegisterer`].
    // glue: delegate to embedded DefaultDataSinkRegisterer
    pub fn deregister(&self, data_sink: &Arc<dyn DataSink>) {
        self.inner.registerer.deregister(data_sink);
    }

    /// Background task consuming CPU records, stmtstats snapshots, and report ticks.
    // go: RemoteTopSQLReporter.collectWorker L2 (merges same-second stmtstats snapshots per spec §6.1 instead of overwriting)
    async fn collect_worker(
        &self,
        collect_cpu_rx: &mut mpsc::Receiver<Vec<SqlCpuTimeRecord>>,
        collect_stmt_rx: &mut mpsc::Receiver<StatementStatsMap>,
        stop_rx: &mut watch::Receiver<bool>,
    ) {
        let mut current_report_interval = Self::load_report_interval_secs();
        let mut report_ticker = Self::new_report_ticker(current_report_interval);

        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        return;
                    }
                }
                maybe_cpu = collect_cpu_rx.recv() => {
                    let Some(data) = maybe_cpu else {
                        return;
                    };
                    let timestamp = now_unix_secs();
                    self.process_cpu_time_data(timestamp, data);
                }
                maybe_stmt = collect_stmt_rx.recv() => {
                    let Some(data) = maybe_stmt else {
                        return;
                    };
                    let timestamp = now_unix_secs();
                    // Merge rather than overwrite if two snapshots land on the same second
                    // due to timer jitter (spec §6.1).
                    let mut buf = self.inner.stmt_stats_buffer.lock();
                    match buf.entry(timestamp) {
                        std::collections::hash_map::Entry::Occupied(mut occ) => {
                            occ.get_mut().merge(data);
                        }
                        std::collections::hash_map::Entry::Vacant(vac) => {
                            vac.insert(data);
                        }
                    }
                }
                _ = report_ticker.tick() => {
                    self.process_stmt_stats_data();
                    self.take_data_and_send_to_report_chan();
                    let new_interval = Self::load_report_interval_secs();
                    if new_interval != current_report_interval {
                        current_report_interval = new_interval;
                        report_ticker = Self::new_report_ticker(current_report_interval);
                    }
                }
            }
        }
    }

    // glue: safe positive report interval loader
    fn load_report_interval_secs() -> u64 {
        topsql_state::TopSQLReportIntervalSeconds
            .load(Ordering::Relaxed)
            .max(1) as u64
    }

    // glue: builds a Delay-mode Tokio interval whose first tick fires after `secs` (Go time.NewTicker)
    fn new_report_ticker(secs: u64) -> tokio::time::Interval {
        let period = Duration::from_secs(secs);
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker
    }

    /// Collects Top-N CPU records for `timestamp` and aggregates evicted records into `others`.
    // go: RemoteTopSQLReporter.processCPUTimeData L1
    pub(crate) fn process_cpu_time_data(&self, timestamp: u64, data: Vec<SqlCpuTimeRecord>) {
        recover_topsql_sync("processCPUTimeData", || {
            let max_stmt_count = topsql_state::TopSQLMaxStatementCount
                .load(Ordering::Relaxed)
                .max(0) as usize;
            let (top, evicted) = CpuRecords(data).top_n(max_stmt_count);
            let mut collecting = self.inner.collecting.lock();
            for r in top.0 {
                collecting
                    .get_or_create_record(&r.sql_digest, &r.plan_digest)
                    .append_cpu_time(timestamp, r.cpu_time_ms);
            }
            if evicted.0.is_empty() {
                return;
            }
            let mut total_evicted_cpu_time: u32 = 0;
            for e in evicted.0 {
                total_evicted_cpu_time = total_evicted_cpu_time.wrapping_add(e.cpu_time_ms);
                collecting.mark_as_evicted(timestamp, &e.sql_digest, &e.plan_digest);
            }
            collecting.append_others_cpu_time(timestamp, total_evicted_cpu_time);
        });
    }

    /// Merges buffered per-second `StatementStatsMap` snapshots into `collecting`, applying
    /// network-byte Top-N compensation for evicted digests.
    // go: RemoteTopSQLReporter.processStmtStatsData L1
    pub(crate) fn process_stmt_stats_data(&self) {
        recover_topsql_sync("processStmtStatsData", || {
            let buffer = {
                let mut buf = self.inner.stmt_stats_buffer.lock();
                std::mem::take(&mut *buf)
            };
            let max_len = buffer.values().map(|data| data.len()).max().unwrap_or(0);
            let mut u64_slice = Vec::with_capacity(max_len);
            let k = topsql_state::TopSQLMaxStatementCount
                .load(Ordering::Relaxed)
                .max(0) as usize;

            let mut collecting = self.inner.collecting.lock();
            for (timestamp, data) in buffer {
                let kth_network_bytes = find_kth_network_bytes(&data, k, &mut u64_slice);
                for (digest, item) in data.0 {
                    let sql_digest = digest.sql_digest.as_bytes();
                    let plan_digest = digest.plan_digest.as_bytes();
                    let net_bytes = item.network_in_bytes.wrapping_add(item.network_out_bytes);
                    if net_bytes > kth_network_bytes
                        || !collecting.has_evicted(timestamp, sql_digest, plan_digest)
                    {
                        collecting
                            .get_or_create_record(sql_digest, plan_digest)
                            .append_stmt_stats_item(timestamp, item);
                    } else {
                        collecting.append_others_stmt_stats_item(timestamp, item);
                    }
                }
            }
        });
    }

    /// Takes the current collecting window and metadata tables and queues them for `report_worker`.
    // go: RemoteTopSQLReporter.takeDataAndSendToReportChan L1
    pub(crate) fn take_data_and_send_to_report_chan(&self) {
        let collected = self.inner.collecting.lock().take();
        let normalized_sql_map = self.inner.normalized_sql_map.take();
        let normalized_plan_map = self.inner.normalized_plan_map.take();
        if self
            .inner
            .report_collected_data_tx
            .try_send(CollectedData {
                collected,
                normalized_sql_map,
                normalized_plan_map,
            })
            .is_err()
        {
            reporter_metrics().ignore_report_channel_full_counter.inc();
        }
    }

    /// Background task converting taken windows to protobuf and dispatching to registered sinks.
    // go: RemoteTopSQLReporter.reportWorker L1
    async fn report_worker(
        &self,
        report_rx: &mut mpsc::Receiver<CollectedData>,
        stop_rx: &mut watch::Receiver<bool>,
    ) {
        loop {
            let mut data = tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        return;
                    }
                    continue;
                }
                maybe_data = report_rx.recv() => {
                    match maybe_data {
                        Some(d) => d,
                        None => return,
                    }
                }
            };

            // Wait 100ms grace period for any in-flight `register_sql` / `register_plan` writes
            // to the taken metadata tables (Go `reporter.go:319`), aborting early on shutdown.
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        return;
                    }
                }
                _ = tokio::time::sleep(META_WRITE_GRACE_PERIOD) => {}
            }

            let rs = data.collected.get_report_records();
            let report_data = Arc::new(ReportData {
                data_records: rs.to_proto(),
                sql_metas: data.normalized_sql_map.to_proto(),
                plan_metas: data
                    .normalized_plan_map
                    .to_proto(&self.inner.decode_plan, &self.inner.compress_plan),
            });
            self.do_report(report_data);
        }
    }

    /// Sends non-empty [`ReportData`] to registered sinks with `REPORT_TIMEOUT`.
    // go: RemoteTopSQLReporter.doReport L1
    pub(crate) fn do_report(&self, data: Arc<ReportData>) {
        recover_topsql_sync("doReport", || {
            if !data.has_data() {
                return;
            }
            let timeout = self
                .inner
                .report_timeout_override
                .lock()
                .unwrap_or(REPORT_TIMEOUT);
            let _ = self.try_send(data, Instant::now() + timeout);
        });
    }

    /// Pushes `data` to every currently registered [`DataSink`].
    // go: RemoteTopSQLReporter.trySend L1
    fn try_send(&self, data: Arc<ReportData>, deadline: Instant) -> Result<(), String> {
        let sinks = self.inner.registerer.snapshot_sinks();
        for ds in sinks {
            if let Err(err) = ds.try_send(Arc::clone(&data), deadline) {
                tidb_base::log_warn!(
                    "failed to send data to datasink",
                    "category" => "top-sql",
                    "error" => err.as_str(),
                );
            }
        }
        Ok(())
    }

    /// Drains all registered [`DataSink`]s and notifies each of shutdown.
    // go: RemoteTopSQLReporter.onReporterClosing L1
    fn on_reporter_closing(&self) {
        for ds in self.inner.registerer.take_all_sinks() {
            ds.on_reporter_closing();
        }
    }

    /// Test helper: takes current window/maps and immediately calls `do_report`.
    // glue: synchronous report trigger for unit tests
    #[cfg(test)]
    pub(crate) fn report_now_for_test(&self) {
        let mut collected = self.inner.collecting.lock().take();
        let sql_map = self.inner.normalized_sql_map.take();
        let plan_map = self.inner.normalized_plan_map.take();
        let report_data = Arc::new(ReportData {
            data_records: collected.get_report_records().to_proto(),
            sql_metas: sql_map.to_proto(),
            plan_metas: plan_map.to_proto(&self.inner.decode_plan, &self.inner.compress_plan),
        });
        self.do_report(report_data);
    }

    /// Test helper: inserts a `StatementStatsMap` directly into `stmt_stats_buffer`.
    // glue: deterministic stmtstats injection for unit tests
    #[cfg(test)]
    pub(crate) fn push_stmt_stats_for_test(&self, timestamp: u64, data: StatementStatsMap) {
        let mut buf = self.inner.stmt_stats_buffer.lock();
        match buf.entry(timestamp) {
            std::collections::hash_map::Entry::Occupied(mut occ) => occ.get_mut().merge(data),
            std::collections::hash_map::Entry::Vacant(vac) => {
                vac.insert(data);
            }
        }
    }

    /// Test helper: overrides `REPORT_TIMEOUT` (equivalent to Go `resetTimeoutForTest` failpoint).
    // glue: deterministic timeout override for unit tests
    #[cfg(test)]
    pub(crate) fn set_report_timeout_for_test(&self, timeout: Option<Duration>) {
        *self.inner.report_timeout_override.lock() = timeout;
    }

    /// Test helper: returns whether `report_worker` has finished executing.
    // glue: worker exit check for unit tests
    #[cfg(test)]
    pub(crate) fn is_report_worker_finished_for_test(&self) -> bool {
        self.inner
            .worker_handles
            .lock()
            .as_ref()
            .is_some_and(|h| h.report_join.is_finished())
    }
}

impl CpuCollector for RemoteTopSqlReporter {
    // glue: collector::Collector trait impl
    fn collect(&self, stats: Vec<SqlCpuTimeRecord>) {
        RemoteTopSqlReporter::collect(self, stats);
    }
}

impl StmtStatsCollector for RemoteTopSqlReporter {
    // glue: stmtstats::Collector trait impl
    fn collect_stmt_stats_map(&self, data: StatementStatsMap) {
        RemoteTopSqlReporter::collect_stmt_stats_map(self, data);
    }
}

impl DataSinkRegisterer for RemoteTopSqlReporter {
    // glue: DataSinkRegisterer trait impl
    fn register(&self, data_sink: Arc<dyn DataSink>) -> Result<(), String> {
        RemoteTopSqlReporter::register(self, data_sink)
    }

    // glue: DataSinkRegisterer trait impl
    fn deregister(&self, data_sink: &Arc<dyn DataSink>) {
        RemoteTopSqlReporter::deregister(self, data_sink);
    }
}

impl TopSqlReporter for RemoteTopSqlReporter {
    // glue: TopSqlReporter trait impl
    fn start(&self) {
        RemoteTopSqlReporter::start(self);
    }

    // glue: TopSqlReporter trait impl for ControlRuntime handle injection
    fn start_on(&self, handle: &Handle) {
        RemoteTopSqlReporter::start_on(self, handle);
    }

    // glue: TopSqlReporter trait impl
    fn register_sql(&self, sql_digest: &[u8], normalized_sql: &[u8], is_internal: bool) {
        RemoteTopSqlReporter::register_sql(self, sql_digest, normalized_sql, is_internal);
    }

    // glue: TopSqlReporter trait impl
    fn register_plan(&self, plan_digest: &[u8], normalized_plan: &str, is_large: bool) {
        RemoteTopSqlReporter::register_plan(self, plan_digest, normalized_plan, is_large);
    }

    // glue: TopSqlReporter trait impl
    fn bind_process_cpu_time_updater(&self, updater: Option<Arc<dyn ProcessCpuTimeUpdater>>) {
        RemoteTopSqlReporter::bind_process_cpu_time_updater(self, updater);
    }

    // glue: TopSqlReporter trait impl
    fn close(&self) {
        RemoteTopSqlReporter::close(self);
    }
}

/// Sortable slice of `u64` ordered descending (Go `uint64Slice`).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct Uint64Slice<'a>(pub &'a mut [u64]);

#[cfg_attr(not(test), allow(dead_code))]
impl Uint64Slice<'_> {
    // go: uint64Slice.Len L1
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    // go: uint64Slice.Less L1
    pub(crate) fn less(&self, i: usize, j: usize) -> bool {
        self.0[i] > self.0[j]
    }

    // go: uint64Slice.Swap L1
    pub(crate) fn swap(&mut self, i: usize, j: usize) {
        self.0.swap(i, j);
    }
}

/// Finds the `k`-th largest `NetworkInBytes + NetworkOutBytes` value in `data`
/// (Go `findKthNetworkBytes`, `reporter.go:277`).
// go: findKthNetworkBytes L1
pub(crate) fn find_kth_network_bytes(
    data: &StatementStatsMap,
    k: usize,
    u64_slice: &mut Vec<u64>,
) -> u64 {
    if k == 0 || data.len() <= k {
        return 0;
    }
    u64_slice.clear();
    for item in data.values() {
        u64_slice.push(item.network_in_bytes.wrapping_add(item.network_out_bytes));
    }
    let (_, kth, _) = u64_slice.select_nth_unstable_by(k - 1, |a, b| b.cmp(a));
    *kth
}
