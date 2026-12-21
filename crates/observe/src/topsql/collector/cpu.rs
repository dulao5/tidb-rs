//! go-file: pkg/util/topsql/collector/cpu.go
//!
//! 1-second SQL CPU time collector backed by `tidb-runtime::topsql_cpu` N9 D3
//! 10ms `CLOCK_THREAD_CPUTIME_ID` window apportionment buckets (`D14.3` Slice T-4a).
//!
//! Note: `CtxWithSQLDigest`, `CtxWithSQLAndPlanDigest`, and `CtxWithProcessInfo`
//! are already translated in `crates/runtime/src/topsql_cpu.rs` (`attach_sql_digest`,
//! `attach_sql_and_plan_digest`, `attach_process_info`).

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use tidb_runtime::topsql_cpu::{self, SmallDigest};
use tidb_sessionctx::topsql_state;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::watch;

use super::{Collector, CpuCollectorController, ProcessCpuTimeUpdater, SqlCpuTimeRecord};

/// Default collection ticker interval (Go `defCollectTickerInterval = time.Second`).
pub const DEF_COLLECT_TICKER_INTERVAL: Duration = Duration::from_secs(1);

enum CollectorRef {
    Strong(Arc<dyn Collector>),
    Weak(Weak<dyn Collector>),
}

impl CollectorRef {
    // glue: resolve strong or weak collector handle
    fn upgrade(&self) -> Option<Arc<dyn Collector>> {
        match self {
            CollectorRef::Strong(c) => Some(Arc::clone(c)),
            CollectorRef::Weak(w) => w.upgrade(),
        }
    }
}

struct SqlCpuCollectorInner {
    collector: CollectorRef,
    updater: Mutex<Option<Arc<dyn ProcessCpuTimeUpdater>>>,
    started: AtomicBool,
    registered: AtomicBool,
    stop_tx: Mutex<Option<watch::Sender<bool>>>,
    join_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    runtime_handle: Mutex<Option<Handle>>,
    collect_interval_override: Mutex<Option<Duration>>,
}

/// 1-second SQL CPU collector that toggles `tidb-runtime::topsql_cpu` based on
/// `topsql_state::top_sql_enabled()`, drains the sharded 1s CPU buckets, runs
/// `SqlStats::tune()`, and forwards [`SqlCpuTimeRecord`] batches to [`Collector`].
pub struct SqlCpuCollector {
    inner: Arc<SqlCpuCollectorInner>,
}

/// NewSQLCPUCollector creates a [`SqlCpuCollector`] holding a strong reference to `collector`.
// go: NewSQLCPUCollector L1
pub fn new_sql_cpu_collector(collector: Arc<dyn Collector>) -> Arc<SqlCpuCollector> {
    Arc::new(SqlCpuCollector {
        inner: Arc::new(SqlCpuCollectorInner {
            collector: CollectorRef::Strong(collector),
            updater: Mutex::new(None),
            started: AtomicBool::new(false),
            registered: AtomicBool::new(false),
            stop_tx: Mutex::new(None),
            join_handle: Mutex::new(None),
            runtime_handle: Mutex::new(None),
            collect_interval_override: Mutex::new(None),
        }),
    })
}

/// Creates a [`SqlCpuCollector`] holding a `Weak` reference to `collector` so
/// `RemoteTopSqlReporter` owns its collector without creating an `Arc` cycle.
// glue: weak-ref constructor used by RemoteTopSqlReporter
pub(crate) fn new_sql_cpu_collector_weak(collector: Weak<dyn Collector>) -> Arc<SqlCpuCollector> {
    Arc::new(SqlCpuCollector {
        inner: Arc::new(SqlCpuCollectorInner {
            collector: CollectorRef::Weak(collector),
            updater: Mutex::new(None),
            started: AtomicBool::new(false),
            registered: AtomicBool::new(false),
            stop_tx: Mutex::new(None),
            join_handle: Mutex::new(None),
            runtime_handle: Mutex::new(None),
            collect_interval_override: Mutex::new(None),
        }),
    })
}

impl SqlCpuCollector {
    /// SetProcessCPUUpdater sets the [`ProcessCpuTimeUpdater`].
    // go: SQLCPUCollector.SetProcessCPUUpdater L1
    pub fn set_process_cpu_updater(&self, updater: Option<Arc<dyn ProcessCpuTimeUpdater>>) {
        *self.inner.updater.lock() = updater;
    }

    /// Starts the collector loop on the current Tokio runtime (`Handle::try_current`).
    /// Production callers should prefer [`Self::start_on`] with `ControlRuntime`.
    // go: SQLCPUCollector.Start L2 (spawns async Tokio task instead of Go goroutine)
    pub fn start(&self) {
        match Handle::try_current() {
            Ok(handle) => self.start_on(&handle),
            Err(_) => {
                // log-skip: Rust-only warning when start() is invoked outside a Tokio runtime
                tidb_base::log_warn!(
                    "sql cpu collector start called without active tokio runtime; use start_on",
                    "category" => "top-sql",
                );
            }
        }
    }

    /// Starts the collector loop on an explicit Tokio runtime handle (typically `ControlRuntime`).
    // glue: ControlRuntime handle injection for SqlCpuCollector
    pub fn start_on(&self, handle: &Handle) {
        if self.inner.started.swap(true, Ordering::SeqCst) {
            return;
        }
        let (stop_tx, mut stop_rx) = watch::channel(false);
        *self.inner.stop_tx.lock() = Some(stop_tx);
        *self.inner.runtime_handle.lock() = Some(handle.clone());
        let this = SqlCpuCollector {
            inner: Arc::clone(&self.inner),
        };
        let join = handle.spawn(async move {
            loop {
                match tidb_base::panic_guard::catch_unwind_future(
                    this.collect_sql_cpu_loop(&mut stop_rx),
                )
                .await
                {
                    Ok(()) => break,
                    Err((payload, bt)) => {
                        let r = tidb_base::panic_guard::panic_payload_message(payload.as_ref());
                        let stack = bt.unwrap_or_else(|| {
                            std::backtrace::Backtrace::force_capture().to_string()
                        });
                        tidb_base::log_error!(
                            "panic in the recoverable goroutine",
                            "label" => "top-sql",
                            "funcInfo" => "startAnalyzeProfileWorker",
                            "r" => r.as_str(),
                            "stack" => stack.as_str(),
                        );
                        tidb_metrics::panicked("top-sql");
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        });
        *self.inner.join_handle.lock() = Some(join);
        tidb_base::log_info!("sql cpu collector started");
    }

    /// Stops the collector loop, waits for it to exit cleanly (matching Go `c.cancel(); <-c.stopped`),
    /// and ensures `tidb-runtime::topsql_cpu` accounting is unregistered.
    // go: SQLCPUCollector.Stop L1
    pub fn stop(&self) {
        if !self.inner.started.swap(false, Ordering::SeqCst) {
            return;
        }
        if let Some(tx) = self.inner.stop_tx.lock().take() {
            let _ = tx.send(true);
        }
        let join = self.inner.join_handle.lock().take();
        let rt = self.inner.runtime_handle.lock().take();
        if let (Some(join), Some(rt)) = (join, rt) {
            match Handle::try_current() {
                Err(_) => {
                    // Sync shutdown joins the collector loop without aborting (matches Go `<-c.stopped`).
                    #[allow(clippy::disallowed_methods)]
                    let _ = rt.block_on(join);
                }
                Ok(current) if current.runtime_flavor() == RuntimeFlavor::MultiThread => {
                    // Wrapped in `block_in_place` so a multi-thread Tokio worker never stalls other tasks.
                    tokio::task::block_in_place(|| {
                        #[allow(clippy::disallowed_methods)]
                        let _ = rt.block_on(join);
                    });
                }
                Ok(_) => {
                    // On a current-thread runtime, blocking this thread would starve the collector
                    // task running on the same thread; async callers should use `stop_async()`.
                    // log-skip: Rust-only warning when sync stop() is called on a current-thread Tokio runtime
                    tidb_base::log_warn!(
                        "sql cpu collector stop called on current-thread tokio runtime; use stop_async to await loop exit",
                        "category" => "top-sql",
                    );
                }
            }
        }
        self.do_unregister();
        tidb_base::log_info!("sql cpu collector stopped");
    }

    /// Async counterpart to [`Self::stop`] that awaits full loop termination.
    // glue: async shutdown helper for Tokio callers
    pub async fn stop_async(&self) {
        if !self.inner.started.swap(false, Ordering::SeqCst) {
            return;
        }
        if let Some(tx) = self.inner.stop_tx.lock().take() {
            let _ = tx.send(true);
        }
        let _ = self.inner.runtime_handle.lock().take();
        let join = self.inner.join_handle.lock().take();
        if let Some(join) = join {
            let _ = join.await;
        }
        self.do_unregister();
        tidb_base::log_info!("sql cpu collector stopped");
    }

    /// 1-second loop toggling N9 D3 runtime CPU accounting and draining CPU buckets.
    // go: SQLCPUCollector.collectSQLCPULoop L2 (drains N9 D3 tidb-runtime 1s CPU buckets instead of Go pprof consumer channel)
    async fn collect_sql_cpu_loop(&self, stop_rx: &mut watch::Receiver<bool>) {
        let period = self
            .inner
            .collect_interval_override
            .lock()
            .unwrap_or(DEF_COLLECT_TICKER_INTERVAL);
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            if topsql_state::top_sql_enabled() {
                self.do_register();
            } else {
                self.do_unregister();
            }

            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    if topsql_state::top_sql_enabled() {
                        self.do_register();
                        let buckets = topsql_cpu::drain_cpu_buckets();
                        self.handle_profile_data(buckets);
                    } else {
                        self.do_unregister();
                        // Drain any trailing flushed windows after disable so buckets never accumulate.
                        let _ = topsql_cpu::drain_cpu_buckets();
                    }
                }
            }
        }
        self.do_unregister();
    }

    /// Aggregates one 1-second drained bucket snapshot and forwards records to `collector`.
    // go: SQLCPUCollector.handleProfileData L2 (consumes N9 D3 drained CPU buckets instead of Go pprof protobuf)
    pub(crate) fn handle_profile_data(&self, buckets: HashMap<(SmallDigest, SmallDigest), u64>) {
        if buckets.is_empty() {
            return;
        }
        let stats = self.parse_cpu_profile_by_sql_labels(buckets);
        if !stats.is_empty()
            && let Some(collector) = self.inner.collector.upgrade()
        {
            collector.collect(stats);
        }
        // Under N9 D3 (#116), per-statement `Tidb_cpu_time` is credited directly via `StmtCpuSink`
        // at 10ms window flush and statement seal boundaries rather than via 1s pprof parsing.
        self.parse_cpu_profile_for_process(&[]);
    }

    /// Enables N9 D3 runtime CPU accounting (replaces Go `cpuprofile.Register`).
    // go: SQLCPUCollector.doRegister L2 (enables tidb-runtime::topsql_cpu instead of Go cpuprofile.Register)
    pub(crate) fn do_register(&self) {
        if self.inner.registered.swap(true, Ordering::SeqCst) {
            return;
        }
        topsql_cpu::set_enabled(true);
    }

    /// Disables N9 D3 runtime CPU accounting (replaces Go `cpuprofile.Unregister`).
    // go: SQLCPUCollector.doUnregister L2 (disables tidb-runtime::topsql_cpu instead of Go cpuprofile.Unregister)
    pub(crate) fn do_unregister(&self) {
        if !self.inner.registered.swap(false, Ordering::SeqCst) {
            return;
        }
        topsql_cpu::set_enabled(false);
    }

    /// Groups drained `(sql_digest, plan_digest) -> cpu_ns` buckets per `sql_digest` while
    /// maintaining the spec §3.3 empty-plan invariant: `ns` is always added to `s.total`, and
    /// only non-empty `plan_digest` entries are inserted into `s.plans` so `SqlStats::tune()`
    /// folds compile-phase CPU into a unique plan.
    // go: SQLCPUCollector.parseCPUProfileBySQLLabels L2 (groups N9 D3 SmallDigest buckets instead of Go pprof labels)
    pub(crate) fn parse_cpu_profile_by_sql_labels(
        &self,
        buckets: HashMap<(SmallDigest, SmallDigest), u64>,
    ) -> Vec<SqlCpuTimeRecord> {
        let mut sql_map: HashMap<SmallDigest, SqlStats> = HashMap::with_capacity(buckets.len());
        for ((sql_digest, plan_digest), ns) in buckets {
            if sql_digest.is_empty() {
                continue;
            }
            let stmt = sql_map.entry(sql_digest).or_default();
            stmt.total = stmt.total.saturating_add(ns);
            if !plan_digest.is_empty() {
                let entry = stmt.plans.entry(plan_digest).or_insert(0);
                *entry = entry.saturating_add(ns);
            }
        }
        self.create_sql_stats(sql_map)
    }

    /// Tunes each `SqlStats` and converts nanoseconds into `SqlCpuTimeRecord` milliseconds,
    /// preserving `0ms` entries to match Go `cpu.go:227-231` and keep Top-N / eviction identical.
    // go: SQLCPUCollector.createSQLStats L1
    pub(crate) fn create_sql_stats(
        &self,
        sql_map: HashMap<SmallDigest, SqlStats>,
    ) -> Vec<SqlCpuTimeRecord> {
        let mut stats = Vec::with_capacity(sql_map.len());
        for (sql_digest, mut stmt) in sql_map {
            stmt.tune();
            let sql_bytes = sql_digest.as_bytes().to_vec();
            for (plan_digest, ns) in stmt.plans {
                let cpu_time_ms = u32::try_from(ns / 1_000_000).unwrap_or(u32::MAX);
                stats.push(SqlCpuTimeRecord {
                    sql_digest: sql_bytes.clone(),
                    plan_digest: plan_digest.as_bytes().to_vec(),
                    cpu_time_ms,
                });
            }
        }
        stats
    }

    /// Aggregates `(conn_id, sql_id, cpu_ns)` samples in reverse order keeping only the latest
    /// `sql_id` per connection and forwards to `updater` (Go `parseCPUProfileForProcess`).
    ///
    /// Under N9 D3 (`#116`), production per-statement CPU time is credited directly to
    /// `StmtCpuSink` on 10ms flushes and statement seal, so `handle_profile_data` passes `&[]`.
    // go: SQLCPUCollector.parseCPUProfileForProcess L2 (N9 D3 uses direct StmtCpuSink; retains Go latest-sqlID aggregation for ProcessCpuTimeUpdater compatibility)
    pub(crate) fn parse_cpu_profile_for_process(&self, samples: &[(u64, u64, u64)]) {
        if samples.is_empty() {
            return;
        }
        let Some(updater) = self.inner.updater.lock().clone() else {
            return;
        };
        let mut sql_map: HashMap<u64, ProcessCpuTimeRecord> = HashMap::new();
        for &(conn_id, sql_id, ns) in samples.iter().rev() {
            match sql_map.get_mut(&conn_id) {
                Some(rec) => {
                    if sql_id < rec.sql_id {
                        continue;
                    } else if sql_id > rec.sql_id {
                        rec.sql_id = sql_id;
                        rec.total = ns;
                    } else {
                        rec.total = rec.total.saturating_add(ns);
                    }
                }
                None => {
                    sql_map.insert(conn_id, ProcessCpuTimeRecord { sql_id, total: ns });
                }
            }
        }
        for (conn_id, rec) in sql_map {
            updater.update_process_cpu_time(conn_id, rec.sql_id, Duration::from_nanos(rec.total));
        }
    }

    /// Test helper: overrides the 1s collect tick period.
    // glue: deterministic tick interval override for unit tests
    #[cfg(test)]
    pub(crate) fn set_collect_interval_for_test(&self, interval: Option<Duration>) {
        *self.inner.collect_interval_override.lock() = interval;
    }
}

impl CpuCollectorController for SqlCpuCollector {
    // glue: CpuCollectorController trait impl
    fn start(&self) {
        SqlCpuCollector::start(self);
    }

    // glue: CpuCollectorController trait impl
    fn start_on(&self, handle: &Handle) {
        SqlCpuCollector::start_on(self, handle);
    }

    // glue: CpuCollectorController trait impl
    fn stop(&self) {
        SqlCpuCollector::stop(self);
    }

    // glue: CpuCollectorController async shutdown impl
    fn stop_async(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(SqlCpuCollector::stop_async(self))
    }

    // glue: CpuCollectorController trait impl
    fn set_process_cpu_updater(&self, updater: Option<Arc<dyn ProcessCpuTimeUpdater>>) {
        SqlCpuCollector::set_process_cpu_updater(self, updater);
    }
}

#[derive(Default)]
pub(crate) struct SqlStats {
    pub plans: HashMap<SmallDigest, u64>,
    pub total: u64,
}

impl SqlStats {
    /// Adjusts `plans` to account for compile-phase (`plan_digest == ""`) CPU time
    /// (Go `sqlStats.tune`, `pkg/util/topsql/collector/cpu.go:263-283`).
    // go: sqlStats.tune L1
    pub(crate) fn tune(&mut self) {
        if self.plans.is_empty() {
            self.plans.insert(SmallDigest::EMPTY, self.total);
            return;
        }
        if self.plans.len() == 1 {
            if let Some(val) = self.plans.values_mut().next() {
                *val = self.total;
            }
            return;
        }
        let plan_total = self.plans.values().copied().fold(0u64, u64::saturating_add);
        let optimize = self.total.saturating_sub(plan_total);
        if optimize == 0 {
            return;
        }
        let entry = self.plans.entry(SmallDigest::EMPTY).or_insert(0);
        *entry = entry.saturating_add(optimize);
    }
}

struct ProcessCpuTimeRecord {
    sql_id: u64,
    total: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockCollector {
        batches: Mutex<Vec<Vec<SqlCpuTimeRecord>>>,
    }

    impl MockCollector {
        // glue: test mock constructor
        fn new() -> Arc<Self> {
            Arc::new(Self {
                batches: Mutex::new(Vec::new()),
            })
        }
    }

    impl Collector for MockCollector {
        // glue: test mock Collector impl
        fn collect(&self, stats: Vec<SqlCpuTimeRecord>) {
            self.batches.lock().push(stats);
        }
    }

    struct MockUpdater {
        updates: Mutex<HashMap<(u64, u64), Duration>>,
    }

    impl MockUpdater {
        // glue: test mock constructor
        fn new() -> Arc<Self> {
            Arc::new(Self {
                updates: Mutex::new(HashMap::new()),
            })
        }
    }

    impl ProcessCpuTimeUpdater for MockUpdater {
        // glue: test mock ProcessCpuTimeUpdater impl
        fn update_process_cpu_time(&self, conn_id: u64, sql_id: u64, cpu_time: Duration) {
            self.updates.lock().insert((conn_id, sql_id), cpu_time);
        }
    }

    struct TopSqlRuntimeGuard {
        _lock: parking_lot::MutexGuard<'static, ()>,
        prev_state: bool,
        prev_runtime: bool,
    }

    impl TopSqlRuntimeGuard {
        // glue: lock and snapshot global Top SQL state + runtime cpu toggle
        fn lock() -> Self {
            let lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
            Self {
                _lock: lock,
                prev_state: topsql_state::top_sql_enabled(),
                prev_runtime: topsql_cpu::is_enabled(),
            }
        }
    }

    impl Drop for TopSqlRuntimeGuard {
        // glue: restore global Top SQL state + runtime cpu toggle
        fn drop(&mut self) {
            if self.prev_state {
                topsql_state::enable_top_sql();
            } else {
                topsql_state::disable_top_sql();
            }
            topsql_cpu::set_enabled(self.prev_runtime);
            let _ = topsql_cpu::drain_cpu_buckets();
        }
    }

    // glue: unit test covering all 3 branches of SqlStats::tune and spec §3.3 empty-plan invariant + 0ms preservation
    #[test]
    fn parse_buckets_empty_plan_invariant_tune_branches_and_zero_ms() {
        let mock = MockCollector::new();
        let collector = new_sql_cpu_collector(mock);

        let sql_no_plan = SmallDigest::from_slice(b"SQL-NO-PLAN");
        let sql_one_plan = SmallDigest::from_slice(b"SQL-ONE-PLAN");
        let sql_multi_plan = SmallDigest::from_slice(b"SQL-MULTI-PLAN");
        let sql_sub_ms = SmallDigest::from_slice(b"SQL-SUB-MS");
        let plan_a = SmallDigest::from_slice(b"PLAN-A");
        let plan_b = SmallDigest::from_slice(b"PLAN-B");

        let mut buckets = HashMap::new();
        // Empty sql_digest must be ignored.
        buckets.insert((SmallDigest::EMPTY, plan_a), 5_000_000);
        // 0 plans: compile-only CPU goes to plan_digest = "".
        buckets.insert((sql_no_plan, SmallDigest::EMPTY), 15_000_000);
        // 1 plan + empty compile phase: empty plan must NOT occupy a slot in `s.plans`,
        // so `tune()` folds the 10ms compile phase into PLAN-A -> 35ms total.
        buckets.insert((sql_one_plan, SmallDigest::EMPTY), 10_000_000);
        buckets.insert((sql_one_plan, plan_a), 25_000_000);
        // 2 plans + empty compile phase: remaining 100ms attributed to plan_digest = "".
        buckets.insert((sql_multi_plan, SmallDigest::EMPTY), 100_000_000);
        buckets.insert((sql_multi_plan, plan_a), 200_000_000);
        buckets.insert((sql_multi_plan, plan_b), 300_000_000);
        // Sub-millisecond entry: must be preserved with cpu_time_ms == 0 (Go cpu.go:227-231).
        buckets.insert((sql_sub_ms, plan_a), 500_000);

        let stats = collector.parse_cpu_profile_by_sql_labels(buckets);
        let by_key: HashMap<(Vec<u8>, Vec<u8>), u32> = stats
            .into_iter()
            .map(|r| ((r.sql_digest, r.plan_digest), r.cpu_time_ms))
            .collect();

        assert_eq!(by_key.len(), 6);
        assert_eq!(by_key.get(&(b"SQL-NO-PLAN".to_vec(), vec![])), Some(&15));
        assert_eq!(
            by_key.get(&(b"SQL-ONE-PLAN".to_vec(), b"PLAN-A".to_vec())),
            Some(&35)
        );
        assert!(!by_key.contains_key(&(b"SQL-ONE-PLAN".to_vec(), vec![])));
        assert_eq!(
            by_key.get(&(b"SQL-MULTI-PLAN".to_vec(), vec![])),
            Some(&100)
        );
        assert_eq!(
            by_key.get(&(b"SQL-MULTI-PLAN".to_vec(), b"PLAN-A".to_vec())),
            Some(&200)
        );
        assert_eq!(
            by_key.get(&(b"SQL-MULTI-PLAN".to_vec(), b"PLAN-B".to_vec())),
            Some(&300)
        );
        assert_eq!(
            by_key.get(&(b"SQL-SUB-MS".to_vec(), b"PLAN-A".to_vec())),
            Some(&0)
        );
    }

    // glue: unit test for Go parseCPUProfileForProcess reverse-order latest sql_id semantics
    #[test]
    fn parse_cpu_profile_for_process_keeps_latest_sql_id_per_conn() {
        let mock = MockCollector::new();
        let collector = new_sql_cpu_collector(mock);
        let updater = MockUpdater::new();
        collector.set_process_cpu_updater(Some(updater.clone()));

        // Reverse order sees conn 1 sql 2 (5ms + 7ms = 12ms), ignoring older sql 1 (100ms).
        // conn 2 sees sql 1 first in reverse (3ms), then higher sql 5 (9ms) resets total.
        let samples = [
            (1, 1, 100_000_000),
            (1, 2, 5_000_000),
            (1, 2, 7_000_000),
            (2, 5, 9_000_000),
            (2, 1, 3_000_000),
        ];
        collector.parse_cpu_profile_for_process(&samples);

        let got = updater.updates.lock();
        assert_eq!(got.get(&(1, 2)), Some(&Duration::from_millis(12)));
        assert!(!got.contains_key(&(1, 1)));
        assert_eq!(got.get(&(2, 5)), Some(&Duration::from_millis(9)));
        assert!(!got.contains_key(&(2, 1)));
    }

    // glue: async unit test for collect_sql_cpu_loop toggle and runtime CPU bucket draining
    #[tokio::test]
    async fn collector_loop_toggles_runtime_flag_and_stops_cleanly() {
        let _g = TopSqlRuntimeGuard::lock();
        topsql_state::disable_top_sql();
        topsql_cpu::set_enabled(false);

        let mock = MockCollector::new();
        let collector = new_sql_cpu_collector(mock.clone());
        collector.set_collect_interval_for_test(Some(Duration::from_millis(20)));
        collector.start_on(&tokio::runtime::Handle::current());

        tokio::time::sleep(Duration::from_millis(45)).await;
        assert!(!topsql_cpu::is_enabled());

        topsql_state::enable_top_sql();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !topsql_cpu::is_enabled() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "collector loop failed to enable tidb_runtime::topsql_cpu"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        topsql_state::disable_top_sql();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while topsql_cpu::is_enabled() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "collector loop failed to disable tidb_runtime::topsql_cpu"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        collector.stop_async().await;
        assert!(!topsql_cpu::is_enabled());
    }

    // glue: verifies sync `stop()` signals stop and waits for loop exit without aborting
    #[test]
    fn collector_stop_joins_loop_without_abort() {
        let _g = TopSqlRuntimeGuard::lock();
        topsql_state::enable_top_sql();
        topsql_cpu::set_enabled(false);

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mock = MockCollector::new();
        let collector = new_sql_cpu_collector(mock);
        collector.set_collect_interval_for_test(Some(Duration::from_millis(20)));
        collector.start_on(rt.handle());

        rt.block_on(async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            while !topsql_cpu::is_enabled() {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "collector loop failed to enable runtime flag"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });

        // Sync stop() from a non-Tokio thread must join collect_sql_cpu_loop cleanly without abort.
        collector.stop();
        assert!(collector.inner.join_handle.lock().is_none());
        assert!(!topsql_cpu::is_enabled());
    }
}
