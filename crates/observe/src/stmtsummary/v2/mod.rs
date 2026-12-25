//! go-file: pkg/util/stmtsummary/v2/stmtsummary.go
//!
//! Persistent statements summary v2 (`D14.3` Part 2,
//! `specs/D14.3-observability-followup/stmtsummary-v2-spec.md`).
//!
//! Manages the global [`StmtSummary`] single-window LRU + evicted aggregation bucket,
//! background 1-second rotation loop with asynchronous non-blocking disk persistence,
//! graceful close/flush, `sessionctx` dynamic system-variable hooks, and top-level v1/v2
//! dispatch proxies.

pub mod column;
pub mod logger;
pub mod reader;
pub mod record;

use std::collections::{BTreeMap, HashMap, HashSet};
#[cfg(test)]
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql;
use tidb_sessionctx::kvcache::{Key as _, SimpleLRUCache, new_simple_lru_cache};
use tidb_sessionctx::variable::hook_state::stmt_summary as stmt_summary_hooks;
use tidb_types::datum::{Datum, GoValue, new_datum};
use tidb_types::time::{from_go_time, new_time};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

use self::logger::{PersistWindow, StmtLogConfig, StmtLogStorage, StmtStorage};
use self::record::StmtRecord;
use super::statement_summary::{BindableStmt, StmtDigestKey, StmtExecInfo, StmtSummaryByDigestMap};

const DEFAULT_ENABLED: bool = true;
const DEFAULT_ENABLE_INTERNAL_QUERY: bool = false;
const DEFAULT_MAX_STMT_COUNT: u32 = 3000;
const DEFAULT_MAX_SQL_LENGTH: u32 = 4096;
const DEFAULT_REFRESH_INTERVAL: u32 = 30 * 60; // 30 min
const DEFAULT_ROTATE_CHECK_INTERVAL_SECS: u64 = 1;

/// Global persistent statements summary instance (`GlobalStmtSummary`).
static GLOBAL_STMT_SUMMARY: RwLock<Option<Arc<StmtSummary>>> = RwLock::new(None);

/// Returns whether persistent statements summary v2 (`tidb_stmt_summary_enable_persistent`)
/// is enabled in the instance configuration.
// glue: shared persistent-mode check for stmtsummary v2 dispatch
pub fn is_persistent_enabled() -> bool {
    tidb_base::config::get_global_config()
        .instance
        .stmt_summary_enable_persistent
}

/// Returns a clone of the initialized [`GLOBAL_STMT_SUMMARY`], if any.
// glue: global StmtSummary accessor for readers and hooks
pub fn global_stmt_summary() -> Option<Arc<StmtSummary>> {
    GLOBAL_STMT_SUMMARY.read().clone()
}

/// Hook for `record::max_sql_length()` to query `GlobalStmtSummary.MaxSQLLength()`.
// glue: bridge from v2::record::max_sql_length to GlobalStmtSummary
pub(crate) fn global_max_sql_length() -> Option<u32> {
    #[cfg(test)]
    if let Some(v) = TEST_MAX_SQL_LENGTH_OVERRIDE.load() {
        return Some(v);
    }
    GLOBAL_STMT_SUMMARY
        .read()
        .as_ref()
        .map(|s| s.max_sql_length())
}

/// Initializes [`GLOBAL_STMT_SUMMARY`] and registers `sessionctx` dynamic option hooks.
///
/// Production callers should prefer [`setup_on`] with `ControlRuntime`.
// go: Setup L2 (spawns async Tokio task on current runtime if available and registers sessionctx V2Ops)
pub fn setup(cfg: &StmtLogConfig) -> Result<(), Error> {
    let summary = StmtSummary::new(cfg)?;
    install_global_summary(summary);
    Ok(())
}

/// Initializes [`GLOBAL_STMT_SUMMARY`] on an explicit Tokio runtime handle (`ControlRuntime`)
/// and registers `sessionctx` dynamic option hooks.
// glue: ControlRuntime handle injection for global v2 setup
pub fn setup_on(handle: &Handle, cfg: &StmtLogConfig) -> Result<(), Error> {
    let summary = StmtSummary::new_on(handle, cfg)?;
    install_global_summary(summary);
    Ok(())
}

// glue: installs global StmtSummary and registers sessionctx V2Ops hook
fn install_global_summary(summary: Arc<StmtSummary>) {
    *stmt_summary_hooks::V2.write() =
        Some(Arc::clone(&summary) as Arc<dyn stmt_summary_hooks::V2Ops>);
    *GLOBAL_STMT_SUMMARY.write() = Some(summary);
}

/// Closes [`GLOBAL_STMT_SUMMARY`] synchronously and unregisters `sessionctx` dynamic hooks.
///
/// Async callers (such as server shutdown) should prefer [`close_async`].
// go: Close L2 (unregisters sessionctx V2Ops and flushes synchronously)
pub fn close() {
    *stmt_summary_hooks::V2.write() = None;
    let summary = GLOBAL_STMT_SUMMARY.write().take();
    if let Some(s) = summary {
        s.close();
    }
}

/// Async counterpart to [`close`] that awaits background rotation exit, in-flight disk
/// persistence completion, final window flush, and `sync()`.
// glue: async shutdown helper for Tokio callers
pub async fn close_async() {
    *stmt_summary_hooks::V2.write() = None;
    let summary = GLOBAL_STMT_SUMMARY.write().take();
    if let Some(s) = summary {
        s.close_async().await;
    }
}

/// Looks up normalized SQL text by digest from the active statements summary store
/// (v2 current memory window when persistent mode is enabled, v1 map otherwise).
// glue: local digest text lookup for TIDB_TRX / DEADLOCKS / DATA_LOCK_WAITS
pub fn lookup_digest_texts(digests: &mut HashMap<String, String>) {
    if digests.is_empty() {
        return;
    }
    if is_persistent_enabled() {
        if let Some(s) = global_stmt_summary() {
            s.lookup_digest_texts(digests);
        }
        return;
    }
    StmtSummaryByDigestMap.lookup_digest_texts(digests);
}

/// Async digest text lookup covering both the current in-memory window and persisted v2 disk
/// history files (matching Go `SQLDigestTextRetriever` querying `STATEMENTS_SUMMARY UNION DISTINCT
/// STATEMENTS_SUMMARY_HISTORY`).
///
/// Checks the current memory window first; only if any requested digest is still empty does it
/// open a `HistoryReader` filtered to those missing digests (`DIGEST`, `DIGEST_TEXT`, no time
/// range) and closes it immediately once every missing digest is resolved. Propagates history
/// file-IO errors matching Go `SQLDigestTextRetriever.RetrieveLocal` / `infoschema_reader.go:3070`.
// glue: async local digest text lookup with v2 HistoryReader fallback for disk-only digests
pub async fn lookup_digest_texts_async(
    digests: &mut HashMap<String, String>,
) -> Result<(), tidb_base::Error> {
    if digests.is_empty() {
        return Ok(());
    }
    if !is_persistent_enabled() {
        StmtSummaryByDigestMap.lookup_digest_texts(digests);
        return Ok(());
    }
    if let Some(s) = global_stmt_summary() {
        s.lookup_digest_texts(digests);
    }
    let missing: std::collections::HashSet<String> = digests
        .iter()
        .filter(|(_, v)| v.is_empty())
        .map(|(k, _)| k.clone())
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let remaining = missing.len();
    let mut history = reader::new_history_reader(
        &[column::DigestStr, column::DigestTextStr],
        String::new(),
        gotime::utc(),
        None,
        true,
        Some(missing),
        Vec::new(),
        2,
    )
    .await?;
    fill_digest_texts_from_history(&mut history, digests, remaining).await
}

// glue: drain HistoryReader batches into digest-text map, closing reader before returning any read error
pub(crate) async fn fill_digest_texts_from_history(
    history: &mut reader::HistoryReader,
    digests: &mut HashMap<String, String>,
    mut remaining: usize,
) -> Result<(), Error> {
    let mut read_err = None;
    while remaining > 0 {
        match history.rows_async().await {
            Ok(Some(rows)) => {
                for row in rows {
                    if row.len() >= 2
                        && !row[0].is_null()
                        && !row[1].is_null()
                        && let Ok(digest) = std::str::from_utf8(row[0].get_string())
                        && let Some(slot) = digests.get_mut(digest)
                        && slot.is_empty()
                    {
                        let text = String::from_utf8_lossy(row[1].get_string());
                        if !text.is_empty() {
                            *slot = text.into_owned();
                            remaining -= 1;
                            if remaining == 0 {
                                break;
                            }
                        }
                    }
                }
            }
            Ok(None) => break,
            Err(err) => {
                read_err = Some(err);
                break;
            }
        }
    }
    let _ = history.close_async().await;
    if let Some(err) = read_err {
        return Err(err);
    }
    Ok(())
}

type NowFn = Arc<dyn Fn() -> gotime::Time + Send + Sync>;

/// Tracks in-flight async persistence tasks for `close` / `close_async` draining.
struct InFlightCounter {
    count: AtomicUsize,
    notify: Notify,
}

impl InFlightCounter {
    // glue: create in-flight persistence tracker
    fn new() -> Self {
        Self {
            count: AtomicUsize::new(0),
            notify: Notify::new(),
        }
    }

    // glue: increment in-flight count and return RAII drop guard
    fn acquire(self: &Arc<Self>) -> InFlightGuard {
        self.count.fetch_add(1, Ordering::SeqCst);
        InFlightGuard {
            counter: Arc::clone(self),
        }
    }

    // glue: wait until all in-flight persistence tasks have completed
    async fn wait_zero(&self) {
        loop {
            let notified = self.notify.notified();
            if self.count.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }
}

struct InFlightGuard {
    counter: Arc<InFlightCounter>,
}

impl Drop for InFlightGuard {
    // glue: decrement in-flight count and wake close waiters even on panic unwind
    fn drop(&mut self) {
        if self.counter.count.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.counter.notify.notify_waiters();
        }
    }
}

/// Complete persistent statements summary engine (`StmtSummary`).
///
/// Lock order invariant (NEVER invert): `window_lock` -> `record.lock()` -> `evicted.{keys,other}`.
pub struct StmtSummary {
    opt_enabled: AtomicBool,
    opt_enable_internal_query: AtomicBool,
    opt_max_stmt_count: AtomicU32,
    opt_max_sql_length: AtomicU32,
    opt_refresh_interval: AtomicU32,

    window_lock: Mutex<StmtWindow>,
    storage: Arc<dyn StmtStorage>,
    closed: AtomicBool,

    stop_tx: Mutex<Option<watch::Sender<bool>>>,
    rotate_handle: Mutex<Option<JoinHandle<()>>>,
    runtime_handle: Mutex<Option<Handle>>,
    in_flight_persists: Arc<InFlightCounter>,
    now_fn: Mutex<NowFn>,
    rotate_check_interval: Mutex<Duration>,
}

impl StmtSummary {
    /// Creates a new [`StmtSummary`] from `cfg` and starts `rotate_loop` on the current Tokio
    /// runtime if active.
    // go: NewStmtSummary L2 (spawns async Tokio task instead of Go goroutine)
    pub fn new(cfg: &StmtLogConfig) -> Result<Arc<Self>, Error> {
        let s = Self::build(
            cfg,
            Arc::new(StmtLogStorage::new(cfg)),
            DEFAULT_MAX_STMT_COUNT as usize,
            DEFAULT_REFRESH_INTERVAL,
        )?;
        match Handle::try_current() {
            Ok(handle) => s.spawn_rotate_loop(&handle),
            Err(_) => {
                // log-skip: Rust-only warning when StmtSummary::new is invoked outside a Tokio runtime
                tidb_base::log_warn!(
                    "stmtsummary v2 new called without active tokio runtime; use new_on",
                    "category" => "stmt-summary",
                );
            }
        }
        Ok(s)
    }

    /// Creates a new [`StmtSummary`] and starts `rotate_loop` on `handle` (`ControlRuntime`).
    // glue: ControlRuntime handle injection for StmtSummary
    pub fn new_on(handle: &Handle, cfg: &StmtLogConfig) -> Result<Arc<Self>, Error> {
        let s = Self::build(
            cfg,
            Arc::new(StmtLogStorage::new(cfg)),
            DEFAULT_MAX_STMT_COUNT as usize,
            DEFAULT_REFRESH_INTERVAL,
        )?;
        s.spawn_rotate_loop(handle);
        Ok(s)
    }

    // glue: shared constructor for production and test StmtSummary instances
    fn build(
        cfg: &StmtLogConfig,
        storage: Arc<dyn StmtStorage>,
        initial_capacity: usize,
        refresh_interval: u32,
    ) -> Result<Arc<Self>, Error> {
        if cfg.filename.is_empty() {
            return Err(Error::plain("stmtsummary: empty filename"));
        }
        Ok(Arc::new(Self {
            opt_enabled: AtomicBool::new(DEFAULT_ENABLED),
            opt_enable_internal_query: AtomicBool::new(DEFAULT_ENABLE_INTERNAL_QUERY),
            opt_max_stmt_count: AtomicU32::new(DEFAULT_MAX_STMT_COUNT),
            opt_max_sql_length: AtomicU32::new(DEFAULT_MAX_SQL_LENGTH),
            opt_refresh_interval: AtomicU32::new(refresh_interval),
            window_lock: Mutex::new(StmtWindow::new(gotime::now(), initial_capacity.max(1))),
            storage,
            closed: AtomicBool::new(false),
            stop_tx: Mutex::new(None),
            rotate_handle: Mutex::new(None),
            runtime_handle: Mutex::new(None),
            in_flight_persists: Arc::new(InFlightCounter::new()),
            now_fn: Mutex::new(Arc::new(gotime::now)),
            rotate_check_interval: Mutex::new(Duration::from_secs(
                DEFAULT_ROTATE_CHECK_INTERVAL_SECS,
            )),
        }))
    }

    // glue: spawns panic-recoverable rotate_loop on the provided Tokio handle
    fn spawn_rotate_loop(self: &Arc<Self>, handle: &Handle) {
        let (stop_tx, mut stop_rx) = watch::channel(false);
        *self.stop_tx.lock() = Some(stop_tx);
        *self.runtime_handle.lock() = Some(handle.clone());
        let this = Arc::clone(self);
        let rt_handle = handle.clone();
        let join = handle.spawn(async move {
            loop {
                match tidb_base::panic_guard::catch_unwind_future(
                    this.rotate_loop(&mut stop_rx, &rt_handle),
                )
                .await
                {
                    Ok(()) => break,
                    Err((payload, bt)) => {
                        let r = tidb_base::panic_guard::panic_payload_message(payload.as_ref());
                        let stack = bt.unwrap_or_else(|| {
                            std::backtrace::Backtrace::force_capture().to_string()
                        });
                        // log-skip: Rust panic-recovery guard for stmtsummary rotateLoop
                        tidb_base::log_error!(
                            "panic in stmtsummary rotateLoop, rerun",
                            "r" => r.as_str(),
                            "stack trace" => stack.as_str(),
                        );
                        tidb_metrics::panicked("stmt-summary");
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        });
        *self.rotate_handle.lock() = Some(join);
    }

    /// Creates a new [`StmtSummary`] backed by [`MockStmtStorage`] for testing without starting
    /// the background rotation loop.
    // go: NewStmtSummary4Test L1
    #[cfg(test)]
    pub fn new_for_test(max_stmt_count: usize) -> (Arc<Self>, Arc<MockStmtStorage>) {
        let storage = Arc::new(MockStmtStorage::default());
        let s = Self::new_with_storage_for_test(
            max_stmt_count,
            60 * 60 * 24 * 365, // 1 year
            Arc::clone(&storage) as Arc<dyn StmtStorage>,
        );
        (s, storage)
    }

    // glue: test constructor allowing custom StmtStorage injection
    #[cfg(test)]
    pub(crate) fn new_with_storage_for_test(
        max_stmt_count: usize,
        refresh_interval: u32,
        storage: Arc<dyn StmtStorage>,
    ) -> Arc<Self> {
        let cfg = StmtLogConfig {
            filename: "test-statements.log".to_owned(),
            file_max_size: 64,
            file_max_days: 3,
            file_max_backups: 0,
        };
        Self::build(&cfg, storage, max_stmt_count, refresh_interval)
            .expect("non-empty test filename")
    }

    // glue: reads current timestamp via injectable clock
    pub(crate) fn now(&self) -> gotime::Time {
        let f = Arc::clone(&self.now_fn.lock());
        f()
    }

    /// Returns whether the `StmtSummary` is enabled.
    // go: StmtSummary.Enabled L1
    pub fn enabled(&self) -> bool {
        self.opt_enabled.load(Ordering::SeqCst)
    }

    /// Enables or disables `StmtSummary`. When disabled, clears in-memory window data
    /// (persisted history files remain intact).
    // go: StmtSummary.SetEnabled L1
    pub fn set_enabled(&self, v: bool) -> Result<(), Error> {
        self.opt_enabled.store(v, Ordering::SeqCst);
        if !v {
            self.clear();
        }
        Ok(())
    }

    /// Returns whether internal queries are recorded.
    // go: StmtSummary.EnableInternalQuery L1
    pub fn enable_internal_query(&self) -> bool {
        self.opt_enable_internal_query.load(Ordering::SeqCst)
    }

    /// Enables or disables internal query recording. When disabled, clears internal queries
    /// from the current in-memory window.
    // go: StmtSummary.SetEnableInternalQuery L1
    pub fn set_enable_internal_query(&self, v: bool) -> Result<(), Error> {
        self.opt_enable_internal_query.store(v, Ordering::SeqCst);
        if !v {
            self.clear_internal();
        }
        Ok(())
    }

    /// Returns the maximum number of statements kept in the current window.
    // go: StmtSummary.MaxStmtCount L1
    pub fn max_stmt_count(&self) -> u32 {
        self.opt_max_stmt_count.load(Ordering::SeqCst)
    }

    /// Sets the maximum number of statements in the current window (clamped to `>= 1`).
    // go: StmtSummary.SetMaxStmtCount L1
    pub fn set_max_stmt_count(&self, mut v: u32) -> Result<(), Error> {
        if v < 1 {
            v = 1;
        }
        self.opt_max_stmt_count.store(v, Ordering::SeqCst);
        let mut w = self.window_lock.lock();
        let _ = w.lru.set_capacity(v as usize);
        Ok(())
    }

    /// Returns the maximum recorded SQL length in bytes.
    // go: StmtSummary.MaxSQLLength L1
    pub fn max_sql_length(&self) -> u32 {
        self.opt_max_sql_length.load(Ordering::SeqCst)
    }

    /// Sets the maximum recorded SQL length in bytes.
    // go: StmtSummary.SetMaxSQLLength L1
    pub fn set_max_sql_length(&self, v: u32) -> Result<(), Error> {
        self.opt_max_sql_length.store(v, Ordering::SeqCst);
        Ok(())
    }

    /// Returns the window rotation interval in seconds.
    // go: StmtSummary.RefreshInterval L1
    pub fn refresh_interval(&self) -> u32 {
        self.opt_refresh_interval.load(Ordering::SeqCst)
    }

    /// Sets the window rotation interval in seconds (clamped to `>= 1`).
    // go: StmtSummary.SetRefreshInterval L1
    pub fn set_refresh_interval(&self, mut v: u32) -> Result<(), Error> {
        if v < 1 {
            v = 1;
        }
        self.opt_refresh_interval.store(v, Ordering::SeqCst);
        Ok(())
    }

    /// Adds a single [`StmtExecInfo`] to the current statistics window.
    // go: StmtSummary.Add L1
    pub fn add(&self, info: &StmtExecInfo<'_>) {
        if self.closed.load(Ordering::SeqCst) {
            return;
        }
        let mut k = StmtDigestKey::default();
        k.init(
            &info.schema_name,
            &info.digest,
            &info.prev_sql_digest,
            &info.plan_digest,
            &info.resource_group_name,
        );

        let record = {
            let mut w = self.window_lock.lock();
            if let Some(existing) = w.lru.get(&k) {
                Arc::clone(existing)
            } else {
                let rec = Arc::new(Mutex::new(StmtRecord::new(info)));
                w.lru.put(k, Arc::clone(&rec));
                rec
            }
        };

        record.lock().add(info);
    }

    /// Returns the evicted statement summary row `[BEGIN_TIME, END_TIME, EVICTED_COUNT]`
    /// for the current window, or `None` if no statements were evicted.
    // go: StmtSummary.Evicted L1
    pub fn evicted(&self) -> Option<Vec<Datum>> {
        let (count, begin) = {
            let w = self.window_lock.lock();
            (w.evicted.count() as i64, w.begin.clone())
        };
        if count == 0 {
            return None;
        }
        let begin_datum = new_datum(GoValue::Time(new_time(
            from_go_time(&begin),
            mysql::TypeTimestamp,
            0,
        )));
        let end_datum = new_datum(GoValue::Time(new_time(
            from_go_time(&self.now()),
            mysql::TypeTimestamp,
            0,
        )));
        let count_datum = new_datum(GoValue::Int64(count));
        Some(vec![begin_datum, end_datum, count_datum])
    }

    /// Clears all in-memory data in the current window (persisted data is unaffected).
    // go: StmtSummary.Clear L1
    pub fn clear(&self) {
        self.window_lock.lock().clear();
    }

    /// Clears all internal queries in the current window while preserving Go's promoting
    /// `lru.Get(k)` traversal order (`stmtsummary.go:299-303`) and locking each record to
    /// inspect `is_internal` without data races.
    // go: StmtSummary.ClearInternal L1
    pub fn clear_internal(&self) {
        let mut w = self.window_lock.lock();
        let keys: Vec<StmtDigestKey> = w.lru.keys().into_iter().cloned().collect();
        for k in keys {
            let is_internal = w.lru.get(&k).map(|rec| rec.lock().is_internal);
            if is_internal == Some(true) {
                w.lru.delete(&k);
            }
        }
    }

    /// Stops background rotation, waits for in-flight persistence, marks closed, and flushes
    /// + syncs the final window synchronously.
    // go: StmtSummary.Close L2 (joins Tokio rotateLoop and drains in-flight blocking persists)
    pub fn close(&self) {
        if let Some(tx) = self.stop_tx.lock().take() {
            let _ = tx.send(true);
        }
        let join = self.rotate_handle.lock().take();
        let rt = self.runtime_handle.lock().take();
        let in_flight = Arc::clone(&self.in_flight_persists);
        let wait_bg = async move {
            if let Some(j) = join {
                let _ = j.await;
            }
            in_flight.wait_zero().await;
        };
        if let Some(rt) = rt {
            match Handle::try_current() {
                Err(_) => {
                    #[allow(clippy::disallowed_methods)]
                    rt.block_on(wait_bg);
                }
                Ok(current) if current.runtime_flavor() == RuntimeFlavor::MultiThread => {
                    tidb_runtime::block_in_place("stmt_summary_close", || {
                        #[allow(clippy::disallowed_methods)]
                        rt.block_on(wait_bg);
                    });
                }
                Ok(_) => {
                    // log-skip: Rust-only warning when sync close() is called on a current-thread Tokio runtime
                    tidb_base::log_warn!(
                        "stmtsummary v2 close called on current-thread tokio runtime; use close_async",
                        "category" => "stmt-summary",
                    );
                }
            }
        }
        self.closed.store(true, Ordering::SeqCst);
        self.flush();
    }

    /// Async counterpart to [`Self::close`] that awaits background rotation exit, drains all
    /// in-flight persistence tasks, and runs the final `flush()` + `sync()` on a blocking thread.
    // glue: async shutdown helper for Tokio callers
    pub async fn close_async(self: &Arc<Self>) {
        if let Some(tx) = self.stop_tx.lock().take() {
            let _ = tx.send(true);
        }
        let join = self.rotate_handle.lock().take();
        let _ = self.runtime_handle.lock().take();
        if let Some(j) = join {
            let _ = j.await;
        }
        self.in_flight_persists.wait_zero().await;
        self.closed.store(true, Ordering::SeqCst);
        let this = Arc::clone(self);
        let _ = tokio::task::spawn_blocking(move || {
            this.flush();
        })
        .await;
    }

    /// Swaps out the current window, persists it if non-empty, and calls `storage.sync()`.
    // go: StmtSummary.flush L1
    pub(crate) fn flush(&self) {
        let now = self.now();
        let old = {
            let mut w = self.window_lock.lock();
            std::mem::replace(
                &mut *w,
                StmtWindow::new(now.clone(), self.max_stmt_count().max(1) as usize),
            )
        };

        if old.has_data() {
            old.persist_into(self.storage.as_ref(), now);
        }
        if let Err(err) = self.storage.sync() {
            let err_str = err.to_string();
            tidb_base::log_error!(
                "sync stmt summary failed",
                "error" => err_str.as_str(),
            );
        }
    }

    /// Returns bindable DML/SELECT statements from the current memory window whose
    /// `exec_count > cnt` and `auth_users` is non-empty.
    // go: StmtSummary.GetMoreThanCntBindableStmt L1
    pub fn get_more_than_cnt_bindable_stmt(&self, cnt: i64) -> Vec<BindableStmt> {
        let values: Vec<Arc<Mutex<StmtRecord>>> = {
            let w = self.window_lock.lock();
            w.lru.values().into_iter().map(Arc::clone).collect()
        };
        let mut stmts = Vec::with_capacity(values.len());
        for rec_arc in values {
            let rec = rec_arc.lock();
            if matches!(
                rec.stmt_type.as_str(),
                "Select" | "Delete" | "Update" | "Insert" | "Replace"
            ) && !rec.auth_users.is_empty()
                && rec.exec_count > cnt
            {
                let query = if rec.prepared {
                    rec.normalized_sql.clone()
                } else {
                    tidb_parser::go_utf8_replace_per_byte(&rec.sample_sql)
                };
                stmts.push(BindableStmt {
                    schema: rec.schema_name.clone(),
                    query,
                    plan_hint: rec.plan_hint.clone(),
                    charset: rec.charset.clone(),
                    collation: rec.collation.clone(),
                    users: rec.auth_users.keys().cloned().collect(),
                });
            }
        }
        stmts
    }

    /// Background 1-second loop checking whether the current window has expired and rotating it.
    // go: StmtSummary.rotateLoop L2 (uses Tokio interval + select instead of Go time.NewTicker)
    async fn rotate_loop(&self, stop_rx: &mut watch::Receiver<bool>, handle: &Handle) {
        let period = *self.rotate_check_interval.lock();
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        return;
                    }
                }
                _ = ticker.tick() => {
                    let now = self.now();
                    let interval_ns = i64::from(self.refresh_interval()).saturating_mul(1_000_000_000);
                    let mut w = self.window_lock.lock();
                    if now.after(&w.begin.add(interval_ns)) {
                        self.rotate(&mut w, now, Some(handle));
                    }
                }
            }
        }
    }

    /// Rotates the locked current window and dispatches asynchronous disk persistence if the
    /// rotated window has data.
    // go: StmtSummary.rotate L2 (dispatches spawn_blocking persist with panic recovery and in-flight tracking)
    pub(crate) fn rotate(&self, w: &mut StmtWindow, now: gotime::Time, handle: Option<&Handle>) {
        let old = std::mem::replace(
            w,
            StmtWindow::new(now.clone(), self.max_stmt_count().max(1) as usize),
        );
        if !old.has_data() {
            return;
        }
        let storage = Arc::clone(&self.storage);
        if let Some(h) = handle {
            let guard = self.in_flight_persists.acquire();
            h.spawn_blocking(move || {
                let _guard = guard;
                if let Err((payload, bt)) = tidb_base::panic_guard::catch_unwind_capture(
                    std::panic::AssertUnwindSafe(|| {
                        old.persist_into(storage.as_ref(), now);
                    }),
                ) {
                    let r = tidb_base::panic_guard::panic_payload_message(payload.as_ref());
                    let stack = bt
                        .unwrap_or_else(|| std::backtrace::Backtrace::force_capture().to_string());
                    // log-skip: Rust panic-recovery guard for async stmtsummary window persist
                    tidb_base::log_error!(
                        "panic in stmtsummary persist",
                        "r" => r.as_str(),
                        "stack trace" => stack.as_str(),
                    );
                    tidb_metrics::panicked("stmt-summary");
                }
            });
        } else {
            old.persist_into(storage.as_ref(), now);
        }
    }

    /// Test helper: locks `window_lock` and invokes [`Self::rotate`].
    // glue: convenience rotate wrapper for unit tests
    #[cfg(test)]
    pub(crate) fn rotate_for_test(&self, now: gotime::Time) {
        let handle = self
            .runtime_handle
            .lock()
            .clone()
            .or_else(|| Handle::try_current().ok());
        let mut w = self.window_lock.lock();
        self.rotate(&mut w, now, handle.as_ref());
    }

    /// Snapshots `(begin, records, evicted)` under `window_lock` for `MemReader` (Slice V2-3).
    // glue: lock-safe window snapshot for MemReader
    pub(crate) fn snapshot_window(
        &self,
    ) -> (gotime::Time, Vec<Arc<Mutex<StmtRecord>>>, Arc<StmtEvicted>) {
        let w = self.window_lock.lock();
        let records = w.lru.values().into_iter().map(Arc::clone).collect();
        (w.begin.clone(), records, Arc::clone(&w.evicted))
    }

    /// Populates missing normalized SQL texts in `digests` from the current memory window.
    // glue: v2 digest-to-SQL lookup for TIDB_TRX / DEADLOCKS / DATA_LOCK_WAITS
    pub fn lookup_digest_texts(&self, digests: &mut HashMap<String, String>) {
        if digests.is_empty() {
            return;
        }
        let (_, records, _) = self.snapshot_window();
        for rec_arc in records {
            let rec = rec_arc.lock();
            if let Some(slot) = digests.get_mut(&rec.digest)
                && slot.is_empty()
                && !rec.normalized_sql.is_empty()
            {
                *slot = rec.normalized_sql.clone();
            }
        }
    }

    // glue: test hook to override wall-clock time
    #[cfg(test)]
    pub(crate) fn set_now_fn_for_test(&self, f: NowFn) {
        *self.now_fn.lock() = f;
    }

    // glue: test hook to shorten rotate_loop ticker interval
    #[cfg(test)]
    pub(crate) fn set_rotate_check_interval_for_test(&self, d: Duration) {
        *self.rotate_check_interval.lock() = d;
    }
}

impl stmt_summary_hooks::V2Ops for StmtSummary {
    // glue: V2Ops dispatch to StmtSummary::set_enabled
    fn set_enabled(&self, v: bool) -> Result<(), Error> {
        StmtSummary::set_enabled(self, v)
    }

    // glue: V2Ops dispatch to StmtSummary::set_enable_internal_query
    fn set_enable_internal_query(&self, v: bool) -> Result<(), Error> {
        StmtSummary::set_enable_internal_query(self, v)
    }

    // glue: V2Ops dispatch to StmtSummary::set_refresh_interval
    fn set_refresh_interval(&self, v: u32) -> Result<(), Error> {
        StmtSummary::set_refresh_interval(self, v)
    }

    // glue: V2Ops dispatch to StmtSummary::set_max_stmt_count
    fn set_max_stmt_count(&self, v: u32) -> Result<(), Error> {
        StmtSummary::set_max_stmt_count(self, v)
    }

    // glue: V2Ops dispatch to StmtSummary::set_max_sql_length
    fn set_max_sql_length(&self, v: u32) -> Result<(), Error> {
        StmtSummary::set_max_sql_length(self, v)
    }
}

/// Single statistical window holding an LRU cache of records and an evicted aggregation bucket
/// (`stmtWindow`).
pub(crate) struct StmtWindow {
    pub(crate) begin: gotime::Time,
    pub(crate) lru: SimpleLRUCache<StmtDigestKey, Arc<Mutex<StmtRecord>>>,
    pub(crate) evicted: Arc<StmtEvicted>,
}

impl StmtWindow {
    /// Creates a new `StmtWindow` starting at `begin` with LRU capacity `capacity`.
    // go: newStmtWindow L1
    pub(crate) fn new(begin: gotime::Time, capacity: usize) -> Self {
        let evicted = Arc::new(StmtEvicted::new());
        let mut lru = new_simple_lru_cache(capacity.max(1), 0.0, 0);
        Self::bind_on_evict(&mut lru, &evicted);
        Self {
            begin,
            lru,
            evicted,
        }
    }

    // glue: binds LRU eviction callback to the window's active StmtEvicted bucket
    fn bind_on_evict(
        lru: &mut SimpleLRUCache<StmtDigestKey, Arc<Mutex<StmtRecord>>>,
        evicted: &Arc<StmtEvicted>,
    ) {
        let evicted_cb = Arc::clone(evicted);
        lru.set_on_evict(Box::new(move |k, v| {
            let rec = v.lock();
            evicted_cb.add(k, &rec);
        }));
    }

    /// Clears all cached entries and resets the evicted aggregation bucket (re-binding
    /// `on_evict` so future evictions target the fresh bucket without mutating older snapshots).
    // go: stmtWindow.clear L1
    pub(crate) fn clear(&mut self) {
        self.lru.delete_all();
        self.evicted = Arc::new(StmtEvicted::new());
        Self::bind_on_evict(&mut self.lru, &self.evicted);
    }

    // glue: checks whether the window has live LRU entries to persist (Go `stmtsummary.go:325,382`: `lru.Size() > 0`)
    fn has_data(&self) -> bool {
        self.lru.size() > 0
    }

    // glue: converts owned window to PersistWindow and forwards to storage.persist
    fn persist_into(self, storage: &dyn StmtStorage, end: gotime::Time) {
        let records: Vec<Arc<Mutex<StmtRecord>>> =
            self.lru.values().into_iter().map(Arc::clone).collect();
        let pw = PersistWindow {
            begin: self.begin,
            records: &records,
            evicted_other: &self.evicted.other,
        };
        storage.persist(&pw, end);
    }
}

/// Aggregated bucket of statements evicted from a single [`StmtWindow`] (`stmtEvicted`).
pub(crate) struct StmtEvicted {
    keys: Mutex<HashSet<Vec<u8>>>,
    pub(crate) other: Mutex<StmtRecord>,
}

impl StmtEvicted {
    /// Creates an empty `StmtEvicted` bucket with Go-identical sentinel initializers.
    // go: newStmtEvicted L1
    pub(crate) fn new() -> Self {
        Self {
            keys: Mutex::new(HashSet::new()),
            other: Mutex::new(StmtRecord {
                auth_users: BTreeMap::new(),
                min_latency: i64::MAX,
                backoff_types: BTreeMap::new(),
                first_seen: gotime::unix(i64::MAX, 0),
                ..StmtRecord::default()
            }),
        }
    }

    /// Records an evicted statement digest and merges its statistics into `other`.
    // go: stmtEvicted.add L1
    pub(crate) fn add(&self, key: &StmtDigestKey, record: &StmtRecord) {
        self.keys.lock().insert(key.hash());
        self.other.lock().merge(record);
    }

    /// Returns the number of distinct evicted statement digests in this window.
    // go: stmtEvicted.count L1
    pub(crate) fn count(&self) -> usize {
        self.keys.lock().len()
    }
}

/// Persisted window snapshot recorded by [`MockStmtStorage`] in unit tests.
#[cfg(test)]
#[derive(Clone, Debug)]
pub struct PersistedWindowRecord {
    pub begin: gotime::Time,
    pub end: gotime::Time,
    pub records: Vec<StmtRecord>,
    pub evicted_other: StmtRecord,
}

/// In-memory mock [`StmtStorage`] for unit tests (`mockStmtStorage`).
#[cfg(test)]
#[derive(Default)]
pub struct MockStmtStorage {
    pub windows: Mutex<Vec<PersistedWindowRecord>>,
    pub sync_calls: AtomicUsize,
}

#[cfg(test)]
impl StmtStorage for MockStmtStorage {
    // go: mockStmtStorage.persist L1
    fn persist(&self, window: &PersistWindow<'_>, end: gotime::Time) {
        let records = window.records.iter().map(|r| r.lock().clone()).collect();
        let evicted_other = window.evicted_other.lock().clone();
        self.windows.lock().push(PersistedWindowRecord {
            begin: window.begin.clone(),
            end,
            records,
            evicted_other,
        });
    }

    // go: mockStmtStorage.sync L1
    fn sync(&self) -> io::Result<()> {
        self.sync_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/* Public proxy functions between v1 and v2 */

/// Add wraps `GlobalStmtSummary.Add` and `stmtsummary.StmtSummaryByDigestMap.AddStatement`.
// go: Add L1
pub fn add(stmt_exec_info: &StmtExecInfo<'_>) {
    if is_persistent_enabled() {
        if let Some(s) = global_stmt_summary() {
            s.add(stmt_exec_info);
        }
        return;
    }
    StmtSummaryByDigestMap.add_statement(stmt_exec_info);
}

/// Enabled wraps `GlobalStmtSummary.Enabled` and `stmtsummary.StmtSummaryByDigestMap.Enabled`.
// go: Enabled L1
pub fn enabled() -> bool {
    if is_persistent_enabled() {
        return global_stmt_summary().is_some_and(|s| s.enabled());
    }
    super::enabled()
}

/// EnabledInternal wraps `GlobalStmtSummary.EnableInternalQuery` and
/// `stmtsummary.StmtSummaryByDigestMap.EnabledInternal`.
// go: EnabledInternal L1
pub fn enabled_internal() -> bool {
    if is_persistent_enabled() {
        return global_stmt_summary().is_some_and(|s| s.enable_internal_query());
    }
    super::enabled_internal()
}

/// SetEnabled wraps `GlobalStmtSummary.SetEnabled` and `StmtSummaryByDigestMap.SetEnabled`.
// go: SetEnabled L1
pub fn set_enabled(v: bool) -> Result<(), Error> {
    if is_persistent_enabled() {
        if let Some(s) = global_stmt_summary() {
            return s.set_enabled(v);
        }
        return Ok(());
    }
    stmt_summary_hooks::Enabled.store(v, Ordering::SeqCst);
    if !v {
        StmtSummaryByDigestMap.clear();
    }
    Ok(())
}

/// SetEnableInternalQuery wraps `GlobalStmtSummary.SetEnableInternalQuery` and
/// `StmtSummaryByDigestMap.SetEnabledInternalQuery`.
// go: SetEnableInternalQuery L1
pub fn set_enable_internal_query(v: bool) -> Result<(), Error> {
    if is_persistent_enabled() {
        if let Some(s) = global_stmt_summary() {
            return s.set_enable_internal_query(v);
        }
        return Ok(());
    }
    stmt_summary_hooks::EnableInternalQuery.store(v, Ordering::SeqCst);
    if !v {
        StmtSummaryByDigestMap.clear_internal();
    }
    Ok(())
}

/// SetRefreshInterval wraps `GlobalStmtSummary.SetRefreshInterval` and
/// `StmtSummaryByDigestMap.SetRefreshInterval`.
// go: SetRefreshInterval L1
pub fn set_refresh_interval(v: i64) -> Result<(), Error> {
    if is_persistent_enabled() {
        if let Some(s) = global_stmt_summary() {
            return s.set_refresh_interval(v.clamp(1, u32::MAX as i64) as u32);
        }
        return Ok(());
    }
    stmt_summary_hooks::RefreshInterval.store(v, Ordering::SeqCst);
    Ok(())
}

/// SetHistorySize is a no-op under persistent v2 and delegates to v1 otherwise.
// go: SetHistorySize L1
pub fn set_history_size(v: isize) -> Result<(), Error> {
    if is_persistent_enabled() {
        return Ok(()); // not supported in persistent v2
    }
    stmt_summary_hooks::HistorySize.store(v as i32, Ordering::SeqCst);
    Ok(())
}

/// SetMaxStmtCount wraps `GlobalStmtSummary.SetMaxStmtCount` and
/// `StmtSummaryByDigestMap.SetMaxStmtCount`.
// go: SetMaxStmtCount L1
pub fn set_max_stmt_count(v: isize) -> Result<(), Error> {
    if is_persistent_enabled() {
        if let Some(s) = global_stmt_summary() {
            return s.set_max_stmt_count(v.clamp(1, u32::MAX as isize) as u32);
        }
        return Ok(());
    }
    let cap = v.max(0) as u32;
    stmt_summary_hooks::MaxStmtCount.store(cap, Ordering::SeqCst);
    StmtSummaryByDigestMap.set_max_stmt_count(cap)
}

/// SetMaxSQLLength wraps `GlobalStmtSummary.SetMaxSQLLength` and
/// `StmtSummaryByDigestMap.SetMaxSQLLength`.
// go: SetMaxSQLLength L1
pub fn set_max_sql_length(v: isize) -> Result<(), Error> {
    if is_persistent_enabled() {
        if let Some(s) = global_stmt_summary() {
            return s.set_max_sql_length(v.clamp(0, u32::MAX as isize) as u32);
        }
        return Ok(());
    }
    stmt_summary_hooks::MaxSQLLength.store(v as i32, Ordering::SeqCst);
    Ok(())
}

/// GetMoreThanCntBindableStmt wraps `GlobalStmtSummary.GetMoreThanCntBindableStmt` and
/// `StmtSummaryByDigestMap.GetMoreThanCntBindableStmt`.
// go: GetMoreThanCntBindableStmt L1
pub fn get_more_than_cnt_bindable_stmt(frequency: i64) -> Vec<BindableStmt> {
    if is_persistent_enabled() {
        return global_stmt_summary()
            .map(|s| s.get_more_than_cnt_bindable_stmt(frequency))
            .unwrap_or_default();
    }
    StmtSummaryByDigestMap.get_more_than_cnt_bindable_stmt(frequency)
}

#[cfg(test)]
pub(crate) static TEST_MAX_SQL_LENGTH_OVERRIDE: test_max_sql_len::Override =
    test_max_sql_len::Override::new();

#[cfg(test)]
pub(crate) mod test_max_sql_len {
    use std::cell::Cell;

    thread_local! {
        static OVERRIDE: Cell<Option<u32>> = const { Cell::new(None) };
    }

    pub(crate) struct Override;

    impl Override {
        pub(super) const fn new() -> Self {
            Self
        }

        pub(super) fn load(&self) -> Option<u32> {
            OVERRIDE.with(Cell::get)
        }

        pub(crate) fn set(&self, v: Option<u32>) {
            OVERRIDE.with(|c| c.set(v));
        }
    }
}

#[cfg(test)]
mod tests;
