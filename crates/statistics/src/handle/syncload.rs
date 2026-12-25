//! go-file: pkg/statistics/handle/syncload/stats_syncload.go
//!
//! Synchronous on-demand statistics loading (`syncload`, block D11.2, N0 rank 10):
//! deduplicates concurrent load requests via singleflight, dispatches tasks through
//! priority-ordered `NeededItemsCh` / `TimeoutItemsCh` bounded queues to background
//! `SubLoadWorker` tasks on `ControlRuntime`, reads column/index stats through a single
//! `StatsReadSnapshot`, and publishes N13-compliant `Arc<Table>` copies to `StatsCacheImpl`.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tidb_base::Error;
use tidb_base::config;
use tidb_base::errors::trace;
use tidb_base::mysql;
use tidb_base::panic_guard::{catch_unwind_future, panic_payload_log_value};
use tidb_kv::kv::PriorityHigh;
use tidb_metrics::{
    read_stats_latency_observe, sync_load_dedup_inc, sync_load_inc, sync_load_latency_observe,
    sync_load_timeout_inc,
};
use tidb_model::{ColumnInfo, IndexInfo, StatsLoadItem, TableItemID};
use tidb_parser::types::{FieldType, type_to_str};
use tidb_sessionctx::stmtctx::{StatementContext, StatsLoadResult, StatsLoadWaiter};
use tidb_sessionctx::variable::tidb_vars::StatsLoadSyncWait;
use tokio::sync::{Notify, watch};

use crate::column::{Column, empty_column};
use crate::histogram::{Version0, new_stats_all_evicted_status, new_stats_full_load_status};
use crate::index::Index;
use crate::table::new_col_and_index_existence_map_without_size;

use super::InfoSchemaProvider;
use super::cache::{CacheUpdate, StatsCacheImpl};
use super::logutil as statslogutil;
use super::storage_read::{
    StatsReadSnapshot, StatsStorageReader, cm_sketch_and_top_n_from_storage_with_high_priority,
    fm_sketch_from_storage, hist_meta_from_storage_with_high_priority,
    histogram_from_storage_with_priority,
};
use super::util::{LeaseGetter, TableInfoGetterImpl};

/// RetryCount is the max retry count for a sync load task.
pub const RETRY_COUNT: usize = 2;

const ERR_EXIT_MSG: &str = "Stop loading since domain is closed";
const ERR_GET_HIST_META_MSG: &str = "fail to get hist meta";

/// Provider returning the parsed `tidb_analyze_skip_column_types` set.
pub type SkipColumnTypesProvider = Arc<dyn Fn() -> Result<BTreeSet<String>, Error> + Send + Sync>;

/// GetSyncLoadConcurrencyByCPU returns the concurrency of sync load by CPU.
// go: GetSyncLoadConcurrencyByCPU L1
pub fn get_sync_load_concurrency_by_cpu() -> usize {
    let core = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1);
    if core <= 8 {
        5
    } else if core <= 16 {
        6
    } else if core <= 32 {
        8
    } else {
        10
    }
}

/// Internal singleflight entry tracking an in-flight sync-load key.
struct InFlightEntry {
    waiter: Arc<StatsLoadWaiter>,
    expires_at: Instant,
}

/// Per-handle singleflight map deduplicating concurrent sync-load requests by `StatsLoadItem::key()`.
struct SyncLoadSingleFlight {
    entries: Mutex<HashMap<String, InFlightEntry>>, // N13-allow: singleflight dedup map in syncload control plane, not shared stats metadata
}

impl SyncLoadSingleFlight {
    // glue: constructor for SyncLoadSingleFlight
    fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()), // N13-allow: singleflight map constructor
        }
    }

    // glue: look up an active entry or register a fresh waiter; returns (waiter, is_leader)
    fn acquire(&self, key: &str, timeout: Duration) -> (Arc<StatsLoadWaiter>, bool) {
        let now = Instant::now();
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.get(key) {
            if now < existing.expires_at && !existing.waiter.is_completed() {
                return (Arc::clone(&existing.waiter), false);
            }
            if now >= existing.expires_at {
                existing.waiter.complete(Err(tidb_base::errors::new(
                    "sync load took too long to return",
                )));
            }
        }
        let expires_at = now + timeout;
        let waiter = StatsLoadWaiter::with_group_deadline(expires_at);
        guard.insert(
            key.to_owned(),
            InFlightEntry {
                waiter: Arc::clone(&waiter),
                expires_at,
            },
        );
        (waiter, true)
    }

    // glue: remove the entry if it still refers to `waiter`
    fn release(&self, key: &str, waiter: &Arc<StatsLoadWaiter>) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.get(key)
            && Arc::ptr_eq(&existing.waiter, waiter)
        {
            guard.remove(key);
        }
    }
}

/// Bounded queue bridging synchronous `SendLoadRequests` / `AppendNeededItem` producers with
/// asynchronous `SubLoadWorker` consumers on `ControlRuntime`.
struct BoundedTaskQueue {
    cap: usize,
    items: Mutex<QueueState>, // N13-allow: syncload channel queue state, not shared stats metadata
    space_cvar: Condvar, // N13-allow: syncload channel queue backpressure condvar, not shared stats metadata
    item_notify: Notify,
}

struct QueueState {
    deque: VecDeque<NeededItemTask>,
    closed: bool,
}

impl BoundedTaskQueue {
    // glue: constructor for BoundedTaskQueue
    fn new(cap: usize) -> Self {
        let cap = cap.max(1);
        let state = QueueState {
            deque: VecDeque::with_capacity(cap.min(1024)),
            closed: false,
        };
        Self {
            cap,
            items: Mutex::new(state), // N13-allow: syncload channel queue constructor
            space_cvar: Condvar::new(), // N13-allow: syncload channel condvar constructor
            item_notify: Notify::new(),
        }
    }

    // glue: non-blocking send matching Go `select { case ch <- task: default: }`
    fn try_push(&self, task: NeededItemTask) -> Result<(), NeededItemTask> {
        let mut guard = self.items.lock().unwrap_or_else(|e| e.into_inner());
        if guard.closed || guard.deque.len() >= self.cap {
            return Err(task);
        }
        guard.deque.push_back(task);
        drop(guard);
        self.item_notify.notify_one();
        Ok(())
    }

    #[allow(
        clippy::disallowed_methods,
        reason = "KNOWN HAZARD: follow-up: the sync-load queue push waits on a condition variable on the caller's tokio worker"
    )]
    // glue: bounded-wait send matching Go `select { case ch <- task: case <-timer.C: }`
    fn push_timeout(&self, task: NeededItemTask, timeout: Duration) -> Result<(), NeededItemTask> {
        let mut guard = self.items.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.closed && guard.deque.len() < self.cap {
            guard.deque.push_back(task);
            drop(guard);
            self.item_notify.notify_one();
            return Ok(());
        }
        if timeout.is_zero() || guard.closed {
            return Err(task);
        }
        let deadline = Instant::now() + timeout;
        loop {
            let now = Instant::now();
            if now >= deadline || guard.closed {
                return Err(task);
            }
            let (g, res) = self
                .space_cvar
                .wait_timeout(guard, deadline - now)
                .unwrap_or_else(|e| e.into_inner());
            guard = g;
            if !guard.closed && guard.deque.len() < self.cap {
                guard.deque.push_back(task);
                drop(guard);
                self.item_notify.notify_one();
                return Ok(());
            }
            if res.timed_out() {
                return Err(task);
            }
        }
    }

    // glue: non-blocking receive; returns Ok(Some(task)), Ok(None) if empty, Err(()) if closed & empty
    fn try_pop(&self) -> Result<Option<NeededItemTask>, ()> {
        let mut guard = self.items.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(task) = guard.deque.pop_front() {
            self.space_cvar.notify_one();
            return Ok(Some(task));
        }
        if guard.closed { Err(()) } else { Ok(None) }
    }

    // glue: returns a Notify waiter for async consumers
    fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.item_notify.notified()
    }

    // glue: closes the queue and wakes all producers/consumers
    fn close(&self) {
        let mut guard = self.items.lock().unwrap_or_else(|e| e.into_inner());
        guard.closed = true;
        drop(guard);
        self.space_cvar.notify_all();
        self.item_notify.notify_waiters();
    }
}

/// NeededItemTask represents one needed column/index with expire time.
pub struct NeededItemTask {
    pub item: StatsLoadItem,
    pub to_timeout: Instant,
    pub result_waiter: Arc<StatsLoadWaiter>,
    pub retry: usize,
    singleflight: Option<(Arc<SyncLoadSingleFlight>, String)>,
}

impl NeededItemTask {
    /// Creates a `NeededItemTask` (for tests or direct `AppendNeededItem`).
    // glue: constructor for NeededItemTask
    pub fn new(item: StatsLoadItem, to_timeout: Instant) -> (Self, Arc<StatsLoadWaiter>) {
        let waiter = StatsLoadWaiter::new();
        let task = Self {
            item,
            to_timeout,
            result_waiter: Arc::clone(&waiter),
            retry: 0,
            singleflight: None,
        };
        (task, waiter)
    }

    // glue: deliver a StatsLoadResult and release singleflight entry
    fn complete(mut self, result: StatsLoadResult) {
        if let Some((sf, key)) = self.singleflight.take() {
            sf.release(&key, &self.result_waiter);
        }
        self.result_waiter.complete(Ok(result));
    }
}

impl Drop for NeededItemTask {
    // glue: ensure dropped tasks (e.g. full TimeoutItemsCh or shutdown) release singleflight and wake waiters
    fn drop(&mut self) {
        if let Some((sf, key)) = self.singleflight.take() {
            sf.release(&key, &self.result_waiter);
        }
        self.result_waiter
            .complete(Err(tidb_base::errors::new(ERR_EXIT_MSG)));
    }
}

/// Go `statstypes.StatsLoad`: channels + mutex serializing `updateCachedItem`.
struct StatsLoadChannels {
    needed_items_ch: BoundedTaskQueue,
    timeout_items_ch: BoundedTaskQueue,
    update_mu: Mutex<()>, // N13-allow: Go StatsLoad.Mutex serializing updateCachedItem cache read-copy-swap
}

struct StatsWrapper {
    col_info: Option<Arc<ColumnInfo>>,
    idx_info: Option<Arc<IndexInfo>>,
    col: Option<Column>,
    idx: Option<Index>,
}

/// Synchronous on-demand statistics loader (Go `syncload.statsSyncLoad`).
pub struct StatsSyncLoad {
    stats_cache: Arc<StatsCacheImpl>,
    storage_reader: Arc<dyn StatsStorageReader>,
    lease_getter: Arc<dyn LeaseGetter>,
    table_info_getter: Arc<TableInfoGetterImpl>,
    info_schema_provider: Option<InfoSchemaProvider>,
    skip_column_types_provider: Mutex<Option<SkipColumnTypesProvider>>, // N13-allow: optional sysvar callback, not shared stats metadata
    stats_load: StatsLoadChannels,
    singleflight: Arc<SyncLoadSingleFlight>,
    jitter_seq: AtomicU64, // N13-allow: monotonic jitter salt for retry backoff
}

/// NewStatsSyncLoad creates a new `StatsSyncLoad`.
// go: NewStatsSyncLoad L2 (takes read-only StatsCacheImpl, StatsStorageReader, LeaseGetter, TableInfoGetterImpl, and InfoSchemaProvider instead of full write-path StatsHandle)
pub fn new_stats_sync_load(
    stats_cache: Arc<StatsCacheImpl>,
    storage_reader: Arc<dyn StatsStorageReader>,
    lease_getter: Arc<dyn LeaseGetter>,
    table_info_getter: Arc<TableInfoGetterImpl>,
    info_schema_provider: Option<InfoSchemaProvider>,
) -> Arc<StatsSyncLoad> {
    let queue_size = config::get_global_config()
        .performance
        .stats_load_queue_size
        .max(1);
    Arc::new(StatsSyncLoad {
        stats_cache,
        storage_reader,
        lease_getter,
        table_info_getter,
        info_schema_provider,
        skip_column_types_provider: Mutex::new(None), // N13-allow: optional sysvar callback constructor
        stats_load: StatsLoadChannels {
            needed_items_ch: BoundedTaskQueue::new(queue_size),
            timeout_items_ch: BoundedTaskQueue::new(queue_size),
            update_mu: Mutex::new(()), // N13-allow: Go StatsLoad.Mutex constructor
        },
        singleflight: Arc::new(SyncLoadSingleFlight::new()),
        jitter_seq: AtomicU64::new(0), // N13-allow: jitter counter constructor
    })
}

/// Checks whether a failed sync-load task may be retried (Go `isVaildForRetry`, keeping Go's spelling in provenance).
// go: isVaildForRetry L1
fn is_valid_for_retry(task: &mut NeededItemTask) -> bool {
    task.retry += 1;
    task.retry <= RETRY_COUNT
}

// glue: helper checking errExit sentinel
fn is_err_exit(err: &Error) -> bool {
    err.error() == ERR_EXIT_MSG.as_bytes()
}

// glue: helper checking errGetHistMeta sentinel
fn is_err_get_hist_meta(err: &Error) -> bool {
    err.error() == ERR_GET_HIST_META_MSG.as_bytes()
}

/// Drop guard matching Go's `defer` inside `SyncWaitStatsLoad`: logs accumulated errors and
/// clears `sc.stats_load_needed_items` / `sc.stats_load_result_ch` on every exit path.
struct SyncWaitCleanupGuard<'a> {
    sc: &'a mut StatementContext,
    error_msgs: Vec<String>,
}

impl Drop for SyncWaitCleanupGuard<'_> {
    // glue: Go defer in statsSyncLoad.SyncWaitStatsLoad
    fn drop(&mut self) {
        if !self.error_msgs.is_empty() {
            let errs: Vec<&str> = self.error_msgs.iter().map(String::as_str).collect();
            tidb_base::log_warn!(
                "SyncWaitStatsLoad meets error",
                "category" => "stats",
                "errors" => errs.as_slice(),
            );
        }
        self.sc.stats_load_needed_items.clear();
        self.sc.stats_load_result_ch.clear();
    }
}

/// Drop guard matching Go's `defer` inside `SubLoadWorker`: logs `"SubLoadWorker: exited."` on every exit.
struct SubLoadWorkerExitGuard;

impl Drop for SubLoadWorkerExitGuard {
    // glue: Go defer in statsSyncLoad.SubLoadWorker
    fn drop(&mut self) {
        tidb_base::log_info!("SubLoadWorker: exited.", "category" => "stats");
    }
}

/// Waits on a sync-load result without starving the calling tokio runtime.
///
/// Go waits in a goroutine `select`, which does not hold an OS thread. Here the planner waits
/// synchronously on a session worker thread. On a multi-thread runtime the wait goes through
/// `tokio::task::block_in_place`, so the runtime hands this worker's queued tasks (including KV
/// I/O that the stats load itself may need) to another thread while it waits; otherwise as many
/// concurrent waits as there are workers would stall the load until `tidb_stats_load_sync_wait`
/// expires. `block_in_place` is not allowed on a current-thread runtime (`--runtime-topology
/// no-steal`) or needed outside a runtime: there the wait stays a plain bounded blocking wait.
// glue: runtime-aware blocking wait replacing Go's goroutine select in SyncWaitStatsLoad
fn wait_without_starving_runtime(
    waiter: &StatsLoadWaiter,
    deadline: Instant,
) -> Option<Result<StatsLoadResult, Error>> {
    if waiter.is_completed() {
        return waiter.wait_until(deadline);
    }
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tidb_runtime::block_in_place("stats_sync_load", || waiter.wait_until(deadline))
        }
        _ => waiter.wait_until(deadline),
    }
}

impl StatsSyncLoad {
    /// Installs an optional provider for `tidb_analyze_skip_column_types`.
    // glue: sysvar callback setter from Domain
    pub fn set_skip_column_types_provider(&self, provider: Option<SkipColumnTypesProvider>) {
        *self
            .skip_column_types_provider
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = provider;
    }

    /// Closes internal queues on handle shutdown.
    // glue: shutdown hook called from Handle::close
    pub fn close(&self) {
        self.stats_load.needed_items_ch.close();
        self.stats_load.timeout_items_ch.close();
    }

    /// SendLoadRequests sends needed column/index requests to sync-load workers.
    // go: statsSyncLoad.SendLoadRequests L2 (per-handle SyncLoadSingleFlight + StatsLoadWaiter instead of global singleflight.Group goroutines; failpoint assertSyncLoadItems omitted)
    pub fn send_load_requests(
        &self,
        sc: &mut StatementContext,
        needed_hist_items: &[StatsLoadItem],
        timeout: Duration,
    ) -> Result<(), Error> {
        let remained_items = self.remove_hist_loaded_columns(needed_hist_items);
        if remained_items.is_empty() {
            return Ok(());
        }
        sc.stats_load_timeout = timeout;
        sc.stats_load_needed_items = remained_items.clone();
        sc.stats_load_result_ch = Vec::with_capacity(remained_items.len());
        for item in remained_items {
            let key = item.key();
            let (waiter, is_leader) = self.singleflight.acquire(&key, timeout);
            if is_leader {
                let task = NeededItemTask {
                    item,
                    to_timeout: Instant::now() + timeout,
                    result_waiter: Arc::clone(&waiter),
                    retry: 0,
                    singleflight: Some((Arc::clone(&self.singleflight), key.clone())),
                };
                match self.stats_load.needed_items_ch.push_timeout(task, timeout) {
                    Ok(()) => {
                        sync_load_dedup_inc();
                    }
                    Err(mut rejected) => {
                        // Detach singleflight before drop so we set the exact Go timeout message.
                        if let Some((sf, k)) = rejected.singleflight.take() {
                            sf.release(&k, &rejected.result_waiter);
                        }
                        rejected.result_waiter.complete(Err(tidb_base::errors::new(
                            "sync load stats channel is full and timeout sending task to channel",
                        )));
                    }
                }
            }
            sc.stats_load_result_ch.push(waiter);
        }
        sc.stats_load_start_time = Some(Instant::now());
        Ok(())
    }

    /// Records one completed or timed-out waiter result for [`Self::sync_wait_stats_load`] and
    /// [`Self::sync_wait_stats_load_async`].
    // glue: shared waiter result handler for sync and async SyncWaitStatsLoad (#1270)
    fn record_sync_wait_result(
        outcome: Option<Result<StatsLoadResult, Error>>,
        guard: &mut SyncWaitCleanupGuard<'_>,
        result_check_map: &mut HashSet<TableItemID>,
    ) -> Result<(), Error> {
        match outcome {
            Some(result) => {
                sync_load_inc();
                match result {
                    Err(err) => {
                        guard
                            .error_msgs
                            .push(String::from_utf8_lossy(&err.error()).into_owned());
                    }
                    Ok(val) => {
                        if val.has_error() {
                            guard
                                .error_msgs
                                .push(String::from_utf8_lossy(&val.error_msg()).into_owned());
                        }
                        result_check_map.remove(&val.item);
                    }
                }
                Ok(())
            }
            None => {
                sync_load_inc();
                sync_load_timeout_inc();
                Err(tidb_base::errors::new("sync load stats timeout"))
            }
        }
    }

    /// SyncWaitStatsLoad synchronously waits for loading of needed columns/indices until timeout.
    // go: statsSyncLoad.SyncWaitStatsLoad L1
    pub fn sync_wait_stats_load(&self, sc: &mut StatementContext) -> Result<(), Error> {
        if sc.stats_load_needed_items.is_empty() {
            return Ok(());
        }
        let result_waiters = std::mem::take(&mut sc.stats_load_result_ch);
        let timeout = sc.stats_load_timeout;
        let load_start_time = sc.stats_load_start_time;
        let mut result_check_map: HashSet<TableItemID> = sc
            .stats_load_needed_items
            .iter()
            .map(|col| col.table_item_id.clone())
            .collect();

        let mut guard = SyncWaitCleanupGuard {
            sc,
            error_msgs: Vec::new(),
        };

        let deadline = Instant::now() + timeout;
        for waiter in &result_waiters {
            let outcome = wait_without_starving_runtime(waiter, deadline);
            Self::record_sync_wait_result(outcome, &mut guard, &mut result_check_map)?;
        }
        if result_check_map.is_empty()
            && let Some(started) = load_start_time
        {
            sync_load_latency_observe(started.elapsed().as_millis() as f64);
        }
        Ok(())
    }

    /// Pure-async counterpart to [`Self::sync_wait_stats_load`]: awaits each [`StatsLoadWaiter`]
    /// via [`StatsLoadWaiter::wait_until_async`] without blocking the calling Tokio worker thread
    /// (`#1270`, works on both `steal` and `no-steal` topologies).
    // glue: pure-async SyncWaitStatsLoad for Session compile loops (#1270)
    pub async fn sync_wait_stats_load_async(&self, sc: &mut StatementContext) -> Result<(), Error> {
        if sc.stats_load_needed_items.is_empty() {
            return Ok(());
        }
        let result_waiters = std::mem::take(&mut sc.stats_load_result_ch);
        let timeout = sc.stats_load_timeout;
        let load_start_time = sc.stats_load_start_time;
        let mut result_check_map: HashSet<TableItemID> = sc
            .stats_load_needed_items
            .iter()
            .map(|col| col.table_item_id.clone())
            .collect();

        let mut guard = SyncWaitCleanupGuard {
            sc,
            error_msgs: Vec::new(),
        };

        let deadline = Instant::now() + timeout;
        for waiter in &result_waiters {
            let outcome = waiter.wait_until_async(deadline).await;
            Self::record_sync_wait_result(outcome, &mut guard, &mut result_check_map)?;
        }
        if result_check_map.is_empty()
            && let Some(started) = load_start_time
        {
            sync_load_latency_observe(started.elapsed().as_millis() as f64);
        }
        Ok(())
    }

    /// removeHistLoadedColumns removes already-loaded columns/indices based on `statsCache`.
    // go: statsSyncLoad.removeHistLoadedColumns L1
    pub fn remove_hist_loaded_columns(&self, needed_items: &[StatsLoadItem]) -> Vec<StatsLoadItem> {
        let mut remained_items = Vec::with_capacity(needed_items.len());
        for item in needed_items {
            let Some(tbl) = self.stats_cache.get(item.table_item_id.table_id) else {
                continue;
            };
            if item.table_item_id.is_index {
                let (_, load_needed) = tbl.index_is_load_needed(item.table_item_id.id);
                if load_needed {
                    remained_items.push(item.clone());
                }
                continue;
            }
            let (_, load_needed, _) =
                tbl.column_is_load_needed(item.table_item_id.id, item.full_load);
            if load_needed {
                remained_items.push(item.clone());
            }
        }
        remained_items
    }

    /// AppendNeededItem appends a needed column/index task to the channel (primarily for tests).
    // go: statsSyncLoad.AppendNeededItem L1
    pub fn append_needed_item(&self, task: NeededItemTask, timeout: Duration) -> Result<(), Error> {
        self.stats_load
            .needed_items_ch
            .push_timeout(task, timeout)
            .map_err(|_| tidb_base::errors::new("Channel is full and timeout writing to channel"))
    }

    /// SubLoadWorker loads hist data for each queued column/index task until `exit_rx` triggers.
    // go: statsSyncLoad.SubLoadWorker L2 (async ControlRuntime worker loop using watch::Receiver<bool> instead of goroutine + exit chan/WaitGroup)
    pub async fn sub_load_worker(&self, mut exit_rx: watch::Receiver<bool>) {
        let _exit_guard = SubLoadWorkerExitGuard;
        let mut last_task: Option<NeededItemTask> = None;
        loop {
            let (task, err) = self.handle_one_task(last_task, &mut exit_rx).await;
            last_task = task;
            if let Some(err) = err {
                if is_err_exit(&err) {
                    tidb_base::log_info!(
                        "SubLoadWorker: exits now because the domain is closed.",
                        "category" => "stats",
                    );
                    return;
                }
                const MSG: &str = "SubLoadWorker: failed to handle one task";
                if statslogutil::stats_err_verbose_sample_logger()
                    .should_emit(tidb_base::structured_log::LogLevel::Warn, MSG)
                {
                    if let Some(t) = &last_task {
                        let task_key = t.item.key();
                        tidb_base::log_err_verbose!(
                            tidb_base::structured_log::LogLevel::Warn,
                            MSG,
                            "category" => "stats",
                            "error" => &err,
                            "task" => task_key.as_str(),
                            "retry" => t.retry,
                        );
                    } else {
                        tidb_base::log_err_verbose!(
                            tidb_base::structured_log::LogLevel::Warn,
                            MSG,
                            "category" => "stats",
                            "error" => &err,
                        );
                    }
                }
                // Avoid thundering herd on transient storage errors.
                let salt = self.jitter_seq.fetch_add(1, Ordering::Relaxed);
                let nanos = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.subsec_nanos() as u64)
                    .unwrap_or(0);
                let r = (nanos.wrapping_add(salt.wrapping_mul(131))) % 500;
                let backoff = self.lease_getter.lease() / 10 + Duration::from_micros(r);
                tokio::select! {
                    biased;
                    _ = wait_exit(&mut exit_rx) => {
                        tidb_base::log_info!(
                            "SubLoadWorker: exits now because the domain is closed.",
                            "category" => "stats",
                        );
                        return;
                    }
                    _ = tokio::time::sleep(backoff) => {}
                }
            }
        }
    }

    /// HandleOneTask handles `last_task` if present, else drains a new task from the queues.
    // go: statsSyncLoad.HandleOneTask L2 (uses catch_unwind_future instead of Go defer recover())
    pub async fn handle_one_task(
        &self,
        last_task: Option<NeededItemTask>,
        exit_rx: &mut watch::Receiver<bool>,
    ) -> (Option<NeededItemTask>, Option<Error>) {
        let mut task = match last_task {
            Some(t) => t,
            None => match self.drain_col_task(exit_rx).await {
                Ok(t) => t,
                Err(err) => {
                    if !is_err_exit(&err) {
                        tidb_base::log_error!(
                            "Fail to drain task for stats loading.",
                            "category" => "stats",
                            "error" => &err,
                        );
                    }
                    return (None, Some(err));
                }
            },
        };

        let item_id = task.item.table_item_id.clone();
        let res =
            match catch_unwind_future(AssertUnwindSafe(self.handle_one_item_task(&task))).await {
                Ok(inner) => inner,
                Err((payload, bt)) => {
                    let msg = panic_payload_log_value(&payload);
                    let stack = bt.unwrap_or_default();
                    let payload_str = payload
                        .downcast_ref::<&str>()
                        .map(|s| (*s).to_owned())
                        .or_else(|| payload.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| format!("{msg:?}"));
                    tidb_base::log_error!(
                        "stats loading panicked",
                        "category" => "stats",
                        "error" => msg,
                        "stack" => stack.as_str(),
                    );
                    Err(tidb_base::errors::new(format!(
                        "stats loading panicked: {payload_str}"
                    )))
                }
            };

        match res {
            Ok(()) => {
                task.complete(StatsLoadResult {
                    item: item_id,
                    error: None,
                });
                (None, None)
            }
            Err(err) => {
                if !is_valid_for_retry(&mut task) {
                    task.complete(StatsLoadResult {
                        item: item_id,
                        error: Some(err),
                    });
                    return (None, None);
                }
                (Some(task), Some(err))
            }
        }
    }

    // go: statsSyncLoad.handleOneItemTask L2 (opens single read-only KV StatsReadSnapshot instead of borrowing SysSessionPool session)
    async fn handle_one_item_task(&self, task: &NeededItemTask) -> Result<(), Error> {
        match catch_unwind_future(AssertUnwindSafe(self.handle_one_item_task_inner(task))).await {
            Ok(res) => res,
            Err((payload, bt)) => {
                let msg = panic_payload_log_value(&payload);
                let stack = bt.unwrap_or_default();
                let payload_str = payload
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| format!("{msg:?}"));
                tidb_base::log_error!(
                    "handleOneItemTask panicked",
                    "category" => "stats",
                    "recover" => msg,
                    "stack" => stack.as_str(),
                );
                Err(tidb_base::errors::new(format!(
                    "stats loading panicked: {payload_str}"
                )))
            }
        }
    }

    // go-part: statsSyncLoad.handleOneItemTask
    async fn handle_one_item_task_inner(&self, task: &NeededItemTask) -> Result<(), Error> {
        let skip_types = {
            let provider = self
                .skip_column_types_provider
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(p) = provider {
                match p() {
                    Ok(types) => Some(types),
                    Err(err) => {
                        tidb_base::log_warn!(
                            "failed to get global variable",
                            "category" => "stats",
                            "error" => &err,
                        );
                        None
                    }
                }
            } else {
                None
            }
        };

        let item = &task.item.table_item_id;
        let Some(stats_tbl) = self.stats_cache.get(item.table_id) else {
            return Ok(());
        };
        let Some(is) = self.info_schema_provider.as_ref().and_then(|p| p()) else {
            return Ok(());
        };
        let Some(tbl_ref) = self
            .table_info_getter
            .table_info_by_id(&is, item.table_id)
            .await
        else {
            return Ok(());
        };
        let tbl_info = tbl_ref.meta();
        let is_pk_is_handle = tbl_info.pk_is_handle;
        let mut wrapper = StatsWrapper {
            col_info: None,
            idx_info: None,
            col: None,
            idx: None,
        };
        if item.is_index {
            let (index, load_needed) = stats_tbl.index_is_load_needed(item.id);
            if !load_needed {
                return Ok(());
            }
            if let Some(index) = index {
                wrapper.idx_info = index.info.clone();
            } else {
                wrapper.idx_info = tbl_info.find_index_by_id(item.id).cloned();
            }
        } else {
            let (col, load_needed, analyzed) =
                stats_tbl.column_is_load_needed(item.id, task.item.full_load);
            if !load_needed {
                return Ok(());
            }
            if let Some(col) = col {
                wrapper.col_info = col.info.clone();
            } else {
                wrapper.col_info = tbl_info.get_column_by_id(item.id).cloned();
            }
            let Some(col_info) = wrapper.col_info.as_ref() else {
                return Ok(());
            };
            if let Some(skip_types) = &skip_types {
                let type_str = type_to_str(
                    col_info.field_type.get_type(),
                    col_info.field_type.get_charset(),
                );
                if skip_types.contains(&type_str) {
                    return Ok(());
                }
            }
            // If this column is not analyzed yet and we don't have it in memory, create an
            // empty placeholder column so subsequent queries do not keep triggering loads.
            if !analyzed {
                let empty_col = empty_column(item.table_id, is_pk_is_handle, col_info);
                self.update_cached_item(item, Some(empty_col), None, task.item.full_load);
                return Ok(());
            }
        }

        let t = Instant::now();
        let snap = self.storage_reader.open_snapshot(None).await?;
        let wrapper = match self
            .read_stats_for_one_item(&*snap, item, wrapper, is_pk_is_handle, task.item.full_load)
            .await
        {
            Ok(w) => w,
            Err(err) if is_err_get_hist_meta(&err) => return Ok(()),
            Err(err) => return Err(err),
        };
        let need_update = if item.is_index {
            wrapper.idx_info.is_some()
        } else {
            wrapper.col_info.is_some()
        };
        read_stats_latency_observe(t.elapsed().as_millis() as f64);
        if need_update {
            self.update_cached_item(item, wrapper.col, wrapper.idx, task.item.full_load);
        }
        Ok(())
    }

    // go: statsSyncLoad.readStatsForOneItem L2 (reads via single StatsReadSnapshot instead of SysSessionPool SQL)
    async fn read_stats_for_one_item(
        &self,
        snap: &dyn StatsReadSnapshot,
        item: &TableItemID,
        mut w: StatsWrapper,
        is_pk_is_handle: bool,
        full_load: bool,
    ) -> Result<StatsWrapper, Error> {
        let load_fm_sketch = config::get_global_config()
            .performance
            .enable_load_fm_sketch;
        let is_index_flag = if item.is_index { 1i64 } else { 0i64 };
        let Some((mut hg, last_analyze_pos, stats_ver, flag)) =
            hist_meta_from_storage_with_high_priority(snap, item, w.col_info.as_deref()).await?
        else {
            if statslogutil::stats_sample_logger().should_emit(
                tidb_base::structured_log::LogLevel::Warn,
                "Histogram not found, possibly due to DDL event is not handled, please consider analyze the table",
            ) {
                tidb_base::log_warn!(
                    "Histogram not found, possibly due to DDL event is not handled, please consider analyze the table",
                    "category" => "stats",
                    "tableID" => item.table_id,
                    "histID" => item.id,
                    "isIndex" => item.is_index,
                );
            }
            return Err(tidb_base::errors::new(ERR_GET_HIST_META_MSG));
        };

        let mut cms = None;
        let mut top_n = None;
        let mut fms = None;
        if full_load {
            if item.is_index {
                let blob_tp = FieldType::new(mysql::TypeBlob);
                hg = histogram_from_storage_with_priority(
                    snap,
                    item.table_id,
                    item.id,
                    &blob_tp,
                    hg.ndv,
                    is_index_flag,
                    hg.last_update_version,
                    hg.null_count,
                    hg.tot_col_size,
                    hg.correlation,
                    PriorityHigh,
                )
                .await
                .map_err(trace)?;
            } else {
                let col_tp = &w
                    .col_info
                    .as_ref()
                    .ok_or_else(|| tidb_base::errors::new("colInfo is nil during fullLoad"))?
                    .field_type;
                hg = histogram_from_storage_with_priority(
                    snap,
                    item.table_id,
                    item.id,
                    col_tp,
                    hg.ndv,
                    is_index_flag,
                    hg.last_update_version,
                    hg.null_count,
                    hg.tot_col_size,
                    hg.correlation,
                    PriorityHigh,
                )
                .await
                .map_err(trace)?;
            }
            let (c, t) = cm_sketch_and_top_n_from_storage_with_high_priority(
                snap,
                item.table_id,
                is_index_flag,
                item.id,
                stats_ver,
            )
            .await
            .map_err(trace)?;
            cms = c;
            top_n = t;
            if load_fm_sketch {
                fms = fm_sketch_from_storage(snap, item.table_id, is_index_flag, item.id)
                    .await
                    .map_err(trace)?;
            }
        }

        if item.is_index {
            let mut idx_hist = Index {
                histogram: hg,
                cm_sketch: cms.map(Arc::new),
                top_n: top_n.map(Arc::new),
                fm_sketch: fms.map(Arc::new),
                info: w.idx_info.clone(),
                stats_ver,
                flag,
                physical_id: item.table_id,
                stats_loaded_status: Default::default(),
                last_analyze_pos,
            };
            if stats_ver != Version0 {
                if full_load {
                    idx_hist.stats_loaded_status = new_stats_full_load_status();
                } else {
                    idx_hist.stats_loaded_status = new_stats_all_evicted_status();
                }
            }
            w.idx = Some(idx_hist);
        } else {
            let is_handle = is_pk_is_handle
                && w.col_info
                    .as_ref()
                    .is_some_and(|c| mysql::has_pri_key_flag(c.field_type.get_flag()));
            let mut col_hist = Column {
                physical_id: item.table_id,
                histogram: hg,
                info: w.col_info.clone(),
                cm_sketch: cms.map(Arc::new),
                top_n: top_n.map(Arc::new),
                fm_sketch: fms.map(Arc::new),
                is_handle,
                stats_ver,
                stats_loaded_status: Default::default(),
                last_analyze_pos: Default::default(),
                flag: 0,
            };
            if col_hist.stats_available() {
                if full_load {
                    col_hist.stats_loaded_status = new_stats_full_load_status();
                } else {
                    col_hist.stats_loaded_status = new_stats_all_evicted_status();
                }
            }
            w.col = Some(col_hist);
        }
        Ok(w)
    }

    /// drainColTask awaits the next column/index task, prioritizing `NeededItemsCh` over `TimeoutItemsCh`.
    // go: statsSyncLoad.drainColTask L2 (async priority queue drain over BoundedTaskQueue + watch::Receiver<bool> instead of Go nested select)
    async fn drain_col_task(
        &self,
        exit_rx: &mut watch::Receiver<bool>,
    ) -> Result<NeededItemTask, Error> {
        loop {
            if *exit_rx.borrow() {
                return Err(tidb_base::errors::new(ERR_EXIT_MSG));
            }
            // Register notifications before polling queues so we never miss a wakeup.
            let needed_notified = self.stats_load.needed_items_ch.notified();
            let timeout_notified = self.stats_load.timeout_items_ch.notified();
            tokio::pin!(needed_notified);
            tokio::pin!(timeout_notified);
            needed_notified.as_mut().enable();
            timeout_notified.as_mut().enable();

            // Priority 1: NeededItemsCh.
            match self.stats_load.needed_items_ch.try_pop() {
                Ok(Some(task)) => {
                    // If the task has already timed out, demote it to the lower-priority TimeoutItemsCh.
                    if Instant::now() > task.to_timeout {
                        let _ = StatsLoadSyncWait.load(Ordering::SeqCst);
                        self.write_to_timeout_chan(task);
                        continue;
                    }
                    return Ok(task);
                }
                Ok(None) => {}
                Err(()) => {
                    return Err(tidb_base::errors::new(
                        "drainColTask: cannot read from NeededColumnsCh, maybe the chan is closed",
                    ));
                }
            }

            // Priority 2: TimeoutItemsCh (only when NeededItemsCh is empty).
            match self.stats_load.timeout_items_ch.try_pop() {
                Ok(Some(task)) => {
                    // Double-check exit and NeededItemsCh before executing a low-priority timeout task.
                    if *exit_rx.borrow() {
                        return Err(tidb_base::errors::new(ERR_EXIT_MSG));
                    }
                    match self.stats_load.needed_items_ch.try_pop() {
                        Ok(Some(task0)) => {
                            self.write_to_timeout_chan(task);
                            return Ok(task0);
                        }
                        Ok(None) => return Ok(task),
                        Err(()) => {
                            return Err(tidb_base::errors::new(
                                "drainColTask: cannot read from NeededColumnsCh, maybe the chan is closed",
                            ));
                        }
                    }
                }
                Ok(None) => {}
                Err(()) => {
                    return Err(tidb_base::errors::new(
                        "drainColTask: cannot read from TimeoutColumnsCh, maybe the chan is closed",
                    ));
                }
            }

            tokio::select! {
                biased;
                _ = wait_exit(exit_rx) => {
                    return Err(tidb_base::errors::new(ERR_EXIT_MSG));
                }
                _ = &mut needed_notified => {}
                _ = &mut timeout_notified => {}
            }
        }
    }

    /// writeToTimeoutChan writes in a nonblocking way; if the queue is full, the task is dropped.
    // go: statsSyncLoad.writeToTimeoutChan L1
    fn write_to_timeout_chan(&self, task: NeededItemTask) {
        if let Err(mut dropped) = self.stats_load.timeout_items_ch.try_push(task) {
            // Detach singleflight before drop so the waiter gets the timeout error rather than
            // the shutdown sentinel from NeededItemTask::drop.
            if let Some((sf, key)) = dropped.singleflight.take() {
                sf.release(&key, &dropped.result_waiter);
            }
            dropped.result_waiter.complete(Err(tidb_base::errors::new(
                "sync load took too long to return",
            )));
        }
    }

    /// updateCachedItem updates the loaded column/index hist into the global statsCache (N13 COW).
    // go: statsSyncLoad.updateCachedItem L1
    pub fn update_cached_item(
        &self,
        item: &TableItemID,
        col_hist: Option<Column>,
        idx_hist: Option<Index>,
        full_loaded: bool,
    ) -> bool {
        let _guard = self
            .stats_load
            .update_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(tbl) = self.stats_cache.get(item.table_id) else {
            return false;
        };
        let mut tbl_copy = if !item.is_index
            && let Some(col_hist) = col_hist
        {
            if let Some(c) = tbl.get_col(item.id)
                && (c.is_full_load() || !full_loaded)
            {
                return false;
            }
            let mut copied = tbl.copy();
            let stats_avail = col_hist.stats_available();
            let stats_ver = col_hist.stats_ver;
            copied.set_col(item.id, Arc::new(col_hist));
            if stats_ver != Version0 {
                copied.stats_ver = stats_ver as isize;
            }
            let exist_map =
                Arc::make_mut(copied.col_and_idx_existence_map.get_or_insert_with(|| {
                    Arc::new(new_col_and_index_existence_map_without_size())
                }));
            if stats_avail {
                exist_map.insert_col(item.id, true);
            }
            exist_map.insert_col(item.id, stats_avail);
            copied
        } else if item.is_index
            && let Some(idx_hist) = idx_hist
        {
            if let Some(index) = tbl.get_idx(item.id)
                && (index.is_full_load() || !full_loaded)
            {
                return true;
            }
            let mut copied = tbl.copy();
            let is_analyzed = idx_hist.is_analyzed();
            let stats_ver = idx_hist.stats_ver;
            copied.set_idx(item.id, Arc::new(idx_hist));
            if is_analyzed {
                let exist_map =
                    Arc::make_mut(copied.col_and_idx_existence_map.get_or_insert_with(|| {
                        Arc::new(new_col_and_index_existence_map_without_size())
                    }));
                exist_map.insert_index(item.id, true);
                copied.stats_ver = stats_ver as isize;
            }
            copied
        } else {
            tbl.copy()
        };
        let _ = &mut tbl_copy;
        self.stats_cache.update_stats_cache(CacheUpdate {
            updated: vec![Arc::new(tbl_copy)],
            ..CacheUpdate::default()
        });
        true
    }
}

// glue: await shutdown watch channel turning true or closing
async fn wait_exit(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}
