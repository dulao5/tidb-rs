//! Instance-level server memory limit controller and `MEMORY_USAGE_OPS_HISTORY` ring buffer.
//!
//! go-file: pkg/util/servermemorylimit/servermemorylimit.go
//!
//! Runs a 100ms ticker checking jemalloc `stats.allocated` (`MemStats.heap_inuse`) against
//! `tidb_server_memory_limit` and signalling `ServerMemoryExceeded` (`8176`) to the top-1
//! session consumer (`MemUsageTop1Tracker`) when usage exceeds
//! `tidb_server_memory_limit_sess_min_size` (default 128 MiB).

use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use arc_swap::ArcSwapOption;
use parking_lot::Mutex;
use tidb_memory::memstats;
use tidb_memory::sqlkiller::ServerMemoryExceeded;
use tidb_memory::tracker::{
    MemUsageTop1Tracker, ServerMemoryLimit, ServerMemoryLimitSessMinSize, Tracker,
};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};

/// Process-global observation indicators for server memory limit (Go `servermemorylimit.go:36-42`).
pub static MEMORY_MAX_USED: AtomicU64 = AtomicU64::new(0);
/// Timestamp of the last top-1 session kill (`None` until first kill).
pub static SESSION_KILL_LAST: ArcSwapOption<SystemTime> = ArcSwapOption::const_empty();
/// Total number of sessions killed by the global memory controller.
pub static SESSION_KILL_TOTAL: AtomicI64 = AtomicI64::new(0);
/// Whether the global memory controller is currently waiting for a killed session to exit.
pub static IS_KILLING: AtomicBool = AtomicBool::new(false);
/// Process-global 50-slot ring buffer backing `INFORMATION_SCHEMA.MEMORY_USAGE_OPS_HISTORY`.
pub static GLOBAL_MEMORY_OPS_HISTORY_MANAGER: LazyLock<MemoryOpsHistoryManager> =
    LazyLock::new(MemoryOpsHistoryManager::new);

/// Wrapper enabling lock-free `ArcSwapOption` storage for `Arc<dyn SessionManager>`.
struct SmSlot(Arc<dyn SessionManager>);

/// Handler for the server memory limit watchdog (Go `servermemorylimit.Handle`).
pub struct ServerMemoryLimitHandle {
    sm: ArcSwapOption<SmSlot>,
}

impl Default for ServerMemoryLimitHandle {
    fn default() -> Self {
        Self {
            sm: ArcSwapOption::empty(),
        }
    }
}

impl ServerMemoryLimitHandle {
    /// Builds a new server memory limit handle (Go `NewServerMemoryLimitHandle`).
    // go: NewServerMemoryLimitHandle L2 (exit signal passed to run() as watch::Receiver<bool>)
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Sets the `SessionManager` used to inspect active sessions (Go `Handle.SetSessionManager`).
    // go: Handle.SetSessionManager L1
    pub fn set_session_manager(&self, sm: Arc<dyn SessionManager>) -> &Self {
        self.sm.store(Some(Arc::new(SmSlot(sm))));
        self
    }

    /// Returns the currently installed `SessionManager`, if any.
    pub fn session_manager(&self) -> Option<Arc<dyn SessionManager>> {
        self.sm.load_full().map(|slot| Arc::clone(&slot.0))
    }

    /// Runs the 100ms server memory limit loop until `exit_rx` signals `true` (Go `Handle.Run`).
    // go: Handle.Run L1
    pub async fn run(&self, mut exit_rx: tokio::sync::watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(Duration::from_millis(100));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate first tick so the first check happens after 100ms, like Go's ticker.
        ticker.tick().await;
        let mut session_to_be_killed = SessionToBeKilled::default();
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    self.tick_once(&mut session_to_be_killed);
                }
                res = exit_rx.changed() => {
                    if res.is_err() || *exit_rx.borrow() {
                        return;
                    }
                }
            }
        }
    }

    /// Executes a single 100ms watchdog check using the current `ServerMemoryLimit` and jemalloc
    /// `stats.allocated` (`MemStats.heap_inuse`).
    // go-part: Handle.Run
    pub fn tick_once(&self, state: &mut SessionToBeKilled) {
        let Some(sm) = self.session_manager() else {
            return;
        };
        kill_sess_if_needed(state, ServerMemoryLimit.load(Ordering::SeqCst), sm.as_ref());
    }
}

/// Mutable state tracking an in-progress top-1 memory consumer kill (Go `sessionToBeKilled`).
#[derive(Default)]
pub struct SessionToBeKilled {
    pub is_killing: bool,
    pub sql_start_time: Option<SystemTime>,
    pub session_id: u64,
    pub session_tracker: Option<Arc<Tracker>>,
    pub kill_start_time: Option<Instant>,
    pub last_log_time: Option<Instant>,
}

impl SessionToBeKilled {
    // go: sessionToBeKilled.reset L1
    pub fn reset(&mut self) {
        self.is_killing = false;
        self.sql_start_time = None;
        self.session_id = 0;
        self.session_tracker = None;
        self.kill_start_time = None;
        self.last_log_time = None;
    }
}

/// Truncates `s` to at most `max_chars` Unicode scalar values (matching Go `fmt.Sprintf("%.Nv", s)`).
fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// Evaluates whether the top-1 memory consumer must be killed or monitored (Go `killSessIfNeeded`).
///
/// Uses jemalloc `stats.allocated` (`MemStats.heap_inuse`, matching Go's live `HeapInuse` so
/// retained dirty/muzzy jemalloc RSS pages do not trigger false kills after memory is freed)
/// and omits `runtime.GC()` (no Go GC in Rust, `N3+A1 §4.3` ruling 3).
// go: killSessIfNeeded L2 (reads jemalloc stats.allocated / MemStats.heap_inuse and omits runtime.GC())
pub fn kill_sess_if_needed(s: &mut SessionToBeKilled, bt: u64, sm: &dyn SessionManager) {
    let heap_inuse = memstats::read_mem_stats().heap_inuse;
    kill_sess_if_needed_with_stats(
        s,
        bt,
        heap_inuse,
        sm,
        Instant::now(),
        SystemTime::now(),
        &GLOBAL_MEMORY_OPS_HISTORY_MANAGER,
    );
}

/// Deterministic core of [`kill_sess_if_needed`] accepting explicit memory usage, clocks, and
/// ops history manager for unit testing.
// go-part: killSessIfNeeded
pub fn kill_sess_if_needed_with_stats(
    s: &mut SessionToBeKilled,
    bt: u64,
    heap_inuse: u64,
    sm: &dyn SessionManager,
    now: Instant,
    now_sys: SystemTime,
    history: &MemoryOpsHistoryManager,
) {
    if s.is_killing {
        let mut killed_done = true;
        if let Some(info) = sm.get_process_info(s.session_id)
            && Some(info.time) == s.sql_start_time
        {
            killed_done = false;
            let last_log = s.last_log_time.unwrap_or(now);
            if now.duration_since(last_log) > Duration::from_secs(5) {
                let kill_start = s.kill_start_time.unwrap_or(now);
                let elapsed_secs = now.duration_since(kill_start).as_secs();
                let failed_msg = format!(
                    "global memory controller failed to kill the top-consumer in {elapsed_secs}s"
                );
                let sql_text = truncate_chars(&info.info, 100);
                let sql_mem_usage = info
                    .mem_tracker
                    .as_ref()
                    .map_or(0, |mt| mt.bytes_consumed());
                tidb_base::log_warn!(
                    failed_msg.as_str(),
                    "conn" => info.id,
                    "sql digest" => info.digest.as_str(),
                    "sql text" => sql_text.as_str(),
                    "sql memory usage" => sql_mem_usage,
                );
                s.last_log_time = Some(now);

                let seconds = now.duration_since(kill_start).as_secs();
                if seconds >= 60 {
                    // If the SQL cannot be terminated after 60 seconds, reclaim resources via
                    // FinishResultSet() only (no extra sm.kill, matching Go servermemorylimit.go:115-122).
                    let force_msg = format!(
                        "global memory controller failed to kill the top-consumer in {seconds} seconds. Attempting to force close the executors."
                    );
                    tidb_base::log_warn!(force_msg.as_str());
                    if let Some(tracker) = &s.session_tracker
                        && let Some(killer) = tracker.killer()
                    {
                        killer.finish_result_set();
                    }
                    killed_done = true;
                }
            }
            if !killed_done {
                return;
            }
        }
        if killed_done {
            // Succ: matches Go v8.5.8 servermemorylimit.go:128-134 order verbatim (upstream-pitfall /
            // go-bug-kept: Go resets s.sessionTracker to nil before CompareAndSwap(s.sessionTracker, nil);
            // the < limitSessMinSize check below and tracker.rs Top1 update naturally replace stale entries).
            s.reset();
            IS_KILLING.store(false, Ordering::SeqCst);
            MemUsageTop1Tracker.compare_and_swap(&s.session_tracker, None);
            // No runtime.GC() in Rust (N3+A1 §4.3 ruling 3).
            tidb_base::log_warn!(
                "global memory controller killed the top1 memory consumer successfully"
            );
        }
    }

    if bt == 0 {
        return;
    }

    if heap_inuse > MEMORY_MAX_USED.load(Ordering::SeqCst) {
        MEMORY_MAX_USED.store(heap_inuse, Ordering::SeqCst);
    }

    let limit_sess_min_size = ServerMemoryLimitSessMinSize.load(Ordering::SeqCst);
    if heap_inuse > bt {
        let mut top1 = MemUsageTop1Tracker.load_full();
        if let Some(t) = top1.clone() {
            let session_id = t.session_id();
            let mem_usage = t.bytes_consumed();
            // If the memory usage of the top1 session is less than
            // tidb_server_memory_limit_sess_min_size, do not kill it.
            // Match Go `uint64(memUsage) < limitSessMinSize` cast.
            if (mem_usage as u64) < limit_sess_min_size {
                MemUsageTop1Tracker.compare_and_swap(&top1, None);
                top1 = None;
            } else if let Some(info) = sm.get_process_info(session_id) {
                let sql_text = truncate_chars(&info.info, 100);
                let sql_mem_usage = info
                    .mem_tracker
                    .as_ref()
                    .map_or(0, |mt| mt.bytes_consumed());
                tidb_base::log_warn!(
                    "global memory controller tries to kill the top1 memory consumer",
                    "conn" => info.id,
                    "sql digest" => info.digest.as_str(),
                    "sql text" => sql_text.as_str(),
                    "tidb_server_memory_limit" => bt,
                    "heap inuse" => heap_inuse,
                    "sql memory usage" => sql_mem_usage,
                );
                s.session_id = session_id;
                s.sql_start_time = Some(info.time);
                s.is_killing = true;
                s.session_tracker = Some(Arc::clone(&t));
                if let Some(killer) = t.killer() {
                    killer.send_kill_signal(ServerMemoryExceeded);
                }

                SESSION_KILL_TOTAL.fetch_add(1, Ordering::SeqCst);
                SESSION_KILL_LAST.store(Some(Arc::new(now_sys)));
                IS_KILLING.store(true, Ordering::SeqCst);
                history.record_one(&info, now_sys, bt, heap_inuse);
                s.last_log_time = Some(now);
                s.kill_start_time = Some(now);
            }
        }
        // If no one larger than tidb_server_memory_limit_sess_min_size is found, do not kill anyone.
        if top1.is_none() {
            if s.last_log_time.is_none() {
                s.last_log_time = Some(now);
            }
            if now.duration_since(s.last_log_time.unwrap_or(now)) < Duration::from_secs(5) {
                return;
            }
            tidb_base::log_warn!(
                "global memory controller tries to kill the top1 memory consumer, but no one larger than tidb_server_memory_limit_sess_min_size is found",
                "tidb_server_memory_limit_sess_min_size" => limit_sess_min_size,
            );
            s.last_log_time = Some(now);
        }
    }
}

/// Capacity of `INFORMATION_SCHEMA.MEMORY_USAGE_OPS_HISTORY` ring buffer (Go `servermemorylimit.go:210`).
pub const MEMORY_OPS_HISTORY_CAPACITY: usize = 50;

/// Maximum characters preserved in `SQL_TEXT` of a history entry (Go `fmt.Sprintf("%.256v", ...)`).
pub const MEMORY_OPS_HISTORY_SQL_MAX_CHARS: usize = 256;

/// One row of `INFORMATION_SCHEMA.MEMORY_USAGE_OPS_HISTORY` (12 columns matching Go
/// `servermemorylimit.go:235-248`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryOpsHistoryRow {
    pub time: SystemTime,
    pub ops: &'static str,
    pub memory_limit: u64,
    pub memory_current: u64,
    pub process_id: u64,
    pub mem: i64,
    pub disk: i64,
    pub client: String,
    pub db: String,
    pub user: String,
    pub sql_digest: String,
    pub sql_text: String,
}

struct MemoryOpsHistoryInner {
    infos: Vec<Option<MemoryOpsHistoryRow>>,
    offset: usize,
}

/// Thread-safe 50-slot ring buffer recording global memory kill operations
/// (Go `memoryOpsHistoryManager`).
pub struct MemoryOpsHistoryManager {
    inner: Mutex<MemoryOpsHistoryInner>,
}

impl Default for MemoryOpsHistoryManager {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryOpsHistoryManager {
    // go: memoryOpsHistoryManager.init L1
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(MemoryOpsHistoryInner {
                infos: vec![None; MEMORY_OPS_HISTORY_CAPACITY],
                offset: 0,
            }),
        }
    }

    /// Records one `SessionKill` event, truncating `SQL_TEXT` to 256 characters and overwriting
    /// the oldest slot once 50 entries are stored (Go `memoryOpsHistoryManager.recordOne`).
    // go: memoryOpsHistoryManager.recordOne L1
    pub fn record_one(
        &self,
        info: &ProcessInfo,
        kill_time: SystemTime,
        memory_limit: u64,
        memory_current: u64,
    ) {
        let mem = info.mem_tracker.as_ref().map_or(0, |t| t.bytes_consumed());
        let disk = info.disk_tracker.as_ref().map_or(0, |t| t.bytes_consumed());
        let row = MemoryOpsHistoryRow {
            time: kill_time,
            ops: "SessionKill",
            memory_limit,
            memory_current,
            process_id: info.id,
            mem,
            disk,
            client: info.formatted_host(),
            db: info.db.clone(),
            user: info.user.clone(),
            sql_digest: info.digest.clone(),
            sql_text: truncate_chars(&info.info, MEMORY_OPS_HISTORY_SQL_MAX_CHARS),
        };
        let mut g = self.inner.lock();
        let idx = g.offset;
        g.infos[idx] = Some(row);
        g.offset = (g.offset + 1) % MEMORY_OPS_HISTORY_CAPACITY;
    }

    /// Returns recorded history rows in oldest-to-newest order (Go `memoryOpsHistoryManager.GetRows`).
    // go: memoryOpsHistoryManager.GetRows L1
    pub fn get_rows(&self) -> Vec<MemoryOpsHistoryRow> {
        let g = self.inner.lock();
        let len = g.infos.len();
        let mut rows = Vec::with_capacity(len);
        for i in 0..len {
            let pos = (g.offset + i) % len;
            if let Some(row) = &g.infos[pos] {
                rows.push(row.clone());
            }
        }
        rows
    }

    /// Clears all recorded entries (for test isolation).
    #[cfg(test)]
    pub fn clear(&self) {
        let mut g = self.inner.lock();
        g.infos.fill(None);
        g.offset = 0;
    }
}
