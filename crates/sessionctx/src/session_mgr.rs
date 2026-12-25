//! go-file: pkg/util/processinfo.go
//!
//! `ProcessInfo`, `OOMAlarmVariablesInfo`, and `SessionManager` (block D00.3, placed in
//! `tidb-sessionctx` rank 7 via `N0` interface inversion so planner/executor/session/server
//! share them without crate cycles).

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tidb_base::Error;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql::{
    Command2Str, ServerMoreResultsExists, ServerPSOutParams, ServerStatusAutocommit,
    ServerStatusCursorExists, ServerStatusDBDropped, ServerStatusInTrans, ServerStatusLastRowSend,
    ServerStatusMetadataChanged, ServerStatusNoBackslashEscaped, ServerStatusNoGoodIndexUsed,
    ServerStatusNoIndexUsed, ServerStatusWasSlow,
};
use tidb_execdetails::execdetails::{RuntimeStatsColl, SyncExecDetails};
use tidb_execdetails::ppcpuusage::SQLCPUUsages;
use tidb_memory::tracker::Tracker;
use tidb_parser::auth::UserIdentity;
use tidb_types::datum::{Datum, new_int_datum, new_string_datum, new_uint_datum};

use crate::stmtctx::StatementContext;

/// Lock-free optional `SystemTime` (stored as nanoseconds since `UNIX_EPOCH`; `0` = `None`).
// glue: interior-mutable Go time.Time field on shared Arc<ProcessInfo>
#[derive(Debug, Default)]
pub struct AtomicUnixTime(AtomicU64);

impl AtomicUnixTime {
    // glue: constructor for empty AtomicUnixTime
    pub fn none() -> Self {
        Self(AtomicU64::new(0))
    }

    // glue: construct AtomicUnixTime from Option<SystemTime>
    pub fn from_option(t: Option<SystemTime>) -> Self {
        let cell = Self::none();
        cell.store(t);
        cell
    }

    // glue: load optional SystemTime from atomic nanos
    pub fn load(&self) -> Option<SystemTime> {
        let ns = self.0.load(Ordering::SeqCst);
        (ns != 0).then(|| UNIX_EPOCH + Duration::from_nanos(ns))
    }

    // glue: store optional SystemTime into atomic nanos
    pub fn store(&self, t: Option<SystemTime>) {
        let ns = t
            .and_then(|ts| ts.duration_since(UNIX_EPOCH).ok())
            .map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX).max(1))
            .unwrap_or(0);
        self.0.store(ns, Ordering::SeqCst);
    }
}

impl Clone for AtomicUnixTime {
    // glue: snapshot clone for AtomicUnixTime
    fn clone(&self) -> Self {
        Self(AtomicU64::new(self.0.load(Ordering::SeqCst)))
    }
}

/// OOMAlarmVariablesInfo is a struct for OOM alarm variables.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OOMAlarmVariablesInfo {
    pub session_analyze_version: isize,
    pub session_enabled_rate_limit_action: bool,
    pub session_mem_quota_query: i64,
}

/// Per-connection slot holding the latest [`ProcessInfo`] snapshot (D16.1 Item 1, `rs-native-opt`).
///
/// Uses a per-connection `parking_lot::Mutex` rather than `ArcSwapOption` to eliminate
/// cross-core atomic debt/refcount coordination on every query, and supports in-place
/// `Arc::get_mut` reuse of `String` buffers when no concurrent reader holds a snapshot clone.
// glue: per-connection ProcessInfo slot with in-place reuse fast path
#[derive(Default)]
pub struct ProcessInfoSlot {
    inner: parking_lot::Mutex<Option<Arc<ProcessInfo>>>,
}

impl ProcessInfoSlot {
    /// Creates an empty [`ProcessInfoSlot`].
    // glue: constructor for empty ProcessInfoSlot
    pub fn empty() -> Self {
        Self {
            inner: parking_lot::Mutex::new(None),
        }
    }

    /// Returns a cloned snapshot of the current [`ProcessInfo`], if any.
    // glue: reader accessor for SHOW PROCESSLIST / KILL / watchdog
    pub fn load_full(&self) -> Option<Arc<ProcessInfo>> {
        self.inner.lock().clone()
    }

    /// Replaces the stored [`ProcessInfo`] snapshot.
    // glue: direct slot replacement for teardown or cold sync
    pub fn store(&self, val: Option<Arc<ProcessInfo>>) {
        *self.inner.lock() = val;
    }

    /// Updates the stored [`ProcessInfo`] in place via `Arc::get_mut` when uniquely owned
    /// (zero `Arc`/buffer reallocations on the steady-state query path), falling back to
    /// copy-on-write construction via `build_cow` whenever the slot is empty or a concurrent
    /// reader holds a snapshot clone.
    // glue: in-place reuse or COW ProcessInfo update under per-connection mutex
    pub fn update_in_place_or_cow<F, B>(&self, update_in_place: F, build_cow: B)
    where
        F: FnOnce(&mut ProcessInfo),
        B: FnOnce(Option<&ProcessInfo>) -> ProcessInfo,
    {
        let mut guard = self.inner.lock();
        if let Some(arc) = guard.as_mut()
            && let Some(pi) = Arc::get_mut(arc)
        {
            update_in_place(pi);
            return;
        }
        let next = build_cow(guard.as_deref());
        *guard = Some(Arc::new(next));
    }

    /// Mutates an existing [`ProcessInfo`] in place when uniquely owned, or clones and
    /// updates it when shared; returns without doing anything if the slot is empty or
    /// `should_update` returns `false`.
    // glue: conditional in-place or COW mutation for UpdateProcessInfo / mark_in_select
    pub fn mutate_if_present<P, F>(&self, should_update: P, mutate: F)
    where
        P: FnOnce(&ProcessInfo) -> bool,
        F: FnOnce(&mut ProcessInfo),
    {
        let mut guard = self.inner.lock();
        let Some(arc) = guard.as_mut() else {
            return;
        };
        if !should_update(arc) {
            return;
        }
        if let Some(pi) = Arc::get_mut(arc) {
            mutate(pi);
        } else {
            let mut cloned = (**arc).clone();
            mutate(&mut cloned);
            *arc = Arc::new(cloned);
        }
    }
}

/// Copies `src` into `dst` without reallocating when `dst` already equals `src` or has
/// sufficient capacity.
// glue: reusable String assignment helper for in-place ProcessInfo updates
#[inline]
pub fn assign_str(dst: &mut String, src: &str) {
    if dst != src {
        dst.clear();
        dst.push_str(src);
    }
}

/// The `FORMAT='row'` explain rows of the plan in a [`ProcessInfo`].
///
/// Not a Go port: Go renders the rows for every statement, although only `EXPLAIN FOR
/// CONNECTION` reads them. Here they are rendered on the first read, from a snapshot taken when
/// the process info was set, so the reader sees what Go would have stored.
pub struct PlanExplainRows {
    rows: OnceLock<Vec<Vec<String>>>,
    render: Option<Box<dyn Fn() -> Vec<Vec<String>> + Send + Sync>>,
}

impl PlanExplainRows {
    /// Rows that are already rendered.
    // glue: not a Go port (rs-native-opt)
    pub fn rendered(rows: Vec<Vec<String>>) -> Self {
        Self {
            rows: OnceLock::from(rows),
            render: None,
        }
    }

    /// Rows that `render` produces on the first read. The caller knows that there is at least
    /// one: [`is_empty`](Self::is_empty) answers without rendering.
    // glue: not a Go port (rs-native-opt)
    pub fn deferred(render: impl Fn() -> Vec<Vec<String>> + Send + Sync + 'static) -> Self {
        Self {
            rows: OnceLock::new(),
            render: Some(Box::new(render)),
        }
    }

    /// `len(PlanExplainRows) == 0`.
    // glue: not a Go port (rs-native-opt)
    pub fn is_empty(&self) -> bool {
        self.rows.get().is_some_and(Vec::is_empty)
    }

    /// The rows; the first call renders them.
    // glue: not a Go port (rs-native-opt)
    pub fn rows(&self) -> &[Vec<String>] {
        self.rows
            .get_or_init(|| self.render.as_ref().map(|r| r()).unwrap_or_default())
    }
}

/// ProcessInfo is a struct used for show processlist, kill, and expensive-query monitoring.
#[derive(Clone)]
pub struct ProcessInfo {
    pub id: u64,
    pub user: String,
    pub host: String,
    pub port: String,
    pub db: String,
    pub command: u8,
    /// `ProcessInfo.Plan`: type-erased physical plan (`Arc<PhysicalPlanRef>`) of the active or
    /// most recently completed statement, used by `EXPLAIN FOR CONNECTION`.
    pub plan: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// `ProcessInfo.PlanExplainRows`: the `FORMAT='row'` explain rows of `plan` as of
    /// `SetProcessInfo`, for `EXPLAIN FOR CONNECTION`.
    pub plan_explain_rows: Option<Arc<PlanExplainRows>>,
    pub time: SystemTime,
    pub state: u16,
    pub info: String,
    pub digest: String,
    /// MaxExecutionTime is the timeout for select statement, in milliseconds.
    pub max_execution_time: u64,
    pub redact_sql: String,
    pub session_alias: String,
    pub resource_group_name: String,
    pub runaway_checker: Option<Arc<dyn tidb_kv::copr::RunawayChecker>>,
    pub cur_txn_start_ts: u64,
    pub cur_txn_create_time: Option<SystemTime>,
    /// Live per-session cursor tracker for `ReportMinStartTS` (Go `ProcessInfo.CursorTracker`).
    pub cursor_tracker: Option<Arc<dyn crate::cursor::Tracker>>,
    pub expensive_log_time: AtomicUnixTime,
    pub expensive_txn_log_time: AtomicUnixTime,
    pub stmt_ctx: Option<Arc<StatementContext>>,
    /// Whether this snapshot originated from a session with an active/recent `StatementContext`
    /// even when `stmt_ctx` is omitted to keep `SessionVars.stmt_ctx` uniquely owned (`D12.13 RL1`).
    pub has_stmt_ctx: bool,
    pub mem_tracker: Option<Arc<Tracker>>,
    pub disk_tracker: Option<Arc<Tracker>>,
    pub sql_cpu_usage: Option<Arc<SQLCPUUsages>>,
    pub runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
    pub sync_exec_details: Option<Arc<SyncExecDetails>>,
    pub in_restricted_sql: bool,
    pub affected_rows: u64,
    pub table_ids: Vec<i64>,
    pub index_names: Vec<String>,
    pub stats_info: String,
    pub oom_alarm_variables_info: OOMAlarmVariablesInfo,
}

impl Default for ProcessInfo {
    // glue: Go zero-value ProcessInfo
    fn default() -> Self {
        Self {
            id: 0,
            user: String::new(),
            host: String::new(),
            port: String::new(),
            db: String::new(),
            command: tidb_base::mysql::ComSleep,
            plan: None,
            plan_explain_rows: None,
            time: SystemTime::UNIX_EPOCH,
            state: 0,
            info: String::new(),
            digest: String::new(),
            max_execution_time: 0,
            redact_sql: String::new(),
            session_alias: String::new(),
            resource_group_name: String::new(),
            runaway_checker: None,
            cur_txn_start_ts: 0,
            cur_txn_create_time: None,
            cursor_tracker: None,
            expensive_log_time: AtomicUnixTime::none(),
            expensive_txn_log_time: AtomicUnixTime::none(),
            stmt_ctx: None,
            has_stmt_ctx: false,
            mem_tracker: None,
            disk_tracker: None,
            sql_cpu_usage: None,
            runtime_stats_coll: None,
            sync_exec_details: None,
            in_restricted_sql: false,
            affected_rows: 0,
            table_ids: Vec::new(),
            index_names: Vec::new(),
            stats_info: String::new(),
            oom_alarm_variables_info: OOMAlarmVariablesInfo::default(),
        }
    }
}

impl fmt::Debug for ProcessInfo {
    // glue: Debug for ProcessInfo
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProcessInfo")
            .field("id", &self.id)
            .field("user", &self.user)
            .field("host", &self.host)
            .field("db", &self.db)
            .field("command", &self.command)
            .field("max_execution_time", &self.max_execution_time)
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

const ASC_SERVER_STATUS: &[(u16, &str)] = &[
    (ServerStatusInTrans, "in transaction"),
    (ServerStatusAutocommit, "autocommit"),
    (ServerMoreResultsExists, "more results exists"),
    (ServerStatusNoGoodIndexUsed, "no good index used"),
    (ServerStatusNoIndexUsed, "no index used"),
    (ServerStatusCursorExists, "cursor exists"),
    (ServerStatusLastRowSend, "last row send"),
    (ServerStatusDBDropped, "db dropped"),
    (ServerStatusNoBackslashEscaped, "no backslash escaped"),
    (ServerStatusMetadataChanged, "metadata changed"),
    (ServerStatusWasSlow, "was slow"),
    (ServerPSOutParams, "ps out params"),
];

/// Converts server status bitmask to Go's semicolon-separated description.
// go: serverStatus2Str L1
pub fn server_status_to_str(state: u16) -> String {
    let mut parts = Vec::new();
    for &(flag, name) in ASC_SERVER_STATUS {
        if state & flag != 0 {
            parts.push(name);
        }
    }
    parts.join("; ")
}

impl ProcessInfo {
    /// Formats host[:port] matching Go's `net.JoinHostPort(pi.Host, pi.Port)`.
    // glue: host:port helper for ProcessInfo.ToRowForShow
    pub fn formatted_host(&self) -> String {
        if self.port.is_empty() {
            return self.host.clone();
        }
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    /// Formats `pi.CurTxnStartTS` in `tz` matching Go's `ProcessInfo.txnStartTs`
    /// (`"01-02 15:04:05.000(<ts>)"`, or `""` when `cur_txn_start_ts == 0`).
    // go: ProcessInfo.txnStartTs L1
    pub fn txn_start_ts(&self, tz: &Arc<gotime::Location>) -> String {
        if self.cur_txn_start_ts == 0 {
            return String::new();
        }
        // Go `oracle.GetTimeFromTS(ts)`: upper bits are physical milliseconds since Unix epoch.
        let physical_ms = (self.cur_txn_start_ts >> 18) as i64;
        let sec = physical_ms.div_euclid(1000);
        let ms = physical_ms.rem_euclid(1000);
        let t = gotime::unix(sec, ms * 1_000_000).in_loc(tz);
        let (_, month, day) = t.date();
        let (hour, min, s) = t.clock();
        let frac_ms = t.nanosecond() / 1_000_000;
        format!(
            "{:02}-{:02} {:02}:{:02}:{:02}.{:03}({})",
            month as u8, day, hour, min, s, frac_ms, self.cur_txn_start_ts
        )
    }

    /// Returns the 8-column row for `SHOW [FULL] PROCESSLIST` (Go `ProcessInfo.ToRowForShow`).
    // go: ProcessInfo.ToRowForShow L1
    pub fn to_row_for_show(&self, full: bool) -> Vec<Datum> {
        let info = if self.info.is_empty() {
            Datum::default()
        } else if full {
            new_string_datum(self.info.clone())
        } else {
            let truncated: String = self.info.chars().take(100).collect();
            new_string_datum(truncated)
        };
        let elapsed_secs = SystemTime::now()
            .duration_since(self.time)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let db = if self.db.is_empty() {
            Datum::default()
        } else {
            new_string_datum(self.db.clone())
        };
        let cmd = Command2Str.get(&self.command).copied().unwrap_or("");
        vec![
            new_uint_datum(self.id),
            new_string_datum(self.user.clone()),
            new_string_datum(self.formatted_host()),
            db,
            new_string_datum(cmd),
            new_uint_datum(elapsed_secs),
            new_string_datum(server_status_to_str(self.state)),
            info,
        ]
    }

    /// Returns the 17-column row for `SELECT * FROM INFORMATION_SCHEMA.PROCESSLIST`
    /// (Go `ProcessInfo.ToRow`).
    ///
    /// When the live `stmt_ctx` handle is absent (`has_stmt_ctx == true`), `ROWS_AFFECTED`
    /// uses the value snapshotted when `ProcessInfo` was constructed rather than live-reading
    /// `StmtCtx.AffectedRows()`. Read-only SELECTs do not mutate `AffectedRows()` mid-query;
    /// live DML would need a shared `Arc<StatementContext>` attached here.
    // go: ProcessInfo.ToRow L2 (snapshots affected_rows when stmt_ctx is not attached; no impact on read-only SELECTs)
    pub fn to_row(&self, tz: &Arc<gotime::Location>) -> Vec<Datum> {
        let mut bytes_consumed: i64 = 0;
        let mut disk_consumed: i64 = 0;
        let mut affected_rows: Option<u64> = None;
        if self.stmt_ctx.is_some() || self.has_stmt_ctx {
            if let Some(mem) = &self.mem_tracker {
                bytes_consumed = mem.bytes_consumed();
            }
            if let Some(disk) = &self.disk_tracker {
                disk_consumed = disk.bytes_consumed();
            }
            affected_rows = Some(
                self.stmt_ctx
                    .as_ref()
                    .map_or(self.affected_rows, |sc| sc.affected_rows()),
            );
        }
        let (tidb_cpu_ns, tikv_cpu_ns) = match &self.sql_cpu_usage {
            Some(cpu) => {
                let u = cpu.get_cpu_usages();
                (
                    u.tidb_cpu_time.as_nanos() as i64,
                    u.tikv_cpu_time.as_nanos() as i64,
                )
            }
            None => (0, 0),
        };
        let mut row = self.to_row_for_show(true);
        row.reserve(9);
        row.push(new_string_datum(self.digest.clone()));
        row.push(new_int_datum(bytes_consumed));
        row.push(new_int_datum(disk_consumed));
        row.push(new_string_datum(self.txn_start_ts(tz)));
        row.push(new_string_datum(self.resource_group_name.clone()));
        row.push(new_string_datum(self.session_alias.clone()));
        row.push(match affected_rows {
            Some(n) => new_uint_datum(n),
            None => Datum::default(),
        });
        row.push(new_int_datum(tidb_cpu_ns));
        row.push(new_int_datum(tikv_cpu_ns));
        row
    }

    /// Formats this `ProcessInfo` identically to Go's `ProcessInfo.String()` for log parity.
    // go: ProcessInfo.String L1
    pub fn summary_string(&self) -> String {
        let elapsed_secs = SystemTime::now()
            .duration_since(self.time)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let db = if self.db.is_empty() {
            "<nil>"
        } else {
            self.db.as_str()
        };
        let cmd = Command2Str.get(&self.command).copied().unwrap_or("<nil>");
        let info = if self.info.is_empty() {
            "<nil>".to_owned()
        } else {
            self.info.chars().take(100).collect()
        };
        let state = server_status_to_str(self.state);
        format!(
            "{{id:{}, user:{}, host:{}, db:{}, command:{}, time:{}, state:{}, info:{}}}",
            self.id,
            self.user,
            self.formatted_host(),
            db,
            cmd,
            elapsed_secs,
            state,
            info
        )
    }
}

impl fmt::Display for ProcessInfo {
    // glue: fmt.Stringer -> ProcessInfo.String
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.summary_string())
    }
}

/// Snapshot of an active user transaction for `INFORMATION_SCHEMA.TIDB_TRX`
/// (Go `pkg/session/txninfo.TxnInfo` subset exposed across `SessionManager` at rank 7).
#[derive(Clone, Debug, Default)]
pub struct TxnInfoSnapshot {
    pub connection_id: u64,
    pub username: String,
    pub current_db: String,
    pub start_ts: u64,
    pub state: String,
    /// `txninfo.TxnRunningState` integer code (`0=Idle, 1=Running, 2=LockWaiting, 3=Committing, 4=RollingBack`).
    pub running_state: i32,
    pub current_sql_digest: String,
    pub all_sql_digests: Vec<String>,
    pub related_table_ids: std::collections::BTreeSet<i64>,
    pub entries_count: u64,
    pub block_start_time: Option<SystemTime>,
    pub process_info: Option<Arc<ProcessInfo>>,
}

/// Lazy copy-on-read provider returning a session's active [`TxnInfoSnapshot`] on demand
/// (`INFORMATION_SCHEMA.TIDB_TRX`), avoiding per-statement snapshot allocations on the hot path.
pub type TxnInfoProvider = Arc<dyn Fn() -> Option<TxnInfoSnapshot> + Send + Sync>;

/// Future returned by [`SessionManager::kill_remote_conn`].
pub type KillRemoteFuture<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

/// Narrow interface for an internal session tracked by [`SessionManager`] so
/// `InfoSyncer::report_min_start_ts` includes internal transaction start timestamps.
pub trait InternalSession: Send + Sync {
    /// Stable identifier used to store and delete this internal session.
    // glue: map key for Server.internalSessions
    fn id(&self) -> usize;

    /// Active transaction start timestamp (`0` when no transaction is active).
    // glue: internal session transaction start_ts for GetInternalSessionStartTSList
    fn start_ts(&self) -> u64;
}

/// Live session metadata-lock snapshot shared with [`SessionManager`] so background MDL checks
/// (`check_old_running_txn`) inspect active locks without blocking on async session locks.
// glue: N0 snapshot of session vars/txn MDL state for SessionManager::check_old_running_txn
#[derive(Clone, Debug, Default)]
pub struct SessionMdlState {
    pub in_restricted_sql: bool,
    pub start_ts: u64,
    pub create_time: Option<SystemTime>,
    pub related_table_for_mdl: Option<crate::variable::session_state::RelatedTableForMDL>,
}

/// Session management interface used by `KILL`, `max_execution_time`, `ServerMemoryLimit`,
/// `ExpensiveQuery`, `TIDB_TRX`, `SESSION_CONNECT_ATTRS`, MDL checks, and internal session
/// tracking (`N0` interface inversion at rank 7).
// go-part: SessionManager L1
pub trait SessionManager: Send + Sync {
    // glue: interface method util.SessionManager.ShowProcessList
    fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>>;

    // glue: interface method util.SessionManager.GetProcessInfo
    fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>>;

    // glue: interface method util.SessionManager.Kill
    fn kill(&self, connection_id: u64, query: bool, max_execution_time: bool, runaway: bool);

    // glue: interface method util.SessionManager.KillAllConnections
    fn kill_all_connections(&self);

    // glue: interface method util.SessionManager.ServerID
    fn server_id(&self) -> u64;

    /// Returns active transaction snapshots across all user client connections (`TIDB_TRX`).
    // glue: interface method util.SessionManager.ShowTxnList
    fn show_txn_list(&self) -> Vec<TxnInfoSnapshot> {
        Vec::new()
    }

    /// Merges TiDB CPU time into the active SQL statement of `conn_id` (`ProcessCPUTimeUpdater`).
    // glue: interface method util.SessionManager.UpdateProcessCPUTime
    fn update_process_cpu_time(&self, _conn_id: u64, _sql_id: u64, _cpu_time: Duration) {}

    /// Returns client connection attributes keyed by connection ID, optionally filtered by `user`.
    // glue: interface method util.SessionManager.GetConAttrs
    fn get_con_attrs(&self, _user: Option<&UserIdentity>) -> HashMap<u64, HashMap<String, String>> {
        HashMap::new()
    }

    /// Kills all client connections that are not executing `FLASHBACK CLUSTER TO TIMESTAMP`.
    // glue: interface method util.SessionManager.KillNonFlashbackClusterConn
    fn kill_non_flashback_cluster_conn(&self) {}

    /// Kills background system processes tracked on this node.
    // glue: interface method util.SessionManager.KillSysProcesses
    fn kill_sys_processes(&self) {}

    /// Returns `true` when this node's `server_id` is uniquely owned and safe for matching
    /// local global connection IDs (`true` for standalone `server_id = 1`; in cluster mode,
    /// `true` only while `/tidb/server_id/<id>` lease is validly held).
    // glue: cluster /tidb/server_id safety guard against cross-node mis-kill
    fn has_valid_server_id(&self) -> bool {
        true
    }

    /// Returns `true` when global kill is active in cluster mode and the node has lost or
    /// failed to acquire its `/tidb/server_id` PD lease (Go `Domain.IsLostConnectionToPD`).
    // glue: Server.Run reject connection guard when PD connectivity is lost
    fn is_lost_connection_to_pd(&self) -> bool {
        false
    }

    /// Sends a remote `KILL` RPC (`ExecType::TypeKill`) to `target_server_id`.
    // glue: remote kill RPC hook (SimpleExec::killRemoteConn)
    fn kill_remote_conn(
        &self,
        _target_server_id: u64,
        _conn_id: u64,
        _query: bool,
    ) -> KillRemoteFuture<'_> {
        Box::pin(async {
            Err(tidb_base::errors::new(
                "remote kill RPC is unavailable".to_owned(),
            ))
        })
    }

    /// Registers an internal session for `minstartts` reporting.
    // glue: interface method util.SessionManager.StoreInternalSession
    fn store_internal_session(&self, _se: Arc<dyn InternalSession>) {}

    /// Returns whether `se_id` is currently registered as an internal session.
    // glue: interface method util.SessionManager.ContainsInternalSession
    fn contains_internal_session(&self, _se_id: usize) -> bool {
        false
    }

    /// Removes a previously registered internal session by its identifier.
    // glue: interface method util.SessionManager.DeleteInternalSession
    fn delete_internal_session(&self, _se_id: usize) {}

    /// Returns active non-zero transaction start timestamps of all tracked internal sessions.
    // glue: interface method util.SessionManager.GetInternalSessionStartTSList
    fn get_internal_session_start_ts_list(&self) -> Vec<u64> {
        Vec::new()
    }

    /// Filters `jobs_ver_map`, deleting any DDL job blocked by an active session transaction
    /// holding an older schema version on one of its tables in `jobs_ids_map`.
    // glue: interface method util.SessionManager.CheckOldRunningTxn
    fn check_old_running_txn(
        &self,
        _jobs_ver_map: &mut HashMap<i64, i64>,
        _jobs_ids_map: &HashMap<i64, String>,
    ) {
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_info_string_matches_go_format() {
        let mut pi = ProcessInfo {
            id: 2097154,
            user: "root".to_owned(),
            host: "127.0.0.1".to_owned(),
            command: tidb_base::mysql::ComQuery,
            time: SystemTime::now(),
            state: ServerStatusAutocommit,
            info: "SELECT 1".to_owned(),
            ..Default::default()
        };
        assert_eq!(
            pi.to_string(),
            "{id:2097154, user:root, host:127.0.0.1, db:<nil>, command:Query, time:0, state:autocommit, info:SELECT 1}"
        );

        pi.db = "test".to_owned();
        pi.port = "45678".to_owned();
        pi.info.clear();
        pi.command = tidb_base::mysql::ComSleep;
        assert_eq!(
            pi.to_string(),
            "{id:2097154, user:root, host:127.0.0.1:45678, db:test, command:Sleep, time:0, state:autocommit, info:<nil>}"
        );
    }
}
