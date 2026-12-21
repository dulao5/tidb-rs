//! go-file: pkg/server/server.go
//!
//! Server-wide connection registry, kill dispatch, and `SessionManager` implementation
//! (`tidb-server`, rank 16).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use parking_lot::{Mutex, RwLock};
use tidb_base::errors;
use tidb_execdetails::ppcpuusage::SQLCPUUsages;
use tidb_memory::sqlkiller::{
    MaxExecTimeExceeded, QueryInterrupted, RunawayQueryExceeded, SqlKiller,
};
use tidb_parser::auth::UserIdentity;
use tidb_runtime::cancel::{ChildToken, KillCancel};
use tidb_sessionctx::session_mgr::{
    InternalSession, KillRemoteFuture, ProcessInfo, ProcessInfoSlot, SessionManager,
    SessionMdlState, TxnInfoProvider, TxnInfoSnapshot,
};
use tidb_sessionctx::variable::session_state::RelatedTableForMDL;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::conn::{CONN_STATUS_DISPATCHING, CONN_STATUS_SHUTDOWN, CONN_STATUS_WAIT_SHUTDOWN};
use crate::conn_id::{ConnIdAllocator, GlobalAllocator, SimpleAllocator};

/// Hook invoked by [`ServerSessionManager::kill_remote_conn`] to forward a global `KILL`
/// over the status-port gRPC `Coprocessor` RPC to `target_server_id`.
pub type RemoteKillFn =
    Arc<dyn Fn(u64, u64, bool) -> KillRemoteFuture<'static> + Send + Sync + 'static>;

/// Optional tracker for background system processes (such as auto-analyze), mirroring
/// Go `domain.Domain.SysProcTracker()`.
pub trait SysProcTracker: Send + Sync {
    /// Returns all active background system processes keyed by connection ID.
    // glue: Go SysProcTracker.GetSysProcessList
    fn get_sys_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>>;

    /// Kills a background system process by connection ID.
    // glue: Go SysProcTracker.KillSysProcess
    fn kill_sys_process(&self, conn_id: u64);
}

/// Per-connection runtime control shared between [`ServerSessionManager`], the MySQL
/// protocol loop, `PocSession`, and `tidb-session`.
pub struct ConnControl {
    pub conn_id: u64,
    pub killer: Arc<SqlKiller>,
    pub kill_cancel: KillCancel,
    /// Per-statement child token cancelled alongside [`Self::kill_cancel`] and
    /// `SqlKiller::finish_result_set` during a `KILL` call.
    pub finish_cancel: Arc<ArcSwapOption<ChildToken>>,
    /// Per-connection shutdown token cancelled on `KILL CONNECTION` or `KillAllConnections`.
    pub conn_shutdown: ChildToken,
    /// Marks whether `KILL CONNECTION` has requested loop exit after current command cleanup
    /// (shared across session swaps on the same connection).
    pub wait_shutdown: Arc<AtomicBool>,
    /// Live per-connection process list entry shared with sessions running on this connection.
    pub process_info: Arc<ProcessInfoSlot>,
    /// Live per-session MDL state slots inspected by [`ServerSessionManager::check_old_running_txn`].
    pub live_mdl_slots: Arc<RwLock<Vec<Arc<parking_lot::Mutex<SessionMdlState>>>>>,
    /// Shared connection status (`CONN_STATUS_*`), read by `DrainClients` and updated by `Kill`.
    pub status: Arc<AtomicI32>,
    /// Whether the connection's session is currently inside an active transaction (`InTxn`).
    pub in_txn: Arc<AtomicBool>,
    /// Set to `true` before notifying [`Self::quit`] when `ClientConn::run` exits.
    pub quit_done: Arc<AtomicBool>,
    /// Notified when `ClientConn::run` exits (Go `close(cc.quit)`).
    pub quit: Arc<Notify>,
    /// Per-dispatch cancellation token cancelled alongside `SqlKiller` during `killQuery`.
    pub dispatch_cancel: Arc<RwLock<Option<CancellationToken>>>,
    /// Authenticated client username (for `GetConAttrs`).
    pub user: RwLock<String>,
    /// Client peer host (for `GetConAttrs`).
    pub peer_host: RwLock<String>,
    /// Handshake `CLIENT_CONNECT_ATTRS` map (for `GetConAttrs`).
    pub attrs: RwLock<HashMap<String, String>>,
    /// Shared per-SQL CPU usage accumulator (for `UpdateProcessCPUTime`).
    pub sql_cpu_usages: ArcSwapOption<SQLCPUUsages>,
    /// Latest active transaction snapshot (for `ShowTxnList`).
    pub txn_info_snapshot: ArcSwapOption<TxnInfoSnapshot>,
    /// Lazy copy-on-read active transaction provider (for `ShowTxnList` without hot-path allocs).
    pub txn_info_provider: ArcSwapOption<TxnInfoProvider>,
    /// Live metadata-lock table versions map (for `CheckOldRunningTxn`).
    pub related_table_for_mdl: ArcSwapOption<RelatedTableForMDL>,
    /// Whether this session is in restricted SQL mode (exempt from MDL blocking).
    pub in_restricted_sql: AtomicBool,
    /// Whether this connection is running a `FLASHBACK CLUSTER TO TIMESTAMP` DDL statement.
    pub is_flashback_cluster: AtomicBool,
}

impl ConnControl {
    /// Creates a new [`ConnControl`] with a paired [`SqlKiller`] and [`KillCancel`].
    // glue: shared per-connection kill/process control
    pub fn new(conn_id: u64) -> Arc<Self> {
        let killer = SqlKiller::new();
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        let kill_cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
        {
            let notify = kill_cancel.clone();
            killer.set_on_kill(Some(Box::new(move || notify.notify())));
        }
        {
            let notify = kill_cancel.clone();
            killer.set_on_reset(Some(Box::new(move || notify.on_reset())));
        }
        Arc::new(Self {
            conn_id,
            killer,
            kill_cancel,
            finish_cancel: Arc::new(ArcSwapOption::empty()),
            conn_shutdown: ChildToken::new(),
            wait_shutdown: Arc::new(AtomicBool::new(false)),
            process_info: Arc::new(ProcessInfoSlot::empty()),
            live_mdl_slots: Arc::new(RwLock::new(Vec::new())),
            status: Arc::new(AtomicI32::new(CONN_STATUS_DISPATCHING)),
            in_txn: Arc::new(AtomicBool::new(false)),
            quit_done: Arc::new(AtomicBool::new(false)),
            quit: Arc::new(Notify::new()),
            dispatch_cancel: Arc::new(RwLock::new(None)),
            user: RwLock::new(String::new()),
            peer_host: RwLock::new(String::new()),
            attrs: RwLock::new(HashMap::new()),
            sql_cpu_usages: ArcSwapOption::empty(),
            txn_info_snapshot: ArcSwapOption::empty(),
            txn_info_provider: ArcSwapOption::empty(),
            related_table_for_mdl: ArcSwapOption::empty(),
            in_restricted_sql: AtomicBool::new(false),
            is_flashback_cluster: AtomicBool::new(false),
        })
    }

    /// Creates a [`ConnControl`] bound to an existing `Session`'s `killer`, `kill_cancel`, and
    /// `process_info` slot (used when switching/sharing across engines or unit tests).
    // glue: shared control over an existing SqlKiller/KillCancel pair
    pub fn from_parts(
        conn_id: u64,
        killer: Arc<SqlKiller>,
        kill_cancel: KillCancel,
        process_info: Arc<ProcessInfoSlot>,
    ) -> Arc<Self> {
        Self::from_parts_with_shutdown(
            conn_id,
            killer,
            kill_cancel,
            process_info,
            ChildToken::new(),
            Arc::new(AtomicBool::new(false)),
        )
    }

    /// Creates a [`ConnControl`] bound to an existing session's `killer`, `kill_cancel`, and
    /// `process_info` slot while preserving the connection's persistent `conn_shutdown` token and
    /// `wait_shutdown` flag across `ctx` swaps (`COM_CHANGE_USER` / `COM_RESET_CONNECTION`),
    /// without overwriting the session's `on_kill` / `on_reset` hooks.
    // glue: shared control over session killer/process_info and connection shutdown state
    pub fn from_parts_with_shutdown(
        conn_id: u64,
        killer: Arc<SqlKiller>,
        kill_cancel: KillCancel,
        process_info: Arc<ProcessInfoSlot>,
        conn_shutdown: ChildToken,
        wait_shutdown: Arc<AtomicBool>,
    ) -> Arc<Self> {
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        Arc::new(Self {
            conn_id,
            killer,
            kill_cancel,
            finish_cancel: Arc::new(ArcSwapOption::empty()),
            conn_shutdown,
            wait_shutdown,
            process_info,
            live_mdl_slots: Arc::new(RwLock::new(Vec::new())),
            status: Arc::new(AtomicI32::new(CONN_STATUS_DISPATCHING)),
            in_txn: Arc::new(AtomicBool::new(false)),
            quit_done: Arc::new(AtomicBool::new(false)),
            quit: Arc::new(Notify::new()),
            dispatch_cancel: Arc::new(RwLock::new(None)),
            user: RwLock::new(String::new()),
            peer_host: RwLock::new(String::new()),
            attrs: RwLock::new(HashMap::new()),
            sql_cpu_usages: ArcSwapOption::empty(),
            txn_info_snapshot: ArcSwapOption::empty(),
            txn_info_provider: ArcSwapOption::empty(),
            related_table_for_mdl: ArcSwapOption::empty(),
            in_restricted_sql: AtomicBool::new(false),
            is_flashback_cluster: AtomicBool::new(false),
        })
    }

    /// Creates a [`ConnControl`] sharing both the active session's killer/process-info state and
    /// `ClientConn`'s persistent lifecycle atomics (`status`, `in_txn`, `quit`, `dispatch_cancel`,
    /// `conn_shutdown`, `wait_shutdown`) across `ctx` swaps (`COM_CHANGE_USER`, `COM_RESET_CONNECTION`).
    // glue: shared ConnControl preserving session killer hooks and ClientConn lifecycle state
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_client_parts(
        conn_id: u64,
        killer: Arc<SqlKiller>,
        kill_cancel: KillCancel,
        process_info: Arc<ProcessInfoSlot>,
        conn_shutdown: ChildToken,
        wait_shutdown: Arc<AtomicBool>,
        status: Arc<AtomicI32>,
        in_txn: Arc<AtomicBool>,
        quit_done: Arc<AtomicBool>,
        quit: Arc<Notify>,
        dispatch_cancel: Arc<RwLock<Option<CancellationToken>>>,
    ) -> Arc<Self> {
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        Arc::new(Self {
            conn_id,
            killer,
            kill_cancel,
            finish_cancel: Arc::new(ArcSwapOption::empty()),
            conn_shutdown,
            wait_shutdown,
            process_info,
            live_mdl_slots: Arc::new(RwLock::new(Vec::new())),
            status,
            in_txn,
            quit_done,
            quit,
            dispatch_cancel,
            user: RwLock::new(String::new()),
            peer_host: RwLock::new(String::new()),
            attrs: RwLock::new(HashMap::new()),
            sql_cpu_usages: ArcSwapOption::empty(),
            txn_info_snapshot: ArcSwapOption::empty(),
            txn_info_provider: ArcSwapOption::empty(),
            related_table_for_mdl: ArcSwapOption::empty(),
            in_restricted_sql: AtomicBool::new(false),
            is_flashback_cluster: AtomicBool::new(false),
        })
    }

    /// Creates a [`ConnControl`] bound to an existing `Session`'s `killer`, wiring `KillCancel`
    /// notifications and an empty `process_info` slot.
    // glue: wraps an existing session SqlKiller for ServerSessionManager registration
    pub fn from_killer(conn_id: u64, killer: Arc<SqlKiller>) -> Arc<Self> {
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        let kill_cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
        {
            let notify = kill_cancel.clone();
            killer.set_on_kill(Some(Box::new(move || notify.notify())));
        }
        {
            let notify = kill_cancel.clone();
            killer.set_on_reset(Some(Box::new(move || notify.on_reset())));
        }
        Self::from_parts(
            conn_id,
            killer,
            kill_cancel,
            Arc::new(ProcessInfoSlot::empty()),
        )
    }

    /// Replaces the per-statement `finish_cancel` child token and returns the installed token.
    // glue: per-statement finish cancellation token installation
    pub fn install_finish_cancel(&self) -> Arc<ChildToken> {
        let token = Arc::new(ChildToken::new());
        self.finish_cancel.store(Some(Arc::clone(&token)));
        if self.killer.get_kill_signal() != 0 || self.is_wait_shutdown() {
            token.cancel();
        }
        token
    }

    /// Clears the active per-statement `finish_cancel` token.
    // glue: clears active per-statement finish cancellation token
    pub fn clear_finish_cancel(&self) {
        self.finish_cancel.store(None);
    }

    /// Returns `true` if `KILL CONNECTION` has requested closing this connection.
    // glue: checks connection shutdown flag or token
    pub fn is_wait_shutdown(&self) -> bool {
        self.wait_shutdown.load(Ordering::SeqCst) || self.conn_shutdown.is_cancelled()
    }

    /// Marks this connection as having exited its run loop and wakes any `DrainClients` waiter.
    // glue: marks connection quit and notifies waiters
    pub fn mark_quit(&self) {
        self.quit_done.store(true, Ordering::SeqCst);
        self.quit.notify_waiters();
    }

    /// Waits until [`Self::mark_quit`] has been invoked (returns immediately if already quit).
    // glue: race-free wait on quit_done + Notify
    pub async fn wait_quit(&self) {
        if self.quit_done.load(Ordering::SeqCst) {
            return;
        }
        let notified = self.quit.notified();
        if self.quit_done.load(Ordering::SeqCst) {
            return;
        }
        notified.await;
    }

    /// Updates user, peer host, and connection attributes stored for `GetConAttrs`.
    // glue: stores client identity and connect attrs for GetConAttrs
    pub fn set_client_meta(&self, user: &str, peer_host: &str, attrs: &HashMap<String, String>) {
        *self.user.write() = user.to_owned();
        *self.peer_host.write() = peer_host.to_owned();
        *self.attrs.write() = attrs.clone();
    }
}

/// Server-wide [`SessionManager`] owning active [`ConnControl`] entries and `server_id` lease state.
pub struct ServerSessionManager {
    server_id: Arc<AtomicU64>,
    valid_server_id: Arc<AtomicBool>,
    global_kill_enabled: bool,
    allocator: Arc<dyn ConnIdAllocator>,
    clients: RwLock<HashMap<u64, Arc<ConnControl>>>,
    internal_sessions: RwLock<BTreeMap<usize, Arc<dyn InternalSession>>>,
    remote_kill: ArcSwapOption<RemoteKillFn>,
    sys_proc_tracker: ArcSwapOption<Arc<dyn SysProcTracker>>,
    /// Throttle timestamp for periodic `"old running transaction block DDL"` INFO logs (Go `printMDLLogTime`).
    print_mdl_log_time: Mutex<Option<Instant>>,
}

impl ServerSessionManager {
    /// Creates a standalone [`ServerSessionManager`] with `server_id = 1` (first conn ID `2097154`).
    // glue: standalone global kill server_id=1
    pub fn new_standalone() -> Arc<Self> {
        Self::new_with_config(1, true, true, true)
    }

    /// Creates a [`ServerSessionManager`] with global kill disabled (`SimpleAllocator`: `1, 2, 3, ...`).
    // glue: !enable-global-kill fallback matching Go domain.go:1487-1489
    pub fn new_simple() -> Arc<Self> {
        Arc::new(Self {
            server_id: Arc::new(AtomicU64::new(0)),
            valid_server_id: Arc::new(AtomicBool::new(false)),
            global_kill_enabled: false,
            allocator: Arc::new(SimpleAllocator::new()),
            clients: RwLock::new(HashMap::new()),
            internal_sessions: RwLock::new(BTreeMap::new()),
            remote_kill: ArcSwapOption::empty(),
            sys_proc_tracker: ArcSwapOption::empty(),
            print_mdl_log_time: Mutex::new(None),
        })
    }

    /// Creates a [`ServerSessionManager`] initialized with `server_id` and lease validity flag
    /// (with global kill & 32-bit connection IDs enabled).
    // glue: cluster / configured server_id initialization
    pub fn new_with_server_id(server_id: u64, valid: bool) -> Arc<Self> {
        Self::new_with_config(server_id, valid, true, true)
    }

    /// Creates a [`ServerSessionManager`] honoring both `enable_global_kill` and
    /// `enable_32bits_connection_id` (matching Go `domain.go:1469-1490`).
    // go-part: Domain.InitGlobalKill / NewServerSessionManager L1
    pub fn new_with_config(
        server_id: u64,
        valid: bool,
        enable_global_kill: bool,
        enable_32bits_conn_id: bool,
    ) -> Arc<Self> {
        if !enable_global_kill {
            return Self::new_simple();
        }
        let sid = Arc::new(AtomicU64::new(server_id));
        let sid_getter = Arc::clone(&sid);
        let allocator: Arc<dyn ConnIdAllocator> = Arc::new(GlobalAllocator::new(
            Arc::new(move || sid_getter.load(Ordering::SeqCst)),
            enable_32bits_conn_id,
        ));
        Arc::new(Self {
            server_id: sid,
            valid_server_id: Arc::new(AtomicBool::new(valid)),
            global_kill_enabled: true,
            allocator,
            clients: RwLock::new(HashMap::new()),
            internal_sessions: RwLock::new(BTreeMap::new()),
            remote_kill: ArcSwapOption::empty(),
            sys_proc_tracker: ArcSwapOption::empty(),
            print_mdl_log_time: Mutex::new(None),
        })
    }

    /// Creates a [`ServerSessionManager`] with a custom [`ConnIdAllocator`].
    // glue: custom allocator constructor
    pub fn with_allocator(
        server_id: u64,
        valid: bool,
        allocator: Arc<dyn ConnIdAllocator>,
    ) -> Arc<Self> {
        Arc::new(Self {
            server_id: Arc::new(AtomicU64::new(server_id)),
            valid_server_id: Arc::new(AtomicBool::new(valid)),
            global_kill_enabled: true,
            allocator,
            clients: RwLock::new(HashMap::new()),
            internal_sessions: RwLock::new(BTreeMap::new()),
            remote_kill: ArcSwapOption::empty(),
            sys_proc_tracker: ArcSwapOption::empty(),
            print_mdl_log_time: Mutex::new(None),
        })
    }

    /// Installs or clears the optional background [`SysProcTracker`].
    // glue: installs Domain.SysProcTracker hook
    pub fn set_sys_proc_tracker(&self, tracker: Option<Arc<dyn SysProcTracker>>) {
        self.sys_proc_tracker.store(tracker.map(Arc::new));
    }

    /// Returns the installed [`SysProcTracker`], if any.
    // glue: SysProcTracker accessor
    pub fn sys_proc_tracker(&self) -> Option<Arc<dyn SysProcTracker>> {
        self.sys_proc_tracker
            .load_full()
            .map(|inner| Arc::clone(&*inner))
    }

    /// Updates `server_id` and whether the node currently holds a valid `/tidb/server_id` lease.
    // glue: server_id lease update hook
    pub fn set_server_id(&self, id: u64, valid: bool) {
        if !self.global_kill_enabled {
            return;
        }
        self.server_id.store(id, Ordering::SeqCst);
        self.valid_server_id.store(valid, Ordering::SeqCst);
    }

    /// Returns `true` when global kill is enabled and this node lacks a valid `/tidb/server_id`
    /// lease (Go `Domain.IsLostConnectionToPD` + `Server.Run` reject-connection check).
    // glue: PD server_id lease check
    pub fn is_lost_connection_to_pd(&self) -> bool {
        self.global_kill_enabled && !self.valid_server_id.load(Ordering::SeqCst)
    }

    /// Installs the cross-node `KILL` RPC dispatcher (`killRemoteConn`).
    // glue: remote kill hook installer
    pub fn set_remote_kill_hook(&self, hook: RemoteKillFn) {
        self.remote_kill.store(Some(Arc::new(hook)));
    }

    /// Allocates the next connection ID.
    // glue: connection ID allocation helper
    pub fn next_conn_id(&self) -> u64 {
        self.allocator.next_id()
    }

    /// Releases a connection ID back to the allocator.
    // glue: connection ID release helper
    pub fn release_conn_id(&self, conn_id: u64) {
        self.allocator.release(conn_id);
    }

    /// Allocates a new connection ID, creates its [`ConnControl`], and registers it.
    // glue: connection allocation and registration helper
    pub fn register_new_conn(&self) -> Arc<ConnControl> {
        let conn_id = self.next_conn_id();
        let ctrl = ConnControl::new(conn_id);
        self.register_conn(Arc::clone(&ctrl));
        ctrl
    }

    /// Registers a [`ConnControl`] under its `conn_id`.
    // glue: connection map insertion
    pub fn register_conn(&self, ctrl: Arc<ConnControl>) {
        self.clients.write().insert(ctrl.conn_id, ctrl);
    }

    /// Removes `conn_id` from the registry without releasing its connection ID.
    // glue: connection map removal (Go delete(s.clients, id))
    pub fn remove_client(&self, conn_id: u64) {
        self.clients.write().remove(&conn_id);
    }

    /// Removes `conn_id` from the registry and releases it back to the ID pool.
    // glue: connection map removal and ID release
    pub fn unregister_conn(&self, conn_id: u64) {
        self.clients.write().remove(&conn_id);
        self.release_conn_id(conn_id);
    }

    /// Looks up [`ConnControl`] by `conn_id`.
    // glue: connection lookup by ID
    pub fn get_conn(&self, conn_id: u64) -> Option<Arc<ConnControl>> {
        self.clients.read().get(&conn_id).cloned()
    }

    /// Snapshots all registered [`ConnControl`] entries.
    // glue: snapshots registered clients for DrainClients / MDL / ShowTxnList
    pub fn snapshot_clients(&self) -> Vec<Arc<ConnControl>> {
        self.clients.read().values().cloned().collect()
    }

    /// Returns the number of active registered connections.
    // glue: active connection count accessor
    pub fn client_count(&self) -> usize {
        self.clients.read().len()
    }

    /// Returns user-connection `ProcessInfo` entries (excluding background system processes).
    // glue: helper backing Server.getUserProcessList
    pub(crate) fn user_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        let clients = self.clients.read();
        let mut rs = HashMap::with_capacity(clients.len());
        for (&id, conn) in clients.iter() {
            if let Some(pi) = conn.process_info.load_full() {
                rs.insert(pi.id.max(id), pi);
            }
        }
        rs
    }

    /// Returns active transaction snapshots across user connections (`TIDB_TRX`).
    // glue: helper backing Server.ShowTxnList
    pub(crate) fn show_txn_list_inner(&self) -> Vec<TxnInfoSnapshot> {
        let clients = self.clients.read();
        let mut rs = Vec::with_capacity(clients.len());
        for conn in clients.values() {
            if let Some(provider) = conn.txn_info_provider.load_full() {
                if let Some(snap) = provider()
                    && snap.process_info.is_some()
                {
                    rs.push(snap);
                }
            } else if let Some(snap) = conn.txn_info_snapshot.load_full() {
                if snap.process_info.is_some() {
                    rs.push((*snap).clone());
                }
            } else if let Some(pi) = conn.process_info.load_full()
                && pi.cur_txn_start_ts > 0
            {
                rs.push(TxnInfoSnapshot {
                    connection_id: pi.id,
                    username: pi.user.clone(),
                    current_db: pi.db.clone(),
                    start_ts: pi.cur_txn_start_ts,
                    state: "Idle".to_owned(),
                    running_state: tidb_sessionctx::txninfo::TxnIdle,
                    current_sql_digest: pi.digest.clone(),
                    process_info: Some(pi),
                    ..TxnInfoSnapshot::default()
                });
            }
        }
        rs
    }

    /// Merges TiDB CPU time into the active SQL of `conn_id`.
    // glue: helper backing Server.UpdateProcessCPUTime
    pub(crate) fn update_process_cpu_time_inner(
        &self,
        conn_id: u64,
        sql_id: u64,
        cpu_time: Duration,
    ) {
        let Some(conn) = self.clients.read().get(&conn_id).cloned() else {
            return;
        };
        if let Some(usages) = conn.sql_cpu_usages.load_full() {
            usages.merge_tidb_cpu_time(sql_id, cpu_time);
        } else if let Some(pi) = conn.process_info.load_full()
            && let Some(usages) = pi.sql_cpu_usage.as_ref()
        {
            usages.merge_tidb_cpu_time(sql_id, cpu_time);
        }
    }

    /// Returns connection attributes keyed by connection ID, optionally filtered by `user`.
    // glue: helper backing Server.GetConAttrs
    pub(crate) fn get_con_attrs_inner(
        &self,
        user: Option<&UserIdentity>,
    ) -> HashMap<u64, HashMap<String, String>> {
        let clients = self.clients.read();
        let mut rs = HashMap::new();
        for conn in clients.values() {
            if let Some(u) = user {
                if *conn.user.read() != u.username {
                    continue;
                }
                if *conn.peer_host.read() != u.hostname {
                    continue;
                }
            }
            if let Some(pi) = conn.process_info.load_full() {
                rs.insert(pi.id, conn.attrs.read().clone());
            }
        }
        rs
    }

    /// Registers an internal session and updates `tidb_server_internal_sessions`.
    // glue: helper backing Server.StoreInternalSession
    pub(crate) fn store_internal_session_inner(&self, se: Arc<dyn InternalSession>) {
        let mut guard = self.internal_sessions.write();
        guard.insert(se.id(), se);
        tidb_metrics::internal_sessions_set(guard.len());
    }

    /// Checks whether `se_id` is registered as an internal session.
    // glue: helper backing Server.ContainsInternalSession
    pub(crate) fn contains_internal_session_inner(&self, se_id: usize) -> bool {
        self.internal_sessions.read().contains_key(&se_id)
    }

    /// Removes `se_id` from internal sessions and updates `tidb_server_internal_sessions`.
    // glue: helper backing Server.DeleteInternalSession
    pub(crate) fn delete_internal_session_inner(&self, se_id: usize) {
        let mut guard = self.internal_sessions.write();
        guard.remove(&se_id);
        tidb_metrics::internal_sessions_set(guard.len());
    }

    /// Collects all non-zero `start_ts` values from registered internal sessions.
    // glue: helper backing Server.GetInternalSessionStartTSList
    pub(crate) fn get_internal_session_start_ts_list_inner(&self) -> Vec<u64> {
        let sessions = self.internal_sessions.read();
        let mut ts_list = Vec::with_capacity(sessions.len());
        for se in sessions.values() {
            let ts = se.start_ts();
            if ts != 0 {
                ts_list.push(ts);
            }
        }
        ts_list
    }

    /// Removes DDL jobs blocked by active client sessions' metadata locks from `jobs_ver_map`.
    // glue: helper backing Server.CheckOldRunningTxn (checks live_mdl_slots + direct related_table_for_mdl)
    pub(crate) fn check_old_running_txn_inner(
        &self,
        jobs_ver_map: &mut HashMap<i64, i64>,
        jobs_ids_map: &HashMap<i64, String>,
    ) {
        if jobs_ver_map.is_empty() {
            return;
        }
        let parsed_ids = tidb_session::session::parse_job_table_ids(jobs_ids_map);
        let print_log = {
            let mut last = self.print_mdl_log_time.lock();
            let now = Instant::now();
            let should =
                last.is_none_or(|t| now.saturating_duration_since(t) > Duration::from_secs(10));
            if should {
                *last = Some(now);
            }
            should
        };
        let clients = self.clients.read();
        for conn in clients.values() {
            let slots = conn.live_mdl_slots.read();
            if !slots.is_empty() {
                for slot in slots.iter() {
                    if jobs_ver_map.is_empty() {
                        return;
                    }
                    let state = slot.lock().clone();
                    tidb_session::session::remove_lock_ddl_jobs_from_state(
                        &state,
                        conn.conn_id,
                        jobs_ver_map,
                        &parsed_ids,
                        print_log,
                    );
                }
            } else if let Some(mdl) = conn.related_table_for_mdl.load_full() {
                if jobs_ver_map.is_empty() {
                    return;
                }
                let state = SessionMdlState {
                    in_restricted_sql: conn.in_restricted_sql.load(Ordering::SeqCst),
                    start_ts: 0,
                    create_time: None,
                    related_table_for_mdl: Some((*mdl).clone()),
                };
                tidb_session::session::remove_lock_ddl_jobs_from_state(
                    &state,
                    conn.conn_id,
                    jobs_ver_map,
                    &parsed_ids,
                    print_log,
                );
            }
        }
    }

    /// Kills all connections not running `FLASHBACK CLUSTER TO TIMESTAMP`.
    // glue: helper backing Server.KillNonFlashbackClusterConn
    pub(crate) fn kill_non_flashback_cluster_conn_inner(&self) {
        let conn_ids: Vec<u64> = {
            let clients = self.clients.read();
            clients
                .values()
                .filter(|c| !c.is_flashback_cluster.load(Ordering::SeqCst))
                .map(|c| c.conn_id)
                .collect()
        };
        for id in conn_ids {
            self.kill(id, false, false, false);
        }
    }

    /// Kills all background system processes via the installed [`SysProcTracker`].
    // glue: helper backing Server.KillSysProcesses
    pub(crate) fn kill_sys_processes_inner(&self) {
        let Some(tracker) = self.sys_proc_tracker() else {
            return;
        };
        for conn_id in tracker.get_sys_process_list().keys() {
            tracker.kill_sys_process(*conn_id);
        }
    }
}

/// Signals `SqlKiller`, cancels any statement/connection tokens, and invokes `FinishResultSet`.
// go: killQuery L2 (also cancels FinishCancel/KillCancel/dispatch_cancel tokens for async wakeups)
fn kill_query(conn: &ConnControl, max_execution_time: bool, runaway: bool) {
    let epoch = conn.killer.reset_epoch();
    if runaway {
        conn.killer.send_kill_signal(RunawayQueryExceeded);
    } else if max_execution_time {
        conn.killer.send_kill_signal(MaxExecTimeExceeded);
    } else {
        conn.killer.send_kill_signal(QueryInterrupted);
    }
    conn.kill_cancel.notify();
    if let Some(fc) = conn.finish_cancel.load().as_ref() {
        fc.cancel();
    }
    if let Some(dc) = conn.dispatch_cancel.read().as_ref() {
        dc.cancel();
    }
    conn.killer.finish_result_set_at(epoch);
}

impl SessionManager for ServerSessionManager {
    // go: Server.ShowProcessList L1
    fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        let mut rs = self.user_process_list();
        if let Some(tracker) = self.sys_proc_tracker() {
            for (conn_id, pi) in tracker.get_sys_process_list() {
                rs.insert(conn_id, pi);
            }
        }
        rs
    }

    // go: Server.GetProcessInfo L1
    fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
        if let Some(conn) = self.clients.read().get(&id).cloned() {
            return conn.process_info.load_full();
        }
        if let Some(tracker) = self.sys_proc_tracker() {
            return tracker.get_sys_process_list().remove(&id);
        }
        None
    }

    // go: Server.Kill L1
    fn kill(&self, connection_id: u64, query: bool, max_execution_time: bool, runaway: bool) {
        tidb_base::log_info!(
            "kill",
            "conn" => connection_id,
            "query" => query,
            "maxExecutionTime" => max_execution_time,
            "runawayExceed" => runaway,
        );
        tidb_metrics::server_event_kill();

        let conn = self.clients.read().get(&connection_id).cloned();
        let Some(conn) = conn else {
            if let Some(tracker) = self.sys_proc_tracker() {
                tracker.kill_sys_process(connection_id);
            }
            return;
        };

        if !query {
            conn.status
                .store(CONN_STATUS_WAIT_SHUTDOWN, Ordering::SeqCst);
            conn.wait_shutdown.store(true, Ordering::SeqCst);
            conn.conn_shutdown.cancel();
            // log-skip: Server.Kill:943 async conn_shutdown token cancels socket writes without SetWriteDeadline
            // log-skip: Server.Kill:946 async conn_shutdown token cancels socket reads without SetReadDeadline
        }
        kill_query(&conn, max_execution_time, runaway);
    }

    // go: Server.KillAllConnections L1
    fn kill_all_connections(&self) {
        tidb_base::log_info!("kill all connections.", "category" => "server");
        let conns: Vec<Arc<ConnControl>> = {
            let guard = self.clients.read();
            guard.values().cloned().collect()
        };
        for conn in conns {
            conn.status.store(CONN_STATUS_SHUTDOWN, Ordering::SeqCst);
            conn.wait_shutdown.store(true, Ordering::SeqCst);
            conn.conn_shutdown.cancel();
            // log-skip: Server.KillAllConnections:1001 async conn_shutdown token cancels socket reads without SetReadDeadline
            kill_query(&conn, false, false);
        }
        self.kill_sys_processes_inner();
    }

    // go: Server.ServerID L1
    fn server_id(&self) -> u64 {
        self.server_id.load(Ordering::SeqCst)
    }

    // glue: delegates SessionManager::show_txn_list
    fn show_txn_list(&self) -> Vec<TxnInfoSnapshot> {
        self.show_txn_list_inner()
    }

    // glue: delegates SessionManager::update_process_cpu_time
    fn update_process_cpu_time(&self, conn_id: u64, sql_id: u64, cpu_time: Duration) {
        self.update_process_cpu_time_inner(conn_id, sql_id, cpu_time);
    }

    // glue: delegates SessionManager::get_con_attrs
    fn get_con_attrs(&self, user: Option<&UserIdentity>) -> HashMap<u64, HashMap<String, String>> {
        self.get_con_attrs_inner(user)
    }

    // glue: delegates SessionManager::store_internal_session
    fn store_internal_session(&self, se: Arc<dyn InternalSession>) {
        self.store_internal_session_inner(se);
    }

    // glue: delegates SessionManager::contains_internal_session
    fn contains_internal_session(&self, se_id: usize) -> bool {
        self.contains_internal_session_inner(se_id)
    }

    // glue: delegates SessionManager::delete_internal_session
    fn delete_internal_session(&self, se_id: usize) {
        self.delete_internal_session_inner(se_id);
    }

    // glue: delegates SessionManager::get_internal_session_start_ts_list
    fn get_internal_session_start_ts_list(&self) -> Vec<u64> {
        self.get_internal_session_start_ts_list_inner()
    }

    // glue: delegates SessionManager::check_old_running_txn
    fn check_old_running_txn(
        &self,
        jobs_ver_map: &mut HashMap<i64, i64>,
        jobs_ids_map: &HashMap<i64, String>,
    ) {
        self.check_old_running_txn_inner(jobs_ver_map, jobs_ids_map);
    }

    // glue: delegates SessionManager::kill_non_flashback_cluster_conn
    fn kill_non_flashback_cluster_conn(&self) {
        self.kill_non_flashback_cluster_conn_inner();
    }

    // glue: delegates SessionManager::kill_sys_processes
    fn kill_sys_processes(&self) {
        self.kill_sys_processes_inner();
    }

    // glue: cluster server_id lease validity guard
    fn has_valid_server_id(&self) -> bool {
        self.valid_server_id.load(Ordering::SeqCst)
    }

    // glue: Server.Run reject connection guard when PD connectivity is lost
    fn is_lost_connection_to_pd(&self) -> bool {
        ServerSessionManager::is_lost_connection_to_pd(self)
    }

    // glue: SimpleExec.killRemoteConn bridge hooked into status-port RPC client
    fn kill_remote_conn(
        &self,
        target_server_id: u64,
        conn_id: u64,
        query: bool,
    ) -> KillRemoteFuture<'_> {
        if let Some(hook) = self.remote_kill.load_full() {
            return hook(target_server_id, conn_id, query);
        }
        Box::pin(async { Err(errors::new("remote kill RPC is unavailable".to_owned())) })
    }
}

impl tidb_observe::topsql::collector::ProcessCpuTimeUpdater for ServerSessionManager {
    // glue: wire ServerSessionManager into Top SQL ProcessCpuTimeUpdater (D14.3)
    fn update_process_cpu_time(&self, conn_id: u64, sql_id: u64, cpu_time: Duration) {
        self.update_process_cpu_time_inner(conn_id, sql_id, cpu_time);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static KILL_COUNTER_LOCK: parking_lot::Mutex<()> = parking_lot::const_mutex(());

    #[tokio::test]
    async fn kill_query_vs_kill_connection_signals_and_tokens() {
        let _counter_guard = KILL_COUNTER_LOCK.lock();
        let mgr = ServerSessionManager::new_standalone();
        assert_eq!(mgr.server_id(), 1);
        assert!(mgr.has_valid_server_id());

        let ctrl = mgr.register_new_conn();
        assert_eq!(ctrl.conn_id, 2_097_154);
        let finish_tok = ctrl.install_finish_cancel();
        let before = tidb_metrics::server_event_kill_total();

        // KILL QUERY must cancel KillCancel + FinishCancel and send QueryInterrupted,
        // WITHOUT cancelling conn_shutdown.
        mgr.kill(ctrl.conn_id, true, false, false);
        assert_eq!(ctrl.killer.get_kill_signal(), QueryInterrupted);
        assert!(finish_tok.is_cancelled());
        assert!(!ctrl.conn_shutdown.is_cancelled());
        assert!(!ctrl.is_wait_shutdown());
        assert_eq!(tidb_metrics::server_event_kill_total(), before + 1);

        // Reset killer for next statement.
        ctrl.killer.reset();
        ctrl.clear_finish_cancel();

        // KILL CONNECTION sets conn_shutdown + wait_shutdown too.
        mgr.kill(ctrl.conn_id, false, false, false);
        assert!(ctrl.conn_shutdown.is_cancelled());
        assert!(ctrl.is_wait_shutdown());
        assert_eq!(ctrl.killer.get_kill_signal(), QueryInterrupted);

        mgr.unregister_conn(ctrl.conn_id);
        assert_eq!(mgr.client_count(), 0);
    }

    #[test]
    fn kill_all_connections_cancels_all_registered_clients() {
        let mgr = ServerSessionManager::new_standalone();
        let c1 = mgr.register_new_conn();
        let c2 = mgr.register_new_conn();
        mgr.kill_all_connections();
        assert!(c1.is_wait_shutdown());
        assert!(c2.is_wait_shutdown());
        assert_eq!(c1.killer.get_kill_signal(), QueryInterrupted);
        assert_eq!(c2.killer.get_kill_signal(), QueryInterrupted);
    }

    #[test]
    fn max_exec_time_and_runaway_map_to_expected_signals() {
        let _counter_guard = KILL_COUNTER_LOCK.lock();
        let mgr = ServerSessionManager::new_standalone();
        let c1 = mgr.register_new_conn();
        mgr.kill(c1.conn_id, true, true, false);
        assert_eq!(c1.killer.get_kill_signal(), MaxExecTimeExceeded);

        c1.killer.reset();
        mgr.kill(c1.conn_id, true, false, true);
        assert_eq!(c1.killer.get_kill_signal(), RunawayQueryExceeded);
    }

    #[test]
    fn allocator_honors_global_kill_and_32bits_config_switches() {
        // 1. enable_global_kill = false -> SimpleAllocator (1, 2, 3), never lost to PD.
        let simple = ServerSessionManager::new_with_config(1, true, false, true);
        assert_eq!(simple.server_id(), 0);
        assert!(!simple.is_lost_connection_to_pd());
        simple.set_server_id(99, true); // no-op when global kill is off
        assert_eq!(simple.server_id(), 0);
        assert_eq!(simple.next_conn_id(), 1);
        assert_eq!(simple.next_conn_id(), 2);

        // 2. enable_global_kill = true, enable_32bits_conn_id = false -> 64-bit IDs.
        let global64 = ServerSessionManager::new_with_config(1, true, true, false);
        assert_eq!(global64.server_id(), 1);
        assert!(!global64.is_lost_connection_to_pd());
        let id64 = global64.next_conn_id();
        assert!(
            id64 > u64::from(u32::MAX),
            "64-bit global conn ID should exceed u32::MAX, got {id64}"
        );

        // 3. PD lease loss flips is_lost_connection_to_pd() true.
        global64.set_server_id(1, false);
        assert!(global64.is_lost_connection_to_pd());
    }

    #[test]
    fn internal_session_store_delete_and_start_ts_list() {
        struct DummyInternal(usize, u64);
        impl InternalSession for DummyInternal {
            fn id(&self) -> usize {
                self.0
            }
            fn start_ts(&self) -> u64 {
                self.1
            }
        }

        let mgr = ServerSessionManager::new_standalone();
        assert!(mgr.get_internal_session_start_ts_list().is_empty());

        mgr.store_internal_session(Arc::new(DummyInternal(1, 100)));
        mgr.store_internal_session(Arc::new(DummyInternal(2, 0)));
        mgr.store_internal_session(Arc::new(DummyInternal(3, 50)));
        assert_eq!(mgr.get_internal_session_start_ts_list(), vec![100, 50]);

        mgr.delete_internal_session(1);
        assert_eq!(mgr.get_internal_session_start_ts_list(), vec![50]);
    }

    #[test]
    fn check_old_running_txn_filters_live_mdl_slots_and_throttles_logs() {
        use parking_lot::Mutex;
        use std::time::SystemTime;
        use tidb_sessionctx::variable::session_state::RelatedTableForMDL;

        let mgr = ServerSessionManager::new_standalone();
        let c1 = mgr.register_new_conn();
        let c2 = mgr.register_new_conn();

        let rel = RelatedTableForMDL::default();
        rel.0.lock().insert(110, 5);
        let slot1 = Arc::new(Mutex::new(SessionMdlState {
            in_restricted_sql: false,
            start_ts: 0,
            create_time: Some(SystemTime::now() - Duration::from_secs(120)),
            related_table_for_mdl: Some(rel),
        }));
        c1.live_mdl_slots.write().push(Arc::clone(&slot1));
        c2.live_mdl_slots
            .write()
            .push(Arc::new(Mutex::new(SessionMdlState::default())));

        let base_jobs: HashMap<i64, i64> = [(10, 6), (11, 5), (12, 6)].into_iter().collect();
        let job_ids: HashMap<i64, String> = [
            (10, "110".to_owned()),
            (11, "110".to_owned()),
            (12, "200".to_owned()),
        ]
        .into_iter()
        .collect();

        assert!(mgr.print_mdl_log_time.lock().is_none());
        let mut jobs = base_jobs.clone();
        mgr.check_old_running_txn(&mut jobs, &job_ids);
        assert_eq!(jobs, HashMap::from([(11, 5), (12, 6)]));
        let first_ts = mgr
            .print_mdl_log_time
            .lock()
            .expect("first sweep sets 10s print throttle timestamp");

        // Subsequent sweep inside 10s keeps print_mdl_log_time unchanged (throttled).
        let mut jobs2 = base_jobs.clone();
        mgr.check_old_running_txn(&mut jobs2, &job_ids);
        assert_eq!(jobs2, HashMap::from([(11, 5), (12, 6)]));
        assert_eq!(*mgr.print_mdl_log_time.lock(), Some(first_ts));

        // Clearing slot1 releases job 10 immediately.
        {
            let mut st = slot1.lock();
            st.related_table_for_mdl = None;
            st.create_time = None;
        }
        let mut jobs3 = base_jobs.clone();
        mgr.check_old_running_txn(&mut jobs3, &job_ids);
        assert_eq!(jobs3, base_jobs);
    }
}
