//! SQL sessions of the read-only node: implements the protocol layer's [`SessionFactory`] /
//! [`SessionHandler`] on top of the planner (`tidb-sql`) and executors (`tidb-executor`).
//!
//! **Synced mode** (`--schema-sync`, ADR 0005): while the node is registered and in sync with
//! the cluster (`poc_domain::Registry::admit`), a SELECT uses the newest schema loaded in the
//! background and holds a metadata-lock entry until its response is written. Autocommit point
//! gets by handle read at MaxTS without a TSO; other reads take a TSO but read no schema
//! version: the schema lease (Go's `SchemaValidator`) bounds how old the cached schema may be
//! at the read TS, so a slow reload does not send statements to the meta region (#136). If
//! the node left sync before the read finished, the result is discarded and the statement
//! runs on the path below.
//!
//! **Fallback / `--schema-sync=off`** (ADR 0003): every SELECT runs as its own autocommit
//! read: a fresh TSO `start_ts`, the schema visible
//! at that timestamp, and a KV snapshot at it. The TSO request is sent as soon as the
//! statement is known to read a table and awaited only when the read needs it. The statement
//! is planned with the newest cached schema and the schema-version check at `start_ts` runs
//! concurrently with the data read; a result is used only if the check proves that schema is
//! the one visible at `start_ts`, otherwise the statement is re-planned and re-read with it
//! (ADR 0003, "Optimistic schema check"). Prepared statements keep the lowered statement and
//! are re-planned on every execute.

#![forbid(unsafe_code)]
#![recursion_limit = "256"]

pub mod constant;
pub mod plan_cache;
pub mod poc_registry;
pub mod privilege;
pub mod router;
pub mod server_driver;
mod show;
pub mod timing;
mod txn;

use std::cell::Cell;
use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime};

use poc_executor::ExecContext;
use poc_kv::KvClient;
use tidb_base::contextutil::SQLWarn;
use tidb_distsql::DagContext;
use tidb_domain::{Domain, StartTsGuard};
use tidb_meta::InfoSchema;
use tidb_meta::SchemaCache;
use tidb_meta::SchemaCheck;
use tidb_metrics::ExpensiveExec;
use tidb_metrics::StmtType;
use tidb_mysql_protocol::AccountAuth;
use tidb_mysql_protocol::ConnectionInfo;
use tidb_mysql_protocol::Credential;
use tidb_mysql_protocol::OkInfo;
use tidb_mysql_protocol::Param;
use tidb_mysql_protocol::PreparedInfo;
use tidb_mysql_protocol::Response;
use tidb_mysql_protocol::ResultSet;
use tidb_mysql_protocol::SessionFactory;
use tidb_mysql_protocol::SessionHandler;
use tidb_mysql_protocol::SqlError;
use tidb_mysql_protocol::Value;
use tidb_mysql_protocol::constants::collation;
use tidb_planner::core::common_plans::SimpleKillStmt;
use tidb_server::session_mgr::{ConnControl, ServerSessionManager};
use tidb_sessionctx::session_mgr::{
    OOMAlarmVariablesInfo, ProcessInfo, SessionManager, SessionMdlState,
};
use tidb_sql::Lowered;
use tidb_sql::PlanContext;
use tidb_sql::Statement;
use tidb_sql::ir::KillIr;
use tidb_sql::ir::Literal;
use tidb_sql::ir::Select;
use tidb_sql::ir::SetAssignment;
use tidb_sql::ir::SetValue;
use tidb_sql::ranges::param_literal;
use tidb_sql::types::apply_result_charset;

use crate::constant::ConstEnv;
use crate::poc_registry::{Admission, PocRegistry, ResultCheck, StmtGuard, TxnMdlGuard};
use crate::router::NewStackMode;
use crate::router::PocValues;
use crate::router::Router;
use crate::timing::Kind;
use crate::timing::Phase;
use crate::timing::Timer;
use crate::txn::PocTxn;
use crate::txn::StmtTs;
use crate::txn::TxnEnd;

/// State shared by all sessions.
pub struct Shared {
    pub kv: KvClient,
    pub schema: SchemaCache,
    pub dag: DagContext,
    /// Fallback single account used only when `privileges` is `None` (unit tests without cluster
    /// `mysql.*` privilege tables).
    pub user: String,
    pub credential: Credential,
    pub server_version: String,
    pub tls_enabled: bool,
    /// Cluster-registered [`Domain`] (`None` with `--schema-sync=off`).
    pub domain: Option<Arc<Domain>>,
    /// Cluster-loaded `mysql.*` privilege cache (D04.1 Part 5/5). When `Some`, drives multi-account
    /// login authentication and session-level privilege enforcement on both stacks.
    pub privileges: Option<privilege::PrivilegeSource>,
}

/// Creates [`Session`]s.
#[derive(Clone)]
pub struct Factory {
    shared: Arc<Shared>,
    /// Thin in-memory PoC schema/MDL adapter attached to `shared.domain` (`None` without sync).
    poc_registry: Option<Arc<PocRegistry>>,
    /// `--new-stack` (VS1 plan §4.3).
    new_stack: NewStackMode,
    /// The ported store driver the new stack's sessions read through (`None` with
    /// `--new-stack=off`: nothing of the new stack is built).
    new_store: Option<Arc<tidb_store::driver::TikvStore>>,
    /// The sysvar cache of `mysql.global_variables` the sessions read their global values
    /// from (the loader's, `poc_domain::sysvar_loader`; D06.5 spec §8), in every mode.
    /// `None` without a loader: the new sessions' global values are unknown and they stay
    /// on the PoC (step 0, "global variables not loaded"); with `off`, the plan-cache
    /// decision uses the compiled defaults.
    new_globals: Option<Arc<tidb_systable::sysvar_cache::SysVarCache>>,
    /// Server-wide connection & processlist registry for `KILL` and ID lifecycle.
    session_mgr: Option<Arc<ServerSessionManager>>,
    /// Shared snapshot of `mysql.tidb` (`tidb_gc_*`), updated alongside `new_globals`.
    tidb_table: Option<Arc<parking_lot::RwLock<HashMap<String, String>>>>,
    /// Shared D06.5 Part 2d L2/L4 node-level refusal admission gate.
    upgrade_guard: Option<Arc<tidb_domain::UpgradeGuard>>,
}

impl Factory {
    pub fn new(shared: Shared) -> Factory {
        let poc_registry = shared
            .domain
            .as_ref()
            .map(|d| PocRegistry::attach(Arc::clone(d)));
        Factory {
            shared: Arc::new(shared),
            poc_registry,
            new_stack: NewStackMode::Off,
            new_store: None,
            new_globals: None,
            session_mgr: None,
            tidb_table: None,
            upgrade_guard: None,
        }
    }

    /// Returns the attached in-memory [`PocRegistry`], if schema sync is enabled.
    pub fn poc_registry(&self) -> Option<&Arc<PocRegistry>> {
        self.poc_registry.as_ref()
    }

    /// Sessions route statements the ported stack supports to it (`fallback` / `strict`, [`router`]); with
    /// `off` (the default) they run everything on the PoC, as before. The new stack reads
    /// through the ported store driver over the PoC's TiKV client.
    pub fn with_new_stack(mut self, mode: NewStackMode) -> Result<Factory, String> {
        self.new_stack = mode;
        if mode != NewStackMode::Off {
            let store = self
                .shared
                .kv
                .store_driver()
                .map_err(|e| format!("the store driver of the new stack: {e}"))?;
            self.new_store = Some(Arc::new(store));
        }
        Ok(self)
    }

    /// Configures `--new-stack` with a pre-opened [`tidb_store::driver::TikvStore`]
    /// (`store::new("tikv://...")`, Rule 11).
    pub fn with_new_stack_store(
        mut self,
        mode: NewStackMode,
        store: Arc<tidb_store::driver::TikvStore>,
    ) -> Factory {
        self.new_stack = mode;
        if mode != NewStackMode::Off {
            self.new_store = Some(store);
        }
        self
    }

    /// The sessions read their global variables from `cache`, the sysvar cache the loader
    /// keeps in step with `mysql.global_variables` (D06.5 spec §8).
    pub fn with_sys_var_cache(
        mut self,
        cache: Arc<tidb_systable::sysvar_cache::SysVarCache>,
    ) -> Factory {
        self.new_globals = Some(cache);
        self
    }

    /// Attaches the shared [`ServerSessionManager`] used for connection ID allocation,
    /// `ProcessInfo` tracking, and `KILL` execution.
    pub fn with_session_manager(mut self, session_mgr: Arc<ServerSessionManager>) -> Factory {
        self.session_mgr = Some(session_mgr);
        self
    }

    /// Attach the synced `mysql.tidb` snapshot (`tidb_gc_*`) for both stacks.
    pub fn with_tidb_table(
        mut self,
        tidb_table: Arc<parking_lot::RwLock<HashMap<String, String>>>,
    ) -> Factory {
        self.tidb_table = Some(tidb_table);
        self
    }

    /// Attaches the shared D06.5 Part 2d [`tidb_domain::UpgradeGuard`] for statement admission.
    pub fn with_upgrade_guard(mut self, guard: Arc<tidb_domain::UpgradeGuard>) -> Factory {
        self.upgrade_guard = Some(guard);
        self
    }

    fn effective_upgrade_guard(&self) -> Option<Arc<tidb_domain::UpgradeGuard>> {
        self.upgrade_guard.clone().or_else(|| {
            self.shared
                .domain
                .as_ref()
                .map(|d| Arc::clone(d.upgrade_guard()))
        })
    }

    /// The state shared by this factory's sessions.
    pub fn shared(&self) -> &Shared {
        &self.shared
    }
}

impl SessionFactory for Factory {
    type Session = Session;

    fn session_manager(&self) -> Option<Arc<ServerSessionManager>> {
        self.session_mgr.clone()
    }

    async fn lookup_user(&self, user: &str, host: &str) -> Option<Credential> {
        self.lookup_account(user, host).await.map(|a| a.credential)
    }

    async fn lookup_account(&self, user: &str, host: &str) -> Option<AccountAuth> {
        let Some(privs) = &self.shared.privileges else {
            return (user == self.shared.user).then(|| AccountAuth {
                credential: self.shared.credential.clone(),
                auth_user: Some(self.shared.user.clone()),
                auth_host: Some("%".to_owned()),
                account_locked: false,
                password_expired: false,
            });
        };
        // Read directly from the in-memory cache (same as Go's `ConnectionVerification`).
        // Never trigger an unauthenticated KV scan on miss; privilege updates arrive via the
        // etcd `/tidb/privilege` watch and periodic background refresh loop.
        let snap = privs.handle().get();
        privilege::authenticate_user_record(&snap, user, host)
    }

    fn open_session(&self, info: &ConnectionInfo) -> Result<Session, SqlError> {
        self.open_session_with_ctrl(info, ConnControl::new(info.connection_id), false)
    }
}

impl Factory {
    /// Opens an unauthenticated [`Session`] for `tidb-server`'s `IDriver::open_ctx` lifecycle,
    /// where Go TiDB opens the session *before* running `QueryCtx::auth` (and also opens a
    /// temporary session during `writeInitialHandshake` to read
    /// `@@global.default_authentication_plugin`).
    ///
    /// When cluster privileges are active, attaches a fail-closed empty-identity
    /// `UserPrivileges` until `PocSessionCtx::auth` (or `auth_without_verification`) completes.
    pub(crate) fn open_unauthenticated_session(
        &self,
        info: &ConnectionInfo,
    ) -> Result<Session, SqlError> {
        self.open_session_with_ctrl(info, ConnControl::new(info.connection_id), true)
    }

    fn open_session_with_ctrl(
        &self,
        info: &ConnectionInfo,
        ctrl: Arc<ConnControl>,
        allow_unauthenticated: bool,
    ) -> Result<Session, SqlError> {
        let (raw_host, port) = match info.peer.rsplit_once(':') {
            Some((h, p)) if !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) => {
                (h.trim_matches(|c| c == '[' || c == ']'), p)
            }
            _ => (info.peer.trim_matches(|c| c == '[' || c == ']'), ""),
        };
        let host = raw_host
            .strip_prefix("::ffff:")
            .or_else(|| raw_host.strip_prefix("::FFFF:"))
            .filter(|s| s.parse::<std::net::Ipv4Addr>().is_ok())
            .unwrap_or(raw_host);
        // Go: the handshake collation sets character_set_client/connection/results and
        // collation_connection; unknown ids fall back to the server default.
        let (charset, collation) = match info.collation {
            45 => ("utf8mb4", "utf8mb4_general_ci"),
            224 => ("utf8mb4", "utf8mb4_unicode_ci"),
            255 => ("utf8mb4", "utf8mb4_0900_ai_ci"),
            33 => ("utf8", "utf8_general_ci"),
            83 => ("utf8", "utf8_bin"),
            63 => ("binary", "binary"),
            _ => ("utf8mb4", "utf8mb4_bin"),
        };
        let (auth_user, auth_host, active_roles, privilege_manager) =
            if let Some(privs) = &self.shared.privileges {
                // Bind the exact `(auth_user, auth_host)` matched during `authenticate` with no
                // TOCTOU re-match and no `(user, "%")` fallback; fail closed if absent unless
                // opened by `PocDriver::open_ctx` prior to `QueryCtx::auth`.
                if let (Some(au), Some(ah)) = (&info.auth_user, &info.auth_host) {
                    let snap = privs.handle().get();
                    let roles = snap.get_default_roles(au, ah);
                    let pm: tidb_privilege::PrivilegeManagerRef =
                        Arc::new(tidb_privilege::UserPrivileges::new(
                            au.clone(),
                            ah.clone(),
                            Arc::clone(privs.handle()),
                        ));
                    (au.clone(), ah.clone(), roles, Some(pm))
                } else if allow_unauthenticated {
                    let pm: tidb_privilege::PrivilegeManagerRef = Arc::new(
                        tidb_privilege::UserPrivileges::new("", "", Arc::clone(privs.handle())),
                    );
                    (String::new(), String::new(), Vec::new(), Some(pm))
                } else {
                    return Err(SqlError::access_denied(&info.user, host, false));
                }
            } else {
                (info.user.clone(), "%".to_owned(), Vec::new(), None)
            };
        ctrl.process_info.store(Some(Arc::new(ProcessInfo {
            id: info.connection_id,
            user: info.user.clone(),
            host: host.to_owned(),
            port: port.to_owned(),
            db: info.database.clone().unwrap_or_default(),
            command: tidb_base::mysql::ComSleep,
            time: SystemTime::now(),
            state: tidb_mysql_protocol::constants::status::AUTOCOMMIT,
            redact_sql: tidb_base::errors::redact_log_enabled_load().to_owned(),
            ..ProcessInfo::default()
        })));
        let poc_live_mdl = Arc::new(parking_lot::Mutex::new(SessionMdlState::default()));
        let state = PocState {
            shared: self.shared.clone(),
            poc_registry: self.poc_registry.clone(),
            session_mgr: self.session_mgr.clone(),
            ctrl: Arc::clone(&ctrl),
            poc_live_mdl: Arc::clone(&poc_live_mdl),
            current_db: None,
            collation_database: None,
            conn_db: None,
            raw_user: info.user.clone(),
            peer_host: host.to_owned(),
            peer_port: port.to_owned(),
            user: format!("{}@{host}", info.user),
            current_user: format!("{auth_user}@{auth_host}"),
            auth_user: auth_user.clone(),
            auth_host: auth_host.clone(),
            active_roles: active_roles.clone(),
            privilege_manager: privilege_manager.clone(),
            connection_id: info.connection_id,
            charset: charset.to_owned(),
            collation: collation.to_owned(),
            results_charset: Some(charset.to_owned()),
            stmts: HashMap::new(),
            warnings: Vec::new(),
            default_vars: None,
            // Go's `session.SetCollation` at the handshake (`SetSystemVarWithoutValidation`).
            session_values: router::sync::SET_NAMES_VARIABLES
                .iter()
                .map(|v| ((*v).to_owned(), Some(charset.to_owned())))
                .chain([(
                    "collation_connection".to_owned(),
                    Some(collation.to_owned()),
                )])
                .collect(),
            globals: self.new_globals.clone(),
            tidb_table: self.tidb_table.clone(),
            upgrade_guard: self.effective_upgrade_guard(),
            default_vars_loaded: false,
            timer: Timer::default(),
            mdl: None,
            stmt: StmtMetrics::default(),
            prev_stmt: router::LastStmtInfo::default(),
            set_applied: 0,
            txn: None,
            new_in_txn: false,
            prepare_text_failed: false,
            reopen: Reopen {
                factory: self.clone(),
                info: info.clone(),
            },
        };
        let router = if self.new_stack != NewStackMode::Off {
            let domain = self.shared.domain.clone();
            let mut new = Box::new(router::newstack::NewSession::with_globals(
                domain,
                self.new_store.clone(),
                self.shared.kv.exec_pool(),
                // Without a loader the cache is never built: the global values are unknown,
                // so the router keeps the session on the PoC.
                self.new_globals
                    .clone()
                    .unwrap_or_else(|| Arc::new(tidb_systable::sysvar_cache::SysVarCache::new())),
                self.tidb_table.clone(),
            ));
            new.set_min_start_ts_tracker(
                self.shared
                    .domain
                    .as_ref()
                    .map(|d| Arc::clone(d.min_start_ts_tracker())),
            );
            {
                let ns = router::NewStack::session_mut(&mut *new);
                ns.vars_mut().connection_id = info.connection_id;
                ns.vars_mut().port = port.to_owned();
                ns.bind_conn_control(
                    Arc::clone(&ctrl.killer),
                    ctrl.kill_cancel.clone(),
                    self.session_mgr
                        .clone()
                        .map(|m| m as Arc<dyn SessionManager>),
                    Arc::clone(&ctrl.process_info),
                );
                ns.set_ddl_owner_fn(
                    self.shared
                        .domain
                        .as_ref()
                        .and_then(|d| d.info_syncer())
                        .map(|i| i.ddl_owner_fn()),
                );
                bind_new_session_identity(
                    ns,
                    &info.user,
                    host,
                    auth_user,
                    auth_host,
                    active_roles,
                    privilege_manager,
                );
            }
            let mut r = Router::new(self.new_stack, new, &state.poc_values());
            r.set_connection_id(state.connection_id);
            r.set_upgrade_guard(self.effective_upgrade_guard());
            *ctrl.live_mdl_slots.write() =
                vec![poc_live_mdl, r.new_stack().session().vars().live_mdl_slot()];
            Some(Box::new(r))
        } else {
            *ctrl.live_mdl_slots.write() = vec![poc_live_mdl];
            None
        };
        Ok(Session { state, router })
    }
}

/// Copies authenticated user identity and active roles onto the new-stack session unconditionally
/// (even when no cluster `PrivilegeManager` is loaded), then attaches `privilege_manager` if
/// present. Without setting `user` unconditionally, `USER()` / `CURRENT_USER()` fail with
/// `"Missing session variable when eval builtin"` when privileges are disabled.
pub(crate) fn bind_new_session_identity(
    ns: &mut tidb_session::Session,
    username: &str,
    hostname: &str,
    auth_username: String,
    auth_hostname: String,
    active_roles: Vec<tidb_parser::auth::RoleIdentity>,
    privilege_manager: Option<tidb_privilege::PrivilegeManagerRef>,
) {
    ns.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: username.to_owned(),
        hostname: hostname.to_owned(),
        auth_username,
        auth_hostname,
        ..Default::default()
    });
    ns.vars_mut().active_roles = active_roles;
    if let Some(pm) = privilege_manager {
        ns.set_privilege_manager(Some(pm));
    }
}

impl Drop for PocState {
    fn drop(&mut self) {
        drop(self.txn.take());
        router::trace::forget(self.connection_id);
    }
}

/// RAII guard temporarily taking [`Session::router`] onto the stack and returning it
/// unconditionally on drop (including async future cancellation at any `.await` point or unwind),
/// preventing permanent router loss (`#542`).
struct RouterGuard<'a> {
    slot: &'a mut Option<Box<Router>>,
    router: Option<Box<Router>>,
}

impl<'a> RouterGuard<'a> {
    fn take(slot: &'a mut Option<Box<Router>>) -> Option<Self> {
        let router = slot.take()?;
        Some(Self {
            slot,
            router: Some(router),
        })
    }
}

impl Deref for RouterGuard<'_> {
    type Target = Router;

    fn deref(&self) -> &Self::Target {
        self.router
            .as_deref()
            .expect("RouterGuard holds router until drop")
    }
}

impl DerefMut for RouterGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.router
            .as_deref_mut()
            .expect("RouterGuard holds router until drop")
    }
}

impl Drop for RouterGuard<'_> {
    fn drop(&mut self) {
        if self.slot.is_none() {
            *self.slot = self.router.take();
        }
    }
}

/// One client connection's session.
pub struct Session {
    state: PocState,
    /// The router between the PoC and the ported stack (`--new-stack=fallback|strict`); `None` with `off`.
    router: Option<Box<Router>>,
}

/// Inner PoC session state, split from `Session::router` so [`RouterGuard`] can lend `&mut PocState`
/// across `.await` points without losing the router if a future is dropped mid-execution.
struct PocState {
    shared: Arc<Shared>,
    poc_registry: Option<Arc<PocRegistry>>,
    session_mgr: Option<Arc<ServerSessionManager>>,
    ctrl: Arc<ConnControl>,
    /// Live MDL state slot for PoC explicit read-only transactions (`#549` #1),
    /// exposed via `ctrl.live_mdl_slots` to `ServerSessionManager::check_old_running_txn`.
    poc_live_mdl: Arc<parking_lot::Mutex<SessionMdlState>>,
    /// Current database as given to `USE` (Go `CurrentDB`).
    current_db: Option<String>,
    /// The `collation_database` the last successful `USE` set (Go `executeUse`), `None`
    /// before any: the session keeps the global value.
    collation_database: Option<String>,
    /// The connection's database (Go `clientConn.dbname`): set only by the handshake and
    /// `COM_INIT_DB` when their `USE` succeeds (`conn.go:641, 1502`), never by a SQL `USE`.
    /// `COM_RESET_CONNECTION` restores this one (`conn.go:2693-2694`).
    conn_db: Option<String>,
    /// Raw MySQL login username (Go `ProcessInfo.User` / `UserIdentity.Username`).
    raw_user: String,
    peer_host: String,
    peer_port: String,
    user: String,
    current_user: String,
    auth_user: String,
    auth_host: String,
    active_roles: Vec<tidb_parser::auth::RoleIdentity>,
    privilege_manager: Option<tidb_privilege::PrivilegeManagerRef>,
    connection_id: u64,
    /// `SET NAMES` charset / collation (`character_set_client`/`connection`).
    charset: String,
    collation: String,
    /// `@@character_set_results` (`None` = NULL: columns keep their own charset).
    results_charset: Option<String>,
    /// The previous statement's state as the router last handed it over (VS1 plan §4.5):
    /// what `@@last_plan_from_cache` and `@@last_plan_from_binding` read.
    prev_stmt: router::LastStmtInfo,
    /// Prepared statements by id.
    stmts: HashMap<u32, PocStmt>,
    /// The warnings of the statement the prototype ran last (Go's `StmtCtx` warnings): the
    /// plan cache's `skip prepared plan-cache` warning (#512, [`plan_cache`]) is the only
    /// one the prototype reports. Cleared when a statement other than SHOW WARNINGS / SHOW
    /// ERRORS starts, as Go's `ResetContextOfStmt` does.
    warnings: Vec<SQLWarn>,
    /// The prototype's session variables, over the cluster's global values (Go's default
    /// variables until the sysvar cache is built): with `--new-stack=off` (no router, no new
    /// session), the input of a PREPARE's plan-cache decision ([`plan_cache`]); in every
    /// mode, the session variables the prototype's `SET` validates its values against and
    /// writes them into, and the ones `@@name` reads ([`constant`]). Made at the first
    /// statement that needs them.
    default_vars: Option<Box<tidb_sessionctx::variable::session::SessionVars>>,
    /// The session values the prototype gave its session variables (the handshake's charset,
    /// the `SET`s it accepted), in order, last write per variable: `default_session` writes
    /// them again (Go's `SetSystemVarWithoutValidation`) when it makes `default_vars` anew
    /// once the cluster's global values are loaded. `None`: the variable's global value
    /// (`SET x = DEFAULT`, Go's `getVarValue`), read again from the cluster's globals then.
    session_values: Vec<SessionValue>,
    /// The sysvar cache `default_vars` takes the cluster's global values from (the
    /// factory's; D06.5 spec §8).
    globals: Option<Arc<tidb_systable::sysvar_cache::SysVarCache>>,
    /// Shared snapshot of `mysql.tidb` (`tidb_gc_*`), updated alongside `globals`.
    tidb_table: Option<Arc<parking_lot::RwLock<HashMap<String, String>>>>,
    /// Shared D06.5 Part 2d L2/L4 node-level refusal admission gate.
    upgrade_guard: Option<Arc<tidb_domain::UpgradeGuard>>,
    /// `default_vars` holds the cluster's global values (not the compiled defaults).
    default_vars_loaded: bool,
    /// Phase timing (`timing`), off by default.
    timer: Timer,
    /// Metadata-lock entry of the current synced statement, released once its response has
    /// been written (`command_done`).
    mdl: Option<StmtGuard>,
    /// Prometheus bookkeeping of the statement in flight.
    stmt: StmtMetrics,
    /// How many assignments of the current statement's `SET` were applied (`run_set`); 0 for
    /// any other statement.
    set_applied: usize,
    /// How to open this session anew (`COM_RESET_CONNECTION`).
    reopen: Reopen,
    /// The read-only transaction the session is in (`BEGIN`, or `autocommit = 0` after a
    /// statement took a start ts; Go's `InTxn`), D05.4 spec §6.
    txn: Option<PocTxn>,
    /// Transient mirror of `Router`'s `new.session().vars().in_txn()` during a PoC-delegated
    /// statement (`SET`, `SHOW WARNINGS`) so `PocState::set` enforces MySQL `1568` and avoids
    /// advancing `tx_isolation_one_shot` while a new-stack transaction remains open.
    new_in_txn: bool,
    /// The current `COM_STMT_PREPARE` (`--new-stack=off`) failed in the parse of its text or
    /// the one-statement check ([`parse_prepare_bytes`]), before Go's `ResetContextOfStmt`.
    prepare_text_failed: bool,
}

/// What `COM_RESET_CONNECTION` opens a new session with (Go's `handleResetConnection` calls
/// `OpenCtx` with the connection's id, capability and collation, then
/// `AuthWithoutVerification` for the same user).
struct Reopen {
    factory: Factory,
    info: ConnectionInfo,
}

/// A statement the prototype prepared.
struct PocStmt {
    lowered: Arc<Lowered>,
    /// Go's `PlanCacheStmt.UncacheableReason` ([`plan_cache`]): warned on every EXECUTE.
    plan_cache_reason: String,
}

/// What the Go session metrics need to know about the statement in flight: its type and how
/// its time splits into parse / compile / execute (Go `SessionVars.DurationParse`,
/// `DurationCompile`, `GetExecuteDuration`), and whether it ran in a transaction that commits
/// (Go records `tidb_session_transaction_duration_seconds` when an autocommit transaction
/// commits; in Go v8.5.8, autocommit text MaxTS point gets activate `s.txn` with
/// `ConstantFuture(MaxUint64)` via `baseTxnContextProvider.GetSnapshotWithStmtReadTS`
/// (`pkg/sessiontxn/isolation/base.go:400-401, 183-184`) and commit in `autoCommitAfterStmt`
/// (`pkg/session/session.go:2164`), whereas prepared MaxTS point gets take `stmt.PointGet` +
/// `changeToInvalid()` (`session.go:2160-2162`) and do not commit).
#[derive(Default)]
struct StmtMetrics {
    /// A statement got past parsing; cleared once recorded.
    active: bool,
    stmt_type: Option<StmtType>,
    /// Session's last statement label (Go `SessionVars.StmtCtx.StmtType`), preserved across
    /// `COM_STMT_CLOSE`, `COM_QUIT`, `COM_PING`, parse errors, and unknown-stmt `EXECUTE`,
    /// and cleared on `ResetContextOfStmt` (e.g. `COM_STMT_PREPARE` after parse).
    last_sql_type: Option<StmtType>,
    show_warnings: bool,
    parse: Duration,
    /// Planning time (a `Cell`: `plan` takes `&self`).
    compile: Cell<Duration>,
    /// True for `COM_STMT_EXECUTE` (Go `stmt.PsStmt != nil`).
    prepared: bool,
    took_ts: bool,
    failed: bool,
    /// True when the new stack owns `tidb_session_compile_duration_seconds` for this command
    /// (either it already observed `compile_duration_scoped` or it failed before compile), so
    /// `StmtMetrics::finish` must not observe `compile_duration` a second time.
    skip_poc_compile_metric: bool,
}

impl StmtMetrics {
    /// A statement of type `t` starts executing after `parse` (`COM_QUERY`: parsing,
    /// `COM_STMT_EXECUTE`: decoding parameters, which Go does not count as parsing).
    fn start(&mut self, t: StmtType, parse: Duration) {
        if self.active {
            // Started already in this command: the VS1 router started it for a new-stack
            // fallback that already counted `statement_total`. Never the case with `--new-stack=off`.
            return;
        }
        *self = StmtMetrics {
            active: true,
            stmt_type: Some(t),
            last_sql_type: Some(t),
            parse,
            ..StmtMetrics::default()
        };
        tidb_metrics::statement(t);
    }

    /// Records statement metadata for a command handled on the new stack without double-counting
    /// `tidb_executor_statement_total` or `tidb_session_compile_duration_seconds` (which the new
    /// stack observes directly via `Compiler::compile` -> `count_stmt_node` and
    /// `Session::execute_stmt` -> `compile_duration_scoped`).
    fn start_new_stack(&mut self, t: StmtType, parse: Duration) {
        *self = StmtMetrics {
            active: true,
            stmt_type: Some(t),
            last_sql_type: Some(t),
            parse,
            skip_poc_compile_metric: true,
            ..StmtMetrics::default()
        };
    }

    /// Records statement metadata when a new-stack attempt fell back to the PoC after already
    /// emitting one or both of `statement_total` / `compile_duration_seconds`.
    fn start_fallback(
        &mut self,
        t: StmtType,
        parse: Duration,
        stmt_already_counted: bool,
        compile_already_recorded: bool,
    ) {
        *self = StmtMetrics {
            active: true,
            stmt_type: Some(t),
            last_sql_type: Some(t),
            parse,
            skip_poc_compile_metric: compile_already_recorded,
            ..StmtMetrics::default()
        };
        if !stmt_already_counted {
            tidb_metrics::statement(t);
        }
    }

    /// Starts a prepared `COM_STMT_EXECUTE` statement of type `t`.
    fn start_prepared(&mut self, t: StmtType, parse: Duration) {
        self.start(t, parse);
        self.prepared = true;
    }

    /// Records an autocommit MaxTS point get: Go activates & commits `s.txn` for text
    /// `COM_QUERY` point gets (`session.go:2164`, `base.go:400-401`) but takes the fast
    /// `PointGet` + `changeToInvalid()` path for prepared `COM_STMT_EXECUTE` (`session.go:2160-2162`).
    fn record_max_ts_point_get(&mut self) {
        if !self.prepared {
            self.took_ts = true;
        }
    }

    /// Session's last `StmtType` label for `clientConn.addMetrics` when `--new-stack=off`.
    pub(crate) fn last_sql_type(&self) -> Option<StmtType> {
        self.last_sql_type
    }

    /// The statement's response was written; `total` is the whole command (Go: total cost).
    fn finish(&mut self, total: Duration) {
        if !std::mem::take(&mut self.active) {
            return;
        }
        let compile = self.compile.get();
        if !self.skip_poc_compile_metric {
            tidb_metrics::compile_duration(compile);
        }
        tidb_metrics::execute_duration(total.saturating_sub(self.parse + compile));
        if self.took_ts && !self.failed {
            tidb_metrics::transaction(total.saturating_sub(self.parse), true);
        }
        if total >= tidb_metrics::SLOW_THRESHOLD {
            tidb_metrics::slow_query(total);
        }
    }
}

/// Go `ast.GetStmtLabel`.
pub(crate) fn stmt_type(stmt: &Statement) -> StmtType {
    match stmt {
        Statement::Select(_) => StmtType::Select,
        Statement::Use(_) => StmtType::Use,
        Statement::Set(_) => StmtType::Set,
        Statement::Begin(_) => StmtType::Begin,
        Statement::Commit => StmtType::Commit,
        Statement::Rollback => StmtType::Rollback,
        Statement::ShowWarnings { .. } | Statement::ShowVariables { .. } => StmtType::Show,
        Statement::Kill(_) => StmtType::Other,
    }
}

/// The executors Go's builder counts in `tidb_executor_expensive_total` for this plan: the root
/// aggregation (`HashAgg` with GROUP BY, `StreamAgg` for a scalar aggregate over a pushed
/// partial one, as Go plans the sysbench statements) and the root sort (`TopN` with a limit).
fn count_expensive(plan: &tidb_sql::Plan) {
    if let Some(agg) = &plan.agg {
        tidb_metrics::expensive(if agg.group_by.is_empty() {
            ExpensiveExec::StreamAgg
        } else {
            ExpensiveExec::HashAgg
        });
    }
    if !plan.sort.is_empty() {
        tidb_metrics::expensive(if plan.limit.is_some() {
            ExpensiveExec::TopN
        } else {
            ExpensiveExec::Sort
        });
    }
}

trait KvSqlError {
    fn into_sql_error(self) -> SqlError;
}

impl KvSqlError for poc_kv::Error {
    fn into_sql_error(self) -> SqlError {
        match self.as_tidb_error() {
            Some(err) => SqlError::from_tidb_error(err),
            None => SqlError::unknown(self.to_string()),
        }
    }
}

impl KvSqlError for tidb_meta::Error {
    fn into_sql_error(self) -> SqlError {
        match self.as_kv_error().and_then(poc_kv::Error::as_tidb_error) {
            Some(err) => SqlError::from_tidb_error(err),
            None => SqlError::unknown(self.to_string()),
        }
    }
}

fn kv_error(e: impl KvSqlError) -> SqlError {
    e.into_sql_error()
}

/// The read ts of a statement the prototype reads at ([`Session::read_at`]).
enum ReadTs {
    /// An autocommit statement's start ts, requested before planning and waited for after.
    Future(TsFuture),
    /// A transaction's read ts (D05.4 spec §6.4), already known.
    At(u64),
}

/// A start timestamp requested from PD ahead of the point where it is needed (Go's
/// `txnFuture`): the request is sent when this is created.
struct TsFuture(poc_kv::TsFuture);

impl TsFuture {
    fn request(kv: &KvClient) -> TsFuture {
        TsFuture(kv.ts_future())
    }

    async fn wait(self) -> Result<u64, SqlError> {
        self.0.wait().await.map_err(kv_error)
    }
}

/// `?` in a `COM_QUERY` statement.
pub(crate) fn param_in_query() -> SqlError {
    SqlError::new(
        1064,
        "You have an error in your SQL syntax; '?' is only allowed in prepared statements",
    )
}

/// Whether running the statement will need a start timestamp (a SELECT that reads a table).
fn needs_ts(lowered: &Lowered) -> bool {
    matches!(&lowered.stmt, Statement::Select(sel) if sel.from.is_some())
}

/// Whether the plan is an autocommit point get that reads at MaxTS (Go:
/// `IsPointGetWithPKOrUniqueKeyByAutoCommit`): a handle point get with nothing on top, not
/// on a cached table. Every statement here is autocommit.
fn max_ts_point_get(plan: &tidb_sql::Plan) -> bool {
    matches!(plan.source, tidb_sql::plan::Source::PointGet { .. })
        && plan.agg.is_none()
        && plan.sort.is_empty()
        && plan.limit.is_none()
        && plan.table.cache_table_status == 0
}

fn ok() -> Response {
    Response::Ok(OkInfo::default())
}

/// The 1792 of a write or a locking read in a transaction (or with `autocommit = 0`) on the
/// read-only node (N11 D8, approved in #146; D05.4 spec §6.2): Go's
/// `ErrCantExecuteInReadOnlyTransaction` code, message and SQLSTATE `25006`. Go defines the
/// code but never raises it, so no Go error class registers it and `terror.ToSQLError` would
/// send a TiDB error with it as 1105; like a boundary stub's 1235, it is tidb-rs's own error
/// and goes to the client as a MySQL error (Go's `writeError` sends a `*mysql.SQLError` as is).
// glue: N11 D8 (writes and locking reads in a transaction are rejected), the client error
pub(crate) fn read_only_txn_error() -> SqlError {
    let code = tidb_base::mysql::ErrCantExecuteInReadOnlyTransaction;
    // Go's `mysql.NewErr(mysql.ErrCantExecuteInReadOnlyTransaction)`.
    let m = tidb_base::mysql::new_err(code, vec![]);
    SqlError::new(m.code, String::from_utf8_lossy(&m.message).into_owned())
}

/// Go's `SetExecutor.setCharset(cs, co, isSetName)` (`set.go:257`) for `SET NAMES` and
/// `SET CHARACTER SET` on the prototype: `cs` is the charset the parser already checked
/// (`CharsetName`: `SET NAMES nosuch` is the parser's 1115) or `None` for DEFAULT
/// (`mysql.DefaultCharset`), `co` the `COLLATE` name. Without a collation, utf8mb4 takes the
/// session's `default_collation_for_utf8mb4` and any other charset its default collation.
/// A collation is looked up as Go's `collate.GetCollationByName` does (1273 for an unknown
/// one) and must belong to `cs` (`ErrCollationCharsetMismatch`, 1253). Returns the charset,
/// the collation and the variables Go then writes with `SessionVars.SetSystemVar`.
// glue: SetExecutor.setCharset (D12.12) on the prototype's SET NAMES / SET CHARACTER SET
fn set_charset(
    vars: &mut tidb_sessionctx::variable::session::SessionVars,
    cs: Option<&str>,
    co: Option<&str>,
    is_set_name: bool,
) -> Result<(String, String, Vec<VarWrite>), SqlError> {
    let err = |e: tidb_base::Error| router::sql_error(&e);
    let cs = cs.unwrap_or(tidb_base::mysql::DefaultCharset).to_owned();
    let co = match co.filter(|c| !c.is_empty()) {
        None if cs == tidb_base::mysql::UTF8MB4Charset => {
            vars.default_collation_for_utf8mb4.clone()
        }
        None => tidb_parser::gocharset::get_default_collation(&cs).map_err(err)?,
        Some(co) => {
            let coll = tidb_types::collate::get_collation_by_name(co).map_err(err)?;
            if coll.charset_name != cs {
                return Err(err(tidb_parser::gocharset::ErrCollationCharsetMismatch
                    .gen_with_stack_by_args(tidb_base::go_args![
                        coll.name.clone(),
                        cs
                    ])));
            }
            coll.name.clone()
        }
    };
    let mut writes = Vec::new();
    if is_set_name {
        for v in router::sync::SET_NAMES_VARIABLES {
            writes.push(VarWrite::Checked(v, cs.clone()));
        }
        writes.push(VarWrite::Checked("collation_connection", co.clone()));
        return Ok((cs, co, writes));
    }
    // Set charset statement, see also https://dev.mysql.com/doc/refman/8.0/en/set-character-set.html.
    for v in router::sync::SET_CHARSET_VARIABLES {
        writes.push(VarWrite::Checked(v, cs.clone()));
    }
    let cs_db = vars
        .get_global_system_var("character_set_database")
        .map_err(err)?;
    let co_db = vars
        .get_global_system_var("collation_database")
        .map_err(err)?;
    writes.push(VarWrite::Checked("character_set_connection", cs_db));
    writes.push(VarWrite::Checked("collation_connection", co_db));
    Ok((cs, co, writes))
}

/// The charsets the prototype converts results to (`SET NAMES`, `SET CHARACTER SET`): any
/// other charset Go knows is not supported.
fn prototype_charset(cs: &str) -> bool {
    matches!(
        cs,
        "utf8mb4" | "utf8" | "binary" | "latin1" | "ascii" | "gbk"
    )
}

/// Whether the prototype can execute statements with `value` as the session value of `name`
/// (a variable it reads): the same limits as its own `SET` (`check_set`): no
/// `PAD_CHAR_TO_FULL_LENGTH` in `sql_mode`, and only the charsets it converts results to
/// ([`prototype_charset`]) as the client, connection and results charset.
// glue: the PoC's limits on a session value written back from the new stack (specs/D12.12-set §3.3)
fn honours_session_value(name: &str, value: &str) -> bool {
    match name {
        "sql_mode" => !value
            .to_ascii_uppercase()
            .contains("PAD_CHAR_TO_FULL_LENGTH"),
        "character_set_client" | "character_set_connection" | "character_set_results" => {
            value.is_empty() || prototype_charset(value)
        }
        _ => true,
    }
}

/// Session variables the prototype accepts in a session `SET` and keeps in its session
/// variables (so `@@name` reads them back) without anything else to do: they are provably
/// result-neutral for anything this node executes on the PoC path, and the router syncs them
/// into the new session ([`router::sync::SYNCED_SYSVARS`]), which applies them with Go's
/// semantics.
const IGNORED_SYSVARS: &[&str] = &[
    "wait_timeout",
    "interactive_timeout",
    "net_write_timeout",
    "net_read_timeout",
    "transaction_isolation",
    "tx_isolation",
    "tx_isolation_one_shot",
    "transaction_read_only",
    "tx_read_only",
    "time_zone",
    "timestamp",
    "default_week_format",
    "tidb_sysdate_is_now",
    "max_execution_time",
    // Connect-time SETs of drivers and pools (#505). Only DML/DDL or unported functions read these.
    "sql_safe_updates",
    "foreign_key_checks",
    "unique_checks",
    "innodb_lock_wait_timeout",
    "group_concat_max_len",
    // DML/DDL-only sysvars (#606). Read-only PoC paths never execute DML/DDL; Router syncs into NewSession.
    "auto_increment_increment",
    "auto_increment_offset",
    "tidb_batch_pending_tiflash_count",
    // Go reads these two only for a new database's default charset and collation
    // (`ddl/executor.go:217-221`); each one's `SetSession` sets the other
    // (`sysvar.go:1744-1749,1916-1922`).
    "character_set_server",
    "collation_server",
    // Safe/validated switches explicitly allowed on PoC and synced into the new session (#541, #542).
    "cte_max_recursion_depth",
    "block_encryption_mode",
    "div_precision_increment",
    "tidb_enable_noop_functions",
    "tidb_enable_parallel_apply",
    "tidb_enable_parallel_hashagg_spill",
    "tidb_enable_pipelined_window_function",
    "tidb_executor_concurrency",
    "tidb_hashagg_final_concurrency",
    "tidb_hashagg_partial_concurrency",
    "tidb_opt_advanced_join_hint",
    "tidb_opt_derive_topn",
    "tidb_opt_force_inline_cte",
    // A plan choice of the new stack's planner (partial-order TopN over an index prefix,
    // rank top-n); the TopN's result is the same, and the prototype plans no TopN this way.
    "tidb_opt_partial_ordered_index_for_topn",
    "tidb_window_concurrency",
    "windowing_use_high_precision",
    "tidb_skip_isolation_level_check",
    "tidb_enable_plan_cache_for_param_limit",
    "tidb_enable_prepared_plan_cache",
    "tidb_ignore_prepared_cache_close_stmt",
    "tidb_mem_quota_query",
    "tidb_adaptive_closest_read_threshold",
    "tidb_partition_prune_mode",
    "tidb_skip_missing_partition_stats",
    "tidb_opt_fix_control",
    "tidb_enable_plan_cache_for_subquery",
    "tidb_enable_inl_join_inner_multi_pattern",
    "tidb_enable_new_only_full_group_by_check",
    // Read by the connection, not by a statement: the multi-statement check of `COM_QUERY`
    // (`conn.go` `handleQuery`) reads the session's `MultiStatementMode`, which the server
    // driver takes from the new session, or from the prototype's `SessionVars` without one.
    "tidb_multi_statement_mode",
    // The seeds of `RAND()`'s session generator (`SessionVars.Rng`): the `SetSession` hooks
    // reseed it in the new session, whose `RAND()` reads it. The prototype has no `RAND()`
    // (1235), so its own generator is never read.
    "rand_seed1",
    "rand_seed2",
];

/// Go's `TryAddExtraLimit` (`planner/core/preprocess.go:84-123`) for the `SHOW` statements the
/// prototype and the router answer themselves that are in `ShowStmt.NeedLimitRSRow`
/// (`parser/ast/dml.go:3573-3603`: `SHOW WARNINGS`, `SHOW VARIABLES`; not `SHOW ERRORS`, see
/// [`apply_select_limit_to_show_warnings`]): with `sql_select_limit` set, Go plans a
/// `Limit` of that many rows over the show executor (`buildShow`, `planbuilder.go:3814-3818`),
/// which keeps the first `select_limit` rows. The column lengths stay the ones the show
/// executor widened over all its rows (`ShowExec.Next`).
// glue: the Limit TryAddExtraLimit puts over the prototype's and the router's SHOW
pub(crate) fn apply_select_limit_to_show(rs: &mut ResultSet, select_limit: u64) {
    if select_limit != u64::MAX {
        rs.rows
            .truncate(usize::try_from(select_limit).unwrap_or(usize::MAX));
    }
}

/// [`apply_select_limit_to_show`] for `SHOW WARNINGS` (`errors` false) and `SHOW ERRORS`
/// (`errors` true): `NeedLimitRSRow` lists `ShowWarnings` but not `ShowErrors`
/// (`parser/ast/dml.go:3577`, `:3600`), so `TryAddExtraLimit` (`preprocess.go:101`) adds no
/// `Limit` to `SHOW ERRORS`, which keeps all its rows.
// glue: the Limit TryAddExtraLimit puts over SHOW WARNINGS (none over SHOW ERRORS)
pub(crate) fn apply_select_limit_to_show_warnings(
    rs: &mut ResultSet,
    errors: bool,
    select_limit: u64,
) {
    if !errors {
        apply_select_limit_to_show(rs, select_limit);
    }
}

/// The prototype answers no `SELECT` while `sql_select_limit` is set: Go adds `LIMIT
/// <sql_select_limit>` to a `SELECT` without one (`TryAddExtraLimit`) and drops a point-get plan
/// with the warning `sql_select_limit is set, so point get plan is not activated`
/// (`TryFastPlan`, `point_get_plan.go:956-960`); the prototype does neither, so it says so
/// instead of returning more rows than Go or missing the warning. The new stack ports both.
// glue: boundary of the prototype's SELECT (TryAddExtraLimit / TryFastPlan are ported on the new
// stack only); goes away with the prototype's SELECT path
pub(crate) fn prototype_select_limit_fence(select_limit: u64) -> Result<(), SqlError> {
    if select_limit == u64::MAX {
        Ok(())
    } else {
        Err(SqlError::not_supported(
            "sql_select_limit on a statement the prototype runs",
        ))
    }
}

/// Wire OK/EOF warning count for a finished statement (`StmtCtx.WarningCount()`,
/// `stmtctx.go:1110-1115`): returns `0` inside `SHOW WARNINGS` / `SHOW ERRORS`
/// (`sc.InShowWarning`), while preserving the warning rows and `@@warning_count`.
pub(crate) fn stmt_wire_warning_count(show_warnings: bool, warnings_len: usize) -> u16 {
    if show_warnings {
        0
    } else {
        u16::try_from(warnings_len).unwrap_or(u16::MAX)
    }
}

impl PocState {
    fn check_killed(&self) -> Result<(), SqlError> {
        self.ctrl
            .killer
            .handle_signal()
            .map_err(|err| SqlError::from_tidb_error(&err))
    }

    fn exec_ctx(&self, schema_version: i64) -> ExecContext {
        ExecContext {
            dag: self.shared.dag.clone(),
            schema_version,
            killer: Some(Arc::clone(&self.ctrl.killer)),
            kill_cancel: Some(self.ctrl.kill_cancel.clone()),
        }
    }

    fn current_max_execution_time_ms(&self) -> u64 {
        if let Some(dv) = &self.default_vars {
            return dv.get_max_execution_time();
        }
        if let Some((_, val)) = self
            .session_values
            .iter()
            .rev()
            .find(|(k, _)| k == "max_execution_time")
            && let Some(v) = val
        {
            return v.parse::<u64>().unwrap_or(0);
        }
        if let Some(cache) = &self.globals
            && !cache.needs_rebuild()
            && let Ok(v) = cache.global_var("max_execution_time")
        {
            return v.parse::<u64>().unwrap_or(0);
        }
        0
    }

    #[allow(clippy::too_many_arguments)]
    fn update_process_info(
        &self,
        sql: &str,
        command: u8,
        state_flags: u16,
        redact_sql: &str,
        session_alias: &str,
        txn_start_ts: u64,
        txn_create_time: Option<SystemTime>,
        max_execution_time: u64,
    ) {
        let oom_alarm_variables_info = self
            .default_vars
            .as_deref()
            .map(|v| OOMAlarmVariablesInfo {
                session_analyze_version: v.analyze_version as isize,
                session_enabled_rate_limit_action: v.enabled_rate_limit_action,
                session_mem_quota_query: v.mem_quota_query,
            })
            .unwrap_or_default();
        store_process_info_entry(
            &self.ctrl,
            &self.raw_user,
            &self.peer_host,
            &self.peer_port,
            self.current_db.as_deref().unwrap_or_default(),
            sql,
            command,
            state_flags,
            redact_sql,
            session_alias,
            txn_start_ts,
            txn_create_time,
            max_execution_time,
            oom_alarm_variables_info,
        );
    }

    fn mark_process_info_in_select(&self) {
        let max_exec = self.current_max_execution_time_ms();
        mark_process_info_in_select_entry(&self.ctrl, max_exec);
    }

    /// Syncs the prototype's live connection fields (`connection_id`, `current_db`,
    /// `prev_stmt`) onto `default_vars` before reading system variables.
    fn sync_poc_context_to_default_vars(&mut self) -> Result<(), SqlError> {
        let connection_id = self.connection_id;
        let current_db = self.current_db.clone().unwrap_or_default();
        let collation_database = self.collation_database.clone();
        let prev_stmt = self.prev_stmt.clone();
        let vars = self.default_vars_mut()?;
        vars.connection_id = connection_id;
        vars.current_db = current_db;
        if let Some(co) = collation_database {
            tidb_executor::simple::set_use_db_collation(vars, &co)
                .map_err(|e| router::sql_error(&e))?;
        }
        prev_stmt.apply_to(vars);
        Ok(())
    }

    /// A SELECT without FROM ([`constant`]), over the prototype's session variables; the
    /// warnings it appends go to the statement's.
    fn const_select(&mut self, sel: &Select, params: &[Literal]) -> Result<ResultSet, SqlError> {
        self.sync_poc_context_to_default_vars()?;
        let vars = self
            .default_vars
            .as_deref_mut()
            .expect("made by default_vars_mut");
        let mut env = ConstEnv {
            server_version: &self.shared.server_version,
            current_db: self.current_db.as_deref(),
            user: &self.user,
            current_user: &self.current_user,
            connection_id: self.connection_id,
            have_ssl: if self.shared.tls_enabled {
                "YES"
            } else {
                "DISABLED"
            },
            vars,
            warnings: &mut self.warnings,
        };
        env.select(sel, params)
    }

    /// `SHOW [GLOBAL|SESSION] VARIABLES [LIKE ... | WHERE ...]` over live `SessionVars` and
    /// cluster globals.
    fn show_variables_stmt(
        &mut self,
        global: bool,
        like: Option<&tidb_sql::ir::ShowExpr>,
        where_: Option<&tidb_sql::ir::ShowExpr>,
        params: &[Literal],
    ) -> Result<ResultSet, SqlError> {
        self.sync_poc_context_to_default_vars()?;
        let vars = self
            .default_vars
            .as_deref_mut()
            .expect("made by default_vars_mut");
        let have_ssl = if self.shared.tls_enabled {
            "YES"
        } else {
            "DISABLED"
        };
        let mut rs = show::show_variables(
            vars,
            global,
            like,
            where_,
            params,
            &self.shared.server_version,
            have_ssl,
            &mut self.warnings,
        )?;
        for c in &mut rs.columns {
            apply_result_charset(c, self.results_charset.as_deref());
        }
        Ok(rs)
    }

    /// Whether statements may currently run on the cached synced schema (no early TSO is
    /// requested then, including after lease expiry while registered or during a PD/etcd
    /// outage so autocommit MaxTS point gets match Go's read path without spawning TSO
    /// requests; returns `false` after self-deregistration while PD/etcd is healthy).
    fn synced_mode(&self) -> bool {
        self.poc_registry
            .as_ref()
            .is_some_and(|r| r.admissible() || r.can_serve_cached_read())
    }

    /// The schema to resolve names with: the synced/cached one (matching Go `do.InfoSchema()`),
    /// else the one visible at a fresh TSO when schema sync is off, not yet initialized, or
    /// self-deregistered while PD/etcd is healthy.
    async fn name_schema(&mut self) -> Result<Arc<InfoSchema>, SqlError> {
        if let Some(reg) = self.poc_registry.as_ref()
            && let Some(is) = reg.schema_for_name_resolution(&self.shared.schema).await
        {
            return Ok(is);
        }
        Ok(self.begin_read().await?.1)
    }

    fn track_start_ts(&self, start_ts: u64) -> Option<StartTsGuard> {
        self.shared
            .domain
            .as_ref()
            .and_then(|d| d.min_start_ts_tracker().register(start_ts))
    }

    fn register_txn_mdl(&self) -> Option<TxnMdlGuard> {
        self.poc_registry.as_ref().map(|r| r.register_txn_mdl())
    }

    fn enable_mdl(&self) -> bool {
        tidb_sessionctx::variable::tidb_vars::EnableMDL.load(Ordering::SeqCst)
    }

    /// A start timestamp and the schema visible at it.
    async fn begin_read(&mut self) -> Result<(u64, Arc<InfoSchema>), SqlError> {
        let ts = self.shared.kv.current_ts().await.map_err(kv_error)?;
        self.timer.mark(Phase::Tso);
        let _ts_guard = self.track_start_ts(ts);
        let is = self
            .shared
            .schema
            .info_schema_at(ts)
            .await
            .map_err(kv_error)?;
        self.timer.mark(Phase::Schema);
        Ok((ts, is))
    }

    /// Runs a statement; the response carries the statement's warning count, as Go's OK / EOF
    /// packets do (`StmtCtx.WarningCount()`).
    async fn run(
        &mut self,
        lowered: &Lowered,
        params: &[Literal],
        ts: Option<TsFuture>,
    ) -> Result<Response, SqlError> {
        let mut r = self.run_stmt(lowered, params, ts).await;
        self.stmt.show_warnings = matches!(lowered.stmt, Statement::ShowWarnings { .. });
        let n = stmt_wire_warning_count(self.stmt.show_warnings, self.warnings.len());
        match &mut r {
            Ok(Response::ResultSet(rs)) => rs.warnings = n,
            Ok(Response::Encoded(rs)) => rs.warnings = n,
            Ok(Response::Ok(ok)) => ok.warnings = n,
            Err(_) => {}
        }
        r
    }

    /// A statement starts: Go's `ResetContextOfStmt` drops the previous statement's warnings,
    /// except for SHOW WARNINGS / SHOW ERRORS, which show them.
    fn reset_warnings(&mut self, stmt: &Statement) {
        if !matches!(stmt, Statement::ShowWarnings { .. }) {
            self.warnings.clear();
        }
    }

    async fn run_stmt(
        &mut self,
        lowered: &Lowered,
        params: &[Literal],
        ts: Option<TsFuture>,
    ) -> Result<Response, SqlError> {
        self.set_applied = 0;
        let res = match &lowered.stmt {
            Statement::Select(sel) => Box::pin(self.select(sel, params, ts))
                .await
                .map(Response::ResultSet),
            Statement::Use(db) => {
                // SQL `USE` changes only `current_db` (Go `CurrentDB`), not `conn_db` (Go
                // `cc.dbname`), and `run()` already records `StmtType::Use`.
                self.use_db_inner(db).await?;
                Ok(ok())
            }
            Statement::Set(assignments) => {
                self.set(assignments)?;
                Ok(ok())
            }
            Statement::Begin(b) => {
                Box::pin(self.begin(&b.mode, b.read_only)).await?;
                Ok(ok())
            }
            // Go's `executeCommit` / `executeRollback` and `autoCommitAfterStmt`: the
            // transaction ends; outside one nothing happens.
            Statement::Commit => {
                self.end_txn(TxnEnd::Commit);
                Ok(ok())
            }
            Statement::Rollback => {
                self.end_txn(TxnEnd::Rollback);
                Ok(ok())
            }
            Statement::ShowWarnings { errors } => {
                let mut rs = warnings_result_set(&self.warnings, *errors);
                apply_select_limit_to_show_warnings(
                    &mut rs,
                    *errors,
                    self.default_vars()?.select_limit,
                );
                for c in &mut rs.columns {
                    apply_result_charset(c, self.results_charset.as_deref());
                }
                Ok(Response::ResultSet(rs))
            }
            Statement::Kill(kill_ir) => {
                self.run_kill(kill_ir).await?;
                Ok(ok())
            }
            Statement::ShowVariables {
                global,
                like,
                where_,
            } => self
                .show_variables_stmt(*global, like.as_ref(), where_.as_ref(), params)
                .map(Response::ResultSet),
        };
        // Go's `finishStmt -> autoCommitAfterStmt`: any succeeding statement outside an active
        // transaction (`!InTxn()`) calls `CommitTxn`, which advances `tx_isolation_one_shot`
        // (`OneShotSet -> OneShotUse`, or consumes `OneShotUse -> OneShotDef`).
        if res.is_ok()
            && self.txn.is_none()
            && !self.new_in_txn
            && let Some(vars) = self.default_vars.as_deref_mut()
        {
            vars.set_txn_isolation_level_one_shot_state_for_next_txn();
        }
        res
    }

    async fn run_kill(&mut self, kill_ir: &KillIr) -> Result<(), SqlError> {
        let sm_dyn = self
            .session_mgr
            .as_deref()
            .map(|m| m as &dyn SessionManager);
        execute_poc_kill(
            kill_ir,
            self.connection_id,
            &self.raw_user,
            &self.peer_host,
            &self.active_roles,
            self.privilege_manager.as_deref(),
            sm_dyn,
            &self.ctrl.killer,
            &mut self.warnings,
        )
        .await
    }

    async fn select(
        &mut self,
        sel: &Select,
        params: &[Literal],
        ts: Option<TsFuture>,
    ) -> Result<ResultSet, SqlError> {
        self.check_killed()?;
        prototype_select_limit_fence(self.default_vars()?.select_limit)?;
        self.mark_process_info_in_select();
        if sel.from.is_none() {
            let mut rs = self.const_select(sel, params)?;
            for c in &mut rs.columns {
                apply_result_charset(c, self.results_charset.as_deref());
            }
            return Ok(rs);
        }
        // Constitution Art. 5 / D07.1-D2 (ruling R44): in a mixed cluster where a Go TiDB node
        // persisted `tidb_replica_read = 'learner'` (loaded with relaxed validation on session
        // connect), reject table reads with 1235 instead of silently reading the leader.
        // Constant SELECTs (`SELECT @@tidb_replica_read`) and `SET tidb_replica_read = '...'`
        // remain allowed so operators can inspect and recover the session.
        let read_opts = self.read_options()?;
        let (plan, rows) = if self.txn_context()? {
            self.txn_read(sel, params, &read_opts).await?
        } else {
            self.autocommit_read(sel, params, ts, &read_opts).await?
        };
        count_expensive(&plan);
        let rows = poc_executor::finish(&plan, rows, self.shared.dag.new_collation_enabled)?;
        self.timer.mark(Phase::Finish);
        let mut columns = plan.columns;
        for c in &mut columns {
            apply_result_charset(c, self.results_charset.as_deref());
        }
        Ok(ResultSet {
            columns,
            rows,
            warnings: 0,
        })
    }

    /// Builds PoC KV [`poc_kv::ReadOptions`] from the session's `tidb_replica_read`,
    /// `labels.zone`, and `tikv_client_read_timeout`.
    ///
    /// Reads `vars.replica_read` directly because `default_vars.stmt_ctx().is_read_only` is not
    /// set on the PoC path (every PoC `SELECT` is read-only).
    fn read_options(&mut self) -> Result<poc_kv::ReadOptions, SqlError> {
        let vars = self.default_vars()?;
        let zone = tidb_base::config::get_txn_scope_from_config();
        build_poc_read_options(vars, &zone)
    }

    /// A SELECT that reads a table as its own (autocommit) transaction: in synced mode with
    /// the synced schema; past schema-lease expiry while still registered or during a PD/etcd
    /// outage, autocommit MaxTS point gets keep serving on the cached schema (with an MDL
    /// entry while registered and self-deregistration fencing) until
    /// `SafePointCache::check_visibility` fails (~99s), matching Go v8.5.8 (owner decision
    /// 2026-12-02); self-deregistration while PD/etcd is healthy and non-MaxTS reads fall back
    /// to a fresh TSO with the schema visible there.
    async fn autocommit_read(
        &mut self,
        sel: &Select,
        params: &[Literal],
        ts: Option<TsFuture>,
        read_opts: &poc_kv::ReadOptions,
    ) -> Result<(tidb_sql::Plan, Vec<Vec<tidb_distsql::Datum>>), SqlError> {
        let mut ts = ts;
        if let Some(reg) = self.poc_registry.as_ref().map(Arc::clone) {
            if let Some(admission) = reg.admit(&self.shared.schema).await {
                // A TSO requested before admission (the node entered synced mode in between)
                // may predate the admitted schema's load; take a fresh one instead.
                ts = None;
                if let Some(done) =
                    Box::pin(self.synced_read(sel, params, admission, read_opts)).await?
                {
                    return Ok(done);
                }
            } else if let Some(admission) = reg.admit_cached(&self.shared.schema).await
                && let Some(done) =
                    Box::pin(self.cached_point_get_read(sel, params, admission, read_opts)).await?
            {
                return Ok(done);
            }
        }
        let ts = ts.unwrap_or_else(|| TsFuture::request(&self.shared.kv));
        let (plan, rows, _) =
            Box::pin(self.read_at(sel, params, ReadTs::Future(ts), None, read_opts)).await?;
        Ok((plan, rows))
    }

    /// Serves an autocommit MaxTS point get from a cached [`Admission`] when [`Registry::admit`]
    /// declined (schema lease expired while still registered, or PD/etcd-loss deregistration).
    ///
    /// Matches Go v8.5.8 (`optimistic.go:128-171`, `common_plans.go:1450-1495`): skips the
    /// schema-lease check while holding an MDL entry (when registered) and fencing against
    /// mid-query self-deregistration. Planning errors (`1146`/`1054`/`1142`) propagate directly
    /// rather than falling through to a PD TSO call. Returns `Ok(None)` for non-MaxTS plans or
    /// when self-deregistration invalidated the result.
    #[allow(clippy::type_complexity)]
    async fn cached_point_get_read(
        &mut self,
        sel: &Select,
        params: &[Literal],
        admission: Admission,
        read_opts: &poc_kv::ReadOptions,
    ) -> Result<Option<(tidb_sql::Plan, Vec<Vec<tidb_distsql::Datum>>)>, SqlError> {
        let Admission { schema, guard } = admission;
        let plan = self.plan(sel, &schema, params)?;
        if !max_ts_point_get(&plan) {
            return Ok(None);
        }
        self.stmt.record_max_ts_point_get();
        guard.set_tables(vec![plan.table.id]);
        self.timer.set_kind(Kind::of(&plan));
        self.timer.mark(Phase::Plan);
        let mut snapshot = self
            .shared
            .kv
            .latest_snapshot_with_options(read_opts.clone());
        let cx = self.exec_ctx(schema.version());
        let rows = poc_executor::read_source(&plan, &mut snapshot, &cx).await;
        self.timer.mark(Phase::KvRead);
        if matches!(guard.check_results(None).await, ResultCheck::Valid) {
            self.mdl = Some(guard);
            return Ok(Some((plan, rows?)));
        }
        Ok(None)
    }

    /// Whether the statement runs in a transaction (D05.4 spec §6): the session is in one, or
    /// `autocommit` is off (the statement starts one when it takes a read ts).
    fn txn_context(&mut self) -> Result<bool, SqlError> {
        if self.txn.is_some() {
            return Ok(true);
        }
        Ok(!self.default_vars_mut()?.is_autocommit())
    }

    /// A SELECT that reads a table in a transaction (D05.4 spec §6.4): at the transaction's
    /// read ts ([`txn::stmt_ts`]), with the schema visible at that ts and not the synced one;
    /// no metadata-lock entry (#549), while its `start_ts` is registered in `MinStartTsTracker`
    /// for `/tidb/server/minstartts/<ddl_id>` reporting (#550). Without a transaction
    /// (`autocommit = 0`) the statement starts one with the TSO it takes, once it has read: a
    /// statement that fails does not leave a transaction (spec §6.5, item 4).
    // glue: the read ts of GetStmtReadTS / ActivateTxn (D05.4 spec §6.1) on the prototype's read
    async fn txn_read(
        &mut self,
        sel: &Select,
        params: &[Literal],
        read_opts: &poc_kv::ReadOptions,
    ) -> Result<(tidb_sql::Plan, Vec<Vec<tidb_distsql::Datum>>), SqlError> {
        // `TxnCtx.CreateTime` of a lazy transaction: the context the statement entered.
        let created = Instant::now();
        let stmt_ts = txn::stmt_ts(self.txn.as_ref());
        let (read_ts, mut stmt_guard) = match stmt_ts {
            StmtTs::Start(ts) => (ts, None),
            StmtTs::Activate | StmtTs::NewTso => {
                let ts = TsFuture::request(&self.shared.kv).wait().await?;
                self.timer.mark(Phase::Tso);
                let g = self.track_start_ts(ts);
                (ts, g)
            }
        };
        self.check_killed()?;
        let known = self.txn.as_ref().and_then(|t| t.schema_at(read_ts));
        let (plan, rows, is) =
            Box::pin(self.read_at(sel, params, ReadTs::At(read_ts), known, read_opts)).await?;
        if stmt_ts == StmtTs::Activate {
            let vars = self.default_vars_mut()?;
            let mode = txn::lazy_txn_mode(&vars.txn_mode);
            let isolation = vars.isolation_level_for_new_txn();
            let mdl_guard = self.register_txn_mdl();
            let enable_mdl = self.enable_mdl();
            self.txn = Some(
                PocTxn::new(mode, &isolation, read_ts, created, stmt_guard.take()).with_mdl(
                    enable_mdl,
                    Arc::clone(&self.poc_live_mdl),
                    mdl_guard,
                ),
            );
        }
        if let Some(t) = &mut self.txn {
            t.lock_table(plan.table.id, is.version());
            t.read_with(read_ts, &is);
        }
        drop(stmt_guard);
        Ok((plan, rows))
    }

    /// `BEGIN` / `START TRANSACTION` (Go's `executeBegin` -> `EnterNewTxn` with
    /// `EnterNewTxnWithBeginStmt`): when `read_only` (`START TRANSACTION READ ONLY`), check
    /// `tidb_enable_noop_functions` before committing any active transaction (`OFF` returns
    /// 1235, `WARN` appends a 1235 warning, `ON` succeeds quietly); then the current
    /// transaction is committed (a read-only commit does nothing), and a new one takes its
    /// start ts now. `mode` is `BEGIN PESSIMISTIC` / `OPTIMISTIC`, empty for the session's
    /// `tidb_txn_mode`.
    // glue: executeBegin / OnInitialize(EnterNewTxnWithBeginStmt) (D05.4 spec §6.1) on the prototype
    async fn begin(&mut self, mode: &str, read_only: bool) -> Result<(), SqlError> {
        self.default_vars_mut()?;
        if read_only {
            let noop_mode = self
                .default_vars
                .as_deref()
                .expect("made by default_vars_mut")
                .noop_funcs_mode;
            if noop_mode != tidb_sessionctx::variable::varsutil::OnInt {
                let err = tidb_expression::errors::ErrFunctionsNoopImpl
                    .fast_gen_by_args(tidb_base::go_args!["READ ONLY".to_owned()]);
                if noop_mode == tidb_sessionctx::variable::varsutil::OffInt {
                    return Err(router::sql_error(&err));
                }
                self.warnings.push(SQLWarn {
                    level: tidb_base::contextutil::WarnLevelWarning.into(),
                    err,
                });
            }
        }
        // `CommitBeforeEnterNewTxn` (when an active transaction is committed here, consume its
        // one-shot isolation state before computing the new transaction's isolation level).
        if self.txn.is_some() {
            self.end_txn(TxnEnd::Commit);
            self.default_vars
                .as_deref_mut()
                .expect("made by default_vars_mut")
                .set_txn_isolation_level_one_shot_state_for_next_txn();
        }
        let vars = self
            .default_vars
            .as_deref()
            .expect("made by default_vars_mut");
        let mode = txn::begin_txn_mode(mode, &vars.txn_mode).to_owned();
        let isolation = vars.isolation_level_for_new_txn();
        let created = Instant::now();
        // `prepareTxnWithOracleTS` + `ActivateTxn`: a failure leaves no transaction (Go's
        // `EnterNewTxn` rolls back).
        let start_ts = TsFuture::request(&self.shared.kv).wait().await?;
        self.check_killed()?;
        self.timer.mark(Phase::Tso);
        let ts_guard = self.track_start_ts(start_ts);
        let mdl_guard = self.register_txn_mdl();
        let enable_mdl = self.enable_mdl();
        self.txn = Some(
            PocTxn::new(&mode, &isolation, start_ts, created, ts_guard).with_mdl(
                enable_mdl,
                Arc::clone(&self.poc_live_mdl),
                mdl_guard,
            ),
        );
        Ok(())
    }

    /// The session's transaction ends (`COMMIT`, `ROLLBACK`, `BEGIN`, `SET autocommit = 1`
    /// from off); nothing happens outside one.
    fn end_txn(&mut self, end: TxnEnd) {
        if let Some(t) = self.txn.take() {
            t.end(end);
        }
    }

    /// Whether the statement may run in a transaction, without making the session variables:
    /// only to skip the early TSO request of an autocommit statement (a transaction's
    /// statements take their own read ts); [`PocState::txn_context`] decides.
    fn maybe_in_txn(&self) -> bool {
        self.txn.is_some()
            || self
                .default_vars
                .as_ref()
                .is_some_and(|v| !v.is_autocommit())
    }

    /// The 1792 of `stmt` if it writes or takes locks in a transaction (D05.4 spec §6.2);
    /// checked after parsing, before the statement is lowered.
    fn txn_write_error(&mut self, stmt: &tidb_parser::ast::Stmt) -> Option<SqlError> {
        if !tidb_sql::ir::writes_in_txn(stmt) {
            return None;
        }
        // An error making the session variables is the statement's own error, reported when
        // it runs; only `autocommit` is read here.
        match self.txn_context() {
            Ok(true) => Some(read_only_txn_error()),
            Ok(false) | Err(_) => None,
        }
    }

    fn check_l3_table_incompat(&self, sel: &Select, is: &InfoSchema) -> Result<(), SqlError> {
        let Some(from) = &sel.from else {
            return Ok(());
        };
        let db = if from.schema.is_empty() {
            let Some(cur) = self.current_db.as_deref() else {
                return Ok(());
            };
            cur
        } else {
            from.schema.as_str()
        };
        let table = from.name.as_str();
        self.check_l3_table_by_name(db, table)
            .map_err(|e| router::sql_error(&e))?;
        if let Some(tbl) = is.table_by_name(db, table)
            && tbl.version > tidb_base::incompatible_metadata::MAX_SUPPORTED_TABLE_INFO_VERSION
        {
            let err = tidb_base::incompatible_metadata::incompatible_table_err(
                db,
                &tbl.name.o,
                Some(tbl.version),
                "",
            );
            return Err(router::sql_error(&err));
        }
        Ok(())
    }

    fn plan(
        &self,
        sel: &Select,
        is: &InfoSchema,
        params: &[Literal],
    ) -> Result<tidb_sql::Plan, SqlError> {
        let start = Instant::now();
        self.check_l3_table_incompat(sel, is)?;
        // Match Go's `preprocess -> build_logical_plan -> check_privilege` order:
        // 1. Preprocess R31 missing-table check (1142 before 1146).
        if let Some(pm) = &self.privilege_manager {
            privilege::check_poc_missing_table_privilege(
                pm.as_ref(),
                &self.active_roles,
                &self.auth_user,
                &self.auth_host,
                self.current_db.as_deref(),
                sel,
                is,
            )?;
        }
        // 2. Plan build (unknown columns, only_full_group_by, unsupported SQL errors come first).
        let plan = tidb_sql::plan_select(
            sel,
            is,
            PlanContext {
                current_db: self.current_db.as_deref(),
                params,
                describe_only: false,
            },
        );
        let compile = &self.stmt.compile;
        compile.set(compile.get() + start.elapsed());
        let plan = plan?;
        // 3. Post-build privilege verification (R29/R30/R32).
        if let Some(pm) = &self.privilege_manager {
            privilege::check_poc_select_privilege(
                pm.as_ref(),
                &self.active_roles,
                &self.auth_user,
                &self.auth_host,
                self.current_db.as_deref(),
                sel,
                is,
            )?;
        }
        Ok(plan)
    }

    /// Synced mode (ADR 0005): plan with the newest loaded schema, narrow the statement's
    /// metadata-lock entry to the table, and read at MaxTS (point gets) or at a fresh TSO.
    /// `None` if the node left sync before the read finished: the result may come from data
    /// two schema versions ahead, so it is discarded and the caller takes the fallback path.
    #[allow(clippy::type_complexity)]
    async fn synced_read(
        &mut self,
        sel: &Select,
        params: &[Literal],
        admission: Admission,
        read_opts: &poc_kv::ReadOptions,
    ) -> Result<Option<(tidb_sql::Plan, Vec<Vec<tidb_distsql::Datum>>)>, SqlError> {
        let Admission { schema, guard } = admission;
        let plan = self.plan(sel, &schema, params)?;
        guard.set_tables(vec![plan.table.id]);
        self.timer.set_kind(Kind::of(&plan));
        self.timer.mark(Phase::Plan);
        let (mut snapshot, start_ts, _ts_guard) = if max_ts_point_get(&plan) {
            self.stmt.record_max_ts_point_get();
            (
                self.shared
                    .kv
                    .latest_snapshot_with_options(read_opts.clone()),
                None,
                None,
            )
        } else {
            let start_ts = TsFuture::request(&self.shared.kv).wait().await?;
            self.check_killed()?;
            self.stmt.took_ts = true;
            self.timer.mark(Phase::Tso);
            let ts_guard = self.track_start_ts(start_ts);
            (
                self.shared
                    .kv
                    .snapshot_with_options(start_ts, read_opts.clone()),
                Some(start_ts),
                ts_guard,
            )
        };
        let cx = self.exec_ctx(schema.version());
        let rows = poc_executor::read_source(&plan, &mut snapshot, &cx).await;
        self.timer.mark(Phase::KvRead);
        // Fence against self-deregistration for all synced reads (`start_ts == None` skips
        // the schema-lease check per Go v8.5.8 while still discarding results if the node
        // self-deregistered while PD/etcd was healthy).
        match guard.check_results(start_ts).await {
            ResultCheck::Valid => {}
            ResultCheck::Fallback => return Ok(None),
            ResultCheck::SchemaChanged => {
                return Err(PocRegistry::schema_changed_error());
            }
        }
        self.mdl = Some(guard);
        Ok(Some((plan, rows?)))
    }

    /// The statement at `start_ts` with the schema visible there (ADR 0003): with `known`,
    /// the InfoSchema already found at `start_ts` (a transaction's, D05.4 spec §6.4);
    /// otherwise plan with the newest cached schema and read while checking, concurrently and
    /// at the same `start_ts`, that it is the one visible there, and if it is not, plan and
    /// read again with that one. Returns the plan, the source rows and the schema used.
    #[allow(clippy::type_complexity)]
    async fn read_at(
        &mut self,
        sel: &Select,
        params: &[Literal],
        ts: ReadTs,
        known: Option<Arc<InfoSchema>>,
        read_opts: &poc_kv::ReadOptions,
    ) -> Result<
        (
            tidb_sql::Plan,
            Vec<Vec<tidb_distsql::Datum>>,
            Arc<InfoSchema>,
        ),
        SqlError,
    > {
        if let Some(is) = known {
            let start_ts = self.wait_read_ts(ts).await?;
            self.check_killed()?;
            let _ts_guard = self.track_start_ts(start_ts);
            let plan = self.plan(sel, &is, params)?;
            if let Some(t) = &self.txn {
                t.lock_table(plan.table.id, is.version());
            }
            self.timer.set_kind(Kind::of(&plan));
            self.timer.mark(Phase::Plan);
            let rows = self.read_source(&plan, &is, start_ts, read_opts).await?;
            return Ok((plan, rows, is));
        }
        let mut stmt_guard = None;
        match Box::pin(self.optimistic_read(sel, params, ts, &mut stmt_guard, read_opts)).await? {
            Ok(done) => Ok(done),
            Err((start_ts, raw)) => {
                Box::pin(self.checked_read(sel, params, start_ts, raw, read_opts)).await
            }
        }
    }

    /// The read ts: a pending TSO is waited for (an autocommit statement's start ts, taken
    /// while it planned), a known one is used as it is.
    async fn wait_read_ts(&mut self, ts: ReadTs) -> Result<u64, SqlError> {
        match ts {
            ReadTs::At(ts) => Ok(ts),
            ReadTs::Future(f) => {
                let ts = f.wait().await?;
                self.stmt.took_ts = true;
                self.timer.mark(Phase::Tso);
                Ok(ts)
            }
        }
    }

    /// The source rows of `plan` (planned with `is`) at `start_ts`.
    async fn read_source(
        &mut self,
        plan: &tidb_sql::Plan,
        is: &InfoSchema,
        start_ts: u64,
        read_opts: &poc_kv::ReadOptions,
    ) -> Result<Vec<Vec<tidb_distsql::Datum>>, SqlError> {
        let mut snapshot = self
            .shared
            .kv
            .snapshot_with_options(start_ts, read_opts.clone());
        let cx = self.exec_ctx(is.version());
        let rows = poc_executor::read_source(plan, &mut snapshot, &cx).await;
        self.timer.mark(Phase::KvRead);
        rows
    }

    /// Plan with the newest cached schema and read at the read ts while checking,
    /// concurrently and at the same ts, that this schema is the one visible there. Returns the
    /// plan, source rows and schema if the check passed (read errors are returned only then),
    /// else `Err((read ts, raw version key if read))` for [`PocState::checked_read`].
    #[allow(clippy::type_complexity)]
    async fn optimistic_read(
        &mut self,
        sel: &Select,
        params: &[Literal],
        ts: ReadTs,
        stmt_guard: &mut Option<StartTsGuard>,
        read_opts: &poc_kv::ReadOptions,
    ) -> Result<
        Result<
            (
                tidb_sql::Plan,
                Vec<Vec<tidb_distsql::Datum>>,
                Arc<InfoSchema>,
            ),
            (u64, Option<i64>),
        >,
        SqlError,
    > {
        let planned = self
            .shared
            .schema
            .candidate()
            .and_then(|is| self.plan(sel, &is, params).ok().map(|plan| (is, plan)));
        self.timer.mark(Phase::Plan);
        let track = matches!(ts, ReadTs::Future(_));
        let start_ts = self.wait_read_ts(ts).await?;
        self.check_killed()?;
        if track {
            *stmt_guard = self.track_start_ts(start_ts);
        }
        // No cached schema yet, or planning failed with it (it may not be the right one):
        // take the checked path, which reports genuine planning errors.
        let Some((is, plan)) = planned else {
            return Ok(Err((start_ts, None)));
        };
        self.timer.set_kind(Kind::of(&plan));
        let mut snapshot = self
            .shared
            .kv
            .snapshot_with_options(start_ts, read_opts.clone());
        let cx = self.exec_ctx(is.version());
        let (check, rows) = futures::join!(
            self.shared.schema.check_at(&is, start_ts),
            poc_executor::read_source(&plan, &mut snapshot, &cx)
        );
        self.timer.mark(Phase::KvRead);
        match check.map_err(kv_error)? {
            SchemaCheck::Valid => Ok(Ok((plan, rows?, is))),
            SchemaCheck::Stale { raw } => Ok(Err((start_ts, raw))),
        }
    }

    /// The statement at `start_ts` with the schema visible there, as `begin_read` does
    /// (`raw`: the version key at `start_ts`, if already read).
    #[allow(clippy::type_complexity)]
    async fn checked_read(
        &mut self,
        sel: &Select,
        params: &[Literal],
        start_ts: u64,
        raw: Option<i64>,
        read_opts: &poc_kv::ReadOptions,
    ) -> Result<
        (
            tidb_sql::Plan,
            Vec<Vec<tidb_distsql::Datum>>,
            Arc<InfoSchema>,
        ),
        SqlError,
    > {
        let schema = &self.shared.schema;
        let is = match raw {
            Some(raw) => schema.info_schema_with_raw(start_ts, raw).await,
            None => schema.info_schema_at(start_ts).await,
        }
        .map_err(kv_error)?;
        self.check_killed()?;
        self.timer.mark(Phase::Schema);
        let plan = self.plan(sel, &is, params)?;
        if let Some(t) = &self.txn {
            t.lock_table(plan.table.id, is.version());
        }
        self.timer.set_kind(Kind::of(&plan));
        self.timer.mark(Phase::Plan);
        let rows = self.read_source(&plan, &is, start_ts, read_opts).await?;
        Ok((plan, rows, is))
    }

    fn set(&mut self, assignments: &[SetAssignment]) -> Result<(), SqlError> {
        let in_txn = self.txn.is_some() || self.new_in_txn;
        self.default_vars_mut()?;
        // Privilege check for supported ScopeInstance `SET GLOBAL` assignments
        // (Go `pkg/planner/core/planbuilder.go:739-742`: only when `IsGlobal`, `withGrant = false`).
        check_set_global_instance_privilege(
            self.privilege_manager.as_deref(),
            &self.active_roles,
            assignments,
        )?;
        let vars = self
            .default_vars
            .as_deref_mut()
            .expect("made by default_vars_mut");
        // Go's `autocommit` hook (`sysvar.go:1848-1855`): an assignment that turns it on from
        // off ends the transaction (`InTxn = false`), which the end of the statement commits,
        // or rolls back when a later assignment fails (`autoCommitAfterStmt`, `tidb.go:325-341`).
        let mut autocommit = vars.is_autocommit();
        let mut turned_on = false;
        let (charset, collation, results_charset, warnings, values) = (
            &mut self.charset,
            &mut self.collation,
            &mut self.results_charset,
            &mut self.warnings,
            &mut self.session_values,
        );
        let (applied, result) = run_set_in_txn(vars, in_txn, assignments, |change| {
            if let Some((cs, coll)) = change.names {
                *charset = cs;
                *collation = coll;
            }
            if let Some(r) = change.results {
                *results_charset = r;
            }
            warnings.extend(change.warnings);
            turned_on |= autocommit_turns_on(&mut autocommit, &change.values);
            record_session_values(values, change.values, change.from_default);
        });
        self.set_applied = applied;
        if turned_on {
            self.new_in_txn = false;
            self.end_txn(if result.is_ok() {
                TxnEnd::Commit
            } else {
                TxnEnd::Abort
            });
        }
        result
    }
}

/// Delegates to [`tidb_planner::core::planbuilder::is_supported_instance_scope_set`] so the
/// `#890` allowlist has a single source of truth across router and `PlanBuilder`.
pub(crate) fn supports_global_instance_set(sv: &tidb_sessionctx::variable::SysVar) -> bool {
    tidb_planner::core::planbuilder::is_supported_instance_scope_set(sv)
}

fn check_set_global_instance_privilege(
    privilege_manager: Option<&dyn tidb_privilege::PrivilegeManager>,
    active_roles: &[tidb_parser::auth::RoleIdentity],
    assignments: &[SetAssignment],
) -> Result<(), SqlError> {
    let Some(pm) = privilege_manager else {
        return Ok(());
    };
    let needs_global_priv = assignments.iter().any(|a| match a {
        SetAssignment::SysVar { name, global, .. } if *global => {
            tidb_sessionctx::variable::get_sys_var(name)
                .as_deref()
                .is_some_and(supports_global_instance_set)
        }
        _ => false,
    });
    if needs_global_priv
        && !pm.request_dynamic_verification(active_roles, "SYSTEM_VARIABLES_ADMIN", false)
    {
        return Err(router::sql_error(
            &tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                .gen_with_stack_by_args(tidb_base::go_args!["SUPER or SYSTEM_VARIABLES_ADMIN"]),
        ));
    }
    Ok(())
}

fn detach_idle_stmt_tracker(session: &tidb_session::Session) {
    if !session.has_unfinished_stmt() {
        session.vars().stmt_ctx().detach_mem_disk_tracker();
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_poc_kill(
    kill_ir: &KillIr,
    connection_id: u64,
    raw_user: &str,
    peer_host: &str,
    active_roles: &[tidb_parser::auth::RoleIdentity],
    privilege_manager: Option<&dyn tidb_privilege::PrivilegeManager>,
    session_mgr: Option<&dyn SessionManager>,
    killer: &tidb_memory::sqlkiller::SqlKiller,
    warnings: &mut Vec<SQLWarn>,
) -> Result<(), SqlError> {
    // Match Go PlanBuilder.Build (*ast.KillStmt): shared privilege check helper (allows when
    // privilege_manager is absent, matching new stack's check_build_privileges_and_mode).
    tidb_planner::core::planbuilder::check_kill_privilege(
        active_roles,
        privilege_manager,
        session_mgr,
        Some(raw_user),
        kill_ir.connection_id,
        kill_ir.expr_name.is_some() || kill_ir.expr_invalid,
    )
    .map_err(|err| router::sql_error(&err))?;
    let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
    let simple_kill = SimpleKillStmt {
        query: kill_ir.query,
        connection_id: kill_ir.connection_id,
        tidb_extension: kill_ir.tidb_extension,
        expr_func_name: kill_ir.expr_name.clone(),
        expr_invalid: kill_ir.expr_invalid,
    };
    let res = tidb_executor::simple::execute_kill_stmt(
        Some(&sc),
        connection_id,
        session_mgr,
        false,
        peer_host,
        &simple_kill,
    )
    .await;
    warnings.extend(sc.get_warnings());
    res.map_err(|e| router::sql_error(&e))?;
    // Match Go executor.Next post-check: KILL QUERY <self> immediately interrupts this stmt.
    killer
        .handle_signal()
        .map_err(|err| SqlError::from_tidb_error(&err))?;
    Ok(())
}

#[allow(clippy::too_many_arguments, dead_code)]
fn store_process_info_entry(
    ctrl: &ConnControl,
    user: &str,
    host: &str,
    port: &str,
    db: &str,
    sql: &str,
    command: u8,
    state_flags: u16,
    redact_sql: &str,
    session_alias: &str,
    txn_start_ts: u64,
    txn_create_time: Option<SystemTime>,
    max_execution_time: u64,
    oom_alarm_variables_info: OOMAlarmVariablesInfo,
) {
    use tidb_sessionctx::session_mgr::assign_str;

    ctrl.process_info.update_in_place_or_cow(
        |pi| {
            if pi.info != sql || pi.command != command {
                pi.time = SystemTime::now();
            }
            pi.expensive_log_time.store(None);
            if !(pi.cur_txn_start_ts != 0 && pi.cur_txn_start_ts == txn_start_ts) {
                pi.expensive_txn_log_time.store(None);
            }
            pi.id = ctrl.conn_id;
            assign_str(&mut pi.user, user);
            assign_str(&mut pi.host, host);
            assign_str(&mut pi.port, port);
            assign_str(&mut pi.db, db);
            pi.command = command;
            pi.state = state_flags;
            assign_str(&mut pi.info, sql);
            pi.digest.clear();
            pi.max_execution_time = max_execution_time;
            assign_str(&mut pi.redact_sql, redact_sql);
            assign_str(&mut pi.session_alias, session_alias);
            pi.resource_group_name.clear();
            pi.cur_txn_start_ts = txn_start_ts;
            pi.cur_txn_create_time = txn_create_time;
            pi.cursor_tracker = None;
            pi.stmt_ctx = None;
            pi.has_stmt_ctx = false;
            pi.mem_tracker = None;
            pi.disk_tracker = None;
            pi.sql_cpu_usage = None;
            if command != tidb_base::mysql::ComSleep
                || !(pi.plan.is_some()
                    && pi.plan_explain_rows.as_ref().is_some_and(|r| !r.is_empty()))
            {
                pi.plan = None;
                pi.plan_explain_rows = None;
                pi.runtime_stats_coll = None;
            }
            pi.sync_exec_details = None;
            pi.in_restricted_sql = false;
            pi.affected_rows = 0;
            pi.table_ids.clear();
            pi.index_names.clear();
            pi.stats_info.clear();
            pi.oom_alarm_variables_info = oom_alarm_variables_info.clone();
            pi.runaway_checker = None;
        },
        |old| {
            let time = match old {
                Some(prev) if prev.info == sql && prev.command == command => prev.time,
                _ => SystemTime::now(),
            };
            let expensive_txn_log_time = tidb_sessionctx::session_mgr::AtomicUnixTime::from_option(
                old.filter(|prev| {
                    prev.cur_txn_start_ts != 0 && prev.cur_txn_start_ts == txn_start_ts
                })
                .and_then(|prev| prev.expensive_txn_log_time.load()),
            );
            let (plan, plan_explain_rows, runtime_stats_coll) = if command
                == tidb_base::mysql::ComSleep
                && let Some(prev) = old
                && prev.plan.is_some()
                && prev
                    .plan_explain_rows
                    .as_ref()
                    .is_some_and(|r| !r.is_empty())
            {
                (
                    prev.plan.clone(),
                    prev.plan_explain_rows.clone(),
                    prev.runtime_stats_coll.clone(),
                )
            } else {
                (None, None, None)
            };
            ProcessInfo {
                id: ctrl.conn_id,
                user: user.to_owned(),
                host: host.to_owned(),
                port: port.to_owned(),
                db: db.to_owned(),
                command,
                plan,
                plan_explain_rows,
                time,
                state: state_flags,
                info: sql.to_owned(),
                max_execution_time,
                redact_sql: redact_sql.to_owned(),
                session_alias: session_alias.to_owned(),
                cur_txn_start_ts: txn_start_ts,
                cur_txn_create_time: txn_create_time,
                expensive_txn_log_time,
                runtime_stats_coll,
                oom_alarm_variables_info: oom_alarm_variables_info.clone(),
                ..ProcessInfo::default()
            }
        },
    );
}

fn mark_process_info_in_select_entry(ctrl: &ConnControl, max_execution_time: u64) {
    if max_execution_time == 0 {
        return;
    }
    ctrl.process_info.mutate_if_present(
        |_| true,
        |pi| {
            pi.max_execution_time = max_execution_time;
        },
    );
}

/// Whether the writes `values` of one `SET` assignment turn `autocommit` on from off (Go's
/// `autocommit` hook, `sysvar.go:1848-1855`: `!s.IsAutocommit() && isAutocommit` ends the
/// transaction); `autocommit` is the value before them and becomes the value after them.
// glue: the implicit commit of the autocommit SetSession hook (D05.4 spec §6.1) on the prototype
fn autocommit_turns_on(autocommit: &mut bool, values: &[(String, String)]) -> bool {
    let mut turned_on = false;
    for (name, value) in values {
        if name == "autocommit" {
            let on = tidb_sessionctx::variable::varsutil::tidb_opt_on(value);
            turned_on |= !*autocommit && on;
            *autocommit = on;
        }
    }
    turned_on
}

/// A session value of the prototype's session variables: the variable, and its value
/// (`None`: the variable's global value, `SET x = DEFAULT`).
type SessionValue = (String, Option<String>);

/// Records the values a `SET` assignment left in the prototype's session variables, for
/// `Session::default_session` to write them again when it makes the session anew; a
/// `SET x = DEFAULT` records the global value, read again from the cluster's globals then.
fn record_session_values(
    values: &mut Vec<SessionValue>,
    written: Vec<(String, String)>,
    from_default: bool,
) {
    for (name, value) in written {
        // `tx_isolation_one_shot` carries per-txn state in `state.txn_isolation_level_one_shot`,
        // which `default_session` preserves directly across cluster-globals reloads.
        if name == tidb_sessionctx::variable::names::TxnIsolationOneShot {
            continue;
        }
        if let Some(sv) = tidb_sessionctx::variable::get_sys_var(&name) {
            values.retain(|(n, _)| n != sv.name && !sv.aliases.contains(&n.as_str()));
        } else {
            values.retain(|(n, _)| *n != name);
        }
        values.push((name, (!from_default).then_some(value)));
    }
}

/// The prototype's session variables over `globals`, with its session values written over
/// them (Go's `SetSystemVarWithoutValidation`); a `DEFAULT` value is the global value of
/// `globals` (Go's `getVarValue`).
#[inline(never)]
fn build_default_vars(
    globals: router::newstack::ClusterGlobals,
    session_values: &[SessionValue],
) -> Result<Box<tidb_sessionctx::variable::session::SessionVars>, SqlError> {
    let err = |e: tidb_base::Error| router::sql_error(&e);
    let mut vars = Box::new(tidb_sessionctx::variable::session::SessionVars::new(
        Box::new(globals),
    ));
    vars.set_status_flag(tidb_base::mysql::ServerStatusAutocommit, true);
    tidb_session::session::load_common_global_variables(&mut vars).map_err(err)?;
    for (name, value) in session_values {
        let value = match value {
            Some(v) => v.clone(),
            None => vars.get_global_system_var(name).map_err(err)?,
        };
        vars.set_system_var_without_validation(name, &value)
            .map_err(err)?;
    }
    Ok(vars)
}

/// Applies restored `SessionStates` (`system_vars` in `OrderByDependency` order, plus
/// `SessionVars::decode_session_states` for user vars, status flags, DB, and warnings) onto the
/// prototype's `default_vars` and records every accepted system variable in `session_values` so
/// subsequent cluster-global rebuilds keep the restored overrides.
pub(crate) fn apply_restored_session_states_to_vars(
    vars: &mut tidb_sessionctx::variable::session::SessionVars,
    states: &tidb_sessionctx::sessionstates::SessionStates,
    session_values: &mut Vec<SessionValue>,
) -> Result<(), SqlError> {
    let mut recorded = Vec::new();
    if let Some(sys_vars) = &states.system_vars {
        let names = tidb_sessionctx::variable::variable::order_by_dependency(
            sys_vars.keys().map(String::as_str),
        );
        for name in names {
            let val = &sys_vars[name];
            if vars.set_system_var(name, val).is_ok() {
                let canonical =
                    tidb_sessionctx::variable::get_sys_var(name).map_or(name, |sv| sv.name);
                let (stored, ok) = vars.get_system_var(canonical);
                let effective = if ok { stored } else { val.clone() };
                recorded.push((canonical.to_owned(), effective));
            }
        }
    }
    vars.decode_session_states(states)
        .map_err(|e| router::sql_error(&e))?;
    record_session_values(session_values, recorded, false);
    Ok(())
}

/// A write of the prototype's session variables that a `SET` assignment makes.
#[derive(Debug, PartialEq)]
enum VarWrite {
    /// A value `SysVar.Validate` already normalized: Go's `SetSessionFromHook`.
    Validated(String, String),
    /// Go's `SessionVars.SetSystemVar` (validate, then store): `setCharset`'s writes.
    Checked(&'static str, String),
    /// A validated `ScopeInstance` global variable updated in-process via `SetGlobalFromHook`
    /// without persisting to `mysql.global_variables`.
    GlobalInstance(String, String),
}

/// What a `SET` assignment the prototype accepted changes in its session.
#[derive(Debug, Default, PartialEq)]
struct SetChange {
    /// `SET NAMES`: the charset and collation.
    names: Option<(String, String)>,
    /// `@@character_set_results` (`Some(None)`: NULL).
    results: Option<Option<String>>,
    /// The writes of the session variables, made by [`run_set`].
    writes: Vec<VarWrite>,
    /// The session variables the writes changed and the values they hold after them (set
    /// by [`run_set`]).
    values: Vec<(String, String)>,
    /// The warnings the assignment appended (set by [`run_set`]): a validation's, Go's
    /// `ErrSettingNoopVariable`.
    warnings: Vec<SQLWarn>,
    /// `SET x = DEFAULT`: the session value is the global value (Go's `getVarValue`).
    from_default: bool,
}

/// `SET assignments` on the prototype when not inside a transaction (convenience wrapper over
/// [`run_set_in_txn`] for unit tests).
#[cfg(test)]
fn run_set(
    vars: &mut tidb_sessionctx::variable::session::SessionVars,
    assignments: &[SetAssignment],
    apply: impl FnMut(SetChange),
) -> (usize, Result<(), SqlError>) {
    run_set_in_txn(vars, false, assignments, apply)
}

/// `SET assignments` on the prototype as Go's `SetExecutor.Next` runs them (`set.go:55-110`):
/// each assignment is checked ([`check_set`]), written into `vars` (the prototype's session
/// variables) and applied (`apply`) before the next one is checked; the first error ends the
/// statement, and the assignments before it stay applied. The warnings an assignment
/// appends to `vars`'s statement context are moved into its change, as Go keeps them in the
/// statement's `StmtCtx`. Returns how many assignments were applied, and the statement's
/// result.
// glue: the assignment loop of SetExecutor.Next (D12.12) on the prototype's SET
fn run_set_in_txn(
    vars: &mut tidb_sessionctx::variable::session::SessionVars,
    mut in_txn: bool,
    assignments: &[SetAssignment],
    mut apply: impl FnMut(SetChange),
) -> (usize, Result<(), SqlError>) {
    let mut autocommit = vars.is_autocommit();
    for (i, a) in assignments.iter().enumerate() {
        let start = i64::from(vars.stmt_ctx().warning_count());
        let result = check_set(vars, in_txn, a).and_then(|change| write_vars(vars, change));
        let warnings = vars.stmt_ctx().truncate_warnings(start);
        match result {
            Ok(mut change) => {
                if autocommit_turns_on(&mut autocommit, &change.values) {
                    in_txn = false;
                }
                change.warnings = warnings;
                apply(change);
            }
            Err(e) => return (i, Err(e)),
        }
    }
    (assignments.len(), Ok(()))
}

/// Makes the writes of `change` in `vars` and records the values they leave.
fn write_vars(
    vars: &mut tidb_sessionctx::variable::session::SessionVars,
    mut change: SetChange,
) -> Result<SetChange, SqlError> {
    for w in &change.writes {
        match w {
            VarWrite::Validated(name, value) => {
                let sv = tidb_sessionctx::variable::get_sys_var(name)
                    .expect("validated before the write");
                sv.set_session_from_hook(vars, value)
                    .map_err(|e| router::sql_error(&e))?;
                change
                    .values
                    .push((name.clone(), vars.get_system_var(name).0));
            }
            VarWrite::Checked(name, value) => {
                vars.set_system_var(name, value)
                    .map_err(|e| router::sql_error(&e))?;
                change
                    .values
                    .push(((*name).to_owned(), vars.get_system_var(name).0));
            }
            VarWrite::GlobalInstance(name, value) => {
                let sv = tidb_sessionctx::variable::get_sys_var(name)
                    .expect("validated before the write");
                sv.set_global_from_hook(vars, value, false)
                    .map_err(|e| router::sql_error(&e))?;
            }
        }
    }
    Ok(change)
}

/// The checks of one `SET` assignment on the prototype, in Go's order, before anything is
/// written: the change to make, or the assignment's error. `vars` is the prototype's session
/// the values are validated against (`sys_var.validate`).
fn check_set(
    vars: &mut tidb_sessionctx::variable::session::SessionVars,
    in_txn: bool,
    a: &SetAssignment,
) -> Result<SetChange, SqlError> {
    match a {
        SetAssignment::Names { charset, collation } => {
            let (cs, co, writes) =
                set_charset(vars, charset.as_deref(), collation.as_deref(), true)?;
            if !prototype_charset(&cs) {
                return Err(SqlError::not_supported(format!("SET NAMES {cs}")));
            }
            Ok(SetChange {
                names: Some((cs.clone(), co)),
                results: Some(Some(cs)),
                writes,
                ..SetChange::default()
            })
        }
        SetAssignment::Charset { charset } => {
            let (cs, _, writes) = set_charset(vars, charset.as_deref(), None, false)?;
            if !prototype_charset(&cs) {
                return Err(SqlError::not_supported(format!("SET CHARACTER SET {cs}")));
            }
            Ok(SetChange {
                results: Some(Some(cs)),
                writes,
                ..SetChange::default()
            })
        }
        // Not supported until the misc functions (D08.9) port getvar / setvar: Go stores the
        // value with its expression's type, which a later `@x` reads (maintainer decision on
        // #505: no hand-written types). A known difference of the prototype (ADR 0004).
        SetAssignment::UserVar { .. } => Err(SqlError::not_supported("user variables")),
        SetAssignment::SysVar {
            name,
            global,
            value,
        } => {
            // Go's `setSysVariable`: an unknown name is 1193; a removed one is parsed and
            // ignored (also with GLOBAL: the name is checked first).
            let Some(sys_var) = tidb_sessionctx::variable::get_sys_var(name) else {
                if tidb_sessionctx::variable::removed::is_removed_sys_var(name) {
                    return Ok(SetChange::default());
                }
                return Err(router::sql_error(
                    &tidb_sessionctx::variable::error::ErrUnknownSystemVar
                        .gen_with_stack_by_args(tidb_base::go_args![name.to_owned()]),
                ));
            };
            let mut is_global = *global;
            let mut legacy_instance_warning = false;
            if sys_var.has_instance_scope() && !is_global && vars.enable_legacy_instance_scope {
                is_global = true;
                legacy_instance_warning = true;
            }
            let scope = if is_global {
                tidb_sessionctx::variable::ScopeGlobal
            } else {
                tidb_sessionctx::variable::ScopeSession
            };
            // Go `SetExecutor.setSysVariable` evaluates `getVarValue` (`set.go:151,188`) before
            // `SetGlobalSysVar` / `SetSystemVar` validates scope, type, and value hooks.
            let text = if is_global || (*value == SetValue::Default && sys_var.has_none_scope()) {
                match value {
                    SetValue::Default => Some(sys_var.value.clone()),
                    _ => router::sync::value_text(vars, sys_var.name, value),
                }
            } else if *value == SetValue::Default {
                match router::sync::value_text(vars, sys_var.name, value) {
                    Some(v) => Some(v),
                    None => {
                        sys_var
                            .validate_scope(scope)
                            .map_err(|e| router::sql_error(&e))?;
                        None
                    }
                }
            } else {
                router::sync::value_text(vars, sys_var.name, value)
            };
            let Some(text) = text else {
                // Non-literal expressions on `SET` cannot yet be evaluated by the prototype.
                return Err(SqlError::not_supported("this SET value"));
            };
            // Go checks InTxn() for `tx_isolation_one_shot` and `tx_read_ts` after evaluating the
            // value and before `SetSystemVar` (`pkg/executor/set.go:188-217`), so mid-txn
            // `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE` and `SET SESSION tx_read_ts = ...`
            // return 1568 rather than 8048 or mutating session state.
            if !is_global
                && in_txn
                && matches!(
                    sys_var.name,
                    tidb_sessionctx::variable::names::TxnIsolationOneShot
                        | tidb_sessionctx::variable::names::TiDBTxnReadTS
                )
            {
                return Err(router::sql_error(
                    &tidb_base::dbterror::exeerrors::ErrCantChangeTxCharacteristics
                        .gen_with_stack_by_args(vec![]),
                ));
            }
            let (normalized, validated) = sys_var.validate(vars, &text, scope);
            validated.map_err(|e| router::sql_error(&e))?;
            if is_global {
                if legacy_instance_warning {
                    vars.stmt_ctx().append_warning(
                        tidb_base::dbterror::exeerrors::ErrInstanceScope
                            .fast_gen_by_args(tidb_base::go_args![sys_var.name.to_owned()]),
                    );
                }
                if supports_global_instance_set(&sys_var) {
                    return Ok(SetChange {
                        writes: vec![VarWrite::GlobalInstance(
                            sys_var.name.to_owned(),
                            normalized,
                        )],
                        ..SetChange::default()
                    });
                }
                return Err(SqlError::not_supported("SET GLOBAL"));
            }
            if sys_var.is_noop && !vars.is_noop_variables_enabled() {
                // The variable is a noop. For compatibility we allow it to still
                // be changed, but we append a warning since users might be expecting
                // something that's not going to happen.
                vars.stmt_ctx().append_warning(
                    tidb_base::dbterror::exeerrors::ErrSettingNoopVariable
                        .fast_gen_by_args(tidb_base::go_args![sys_var.name.to_owned()]),
                );
            }
            let mut change = SetChange::default();
            match sys_var.name {
                // Read-only transactions (D05.4 spec §6): `SET autocommit = 1` from off ends
                // the transaction ([`Session::set`]).
                "autocommit" => {}
                // NULL is the empty value (`getVarValue`): columns keep their charset.
                "character_set_results" => {
                    change.results = Some((!normalized.is_empty()).then(|| normalized.clone()));
                }
                "character_set_client"
                | "character_set_connection"
                | "collation_connection"
                | "tidb_enable_window_function" => {}
                // The validated value is upper case (`FormatSQLModeStr`).
                "sql_mode" if normalized.contains("PAD_CHAR_TO_FULL_LENGTH") => {
                    return Err(SqlError::not_supported(
                        "this sql_mode (PAD_CHAR_TO_FULL_LENGTH changes CHAR results)",
                    ));
                }
                "sql_mode" => {}
                // Any value Go accepts: its `SetSession` hook writes `SelectLimit`. The new stack
                // applies it (`TryAddExtraLimit`); the prototype keeps the first rows of its
                // `SHOW`s ([`apply_select_limit_to_show`]) and refuses its `SELECT`s while it is
                // set ([`prototype_select_limit_fence`]).
                "sql_select_limit" => {}
                // Constitution Art. 5 / D07.1-D2 (ruling R44): `SysVar::validate` rejects
                // `'learner'` (`6`) with 1235 before reaching here; all 6 supported replica-read
                // modes and `tikv_client_read_timeout` are accepted and wired onto reads.
                "tidb_replica_read" => {
                    debug_assert_ne!(normalized, "learner");
                }
                "tikv_client_read_timeout" => {}
                n if IGNORED_SYSVARS.contains(&n) => {}
                // A noop variable (`noop.go`, e.g. `default_storage_engine`) is only stored:
                // Go reads it nowhere, so setting it changes no result of the prototype. Go
                // accepts it (with the noop warning above when noop variables are disabled).
                _ if sys_var.is_noop => {}
                n => {
                    return Err(SqlError::not_supported(format!(
                        "setting system variable '{n}'"
                    )));
                }
            }
            change.writes = vec![VarWrite::Validated(sys_var.name.to_owned(), normalized)];
            change.from_default = *value == SetValue::Default;
            Ok(change)
        }
    }
}

/// The rows of `SHOW WARNINGS` (`errors`: `SHOW ERRORS`, only the errors) for `warns`, as
/// Go's `ShowExec.fetchShowWarnings` makes them: a boundary-stub `blocked-by:*` error keeps
/// its 1235 (`ErrNotSupportedYet`, matching `error_to_wire_sql_error` and `router::sql_error`),
/// a TiDB error is shown with its MySQL code and message (`terror.ToSQLError`), and any other
/// error with `ErrUnknown` and its text. Used for the prototype's own warnings and, by the
/// router, for the new session's.
// glue: rows as Go ShowExec.fetchShowWarnings (the prototype's SHOW WARNINGS)
pub(crate) fn warnings_result_set(warns: &[SQLWarn], errors: bool) -> ResultSet {
    let mut rs = show_warnings_columns();
    for w in warns {
        if errors && w.level != tidb_base::contextutil::WarnLevelError {
            continue;
        }
        let (code, message) = if tidb_base::blocked::blocked_by(&w.err).is_some() {
            (
                i64::from(tidb_base::mysql::ErrNotSupportedYet),
                w.err.get_msg(),
            )
        } else if w.err.is_normalized() && w.err.rfc_code().starts_with("mysql:") {
            let code = u16::try_from(w.err.code()).unwrap_or(tidb_base::mysql::ErrUnknown);
            (i64::from(code), w.err.get_msg())
        } else if w.err.is_normalized() {
            let sql_err = tidb_base::terror::to_sql_error(&w.err);
            (i64::from(sql_err.code), sql_err.message)
        } else {
            (i64::from(tidb_base::mysql::ErrUnknown), w.err.error())
        };
        rs.rows.push(vec![
            Value::Bytes(w.level.as_bytes().to_vec()),
            Value::Int(code),
            Value::Bytes(message),
        ]);
    }
    widen_varchar_columns(&mut rs, &[0, 2], 64);
    rs
}

/// Go `ShowExec.Next` (executor/show.go:141-152): after fetching all rows, every varchar column's
/// flen grows to the byte length of its longest value; `ConvertColumnInfo` then reports
/// `flen * Maxlen` of the column charset (utf8mb4: 4) as the wire column length.
// go-part: ShowExec.Next (executor/show.go:141-152)
fn widen_varchar_columns(rs: &mut ResultSet, varchar_cols: &[usize], schema_flen: usize) {
    for &idx in varchar_cols {
        let mut flen = schema_flen;
        for row in &rs.rows {
            if let Value::Bytes(b) = &row[idx]
                && flen < b.len()
            {
                flen = b.len();
            }
        }
        rs.columns[idx].column_length = u32::try_from(flen * 4).unwrap_or(u32::MAX);
    }
}

/// The columns of `SHOW WARNINGS` / `SHOW ERRORS` (Go `buildShowWarningsSchema` +
/// `ConvertColumnInfo`), with no rows.
fn show_warnings_columns() -> ResultSet {
    use tidb_mysql_protocol::ColumnDef;
    use tidb_mysql_protocol::ColumnType;
    use tidb_mysql_protocol::constants::column_flag;
    let str_col = |name: &str| {
        let mut col = ColumnDef::new(name, ColumnType::VarString).with_length(256);
        col.schema = "INFORMATION_SCHEMA".to_owned();
        col.table = "WARNINGS".to_owned();
        col.org_name.clear();
        col.charset = collation::UTF8MB4_BIN;
        col
    };
    let mut code = ColumnDef::new("Code", ColumnType::Long).with_length(19);
    code.schema = "INFORMATION_SCHEMA".to_owned();
    code.table = "WARNINGS".to_owned();
    code.org_name.clear();
    // Go `buildColumnWithName` sets only UnsignedFlag (clearing `ColumnDef::new`'s BINARY flag).
    code.flags = column_flag::UNSIGNED;
    ResultSet {
        columns: vec![str_col("Level"), code, str_col("Message")],
        rows: Vec::new(),
        warnings: 0,
    }
}

fn params_to_literals(params: Vec<Param>) -> Result<Vec<Literal>, SqlError> {
    params
        .into_iter()
        .map(|p| match (p.unsigned, p.value) {
            (true, Value::Int(i)) => Ok(Literal::UInt(i as u64)),
            (_, v) => param_literal(&v),
        })
        .collect()
}

fn build_poc_read_options(
    vars: &tidb_sessionctx::variable::session::SessionVars,
    zone: &str,
) -> Result<poc_kv::ReadOptions, SqlError> {
    use tidb_kv::option as o;
    // The prototype reads at the latest timestamp: under a stale-read state (in particular a
    // global `tidb_enable_external_ts_read` a Go node turned on, which `--new-stack=off`
    // sessions inherit too) a table read is refused with 1235 instead of returning the latest
    // rows. Constant SELECTs and `SET` do not get here.
    if let Some(state) = router::stale_read_state_of(vars) {
        return Err(router::sql_error(&router::stale_read_unsupported(state)));
    }
    let rr = o::ReplicaReadType(vars.replica_read);
    if rr == o::ReplicaReadLearner {
        return Err(SqlError::not_supported(
            "tidb_replica_read='learner' ('learner' is not supported)",
        ));
    }
    let mut match_store_labels = Vec::new();
    let replica_read = if rr == o::ReplicaReadClosestAdaptive {
        // Intentional go-gap (specs/D07.1-store/client-go-parity.md §3.1.4 item 2): PoC has no
        // row/response-size estimation and routes `closest-adaptive` to leader instead of Go's
        // unlabeled `Mixed` (routing-only difference; identical query results).
        o::ReplicaReadLeader
    } else {
        if rr.is_closest_read() {
            if zone.is_empty() || zone == tidb_kv::kv::GlobalReplicaScope {
                if vars.take_missing_closest_zone_warn() {
                    tidb_base::log_warn!(
                        "tidb can't read closest replicas due to it haven't zone label"
                    );
                }
            } else {
                match_store_labels.push(tidb_kv::copr::StoreLabel {
                    key: "zone".to_owned(),
                    value: zone.to_owned(),
                });
            }
        }
        rr
    };
    let timeout_ms = vars.get_tikv_client_read_timeout();
    Ok(poc_kv::ReadOptions {
        priority: tidb_kv::kv::PriorityNormal,
        request_source: tidb_kv::context::RequestSource::default(),
        timeout: (timeout_ms > 0).then(|| Duration::from_millis(timeout_ms)),
        replica_read,
        match_store_labels,
    })
}

impl Session {
    /// Executes a binary-protocol prepared statement using borrowed raw `BinaryParam` values when
    /// the router is disabled (`--new-stack=off`), evaluating parameters after `reset_warnings`
    /// with the current statement's `TypeContext` to preserve truncation warnings.
    pub(crate) async fn execute_binary_ref(
        &mut self,
        stmt_id: u32,
        params: &[tidb_expression::param::BinaryParam],
    ) -> Result<Response, SqlError> {
        router::trace::record(self.state.connection_id, "poc", "new_stack_off");
        let r = self.state.execute_inner_binary_ref(stmt_id, params).await;
        self.state.finish_off_execute(&r);
        self.state.stmt.failed = r.is_err();
        r
    }

    /// Executes an already-parsed single SQL statement in `--new-stack=off` mode using raw wire
    /// `span_bytes` and parse-time `client_enc` so AST `Span` offsets stay exact for GBK/latin1
    /// and multi-statement payloads (`#582`).
    pub(crate) async fn query_parsed_bytes(
        &mut self,
        stmt: &tidb_parser::ast::Stmt,
        sql: &str,
        span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
        parse_dur: Duration,
    ) -> Result<Response, SqlError> {
        router::trace::record(self.state.connection_id, "poc", "new_stack_off");
        let r = self
            .state
            .query_parsed_inner_bytes(stmt, sql, span_bytes, client_enc, parse_dur)
            .await;
        self.state.prev_stmt = match &r {
            Err(e)
                if self.state.stmt.stmt_type.is_none()
                    && matches!(e.code, 1064 | 1115 | 1273 | 1300) =>
            {
                router::LastStmtInfo::from_parse_error(&self.state.prev_stmt, true)
            }
            _ if self.state.stmt.show_warnings => {
                router::LastStmtInfo::from_poc_show_warnings(&self.state.prev_stmt, &r)
            }
            _ => {
                let is_select = self.state.stmt.stmt_type == Some(StmtType::Select);
                router::LastStmtInfo::from_poc_stmt(&self.state.prev_stmt, &r, is_select)
            }
        };
        self.state.stmt.failed = r.is_err();
        r
    }

    /// Raw-bytes entry point for `COM_STMT_PREPARE`, allocating the wire statement ID from the
    /// single `SessionVars::get_next_prepared_stmt_id()` counter when the new stack router is
    /// active (falling back to `fallback_id` under `--new-stack=off`), and returning
    /// `(stmt_id, PreparedInfo, Option<Vec<Info>>)` so new-stack `tidb_server::column::Info`
    /// metadata (including `raw_name` `#582` and `TypeTiDBVectorFloat32` `#1028`) reaches
    /// `tidb-server` without lossy downgrade through frozen `tidb_mysql_protocol::ColumnDef`.
    pub(crate) async fn prepare_bytes_alloc_id(
        &mut self,
        fallback_id: u32,
        sql: &[u8],
    ) -> Result<(u32, PreparedInfo, Option<Vec<tidb_server::column::Info>>), SqlError> {
        self.state.stmt.stmt_type = None;
        self.state.stmt.show_warnings = false;
        self.state.prepare_text_failed = false;
        match RouterGuard::take(&mut self.router) {
            None => self
                .state
                .prepare_inner_bytes(fallback_id, sql)
                .await
                .map(|info| (fallback_id, info, None)),
            Some(mut router) => router.prepare_bytes_alloc_id(&mut self.state, sql).await,
        }
    }
}

#[inline(never)]
fn box_poc_query<'a>(
    state: &'a mut PocState,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Response, SqlError>> + Send + 'a>> {
    Box::pin(state.query_inner(sql))
}

#[inline(never)]
fn box_router_query<'a>(
    router: &'a mut Router,
    state: &'a mut PocState,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Response, SqlError>> + Send + 'a>> {
    Box::pin(router.query(state, sql))
}

impl SessionHandler for Session {
    async fn query(&mut self, sql: &str) -> Result<Response, SqlError> {
        let r = match RouterGuard::take(&mut self.router) {
            None => {
                router::trace::record(self.state.connection_id, "poc", "new_stack_off");
                let r = box_poc_query(&mut self.state, sql).await;
                self.state.prev_stmt = match &r {
                    Err(e)
                        if self.state.stmt.stmt_type.is_none()
                            && matches!(e.code, 1064 | 1115 | 1273 | 1300) =>
                    {
                        router::LastStmtInfo::from_parse_error(&self.state.prev_stmt, true)
                    }
                    _ if self.state.stmt.show_warnings => {
                        router::LastStmtInfo::from_poc_show_warnings(&self.state.prev_stmt, &r)
                    }
                    _ => {
                        let is_select = self.state.stmt.stmt_type == Some(StmtType::Select);
                        router::LastStmtInfo::from_poc_stmt(&self.state.prev_stmt, &r, is_select)
                    }
                };
                r
            }
            Some(mut router) => box_router_query(&mut router, &mut self.state, sql).await,
        };
        self.state.stmt.failed = r.is_err();
        r
    }

    async fn prepare(&mut self, stmt_id: u32, sql: &str) -> Result<PreparedInfo, SqlError> {
        self.state.stmt.stmt_type = None;
        self.state.stmt.show_warnings = false;
        match RouterGuard::take(&mut self.router) {
            None => self.state.prepare_inner(stmt_id, sql).await,
            Some(mut router) => router.prepare(&mut self.state, stmt_id, sql).await,
        }
    }

    async fn execute(&mut self, stmt_id: u32, params: Vec<Param>) -> Result<Response, SqlError> {
        let r = match RouterGuard::take(&mut self.router) {
            None => {
                router::trace::record(self.state.connection_id, "poc", "new_stack_off");
                let r = self.state.execute_inner(stmt_id, params).await;
                self.state.finish_off_execute(&r);
                r
            }
            Some(mut router) => router.execute(&mut self.state, stmt_id, params).await,
        };
        self.state.stmt.failed = r.is_err();
        r
    }

    fn execute_flags(&mut self, _stmt_id: u32, flags: u8) {
        if let Some(router) = &mut self.router {
            router.set_execute_flags(flags);
        }
    }

    fn execute_raw_params(&mut self, _stmt_id: u32, raw: tidb_mysql_protocol::RawParams) {
        if let Some(router) = &mut self.router {
            router.set_execute_raw_params(raw);
        }
    }

    fn command_done(&mut self, write: std::time::Duration, total: std::time::Duration) {
        self.state.mdl = None;
        self.state.timer.end(write, total);
        self.state.stmt.finish(total);
    }

    fn stmt_type(&self) -> StmtType {
        self.state.stmt.stmt_type.unwrap_or(StmtType::General)
    }

    fn close(&mut self, stmt_id: u32) {
        match RouterGuard::take(&mut self.router) {
            None => {
                self.state.stmts.remove(&stmt_id);
            }
            Some(mut router) => {
                router.close(&mut self.state, stmt_id);
                detach_idle_stmt_tracker(router.new_stack().session());
            }
        }
    }

    fn reset_stmt(&mut self, _stmt_id: u32) {
        if let Some(router) = &mut self.router {
            detach_idle_stmt_tracker(router.new_stack().session());
        }
    }

    // glue: handleResetConnection (pkg/server/conn.go:2672-2701; the server block's part 2, D03.1) on the prototype session
    async fn reset_connection(&mut self) -> Result<(), SqlError> {
        // `cc.ctx.Close()`: the transaction is rolled back (`RollbackTxn`, which records no
        // transaction duration), and any attached statement/session trackers are detached.
        drop(self.state.txn.take());
        if let Some(router) = &mut self.router {
            router.new_stack_mut().session_mut().close();
        }
        // `cc.dbname`: the connection's database, not the one a SQL `USE` last chose.
        let db = self.state.conn_db.clone();
        // Preserve the connection's live `ConnControl` so `ServerSessionManager` and `KILL`
        // stay bound to this connection after reset.
        let ctrl = Arc::clone(&self.state.ctrl);
        let new = self.state.reopen.factory.open_session_with_ctrl(
            &self.state.reopen.info,
            ctrl,
            false,
        )?;
        *self = new;
        // `cc.dbname` survives the reset even when the `USE` below fails.
        self.state.conn_db.clone_from(&db);
        // `cc.useDB(cc.dbname)`: the current database is restored, as a `USE` statement.
        if let Some(db) = db {
            SessionHandler::use_db(self, &db).await?;
        }
        Ok(())
    }

    async fn use_db(&mut self, db: &str) -> Result<(), SqlError> {
        // COM_INIT_DB and the handshake's database: Go runs them as a `USE` statement.
        tidb_metrics::statement(StmtType::Use);
        self.state.stmt.last_sql_type = Some(StmtType::Use);
        let r = self.state.use_db_inner(db).await;
        if r.is_ok() {
            // `cc.dbname = db` (`conn.go:1502`), only after the `USE` succeeded.
            self.state.conn_db = Some(db.to_owned());
        }
        if r.is_ok()
            && let Some(mut router) = RouterGuard::take(&mut self.router)
        {
            router.use_db(&self.state);
        }
        r
    }

    fn status_flags(&self) -> u16 {
        let status = if let Some(router) = &self.router {
            router.new_stack().session().vars().status()
        } else if let Some(v) = &self.state.default_vars {
            v.status()
        } else {
            tidb_mysql_protocol::constants::status::AUTOCOMMIT
        };
        // The prototype holds the transaction (D05.4 spec §6.3): Go's `SetInTxn`.
        if self.state.txn.is_some() {
            status | tidb_mysql_protocol::constants::status::IN_TRANS
        } else {
            status
        }
    }

    fn session_alias(&self) -> &str {
        if let Some(router) = &self.router {
            &router.new_stack().session().vars().session_alias
        } else {
            ""
        }
    }

    fn txn_mode(&self) -> &str {
        if let Some(router) = &self.router {
            let m = &router.new_stack().session().vars().txn_mode;
            if m.is_empty() {
                "OPTIMISTIC"
            } else {
                m.as_str()
            }
        } else {
            "PESSIMISTIC"
        }
    }

    fn txn_timestamp(&self) -> u64 {
        if let Some(t) = &self.state.txn {
            t.start_ts()
        } else if let Some(router) = &self.router {
            let tc = &router.new_stack().session().vars().state.txn_ctx;
            if tc.start_ts != 0 {
                tc.start_ts
            } else {
                tc.stale_read_ts
            }
        } else {
            0
        }
    }

    fn redact_mode(&self) -> &str {
        if let Some(router) = &self.router {
            &router.new_stack().session().vars().enable_redact_log
        } else {
            tidb_base::errors::redact_log_enabled_load()
        }
    }

    fn collation_name(&self) -> &str {
        if !self.state.collation.is_empty() {
            &self.state.collation
        } else {
            "utf8mb4_bin"
        }
    }

    fn conn_control(&self) -> Option<Arc<ConnControl>> {
        Some(Arc::clone(&self.state.ctrl))
    }

    fn should_install_connection_alive_during_execute(&self) -> bool {
        // Until D03.1 streams RecordSet rows inside `write_result_set`, both the new stack
        // (`Router::query`) and PoC (`PocState::query`) pull all chunks inside `query()` /
        // `execute()`. Install the liveness probe here so slow SELECTs detect peer TCP
        // disconnect at ~1s just like Go's `handleStmt` -> `setSQLKillerConnectionAlive()`.
        true
    }

    fn set_process_info_command(&mut self, sql: &str, command: u8) {
        if let Some(router) = &mut self.router {
            router
                .new_stack_mut()
                .session_mut()
                .vars_mut()
                .command_value = u32::from(command);
        }
        if let Some(dv) = &mut self.state.default_vars {
            dv.command_value = u32::from(command);
        }
        let status = self.status_flags();
        let (ts, create_time) = if command != tidb_base::mysql::ComSleep || self.is_in_txn() {
            (self.txn_timestamp(), self.txn_create_time())
        } else {
            (0, None)
        };
        let redact = if let Some(router) = &self.router {
            router
                .new_stack()
                .session()
                .vars()
                .enable_redact_log
                .as_str()
        } else {
            tidb_base::errors::redact_log_enabled_load()
        };
        let alias = if let Some(router) = &self.router {
            router.new_stack().session().vars().session_alias.as_str()
        } else {
            ""
        };
        self.state
            .update_process_info(sql, command, status, redact, alias, ts, create_time, 0);
    }
}

impl Session {
    fn txn_create_time(&self) -> Option<SystemTime> {
        if let Some(t) = &self.state.txn {
            Some(t.create_time())
        } else if let Some(router) = &self.router {
            router
                .new_stack()
                .session()
                .vars()
                .state
                .txn_ctx
                .create_time
        } else {
            None
        }
    }

    fn is_in_txn(&self) -> bool {
        self.state.txn.is_some()
            || self
                .router
                .as_ref()
                .is_some_and(|r| r.new_stack().session().vars().in_txn())
    }
}

impl PocState {
    pub(crate) fn check_admission(&self) -> Result<(), tidb_base::Error> {
        if let Some(guard) = &self.upgrade_guard {
            guard.check_admission()?;
        }
        Ok(())
    }

    pub(crate) fn check_l3_table_by_name(
        &self,
        db: &str,
        table: &str,
    ) -> Result<(), tidb_base::Error> {
        if db.is_empty() || table.is_empty() {
            return Ok(());
        }
        if let Some(domain) = self.shared.domain.as_ref()
            && let Some(err) = domain.incompatible_table_error_by_name(db, table)
        {
            return Err(err);
        }
        Ok(())
    }

    fn parse_options(&mut self) -> Result<tidb_parser::ParseOptions, SqlError> {
        Ok(self.default_vars_mut()?.parse_options(true))
    }

    async fn query_inner(&mut self, sql: &str) -> Result<Response, SqlError> {
        self.timer.begin();
        self.mdl = None;
        self.stmt.stmt_type = None;
        self.stmt.show_warnings = false;
        self.check_admission().map_err(|e| router::sql_error(&e))?;
        let opts = self.parse_options()?;
        let client_enc = tidb_parser::resolve_parse_encoding(opts.charset_client);
        let start = Instant::now();
        let stmt = match tidb_sql::ir::parse_one_with_bytes(sql.as_bytes(), &opts) {
            Ok(s) => s,
            Err(e) if matches!(e.code, 1064 | 1115 | 1273 | 1300) => {
                // Go fails before `ResetContextOfStmt`: the warnings stay.
                return Err(router::log_and_wrap_parse_error(
                    self.connection_id,
                    "",
                    tidb_base::errors::redact_log_enabled_load(),
                    sql,
                    e,
                ));
            }
            Err(e) => {
                self.stmt.last_sql_type = None;
                self.warnings.clear();
                return Err(e);
            }
        };
        let parse = start.elapsed();
        tidb_metrics::parse_duration(parse);
        self.lower_and_run_parsed_bytes(&stmt, sql, sql.as_bytes(), client_enc, parse)
            .await
    }

    async fn query_parsed_inner_bytes(
        &mut self,
        stmt: &tidb_parser::ast::Stmt,
        sql: &str,
        span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
        parse: Duration,
    ) -> Result<Response, SqlError> {
        self.timer.begin();
        self.mdl = None;
        self.stmt.stmt_type = None;
        self.stmt.show_warnings = false;
        self.check_admission().map_err(|e| router::sql_error(&e))?;
        self.lower_and_run_parsed_bytes(stmt, sql, span_bytes, client_enc, parse)
            .await
    }

    async fn lower_and_run_parsed_bytes(
        &mut self,
        stmt: &tidb_parser::ast::Stmt,
        sql: &str,
        span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
        parse: Duration,
    ) -> Result<Response, SqlError> {
        // A write in a read-only transaction (D05.4 spec §6.2), or a statement the prototype
        // does not lower: Go would have started it.
        let lowered = match self.txn_write_error(stmt).map_or_else(
            || tidb_sql::ir::lower_statement_bytes(stmt, span_bytes, client_enc),
            Err,
        ) {
            Ok(l) => l,
            Err(e) => {
                if matches!(e.code, 1064 | 1115 | 1273 | 1300) {
                    // Go fails before `ResetContextOfStmt`: the warnings stay and the parse error
                    // is appended to the previous statement context.
                    let wrapped = router::log_and_wrap_parse_error(
                        self.connection_id,
                        "",
                        tidb_base::errors::redact_log_enabled_load(),
                        sql,
                        e,
                    );
                    self.warnings.push(SQLWarn {
                        level: tidb_base::contextutil::WarnLevelError.into(),
                        err: router::parse_error_warn(&wrapped),
                    });
                    return Err(wrapped);
                }
                self.stmt.last_sql_type = None;
                self.warnings.clear();
                return Err(e);
            }
        };
        self.stmt.start(stmt_type(&lowered.stmt), parse);
        self.stmt.show_warnings = matches!(lowered.stmt, Statement::ShowWarnings { .. });
        self.timer.mark(Phase::Parse);
        self.reset_warnings(&lowered.stmt);
        if lowered.param_count > 0 {
            return Err(param_in_query());
        }
        self.run_query(&lowered).await
    }

    /// A `COM_QUERY` statement after parsing: request the TSO early, then run it.
    async fn run_query(&mut self, lowered: &Lowered) -> Result<Response, SqlError> {
        self.reset_warnings(&lowered.stmt);
        let ts = (needs_ts(lowered) && !self.synced_mode() && !self.maybe_in_txn())
            .then(|| TsFuture::request(&self.shared.kv));
        self.run(lowered, &[], ts).await
    }

    /// The state the VS1 router syncs into the new session.
    fn poc_values(&self) -> PocValues {
        PocValues {
            current_db: self.current_db.clone(),
            collation_database: self.collation_database.clone(),
            charset: self.charset.clone(),
            collation: self.collation.clone(),
            results_charset: self.results_charset.clone(),
        }
    }

    /// `COM_STMT_PREPARE` with `--new-stack=off`: prepare on the prototype, then take Go's
    /// prepare-time plan-cache decision with Go's default variables and no InfoSchema
    /// ([`plan_cache`], #512).
    async fn prepare_inner(&mut self, stmt_id: u32, sql: &str) -> Result<PreparedInfo, SqlError> {
        self.prepare_inner_bytes(stmt_id, sql.as_bytes()).await
    }

    async fn prepare_inner_bytes(
        &mut self,
        stmt_id: u32,
        sql: &[u8],
    ) -> Result<PreparedInfo, SqlError> {
        self.check_admission().map_err(|e| router::sql_error(&e))?;
        // A parse error comes before Go's `ResetContextOfStmt` (`PrepareExec.Next`): the
        // warnings stay.
        let opts = self.parse_options()?;
        let client_enc = tidb_parser::resolve_parse_encoding(opts.charset_client);
        let stmt =
            parse_prepare_bytes(sql, &opts).inspect_err(|_| self.prepare_text_failed = true)?;
        // Go `PrepareExec.Next` (`pkg/executor/prepared.go:126`) calls `ResetContextOfStmt`
        // after parsing and never sets `StmtType`, leaving `sql_type="general"`.
        self.stmt.last_sql_type = None;
        // A write in a read-only transaction (D05.4 spec §6.2): the prototype cannot prepare
        // a write, so its 1792 comes at PREPARE (Go's at EXECUTE; spec §6.5).
        let lowered = match self.txn_write_error(&stmt).map_or_else(
            || tidb_sql::ir::lower_statement_bytes(&stmt, sql, client_enc),
            Err,
        ) {
            Ok(l) => l,
            Err(e) => {
                self.warnings.clear();
                self.prev_stmt.warning_count = 0;
                self.prev_stmt.error_count = 0;
                return Err(e);
            }
        };
        let info = match self.prepare_lowered(stmt_id, lowered).await {
            Ok(info) => info,
            Err(e) => {
                self.prev_stmt.warning_count = self.warnings.len() as i64;
                self.prev_stmt.error_count = 0;
                return Err(e);
            }
        };
        let decision = match self.default_vars() {
            Ok(vars) => plan_cache::prepare_time_cacheability(vars, &stmt, None),
            Err(e) => Err(e),
        };
        let res = match decision {
            Ok(c) => {
                router::PocEngine::set_cacheability(self, stmt_id, c);
                Ok(info)
            }
            Err(e) => {
                self.stmts.remove(&stmt_id);
                Err(e)
            }
        };
        self.prev_stmt.warning_count = self.warnings.len() as i64;
        self.prev_stmt.error_count = 0;
        res
    }

    /// The variables of the off-mode plan-cache decision: a new session's, with the
    /// cluster's global values once the sysvar cache is built. Before that, the compiled
    /// defaults, logged once per process (maintainer decision on #521, D06.5 spec §8.3); a
    /// session made from them is made again once the cache is built (as the router loads a
    /// new session's values late, #539 review).
    fn default_vars(
        &mut self,
    ) -> Result<&tidb_sessionctx::variable::session::SessionVars, SqlError> {
        Ok(self.default_vars_mut()?)
    }

    /// The `SessionVars` behind [`PocState::default_vars`], also the one the prototype's `SET`
    /// validates its values against and writes them into ([`run_set`]): the cluster's global
    /// values once the sysvar cache is built, the compiled defaults before, with the
    /// session's own values ([`PocState::session_values`]) written over them.
    #[inline(never)]
    fn default_vars_mut(
        &mut self,
    ) -> Result<&mut tidb_sessionctx::variable::session::SessionVars, SqlError> {
        let built = self.globals.as_ref().is_some_and(|c| !c.needs_rebuild());
        let prev_preserved = if built && !self.default_vars_loaded {
            self.default_vars.take().map(|mut vars| {
                let sys =
                    vars.get_system_var(tidb_sessionctx::variable::names::TxnIsolationOneShot);
                let user_vars = std::mem::take(&mut vars.state.user_vars);
                (
                    vars.state.txn_isolation_level_one_shot.clone(),
                    sys,
                    user_vars,
                )
            })
        } else {
            None
        };
        if self.default_vars.is_none() {
            self.default_vars_loaded = built;
            let globals = match &self.globals {
                Some(cache) if built => router::newstack::ClusterGlobals::new(Arc::clone(cache))
                    .with_tidb_table_opt(self.tidb_table.clone()),
                _ => {
                    static WARNED: std::sync::Once = std::sync::Once::new();
                    WARNED.call_once(|| {
                        tidb_base::log_warn!(
                            "the global variables of the cluster are not loaded yet (mysql.global_variables); the prototype uses the compiled defaults until they are"
                        );
                    });
                    router::newstack::ClusterGlobals::compiled_defaults()
                        .with_tidb_table_opt(self.tidb_table.clone())
                }
            };
            let mut vars = build_default_vars(globals, &self.session_values)?;
            if let Some((one_shot, (val, ok), user_vars)) = prev_preserved {
                vars.state.txn_isolation_level_one_shot = one_shot;
                vars.state.user_vars = user_vars;
                if ok {
                    vars.set_system_var_without_validation(
                        tidb_sessionctx::variable::names::TxnIsolationOneShot,
                        &val,
                    )
                    .map_err(|e| router::sql_error(&e))?;
                }
            }
            self.default_vars = Some(vars);
        }
        Ok(self.default_vars.as_deref_mut().expect("set above"))
    }

    /// Mirrors a new-stack `SET SESSION_STATES` decode into the prototype session state so any
    /// subsequent PoC-routed statement (e.g. `autocommit=0`, `SHOW VARIABLES`, or fallback
    /// `SELECT @@...`) observes the exact restored system variables, user variables, charset,
    /// current database, warnings, and previous-statement metadata instead of defaults.
    pub(crate) fn apply_restored_session_states(
        &mut self,
        states: &tidb_sessionctx::sessionstates::SessionStates,
        restored_warnings: Vec<SQLWarn>,
        prev_stmt: router::LastStmtInfo,
    ) -> Result<(), SqlError> {
        if self.txn.is_some() {
            self.end_txn(TxnEnd::Abort);
        }
        self.stmts.clear();
        self.session_values.clear();
        self.default_vars = None;
        self.default_vars_mut()?;
        let vars = self
            .default_vars
            .as_deref_mut()
            .expect("made by default_vars_mut");
        apply_restored_session_states_to_vars(vars, states, &mut self.session_values)?;
        let restored_charset = vars.systems().get("character_set_client").cloned();
        let restored_collation = vars.systems().get("collation_connection").cloned();
        let restored_results_charset = vars.systems().get("character_set_results").cloned();
        let restored_db = vars.current_db.clone();
        self.current_db = (!restored_db.is_empty()).then_some(restored_db);
        self.collation_database = vars.systems().get("collation_database").cloned();
        self.warnings = restored_warnings;
        self.prev_stmt = prev_stmt;
        if let Some(cs) = restored_charset {
            self.charset = cs;
        }
        if let Some(col) = restored_collation {
            self.collation = col;
        }
        if let Some(rcs) = restored_results_charset {
            self.results_charset = (!rcs.is_empty()).then_some(rcs);
        }
        Ok(())
    }

    async fn prepare_lowered(
        &mut self,
        stmt_id: u32,
        lowered: Lowered,
    ) -> Result<PreparedInfo, SqlError> {
        self.reset_warnings(&lowered.stmt);
        let param_count = u16::try_from(lowered.param_count).map_err(|_| {
            SqlError::new(1390, "Prepared statement contains too many placeholders")
        })?;
        let mut columns = Vec::new();
        match &lowered.stmt {
            Statement::Select(sel) if sel.from.is_some() => {
                // Resolve names now, like Go's prepare: preprocess missing-table R31 check,
                // then plan build (unknown tables/columns & semantic checks), then privilege check.
                let is = self.name_schema().await?;
                self.check_l3_table_incompat(sel, &is)?;
                if let Some(pm) = &self.privilege_manager {
                    privilege::check_poc_missing_table_privilege(
                        pm.as_ref(),
                        &self.active_roles,
                        &self.auth_user,
                        &self.auth_host,
                        self.current_db.as_deref(),
                        sel,
                        &is,
                    )?;
                }
                let plan = tidb_sql::plan_select(
                    sel,
                    &is,
                    PlanContext {
                        current_db: self.current_db.as_deref(),
                        params: &[],
                        describe_only: true,
                    },
                )?;
                if let Some(pm) = &self.privilege_manager {
                    privilege::check_poc_select_privilege(
                        pm.as_ref(),
                        &self.active_roles,
                        &self.auth_user,
                        &self.auth_host,
                        self.current_db.as_deref(),
                        sel,
                        &is,
                    )?;
                }
                if let Some(t) = &self.txn {
                    t.lock_table(plan.table.id, is.version());
                }
                columns = plan.columns;
                for c in &mut columns {
                    apply_result_charset(c, self.results_charset.as_deref());
                }
            }
            Statement::Select(sel) if param_count == 0 => {
                columns = self.const_select(sel, &[])?.columns;
                for c in &mut columns {
                    apply_result_charset(c, self.results_charset.as_deref());
                }
            }
            Statement::ShowVariables { like, where_, .. } => {
                show::validate_show_filters(like.as_ref(), where_.as_ref())?;
                columns = show::show_variables_columns().to_vec();
                for c in &mut columns {
                    apply_result_charset(c, self.results_charset.as_deref());
                }
            }
            _ => {}
        }
        self.stmts.insert(
            stmt_id,
            PocStmt {
                lowered: Arc::new(lowered),
                plan_cache_reason: String::new(),
            },
        );
        Ok(PreparedInfo {
            param_count,
            columns,
            ..Default::default()
        })
    }

    /// Standby prepare when the new stack already prepared and validated the statement (#1612).
    /// In synced mode outside a PoC transaction, never calls `self.name_schema()` (which would
    /// trigger a full-catalog `SchemaCache::info_schema_at()` load on large catalogs).
    async fn prepare_standby_lowered(
        &mut self,
        stmt_id: u32,
        lowered: Lowered,
    ) -> Result<PreparedInfo, SqlError> {
        if !self.synced_mode() || self.txn.is_some() {
            return self.prepare_lowered(stmt_id, lowered).await;
        }
        self.reset_warnings(&lowered.stmt);
        let param_count = u16::try_from(lowered.param_count).map_err(|_| {
            SqlError::new(1390, "Prepared statement contains too many placeholders")
        })?;
        // Check resident `Domain` metadata only (zero TiKV / SchemaCache full load) so
        // PoC-incompatible table kinds (views, sequences, partitioned/temporary tables,
        // non-int-handle tables) keep `Owner::New`.
        if let Statement::Select(sel) = &lowered.stmt
            && let Some(domain) = self.shared.domain.as_deref()
        {
            check_standby_prepare_incompat_from_domain(domain, self.current_db.as_deref(), sel)?;
        }
        self.stmts.insert(
            stmt_id,
            PocStmt {
                lowered: Arc::new(lowered),
                plan_cache_reason: String::new(),
            },
        );
        Ok(PreparedInfo {
            param_count,
            columns: Vec::new(),
            ..Default::default()
        })
    }
}

/// Resolves a database's `(db_name, collation_database)` directly from `Domain::info_schema_uncounted()`
/// without triggering a legacy `SchemaCache::info_schema_at()` full-catalog load (#1612).
/// Returns `Ok(None)` when `Domain` has no loaded `InfoSchema` yet.
fn resolve_use_db_from_domain(
    domain: &Domain,
    db: &str,
) -> Result<Option<(String, String)>, SqlError> {
    let Some(dom_is) = domain.info_schema_uncounted() else {
        return Ok(None);
    };
    let Some(dbinfo) = dom_is.schema_by_name(&tidb_parser::model::CIStr::new(db)) else {
        return Err(SqlError::bad_db(db));
    };
    let db_collate = tidb_executor::simple::use_db_collate(&dbinfo.charset, &dbinfo.collate);
    Ok(Some((db.to_owned(), db_collate)))
}

/// Checks resident `Domain` metadata for PoC-incompatible table kinds during standby
/// `COM_STMT_PREPARE`, without ever triggering a TiKV read or legacy `SchemaCache` load (#1612).
fn check_standby_prepare_incompat_from_domain(
    domain: &Domain,
    current_db: Option<&str>,
    sel: &Select,
) -> Result<(), SqlError> {
    let Some(from) = &sel.from else {
        return Ok(());
    };
    let Some(dom_is) = domain.info_schema_uncounted() else {
        return Ok(());
    };
    let db = if from.schema.is_empty() {
        current_db
    } else {
        Some(from.schema.as_str())
    };
    if let Some(db) = db
        && let Ok(Some(tbl_ref)) = dom_is.table_by_name_resident(
            &tidb_parser::model::CIStr::new(db),
            &tidb_parser::model::CIStr::new(&from.name),
        )
    {
        let tbl = tbl_ref.meta();
        if tbl.is_view()
            || tbl.is_sequence()
            || tbl.partition.is_some()
            || tbl.temp_table_type.0 != 0
            || tbl.is_common_handle
        {
            return Err(SqlError::new(
                1235,
                "This version of TiDB doesn't yet support this table type in PoC",
            ));
        }
    }
    Ok(())
}

enum PocExecArgs<'a> {
    Params(Vec<Param>),
    Binary(&'a [tidb_expression::param::BinaryParam]),
}

// glue: direct fixed-width numeric/null BinaryParam -> Literal fast path matching exec_binary_param + param_literal
#[allow(non_upper_case_globals)]
fn try_eval_scalar_binary_params(
    bin_params: &[tidb_expression::param::BinaryParam],
) -> Option<Vec<Literal>> {
    use tidb_base::mysql::*;

    let mut out = Vec::with_capacity(bin_params.len());
    for p in bin_params {
        if p.tp == TypeNull {
            out.push(Literal::Null);
            continue;
        }
        if p.is_null {
            return None;
        }
        let lit = match p.tp {
            TypeTiny => {
                let [b] = p.val.as_slice() else {
                    return None;
                };
                if p.is_unsigned {
                    Literal::UInt(u64::from(*b))
                } else {
                    Literal::Int(i64::from(*b as i8))
                }
            }
            TypeShort | TypeYear => {
                let bytes: [u8; 2] = p.val.as_slice().try_into().ok()?;
                let v = u16::from_le_bytes(bytes);
                if p.is_unsigned {
                    Literal::UInt(u64::from(v))
                } else {
                    Literal::Int(i64::from(v as i16))
                }
            }
            TypeInt24 | TypeLong => {
                let bytes: [u8; 4] = p.val.as_slice().try_into().ok()?;
                let v = u32::from_le_bytes(bytes);
                if p.is_unsigned {
                    Literal::UInt(u64::from(v))
                } else {
                    Literal::Int(i64::from(v as i32))
                }
            }
            TypeLonglong => {
                let bytes: [u8; 8] = p.val.as_slice().try_into().ok()?;
                let v = u64::from_le_bytes(bytes);
                if p.is_unsigned {
                    Literal::UInt(v)
                } else {
                    Literal::Int(v as i64)
                }
            }
            TypeFloat => {
                let bytes: [u8; 4] = p.val.as_slice().try_into().ok()?;
                Literal::Float(f64::from(f32::from_bits(u32::from_le_bytes(bytes))))
            }
            TypeDouble => {
                let bytes: [u8; 8] = p.val.as_slice().try_into().ok()?;
                Literal::Float(f64::from_bits(u64::from_le_bytes(bytes)))
            }
            _ => return None,
        };
        out.push(lit);
    }
    Some(out)
}

// glue: direct Datum -> Literal conversion avoiding intermediate Vec<Param> allocation
#[allow(non_upper_case_globals)]
fn datum_to_literal(d: &tidb_types::datum::Datum) -> Result<Literal, SqlError> {
    use tidb_types::datum::*;
    Ok(match d.kind() {
        KindNull => Literal::Null,
        KindInt64 => Literal::Int(d.get_int64()),
        KindUint64 => Literal::UInt(d.get_uint64()),
        KindFloat32 => Literal::Float(f64::from(d.get_float32())),
        KindFloat64 => Literal::Float(d.get_float64()),
        KindMysqlDecimal => Literal::Decimal(
            String::from_utf8_lossy(&d.get_mysql_decimal().to_string()).into_owned(),
        ),
        KindString | KindBytes => Literal::Str(
            String::from_utf8(d.get_bytes().to_vec())
                .map_err(|_| SqlError::not_supported("non-UTF-8 string parameters"))?,
        ),
        KindMysqlTime | KindMysqlDuration => {
            return Err(SqlError::not_supported("date/time parameters"));
        }
        _ => return Err(SqlError::unknown("unexpected datum parameter kind")),
    })
}

// glue: PoC-path compatibility helper that evaluates raw `BinaryParam` values under a
// statement-scoped `TypeContext` (recording truncation/conversion warnings after `reset_warnings`)
// and converts them into legacy `PocState` `Literal` arguments; retired once the PoC SQL engine is
// replaced by the ported `tidb-session` / `tidb-executor` pipeline.
fn eval_poc_binary_params(
    vars: &tidb_sessionctx::variable::session::SessionVars,
    stmt: &Statement,
    bin_params: &[tidb_expression::param::BinaryParam],
    warnings: &mut Vec<SQLWarn>,
) -> Result<Vec<Literal>, SqlError> {
    use tidb_base::contextutil::WarnHandlerExt as _;

    let sql_mode = tidb_base::mysql::SQLMode(vars.sql_mode);
    let loc = vars.location();
    let mut flags = tidb_types::context::DefaultStmtFlags;
    if matches!(stmt, Statement::Select(_)) {
        flags = flags
            .with_truncate_as_warning(true)
            .with_ignore_zero_in_date(true)
            .with_ignore_invalid_date_err(sql_mode.has_allow_invalid_dates_mode());
    } else {
        flags = flags
            .with_ignore_truncate_err(true)
            .with_ignore_zero_in_date(true)
            .with_ignore_invalid_date_err(sql_mode.has_allow_invalid_dates_mode());
    }
    let check_mb4 = tidb_base::config::get_global_config()
        .instance
        .check_mb4_value_in_utf8
        .load();
    flags = flags
        .with_skip_utf8_check(vars.skip_utf8_check)
        .with_skip_sacii_check(vars.skip_ascii_check)
        .with_skip_utf8mb4_check(!check_mb4)
        .with_allow_negative_to_unsigned(true);
    let handler = Arc::new(tidb_base::contextutil::new_static_warn_handler(0));
    let warn_appender: tidb_types::context::WarnHandler = handler.clone();
    let type_ctx = tidb_types::context::new_context(flags, loc, warn_appender);
    let eval = tidb_expression::util::exec_binary_param(&type_ctx, bin_params);
    warnings.extend(handler.get_warnings());
    let consts = eval.map_err(|e| router::sql_error(&e))?;
    consts.iter().map(|c| datum_to_literal(&c.value)).collect()
}

impl PocState {
    async fn execute_inner_with(
        &mut self,
        stmt_id: u32,
        args: PocExecArgs<'_>,
    ) -> Result<Response, SqlError> {
        self.stmt.stmt_type = None;
        self.stmt.show_warnings = false;
        self.check_admission().map_err(|e| router::sql_error(&e))?;
        let (lowered, reason) = {
            let s = self
                .stmts
                .get(&stmt_id)
                .ok_or_else(|| SqlError::unknown_stmt(stmt_id, "stmt_execute"))?;
            let reason = if s.plan_cache_reason.is_empty() {
                None
            } else {
                Some(s.plan_cache_reason.clone())
            };
            (Arc::clone(&s.lowered), reason)
        };
        self.timer.begin();
        self.mdl = None;
        let start = Instant::now();
        let ts = (needs_ts(&lowered) && !self.synced_mode() && !self.maybe_in_txn())
            .then(|| TsFuture::request(&self.shared.kv));
        let (pre_params, bin_params) = match args {
            PocExecArgs::Params(p) => (Some(params_to_literals(p)?), None),
            PocExecArgs::Binary(b) => (None, Some(b)),
        };
        self.stmt
            .start_prepared(stmt_type(&lowered.stmt), start.elapsed());
        self.reset_warnings(&lowered.stmt);
        let params = if let Some(params) = pre_params {
            params
        } else {
            let bin = bin_params.expect("binary args present when pre_params is None");
            if let Some(fast) = try_eval_scalar_binary_params(bin) {
                let needs_default_vars = self.default_vars.is_none()
                    || (!self.default_vars_loaded
                        && self.globals.as_ref().is_some_and(|c| !c.needs_rebuild()));
                if needs_default_vars {
                    self.default_vars()?;
                }
                fast
            } else {
                let mut eval_warns = Vec::new();
                let eval = {
                    let vars = self.default_vars()?;
                    eval_poc_binary_params(vars, &lowered.stmt, bin, &mut eval_warns)
                };
                self.warnings.extend(eval_warns);
                eval?
            }
        };
        // Go's `GetPlanFromPlanCache` warns `skip prepared plan-cache: <reason>` on every
        // EXECUTE of a statement prepared as uncacheable (#512).
        if let Some(reason) = reason {
            self.warnings.extend(plan_cache::execute_warnings(&reason));
        }
        // No plan cache: every execute plans again (Go counts a prepared plan cache miss).
        tidb_metrics::plan_cache_miss_prepared();
        self.timer.mark(Phase::Parse);
        self.run(&lowered, &params, ts).await
    }

    async fn execute_inner(
        &mut self,
        stmt_id: u32,
        params: Vec<Param>,
    ) -> Result<Response, SqlError> {
        self.execute_inner_with(stmt_id, PocExecArgs::Params(params))
            .await
    }

    async fn execute_inner_binary(
        &mut self,
        stmt_id: u32,
        params: Vec<tidb_expression::param::BinaryParam>,
    ) -> Result<Response, SqlError> {
        self.execute_inner_with(stmt_id, PocExecArgs::Binary(&params))
            .await
    }

    async fn execute_inner_binary_ref(
        &mut self,
        stmt_id: u32,
        params: &[tidb_expression::param::BinaryParam],
    ) -> Result<Response, SqlError> {
        self.execute_inner_with(stmt_id, PocExecArgs::Binary(params))
            .await
    }

    fn finish_off_execute(&mut self, r: &Result<Response, SqlError>) {
        self.prev_stmt = if self.stmt.show_warnings {
            router::LastStmtInfo::from_poc_show_warnings(&self.prev_stmt, r)
        } else {
            let is_select = self.stmt.stmt_type == Some(StmtType::Select);
            router::LastStmtInfo::from_poc_stmt(&self.prev_stmt, r, is_select)
        };
    }

    async fn use_db_inner(&mut self, db: &str) -> Result<(), SqlError> {
        if let Some(pm) = &self.privilege_manager
            && !pm.db_is_visible(&self.active_roles, db)
        {
            return Err(SqlError::db_access_denied(
                &self.auth_user,
                &self.auth_host,
                db,
            ));
        }
        // In synced mode, resolve the database directly from `Domain::info_schema_uncounted()`
        // instead of `self.name_schema()`, which would trigger a full-catalog legacy
        // `SchemaCache::info_schema_at()` load (#1612).
        if self.synced_mode()
            && let Some(domain) = self.shared.domain.as_deref()
            && let Some((resolved_db, db_collate)) = resolve_use_db_from_domain(domain, db)?
        {
            self.current_db = Some(resolved_db);
            self.collation_database = Some(db_collate);
            return Ok(());
        }
        let is = self.name_schema().await?;
        let Some(dbinfo) = is.schema_by_name(db) else {
            return Err(SqlError::bad_db(db));
        };
        let db_collate = tidb_executor::simple::use_db_collate(&dbinfo.charset, &dbinfo.collate);
        self.current_db = Some(db.to_owned());
        self.collation_database = Some(db_collate);
        Ok(())
    }
}

/// The schema version the router compares with the new stack's
/// ([`router::PocEngine::admissible_schema_version`]): the synced schema's, only while the
/// schema sync admits statements on the new stack ([`poc_domain::Registry::new_stack_schema_version`]);
/// `None` without schema sync. Never the ADR 0003 cache's newest entry: that one is not
/// covered by the schema lease or the node's registration.
// glue: VS1 plan §4.1 (the PoC's side of the router's InfoSchema version check)
pub(crate) fn router_schema_version(registry: Option<&PocRegistry>) -> Option<i64> {
    registry?.new_stack_schema_version().ok()
}

impl router::PocEngine for PocState {
    fn admissible_schema_version(&self) -> Option<i64> {
        router_schema_version(self.poc_registry.as_deref())
    }

    fn in_txn(&self) -> bool {
        // The prototype holds explicit and `autocommit = 0` transactions (D05.4 spec §6.3).
        self.txn.is_some()
    }

    fn txn_write_error(&mut self, stmt: &tidb_parser::ast::Stmt) -> Option<SqlError> {
        PocState::txn_write_error(self, stmt)
    }

    fn values(&self) -> PocValues {
        self.poc_values()
    }

    fn set_applied(&self) -> usize {
        self.set_applied
    }

    fn set_db_from_new(&mut self, db: Option<String>, collation_database: Option<String>) {
        self.current_db = db;
        if collation_database.is_some() {
            self.collation_database = collation_database;
        }
    }

    fn set_resource_group_from_new(&mut self, name: String) {
        if let Ok(vars) = self.default_vars_mut() {
            vars.set_resource_group_name(&name);
        }
    }

    fn set_active_roles_from_new(&mut self, roles: Vec<tidb_parser::auth::RoleIdentity>) {
        self.active_roles = roles;
    }

    // glue: the PoC side of the new-stack SET back-sync (specs/D12.12-set §3.3)
    fn set_session_values_from_new(&mut self, changed: &[(String, String)]) -> Vec<String> {
        let Ok(vars) = self.default_vars_mut() else {
            return changed.iter().map(|(n, _)| n.clone()).collect();
        };
        let mut unfit = Vec::new();
        let mut written = Vec::with_capacity(changed.len());
        for (name, value) in changed {
            // Go's `SetSystemVarWithoutValidation`: the value is the new session's, already
            // validated there.
            if vars.set_system_var_without_validation(name, value).is_err() {
                unfit.push(name.clone());
                continue;
            }
            if !honours_session_value(name, value) {
                unfit.push(name.clone());
            }
            written.push((name.clone(), value.clone()));
        }
        for (name, value) in changed {
            match name.as_str() {
                "character_set_client" => self.charset = value.clone(),
                "collation_connection" => self.collation = value.clone(),
                "character_set_results" => {
                    self.results_charset = (!value.is_empty()).then(|| value.clone());
                }
                _ => {}
            }
        }
        record_session_values(&mut self.session_values, written, false);
        unfit
    }

    fn begin_command(&mut self) {
        self.timer.begin();
        self.mdl = None;
        self.stmt.stmt_type = None;
        self.stmt.show_warnings = false;
    }

    fn start_statement(&mut self, kind: StmtType, parse: Duration) {
        self.stmt.start(kind, parse);
        self.timer.mark(Phase::Parse);
    }

    fn start_new_stack_statement(&mut self, kind: StmtType, parse: Duration) {
        self.stmt.start_new_stack(kind, parse);
        self.timer.mark(Phase::Parse);
    }

    fn start_fallback_statement(
        &mut self,
        kind: StmtType,
        parse: Duration,
        stmt_already_counted: bool,
        compile_already_recorded: bool,
    ) {
        self.stmt
            .start_fallback(kind, parse, stmt_already_counted, compile_already_recorded);
        self.timer.mark(Phase::Parse);
    }

    fn run<'a>(
        &'a mut self,
        lowered: &'a Lowered,
    ) -> router::BoxFut<'a, Result<Response, SqlError>> {
        Box::pin(self.run_query(lowered))
    }

    fn prepare(
        &mut self,
        stmt_id: u32,
        lowered: Lowered,
    ) -> router::BoxFut<'_, Result<PreparedInfo, SqlError>> {
        Box::pin(self.prepare_lowered(stmt_id, lowered))
    }

    fn prepare_standby(
        &mut self,
        stmt_id: u32,
        lowered: Lowered,
    ) -> router::BoxFut<'_, Result<PreparedInfo, SqlError>> {
        Box::pin(self.prepare_standby_lowered(stmt_id, lowered))
    }

    fn execute(
        &mut self,
        stmt_id: u32,
        params: Vec<Param>,
    ) -> router::BoxFut<'_, Result<Response, SqlError>> {
        Box::pin(self.execute_inner(stmt_id, params))
    }

    fn execute_binary(
        &mut self,
        stmt_id: u32,
        params: Vec<tidb_expression::param::BinaryParam>,
    ) -> router::BoxFut<'_, Result<Response, SqlError>> {
        Box::pin(self.execute_inner_binary(stmt_id, params))
    }

    fn execute_binary_ref<'a>(
        &'a mut self,
        stmt_id: u32,
        params: &'a [tidb_expression::param::BinaryParam],
    ) -> router::BoxFut<'a, Result<Response, SqlError>> {
        Box::pin(self.execute_inner_binary_ref(stmt_id, params))
    }

    fn close(&mut self, stmt_id: u32) {
        self.stmts.remove(&stmt_id);
    }

    fn clear_warnings(&mut self) {
        self.warnings.clear();
    }

    fn warning_count(&self) -> i64 {
        self.warnings.len() as i64
    }

    fn warnings(&self) -> Vec<SQLWarn> {
        self.warnings.clone()
    }

    fn set_cacheability(&mut self, stmt_id: u32, c: plan_cache::PrepareCacheability) {
        if let Some(s) = self.stmts.get_mut(&stmt_id) {
            s.plan_cache_reason = c.reason;
        }
        self.warnings.extend(c.warnings);
    }

    fn set_prev_stmt(&mut self, last: &router::LastStmtInfo) {
        self.prev_stmt = last.clone();
    }

    fn isolation_one_shot(
        &self,
    ) -> Option<tidb_sessionctx::variable::session_state::TxnIsolationLevelOneShot> {
        self.default_vars
            .as_deref()
            .map(|v| v.state.txn_isolation_level_one_shot.clone())
    }

    fn set_isolation_one_shot(
        &mut self,
        one_shot: tidb_sessionctx::variable::session_state::TxnIsolationLevelOneShot,
    ) {
        if self.default_vars.is_none()
            && one_shot.state == tidb_sessionctx::variable::session_state::OneShotState::OneShotDef
            && one_shot.value.is_empty()
        {
            return;
        }
        if let Ok(vars) = self.default_vars_mut() {
            vars.state.txn_isolation_level_one_shot = one_shot;
        }
    }

    fn set_new_in_txn(&mut self, in_txn: bool) {
        self.new_in_txn = in_txn;
    }

    fn append_error_warning(&mut self, warn: SQLWarn) {
        self.warnings.push(warn);
    }

    fn set_show_warnings(&mut self) {
        self.stmt.show_warnings = true;
    }
}

/// The rows of `mysql.tidb` (`VARIABLE_NAME`, `VARIABLE_VALUE`), read once at server start:
/// what Go's `BootstrapSession` reads from it, the system time zone and the collation
/// framework.
pub struct TidbTable {
    rows: Vec<Vec<Value>>,
}

impl TidbTable {
    /// Reads `mysql.tidb` at a fresh TSO, loading only the `mysql` database's metadata and
    /// dropping the temporary `InfoSchema` immediately (#1611).
    pub async fn read(kv: &KvClient) -> Result<TidbTable, SqlError> {
        Ok(TidbTable {
            rows: tidb_table_rows(kv).await?,
        })
    }

    fn value(&self, name: &str) -> Option<Option<&[u8]>> {
        let row = self
            .rows
            .iter()
            .find(|r| r.first() == Some(&Value::from(name)))?;
        Some(match row.get(1) {
            Some(Value::Bytes(b)) => Some(b.as_slice()),
            _ => None,
        })
    }

    /// The value of row `name`, as Go's `session.getTableValue` (session.go:1264) reads it:
    /// a missing row is `errResultIsEmpty` (8117 "Result is empty"); a NULL value is ""
    /// (`Datum.ToString` of a NULL datum).
    // glue: getTableValue(mysql.tidb, name) on the prototype's mysql.tidb snapshot
    fn table_value(&self, name: &str) -> Result<String, SqlError> {
        // Go's `errResultIsEmpty` (`dbterror.ClassExecutor.NewStd(errno.ErrResultIsEmpty)`).
        let value = self
            .value(name)
            .ok_or_else(|| router::sql_error(&tidb_base::dbterror::exeerrors::ErrResultIsEmpty))?;
        Ok(String::from_utf8_lossy(value.unwrap_or_default()).into_owned())
    }

    /// `new_collation_enabled` (set once at cluster bootstrap). Only the exact values `True`
    /// and `False` are accepted; any other value (also NULL, read as "") logs Go's warning and
    /// counts as `False`. A missing row is Go's `errResultIsEmpty`, which fails the server
    /// start (`BootstrapSession`, session.go:3699-3702). Every cluster Go bootstraps has the
    /// row (`doDMLWorks` writes it, `upgradeToVer40` adds it to older clusters).
    // go: loadCollationParameter L2 (reads the prototype's mysql.tidb snapshot instead of a restricted SQL)
    pub fn new_collation_enabled(&self) -> Result<bool, SqlError> {
        let para = self.table_value("new_collation_enabled")?;
        if para == "True" {
            return Ok(true);
        } else if para == "False" {
            return Ok(false);
        }
        tidb_base::log_warn!(
            "Unexpected value of 'new_collation_enabled' in 'mysql.tidb', use 'False' instead",
            "value" => para.as_str()
        );
        Ok(false)
    }

    /// Hands the cluster's collation framework flag to the collation package, as Go's
    /// `BootstrapSession` does right after `loadCollationParameter` (session.go:3698-3703):
    /// `collate.SetNewCollationEnabledForTest`, which also switches gbk's default collation to
    /// `gbk_chinese_ci` under the new framework (`switchDefaultCollation`, charset.go:20), the
    /// default `SET NAMES gbk` and `character_set_connection = gbk` pick.
    // glue: BootstrapSession's collate.SetNewCollationEnabledForTest(loadCollationParameter(...)) on the prototype's mysql.tidb read
    pub fn apply_new_collation_enabled(enabled: bool) {
        tidb_types::collate::set_new_collation_enabled_for_test(enabled);
    }

    /// Feeds `mysql.tidb.tidb_server_version` into [`tidb_domain::UpgradeGuard`] for Layer 1
    /// bootstrap baseline observation (warn-only; never blocks queries).
    pub fn observe_upgrade_guard(&self, guard: &tidb_domain::UpgradeGuard) {
        if let Some(Some(raw)) = self.value("tidb_server_version") {
            let ver = String::from_utf8_lossy(raw);
            guard.observe_bootstrap_version_for(tidb_domain::BootstrapSource::PocSession, &ver);
        }
    }

    /// Loads the cluster's system time zone: `system_tz`, written at bootstrap from
    /// `InferSystemTZ`. Go's `BootstrapSession` reads it with `getTableValue` (session.go:3692),
    /// fails when the row is missing (`errResultIsEmpty`) and hands it to
    /// `timeutil.SetSystemTZ`; the server start then copies it into `@@system_time_zone`
    /// (`setSystemTimeZoneVariable`, server.go:1133), which keeps its default "CST" when the
    /// zone is "" or "System".
    // glue: BootstrapSession's getTableValue(mysql.tidb, system_tz) on the prototype's mysql.tidb read, then the server start
    pub fn load_system_tz(&self) -> Result<(), SqlError> {
        let tz = self.table_value("system_tz")?;
        tidb_base::timeutil::set_system_tz(&tz);
        tidb_server::server::set_system_time_zone_variable();
        Ok(())
    }
}

/// Reads `new_collation_enabled` from `mysql.tidb` ([`TidbTable::new_collation_enabled`]).
pub async fn detect_new_collation(kv: &KvClient) -> Result<bool, SqlError> {
    TidbTable::read(kv).await?.new_collation_enabled()
}

/// Whether a startup `mysql.tidb` read failure is transient (e.g. busy TiKV / per-try read
/// timeout) and safe to retry within `MetaReadPolicy::retry_budgeted`.
fn is_retryable_tidb_table_error(err: &SqlError) -> bool {
    !matches!(
        err.code,
        tidb_base::errno::ErrNoSuchTable
            | tidb_base::errno::ErrBadDB
            | tidb_base::errno::ErrParse
            | tidb_base::errno::ErrNotSupportedYet
            | tidb_base::errno::ErrResultIsEmpty
            | tidb_base::errno::ErrBadField
    )
}

/// Retries a startup `mysql.tidb` read attempt under `policy` so a single stalled TiKV chunk
/// during a busy-cluster restart does not immediately abort node boot.
async fn read_tidb_table_rows_with_policy<F, Fut>(
    policy: &tidb_domain::MetaReadPolicy,
    schema_lease: Duration,
    op: F,
) -> Result<Vec<Vec<Value>>, SqlError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<Vec<Value>>, SqlError>>,
{
    policy
        .retry_budgeted(schema_lease, None, is_retryable_tidb_table_error, op)
        .await
}

/// The rows `(VARIABLE_NAME, VARIABLE_VALUE)` of `mysql.tidb` at a fresh TSO.
///
/// Loads only the `mysql` database's metadata via [`tidb_meta::InfoSchema::load_single_db`]
/// and drops it immediately after reading `mysql.tidb` — never populating a persistent
/// [`SchemaCache`] or scanning user databases (#1611).
async fn tidb_table_rows(kv: &KvClient) -> Result<Vec<Vec<Value>>, SqlError> {
    let policy = tidb_domain::MetaReadPolicy::default();
    let per_try_timeout = policy.timeout_for(tidb_domain::MetaReadTier::FullLoad);
    read_tidb_table_rows_with_policy(&policy, tidb_domain::DEFAULT_SCHEMA_LEASE, || async {
        let ts = kv.current_ts().await.map_err(kv_error)?;
        let mut meta_snapshot = kv.snapshot_with_options(
            ts,
            poc_kv::ReadOptions::internal_meta(Some(per_try_timeout)),
        );
        let is = InfoSchema::load_single_db(&mut meta_snapshot, "mysql")
            .await
            .map_err(kv_error)?;
        let lowered =
            tidb_sql::parse_and_lower("SELECT VARIABLE_NAME, VARIABLE_VALUE FROM mysql.tidb")?;
        let Statement::Select(sel) = &lowered.stmt else {
            unreachable!("a SELECT")
        };
        let plan = tidb_sql::plan_select(
            sel,
            &is,
            PlanContext {
                current_db: None,
                params: &[],
                describe_only: false,
            },
        )?;
        let mut snapshot = kv.snapshot_with_options(
            ts,
            poc_kv::ReadOptions::internal_meta(Some(per_try_timeout)),
        );
        let cx = ExecContext {
            dag: DagContext::select_utc(),
            schema_version: is.version(),
            killer: None,
            kill_cancel: None,
        };
        poc_executor::execute(&plan, &mut snapshot, &cx).await
    })
    .await
}

/// Parses a `COM_STMT_PREPARE` raw-byte payload matching Go `pkg/executor/prepared.go:118-123`:
/// empty (`0`) and multi-statement (`> 1`) payloads return `8115 (HY000): Can not prepare
/// multiple statements` (`ErrPrepareMulti`), preserving raw-byte parse errors. Both checks come
/// before Go's `ResetContextOfStmt` (`prepared.go:126`): a caller records that its error came
/// from here, and [`server_driver`]'s prepare adapter keeps the earlier statement's state.
pub(crate) fn parse_prepare_bytes(
    sql: &[u8],
    opts: &tidb_parser::ParseOptions,
) -> Result<tidb_parser::ast::Stmt, SqlError> {
    let out = tidb_parser::parse_bytes(sql, opts)
        .map_err(|e| tidb_sql::ir::parse_error_bytes(sql, &e))?;
    let mut stmts = out.stmts;
    if stmts.len() != 1 {
        return Err(router::sql_error(
            &tidb_base::dbterror::exeerrors::ErrPrepareMulti,
        ));
    }
    Ok(stmts.remove(0))
}

#[cfg(test)]
mod fence_tests {

    use super::*;

    /// The session the prototype's `SET` validates against, as `Session::default_session`
    /// makes it: over a sysvar cache built from these rows of `mysql.global_variables` (the
    /// loader's rebuild), or over the compiled defaults when there are none.
    /// D12.12 SET1 (`specs/D12.12-set` §3.3): the values written back from a new-stack `SET`
    /// that the prototype cannot execute with are the ones its own `SET` refuses.
    #[test]
    fn honours_session_value_matches_the_prototype_set_limits() {
        for (name, value, want) in [
            ("sql_mode", "ANSI_QUOTES,STRICT_TRANS_TABLES", true),
            ("sql_mode", "PAD_CHAR_TO_FULL_LENGTH", false),
            ("sql_mode", "ansi_quotes,pad_char_to_full_length", false),
            ("character_set_client", "latin1", true),
            ("character_set_connection", "gbk", true),
            ("character_set_results", "", true),
            ("character_set_results", "gb18030", false),
            ("character_set_client", "gb18030", false),
            ("collation_connection", "gb18030_bin", true),
            ("time_zone", "+08:00", true),
        ] {
            assert_eq!(honours_session_value(name, value), want, "{name}={value}");
        }
        let mut session = validation_session(&[]);
        for sql in [
            "SET sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'",
            "SET character_set_results = 'gb18030'",
        ] {
            let (_, res) = run_over(&mut session, sql);
            assert!(res.is_err(), "{sql}");
        }
    }

    fn validation_session(rows: &[(&str, &str)]) -> tidb_session::Session {
        let mut s = router::newstack::new_test_session(Box::new(cluster_globals(rows)));
        s.load_common_global_variables_if_needed().unwrap();
        s
    }

    /// The cluster's global values: a sysvar cache built from these rows of
    /// `mysql.global_variables`, or the compiled defaults when there are none.
    fn cluster_globals(rows: &[(&str, &str)]) -> router::newstack::ClusterGlobals {
        if rows.is_empty() {
            router::newstack::ClusterGlobals::compiled_defaults()
        } else {
            let table: HashMap<String, String> = rows
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            let cache = tidb_systable::sysvar_cache::SysVarCache::new();
            cache.rebuild(None, &mut || Ok(table.clone())).unwrap();
            router::newstack::ClusterGlobals::new(Arc::new(cache))
        }
    }

    /// `SET` on the prototype as `Session::set` runs it, validated against `session`: the
    /// change of each applied assignment, in order, and the statement's result.
    fn run_over(
        session: &mut tidb_session::Session,
        sql: &str,
    ) -> (Vec<SetChange>, Result<(), SqlError>) {
        let Statement::Set(a) = tidb_sql::parse_and_lower(sql).unwrap().stmt else {
            panic!("{sql}");
        };
        let mut changes = Vec::new();
        let (applied, result) = run_set(session.vars_mut(), &a, |c| changes.push(c));
        assert_eq!(applied, changes.len(), "{sql}");
        (changes, result)
    }

    /// `run_over` with the compiled defaults (the cache not built yet).
    fn run(sql: &str) -> (Vec<SetChange>, Result<(), SqlError>) {
        run_over(&mut validation_session(&[]), sql)
    }

    /// Validations that read another variable read the cluster's global value (the loader's
    /// sysvar cache), as Go's session does: with `tidb_skip_isolation_level_check` and
    /// `tidb_enable_noop_functions` ON on the cluster, Go accepts these SETs; with the
    /// defaults, both are rejected with Go's errors.
    #[test]
    fn validation_reads_the_cluster_global_values() {
        let isolation = "SET transaction_isolation = 'SERIALIZABLE'";
        let read_only = "SET transaction_read_only = 1";
        let whole = |r: Result<(), SqlError>| {
            let e = r.unwrap_err();
            (e.code, e.state.to_string(), e.message)
        };
        let mut defaults = validation_session(&[]);
        assert_eq!(
            whole(run_over(&mut defaults, isolation).1),
            (
                8048,
                "HY000".to_owned(),
                "The isolation level 'SERIALIZABLE' is not supported. Set tidb_skip_isolation_level_check=1 to skip this error".to_owned()
            )
        );
        assert_eq!(
            whole(run_over(&mut defaults, read_only).1),
            (
                1235,
                "42000".to_owned(),
                "function READ ONLY has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions".to_owned()
            )
        );
        // The same with a built cache whose rows leave the switches at their defaults.
        let mut cluster_off = validation_session(&[("sql_mode", "")]);
        assert_eq!(
            run_over(&mut cluster_off, isolation).1.unwrap_err().code,
            8048
        );
        assert_eq!(
            run_over(&mut cluster_off, read_only).1.unwrap_err().code,
            1235
        );

        let mut skip_on = validation_session(&[("tidb_skip_isolation_level_check", "ON")]);
        let (changes, result) = run_over(&mut skip_on, isolation);
        result.unwrap();
        assert_eq!(names_and_results(&changes), vec![(None, None)]);
        assert_eq!(
            changes[0].values,
            [(
                "transaction_isolation".to_owned(),
                "SERIALIZABLE".to_owned()
            )]
        );
        // Go's validation appends its warning to the statement (`checkIsolationLevel`).
        assert_eq!(
            warnings(&changes),
            [(
                8048,
                "The isolation level 'SERIALIZABLE' is not supported. Set \
                 tidb_skip_isolation_level_check=1 to skip this error"
                    .to_owned()
            )]
        );
        assert!(
            run_over(
                &mut skip_on,
                "SET transaction_isolation = 'READ-UNCOMMITTED'"
            )
            .1
            .is_ok()
        );
        assert_eq!(run_over(&mut skip_on, read_only).1.unwrap_err().code, 1235);
        // The warnings are moved into the changes, none is left in the statement context.
        assert_eq!(skip_on.vars().stmt_ctx().warning_count(), 0);

        let mut noop_on = validation_session(&[("tidb_enable_noop_functions", "ON")]);
        let (changes, result) = run_over(&mut noop_on, read_only);
        result.unwrap();
        assert_eq!(names_and_results(&changes), vec![(None, None)]);
        assert_eq!(run_over(&mut noop_on, isolation).1.unwrap_err().code, 8048);
    }

    type NamesAndResults = (Option<(String, String)>, Option<Option<String>>);
    type NameValue = (String, String);

    /// What each change sets of the prototype's own connection state.
    fn names_and_results(changes: &[SetChange]) -> Vec<NamesAndResults> {
        changes
            .iter()
            .map(|c| (c.names.clone(), c.results.clone()))
            .collect()
    }

    /// The code and message of every warning the changes carry.
    fn warnings(changes: &[SetChange]) -> Vec<(u16, String)> {
        changes
            .iter()
            .flat_map(|c| &c.warnings)
            .map(|w| {
                let e = router::sql_error(&w.err);
                (e.code, e.message)
            })
            .collect()
    }

    /// A `SET` that succeeds: what it changes of the prototype's connection state; or its
    /// error.
    fn set(sql: &str) -> Result<NamesAndResults, SqlError> {
        let (changes, result) = run(sql);
        result?;
        let mut all: NamesAndResults = (None, None);
        for (names, results) in names_and_results(&changes) {
            all.0 = names.or(all.0);
            all.1 = results.or(all.1);
        }
        Ok(all)
    }

    /// A `SET` that succeeds: the session variables it changed, with their values after it,
    /// and its warnings.
    fn set_values(sql: &str) -> (Vec<NameValue>, Vec<(u16, String)>) {
        let (changes, result) = run(sql);
        result.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let values = changes.iter().flat_map(|c| c.values.clone()).collect();
        (values, warnings(&changes))
    }

    /// The whole client error: code, SQLSTATE and message.
    fn err(sql: &str) -> (u16, String, String) {
        let e = set(sql).unwrap_err();
        (e.code, e.state.to_string(), e.message)
    }

    /// `SET autocommit` takes every value Go's `checkBoolSystemVar` accepts (D05.4 spec §6:
    /// `autocommit = 0` starts read-only transactions, it was 1235) and leaves Go's
    /// normalized value in the session variables.
    #[test]
    fn autocommit_is_accepted() {
        for (sql, want) in [
            ("SET autocommit = 0", "OFF"),
            ("SET autocommit = OFF", "OFF"),
            ("SET @@autocommit = 'off'", "OFF"),
            ("SET AUTOCOMMIT = 0", "OFF"),
            ("SET autocommit = 1", "ON"),
            ("SET autocommit = ON", "ON"),
            ("SET autocommit = 'on'", "ON"),
            ("SET autocommit = TRUE", "ON"),
            ("SET autocommit = DEFAULT", "ON"),
        ] {
            assert_eq!(set(sql), Ok((None, None)), "{sql}");
            let (values, warnings) = set_values(sql);
            assert_eq!(
                values,
                vec![("autocommit".to_owned(), want.to_owned())],
                "{sql}"
            );
            assert!(warnings.is_empty(), "{sql}");
        }
    }

    /// `SET autocommit = 1` from off ends the transaction (Go's hook), also when a later
    /// assignment of the statement fails; from on, or turning it off, it does not. Each
    /// statement runs after the ones before it in the same session.
    #[test]
    fn autocommit_turned_on_ends_the_transaction() {
        let mut session = validation_session(&[]);
        for (sql, ends) in [
            ("SET autocommit = 1", false),
            ("SET autocommit = 0", false),
            ("SET autocommit = 0", false),
            ("SET autocommit = 1", true),
            ("SET autocommit = 0, autocommit = 1, autocommit = 0", true),
            ("SET autocommit = ON, group_concat_max_len = 'abc'", true),
            ("SET autocommit = 'abc'", false),
        ] {
            let Statement::Set(a) = tidb_sql::parse_and_lower(sql).unwrap().stmt else {
                unreachable!()
            };
            let vars = session.vars_mut();
            let mut autocommit = vars.is_autocommit();
            let mut turned_on = false;
            let _ = run_set(vars, &a, |c| {
                turned_on |= autocommit_turns_on(&mut autocommit, &c.values);
            });
            assert_eq!(turned_on, ends, "{sql}");
            assert_eq!(autocommit, session.vars_mut().is_autocommit(), "{sql}");
        }
    }

    /// A value Go's `SysVar.Validate` rejects is Go's error, with the value in the message
    /// (#489): `checkBoolSystemVar` accepts only ON / OFF / 0 / 1 for autocommit.
    #[test]
    fn autocommit_value_is_validated_as_go_does() {
        for (sql, value) in [
            ("SET autocommit = 'abc'", "abc"),
            ("SET @@session.autocommit = 'false'", "false"),
            ("SET autocommit = 2", "2"),
            ("SET autocommit = NULL", ""),
        ] {
            assert_eq!(
                err(sql),
                (
                    1231,
                    "42000".to_owned(),
                    format!("Variable 'autocommit' can't be set to the value of '{value}'")
                ),
                "{sql}"
            );
        }
        // A value the prototype cannot evaluate is not supported (it was 1231 without a value).
        assert_eq!(
            err("SET autocommit = 1 + 1"),
            (
                1235,
                "42000".to_owned(),
                "This version of TiDB doesn't yet support 'this SET value'".to_owned()
            )
        );
    }

    /// An unknown sql_mode is the parser's `ErrWrongValueForVar` (`mysql.NewErr`, not a TiDB
    /// error), which Go's `writeError` sends as `ErrUnknown` with its text (#489). The mode is
    /// named upper case (`FormatSQLModeStr` runs first).
    #[test]
    fn sql_mode_is_validated_as_go_does() {
        for (sql, mode) in [
            ("SET sql_mode = 'NOSUCHMODE'", "NOSUCHMODE"),
            (
                "SET sql_mode = 'strict_trans_tables,nosuchmode'",
                "NOSUCHMODE",
            ),
            // Validation comes before the prototype's PAD_CHAR_TO_FULL_LENGTH fence.
            ("SET sql_mode = 'PAD_CHAR_TO_FULL_LENGTH,x'", "X"),
        ] {
            assert_eq!(
                err(sql),
                (
                    1105,
                    "HY000".to_owned(),
                    format!(
                        "ERROR 1231 (42000): Variable 'sql_mode' can't be set to the value of \
                         '{mode}'"
                    )
                ),
                "{sql}"
            );
        }
        for sql in [
            "SET sql_mode = ''",
            "SET sql_mode = 'strict_trans_tables'",
            "SET sql_mode = 'ANSI'",
            "SET @@sql_mode = 'ONLY_FULL_GROUP_BY,NO_ZERO_DATE'",
            "SET sql_mode = DEFAULT",
        ] {
            assert_eq!(set(sql), Ok((None, None)), "{sql}");
        }
        assert_eq!(
            err("SET sql_mode = 'pad_char_to_full_length'"),
            (
                1235,
                "42000".to_owned(),
                "This version of TiDB doesn't yet support 'this sql_mode \
                 (PAD_CHAR_TO_FULL_LENGTH changes CHAR results)'"
                    .to_owned()
            )
        );
    }

    /// The other variables the prototype accepts are validated too: Go's errors for an
    /// unknown charset or collation, a value that is not a number.
    #[test]
    fn accepted_variables_are_validated_as_go_does() {
        // `charset.GetCharsetInfo`: an `errors.Errorf`, so `ErrUnknown`.
        assert_eq!(
            err("SET character_set_client = 'nosuch'"),
            (
                1105,
                "HY000".to_owned(),
                "Unknown charset nosuch".to_owned()
            )
        );
        assert_eq!(
            err("SET collation_connection = 'nosuch'"),
            (
                1273,
                "HY000".to_owned(),
                "Unknown collation: 'nosuch'".to_owned()
            )
        );
        assert_eq!(
            err("SET max_execution_time = 'abc'"),
            (
                1232,
                "42000".to_owned(),
                "Incorrect argument type to variable 'max_execution_time'".to_owned()
            )
        );
        assert_eq!(
            set("SET character_set_results = NULL"),
            Ok((None, Some(None)))
        );
        assert_eq!(
            set("SET NAMES latin1, autocommit = 1, character_set_results = 'utf8mb4'"),
            Ok((
                Some(("latin1".to_owned(), "latin1_bin".to_owned())),
                Some(Some("utf8mb4".to_owned()))
            ))
        );
        // Go's `SetExecutor.Next`: the first failing assignment ends the statement with its
        // error; the assignments before it stay applied, the ones after it are not run.
        let (changes, result) = run("SET NAMES latin1, autocommit = 'abc', NAMES ascii");
        let e = result.unwrap_err();
        assert_eq!(
            (e.code, e.state.to_string(), e.message),
            (
                1231,
                "42000".to_owned(),
                "Variable 'autocommit' can't be set to the value of 'abc'".to_owned()
            )
        );
        assert_eq!(
            names_and_results(&changes),
            [(
                Some(("latin1".to_owned(), "latin1_bin".to_owned())),
                Some(Some("latin1".to_owned()))
            )]
        );
        let (changes, result) = run("SET autocommit = 'abc', NAMES latin1");
        assert_eq!(result.unwrap_err().code, 1231);
        assert!(changes.is_empty());
        // `time_zone` is applied (the prototype keeps nothing of it, the router syncs it),
        // then `max_execution_time` fails.
        let (changes, result) = run("SET time_zone = '+01:00', max_execution_time = 'abc'");
        assert_eq!(result.unwrap_err().code, 1232);
        assert_eq!(names_and_results(&changes), [(None, None)]);
        assert_eq!(
            changes[0].values,
            [("time_zone".to_owned(), "+01:00".to_owned())]
        );
    }

    #[test]
    fn new_collation_flag_accepts_only_go_exact_values() {
        let flag = |v: &[u8]| {
            TidbTable {
                rows: vec![vec![
                    Value::from("new_collation_enabled"),
                    Value::Bytes(v.to_vec()),
                ]],
            }
            .new_collation_enabled()
            .unwrap()
        };
        assert!(flag(b"True"));
        assert!(!flag(b"False"));
        // Go compares with varTrue / varFalse exactly; anything else warns and is false.
        assert!(!flag(b"TRUE"));
        assert!(!flag(b"true"));
        assert!(!flag(b"1"));
        // A NULL value is "" (`Datum.ToString`): the warning, then false.
        let null = TidbTable {
            rows: vec![vec![Value::from("new_collation_enabled"), Value::Null]],
        };
        assert!(!null.new_collation_enabled().unwrap());
    }

    /// A missing `new_collation_enabled` row is Go's `errResultIsEmpty` (`getTableValue`),
    /// which `BootstrapSession` returns, failing the server start.
    #[test]
    fn new_collation_flag_missing_row_is_result_is_empty() {
        let err = TidbTable { rows: vec![] }
            .new_collation_enabled()
            .unwrap_err();
        assert_eq!(err.code, tidb_base::errno::ErrResultIsEmpty);
        assert_eq!(err.message, "Result is empty");
    }

    /// A cluster bootstrapped with the new collation framework (`new_collation_enabled` =
    /// `True` in `mysql.tidb`): after the server start hands the flag to the collation package
    /// (Go's `BootstrapSession` -> `collate.SetNewCollationEnabledForTest`), gbk's default
    /// collation is `gbk_chinese_ci`, so `SET NAMES gbk` and `character_set_connection = gbk`
    /// leave `collation_connection` = `gbk_chinese_ci`, as on Go. Only the `True` case is run:
    /// the flag is process-wide and the other tests here run with the new framework on.
    #[test]
    fn new_collation_bootstrap_switches_gbk_default_collation() {
        let table = TidbTable {
            rows: vec![vec![
                Value::from("new_collation_enabled"),
                Value::Bytes(b"True".to_vec()),
            ]],
        };
        TidbTable::apply_new_collation_enabled(table.new_collation_enabled().unwrap());
        assert!(tidb_types::collate::new_collation_enabled());
        assert_eq!(
            tidb_parser::gocharset::get_default_collation("gbk").unwrap(),
            "gbk_chinese_ci"
        );
        let (changes, result) = run("SET NAMES gbk");
        result.unwrap();
        assert_eq!(
            names_and_results(&changes),
            [(
                Some(("gbk".to_owned(), "gbk_chinese_ci".to_owned())),
                Some(Some("gbk".to_owned()))
            )]
        );
        let mut session = validation_session(&[]);
        let (_, result) = run_over(&mut session, "SET character_set_connection = gbk");
        result.unwrap();
        assert_eq!(
            session.vars_mut().get_system_var("collation_connection"),
            ("gbk_chinese_ci".to_owned(), true)
        );
        // `character_set_server` / `collation_server`: each one's `SetSession` sets the other
        // (sysvar.go:1744-1749, 1916-1922); on Go v8.5.8 `SET character_set_server = gbk`
        // leaves `gbk`, `gbk_chinese_ci`. The values are synced into the new session.
        for (sql, cs, co) in [
            ("SET character_set_server = gbk", "gbk", "gbk_chinese_ci"),
            ("SET collation_server = latin1_bin", "latin1", "latin1_bin"),
            (
                "SET character_set_server = DEFAULT",
                "utf8mb4",
                "utf8mb4_bin",
            ),
        ] {
            let (_, result) = run_over(&mut session, sql);
            result.unwrap();
            let vars = session.vars_mut();
            assert_eq!(vars.get_system_var("character_set_server").0, cs, "{sql}");
            assert_eq!(vars.get_system_var("collation_server").0, co, "{sql}");
            let Statement::Set(a) = tidb_sql::parse_and_lower(sql).unwrap().stmt else {
                panic!("{sql}");
            };
            let mut new = validation_session(&[]);
            let mut diverged = std::collections::BTreeSet::new();
            router::sync::sync_set(
                new.vars_mut(),
                &mut diverged,
                &mut std::collections::BTreeMap::new(),
                true,
                &a,
                &PocValues::default(),
            );
            assert!(diverged.is_empty(), "{sql}: {diverged:?}");
            let vars = new.vars_mut();
            assert_eq!(vars.get_system_var("character_set_server").0, cs, "{sql}");
            assert_eq!(vars.get_system_var("collation_server").0, co, "{sql}");
        }
        // Go: `Unknown charset nosuch` (1105), `Unknown collation: 'nosuch'` (1273), and 1231
        // for NULL.
        assert_eq!(
            err("SET character_set_server = 'nosuch'").0,
            tidb_base::mysql::ErrUnknown
        );
        assert_eq!(err("SET collation_server = 'nosuch'").0, 1273);
        assert_eq!(err("SET character_set_server = NULL").0, 1231);
    }

    /// What Connector/J, Connector/Python, Go-MySQL-Driver and the `mysql` client SET while
    /// connecting (#505) is accepted and written into the prototype's session variables, as
    /// Go's `SetSystemVar` leaves them.
    #[test]
    fn driver_connect_sets_are_accepted() {
        for sql in [
            "SET NAMES utf8mb4",
            "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci",
            "SET NAMES utf8 COLLATE utf8_general_ci",
            "SET character_set_results = NULL",
            "SET SQL_SELECT_LIMIT=DEFAULT",
            "SET autocommit=1, sql_mode='STRICT_TRANS_TABLES'",
            "SET sql_mode = 'NO_BACKSLASH_ESCAPES,ANSI_QUOTES'",
            "SET time_zone = '+00:00'",
            "SET transaction_isolation = 'REPEATABLE-READ'",
            "SET max_execution_time = 0",
        ] {
            assert!(set(sql).is_ok(), "{sql}: {:?}", set(sql));
        }
        assert_eq!(
            set_values(
                "SET group_concat_max_len = 1048576, foreign_key_checks = 0, \
                 innodb_lock_wait_timeout = 100, sql_select_limit = DEFAULT"
            ),
            (
                vec![
                    ("group_concat_max_len".to_owned(), "1048576".to_owned()),
                    ("foreign_key_checks".to_owned(), "OFF".to_owned()),
                    ("innodb_lock_wait_timeout".to_owned(), "100".to_owned()),
                    (
                        "sql_select_limit".to_owned(),
                        "18446744073709551615".to_owned()
                    ),
                ],
                vec![]
            )
        );
        // The noop variables: Go's `setSysVariable` warns (`ErrSettingNoopVariable`) only
        // when `tidb_enable_noop_variables` is OFF; it is ON by default.
        assert_eq!(
            set_values("SET sql_safe_updates = 0, unique_checks = 0"),
            (
                vec![
                    ("sql_safe_updates".to_owned(), "OFF".to_owned()),
                    ("unique_checks".to_owned(), "OFF".to_owned()),
                ],
                vec![]
            )
        );
        // A removed variable is ignored, as Go's `setSysVariable` does, also with GLOBAL: Go
        // checks the name before the scope.
        for sql in [
            "SET tidb_enable_streaming = 1",
            "SET GLOBAL tidb_enable_streaming = 1",
        ] {
            assert_eq!(set_values(sql), (vec![], vec![]), "{sql}");
        }
    }

    /// Go's validation errors of the connect-time SETs (#505), whole: code, SQLSTATE and
    /// message.
    #[test]
    fn connect_set_errors_are_go_errors() {
        let wrong_type = (
            1232,
            "42000".to_owned(),
            "Incorrect argument type to variable 'max_execution_time'".to_owned(),
        );
        assert_eq!(err("SET max_execution_time = 1.5"), wrong_type);
        assert_eq!(
            err("SET max_execution_time = 99999999999999999999"),
            wrong_type
        );
        assert_eq!(err("SET max_execution_time = -1.5"), wrong_type);
        for sql in ["SET nosuch_var = 1", "SET GLOBAL nosuch_var = 1"] {
            assert_eq!(
                err(sql),
                (
                    1193,
                    "HY000".to_owned(),
                    "Unknown system variable 'nosuch_var'".to_owned()
                ),
                "{sql}"
            );
        }
        assert_eq!(
            err("SET GLOBAL max_execution_time = 1"),
            (
                1235,
                "42000".to_owned(),
                "This version of TiDB doesn't yet support 'SET GLOBAL'".to_owned()
            )
        );
        // Go's `setCharset`: `GetCollationByName` (the grammar takes any name after
        // `SET NAMES cs COLLATE`), then the charset check.
        assert_eq!(
            err("SET NAMES utf8mb4 COLLATE nosuch"),
            (
                1273,
                "HY000".to_owned(),
                "Unknown collation: 'nosuch'".to_owned()
            )
        );
        assert_eq!(
            err("SET NAMES utf8mb4 COLLATE latin1_bin"),
            (
                1253,
                "42000".to_owned(),
                "COLLATION 'latin1_bin' is not valid for CHARACTER SET 'utf8mb4'".to_owned()
            )
        );
        // The parser's charset and collation checks (`CharsetName`, `CollationName`).
        let parse = |sql: &str| {
            let e = tidb_sql::parse_and_lower(sql).unwrap_err();
            (e.code, e.state.to_string(), e.message)
        };
        for sql in ["SET NAMES nosuch", "SET CHARACTER SET nosuch"] {
            assert_eq!(
                parse(sql),
                (
                    1115,
                    "42000".to_owned(),
                    "Unknown character set: 'nosuch'".to_owned()
                ),
                "{sql}"
            );
        }
        assert_eq!(
            parse("SELECT 'a' COLLATE nosuch"),
            (
                1273,
                "HY000".to_owned(),
                "Unknown collation: 'nosuch'".to_owned()
            )
        );
    }

    /// What the prototype does not support yet stays 1235: a SET value that is not a literal
    /// (needs the expression rewriter's `rewriteSystemVariable`); a user variable (needs
    /// `getvar`/`setvar`).
    #[test]
    fn unported_connect_sets_are_not_supported() {
        let not_supported = |what: &str| {
            (
                1235,
                "42000".to_owned(),
                format!("This version of TiDB doesn't yet support '{what}'"),
            )
        };
        assert_eq!(
            err("SET sql_mode = CONCAT(@@sql_mode, ',STRICT_TRANS_TABLES')"),
            not_supported("this SET value")
        );
        assert_eq!(err("SET @x = 1"), not_supported("user variables"));
    }

    /// `SET sql_select_limit` takes every value Go's `checkUInt64SystemVar` accepts
    /// (`sessionctx/variable/variable.go:434-462`) and its `SetSession` hook writes
    /// `SelectLimit`: a negative value is 0 with warning 1292, a value that is no `uint64` is
    /// 1232, DEFAULT and the maximum lift the limit.
    #[test]
    fn sql_select_limit_is_accepted_with_go_validation() {
        let mut session = validation_session(&[]);
        let limit = |s: &tidb_session::Session| s.vars().select_limit;
        for (sql, want, want_warnings) in [
            ("SET sql_select_limit = 10", 10, vec![]),
            ("SET @@session.sql_select_limit = 0", 0, vec![]),
            ("SET sql_select_limit = '7'", 7, vec![]),
            (
                "SET @@sql_select_limit = -10",
                0,
                vec![(
                    1292,
                    "Truncated incorrect sql_select_limit value: '-10'".to_owned(),
                )],
            ),
            (
                "SET sql_select_limit = 100000000000",
                100_000_000_000,
                vec![],
            ),
            ("SET sql_select_limit = 2", 2, vec![]),
            ("SET sql_select_limit = DEFAULT", u64::MAX, vec![]),
            ("SET sql_select_limit = 3", 3, vec![]),
            (
                "SET sql_select_limit = 18446744073709551615",
                u64::MAX,
                vec![],
            ),
        ] {
            let (changes, res) = run_over(&mut session, sql);
            res.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            assert_eq!(warnings(&changes), want_warnings, "{sql}");
            assert_eq!(limit(&session), want, "{sql}");
            assert_eq!(
                session.vars().get_system_var("sql_select_limit").0,
                want.to_string(),
                "{sql}"
            );
        }
        run_over(&mut session, "SET sql_select_limit = 5")
            .1
            .unwrap();
        for sql in [
            "SET sql_select_limit = 18446744073709551616",
            "SET sql_select_limit = 1.5",
            "SET sql_select_limit = 'abc'",
            "SET sql_select_limit = ''",
        ] {
            let e = run_over(&mut session, sql).1.unwrap_err();
            assert_eq!(
                (e.code, e.message.as_str()),
                (
                    1232,
                    "Incorrect argument type to variable 'sql_select_limit'"
                ),
                "{sql}"
            );
            assert_eq!(limit(&session), 5, "{sql}: the value is kept");
        }
    }

    /// The prototype's `SHOW`s keep the first `sql_select_limit` rows (the `Limit` Go's
    /// `TryAddExtraLimit` plans over a `SHOW WARNINGS` / `SHOW VARIABLES`; none over `SHOW
    /// ERRORS`), with the column
    /// lengths widened over all rows as Go's show executor widens them before the limit; its
    /// `SELECT`s are refused while the limit is set (Go adds the limit and drops point get, the
    /// prototype does neither).
    #[test]
    fn select_limit_keeps_the_first_rows_of_a_show_and_fences_a_select() {
        let warn = |msg: &str| SQLWarn {
            level: tidb_base::contextutil::WarnLevelWarning.into(),
            err: tidb_base::errors::new(msg.to_owned()),
        };
        let warns = [
            warn("first"),
            warn("a longer second warning"),
            warn("third"),
        ];
        let all = warnings_result_set(&warns, false);
        for (limit, want) in [(u64::MAX, 3), (5, 3), (3, 3), (2, 2), (1, 1), (0, 0)] {
            let mut rs = warnings_result_set(&warns, false);
            apply_select_limit_to_show(&mut rs, limit);
            assert_eq!(rs.rows, all.rows[..want].to_vec(), "{limit}");
            let lens: Vec<_> = rs.columns.iter().map(|c| c.column_length).collect();
            let all_lens: Vec<_> = all.columns.iter().map(|c| c.column_length).collect();
            assert_eq!(lens, all_lens, "{limit}");
        }

        // SHOW WARNINGS through the same helper as the prototype's `run_stmt`; SHOW ERRORS
        // (not in Go's `NeedLimitRSRow`) keeps all its rows, even with the limit 0.
        let errs = [
            SQLWarn {
                level: tidb_base::contextutil::WarnLevelError.into(),
                err: tidb_base::errors::new("first error".to_owned()),
            },
            warn("a warning"),
            SQLWarn {
                level: tidb_base::contextutil::WarnLevelError.into(),
                err: tidb_base::errors::new("second error".to_owned()),
            },
        ];
        let all_errors = warnings_result_set(&errs, true);
        assert_eq!(all_errors.rows.len(), 2);
        for limit in [0, 1, u64::MAX] {
            let mut rs = warnings_result_set(&errs, true);
            apply_select_limit_to_show_warnings(&mut rs, true, limit);
            assert_eq!(rs.rows, all_errors.rows, "SHOW ERRORS, limit {limit}");
            let mut rs = warnings_result_set(&errs, false);
            apply_select_limit_to_show_warnings(&mut rs, false, limit);
            let want = usize::try_from(limit).unwrap_or(usize::MAX).min(3);
            assert_eq!(rs.rows.len(), want, "SHOW WARNINGS, limit {limit}");
        }

        assert_eq!(prototype_select_limit_fence(u64::MAX), Ok(()));
        for limit in [0, 1, 100_000_000_000, u64::MAX - 1] {
            let e = prototype_select_limit_fence(limit).unwrap_err();
            assert_eq!(
                (e.code, e.state.to_string(), e.message),
                (
                    1235,
                    "42000".to_owned(),
                    "This version of TiDB doesn't yet support 'sql_select_limit on a \
                     statement the prototype runs'"
                        .to_owned()
                ),
                "{limit}"
            );
        }
    }

    /// The statements of the per-driver connect workloads of `tools/ab` (#505) run on the
    /// prototype in one session, as `ab file` sends them: every SET and SELECT is answered,
    /// except the ones each workload names as an error or as not supported.
    #[test]
    fn driver_connect_workloads_run_on_the_prototype() {
        const DIR: &str = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tools/ab/workloads/connect"
        );
        let expected_errors: &[(&str, u16)] = &[
            ("SET max_execution_time = 1.5", 1232),
            ("SET max_execution_time = 99999999999999999999", 1232),
            ("SET max_execution_time = 'abc'", 1232),
            ("SET NAMES nosuch", 1115),
            ("SET CHARACTER SET nosuch", 1115),
            ("SET NAMES utf8mb4 COLLATE nosuch", 1273),
            ("SET NAMES utf8mb4 COLLATE latin1_bin", 1253),
            ("SET no_such_variable = 1", 1193),
            ("SET autocommit = 2", 1231),
            ("SET group_concat_max_len = 'abc'", 1232),
            (
                "SET sql_mode = CONCAT(@@sql_mode, ',STRICT_TRANS_TABLES')",
                1235,
            ),
            ("SET @x = 1", 1235),
        ];
        let mut files: Vec<_> = std::fs::read_dir(DIR)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        files.sort();
        assert_eq!(files.len(), 7, "{files:?}");
        let mut seen = 0;
        for file in files {
            let text = std::fs::read_to_string(&file).unwrap();
            let body: String = text
                .lines()
                .filter(|l| !l.starts_with('#') && !l.starts_with("--"))
                .collect::<Vec<_>>()
                .join("\n");
            let mut session = validation_session(&[]);
            let mut warnings = Vec::new();
            for sql in body.split(";\n").map(str::trim).filter(|s| !s.is_empty()) {
                let sql = sql.trim_end_matches(';');
                let result = tidb_sql::parse_and_lower(sql).and_then(|l| match l.stmt {
                    Statement::Set(a) => run_set(session.vars_mut(), &a, |_| {}).1,
                    Statement::Select(sel) => constant::ConstEnv {
                        server_version: "8.0.11-TiDB-tidb-rs",
                        current_db: None,
                        user: "root@127.0.0.1",
                        current_user: "root@%",
                        connection_id: 1,
                        have_ssl: "NO",
                        vars: session.vars_mut(),
                        warnings: &mut warnings,
                    }
                    .select(&sel, &[])
                    .map(|_| ()),
                    // A read-only transaction's statements (D05.4 spec §6); the session's
                    // transaction is tested in `Session`'s tests.
                    Statement::Begin(_) | Statement::Commit | Statement::Rollback => Ok(()),
                    other => panic!("{sql}: {other:?}"),
                });
                let want = expected_errors.iter().find(|(s, _)| *s == sql);
                match (want, result) {
                    (None, Ok(())) => {}
                    (Some((_, code)), Err(e)) if e.code == *code => seen += 1,
                    (want, got) => panic!("{}: {sql}: want {want:?}, got {got:?}", file.display()),
                }
            }
        }
        assert_eq!(seen, expected_errors.len());
    }

    /// The prototype's session values survive the rebuild of its session when the cluster's
    /// global values load (`Session::default_session`): a value it set stays, a `SET x =
    /// DEFAULT` made over the compiled defaults becomes the cluster's global value, as Go's
    /// `getVarValue` reads the global value of the session's cluster.
    #[test]
    fn session_values_survive_the_rebuild_over_the_cluster_globals() {
        let mut before = validation_session(&[]);
        let Statement::Set(a) = tidb_sql::parse_and_lower(
            "SET NAMES latin1, group_concat_max_len = 2048, max_execution_time = DEFAULT, \
             sql_mode = 'ANSI_QUOTES'",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        let mut values: Vec<SessionValue> = Vec::new();
        let (_, result) = run_set(before.vars_mut(), &a, |c| {
            record_session_values(&mut values, c.values, c.from_default)
        });
        result.unwrap();
        assert_eq!(
            before.vars_mut().get_system_var("max_execution_time").0,
            "0"
        );
        let vars = build_default_vars(
            cluster_globals(&[
                ("max_execution_time", "500"),
                ("group_concat_max_len", "4096"),
                ("sql_mode", ""),
            ]),
            &values,
        )
        .unwrap();
        for (name, want) in [
            ("character_set_client", "latin1"),
            ("collation_connection", "latin1_bin"),
            ("group_concat_max_len", "2048"),
            ("max_execution_time", "500"),
            ("sql_mode", "ANSI_QUOTES"),
        ] {
            assert_eq!(vars.get_system_var(name).0, want, "{name}");
        }
    }

    /// #541: allowed session variables (`div_precision_increment`, `group_concat_max_len`,
    /// `max_execution_time`, `tidb_enable_noop_functions`, `tidb_skip_isolation_level_check`,
    /// `tidb_enable_prepared_plan_cache`, `tidb_enable_window_function`, `transaction_isolation`,
    /// `tx_isolation`, ...) work in session `SET` and `SET ... = DEFAULT`; scope/unknown/type
    /// errors match Go before any 1235 fence; result-affecting unported variables stay rejected
    /// with 1235 so they are never silently ignored on the PoC path.
    #[test]
    fn issue_541_variables_and_scope_errors() {
        let mut session = validation_session(&[
            ("div_precision_increment", "7"),
            ("group_concat_max_len", "8192"),
            ("max_execution_time", "5000"),
            ("sql_mode", "STRICT_TRANS_TABLES"),
            ("time_zone", "+02:00"),
            ("tidb_enable_noop_functions", "OFF"),
            ("tidb_skip_isolation_level_check", "OFF"),
            ("tidb_enable_prepared_plan_cache", "ON"),
            ("tidb_enable_window_function", "ON"),
        ]);
        // Session SET + dependent validation switches + alias sync.
        let Statement::Set(a) = tidb_sql::parse_and_lower(
            "SET div_precision_increment = 9, group_concat_max_len = 4096, \
             max_execution_time = 2500, tidb_enable_noop_functions = ON, \
             transaction_read_only = 1, tidb_skip_isolation_level_check = ON, \
             tx_isolation = 'SERIALIZABLE', tidb_enable_prepared_plan_cache = OFF, \
             tidb_enable_window_function = OFF, sql_mode = 'ANSI', time_zone = '+08:00'",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        run_set(session.vars_mut(), &a, |_| {}).1.unwrap();
        assert!(!session.vars().enable_window_function);
        for (name, want) in [
            ("div_precision_increment", "9"),
            ("group_concat_max_len", "4096"),
            ("max_execution_time", "2500"),
            ("tidb_enable_noop_functions", "ON"),
            ("transaction_read_only", "ON"),
            ("tx_read_only", "ON"),
            ("tidb_skip_isolation_level_check", "ON"),
            ("transaction_isolation", "SERIALIZABLE"),
            ("tx_isolation", "SERIALIZABLE"),
            ("tidb_enable_prepared_plan_cache", "OFF"),
            ("tidb_enable_window_function", "OFF"),
            ("time_zone", "+08:00"),
        ] {
            assert_eq!(session.vars_mut().get_system_var(name).0, want, "{name}");
        }
        // SET DEFAULT returns to cluster global values.
        let Statement::Set(def) = tidb_sql::parse_and_lower(
            "SET div_precision_increment = DEFAULT, group_concat_max_len = DEFAULT, \
             max_execution_time = DEFAULT, tidb_enable_prepared_plan_cache = DEFAULT, \
             tidb_enable_window_function = DEFAULT, sql_mode = DEFAULT, time_zone = DEFAULT",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        run_set(session.vars_mut(), &def, |_| {}).1.unwrap();
        assert!(session.vars().enable_window_function);
        for (name, want) in [
            ("div_precision_increment", "7"),
            ("group_concat_max_len", "8192"),
            ("max_execution_time", "5000"),
            ("tidb_enable_prepared_plan_cache", "ON"),
            ("tidb_enable_window_function", "ON"),
            ("sql_mode", "STRICT_TRANS_TABLES"),
            ("time_zone", "+02:00"),
        ] {
            assert_eq!(session.vars_mut().get_system_var(name).0, want, "{name}");
        }

        // Alias default removal: `SET tx_isolation = DEFAULT; SET transaction_isolation = ...`
        // keeps only the later override in `session_values`.
        let mut values: Vec<SessionValue> = Vec::new();
        let mut alias_sess = validation_session(&[]);
        let Statement::Set(alias_set) = tidb_sql::parse_and_lower(
            "SET tx_isolation = DEFAULT, transaction_isolation = 'READ-COMMITTED'",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        run_set(alias_sess.vars_mut(), &alias_set, |c| {
            record_session_values(&mut values, c.values, c.from_default);
        })
        .1
        .unwrap();
        assert_eq!(
            values,
            vec![(
                "transaction_isolation".to_owned(),
                Some("READ-COMMITTED".to_owned())
            )]
        );

        // Scope, value-evaluation-order, and unknown variable errors match Go (code, SQLSTATE, message).
        for (sql, want) in [
            (
                "SET port = 4001",
                (1238, "HY000", "Variable 'port' is a read only variable"),
            ),
            (
                "SET GLOBAL port = 4001",
                (1238, "HY000", "Variable 'port' is a read only variable"),
            ),
            (
                "SET port = 'bad'",
                (1238, "HY000", "Variable 'port' is a read only variable"),
            ),
            (
                "SET port = 1 + 1",
                (
                    1235,
                    "42000",
                    "This version of TiDB doesn't yet support 'this SET value'",
                ),
            ),
            (
                "SET GLOBAL version_comment = 'x'",
                (
                    1238,
                    "HY000",
                    "Variable 'version_comment' is a read only variable",
                ),
            ),
            (
                "SET tidb_gc_life_time = '20m'",
                (
                    1229,
                    "HY000",
                    "Variable 'tidb_gc_life_time' is a GLOBAL variable and should be set with SET GLOBAL",
                ),
            ),
            (
                "SET tidb_gc_life_time = DEFAULT",
                (
                    1229,
                    "HY000",
                    "Variable 'tidb_gc_life_time' is a GLOBAL variable and should be set with SET GLOBAL",
                ),
            ),
            (
                "SET GLOBAL timestamp = 1",
                (
                    1228,
                    "HY000",
                    "Variable 'timestamp' is a SESSION variable and can't be used with SET GLOBAL",
                ),
            ),
            (
                "SET GLOBAL max_execution_time = 'bad'",
                (
                    1232,
                    "42000",
                    "Incorrect argument type to variable 'max_execution_time'",
                ),
            ),
            (
                "SET tidb_general_log = 'bad'",
                (
                    1231,
                    "42000",
                    "Variable 'tidb_general_log' can't be set to the value of 'bad'",
                ),
            ),
            (
                "SET GLOBAL max_execution_time = 1",
                (
                    1235,
                    "42000",
                    "This version of TiDB doesn't yet support 'SET GLOBAL'",
                ),
            ),
            (
                "SET tidb_service_scope = 'background'",
                (
                    1235,
                    "42000",
                    "This version of TiDB doesn't yet support 'SET GLOBAL'",
                ),
            ),
            (
                "SET nosuch = 1",
                (1193, "HY000", "Unknown system variable 'nosuch'"),
            ),
        ] {
            assert_eq!(
                err(sql),
                (want.0, want.1.to_owned(), want.2.to_owned()),
                "{sql}"
            );
        }

        // Unlisted / result-affecting variables are NEVER silently accepted on the PoC path.
        for (sql, want) in [
            (
                "SET tidb_isolation_read_engines = 'tikv'",
                (
                    1235,
                    "42000",
                    "This version of TiDB doesn't yet support 'setting system variable 'tidb_isolation_read_engines''",
                ),
            ),
            (
                "SET tidb_enable_ordered_result_mode = ON",
                (
                    1235,
                    "42000",
                    "This version of TiDB doesn't yet support 'setting system variable 'tidb_enable_ordered_result_mode''",
                ),
            ),
            (
                "SET tidb_enable_external_ts_read = ON",
                (
                    1235,
                    "42000",
                    "This version of TiDB doesn't yet support 'setting system variable 'tidb_enable_external_ts_read''",
                ),
            ),
            (
                "SET tidb_low_resolution_tso = ON",
                (
                    1235,
                    "42000",
                    "This version of TiDB doesn't yet support 'setting system variable 'tidb_low_resolution_tso''",
                ),
            ),
            (
                "SET tidb_mem_oom_action = 'CANCEL'",
                (
                    1229,
                    "HY000",
                    "Variable 'tidb_mem_oom_action' is a GLOBAL variable and should be set with SET GLOBAL",
                ),
            ),
            (
                "SET GLOBAL tidb_mem_oom_action = 'CANCEL'",
                (
                    1235,
                    "42000",
                    "This version of TiDB doesn't yet support 'SET GLOBAL'",
                ),
            ),
            (
                "SET tidb_enforce_mpp = OFF",
                (
                    1235,
                    "42000",
                    "This version of TiDB doesn't yet support 'setting system variable 'tidb_enforce_mpp''",
                ),
            ),
            (
                "SET tidb_kv_read_timeout = 10",
                (
                    1193,
                    "HY000",
                    "Unknown system variable 'tidb_kv_read_timeout'",
                ),
            ),
        ] {
            assert_eq!(
                err(sql),
                (want.0, want.1.to_owned(), want.2.to_owned()),
                "{sql}"
            );
        }

        // Fenced session variables stay rejected with 1235.
        for var in router::sync::FENCED_SYSVARS {
            let sql = match *var {
                "tidb_snapshot" => "SET tidb_snapshot = '2020-01-01 00:00:00'".to_owned(),
                "tidb_read_staleness" => "SET tidb_read_staleness = '-5'".to_owned(),
                "tx_read_ts" => "SET tx_read_ts = '1'".to_owned(),
                "tidb_txn_mode" => "SET tidb_txn_mode = 'optimistic'".to_owned(),
                "tidb_read_consistency" => "SET tidb_read_consistency = 'weak'".to_owned(),
                "tidb_rc_read_check_ts" => "SET tidb_rc_read_check_ts = ON".to_owned(),
                other => format!("SET {other} = DEFAULT"),
            };
            assert_eq!(err(&sql).0, 1235, "{sql}");
        }
    }

    /// Constitution Art. 5 / specs/D07.1-store/client-go-parity.md §3.1.4 (ruling R44):
    /// `SET tidb_replica_read` accepts all 6 supported modes (`leader`, `prefer-leader`,
    /// `follower`, `leader-and-follower`, `closest-replicas`, `closest-adaptive`, ordinals
    /// `0..=5`, case-insensitive, and `DEFAULT` when global is supported), rejects `'learner'`
    /// (`6`, `SET` and `SET GLOBAL`, and `DEFAULT` when global is `'learner'`) with `1235` at
    /// validation time, preserves `1231` for invalid values, and validates `tikv_client_read_timeout`.
    #[test]
    fn set_tidb_replica_read_art5_matrix() {
        let mut s = build_default_vars(cluster_globals(&[]), &[]).unwrap();
        let exec = |s: &mut tidb_sessionctx::variable::session::SessionVars, sql: &str| {
            let Statement::Set(a) = tidb_sql::parse_and_lower(sql).unwrap().stmt else {
                unreachable!("{sql}");
            };
            run_set(s, &a, |_| {}).1
        };

        // Accepted: all 6 supported modes (`0..=5`, case-insensitive, DEFAULT).
        for (sql, canonical) in [
            ("SET tidb_replica_read = 'leader'", "leader"),
            ("SET SESSION tidb_replica_read = 'LEADER'", "leader"),
            ("SET tidb_replica_read = 0", "leader"),
            ("SET tidb_replica_read = DEFAULT", "leader"),
            ("SET tidb_replica_read = 'prefer-leader'", "prefer-leader"),
            ("SET tidb_replica_read = 1", "prefer-leader"),
            ("SET tidb_replica_read = 'follower'", "follower"),
            ("SET SESSION tidb_replica_read = 'FOLLOWER'", "follower"),
            ("SET tidb_replica_read = 2", "follower"),
            (
                "SET tidb_replica_read = 'leader-and-follower'",
                "leader-and-follower",
            ),
            ("SET tidb_replica_read = 3", "leader-and-follower"),
            (
                "SET tidb_replica_read = 'closest-replicas'",
                "closest-replicas",
            ),
            ("SET tidb_replica_read = 4", "closest-replicas"),
            (
                "SET tidb_replica_read = 'closest-adaptive'",
                "closest-adaptive",
            ),
            ("SET tidb_replica_read = 5", "closest-adaptive"),
        ] {
            exec(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            assert_eq!(s.get_system_var("tidb_replica_read").0, canonical);
        }

        // `tikv_client_read_timeout` (`0..=2147483647`) and `tidb_adaptive_closest_read_threshold`
        // (`0..=i64::MAX`) are accepted and synced cleanly.
        exec(&mut s, "SET tidb_replica_read = 'follower'").unwrap();
        exec(&mut s, "SET tikv_client_read_timeout = 100").unwrap();
        assert_eq!(s.get_tikv_client_read_timeout(), 100);
        exec(&mut s, "SET tikv_client_read_timeout = 0").unwrap();
        assert_eq!(s.get_tikv_client_read_timeout(), 0);
        exec(
            &mut s,
            "SET tidb_adaptive_closest_read_threshold = 100000000",
        )
        .unwrap();
        assert_eq!(
            s.get_system_var("tidb_adaptive_closest_read_threshold").0,
            "100000000"
        );
        exec(&mut s, "SET tidb_adaptive_closest_read_threshold = DEFAULT").unwrap();
        assert_eq!(
            s.get_system_var("tidb_adaptive_closest_read_threshold").0,
            "4096"
        );

        // Rejected with 1235: only `'learner'` (`6`).
        for sql in [
            "SET tidb_replica_read = 'learner'",
            "SET SESSION tidb_replica_read = 'LEARNER'",
            "SET tidb_replica_read = 6",
            "SET GLOBAL tidb_replica_read = 'learner'",
        ] {
            let e = exec(&mut s, sql).expect_err(sql);
            assert_eq!(e.code, 1235, "{sql}: {e:?}");
            assert_eq!(e.state, "42000", "{sql}: {e:?}");
            assert!(
                e.message
                    .contains("tidb_replica_read='learner' ('learner' is not supported)"),
                "{sql}: {}",
                e.message
            );
            assert_eq!(s.get_system_var("tidb_replica_read").0, "follower");
        }

        // SET GLOBAL of supported modes still hits the read-only SET GLOBAL 1235.
        for sql in [
            "SET GLOBAL tidb_replica_read = 'leader'",
            "SET GLOBAL tidb_replica_read = 'follower'",
        ] {
            let e = exec(&mut s, sql).unwrap_err();
            assert_eq!(e.code, 1235);
            assert!(e.message.contains("SET GLOBAL"), "{}", e.message);
        }

        // Invalid values still return 1231 on both SET and SET GLOBAL.
        for sql in [
            "SET tidb_replica_read = ''",
            "SET tidb_replica_read = 'invalid'",
            "SET tidb_replica_read = 7",
            "SET GLOBAL tidb_replica_read = 'invalid'",
        ] {
            let e = exec(&mut s, sql).expect_err(sql);
            assert_eq!(e.code, 1231, "{sql}: {e:?}");
        }

        // Session stays usable after rejected SET statements.
        exec(&mut s, "SET tidb_replica_read = 'leader'").unwrap();
        assert_eq!(s.get_system_var("tidb_replica_read").0, "leader");

        // When a Go TiDB node persisted global tidb_replica_read = 'follower',
        // `SET tidb_replica_read = DEFAULT` resolves to 'follower' and succeeds.
        let mut s_global_follower =
            build_default_vars(cluster_globals(&[("tidb_replica_read", "follower")]), &[]).unwrap();
        exec(&mut s_global_follower, "SET tidb_replica_read = DEFAULT").unwrap();
        assert_eq!(
            s_global_follower.get_system_var("tidb_replica_read").0,
            "follower"
        );

        // When a Go TiDB node persisted global tidb_replica_read = 'learner',
        // `SET tidb_replica_read = DEFAULT` resolves to 'learner' and rejects with 1235.
        let mut s_global_learner =
            build_default_vars(cluster_globals(&[("tidb_replica_read", "learner")]), &[]).unwrap();
        let e = exec(&mut s_global_learner, "SET tidb_replica_read = DEFAULT").unwrap_err();
        assert_eq!(e.code, 1235);
        assert!(e.message.contains("tidb_replica_read='learner'"));
    }

    #[test]
    fn poc_read_options_wires_replica_read_zone_adaptive_and_timeout() {
        use tidb_kv::option as o;
        let mut vars = build_default_vars(cluster_globals(&[]), &[]).unwrap();

        vars.set_system_var("tikv_client_read_timeout", "150")
            .unwrap();

        vars.set_system_var("tidb_replica_read", "follower")
            .unwrap();
        let opts = build_poc_read_options(&vars, "z2").unwrap();
        assert_eq!(opts.replica_read, o::ReplicaReadFollower);
        assert!(opts.match_store_labels.is_empty());
        assert_eq!(opts.timeout, Some(Duration::from_millis(150)));

        vars.set_system_var("tidb_replica_read", "prefer-leader")
            .unwrap();
        assert_eq!(
            build_poc_read_options(&vars, "z2").unwrap().replica_read,
            o::ReplicaReadPreferLeader
        );

        vars.set_system_var("tidb_replica_read", "leader-and-follower")
            .unwrap();
        assert_eq!(
            build_poc_read_options(&vars, "z2").unwrap().replica_read,
            o::ReplicaReadMixed
        );

        vars.set_system_var("tidb_replica_read", "closest-replicas")
            .unwrap();
        let closest = build_poc_read_options(&vars, "z2").unwrap();
        assert_eq!(closest.replica_read, o::ReplicaReadClosest);
        assert_eq!(
            closest.match_store_labels,
            vec![tidb_kv::copr::StoreLabel {
                key: "zone".to_owned(),
                value: "z2".to_owned(),
            }]
        );

        // Missing zone label (`"global"`) still uses ReplicaReadClosest with empty labels,
        // and emits the missing-zone warning once per session without spamming on repeat reads.
        let closest_no_zone =
            build_poc_read_options(&vars, tidb_kv::kv::GlobalReplicaScope).unwrap();
        assert_eq!(closest_no_zone.replica_read, o::ReplicaReadClosest);
        assert!(closest_no_zone.match_store_labels.is_empty());
        assert!(!vars.take_missing_closest_zone_warn());
        let closest_no_zone_again =
            build_poc_read_options(&vars, tidb_kv::kv::GlobalReplicaScope).unwrap();
        assert_eq!(closest_no_zone_again.replica_read, o::ReplicaReadClosest);
        assert!(!vars.take_missing_closest_zone_warn());

        // Switching away from closest-replicas re-arms the one-shot warning; `closest-adaptive`
        // routes to leader when no size estimator exists (intentional go-gap vs Go's unlabeled
        // Mixed; parity §3.1.4 item 2).
        vars.set_system_var("tidb_replica_read", "closest-adaptive")
            .unwrap();
        let adaptive = build_poc_read_options(&vars, "z2").unwrap();
        assert_eq!(adaptive.replica_read, o::ReplicaReadLeader);
        assert!(adaptive.match_store_labels.is_empty());

        vars.set_system_var("tidb_replica_read", "closest-replicas")
            .unwrap();
        let closest_rearmed =
            build_poc_read_options(&vars, tidb_kv::kv::GlobalReplicaScope).unwrap();
        assert_eq!(closest_rearmed.replica_read, o::ReplicaReadClosest);
        assert!(!vars.take_missing_closest_zone_warn());

        // Relaxed global `'learner'` still connects, and reads reject explicitly with `1235`.
        vars.set_system_var_with_relaxed_validation("tidb_replica_read", "learner")
            .unwrap();
        let err = build_poc_read_options(&vars, "z2").unwrap_err();
        assert_eq!(err.code, 1235);
    }

    /// A global `tidb_enable_external_ts_read = ON` (set by a Go node) reaches the prototype's
    /// session variables, also with `--new-stack=off`; its table reads, which would return the
    /// latest rows instead of the rows at the external ts, are refused with 1235. The other
    /// stale-read states (restored by `SET SESSION_STATES`) likewise.
    #[test]
    fn stale_read_states_refuse_prototype_table_reads() {
        let vars = build_default_vars(
            cluster_globals(&[("tidb_enable_external_ts_read", "ON")]),
            &[],
        )
        .unwrap();
        assert!(vars.enable_external_ts_read);
        let err = build_poc_read_options(&vars, "").unwrap_err();
        assert_eq!(
            (err.code, err.state, &*err.message),
            (
                1235,
                "42000",
                "This version of TiDB doesn't yet support 'tidb_enable_external_ts_read (stale reads)'"
            )
        );
        let mut vars = build_default_vars(cluster_globals(&[]), &[]).unwrap();
        assert!(build_poc_read_options(&vars, "").is_ok());
        vars.read_staleness = -5;
        let err = build_poc_read_options(&vars, "").unwrap_err();
        assert_eq!(
            err.message,
            "This version of TiDB doesn't yet support 'tidb_read_staleness (stale reads)'"
        );
    }

    /// `tidb_gc_life_time` reads through `ClusterGlobals::get_tidb_table_value` (`mysql.tidb`).
    #[test]
    fn tidb_table_vars_and_charset_results_null() {
        let tidb_map: HashMap<String, String> =
            [("tikv_gc_life_time".to_owned(), "24h0m0s".to_owned())]
                .into_iter()
                .collect();
        let tidb_table = Arc::new(parking_lot::RwLock::new(tidb_map));
        let globals = cluster_globals(&[]).with_tidb_table(tidb_table);
        let mut s = build_default_vars(globals, &[]).unwrap();
        let Statement::Set(a) =
            tidb_sql::parse_and_lower("SET NAMES latin1, character_set_results = NULL")
                .unwrap()
                .stmt
        else {
            unreachable!()
        };
        let mut results_cs = Some("utf8mb4".to_owned());
        run_set(&mut s, &a, |c| {
            if let Some(r) = c.results {
                results_cs = r;
            }
        })
        .1
        .unwrap();
        assert_eq!(results_cs, None);

        let Statement::Select(sel) =
            tidb_sql::parse_and_lower("SELECT @@version_comment, @@global.tidb_gc_life_time")
                .unwrap()
                .stmt
        else {
            unreachable!()
        };
        let mut warnings = Vec::new();
        let mut rs = constant::ConstEnv {
            server_version: "8.0.11-TiDB-tidb-rs",
            current_db: None,
            user: "root@127.0.0.1",
            current_user: "root@%",
            connection_id: 1,
            have_ssl: "DISABLED",
            vars: &mut s,
            warnings: &mut warnings,
        }
        .select(&sel, &[])
        .unwrap();
        for c in &mut rs.columns {
            apply_result_charset(c, results_cs.as_deref());
        }
        assert_eq!(rs.columns[0].charset, 47);
        assert_eq!(rs.rows[0][1], Value::from("24h0m0s"));
    }

    /// `--new-stack=off` parses queries and prepares with the session's `sql_mode` (both after
    /// `SET sql_mode` and after `DEFAULT` over cluster globals).
    #[test]
    fn off_mode_parse_options_follow_session_sql_mode() {
        let mut s = validation_session(&[("sql_mode", "ANSI_QUOTES")]);
        let opts = |sess: &tidb_session::Session| tidb_parser::ParseOptions {
            window_functions: sess.vars().enable_window_function,
            sql_mode: tidb_base::mysql::SQLMode(sess.vars().sql_mode),
            ..tidb_parser::ParseOptions::default()
        };

        // Starts with cluster global ANSI_QUOTES.
        let lowered = tidb_sql::parse_and_lower_with(r#"SELECT "x""#, &opts(&s)).unwrap();
        let Statement::Select(sel) = lowered.stmt else {
            panic!("expected Select");
        };
        assert!(matches!(
            sel.fields[0],
            tidb_sql::ir::Field::Expr {
                expr: tidb_sql::ir::Expr::Column(_),
                ..
            }
        ));

        // SET sql_mode = 'NO_BACKSLASH_ESCAPES,IGNORE_SPACE,REAL_AS_FLOAT,PIPES_AS_CONCAT,HIGH_NOT_PRECEDENCE'.
        run_over(
            &mut s,
            "SET sql_mode = 'NO_BACKSLASH_ESCAPES,IGNORE_SPACE,REAL_AS_FLOAT,PIPES_AS_CONCAT,HIGH_NOT_PRECEDENCE'",
        )
        .1
        .unwrap();
        let o = opts(&s);
        let lowered = tidb_sql::parse_and_lower_with(r"SELECT '\n'", &o).unwrap();
        let Statement::Select(sel) = lowered.stmt else {
            panic!("expected Select");
        };
        assert!(matches!(
            &sel.fields[0],
            tidb_sql::ir::Field::Expr {
                expr: tidb_sql::ir::Expr::Literal(Literal::Str(str_val)),
                ..
            } if str_val == r"\n"
        ));
        assert!(tidb_sql::ir::parse_one_with("SELECT CAST (1 AS REAL)", &o).is_ok());
        assert_eq!(
            tidb_sql::parse_and_lower_with("SELECT 'a' || 'b'", &o)
                .unwrap_err()
                .code,
            1235
        );
        let stmt = tidb_sql::ir::parse_one_with("SELECT NOT 1 BETWEEN -5 AND 5", &o).unwrap();
        assert!(matches!(
            stmt,
            tidb_parser::ast::Stmt::Select(sel) if matches!(
                sel.fields.fields[0].expr.as_ref(),
                Some(tidb_parser::ast::Expr::Between(b))
                    if matches!(&b.expr, tidb_parser::ast::Expr::Unary(u) if u.op == tidb_parser::ast::Op::Not2)
            )
        ));

        // SET sql_mode = DEFAULT restores the cluster's global ANSI_QUOTES.
        run_over(&mut s, "SET sql_mode = DEFAULT").1.unwrap();
        let stmt = tidb_sql::ir::parse_one_with(r#"SELECT "x""#, &opts(&s)).unwrap();
        assert!(matches!(
            stmt,
            tidb_parser::ast::Stmt::Select(sel)
                if matches!(sel.fields.fields[0].expr.as_ref(), Some(tidb_parser::ast::Expr::Column(_)))
        ));
    }

    /// #509 / #555 (`--new-stack=off`): `PREPARE -> EXECUTE -> SET sql_mode -> EXECUTE ->
    /// CLOSE -> re-PREPARE -> EXECUTE` keeps the prepare-time lowered statement for the first
    /// handle and parses afresh under the updated `sql_mode` on re-prepare.
    #[test]
    fn off_mode_prepare_set_sql_mode_execute_reprepare() {
        let mut s = validation_session(&[]);
        let opts = |sess: &tidb_session::Session| tidb_parser::ParseOptions {
            window_functions: sess.vars().enable_window_function,
            sql_mode: tidb_base::mysql::SQLMode(sess.vars().sql_mode),
            ..tidb_parser::ParseOptions::default()
        };
        let eval_const_select =
            |sess: &mut tidb_session::Session, lowered: &Lowered| -> Result<Vec<u8>, SqlError> {
                let Statement::Select(sel) = &lowered.stmt else {
                    panic!("expected Select");
                };
                let mut warnings = Vec::new();
                let rs = constant::ConstEnv {
                    server_version: "8.0.11-TiDB-tidb-rs",
                    current_db: None,
                    user: "root@127.0.0.1",
                    current_user: "root@%",
                    connection_id: 1,
                    have_ssl: "NO",
                    vars: sess.vars_mut(),
                    warnings: &mut warnings,
                }
                .select(sel, &[])?;
                match &rs.rows[0][0] {
                    Value::Bytes(b) => Ok(b.clone()),
                    other => panic!("unexpected value: {other:?}"),
                }
            };

        // 1. NO_BACKSLASH_ESCAPES: PREPARE -> EXECUTE -> SET '' -> EXECUTE -> re-PREPARE -> EXECUTE.
        run_over(&mut s, "SET sql_mode = 'NO_BACKSLASH_ESCAPES'")
            .1
            .unwrap();
        let stmt1 = tidb_sql::parse_and_lower_with(r"SELECT '\n'", &opts(&s)).unwrap();
        assert_eq!(eval_const_select(&mut s, &stmt1).unwrap(), b"\\n");

        run_over(&mut s, "SET sql_mode = ''").1.unwrap();
        assert_eq!(eval_const_select(&mut s, &stmt1).unwrap(), b"\\n");

        let stmt2 = tidb_sql::parse_and_lower_with(r"SELECT '\n'", &opts(&s)).unwrap();
        assert_eq!(eval_const_select(&mut s, &stmt2).unwrap(), b"\n");

        // 2. ANSI_QUOTES: PREPARE `SELECT "abc"` under '' -> EXECUTE ('abc') -> SET ANSI_QUOTES
        //    -> EXECUTE ('abc') -> re-PREPARE -> 1054 Unknown column 'abc'.
        let stmt3 = tidb_sql::parse_and_lower_with(r#"SELECT "abc""#, &opts(&s)).unwrap();
        assert_eq!(eval_const_select(&mut s, &stmt3).unwrap(), b"abc");

        run_over(&mut s, "SET sql_mode = 'ANSI_QUOTES'").1.unwrap();
        assert_eq!(eval_const_select(&mut s, &stmt3).unwrap(), b"abc");

        let stmt4 = tidb_sql::parse_and_lower_with(r#"SELECT "abc""#, &opts(&s)).unwrap();
        let err = eval_const_select(&mut s, &stmt4).unwrap_err();
        assert_eq!(err.code, 1054, "{}", err.message);
    }

    /// Walks every registered system variable with a `GetGlobal` hook and verifies that
    /// `ClusterGlobals` (which rebuilds `SysVarCache` without running `SetGlobal` hooks, #539)
    /// returns the cluster value from `SysVarCache` for all `ScopeGlobal` (`!skip_sysvar_cache`)
    /// variables instead of unpopulated process-wide atomics, while still applying Go redaction
    /// (`authentication_ldap_*_bind_root_pwd`, `tidb_cloud_storage_uri`) and keeping `GetGlobal`
    /// hooks for `skip_sysvar_cache` (`mysql.tidb` GC vars) and `ScopeInstance` variables.
    #[test]
    fn get_global_hooks_read_cluster_cache_not_process_state() {
        use tidb_sessionctx::variable::{ScopeGlobal, get_sys_vars};

        // 1. Default cluster cache (empty `mysql.global_variables`): every `ScopeGlobal`
        //    variable with a `GetGlobal` hook (!skip_sysvar_cache) must match its validated
        //    compiled default rather than tidb-rs's unpopulated process atomics.
        let mut defaults = validation_session(&[]);
        let mut global_cached_count = 0usize;
        let mut skip_cache_count = 0usize;
        let mut instance_count = 0usize;

        for sv in get_sys_vars().filter(|sv| sv.get_global.is_some()) {
            let got = defaults
                .vars_mut()
                .get_global_system_var(sv.name)
                .unwrap_or_else(|e| panic!("get_global_system_var({}) failed: {e}", sv.name));
            if sv.has_global_scope() && !sv.skip_sysvar_cache() {
                global_cached_count += 1;
                let want = if sv.name == "tidb_slow_log_max_per_sec"
                    && cfg!(target_arch = "aarch64")
                {
                    "1000000".to_owned()
                } else {
                    sv.validate_with_relaxed_validation(defaults.vars_mut(), &sv.value, ScopeGlobal)
                };
                assert_eq!(
                    got, want,
                    "ScopeGlobal var `{}` read process state instead of cached default",
                    sv.name
                );
            } else if sv.skip_sysvar_cache() {
                skip_cache_count += 1;
            } else {
                instance_count += 1;
            }
        }
        assert!(
            global_cached_count >= 100,
            "expected >=100 ScopeGlobal GetGlobal vars, saw {global_cached_count}"
        );
        assert_eq!(skip_cache_count, 6); // 5 tidb_gc_* + tidb_external_ts
        assert!(
            instance_count >= 25,
            "expected >=25 ScopeInstance GetGlobal vars, saw {instance_count}"
        );

        // Pin every variable from Maya's Go v8.5.8 live comparison table on default cache.
        for (name, want) in [
            ("tidb_enable_resource_control", "ON"),
            ("tidb_server_memory_limit", "80%"),
            ("tidb_server_memory_limit_gc_trigger", "0.7"),
            ("tidb_enable_instance_plan_cache", "ON"), // Ruling R14 (A3 default override)
            ("tidb_enable_dist_task", "ON"),
            ("tidb_ddl_enable_fast_reorg", "ON"),
            ("authentication_ldap_sasl_auth_method_name", "SCRAM-SHA-1"),
            ("authentication_ldap_sasl_server_port", "389"),
            ("authentication_ldap_sasl_user_search_attr", "uid"),
            ("authentication_ldap_sasl_init_pool_size", "10"),
            ("authentication_ldap_sasl_max_pool_size", "1000"),
            ("authentication_ldap_simple_server_port", "389"),
            ("authentication_ldap_simple_user_search_attr", "uid"),
            ("authentication_ldap_simple_init_pool_size", "10"),
            ("authentication_ldap_simple_max_pool_size", "1000"),
        ] {
            assert_eq!(
                defaults.vars_mut().get_global_system_var(name).unwrap(),
                want,
                "{name}"
            );
        }

        // 2. Overridden cluster `mysql.global_variables` rows (never invoking `SetGlobal` hooks):
        //    must reflect cluster values for `@@global.<var>`, `@@<var>`, `SHOW VARIABLES`,
        //    and redact passwords/URIs matching Go's `GetGlobal` hooks.
        let mut cluster = validation_session(&[
            ("tidb_enable_dist_task", "OFF"),
            ("tidb_ddl_enable_fast_reorg", "OFF"),
            ("tidb_enable_instance_plan_cache", "OFF"),
            ("tidb_enable_resource_control", "OFF"),
            ("tidb_server_memory_limit", "4GiB"),
            ("tidb_server_memory_limit_gc_trigger", "0.5"),
            ("tidb_enable_noop_variables", "OFF"),
            ("authentication_ldap_sasl_server_port", "636"),
            ("authentication_ldap_sasl_bind_root_pwd", "top-secret-sasl"),
            (
                "authentication_ldap_simple_bind_root_pwd",
                "top-secret-simple",
            ),
            (
                "tidb_cloud_storage_uri",
                "s3://bucket/prefix?access-key=AKIAEXAMPLE&secret-access-key=SECRET123",
            ),
        ]);
        for (name, want) in [
            ("tidb_enable_dist_task", "OFF"),
            ("tidb_ddl_enable_fast_reorg", "OFF"),
            ("tidb_enable_instance_plan_cache", "OFF"),
            ("tidb_enable_resource_control", "OFF"),
            ("tidb_server_memory_limit", "4GiB"),
            ("tidb_server_memory_limit_gc_trigger", "0.5"),
            ("tidb_enable_noop_variables", "OFF"),
            ("authentication_ldap_sasl_server_port", "636"),
            ("authentication_ldap_sasl_bind_root_pwd", "******"),
            ("authentication_ldap_simple_bind_root_pwd", "******"),
        ] {
            assert_eq!(
                cluster.vars_mut().get_global_system_var(name).unwrap(),
                want,
                "@@global.{name}"
            );
            assert_eq!(
                cluster
                    .vars_mut()
                    .get_session_or_global_system_var(name)
                    .unwrap(),
                want,
                "@@{name}"
            );
        }
        let redacted_uri = cluster
            .vars_mut()
            .get_global_system_var("tidb_cloud_storage_uri")
            .unwrap();
        assert!(
            redacted_uri.starts_with("s3://bucket/prefix"),
            "unexpected redacted uri: {redacted_uri}"
        );
        assert!(
            !redacted_uri.contains("SECRET123"),
            "cloud storage secret leaked: {redacted_uri}"
        );
        assert!(!cluster.vars_mut().is_noop_variables_enabled());

        // `SHOW GLOBAL VARIABLES LIKE 'tidb_server_memory_limit%'` sees the cluster values too.
        let mut warnings = Vec::new();
        let rs = show::show_variables(
            cluster.vars_mut(),
            true,
            Some(&tidb_sql::ir::ShowExpr::Literal(Literal::Str(
                "tidb_server_memory_limit%".into(),
            ))),
            None,
            &[],
            "8.0.11-TiDB-v8.5.8",
            "DISABLED",
            &mut warnings,
        )
        .unwrap();
        let map: HashMap<String, String> = rs
            .rows
            .into_iter()
            .map(|r| match (&r[0], &r[1]) {
                (Value::Bytes(k), Value::Bytes(v)) => (
                    String::from_utf8(k.clone()).unwrap(),
                    String::from_utf8(v.clone()).unwrap(),
                ),
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        assert_eq!(
            map.get("tidb_server_memory_limit").map(String::as_str),
            Some("4GiB")
        );
        assert_eq!(
            map.get("tidb_server_memory_limit_gc_trigger")
                .map(String::as_str),
            Some("0.5")
        );
    }

    #[test]
    fn kv_error_preserves_9006_and_9001_across_kv_and_meta() {
        let cache = poc_kv::SafePointCache::new();
        let sp = (1_700_000_060_000_u64 << 18) + 1;
        cache.update(sp, Instant::now());
        let e_9006 = cache.check_visibility(sp - 10).unwrap_err();

        let from_kv = kv_error(poc_kv::Error::SafePoint(Box::new(e_9006.clone())));
        assert_eq!(from_kv.code, 9006);
        assert_eq!(from_kv.state, "HY000");
        assert!(from_kv.source_err.is_some());

        let from_meta = kv_error(tidb_meta::Error::Kv(poc_kv::Error::Copr(e_9006.clone())));
        assert_eq!(from_meta.code, 9006);
        assert_eq!(from_meta.state, "HY000");

        let shared_meta = kv_error(tidb_meta::Error::Shared(Arc::new(tidb_meta::Error::Kv(
            poc_kv::Error::Driver(Box::new(e_9006)),
        ))));
        assert_eq!(shared_meta.code, 9006);
        assert_eq!(shared_meta.state, "HY000");

        let stale = poc_kv::SafePointCache::new();
        stale.update(10, Instant::now() - Duration::from_secs(100));
        let e_9001 = stale.check_visibility(20).unwrap_err();
        let timeout = kv_error(poc_kv::Error::SafePoint(Box::new(e_9001)));
        assert_eq!(timeout.code, 9001);
        assert_eq!(timeout.state, "HY000");
        assert_eq!(
            timeout.message,
            "PD server timeout: start timestamp may fall behind safe point"
        );
    }

    fn run_over_in_txn(
        session: &mut tidb_session::Session,
        in_txn: bool,
        sql: &str,
    ) -> (Vec<SetChange>, Result<(), SqlError>) {
        let Statement::Set(a) = tidb_sql::parse_and_lower(sql).unwrap().stmt else {
            panic!("{sql}");
        };
        let mut changes = Vec::new();
        let (applied, result) = run_set_in_txn(session.vars_mut(), in_txn, &a, |c| changes.push(c));
        assert_eq!(applied, changes.len(), "{sql}");
        (changes, result)
    }

    #[test]
    fn tx_isolation_one_shot_set_validation_and_lifecycle() {
        use tidb_sessionctx::variable::session_state::OneShotState;

        let mut defaults = validation_session(&[]);
        // Valid one-shot SET sets OneShotSet and does not modify transaction_isolation/tx_isolation.
        let (changes, res) = run_over(
            &mut defaults,
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
        );
        res.unwrap();
        assert_eq!(
            changes[0].values,
            [(
                "tx_isolation_one_shot".to_owned(),
                "READ-COMMITTED".to_owned()
            )]
        );
        assert_eq!(
            defaults.vars().state.txn_isolation_level_one_shot.state,
            OneShotState::OneShotSet
        );
        assert_eq!(
            defaults.vars().get_system_var("tx_isolation").0,
            "REPEATABLE-READ"
        );
        assert_eq!(
            defaults.vars().get_system_var("transaction_isolation").0,
            "REPEATABLE-READ"
        );

        // `OneShotSet -> OneShotUse` (end of SET outside txn) -> read by isolation_level_for_new_txn.
        defaults
            .vars_mut()
            .set_txn_isolation_level_one_shot_state_for_next_txn();
        assert_eq!(
            defaults.vars().state.txn_isolation_level_one_shot.state,
            OneShotState::OneShotUse
        );
        assert_eq!(
            defaults.vars().isolation_level_for_new_txn(),
            "READ-COMMITTED"
        );
        // Next transition clears to OneShotDef and falls back to session tx_isolation.
        defaults
            .vars_mut()
            .set_txn_isolation_level_one_shot_state_for_next_txn();
        assert_eq!(
            defaults.vars().state.txn_isolation_level_one_shot.state,
            OneShotState::OneShotDef
        );
        assert_eq!(
            defaults.vars().isolation_level_for_new_txn(),
            "REPEATABLE-READ"
        );
        // `@@tx_isolation_one_shot` still reports the last value stored in systems[].
        assert_eq!(
            defaults.vars().get_system_var("tx_isolation_one_shot").0,
            "READ-COMMITTED"
        );

        // Unsupported isolation levels fail with 8048 when tidb_skip_isolation_level_check=OFF.
        for sql in [
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
        ] {
            let e = run_over(&mut defaults, sql).1.unwrap_err();
            assert_eq!(e.code, 8048, "{sql}");
            assert_eq!(e.state, "HY000", "{sql}");
        }

        // Inside an active transaction, 1568 is checked BEFORE validation (so SERIALIZABLE returns 1568, not 8048),
        // and `SET SESSION tx_read_ts` is also rejected with 1568 (`pkg/executor/set.go:209-212`).
        for sql in [
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET SESSION tx_read_ts = '2026-12-04 00:00:00'",
        ] {
            let e = run_over_in_txn(&mut defaults, true, sql).1.unwrap_err();
            assert_eq!(
                (e.code, e.state, e.message.as_str()),
                (
                    1568,
                    "25001",
                    "Transaction characteristics can't be changed while a transaction is in progress"
                ),
                "{sql}"
            );
        }

        // Turning autocommit ON in the same SET clears in_txn for subsequent assignments.
        defaults
            .vars_mut()
            .set_system_var("autocommit", "OFF")
            .unwrap();
        let (_, res) = run_over_in_txn(
            &mut defaults,
            true,
            "SET autocommit = 1, @@tx_isolation_one_shot = 'READ-COMMITTED'",
        );
        res.unwrap();
        assert_eq!(
            defaults.vars().state.txn_isolation_level_one_shot.state,
            OneShotState::OneShotSet
        );

        // `SET GLOBAL TRANSACTION ISOLATION LEVEL ...` stays fenced at 1235.
        assert_eq!(
            err("SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMMITTED").0,
            1235
        );

        // `tidb_skip_isolation_level_check = ON` allows SERIALIZABLE with warning 8048.
        let mut skip_on = validation_session(&[("tidb_skip_isolation_level_check", "ON")]);
        let (changes, res) = run_over(&mut skip_on, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
        res.unwrap();
        assert_eq!(warnings(&changes).len(), 1);
        assert_eq!(warnings(&changes)[0].0, 8048);

        // `record_session_values` skips `tx_isolation_one_shot` so stale one-shot values are not
        // replayed on `build_default_session`.
        let mut recorded = Vec::new();
        let Statement::Set(a) = tidb_sql::parse_and_lower(
            "SET @@tx_isolation_one_shot = 'READ-COMMITTED', max_execution_time = 250",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        let (_, r) = run_set(defaults.vars_mut(), &a, |c| {
            record_session_values(&mut recorded, c.values, c.from_default);
        });
        r.unwrap();
        assert_eq!(
            recorded,
            vec![("max_execution_time".to_owned(), Some("250".to_owned()))]
        );
    }

    #[test]
    fn show_warnings_columns_match_go_metadata() {
        use tidb_mysql_protocol::ColumnType;
        use tidb_mysql_protocol::constants::column_flag;
        use tidb_server::column::ResultEncoder;

        for errors in [false, true] {
            let rs = warnings_result_set(&[], errors);
            assert_eq!(rs.columns.len(), 3);

            let (level, code, message) = (&rs.columns[0], &rs.columns[1], &rs.columns[2]);
            assert_eq!(level.schema, "INFORMATION_SCHEMA");
            assert_eq!(level.table, "WARNINGS");
            assert_eq!(level.org_table, "");
            assert_eq!(level.name, "Level");
            assert_eq!(level.org_name, "");
            assert_eq!(level.column_type, ColumnType::VarString);
            assert_eq!(level.column_length, 256);
            assert_eq!(level.decimals, 0);
            assert_eq!(level.flags, 0x0000);
            assert_eq!(level.charset, collation::UTF8MB4_BIN);

            assert_eq!(code.schema, "INFORMATION_SCHEMA");
            assert_eq!(code.table, "WARNINGS");
            assert_eq!(code.org_table, "");
            assert_eq!(code.name, "Code");
            assert_eq!(code.org_name, "");
            assert_eq!(code.column_type, ColumnType::Long);
            assert_eq!(code.column_length, 19);
            assert_eq!(code.decimals, 0);
            assert_eq!(code.flags, column_flag::UNSIGNED);
            assert_eq!(code.flags & column_flag::BINARY, 0);
            assert_eq!(code.charset, collation::BINARY);

            assert_eq!(message.schema, "INFORMATION_SCHEMA");
            assert_eq!(message.table, "WARNINGS");
            assert_eq!(message.org_table, "");
            assert_eq!(message.name, "Message");
            assert_eq!(message.org_name, "");
            assert_eq!(message.column_type, ColumnType::VarString);
            assert_eq!(message.column_length, 256);
            assert_eq!(message.decimals, 0);
            assert_eq!(message.flags, 0x0000);
            assert_eq!(message.charset, collation::UTF8MB4_BIN);

            // Wire parity between `--protocol-engine=poc` (ColumnDef::encode) and
            // `--protocol-engine=server` (MaterializedResultSet -> Info::dump), both for default
            // utf8mb4 and custom @@character_set_results.
            for res_cs in ["utf8mb4", "utf8"] {
                let mut poc_cols = rs.columns.clone();
                for c in &mut poc_cols {
                    apply_result_charset(c, Some(res_cs));
                }
                let mut enc = ResultEncoder::new(res_cs);
                for c in &poc_cols {
                    let mut poc_wire = Vec::new();
                    c.encode(&mut poc_wire);

                    let info = server_driver::column_def_to_info_owned(c.clone());
                    let mut srv_wire = Vec::new();
                    info.dump(&mut srv_wire, Some(&mut enc));
                    assert_eq!(
                        poc_wire, srv_wire,
                        "wire mismatch for {} under results_charset={res_cs}",
                        c.name
                    );
                }
            }
        }

        // Go `StmtCtx.WarningCount()` returns 0 in OK/EOF packets while `InShowWarning` is set,
        // even when warnings exist, while `from_poc_show_warnings` preserves `@@warning_count`.
        let warn = SQLWarn {
            level: tidb_base::contextutil::WarnLevelWarning.into(),
            err: tidb_base::errors::new("sample warning"),
        };
        let mut rs = warnings_result_set(std::slice::from_ref(&warn), false);
        assert_eq!(rs.rows.len(), 1);
        assert_eq!(stmt_wire_warning_count(false, 1), 1);
        assert_eq!(stmt_wire_warning_count(true, 1), 0);
        rs.warnings = stmt_wire_warning_count(true, 1);
        let prev = router::LastStmtInfo {
            warning_count: 1,
            ..Default::default()
        };
        let next =
            router::LastStmtInfo::from_poc_show_warnings(&prev, &Ok(Response::ResultSet(rs)));
        assert_eq!(next.warning_count, 1);
        assert_eq!(next.affected_rows, 0);
        assert_eq!(next.found_rows, 1);
    }

    /// A noop variable (`noop.go`) is accepted and synced: Go's `TestDefaultBehavior`
    /// (`executor/set.test`) sets `default_storage_engine` and then `DEFAULT`, which takes the
    /// cluster's global value.
    #[test]
    fn noop_sysvar_set_and_default() {
        let var = "default_storage_engine";
        assert!(tidb_sessionctx::variable::get_sys_var(var).unwrap().is_noop);
        assert!(router::sync::is_synced(var));
        let mut session = validation_session(&[(var, "somethingweird")]);
        for (sql, want) in [
            ("SET default_storage_engine = 'MyISAM'", "MyISAM"),
            ("SET default_storage_engine = DEFAULT", "somethingweird"),
            ("SET @@SESSION.default_storage_engine = 'MyISAM'", "MyISAM"),
            (
                "SET SESSION default_storage_engine = DEFAULT",
                "somethingweird",
            ),
        ] {
            let (changes, res) = run_over(&mut session, sql);
            res.unwrap();
            assert!(warnings(&changes).is_empty(), "{sql}");
            assert_eq!(session.vars().get_system_var(var).0, want, "{sql}");
        }
        // SET GLOBAL stays unsupported on the prototype.
        assert_eq!(
            run_over(&mut session, "SET GLOBAL default_storage_engine = 'x'")
                .1
                .unwrap_err()
                .code,
            1235
        );
    }

    #[test]
    fn issue_606_auto_increment_and_tiflash_batch_sysvars() {
        for var in [
            "auto_increment_increment",
            "auto_increment_offset",
            "tidb_batch_pending_tiflash_count",
        ] {
            assert!(IGNORED_SYSVARS.contains(&var), "IGNORED_SYSVARS: {var}");
            assert!(
                router::sync::SYNCED_SYSVARS.contains(&var),
                "SYNCED_SYSVARS: {var}"
            );
        }

        let mut session = validation_session(&[
            ("auto_increment_increment", "3"),
            ("auto_increment_offset", "2"),
            ("tidb_batch_pending_tiflash_count", "6"),
        ]);

        // Clamping -1/-2 -> 1 and 65536 -> 65535 with warning 1292 (exact Go behavior).
        for (sql, var, want_val) in [
            (
                "SET auto_increment_offset = -1",
                "auto_increment_offset",
                "1",
            ),
            (
                "SET auto_increment_increment = -2",
                "auto_increment_increment",
                "1",
            ),
            (
                "SET auto_increment_offset = 65536",
                "auto_increment_offset",
                "65535",
            ),
            (
                "SET auto_increment_increment = 65536",
                "auto_increment_increment",
                "65535",
            ),
        ] {
            let (changes, res) = run_over(&mut session, sql);
            res.unwrap();
            assert_eq!(warnings(&changes).len(), 1, "{sql}");
            assert_eq!(warnings(&changes)[0].0, 1292, "{sql}");
            assert_eq!(session.vars().get_system_var(var).0, want_val, "{sql}");
        }

        // tidb_batch_pending_tiflash_count rejects 1.5 with 1232 and accepts integers.
        assert_eq!(
            err("SET SESSION tidb_batch_pending_tiflash_count = 1.5").0,
            1232
        );
        assert_eq!(
            err("SET GLOBAL tidb_batch_pending_tiflash_count = 1.5").0,
            1232
        );
        assert_eq!(
            err("SET GLOBAL tidb_batch_pending_tiflash_count = 6").0,
            1235
        );
        run_over(
            &mut session,
            "SET SESSION tidb_batch_pending_tiflash_count = 5",
        )
        .1
        .unwrap();

        // SELECT @@... and SHOW VARIABLES reflect the session values.
        let mut w = Vec::new();
        let Statement::Select(sel) = tidb_sql::parse_and_lower(
            "SELECT @@auto_increment_increment, @@auto_increment_offset, @@tidb_batch_pending_tiflash_count",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        let rs = constant::ConstEnv {
            server_version: "8.0.11-TiDB-tidb-rs",
            current_db: None,
            user: "root@127.0.0.1",
            current_user: "root@%",
            connection_id: 1,
            have_ssl: "DISABLED",
            vars: session.vars_mut(),
            warnings: &mut w,
        }
        .select(&sel, &[])
        .unwrap();
        assert_eq!(
            rs.rows,
            vec![vec![Value::UInt(65535), Value::UInt(65535), Value::UInt(5)]]
        );

        let show_rs = show::show_variables(
            session.vars_mut(),
            false,
            Some(&tidb_sql::ir::ShowExpr::Literal(Literal::Str(
                "auto_increment%".into(),
            ))),
            None,
            &[],
            "8.0.11-TiDB-tidb-rs",
            "DISABLED",
            &mut w,
        )
        .unwrap();
        assert_eq!(
            show_rs.rows,
            vec![
                vec![
                    Value::from("auto_increment_increment"),
                    Value::from("65535")
                ],
                vec![Value::from("auto_increment_offset"), Value::from("65535")],
            ]
        );

        // SET DEFAULT restores cluster global values and router::sync keeps diverged empty.
        let Statement::Set(def) = tidb_sql::parse_and_lower(
            "SET auto_increment_increment = DEFAULT, auto_increment_offset = DEFAULT, \
             tidb_batch_pending_tiflash_count = DEFAULT",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        run_set(session.vars_mut(), &def, |_| {}).1.unwrap();
        assert_eq!(
            session.vars().get_system_var("auto_increment_increment").0,
            "3"
        );
        assert_eq!(
            session.vars().get_system_var("auto_increment_offset").0,
            "2"
        );
        assert_eq!(
            session
                .vars()
                .get_system_var("tidb_batch_pending_tiflash_count")
                .0,
            "6"
        );

        // Router sync applies all three into a NewSession without diverging.
        let mut new_sess = validation_session(&[]);
        let mut diverged = std::collections::BTreeSet::new();
        let mut pending_defaults = std::collections::BTreeMap::new();
        let Statement::Set(sync_assigns) = tidb_sql::parse_and_lower(
            "SET auto_increment_increment = 4, auto_increment_offset = 65536, \
             tidb_batch_pending_tiflash_count = 7",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        let poc_vals = PocValues {
            current_db: None,
            collation_database: None,
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            results_charset: Some("utf8mb4".to_owned()),
        };
        router::sync::sync_set(
            new_sess.vars_mut(),
            &mut diverged,
            &mut pending_defaults,
            true,
            &sync_assigns,
            &poc_vals,
        );
        assert!(diverged.is_empty(), "unexpected divergence: {diverged:?}");
        assert_eq!(
            new_sess.vars().get_system_var("auto_increment_increment").0,
            "4"
        );
        assert_eq!(
            new_sess.vars().get_system_var("auto_increment_offset").0,
            "65535"
        );
        assert_eq!(
            new_sess
                .vars()
                .get_system_var("tidb_batch_pending_tiflash_count")
                .0,
            "7"
        );
    }

    #[test]
    fn cte_sysvars_allowed_and_synced_on_poc() {
        for var in ["tidb_opt_force_inline_cte", "cte_max_recursion_depth"] {
            assert!(IGNORED_SYSVARS.contains(&var), "IGNORED_SYSVARS: {var}");
            assert!(
                router::sync::SYNCED_SYSVARS.contains(&var),
                "SYNCED_SYSVARS: {var}"
            );
        }

        let mut session = validation_session(&[
            ("tidb_opt_force_inline_cte", "OFF"),
            ("cte_max_recursion_depth", "1000"),
        ]);

        // Valid SESSION SETs succeed with no warnings and update SessionVars.
        for (sql, var, want_val) in [
            (
                "SET SESSION tidb_opt_force_inline_cte = ON",
                "tidb_opt_force_inline_cte",
                "ON",
            ),
            (
                "SET tidb_opt_force_inline_cte = 0",
                "tidb_opt_force_inline_cte",
                "OFF",
            ),
            (
                "SET SESSION tidb_opt_force_inline_cte = 1",
                "tidb_opt_force_inline_cte",
                "ON",
            ),
            (
                "SET SESSION cte_max_recursion_depth = 500",
                "cte_max_recursion_depth",
                "500",
            ),
            (
                "SET cte_max_recursion_depth = 0",
                "cte_max_recursion_depth",
                "0",
            ),
        ] {
            let (changes, res) = run_over(&mut session, sql);
            res.unwrap();
            assert!(warnings(&changes).is_empty(), "{sql}");
            assert_eq!(session.vars().get_system_var(var).0, want_val, "{sql}");
        }
        assert!(session.vars().enable_force_inline_cte);
        assert_eq!(session.vars().cte_max_recursion_depth, 0);

        // Out-of-range integer clamps with warning 1292; bad bool / float / GLOBAL reject.
        let (changes, res) = run_over(&mut session, "SET SESSION cte_max_recursion_depth = -1");
        res.unwrap();
        assert_eq!(warnings(&changes).len(), 1);
        assert_eq!(warnings(&changes)[0].0, 1292);
        assert_eq!(
            session.vars().get_system_var("cte_max_recursion_depth").0,
            "0"
        );

        assert_eq!(
            err("SET SESSION tidb_opt_force_inline_cte = 'invalid'").0,
            1231
        );
        assert_eq!(err("SET SESSION cte_max_recursion_depth = 1.5").0, 1232);
        assert_eq!(err("SET GLOBAL tidb_opt_force_inline_cte = ON").0, 1235);
        assert_eq!(err("SET GLOBAL cte_max_recursion_depth = 100").0, 1235);

        // SET DEFAULT restores global values.
        run_over(
            &mut session,
            "SET tidb_opt_force_inline_cte = DEFAULT, cte_max_recursion_depth = DEFAULT",
        )
        .1
        .unwrap();
        assert_eq!(
            session.vars().get_system_var("tidb_opt_force_inline_cte").0,
            "OFF"
        );
        assert_eq!(
            session.vars().get_system_var("cte_max_recursion_depth").0,
            "1000"
        );

        // Router sync applies both into NewSession without diverging.
        let mut new_sess = validation_session(&[]);
        let mut diverged = std::collections::BTreeSet::new();
        let mut pending_defaults = std::collections::BTreeMap::new();
        let Statement::Set(sync_assigns) = tidb_sql::parse_and_lower(
            "SET SESSION tidb_opt_force_inline_cte = ON, cte_max_recursion_depth = 250",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        let poc_vals = PocValues {
            current_db: None,
            collation_database: None,
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            results_charset: Some("utf8mb4".to_owned()),
        };
        router::sync::sync_set(
            new_sess.vars_mut(),
            &mut diverged,
            &mut pending_defaults,
            true,
            &sync_assigns,
            &poc_vals,
        );
        assert!(diverged.is_empty(), "unexpected divergence: {diverged:?}");
        assert!(new_sess.vars().enable_force_inline_cte);
        assert_eq!(new_sess.vars().cte_max_recursion_depth, 250);
    }

    #[test]
    fn partition_sysvars_allowed_and_synced_on_poc() {
        for var in [
            "tidb_partition_prune_mode",
            "tidb_skip_missing_partition_stats",
        ] {
            assert!(IGNORED_SYSVARS.contains(&var), "IGNORED_SYSVARS: {var}");
            assert!(
                router::sync::SYNCED_SYSVARS.contains(&var),
                "SYNCED_SYSVARS: {var}"
            );
        }

        let mut session = validation_session(&[
            ("tidb_partition_prune_mode", "dynamic"),
            ("tidb_skip_missing_partition_stats", "OFF"),
        ]);

        // Session SET succeeds for both partition pruning sysvars.
        run_over(
            &mut session,
            "SET SESSION tidb_partition_prune_mode = 'static', tidb_skip_missing_partition_stats = ON",
        )
        .1
        .unwrap();
        assert_eq!(
            session.vars().get_system_var("tidb_partition_prune_mode").0,
            "static"
        );
        assert_eq!(
            session
                .vars()
                .get_system_var("tidb_skip_missing_partition_stats")
                .0,
            "ON"
        );

        // SET DEFAULT restores defaults.
        run_over(
            &mut session,
            "SET tidb_partition_prune_mode = DEFAULT, tidb_skip_missing_partition_stats = DEFAULT",
        )
        .1
        .unwrap();
        assert_eq!(
            session.vars().get_system_var("tidb_partition_prune_mode").0,
            "dynamic"
        );
        assert_eq!(
            session
                .vars()
                .get_system_var("tidb_skip_missing_partition_stats")
                .0,
            "OFF"
        );

        // Router sync applies both into NewSession without diverging.
        let mut new_sess = validation_session(&[]);
        let mut diverged = std::collections::BTreeSet::new();
        let mut pending_defaults = std::collections::BTreeMap::new();
        let Statement::Set(sync_assigns) = tidb_sql::parse_and_lower(
            "SET SESSION tidb_partition_prune_mode = 'static', tidb_skip_missing_partition_stats = ON",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        let poc_vals = PocValues {
            current_db: None,
            collation_database: None,
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            results_charset: Some("utf8mb4".to_owned()),
        };
        router::sync::sync_set(
            new_sess.vars_mut(),
            &mut diverged,
            &mut pending_defaults,
            true,
            &sync_assigns,
            &poc_vals,
        );
        assert!(diverged.is_empty(), "unexpected divergence: {diverged:?}");
        assert_eq!(new_sess.vars().state.partition_prune_mode, "static");
        assert!(new_sess.vars().skip_missing_partition_stats);
    }

    #[test]
    fn planner_sysvars_fix_control_subquery_cache_inl_multi_allowed_and_synced() {
        for var in [
            "tidb_opt_fix_control",
            "tidb_enable_plan_cache_for_subquery",
            "tidb_enable_inl_join_inner_multi_pattern",
            "tidb_enable_new_only_full_group_by_check",
        ] {
            assert!(IGNORED_SYSVARS.contains(&var), "IGNORED_SYSVARS: {var}");
            assert!(
                router::sync::SYNCED_SYSVARS.contains(&var),
                "SYNCED_SYSVARS: {var}"
            );
        }

        let mut session = validation_session(&[
            ("tidb_opt_fix_control", ""),
            ("tidb_enable_plan_cache_for_subquery", "ON"),
            ("tidb_enable_inl_join_inner_multi_pattern", "ON"),
        ]);

        // Session SET succeeds for all three planner switches.
        run_over(
            &mut session,
            "SET SESSION tidb_opt_fix_control = '44830:ON', \
             tidb_enable_plan_cache_for_subquery = OFF, \
             tidb_enable_inl_join_inner_multi_pattern = 'OFF'",
        )
        .1
        .unwrap();
        assert_eq!(
            session.vars().get_system_var("tidb_opt_fix_control").0,
            "44830:ON"
        );
        assert_eq!(
            session
                .vars()
                .get_system_var("tidb_enable_plan_cache_for_subquery")
                .0,
            "OFF"
        );
        assert_eq!(
            session
                .vars()
                .get_system_var("tidb_enable_inl_join_inner_multi_pattern")
                .0,
            "OFF"
        );

        // SET DEFAULT restores defaults cleanly.
        run_over(
            &mut session,
            "SET tidb_opt_fix_control = DEFAULT, \
             tidb_enable_plan_cache_for_subquery = DEFAULT, \
             tidb_enable_inl_join_inner_multi_pattern = DEFAULT",
        )
        .1
        .unwrap();
        assert_eq!(session.vars().get_system_var("tidb_opt_fix_control").0, "");
        assert_eq!(
            session
                .vars()
                .get_system_var("tidb_enable_plan_cache_for_subquery")
                .0,
            "ON"
        );
        assert_eq!(
            session
                .vars()
                .get_system_var("tidb_enable_inl_join_inner_multi_pattern")
                .0,
            "ON"
        );

        // Router sync applies all three into NewSession without diverging.
        let mut new_sess = validation_session(&[]);
        let mut diverged = std::collections::BTreeSet::new();
        let mut pending_defaults = std::collections::BTreeMap::new();
        let Statement::Set(sync_assigns) = tidb_sql::parse_and_lower(
            "SET SESSION tidb_opt_fix_control = '44830:ON', \
             tidb_enable_plan_cache_for_subquery = OFF, \
             tidb_enable_inl_join_inner_multi_pattern = 'OFF'",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        let poc_vals = PocValues {
            current_db: None,
            collation_database: None,
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            results_charset: Some("utf8mb4".to_owned()),
        };
        router::sync::sync_set(
            new_sess.vars_mut(),
            &mut diverged,
            &mut pending_defaults,
            true,
            &sync_assigns,
            &poc_vals,
        );
        assert!(diverged.is_empty(), "unexpected divergence: {diverged:?}");
        assert_eq!(
            new_sess
                .vars()
                .get_optimizer_fix_control_map()
                .get(&44830)
                .map(String::as_str),
            Some("ON")
        );
        assert!(!new_sess.vars().enable_plan_cache_for_subquery);
        assert!(!new_sess.vars().enable_inl_join_inner_multi_pattern);

        // Resetting back to DEFAULT via router sync restores all three fields.
        let Statement::Set(default_assigns) = tidb_sql::parse_and_lower(
            "SET tidb_opt_fix_control = DEFAULT, \
             tidb_enable_plan_cache_for_subquery = DEFAULT, \
             tidb_enable_inl_join_inner_multi_pattern = DEFAULT",
        )
        .unwrap()
        .stmt
        else {
            unreachable!()
        };
        router::sync::sync_set(
            new_sess.vars_mut(),
            &mut diverged,
            &mut pending_defaults,
            true,
            &default_assigns,
            &poc_vals,
        );
        assert!(diverged.is_empty(), "unexpected divergence: {diverged:?}");
        assert!(new_sess.vars().get_optimizer_fix_control_map().is_empty());
        assert!(new_sess.vars().enable_plan_cache_for_subquery);
        assert!(new_sess.vars().enable_inl_join_inner_multi_pattern);
    }

    /// `SET tidb_multi_statement_mode` is accepted with Go's enum validation
    /// (`checkEnumSystemVar`, `variable.go:483-494`: a name of `OFF`/`ON`/`WARN` in any case,
    /// or its position `0`/`1`/`2`) and its `SetSession` hook (`sysvar.go:2629-2632`,
    /// `TiDBOptOnOffWarn`); anything else is Go's 1231 and changes nothing.
    #[test]
    fn multi_statement_mode_is_accepted_with_go_validation() {
        let var = "tidb_multi_statement_mode";
        assert!(IGNORED_SYSVARS.contains(&var), "IGNORED_SYSVARS: {var}");
        assert!(
            router::sync::SYNCED_SYSVARS.contains(&var),
            "SYNCED_SYSVARS: {var}"
        );
        let mut session = validation_session(&[]);
        // The SETs of the ab template `table/multi_statement_mode`, in its order.
        for (sql, want, want_int) in [
            ("SET tidb_multi_statement_mode = on", "ON", 1),
            ("SET tidb_multi_statement_mode = 0", "OFF", 0),
            ("SET tidb_multi_statement_mode = '2'", "WARN", 2),
            ("SET tidb_multi_statement_mode = true", "ON", 1),
            ("SET tidb_multi_statement_mode = default", "OFF", 0),
            ("SET tidb_multi_statement_mode = warn", "WARN", 2),
            ("SET SESSION tidb_multi_statement_mode = 'On'", "ON", 1),
        ] {
            let (changes, res) = run_over(&mut session, sql);
            res.unwrap();
            assert!(warnings(&changes).is_empty(), "{sql}");
            assert_eq!(session.vars().get_system_var(var).0, want, "{sql}");
            assert_eq!(session.vars().multi_statement_mode, want_int, "{sql}");
        }
        for (sql, value) in [
            ("SET tidb_multi_statement_mode = 'TRUE'", "TRUE"),
            ("SET tidb_multi_statement_mode = 3", "3"),
            ("SET tidb_multi_statement_mode = ''", ""),
        ] {
            let e = run_over(&mut session, sql).1.unwrap_err();
            assert_eq!(
                (e.code, e.message.as_str()),
                (
                    1231,
                    format!(
                        "Variable 'tidb_multi_statement_mode' can't be set to the value of \
                         '{value}'"
                    )
                    .as_str()
                ),
                "{sql}"
            );
            // The value before the failing SET stays.
            assert_eq!(session.vars().multi_statement_mode, 1, "{sql}");
        }
        // SET GLOBAL stays unsupported on the prototype.
        assert_eq!(
            run_over(&mut session, "SET GLOBAL tidb_multi_statement_mode = ON")
                .1
                .unwrap_err()
                .code,
            1235
        );
    }

    /// The `RAND()` sequence Go's `MysqlRng.Gen` (`util/mathutil/rand.go`) draws from
    /// `(seed1, seed2)`, worked out here from that function: `seed1 = (seed1*3 + seed2) %
    /// 0x3FFFFFFF`, `seed2 = (seed1 + seed2 + 33) % 0x3FFFFFFF` in `uint32` arithmetic, each
    /// draw `seed1 / 0x3FFFFFFF`. Written as the `seed1` of each draw.
    fn rand_draws(seed1s: &[u32]) -> Vec<f64> {
        seed1s
            .iter()
            .map(|&s| f64::from(s) / f64::from(0x3FFF_FFFFu32))
            .collect()
    }

    /// `SET rand_seed1` / `SET rand_seed2` are accepted with Go's validation of an integer
    /// variable (`checkInt64SystemVar`, `variable.go:464-481`: min 0, max `MaxInt32`, out of
    /// range clamps with 1292, a non-integer is 1232) and reseed the session's `RAND()`
    /// generator through their `SetSession` hooks (`sysvar.go:393-408`,
    /// `tidbOptPositiveInt32`); the read-back is Go's `GetSession`, always `0`.
    #[test]
    fn rand_seeds_are_accepted_and_reseed_the_session_generator() {
        for var in ["rand_seed1", "rand_seed2"] {
            assert!(IGNORED_SYSVARS.contains(&var), "IGNORED_SYSVARS: {var}");
            assert!(
                router::sync::SYNCED_SYSVARS.contains(&var),
                "SYNCED_SYSVARS: {var}"
            );
        }
        let draw = |session: &tidb_session::Session, n: usize| -> Vec<f64> {
            let mut rng = session.vars().state.rng.lock();
            (0..n).map(|_| rng.r#gen()).collect()
        };
        let read = |session: &mut tidb_session::Session, var: &str| -> String {
            session
                .vars_mut()
                .get_session_or_global_system_var(var)
                .unwrap()
        };
        let mut session = validation_session(&[]);

        // The SETs of the ab template `table/rand_session`, in its order.
        let (changes, res) = run_over(
            &mut session,
            "SET rand_seed1 = 10000000, rand_seed2 = 1000000",
        );
        res.unwrap();
        assert!(warnings(&changes).is_empty());
        assert_eq!(read(&mut session, "rand_seed1"), "0");
        assert_eq!(read(&mut session, "rand_seed2"), "0");
        assert_eq!(
            draw(&session, 3),
            rand_draws(&[31_000_000, 125_000_033, 532_000_198])
        );

        // Out of range: clamped to 0 and to MaxInt32, each with Go's 1292.
        let (changes, res) = run_over(&mut session, "SET rand_seed1 = -1, rand_seed2 = 2147483648");
        res.unwrap();
        assert_eq!(
            warnings(&changes),
            vec![
                (
                    1292,
                    "Truncated incorrect rand_seed1 value: '-1'".to_owned()
                ),
                (
                    1292,
                    "Truncated incorrect rand_seed2 value: '2147483648'".to_owned()
                ),
            ]
        );
        assert_eq!(read(&mut session, "rand_seed1"), "0");
        // (0, 2147483647): the first draw's `seed1` is 2147483647 % 0x3FFFFFFF = 1.
        assert_eq!(draw(&session, 1), rand_draws(&[1]));

        // Each SET replaces one seed and keeps the other.
        run_over(
            &mut session,
            "SET rand_seed1 = 7, rand_seed2 = 11, rand_seed1 = 19",
        )
        .1
        .unwrap();
        assert_eq!(draw(&session, 1), rand_draws(&[68]));

        // DEFAULT is the variable's own default (a session-only variable), `0`.
        run_over(
            &mut session,
            "SET rand_seed1 = default, rand_seed2 = default",
        )
        .1
        .unwrap();
        assert_eq!(draw(&session, 1), rand_draws(&[0]));

        // `seed1 * 3 + seed2` wraps in `uint32` as Go's does.
        run_over(
            &mut session,
            "SET rand_seed1 = 2147483647, rand_seed2 = 2147483647",
        )
        .1
        .unwrap();
        assert_eq!(draw(&session, 2), rand_draws(&[0, 34]));

        // Not an integer: Go's 1232, and the seed stays.
        run_over(&mut session, "SET rand_seed1 = 5, rand_seed2 = 0")
            .1
            .unwrap();
        for sql in [
            "SET rand_seed1 = 'abc'",
            "SET rand_seed1 = 1.5",
            "SET rand_seed1 = ''",
        ] {
            let e = run_over(&mut session, sql).1.unwrap_err();
            assert_eq!(
                (e.code, e.message.as_str()),
                (1232, "Incorrect argument type to variable 'rand_seed1'"),
                "{sql}"
            );
        }
        // (5, 0): the first draw's `seed1` is 15.
        assert_eq!(draw(&session, 1), rand_draws(&[15]));
        // rand_seed1 / rand_seed2 are session-only: GLOBAL is Go's 1228.
        assert_eq!(
            run_over(&mut session, "SET GLOBAL rand_seed1 = 1")
                .1
                .unwrap_err()
                .code,
            1228
        );
    }
}

#[cfg(test)]
mod kill_and_guard_tests {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Waker};

    use tidb_parser::ast;
    use tidb_privilege::{DynamicPrivRecord, MySQLPrivilege, UserPrivileges, UserRecord};

    use super::*;
    use crate::router::{NewStack, PocEngine};

    #[test]
    fn router_guard_drop_at_every_await_never_loses_router() {
        struct YieldingNew {
            inner: router::newstack::NewSession,
            yields: usize,
        }
        impl router::NewStack for YieldingNew {
            fn session(&self) -> &tidb_session::Session {
                self.inner.session()
            }
            fn session_mut(&mut self) -> &mut tidb_session::Session {
                self.inner.session_mut()
            }
            fn info_schema_version(&self) -> Option<i64> {
                Some(1)
            }
            fn globals_ready(&self) -> bool {
                true
            }
            fn execute<'a>(
                &'a mut self,
                _stmt: ast::Stmt,
                _sql: &'a str,
            ) -> router::BoxFut<'a, Result<Response, tidb_base::Error>> {
                let yields = self.yields;
                Box::pin(async move {
                    for _ in 0..yields {
                        tokio::task::yield_now().await;
                    }
                    Ok(Response::Ok(OkInfo::default()))
                })
            }
            fn prepare<'a>(
                &'a mut self,
                _sql: &'a str,
            ) -> router::BoxFut<'a, Result<router::NewPrepared, tidb_base::Error>> {
                let yields = self.yields;
                Box::pin(async move {
                    for _ in 0..yields {
                        tokio::task::yield_now().await;
                    }
                    Err(tidb_base::blocked::blocked("EXC.A3", "prepare"))
                })
            }
            fn execute_prepared<'a>(
                &'a mut self,
                _stmt_id: u32,
                _params: &'a [Param],
                _raw: &'a tidb_mysql_protocol::RawParams,
            ) -> router::BoxFut<'a, Result<Response, tidb_base::Error>> {
                Box::pin(async { Ok(Response::Ok(OkInfo::default())) })
            }
            fn close(&mut self, stmt_id: u32) {
                self.inner.close(stmt_id);
            }
        }

        #[derive(Default)]
        struct DummyPoc {
            log: Vec<String>,
        }
        impl router::PocEngine for DummyPoc {
            fn admissible_schema_version(&self) -> Option<i64> {
                Some(1)
            }
            fn in_txn(&self) -> bool {
                false
            }
            fn values(&self) -> PocValues {
                PocValues {
                    current_db: None,
                    collation_database: None,
                    charset: "utf8mb4".into(),
                    collation: "utf8mb4_bin".into(),
                    results_charset: Some("utf8mb4".into()),
                }
            }
            fn set_applied(&self) -> usize {
                0
            }
            fn begin_command(&mut self) {}
            fn start_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {}
            fn run<'a>(
                &'a mut self,
                _: &'a Lowered,
            ) -> router::BoxFut<'a, Result<Response, SqlError>> {
                self.log.push("poc_run".into());
                Box::pin(async { Ok(ok()) })
            }
            fn prepare(
                &mut self,
                _: u32,
                _: Lowered,
            ) -> router::BoxFut<'_, Result<PreparedInfo, SqlError>> {
                self.log.push("poc_prepare".into());
                Box::pin(async { Ok(PreparedInfo::default()) })
            }
            fn execute(
                &mut self,
                _: u32,
                _: Vec<Param>,
            ) -> router::BoxFut<'_, Result<Response, SqlError>> {
                Box::pin(async { Ok(ok()) })
            }
            fn close(&mut self, _: u32) {}
        }

        struct CappedWaker(Arc<AtomicBool>);
        impl std::task::Wake for CappedWaker {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        fn drive_until_limit<F: Future>(fut: F, max_polls: usize) -> Option<F::Output> {
            let mut fut = std::pin::pin!(fut);
            let woke = Arc::new(AtomicBool::new(false));
            let waker = Waker::from(Arc::new(CappedWaker(Arc::clone(&woke))));
            let mut cx = Context::from_waker(&waker);
            for _ in 0..max_polls {
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(out) => return Some(out),
                    Poll::Pending => {}
                }
            }
            None
        }

        let make_slot = |yields: usize, poc: &DummyPoc| -> Option<Box<Router>> {
            let mut ns = router::newstack::NewSession::default();
            ns.session_mut()
                .vars_mut()
                .set_system_var("max_execution_time", "0")
                .unwrap();
            let r = Router::new(
                NewStackMode::Fallback,
                Box::new(YieldingNew { inner: ns, yields }),
                &poc.values(),
            );
            assert_eq!(r.session_condition(poc), None);
            Some(Box::new(r))
        };

        // Drop query future at every `.await` poll (1..=6) and verify Router is never lost.
        for max_polls in 1..=6 {
            let mut poc = DummyPoc::default();
            let mut slot = make_slot(4, &poc);
            let finished = {
                let mut guard = RouterGuard::take(&mut slot).expect("router present");
                drive_until_limit(guard.query(&mut poc, "SELECT 1"), max_polls)
            };
            assert!(
                slot.is_some(),
                "Router must be returned to slot after dropping query at poll {max_polls}"
            );
            if max_polls < 5 {
                assert!(finished.is_none());
            } else {
                assert!(finished.unwrap().is_ok());
            }
        }

        // Drop prepare future at every `.await` poll (1..=6) and verify Router is never lost.
        for max_polls in 1..=6 {
            let mut poc = DummyPoc::default();
            let mut slot = make_slot(4, &poc);
            {
                let mut guard = RouterGuard::take(&mut slot).expect("router present");
                let _ = drive_until_limit(guard.prepare(&mut poc, 1, "SELECT 1"), max_polls);
            }
            assert!(
                slot.is_some(),
                "Router must be returned to slot after dropping prepare at poll {max_polls}"
            );
        }
    }

    #[test]
    fn execute_poc_kill_auth_self_kill_and_warnings() {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new(
            "%",
            "alice",
            tidb_base::mysql::PrivilegeType(0),
        ));
        mp.add_user(UserRecord::new("%", "super_u", tidb_base::mysql::SuperPriv));
        mp.add_user(UserRecord::new(
            "%",
            "conn_admin",
            tidb_base::mysql::PrivilegeType(0),
        ));
        mp.add_dynamic_priv(DynamicPrivRecord::new(
            "conn_admin",
            "%",
            "CONNECTION_ADMIN",
            false,
        ));
        let handle = Arc::new(tidb_privilege::Handle::new(mp));

        let mgr = ServerSessionManager::new_standalone();
        let bob = mgr.register_new_conn();
        bob.process_info.store(Some(Arc::new(ProcessInfo {
            id: bob.conn_id,
            user: "bob".to_owned(),
            command: tidb_base::mysql::ComSleep,
            ..Default::default()
        })));
        let alice = mgr.register_new_conn();
        alice.process_info.store(Some(Arc::new(ProcessInfo {
            id: alice.conn_id,
            user: "alice".to_owned(),
            command: tidb_base::mysql::ComSleep,
            ..Default::default()
        })));

        let parse_kill = |sql: &str| -> KillIr {
            let lowered = tidb_sql::parse_and_lower(sql).unwrap();
            match lowered.stmt {
                Statement::Kill(k) => k,
                other => panic!("expected KillIr, got {other:?}"),
            }
        };

        let alice_pm = UserPrivileges::new("alice".to_owned(), "%".to_owned(), Arc::clone(&handle));
        let super_pm =
            UserPrivileges::new("super_u".to_owned(), "%".to_owned(), Arc::clone(&handle));
        let admin_pm =
            UserPrivileges::new("conn_admin".to_owned(), "%".to_owned(), Arc::clone(&handle));

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let sm_dyn: &dyn SessionManager = &*mgr;

        // 1. Cross-user KILL without SUPER / CONNECTION_ADMIN -> 1227.
        let mut warns = Vec::new();
        let err = rt
            .block_on(execute_poc_kill(
                &parse_kill(&format!("KILL QUERY {}", bob.conn_id)),
                alice.conn_id,
                "alice",
                "127.0.0.1",
                &[],
                Some(&alice_pm),
                Some(sm_dyn),
                &alice.killer,
                &mut warns,
            ))
            .unwrap_err();
        assert_eq!(err.code, 1227);
        assert!(err.message.contains("SUPER or CONNECTION_ADMIN"), "{err}");
        assert_eq!(bob.killer.get_kill_signal(), 0);

        // 2. SUPER and CONNECTION_ADMIN succeed and interrupt target without setting conn_shutdown.
        for pm in [&super_pm, &admin_pm] {
            bob.killer.reset();
            let mut w = Vec::new();
            rt.block_on(execute_poc_kill(
                &parse_kill(&format!("KILL QUERY {}", bob.conn_id)),
                alice.conn_id,
                "alice",
                "127.0.0.1",
                &[],
                Some(pm),
                Some(sm_dyn),
                &alice.killer,
                &mut w,
            ))
            .unwrap();
            assert_eq!(
                bob.killer.get_kill_signal(),
                tidb_memory::sqlkiller::QueryInterrupted
            );
            assert!(!bob.conn_shutdown.is_cancelled());
        }

        // 3. Unprivileged self-kill via explicit ID or CONNECTION_ID() returns 1317.
        for sql in [
            format!("KILL QUERY {}", alice.conn_id),
            "KILL CONNECTION_ID()".to_owned(),
        ] {
            alice.killer.reset();
            let mut w = Vec::new();
            let err = rt
                .block_on(execute_poc_kill(
                    &parse_kill(&sql),
                    alice.conn_id,
                    "alice",
                    "127.0.0.1",
                    &[],
                    Some(&alice_pm),
                    Some(sm_dyn),
                    &alice.killer,
                    &mut w,
                ))
                .unwrap_err();
            assert_eq!(err.code, 1317, "{sql}");
        }
        alice.killer.reset();

        // 4. Truncated 32-bit odd connection ID -> OK + Warning 1105.
        let mut w = Vec::new();
        rt.block_on(execute_poc_kill(
            &parse_kill("KILL 99999999"),
            alice.conn_id,
            "alice",
            "127.0.0.1",
            &[],
            Some(&alice_pm),
            Some(sm_dyn),
            &alice.killer,
            &mut w,
        ))
        .unwrap();
        assert_eq!(w.len(), 1);
        assert!(
            w[0].err
                .to_string()
                .contains("32bits truncated ConnectionID"),
            "{:?}",
            w[0].err
        );

        // 5. Nonexistent valid global ID -> silent OK, zero warnings.
        let mut w = Vec::new();
        rt.block_on(execute_poc_kill(
            &parse_kill("KILL 2099998"),
            alice.conn_id,
            "alice",
            "127.0.0.1",
            &[],
            Some(&alice_pm),
            Some(sm_dyn),
            &alice.killer,
            &mut w,
        ))
        .unwrap();
        assert!(w.is_empty());

        // 6. Invalid function in KILL expr -> Invalid operation error.
        let mut w = Vec::new();
        let err = rt
            .block_on(execute_poc_kill(
                &parse_kill("KILL VERSION()"),
                alice.conn_id,
                "alice",
                "127.0.0.1",
                &[],
                Some(&alice_pm),
                Some(sm_dyn),
                &alice.killer,
                &mut w,
            ))
            .unwrap_err();
        assert_eq!(err.code, 1105);
        assert!(err.message.contains("Invalid operation"));

        // 7. When privilege_manager is absent (None), PoC matches new stack and allows cross-user KILL.
        bob.killer.reset();
        let mut w = Vec::new();
        rt.block_on(execute_poc_kill(
            &parse_kill(&format!("KILL QUERY {}", bob.conn_id)),
            alice.conn_id,
            "alice",
            "127.0.0.1",
            &[],
            None,
            Some(sm_dyn),
            &alice.killer,
            &mut w,
        ))
        .unwrap();
        assert_eq!(
            bob.killer.get_kill_signal(),
            tidb_memory::sqlkiller::QueryInterrupted
        );
        bob.killer.reset();

        // 8. KILL CONNECTION_ID(<args>) matches Go simple.go:2667 (kills caller's own conn).
        alice.killer.reset();
        let mut w = Vec::new();
        let err = rt
            .block_on(execute_poc_kill(
                &parse_kill("KILL CONNECTION_ID(1)"),
                alice.conn_id,
                "alice",
                "127.0.0.1",
                &[],
                Some(&alice_pm),
                Some(sm_dyn),
                &alice.killer,
                &mut w,
            ))
            .unwrap_err();
        assert_eq!(err.code, 1317);
        assert!(alice.conn_shutdown.is_cancelled());
        alice.killer.reset();
    }

    #[test]
    fn process_info_max_execution_time_gated_by_in_select_stmt() {
        let mgr = ServerSessionManager::new_standalone();
        let ctrl = mgr.register_new_conn();

        let set_cmd = |sql: &str, cmd: u8| {
            store_process_info_entry(
                &ctrl,
                "root",
                "127.0.0.1",
                "40000",
                "",
                sql,
                cmd,
                tidb_mysql_protocol::constants::status::AUTOCOMMIT,
                tidb_base::errors::redact_log_enabled_load(),
                "",
                0,
                None,
                0,
                OOMAlarmVariablesInfo::default(),
            );
        };

        // Non-SELECT commands leave ProcessInfo.max_execution_time = 0.
        set_cmd(
            "SET SESSION max_execution_time = 250",
            tidb_base::mysql::ComQuery,
        );
        let pi = mgr.get_process_info(ctrl.conn_id).unwrap();
        assert_eq!(pi.command, tidb_base::mysql::ComQuery);
        assert_eq!(pi.max_execution_time, 0);

        // SELECT resets max_execution_time to 0 at dispatch start, then InSelectStmt arms 250ms.
        set_cmd("SELECT 1", tidb_base::mysql::ComQuery);
        assert_eq!(
            mgr.get_process_info(ctrl.conn_id)
                .unwrap()
                .max_execution_time,
            0
        );
        mark_process_info_in_select_entry(&ctrl, 250);
        let pi_sel = mgr.get_process_info(ctrl.conn_id).unwrap();
        assert_eq!(pi_sel.info, "SELECT 1");
        assert_eq!(pi_sel.max_execution_time, 250);

        // Resetting back to ComSleep clears max_execution_time back to 0.
        set_cmd("", tidb_base::mysql::ComSleep);
        let pi_sleep = mgr.get_process_info(ctrl.conn_id).unwrap();
        assert_eq!(pi_sleep.command, tidb_base::mysql::ComSleep);
        assert_eq!(pi_sleep.max_execution_time, 0);
    }

    static GLOBAL_INSTANCE_VAR_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn set_mem_quota_query_and_expensive_threshold_work() {
        let _guard = GLOBAL_INSTANCE_VAR_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(
            router::newstack::ClusterGlobals::compiled_defaults(),
        ));
        let lower_sql = |sql: &str| {
            let ast =
                tidb_sql::ir::parse_one_with(sql, &tidb_parser::ParseOptions::default()).unwrap();
            tidb_sql::ir::lower_statement(&ast, sql).unwrap()
        };
        let stmt = lower_sql("SET tidb_mem_quota_query = 100000");
        let tidb_sql::ir::Statement::Set(assigns) = stmt.stmt else {
            panic!("expected SET");
        };
        let (applied, res) = run_set(&mut vars, &assigns, |_| {});
        assert_eq!(applied, 1);
        res.unwrap();
        assert_eq!(vars.mem_quota_query, 100_000);
        assert_eq!(vars.mem_root.get_bytes_limit(), 100_000);

        let old_thresh = tidb_sessionctx::variable::tidb_vars::ExpensiveQueryTimeThreshold
            .load(Ordering::SeqCst);
        let stmt_g = lower_sql("SET GLOBAL tidb_expensive_query_time_threshold = 15");
        let tidb_sql::ir::Statement::Set(assigns_g) = stmt_g.stmt else {
            panic!("expected SET GLOBAL");
        };
        let (applied_g, res_g) = run_set(&mut vars, &assigns_g, |_| {});
        assert_eq!(applied_g, 1);
        res_g.unwrap();
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::ExpensiveQueryTimeThreshold
                .load(Ordering::SeqCst),
            15
        );
        tidb_sessionctx::variable::tidb_vars::ExpensiveQueryTimeThreshold
            .store(old_thresh, Ordering::SeqCst);
    }

    /// Must-Fix #3: `SET GLOBAL tidb_expensive_*` requires `SUPER` or `SYSTEM_VARIABLES_ADMIN`
    /// with `with_grant = false`, returns exact `1227` `"SUPER or SYSTEM_VARIABLES_ADMIN"`, and
    /// only triggers on `global == true`.
    #[test]
    fn set_global_expensive_threshold_privileges() {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new(
            "%",
            "unpriv",
            tidb_base::mysql::PrivilegeType(0),
        ));
        mp.add_user(UserRecord::new("%", "super_u", tidb_base::mysql::SuperPriv));
        mp.add_user(UserRecord::new(
            "%",
            "sysvar_admin",
            tidb_base::mysql::PrivilegeType(0),
        ));
        mp.add_dynamic_priv(DynamicPrivRecord::new(
            "sysvar_admin",
            "%",
            "SYSTEM_VARIABLES_ADMIN",
            false, // without GRANT OPTION
        ));
        let handle = Arc::new(tidb_privilege::Handle::new(mp));

        let unpriv_pm =
            UserPrivileges::new("unpriv".to_owned(), "%".to_owned(), Arc::clone(&handle));
        let super_pm =
            UserPrivileges::new("super_u".to_owned(), "%".to_owned(), Arc::clone(&handle));
        let admin_pm = UserPrivileges::new(
            "sysvar_admin".to_owned(),
            "%".to_owned(),
            Arc::clone(&handle),
        );

        let lower_set = |sql: &str| -> Vec<SetAssignment> {
            let ast =
                tidb_sql::ir::parse_one_with(sql, &tidb_parser::ParseOptions::default()).unwrap();
            match tidb_sql::ir::lower_statement(&ast, sql).unwrap().stmt {
                Statement::Set(assigns) => assigns,
                other => panic!("expected Set, got {other:?}"),
            }
        };

        let global_q = lower_set("SET GLOBAL tidb_expensive_query_time_threshold = 30");
        let global_txn = lower_set("SET GLOBAL tidb_expensive_txn_time_threshold = 300");
        let global_slow = lower_set("SET GLOBAL tidb_slow_log_threshold = 0");
        let global_max_conn = lower_set("SET GLOBAL max_connections = 200");
        let non_global_q = lower_set("SET tidb_expensive_query_time_threshold = 30");
        let non_global_slow = lower_set("SET tidb_slow_log_threshold = 0");
        let session_quota = lower_set("SET tidb_mem_quota_query = 1048576");

        // 1. User with SUPER (no grant option) succeeds.
        assert!(check_set_global_instance_privilege(Some(&super_pm), &[], &global_q).is_ok());
        assert!(check_set_global_instance_privilege(Some(&super_pm), &[], &global_txn).is_ok());
        assert!(check_set_global_instance_privilege(Some(&super_pm), &[], &global_slow).is_ok());
        assert!(
            check_set_global_instance_privilege(Some(&super_pm), &[], &global_max_conn).is_ok()
        );

        // 2. User with SYSTEM_VARIABLES_ADMIN (no grant option) succeeds.
        assert!(check_set_global_instance_privilege(Some(&admin_pm), &[], &global_q).is_ok());
        assert!(check_set_global_instance_privilege(Some(&admin_pm), &[], &global_txn).is_ok());
        assert!(check_set_global_instance_privilege(Some(&admin_pm), &[], &global_slow).is_ok());
        assert!(
            check_set_global_instance_privilege(Some(&admin_pm), &[], &global_max_conn).is_ok()
        );

        // 3. Unprivileged user gets exact 1227 with "SUPER or SYSTEM_VARIABLES_ADMIN" (no "(s)").
        for global_assign in [&global_q, &global_slow, &global_max_conn] {
            let err = check_set_global_instance_privilege(Some(&unpriv_pm), &[], global_assign)
                .unwrap_err();
            assert_eq!(err.code, 1227);
            assert_eq!(
                err.message,
                "Access denied; you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s) for this operation"
            );
        }

        // 4. Non-GLOBAL SET does NOT trigger the global privilege check even for unprivileged user.
        assert!(check_set_global_instance_privilege(Some(&unpriv_pm), &[], &non_global_q).is_ok());
        assert!(
            check_set_global_instance_privilege(Some(&unpriv_pm), &[], &non_global_slow).is_ok()
        );
        assert!(check_set_global_instance_privilege(Some(&unpriv_pm), &[], &session_quota).is_ok());
    }

    /// Must-Fix #1 (PoC production path): an open `PocTxn` records wall-clock `create_time` and
    /// surfaces it via `ProcessInfo.cur_txn_create_time` while idle-in-transaction (`ComSleep`,
    /// empty SQL), triggering `ExpensiveQueryHandle` `expensive_txn` and `ongoing_txn_duration`.
    #[test]
    fn poc_open_txn_populates_cur_txn_create_time_and_triggers_ongoing_txn_metric() {
        let mgr = ServerSessionManager::new_standalone();
        let ctrl = mgr.register_new_conn();

        let mut poc_txn = PocTxn::new(
            "PESSIMISTIC",
            "REPEATABLE-READ",
            987_654,
            Instant::now(),
            None,
        );
        let now_sys = SystemTime::now();
        let started = now_sys - Duration::from_secs(610);
        poc_txn.set_create_time_for_test(started);

        // Idle-in-transaction (`ComSleep`, empty SQL) retains start_ts & create_time.
        store_process_info_entry(
            &ctrl,
            "root",
            "127.0.0.1",
            "40000",
            "test",
            "",
            tidb_base::mysql::ComSleep,
            tidb_mysql_protocol::constants::status::IN_TRANS,
            "OFF",
            "",
            poc_txn.start_ts(),
            Some(poc_txn.create_time()),
            0,
            OOMAlarmVariablesInfo::default(),
        );
        let pi = mgr.get_process_info(ctrl.conn_id).expect("idle-in-txn pi");
        assert_eq!(pi.command, tidb_base::mysql::ComSleep);
        assert_eq!(pi.info, "");
        assert_eq!(pi.cur_txn_start_ts, 987_654);
        assert_eq!(pi.cur_txn_create_time, Some(started));

        let metric_before = tidb_metrics::ongoing_txn_duration_sample_count(false);
        let eq = tidb_session::expensive_query::ExpensiveQueryHandle::new();
        eq.set_session_manager(Arc::clone(&mgr) as Arc<dyn SessionManager>);
        let mut state = tidb_session::expensive_query::ExpensiveQueryRunState::default();
        eq.tick_once(&mut state, Instant::now(), now_sys);
        let metric_after = tidb_metrics::ongoing_txn_duration_sample_count(false);
        assert_eq!(metric_after, metric_before + 1);
        assert!(
            pi.expensive_txn_log_time.load().is_some(),
            "expensive_txn must record log timestamp on idle-in-txn PoC session"
        );
    }

    /// Should-Fix #5: `COM_STMT_CLOSE` / `COM_STMT_RESET` detach any statement tracker left
    /// attached on `mem_root` when no statement is running.
    #[test]
    fn com_stmt_close_and_reset_detach_stmt_tracker() {
        let mut s = router::newstack::new_test_session(Box::new(
            router::newstack::ClusterGlobals::compiled_defaults(),
        ));
        let stmt_tracker =
            tidb_memory::tracker::new_tracker(tidb_memory::tracker::LabelForSQLText, -1);
        stmt_tracker.attach_to(&s.vars().mem_root).unwrap();
        s.vars_mut().stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        assert_eq!(s.vars().mem_root.get_children_for_test().len(), 1);

        // Mirrors `SessionHandler::close` / `SessionHandler::reset_stmt` when idle.
        detach_idle_stmt_tracker(&s);
        assert!(
            s.vars().mem_root.get_children_for_test().is_empty(),
            "COM_STMT_CLOSE / COM_STMT_RESET must detach statement tracker from mem_root"
        );

        // Re-attach and verify second detach (e.g., COM_STMT_RESET followed by COM_STMT_CLOSE)
        // is idempotent and leaves mem_root clean.
        stmt_tracker.attach_to(&s.vars().mem_root).unwrap();
        s.vars_mut().stmt_ctx_mut().mem_tracker = Some(Arc::clone(&stmt_tracker));
        assert_eq!(s.vars().mem_root.get_children_for_test().len(), 1);
        detach_idle_stmt_tracker(&s);
        detach_idle_stmt_tracker(&s);
        assert!(s.vars().mem_root.get_children_for_test().is_empty());
    }

    /// Regression test (#569 E2E Fix 1): routed `NewSession` bound to a `ConnControl` formats
    /// BOTH `8175` (`ErrMemoryExceedForQuery`) and `8176` (`ErrMemoryExceedForInstance`) with the
    /// real `[conn=<conn_id>]` (never `[conn=-1]` or `[conn=0]`) across both executor and
    /// store `KillCancel` cancellation paths.
    #[test]
    fn routed_new_session_8175_and_8176_carry_real_conn_id() {
        let conn_id: u64 = 10_485_852;
        let mgr = ServerSessionManager::new_standalone();
        let ctrl = ConnControl::new(conn_id);
        let mut ns = router::newstack::NewSession::with_globals(
            None,
            None,
            None,
            router::newstack::compiled_defaults_cache(),
            None,
        );
        ns.session_mut().vars_mut().connection_id = conn_id;
        ns.session_mut().bind_conn_control(
            Arc::clone(&ctrl.killer),
            ctrl.kill_cancel.clone(),
            Some(Arc::clone(&mgr) as Arc<dyn SessionManager>),
            Arc::clone(&ctrl.process_info),
        );

        // 1. 8175 via reset_context_of_stmt + PanicOnExceed -> real [conn=10485852].
        let prev_oom = tidb_sessionctx::variable::tidb_vars::OOMAction.load();
        tidb_sessionctx::variable::tidb_vars::OOMAction.store("CANCEL".to_owned());
        ns.session_mut().vars_mut().mem_quota_query = 1024;
        let ast = tidb_sql::ir::parse_one_with("SELECT 1", &tidb_parser::ParseOptions::default())
            .unwrap();
        tidb_executor::select::reset_context_of_stmt(ns.session_mut().core_mut(), &ast, "SELECT 1")
            .unwrap();
        let stmt_tracker = ns
            .session()
            .vars()
            .stmt_ctx()
            .mem_tracker
            .clone()
            .expect("attached");
        let err_8175 = stmt_tracker
            .consume(4096)
            .expect_err("exceeding quota must return 8175");
        assert_eq!(err_8175.code(), 8175);
        assert!(
            err_8175.to_string().ends_with("[conn=10485852]"),
            "8175 from PanicOnExceed must carry real conn_id, got: {err_8175}"
        );
        // Same signal woken at the store/coprocessor boundary via KillCancel also carries real conn_id.
        let store_8175 = tidb_store::driver::error::store_signal_to_error_for_cancel(
            Some(&ctrl.kill_cancel),
            ctrl.kill_cancel.signal(),
        );
        assert_eq!(store_8175.code(), 8175);
        assert!(
            store_8175.to_string().ends_with("[conn=10485852]"),
            "8175 from store KillCancel must carry real conn_id, got: {store_8175}"
        );
        ns.session().vars().stmt_ctx().detach_mem_disk_tracker();
        tidb_sessionctx::variable::tidb_vars::OOMAction.store(prev_oom);

        // 2. 8176 via ServerMemoryExceeded -> real [conn=10485852] on both SqlKiller and store KillCancel.
        ctrl.killer
            .send_kill_signal(tidb_memory::sqlkiller::ServerMemoryExceeded);
        let store_8176 = tidb_store::driver::error::store_signal_to_error_for_cancel(
            Some(&ctrl.kill_cancel),
            ctrl.kill_cancel.signal(),
        );
        assert_eq!(store_8176.code(), 8176);
        assert!(
            store_8176.to_string().ends_with("[conn=10485852]"),
            "8176 from store KillCancel must carry real conn_id, got: {store_8176}"
        );
        let killer_8176 = ctrl
            .killer
            .handle_signal()
            .expect_err("SqlKiller must return 8176");
        assert_eq!(killer_8176.code(), 8176);
        assert!(
            killer_8176.to_string().ends_with("[conn=10485852]"),
            "8176 from SqlKiller must carry real conn_id, got: {killer_8176}"
        );
        ctrl.killer.reset();
    }

    #[test]
    fn poc_txn_mdl_tracking_blocks_and_releases_on_end_or_drop() {
        let mgr = ServerSessionManager::new_standalone();
        let ctrl = mgr.register_new_conn();
        let poc_live_mdl = Arc::new(parking_lot::Mutex::new(SessionMdlState::default()));
        ctrl.live_mdl_slots.write().push(Arc::clone(&poc_live_mdl));

        let reg = PocRegistry::new_detached();
        let job_defs = [
            crate::poc_registry::MdlJob {
                job_id: 1,
                version: 6,
                table_ids: vec![110],
            },
            crate::poc_registry::MdlJob {
                job_id: 2,
                version: 5,
                table_ids: vec![110],
            },
            crate::poc_registry::MdlJob {
                job_id: 3,
                version: 6,
                table_ids: vec![200],
            },
        ];
        let job_ver_base: HashMap<i64, i64> = [(1, 6), (2, 5), (3, 6)].into_iter().collect();
        let job_ids_map: HashMap<i64, String> = [
            (1, "110".to_owned()),
            (2, "110".to_owned()),
            (3, "200".to_owned()),
        ]
        .into_iter()
        .collect();

        // 1. Open explicit PoC read-only txn with EnableMDL=true (#549 #1): locks oldest schema_ver per table.
        let t1 = PocTxn::new("PESSIMISTIC", "REPEATABLE-READ", 100, Instant::now(), None).with_mdl(
            true,
            Arc::clone(&poc_live_mdl),
            Some(reg.register_txn_mdl()),
        );
        t1.lock_table(110, 5);
        t1.lock_table(110, 7); // keeps oldest version 5

        let mut check_sm = job_ver_base.clone();
        mgr.check_old_running_txn(&mut check_sm, &job_ids_map);
        assert_eq!(check_sm, HashMap::from([(2, 5), (3, 6)]));
        assert_eq!(reg.jobs_ready(&job_defs), vec![false, true, true]);

        // COMMIT ends PocTxn -> drops live slot + Registry TxnMdlGuard immediately.
        t1.end(TxnEnd::Commit);
        let mut check_after_commit = job_ver_base.clone();
        mgr.check_old_running_txn(&mut check_after_commit, &job_ids_map);
        assert_eq!(check_after_commit, job_ver_base);
        assert_eq!(reg.jobs_ready(&job_defs), vec![true, true, true]);

        // 2. Dropping PocTxn directly (e.g. reset_connection / close) also releases immediately.
        let t2 = PocTxn::new("OPTIMISTIC", "REPEATABLE-READ", 200, Instant::now(), None).with_mdl(
            true,
            Arc::clone(&poc_live_mdl),
            Some(reg.register_txn_mdl()),
        );
        t2.lock_table(110, 4);
        assert_eq!(reg.jobs_ready(&job_defs), vec![false, false, true]);
        drop(t2);
        let mut check_after_drop = job_ver_base.clone();
        mgr.check_old_running_txn(&mut check_after_drop, &job_ids_map);
        assert_eq!(check_after_drop, job_ver_base);
        assert_eq!(reg.jobs_ready(&job_defs), vec![true, true, true]);

        // 3. When EnableMDL=false at txn start, no MDL table locks are recorded.
        let t_off = PocTxn::new("OPTIMISTIC", "REPEATABLE-READ", 300, Instant::now(), None)
            .with_mdl(
                false,
                Arc::clone(&poc_live_mdl),
                Some(reg.register_txn_mdl()),
            );
        t_off.lock_table(110, 1);
        let mut check_off = job_ver_base.clone();
        mgr.check_old_running_txn(&mut check_off, &job_ids_map);
        assert_eq!(check_off, job_ver_base);
        assert_eq!(reg.jobs_ready(&job_defs), vec![true, true, true]);
        drop(t_off);
    }

    #[test]
    fn eval_poc_binary_params_uses_stmt_type_ctx_for_truncation_warnings() {
        let s = router::newstack::new_test_session(Box::new(
            router::newstack::ClusterGlobals::compiled_defaults(),
        ));
        let bin = vec![tidb_expression::param::BinaryParam {
            tp: tidb_base::mysql::TypeNewDecimal,
            is_unsigned: false,
            is_null: false,
            val: format!("0.{}", "1".repeat(90)).into_bytes(),
        }];

        // SELECT enables `truncate_as_warning`, so over-precise NEWDECIMAL records WarnDataTruncated.
        let select_stmt = tidb_sql::parse_and_lower("SELECT ?").unwrap().stmt;
        let mut select_warns = Vec::new();
        let lits = eval_poc_binary_params(s.vars(), &select_stmt, &bin, &mut select_warns).unwrap();
        assert_eq!(lits.len(), 1);
        assert_eq!(select_warns.len(), 1);
        assert_eq!(
            select_warns[0].err.code(),
            tidb_base::mysql::WarnDataTruncated as isize
        );

        // Non-SELECT (SET) enables `ignore_truncate_err`, dropping the truncation warning.
        let set_stmt = tidb_sql::parse_and_lower("SET @x = ?").unwrap().stmt;
        let mut set_warns = Vec::new();
        let _ = eval_poc_binary_params(s.vars(), &set_stmt, &bin, &mut set_warns).unwrap();
        assert!(set_warns.is_empty());
    }

    #[tokio::test]
    async fn startup_tidb_table_read_retries_after_stalled_first_attempt_and_fails_fast_on_sql_err()
    {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let policy = tidb_domain::MetaReadPolicy {
            probe_timeout: Duration::from_millis(30),
            full_load_timeout: Duration::from_millis(40),
            retry_backoffs: vec![Duration::from_millis(5), Duration::from_millis(10)],
            jitter_percent: 0,
            max_retry_budget: Some(Duration::from_secs(2)),
        };

        // 1. First attempt stalls past per-try timeout and returns a KV timeout error;
        //    second attempt succeeds cleanly instead of aborting node startup.
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_cb = Arc::clone(&attempts);
        let timeout = policy.timeout_for(tidb_domain::MetaReadTier::FullLoad);
        let rows = read_tidb_table_rows_with_policy(&policy, Duration::from_secs(15), || {
            let attempts = Arc::clone(&attempts_cb);
            async move {
                let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    match tokio::time::timeout(timeout, tokio::time::sleep(Duration::from_secs(5)))
                        .await
                    {
                        Ok(()) => unreachable!(),
                        Err(_) => Err(SqlError::new(
                            tidb_base::errno::ErrUnknown,
                            format!("KV read timed out after {}ms", timeout.as_millis()),
                        )),
                    }
                } else {
                    Ok(vec![vec![Value::from("system_tz"), Value::from("UTC")]])
                }
            }
        })
        .await
        .expect("second attempt should recover after stalled first attempt");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::from("system_tz"));

        // 2. Deterministic SQL errors (e.g. ErrNoSuchTable) fail fast without burning retries.
        let sql_attempts = Arc::new(AtomicUsize::new(0));
        let sql_attempts_cb = Arc::clone(&sql_attempts);
        let err = read_tidb_table_rows_with_policy(&policy, Duration::from_secs(15), || {
            let attempts = Arc::clone(&sql_attempts_cb);
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                Err(SqlError::new(
                    tidb_base::errno::ErrNoSuchTable,
                    "Table 'mysql.tidb' doesn't exist",
                ))
            }
        })
        .await
        .expect_err("missing table should fail immediately");
        assert_eq!(err.code, tidb_base::errno::ErrNoSuchTable);
        assert_eq!(sql_attempts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn try_eval_scalar_binary_params_matches_eval_poc_binary_params() {
        use tidb_expression::param::BinaryParam;
        let s = router::newstack::new_test_session(Box::new(
            router::newstack::ClusterGlobals::compiled_defaults(),
        ));
        let stmt = tidb_sql::parse_and_lower("SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?")
            .unwrap()
            .stmt;
        let scalars = vec![
            BinaryParam {
                tp: tidb_base::mysql::TypeNull,
                is_unsigned: false,
                is_null: true,
                val: vec![],
            },
            BinaryParam {
                tp: tidb_base::mysql::TypeTiny,
                is_unsigned: false,
                is_null: false,
                val: vec![(-42i8) as u8],
            },
            BinaryParam {
                tp: tidb_base::mysql::TypeTiny,
                is_unsigned: true,
                is_null: false,
                val: vec![250u8],
            },
            BinaryParam {
                tp: tidb_base::mysql::TypeShort,
                is_unsigned: false,
                is_null: false,
                val: (-1234i16).to_le_bytes().to_vec(),
            },
            BinaryParam {
                tp: tidb_base::mysql::TypeYear,
                is_unsigned: true,
                is_null: false,
                val: 2026u16.to_le_bytes().to_vec(),
            },
            BinaryParam {
                tp: tidb_base::mysql::TypeLong,
                is_unsigned: false,
                is_null: false,
                val: (-99_001i32).to_le_bytes().to_vec(),
            },
            BinaryParam {
                tp: tidb_base::mysql::TypeLonglong,
                is_unsigned: true,
                is_null: false,
                val: (u64::MAX - 3).to_le_bytes().to_vec(),
            },
            BinaryParam {
                tp: tidb_base::mysql::TypeLonglong,
                is_unsigned: false,
                is_null: false,
                val: (i64::MIN + 9).to_le_bytes().to_vec(),
            },
            BinaryParam {
                tp: tidb_base::mysql::TypeFloat,
                is_unsigned: false,
                is_null: false,
                val: 3.25f32.to_le_bytes().to_vec(),
            },
            BinaryParam {
                tp: tidb_base::mysql::TypeDouble,
                is_unsigned: false,
                is_null: false,
                val: (-123.5f64).to_le_bytes().to_vec(),
            },
        ];

        let fast = try_eval_scalar_binary_params(&scalars).expect("scalar fast path");
        let mut warns = Vec::new();
        let slow = eval_poc_binary_params(s.vars(), &stmt, &scalars, &mut warns).unwrap();
        assert!(warns.is_empty());
        assert_eq!(fast, slow);

        // Non-null TypeNull? No: NULL with non-Null type (e.g. TypeLong + is_null=true) falls back cleanly
        let non_scalar = vec![BinaryParam {
            tp: tidb_base::mysql::TypeLong,
            is_unsigned: false,
            is_null: true,
            val: vec![],
        }];
        assert!(try_eval_scalar_binary_params(&non_scalar).is_none());
        let str_param = vec![BinaryParam {
            tp: tidb_base::mysql::TypeVarchar,
            is_unsigned: false,
            is_null: false,
            val: b"abc".to_vec(),
        }];
        assert!(try_eval_scalar_binary_params(&str_param).is_none());
    }

    /// B1 M1 regression: `SET SESSION_STATES` with `autocommit=0` + `time_zone='-03:30'` +
    /// `sql_mode` + `transaction_isolation` + user vars must propagate to the PoC session so
    /// statements routed to PoC (because `autocommit=0` trips Router step 0) observe the restored
    /// values instead of defaults, survive a `build_default_vars` rebuild over cluster globals,
    /// and clear stale overrides on an in-place re-sync.
    #[tokio::test]
    async fn set_session_states_propagates_vars_to_poc_routed_statements_and_resyncs() {
        use router::newstack::{ClusterGlobals, NewSession, compiled_defaults_cache};
        use router::{BoxFut, NewStackMode, PocEngine, PocValues, Router};
        use tidb_server::driver::QueryCtx as _;
        use tidb_sessionctx::exprctx::UserVarsReader as _;

        struct ConstPoc {
            vars: Box<tidb_sessionctx::variable::session::SessionVars>,
            session_values: Vec<SessionValue>,
            warnings: Vec<SQLWarn>,
            current_db: Option<String>,
            in_txn: bool,
            poc_runs: usize,
        }

        impl ConstPoc {
            fn new() -> Self {
                Self {
                    vars: build_default_vars(ClusterGlobals::compiled_defaults(), &[]).unwrap(),
                    session_values: Vec::new(),
                    warnings: Vec::new(),
                    current_db: None,
                    in_txn: false,
                    poc_runs: 0,
                }
            }

            fn mirror_states(&mut self, json: &str) {
                let mut states = tidb_sessionctx::sessionstates::SessionStates::default();
                states.unmarshal_json(json.as_bytes()).unwrap();
                self.session_values.clear();
                self.vars = build_default_vars(ClusterGlobals::compiled_defaults(), &[]).unwrap();
                apply_restored_session_states_to_vars(
                    &mut self.vars,
                    &states,
                    &mut self.session_values,
                )
                .unwrap();
                self.current_db =
                    (!self.vars.current_db.is_empty()).then(|| self.vars.current_db.clone());
            }
        }

        impl PocEngine for ConstPoc {
            fn admissible_schema_version(&self) -> Option<i64> {
                None
            }
            fn in_txn(&self) -> bool {
                self.in_txn
            }
            fn values(&self) -> PocValues {
                PocValues {
                    current_db: self.current_db.clone(),
                    collation_database: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                }
            }
            fn set_applied(&self) -> usize {
                0
            }
            fn begin_command(&mut self) {}
            fn start_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {}
            fn run<'a>(
                &'a mut self,
                lowered: &'a Lowered,
            ) -> BoxFut<'a, Result<Response, SqlError>> {
                self.poc_runs += 1;
                let res = match &lowered.stmt {
                    Statement::Select(sel) => {
                        let mut env = constant::ConstEnv {
                            server_version: "8.0.11-TiDB-v8.5.8",
                            current_db: self.current_db.as_deref(),
                            user: "root@127.0.0.1",
                            current_user: "root@%",
                            connection_id: 1,
                            have_ssl: "DISABLED",
                            vars: &mut self.vars,
                            warnings: &mut self.warnings,
                        };
                        env.select(sel, &[]).map(Response::ResultSet)
                    }
                    _ => Err(SqlError::new(1105, "unexpected stmt in test")),
                };
                Box::pin(async move { res })
            }
            fn prepare(
                &mut self,
                _: u32,
                _: Lowered,
            ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "prepare")) })
            }
            fn execute(&mut self, _: u32, _: Vec<Param>) -> BoxFut<'_, Result<Response, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "execute")) })
            }
            fn close(&mut self, _: u32) {}
            fn set_prev_stmt(&mut self, _: &router::LastStmtInfo) {}
        }

        let mut ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        b.init_with_db_infos(vec![], vec![], vec![], 1)
            .await
            .unwrap();
        ns.session_mut()
            .set_domain_info_schema(Arc::new(b.build(1).await));
        let mut poc = ConstPoc::new();
        let mut router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());

        // Sub-case A (B4): First run a PoC-routed statement (`SHOW VARIABLES LIKE 'autocommit'`)
        // to leave `router.poc_dirty = true` and `last.engine = Engine::Poc`, then run
        // `SET SESSION_STATES` with `autocommit=1`, `affected-rows=7`, `found-rows=13`,
        // `last-insert-id=99`, `warnings`, and a restored prepared statement `id=5` (`SELECT ? + 10`).
        // Verify:
        // 1. A subsequent new-stack `SELECT 1` is NOT clobbered by stale `poc_dirty` (`vars.stmt_ctx()`
        //    retains `prev_affected_rows == 7` and `prev_last_insert_id == 99`, and `poc_runs` does not increase).
        // 2. Binary execution of restored prepared statement `5` succeeds (`32 + 10 = 42`).
        let _ = router
            .query(&mut poc, "SHOW VARIABLES LIKE 'autocommit'")
            .await;
        // Run `SET SESSION_STATES` with autocommit=1 (`status=2`), restored counters, and stmt 5.
        let json_new = r#"{"current-db":"test","sys-vars":{"time_zone":"-03:30","autocommit":"1"},"status":2,"affected-rows":7,"found-rows":13,"last-insert-id":99,"warnings":[{"level":"Warning","msg":"restored-warn"}],"prepared-stmt-id":5,"prepared-stmts":{"5":{"text":"SELECT ? + 10","types":"CAA="}}}"#;
        let sql_new = format!("SET SESSION_STATES '{json_new}'");
        {
            let ctx = router.tidb_ctx_mut_refreshed().unwrap();
            let (mut stmts, _) = ctx.parse(&sql_new).unwrap();
            ctx.execute_stmt(stmts.pop().unwrap()).await.unwrap();
            let ids = ctx.prepared_stmt_ids();
            poc.mirror_states(json_new);
            router.reset_after_set_session_states(&mut poc);
            for id in ids {
                router.register_restored_new_stmt(id);
            }
        }
        assert_eq!(router.last_stmt().engine, router::Engine::New);
        assert_eq!(router.last_stmt().affected_rows, 7);
        assert_eq!(router.last_stmt().found_rows, 13);
        assert_eq!(router.last_stmt().last_insert_id, 99);

        // Immediately run a new-stack `SELECT 1` — stale `poc_dirty` must NOT clobber the restored
        // `prev_affected_rows` / `prev_last_insert_id` inputs before `ResetContextOfStmt`.
        let poc_runs_before_new = poc.poc_runs;
        let resp_sel = router.query(&mut poc, "SELECT 1").await.unwrap();
        assert_eq!(
            poc.poc_runs, poc_runs_before_new,
            "SELECT 1 must run on new stack"
        );
        assert!(
            matches!(resp_sel, Response::Encoded(_)),
            "expected new-stack Encoded response"
        );
        {
            let vars = router.new_stack().session().vars();
            assert_eq!(vars.stmt_ctx().prev_affected_rows, 7);
            assert_eq!(vars.stmt_ctx().prev_last_insert_id, 99);
            assert_eq!(vars.get_system_var("time_zone").0, "-03:30");
        }

        // Execute restored prepared statement `5` (`SELECT ? + 10`) with binary param `32` -> `42`.
        let bin_args = [tidb_expression::param::BinaryParam {
            tp: tidb_base::mysql::TypeLonglong,
            is_unsigned: false,
            is_null: false,
            val: 32i64.to_le_bytes().to_vec(),
        }];
        match router
            .try_execute_prepared_streaming(&mut poc, 5, &bin_args)
            .await
        {
            router::StreamingOutcome::ResultSet(mut rs, _guards) => {
                let mut chk = rs.new_chunk().unwrap();
                rs.next(router.new_stack_mut().session_mut(), &mut chk)
                    .await
                    .unwrap();
                assert_eq!(chk.num_rows(), 1);
                assert_eq!(chk.get_row(0).get_int64(0), 42);
                rs.close(router.new_stack_mut().session_mut())
                    .await
                    .unwrap();
                router.finish_streaming_new(&mut poc);
            }
            _ => panic!("expected new-stack StreamingOutcome::ResultSet for restored stmt 5"),
        }

        // Sub-case B (B4): After `SET SESSION_STATES` with warnings, immediate `SHOW WARNINGS`
        // must route to the new stack (`last.engine == Engine::New`) and return `"restored-warn"`.
        {
            let ctx = router.tidb_ctx_mut_refreshed().unwrap();
            let (mut stmts, _) = ctx.parse(&sql_new).unwrap();
            ctx.execute_stmt(stmts.pop().unwrap()).await.unwrap();
            poc.mirror_states(json_new);
            router.reset_after_set_session_states(&mut poc);
        }
        let resp_warn = router.query(&mut poc, "SHOW WARNINGS").await.unwrap();
        let Response::Encoded(enc_warn) = resp_warn else {
            panic!("expected Encoded for SHOW WARNINGS, got {resp_warn:?}");
        };
        assert_eq!(enc_warn.rows.len(), 1);
        assert!(
            enc_warn.rows[0]
                .windows(b"restored-warn".len())
                .any(|w| w == b"restored-warn"),
            "expected restored-warn in encoded SHOW WARNINGS row: {:?}",
            enc_warn.rows[0]
        );

        // Sub-case C (M1): `SET SESSION_STATES` with `autocommit=0` + `tidb_read_staleness=-5` +
        // `time_zone='-03:30'` + `sql_mode` + `transaction_isolation` + user vars propagates to
        // PoC-routed statements (kept on PoC via an active PoC txn now that `tidb_read_staleness`
        // runs on the new stack per D05.4).
        let poc_runs_before = poc.poc_runs;
        poc.in_txn = true;
        let json1 = r#"{"current-db":"test","sys-vars":{"time_zone":"-03:30","autocommit":"0","tidb_read_staleness":"-5","sql_mode":"STRICT_TRANS_TABLES","transaction_isolation":"READ-COMMITTED"},"user-var-values":{"u":{"k":5,"b":"aGVsbG8="}},"status":0}"#;
        let sql1 = format!("SET SESSION_STATES '{json1}'");
        {
            let ctx = router.tidb_ctx_mut_refreshed().unwrap();
            let (mut stmts, _) = ctx.parse(&sql1).unwrap();
            ctx.execute_stmt(stmts.pop().unwrap()).await.unwrap();
            poc.mirror_states(json1);
            router.reset_after_set_session_states(&mut poc);
        }

        // Active PoC transaction keeps queries on the PoC path (Router step 0) while
        // `autocommit=0` and `tidb_read_staleness` are now handled on the new stack and still
        // propagated to PoC vars.
        assert_eq!(router.session_condition(&poc), Some("explicit transaction"));
        let query = "SELECT @@time_zone, @@autocommit, @@sql_mode, @@transaction_isolation";
        let resp = router.query(&mut poc, query).await.unwrap();
        assert_eq!(
            poc.poc_runs,
            poc_runs_before + 1,
            "SELECT must route through PoC under active PoC txn"
        );
        let Response::ResultSet(rs) = resp else {
            panic!("expected ResultSet");
        };
        assert_eq!(rs.rows.len(), 1);
        assert_eq!(rs.rows[0][0], Value::from("-03:30"));
        assert_eq!(rs.rows[0][1], Value::Int(0));
        assert_eq!(rs.rows[0][2], Value::from("STRICT_TRANS_TABLES"));
        assert_eq!(rs.rows[0][3], Value::from("READ-COMMITTED"));
        assert_eq!(
            poc.vars
                .state
                .user_vars
                .get_user_var_val("u")
                .map(|d| d.get_string().to_vec()),
            Some(b"hello".to_vec())
        );

        // Rebuilding default_vars over cluster globals retains all restored session overrides.
        let rebuilt =
            build_default_vars(ClusterGlobals::compiled_defaults(), &poc.session_values).unwrap();
        assert_eq!(rebuilt.get_system_var("time_zone").0, "-03:30");
        assert_eq!(rebuilt.get_system_var("autocommit").0, "OFF");
        assert!(!rebuilt.is_autocommit());
        assert_eq!(rebuilt.get_system_var("sql_mode").0, "STRICT_TRANS_TABLES");
        assert_eq!(
            rebuilt.get_system_var("transaction_isolation").0,
            "READ-COMMITTED"
        );

        // In-place re-sync clears previous overrides (`sql_mode` returns to default).
        let json2 = r#"{"sys-vars":{"time_zone":"UTC","autocommit":"0","tidb_read_staleness":"-5"},"status":0}"#;
        let sql2 = format!("SET SESSION_STATES '{json2}'");
        {
            let ctx = router.tidb_ctx_mut_refreshed().unwrap();
            let (mut stmts, _) = ctx.parse(&sql2).unwrap();
            ctx.execute_stmt(stmts.pop().unwrap()).await.unwrap();
            poc.mirror_states(json2);
            router.reset_after_set_session_states(&mut poc);
        }

        let resp2 = router.query(&mut poc, query).await.unwrap();
        assert_eq!(poc.poc_runs, poc_runs_before + 2);
        let Response::ResultSet(rs2) = resp2 else {
            panic!("expected ResultSet");
        };
        assert_eq!(rs2.rows[0][0], Value::from("UTC"));
        assert_eq!(rs2.rows[0][1], Value::Int(0));
        assert_ne!(
            rs2.rows[0][2],
            Value::from("STRICT_TRANS_TABLES"),
            "in-place re-sync must not retain stale sql_mode"
        );
    }

    #[tokio::test]
    async fn vs2_09_mid_txn_set_enforces_1568_and_preserves_one_shot() {
        use router::newstack::{ClusterGlobals, NewSession, compiled_defaults_cache};
        use router::{BoxFut, NewStackMode, PocEngine, PocValues, Router};
        use tidb_sessionctx::variable::session_state::{OneShotState, TxnIsolationLevelOneShot};

        struct RealSetPoc {
            vars: Box<tidb_sessionctx::variable::session::SessionVars>,
            new_in_txn: bool,
            set_applied: usize,
        }

        impl RealSetPoc {
            fn new() -> Self {
                Self {
                    vars: build_default_vars(ClusterGlobals::compiled_defaults(), &[]).unwrap(),
                    new_in_txn: false,
                    set_applied: 0,
                }
            }
        }

        impl PocEngine for RealSetPoc {
            fn admissible_schema_version(&self) -> Option<i64> {
                None
            }
            fn in_txn(&self) -> bool {
                false
            }
            fn values(&self) -> PocValues {
                PocValues {
                    current_db: Some("test".to_owned()),
                    collation_database: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                }
            }
            fn set_applied(&self) -> usize {
                self.set_applied
            }
            fn begin_command(&mut self) {}
            fn start_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {}
            fn run<'a>(
                &'a mut self,
                lowered: &'a Lowered,
            ) -> BoxFut<'a, Result<Response, SqlError>> {
                let res = match &lowered.stmt {
                    Statement::Set(assignments) => {
                        let in_txn = self.new_in_txn;
                        let mut autocommit = self.vars.is_autocommit();
                        let mut turned_on = false;
                        let (applied, r) =
                            run_set_in_txn(&mut self.vars, in_txn, assignments, |change| {
                                turned_on |= autocommit_turns_on(&mut autocommit, &change.values);
                            });
                        self.set_applied = applied;
                        if turned_on {
                            self.new_in_txn = false;
                        }
                        r.map(|()| ok())
                    }
                    _ => Err(SqlError::new(1105, "unexpected PoC statement in test")),
                };
                if res.is_ok() && !self.new_in_txn {
                    self.vars
                        .set_txn_isolation_level_one_shot_state_for_next_txn();
                }
                Box::pin(async move { res })
            }
            fn prepare(
                &mut self,
                _: u32,
                _: Lowered,
            ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "prepare")) })
            }
            fn execute(&mut self, _: u32, _: Vec<Param>) -> BoxFut<'_, Result<Response, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "execute")) })
            }
            fn close(&mut self, _: u32) {}
            fn set_prev_stmt(&mut self, _: &router::LastStmtInfo) {}
            fn isolation_one_shot(&self) -> Option<TxnIsolationLevelOneShot> {
                Some(self.vars.state.txn_isolation_level_one_shot.clone())
            }
            fn set_isolation_one_shot(&mut self, one_shot: TxnIsolationLevelOneShot) {
                self.vars.state.txn_isolation_level_one_shot = one_shot;
            }
            fn set_new_in_txn(&mut self, in_txn: bool) {
                self.new_in_txn = in_txn;
            }
        }

        let mut ns = NewSession::new_with_empty_store(compiled_defaults_cache());
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        let t = tidb_model::TableInfo {
            id: 1,
            name: tidb_parser::model::CIStr::new("t"),
            columns: Some(vec![Arc::new(tidb_model::ColumnInfo {
                id: 1,
                name: tidb_parser::model::CIStr::new("id"),
                offset: 0,
                field_type: tidb_parser::types::FieldType::new(tidb_base::mysql::TypeLong),
                state: tidb_model::StatePublic,
                ..Default::default()
            })]),
            pk_is_handle: true,
            state: tidb_model::StatePublic,
            ..Default::default()
        };
        let mut db = tidb_model::DBInfo {
            id: 1,
            name: tidb_parser::model::CIStr::new("test"),
            state: tidb_model::StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::new(t)]);
        b.init_with_db_infos(vec![db], vec![], vec![], 1)
            .await
            .unwrap();
        ns.session_mut()
            .set_domain_info_schema(Arc::new(b.build(1).await));
        ns.session_mut().vars_mut().current_db = "test".to_owned();
        let mut poc = RealSetPoc::new();
        let mut router = Router::new(NewStackMode::Strict, Box::new(ns), &poc.values());

        // 1. One-shot isolation + explicit BEGIN: mid-txn SET TRANSACTION ISOLATION LEVEL
        //    (REPEATABLE READ / SERIALIZABLE) and SET SESSION tx_read_ts must fail with 1568
        //    without mutating session_condition or advancing OneShotUse!
        router
            .query(&mut poc, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .await
            .unwrap();
        assert_eq!(
            router
                .new_stack()
                .session()
                .vars()
                .state
                .txn_isolation_level_one_shot
                .state,
            OneShotState::OneShotUse
        );

        router.query(&mut poc, "BEGIN").await.unwrap();
        assert!(router.new_stack().session().vars().in_txn());

        for sql in [
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET SESSION tx_read_ts = '2026-12-04 00:00:00'",
        ] {
            let err = router.query(&mut poc, sql).await.unwrap_err();
            assert_eq!(
                (err.code, err.state),
                (1568, "25001"),
                "mid-txn `{sql}` must return 1568 (25001), got {err:?}"
            );
            assert_eq!(
                router.session_condition(&poc),
                None,
                "rejected `{sql}` must not trip session_condition"
            );
            assert!(
                router.new_stack().session().vars().in_txn(),
                "rejected `{sql}` must preserve active new-stack txn"
            );
        }

        // Mid-txn unrelated SET and ADMIN FLUSH PLAN_CACHE must NOT advance OneShotUse while in txn.
        router
            .query(&mut poc, "SET @@time_zone = 'UTC'")
            .await
            .unwrap();
        assert_eq!(
            router
                .new_stack()
                .session()
                .vars()
                .state
                .txn_isolation_level_one_shot
                .state,
            OneShotState::OneShotUse,
            "mid-txn SET must not advance OneShotUse"
        );
        router
            .query(&mut poc, "ADMIN FLUSH PLAN_CACHE")
            .await
            .unwrap();
        assert_eq!(
            router
                .new_stack()
                .session()
                .vars()
                .state
                .txn_isolation_level_one_shot
                .state,
            OneShotState::OneShotUse,
            "mid-txn ADMIN FLUSH PLAN_CACHE must not advance OneShotUse"
        );

        // Subsequent SELECT still runs cleanly on the active new-stack txn, and COMMIT clears OneShotUse.
        router
            .query(&mut poc, "SELECT id FROM t WHERE id = 1")
            .await
            .unwrap();
        router.query(&mut poc, "COMMIT").await.unwrap();
        assert!(!router.new_stack().session().vars().in_txn());
        assert_eq!(
            router
                .new_stack()
                .session()
                .vars()
                .state
                .txn_isolation_level_one_shot
                .state,
            OneShotState::OneShotDef
        );

        // 2. autocommit=0 lazy activation -> mid-txn SET TRANSACTION ISOLATION LEVEL returns 1568,
        //    and SET autocommit = 1 implicitly commits & advances OneShotUse -> OneShotDef.
        router.query(&mut poc, "SET autocommit = 0").await.unwrap();
        router
            .query(&mut poc, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .await
            .unwrap();
        router
            .query(&mut poc, "SELECT id FROM t WHERE id = 1")
            .await
            .unwrap();
        assert!(router.new_stack().session().vars().in_txn());
        let err = router
            .query(&mut poc, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .await
            .unwrap_err();
        assert_eq!((err.code, err.state), (1568, "25001"));
        router.query(&mut poc, "SET autocommit = 1").await.unwrap();
        assert!(!router.new_stack().session().vars().in_txn());
        assert_eq!(
            router
                .new_stack()
                .session()
                .vars()
                .state
                .txn_isolation_level_one_shot
                .state,
            OneShotState::OneShotDef,
            "SET autocommit = 1 implicit commit must advance OneShotUse -> OneShotDef"
        );
    }

    #[tokio::test]
    async fn router_strict_and_fallback_sync_parallel_apply_and_advanced_join_hint() {
        use router::newstack::{ClusterGlobals, NewSession, compiled_defaults_cache};
        use router::{BoxFut, NewStackMode, PocEngine, PocValues, Router};

        for var in ["tidb_enable_parallel_apply", "tidb_opt_advanced_join_hint"] {
            assert!(IGNORED_SYSVARS.contains(&var), "IGNORED_SYSVARS: {var}");
            assert!(
                router::sync::SYNCED_SYSVARS.contains(&var),
                "SYNCED_SYSVARS: {var}"
            );
        }

        struct RealSetPoc {
            vars: Box<tidb_sessionctx::variable::session::SessionVars>,
            set_applied: usize,
            new_in_txn: bool,
        }
        impl RealSetPoc {
            fn new() -> Self {
                Self {
                    vars: build_default_vars(ClusterGlobals::compiled_defaults(), &[]).unwrap(),
                    set_applied: 0,
                    new_in_txn: false,
                }
            }
        }
        impl PocEngine for RealSetPoc {
            fn admissible_schema_version(&self) -> Option<i64> {
                None
            }
            fn in_txn(&self) -> bool {
                false
            }
            fn values(&self) -> PocValues {
                PocValues {
                    current_db: Some("test".to_owned()),
                    collation_database: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                }
            }
            fn set_applied(&self) -> usize {
                self.set_applied
            }
            fn begin_command(&mut self) {}
            fn start_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {}
            fn run<'a>(
                &'a mut self,
                lowered: &'a Lowered,
            ) -> BoxFut<'a, Result<Response, SqlError>> {
                let res = match &lowered.stmt {
                    Statement::Set(assignments) => {
                        let (applied, r) =
                            run_set_in_txn(&mut self.vars, self.new_in_txn, assignments, |_| {});
                        self.set_applied = applied;
                        r.map(|()| ok())
                    }
                    _ => Err(SqlError::new(1105, "unexpected PoC statement in test")),
                };
                Box::pin(async move { res })
            }
            fn prepare(
                &mut self,
                _: u32,
                _: Lowered,
            ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "prepare")) })
            }
            fn execute(&mut self, _: u32, _: Vec<Param>) -> BoxFut<'_, Result<Response, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "execute")) })
            }
            fn close(&mut self, _: u32) {}
            fn set_prev_stmt(&mut self, _: &router::LastStmtInfo) {}
            fn set_new_in_txn(&mut self, in_txn: bool) {
                self.new_in_txn = in_txn;
            }
        }

        let cell = |resp: Response| -> String {
            match resp {
                Response::Encoded(enc) => {
                    assert_eq!(enc.rows.len(), 1);
                    let len = enc.rows[0][0] as usize;
                    String::from_utf8_lossy(&enc.rows[0][1..1 + len]).into_owned()
                }
                Response::ResultSet(rs) => {
                    assert_eq!(rs.rows.len(), 1);
                    match &rs.rows[0][0] {
                        Value::Int(v) => v.to_string(),
                        Value::UInt(v) => v.to_string(),
                        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                        other => panic!("unexpected cell: {other:?}"),
                    }
                }
                other => panic!("expected Encoded or ResultSet, got {other:?}"),
            }
        };

        for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
            let mut ns = NewSession::new_with_empty_store(compiled_defaults_cache());
            let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
            let t = tidb_model::TableInfo {
                id: 1,
                name: tidb_parser::model::CIStr::new("t"),
                columns: Some(vec![Arc::new(tidb_model::ColumnInfo {
                    id: 1,
                    name: tidb_parser::model::CIStr::new("id"),
                    offset: 0,
                    field_type: tidb_parser::types::FieldType::new(tidb_base::mysql::TypeLong),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                })]),
                pk_is_handle: true,
                state: tidb_model::StatePublic,
                ..Default::default()
            };
            let mut db = tidb_model::DBInfo {
                id: 1,
                name: tidb_parser::model::CIStr::new("test"),
                state: tidb_model::StatePublic,
                ..Default::default()
            };
            db.deprecated.tables = Some(vec![Arc::new(t)]);
            b.init_with_db_infos(vec![db], vec![], vec![], 1)
                .await
                .unwrap();
            ns.session_mut()
                .set_domain_info_schema(Arc::new(b.build(1).await));
            ns.session_mut().vars_mut().current_db = "test".to_owned();
            ns.session_mut()
                .vars_mut()
                .set_system_var("tidb_opt_advanced_join_hint", "ON")
                .unwrap();

            let mut poc = RealSetPoc::new();
            let mut router = Router::new(mode, Box::new(ns), &poc.values());

            // 1. Session-level SET tidb_enable_parallel_apply succeeds and syncs to NewSession.
            assert!(!router.new_stack().session().vars().enable_parallel_apply);
            router
                .query(&mut poc, "SET SESSION tidb_enable_parallel_apply = 1")
                .await
                .unwrap();
            assert!(router.new_stack().session().vars().enable_parallel_apply);
            assert_eq!(
                cell(
                    router
                        .query(&mut poc, "SELECT @@tidb_enable_parallel_apply")
                        .await
                        .unwrap()
                ),
                "1"
            );
            router
                .query(&mut poc, "SET tidb_enable_parallel_apply = OFF")
                .await
                .unwrap();
            assert!(!router.new_stack().session().vars().enable_parallel_apply);
            router
                .query(&mut poc, "SET tidb_enable_parallel_apply = ON")
                .await
                .unwrap();
            assert!(router.new_stack().session().vars().enable_parallel_apply);
            router
                .query(&mut poc, "SET tidb_enable_parallel_apply = DEFAULT")
                .await
                .unwrap();
            assert!(!router.new_stack().session().vars().enable_parallel_apply);
            assert_eq!(
                cell(
                    router
                        .query(&mut poc, "SELECT @@tidb_enable_parallel_apply")
                        .await
                        .unwrap()
                ),
                "0"
            );

            // Invalid values reject with 1231 and GLOBAL scope rejects with 1235 without diverging.
            assert_eq!(
                router
                    .query(&mut poc, "SET tidb_enable_parallel_apply = 'invalid'")
                    .await
                    .unwrap_err()
                    .code,
                1231
            );
            assert_eq!(
                router
                    .query(&mut poc, "SET GLOBAL tidb_enable_parallel_apply = ON")
                    .await
                    .unwrap_err()
                    .code,
                1235
            );
            assert_eq!(router.session_condition(&poc), None);

            // 2. Session-level SET tidb_opt_advanced_join_hint switches planner join-hint conflict
            //    warnings (planner/core/integration:205-213).
            let conflict_sql = "SELECT /*+ hash_join(t1) merge_join(t2) */ * \
                FROM t t1 JOIN t t2 JOIN t t3 WHERE t1.id = t2.id AND t2.id = t3.id";
            router
                .query(&mut poc, "SET @@tidb_opt_advanced_join_hint = 0")
                .await
                .unwrap();
            assert!(
                !router
                    .new_stack()
                    .session()
                    .vars()
                    .enable_advanced_join_hint
            );
            router.query(&mut poc, conflict_sql).await.unwrap();
            let warns_off = router
                .new_stack()
                .session()
                .vars()
                .stmt_ctx()
                .get_warnings();
            assert_eq!(warns_off.len(), 1, "mode={mode:?} warns_off={warns_off:?}");
            assert_eq!(
                String::from_utf8_lossy(
                    &tidb_base::terror::to_sql_error(&warns_off[0].err).message
                ),
                "Join hints are conflict, you can only specify one type of join"
            );

            router
                .query(&mut poc, "SET @@tidb_opt_advanced_join_hint = 1")
                .await
                .unwrap();
            assert!(
                router
                    .new_stack()
                    .session()
                    .vars()
                    .enable_advanced_join_hint
            );
            router.query(&mut poc, conflict_sql).await.unwrap();
            let warns_on = router
                .new_stack()
                .session()
                .vars()
                .stmt_ctx()
                .get_warnings();
            assert_eq!(warns_on.len(), 1, "mode={mode:?} warns_on={warns_on:?}");
            assert_eq!(
                String::from_utf8_lossy(&tidb_base::terror::to_sql_error(&warns_on[0].err).message),
                "Join hints conflict after join reorder phase, you can only specify one type of join"
            );

            router
                .query(&mut poc, "SET @@tidb_opt_advanced_join_hint = DEFAULT")
                .await
                .unwrap();
            assert!(
                router
                    .new_stack()
                    .session()
                    .vars()
                    .enable_advanced_join_hint
            );
            assert_eq!(router.session_condition(&poc), None);
        }
    }

    /// D01.10 SP2 (§5.2): pure SQL `SET` for the 4 concurrency / parallel-hashagg-spill sysvars
    /// (`tidb_executor_concurrency`, `tidb_hashagg_partial_concurrency`,
    /// `tidb_hashagg_final_concurrency`, `tidb_enable_parallel_hashagg_spill`) syncs cleanly into
    /// `NewSession` under both `--new-stack=strict` and `--new-stack=fallback` without 1235
    /// fallback or divergence.
    #[tokio::test]
    async fn router_strict_and_fallback_sync_hashagg_concurrency_and_spill_sysvars() {
        use router::newstack::{ClusterGlobals, NewSession, compiled_defaults_cache};
        use router::{BoxFut, NewStackMode, PocEngine, PocValues, Router};

        for var in [
            "tidb_executor_concurrency",
            "tidb_hashagg_partial_concurrency",
            "tidb_hashagg_final_concurrency",
            "tidb_enable_parallel_hashagg_spill",
        ] {
            assert!(IGNORED_SYSVARS.contains(&var), "IGNORED_SYSVARS: {var}");
            assert!(
                router::sync::SYNCED_SYSVARS.contains(&var),
                "SYNCED_SYSVARS: {var}"
            );
        }

        struct RealSetPoc {
            vars: Box<tidb_sessionctx::variable::session::SessionVars>,
            set_applied: usize,
            new_in_txn: bool,
        }
        impl RealSetPoc {
            fn new() -> Self {
                Self {
                    vars: build_default_vars(ClusterGlobals::compiled_defaults(), &[]).unwrap(),
                    set_applied: 0,
                    new_in_txn: false,
                }
            }
        }
        impl PocEngine for RealSetPoc {
            fn admissible_schema_version(&self) -> Option<i64> {
                None
            }
            fn in_txn(&self) -> bool {
                false
            }
            fn values(&self) -> PocValues {
                PocValues {
                    current_db: Some("test".to_owned()),
                    collation_database: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                }
            }
            fn set_applied(&self) -> usize {
                self.set_applied
            }
            fn begin_command(&mut self) {}
            fn start_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {}
            fn run<'a>(
                &'a mut self,
                lowered: &'a Lowered,
            ) -> BoxFut<'a, Result<Response, SqlError>> {
                let res = match &lowered.stmt {
                    Statement::Set(assignments) => {
                        let (applied, r) =
                            run_set_in_txn(&mut self.vars, self.new_in_txn, assignments, |_| {});
                        self.set_applied = applied;
                        r.map(|()| ok())
                    }
                    _ => Err(SqlError::new(1105, "unexpected PoC statement in test")),
                };
                Box::pin(async move { res })
            }
            fn prepare(
                &mut self,
                _: u32,
                _: Lowered,
            ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "prepare")) })
            }
            fn execute(&mut self, _: u32, _: Vec<Param>) -> BoxFut<'_, Result<Response, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "execute")) })
            }
            fn close(&mut self, _: u32) {}
            fn set_prev_stmt(&mut self, _: &router::LastStmtInfo) {}
            fn set_new_in_txn(&mut self, in_txn: bool) {
                self.new_in_txn = in_txn;
            }
        }

        let cell = |resp: Response| -> String {
            match resp {
                Response::Encoded(enc) => {
                    assert_eq!(enc.rows.len(), 1);
                    let len = enc.rows[0][0] as usize;
                    String::from_utf8_lossy(&enc.rows[0][1..1 + len]).into_owned()
                }
                Response::ResultSet(rs) => {
                    assert_eq!(rs.rows.len(), 1);
                    match &rs.rows[0][0] {
                        Value::Int(v) => v.to_string(),
                        Value::UInt(v) => v.to_string(),
                        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                        other => panic!("unexpected cell: {other:?}"),
                    }
                }
                other => panic!("expected Encoded or ResultSet, got {other:?}"),
            }
        };

        for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
            let mut ns = NewSession::new_with_empty_store(compiled_defaults_cache());
            ns.session_mut().vars_mut().current_db = "test".to_owned();
            let mut poc = RealSetPoc::new();
            let mut router = Router::new(mode, Box::new(ns), &poc.values());

            router
                .query(&mut poc, "SET @@tidb_executor_concurrency = 2")
                .await
                .unwrap();
            assert_eq!(
                router.new_stack().session().vars().executor_concurrency,
                2,
                "mode={mode:?}"
            );
            assert_eq!(
                cell(
                    router
                        .query(&mut poc, "SELECT @@tidb_executor_concurrency")
                        .await
                        .unwrap()
                ),
                "2"
            );

            router
                .query(&mut poc, "SET @@tidb_hashagg_partial_concurrency = 1")
                .await
                .unwrap();
            router
                .query(&mut poc, "SET @@tidb_hashagg_final_concurrency = 1")
                .await
                .unwrap();
            assert_eq!(
                router
                    .new_stack()
                    .session()
                    .vars()
                    .hash_agg_partial_concurrency(),
                1
            );
            assert_eq!(
                router
                    .new_stack()
                    .session()
                    .vars()
                    .hash_agg_final_concurrency(),
                1
            );
            assert_eq!(
                cell(
                    router
                        .query(&mut poc, "SELECT @@tidb_hashagg_partial_concurrency")
                        .await
                        .unwrap()
                ),
                "1"
            );
            assert_eq!(
                cell(
                    router
                        .query(&mut poc, "SELECT @@tidb_hashagg_final_concurrency")
                        .await
                        .unwrap()
                ),
                "1"
            );

            router
                .query(&mut poc, "SET @@tidb_enable_parallel_hashagg_spill = OFF")
                .await
                .unwrap();
            assert!(
                !router
                    .new_stack()
                    .session()
                    .vars()
                    .enable_parallel_hashagg_spill
            );
            assert_eq!(
                cell(
                    router
                        .query(&mut poc, "SELECT @@tidb_enable_parallel_hashagg_spill")
                        .await
                        .unwrap()
                ),
                "0"
            );

            router
                .query(&mut poc, "SET @@tidb_enable_parallel_hashagg_spill = ON")
                .await
                .unwrap();
            assert!(
                router
                    .new_stack()
                    .session()
                    .vars()
                    .enable_parallel_hashagg_spill
            );
            assert_eq!(
                cell(
                    router
                        .query(&mut poc, "SELECT @@tidb_enable_parallel_hashagg_spill")
                        .await
                        .unwrap()
                ),
                "1"
            );

            // Reset to DEFAULT and verify GLOBAL stays fenced with 1235 without diverging.
            router
                .query(&mut poc, "SET @@tidb_hashagg_partial_concurrency = DEFAULT")
                .await
                .unwrap();
            router
                .query(&mut poc, "SET @@tidb_hashagg_final_concurrency = DEFAULT")
                .await
                .unwrap();
            assert_eq!(
                router
                    .query(&mut poc, "SET GLOBAL tidb_executor_concurrency = 2")
                    .await
                    .unwrap_err()
                    .code,
                1235
            );
            assert_eq!(router.session_condition(&poc), None);
        }
    }

    /// Regression test for #1030 (`planner/core/plan_cache:918` and
    /// `planner/core/tests/prepare/prepare:22,32`):
    /// - `SET @@session.tidb_enable_plan_cache_for_param_limit = OFF` must be accepted and synced
    ///   into `NewSession` so `PREPARE stmt FROM 'SELECT * FROM t LIMIT ?'` records Go's
    ///   `Warning 1105: skip prepared plan-cache: query has 'limit ?' is un-cacheable`.
    /// - `SET @@tidb_ignore_prepared_cache_close_stmt = 0 / 1 / DEFAULT` must be accepted and
    ///   synced per A3 / R14 (session-cache sysvars accepted as no-ops on the instance cache).
    #[tokio::test]
    async fn plan_cache_param_limit_and_ignore_close_stmt_sysvars_sync() {
        use router::newstack::{ClusterGlobals, NewSession, compiled_defaults_cache};
        use router::{BoxFut, NewStackMode, PocEngine, PocValues, Router};

        struct RealSetPoc {
            vars: Box<tidb_sessionctx::variable::session::SessionVars>,
            set_applied: usize,
            new_in_txn: bool,
        }
        impl RealSetPoc {
            fn new() -> Self {
                Self {
                    vars: build_default_vars(ClusterGlobals::compiled_defaults(), &[]).unwrap(),
                    set_applied: 0,
                    new_in_txn: false,
                }
            }
        }
        impl PocEngine for RealSetPoc {
            fn admissible_schema_version(&self) -> Option<i64> {
                None
            }
            fn in_txn(&self) -> bool {
                false
            }
            fn values(&self) -> PocValues {
                PocValues {
                    current_db: Some("test".to_owned()),
                    collation_database: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                }
            }
            fn set_applied(&self) -> usize {
                self.set_applied
            }
            fn begin_command(&mut self) {}
            fn start_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {}
            fn run<'a>(
                &'a mut self,
                lowered: &'a Lowered,
            ) -> BoxFut<'a, Result<Response, SqlError>> {
                let res = match &lowered.stmt {
                    Statement::Set(assignments) => {
                        let (applied, r) =
                            run_set_in_txn(&mut self.vars, self.new_in_txn, assignments, |_| {});
                        self.set_applied = applied;
                        r.map(|()| ok())
                    }
                    _ => Err(SqlError::new(1105, "unexpected PoC statement in test")),
                };
                Box::pin(async move { res })
            }
            fn prepare(
                &mut self,
                _: u32,
                _: Lowered,
            ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "prepare")) })
            }
            fn execute(&mut self, _: u32, _: Vec<Param>) -> BoxFut<'_, Result<Response, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "execute")) })
            }
            fn close(&mut self, _: u32) {}
            fn set_prev_stmt(&mut self, _: &router::LastStmtInfo) {}
            fn set_new_in_txn(&mut self, in_txn: bool) {
                self.new_in_txn = in_txn;
            }
        }

        let cell = |resp: Response| -> String {
            match resp {
                Response::Encoded(enc) => {
                    assert_eq!(enc.rows.len(), 1);
                    let len = enc.rows[0][0] as usize;
                    String::from_utf8_lossy(&enc.rows[0][1..1 + len]).into_owned()
                }
                Response::ResultSet(rs) => {
                    assert_eq!(rs.rows.len(), 1);
                    match &rs.rows[0][0] {
                        Value::Int(v) => v.to_string(),
                        Value::UInt(v) => v.to_string(),
                        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                        other => panic!("unexpected cell: {other:?}"),
                    }
                }
                other => panic!("expected Encoded or ResultSet, got {other:?}"),
            }
        };

        for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
            let mut ns = NewSession::new(None, None, None, compiled_defaults_cache());
            let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
            let t = tidb_model::TableInfo {
                id: 1,
                dbid: 1,
                name: tidb_parser::model::CIStr::new("t"),
                columns: Some(vec![Arc::new(tidb_model::ColumnInfo {
                    id: 1,
                    name: tidb_parser::model::CIStr::new("a"),
                    offset: 0,
                    field_type: tidb_parser::types::FieldType::new(tidb_base::mysql::TypeLong),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                })]),
                state: tidb_model::StatePublic,
                ..Default::default()
            };
            let mut db = tidb_model::DBInfo {
                id: 1,
                name: tidb_parser::model::CIStr::new("test"),
                state: tidb_model::StatePublic,
                ..Default::default()
            };
            db.deprecated.tables = Some(vec![Arc::new(t)]);
            b.init_with_db_infos(vec![db], vec![], vec![], 1)
                .await
                .unwrap();
            ns.session_mut()
                .set_domain_info_schema(Arc::new(b.build(1).await));
            ns.session_mut().vars_mut().current_db = "test".to_owned();
            ns.session_mut()
                .vars_mut()
                .set_system_var("tidb_enable_prepared_plan_cache", "ON")
                .unwrap();
            ns.session_mut()
                .vars_mut()
                .set_system_var("tidb_enable_plan_cache_for_param_limit", "ON")
                .unwrap();

            let mut poc = RealSetPoc::new();
            let mut router = Router::new(mode, Box::new(ns), &poc.values());

            // 1. Disable `tidb_enable_plan_cache_for_param_limit`, then PREPARE `LIMIT ?`:
            //    must emit Go's warning 1105 (`query has 'limit ?' is un-cacheable`).
            router
                .query(
                    &mut poc,
                    "SET @@session.tidb_enable_plan_cache_for_param_limit = OFF",
                )
                .await
                .unwrap();
            assert!(
                !router
                    .new_stack()
                    .session()
                    .vars()
                    .enable_plan_cache_for_param_limit
            );
            assert_eq!(
                cell(
                    router
                        .query(
                            &mut poc,
                            "SELECT @@session.tidb_enable_plan_cache_for_param_limit"
                        )
                        .await
                        .unwrap()
                ),
                "0"
            );
            router
                .query(&mut poc, "PREPARE stmt FROM 'SELECT * FROM t LIMIT ?'")
                .await
                .unwrap();
            let warns = router
                .new_stack()
                .session()
                .vars()
                .stmt_ctx()
                .get_warnings();
            assert_eq!(warns.len(), 1, "mode={mode:?} warns={warns:?}");
            let warn_sql = tidb_base::terror::to_sql_error(&warns[0].err);
            assert_eq!(warn_sql.code, 1105);
            assert_eq!(
                String::from_utf8_lossy(&warn_sql.message),
                "skip prepared plan-cache: query has 'limit ?' is un-cacheable"
            );
            router
                .query(&mut poc, "DEALLOCATE PREPARE stmt")
                .await
                .unwrap();

            // Re-enabling suppresses the PREPARE-time warning.
            router
                .query(
                    &mut poc,
                    "SET @@session.tidb_enable_plan_cache_for_param_limit = ON",
                )
                .await
                .unwrap();
            assert!(
                router
                    .new_stack()
                    .session()
                    .vars()
                    .enable_plan_cache_for_param_limit
            );
            router
                .query(&mut poc, "PREPARE stmt FROM 'SELECT * FROM t LIMIT ?'")
                .await
                .unwrap();
            assert!(
                router
                    .new_stack()
                    .session()
                    .vars()
                    .stmt_ctx()
                    .get_warnings()
                    .is_empty()
            );
            router
                .query(&mut poc, "DEALLOCATE PREPARE stmt")
                .await
                .unwrap();
            assert_eq!(
                router
                    .query(
                        &mut poc,
                        "SET @@session.tidb_enable_plan_cache_for_param_limit = 'invalid'"
                    )
                    .await
                    .unwrap_err()
                    .code,
                1231
            );
            assert_eq!(
                router
                    .query(
                        &mut poc,
                        "SET @@global.tidb_enable_plan_cache_for_param_limit = OFF"
                    )
                    .await
                    .unwrap_err()
                    .code,
                1235
            );

            // 2. `tidb_ignore_prepared_cache_close_stmt` accepts session SET 0 / 1 / DEFAULT.
            router
                .query(&mut poc, "SET @@tidb_ignore_prepared_cache_close_stmt = 0")
                .await
                .unwrap();
            assert!(
                !router
                    .new_stack()
                    .session()
                    .vars()
                    .ignore_prepared_cache_close_stmt
            );
            router
                .query(&mut poc, "SET tidb_ignore_prepared_cache_close_stmt = 1")
                .await
                .unwrap();
            assert!(
                router
                    .new_stack()
                    .session()
                    .vars()
                    .ignore_prepared_cache_close_stmt
            );
            assert_eq!(
                cell(
                    router
                        .query(&mut poc, "SELECT @@tidb_ignore_prepared_cache_close_stmt")
                        .await
                        .unwrap()
                ),
                "1"
            );
            router
                .query(
                    &mut poc,
                    "SET tidb_ignore_prepared_cache_close_stmt = DEFAULT",
                )
                .await
                .unwrap();
            assert!(
                !router
                    .new_stack()
                    .session()
                    .vars()
                    .ignore_prepared_cache_close_stmt
            );
            assert_eq!(
                router
                    .query(
                        &mut poc,
                        "SET tidb_ignore_prepared_cache_close_stmt = 'invalid'"
                    )
                    .await
                    .unwrap_err()
                    .code,
                1231
            );
            assert_eq!(router.session_condition(&poc), None);
        }
    }

    /// Through the router (strict and fallback), as the ab templates `table/multi_statement_mode`
    /// and `table/rand_session` send them: the prototype validates and accepts `SET
    /// tidb_multi_statement_mode` / `SET rand_seed1` / `SET rand_seed2`, the sync writes them into
    /// the new session, and the new stack's `RAND()` draws from the reseeded generator
    /// (`builtinRandSig.evalReal` reads `SessionVars.Rng`). The read-back of the seeds is Go's
    /// `GetSession`, `0`.
    #[tokio::test]
    async fn router_syncs_multi_statement_mode_and_rand_seeds() {
        use router::newstack::{ClusterGlobals, NewSession, compiled_defaults_cache};
        use router::{BoxFut, NewStackMode, PocEngine, PocValues, Router};

        struct RealSetPoc {
            vars: Box<tidb_sessionctx::variable::session::SessionVars>,
            set_applied: usize,
            new_in_txn: bool,
        }
        impl PocEngine for RealSetPoc {
            fn admissible_schema_version(&self) -> Option<i64> {
                None
            }
            fn in_txn(&self) -> bool {
                false
            }
            fn values(&self) -> PocValues {
                PocValues {
                    current_db: None,
                    collation_database: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                }
            }
            fn set_session_values_from_new(&mut self, changed: &[(String, String)]) -> Vec<String> {
                // As `PocState`: the new session's (validated) values, written back.
                changed
                    .iter()
                    .filter(|(n, v)| self.vars.set_system_var_without_validation(n, v).is_err())
                    .map(|(n, _)| n.clone())
                    .collect()
            }
            fn set_applied(&self) -> usize {
                self.set_applied
            }
            fn begin_command(&mut self) {}
            fn start_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {}
            fn run<'a>(
                &'a mut self,
                lowered: &'a Lowered,
            ) -> BoxFut<'a, Result<Response, SqlError>> {
                let res = match &lowered.stmt {
                    Statement::Set(assignments) => {
                        let (applied, r) =
                            run_set_in_txn(&mut self.vars, self.new_in_txn, assignments, |_| {});
                        self.set_applied = applied;
                        r.map(|()| ok())
                    }
                    _ => Err(SqlError::new(1105, "unexpected PoC statement in test")),
                };
                Box::pin(async move { res })
            }
            fn prepare(
                &mut self,
                _: u32,
                _: Lowered,
            ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "prepare")) })
            }
            fn execute(&mut self, _: u32, _: Vec<Param>) -> BoxFut<'_, Result<Response, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "execute")) })
            }
            fn close(&mut self, _: u32) {}
            fn set_prev_stmt(&mut self, _: &router::LastStmtInfo) {}
            fn set_new_in_txn(&mut self, in_txn: bool) {
                self.new_in_txn = in_txn;
            }
        }

        use tidb_mysql_protocol::ColumnType;

        /// The text cells of the one row of a text-protocol result, after checking the result
        /// columns' names and types against `want_cols`. The types are Go's: `RAND()` is a
        /// `DOUBLE`, and `@@name` of an enum or integer variable is a `VAR_STRING`
        /// (`SysVar.GetNativeValType`, `variable.go:545-561`, gives `LONGLONG` only to unsigned
        /// and boolean variables).
        fn cells(resp: Response, want_cols: &[(&str, ColumnType)]) -> Vec<String> {
            match resp {
                Response::Encoded(enc) => {
                    let cols: Vec<(&str, ColumnType)> = enc
                        .columns
                        .iter()
                        .map(|c| (c.name.as_str(), c.column_type))
                        .collect();
                    assert_eq!(cols, want_cols);
                    assert_eq!(enc.rows.len(), 1);
                    let mut row: &[u8] = &enc.rows[0];
                    let mut out = Vec::new();
                    while let Some((&len, rest)) = row.split_first() {
                        // Short values only: a one-byte length-encoded length.
                        assert!(len < 0xfb, "unexpected length byte {len}");
                        let (cell, rest) = rest.split_at(usize::from(len));
                        out.push(String::from_utf8_lossy(cell).into_owned());
                        row = rest;
                    }
                    out
                }
                other => panic!("expected an encoded row, got {other:?}"),
            }
        }
        /// `seed1 / 0x3FFFFFFF` of each draw of Go's `MysqlRng.Gen` (see `rand_draws` of the
        /// fence tests for how the seeds were worked out).
        fn draws(seed1s: &[u32]) -> Vec<f64> {
            seed1s
                .iter()
                .map(|&s| f64::from(s) / f64::from(0x3FFF_FFFFu32))
                .collect()
        }
        fn floats(cells: &[String]) -> Vec<f64> {
            cells.iter().map(|c| c.parse::<f64>().unwrap()).collect()
        }

        for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
            let mut ns = NewSession::new(None, None, None, compiled_defaults_cache());
            // An (empty) InfoSchema, as the domain gives every new session one.
            let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
            b.init_with_db_infos(vec![], vec![], vec![], 1)
                .await
                .unwrap();
            ns.session_mut()
                .set_domain_info_schema(Arc::new(b.build(1).await));
            let mut poc = RealSetPoc {
                vars: build_default_vars(ClusterGlobals::compiled_defaults(), &[]).unwrap(),
                set_applied: 0,
                new_in_txn: false,
            };
            let mut router = Router::new(mode, Box::new(ns), &poc.values());

            // tidb_multi_statement_mode: SET, then the read-back of the new stack.
            for (set, want, want_int) in [
                ("set tidb_multi_statement_mode = on", "ON", 1),
                ("set tidb_multi_statement_mode = 0", "OFF", 0),
                ("set tidb_multi_statement_mode = '2'", "WARN", 2),
                ("set tidb_multi_statement_mode = true", "ON", 1),
                ("set tidb_multi_statement_mode = default", "OFF", 0),
                ("set tidb_multi_statement_mode = warn", "WARN", 2),
            ] {
                router.query(&mut poc, set).await.unwrap();
                assert_eq!(
                    router.new_stack().session().vars().multi_statement_mode,
                    want_int,
                    "{mode:?} {set}"
                );
                assert_eq!(poc.vars.multi_statement_mode, want_int, "{mode:?} {set}");
                let got = router
                    .query(&mut poc, "select @@tidb_multi_statement_mode")
                    .await
                    .unwrap();
                assert_eq!(
                    cells(
                        got,
                        &[("@@tidb_multi_statement_mode", ColumnType::VarString)]
                    ),
                    [want],
                    "{mode:?} {set}"
                );
            }
            for set in [
                "set tidb_multi_statement_mode = 'TRUE'",
                "set tidb_multi_statement_mode = 3",
            ] {
                let e = router.query(&mut poc, set).await.unwrap_err();
                assert_eq!(e.code, 1231, "{mode:?} {set}");
                assert_eq!(
                    router.new_stack().session().vars().multi_statement_mode,
                    2,
                    "{mode:?} {set}"
                );
            }

            // rand_seed1 / rand_seed2, then RAND() on the new stack.
            for set in ["set rand_seed1 = 10000000", "set rand_seed2 = 1000000"] {
                router.query(&mut poc, set).await.unwrap();
            }
            let row = cells(
                router
                    .query(
                        &mut poc,
                        "select rand(), rand(), rand(), @@rand_seed1, @@rand_seed2",
                    )
                    .await
                    .unwrap(),
                &[
                    ("rand()", ColumnType::Double),
                    ("rand()", ColumnType::Double),
                    ("rand()", ColumnType::Double),
                    ("@@rand_seed1", ColumnType::VarString),
                    ("@@rand_seed2", ColumnType::VarString),
                ],
            );
            assert_eq!(
                floats(&row[..3]),
                draws(&[31_000_000, 125_000_033, 532_000_198]),
                "{mode:?}"
            );
            assert_eq!(row[3..], ["0", "0"], "{mode:?}");
            for (sets, want) in [
                (
                    &["set rand_seed1 = -1", "set rand_seed2 = 2147483648"][..],
                    1,
                ),
                (
                    &[
                        "set rand_seed1 = 7",
                        "set rand_seed2 = 11",
                        "set rand_seed1 = 19",
                    ][..],
                    68,
                ),
                (
                    &["set rand_seed1 = default", "set rand_seed2 = default"][..],
                    0,
                ),
            ] {
                for set in sets {
                    router.query(&mut poc, set).await.unwrap();
                }
                let row = cells(
                    router
                        .query(&mut poc, "select rand(), @@rand_seed1, @@rand_seed2")
                        .await
                        .unwrap(),
                    &[
                        ("rand()", ColumnType::Double),
                        ("@@rand_seed1", ColumnType::VarString),
                        ("@@rand_seed2", ColumnType::VarString),
                    ],
                );
                assert_eq!(floats(&row[..1]), draws(&[want]), "{mode:?} {sets:?}");
                assert_eq!(row[1..], ["0", "0"], "{mode:?} {sets:?}");
            }
            assert_eq!(
                router
                    .query(&mut poc, "set rand_seed1 = 'abc'")
                    .await
                    .unwrap_err()
                    .code,
                1232
            );
            assert_eq!(router.session_condition(&poc), None, "{mode:?}");
        }
    }

    /// Regression test for #890: `SET GLOBAL` on writable `ScopeInstance` variables with ported
    /// in-process setters (including `tidb_slow_log_threshold`) succeeds through `run_set_in_txn`
    /// and reads back via `SELECT @@GLOBAL.<var>` on the new stack in both `Strict` and `Fallback`
    /// modes, legacy non-`GLOBAL` `SET tidb_slow_log_threshold = 0` emits warning `1105` without
    /// marking the router session diverged, while `tidb_service_scope`, `ScopeGlobal` variables,
    /// and read-only `ScopeInstance` variables keep their exact refusal codes.
    #[test]
    fn scope_instance_set_global_and_legacy_instance_scope() {
        use std::sync::atomic::Ordering::SeqCst;

        use router::newstack::{ClusterGlobals, NewSession, compiled_defaults_cache};
        use router::{BoxFut, NewStackMode, PocEngine, PocValues, Router};
        use tidb_metrics::StmtType;
        use tidb_mysql_protocol::{Param, PreparedInfo, Response, SqlError, Value};
        use tidb_sql::{Lowered, Statement};

        struct RestoreGlobals {
            cfg: tidb_base::config::Config,
            log_max_days: i32,
            general_log: bool,
            force_priority: i32,
            exp_query: u64,
            exp_txn: u64,
        }
        impl Drop for RestoreGlobals {
            fn drop(&mut self) {
                tidb_base::config::store_global_config(Arc::new(self.cfg.clone()));
                tidb_sessionctx::variable::tidb_vars::GlobalLogMaxDays
                    .store(self.log_max_days, SeqCst);
                tidb_sessionctx::variable::tidb_vars::ProcessGeneralLog
                    .store(self.general_log, SeqCst);
                tidb_sessionctx::variable::tidb_vars::ForcePriority
                    .store(self.force_priority, SeqCst);
                tidb_sessionctx::variable::tidb_vars::ExpensiveQueryTimeThreshold
                    .store(self.exp_query, SeqCst);
                tidb_sessionctx::variable::tidb_vars::ExpensiveTxnTimeThreshold
                    .store(self.exp_txn, SeqCst);
            }
        }
        let _lock = GLOBAL_INSTANCE_VAR_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore = RestoreGlobals {
            cfg: (**tidb_base::config::get_global_config()).clone(),
            log_max_days: tidb_sessionctx::variable::tidb_vars::GlobalLogMaxDays.load(SeqCst),
            general_log: tidb_sessionctx::variable::tidb_vars::ProcessGeneralLog.load(SeqCst),
            force_priority: tidb_sessionctx::variable::tidb_vars::ForcePriority.load(SeqCst),
            exp_query: tidb_sessionctx::variable::tidb_vars::ExpensiveQueryTimeThreshold
                .load(SeqCst),
            exp_txn: tidb_sessionctx::variable::tidb_vars::ExpensiveTxnTimeThreshold.load(SeqCst),
        };

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            struct RealSetPoc {
                vars: Box<tidb_sessionctx::variable::session::SessionVars>,
                set_applied: usize,
                new_in_txn: bool,
                last_warnings: Vec<tidb_base::contextutil::SQLWarn>,
            }
            impl RealSetPoc {
                fn new() -> Self {
                    Self {
                        vars: build_default_vars(ClusterGlobals::compiled_defaults(), &[]).unwrap(),
                        set_applied: 0,
                        new_in_txn: false,
                        last_warnings: Vec::new(),
                    }
                }
            }
            impl PocEngine for RealSetPoc {
                fn admissible_schema_version(&self) -> Option<i64> {
                    None
                }
                fn in_txn(&self) -> bool {
                    false
                }
                fn values(&self) -> PocValues {
                    PocValues {
                        current_db: Some("test".to_owned()),
                        collation_database: None,
                        charset: "utf8mb4".to_owned(),
                        collation: "utf8mb4_bin".to_owned(),
                        results_charset: Some("utf8mb4".to_owned()),
                    }
                }
                fn set_applied(&self) -> usize {
                    self.set_applied
                }
                fn begin_command(&mut self) {}
                fn start_statement(&mut self, _: StmtType, _: Duration) {}
                fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
                fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {
                }
                fn run<'a>(
                    &'a mut self,
                    lowered: &'a Lowered,
                ) -> BoxFut<'a, Result<Response, SqlError>> {
                    let res = match &lowered.stmt {
                        Statement::Set(assignments) => {
                            self.last_warnings.clear();
                            let mut warns = Vec::new();
                            let (applied, r) =
                                run_set_in_txn(&mut self.vars, self.new_in_txn, assignments, |c| {
                                    warns.extend(c.warnings);
                                });
                            self.set_applied = applied;
                            self.last_warnings = warns;
                            r.map(|()| ok())
                        }
                        _ => Err(SqlError::new(1105, "unexpected PoC statement in test")),
                    };
                    Box::pin(async move { res })
                }
                fn prepare(
                    &mut self,
                    _: u32,
                    _: Lowered,
                ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
                    Box::pin(async { Err(SqlError::new(1105, "prepare")) })
                }
                fn execute(
                    &mut self,
                    _: u32,
                    _: Vec<Param>,
                ) -> BoxFut<'_, Result<Response, SqlError>> {
                    Box::pin(async { Err(SqlError::new(1105, "execute")) })
                }
                fn close(&mut self, _: u32) {}
                fn set_prev_stmt(&mut self, _: &router::LastStmtInfo) {}
                fn set_new_in_txn(&mut self, in_txn: bool) {
                    self.new_in_txn = in_txn;
                }
            }

            let cell = |resp: Response| -> String {
                match resp {
                    Response::Encoded(enc) => {
                        assert_eq!(enc.rows.len(), 1);
                        let len = enc.rows[0][0] as usize;
                        String::from_utf8_lossy(&enc.rows[0][1..1 + len]).into_owned()
                    }
                    Response::ResultSet(rs) => {
                        assert_eq!(rs.rows.len(), 1);
                        match &rs.rows[0][0] {
                            Value::Int(v) => v.to_string(),
                            Value::UInt(v) => v.to_string(),
                            Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                            other => panic!("unexpected cell: {other:?}"),
                        }
                    }
                    other => panic!("expected Encoded or ResultSet, got {other:?}"),
                }
            };

            // 1. Primary #890 reproduction across Strict and Fallback:
            //    SET GLOBAL tidb_slow_log_threshold = 0 -> read back 0 -> DEFAULT restores 300;
            //    legacy non-GLOBAL `SET tidb_slow_log_threshold = 0` emits warning 1105 and does not
            //    poison the router's `diverged` set.
            for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
                let ns = NewSession::new_with_empty_store(compiled_defaults_cache());
                let mut poc = RealSetPoc::new();
                let mut router = Router::new(mode, Box::new(ns), &poc.values());

                router
                    .query(&mut poc, "SET GLOBAL tidb_slow_log_threshold = 0")
                    .await
                    .unwrap_or_else(|e| {
                        panic!("{mode:?}: SET GLOBAL tidb_slow_log_threshold = 0 failed: {e:?}")
                    });
                assert_eq!(
                    cell(
                        router
                            .query(&mut poc, "SELECT @@GLOBAL.tidb_slow_log_threshold")
                            .await
                            .unwrap()
                    ),
                    "0",
                    "{mode:?}: read back 0"
                );
                assert_eq!(router.session_condition(&poc), None, "{mode:?}");

                router
                    .query(&mut poc, "SET GLOBAL tidb_slow_log_threshold = DEFAULT")
                    .await
                    .unwrap();
                assert_eq!(
                    cell(
                        router
                            .query(&mut poc, "SELECT @@GLOBAL.tidb_slow_log_threshold")
                            .await
                            .unwrap()
                    ),
                    "300",
                    "{mode:?}: read back DEFAULT"
                );

                // Legacy instance scope (without GLOBAL): succeeds on the new stack with
                // ErrInstanceScope warning (8142) and must not mark the router session diverged.
                router
                    .query(&mut poc, "SET tidb_slow_log_threshold = 0")
                    .await
                    .unwrap();
                assert_eq!(
                    router.last_stmt().warning_count,
                    1,
                    "{mode:?}: expected ErrInstanceScope warning"
                );
                assert_eq!(
                    cell(
                        router
                            .query(&mut poc, "SELECT @@GLOBAL.tidb_slow_log_threshold")
                            .await
                            .unwrap()
                    ),
                    "0",
                    "{mode:?}: legacy read back 0"
                );
                assert_eq!(
                    router.session_condition(&poc),
                    None,
                    "{mode:?}: legacy ScopeInstance SET must not mark router session diverged"
                );

                router
                    .query(&mut poc, "SET GLOBAL tidb_slow_log_threshold = DEFAULT")
                    .await
                    .unwrap();
            }

            // 2. All 11 writable ScopeInstance variables with ported in-process setters and live
            //    runtime consumers round-trip under `--new-stack=strict`.
            let ns = NewSession::new_with_empty_store(compiled_defaults_cache());
            let mut poc = RealSetPoc::new();
            let mut router = Router::new(NewStackMode::Strict, Box::new(ns), &poc.values());
            let roundtrip_cases = [
                ("tidb_log_file_max_days", "7", "7"),
                ("tidb_general_log", "ON", "1"),
                ("tidb_slow_log_threshold", "123", "123"),
                ("tidb_record_plan_in_slow_log", "ON", "1"),
                ("tidb_enable_slow_log", "OFF", "0"),
                ("tidb_check_mb4_value_in_utf8", "OFF", "0"),
                ("tidb_force_priority", "'HIGH_PRIORITY'", "HIGH_PRIORITY"),
                ("tidb_expensive_query_time_threshold", "45", "45"),
                ("tidb_expensive_txn_time_threshold", "450", "450"),
                ("tidb_enable_collect_execution_info", "OFF", "0"),
                ("max_connections", "250", "250"),
            ];
            for (var, set_expr, want_readback) in roundtrip_cases {
                let set_sql = format!("SET GLOBAL {var} = {set_expr}");
                router
                    .query(&mut poc, &set_sql)
                    .await
                    .unwrap_or_else(|e| panic!("{set_sql} failed: {e:?}"));
                let sel_sql = format!("SELECT @@GLOBAL.{var}");
                let got = cell(router.query(&mut poc, &sel_sql).await.unwrap());
                assert_eq!(got, want_readback, "{set_sql} -> {sel_sql}");
                router
                    .query(&mut poc, &format!("SET GLOBAL {var} = DEFAULT"))
                    .await
                    .unwrap_or_else(|e| panic!("SET GLOBAL {var} = DEFAULT failed: {e:?}"));
            }

            // 3. The 6 writable ScopeInstance variables without safe live in-process semantics stay
            //    at 1235 (cluster write, fenced N11 D11, or unported subsystem).
            for (var, set_expr) in [
                ("tidb_service_scope", "'background'"),
                ("tidb_rc_read_check_ts", "ON"),
                ("tidb_pprof_sql_cpu", "1"),
                ("ddl_slow_threshold", "500"),
                ("tidb_enable_ddl", "OFF"),
                ("tidb_enable_stats_owner", "OFF"),
            ] {
                let sql = format!("SET GLOBAL {var} = {set_expr}");
                let err = router.query(&mut poc, &sql).await.unwrap_err();
                assert_eq!(err.code, 1235, "{sql} must stay 1235: {err:?}");
                assert_eq!(
                    err.message,
                    format!(
                        "This version of TiDB doesn't yet support 'SET GLOBAL {var} on tidb-rs'"
                    ),
                    "{sql}"
                );
            }

            // 4. Read-only ScopeInstance variables still return Go's 1238 (not 1235).
            for ro_var in [
                "tidb_config",
                "plugin_load",
                "plugin_dir",
                "tidb_stmt_summary_filename",
            ] {
                let err = router
                    .query(&mut poc, &format!("SET GLOBAL {ro_var} = 'x'"))
                    .await
                    .unwrap_err();
                assert_eq!(err.code, 1238, "{ro_var} must return 1238: {err:?}");
            }

            // 5. Regular ScopeGlobal / ScopeGlobal|ScopeSession variables still return 1235.
            let err = router
                .query(&mut poc, "SET GLOBAL max_execution_time = 100")
                .await
                .unwrap_err();
            assert_eq!(err.code, 1235, "ScopeGlobal var must stay 1235: {err:?}");
        });
    }

    /// Regression test for #1110 review (#890): starting `tidb_server::server::Server` with a
    /// non-zero `[instance] max_connections` (e.g. `100`) and then running `SET GLOBAL
    /// max_connections = 2` (or `0` / `4`) through the SQL `SET GLOBAL` path must enforce the new
    /// limit immediately in `Server::check_connection_count`.
    #[test]
    fn set_global_max_connections_overrides_nonzero_startup_config() {
        use std::sync::atomic::AtomicBool;

        use router::newstack::{ClusterGlobals, NewSession, compiled_defaults_cache};
        use router::{BoxFut, NewStackMode, PocEngine, PocValues, Router};
        use tidb_base::tls::TlsConnectionState;
        use tidb_metrics::StmtType;
        use tidb_mysql_protocol::{Param, PreparedInfo, Response, SqlError, Value};
        use tidb_server::driver::{IDriver, QueryCtx};
        use tidb_server::server::Server;
        use tidb_server::session_mgr::ServerSessionManager;
        use tidb_sql::{Lowered, Statement};

        struct StubDriver;
        #[async_trait::async_trait]
        impl IDriver for StubDriver {
            async fn open_ctx(
                &self,
                _: u64,
                _: u32,
                _: u8,
                _: &str,
                _: Option<Arc<TlsConnectionState>>,
            ) -> Result<Box<dyn QueryCtx>, tidb_base::Error> {
                unreachable!()
            }
        }

        struct RestoreGlobalCfg(tidb_base::config::Config);
        impl Drop for RestoreGlobalCfg {
            fn drop(&mut self) {
                tidb_base::config::store_global_config(Arc::new(self.0.clone()));
            }
        }

        let _lock = GLOBAL_INSTANCE_VAR_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore = RestoreGlobalCfg((**tidb_base::config::get_global_config()).clone());

        // Simulate startup with `[instance] max_connections = 100` (exact poc/server/src/main.rs path).
        tidb_base::config::update_global_config(|c| c.instance.max_connections = 100);
        let startup_cfg = (**tidb_base::config::get_global_config()).clone();
        let prod_srv = Server::new_with_config_and_sysvar_ready(
            startup_cfg.clone(),
            Arc::new(StubDriver),
            ServerSessionManager::new_standalone(),
            None,
            Arc::new(AtomicBool::new(true)),
        )
        .unwrap();
        let new_srv = Server::new_server(
            startup_cfg,
            Arc::new(StubDriver),
            ServerSessionManager::new_standalone(),
            None,
        )
        .unwrap();

        struct SetOnlyPoc {
            vars: Box<tidb_sessionctx::variable::session::SessionVars>,
            set_applied: usize,
        }
        impl PocEngine for SetOnlyPoc {
            fn admissible_schema_version(&self) -> Option<i64> {
                None
            }
            fn in_txn(&self) -> bool {
                false
            }
            fn values(&self) -> PocValues {
                PocValues {
                    current_db: Some("test".to_owned()),
                    collation_database: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                }
            }
            fn set_applied(&self) -> usize {
                self.set_applied
            }
            fn begin_command(&mut self) {}
            fn start_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
            fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {}
            fn run<'a>(&'a mut self, l: &'a Lowered) -> BoxFut<'a, Result<Response, SqlError>> {
                self.set_applied = 0;
                let res = match &l.stmt {
                    Statement::Set(assigns) => {
                        let (applied, r) = run_set_in_txn(&mut self.vars, false, assigns, |_| {});
                        self.set_applied = applied;
                        r.map(|()| ok())
                    }
                    _ => Err(SqlError::new(1105, "unexpected PoC statement in test")),
                };
                Box::pin(async move { res })
            }
            fn prepare(
                &mut self,
                _: u32,
                _: Lowered,
            ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "prepare")) })
            }
            fn execute(&mut self, _: u32, _: Vec<Param>) -> BoxFut<'_, Result<Response, SqlError>> {
                Box::pin(async { Err(SqlError::new(1105, "execute")) })
            }
            fn close(&mut self, _: u32) {}
            fn set_prev_stmt(&mut self, _: &router::LastStmtInfo) {}
            fn set_new_in_txn(&mut self, _: bool) {}
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let ns = NewSession::new_with_empty_store(compiled_defaults_cache());
            let mut poc = SetOnlyPoc {
                vars: build_default_vars(ClusterGlobals::compiled_defaults(), &[]).unwrap(),
                set_applied: 0,
            };
            let mut router = Router::new(NewStackMode::Strict, Box::new(ns), &poc.values());

            let read_global = |resp: Response| -> String {
                match resp {
                    Response::Encoded(enc) => {
                        assert_eq!(enc.rows.len(), 1);
                        let len = enc.rows[0][0] as usize;
                        String::from_utf8_lossy(&enc.rows[0][1..1 + len]).into_owned()
                    }
                    Response::ResultSet(rs) => {
                        assert_eq!(rs.rows.len(), 1);
                        match &rs.rows[0][0] {
                            Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                            Value::Int(i) => i.to_string(),
                            Value::UInt(u) => u.to_string(),
                            other => panic!("unexpected value: {other:?}"),
                        }
                    }
                    other => panic!("expected Encoded/ResultSet, got {other:?}"),
                }
            };

            // Before SET GLOBAL: startup limit 100 is enforced.
            for (label, srv) in [("prod", &prod_srv), ("new_server", &new_srv)] {
                srv.set_extra_connection_count(99);
                assert!(
                    srv.check_connection_count().is_ok(),
                    "{label}: 99 < 100 should be allowed"
                );
                srv.set_extra_connection_count(100);
                let err = srv.check_connection_count().unwrap_err();
                assert_eq!(
                    err.code(),
                    tidb_base::errno::ErrConCount as isize,
                    "{label}: 100 >= 100 should return 1040"
                );
            }

            // Lower limit via SQL `SET GLOBAL max_connections = 2`.
            router
                .query(&mut poc, "SET GLOBAL max_connections = 2")
                .await
                .unwrap();
            assert_eq!(
                read_global(
                    router
                        .query(&mut poc, "SELECT @@GLOBAL.max_connections")
                        .await
                        .unwrap()
                ),
                "2"
            );
            for (label, srv) in [("prod", &prod_srv), ("new_server", &new_srv)] {
                srv.set_extra_connection_count(1);
                assert!(
                    srv.check_connection_count().is_ok(),
                    "{label}: 1 < 2 should be allowed"
                );
                srv.set_extra_connection_count(2);
                let err = srv.check_connection_count().unwrap_err();
                assert_eq!(
                    err.code(),
                    tidb_base::errno::ErrConCount as isize,
                    "{label}: 2 >= 2 must be refused with 1040 after SET GLOBAL max_connections = 2"
                );
            }

            // Clear limit to unlimited via SQL `SET GLOBAL max_connections = 0`.
            router
                .query(&mut poc, "SET GLOBAL max_connections = 0")
                .await
                .unwrap();
            assert_eq!(
                read_global(
                    router
                        .query(&mut poc, "SELECT @@GLOBAL.max_connections")
                        .await
                        .unwrap()
                ),
                "0"
            );
            for (label, srv) in [("prod", &prod_srv), ("new_server", &new_srv)] {
                srv.set_extra_connection_count(100);
                assert!(
                    srv.check_connection_count().is_ok(),
                    "{label}: max_connections = 0 must allow unlimited connections"
                );
            }

            // Raise limit via SQL `SET GLOBAL max_connections = 4`.
            router
                .query(&mut poc, "SET GLOBAL max_connections = 4")
                .await
                .unwrap();
            assert_eq!(
                read_global(
                    router
                        .query(&mut poc, "SELECT @@GLOBAL.max_connections")
                        .await
                        .unwrap()
                ),
                "4"
            );
            for (label, srv) in [("prod", &prod_srv), ("new_server", &new_srv)] {
                srv.set_extra_connection_count(3);
                assert!(
                    srv.check_connection_count().is_ok(),
                    "{label}: 3 < 4 should be allowed"
                );
                srv.set_extra_connection_count(4);
                let err = srv.check_connection_count().unwrap_err();
                assert_eq!(
                    err.code(),
                    tidb_base::errno::ErrConCount as isize,
                    "{label}: 4 >= 4 must be refused with 1040"
                );
            }
        });
    }

    #[test]
    fn stmt_type_maps_kill_to_other_not_general() {
        let lowered = tidb_sql::parse_and_lower("KILL QUERY 1").unwrap();
        assert_eq!(
            stmt_type(&lowered.stmt).as_str(),
            "other",
            "Go ast.GetStmtLabel maps KillStmt to \"other\", not \"general\""
        );
    }

    #[test]
    fn stmt_metrics_text_max_ts_point_get_commits_prepared_does_not() {
        const ISOLATED_ENV: &str = "POC_SESSION_STMT_METRICS_ISOLATED";
        if std::env::var_os(ISOLATED_ENV).is_none() {
            // Run in an isolated child process so parallel `poc-session` tests that commit
            // general optimistic transactions cannot bump the process-global Prometheus counter
            // `tidb_session_transaction_duration_seconds_count` between our reads (issue #1232).
            let exe = std::env::current_exe().expect("locate current test binary");
            let output = std::process::Command::new(exe)
                .args([
                    "--exact",
                    "kill_and_guard_tests::stmt_metrics_text_max_ts_point_get_commits_prepared_does_not",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env(ISOLATED_ENV, "1")
                .output()
                .expect("spawn isolated stmt_metrics test subprocess");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success(),
                "isolated stmt_metrics test failed (status={}):\nstdout:\n{stdout}\nstderr:\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr),
            );
            assert!(
                stdout.contains("1 passed; 0 failed"),
                "expected isolated subprocess to run 1 test, got stdout:\n{stdout}"
            );
            return;
        }

        let txn_commits = || -> f64 {
            let text = tidb_metrics::gather_text();
            text.lines()
                .find_map(|l| {
                    l.strip_prefix(
                        "tidb_session_transaction_duration_seconds_count{scope=\"general\",txn_mode=\"optimistic\",type=\"commit\"} ",
                    )
                    .and_then(|v| v.trim().parse::<f64>().ok())
                })
                .unwrap_or(0.0)
        };

        let mut sm = StmtMetrics::default();
        assert_eq!(sm.last_sql_type(), None);

        // Text COM_QUERY MaxTS point get activates & commits s.txn in Go v8.5.8 -> +1 commit.
        let before = txn_commits();
        sm.start(StmtType::Select, Duration::from_micros(10));
        sm.record_max_ts_point_get();
        sm.finish(Duration::from_micros(50));
        assert_eq!(txn_commits() - before, 1.0);
        assert_eq!(sm.last_sql_type(), Some(StmtType::Select));

        // Prepared COM_STMT_EXECUTE MaxTS point get uses fast PointGet + changeToInvalid() -> +0 commits.
        let before_prep = txn_commits();
        sm.start_prepared(StmtType::Select, Duration::from_micros(5));
        sm.record_max_ts_point_get();
        sm.finish(Duration::from_micros(40));
        assert_eq!(txn_commits() - before_prep, 0.0);
        assert_eq!(sm.last_sql_type(), Some(StmtType::Select));
    }

    #[test]
    fn stmt_metrics_isolated_from_concurrent_global_txn_commits() {
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::Ordering;

        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let noise = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                tidb_metrics::transaction(Duration::from_micros(1), true);
                std::thread::yield_now();
            }
        });

        let result = std::panic::catch_unwind(|| {
            for _ in 0..3 {
                stmt_metrics_text_max_ts_point_get_commits_prepared_does_not();
            }
        });
        stop.store(true, Ordering::Relaxed);
        noise.join().expect("noise thread panicked");
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    }

    #[test]
    fn issue_1612_domain_use_db_and_standby_prepare_never_touch_legacy_schema_cache() {
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;
        use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo, ViewInfo};
        use tidb_parser::model::CIStr;
        use tidb_parser::types::FieldType;

        struct EmptyStorage;
        impl Storage for EmptyStorage {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                unimplemented!("unused")
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!("unused")
            }
            fn close(&self) -> Result<(), tidb_base::Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "empty".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(tidb_kv::version::new_version(1)) })
            }
            fn name(&self) -> String {
                "empty".to_owned()
            }
            fn describe(&self) -> String {
                "empty".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut db = DBInfo {
            id: 2,
            name: CIStr::new("test"),
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        };
        let regular = Arc::new(TableInfo {
            id: 110,
            dbid: 2,
            name: CIStr::new("sbtest1"),
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                field_type: FieldType::new(tidb_base::mysql::TypeLonglong),
                state: StatePublic,
                ..Default::default()
            })]),
            pk_is_handle: true,
            state: StatePublic,
            version: 5,
            ..Default::default()
        });
        let view = Arc::new(TableInfo {
            id: 111,
            dbid: 2,
            name: CIStr::new("v1"),
            view: Some(Box::new(ViewInfo::default())),
            state: StatePublic,
            version: 5,
            ..Default::default()
        });
        db.deprecated.tables = Some(vec![regular, view]);
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        rt.block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1))
            .unwrap();
        let is = Arc::new(rt.block_on(b.build(1)));

        let domain = tidb_domain::new_domain(Arc::new(EmptyStorage));
        domain.info_cache().insert(is, 100);

        let before = tidb_metrics::poc_schema_full_load_total();
        // 1. COM_INIT_DB / handshake DB resolves from Domain directly (case-insensitive).
        let (resolved, collate) = resolve_use_db_from_domain(&domain, "TEST")
            .unwrap()
            .expect("domain has loaded schema");
        assert_eq!(resolved, "TEST");
        assert_eq!(collate, "utf8mb4_bin");
        // Unknown DB returns MySQL 1049 without touching SchemaCache.
        let err = resolve_use_db_from_domain(&domain, "no_such_db").unwrap_err();
        assert_eq!(err.code, 1049);

        // 2. Standby PREPARE accepts regular tables and rejects resident views with 1235
        //    (preserving Owner::New), both without touching legacy SchemaCache.
        let lower_select = |sql: &str| {
            let lowered = tidb_sql::parse_and_lower(sql).unwrap();
            match lowered.stmt {
                tidb_sql::ir::Statement::Select(sel) => sel,
                other => panic!("expected Select, got {other:?}"),
            }
        };
        let sel_regular = lower_select("SELECT id FROM sbtest1 WHERE id = ?");
        check_standby_prepare_incompat_from_domain(&domain, Some("test"), &sel_regular)
            .expect("regular table accepted by standby prepare");

        let sel_view = lower_select("SELECT * FROM v1");
        let view_err = check_standby_prepare_incompat_from_domain(&domain, Some("test"), &sel_view)
            .unwrap_err();
        assert_eq!(view_err.code, 1235);

        assert_eq!(
            tidb_metrics::poc_schema_full_load_total(),
            before,
            "use_db and standby prepare must never increment tidbrs_poc_schema_full_load_total"
        );
    }
}
