//! go-file: pkg/server/server.go
//!
//! Server startup sysvars (`setSystemTimeZoneVariable`, `setSSLVariable`), live TLS config
//! hot-reload (`UpdateTLSConfig`, `GetTLSConfig`), and handshake-facing [`Server`] state
//! (full `Server.Run` / listener / shutdown lifecycle lands in Part 2f).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU16, AtomicU32, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwapOption;
use tidb_base::{Error, errors, mysql};
use tidb_runtime::admission::{Token, TokenLimiter};
use tidb_sessionctx::session_mgr::SessionManager;

use crate::conn::ClientConn;
use crate::driver::IDriver;
use crate::err::ErrConCount;
use crate::packetio::is_eof_error;
use crate::session_mgr::ServerSessionManager;
use crate::tls::TlsServerConfig;

/// Callback invoked when a local `SHUTDOWN` command is authorized or a critical error occurs.
pub type LifecycleHook = Arc<dyn Fn() + Send + Sync>;

/// Default MySQL capability flags advertised by TiDB during handshake (Go `defaultCapability`).
pub const DEFAULT_CAPABILITY: u32 = mysql::ClientLongPassword
    | mysql::ClientLongFlag
    | mysql::ClientConnectWithDB
    | mysql::ClientProtocol41
    | mysql::ClientTransactions
    | mysql::ClientSecureConnection
    | mysql::ClientFoundRows
    | mysql::ClientMultiStatements
    | mysql::ClientMultiResults
    | mysql::ClientLocalFiles
    | mysql::ClientConnectAtts
    | mysql::ClientPluginAuth
    | mysql::ClientInteractive
    | mysql::ClientDeprecateEOF
    | mysql::ClientCompress
    | mysql::ClientZstdCompressionAlgorithm;

/// Copies the system time zone loaded from `mysql.tidb` into the instance variable
/// `system_time_zone`, or keeps its default ("CST") and logs why.
// go: setSystemTimeZoneVariable L2 (Go's sync.Once: the server start calls it once)
pub fn set_system_time_zone_variable() {
    match tidb_base::timeutil::get_system_tz() {
        Err(err) => {
            let default = tidb_sessionctx::variable::get_sys_var("system_time_zone")
                .map(|v| v.value.clone())
                .unwrap_or_default();
            tidb_base::log_error!(
                "Error getting SystemTZ, use default value instead",
                "error" => err.as_str(),
                "default system_time_zone" => default.as_str(),
            );
        }
        Ok(tz) => tidb_sessionctx::variable::set_sys_var("system_time_zone", &tz),
    }
}

/// Updates the `have_openssl`, `have_ssl`, `ssl_cert`, `ssl_key`, and `ssl_ca` system
/// variables when TLS is enabled (Go `pkg/server/server.go` `setSSLVariable`).
// go: setSSLVariable L1
pub fn set_ssl_variable(ca: &str, key: &str, cert: &str) {
    tidb_sessionctx::variable::set_sys_var("have_openssl", "YES");
    tidb_sessionctx::variable::set_sys_var("have_ssl", "YES");
    tidb_sessionctx::variable::set_sys_var("ssl_cert", cert);
    tidb_sessionctx::variable::set_sys_var("ssl_key", key);
    tidb_sessionctx::variable::set_sys_var("ssl_ca", ca);
}

/// MySQL protocol server state shared by active [`ClientConn`]s.
pub struct Server {
    driver: Arc<dyn IDriver>,
    capability: AtomicU32,
    tls_config: ArcSwapOption<TlsServerConfig>,
    session_mgr: Arc<ServerSessionManager>,
    /// Indicates whether `mysql.global_variables` (including `require_secure_transport`) has been
    /// loaded at least once. TCP handshakes fail closed while `false`.
    sysvar_ready: Arc<AtomicBool>,
    health: AtomicBool,
    in_shutdown_mode: AtomicBool,
    /// Server start unix timestamp in seconds (negative value simulates missing `ServerInfo`).
    start_timestamp: AtomicI64,
    port: AtomicU16,
    concurrent_limiter: parking_lot::RwLock<TokenLimiter>,
    shutdown_hook: ArcSwapOption<LifecycleHook>,
    critical_error_hook: ArcSwapOption<LifecycleHook>,
}

impl Server {
    /// Creates a [`Server`] with `driver`, default capability flags, and an optional TLS config.
    // glue: Part 2b/2c Server constructor (full NewServer lands in Part 2f)
    pub fn new(
        driver: Arc<dyn IDriver>,
        session_mgr: Arc<ServerSessionManager>,
        tls_config: Option<Arc<TlsServerConfig>>,
    ) -> Arc<Self> {
        Self::new_with_sysvar_ready(
            driver,
            session_mgr,
            tls_config,
            Arc::new(AtomicBool::new(true)),
        )
    }

    /// Creates a [`Server`] with an explicit `sysvar_ready` gate (production `poc-server` passes
    /// `SysVarSync::loaded_flag()`).
    // glue: Part 2b/2c Server constructor with SysVarSync readiness gate
    pub fn new_with_sysvar_ready(
        driver: Arc<dyn IDriver>,
        session_mgr: Arc<ServerSessionManager>,
        tls_config: Option<Arc<TlsServerConfig>>,
        sysvar_ready: Arc<AtomicBool>,
    ) -> Arc<Self> {
        crate::metrics::init();
        crate::conn::init();
        let mut cap = DEFAULT_CAPABILITY;
        if tls_config.is_some() {
            cap |= mysql::ClientSSL;
            let client_verification_enabled = tidb_sessionctx::variable::get_sys_var("ssl_ca")
                .is_some_and(|v| !v.value.is_empty());
            tidb_base::log_info!(
                "mysql protocol server secure connection is enabled",
                "client verification enabled" => client_verification_enabled,
            );
        }
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        Arc::new(Self {
            driver,
            capability: AtomicU32::new(cap),
            tls_config: ArcSwapOption::new(tls_config),
            session_mgr,
            sysvar_ready,
            health: AtomicBool::new(true),
            in_shutdown_mode: AtomicBool::new(false),
            start_timestamp: AtomicI64::new(now_secs),
            port: AtomicU16::new(4000),
            concurrent_limiter: parking_lot::RwLock::new(TokenLimiter::new(1000)),
            shutdown_hook: ArcSwapOption::empty(),
            critical_error_hook: ArcSwapOption::empty(),
        })
    }

    /// Returns whether cluster global sysvars have been loaded at least once.
    // glue: pre-bootstrap require_secure_transport readiness check
    pub fn is_sysvar_ready(&self) -> bool {
        self.sysvar_ready.load(Ordering::Acquire)
    }

    /// Returns whether the server is healthy (`COM_PING` returns OK when true, `1053` when false).
    // glue: health flag accessor
    pub fn is_healthy(&self) -> bool {
        self.health.load(Ordering::SeqCst)
    }

    /// Updates the server's health flag (`false` during shutdown drain).
    // glue: health flag setter
    pub fn set_health(&self, healthy: bool) {
        self.health.store(healthy, Ordering::SeqCst);
    }

    /// Returns whether the server has entered graceful shutdown drain mode.
    // glue: shutdown mode accessor
    pub fn is_in_shutdown_mode(&self) -> bool {
        self.in_shutdown_mode.load(Ordering::SeqCst)
    }

    /// Updates the server's shutdown drain mode flag.
    // glue: shutdown mode setter
    pub fn set_in_shutdown_mode(&self, shutting_down: bool) {
        self.in_shutdown_mode.store(shutting_down, Ordering::SeqCst);
    }

    /// Returns the server's start timestamp (unix seconds), or an error if unavailable.
    // glue: ServerInfo.StartTimestamp accessor for stat.rs and writeStats
    pub fn start_timestamp(&self) -> Result<i64, Error> {
        let ts = self.start_timestamp.load(Ordering::SeqCst);
        if ts < 0 {
            return Err(errors::new("server info is not initialized"));
        }
        Ok(ts)
    }

    /// Overrides the server's start timestamp (`< 0` simulates missing `ServerInfo` in tests).
    // glue: start_timestamp setter for tests and Server startup
    pub fn set_start_timestamp(&self, unix_secs: i64) {
        self.start_timestamp.store(unix_secs, Ordering::SeqCst);
    }

    /// Returns the MySQL listener port reported in `ConnectionInfo`.
    // glue: server port accessor
    pub fn port(&self) -> u16 {
        self.port.load(Ordering::SeqCst)
    }

    /// Sets the MySQL listener port reported in `ConnectionInfo`.
    // glue: server port setter
    pub fn set_port(&self, port: u16) {
        self.port.store(port, Ordering::SeqCst);
    }

    /// Configures `token-limit` (clamped to `[1, 1 << 20]`, matching Go `Config.Valid`).
    // glue: token limiter configuration
    pub fn set_token_limit(&self, limit: usize) {
        let count = if limit == 0 { 1000 } else { limit.min(1 << 20) };
        *self.concurrent_limiter.write() = TokenLimiter::new(count);
    }

    /// Acquires one statement-admission token and records `tidb_server_tokens` and
    /// `tidb_server_get_token_duration_seconds` (full `go: Server.getToken` lands in Part 2f).
    // glue: token acquisition for clientConn.dispatch
    pub async fn acquire_token(&self) -> Token {
        let limiter = self.concurrent_limiter.read().clone();
        let start = Instant::now();
        let tok = limiter.get().await;
        tidb_metrics::token_acquired(start.elapsed());
        tok
    }

    /// Releases a statement-admission token and decrements `tidb_server_tokens`
    /// (full `go: Server.releaseToken` lands in Part 2f).
    // glue: token release for clientConn.dispatch
    pub fn release_token_handle(&self, token: Token) {
        let limiter = self.concurrent_limiter.read().clone();
        limiter.put(token);
        tidb_metrics::token_released();
    }

    /// Installs a hook triggered when an authorized `SHUTDOWN` / `COM_SHUTDOWN` executes
    /// (D03.1-D6(a): local graceful shutdown of this read-only node).
    // glue: local shutdown hook installer
    pub fn set_shutdown_hook(&self, hook: Option<LifecycleHook>) {
        self.shutdown_hook.store(hook.map(Arc::new));
    }

    /// Triggers local graceful shutdown on this node (`health = false`, `in_shutdown_mode = true`,
    /// and invokes any installed shutdown hook).
    // glue: local graceful shutdown trigger for D03.1-D6(a)
    pub fn trigger_local_shutdown(&self) {
        self.health.store(false, Ordering::SeqCst);
        self.in_shutdown_mode.store(true, Ordering::SeqCst);
        if let Some(hook) = self.shutdown_hook.load_full() {
            hook();
        }
    }

    /// Installs an optional callback invoked instead of `std::process::exit(1)` when
    /// `ErrCritical` fires (used in tests so critical-error handling can be verified safely).
    // glue: critical error test hook installer
    pub fn set_critical_error_hook(&self, hook: Option<LifecycleHook>) {
        self.critical_error_hook.store(hook.map(Arc::new));
    }

    /// Handles `ErrCritical` after logging `[FATAL]`: invokes any installed test hook, or
    /// exits the process with code `1` in production.
    // glue: critical error termination handler
    pub fn handle_critical_error(&self) {
        if let Some(hook) = self.critical_error_hook.load_full() {
            hook();
            return;
        }
        std::process::exit(1);
    }

    /// Removes `conn_id` from the server's active client registry without releasing its ID.
    // glue: client registry removal for clientConn.Close
    pub fn remove_client(&self, conn_id: u64) {
        self.session_mgr.remove_client(conn_id);
    }

    /// Releases `conn_id` back to the connection ID allocator.
    // glue: connection ID release for closeConn
    pub fn release_conn_id(&self, conn_id: u64) {
        self.session_mgr.release_conn_id(conn_id);
    }

    /// Atomically replaces the server's active TLS configuration (used by `ALTER INSTANCE RELOAD TLS`,
    /// 30-day `auto-tls` rotation, and live `require_secure_transport` reloads).
    ///
    /// Matches Go `Server.UpdateTLSConfig` (`server.go:954-956`): only swaps the TLS config pointer
    /// without mutating `capability`.
    // go: Server.UpdateTLSConfig L1
    pub fn update_tls_config(&self, cfg: Option<Arc<TlsServerConfig>>) {
        self.tls_config.store(cfg);
    }

    /// Returns the server's currently active TLS configuration, if any.
    // go: Server.GetTLSConfig L1
    pub fn get_tls_config(&self) -> Option<Arc<TlsServerConfig>> {
        self.tls_config.load_full()
    }

    /// Returns the driver used to open per-connection [`crate::driver::QueryCtx`]s.
    // glue: driver accessor
    pub fn driver(&self) -> &Arc<dyn IDriver> {
        &self.driver
    }

    /// Returns the server's advertised MySQL capability bitmask.
    // glue: capability accessor
    pub fn capability(&self) -> u32 {
        self.capability.load(Ordering::SeqCst)
    }

    /// Returns the server's [`SessionManager`] handle.
    // glue: SessionManager accessor
    pub fn session_manager(&self) -> Arc<dyn SessionManager> {
        Arc::clone(&self.session_mgr) as Arc<dyn SessionManager>
    }

    /// Returns the concrete [`ServerSessionManager`] for connection registration.
    // glue: ServerSessionManager accessor for ClientConn registration sync
    pub fn server_session_manager(&self) -> &Arc<ServerSessionManager> {
        &self.session_mgr
    }

    /// Returns the current active connection count (Go `Server.ConnectionCount` = `len(s.clients)`).
    // glue: active connection count accessor
    pub fn active_connection_count(&self) -> usize {
        self.session_mgr.client_count()
    }

    /// Enforces live `config.GetGlobalConfig().Instance.MaxConnections` (`1040` `ErrConCount`),
    /// matching Go `Server.checkConnectionCount` (which reflects `SET GLOBAL max_connections`).
    // glue: Go Server.checkConnectionCount (Part 2b handshake check points)
    pub fn check_connection_count_limit(&self) -> Result<(), Error> {
        let max_conns = tidb_base::config::get_global_config()
            .instance
            .max_connections;
        if max_conns == 0 {
            return Ok(());
        }
        if self.active_connection_count() >= max_conns as usize {
            tidb_base::log_error!(
                "too many connections",
                "max connections" => u64::from(max_conns),
                "error" => &*ErrConCount,
            );
            return Err(ErrConCount.clone());
        }
        Ok(())
    }

    /// Handles a handshake failure identically to Go `Server.onConn` (`server.go:698-715`):
    /// - `EOF` -> `DEBUG "EOF"` (no handshake error metric)
    /// - `ErrConCount` (`1040`) -> writes `1040` ERR packet (giving the single write on 1st check
    ///   point and Go's double-write contract on 2nd check point; logs `WARN "error in writing errConCount"`
    ///   if the write fails; no handshake error metric)
    /// - Any other error -> increments `tidb_server_handshake_error_total` and logs
    ///   `WARN "Server.onConn handshake"`.
    // glue: Go Server.onConn handshake error dispatch (full Server.onConn lands in Part 2f)
    pub async fn handle_handshake_result(
        &self,
        conn: &mut ClientConn,
        res: Result<(), Error>,
    ) -> Result<(), Error> {
        let Err(err) = res else {
            return Ok(());
        };
        let remote_addr = conn.remote_addr().to_owned();
        let conn_id = conn.connection_id();
        // TODO(audit-plugin #448): Go calls plugin.ForeachPlugin(plugin.Audit, plugin.Reject, RejectReasonCtxValue) at pkg/server/server.go:688-695
        if is_eof_error(&err) {
            tidb_base::log_debug!(
                "EOF",
                "conn" => conn_id,
                "remote addr" => remote_addr.as_str(),
            );
        } else if err.code() == tidb_base::errno::ErrConCount as isize {
            if let Err(write_err) = conn.write_error(&err, None).await {
                tidb_base::log_warn!(
                    "error in writing errConCount",
                    "conn" => conn_id,
                    "error" => &write_err,
                    "remote addr" => remote_addr.as_str(),
                );
            }
        } else {
            tidb_metrics::handshake_error_inc();
            tidb_base::log_warn!(
                "Server.onConn handshake",
                "conn" => conn_id,
                "error" => &err,
                "remote addr" => remote_addr.as_str(),
            );
        }
        Err(err)
    }
}
