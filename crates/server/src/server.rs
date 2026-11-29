//! go-file: pkg/server/server.go
//!
//! Server startup sysvars (`setSystemTimeZoneVariable`, `setSSLVariable`), live TLS config
//! hot-reload (`UpdateTLSConfig`, `GetTLSConfig`), and handshake-facing [`Server`] state
//! (full `Server.Run` / listener / shutdown lifecycle lands in Part 2f).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use arc_swap::ArcSwapOption;
use tidb_base::{Error, mysql};
use tidb_sessionctx::session_mgr::SessionManager;

use crate::conn::ClientConn;
use crate::driver::IDriver;
use crate::err::ErrConCount;
use crate::packetio::is_eof_error;
use crate::session_mgr::ServerSessionManager;
use crate::tls::TlsServerConfig;

/// Default MySQL capability flags advertised by TiDB during handshake (Go `defaultCapability`,
/// excluding compression bits until Part 2e).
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
    | mysql::ClientDeprecateEOF;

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
}

impl Server {
    /// Creates a [`Server`] with `driver`, default capability flags, and an optional TLS config.
    // glue: Part 2b Server constructor (full NewServer lands in Part 2f)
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
    // glue: Part 2b Server constructor with SysVarSync readiness gate
    pub fn new_with_sysvar_ready(
        driver: Arc<dyn IDriver>,
        session_mgr: Arc<ServerSessionManager>,
        tls_config: Option<Arc<TlsServerConfig>>,
        sysvar_ready: Arc<AtomicBool>,
    ) -> Arc<Self> {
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
        Arc::new(Self {
            driver,
            capability: AtomicU32::new(cap),
            tls_config: ArcSwapOption::new(tls_config),
            session_mgr,
            sysvar_ready,
        })
    }

    /// Returns whether cluster global sysvars have been loaded at least once.
    // glue: pre-bootstrap require_secure_transport readiness check
    pub fn is_sysvar_ready(&self) -> bool {
        self.sysvar_ready.load(Ordering::Acquire)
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
