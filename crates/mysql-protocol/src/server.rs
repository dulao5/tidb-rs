//! TCP listener: accepts connections and runs each on its own task.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tidb_sessionctx::session_mgr::SessionManager as _;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::constants::{
    DEFAULT_MAX_ALLOWED_PACKET, DEFAULT_SERVER_VERSION, auth_plugin, capability,
};
use crate::handler::SessionFactory;
use crate::tls::TlsConfig;

/// Protocol-level server settings.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// Version string in the handshake (and what `SELECT VERSION()` should report).
    pub server_version: String,
    /// Auth plugin advertised in the initial handshake (TiDB's `default_authentication_plugin`).
    /// Clients answering with another plugin are switched to `mysql_native_password`.
    pub default_auth_plugin: String,
    /// Capability flags offered to clients.
    pub capability: u32,
    /// Largest accepted command payload.
    pub max_allowed_packet: usize,
    /// TLS configuration; when set, `CLIENT_SSL` is advertised and clients may upgrade.
    pub tls: Option<TlsConfig>,
    /// Maximum time to wait for active (in-flight or in-transaction) sessions to finish during
    /// graceful shutdown (Go `DefaultDrainWait` = 15s, `server.go:1012`).
    pub drain_wait: Duration,
    /// Maximum time to wait for killed connections to exit after `kill all connections.`
    /// (Go `DefaultCancelWait` = 1s, `server.go:1069`).
    pub cancel_wait: Duration,
}

impl ServerConfig {
    /// Capability flags sent in the handshake: `capability`, plus `CLIENT_SSL` with TLS.
    pub fn advertised_capability(&self) -> u32 {
        if self.tls.is_some() {
            self.capability | capability::CLIENT_SSL
        } else {
            self.capability
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            server_version: DEFAULT_SERVER_VERSION.to_string(),
            default_auth_plugin: auth_plugin::MYSQL_NATIVE_PASSWORD.to_string(),
            capability: capability::SERVER_DEFAULT,
            max_allowed_packet: DEFAULT_MAX_ALLOWED_PACKET,
            tls: None,
            drain_wait: Duration::from_secs(15),
            cancel_wait: Duration::from_secs(1),
        }
    }
}

/// A MySQL-protocol server serving sessions created by `F`.
pub struct Server<F> {
    config: Arc<ServerConfig>,
    factory: Arc<F>,
    next_connection_id: AtomicU64,
    /// N3 runtime: connections are tasks of this pool (connection task = statement task).
    /// `None`: `tokio::spawn` on the current runtime (tests).
    pool: Option<tidb_runtime::ExecPool>,
    /// N3 Q1: statement admission shared by every connection.
    admission: Option<tidb_runtime::Admission>,
}

impl<F: SessionFactory> Server<F> {
    pub fn new(config: ServerConfig, factory: F) -> Self {
        Server {
            config: Arc::new(config),
            factory: Arc::new(factory),
            next_connection_id: AtomicU64::new(1),
            pool: None,
            admission: None,
        }
    }

    /// Run connections on `pool` and admit commands through `admission` (N3 3.1, Q1).
    pub fn with_runtime(
        mut self,
        pool: tidb_runtime::ExecPool,
        admission: tidb_runtime::Admission,
    ) -> Self {
        self.pool = Some(pool);
        self.admission = Some(admission);
        self
    }

    /// Accepts connections until `shutdown` completes, then drains and closes remaining connections.
    pub async fn serve(
        &self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> io::Result<()> {
        let local_addr = listener.local_addr()?.to_string();
        tidb_base::log_info!("server is running MySQL protocol", "addr" => &local_addr);
        let mut conns: Vec<(JoinHandle<()>, Arc<crate::conn::ConnStatus>)> = Vec::new();
        // Finished connection tasks are reaped when the list has doubled since the last reap,
        // so accepting stays amortised O(1) however many connections are open.
        let mut reap_at = 64;
        let started = std::time::Instant::now();
        tokio::pin!(shutdown);
        loop {
            if conns.len() >= reap_at {
                conns.retain(|(h, _)| !h.is_finished());
                reap_at = (conns.len() * 2).max(64);
            }
            tokio::select! {
                () = &mut shutdown => break,
                accepted = listener.accept() => {
                    let (stream, peer) = match accepted {
                        Ok(a) => a,
                        Err(e) => {
                            // E.g. EMFILE: back off instead of spinning.
                            let err_str = e.to_string();
                            tidb_base::log_error!("accept failed", "error" => err_str.as_str());
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    };
                    tidb_base::log_debug!("accept new connection success");
                    let mgr = self.factory.session_manager();
                    if mgr
                        .as_deref()
                        .is_some_and(tidb_server::session_mgr::ServerSessionManager::is_lost_connection_to_pd)
                    {
                        tidb_base::log_warn!("reject connection due to lost connection to PD");
                        drop(stream);
                        continue;
                    }
                    if let Err(e) = stream.set_nodelay(true) {
                        let err_str = e.to_string();
                        tidb_base::log_warn!("set TCP_NODELAY failed", "error" => err_str.as_str());
                    }
                    let id = match mgr {
                        Some(mgr) => mgr.next_conn_id(),
                        None => self.next_connection_id.fetch_add(1, Ordering::Relaxed),
                    };
                    let config = Arc::clone(&self.config);
                    let factory = Arc::clone(&self.factory);
                    let admission = self.admission.clone();
                    let status = Arc::new(crate::conn::ConnStatus::new());
                    let conn_status = Arc::clone(&status);
                    let fut = async move {
                        crate::conn::run(stream, peer.to_string(), id, started, &config, &*factory, admission, conn_status).await;
                    };
                    let handle = match &self.pool {
                        Some(pool) => pool.spawn_connection("connection", fut),
                        None => tokio::spawn(fut),
                    };
                    conns.push((handle, status));
                }
            }
        }
        // Match Go `svr.Close()` before `DrainClients` (`cmd/tidb-server/main.go:327-334`,
        // `pkg/server/server.go:1012-1072`): drop the TCP listen socket immediately so no new
        // client connections can queue in the OS backlog during the drain window (#570).
        drop(listener);
        // Match Go Server.DrainClients (pkg/server/server.go:1012-1072):
        // skip idle connections that are reading and not in a transaction; wait up to
        // `drain_wait` (default 15s) for active/in-txn connections only.
        tidb_base::log_info!("start drain clients");
        conns.retain(|(h, _)| !h.is_finished());
        let has_active = |list: &[(JoinHandle<()>, Arc<crate::conn::ConnStatus>)]| {
            list.iter()
                .any(|(h, st)| !h.is_finished() && st.needs_drain_wait())
        };
        if !has_active(&conns) {
            tidb_base::log_info!("all sessions quit in drain wait time");
        } else {
            let drain_wait = tokio::time::timeout(self.config.drain_wait, async {
                while has_active(&conns) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            if drain_wait.is_ok() {
                tidb_base::log_info!("all sessions quit in drain wait time");
            } else {
                tidb_base::log_info!("timeout waiting all sessions quit");
            }
        }
        // Go server.go:1065 unconditionally calls s.KillAllConnections().
        if let Some(mgr) = self.factory.session_manager() {
            mgr.kill_all_connections();
        } else {
            tidb_base::log_info!("kill all connections.", "category" => "server");
            conns.retain(|(h, _)| !h.is_finished());
            for (h, _) in &conns {
                h.abort();
            }
        }
        conns.retain(|(h, _)| !h.is_finished());
        if !conns.is_empty() {
            let cancel_res = tokio::time::timeout(self.config.cancel_wait, async {
                for (h, _) in &mut conns {
                    let _ = h.await;
                }
            })
            .await;
            if cancel_res.is_err() {
                for (h, _) in &conns {
                    h.abort();
                }
                tidb_base::log_warn!("some sessions do not quit in cancel wait time");
            }
        }
        Ok(())
    }
}
