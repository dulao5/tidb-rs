//! go-file: pkg/server/server.go
//!
//! Full MySQL protocol [`Server`] lifecycle (`NewServer`, `Run`, TCP dual-stack &
//! `enable-tcp4-only`, Unix domain socket `cleanupStaleSocket` + `SO_PEERCRED`, HAProxy PROXY
//! protocol v1/v2, `max_connections` & `max_user_connections`, graceful shutdown with shared
//! `health` & `DrainClients`, `SessionManager` hooks, and Server Prometheus metrics).

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, ToSocketAddrs};
use std::os::unix::fs::FileTypeExt as _;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU16, AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwapOption;
use parking_lot::{Mutex, RwLock};
use socket2::{Domain, Protocol, Socket, Type};
use tidb_base::config::Config;
use tidb_base::{Error, errno, errors, mysql, terror};
use tidb_runtime::ExecPool;
use tidb_runtime::admission::{Token, TokenLimiter};
use tidb_sessionctx::session_mgr::{InternalSession, ProcessInfo, SessionManager, TxnInfoSnapshot};
use tidb_sessionctx::variable::session_methods::{
    ConnTypeSocket, ConnTypeTLS, ConnTypeUnixSocket, ConnectionInfo,
};
use tidb_sessionctx::variable::statusvar::register_statistics;
use tidb_sessionctx::variable::tidb_vars::EnableLocalTxn;
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::buffered_read_conn::BufferedReadConn;
use crate::conn::{CONN_STATUS_READING, ClientConn, close_conn};
use crate::driver::IDriver;
use crate::err::ErrConCount;
use crate::packetio::is_eof_error;
use crate::proxy_protocol::{
    LazyProxyProtocolReader, ProxyAddrSlot, ProxyProtocolPolicy, is_proxy_protocol_io_error,
};
use crate::session_mgr::{ConnControl, ServerSessionManager, SysProcTracker};
use crate::shadow::{ShadowCompareHandler, ShadowExecConfig};
use crate::tls::{AUTO_TLS_ROTATION_INTERVAL, TlsServerConfig, load_tls_certificates};
use crate::user_connections::UserResourceLimits;

/// Sentinel value for `Server::max_connections_override` indicating that `check_connection_count`
/// and `report_config` read live `tidb_base::config::get_global_config().instance.max_connections`.
const NO_MAX_CONNECTIONS_OVERRIDE: u32 = u32::MAX;

/// Callback invoked when a local `SHUTDOWN` command is authorized or a critical error occurs.
pub type LifecycleHook = Arc<dyn Fn() + Send + Sync>;

/// Optional domain hooks injected via [`Server::set_domain`] (Go `*domain.Domain` surface used
/// by `pkg/server/server.go`).
pub trait DomainHooks: Send + Sync {
    /// Returns this TiDB node's assigned server ID (Go `Domain.ServerID`).
    // glue: Go Domain.ServerID hook
    fn server_id(&self) -> u64;

    /// Returns `true` when this node has lost connectivity / lease to PD (Go `Domain.IsLostConnectionToPD`).
    // glue: Go Domain.IsLostConnectionToPD hook
    fn is_lost_connection_to_pd(&self) -> bool {
        false
    }

    /// Returns the background system process tracker, if available (Go `Domain.SysProcTracker`).
    // glue: Go Domain.SysProcTracker hook
    fn sys_proc_tracker(&self) -> Option<Arc<dyn SysProcTracker>> {
        None
    }

    /// Waits until initial statistics loading finishes (Go `<-dom.StatsHandle().InitStatsDone`).
    // glue: Go Domain.StatsHandle().InitStatsDone hook
    fn wait_init_stats_done(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }
}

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

struct ServerEnvInfo {
    pid: i64,
    os_user: String,
    os_version: String,
}

static SERVER_ENV_INFO: OnceLock<ServerEnvInfo> = OnceLock::new();

/// Initializes process-wide server environment metadata (`serverPID`, `osUser`, `osVersion`)
/// used by `clientConn.connectInfo`, matching Go `pkg/server/server.go:94-106`.
// go: init L1
pub fn init() {
    let _ = SERVER_ENV_INFO.get_or_init(|| {
        let pid = i64::from(std::process::id());
        let uid = nix::unistd::Uid::current();
        let os_user = nix::unistd::User::from_uid(uid)
            .ok()
            .flatten()
            .map(|u| u.name)
            .unwrap_or_default();
        let os_version = read_linux_os_version();
        ServerEnvInfo {
            pid,
            os_user,
            os_version,
        }
    });
}

// glue: Go linux.OSVersion() equivalent reading /etc/os-release or /proc/version
fn read_linux_os_version() -> String {
    if let Ok(content) = std::fs::read_to_string("/etc/os-release") {
        let mut name = String::new();
        let mut version = String::new();
        for line in content.lines() {
            if let Some(v) = line.strip_prefix("NAME=") {
                name = v.trim_matches('"').to_owned();
            } else if let Some(v) = line.strip_prefix("VERSION=") {
                version = v.trim_matches('"').to_owned();
            }
        }
        if !name.is_empty() {
            return if version.is_empty() {
                name
            } else {
                format!("{name} {version}")
            };
        }
    }
    std::fs::read_to_string("/proc/version")
        .ok()
        .map(|s| s.trim().to_owned())
        .unwrap_or_default()
}

// glue: Go net.JoinHostPort formatting (wraps IPv6 literals in `[...]`)
fn join_host_port(host: &str, port: usize) -> String {
    let trimmed = host.trim_matches(|c| c == '[' || c == ']');
    if trimmed.contains(':') {
        format!("[{trimmed}]:{port}")
    } else {
        format!("{trimmed}:{port}")
    }
}

#[allow(
    clippy::disallowed_methods,
    reason = "KNOWN HAZARD: follow-up: blocking DNS (to_socket_addrs) while binding the listener; resolve with tokio::net::lookup_host or before the runtime starts"
)]
/// Binds a TCP listener honoring Go's dual-stack default (`0.0.0.0` / `::` with `IPV6_V6ONLY=0`)
/// versus `enable-tcp4-only`.
// glue: binds TCP listener honoring dual-stack default vs enable-tcp4-only
pub fn bind_tcp_listener(host: &str, port: usize, tcp4_only: bool) -> io::Result<TcpListener> {
    let port_u16 = u16::try_from(port)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("invalid port {port}")))?;
    let addr_str = join_host_port(host, port);

    if tcp4_only {
        let resolved: Vec<SocketAddr> = addr_str.to_socket_addrs()?.collect();
        let v4 = resolved
            .into_iter()
            .find_map(|sa| match sa {
                SocketAddr::V4(v4) => Some(v4),
                SocketAddr::V6(_) => None,
            })
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::AddrNotAvailable,
                    format!("no IPv4 address resolved for {addr_str}"),
                )
            })?;
        let sock = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
        sock.set_reuse_address(true)?;
        sock.set_nonblocking(true)?;
        sock.bind(&v4.into())?;
        sock.listen(1024)?;
        return TcpListener::from_std(sock.into());
    }

    // Default dual-stack mode matching Go `net.Listen("tcp", addr)`:
    // For unspecified wildcard hosts (`0.0.0.0`, `::`), open an IPv6 socket with `IPV6_V6ONLY=0`
    // so both IPv4 and IPv6 clients connect on the same port (falling back to IPv4 if IPv6 is
    // disabled in the kernel).
    let trimmed = host.trim_matches(|c| c == '[' || c == ']');
    let parsed_ip = trimmed.parse::<IpAddr>().ok();
    if parsed_ip.is_some_and(|ip| ip.is_unspecified()) {
        if let Ok(sock) = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))
            && sock.set_only_v6(false).is_ok()
            && sock.set_reuse_address(true).is_ok()
            && sock.set_nonblocking(true).is_ok()
            && sock
                .bind(&SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, port_u16, 0, 0).into())
                .is_ok()
            && sock.listen(1024).is_ok()
        {
            return TcpListener::from_std(sock.into());
        }
        let sock = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
        sock.set_reuse_address(true)?;
        sock.set_nonblocking(true)?;
        sock.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port_u16).into())?;
        sock.listen(1024)?;
        return TcpListener::from_std(sock.into());
    }

    let resolved = addr_str.to_socket_addrs()?.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!("no address for {addr_str}"),
        )
    })?;
    let domain = match resolved {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    if matches!(resolved, SocketAddr::V6(_)) {
        let _ = sock.set_only_v6(true);
    }
    sock.set_reuse_address(true)?;
    sock.set_nonblocking(true)?;
    sock.bind(&resolved.into())?;
    sock.listen(1024)?;
    TcpListener::from_std(sock.into())
}

/// Incoming accepted transport stream passed to [`Server::new_conn`].
pub enum AcceptedStream {
    /// Raw accepted TCP stream (gets `tcp-keep-alive` and `tcp-no-delay` applied in `new_conn`).
    Tcp {
        stream: TcpStream,
        proxy_policy: Option<ProxyProtocolPolicy>,
    },
    /// Raw accepted Unix domain socket stream (with `SO_PEERCRED` UID extracted on accept).
    Unix {
        stream: UnixStream,
        proxy_policy: Option<ProxyProtocolPolicy>,
    },
    /// Pre-wrapped [`BufferedReadConn`] (used by in-memory duplex tests).
    Buffered(Arc<BufferedReadConn>),
}

impl AcceptedStream {
    /// Moves the socket to `runtime`, unless this is the current one. A socket belongs to the
    /// runtime that accepted it, and that runtime's threads would wake the connection for each
    /// command, whichever runtime the connection runs on.
    // glue: connection placement (Go has one netpoller for all goroutines)
    fn register_on(self, runtime: &Handle) -> std::io::Result<AcceptedStream> {
        if Handle::current().id() == runtime.id() {
            return Ok(self);
        }
        Ok(match self {
            AcceptedStream::Tcp {
                stream,
                proxy_policy,
            } => {
                let stream = stream.into_std()?;
                let _entered = runtime.enter();
                AcceptedStream::Tcp {
                    stream: TcpStream::from_std(stream)?,
                    proxy_policy,
                }
            }
            AcceptedStream::Unix {
                stream,
                proxy_policy,
            } => {
                let stream = stream.into_std()?;
                let _entered = runtime.enter();
                AcceptedStream::Unix {
                    stream: UnixStream::from_std(stream)?,
                    proxy_policy,
                }
            }
            buffered @ AcceptedStream::Buffered(_) => buffered,
        })
    }
}

/// Active listener variant managed by [`Server::start_network_listener`].
pub(crate) enum NetworkListener {
    Tcp {
        listener: TcpListener,
        proxy_policy: Option<ProxyProtocolPolicy>,
    },
    Unix {
        listener: UnixListener,
        proxy_policy: Option<ProxyProtocolPolicy>,
    },
}

/// MySQL protocol server state shared by active [`ClientConn`]s.
pub struct Server {
    cfg: Config,
    driver: Arc<dyn IDriver>,
    capability: AtomicU32,
    tls_config: ArcSwapOption<TlsServerConfig>,
    session_mgr: Arc<ServerSessionManager>,
    /// Indicates whether `mysql.global_variables` (including `require_secure_transport`) has been
    /// loaded at least once. TCP handshakes fail closed while `false`.
    sysvar_ready: Arc<AtomicBool>,
    domain: ArcSwapOption<Arc<dyn DomainHooks>>,
    user_resource: RwLock<HashMap<String, UserResourceLimits>>,
    /// Optional per-`Server` override for `instance.max-connections` (`u32::MAX` = unset,
    /// read live `tidb_base::config::get_global_config().instance.max_connections`).
    ///
    /// Production servers leave this unset so `SET GLOBAL max_connections` (`sg_max_connections`)
    /// takes effect immediately even when startup config sets a non-zero limit, matching Go
    /// `pkg/server/server.go:810-824` + `pkg/sessionctx/variable/sysvar.go:555-557`. Isolated
    /// unit tests may still override a single `Server` via [`Self::set_max_connections`] or a
    /// private [`Config`] passed to [`Self::new_server`].
    max_connections_override: AtomicU32,
    /// Optional explicit active-connection count override (in addition to `session_mgr.client_count()`)
    /// for unit tests exercising `max_connections`.
    extra_connection_count: AtomicU32,
    /// Shared health indicator (`/status` HTTP 200 vs 500 and `COM_PING` OK vs `1053`).
    health: Arc<AtomicBool>,
    in_shutdown_mode: AtomicBool,
    /// Ensures `start_shutdown()` runs the `graceful-wait-before-shutdown` sleep at most once.
    shutdown_waited: AtomicBool,
    /// Serializes `Close()` / `registerConn()` shutdown transitions (Go `s.rwlock`).
    shutdown_lock: RwLock<()>,
    /// Server start unix timestamp in seconds (negative value simulates missing `ServerInfo`).
    start_timestamp: AtomicI64,
    port: AtomicU16,
    concurrent_limiter: RwLock<TokenLimiter>,
    shutdown_hook: ArcSwapOption<LifecycleHook>,
    critical_error_hook: ArcSwapOption<LifecycleHook>,
    conn_pool: ArcSwapOption<ExecPool>,
    /// Bound TCP listener held until `Run()` takes it for accept loop or `closeListener()` drops it.
    tcp_listener: Mutex<Option<(TcpListener, Option<ProxyProtocolPolicy>)>>,
    /// Bound Unix socket listener held until `Run()` takes it or `closeListener()` drops it.
    unix_listener: Mutex<Option<(UnixListener, Option<ProxyProtocolPolicy>)>>,
    /// Bound TCP socket address (populated by `init_tidb_listener`).
    listen_addr: RwLock<Option<SocketAddr>>,
    /// Bound Unix socket path (populated by `init_tidb_listener`).
    socket_path: RwLock<Option<PathBuf>>,
    /// Whether TCP port `0` is allowed to bind an ephemeral port (Go `RunInGoTest`).
    allow_ephemeral_port: AtomicBool,
    /// Optional PROXY protocol policy override (e.g., sub-second header timeout in tests).
    proxy_policy_override: RwLock<Option<ProxyProtocolPolicy>>,
    /// Cancels active TCP/Unix listener accept loops during `closeListener`.
    listener_cancel: CancellationToken,
    /// Cancels background tasks (auto-TLS 30-day rotation, JWKS refresh) during `closeListener`.
    bg_cancel: CancellationToken,
    /// Background task handles awaited during `closeListener` (Go `s.wg`).
    bg_tasks: tokio::sync::Mutex<Vec<JoinHandle<()>>>,
    /// Watch channel signaling when `Run()` has bound listeners and marked `health = true`.
    ready_tx: watch::Sender<bool>,
    ready_rx: watch::Receiver<bool>,
    /// Opt-in configuration for `COM_SHADOW_EXEC (0xf8)` (disabled by default).
    shadow_exec_config: RwLock<ShadowExecConfig>,
    /// Optional shadow-execution comparator/observer hook invoked on `COM_SHADOW_EXEC`.
    shadow_compare_handler: ArcSwapOption<Arc<dyn ShadowCompareHandler>>,
}

impl Server {
    /// Creates a [`Server`] with full Go `NewServer(cfg, driver)` initialization: default
    /// capability flags, `init()`, `setTxnScope()`, `setSystemTimeZoneVariable()`, TLS certificate
    /// loading + optional 30-day auto-TLS rotation on `ctrl_handle`, `setSSLVariable()`,
    /// `ClientSSL` capability bit, and `variable.RegisterStatistics`.
    // glue: fail-closed check for unsupported security config options (#1499)
    fn check_unsupported_server_config(cfg: &Config) -> Result<(), Error> {
        if cfg.security.enable_sem {
            return Err(tidb_base::errors::new(
                tidb_base::config::ERR_ENABLE_SEM_UNSUPPORTED,
            ));
        }
        Ok(())
    }

    // go: NewServer L1
    pub fn new_server(
        cfg: Config,
        driver: Arc<dyn IDriver>,
        session_mgr: Arc<ServerSessionManager>,
        ctrl_handle: Option<tokio::runtime::Handle>,
    ) -> Result<Arc<Self>, Error> {
        Self::check_unsupported_server_config(&cfg)?;
        init();
        crate::metrics::init();
        tidb_session::metrics::init();
        crate::conn::init();

        let token_limit = if cfg.token_limit == 0 {
            1000
        } else {
            cfg.token_limit.min(1 << 20)
        };
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let (ready_tx, ready_rx) = watch::channel(false);

        let global_max_conns = tidb_base::config::get_global_config()
            .instance
            .max_connections;
        let max_conns_override = if cfg.instance.max_connections == global_max_conns {
            NO_MAX_CONNECTIONS_OVERRIDE
        } else {
            cfg.instance.max_connections
        };

        let s = Arc::new(Self {
            max_connections_override: AtomicU32::new(max_conns_override),
            port: AtomicU16::new(u16::try_from(cfg.port).unwrap_or(4000)),
            cfg: cfg.clone(),
            driver,
            capability: AtomicU32::new(DEFAULT_CAPABILITY),
            tls_config: ArcSwapOption::empty(),
            session_mgr,
            sysvar_ready: Arc::new(AtomicBool::new(true)),
            domain: ArcSwapOption::empty(),
            user_resource: RwLock::new(HashMap::new()),
            extra_connection_count: AtomicU32::new(0),
            health: Arc::new(AtomicBool::new(false)),
            in_shutdown_mode: AtomicBool::new(false),
            shutdown_waited: AtomicBool::new(false),
            shutdown_lock: RwLock::new(()),
            start_timestamp: AtomicI64::new(now_secs),
            concurrent_limiter: RwLock::new(TokenLimiter::new(token_limit)),
            shutdown_hook: ArcSwapOption::empty(),
            critical_error_hook: ArcSwapOption::empty(),
            conn_pool: ArcSwapOption::empty(),
            tcp_listener: Mutex::new(None),
            unix_listener: Mutex::new(None),
            listen_addr: RwLock::new(None),
            socket_path: RwLock::new(None),
            allow_ephemeral_port: AtomicBool::new(false),
            proxy_policy_override: RwLock::new(None),
            listener_cancel: CancellationToken::new(),
            bg_cancel: CancellationToken::new(),
            bg_tasks: tokio::sync::Mutex::new(Vec::new()),
            ready_tx,
            ready_rx,
            shadow_exec_config: RwLock::new(ShadowExecConfig::default()),
            shadow_compare_handler: ArcSwapOption::empty(),
        });

        set_txn_scope();
        set_system_time_zone_variable();

        let require_tls =
            tidb_sessionctx::variable::hook_state::RequireSecureTransport.load(Ordering::SeqCst);
        let rsa_key_size = usize::try_from(cfg.security.rsa_key_size).unwrap_or(4096);
        let (tls_cfg, auto_reload) = load_tls_certificates(
            &cfg.security.ssl_ca,
            &cfg.security.ssl_key,
            &cfg.security.ssl_cert,
            cfg.security.auto_tls,
            rsa_key_size,
            &cfg.security.min_tls_version,
            &cfg.temp_storage_path,
            require_tls,
        )?;

        if auto_reload {
            let spawn_rt = ctrl_handle.or_else(|| tokio::runtime::Handle::try_current().ok());
            if let Some(rt) = spawn_rt {
                let server_for_rot = Arc::clone(&s);
                let cancel = s.bg_cancel.clone();
                let rot_cfg = cfg.clone();
                let handle = rt.spawn(async move {
                    let mut ticker = tokio::time::interval(AUTO_TLS_ROTATION_INTERVAL);
                    ticker.tick().await;
                    loop {
                        tokio::select! {
                            () = cancel.cancelled() => return,
                            _ = ticker.tick() => {}
                        }
                        tidb_base::log_info!("Rotating automatically created TLS Certificates");
                        let require_tls =
                            tidb_sessionctx::variable::hook_state::RequireSecureTransport
                                .load(Ordering::SeqCst);
                        match load_tls_certificates(
                            &rot_cfg.security.ssl_ca,
                            &rot_cfg.security.ssl_key,
                            &rot_cfg.security.ssl_cert,
                            rot_cfg.security.auto_tls,
                            usize::try_from(rot_cfg.security.rsa_key_size).unwrap_or(4096),
                            &rot_cfg.security.min_tls_version,
                            &rot_cfg.temp_storage_path,
                            require_tls,
                        ) {
                            Ok((new_tls, _)) => server_for_rot.update_tls_config(new_tls),
                            Err(err) => {
                                tidb_base::log_warn!(
                                    "TLS Certificate rotation failed",
                                    "error" => &err,
                                );
                                server_for_rot.update_tls_config(None);
                            }
                        }
                    }
                });
                if let Ok(mut tasks) = s.bg_tasks.try_lock() {
                    tasks.push(handle);
                }
            }
        }

        if let Some(tls_cfg) = tls_cfg {
            set_ssl_variable(
                &cfg.security.ssl_ca,
                &cfg.security.ssl_key,
                &cfg.security.ssl_cert,
            );
            s.tls_config.store(Some(tls_cfg));
            let client_verify_enabled = tidb_sessionctx::variable::get_sys_var("ssl_ca")
                .is_some_and(|v| !v.value.is_empty());
            tidb_base::log_info!(
                "mysql protocol server secure connection is enabled",
                "client verification enabled" => client_verify_enabled,
            );
        }
        if s.tls_config.load().is_some() {
            s.bitwise_or_assign_capability(mysql::ClientSSL);
        }
        register_statistics(
            Arc::clone(&s) as Arc<dyn tidb_sessionctx::variable::statusvar::Statistics>
        );
        Ok(s)
    }

    /// Creates a lightweight [`Server`] with `driver`, default capability flags, and an optional
    /// prebuilt TLS config (convenience constructor for direct connection tests).
    // glue: lightweight Server constructor for direct connection tests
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

    /// Creates a [`Server`] with an explicit `sysvar_ready` gate (default `Config`).
    // glue: Part 2b/2c Server constructor with SysVarSync readiness gate
    pub fn new_with_sysvar_ready(
        driver: Arc<dyn IDriver>,
        session_mgr: Arc<ServerSessionManager>,
        tls_config: Option<Arc<TlsServerConfig>>,
        sysvar_ready: Arc<AtomicBool>,
    ) -> Arc<Self> {
        Self::new_with_config_and_sysvar_ready(
            Config::default(),
            driver,
            session_mgr,
            tls_config,
            sysvar_ready,
        )
        .expect("Config::default() must be accepted by Server")
    }

    /// Creates a [`Server`] carrying the live TiDB [`Config`] (including `proxy_protocol`,
    /// `performance.tcp_keep_alive` / `tcp_no_delay`, `graceful_wait_before_shutdown`, and
    /// `instance.max_connections`) and an explicit `sysvar_ready` gate.
    // glue: Part 2f Server constructor preserving full TiDB Config in poc-server
    pub fn new_with_config_and_sysvar_ready(
        cfg: Config,
        driver: Arc<dyn IDriver>,
        session_mgr: Arc<ServerSessionManager>,
        tls_config: Option<Arc<TlsServerConfig>>,
        sysvar_ready: Arc<AtomicBool>,
    ) -> Result<Arc<Self>, Error> {
        Self::check_unsupported_server_config(&cfg)?;
        init();
        crate::metrics::init();
        tidb_session::metrics::init();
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
        let token_limit = if cfg.token_limit == 0 {
            1000
        } else {
            cfg.token_limit.min(1 << 20)
        };
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let (ready_tx, ready_rx) = watch::channel(false);
        let s = Arc::new(Self {
            max_connections_override: AtomicU32::new(NO_MAX_CONNECTIONS_OVERRIDE),
            port: AtomicU16::new(u16::try_from(cfg.port).unwrap_or(4000)),
            cfg,
            driver,
            capability: AtomicU32::new(cap),
            tls_config: ArcSwapOption::new(tls_config),
            session_mgr,
            sysvar_ready,
            domain: ArcSwapOption::empty(),
            user_resource: RwLock::new(HashMap::new()),
            extra_connection_count: AtomicU32::new(0),
            health: Arc::new(AtomicBool::new(true)),
            in_shutdown_mode: AtomicBool::new(false),
            shutdown_waited: AtomicBool::new(false),
            shutdown_lock: RwLock::new(()),
            start_timestamp: AtomicI64::new(now_secs),
            concurrent_limiter: RwLock::new(TokenLimiter::new(token_limit)),
            shutdown_hook: ArcSwapOption::empty(),
            critical_error_hook: ArcSwapOption::empty(),
            conn_pool: ArcSwapOption::empty(),
            tcp_listener: Mutex::new(None),
            unix_listener: Mutex::new(None),
            listen_addr: RwLock::new(None),
            socket_path: RwLock::new(None),
            allow_ephemeral_port: AtomicBool::new(false),
            proxy_policy_override: RwLock::new(None),
            listener_cancel: CancellationToken::new(),
            bg_cancel: CancellationToken::new(),
            bg_tasks: tokio::sync::Mutex::new(Vec::new()),
            ready_tx,
            ready_rx,
            shadow_exec_config: RwLock::new(ShadowExecConfig::default()),
            shadow_compare_handler: ArcSwapOption::empty(),
        });
        register_statistics(
            Arc::clone(&s) as Arc<dyn tidb_sessionctx::variable::statusvar::Statistics>
        );
        Ok(s)
    }

    /// Configures opt-in `COM_SHADOW_EXEC (0xf8)` handling on this [`Server`].
    // glue: shadow-exec server configuration setter
    pub fn set_shadow_exec_config(&self, cfg: ShadowExecConfig) {
        *self.shadow_exec_config.write() = cfg;
    }

    /// Returns the active [`ShadowExecConfig`] for this [`Server`].
    // glue: shadow-exec server configuration accessor
    pub fn shadow_exec_config(&self) -> ShadowExecConfig {
        self.shadow_exec_config.read().clone()
    }

    /// Registers or clears the [`ShadowCompareHandler`] invoked for `COM_SHADOW_EXEC`.
    // glue: shadow comparator hook setter
    pub fn set_shadow_compare_handler(&self, handler: Option<Arc<dyn ShadowCompareHandler>>) {
        self.shadow_compare_handler.store(handler.map(Arc::new));
    }

    /// Returns the registered [`ShadowCompareHandler`], if any.
    // glue: shadow comparator hook accessor
    pub fn shadow_compare_handler(&self) -> Option<Arc<dyn ShadowCompareHandler>> {
        self.shadow_compare_handler
            .load()
            .as_deref()
            .map(Arc::clone)
    }

    /// Returns the immutable TiDB [`Config`] snapshot bound to this [`Server`].
    // glue: Config accessor for Server lifecycle listeners
    pub fn config(&self) -> &Config {
        &self.cfg
    }

    /// Returns whether cluster global sysvars have been loaded at least once.
    // glue: pre-bootstrap require_secure_transport readiness check
    pub fn is_sysvar_ready(&self) -> bool {
        self.sysvar_ready.load(Ordering::Acquire)
    }

    /// Enables port `0` ephemeral TCP listener binding (matching Go `RunInGoTest = true`).
    // glue: enables ephemeral port 0 binding in tests
    pub fn set_allow_ephemeral_port(&self, allow: bool) {
        self.allow_ephemeral_port.store(allow, Ordering::SeqCst);
    }

    /// Overrides the PROXY protocol policy constructed in `init_tidb_listener` (e.g., to use a
    /// sub-second header timeout in integration tests).
    // glue: PROXY protocol policy override for fast timeout tests
    pub fn set_proxy_policy_override(&self, policy: Option<ProxyProtocolPolicy>) {
        *self.proxy_policy_override.write() = policy;
    }

    /// Returns a watch receiver notified with `true` once `Run()` has bound listeners and set
    /// `health = true` (equivalent to Go `RunInGoTestChan`).
    // glue: readiness watch channel accessor
    pub fn ready_receiver(&self) -> watch::Receiver<bool> {
        self.ready_rx.clone()
    }

    /// Returns the shared `health` atomic flag for sharing with `poc-server/src/status.rs`.
    // glue: shared health Arc<AtomicBool> handle for /status HTTP 500 coordination
    pub fn health_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.health)
    }

    /// Attaches pre-bound TCP and/or Unix domain socket listeners (for `--port 0` tests or
    /// `poc-server` early bind) so [`Self::run`] serves them without re-binding.
    // glue: pre-bound listener attachment for poc-server and ephemeral-port tests
    pub fn attach_listeners(
        &self,
        tcp_listener: Option<TcpListener>,
        unix_listener: Option<(UnixListener, PathBuf)>,
    ) {
        if let Some(l) = tcp_listener {
            if let Ok(bound_addr) = l.local_addr() {
                self.port.store(bound_addr.port(), Ordering::SeqCst);
                *self.listen_addr.write() = Some(bound_addr);
            }
            *self.tcp_listener.lock() = Some((l, None));
        }
        if let Some((l, path)) = unix_listener {
            *self.socket_path.write() = Some(path);
            *self.unix_listener.lock() = Some((l, None));
        }
    }

    /// Runs accepted client connections on `pool`, which also chooses their runtime; without a
    /// pool they run on the runtime that accepts them.
    // glue: connection placement on ExecPool
    pub fn set_conn_pool(&self, pool: Option<ExecPool>) {
        self.conn_pool.store(pool.map(Arc::new));
    }

    /// Returns the server's bound Unix domain socket path, if listening on a Unix socket.
    // go: Server.Socket L2 (returns bound Unix socket path rather than raw net.Listener)
    pub fn socket(&self) -> Option<PathBuf> {
        self.socket_path.read().clone()
    }

    /// Returns the server's bound TCP listener address, if listening on TCP.
    // go: Server.Listener L2 (returns bound TCP SocketAddr rather than raw net.Listener)
    pub fn listener(&self) -> Option<SocketAddr> {
        *self.listen_addr.read()
    }

    /// Returns the server's TCP listener's bound network address.
    // go: Server.ListenAddr L1
    pub fn listen_addr(&self) -> Option<SocketAddr> {
        *self.listen_addr.read()
    }

    /// Toggles bits in the server's advertised MySQL capability bitmask (`^=`).
    // go: Server.BitwiseXorCapability L1
    pub fn bitwise_xor_capability(&self, capability: u32) {
        self.capability.fetch_xor(capability, Ordering::SeqCst);
    }

    /// Adds bits to the server's advertised MySQL capability bitmask (`|=`).
    // go: Server.BitwiseOrAssignCapability L1
    pub fn bitwise_or_assign_capability(&self, capability: u32) {
        self.capability.fetch_or(capability, Ordering::SeqCst);
    }

    /// Returns the current active connection count.
    // go: Server.ConnectionCount L1
    pub fn connection_count(&self) -> usize {
        self.session_mgr
            .client_count()
            .saturating_add(self.extra_connection_count.load(Ordering::SeqCst) as usize)
    }

    /// Acquires one statement-admission token and records `tidb_server_tokens` and
    /// `tidb_server_get_token_duration_seconds`.
    // go: Server.getToken L1
    pub async fn get_token(&self) -> Token {
        self.get_token_with_limiter().await.1
    }

    /// Acquires one statement-admission token alongside the [`TokenLimiter`] handle so the
    /// caller can release it directly without a second `concurrent_limiter` lock.
    // glue: avoids a second RwLock read on Server.concurrent_limiter at dispatch exit
    pub(crate) async fn get_token_with_limiter(&self) -> (TokenLimiter, Token) {
        let limiter = self.concurrent_limiter.read().clone();
        let start = Instant::now();
        let tok = limiter.get().await;
        tidb_metrics::token_acquired(start.elapsed());
        (limiter, tok)
    }

    /// Releases a statement-admission token and decrements `tidb_server_tokens`.
    // go: Server.releaseToken L1
    pub fn release_token(&self, token: Token) {
        let limiter = self.concurrent_limiter.read().clone();
        limiter.put(token);
        tidb_metrics::token_released();
    }

    /// Sets the server's domain hooks (PD connectivity, server ID, `SysProcTracker`).
    // go: Server.SetDomain L1
    pub fn set_domain(&self, dom: Option<Arc<dyn DomainHooks>>) {
        let tracker = dom.as_ref().and_then(|d| d.sys_proc_tracker());
        self.session_mgr.set_sys_proc_tracker(tracker);
        self.domain.store(dom.map(Arc::new));
    }

    /// Creates a new [`ClientConn`] from an accepted transport stream, applying TCP keepalive and
    /// nodelay options, generating a 20-byte salt, and incrementing `tidb_server_connections`.
    // go: Server.newConn L1
    pub fn new_conn(self: &Arc<Self>, stream: AcceptedStream) -> ClientConn {
        let conn_id = self.session_mgr.next_conn_id();
        let pp_enabled = !self.cfg.proxy_protocol.networks.is_empty();
        let mut socket_mover = None;
        let buf_conn = match stream {
            AcceptedStream::Tcp {
                stream: tcp_stream,
                proxy_policy,
            } => {
                let sock_ref = socket2::SockRef::from(&tcp_stream);
                if let Err(io_err) = sock_ref.set_keepalive(self.cfg.performance.tcp_keep_alive) {
                    let err = errors::new(io_err.to_string());
                    tidb_base::log_error!(
                        "failed to set tcp keep alive option",
                        "error" => &err,
                    );
                }
                if let Err(io_err) = tcp_stream.set_nodelay(self.cfg.performance.tcp_no_delay) {
                    let err = errors::new(io_err.to_string());
                    tidb_base::log_error!(
                        "failed to set tcp no delay option",
                        "error" => &err,
                    );
                }
                let remote = tcp_stream
                    .peer_addr()
                    .map(|a| a.to_string())
                    .unwrap_or_default();
                let local = tcp_stream
                    .local_addr()
                    .map(|a| a.to_string())
                    .unwrap_or_default();
                let addr_slot = ProxyAddrSlot::new(remote, local);
                let (r, w, mover) = crate::movable_socket::split(tcp_stream);
                socket_mover = Some(mover);
                let reader: crate::buffered_read_conn::DynRead = match proxy_policy {
                    Some(policy) => Box::new(LazyProxyProtocolReader::new(
                        Box::new(r),
                        Arc::clone(&addr_slot),
                        policy.fallbackable,
                    )),
                    None => Box::new(r),
                };
                BufferedReadConn::from_split_with_addr_slot(
                    reader,
                    Box::new(w),
                    addr_slot,
                    false,
                    None,
                )
            }
            AcceptedStream::Unix {
                stream: unix_stream,
                proxy_policy,
            } => {
                let uid = unix_stream.peer_cred().ok().map(|c| c.uid());
                let local = unix_stream
                    .local_addr()
                    .ok()
                    .and_then(|a| a.as_pathname().map(|p| p.to_string_lossy().into_owned()))
                    .unwrap_or_default();
                let addr_slot = ProxyAddrSlot::new(String::new(), local);
                let (r, w, mover) = crate::movable_socket::split(unix_stream);
                socket_mover = Some(mover);
                let reader: crate::buffered_read_conn::DynRead = match proxy_policy {
                    Some(policy) => Box::new(LazyProxyProtocolReader::new(
                        Box::new(r),
                        Arc::clone(&addr_slot),
                        policy.fallbackable,
                    )),
                    None => Box::new(r),
                };
                BufferedReadConn::from_split_with_addr_slot(
                    reader,
                    Box::new(w),
                    addr_slot,
                    true,
                    uid,
                )
            }
            AcceptedStream::Buffered(conn) => conn,
        };

        let mut cc = ClientConn::with_server(conn_id, Arc::clone(self), buf_conn);
        cc.set_pp_enabled(pp_enabled);
        cc.socket_mover = socket_mover;
        let ctrl = ConnControl::new(conn_id);
        cc.attach_conn_control(ctrl);
        tidb_metrics::connection_opened();
        cc
    }

    /// Initializes the TCP and/or Unix domain socket MySQL protocol listeners (with optional
    /// PROXY protocol v1/v2 wrapping) and emits Go's `#473` listen logs.
    // go: Server.initTiDBListener L1
    pub fn init_tidb_listener(&self) -> Result<(), Error> {
        let mut has_tcp = self.tcp_listener.lock().is_some();
        let mut has_unix = self.unix_listener.lock().is_some();
        let listeners_prebound = has_tcp || has_unix;

        if !listeners_prebound {
            if !self.cfg.host.is_empty()
                && (self.cfg.port != 0 || self.allow_ephemeral_port.load(Ordering::SeqCst))
            {
                let addr = join_host_port(&self.cfg.host, self.cfg.port);
                let listener =
                    bind_tcp_listener(&self.cfg.host, self.cfg.port, self.cfg.enable_tcp4_only)
                        .map_err(|e| errors::new(e.to_string()))?;
                let bound_addr = listener
                    .local_addr()
                    .map_err(|e| errors::new(e.to_string()))?;
                tidb_base::log_info!(
                    "server is running MySQL protocol",
                    "addr" => addr.as_str(),
                );
                if self.cfg.port == 0 {
                    self.port.store(bound_addr.port(), Ordering::SeqCst);
                }
                *self.listen_addr.write() = Some(bound_addr);
                *self.tcp_listener.lock() = Some((listener, None));
                has_tcp = true;
            }

            if !self.cfg.socket.is_empty() {
                cleanup_stale_socket(&self.cfg.socket)?;
                let unix_listener =
                    UnixListener::bind(&self.cfg.socket).map_err(|e| errors::new(e.to_string()))?;
                tidb_base::log_info!(
                    "server is running MySQL protocol",
                    "socket" => self.cfg.socket.as_str(),
                );
                *self.socket_path.write() = Some(PathBuf::from(&self.cfg.socket));
                *self.unix_listener.lock() = Some((unix_listener, None));
                has_unix = true;
            }
        }

        if !has_tcp && !has_unix {
            return Err(errors::new(
                "Server not configured to listen on either -socket or -host and -port",
            ));
        }

        let proxy_already_set = self
            .tcp_listener
            .lock()
            .as_ref()
            .is_some_and(|(_, p)| p.is_some())
            || self
                .unix_listener
                .lock()
                .as_ref()
                .is_some_and(|(_, p)| p.is_some());

        if !self.cfg.proxy_protocol.networks.is_empty() && !proxy_already_set {
            let policy = if let Some(ov) = self.proxy_policy_override.read().clone() {
                ov
            } else {
                match ProxyProtocolPolicy::new(
                    &self.cfg.proxy_protocol.networks,
                    self.cfg.proxy_protocol.header_timeout,
                    self.cfg.proxy_protocol.fallbackable,
                ) {
                    Ok(p) => p,
                    Err(e) => {
                        tidb_base::log_error!("ProxyProtocol networks parameter invalid");
                        return Err(errors::new(e.to_string()));
                    }
                }
            };
            if has_tcp {
                if let Some(slot) = self.tcp_listener.lock().as_mut() {
                    slot.1 = Some(policy);
                }
                tidb_base::log_info!(
                    "server is running MySQL protocol (through PROXY protocol)",
                    "host" => self.cfg.host.as_str(),
                );
            } else {
                if let Some(slot) = self.unix_listener.lock().as_mut() {
                    slot.1 = Some(policy);
                }
                tidb_base::log_info!(
                    "server is running MySQL protocol (through PROXY protocol)",
                    "socket" => self.cfg.socket.as_str(),
                );
            }
        }

        Ok(())
    }

    /// Exports `token-limit` and `max_connections` to `tidb_config_status{type}` and, on Linux,
    /// populates `tidb_server_memory_quota_bytes` matching Go v8.5.8 `cgmon.refreshCgroupMemory`
    /// (`min(cgroup::get_memory_limit(), virtual_memory().total)` when both reads succeed and
    /// the result is non-zero; otherwise leaves the gauge at `0`).
    // go: Server.reportConfig L1
    pub fn report_config(&self) {
        tidb_metrics::config_status_set("token-limit", self.cfg.token_limit as f64);
        tidb_metrics::config_status_set(
            "max_connections",
            f64::from(self.effective_max_connections()),
        );
        #[cfg(target_os = "linux")]
        {
            if let Some(mem_limit) = compute_memory_quota_bytes(
                tidb_memory::cgroup::get_memory_limit(),
                tidb_memory::meminfo::virtual_memory().map(|vmem| vmem.total),
            ) {
                tidb_metrics::memory_limit_set(mem_limit as f64);
            }
        }
    }

    /// Runs the MySQL protocol server: emits `server-start`, reports config metrics, binds TCP
    /// and/or Unix listeners, spawns accept loops, flips `health = true`, and runs until closed
    /// or a fatal listener error occurs.
    // go: Server.Run L2 (status HTTP/gRPC server startup belongs to D03.2 / poc-server; invokes tidb_executor::select::start matching Go cmd/tidb-server/main.go:321)
    pub async fn run(self: &Arc<Self>) -> Result<(), Error> {
        tidb_executor::select::start();
        tidb_metrics::server_event_start();
        self.report_config();

        // log-skip: Server.Run:444 status HTTP/gRPC startup belongs to D03.2 / poc-server
        // Go `pkg/server/server.go:449-455`: when `performance.force-init-stats` is true and a
        // domain is attached, wait for initial stats loading before binding MySQL listeners.
        if self.cfg.performance.force_init_stats
            && let Some(dom) = self.domain.load_full()
        {
            tokio::select! {
                () = dom.wait_init_stats_done() => {}
                () = self.listener_cancel.cancelled() => {
                    return Ok(());
                }
            }
        }

        if let Err(err) = self.init_tidb_listener() {
            let stack = tidb_base::errors::format_backtrace_string(
                &std::backtrace::Backtrace::force_capture(),
            );
            tidb_base::log_error!(
                "failed to create the server",
                "error" => &err,
                "stack" => stack.as_str(),
            );
            return Err(err);
        }

        let (err_tx, mut err_rx) = mpsc::channel::<Result<(), Error>>(2);
        let tcp_opt = self
            .tcp_listener
            .lock()
            .take()
            .map(|(listener, proxy_policy)| NetworkListener::Tcp {
                listener,
                proxy_policy,
            });
        let unix_opt = self
            .unix_listener
            .lock()
            .take()
            .map(|(listener, proxy_policy)| NetworkListener::Unix {
                listener,
                proxy_policy,
            });

        {
            let s = Arc::clone(self);
            let tx = err_tx.clone();
            tokio::spawn(async move {
                s.start_network_listener(tcp_opt, false, tx).await;
            });
        }
        {
            let s = Arc::clone(self);
            let tx = err_tx;
            tokio::spawn(async move {
                s.start_network_listener(unix_opt, true, tx).await;
            });
        }

        if !is_closed(&self.ready_rx) {
            let _ = self.ready_tx.send(true);
        }
        if !self.shutdown_waited.load(Ordering::SeqCst)
            && !self.in_shutdown_mode.load(Ordering::SeqCst)
        {
            self.health.store(true, Ordering::SeqCst);
        }

        let first = err_rx.recv().await.unwrap_or(Ok(()));
        first?;
        err_rx.recv().await.unwrap_or(Ok(()))
    }

    /// Runs the accept loop for one TCP or Unix domain socket listener.
    // go: Server.startNetworkListener L1
    pub(crate) async fn start_network_listener(
        self: Arc<Self>,
        listener: Option<NetworkListener>,
        is_unix_socket: bool,
        err_tx: mpsc::Sender<Result<(), Error>>,
    ) {
        let Some(listener) = listener else {
            let _ = err_tx.send(Ok(())).await;
            return;
        };

        loop {
            let accepted = match &listener {
                NetworkListener::Tcp {
                    listener: tcp,
                    proxy_policy,
                } => {
                    tokio::select! {
                        biased;
                        () = self.listener_cancel.cancelled() => {
                            let res = if self.in_shutdown_mode.load(Ordering::SeqCst) {
                                Ok(())
                            } else {
                                Err(errors::new("use of closed network connection"))
                            };
                            let _ = err_tx.send(res).await;
                            return;
                        }
                        res = tcp.accept() => {
                            match res {
                                Ok((stream, peer_addr)) => {
                                    let effective_policy = proxy_policy
                                        .as_ref()
                                        .filter(|policy| policy.check_peer(peer_addr.ip()))
                                        .cloned();
                                    Ok(AcceptedStream::Tcp {
                                        stream,
                                        proxy_policy: effective_policy,
                                    })
                                }
                                Err(io_err) => Err(io_err),
                            }
                        }
                    }
                }
                NetworkListener::Unix {
                    listener: unix,
                    proxy_policy,
                } => {
                    tokio::select! {
                        biased;
                        () = self.listener_cancel.cancelled() => {
                            let res = if self.in_shutdown_mode.load(Ordering::SeqCst) {
                                Ok(())
                            } else {
                                Err(errors::new("use of closed network connection"))
                            };
                            let _ = err_tx.send(res).await;
                            return;
                        }
                        res = unix.accept() => {
                            match res {
                                // Intentional divergence from Go (go-exception: Go pkg/server/server.go:526-530
                                // uses reflect to unwrap *net.UnixConn and panics when proxy-protocol.networks != "*";
                                // Rust reads SO_PEERCRED directly from UnixStream and honors go-proxyprotocol's
                                // checkAllowed rule by parsing PROXY headers on Unix sockets only when networks == "*").
                                Ok((stream, _)) => Ok(AcceptedStream::Unix {
                                    stream,
                                    proxy_policy: proxy_policy
                                        .as_ref()
                                        .filter(|policy| policy.allowed.is_allow_all())
                                        .cloned(),
                                }),
                                Err(io_err) => Err(io_err),
                            }
                        }
                    }
                }
            };

            let stream = match accepted {
                Ok(s) => s,
                Err(io_err) => {
                    if is_proxy_protocol_io_error(&io_err) {
                        let err = errors::new(io_err.to_string());
                        tidb_base::log_error!(
                            "PROXY protocol failed",
                            "error" => &err,
                        );
                        continue;
                    }
                    let err = errors::new(io_err.to_string());
                    tidb_base::log_error!("accept failed", "error" => &err);
                    let _ = err_tx.send(Err(err)).await;
                    return;
                }
            };

            tidb_base::log_debug!("accept new connection success");

            // On Unix sockets, verify SO_PEERCRED before spawning onConn (matching Go server.go:542-546).
            // log-skip: Server.startNetworkListener:536 statically typed UnixListener cannot yield non-Unix stream
            let unix_cred_uid = if is_unix_socket {
                if let AcceptedStream::Unix { ref stream, .. } = stream {
                    match stream.peer_cred() {
                        Ok(cred) => Some(cred.uid()),
                        Err(io_err) => {
                            let err = errors::new(io_err.to_string());
                            tidb_base::log_error!(
                                "Failed to get UNIX socket peer credentials",
                                "error" => &err,
                            );
                            let _ = err_tx.send(Ok(())).await;
                            return;
                        }
                    }
                } else {
                    None
                }
            } else {
                None
            };

            let placed = self
                .conn_pool
                .load_full()
                .map(|pool| (pool.place_connection(), pool));
            let stream = match &placed {
                Some((runtime, _)) => match stream.register_on(runtime) {
                    Ok(s) => s,
                    Err(io_err) => {
                        // Only this connection is lost; the listener is fine.
                        let err = errors::new(io_err.to_string());
                        // log-skip: Rust-only, moving a socket between runtimes has no Go counterpart
                        tidb_base::log_error!(
                            "failed to move a connection to its runtime",
                            "error" => &err,
                        );
                        continue;
                    }
                },
                None => stream,
            };

            let mut client_conn = self.new_conn(stream);
            if is_unix_socket {
                client_conn.is_unix_socket = true;
                client_conn.peer_host = "localhost".to_owned();
                client_conn.socket_cred_uid = unix_cred_uid;
            }

            if !client_conn.pp_enabled {
                // TODO(audit-plugin #448): Go calls s.checkAuditPlugin(clientConn) (plugin.PreAuth) at pkg/server/server.go:552
            }

            if self.is_lost_connection_to_pd() {
                tidb_base::log_warn!("reject connection due to lost connection to PD");
                if let Err(err) = client_conn.close() {
                    terror::log(Some(&err));
                }
                continue;
            }

            let server = Arc::clone(&self);
            let fut = async move {
                server.on_conn(client_conn).await;
            };
            if let Some((runtime, pool)) = placed {
                let name = if is_unix_socket {
                    "mysql-unix-conn"
                } else {
                    "mysql-conn"
                };
                pool.spawn_connection_on(&runtime, name, fut);
            } else {
                tokio::spawn(fut);
            }
        }
    }

    /// Step 1 of graceful shutdown: marks the node unhealthy (`/status` -> 500, `COM_PING` -> 1053)
    /// and waits `graceful-wait-before-shutdown` seconds for load balancers to drain stray traffic.
    // go: Server.startShutdown L1
    pub async fn start_shutdown(&self) {
        if !self.shutdown_waited.swap(true, Ordering::SeqCst) {
            tidb_base::log_info!("setting tidb-server to report unhealthy (shutting-down)");
            self.health.store(false, Ordering::SeqCst);
            let wait_secs = self.cfg.graceful_wait_before_shutdown;
            if wait_secs > 0 {
                let wait_time = Duration::from_secs(wait_secs as u64);
                tidb_base::log_info!(
                    "waiting for stray connections before starting shutdown process",
                    "waitTime" => wait_time,
                );
                tokio::time::sleep(wait_time).await;
            }
        } else {
            self.health.store(false, Ordering::SeqCst);
        }
    }

    /// Closes TCP/Unix listeners, cancels background tasks (auto-TLS rotation, JWKS refresh),
    /// awaits their completion, removes any bound Unix socket file, and emits `server-stop`.
    // go: Server.closeListener L1
    pub async fn close_listener(&self) {
        self.listener_cancel.cancel();
        let _ = self.tcp_listener.lock().take();
        let _ = self.unix_listener.lock().take();
        if let Some(sock_path) = self.socket_path.write().take()
            && Path::new(&sock_path).exists()
        {
            let _ = std::fs::remove_file(&sock_path);
        }
        self.bg_cancel.cancel();
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.bg_tasks.lock().await;
            std::mem::take(&mut *guard)
        };
        for handle in handles {
            let _ = handle.await;
        }
        tidb_metrics::server_event_stop();
    }

    /// Gracefully stops accepting new connections: runs [`Self::start_shutdown`], sets
    /// `in_shutdown_mode = true` under `shutdown_lock`, and runs [`Self::close_listener`].
    // go: Server.Close L2 (invokes tidb_executor::select::stop matching Go cmd/tidb-server/main.go:332)
    pub async fn close(&self) {
        self.start_shutdown().await;
        {
            let _guard = self.shutdown_lock.write();
            self.in_shutdown_mode.store(true, Ordering::SeqCst);
        }
        self.close_listener().await;
        tidb_executor::select::stop();
    }

    /// Registers an authenticated connection in the active client map, or closes it immediately
    /// if the server has entered shutdown mode.
    // go: Server.registerConn L1
    pub fn register_conn(&self, conn: &mut ClientConn) -> bool {
        let _guard = self.shutdown_lock.write();
        if self.in_shutdown_mode.load(Ordering::SeqCst) {
            tidb_base::log_info!("close connection directly when shutting down");
            if let Err(err) = close_conn(conn) {
                terror::log(Some(&err));
            }
            return false;
        }
        let ctrl = conn.ensure_conn_control();
        self.session_mgr.register_conn(ctrl);
        true
    }

    /// Runs the full connection lifecycle for one accepted client: `PeerHost` -> `handshake` ->
    /// `increaseUserConnectionsCount` -> `registerConn` -> `connectInfo` -> `Run` -> cleanup.
    // go: Server.onConn L2 (extension/audit plugin hooks deferred per #448)
    pub async fn on_conn(&self, mut conn: ClientConn) {
        if let Err(err) = conn.peer_host("", false) {
            tidb_base::log_error!(
                "get peer host failed",
                "conn" => conn.connection_id(),
                "error" => &err,
            );
            if let Err(close_err) = conn.close() {
                terror::log(Some(&close_err));
            }
            return;
        }

        // log-skip: Server.onConn:669 extension framework is deferred (#448)

        if let Err(err) = conn.handshake().await {
            let remote_addr = conn.remote_addr();
            let conn_id = conn.connection_id();
            // TODO(audit-plugin #448): Go calls plugin.ForeachPlugin(plugin.Audit, plugin.Reject, RejectReasonCtxValue) at pkg/server/server.go:688-695
            if is_eof_error(&err) {
                tidb_base::log_debug!(
                    "EOF",
                    "conn" => conn_id,
                    "remote addr" => remote_addr.as_str(),
                );
            } else if err.code() == errno::ErrConCount as isize {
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
            if let Err(close_err) = conn.close() {
                terror::log(Some(&close_err));
            }
            return;
        }

        let conn_id = conn.connection_id();
        let remote_addr = conn.remote_addr();
        tidb_base::log_debug!(
            "new connection",
            "conn" => conn_id,
            "remoteAddr" => remote_addr.as_str(),
        );

        // User connection limit is checked strictly AFTER handshake OK is flushed, before
        // registerConn (matching Go server.go:726-736): over-limit logs WARN and closes without
        // writing a 1203 wire ERR packet.
        if let Err(err) = conn.increase_user_connections_count() {
            tidb_base::log_warn!(
                "failed to increase the count of connections",
                "conn" => conn_id,
                "error" => &err,
                "remote addr" => remote_addr.as_str(),
            );
            if let Err(close_err) = conn.close() {
                terror::log(Some(&close_err));
            }
            tidb_base::log_debug!("connection closed", "conn" => conn_id);
            return;
        }

        if !self.register_conn(&mut conn) {
            conn.decrease_user_connection_count();
            if let Err(close_err) = conn.close() {
                terror::log(Some(&close_err));
            }
            tidb_base::log_debug!("connection closed", "conn" => conn_id);
            return;
        }

        let conn_info = conn.connect_info();
        let session_mgr = self.session_manager();
        if let Some(ctx) = conn.ctx.as_deref_mut() {
            ctx.set_session_manager(Some(session_mgr));
            ctx.set_connection_info(conn_info);
        }
        conn.sync_conn_control();

        // TODO(audit-plugin #448): Go calls plugin.ForeachPlugin(plugin.Audit, plugin.Connected, sessionVars.ConnectionInfo) at pkg/server/server.go:741-747

        conn.run().await;

        // TODO(audit-plugin #448): Go calls plugin.ForeachPlugin(plugin.Audit, plugin.Disconnect, sessionVars.ConnectionInfo) at pkg/server/server.go:755-765
        // log-skip: Server.onConn:761 audit plugin Disconnect hook is deferred (#448)

        conn.decrease_user_connection_count();
        if let Err(close_err) = conn.close() {
            terror::log(Some(&close_err));
        }
        tidb_base::log_debug!("connection closed", "conn" => conn_id);
    }

    /// Returns the active `instance.max-connections` limit: a per-server test override if set,
    /// otherwise the live global config updated by startup config and `SET GLOBAL max_connections`.
    // glue: live instance.max-connections lookup with per-server test override
    fn effective_max_connections(&self) -> u32 {
        let local = self.max_connections_override.load(Ordering::SeqCst);
        if local != NO_MAX_CONNECTIONS_OVERRIDE {
            local
        } else {
            tidb_base::config::get_global_config()
                .instance
                .max_connections
        }
    }

    /// Enforces `instance.max-connections` (`1040` `ErrConCount`), matching Go
    /// `Server.checkConnectionCount` (`pkg/server/server.go:810-824`).
    ///
    /// Reads live `tidb_base::config::get_global_config().instance.max_connections` (unless a
    /// test explicitly installed a per-`Server` override), matching Go where `SET GLOBAL
    /// max_connections` and `checkConnectionCount` share the same global config.
    // go: Server.checkConnectionCount L1
    pub fn check_connection_count(&self) -> Result<(), Error> {
        let max_conns = self.effective_max_connections();
        if max_conns == 0 {
            return Ok(());
        }
        if self.connection_count() >= max_conns as usize {
            tidb_base::log_error!(
                "too many connections",
                "max connections" => u64::from(max_conns),
                "error" => &*ErrConCount,
            );
            return Err(ErrConCount.clone());
        }
        Ok(())
    }

    /// Returns user-connection `ProcessInfo` map (excluding background system processes).
    // go: Server.getUserProcessList L1
    pub fn get_user_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        self.session_mgr.user_process_list()
    }

    /// Shows active user transactions for `INFORMATION_SCHEMA.TIDB_TRX` (excluding internal sessions).
    // go: Server.ShowTxnList L1
    pub fn show_txn_list(&self) -> Vec<TxnInfoSnapshot> {
        self.session_mgr.show_txn_list()
    }

    /// Updates a running process's TiDB CPU time (`ProcessCPUTimeUpdater`).
    // go: Server.UpdateProcessCPUTime L1
    pub fn update_process_cpu_time(&self, conn_id: u64, sql_id: u64, cpu_time: Duration) {
        self.session_mgr
            .update_process_cpu_time(conn_id, sql_id, cpu_time);
    }

    /// Returns connection attributes keyed by connection ID, optionally filtered by `user`.
    // go: Server.GetConAttrs L1
    pub fn get_con_attrs(
        &self,
        user: Option<&tidb_parser::auth::UserIdentity>,
    ) -> HashMap<u64, HashMap<String, String>> {
        self.session_mgr.get_con_attrs(user)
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

    /// Kills background system processes (such as auto-analyze) via `SysProcTracker`.
    // go: Server.KillSysProcesses L1
    pub fn kill_sys_processes(&self) {
        self.session_mgr.kill_sys_processes();
    }

    /// Drains all in-flight or in-transaction client connections up to `drain_wait`, then calls
    /// `KillAllConnections` and waits up to `cancel_wait` for remaining sessions to quit.
    // go: Server.DrainClients L1
    pub async fn drain_clients(&self, drain_wait: Duration, cancel_wait: Duration) {
        tidb_base::log_info!("start drain clients");

        let conns = self.session_mgr.snapshot_clients();
        let active: Vec<Arc<ConnControl>> = conns
            .into_iter()
            .filter(|c| {
                // Idle connections outside an explicit transaction do not block draining
                // (matching Go server.go:1031).
                !(c.status.load(Ordering::SeqCst) == CONN_STATUS_READING
                    && !c.in_txn.load(Ordering::SeqCst))
            })
            .collect();

        let (done_tx, mut done_rx) = watch::channel(false);
        let waiter = tokio::spawn(async move {
            for conn in active {
                conn.wait_quit().await;
            }
            let _ = done_tx.send(true);
        });

        let timed_out = tokio::time::timeout(drain_wait, done_rx.wait_for(|&v| v))
            .await
            .is_err();
        if timed_out {
            tidb_base::log_info!("timeout waiting all sessions quit");
        } else {
            tidb_base::log_info!("all sessions quit in drain wait time");
        }

        self.session_mgr.kill_all_connections();

        if !*done_rx.borrow()
            && tokio::time::timeout(cancel_wait, done_rx.wait_for(|&v| v))
                .await
                .is_err()
        {
            tidb_base::log_warn!("some sessions do not quit in cancel wait time");
        }
        waiter.abort();
    }

    /// Registers an internal session and updates `tidb_server_internal_sessions`.
    // go: Server.StoreInternalSession L1
    pub fn store_internal_session(&self, se: Arc<dyn InternalSession>) {
        self.session_mgr.store_internal_session(se);
    }

    /// Returns whether `se_id` is registered as an internal session.
    // go: Server.ContainsInternalSession L1
    pub fn contains_internal_session(&self, se_id: usize) -> bool {
        self.session_mgr.contains_internal_session(se_id)
    }

    /// Removes an internal session and updates `tidb_server_internal_sessions`.
    // go: Server.DeleteInternalSession L1
    pub fn delete_internal_session(&self, se_id: usize) {
        self.session_mgr.delete_internal_session(se_id);
    }

    /// Returns all non-zero `start_ts` values held by active internal sessions.
    // go: Server.GetInternalSessionStartTSList L1
    pub fn get_internal_session_start_ts_list(&self) -> Vec<u64> {
        self.session_mgr.get_internal_session_start_ts_list()
    }

    /// Removes DDL jobs blocked by active session metadata locks from `job2ver`.
    // go: Server.CheckOldRunningTxn L1
    pub fn check_old_running_txn(
        &self,
        job2ver: &mut HashMap<i64, i64>,
        job2ids: &HashMap<i64, String>,
    ) {
        self.session_mgr.check_old_running_txn(job2ver, job2ids);
    }

    /// Kills all client connections not running `FLASHBACK CLUSTER TO TIMESTAMP`.
    // go: Server.KillNonFlashbackClusterConn L1
    pub fn kill_non_flashback_cluster_conn(&self) {
        self.session_mgr.kill_non_flashback_cluster_conn();
    }

    /// Returns whether the server has lost connectivity to PD (via `DomainHooks` or `SessionManager`).
    // glue: PD connectivity check combining DomainHooks and ServerSessionManager
    pub fn is_lost_connection_to_pd(&self) -> bool {
        if let Some(dom) = self.domain.load_full()
            && dom.is_lost_connection_to_pd()
        {
            return true;
        }
        self.session_mgr.is_lost_connection_to_pd()
    }

    /// Returns the shared per-user connection counter map for `user_connections.rs`.
    // glue: user_resource map accessor for user_connections.rs
    pub(crate) fn user_resource_map(&self) -> &RwLock<HashMap<String, UserResourceLimits>> {
        &self.user_resource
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

    /// Returns the concrete [`ServerSessionManager`] handle.
    // glue: concrete ServerSessionManager accessor
    pub fn server_session_manager(&self) -> &Arc<ServerSessionManager> {
        &self.session_mgr
    }

    /// Installs a per-`Server` override for `instance.max-connections` (`0` = unlimited).
    // glue: max_connections setter
    pub fn set_max_connections(&self, max_conns: u32) {
        self.max_connections_override
            .store(max_conns, Ordering::SeqCst);
    }

    /// Sets an additional active-connection count for connection-limit testing.
    // glue: active connection count test helper
    pub fn set_extra_connection_count(&self, count: u32) {
        self.extra_connection_count.store(count, Ordering::SeqCst);
    }
}

/// Removes a stale Unix domain socket file at `socket` before binding, refusing to overwrite
/// non-socket files or actively listening Unix sockets (Go `pkg/server/server.go:386-407`).
// go: cleanupStaleSocket L1
pub fn cleanup_stale_socket(socket: &str) -> Result<(), Error> {
    let meta = match std::fs::symlink_metadata(socket) {
        Ok(m) => m,
        Err(_) => return Ok(()),
    };

    if !meta.file_type().is_socket() {
        return Err(errors::new(format!(
            "the specified socket file {socket} is a {:?} instead of a socket file",
            meta.file_type()
        )));
    }

    if StdUnixStream::connect(socket).is_ok() {
        return Err(errors::new(format!(
            "unix socket {socket} exists and is functional, not removing it"
        )));
    }

    if let Err(err) = std::fs::remove_file(socket) {
        return Err(errors::new(format!(
            "failed to cleanup stale Unix socket file {socket}: {err}"
        )));
    }

    Ok(())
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

/// Sets the global `txn_scope` system variable from `EnableLocalTxn` and config
/// (Go `pkg/server/server.go:417-427`).
// go: setTxnScope L1
pub fn set_txn_scope() {
    let scope = if !EnableLocalTxn.load(Ordering::SeqCst)
        || tidb_base::config::get_txn_scope_from_config() == tidb_kv::txn_scope_var::GlobalTxnScope
    {
        tidb_kv::txn_scope_var::GlobalTxnScope
    } else {
        tidb_kv::txn_scope_var::LocalTxnScope
    };
    tidb_sessionctx::variable::set_sys_var("txn_scope", scope);
}

/// Reports whether a server readiness watch channel has already signaled `true`
/// (Go `pkg/server/server.go:478-486` `isClosed`).
// go: isClosed L2 (checks watch::Receiver<bool> readiness instead of Go chan struct{})
pub fn is_closed(ch: &watch::Receiver<bool>) -> bool {
    *ch.borrow()
}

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

impl ClientConn {
    /// Builds a [`ConnectionInfo`] snapshot for audit/session inspection, matching Go
    /// `pkg/server/server.go:771-808` (`clientConn.connectInfo`).
    // go: clientConn.connectInfo L1
    pub fn connect_info(&self) -> ConnectionInfo {
        init();
        let env = SERVER_ENV_INFO.get();
        let (conn_type, ssl_version) = if self.is_unix_socket {
            (ConnTypeUnixSocket.to_owned(), String::new())
        } else if let Some(tls) = self.tls_state.as_ref() {
            let ver = match tls.version {
                tidb_base::tls::TLS_VERSION_12 => "TLSv1.2".to_owned(),
                tidb_base::tls::TLS_VERSION_13 => "TLSv1.3".to_owned(),
                other => format!("Unknown TLS version: {other}"),
            };
            (ConnTypeTLS.to_owned(), ver)
        } else {
            (ConnTypeSocket.to_owned(), String::new())
        };
        let global_cfg = tidb_base::config::get_global_config();
        ConnectionInfo {
            connection_id: self.connection_id,
            connection_type: conn_type,
            host: self.peer_host.clone(),
            client_ip: self.peer_host.clone(),
            client_port: self.peer_port.clone(),
            server_id: 1,
            server_ip: self.server_host.clone(),
            server_port: i64::from(self.server.as_ref().map_or(4000, |s| s.port())),
            duration: 0.0,
            user: self.user.clone(),
            server_os_login_user: env.map(|e| e.os_user.clone()).unwrap_or_default(),
            os_version: env.map(|e| e.os_version.clone()).unwrap_or_default(),
            client_version: String::new(),
            server_version: tidb_log::release_version(&global_cfg),
            ssl_version,
            pid: env.map_or_else(|| i64::from(std::process::id()), |e| e.pid),
            db: self.dbname(),
            auth_method: self.auth_plugin.clone(),
            attributes: self.attrs.clone(),
        }
    }
}

impl tidb_observe::topsql::collector::ProcessCpuTimeUpdater for Server {
    // glue: wire Server into Top SQL ProcessCpuTimeUpdater (D14.3)
    fn update_process_cpu_time(&self, conn_id: u64, sql_id: u64, cpu_time: Duration) {
        Server::update_process_cpu_time(self, conn_id, sql_id, cpu_time);
    }
}

/// Computes the value to publish to `tidb_server_memory_quota_bytes`, matching Go v8.5.8
/// `cgmon.refreshCgroupMemory` (`pkg/util/cgmon/cgmon.go:141-159`).
///
/// Returns `Some(min(cgroup_limit, vmem_total))` only when both reads succeed and the resulting
/// limit is non-zero; otherwise returns `None` so the gauge remains at its initial `0`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn compute_memory_quota_bytes<E1, E2>(
    cgroup_limit: Result<u64, E1>,
    vmem_total: Result<u64, E2>,
) -> Option<u64> {
    let cg_limit = cgroup_limit.ok()?;
    let total = vmem_total.ok()?;
    let limit = cg_limit.min(total);
    (limit != 0).then_some(limit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use tidb_base::tls::TlsConnectionState;
    use tidb_sessionctx::variable::statusvar::{
        Statistics, get_status_vars, unregister_statistics,
    };

    struct DummyDriver;

    #[async_trait]
    impl IDriver for DummyDriver {
        async fn open_ctx(
            &self,
            _conn_id: u64,
            _capability: u32,
            _collation: u8,
            _dbname: &str,
            _tls_state: Option<Arc<TlsConnectionState>>,
        ) -> Result<Box<dyn crate::driver::QueryCtx>, Error> {
            Err(tidb_base::errors::new("unused"))
        }
    }

    #[test]
    fn new_with_config_and_sysvar_ready_registers_server_status_vars() {
        let srv = Server::new_with_config_and_sysvar_ready(
            Config::default(),
            Arc::new(DummyDriver),
            ServerSessionManager::new_standalone(),
            None,
            Arc::new(AtomicBool::new(true)),
        )
        .expect("default config must be accepted");
        let vars = get_status_vars(None).expect("get_status_vars");
        assert!(
            vars.contains_key(crate::stat::UP_TIME),
            "SHOW STATUS must include Uptime after Server::new_with_config_and_sysvar_ready"
        );
        assert!(
            vars.contains_key(crate::stat::SERVER_NOT_AFTER),
            "SHOW STATUS must include Ssl_server_not_after"
        );
        assert!(
            vars.contains_key(crate::stat::SERVER_NOT_BEFORE),
            "SHOW STATUS must include Ssl_server_not_before"
        );
        let stat_arc: Arc<dyn Statistics> = srv;
        unregister_statistics(&stat_arc);
    }

    /// A connection placed on another runtime must not depend on the runtime that accepted it:
    /// its commands would wake it from there.
    #[test]
    fn a_placed_socket_leaves_the_runtime_that_accepted_it() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let one = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap()
        };
        let (acceptor, session, client) = (one(), one(), one());
        let path = std::env::temp_dir().join(format!("tidb-rs-placed-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let to = session.handle().clone();
        let (tcp, mut tcp_peer, unix, mut unix_peer) = acceptor.block_on(async {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = l.local_addr().unwrap();
            let peer = client.spawn(async move { TcpStream::connect(addr).await.unwrap() });
            let (stream, _) = l.accept().await.unwrap();
            let tcp = AcceptedStream::Tcp {
                stream,
                proxy_policy: None,
            };
            let ul = UnixListener::bind(&path).unwrap();
            let p = path.clone();
            let upeer = client.spawn(async move { UnixStream::connect(p).await.unwrap() });
            let (stream, _) = ul.accept().await.unwrap();
            let unix = AcceptedStream::Unix {
                stream,
                proxy_policy: None,
            };
            (
                tcp.register_on(&to).unwrap(),
                peer.await.unwrap(),
                unix.register_on(&to).unwrap(),
                upeer.await.unwrap(),
            )
        });
        let _ = std::fs::remove_file(&path);
        drop(acceptor);
        let (
            AcceptedStream::Tcp {
                stream: mut tcp, ..
            },
            AcceptedStream::Unix {
                stream: mut unix, ..
            },
        ) = (tcp, unix)
        else {
            panic!("the kind of the stream changed");
        };
        let reads = session.spawn(async move {
            let mut b = [0; 2];
            tcp.read_exact(&mut b[..1]).await.unwrap();
            unix.read_exact(&mut b[1..]).await.unwrap();
            b
        });
        client.block_on(async {
            tcp_peer.write_all(b"t").await.unwrap();
            unix_peer.write_all(b"u").await.unwrap();
        });
        assert_eq!(&session.block_on(reads).unwrap(), b"tu");
    }

    #[test]
    fn new_server_rejects_enable_sem_true() {
        let mut cfg = Config::default();
        cfg.security.enable_sem = true;
        let err = Server::new_server(
            cfg,
            Arc::new(DummyDriver),
            ServerSessionManager::new_standalone(),
            None,
        )
        .err()
        .expect("Server::new_server must fail closed when security.enable-sem = true");
        assert!(
            err.to_string().contains("security.enable-sem")
                && err.to_string().contains("enable-sem = false"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn new_with_config_and_sysvar_ready_rejects_enable_sem_true() {
        let mut cfg = Config::default();
        cfg.security.enable_sem = true;
        let err = Server::new_with_config_and_sysvar_ready(
            cfg,
            Arc::new(DummyDriver),
            ServerSessionManager::new_standalone(),
            None,
            Arc::new(AtomicBool::new(true)),
        )
        .err()
        .expect(
            "Server::new_with_config_and_sysvar_ready must fail closed when security.enable-sem = true",
        );
        assert!(
            err.to_string().contains("security.enable-sem")
                && err.to_string().contains("enable-sem = false"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn compute_memory_quota_bytes_matches_go_v858_cgmon() {
        const GIB: u64 = 1024 * 1024 * 1024;
        // Capped by cgroup limit (cg < host).
        assert_eq!(
            compute_memory_quota_bytes::<&str, &str>(Ok(4 * GIB), Ok(16 * GIB)),
            Some(4 * GIB)
        );
        // Uncapped ("max" -> huge cgroup limit, cg > host -> host total).
        assert_eq!(
            compute_memory_quota_bytes::<&str, &str>(Ok(u64::MAX), Ok(16 * GIB)),
            Some(16 * GIB)
        );
        // Read failures leave the gauge unset (0), never falling back to host memory.
        assert_eq!(
            compute_memory_quota_bytes::<&str, &str>(Err("no cgroup"), Ok(16 * GIB)),
            None
        );
        assert_eq!(
            compute_memory_quota_bytes::<&str, &str>(Ok(4 * GIB), Err("meminfo failed")),
            None
        );
        // Zero limit equals Go cgmon initial lastMemoryLimit (0) and leaves the gauge unset.
        assert_eq!(
            compute_memory_quota_bytes::<&str, &str>(Ok(0), Ok(16 * GIB)),
            None
        );
        assert_eq!(
            compute_memory_quota_bytes::<&str, &str>(Ok(4 * GIB), Ok(0)),
            None
        );
    }
}
