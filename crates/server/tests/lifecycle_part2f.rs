//! End-to-end D03.1 Part 2f integration tests:
//! - TCP listener (dual-stack & `enable-tcp4-only`, `tcp-keep-alive`, `tcp-no-delay`),
//! - Unix domain socket (`cleanupStaleSocket` + `SO_PEERCRED` + `auth_socket` login),
//! - PROXY protocol v1 & v2 (parsing, timeout, fallbackable vs non-fallbackable, untrusted source),
//! - `max_connections` (`1040` across all 3 checkpoints + `onConn` double-write),
//! - `max_user_connections` (`user.String()` key, first connection admitted, over-limit disconnects
//!   cleanly after handshake OK without `1203` wire packet, decrement on close),
//! - Graceful shutdown (`health` -> `/status` & `COM_PING 1053`, listener stop, `DrainClients`
//!   waiting for in-flight query while skipping idle clients, `KillAllConnections`),
//! - `SessionManager` hooks (`ShowTxnList`, `UpdateProcessCPUTime`, `GetConAttrs`,
//!   `Store/Contains/DeleteInternalSession`, `GetInternalSessionStartTSList`, `CheckOldRunningTxn`,
//!   `KillNonFlashbackClusterConn`, `KillSysProcesses`, PD lost-connection rejection),
//! - Server Prometheus metrics (`tidb_server_event_total`, `tidb_config_status`,
//!   `tidb_server_internal_sessions`).

use std::any::Any;
use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::RwLock;
use tidb_base::config::Config;
use tidb_base::contextutil::SQLWarn;
use tidb_base::tls::TlsConnectionState;
use tidb_base::{Error, errno, errors, mysql};
use tidb_execdetails::ppcpuusage::SQLCPUUsages;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::proxy_protocol::{ProxyProtocolPolicy, encode_v2_header_tcp4};
use tidb_server::server::{DomainHooks, Server, cleanup_stale_socket};
use tidb_server::session_mgr::{ServerSessionManager, SysProcTracker};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager, TxnInfoSnapshot};
use tidb_sessionctx::variable::session_state::RelatedTableForMDL;
use tidb_sessionctx::variable::tidb_vars::MaxUserConnectionsValue;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpStream, UnixListener, UnixStream};
use tokio::sync::Notify;

static USER_CONN_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static GLOBAL_METRICS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The tests with connections on an `ExecPool`: one of them counts such connections.
static POOL_CONN_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

fn unique_temp_path(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "tidb-rs-part2f-{tag}-{}-{n}.sock",
        std::process::id()
    ))
}

// ---------------------------------------------------------------------------
// Wire protocol test helpers
// ---------------------------------------------------------------------------

async fn read_mysql_packet<R: AsyncRead + Unpin>(r: &mut R) -> std::io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    r.read_exact(&mut hdr).await?;
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let seq = hdr[3];
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload).await?;
    Ok((seq, payload))
}

async fn write_mysql_packet<W: AsyncWrite + Unpin>(
    w: &mut W,
    seq: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ];
    w.write_all(&hdr).await?;
    w.write_all(payload).await?;
    w.flush().await
}

fn build_handshake_response(user: &str, auth_plugin: &str, attrs: &[(&str, &str)]) -> Vec<u8> {
    let mut cap = mysql::ClientProtocol41
        | mysql::ClientSecureConnection
        | mysql::ClientPluginAuth
        | mysql::ClientDeprecateEOF;
    if !attrs.is_empty() {
        cap |= mysql::ClientConnectAtts;
    }
    let mut body = Vec::new();
    body.extend_from_slice(&cap.to_le_bytes());
    body.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
    body.push(mysql::DefaultCollationID as u8);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    body.push(0); // empty auth response
    body.extend_from_slice(auth_plugin.as_bytes());
    body.push(0);
    if !attrs.is_empty() {
        let mut attr_buf = Vec::new();
        for (k, v) in attrs {
            attr_buf.push(k.len() as u8);
            attr_buf.extend_from_slice(k.as_bytes());
            attr_buf.push(v.len() as u8);
            attr_buf.extend_from_slice(v.as_bytes());
        }
        body.push(attr_buf.len() as u8);
        body.extend_from_slice(&attr_buf);
    }
    body
}

fn err_code_from_packet(payload: &[u8]) -> u16 {
    assert_eq!(
        payload[0],
        mysql::ErrHeader,
        "expected ERR packet, got {payload:?}"
    );
    u16::from_le_bytes([payload[1], payload[2]])
}

async fn perform_handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    user: &str,
    auth_plugin: &str,
    attrs: &[(&str, &str)],
) -> std::io::Result<Vec<u8>> {
    let (seq, greeting) = read_mysql_packet(stream).await?;
    if greeting[0] == mysql::ErrHeader {
        return Ok(greeting);
    }
    assert_eq!(seq, 0);
    assert_eq!(greeting[0], 10);
    let resp = build_handshake_response(user, auth_plugin, attrs);
    write_mysql_packet(stream, 1, &resp).await?;
    let (_seq, reply) = read_mysql_packet(stream).await?;
    Ok(reply)
}

// ---------------------------------------------------------------------------
// Configurable lifecycle TestDriver / TestCtx
// ---------------------------------------------------------------------------

struct LifecycleDriver {
    priv_handle: Arc<PrivHandle>,
    slow_query_gate: Arc<Notify>,
    slow_query_started: Arc<Notify>,
    in_txn_default: AtomicBool,
    /// Connection id and thread name of every `select 'thread'`.
    stmt_threads: Arc<RwLock<Vec<(u64, String)>>>,
}

impl LifecycleDriver {
    fn new(mp: MySQLPrivilege) -> Arc<Self> {
        Arc::new(Self {
            priv_handle: Arc::new(PrivHandle::new(mp)),
            slow_query_gate: Arc::new(Notify::new()),
            slow_query_started: Arc::new(Notify::new()),
            in_txn_default: AtomicBool::new(false),
            stmt_threads: Arc::default(),
        })
    }
}

struct LifecycleCtx {
    driver: Arc<LifecycleDriver>,
    conn_id: u64,
    user: Option<UserIdentity>,
    killer: Arc<SqlKiller>,
    in_txn: bool,
    cpu_usages: Arc<SQLCPUUsages>,
    mdl_tables: Option<RelatedTableForMDL>,
    start_ts: u64,
    db: String,
    port: String,
}

#[async_trait]
impl IDriver for LifecycleDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        _capability: u32,
        _collation: u8,
        dbname: &str,
        _tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        Ok(Box::new(LifecycleCtx {
            driver: Arc::new(LifecycleDriver {
                priv_handle: Arc::clone(&self.priv_handle),
                slow_query_gate: Arc::clone(&self.slow_query_gate),
                slow_query_started: Arc::clone(&self.slow_query_started),
                in_txn_default: AtomicBool::new(self.in_txn_default.load(Ordering::SeqCst)),
                stmt_threads: Arc::clone(&self.stmt_threads),
            }),
            conn_id,
            user: None,
            killer: SqlKiller::new(),
            in_txn: self.in_txn_default.load(Ordering::SeqCst),
            cpu_usages: Arc::new(SQLCPUUsages::default()),
            mdl_tables: None,
            start_ts: 0,
            db: dbname.to_owned(),
            port: String::new(),
        }))
    }
}

#[async_trait]
impl QueryCtx for LifecycleCtx {
    fn status(&self) -> u16 {
        let mut s = mysql::ServerStatusAutocommit;
        if self.in_txn {
            s |= mysql::ServerStatusInTrans;
        }
        s
    }
    fn last_message(&self) -> String {
        String::new()
    }
    fn affected_rows(&self) -> u64 {
        0
    }
    fn last_insert_id(&self) -> u64 {
        0
    }
    fn warnings(&self) -> Vec<SQLWarn> {
        Vec::new()
    }
    fn warning_count(&self) -> u16 {
        0
    }
    fn max_allowed_packet(&self) -> u64 {
        64 * 1024 * 1024
    }
    fn connection_id(&self) -> u64 {
        self.conn_id
    }
    fn session_alias(&self) -> String {
        String::new()
    }
    fn enable_redact_log(&self) -> String {
        "OFF".to_owned()
    }
    fn set_connection_status(&mut self, _status: i32) {}
    fn add_in_packet_bytes(&self, _bytes: u64) {}
    fn add_out_packet_bytes(&self, _bytes: u64) {}
    fn get_character_set_results(&mut self) -> Result<String, Error> {
        Ok("utf8mb4".to_owned())
    }
    fn get_character_set_client(&mut self) -> Result<String, Error> {
        Ok("utf8mb4".to_owned())
    }
    fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
        match name {
            "default_authentication_plugin" => Ok(mysql::AuthNativePassword.to_owned()),
            _ => Ok(String::new()),
        }
    }
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.driver.priv_handle));
        up.match_identity(user, host, true)
            .ok_or_else(|| errors::new("user not found"))
    }
    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.driver.priv_handle));
        up.get_auth_plugin_for_connection(auth_user, auth_host)
    }
    fn get_user_resources(&self, auth_user: &str, auth_host: &str) -> Result<i64, Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.driver.priv_handle));
        up.get_user_resources(auth_user, auth_host)
    }
    async fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        let mut up = UserPrivileges::new("", "", Arc::clone(&self.driver.priv_handle));
        let (auth_user, auth_host) = up
            .match_identity(&user.username, &user.hostname, true)
            .ok_or_else(|| {
                tidb_server::err::ErrAccessDenied.fast_gen_by_args(tidb_base::go_args!(
                    user.username.clone(),
                    user.hostname.clone(),
                    if auth_data.is_empty() { "NO" } else { "YES" }
                ))
            })?;
        up.connection_verification_async(
            user,
            &auth_user,
            &auth_host,
            auth_data,
            salt,
            None,
            is_unix_socket,
            None,
        )
        .await?;
        let mut bound = user.clone();
        bound.auth_username = auth_user;
        bound.auth_hostname = auth_host;
        self.user = Some(bound);
        Ok(())
    }
    fn auth_without_verification(&mut self, user: &UserIdentity) -> bool {
        self.user = Some(user.clone());
        true
    }
    fn set_port(&mut self, port: &str) {
        self.port = port.to_owned();
    }
    fn set_compression_level(&mut self, _level: i32) {}
    fn set_compression_algorithm(&mut self, _alg: isize) {}
    fn has_connection_admin_priv(&self) -> bool {
        true
    }
    fn set_client_capability(&mut self, _capability: u32) {}
    fn set_collation(&mut self, _co_id: i32) -> Result<(), Error> {
        Ok(())
    }
    fn set_session_manager(&mut self, _sm: Option<Arc<dyn SessionManager>>) {}
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        Some(Arc::new(ProcessInfo {
            id: self.conn_id,
            user: self
                .user
                .as_ref()
                .map(|u| u.username.clone())
                .unwrap_or_default(),
            host: self
                .user
                .as_ref()
                .map(|u| u.hostname.clone())
                .unwrap_or_default(),
            port: self.port.clone(),
            db: self.db.clone(),
            cur_txn_start_ts: self.start_ts,
            sql_cpu_usage: Some(Arc::clone(&self.cpu_usages)),
            ..Default::default()
        }))
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    // As the production driver does: a running statement notices that its client is gone.
    fn check_connection_alive_during_execute(&self) -> bool {
        true
    }
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }
    fn in_txn(&self) -> bool {
        self.in_txn
    }
    fn sql_cpu_usages(&self) -> Option<Arc<SQLCPUUsages>> {
        Some(Arc::clone(&self.cpu_usages))
    }
    fn txn_info_snapshot(&self) -> Option<TxnInfoSnapshot> {
        if self.start_ts == 0 {
            return None;
        }
        Some(TxnInfoSnapshot {
            connection_id: self.conn_id,
            username: self
                .user
                .as_ref()
                .map(|u| u.username.clone())
                .unwrap_or_default(),
            current_db: self.db.clone(),
            start_ts: self.start_ts,
            state: "Normal".to_owned(),
            current_sql_digest: "deadbeef".to_owned(),
            process_info: self.show_process(),
            ..TxnInfoSnapshot::default()
        })
    }
    fn related_table_for_mdl(&self) -> Option<RelatedTableForMDL> {
        self.mdl_tables.clone()
    }
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let out = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .map_err(|e| errors::new(format!("{e:?}")))?;
        let stmts = out
            .stmts
            .into_iter()
            .map(|s| QueryStmt::from_utf8(Box::new(s), sql.to_owned()))
            .collect();
        Ok((stmts, Vec::new()))
    }
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        let lower = stmt.raw_sql.trim().to_ascii_lowercase();
        if lower == "select 'wait_gate'" {
            self.driver.slow_query_started.notify_one();
            self.driver.slow_query_gate.notified().await;
            return Ok(None);
        }
        if lower == "select 'thread'" {
            let thread = std::thread::current().name().unwrap_or_default().to_owned();
            self.driver
                .stmt_threads
                .write()
                .push((self.conn_id, thread));
            return Ok(None);
        }
        if lower == "select 'compute'" {
            // Computes until it is stopped, and says where it runs.
            loop {
                let thread = std::thread::current().name().unwrap_or_default().to_owned();
                let last = self.driver.stmt_threads.read().last().map(|t| t.1.clone());
                if last.as_ref() != Some(&thread) {
                    self.driver
                        .stmt_threads
                        .write()
                        .push((self.conn_id, thread));
                }
                self.killer.handle_signal()?;
                tidb_runtime::checkpoint(&()).await.ok();
            }
        }
        if lower == "begin" {
            self.in_txn = true;
            self.start_ts = 445566;
            return Ok(None);
        }
        if lower == "commit" {
            self.in_txn = false;
            self.start_ts = 0;
            return Ok(None);
        }
        Ok(None)
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

fn default_privs() -> MySQLPrivilege {
    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "root", tidb_base::mysql::AllPrivMask));
    mp
}

async fn start_server(
    cfg: Config,
    driver: Arc<LifecycleDriver>,
    mgr: Arc<ServerSessionManager>,
    policy_override: Option<ProxyProtocolPolicy>,
) -> (Arc<Server>, tokio::task::JoinHandle<Result<(), Error>>) {
    let srv = Server::new_server(cfg, driver, mgr, None).expect("NewServer");
    srv.set_allow_ephemeral_port(true);
    if let Some(p) = policy_override {
        srv.set_proxy_policy_override(Some(p));
    }
    let mut ready = srv.ready_receiver();
    let s = Arc::clone(&srv);
    let handle = tokio::spawn(async move { s.run().await });
    ready
        .wait_for(|&v| v)
        .await
        .expect("server should become ready");
    (srv, handle)
}

// ---------------------------------------------------------------------------
// 1. TCP dual-stack, enable-tcp4-only, capability bit ops, and server metrics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tcp_dual_stack_tcp4_only_and_server_metrics() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    let start_before = tidb_metrics::server_event_start_total();
    let stop_before = tidb_metrics::server_event_stop_total();

    // Dual-stack wildcard 0.0.0.0 with ephemeral port 0.
    let mut cfg = Config {
        host: "0.0.0.0".to_owned(),
        port: 0,
        token_limit: 777,
        ..Config::default()
    };
    cfg.instance.max_connections = 42;

    let mgr = ServerSessionManager::new_standalone();
    let driver = LifecycleDriver::new(default_privs());
    let (srv, handle) = start_server(cfg, driver, mgr, None).await;

    let bound = srv.listen_addr().expect("TCP listener bound");
    assert_eq!(srv.listener(), Some(bound));
    assert!(srv.socket().is_none());
    assert!(srv.is_healthy());
    assert!(tidb_metrics::server_event_start_total() > start_before);
    assert_eq!(tidb_metrics::config_status("token-limit"), 777.0);
    assert_eq!(tidb_metrics::config_status("max_connections"), 42.0);

    // Capability bitwise helpers.
    let cap0 = srv.capability();
    srv.bitwise_xor_capability(mysql::ClientCompress);
    assert_eq!(srv.capability(), cap0 ^ mysql::ClientCompress);
    srv.bitwise_or_assign_capability(mysql::ClientCompress);
    assert_eq!(srv.capability(), cap0);

    // Connect over IPv4 loopback to the dual-stack listener.
    let mut stream = TcpStream::connect(("127.0.0.1", bound.port()))
        .await
        .expect("IPv4 connect");
    let reply = perform_handshake(&mut stream, "root", mysql::AuthNativePassword, &[])
        .await
        .expect("handshake");
    assert_eq!(reply[0], mysql::OKHeader);
    write_mysql_packet(&mut stream, 0, &[mysql::ComPing])
        .await
        .unwrap();
    let (_, pong) = read_mysql_packet(&mut stream).await.unwrap();
    assert_eq!(pong[0], mysql::OKHeader);
    drop(stream);

    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().expect("clean server exit");
    assert!(tidb_metrics::server_event_stop_total() > stop_before);

    // enable-tcp4-only = true rejects IPv6-only host `::1` and binds IPv4 `127.0.0.1`.
    let bad_cfg = Config {
        host: "::1".to_owned(),
        port: 0,
        enable_tcp4_only: true,
        ..Config::default()
    };
    let bad_srv = Server::new_server(
        bad_cfg,
        LifecycleDriver::new(default_privs()),
        ServerSessionManager::new_standalone(),
        None,
    )
    .unwrap();
    bad_srv.set_allow_ephemeral_port(true);
    assert!(
        bad_srv.init_tidb_listener().is_err(),
        "enable-tcp4-only must reject IPv6-only host"
    );

    let v4_cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        enable_tcp4_only: true,
        ..Config::default()
    };
    let (v4_srv, v4_handle) = start_server(
        v4_cfg,
        LifecycleDriver::new(default_privs()),
        ServerSessionManager::new_standalone(),
        None,
    )
    .await;
    let v4_addr = v4_srv.listen_addr().unwrap();
    assert!(v4_addr.is_ipv4());
    v4_srv.close().await;
    v4_handle.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 2. Unix domain socket + cleanupStaleSocket + SO_PEERCRED + auth_socket
// ---------------------------------------------------------------------------

#[tokio::test]
async fn unix_socket_stale_cleanup_and_auth_socket_so_peercred() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    // (a) Regular file must be rejected by cleanup_stale_socket.
    let reg_path = unique_temp_path("regular");
    std::fs::write(&reg_path, b"not a socket").unwrap();
    let err = cleanup_stale_socket(reg_path.to_str().unwrap()).unwrap_err();
    assert!(err.to_string().contains("instead of a socket file"));
    let _ = std::fs::remove_file(&reg_path);

    // (b) Live listening Unix socket must be rejected.
    let live_path = unique_temp_path("live");
    let _live_listener = UnixListener::bind(&live_path).unwrap();
    let err = cleanup_stale_socket(live_path.to_str().unwrap()).unwrap_err();
    assert!(err.to_string().contains("exists and is functional"));
    drop(_live_listener);

    // (c) Now the dropped socket file is stale -> Server::run() cleans it up and binds!
    let os_user = nix::unistd::User::from_uid(nix::unistd::Uid::current())
        .unwrap()
        .expect("current OS user")
        .name;

    let mut mp = MySQLPrivilege::new();
    mp.add_user(
        UserRecord::new("localhost", &os_user, tidb_base::mysql::AllPrivMask)
            .with_auth_plugin(mysql::AuthSocket),
    );

    let cfg = Config {
        host: String::new(),
        port: 0,
        socket: live_path.to_string_lossy().into_owned(),
        ..Config::default()
    };

    let mgr = ServerSessionManager::new_standalone();
    let (srv, handle) = start_server(cfg, LifecycleDriver::new(mp), mgr, None).await;
    assert_eq!(srv.socket(), Some(live_path.clone()));
    assert!(srv.listener().is_none());

    // Connect over real Unix socket; SO_PEERCRED UID resolves to os_user -> auth_socket OK!
    let mut ustream = UnixStream::connect(&live_path).await.expect("unix connect");
    let reply = perform_handshake(&mut ustream, &os_user, mysql::AuthSocket, &[])
        .await
        .expect("auth_socket handshake");
    assert_eq!(
        reply[0],
        mysql::OKHeader,
        "auth_socket login should succeed"
    );

    write_mysql_packet(&mut ustream, 0, &[mysql::ComPing])
        .await
        .unwrap();
    let (_, pong) = read_mysql_packet(&mut ustream).await.unwrap();
    assert_eq!(pong[0], mysql::OKHeader);
    drop(ustream);

    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().unwrap();
    let _ = std::fs::remove_file(&live_path);
}

// ---------------------------------------------------------------------------
// 3. PROXY protocol v1 & v2, fallbackable, timeout, and untrusted sources
// ---------------------------------------------------------------------------

#[tokio::test]
async fn proxy_protocol_v1_v2_fallback_timeout_and_untrusted() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    // Allow user 'proxyuser' ONLY from '198.51.100.%' and 'root' from '127.0.0.1'.
    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new(
        "198.51.100.%",
        "proxyuser",
        tidb_base::mysql::AllPrivMask,
    ));
    mp.add_user(UserRecord::new(
        "127.0.0.1",
        "root",
        tidb_base::mysql::AllPrivMask,
    ));

    // (a) Invalid proxy-protocol.networks fails init_tidb_listener.
    let mut bad_cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    bad_cfg.proxy_protocol.networks = "not_a_valid_cidr".to_owned();
    let bad_srv = Server::new_server(
        bad_cfg,
        LifecycleDriver::new(mp.clone()),
        ServerSessionManager::new_standalone(),
        None,
    )
    .unwrap();
    bad_srv.set_allow_ephemeral_port(true);
    assert!(bad_srv.init_tidb_listener().is_err());

    // (b) networks = "*", fallbackable = true: supports v1, v2, and direct fallback!
    let mut cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    cfg.proxy_protocol.networks = "*".to_owned();
    cfg.proxy_protocol.fallbackable = true;

    let mgr = ServerSessionManager::new_standalone();
    let (srv, handle) = start_server(
        cfg,
        LifecycleDriver::new(mp.clone()),
        Arc::clone(&mgr),
        None,
    )
    .await;
    let addr = srv.listen_addr().unwrap();

    // PROXY v1 TCP4 -> real peer 198.51.100.10:50001 matches 'proxyuser'@'198.51.100.%'
    let mut s1 = TcpStream::connect(addr).await.unwrap();
    s1.write_all(b"PROXY TCP4 198.51.100.10 127.0.0.1 50001 4000\r\n")
        .await
        .unwrap();
    let r1 = perform_handshake(
        &mut s1,
        "proxyuser",
        mysql::AuthNativePassword,
        &[("client", "v1")],
    )
    .await
    .unwrap();
    assert_eq!(r1[0], mysql::OKHeader, "PROXY v1 auth should succeed");

    // PROXY v2 TCP4 with TLV -> real peer 198.51.100.20:50002 matches 'proxyuser'@'198.51.100.%'
    let mut s2 = TcpStream::connect(addr).await.unwrap();
    let v2_hdr = encode_v2_header_tcp4(
        Ipv4Addr::new(198, 51, 100, 20),
        50002,
        Ipv4Addr::new(127, 0, 0, 1),
        4000,
        &[0x01, 0x00, 0x01, 0x42],
    );
    s2.write_all(&v2_hdr).await.unwrap();
    let r2 = perform_handshake(
        &mut s2,
        "proxyuser",
        mysql::AuthNativePassword,
        &[("client", "v2")],
    )
    .await
    .unwrap();
    assert_eq!(r2[0], mysql::OKHeader, "PROXY v2 auth should succeed");

    // Direct MySQL client without PROXY header falls back to 127.0.0.1 ('root'@'127.0.0.1')
    let mut s3 = TcpStream::connect(addr).await.unwrap();
    let r3 = perform_handshake(&mut s3, "root", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(
        r3[0],
        mysql::OKHeader,
        "fallbackable direct client should succeed"
    );

    // Verify GetConAttrs sees the PROXY-forwarded peer host `198.51.100.10`.
    tokio::time::sleep(Duration::from_millis(30)).await;
    let uid = UserIdentity {
        username: "proxyuser".to_owned(),
        hostname: "198.51.100.10".to_owned(),
        ..Default::default()
    };
    let attrs = srv.get_con_attrs(Some(&uid));
    assert_eq!(attrs.len(), 1);
    let only_attrs = attrs.values().next().unwrap();
    assert_eq!(only_attrs.get("client").map(String::as_str), Some("v1"));

    drop(s1);
    drop(s2);
    drop(s3);
    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().unwrap();

    // (c) networks = "*", fallbackable = false, short 60ms header-timeout:
    //     1) direct non-PROXY client fails handshake immediately;
    //     2) lazy mode ignores header-timeout so a valid PROXY client arriving after >60ms succeeds!
    let mut strict_cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    strict_cfg.proxy_protocol.networks = "*".to_owned();
    strict_cfg.proxy_protocol.fallbackable = false;
    let fast_policy = ProxyProtocolPolicy::new("*", 1, false)
        .unwrap()
        .with_timeout(Duration::from_millis(60));
    let (strict_srv, strict_handle) = start_server(
        strict_cfg,
        LifecycleDriver::new(mp.clone()),
        ServerSessionManager::new_standalone(),
        Some(fast_policy),
    )
    .await;
    let strict_addr = strict_srv.listen_addr().unwrap();

    // Non-fallbackable direct client must fail.
    let mut direct = TcpStream::connect(strict_addr).await.unwrap();
    let res = perform_handshake(&mut direct, "root", mysql::AuthNativePassword, &[]).await;
    assert!(
        res.is_err() || res.unwrap()[0] == mysql::ErrHeader,
        "non-fallbackable direct client must fail"
    );

    // Delayed PROXY v1 client sending after 120ms (> 60ms configured timeout) must succeed
    // because Go's NewLazyListener does not enforce header-timeout in lazy mode.
    let mut delayed = TcpStream::connect(strict_addr).await.unwrap();
    let (_seq, greeting) = read_mysql_packet(&mut delayed).await.unwrap();
    assert_eq!(greeting[0], 10);
    tokio::time::sleep(Duration::from_millis(120)).await;
    delayed
        .write_all(b"PROXY TCP4 198.51.100.30 127.0.0.1 50003 4000\r\n")
        .await
        .unwrap();
    let resp = build_handshake_response("proxyuser", mysql::AuthNativePassword, &[]);
    write_mysql_packet(&mut delayed, 1, &resp).await.unwrap();
    let (_seq, delayed_ok) = read_mysql_packet(&mut delayed).await.unwrap();
    assert_eq!(
        delayed_ok[0],
        mysql::OKHeader,
        "lazy mode must not enforce header-timeout"
    );
    drop(delayed);

    strict_srv.close().await;
    strict_handle.await.unwrap().unwrap();

    // (d) Non-allowlisted source (`networks = "10.0.0.0/8"`, client connects from `127.0.0.1`,
    //     `fallbackable = false`) is served as a plain connection without PROXY parsing (Must #2),
    //     while spoofed PROXY headers from 127.0.0.1 are rejected as malformed MySQL packets.
    let mut untrusted_cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    untrusted_cfg.proxy_protocol.networks = "10.0.0.0/8".to_owned();
    untrusted_cfg.proxy_protocol.fallbackable = false;
    let (untrusted_srv, untrusted_handle) = start_server(
        untrusted_cfg,
        LifecycleDriver::new(mp),
        ServerSessionManager::new_standalone(),
        None,
    )
    .await;
    let uaddr = untrusted_srv.listen_addr().unwrap();

    let mut plain_cli = TcpStream::connect(uaddr).await.unwrap();
    let plain_ok = perform_handshake(&mut plain_cli, "root", mysql::AuthNativePassword, &[])
        .await
        .expect("non-allowlisted source should be served as plain MySQL connection");
    assert_eq!(plain_ok[0], mysql::OKHeader);
    let mut query_pkt = vec![mysql::ComQuery];
    query_pkt.extend_from_slice(b"SELECT 1");
    write_mysql_packet(&mut plain_cli, 0, &query_pkt)
        .await
        .unwrap();
    let (_, query_ok) = read_mysql_packet(&mut plain_cli).await.unwrap();
    assert_eq!(query_ok[0], mysql::OKHeader);
    drop(plain_cli);

    // Non-allowlisted source cannot spoof PROXY protocol headers.
    let mut spoof_cli = TcpStream::connect(uaddr).await.unwrap();
    let (_seq, greeting) = read_mysql_packet(&mut spoof_cli).await.unwrap();
    assert_eq!(greeting[0], 10);
    spoof_cli
        .write_all(b"PROXY TCP4 198.51.100.10 127.0.0.1 50001 4000\r\n")
        .await
        .unwrap();
    let mut buf = [0u8; 32];
    let n = spoof_cli.read(&mut buf).await.unwrap_or(0);
    assert!(
        n == 0 || buf[4] == mysql::ErrHeader,
        "spoofed PROXY bytes on plain connection must fail MySQL handshake"
    );

    untrusted_srv.close().await;
    untrusted_handle.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 4. max_connections (1040) across all 3 checkpoints + onConn double-write
// ---------------------------------------------------------------------------

#[tokio::test]
async fn max_connections_1040_all_three_checkpoints() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    let mut cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    cfg.instance.max_connections = 1;

    let mgr = ServerSessionManager::new_standalone();
    let (srv, handle) = start_server(
        cfg,
        LifecycleDriver::new(default_privs()),
        Arc::clone(&mgr),
        None,
    )
    .await;
    let addr = srv.listen_addr().unwrap();

    // Connection 1 succeeds and holds the single slot.
    let mut c1 = TcpStream::connect(addr).await.unwrap();
    let r1 = perform_handshake(&mut c1, "root", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(r1[0], mysql::OKHeader);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(srv.connection_count(), 1);

    // Checkpoint 1: Connection 2 hits check_connection_count in write_initial_handshake -> single 1040 ERR.
    let hs_err_before = tidb_metrics::handshake_error_total();
    let mut c2 = TcpStream::connect(addr).await.unwrap();
    let (_, pkt) = read_mysql_packet(&mut c2).await.unwrap();
    assert_eq!(err_code_from_packet(&pkt), errno::ErrConCount);
    assert_eq!(
        tidb_metrics::handshake_error_total(),
        hs_err_before,
        "1040 must NOT increment tidb_server_handshake_error_total"
    );

    // Checkpoint 3: COM_CHANGE_USER on Connection 1 while count == max_connections (1) -> 1040 ERR & rollback!
    let mut change_payload = vec![mysql::ComChangeUser];
    change_payload.extend_from_slice(b"root\0");
    change_payload.push(0); // empty password
    change_payload.push(0); // empty db
    change_payload.extend_from_slice(&[mysql::DefaultCollationID as u8, 0]);
    write_mysql_packet(&mut c1, 0, &change_payload)
        .await
        .unwrap();
    let (_, change_resp) = read_mysql_packet(&mut c1).await.unwrap();
    assert_eq!(err_code_from_packet(&change_resp), errno::ErrConCount);

    // Connection 1 stays usable after COM_CHANGE_USER rollback.
    write_mysql_packet(&mut c1, 0, &[mysql::ComPing])
        .await
        .unwrap();
    let (_, pong) = read_mysql_packet(&mut c1).await.unwrap();
    assert_eq!(pong[0], mysql::OKHeader);

    // Checkpoint 2: Connection 3 receives initial greeting when limit is 2, then limit is lowered
    // to 1 before Connection 3 sends HandshakeResponse -> double 1040 write contract!
    srv.set_max_connections(2);
    let mut c3 = TcpStream::connect(addr).await.unwrap();
    let (_, greeting3) = read_mysql_packet(&mut c3).await.unwrap();
    assert_eq!(greeting3[0], 10);
    srv.set_max_connections(1);
    let resp3 = build_handshake_response("root", mysql::AuthNativePassword, &[]);
    write_mysql_packet(&mut c3, 1, &resp3).await.unwrap();
    let (_, err1) = read_mysql_packet(&mut c3).await.unwrap();
    assert_eq!(err_code_from_packet(&err1), errno::ErrConCount);
    let (_, err2) = read_mysql_packet(&mut c3).await.unwrap();
    assert_eq!(
        err_code_from_packet(&err2),
        errno::ErrConCount,
        "checkpoint 2 must preserve Go's handshake + onConn double-write of 1040"
    );

    drop(c1);
    drop(c2);
    drop(c3);
    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 5. max_user_connections (user.String(), first admitted, over-limit closes after OK)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn max_user_connections_first_admitted_and_over_limit_disconnects_after_ok() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    let _guard = USER_CONN_LOCK.lock().await;
    MaxUserConnectionsValue.store(0, Ordering::SeqCst);

    // Per-account max_user_connections = 1 for 'limited'@'%' (overrides global 0).
    let mut mp = MySQLPrivilege::new();
    mp.add_user(
        UserRecord::new("%", "limited", tidb_base::mysql::AllPrivMask).with_max_user_connections(1),
    );
    mp.add_user(UserRecord::new(
        "%",
        "global_user",
        tidb_base::mysql::AllPrivMask,
    ));

    let cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };

    let mgr = ServerSessionManager::new_standalone();
    let (srv, handle) = start_server(cfg, LifecycleDriver::new(mp), Arc::clone(&mgr), None).await;
    let addr = srv.listen_addr().unwrap();

    // First connection for 'limited'@'%' is ALWAYS admitted.
    let mut c1 = TcpStream::connect(addr).await.unwrap();
    let r1 = perform_handshake(&mut c1, "limited", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(r1[0], mysql::OKHeader);
    write_mysql_packet(&mut c1, 0, &[mysql::ComPing])
        .await
        .unwrap();
    let (_, pong1) = read_mysql_packet(&mut c1).await.unwrap();
    assert_eq!(pong1[0], mysql::OKHeader);

    // Second connection for 'limited'@'%' receives handshake OK, then server disconnects cleanly
    // WITHOUT writing a 1203 wire ERR packet (Go server.go:726-731).
    let mut c2 = TcpStream::connect(addr).await.unwrap();
    let r2 = perform_handshake(&mut c2, "limited", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(
        r2[0],
        mysql::OKHeader,
        "max_user_connections is checked AFTER handshake OK"
    );
    let mut eof_buf = [0u8; 32];
    let n = tokio::time::timeout(Duration::from_secs(1), c2.read(&mut eof_buf))
        .await
        .expect("server must close over-limit connection")
        .unwrap_or(0);
    assert_eq!(
        n, 0,
        "over-limit connection must close without sending 1203 ERR after OK"
    );

    // Closing c1 decrements the user connection counter -> a new connection succeeds!
    drop(c1);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut c3 = TcpStream::connect(addr).await.unwrap();
    let r3 = perform_handshake(&mut c3, "limited", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(r3[0], mysql::OKHeader);
    write_mysql_packet(&mut c3, 0, &[mysql::ComPing])
        .await
        .unwrap();
    let (_, pong3) = read_mysql_packet(&mut c3).await.unwrap();
    assert_eq!(pong3[0], mysql::OKHeader);

    // Global @@max_user_connections = 1 applies to 'global_user' (per-account = 0).
    MaxUserConnectionsValue.store(1, Ordering::SeqCst);
    let mut g1 = TcpStream::connect(addr).await.unwrap();
    let gr1 = perform_handshake(&mut g1, "global_user", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(gr1[0], mysql::OKHeader);
    write_mysql_packet(&mut g1, 0, &[mysql::ComPing])
        .await
        .unwrap();
    let (_, gp1) = read_mysql_packet(&mut g1).await.unwrap();
    assert_eq!(gp1[0], mysql::OKHeader);

    let mut g2 = TcpStream::connect(addr).await.unwrap();
    let gr2 = perform_handshake(&mut g2, "global_user", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(gr2[0], mysql::OKHeader);
    let n2 = tokio::time::timeout(Duration::from_secs(1), g2.read(&mut eof_buf))
        .await
        .expect("global_user second connection must close")
        .unwrap_or(0);
    assert_eq!(n2, 0);

    MaxUserConnectionsValue.store(0, Ordering::SeqCst);
    drop(c3);
    drop(g1);
    drop(g2);
    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 6. Graceful shutdown ordering: health -> COM_PING 1053 -> DrainClients -> KillAll
// ---------------------------------------------------------------------------

#[tokio::test]
async fn graceful_shutdown_health_ping_1053_drain_and_kill_all() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    let cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };

    let mgr = ServerSessionManager::new_standalone();
    let driver = LifecycleDriver::new(default_privs());
    let gate = Arc::clone(&driver.slow_query_gate);
    let started = Arc::clone(&driver.slow_query_started);

    let (srv, handle) = start_server(cfg, driver, Arc::clone(&mgr), None).await;
    let addr = srv.listen_addr().unwrap();
    let shared_health = srv.health_handle();
    assert!(shared_health.load(Ordering::SeqCst));

    // Client A: idle connection.
    let mut idle_cli = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        perform_handshake(&mut idle_cli, "root", mysql::AuthNativePassword, &[])
            .await
            .unwrap()[0],
        mysql::OKHeader
    );

    // Client B: active in-flight query blocked on `gate`.
    let mut active_cli = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        perform_handshake(&mut active_cli, "root", mysql::AuthNativePassword, &[])
            .await
            .unwrap()[0],
        mysql::OKHeader
    );
    let mut query_pkt = vec![mysql::ComQuery];
    query_pkt.extend_from_slice(b"SELECT 'wait_gate'");
    write_mysql_packet(&mut active_cli, 0, &query_pkt)
        .await
        .unwrap();
    started.notified().await;

    // Step 1: start_shutdown flips shared health to false -> COM_PING returns 1053.
    srv.start_shutdown().await;
    assert!(!shared_health.load(Ordering::SeqCst));
    write_mysql_packet(&mut idle_cli, 0, &[mysql::ComPing])
        .await
        .unwrap();
    let (_, ping_err) = read_mysql_packet(&mut idle_cli).await.unwrap();
    assert_eq!(
        err_code_from_packet(&ping_err),
        errno::ErrServerShutdown,
        "COM_PING during shutdown must return 1053"
    );

    // Step 2: set shutdown mode & close listener.
    srv.set_in_shutdown_mode(true);
    srv.close_listener().await;
    handle.await.unwrap().unwrap();

    // Step 3: DrainClients waits for active Client B while ignoring idle Client A!
    let srv_for_drain = Arc::clone(&srv);
    let drain_task = tokio::spawn(async move {
        srv_for_drain
            .drain_clients(Duration::from_secs(2), Duration::from_millis(200))
            .await;
    });

    // Release Client B's in-flight query after 60ms; it receives its OK cleanly before drain finishes.
    tokio::time::sleep(Duration::from_millis(60)).await;
    gate.notify_one();
    let (_, active_ok) = read_mysql_packet(&mut active_cli).await.unwrap();
    assert_eq!(
        active_ok[0],
        mysql::OKHeader,
        "in-flight query must complete cleanly during DrainClients"
    );

    drain_task.await.unwrap();
    drop(idle_cli);
    drop(active_cli);
}

// ---------------------------------------------------------------------------
// 7. SessionManager hooks: ShowTxnList, CPU time, GetConAttrs, MDL, Internal,
//    KillNonFlashbackClusterConn, SysProcTracker, and PD lost-connection guard
// ---------------------------------------------------------------------------

struct MockSysProcTracker {
    procs: RwLock<HashMap<u64, Arc<ProcessInfo>>>,
    killed: RwLock<Vec<u64>>,
}

impl SysProcTracker for MockSysProcTracker {
    fn get_sys_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        self.procs.read().clone()
    }
    fn kill_sys_process(&self, conn_id: u64) {
        self.killed.write().push(conn_id);
        self.procs.write().remove(&conn_id);
    }
}

struct MockDomain {
    lost_pd: AtomicBool,
    tracker: Arc<MockSysProcTracker>,
}

impl DomainHooks for MockDomain {
    fn server_id(&self) -> u64 {
        7
    }
    fn is_lost_connection_to_pd(&self) -> bool {
        self.lost_pd.load(Ordering::SeqCst)
    }
    fn sys_proc_tracker(&self) -> Option<Arc<dyn SysProcTracker>> {
        Some(Arc::clone(&self.tracker) as Arc<dyn SysProcTracker>)
    }
}

#[tokio::test]
async fn session_manager_hooks_and_pd_lost_connection_rejection() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    let mgr = ServerSessionManager::new_standalone();
    let cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };

    let tracker = Arc::new(MockSysProcTracker {
        procs: RwLock::new(HashMap::new()),
        killed: RwLock::new(Vec::new()),
    });
    tracker.procs.write().insert(
        9001,
        Arc::new(ProcessInfo {
            id: 9001,
            user: "sys".to_owned(),
            ..Default::default()
        }),
    );
    let dom = Arc::new(MockDomain {
        lost_pd: AtomicBool::new(false),
        tracker: Arc::clone(&tracker),
    });

    let (srv, handle) = start_server(
        cfg,
        LifecycleDriver::new(default_privs()),
        Arc::clone(&mgr),
        None,
    )
    .await;
    srv.set_domain(Some(Arc::clone(&dom) as Arc<dyn DomainHooks>));
    let addr = srv.listen_addr().unwrap();

    // Connect a client and start a transaction (`BEGIN`) so `ShowTxnList` sees it.
    let mut c1 = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        perform_handshake(
            &mut c1,
            "root",
            mysql::AuthNativePassword,
            &[("_client_name", "tidb-test")],
        )
        .await
        .unwrap()[0],
        mysql::OKHeader
    );
    let mut begin_pkt = vec![mysql::ComQuery];
    begin_pkt.extend_from_slice(b"BEGIN");
    write_mysql_packet(&mut c1, 0, &begin_pkt).await.unwrap();
    let (_, begin_ok) = read_mysql_packet(&mut c1).await.unwrap();
    assert_eq!(begin_ok[0], mysql::OKHeader);

    // Give loop a moment to sync ConnControl.
    tokio::time::sleep(Duration::from_millis(30)).await;

    // 1. ShowProcessList includes both user conn and sys process 9001; getUserProcessList has only user conn.
    let user_procs = srv.get_user_process_list();
    assert_eq!(user_procs.len(), 1);
    let user_conn_id = *user_procs.keys().next().unwrap();
    let all_procs = srv.session_manager().show_process_list();
    assert!(all_procs.contains_key(&user_conn_id));
    assert!(all_procs.contains_key(&9001));

    // 2. ShowTxnList sees the active BEGIN transaction (start_ts = 445566).
    let txns = srv.show_txn_list();
    assert_eq!(txns.len(), 1);
    assert_eq!(txns[0].connection_id, user_conn_id);
    assert_eq!(txns[0].start_ts, 445566);

    // 3. GetConAttrs returns client attributes (unfiltered & filtered).
    let all_attrs = srv.get_con_attrs(None);
    assert_eq!(
        all_attrs
            .get(&user_conn_id)
            .and_then(|m| m.get("_client_name"))
            .map(String::as_str),
        Some("tidb-test")
    );
    let wrong_user = UserIdentity {
        username: "nobody".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        ..Default::default()
    };
    assert!(srv.get_con_attrs(Some(&wrong_user)).is_empty());

    // 4. UpdateProcessCPUTime merges TiDB CPU time for matching sql_id.
    let ctrl = mgr.get_conn(user_conn_id).unwrap();
    let usages = ctrl.sql_cpu_usages.load_full().expect("SQLCPUUsages bound");
    let sql_id = usages.alloc_new_sql_id();
    srv.update_process_cpu_time(user_conn_id, sql_id, Duration::from_millis(12));
    srv.update_process_cpu_time(user_conn_id, sql_id + 1, Duration::from_millis(99));
    assert_eq!(
        usages.get_cpu_usages().tidb_cpu_time,
        Duration::from_millis(12)
    );

    // 5. CheckOldRunningTxn removes DDL job 101 blocked by table 50 (ver 5 < 10), keeps job 102.
    let mdl = RelatedTableForMDL::default();
    mdl.0.lock().insert(50, 5);
    ctrl.related_table_for_mdl.store(Some(Arc::new(mdl)));
    let mut job2ver = HashMap::from([(101, 10), (102, 4), (103, 10)]);
    let job2ids = HashMap::from([
        (101, "50,51".to_owned()),
        (102, "50".to_owned()),
        (103, "99".to_owned()),
    ]);
    srv.check_old_running_txn(&mut job2ver, &job2ids);
    assert!(
        !job2ver.contains_key(&101),
        "job 101 must be removed (5 < 10)"
    );
    assert!(job2ver.contains_key(&102), "job 102 must remain (5 >= 4)");
    assert!(
        job2ver.contains_key(&103),
        "job 103 must remain (unrelated table 99)"
    );

    // 6. Store/Contains/DeleteInternalSession & GetInternalSessionStartTSList + Prometheus gauge.
    struct TestInternalSession(usize, Arc<AtomicU64>);
    impl tidb_sessionctx::session_mgr::InternalSession for TestInternalSession {
        fn id(&self) -> usize {
            self.0
        }
        fn start_ts(&self) -> u64 {
            self.1.load(Ordering::SeqCst)
        }
    }
    let ts1 = Arc::new(AtomicU64::new(1111));
    let ts2 = Arc::new(AtomicU64::new(0));
    srv.store_internal_session(Arc::new(TestInternalSession(1, Arc::clone(&ts1))));
    srv.store_internal_session(Arc::new(TestInternalSession(2, Arc::clone(&ts2))));
    assert!(srv.contains_internal_session(1));
    assert!(srv.contains_internal_session(2));
    assert_eq!(srv.get_internal_session_start_ts_list(), vec![1111]);
    assert_eq!(tidb_metrics::internal_sessions(), 2.0);
    srv.delete_internal_session(1);
    srv.delete_internal_session(2);
    assert!(!srv.contains_internal_session(1));
    assert_eq!(tidb_metrics::internal_sessions(), 0.0);

    // 7. KillSysProcesses kills background sys process 9001.
    srv.kill_sys_processes();
    assert_eq!(*tracker.killed.read(), vec![9001]);

    // 8. KillNonFlashbackClusterConn kills non-flashback connections and spares flashback ones.
    let fb_ctrl = mgr.register_new_conn();
    fb_ctrl.is_flashback_cluster.store(true, Ordering::SeqCst);
    srv.kill_non_flashback_cluster_conn();
    assert!(ctrl.is_wait_shutdown(), "regular client must be killed");
    assert!(
        !fb_ctrl.is_wait_shutdown(),
        "flashback cluster connection must be spared"
    );
    mgr.unregister_conn(fb_ctrl.conn_id);

    // 9. PD lost-connection guard rejects new TCP connections immediately.
    dom.lost_pd.store(true, Ordering::SeqCst);
    let mut rejected = TcpStream::connect(addr).await.unwrap();
    let mut buf = [0u8; 16];
    let n = rejected.read(&mut buf).await.unwrap_or(0);
    assert_eq!(
        n, 0,
        "connection must be rejected when lost connection to PD"
    );

    drop(c1);
    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 7. performance.force-init-stats startup barrier (Go pkg/server/server.go:449-455)
// ---------------------------------------------------------------------------

struct InitStatsGateDomain {
    done_rx: tokio::sync::watch::Receiver<bool>,
    entered: Arc<Notify>,
    wait_calls: AtomicU64,
}

impl DomainHooks for InitStatsGateDomain {
    fn server_id(&self) -> u64 {
        11
    }

    fn wait_init_stats_done(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.wait_calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_waiters();
        let mut rx = self.done_rx.clone();
        Box::pin(async move {
            let _ = rx.wait_for(|&done| done).await;
        })
    }
}

#[tokio::test]
async fn force_init_stats_waits_before_binding_and_accepting_connections() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    let sock_path = unique_temp_path("force-init-stats");
    let _ = std::fs::remove_file(&sock_path);

    let (done_tx, done_rx) = tokio::sync::watch::channel(false);
    let entered = Arc::new(Notify::new());
    let dom = Arc::new(InitStatsGateDomain {
        done_rx,
        entered: Arc::clone(&entered),
        wait_calls: AtomicU64::new(0),
    });

    let mut cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        socket: sock_path.to_string_lossy().into_owned(),
        ..Config::default()
    };
    cfg.performance.force_init_stats = true;

    let mgr = ServerSessionManager::new_standalone();
    let srv = Server::new_server(cfg, LifecycleDriver::new(default_privs()), mgr, None).unwrap();
    srv.set_allow_ephemeral_port(true);
    srv.set_domain(Some(Arc::clone(&dom) as Arc<dyn DomainHooks>));

    let mut ready = srv.ready_receiver();
    let entered_notified = entered.notified();
    let s = Arc::clone(&srv);
    let handle = tokio::spawn(async move { s.run().await });

    // Confirm Server::run entered wait_init_stats_done and has neither bound listeners nor
    // flipped ready/health while initial stats loading is still in progress.
    tokio::time::timeout(Duration::from_secs(2), entered_notified)
        .await
        .expect("Server::run must await DomainHooks::wait_init_stats_done");
    assert_eq!(dom.wait_calls.load(Ordering::SeqCst), 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), ready.wait_for(|&v| v))
            .await
            .is_err(),
        "server must not report ready while init stats are pending"
    );
    assert!(
        srv.listen_addr().is_none(),
        "TCP listener must not be bound before init stats finish"
    );
    assert!(
        !srv.is_healthy(),
        "server health must stay false before init stats finish"
    );
    assert!(
        UnixStream::connect(&sock_path).await.is_err(),
        "Unix socket listener must not accept connections before init stats finish"
    );

    // Release InitStatsDone: Server::run must now bind TCP + Unix listeners and serve clients.
    done_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(2), ready.wait_for(|&v| v))
        .await
        .expect("server should become ready once init stats finish")
        .unwrap();
    assert!(srv.is_healthy());
    let tcp_addr = srv
        .listen_addr()
        .expect("TCP listener bound after init stats");

    let mut tcp_client = TcpStream::connect(tcp_addr).await.unwrap();
    let res = perform_handshake(&mut tcp_client, "root", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(res[0], mysql::OKHeader);

    let mut unix_client = UnixStream::connect(&sock_path).await.unwrap();
    let res = perform_handshake(&mut unix_client, "root", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(res[0], mysql::OKHeader);

    drop(tcp_client);
    drop(unix_client);
    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().unwrap();
    let _ = std::fs::remove_file(&sock_path);
}

#[tokio::test]
async fn force_init_stats_blocks_preattached_listener_accept_until_done() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    let (done_tx, done_rx) = tokio::sync::watch::channel(false);
    let entered = Arc::new(Notify::new());
    let dom = Arc::new(InitStatsGateDomain {
        done_rx,
        entered: Arc::clone(&entered),
        wait_calls: AtomicU64::new(0),
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let mut cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: usize::from(addr.port()),
        ..Config::default()
    };
    cfg.performance.force_init_stats = true;

    let mgr = ServerSessionManager::new_standalone();
    let srv = Server::new_server(cfg, LifecycleDriver::new(default_privs()), mgr, None).unwrap();
    srv.attach_listeners(Some(listener), None);
    srv.set_domain(Some(Arc::clone(&dom) as Arc<dyn DomainHooks>));

    let mut ready = srv.ready_receiver();
    let entered_notified = entered.notified();
    let s = Arc::clone(&srv);
    let handle = tokio::spawn(async move { s.run().await });

    tokio::time::timeout(Duration::from_secs(2), entered_notified)
        .await
        .expect("Server::run must wait on init stats even with pre-attached listener");

    // A client that connects into the OS listen backlog must NOT receive a MySQL handshake
    // greeting until InitStatsDone fires.
    let mut client = TcpStream::connect(addr).await.unwrap();
    let mut peek = [0u8; 4];
    assert!(
        tokio::time::timeout(Duration::from_millis(80), client.read(&mut peek))
            .await
            .is_err(),
        "pre-attached listener must not accept or handshake before init stats finish"
    );

    done_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(2), ready.wait_for(|&v| v))
        .await
        .expect("server should become ready once init stats finish")
        .unwrap();

    let res = perform_handshake(&mut client, "root", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(res[0], mysql::OKHeader);

    drop(client);
    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn force_init_stats_false_starts_without_waiting() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    let (_done_tx, done_rx) = tokio::sync::watch::channel(false);
    let entered = Arc::new(Notify::new());
    let dom = Arc::new(InitStatsGateDomain {
        done_rx,
        entered,
        wait_calls: AtomicU64::new(0),
    });

    let mut cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    cfg.performance.force_init_stats = false;

    let mgr = ServerSessionManager::new_standalone();
    let srv = Server::new_server(cfg, LifecycleDriver::new(default_privs()), mgr, None).unwrap();
    srv.set_allow_ephemeral_port(true);
    srv.set_domain(Some(Arc::clone(&dom) as Arc<dyn DomainHooks>));

    let mut ready = srv.ready_receiver();
    let s = Arc::clone(&srv);
    let handle = tokio::spawn(async move { s.run().await });

    tokio::time::timeout(Duration::from_secs(2), ready.wait_for(|&v| v))
        .await
        .expect("server must start immediately when force-init-stats is false")
        .unwrap();
    assert_eq!(
        dom.wait_calls.load(Ordering::SeqCst),
        0,
        "wait_init_stats_done must not be called when force-init-stats is false"
    );

    let addr = srv.listen_addr().unwrap();
    let mut client = TcpStream::connect(addr).await.unwrap();
    let res = perform_handshake(&mut client, "root", mysql::AuthNativePassword, &[])
        .await
        .unwrap();
    assert_eq!(res[0], mysql::OKHeader);

    drop(client);
    srv.close().await;
    srv.drain_clients(Duration::from_millis(500), Duration::from_millis(200))
        .await;
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn force_init_stats_wait_exits_cleanly_on_close() {
    let _metrics_guard = GLOBAL_METRICS_LOCK.lock().await;
    let (_done_tx, done_rx) = tokio::sync::watch::channel(false);
    let entered = Arc::new(Notify::new());
    let dom = Arc::new(InitStatsGateDomain {
        done_rx,
        entered: Arc::clone(&entered),
        wait_calls: AtomicU64::new(0),
    });

    let mut cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    cfg.performance.force_init_stats = true;

    let mgr = ServerSessionManager::new_standalone();
    let srv = Server::new_server(cfg, LifecycleDriver::new(default_privs()), mgr, None).unwrap();
    srv.set_allow_ephemeral_port(true);
    srv.set_domain(Some(Arc::clone(&dom) as Arc<dyn DomainHooks>));

    let entered_notified = entered.notified();
    let s = Arc::clone(&srv);
    let handle = tokio::spawn(async move { s.run().await });

    tokio::time::timeout(Duration::from_secs(2), entered_notified)
        .await
        .expect("Server::run must enter wait_init_stats_done");

    srv.close().await;
    let res = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("Server::run must exit promptly on close while waiting for init stats")
        .unwrap();
    assert!(res.is_ok());
    assert!(srv.listen_addr().is_none());
    assert!(!srv.is_healthy());
}

// ---------------------------------------------------------------------------
// Connections on the threads of a `Topology::Pinned` pool
// ---------------------------------------------------------------------------

/// Each accepted connection runs on one thread of the pool, and its socket is served there: it
/// goes on after the runtime that accepted it is gone.
#[test]
fn pinned_connections_do_not_depend_on_the_accepting_runtime() {
    let _serial = POOL_CONN_LOCK.lock();
    let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig {
        topology: tidb_runtime::Topology::Pinned,
        worker_threads: 2,
        ..tidb_runtime::RuntimeConfig::default()
    })
    .unwrap();
    let new_rt = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    };
    let (acceptor, client) = (new_rt(), new_rt());
    let socket = unique_temp_path("pinned");
    let mut cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        socket: socket.to_string_lossy().into_owned(),
        ..Config::default()
    };
    cfg.proxy_protocol.networks = "127.0.0.1".to_owned();
    cfg.proxy_protocol.fallbackable = true;
    let driver = LifecycleDriver::new(default_privs());
    let threads = Arc::clone(&driver.stmt_threads);
    let srv =
        Server::new_server(cfg, driver, ServerSessionManager::new_standalone(), None).unwrap();
    srv.set_allow_ephemeral_port(true);
    srv.set_conn_pool(Some(rt.pool().clone()));
    let mut ready = srv.ready_receiver();
    let s = Arc::clone(&srv);
    acceptor.spawn(async move { s.run().await });

    trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
    impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
    let mut conns = client.block_on(async {
        ready.wait_for(|&v| v).await.unwrap();
        let addr = srv.listen_addr().unwrap();
        let mut conns: Vec<Box<dyn Stream>> = Vec::new();
        for i in 0..4 {
            let mut c: Box<dyn Stream> = if i < 3 {
                let mut c = TcpStream::connect(addr).await.unwrap();
                if i == 0 {
                    // One connection comes through a proxy.
                    let header = encode_v2_header_tcp4(
                        Ipv4Addr::new(198, 51, 100, 42),
                        45678,
                        Ipv4Addr::LOCALHOST,
                        4000,
                        &[],
                    );
                    c.write_all(&header).await.unwrap();
                }
                Box::new(c)
            } else {
                Box::new(UnixStream::connect(&socket).await.unwrap())
            };
            let reply = perform_handshake(&mut c, "root", mysql::AuthNativePassword, &[])
                .await
                .unwrap();
            assert_eq!(reply[0], mysql::OKHeader);
            conns.push(c);
        }
        conns
    });
    // Without closing the server: only its accept loops end here.
    drop(acceptor);

    client.block_on(async {
        for _ in 0..5 {
            for c in &mut conns {
                let mut query = vec![mysql::ComQuery];
                query.extend_from_slice(b"select 'thread'");
                write_mysql_packet(c, 0, &query).await.unwrap();
                let (_, ok) = tokio::time::timeout(Duration::from_secs(10), read_mysql_packet(c))
                    .await
                    .expect("the connection stopped with the accepting runtime")
                    .unwrap();
                assert_eq!(ok[0], mysql::OKHeader);
            }
        }
    });
    let _ = std::fs::remove_file(&socket);
    let mut by_conn: HashMap<u64, Vec<String>> = HashMap::new();
    for (conn, thread) in threads.read().iter() {
        by_conn.entry(*conn).or_default().push(thread.clone());
    }
    let mut used: Vec<String> = Vec::new();
    for mut t in by_conn.into_values() {
        assert_eq!(t.len(), 5);
        t.dedup();
        assert_eq!(t.len(), 1, "a connection changed threads: {t:?}");
        used.append(&mut t);
    }
    used.sort();
    assert_eq!(
        used,
        [
            "tidb-rs-conn-0",
            "tidb-rs-conn-0",
            "tidb-rs-conn-1",
            "tidb-rs-conn-1"
        ]
    );
}

/// A long statement goes on in the pool of a `Topology::Pinned` runtime. Whatever stops a
/// statement stops it there too, and the connection's next one runs on its own thread again.
#[test]
fn a_statement_that_left_its_connection_thread_can_be_stopped() {
    let _serial = POOL_CONN_LOCK.lock();
    let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig {
        topology: tidb_runtime::Topology::Pinned,
        worker_threads: 1,
        ..tidb_runtime::RuntimeConfig::default()
    })
    .unwrap();
    let client = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    let driver = LifecycleDriver::new(default_privs());
    let threads = Arc::clone(&driver.stmt_threads);
    let mgr = ServerSessionManager::new_standalone();
    let srv = Server::new_server(cfg, driver, Arc::clone(&mgr), None).unwrap();
    srv.set_allow_ephemeral_port(true);
    srv.set_conn_pool(Some(rt.pool().clone()));

    async fn query(c: &mut TcpStream, sql: &str) {
        let mut packet = vec![mysql::ComQuery];
        packet.extend_from_slice(sql.as_bytes());
        write_mysql_packet(c, 0, &packet).await.unwrap();
    }
    let moved = |threads: &RwLock<Vec<(u64, String)>>| {
        let t = threads.read();
        t.last()
            .filter(|t| !t.1.starts_with("tidb-rs-conn-"))
            .map(|t| t.0)
    };
    client.block_on(async {
        let mut ready = srv.ready_receiver();
        let s = Arc::clone(&srv);
        let run = tokio::spawn(async move { s.run().await });
        ready.wait_for(|&v| v).await.unwrap();
        let addr = srv.listen_addr().unwrap();
        // Starts a statement and waits until it has left the connection's thread.
        let compute = async |c: &mut TcpStream| {
            threads.write().clear();
            query(c, "select 'compute'").await;
            loop {
                if let Some(id) = moved(&threads) {
                    return id;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let connect = async || {
            let mut c = TcpStream::connect(addr).await.unwrap();
            let ok = perform_handshake(&mut c, "root", mysql::AuthNativePassword, &[])
                .await
                .unwrap();
            assert_eq!(ok[0], mysql::OKHeader);
            c
        };
        let live = || tidb_runtime::metrics::live_tasks("mysql-conn");
        let ended = async |what: &str| {
            for _ in 0..5000 {
                if live() == 0 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            panic!("the statement goes on after {what}");
        };

        // KILL QUERY and max_execution_time: the statement fails, the connection stays.
        let mut c = connect().await;
        for (timeout, code) in [
            (false, errno::ErrQueryInterrupted),
            (true, errno::ErrMaxExecTimeExceeded),
        ] {
            let id = compute(&mut c).await;
            mgr.kill(id, true, timeout, false);
            let (_, err) = read_mysql_packet(&mut c).await.unwrap();
            assert_eq!(err_code_from_packet(&err), code);
            threads.write().clear();
            query(&mut c, "select 'thread'").await;
            assert_eq!(
                read_mysql_packet(&mut c).await.unwrap().1[0],
                mysql::OKHeader
            );
            assert_eq!(threads.read()[0].1, "tidb-rs-conn-0");
        }
        // KILL CONNECTION: the socket is closed as well.
        let id = compute(&mut c).await;
        mgr.kill(id, false, false, false);
        while read_mysql_packet(&mut c).await.is_ok() {}
        ended("KILL CONNECTION").await;

        // The client goes away: nobody signals the statement, it notices by itself.
        let mut c = connect().await;
        compute(&mut c).await;
        drop(c);
        ended("the client disconnected").await;

        // Shutdown: the statement gets its grace period, then it is stopped.
        let mut c = connect().await;
        compute(&mut c).await;
        srv.close().await;
        run.await.unwrap().unwrap();
        assert_eq!(live(), 1);
        srv.drain_clients(Duration::from_millis(100), Duration::from_secs(10))
            .await;
        ended("the shutdown").await;
    });
}
