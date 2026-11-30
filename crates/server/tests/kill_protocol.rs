//! Protocol-level integration tests for `KILL QUERY`, `KILL CONNECTION`, non-blocking client
//! disconnect probing, PD lease-loss rejection without ConnID allocation, stalled writer
//! unblocking on `conn_shutdown`, and `ServerSessionManager` connection ID lifecycle against
//! `tidb_server::server::Server`.

use std::any::Any;
use std::net::Shutdown;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use mysql_async::prelude::*;
use mysql_async::{Opts, OptsBuilder};
use tidb_base::config::Config;
use tidb_base::contextutil::SQLWarn;
use tidb_base::{Error, errors, mysql};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::FieldType;
use tidb_runtime::cancel::{ChildToken, KillCancel};
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::Info;
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::packetio::PacketIO;
use tidb_server::server::{DomainHooks, Server};
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_types::field_type::new_field_type;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone)]
enum TestMode {
    SlowUntilKill {
        saw_probe_disconnect: Arc<AtomicBool>,
        saw_cooperative_abort: Arc<AtomicBool>,
    },
    BigResultSet {
        rows: usize,
        row_len: usize,
    },
}

struct KillTestDriver {
    mode: TestMode,
}

struct KillTestCtx {
    conn_id: u64,
    cap: u32,
    user: Option<UserIdentity>,
    killer: Arc<SqlKiller>,
    kill_cancel: KillCancel,
    proc_info: Arc<arc_swap::ArcSwapOption<ProcessInfo>>,
    mode: TestMode,
}

struct SimpleRowsRs {
    cols: Vec<Info>,
    fts: Vec<FieldType>,
    rows: Vec<Vec<Option<Vec<u8>>>>,
    ints: Vec<Vec<i64>>,
    idx: usize,
    closed: bool,
}

#[async_trait]
impl ResultSet for SimpleRowsRs {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        let fts: Vec<Arc<FieldType>> = self.fts.iter().cloned().map(Arc::new).collect();
        Ok(new_chunk_with_capacity(&fts, 32))
    }

    async fn next(&mut self, ctx: &mut dyn QueryCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        ctx.sql_killer().handle_signal()?;
        if !self.ints.is_empty() {
            if self.idx >= self.ints.len() {
                return Ok(());
            }
            for (c, &v) in self.ints[self.idx].iter().enumerate() {
                chk.append_int64(c, v);
            }
            self.idx += 1;
            return Ok(());
        }
        let end = (self.idx + 32).min(self.rows.len());
        while self.idx < end {
            ctx.sql_killer().handle_signal()?;
            for (c, cell) in self.rows[self.idx].iter().enumerate() {
                match cell {
                    Some(b) => chk.append_bytes(c, b),
                    None => chk.append_null(c),
                }
            }
            self.idx += 1;
        }
        Ok(())
    }

    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.closed = true;
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.cols)
    }

    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self.fts.clone())
    }
}

fn int_row_rs(pairs: &[(&str, i64)]) -> Box<dyn ResultSet> {
    let mut cols = Vec::with_capacity(pairs.len());
    let mut fts = Vec::with_capacity(pairs.len());
    let mut row = Vec::with_capacity(pairs.len());
    for &(name, val) in pairs {
        cols.push(Info {
            name: name.to_owned(),
            tp: mysql::TypeLonglong,
            charset: 63,
            column_length: 20,
            ..Info::default()
        });
        fts.push(new_field_type(mysql::TypeLonglong));
        row.push(val);
    }
    Box::new(SimpleRowsRs {
        cols,
        fts,
        rows: Vec::new(),
        ints: vec![row],
        idx: 0,
        closed: false,
    })
}

#[async_trait]
impl IDriver for KillTestDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        _collation: u8,
        _dbname: &str,
        _tls_state: Option<Arc<tidb_base::tls::TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let killer = Arc::new(SqlKiller::default());
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        let kill_cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
        Ok(Box::new(KillTestCtx {
            conn_id,
            cap: capability,
            user: None,
            killer,
            kill_cancel,
            proc_info: Arc::new(arc_swap::ArcSwapOption::empty()),
            mode: self.mode.clone(),
        }))
    }
}

#[async_trait]
impl QueryCtx for KillTestCtx {
    fn status(&self) -> u16 {
        mysql::ServerStatusAutocommit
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
        if user == "root" {
            Ok((user.to_owned(), host.to_owned()))
        } else {
            Err(errors::new("user not found"))
        }
    }
    fn auth_plugin_for_user(&self, _u: &str, _h: &str) -> Result<String, Error> {
        Ok(mysql::AuthNativePassword.to_owned())
    }
    fn auth(
        &mut self,
        user: &UserIdentity,
        _auth_data: &[u8],
        _salt: &[u8],
        _is_unix_socket: bool,
    ) -> Result<(), Error> {
        self.user = Some(user.clone());
        Ok(())
    }
    fn set_port(&mut self, _port: &str) {}
    fn set_compression_level(&mut self, _level: i32) {}
    fn set_compression_algorithm(&mut self, _alg: isize) {}
    fn has_connection_admin_priv(&self) -> bool {
        true
    }
    fn set_client_capability(&mut self, capability: u32) {
        self.cap = capability;
    }
    fn set_collation(&mut self, _co_id: i32) -> Result<(), Error> {
        Ok(())
    }
    fn set_session_manager(&mut self, _sm: Option<Arc<dyn SessionManager>>) {}
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        self.proc_info.load_full()
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn kill_cancel(&self) -> KillCancel {
        self.kill_cancel.clone()
    }
    fn check_connection_alive_during_execute(&self) -> bool {
        matches!(self.mode, TestMode::SlowUntilKill { .. })
    }
    fn process_info_slot(&self) -> Arc<arc_swap::ArcSwapOption<ProcessInfo>> {
        Arc::clone(&self.proc_info)
    }
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }
    fn client_capability(&self) -> u32 {
        self.cap
    }
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let mut parsed = tidb_parser::parse("SELECT 1", &Default::default())
            .map_err(|e| errors::new(e.to_string()))?;
        let node = parsed.stmts.remove(0);
        Ok((
            vec![QueryStmt {
                raw_sql: sql.to_owned(),
                node: Box::new(node),
            }],
            Vec::new(),
        ))
    }
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        let sql = stmt.raw_sql.trim();
        if sql.eq_ignore_ascii_case("SELECT 1") {
            return Ok(Some(int_row_rs(&[("1", 1)])));
        }
        if sql.eq_ignore_ascii_case("SELECT @@max_allowed_packet,@@wait_timeout") {
            return Ok(Some(int_row_rs(&[
                ("@@max_allowed_packet", 64 << 20),
                ("@@wait_timeout", 28800),
            ])));
        }
        if sql.eq_ignore_ascii_case("SELECT @@max_allowed_packet,@@wait_timeout,@@socket") {
            return Ok(Some(int_row_rs(&[
                ("@@max_allowed_packet", 64 << 20),
                ("@@wait_timeout", 28800),
                ("@@socket", 0),
            ])));
        }
        match &self.mode {
            TestMode::SlowUntilKill {
                saw_probe_disconnect,
                saw_cooperative_abort,
            } => {
                if sql.eq_ignore_ascii_case("CHECK ALIVE") {
                    loop {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        if let Err(err) = self.killer.handle_signal() {
                            saw_probe_disconnect.store(true, Ordering::SeqCst);
                            return Err(err);
                        }
                    }
                }
                self.kill_cancel.cancelled().await;
                let err = self
                    .killer
                    .handle_signal()
                    .expect_err("kill signal must be set");
                if sql.eq_ignore_ascii_case("SLEEP FOREVER") {
                    saw_cooperative_abort.store(true, Ordering::SeqCst);
                }
                Err(err)
            }
            TestMode::BigResultSet { rows, row_len } => {
                let mut ft = new_field_type(mysql::TypeVarchar);
                ft.set_charset("utf8mb4");
                ft.set_collate("utf8mb4_bin");
                let col = Info {
                    name: "c".to_owned(),
                    tp: mysql::TypeVarchar,
                    charset: 46,
                    column_length: *row_len as u32,
                    ..Info::default()
                };
                let payload = vec![b'x'; *row_len];
                Ok(Some(Box::new(SimpleRowsRs {
                    cols: vec![col],
                    fts: vec![ft],
                    rows: vec![vec![Some(payload)]; *rows],
                    ints: Vec::new(),
                    idx: 0,
                    closed: false,
                })))
            }
        }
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

async fn start_server(
    mgr: Arc<ServerSessionManager>,
    mode: TestMode,
) -> (Arc<Server>, tokio::task::JoinHandle<()>) {
    let cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    let srv = Server::new_server(cfg, Arc::new(KillTestDriver { mode }), mgr, None).unwrap();
    srv.set_allow_ephemeral_port(true);
    srv.init_tidb_listener().unwrap();
    let srv_run = Arc::clone(&srv);
    let task = tokio::spawn(async move {
        let _ = srv_run.run().await;
    });
    (srv, task)
}

#[tokio::test]
async fn kill_query_returns_1317_and_keeps_conn_usable_and_recycles_id() {
    let mgr = ServerSessionManager::new_standalone();
    let (srv, task) = start_server(
        Arc::clone(&mgr),
        TestMode::SlowUntilKill {
            saw_probe_disconnect: Arc::new(AtomicBool::new(false)),
            saw_cooperative_abort: Arc::new(AtomicBool::new(false)),
        },
    )
    .await;
    let addr = srv.listen_addr().unwrap();

    let opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("root"))
            .prefer_socket(false),
    );
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    let conn_id = conn.id();
    assert_eq!(u64::from(conn_id), 2_097_154);

    let mgr_clone = Arc::clone(&mgr);
    let killer_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        mgr_clone.kill(u64::from(conn_id), true, false, false);
    });
    let err = conn
        .query_drop("SELECT SLEEP(10)")
        .await
        .expect_err("KILL QUERY must return 1317");
    killer_task.await.unwrap();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1317),
        other => panic!("expected MySQL ERR 1317, got {other:?}"),
    }

    // Connection must still be completely usable for the next query.
    let v: Option<i64> = conn.query_first("SELECT 1").await.unwrap();
    assert_eq!(v, Some(1));

    // Closing the connection unregisters it and recycles its connection ID.
    drop(conn);
    let deadline = Instant::now() + Duration::from_secs(2);
    while mgr.client_count() > 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(mgr.client_count(), 0);
    assert!(mgr.show_process_list().is_empty());

    srv.close().await;
    task.await.unwrap();
}

#[tokio::test]
async fn kill_connection_aborts_idle_and_active_client() {
    let mgr = ServerSessionManager::new_standalone();
    let saw_cooperative_abort = Arc::new(AtomicBool::new(false));
    let (srv, task) = start_server(
        Arc::clone(&mgr),
        TestMode::SlowUntilKill {
            saw_probe_disconnect: Arc::new(AtomicBool::new(false)),
            saw_cooperative_abort: Arc::clone(&saw_cooperative_abort),
        },
    )
    .await;
    let addr = srv.listen_addr().unwrap();

    let opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("root"))
            .prefer_socket(false),
    );

    // 1. Kill idle connection waiting in read_packet.
    let mut idle_conn = mysql_async::Conn::new(opts.clone()).await.unwrap();
    let idle_id = u64::from(idle_conn.id());
    mgr.kill(idle_id, false, false, false);
    let idle_err = idle_conn
        .query_drop("SELECT 1")
        .await
        .expect_err("killed idle connection must fail");
    assert!(
        !matches!(idle_err, mysql_async::Error::Server(_)),
        "expected transport disconnect, got {idle_err:?}"
    );
    drop(idle_conn);

    // 2. Kill active connection blocked inside query dispatch.
    let mut busy_conn = mysql_async::Conn::new(opts).await.unwrap();
    let busy_id = u64::from(busy_conn.id());
    let mgr_clone = Arc::clone(&mgr);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        mgr_clone.kill(busy_id, false, false, false);
    });
    let busy_err = busy_conn
        .query_drop("SLEEP FOREVER")
        .await
        .expect_err("KILL CONNECTION must sever active command");
    assert!(
        saw_cooperative_abort.load(Ordering::SeqCst),
        "KILL CONNECTION must let dispatch finish cooperatively with 1317 before socket shutdown"
    );
    assert!(
        !matches!(busy_err, mysql_async::Error::Server(_)),
        "expected transport disconnect, got {busy_err:?}"
    );
    drop(busy_conn);

    let deadline = Instant::now() + Duration::from_secs(2);
    while mgr.client_count() > 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(mgr.client_count(), 0);
    assert!(mgr.show_process_list().is_empty());

    srv.close().await;
    task.await.unwrap();
}

#[tokio::test]
async fn kill_query_during_write_result_set_never_tears_packet_frame() {
    let mgr = ServerSessionManager::new_standalone();
    let max_rows = 20_000;
    let (srv, task) = start_server(
        Arc::clone(&mgr),
        TestMode::BigResultSet {
            rows: max_rows,
            row_len: 2048,
        },
    )
    .await;
    let addr = srv.listen_addr().unwrap();

    let opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("root"))
            .prefer_socket(false),
    );
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    let conn_id = u64::from(conn.id());

    let mut stream_res = conn.query_iter("BIG").await.unwrap();
    let mut seen_rows = 0usize;
    let mut stream_err = None;
    let mut sent_kill = false;
    loop {
        match stream_res.next().await {
            Ok(Some(_row)) => {
                seen_rows += 1;
                if seen_rows == 10 && !sent_kill {
                    sent_kill = true;
                    mgr.kill(conn_id, true, false, false);
                }
            }
            Ok(None) => break,
            Err(e) => {
                stream_err = Some(e);
                break;
            }
        }
    }
    drop(stream_res);
    if !sent_kill {
        mgr.kill(conn_id, true, false, false);
    }
    if let Some(err) = stream_err {
        match err {
            mysql_async::Error::Server(se) => assert_eq!(se.code, 1317),
            other => panic!("mid-write kill must never corrupt packet framing, got {other:?}"),
        }
    }
    assert!(seen_rows <= max_rows);

    let ok: Option<i64> = conn.query_first("SELECT 1").await.unwrap();
    assert_eq!(ok, Some(1));

    drop(conn);
    srv.close().await;
    task.await.unwrap();
}

#[tokio::test]
async fn nonblocking_disconnect_probe_detects_client_shut_rdwr() {
    let mgr = ServerSessionManager::new_standalone();
    let saw_probe_disconnect = Arc::new(AtomicBool::new(false));
    let (srv, task) = start_server(
        Arc::clone(&mgr),
        TestMode::SlowUntilKill {
            saw_probe_disconnect: Arc::clone(&saw_probe_disconnect),
            saw_cooperative_abort: Arc::new(AtomicBool::new(false)),
        },
    )
    .await;
    let addr = srv.listen_addr().unwrap();

    let std_stream = std::net::TcpStream::connect(addr).unwrap();
    std_stream.set_nonblocking(true).unwrap();
    let mut stream = tokio::net::TcpStream::from_std(std_stream).unwrap();

    // Read InitialHandshake packet.
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await.unwrap();
    let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut hs = vec![0u8; len];
    stream.read_exact(&mut hs).await.unwrap();

    // Minimal HandshakeResponse41.
    let cap: u32 =
        mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
    let mut auth = Vec::new();
    auth.extend_from_slice(&cap.to_le_bytes());
    auth.extend_from_slice(&(64u32 << 20).to_le_bytes());
    auth.push(45);
    auth.extend_from_slice(&[0u8; 23]);
    auth.extend_from_slice(b"root\0\0mysql_native_password\0");
    let auth_len = (auth.len() as u32).to_le_bytes();
    stream
        .write_all(&[auth_len[0], auth_len[1], auth_len[2], 1])
        .await
        .unwrap();
    stream.write_all(&auth).await.unwrap();
    stream.flush().await.unwrap();

    // Read OK packet.
    stream.read_exact(&mut hdr).await.unwrap();
    let ok_len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut ok = vec![0u8; ok_len];
    stream.read_exact(&mut ok).await.unwrap();
    assert_eq!(ok[0], mysql::OKHeader);

    // Send COM_QUERY "CHECK ALIVE".
    let cmd = b"\x03CHECK ALIVE";
    let cmd_len = (cmd.len() as u32).to_le_bytes();
    stream
        .write_all(&[cmd_len[0], cmd_len[1], cmd_len[2], 0])
        .await
        .unwrap();
    stream.write_all(cmd).await.unwrap();
    stream.flush().await.unwrap();

    // Close peer TCP half cleanly (SHUT_RDWR).
    let std_sock = stream.into_std().unwrap();
    let _ = std_sock.shutdown(Shutdown::Both);
    drop(std_sock);

    // Wait up to 3s for SqlKiller's 1s throttled liveness probe to fire and unregister.
    let deadline = Instant::now() + Duration::from_secs(3);
    while (!saw_probe_disconnect.load(Ordering::SeqCst) || mgr.client_count() > 0)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        saw_probe_disconnect.load(Ordering::SeqCst),
        "SqlKiller 1s probe must detect peer SHUT_RDWR"
    );
    assert_eq!(mgr.client_count(), 0);
    assert!(mgr.show_process_list().is_empty());

    srv.close().await;
    task.await.unwrap();
}

struct PdLeaseDomain {
    mgr: Arc<ServerSessionManager>,
}

impl DomainHooks for PdLeaseDomain {
    fn server_id(&self) -> u64 {
        self.mgr.server_id()
    }
    fn is_lost_connection_to_pd(&self) -> bool {
        self.mgr.is_lost_connection_to_pd()
    }
}

#[tokio::test]
async fn server_rejects_connections_while_pd_lease_lost_and_accepts_once_restored() {
    let mgr = ServerSessionManager::new_with_config(0, false, true, true);
    assert!(mgr.is_lost_connection_to_pd());

    let (srv, task) = start_server(
        Arc::clone(&mgr),
        TestMode::SlowUntilKill {
            saw_probe_disconnect: Arc::new(AtomicBool::new(false)),
            saw_cooperative_abort: Arc::new(AtomicBool::new(false)),
        },
    )
    .await;
    srv.set_domain(Some(Arc::new(PdLeaseDomain {
        mgr: Arc::clone(&mgr),
    })));
    let addr = srv.listen_addr().unwrap();

    // While PD lease is lost, accept loop closes accepted sockets immediately without handshake
    // or ConnID allocation.
    let mut raw = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut buf = [0u8; 8];
    let n = tokio::time::timeout(Duration::from_secs(2), raw.read(&mut buf))
        .await
        .expect("rejected connection must close promptly")
        .unwrap();
    assert_eq!(n, 0, "expected immediate EOF when PD lease is lost");
    drop(raw);
    assert_eq!(mgr.client_count(), 0);

    // Restore server_id lease: accepted connection gets a valid global conn_id with server_id=1.
    mgr.set_server_id(1, true);
    assert!(!mgr.is_lost_connection_to_pd());
    let opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("root"))
            .prefer_socket(false),
    );
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    let (gcid, trunc) = tidb_sessionctx::globalconn::parse_conn_id(u64::from(conn.id())).unwrap();
    assert!(!trunc);
    assert_eq!(gcid.server_id, 1);
    let v: Option<i64> = conn.query_first("SELECT 1").await.unwrap();
    assert_eq!(v, Some(1));
    drop(conn);

    // Losing PD lease again causes subsequent connections to be rejected.
    mgr.set_server_id(1, false);
    assert!(mgr.is_lost_connection_to_pd());
    let mut raw2 = tokio::net::TcpStream::connect(addr).await.unwrap();
    let n2 = tokio::time::timeout(Duration::from_secs(2), raw2.read(&mut buf))
        .await
        .expect("rejected connection after PD loss must close promptly")
        .unwrap();
    assert_eq!(n2, 0);

    srv.close().await;
    task.await.unwrap();
}

#[tokio::test]
async fn kill_connection_unblocks_stalled_packet_writer_with_timeout() {
    let (_peer, server_stream) = tokio::io::duplex(64);
    let brc = BufferedReadConn::new(server_stream);
    let mut io = PacketIO::new(brc);
    let tok = ChildToken::new();
    io.set_conn_shutdown(Some(tok.clone()));

    let cancel_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        tok.cancel();
    });

    // Write enough bytes to fill both the BufWriter and the 64-byte duplex buffer so
    // write_packet / flush blocks until conn_shutdown interrupts it.
    let mut big = vec![b'z'; 4 + 64 * 1024];
    let res = tokio::time::timeout(Duration::from_secs(2), async {
        io.write_packet(&mut big).await?;
        io.flush().await
    })
    .await
    .expect("blocked packet writer must unblock on conn_shutdown");
    cancel_task.await.unwrap();
    assert!(
        res.is_err(),
        "stalled packet writer must return an error once conn_shutdown cancels"
    );
}
