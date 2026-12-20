//! Whole-line golden parity tests for MySQL protocol connection lifecycle, handshake EOF,
//! authentication / use-db failure, and partial-header logs on `tidb_server::server::Server`
//! (`specs/D00.3-logging/spec.md` §4.5).
//!
//! Dedicated integration test binary (installs global `MemorySink` at `debug` level).

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_trait::async_trait;
use mysql_async::{Opts, OptsBuilder};
use tidb_base::config::{Config, LogConfig};
use tidb_base::contextutil::SQLWarn;
use tidb_base::mysql::SelectPriv;
use tidb_base::{Error, errno, errors, mysql, terror};
use tidb_log::sink::{LogSink, MemorySink};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_privilege::auth_crypto::{hash_crypt, new_sha256_hash, sha256_hash};
use tidb_privilege::{Handle, MySQLPrivilege, UserPrivileges, UserRecord};
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

struct AuthTestDriver {
    handle: Arc<Handle>,
}

struct AuthTestCtx {
    conn_id: u64,
    cap: u32,
    handle: Arc<Handle>,
    user: Option<UserIdentity>,
    killer: Arc<SqlKiller>,
    proc_info: Arc<tidb_sessionctx::session_mgr::ProcessInfoSlot>,
}

#[async_trait]
impl IDriver for AuthTestDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        _collation: u8,
        dbname: &str,
        _tls_state: Option<Arc<tidb_base::tls::TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let killer = Arc::new(SqlKiller::default());
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        let _ = dbname;
        Ok(Box::new(AuthTestCtx {
            conn_id,
            cap: capability,
            handle: Arc::clone(&self.handle),
            user: None,
            killer,
            proc_info: Arc::new(tidb_sessionctx::session_mgr::ProcessInfoSlot::empty()),
        }))
    }
}

#[async_trait]
impl QueryCtx for AuthTestCtx {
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
        let up = UserPrivileges::new("", "", Arc::clone(&self.handle));
        up.match_identity(user, host, true)
            .ok_or_else(|| errors::new("user not found"))
    }
    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.handle));
        up.get_auth_plugin_for_connection(auth_user, auth_host)
    }
    async fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        let mut up = UserPrivileges::new("", "", Arc::clone(&self.handle));
        let Some((auth_user, auth_host)) = up.match_identity(&user.username, &user.hostname, true)
        else {
            let has_pwd = if auth_data.is_empty() { "NO" } else { "YES" };
            return Err(
                tidb_privilege::ErrAccessDenied.fast_gen_by_args(tidb_base::go_args!(
                    user.username.clone(),
                    user.hostname.clone(),
                    has_pwd
                )),
            );
        };
        let _info = up
            .connection_verification_async(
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
        up.auth_success(&auth_user, &auth_host);
        let mut u = user.clone();
        u.auth_username = auth_user;
        u.auth_hostname = auth_host;
        self.user = Some(u);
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
    fn process_info_slot(&self) -> Arc<tidb_sessionctx::session_mgr::ProcessInfoSlot> {
        Arc::clone(&self.proc_info)
    }
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }
    fn client_capability(&self) -> u32 {
        self.cap
    }
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let mut parsed =
            tidb_parser::parse(sql, &Default::default()).map_err(|e| errors::new(e.to_string()))?;
        let stmts = parsed
            .stmts
            .drain(..)
            .map(|node| QueryStmt::from_utf8(Box::new(node), sql.to_owned()))
            .collect();
        Ok((stmts, Vec::new()))
    }
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        if let tidb_parser::ast::Stmt::Use(u) = &*stmt.node {
            match u.db_name.as_str() {
                "test" => return Ok(None),
                "forbidden" => {
                    return Err(terror::ClassExecutor
                        .new_std(errno::ErrDBaccessDenied)
                        .fast_gen_by_args(tidb_base::go_args!("root", "127.0.0.1", "forbidden")));
                }
                db => {
                    return Err(terror::ClassSchema
                        .new_std(errno::ErrBadDB)
                        .fast_gen_by_args(tidb_base::go_args!(db.to_owned())));
                }
            }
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

/// Normalize only caller line numbers (`[file.rs:123]` -> `[file.rs:LINE]`) and ephemeral
/// loopback client ports (`127.0.0.1:54321` -> `127.0.0.1:PORT`) so assertions pin whole lines
/// in exact order with no extra or missing lines.
fn normalize_lines(raw: &str) -> Vec<String> {
    raw.lines()
        .map(|line| {
            let mut out = String::with_capacity(line.len());
            let bytes = line.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                if line[i..].starts_with(".rs:") {
                    out.push_str(".rs:LINE");
                    i += 4;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                } else if line[i..].starts_with("127.0.0.1:") {
                    out.push_str("127.0.0.1:PORT");
                    i += "127.0.0.1:".len();
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                } else {
                    let ch = line[i..].chars().next().unwrap();
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
            out
        })
        .collect()
}

/// Wait until the sink has produced at least `expected_lines` lines (bounded at 2s) and drain it.
async fn take_lines(sink: &MemorySink, expected_lines: usize) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut acc = Vec::new();
    loop {
        let chunk = String::from_utf8(sink.take()).unwrap();
        if !chunk.is_empty() {
            acc.extend(normalize_lines(&chunk));
        }
        if acc.len() >= expected_lines || tokio::time::Instant::now() >= deadline {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let tail = String::from_utf8(sink.take()).unwrap();
            if !tail.is_empty() {
                acc.extend(normalize_lines(&tail));
            }
            return acc;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn encode_handshake_response(caps: u32, user: &str, auth: &[u8], plugin: &str) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&caps.to_le_bytes());
    out.extend_from_slice(&(64u32 << 20).to_le_bytes());
    out.push(45);
    out.extend_from_slice(&[0u8; 23]);
    out.extend_from_slice(user.as_bytes());
    out.push(0);
    out.push(auth.len() as u8);
    out.extend_from_slice(auth);
    out.extend_from_slice(plugin.as_bytes());
    out.push(0);
    out
}

async fn write_pkt(stream: &mut TcpStream, seq: &mut u8, payload: &[u8]) {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        *seq,
    ];
    *seq = seq.wrapping_add(1);
    stream.write_all(&hdr).await.unwrap();
    if !payload.is_empty() {
        stream.write_all(payload).await.unwrap();
    }
    stream.flush().await.unwrap();
}

async fn read_pkt(stream: &mut TcpStream, seq: &mut u8) -> Vec<u8> {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await.unwrap();
    let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    *seq = hdr[3].wrapping_add(1);
    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await.unwrap();
    }
    body
}

#[tokio::test]
async fn handshake_eof_auth_failure_and_lifecycle_logs_match_go() {
    let sink = MemorySink::new();
    let lcfg = LogConfig {
        level: "debug".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    tidb_log::init_logger_with_sinks(&lcfg, "", Arc::clone(&sink) as Arc<dyn LogSink>, None)
        .unwrap();

    let mut snap = MySQLPrivilege::default();
    snap.push_user(UserRecord::new("%", "root", SelectPriv));
    snap.push_user(UserRecord::new("%", "locked", SelectPriv).with_account_locked(true));
    snap.push_user(UserRecord::new("%", "expired", SelectPriv).with_password_expired(true));
    let sha2_hash = String::from_utf8(hash_crypt(
        b"secret123",
        b"01234567890123456789",
        5000,
        sha256_hash,
        new_sha256_hash,
    ))
    .unwrap();
    snap.push_user(
        UserRecord::new("%", "sha2_user", SelectPriv)
            .with_auth_string(sha2_hash)
            .with_auth_plugin(mysql::AuthCachingSha2Password),
    );
    snap.sort_all();
    let handle = Arc::new(Handle::new(snap));

    let cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    let srv = Server::new_server(
        cfg,
        Arc::new(AuthTestDriver { handle }),
        ServerSessionManager::new_simple(),
        None,
    )
    .unwrap();
    srv.set_allow_ephemeral_port(true);
    let _ = sink.take();
    srv.init_tidb_listener().unwrap();
    let addr = srv.listen_addr().unwrap();

    // Startup line.
    let startup = take_lines(&sink, 1).await;
    assert_eq!(
        startup,
        vec![
            "[INFO] [server.rs:LINE] [\"server is running MySQL protocol\"] [addr=127.0.0.1:PORT]"
        ]
    );

    let srv_run = Arc::clone(&srv);
    let run_task = tokio::spawn(async move {
        let _ = srv_run.run().await;
    });

    // 1. Raw TCP connect, read initial handshake greeting, then close (EOF).
    let mut raw = TcpStream::connect(addr).await.unwrap();
    let mut buf = [0u8; 256];
    let _ = raw.read(&mut buf).await.unwrap();
    drop(raw);

    let eof_lines = take_lines(&sink, 3).await;
    assert_eq!(
        eof_lines,
        vec![
            "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]",
            "[DEBUG] [conn.rs:LINE] [\"wait handshake response fail due to connection has be closed by client-side\"] [conn=1]",
            "[DEBUG] [server.rs:LINE] [EOF] [conn=1] [\"remote addr\"=127.0.0.1:PORT]",
        ]
    );

    // 2. Unknown user (mysql_async sets CLIENT_PLUGIN_AUTH): Go rejects in checkAuthPlugin
    //    before any auth switch with `[server:1045]` and logs `"failed to check the user
    //    authplugin"` + `"Server.onConn handshake"`.
    let bad_opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("nobody")),
    );
    assert!(mysql_async::Conn::new(bad_opts).await.is_err());

    let unknown_user_lines = take_lines(&sink, 3).await;
    assert_eq!(
        unknown_user_lines,
        vec![
            "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]",
            "[WARN] [conn.rs:LINE] [\"failed to check the user authplugin\"] [conn=2] [error=\"[server:1045]Access denied for user 'nobody'@'127.0.0.1' (using password: NO)\"]",
            "[WARN] [server.rs:LINE] [\"Server.onConn handshake\"] [conn=2] [error=\"[server:1045]Access denied for user 'nobody'@'127.0.0.1' (using password: NO)\"] [\"remote addr\"=127.0.0.1:PORT]",
        ]
    );

    // 3. Existing user with wrong password: fails openSessionAndDoAuth with `[privilege:1045]`.
    let wrong_pw_opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("root"))
            .pass(Some("wrong-password")),
    );
    assert!(mysql_async::Conn::new(wrong_pw_opts).await.is_err());

    let wrong_pw_lines = take_lines(&sink, 3).await;
    assert_eq!(
        wrong_pw_lines,
        vec![
            "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]",
            "[WARN] [conn.rs:LINE] [\"open new session or authentication failure\"] [conn=3] [error=\"[privilege:1045]Access denied for user 'root'@'127.0.0.1' (using password: YES)\"]",
            "[WARN] [server.rs:LINE] [\"Server.onConn handshake\"] [conn=3] [error=\"[privilege:1045]Access denied for user 'root'@'127.0.0.1' (using password: YES)\"] [\"remote addr\"=127.0.0.1:PORT]",
        ]
    );

    // 4. Handshake use_db failure: `[schema:1049]` RFC prefix on both WARN lines.
    let bad_db_opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("root"))
            .db_name(Some("no_such_db")),
    );
    assert!(mysql_async::Conn::new(bad_db_opts).await.is_err());

    let db_lines = take_lines(&sink, 3).await;
    assert_eq!(
        db_lines,
        vec![
            "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]",
            "[WARN] [conn.rs:LINE] [\"open new session or authentication failure\"] [conn=4] [error=\"[schema:1049]Unknown database 'no_such_db'\"]",
            "[WARN] [server.rs:LINE] [\"Server.onConn handshake\"] [conn=4] [error=\"[schema:1049]Unknown database 'no_such_db'\"] [\"remote addr\"=127.0.0.1:PORT]",
        ]
    );

    // 5. Partial header during handshake: Go `io.ErrUnexpectedEOF` ("unexpected EOF") ->
    //    DEBUG `"wait handshake response fail"` + WARN `"Server.onConn handshake"`.
    let mut partial = TcpStream::connect(addr).await.unwrap();
    let _ = partial.read(&mut buf).await.unwrap();
    partial.write_all(&[0x05, 0x00]).await.unwrap();
    drop(partial);

    let partial_lines = take_lines(&sink, 3).await;
    assert_eq!(
        partial_lines,
        vec![
            "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]",
            "[DEBUG] [conn.rs:LINE] [\"wait handshake response fail\"] [conn=5] [error=\"unexpected EOF\"]",
            "[WARN] [server.rs:LINE] [\"Server.onConn handshake\"] [conn=5] [error=\"unexpected EOF\"] [\"remote addr\"=127.0.0.1:PORT]",
        ]
    );

    // 6. Locked account with valid password: `[privilege:3118]` on both handshake WARN lines.
    let locked_opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("locked")),
    );
    assert!(mysql_async::Conn::new(locked_opts).await.is_err());

    let locked_lines = take_lines(&sink, 4).await;
    assert_eq!(
        locked_lines,
        vec![
            "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]",
            "[INFO] [privileges.rs:LINE] [\"Access denied for authUser 'locked'@'%'. Account is locked.\"]",
            "[WARN] [conn.rs:LINE] [\"open new session or authentication failure\"] [conn=6] [error=\"[privilege:3118]Access denied for user 'locked'@'127.0.0.1'. Account is locked.\"]",
            "[WARN] [server.rs:LINE] [\"Server.onConn handshake\"] [conn=6] [error=\"[privilege:3118]Access denied for user 'locked'@'127.0.0.1'. Account is locked.\"] [\"remote addr\"=127.0.0.1:PORT]",
        ]
    );

    // 7. Handshake use_db access denied (1044): `[executor:1044]` on both handshake WARN lines.
    let denied_db_opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("root"))
            .db_name(Some("forbidden")),
    );
    assert!(mysql_async::Conn::new(denied_db_opts).await.is_err());

    let denied_db_lines = take_lines(&sink, 3).await;
    assert_eq!(
        denied_db_lines,
        vec![
            "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]",
            "[WARN] [conn.rs:LINE] [\"open new session or authentication failure\"] [conn=7] [error=\"[executor:1044]Access denied for user 'root'@'127.0.0.1' to database 'forbidden'\"]",
            "[WARN] [server.rs:LINE] [\"Server.onConn handshake\"] [conn=7] [error=\"[executor:1044]Access denied for user 'root'@'127.0.0.1' to database 'forbidden'\"] [\"remote addr\"=127.0.0.1:PORT]",
        ]
    );

    // 8. Expired password with valid password: `[privilege:1862]` on both handshake WARN lines.
    let expired_opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("expired")),
    );
    assert!(mysql_async::Conn::new(expired_opts).await.is_err());

    let expired_lines = take_lines(&sink, 3).await;
    assert_eq!(
        expired_lines,
        vec![
            "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]",
            "[WARN] [conn.rs:LINE] [\"open new session or authentication failure\"] [conn=8] [error=\"[privilege:1862]Your password has expired. To log in you must change it using a client that supports expired passwords.\"]",
            "[WARN] [server.rs:LINE] [\"Server.onConn handshake\"] [conn=8] [error=\"[privilege:1862]Your password has expired. To log in you must change it using a client that supports expired passwords.\"] [\"remote addr\"=127.0.0.1:PORT]",
        ]
    );

    // 9. Successful connection + clean disconnect.
    let ok_opts = Opts::from(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(addr.port())
            .user(Some("root")),
    );
    let conn = mysql_async::Conn::new(ok_opts).await.unwrap();
    conn.disconnect().await.unwrap();

    let ok_lines = take_lines(&sink, 3).await;
    assert_eq!(
        ok_lines,
        vec![
            "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]",
            "[DEBUG] [server.rs:LINE] [\"new connection\"] [conn=9] [remoteAddr=127.0.0.1:PORT]",
            "[DEBUG] [server.rs:LINE] [\"connection closed\"] [conn=9]",
        ]
    );

    // 10 & 11. caching_sha2_password empty auth (`[]` from drivers and `[0x00]` from libmysqlclient)
    //          against a non-empty hash: both pin `[privilege:1045]...(using password: NO)` on wire
    //          and in whole-line handshake logs.
    for (idx, empty_payload) in [&b""[..], &b"\0"[..]].into_iter().enumerate() {
        let conn_id = 10 + idx;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut seq = 0u8;
        let _hs = read_pkt(&mut stream, &mut seq).await;
        let caps = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientLongPassword;
        let resp = encode_handshake_response(
            caps,
            "sha2_user",
            empty_payload,
            mysql::AuthCachingSha2Password,
        );
        write_pkt(&mut stream, &mut seq, &resp).await;
        let mut pkt = read_pkt(&mut stream, &mut seq).await;
        assert_eq!(pkt[0], mysql::EOFHeader, "expected AuthSwitchRequest");
        write_pkt(&mut stream, &mut seq, empty_payload).await;
        pkt = read_pkt(&mut stream, &mut seq).await;
        assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet");
        assert_eq!(u16::from_le_bytes([pkt[1], pkt[2]]), 1045);
        assert_eq!(
            std::str::from_utf8(&pkt[9..]).unwrap(),
            "Access denied for user 'sha2_user'@'127.0.0.1' (using password: NO)"
        );

        let lines = take_lines(&sink, 3).await;
        assert_eq!(
            lines,
            vec![
                "[DEBUG] [server.rs:LINE] [\"accept new connection success\"]".to_owned(),
                format!(
                    "[WARN] [conn.rs:LINE] [\"open new session or authentication failure\"] [conn={conn_id}] [error=\"[privilege:1045]Access denied for user 'sha2_user'@'127.0.0.1' (using password: NO)\"]"
                ),
                format!(
                    "[WARN] [server.rs:LINE] [\"Server.onConn handshake\"] [conn={conn_id}] [error=\"[privilege:1045]Access denied for user 'sha2_user'@'127.0.0.1' (using password: NO)\"] [\"remote addr\"=127.0.0.1:PORT]"
                ),
            ]
        );
    }

    srv.close().await;
    let _ = run_task.await;
}
