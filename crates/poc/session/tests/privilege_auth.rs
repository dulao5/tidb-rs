//! Wire-protocol handshake and `COM_INIT_DB` tests backed by `tidb_privilege::Handle` and
//! `tidb_privilege::UserPrivileges` (the exact auth surface `PocQueryCtx` delegates to).
//!
//! Runs completely offline against a loopback `tidb_server::server::Server` without requiring PD
//! or TiKV.

use std::any::Any;
use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::config::Config;
use tidb_base::contextutil::SQLWarn;
use tidb_base::mysql::{PrivilegeType, SelectPriv};
use tidb_base::{Error, errno, errors, mysql, terror};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_privilege::auth_crypto::{hash_crypt, new_sha256_hash, sha256_hash};
use tidb_privilege::{
    DbRecord, GlobalPrivRecord, Handle, MySQLPrivilege, PrivilegeManager, UserPrivileges,
    UserRecord,
};
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PASSWORD: &str = "p4ssword!";
const BASE_CAPS: u32 = mysql::ClientProtocol41
    | mysql::ClientSecureConnection
    | mysql::ClientPluginAuth
    | mysql::ClientLongPassword;

fn native_hash(password: &str) -> String {
    use sha1::Digest as _;
    if password.is_empty() {
        return String::new();
    }
    let s1 = sha1::Sha1::digest(password.as_bytes());
    let s2 = sha1::Sha1::digest(s1);
    let mut out = String::with_capacity(41);
    out.push('*');
    for b in s2 {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02X}");
    }
    out
}

fn native_scramble(password: &str, salt: &[u8]) -> Vec<u8> {
    use sha1::Digest as _;
    if password.is_empty() {
        return Vec::new();
    }
    let s1 = sha1::Sha1::digest(password.as_bytes());
    let s2 = sha1::Sha1::digest(s1);
    let mut h = sha1::Sha1::new();
    h.update(salt);
    h.update(s2);
    let mask = h.finalize();
    let mut out = vec![0u8; 20];
    for i in 0..20 {
        out[i] = s1[i] ^ mask[i];
    }
    out
}

fn sha2_hash(password: &str) -> String {
    let salt = b"01234567890123456789";
    String::from_utf8(hash_crypt(
        password.as_bytes(),
        salt,
        5000,
        sha256_hash,
        new_sha256_hash,
    ))
    .unwrap()
}

struct PrivTestDriver {
    handle: Arc<Handle>,
}

struct PrivTestCtx {
    conn_id: u64,
    handle: Arc<Handle>,
    auth_user: String,
    auth_host: String,
    pm: Option<UserPrivileges>,
    user: Option<UserIdentity>,
    killer: Arc<SqlKiller>,
    proc_info: Arc<tidb_sessionctx::session_mgr::ProcessInfoSlot>,
    cap: u32,
}

#[async_trait]
impl IDriver for PrivTestDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        _collation: u8,
        _dbname: &str,
        _tls_state: Option<Arc<tidb_base::tls::TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let killer = Arc::new(SqlKiller::default());
        killer
            .conn_id
            .store(conn_id, std::sync::atomic::Ordering::SeqCst);
        Ok(Box::new(PrivTestCtx {
            conn_id,
            handle: Arc::clone(&self.handle),
            auth_user: String::new(),
            auth_host: String::new(),
            pm: None,
            user: None,
            killer,
            proc_info: Arc::new(tidb_sessionctx::session_mgr::ProcessInfoSlot::empty()),
            cap: capability,
        }))
    }
}

#[async_trait]
impl QueryCtx for PrivTestCtx {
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
            "init_connect" => Ok(String::new()),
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
        self.auth_user = auth_user.clone();
        self.auth_host = auth_host.clone();
        self.pm = Some(up);
        let mut u = user.clone();
        u.auth_username = auth_user;
        u.auth_hostname = auth_host;
        self.user = Some(u);
        Ok(())
    }
    fn auth_without_verification(&mut self, user: &UserIdentity) -> bool {
        self.user = Some(user.clone());
        true
    }
    fn set_port(&mut self, _port: &str) {}
    fn set_compression_level(&mut self, _level: i32) {}
    fn set_compression_algorithm(&mut self, _alg: isize) {}
    fn has_connection_admin_priv(&self) -> bool {
        false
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
            let db = u.db_name.as_str();
            let visible = self.pm.as_ref().is_some_and(|pm| pm.db_is_visible(&[], db));
            if !visible {
                return Err(terror::ClassExecutor
                    .new_std(errno::ErrDBaccessDenied)
                    .fast_gen_by_args(tidb_base::go_args!(
                        self.auth_user.clone(),
                        self.auth_host.clone(),
                        db.to_owned()
                    )));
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

struct WireConn {
    stream: TcpStream,
    seq: u8,
}

impl WireConn {
    async fn read_packet(&mut self) -> Vec<u8> {
        let mut hdr = [0u8; 4];
        self.stream.read_exact(&mut hdr).await.unwrap();
        let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
        self.seq = hdr[3].wrapping_add(1);
        let mut body = vec![0u8; len];
        if len > 0 {
            self.stream.read_exact(&mut body).await.unwrap();
        }
        body
    }

    async fn write_packet(&mut self, payload: &[u8]) {
        let len = payload.len();
        let hdr = [
            (len & 0xff) as u8,
            ((len >> 8) & 0xff) as u8,
            ((len >> 16) & 0xff) as u8,
            self.seq,
        ];
        self.seq = self.seq.wrapping_add(1);
        self.stream.write_all(&hdr).await.unwrap();
        if !payload.is_empty() {
            self.stream.write_all(payload).await.unwrap();
        }
        self.stream.flush().await.unwrap();
    }

    fn reset_sequence(&mut self) {
        self.seq = 0;
    }
}

fn encode_handshake_response(
    caps: u32,
    user: &str,
    auth: &[u8],
    db: Option<&str>,
    plugin: &str,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&caps.to_le_bytes());
    out.extend_from_slice(&(64u32 << 20).to_le_bytes());
    out.push(45);
    out.extend_from_slice(&[0u8; 23]);
    out.extend_from_slice(user.as_bytes());
    out.push(0);
    out.push(auth.len() as u8);
    out.extend_from_slice(auth);
    if let Some(d) = db {
        out.extend_from_slice(d.as_bytes());
        out.push(0);
    }
    out.extend_from_slice(plugin.as_bytes());
    out.push(0);
    out
}

fn parse_err_packet(pkt: &[u8]) -> (u16, String, String) {
    assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet, got {pkt:?}");
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    assert_eq!(pkt[3], b'#', "expected SQLSTATE marker in {pkt:?}");
    let state = String::from_utf8(pkt[4..9].to_vec()).unwrap();
    let msg = String::from_utf8(pkt[9..].to_vec()).unwrap();
    (code, state, msg)
}

async fn raw_handshake(
    addr: SocketAddr,
    user: &str,
    password: &str,
    db: Option<&str>,
) -> (WireConn, Vec<u8>) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let mut io = WireConn { stream, seq: 0 };
    let hs = io.read_packet().await;
    assert_eq!(hs[0], 10);
    let ver_end = hs.iter().position(|&b| b == 0).unwrap();
    let p = ver_end + 1 + 4;
    let mut salt = hs[p..p + 8].to_vec();
    let p2 = p + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
    salt.extend_from_slice(&hs[p2..p2 + 12]);
    let scramble = native_scramble(password, &salt);
    let caps = if db.is_some() {
        BASE_CAPS | mysql::ClientConnectWithDB
    } else {
        BASE_CAPS
    };
    let resp = encode_handshake_response(caps, user, &scramble, db, mysql::AuthNativePassword);
    io.write_packet(&resp).await;
    let reply = io.read_packet().await;
    (io, reply)
}

async fn start_server(
    handle: Arc<Handle>,
) -> (SocketAddr, Arc<Server>, tokio::task::JoinHandle<()>) {
    let cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    let mgr = ServerSessionManager::new_standalone();
    let srv = Server::new_server(cfg, Arc::new(PrivTestDriver { handle }), mgr, None).unwrap();
    srv.set_allow_ephemeral_port(true);
    srv.init_tidb_listener().unwrap();
    let addr = srv.listen_addr().unwrap();
    let srv_run = Arc::clone(&srv);
    let task = tokio::spawn(async move {
        let _ = srv_run.run().await;
    });
    (addr, srv, task)
}

fn build_fixture() -> Arc<Handle> {
    let pw = native_hash(PASSWORD);
    let mut snap = MySQLPrivilege::default();

    // 1. Unlocked account with SELECT on `test` only.
    snap.push_user(
        UserRecord::new("127.0.%", "u_ok", PrivilegeType(0))
            .with_auth_string(pw.clone())
            .with_auth_plugin(mysql::AuthNativePassword),
    );
    snap.push_db(DbRecord::new("u_ok", "127.0.%", "test", SelectPriv));

    // 2. Locked account.
    snap.push_user(
        UserRecord::new("127.0.%", "u_locked", PrivilegeType(0))
            .with_auth_string(pw.clone())
            .with_account_locked(true),
    );

    // 3. Non-native plugin accounts + malformed caching_sha2 hash (fail closed),
    //    plus valid empty-password & non-empty caching_sha2_password accounts.
    for (name, plugin, auth_str) in [
        ("u_token", mysql::AuthTiDBAuthToken, ""),
        ("u_socket", mysql::AuthSocket, ""),
        ("u_ldap", mysql::AuthLDAPSimple, ""),
        (
            "u_sha2_malformed",
            mysql::AuthCachingSha2Password,
            "$A$005$broken",
        ),
    ] {
        snap.push_user(
            UserRecord::new("%", name, SelectPriv)
                .with_auth_string(auth_str)
                .with_auth_plugin(plugin),
        );
    }
    snap.push_user(
        UserRecord::new("%", "u_sha2_empty", SelectPriv)
            .with_auth_string("")
            .with_auth_plugin(mysql::AuthCachingSha2Password),
    );
    snap.push_user(
        UserRecord::new("%", "u_sha2_empty_expired", SelectPriv)
            .with_auth_string("")
            .with_auth_plugin(mysql::AuthCachingSha2Password)
            .with_password_expired(true),
    );
    snap.push_user(
        UserRecord::new("%", "u_sha2_ok", SelectPriv)
            .with_auth_string(sha2_hash(PASSWORD))
            .with_auth_plugin(mysql::AuthCachingSha2Password),
    );

    // 4. Restricted login accounts: SSL required, broken global_priv, expired, lifetime.
    snap.push_user(UserRecord::new("%", "u_ssl", SelectPriv).with_auth_string(pw.clone()));
    snap.push_global_priv(GlobalPrivRecord::new("u_ssl", "%", true, false));

    snap.push_user(UserRecord::new("%", "u_broken_gp", SelectPriv).with_auth_string(pw.clone()));
    snap.push_global_priv(GlobalPrivRecord::new("u_broken_gp", "%", false, true));

    let local_loc = tidb_base::gostd::time::local();
    let now = tidb_base::gostd::time::now().in_loc(&local_loc);

    snap.push_user(
        UserRecord::new("%", "u_expired", SelectPriv)
            .with_auth_string(pw.clone())
            .with_password_expired(true),
    );
    snap.push_user(
        UserRecord::new("%", "u_expired_locked", SelectPriv)
            .with_auth_string(pw.clone())
            .with_account_locked(true)
            .with_password_expired(true),
    );
    snap.push_user(
        UserRecord::new("%", "u_lifetime_fresh", SelectPriv)
            .with_auth_string(pw.clone())
            .with_password_lifetime(Some(30))
            .with_password_last_changed(Some(now.add_date(0, 0, -5))),
    );
    snap.push_user(
        UserRecord::new("%", "u_lifetime_expired", SelectPriv)
            .with_auth_string(pw.clone())
            .with_password_lifetime(Some(30))
            .with_password_last_changed(Some(now.add_date(0, 0, -31))),
    );
    snap.push_user(
        UserRecord::new("%", "u_lifetime_null_ts", SelectPriv)
            .with_auth_string(pw)
            .with_password_lifetime(Some(30)),
    );

    snap.sort_all();
    Arc::new(Handle::new(snap))
}

#[tokio::test(flavor = "multi_thread")]
async fn wire_handshake_enforces_locked_plugins_restrictions_and_use_db() {
    let handle = build_fixture();
    let (addr, srv, task) = start_server(handle).await;

    // Locked account + right password -> 3118 (HY000) with exact Go message.
    let (_, reply) = raw_handshake(addr, "u_locked", PASSWORD, None).await;
    let (code, state, msg) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (3118, "HY000"));
    assert_eq!(
        msg,
        "Access denied for user 'u_locked'@'127.0.0.1'. Account is locked."
    );

    // Locked account + wrong password -> 1045 (28000).
    let (_, reply) = raw_handshake(addr, "u_locked", "wrong", None).await;
    let (code, state, _) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (1045, "28000"));

    // Locked AND expired account + right password -> 3118 (locked precedes expired, matching Go).
    let (_, reply) = raw_handshake(addr, "u_expired_locked", PASSWORD, None).await;
    let (code, state, msg) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (3118, "HY000"));
    assert_eq!(
        msg,
        "Access denied for user 'u_expired_locked'@'127.0.0.1'. Account is locked."
    );

    // Expired accounts + right password -> 1862 (HY000) with exact Go message (also precedes use_db 1044).
    const EXPIRED_MSG: &str = "Your password has expired. To log in you must change it using a client that supports expired passwords.";
    for (user, db) in [
        ("u_expired", None),
        ("u_expired", Some("forbidden")),
        ("u_lifetime_expired", None),
        ("u_lifetime_null_ts", None),
    ] {
        let (_, reply) = raw_handshake(addr, user, PASSWORD, db).await;
        let (code, state, msg) = parse_err_packet(&reply);
        assert_eq!(
            (code, state.as_str()),
            (1862, "HY000"),
            "expired user {user} (db={db:?}) must return 1862: {msg}"
        );
        assert_eq!(msg, EXPIRED_MSG);
    }

    // Expired account + wrong password -> 1045 (28000) (password check precedes 1862).
    let (_, reply) = raw_handshake(addr, "u_expired", "wrong", None).await;
    let (code, state, _) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (1045, "28000"));

    // Expired passwordless caching_sha2_password account -> Go GetAuthPluginForConnection returns
    // "" for empty auth_string so no AuthSwitchRequest is needed: 1862 on empty auth, 1045 on wrong auth.
    let (_, reply) = raw_handshake(addr, "u_sha2_empty_expired", "", None).await;
    let (code, state, msg) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (1862, "HY000"));
    assert_eq!(msg, EXPIRED_MSG);

    let (_, reply) = raw_handshake(addr, "u_sha2_empty_expired", "wrong", None).await;
    let (code, state, _) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (1045, "28000"));

    // Unsupported/restricted plugins & broken global_priv over plain TCP -> fail closed with 1045 (28000).
    for (user, pw) in [
        ("u_ssl", PASSWORD),
        ("u_broken_gp", PASSWORD),
        ("u_socket", ""),
    ] {
        let (_, reply) = raw_handshake(addr, user, pw, None).await;
        let (code, state, msg) = parse_err_packet(&reply);
        assert_eq!(
            (code, state.as_str()),
            (1045, "28000"),
            "user {user} must fail closed: {msg}"
        );
    }

    // Auth-switched plugins (tidb_auth_token, ldap, malformed caching_sha2) fail closed with 1045.
    for (user, resp) in [
        ("u_token", &b""[..]),
        ("u_ldap", &b""[..]),
        ("u_sha2_malformed", &b"bad"[..]),
    ] {
        let (mut io, reply) = raw_handshake(addr, user, "", None).await;
        let final_reply = if reply[0] == mysql::EOFHeader {
            io.write_packet(resp).await;
            let next = io.read_packet().await;
            if next == [0x01, 0x04] {
                io.write_packet(b"p4ssword!\0").await;
                io.read_packet().await
            } else {
                next
            }
        } else {
            reply
        };
        let (code, state, msg) = parse_err_packet(&final_reply);
        assert_eq!(
            (code, state.as_str()),
            (1045, "28000"),
            "user {user} must fail closed: {msg}"
        );
    }

    // Passwordless caching_sha2_password succeeds on empty auth and rejects non-empty auth.
    let (_, reply) = raw_handshake(addr, "u_sha2_empty", "", None).await;
    assert_eq!(
        reply[0],
        mysql::OKHeader,
        "passwordless caching_sha2_password must succeed: {reply:?}"
    );

    let (_, reply) = raw_handshake(addr, "u_sha2_empty", "wrong", None).await;
    let (code, state, _) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (1045, "28000"));

    // Non-empty caching_sha2_password over plain TCP switches to caching_sha2_password and
    // rejects non-empty auth immediately with 1045 under Ruling R39 (never requests cleartext).
    let (mut io, reply) = raw_handshake(addr, "u_sha2_ok", PASSWORD, None).await;
    assert_eq!(
        reply[0],
        mysql::EOFHeader,
        "expected AuthSwitchRequest for caching_sha2_password, got {reply:?}"
    );
    assert!(
        reply[1..].starts_with(b"caching_sha2_password\0"),
        "expected caching_sha2_password plugin in AuthSwitchRequest, got {reply:?}"
    );
    io.write_packet(b"initial-non-empty-auth").await;
    let reply = io.read_packet().await;
    let (code, state, _) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (1045, "28000"));

    // Account with explicit 30-day lifetime rotated 5 days ago -> OK.
    let (_, reply) = raw_handshake(addr, "u_lifetime_fresh", PASSWORD, None).await;
    assert_eq!(
        reply[0],
        mysql::OKHeader,
        "fresh lifetime account must succeed: {reply:?}"
    );

    // Handshake with unauthorized default database -> 1044 (42000).
    let (_, reply) = raw_handshake(addr, "u_ok", PASSWORD, Some("secret")).await;
    let (code, state, msg) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (1044, "42000"));
    assert_eq!(
        msg,
        "Access denied for user 'u_ok'@'127.0.%' to database 'secret'"
    );

    // Handshake with authorized default database -> OK, then COM_INIT_DB to unauthorized db -> 1044.
    let (mut io, reply) = raw_handshake(addr, "u_ok", PASSWORD, Some("test")).await;
    assert_eq!(
        reply[0],
        mysql::OKHeader,
        "expected OK packet, got {reply:?}"
    );

    io.reset_sequence();
    let mut pkt = vec![mysql::ComInitDB];
    pkt.extend_from_slice(b"secret");
    io.write_packet(&pkt).await;
    let reply = io.read_packet().await;
    let (code, state, msg) = parse_err_packet(&reply);
    assert_eq!((code, state.as_str()), (1044, "42000"));
    assert_eq!(
        msg,
        "Access denied for user 'u_ok'@'127.0.%' to database 'secret'"
    );

    srv.close().await;
    let _ = task.await;

    // When `@@global.default_password_lifetime = 90`:
    // - fresh account with `password_lifetime IS NULL` logs in (OK),
    // - expired (100d old) or NULL-timestamp account with `password_lifetime IS NULL` returns 1862,
    // - 100d old `PASSWORD EXPIRE NEVER` (`Some(0)`) still logs in (OK).
    let local_loc = tidb_base::gostd::time::local();
    let now = tidb_base::gostd::time::now().in_loc(&local_loc);
    let pw = native_hash(PASSWORD);
    let mut snap2 = MySQLPrivilege::default();
    snap2.set_default_password_lifetime(90);
    snap2.push_user(
        UserRecord::new("%", "u_default_fresh", SelectPriv)
            .with_auth_string(pw.clone())
            .with_password_last_changed(Some(now.add_date(0, 0, -10))),
    );
    snap2.push_user(
        UserRecord::new("%", "u_default_expired", SelectPriv)
            .with_auth_string(pw.clone())
            .with_password_last_changed(Some(now.add_date(0, 0, -100))),
    );
    snap2.push_user(UserRecord::new("%", "u_null_ts", SelectPriv).with_auth_string(pw.clone()));
    snap2.push_user(
        UserRecord::new("%", "u_never_lt", SelectPriv)
            .with_auth_string(pw)
            .with_password_lifetime(Some(0))
            .with_password_last_changed(Some(now.add_date(0, 0, -100))),
    );
    snap2.sort_all();
    let handle2 = Arc::new(Handle::new(snap2));
    let (addr2, srv2, task2) = start_server(handle2).await;

    let (_, reply) = raw_handshake(addr2, "u_default_fresh", PASSWORD, None).await;
    assert_eq!(
        reply[0],
        mysql::OKHeader,
        "fresh default-lifetime account must succeed: {reply:?}"
    );
    for expired in ["u_default_expired", "u_null_ts"] {
        let (_, reply) = raw_handshake(addr2, expired, PASSWORD, None).await;
        let (code, state, msg) = parse_err_packet(&reply);
        assert_eq!(
            (code, state.as_str()),
            (1862, "HY000"),
            "{expired} must return 1862: {msg}"
        );
        assert_eq!(msg, EXPIRED_MSG);
    }
    let (_, reply) = raw_handshake(addr2, "u_never_lt", PASSWORD, None).await;
    assert_eq!(
        reply[0],
        mysql::OKHeader,
        "PASSWORD EXPIRE NEVER must succeed: {reply:?}"
    );

    srv2.close().await;
    let _ = task2.await;
}
