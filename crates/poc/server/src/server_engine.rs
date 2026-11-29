//! Part 2a MySQL server loop for `--protocol-engine=server`.
//!
//! Wires `tidb-server`'s `BufferedReadConn`, `PacketIO`, `ClientConn`, `IDriver` (`PocDriver`),
//! `QueryCtx`, and streaming `ClientConn::write_result_set` into the live `tidb-server` binary.
//!
//! Authentication reuses the existing Go-ported `tidb-mysql-protocol` handshake codec, random salt
//! generator, `Credential::verify_native`, and `Factory::lookup_account` (populated from live
//! `mysql.user` / `mysql.global_priv` tables), binding `auth_user` / `auth_host` strictly from a
//! verified account match and failing closed otherwise. Full Go-ported `ClientConn::handshake()`
//! (including TLS upgrade and `caching_sha2_password` full auth) replaces this handshake in D03.1
//! Part 2b, and `ClientConn::run()` / `dispatch()` replaces the command loop in Part 2c.

use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use poc_session::server_driver::PocDriver;
use tidb_base::{Error, mysql};
use tidb_mysql_protocol::ConnectionInfo;
use tidb_mysql_protocol::auth::{AccountAuth, Credential, generate_salt};
use tidb_mysql_protocol::constants::capability::CLIENT_SSL;
use tidb_mysql_protocol::error::SqlError;
use tidb_mysql_protocol::handshake::{HandshakeResponse, InitialHandshake, auth_switch_request};
use tidb_runtime::ExecPool;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::{
    CONN_STATUS_DISPATCHING, CONN_STATUS_READING, CONN_STATUS_SHUTDOWN, ClientConn,
};
use tidb_server::driver::{IDriver, QueryCtx};
use tidb_server::session_mgr::{ConnControl, ServerSessionManager};
use tidb_sessionctx::session_mgr::SessionManager;
use tokio::net::TcpListener;

/// Capabilities advertised by the Part 2a server engine handshake (no TLS yet; TLS lands in 2b).
const SERVER_ENGINE_CAPABILITIES: u32 = mysql::ClientLongPassword
    | mysql::ClientFoundRows
    | mysql::ClientLongFlag
    | mysql::ClientConnectWithDB
    | mysql::ClientProtocol41
    | mysql::ClientTransactions
    | mysql::ClientSecureConnection
    | mysql::ClientMultiStatements
    | mysql::ClientMultiResults
    | mysql::ClientPluginAuth
    | mysql::ClientDeprecateEOF;

/// Extension of [`IDriver`] supplying account lookup and authenticated session opening for the
/// Part 2a `--protocol-engine=server` loop (until Part 2b ports `QueryCtx::auth` / `handshake`).
#[async_trait]
pub(crate) trait ServerEngineDriver: IDriver {
    /// Looks up the account record matching `(user, host)` against the server's privilege tables.
    async fn lookup_account(&self, user: &str, host: &str) -> Option<AccountAuth>;

    /// Opens a [`QueryCtx`] for an already-authenticated client whose `auth_user` / `auth_host`
    /// were populated strictly from a verified [`Self::lookup_account`] match.
    async fn open_authenticated_ctx(
        &self,
        info: &ConnectionInfo,
    ) -> Result<Box<dyn QueryCtx>, Error>;
}

#[async_trait]
impl ServerEngineDriver for PocDriver {
    async fn lookup_account(&self, user: &str, host: &str) -> Option<AccountAuth> {
        PocDriver::lookup_account(self, user, host).await
    }

    async fn open_authenticated_ctx(
        &self,
        info: &ConnectionInfo,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        PocDriver::open_authenticated_ctx(self, info)
    }
}

/// Accepts MySQL TCP connections and serves each using the ported `tidb-server` transport stack
/// (`BufferedReadConn` + `PacketIO` + `ClientConn` + `ServerEngineDriver`) until `shutdown` resolves.
pub(crate) async fn serve<D, F>(
    listener: TcpListener,
    driver: D,
    session_mgr: Arc<ServerSessionManager>,
    server_version: String,
    pool: ExecPool,
    shutdown: F,
) -> std::io::Result<()>
where
    D: ServerEngineDriver + 'static,
    F: Future<Output = ()>,
{
    let driver: Arc<dyn ServerEngineDriver> = Arc::new(driver);
    let server_version = Arc::new(server_version);
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                session_mgr.kill_all_connections();
                break;
            }
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let _ = stream.set_nodelay(true);
                let conn = BufferedReadConn::from_tcp(stream);
                let peer_addr = peer.to_string();
                let driver = Arc::clone(&driver);
                let session_mgr = Arc::clone(&session_mgr);
                let server_version = Arc::clone(&server_version);
                pool.spawn("mysql-conn", async move {
                    serve_conn_server_engine(conn, peer_addr, driver, session_mgr, &server_version)
                        .await;
                });
            }
        }
    }
    Ok(())
}

/// Serves one MySQL client connection over [`BufferedReadConn`] using [`ClientConn`] and
/// [`ServerEngineDriver`].
///
/// Lifecycle (Part 2a; replaced by Part 2b `handshake()` and Part 2c `run()`):
/// 1. Send initial MySQL v10 handshake packet with a cryptographically random 20-byte salt via
///    `tidb_mysql_protocol::handshake::InitialHandshake` + `ClientConn::write_packet`.
/// 2. Parse `HandshakeResponse41` via `tidb_mysql_protocol::handshake::HandshakeResponse::parse`,
///    authenticate against `driver.lookup_account` (`mysql_native_password` scramble verification,
///    plugin switch when needed, plus Go-exact 1045 / 3118 / 1862 errors), open `QueryCtx` via
///    `open_authenticated_ctx` with verified `auth_user`/`auth_host`, and reply with `write_ok`.
/// 3. Dispatch `COM_QUIT`, `COM_PING`, and `COM_QUERY` (streaming via `write_result_set` /
///    `write_ok_with` / `write_error`), returning `ErrNotAllowedCommand` for other commands.
pub(crate) async fn serve_conn_server_engine(
    conn: Arc<BufferedReadConn>,
    peer_addr: String,
    driver: Arc<dyn ServerEngineDriver>,
    session_mgr: Arc<ServerSessionManager>,
    server_version: &str,
) {
    let conn_id = session_mgr.next_conn_id();
    let host = peer_host(&peer_addr).into_owned();
    let mut cc = ClientConn::new(conn_id);
    cc.set_peer_host(host.clone());
    cc.set_conn(conn);

    // 1. Send initial MySQL v10 handshake packet with fresh random salt.
    let salt = generate_salt();
    let hs = InitialHandshake {
        server_version,
        connection_id: conn_id as u32,
        salt: &salt,
        capability: SERVER_ENGINE_CAPABILITIES,
        collation: mysql::DefaultCollationID as u8,
        status: mysql::ServerStatusAutocommit,
        auth_plugin: mysql::AuthNativePassword,
    };
    let mut handshake = prepend_header(&hs.encode());
    if cc.write_packet(&mut handshake).await.is_err() || cc.flush(None).await.is_err() {
        session_mgr.release_conn_id(conn_id);
        return;
    }

    // 2. Read and validate client HandshakeResponse41 packet.
    let resp = match cc.read_packet().await {
        Ok(data) => data,
        Err(_) => {
            session_mgr.release_conn_id(conn_id);
            return;
        }
    };
    if resp.len() >= 4 && u32::from_le_bytes([resp[0], resp[1], resp[2], resp[3]]) & CLIENT_SSL != 0
    {
        cc.set_capability(mysql::ClientProtocol41);
        let err = sql_err_to_base(SqlError::not_supported("SSL"));
        let _ = cc.write_error(&err, None).await;
        session_mgr.release_conn_id(conn_id);
        return;
    }
    let parsed = match HandshakeResponse::parse(&resp) {
        Ok(r) => r,
        Err(e) => {
            cc.set_capability(mysql::ClientProtocol41);
            let _ = cc.write_error(&sql_err_to_base(e), None).await;
            session_mgr.release_conn_id(conn_id);
            return;
        }
    };

    let capability = parsed.capability & SERVER_ENGINE_CAPABILITIES;
    let collation = if parsed.collation == 0 {
        mysql::DefaultCollationID as u8
    } else {
        parsed.collation
    };
    cc.set_capability(capability);
    cc.set_collation_id(collation);
    cc.set_user(&parsed.user);
    cc.set_dbname(parsed.database.as_deref().unwrap_or(""));

    // 3. Authenticate against the server's privilege tables (reusing Go-ported verification).
    let mut auth = parsed.auth_response.clone();
    let Some(account) = driver.lookup_account(&parsed.user, &host).await else {
        let err = sql_err_to_base(SqlError::access_denied(
            &parsed.user,
            &host,
            !auth.is_empty(),
        ));
        let _ = cc.write_error(&err, None).await;
        session_mgr.release_conn_id(conn_id);
        return;
    };

    if parsed.capability & mysql::ClientPluginAuth != 0 {
        let target_plugin = account.credential.plugin_name();
        if parsed.auth_plugin.as_deref() != Some(target_plugin)
            || target_plugin != mysql::AuthNativePassword
        {
            let mut sw = prepend_header(&auth_switch_request(target_plugin, &salt));
            if cc.write_packet(&mut sw).await.is_err() || cc.flush(None).await.is_err() {
                session_mgr.release_conn_id(conn_id);
                return;
            }
            auth = match cc.read_packet().await {
                Ok(data) => data,
                Err(_) => {
                    session_mgr.release_conn_id(conn_id);
                    return;
                }
            };
        }
    }

    let verified = match &account.credential {
        Credential::NativePassword(_) => account.credential.verify_native(&salt, &auth),
        // Part 2a server engine does not advertise TLS yet; fail closed on non-empty
        // caching_sha2_password (matches Go non-TLS behavior; full TLS auth lands in Part 2b).
        Credential::CachingSha2Password(None) => auth.is_empty(),
        Credential::CachingSha2Password(Some(_)) => false,
    };
    if !verified {
        let err = sql_err_to_base(SqlError::access_denied(
            &parsed.user,
            &host,
            !auth.is_empty(),
        ));
        let _ = cc.write_error(&err, None).await;
        session_mgr.release_conn_id(conn_id);
        return;
    }

    // Match Go `ConnectionVerification`: check locked (3118) and expired (1862) after password.
    if account.account_locked {
        let err = sql_err_to_base(SqlError::account_locked(&parsed.user, &host));
        let _ = cc.write_error(&err, None).await;
        session_mgr.release_conn_id(conn_id);
        return;
    }
    if account.password_expired {
        let err = sql_err_to_base(SqlError::password_expired());
        let _ = cc.write_error(&err, None).await;
        session_mgr.release_conn_id(conn_id);
        return;
    }

    let info = ConnectionInfo {
        connection_id: conn_id,
        user: parsed.user,
        peer: peer_addr,
        auth_user: account.auth_user,
        auth_host: account.auth_host,
        database: parsed.database,
        collation,
        capability,
        tls_cipher: None,
    };

    // Open QueryCtx with verified identity (PocDriver in production, privilege-backed driver in tests).
    let mut ctx = match driver.open_authenticated_ctx(&info).await {
        Ok(ctx) => ctx,
        Err(err) => {
            let _ = cc.write_error(&err, None).await;
            session_mgr.release_conn_id(conn_id);
            return;
        }
    };

    ctx.set_session_manager(Some(Arc::clone(&session_mgr) as Arc<dyn SessionManager>));
    let ctrl = ConnControl::from_killer(conn_id, ctx.sql_killer());
    session_mgr.register_conn(Arc::clone(&ctrl));
    cc.set_conn_shutdown(Some(ctrl.conn_shutdown.clone()));
    cc.set_ctx(Some(ctx));

    if cc.write_ok(None).await.is_err() {
        cleanup_conn(&mut cc, &session_mgr, conn_id);
        return;
    }

    // 4. Part 2a command loop (replaced by Part 2c ClientConn::run / dispatch).
    while !ctrl.is_wait_shutdown() {
        if let Some(pkt) = cc.pkt_mut() {
            pkt.set_sequence(0);
        }
        cc.set_status(CONN_STATUS_READING);
        let data = match cc.read_packet().await {
            Ok(data) => data,
            Err(_) => break,
        };
        cc.set_status(CONN_STATUS_DISPATCHING);
        if data.is_empty() {
            break;
        }

        let cmd = data[0];
        let payload = &data[1..];
        match cmd {
            mysql::ComQuit => break,
            mysql::ComPing => {
                if cc.write_ok(None).await.is_err() {
                    break;
                }
            }
            mysql::ComQuery => {
                let finish_cancel = ctrl.install_finish_cancel();
                cc.set_finish_cancel(Some(finish_cancel));
                cc.set_last_packet(data.clone());
                let sql = String::from_utf8_lossy(payload).into_owned();
                let write_ok = handle_query(&mut cc, &sql).await;
                cc.set_finish_cancel(None);
                ctrl.clear_finish_cancel();
                ctrl.killer.reset();
                if !write_ok {
                    break;
                }
            }
            _ => {
                let err = tidb_server::err::ErrNotAllowedCommand.clone();
                if cc.write_error(&err, None).await.is_err() {
                    break;
                }
            }
        }
    }

    cleanup_conn(&mut cc, &session_mgr, conn_id);
}

async fn handle_query(cc: &mut ClientConn, sql: &str) -> bool {
    let parsed = match cc.get_ctx_mut() {
        Some(ctx) => ctx.parse(sql),
        None => return false,
    };
    let (stmts, _warns) = match parsed {
        Ok(res) => res,
        Err(err) => return cc.write_error(&err, None).await.is_ok(),
    };
    if stmts.is_empty() {
        return cc.write_ok(None).await.is_ok();
    }
    let total = stmts.len();
    for (idx, stmt) in stmts.into_iter().enumerate() {
        let more = idx + 1 < total;
        let exec_res = match cc.get_ctx_mut() {
            Some(ctx) => ctx.execute_stmt(stmt).await,
            None => return false,
        };
        let mut status = cc.get_ctx().map_or(0, |c| c.status());
        if more {
            status |= mysql::ServerMoreResultsExists;
        }
        match exec_res {
            Ok(Some(mut rs)) => {
                let (_retryable, write_res) =
                    cc.write_result_set(&mut *rs, false, status, 0, None).await;
                if let Some(ctx) = cc.get_ctx_mut() {
                    let _ = rs.close(ctx).await;
                }
                if let Err(err) = write_res {
                    return cc.write_error(&err, None).await.is_ok();
                }
            }
            Ok(None) => {
                if cc
                    .write_ok_with(mysql::OKHeader, !more, status, None)
                    .await
                    .is_err()
                {
                    return false;
                }
            }
            Err(err) => {
                return cc.write_error(&err, None).await.is_ok();
            }
        }
    }
    true
}

fn cleanup_conn(cc: &mut ClientConn, session_mgr: &ServerSessionManager, conn_id: u64) {
    cc.set_status(CONN_STATUS_SHUTDOWN);
    if let Some(ctx) = cc.get_ctx_mut() {
        let _ = ctx.close();
    }
    session_mgr.unregister_conn(conn_id);
}

fn prepend_header(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&[0u8; 4]);
    out.extend_from_slice(payload);
    out
}

fn sql_err_to_base(e: SqlError) -> Error {
    poc_session::server_driver::sql_error_to_base(e)
}

fn peer_host(peer: &str) -> std::borrow::Cow<'_, str> {
    let raw = match peer.rsplit_once(':') {
        Some((host, _)) => host.trim_start_matches('[').trim_end_matches(']'),
        None => peer,
    };
    if let Ok(std::net::IpAddr::V6(v6)) = raw.parse::<std::net::IpAddr>()
        && let Some(v4) = v6.to_ipv4_mapped()
    {
        return std::borrow::Cow::Owned(v4.to_string());
    }
    std::borrow::Cow::Borrowed(raw)
}

#[cfg(test)]
mod tests {
    use poc_session::privilege::{PrivilegeSource, authenticate_user_record};
    use tidb_mysql_protocol::auth::{native_password_hash, native_password_scramble};
    use tidb_privilege::{Handle, MySQLPrivilege, UserPrivileges, UserRecord};
    use tidb_server::driver_tidb::TiDBContext;
    use tidb_session::{Dialect, Session};
    use tidb_sessionctx::variable::session::GlobalVarAccessor;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;

    struct DefaultGlobals;

    impl GlobalVarAccessor for DefaultGlobals {
        fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
            Ok(tidb_sessionctx::variable::get_sys_var(name)
                .map(|v| v.value.clone())
                .unwrap_or_default())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    /// Privilege-table-backed `ServerEngineDriver` exercising the exact same `PrivilegeSource` +
    /// `authenticate_user_record` + fail-closed `(auth_user, auth_host)` check as `PocDriver`.
    struct PrivilegeBackedDriver {
        privileges: PrivilegeSource,
    }

    #[async_trait]
    impl IDriver for PrivilegeBackedDriver {
        async fn open_ctx(
            &self,
            _conn_id: u64,
            _capability: u32,
            _collation: u8,
            _dbname: &str,
            _tls_state: Option<()>,
        ) -> Result<Box<dyn QueryCtx>, Error> {
            Err(sql_err_to_base(SqlError::access_denied("", "", false)))
        }
    }

    #[async_trait]
    impl ServerEngineDriver for PrivilegeBackedDriver {
        async fn lookup_account(&self, user: &str, host: &str) -> Option<AccountAuth> {
            let snap = self.privileges.handle().get();
            authenticate_user_record(&snap, user, host)
        }

        async fn open_authenticated_ctx(
            &self,
            info: &ConnectionInfo,
        ) -> Result<Box<dyn QueryCtx>, Error> {
            let host = peer_host(&info.peer);
            let (Some(au), Some(ah)) = (&info.auth_user, &info.auth_host) else {
                return Err(sql_err_to_base(SqlError::access_denied(
                    &info.user, &host, false,
                )));
            };
            let mut se = Session::new(Dialect::MySQL, Box::new(DefaultGlobals));
            se.set_collation(i32::from(info.collation))?;
            se.set_client_capability(info.capability);
            se.set_connection_id(info.connection_id);
            let pm: tidb_privilege::PrivilegeManagerRef = Arc::new(UserPrivileges::new(
                au.clone(),
                ah.clone(),
                Arc::clone(self.privileges.handle()),
            ));
            se.set_privilege_manager(Some(pm));
            Ok(Box::new(TiDBContext::from_session(se)))
        }
    }

    fn native_auth_string(password: &str) -> String {
        if password.is_empty() {
            return String::new();
        }
        let hash = native_password_hash(password.as_bytes());
        let mut s = String::with_capacity(41);
        s.push('*');
        for b in hash {
            s.push_str(&format!("{b:02X}"));
        }
        s
    }

    fn test_privilege_driver() -> Arc<PrivilegeBackedDriver> {
        let mut privs = MySQLPrivilege::new();
        privs.push_user(
            UserRecord::new("%", "alice", mysql::SelectPriv)
                .with_auth_string(native_auth_string("s3cr3t")),
        );
        privs.push_user(
            UserRecord::new("127.0.0.1", "locked_u", mysql::SelectPriv)
                .with_auth_string(native_auth_string("pass"))
                .with_account_locked(true),
        );
        let handle = Arc::new(Handle::new(privs));
        Arc::new(PrivilegeBackedDriver {
            privileges: PrivilegeSource::from_handle(handle),
        })
    }

    async fn read_pkt(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 4];
        stream.read_exact(&mut hdr).await.unwrap();
        let len =
            (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
        let mut body = vec![0u8; len];
        if len > 0 {
            stream.read_exact(&mut body).await.unwrap();
        }
        (hdr[3], body)
    }

    async fn write_pkt(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
        let len = payload.len() as u32;
        let hdr = [
            (len & 0xff) as u8,
            ((len >> 8) & 0xff) as u8,
            ((len >> 16) & 0xff) as u8,
            seq,
        ];
        stream.write_all(&hdr).await.unwrap();
        stream.write_all(payload).await.unwrap();
    }

    /// Extracts the 20-byte salt from a MySQL v10 InitialHandshake payload.
    fn extract_salt(hs: &[u8]) -> [u8; 20] {
        let ver_end = hs[1..].iter().position(|&b| b == 0).unwrap() + 1;
        let salt1_start = ver_end + 1 + 4;
        let mut salt = [0u8; 20];
        salt[..8].copy_from_slice(&hs[salt1_start..salt1_start + 8]);
        // After salt1 (8) + filler (1) + cap_lo (2) + collation (1) + status (2) +
        // cap_hi (2) + auth_len (1) + reserved (10) = 27 bytes.
        let salt2_start = salt1_start + 27;
        salt[8..20].copy_from_slice(&hs[salt2_start..salt2_start + 12]);
        salt
    }

    fn build_client_hs_resp(user: &str, auth_resp: &[u8]) -> Vec<u8> {
        let cap = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientDeprecateEOF;
        let mut out = Vec::new();
        out.extend_from_slice(&cap.to_le_bytes());
        out.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
        out.push(46); // utf8mb4_bin
        out.extend_from_slice(&[0u8; 23]);
        out.extend_from_slice(user.as_bytes());
        out.push(0);
        out.push(auth_resp.len() as u8);
        out.extend_from_slice(auth_resp);
        out.extend_from_slice(mysql::AuthNativePassword.as_bytes());
        out.push(0);
        out
    }

    fn parse_err_packet(pkt: &[u8]) -> (u16, String) {
        assert_eq!(pkt[0], mysql::ErrHeader);
        let code = u16::from_le_bytes([pkt[1], pkt[2]]);
        assert_eq!(pkt[3], b'#');
        let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
        (code, msg)
    }

    #[tokio::test]
    async fn server_engine_end_to_end_real_auth_query_and_rejections() {
        let driver = test_privilege_driver();
        let session_mgr = ServerSessionManager::new_standalone();

        // Case 1: Correct password -> authenticates with random salt, runs COM_PING,
        // streaming COM_QUERY (`SELECT 1 + 1`), rejects unsupported command with 1148, COM_QUIT.
        let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
        let addr = listener.local_addr().unwrap();
        let l1 = Arc::clone(&listener);
        let drv1 = Arc::clone(&driver);
        let mgr1 = Arc::clone(&session_mgr);
        let srv1 = tokio::spawn(async move {
            let (stream, peer) = l1.accept().await.unwrap();
            serve_conn_server_engine(
                BufferedReadConn::from_tcp(stream),
                peer.to_string(),
                drv1,
                mgr1,
                "8.0.11-TiDB-v8.5.8",
            )
            .await;
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        let (seq, hs1) = read_pkt(&mut client).await;
        assert_eq!(seq, 0);
        assert_eq!(hs1[0], 10);
        assert!(hs1.windows(18).any(|w| w == b"8.0.11-TiDB-v8.5.8"));
        let salt1 = extract_salt(&hs1);
        assert_ne!(&salt1, b"12345678123456789012", "salt must be random");

        let scramble = native_password_scramble(b"s3cr3t", &salt1);
        write_pkt(&mut client, 1, &build_client_hs_resp("alice", &scramble)).await;

        let (seq, ok) = read_pkt(&mut client).await;
        assert_eq!(seq, 2);
        assert_eq!(ok[0], mysql::OKHeader);

        // COM_PING -> OK.
        write_pkt(&mut client, 0, &[mysql::ComPing]).await;
        let (seq, ok) = read_pkt(&mut client).await;
        assert_eq!(seq, 1);
        assert_eq!(ok[0], mysql::OKHeader);

        // COM_QUERY `SELECT 1 + 1` -> streaming result set (`2`).
        let mut q = vec![mysql::ComQuery];
        q.extend_from_slice(b"SELECT 1 + 1");
        write_pkt(&mut client, 0, &q).await;
        let (seq, col_cnt) = read_pkt(&mut client).await;
        assert_eq!((seq, col_cnt), (1, vec![1]));
        let (seq, _col_def) = read_pkt(&mut client).await;
        assert_eq!(seq, 2);
        let (seq, row) = read_pkt(&mut client).await;
        assert_eq!((seq, row), (3, vec![1, b'2']));
        let (seq, eof) = read_pkt(&mut client).await;
        assert_eq!(seq, 4);
        assert_eq!(eof[0], mysql::EOFHeader);

        // Unsupported command -> ERR 1148 (ErrNotAllowedCommand).
        write_pkt(&mut client, 0, &[mysql::ComStatistics]).await;
        let (seq, err_pkt) = read_pkt(&mut client).await;
        assert_eq!(seq, 1);
        assert_eq!(
            parse_err_packet(&err_pkt).0,
            tidb_base::errno::ErrNotAllowedCommand
        );

        // COM_QUIT -> clean disconnect and unregistration.
        write_pkt(&mut client, 0, &[mysql::ComQuit]).await;
        srv1.await.unwrap();
        assert_eq!(session_mgr.client_count(), 0);

        // Case 2: Wrong password -> exact Go 1045 (using password: YES).
        let l2 = Arc::clone(&listener);
        let drv2 = Arc::clone(&driver);
        let mgr2 = Arc::clone(&session_mgr);
        let srv2 = tokio::spawn(async move {
            let (stream, peer) = l2.accept().await.unwrap();
            serve_conn_server_engine(
                BufferedReadConn::from_tcp(stream),
                peer.to_string(),
                drv2,
                mgr2,
                "8.0.11-TiDB-v8.5.8",
            )
            .await;
        });
        let mut c2 = TcpStream::connect(addr).await.unwrap();
        let (_, hs2) = read_pkt(&mut c2).await;
        let salt2 = extract_salt(&hs2);
        assert_ne!(
            salt2, salt1,
            "each connection must receive a fresh random salt"
        );
        let bad_scramble = native_password_scramble(b"wrong", &salt2);
        write_pkt(&mut c2, 1, &build_client_hs_resp("alice", &bad_scramble)).await;
        let (_, err_pkt) = read_pkt(&mut c2).await;
        assert_eq!(
            parse_err_packet(&err_pkt),
            (
                1045,
                "Access denied for user 'alice'@'127.0.0.1' (using password: YES)".to_owned()
            )
        );
        srv2.await.unwrap();

        // Case 3: Unknown user -> exact Go 1045 (using password: NO).
        let l3 = Arc::clone(&listener);
        let drv3 = Arc::clone(&driver);
        let mgr3 = Arc::clone(&session_mgr);
        let srv3 = tokio::spawn(async move {
            let (stream, peer) = l3.accept().await.unwrap();
            serve_conn_server_engine(
                BufferedReadConn::from_tcp(stream),
                peer.to_string(),
                drv3,
                mgr3,
                "8.0.11-TiDB-v8.5.8",
            )
            .await;
        });
        let mut c3 = TcpStream::connect(addr).await.unwrap();
        let _ = read_pkt(&mut c3).await;
        write_pkt(&mut c3, 1, &build_client_hs_resp("nobody", &[])).await;
        let (_, err_pkt) = read_pkt(&mut c3).await;
        assert_eq!(
            parse_err_packet(&err_pkt),
            (
                1045,
                "Access denied for user 'nobody'@'127.0.0.1' (using password: NO)".to_owned()
            )
        );
        srv3.await.unwrap();

        // Case 4: Locked account with correct password -> exact Go 3118.
        let l4 = Arc::clone(&listener);
        let drv4 = Arc::clone(&driver);
        let mgr4 = Arc::clone(&session_mgr);
        let srv4 = tokio::spawn(async move {
            let (stream, peer) = l4.accept().await.unwrap();
            serve_conn_server_engine(
                BufferedReadConn::from_tcp(stream),
                peer.to_string(),
                drv4,
                mgr4,
                "8.0.11-TiDB-v8.5.8",
            )
            .await;
        });
        let mut c4 = TcpStream::connect(addr).await.unwrap();
        let (_, hs4) = read_pkt(&mut c4).await;
        let salt4 = extract_salt(&hs4);
        let ok_locked = native_password_scramble(b"pass", &salt4);
        write_pkt(&mut c4, 1, &build_client_hs_resp("locked_u", &ok_locked)).await;
        let (_, err_pkt) = read_pkt(&mut c4).await;
        assert_eq!(
            parse_err_packet(&err_pkt),
            (
                3118,
                "Access denied for user 'locked_u'@'127.0.0.1'. Account is locked.".to_owned()
            )
        );
        srv4.await.unwrap();
        assert_eq!(session_mgr.client_count(), 0);
    }
}
