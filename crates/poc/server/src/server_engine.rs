//! Part 2a MySQL server loop for `--protocol-engine=server`.
//!
//! Wires `tidb-server`'s `BufferedReadConn`, `PacketIO`, `ClientConn`, `QueryCtx`
//! (`PocSessionCtx`), and streaming `ClientConn::write_result_set` into the live `tidb-server`
//! binary.
//!
//! Connection-phase handshake, authentication (`mysql_native_password`, `caching_sha2_password`,
//! `auth_switch_request`, `AuthMoreData`, `1045`/`3118`/`1862`), `CONNECT_WITH_DB` (`use_db` ->
//! `1049`/`1044`), and Go handshake logs are delegated directly to the single shared
//! [`tidb_mysql_protocol::handshake_plain`] implementation via [`HandshakeIo`] (implemented by
//! both `PacketIo` and `ClientConn`) so there is zero duplicated auth logic and byte-identical
//! behavior until D03.1 Part 2b replaces it with the ported `ClientConn::handshake()`.

use std::future::Future;
use std::io;
use std::sync::Arc;

use poc_session::server_driver::PocSessionCtx;
use poc_session::{Factory, Session as PocSession};
use tidb_base::{Error, mysql};
use tidb_mysql_protocol::{
    HandshakeFuture, HandshakeIo, PacketError, ServerConfig, SessionFactory, handshake_plain,
};
use tidb_runtime::ExecPool;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::{
    CONN_STATUS_DISPATCHING, CONN_STATUS_READING, CONN_STATUS_SHUTDOWN, ClientConn,
};
use tidb_server::driver::QueryCtx;
use tidb_server::packetio::{is_eof_error, is_unexpected_eof_error};
use tidb_server::session_mgr::{ConnControl, ServerSessionManager};
use tidb_sessionctx::session_mgr::SessionManager;
use tokio::net::TcpListener;

/// Adapts a [`SessionFactory`]'s already-authenticated session (opened and `use_db`'d by
/// [`tidb_mysql_protocol::handshake_plain`]) into a [`QueryCtx`] for [`ClientConn`].
pub(crate) trait ServerEngineFactory: SessionFactory {
    fn build_query_ctx(
        &self,
        session: Self::Session,
        conn_id: u64,
        capability: u32,
        collation: u8,
    ) -> Result<Box<dyn QueryCtx>, Error>;
}

impl ServerEngineFactory for Factory {
    fn build_query_ctx(
        &self,
        session: PocSession,
        conn_id: u64,
        capability: u32,
        collation: u8,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        PocSessionCtx::from_authenticated_session(session, conn_id, capability, collation)
    }
}

/// [`HandshakeIo`] adapter over [`ClientConn`]'s `PacketIO` so `server_engine` executes the exact
/// single [`tidb_mysql_protocol::handshake_plain`] implementation shared with `--protocol-engine=poc`.
struct ClientConnHandshakeIo<'a>(&'a mut ClientConn);

impl HandshakeIo for ClientConnHandshakeIo<'_> {
    fn read_packet(&mut self) -> HandshakeFuture<'_, Result<Vec<u8>, PacketError>> {
        Box::pin(async move {
            self.0.read_packet().await.map_err(|err| {
                if is_eof_error(&err) {
                    PacketError::Eof
                } else if is_unexpected_eof_error(&err) {
                    PacketError::Io(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        err.to_string(),
                    ))
                } else {
                    PacketError::Io(io::Error::other(err.to_string()))
                }
            })
        })
    }

    fn write_packet<'a>(&'a mut self, payload: &'a [u8]) -> HandshakeFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let mut framed = Vec::with_capacity(4 + payload.len());
            framed.extend_from_slice(&[0u8; 4]);
            framed.extend_from_slice(payload);
            self.0
                .write_packet(&mut framed)
                .await
                .map_err(|e| io::Error::other(e.to_string()))
        })
    }

    fn flush(&mut self) -> HandshakeFuture<'_, io::Result<()>> {
        Box::pin(async move {
            self.0
                .flush(None)
                .await
                .map_err(|e| io::Error::other(e.to_string()))
        })
    }

    fn sequence(&self) -> u8 {
        self.0.pkt().map_or(0, |p| p.sequence())
    }
}

/// Accepts MySQL TCP connections and serves each using the ported `tidb-server` transport stack
/// (`BufferedReadConn` + `PacketIO` + `ClientConn`) and shared [`handshake_plain`] until
/// `shutdown` resolves.
pub(crate) async fn serve<F, Fut>(
    listener: TcpListener,
    config: ServerConfig,
    factory: F,
    session_mgr: Arc<ServerSessionManager>,
    pool: ExecPool,
    shutdown: Fut,
) -> std::io::Result<()>
where
    F: ServerEngineFactory + 'static,
    Fut: Future<Output = ()>,
{
    if config.tls.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--protocol-engine=server does not support TLS yet (pass --auto-tls=false without --ssl-cert/--ssl-key for plaintext, or use --protocol-engine=poc for TLS; Part 2b adds upgradeToTLS)",
        ));
    }
    let config = Arc::new(config);
    let factory = Arc::new(factory);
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
                let config = Arc::clone(&config);
                let factory = Arc::clone(&factory);
                let session_mgr = Arc::clone(&session_mgr);
                pool.spawn("mysql-conn", async move {
                    serve_conn_server_engine(conn, peer_addr, &config, factory, session_mgr).await;
                });
            }
        }
    }
    Ok(())
}

/// Serves one MySQL client connection over [`BufferedReadConn`] using [`ClientConn`].
///
/// Lifecycle (Part 2a; replaced by Part 2b `ClientConn::handshake()` and Part 2c `run()`):
/// 1. Run [`tidb_mysql_protocol::handshake_plain`] over `ClientConnHandshakeIo` (initial v10
///    greeting with random salt, `HandshakeResponse41`, auth switch / `AuthMoreData`, privilege
///    verification, `open_session`, `use_db`, Go handshake logs, and final `OK`/ERR packet).
/// 2. Convert the authenticated session into [`QueryCtx`] (infallible in Part 2a because
///    `set_collation` logs and ignores errors per Go's `terror.Log`), register connection control
///    with `ServerSessionManager`, and run the Part 2a command loop (`COM_QUIT`, `COM_PING`,
///    streaming `COM_QUERY`).
pub(crate) async fn serve_conn_server_engine<F: ServerEngineFactory>(
    conn: Arc<BufferedReadConn>,
    peer_addr: String,
    config: &ServerConfig,
    factory: Arc<F>,
    session_mgr: Arc<ServerSessionManager>,
) {
    let conn_id = session_mgr.next_conn_id();
    let host = peer_host(&peer_addr).into_owned();
    let mut cc = ClientConn::new(conn_id);
    cc.set_peer_host(host);
    cc.set_conn(conn);

    // 1. Run the single shared Go-aligned handshake + auth + use_db path.
    let Some(accepted) = handshake_plain(
        &mut ClientConnHandshakeIo(&mut cc),
        &peer_addr,
        conn_id,
        config,
        factory.as_ref(),
    )
    .await
    else {
        session_mgr.release_conn_id(conn_id);
        return;
    };

    cc.set_capability(accepted.capability);
    cc.set_collation_id(accepted.collation);
    cc.set_user(&accepted.user);
    cc.set_dbname(accepted.database.as_deref().unwrap_or(""));

    let mut ctx = match factory.build_query_ctx(
        accepted.session,
        conn_id,
        accepted.capability,
        accepted.collation,
    ) {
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

    // 2. Part 2a command loop (replaced by Part 2c ClientConn::run / dispatch).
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
    use tidb_mysql_protocol::auth::{
        AccountAuth, Credential, native_password_hash, native_password_scramble,
    };
    use tidb_mysql_protocol::constants::{auth_plugin, header};
    use tidb_mysql_protocol::{
        ConnectionInfo, Param, PreparedInfo, Response, Server, SessionHandler, SqlError,
    };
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

    struct TestSession {
        se: Session,
        auth_user: String,
    }

    impl SessionHandler for TestSession {
        fn query(&mut self, _sql: &str) -> impl Future<Output = Result<Response, SqlError>> + Send {
            std::future::ready(Ok(Response::ok()))
        }

        fn use_db(&mut self, db: &str) -> impl Future<Output = Result<(), SqlError>> + Send {
            let res = match db {
                "test" => {
                    self.se.vars_mut().current_db = db.to_owned();
                    Ok(())
                }
                "secret_db" => Err(SqlError::new(
                    1044,
                    format!(
                        "Access denied for user '{}'@'%' to database '{db}'",
                        self.auth_user
                    ),
                )),
                _ => Err(SqlError::new(1049, format!("Unknown database '{db}'"))),
            };
            std::future::ready(res)
        }

        fn prepare(
            &mut self,
            _stmt_id: u32,
            _sql: &str,
        ) -> impl Future<Output = Result<PreparedInfo, SqlError>> + Send {
            std::future::ready(Ok(PreparedInfo::default()))
        }

        fn execute(
            &mut self,
            _stmt_id: u32,
            _params: Vec<Param>,
        ) -> impl Future<Output = Result<Response, SqlError>> + Send {
            std::future::ready(Ok(Response::ok()))
        }

        fn close(&mut self, _stmt_id: u32) {}
    }

    /// Real `PrivilegeSource`-backed `SessionFactory` shared identically between
    /// `tidb_mysql_protocol::Server` (`poc` engine) and `server_engine` (`server` engine).
    #[derive(Clone)]
    struct PrivilegeTestFactory {
        privileges: PrivilegeSource,
    }

    impl SessionFactory for PrivilegeTestFactory {
        type Session = TestSession;

        async fn lookup_user(&self, user: &str, host: &str) -> Option<Credential> {
            self.lookup_account(user, host).await.map(|a| a.credential)
        }

        async fn lookup_account(&self, user: &str, host: &str) -> Option<AccountAuth> {
            let snap = self.privileges.handle().get();
            authenticate_user_record(&snap, user, host)
        }

        fn open_session(&self, info: &ConnectionInfo) -> Result<Self::Session, SqlError> {
            let host = peer_host(&info.peer);
            let (Some(au), Some(ah)) = (&info.auth_user, &info.auth_host) else {
                return Err(SqlError::access_denied(&info.user, &host, false));
            };
            let mut se = Session::new(Dialect::MySQL, Box::new(DefaultGlobals));
            let pm: tidb_privilege::PrivilegeManagerRef = Arc::new(UserPrivileges::new(
                au.clone(),
                ah.clone(),
                Arc::clone(self.privileges.handle()),
            ));
            se.set_privilege_manager(Some(pm));
            Ok(TestSession {
                se,
                auth_user: au.clone(),
            })
        }
    }

    impl ServerEngineFactory for PrivilegeTestFactory {
        fn build_query_ctx(
            &self,
            mut session: Self::Session,
            conn_id: u64,
            capability: u32,
            collation: u8,
        ) -> Result<Box<dyn QueryCtx>, Error> {
            if collation != 0 {
                session.se.set_collation(i32::from(collation))?;
            }
            session.se.set_client_capability(capability);
            session.se.set_connection_id(conn_id);
            Ok(Box::new(TiDBContext::from_session(session.se)))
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

    fn test_factory() -> PrivilegeTestFactory {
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
        privs.push_user(
            UserRecord::new("%", "expired_u", mysql::SelectPriv)
                .with_auth_string(native_auth_string("pass"))
                .with_password_expired(true),
        );
        privs.push_user(
            UserRecord::new("%", "sha2_empty", mysql::SelectPriv)
                .with_auth_plugin(auth_plugin::CACHING_SHA2_PASSWORD),
        );
        let sha2_pw = Credential::caching_sha2_from_password("sha2pass")
            .to_caching_sha2_authentication_string()
            .unwrap();
        privs.push_user(
            UserRecord::new("%", "sha2_pw", mysql::SelectPriv)
                .with_auth_plugin(auth_plugin::CACHING_SHA2_PASSWORD)
                .with_auth_string(sha2_pw),
        );
        let handle = Arc::new(Handle::new(privs));
        PrivilegeTestFactory {
            privileges: PrivilegeSource::from_handle(handle),
        }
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

    fn extract_salt(hs: &[u8]) -> [u8; 20] {
        let ver_end = hs[1..].iter().position(|&b| b == 0).unwrap() + 1;
        let salt1_start = ver_end + 1 + 4;
        let mut salt = [0u8; 20];
        salt[..8].copy_from_slice(&hs[salt1_start..salt1_start + 8]);
        let salt2_start = salt1_start + 27;
        salt[8..20].copy_from_slice(&hs[salt2_start..salt2_start + 12]);
        salt
    }

    fn build_hs_resp(
        user: &str,
        auth_resp: &[u8],
        db: Option<&str>,
        plugin: &str,
        collation: u8,
    ) -> Vec<u8> {
        let mut cap = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientDeprecateEOF;
        if db.is_some() {
            cap |= mysql::ClientConnectWithDB;
        }
        let mut out = Vec::new();
        out.extend_from_slice(&cap.to_le_bytes());
        out.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
        out.push(collation);
        out.extend_from_slice(&[0u8; 23]);
        out.extend_from_slice(user.as_bytes());
        out.push(0);
        out.push(auth_resp.len() as u8);
        out.extend_from_slice(auth_resp);
        if let Some(db) = db {
            out.extend_from_slice(db.as_bytes());
            out.push(0);
        }
        out.extend_from_slice(plugin.as_bytes());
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

    /// Drives one handshake sequence against `addr` and returns the sequence of server packets
    /// after the initial greeting (normalizing only the random salt inside AuthSwitchRequest).
    async fn run_handshake_vector(
        addr: std::net::SocketAddr,
        user: &str,
        password: Option<&str>,
        raw_auth_override: Option<&[u8]>,
        db: Option<&str>,
        client_plugin: &str,
    ) -> Vec<(u8, Vec<u8>)> {
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (seq0, hs) = read_pkt(&mut client).await;
        assert_eq!(seq0, 0);
        assert_eq!(hs[0], 10);
        let salt = extract_salt(&hs);
        let auth = if let Some(raw) = raw_auth_override {
            raw.to_vec()
        } else if let Some(pw) = password {
            native_password_scramble(pw.as_bytes(), &salt)
        } else {
            Vec::new()
        };
        write_pkt(
            &mut client,
            1,
            &build_hs_resp(user, &auth, db, client_plugin, 46),
        )
        .await;

        let mut packets = Vec::new();
        loop {
            let (seq, pkt) = read_pkt(&mut client).await;
            if pkt.first() == Some(&header::AUTH_SWITCH_REQUEST) {
                // Record plugin name only (normalize random salt bytes).
                let plugin_end = pkt[1..].iter().position(|&b| b == 0).unwrap() + 1;
                packets.push((seq, pkt[..=plugin_end].to_vec()));
                let reply = if let Some(raw) = raw_auth_override {
                    raw.to_vec()
                } else if let Some(pw) = password {
                    pw.as_bytes().to_vec()
                } else {
                    Vec::new()
                };
                write_pkt(&mut client, seq.wrapping_add(1), &reply).await;
                continue;
            }
            if pkt.first() == Some(&header::AUTH_MORE_DATA) {
                packets.push((seq, pkt));
                // Client sends RSA pubkey request (0x02) over plain TCP.
                write_pkt(&mut client, seq.wrapping_add(1), &[0x02]).await;
                continue;
            }
            packets.push((seq, pkt.clone()));
            if pkt.first() == Some(&mysql::OKHeader) {
                write_pkt(&mut client, 0, &[mysql::ComQuit]).await;
            }
            break;
        }
        packets
    }

    #[tokio::test]
    async fn server_engine_and_poc_engine_handshake_packets_are_identical_across_all_vectors() {
        let factory = test_factory();
        let cfg = ServerConfig {
            server_version: "8.0.11-TiDB-v8.5.8".to_owned(),
            tls: None,
            ..ServerConfig::default()
        };

        // Start legacy `--protocol-engine=poc` server.
        let poc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let poc_addr = poc_listener.local_addr().unwrap();
        let (poc_stop_tx, poc_stop_rx) = tokio::sync::oneshot::channel::<()>();
        let poc_srv = Server::new(cfg.clone(), factory.clone());
        let poc_task = tokio::spawn(async move {
            let _ = poc_srv
                .serve(poc_listener, async {
                    let _ = poc_stop_rx.await;
                })
                .await;
        });

        // Start ported `--protocol-engine=server` server.
        let srv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv_addr = srv_listener.local_addr().unwrap();
        let (srv_stop_tx, srv_stop_rx) = tokio::sync::oneshot::channel::<()>();
        let session_mgr = ServerSessionManager::new_standalone();
        let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig::default()).unwrap();
        let pool_for_srv = rt.pool().clone();
        let srv_cfg = cfg.clone();
        let srv_factory = factory.clone();
        let srv_mgr = Arc::clone(&session_mgr);
        let srv_task = tokio::spawn(async move {
            let _ = serve(
                srv_listener,
                srv_cfg,
                srv_factory,
                srv_mgr,
                pool_for_srv,
                async {
                    let _ = srv_stop_rx.await;
                },
            )
            .await;
        });

        type HandshakeVec<'a> = (
            &'a str,
            &'a str,
            Option<&'a str>,
            Option<&'a [u8]>,
            Option<&'a str>,
            &'a str,
        );
        // Drive identical handshake vectors through BOTH engines and assert byte-for-byte parity:
        let vectors: &[HandshakeVec<'_>] = &[
            (
                "native ok + -D test",
                "alice",
                Some("s3cr3t"),
                None,
                Some("test"),
                auth_plugin::MYSQL_NATIVE_PASSWORD,
            ),
            (
                "native wrong pw -> 1045",
                "alice",
                Some("wrong"),
                None,
                None,
                auth_plugin::MYSQL_NATIVE_PASSWORD,
            ),
            (
                "unknown user -> 1045",
                "nobody",
                None,
                Some(&[]),
                None,
                auth_plugin::MYSQL_NATIVE_PASSWORD,
            ),
            (
                "locked account -> 3118",
                "locked_u",
                Some("pass"),
                None,
                None,
                auth_plugin::MYSQL_NATIVE_PASSWORD,
            ),
            (
                "expired password -> 1862",
                "expired_u",
                Some("pass"),
                None,
                None,
                auth_plugin::MYSQL_NATIVE_PASSWORD,
            ),
            (
                "caching_sha2 empty [] -> OK",
                "sha2_empty",
                None,
                Some(&[]),
                Some("test"),
                auth_plugin::CACHING_SHA2_PASSWORD,
            ),
            (
                "caching_sha2 empty libmysqlclient [0] -> OK",
                "sha2_empty",
                None,
                Some(&[0]),
                Some("test"),
                auth_plugin::CACHING_SHA2_PASSWORD,
            ),
            (
                "caching_sha2 with pw over plain TCP -> AuthMoreData [0x01,0x04] + 1045",
                "sha2_pw",
                Some("sha2pass"),
                None,
                None,
                auth_plugin::CACHING_SHA2_PASSWORD,
            ),
            (
                "unknown DB -D no_such_db -> 1049",
                "alice",
                Some("s3cr3t"),
                None,
                Some("no_such_db"),
                auth_plugin::MYSQL_NATIVE_PASSWORD,
            ),
            (
                "unprivileged DB -D secret_db -> 1044",
                "alice",
                Some("s3cr3t"),
                None,
                Some("secret_db"),
                auth_plugin::MYSQL_NATIVE_PASSWORD,
            ),
        ];

        for &(label, user, pw, raw_auth, db, plugin) in vectors {
            let poc_pkts = run_handshake_vector(poc_addr, user, pw, raw_auth, db, plugin).await;
            let srv_pkts = run_handshake_vector(srv_addr, user, pw, raw_auth, db, plugin).await;
            assert_eq!(
                srv_pkts, poc_pkts,
                "server engine diverged from poc engine on vector '{label}'"
            );
        }

        // Also verify streaming COM_QUERY + COM_PING + 1148 on `--protocol-engine=server` after `-D test`.
        let mut client = TcpStream::connect(srv_addr).await.unwrap();
        let (_, hs) = read_pkt(&mut client).await;
        let salt = extract_salt(&hs);
        let scramble = native_password_scramble(b"s3cr3t", &salt);
        write_pkt(
            &mut client,
            1,
            &build_hs_resp(
                "alice",
                &scramble,
                Some("test"),
                auth_plugin::MYSQL_NATIVE_PASSWORD,
                46,
            ),
        )
        .await;
        let (seq, ok) = read_pkt(&mut client).await;
        assert_eq!((seq, ok[0]), (2, mysql::OKHeader));

        // COM_PING -> OK.
        write_pkt(&mut client, 0, &[mysql::ComPing]).await;
        let (seq, ok) = read_pkt(&mut client).await;
        assert_eq!((seq, ok[0]), (1, mysql::OKHeader));

        // COM_QUERY `SELECT 1 + 1` -> streaming result set (`2`).
        let mut q = vec![mysql::ComQuery];
        q.extend_from_slice(b"SELECT 1 + 1");
        write_pkt(&mut client, 0, &q).await;
        assert_eq!(read_pkt(&mut client).await, (1, vec![1]));
        let (seq, _col_def) = read_pkt(&mut client).await;
        assert_eq!(seq, 2);
        assert_eq!(read_pkt(&mut client).await, (3, vec![1, b'2']));
        let (seq, eof) = read_pkt(&mut client).await;
        assert_eq!((seq, eof[0]), (4, mysql::EOFHeader));

        // Unsupported command -> ERR 1148.
        write_pkt(&mut client, 0, &[mysql::ComStatistics]).await;
        let (seq, err_pkt) = read_pkt(&mut client).await;
        assert_eq!(seq, 1);
        assert_eq!(
            parse_err_packet(&err_pkt).0,
            tidb_base::errno::ErrNotAllowedCommand
        );

        write_pkt(&mut client, 0, &[mysql::ComQuit]).await;
        let _ = poc_stop_tx.send(());
        let _ = srv_stop_tx.send(());
        let _ = poc_task.await;
        let _ = srv_task.await;
        drop(rt);
    }

    #[tokio::test]
    async fn server_engine_serve_rejects_tls_config() {
        let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig::default()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let tls = tidb_mysql_protocol::tls::auto_tls_config(&["localhost"]).expect("auto tls");
        let cfg = ServerConfig {
            tls: Some(tls),
            ..ServerConfig::default()
        };
        let err = serve(
            listener,
            cfg,
            test_factory(),
            ServerSessionManager::new_standalone(),
            rt.pool().clone(),
            std::future::pending::<()>(),
        )
        .await
        .expect_err("server_engine::serve must reject TLS config instead of dropping it");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("--protocol-engine=server"));
        drop(rt);
    }
}
