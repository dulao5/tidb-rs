//! Part 2b MySQL server loop for `--protocol-engine=server`.
//!
//! Wires `tidb-server`'s `Server`, `BufferedReadConn`, `PacketIO`, `ClientConn::handshake()`
//! (TLS 1.2/1.3 `upgradeToTLS`, `auto-tls`, `mysql_native_password`, `caching_sha2_password`,
//! `tidb_sm3_password`, `tidb_auth_token`, `auth_socket`, `REQUIRE SSL/X509/SAN`,
//! `CONNECT_WITH_DB` `use_db`, `init_connect`, and `1040` connection-count checks), `QueryCtx`
//! (`PocSessionCtx`), and streaming `ClientConn::write_result_set` into the live `tidb-server`
//! binary. Full `COM_*` command dispatch (`ClientConn::run`) lands in Part 2c.

use std::future::Future;
use std::sync::Arc;

use tidb_base::mysql;
use tidb_runtime::ExecPool;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::{
    CONN_STATUS_DISPATCHING, CONN_STATUS_READING, CONN_STATUS_SHUTDOWN, ClientConn,
};
use tidb_server::server::Server;
use tidb_server::session_mgr::{ConnControl, ServerSessionManager};
use tidb_sessionctx::session_mgr::SessionManager;
use tokio::net::TcpListener;

/// Accepts MySQL TCP connections and serves each using the ported `tidb-server` transport and
/// Part 2b [`ClientConn::handshake`] (including TLS 1.2/1.3 upgrade) until `shutdown` resolves.
pub(crate) async fn serve<Fut>(
    listener: TcpListener,
    server: Arc<Server>,
    session_mgr: Arc<ServerSessionManager>,
    pool: ExecPool,
    shutdown: Fut,
) -> std::io::Result<()>
where
    Fut: Future<Output = ()>,
{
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
                let server = Arc::clone(&server);
                let session_mgr = Arc::clone(&session_mgr);
                pool.spawn("mysql-conn", async move {
                    serve_conn_server_engine(conn, peer_addr, server, session_mgr).await;
                });
            }
        }
    }
    Ok(())
}

/// Serves one MySQL client connection over [`BufferedReadConn`] using [`ClientConn`].
///
/// Lifecycle (Part 2b; command loop replaced by Part 2c `ClientConn::run()`):
/// 1. Run ported [`ClientConn::handshake`] (initial v10 greeting, optional `SSLRequest` +
///    `upgradeToTLS`, `HandshakeResponse41`, plugin auth / `AuthSwitchRequest` / `AuthMoreData`,
///    `REQUIRE SSL/X509/SAN`, `CONNECT_WITH_DB` `use_db`, `init_connect`, `1040` checks, and Go
///    handshake logs via [`Server::handle_handshake_result`]).
/// 2. Register connection control with `ServerSessionManager` and run the Part 2a/2b command loop
///    (`COM_QUIT`, `COM_PING`, streaming `COM_QUERY`).
pub(crate) async fn serve_conn_server_engine(
    conn: Arc<BufferedReadConn>,
    peer_addr: String,
    server: Arc<Server>,
    session_mgr: Arc<ServerSessionManager>,
) {
    let conn_id = session_mgr.next_conn_id();
    let host = peer_host(&peer_addr).into_owned();
    let mut cc = ClientConn::with_server(conn_id, Arc::clone(&server), conn);
    cc.set_peer_host(host);

    // 1. Run ported Part 2b `ClientConn::handshake()` (plaintext or TLS 1.2/1.3).
    let hs_res = cc.handshake().await;
    if server
        .handle_handshake_result(&mut cc, hs_res)
        .await
        .is_err()
    {
        cleanup_conn(&mut cc, &session_mgr, conn_id);
        return;
    }

    let Some(killer) = cc.get_ctx().map(|c| c.sql_killer()) else {
        cleanup_conn(&mut cc, &session_mgr, conn_id);
        return;
    };
    let ctrl = ConnControl::from_killer(conn_id, killer);
    session_mgr.register_conn(Arc::clone(&ctrl));
    cc.set_conn_shutdown(Some(ctrl.conn_shutdown.clone()));
    if let Some(ctx) = cc.get_ctx_mut() {
        ctx.set_session_manager(Some(Arc::clone(&session_mgr) as Arc<dyn SessionManager>));
    }

    // 2. Part 2a/2b command loop (replaced by Part 2c ClientConn::run / dispatch).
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
    use std::sync::Arc;

    use async_trait::async_trait;
    use tidb_base::mysql;
    use tidb_base::tls::TlsConnectionState;
    use tidb_mysql_protocol::constants::{auth_plugin, header};
    use tidb_privilege::auth_crypto::{
        encode_native_password, new_hash_password, scramble_native_password,
    };
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserRecord};
    use tidb_server::driver::{IDriver, QueryCtx};
    use tidb_server::driver_tidb::TiDBContext;
    use tidb_server::server::Server;
    use tidb_server::session_mgr::ServerSessionManager;
    use tidb_server::tls::load_tls_certificates;
    use tidb_session::{Dialect, Session};
    use tidb_sessionctx::variable::get_sys_var;
    use tidb_sessionctx::variable::session::GlobalVarAccessor;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    struct TestDriver(Arc<PrivHandle>);

    #[async_trait]
    impl IDriver for TestDriver {
        async fn open_ctx(
            &self,
            conn_id: u64,
            capability: u32,
            collation: u8,
            _dbname: &str,
            tls_state: Option<Arc<TlsConnectionState>>,
        ) -> Result<Box<dyn QueryCtx>, tidb_base::Error> {
            let mut se = Session::new(Dialect::MySQL, Box::new(TestGlobalAccessor));
            se.vars_mut().tls_connection_state = tls_state;
            se.set_collation(i32::from(collation))?;
            se.set_client_capability(capability);
            se.set_connection_id(conn_id);
            Ok(Box::new(
                TiDBContext::from_session(se).with_privilege_handle(Arc::clone(&self.0)),
            ))
        }
    }

    struct TestGlobalAccessor;

    impl GlobalVarAccessor for TestGlobalAccessor {
        fn get_global_sys_var(&self, name: &str) -> Result<String, tidb_base::Error> {
            Ok(get_sys_var(name)
                .map(|sv| sv.value.clone())
                .unwrap_or_default())
        }
        fn set_global_sys_var_only(
            &mut self,
            _: &str,
            _: &str,
            _: bool,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, tidb_base::Error> {
            Err(tidb_base::errors::new("empty result"))
        }
        fn set_tidb_table_value(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
    }

    use super::serve;

    async fn read_pkt<S: AsyncReadExt + Unpin>(s: &mut S) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 4];
        s.read_exact(&mut hdr).await.expect("read header");
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        let mut body = vec![0u8; len];
        s.read_exact(&mut body).await.expect("read body");
        (hdr[3], body)
    }

    async fn write_pkt<S: AsyncWriteExt + Unpin>(s: &mut S, seq: u8, payload: &[u8]) {
        let len = payload.len();
        let hdr = [
            (len & 0xff) as u8,
            ((len >> 8) & 0xff) as u8,
            ((len >> 16) & 0xff) as u8,
            seq,
        ];
        s.write_all(&hdr).await.expect("write hdr");
        s.write_all(payload).await.expect("write body");
        s.flush().await.expect("flush");
    }

    fn extract_salt(greeting: &[u8]) -> [u8; 20] {
        let nul = greeting[1..]
            .iter()
            .position(|&b| b == 0)
            .expect("version nul")
            + 1;
        let p = nul + 1 + 4;
        let mut salt = [0u8; 20];
        salt[..8].copy_from_slice(&greeting[p..p + 8]);
        let p2 = p + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
        salt[8..20].copy_from_slice(&greeting[p2..p2 + 12]);
        salt
    }

    fn native_scramble(salt: &[u8; 20], password: &str) -> Vec<u8> {
        if password.is_empty() {
            return Vec::new();
        }
        scramble_native_password(salt, password).to_vec()
    }

    fn build_handshake_resp(
        caps: u32,
        user: &str,
        auth: &[u8],
        db: Option<&str>,
        plugin: Option<&str>,
    ) -> Vec<u8> {
        let mut p = Vec::new();
        let mut c = caps;
        if db.is_some() {
            c |= mysql::ClientConnectWithDB;
        }
        if plugin.is_some() {
            c |= mysql::ClientPluginAuth;
        }
        p.extend_from_slice(&c.to_le_bytes());
        p.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
        p.push(45);
        p.extend_from_slice(&[0u8; 23]);
        p.extend_from_slice(user.as_bytes());
        p.push(0);
        if c & mysql::ClientSecureConnection != 0 {
            p.push(auth.len() as u8);
            p.extend_from_slice(auth);
        } else {
            p.extend_from_slice(auth);
            p.push(0);
        }
        if let Some(d) = db {
            p.extend_from_slice(d.as_bytes());
            p.push(0);
        }
        if let Some(pl) = plugin {
            p.extend_from_slice(pl.as_bytes());
            p.push(0);
        }
        p
    }

    fn build_ssl_request(caps: u32) -> Vec<u8> {
        let mut p = Vec::with_capacity(32);
        p.extend_from_slice(&(caps | mysql::ClientSSL).to_le_bytes());
        p.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
        p.push(45);
        p.extend_from_slice(&[0u8; 23]);
        p
    }

    fn parse_err_code(pkt: &[u8]) -> u16 {
        assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet, got {pkt:?}");
        u16::from_le_bytes([pkt[1], pkt[2]])
    }

    fn test_driver_with_privileges() -> Arc<dyn IDriver> {
        let mut mp = MySQLPrivilege::new();
        let mut add = |u: &str, plugin: &str, auth_str: String, locked: bool, expired: bool| {
            let mut rec = UserRecord::new("%", u, mysql::SelectPriv | mysql::SuperPriv);
            rec.auth_plugin = plugin.to_owned();
            rec.auth_string = auth_str;
            rec.account_locked = locked;
            rec.password_expired = expired;
            mp.add_user(rec);
        };
        add(
            "alice",
            auth_plugin::MYSQL_NATIVE_PASSWORD,
            encode_native_password("s3cr3t"),
            false,
            false,
        );
        add(
            "locked_u",
            auth_plugin::MYSQL_NATIVE_PASSWORD,
            encode_native_password("pass"),
            true,
            false,
        );
        add(
            "expired_u",
            auth_plugin::MYSQL_NATIVE_PASSWORD,
            encode_native_password("pass"),
            false,
            true,
        );
        add(
            "sha2_pw",
            auth_plugin::CACHING_SHA2_PASSWORD,
            new_hash_password("secret", auth_plugin::CACHING_SHA2_PASSWORD),
            false,
            false,
        );
        let handle = Arc::new(PrivHandle::new(mp));
        Arc::new(TestDriver(handle))
    }

    #[derive(Debug)]
    struct AcceptAnyCert;

    impl rustls::client::danger::ServerCertVerifier for AcceptAnyCert {
        fn verify_server_cert(
            &self,
            _end_entity: &rustls::pki_types::CertificateDer<'_>,
            _intermediates: &[rustls::pki_types::CertificateDer<'_>],
            _server_name: &rustls::pki_types::ServerName<'_>,
            _ocsp_response: &[u8],
            _now: rustls::pki_types::UnixTime,
        ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &rustls::pki_types::CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &rustls::pki_types::CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            rustls::crypto::ring::default_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    #[tokio::test]
    async fn server_engine_part2b_handshake_plaintext_and_tls_end_to_end() {
        let tmp =
            std::env::temp_dir().join(format!("tidb_rs_srv_engine_2b_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp);
        let (tls_cfg, auto_reload) =
            load_tls_certificates("", "", "", true, 4096, "", &tmp.to_string_lossy(), false)
                .expect("auto-tls must succeed");
        assert!(auto_reload);
        assert!(tls_cfg.is_some());

        let driver = test_driver_with_privileges();
        let session_mgr = ServerSessionManager::new_standalone();
        let srv = Server::new(driver, Arc::clone(&session_mgr), tls_cfg);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig::default()).unwrap();
        let pool = rt.pool().clone();
        let srv_task = tokio::spawn(async move {
            let _ = serve(listener, srv, session_mgr, pool, async {
                let _ = stop_rx.await;
            })
            .await;
        });

        let base_caps = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientLongPassword
            | mysql::ClientDeprecateEOF;

        // 1. Plaintext mysql_native_password login + COM_PING + COM_QUERY + 1148.
        {
            let mut c = TcpStream::connect(addr).await.unwrap();
            let (seq, greeting) = read_pkt(&mut c).await;
            assert_eq!(seq, 0);
            let salt = extract_salt(&greeting);
            let auth = native_scramble(&salt, "s3cr3t");
            let resp = build_handshake_resp(
                base_caps,
                "alice",
                &auth,
                None,
                Some(auth_plugin::MYSQL_NATIVE_PASSWORD),
            );
            write_pkt(&mut c, 1, &resp).await;
            let (seq, ok) = read_pkt(&mut c).await;
            assert_eq!((seq, ok[0]), (2, mysql::OKHeader));

            write_pkt(&mut c, 0, &[mysql::ComPing]).await;
            let (seq, ok) = read_pkt(&mut c).await;
            assert_eq!((seq, ok[0]), (1, mysql::OKHeader));

            let mut q = vec![mysql::ComQuery];
            q.extend_from_slice(b"SELECT 1 + 1");
            write_pkt(&mut c, 0, &q).await;
            assert_eq!(read_pkt(&mut c).await, (1, vec![1]));
            let (seq, _col) = read_pkt(&mut c).await;
            assert_eq!(seq, 2);
            assert_eq!(read_pkt(&mut c).await, (3, vec![1, b'2']));
            let (seq, eof) = read_pkt(&mut c).await;
            assert_eq!((seq, eof[0]), (4, mysql::EOFHeader));

            write_pkt(&mut c, 0, &[mysql::ComStatistics]).await;
            let (_seq, err) = read_pkt(&mut c).await;
            assert_eq!(parse_err_code(&err), tidb_base::errno::ErrNotAllowedCommand);
            write_pkt(&mut c, 0, &[mysql::ComQuit]).await;
        }

        // 2. Wrong password -> 1045, locked -> 3118, expired -> 1862.
        for (user, pw, expected_code) in [
            ("alice", "wrong", tidb_base::errno::ErrAccessDenied),
            (
                "locked_u",
                "pass",
                tidb_base::errno::ErrAccountHasBeenLocked,
            ),
            (
                "expired_u",
                "pass",
                tidb_base::errno::ErrMustChangePasswordLogin,
            ),
        ] {
            let mut c = TcpStream::connect(addr).await.unwrap();
            let (_seq, greeting) = read_pkt(&mut c).await;
            let salt = extract_salt(&greeting);
            let auth = native_scramble(&salt, pw);
            let resp = build_handshake_resp(
                base_caps,
                user,
                &auth,
                None,
                Some(auth_plugin::MYSQL_NATIVE_PASSWORD),
            );
            write_pkt(&mut c, 1, &resp).await;
            let (_seq, err) = read_pkt(&mut c).await;
            assert_eq!(parse_err_code(&err), expected_code, "user={user}");
        }

        // 3. Real TLS 1.3 upgrade (`SSLRequest` -> `ClientConn::upgrade_to_tls`) +
        //    `caching_sha2_password` full-auth over TLS + `COM_PING`.
        {
            let mut raw = TcpStream::connect(addr).await.unwrap();
            let (seq, _greeting) = read_pkt(&mut raw).await;
            assert_eq!(seq, 0);
            write_pkt(&mut raw, 1, &build_ssl_request(base_caps)).await;

            let client_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyCert))
            .with_no_client_auth();
            let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
            let sni = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            let mut tls_stream = connector.connect(sni, raw).await.expect("TLS upgrade");

            let resp = build_handshake_resp(
                base_caps | mysql::ClientSSL,
                "sha2_pw",
                &[1u8; 32],
                None,
                Some(auth_plugin::MYSQL_NATIVE_PASSWORD),
            );
            write_pkt(&mut tls_stream, 2, &resp).await;

            // Server sends AuthSwitchRequest -> caching_sha2_password.
            let (seq, sw) = read_pkt(&mut tls_stream).await;
            assert_eq!(seq, 3);
            assert_eq!(sw[0], header::AUTH_SWITCH_REQUEST);
            write_pkt(&mut tls_stream, 4, &[2u8; 32]).await;

            // Server sends AuthMoreData [0x01, 0x04] (perform full auth).
            let (seq, more) = read_pkt(&mut tls_stream).await;
            assert_eq!(seq, 5);
            assert_eq!(
                more,
                vec![
                    header::AUTH_MORE_DATA,
                    auth_plugin::CACHING_SHA2_PERFORM_FULL_AUTH
                ]
            );
            write_pkt(&mut tls_stream, 6, b"secret\0").await;

            // Handshake succeeds over TLS!
            let (seq, ok) = read_pkt(&mut tls_stream).await;
            assert_eq!((seq, ok[0]), (7, mysql::OKHeader));

            write_pkt(&mut tls_stream, 0, &[mysql::ComPing]).await;
            let (seq, ok) = read_pkt(&mut tls_stream).await;
            assert_eq!((seq, ok[0]), (1, mysql::OKHeader));
            write_pkt(&mut tls_stream, 0, &[mysql::ComQuit]).await;
        }

        let _ = stop_tx.send(());
        let _ = srv_task.await;
        drop(rt);
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
