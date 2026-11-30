//! Part 2c MySQL server loop for `--protocol-engine=server`.
//!
//! Wires `tidb-server`'s `Server`, `BufferedReadConn`, `PacketIO`, `ClientConn::handshake()`
//! (TLS 1.2/1.3 `upgradeToTLS`, `auto-tls`, `mysql_native_password`, `caching_sha2_password`,
//! `tidb_sm3_password`, `tidb_auth_token`, `auth_socket`, `REQUIRE SSL/X509/SAN`,
//! `CONNECT_WITH_DB` `use_db`, `init_connect`, and `1040` connection-count checks), `QueryCtx`
//! (`PocSessionCtx`), streaming `ClientConn::write_result_set`, and full Part 2c `ClientConn::run()`
//! command loop (`COM_QUIT`, `COM_INIT_DB`, `COM_QUERY` + multi-statements, `COM_FIELD_LIST`,
//! `COM_REFRESH`, `COM_SHUTDOWN`, `COM_STATISTICS`, `COM_PING`, `COM_CHANGE_USER`,
//! `COM_SET_OPTION`, `COM_RESET_CONNECTION`, charset decode/encode, metrics, and panic recovery)
//! into the live `tidb-server` binary.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tidb_runtime::ExecPool;
use tidb_server::conn::{CONN_STATUS_SHUTDOWN, ClientConn};
use tidb_server::proxy_protocol::ProxyProtocolPolicy;
use tidb_server::server::{AcceptedStream, Server};
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::SessionManager;
use tokio::net::{TcpListener, UnixListener};

/// Removes a stale Unix domain socket file before binding by delegating to
/// [`tidb_server::server::cleanup_stale_socket`] and mapping its error text into `std::io::Error`.
// glue: delegates stale Unix socket cleanup to canonical tidb_server::server::cleanup_stale_socket
pub(crate) fn cleanup_stale_socket(path: &Path) -> std::io::Result<()> {
    let path_str = path.to_string_lossy();
    tidb_server::server::cleanup_stale_socket(&path_str).map_err(|err| {
        let msg = err.to_string();
        let kind = if msg.contains("exists and is functional") {
            std::io::ErrorKind::AddrInUse
        } else if msg.contains("instead of a socket file") {
            std::io::ErrorKind::InvalidInput
        } else {
            std::io::ErrorKind::Other
        };
        std::io::Error::new(kind, msg)
    })
}

/// Accepts MySQL TCP and/or Unix domain socket connections and serves each using the ported
/// `tidb-server` transport and Part 2b [`ClientConn::handshake`] (including TLS 1.2/1.3 upgrade
/// and Unix `SO_PEERCRED` `auth_socket` / R39) until `shutdown` resolves.
pub(crate) async fn serve<Fut>(
    tcp_listener: Option<TcpListener>,
    unix_listener: Option<(UnixListener, PathBuf)>,
    server: Arc<Server>,
    session_mgr: Arc<ServerSessionManager>,
    pool: ExecPool,
    shutdown: Fut,
) -> std::io::Result<()>
where
    Fut: Future<Output = ()>,
{
    if tcp_listener.is_none() && unix_listener.is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "Server not configured to listen on either -socket or -host and -port",
        ));
    }
    let pp_cfg = &server.config().proxy_protocol;
    let proxy_policy = if !pp_cfg.networks.is_empty() {
        match ProxyProtocolPolicy::new(&pp_cfg.networks, pp_cfg.header_timeout, pp_cfg.fallbackable)
        {
            Ok(policy) => {
                if tcp_listener.is_some() {
                    tidb_base::log_info!(
                        "server is running MySQL protocol (through PROXY protocol)",
                        "host" => server.config().host.as_str(),
                    );
                } else {
                    tidb_base::log_info!(
                        "server is running MySQL protocol (through PROXY protocol)",
                        "socket" => server.config().socket.as_str(),
                    );
                }
                Some(policy)
            }
            Err(err) => {
                tidb_base::log_error!("ProxyProtocol networks parameter invalid");
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    err.to_string(),
                ));
            }
        }
    } else {
        None
    };
    let (tcp_proxy_policy, unix_proxy_policy) = if tcp_listener.is_some() {
        (proxy_policy, None)
    } else {
        (None, proxy_policy)
    };
    tokio::pin!(shutdown);
    let unix_path = unix_listener.as_ref().map(|(_, p)| p.clone());
    let unix_sock = unix_listener.map(|(l, _)| l);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                server.set_health(false);
                server.set_in_shutdown_mode(true);
                session_mgr.kill_all_connections();
                break;
            }
            accepted = async {
                match tcp_listener.as_ref() {
                    Some(l) => l.accept().await,
                    None => std::future::pending().await,
                }
            } => {
                let (stream, peer_addr) = accepted?;
                let effective_policy = match tcp_proxy_policy.as_ref() {
                    Some(policy) => match policy.check_peer(Some(peer_addr.ip())) {
                        Ok(true) => Some(policy.clone()),
                        Ok(false) => None,
                        Err(pp_err) => {
                            drop(stream);
                            let err = tidb_base::errors::new(pp_err.to_string());
                            tidb_base::log_error!(
                                "PROXY protocol failed",
                                "error" => &err,
                            );
                            continue;
                        }
                    },
                    None => None,
                };
                let cc = server.new_conn(AcceptedStream::Tcp {
                    stream,
                    proxy_policy: effective_policy,
                });
                let server = Arc::clone(&server);
                let session_mgr = Arc::clone(&session_mgr);
                pool.spawn("mysql-conn", async move {
                    serve_client_conn_server_engine(cc, server, session_mgr).await;
                });
            }
            accepted = async {
                match unix_sock.as_ref() {
                    Some(l) => l.accept().await,
                    None => std::future::pending().await,
                }
            } => {
                let (stream, _peer) = accepted?;
                let cc = server.new_conn(AcceptedStream::Unix {
                    stream,
                    proxy_policy: unix_proxy_policy.clone(),
                });
                let server = Arc::clone(&server);
                let session_mgr = Arc::clone(&session_mgr);
                pool.spawn("mysql-unix-conn", async move {
                    serve_client_conn_server_engine(cc, server, session_mgr).await;
                });
            }
        }
    }
    if let Some(path) = unix_path {
        let _ = std::fs::remove_file(path);
    }
    Ok(())
}

/// Serves one accepted [`ClientConn`] through handshake, per-user connection limits,
/// `ServerSessionManager` registration, command loop, and teardown cleanup.
async fn serve_client_conn_server_engine(
    mut cc: ClientConn,
    server: Arc<Server>,
    session_mgr: Arc<ServerSessionManager>,
) {
    let conn_id = cc.connection_id();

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

    if cc.get_ctx().is_none() {
        cleanup_conn(&mut cc, &session_mgr, conn_id);
        return;
    }
    if let Err(err) = cc.increase_user_connections_count() {
        let remote_addr = cc.remote_addr();
        tidb_base::log_warn!(
            "failed to increase the count of connections",
            "conn" => conn_id,
            "error" => &err,
            "remote addr" => remote_addr.as_str(),
        );
        cleanup_conn(&mut cc, &session_mgr, conn_id);
        return;
    }
    cc.sync_session_manager_registration();
    let conn_info = cc.connect_info();
    if let Some(ctx) = cc.get_ctx_mut() {
        ctx.set_session_manager(Some(Arc::clone(&session_mgr) as Arc<dyn SessionManager>));
        ctx.set_connection_info(conn_info);
    }
    cc.sync_conn_control();

    // 2. Run ported Part 2c command loop (`ClientConn::run`).
    cc.run().await;

    // `ClientConn::run()` skips `cc.close()` when `KillAllConnections` already set
    // `CONN_STATUS_SHUTDOWN` (matching Go `conn.go:1084` + `Server.onConn` `defer closeConn`),
    // so always call idempotent `cc.close()` here to guarantee `tidb_server_connections`
    // decrement, `ctx.close()`, and `conn_id` release.
    cc.decrease_user_connection_count();
    if let Err(err) = cc.close() {
        tidb_base::terror::log(Some(&err));
    }
    session_mgr.remove_client(conn_id);
}

fn cleanup_conn(cc: &mut ClientConn, session_mgr: &ServerSessionManager, conn_id: u64) {
    cc.set_status(CONN_STATUS_SHUTDOWN);
    // `Server::new_conn` incremented `tidb_server_connections` on accept, so always run
    // idempotent `cc.close()` on early handshake / user-limit rejection to decrement cleanly.
    if let Err(err) = cc.close() {
        tidb_base::terror::log(Some(&err));
    }
    session_mgr.unregister_conn(conn_id);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use tidb_base::mysql;
    use tidb_base::tls::TlsConnectionState;
    use tidb_mysql_protocol::constants::{auth_plugin, header};
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserRecord};
    use tidb_server::driver::{IDriver, QueryCtx};
    use tidb_server::driver_tidb::TiDBContext;
    use tidb_server::server::Server;
    use tidb_server::session_mgr::ServerSessionManager;
    use tidb_server::tls::load_tls_certificates;
    use tidb_session::{Dialect, Session};
    use tidb_sessionctx::session_mgr::SessionManager;
    use tidb_sessionctx::variable::get_sys_var;
    use tidb_sessionctx::variable::session::GlobalVarAccessor;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};

    fn test_encode_native(pwd: &str) -> String {
        use sha1::Digest as _;
        if pwd.is_empty() {
            return String::new();
        }
        let s1 = sha1::Sha1::digest(pwd.as_bytes());
        let s2 = sha1::Sha1::digest(s1);
        let mut out = String::with_capacity(41);
        out.push('*');
        for b in s2 {
            out.push_str(&format!("{b:02X}"));
        }
        out
    }

    fn test_scramble_native(salt: &[u8], pwd: &str) -> Vec<u8> {
        use sha1::Digest as _;
        let s1 = sha1::Sha1::digest(pwd.as_bytes());
        let s2 = sha1::Sha1::digest(s1);
        let mut h = sha1::Sha1::new();
        h.update(salt);
        h.update(s2);
        let mask = h.finalize();
        (0..20).map(|i| s1[i] ^ mask[i]).collect()
    }

    fn test_hash_sha2(pwd: &str) -> String {
        let salt = b"01234567890123456789";
        let bytes = tidb_privilege::auth_crypto::hash_crypt(
            pwd,
            salt,
            5000,
            tidb_privilege::auth_crypto::sha256_hash,
        );
        String::from_utf8(bytes).expect("hash_crypt output is ASCII")
    }

    struct TestDriver(
        Arc<PrivHandle>,
        Arc<tidb_infoschema::infoschema_v2::InfoSchemaV2>,
    );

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
            se.set_domain_info_schema(Arc::clone(&self.1));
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
        test_scramble_native(salt, password)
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

    async fn test_driver_with_privileges() -> Arc<dyn IDriver> {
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
            test_encode_native("s3cr3t"),
            false,
            false,
        );
        add(
            "bob",
            auth_plugin::MYSQL_NATIVE_PASSWORD,
            test_encode_native("b0b_pw"),
            false,
            false,
        );
        add(
            "locked_u",
            auth_plugin::MYSQL_NATIVE_PASSWORD,
            test_encode_native("pass"),
            true,
            false,
        );
        add(
            "expired_u",
            auth_plugin::MYSQL_NATIVE_PASSWORD,
            test_encode_native("pass"),
            false,
            true,
        );
        add(
            "sha2_pw",
            auth_plugin::CACHING_SHA2_PASSWORD,
            test_hash_sha2("secret"),
            false,
            false,
        );
        let handle = Arc::new(PrivHandle::new(mp));
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        b.init_with_db_infos(vec![], vec![], vec![], 1)
            .await
            .unwrap();
        let is = Arc::new(b.build(1).await);
        Arc::new(TestDriver(handle, is))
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
        let _guard = crate::status::tests::STATUS_SERVER_LOCK.lock().await;
        let tmp =
            std::env::temp_dir().join(format!("tidb_rs_srv_engine_2b_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp);
        let (tls_cfg, auto_reload) =
            load_tls_certificates("", "", "", true, 4096, "", &tmp.to_string_lossy(), false)
                .expect("auto-tls must succeed");
        assert!(auto_reload);
        assert!(tls_cfg.is_some());

        let driver = test_driver_with_privileges().await;
        let session_mgr = ServerSessionManager::new_standalone();
        let srv = Server::new(driver, Arc::clone(&session_mgr), tls_cfg);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sock_path = tmp.join("tidb-test.sock");
        let _ = std::fs::remove_file(&sock_path);
        let unix_listener = UnixListener::bind(&sock_path).unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig::default()).unwrap();
        let pool = rt.pool().clone();
        let sock_path_for_srv = sock_path.clone();
        let mgr_for_srv = Arc::clone(&session_mgr);
        let srv_task = tokio::spawn(async move {
            let _ = serve(
                Some(listener),
                Some((unix_listener, sock_path_for_srv)),
                srv,
                mgr_for_srv,
                pool,
                async {
                    let _ = stop_rx.await;
                },
            )
            .await;
        });

        let mut cleanup = ServerCleanup {
            stop_tx: Some(stop_tx),
            session_mgr: Arc::clone(&session_mgr),
        };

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
            let (seq, stats) = read_pkt(&mut c).await;
            assert_eq!(seq, 1);
            assert!(
                String::from_utf8_lossy(&stats).contains("Uptime:"),
                "COM_STATISTICS should return Uptime stats"
            );
            write_pkt(&mut c, 0, &[0xfe]).await;
            let (_seq, err) = read_pkt(&mut c).await;
            assert_eq!(parse_err_code(&err), tidb_base::errno::ErrUnknown);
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

        // 4. Real Unix domain socket login with `caching_sha2_password` (R39 Unix branch).
        {
            let mut u = UnixStream::connect(&sock_path).await.unwrap();
            let (seq, _greeting) = read_pkt(&mut u).await;
            assert_eq!(seq, 0);
            let resp = build_handshake_resp(
                base_caps,
                "sha2_pw",
                &[2u8; 32],
                None,
                Some(auth_plugin::CACHING_SHA2_PASSWORD),
            );
            write_pkt(&mut u, 1, &resp).await;
            // Server advertised mysql_native_password -> sends AuthSwitchRequest to caching_sha2_password.
            let (seq, sw) = read_pkt(&mut u).await;
            assert_eq!(seq, 2);
            assert_eq!(sw[0], header::AUTH_SWITCH_REQUEST);
            write_pkt(&mut u, 3, &[2u8; 32]).await;
            let (seq, more) = read_pkt(&mut u).await;
            assert_eq!(seq, 4);
            assert_eq!(
                more,
                vec![
                    header::AUTH_MORE_DATA,
                    auth_plugin::CACHING_SHA2_PERFORM_FULL_AUTH
                ]
            );
            write_pkt(&mut u, 5, b"secret\0").await;
            let (seq, ok) = read_pkt(&mut u).await;
            assert_eq!((seq, ok[0]), (6, mysql::OKHeader));
            write_pkt(&mut u, 0, &[mysql::ComPing]).await;
            let (seq, ok) = read_pkt(&mut u).await;
            assert_eq!((seq, ok[0]), (1, mysql::OKHeader));

            // Part 2c live ClientConn::run() command checks over real Unix socket:
            // COM_STATISTICS returns "Uptime: ..." string packet.
            write_pkt(&mut u, 0, &[mysql::ComStatistics]).await;
            let (seq, stats_pkt) = read_pkt(&mut u).await;
            assert_eq!(seq, 1);
            let stats_str = String::from_utf8_lossy(&stats_pkt);
            assert!(
                stats_str.contains("Uptime:"),
                "expected COM_STATISTICS Uptime output, got: {stats_str}"
            );

            // COM_SET_OPTION(0 = enable multi-statements) returns EOF packet (0xfe).
            write_pkt(&mut u, 0, &[mysql::ComSetOption, 0, 0]).await;
            let (seq, eof) = read_pkt(&mut u).await;
            assert_eq!((seq, eof[0]), (1, mysql::EOFHeader));

            // COM_RESET_CONNECTION re-opens session without password check and returns OK.
            write_pkt(&mut u, 0, &[mysql::ComResetConnection]).await;
            let (seq, ok) = read_pkt(&mut u).await;
            assert_eq!((seq, ok[0]), (1, mysql::OKHeader));

            write_pkt(&mut u, 0, &[mysql::ComQuit]).await;
        }

        if let Some(tx) = cleanup.stop_tx.take() {
            let _ = tx.send(());
        }
        let _ = srv_task.await;
        // Wait for spawned connection tasks to run `close_conn` (both `remove_client` and
        // `tidb_metrics::connection_dec`) before dropping `rt` and releasing `STATUS_SERVER_LOCK`.
        poll_until(
            || {
                (session_mgr.show_process_list().is_empty() && tidb_metrics::connections() == 0)
                    .then_some(())
            },
            "empty processlist and zero connection gauge on Part 2b teardown",
        )
        .await;
        assert!(
            !sock_path.exists(),
            "socket file should be removed on shutdown"
        );
        drop(cleanup);
        drop(rt);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn cleanup_stale_socket_checks_file_type_and_liveness() {
        let tmp =
            std::env::temp_dir().join(format!("tidb-rs-cleanup-sock-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        // 1. Non-existent path -> Ok.
        assert!(super::cleanup_stale_socket(&tmp.join("missing.sock")).is_ok());

        // 2. Regular file -> error containing "instead of a socket file", file NOT deleted.
        let reg = tmp.join("not-a-socket.txt");
        std::fs::write(&reg, b"important-data").unwrap();
        let err = super::cleanup_stale_socket(&reg).unwrap_err();
        assert!(
            err.to_string().contains("instead of a socket file"),
            "unexpected error for regular file: {err}"
        );
        assert_eq!(std::fs::read(&reg).unwrap(), b"important-data");

        // 3. Directory -> error containing "instead of a socket file", directory NOT deleted.
        let dir = tmp.join("a-dir");
        std::fs::create_dir(&dir).unwrap();
        let err = super::cleanup_stale_socket(&dir).unwrap_err();
        assert!(
            err.to_string().contains("instead of a socket file"),
            "unexpected error for directory: {err}"
        );
        assert!(dir.is_dir());

        // 4. Live Unix socket -> AddrInUse, socket NOT removed.
        let sock = tmp.join("live.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        let err = super::cleanup_stale_socket(&sock).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        assert!(err.to_string().contains("exists and is functional"));
        assert!(sock.exists());

        // 5. Stale Unix socket (listener dropped) -> removed cleanly.
        drop(listener);
        super::cleanup_stale_socket(&sock).unwrap();
        assert!(!sock.exists(), "stale socket should be removed");

        let _ = std::fs::remove_dir_all(&tmp);
    }

    // Ensure the server & any active client connections are torn down even if an assertion
    // panics, so sibling tests (e.g. `serves_metrics_status_and_404`) never see leaked conns.
    struct ServerCleanup {
        stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
        session_mgr: Arc<ServerSessionManager>,
    }
    impl Drop for ServerCleanup {
        fn drop(&mut self) {
            if let Some(tx) = self.stop_tx.take() {
                let _ = tx.send(());
            }
            self.session_mgr.kill_all_connections();
        }
    }

    async fn poll_until<T>(mut f: impl FnMut() -> Option<T>, desc: &str) -> T {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if let Some(v) = f() {
                return v;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("timed out waiting for {desc}");
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn server_engine_resyncs_conn_control_across_change_user_and_reset_connection() {
        let _guard = crate::status::tests::STATUS_SERVER_LOCK.lock().await;
        let driver = test_driver_with_privileges().await;
        let session_mgr = ServerSessionManager::new_standalone();
        let srv = Server::new(driver, Arc::clone(&session_mgr), None);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig::default()).unwrap();
        let pool = rt.pool().clone();
        let mgr_for_srv = Arc::clone(&session_mgr);
        let srv_task = tokio::spawn(async move {
            let _ = serve(Some(listener), None, srv, mgr_for_srv, pool, async {
                let _ = stop_rx.await;
            })
            .await;
        });

        let mut cleanup = ServerCleanup {
            stop_tx: Some(stop_tx),
            session_mgr: Arc::clone(&session_mgr),
        };

        let base_caps = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientLongPassword
            | mysql::ClientDeprecateEOF;

        // 1. Connect via serve_conn_server_engine as alice.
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
        let (_seq, ok) = read_pkt(&mut c).await;
        assert_eq!(ok[0], mysql::OKHeader);

        // Live ProcessInfo for alice appears right after handshake OK (Go has the same window
        // between writeOK and s.clients[id] = cc, so poll with a short timeout).
        let (conn_id, pi_alice) = poll_until(
            || {
                let plist = session_mgr.show_process_list();
                (plist.len() == 1)
                    .then(|| plist.into_iter().next())
                    .flatten()
            },
            "alice ProcessInfo registration",
        )
        .await;
        assert_eq!(pi_alice.user, "alice");
        assert_eq!(pi_alice.command, mysql::ComSleep);
        let ctrl_alice = session_mgr.get_conn(conn_id).unwrap();

        // 2. COM_CHANGE_USER to bob -> ServerSessionManager re-registers bob's ConnControl,
        //    shares persistent conn_shutdown/wait_shutdown, and exposes bob's live ProcessInfo.
        let mut cu = vec![mysql::ComChangeUser];
        cu.extend_from_slice(b"bob\0");
        let bob_auth = native_scramble(&salt, "b0b_pw");
        cu.push(bob_auth.len() as u8);
        cu.extend_from_slice(&bob_auth);
        cu.push(0); // empty db
        cu.extend_from_slice(&45u16.to_le_bytes());
        cu.extend_from_slice(auth_plugin::MYSQL_NATIVE_PASSWORD.as_bytes());
        cu.push(0);
        write_pkt(&mut c, 0, &cu).await;
        let (_seq, ok_cu) = read_pkt(&mut c).await;
        assert_eq!(ok_cu[0], mysql::OKHeader);

        let (ctrl_bob, pi_bob) = poll_until(
            || {
                let ctrl = session_mgr.get_conn(conn_id)?;
                let pi = session_mgr.get_process_info(conn_id)?;
                (!Arc::ptr_eq(&ctrl_alice.killer, &ctrl.killer)
                    && pi.user == "bob"
                    && pi.command == mysql::ComSleep)
                    .then_some((ctrl, pi))
            },
            "bob ConnControl/ProcessInfo after COM_CHANGE_USER",
        )
        .await;
        assert!(
            Arc::ptr_eq(&ctrl_alice.wait_shutdown, &ctrl_bob.wait_shutdown),
            "per-connection wait_shutdown must be preserved across COM_CHANGE_USER"
        );
        assert_eq!(pi_bob.user, "bob");
        assert_eq!(pi_bob.command, mysql::ComSleep);

        // 3. COM_RESET_CONNECTION -> ServerSessionManager re-registers the reset session's
        //    ConnControl, preserves on_kill/on_reset hooks + wait_shutdown, and updates ProcessInfo.
        write_pkt(&mut c, 0, &[mysql::ComResetConnection]).await;
        let (_seq, ok_reset) = read_pkt(&mut c).await;
        assert_eq!(ok_reset[0], mysql::OKHeader);

        let (ctrl_reset, pi_reset) = poll_until(
            || {
                let ctrl = session_mgr.get_conn(conn_id)?;
                let pi = session_mgr.get_process_info(conn_id)?;
                (!Arc::ptr_eq(&ctrl_bob.killer, &ctrl.killer)
                    && pi.user == "bob"
                    && pi.command == mysql::ComSleep)
                    .then_some((ctrl, pi))
            },
            "reset ConnControl/ProcessInfo after COM_RESET_CONNECTION",
        )
        .await;
        assert!(
            Arc::ptr_eq(&ctrl_bob.wait_shutdown, &ctrl_reset.wait_shutdown),
            "per-connection wait_shutdown must be preserved across COM_RESET_CONNECTION"
        );
        assert_eq!(pi_reset.user, "bob");
        assert_eq!(pi_reset.command, mysql::ComSleep);

        // 4. KILL QUERY sets signal and triggers the session's original KillCancel (on_kill hook
        //    was NOT overwritten!), while keeping the connection alive for COM_PING.
        let kc_wait = ctrl_reset.kill_cancel.clone();
        session_mgr.kill(conn_id, true, false, false);
        tokio::time::timeout(std::time::Duration::from_secs(1), kc_wait.cancelled())
            .await
            .expect("session's own KillCancel must wake on KILL QUERY after COM_RESET_CONNECTION");
        assert_ne!(ctrl_reset.killer.get_kill_signal(), 0);
        assert!(!ctrl_reset.is_wait_shutdown());

        write_pkt(&mut c, 0, &[mysql::ComPing]).await;
        let (_seq, ok_ping) = read_pkt(&mut c).await;
        assert_eq!(ok_ping[0], mysql::OKHeader);

        // 5. KILL CONNECTION closes the TCP connection via the persistent conn_shutdown token.
        session_mgr.kill(conn_id, false, false, false);
        let mut eof_buf = [0u8; 4];
        let eof_res = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            c.read_exact(&mut eof_buf),
        )
        .await
        .expect("KILL CONNECTION must close client stream");
        drop(c);

        // Stop the server and wait for connection teardown BEFORE final assertions so a panic
        // never leaks an active connection gauge into sibling tests.
        if let Some(tx) = cleanup.stop_tx.take() {
            let _ = tx.send(());
        }
        let _ = srv_task.await;
        poll_until(
            || {
                (session_mgr.show_process_list().is_empty() && tidb_metrics::connections() == 0)
                    .then_some(())
            },
            "empty processlist and zero connection gauge on teardown",
        )
        .await;
        drop(cleanup);
        drop(rt);
        assert!(eof_res.is_err(), "expected EOF after KILL CONNECTION");
    }

    #[tokio::test]
    async fn server_engine_part2d_prepared_statements_and_cursors_end_to_end() {
        let _guard = crate::status::tests::STATUS_SERVER_LOCK.lock().await;
        let driver = test_driver_with_privileges().await;
        let session_mgr = ServerSessionManager::new_standalone();
        let srv = Server::new(driver, Arc::clone(&session_mgr), None);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig::default()).unwrap();
        let pool = rt.pool().clone();
        let mgr_for_srv = Arc::clone(&session_mgr);
        let srv_task = tokio::spawn(async move {
            let _ = serve(Some(listener), None, srv, mgr_for_srv, pool, async {
                let _ = stop_rx.await;
            })
            .await;
        });
        let mut cleanup = ServerCleanup {
            stop_tx: Some(stop_tx),
            session_mgr: Arc::clone(&session_mgr),
        };

        let base_caps = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientLongPassword
            | mysql::ClientDeprecateEOF;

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
        let (_seq, ok) = read_pkt(&mut c).await;
        assert_eq!(ok[0], mysql::OKHeader);

        // 1. Strict SQL text decoding rejects invalid UTF-8 in COM_STMT_PREPARE (matching COM_QUERY).
        let mut bad_prep = vec![mysql::ComStmtPrepare];
        bad_prep.extend_from_slice(&[0xff, 0xfe]);
        write_pkt(&mut c, 0, &bad_prep).await;
        let (_, bad_err) = read_pkt(&mut c).await;
        assert_eq!(parse_err_code(&bad_err), 1105);

        // 2. COM_STMT_PREPARE ("SELECT ? + 1") -> COM_STMT_PREPARE_OK + param meta + col meta.
        let mut prep_add = vec![mysql::ComStmtPrepare];
        prep_add.extend_from_slice(b"SELECT ? + 1");
        write_pkt(&mut c, 0, &prep_add).await;
        let (_, hdr) = read_pkt(&mut c).await;
        assert_eq!(hdr[0], 0);
        let stmt_add = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
        let num_cols = u16::from_le_bytes([hdr[5], hdr[6]]);
        let num_params = u16::from_le_bytes([hdr[7], hdr[8]]);
        assert_eq!((num_cols, num_params), (1, 1));
        let _ = read_pkt(&mut c).await; // param def
        let _ = read_pkt(&mut c).await; // col def

        // 3. Standard COM_STMT_EXECUTE: NEW_PARAMS_BOUND_FLAG=1 (? = 41), then 0 (? = 99).
        let build_exec =
            |stmt_id: u32, flags: u8, null_bitmap: &[u8], new_bound: Option<(&[u8], &[u8])>| {
                let mut p = Vec::new();
                p.push(mysql::ComStmtExecute);
                p.extend_from_slice(&stmt_id.to_le_bytes());
                p.push(flags);
                p.extend_from_slice(&1u32.to_le_bytes());
                p.extend_from_slice(null_bitmap);
                if let Some((types, vals)) = new_bound {
                    if types.is_empty() {
                        p.push(0);
                    } else {
                        p.push(1);
                        p.extend_from_slice(types);
                    }
                    p.extend_from_slice(vals);
                }
                p
            };

        write_pkt(
            &mut c,
            0,
            &build_exec(
                stmt_add,
                0,
                &[0x00],
                Some((&[mysql::TypeLonglong, 0x00], &41i64.to_le_bytes())),
            ),
        )
        .await;
        let (_, col_cnt) = read_pkt(&mut c).await;
        assert_eq!(col_cnt, vec![1]);
        let _ = read_pkt(&mut c).await;
        let (_, row1) = read_pkt(&mut c).await;
        let (_, eof1) = read_pkt(&mut c).await;
        assert_eq!(i64::from_le_bytes(row1[2..10].try_into().unwrap()), 42);
        assert_eq!(eof1[0], mysql::EOFHeader);

        // Reuse bound parameter type (NEW_PARAMS_BOUND_FLAG = 0) with ? = 99 -> 100.
        write_pkt(
            &mut c,
            0,
            &build_exec(stmt_add, 0, &[0x00], Some((&[], &99i64.to_le_bytes()))),
        )
        .await;
        let _ = read_pkt(&mut c).await;
        let _ = read_pkt(&mut c).await;
        let (_, row2) = read_pkt(&mut c).await;
        let _ = read_pkt(&mut c).await;
        assert_eq!(i64::from_le_bytes(row2[2..10].try_into().unwrap()), 100);

        // 4. COM_STMT_SEND_LONG_DATA (concat + empty chunk + RESET).
        let mut prep_echo = vec![mysql::ComStmtPrepare];
        prep_echo.extend_from_slice(b"SELECT ?");
        write_pkt(&mut c, 0, &prep_echo).await;
        let (_, hdr_e) = read_pkt(&mut c).await;
        assert_eq!(hdr_e[0], 0);
        let stmt_echo = u32::from_le_bytes([hdr_e[1], hdr_e[2], hdr_e[3], hdr_e[4]]);
        let _ = read_pkt(&mut c).await;
        let _ = read_pkt(&mut c).await;

        let build_long_data = |stmt_id: u32, param_id: u16, payload: &[u8]| {
            let mut p = Vec::with_capacity(7 + payload.len());
            p.push(mysql::ComStmtSendLongData);
            p.extend_from_slice(&stmt_id.to_le_bytes());
            p.extend_from_slice(&param_id.to_le_bytes());
            p.extend_from_slice(payload);
            p
        };

        write_pkt(&mut c, 0, &build_long_data(stmt_echo, 0, b"hel")).await;
        write_pkt(&mut c, 0, &build_long_data(stmt_echo, 0, b"lo")).await;
        write_pkt(
            &mut c,
            0,
            &build_exec(
                stmt_echo,
                0,
                &[0x00],
                Some((&[mysql::TypeVarString, 0x00], &[])),
            ),
        )
        .await;
        let _ = read_pkt(&mut c).await;
        let _ = read_pkt(&mut c).await;
        let (_, row_ld) = read_pkt(&mut c).await;
        let _ = read_pkt(&mut c).await;
        assert_eq!(&row_ld[2..], b"\x05hello");

        // Send long data then COM_STMT_RESET -> bound long data is cleared (next NULL param yields SQL NULL).
        write_pkt(&mut c, 0, &build_long_data(stmt_echo, 0, b"stale")).await;
        let mut reset_pkt = vec![mysql::ComStmtReset];
        reset_pkt.extend_from_slice(&stmt_echo.to_le_bytes());
        write_pkt(&mut c, 0, &reset_pkt).await;
        let (_, ok_reset) = read_pkt(&mut c).await;
        assert_eq!(ok_reset[0], mysql::OKHeader);

        write_pkt(
            &mut c,
            0,
            &build_exec(
                stmt_echo,
                0,
                &[0x01],
                Some((&[mysql::TypeVarString, 0x00], &[])),
            ),
        )
        .await;
        let _ = read_pkt(&mut c).await;
        let _ = read_pkt(&mut c).await;
        let (_, row_null) = read_pkt(&mut c).await;
        let _ = read_pkt(&mut c).await;
        assert_ne!(
            row_null[1] & 0x04,
            0,
            "COM_STMT_RESET must clear bound long data so NULL bitmap yields SQL NULL"
        );

        // 5. CURSOR_TYPE_READ_ONLY + COM_STMT_FETCH (CURSOR_EXISTS -> LAST_ROW_SEND) + COM_STMT_RESET.
        write_pkt(
            &mut c,
            0,
            &build_exec(
                stmt_add,
                mysql::CursorTypeReadOnly as u8,
                &[0x00],
                Some((&[mysql::TypeLonglong, 0x00], &500i64.to_le_bytes())),
            ),
        )
        .await;
        let (_, ccnt) = read_pkt(&mut c).await;
        assert_eq!(ccnt, vec![1]);
        let _ = read_pkt(&mut c).await;
        let (_, eof_cur0) = read_pkt(&mut c).await;
        assert_eq!(eof_cur0[0], mysql::EOFHeader);
        let status_cur0 = u16::from_le_bytes([eof_cur0[3], eof_cur0[4]]);
        assert_ne!(status_cur0 & mysql::ServerStatusCursorExists, 0);

        let build_fetch = |stmt_id: u32, fetch_size: u32| {
            let mut p = Vec::with_capacity(9);
            p.push(mysql::ComStmtFetch);
            p.extend_from_slice(&stmt_id.to_le_bytes());
            p.extend_from_slice(&fetch_size.to_le_bytes());
            p
        };

        // Fetch 0 rows: cursor stays open with SERVER_STATUS_CURSOR_EXISTS set.
        write_pkt(&mut c, 0, &build_fetch(stmt_add, 0)).await;
        let (_, eof_cur1) = read_pkt(&mut c).await;
        let status_cur1 = u16::from_le_bytes([eof_cur1[3], eof_cur1[4]]);
        assert_ne!(status_cur1 & mysql::ServerStatusCursorExists, 0);
        assert_eq!(status_cur1 & mysql::ServerStatusLastRowSend, 0);

        // Fetch remaining row: transitions CURSOR_EXISTS -> LAST_ROW_SEND.
        write_pkt(&mut c, 0, &build_fetch(stmt_add, 10)).await;
        let (_, row_cur) = read_pkt(&mut c).await;
        let (_, eof_cur2) = read_pkt(&mut c).await;
        assert_eq!(i64::from_le_bytes(row_cur[2..10].try_into().unwrap()), 501);
        let status_cur2 = u16::from_le_bytes([eof_cur2[3], eof_cur2[4]]);
        assert_eq!(status_cur2 & mysql::ServerStatusCursorExists, 0);
        assert_ne!(status_cur2 & mysql::ServerStatusLastRowSend, 0);

        // Re-open cursor and verify COM_STMT_RESET closes it (subsequent COM_STMT_FETCH -> 1326).
        write_pkt(
            &mut c,
            0,
            &build_exec(
                stmt_add,
                mysql::CursorTypeReadOnly as u8,
                &[0x00],
                Some((&[], &7i64.to_le_bytes())),
            ),
        )
        .await;
        let _ = read_pkt(&mut c).await;
        let _ = read_pkt(&mut c).await;
        let _ = read_pkt(&mut c).await;

        let mut reset_add = vec![mysql::ComStmtReset];
        reset_add.extend_from_slice(&stmt_add.to_le_bytes());
        write_pkt(&mut c, 0, &reset_add).await;
        let (_, ok_reset_add) = read_pkt(&mut c).await;
        assert_eq!(ok_reset_add[0], mysql::OKHeader);

        write_pkt(&mut c, 0, &build_fetch(stmt_add, 1)).await;
        let (_, err_closed_cur) = read_pkt(&mut c).await;
        assert_eq!(parse_err_code(&err_closed_cur), 1326);

        // 6. COM_STMT_CLOSE removes statement silently -> next EXECUTE returns 1243.
        let mut close_add = vec![mysql::ComStmtClose];
        close_add.extend_from_slice(&stmt_add.to_le_bytes());
        write_pkt(&mut c, 0, &close_add).await;
        write_pkt(
            &mut c,
            0,
            &build_exec(stmt_add, 0, &[0x00], Some((&[], &1i64.to_le_bytes()))),
        )
        .await;
        let (_, err_1243) = read_pkt(&mut c).await;
        assert_eq!(parse_err_code(&err_1243), 1243);

        // Unknown stmt_id directly returns MySQL error 1243.
        write_pkt(&mut c, 0, &build_exec(999_999, 0, &[], None)).await;
        let (_, err_unknown) = read_pkt(&mut c).await;
        assert_eq!(parse_err_code(&err_unknown), 1243);

        // 7. COM_RESET_CONNECTION clears remaining prepared statements (`stmt_echo` -> 1243).
        write_pkt(&mut c, 0, &[mysql::ComResetConnection]).await;
        let (_, ok_conn_reset) = read_pkt(&mut c).await;
        assert_eq!(ok_conn_reset[0], mysql::OKHeader);

        write_pkt(
            &mut c,
            0,
            &build_exec(
                stmt_echo,
                0,
                &[0x00],
                Some((&[mysql::TypeLonglong, 0x00], &1i64.to_le_bytes())),
            ),
        )
        .await;
        let (_, err_after_reset) = read_pkt(&mut c).await;
        assert_eq!(parse_err_code(&err_after_reset), 1243);

        write_pkt(&mut c, 0, &[mysql::ComQuit]).await;
        drop(c);

        if let Some(tx) = cleanup.stop_tx.take() {
            let _ = tx.send(());
        }
        let _ = srv_task.await;
        poll_until(
            || {
                (session_mgr.show_process_list().is_empty() && tidb_metrics::connections() == 0)
                    .then_some(())
            },
            "empty processlist and zero connection gauge after Part 2d teardown",
        )
        .await;
        drop(cleanup);
        drop(rt);
    }
}
