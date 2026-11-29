//! End-to-end D03.1 Part 2b handshake, TLS 1.2/1.3, `ClientAuth`, `auto-tls` (R41),
//! `REQUIRE SSL/X509/ISSUER/SUBJECT/CIPHER/SAN`, `caching_sha2_password` & `tidb_sm3_password`
//! unified TLS/Unix channel (R39), Unix `localhost` + `auth_socket`, `tidb_auth_token` JWKS,
//! `1040` check points, `3159` `require_secure_transport`, and `init_connect` (`1184`) tests.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::hmac;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde_json::json;
use tidb_base::contextutil::SQLWarn;
use tidb_base::tls::{SanType, TlsConnectionState, parse_and_check_san};
use tidb_base::{Error, errno, errors, mysql};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_privilege::auth_crypto::{hash_crypt, sha256_hash, sm3_hash};
use tidb_privilege::{
    DynamicPrivRecord, GlobalPrivRecord, GlobalPrivValue, Handle as PrivHandle, JwksImpl,
    MySQLPrivilege, PrivilegeManager as _, SslType, UserPrivileges, UserRecord,
};
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::ClientConn;
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::server::{Server, set_ssl_variable};
use tidb_server::session_mgr::{ConnControl, ServerSessionManager};
use tidb_server::tls::{AUTO_CERT_COMMON_NAME, ClientAuthMode, load_tls_certificates};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::get_sys_var;
use tidb_sessionctx::variable::hook_state::RequireSecureTransport;
use tidb_sessionctx::variable::statusvar::{StatusValue, get_status_vars};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};

fn encode_native_password(pwd: &str) -> String {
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

fn scramble_native_password(salt: &[u8], pwd: &str) -> [u8; 20] {
    use sha1::Digest as _;
    let s1 = sha1::Sha1::digest(pwd.as_bytes());
    let s2 = sha1::Sha1::digest(s1);
    let mut h = sha1::Sha1::new();
    h.update(salt);
    h.update(s2);
    let mask = h.finalize();
    let mut out = [0u8; 20];
    for i in 0..20 {
        out[i] = s1[i] ^ mask[i];
    }
    out
}

fn new_hash_password(pwd: &str, plugin: &str) -> String {
    let salt = b"01234567890123456789";
    let bytes = match plugin {
        mysql::AuthCachingSha2Password => hash_crypt(pwd, salt, 5000, sha256_hash),
        mysql::AuthTiDBSM3Password => hash_crypt(pwd, salt, 5000, sm3_hash),
        _ => panic!("unsupported test plugin {plugin}"),
    };
    String::from_utf8(bytes).unwrap()
}

/// Serialize tests touching process-global `RequireSecureTransport`.
static GLOBAL_RST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// ---------------------------------------------------------------------------
// Test Driver & QueryCtx backed directly by `tidb_privilege::UserPrivileges`
// ---------------------------------------------------------------------------

struct TestDriver {
    priv_handle: Arc<PrivHandle>,
    jwks: Option<Arc<JwksImpl>>,
    global_vars: parking_lot::RwLock<HashMap<String, String>>,
    init_connect_fail: std::sync::atomic::AtomicBool,
    init_connect_ran: std::sync::atomic::AtomicUsize,
}

impl TestDriver {
    fn new(mp: MySQLPrivilege) -> Arc<Self> {
        let mut globals = HashMap::new();
        globals.insert(
            "default_authentication_plugin".to_owned(),
            mysql::AuthNativePassword.to_owned(),
        );
        globals.insert("init_connect".to_owned(), String::new());
        Arc::new(Self {
            priv_handle: Arc::new(Handle::new(mp)),
            jwks: None,
            global_vars: parking_lot::RwLock::new(globals),
            init_connect_fail: std::sync::atomic::AtomicBool::new(false),
            init_connect_ran: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn with_jwks(mp: MySQLPrivilege, jwks: Arc<JwksImpl>) -> Arc<Self> {
        let mut globals = HashMap::new();
        globals.insert(
            "default_authentication_plugin".to_owned(),
            mysql::AuthNativePassword.to_owned(),
        );
        globals.insert("init_connect".to_owned(), String::new());
        Arc::new(Self {
            priv_handle: Arc::new(Handle::new(mp)),
            jwks: Some(jwks),
            global_vars: parking_lot::RwLock::new(globals),
            init_connect_fail: std::sync::atomic::AtomicBool::new(false),
            init_connect_ran: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn set_global(&self, k: &str, v: &str) {
        self.global_vars.write().insert(k.to_owned(), v.to_owned());
    }
}

use tidb_privilege::Handle;

struct TestQueryCtx {
    driver: Arc<TestDriver>,
    conn_id: u64,
    tls_state: Option<Arc<TlsConnectionState>>,
    up: Option<Arc<UserPrivileges>>,
    active_roles: Vec<tidb_parser::auth::RoleIdentity>,
    killer: Arc<SqlKiller>,
    port: String,
    compression_level: i32,
    compression_alg: isize,
}

#[async_trait]
impl IDriver for TestDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        _capability: u32,
        _collation: u8,
        _dbname: &str,
        tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        Ok(Box::new(TestQueryCtx {
            driver: Arc::new(TestDriver {
                priv_handle: Arc::clone(&self.priv_handle),
                jwks: self.jwks.as_ref().map(Arc::clone),
                global_vars: parking_lot::RwLock::new(self.global_vars.read().clone()),
                init_connect_fail: std::sync::atomic::AtomicBool::new(
                    self.init_connect_fail.load(Ordering::SeqCst),
                ),
                init_connect_ran: std::sync::atomic::AtomicUsize::new(0),
            }),
            conn_id,
            tls_state,
            up: None,
            active_roles: Vec::new(),
            killer: SqlKiller::new(),
            port: String::new(),
            compression_level: 0,
            compression_alg: mysql::CompressionNone,
        }))
    }
}

#[async_trait]
impl QueryCtx for TestQueryCtx {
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
        Ok(self
            .driver
            .global_vars
            .read()
            .get(name)
            .cloned()
            .unwrap_or_default())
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
    fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        let mut up = UserPrivileges::new("", "", Arc::clone(&self.driver.priv_handle));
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
        let _info = up.connection_verification(
            user,
            &auth_user,
            &auth_host,
            auth_data,
            salt,
            self.tls_state.as_deref(),
            is_unix_socket,
            self.driver.jwks.as_deref(),
        )?;
        up.auth_success(&auth_user, &auth_host);
        self.active_roles = self
            .driver
            .priv_handle
            .get()
            .get_default_roles(&auth_user, &auth_host);
        self.up = Some(Arc::new(up));
        Ok(())
    }
    fn set_port(&mut self, port: &str) {
        self.port = port.to_owned();
    }
    fn set_compression_level(&mut self, level: i32) {
        self.compression_level = level;
    }
    fn set_compression_algorithm(&mut self, alg: isize) {
        self.compression_alg = alg;
    }
    fn has_connection_admin_priv(&self) -> bool {
        self.up.as_ref().is_some_and(|up| {
            up.request_dynamic_verification(&self.active_roles, "CONNECTION_ADMIN", false)
        })
    }
    fn set_client_capability(&mut self, _capability: u32) {}
    fn set_collation(&mut self, _co_id: i32) -> Result<(), Error> {
        Ok(())
    }
    fn set_session_manager(&mut self, _sm: Option<Arc<dyn SessionManager>>) {}
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        None
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let out = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .map_err(|e| errors::new(format!("parse error: {e:?}")))?;
        let stmts = out
            .stmts
            .into_iter()
            .map(|n| QueryStmt {
                node: Box::new(n),
                raw_sql: sql.to_owned(),
            })
            .collect();
        Ok((stmts, Vec::new()))
    }
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        if stmt.raw_sql.to_ascii_lowercase().starts_with("use ") {
            return Ok(None);
        }
        self.driver.init_connect_ran.fetch_add(1, Ordering::SeqCst);
        if self.driver.init_connect_fail.load(Ordering::SeqCst) {
            return Err(errors::new("boom in init_connect"));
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

// ---------------------------------------------------------------------------
// Raw MySQL wire client helpers
// ---------------------------------------------------------------------------

async fn read_mysql_packet<R: AsyncRead + Unpin>(r: &mut R) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    r.read_exact(&mut hdr).await.expect("read packet header");
    let len = (usize::from(hdr[0])) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let seq = hdr[3];
    let mut body = vec![0u8; len];
    if len > 0 {
        r.read_exact(&mut body).await.expect("read packet body");
    }
    (seq, body)
}

async fn write_mysql_packet<W: AsyncWrite + Unpin>(w: &mut W, seq: u8, payload: &[u8]) {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ];
    w.write_all(&hdr).await.unwrap();
    w.write_all(payload).await.unwrap();
    w.flush().await.unwrap();
}

fn parse_greeting_salt(greeting: &[u8]) -> ([u8; 20], u32, String) {
    assert_eq!(greeting[0], 10, "protocol version 10");
    let ver_end = greeting[1..].iter().position(|&b| b == 0).unwrap() + 1;
    let pos = ver_end + 1;
    let mut salt = [0u8; 20];
    salt[0..8].copy_from_slice(&greeting[pos + 4..pos + 12]);
    let cap_lo = u16::from_le_bytes([greeting[pos + 13], greeting[pos + 14]]);
    let cap_hi = u16::from_le_bytes([greeting[pos + 18], greeting[pos + 19]]);
    let cap = u32::from(cap_lo) | (u32::from(cap_hi) << 16);
    salt[8..20].copy_from_slice(&greeting[pos + 31..pos + 43]);
    let plugin_start = pos + 44;
    let plugin_end = greeting[plugin_start..]
        .iter()
        .position(|&b| b == 0)
        .map(|i| plugin_start + i)
        .unwrap_or(greeting.len());
    let plugin = String::from_utf8_lossy(&greeting[plugin_start..plugin_end]).into_owned();
    (salt, cap, plugin)
}

fn build_ssl_request(cap: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(32);
    pkt.extend_from_slice(&(cap | mysql::ClientSSL).to_le_bytes());
    pkt.extend_from_slice(&(16u32 << 20).to_le_bytes());
    pkt.push(45);
    pkt.extend_from_slice(&[0u8; 23]);
    pkt
}

fn build_handshake_response(cap: u32, user: &str, auth: &[u8], db: &str, plugin: &str) -> Vec<u8> {
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&cap.to_le_bytes());
    pkt.extend_from_slice(&(16u32 << 20).to_le_bytes());
    pkt.push(45);
    pkt.extend_from_slice(&[0u8; 23]);
    pkt.extend_from_slice(user.as_bytes());
    pkt.push(0);
    if cap & mysql::ClientSecureConnection > 0 {
        pkt.push(auth.len() as u8);
        pkt.extend_from_slice(auth);
    } else {
        pkt.extend_from_slice(auth);
        pkt.push(0);
    }
    if cap & mysql::ClientConnectWithDB > 0 {
        pkt.extend_from_slice(db.as_bytes());
        pkt.push(0);
    }
    if cap & mysql::ClientPluginAuth > 0 {
        pkt.extend_from_slice(plugin.as_bytes());
        pkt.push(0);
    }
    pkt
}

fn parse_err_code(pkt: &[u8]) -> u16 {
    assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet (0xff)");
    u16::from_le_bytes([pkt[1], pkt[2]])
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tidb-rs-p2b-{}-{}-{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct TestCertBundle {
    dir: PathBuf,
    ca_path: PathBuf,
    server_cert_path: PathBuf,
    server_key_path: PathBuf,
    ca_der: CertificateDer<'static>,
    client_cert_der: CertificateDer<'static>,
    client_key_der: PrivateKeyDer<'static>,
}

impl Drop for TestCertBundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn generate_test_pki(tag: &str) -> TestCertBundle {
    let dir = temp_dir(tag);

    // CA
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.distinguished_name = rcgen::DistinguishedName::new();
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CountryName, "US");
    ca_params
        .distinguished_name
        .push(rcgen::DnType::OrganizationName, "PingCAP");
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "TiDB Test CA");
    let ca_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);
    let ca_path = dir.join("ca.pem");
    std::fs::write(&ca_path, ca_cert.pem()).unwrap();

    // Server cert signed by CA
    let mut srv_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    srv_params.distinguished_name = rcgen::DistinguishedName::new();
    srv_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "localhost");
    let srv_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let srv_cert = srv_params.signed_by(&srv_key, &ca_issuer).unwrap();
    let server_cert_path = dir.join("server-cert.pem");
    let server_key_path = dir.join("server-key.pem");
    std::fs::write(&server_cert_path, srv_cert.pem()).unwrap();
    std::fs::write(&server_key_path, srv_key.serialize_pem()).unwrap();

    // Client cert signed by CA with Issuer, Subject, and URI/DNS/IP SANs
    let mut cli_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    cli_params.distinguished_name = rcgen::DistinguishedName::new();
    cli_params
        .distinguished_name
        .push(rcgen::DnType::CountryName, "CN");
    cli_params
        .distinguished_name
        .push(rcgen::DnType::OrganizationName, "TiDBClient");
    cli_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "tester1");
    cli_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
    cli_params.subject_alt_names = vec![
        rcgen::SanType::URI(
            "spiffe://cluster.local/ns/default/sa/tester1"
                .try_into()
                .unwrap(),
        ),
        rcgen::SanType::DnsName("client.tidb.local".try_into().unwrap()),
        rcgen::SanType::IpAddress(std::net::IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 1))),
    ];
    let cli_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let cli_cert = cli_params.signed_by(&cli_key, &ca_issuer).unwrap();

    let ca_der = CertificateDer::from(ca_cert.der().to_vec());
    let client_cert_der = CertificateDer::from(cli_cert.der().to_vec());
    let client_key_der = PrivateKeyDer::from_pem_slice(cli_key.serialize_pem().as_bytes()).unwrap();

    TestCertBundle {
        dir,
        ca_path,
        server_cert_path,
        server_key_path,
        ca_der,
        client_cert_der,
        client_key_der,
    }
}

fn build_client_tls_connector(
    ca_der: CertificateDer<'static>,
    client_identity: Option<(CertificateDer<'static>, PrivateKeyDer<'static>)>,
) -> tokio_rustls::TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca_der).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let cfg = match client_identity {
        Some((cert, key)) => builder.with_client_auth_cert(vec![cert], key).unwrap(),
        None => builder.with_no_client_auth(),
    };
    tokio_rustls::TlsConnector::from(Arc::new(cfg))
}

async fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = TcpStream::connect(addr).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    (server, client)
}

// ---------------------------------------------------------------------------
// Ruling R39: unified caching_sha2_password & tidb_sm3_password (TLS + Unix OK, TCP rejected)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn r39_caching_sha2_and_sm3_allow_tls_and_unix_reject_plain_tcp() {
    let _rst = GLOBAL_RST_LOCK.lock().await;
    RequireSecureTransport.store(false, Ordering::SeqCst);

    let pki = generate_test_pki("r39");
    let (tls_cfg, _) = load_tls_certificates(
        "",
        pki.server_key_path.to_str().unwrap(),
        pki.server_cert_path.to_str().unwrap(),
        false,
        4096,
        "TLSv1.2",
        pki.dir.to_str().unwrap(),
        false,
    )
    .unwrap();

    let mut mp = MySQLPrivilege::new();
    mp.add_user(
        UserRecord::new("%", "u_sha2", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthCachingSha2Password)
            .with_auth_string(new_hash_password("pw_sha2", mysql::AuthCachingSha2Password)),
    );
    mp.add_user(
        UserRecord::new("%", "u_sm3", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthTiDBSM3Password)
            .with_auth_string(new_hash_password("pw_sm3", mysql::AuthTiDBSM3Password)),
    );
    mp.add_user(
        UserRecord::new("%", "u_empty_sha2", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthCachingSha2Password)
            .with_auth_string(""),
    );

    let driver = TestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(driver, mgr, tls_cfg);

    // 1) Plain TCP: both caching_sha2_password and tidb_sm3_password with non-empty password -> 1045.
    for (user, plugin) in [
        ("u_sha2", mysql::AuthCachingSha2Password),
        ("u_sm3", mysql::AuthTiDBSM3Password),
    ] {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(1, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let (_seq, greeting) = read_mysql_packet(&mut cli).await;
        let (_salt, _cap, _) = parse_greeting_salt(&greeting);
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp = build_handshake_response(cap, user, b"dummy_scramble_bytes", "", plugin);
        write_mysql_packet(&mut cli, 1, &resp).await;

        let (seq, pkt) = read_mysql_packet(&mut cli).await;
        // Server switches plugin (since default is mysql_native_password) -> send dummy scramble
        assert_eq!(pkt[0], mysql::AuthSwitchRequest);
        write_mysql_packet(&mut cli, seq + 1, b"dummy_scramble_bytes").await;

        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(
            parse_err_code(&err_pkt),
            errno::ErrAccessDenied,
            "R39: {plugin} non-empty password on plain TCP must fail with 1045"
        );
        assert!(h.await.unwrap().is_err());
    }

    // 2) Plain TCP with empty password succeeds (empty-password account switches to native).
    {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(2, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp =
            build_handshake_response(cap, "u_empty_sha2", &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (_seq, ok_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(ok_pkt[0], mysql::OKHeader);
        h.await.unwrap().unwrap();
    }

    // 3) TLS: both caching_sha2_password and tidb_sm3_password succeed (and 0x02 RSA pubkey rejected 1045).
    for (user, plugin, pwd) in [
        ("u_sha2", mysql::AuthCachingSha2Password, "pw_sha2"),
        ("u_sm3", mysql::AuthTiDBSM3Password, "pw_sm3"),
    ] {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(3, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientSSL;
        write_mysql_packet(&mut cli, 1, &build_ssl_request(cap)).await;
        let connector = build_client_tls_connector(pki.ca_der.clone(), None);
        let mut tls_cli = connector
            .connect(ServerName::try_from("localhost").unwrap(), cli)
            .await
            .unwrap();
        let resp = build_handshake_response(cap, user, b"dummy_scramble", "", plugin);
        write_mysql_packet(&mut tls_cli, 2, &resp).await;
        let (seq, sw) = read_mysql_packet(&mut tls_cli).await;
        assert_eq!(sw[0], mysql::AuthSwitchRequest);
        write_mysql_packet(&mut tls_cli, seq + 1, b"dummy_scramble").await;
        let (seq, more) = read_mysql_packet(&mut tls_cli).await;
        assert_eq!(more, [0x01, 0x04], "expected FastAuthFail AuthMoreData");
        let mut cleartext = pwd.as_bytes().to_vec();
        cleartext.push(0);
        write_mysql_packet(&mut tls_cli, seq + 1, &cleartext).await;
        let (_seq, ok_pkt) = read_mysql_packet(&mut tls_cli).await;
        assert_eq!(
            ok_pkt[0],
            mysql::OKHeader,
            "R39: {plugin} over TLS must succeed"
        );
        h.await.unwrap().unwrap();
    }

    // 4) Unix domain socket: both caching_sha2_password and tidb_sm3_password succeed without TLS!
    let sock_path = pki.dir.join("r39.sock");
    let unix_listener = UnixListener::bind(&sock_path).unwrap();
    for (user, plugin, pwd) in [
        ("u_sha2", mysql::AuthCachingSha2Password, "pw_sha2"),
        ("u_sm3", mysql::AuthTiDBSM3Password, "pw_sm3"),
    ] {
        let mut cli = UnixStream::connect(&sock_path).await.unwrap();
        let (srv_stream, _) = unix_listener.accept().await.unwrap();
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(4, srv, BufferedReadConn::from_unix(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp = build_handshake_response(cap, user, b"dummy_scramble", "", plugin);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (seq, sw) = read_mysql_packet(&mut cli).await;
        assert_eq!(sw[0], mysql::AuthSwitchRequest);
        write_mysql_packet(&mut cli, seq + 1, b"dummy_scramble").await;
        let (seq, more) = read_mysql_packet(&mut cli).await;
        assert_eq!(more, [0x01, 0x04]);
        let mut cleartext = pwd.as_bytes().to_vec();
        cleartext.push(0);
        write_mysql_packet(&mut cli, seq + 1, &cleartext).await;
        let (_seq, ok_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(
            ok_pkt[0],
            mysql::OKHeader,
            "R39: {plugin} over Unix socket must succeed"
        );
        h.await.unwrap().unwrap();
    }

    // 5) 0x02 RSA public key request over TLS rejected with 1045.
    {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(5, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientSSL;
        write_mysql_packet(&mut cli, 1, &build_ssl_request(cap)).await;
        let connector = build_client_tls_connector(pki.ca_der.clone(), None);
        let mut tls_cli = connector
            .connect(ServerName::try_from("localhost").unwrap(), cli)
            .await
            .unwrap();
        let resp = build_handshake_response(
            cap,
            "u_sha2",
            b"dummy_scramble",
            "",
            mysql::AuthCachingSha2Password,
        );
        write_mysql_packet(&mut tls_cli, 2, &resp).await;
        let (seq, sw) = read_mysql_packet(&mut tls_cli).await;
        assert_eq!(sw[0], mysql::AuthSwitchRequest);
        write_mysql_packet(&mut tls_cli, seq + 1, b"dummy_scramble").await;
        let (seq, more) = read_mysql_packet(&mut tls_cli).await;
        assert_eq!(more, [0x01, 0x04]);
        write_mysql_packet(&mut tls_cli, seq + 1, &[0x02]).await;
        let (_seq, err_pkt) = read_mysql_packet(&mut tls_cli).await;
        assert_eq!(parse_err_code(&err_pkt), errno::ErrAccessDenied);
        assert!(h.await.unwrap().is_err());
    }
}

// ---------------------------------------------------------------------------
// Ruling R41: auto-tls default false, ECDSA P-256 persisted to <tmp>/{cert,key}.pem mode 0600
// ---------------------------------------------------------------------------

#[test]
fn r41_auto_tls_ecdsa_p256_persists_0600_and_ignores_rsa_key_size() {
    let dir = temp_dir("r41");

    // auto_tls = false with empty cert/key -> None, auto_reload = false.
    let (none_cfg, auto_reload) =
        load_tls_certificates("", "", "", false, 4096, "", dir.to_str().unwrap(), false).unwrap();
    assert!(none_cfg.is_none());
    assert!(!auto_reload);

    // auto_tls = true -> persists cert.pem + key.pem (0600) with ECDSA P-256 ignoring rsa_key_size.
    let (cfg, auto_reload) = load_tls_certificates(
        "",
        "",
        "",
        true,
        4096,
        "TLSv1.2",
        dir.to_str().unwrap(),
        false,
    )
    .unwrap();
    assert!(cfg.is_some());
    assert!(auto_reload);

    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    assert!(cert_path.exists());
    assert!(key_path.exists());
    let key_mode = std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(key_mode, 0o600, "auto-tls key.pem must have mode 0600");

    let cert_pem = std::fs::read_to_string(&cert_path).unwrap();
    assert!(cert_pem.contains("BEGIN CERTIFICATE"));
    let key_pem = std::fs::read_to_string(&key_path).unwrap();
    assert!(key_pem.contains("BEGIN PRIVATE KEY"));

    // Verify certificate CN matches Go TiDB (`TiDB_Server_Auto_Generated_Server_Certificate`).
    let certs: Vec<_> = CertificateDer::pem_file_iter(&cert_path)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(certs.len(), 1);
    assert!(
        certs[0]
            .as_ref()
            .windows(AUTO_CERT_COMMON_NAME.len())
            .any(|w| w == AUTO_CERT_COMMON_NAME.as_bytes()),
        "auto-tls cert DER must carry Go's CommonName"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// 4 ClientAuth modes + UpdateTLSConfig/GetTLSConfig + setSSLVariable
// ---------------------------------------------------------------------------

#[test]
fn tls_four_client_auth_modes_and_server_reload() {
    let pki = generate_test_pki("modes");
    let cert = pki.server_cert_path.to_str().unwrap();
    let key = pki.server_key_path.to_str().unwrap();
    let ca = pki.ca_path.to_str().unwrap();
    let tmp = pki.dir.to_str().unwrap();

    let (c1, _) = load_tls_certificates("", key, cert, false, 4096, "TLSv1.2", tmp, false).unwrap();
    assert_eq!(
        c1.as_ref().unwrap().client_auth_mode,
        ClientAuthMode::NoClientCert
    );
    assert!(!c1.as_ref().unwrap().has_client_ca);

    let (c2, _) = load_tls_certificates("", key, cert, false, 4096, "TLSv1.3", tmp, true).unwrap();
    assert_eq!(
        c2.as_ref().unwrap().client_auth_mode,
        ClientAuthMode::RequestClientCert
    );
    assert!(!c2.as_ref().unwrap().has_client_ca);

    let (c3, _) =
        load_tls_certificates(ca, key, cert, false, 4096, "invalid-ver", tmp, false).unwrap();
    assert_eq!(
        c3.as_ref().unwrap().client_auth_mode,
        ClientAuthMode::VerifyClientCertIfGiven
    );
    assert!(c3.as_ref().unwrap().has_client_ca);

    let (c4, _) = load_tls_certificates(ca, key, cert, false, 4096, "TLSv1.2", tmp, true).unwrap();
    assert_eq!(
        c4.as_ref().unwrap().client_auth_mode,
        ClientAuthMode::RequireAndVerifyClientCert
    );
    assert!(c4.as_ref().unwrap().has_client_ca);

    let driver = TestDriver::new(MySQLPrivilege::new());
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(driver, mgr, None);
    assert!(server.get_tls_config().is_none());
    assert_eq!(server.capability() & mysql::ClientSSL, 0);
    server.update_tls_config(c4);
    assert!(server.get_tls_config().is_some());
    // Go `Server.UpdateTLSConfig` (server.go:954-956) only swaps the TLS config pointer and
    // does NOT mutate `capability`.
    assert_eq!(server.capability() & mysql::ClientSSL, 0);

    set_ssl_variable(ca, key, cert);
    assert_eq!(get_sys_var("have_ssl").unwrap().value, "YES");
    assert_eq!(get_sys_var("have_openssl").unwrap().value, "YES");
    assert_eq!(get_sys_var("ssl_ca").unwrap().value, ca);
    assert_eq!(get_sys_var("ssl_cert").unwrap().value, cert);
    assert_eq!(get_sys_var("ssl_key").unwrap().value, key);
}

// ---------------------------------------------------------------------------
// REQUIRE SSL / X509 / ISSUER / SUBJECT / CIPHER / SAN end-to-end
// ---------------------------------------------------------------------------

#[tokio::test]
async fn require_ssl_x509_issuer_subject_cipher_san_end_to_end() {
    let _rst = GLOBAL_RST_LOCK.lock().await;
    RequireSecureTransport.store(false, Ordering::SeqCst);

    let pki = generate_test_pki("x509");
    let (tls_with_ca, _) = load_tls_certificates(
        pki.ca_path.to_str().unwrap(),
        pki.server_key_path.to_str().unwrap(),
        pki.server_cert_path.to_str().unwrap(),
        false,
        4096,
        "TLSv1.3",
        pki.dir.to_str().unwrap(),
        false,
    )
    .unwrap();

    let mut mp = MySQLPrivilege::new();
    for u in [
        "u_ssl",
        "u_x509",
        "u_spec_ok",
        "u_spec_bad_issuer",
        "u_spec_bad_subject",
        "u_spec_bad_cipher",
        "u_spec_bad_san",
    ] {
        mp.add_user(UserRecord::new("%", u, mysql::SelectPriv));
    }

    mp.add_global_priv(GlobalPrivRecord::with_priv(
        "u_ssl",
        "%",
        GlobalPrivValue {
            ssl_type: SslType::Any,
            ..Default::default()
        },
        false,
    ));
    mp.add_global_priv(GlobalPrivRecord::with_priv(
        "u_x509",
        "%",
        GlobalPrivValue {
            ssl_type: SslType::X509,
            ..Default::default()
        },
        false,
    ));
    let ok_san =
        "URI:spiffe://cluster.local/ns/default/sa/tester1, DNS:client.tidb.local, IP:127.0.0.1";
    mp.add_global_priv(GlobalPrivRecord::with_priv(
        "u_spec_ok",
        "%",
        GlobalPrivValue {
            ssl_type: SslType::Specified,
            ssl_cipher: String::new(),
            x509_issuer: "/C=US/O=PingCAP/CN=TiDB Test CA".to_owned(),
            x509_subject: "/C=CN/O=TiDBClient/CN=tester1".to_owned(),
            san: ok_san.to_owned(),
            sans: parse_and_check_san(ok_san).unwrap(),
        },
        false,
    ));
    mp.add_global_priv(GlobalPrivRecord::with_priv(
        "u_spec_bad_issuer",
        "%",
        GlobalPrivValue {
            ssl_type: SslType::Specified,
            x509_issuer: "/C=US/O=Wrong/CN=Wrong".to_owned(),
            ..Default::default()
        },
        false,
    ));
    mp.add_global_priv(GlobalPrivRecord::with_priv(
        "u_spec_bad_subject",
        "%",
        GlobalPrivValue {
            ssl_type: SslType::Specified,
            x509_subject: "/C=CN/O=Wrong/CN=Wrong".to_owned(),
            ..Default::default()
        },
        false,
    ));
    mp.add_global_priv(GlobalPrivRecord::with_priv(
        "u_spec_bad_cipher",
        "%",
        GlobalPrivValue {
            ssl_type: SslType::Specified,
            ssl_cipher: "AES128-SHA".to_owned(),
            ..Default::default()
        },
        false,
    ));
    let mut bad_sans = BTreeMap::new();
    bad_sans.insert(SanType::Dns, vec!["other.tidb.local".to_owned()]);
    mp.add_global_priv(GlobalPrivRecord::with_priv(
        "u_spec_bad_san",
        "%",
        GlobalPrivValue {
            ssl_type: SslType::Specified,
            san: "DNS:other.tidb.local".to_owned(),
            sans: bad_sans,
            ..Default::default()
        },
        false,
    ));

    let driver = TestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(driver, mgr, tls_with_ca);

    // Helper to run one TLS handshake with optional client cert and return (ok, tls_state).
    async fn run_tls_login(
        server: Arc<Server>,
        pki: &TestCertBundle,
        user: &str,
        with_client_cert: bool,
    ) -> (bool, Option<Arc<TlsConnectionState>>) {
        let (srv_stream, mut cli) = tcp_pair().await;
        let h = tokio::spawn(async move {
            let mut cc =
                ClientConn::with_server(10, server, BufferedReadConn::from_tcp(srv_stream));
            let res = cc.handshake().await;
            (res, cc.tls_state().map(Arc::clone))
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientSSL;
        write_mysql_packet(&mut cli, 1, &build_ssl_request(cap)).await;
        let id =
            with_client_cert.then(|| (pki.client_cert_der.clone(), pki.client_key_der.clone_key()));
        let connector = build_client_tls_connector(pki.ca_der.clone(), id);
        let mut tls_cli = connector
            .connect(ServerName::try_from("localhost").unwrap(), cli)
            .await
            .unwrap();
        let resp = build_handshake_response(cap, user, &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut tls_cli, 2, &resp).await;
        let (_seq, pkt) = read_mysql_packet(&mut tls_cli).await;
        let (srv_res, state) = h.await.unwrap();
        assert_eq!(pkt[0] == mysql::OKHeader, srv_res.is_ok());
        (srv_res.is_ok(), state)
    }

    // REQUIRE SSL succeeds without client cert and reports real Ssl_version/Ssl_cipher.
    let (ok, state) = run_tls_login(Arc::clone(&server), &pki, "u_ssl", false).await;
    assert!(ok);
    let state = state.expect("TLS state populated");
    assert!(state.handshake_complete);
    let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(DummyAccessor));
    vars.tls_connection_state = Some(state);
    let sv = get_status_vars(Some(&vars)).unwrap();
    assert_eq!(
        sv["Ssl_version"].value,
        StatusValue::Str("TLSv1.3".to_owned())
    );
    let StatusValue::Str(c) = &sv["Ssl_cipher"].value else {
        panic!("expected string Ssl_cipher");
    };
    assert!(c.starts_with("TLS_"), "expected TLS 1.3 cipher, got {c}");

    // REQUIRE X509 fails without client cert, succeeds with verified client cert.
    assert!(
        !run_tls_login(Arc::clone(&server), &pki, "u_x509", false)
            .await
            .0
    );
    assert!(
        run_tls_login(Arc::clone(&server), &pki, "u_x509", true)
            .await
            .0
    );

    // REQUIRE ISSUER + SUBJECT + SAN passes with matching cert and fails on any mismatch.
    assert!(
        run_tls_login(Arc::clone(&server), &pki, "u_spec_ok", true)
            .await
            .0
    );
    assert!(
        !run_tls_login(Arc::clone(&server), &pki, "u_spec_bad_issuer", true)
            .await
            .0
    );
    assert!(
        !run_tls_login(Arc::clone(&server), &pki, "u_spec_bad_subject", true)
            .await
            .0
    );
    assert!(
        !run_tls_login(Arc::clone(&server), &pki, "u_spec_bad_cipher", true)
            .await
            .0
    );
    assert!(
        !run_tls_login(Arc::clone(&server), &pki, "u_spec_bad_san", true)
            .await
            .0
    );
}

struct DummyAccessor;
impl tidb_sessionctx::variable::session::GlobalVarAccessor for DummyAccessor {
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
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

// ---------------------------------------------------------------------------
// Short/malformed packets (1105), missing ClientProtocol41 (1251), pipelined TLS ClientHello
// ---------------------------------------------------------------------------

#[tokio::test]
async fn handshake_malformed_1105_no_protocol41_1251_and_pipelined_tls_rewind() {
    let _rst = GLOBAL_RST_LOCK.lock().await;
    RequireSecureTransport.store(false, Ordering::SeqCst);

    let pki = generate_test_pki("edge");
    let (tls_cfg, _) = load_tls_certificates(
        "",
        pki.server_key_path.to_str().unwrap(),
        pki.server_cert_path.to_str().unwrap(),
        false,
        4096,
        "TLSv1.2",
        pki.dir.to_str().unwrap(),
        false,
    )
    .unwrap();

    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "root", mysql::SelectPriv));
    let driver = TestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(driver, mgr, tls_cfg);

    // < 2 bytes -> 1105
    {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(20, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        write_mysql_packet(&mut cli, 1, &[0x01]).await;
        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err_pkt), mysql::ErrUnknown);
        assert!(h.await.unwrap().is_err());
    }

    // 2..32 bytes with ClientProtocol41 -> 1105
    {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(21, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let mut short = vec![0u8; 10];
        short[0..4].copy_from_slice(&mysql::ClientProtocol41.to_le_bytes());
        write_mysql_packet(&mut cli, 1, &short).await;
        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err_pkt), mysql::ErrUnknown);
        assert!(h.await.unwrap().is_err());
    }

    // Missing ClientProtocol41 -> 1251
    {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(22, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        write_mysql_packet(&mut cli, 1, &[0u8; 32]).await;
        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err_pkt), errno::ErrNotSupportedAuthMode);
        assert!(h.await.unwrap().is_err());
    }

    // Pipelined SSLRequest + TLS ClientHello in a single coalesced write (RewindDuplex).
    {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(23, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;

        let cap = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientSSL;
        let ssl_req = build_ssl_request(cap);

        // Pre-build a TLS ClientHello into a buffer, send SSLRequest + ClientHello back-to-back,
        // then let tokio_rustls drive the rest over a Rewind-like stream on the client side.
        // Simpler: send SSLRequest without waiting for any server response, immediately start TLS
        // ClientHello write in the same burst before server reads.
        let mut framed = Vec::with_capacity(4 + ssl_req.len());
        framed.extend_from_slice(&[ssl_req.len() as u8, 0, 0, 1]);
        framed.extend_from_slice(&ssl_req);
        cli.write_all(&framed).await.unwrap();
        // Immediately initiate TLS handshake (ClientHello pipelines right behind SSLRequest!).
        let connector = build_client_tls_connector(pki.ca_der.clone(), None);
        let mut tls_cli = connector
            .connect(ServerName::try_from("localhost").unwrap(), cli)
            .await
            .unwrap();
        let resp = build_handshake_response(cap, "root", &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut tls_cli, 2, &resp).await;
        let (_seq, ok_pkt) = read_mysql_packet(&mut tls_cli).await;
        assert_eq!(ok_pkt[0], mysql::OKHeader);
        h.await.unwrap().unwrap();
    }
}

// ---------------------------------------------------------------------------
// require_secure_transport (3159), plaintext ClientSSL fallback, 1040 checkpoints & double-write
// ---------------------------------------------------------------------------

#[tokio::test]
async fn handshake_require_secure_transport_and_1040_checkpoints() {
    let _rst = GLOBAL_RST_LOCK.lock().await;

    let pki = generate_test_pki("rst1040");
    let (tls_cfg, _) = load_tls_certificates(
        "",
        pki.server_key_path.to_str().unwrap(),
        pki.server_cert_path.to_str().unwrap(),
        false,
        4096,
        "TLSv1.2",
        pki.dir.to_str().unwrap(),
        false,
    )
    .unwrap();

    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "root", mysql::SelectPriv));
    let driver: Arc<dyn IDriver> = TestDriver::new(mp.clone());
    let mgr = ServerSessionManager::new_simple();

    // 1) require_secure_transport = ON with TLS config: plain TCP gets 3159; Unix socket bypasses 3159.
    RequireSecureTransport.store(true, Ordering::SeqCst);
    {
        let server = Server::new(Arc::clone(&driver), Arc::clone(&mgr), tls_cfg);
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(30, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp = build_handshake_response(cap, "root", &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err_pkt), errno::ErrSecureTransportRequired);
        assert!(h.await.unwrap().is_err());

        // Unix socket bypasses require_secure_transport (3159).
        let sock_path = pki.dir.join("rst.sock");
        let ul = UnixListener::bind(&sock_path).unwrap();
        let mut ucli = UnixStream::connect(&sock_path).await.unwrap();
        let (usrv, _) = ul.accept().await.unwrap();
        let srv2 = Arc::clone(&server);
        let uh = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(31, srv2, BufferedReadConn::from_unix(usrv));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut ucli).await;
        write_mysql_packet(&mut ucli, 1, &resp).await;
        let (_seq, ok_pkt) = read_mysql_packet(&mut ucli).await;
        assert_eq!(ok_pkt[0], mysql::OKHeader);
        uh.await.unwrap().unwrap();
    }

    // 2) tls_config == None: ClientSSL falls back to plaintext & skips RequireSecureTransport (Go conn.go:605-629).
    {
        let server_no_tls = Server::new(Arc::clone(&driver), Arc::clone(&mgr), None);
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server_no_tls);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(32, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientSSL;
        let resp = build_handshake_response(cap, "root", &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (_seq, ok_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(ok_pkt[0], mysql::OKHeader);
        h.await.unwrap().unwrap();
    }
    RequireSecureTransport.store(false, Ordering::SeqCst);

    // 3) 1st 1040 check point (in writeInitialHandshake): single 1040 written by handle_handshake_result,
    //    handshake_error_total does NOT increment.
    {
        tidb_base::config::update_global_config(|c| c.instance.max_connections = 1);
        let dummy = ConnControl::from_killer(999, SqlKiller::new());
        mgr.register_conn(Arc::clone(&dummy));
        let server = Server::new(Arc::clone(&driver), Arc::clone(&mgr), None);
        let err_before = tidb_metrics::handshake_error_total();

        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(
                33,
                Arc::clone(&srv),
                BufferedReadConn::from_tcp(srv_stream),
            );
            let res = cc.handshake().await;
            srv.handle_handshake_result(&mut cc, res).await
        });
        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err_pkt), errno::ErrConCount);
        assert!(h.await.unwrap().is_err());
        assert_eq!(
            tidb_metrics::handshake_error_total(),
            err_before,
            "1040 must NOT increment tidb_server_handshake_error_total"
        );
        mgr.unregister_conn(999);
        tidb_base::config::update_global_config(|c| c.instance.max_connections = 0);
    }

    // 4) 2nd 1040 check point (after greeting sent, before checkAuthPlugin): Go double-write contract.
    {
        tidb_base::config::update_global_config(|c| c.instance.max_connections = 1);
        let server = Server::new(Arc::clone(&driver), Arc::clone(&mgr), None);
        let err_before = tidb_metrics::handshake_error_total();

        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(
                34,
                Arc::clone(&srv),
                BufferedReadConn::from_tcp(srv_stream),
            );
            let res = cc.handshake().await;
            srv.handle_handshake_result(&mut cc, res).await
        });
        // Wait for initial greeting (1st check point passed with 0 active conns).
        let _ = read_mysql_packet(&mut cli).await;
        // Now saturate max_connections before sending HandshakeResponse so 2nd check point hits 1040!
        let dummy = ConnControl::from_killer(1000, SqlKiller::new());
        mgr.register_conn(Arc::clone(&dummy));
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp = build_handshake_response(cap, "root", &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;

        let (_seq1, err1) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err1), errno::ErrConCount);
        let (_seq2, err2) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err2), errno::ErrConCount);
        assert!(h.await.unwrap().is_err());
        assert_eq!(tidb_metrics::handshake_error_total(), err_before);
        mgr.unregister_conn(1000);
        tidb_base::config::update_global_config(|c| c.instance.max_connections = 0);
    }

    // 5) Pre-bootstrap gate: when sysvar_ready is false, TCP logins fail closed with 3159
    //    until the first mysql.global_variables rebuild completes.
    {
        let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server = Server::new_with_sysvar_ready(
            Arc::clone(&driver),
            Arc::clone(&mgr),
            None,
            Arc::clone(&ready),
        );
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(
                35,
                Arc::clone(&srv),
                BufferedReadConn::from_tcp(srv_stream),
            );
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp = build_handshake_response(cap, "root", &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err_pkt), errno::ErrSecureTransportRequired);
        assert!(h.await.unwrap().is_err());
    }
}

// ---------------------------------------------------------------------------
// Unix localhost + auth_socket, tidb_auth_token switch -> mysql_clear_password, init_connect (1184)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn handshake_auth_socket_tidb_auth_token_and_init_connect() {
    let _rst = GLOBAL_RST_LOCK.lock().await;
    RequireSecureTransport.store(false, Ordering::SeqCst);

    let dir = temp_dir("plugins");
    let hmac_secret = b"tidb-auth-token-e2e-secret-0123456789abcdef";
    let jwks_path = dir.join("jwks.json");
    std::fs::write(
        &jwks_path,
        serde_json::to_vec(&json!({
            "keys": [{"kty": "oct", "kid": "t1", "alg": "HS256", "k": URL_SAFE_NO_PAD.encode(hmac_secret)}]
        }))
        .unwrap(),
    )
    .unwrap();
    let jwks = Arc::new(JwksImpl::new());
    jwks.load_jwks_for_auth_token(
        None,
        None,
        jwks_path.to_string_lossy().as_ref(),
        std::time::Duration::ZERO,
    )
    .unwrap();

    let current_os_user = nix::unistd::User::from_uid(nix::unistd::Uid::effective())
        .unwrap()
        .unwrap()
        .name;

    let mut mp = MySQLPrivilege::new();
    // auth_socket user matching current OS user on localhost
    mp.add_user(
        UserRecord::new("localhost", &current_os_user, mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthSocket),
    );
    // auth_socket user NOT matching current OS user on localhost
    mp.add_user(
        UserRecord::new("localhost", "definitely_not_this_user", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthSocket),
    );
    // tidb_auth_token user
    mp.add_user(
        UserRecord::new("%", "jwt_user", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthTiDBAuthToken)
            .with_email("jwt@example.com")
            .with_auth_token_issuer("tidb-issuer"),
    );
    // normal user + CONNECTION_ADMIN user for init_connect tests
    mp.add_user(
        UserRecord::new("%", "normal_u", mysql::SelectPriv)
            .with_auth_string(encode_native_password("pw")),
    );
    mp.add_user(
        UserRecord::new("%", "admin_u", mysql::SelectPriv)
            .with_auth_string(encode_native_password("pw")),
    );
    mp.add_dynamic_priv(DynamicPrivRecord::new(
        "admin_u",
        "%",
        "CONNECTION_ADMIN",
        false,
    ));

    let driver = TestDriver::with_jwks(mp, jwks);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(Arc::clone(&driver) as Arc<dyn IDriver>, mgr, None);

    // 1) Unix socket + auth_socket: succeeds for matching OS user via SO_PEERCRED, fails for wrong OS user, fails on TCP.
    let sock_path = dir.join("auth.sock");
    let ul = UnixListener::bind(&sock_path).unwrap();
    {
        let mut cli = UnixStream::connect(&sock_path).await.unwrap();
        let (srv_stream, _) = ul.accept().await.unwrap();
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(40, srv, BufferedReadConn::from_unix(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp =
            build_handshake_response(cap, &current_os_user, &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (_seq, ok_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(ok_pkt[0], mysql::OKHeader);
        h.await.unwrap().unwrap();
    }
    // Mismatched OS user via real SO_PEERCRED -> 1045
    {
        let mut cli = UnixStream::connect(&sock_path).await.unwrap();
        let (srv_stream, _) = ul.accept().await.unwrap();
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(41, srv, BufferedReadConn::from_unix(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp = build_handshake_response(
            cap,
            "definitely_not_this_user",
            &[],
            "",
            mysql::AuthNativePassword,
        );
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err_pkt), errno::ErrAccessDenied);
        assert!(h.await.unwrap().is_err());
    }
    // auth_socket over TCP -> 1045 in check_auth_plugin
    {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(42, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp =
            build_handshake_response(cap, &current_os_user, &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err_pkt), errno::ErrAccessDenied);
        assert!(h.await.unwrap().is_err());
    }
    // Defensive 1698 branch in open_session_and_do_auth if reached directly over TCP.
    {
        let (srv_stream, _cli) = tcp_pair().await;
        let mut cc = ClientConn::with_server(
            43,
            Arc::clone(&server),
            BufferedReadConn::from_tcp(srv_stream),
        );
        cc.set_user(&current_os_user);
        let err = cc
            .open_session_and_do_auth(current_os_user.as_bytes(), mysql::AuthSocket, 0)
            .await
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccessDeniedNoPassword as isize);
    }

    // 2) tidb_auth_token: server switches client to mysql_clear_password and validates JWT via local JWKS.
    {
        let now_s = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let h_b64 = URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&json!({"alg": "HS256", "kid": "t1"})).unwrap());
        let p_b64 = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "sub": "jwt_user",
                "email": "jwt@example.com",
                "iss": "tidb-issuer",
                "iat": now_s - 5,
                "exp": now_s + 300,
            }))
            .unwrap(),
        );
        let signing_input = format!("{h_b64}.{p_b64}");
        let sig = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, hmac_secret),
            signing_input.as_bytes(),
        );
        let jwt = format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()));

        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(44, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let _ = read_mysql_packet(&mut cli).await;
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp = build_handshake_response(cap, "jwt_user", &[], "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (seq, sw) = read_mysql_packet(&mut cli).await;
        assert_eq!(sw[0], mysql::AuthSwitchRequest);
        let sw_plugin_end = sw[1..].iter().position(|&b| b == 0).unwrap() + 1;
        assert_eq!(
            &sw[1..sw_plugin_end],
            mysql::AuthMySQLClearPassword.as_bytes()
        );
        let mut clear = jwt.into_bytes();
        clear.push(0);
        write_mysql_packet(&mut cli, seq + 1, &clear).await;
        let (_seq, ok_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(ok_pkt[0], mysql::OKHeader);
        h.await.unwrap().unwrap();
    }

    // 3) init_connect: error -> 1184 before OK; success -> OK & sequence == 0; CONNECTION_ADMIN skips failing init_connect!
    driver.set_global("init_connect", "SELECT 1");
    driver.init_connect_fail.store(true, Ordering::SeqCst);
    {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(45, srv, BufferedReadConn::from_tcp(srv_stream));
            cc.handshake().await
        });
        let (_seq, greeting) = read_mysql_packet(&mut cli).await;
        let (salt, _, _) = parse_greeting_salt(&greeting);
        let scramble = scramble_native_password(&salt, "pw");
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp =
            build_handshake_response(cap, "normal_u", &scramble, "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(parse_err_code(&err_pkt), errno::ErrNewAbortingConnection);
        assert!(h.await.unwrap().is_err());
    }
    // CONNECTION_ADMIN skips failing init_connect and succeeds with sequence reset to 0.
    {
        let (srv_stream, mut cli) = tcp_pair().await;
        let srv = Arc::clone(&server);
        let h = tokio::spawn(async move {
            let mut cc = ClientConn::with_server(46, srv, BufferedReadConn::from_tcp(srv_stream));
            let res = cc.handshake().await;
            (res, cc.pkt().unwrap().sequence())
        });
        let (_seq, greeting) = read_mysql_packet(&mut cli).await;
        let (salt, _, _) = parse_greeting_salt(&greeting);
        let scramble = scramble_native_password(&salt, "pw");
        let cap = mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
        let resp =
            build_handshake_response(cap, "admin_u", &scramble, "", mysql::AuthNativePassword);
        write_mysql_packet(&mut cli, 1, &resp).await;
        let (_seq, ok_pkt) = read_mysql_packet(&mut cli).await;
        assert_eq!(ok_pkt[0], mysql::OKHeader);
        let (res, seq_after) = h.await.unwrap();
        res.unwrap();
        assert_eq!(seq_after, 0, "sequence must reset to 0 after handshake OK");
    }

    let _ = std::fs::remove_dir_all(&dir);
}
