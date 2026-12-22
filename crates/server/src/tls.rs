//! TLS 1.2/1.3 server configuration, 4-mode `ClientAuth`, `auto-tls` persistence & 30-day
//! rotation, JWKS control-plane reload wiring, `TlsConnectionState` extraction, and
//! `RewindDuplex` for pipelined `SSLRequest` + `ClientHello` upgrades.

use std::fmt;
use std::fs::OpenOptions;
use std::io::{self, Write as _};
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use rustls::client::danger::HandshakeSignatureValid;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, ProtocolVersion, SignatureScheme};
use tidb_base::tls::{TLS_VERSION_12, TLS_VERSION_13, TlsConnectionState};
use tidb_base::{Error, errors};
use tidb_privilege::{GLOBAL_JWKS, GLOBAL_SESSION_TOKEN_CERT, LOAD_CERT_INTERVAL};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::sync::CancellationToken;

use crate::buffered_read_conn::{DynRead, DynWrite};
use crate::server::Server;

/// Common name used by Go TiDB for auto-generated TLS certificates (`pkg/util/misc.go:639`).
pub const AUTO_CERT_COMMON_NAME: &str = "TiDB_Server_Auto_Generated_Server_Certificate";
/// Validity period of auto-generated TLS certificates (90 days, Go `pkg/util/misc.go:629`).
pub const AUTO_CERT_VALIDITY_DAYS: i64 = 90;
/// Default rotation interval for auto-generated TLS certificates (30 days, Go `pkg/server/server.go:279`).
pub const AUTO_TLS_ROTATION_INTERVAL: Duration = Duration::from_secs(30 * 24 * 3600);
/// Default JWKS refresh interval (1 hour, Go `config.DefAuthTokenRefreshInterval`).
pub const DEFAULT_AUTH_TOKEN_REFRESH_INTERVAL: Duration = Duration::from_secs(3600);

/// Active client-certificate authentication policy matching Go `crypto/tls.ClientAuthType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientAuthMode {
    /// No CA, `require_secure_transport = OFF`: do not request a client certificate.
    NoClientCert,
    /// No CA, `require_secure_transport = ON`: request a client certificate without verifying
    /// against a CA (`verified_chains_der` stays empty).
    RequestClientCert,
    /// CA configured, `require_secure_transport = OFF`: verify client certificate if presented.
    VerifyClientCertIfGiven,
    /// CA configured, `require_secure_transport = ON`: require and verify client certificate.
    RequireAndVerifyClientCert,
}

/// Shared TLS server configuration held atomically in [`Server`].
pub struct TlsServerConfig {
    pub server_config: Arc<rustls::ServerConfig>,
    /// True only when a valid client CA bundle was loaded and configured on the verifier.
    /// When `false`, [`extract_tls_connection_state`] leaves `verified_chains_der` empty.
    pub has_client_ca: bool,
    pub client_auth_mode: ClientAuthMode,
    /// DER-encoded server certificate chain (first element is the leaf certificate), used by
    /// `stat.rs` to report `Ssl_server_not_before` / `Ssl_server_not_after`.
    pub certs_der: Vec<Vec<u8>>,
}

impl fmt::Debug for TlsServerConfig {
    // glue: Debug impl avoiding rustls::ServerConfig internals
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsServerConfig")
            .field("has_client_ca", &self.has_client_ca)
            .field("client_auth_mode", &self.client_auth_mode)
            .finish()
    }
}

/// Custom `rustls` verifier implementing Go's `tls.RequestClientCert` policy: requests a client
/// certificate during handshake, allows connections without one, verifies the TLS handshake
/// signature when one is presented, and leaves CA trust unverified (`has_client_ca = false`).
struct RequestClientCertVerifier {
    provider: Arc<CryptoProvider>,
}

impl fmt::Debug for RequestClientCertVerifier {
    // glue: Debug impl for ClientCertVerifier bound
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RequestClientCertVerifier")
    }
}

impl ClientCertVerifier for RequestClientCertVerifier {
    // glue: rustls ClientCertVerifier for Go RequestClientCert mode
    fn offer_client_auth(&self) -> bool {
        true
    }

    // glue: rustls ClientCertVerifier for Go RequestClientCert mode
    fn client_auth_mandatory(&self) -> bool {
        false
    }

    // glue: rustls ClientCertVerifier for Go RequestClientCert mode
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    // glue: rustls ClientCertVerifier for Go RequestClientCert mode
    fn verify_client_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        Ok(ClientCertVerified::assertion())
    }

    // glue: rustls ClientCertVerifier for Go RequestClientCert mode
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    // glue: rustls ClientCertVerifier for Go RequestClientCert mode
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    // glue: rustls ClientCertVerifier for Go RequestClientCert mode
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Returns the OS hostname matching Go `os.Hostname()` (`uname`/`gethostname`), with a fallback
/// to `/proc/sys/kernel/hostname` and `"localhost"`.
// glue: Go os.Hostname() equivalent for auto-tls certificate SAN
fn os_hostname() -> String {
    if let Ok(os_str) = nix::unistd::gethostname() {
        let s = os_str.to_string_lossy();
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return trimmed.to_owned();
        }
    }
    if let Ok(name) = std::fs::read_to_string("/proc/sys/kernel/hostname") {
        let trimmed = name.trim();
        if !trimmed.is_empty() {
            return trimmed.to_owned();
        }
    }
    "localhost".to_owned()
}

/// Formats a file read error matching Go's `os.ReadFile` (`open <path>: no such file or directory`).
// glue: Go os.ReadFile error string for TLS certificate loading
fn format_open_error(path: &Path, err: &io::Error) -> Error {
    let detail = match err.kind() {
        io::ErrorKind::NotFound => "no such file or directory".to_owned(),
        io::ErrorKind::PermissionDenied => "permission denied".to_owned(),
        _ => err.to_string(),
    };
    errors::new(format!("open {}: {detail}", path.display()))
}

/// Go `tls.CipherSuites()` names enabled by `rustls` (R38: AEAD + forward-secret ECDHE under TLS
/// 1.2 plus TLS 1.3), in Go's exact `tls.CipherSuites()` order.
const ENABLED_GO_CIPHER_NAMES: &[&str] = &[
    "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
    "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
    "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
    "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
    "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256",
    "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256",
    "TLS_AES_128_GCM_SHA256",
    "TLS_AES_256_GCM_SHA384",
    "TLS_CHACHA20_POLY1305_SHA256",
];

/// Generates a self-signed ECDSA P-256 certificate (ignoring `rsa_key_size` per ruling `R41`),
/// writes `<cert_path>` and `<key_path>` (mode `0600`), and logs Go's `INFO "TLS Certificates created"`.
// glue: Go pkg/util/misc.go CreateCertificates (ECDSA P-256 per R41)
pub fn create_self_signed_tls_certificates(
    cert_path: &Path,
    key_path: &Path,
    rsa_key_size: usize,
) -> Result<(), Error> {
    if let Some(parent) = cert_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| errors::new(format!("create cert directory failed: {e}")))?;
    }
    if let Some(parent) = key_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| errors::new(format!("create key directory failed: {e}")))?;
    }

    let hostname = os_hostname();
    let san_names = vec![hostname];

    let mut params = rcgen::CertificateParams::new(san_names)
        .map_err(|e| errors::new(format!("build auto-tls certificate params failed: {e}")))?;
    params.serial_number = Some(rcgen::SerialNumber::from(1u64));
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, AUTO_CERT_COMMON_NAME);
    let now = time::OffsetDateTime::now_utc();
    params.not_before = now;
    params.not_after = now + time::Duration::days(AUTO_CERT_VALIDITY_DAYS);

    // Ruling R41: use rcgen ECDSA P-256 via ring, ignoring security.rsa-key-size.
    let key_pair = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)
        .map_err(|e| errors::new(format!("generate auto-tls ECDSA P-256 key failed: {e}")))?;
    let cert = params
        .self_signed(&key_pair)
        .map_err(|e| errors::new(format!("self-sign auto-tls certificate failed: {e}")))?;

    std::fs::write(cert_path, cert.pem())
        .map_err(|e| errors::new(format!("write auto-tls cert failed: {e}")))?;

    let mut key_file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(key_path)
        .map_err(|e| errors::new(format!("open auto-tls key file failed: {e}")))?;
    key_file
        .write_all(key_pair.serialize_pem().as_bytes())
        .map_err(|e| errors::new(format!("write auto-tls key failed: {e}")))?;
    key_file
        .sync_all()
        .map_err(|e| errors::new(format!("sync auto-tls key failed: {e}")))?;
    std::fs::set_permissions(key_path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| errors::new(format!("chmod 0600 auto-tls key failed: {e}")))?;

    let cert_str = cert_path.to_string_lossy();
    let key_str = key_path.to_string_lossy();
    let validity = Duration::from_secs((AUTO_CERT_VALIDITY_DAYS as u64) * 24 * 3600);
    tidb_base::log_info!(
        "TLS Certificates created",
        "cert" => cert_str.as_ref(),
        "key" => key_str.as_ref(),
        "validity" => validity,
        "rsaKeySize" => rsa_key_size as i64,
    );
    Ok(())
}

/// Loads TLS certificates, applies `security.tls-version`, snapshots `require_secure_transport`
/// into one of the 4 `ClientAuth` policies, persists `auto-tls` certs to
/// `<temp_storage_path>/{cert,key}.pem` (mode `0600`) when enabled, and logs enabled cipher
/// suites per ruling `R38`.
///
/// Returns `(tls_config, auto_reload)` matching Go `pkg/util/misc.go` `LoadTLSCertificates`.
// glue: Go pkg/util/misc.go LoadTLSCertificates (R38 rustls AEAD+ECDHE suites, R41 ECDSA P-256 auto-tls)
#[allow(clippy::too_many_arguments)]
pub fn load_tls_certificates(
    ca: &str,
    key: &str,
    cert: &str,
    auto_tls: bool,
    rsa_key_size: usize,
    min_tls_version: &str,
    temp_storage_path: &str,
    require_secure_transport: bool,
) -> Result<(Option<Arc<TlsServerConfig>>, bool), Error> {
    let mut auto_reload = false;
    let cert_path_buf;
    let key_path_buf;
    let (cert_path, key_path) = if cert.is_empty() || key.is_empty() {
        if !auto_tls {
            tidb_base::log_warn!(
                "Automatic TLS Certificate creation is disabled",
                "error" => tidb_base::structured_log::LogValue::Skip,
            );
            return Ok((None, false));
        }
        auto_reload = true;
        cert_path_buf = Path::new(temp_storage_path).join("cert.pem");
        key_path_buf = Path::new(temp_storage_path).join("key.pem");
        if let Err(err) =
            create_self_signed_tls_certificates(&cert_path_buf, &key_path_buf, rsa_key_size)
        {
            tidb_base::log_warn!("TLS Certificate creation failed", "error" => &err);
            return Err(err);
        }
        (cert_path_buf.as_path(), key_path_buf.as_path())
    } else {
        (Path::new(cert), Path::new(key))
    };

    let cert_bytes = std::fs::read(cert_path).map_err(|e| {
        let err = format_open_error(cert_path, &e);
        tidb_base::log_warn!("load x509 failed", "error" => &err);
        err
    })?;
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| {
            let err = errors::new("tls: failed to find any PEM data in certificate input");
            tidb_base::log_warn!("load x509 failed", "error" => &err);
            err
        })?;
    if certs.is_empty() {
        let err = errors::new("tls: failed to find any PEM data in certificate input");
        tidb_base::log_warn!("load x509 failed", "error" => &err);
        return Err(err);
    }
    let key_bytes = std::fs::read(key_path).map_err(|e| {
        let err = format_open_error(key_path, &e);
        tidb_base::log_warn!("load x509 failed", "error" => &err);
        err
    })?;
    let private_key = PrivateKeyDer::from_pem_slice(&key_bytes).map_err(|_| {
        let err = errors::new("tls: failed to find any PEM data in key input");
        tidb_base::log_warn!("load x509 failed", "error" => &err);
        err
    })?;

    let versions: &[&'static rustls::SupportedProtocolVersion] = match min_tls_version {
        "" | "TLSv1.2" => &[&rustls::version::TLS13, &rustls::version::TLS12],
        "TLSv1.3" => &[&rustls::version::TLS13],
        other => {
            tidb_base::log_warn!(
                "Invalid TLS version, using default instead",
                "tls-version" => other,
            );
            &[&rustls::version::TLS13, &rustls::version::TLS12]
        }
    };

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(versions)
        .map_err(|e| errors::new(format!("configure TLS protocol versions failed: {e}")))?;

    let mut has_client_ca = false;
    let (builder_with_auth, client_auth_mode) = if !ca.is_empty() {
        let ca_bytes = std::fs::read(ca).map_err(|e| {
            let err = format_open_error(Path::new(ca), &e);
            tidb_base::log_warn!("read file failed", "error" => &err);
            err
        })?;
        let mut roots = rustls::RootCertStore::empty();
        let mut added = 0usize;
        for cert_res in CertificateDer::pem_slice_iter(&ca_bytes) {
            if let Ok(c) = cert_res
                && roots.add(c).is_ok()
            {
                added += 1;
            }
        }
        if added > 0 {
            has_client_ca = true;
            let verifier_builder =
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider));
            let (verifier, mode) = if require_secure_transport {
                (
                    verifier_builder
                        .build()
                        .map_err(|e| errors::new(format!("build client cert verifier: {e}")))?,
                    ClientAuthMode::RequireAndVerifyClientCert,
                )
            } else {
                (
                    verifier_builder
                        .allow_unauthenticated()
                        .build()
                        .map_err(|e| errors::new(format!("build client cert verifier: {e}")))?,
                    ClientAuthMode::VerifyClientCertIfGiven,
                )
            };
            (builder.with_client_cert_verifier(verifier), mode)
        } else if require_secure_transport {
            let verifier = Arc::new(RequestClientCertVerifier {
                provider: Arc::clone(&provider),
            });
            (
                builder.with_client_cert_verifier(verifier),
                ClientAuthMode::RequestClientCert,
            )
        } else {
            (builder.with_no_client_auth(), ClientAuthMode::NoClientCert)
        }
    } else if require_secure_transport {
        let verifier = Arc::new(RequestClientCertVerifier {
            provider: Arc::clone(&provider),
        });
        (
            builder.with_client_cert_verifier(verifier),
            ClientAuthMode::RequestClientCert,
        )
    } else {
        (builder.with_no_client_auth(), ClientAuthMode::NoClientCert)
    };

    // Ruling R38: rustls ring provider supports only AEAD+ECDHE TLS 1.2 & TLS 1.3 suites.
    // Match Go `pkg/util/misc.go:542-555`: log all enabled Go cipher suite names in Go order.
    tidb_base::log_info!(
        "Enabled ciphersuites",
        "cipherNames" => ENABLED_GO_CIPHER_NAMES,
    );

    let certs_der: Vec<Vec<u8>> = certs.iter().map(|c| c.as_ref().to_vec()).collect();
    let server_config = builder_with_auth
        .with_single_cert(certs, private_key)
        .map_err(|_| {
            let err = errors::new("tls: private key does not match public key");
            tidb_base::log_warn!("load x509 failed", "error" => &err);
            err
        })?;

    Ok((
        Some(Arc::new(TlsServerConfig {
            server_config: Arc::new(server_config),
            has_client_ca,
            client_auth_mode,
            certs_der,
        })),
        auto_reload,
    ))
}

/// Parameters controlling periodic `auto-tls` certificate rotation on `ControlRuntime`.
#[derive(Clone, Debug)]
pub struct AutoTlsRotationConfig {
    pub ssl_ca: String,
    pub ssl_key: String,
    pub ssl_cert: String,
    pub auto_tls: bool,
    pub rsa_key_size: usize,
    pub min_tls_version: String,
    pub temp_storage_path: String,
    pub interval: Duration,
}

/// Spawns the 30-day `auto-tls` certificate rotation loop onto an explicit Tokio runtime handle
/// (`ControlRuntime::handle()`), atomically swapping [`Server::update_tls_config`].
// glue: Go pkg/server/server.go:277-290 auto-TLS rotation loop on explicit ControlRuntime handle
pub fn spawn_auto_tls_rotation(
    runtime: &tokio::runtime::Handle,
    cancel: CancellationToken,
    server: Arc<Server>,
    cfg: AutoTlsRotationConfig,
) -> tokio::task::JoinHandle<()> {
    runtime.spawn(async move {
        let mut ticker = tokio::time::interval(cfg.interval);
        ticker.tick().await;
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                _ = ticker.tick() => {}
            }
            tidb_base::log_info!("Rotating automatically created TLS Certificates");
            let require_tls = tidb_sessionctx::variable::hook_state::RequireSecureTransport
                .load(std::sync::atomic::Ordering::SeqCst);
            match load_tls_certificates(
                &cfg.ssl_ca,
                &cfg.ssl_key,
                &cfg.ssl_cert,
                cfg.auto_tls,
                cfg.rsa_key_size,
                &cfg.min_tls_version,
                &cfg.temp_storage_path,
                require_tls,
            ) {
                Ok((tls_cfg, _)) => {
                    server.update_tls_config(tls_cfg);
                }
                Err(err) => {
                    tidb_base::log_warn!("TLS Certificate rotation failed", "error" => &err);
                    server.update_tls_config(None);
                }
            }
        }
    })
}

/// Initializes local-file JWKS loading and periodic refresh on an explicit Tokio runtime handle
/// (`ControlRuntime::handle()`), matching Go `pkg/server/server.go:367-382`.
// glue: Go server.go:367-382 JWKS control-plane reload wiring
pub fn init_jwks_reload(
    runtime: &tokio::runtime::Handle,
    cancel: CancellationToken,
    jwks_path: &str,
    refresh_interval_str: &str,
) {
    if jwks_path.is_empty() {
        return;
    }
    let interval = match tidb_base::gostd::time::parse_duration(refresh_interval_str) {
        Ok(ns) if ns > 0 => Duration::from_nanos(ns as u64),
        // Go: non-positive interval disables periodic refresh without logging a parse error.
        Ok(_) => Duration::ZERO,
        Err(_) => {
            tidb_base::log_error!(
                "Fail to parse security.auth-token-refresh-interval. Use default value",
                "security.auth-token-refresh-interval" => refresh_interval_str,
            );
            DEFAULT_AUTH_TOKEN_REFRESH_INTERVAL
        }
    };
    if GLOBAL_JWKS
        .load_jwks_for_auth_token(Some(runtime), Some(cancel), jwks_path, interval)
        .is_err()
    {
        tidb_base::log_error!(
            "Fail to load JWKS from the path",
            "jwks" => jwks_path,
        );
    }
}

/// Initializes `tidb_session_token` signing-certificate loading and periodic rotation on an
/// explicit Tokio runtime handle (`ControlRuntime::handle()`), matching Go
/// `pkg/domain/domain.go:3082-3101` (`Domain.LoadSigningCertLoop`).
///
/// Read-only nodes only need `cert_path` configured (no private key required); when `cert_path` is
/// empty, this is a no-op and `tidb_session_token` remains fail-closed (`1045`).
// go: pkg/domain/domain.go Domain.LoadSigningCertLoop L2 (control-plane signing cert reload loop on explicit runtime handle)
pub fn init_session_token_cert_reload(
    runtime: &tokio::runtime::Handle,
    cancel: CancellationToken,
    cert_path: &str,
    key_path: &str,
) {
    if cert_path.is_empty() {
        return;
    }
    GLOBAL_SESSION_TOKEN_CERT.configure_paths(cert_path, key_path);
    GLOBAL_SESSION_TOKEN_CERT.start_reload_loop(runtime, cancel, LOAD_CERT_INTERVAL);
}

/// Extracts a rank-0 [`TlsConnectionState`] from a completed `rustls::ServerConnection`.
///
/// `verified_chains_der` is populated **only** when `has_client_ca == true` (so a client cert
/// sent under `RequestClientCert` without a CA bundle never satisfies `REQUIRE X509/ISSUER/SUBJECT/SAN`).
// glue: rustls ServerConnection -> tidb_base::tls::TlsConnectionState
pub fn extract_tls_connection_state(
    conn: &rustls::ServerConnection,
    has_client_ca: bool,
) -> TlsConnectionState {
    let version = match conn.protocol_version() {
        Some(ProtocolVersion::TLSv1_2) => TLS_VERSION_12,
        Some(ProtocolVersion::TLSv1_3) => TLS_VERSION_13,
        Some(other) => u16::from(other),
        None => 0,
    };
    let cipher_suite = conn
        .negotiated_cipher_suite()
        .map(|cs| u16::from(cs.suite()))
        .unwrap_or(0);
    let verified_chains_der = if has_client_ca {
        match conn.peer_certificates() {
            Some(chain) if !chain.is_empty() => {
                vec![chain.iter().map(|c| c.as_ref().to_vec()).collect()]
            }
            _ => Vec::new(),
        }
    } else {
        Vec::new()
    };
    TlsConnectionState {
        handshake_complete: !conn.is_handshaking(),
        version,
        cipher_suite,
        verified_chains_der,
    }
}

/// Async duplex stream combining a prefetched byte buffer (`prefix`), a read half, and a write
/// half so `tokio_rustls::TlsAcceptor::accept` can seamlessly consume pipelined `ClientHello`
/// bytes already buffered behind an `SSLRequest`.
pub struct RewindDuplex {
    prefix: Vec<u8>,
    pos: usize,
    reader: DynRead,
    writer: DynWrite,
}

impl RewindDuplex {
    /// Creates a [`RewindDuplex`] replaying `prefix` before reading from `reader`.
    // glue: TLS upgrade rewind duplex constructor
    pub fn new(prefix: Vec<u8>, reader: DynRead, writer: DynWrite) -> Self {
        Self {
            prefix,
            pos: 0,
            reader,
            writer,
        }
    }
}

impl AsyncRead for RewindDuplex {
    // glue: AsyncRead replaying buffered prefix bytes before underlying reader
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.prefix.len() {
            let avail = self.prefix.len() - self.pos;
            let n = avail.min(buf.remaining());
            buf.put_slice(&self.prefix[self.pos..self.pos + n]);
            self.pos += n;
            if self.pos == self.prefix.len() {
                self.prefix.clear();
                self.pos = 0;
            }
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.reader).poll_read(cx, buf)
    }
}

impl AsyncWrite for RewindDuplex {
    // glue: AsyncWrite delegating to underlying writer
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.writer).poll_write(cx, buf)
    }

    // glue: AsyncWrite flush delegating to underlying writer
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_flush(cx)
    }

    // glue: AsyncWrite shutdown delegating to underlying writer
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_shutdown(cx)
    }
}
