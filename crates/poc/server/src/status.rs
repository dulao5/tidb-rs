//! The status port (Go TiDB's `--status`), reduced to what monitoring needs:
//!
//! - `GET /metrics`: Prometheus text exposition of every metric (`tidb_metrics::gather_text`).
//! - `GET /status`: `{"connections":N,"version":"...","git_hash":"..."}` like Go's
//!   `/status` (without Go's `status.init_stats_percentage`: there are no statistics here), or HTTP
//!   `500 Internal Server Error` with an empty body while L2/L4 node refusal or graceful shutdown
//!   is active.
//! - `GET /health`: status-only health check (`200 OK` or `500 Internal Server Error`, empty body,
//!   `Content-Length: 0`, exact same health semantics as `/status`; `#594`, ruling `R43`).
//!
//! Every other path answers `404 page not found` (Go's `http.NotFound` text). The listener
//! speaks HTTP/1.1 and HTTP/2 (prior knowledge), optionally wrapped in cluster TLS
//! (`security.cluster-ssl-ca`, `cluster-ssl-cert`, `cluster-ssl-key`, `cluster-verify-cn`, matching
//! Go `pkg/server/http_status.go:104-115, 550-567`). When cluster TLS is enabled and
//! `status.plaintext-health-check = true` (default `false`), non-TLS connections are routed to a
//! strict plaintext handler that serves ONLY `GET /health` and immediately closes any other
//! request with `400 Bad Request`. HTTP/2 requests with a gRPC content type go to `rpc` (Go's cmux
//! splits the port the same way): the TiDB coprocessor and diagnostics services that Go TiDB calls
//! on every node's status port (issue #161, `docs/adr/0006-metrics.md`).

use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt as _;
use hyper::HeaderMap;
use hyper::Method;
use hyper::Request;
use hyper::Response;
use hyper::StatusCode;
use hyper::body::Frame;
use hyper::body::Incoming;
use hyper::body::SizeHint;
use hyper::header::CONTENT_TYPE;
use hyper::header::HeaderValue;
use hyper::service::service_fn;
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::TokioIo;
use hyper_util::server::conn::auto;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureScheme};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;

/// TLS record content type for Handshake (`ClientHello`).
const TLS_HANDSHAKE_RECORD_TYPE: u8 = 0x16;
/// Bound on first-byte sniff and plaintext `/health` header read/write so stalled probes cannot
/// leak tasks on `ControlRuntime`.
const PLAINTEXT_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on TLS handshake completion on the status port.
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum HTTP header size accepted by the strict plaintext `/health` handler.
const MAX_PLAINTEXT_HEADER_BYTES: usize = 8 * 1024;

/// Async callback invoked by `POST /labels` to publish updated labels to etcd.
pub type LabelUpdater = Arc<
    dyn Fn(BTreeMap<String, String>) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// Bound on single cross-node `/optimize_trace/dump/{filename}?forward=true` peer request.
const OPTIMIZE_TRACE_FORWARD_TIMEOUT: Duration = Duration::from_secs(10);
/// Configuration for `GET /optimize_trace/dump/{filename}` (`D03.2` / `D14.2 O-4b`).
#[derive(Clone, Default)]
pub struct OptimizeTraceStatusConfig {
    /// Live `InfoSyncer` for cross-node topology lookup when forwarding dump requests.
    pub info_syncer: Option<Arc<tidb_domain::InfoSyncer>>,
    /// This node's advertised address (matched against `topo.ip` to skip self).
    pub advertise_address: String,
    /// This node's status port (matched against `topo.status_port` to skip self).
    pub status_port: u32,
    /// Optional outbound cluster TLS client config (`security.cluster-ssl-{ca,cert,key}`).
    pub cluster_tls_client: Option<Arc<rustls::ClientConfig>>,
    /// Optional directory override for tests (`None` uses `tidb_domain::optimize_trace::get_optimizer_trace_dir_name()`).
    pub dir_override: Option<PathBuf>,
}

/// What `/status` reports.
#[derive(Clone)]
pub struct StatusInfo {
    /// The MySQL server version string (Go: `mysql.ServerVersion`).
    pub version: String,
    pub git_hash: String,
    /// Configured `status-host` (Go `http_status.go:97-102` logs `net.JoinHostPort(host, port)`
    /// for `"listening on addr"` rather than the dual-stack listener address). Empty falls back
    /// to `listener.local_addr()`.
    pub listen_host: String,
    /// Shared session manager for handling incoming `TypeKill` gRPC calls.
    pub session_mgr: Option<Arc<tidb_server::session_mgr::ServerSessionManager>>,
    /// Optional etcd label updater invoked by `POST /labels`.
    pub label_updater: Option<LabelUpdater>,
    /// Shared rolling-upgrade guard checked by `GET /status` and `GET /health` (`#589 Option A`).
    pub upgrade_guard: Option<Arc<tidb_domain::UpgradeGuard>>,
    /// Shared health flag (`false` during graceful shutdown causes `GET /status` and `GET /health`
    /// to return HTTP 500, matching Go `http_status.go:590-593` and coordinating with
    /// `tidb-server`'s `COM_PING` 1053).
    pub health: Arc<AtomicBool>,
    /// Optional cluster TLS server config (`security.cluster-ssl-{ca,cert,key}` and
    /// `security.cluster-verify-cn`, matching Go `pkg/server/http_status.go:104-115, 550-567`).
    pub cluster_tls: Option<Arc<rustls::ServerConfig>>,
    /// Opt-in plaintext `GET /health` probe support when cluster TLS is enabled
    /// (`status.plaintext-health-check`, default `false`, `#594`, ruling `R43`).
    pub plaintext_health_check: bool,
    /// Optional bounded shadow-read mismatch ring buffer (`GET /shadow/mismatches`).
    pub shadow_mismatches: Option<Arc<tidb_server::shadow_compare::ShadowMismatchBuffer>>,
    /// Configured TiDB log file path (`log.file.filename`) scanned by `Diagnostics/search_log`.
    pub log_file: String,
    /// Server-side `kv.TiDB` coprocessor DAG handler (`D12.13 CSD8c`).
    pub coprocessor: Option<Arc<tidb_server::coprocessor::CoprocessorServer>>,
    /// `GET /optimize_trace/dump/{filename}` handler config (`D03.2` / `D14.2 O-4b`).
    pub optimize_trace: OptimizeTraceStatusConfig,
}

impl StatusInfo {
    /// Returns `true` when the node is serving requests (not shutting down and not refusing
    /// requests under rolling-upgrade schema incompatibility).
    pub fn is_healthy(&self) -> bool {
        self.health.load(Ordering::SeqCst)
            && self.upgrade_guard.as_ref().is_none_or(|g| !g.is_refused())
    }
}

impl std::fmt::Debug for StatusInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatusInfo")
            .field("version", &self.version)
            .field("git_hash", &self.git_hash)
            .field("listen_host", &self.listen_host)
            .field("has_session_mgr", &self.session_mgr.is_some())
            .field("has_label_updater", &self.label_updater.is_some())
            .field("has_upgrade_guard", &self.upgrade_guard.is_some())
            .field("healthy", &self.health.load(Ordering::SeqCst))
            .field("has_cluster_tls", &self.cluster_tls.is_some())
            .field("plaintext_health_check", &self.plaintext_health_check)
            .finish()
    }
}

/// Wraps `WebPkiClientVerifier` with `security.cluster-verify-cn` Subject Common Name checking,
/// matching Go `Server.SetCNChecker` (`pkg/server/http_status.go:550-567`).
struct ClusterCnClientCertVerifier {
    inner: Arc<dyn ClientCertVerifier>,
    allowed_cns: HashSet<String>,
    raw_cns: Vec<String>,
}

impl std::fmt::Debug for ClusterCnClientCertVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterCnClientCertVerifier")
            .field("allowed_cns", &self.allowed_cns)
            .finish()
    }
}

impl ClientCertVerifier for ClusterCnClientCertVerifier {
    fn offer_client_auth(&self) -> bool {
        self.inner.offer_client_auth()
    }

    fn client_auth_mandatory(&self) -> bool {
        self.inner.client_auth_mandatory()
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.inner.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let verified = self
            .inner
            .verify_client_cert(end_entity, intermediates, now)?;
        let (_, cert) = x509_parser::parse_x509_certificate(end_entity.as_ref()).map_err(|_| {
            rustls::Error::InvalidCertificate(rustls::CertificateError::BadEncoding)
        })?;
        // Go `pkix.Name.FillFromRDNSequence` stores the last CN attribute in `Subject.CommonName`.
        let leaf_cn = cert
            .subject()
            .iter_common_name()
            .last()
            .and_then(|attr| attr.as_str().ok());
        if leaf_cn.is_some_and(|cn| self.allowed_cns.contains(cn)) {
            Ok(verified)
        } else {
            let expected = format!("[{}]", self.raw_cns.join(" "));
            Err(rustls::Error::General(format!(
                "client certificate authentication failed. The Common Name from the client certificate was not found in the configuration cluster-verify-cn with value: {expected}",
            )))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        self.inner.requires_raw_public_keys()
    }
}

/// Reloads the status-port cluster certificate/key pair from disk on every TLS handshake,
/// matching Go `client-go/config/security.go:84-102` (`GetCertificate`).
struct ReloadingClusterCertResolver {
    cert_path: PathBuf,
    key_path: PathBuf,
    provider: Arc<CryptoProvider>,
}

impl std::fmt::Debug for ReloadingClusterCertResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReloadingClusterCertResolver")
            .field("cert_path", &self.cert_path)
            .field("key_path", &self.key_path)
            .finish()
    }
}

impl ReloadingClusterCertResolver {
    fn load(&self) -> Result<Arc<CertifiedKey>, String> {
        let cert_bytes = std::fs::read(&self.cert_path).map_err(|e| {
            format!(
                "could not load cluster cert {}: {e}",
                self.cert_path.display()
            )
        })?;
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_bytes)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                format!(
                    "could not parse cluster cert {}: {e}",
                    self.cert_path.display()
                )
            })?;
        if certs.is_empty() {
            return Err(format!(
                "could not load cluster cert {}: no PEM certificates found",
                self.cert_path.display()
            ));
        }

        let key_bytes = std::fs::read(&self.key_path).map_err(|e| {
            format!(
                "could not load cluster key {}: {e}",
                self.key_path.display()
            )
        })?;
        let private_key = PrivateKeyDer::from_pem_slice(&key_bytes).map_err(|e| {
            format!(
                "could not parse cluster key {}: {e}",
                self.key_path.display()
            )
        })?;

        let certified_key = CertifiedKey::from_der(certs, private_key, &self.provider)
            .map_err(|e| format!("could not load cluster key pair: {e}"))?;
        certified_key
            .keys_match()
            .map_err(|e| format!("could not load cluster key pair: {e}"))?;
        Ok(Arc::new(certified_key))
    }
}

impl ResolvesServerCert for ReloadingClusterCertResolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        match self.load() {
            Ok(certified_key) => Some(certified_key),
            Err(err) => {
                tidb_base::log_warn!(
                    "reload cluster TLS certificate failed",
                    "error" => err.as_str(),
                );
                None
            }
        }
    }
}

/// Server certificate resolver for CA-only cluster TLS (`cluster-ssl-ca` set without
/// `cluster-ssl-cert`/`cluster-ssl-key`): keeps the status listener strictly on TLS (never
/// downgrading to plaintext HTTP) and rejects TLS handshakes until a server certificate and key
/// are configured, matching Go `tls.Listen` with empty `tls.Config.Certificates`
/// (`pkg/server/http_status.go:104-115`).
#[derive(Debug)]
struct NoClusterCertResolver;

impl ResolvesServerCert for NoClusterCertResolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        None
    }
}

/// Builds the status-port cluster TLS configuration from `[security]`, matching Go
/// `ClusterSecurity().ToTLSConfig()` + `Server.SetCNChecker()`
/// (`pkg/server/http_status.go:104-115, 550-567`).
///
/// Returns `Ok(None)` only when `security.cluster-ssl-ca` is empty (cluster TLS disabled).
/// When `cluster-ssl-ca` is set without `cluster-ssl-cert`/`cluster-ssl-key`, outbound clients
/// may still use CA-only TLS while the status port remains on TLS with [`NoClusterCertResolver`]
/// so it never falls back to plaintext HTTP.
pub fn build_cluster_tls_config(
    security: &tidb_base::config::Security,
) -> Result<Option<Arc<rustls::ServerConfig>>, String> {
    let ca_empty = security.cluster_ssl_ca.is_empty();
    let cert_empty = security.cluster_ssl_cert.is_empty();
    let key_empty = security.cluster_ssl_key.is_empty();
    let verify_cn = security.cluster_verify_cn.as_deref().unwrap_or(&[]);

    if ca_empty {
        if !cert_empty || !key_empty {
            return Err(
                "cluster-ssl-ca must be set when cluster-ssl-cert or cluster-ssl-key is configured"
                    .to_owned(),
            );
        }
        return Ok(None);
    }

    let ca_path = Path::new(&security.cluster_ssl_ca);
    let ca_bytes = std::fs::read(ca_path)
        .map_err(|e| format!("could not read ca certificate {}: {e}", ca_path.display()))?;
    let mut roots = rustls::RootCertStore::empty();
    let mut added = 0usize;
    for cert_res in CertificateDer::pem_slice_iter(&ca_bytes) {
        if let Ok(c) = cert_res
            && roots.add(c).is_ok()
        {
            added += 1;
        }
    }
    if added == 0 {
        return Err("failed to append ca certs".to_owned());
    }

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cert_resolver: Arc<dyn ResolvesServerCert> = match (cert_empty, key_empty) {
        (true, true) => {
            if !verify_cn.is_empty() {
                return Err(
                    "cluster-ssl-cert and cluster-ssl-key must be set when cluster-verify-cn is configured"
                        .to_owned(),
                );
            }
            // Match Go `pkg/server/http_status.go:104-115`: once `cluster-ssl-ca` is set, the
            // status port never downgrades to plaintext HTTP; without a server cert/key, TLS
            // handshakes are rejected while outbound CA-only cluster TLS continues to work.
            tidb_base::log_error!(
                "cluster-ssl-ca is configured without cluster-ssl-cert and cluster-ssl-key; status port stays on TLS and will reject handshakes until both are set",
            );
            Arc::new(NoClusterCertResolver)
        }
        (false, false) => {
            let resolver = Arc::new(ReloadingClusterCertResolver {
                cert_path: PathBuf::from(&security.cluster_ssl_cert),
                key_path: PathBuf::from(&security.cluster_ssl_key),
                provider: Arc::clone(&provider),
            });
            // Pre-validate certificate/key loading at startup (Go `client-go/config/security.go:93-96`).
            resolver.load()?;
            resolver
        }
        _ => {
            return Err(
                "cluster-ssl-cert and cluster-ssl-key must both be set when configuring cluster server TLS"
                    .to_owned(),
            );
        }
    };

    // Go `ClusterSecurity().ToTLSConfig()` never applies `security.min-tls-version` to the status
    // port; keep the default TLS 1.2 + TLS 1.3 protocol versions here.
    let builder = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .map_err(|e| format!("configure cluster TLS protocol versions failed: {e}"))?;

    let builder_with_auth = if !verify_cn.is_empty() {
        let allowed_cns: HashSet<String> = verify_cn.iter().map(|s| s.trim().to_owned()).collect();
        let inner =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
                .build()
                .map_err(|e| format!("build cluster client cert verifier failed: {e}"))?;
        let verifier = Arc::new(ClusterCnClientCertVerifier {
            inner,
            allowed_cns,
            raw_cns: verify_cn.to_vec(),
        });
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };

    let mut server_config = builder_with_auth.with_cert_resolver(cert_resolver);
    // Match Go `pkg/server/http_status.go:113`: prefer http/1.1 then h2 for status/gRPC cmux.
    server_config.alpn_protocols = vec![b"http/1.1".to_vec(), b"h2".to_vec()];
    Ok(Some(Arc::new(server_config)))
}

/// Wraps `WebPkiServerVerifier` with `security.cluster-verify-cn` Subject Common Name checking
/// for outbound cluster TLS peer requests.
struct ClusterCnServerCertVerifier {
    inner: Arc<dyn ServerCertVerifier>,
    allowed_cns: HashSet<String>,
    raw_cns: Vec<String>,
}

impl std::fmt::Debug for ClusterCnServerCertVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterCnServerCertVerifier")
            .field("allowed_cns", &self.allowed_cns)
            .finish()
    }
}

impl ServerCertVerifier for ClusterCnServerCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let verified = self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        )?;
        let (_, cert) = x509_parser::parse_x509_certificate(end_entity.as_ref()).map_err(|_| {
            rustls::Error::InvalidCertificate(rustls::CertificateError::BadEncoding)
        })?;
        let leaf_cn = cert
            .subject()
            .iter_common_name()
            .last()
            .and_then(|attr| attr.as_str().ok());
        if leaf_cn.is_some_and(|cn| self.allowed_cns.contains(cn)) {
            Ok(verified)
        } else {
            let expected = format!("[{}]", self.raw_cns.join(" "));
            Err(rustls::Error::General(format!(
                "server certificate authentication failed. The Common Name from the server certificate was not found in the configuration cluster-verify-cn with value: {expected}",
            )))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// Builds an outbound cluster TLS `rustls::ClientConfig` from `security.cluster-ssl-{ca,cert,key}`
/// and `security.cluster-verify-cn` for internal status-port peer requests.
pub fn build_cluster_tls_client_config(
    security: &tidb_base::config::Security,
) -> Result<Option<Arc<rustls::ClientConfig>>, String> {
    if security.cluster_ssl_ca.is_empty() {
        return Ok(None);
    }
    if security.cluster_ssl_cert.is_empty() != security.cluster_ssl_key.is_empty() {
        return Err(
            "cluster-ssl-cert and cluster-ssl-key must both be configured together".to_owned(),
        );
    }
    let ca_path = Path::new(&security.cluster_ssl_ca);
    let ca_bytes = std::fs::read(ca_path)
        .map_err(|e| format!("could not read ca certificate {}: {e}", ca_path.display()))?;
    let mut roots = rustls::RootCertStore::empty();
    let mut added = 0usize;
    for cert_res in CertificateDer::pem_slice_iter(&ca_bytes) {
        if let Ok(c) = cert_res
            && roots.add(c).is_ok()
        {
            added += 1;
        }
    }
    if added == 0 {
        return Err("failed to append ca certs".to_owned());
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let base_builder = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .map_err(|e| format!("configure cluster TLS client protocol versions failed: {e}"))?;
    let allowed_cns: Vec<String> = security
        .cluster_verify_cn
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    let builder = if allowed_cns.is_empty() {
        base_builder.with_root_certificates(roots)
    } else {
        let webpki = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .map_err(|e| format!("build cluster TLS server cert verifier failed: {e}"))?;
        let verifier = Arc::new(ClusterCnServerCertVerifier {
            inner: webpki,
            allowed_cns: allowed_cns.iter().cloned().collect(),
            raw_cns: allowed_cns,
        });
        base_builder
            .dangerous()
            .with_custom_certificate_verifier(verifier)
    };
    let mut client_config =
        if !security.cluster_ssl_cert.is_empty() && !security.cluster_ssl_key.is_empty() {
            let cert_bytes = std::fs::read(&security.cluster_ssl_cert).map_err(|e| {
                format!(
                    "could not load cluster client cert {}: {e}",
                    security.cluster_ssl_cert
                )
            })?;
            let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_bytes)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    format!(
                        "could not parse cluster client cert {}: {e}",
                        security.cluster_ssl_cert
                    )
                })?;
            let key_bytes = std::fs::read(&security.cluster_ssl_key).map_err(|e| {
                format!(
                    "could not load cluster client key {}: {e}",
                    security.cluster_ssl_key
                )
            })?;
            let key = PrivateKeyDer::from_pem_slice(&key_bytes).map_err(|e| {
                format!(
                    "could not parse cluster client key {}: {e}",
                    security.cluster_ssl_key
                )
            })?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| format!("configure cluster TLS client auth cert failed: {e}"))?
        } else {
            builder.with_no_client_auth()
        };
    client_config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Some(Arc::new(client_config)))
}

/// Go's `net.JoinHostPort(host, port)`: wraps IPv6 literals (containing `:`) in `[...]`.
fn format_go_host_port(host: &str, port: u16) -> String {
    let trimmed = host.trim_matches(|c| c == '[' || c == ']');
    if trimmed.contains(':') {
        format!("[{trimmed}]:{port}")
    } else {
        format!("{trimmed}:{port}")
    }
}

/// Formats a bound listener address the way Go's `net.OpError` (`accept tcp <addr>: ...`)
/// reports it on shutdown: unspecified addresses (`0.0.0.0` / `::`) render as `[::]:<port>`
/// because Go opens a dual-stack listener; specific IPs keep their standard formatting.
fn format_go_accept_addr(addr: std::net::SocketAddr) -> String {
    if addr.ip().is_unspecified() {
        format!("[::]:{}", addr.port())
    } else {
        addr.to_string()
    }
}

/// Serve the status API on `listener` until `shutdown` completes, spawning connection tasks on
/// the current Tokio runtime (test helper; production callers use [`serve_on`]).
#[cfg(test)]
pub async fn serve(listener: TcpListener, info: StatusInfo, shutdown: impl Future<Output = ()>) {
    serve_on(listener, info, shutdown, tokio::runtime::Handle::current()).await;
}

/// Serve the status API on `listener` until `shutdown` completes, explicitly spawning every
/// accepted HTTP/gRPC connection task onto `ctrl_handle` (`#474 R-5`, `#542 Part 4`).
pub async fn serve_on(
    listener: TcpListener,
    info: StatusInfo,
    shutdown: impl Future<Output = ()>,
    ctrl_handle: tokio::runtime::Handle,
) {
    let accept_addr = match listener.local_addr() {
        Ok(addr) => {
            let listen_str = if info.listen_host.is_empty() {
                addr.to_string()
            } else {
                format_go_host_port(&info.listen_host, addr.port())
            };
            tidb_base::log_info!(
                "for status and metrics report",
                "listening on addr" => &listen_str,
            );
            Some(format_go_accept_addr(addr))
        }
        Err(e) => {
            let err_str = e.to_string();
            tidb_base::log_warn!("status server address unknown", "error" => err_str.as_str());
            None
        }
    };
    let tls_acceptor = info
        .cluster_tls
        .as_ref()
        .map(|cfg| TlsAcceptor::from(Arc::clone(cfg)));
    let info = Arc::new(info);
    let mut conns = JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        while conns.try_join_next().is_some() {}
        let (stream, peer) = tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok(a) => a,
                Err(e) => {
                    let err_str = e.to_string();
                    tidb_base::log_warn!("status server accept failed", "error" => err_str.as_str());
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                }
            },
        };
        let info = Arc::clone(&info);
        let tls_acceptor = tls_acceptor.clone();
        conns.spawn_on(
            async move {
                match tls_acceptor {
                    None => {
                        serve_http_connection(stream, info, peer).await;
                    }
                    Some(acceptor) if !info.plaintext_health_check => {
                        serve_tls_connection(stream, acceptor, info, peer).await;
                    }
                    Some(acceptor) => {
                        let mut first_byte = [0u8; 1];
                        match tokio::time::timeout(
                            PLAINTEXT_PROBE_TIMEOUT,
                            stream.peek(&mut first_byte),
                        )
                        .await
                        {
                            Ok(Ok(1)) if first_byte[0] == TLS_HANDSHAKE_RECORD_TYPE => {
                                serve_tls_connection(stream, acceptor, info, peer).await;
                            }
                            Ok(Ok(1)) => {
                                serve_plaintext_health_only(stream, &info).await;
                            }
                            Ok(Ok(_)) => {
                                // Peer closed before sending any byte (e.g. TCP L4 probe).
                            }
                            Ok(Err(e)) => {
                                let peer_str = peer.to_string();
                                let err_str = e.to_string();
                                tidb_base::log_debug!(
                                    "status connection peek failed",
                                    "peer" => peer_str.as_str(),
                                    "error" => err_str.as_str(),
                                );
                            }
                            Err(_) => {
                                let peer_str = peer.to_string();
                                tidb_base::log_debug!(
                                    "status connection peek timed out",
                                    "peer" => peer_str.as_str(),
                                );
                            }
                        }
                    }
                }
            },
            &ctrl_handle,
        );
    }
    conns.shutdown().await;
    // Emit the three Go status/RPC shutdown WARNs (pkg/server/http_status.go:535,540,545,
    // spec §4.2) when the status/gRPC server stops. Match Go's `net.OpError` format:
    // `accept tcp <addr>: use of closed network connection`.
    let accept_err = match accept_addr {
        Some(addr) => format!("accept tcp {addr}: use of closed network connection"),
        None => "use of closed network connection".to_owned(),
    };
    tidb_base::log_warn!("grpc server error", "error" => "mux: server closed");
    tidb_base::log_warn!("http server error", "error" => "http: Server closed");
    tidb_base::log_warn!("start status/rpc server error", "error" => &accept_err);
}

async fn serve_tls_connection(
    stream: TcpStream,
    acceptor: TlsAcceptor,
    info: Arc<StatusInfo>,
    peer: std::net::SocketAddr,
) {
    match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
        Ok(Ok(tls_stream)) => {
            serve_http_connection(tls_stream, info, peer).await;
        }
        Ok(Err(e)) => {
            let peer_str = peer.to_string();
            let err_str = e.to_string();
            tidb_base::log_debug!(
                "status tls handshake failed",
                "peer" => peer_str.as_str(),
                "error" => err_str.as_str(),
            );
        }
        Err(_) => {
            let peer_str = peer.to_string();
            tidb_base::log_debug!(
                "status tls handshake timed out",
                "peer" => peer_str.as_str(),
            );
        }
    }
}

async fn serve_http_connection<S>(stream: S, info: Arc<StatusInfo>, peer: std::net::SocketAddr)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let peer_ip = peer.ip().to_string();
    let service = service_fn(move |req| {
        let info = Arc::clone(&info);
        let peer_ip = peer_ip.clone();
        async move {
            let resp = if crate::rpc::is_grpc(&req) {
                crate::rpc::serve(
                    req,
                    info.session_mgr.as_deref(),
                    &info.log_file,
                    info.coprocessor.as_deref(),
                    &peer_ip,
                )
                .await
            } else {
                handle(req, &info).await
            };
            Ok::<_, Infallible>(resp)
        }
    });
    if let Err(e) = auto::Builder::new(TokioExecutor::new())
        .serve_connection(TokioIo::new(stream), service)
        .await
    {
        let peer_str = peer.to_string();
        let err_str = e.to_string();
        tidb_base::log_debug!(
            "status connection ended with an error",
            "peer" => peer_str.as_str(),
            "error" => err_str.as_str(),
        );
    }
}

/// Strict plaintext health-only handler used when cluster TLS is enabled together with
/// `status.plaintext-health-check = true` (`#594`, ruling `R43`).
///
/// Serves ONLY exact `GET /health` (`HTTP/1.0` or `HTTP/1.1`) with an empty body (`200 OK` when
/// healthy, `500 Internal Server Error` when refusing/shutting down). Every other method, path,
/// query string, or malformed request receives `400 Bad Request` and the connection is closed
/// immediately (`Connection: close`, single request per connection).
async fn serve_plaintext_health_only(mut stream: TcpStream, info: &StatusInfo) {
    const RESP_200: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const RESP_500: &[u8] =
        b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const RESP_400: &[u8] =
        b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

    let deadline = tokio::time::Instant::now() + PLAINTEXT_PROBE_TIMEOUT;
    let mut buf = Vec::with_capacity(256);
    let mut tmp = [0u8; 1024];
    let mut headers_complete = false;
    let mut malformed = false;

    while buf.len() < MAX_PLAINTEXT_HEADER_BYTES {
        let remaining = MAX_PLAINTEXT_HEADER_BYTES - buf.len();
        let to_read = remaining.min(tmp.len());
        let chunk = &mut tmp[..to_read];
        match tokio::time::timeout_at(deadline, stream.read(chunk)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                buf.extend_from_slice(&chunk[..n]);
                // Fast-fail clearly non-HTTP bytes (e.g. non-TLS binary probes) without waiting
                // for the full header timeout.
                if !buf[0].is_ascii_uppercase() {
                    malformed = true;
                    break;
                }
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    headers_complete = true;
                    break;
                }
            }
            Ok(Err(_)) | Err(_) => return,
        }
    }

    if buf.is_empty() {
        return;
    }

    let resp = if !malformed && headers_complete && is_valid_plaintext_health_request(&buf) {
        if info.is_healthy() {
            RESP_200
        } else {
            RESP_500
        }
    } else {
        RESP_400
    };

    let _ = tokio::time::timeout(PLAINTEXT_PROBE_TIMEOUT, async {
        stream.write_all(resp).await?;
        stream.flush().await?;
        stream.shutdown().await
    })
    .await;
}

/// Returns `true` iff `header_bytes` begins with an exact `GET /health HTTP/1.1` or
/// `GET /health HTTP/1.0` request line (rejecting query strings, extra path segments, other
/// methods, HTTP/2 prior knowledge, and malformed framing).
fn is_valid_plaintext_health_request(header_bytes: &[u8]) -> bool {
    let Some(crlf_pos) = header_bytes.windows(2).position(|w| w == b"\r\n") else {
        return false;
    };
    let request_line = &header_bytes[..crlf_pos];
    request_line == b"GET /health HTTP/1.1" || request_line == b"GET /health HTTP/1.0"
}

async fn handle(req: Request<Incoming>, info: &StatusInfo) -> Response<Body> {
    match (req.method(), req.uri().path()) {
        (&Method::GET, "/health") => {
            if info.is_healthy() {
                empty_response(StatusCode::OK)
            } else {
                empty_response(StatusCode::INTERNAL_SERVER_ERROR)
            }
        }
        (_, "/metrics") => response(
            StatusCode::OK,
            tidb_metrics::encode::CONTENT_TYPE,
            tidb_metrics::gather_text(),
        ),
        (_, "/status") => {
            if !info.is_healthy() {
                response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "application/json",
                    String::new(),
                )
            } else {
                response(StatusCode::OK, "application/json", status_json(info))
            }
        }
        (_, "/debug/route") => route_trace(req.uri().query()),
        (_, "/labels") => handle_labels(req, info).await,
        (&Method::GET, "/config") => match tidb_server::http_status::global_config_json() {
            Ok(body) => response(StatusCode::OK, "application/json", body),
            Err(err) => response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "text/plain; charset=utf-8",
                err.to_string(),
            ),
        },
        (&Method::GET, "/shadow/mismatches") if info.shadow_mismatches.is_some() => response(
            StatusCode::OK,
            "application/json",
            tidb_server::http_status::shadow_mismatches_json(
                info.shadow_mismatches.as_deref(),
                req.uri().query(),
            ),
        ),
        (&Method::POST, "/settings") => handle_settings(req).await,
        (&Method::GET, path) if path.starts_with("/optimize_trace/dump/") => {
            let raw_name = path
                .strip_prefix("/optimize_trace/dump/")
                .unwrap_or_default();
            match percent_decode_path_segment(raw_name) {
                Some(name) => handle_optimize_trace_dump(req, info, &name).await,
                None => response(
                    StatusCode::BAD_REQUEST,
                    "text/plain; charset=utf-8",
                    "invalid filename\n".to_owned(),
                ),
            }
        }
        _ => response(
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            "404 page not found\n".to_owned(),
        ),
    }
}

fn empty_response(status: StatusCode) -> Response<Body> {
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = status;
    resp
}

fn bytes_response(status: StatusCode, content_type: &'static str, body: Bytes) -> Response<Body> {
    let mut resp = Response::new(Body::full(body));
    *resp.status_mut() = status;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    resp
}

fn percent_decode_path_segment(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = (bytes[i + 1] as char).to_digit(16)?;
            let lo = (bytes[i + 2] as char).to_digit(16)?;
            out.push(((hi << 4) | lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn is_safe_dump_filename(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains("..")
        && !name.contains('\0')
}

fn query_param_non_empty(query: Option<&str>, key: &str) -> bool {
    let Some(q) = query else {
        return false;
    };
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == key
        {
            return !v.is_empty();
        }
    }
    false
}

async fn forward_optimize_trace_get(
    ip: &str,
    status_port: u32,
    name: &str,
    cluster_tls_client: Option<&Arc<rustls::ClientConfig>>,
) -> Result<Option<Bytes>, String> {
    let port = u16::try_from(status_port).map_err(|_| format!("invalid port {status_port}"))?;
    let remote_addr = format_go_host_port(ip, port);
    let path_and_query = format!("/optimize_trace/dump/{name}?forward=true");

    let work = async {
        let tcp = TcpStream::connect(&remote_addr)
            .await
            .map_err(|e| format!("connect {remote_addr}: {e}"))?;
        let req = Request::builder()
            .method(Method::GET)
            .uri(&path_and_query)
            .header(hyper::header::HOST, &remote_addr)
            .body(http_body_util::Empty::<Bytes>::new())
            .map_err(|e| format!("build request: {e}"))?;

        let resp = if let Some(tls_cfg) = cluster_tls_client {
            let trimmed = ip.trim_matches(|c| c == '[' || c == ']');
            let server_name = rustls::pki_types::ServerName::try_from(trimmed.to_owned())
                .map_err(|e| format!("invalid TLS server name {trimmed}: {e}"))?;
            let connector = tokio_rustls::TlsConnector::from(Arc::clone(tls_cfg));
            let tls_stream = connector
                .connect(server_name, tcp)
                .await
                .map_err(|e| format!("TLS handshake {remote_addr}: {e}"))?;
            let (mut sender, conn) =
                hyper::client::conn::http1::handshake(TokioIo::new(tls_stream))
                    .await
                    .map_err(|e| format!("http1 handshake {remote_addr}: {e}"))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender
                .send_request(req)
                .await
                .map_err(|e| format!("send request {remote_addr}: {e}"))?
        } else {
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
                .await
                .map_err(|e| format!("http1 handshake {remote_addr}: {e}"))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender
                .send_request(req)
                .await
                .map_err(|e| format!("send request {remote_addr}: {e}"))?
        };

        let status = resp.status();
        if status != StatusCode::OK {
            return Ok(None);
        }
        let collected = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| format!("read response body {remote_addr}: {e}"))?;
        Ok(Some(collected.to_bytes()))
    };

    match tokio::time::timeout(OPTIMIZE_TRACE_FORWARD_TIMEOUT, work).await {
        Ok(res) => res,
        Err(_) => Err(format!("forward request to {remote_addr} timed out")),
    }
}

/// `GET /optimize_trace/dump/{filename}` (`pkg/server/handler/optimizor/optimize_trace.go:45-59`,
/// `plan_replayer.go:87-193`, `D03.2` / `D14.2 O-4b`).
///
/// Serves the local optimizer trace zip when present; otherwise broadcasts to peer TiDB nodes in
/// `InfoSyncer::get_all_tidb_topology` when `forward` is absent/empty.
///
/// Go v8.5.8 parity (`go-bug-kept`): Go's `handleDownloadFile` (`plan_replayer.go:122-128,176-183`)
/// calls `w.Write(content)` before `w.Header().Set(...)`, so Go sends `Content-Type: application/zip`
/// (sniffed) and omits `Content-Disposition`. `tidb-rs` matches that wire behavior intentionally.
async fn handle_optimize_trace_dump(
    req: Request<Incoming>,
    info: &StatusInfo,
    name: &str,
) -> Response<Body> {
    if !is_safe_dump_filename(name) {
        return response(
            StatusCode::BAD_REQUEST,
            "text/plain; charset=utf-8",
            "invalid filename\n".to_owned(),
        );
    }

    let is_forwarded = query_param_non_empty(req.uri().query(), "forward");
    let dir = info
        .optimize_trace
        .dir_override
        .clone()
        .unwrap_or_else(tidb_domain::optimize_trace::get_optimizer_trace_dir_name);
    let file_path = dir.join(name);

    let read_path = file_path.clone();
    let local_read = tokio::task::spawn_blocking(move || std::fs::read(&read_path)).await;
    match local_read {
        Ok(Ok(content)) => {
            tidb_base::log_info!(
                "return dump file successfully",
                "filename" => name,
                "forwarded" => is_forwarded
            );
            return bytes_response(StatusCode::OK, "application/zip", Bytes::from(content));
        }
        Ok(Err(err)) if err.kind() == std::io::ErrorKind::NotFound => {}
        Ok(Err(err)) => {
            // Match Go `handler.WriteError` (`http.StatusBadRequest`).
            return response(
                StatusCode::BAD_REQUEST,
                "text/plain; charset=utf-8",
                err.to_string(),
            );
        }
        Err(join_err) => {
            return response(
                StatusCode::BAD_REQUEST,
                "text/plain; charset=utf-8",
                join_err.to_string(),
            );
        }
    }

    let Some(info_syncer) = info.optimize_trace.info_syncer.as_ref() else {
        tidb_base::log_info!(
            "failed to find dump file",
            "filename" => name,
            "forwarded" => is_forwarded
        );
        return empty_response(StatusCode::NOT_FOUND);
    };
    if is_forwarded {
        tidb_base::log_info!(
            "failed to find dump file",
            "filename" => name,
            "forwarded" => true
        );
        return empty_response(StatusCode::NOT_FOUND);
    }

    let topos = match info_syncer.get_all_tidb_topology().await {
        Ok(t) => t,
        Err(err) => {
            // Match Go `handler.WriteError` (`http.StatusBadRequest`).
            return response(
                StatusCode::BAD_REQUEST,
                "text/plain; charset=utf-8",
                err.to_string(),
            );
        }
    };

    for topo in topos {
        // Match Go `plan_replayer.go:150`: skip self by exact `(topo.ip, topo.status_port)`
        // comparison; `format_go_host_port` (`net.JoinHostPort`) is used only for the peer URL.
        if topo.ip == info.optimize_trace.advertise_address
            && topo.status_port == info.optimize_trace.status_port
        {
            continue;
        }
        let remote = u16::try_from(topo.status_port)
            .map(|p| format_go_host_port(&topo.ip, p))
            .unwrap_or_else(|_| format!("{}:{}", topo.ip, topo.status_port));
        match forward_optimize_trace_get(
            &topo.ip,
            topo.status_port,
            name,
            info.optimize_trace.cluster_tls_client.as_ref(),
        )
        .await
        {
            Ok(Some(content)) => {
                tidb_base::log_info!(
                    "return dump file successfully in remote server",
                    "filename" => name,
                    "remote-addr" => remote.as_str()
                );
                return bytes_response(StatusCode::OK, "application/zip", content);
            }
            Ok(None) => {
                tidb_base::log_info!(
                    "can't find file in remote server",
                    "filename" => name,
                    "remote-addr" => remote.as_str()
                );
            }
            Err(err) => {
                tidb_base::log_error!(
                    "forward request failed",
                    "remote-addr" => remote.as_str(),
                    "error" => err.as_str()
                );
            }
        }
    }

    tidb_base::log_info!(
        "can't find dump file in any remote server",
        "filename" => name
    );
    response(
        StatusCode::NOT_FOUND,
        "text/plain; charset=utf-8",
        format!("can't find dump file {name} in any remote server"),
    )
}

/// `POST /labels` (Go `pkg/server/http_status.go:249`, `tikv_handler.go:1988-2022`).
///
/// Merges the posted JSON `map[string]string` into global config labels while enforcing
/// `"role": "read-only"` (`D1`), calls `InfoSyncer::update_server_label` (or the wired
/// `label_updater`), and responds with pretty-printed JSON.
async fn handle_labels(req: Request<Incoming>, info: &StatusInfo) -> Response<Body> {
    if req.method() != Method::POST {
        return response(
            StatusCode::BAD_REQUEST,
            "text/plain; charset=utf-8",
            "This api only support POST method".to_owned(),
        );
    }

    const MAX_LABELS_BODY: usize = 64 * 1024;
    let mut raw = Vec::new();
    let mut body = req.into_body();
    while let Some(frame) = body.frame().await {
        match frame {
            Ok(f) => {
                if let Some(chunk) = f.data_ref() {
                    if raw.len().saturating_add(chunk.len()) > MAX_LABELS_BODY {
                        return response(
                            StatusCode::BAD_REQUEST,
                            "text/plain; charset=utf-8",
                            "labels body too large".to_owned(),
                        );
                    }
                    raw.extend_from_slice(chunk);
                }
            }
            Err(e) => {
                return response(
                    StatusCode::BAD_REQUEST,
                    "text/plain; charset=utf-8",
                    e.to_string(),
                );
            }
        }
    }

    let posted: BTreeMap<String, String> = match serde_json::from_slice(&raw) {
        Ok(m) => m,
        Err(e) => {
            return response(
                StatusCode::BAD_REQUEST,
                "text/plain; charset=utf-8",
                e.to_string(),
            );
        }
    };

    if !posted.is_empty() {
        let old_labels = tidb_base::config::get_global_config()
            .labels
            .clone()
            .unwrap_or_default();
        let mut merged = old_labels.clone();
        for (k, v) in posted {
            if k != tidb_domain::infosync::READ_ONLY_LABEL_KEY {
                merged.insert(k, v);
            }
        }
        tidb_domain::infosync::enforce_read_only_label(&mut merged);

        let update_res: Result<(), String> = if let Some(updater) = &info.label_updater {
            match tokio::time::timeout(Duration::from_secs(10), updater(merged.clone())).await {
                Ok(res) => res,
                Err(_) => Err("context deadline exceeded".to_owned()),
            }
        } else {
            match tokio::time::timeout(
                Duration::from_secs(10),
                tidb_domain::infosync::update_server_label(&merged),
            )
            .await
            {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(e.to_string()),
                Err(_) => Err("context deadline exceeded".to_owned()),
            }
        };
        if let Err(err_str) = update_res {
            // Match Go tikv_handler.go:2013: log the previous `cfg.Labels` before overwriting.
            let old_labels_json = serde_json::to_string(&old_labels).unwrap_or_default();
            tidb_base::log_error!(
                "update etcd labels failed",
                "labels" => old_labels_json.as_str(),
                "error" => err_str.as_str(),
            );
        }
        let labels_for_cfg = merged.clone();
        let has_zone = labels_for_cfg.get("zone").is_some_and(|v| !v.is_empty());
        tidb_base::config::update_global_config(|c| c.labels = Some(labels_for_cfg));
        tidb_sessionctx::variable::session_methods::set_enable_adaptive_replica_read(has_zone);
        let labels_json = serde_json::to_string(&merged).unwrap_or_default();
        tidb_base::log_info!("update server labels", "labels" => labels_json.as_str());
    }

    let mut current = tidb_base::config::get_global_config()
        .labels
        .clone()
        .unwrap_or_default();
    tidb_domain::infosync::enforce_read_only_label(&mut current);
    // Match Go `handler.WriteData` (`pkg/server/handler/util.go:85`): `json.MarshalIndent(data, "", " ")`.
    match format_labels_json_indent_1(&current) {
        Ok(js) => response(StatusCode::OK, "application/json", js),
        Err(e) => response(
            StatusCode::BAD_REQUEST,
            "text/plain; charset=utf-8",
            e.to_string(),
        ),
    }
}

/// Formats a `BTreeMap<String, String>` with 1-space indentation and Go HTML escaping
/// (`<`, `>`, `&`, U+2028, U+2029), matching Go's `json.MarshalIndent(data, "", " ")`
/// (`pkg/server/handler/util.go:85`).
fn format_labels_json_indent_1(
    labels: &BTreeMap<String, String>,
) -> Result<String, serde_json::Error> {
    fn encode_go_json_str(s: &str) -> Result<String, serde_json::Error> {
        Ok(serde_json::to_string(s)?
            .replace('<', r"\u003c")
            .replace('>', r"\u003e")
            .replace('&', r"\u0026")
            .replace('\u{2028}', r"\u2028")
            .replace('\u{2029}', r"\u2029"))
    }
    if labels.is_empty() {
        return Ok("{}".to_owned());
    }
    let mut out = String::from("{\n");
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            out.push_str(",\n");
        }
        out.push(' ');
        out.push_str(&encode_go_json_str(k)?);
        out.push_str(": ");
        out.push_str(&encode_go_json_str(v)?);
    }
    out.push_str("\n}");
    Ok(out)
}

/// `POST /settings` with form fields `log_level=<lv>` and/or `tidb_general_log=<0|1|off|on>`
/// (Go `pkg/server/handler/tikvhandler/tikv_handler.go:418-437`).
async fn handle_settings(req: Request<Incoming>) -> Response<Body> {
    const MAX_SETTINGS_BODY: usize = 64 * 1024;
    let mut raw = Vec::new();
    let mut body = req.into_body();
    while let Some(frame) = body.frame().await {
        match frame {
            Ok(f) => {
                if let Some(chunk) = f.data_ref() {
                    if raw.len().saturating_add(chunk.len()) > MAX_SETTINGS_BODY {
                        return response(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "text/plain; charset=utf-8",
                            "settings body too large\n".to_owned(),
                        );
                    }
                    raw.extend_from_slice(chunk);
                }
            }
            Err(e) => {
                return response(
                    StatusCode::BAD_REQUEST,
                    "text/plain; charset=utf-8",
                    format!("read body failed: {e}\n"),
                );
            }
        }
    }
    let form = String::from_utf8_lossy(&raw);
    let mut handled = false;
    for pair in form.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        let key = percent_decode_form(k);
        let val = percent_decode_form(v);
        match key.as_str() {
            "log_level" => {
                if val.is_empty() {
                    return response(
                        StatusCode::BAD_REQUEST,
                        "text/plain; charset=utf-8",
                        "empty log_level value\n".to_owned(),
                    );
                }
                if let Err(e) = tidb_log::set_level(&val) {
                    return response(
                        StatusCode::BAD_REQUEST,
                        "text/plain; charset=utf-8",
                        format!("{e}\n"),
                    );
                }
                // Keep global config in sync so later `SET GLOBAL tidb_log_file_max_days`
                // (`replace_logger`) does not revert the dynamic log level.
                tidb_base::config::update_global_config(|c| c.log.level = val.clone());
                handled = true;
            }
            "tidb_general_log" => {
                // Match Go tikv_handler.go:428-436: strictly "0" or "1", else "illegal argument".
                let on = match val.as_str() {
                    "1" => true,
                    "0" => false,
                    _ => {
                        return response(
                            StatusCode::BAD_REQUEST,
                            "text/plain; charset=utf-8",
                            "illegal argument\n".to_owned(),
                        );
                    }
                };
                tidb_sessionctx::variable::tidb_vars::ProcessGeneralLog
                    .store(on, std::sync::atomic::Ordering::SeqCst);
                handled = true;
            }
            _ => {}
        }
    }
    if handled {
        response(
            StatusCode::OK,
            "text/plain; charset=utf-8",
            "success\n".to_owned(),
        )
    } else {
        response(
            StatusCode::BAD_REQUEST,
            "text/plain; charset=utf-8",
            "missing log_level or tidb_general_log parameter\n".to_owned(),
        )
    }
}

fn percent_decode_form(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((h << 4) | l);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// `GET /debug/route?conn=<id>`: the route trace of a connection
/// (`poc_session::router::trace`), as `<seq>\t<engine>\t<reason>\n`; 404 while the trace is
/// off (`--route-trace`).
fn route_trace(query: Option<&str>) -> Response<Body> {
    use poc_session::router::trace;
    const TEXT: &str = "text/plain; charset=utf-8";
    if !trace::enabled() {
        return response(
            StatusCode::NOT_FOUND,
            TEXT,
            "route trace off (start with --route-trace)\n".to_owned(),
        );
    }
    let conn = query
        .into_iter()
        .flat_map(|q| q.split('&'))
        .find_map(|kv| kv.strip_prefix("conn="))
        .and_then(|v| v.parse::<u64>().ok());
    match conn {
        Some(c) => {
            let l = trace::get(c);
            response(
                StatusCode::OK,
                TEXT,
                format!("{}\t{}\t{}\n", l.seq, l.engine, l.reason),
            )
        }
        None => response(
            StatusCode::BAD_REQUEST,
            TEXT,
            "want ?conn=<connection id>\n".to_owned(),
        ),
    }
}

fn response(status: StatusCode, content_type: &'static str, body: String) -> Response<Body> {
    let mut resp = Response::new(Body::full(Bytes::from(body)));
    *resp.status_mut() = status;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    resp
}

/// A response body: either a static single-frame payload with optional trailers, or a bounded
/// streaming gRPC response backed by a channel (dropping the body closes the receiver and cancels
/// the producer).
// glue: Go's net/http and grpc-go write bodies and trailers directly.
#[derive(Debug)]
pub(crate) enum Body {
    Static {
        data: Option<Bytes>,
        trailers: Option<HeaderMap>,
    },
    Stream {
        rx: tokio::sync::mpsc::Receiver<Result<Bytes, HeaderMap>>,
        trailers_sent: bool,
    },
}

impl Default for Body {
    fn default() -> Self {
        Self::Static {
            data: None,
            trailers: None,
        }
    }
}

impl Body {
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    pub(crate) fn full(data: Bytes) -> Self {
        Self::Static {
            data: Some(data).filter(|d| !d.is_empty()),
            trailers: None,
        }
    }

    pub(crate) fn with_trailers(data: Bytes, trailers: HeaderMap) -> Self {
        Self::Static {
            data: Some(data).filter(|d| !d.is_empty()),
            trailers: Some(trailers),
        }
    }

    /// Streams gRPC data frames from `rx`; emits `grpc-status: 0` trailers when `rx` closes
    /// cleanly, or the custom error trailers on `Err(HeaderMap)`.
    pub(crate) fn stream(rx: tokio::sync::mpsc::Receiver<Result<Bytes, HeaderMap>>) -> Self {
        Self::Stream {
            rx,
            trailers_sent: false,
        }
    }
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        match self.get_mut() {
            Body::Static { data, trailers } => {
                let frame = match data.take() {
                    Some(d) => Some(Frame::data(d)),
                    None => trailers.take().map(Frame::trailers),
                };
                Poll::Ready(frame.map(Ok))
            }
            Body::Stream { rx, trailers_sent } => {
                if *trailers_sent {
                    return Poll::Ready(None);
                }
                match rx.poll_recv(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Some(Ok(data))) => Poll::Ready(Some(Ok(Frame::data(data)))),
                    Poll::Ready(Some(Err(err_trailers))) => {
                        *trailers_sent = true;
                        Poll::Ready(Some(Ok(Frame::trailers(err_trailers))))
                    }
                    Poll::Ready(None) => {
                        *trailers_sent = true;
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        Poll::Ready(Some(Ok(Frame::trailers(trailers))))
                    }
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Body::Static { data, trailers } => data.is_none() && trailers.is_none(),
            Body::Stream { trailers_sent, .. } => *trailers_sent,
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Body::Static { data, trailers } => {
                let len = data.as_ref().map_or(0, |d| d.len() as u64);
                if trailers.is_some() {
                    // No content-length on a gRPC message stream.
                    let mut hint = SizeHint::new();
                    hint.set_lower(len);
                    hint
                } else {
                    SizeHint::with_exact(len)
                }
            }
            Body::Stream { .. } => SizeHint::new(),
        }
    }
}

/// Go's `/status` body, in the field order of Go's `status` struct.
fn status_json(info: &StatusInfo) -> String {
    let string = |s: &str| serde_json::Value::from(s).to_string();
    format!(
        r#"{{"connections":{},"version":{},"git_hash":{}}}"#,
        tidb_metrics::connections().max(0),
        string(&info.version),
        string(&info.git_hash)
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    async fn get(addr: std::net::SocketAddr, path: &str) -> String {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(
            format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        out
    }

    /// Serializes tests that invoke `serve` so `status_shutdown_warns_include_bound_addr`'s
    /// process-global `MemorySink` never observes log lines from sibling status-server tests.
    pub(crate) static STATUS_SERVER_LOCK: tokio::sync::Mutex<()> =
        tokio::sync::Mutex::const_new(());

    struct TestServer {
        addr: std::net::SocketAddr,
        stop: tokio::sync::oneshot::Sender<()>,
        handle: tokio::task::JoinHandle<()>,
        _guard: tokio::sync::MutexGuard<'static, ()>,
    }

    impl TestServer {
        async fn shutdown(self) {
            let _ = self.stop.send(());
            let _ = self.handle.await;
        }
    }

    async fn start_with_options(
        session_mgr: Option<Arc<tidb_server::session_mgr::ServerSessionManager>>,
        upgrade_guard: Option<Arc<tidb_domain::UpgradeGuard>>,
    ) -> TestServer {
        let guard = STATUS_SERVER_LOCK.lock().await;
        tidb_metrics::init(&tidb_metrics::ServerFacts {
            version: "v8.5.8-tidb-rs-test".to_owned(),
            git_hash: "abc".to_owned(),
            maxprocs: 4,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let info = StatusInfo {
            version: "8.0.11-TiDB-v8.5.8-tidb-rs".to_owned(),
            git_hash: "abc".to_owned(),
            listen_host: "127.0.0.1".to_owned(),
            session_mgr,
            label_updater: None,
            upgrade_guard,
            health: Arc::new(AtomicBool::new(true)),
            cluster_tls: None,
            plaintext_health_check: false,
            shadow_mismatches: None,
            log_file: String::new(),
            coprocessor: None,
            optimize_trace: OptimizeTraceStatusConfig::default(),
        };
        let handle = tokio::spawn(serve(listener, info, async move {
            let _ = rx.await;
        }));
        TestServer {
            addr,
            stop: tx,
            handle,
            _guard: guard,
        }
    }

    async fn start_with_mgr(
        session_mgr: Option<Arc<tidb_server::session_mgr::ServerSessionManager>>,
    ) -> TestServer {
        start_with_options(session_mgr, None).await
    }

    async fn start() -> TestServer {
        start_with_mgr(None).await
    }

    #[tokio::test]
    async fn serves_metrics_status_and_404() {
        let srv = start().await;
        let addr = srv.addr;
        // Series of labelled families exist once something was recorded (as in Go).
        let d = std::time::Duration::from_millis(1);
        tidb_metrics::statement(tidb_metrics::StmtType::Select);
        tidb_metrics::distsql_query(d, true);
        tidb_metrics::command_finished(0x03, tidb_metrics::StmtType::Select, d, Some("unknown"));
        tidb_metrics::observe_query_rpc_count("general", "", 1.0);
        tidb_metrics::observe_query_processed_keys("general", "", 1.0);
        let metrics = get(addr, "/metrics").await;
        assert!(metrics.starts_with("HTTP/1.1 200 OK"), "{metrics}");
        assert!(metrics.contains("text/plain; version=0.0.4"), "{metrics}");
        let body = metrics.split("\r\n\r\n").nth(1).unwrap();
        let problems = tidb_metrics::golden::check(body, tidb_metrics::golden::TIDB);
        assert!(problems.is_empty(), "{problems:#?}");

        let status = get(addr, "/status").await;
        assert!(status.starts_with("HTTP/1.1 200 OK"), "{status}");
        assert!(
            status.ends_with(
                r#"{"connections":0,"version":"8.0.11-TiDB-v8.5.8-tidb-rs","git_hash":"abc"}"#
            ),
            "{status}"
        );

        let config_resp = get(addr, "/config").await;
        assert!(
            config_resp.starts_with("HTTP/1.1 200 OK"),
            "/config: {config_resp}"
        );
        assert!(
            config_resp.contains("application/json"),
            "/config: {config_resp}"
        );
        let config_body = config_resp.split("\r\n\r\n").nth(1).unwrap();
        let config_json: serde_json::Value =
            serde_json::from_str(config_body).expect("valid /config JSON");
        assert!(
            config_json["security"]["session-token-signing-cert"].is_string(),
            "/config security.session-token-signing-cert missing: {config_body}"
        );

        let shadow_resp = get(addr, "/shadow/mismatches?limit=10").await;
        assert!(
            shadow_resp.starts_with("HTTP/1.1 404 Not Found"),
            "/shadow/mismatches must 404 when --shadow-exec-enabled=false: {shadow_resp}"
        );

        for path in ["/", "/info", "/metrics/x"] {
            let resp = get(addr, path).await;
            assert!(resp.starts_with("HTTP/1.1 404 Not Found"), "{path}: {resp}");
            assert!(resp.ends_with("404 page not found\n"), "{path}: {resp}");
        }
        srv.shutdown().await;
    }

    /// An HTTP/2 (prior knowledge) client, as Go TiDB's gRPC clients connect to a status port.
    async fn h2(
        addr: std::net::SocketAddr,
    ) -> hyper::client::conn::http2::SendRequest<http_body_util::Full<Bytes>> {
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (send, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .unwrap();
        tokio::spawn(conn);
        send
    }

    /// One gRPC call: the response headers, the response messages, the trailers.
    async fn grpc_call(
        addr: std::net::SocketAddr,
        path: &str,
        msg: &[u8],
    ) -> (hyper::HeaderMap, Vec<Vec<u8>>, Option<hyper::HeaderMap>) {
        grpc_call_encoded(addr, path, msg, None).await
    }

    /// `grpc_call` with the message compressed in `encoding` (`grpc-encoding`).
    async fn grpc_call_encoded(
        addr: std::net::SocketAddr,
        path: &str,
        msg: &[u8],
        encoding: Option<&str>,
    ) -> (hyper::HeaderMap, Vec<Vec<u8>>, Option<hyper::HeaderMap>) {
        use http_body_util::BodyExt;
        let gzipped;
        let (flag, msg) = match encoding {
            Some("gzip") => {
                gzipped = crate::rpc::testdata::gzip(msg);
                (1u8, &gzipped[..])
            }
            Some(_) => (1u8, msg),
            None => (0u8, msg),
        };
        let mut framed = vec![flag];
        framed.extend_from_slice(&u32::try_from(msg.len()).unwrap().to_be_bytes());
        framed.extend_from_slice(msg);
        let mut req = Request::post(format!("http://{addr}{path}"))
            .version(hyper::Version::HTTP_2)
            .header(CONTENT_TYPE, "application/grpc")
            .header("te", "trailers");
        if let Some(encoding) = encoding {
            req = req.header("grpc-encoding", encoding);
        }
        let req = req
            .body(http_body_util::Full::new(Bytes::from(framed)))
            .unwrap();
        let resp = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            h2(addr).await.send_request(req),
        )
        .await
        .expect("server answers gRPC promptly")
        .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let headers = resp.headers().clone();
        let collected = resp.into_body().collect().await.unwrap();
        let trailers = collected.trailers().cloned();
        let mut body = collected.to_bytes();
        let mut messages = Vec::new();
        while !body.is_empty() {
            assert_eq!(body[0], 0, "uncompressed");
            let len = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
            messages.push(body[5..5 + len].to_vec());
            body = body.slice(5 + len..);
        }
        (headers, messages, trailers)
    }

    /// gRPC requests on the status port reach `rpc`: Go TiDB's ANALYZE broadcast and memory-table
    /// scans get an answer, unknown methods get `Unimplemented` (issue #161).
    #[tokio::test]
    async fn grpc_requests_are_routed_to_rpc() {
        use crate::rpc::testdata::*;
        use prost::Message as _;
        let srv = start().await;
        let addr = srv.addr;

        let req = crate::rpc::CopRequest {
            context: Some(crate::rpc::CopContext::default()),
            tp: 103,
            data: dag(
                vec![broadcast("FLUSH STATS_DELTA `a`.`t` CLUSTER")],
                EncodeType::TypeDefault,
                false,
            ),
        };
        let (headers, messages, trailers) =
            grpc_call(addr, crate::rpc::COPROCESSOR, &req.encode_to_vec()).await;
        assert_eq!(headers[CONTENT_TYPE], "application/grpc");
        assert_eq!(trailers.unwrap()["grpc-status"], "0");
        assert_eq!(messages.len(), 1);
        let resp = crate::rpc::CopResponse::decode(&messages[0][..]).unwrap();
        assert_eq!(resp.other_error, "");
        assert!(select_response(&resp.data).get_chunks().is_empty());

        let req = crate::rpc::CopRequest {
            context: Some(crate::rpc::CopContext::default()),
            tp: 103,
            data: dag(vec![table_scan(1)], EncodeType::TypeChunk, false),
        };
        let (_, messages, trailers) =
            grpc_call(addr, crate::rpc::COPROCESSOR, &req.encode_to_vec()).await;
        assert_eq!(trailers.unwrap()["grpc-status"], "0");
        let resp = crate::rpc::CopResponse::decode(&messages[0][..]).unwrap();
        assert_eq!(resp.other_error, "");
        assert_eq!(
            select_response(&resp.data).get_encode_type(),
            EncodeType::TypeChunk
        );

        // server_info: live HardwareInfo items; search_log: empty log_file returns Unknown (2).
        let (_, messages, trailers) = grpc_call(addr, crate::rpc::SERVER_INFO, &[8, 1]).await;
        assert_eq!(trailers.unwrap()["grpc-status"], "0");
        assert_eq!(messages.len(), 1);
        let si_resp = crate::rpc::ServerInfoResponse::decode(&messages[0][..]).unwrap();
        assert!(si_resp.items.iter().any(|i| i.tp == "cpu"));
        assert!(si_resp.items.iter().any(|i| i.tp == "memory"));
        let (headers, messages, trailers) =
            grpc_call(addr, crate::rpc::SEARCH_LOG, &[8, 1, 16, 2]).await;
        assert_eq!(headers["grpc-status"], "2");
        assert!(
            headers["grpc-message"]
                .to_str()
                .unwrap()
                .contains("empty log file")
        );
        assert!(messages.is_empty() && trailers.is_none());

        // Trailers-only answers: the status is in the headers.
        for (path, code, message) in [
            (
                "/tikvpb.Tikv/KvGet",
                "12",
                "unknown method KvGet for service tikvpb.Tikv",
            ),
            (
                "/tikvpb.Tikv/CoprocessorStream",
                "12",
                "unknown method CoprocessorStream for service tikvpb.Tikv",
            ),
            (
                "/grpc.health.v1.Health/Check",
                "12",
                "unknown service grpc.health.v1.Health",
            ),
        ] {
            let (headers, messages, trailers) = grpc_call(addr, path, &[]).await;
            assert_eq!(headers["grpc-status"], code, "{path}");
            assert_eq!(headers["grpc-message"], message, "{path}");
            assert!(messages.is_empty() && trailers.is_none(), "{path}");
        }
        let (headers, _, _) = grpc_call(addr, crate::rpc::COPROCESSOR, &[0xff]).await;
        assert_eq!(headers["grpc-status"], "13");
        srv.shutdown().await;
    }

    #[tokio::test]
    async fn grpc_diagnostics_search_log_reads_configured_file() {
        use std::io::Write as _;

        use prost::Message as _;
        let _guard = STATUS_SERVER_LOCK.lock().await;
        let dir = std::env::temp_dir().join(format!("tidb-rs-status-diag-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log_path = dir.join("tidb.log");
        {
            let mut f = std::fs::File::create(&log_path).unwrap();
            writeln!(
                f,
                "[2026/01/01 00:01:00.000 +00:00] [INFO] [main.rs:1] [\"hello from status port\"]"
            )
            .unwrap();
            writeln!(
                f,
                "[2026/01/01 00:02:00.000 +00:00] [WARN] [main.rs:2] [\"skip me\"]"
            )
            .unwrap();
            for i in 0..1030 {
                writeln!(
                    f,
                    "[2026/01/01 00:02:10.{:03} +00:00] [ERROR] [stream.rs:1] [\"batch-msg-{i}\"]",
                    i % 1000
                )
                .unwrap();
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let info = StatusInfo {
            version: "8.0.11-TiDB-v8.5.8-tidb-rs".to_owned(),
            git_hash: "abc".to_owned(),
            listen_host: "127.0.0.1".to_owned(),
            session_mgr: None,
            label_updater: None,
            upgrade_guard: None,
            health: Arc::new(AtomicBool::new(true)),
            cluster_tls: None,
            plaintext_health_check: false,
            shadow_mismatches: None,
            log_file: log_path.to_string_lossy().into_owned(),
            coprocessor: None,
            optimize_trace: OptimizeTraceStatusConfig::default(),
        };
        let handle = tokio::spawn(serve(listener, info, async move {
            let _ = rx.await;
        }));

        let t0 =
            tidb_server::diagnostics::parse_timestamp("2026/01/01 00:00:00.000 +00:00").unwrap();
        let t1 =
            tidb_server::diagnostics::parse_timestamp("2026/01/01 00:03:00.000 +00:00").unwrap();
        let req = crate::rpc::SearchLogRequest {
            start_time: t0,
            end_time: t1,
            levels: vec![tidb_server::diagnostics::LOG_LEVEL_INFO],
            patterns: vec!["status port".to_owned()],
            target: 0,
        };
        let (_, messages, trailers) =
            grpc_call(addr, crate::rpc::SEARCH_LOG, &req.encode_to_vec()).await;
        assert_eq!(trailers.unwrap()["grpc-status"], "0");
        assert_eq!(messages.len(), 1);
        let resp = crate::rpc::SearchLogResponse::decode(&messages[0][..]).unwrap();
        assert_eq!(resp.messages.len(), 1);
        assert_eq!(
            resp.messages[0].level,
            tidb_server::diagnostics::LOG_LEVEL_INFO
        );
        assert!(resp.messages[0].message.contains("hello from status port"));

        // Multi-frame streaming over HTTP/2: 1030 ERROR messages stream as 2 frames (1024 + 6).
        let multi_req = crate::rpc::SearchLogRequest {
            start_time: t0,
            end_time: t1,
            levels: vec![tidb_server::diagnostics::LOG_LEVEL_ERROR],
            patterns: Vec::new(),
            target: 0,
        };
        let (_, multi_msgs, multi_trailers) =
            grpc_call(addr, crate::rpc::SEARCH_LOG, &multi_req.encode_to_vec()).await;
        assert_eq!(multi_trailers.unwrap()["grpc-status"], "0");
        assert_eq!(multi_msgs.len(), 2);
        let f0 = crate::rpc::SearchLogResponse::decode(&multi_msgs[0][..]).unwrap();
        let f1 = crate::rpc::SearchLogResponse::decode(&multi_msgs[1][..]).unwrap();
        assert_eq!(
            f0.messages.len(),
            tidb_server::diagnostics::SEARCH_LOG_BATCH_SIZE
        );
        assert_eq!(f1.messages.len(), 6);

        let _ = tx.send(());
        handle.await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn grpc_type_kill_reaches_session_manager() {
        use prost::Message as _;
        let mgr = tidb_server::session_mgr::ServerSessionManager::new_with_server_id(3, true);
        let c1 = mgr.register_new_conn();
        let srv = start_with_mgr(Some(Arc::clone(&mgr))).await;

        let mut kill_exec = tipb::Executor::default();
        kill_exec.set_tp(tipb::ExecType::TypeKill);
        kill_exec.mut_kill().set_conn_id(c1.conn_id);
        kill_exec.mut_kill().set_query(true);
        let req = crate::rpc::CopRequest {
            context: Some(crate::rpc::CopContext::default()),
            tp: 103,
            data: crate::rpc::testdata::dag(
                vec![kill_exec],
                crate::rpc::testdata::EncodeType::TypeDefault,
                false,
            ),
        };
        let (_, messages, trailers) =
            grpc_call(srv.addr, crate::rpc::COPROCESSOR, &req.encode_to_vec()).await;
        assert_eq!(trailers.unwrap()["grpc-status"], "0");
        let resp = crate::rpc::CopResponse::decode(&messages[0][..]).unwrap();
        assert_eq!(resp.other_error, "");
        assert!(c1.kill_cancel.is_killed());
        assert!(!c1.is_wait_shutdown());
        srv.shutdown().await;
    }

    /// Go TiDB with `tikv-client.grpc-compression-type = "gzip"` compresses its requests to
    /// status ports too: they are answered, not refused (which client-go would retry for 40 s).
    #[tokio::test]
    async fn gzip_grpc_requests_are_answered() {
        use crate::rpc::testdata::*;
        use prost::Message as _;
        let srv = start().await;
        let addr = srv.addr;
        let req = crate::rpc::CopRequest {
            context: Some(crate::rpc::CopContext::default()),
            tp: 103,
            data: dag(
                vec![broadcast("FLUSH STATS_DELTA `a`.`t` CLUSTER")],
                EncodeType::TypeDefault,
                false,
            ),
        };
        let (_, messages, trailers) = grpc_call_encoded(
            addr,
            crate::rpc::COPROCESSOR,
            &req.encode_to_vec(),
            Some("gzip"),
        )
        .await;
        assert_eq!(trailers.unwrap()["grpc-status"], "0");
        let resp = crate::rpc::CopResponse::decode(&messages[0][..]).unwrap();
        assert_eq!(resp.other_error, "");

        let (headers, messages, _) =
            grpc_call_encoded(addr, crate::rpc::SERVER_INFO, &[8, 1], Some("snappy")).await;
        assert_eq!(headers["grpc-status"], "12");
        assert_eq!(
            headers["grpc-message"],
            "grpc: Decompressor is not installed for grpc-encoding \"snappy\""
        );
        assert!(messages.is_empty());
        srv.shutdown().await;
    }

    /// HTTP/2 without a gRPC content type is still the status API.
    #[tokio::test]
    async fn http2_without_grpc_is_the_status_api() {
        use http_body_util::BodyExt;
        let srv = start().await;
        let addr = srv.addr;
        for (path, status) in [
            ("/status", StatusCode::OK),
            ("/tikvpb.Tikv/Coprocessor", StatusCode::NOT_FOUND),
        ] {
            let req = Request::get(format!("http://{addr}{path}"))
                .version(hyper::Version::HTTP_2)
                .body(http_body_util::Full::new(Bytes::new()))
                .unwrap();
            let resp = h2(addr).await.send_request(req).await.unwrap();
            assert_eq!(resp.status(), status, "{path}");
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            if status == StatusCode::OK {
                assert!(body.starts_with(b"{\"connections\""), "{body:?}");
            } else {
                assert_eq!(&body[..], b"404 page not found\n");
            }
        }
        srv.shutdown().await;
    }

    fn normalize_status_caller_line(line: &str) -> String {
        if let Some(start) = line.find("[status.rs:")
            && let Some(rel_end) = line[start..].find(']')
        {
            let digits = &line[start + "[status.rs:".len()..start + rel_end];
            if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
                return format!(
                    "{}[status.rs:<line>]{}",
                    &line[..start],
                    &line[start + rel_end + 1..]
                );
            }
        }
        line.to_owned()
    }

    #[tokio::test]
    async fn status_shutdown_warns_include_bound_addr() {
        let _guard = STATUS_SERVER_LOCK.lock().await;
        let sink = tidb_log::MemorySink::new();
        let cfg = tidb_base::config::LogConfig {
            level: "info".to_owned(),
            format: "text".to_owned(),
            disable_timestamp: true,
            disable_error_verbose: true,
            ..tidb_base::config::LogConfig::default()
        };
        tidb_log::init_logger_with_sinks(&cfg, "", sink.clone(), None).unwrap();

        assert_eq!(format_go_host_port("0.0.0.0", 10080), "0.0.0.0:10080");
        assert_eq!(format_go_host_port("::", 10080), "[::]:10080");
        assert_eq!(format_go_host_port("::1", 10080), "[::1]:10080");
        assert_eq!(format_go_host_port("[::1]", 10080), "[::1]:10080");

        for (bind_host, expect_unspecified) in [("127.0.0.1", false), ("0.0.0.0", true)] {
            let listener = TcpListener::bind((bind_host, 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let port = addr.port();
            let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
            let info = StatusInfo {
                version: "8.5.8-TiDB-v8.5.8".into(),
                git_hash: "test".into(),
                listen_host: bind_host.to_owned(),
                session_mgr: None,
                label_updater: None,
                upgrade_guard: None,
                health: Arc::new(AtomicBool::new(true)),
                cluster_tls: None,
                plaintext_health_check: false,
                shadow_mismatches: None,
                log_file: String::new(),
                coprocessor: None,
                optimize_trace: OptimizeTraceStatusConfig::default(),
            };
            let handle = tokio::spawn(async move {
                serve(listener, info, async move {
                    let _ = stop_rx.await;
                })
                .await;
            });
            let _ = stop_tx.send(());
            handle.await.unwrap();

            let captured = String::from_utf8(sink.take()).unwrap();
            // `tidb_log::init_logger_with_sinks` installs a process-global sink, so sibling
            // `poc-server` binary tests running in parallel can emit unrelated lines here.
            let lines: Vec<String> = captured
                .lines()
                .map(normalize_status_caller_line)
                .filter(|line| line.contains("[status.rs:<line>]"))
                .collect();
            let (want_listen_field, want_accept_addr) = if expect_unspecified {
                (
                    format!(r#"["listening on addr"=0.0.0.0:{port}]"#),
                    format!("[::]:{port}"),
                )
            } else {
                (
                    format!(r#"["listening on addr"=127.0.0.1:{port}]"#),
                    format!("127.0.0.1:{port}"),
                )
            };
            assert_eq!(
                lines,
                vec![
                    format!(
                        r#"[INFO] [status.rs:<line>] ["for status and metrics report"] {want_listen_field}"#
                    ),
                    r#"[WARN] [status.rs:<line>] ["grpc server error"] [error="mux: server closed"]"#
                        .to_owned(),
                    r#"[WARN] [status.rs:<line>] ["http server error"] [error="http: Server closed"]"#
                        .to_owned(),
                    format!(
                        r#"[WARN] [status.rs:<line>] ["start status/rpc server error"] [error="accept tcp {want_accept_addr}: use of closed network connection"]"#
                    ),
                ],
                "bind_host={bind_host}"
            );
        }
    }

    #[test]
    fn status_server_and_watchdogs_run_on_control_runtime_under_blocked_exec_pool() {
        use std::sync::Barrier;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        use tidb_runtime::{ControlRuntime, Runtime, RuntimeConfig, Topology};
        use tidb_sessionctx::session_mgr::SessionManager;

        let data_rt = Runtime::new(RuntimeConfig {
            topology: Topology::NoSteal,
            worker_threads: 2,
            thread_name: "tidb-rs-worker".to_owned(),
            ..RuntimeConfig::default()
        })
        .unwrap();
        let ctrl_rt = ControlRuntime::new().unwrap();
        let ctrl_handle = ctrl_rt.handle();

        // Start status::serve_on and both 100ms watchdogs on ControlRuntime.
        let (addr, stop_status, status_done, stop_wd, wd_threads, eq_done, sml_done, _guard) =
            ctrl_rt.block_on(async {
                let guard = STATUS_SERVER_LOCK.lock().await;
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let mgr = tidb_server::session_mgr::ServerSessionManager::new_standalone();
                let info = StatusInfo {
                    version: "8.0.11-TiDB-v8.5.8-tidb-rs".to_owned(),
                    git_hash: "ctrl-test".to_owned(),
                    listen_host: "127.0.0.1".to_owned(),
                    session_mgr: Some(Arc::clone(&mgr)),
                    label_updater: None,
                    upgrade_guard: None,
                    health: Arc::new(AtomicBool::new(true)),
                    cluster_tls: None,
                    plaintext_health_check: false,
                    shadow_mismatches: None,
                    log_file: String::new(),
                    coprocessor: None,
                    optimize_trace: OptimizeTraceStatusConfig::default(),
                };
                let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
                let status_ctrl = ctrl_handle.clone();
                let status_done = ctrl_handle.spawn(async move {
                    let serve_thread = std::thread::current().name().unwrap_or("").to_owned();
                    serve_on(
                        listener,
                        info,
                        async move {
                            let _ = stop_rx.await;
                        },
                        status_ctrl,
                    )
                    .await;
                    serve_thread
                });

                let (stop_wd_tx, stop_wd_rx) = tokio::sync::watch::channel(false);
                let eq = tidb_session::expensive_query::ExpensiveQueryHandle::new();
                eq.set_session_manager(Arc::clone(&mgr) as Arc<dyn SessionManager>);
                let sml = tidb_session::server_memory_limit::ServerMemoryLimitHandle::new();
                sml.set_session_manager(Arc::clone(&mgr) as Arc<dyn SessionManager>);

                let eq_rx = stop_wd_rx.clone();
                let eq_done = ctrl_handle.spawn(async move {
                    let name = std::thread::current().name().unwrap_or("").to_owned();
                    eq.run(eq_rx).await;
                    name
                });
                let sml_done = ctrl_handle.spawn(async move {
                    let name = std::thread::current().name().unwrap_or("").to_owned();
                    sml.run(stop_wd_rx).await;
                    name
                });
                let wd_threads = ctrl_handle
                    .spawn(async { std::thread::current().name().unwrap_or("").to_owned() })
                    .await
                    .unwrap();

                (
                    addr,
                    stop_tx,
                    status_done,
                    stop_wd_tx,
                    wd_threads,
                    eq_done,
                    sml_done,
                    guard,
                )
            });
        assert_eq!(wd_threads, "tidb-rs-ctrl");

        // Unwind-safe guard ensuring `release_barrier.wait()` is called exactly once before
        // `data_rt` drops (NoSteal `Runtime::drop` joins worker threads without timeout), even
        // if an unexpected panic occurs inside the client block.
        struct BarrierReleaseGuard(Option<Arc<Barrier>>);
        impl BarrierReleaseGuard {
            fn release(&mut self) {
                if let Some(b) = self.0.take() {
                    b.wait();
                }
            }
        }
        impl Drop for BarrierReleaseGuard {
            fn drop(&mut self) {
                self.release();
            }
        }

        // Block BOTH data-plane worker threads 100% using OS barriers (no busy-spin CPU burn that
        // could starve the OS scheduler on a 2-vCPU CI runner). `release_barrier` is only reached
        // after all HTTP requests complete, so any status accept/connection task accidentally
        // spawned onto `data_rt` deterministically deadlocks until the 2 s timeout.
        let entered_barrier = Arc::new(Barrier::new(3));
        let release_barrier = Arc::new(Barrier::new(3));
        let mut hogs = Vec::new();
        for _ in 0..2 {
            let entered = Arc::clone(&entered_barrier);
            let release = Arc::clone(&release_barrier);
            hogs.push(
                data_rt
                    .pool()
                    .spawn_connection("worker-blocker", async move {
                        entered.wait();
                        release.wait();
                    }),
            );
        }
        entered_barrier.wait();
        let mut release_guard = BarrierReleaseGuard(Some(Arc::clone(&release_barrier)));

        // Spawn a probe on `data_rt` while both worker threads are blocked; it must remain
        // unpolled until `release_barrier.wait()` proves the data-plane pool was genuinely frozen.
        let data_probe_ran = Arc::new(AtomicBool::new(false));
        let probe_flag = Arc::clone(&data_probe_ran);
        let data_probe = data_rt.pool().spawn_connection("data-probe", async move {
            probe_flag.store(true, Ordering::SeqCst);
        });

        // Hit /status and /metrics from an independent client runtime while ExecPool is frozen.
        // Return `Result` rather than panicking here so workers are always released before any
        // assertion unwinds.
        let client_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let client_res: Result<(), String> = client_rt.block_on(async {
            for path in ["/status", "/metrics", "/status", "/metrics", "/status"] {
                let resp = tokio::time::timeout(Duration::from_secs(2), get(addr, path))
                    .await
                    .map_err(|e| {
                        format!("status endpoint {path} stalled under blocked ExecPool: {e}")
                    })?;
                if !resp.starts_with("HTTP/1.1 200 OK") {
                    return Err(format!("{path}: unexpected response: {resp}"));
                }
            }
            Ok(())
        });
        let probe_ran_during_block = data_probe_ran.load(Ordering::SeqCst);

        // Release blocked data-plane workers and join them BEFORE asserting on results.
        release_guard.release();
        for h in hogs {
            let _ = data_rt.block_on(h);
        }
        let _ = data_rt.block_on(data_probe);
        let probe_ran_after_release = data_probe_ran.load(Ordering::SeqCst);

        let _ = stop_status.send(());
        let _ = stop_wd.send(true);
        let (serve_t, eq_t, sml_t) = ctrl_rt.block_on(async move {
            (
                status_done.await.unwrap(),
                eq_done.await.unwrap(),
                sml_done.await.unwrap(),
            )
        });
        drop(_guard);

        ctrl_rt.shutdown_timeout(Duration::from_secs(2));
        drop(data_rt);

        if let Err(err) = client_res {
            panic!("{err}");
        }
        assert!(
            !probe_ran_during_block,
            "data_rt probe must not run while both ExecPool workers are blocked"
        );
        assert!(
            probe_ran_after_release,
            "data_rt probe must complete once ExecPool workers are released"
        );
        assert_eq!(serve_t, "tidb-rs-ctrl");
        assert_eq!(eq_t, "tidb-rs-ctrl");
        assert_eq!(sml_t, "tidb-rs-ctrl");
    }

    async fn post_json(addr: std::net::SocketAddr, path: &str, body: &str) -> String {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(
            format!(
                "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        out
    }

    #[tokio::test]
    async fn labels_endpoint_enforces_post_validates_json_and_preserves_read_only_role() {
        let _guard = STATUS_SERVER_LOCK.lock().await;
        let prev_cfg = tidb_base::config::get_global_config_arc();
        let prev_adaptive =
            tidb_sessionctx::variable::session_methods::is_adaptive_replica_read_enabled();
        tidb_base::config::update_global_config(|c| {
            c.labels = Some(BTreeMap::from([("dc".to_owned(), "east".to_owned())]));
        });

        let received = Arc::new(std::sync::Mutex::new(Vec::<BTreeMap<String, String>>::new()));
        let received_cb = Arc::clone(&received);
        let updater: LabelUpdater = Arc::new(move |labels| {
            let received_cb = Arc::clone(&received_cb);
            Box::pin(async move {
                received_cb.lock().unwrap().push(labels);
                Ok(())
            })
        });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let info = StatusInfo {
            version: "8.0.11-TiDB-v8.5.8-tidb-rs".to_owned(),
            git_hash: "abc".to_owned(),
            listen_host: "127.0.0.1".to_owned(),
            session_mgr: None,
            label_updater: Some(updater),
            upgrade_guard: None,
            health: Arc::new(AtomicBool::new(true)),
            cluster_tls: None,
            plaintext_health_check: false,
            shadow_mismatches: None,
            log_file: String::new(),
            coprocessor: None,
            optimize_trace: OptimizeTraceStatusConfig::default(),
        };
        let handle = tokio::spawn(serve(listener, info, async move {
            let _ = rx.await;
        }));

        // 1. GET /labels -> 400 "This api only support POST method".
        let get_resp = get(addr, "/labels").await;
        assert!(
            get_resp.starts_with("HTTP/1.1 400 Bad Request"),
            "{get_resp}"
        );
        assert!(
            get_resp.ends_with("This api only support POST method"),
            "{get_resp}"
        );

        // 2. POST /labels with invalid JSON -> 400.
        let bad_resp = post_json(addr, "/labels", "{not-json").await;
        assert!(
            bad_resp.starts_with("HTTP/1.1 400 Bad Request"),
            "{bad_resp}"
        );

        // 3. POST /labels merges labels, preserves role=read-only, and returns 1-space-indented JSON
        //    matching Go `json.MarshalIndent(data, "", " ")` (`pkg/server/handler/util.go:85`).
        let ok_resp = post_json(addr, "/labels", r#"{"zone":"az1","role":"read-write"}"#).await;
        assert!(ok_resp.starts_with("HTTP/1.1 200 OK"), "{ok_resp}");
        assert!(
            ok_resp.contains("content-type: application/json"),
            "{ok_resp}"
        );
        let body = ok_resp.split("\r\n\r\n").nth(1).unwrap();
        assert_eq!(
            body,
            "{\n \"dc\": \"east\",\n \"role\": \"read-only\",\n \"zone\": \"az1\"\n}"
        );

        {
            let calls = received.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].get("role").map(String::as_str), Some("read-only"));
            assert_eq!(calls[0].get("zone").map(String::as_str), Some("az1"));
        }

        let _ = tx.send(());
        let _ = handle.await;
        tidb_base::config::store_global_config(prev_cfg);
        tidb_sessionctx::variable::session_methods::set_enable_adaptive_replica_read(prev_adaptive);
    }

    #[test]
    fn format_labels_json_indent_1_matches_go_html_escaping() {
        let mut labels = BTreeMap::new();
        labels.insert("a<b>&c".to_owned(), "x<y>&z\u{2028}\u{2029}".to_owned());
        labels.insert("role".to_owned(), "read-only".to_owned());
        let encoded = format_labels_json_indent_1(&labels).unwrap();
        assert_eq!(
            encoded,
            "{\n \"a\\u003cb\\u003e\\u0026c\": \"x\\u003cy\\u003e\\u0026z\\u2028\\u2029\",\n \"role\": \"read-only\"\n}"
        );
    }

    #[tokio::test]
    async fn status_returns_500_when_upgrade_guard_refused_and_recovers() {
        let upgrade_guard = Arc::new(tidb_domain::UpgradeGuard::new());
        // `start_with_options` holds `STATUS_SERVER_LOCK` for the lifetime of `TestServer`.
        let srv = start_with_options(None, Some(Arc::clone(&upgrade_guard))).await;
        let addr = srv.addr;

        // 1. Healthy: GET /status -> 200 OK JSON, GET /metrics -> 200 OK.
        let status = get(addr, "/status").await;
        assert!(status.starts_with("HTTP/1.1 200 OK"), "{status}");
        assert!(
            status.contains("content-type: application/json"),
            "{status}"
        );
        assert!(
            status.ends_with(
                r#"{"connections":0,"version":"8.0.11-TiDB-v8.5.8-tidb-rs","git_hash":"abc"}"#
            ),
            "{status}"
        );
        let metrics = get(addr, "/metrics").await;
        assert!(metrics.starts_with("HTTP/1.1 200 OK"), "{metrics}");

        // 2. Refused via L2 diff refusal: GET /status -> 500 Internal Server Error + empty body,
        //    GET /metrics -> still 200 OK.
        upgrade_guard.trigger_diff_refusal(250, 100);
        assert!(upgrade_guard.is_refused());
        let refused_l2 = get(addr, "/status").await;
        assert!(
            refused_l2.starts_with("HTTP/1.1 500 Internal Server Error"),
            "{refused_l2}"
        );
        assert!(
            refused_l2.contains("content-type: application/json"),
            "{refused_l2}"
        );
        assert_eq!(
            refused_l2.split("\r\n\r\n").nth(1),
            Some(""),
            "500 /status response must have empty body matching Go: {refused_l2:?}"
        );
        let metrics_l2 = get(addr, "/metrics").await;
        assert!(metrics_l2.starts_with("HTTP/1.1 200 OK"), "{metrics_l2}");

        // Recover L2 -> GET /status returns 200 OK JSON again.
        upgrade_guard.clear_diff_refusal();
        assert!(!upgrade_guard.is_refused());
        let recovered_l2 = get(addr, "/status").await;
        assert!(
            recovered_l2.starts_with("HTTP/1.1 200 OK"),
            "{recovered_l2}"
        );
        assert!(
            recovered_l2.ends_with(
                r#"{"connections":0,"version":"8.0.11-TiDB-v8.5.8-tidb-rs","git_hash":"abc"}"#
            ),
            "{recovered_l2}"
        );

        // 3. Refused via L4 systable refusal: GET /status -> 500 empty body, GET /metrics -> 200 OK.
        upgrade_guard.trigger_systable_refusal(
            tidb_domain::SystableSource::SysVar,
            "mysql",
            "global_variables",
            1,
            6,
            "incompatible sysvar schema",
        );
        assert!(upgrade_guard.is_refused());
        let refused_l4 = get(addr, "/status").await;
        assert!(
            refused_l4.starts_with("HTTP/1.1 500 Internal Server Error"),
            "{refused_l4}"
        );
        assert!(
            refused_l4.contains("content-type: application/json"),
            "{refused_l4}"
        );
        assert_eq!(refused_l4.split("\r\n\r\n").nth(1), Some(""));
        let metrics_l4 = get(addr, "/metrics").await;
        assert!(metrics_l4.starts_with("HTTP/1.1 200 OK"), "{metrics_l4}");

        // 4. Recovered from L4: GET /status -> 200 OK JSON again.
        upgrade_guard.clear_systable_refusal(tidb_domain::SystableSource::SysVar);
        assert!(!upgrade_guard.is_refused());
        let recovered_l4 = get(addr, "/status").await;
        assert!(
            recovered_l4.starts_with("HTTP/1.1 200 OK"),
            "{recovered_l4}"
        );
        assert!(
            recovered_l4.ends_with(
                r#"{"connections":0,"version":"8.0.11-TiDB-v8.5.8-tidb-rs","git_hash":"abc"}"#
            ),
            "{recovered_l4}"
        );

        srv.shutdown().await;
    }

    #[tokio::test]
    async fn status_returns_500_when_shared_health_flips_false() {
        let _guard = STATUS_SERVER_LOCK.lock().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let health = Arc::new(AtomicBool::new(true));
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let info = StatusInfo {
            version: "8.0.11-TiDB-v8.5.8+tidb-rs".to_owned(),
            git_hash: "test".to_owned(),
            listen_host: "127.0.0.1".to_owned(),
            session_mgr: None,
            label_updater: None,
            upgrade_guard: None,
            health: Arc::clone(&health),
            cluster_tls: None,
            plaintext_health_check: false,
            shadow_mismatches: None,
            log_file: String::new(),
            coprocessor: None,
            optimize_trace: OptimizeTraceStatusConfig::default(),
        };
        let handle = tokio::spawn(serve(listener, info, async move {
            let _ = stop_rx.await;
        }));

        let ok_resp = get(addr, "/status").await;
        assert!(
            ok_resp.starts_with("HTTP/1.1 200 OK"),
            "expected 200 while healthy, got: {ok_resp}"
        );

        health.store(false, Ordering::SeqCst);
        let unhealthy_resp = get(addr, "/status").await;
        assert!(
            unhealthy_resp.starts_with("HTTP/1.1 500 Internal Server Error"),
            "expected 500 while unhealthy, got: {unhealthy_resp}"
        );

        let _ = stop_tx.send(());
        handle.await.unwrap();
    }

    async fn send_raw(addr: std::net::SocketAddr, payload: &[u8]) -> std::io::Result<String> {
        let mut s = tokio::net::TcpStream::connect(addr).await?;
        s.write_all(payload).await?;
        let mut out = Vec::new();
        s.read_to_end(&mut out).await?;
        Ok(String::from_utf8_lossy(&out).into_owned())
    }

    struct ClusterTestPki {
        dir: std::path::PathBuf,
        ca_path: String,
        server_cert_path: String,
        server_key_path: String,
        ca_der: CertificateDer<'static>,
        valid_client_cert: CertificateDer<'static>,
        valid_client_key_der: Vec<u8>,
        wrong_cn_client_cert: CertificateDer<'static>,
        wrong_cn_client_key_der: Vec<u8>,
        untrusted_client_cert: CertificateDer<'static>,
        untrusted_client_key_der: Vec<u8>,
    }

    impl Drop for ClusterTestPki {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn make_cluster_test_pki(tag: &str, valid_cn: &str) -> ClusterTestPki {
        let dir =
            std::env::temp_dir().join(format!("tidb-rs-status-tls-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let make_ca = |cn: &str| {
            let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            params.distinguished_name = rcgen::DistinguishedName::new();
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, cn);
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
            let cert = params.self_signed(&key).unwrap();
            (params, key, cert)
        };

        let make_client = |cn: &str, issuer: &rcgen::Issuer<'_, &rcgen::KeyPair>| {
            let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            params.distinguished_name = rcgen::DistinguishedName::new();
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, cn);
            params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
            let cert = params.signed_by(&key, issuer).unwrap();
            (
                CertificateDer::from(cert.der().to_vec()),
                key.serialize_der(),
            )
        };

        let (ca_params, ca_key, ca_cert) = make_ca("TiDB Cluster Test CA");
        let ca_issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);
        let ca_path = dir.join("ca.pem");
        std::fs::write(&ca_path, ca_cert.pem()).unwrap();

        let mut srv_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        srv_params.distinguished_name = rcgen::DistinguishedName::new();
        srv_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "localhost");
        srv_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let srv_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let srv_cert = srv_params.signed_by(&srv_key, &ca_issuer).unwrap();
        let server_cert_path = dir.join("server-cert.pem");
        let server_key_path = dir.join("server-key.pem");
        std::fs::write(&server_cert_path, srv_cert.pem()).unwrap();
        std::fs::write(&server_key_path, srv_key.serialize_pem()).unwrap();

        let (valid_client_cert, valid_client_key_der) = make_client(valid_cn, &ca_issuer);
        let (wrong_cn_client_cert, wrong_cn_client_key_der) =
            make_client("unauthorized-cn", &ca_issuer);

        let (other_ca_params, other_ca_key, _other_ca_cert) = make_ca("Untrusted CA");
        let other_ca_issuer = rcgen::Issuer::from_params(&other_ca_params, &other_ca_key);
        let (untrusted_client_cert, untrusted_client_key_der) =
            make_client(valid_cn, &other_ca_issuer);

        ClusterTestPki {
            dir,
            ca_path: ca_path.to_string_lossy().into_owned(),
            server_cert_path: server_cert_path.to_string_lossy().into_owned(),
            server_key_path: server_key_path.to_string_lossy().into_owned(),
            ca_der: CertificateDer::from(ca_cert.der().to_vec()),
            valid_client_cert,
            valid_client_key_der,
            wrong_cn_client_cert,
            wrong_cn_client_key_der,
            untrusted_client_cert,
            untrusted_client_key_der,
        }
    }

    fn make_tls_client_config(
        ca_der: &CertificateDer<'static>,
        client_auth: Option<(&CertificateDer<'static>, &[u8])>,
        alpn: &[&[u8]],
    ) -> Arc<rustls::ClientConfig> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca_der.clone()).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots);
        let mut cfg = match client_auth {
            Some((cert, key_der)) => builder
                .with_client_auth_cert(
                    vec![cert.clone()],
                    PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(
                        key_der.to_vec(),
                    )),
                )
                .unwrap(),
            None => builder.with_no_client_auth(),
        };
        cfg.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        Arc::new(cfg)
    }

    async fn https_get(
        addr: std::net::SocketAddr,
        client_cfg: Arc<rustls::ClientConfig>,
        path: &str,
    ) -> std::io::Result<String> {
        let connector = tokio_rustls::TlsConnector::from(client_cfg);
        let tcp = tokio::net::TcpStream::connect(addr).await?;
        let sni = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let mut tls = connector.connect(sni, tcp).await?;
        tls.write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
        tls.flush().await?;
        let mut out = String::new();
        tls.read_to_string(&mut out).await?;
        Ok(out)
    }

    async fn start_tls_server(
        cluster_tls: Option<Arc<rustls::ServerConfig>>,
        plaintext_health_check: bool,
        upgrade_guard: Option<Arc<tidb_domain::UpgradeGuard>>,
        health: Option<Arc<AtomicBool>>,
    ) -> TestServer {
        let guard = STATUS_SERVER_LOCK.lock().await;
        tidb_metrics::init(&tidb_metrics::ServerFacts {
            version: "v8.5.8-tidb-rs-test".to_owned(),
            git_hash: "abc".to_owned(),
            maxprocs: 4,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let info = StatusInfo {
            version: "8.0.11-TiDB-v8.5.8-tidb-rs".to_owned(),
            git_hash: "abc".to_owned(),
            listen_host: "127.0.0.1".to_owned(),
            session_mgr: None,
            label_updater: None,
            upgrade_guard,
            health: health.unwrap_or_else(|| Arc::new(AtomicBool::new(true))),
            cluster_tls,
            plaintext_health_check,
            shadow_mismatches: None,
            log_file: String::new(),
            coprocessor: None,
            optimize_trace: OptimizeTraceStatusConfig::default(),
        };
        let handle = tokio::spawn(serve(listener, info, async move {
            let _ = rx.await;
        }));
        TestServer {
            addr,
            stop: tx,
            handle,
            _guard: guard,
        }
    }

    #[test]
    fn build_cluster_tls_config_validation() {
        let mut sec = tidb_base::config::new_config().security;
        assert!(build_cluster_tls_config(&sec).unwrap().is_none());

        sec.cluster_ssl_ca = "/nonexistent/tidb-rs-ca.pem".to_owned();
        assert!(build_cluster_tls_config(&sec).is_err());

        let pki = make_cluster_test_pki("validate", "tidb-client");
        // CA-only outbound TLS (no server cert/key and no cluster-verify-cn) keeps the status
        // port on TLS (rejecting handshakes, never falling back to plaintext HTTP).
        sec.cluster_ssl_ca = pki.ca_path.clone();
        sec.cluster_ssl_cert.clear();
        sec.cluster_ssl_key.clear();
        sec.cluster_verify_cn = None;
        assert!(build_cluster_tls_config(&sec).unwrap().is_some());

        // cluster-verify-cn without server cert/key must fail.
        sec.cluster_verify_cn = Some(vec!["tidb-client".to_owned()]);
        assert!(build_cluster_tls_config(&sec).is_err());
        sec.cluster_verify_cn = None;

        // Partial cert/key or cert/key without CA must fail.
        sec.cluster_ssl_cert = pki.server_cert_path.clone();
        assert!(build_cluster_tls_config(&sec).is_err());
        sec.cluster_ssl_cert.clear();
        sec.cluster_ssl_key = pki.server_key_path.clone();
        assert!(build_cluster_tls_config(&sec).is_err());
        sec.cluster_ssl_ca.clear();
        sec.cluster_ssl_cert = pki.server_cert_path.clone();
        assert!(build_cluster_tls_config(&sec).is_err());

        sec.cluster_ssl_ca = pki.ca_path.clone();
        sec.cluster_ssl_cert = pki.server_cert_path.clone();
        sec.cluster_ssl_key = pki.server_key_path.clone();
        assert!(build_cluster_tls_config(&sec).unwrap().is_some());
    }

    #[tokio::test]
    async fn ca_only_cluster_tls_keeps_status_port_on_tls_and_rejects_plaintext_and_handshakes() {
        let pki = make_cluster_test_pki("ca-only-status", "tidb-client");
        let mut sec = tidb_base::config::new_config().security;
        sec.cluster_ssl_ca = pki.ca_path.clone();
        sec.cluster_ssl_cert.clear();
        sec.cluster_ssl_key.clear();
        sec.cluster_verify_cn = None;
        let tls_cfg = build_cluster_tls_config(&sec)
            .expect("CA-only cluster TLS must build TLS ServerConfig")
            .expect("CA-only status listener must stay on TLS, never plaintext");

        let srv = start_tls_server(Some(tls_cfg), false, None, None).await;
        let addr = srv.addr;

        // Plaintext HTTP requests to /status, /metrics, and POST /labels must never succeed.
        for req in [
            b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n".as_slice(),
            b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n".as_slice(),
            b"POST /labels HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\n{}".as_slice(),
        ] {
            if let Ok(resp) = send_raw(addr, req).await {
                assert!(
                    !resp.starts_with("HTTP/1.1 200"),
                    "plaintext request must not succeed under CA-only cluster TLS: {resp:?}"
                );
            }
        }

        // TLS handshake must also fail cleanly because no server cert/key is configured
        // (matching Go `pkg/server/http_status.go:104-115`).
        let tls_cli = make_tls_client_config(&pki.ca_der, None, &[b"http/1.1"]);
        assert!(
            https_get(addr, tls_cli, "/status").await.is_err(),
            "HTTPS /status must reject handshake when only cluster-ssl-ca is set"
        );

        srv.shutdown().await;
    }

    #[tokio::test]
    async fn health_endpoint_plain_http_tracks_refusal_and_shutdown() {
        let upgrade_guard = Arc::new(tidb_domain::UpgradeGuard::new());
        let health = Arc::new(AtomicBool::new(true));
        let srv = start_tls_server(
            None,
            false,
            Some(Arc::clone(&upgrade_guard)),
            Some(Arc::clone(&health)),
        )
        .await;
        let addr = srv.addr;

        // Healthy: 200 OK + empty body + Content-Length: 0.
        let ok = get(addr, "/health").await;
        assert!(ok.starts_with("HTTP/1.1 200 OK"), "{ok}");
        assert!(ok.contains("content-length: 0\r\n"), "{ok}");
        assert_eq!(ok.split("\r\n\r\n").nth(1), Some(""));

        // Refused via UpgradeGuard: 500 Internal Server Error + empty body.
        upgrade_guard.trigger_diff_refusal(250, 100);
        let refused = get(addr, "/health").await;
        assert!(
            refused.starts_with("HTTP/1.1 500 Internal Server Error"),
            "{refused}"
        );
        assert!(refused.contains("content-length: 0\r\n"), "{refused}");
        assert_eq!(refused.split("\r\n\r\n").nth(1), Some(""));
        upgrade_guard.clear_diff_refusal();

        // Shutting down (`health == false`): both /health and /status return 500 + empty body.
        health.store(false, Ordering::Release);
        let shutting_health = get(addr, "/health").await;
        assert!(
            shutting_health.starts_with("HTTP/1.1 500 Internal Server Error"),
            "{shutting_health}"
        );
        assert_eq!(shutting_health.split("\r\n\r\n").nth(1), Some(""));
        let shutting_status = get(addr, "/status").await;
        assert!(
            shutting_status.starts_with("HTTP/1.1 500 Internal Server Error"),
            "{shutting_status}"
        );
        assert_eq!(shutting_status.split("\r\n\r\n").nth(1), Some(""));

        health.store(true, Ordering::Release);
        let recovered = get(addr, "/health").await;
        assert!(recovered.starts_with("HTTP/1.1 200 OK"), "{recovered}");
        assert_eq!(recovered.split("\r\n\r\n").nth(1), Some(""));

        srv.shutdown().await;
    }

    #[tokio::test]
    async fn cluster_tls_default_disabled_plaintext_health_check() {
        let pki = make_cluster_test_pki("default-off", "tidb-client");
        let mut sec = tidb_base::config::new_config().security;
        sec.cluster_ssl_ca = pki.ca_path.clone();
        sec.cluster_ssl_cert = pki.server_cert_path.clone();
        sec.cluster_ssl_key = pki.server_key_path.clone();
        sec.cluster_verify_cn = Some(vec![" tidb-client ".to_owned()]);
        let tls_cfg = build_cluster_tls_config(&sec).unwrap().unwrap();

        let srv = start_tls_server(Some(tls_cfg), false, None, None).await;
        let addr = srv.addr;

        // 1. Plain HTTP GET /health fails TLS handshake (must NOT get 200 OK).
        let plain = send_raw(addr, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n").await;
        if let Ok(resp) = plain {
            assert!(
                !resp.starts_with("HTTP/1.1 200"),
                "plaintext /health must not succeed when plaintext-health-check=false: {resp:?}"
            );
        }

        // 2. HTTPS with valid client cert succeeds on /health, /status, and /metrics.
        let valid_cli = make_tls_client_config(
            &pki.ca_der,
            Some((&pki.valid_client_cert, &pki.valid_client_key_der)),
            &[b"http/1.1"],
        );
        let health = https_get(addr, Arc::clone(&valid_cli), "/health")
            .await
            .expect("HTTPS /health with valid client cert");
        assert!(health.starts_with("HTTP/1.1 200 OK"), "{health}");
        assert_eq!(health.split("\r\n\r\n").nth(1), Some(""));

        let status = https_get(addr, Arc::clone(&valid_cli), "/status")
            .await
            .expect("HTTPS /status with valid client cert");
        assert!(status.starts_with("HTTP/1.1 200 OK"), "{status}");
        assert!(status.contains("\"connections\""), "{status}");

        let metrics = https_get(addr, valid_cli, "/metrics")
            .await
            .expect("HTTPS /metrics with valid client cert");
        assert!(metrics.starts_with("HTTP/1.1 200 OK"), "{metrics}");

        // 3. HTTPS without client cert fails when cluster-verify-cn is set.
        let no_cert_cli = make_tls_client_config(&pki.ca_der, None, &[b"http/1.1"]);
        assert!(
            https_get(addr, no_cert_cli, "/health").await.is_err(),
            "HTTPS without client cert must fail under cluster-verify-cn"
        );

        // 4. HTTPS with wrong CN fails.
        let wrong_cn_cli = make_tls_client_config(
            &pki.ca_der,
            Some((&pki.wrong_cn_client_cert, &pki.wrong_cn_client_key_der)),
            &[b"http/1.1"],
        );
        assert!(
            https_get(addr, wrong_cn_cli, "/health").await.is_err(),
            "HTTPS with wrong CN must fail under cluster-verify-cn"
        );

        srv.shutdown().await;
    }

    #[tokio::test]
    async fn cluster_tls_plaintext_health_check_matrix() {
        let pki = make_cluster_test_pki("plaintext-on", "tidb-client");
        let mut sec = tidb_base::config::new_config().security;
        sec.cluster_ssl_ca = pki.ca_path.clone();
        sec.cluster_ssl_cert = pki.server_cert_path.clone();
        sec.cluster_ssl_key = pki.server_key_path.clone();
        sec.cluster_verify_cn = Some(vec!["tidb-client".to_owned()]);
        let tls_cfg = build_cluster_tls_config(&sec).unwrap().unwrap();

        let upgrade_guard = Arc::new(tidb_domain::UpgradeGuard::new());
        let health = Arc::new(AtomicBool::new(true));
        let srv = start_tls_server(
            Some(tls_cfg),
            true,
            Some(Arc::clone(&upgrade_guard)),
            Some(Arc::clone(&health)),
        )
        .await;
        let addr = srv.addr;

        const WANT_200: &str = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        const WANT_500: &str =
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        const WANT_400: &str =
            "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

        // 1. Plain HTTP/1.1 and HTTP/1.0 GET /health succeed with 200 OK and empty body.
        let r11 = send_raw(addr, b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        assert_eq!(r11, WANT_200);
        let r10 = send_raw(addr, b"GET /health HTTP/1.0\r\n\r\n")
            .await
            .unwrap();
        assert_eq!(r10, WANT_200);

        // 2. Refusal and graceful shutdown flip plaintext GET /health to 500 Internal Server Error.
        upgrade_guard.trigger_diff_refusal(250, 100);
        assert_eq!(
            send_raw(addr, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .unwrap(),
            WANT_500
        );
        upgrade_guard.clear_diff_refusal();
        assert_eq!(
            send_raw(addr, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .unwrap(),
            WANT_200
        );

        health.store(false, Ordering::Release);
        assert_eq!(
            send_raw(addr, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .unwrap(),
            WANT_500
        );
        health.store(true, Ordering::Release);
        assert_eq!(
            send_raw(addr, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .unwrap(),
            WANT_200
        );

        // 3. Plain HTTP requests to ANY other path/method/query/protocol return 400 Bad Request
        //    and close immediately (never leaking /status, /metrics, or other endpoints).
        for bad_req in [
            &b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n"[..],
            &b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"[..],
            &b"POST /health HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n"[..],
            &b"HEAD /health HTTP/1.1\r\nHost: x\r\n\r\n"[..],
            &b"GET /health?x=1 HTTP/1.1\r\nHost: x\r\n\r\n"[..],
            &b"GET /health/extra HTTP/1.1\r\nHost: x\r\n\r\n"[..],
            &b"GET /health/../status HTTP/1.1\r\nHost: x\r\n\r\n"[..],
            &b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"[..],
            &b"bad-non-http-bytes\r\n"[..],
        ] {
            let resp = send_raw(addr, bad_req).await.unwrap();
            assert_eq!(
                resp,
                WANT_400,
                "unexpected plaintext response for {:?}",
                String::from_utf8_lossy(bad_req)
            );
        }

        // 4. Keep-alive pipelining cannot smuggle a second request (/status) after GET /health.
        let pipelined = send_raw(
            addr,
            b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\n\r\nGET /status HTTP/1.1\r\nHost: x\r\n\r\n",
        )
        .await
        .unwrap();
        assert_eq!(pipelined, WANT_200);

        // 5. HTTPS with valid client cert (matching cluster-verify-cn) serves /status, /metrics,
        //    /health, and HTTP/2 gRPC seamlessly over the same port.
        let valid_cli = make_tls_client_config(
            &pki.ca_der,
            Some((&pki.valid_client_cert, &pki.valid_client_key_der)),
            &[b"http/1.1"],
        );
        let status = https_get(addr, Arc::clone(&valid_cli), "/status")
            .await
            .unwrap();
        assert!(status.starts_with("HTTP/1.1 200 OK"), "{status}");
        assert!(status.contains("\"connections\""), "{status}");

        let metrics = https_get(addr, Arc::clone(&valid_cli), "/metrics")
            .await
            .unwrap();
        assert!(metrics.starts_with("HTTP/1.1 200 OK"), "{metrics}");

        let tls_health = https_get(addr, valid_cli, "/health").await.unwrap();
        assert!(tls_health.starts_with("HTTP/1.1 200 OK"), "{tls_health}");
        assert_eq!(tls_health.split("\r\n\r\n").nth(1), Some(""));

        // Verify HTTP/2 gRPC over TLS also works with ALPN h2 + valid client cert.
        let valid_h2_cli = make_tls_client_config(
            &pki.ca_der,
            Some((&pki.valid_client_cert, &pki.valid_client_key_der)),
            &[b"h2"],
        );
        let connector = tokio_rustls::TlsConnector::from(valid_h2_cli);
        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let sni = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let tls_stream = connector.connect(sni, tcp).await.unwrap();
        let (mut send, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls_stream))
                .await
                .unwrap();
        tokio::spawn(conn);
        let framed = vec![0u8, 0, 0, 0, 2, 8, 1];
        let req = Request::post(format!("https://localhost{}", crate::rpc::SERVER_INFO))
            .version(hyper::Version::HTTP_2)
            .header(CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .body(http_body_util::Full::new(Bytes::from(framed)))
            .unwrap();
        let resp = send.send_request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let collected = resp.into_body().collect().await.unwrap();
        assert_eq!(collected.trailers().unwrap()["grpc-status"], "0");

        // 6. HTTPS without client cert, with wrong CN, or with untrusted CA all fail handshake.
        let no_cert_cli = make_tls_client_config(&pki.ca_der, None, &[b"http/1.1"]);
        assert!(https_get(addr, no_cert_cli, "/status").await.is_err());

        let wrong_cn_cli = make_tls_client_config(
            &pki.ca_der,
            Some((&pki.wrong_cn_client_cert, &pki.wrong_cn_client_key_der)),
            &[b"http/1.1"],
        );
        assert!(https_get(addr, wrong_cn_cli, "/status").await.is_err());

        let untrusted_cli = make_tls_client_config(
            &pki.ca_der,
            Some((&pki.untrusted_client_cert, &pki.untrusted_client_key_der)),
            &[b"http/1.1"],
        );
        assert!(https_get(addr, untrusted_cli, "/status").await.is_err());

        srv.shutdown().await;
    }

    #[tokio::test]
    async fn cluster_tls_without_verify_cn_allows_https_without_client_cert() {
        let pki = make_cluster_test_pki("no-verify-cn", "tidb-client");
        let mut sec = tidb_base::config::new_config().security;
        sec.cluster_ssl_ca = pki.ca_path.clone();
        sec.cluster_ssl_cert = pki.server_cert_path.clone();
        sec.cluster_ssl_key = pki.server_key_path.clone();
        sec.cluster_verify_cn = None;
        let tls_cfg = build_cluster_tls_config(&sec).unwrap().unwrap();

        let srv = start_tls_server(Some(tls_cfg), true, None, None).await;
        let addr = srv.addr;

        // HTTPS without client cert succeeds when cluster-verify-cn is empty (Go parity).
        let no_cert_cli = make_tls_client_config(&pki.ca_der, None, &[b"http/1.1"]);
        let status = https_get(addr, Arc::clone(&no_cert_cli), "/status")
            .await
            .unwrap();
        assert!(status.starts_with("HTTP/1.1 200 OK"), "{status}");
        let health = https_get(addr, no_cert_cli, "/health").await.unwrap();
        assert!(health.starts_with("HTTP/1.1 200 OK"), "{health}");
        assert_eq!(health.split("\r\n\r\n").nth(1), Some(""));

        // Plaintext /health still succeeds while plaintext /status is rejected with 400.
        assert_eq!(
            send_raw(addr, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .unwrap(),
            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        assert_eq!(
            send_raw(addr, b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .unwrap(),
            "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );

        srv.shutdown().await;
    }

    #[tokio::test]
    async fn cluster_tls_hot_reloads_server_cert_on_handshake() {
        let dir = std::env::temp_dir().join(format!(
            "tidb-rs-status-tls-hot-reload-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params.distinguished_name = rcgen::DistinguishedName::new();
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "Hot Reload CA");
        let ca_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let ca_issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);
        let ca_path = dir.join("ca.pem");
        std::fs::write(&ca_path, ca_cert.pem()).unwrap();

        let write_server_cert = |cn: &str, serial: u64, cert_path: &Path, key_path: &Path| {
            let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
            params.serial_number = Some(rcgen::SerialNumber::from(serial));
            params.distinguished_name = rcgen::DistinguishedName::new();
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, cn);
            params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
            let cert = params.signed_by(&key, &ca_issuer).unwrap();
            std::fs::write(cert_path, cert.pem()).unwrap();
            std::fs::write(key_path, key.serialize_pem()).unwrap();
            cert.der().to_vec()
        };

        let server_cert_path = dir.join("server-cert.pem");
        let server_key_path = dir.join("server-key.pem");
        let cert1_der = write_server_cert("tidb-status-v1", 1, &server_cert_path, &server_key_path);

        let mut sec = tidb_base::config::new_config().security;
        sec.cluster_ssl_ca = ca_path.to_string_lossy().into_owned();
        sec.cluster_ssl_cert = server_cert_path.to_string_lossy().into_owned();
        sec.cluster_ssl_key = server_key_path.to_string_lossy().into_owned();
        // Should #1: `security.min-tls-version = "TLSv1.3"` must NOT restrict status-port cluster TLS.
        sec.min_tls_version = "TLSv1.3".to_owned();
        let tls_cfg = build_cluster_tls_config(&sec).unwrap().unwrap();

        let srv = start_tls_server(Some(tls_cfg), false, None, None).await;
        let addr = srv.addr;

        let ca_der = CertificateDer::from(ca_cert.der().to_vec());
        let connect_and_leaf_cn = |client_cfg: Arc<rustls::ClientConfig>| async move {
            let connector = tokio_rustls::TlsConnector::from(client_cfg);
            let tcp = tokio::net::TcpStream::connect(addr).await?;
            let sni = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            let mut tls = connector.connect(sni, tcp).await?;
            let leaf_der = tls
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .map(|c| c.as_ref().to_vec())
                .expect("server leaf certificate present");
            let (_, parsed) = x509_parser::parse_x509_certificate(&leaf_der).unwrap();
            let cn = parsed
                .subject()
                .iter_common_name()
                .last()
                .and_then(|a| a.as_str().ok())
                .unwrap()
                .to_owned();
            tls.write_all(b"GET /status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await?;
            tls.flush().await?;
            let mut out = String::new();
            tls.read_to_string(&mut out).await?;
            assert!(out.starts_with("HTTP/1.1 200 OK"), "{out}");
            Ok::<(Vec<u8>, String), std::io::Error>((leaf_der, cn))
        };

        // 1. Initial handshake receives cert v1 (and TLS 1.2 client succeeds despite min_tls_version="TLSv1.3").
        let mut roots_tls12 = rustls::RootCertStore::empty();
        roots_tls12.add(ca_der.clone()).unwrap();
        let tls12_cli = Arc::new(
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_protocol_versions(&[&rustls::version::TLS12])
            .unwrap()
            .with_root_certificates(roots_tls12)
            .with_no_client_auth(),
        );
        let (seen1_der, seen1_cn) = connect_and_leaf_cn(tls12_cli).await.unwrap();
        assert_eq!(seen1_der, cert1_der);
        assert_eq!(seen1_cn, "tidb-status-v1");

        // 2. Rewrite cert/key on disk with v2 while server is running (no restart).
        let cert2_der = write_server_cert("tidb-status-v2", 2, &server_cert_path, &server_key_path);
        assert_ne!(cert1_der, cert2_der);
        let cli_v2 = make_tls_client_config(&ca_der, None, &[b"http/1.1"]);
        let (seen2_der, seen2_cn) = connect_and_leaf_cn(cli_v2).await.unwrap();
        assert_eq!(seen2_der, cert2_der);
        assert_eq!(seen2_cn, "tidb-status-v2");

        // 3. Corrupted key on disk fails handshake cleanly; restoring v3 recovers immediately.
        std::fs::write(&server_key_path, "not-a-valid-pem-key").unwrap();
        let cli_bad = make_tls_client_config(&ca_der, None, &[b"http/1.1"]);
        assert!(connect_and_leaf_cn(cli_bad).await.is_err());

        let cert3_der = write_server_cert("tidb-status-v3", 3, &server_cert_path, &server_key_path);
        let cli_v3 = make_tls_client_config(&ca_der, None, &[b"http/1.1"]);
        let (seen3_der, seen3_cn) = connect_and_leaf_cn(cli_v3).await.unwrap();
        assert_eq!(seen3_der, cert3_der);
        assert_eq!(seen3_cn, "tidb-status-v3");

        srv.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cluster_verify_cn_mismatch_error_uses_go_slice_format() {
        let pki = make_cluster_test_pki("cn-err-fmt", "alpha");
        let mut roots = rustls::RootCertStore::empty();
        roots.add(pki.ca_der.clone()).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let inner = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .unwrap();
        let raw_cns = vec!["alpha".to_owned(), "beta".to_owned()];
        let allowed_cns = raw_cns.iter().cloned().collect();
        let verifier = ClusterCnClientCertVerifier {
            inner,
            allowed_cns,
            raw_cns,
        };
        let err = verifier
            .verify_client_cert(&pki.wrong_cn_client_cert, &[], UnixTime::now())
            .unwrap_err();
        match err {
            rustls::Error::General(msg) => assert_eq!(
                msg,
                "client certificate authentication failed. The Common Name from the client certificate was not found in the configuration cluster-verify-cn with value: [alpha beta]"
            ),
            other => panic!("expected rustls::Error::General, got: {other:?}"),
        }
    }

    #[tokio::test]
    async fn serves_shadow_mismatches_with_limit() {
        let buf = Arc::new(tidb_server::shadow_compare::ShadowMismatchBuffer::new(10));
        for conn_id in [11u64, 22u64] {
            buf.push(tidb_server::shadow_compare::ShadowCompareRecord {
                timestamp: "2026-12-03T00:00:00.000000Z".to_owned(),
                conn_id,
                sql_digest: "deadbeef".to_owned(),
                normalized_sql: "select ?".to_owned(),
                raw_sql_redacted: "SELECT ?".to_owned(),
                param_types: Vec::new(),
                bound_params_redacted: Vec::new(),
                read_ts: 450_000 + conn_id,
                ts_source: "last_query_info",
                ts_pinned: true,
                proto_mode: "text",
                verdict: "mismatch_rows".to_owned(),
                blocked_by: None,
                ruling_id: None,
                expected_digest: tidb_server::shadow_compare::WireDigestSummary::from(
                    &tidb_server::shadow::WireDigest::default(),
                ),
                actual_digest: tidb_server::shadow_compare::WireDigestSummary::from(
                    &tidb_server::shadow::WireDigest::default(),
                ),
                rs_explain_brief: Some("TableReader".to_owned()),
                rs_sample_rows: Vec::new(),
                sample_truncated: false,
                duration_us: 42,
            });
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let info = StatusInfo {
            version: "8.0.11-TiDB-v8.5.8-tidb-rs".to_owned(),
            git_hash: "abc".to_owned(),
            listen_host: "127.0.0.1".to_owned(),
            session_mgr: None,
            label_updater: None,
            upgrade_guard: None,
            health: Arc::new(AtomicBool::new(true)),
            cluster_tls: None,
            plaintext_health_check: false,
            shadow_mismatches: Some(buf),
            log_file: String::new(),
            coprocessor: None,
            optimize_trace: OptimizeTraceStatusConfig::default(),
        };
        let handle = tokio::spawn(serve(listener, info, async move {
            let _ = rx.await;
        }));

        let resp = get(addr, "/shadow/mismatches?limit=1").await;
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
        let body = resp.split("\r\n\r\n").nth(1).unwrap();
        let json: serde_json::Value = serde_json::from_str(body).expect("valid JSON");
        assert_eq!(json["count"], 1);
        assert_eq!(json["capacity"], 10);
        assert_eq!(json["records"][0]["conn_id"], 22);
        assert_eq!(json["records"][0]["verdict"], "mismatch_rows");

        let _ = tx.send(());
        let _ = handle.await;
    }

    #[tokio::test]
    async fn optimize_trace_dump_local_hit_validation_miss_and_peer_forward() {
        use tidb_domain::infosync::{
            EtcdBackend, EtcdKv, EtcdSession, InfoSyncer, ServerInfo, TopologyInfo,
        };

        struct MockTopologyEtcd {
            topos: Vec<(String, String)>,
        }

        impl EtcdBackend for MockTopologyEtcd {
            fn endpoints(&self) -> Vec<String> {
                Vec::new()
            }
            fn get(
                &self,
                _key: &str,
                _prefix: bool,
                _first_create: bool,
                _timeout: Duration,
            ) -> Pin<Box<dyn Future<Output = Result<Vec<EtcdKv>, tidb_base::Error>> + Send + '_>>
            {
                let kvs = self
                    .topos
                    .iter()
                    .map(|(k, v)| EtcdKv {
                        key: k.as_bytes().to_vec(),
                        value: v.as_bytes().to_vec(),
                    })
                    .collect();
                Box::pin(async move { Ok(kvs) })
            }
            fn put(
                &self,
                _key: &str,
                _value: &str,
                _lease: Option<i64>,
                _timeout: Duration,
            ) -> Pin<Box<dyn Future<Output = Result<(), tidb_base::Error>> + Send + '_>>
            {
                Box::pin(async { Ok(()) })
            }
            fn put_mono_once(
                &self,
                _key: &str,
                _value: &str,
                _lease: Option<i64>,
                _timeout: Duration,
            ) -> Pin<Box<dyn Future<Output = Result<bool, tidb_base::Error>> + Send + '_>>
            {
                Box::pin(async { Ok(true) })
            }
            fn delete(
                &self,
                _key: &str,
                _timeout: Duration,
            ) -> Pin<Box<dyn Future<Output = Result<(), tidb_base::Error>> + Send + '_>>
            {
                Box::pin(async { Ok(()) })
            }
            fn new_session(
                &self,
                _ttl_secs: i64,
            ) -> Pin<Box<dyn Future<Output = Result<EtcdSession, tidb_base::Error>> + Send + '_>>
            {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn revoke_lease(
                &self,
                _lease_id: i64,
                _timeout: Duration,
            ) -> Pin<Box<dyn Future<Output = Result<(), tidb_base::Error>> + Send + '_>>
            {
                Box::pin(async { Ok(()) })
            }
            fn watch_key(
                &self,
                _key: &str,
            ) -> Pin<
                Box<
                    dyn Future<Output = Result<tokio::sync::mpsc::Receiver<()>, tidb_base::Error>>
                        + Send
                        + '_,
                >,
            > {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn watch_prefix(
                &self,
                _prefix: &str,
            ) -> Pin<
                Box<
                    dyn Future<Output = Result<tokio::sync::mpsc::Receiver<()>, tidb_base::Error>>
                        + Send
                        + '_,
                >,
            > {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
        }

        let base_dir =
            std::env::temp_dir().join(format!("tidb_rs_status_trace_dump_{}", std::process::id()));
        let dir_a = base_dir.join("node_a");
        let dir_b = base_dir.join("node_b");
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();

        let local_zip = b"PK\x03\x04local-zip-bytes";
        let remote_zip = b"PK\x03\x04remote-zip-bytes";
        std::fs::write(dir_a.join("optimizer_trace_local_1.zip"), local_zip).unwrap();
        std::fs::write(dir_b.join("optimizer_trace_remote_2.zip"), remote_zip).unwrap();

        // Start Node B first so we know its bound status port.
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_b.local_addr().unwrap();
        let (tx_b, rx_b) = tokio::sync::oneshot::channel::<()>();
        let info_b = StatusInfo {
            version: "8.0.11-TiDB-v8.5.8-tidb-rs".to_owned(),
            git_hash: "abc".to_owned(),
            listen_host: "127.0.0.1".to_owned(),
            session_mgr: None,
            label_updater: None,
            upgrade_guard: None,
            health: Arc::new(AtomicBool::new(true)),
            cluster_tls: None,
            plaintext_health_check: false,
            shadow_mismatches: None,
            log_file: String::new(),
            coprocessor: None,
            optimize_trace: OptimizeTraceStatusConfig {
                info_syncer: None,
                advertise_address: "127.0.0.1".to_owned(),
                status_port: u32::from(addr_b.port()),
                cluster_tls_client: None,
                dir_override: Some(dir_b.clone()),
            },
        };
        let handle_b = tokio::spawn(serve(listener_b, info_b, async move {
            let _ = rx_b.await;
        }));

        // Start Node A with a mock InfoSyncer listing both Node A (self) and Node B (peer).
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let topo_a = TopologyInfo {
            ip: "127.0.0.1".to_owned(),
            status_port: u32::from(addr_a.port()),
            ..Default::default()
        };
        let topo_b = TopologyInfo {
            ip: "127.0.0.1".to_owned(),
            status_port: u32::from(addr_b.port()),
            ..Default::default()
        };
        let mock_etcd = Arc::new(MockTopologyEtcd {
            topos: vec![
                (
                    format!("/topology/tidb/127.0.0.1:{}/info", addr_a.port()),
                    serde_json::to_string(&topo_a).unwrap(),
                ),
                (
                    format!("/topology/tidb/127.0.0.1:{}/info", addr_b.port()),
                    serde_json::to_string(&topo_b).unwrap(),
                ),
            ],
        });
        let info_syncer_a = InfoSyncer::new_unregistered(
            ServerInfo::new("127.0.0.1".to_owned(), 4001, u32::from(addr_a.port())),
            Some(mock_etcd),
            None,
            None,
        );
        let (tx_a, rx_a) = tokio::sync::oneshot::channel::<()>();
        let info_a = StatusInfo {
            version: "8.0.11-TiDB-v8.5.8-tidb-rs".to_owned(),
            git_hash: "abc".to_owned(),
            listen_host: "127.0.0.1".to_owned(),
            session_mgr: None,
            label_updater: None,
            upgrade_guard: None,
            health: Arc::new(AtomicBool::new(true)),
            cluster_tls: None,
            plaintext_health_check: false,
            shadow_mismatches: None,
            log_file: String::new(),
            coprocessor: None,
            optimize_trace: OptimizeTraceStatusConfig {
                info_syncer: Some(info_syncer_a),
                advertise_address: "127.0.0.1".to_owned(),
                status_port: u32::from(addr_a.port()),
                cluster_tls_client: None,
                dir_override: Some(dir_a.clone()),
            },
        };
        let handle_a = tokio::spawn(serve(listener_a, info_a, async move {
            let _ = rx_a.await;
        }));

        // 1. Local hit on Node A: 200 OK, Content-Type: application/zip, NO Content-Disposition (go-bug-kept).
        let resp = get(addr_a, "/optimize_trace/dump/optimizer_trace_local_1.zip").await;
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
        let (hdrs, body) = resp.split_once("\r\n\r\n").unwrap();
        let hdrs_lower = hdrs.to_ascii_lowercase();
        assert!(
            hdrs_lower.contains("content-type: application/zip"),
            "{hdrs}"
        );
        assert!(
            !hdrs_lower.contains("content-disposition:"),
            "go-bug-kept: Content-Disposition must be omitted: {hdrs}"
        );
        assert_eq!(body.as_bytes(), local_zip);

        // 2. Path traversal / empty filename -> 400 Bad Request.
        for bad in [
            "/optimize_trace/dump/",
            "/optimize_trace/dump/..",
            "/optimize_trace/dump/a/b.zip",
            "/optimize_trace/dump/..%2fsecret",
        ] {
            let resp = get(addr_a, bad).await;
            assert!(
                resp.starts_with("HTTP/1.1 400 Bad Request"),
                "{bad}: {resp}"
            );
        }

        // 3. Local miss with ?forward=true on Node A -> empty 404 (does not forward to Node B).
        let resp = get(
            addr_a,
            "/optimize_trace/dump/optimizer_trace_remote_2.zip?forward=true",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 404 Not Found"), "{resp}");
        assert_eq!(resp.split_once("\r\n\r\n").unwrap().1, "");

        // 4. Local miss without forward on Node A -> forwards to Node B (skipping self) -> 200 OK.
        let resp = get(addr_a, "/optimize_trace/dump/optimizer_trace_remote_2.zip").await;
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
        let (hdrs, body) = resp.split_once("\r\n\r\n").unwrap();
        assert!(
            hdrs.to_ascii_lowercase()
                .contains("content-type: application/zip")
        );
        assert!(!hdrs.to_ascii_lowercase().contains("content-disposition:"));
        assert_eq!(body.as_bytes(), remote_zip);

        // 5. Miss on all nodes -> 404 with Go's exact error message.
        let resp = get(addr_a, "/optimize_trace/dump/missing_file.zip").await;
        assert!(resp.starts_with("HTTP/1.1 404 Not Found"), "{resp}");
        assert_eq!(
            resp.split_once("\r\n\r\n").unwrap().1,
            "can't find dump file missing_file.zip in any remote server"
        );

        let _ = tx_a.send(());
        let _ = tx_b.send(());
        let _ = handle_a.await;
        let _ = handle_b.await;
        let _ = std::fs::remove_dir_all(&base_dir);
    }
}
