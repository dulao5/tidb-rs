//! Async Prometheus HTTP/HTTPS API v1 `/api/v1/query_range` client (`D12.15`).
//!
//! Mirrors `github.com/prometheus/client_golang/api/prometheus/v1` `QueryRange`:
//! - Sends `POST <addr>/api/v1/query_range` with `Content-Type: application/x-www-form-urlencoded`
//!   (`query`, `start`, `end`, `step`), falling back to `GET <addr>/api/v1/query_range?...` when
//!   the server responds with HTTP `405 Method Not Allowed` or `501 Not Implemented`.
//! - Supports both `http://` and `https://` via `hyper::client::conn::http1` + `tokio-rustls`
//!   using system CA roots only (matching Go `crypto/x509.SystemCertPool` / `net/http.DefaultTransport`,
//!   with no bundled Mozilla/webpki root store), handles HTTP/1.1 `Content-Length` and chunked
//!   framing without stalling on keep-alive proxies, and follows HTTP redirects (up to 10 hops,
//!   matching Go `http.DefaultClient`).
//! - Decodes Prometheus JSON matrix envelopes (`{"status":"success","data":{"resultType":"matrix",...}}`),
//!   including `"NaN"`, `"+Inf"`, `"-Inf"`, and Prometheus API errors (`status == "error"` or non-2xx
//!   HTTP status codes mapped to [`PromQueryError::Api`] so callers match Go `promv1.Error` formatting).

use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::{CONNECTION, CONTENT_TYPE, HOST, LOCATION};
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use serde::Deserialize;
use tidb_base::gostd::strconv::format_float;
use tidb_base::gostd::time as gotime;
use tidb_base::{Error, errors};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

const MAX_REDIRECTS: usize = 10;

/// Prometheus query range (`promv1.Range`).
#[derive(Clone, Debug)]
pub struct PromQueryRange {
    pub start: gotime::Time,
    pub end: gotime::Time,
    pub step: Duration,
}

/// One `(timestamp_ms, value)` sample pair (`pmodel.SamplePair`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PromSamplePair {
    /// Unix timestamp in milliseconds (`pmodel.Time` is int64 ms).
    pub timestamp_ms: i64,
    /// Sample value (`f64::NAN`, `f64::INFINITY`, `f64::NEG_INFINITY` preserved).
    pub value: f64,
}

/// One time series in a Prometheus matrix (`pmodel.SampleStream`).
#[derive(Clone, Debug, PartialEq)]
pub struct PromSampleStream {
    pub metric: BTreeMap<String, String>,
    pub values: Vec<PromSamplePair>,
}

/// Decoded Prometheus `query_range` value (`pmodel.Value`).
#[derive(Clone, Debug, PartialEq)]
pub enum PromValue {
    Matrix(Vec<PromSampleStream>),
    Other,
}

/// Error returned by [`query_range`], distinguishing Prometheus API errors (`*promv1.Error` in Go)
/// from transport/client errors so `metrics_reader.rs` reproduces Go's exact error formatting.
#[derive(Debug)]
pub enum PromQueryError {
    /// Mirrors `*promv1.Error`: formatted by `metrics_reader` as
    /// `"query metric error, msg: {msg}, detail: {detail}"`.
    Api { msg: String, detail: String },
    /// Transport / URL / timeout / discovery error: formatted as `"query metric error: {err}"`.
    Transport(Error),
}

impl std::fmt::Display for PromQueryError {
    // glue: Display for PromQueryError
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PromQueryError::Api { msg, detail } => {
                write!(f, "msg: {msg}, detail: {detail}")
            }
            PromQueryError::Transport(e) => write!(f, "{e}"),
        }
    }
}

/// Formats `t` as Go `client_golang` `formatTime` (`api/prometheus/v1/api.go`).
// glue: Prometheus client_golang formatTime
pub fn format_prom_time(t: &gotime::Time) -> String {
    let secs = t.unix() as f64 + (t.nanosecond() as f64) / 1e9;
    format_float(secs, b'f', -1, 64)
}

/// Formats `step` as Go `client_golang` `formatDuration` (`strconv.FormatFloat(d.Seconds(), 'f', -1, 64)`).
// glue: Prometheus client_golang formatDuration
pub fn format_prom_step(step: Duration) -> String {
    format_float(step.as_secs_f64(), b'f', -1, 64)
}

/// Encodes `s` for `application/x-www-form-urlencoded` (matching Go `url.QueryEscape`).
// glue: Go url.QueryEscape equivalent for Prometheus form parameters
pub fn url_query_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            b' ' => out.push('+'),
            _ => {
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0f) as usize] as char);
            }
        }
    }
    out
}

/// Executes Prometheus HTTP/HTTPS API v1 `/api/v1/query_range` (`POST` first, falling back to
/// `GET` on HTTP `405 Method Not Allowed` or `501 Not Implemented`).
// glue: Prometheus client_golang v1API.QueryRange (POST-first with 405/501 GET fallback)
pub async fn query_range(
    prometheus_addr: &str,
    query: &str,
    range: &PromQueryRange,
    timeout: Duration,
) -> Result<PromValue, PromQueryError> {
    query_range_with_tls(prometheus_addr, query, range, timeout, None).await
}

// glue: internal query_range entry allowing tests to inject a custom TLS root config
async fn query_range_with_tls(
    prometheus_addr: &str,
    query: &str,
    range: &PromQueryRange,
    timeout: Duration,
    tls_override: Option<Arc<rustls::ClientConfig>>,
) -> Result<PromValue, PromQueryError> {
    let base = parse_http_base(prometheus_addr)?;
    let path = if base.path == "/" {
        "/api/v1/query_range".to_owned()
    } else {
        format!("{}/api/v1/query_range", base.path.trim_end_matches('/'))
    };
    let form = format!(
        "end={}&query={}&start={}&step={}",
        url_query_escape(&format_prom_time(&range.end)),
        url_query_escape(query),
        url_query_escape(&format_prom_time(&range.start)),
        url_query_escape(&format_prom_step(range.step)),
    );

    let deadline = tokio::time::Instant::now() + timeout;
    let post_target = base.with_path_and_query(path.clone());
    let (mut status, mut body) = send_with_redirects(
        Method::POST,
        post_target,
        Some(Bytes::from(form.clone())),
        deadline,
        tls_override.as_ref(),
    )
    .await?;
    if status == 405 || status == 501 {
        let get_target = base.with_path_and_query(format!("{path}?{form}"));
        let fallback = send_with_redirects(
            Method::GET,
            get_target,
            None,
            deadline,
            tls_override.as_ref(),
        )
        .await?;
        status = fallback.0;
        body = fallback.1;
    }

    parse_prom_response(status, &body)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedPromUrl {
    https: bool,
    host_header: String,
    connect_host: String,
    port: u16,
    path: String,
}

impl ParsedPromUrl {
    // glue: clone parsed base URL with a new path+query
    fn with_path_and_query(&self, path: String) -> Self {
        Self {
            https: self.https,
            host_header: self.host_header.clone(),
            connect_host: self.connect_host.clone(),
            port: self.port,
            path,
        }
    }

    // glue: canonical URL string matching Go net/http url.Error formatting
    fn full_url(&self) -> String {
        let scheme = if self.https { "https" } else { "http" };
        format!("{scheme}://{}{}", self.host_header, self.path)
    }
}

// glue: parse http(s)://host[:port][/prefix]
fn parse_http_base(addr: &str) -> Result<ParsedPromUrl, PromQueryError> {
    let trimmed = addr.trim();
    if trimmed
        .bytes()
        .any(|b| b == b'\r' || b == b'\n' || b.is_ascii_whitespace())
    {
        return Err(PromQueryError::Transport(errors::new(format!(
            "invalid whitespace or control character in Prometheus address: {addr}"
        ))));
    }
    let (https, rest) = if let Some(s) = strip_ascii_prefix(trimmed, "https://") {
        (true, s)
    } else if let Some(s) = strip_ascii_prefix(trimmed, "http://") {
        (false, s)
    } else {
        return Err(PromQueryError::Transport(errors::new(format!(
            "unsupported URL scheme: {addr}"
        ))));
    };
    let (authority, raw_path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    if authority.is_empty()
        || authority.contains('?')
        || authority.contains('#')
        || authority.contains('@')
    {
        return Err(PromQueryError::Transport(errors::new(format!(
            "invalid host in Prometheus address: {addr}"
        ))));
    }
    let (connect_host, port) = parse_host_port(authority, if https { 443 } else { 80 }, addr)?;
    let clean_path = raw_path.split(['?', '#']).next().unwrap_or("/");
    let path = if clean_path.is_empty() {
        "/".to_owned()
    } else {
        clean_path.to_owned()
    };
    Ok(ParsedPromUrl {
        https,
        host_header: authority.to_owned(),
        connect_host,
        port,
        path,
    })
}

// glue: case-insensitive ASCII prefix strip for URL scheme parsing
fn strip_ascii_prefix<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

// glue: split IPv6/IPv4/hostname authority into (connect_host, port)
fn parse_host_port(
    authority: &str,
    default_port: u16,
    raw: &str,
) -> Result<(String, u16), PromQueryError> {
    if let Some(after_open) = authority.strip_prefix('[') {
        let Some(close) = after_open.find(']') else {
            return Err(PromQueryError::Transport(errors::new(format!(
                "invalid IPv6 host in Prometheus address: {raw}"
            ))));
        };
        let host = &after_open[..close];
        if host.is_empty() {
            return Err(PromQueryError::Transport(errors::new(format!(
                "empty host in Prometheus address: {raw}"
            ))));
        }
        let tail = &after_open[close + 1..];
        let port = if tail.is_empty() {
            default_port
        } else if let Some(port_str) = tail.strip_prefix(':') {
            port_str.parse::<u16>().map_err(|_| {
                PromQueryError::Transport(errors::new(format!(
                    "invalid port in Prometheus address: {raw}"
                )))
            })?
        } else {
            return Err(PromQueryError::Transport(errors::new(format!(
                "invalid host in Prometheus address: {raw}"
            ))));
        };
        return Ok((host.to_owned(), port));
    }

    match authority.rsplit_once(':') {
        Some((host, port_str)) if !host.is_empty() => {
            let port = port_str.parse::<u16>().map_err(|_| {
                PromQueryError::Transport(errors::new(format!(
                    "invalid port in Prometheus address: {raw}"
                )))
            })?;
            Ok((host.to_owned(), port))
        }
        Some(_) => Err(PromQueryError::Transport(errors::new(format!(
            "empty host in Prometheus address: {raw}"
        )))),
        None => Ok((authority.to_owned(), default_port)),
    }
}

// glue: resolve HTTP Location header against the current target URL (absolute or relative)
fn resolve_redirect_url(
    current: &ParsedPromUrl,
    location: &str,
) -> Result<ParsedPromUrl, PromQueryError> {
    let loc = location.trim();
    if strip_ascii_prefix(loc, "http://").is_some() || strip_ascii_prefix(loc, "https://").is_some()
    {
        // Preserve query string for redirect targets.
        let without_fragment = loc.split('#').next().unwrap_or(loc);
        let (base_part, query_part) = match without_fragment.find('?') {
            Some(i) => (&without_fragment[..i], Some(&without_fragment[i..])),
            None => (without_fragment, None),
        };
        let mut parsed = parse_http_base(base_part)?;
        if let Some(q) = query_part {
            parsed.path.push_str(q);
        }
        return Ok(parsed);
    }
    let without_fragment = loc.split('#').next().unwrap_or(loc);
    let new_path = if without_fragment.starts_with('/') {
        without_fragment.to_owned()
    } else if without_fragment.starts_with('?') {
        let base_only = current.path.split('?').next().unwrap_or("/");
        format!("{base_only}{without_fragment}")
    } else {
        let base_dir = current
            .path
            .split('?')
            .next()
            .unwrap_or("/")
            .rsplit_once('/')
            .map(|(dir, _)| dir)
            .unwrap_or("");
        format!("{base_dir}/{without_fragment}")
    };
    Ok(current.with_path_and_query(new_path))
}

// glue: Go net/http url.Error method capitalization ("Post" / "Get")
fn format_transport_error(
    method: &Method,
    url: &str,
    cause: impl std::fmt::Display,
) -> PromQueryError {
    let verb = match *method {
        Method::POST => "Post",
        Method::GET => "Get",
        _ => method.as_str(),
    };
    PromQueryError::Transport(errors::new(format!("{verb} \"{url}\": {cause}")))
}

// glue: shared rustls ClientConfig trusting system CA roots only (Go crypto/x509 SystemCertPool parity)
fn default_tls_config() -> Result<Arc<rustls::ClientConfig>, Error> {
    static TLS_CFG: OnceLock<Result<Arc<rustls::ClientConfig>, String>> = OnceLock::new();
    let res = TLS_CFG.get_or_init(|| build_tls_config(None).map_err(|e| e.to_string()));
    res.as_ref()
        .map(Arc::clone)
        .map_err(|e| errors::new(e.clone()))
}

// glue: load system CA certificates matching Go crypto/x509/root_unix.go + root_linux.go
fn load_system_ca_roots(roots: &mut rustls::RootCertStore) {
    // 1. Cert file: $SSL_CERT_FILE overrides the default file list (Go root_unix.go).
    let cert_files: Vec<std::path::PathBuf> = match std::env::var("SSL_CERT_FILE") {
        Ok(env_path) if !env_path.is_empty() => vec![std::path::PathBuf::from(env_path)],
        _ => [
            "/etc/ssl/certs/ca-certificates.crt", // Debian/Ubuntu/Gentoo etc.
            "/etc/pki/tls/certs/ca-bundle.crt",   // Fedora/RHEL 6
            "/etc/ssl/ca-bundle.pem",             // OpenSUSE
            "/etc/pki/tls/cacert.pem",            // OpenELEC
            "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem", // CentOS/RHEL 7
            "/etc/ssl/cert.pem",                  // Alpine / macOS
        ]
        .into_iter()
        .map(std::path::PathBuf::from)
        .collect(),
    };
    for path in cert_files {
        if let Ok(bytes) = std::fs::read(&path) {
            let mut cursor = Cursor::new(bytes);
            for cert in rustls_pemfile::certs(&mut cursor).flatten() {
                let _ = roots.add(cert);
            }
            break;
        }
    }

    // 2. Cert directories: $SSL_CERT_DIR (colon-separated) overrides the default dir list.
    let cert_dirs: Vec<std::path::PathBuf> = match std::env::var("SSL_CERT_DIR") {
        Ok(env_dirs) if !env_dirs.is_empty() => std::env::split_paths(&env_dirs).collect(),
        _ => [
            "/etc/ssl/certs",
            "/etc/pki/tls/certs",
            "/system/etc/security/cacerts",
        ]
        .into_iter()
        .map(std::path::PathBuf::from)
        .collect(),
    };
    for dir in cert_dirs {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            if let Ok(bytes) = std::fs::read(&path) {
                let mut cursor = Cursor::new(bytes);
                for cert in rustls_pemfile::certs(&mut cursor).flatten() {
                    let _ = roots.add(cert);
                }
            }
        }
    }
}

// glue: construct rustls ClientConfig from system CA roots only (or explicit test PEM)
fn build_tls_config(extra_ca_pem: Option<&[u8]>) -> Result<Arc<rustls::ClientConfig>, Error> {
    let mut roots = rustls::RootCertStore::empty();
    load_system_ca_roots(&mut roots);

    if let Some(pem) = extra_ca_pem {
        let mut cursor = Cursor::new(pem);
        let certs: Vec<_> = rustls_pemfile::certs(&mut cursor)
            .collect::<Result<_, _>>()
            .map_err(|e| errors::new(format!("invalid CA PEM: {e}")))?;
        let (added, _) = roots.add_parsable_certificates(certs);
        if added == 0 {
            return Err(errors::new("no valid CA certificates in provided PEM"));
        }
    }

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| errors::new(format!("configure TLS versions: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(cfg))
}

// glue: execute HTTP/1.1 request via hyper + optional TLS, following up to MAX_REDIRECTS
async fn send_with_redirects(
    mut method: Method,
    mut target: ParsedPromUrl,
    mut body: Option<Bytes>,
    deadline: tokio::time::Instant,
    tls_override: Option<&Arc<rustls::ClientConfig>>,
) -> Result<(u16, String), PromQueryError> {
    for hop in 0..=MAX_REDIRECTS {
        let (status, location, resp_body) =
            send_single_http_request(&method, &target, body.clone(), deadline, tls_override)
                .await?;
        let is_redirect = matches!(status, 301..=303 | 307 | 308);
        if !is_redirect {
            return Ok((status, resp_body));
        }
        let Some(loc) = location else {
            return Ok((status, resp_body));
        };
        if hop == MAX_REDIRECTS {
            return Err(format_transport_error(
                &method,
                &target.full_url(),
                format!("stopped after {MAX_REDIRECTS} redirects"),
            ));
        }
        target = resolve_redirect_url(&target, &loc)?;
        if matches!(status, 301..=303) {
            method = Method::GET;
            body = None;
        }
    }
    unreachable!("redirect loop always returns within MAX_REDIRECTS")
}

// glue: single HTTP/1.1 request/response over hyper::client::conn::http1 + optional tokio-rustls
async fn send_single_http_request(
    method: &Method,
    target: &ParsedPromUrl,
    body: Option<Bytes>,
    deadline: tokio::time::Instant,
    tls_override: Option<&Arc<rustls::ClientConfig>>,
) -> Result<(u16, Option<String>, String), PromQueryError> {
    let url_str = target.full_url();
    let io_fut = async {
        let stream = TcpStream::connect((target.connect_host.as_str(), target.port))
            .await
            .map_err(|e| format_transport_error(method, &url_str, e))?;
        let _ = stream.set_nodelay(true);

        let mut req_builder = Request::builder()
            .method(method.clone())
            .uri(&target.path)
            .header(HOST, &target.host_header)
            .header(CONNECTION, "close");
        if method == Method::POST {
            req_builder = req_builder.header(CONTENT_TYPE, "application/x-www-form-urlencoded");
        }
        let req = req_builder
            .body(Full::new(body.unwrap_or_default()))
            .map_err(|e| format_transport_error(method, &url_str, e))?;

        let resp = if target.https {
            let tls_cfg = match tls_override {
                Some(cfg) => Arc::clone(cfg),
                None => {
                    default_tls_config().map_err(|e| format_transport_error(method, &url_str, e))?
                }
            };
            let server_name = ServerName::try_from(target.connect_host.clone()).map_err(|e| {
                format_transport_error(method, &url_str, format!("invalid TLS server name: {e}"))
            })?;
            let tls_stream = TlsConnector::from(tls_cfg)
                .connect(server_name, stream)
                .await
                .map_err(|e| format_transport_error(method, &url_str, e))?;
            let (mut sender, conn) =
                hyper::client::conn::http1::handshake(TokioIo::new(tls_stream))
                    .await
                    .map_err(|e| format_transport_error(method, &url_str, e))?;
            let driver = tokio::spawn(async move {
                let _ = conn.await;
            });
            let resp = sender
                .send_request(req)
                .await
                .map_err(|e| format_transport_error(method, &url_str, e))?;
            let status = resp.status().as_u16();
            let location = resp
                .headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let collected = resp
                .into_body()
                .collect()
                .await
                .map_err(|e| format_transport_error(method, &url_str, e))?;
            driver.abort();
            (status, location, collected.to_bytes())
        } else {
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .map_err(|e| format_transport_error(method, &url_str, e))?;
            let driver = tokio::spawn(async move {
                let _ = conn.await;
            });
            let resp = sender
                .send_request(req)
                .await
                .map_err(|e| format_transport_error(method, &url_str, e))?;
            let status = resp.status().as_u16();
            let location = resp
                .headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let collected = resp
                .into_body()
                .collect()
                .await
                .map_err(|e| format_transport_error(method, &url_str, e))?;
            driver.abort();
            (status, location, collected.to_bytes())
        };

        let (status, location, raw_body) = resp;
        Ok((
            status,
            location,
            String::from_utf8_lossy(&raw_body).into_owned(),
        ))
    };

    tokio::time::timeout_at(deadline, io_fut)
        .await
        .map_err(|_| format_transport_error(method, &url_str, "context deadline exceeded"))?
}

#[derive(Deserialize)]
struct PromApiEnvelope {
    status: String,
    #[serde(default)]
    data: Option<PromApiData>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Deserialize)]
struct PromApiData {
    #[serde(rename = "resultType")]
    result_type: String,
    #[serde(default)]
    result: serde_json::Value,
}

#[derive(Deserialize)]
struct RawSampleStream {
    #[serde(default)]
    metric: BTreeMap<String, String>,
    #[serde(default)]
    values: Vec<(f64, String)>,
}

// glue: Prometheus client_golang apiClient.Do + v1API.QueryRange response decoding
fn parse_prom_response(status: u16, body: &str) -> Result<PromValue, PromQueryError> {
    let code_class = status / 100;
    let is_api_error = status == 400 || status == 422;
    if code_class != 2 && !is_api_error {
        let msg = if code_class == 4 {
            format!("client error: {status}")
        } else if code_class == 5 {
            format!("server error: {status}")
        } else {
            format!("bad response code {status}")
        };
        return Err(PromQueryError::Api {
            msg,
            detail: body.to_owned(),
        });
    }
    if status == 204 {
        return Ok(PromValue::Other);
    }

    let env: PromApiEnvelope = serde_json::from_str(body).map_err(|e| PromQueryError::Api {
        msg: e.to_string(),
        detail: if is_api_error {
            body.to_owned()
        } else {
            String::new()
        },
    })?;
    if env.status == "error" {
        return Err(PromQueryError::Api {
            msg: env.error.unwrap_or_default(),
            detail: String::new(),
        });
    }
    if is_api_error {
        return Err(PromQueryError::Api {
            msg: "inconsistent body for response code".to_owned(),
            detail: body.to_owned(),
        });
    }
    if env.status != "success" {
        return Err(PromQueryError::Api {
            msg: format!("unknown status: {}", env.status),
            detail: body.to_owned(),
        });
    }
    let Some(data) = env.data else {
        return Ok(PromValue::Other);
    };
    if data.result_type != "matrix" {
        return Ok(PromValue::Other);
    }
    let raw_streams: Vec<RawSampleStream> = serde_json::from_value(data.result)
        .map_err(|e| PromQueryError::Transport(errors::new(e.to_string())))?;
    let mut streams = Vec::with_capacity(raw_streams.len());
    for raw in raw_streams {
        let mut values = Vec::with_capacity(raw.values.len());
        for (ts_sec, val_str) in raw.values {
            let value = parse_prom_sample_value(&val_str)
                .map_err(|e| PromQueryError::Transport(errors::new(e)))?;
            let timestamp_ms = (ts_sec * 1000.0).round() as i64;
            values.push(PromSamplePair {
                timestamp_ms,
                value,
            });
        }
        streams.push(PromSampleStream {
            metric: raw.metric,
            values,
        });
    }
    Ok(PromValue::Matrix(streams))
}

// glue: Prometheus common/model SampleValue.UnmarshalJSON (strconv.ParseFloat)
fn parse_prom_sample_value(s: &str) -> Result<f64, String> {
    match s {
        "NaN" | "nan" | "NAN" => Ok(f64::NAN),
        "+Inf" | "Inf" | "+inf" | "inf" => Ok(f64::INFINITY),
        "-Inf" | "-inf" => Ok(f64::NEG_INFINITY),
        other => other
            .parse::<f64>()
            .map_err(|e| format!("invalid sample value {other:?}: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_mock_prom(
        handler: impl Fn(String) -> String + Send + Sync + 'static,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let handler = Arc::new(handler);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                    let resp = handler(req);
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn query_range_post_first_and_decodes_matrix_nan_and_inf() {
        let seen_req = Arc::new(parking_lot::Mutex::new(String::new()));
        let seen_c = Arc::clone(&seen_req);
        let (addr, server) = spawn_mock_prom(move |req| {
            *seen_c.lock() = req;
            let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"instance":"127.0.0.1:10080","type":"Select"},"values":[[1700000000,"1.5"],[1700000060.25,"NaN"],[1700000120,"+Inf"]]}]}}"#;
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        })
        .await;

        let range = PromQueryRange {
            start: gotime::unix(1_700_000_000, 0),
            end: gotime::unix(1_700_000_600, 0),
            step: Duration::from_secs(60),
        };
        let val = query_range(
            &addr,
            "sum(rate(tidb_qps[60s]))",
            &range,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let req = seen_req.lock().clone();
        assert!(
            req.starts_with("POST /api/v1/query_range HTTP/1.1\r\n"),
            "{req}"
        );
        assert!(
            req.contains("query=sum%28rate%28tidb_qps%5B60s%5D%29%29"),
            "{req}"
        );

        let PromValue::Matrix(streams) = val else {
            panic!("expected matrix");
        };
        assert_eq!(streams.len(), 1);
        assert_eq!(
            streams[0].metric.get("instance").map(String::as_str),
            Some("127.0.0.1:10080")
        );
        assert_eq!(streams[0].values.len(), 3);
        assert_eq!(
            streams[0].values[0],
            PromSamplePair {
                timestamp_ms: 1_700_000_000_000,
                value: 1.5
            }
        );
        assert_eq!(streams[0].values[1].timestamp_ms, 1_700_000_060_250);
        assert!(streams[0].values[1].value.is_nan());
        assert!(
            streams[0].values[2].value.is_infinite()
                && streams[0].values[2].value.is_sign_positive()
        );
        server.abort();
    }

    #[tokio::test]
    async fn query_range_falls_back_to_get_on_405_and_handles_chunked_and_api_errors() {
        let methods = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let methods_c = Arc::clone(&methods);
        let (addr, server) = spawn_mock_prom(move |req| {
            let method = req.split_whitespace().next().unwrap_or("").to_owned();
            methods_c.lock().push(method.clone());
            if method == "POST" {
                return "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned();
            }
            let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"instance":"a"},"values":[[1700000000,"42"]]}]}}"#;
            format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
                body.len()
            )
        })
        .await;

        let range = PromQueryRange {
            start: gotime::unix(1_700_000_000, 0),
            end: gotime::unix(1_700_000_060, 0),
            step: Duration::from_secs(60),
        };
        let val = query_range(&addr, "up", &range, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(*methods.lock(), vec!["POST", "GET"]);
        let PromValue::Matrix(streams) = val else {
            panic!("expected matrix");
        };
        assert_eq!(streams[0].values[0].value, 42.0);
        server.abort();

        // Prometheus JSON API error -> PromQueryError::Api.
        let err = parse_prom_response(
            400,
            r#"{"status":"error","errorType":"bad_data","error":"parse error at char 1"}"#,
        )
        .unwrap_err();
        match err {
            PromQueryError::Api { msg, detail } => {
                assert_eq!(msg, "parse error at char 1");
                assert_eq!(detail, "");
            }
            other => panic!("expected Api error, got {other:?}"),
        }

        // URL validation rejects control characters and unsupported schemes.
        assert!(parse_http_base("http://127.0.0.1:9090\r\nX-Inject: 1").is_err());
        assert!(parse_http_base("ftp://127.0.0.1:9090").is_err());
        let parsed_https = parse_http_base("https://prom.example.com/sub").unwrap();
        assert!(parsed_https.https);
        assert_eq!(parsed_https.connect_host, "prom.example.com");
        assert_eq!(parsed_https.port, 443);
        assert_eq!(parsed_https.path, "/sub");
    }

    #[tokio::test]
    async fn query_range_supports_https_tls_keepalive_and_redirects() {
        // 1. Real HTTPS TLS server (rcgen + tokio-rustls) with keep-alive socket that stays open.
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
        let cert_pem = cert.cert.pem();
        let key_pem = cert.signing_key.serialize_pem();
        let cert_der = rustls_pemfile::certs(&mut Cursor::new(cert_pem.as_bytes()))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let key_der = rustls_pemfile::private_key(&mut Cursor::new(key_pem.as_bytes()))
            .unwrap()
            .unwrap();
        let server_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(cert_der, key_der)
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let https_addr = format!("https://{}", listener.local_addr().unwrap());
        let tls_server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(sock).await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = tls.read(&mut buf).await;
            let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"instance":"tls-node"},"values":[[1700000000,"9.5"]]}]}}"#;
            // Deliberately keep-alive (no close) to prove hyper returns as soon as Content-Length is read.
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                body.len()
            );
            let _ = tls.write_all(resp.as_bytes()).await;
            let _ = tls.flush().await;
            tokio::time::sleep(Duration::from_secs(30)).await;
        });

        let range = PromQueryRange {
            start: gotime::unix(1_700_000_000, 0),
            end: gotime::unix(1_700_000_060, 0),
            step: Duration::from_secs(60),
        };
        let client_tls = build_tls_config(Some(cert_pem.as_bytes())).unwrap();
        let started = tokio::time::Instant::now();
        let val = query_range_with_tls(
            &https_addr,
            "up",
            &range,
            Duration::from_secs(5),
            Some(client_tls),
        )
        .await
        .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "keep-alive response must not wait for EOF/timeout"
        );
        let PromValue::Matrix(streams) = val else {
            panic!("expected matrix");
        };
        assert_eq!(streams[0].values[0].value, 9.5);
        tls_server.abort();

        // 2. HTTP 307 redirect preserves POST and reaches target.
        let (final_addr, final_srv) = spawn_mock_prom(|req| {
            assert!(req.starts_with("POST /api/v1/query_range HTTP/1.1\r\n"), "{req}");
            let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1700000000,"7"]]}]}}"#;
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        })
        .await;
        let redirect_target = format!("{final_addr}/api/v1/query_range");
        let (redir_addr, redir_srv) = spawn_mock_prom(move |_| {
            format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: {redirect_target}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
        })
        .await;
        let val = query_range(&redir_addr, "up", &range, Duration::from_secs(5))
            .await
            .unwrap();
        let PromValue::Matrix(streams) = val else {
            panic!("expected matrix");
        };
        assert_eq!(streams[0].values[0].value, 7.0);
        redir_srv.abort();
        final_srv.abort();

        // 3. Unreachable https:// endpoint returns Go-style `Post "https://...": ...` transport error
        //    rather than `unsupported URL scheme`.
        let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = format!("https://{}", unused.local_addr().unwrap());
        drop(unused);
        let err = query_range(&dead_addr, "up", &range, Duration::from_secs(2))
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.starts_with(&format!("Post \"{dead_addr}/api/v1/query_range\": ")),
            "expected Go-style Post URL transport error, got: {msg}"
        );
    }
}
