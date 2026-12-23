//! Async Prometheus HTTP/HTTPS API v1 `/api/v1/query_range` client (`D12.15`).
//!
//! Mirrors `github.com/prometheus/client_golang/api/prometheus/v1` `QueryRange`:
//! - Sends `POST <addr>/api/v1/query_range` with `Content-Type: application/x-www-form-urlencoded`
//!   (`query`, `start`, `end`, `step`), falling back to `GET <addr>/api/v1/query_range?...` when
//!   the server responds with HTTP `405 Method Not Allowed` or `501 Not Implemented`.
//! - Supports both `http://` and `https://` via `hyper::client::conn::http1` + `tokio-rustls`
//!   using system CA roots only (matching Go `crypto/x509.SystemCertPool` / `net/http.DefaultTransport`,
//!   with no bundled Mozilla/webpki root store), honors `HTTP_PROXY` / `HTTPS_PROXY` / `NO_PROXY`
//!   (and lowercase variants, including `http://`/`https://` `CONNECT` tunneling with Basic
//!   `Proxy-Authorization` and `socks5://`/`socks5h://` tunneling with optional RFC 1929
//!   username/password authentication),
//!   handles HTTP/1.1 `Content-Length` and chunked framing without stalling on keep-alive proxies,
//!   and follows HTTP redirects (up to 10 hops, matching Go `http.DefaultClient`).
//! - Decodes Prometheus JSON matrix envelopes (`{"status":"success","data":{"resultType":"matrix",...}}`),
//!   including `"NaN"`, `"+Inf"`, `"-Inf"`, and Prometheus API errors (`status == "error"` or non-2xx
//!   HTTP status codes mapped to [`PromQueryError::Api`] so callers match Go `promv1.Error` formatting).

use std::collections::BTreeMap;
use std::io::Cursor;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::{CONNECTION, CONTENT_TYPE, HOST, LOCATION, PROXY_AUTHORIZATION};
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use serde::Deserialize;
use tidb_base::gostd::net as gonet;
use tidb_base::gostd::strconv::format_float;
use tidb_base::gostd::time as gotime;
use tidb_base::{Error, errors};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

const MAX_REDIRECTS: usize = 10;
const MAX_CONNECT_HEADER_BYTES: usize = 16 * 1024;
const SOCKS5_VERSION: u8 = 0x05;
const SOCKS5_AUTH_NO_AUTH: u8 = 0x00;
const SOCKS5_AUTH_USER_PASS: u8 = 0x02;
const SOCKS5_AUTH_NO_ACCEPTABLE: u8 = 0xff;
const SOCKS5_USER_PASS_VERSION: u8 = 0x01;
const SOCKS5_CMD_CONNECT: u8 = 0x01;
const SOCKS5_ATYP_IPV4: u8 = 0x01;
const SOCKS5_ATYP_DOMAIN: u8 = 0x03;
const SOCKS5_ATYP_IPV6: u8 = 0x04;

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
    let proxy_cfg = ProxyConfig::from_env();
    query_range_with_options(prometheus_addr, query, range, timeout, None, &proxy_cfg).await
}

// glue: internal query_range entry allowing tests to inject TLS roots and proxy env config
async fn query_range_with_options(
    prometheus_addr: &str,
    query: &str,
    range: &PromQueryRange,
    timeout: Duration,
    tls_override: Option<Arc<rustls::ClientConfig>>,
    proxy_cfg: &ProxyConfig,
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
        proxy_cfg,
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
            proxy_cfg,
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

    // glue: host:port authority formatted for HTTP CONNECT (IPv6 bracketed)
    fn connect_authority(&self) -> String {
        if self.connect_host.contains(':') {
            format!("[{}]:{}", self.connect_host, self.port)
        } else {
            format!("{}:{}", self.connect_host, self.port)
        }
    }
}

/// Environment proxy configuration mirroring Go `golang.org/x/net/http/httpproxy.Config`.
#[derive(Clone, Default, PartialEq, Eq)]
struct ProxyConfig {
    http_proxy: String,
    https_proxy: String,
    no_proxy: String,
    cgi: bool,
}

impl std::fmt::Debug for ProxyConfig {
    // glue: redact proxy URLs that may embed userinfo credentials
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProxyConfig")
            .field(
                "http_proxy",
                if self.http_proxy.is_empty() {
                    &""
                } else {
                    &"<redacted>"
                },
            )
            .field(
                "https_proxy",
                if self.https_proxy.is_empty() {
                    &""
                } else {
                    &"<redacted>"
                },
            )
            .field("no_proxy", &self.no_proxy)
            .field("cgi", &self.cgi)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProxyScheme {
    Http,
    Https,
    /// Covers both `socks5://` and `socks5h://` (Go `net/http/transport.go` treats both
    /// identically and sends target hostnames to the proxy for remote resolution).
    Socks5,
}

#[derive(Clone, PartialEq, Eq)]
struct ProxyCredentials {
    username: String,
    password: String,
}

impl ProxyCredentials {
    // glue: encode Basic Proxy-Authorization header matching Go net/http/transport.go proxyAuth
    fn basic_auth_header(&self) -> String {
        let decoded = format!("{}:{}", self.username, self.password);
        format!("Basic {}", encode_base64(decoded.as_bytes()))
    }
}

impl std::fmt::Debug for ProxyCredentials {
    // glue: redact proxy credentials in Debug output
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

#[derive(Clone, PartialEq, Eq)]
struct ProxyUrl {
    scheme: ProxyScheme,
    connect_host: String,
    port: u16,
    /// Decoded userinfo credentials (used for Basic `Proxy-Authorization` on HTTP(S) proxies
    /// and RFC 1929 username/password subnegotiation on SOCKS5 proxies).
    credentials: Option<ProxyCredentials>,
}

impl ProxyUrl {
    // glue: compute Basic Proxy-Authorization header value if userinfo credentials are present
    fn proxy_auth_header(&self) -> Option<String> {
        self.credentials
            .as_ref()
            .map(ProxyCredentials::basic_auth_header)
    }

    // glue: host:port authority of the proxy (no userinfo, IPv6 bracketed)
    fn connect_authority(&self) -> String {
        if self.connect_host.contains(':') {
            format!("[{}]:{}", self.connect_host, self.port)
        } else {
            format!("{}:{}", self.connect_host, self.port)
        }
    }
}

impl std::fmt::Debug for ProxyUrl {
    // glue: redact proxy credentials in Debug output
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProxyUrl")
            .field("scheme", &self.scheme)
            .field("connect_host", &self.connect_host)
            .field("port", &self.port)
            .field("credentials", &self.credentials)
            .finish()
    }
}

impl ProxyConfig {
    // glue: Go httpproxy.FromEnvironment (uppercase takes precedence over lowercase)
    fn from_env() -> Self {
        Self {
            http_proxy: env_any(&["HTTP_PROXY", "http_proxy"]),
            https_proxy: env_any(&["HTTPS_PROXY", "https_proxy"]),
            no_proxy: env_any(&["NO_PROXY", "no_proxy"]),
            cgi: std::env::var("REQUEST_METHOD")
                .map(|v| !v.is_empty())
                .unwrap_or(false),
        }
    }

    // glue: Go httpproxy.config.proxyForURL
    fn proxy_for_url(&self, target: &ParsedPromUrl) -> Result<Option<ProxyUrl>, Error> {
        let raw = if target.https {
            self.https_proxy.as_str()
        } else {
            self.http_proxy.as_str()
        };
        if raw.is_empty() {
            return Ok(None);
        }
        let Some(proxy) = parse_proxy_url(raw)? else {
            return Ok(None);
        };
        if !target.https && self.cgi {
            return Err(errors::new(
                "refusing to use HTTP_PROXY value in CGI environment; see golang.org/s/cgihttpproxy",
            ));
        }
        if !self.use_proxy(&target.connect_host, target.port) {
            return Ok(None);
        }
        Ok(Some(proxy))
    }

    // glue: Go httpproxy.config.useProxy (localhost/loopback bypass + NO_PROXY IP/CIDR/domain matchers)
    fn use_proxy(&self, host: &str, port: u16) -> bool {
        if host.is_empty() {
            return true;
        }
        if host == "localhost" {
            return false;
        }
        let target_ip = host.parse::<IpAddr>().ok().map(canonicalize_ip);
        if let Some(ip) = target_ip
            && ip.is_loopback()
        {
            return false;
        }
        let target_host = host.trim().to_ascii_lowercase();
        let target_port = port.to_string();

        for raw_entry in self.no_proxy.split(',') {
            let entry = raw_entry.trim().to_ascii_lowercase();
            if entry.is_empty() {
                continue;
            }
            if entry == "*" {
                return false;
            }
            if let Some((net_ip, prefix_len)) = parse_cidr(&entry) {
                if let Some(ip) = target_ip
                    && ip_in_cidr(ip, net_ip, prefix_len)
                {
                    return false;
                }
                continue;
            }
            let (phost, pport) = split_no_proxy_host_port(&entry);
            if phost.is_empty() {
                continue;
            }
            if let Ok(entry_ip) = phost.parse::<IpAddr>() {
                if let Some(ip) = target_ip
                    && ip_equal_canonical(ip, entry_ip)
                    && (pport.is_empty() || pport == target_port)
                {
                    return false;
                }
                continue;
            }
            // Domain match (Go httpproxy/proxy.go:197-202, 261-273, 365-372):
            // Go runs `domainMatchers` even when `target_ip` is an IP address (so e.g.
            // `NO_PROXY=0.2.3` bypasses `10.0.2.3`).
            // `foo.com` matches `foo.com` and `a.foo.com`;
            // `.foo.com` / `*.foo.com` matches `a.foo.com` only.
            let stripped = if phost.starts_with("*.") {
                &phost[1..]
            } else {
                phost
            };
            let (match_host, suffix) = if stripped.starts_with('.') {
                (false, stripped.to_owned())
            } else {
                (true, format!(".{stripped}"))
            };
            let host_matches =
                target_host.ends_with(&suffix) || (match_host && target_host == suffix[1..]);
            if host_matches && (pport.is_empty() || pport == target_port) {
                return false;
            }
        }
        true
    }
}

// glue: Go httpproxy.getEnvAny
fn env_any(names: &[&str]) -> String {
    for &name in names {
        if let Ok(val) = std::env::var(name)
            && !val.is_empty()
        {
            return val;
        }
    }
    String::new()
}

// glue: parse HTTP_PROXY / HTTPS_PROXY URL (prepending http:// if scheme is omitted, matching Go httpproxy.parseProxy & config.init)
fn parse_proxy_url(raw: &str) -> Result<Option<ProxyUrl>, Error> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed
        .bytes()
        .any(|b| b == b'\r' || b == b'\n' || b.is_ascii_whitespace())
    {
        // Go `httpproxy.config.init()` silently ignores unparseable proxy env values.
        return Ok(None);
    }
    let (scheme, default_port, rest) = if let Some(s) = strip_ascii_prefix(trimmed, "https://") {
        (ProxyScheme::Https, 443, s)
    } else if let Some(s) = strip_ascii_prefix(trimmed, "http://") {
        (ProxyScheme::Http, 80, s)
    } else if let Some(s) = strip_ascii_prefix(trimmed, "socks5://") {
        (ProxyScheme::Socks5, 1080, s)
    } else if let Some(s) = strip_ascii_prefix(trimmed, "socks5h://") {
        (ProxyScheme::Socks5, 1080, s)
    } else if let Some((raw_scheme, _)) = trimmed.split_once("://") {
        // Validate RFC 3986 scheme syntax so malformed env strings containing userinfo/host
        // before `://` are ignored silently and never echoed into client-visible SQL errors.
        let valid_scheme = !raw_scheme.is_empty()
            && raw_scheme.as_bytes()[0].is_ascii_alphabetic()
            && raw_scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'));
        if !valid_scheme {
            return Ok(None);
        }
        let scheme = raw_scheme.to_ascii_lowercase();
        return Err(errors::new(format!("unsupported proxy scheme {scheme:?}")));
    } else {
        (ProxyScheme::Http, 80, trimmed)
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() {
        return Ok(None);
    }
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, h)) => (Some(u), h),
        None => (None, authority),
    };
    if hostport.is_empty() {
        return Ok(None);
    }
    let Ok((connect_host, port)) = parse_host_port(hostport, default_port, raw) else {
        return Ok(None);
    };
    // Go `net/http/transport.go` (`proxyAuth` & `socksUsernamePassword`): split userinfo on first
    // `:` before percent-decoding so percent-encoded colons stay inside username/password.
    let credentials = userinfo.map(|u| {
        let (raw_user, raw_pass) = u.split_once(':').unwrap_or((u, ""));
        ProxyCredentials {
            username: percent_decode_userinfo(raw_user),
            password: percent_decode_userinfo(raw_pass),
        }
    });
    Ok(Some(ProxyUrl {
        scheme,
        connect_host,
        port,
        credentials,
    }))
}

// glue: percent-decode RFC 3986 userinfo (`user:pass`) before Basic base64 encoding
fn percent_decode_userinfo(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

// glue: single hex digit decode helper
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

// glue: minimal RFC 4648 standard Base64 encoder for Proxy-Authorization (zero extra deps)
fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

// glue: parse IPv4/IPv6 CIDR entry in NO_PROXY
fn parse_cidr(entry: &str) -> Option<(IpAddr, u8)> {
    let (ip_str, prefix_str) = entry.split_once('/')?;
    let ip = ip_str.parse::<IpAddr>().ok()?;
    let prefix = prefix_str.parse::<u8>().ok()?;
    let max_bits = match ip {
        IpAddr::V4(_) => 32,
        IpAddr::V6(_) => 128,
    };
    (prefix <= max_bits).then_some((ip, prefix))
}

// glue: canonicalize IPv4-mapped IPv6 (`::ffff:a.b.c.d`) to IPv4, matching Go `net.IP` semantics
fn canonicalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        IpAddr::V4(v4) => IpAddr::V4(v4),
    }
}

// glue: test IP membership in IPv4/IPv6 CIDR (matching Go `net.IPNet.Contains` for IPv4-mapped IPv6)
fn ip_in_cidr(ip: IpAddr, net: IpAddr, prefix_len: u8) -> bool {
    match (ip, net) {
        (IpAddr::V4(a), IpAddr::V4(b)) => {
            if prefix_len == 0 {
                true
            } else {
                let mask = !0u32 << (32 - prefix_len);
                (u32::from(a) & mask) == (u32::from(b) & mask)
            }
        }
        (IpAddr::V6(a), IpAddr::V4(b)) => a
            .to_ipv4_mapped()
            .is_some_and(|a4| ip_in_cidr(IpAddr::V4(a4), IpAddr::V4(b), prefix_len)),
        (IpAddr::V6(a), IpAddr::V6(b)) => {
            if prefix_len == 0 {
                true
            } else {
                let mask = !0u128 << (128 - prefix_len);
                (u128::from(a) & mask) == (u128::from(b) & mask)
            }
        }
        (IpAddr::V4(a), IpAddr::V6(b)) => {
            ip_in_cidr(IpAddr::V6(a.to_ipv6_mapped()), IpAddr::V6(b), prefix_len)
        }
    }
}

// glue: Go net.IP.Equal semantics (treats IPv4-mapped IPv6 ::ffff:a.b.c.d equal to a.b.c.d)
fn ip_equal_canonical(a: IpAddr, b: IpAddr) -> bool {
    canonicalize_ip(a) == canonicalize_ip(b)
}

// glue: split NO_PROXY host[:port] entry matching Go net.SplitHostPort fallback
fn split_no_proxy_host_port(entry: &str) -> (&str, &str) {
    if let Some(after_open) = entry.strip_prefix('[') {
        if let Some(close) = after_open.find(']') {
            let host = &after_open[..close];
            let tail = &after_open[close + 1..];
            if let Some(port) = tail.strip_prefix(':') {
                return (host, port);
            }
            if tail.is_empty() {
                return (host, "");
            }
        }
        return (entry, "");
    }
    if entry.matches(':').count() == 1
        && let Some((h, p)) = entry.split_once(':')
    {
        return (h, p);
    }
    (entry, "")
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

// glue: execute HTTP/1.1 request via hyper + optional TLS/proxy, following up to MAX_REDIRECTS
async fn send_with_redirects(
    mut method: Method,
    mut target: ParsedPromUrl,
    mut body: Option<Bytes>,
    deadline: tokio::time::Instant,
    tls_override: Option<&Arc<rustls::ClientConfig>>,
    proxy_cfg: &ProxyConfig,
) -> Result<(u16, String), PromQueryError> {
    // Go `net/http` `Client.do` (`net/http/client.go:629, 688, 721`):
    // - `url.Error.Op` always reports the initial request's method (`reqs[0].Method`).
    // - Initial headers (`Content-Type: application/x-www-form-urlencoded` for POST) are
    //   copied onto redirected hops (including 301/302/303 GET downgrades).
    // - On redirect limit exhaustion, `url.Error.URL` is the raw `Location` header value.
    let initial_method = method.clone();
    let preserve_form_content_type = initial_method == Method::POST;

    for hop in 0..=MAX_REDIRECTS {
        let (status, location, resp_body) = send_single_http_request(
            &initial_method,
            &method,
            preserve_form_content_type,
            &target,
            body.clone(),
            deadline,
            tls_override,
            proxy_cfg,
        )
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
                &initial_method,
                &loc,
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

// glue: resolve host:port and dial each SocketAddr like Go net.Dialer (reports first failed IP:port)
pub(crate) async fn connect_tcp_go(host: &str, port: u16) -> Result<TcpStream, String> {
    let bare_host = host.trim_matches(['[', ']']);
    let authority = if bare_host.contains(':') {
        format!("[{bare_host}]:{port}")
    } else {
        format!("{bare_host}:{port}")
    };
    if let Ok(ip) = bare_host.parse::<IpAddr>() {
        let sock_addr = SocketAddr::new(ip, port);
        return TcpStream::connect(sock_addr)
            .await
            .map_err(|e| gonet::dial_tcp_error(&sock_addr.to_string(), &e));
    }
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((bare_host, port))
        .await
        .map_err(|e| gonet::dial_tcp_error(&authority, &e))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("dial tcp: lookup {bare_host}: no such host"));
    }
    let mut first_err: Option<(SocketAddr, std::io::Error)> = None;
    for sock_addr in addrs {
        match TcpStream::connect(sock_addr).await {
            Ok(stream) => return Ok(stream),
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some((sock_addr, e));
                }
            }
        }
    }
    let (failed_addr, err) = first_err.expect("addrs is non-empty");
    Err(gonet::dial_tcp_error(&failed_addr.to_string(), &err))
}

// glue: Go io.ReadFull error semantics (0 bytes -> "EOF", partial -> "unexpected EOF", OS err -> net.OpError)
async fn read_full_go<S>(
    stream: &mut S,
    buf: &mut [u8],
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
) -> Result<(), String>
where
    S: AsyncRead + Unpin,
{
    let mut filled = 0;
    while filled < buf.len() {
        match stream.read(&mut buf[filled..]).await {
            Ok(0) => {
                return Err(if filled == 0 {
                    "EOF".to_owned()
                } else {
                    "unexpected EOF".to_owned()
                });
            }
            Ok(n) => filled += n,
            Err(e) => return Err(gonet::conn_io_error("read", local, remote, &e)),
        }
    }
    Ok(())
}

// glue: map hyper HTTP/1.1 transport error to Go net/http EOF / unexpected EOF / net.OpError wording
fn format_hyper_error(
    e: &hyper::Error,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    reading_body: bool,
) -> String {
    if let Some(io_err) = gonet::find_io_error(e) {
        let op = if e.is_body_write_aborted() {
            "write"
        } else {
            "read"
        };
        return gonet::conn_io_error(op, local, remote, io_err);
    }
    if e.is_incomplete_message() || e.is_closed() || e.is_canceled() {
        return if reading_body {
            "unexpected EOF".to_owned()
        } else {
            "EOF".to_owned()
        };
    }
    e.to_string()
}

// glue: establish HTTP CONNECT tunnel through proxy without over-reading past CRLFCRLF
async fn establish_connect_tunnel<S>(
    stream: &mut S,
    authority: &str,
    proxy_auth: Option<&str>,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
) -> Result<(), String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(auth) = proxy_auth {
        req.push_str("Proxy-Authorization: ");
        req.push_str(auth);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");
    // Go `net/http/transport.go:1886-1890`: CONNECT request write and response read errors are
    // returned directly (not wrapped in `proxyconnect tcp:`).
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| gonet::conn_io_error("write", local, remote, &e))?;
    stream
        .flush()
        .await
        .map_err(|e| gonet::conn_io_error("write", local, remote, &e))?;

    let mut hdr = Vec::with_capacity(256);
    while hdr.len() < MAX_CONNECT_HEADER_BYTES {
        let mut byte = [0u8; 1];
        match stream.read(&mut byte).await {
            Ok(0) => return Err("unexpected EOF".to_owned()),
            Ok(_) => hdr.push(byte[0]),
            Err(e) => return Err(gonet::conn_io_error("read", local, remote, &e)),
        }
        if hdr.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    if !hdr.ends_with(b"\r\n\r\n") {
        return Err("malformed HTTP response".to_owned());
    }
    let header_str = String::from_utf8_lossy(&hdr);
    let status_line = header_str
        .lines()
        .next()
        .unwrap_or("")
        .trim_end_matches('\r');
    // Go `net/http/transport.go:1899-1906`: accept only HTTP 200 for CONNECT, and return
    // the bare status reason phrase (or `"unknown status code"`) without proxy URL/credentials.
    let mut parts = status_line.splitn(3, ' ');
    let _proto = parts.next();
    let status_code = parts.next().and_then(|s| s.parse::<u16>().ok());
    let reason = parts.next();
    match status_code {
        Some(200) => Ok(()),
        Some(_) => match reason {
            Some(text) => Err(text.to_owned()),
            None => Err("unknown status code".to_owned()),
        },
        None => Err("unknown status code".to_owned()),
    }
}

// glue: map RFC 1928 §6 SOCKS5 reply code to Go net/http/socks_bundle.go Reply.String() wording
fn socks5_reply_message(rep: u8) -> std::borrow::Cow<'static, str> {
    match rep {
        0x01 => std::borrow::Cow::Borrowed("general SOCKS server failure"),
        0x02 => std::borrow::Cow::Borrowed("connection not allowed by ruleset"),
        0x03 => std::borrow::Cow::Borrowed("network unreachable"),
        0x04 => std::borrow::Cow::Borrowed("host unreachable"),
        0x05 => std::borrow::Cow::Borrowed("connection refused"),
        0x06 => std::borrow::Cow::Borrowed("TTL expired"),
        0x07 => std::borrow::Cow::Borrowed("command not supported"),
        0x08 => std::borrow::Cow::Borrowed("address type not supported"),
        other => std::borrow::Cow::Owned(format!("unknown code: {other}")),
    }
}

// glue: establish RFC 1928 / RFC 1929 SOCKS5 CONNECT tunnel matching Go net/http/socks_bundle.go
async fn establish_socks5_tunnel<S>(
    stream: &mut S,
    proxy_authority: &str,
    target: &ParsedPromUrl,
    credentials: Option<&ProxyCredentials>,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
) -> Result<(), String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let dst_authority = target.connect_authority();
    // Match Go `net.OpError{Op: "socks connect", Net: "tcp", Source: proxy, Addr: dst}`
    // (`net/http/socks_bundle.go:310-369`): includes proxy host:port only (never userinfo).
    let socks_err =
        |cause: &str| format!("socks connect tcp {proxy_authority}->{dst_authority}: {cause}");

    // Build target CONNECT payload upfront so invalid target hostnames fail before any I/O.
    let mut connect_req = Vec::with_capacity(6 + target.connect_host.len());
    connect_req.extend_from_slice(&[SOCKS5_VERSION, SOCKS5_CMD_CONNECT, 0x00]);
    match target.connect_host.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => {
            connect_req.push(SOCKS5_ATYP_IPV4);
            connect_req.extend_from_slice(&v4.octets());
        }
        Ok(IpAddr::V6(v6)) => {
            // Match Go `ip.To4()`: encode IPv4-mapped IPv6 addresses as ATYP IPv4.
            if let Some(v4) = v6.to_ipv4_mapped() {
                connect_req.push(SOCKS5_ATYP_IPV4);
                connect_req.extend_from_slice(&v4.octets());
            } else {
                connect_req.push(SOCKS5_ATYP_IPV6);
                connect_req.extend_from_slice(&v6.octets());
            }
        }
        Err(_) => {
            let host_bytes = target.connect_host.as_bytes();
            if host_bytes.is_empty() {
                return Err(socks_err("empty target host"));
            }
            if host_bytes.len() > 255 {
                return Err(socks_err("FQDN too long"));
            }
            connect_req.push(SOCKS5_ATYP_DOMAIN);
            connect_req.push(host_bytes.len() as u8);
            connect_req.extend_from_slice(host_bytes);
        }
    }
    connect_req.extend_from_slice(&target.port.to_be_bytes());

    // 1. Greeting / authentication method negotiation (RFC 1928 §3).
    let greeting: &[u8] = if credentials.is_some() {
        &[
            SOCKS5_VERSION,
            2,
            SOCKS5_AUTH_NO_AUTH,
            SOCKS5_AUTH_USER_PASS,
        ]
    } else {
        &[SOCKS5_VERSION, 1, SOCKS5_AUTH_NO_AUTH]
    };
    stream
        .write_all(greeting)
        .await
        .map_err(|e| socks_err(&gonet::conn_io_error("write", local, remote, &e)))?;
    stream
        .flush()
        .await
        .map_err(|e| socks_err(&gonet::conn_io_error("write", local, remote, &e)))?;

    let mut method_resp = [0u8; 2];
    read_full_go(stream, &mut method_resp, local, remote)
        .await
        .map_err(|e| socks_err(&e))?;
    if method_resp[0] != SOCKS5_VERSION {
        return Err(socks_err(&format!(
            "unexpected protocol version {}",
            method_resp[0]
        )));
    }
    match method_resp[1] {
        SOCKS5_AUTH_NO_AUTH => {}
        SOCKS5_AUTH_USER_PASS => {
            let Some(creds) = credentials else {
                return Err(socks_err(&format!(
                    "unsupported authentication method {SOCKS5_AUTH_USER_PASS}"
                )));
            };
            // 2. Username/password subnegotiation (RFC 1929 §2, Go `socks_bundle.go`).
            let user = creds.username.as_bytes();
            let pass = creds.password.as_bytes();
            if user.is_empty() || user.len() > 255 || pass.len() > 255 {
                return Err(socks_err("invalid username/password"));
            }
            let mut auth_req = Vec::with_capacity(3 + user.len() + pass.len());
            auth_req.push(SOCKS5_USER_PASS_VERSION);
            auth_req.push(user.len() as u8);
            auth_req.extend_from_slice(user);
            auth_req.push(pass.len() as u8);
            auth_req.extend_from_slice(pass);
            stream
                .write_all(&auth_req)
                .await
                .map_err(|e| socks_err(&gonet::conn_io_error("write", local, remote, &e)))?;
            stream
                .flush()
                .await
                .map_err(|e| socks_err(&gonet::conn_io_error("write", local, remote, &e)))?;

            let mut auth_resp = [0u8; 2];
            read_full_go(stream, &mut auth_resp, local, remote)
                .await
                .map_err(|e| socks_err(&e))?;
            if auth_resp[0] != SOCKS5_USER_PASS_VERSION {
                return Err(socks_err("invalid username/password version"));
            }
            if auth_resp[1] != 0x00 {
                return Err(socks_err("username/password authentication failed"));
            }
        }
        SOCKS5_AUTH_NO_ACCEPTABLE => {
            return Err(socks_err("no acceptable authentication methods"));
        }
        other => {
            return Err(socks_err(&format!(
                "unsupported authentication method {other}"
            )));
        }
    }

    // 3. CONNECT request & reply (RFC 1928 §4 & §6).
    stream
        .write_all(&connect_req)
        .await
        .map_err(|e| socks_err(&gonet::conn_io_error("write", local, remote, &e)))?;
    stream
        .flush()
        .await
        .map_err(|e| socks_err(&gonet::conn_io_error("write", local, remote, &e)))?;

    let mut reply_hdr = [0u8; 4];
    read_full_go(stream, &mut reply_hdr, local, remote)
        .await
        .map_err(|e| socks_err(&e))?;
    if reply_hdr[0] != SOCKS5_VERSION {
        return Err(socks_err(&format!(
            "unexpected protocol version {}",
            reply_hdr[0]
        )));
    }
    if reply_hdr[1] != 0x00 {
        // Match Go `socks_bundle.go:122`: `errors.New("unknown error " + cmdErr.String())`.
        return Err(socks_err(&format!(
            "unknown error {}",
            socks5_reply_message(reply_hdr[1])
        )));
    }
    if reply_hdr[2] != 0x00 {
        return Err(socks_err("non-zero reserved field"));
    }
    // Drain exact BND.ADDR + BND.PORT without over-reading into tunneled application bytes.
    match reply_hdr[3] {
        SOCKS5_ATYP_IPV4 => {
            let mut bnd = [0u8; 6];
            read_full_go(stream, &mut bnd, local, remote)
                .await
                .map_err(|e| socks_err(&e))?;
        }
        SOCKS5_ATYP_IPV6 => {
            let mut bnd = [0u8; 18];
            read_full_go(stream, &mut bnd, local, remote)
                .await
                .map_err(|e| socks_err(&e))?;
        }
        SOCKS5_ATYP_DOMAIN => {
            let mut len_buf = [0u8; 1];
            read_full_go(stream, &mut len_buf, local, remote)
                .await
                .map_err(|e| socks_err(&e))?;
            let domain_len = len_buf[0] as usize;
            let mut bnd = [0u8; 257];
            read_full_go(stream, &mut bnd[..domain_len + 2], local, remote)
                .await
                .map_err(|e| socks_err(&e))?;
        }
        other => {
            return Err(socks_err(&format!("unknown address type {other}")));
        }
    }
    Ok(())
}

// glue: upgrade stream to TLS when target is https://, then drive HTTP/1.1 request/response
#[expect(
    clippy::too_many_arguments,
    reason = "internal transport helper preserving socket addresses and header-phase flag for Go error parity"
)]
async fn send_over_target_stream<S>(
    stream: S,
    target: &ParsedPromUrl,
    req: Request<Full<Bytes>>,
    err_method: &Method,
    url_str: &str,
    tls_override: Option<&Arc<rustls::ClientConfig>>,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    headers_received: &AtomicBool,
) -> Result<(u16, Option<String>, Bytes), PromQueryError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    if target.https {
        let tls_cfg = resolve_tls_config(tls_override)
            .map_err(|e| format_transport_error(err_method, url_str, e))?;
        let server_name = ServerName::try_from(target.connect_host.clone()).map_err(|e| {
            format_transport_error(err_method, url_str, format!("invalid TLS server name: {e}"))
        })?;
        let tls_stream = TlsConnector::from(tls_cfg)
            .connect(server_name, stream)
            .await
            .map_err(|e| {
                format_transport_error(
                    err_method,
                    url_str,
                    gonet::tls_handshake_io_error(local, remote, &e),
                )
            })?;
        send_over_http1(
            tls_stream,
            req,
            err_method,
            url_str,
            local,
            remote,
            headers_received,
        )
        .await
    } else {
        send_over_http1(
            stream,
            req,
            err_method,
            url_str,
            local,
            remote,
            headers_received,
        )
        .await
    }
}

// glue: drive one HTTP/1.1 request/response over hyper::client::conn::http1
async fn send_over_http1<S>(
    io: S,
    req: Request<Full<Bytes>>,
    err_method: &Method,
    url_str: &str,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    headers_received: &AtomicBool,
) -> Result<(u16, Option<String>, Bytes), PromQueryError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(io))
        .await
        .map_err(|e| {
            format_transport_error(
                err_method,
                url_str,
                format_hyper_error(&e, local, remote, false),
            )
        })?;
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = sender.send_request(req).await.map_err(|e| {
        format_transport_error(
            err_method,
            url_str,
            format_hyper_error(&e, local, remote, false),
        )
    })?;
    // Headers have arrived: Go `client_golang` (`api/client.go` `httpClient.Do`) returns from
    // `http.Client.Do` here and reads `resp.Body` afterward, so any subsequent I/O error or
    // context deadline expiry surfaces bare without the `Post "<url>": ` prefix.
    headers_received.store(true, Ordering::Relaxed);
    let status = resp.status().as_u16();
    let location = resp
        .headers()
        .get(LOCATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let collected = resp.into_body().collect().await.map_err(|e| {
        PromQueryError::Transport(errors::new(format_hyper_error(&e, local, remote, true)))
    })?;
    driver.abort();
    Ok((status, location, collected.to_bytes()))
}

// glue: resolve TLS config from test override or system CA roots
fn resolve_tls_config(
    tls_override: Option<&Arc<rustls::ClientConfig>>,
) -> Result<Arc<rustls::ClientConfig>, Error> {
    match tls_override {
        Some(cfg) => Ok(Arc::clone(cfg)),
        None => default_tls_config(),
    }
}

// glue: single HTTP/1.1 request/response over hyper::client::conn::http1 + optional tokio-rustls/proxy
#[expect(
    clippy::too_many_arguments,
    reason = "internal transport helper carrying redirect method/header state and test overrides"
)]
async fn send_single_http_request(
    err_method: &Method,
    method: &Method,
    send_form_content_type: bool,
    target: &ParsedPromUrl,
    body: Option<Bytes>,
    deadline: tokio::time::Instant,
    tls_override: Option<&Arc<rustls::ClientConfig>>,
    proxy_cfg: &ProxyConfig,
) -> Result<(u16, Option<String>, String), PromQueryError> {
    let url_str = target.full_url();
    let proxy = proxy_cfg
        .proxy_for_url(target)
        .map_err(|e| format_transport_error(err_method, &url_str, e))?;

    let headers_received = AtomicBool::new(false);
    let io_fut = async {
        // Plain HTTP through an HTTP(S) proxy uses absolute-form request-target and carries
        // Proxy-Authorization on the request itself; direct requests, HTTPS CONNECT tunnels,
        // and SOCKS5 tunnels (both http:// and https://) use origin-form request-target.
        let use_absolute_proxy_uri = matches!(
            proxy.as_ref().map(|p| p.scheme),
            Some(ProxyScheme::Http | ProxyScheme::Https)
        ) && !target.https;
        let uri = if use_absolute_proxy_uri {
            url_str.as_str()
        } else {
            target.path.as_str()
        };
        let mut req_builder = Request::builder()
            .method(method.clone())
            .uri(uri)
            .header(HOST, &target.host_header)
            .header(CONNECTION, "close");
        if send_form_content_type {
            req_builder = req_builder.header(CONTENT_TYPE, "application/x-www-form-urlencoded");
        }
        if use_absolute_proxy_uri
            && let Some(auth) = proxy.as_ref().and_then(ProxyUrl::proxy_auth_header)
        {
            req_builder = req_builder.header(PROXY_AUTHORIZATION, auth);
        }
        let req = req_builder
            .body(Full::new(body.unwrap_or_default()))
            .map_err(|e| format_transport_error(err_method, &url_str, e))?;

        let (status, location, raw_body) = match proxy {
            Some(proxy) => match proxy.scheme {
                ProxyScheme::Socks5 => {
                    let proxy_authority = proxy.connect_authority();
                    let mut proxy_stream = connect_tcp_go(&proxy.connect_host, proxy.port)
                        .await
                        .map_err(|e| {
                            format_transport_error(
                                err_method,
                                &url_str,
                                format!("proxyconnect tcp: {e}"),
                            )
                        })?;
                    let _ = proxy_stream.set_nodelay(true);
                    let local = proxy_stream.local_addr().ok();
                    let remote = proxy_stream.peer_addr().ok();
                    establish_socks5_tunnel(
                        &mut proxy_stream,
                        &proxy_authority,
                        target,
                        proxy.credentials.as_ref(),
                        local,
                        remote,
                    )
                    .await
                    .map_err(|e| format_transport_error(err_method, &url_str, e))?;
                    send_over_target_stream(
                        proxy_stream,
                        target,
                        req,
                        err_method,
                        &url_str,
                        tls_override,
                        local,
                        remote,
                        &headers_received,
                    )
                    .await?
                }
                ProxyScheme::Https => {
                    let proxy_stream = connect_tcp_go(&proxy.connect_host, proxy.port)
                        .await
                        .map_err(|e| {
                            format_transport_error(
                                err_method,
                                &url_str,
                                format!("proxyconnect tcp: {e}"),
                            )
                        })?;
                    let _ = proxy_stream.set_nodelay(true);
                    let local = proxy_stream.local_addr().ok();
                    let remote = proxy_stream.peer_addr().ok();
                    let tls_cfg = resolve_tls_config(tls_override)
                        .map_err(|e| format_transport_error(err_method, &url_str, e))?;
                    let proxy_sni =
                        ServerName::try_from(proxy.connect_host.clone()).map_err(|e| {
                            format_transport_error(
                                err_method,
                                &url_str,
                                format!("invalid proxy TLS server name: {e}"),
                            )
                        })?;
                    let mut proxy_tls = TlsConnector::from(tls_cfg)
                        .connect(proxy_sni, proxy_stream)
                        .await
                        .map_err(|e| {
                            format_transport_error(
                                err_method,
                                &url_str,
                                format!(
                                    "proxyconnect tcp: {}",
                                    gonet::tls_handshake_io_error(local, remote, &e)
                                ),
                            )
                        })?;
                    if target.https {
                        let auth_hdr = proxy.proxy_auth_header();
                        establish_connect_tunnel(
                            &mut proxy_tls,
                            &target.connect_authority(),
                            auth_hdr.as_deref(),
                            local,
                            remote,
                        )
                        .await
                        .map_err(|e| format_transport_error(err_method, &url_str, e))?;
                        send_over_target_stream(
                            proxy_tls,
                            target,
                            req,
                            err_method,
                            &url_str,
                            tls_override,
                            local,
                            remote,
                            &headers_received,
                        )
                        .await?
                    } else {
                        send_over_http1(
                            proxy_tls,
                            req,
                            err_method,
                            &url_str,
                            local,
                            remote,
                            &headers_received,
                        )
                        .await?
                    }
                }
                ProxyScheme::Http => {
                    let mut proxy_stream = connect_tcp_go(&proxy.connect_host, proxy.port)
                        .await
                        .map_err(|e| {
                            format_transport_error(
                                err_method,
                                &url_str,
                                format!("proxyconnect tcp: {e}"),
                            )
                        })?;
                    let _ = proxy_stream.set_nodelay(true);
                    let local = proxy_stream.local_addr().ok();
                    let remote = proxy_stream.peer_addr().ok();
                    if target.https {
                        let auth_hdr = proxy.proxy_auth_header();
                        establish_connect_tunnel(
                            &mut proxy_stream,
                            &target.connect_authority(),
                            auth_hdr.as_deref(),
                            local,
                            remote,
                        )
                        .await
                        .map_err(|e| format_transport_error(err_method, &url_str, e))?;
                        send_over_target_stream(
                            proxy_stream,
                            target,
                            req,
                            err_method,
                            &url_str,
                            tls_override,
                            local,
                            remote,
                            &headers_received,
                        )
                        .await?
                    } else {
                        send_over_http1(
                            proxy_stream,
                            req,
                            err_method,
                            &url_str,
                            local,
                            remote,
                            &headers_received,
                        )
                        .await?
                    }
                }
            },
            None => {
                let stream = connect_tcp_go(&target.connect_host, target.port)
                    .await
                    .map_err(|e| format_transport_error(err_method, &url_str, e))?;
                let _ = stream.set_nodelay(true);
                let local = stream.local_addr().ok();
                let remote = stream.peer_addr().ok();
                send_over_target_stream(
                    stream,
                    target,
                    req,
                    err_method,
                    &url_str,
                    tls_override,
                    local,
                    remote,
                    &headers_received,
                )
                .await?
            }
        };

        Ok((
            status,
            location,
            String::from_utf8_lossy(&raw_body).into_owned(),
        ))
    };

    tokio::time::timeout_at(deadline, io_fut)
        .await
        .map_err(|_| {
            if headers_received.load(Ordering::Relaxed) {
                PromQueryError::Transport(errors::new("context deadline exceeded"))
            } else {
                format_transport_error(err_method, &url_str, "context deadline exceeded")
            }
        })?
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
        let val = query_range_with_options(
            &https_addr,
            "up",
            &range,
            Duration::from_secs(5),
            Some(client_tls),
            &ProxyConfig::default(),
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
            assert!(
                req.starts_with("POST /api/v1/query_range HTTP/1.1\r\n"),
                "{req}"
            );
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

        // 3. HTTP 302 redirect preserves Content-Type on downgraded GET, and a 302 redirect loop
        //    reports Go's exact `Post "/loop": stopped after 10 redirects` wording (#1465).
        let seen_302_get = Arc::new(parking_lot::Mutex::new(String::new()));
        let seen_302_c = Arc::clone(&seen_302_get);
        let (target_302, target_302_srv) = spawn_mock_prom(move |req| {
            *seen_302_c.lock() = req;
            let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1700000000,"3"]]}]}}"#;
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        })
        .await;
        let loc_302 = format!("{target_302}/final");
        let (redir_302, redir_302_srv) = spawn_mock_prom(move |_| {
            format!(
                "HTTP/1.1 302 Found\r\nLocation: {loc_302}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
        })
        .await;
        let val = query_range(&redir_302, "up", &range, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(matches!(val, PromValue::Matrix(ref s) if s[0].values[0].value == 3.0));
        let got_302_req = seen_302_get.lock().clone();
        assert!(
            got_302_req.starts_with("GET /final HTTP/1.1\r\n"),
            "{got_302_req}"
        );
        assert!(
            got_302_req
                .to_ascii_lowercase()
                .contains("content-type: application/x-www-form-urlencoded"),
            "redirected GET should preserve Content-Type like Go net/http: {got_302_req}"
        );
        redir_302_srv.abort();
        target_302_srv.abort();

        let (loop_addr, loop_srv) = spawn_mock_prom(|_| {
            "HTTP/1.1 302 Found\r\nLocation: /loop\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_owned()
        })
        .await;
        let loop_err = query_range(&loop_addr, "up", &range, Duration::from_secs(5))
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            loop_err, r#"Post "/loop": stopped after 10 redirects"#,
            "redirect loop wording must match Go net/http"
        );
        loop_srv.abort();

        // 4. Unreachable https:// endpoint returns Go-style `Post "https://...": ...` transport error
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

    #[test]
    fn proxy_config_matches_go_httpproxy_rules() {
        let cfg = ProxyConfig {
            http_proxy: "proxy.corp:8080".to_owned(),
            https_proxy: "http://alice:s%3Aecret@secure-proxy.corp:8443".to_owned(),
            no_proxy: "10.0.0.0/8, 192.168.1.5:9090, .internal.local, *.wild.local, direct.org"
                .to_owned(),
            cgi: false,
        };

        // Plain HTTP target uses HTTP_PROXY (with implicit http:// scheme).
        let p_http = cfg
            .proxy_for_url(&parse_http_base("http://prom.example.com:9090").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(p_http.scheme, ProxyScheme::Http);
        assert_eq!(p_http.connect_host, "proxy.corp");
        assert_eq!(p_http.port, 8080);
        assert!(p_http.proxy_auth_header().is_none());

        // HTTPS target uses HTTPS_PROXY and encodes decoded user:pass Basic auth.
        let p_https = cfg
            .proxy_for_url(&parse_http_base("https://prom.example.com").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(p_https.scheme, ProxyScheme::Http);
        assert_eq!(p_https.connect_host, "secure-proxy.corp");
        assert_eq!(p_https.port, 8443);
        assert_eq!(
            p_https.proxy_auth_header().as_deref(),
            Some("Basic YWxpY2U6czplY3JldA==")
        );

        // SOCKS5 / SOCKS5h URLs parse with default port 1080, decoded credentials, and case-insensitive scheme.
        let p_socks5_default = parse_proxy_url("socks5://proxy.corp").unwrap().unwrap();
        assert_eq!(p_socks5_default.scheme, ProxyScheme::Socks5);
        assert_eq!(p_socks5_default.connect_host, "proxy.corp");
        assert_eq!(p_socks5_default.port, 1080);
        assert!(p_socks5_default.credentials.is_none());

        let p_socks5h = parse_proxy_url("SOCKS5H://alice:s%3Aecret@proxy.corp:1081/")
            .unwrap()
            .unwrap();
        assert_eq!(p_socks5h.scheme, ProxyScheme::Socks5);
        assert_eq!(p_socks5h.connect_host, "proxy.corp");
        assert_eq!(p_socks5h.port, 1081);
        assert_eq!(
            p_socks5h.credentials,
            Some(ProxyCredentials {
                username: "alice".to_owned(),
                password: "s:ecret".to_owned(),
            })
        );

        let p_socks5_v6 = parse_proxy_url("socks5://[::1]:1080").unwrap().unwrap();
        assert_eq!(p_socks5_v6.scheme, ProxyScheme::Socks5);
        assert_eq!(p_socks5_v6.connect_host, "::1");
        assert_eq!(p_socks5_v6.port, 1080);

        let p_socks5_user_only = parse_proxy_url("socks5://alice@proxy.corp:1080")
            .unwrap()
            .unwrap();
        assert_eq!(
            p_socks5_user_only.credentials,
            Some(ProxyCredentials {
                username: "alice".to_owned(),
                password: String::new(),
            })
        );

        // Empty hostport after `@` or invalid port on socks5 is silently ignored like Go httpproxy.
        assert!(parse_proxy_url("socks5://user:pass@").unwrap().is_none());
        assert!(
            parse_proxy_url("socks5://proxy.corp:notaport")
                .unwrap()
                .is_none()
        );

        // Built-in localhost & loopback bypass (Go httpproxy/proxy.go:178-188).
        for bypass in [
            "http://localhost:9090",
            "http://127.0.0.1:9090",
            "https://[::1]:9090",
            "http://10.2.3.4:9090",
            "http://192.168.1.5:9090",
            "http://a.internal.local:9090",
            "http://b.wild.local:9090",
            "http://direct.org:9090",
            "http://sub.direct.org:9090",
        ] {
            assert!(
                cfg.proxy_for_url(&parse_http_base(bypass).unwrap())
                    .unwrap()
                    .is_none(),
                "{bypass} must bypass proxy"
            );
        }

        // Port mismatch & bare leading-dot domain do NOT bypass.
        for proxied in [
            "http://192.168.1.5:9091",
            "http://internal.local:9090",
            "http://wild.local:9090",
        ] {
            assert!(
                cfg.proxy_for_url(&parse_http_base(proxied).unwrap())
                    .unwrap()
                    .is_some(),
                "{proxied} must still use proxy"
            );
        }

        // NO_PROXY="*" disables proxy for everything.
        let all_bypass = ProxyConfig {
            http_proxy: "http://proxy.corp:8080".to_owned(),
            https_proxy: "http://proxy.corp:8080".to_owned(),
            no_proxy: "*".to_owned(),
            cgi: false,
        };
        assert!(
            all_bypass
                .proxy_for_url(&parse_http_base("https://prom.example.com").unwrap())
                .unwrap()
                .is_none()
        );

        // CGI guard refuses HTTP_PROXY for http:// while still allowing HTTPS_PROXY.
        let cgi_cfg = ProxyConfig {
            http_proxy: "http://proxy.corp:8080".to_owned(),
            https_proxy: "http://proxy.corp:8080".to_owned(),
            no_proxy: String::new(),
            cgi: true,
        };
        assert!(
            cgi_cfg
                .proxy_for_url(&parse_http_base("http://prom.example.com").unwrap())
                .is_err()
        );
        assert!(
            cgi_cfg
                .proxy_for_url(&parse_http_base("https://prom.example.com").unwrap())
                .unwrap()
                .is_some()
        );

        // Userinfo without `:` still encodes `"user:"` (Go `net/http/transport.go:990-994`),
        // and percent-encoded colons are decoded after splitting on the first raw `:`.
        let user_only = parse_proxy_url("http://alice@proxy.corp:8080")
            .unwrap()
            .unwrap();
        assert_eq!(
            user_only.proxy_auth_header().as_deref(),
            Some("Basic YWxpY2U6")
        );
        let encoded_colon = parse_proxy_url("http://a%3Ab:c%3Ad@proxy.corp:8080")
            .unwrap()
            .unwrap();
        assert_eq!(
            encoded_colon.proxy_auth_header().as_deref(),
            Some("Basic YTpiOmM6ZA==")
        );

        // Malformed proxy URLs are ignored silently (Go `httpproxy.config.init()`), while
        // unsupported explicit schemes return an error naming only the scheme.
        assert!(parse_proxy_url("http://bad host:8080").unwrap().is_none());
        assert!(
            parse_proxy_url("http://proxy.corp:notaport")
                .unwrap()
                .is_none()
        );
        assert!(
            parse_proxy_url("alice:s3cret@bad://proxy.corp:8080")
                .unwrap()
                .is_none()
        );
        let ftp_err = parse_proxy_url("ftp://bob:pw@proxy.corp:21")
            .unwrap_err()
            .to_string();
        assert_eq!(ftp_err, r#"unsupported proxy scheme "ftp""#);
        assert!(!ftp_err.contains("bob") && !ftp_err.contains("pw"));

        // Manual Debug redacts credentials on both ProxyConfig and ProxyUrl.
        let secret_cfg = ProxyConfig {
            http_proxy: "http://alice:s3cret@proxy.corp:8080".to_owned(),
            https_proxy: "https://bob:topsecret@proxy.corp:8443".to_owned(),
            no_proxy: "10.0.0.0/8".to_owned(),
            cgi: false,
        };
        let cfg_dbg = format!("{secret_cfg:?}");
        assert!(
            !cfg_dbg.contains("alice")
                && !cfg_dbg.contains("s3cret")
                && !cfg_dbg.contains("bob")
                && !cfg_dbg.contains("topsecret"),
            "ProxyConfig Debug must redact credentials: {cfg_dbg}"
        );
        let secret_proxy = parse_proxy_url("http://alice:s3cret@proxy.corp:8080")
            .unwrap()
            .unwrap();
        let proxy_dbg = format!("{secret_proxy:?}");
        assert!(
            !proxy_dbg.contains("alice")
                && !proxy_dbg.contains("s3cret")
                && !proxy_dbg.contains("YWxpY2U6czNjcmV0"),
            "ProxyUrl Debug must redact credentials: {proxy_dbg}"
        );
        let secret_socks = parse_proxy_url("socks5h://alice:s3cret@proxy.corp:1080")
            .unwrap()
            .unwrap();
        let socks_dbg = format!("{secret_socks:?}");
        assert!(
            !socks_dbg.contains("alice") && !socks_dbg.contains("s3cret"),
            "SOCKS5 ProxyUrl Debug must redact credentials: {socks_dbg}"
        );

        // Go applies domain matchers to IP targets too (`NO_PROXY=0.2.3` matches `10.0.2.3`).
        let ip_domain_cfg = ProxyConfig {
            http_proxy: "http://proxy.corp:8080".to_owned(),
            no_proxy: "0.2.3".to_owned(),
            ..ProxyConfig::default()
        };
        assert!(
            ip_domain_cfg
                .proxy_for_url(&parse_http_base("http://10.0.2.3:9090").unwrap())
                .unwrap()
                .is_none(),
            "NO_PROXY=0.2.3 must bypass 10.0.2.3 matching Go domainMatchers"
        );

        // IPv4-mapped IPv6 targets follow Go `net.IP` semantics (loopback & IPv4 CIDR).
        let mapped_cfg = ProxyConfig {
            http_proxy: "http://proxy.corp:8080".to_owned(),
            no_proxy: "10.0.0.0/8".to_owned(),
            ..ProxyConfig::default()
        };
        assert!(
            mapped_cfg
                .proxy_for_url(&parse_http_base("http://[::ffff:127.0.0.1]:9090").unwrap())
                .unwrap()
                .is_none(),
            "::ffff:127.0.0.1 must bypass proxy as loopback"
        );
        assert!(
            mapped_cfg
                .proxy_for_url(&parse_http_base("http://[::ffff:10.1.2.3]:9090").unwrap())
                .unwrap()
                .is_none(),
            "::ffff:10.1.2.3 must match IPv4 CIDR 10.0.0.0/8"
        );
    }

    #[tokio::test]
    async fn query_range_unsupported_proxy_scheme_and_connect_errors_never_leak_credentials() {
        let range = PromQueryRange {
            start: gotime::unix(1_700_000_000, 0),
            end: gotime::unix(1_700_000_060, 0),
            step: Duration::from_secs(60),
        };

        // B1 regression: unsupported proxy schemes must report only the scheme, never userinfo/host.
        for (proxy_env, expected_scheme, secret_user, secret_pass) in [
            (
                "socks4://alice:s3cret@127.0.0.1:1080",
                "socks4",
                "alice",
                "s3cret",
            ),
            ("ftp://bob:pw@proxy.corp:21", "ftp", "bob", "pw"),
        ] {
            let cfg = ProxyConfig {
                http_proxy: proxy_env.to_owned(),
                ..ProxyConfig::default()
            };
            let err = query_range_with_options(
                "http://10.1.2.3:9090",
                "up",
                &range,
                Duration::from_secs(5),
                None,
                &cfg,
            )
            .await
            .unwrap_err()
            .to_string();
            assert_eq!(
                err,
                format!(
                    "Post \"http://10.1.2.3:9090/api/v1/query_range\": unsupported proxy scheme {expected_scheme:?}"
                )
            );
            assert!(
                !err.contains(secret_user) && !err.contains(secret_pass),
                "error leaked proxy credentials: {err}"
            );
        }

        // CONNECT non-200 (both 407 and non-200 2xx like 201) matches Go `net/http/transport.go:1899`:
        // only 200 is accepted, and non-200 returns the bare status reason phrase without credentials.
        for (status_line, expected_reason) in [
            (
                "HTTP/1.1 407 Proxy Authentication Required\r\n\r\n",
                "Proxy Authentication Required",
            ),
            ("HTTP/1.1 201 Created\r\n\r\n", "Created"),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let proxy_addr = format!("http://alice:s3cret@{}", listener.local_addr().unwrap());
            let srv = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut hdr = Vec::new();
                while !hdr.ends_with(b"\r\n\r\n") {
                    hdr.push(sock.read_u8().await.unwrap());
                }
                let _ = sock.write_all(status_line.as_bytes()).await;
            });
            let cfg = ProxyConfig {
                https_proxy: proxy_addr,
                ..ProxyConfig::default()
            };
            let err = query_range_with_options(
                "https://prom.test:9443",
                "up",
                &range,
                Duration::from_secs(5),
                None,
                &cfg,
            )
            .await
            .unwrap_err()
            .to_string();
            srv.abort();
            assert_eq!(
                err,
                format!("Post \"https://prom.test:9443/api/v1/query_range\": {expected_reason}")
            );
            assert!(
                !err.contains("alice") && !err.contains("s3cret"),
                "CONNECT error leaked proxy credentials: {err}"
            );
        }
    }

    #[tokio::test]
    async fn query_range_routes_http_via_http_proxy_and_https_via_connect_tunnel() {
        let range = PromQueryRange {
            start: gotime::unix(1_700_000_000, 0),
            end: gotime::unix(1_700_000_060, 0),
            step: Duration::from_secs(60),
        };

        // 1. Plain HTTP routed via HTTP_PROXY with absolute-form URI and Proxy-Authorization.
        let seen_http_proxy_req = Arc::new(parking_lot::Mutex::new(String::new()));
        let seen_c = Arc::clone(&seen_http_proxy_req);
        let (proxy_addr, http_proxy_srv) = spawn_mock_prom(move |req| {
            *seen_c.lock() = req;
            let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"via":"http-proxy"},"values":[[1700000000,"11.5"]]}]}}"#;
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        })
        .await;
        let proxy_with_auth = proxy_addr.replacen("http://", "http://user:pass@", 1);
        let http_cfg = ProxyConfig {
            http_proxy: proxy_with_auth,
            ..ProxyConfig::default()
        };
        let val = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &http_cfg,
        )
        .await
        .unwrap();
        let PromValue::Matrix(streams) = val else {
            panic!("expected matrix");
        };
        assert_eq!(streams[0].values[0].value, 11.5);
        let proxy_req = seen_http_proxy_req.lock().clone();
        assert!(
            proxy_req.starts_with("POST http://prom.test:9090/api/v1/query_range HTTP/1.1\r\n"),
            "HTTP proxy request must use absolute-form URI: {proxy_req}"
        );
        assert!(
            proxy_req.contains("proxy-authorization: Basic dXNlcjpwYXNz")
                || proxy_req.contains("Proxy-Authorization: Basic dXNlcjpwYXNz"),
            "HTTP proxy request must send Basic Proxy-Authorization: {proxy_req}"
        );
        http_proxy_srv.abort();

        // 2. HTTPS routed via HTTPS_PROXY CONNECT tunnel to a real TLS Prometheus backend.
        let cert = rcgen::generate_simple_self_signed(vec!["prom.test".to_owned()]).unwrap();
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

        let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = backend_listener.local_addr().unwrap();
        let backend_srv = tokio::spawn(async move {
            let (sock, _) = backend_listener.accept().await.unwrap();
            let mut tls = acceptor.accept(sock).await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = tls.read(&mut buf).await;
            let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"via":"connect-tunnel"},"values":[[1700000000,"22.5"]]}]}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = tls.write_all(resp.as_bytes()).await;
            let _ = tls.flush().await;
            let _ = tls.shutdown().await;
        });

        let seen_connect = Arc::new(parking_lot::Mutex::new(String::new()));
        let seen_connect_c = Arc::clone(&seen_connect);
        let connect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connect_proxy_addr = format!(
            "http://user:pass@{}",
            connect_listener.local_addr().unwrap()
        );
        let connect_proxy_srv = tokio::spawn(async move {
            let (mut client_sock, _) = connect_listener.accept().await.unwrap();
            let mut hdr = Vec::new();
            while !hdr.ends_with(b"\r\n\r\n") {
                let b = client_sock.read_u8().await.unwrap();
                hdr.push(b);
            }
            *seen_connect_c.lock() = String::from_utf8_lossy(&hdr).into_owned();
            let mut upstream = TcpStream::connect(backend_addr).await.unwrap();
            client_sock
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let _ = tokio::io::copy_bidirectional(&mut client_sock, &mut upstream).await;
        });

        let https_cfg = ProxyConfig {
            https_proxy: connect_proxy_addr,
            ..ProxyConfig::default()
        };
        let client_tls = build_tls_config(Some(cert_pem.as_bytes())).unwrap();
        let val = query_range_with_options(
            "https://prom.test:9443",
            "up",
            &range,
            Duration::from_secs(5),
            Some(client_tls),
            &https_cfg,
        )
        .await
        .unwrap();
        let PromValue::Matrix(streams) = val else {
            panic!("expected matrix");
        };
        assert_eq!(streams[0].values[0].value, 22.5);
        let connect_hdr = seen_connect.lock().clone();
        assert!(
            connect_hdr.starts_with("CONNECT prom.test:9443 HTTP/1.1\r\n"),
            "HTTPS proxy must issue CONNECT tunnel: {connect_hdr}"
        );
        assert!(
            connect_hdr.contains("Proxy-Authorization: Basic dXNlcjpwYXNz"),
            "CONNECT request must send Basic Proxy-Authorization: {connect_hdr}"
        );

        connect_proxy_srv.abort();
        backend_srv.abort();
    }

    #[derive(Debug, PartialEq, Eq)]
    struct CapturedSocks5 {
        offered_methods: Vec<u8>,
        auth_creds: Option<(String, String)>,
        atyp: u8,
        target_host: Vec<u8>,
        target_port: u16,
    }

    async fn spawn_mock_socks5(
        chosen_method: u8,
        expected_auth: Option<(&'static str, &'static str)>,
        bnd_reply: Vec<u8>,
        backend_addr: Option<std::net::SocketAddr>,
    ) -> (
        std::net::SocketAddr,
        Arc<parking_lot::Mutex<Option<CapturedSocks5>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        let captured = Arc::new(parking_lot::Mutex::new(None));
        let captured_c = Arc::clone(&captured);
        let handle = tokio::spawn(async move {
            let Ok((mut client_sock, _)) = listener.accept().await else {
                return;
            };
            let mut hdr = [0u8; 2];
            if client_sock.read_exact(&mut hdr).await.is_err() {
                return;
            }
            assert_eq!(hdr[0], SOCKS5_VERSION);
            let mut methods = vec![0u8; hdr[1] as usize];
            if client_sock.read_exact(&mut methods).await.is_err() {
                return;
            }
            if client_sock
                .write_all(&[SOCKS5_VERSION, chosen_method])
                .await
                .is_err()
            {
                return;
            }
            let _ = client_sock.flush().await;

            let mut auth_creds = None;
            if chosen_method == SOCKS5_AUTH_USER_PASS {
                let mut ver_ulen = [0u8; 2];
                if client_sock.read_exact(&mut ver_ulen).await.is_err() {
                    return;
                }
                assert_eq!(ver_ulen[0], SOCKS5_USER_PASS_VERSION);
                let mut ubuf = vec![0u8; ver_ulen[1] as usize];
                if client_sock.read_exact(&mut ubuf).await.is_err() {
                    return;
                }
                let Ok(plen) = client_sock.read_u8().await else {
                    return;
                };
                let mut pbuf = vec![0u8; plen as usize];
                if client_sock.read_exact(&mut pbuf).await.is_err() {
                    return;
                }
                let user = String::from_utf8_lossy(&ubuf).into_owned();
                let pass = String::from_utf8_lossy(&pbuf).into_owned();
                let status = match expected_auth {
                    Some((eu, ep)) if eu == user && ep == pass => 0x00,
                    Some(_) => 0x01,
                    None => 0x00,
                };
                auth_creds = Some((user, pass));
                let _ = client_sock
                    .write_all(&[SOCKS5_USER_PASS_VERSION, status])
                    .await;
                let _ = client_sock.flush().await;
                if status != 0x00 {
                    return;
                }
            } else if chosen_method != SOCKS5_AUTH_NO_AUTH {
                return;
            }

            let mut req_hdr = [0u8; 4];
            if client_sock.read_exact(&mut req_hdr).await.is_err() {
                return;
            }
            assert_eq!(req_hdr[0], SOCKS5_VERSION);
            assert_eq!(req_hdr[1], SOCKS5_CMD_CONNECT);
            assert_eq!(req_hdr[2], 0x00);
            let atyp = req_hdr[3];
            let target_host = match atyp {
                SOCKS5_ATYP_IPV4 => {
                    let mut b = vec![0u8; 4];
                    client_sock.read_exact(&mut b).await.unwrap();
                    b
                }
                SOCKS5_ATYP_IPV6 => {
                    let mut b = vec![0u8; 16];
                    client_sock.read_exact(&mut b).await.unwrap();
                    b
                }
                SOCKS5_ATYP_DOMAIN => {
                    let len = client_sock.read_u8().await.unwrap() as usize;
                    let mut b = vec![0u8; len];
                    client_sock.read_exact(&mut b).await.unwrap();
                    b
                }
                other => panic!("unexpected atyp {other}"),
            };
            let mut port_buf = [0u8; 2];
            client_sock.read_exact(&mut port_buf).await.unwrap();
            let target_port = u16::from_be_bytes(port_buf);

            *captured_c.lock() = Some(CapturedSocks5 {
                offered_methods: methods,
                auth_creds,
                atyp,
                target_host,
                target_port,
            });

            let _ = client_sock.write_all(&bnd_reply).await;
            let _ = client_sock.flush().await;

            if let Some(upstream_addr) = backend_addr
                && let Ok(mut upstream) = TcpStream::connect(upstream_addr).await
            {
                let _ = tokio::io::copy_bidirectional(&mut client_sock, &mut upstream).await;
            }
        });
        (proxy_addr, captured, handle)
    }

    #[tokio::test]
    async fn query_range_routes_http_and_https_via_socks5_and_socks5h_proxies() {
        let range = PromQueryRange {
            start: gotime::unix(1_700_000_000, 0),
            end: gotime::unix(1_700_000_060, 0),
            step: Duration::from_secs(60),
        };

        // 1. Plain HTTP via socks5:// (no auth) with FQDN target & IPv4 BND.ADDR:
        //    must send origin-form URI and never send Proxy-Authorization.
        let seen_origin = Arc::new(parking_lot::Mutex::new(String::new()));
        let seen_origin_c = Arc::clone(&seen_origin);
        let (backend_url, backend_srv) = spawn_mock_prom(move |req| {
            *seen_origin_c.lock() = req;
            let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"via":"socks5-http"},"values":[[1700000000,"31.5"]]}]}}"#;
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        })
        .await;
        let backend_sock: std::net::SocketAddr = backend_url
            .strip_prefix("http://")
            .unwrap()
            .parse()
            .unwrap();
        let (socks_addr, cap, socks_srv) = spawn_mock_socks5(
            SOCKS5_AUTH_NO_AUTH,
            None,
            vec![0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0x1f, 0x90],
            Some(backend_sock),
        )
        .await;
        let cfg = ProxyConfig {
            http_proxy: format!("socks5://{socks_addr}"),
            ..ProxyConfig::default()
        };
        let val = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &cfg,
        )
        .await
        .unwrap();
        assert!(matches!(val, PromValue::Matrix(ref s) if s[0].values[0].value == 31.5));
        let c = cap.lock().take().unwrap();
        assert_eq!(c.offered_methods, vec![SOCKS5_AUTH_NO_AUTH]);
        assert_eq!(c.auth_creds, None);
        assert_eq!(c.atyp, SOCKS5_ATYP_DOMAIN);
        assert_eq!(c.target_host, b"prom.test");
        assert_eq!(c.target_port, 9090);
        let origin_req = seen_origin.lock().clone();
        assert!(
            origin_req.starts_with("POST /api/v1/query_range HTTP/1.1\r\n"),
            "SOCKS5 HTTP request must use origin-form URI: {origin_req}"
        );
        assert!(
            !origin_req
                .to_ascii_lowercase()
                .contains("proxy-authorization"),
            "SOCKS5 HTTP request must not send Proxy-Authorization: {origin_req}"
        );
        socks_srv.abort();

        // 2. Plain HTTP via socks5h:// with RFC 1929 auth (percent-encoded colon), IPv4 target,
        //    and FQDN BND.ADDR (ATYP=0x03).
        let mut bnd_domain = vec![0x05, 0x00, 0x00, 0x03, 9];
        bnd_domain.extend_from_slice(b"proxy.int");
        bnd_domain.extend_from_slice(&1080u16.to_be_bytes());
        let (socks_addr2, cap2, socks_srv2) = spawn_mock_socks5(
            SOCKS5_AUTH_USER_PASS,
            Some(("alice", "s:ecret")),
            bnd_domain,
            Some(backend_sock),
        )
        .await;
        let cfg2 = ProxyConfig {
            http_proxy: format!("socks5h://alice:s%3Aecret@{socks_addr2}"),
            ..ProxyConfig::default()
        };
        let val2 = query_range_with_options(
            "http://10.1.2.3:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &cfg2,
        )
        .await
        .unwrap();
        assert!(matches!(val2, PromValue::Matrix(ref s) if s[0].values[0].value == 31.5));
        let c2 = cap2.lock().take().unwrap();
        assert_eq!(
            c2.offered_methods,
            vec![SOCKS5_AUTH_NO_AUTH, SOCKS5_AUTH_USER_PASS]
        );
        assert_eq!(
            c2.auth_creds,
            Some(("alice".to_owned(), "s:ecret".to_owned()))
        );
        assert_eq!(c2.atyp, SOCKS5_ATYP_IPV4);
        assert_eq!(c2.target_host, vec![10, 1, 2, 3]);
        assert_eq!(c2.target_port, 9090);
        let origin_req2 = seen_origin.lock().clone();
        assert!(
            !origin_req2.contains("alice")
                && !origin_req2.contains("ecret")
                && !origin_req2
                    .to_ascii_lowercase()
                    .contains("proxy-authorization"),
            "SOCKS5 credentials must never reach origin HTTP server: {origin_req2}"
        );
        socks_srv2.abort();

        // 3. IPv6 target (ATYP=0x04), IPv4-mapped IPv6 target (ATYP=0x01), server choosing NO_AUTH
        //    even when credentials were offered, and empty password (PLEN=0) with RFC 1929.
        let (socks_v6, cap_v6, srv_v6) = spawn_mock_socks5(
            SOCKS5_AUTH_NO_AUTH,
            None,
            vec![0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0],
            Some(backend_sock),
        )
        .await;
        let cfg_v6 = ProxyConfig {
            http_proxy: format!("socks5://alice:pw@{socks_v6}"),
            ..ProxyConfig::default()
        };
        query_range_with_options(
            "http://[2001:db8::1]:9091",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &cfg_v6,
        )
        .await
        .unwrap();
        let cv6 = cap_v6.lock().take().unwrap();
        assert_eq!(cv6.auth_creds, None);
        assert_eq!(cv6.atyp, SOCKS5_ATYP_IPV6);
        assert_eq!(
            cv6.target_host,
            "2001:db8::1"
                .parse::<std::net::Ipv6Addr>()
                .unwrap()
                .octets()
                .to_vec()
        );
        assert_eq!(cv6.target_port, 9091);
        srv_v6.abort();

        let (socks_mapped, cap_mapped, srv_mapped) = spawn_mock_socks5(
            SOCKS5_AUTH_USER_PASS,
            Some(("alice", "")),
            vec![0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0],
            Some(backend_sock),
        )
        .await;
        let cfg_mapped = ProxyConfig {
            http_proxy: format!("socks5://alice@{socks_mapped}"),
            ..ProxyConfig::default()
        };
        query_range_with_options(
            "http://[::ffff:10.1.2.3]:9092",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &cfg_mapped,
        )
        .await
        .unwrap();
        let cm = cap_mapped.lock().take().unwrap();
        assert_eq!(cm.auth_creds, Some(("alice".to_owned(), String::new())));
        assert_eq!(cm.atyp, SOCKS5_ATYP_IPV4);
        assert_eq!(cm.target_host, vec![10, 1, 2, 3]);
        assert_eq!(cm.target_port, 9092);
        srv_mapped.abort();
        backend_srv.abort();

        // 4. HTTPS routed via HTTPS_PROXY=socks5h:// with RFC 1929 auth + IPv6 BND.ADDR (ATYP=0x04)
        //    to a real TLS Prometheus backend.
        let cert = rcgen::generate_simple_self_signed(vec!["prom.test".to_owned()]).unwrap();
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

        let tls_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tls_backend_addr = tls_listener.local_addr().unwrap();
        let tls_srv = tokio::spawn(async move {
            let (sock, _) = tls_listener.accept().await.unwrap();
            let mut tls = acceptor.accept(sock).await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = tls.read(&mut buf).await;
            let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"via":"socks5-https"},"values":[[1700000000,"44.5"]]}]}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = tls.write_all(resp.as_bytes()).await;
            let _ = tls.flush().await;
            let _ = tls.shutdown().await;
        });

        let mut bnd_v6 = vec![0x05, 0x00, 0x00, 0x04];
        bnd_v6.extend_from_slice(&std::net::Ipv6Addr::LOCALHOST.octets());
        bnd_v6.extend_from_slice(&1080u16.to_be_bytes());
        let (socks_tls_addr, cap_tls, socks_tls_srv) = spawn_mock_socks5(
            SOCKS5_AUTH_USER_PASS,
            Some(("tlsuser", "tlspass")),
            bnd_v6,
            Some(tls_backend_addr),
        )
        .await;
        let https_cfg = ProxyConfig {
            https_proxy: format!("socks5h://tlsuser:tlspass@{socks_tls_addr}"),
            ..ProxyConfig::default()
        };
        let client_tls = build_tls_config(Some(cert_pem.as_bytes())).unwrap();
        let val_tls = query_range_with_options(
            "https://prom.test:9443",
            "up",
            &range,
            Duration::from_secs(5),
            Some(client_tls),
            &https_cfg,
        )
        .await
        .unwrap();
        assert!(matches!(val_tls, PromValue::Matrix(ref s) if s[0].values[0].value == 44.5));
        let ct = cap_tls.lock().take().unwrap();
        assert_eq!(ct.atyp, SOCKS5_ATYP_DOMAIN);
        assert_eq!(ct.target_host, b"prom.test");
        assert_eq!(ct.target_port, 9443);
        assert_eq!(
            ct.auth_creds,
            Some(("tlsuser".to_owned(), "tlspass".to_owned()))
        );
        socks_tls_srv.abort();
        tls_srv.abort();
    }

    #[tokio::test]
    async fn socks5_errors_validate_protocol_enforce_timeout_and_redact_credentials() {
        let range = PromQueryRange {
            start: gotime::unix(1_700_000_000, 0),
            end: gotime::unix(1_700_000_060, 0),
            step: Duration::from_secs(60),
        };

        // 1. Auth rejected by server (RFC 1929 status != 0): never leaks credentials.
        let (addr_bad_auth, _, srv_bad_auth) = spawn_mock_socks5(
            SOCKS5_AUTH_USER_PASS,
            Some(("expected", "other")),
            vec![0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0],
            None,
        )
        .await;
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://alice:s3cret@{addr_bad_auth}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_bad_auth.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {addr_bad_auth}->prom.test:9090: username/password authentication failed"
            )
        );
        assert!(!err.contains("alice") && !err.contains("s3cret"), "{err}");

        // 2. Server replies NO ACCEPTABLE METHODS (0xFF).
        let (addr_no_method, _, srv_no_method) =
            spawn_mock_socks5(SOCKS5_AUTH_NO_ACCEPTABLE, None, vec![], None).await;
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://alice:s3cret@{addr_no_method}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_no_method.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {addr_no_method}->prom.test:9090: no acceptable authentication methods"
            )
        );
        assert!(!err.contains("alice") && !err.contains("s3cret"), "{err}");

        // 3. Server picks unoffered username/password (0x02) when client has no credentials.
        let (addr_unoffered, _, srv_unoffered) =
            spawn_mock_socks5(SOCKS5_AUTH_USER_PASS, None, vec![], None).await;
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{addr_unoffered}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_unoffered.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {addr_unoffered}->prom.test:9090: unsupported authentication method 2"
            )
        );

        // 4. Empty username / >255-byte password rejected locally before wire write without leaking secret.
        let (addr_empty_user, _, srv_empty_user) =
            spawn_mock_socks5(SOCKS5_AUTH_USER_PASS, None, vec![], None).await;
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://:s3cret@{addr_empty_user}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_empty_user.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {addr_empty_user}->prom.test:9090: invalid username/password"
            )
        );
        assert!(!err.contains("s3cret"), "{err}");

        let long_pass = "p".repeat(256);
        let (addr_long_pass, _, srv_long_pass) =
            spawn_mock_socks5(SOCKS5_AUTH_USER_PASS, None, vec![], None).await;
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://alice:{long_pass}@{addr_long_pass}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_long_pass.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {addr_long_pass}->prom.test:9090: invalid username/password"
            )
        );
        assert!(!err.contains("alice") && !err.contains(&long_pass), "{err}");

        // 5. CONNECT reply failures (REP=5 connection refused, REP=9 unknown code), bad version, and non-zero RSV.
        let (addr_refused, _, srv_refused) = spawn_mock_socks5(
            SOCKS5_AUTH_NO_AUTH,
            None,
            vec![0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0],
            None,
        )
        .await;
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{addr_refused}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_refused.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {addr_refused}->prom.test:9090: unknown error connection refused"
            )
        );

        let (addr_rep9, _, srv_rep9) = spawn_mock_socks5(
            SOCKS5_AUTH_NO_AUTH,
            None,
            vec![0x05, 0x09, 0x00, 0x01, 0, 0, 0, 0, 0, 0],
            None,
        )
        .await;
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{addr_rep9}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_rep9.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {addr_rep9}->prom.test:9090: unknown error unknown code: 9"
            )
        );

        let (addr_ver4, _, srv_ver4) = spawn_mock_socks5(
            SOCKS5_AUTH_NO_AUTH,
            None,
            vec![0x04, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0],
            None,
        )
        .await;
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{addr_ver4}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_ver4.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {addr_ver4}->prom.test:9090: unexpected protocol version 4"
            )
        );

        let (addr_rsv, _, srv_rsv) = spawn_mock_socks5(
            SOCKS5_AUTH_NO_AUTH,
            None,
            vec![0x05, 0x00, 0x01, 0x01, 0, 0, 0, 0, 0, 0],
            None,
        )
        .await;
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{addr_rsv}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_rsv.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {addr_rsv}->prom.test:9090: non-zero reserved field"
            )
        );

        // 6. Target FQDN > 255 bytes rejected with Go wording.
        let long_host = format!("{}.test", "a".repeat(252));
        let (addr_fqdn, _, srv_fqdn) =
            spawn_mock_socks5(SOCKS5_AUTH_NO_AUTH, None, vec![], None).await;
        let err = query_range_with_options(
            &format!("http://{long_host}:9090"),
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{addr_fqdn}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        srv_fqdn.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://{long_host}:9090/api/v1/query_range\": socks connect tcp {addr_fqdn}->{long_host}:9090: FQDN too long"
            )
        );

        // 7. Unreachable SOCKS5 proxy uses Go `proxyconnect tcp: dial tcp <proxy>: ...` without leaking credentials.
        let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_proxy_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(5),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://alice:s3cret@{dead_proxy_addr}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": proxyconnect tcp: dial tcp {dead_proxy_addr}: connect: connection refused"
            )
        );
        assert!(!err.contains("alice") && !err.contains("s3cret"), "{err}");

        // 8. Hung SOCKS5 proxy honors query_range timeout.
        let hang_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hang_addr = hang_listener.local_addr().unwrap();
        let hang_srv = tokio::spawn(async move {
            let (_sock, _) = hang_listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_millis(150),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{hang_addr}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        hang_srv.abort();
        assert!(err.ends_with("context deadline exceeded"), "{err}");
    }

    #[tokio::test]
    async fn dial_and_io_errors_match_go_net_op_error_wording() {
        let range = PromQueryRange {
            start: gotime::unix(1_700_000_000, 0),
            end: gotime::unix(1_700_000_060, 0),
            step: Duration::from_secs(60),
        };
        let no_proxy = ProxyConfig::default();

        // 1. Direct closed port (IP literal and hostname `localhost`) -> exact Go resolved-IP `dial tcp <ip>:<port>: connect: connection refused`.
        let dead_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_ln.local_addr().unwrap();
        let dead_port = dead_addr.port();
        drop(dead_ln);
        let err = query_range_with_options(
            &format!("http://{dead_addr}"),
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &no_proxy,
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            format!(
                "Post \"http://{dead_addr}/api/v1/query_range\": dial tcp {dead_addr}: connect: connection refused"
            )
        );

        let expected_localhost = tokio::net::lookup_host(("localhost", dead_port))
            .await
            .unwrap()
            .next()
            .unwrap();
        let err = query_range_with_options(
            &format!("http://localhost:{dead_port}"),
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &no_proxy,
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            format!(
                "Post \"http://localhost:{dead_port}/api/v1/query_range\": dial tcp {expected_localhost}: connect: connection refused"
            )
        );

        // Proxy hostname (`localhost`) also formats the resolved IP in `proxyconnect tcp: dial tcp <ip>:<port>: ...`.
        for (target_url, cfg) in [
            (
                "http://prom.test:9090",
                ProxyConfig {
                    http_proxy: format!("http://localhost:{dead_port}"),
                    ..ProxyConfig::default()
                },
            ),
            (
                "https://prom.test:9090",
                ProxyConfig {
                    https_proxy: format!("https://localhost:{dead_port}"),
                    ..ProxyConfig::default()
                },
            ),
            (
                "http://prom.test:9090",
                ProxyConfig {
                    http_proxy: format!("socks5://localhost:{dead_port}"),
                    ..ProxyConfig::default()
                },
            ),
        ] {
            let err = query_range_with_options(
                target_url,
                "up",
                &range,
                Duration::from_secs(2),
                None,
                &cfg,
            )
            .await
            .unwrap_err()
            .to_string();
            assert_eq!(
                err,
                format!(
                    "Post \"{target_url}/api/v1/query_range\": proxyconnect tcp: dial tcp {expected_localhost}: connect: connection refused"
                )
            );
        }

        // 2. Direct unresolvable DNS -> Go `dial tcp: lookup <host>: no such host`.
        let err = query_range_with_options(
            "http://nohost-1491.invalid:9090",
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &no_proxy,
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            "Post \"http://nohost-1491.invalid:9090/api/v1/query_range\": dial tcp: lookup nohost-1491.invalid: no such host"
        );

        // Helper: server that reads client bytes, optionally writes a partial reply, then closes cleanly (FIN).
        async fn spawn_fin_server(
            reply: &'static [u8],
        ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
            let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = ln.local_addr().unwrap();
            let h = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = ln.accept().await else {
                        break;
                    };
                    tokio::spawn(async move {
                        let mut buf = [0u8; 4096];
                        let _ =
                            tokio::time::timeout(Duration::from_millis(200), sock.read(&mut buf))
                                .await;
                        if !reply.is_empty() {
                            let _ = sock.write_all(reply).await;
                            let _ = sock.flush().await;
                        }
                        let _ = sock.shutdown().await;
                    });
                }
            });
            (addr, h)
        }

        // Helper: server that reads client bytes and resets connection (SO_LINGER=0 -> TCP RST).
        async fn spawn_rst_server() -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
            let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = ln.local_addr().unwrap();
            let h = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = ln.accept().await else {
                        break;
                    };
                    tokio::spawn(async move {
                        let mut buf = [0u8; 4096];
                        let _ =
                            tokio::time::timeout(Duration::from_millis(200), sock.read(&mut buf))
                                .await;
                        let _ = sock.set_zero_linger();
                        drop(sock);
                    });
                }
            });
            (addr, h)
        }

        let (fin0_addr, fin0_h) = spawn_fin_server(b"").await;
        let (trunc_addr, trunc_h) =
            spawn_fin_server(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhello").await;
        let (socks_partial_addr, socks_partial_h) = spawn_fin_server(&[SOCKS5_VERSION]).await;
        let (rst_addr, rst_h) = spawn_rst_server().await;

        // 3. Direct clean FIN -> EOF; truncated body -> bare `unexpected EOF` (client_golang reads body after client.Do);
        //    pre-header RST -> `Post "...": read tcp ...`; mid-body RST -> bare `read tcp ...`.
        let err = query_range_with_options(
            &format!("http://{fin0_addr}"),
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &no_proxy,
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            format!("Post \"http://{fin0_addr}/api/v1/query_range\": EOF")
        );

        let err = query_range_with_options(
            &format!("http://{trunc_addr}"),
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &no_proxy,
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(err, "unexpected EOF");

        let body_rst_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let body_rst_addr = body_rst_ln.local_addr().unwrap();
        let body_rst_h = tokio::spawn(async move {
            let Ok((mut sock, _)) = body_rst_ln.accept().await else {
                return;
            };
            let mut buf = [0u8; 4096];
            let _ = tokio::time::timeout(Duration::from_millis(200), sock.read(&mut buf)).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhello")
                .await;
            let _ = sock.flush().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            let _ = sock.set_zero_linger();
            drop(sock);
        });
        let err = query_range_with_options(
            &format!("http://{body_rst_addr}"),
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &no_proxy,
        )
        .await
        .unwrap_err()
        .to_string();
        body_rst_h.abort();
        assert!(
            err.starts_with("read tcp 127.0.0.1:")
                && err.ends_with(&format!(
                    "->{body_rst_addr}: read: connection reset by peer"
                )),
            "{err}"
        );

        // Header-phase timeout carries `Post "<url>": context deadline exceeded`; body-phase
        // timeout (headers already received) is bare `context deadline exceeded` (Go client_golang).
        let hang_hdr_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hang_hdr_addr = hang_hdr_ln.local_addr().unwrap();
        let hang_hdr_h = tokio::spawn(async move {
            let Ok((mut sock, _)) = hang_hdr_ln.accept().await else {
                return;
            };
            let mut buf = [0u8; 4096];
            let _ = tokio::time::timeout(Duration::from_millis(200), sock.read(&mut buf)).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let err = query_range_with_options(
            &format!("http://{hang_hdr_addr}"),
            "up",
            &range,
            Duration::from_millis(120),
            None,
            &no_proxy,
        )
        .await
        .unwrap_err()
        .to_string();
        hang_hdr_h.abort();
        assert_eq!(
            err,
            format!(
                "Post \"http://{hang_hdr_addr}/api/v1/query_range\": context deadline exceeded"
            )
        );

        let hang_body_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hang_body_addr = hang_body_ln.local_addr().unwrap();
        let hang_body_h = tokio::spawn(async move {
            let Ok((mut sock, _)) = hang_body_ln.accept().await else {
                return;
            };
            let mut buf = [0u8; 4096];
            let _ = tokio::time::timeout(Duration::from_millis(200), sock.read(&mut buf)).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhello")
                .await;
            let _ = sock.flush().await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let err = query_range_with_options(
            &format!("http://{hang_body_addr}"),
            "up",
            &range,
            Duration::from_millis(120),
            None,
            &no_proxy,
        )
        .await
        .unwrap_err()
        .to_string();
        hang_body_h.abort();
        assert_eq!(err, "context deadline exceeded");

        let err = query_range_with_options(
            &format!("http://{rst_addr}"),
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &no_proxy,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.starts_with(&format!(
                "Post \"http://{rst_addr}/api/v1/query_range\": read tcp 127.0.0.1:"
            )) && err.ends_with(&format!("->{rst_addr}: read: connection reset by peer")),
            "{err}"
        );

        // 4. HTTP/HTTPS/SOCKS5 proxy closed port -> `proxyconnect tcp: dial tcp <proxy>: connect: connection refused`.
        for (target_url, cfg) in [
            (
                "http://prom.test:9090",
                ProxyConfig {
                    http_proxy: format!("http://{dead_addr}"),
                    ..ProxyConfig::default()
                },
            ),
            (
                "https://prom.test:9090",
                ProxyConfig {
                    https_proxy: format!("http://{dead_addr}"),
                    ..ProxyConfig::default()
                },
            ),
            (
                "http://prom.test:9090",
                ProxyConfig {
                    http_proxy: format!("https://{dead_addr}"),
                    ..ProxyConfig::default()
                },
            ),
            (
                "https://prom.test:9090",
                ProxyConfig {
                    https_proxy: format!("https://{dead_addr}"),
                    ..ProxyConfig::default()
                },
            ),
            (
                "http://prom.test:9090",
                ProxyConfig {
                    http_proxy: format!("socks5://{dead_addr}"),
                    ..ProxyConfig::default()
                },
            ),
        ] {
            let err = query_range_with_options(
                target_url,
                "up",
                &range,
                Duration::from_secs(2),
                None,
                &cfg,
            )
            .await
            .unwrap_err()
            .to_string();
            assert_eq!(
                err,
                format!(
                    "Post \"{target_url}/api/v1/query_range\": proxyconnect tcp: dial tcp {dead_addr}: connect: connection refused"
                )
            );
        }

        // 5. HTTPS proxy TLS clean FIN -> `proxyconnect tcp: EOF`.
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &ProxyConfig {
                http_proxy: format!("https://{fin0_addr}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            "Post \"http://prom.test:9090/api/v1/query_range\": proxyconnect tcp: EOF"
        );

        // 6. HTTP proxy CONNECT clean FIN -> `unexpected EOF`; RST -> `read tcp ...: read: connection reset by peer`.
        let err = query_range_with_options(
            "https://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &ProxyConfig {
                https_proxy: format!("http://{fin0_addr}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            "Post \"https://prom.test:9090/api/v1/query_range\": unexpected EOF"
        );

        let err = query_range_with_options(
            "https://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &ProxyConfig {
                https_proxy: format!("http://{rst_addr}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.starts_with(
                "Post \"https://prom.test:9090/api/v1/query_range\": read tcp 127.0.0.1:"
            ) && err.ends_with(&format!("->{rst_addr}: read: connection reset by peer")),
            "{err}"
        );

        // 7. SOCKS5 DNS failure, clean FIN (0 bytes -> EOF), partial FIN (1 byte -> unexpected EOF), and RST.
        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &ProxyConfig {
                http_proxy: "socks5://nohost-1491.invalid:1080".to_owned(),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            "Post \"http://prom.test:9090/api/v1/query_range\": proxyconnect tcp: dial tcp: lookup nohost-1491.invalid: no such host"
        );

        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{fin0_addr}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {fin0_addr}->prom.test:9090: EOF"
            )
        );

        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{socks_partial_addr}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {socks_partial_addr}->prom.test:9090: unexpected EOF"
            )
        );

        let err = query_range_with_options(
            "http://prom.test:9090",
            "up",
            &range,
            Duration::from_secs(2),
            None,
            &ProxyConfig {
                http_proxy: format!("socks5://{rst_addr}"),
                ..ProxyConfig::default()
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.starts_with(&format!(
                "Post \"http://prom.test:9090/api/v1/query_range\": socks connect tcp {rst_addr}->prom.test:9090: read tcp 127.0.0.1:"
            )) && err.ends_with(&format!("->{rst_addr}: read: connection reset by peer")),
            "{err}"
        );

        fin0_h.abort();
        trunc_h.abort();
        socks_partial_h.abort();
        rst_h.abort();
    }
}
