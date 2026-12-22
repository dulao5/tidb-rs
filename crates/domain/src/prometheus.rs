//! Lightweight async Prometheus HTTP API v1 `/api/v1/query_range` client (`D12.15` Slice P3).
//!
//! Mirrors `github.com/prometheus/client_golang/api/prometheus/v1` `QueryRange`:
//! - Sends `POST <addr>/api/v1/query_range` with `Content-Type: application/x-www-form-urlencoded`
//!   (`query`, `start`, `end`, `step`), falling back to `GET <addr>/api/v1/query_range?...` when
//!   the server responds with HTTP `405 Method Not Allowed`.
//! - Decodes Prometheus JSON matrix envelopes (`{"status":"success","data":{"resultType":"matrix",...}}`),
//!   including `"NaN"`, `"+Inf"`, `"-Inf"`, and Prometheus API errors (`status == "error"` or non-2xx
//!   HTTP status codes mapped to [`PromQueryError::Api`] so callers match Go `promv1.Error` formatting).
//! - Built over `tokio::net::TcpStream` with zero extra crate dependencies.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::Deserialize;
use tidb_base::gostd::strconv::format_float;
use tidb_base::gostd::time as gotime;
use tidb_base::{Error, errors};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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

/// Executes Prometheus HTTP API v1 `/api/v1/query_range` (`POST` first, falling back to `GET` on
/// HTTP `405 Method Not Allowed`).
// glue: Prometheus client_golang v1API.QueryRange (POST-first with 405 GET fallback)
pub async fn query_range(
    prometheus_addr: &str,
    query: &str,
    range: &PromQueryRange,
    timeout: Duration,
) -> Result<PromValue, PromQueryError> {
    let (host_port, base_path) = parse_http_base(prometheus_addr)?;
    let path = if base_path == "/" {
        "/api/v1/query_range".to_owned()
    } else {
        format!("{}/api/v1/query_range", base_path.trim_end_matches('/'))
    };
    let form = format!(
        "end={}&query={}&start={}&step={}",
        url_query_escape(&format_prom_time(&range.end)),
        url_query_escape(query),
        url_query_escape(&format_prom_time(&range.start)),
        url_query_escape(&format_prom_step(range.step)),
    );

    let deadline = tokio::time::Instant::now() + timeout;
    let post_req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{form}",
        form.len()
    );
    let (mut status, mut body) =
        send_http_request(&host_port, post_req.as_bytes(), deadline).await?;
    if status == 405 || status == 501 {
        let get_req =
            format!("GET {path}?{form} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n");
        let fallback = send_http_request(&host_port, get_req.as_bytes(), deadline).await?;
        status = fallback.0;
        body = fallback.1;
    }

    parse_prom_response(status, &body)
}

// glue: parse http://host:port[/prefix]
fn parse_http_base(addr: &str) -> Result<(String, String), PromQueryError> {
    let trimmed = addr.trim();
    if trimmed
        .bytes()
        .any(|b| b == b'\r' || b == b'\n' || b.is_ascii_whitespace())
    {
        return Err(PromQueryError::Transport(errors::new(format!(
            "invalid whitespace or control character in Prometheus address: {addr}"
        ))));
    }
    let stripped = trimmed.strip_prefix("http://").ok_or_else(|| {
        PromQueryError::Transport(errors::new(format!("unsupported URL scheme: {addr}")))
    })?;
    let (host_port, path) = match stripped.find('/') {
        Some(idx) => (&stripped[..idx], &stripped[idx..]),
        None => (stripped, "/"),
    };
    if host_port.is_empty()
        || host_port.contains('?')
        || host_port.contains('#')
        || host_port.contains('@')
    {
        return Err(PromQueryError::Transport(errors::new(format!(
            "invalid host in Prometheus address: {addr}"
        ))));
    }
    let clean_path = path.split(['?', '#']).next().unwrap_or("/");
    Ok((host_port.to_owned(), clean_path.to_owned()))
}

// glue: single HTTP/1.1 request/response over tokio::net::TcpStream with overall deadline
async fn send_http_request(
    host_port: &str,
    request_bytes: &[u8],
    deadline: tokio::time::Instant,
) -> Result<(u16, String), PromQueryError> {
    let io_fut = async {
        let mut stream = tokio::net::TcpStream::connect(host_port)
            .await
            .map_err(|e| PromQueryError::Transport(errors::new(e.to_string())))?;
        stream
            .write_all(request_bytes)
            .await
            .map_err(|e| PromQueryError::Transport(errors::new(e.to_string())))?;
        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .await
            .map_err(|e| PromQueryError::Transport(errors::new(e.to_string())))?;
        parse_http_response(&raw)
    };
    tokio::time::timeout_at(deadline, io_fut)
        .await
        .map_err(|_| PromQueryError::Transport(errors::new("context deadline exceeded")))?
}

// glue: minimal HTTP/1.1 status + header + chunked body parser
fn parse_http_response(raw: &[u8]) -> Result<(u16, String), PromQueryError> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| PromQueryError::Transport(errors::new("malformed HTTP response")))?;
    let header_text = String::from_utf8_lossy(&raw[..header_end]);
    let status_line = header_text.lines().next().unwrap_or("");
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| {
            PromQueryError::Transport(errors::new(format!(
                "invalid HTTP status line: {status_line}"
            )))
        })?;
    let body_bytes = &raw[header_end + 4..];
    let is_chunked = header_text.lines().skip(1).any(|line| {
        if let Some((k, v)) = line.split_once(':') {
            k.trim().eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
        } else {
            false
        }
    });
    let body = if is_chunked {
        decode_chunked_body(body_bytes).map_err(PromQueryError::Transport)?
    } else {
        String::from_utf8_lossy(body_bytes).into_owned()
    };
    Ok((status_code, body))
}

// glue: minimal HTTP/1.1 chunked transfer-encoding decoder
fn decode_chunked_body(mut input: &[u8]) -> Result<String, Error> {
    let mut out = Vec::new();
    let mut saw_terminator = false;
    while !input.is_empty() {
        let Some(crlf) = input.windows(2).position(|w| w == b"\r\n") else {
            return Err(errors::new("truncated chunked HTTP size line"));
        };
        let size_line = std::str::from_utf8(&input[..crlf])
            .map_err(|e| errors::new(e.to_string()))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        if size_line.is_empty() || !size_line.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(errors::new(format!("invalid chunk size: {size_line}")));
        }
        let size = usize::from_str_radix(size_line, 16)
            .map_err(|e| errors::new(format!("invalid chunk size: {e}")))?;
        input = &input[crlf + 2..];
        if size == 0 {
            saw_terminator = true;
            break;
        }
        if input.len() < size + 2 || &input[size..size + 2] != b"\r\n" {
            return Err(errors::new("truncated chunked HTTP body"));
        }
        out.extend_from_slice(&input[..size]);
        input = &input[size + 2..];
    }
    if !saw_terminator {
        return Err(errors::new("missing terminating 0 chunk in HTTP body"));
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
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
    use tokio::net::TcpListener;

    async fn spawn_mock_prom(
        handler: impl Fn(String) -> String + Send + Sync + 'static,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let handler = std::sync::Arc::new(handler);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let handler = std::sync::Arc::clone(&handler);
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
        let seen_req = std::sync::Arc::new(parking_lot::Mutex::new(String::new()));
        let seen_c = std::sync::Arc::clone(&seen_req);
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
        let methods = std::sync::Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let methods_c = std::sync::Arc::clone(&methods);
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

        // Strict URL & chunked body validation.
        assert!(parse_http_base("http://127.0.0.1:9090\r\nX-Inject: 1").is_err());
        assert!(decode_chunked_body(b"4\r\nabcd\r\n").is_err());
        assert!(decode_chunked_body(b"+4\r\nabcd\r\n0\r\n\r\n").is_err());
    }
}
