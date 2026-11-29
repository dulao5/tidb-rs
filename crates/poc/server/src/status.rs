//! The status port (Go TiDB's `--status`), reduced to what monitoring needs:
//!
//! - `GET /metrics`: Prometheus text exposition of every metric (`tidb_metrics::gather_text`).
//! - `GET /status`: `{"connections":N,"version":"...","git_hash":"..."}` like Go's
//!   `/status` (without Go's `status.init_stats_percentage`: there are no statistics here), or HTTP
//!   `500 Internal Server Error` with an empty body while L2/L4 node refusal is active.
//!
//! Every other path answers `404 page not found` (Go's `http.NotFound` text). The listener
//! speaks HTTP/1.1 and HTTP/2 (prior knowledge). HTTP/2 requests with a gRPC content type go
//! to `rpc` (Go's cmux splits the port the same way): the TiDB coprocessor and diagnostics
//! services that Go TiDB calls on every node's status port (issue #161,
//! `docs/adr/0006-metrics.md`).

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::Future;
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
use tokio::net::TcpListener;
use tokio::task::JoinSet;

/// Async callback invoked by `POST /labels` to publish updated labels to etcd.
pub type LabelUpdater = Arc<
    dyn Fn(BTreeMap<String, String>) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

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
    /// Shared rolling-upgrade guard checked by `GET /status` (`#589 Option A`).
    pub upgrade_guard: Option<Arc<tidb_domain::UpgradeGuard>>,
    /// Shared health flag (`false` during graceful shutdown causes `GET /status` to return HTTP 500,
    /// matching Go `http_status.go:590-593` and coordinating with `tidb-server`'s `COM_PING` 1053).
    pub health: Arc<AtomicBool>,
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
            .finish()
    }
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
        let peer_ip = peer.ip().to_string();
        conns.spawn_on(
            async move {
                let service = service_fn(move |req| {
                    let info = Arc::clone(&info);
                    let peer_ip = peer_ip.clone();
                    async move {
                        let resp = if crate::rpc::is_grpc(&req) {
                            crate::rpc::serve(req, info.session_mgr.as_deref(), &peer_ip).await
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

async fn handle(req: Request<Incoming>, info: &StatusInfo) -> Response<Body> {
    match (req.method(), req.uri().path()) {
        (_, "/metrics") => response(
            StatusCode::OK,
            tidb_metrics::encode::CONTENT_TYPE,
            tidb_metrics::gather_text(),
        ),
        (_, "/status") => {
            if !info.health.load(Ordering::SeqCst)
                || info.upgrade_guard.as_ref().is_some_and(|g| g.is_refused())
            {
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
        (&Method::POST, "/settings") => handle_settings(req).await,
        _ => response(
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            "404 page not found\n".to_owned(),
        ),
    }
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
        tidb_base::config::update_global_config(|c| c.labels = Some(labels_for_cfg));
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

/// A response body: one data frame, then optional trailers (gRPC's status).
// glue: Go's net/http and grpc-go write bodies and trailers directly.
#[derive(Debug, Default)]
pub(crate) struct Body {
    data: Option<Bytes>,
    trailers: Option<HeaderMap>,
}

impl Body {
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    pub(crate) fn full(data: Bytes) -> Self {
        Self {
            data: Some(data).filter(|d| !d.is_empty()),
            trailers: None,
        }
    }

    pub(crate) fn with_trailers(data: Bytes, trailers: HeaderMap) -> Self {
        Self {
            trailers: Some(trailers),
            ..Self::full(data)
        }
    }
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let this = self.get_mut();
        let frame = match this.data.take() {
            Some(d) => Some(Frame::data(d)),
            None => this.trailers.take().map(Frame::trailers),
        };
        Poll::Ready(frame.map(Ok))
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_none() && self.trailers.is_none()
    }

    fn size_hint(&self) -> SizeHint {
        let len = self.data.as_ref().map_or(0, |d| d.len() as u64);
        if self.trailers.is_some() {
            // No content-length on a gRPC message stream.
            let mut hint = SizeHint::new();
            hint.set_lower(len);
            hint
        } else {
            SizeHint::with_exact(len)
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

        for path in ["/", "/config", "/info", "/metrics/x"] {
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

        // server_info: one empty response; search_log: an empty stream.
        let (_, messages, trailers) = grpc_call(addr, crate::rpc::SERVER_INFO, &[8, 1]).await;
        assert_eq!(trailers.unwrap()["grpc-status"], "0");
        assert_eq!(messages, vec![Vec::<u8>::new()]);
        let (_, messages, trailers) = grpc_call(addr, crate::rpc::SEARCH_LOG, &[8, 1, 16, 2]).await;
        assert_eq!(trailers.unwrap()["grpc-status"], "0");
        assert!(messages.is_empty());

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
        use std::time::{Duration, Instant};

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

        // Block BOTH data-plane worker threads 100%.
        let stop_spin = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(3));
        let mut hogs = Vec::new();
        for _ in 0..2 {
            let stop = Arc::clone(&stop_spin);
            let b = Arc::clone(&barrier);
            hogs.push(data_rt.pool().spawn_connection("cpu-hog", async move {
                b.wait();
                while !stop.load(Ordering::Relaxed) {
                    std::hint::spin_loop();
                }
            }));
        }
        barrier.wait();

        // Hit /status and /metrics from an independent client runtime while ExecPool is frozen.
        let client_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let max_latency = client_rt.block_on(async {
            let mut worst = Duration::ZERO;
            for path in ["/status", "/metrics", "/status", "/metrics", "/status"] {
                let t0 = Instant::now();
                let resp = tokio::time::timeout(Duration::from_secs(2), get(addr, path))
                    .await
                    .expect("status endpoint must not stall under blocked ExecPool");
                let elapsed = t0.elapsed();
                assert!(resp.starts_with("HTTP/1.1 200 OK"), "{path}: {resp}");
                if elapsed > worst {
                    worst = elapsed;
                }
            }
            worst
        });

        stop_spin.store(true, Ordering::Relaxed);
        for h in hogs {
            let _ = data_rt.block_on(h);
        }
        assert!(
            max_latency < Duration::from_millis(50),
            "status server latency exceeded 50ms under blocked ExecPool: {max_latency:?}"
        );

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
        assert_eq!(serve_t, "tidb-rs-ctrl");
        assert_eq!(eq_t, "tidb-rs-ctrl");
        assert_eq!(sml_t, "tidb-rs-ctrl");

        ctrl_rt.shutdown_timeout(Duration::from_secs(2));
        drop(data_rt);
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
}
