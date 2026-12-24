//! The gRPC services Go TiDB serves on its status port (`pkg/server/rpc_server.go`), reduced to
//! what other TiDB nodes call on a tidb-rs node, so that they get an answer instead of a retry.
//!
//! Go TiDB lists every node of `/tidb/server/info` and calls `ip:status_port` (issue #161):
//! - `tikvpb.Tikv/Coprocessor` with a TiDB-store DAG request (`buildTiDBMemCopTasks`):
//!   the `CLUSTER_*` memory tables, and the `FLUSH STATS_DELTA ... CLUSTER` broadcast that
//!   every `ANALYZE` sends first (`flushStatsDeltaForAnalyze`). client-go retries any
//!   transport error of a TiDB-store request (an `Unimplemented` status included) with
//!   `tikvRPC` backoff until the 40 s budget runs out, so these must be answered.
//! - `diagnosticspb.Diagnostics/server_info` (`cluster_load`, `cluster_hardware`,
//!   `cluster_systeminfo`) and `/search_log` (`cluster_log`): plain gRPC calls without
//!   backoff, which add a warning on an error.
//!
//! The answers:
//! - Coprocessor: Go's `CoprocessorDAGHandler` with executors that produce no rows. A
//!   `FLUSH STATS_DELTA` broadcast succeeds (this node writes nothing, so it has no stats
//!   delta to flush); a memory-table scan returns an empty `SelectResponse` in the requested
//!   encode type, so Go merges zero rows from this node. Anything else gets Go's
//!   `other_error`, which client-go reports at once without backoff
//!   (`copIteratorWorker.handleCopResponse`).
//! - Diagnostics: delegates `server_info` and `search_log` to
//!   `tidb_server::diagnostics::DiagnosticsServer` (`crates/server/src/diagnostics.rs`),
//!   serving live host load/hardware/sysctl metrics and log search streams matching Go `sysutil`.
//! - TopSQL PubSub: serves `/tipb.TopSQLPubSub/Subscribe` via
//!   `tidb_observe::topsql::register_pub_sub_server()`, streaming `DataRecords`, `SQLMetas`,
//!   and `PlanMetas` to `ng-monitoring` over HTTP/2 server-streaming gRPC (D14.3).
//! - Other methods: `Unimplemented`, as grpc-go answers an unknown method. Go also serves
//!   `CoprocessorStream`, `BatchCommands` (client-go batches only to TiKV), and
//!   `ReportMPPTaskStatus` (TiFlash reports to the coordinating TiDB, never this node).
//!
//! There is no gRPC server stack here: the requests arrive in the status server's hyper
//! service (Go uses cmux on one port the same way), and the few kvproto messages are declared
//! below with their kvproto field tags. tipb comes from the `tipb` crate.
//!
//! go-file: pkg/server/rpc_server.go
//! go-file: pkg/executor/coprocessor.go
//! go-file: pkg/planner/core/pb_to_plan.go

use std::io::Read as _;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use http_body_util::BodyExt;
use http_body_util::Limited;
use hyper::HeaderMap;
use hyper::Request;
use hyper::Response;
use hyper::StatusCode;
use hyper::Version;
use hyper::body::Incoming;
use hyper::header::CONTENT_TYPE;
use hyper::header::HeaderValue;
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::TokioIo;
use prost::Message as _;
use protobuf::Message as _;
use tidb_planner::core::common_plans::SimpleKillStmt;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::SessionManager;
use tipb::DagRequest;
use tipb::ExecType;
use tipb::Executor;
use tipb::ExecutorExecutionSummary;
use tipb::SelectResponse;

use crate::status::Body;

pub(crate) const COPROCESSOR: &str = "/tikvpb.Tikv/Coprocessor";
pub(crate) const SERVER_INFO: &str = "/diagnosticspb.Diagnostics/server_info";
pub(crate) const SEARCH_LOG: &str = "/diagnosticspb.Diagnostics/search_log";
pub(crate) const TOPSQL_PUBSUB_SUBSCRIBE: &str = "/tipb.TopSQLPubSub/Subscribe";

/// `kv.ReqTypeDAG` (`pkg/kv/kv.go`).
const REQ_TYPE_DAG: i64 = 103;

/// grpc-go's default `MaxRecvMsgSize` (4 MiB); Go TiDB's status server keeps it.
const MAX_RECV_MSG_SIZE: usize = 4 << 20;

/// The request header naming the message compression (gRPC over HTTP/2).
const GRPC_ENCODING: &str = "grpc-encoding";

/// The request message encodings grpc-go's server decodes in Go TiDB: identity, and gzip
/// (registered by client-go's import of `encoding/gzip`). client-go compresses every request
/// with gzip, those to TiDB status ports included, when `tikv-client.grpc-compression-type`
/// is `"gzip"` (`internal/client/client.go`, `grpc.UseCompressor`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Encoding {
    Identity,
    Gzip,
}

/// Unix seconds of the last warning about an unimplemented `tikvpb.Tikv` method.
static LAST_UNIMPLEMENTED_WARN: AtomicU64 = AtomicU64::new(0);

/// A `tikvpb.Tikv` method that is not served here: another TiDB node called it, so a Go
/// caller exists that this port does not answer. Warned at most once a minute.
// glue: grpc-go answers unknown methods silently; tidb-rs serves a subset of Go's methods.
fn warn_unimplemented_tikv(path: &str) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let last = LAST_UNIMPLEMENTED_WARN.load(Ordering::Relaxed);
    if now >= last + 60
        && LAST_UNIMPLEMENTED_WARN
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        tidb_base::log_warn!(
            "status port: unimplemented tikvpb.Tikv method called (logged at most once a minute)",
            "path" => path,
        );
    } else {
        tidb_base::log_debug!("status port: unimplemented gRPC method", "path" => path);
    }
}

/// kvproto `kvrpcpb.Context` (empty header; Go TiDB's `copHandlerCtx` dereferences `req.Context`).
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct CopContext {}

/// kvproto `coprocessor.Request`: the fields read here (prost skips the others).
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct CopRequest {
    #[prost(message, optional, tag = "1")]
    pub context: Option<CopContext>,
    #[prost(int64, tag = "2")]
    pub tp: i64,
    #[prost(bytes = "vec", tag = "3")]
    pub data: Vec<u8>,
}

/// kvproto `coprocessor.Response`: the fields Go's TiDB handler sets.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct CopResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub data: Vec<u8>,
    #[prost(string, tag = "4")]
    pub other_error: String,
}

/// kvproto `diagnosticspb.ServerInfoRequest`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ServerInfoRequest {
    #[prost(int32, tag = "1")]
    pub tp: i32,
}

/// kvproto `diagnosticspb.ServerInfoPair`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ServerInfoPair {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

/// kvproto `diagnosticspb.ServerInfoItem`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ServerInfoItem {
    #[prost(string, tag = "1")]
    pub tp: String,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(message, repeated, tag = "3")]
    pub pairs: Vec<ServerInfoPair>,
}

/// kvproto `diagnosticspb.ServerInfoResponse`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ServerInfoResponse {
    #[prost(message, repeated, tag = "1")]
    pub items: Vec<ServerInfoItem>,
}

/// kvproto `diagnosticspb.SearchLogRequest`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SearchLogRequest {
    #[prost(int64, tag = "1")]
    pub start_time: i64,
    #[prost(int64, tag = "2")]
    pub end_time: i64,
    #[prost(int32, repeated, tag = "3")]
    pub levels: Vec<i32>,
    #[prost(string, repeated, tag = "4")]
    pub patterns: Vec<String>,
    #[prost(int32, tag = "5")]
    pub target: i32,
}

/// kvproto `diagnosticspb.LogMessage`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct LogMessage {
    #[prost(int64, tag = "1")]
    pub time: i64,
    #[prost(int32, tag = "2")]
    pub level: i32,
    #[prost(string, tag = "3")]
    pub message: String,
}

/// kvproto `diagnosticspb.SearchLogResponse`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SearchLogResponse {
    #[prost(message, repeated, tag = "1")]
    pub messages: Vec<LogMessage>,
}

/// gRPC status codes used here (`google.golang.org/grpc/codes`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Code {
    Canceled = 1,
    Unknown = 2,
    DeadlineExceeded = 4,
    ResourceExhausted = 8,
    Unimplemented = 12,
    Internal = 13,
}

// glue: cmux's HTTP/2 + `content-type: application/grpc` matcher (pkg/server/server.go
// startStatusServerAndRPCServer), applied inside the one hyper service.
pub(crate) fn is_grpc<B>(req: &Request<B>) -> bool {
    req.version() == Version::HTTP_2
        && req
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("application/grpc"))
}

// glue: grpc-go's unary/server-streaming dispatch for the four methods served here.
pub(crate) async fn serve(
    req: Request<Incoming>,
    session_mgr: Option<&ServerSessionManager>,
    log_file: &str,
    cop_server: Option<&tidb_server::coprocessor::CoprocessorServer>,
    source_addr: &str,
) -> Response<Body> {
    serve_with_topsql(req, session_mgr, log_file, cop_server, source_addr, None).await
}

// glue: injectable TopSqlPubSubService entrypoint for tests and status-port dispatch
pub(crate) async fn serve_with_topsql(
    req: Request<Incoming>,
    session_mgr: Option<&ServerSessionManager>,
    log_file: &str,
    cop_server: Option<&tidb_server::coprocessor::CoprocessorServer>,
    source_addr: &str,
    topsql_pubsub: Option<&tidb_observe::topsql::reporter::TopSqlPubSubService>,
) -> Response<Body> {
    let path = req.uri().path().to_owned();
    if !matches!(
        path.as_str(),
        COPROCESSOR | SERVER_INFO | SEARCH_LOG | TOPSQL_PUBSUB_SUBSCRIBE
    ) {
        if path.starts_with("/tikvpb.Tikv/") {
            warn_unimplemented_tikv(&path);
        } else {
            tidb_base::log_debug!("status port: unimplemented gRPC method", "path" => path.as_str());
        }
        return status_only(Code::Unimplemented, &unknown_method(&path));
    }
    // grpc-go processUnaryRPC / processStreamingRPC: an unknown request encoding is refused
    // before the message is read.
    let encoding = match req.headers().get(GRPC_ENCODING).map(|v| v.to_str()) {
        None => Encoding::Identity,
        Some(Ok("identity")) => Encoding::Identity,
        Some(Ok("gzip")) => Encoding::Gzip,
        Some(v) => {
            let name = v.map_or_else(|_| "<non-ascii>".to_owned(), str::to_owned);
            return status_only(
                Code::Unimplemented,
                &format!("grpc: Decompressor is not installed for grpc-encoding {name:?}"),
            );
        }
    };
    let body = match Limited::new(req.into_body(), MAX_RECV_MSG_SIZE + 5)
        .collect()
        .await
    {
        Ok(b) => b.to_bytes(),
        Err(e) if e.is::<http_body_util::LengthLimitError>() => {
            return status_only(
                Code::ResourceExhausted,
                &format!("grpc: received message larger than max ({MAX_RECV_MSG_SIZE})"),
            );
        }
        Err(e) => return status_only(Code::Internal, &format!("grpc: {e}")),
    };
    let msg = match unframe(&body, encoding) {
        Ok(m) => m,
        Err((code, e)) => return status_only(code, &e),
    };
    let unmarshal_error = |e: prost::DecodeError| {
        status_only(
            Code::Internal,
            &format!("grpc: error unmarshalling request: {e}"),
        )
    };
    match path.as_str() {
        COPROCESSOR => match CopRequest::decode(msg) {
            Ok(r) => {
                let resp = coprocessor_with_handler(&r, session_mgr, cop_server, source_addr).await;
                tidb_base::log_debug!(
                    "status port: coprocessor",
                    "tp" => r.tp,
                    "other_error" => resp.other_error.as_str(),
                );
                reply(&[resp.encode_to_vec()])
            }
            Err(e) => unmarshal_error(e),
        },
        SERVER_INFO => match ServerInfoRequest::decode(msg) {
            Ok(r) => {
                tidb_base::log_debug!(
                    "status port: diagnostics server_info",
                    "tp" => i64::from(r.tp),
                );
                let resp = server_info(&r).await;
                reply(&[resp.encode_to_vec()])
            }
            Err(e) => unmarshal_error(e),
        },
        TOPSQL_PUBSUB_SUBSCRIBE => match protobuf::parse_from_bytes::<tipb::TopSqlSubRequest>(&msg)
        {
            Ok(r) => {
                tidb_base::log_debug!("status port: topsql pubsub subscribe");
                let (msg_tx, msg_rx) = tokio::sync::mpsc::channel::<
                    tidb_observe::topsql::reporter::PubSubMessage,
                >(TOPSQL_STREAM_CAPACITY);
                let owned_svc;
                let svc = match topsql_pubsub {
                    Some(s) => s,
                    None => {
                        owned_svc = tidb_observe::topsql::register_pub_sub_server();
                        &owned_svc
                    }
                };
                match svc.start_subscription(&r, msg_tx) {
                    Ok(sub) => start_topsql_pubsub_stream(sub, msg_rx),
                    Err(tidb_observe::topsql::reporter::PubSubSubscribeError::RegisterFailed(
                        e,
                    )) => status_only(Code::Unknown, &e),
                    Err(tidb_observe::topsql::reporter::PubSubSubscribeError::DeadlineExceeded) => {
                        status_only(Code::DeadlineExceeded, "deadline exceeded")
                    }
                    Err(tidb_observe::topsql::reporter::PubSubSubscribeError::Canceled(e)) => {
                        status_only(Code::Canceled, &e)
                    }
                }
            }
            Err(e) => status_only(
                Code::Internal,
                &format!("grpc: error unmarshalling request: {e}"),
            ),
        },
        _ => match SearchLogRequest::decode(msg) {
            Ok(r) => {
                tidb_base::log_debug!(
                    "status port: diagnostics search_log",
                    "start_time" => r.start_time,
                    "end_time" => r.end_time,
                );
                let log_path = log_file.to_owned();
                let prepared = tokio::task::spawn_blocking(move || {
                    let srv = tidb_server::diagnostics::DiagnosticsServer::new(log_path);
                    srv.prepare_search_log(r.start_time, r.end_time, &r.levels, &r.patterns)
                })
                .await;
                match prepared {
                    Ok(Ok(stream)) => {
                        // Producer handle is intentionally detached: the HTTP/2 response body owns
                        // the bounded mpsc receiver, so dropping/closing the response cancels the
                        // producer promptly via `tx.is_closed()`.
                        let (resp, _producer) = start_search_log_stream(stream, None);
                        resp
                    }
                    Ok(Err(e)) => status_only(Code::Unknown, &e),
                    Err(e) => status_only(Code::Internal, &format!("search_log task failed: {e}")),
                }
            }
            Err(e) => unmarshal_error(e),
        },
    }
}

/// grpc-go's text for an unknown method or service (`server.go` `handleStream`).
fn unknown_method(path: &str) -> String {
    let path = path.strip_prefix('/').unwrap_or(path);
    match path.rsplit_once('/') {
        Some((
            service @ ("tikvpb.Tikv" | "diagnosticspb.Diagnostics" | "tipb.TopSQLPubSub"),
            method,
        )) => {
            format!("unknown method {method} for service {service}")
        }
        Some((service, _)) => format!("unknown service {service}"),
        None => format!("malformed method name: {path:?}"),
    }
}

// glue: test helper keeping legacy coprocessor_with_mgr callers compiling unchanged
#[cfg(test)]
pub(crate) async fn coprocessor_with_mgr(
    req: &CopRequest,
    session_mgr: Option<&ServerSessionManager>,
    source_addr: &str,
) -> CopResponse {
    coprocessor_with_handler(req, session_mgr, None, source_addr).await
}

// glue: status-port coprocessor dispatch delegating non-Kill/non-Broadcast DAGs to tidb_server::coprocessor::CoprocessorServer
pub(crate) async fn coprocessor_with_handler(
    req: &CopRequest,
    session_mgr: Option<&ServerSessionManager>,
    cop_server: Option<&tidb_server::coprocessor::CoprocessorServer>,
    source_addr: &str,
) -> CopResponse {
    let dag = match build_dag_executor(req) {
        Ok(dag) => dag,
        Err(e) => return build_error_response(e),
    };
    let mut has_control_exec = false;
    let sm_dyn: Option<&dyn SessionManager> = session_mgr.map(|m| m as &dyn SessionManager);
    for e in dag.get_executors() {
        match e.get_tp() {
            ExecType::TypeKill => {
                has_control_exec = true;
                let kill = e.get_kill();
                let stmt = SimpleKillStmt {
                    query: kill.get_query(),
                    connection_id: kill.get_conn_id(),
                    tidb_extension: false,
                    expr_func_name: None,
                    expr_invalid: false,
                };
                if let Err(err) = tidb_executor::simple::execute_kill_stmt(
                    None,
                    0,
                    sm_dyn,
                    true,
                    source_addr,
                    &stmt,
                )
                .await
                {
                    return build_error_response(err.to_string());
                }
            }
            ExecType::TypeBroadcastQuery => {
                has_control_exec = true;
            }
            _ => {}
        }
    }
    if !has_control_exec && let Some(cop) = cop_server {
        let (data, other_error) = cop
            .coprocessor_bytes(req.tp, req.data.clone(), source_addr)
            .await;
        return CopResponse { data, other_error };
    }
    build_unary_response(&dag, Vec::new())
}

// glue: temporary PoC DAGRequest validator (real CoprocessorDAGHandler::buildDAGExecutor lives in crates/executor/src/coprocessor.rs)
fn build_dag_executor(req: &CopRequest) -> Result<DagRequest, String> {
    if req.tp != REQ_TYPE_DAG {
        return Err(format!("unsupported request type {}", req.tp));
    }
    let dag: DagRequest = protobuf::parse_from_bytes(&req.data).map_err(|e| e.to_string())?;
    build(dag.get_executors())?;
    Ok(dag)
}

// glue: temporary PoC executor type checker (real PBPlanBuilder lives in crates/planner/src/core/pb_to_plan.rs)
fn build(executors: &[Executor]) -> Result<(), String> {
    if executors.is_empty() {
        // glue: Go dereferences the nil plan and answers with its recovered panic.
        return Err("empty executors in DAG request".to_owned());
    }
    for e in executors {
        match e.get_tp() {
            // pbToTableScan: a TiDB memory table, read from this node. tidb-rs has no TiDB
            // memory-table rows yet, so every table is empty (Go also checks that the table
            // ID is a cluster table; tidb-rs has no table for the ID). Go's partial
            // aggregation without GROUP BY sends one row (e.g. count 0) for an empty table;
            // here none, which Go's final aggregation merges to the same result.
            ExecType::TypeTableScan
            | ExecType::TypeSelection
            | ExecType::TypeTopN
            | ExecType::TypeLimit
            | ExecType::TypeAggregation
            | ExecType::TypeStreamAgg => {}
            ExecType::TypeBroadcastQuery => pb_to_broadcast_query(e)?,
            ExecType::TypeKill => pb_to_kill(e)?,
            tp => return Err(format!("this exec type {tp:?} doesn't support yet")),
        }
    }
    Ok(())
}

// go: PBPlanBuilder.pbToKill L1
fn pb_to_kill(e: &Executor) -> Result<(), String> {
    if !e.has_kill() {
        return Err("missing kill payload in TypeKill executor".to_owned());
    }
    Ok(())
}

/// Sends a remote `KILL` (`ExecType::TypeKill`) RPC to `target_server_id` via its status/gRPC port.
// go: pkg/executor/simple.go killRemoteConn L2 (looks up target status_port in etcd and sends /tikvpb.Tikv/Coprocessor over HTTP/2)
pub(crate) async fn send_remote_kill(
    info_syncer: &tidb_domain::infosync::InfoSyncer,
    target_server_id: u64,
    conn_id: u64,
    query: bool,
) -> Result<(), tidb_base::Error> {
    if target_server_id == 0 {
        return Err(tidb_base::errors::new(
            "Unexpected ZERO ServerID. Please file a bug to the TiDB Team".to_owned(),
        ));
    }
    let url = info_syncer
        .lookup_server_rpc_url(target_server_id)
        .await?
        .ok_or_else(|| {
            tidb_base::errors::new(format!(
                "cannot find RPC endpoint for server_id {target_server_id}"
            ))
        })?;
    let host_port = url.strip_prefix("http://").unwrap_or(&url);

    let mut kill_exec = Executor::default();
    kill_exec.set_tp(ExecType::TypeKill);
    kill_exec.mut_kill().set_conn_id(conn_id);
    kill_exec.mut_kill().set_query(query);

    let mut dag = DagRequest::default();
    dag.set_start_ts_fallback(u64::MAX);
    dag.set_time_zone_name("UTC".to_owned());
    dag.set_flags(0);
    dag.set_executors(vec![kill_exec].into());
    dag.set_encode_type(tipb::EncodeType::TypeDefault);
    let dag_bytes = dag
        .write_to_bytes()
        .map_err(|e| tidb_base::errors::new(e.to_string()))?;

    let cop_req = CopRequest {
        context: Some(CopContext::default()),
        tp: REQ_TYPE_DAG,
        data: dag_bytes,
    };
    let msg = cop_req.encode_to_vec();
    let len_u32 = u32::try_from(msg.len())
        .map_err(|_| tidb_base::errors::new("kill RPC request too large".to_owned()))?;
    let mut framed = Vec::with_capacity(5 + msg.len());
    framed.push(0);
    framed.extend_from_slice(&len_u32.to_be_bytes());
    framed.extend_from_slice(&msg);

    let addr = host_port.to_owned();
    let io_res = tokio::time::timeout(std::time::Duration::from_secs(10), async move {
        let stream = tokio::net::TcpStream::connect(&addr)
            .await
            .map_err(|e| tidb_base::errors::new(e.to_string()))?;
        let (mut sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .map_err(|e| tidb_base::errors::new(e.to_string()))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let req = Request::post(format!("http://{addr}{COPROCESSOR}"))
            .version(Version::HTTP_2)
            .header(CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .body(http_body_util::Full::new(Bytes::from(framed)))
            .map_err(|e| tidb_base::errors::new(e.to_string()))?;
        let resp = sender
            .send_request(req)
            .await
            .map_err(|e| tidb_base::errors::new(e.to_string()))?;
        if resp.status() != StatusCode::OK {
            return Err(tidb_base::errors::new(format!(
                "remote kill HTTP status {}",
                resp.status()
            )));
        }
        let header_grpc_status = resp
            .headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let collected = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| tidb_base::errors::new(e.to_string()))?;
        let grpc_status = collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .or(header_grpc_status);
        if grpc_status.as_deref() != Some("0") {
            return Err(tidb_base::errors::new(format!(
                "remote kill grpc-status {grpc_status:?}"
            )));
        }
        let body = collected.to_bytes();
        if body.len() < 5 {
            return Err(tidb_base::errors::new(
                "remote kill missing gRPC response frame".to_owned(),
            ));
        }
        let msg_len = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
        if body.len() < 5 + msg_len {
            return Err(tidb_base::errors::new(
                "remote kill truncated gRPC response".to_owned(),
            ));
        }
        let cop_resp = CopResponse::decode(&body[5..5 + msg_len])
            .map_err(|e| tidb_base::errors::new(e.to_string()))?;
        if !cop_resp.other_error.is_empty() {
            return Err(tidb_base::errors::new(cop_resp.other_error));
        }
        Ok::<(), tidb_base::Error>(())
    })
    .await;

    match io_res {
        Ok(Ok(())) => {
            tidb_base::log_info!(
                "Killed remote connection",
                "serverID" => target_server_id,
                "conn" => conn_id,
                "query" => query,
            );
            Ok(())
        }
        Ok(Err(e)) => Err(e),
        Err(_) => Err(tidb_base::errors::new(
            "remote kill RPC timed out".to_owned(),
        )),
    }
}

// go: PBPlanBuilder.pbToBroadcastQuery L2 (keyword check instead of parser.ParseOneStmt: parser has no FLUSH; nothing to flush on this node)
fn pb_to_broadcast_query(e: &Executor) -> Result<(), String> {
    let query = e.get_broadcast_query().get_query();
    let mut words = query.split_ascii_whitespace();
    if !words
        .next()
        .is_some_and(|w| w.eq_ignore_ascii_case("FLUSH"))
    {
        return Err(format!("unexpected statement {query} in broadcast query"));
    }
    // FlushStmt: "FLUSH" NoWriteToBinLogAliasOpt FlushOption (parser.y).
    let mut word = words.next();
    if word.is_some_and(|w| {
        w.eq_ignore_ascii_case("NO_WRITE_TO_BINLOG") || w.eq_ignore_ascii_case("LOCAL")
    }) {
        word = words.next();
    }
    if !word.is_some_and(|w| w.eq_ignore_ascii_case("STATS_DELTA")) {
        return Err(format!(
            "unexpected flush statement {query} in broadcast query"
        ));
    }
    Ok(())
}

// glue: temporary PoC empty-row response helper (real CoprocessorDAGHandler::buildUnaryResponse lives in crates/executor/src/coprocessor.rs)
fn build_unary_response(dag: &DagRequest, chunks: Vec<tipb::Chunk>) -> CopResponse {
    let mut sel_resp = SelectResponse::default();
    sel_resp.set_chunks(chunks.into());
    sel_resp.set_encode_type(dag.get_encode_type());
    if dag.has_collect_execution_summaries() && dag.get_collect_execution_summaries() {
        // TODO in Go: "Add real executor execution summary information."
        let exec_summary = vec![ExecutorExecutionSummary::default(); dag.get_executors().len()];
        sel_resp.set_execution_summaries(exec_summary.into());
    }
    match sel_resp.write_to_bytes() {
        Ok(data) => CopResponse {
            data,
            other_error: String::new(),
        },
        Err(e) => build_error_response(e.to_string()),
    }
}

// glue: temporary PoC error response helper (real CoprocessorDAGHandler::buildErrorResponse lives in crates/executor/src/coprocessor.rs)
fn build_error_response(err: String) -> CopResponse {
    CopResponse {
        data: Vec::new(),
        other_error: err,
    }
}

// glue: converts tidb_server::diagnostics::DiagnosticsServer::server_info output into kvproto ServerInfoResponse
async fn server_info(req: &ServerInfoRequest) -> ServerInfoResponse {
    let srv = tidb_server::diagnostics::DiagnosticsServer::new(String::new());
    let items = srv
        .server_info(req.tp)
        .await
        .into_iter()
        .map(|item| ServerInfoItem {
            tp: item.tp,
            name: item.name,
            pairs: item
                .pairs
                .into_iter()
                .map(|(key, value)| ServerInfoPair { key, value })
                .collect(),
        })
        .collect();
    ServerInfoResponse { items }
}

/// The one length-prefixed message of a unary or server-streaming request.
// glue: gRPC over HTTP/2 framing (grpc-go rpc_util.go recvMsg).
fn unframe(body: &Bytes, encoding: Encoding) -> Result<Bytes, (Code, String)> {
    let internal = |m: String| (Code::Internal, m);
    if body.len() < 5 {
        return Err(internal("grpc: missing request message".to_owned()));
    }
    let compressed = body[0] != 0;
    let len = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
    if len > MAX_RECV_MSG_SIZE {
        return Err((
            Code::ResourceExhausted,
            format!("grpc: received message larger than max ({len} vs. {MAX_RECV_MSG_SIZE})"),
        ));
    }
    if body.len() != 5 + len {
        return Err(internal("grpc: malformed request message".to_owned()));
    }
    let msg = body.slice(5..);
    if !compressed {
        return Ok(msg);
    }
    // grpc-go checkRecvPayload / decompress (grpc v1.82.1 rpc_util.go).
    if encoding == Encoding::Identity {
        return Err(internal(
            "grpc: compressed flag set with identity or empty encoding".to_owned(),
        ));
    }
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(&msg[..])
        .take(MAX_RECV_MSG_SIZE as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| {
            internal(format!(
                "grpc: failed to decompress the received message: {e}"
            ))
        })?;
    if out.len() > MAX_RECV_MSG_SIZE {
        return Err((
            Code::ResourceExhausted,
            format!(
                "grpc: received message after decompression larger than max {MAX_RECV_MSG_SIZE}"
            ),
        ));
    }
    Ok(Bytes::from(out))
}

/// Bounded capacity for streaming `SearchLogResponse` gRPC frames from `spawn_blocking`.
/// Keeping this small (1) provides immediate backpressure and stops disk scanning promptly
/// when the client drops the stream (`LIMIT`, `KILL`, or disconnect).
const SEARCH_LOG_STREAM_CAPACITY: usize = 1;

/// Encodes one gRPC length-prefixed uncompressed message frame.
// glue: gRPC over HTTP/2 framing.
fn encode_grpc_frame(msg: &[u8]) -> Bytes {
    let mut data = BytesMut::with_capacity(5 + msg.len());
    data.put_u8(0);
    data.put_u32(u32::try_from(msg.len()).expect("response message below 4 GiB"));
    data.put_slice(msg);
    data.freeze()
}

/// Builds a trailers `HeaderMap` for a mid-stream gRPC error.
// glue: gRPC over HTTP/2 framing.
fn error_trailers(code: Code, message: &str) -> HeaderMap {
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from(code as u16));
    if let Ok(v) = HeaderValue::from_str(&percent_encode(message)) {
        trailers.insert("grpc-message", v);
    }
    trailers
}

/// Streams `SearchLogResponse` frames from `stream` on Tokio's blocking pool over a bounded
/// channel so memory stays O(batch) and dropping the response stops reading immediately.
// glue: server-streaming bridge from SearchLogStream to hyper HTTP/2 Body.
fn start_search_log_stream(
    mut stream: tidb_server::diagnostics::SearchLogStream,
    lines_counter: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
) -> (Response<Body>, tokio::task::JoinHandle<()>) {
    let (tx, rx) = tokio::sync::mpsc::channel(SEARCH_LOG_STREAM_CAPACITY);
    let producer = tokio::task::spawn_blocking(move || {
        loop {
            match stream.next_batch(|| tx.is_closed()) {
                Ok(Some(msgs)) => {
                    if let Some(c) = &lines_counter {
                        c.store(stream.lines_read(), Ordering::Relaxed);
                    }
                    let encoded = SearchLogResponse {
                        messages: msgs
                            .into_iter()
                            .map(|m| LogMessage {
                                time: m.time,
                                level: m.level,
                                message: m.message,
                            })
                            .collect(),
                    }
                    .encode_to_vec();
                    if tx.blocking_send(Ok(encode_grpc_frame(&encoded))).is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    let _ = tx.blocking_send(Err(error_trailers(Code::Unknown, &e)));
                    break;
                }
            }
        }
        if let Some(c) = &lines_counter {
            c.store(stream.lines_read(), Ordering::Relaxed);
        }
    });
    (grpc_response(Body::stream(rx)), producer)
}

/// Bounded channel capacity between `PubSubSubscription` and the HTTP/2 server-stream body.
const TOPSQL_STREAM_CAPACITY: usize = 64;

/// Drives a registered [`tidb_observe::topsql::reporter::PubSubSubscription`] on a spawned
/// ControlRuntime task and forwards gRPC-framed `TopSQLSubResponse` messages until client
/// disconnect, 40s send deadline exceeded, or reporter shutdown.
// glue: HTTP/2 server-streaming adapter for `/tipb.TopSQLPubSub/Subscribe` (D14.3)
fn start_topsql_pubsub_stream(
    sub: tidb_observe::topsql::reporter::PubSubSubscription,
    mut msg_rx: tokio::sync::mpsc::Receiver<tidb_observe::topsql::reporter::PubSubMessage>,
) -> Response<Body> {
    use tidb_observe::topsql::reporter::PubSubSubscribeError;
    let (frame_tx, frame_rx) =
        tokio::sync::mpsc::channel::<Result<Bytes, HeaderMap>>(TOPSQL_STREAM_CAPACITY);
    tokio::spawn(async move {
        let mut run_fut = std::pin::pin!(sub.run());
        loop {
            tokio::select! {
                biased;
                () = frame_tx.closed() => {
                    // Client disconnected: dropping `run_fut` triggers RAII `DeregisterGuard`.
                    break;
                }
                res = &mut run_fut => {
                    // Flush any buffered messages pushed before `run()` returned.
                    while let Ok(msg) = msg_rx.try_recv() {
                        match msg.write_to_bytes() {
                            Ok(encoded) => {
                                if frame_tx.send(Ok(encode_grpc_frame(&encoded))).await.is_err() {
                                    return;
                                }
                            }
                            Err(e) => {
                                let _ = frame_tx.send(Err(error_trailers(Code::Internal, &e))).await;
                                return;
                            }
                        }
                    }
                    match res {
                        Ok(()) => {}
                        Err(PubSubSubscribeError::DeadlineExceeded) => {
                            let _ = frame_tx
                                .send(Err(error_trailers(Code::DeadlineExceeded, "deadline exceeded")))
                                .await;
                        }
                        Err(PubSubSubscribeError::Canceled(e)) => {
                            let _ = frame_tx
                                .send(Err(error_trailers(Code::Canceled, &e)))
                                .await;
                        }
                        Err(PubSubSubscribeError::RegisterFailed(e)) => {
                            let _ = frame_tx
                                .send(Err(error_trailers(Code::Unknown, &e)))
                                .await;
                        }
                    }
                    break;
                }
                Some(msg) = msg_rx.recv() => {
                    match msg.write_to_bytes() {
                        Ok(encoded) => {
                            if frame_tx.send(Ok(encode_grpc_frame(&encoded))).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = frame_tx.send(Err(error_trailers(Code::Internal, &e))).await;
                            break;
                        }
                    }
                }
            }
        }
    });
    grpc_response(Body::stream(frame_rx))
}

/// An OK response carrying `messages` (none for an empty server stream).
// glue: gRPC over HTTP/2 framing.
fn reply(messages: &[Vec<u8>]) -> Response<Body> {
    let mut data = BytesMut::new();
    for m in messages {
        data.put_u8(0);
        data.put_u32(u32::try_from(m.len()).expect("response message below 4 GiB"));
        data.put_slice(m);
    }
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    grpc_response(Body::with_trailers(data.freeze(), trailers))
}

/// A "trailers-only" error response: the status in the headers, no body.
// glue: gRPC over HTTP/2 framing.
fn status_only(code: Code, message: &str) -> Response<Body> {
    let mut resp = grpc_response(Body::empty());
    let headers = resp.headers_mut();
    headers.insert("grpc-status", HeaderValue::from(code as u16));
    if let Ok(v) = HeaderValue::from_str(&percent_encode(message)) {
        headers.insert("grpc-message", v);
    }
    resp
}

fn grpc_response(body: Body) -> Response<Body> {
    let mut resp = Response::new(body);
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    resp
}

/// `grpc-message` percent-encoding (gRPC HTTP/2 protocol spec).
// glue: grpc-go internal/grpcutil encodeGrpcMessage.
fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if (0x20..=0x7e).contains(&b) && b != b'%' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Encoded tipb messages for the tests.
#[cfg(test)]
pub(crate) mod testdata {
    use super::*;
    pub(crate) use tipb::EncodeType;

    pub(crate) fn dag(executors: Vec<Executor>, encode_type: EncodeType, collect: bool) -> Vec<u8> {
        let mut dag = DagRequest::default();
        dag.set_start_ts_fallback(u64::MAX);
        dag.set_time_zone_name("UTC".to_owned());
        dag.set_flags(0);
        dag.set_output_offsets(vec![0, 1]);
        dag.set_executors(executors.into());
        dag.set_encode_type(encode_type);
        if collect {
            dag.set_collect_execution_summaries(true);
        }
        dag.write_to_bytes().unwrap()
    }

    pub(crate) fn broadcast(query: &str) -> Executor {
        let mut e = Executor::default();
        e.set_tp(ExecType::TypeBroadcastQuery);
        e.mut_broadcast_query().set_query(query.to_owned());
        e
    }

    pub(crate) fn table_scan(table_id: i64) -> Executor {
        let mut e = Executor::default();
        e.set_tp(ExecType::TypeTableScan);
        e.mut_tbl_scan().set_table_id(table_id);
        e
    }

    pub(crate) fn of_type(tp: ExecType) -> Executor {
        let mut e = Executor::default();
        e.set_tp(tp);
        e
    }

    pub(crate) fn gzip(data: &[u8]) -> Vec<u8> {
        use std::io::Write as _;
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    pub(crate) fn select_response(data: &[u8]) -> SelectResponse {
        protobuf::parse_from_bytes(data).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::testdata::*;
    use super::*;

    async fn cop(tp: i64, data: Vec<u8>) -> CopResponse {
        coprocessor_with_mgr(
            &CopRequest {
                context: Some(CopContext::default()),
                tp,
                data,
            },
            None,
            "",
        )
        .await
    }

    fn frame(flag: u8, msg: &[u8]) -> Bytes {
        let mut b = vec![flag];
        b.extend_from_slice(&u32::try_from(msg.len()).unwrap().to_be_bytes());
        b.extend_from_slice(msg);
        Bytes::from(b)
    }

    /// client-go with `grpc-compression-type = "gzip"` sends gzip-compressed messages; an
    /// uncompressed message under a gzip encoding is fine too (the flag decides).
    #[test]
    fn unframe_decompresses_gzip() {
        let msg = b"hello coprocessor";
        for encoding in [Encoding::Identity, Encoding::Gzip] {
            assert_eq!(unframe(&frame(0, msg), encoding).unwrap(), &msg[..]);
        }
        assert_eq!(
            unframe(&frame(1, &gzip(msg)), Encoding::Gzip).unwrap(),
            &msg[..]
        );
        let (code, e) = unframe(&frame(1, &gzip(msg)), Encoding::Identity).unwrap_err();
        assert_eq!(code, Code::Internal);
        assert_eq!(
            e,
            "grpc: compressed flag set with identity or empty encoding"
        );
        let (code, e) = unframe(&frame(1, b"not gzip"), Encoding::Gzip).unwrap_err();
        assert_eq!(code, Code::Internal);
        assert!(
            e.starts_with("grpc: failed to decompress the received message: "),
            "{e}"
        );
        // The 4 MiB limit counts the decompressed size.
        let big = vec![0u8; MAX_RECV_MSG_SIZE + 1];
        let (code, e) = unframe(&frame(1, &gzip(&big)), Encoding::Gzip).unwrap_err();
        assert_eq!(code, Code::ResourceExhausted);
        assert_eq!(
            e,
            format!(
                "grpc: received message after decompression larger than max {MAX_RECV_MSG_SIZE}"
            )
        );
        let exact = vec![0u8; MAX_RECV_MSG_SIZE];
        assert_eq!(
            unframe(&frame(1, &gzip(&exact)), Encoding::Gzip)
                .unwrap()
                .len(),
            MAX_RECV_MSG_SIZE
        );
    }

    #[tokio::test]
    async fn broadcast_flush_stats_delta_succeeds() {
        for (query, collect) in [
            ("FLUSH STATS_DELTA `a`.`t` CLUSTER", false),
            ("flush no_write_to_binlog stats_delta CLUSTER", true),
            ("FLUSH LOCAL STATS_DELTA", false),
        ] {
            let resp = cop(
                REQ_TYPE_DAG,
                dag(vec![broadcast(query)], EncodeType::TypeDefault, collect),
            )
            .await;
            assert_eq!(resp.other_error, "", "{query}");
            let sel = select_response(&resp.data);
            assert!(sel.get_chunks().is_empty());
            assert_eq!(sel.get_encode_type(), EncodeType::TypeDefault);
            assert!(sel.has_encode_type());
            assert_eq!(sel.get_execution_summaries().len(), usize::from(collect));
        }
    }

    #[tokio::test]
    async fn broadcast_other_statements_fail_like_go() {
        let resp = cop(
            REQ_TYPE_DAG,
            dag(
                vec![broadcast("FLUSH TABLES")],
                EncodeType::TypeDefault,
                false,
            ),
        )
        .await;
        assert_eq!(
            resp.other_error,
            "unexpected flush statement FLUSH TABLES in broadcast query"
        );
        let resp = cop(
            REQ_TYPE_DAG,
            dag(vec![broadcast("SELECT 1")], EncodeType::TypeDefault, false),
        )
        .await;
        assert_eq!(
            resp.other_error,
            "unexpected statement SELECT 1 in broadcast query"
        );
    }

    #[tokio::test]
    async fn memtable_scan_is_empty_in_the_requested_encoding() {
        for encode in [EncodeType::TypeDefault, EncodeType::TypeChunk] {
            let executors = vec![
                table_scan(4611686018427387967),
                of_type(ExecType::TypeSelection),
                of_type(ExecType::TypeAggregation),
            ];
            let resp = cop(REQ_TYPE_DAG, dag(executors, encode, true)).await;
            assert_eq!(resp.other_error, "");
            let sel = select_response(&resp.data);
            assert!(sel.get_chunks().is_empty());
            assert_eq!(sel.get_encode_type(), encode);
            assert_eq!(sel.get_execution_summaries().len(), 3);
        }
    }

    #[tokio::test]
    async fn type_kill_executes_against_session_manager() {
        let mgr = ServerSessionManager::new_with_server_id(2, true);
        let c1 = mgr.register_new_conn();
        let mut kill_exec = Executor::default();
        kill_exec.set_tp(ExecType::TypeKill);
        kill_exec.mut_kill().set_conn_id(c1.conn_id);
        kill_exec.mut_kill().set_query(true);
        let req = CopRequest {
            context: Some(CopContext::default()),
            tp: REQ_TYPE_DAG,
            data: dag(vec![kill_exec], EncodeType::TypeDefault, false),
        };
        let resp = coprocessor_with_mgr(&req, Some(&mgr), "10.0.0.2").await;
        assert_eq!(resp.other_error, "");
        assert!(c1.kill_cancel.is_killed());
        assert!(!c1.is_wait_shutdown());

        // KILL CONNECTION cancels conn_shutdown too.
        c1.killer.reset();
        let mut kill_conn = Executor::default();
        kill_conn.set_tp(ExecType::TypeKill);
        kill_conn.mut_kill().set_conn_id(c1.conn_id);
        kill_conn.mut_kill().set_query(false);
        let req = CopRequest {
            context: Some(CopContext::default()),
            tp: REQ_TYPE_DAG,
            data: dag(vec![kill_conn], EncodeType::TypeDefault, false),
        };
        let resp = coprocessor_with_mgr(&req, Some(&mgr), "10.0.0.2").await;
        assert_eq!(resp.other_error, "");
        assert!(c1.is_wait_shutdown());
    }

    #[tokio::test]
    async fn everything_else_is_an_other_error() {
        assert_eq!(
            cop(104, Vec::new()).await.other_error,
            "unsupported request type 104"
        );
        assert!(
            !cop(REQ_TYPE_DAG, vec![0xff, 0xff])
                .await
                .other_error
                .is_empty()
        );
        assert_eq!(
            cop(
                REQ_TYPE_DAG,
                dag(
                    vec![of_type(ExecType::TypeWindow)],
                    EncodeType::TypeDefault,
                    false
                )
            )
            .await
            .other_error,
            "this exec type TypeWindow doesn't support yet"
        );
        assert_eq!(
            cop(REQ_TYPE_DAG, dag(vec![], EncodeType::TypeDefault, false))
                .await
                .other_error,
            "empty executors in DAG request"
        );
    }

    #[test]
    fn grpc_message_is_percent_encoded() {
        assert_eq!(percent_encode("a b%c\n日"), "a b%25c%0A%E6%97%A5");
        assert_eq!(
            unknown_method("/tikvpb.Tikv/KvGet"),
            "unknown method KvGet for service tikvpb.Tikv"
        );
        assert_eq!(unknown_method("/x.Y/Z"), "unknown service x.Y");
    }

    #[tokio::test]
    async fn search_log_stream_drops_cancels_producer_early() {
        use std::io::Write as _;
        use std::sync::atomic::AtomicUsize;

        let dir = std::env::temp_dir().join(format!(
            "tidb-rs-rpc-search-log-stream-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log_path = dir.join("tidb.log");
        let total_lines = 8_000usize;
        {
            let mut f = std::fs::File::create(&log_path).unwrap();
            for i in 0..total_lines {
                writeln!(
                    f,
                    "[2026/01/01 00:00:{:02}.{:03} +00:00] [INFO] [rpc.rs:1] [\"msg-{i}\"]",
                    (i / 1000) % 60,
                    i % 1000
                )
                .unwrap();
            }
        }

        let srv = tidb_server::diagnostics::DiagnosticsServer::new(
            log_path.to_string_lossy().into_owned(),
        );
        let stream = srv.prepare_search_log(0, i64::MAX, &[], &[]).unwrap();
        let lines_read = Arc::new(AtomicUsize::new(0));
        let (resp, producer) = start_search_log_stream(stream, Some(Arc::clone(&lines_read)));

        let mut body = resp.into_body();
        let first_frame = body
            .frame()
            .await
            .expect("first frame present")
            .expect("infallible");
        let data = first_frame.into_data().expect("first frame is data");
        let payload = unframe(&data, Encoding::Identity).unwrap();
        let decoded = SearchLogResponse::decode(payload).unwrap();
        assert_eq!(
            decoded.messages.len(),
            tidb_server::diagnostics::SEARCH_LOG_BATCH_SIZE
        );

        // Drop the response body right after the first frame (simulating LIMIT / KILL / client
        // disconnect). The bounded channel closes and the blocking producer exits early.
        drop(body);
        tokio::time::timeout(std::time::Duration::from_secs(5), producer)
            .await
            .expect("producer must exit promptly after body drop")
            .expect("producer must not panic");

        let read = lines_read.load(Ordering::Relaxed);
        assert!(
            read < total_lines / 2,
            "producer should stop well before EOF (read {read} of {total_lines} lines)"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn search_log_stream_exact_batch_multiple_sends_trailing_empty_grpc_frame() {
        use http_body_util::BodyExt as _;
        use std::io::Write as _;

        let dir = std::env::temp_dir().join(format!(
            "tidb-rs-rpc-searchlog-exact-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log_path = dir.join("tidb.log");
        {
            let mut f = std::fs::File::create(&log_path).unwrap();
            for i in 0..tidb_server::diagnostics::SEARCH_LOG_BATCH_SIZE {
                writeln!(
                    f,
                    "[2026/01/01 00:00:{:02}.{:03} +00:00] [INFO] [rpc.rs:1] [\"msg-{i}\"]",
                    (i / 1000) % 60,
                    i % 1000
                )
                .unwrap();
            }
        }

        let srv = tidb_server::diagnostics::DiagnosticsServer::new(
            log_path.to_string_lossy().into_owned(),
        );
        let stream = srv.prepare_search_log(0, i64::MAX, &[], &[]).unwrap();
        let (resp, producer) = start_search_log_stream(stream, None);

        let mut body = resp.into_body();
        let mut decoded_lens = Vec::new();
        let mut saw_ok_trailers = false;
        while let Some(frame) = body.frame().await {
            let frame = frame.expect("infallible");
            match frame.into_data() {
                Ok(data) => {
                    let payload = unframe(&data, Encoding::Identity).unwrap();
                    let decoded = SearchLogResponse::decode(payload).unwrap();
                    decoded_lens.push(decoded.messages.len());
                }
                Err(frame) => {
                    if let Ok(trailers) = frame.into_trailers() {
                        assert_eq!(trailers.get("grpc-status").unwrap(), "0");
                        saw_ok_trailers = true;
                    }
                }
            }
        }
        producer.await.expect("producer must not panic");
        assert!(saw_ok_trailers, "expected grpc-status: 0 trailers");
        assert_eq!(
            decoded_lens,
            vec![tidb_server::diagnostics::SEARCH_LOG_BATCH_SIZE, 0],
            "exact 1024 matches must emit [1024, 0] frames matching Go sysutil/service.go:80-110"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn send_remote_kill_over_http2_coprocessor_against_real_etcd() {
        let Ok(pd) = std::env::var("TIDB_RS_PD") else {
            return;
        };
        if pd.is_empty() {
            return;
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let status_port = listener.local_addr().unwrap().port();
        let mgr = ServerSessionManager::new_standalone();
        let ctrl = mgr.register_new_conn();

        let (stop_status, status_stopped) = tokio::sync::oneshot::channel::<()>();
        let info = crate::status::StatusInfo {
            version: tidb_domain::infosync::version_string(),
            git_hash: tidb_log::TIDB_GIT_HASH.to_owned(),
            listen_host: format!("127.0.0.1:{status_port}"),
            session_mgr: Some(Arc::clone(&mgr)),
            label_updater: None,
            upgrade_guard: None,
            health: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            cluster_tls: None,
            plaintext_health_check: false,
            shadow_mismatches: None,
            log_file: String::new(),
            coprocessor: None,
            domain: None,
            metrics_profile_factory: None,
            optimize_trace: crate::status::OptimizeTraceStatusConfig::default(),
        };
        let status_task = tokio::spawn(async move {
            crate::status::serve(listener, info, async move {
                let _ = status_stopped.await;
            })
            .await;
        });

        let kv = poc_kv::KvClient::connect(vec![pd.clone()])
            .await
            .expect("KvClient::connect");
        let storage: std::sync::Arc<dyn tidb_kv::kv::Storage> =
            std::sync::Arc::new(kv.store_driver().expect("store_driver"));
        let server_info = tidb_domain::ServerInfo::new(
            "127.0.0.1".to_owned(),
            u32::from(status_port.saturating_add(1)),
            u32::from(status_port),
        )
        .with_disable_rpc(false);
        let mut cfg = tidb_domain::ClusterDomainConfig::new(vec![pd], server_info);
        cfg.acquire_server_id = true;
        cfg.enable_32bits_conn_id = true;
        tidb_planner::bindinfo::register_binding_hint_preparer();
        let domain = tidb_domain::Domain::start_cluster(storage, cfg)
            .await
            .expect("Domain::start_cluster");
        let target_sid = domain.server_id();
        assert!(target_sid > 0);
        assert!(
            domain
                .wait_admissible(std::time::Duration::from_secs(15))
                .await
        );
        let info_syncer = domain.info_syncer().expect("info_syncer");

        // 1. Remote KILL QUERY via /tikvpb.Tikv/Coprocessor (ExecType::TypeKill).
        send_remote_kill(&info_syncer, target_sid, ctrl.conn_id, true)
            .await
            .expect("remote KILL QUERY RPC must succeed");
        assert!(ctrl.kill_cancel.is_killed());
        assert!(!ctrl.is_wait_shutdown());

        // 2. Remote KILL CONNECTION sets wait_shutdown too.
        ctrl.killer.reset();
        send_remote_kill(&info_syncer, target_sid, ctrl.conn_id, false)
            .await
            .expect("remote KILL CONNECTION RPC must succeed");
        assert!(ctrl.is_wait_shutdown());

        domain.close().await;
        let _ = stop_status.send(());
        let _ = status_task.await;
    }

    #[tokio::test]
    async fn topsql_pubsub_over_http2_streams_records_metas_rejects_cap_and_deregisters() {
        use std::sync::atomic::AtomicBool;
        use std::time::{Duration, Instant};

        use http_body_util::{BodyExt as _, Full};
        use hyper::server::conn::http2;
        use hyper::service::service_fn;
        use tidb_observe::topsql::reporter::datasink::new_default_data_sink_registerer;
        use tidb_observe::topsql::reporter::{
            DataSink, DataSinkRegisterer, DefaultDataSinkRegisterer, ReportData, SqlMetaItem,
            new_top_sql_pub_sub_service,
        };

        assert_eq!(
            unknown_method("/tipb.TopSQLPubSub/Unknown"),
            "unknown method Unknown for service tipb.TopSQLPubSub"
        );

        struct SpyRegisterer {
            inner: DefaultDataSinkRegisterer,
            sinks: std::sync::Mutex<Vec<Arc<dyn DataSink>>>,
        }
        impl DataSinkRegisterer for SpyRegisterer {
            fn register(&self, data_sink: Arc<dyn DataSink>) -> Result<(), String> {
                self.inner.register(Arc::clone(&data_sink))?;
                self.sinks.lock().unwrap().push(data_sink);
                Ok(())
            }
            fn deregister(&self, data_sink: &Arc<dyn DataSink>) {
                self.inner.deregister(data_sink);
                let ptr = Arc::as_ptr(data_sink) as *const () as usize;
                self.sinks
                    .lock()
                    .unwrap()
                    .retain(|s| (Arc::as_ptr(s) as *const () as usize) != ptr);
            }
        }

        let prev_enabled = tidb_sessionctx::topsql_state::top_sql_enabled();
        struct RestoreTopSql(bool);
        impl Drop for RestoreTopSql {
            fn drop(&mut self) {
                if self.0 {
                    tidb_sessionctx::topsql_state::enable_top_sql();
                } else {
                    tidb_sessionctx::topsql_state::disable_top_sql();
                }
            }
        }
        let _restore = RestoreTopSql(prev_enabled);
        tidb_sessionctx::topsql_state::disable_top_sql();

        let reg = Arc::new(SpyRegisterer {
            inner: new_default_data_sink_registerer(Arc::new(AtomicBool::new(false))),
            sinks: std::sync::Mutex::new(Vec::new()),
        });
        let pubsub_svc = Arc::new(new_top_sql_pub_sub_service(
            Arc::clone(&reg) as Arc<dyn DataSinkRegisterer>
        ));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let svc_for_srv = Arc::clone(&pubsub_svc);
        let srv_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let svc = Arc::clone(&svc_for_srv);
                tokio::spawn(async move {
                    let _ = http2::Builder::new(TokioExecutor::new())
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(move |req| {
                                let svc = Arc::clone(&svc);
                                async move {
                                    let resp = serve_with_topsql(
                                        req,
                                        None,
                                        "",
                                        None,
                                        "127.0.0.1",
                                        Some(svc.as_ref()),
                                    )
                                    .await;
                                    Ok::<_, std::convert::Infallible>(resp)
                                }
                            }),
                        )
                        .await;
                });
            }
        });

        let open_sub = || async {
            let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            let (mut sender, conn) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tcp))
                    .await
                    .unwrap();
            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });
            // Send TopSQLSubRequest with TopRU collector populated: v8.5.8 ignores `collectors`
            // and streams Top SQL normally.
            let mut req_pb = tipb::TopSqlSubRequest::new();
            req_pb.set_collectors(vec![tipb::CollectorType::CollectorTypeTopru]);
            let req_bytes = req_pb.write_to_bytes().unwrap();
            let req = Request::builder()
                .method("POST")
                .uri(format!("http://{addr}{TOPSQL_PUBSUB_SUBSCRIBE}"))
                .version(Version::HTTP_2)
                .header(CONTENT_TYPE, "application/grpc")
                .header("te", "trailers")
                .body(Full::new(encode_grpc_frame(&req_bytes)))
                .unwrap();
            let resp = sender.send_request(req).await.unwrap();
            (resp, sender, conn_task)
        };

        // 1. First subscriber enables Top SQL and receives Record -> SQLMeta (split UTF-8) -> PlanMeta.
        let (mut resp1, _s1, _c1) = open_sub().await;
        assert_eq!(resp1.status(), StatusCode::OK);
        assert!(resp1.headers().get("grpc-status").is_none());
        assert_eq!(reg.inner.len(), 1);
        assert!(tidb_sessionctx::topsql_state::top_sql_enabled());

        let mut rec = tipb::TopSqlRecord::new();
        rec.set_sql_digest(b"sql-dig-1".to_vec());
        rec.set_plan_digest(b"plan-dig-1".to_vec());
        let mut item = tipb::TopSqlRecordItem::new();
        item.set_timestamp_sec(1700000000);
        item.set_cpu_time_ms(42);
        rec.mut_items().push(item);

        // 4096-byte raw SQL ending in split 3-byte UTF-8 sequence (0xE4, 0xB8).
        let mut split_sql = vec![b'x'; 4094];
        split_sql.extend_from_slice(&[0xE4, 0xB8]);
        let sql_meta = SqlMetaItem {
            sql_digest: b"sql-dig-1".to_vec(),
            normalized_sql: split_sql.clone(),
            is_internal_sql: false,
            keyspace_name: Vec::new(),
        };
        let mut plan_meta = tipb::PlanMeta::new();
        plan_meta.set_plan_digest(b"plan-dig-1".to_vec());
        plan_meta.set_normalized_plan("TableFullScan_1".to_owned());

        let batch = Arc::new(ReportData {
            data_records: vec![rec],
            sql_metas: vec![sql_meta],
            plan_metas: vec![plan_meta],
        });
        {
            let sinks = reg.sinks.lock().unwrap();
            assert_eq!(sinks.len(), 1);
            let _ = sinks[0].try_send(Arc::clone(&batch), Instant::now() + Duration::from_secs(5));
        }

        let mut frames = Vec::new();
        while frames.len() < 3 {
            let f = tokio::time::timeout(Duration::from_secs(3), resp1.body_mut().frame())
                .await
                .expect("timed out waiting for TopSQLSubResponse frame")
                .expect("stream ended early")
                .expect("frame error");
            if let Ok(data) = f.into_data() {
                frames.push(unframe(&data, Encoding::Identity).unwrap());
            }
        }
        // Frame 1: Record
        let f1 = protobuf::parse_from_bytes::<tipb::TopSqlSubResponse>(&frames[0]).unwrap();
        assert!(f1.has_record());
        assert_eq!(f1.get_record().get_sql_digest(), b"sql-dig-1");
        assert_eq!(f1.get_record().get_items()[0].get_cpu_time_ms(), 42);
        // Frame 2: SQLMeta raw wire bytes preserve split UTF-8 tail intact!
        assert!(
            frames[1].windows(3).any(|w| w == [b'x', 0xE4, 0xB8]),
            "SQLMeta wire bytes must preserve split UTF-8 tail"
        );
        // Frame 3: PlanMeta
        let f3 = protobuf::parse_from_bytes::<tipb::TopSqlSubResponse>(&frames[2]).unwrap();
        assert!(f3.has_plan_meta());
        assert_eq!(f3.get_plan_meta().get_normalized_plan(), "TableFullScan_1");

        // 2. Open 9 more subscribers (reaching MAX_DATA_SINKS = 10); 11th must fail before headers.
        let mut extra_subs = Vec::new();
        for _ in 0..9 {
            let (resp, s, c) = open_sub().await;
            assert!(resp.headers().get("grpc-status").is_none());
            extra_subs.push((resp, s, c));
        }
        assert_eq!(reg.inner.len(), 10);

        let (resp11, _s11, _c11) = open_sub().await;
        assert_eq!(
            resp11
                .headers()
                .get("grpc-status")
                .and_then(|v| v.to_str().ok()),
            Some("2"),
            "11th subscriber must be rejected with Code::Unknown before streaming"
        );
        assert!(
            resp11
                .headers()
                .get("grpc-message")
                .and_then(|v| v.to_str().ok())
                .is_some_and(
                    |m| m.contains("too%20many%20datasinks") || m.contains("too many datasinks")
                ),
            "unexpected grpc-message: {:?}",
            resp11.headers().get("grpc-message")
        );

        // 3. Drop all 10 client streams -> RAII DeregisterGuard deregisters all and disables Top SQL.
        drop(resp1);
        drop(_s1);
        drop(extra_subs);
        let deadline = Instant::now() + Duration::from_secs(3);
        while !reg.inner.is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            reg.inner.len(),
            0,
            "all subscribers must deregister on disconnect"
        );
        assert!(!tidb_sessionctx::topsql_state::top_sql_enabled());
        srv_task.abort();
    }
}
