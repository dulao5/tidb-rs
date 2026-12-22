//! Integration test for the production `TiKVDriver -> TikvStore::get_snapshot`
//! path under `MetaReadPolicy` (`#481` regression guard):
//! - Stalled first scan page RPC exceeding `TiKVClientReadTimeout` fails locally within the
//!   policy timeout (`1s` Probe) rather than waiting 30s/60s over `BatchCommands` or unary gRPC;
//! - `MetaReadPolicy::retry_budgeted` retries within `schema_lease` and recovers on attempt 2;
//! - Every scan request carries `PriorityHigh` and `"internal_others"` (`InternalTxnMeta`, sent as
//!   `"leader_internal_others"` after client-go's `patchRequestSource`) plus
//!   `max_execution_duration_ms` matching `MetaReadTier`;
//! - Shared `SafePointCache` (`9006`) fails fast as non-retryable under
//!   `MetaReadPolicy::is_retryable_meta_error`.

use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use http_body_util::BodyExt as _;
use hyper::body::{Frame, Incoming, SizeHint};
use hyper::header::{CONTENT_TYPE, HeaderValue};
use hyper::service::service_fn;
use hyper::{HeaderMap, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use parking_lot::Mutex;
use prost::Message as _;
use tidb_domain::{MetaReadPolicy, MetaReadTier};
use tidb_kv::Key;
use tidb_kv::version::new_version;
use tidb_store::driver::{TiKVDriver, TikvStore, with_tikv_connections};
use tikv_client::proto::tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, batch_commands_request, batch_commands_response,
};
use tikv_client::proto::{kvrpcpb, metapb, pdpb};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

type RespBody = Pin<Box<dyn hyper::body::Body<Data = Bytes, Error = Infallible> + Send>>;

#[derive(Default)]
struct UnaryGrpcBody {
    data: Option<Bytes>,
    trailers: Option<HeaderMap>,
}

impl UnaryGrpcBody {
    fn with_trailers(data: Bytes, trailers: HeaderMap) -> RespBody {
        Box::pin(Self {
            data: Some(data).filter(|d| !d.is_empty()),
            trailers: Some(trailers),
        })
    }

    fn status(code: &'static str) -> RespBody {
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static(code));
        Self::with_trailers(Bytes::new(), trailers)
    }
}

impl hyper::body::Body for UnaryGrpcBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut TaskContext<'_>,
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
            let mut hint = SizeHint::new();
            hint.set_lower(len);
            hint
        } else {
            SizeHint::with_exact(len)
        }
    }
}

struct StreamGrpcBody {
    rx: mpsc::UnboundedReceiver<Frame<Bytes>>,
}

impl hyper::body::Body for StreamGrpcBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.rx.poll_recv(cx).map(|opt| opt.map(Ok))
    }
}

fn grpc_frame(msg: Vec<u8>) -> Bytes {
    let mut framed = BytesMut::with_capacity(5 + msg.len());
    framed.put_u8(0);
    framed.put_u32(msg.len() as u32);
    framed.put_slice(&msg);
    framed.freeze()
}

fn spawn_unary_server<F, Fut>(listener: TcpListener, handler: F) -> tokio::task::JoinHandle<()>
where
    F: Fn(String, Bytes) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = (&'static str, Vec<u8>)> + Send + 'static,
{
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let io = TokioIo::new(stream);
            let handler = handler.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let handler = handler.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        let Ok(collected) = req.into_body().collect().await else {
                            return Ok::<_, Infallible>(Response::new(UnaryGrpcBody::status("1")));
                        };
                        let body = collected.to_bytes();
                        let payload = if body.len() >= 5 && body[0] == 0 {
                            let msg_len =
                                u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
                            body.slice(5..5 + msg_len)
                        } else {
                            Bytes::new()
                        };
                        let (grpc_status, resp_msg) = handler(path, payload).await;
                        let body = if grpc_status == "0" {
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                            UnaryGrpcBody::with_trailers(grpc_frame(resp_msg), trailers)
                        } else {
                            UnaryGrpcBody::status(grpc_status)
                        };
                        let mut resp = Response::new(body);
                        *resp.status_mut() = StatusCode::OK;
                        resp.headers_mut()
                            .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .http2_only()
                    .serve_connection(io, svc)
                    .await;
            });
        }
    })
}

fn spawn_tikv_server(listener: TcpListener, state: Arc<MockState>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let io = TokioIo::new(stream);
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let state = Arc::clone(&state);
                    async move {
                        let path = req.uri().path().to_owned();
                        if path == "/tikvpb.Tikv/BatchCommands" {
                            let (tx, rx) = mpsc::unbounded_channel();
                            let mut body = req.into_body();
                            tokio::spawn(async move {
                                let mut buf = BytesMut::new();
                                while let Some(Ok(frame)) = body.frame().await {
                                    if let Ok(data) = frame.into_data() {
                                        buf.extend_from_slice(&data);
                                        while buf.len() >= 5 {
                                            let len = u32::from_be_bytes([
                                                buf[1], buf[2], buf[3], buf[4],
                                            ])
                                                as usize;
                                            if buf.len() < 5 + len {
                                                break;
                                            }
                                            let payload = buf.split_to(5 + len).split_off(5);
                                            let batch =
                                                BatchCommandsRequest::decode(payload).unwrap();
                                            for (id, sub) in
                                                batch.request_ids.into_iter().zip(batch.requests)
                                            {
                                                let tx = tx.clone();
                                                let state = Arc::clone(&state);
                                                tokio::spawn(async move {
                                                    if let Some(
                                                        batch_commands_request::request::Cmd::Scan(
                                                            scan_req,
                                                        ),
                                                    ) = sub.cmd
                                                    {
                                                        let resp =
                                                            handle_scan(&state, scan_req).await;
                                                        let batch_resp = BatchCommandsResponse {
                                                            responses: vec![
                                                                batch_commands_response::Response {
                                                                    cmd: Some(
                                                                        batch_commands_response::response::Cmd::Scan(resp),
                                                                    ),
                                                                },
                                                            ],
                                                            request_ids: vec![id],
                                                            ..Default::default()
                                                        };
                                                        let _ = tx.send(Frame::data(grpc_frame(
                                                            batch_resp.encode_to_vec(),
                                                        )));
                                                    }
                                                });
                                            }
                                        }
                                    }
                                }
                            });
                            let body: RespBody = Box::pin(StreamGrpcBody { rx });
                            let mut resp = Response::new(body);
                            *resp.status_mut() = StatusCode::OK;
                            resp.headers_mut()
                                .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
                            return Ok::<_, Infallible>(resp);
                        }

                        let body = match req.into_body().collect().await {
                            Ok(c) => c.to_bytes(),
                            Err(_) => return Ok(Response::new(UnaryGrpcBody::status("1"))),
                        };
                        let payload = if body.len() >= 5 && body[0] == 0 {
                            let msg_len =
                                u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
                            body.slice(5..5 + msg_len)
                        } else {
                            Bytes::new()
                        };
                        let resp_body = match path.as_str() {
                            "/tikvpb.Tikv/KvScan" => {
                                let scan_req = kvrpcpb::ScanRequest::decode(payload).unwrap();
                                let scan_resp = handle_scan(&state, scan_req).await.encode_to_vec();
                                let mut trailers = HeaderMap::new();
                                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                                UnaryGrpcBody::with_trailers(grpc_frame(scan_resp), trailers)
                            }
                            _ => UnaryGrpcBody::status("12"),
                        };
                        let mut resp = Response::new(resp_body);
                        *resp.status_mut() = StatusCode::OK;
                        resp.headers_mut()
                            .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .http2_only()
                    .serve_connection(io, svc)
                    .await;
            });
        }
    })
}

async fn handle_scan(state: &MockState, req: kvrpcpb::ScanRequest) -> kvrpcpb::ScanResponse {
    let ctx = req.context.unwrap_or_default();
    state.recorded_scans.lock().push(RecordedScan {
        priority: ctx.priority,
        request_source: ctx.request_source,
        max_execution_duration_ms: ctx.max_execution_duration_ms,
    });
    let gate = state.scan_gates.lock().pop_front();
    if let Some(gate) = gate {
        let _ = gate.await;
    }
    let pairs = state
        .data
        .lock()
        .range(req.start_key..)
        .take_while(|(k, _)| req.end_key.is_empty() || k.as_slice() < req.end_key.as_slice())
        .take(req.limit as usize)
        .map(|(k, v)| kvrpcpb::KvPair {
            key: k.clone(),
            value: v.clone(),
            ..Default::default()
        })
        .collect();
    kvrpcpb::ScanResponse {
        pairs,
        ..Default::default()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedScan {
    priority: i32,
    request_source: String,
    max_execution_duration_ms: u64,
}

#[derive(Default)]
struct MockState {
    data: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
    scan_gates: Mutex<VecDeque<oneshot::Receiver<()>>>,
    recorded_scans: Mutex<Vec<RecordedScan>>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poc_storage_delegates_to_tikv_store_and_recovers_via_meta_read_policy() {
    let state = Arc::new(MockState::default());
    state.data.lock().insert(b"m1".to_vec(), b"v1".to_vec());
    state.data.lock().insert(b"m2".to_vec(), b"v2".to_vec());

    let leader = metapb::Peer {
        id: 101,
        store_id: 1,
        ..Default::default()
    };
    let region = metapb::Region {
        id: 1,
        region_epoch: Some(metapb::RegionEpoch {
            conf_ver: 1,
            version: 1,
        }),
        peers: vec![leader.clone()],
        ..Default::default()
    };

    let tikv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tikv_addr = tikv_listener.local_addr().unwrap().to_string();
    let _tikv_task = spawn_tikv_server(tikv_listener, Arc::clone(&state));

    let pd_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pd_addr = pd_listener.local_addr().unwrap().to_string();
    let pd_addr_copy = pd_addr.clone();
    let _pd_task = spawn_unary_server(pd_listener, move |path, payload| {
        let pd_addr = pd_addr_copy.clone();
        let tikv_addr = tikv_addr.clone();
        let region = region.clone();
        let leader = leader.clone();
        async move {
            let header = Some(pdpb::ResponseHeader {
                cluster_id: 77,
                ..Default::default()
            });
            match path.as_str() {
                "/pdpb.PD/GetMembers" => {
                    let member = pdpb::Member {
                        member_id: 1,
                        client_urls: vec![pd_addr],
                        ..Default::default()
                    };
                    (
                        "0",
                        pdpb::GetMembersResponse {
                            header,
                            members: vec![member.clone()],
                            leader: Some(member),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    )
                }
                "/pdpb.PD/GetRegion" | "/pdpb.PD/GetPrevRegion" => (
                    "0",
                    pdpb::GetRegionResponse {
                        header,
                        region: Some(region),
                        leader: Some(leader),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ),
                "/pdpb.PD/GetStore" => {
                    let req = pdpb::GetStoreRequest::decode(payload).unwrap();
                    (
                        "0",
                        pdpb::GetStoreResponse {
                            header,
                            store: Some(metapb::Store {
                                id: req.store_id,
                                address: tikv_addr,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    )
                }
                // Let background etcd safe-point probe fail quickly as UNIMPLEMENTED.
                _ => ("12", Vec::new()),
            }
        }
    });

    let raw_storage = TiKVDriver::new()
        .with_options([with_tikv_connections(1)])
        .open(&format!("tikv://{pd_addr}"))
        .await
        .unwrap();
    let storage = raw_storage
        .into_any_arc()
        .and_then(|a| a.downcast::<TikvStore>().ok())
        .expect("TiKVDriver must return TikvStore");
    storage.safe_point_cache().update(0, Instant::now());

    // Deterministic local Probe timeout test (no wall-clock upper bound that flakes on busy CI):
    // block the first scan RPC indefinitely on `gate_rx` until *after* `retry_budgeted` succeeds,
    // proving attempt 0 failed via the local 200ms Probe timeout and attempt 1 recovered.
    let policy = MetaReadPolicy {
        probe_timeout: Duration::from_millis(200),
        retry_backoffs: vec![Duration::from_millis(10), Duration::from_millis(20)],
        jitter_percent: 0,
        max_retry_budget: Some(Duration::from_secs(30)),
        ..MetaReadPolicy::default()
    };
    let (gate_tx, gate_rx) = oneshot::channel();
    state.scan_gates.lock().push_back(gate_rx);

    let attempts = AtomicUsize::new(0);
    let attempt_errors = Arc::new(Mutex::new(Vec::new()));
    let attempt_errors_cb = Arc::clone(&attempt_errors);
    let pairs = policy
        .retry_budgeted(
            Duration::from_secs(60),
            None,
            MetaReadPolicy::is_retryable_meta_error,
            || {
                let n = attempts.fetch_add(1, Ordering::SeqCst);
                let snap = storage.get_snapshot(new_version(100));
                let tier = if n == 0 {
                    MetaReadTier::Probe
                } else {
                    MetaReadTier::FullLoad
                };
                policy.apply_snapshot_options(
                    snap.as_ref(),
                    tier,
                    tidb_kv::option::InternalTxnMeta,
                );
                let attempt_errors_cb = Arc::clone(&attempt_errors_cb);
                async move {
                    let res = async {
                        let mut it = snap.iter(&Key::default(), &Key::default()).await?;
                        let mut rows = Vec::new();
                        while it.valid() {
                            rows.push((it.key().0.clone(), it.value().to_vec()));
                            it.next().await?;
                        }
                        it.close();
                        Ok::<_, tidb_base::Error>(rows)
                    }
                    .await;
                    if let Err(err) = &res {
                        attempt_errors_cb.lock().push(err.clone());
                    }
                    res
                }
            },
        )
        .await
        .unwrap();

    // Release the stalled first scan RPC only after attempt 1 has already succeeded.
    let _ = gate_tx.send(());

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let errs = attempt_errors.lock().clone();
    assert_eq!(errs.len(), 1, "expected exactly 1 Probe timeout error");
    assert!(
        MetaReadPolicy::is_retryable_meta_error(&errs[0]),
        "Probe timeout error must be retryable: {}",
        errs[0]
    );
    assert!(
        errs[0]
            .to_string()
            .contains("KV read timed out after 200ms"),
        "expected local 200ms Probe timeout error, got: {}",
        errs[0]
    );
    assert_eq!(
        pairs,
        vec![
            (b"m1".to_vec(), b"v1".to_vec()),
            (b"m2".to_vec(), b"v2".to_vec()),
        ]
    );

    // Match client-go `txnsnapshot/scan.go:265` and `#591`'s `poc-kv` scan semantics:
    // `ScanRequest` keeps the default 60s `ReadTimeoutMedium` on the wire while `KVStreamScanner`
    // enforces `MetaReadTier::Probe` / `FullLoad` locally per attempt (attempt 1 succeeded while
    // attempt 0's mock RPC was still blocked on `gate_rx`).
    //
    // On the wire the source carries client-go's `patchRequestSource` prefix
    // (`internal/locate/region_request.go:990-991`, `:2147-2169`): each attempt is a new
    // first-try request to the leader peer (`replica_selector.go:641-649`), so `leader_`.
    let recorded = state.recorded_scans.lock().clone();
    assert_eq!(recorded.len(), 2);
    assert_eq!(
        recorded[0],
        RecordedScan {
            priority: kvrpcpb::CommandPri::High as i32,
            request_source: "leader_internal_others".to_owned(),
            max_execution_duration_ms: 60_000,
        }
    );
    assert_eq!(
        recorded[1],
        RecordedScan {
            priority: kvrpcpb::CommandPri::High as i32,
            request_source: "leader_internal_others".to_owned(),
            max_execution_duration_ms: 60_000,
        }
    );

    // Verify SafePointCache is shared with embedded TikvStore and 9006 skips retries cleanly.
    storage.safe_point_cache().update(500, Instant::now());
    let fail_attempts = AtomicUsize::new(0);
    let err = policy
        .retry_budgeted(
            Duration::from_secs(10),
            None,
            MetaReadPolicy::is_retryable_meta_error,
            || {
                fail_attempts.fetch_add(1, Ordering::SeqCst);
                let snap = storage.get_snapshot(new_version(100));
                async move {
                    match snap.iter(&Key::default(), &Key::default()).await {
                        Ok(_) => panic!("expected 9006 ErrGCTooEarly"),
                        Err(e) => Err::<(), _>(e),
                    }
                }
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), tidb_base::errno::ErrGCTooEarly as isize);
    assert_eq!(fail_attempts.load(Ordering::SeqCst), 1);
}
