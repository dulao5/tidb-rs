//! Integration tests for streaming `TikvSnapshot` / `TikvTxn` scans, `SafePointCache`,
//! `RCCheckTS` rejection, `SnapshotInterceptor`, `KillCancel`, local per-attempt
//! `TiKVClientReadTimeout` (`#481` recovery), and `TikvTxn::set_vars`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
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
use tidb_base::Error;
use tidb_kv::kv::{
    BatchGetOption, GetOption, Iterator as KvIterator, KvFuture, Oracle, PriorityHigh, RCCheckTS,
    Snapshot, SnapshotInterceptor, Storage, TxnOption, ValueEntry,
};
use tidb_kv::option::{
    CollectRuntimeStats, ExplicitRequestSourceType, InternalTxnMeta, IsolationLevel,
    KvExecCounterHook, NotFillCache, Priority, RPCInterceptor, RequestSourceInternal,
    RequestSourceType, ResourceGroupName, ResourceGroupTag, ResourceGroupTagger, SampleStep,
    ScanBatchSize, SnapInterceptor, TaskID, TiKVClientReadTimeout,
};
use tidb_kv::version::new_version;
use tidb_kv::{Context, Key};
use tidb_memory::sqlkiller::{KillSignal, MaxExecTimeExceeded, QueryInterrupted, SqlKiller};
use tidb_runtime::KillCancel;
use tidb_store::SafePointCache;
use tidb_store::driver::TikvStore;
use tikv_client::proto::{kvrpcpb, metapb, pdpb};
use tikv_client::{BatchConfig, Config, TransactionClient};
use tokio::net::TcpListener;

#[derive(Default)]
struct GrpcBody {
    data: Option<Bytes>,
    trailers: Option<HeaderMap>,
}

impl GrpcBody {
    fn with_trailers(data: Bytes, trailers: HeaderMap) -> Self {
        Self {
            data: Some(data).filter(|d| !d.is_empty()),
            trailers: Some(trailers),
        }
    }
}

impl hyper::body::Body for GrpcBody {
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

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedContext {
    method: &'static str,
    priority: i32,
    request_source: String,
    not_fill_cache: bool,
    task_id: u64,
    resource_group_tag: Vec<u8>,
    resource_group_name: String,
    max_execution_duration_ms: u64,
    scan_reverse: bool,
    scan_limit: u32,
    scan_sample_step: u32,
}

impl RecordedContext {
    fn from_proto(
        method: &'static str,
        ctx: Option<&kvrpcpb::Context>,
        scan_reverse: bool,
        scan_limit: u32,
        scan_sample_step: u32,
    ) -> Self {
        let c = ctx.cloned().unwrap_or_default();
        Self {
            method,
            priority: c.priority,
            request_source: c.request_source,
            not_fill_cache: c.not_fill_cache,
            task_id: c.task_id,
            resource_group_tag: c.resource_group_tag,
            resource_group_name: c
                .resource_control_context
                .map(|r| r.resource_group_name)
                .unwrap_or_default(),
            max_execution_duration_ms: c.max_execution_duration_ms,
            scan_reverse,
            scan_limit,
            scan_sample_step,
        }
    }
}

struct StreamGrpcBody {
    rx: tokio::sync::mpsc::UnboundedReceiver<Result<Frame<Bytes>, Infallible>>,
}

impl hyper::body::Body for StreamGrpcBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.rx.poll_recv(cx)
    }
}

enum ServerGrpcBody {
    Unary(GrpcBody),
    Stream(StreamGrpcBody),
}

impl hyper::body::Body for ServerGrpcBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        match self.get_mut() {
            Self::Unary(b) => Pin::new(b).poll_frame(cx),
            Self::Stream(b) => Pin::new(b).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Unary(b) => b.is_end_stream(),
            Self::Stream(b) => b.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Unary(b) => b.size_hint(),
            Self::Stream(b) => b.size_hint(),
        }
    }
}

#[derive(Default)]
struct MockState {
    data: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
    locked_keys: Mutex<HashMap<Vec<u8>, kvrpcpb::KeyError>>,
    recorded: Mutex<Vec<RecordedContext>>,
    scan_delays: Mutex<VecDeque<Duration>>,
    get_delays: Mutex<VecDeque<Duration>>,
    next_exec_details_v2: Mutex<VecDeque<kvrpcpb::ExecDetailsV2>>,
    scan_errors: Mutex<VecDeque<kvrpcpb::KeyError>>,
    scan_calls: AtomicU64,
    tso_calls: AtomicU64,
    tso_physical: AtomicU64,
    tso_delay_ms: AtomicU64,
    store_safe_ts: AtomicU64,
    cop_busy_remaining: AtomicU64,
    on_scan_hook: Mutex<Option<Box<dyn Fn() + Send>>>,
}

struct MockCluster {
    store: TikvStore,
    tikv_addr: String,
    safe_point: Arc<SafePointCache>,
    state: Arc<MockState>,
    _tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl MockCluster {
    async fn start(split_keys: &[&[u8]]) -> Self {
        let state = Arc::new(MockState::default());
        let leader = metapb::Peer {
            id: 101,
            store_id: 1,
            ..Default::default()
        };

        let mut enc_splits: Vec<Vec<u8>> = split_keys
            .iter()
            .map(|k| tikv_client::Key::from(k.to_vec()).to_encoded().into())
            .collect();
        enc_splits.sort();

        let mut regions = Vec::new();
        for idx in 0..=enc_splits.len() {
            let start_key = if idx == 0 {
                Vec::new()
            } else {
                enc_splits[idx - 1].clone()
            };
            let end_key = if idx < enc_splits.len() {
                enc_splits[idx].clone()
            } else {
                Vec::new()
            };
            regions.push(metapb::Region {
                id: (idx + 1) as u64,
                start_key,
                end_key,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![leader.clone()],
                ..Default::default()
            });
        }

        let tikv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tikv_addr = tikv_listener.local_addr().unwrap().to_string();
        let tikv_state = Arc::clone(&state);
        let tikv_task = spawn_grpc_server(
            tikv_listener,
            Arc::clone(&tikv_state),
            move |path, payload| {
                let state = Arc::clone(&tikv_state);
                async move { handle_tikv_rpc(&state, &path, payload).await }
            },
        );

        let pd_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_addr = pd_listener.local_addr().unwrap().to_string();
        let pd_addr_copy = pd_addr.clone();
        let tikv_addr_for_pd = tikv_addr.clone();
        let pd_state = Arc::clone(&state);
        let pd_task = spawn_grpc_server(pd_listener, pd_state, move |path, payload| {
            let pd_addr = pd_addr_copy.clone();
            let tikv_addr = tikv_addr_for_pd.clone();
            let regions = regions.clone();
            let leader = leader.clone();
            async move { handle_pd_rpc(&pd_addr, &tikv_addr, &regions, &leader, &path, payload) }
        });

        let cfg = Config::default().with_batch(BatchConfig {
            max_batch_size: 0,
            ..Default::default()
        });
        let client = TransactionClient::new_with_config(vec![pd_addr], cfg)
            .await
            .unwrap();
        let safe_point = Arc::new(SafePointCache::new());
        safe_point.update(0, Instant::now());
        let store = TikvStore::new_with_safe_point(Arc::new(client), None, Arc::clone(&safe_point))
            .unwrap();

        Self {
            store,
            tikv_addr,
            safe_point,
            state,
            _tasks: vec![tikv_task, pd_task],
        }
    }

    fn set_kv(&self, k: &[u8], v: &[u8]) {
        self.state.data.lock().insert(k.to_vec(), v.to_vec());
    }

    fn take_recorded(&self) -> Vec<RecordedContext> {
        std::mem::take(&mut *self.state.recorded.lock())
    }
}

fn spawn_grpc_server<F, Fut>(
    listener: TcpListener,
    state: Arc<MockState>,
    handler: F,
) -> tokio::task::JoinHandle<()>
where
    F: Fn(String, Bytes) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Vec<u8>> + Send + 'static,
{
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let io = TokioIo::new(stream);
            let handler = handler.clone();
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let handler = handler.clone();
                    let state = Arc::clone(&state);
                    async move {
                        let path = req.uri().path().to_owned();
                        if path == "/pdpb.PD/Tso" {
                            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
                            let mut body = req.into_body();
                            tokio::spawn(async move {
                                let mut buf = BytesMut::new();
                                while let Some(Ok(frame)) = body.frame().await {
                                    if let Ok(data) = frame.into_data() {
                                        buf.extend_from_slice(&data);
                                        while buf.len() >= 5 {
                                            let msg_len = u32::from_be_bytes([
                                                buf[1], buf[2], buf[3], buf[4],
                                            ])
                                                as usize;
                                            if buf.len() < 5 + msg_len {
                                                break;
                                            }
                                            let _hdr = buf.split_to(5);
                                            let payload = buf.split_to(msg_len).freeze();
                                            let tso_req =
                                                pdpb::TsoRequest::decode(payload).unwrap();
                                            let delay_ms =
                                                state.tso_delay_ms.load(Ordering::SeqCst);
                                            if delay_ms > 0 {
                                                tokio::time::sleep(Duration::from_millis(delay_ms))
                                                    .await;
                                            }
                                            let call =
                                                state.tso_calls.fetch_add(1, Ordering::SeqCst) + 1;
                                            let phys =
                                                state.tso_physical.load(Ordering::SeqCst).max(1000)
                                                    as i64;
                                            let resp_msg = pdpb::TsoResponse {
                                                header: Some(pdpb::ResponseHeader {
                                                    cluster_id: 42,
                                                    ..Default::default()
                                                }),
                                                count: tso_req.count.max(1),
                                                timestamp: Some(pdpb::Timestamp {
                                                    physical: phys,
                                                    logical: call as i64,
                                                    suffix_bits: 0,
                                                }),
                                            }
                                            .encode_to_vec();
                                            let mut framed =
                                                BytesMut::with_capacity(5 + resp_msg.len());
                                            framed.put_u8(0);
                                            framed.put_u32(resp_msg.len() as u32);
                                            framed.put_slice(&resp_msg);
                                            if tx.send(Ok(Frame::data(framed.freeze()))).is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
                                let mut trailers = HeaderMap::new();
                                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                                let _ = tx.send(Ok(Frame::trailers(trailers)));
                            });
                            let mut resp =
                                Response::new(ServerGrpcBody::Stream(StreamGrpcBody { rx }));
                            *resp.status_mut() = StatusCode::OK;
                            resp.headers_mut()
                                .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
                            return Ok::<_, Infallible>(resp);
                        }

                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        assert!(
                            body.len() >= 5 && body[0] == 0,
                            "expected uncompressed gRPC frame for {path}"
                        );
                        let msg_len =
                            u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
                        let payload = body.slice(5..5 + msg_len);
                        let resp_msg = handler(path, payload).await;
                        let mut framed = BytesMut::with_capacity(5 + resp_msg.len());
                        framed.put_u8(0);
                        framed.put_u32(resp_msg.len() as u32);
                        framed.put_slice(&resp_msg);
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let mut resp = Response::new(ServerGrpcBody::Unary(
                            GrpcBody::with_trailers(framed.freeze(), trailers),
                        ));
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

fn handle_pd_rpc(
    pd_addr: &str,
    tikv_addr: &str,
    regions: &[metapb::Region],
    leader: &metapb::Peer,
    path: &str,
    payload: Bytes,
) -> Vec<u8> {
    let header = Some(pdpb::ResponseHeader {
        cluster_id: 42,
        ..Default::default()
    });
    match path {
        "/pdpb.PD/GetMembers" => {
            let member = pdpb::Member {
                member_id: 1,
                client_urls: vec![pd_addr.to_owned()],
                ..Default::default()
            };
            pdpb::GetMembersResponse {
                header,
                members: vec![member.clone()],
                leader: Some(member),
                ..Default::default()
            }
            .encode_to_vec()
        }
        "/pdpb.PD/GetRegion" => {
            let req = pdpb::GetRegionRequest::decode(payload).unwrap();
            let region = regions
                .iter()
                .find(|r| {
                    r.start_key <= req.region_key
                        && (r.end_key.is_empty() || req.region_key < r.end_key)
                })
                .cloned()
                .unwrap();
            pdpb::GetRegionResponse {
                header,
                region: Some(region),
                leader: Some(leader.clone()),
                ..Default::default()
            }
            .encode_to_vec()
        }
        "/pdpb.PD/GetPrevRegion" => {
            let req = pdpb::GetRegionRequest::decode(payload).unwrap();
            let region = if req.region_key.is_empty() {
                regions.last().cloned().unwrap()
            } else {
                regions
                    .iter()
                    .find(|r| {
                        r.start_key < req.region_key
                            && (r.end_key.is_empty() || req.region_key <= r.end_key)
                    })
                    .cloned()
                    .unwrap()
            };
            pdpb::GetRegionResponse {
                header,
                region: Some(region),
                leader: Some(leader.clone()),
                ..Default::default()
            }
            .encode_to_vec()
        }
        "/pdpb.PD/GetStore" => {
            let req = pdpb::GetStoreRequest::decode(payload).unwrap();
            pdpb::GetStoreResponse {
                header,
                store: Some(metapb::Store {
                    id: req.store_id,
                    address: tikv_addr.to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec()
        }
        "/pdpb.PD/GetAllStores" => pdpb::GetAllStoresResponse {
            header,
            stores: vec![metapb::Store {
                id: 1,
                address: tikv_addr.to_owned(),
                state: metapb::StoreState::Up as i32,
                ..Default::default()
            }],
        }
        .encode_to_vec(),
        other => panic!("unexpected PD RPC: {other}"),
    }
}

async fn handle_tikv_rpc(state: &MockState, path: &str, payload: Bytes) -> Vec<u8> {
    match path {
        "/tikvpb.Tikv/KvGet" => {
            let req = kvrpcpb::GetRequest::decode(payload).unwrap();
            state.recorded.lock().push(RecordedContext::from_proto(
                "get",
                req.context.as_ref(),
                false,
                0,
                0,
            ));
            let delay = state.get_delays.lock().pop_front();
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            let val = state.data.lock().get(&req.key).cloned().unwrap_or_default();
            let exec_details_v2 = state.next_exec_details_v2.lock().pop_front();
            kvrpcpb::GetResponse {
                value: val,
                exec_details_v2: exec_details_v2.map(Box::new),
                ..Default::default()
            }
            .encode_to_vec()
        }
        "/tikvpb.Tikv/KvBatchGet" => {
            let req = kvrpcpb::BatchGetRequest::decode(payload).unwrap();
            state.recorded.lock().push(RecordedContext::from_proto(
                "batch_get",
                req.context.as_ref(),
                false,
                0,
                0,
            ));
            let data = state.data.lock();
            let pairs = req
                .keys
                .into_iter()
                .filter_map(|k| {
                    data.get(&k).map(|v| kvrpcpb::KvPair {
                        key: k,
                        value: v.clone(),
                        ..Default::default()
                    })
                })
                .collect();
            let exec_details_v2 = state.next_exec_details_v2.lock().pop_front();
            kvrpcpb::BatchGetResponse {
                pairs,
                exec_details_v2: exec_details_v2.map(Box::new),
                ..Default::default()
            }
            .encode_to_vec()
        }
        "/tikvpb.Tikv/KvScan" => {
            let req = kvrpcpb::ScanRequest::decode(payload).unwrap();
            state.scan_calls.fetch_add(1, Ordering::SeqCst);
            state.recorded.lock().push(RecordedContext::from_proto(
                "scan",
                req.context.as_ref(),
                req.reverse,
                req.limit,
                req.sample_step,
            ));
            if let Some(hook) = state.on_scan_hook.lock().take() {
                hook();
            }
            let delay = state.scan_delays.lock().pop_front();
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            if let Some(err) = state.scan_errors.lock().pop_front() {
                return kvrpcpb::ScanResponse {
                    error: Some(Box::new(err)),
                    ..Default::default()
                }
                .encode_to_vec();
            }
            let data = state.data.lock();
            let locks = state.locked_keys.lock();
            let step = usize::try_from(req.sample_step.max(1)).unwrap_or(1);
            let to_pair = |(key, value): (&Vec<u8>, &Vec<u8>)| {
                if let Some(err) = locks.get(key) {
                    kvrpcpb::KvPair {
                        error: Some(Box::new(err.clone())),
                        key: key.clone(),
                        value: Vec::new(),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::KvPair {
                        key: key.clone(),
                        value: if req.key_only {
                            Vec::new()
                        } else {
                            value.clone()
                        },
                        ..Default::default()
                    }
                }
            };
            let pairs = if !req.reverse {
                data.range(req.start_key.clone()..)
                    .take_while(|(k, _)| {
                        req.end_key.is_empty() || k.as_slice() < req.end_key.as_slice()
                    })
                    .step_by(step)
                    .take(req.limit as usize)
                    .map(to_pair)
                    .collect()
            } else {
                let iter: Box<dyn Iterator<Item = (&Vec<u8>, &Vec<u8>)>> =
                    if req.start_key.is_empty() {
                        Box::new(data.range(req.end_key.clone()..).rev())
                    } else if req.end_key.as_slice() < req.start_key.as_slice() {
                        Box::new(data.range(req.end_key.clone()..req.start_key.clone()).rev())
                    } else {
                        Box::new(std::iter::empty())
                    };
                iter.step_by(step)
                    .take(req.limit as usize)
                    .map(to_pair)
                    .collect()
            };
            kvrpcpb::ScanResponse {
                pairs,
                ..Default::default()
            }
            .encode_to_vec()
        }
        "/tikvpb.Tikv/Coprocessor" => {
            let req = tikv_client::proto::coprocessor::Request::decode(payload).unwrap();
            state.recorded.lock().push(RecordedContext::from_proto(
                "Coprocessor",
                req.context.as_ref(),
                false,
                0,
                0,
            ));
            let busy = {
                let mut cur = state.cop_busy_remaining.load(Ordering::SeqCst);
                loop {
                    let Some(next) = cur.checked_sub(1) else {
                        break false;
                    };
                    match state.cop_busy_remaining.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => break true,
                        Err(actual) => cur = actual,
                    }
                }
            };
            let resp = if busy {
                tikv_client::proto::coprocessor::Response {
                    region_error: Some(Box::new(tikv_client::proto::errorpb::Error {
                        server_is_busy: Some(tikv_client::proto::errorpb::ServerIsBusy {
                            reason: "mock busy".to_owned(),
                            backoff_ms: 1,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }
            } else {
                tikv_client::proto::coprocessor::Response {
                    data: b"cop-ok".to_vec(),
                    ..Default::default()
                }
            };
            resp.encode_to_vec()
        }
        "/tikvpb.Tikv/GetStoreSafeTS" => {
            let _req = kvrpcpb::StoreSafeTsRequest::decode(payload).unwrap();
            kvrpcpb::StoreSafeTsResponse {
                safe_ts: state.store_safe_ts.load(Ordering::SeqCst),
            }
            .encode_to_vec()
        }
        "/grpc.health.v1.Health/Check" => {
            #[derive(prost::Message)]
            struct HealthCheckResponse {
                #[prost(int32, tag = "1")]
                status: i32,
            }
            HealthCheckResponse { status: 1 }.encode_to_vec()
        }
        other => panic!("unexpected TiKV RPC: {other}"),
    }
}

async fn drain_iter(mut it: Box<dyn KvIterator + '_>) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
    let mut out = Vec::new();
    while it.valid() {
        out.push((it.key().0.clone(), it.value().to_vec()));
        it.next().await?;
    }
    assert!(!it.valid());
    assert!(it.key().is_empty());
    assert!(it.value().is_empty());
    it.close();
    assert!(!it.valid());
    assert!(it.key().is_empty());
    assert!(it.value().is_empty());
    Ok(out)
}

#[tokio::test]
async fn streaming_forward_reverse_bounds_and_multi_region() {
    let cluster = MockCluster::start(&[b"g", b"p"]).await;
    let seed = [
        (b"a1".as_slice(), b"va1".as_slice()),
        (b"a2\0", b"va2z"),
        (b"g", b"vg"),
        (b"h1", b"vh1"),
        (b"p", b"vp"),
        (b"z9\0", b"vz9z"),
    ];
    for (k, v) in seed {
        cluster.set_kv(k, v);
    }

    let snap = cluster.store.get_snapshot(new_version(100));
    snap.set_option(ScanBatchSize, Box::new(2isize));

    // Full forward scan across 3 regions with batch_size=2.
    let got_fwd = drain_iter(snap.iter(&Key::default(), &Key::default()).await.unwrap())
        .await
        .unwrap();
    let expected_fwd: Vec<(Vec<u8>, Vec<u8>)> =
        seed.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
    assert_eq!(got_fwd, expected_fwd);

    // Lazy paging check: creating the iterator fetches only the first page before stepping.
    let before = cluster.state.scan_calls.load(Ordering::SeqCst);
    let mut partial = snap.iter(&Key::default(), &Key::default()).await.unwrap();
    assert!(partial.valid());
    assert_eq!(cluster.state.scan_calls.load(Ordering::SeqCst) - before, 1);
    partial.close();

    // Exact trailing-`\0` bounds: [a2\0, z9\0) must include a2\0 and exclude z9\0.
    let bounded = drain_iter(
        snap.iter(&Key(b"a2\0".to_vec()), &Key(b"z9\0".to_vec()))
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        bounded,
        vec![
            (b"a2\0".to_vec(), b"va2z".to_vec()),
            (b"g".to_vec(), b"vg".to_vec()),
            (b"h1".to_vec(), b"vh1".to_vec()),
            (b"p".to_vec(), b"vp".to_vec()),
        ]
    );

    // Reverse across 3 regions (covering GetPrevRegion + empty start_key on region 1).
    let got_rev = drain_iter(
        snap.iter_reverse(&Key::default(), &Key::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let expected_rev: Vec<(Vec<u8>, Vec<u8>)> = expected_fwd.iter().cloned().rev().collect();
    assert_eq!(got_rev, expected_rev);

    // Bounded reverse: [g, p) -> h1, g.
    let bounded_rev = drain_iter(
        snap.iter_reverse(&Key(b"p".to_vec()), &Key(b"g".to_vec()))
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        bounded_rev,
        vec![
            (b"h1".to_vec(), b"vh1".to_vec()),
            (b"g".to_vec(), b"vg".to_vec()),
        ]
    );

    // Crossed / equal bounds issue zero RPCs and yield invalid iterator.
    let rpcs_before = cluster.state.scan_calls.load(Ordering::SeqCst);
    let mut empty_fwd = snap
        .iter(&Key(b"k".to_vec()), &Key(b"k".to_vec()))
        .await
        .unwrap();
    assert!(!empty_fwd.valid());
    assert!(empty_fwd.key().is_empty());
    assert!(empty_fwd.value().is_empty());
    assert!(empty_fwd.next().await.is_err());

    let mut empty_rev = snap
        .iter_reverse(&Key(b"b".to_vec()), &Key(b"c".to_vec()))
        .await
        .unwrap();
    assert!(!empty_rev.valid());
    assert!(empty_rev.next().await.is_err());
    assert_eq!(cluster.state.scan_calls.load(Ordering::SeqCst), rpcs_before);
}

#[tokio::test]
async fn context_forwarding_and_max_ts_no_client_cache() {
    let cluster = MockCluster::start(&[b"m"]).await;
    cluster.set_kv(b"k1", b"v1");
    cluster.set_kv(b"k2", b"v2");

    let snap = cluster.store.get_snapshot(new_version(200));
    snap.set_option(Priority, Box::new(PriorityHigh));
    snap.set_option(RequestSourceInternal, Box::new(true));
    snap.set_option(RequestSourceType, Box::new(InternalTxnMeta.to_owned()));
    snap.set_option(ExplicitRequestSourceType, Box::new("meta_sync".to_owned()));
    snap.set_option(NotFillCache, Box::new(true));
    snap.set_option(TaskID, Box::new(4242u64));
    snap.set_option(ResourceGroupTag, Box::new(b"tag1".to_vec()));
    snap.set_option(ResourceGroupName, Box::new("rg_meta".to_owned()));
    snap.set_option(SampleStep, Box::new(1u32));
    snap.set_option(ScanBatchSize, Box::new(32isize));
    snap.set_option(TiKVClientReadTimeout, Box::new(750u64));

    let ctx = Context::background();
    assert_eq!(
        snap.get(&ctx, &Key(b"k1".to_vec()), &[])
            .await
            .unwrap()
            .value,
        b"v1"
    );
    let _ = snap
        .batch_get(&ctx, &[Key(b"k1".to_vec()), Key(b"k2".to_vec())], &[])
        .await
        .unwrap();
    let _ = drain_iter(
        snap.iter_reverse(&Key(b"z".to_vec()), &Key(b"a".to_vec()))
            .await
            .unwrap(),
    )
    .await
    .unwrap();

    let rec = cluster.take_recorded();
    assert!(rec.len() >= 3);
    for (idx, r) in rec.iter().enumerate() {
        assert_eq!(r.priority, kvrpcpb::CommandPri::High as i32, "idx {idx}");
        // client-go `region_request.go:990-991` calls `patchRequestSource` (`:2147-2169`) on
        // every request sent through the replica selector: a first attempt, not stale, sends
        // `<replicaType>_<source>`, and `replicaType` is "leader" for the leader peer
        // (`replica_selector.go:641-649`). The mock cluster serves every request from the leader
        // on the first attempt.
        assert_eq!(
            r.request_source, "leader_internal_others_meta_sync",
            "idx {idx}"
        );
        assert!(r.not_fill_cache, "idx {idx}");
        assert_eq!(r.task_id, 4242, "idx {idx}");
        assert_eq!(r.resource_group_tag, b"tag1", "idx {idx}");
        assert_eq!(r.resource_group_name, "rg_meta", "idx {idx}");
        if r.method == "scan" {
            // client-go `scan.go:265` uses ReadTimeoutMedium (60s) on ScanRequest and never
            // inherits `snapshot.read_timeout` (750ms); `TiKVClientReadTimeout` is enforced
            // locally per attempt in `KVStreamScanner`.
            assert_eq!(r.max_execution_duration_ms, 60_000, "idx {idx}");
            assert!(r.scan_reverse);
            assert_eq!(r.scan_limit, 32);
            assert_eq!(r.scan_sample_step, 1);
        } else {
            assert_eq!(r.max_execution_duration_ms, 750, "idx {idx}");
        }
    }

    // MaxTS snapshots never reuse cached Get / Scan results when data updates on TiKV,
    // and retain client-rust's automatic High priority for MaxTS point gets.
    let max_snap = cluster.store.get_snapshot(new_version(u64::MAX));
    assert_eq!(
        max_snap
            .get(&ctx, &Key(b"k1".to_vec()), &[])
            .await
            .unwrap()
            .value,
        b"v1"
    );
    cluster.set_kv(b"k1", b"v1-updated");
    assert_eq!(
        max_snap
            .get(&ctx, &Key(b"k1".to_vec()), &[])
            .await
            .unwrap()
            .value,
        b"v1-updated"
    );
    let scanned = drain_iter(
        max_snap
            .iter(&Key(b"k1".to_vec()), &Key(b"k2".to_vec()))
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(scanned, vec![(b"k1".to_vec(), b"v1-updated".to_vec())]);

    let max_rec = cluster.take_recorded();
    assert_eq!(max_rec[0].method, "get");
    assert_eq!(max_rec[0].priority, kvrpcpb::CommandPri::High as i32);
    assert_eq!(max_rec[1].method, "get");
    assert_eq!(max_rec[1].priority, kvrpcpb::CommandPri::High as i32);
}

#[tokio::test]
async fn safepoint_check_visibility_enforced_on_empty_and_nonempty_scan_pages() {
    let cluster = MockCluster::start(&[b"m"]).await;
    cluster.set_kv(b"b1", b"vb1");
    cluster.set_kv(b"n1", b"vn1");

    // 1. Safe point behind snapshot TS fails with 9006 even on 0-row range scan!
    cluster.safe_point.update(500, Instant::now());
    let old_snap = cluster.store.get_snapshot(new_version(100));
    let err_empty = match old_snap
        .iter(&Key(b"z0".to_vec()), &Key(b"z9".to_vec()))
        .await
    {
        Ok(_) => panic!("expected 9006 on 0-row scan"),
        Err(e) => e,
    };
    assert_eq!(err_empty.code(), tidb_base::errno::ErrGCTooEarly as isize);

    let err_rev_empty = match old_snap
        .iter_reverse(&Key(b"z9".to_vec()), &Key(b"z0".to_vec()))
        .await
    {
        Ok(_) => panic!("expected 9006 on 0-row reverse scan"),
        Err(e) => e,
    };
    assert_eq!(
        err_rev_empty.code(),
        tidb_base::errno::ErrGCTooEarly as isize
    );

    // 2. Non-empty first page passes, then GC safe point advances before second page RPC -> 9006!
    cluster.safe_point.update(50, Instant::now());
    let snap = cluster.store.get_snapshot(new_version(100));
    snap.set_option(ScanBatchSize, Box::new(2isize));
    let mut it = snap.iter(&Key::default(), &Key::default()).await.unwrap();
    assert!(it.valid());
    assert_eq!(it.key().0, b"b1");
    cluster.safe_point.update(200, Instant::now());
    let page2_err = it.next().await.unwrap_err();
    assert_eq!(page2_err.code(), tidb_base::errno::ErrGCTooEarly as isize);

    // 3. Stale SafePointCache (>99s) fails with 9001 on 0-row scan.
    cluster
        .safe_point
        .update(0, Instant::now() - Duration::from_secs(120));
    let stale_err = match snap.iter(&Key(b"z0".to_vec()), &Key(b"z9".to_vec())).await {
        Ok(_) => panic!("expected 9001 when safe point cache expired"),
        Err(e) => e,
    };
    assert_eq!(
        stale_err.code(),
        tidb_base::errno::ErrPDServerTimeout as isize
    );
}

#[tokio::test]
async fn rc_check_ts_rejected_and_pair_lock_error_mapped() {
    let cluster = MockCluster::start(&[b"m"]).await;
    cluster.set_kv(b"k1", b"v1");
    cluster.set_kv(b"k2", b""); // empty resolved value -> skipped by scanner
    cluster.set_kv(b"k3", b"v3");

    // RCCheckTS rejected with zero RPCs on get, batch_get, iter, iter_reverse.
    let snap = cluster.store.get_snapshot(new_version(100));
    snap.set_option(IsolationLevel, Box::new(RCCheckTS));
    let ctx = Context::background();
    assert!(snap.get(&ctx, &Key(b"k1".to_vec()), &[]).await.is_err());
    assert!(
        snap.batch_get(&ctx, &[Key(b"k1".to_vec())], &[])
            .await
            .is_err()
    );
    assert!(snap.iter(&Key::default(), &Key::default()).await.is_err());
    assert!(
        snap.iter_reverse(&Key::default(), &Key::default())
            .await
            .is_err()
    );
    assert!(cluster.take_recorded().is_empty());

    // Pair-level lock with resolved value `k1` and resolved empty value `k2` (skipped).
    let lock_for = |k: &[u8]| kvrpcpb::KeyError {
        locked: Some(kvrpcpb::LockInfo {
            key: k.to_vec(),
            primary_lock: b"pk".to_vec(),
            lock_version: 200, // lock_version > start_ts => resolved via single-key Get without TXN check
            lock_ttl: 5000,
            ..Default::default()
        }),
        ..Default::default()
    };
    {
        let mut locks = cluster.state.locked_keys.lock();
        locks.insert(b"k1".to_vec(), lock_for(b"k1"));
        locks.insert(b"k2".to_vec(), lock_for(b"k2"));
    }
    let si_snap = cluster.store.get_snapshot(new_version(100));
    let pairs = drain_iter(
        si_snap
            .iter(&Key::default(), &Key::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        pairs,
        vec![
            (b"k1".to_vec(), b"v1".to_vec()),
            (b"k3".to_vec(), b"v3".to_vec()),
        ]
    );

    // Non-lock response KeyError (retryable) maps via extract_key_err to ErrTxnRetryable.
    cluster.state.locked_keys.lock().clear();
    cluster
        .state
        .scan_errors
        .lock()
        .push_back(kvrpcpb::KeyError {
            retryable: "stale retryable".to_owned(),
            ..Default::default()
        });
    let err = match si_snap.iter(&Key::default(), &Key::default()).await {
        Ok(_) => panic!("expected retryable KeyError"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("stale retryable"), "{err}");
}

#[tokio::test]
async fn snapshot_interceptor_non_recursive_and_short_lived_keys() {
    #[derive(Default)]
    struct SpyInterceptor {
        events: Mutex<Vec<&'static str>>,
    }

    impl SnapshotInterceptor for SpyInterceptor {
        fn on_get<'a>(
            &'a self,
            ctx: &'a Context,
            snap: &'a dyn Snapshot,
            k: &'a Key,
            options: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            self.events.lock().push("on_get");
            Box::pin(async move {
                if k.is_empty() {
                    return Err(Error::plain("MockErrOnGet"));
                }
                snap.get(ctx, k, options).await
            })
        }

        fn on_batch_get<'a>(
            &'a self,
            ctx: &'a Context,
            snap: &'a dyn Snapshot,
            keys: &'a [Key],
            options: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            self.events.lock().push("on_batch_get");
            Box::pin(async move {
                if keys.is_empty() {
                    return Err(Error::plain("MockErrOnBatchGet"));
                }
                snap.batch_get(ctx, keys, options).await
            })
        }

        fn on_iter<'a: 'f, 'f>(
            &'f self,
            snap: &'a dyn Snapshot,
            k: &'f Key,
            upper_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            self.events.lock().push("on_iter");
            Box::pin(async move {
                if k.is_empty() {
                    return Err(Error::plain("MockErrOnIter"));
                }
                snap.iter(k, upper_bound).await
            })
        }

        fn on_iter_reverse<'a: 'f, 'f>(
            &'f self,
            snap: &'a dyn Snapshot,
            k: &'f Key,
            lower_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            self.events.lock().push("on_iter_reverse");
            Box::pin(async move {
                if k.is_empty() {
                    return Err(Error::plain("MockErrOnIterReverse"));
                }
                snap.iter_reverse(k, lower_bound).await
            })
        }
    }

    let cluster = MockCluster::start(&[b"m"]).await;
    cluster.set_kv(b"k1", b"v1");
    cluster.set_kv(b"k2", b"v2");
    cluster.set_kv(b"k3", b"v3");

    let snap = cluster.store.get_snapshot(new_version(100));
    let spy = Arc::new(SpyInterceptor::default());
    snap.set_option(
        SnapInterceptor,
        Box::new(Arc::clone(&spy) as Arc<dyn SnapshotInterceptor>),
    );

    let ctx = Context::background();
    assert_eq!(
        snap.get(&ctx, &Key(b"k1".to_vec()), &[])
            .await
            .unwrap()
            .value,
        b"v1"
    );
    assert_eq!(
        snap.get(&ctx, &Key::default(), &[])
            .await
            .unwrap_err()
            .to_string(),
        "MockErrOnGet"
    );
    let bg = snap
        .batch_get(&ctx, &[Key(b"k2".to_vec()), Key(b"k3".to_vec())], &[])
        .await
        .unwrap();
    assert_eq!(bg.len(), 2);

    // Keys dropped immediately after `iter().await` while iterator lives for `'a`.
    let iter = {
        let k = Key(b"k1".to_vec());
        let upper = Key(b"k3".to_vec());
        snap.iter(&k, &upper).await.unwrap()
    };
    assert_eq!(
        drain_iter(iter).await.unwrap(),
        vec![
            (b"k1".to_vec(), b"v1".to_vec()),
            (b"k2".to_vec(), b"v2".to_vec())
        ]
    );

    let rev_iter = {
        let k = Key(b"k3".to_vec());
        let lower = Key(b"k1".to_vec());
        snap.iter_reverse(&k, &lower).await.unwrap()
    };
    assert_eq!(
        drain_iter(rev_iter).await.unwrap(),
        vec![
            (b"k2".to_vec(), b"v2".to_vec()),
            (b"k1".to_vec(), b"v1".to_vec())
        ]
    );

    // Setting SnapInterceptor on TikvTxn intercepts both `iter` and `iter_reverse` non-recursively.
    let mut txn = cluster
        .store
        .begin(&[TxnOption::StartTS(100)])
        .await
        .unwrap();
    txn.set_option(
        SnapInterceptor,
        Box::new(Arc::clone(&spy) as Arc<dyn SnapshotInterceptor>),
    );
    let txn_fwd = drain_iter(
        txn.iter(&Key(b"k1".to_vec()), &Key(b"k3".to_vec()))
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        txn_fwd,
        vec![
            (b"k1".to_vec(), b"v1".to_vec()),
            (b"k2".to_vec(), b"v2".to_vec())
        ]
    );

    assert_eq!(
        match snap.iter(&Key::default(), &Key::default()).await {
            Ok(_) => panic!("expected MockErrOnIter"),
            Err(e) => e.to_string(),
        },
        "MockErrOnIter"
    );
    assert_eq!(
        match snap.iter_reverse(&Key::default(), &Key::default()).await {
            Ok(_) => panic!("expected MockErrOnIterReverse"),
            Err(e) => e.to_string(),
        },
        "MockErrOnIterReverse"
    );

    assert_eq!(
        *spy.events.lock(),
        vec![
            "on_get",
            "on_get",
            "on_batch_get",
            "on_iter",
            "on_iter_reverse",
            "on_iter",
            "on_iter",
            "on_iter_reverse",
        ]
    );
}

#[tokio::test]
async fn kill_cancel_aborts_inflight_scan_page_and_local_read_timeout_enables_retry_recovery() {
    // 1. KillCancel mid-scan (page 2 stalled -> cancelled immediately).
    let cluster = MockCluster::start(&[b"m"]).await;
    cluster.set_kv(b"a1", b"va1");
    cluster.set_kv(b"z1", b"vz1");

    let killer = SqlKiller::new();
    let kill_cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
    let notify = kill_cancel.clone();
    killer.set_on_kill(Some(Box::new(move || notify.notify())));

    // Bind kill handles via TikvTxn::set_vars and configure ScanBatchSize on its snapshot.
    let mut txn = cluster
        .store
        .begin(&[TxnOption::StartTS(100)])
        .await
        .unwrap();
    txn.get_snapshot()
        .set_option(ScanBatchSize, Box::new(2isize));
    txn.set_vars(tidb_kv::copr::Variables {
        backoff_weight: 2,
        killed: Some(killer.signal_handle()),
        kill_cancel: Some(kill_cancel.clone()),
        exec_details: None,
        ru_details: None,
    });
    let mut txn_it = txn.iter(&Key::default(), &Key::default()).await.unwrap();
    assert!(txn_it.valid());
    assert_eq!(txn_it.key().0, b"a1");

    // Stall page 2 far beyond test duration and cancel mid-flight.
    cluster
        .state
        .scan_delays
        .lock()
        .push_back(Duration::from_secs(10));
    let killer_clone = Arc::clone(&killer);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        killer_clone.send_kill_signal(KillSignal::from(QueryInterrupted));
    });
    let t0 = Instant::now();
    let cancel_err = txn_it.next().await.unwrap_err();
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "elapsed: {:?}",
        t0.elapsed()
    );
    assert_eq!(
        cancel_err.code(),
        tidb_base::errno::ErrQueryInterrupted as isize
    );

    // Also test MaxExecTimeExceeded signal mapping via TikvSnapshot KVStreamScanner.
    killer.reset();
    let killer_clone = Arc::clone(&killer);
    cluster
        .state
        .scan_delays
        .lock()
        .push_back(Duration::from_secs(10));
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        killer_clone.send_kill_signal(MaxExecTimeExceeded);
    });
    let t0 = Instant::now();
    let max_err = match txn.iter_reverse(&Key::default(), &Key::default()).await {
        Ok(_) => panic!("expected kill cancel during initial reverse page"),
        Err(e) => e,
    };
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "elapsed: {:?}",
        t0.elapsed()
    );
    assert_eq!(max_err.code(), 3024);

    // 2. #481 regression guard: stalled first page/get exceeding TiKVClientReadTimeout fails locally
    //    within the snapshot timeout instead of waiting 30s/60s, allowing budgeted retry recovery.
    cluster.state.scan_delays.lock().clear();
    cluster
        .state
        .scan_delays
        .lock()
        .push_back(Duration::from_millis(2500));
    let read_start = Instant::now();
    let mut attempts = 0usize;
    let recovered = loop {
        attempts += 1;
        let probe_snap = cluster.store.get_snapshot(new_version(100));
        probe_snap.set_option(Priority, Box::new(PriorityHigh));
        probe_snap.set_option(RequestSourceInternal, Box::new(true));
        probe_snap.set_option(RequestSourceType, Box::new(InternalTxnMeta.to_owned()));
        probe_snap.set_option(TiKVClientReadTimeout, Box::new(150u64));
        match probe_snap.iter(&Key::default(), &Key::default()).await {
            Ok(it) => break drain_iter(it).await.unwrap(),
            Err(err) => {
                assert!(
                    attempts == 1 && read_start.elapsed() < Duration::from_millis(1200),
                    "attempt {attempts} took too long ({:?}): {err}",
                    read_start.elapsed()
                );
                assert!(err.to_string().contains("timed out"), "{err}");
            }
        }
    };
    assert_eq!(attempts, 2);
    assert_eq!(
        recovered,
        vec![
            (b"a1".to_vec(), b"va1".to_vec()),
            (b"z1".to_vec(), b"vz1".to_vec()),
        ]
    );

    // 3. External/user-session scan with TiKVClientReadTimeout set does NOT enforce local per-page
    //    timeout (follows Go client-go/txnkv/txnsnapshot/scan.go:265), returning all rows cleanly
    //    even when a page takes longer than TiKVClientReadTimeout.
    cluster.state.scan_delays.lock().clear();
    cluster
        .state
        .scan_delays
        .lock()
        .push_back(Duration::from_millis(400));
    let user_snap = cluster.store.get_snapshot(new_version(100));
    user_snap.set_option(RequestSourceInternal, Box::new(false));
    user_snap.set_option(TiKVClientReadTimeout, Box::new(150u64));
    let user_rows = drain_iter(
        user_snap
            .iter(&Key::default(), &Key::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        user_rows,
        vec![
            (b"a1".to_vec(), b"va1".to_vec()),
            (b"z1".to_vec(), b"vz1".to_vec()),
        ]
    );

    // Same local per-attempt timeout guarantee for internal TikvSnapshot::get (#481/#591).
    cluster
        .state
        .get_delays
        .lock()
        .push_back(Duration::from_millis(2500));
    let fast_snap = cluster.store.get_snapshot(new_version(100));
    fast_snap.set_option(RequestSourceInternal, Box::new(true));
    fast_snap.set_option(TiKVClientReadTimeout, Box::new(150u64));
    let ctx = Context::background();
    let t_get = Instant::now();
    let get_err = fast_snap
        .get(&ctx, &Key(b"a1".to_vec()), &[])
        .await
        .unwrap_err();
    assert!(t_get.elapsed() < Duration::from_millis(1200));
    assert!(get_err.to_string().contains("timed out"), "{get_err}");

    // External/user-session TikvSnapshot::get with TiKVClientReadTimeout does NOT enforce local
    // tokio::time::timeout: first attempt times out at 150ms via client-rust read_timeout and
    // second attempt retries and completes cleanly.
    cluster
        .state
        .get_delays
        .lock()
        .push_back(Duration::from_millis(400));
    let user_get_snap = cluster.store.get_snapshot(new_version(100));
    user_get_snap.set_option(RequestSourceInternal, Box::new(false));
    user_get_snap.set_option(TiKVClientReadTimeout, Box::new(150u64));
    let user_val = user_get_snap
        .get(&ctx, &Key(b"a1".to_vec()), &[])
        .await
        .unwrap();
    assert_eq!(user_val.value, b"va1");
}

#[tokio::test]
async fn pd_oracle_validate_read_ts_and_store_safe_ts() {
    let cluster = MockCluster::start(&[b"m"]).await;
    cluster.state.tso_physical.store(2_000, Ordering::SeqCst);

    // 1. TikvStore::uuid uses client cluster_id ("tikv-42").
    assert_eq!(cluster.store.uuid(), "tikv-42");

    // 2. PdOracle interval bounds & low-resolution timestamp caching.
    let ctx = Context::background();
    let oracle: Arc<dyn Oracle> =
        Storage::get_oracle(&cluster.store).expect("TikvStore exposes Oracle");
    let zero_err = oracle
        .set_low_resolution_timestamp_update_interval(Duration::ZERO)
        .unwrap_err();
    assert!(
        zero_err.to_string().contains("updateInterval"),
        "{zero_err}"
    );
    oracle
        .set_low_resolution_timestamp_update_interval(Duration::from_millis(250))
        .unwrap();

    // 3. validate_read_ts rejects MaxInt64..MaxUint64 and MaxUint64 stale reads with 0 TSO RPCs,
    //    and skips PD when neither ValidateReadTSForTidbSnapshot nor is_stale_read is set.
    let snap_ctx = ctx.with_validate_read_ts_for_tidb_snapshot(true);
    let out_of_range = oracle
        .validate_read_ts(&snap_ctx, i64::MAX as u64, false, "global")
        .await
        .unwrap_err();
    assert!(
        out_of_range
            .to_string()
            .contains("MaxInt64 <= readTS < MaxUint64"),
        "{out_of_range}"
    );
    let stale_max = oracle
        .validate_read_ts(&ctx, u64::MAX, true, "global")
        .await
        .unwrap_err();
    assert!(
        stale_max
            .to_string()
            .contains("cannot set read ts to max uint64 for stale read"),
        "{stale_max}"
    );
    oracle
        .validate_read_ts(&snap_ctx, u64::MAX, false, "global")
        .await
        .unwrap();
    // Without ValidateReadTSForTidbSnapshot and without is_stale_read, even a huge TS short-circuits
    // with 0 TSO RPCs (matching Go client-go/oracle/oracles/pd.go:674-677).
    let future_ts = (9_999_u64 << 18) + 1;
    oracle
        .validate_read_ts(&ctx, future_ts, false, "global")
        .await
        .unwrap();
    assert_eq!(cluster.state.tso_calls.load(Ordering::SeqCst), 0);

    // 4. Concurrent validate_read_ts calls coalesce via singleflight into 1 PD TSO RPC,
    //    populate LowResolutionTs, reject future TS, and allow cached <= last_ts with 0 extra RPCs.
    cluster.state.tso_delay_ms.store(60, Ordering::SeqCst);
    let valid_ts = 2_000_u64 << 18;
    let (r1, r2, r3) = tokio::join!(
        oracle.validate_read_ts(&snap_ctx, future_ts, false, "global"),
        oracle.validate_read_ts(&ctx, future_ts, true, "global"),
        oracle.validate_read_ts(&snap_ctx, valid_ts, false, "global"),
    );
    assert!(r1.unwrap_err().to_string().contains("future"), "r1");
    assert!(r2.unwrap_err().to_string().contains("future"), "r2");
    r3.unwrap();
    assert_eq!(cluster.state.tso_calls.load(Ordering::SeqCst), 1);

    // Cached read TS <= last_ts succeeds with 0 extra PD RPCs.
    oracle
        .validate_read_ts(&ctx, valid_ts, true, "global")
        .await
        .unwrap();
    assert_eq!(cluster.state.tso_calls.load(Ordering::SeqCst), 1);

    let low_res = oracle
        .get_low_resolution_timestamp_async("global")
        .await
        .unwrap();
    assert_eq!(low_res, (2_000_u64 << 18) + 1);

    // 5. SafeTsCache + TikvStore::get_min_safe_ts across active stores.
    assert_eq!(cluster.store.get_min_safe_ts("global"), 0);
    let expected_safe_ts = (1_950_u64 << 18) + 7;
    cluster
        .state
        .store_safe_ts
        .store(expected_safe_ts, Ordering::SeqCst);
    cluster.store.kv_store().update_safe_ts().await.unwrap();
    assert_eq!(cluster.store.get_min_safe_ts("global"), expected_safe_ts);
    assert_eq!(cluster.store.get_min_safe_ts(""), expected_safe_ts);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resource_group_tagger_wire_bytes_on_get_batch_get_and_scan() {
    use protobuf::Message as _;
    use tidb_kv::key::{Handle, IntHandle};
    use tidb_tablecodec::tablecodec::{encode_index_seek_key, encode_row_key_with_handle};

    let cluster = MockCluster::start(&[]).await;
    let row_key = encode_row_key_with_handle(110, &Handle::Int(IntHandle(1)));
    let row_key_next = row_key.prefix_next();
    let idx_key = encode_index_seek_key(110, 2, b"u1");
    let idx_key_next = idx_key.prefix_next();
    cluster.set_kv(&row_key.0, b"row-val");
    cluster.set_kv(&idx_key.0, b"idx-val");

    let sql_digest = vec![0xaa; 32];
    let plan_digest = vec![0xbb; 32];
    let mut builder = tidb_kv::copr::new_resource_group_tag_builder();
    builder
        .set_sql_digest(Some(sql_digest.clone()))
        .set_plan_digest(Some(plan_digest.clone()));
    let builder = Arc::new(builder);

    let expected_idx_tag =
        tidb_store::util::resourcegrouptag::encode_tag_with_key(&builder, &idx_key.0);
    let expected_row_tag =
        tidb_store::util::resourcegrouptag::encode_tag_with_key(&builder, &row_key.0);
    assert_ne!(expected_idx_tag, expected_row_tag);

    let decode_tag = |bytes: &[u8]| {
        let mut tag = tipb::ResourceGroupTag::default();
        tag.merge_from_bytes(bytes).expect("valid ResourceGroupTag");
        tag
    };

    // 1. Non-MaxTS TikvSnapshot: index lookup followed by row lookup on the SAME snapshot
    //    must update Context.resource_group_tag from LabelIndex to LabelRow.
    let snap = cluster.store.get_snapshot(new_version(100));
    snap.set_option(ResourceGroupTagger, Box::new(Arc::clone(&builder)));
    let ctx = Context::background();

    assert_eq!(
        snap.get(&ctx, &idx_key, &[]).await.unwrap().value,
        b"idx-val"
    );
    assert_eq!(
        snap.get(&ctx, &row_key, &[]).await.unwrap().value,
        b"row-val"
    );
    let _ = snap
        .batch_get(&ctx, std::slice::from_ref(&idx_key), &[])
        .await
        .unwrap();
    let _ = snap
        .batch_get(&ctx, std::slice::from_ref(&row_key), &[])
        .await
        .unwrap();
    let _ = drain_iter(snap.iter(&row_key, &row_key_next).await.unwrap())
        .await
        .unwrap();
    let _ = drain_iter(snap.iter_reverse(&idx_key_next, &idx_key).await.unwrap())
        .await
        .unwrap();

    let rec = cluster.take_recorded();
    assert_eq!(rec.len(), 6, "{rec:?}");
    assert_eq!(rec[0].method, "get");
    assert_eq!(rec[0].resource_group_tag, expected_idx_tag);
    let decoded_idx = decode_tag(&rec[0].resource_group_tag);
    assert_eq!(decoded_idx.get_sql_digest(), sql_digest.as_slice());
    assert_eq!(decoded_idx.get_plan_digest(), plan_digest.as_slice());
    assert_eq!(decoded_idx.get_table_id(), 110);
    assert_eq!(
        decoded_idx.get_label(),
        tipb::ResourceGroupTagLabel::ResourceGroupTagLabelIndex
    );

    assert_eq!(rec[1].method, "get");
    assert_eq!(rec[1].resource_group_tag, expected_row_tag);
    let decoded_row = decode_tag(&rec[1].resource_group_tag);
    assert_eq!(decoded_row.get_sql_digest(), sql_digest.as_slice());
    assert_eq!(decoded_row.get_plan_digest(), plan_digest.as_slice());
    assert_eq!(decoded_row.get_table_id(), 110);
    assert_eq!(
        decoded_row.get_label(),
        tipb::ResourceGroupTagLabel::ResourceGroupTagLabelRow
    );

    assert_eq!(rec[2].method, "batch_get");
    assert_eq!(rec[2].resource_group_tag, expected_idx_tag);
    assert_eq!(rec[3].method, "batch_get");
    assert_eq!(rec[3].resource_group_tag, expected_row_tag);
    assert_eq!(rec[4].method, "scan");
    assert_eq!(rec[4].resource_group_tag, expected_row_tag);
    assert_eq!(rec[5].method, "scan");
    assert_eq!(
        rec[5].resource_group_tag,
        tidb_store::util::resourcegrouptag::encode_tag_with_key(&builder, &idx_key_next.0)
    );

    // 2. Explicit static ResourceGroupTag overrides ResourceGroupTagger; clearing it restores
    //    the tagger.
    snap.set_option(ResourceGroupTag, Box::new(b"static-override".to_vec()));
    assert_eq!(
        snap.get(&ctx, &row_key, &[]).await.unwrap().value,
        b"row-val"
    );
    snap.set_option(ResourceGroupTag, Box::new(Vec::<u8>::new()));
    assert_eq!(
        snap.get(&ctx, &row_key, &[]).await.unwrap().value,
        b"row-val"
    );
    let rec = cluster.take_recorded();
    assert_eq!(rec.len(), 2, "{rec:?}");
    assert_eq!(rec[0].resource_group_tag, b"static-override");
    assert_eq!(rec[1].resource_group_tag, expected_row_tag);

    // 3. TikvTxn::set_option(ResourceGroupTagger, ...) forwards to txn reads and its snapshot.
    let mut txn = cluster
        .store
        .begin(&[TxnOption::StartTS(100)])
        .await
        .unwrap();
    txn.set_option(ResourceGroupTagger, Box::new(Arc::clone(&builder)));
    assert_eq!(
        txn.get(&ctx, &row_key, &[]).await.unwrap().value,
        b"row-val"
    );
    let _ = txn
        .batch_get(&ctx, std::slice::from_ref(&idx_key), &[])
        .await
        .unwrap();
    let rec = cluster.take_recorded();
    assert_eq!(rec.len(), 2, "{rec:?}");
    assert_eq!(rec[0].method, "get");
    assert_eq!(rec[0].resource_group_tag, expected_row_tag);
    assert_eq!(rec[1].method, "batch_get");
    assert_eq!(rec[1].resource_group_tag, expected_idx_tag);
}

#[tokio::test]
async fn snapshot_collect_runtime_stats_captures_get_and_batch_get_time_detail() {
    use tidb_execdetails::clientgo::{SnapshotRuntimeStats, TimeDetail};

    let cluster = MockCluster::start(&[]).await;
    cluster.set_kv(b"k0", b"v0");
    cluster.set_kv(b"k1", b"v1");
    cluster.set_kv(b"k2", b"v2");
    cluster.set_kv(b"k3", b"v3");
    cluster.set_kv(b"k4", b"v4");

    let make_details = |proc_ns: u64, wait_ns: u64| kvrpcpb::ExecDetailsV2 {
        time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
            wait_wall_time_ns: wait_ns,
            process_wall_time_ns: proc_ns,
            process_suspend_wall_time_ns: 10,
            kv_read_wall_time_ns: proc_ns,
            total_rpc_wall_time_ns: proc_ns + wait_ns,
            ..Default::default()
        }),
        ..Default::default()
    };

    let ctx = Context::background();
    let k0 = Key(b"k0".to_vec());
    let k1 = Key(b"k1".to_vec());
    let k2 = Key(b"k2".to_vec());
    let k3 = Key(b"k3".to_vec());
    let k4 = Key(b"k4".to_vec());
    let snap_a = cluster.store.get_snapshot(new_version(100));
    let snap_b = cluster.store.get_snapshot(new_version(100));
    let stats_a = Arc::new(SnapshotRuntimeStats::new());
    let stats_b = Arc::new(SnapshotRuntimeStats::new());

    // 1. Opt-in: before CollectRuntimeStats is attached, Get does not record into any stats.
    cluster
        .state
        .next_exec_details_v2
        .lock()
        .push_back(make_details(9_999, 1_111));
    assert_eq!(snap_a.get(&ctx, &k0, &[]).await.unwrap().value, b"v0");
    assert_eq!(stats_a.get_time_detail(), TimeDetail::default());

    // 2. Attach stats_a to snap_a and stats_b to snap_b: Get and BatchGet record only into
    //    their own snapshot's SnapshotRuntimeStats.
    snap_a.set_option(CollectRuntimeStats, Box::new(Some(Arc::clone(&stats_a))));
    snap_b.set_option(CollectRuntimeStats, Box::new(Some(Arc::clone(&stats_b))));

    cluster
        .state
        .next_exec_details_v2
        .lock()
        .push_back(make_details(1_500, 200));
    cluster
        .state
        .next_exec_details_v2
        .lock()
        .push_back(make_details(2_500, 300));
    cluster
        .state
        .next_exec_details_v2
        .lock()
        .push_back(make_details(700, 100));

    assert_eq!(snap_a.get(&ctx, &k1, &[]).await.unwrap().value, b"v1");
    let bg = snap_a
        .batch_get(&ctx, &[k2.clone(), k3.clone()], &[])
        .await
        .unwrap();
    assert_eq!(bg.len(), 2);
    assert_eq!(snap_b.get(&ctx, &k2, &[]).await.unwrap().value, b"v2");

    assert_eq!(
        stats_a.get_time_detail(),
        TimeDetail {
            process_time: 4_000,
            suspend_time: 20,
            wait_time: 500,
            kv_read_wall_time: 4_000,
            total_rpc_wall_time: 4_500,
        }
    );
    assert_eq!(
        stats_b.get_time_detail(),
        TimeDetail {
            process_time: 700,
            suspend_time: 10,
            wait_time: 100,
            kv_read_wall_time: 700,
            total_rpc_wall_time: 800,
        }
    );

    // 3. Clearing CollectRuntimeStats with None stops recording into stats_a.
    snap_a.set_option(
        CollectRuntimeStats,
        Box::new(None::<Arc<SnapshotRuntimeStats>>),
    );
    cluster
        .state
        .next_exec_details_v2
        .lock()
        .push_back(make_details(8_000, 400));
    assert_eq!(snap_a.get(&ctx, &k4, &[]).await.unwrap().value, b"v4");
    assert_eq!(stats_a.get_time_detail().process_time, 4_000);
}

#[tokio::test]
async fn snapshot_collect_runtime_stats_captures_rpc_scan_detail_and_formatting() {
    use tidb_execdetails::clientgo::SnapshotRuntimeStats;

    let cluster = MockCluster::start(&[]).await;
    cluster.set_kv(b"k1", b"v1");
    cluster.set_kv(b"k2", b"v2");
    cluster.set_kv(b"k3", b"v3");

    let make_details =
        |proc_ns: u64, keys: u64, bytes: u64, cache_hits: u64| kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                wait_wall_time_ns: 50_000,
                process_wall_time_ns: proc_ns,
                kv_read_wall_time_ns: proc_ns + 40_000,
                total_rpc_wall_time_ns: proc_ns + 80_000,
                ..Default::default()
            }),
            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                processed_versions: keys,
                processed_versions_size: bytes,
                total_versions: keys,
                get_snapshot_nanos: 15_700,
                rocksdb_block_cache_hit_count: cache_hits,
                ..Default::default()
            }),
            ..Default::default()
        };

    let ctx = Context::background();
    let k1 = Key(b"k1".to_vec());
    let k2 = Key(b"k2".to_vec());
    let k3 = Key(b"k3".to_vec());

    // 1. Point Get populates Get RPC stats + time_detail + scan_detail.
    let snap_get = cluster.store.get_snapshot(new_version(100));
    let stats_get = Arc::new(SnapshotRuntimeStats::new());
    snap_get.set_option(CollectRuntimeStats, Box::new(Some(Arc::clone(&stats_get))));
    cluster
        .state
        .next_exec_details_v2
        .lock()
        .push_back(make_details(44_300, 1, 41, 2));
    assert_eq!(snap_get.get(&ctx, &k1, &[]).await.unwrap().value, b"v1");
    assert_eq!(stats_get.get_cmd_rpc_count_get(), 1);
    assert_eq!(stats_get.get_cmd_rpc_count_batch_get(), 0);
    let rendered_get = stats_get.string();
    assert!(
        rendered_get.starts_with("Get:{num_rpc:1, total_time:"),
        "expected Get RPC summary, got: {rendered_get}"
    );
    assert!(
        rendered_get.contains(", time_detail: {"),
        "expected time_detail, got: {rendered_get}"
    );
    assert!(
        rendered_get.contains(
            ", scan_detail: {total_process_keys: 1, total_process_keys_size: 41, total_keys: 1, get_snapshot_time: 15.7µs, rocksdb: {block: {cache_hit_count: 2}}}"
        ),
        "expected scan_detail, got: {rendered_get}"
    );

    // 2. Batch Get populates BatchGet RPC stats + time_detail + scan_detail.
    let snap_bg = cluster.store.get_snapshot(new_version(100));
    let stats_bg = Arc::new(SnapshotRuntimeStats::new());
    snap_bg.set_option(CollectRuntimeStats, Box::new(Some(Arc::clone(&stats_bg))));
    cluster
        .state
        .next_exec_details_v2
        .lock()
        .push_back(make_details(60_000, 2, 82, 3));
    let pairs = snap_bg.batch_get(&ctx, &[k2, k3], &[]).await.unwrap();
    assert_eq!(pairs.len(), 2);
    assert_eq!(stats_bg.get_cmd_rpc_count_get(), 0);
    assert_eq!(stats_bg.get_cmd_rpc_count_batch_get(), 1);
    let rendered_bg = stats_bg.string();
    assert!(
        rendered_bg.starts_with("BatchGet:{num_rpc:1, total_time:"),
        "expected BatchGet RPC summary, got: {rendered_bg}"
    );
    assert!(
        rendered_bg.contains(
            ", scan_detail: {total_process_keys: 2, total_process_keys_size: 82, total_keys: 2, get_snapshot_time: 15.7µs, rocksdb: {block: {cache_hit_count: 3}}}"
        ),
        "expected scan_detail, got: {rendered_bg}"
    );
}

#[tokio::test]
async fn rpc_interceptor_observes_get_batch_get_scan_tag_rebuild_txn_and_copr_retry() {
    struct RecordingHook(Mutex<Vec<String>>);
    impl KvExecCounterHook for RecordingHook {
        fn mark(&self, target: &str) {
            self.0.lock().push(target.to_owned());
        }
    }
    impl RecordingHook {
        fn new() -> Arc<Self> {
            Arc::new(Self(Mutex::new(Vec::new())))
        }
        fn take(&self) -> Vec<String> {
            std::mem::take(&mut *self.0.lock())
        }
    }

    let cluster = MockCluster::start(&[]).await;
    cluster.set_kv(b"k1", b"v1");
    cluster.set_kv(b"k2", b"v2");
    cluster.set_kv(b"k3", b"v3");
    cluster.set_kv(b"k4", b"v4");
    let ctx = Context::background();
    let expected_addr = cluster.tikv_addr.clone();

    // 1. TikvSnapshot: Get, BatchGet, Scan, and tag-change rebuild preserve RpcTargetObserver.
    let snap = cluster.store.get_snapshot(new_version(100));
    let hook = RecordingHook::new();
    let hook_dyn: Arc<dyn KvExecCounterHook> = hook.clone();
    snap.set_option(RPCInterceptor, Box::new(Arc::clone(&hook_dyn)));

    assert_eq!(
        snap.get(&ctx, &Key(b"k1".to_vec()), &[])
            .await
            .unwrap()
            .value,
        b"v1"
    );
    assert_eq!(hook.take(), vec![expected_addr.clone()]);

    let bg = snap
        .batch_get(&ctx, &[Key(b"k1".to_vec()), Key(b"k2".to_vec())], &[])
        .await
        .unwrap();
    assert_eq!(bg.len(), 2);
    assert_eq!(hook.take(), vec![expected_addr.clone()]);

    let it = snap
        .iter(&Key(b"k1".to_vec()), &Key(b"k9".to_vec()))
        .await
        .unwrap();
    let scanned = drain_iter(it).await.unwrap();
    assert_eq!(scanned.len(), 4);
    assert_eq!(hook.take(), vec![expected_addr.clone()]);

    // Switching ResourceGroupTag forces KVSnapshot to rebuild the underlying client-rust
    // Snapshot; the observer MUST be preserved across the rebuild.
    snap.set_option(ResourceGroupTag, Box::new(b"tag-v2".to_vec()));
    assert_eq!(
        snap.get(&ctx, &Key(b"k2".to_vec()), &[])
            .await
            .unwrap()
            .value,
        b"v2"
    );
    assert_eq!(hook.take(), vec![expected_addr.clone()]);

    // Clearing RPCInterceptor with None stops observing.
    snap.set_option(RPCInterceptor, Box::new(None::<Arc<dyn KvExecCounterHook>>));
    assert_eq!(
        snap.get(&ctx, &Key(b"k3".to_vec()), &[])
            .await
            .unwrap()
            .value,
        b"v3"
    );
    assert!(hook.take().is_empty());

    // 2. TikvTxn: SetOption(RPCInterceptor) propagates to txn.get, txn.batch_get, txn.iter,
    //    and txn.snapshot().get().
    let mut txn = cluster
        .store
        .begin(&[TxnOption::StartTS(100)])
        .await
        .unwrap();
    let txn_hook = RecordingHook::new();
    let txn_hook_dyn: Arc<dyn KvExecCounterHook> = txn_hook.clone();
    txn.set_option(RPCInterceptor, Box::new(txn_hook_dyn));

    assert_eq!(
        txn.get(&ctx, &Key(b"k1".to_vec()), &[])
            .await
            .unwrap()
            .value,
        b"v1"
    );
    assert_eq!(txn_hook.take(), vec![expected_addr.clone()]);

    let _ = txn
        .batch_get(&ctx, &[Key(b"k2".to_vec()), Key(b"k3".to_vec())], &[])
        .await
        .unwrap();
    assert_eq!(txn_hook.take(), vec![expected_addr.clone()]);

    let it = txn
        .iter(&Key(b"k1".to_vec()), &Key(b"k9".to_vec()))
        .await
        .unwrap();
    assert_eq!(drain_iter(it).await.unwrap().len(), 4);
    assert_eq!(txn_hook.take(), vec![expected_addr.clone()]);

    // Use uncached key k4 so TikvTxn::get_snapshot() issues a real KvGet RPC.
    assert_eq!(
        txn.get_snapshot()
            .get(&ctx, &Key(b"k4".to_vec()), &[])
            .await
            .unwrap()
            .value,
        b"v4"
    );
    assert_eq!(txn_hook.take(), vec![expected_addr.clone()]);

    // 3. Coprocessor via distsql::with_sql_kv_exec_counter_interceptor + CopClient::send_async
    //    (including a retryable ServerIsBusy attempt before succeeding -> observed twice).
    cluster.state.cop_busy_remaining.store(1, Ordering::SeqCst);
    let cop_hook = RecordingHook::new();
    let cop_hook_dyn: Arc<dyn KvExecCounterHook> = cop_hook.clone();
    let cop_ctx =
        tidb_store::distsql::with_sql_kv_exec_counter_interceptor(&ctx, Some(&cop_hook_dyn));
    let kv_req = tidb_kv::kv::Request {
        tp: tidb_kv::kv::ReqTypeDAG,
        start_ts: 100,
        key_ranges: Some(tidb_kv::kv::new_non_partitioned_key_ranges(vec![
            tidb_kv::key::KeyRange {
                start_key: Key(b"k1".to_vec()),
                end_key: Key(b"k9".to_vec()),
            },
        ])),
        ..Default::default()
    };
    let client = cluster.store.get_client();
    let mut resp = tidb_kv::kv::Client::send_async(
        &client,
        &cop_ctx,
        &kv_req,
        Some(Box::new(tidb_kv::copr::Variables::default())),
        &tidb_kv::kv::ClientSendOption::default(),
    )
    .await
    .unwrap();
    let subset = resp.next(&cop_ctx).await.unwrap().expect("cop subset");
    assert_eq!(subset.get_data(), b"cop-ok");
    // Both the failed ServerIsBusy attempt AND the retry attempt must invoke the observer!
    assert_eq!(cop_hook.take(), vec![expected_addr.clone(), expected_addr]);
}
