//! Hand-written `prost` + `tonic` gRPC client for Go TiDB's `autoid.AutoIDAlloc/AllocAutoID`
//! service (`kvproto/proto/autoid.proto`).
//!
//! Only `AllocAutoID` is implemented here (read-only `N == 0` peek for `AUTO_ID_CACHE = 1`
//! tables); `Rebase` is intentionally omitted on read-only `tidb-rs` nodes.
//!
//! `kvproto` in Cargo is not modified so we avoid touching `protoc` / submodule crates for a
//! single 7-field proto3 request and 3-field response.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use prost::Message;
use tidb_base::{Error, config, errors};
use tidb_infoschema::autoid::{
    AutoIDRequest, AutoIDResponse, AutoIDRpcClient, AutoIDRpcDialer, AutoIDRpcError,
};
use tidb_kv::kv::TlsConfig;
use tonic::Status;
use tonic::codec::{BufferSettings, Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

/// gRPC HTTP/2 path for `autoid.AutoIDAlloc/AllocAutoID` (`kvproto/proto/autoid.proto`).
pub const ALLOC_AUTO_ID_PATH: &str = "/autoid.AutoIDAlloc/AllocAutoID";

const DIAL_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Proto3 wire message matching `kvproto/proto/autoid.proto` `message AutoIDRequest`.
///
/// Field numbers and wire types:
/// - `1`: `int64 dbID` (varint)
/// - `2`: `int64 tblID` (varint)
/// - `3`: `bool isUnsigned` (varint)
/// - `4`: `uint64 n` (varint)
/// - `5`: `int64 increment` (varint)
/// - `6`: `int64 offset` (varint)
/// - `7`: `uint32 keyspaceID` (varint)
#[derive(Clone, PartialEq, Message)]
pub struct AutoIdRequestPb {
    #[prost(int64, tag = "1")]
    pub db_id: i64,
    #[prost(int64, tag = "2")]
    pub tbl_id: i64,
    #[prost(bool, tag = "3")]
    pub is_unsigned: bool,
    #[prost(uint64, tag = "4")]
    pub n: u64,
    #[prost(int64, tag = "5")]
    pub increment: i64,
    #[prost(int64, tag = "6")]
    pub offset: i64,
    #[prost(uint32, tag = "7")]
    pub keyspace_id: u32,
}

impl From<AutoIDRequest> for AutoIdRequestPb {
    // glue: convert wire-neutral AutoIDRequest into prost wire message
    fn from(r: AutoIDRequest) -> Self {
        Self {
            db_id: r.db_id,
            tbl_id: r.tbl_id,
            is_unsigned: r.is_unsigned,
            n: r.n,
            increment: r.increment,
            offset: r.offset,
            keyspace_id: r.keyspace_id,
        }
    }
}

/// Proto3 wire message matching `kvproto/proto/autoid.proto` `message AutoIDResponse`.
///
/// Field numbers and wire types:
/// - `1`: `int64 min` (varint)
/// - `2`: `int64 max` (varint)
/// - `3`: `bytes errmsg` (length-delimited)
#[derive(Clone, PartialEq, Message)]
pub struct AutoIdResponsePb {
    #[prost(int64, tag = "1")]
    pub min: i64,
    #[prost(int64, tag = "2")]
    pub max: i64,
    #[prost(bytes = "vec", tag = "3")]
    pub errmsg: Vec<u8>,
}

impl From<AutoIdResponsePb> for AutoIDResponse {
    // glue: convert prost wire message into wire-neutral AutoIDResponse
    fn from(r: AutoIdResponsePb) -> Self {
        Self {
            min: r.min,
            max: r.max,
            errmsg: r.errmsg,
        }
    }
}

/// Minimal `prost` codec for `tonic::client::Grpc` without requiring `tonic/prost`.
#[derive(Clone, Copy, Debug)]
struct AutoIdProstCodec<T, U>(PhantomData<(T, U)>);

impl<T, U> Default for AutoIdProstCodec<T, U> {
    // glue: Default impl for AutoIdProstCodec
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T, U> Codec for AutoIdProstCodec<T, U>
where
    T: Message + Send + 'static,
    U: Message + Default + Send + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = AutoIdProstEncoder<T>;
    type Decoder = AutoIdProstDecoder<U>;

    // glue: tonic::codec::Codec::encoder
    fn encoder(&mut self) -> Self::Encoder {
        AutoIdProstEncoder(PhantomData)
    }

    // glue: tonic::codec::Codec::decoder
    fn decoder(&mut self) -> Self::Decoder {
        AutoIdProstDecoder(PhantomData)
    }
}

struct AutoIdProstEncoder<T>(PhantomData<T>);

impl<T: Message> Encoder for AutoIdProstEncoder<T> {
    type Item = T;
    type Error = Status;

    // glue: tonic::codec::Encoder::encode
    fn encode(&mut self, item: Self::Item, buf: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        item.encode(buf)
            .map_err(|e| Status::internal(e.to_string()))
    }

    // glue: tonic::codec::Encoder::buffer_settings
    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::default()
    }
}

struct AutoIdProstDecoder<U>(PhantomData<U>);

impl<U: Message + Default> Decoder for AutoIdProstDecoder<U> {
    type Item = U;
    type Error = Status;

    // glue: tonic::codec::Decoder::decode
    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        U::decode(buf)
            .map(Some)
            .map_err(|e| Status::internal(e.to_string()))
    }

    // glue: tonic::codec::Decoder::buffer_settings
    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::default()
    }
}

/// Reusable `tonic` HTTP/2 gRPC dialer for Go TiDB's `autoid_service` leader.
///
/// Reads `[security]` cluster TLS configuration dynamically on each [`Self::dial`] (matching Go
/// `pkg/meta/autoid/autoid_service.go:107-116`) unless an explicit TLS override is supplied.
/// When bound to `Domain`'s `ctrl_handle`, HTTP/2 transport I/O executes on `ControlRuntime`
/// (`#474 R-5`).
pub struct TonicAutoIDDialer {
    ctrl_handle: Option<Arc<RwLock<Option<tokio::runtime::Handle>>>>,
    tls_override: Option<Option<TlsConfig>>,
}

impl Default for TonicAutoIDDialer {
    // glue: Default impl for TonicAutoIDDialer
    fn default() -> Self {
        Self::new()
    }
}

impl TonicAutoIDDialer {
    /// Creates a dialer using global `[security]` cluster TLS config and the caller's runtime.
    // glue: TonicAutoIDDialer constructor
    pub fn new() -> Self {
        Self {
            ctrl_handle: None,
            tls_override: None,
        }
    }

    /// Binds this dialer to a shared `ControlRuntime` handle slot (e.g. `Domain::ctrl_handle`).
    // glue: binds tonic HTTP/2 I/O to ControlRuntime when available
    pub fn with_ctrl_handle(
        mut self,
        ctrl_handle: Arc<RwLock<Option<tokio::runtime::Handle>>>,
    ) -> Self {
        self.ctrl_handle = Some(ctrl_handle);
        self
    }

    /// Overrides cluster TLS config (primarily for tests).
    // glue: explicit TLS override for tests
    pub fn with_tls_override(mut self, tls: Option<TlsConfig>) -> Self {
        self.tls_override = Some(tls);
        self
    }

    // glue: reads active ControlRuntime handle if configured
    fn active_handle(&self) -> Option<tokio::runtime::Handle> {
        self.ctrl_handle
            .as_ref()
            .and_then(|slot| slot.read().clone())
    }

    // glue: resolves TLS config from override or global TiDB [security] cluster config
    fn resolve_tls(&self) -> Result<Option<TlsConfig>, Error> {
        if let Some(ov) = &self.tls_override {
            return Ok(ov.clone());
        }
        let cfg = config::get_global_config();
        let security = &cfg.security;
        if security.cluster_ssl_ca.is_empty() {
            return Ok(None);
        }
        crate::driver::security_to_tls_config(&security.cluster_security())
    }
}

impl AutoIDRpcDialer for TonicAutoIDDialer {
    // glue: builds a reusable lazy tonic::transport::Channel targeting the autoid leader
    fn dial(&self, addr: &str) -> Result<Arc<dyn AutoIDRpcClient>, Error> {
        let trimmed = addr
            .trim()
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        if trimmed.is_empty() {
            return Err(errors::new("empty autoid service leader address"));
        }
        let tls = self.resolve_tls()?;
        let scheme = if tls.is_some() { "https" } else { "http" };
        let uri = format!("{scheme}://{trimmed}");
        let mut endpoint = Endpoint::from_shared(uri)
            .map_err(|e| errors::new(e.to_string()))?
            .connect_timeout(DIAL_CONNECT_TIMEOUT);
        if let Some(tls) = tls {
            let mut client_tls =
                ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&tls.ca_pem));
            if let Some((cert, key)) = &tls.cert_and_key_pem {
                client_tls = client_tls.identity(Identity::from_pem(cert, key));
            }
            endpoint = endpoint
                .tls_config(client_tls)
                .map_err(|e| errors::new(e.to_string()))?;
        }
        let channel = if let Some(h) = self.active_handle() {
            let _guard = h.enter();
            endpoint.connect_lazy()
        } else {
            endpoint.connect_lazy()
        };
        Ok(Arc::new(TonicAutoIDClient {
            channel,
            ctrl_handle: self.ctrl_handle.as_ref().map(Arc::clone),
        }))
    }
}

struct TonicAutoIDClient {
    channel: Channel,
    ctrl_handle: Option<Arc<RwLock<Option<tokio::runtime::Handle>>>>,
}

impl TonicAutoIDClient {
    // glue: runs one unary AllocAutoID RPC on the cached tonic Channel
    async fn call_unary(
        channel: Channel,
        req: AutoIDRequest,
        timeout: Duration,
    ) -> Result<AutoIDResponse, AutoIDRpcError> {
        let fut = async move {
            let mut grpc = tonic::client::Grpc::new(channel);
            grpc.ready().await.map_err(|e| {
                AutoIDRpcError::Rpc(errors::new(format!(
                    "rpc error: code = Unavailable desc = {e}"
                )))
            })?;
            let codec = AutoIdProstCodec::<AutoIdRequestPb, AutoIdResponsePb>::default();
            let path = PathAndQuery::from_static(ALLOC_AUTO_ID_PATH);
            let mut tonic_req = tonic::Request::new(AutoIdRequestPb::from(req));
            tonic_req.set_timeout(timeout);
            match grpc.unary(tonic_req, path, codec).await {
                Ok(resp) => Ok(AutoIDResponse::from(resp.into_inner())),
                Err(status) if crate::diag::is_tonic_timeout_expired(&status) => Err(
                    AutoIDRpcError::DeadlineExceeded(errors::new("context deadline exceeded")),
                ),
                Err(status) => {
                    let msg = crate::diag::go_grpc_error_text(&status);
                    Err(AutoIDRpcError::Rpc(errors::new(msg)))
                }
            }
        };
        match tokio::time::timeout(timeout, fut).await {
            Ok(res) => res,
            Err(_) => Err(AutoIDRpcError::DeadlineExceeded(errors::new(
                "context deadline exceeded",
            ))),
        }
    }
}

impl AutoIDRpcClient for TonicAutoIDClient {
    // glue: dispatches unary AllocAutoID on ControlRuntime when configured
    fn alloc_auto_id<'a>(
        &'a self,
        req: AutoIDRequest,
        timeout: Duration,
    ) -> BoxFuture<'a, Result<AutoIDResponse, AutoIDRpcError>> {
        let channel = self.channel.clone();
        let ctrl = self
            .ctrl_handle
            .as_ref()
            .and_then(|slot| slot.read().clone());
        Box::pin(async move {
            if let Some(h) = ctrl {
                match h.spawn(Self::call_unary(channel, req, timeout)).await {
                    Ok(res) => res,
                    Err(e) => Err(AutoIDRpcError::Other(errors::new(format!(
                        "autoid rpc task failed: {e}"
                    )))),
                }
            } else {
                Self::call_unary(channel, req, timeout).await
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::{BufMut, Bytes, BytesMut};
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder as ServerBuilder;
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn autoid_proto_wire_encoding_matches_kvproto_field_numbers() {
        let req = AutoIdRequestPb {
            db_id: 2,
            tbl_id: 100,
            is_unsigned: true,
            n: 0,
            increment: 1,
            offset: 1,
            keyspace_id: tidb_infoschema::autoid::NULLSPACE_ID,
        };
        let encoded = req.encode_to_vec();
        // Hand-computed proto3 wire bytes for kvproto/proto/autoid.proto:
        // tag 1 (0x08) = 2
        // tag 2 (0x10) = 100 (0x64)
        // tag 3 (0x18) = 1 (true)
        // tag 4 omitted (n == 0 in proto3)
        // tag 5 (0x28) = 1
        // tag 6 (0x30) = 1
        // tag 7 (0x38) = 0xffff_ffff (5-byte varint: ff ff ff ff 0f)
        let expected: Vec<u8> = vec![
            0x08, 0x02, 0x10, 0x64, 0x18, 0x01, 0x28, 0x01, 0x30, 0x01, 0x38, 0xff, 0xff, 0xff,
            0xff, 0x0f,
        ];
        assert_eq!(encoded, expected);
        assert_eq!(AutoIdRequestPb::decode(encoded.as_slice()).unwrap(), req);

        let resp = AutoIdResponsePb {
            min: 50,
            max: 50,
            errmsg: b"boom".to_vec(),
        };
        let resp_bytes = resp.encode_to_vec();
        // tag 1 (0x08) = 50 (0x32), tag 2 (0x10) = 50 (0x32), tag 3 (0x1a) len 4 "boom"
        let expected_resp: Vec<u8> =
            vec![0x08, 0x32, 0x10, 0x32, 0x1a, 0x04, b'b', b'o', b'o', b'm'];
        assert_eq!(resp_bytes, expected_resp);
        assert_eq!(
            AutoIdResponsePb::decode(resp_bytes.as_slice()).unwrap(),
            resp
        );
    }

    fn grpc_frame(msg: &[u8]) -> Bytes {
        let mut out = BytesMut::with_capacity(5 + msg.len());
        out.put_u8(0); // uncompressed
        out.put_u32(msg.len() as u32);
        out.put_slice(msg);
        out.freeze()
    }

    #[tokio::test]
    async fn tonic_autoid_client_round_trips_over_http2_grpc() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);

        let srv = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let _ = ServerBuilder::new(TokioExecutor::new())
                .http2_only()
                .serve_connection(
                    io,
                    service_fn(move |req: hyper::Request<Incoming>| {
                        let hits_srv = Arc::clone(&hits_srv);
                        async move {
                            assert_eq!(req.uri().path(), ALLOC_AUTO_ID_PATH);
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            assert!(body.len() >= 5);
                            let pb_req = AutoIdRequestPb::decode(&body[5..]).unwrap();
                            assert_eq!(pb_req.n, 0);
                            assert_eq!(pb_req.db_id, 7);
                            assert_eq!(pb_req.tbl_id, 99);
                            assert_eq!(pb_req.keyspace_id, tidb_infoschema::autoid::NULLSPACE_ID);
                            let n = hits_srv.fetch_add(1, Ordering::SeqCst);
                            let pb_resp = AutoIdResponsePb {
                                min: 100 + n as i64,
                                max: 100 + n as i64,
                                errmsg: Vec::new(),
                            };
                            let frame = grpc_frame(&pb_resp.encode_to_vec());
                            let resp = hyper::Response::builder()
                                .status(200)
                                .header("content-type", "application/grpc")
                                .header("grpc-status", "0")
                                .body(Full::new(frame))
                                .unwrap();
                            Ok::<_, std::convert::Infallible>(resp)
                        }
                    }),
                )
                .await;
        });

        let dialer = TonicAutoIDDialer::new().with_tls_override(None);
        let cli = dialer.dial(&addr.to_string()).unwrap();

        let req = AutoIDRequest {
            db_id: 7,
            tbl_id: 99,
            is_unsigned: false,
            n: 0,
            increment: 1,
            offset: 1,
            keyspace_id: tidb_infoschema::autoid::NULLSPACE_ID,
        };
        let r1 = cli
            .alloc_auto_id(req, Duration::from_secs(5))
            .await
            .unwrap();
        let r2 = cli
            .alloc_auto_id(req, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!((r1.min, r1.max), (100, 100));
        assert_eq!((r2.min, r2.max), (101, 101));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        srv.abort();
    }

    #[tokio::test]
    async fn tonic_autoid_client_classifies_blackhole_timeout_as_deadline_exceeded() {
        // Accept TCP connection and never respond (simulates network-partitioned / blackholed leader).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let blackhole = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(30)).await;
        });

        let dialer = TonicAutoIDDialer::new().with_tls_override(None);
        let cli = dialer.dial(&addr.to_string()).unwrap();
        let req = AutoIDRequest {
            db_id: 7,
            tbl_id: 99,
            is_unsigned: false,
            n: 0,
            increment: 1,
            offset: 1,
            keyspace_id: tidb_infoschema::autoid::NULLSPACE_ID,
        };
        let err = cli
            .alloc_auto_id(req, Duration::from_millis(200))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, AutoIDRpcError::DeadlineExceeded(e) if e.to_string().contains("context deadline exceeded")),
            "expected DeadlineExceeded for blackholed leader, got {err:?}"
        );
        blackhole.abort();
    }
}
