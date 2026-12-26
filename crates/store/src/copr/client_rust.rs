//! The client-rust implementation of the copr boundary ([`TiKVRegionCache`],
//! [`TiKVStore`], [`ClientHelper`], [`Backoffer`]): ADR 0008, client-rust#22
//! (`tikv_client::CopSender`).
//!
//! Errors from client-rust become TiDB errors here: the D07.1 port of
//! `pkg/store/driver/error.ToTiDBErr` does not exist yet, so they are plain errors carrying
//! client-rust's message (spec §6).

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tidb_base::errors::Error;
use tidb_execdetails::clientgo::AtomicExecDetails;
use tidb_kv::KeyRange;
use tidb_kv::option::ReplicaReadType;
use tidb_runtime::KillCancel;
use tikv_client::proto::tikvpb::tikv_client::TikvClient;
use tikv_client::proto::{coprocessor, kvrpcpb};
use tikv_client::{
    Backoff, CopSender, DiagClient, Timestamp, TimestampExt, TransactionClient, TransactionOptions,
};

use crate::driver::safepoint::SafePointCache;

use super::tikv::{
    Backoffer, ClientHelper, KeyLocation, RPCContext, RegionVerID, ReqStats, TiKVRegionCache,
    TiKVStore, Variables,
};

/// `derr.ToTiDBErr` over [`crate::driver::error::to_tidb_err`].
// glue: client-rust error to TiDB error (D07.1 driver/error)
fn to_tidb_err(e: tikv_client::Error) -> Error {
    crate::driver::error::to_tidb_err(e.into())
}

/// client-go's `ErrConn` for a TiDB coprocessor request. `EXPLAIN ANALYZE` counts the error
/// under its cause (`getErrMsg`), the session sees it with the address.
struct TidbConnErr {
    addr: String,
    cause: String,
}

impl std::fmt::Display for TidbConnErr {
    // go: client-go client.ErrConn.Error L1
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}](1) {}", self.addr, self.cause)
    }
}

/// A failed TiDB coprocessor request: the text client-go counts it under, and the error.
struct TidbSendErr {
    cause: String,
    err: Error,
}

impl TidbSendErr {
    /// The request ran out of time. grpc-go reports that as a status, TiDB as a server timeout.
    // glue: grpc-go status of an expired context, and ErrTiKVServerTimeout
    fn timeout(addr: &str) -> Self {
        Self {
            cause: "rpc error: code = DeadlineExceeded desc = context deadline exceeded".to_owned(),
            err: crate::driver::error::ErrTiKVServerTimeout.fast_gen_by_args(tidb_base::go_args![
                format!("TiDB server timeout, address is {addr}")
            ]),
        }
    }
}

impl From<TidbConnErr> for TidbSendErr {
    // glue: the session's error and the cause of a client-go ErrConn
    fn from(e: TidbConnErr) -> Self {
        Self {
            err: Error::plain(e.to_string()),
            cause: e.cause,
        }
    }
}

/// Formats a TiDB coprocessor connection or non-timeout RPC error in client-go's
/// `ErrConn.Error()` form (`[%s](%d) %s`, `internal/client/client.go:137`), reusing the
/// Diagnostics Go grpc-go text helpers (`crate::diag::go_grpc_connect_error_text_resolved` and
/// `crate::diag::go_grpc_status_error_text_resolved`) so `INFORMATION_SCHEMA.CLUSTER_PROCESSLIST`
/// and other `EndpointType::TiDB` fan-out memtables match Go TiDB v8.5.8 warning text (`#1513`).
// glue: client-go internal/client.ErrConn.Error formatting for EndpointType::TiDB errors (#1513)
fn format_tidb_conn_err(
    addr: &str,
    err: &(dyn std::error::Error + 'static),
) -> impl Future<Output = TidbConnErr> + Send + 'static {
    enum Detail {
        Ready(String),
        Pending(std::pin::Pin<Box<dyn Future<Output = String> + Send + 'static>>),
    }
    let detail = if let Some(tikv_err) = err.downcast_ref::<tikv_client::Error>() {
        match tikv_err {
            tikv_client::Error::Grpc(transport_err) => Detail::Pending(Box::pin(
                crate::diag::go_grpc_connect_error_text_resolved(addr, transport_err),
            )),
            tikv_client::Error::Io(io_err) => Detail::Pending(Box::pin(
                crate::diag::go_grpc_connect_error_text_resolved(addr, io_err),
            )),
            tikv_client::Error::GrpcAPI(status) => Detail::Pending(Box::pin(
                crate::diag::go_grpc_status_error_text_resolved(Some(addr), status),
            )),
            other => Detail::Ready(format_error_chain(other)),
        }
    } else if let Some(status) = err.downcast_ref::<tonic::Status>() {
        Detail::Pending(Box::pin(crate::diag::go_grpc_status_error_text_resolved(
            Some(addr),
            status,
        )))
    } else if let Some(transport_err) = err.downcast_ref::<tonic::transport::Error>() {
        Detail::Pending(Box::pin(crate::diag::go_grpc_connect_error_text_resolved(
            addr,
            transport_err,
        )))
    } else {
        Detail::Ready(format_error_chain(err))
    };
    let addr = addr.to_owned();
    async move {
        let cause = match detail {
            Detail::Ready(s) => s,
            Detail::Pending(f) => f.await,
        };
        TidbConnErr { addr, cause }
    }
}

// glue: deduplicated std::error::Error::source() fallback for non-gRPC TiDB copr errors
fn format_error_chain(err: &dyn std::error::Error) -> String {
    let mut detail = err.to_string();
    let mut cur = err.source();
    while let Some(src) = cur {
        let s = src.to_string();
        if !s.is_empty() && !detail.contains(&s) {
            detail.push_str(": ");
            detail.push_str(&s);
        }
        cur = src.source();
    }
    detail
}

// glue: RegionVerID conversion between the copr boundary and client-rust
fn to_rust_ver(r: RegionVerID) -> tikv_client::RegionVerId {
    tikv_client::RegionVerId {
        id: r.id,
        conf_ver: r.conf_ver,
        ver: r.ver,
    }
}

// glue: RegionVerID conversion between client-rust and the copr boundary
fn from_rust_ver(r: &tikv_client::RegionVerId) -> RegionVerID {
    RegionVerID::new(r.id, r.conf_ver, r.ver)
}

// glue: client-rust CopRpcContext to the copr boundary's RPCContext
fn from_rust_ctx(c: tikv_client::transaction::CopRpcContext) -> RPCContext {
    RPCContext {
        region: from_rust_ver(&c.ver_id),
        peer: c.peer,
        addr: c.addr,
        store_id: c.store_id,
        store_estimated_wait_time: c.store_estimated_wait_time,
    }
}

/// TiDB's `backoff.Backoffer` over client-rust's time-budget [`Backoff`] with session
/// cancellation, `ExecDetails`, and `RUDetails` support.
pub struct ClientRustBackoffer {
    pub bo: Backoff,
    pub kill_cancel: Option<KillCancel>,
    pub exec_details: Option<Arc<AtomicExecDetails>>,
    pub ru_details: Option<Arc<tidb_execdetails::clientgo::AtomicRUDetails>>,
}

impl Backoffer for ClientRustBackoffer {
    // glue: backoff.Backoffer.Backoff(BoRegionMiss) on client-rust's Backoff (D07.1)
    async fn backoff_region_miss(&mut self, err: Error) -> Result<(), Error> {
        let kill_cancel = self.kill_cancel.clone();
        let exec_details = self.exec_details.clone();
        let scope = crate::driver::ExecDetailsScope::new(exec_details.as_ref());
        let fut = std::pin::pin!(self.bo.backoff(
            tikv_client::metrics::BackoffType::RegionMiss,
            tikv_client::Error::StringError(err.to_string()),
        ));
        run_with_cancel(kill_cancel.as_ref(), &scope, fut).await
    }

    // glue: backoff.Backoffer.BackoffWithMaxSleepTxnLockFast on client-rust's Backoff (D07.1)
    async fn backoff_with_max_sleep_txn_lock_fast(
        &mut self,
        max_sleep_ms: i64,
        err: Error,
    ) -> Result<(), Error> {
        let kill_cancel = self.kill_cancel.clone();
        let exec_details = self.exec_details.clone();
        let scope = crate::driver::ExecDetailsScope::new(exec_details.as_ref());
        let fut = std::pin::pin!(self.bo.backoff_with_max_sleep_txn_lock_fast(
            max_sleep_ms.max(0) as u64,
            tikv_client::Error::StringError(err.to_string()),
        ));
        run_with_cancel(kill_cancel.as_ref(), &scope, fut).await
    }

    // glue: backoff.Backoffer.GetTotalSleep on client-rust's Backoff (D07.1)
    fn get_total_sleep(&self) -> i64 {
        self.bo.total_sleep_ms() as i64
    }

    // glue: backoff.Backoffer.GetBackoffTimes on client-rust's Backoff (D07.1)
    fn get_backoff_times(&self) -> HashMap<String, isize> {
        self.bo
            .backoff_times()
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v as isize))
            .collect()
    }

    // glue: backoff.Backoffer.GetBackoffSleepMS on client-rust's Backoff (D07.1)
    fn get_backoff_sleep_ms(&self) -> HashMap<String, isize> {
        self.bo
            .backoff_sleep_ms()
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v as isize))
            .collect()
    }

    // glue: M-GOCTX reader for util.RUDetailsCtxKey on ClientRustBackoffer
    fn ru_details(&self) -> Option<Arc<tidb_execdetails::clientgo::AtomicRUDetails>> {
        self.ru_details.clone()
    }
}

/// Awaits `fut`, dropping the underlying `client-rust` RPC or backoff future immediately
/// when `kill_cancel` triggers (`Entry::is_canceled()` + tonic stream drop), and flushing
/// `ExecDetails` timings via `scope` on completion or drop.
///
/// Callers pin `fut` in-place *after* constructing `scope` (`ExecDetailsScope::new`) and pass
/// `Pin<&mut F>` here so the wrapper future stays O(1)-sized instead of duplicating `F`.
// glue: N3 §3.3 cancellation wrapper around client-rust async calls
async fn run_with_cancel<T, F>(
    kill_cancel: Option<&KillCancel>,
    scope: &crate::driver::ExecDetailsScope<'_>,
    fut: std::pin::Pin<&mut F>,
) -> Result<T, Error>
where
    F: Future<Output = Result<T, tikv_client::Error>>,
{
    match kill_cancel {
        Some(kc) => match kc.run(scope.run(fut)).await {
            None => Err(crate::driver::error::store_signal_to_error_for_cancel(
                Some(kc),
                kc.signal(),
            )),
            Some(res) => res.map_err(to_tidb_err),
        },
        None => scope.run(fut).await.map_err(to_tidb_err),
    }
}

/// The TiKV store as copr sees it: a client-rust transaction client.
pub struct ClientRustStore {
    client: Arc<TransactionClient>,
    /// The sender used for region-cache calls (any timestamp: they do not read data).
    cache_sender: CopSender,
    /// Shared GC safe point cache checked before returning coprocessor responses.
    safe_point: Arc<SafePointCache>,
    /// Per-(address, connect_timeout) gRPC channel cache shared across `kv.TiDB` coprocessor
    /// (5 s connect timeout matching client-go `dialTimeout`) and `Diagnostics` RPCs (20 s
    /// default connect timeout matching Go `grpc-go` `minConnectTimeout`) so repeated cluster
    /// queries reuse HTTP/2 connections without mixing different baked-in connect timeouts.
    grpc_channels: Arc<tokio::sync::RwLock<HashMap<(String, Duration), tonic::transport::Channel>>>,
}

/// gRPC connect timeout for coprocessor RPCs (`EndpointType::TiDB`), matching Go `client-go`
/// `dialTimeout = 5 * time.Second`.
const COPR_GRPC_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Looks up or dials a cached tonic gRPC channel for `(addr, connect_timeout)`.
// glue: per-(addr, timeout) tonic Channel cache over client-rust DiagClient::connect_grpc_with_timeout
async fn connect_grpc_cached_inner(
    diag: &DiagClient,
    cache: &tokio::sync::RwLock<HashMap<(String, Duration), tonic::transport::Channel>>,
    addr: &str,
    connect_timeout: Duration,
) -> Result<tonic::transport::Channel, Box<tikv_client::Error>> {
    let key = (addr.to_owned(), connect_timeout);
    if let Some(ch) = cache.read().await.get(&key).cloned() {
        return Ok(ch);
    }
    let ch = diag
        .connect_grpc_with_timeout(addr, connect_timeout)
        .await
        .map_err(Box::new)?;
    let mut guard = cache.write().await;
    Ok(guard.entry(key).or_insert(ch).clone())
}

impl ClientRustStore {
    /// Constructs the boundary with a standalone [`SafePointCache`] that is not refreshed by a
    /// background checker (suitable for tests and short-lived callers; reads fail with `9001`
    /// after 99 s unless updated). Production callers should use [`Self::with_safe_point`].
    // glue: constructs the boundary over a client-rust TransactionClient
    pub fn new(client: Arc<TransactionClient>) -> Result<ClientRustStore, Error> {
        Self::with_safe_point(client, Arc::new(SafePointCache::new()))
    }

    /// Constructs the boundary sharing an externally updated [`SafePointCache`].
    // glue: constructs the boundary with a shared safe point cache
    pub fn with_safe_point(
        client: Arc<TransactionClient>,
        safe_point: Arc<SafePointCache>,
    ) -> Result<ClientRustStore, Error> {
        crate::driver::register_store_limit_client(&client);
        let cache_sender = client
            .snapshot(
                Timestamp::from_version(0),
                TransactionOptions::new_optimistic().read_only(),
            )
            .cop_sender()
            .map_err(to_tidb_err)?;
        Ok(ClientRustStore {
            client,
            cache_sender,
            safe_point,
            grpc_channels: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
        })
    }

    /// Returns a cached tonic gRPC channel to `addr` for Diagnostics RPCs, dialing with
    /// [`tikv_client::DEFAULT_GRPC_CONNECT_TIMEOUT`] (20 s, matching Go `grpc-go`
    /// `minConnectTimeout`) on first use.
    // glue: per-addr gRPC channel cache for Diagnostics RPCs (20s connect timeout)
    pub(crate) async fn connect_grpc_cached(
        &self,
        addr: &str,
    ) -> Result<tonic::transport::Channel, Box<tikv_client::Error>> {
        connect_grpc_cached_inner(
            &self.client.diag_client(),
            &self.grpc_channels,
            addr,
            tikv_client::DEFAULT_GRPC_CONNECT_TIMEOUT,
        )
        .await
    }

    /// Evicts a cached Diagnostics gRPC channel (e.g. after a transport error so the next call
    /// redials).
    // glue: evicts broken channel from per-addr Diagnostics gRPC channel cache
    pub(crate) async fn evict_grpc_channel(&self, addr: &str) {
        self.grpc_channels
            .write()
            .await
            .remove(&(addr.to_owned(), tikv_client::DEFAULT_GRPC_CONNECT_TIMEOUT));
    }

    /// client-go `RegionCache.LoadRegionsInKeyRange(bo, startKey, endKey)`: the locations of
    /// every region overlapping `[start_key, end_key)` (an empty `end_key` is `+inf`), in key
    /// order, listed from PD (client-rust `CopSender::load_regions_in_key_range`,
    /// client-rust#140). The error is client-rust's, converted to a TiDB error.
    // go-l3: ADR-0008 client-go internal/locate RegionCache.LoadRegionsInKeyRange
    pub async fn load_regions_in_key_range(
        &self,
        bo: &mut Backoff,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Result<Vec<KeyLocation>, Error> {
        let locs = self
            .cache_sender
            .load_regions_in_key_range(bo, start_key, end_key)
            .await
            .map_err(to_tidb_err)?;
        Ok(locs
            .into_iter()
            .map(|l| KeyLocation {
                region: from_rust_ver(&l.ver_id),
                start_key: l.start_key,
                end_key: l.end_key,
                buckets: l.buckets,
            })
            .collect())
    }
}

impl TiKVRegionCache for ClientRustStore {
    type Backoffer = ClientRustBackoffer;

    // glue: RegionCache.BatchLocateKeyRanges over client-rust (WithNeedBuckets: need_buckets)
    async fn batch_locate_key_ranges(
        &self,
        bo: &mut ClientRustBackoffer,
        key_ranges: &[KeyRange],
        _need_leader: bool,
        need_buckets: bool,
    ) -> Result<Vec<KeyLocation>, Error> {
        let ranges: Vec<(&[u8], &[u8])> = key_ranges
            .iter()
            .map(|r| (r.start_key.0.as_slice(), r.end_key.0.as_slice()))
            .collect();
        let kill_cancel = bo.kill_cancel.clone();
        let exec_details = bo.exec_details.clone();
        let scope = crate::driver::ExecDetailsScope::new(exec_details.as_ref());
        let fut = std::pin::pin!(self.cache_sender.locate_key_ranges_with_options(
            &mut bo.bo,
            &ranges,
            need_buckets
        ));
        let locs = run_with_cancel(kill_cancel.as_ref(), &scope, fut).await?;
        Ok(locs
            .into_iter()
            .map(|l| KeyLocation {
                region: from_rust_ver(&l.ver_id),
                start_key: l.start_key,
                end_key: l.end_key,
                buckets: l.buckets,
            })
            .collect())
    }

    // glue: RegionCache.GetTiKVRPCContext over client-rust (leader only)
    async fn get_tikv_rpc_context(
        &self,
        bo: &mut ClientRustBackoffer,
        id: RegionVerID,
        _replica_read: ReplicaReadType,
        _follower_store_seed: u32,
    ) -> Result<Option<RPCContext>, Error> {
        let ver = to_rust_ver(id);
        let kill_cancel = bo.kill_cancel.clone();
        let exec_details = bo.exec_details.clone();
        let scope = crate::driver::ExecDetailsScope::new(exec_details.as_ref());
        let fut = std::pin::pin!(self.cache_sender.rpc_context(&ver));
        let ctx = run_with_cancel(kill_cancel.as_ref(), &scope, fut).await?;
        Ok(ctx.map(from_rust_ctx))
    }

    // glue: RegionCache.UpdateBucketsIfNeeded over client-rust CopSender::update_buckets_if_needed
    async fn update_buckets_if_needed(&self, region: RegionVerID, latest_buckets_ver: u64) {
        self.cache_sender
            .update_buckets_if_needed(&to_rust_ver(region), latest_buckets_ver)
            .await
    }
}

/// One iterator's client helper: a client-rust [`CopSender`] at the iterator's timestamp
/// (whose lock hints are the iterator's resolved / committed sets), plus a [`DiagClient`] for
/// direct `kv.TiDB` coprocessor RPCs (`EndpointType::TiDB`).
pub struct ClientRustHelper {
    sender: CopSender,
    diag: DiagClient,
    grpc_channels: Arc<tokio::sync::RwLock<HashMap<(String, Duration), tonic::transport::Channel>>>,
    trace_span: Option<tidb_execdetails::tracing::util::SpanHandle>,
    source_stmt: Option<tikv_client::SourceStmtInfo>,
}

// go-l3: ADR-0008 pkg/store/driver/tikv_driver.go injectTraceClient (SourceStmt on TiDB copr RPCs)
fn apply_source_stmt_to_cop_req(
    req: &mut coprocessor::Request,
    info: Option<&tikv_client::SourceStmtInfo>,
) {
    let Some(info) = info else {
        return;
    };
    let ctx_pb = req.context.get_or_insert_with(Default::default);
    let src = ctx_pb.source_stmt.get_or_insert_with(Default::default);
    src.connection_id = info.connection_id;
    src.session_alias = info.session_alias.clone();
}

impl ClientHelper for ClientRustHelper {
    type Backoffer = ClientRustBackoffer;

    // glue: ClientHelper.SendReqCtx over client-rust CopSender::send_with_stale_read
    async fn send_req_ctx(
        &self,
        bo: &mut ClientRustBackoffer,
        req: coprocessor::Request,
        region: RegionVerID,
        timeout: Duration,
        replica_read: tikv_client::ReplicaRead,
        stale_read: tikv_client::CopStaleRead,
        stats: Option<&ReqStats>,
    ) -> Result<(coprocessor::Response, Option<RPCContext>, String), Error> {
        let ver = to_rust_ver(region);
        let kill_cancel = bo.kill_cancel.clone();
        let exec_details = bo.exec_details.clone();
        let ru_details = bo.ru_details.clone();
        let _trace_guard = self.trace_span.as_ref().map(|span| {
            Box::new(crate::trace_bridge::RpcTraceSpanCollector::new(
                span.clone(),
            ))
        });
        let mut send_opts = tikv_client::CopSendOptions::new().replica_read(replica_read);
        if let Some(collector) = &_trace_guard {
            send_opts = send_opts.rpc_trace_observer(Some(collector.observer()));
        }
        let req_stats = stats.map(|_| Arc::new(tikv_client::SnapshotRuntimeStats::new()));
        send_opts = send_opts.runtime_stats(req_stats.clone());
        let scope = crate::driver::ExecDetailsScope::new_with_ru(
            exec_details.as_ref(),
            ru_details.as_ref(),
        );
        let fut = std::pin::pin!(
            self.sender
                .send_with_stale_read(&mut bo.bo, &ver, req, timeout, send_opts, stale_read,)
        );
        let r = run_with_cancel(kill_cancel.as_ref(), &scope, fut).await;
        if let (Some(dst), Some(src)) = (stats, &req_stats) {
            let sent = crate::driver::tikv::to_region_request_runtime_stats(src.rpc_stats());
            dst.lock().unwrap().merge(&sent);
        }
        let r = r?;
        let ctx = r.rpc_ctx.map(from_rust_ctx);
        let addr = ctx.as_ref().map(|c| c.addr.clone()).unwrap_or_default();
        Ok((r.resp, ctx, addr))
    }

    // glue: ClientHelper.SendReqCtx (EndpointType::TiDB) over client-rust DiagClient::connect_grpc_with_timeout(5s) + TikvClient::coprocessor
    async fn send_tidb_cop_req(
        &self,
        bo: &mut ClientRustBackoffer,
        mut req: coprocessor::Request,
        store_addr: &str,
        timeout: Duration,
        stats: Option<&ReqStats>,
    ) -> Result<(coprocessor::Response, Option<RPCContext>, String), Error> {
        apply_source_stmt_to_cop_req(&mut req, self.source_stmt.as_ref());
        let kill_cancel = bo.kill_cancel.clone();
        let exec_details = bo.exec_details.clone();
        let scope = crate::driver::ExecDetailsScope::new(exec_details.as_ref());
        let addr = store_addr.to_owned();
        let diag = self.diag.clone();
        let grpc_channels = Arc::clone(&self.grpc_channels);
        let rpc_fut = std::pin::pin!(async move {
            let fut = async {
                let channel = match connect_grpc_cached_inner(
                    &diag,
                    &grpc_channels,
                    &addr,
                    COPR_GRPC_CONNECT_TIMEOUT,
                )
                .await
                {
                    Ok(ch) => ch,
                    Err(e) => return Err(format_tidb_conn_err(&addr, &*e).await.into()),
                };
                let mut client = TikvClient::new(channel)
                    .max_decoding_message_size(usize::MAX)
                    .max_encoding_message_size(usize::MAX);
                let mut tonic_req = tonic::Request::new(req);
                if !timeout.is_zero() {
                    tonic_req.set_timeout(timeout);
                }
                match client.coprocessor(tonic_req).await {
                    Ok(resp) => Ok(resp.into_inner()),
                    Err(status)
                        if status.code() == tonic::Code::DeadlineExceeded
                            || crate::diag::is_tonic_timeout_expired(&status) =>
                    {
                        Err(TidbSendErr::timeout(&addr))
                    }
                    Err(status) => {
                        grpc_channels
                            .write()
                            .await
                            .remove(&(addr.clone(), COPR_GRPC_CONNECT_TIMEOUT));
                        Err(format_tidb_conn_err(&addr, &status).await.into())
                    }
                }
            };
            if timeout.is_zero() {
                fut.await
            } else {
                match tokio::time::timeout(timeout, fut).await {
                    Ok(res) => res,
                    Err(_) => Err(TidbSendErr::timeout(&addr)),
                }
            }
        });
        let start = std::time::Instant::now();
        let res = match kill_cancel.as_ref() {
            Some(kc) => {
                tokio::select! {
                    biased;
                    _ = kc.cancelled() => {
                        Err(TidbSendErr {
                            cause: "rpc error: code = Canceled desc = context canceled".to_owned(),
                            err: crate::driver::error::store_signal_to_error_for_cancel(Some(kc), kc.signal()),
                        })
                    }
                    res = scope.run(rpc_fut) => res,
                }
            }
            None => scope.run(rpc_fut).await,
        };
        if let Some(stats) = stats {
            let mut stats = stats.lock().unwrap();
            stats.record_rpc_runtime_stats("Cop", start.elapsed().as_nanos() as i64);
            if let Err(e) = &res {
                stats.error_stats.record_rpc_error_stats(&e.cause);
            }
        }
        let resp = res.map_err(|e| e.err)?;
        // Synthetic non-None RPCContext keeps handle_cop_response_keep on the TiDB path
        // instead of falling through into region-miss backoff (coprocessor.rs:2320).
        let ctx = RPCContext {
            addr: store_addr.to_owned(),
            ..Default::default()
        };
        Ok((resp, Some(ctx), store_addr.to_owned()))
    }

    // glue: ClientHelper.ResolveLocksWithOpts + BackoffWithMaxSleepTxnLockFast over client-rust
    async fn resolve_lock_and_wait(
        &self,
        bo: &mut ClientRustBackoffer,
        lock_info: kvrpcpb::LockInfo,
    ) -> Result<(), Error> {
        let kill_cancel = bo.kill_cancel.clone();
        let exec_details = bo.exec_details.clone();
        let scope = crate::driver::ExecDetailsScope::new(exec_details.as_ref());
        let fut = std::pin::pin!(self.sender.resolve_lock(&mut bo.bo, lock_info));
        run_with_cancel(kill_cancel.as_ref(), &scope, fut).await
    }

    // glue: wire KvExecCounterHook into client-rust CopSender::set_rpc_target_observer
    fn set_rpc_interceptor(
        &mut self,
        interceptor: Option<Arc<dyn tidb_kv::option::KvExecCounterHook>>,
    ) {
        let observer = interceptor
            .map(|hook| tikv_client::RpcTargetObserver::new(move |addr: &str| hook.mark(addr)));
        self.sender.set_rpc_target_observer(observer);
    }

    // glue: D14.3 TRACE span propagation into CopSender
    fn set_trace_span(&mut self, span: Option<tidb_execdetails::tracing::util::SpanHandle>) {
        self.trace_span = span;
    }

    // go-l3: ADR-0008 pkg/store/driver/tikv_driver.go injectTraceClient (SourceStmt on Cop/Lock RPCs)
    fn set_source_stmt(&mut self, info: Option<tidb_kv::TraceInfo>) {
        let mapped = info.map(|i| tikv_client::SourceStmtInfo {
            connection_id: i.connection_id,
            session_alias: i.session_alias,
        });
        self.sender.set_source_stmt(mapped.clone());
        self.source_stmt = mapped;
    }
}

impl TiKVStore for ClientRustStore {
    type Helper = ClientRustHelper;

    /// client-rust's lock hints start empty: a lock of the reader's own `start_ts` (only
    /// pipelined DML writes those, a write path) is not ignored (spec §6).
    // glue: NewClientHelper over a client-rust snapshot at start_ts
    fn new_client_helper(&self, start_ts: u64, _resolved_start_ts: bool) -> ClientRustHelper {
        let sender = self
            .client
            .snapshot(
                Timestamp::from_version(start_ts),
                TransactionOptions::new_optimistic().read_only(),
            )
            .cop_sender()
            .expect("keyspace disabled");
        ClientRustHelper {
            sender,
            diag: self.client.diag_client(),
            grpc_channels: Arc::clone(&self.grpc_channels),
            trace_span: None,
            source_stmt: None,
        }
    }

    // glue: backoff.NewBackofferWithVars over client-rust's time budget (D07.1)
    fn new_backoffer(&self, max_sleep_ms: i64, vars: &Variables) -> ClientRustBackoffer {
        let ms = (max_sleep_ms * vars.backoff_weight.max(1)).max(0) as u64;
        ClientRustBackoffer {
            bo: Backoff::time_budget(ms).start(),
            kill_cancel: vars.kill_cancel.clone(),
            exec_details: vars.exec_details.clone(),
            ru_details: vars.ru_details.clone(),
        }
    }

    /// Checks if reading at `start_ts` is visible relative to the cached GC safe point.
    // go-l3: ADR-0008 client-go tikv KVStore.CheckVisibility
    fn check_visibility(&self, start_ts: u64) -> Result<(), Error> {
        self.safe_point.check_visibility(start_ts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_memory::sqlkiller::SqlKiller;

    #[tokio::test]
    async fn client_rust_backoffer_cancels_on_kill() {
        let killer = SqlKiller::new();
        let kc = KillCancel::new(killer.signal_handle());
        let kc2 = kc.clone();
        let k2 = Arc::clone(&killer);
        killer.set_on_kill(Some(Box::new(move || kc2.notify())));
        let details = Arc::new(AtomicExecDetails::default());
        let mut bo = ClientRustBackoffer {
            bo: Backoff::time_budget(60_000).start(),
            kill_cancel: Some(kc),
            exec_details: Some(Arc::clone(&details)),
            ru_details: None,
        };
        // Advance past initial 1-2ms sleeps so the tested backoff sleeps long enough to race kill.
        for _ in 0..7 {
            let _ = bo.bo.next_delay_duration();
        }
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            k2.send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
        });
        let start = std::time::Instant::now();
        let mut err = None;
        for _ in 0..32 {
            if let Err(e) = bo.backoff_region_miss(Error::plain("region miss")).await {
                err = Some(e);
                break;
            }
        }
        let err = err.expect("backoff loop must be interrupted by KillCancel");
        assert_eq!(err.code(), tidb_base::errno::ErrQueryInterrupted as isize);
        assert!(start.elapsed() < Duration::from_secs(2));
        let snap = details.snapshot();
        assert!(
            snap.backoff_count > 0 && snap.backoff_duration > 0,
            "expected backoff exec details even when killed mid-sleep, got {snap:?}"
        );
    }

    #[tokio::test]
    async fn client_rust_run_with_cancel_maps_all_five_signals() {
        use tidb_memory::sqlkiller::{
            MaxExecTimeExceeded, QueryInterrupted, QueryMemoryExceeded, RunawayQueryExceeded,
            ServerMemoryExceeded,
        };
        let cases = [
            (
                QueryInterrupted,
                "[tikv:1317]Query execution was interrupted",
            ),
            (
                MaxExecTimeExceeded,
                "[executor:3024]Query execution was interrupted, maximum statement execution time exceeded",
            ),
            (
                QueryMemoryExceeded,
                "[executor:8175]Your query has been cancelled due to exceeding the allowed memory limit for a single SQL query. Please try narrowing your query scope or increase the tidb_mem_quota_query limit and try again.[conn=-1]",
            ),
            (
                ServerMemoryExceeded,
                "[executor:8176]Your query has been cancelled due to exceeding the allowed memory limit for the tidb-server instance and this query is currently using the most memory. Please try narrowing your query scope or increase the tidb_server_memory_limit and try again.[conn=-1]",
            ),
            (
                RunawayQueryExceeded,
                "[executor:8253]Query execution was interrupted, identified as runaway query [exceed tidb side]",
            ),
        ];
        for (sig, exp) in cases {
            let killer = SqlKiller::new();
            let kc = KillCancel::new(killer.signal_handle());
            killer.send_kill_signal(sig);
            let scope = crate::driver::ExecDetailsScope::new(None);
            let pending = std::pin::pin!(std::future::pending::<tikv_client::Result<()>>());
            let err: Error = run_with_cancel(Some(&kc), &scope, pending)
                .await
                .unwrap_err();
            assert_eq!(err.to_string(), exp, "signal {sig}");
        }
    }

    #[tokio::test]
    async fn client_rust_backoffer_exposes_direct_and_shared_budget_backoffs() {
        let mut bo = ClientRustBackoffer {
            bo: Backoff::time_budget(10_000).start(),
            kill_cancel: None,
            exec_details: None,
            ru_details: None,
        };
        bo.backoff_region_miss(Error::plain("epoch")).await.unwrap();
        // Simulate an internal client-rust backoff on a cloned Backoff handle (as
        // `CopSender::resolve_lock` and `send_with_options` do).
        let mut cloned = bo.bo.clone();
        cloned
            .backoff_with_max_sleep_txn_lock_fast(
                5,
                tikv_client::Error::StringError("locked".into()),
            )
            .await
            .unwrap();

        let times = bo.get_backoff_times();
        assert_eq!(times.get("regionMiss"), Some(&1), "times={times:?}");
        assert_eq!(times.get("txnLockFast"), Some(&1), "times={times:?}");

        let sleep_ms = bo.get_backoff_sleep_ms();
        let rm_ms = sleep_ms.get("regionMiss").copied().unwrap_or(0);
        let lf_ms = sleep_ms.get("txnLockFast").copied().unwrap_or(0);
        assert!(rm_ms > 0, "sleep_ms={sleep_ms:?}");
        assert!(lf_ms > 0, "sleep_ms={sleep_ms:?}");
        assert_eq!((rm_ms + lf_ms) as i64, bo.get_total_sleep());
    }

    #[test]
    fn cop_run_with_cancel_future_stays_within_jemalloc_tcache_budget() {
        // jemalloc's default tcache_max is 32 KiB. Keep coprocessor async futures well under
        // 16 KiB and ensure `run_with_cancel` does not duplicate its inner future across
        // match/select branches.
        const MAX_FUTURE_BYTES: usize = 16 * 1024;
        const MAX_WRAPPER_OVERHEAD_BYTES: usize = 2048;

        #[allow(dead_code)]
        struct PaddedFuture([u8; 4096]);
        impl Future for PaddedFuture {
            type Output = tikv_client::Result<()>;
            fn poll(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Self::Output> {
                std::task::Poll::Ready(Ok(()))
            }
        }

        let scope = crate::driver::ExecDetailsScope::new(None);
        let inner = std::pin::pin!(PaddedFuture([0; 4096]));
        let wrapped = run_with_cancel(None, &scope, inner);
        let wrapped_bytes = std::mem::size_of_val(&wrapped);
        assert!(
            wrapped_bytes <= MAX_WRAPPER_OVERHEAD_BYTES,
            "cop run_with_cancel future is {wrapped_bytes} bytes (> {MAX_WRAPPER_OVERHEAD_BYTES} B; \
             must stay O(1)-sized independent of inner future size)"
        );

        fn future_size_send_req<'a, F, Fut>(_: F) -> usize
        where
            F: FnOnce(
                &'a ClientRustHelper,
                &'a mut ClientRustBackoffer,
                coprocessor::Request,
                RegionVerID,
                Duration,
                tikv_client::ReplicaRead,
                tikv_client::CopStaleRead,
            ) -> Fut,
            Fut: Future,
        {
            std::mem::size_of::<Fut>()
        }

        let send_req_bytes = future_size_send_req(|helper, bo, req, region, timeout, rr, st| {
            helper.send_req_ctx(bo, req, region, timeout, rr, st, None)
        });
        assert!(
            send_req_bytes <= MAX_FUTURE_BYTES,
            "ClientRustHelper::send_req_ctx future is {send_req_bytes} bytes, exceeding \
             {MAX_FUTURE_BYTES} B guardrail (jemalloc tcache_max is 32 KiB)"
        );
    }

    #[tokio::test]
    async fn format_tidb_conn_err_includes_addr_and_cause_chain() {
        // 1. Closed port -> exact Go `[addr](1) rpc error: code = Unavailable desc = connection error: desc = "transport: Error while dialing: dial tcp <addr>: connect: connection refused"`.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        drop(listener);

        let transport_err = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .expect_err("connect to closed port must fail");
        let tikv_err = tikv_client::Error::from(transport_err);
        let formatted = format_tidb_conn_err(&addr, &tikv_err).await.to_string();
        assert_eq!(
            formatted,
            format!(
                "[{addr}](1) rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp {addr}: connect: connection refused\""
            )
        );

        // 1b. Hostname target (`localhost:<port>`) keeps `[localhost:<port>](1)` in client-go's
        //     outer prefix while printing the resolved IP inside `dial tcp <ip>:<port>: ...`.
        let port = addr.rsplit_once(':').unwrap().1;
        let host_addr = format!("localhost:{port}");
        let host_transport_err =
            tonic::transport::Endpoint::from_shared(format!("http://{host_addr}"))
                .unwrap()
                .connect()
                .await
                .expect_err("connect to closed localhost port must fail");
        let host_tikv_err = tikv_client::Error::from(host_transport_err);
        let host_formatted = format_tidb_conn_err(&host_addr, &host_tikv_err)
            .await
            .to_string();
        let expected_v4 = format!(
            "[{host_addr}](1) rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp 127.0.0.1:{port}: connect: connection refused\""
        );
        let expected_v6 = format!(
            "[{host_addr}](1) rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp [::1]:{port}: connect: connection refused\""
        );
        assert!(
            host_formatted == expected_v4 || host_formatted == expected_v6,
            "unexpected hostname formatted error: {host_formatted}"
        );

        // 2. Connect timeout (tonic Endpoint::connect_timeout -> Elapsed "deadline has elapsed") -> Go `dial tcp <addr>: i/o timeout`.
        struct StalledConnector;
        impl tonic::codegen::Service<tonic::transport::Uri> for StalledConnector {
            type Response = hyper_util::rt::TokioIo<tokio::net::TcpStream>;
            type Error = std::io::Error;
            type Future =
                std::pin::Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(
                &mut self,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), Self::Error>> {
                std::task::Poll::Ready(Ok(()))
            }

            fn call(&mut self, _req: tonic::transport::Uri) -> Self::Future {
                Box::pin(async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    Err(std::io::Error::other("unreachable"))
                })
            }
        }
        let timeout_addr = "10.255.255.1:10080";
        let timeout_err = tonic::transport::Endpoint::from_shared(format!("http://{timeout_addr}"))
            .unwrap()
            .connect_timeout(Duration::from_millis(50))
            .connect_with_connector(StalledConnector)
            .await
            .expect_err("stalled connector must hit connect_timeout");
        let timeout_tikv_err = tikv_client::Error::from(timeout_err);
        assert_eq!(
            format_tidb_conn_err(timeout_addr, &timeout_tikv_err)
                .await
                .to_string(),
            format!(
                "[{timeout_addr}](1) rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp {timeout_addr}: i/o timeout\""
            )
        );

        // 3. Unresolvable DNS host -> Go `dial tcp: lookup <host>: no such host`.
        let dns_addr = "nohost-1483.invalid:10080";
        let dns_err = tonic::transport::Endpoint::from_shared(format!("http://{dns_addr}"))
            .unwrap()
            .connect()
            .await
            .expect_err("unresolvable host must fail");
        let dns_tikv_err = tikv_client::Error::from(dns_err);
        assert_eq!(
            format_tidb_conn_err(dns_addr, &dns_tikv_err)
                .await
                .to_string(),
            format!(
                "[{dns_addr}](1) rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp: lookup nohost-1483.invalid: no such host\""
            )
        );

        // 4. gRPC status error -> Go `rpc error: code = <Code> desc = <msg>` omitting metadata.
        let mut status = tonic::Status::unavailable("remote node shutting down");
        status
            .metadata_mut()
            .insert("date", "Wed, 23 Dec 2026 00:00:00 GMT".parse().unwrap());
        assert_eq!(
            format_tidb_conn_err(&addr, &status).await.to_string(),
            format!("[{addr}](1) rpc error: code = Unavailable desc = remote node shutting down")
        );

        // 5. EXPLAIN ANALYZE counts an error under its cause (`getErrMsg`), without the address.
        let sent = TidbSendErr::from(format_tidb_conn_err(&addr, &status).await);
        assert_eq!(
            sent.cause,
            "rpc error: code = Unavailable desc = remote node shutting down"
        );
        assert_eq!(sent.err.to_string(), format!("[{addr}](1) {}", sent.cause));
    }

    #[test]
    fn apply_source_stmt_to_cop_req_injects_and_preserves_existing_fields() {
        let mut req_none = coprocessor::Request::default();
        apply_source_stmt_to_cop_req(&mut req_none, None);
        assert!(req_none.context.is_none());

        let info = tikv_client::SourceStmtInfo {
            connection_id: 99,
            session_alias: "cop_alias".to_owned(),
        };
        let mut req_empty = coprocessor::Request::default();
        apply_source_stmt_to_cop_req(&mut req_empty, Some(&info));
        let src = req_empty
            .context
            .as_ref()
            .and_then(|c| c.source_stmt.as_ref())
            .expect("source_stmt populated");
        assert_eq!(src.connection_id, 99);
        assert_eq!(src.session_alias, "cop_alias");

        let mut req_existing = coprocessor::Request {
            context: Some(kvrpcpb::Context {
                source_stmt: Some(kvrpcpb::SourceStmt {
                    start_ts: 12345,
                    stmt_id: 7,
                    connection_id: 1,
                    session_alias: "old".to_owned(),
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        apply_source_stmt_to_cop_req(&mut req_existing, Some(&info));
        let src = req_existing
            .context
            .as_ref()
            .and_then(|c| c.source_stmt.as_ref())
            .expect("source_stmt preserved");
        assert_eq!(src.start_ts, 12345);
        assert_eq!(src.stmt_id, 7);
        assert_eq!(src.connection_id, 99);
        assert_eq!(src.session_alias, "cop_alias");
    }
}
