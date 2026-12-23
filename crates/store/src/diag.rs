//! `DiagStorage` implementation for [`crate::driver::TikvStore`] backed by `client-rust`
//! [`tikv_client::DiagClient`] (`D12.13` `CSD1`,
//! `specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md` §3.3).

use std::time::Duration;

use futures::StreamExt;
use tidb_base::gostd::net as gonet;
use tidb_base::{Error, errors};
use tidb_kv::diag::{
    DiagBackgroundSettings, DiagHttpResponse, DiagLockWaitEntry, DiagLogMessage, DiagLogStream,
    DiagPdMember, DiagPdMembers, DiagRegionInfo, DiagRegionPeer, DiagRegionWithLeader,
    DiagResolvingLock, DiagResourceGroup, DiagRunawayRule, DiagRunawaySettings, DiagRunawayWatch,
    DiagSearchLogRequest, DiagServerInfoItem, DiagStorage, DiagStoreLabel, DiagStoreMeta,
};
use tidb_kv::kv::KvFuture;
use tikv_client::proto::{diagnosticspb, kvrpcpb, metapb, pdpb, resource_manager};

use crate::driver::TikvStore;
use crate::driver::error::to_tidb_err;

fn map_client_err(err: tikv_client::Error) -> Error {
    to_tidb_err(err.into())
}

// glue: detect hyper-util / tonic Endpoint::connect_timeout Elapsed errors ("deadline has elapsed") (#1513)
fn is_connect_timeout_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if e.is::<tokio::time::error::Elapsed>() {
            return true;
        }
        if let Some(io_err) = e.downcast_ref::<std::io::Error>()
            && io_err.kind() == std::io::ErrorKind::TimedOut
            && io_err.raw_os_error().is_none()
        {
            return true;
        }
        let msg = e.to_string();
        if msg == "deadline has elapsed" || msg == "operation timed out" {
            return true;
        }
        cur = e.source();
    }
    false
}

// glue: resolve hostname `host:port` to its first socket address for Go `dial tcp <ip>:<port>`
// wording on non-DNS dial failures; IP literals return immediately without DNS I/O (#1481, #1491)
async fn resolve_dial_addr_for_err(addr: &str) -> String {
    let host_port = gonet::strip_url_scheme(addr);
    if host_port.parse::<std::net::SocketAddr>().is_ok() {
        return host_port.to_owned();
    }
    match tokio::time::timeout(
        Duration::from_millis(200),
        tokio::net::lookup_host(host_port),
    )
    .await
    {
        Ok(Ok(mut addrs)) => addrs
            .next()
            .map(|sa| sa.to_string())
            .unwrap_or_else(|| host_port.to_owned()),
        _ => host_port.to_owned(),
    }
}

// glue: classify a gRPC dial failure into either a formatted DNS lookup string or a per-address
// dial suffix so async callers can resolve hostnames without holding `&dyn Error` across `.await`
enum GrpcDialCause {
    Dns(String),
    DialSuffix(String),
}

// glue: classify a gRPC dial failure into a DNS lookup string or per-address dial suffix (#1481, #1491, #1513)
fn classify_grpc_dial_cause(addr: &str, err: &(dyn std::error::Error + 'static)) -> GrpcDialCause {
    let host_port = gonet::strip_url_scheme(addr);
    if is_connect_timeout_error(err) {
        return GrpcDialCause::DialSuffix("i/o timeout".to_owned());
    }
    if let Some(io_err) = gonet::find_io_error(err) {
        if let Some(dns) = gonet::dns_lookup_error(host_port, io_err) {
            return GrpcDialCause::Dns(dns);
        }
        return GrpcDialCause::DialSuffix(gonet::dial_io_error_text(io_err));
    }
    // Walk to the deepest non-generic source for DNS / TLS / URI errors.
    let mut deepest: &dyn std::error::Error = err;
    while let Some(src) = deepest.source() {
        deepest = src;
    }
    GrpcDialCause::DialSuffix(deepest.to_string())
}

// glue: wrap classified gRPC dial cause in Go grpc-go Unavailable transport envelope (#1481, #1491, #1513)
fn format_grpc_dial_cause(host_port: &str, cause: GrpcDialCause) -> String {
    let dial_cause = match cause {
        GrpcDialCause::Dns(dns) => dns,
        GrpcDialCause::DialSuffix(suffix) => format!("dial tcp {host_port}: {suffix}"),
    };
    format!(
        "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: {dial_cause}\""
    )
}

/// Formats a gRPC transport/connect failure identically to Go grpc-go's dial error:
/// `rpc error: code = Unavailable desc = connection error: desc = "transport: Error while dialing: dial tcp <addr>: <cause>"`.
// glue: Go grpc-go dial/connect error text parity (#1481, #1491, #1513)
pub(crate) fn go_grpc_connect_error_text(
    addr: &str,
    err: &(dyn std::error::Error + 'static),
) -> String {
    let cause = classify_grpc_dial_cause(addr, err);
    format_grpc_dial_cause(gonet::strip_url_scheme(addr), cause)
}

/// Async counterpart to [`go_grpc_connect_error_text`] that resolves non-IP hostnames to their
/// IP address on non-DNS dial failures, matching Go `net.Dial`'s resolved `OpError.Addr`.
// glue: Go grpc-go dial error with resolved IP for hostname targets (#1481, #1491, #1513)
pub(crate) fn go_grpc_connect_error_text_resolved(
    addr: &str,
    err: &(dyn std::error::Error + 'static),
) -> impl std::future::Future<Output = String> + Send + 'static {
    let cause = classify_grpc_dial_cause(addr, err);
    let addr = addr.to_owned();
    async move {
        match cause {
            GrpcDialCause::Dns(_) => format_grpc_dial_cause(gonet::strip_url_scheme(&addr), cause),
            GrpcDialCause::DialSuffix(_) => {
                let dial_addr = resolve_dial_addr_for_err(&addr).await;
                format_grpc_dial_cause(&dial_addr, cause)
            }
        }
    }
}

// glue: map DiagClient::connect_grpc errors to Go grpc-go connect/status error text (#1481, #1491)
async fn map_grpc_connect_err(addr: &str, err: tikv_client::Error) -> Error {
    let fut = match &err {
        tikv_client::Error::Grpc(transport_err) => {
            Some(go_grpc_connect_error_text_resolved(addr, transport_err))
        }
        tikv_client::Error::Io(io_err) => Some(go_grpc_connect_error_text_resolved(addr, io_err)),
        tikv_client::Error::GrpcAPI(status) => {
            return errors::new(go_grpc_status_error_text_resolved(Some(addr), status).await);
        }
        _ => None,
    };
    match fut {
        Some(f) => errors::new(f.await),
        None => map_client_err(err),
    }
}

// glue: Go grpc-go context.WithTimeout / DeadlineExceeded text on a ready connection (#1481)
const GO_GRPC_DEADLINE_EXCEEDED: &str =
    "rpc error: code = DeadlineExceeded desc = context deadline exceeded";
// glue: Go grpc-go picker_wrapper.go:129 deadline exceeded before a transport becomes ready (#1481)
const GO_GRPC_CONNECT_DEADLINE_EXCEEDED: &str = "rpc error: code = DeadlineExceeded desc = context deadline exceeded while waiting for connections to become ready";

// glue: detect tonic 0.12 client-side GrpcTimeout expiry (maps TimeoutExpired to Code::Cancelled
// "Timeout expired", whereas Go grpc-go reports Code::DeadlineExceeded "context deadline exceeded") (#1481)
pub(crate) fn is_tonic_timeout_expired(status: &tonic::Status) -> bool {
    use std::error::Error as StdError;

    if status.message() == "Timeout expired"
        && matches!(
            status.code(),
            tonic::Code::Cancelled | tonic::Code::DeadlineExceeded
        )
    {
        return true;
    }
    let mut src = status.source();
    while let Some(err) = src {
        if err.is::<tonic::TimeoutExpired>() {
            return true;
        }
        src = err.source();
    }
    false
}

// glue: detect whether a tonic::Status::Unavailable wraps a client-side dial failure (#1481, #1491)
fn dial_source_in_status<'a>(
    addr: &str,
    status: &'a tonic::Status,
) -> Option<&'a (dyn std::error::Error + 'static)> {
    use std::error::Error as StdError;

    if status.code() != tonic::Code::Unavailable {
        return None;
    }
    let src = status.source()?;
    if is_connect_timeout_error(src) {
        return Some(src);
    }
    if let Some(io_err) = gonet::find_io_error(src) {
        let is_dial = status.message().contains("connect")
            || gonet::dns_lookup_error(gonet::strip_url_scheme(addr), io_err).is_some()
            || matches!(
                io_err.kind(),
                std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::AddrNotAvailable
                    | std::io::ErrorKind::PermissionDenied
                    | std::io::ErrorKind::HostUnreachable
                    | std::io::ErrorKind::NetworkUnreachable
            )
            || {
                #[cfg(target_os = "macos")]
                {
                    matches!(io_err.raw_os_error(), Some(51 | 65))
                }
                #[cfg(all(unix, not(target_os = "macos")))]
                {
                    matches!(io_err.raw_os_error(), Some(101 | 113))
                }
                #[cfg(not(unix))]
                {
                    false
                }
            };
        if is_dial {
            return Some(src);
        }
    }
    None
}

/// Formats a [`tonic::Status`] identically to Go
/// `google.golang.org/grpc/internal/status.(*Status).String`:
/// `"rpc error: code = <codes.Code.String()> desc = <message>"`.
///
/// When `addr` is provided and `status` wraps a client-side dial/transport failure (such as a
/// cached channel reconnecting to a stopped peer) or a local tonic timeout, formats it as Go's
/// `Unavailable` dial error or `DeadlineExceeded` (`context deadline exceeded`).
///
/// Omits tonic's `details` and `metadata` (such as per-request `date` headers) so external
/// warnings (e.g. `INFORMATION_SCHEMA.CLUSTER_LOG`, `INSPECTION_RESULT`) match Go TiDB v8.5.8
/// verbatim and stay deterministic across requests.
// glue: Go grpc-go status.Status.String() + codes.Code.String() formatting (#1481)
pub(crate) fn go_grpc_status_error_text(addr: Option<&str>, status: &tonic::Status) -> String {
    if is_tonic_timeout_expired(status) {
        return GO_GRPC_DEADLINE_EXCEEDED.to_owned();
    }
    if let Some(addr) = addr
        && let Some(src) = dial_source_in_status(addr, status)
    {
        return go_grpc_connect_error_text(addr, src);
    }
    go_grpc_error_text(status)
}

/// Async counterpart to [`go_grpc_status_error_text`] that resolves non-IP hostnames to their
/// IP address when `status` wraps a non-DNS client-side dial failure.
// glue: Go grpc-go status error with resolved IP for hostname dial failures (#1481, #1491, #1513)
pub(crate) fn go_grpc_status_error_text_resolved(
    addr: Option<&str>,
    status: &tonic::Status,
) -> impl std::future::Future<Output = String> + Send + 'static {
    let dial_fut = if !is_tonic_timeout_expired(status)
        && let Some(addr) = addr
        && let Some(src) = dial_source_in_status(addr, status)
    {
        Some(go_grpc_connect_error_text_resolved(addr, src))
    } else {
        None
    };
    let immediate = if dial_fut.is_none() {
        Some(go_grpc_status_error_text(addr, status))
    } else {
        None
    };
    async move {
        if let Some(fut) = dial_fut {
            fut.await
        } else {
            immediate.unwrap_or_default()
        }
    }
}

/// Formats a [`tonic::Status`] code and message using Go `codes.Code.String()`.
// glue: Go grpc-go status.Status.String() + codes.Code.String() formatting (#1481)
pub(crate) fn go_grpc_error_text(status: &tonic::Status) -> String {
    let code = match status.code() {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "Canceled",
        tonic::Code::Unknown => "Unknown",
        tonic::Code::InvalidArgument => "InvalidArgument",
        tonic::Code::DeadlineExceeded => "DeadlineExceeded",
        tonic::Code::NotFound => "NotFound",
        tonic::Code::AlreadyExists => "AlreadyExists",
        tonic::Code::PermissionDenied => "PermissionDenied",
        tonic::Code::ResourceExhausted => "ResourceExhausted",
        tonic::Code::FailedPrecondition => "FailedPrecondition",
        tonic::Code::Aborted => "Aborted",
        tonic::Code::OutOfRange => "OutOfRange",
        tonic::Code::Unimplemented => "Unimplemented",
        tonic::Code::Internal => "Internal",
        tonic::Code::Unavailable => "Unavailable",
        tonic::Code::DataLoss => "DataLoss",
        tonic::Code::Unauthenticated => "Unauthenticated",
    };
    format!("rpc error: code = {code} desc = {}", status.message())
}

// glue: await a gRPC dial within `timeout`, matching Go grpc-go picker_wrapper.go:129 text (#1481)
async fn connect_grpc_with_budget<F>(
    addr: &str,
    timeout: Duration,
    connect: F,
) -> Result<tonic::transport::Channel, Error>
where
    F: std::future::Future<Output = Result<tonic::transport::Channel, Box<tikv_client::Error>>>,
{
    match tokio::time::timeout(timeout, connect).await {
        Err(_) => Err(errors::new(GO_GRPC_CONNECT_DEADLINE_EXCEEDED)),
        Ok(Ok(ch)) => Ok(ch),
        Ok(Err(e)) => Err(map_grpc_connect_err(addr, *e).await),
    }
}

// glue: DiagnosticsClient::server_info RPC on an established gRPC channel
async fn server_info_on_channel(
    ch: tonic::transport::Channel,
    addr: &str,
    info_tp: i32,
    timeout: Duration,
) -> Result<Vec<DiagServerInfoItem>, (tonic::Code, Error)> {
    let mut client = diagnosticspb::diagnostics_client::DiagnosticsClient::new(ch);
    let mut req = tonic::Request::new(diagnosticspb::ServerInfoRequest { tp: info_tp });
    req.set_timeout(timeout);
    let resp = match client.server_info(req).await {
        Ok(r) => r.into_inner(),
        Err(s) => {
            let code = if is_tonic_timeout_expired(&s) {
                tonic::Code::DeadlineExceeded
            } else {
                s.code()
            };
            let msg = go_grpc_status_error_text_resolved(Some(addr), &s).await;
            return Err((code, errors::new(msg)));
        }
    };
    Ok(resp
        .items
        .into_iter()
        .map(|item| DiagServerInfoItem {
            tp: item.tp,
            name: item.name,
            pairs: item.pairs.into_iter().map(|p| (p.key, p.value)).collect(),
        })
        .collect())
}

// glue: DiagnosticsClient::search_log streaming RPC on an established gRPC channel
async fn search_log_on_channel(
    ch: tonic::transport::Channel,
    addr: &str,
    req: DiagSearchLogRequest,
) -> Result<DiagLogStream, (tonic::Code, Error)> {
    let mut client = diagnosticspb::diagnostics_client::DiagnosticsClient::new(ch);
    let pb_req = diagnosticspb::SearchLogRequest {
        start_time: req.start_time,
        end_time: req.end_time,
        levels: req.levels,
        patterns: req.patterns,
        target: req.target,
    };
    let stream = match client.search_log(tonic::Request::new(pb_req)).await {
        Ok(r) => r.into_inner(),
        Err(s) => {
            let code = if is_tonic_timeout_expired(&s) {
                tonic::Code::DeadlineExceeded
            } else {
                s.code()
            };
            let msg = go_grpc_status_error_text_resolved(Some(addr), &s).await;
            return Err((code, errors::new(msg)));
        }
    };
    let addr_owned = addr.to_owned();
    let mapped = stream.map(move |res| {
        res.map(|batch| {
            batch
                .messages
                .into_iter()
                .map(|m| DiagLogMessage {
                    time: m.time,
                    level: m.level,
                    message: m.message,
                })
                .collect()
        })
        .map_err(|s| errors::new(go_grpc_status_error_text(Some(&addr_owned), &s)))
    });
    Ok(mapped.boxed())
}

// glue: raw client-go RegionCache.LoadRegionsInKeyRange error parity (no ToTiDBErr, D12.15 P1)
fn map_load_regions_err(err: tikv_client::Error) -> Error {
    match err {
        tikv_client::Error::BackoffExhausted {
            kind: tikv_client::metrics::BackoffType::PdRpc,
            ..
        } => errors::new(""),
        other => errors::new(other.to_string()),
    }
}

fn convert_store(s: metapb::Store) -> DiagStoreMeta {
    DiagStoreMeta {
        id: s.id,
        address: s.address,
        status_address: s.status_address,
        peer_address: s.peer_address,
        state: s.state,
        node_state: s.node_state,
        version: s.version,
        git_hash: s.git_hash,
        start_timestamp: s.start_timestamp,
        deploy_path: s.deploy_path,
        labels: s
            .labels
            .into_iter()
            .map(|l| DiagStoreLabel {
                key: l.key,
                value: l.value,
            })
            .collect(),
    }
}

fn convert_member(m: pdpb::Member) -> DiagPdMember {
    DiagPdMember {
        name: m.name,
        member_id: m.member_id,
        client_urls: m.client_urls,
        peer_urls: m.peer_urls,
        deploy_path: m.deploy_path,
        binary_version: m.binary_version,
        git_hash: m.git_hash,
    }
}

fn convert_resource_group(g: resource_manager::ResourceGroup) -> DiagResourceGroup {
    let (fill_rate, burst_limit) = g
        .r_u_settings
        .and_then(|ru| ru.r_u)
        .and_then(|tb| tb.settings)
        .map_or((0, 0), |s| (s.fill_rate, s.burst_limit));
    let runaway_settings = g.runaway_settings.map(|rs| DiagRunawaySettings {
        rule: rs.rule.map(|r| DiagRunawayRule {
            exec_elapsed_time_ms: r.exec_elapsed_time_ms,
            processed_keys: r.processed_keys,
            request_unit: r.request_unit,
        }),
        action: rs.action,
        watch: rs.watch.map(|w| DiagRunawayWatch {
            tp: w.r#type,
            lasting_duration_ms: w.lasting_duration_ms,
        }),
        switch_group_name: rs.switch_group_name,
    });
    let background_settings = g.background_settings.map(|bg| DiagBackgroundSettings {
        job_types: bg.job_types,
        utilization_limit: bg.utilization_limit,
    });
    DiagResourceGroup {
        name: g.name,
        mode: g.mode,
        fill_rate,
        burst_limit,
        priority: g.priority,
        runaway_settings,
        background_settings,
    }
}

impl DiagStorage for TikvStore {
    // glue: DiagStorage -> client-rust DiagClient::get_all_stores
    fn get_all_stores(&self, exclude_tombstone: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let stores = diag
                .get_all_stores(exclude_tombstone)
                .await
                .map_err(map_client_err)?;
            Ok(stores.into_iter().map(convert_store).collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_cached_tikv_stores
    fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let stores = diag.get_cached_tikv_stores().await;
            Ok(stores.into_iter().map(convert_store).collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_store
    fn get_store(&self, store_id: u64) -> KvFuture<'_, DiagStoreMeta> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let store = diag.get_store(store_id).await.map_err(map_client_err)?;
            Ok(convert_store(store))
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_region_by_id
    fn get_region_by_id(&self, region_id: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let region = diag
                .get_region_by_id(region_id)
                .await
                .map_err(map_client_err)?;
            Ok(region.map(|r| DiagRegionInfo {
                id: r.region.id,
                start_key: r.region.start_key.clone(),
                end_key: r.region.end_key.clone(),
                leader_store_id: r.leader.as_ref().map(|p| p.store_id),
            }))
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_members
    fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let resp = diag.get_members().await.map_err(map_client_err)?;
            Ok(DiagPdMembers {
                members: resp.members.into_iter().map(convert_member).collect(),
                leader: resp.leader.map(convert_member),
            })
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::pd_http_urls
    fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move { Ok(diag.pd_http_urls().await) })
    }

    // glue: DiagStorage -> client-rust DiagClient::pd_http_get
    fn pd_http_get<'a>(
        &'a self,
        path: &'a str,
        headers: &'a [(&'a str, &'a str)],
        body: Option<&'a [u8]>,
        timeout: Duration,
    ) -> KvFuture<'a, DiagHttpResponse> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let (status, body) = diag
                .pd_http_get(path, headers, body, timeout)
                .await
                .map_err(map_client_err)?;
            Ok(DiagHttpResponse { status, body })
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::http_get_node
    fn http_get_node<'a>(
        &'a self,
        addr: &'a str,
        path: &'a str,
        headers: &'a [(&'a str, &'a str)],
        body: Option<&'a [u8]>,
        timeout: Duration,
    ) -> KvFuture<'a, DiagHttpResponse> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let (status, body) = diag
                .http_get_node(addr, path, headers, body, timeout)
                .await
                .map_err(map_client_err)?;
            Ok(DiagHttpResponse { status, body })
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::list_resource_groups
    fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let groups = diag.list_resource_groups().await.map_err(map_client_err)?;
            Ok(groups.into_iter().map(convert_resource_group).collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_lock_wait_info
    fn get_lock_wait_info<'a>(
        &'a self,
        store_addr: &'a str,
        timeout: Duration,
    ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let resp = diag
                .get_lock_wait_info(store_addr, timeout)
                .await
                .map_err(map_client_err)?;
            if !resp.error.is_empty() {
                return Err(errors::new(resp.error));
            }
            Ok(resp
                .entries
                .into_iter()
                .map(|e| DiagLockWaitEntry {
                    txn: e.txn,
                    wait_for_txn: e.wait_for_txn,
                    key_hash: e.key_hash,
                    key: e.key,
                    resource_group_tag: e.resource_group_tag,
                    wait_time: e.wait_time,
                })
                .collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_ti_flash_system_table
    fn get_ti_flash_system_table<'a>(
        &'a self,
        store_addr: &'a str,
        sql: &'a str,
        timeout: Duration,
    ) -> KvFuture<'a, Vec<u8>> {
        let diag = self.kv_store().client().diag_client();
        let sql = sql.to_owned();
        Box::pin(async move {
            let resp = diag
                .get_ti_flash_system_table(
                    store_addr,
                    kvrpcpb::TiFlashSystemTableRequest { sql },
                    timeout,
                )
                .await
                .map_err(map_client_err)?;
            Ok(resp.data)
        })
    }

    // glue: DiagStorage -> cached DiagClient::connect_grpc + DiagnosticsClient::server_info
    fn fetch_server_info<'a>(
        &'a self,
        addr: &'a str,
        info_tp: i32,
        timeout: Duration,
    ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
        let copr_store = std::sync::Arc::clone(self.copr_client_store());
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + timeout;
            let ch = connect_grpc_with_budget(addr, timeout, copr_store.connect_grpc_cached(addr))
                .await?;
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match server_info_on_channel(ch, addr, info_tp, remaining).await {
                Ok(items) => Ok(items),
                Err((code, err)) => {
                    if code != tonic::Code::DeadlineExceeded {
                        copr_store.evict_grpc_channel(addr).await;
                    }
                    Err(err)
                }
            }
        })
    }

    // glue: DiagStorage -> cached DiagClient::connect_grpc + DiagnosticsClient::search_log
    fn search_log<'a>(
        &'a self,
        addr: &'a str,
        req: DiagSearchLogRequest,
    ) -> KvFuture<'a, DiagLogStream> {
        let copr_store = std::sync::Arc::clone(self.copr_client_store());
        Box::pin(async move {
            let ch = match copr_store.connect_grpc_cached(addr).await {
                Ok(ch) => ch,
                Err(e) => return Err(map_grpc_connect_err(addr, *e).await),
            };
            match search_log_on_channel(ch, addr, req).await {
                Ok(stream) => Ok(stream),
                Err((code, err)) => {
                    if code != tonic::Code::DeadlineExceeded {
                        copr_store.evict_grpc_channel(addr).await;
                    }
                    Err(err)
                }
            }
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::resolving_locks (D12.15 P0, #1264)
    fn resolving_locks(&self) -> Vec<DiagResolvingLock> {
        self.kv_store()
            .client()
            .diag_client()
            .resolving_locks()
            .into_iter()
            .map(|l| DiagResolvingLock {
                txn_id: l.txn_id,
                lock_txn_id: l.lock_txn_id,
                key: l.key,
                primary: l.primary,
            })
            .collect()
    }

    // glue: DiagStorage -> client-rust DiagClient::check_region_in_scattering (D12.15 P0)
    fn check_region_in_scattering(&self, region_id: u64) -> KvFuture<'_, bool> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            diag.check_region_in_scattering(region_id)
                .await
                .map_err(map_client_err)
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::load_regions_in_key_range (D12.15 P0)
    fn load_regions_with_leader<'a>(
        &'a self,
        start_key: &'a [u8],
        end_key: &'a [u8],
        max_sleep_ms: u64,
    ) -> KvFuture<'a, Vec<DiagRegionWithLeader>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let regions = diag
                .load_regions_in_key_range(start_key, end_key, max_sleep_ms)
                .await
                .map_err(map_load_regions_err)?;
            Ok(regions
                .into_iter()
                .map(region_with_leader_to_diag)
                .collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::locate_key (D03.2 S2a)
    fn locate_region_by_key<'a>(&'a self, key: &'a [u8]) -> KvFuture<'a, DiagRegionWithLeader> {
        let diag = self.kv_store().client().diag_client();
        let key = key.to_vec();
        Box::pin(async move {
            let region = diag.locate_key(&key).await.map_err(map_client_err)?;
            Ok(region_with_leader_to_diag(region))
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_region_by_id with full leader/peers (D03.2 S2a)
    fn get_region_with_leader_by_id(
        &self,
        region_id: u64,
    ) -> KvFuture<'_, Option<DiagRegionWithLeader>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let region = diag
                .get_region_by_id(region_id)
                .await
                .map_err(map_client_err)?;
            Ok(region.map(region_with_leader_to_diag))
        })
    }
}

fn region_with_leader_to_diag(r: tikv_client::RegionWithLeader) -> DiagRegionWithLeader {
    let (conf_ver, version) = r
        .region
        .region_epoch
        .as_ref()
        .map_or((0, 0), |e| (e.conf_ver, e.version));
    let peers = r
        .region
        .peers
        .iter()
        .map(|p| DiagRegionPeer {
            id: p.id,
            store_id: p.store_id,
            role: p.role,
            is_witness: p.is_witness,
        })
        .collect();
    let leader = r.leader.map(|p| DiagRegionPeer {
        id: p.id,
        store_id: p.store_id,
        role: p.role,
        is_witness: p.is_witness,
    });
    DiagRegionWithLeader {
        id: r.region.id,
        start_key: r.region.start_key.clone(),
        end_key: r.region.end_key.clone(),
        conf_ver,
        version,
        peers,
        leader,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::{mysql, terror};
    use tikv_client::metrics::BackoffType;

    #[test]
    fn load_regions_pd_timeout_maps_to_mysql_1105_empty_msg() {
        let pd_timeout = tikv_client::Error::BackoffExhausted {
            kind: BackoffType::PdRpc,
            last: Box::new(tikv_client::Error::PdClientError(
                "deadline exceeded".to_owned(),
            )),
        };
        let err = map_load_regions_err(pd_timeout);
        let sql_err = terror::to_sql_error(&err);
        assert_eq!(sql_err.code, mysql::ErrUnknown);
        assert_eq!(sql_err.state, "HY000");
        assert_eq!(sql_err.message, b"");

        let other = map_load_regions_err(tikv_client::Error::PdClientError("pd down".to_owned()));
        let other_sql = terror::to_sql_error(&other);
        assert_eq!(other_sql.code, mysql::ErrUnknown);
        assert!(
            String::from_utf8_lossy(&other_sql.message).contains("pd down"),
            "unexpected message: {:?}",
            String::from_utf8_lossy(&other_sql.message)
        );
    }

    #[test]
    fn go_grpc_error_text_matches_go_codes_and_omits_metadata() {
        // Golden table matching `google.golang.org/grpc/codes/code_string.go:31-70`
        // and `google.golang.org/grpc/internal/status/status.go:201-203`.
        let cases = [
            (tonic::Code::Ok, "OK"),
            (tonic::Code::Cancelled, "Canceled"),
            (tonic::Code::Unknown, "Unknown"),
            (tonic::Code::InvalidArgument, "InvalidArgument"),
            (tonic::Code::DeadlineExceeded, "DeadlineExceeded"),
            (tonic::Code::NotFound, "NotFound"),
            (tonic::Code::AlreadyExists, "AlreadyExists"),
            (tonic::Code::PermissionDenied, "PermissionDenied"),
            (tonic::Code::ResourceExhausted, "ResourceExhausted"),
            (tonic::Code::FailedPrecondition, "FailedPrecondition"),
            (tonic::Code::Aborted, "Aborted"),
            (tonic::Code::OutOfRange, "OutOfRange"),
            (tonic::Code::Unimplemented, "Unimplemented"),
            (tonic::Code::Internal, "Internal"),
            (tonic::Code::Unavailable, "Unavailable"),
            (tonic::Code::DataLoss, "DataLoss"),
            (tonic::Code::Unauthenticated, "Unauthenticated"),
        ];
        for (code, go_name) in cases {
            let mut status = tonic::Status::new(code, "empty log file location configuration");
            status
                .metadata_mut()
                .insert("date", "Wed, 23 Dec 2026 00:00:00 GMT".parse().unwrap());
            status
                .metadata_mut()
                .insert("content-type", "application/grpc".parse().unwrap());
            let text = go_grpc_error_text(&status);
            assert_eq!(
                text,
                format!("rpc error: code = {go_name} desc = empty log file location configuration")
            );
            assert!(!text.contains("MetadataMap"), "{text}");
            assert!(!text.contains("2026"), "{text}");
        }
    }

    #[tokio::test]
    async fn diagnostics_grpc_errors_format_like_go_on_unary_and_stream_recv() {
        use std::convert::Infallible;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        use bytes::Bytes;
        use http_body_util::BodyExt;
        use hyper::body::{Body, Frame, Incoming};
        use hyper::header::CONTENT_TYPE;
        use hyper::service::service_fn;
        use hyper::{HeaderMap, Request, Response, StatusCode, header::HeaderValue};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use hyper_util::server::conn::auto;
        use prost::Message;
        use tokio::net::TcpListener;
        use tonic::transport::Endpoint;

        struct TestBody {
            chunks: Vec<Bytes>,
            trailers: Option<HeaderMap>,
        }
        impl Body for TestBody {
            type Data = Bytes;
            type Error = Infallible;
            fn poll_frame(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
                if !self.chunks.is_empty() {
                    let b = self.chunks.remove(0);
                    return Poll::Ready(Some(Ok(Frame::data(b))));
                }
                if let Some(t) = self.trailers.take() {
                    return Poll::Ready(Some(Ok(Frame::trailers(t))));
                }
                Poll::Ready(None)
            }
        }
        fn frame_msg(msg: &[u8]) -> Bytes {
            let mut buf = Vec::with_capacity(5 + msg.len());
            buf.push(0);
            buf.extend_from_slice(&(msg.len() as u32).to_be_bytes());
            buf.extend_from_slice(msg);
            Bytes::from(buf)
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let srv = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let io = TokioIo::new(stream);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        let path = req.uri().path().to_owned();
                        let raw = req.into_body().collect().await.unwrap().to_bytes();
                        if path.ends_with("/server_info") {
                            let mut resp = Response::new(TestBody {
                                chunks: Vec::new(),
                                trailers: None,
                            });
                            *resp.status_mut() = StatusCode::OK;
                            resp.headers_mut()
                                .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
                            resp.headers_mut().insert(
                                "date",
                                HeaderValue::from_static("Wed, 23 Dec 2026 00:00:00 GMT"),
                            );
                            resp.headers_mut()
                                .insert("grpc-status", HeaderValue::from_static("4"));
                            resp.headers_mut().insert(
                                "grpc-message",
                                HeaderValue::from_static("context%20deadline%20exceeded"),
                            );
                            return Ok::<_, Infallible>(resp);
                        }
                        // Decode SearchLogRequest: start_time == 1 => trailers-only unary error;
                        // start_time == 2 => 1 data frame then mid-stream Recv trailer error.
                        let pb = diagnosticspb::SearchLogRequest::decode(&raw[5..]).unwrap();
                        if pb.start_time == 1 {
                            let mut resp = Response::new(TestBody {
                                chunks: Vec::new(),
                                trailers: None,
                            });
                            *resp.status_mut() = StatusCode::OK;
                            resp.headers_mut()
                                .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
                            resp.headers_mut().insert(
                                "date",
                                HeaderValue::from_static("Wed, 23 Dec 2026 00:00:00 GMT"),
                            );
                            resp.headers_mut()
                                .insert("grpc-status", HeaderValue::from_static("2"));
                            resp.headers_mut().insert(
                                "grpc-message",
                                HeaderValue::from_static(
                                    "empty%20log%20file%20location%20configuration",
                                ),
                            );
                            return Ok::<_, Infallible>(resp);
                        }
                        let msg = diagnosticspb::SearchLogResponse {
                            messages: vec![diagnosticspb::LogMessage {
                                time: 1000,
                                level: 2,
                                message: "first line".to_owned(),
                            }],
                        }
                        .encode_to_vec();
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("1"));
                        trailers.insert(
                            "grpc-message",
                            HeaderValue::from_static("context%20canceled"),
                        );
                        let mut resp = Response::new(TestBody {
                            chunks: vec![frame_msg(&msg)],
                            trailers: Some(trailers),
                        });
                        *resp.status_mut() = StatusCode::OK;
                        resp.headers_mut()
                            .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
                        resp.headers_mut().insert(
                            "date",
                            HeaderValue::from_static("Wed, 23 Dec 2026 00:00:00 GMT"),
                        );
                        Ok::<_, Infallible>(resp)
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .http2_only()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let ch = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();

        // 1. server_info unary error -> Go format
        let (info_code, info_err) =
            server_info_on_channel(ch.clone(), &addr, 0, Duration::from_secs(5))
                .await
                .unwrap_err();
        assert_eq!(info_code, tonic::Code::DeadlineExceeded);
        assert_eq!(
            info_err.to_string(),
            "rpc error: code = DeadlineExceeded desc = context deadline exceeded"
        );

        // 2. search_log initial error -> Go format (exact CLUSTER_LOG repro from #1481)
        let (init_code, init_err) = search_log_on_channel(
            ch.clone(),
            &addr,
            DiagSearchLogRequest {
                start_time: 1,
                end_time: 2,
                levels: Vec::new(),
                patterns: Vec::new(),
                target: 0,
            },
        )
        .await
        .err()
        .unwrap();
        assert_eq!(init_code, tonic::Code::Unknown);
        assert_eq!(
            init_err.to_string(),
            "rpc error: code = Unknown desc = empty log file location configuration"
        );

        // 3. search_log mid-stream Recv error -> Go format (single-'l' Canceled, no metadata)
        let mut stream = search_log_on_channel(
            ch,
            &addr,
            DiagSearchLogRequest {
                start_time: 2,
                end_time: 3,
                levels: Vec::new(),
                patterns: Vec::new(),
                target: 0,
            },
        )
        .await
        .unwrap();
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].message, "first line");
        let recv_err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(
            recv_err.to_string(),
            "rpc error: code = Canceled desc = context canceled"
        );

        srv.abort();
    }

    #[tokio::test]
    async fn closed_port_connect_and_cached_channel_match_go_unavailable_dial_text() {
        use tokio::net::TcpListener;
        use tonic::transport::Endpoint;

        // Bind an ephemeral port and immediately drop the listener so connecting gets ECONNREFUSED.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = listener.local_addr().unwrap().to_string();
        drop(listener);

        let expected = format!(
            "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp {closed_addr}: connect: connection refused\""
        );

        // 1. Fresh connect path (`connect_grpc_cached` -> `map_grpc_connect_err`)
        let connect_err = Endpoint::from_shared(format!("http://{closed_addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap_err();
        let mapped_connect =
            map_grpc_connect_err(&closed_addr, tikv_client::Error::Grpc(connect_err)).await;
        assert_eq!(mapped_connect.to_string(), expected);

        // 2. Cached/lazy channel path for BOTH `fetch_server_info` (`server_info_on_channel`)
        //    and `search_log` (`search_log_on_channel`) against the closed port.
        let lazy_ch = Endpoint::from_shared(format!("http://{closed_addr}"))
            .unwrap()
            .connect_lazy();

        let (info_code, info_err) =
            server_info_on_channel(lazy_ch.clone(), &closed_addr, 0, Duration::from_secs(5))
                .await
                .unwrap_err();
        assert_eq!(info_code, tonic::Code::Unavailable);
        assert_eq!(info_err.to_string(), expected);

        let (log_code, log_err) = search_log_on_channel(
            lazy_ch,
            &closed_addr,
            DiagSearchLogRequest {
                start_time: 1,
                end_time: 2,
                levels: Vec::new(),
                patterns: Vec::new(),
                target: 0,
            },
        )
        .await
        .err()
        .unwrap();
        assert_eq!(log_code, tonic::Code::Unavailable);
        assert_eq!(log_err.to_string(), expected);

        // 3. Local timeout (`DeadlineExceeded` with tonic's "Timeout expired") -> Go text.
        let local_timeout = tonic::Status::deadline_exceeded("Timeout expired");
        assert_eq!(
            go_grpc_status_error_text(Some(&closed_addr), &local_timeout),
            "rpc error: code = DeadlineExceeded desc = context deadline exceeded"
        );

        // 4. Syscall mapping delegated to `tidb_base::gostd::net::dial_io_error_text`.
        assert_eq!(
            gonet::dial_io_error_text(&std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "timed out"
            )),
            "i/o timeout"
        );
        #[cfg(target_os = "linux")]
        {
            assert_eq!(
                gonet::dial_io_error_text(&std::io::Error::from_raw_os_error(113)),
                "connect: no route to host"
            );
            assert_eq!(
                gonet::dial_io_error_text(&std::io::Error::from_raw_os_error(101)),
                "connect: network is unreachable"
            );
        }
    }

    #[tokio::test]
    async fn deadline_exceeded_distinguishes_connect_timeout_from_rpc_timeout_and_dns_lookup() {
        use std::convert::Infallible;

        use http_body_util::Empty;
        use hyper::body::{Bytes, Incoming};
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use hyper_util::server::conn::auto;
        use tokio::net::TcpListener;
        use tonic::transport::Endpoint;

        // 1. Connect timeout before transport is ready (grpc-go picker_wrapper.go:129).
        let connect_timeout_err = connect_grpc_with_budget(
            "10.255.255.1:10080",
            Duration::from_millis(20),
            std::future::pending(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            connect_timeout_err.to_string(),
            "rpc error: code = DeadlineExceeded desc = context deadline exceeded while waiting for connections to become ready"
        );

        // 2. RPC timeout on an already-established ready connection -> plain Go text.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let srv = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let io = TokioIo::new(stream);
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| async move {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        let mut resp = Response::new(Empty::<Bytes>::new());
                        *resp.status_mut() = StatusCode::OK;
                        Ok::<_, Infallible>(resp)
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .http2_only()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let ch = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let (rpc_code, rpc_timeout_err) =
            server_info_on_channel(ch, &addr, 0, Duration::from_millis(50))
                .await
                .unwrap_err();
        srv.abort();
        assert_eq!(rpc_code, tonic::Code::DeadlineExceeded);
        assert_eq!(
            rpc_timeout_err.to_string(),
            "rpc error: code = DeadlineExceeded desc = context deadline exceeded"
        );

        // 3. DNS lookup failure -> `dial tcp: lookup <host>: no such host` (no port or `connect:`).
        let dns_linux = std::io::Error::other(
            "failed to lookup address information: Name or service not known",
        );
        assert_eq!(
            go_grpc_connect_error_text("nohost-1483.invalid:10080", &dns_linux),
            "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp: lookup nohost-1483.invalid: no such host\""
        );
        let dns_macos = std::io::Error::other(
            "failed to lookup address information: nodename nor servname provided, or not known",
        );
        assert_eq!(
            go_grpc_connect_error_text("http://nohost-1483.invalid:10080", &dns_macos),
            "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp: lookup nohost-1483.invalid: no such host\""
        );
    }

    #[test]
    fn diag_http_error_preserves_go_net_http_text_verbatim() {
        let dial = "Get \"http://127.0.0.1:10080/config\": dial tcp 127.0.0.1:10080: connect: connection refused";
        assert_eq!(
            map_client_err(tikv_client::Error::PdClientError(dial.to_owned())).to_string(),
            dial
        );

        let eof = "Get \"http://127.0.0.1:10080/config\": EOF";
        assert_eq!(
            map_client_err(tikv_client::Error::PdClientError(eof.to_owned())).to_string(),
            eof
        );

        assert_eq!(
            map_client_err(tikv_client::Error::PdClientError(
                "unexpected EOF".to_owned()
            ))
            .to_string(),
            "unexpected EOF"
        );

        let body_timeout =
            "context deadline exceeded (Client.Timeout or context cancellation while reading body)";
        assert_eq!(
            map_client_err(tikv_client::Error::PdClientError(body_timeout.to_owned())).to_string(),
            body_timeout
        );
    }

    #[tokio::test]
    async fn grpc_connect_error_resolves_hostname_to_ip() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let host_addr = format!("localhost:{port}");
        let expected_v4 = format!(
            "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp 127.0.0.1:{port}: connect: connection refused\""
        );
        let expected_v6 = format!(
            "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp [::1]:{port}: connect: connection refused\""
        );

        // 1. Fresh connect path resolves `localhost:<port>` -> `127.0.0.1:<port>` (or `[::1]:<port>`).
        let connect_err = tonic::transport::Endpoint::from_shared(format!("http://{host_addr}"))
            .unwrap()
            .connect()
            .await
            .expect_err("connect to closed localhost port must fail");
        let got = go_grpc_connect_error_text_resolved(&host_addr, &connect_err).await;
        assert!(
            got == expected_v4 || got == expected_v6,
            "expected resolved loopback IP in dial tcp error, got: {got}"
        );

        // 2. Lazy/cached channel status path resolves `localhost:<port>` as well.
        let lazy_ch = tonic::transport::Endpoint::from_shared(format!("http://{host_addr}"))
            .unwrap()
            .connect_lazy();
        let (_, lazy_err) = server_info_on_channel(lazy_ch, &host_addr, 0, Duration::from_secs(5))
            .await
            .unwrap_err();
        let got_lazy = lazy_err.to_string();
        assert!(
            got_lazy == expected_v4 || got_lazy == expected_v6,
            "expected resolved loopback IP on lazy channel dial error, got: {got_lazy}"
        );

        // 3. DNS lookup failure keeps hostname (does not resolve) and prints Go lookup text.
        let dns_err = std::io::Error::other(
            "failed to lookup address information: Name or service not known",
        );
        assert_eq!(
            go_grpc_connect_error_text_resolved("nohost-1483.invalid:10080", &dns_err).await,
            "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp: lookup nohost-1483.invalid: no such host\""
        );
    }
}
