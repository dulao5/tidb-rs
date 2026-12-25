//! Snapshot reads against TiKV for the read-only node.
//!
//! A thin wrapper over [`tikv_client`] (our fork with coprocessor support): PD TSO, point and
//! batch gets, range scans and coprocessor requests, all at a fixed snapshot timestamp and with
//! TiDB-like retry budgets. Errors are mapped into [`Error`].
//!
//! ```no_run
//! # async fn demo() -> poc_kv::Result<()> {
//! let client = poc_kv::KvClient::connect(vec!["127.0.0.1:2379".to_owned()]).await?;
//! let ts = client.current_ts().await?;
//! let mut snapshot = client.snapshot(ts);
//! let value = snapshot.get(b"some key".to_vec()).await?;
//! # let _ = value;
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]

mod error;

use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicU32;
use std::time::Duration;
use std::time::Instant;

use etcd_client::Client as EtcdClient;
pub use tidb_store::SafePointCache;
use tidb_store::driver::safepoint::{
    GC_SAFE_POINT_QUICK_REPEAT_INTERVAL, GC_SAFE_POINT_UPDATE_INTERVAL, GC_SAVED_SAFE_POINT,
};
use tikv_client::Backoff;
use tikv_client::BoundRange;
use tikv_client::RetryOptions;
use tikv_client::Timestamp;
use tikv_client::TimestampExt;
use tikv_client::TransactionClient;
use tikv_client::TransactionOptions;

pub use crate::error::Error;
pub use crate::error::Result;
pub use tidb_kv::kv::ReqTypeDAG as REQ_TYPE_DAG;
pub use tidb_kv::kv::Request as CopRequest;

/// The coprocessor store of D07.2 over this client (`tidb_store::copr`, ADR 0008).
type CoprStore = tidb_store::copr::store::Store<tidb_store::copr::client_rust::ClientRustStore>;

/// The read timestamp of [`KvClient::latest_snapshot`] (Go: `math.MaxUint64`).
pub const MAX_TS: u64 = u64::MAX;

/// A key-value pair returned by gets and scans.
pub type KvPair = (Vec<u8>, Vec<u8>);

/// A half-open key range `[start, end)`. An empty `end` means "to the end of the keyspace".
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyRange {
    pub start: Vec<u8>,
    pub end: Vec<u8>,
}

/// Per-snapshot / per-read execution options carried by [`KvSnapshot`].
///
/// Forwarding behavior onto `tikv_client`:
/// - `timeout`: forwarded to `TransactionOptions::read_timeout` (setting TiKV's
///   `Context.max_execution_duration_ms` and first-attempt RPC timeout on `get` / `batch_get`)
///   and `CopRequest::tikv_client_read_timeout`. Local `tokio::time::timeout` wraps ONLY
///   internal control-plane reads (`request_source_internal == true`, `#591`); user-session reads
///   let `client-rust` perform immediate follower failover after `timeout` expires instead of
///   aborting the query locally.
/// - `priority` and `request_source`: forwarded natively onto `TransactionOptions::{priority,
///   request_source}`, `CopRequest`, and `tidb_store::driver` (`TIDB_RS_POINT_GET=store-driver`).
/// - `replica_read` and `match_store_labels`: forwarded onto `TransactionOptions::replica_read`,
///   `tidb_store::driver`, and `CopRequest`; control-plane reads keep `ReplicaReadLeader`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadOptions {
    /// Request priority (`tidb_kv::kv::PriorityNormal` / `PriorityLow` / `PriorityHigh`).
    pub priority: isize,
    /// Internal/external request source metadata (`RequestSourceInternal`, `RequestSourceType`,
    /// `ExplicitRequestSourceType`).
    pub request_source: tidb_kv::context::RequestSource,
    /// Optional per-try read timeout (`TiKVClientReadTimeout`, non-zero).
    pub timeout: Option<Duration>,
    /// Replica read preference (`tidb_kv::option::ReplicaReadType`).
    pub replica_read: tidb_kv::option::ReplicaReadType,
    /// Required store labels for label-matched replica reads (`closest-replicas`, e.g. `zone`).
    pub match_store_labels: Vec<tidb_kv::copr::StoreLabel>,
}

impl ReadOptions {
    /// Builds high-priority internal control-plane read options matching Go's
    /// `kv.PriorityHigh` + `RequestSourceInternal = true` + `source_type` and optional per-try
    /// `timeout`.
    pub fn internal_control(source_type: &str, timeout: Option<Duration>) -> Self {
        Self {
            priority: tidb_kv::kv::PriorityHigh,
            request_source: tidb_kv::context::RequestSource {
                request_source_internal: true,
                request_source_type: source_type.to_owned(),
                explicit_request_source_type: String::new(),
            },
            timeout: timeout.filter(|d| !d.is_zero()),
            replica_read: tidb_kv::option::ReplicaReadLeader,
            match_store_labels: Vec::new(),
        }
    }

    /// Convenience constructor for internal control-plane metadata reads (`InternalTxnMeta`).
    pub fn internal_meta(timeout: Option<Duration>) -> Self {
        Self::internal_control(tidb_kv::option::InternalTxnMeta, timeout)
    }

    /// Applies one `tidb_kv::option::*` key/value pair recorded via `Snapshot::set_option`.
    pub fn apply_kv_option(&mut self, opt: isize, val: &tidb_kv::kv::OptionValue) {
        use tidb_kv::option as o;
        match opt {
            o::Priority => {
                if let Some(&pri) = val.downcast_ref::<isize>() {
                    self.priority = pri;
                }
            }
            o::RequestSourceInternal => {
                if let Some(&internal) = val.downcast_ref::<bool>() {
                    self.request_source.request_source_internal = internal;
                }
            }
            o::RequestSourceType => {
                if let Some(tp) = val.downcast_ref::<String>() {
                    self.request_source.request_source_type = tp.clone();
                } else if let Some(&tp) = val.downcast_ref::<&'static str>() {
                    self.request_source.request_source_type = tp.to_owned();
                }
            }
            o::ExplicitRequestSourceType => {
                if let Some(tp) = val.downcast_ref::<String>() {
                    self.request_source.explicit_request_source_type = tp.clone();
                } else if let Some(&tp) = val.downcast_ref::<&'static str>() {
                    self.request_source.explicit_request_source_type = tp.to_owned();
                }
            }
            o::TiKVClientReadTimeout => {
                if let Some(&ms) = val.downcast_ref::<u64>() {
                    self.timeout = (ms > 0).then(|| Duration::from_millis(ms));
                }
            }
            o::ReplicaRead => {
                if let Some(&rr) = val.downcast_ref::<tidb_kv::option::ReplicaReadType>() {
                    self.replica_read = rr;
                }
            }
            o::MatchStoreLabels => {
                if let Some(labels) = val.downcast_ref::<Vec<tidb_kv::copr::StoreLabel>>() {
                    self.match_store_labels = labels.clone();
                } else if let Some(labels) =
                    val.downcast_ref::<Vec<tikv_client::proto::metapb::StoreLabel>>()
                {
                    self.match_store_labels = labels
                        .iter()
                        .map(|l| tidb_kv::copr::StoreLabel {
                            key: l.key.clone(),
                            value: l.value.clone(),
                        })
                        .collect();
                }
            }
            _ => {}
        }
    }

    fn proto_match_labels(&self) -> Vec<tikv_client::proto::metapb::StoreLabel> {
        self.match_store_labels
            .iter()
            .map(|l| tikv_client::proto::metapb::StoreLabel {
                key: l.key.clone(),
                value: l.value.clone(),
            })
            .collect()
    }

    /// Maps `replica_read` and `match_store_labels` into `tikv_client::ReplicaRead`.
    ///
    /// Intentional go-gap (`specs/D07.1-store/client-go-parity.md` §3.1.4 item 2): on the PoC
    /// path (which has no response-size adjuster), `ReplicaReadClosestAdaptive` maps to
    /// `ReplicaRead::leader()` rather than Go's unlabeled `Mixed` (routing-only; identical results).
    pub fn client_replica_read(&self) -> tikv_client::ReplicaRead {
        use tidb_kv::option::{
            ReplicaReadClosest, ReplicaReadFollower, ReplicaReadMixed, ReplicaReadPreferLeader,
        };
        if self.replica_read == ReplicaReadFollower {
            tikv_client::ReplicaRead::follower().with_match_labels(self.proto_match_labels())
        } else if self.replica_read == ReplicaReadMixed || self.replica_read == ReplicaReadClosest {
            tikv_client::ReplicaRead::mixed().with_match_labels(self.proto_match_labels())
        } else if self.replica_read == ReplicaReadPreferLeader {
            tikv_client::ReplicaRead::prefer_leader().with_match_labels(self.proto_match_labels())
        } else {
            tikv_client::ReplicaRead::leader()
        }
    }

    /// Formats the wire `kvrpcpb::Context.request_source` string using client-go rules.
    /// Formats the canonical TiDB/TiKV `Context.request_source` string (e.g. `"internal_others"`
    /// for `InternalTxnMeta` / `InternalTxnPrivilege` / `InternalTxnSysVar`, or `"internal_ddl"`).
    pub fn effective_request_source(&self) -> String {
        tidb_store::copr::tikv::get_request_source(&self.request_source)
    }

    /// Maps `self.priority` to an optional `kvrpcpb::CommandPri` override for `TransactionOptions`
    /// (`None` for `PriorityNormal` so default data-plane reads and `u64::MAX` gets keep their
    /// built-in priorities).
    pub fn command_priority(&self) -> Option<tikv_client::proto::kvrpcpb::CommandPri> {
        match self.priority {
            tidb_kv::kv::PriorityHigh => Some(tikv_client::proto::kvrpcpb::CommandPri::High),
            tidb_kv::kv::PriorityLow => Some(tikv_client::proto::kvrpcpb::CommandPri::Low),
            _ => None,
        }
    }

    /// Returns the non-empty wire `Context.request_source` when `self.request_source` was set,
    /// or `None` for default data-plane snapshots.
    pub fn wire_request_source(&self) -> Option<String> {
        if self.request_source == Default::default() {
            None
        } else {
            Some(self.effective_request_source())
        }
    }

    /// Builds read-only `tikv_client::TransactionOptions` carrying `timeout`, `priority`,
    /// `request_source`, and `replica_read` so transactional snapshot `get`/`batch_get`/`scan`/
    /// `scanner` RPCs send them on the wire to TiKV.
    pub fn to_transaction_options(&self, retry: tikv_client::RetryOptions) -> TransactionOptions {
        TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(retry)
            .read_timeout(self.timeout.filter(|d| !d.is_zero()))
            .priority(self.command_priority())
            .request_source(self.wire_request_source())
            .replica_read(self.client_replica_read())
    }
}

fn apply_read_options_to_driver(
    snap: &tidb_store::driver::txn::snapshot::TikvSnapshot,
    opts: &ReadOptions,
) {
    use tidb_kv::kv::Snapshot as _;
    use tidb_kv::option as o;
    if opts.priority != tidb_kv::kv::PriorityNormal {
        snap.set_option(o::Priority, Box::new(opts.priority));
    }
    if opts.request_source.request_source_internal {
        snap.set_option(o::RequestSourceInternal, Box::new(true));
    }
    if !opts.request_source.request_source_type.is_empty() {
        snap.set_option(
            o::RequestSourceType,
            Box::new(opts.request_source.request_source_type.clone()),
        );
    }
    if !opts.request_source.explicit_request_source_type.is_empty() {
        snap.set_option(
            o::ExplicitRequestSourceType,
            Box::new(opts.request_source.explicit_request_source_type.clone()),
        );
    }
    if opts.replica_read != tidb_kv::option::ReplicaReadLeader
        && opts.replica_read != tidb_kv::option::ReplicaReadClosestAdaptive
    {
        snap.set_option(o::ReplicaRead, Box::new(opts.replica_read));
    }
    if !opts.match_store_labels.is_empty() {
        snap.set_option(o::MatchStoreLabels, Box::new(opts.proto_match_labels()));
    }
    if let Some(timeout) = opts.timeout.filter(|d| !d.is_zero()) {
        let ms = timeout.as_millis().clamp(1, u64::MAX as u128) as u64;
        snap.set_option(o::TiKVClientReadTimeout, Box::new(ms));
    }
}

fn apply_read_options_to_cop_request(req: &mut CopRequest, opts: &ReadOptions) {
    if req.priority == tidb_kv::kv::PriorityNormal && opts.priority != tidb_kv::kv::PriorityNormal {
        req.priority = opts.priority;
    }
    if req.request_source == Default::default() && opts.request_source != Default::default() {
        req.request_source = opts.request_source.clone();
    }
    if req.tikv_client_read_timeout == 0
        && let Some(timeout) = opts.timeout.filter(|d| !d.is_zero())
    {
        req.tikv_client_read_timeout = timeout.as_millis().clamp(1, u64::MAX as u128) as u64;
    }
    if req.replica_read == tidb_kv::option::ReplicaReadLeader
        && opts.replica_read != tidb_kv::option::ReplicaReadLeader
    {
        req.replica_read = opts.replica_read;
    }
    if req.match_store_labels.is_empty() && !opts.match_store_labels.is_empty() {
        req.match_store_labels = opts.match_store_labels.clone();
    }
}

async fn with_read_timeout<T, F>(timeout: Option<Duration>, fut: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    match timeout.filter(|d| !d.is_zero()) {
        Some(d) => tokio::time::timeout(d, fut).await.map_err(|_| {
            Error::Unavailable(Box::new(tikv_client::Error::StringError(format!(
                "KV read timed out after {}ms",
                d.as_millis()
            ))))
        })?,
        None => fut.await,
    }
}

impl KeyRange {
    pub fn new(start: Vec<u8>, end: Vec<u8>) -> KeyRange {
        KeyRange { start, end }
    }

    /// True if the range contains no key. An empty `end` is unbounded, so never empty.
    pub fn is_empty(&self) -> bool {
        !self.end.is_empty() && self.start >= self.end
    }
}

impl From<KeyRange> for BoundRange {
    fn from(r: KeyRange) -> BoundRange {
        if r.end.is_empty() {
            (r.start..).into()
        } else {
            (r.start..r.end).into()
        }
    }
}

/// client-go's base budget of a read's `Backoffer`, in ms of total sleep: `getMaxBackoff`,
/// `batchGetMaxBackoff`, `scannerNextMaxBackoff` (txnsnapshot) and TiDB's `CopNextMaxBackoff`.
pub const BASE_READ_BACKOFF_MS: u64 = 20_000;

/// TiDB's default `tidb_backoff_weight` (client-go `kv.DefBackOffWeight`, kv/variables.go:71).
/// `NewBackofferWithVars` multiplies every budget by it (config/retry/backoff.go:106-110), so
/// a read really gets 40 s. The variable is not wired to sessions yet (D05.2 §4): when it is,
/// the budget must follow the session's value.
pub const DEFAULT_BACKOFF_WEIGHT: u64 = 2;

/// Retry budgets of TiDB / client-go.
///
/// client-go gives each read one `Backoffer` with a budget of total sleep of
/// [`BASE_READ_BACKOFF_MS`] × `tidb_backoff_weight` (40 s by default), with one curve per kind
/// of error (`BoRegionMiss` 2..500 ms, `BoTiKVRPC` 100..2000 ms, `BoTxnLockFast` 10..3000 ms,
/// ...), and does not charge `ServerIsBusy` waits to it (up to 10 minutes).
/// `Backoff::time_budget` is that `Backoffer` (client-rust#12): given for both region errors and
/// lock waits, a read's region retries, its lock resolution and its lock waits all draw from
/// the same budget (`specs/D07.1-store/client-go-parity.md` P0-1).
pub fn tidb_retry_options() -> RetryOptions {
    let budget = Backoff::time_budget(BASE_READ_BACKOFF_MS * DEFAULT_BACKOFF_WEIGHT);
    RetryOptions::new(budget.clone(), budget)
}

/// A connection to a TiKV cluster through PD.
#[derive(Clone)]
pub struct KvClient {
    inner: TransactionClient,
    retry: RetryOptions,
    /// The ported store driver's `KVStore` when `TIDB_RS_POINT_GET=store-driver`: snapshots then
    /// do their point gets and batch gets through `tidb_store::driver`, the ported TiKV store driver, so
    /// that the fault scenarios (tools/ab/faults) compare it with this crate's own reads.
    driver: Option<std::sync::Arc<tidb_store::driver::tikv::KVStore>>,
    /// The coprocessor client's store (D07.2); its workers run on the ExecPool once
    /// [`with_exec_pool`](KvClient::with_exec_pool) is called.
    copr: std::sync::Arc<CoprStore>,
    /// The ExecPool of [`with_exec_pool`](KvClient::with_exec_pool), for the store driver
    /// of the new stack ([`KvClient::store_driver`]).
    pool: Option<tidb_runtime::pool::ExecPool>,
    /// Shared GC safe point cache refreshed from PD's etcd.
    safe_point: Arc<SafePointCache>,
    /// Stops the background safe point checker once all [`KvClient`] clones drop.
    _safe_point_checker: Option<Arc<SafePointCheckerGuard>>,
}

struct SafePointCheckerGuard {
    stop: tokio::sync::watch::Sender<bool>,
}

impl Drop for SafePointCheckerGuard {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(5);

async fn connect_etcd(
    pd_endpoints: &[String],
    tls: Option<&tidb_kv::kv::TlsConfig>,
) -> std::result::Result<EtcdClient, String> {
    let cfg = tidb_base::config::get_global_config();
    tidb_store::etcd::connect_etcd_with_config(
        pd_endpoints,
        &cfg,
        tls.cloned(),
        ETCD_OP_TIMEOUT,
        None,
    )
    .await
    .map_err(|e| e.to_string())
}

async fn load_safe_point_once(etcd: &mut EtcdClient) -> std::result::Result<u64, String> {
    let resp = tokio::time::timeout(ETCD_OP_TIMEOUT, etcd.get(GC_SAVED_SAFE_POINT, None))
        .await
        .map_err(|_| "etcd get saved_safe_point timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    let Some(kv) = resp.kvs().first() else {
        return Ok(0);
    };
    let s = std::str::from_utf8(kv.value())
        .map_err(|e| format!("invalid utf-8 in saved_safe_point: {e}"))?;
    if s.is_empty() {
        return Ok(0);
    }
    s.parse::<u64>()
        .map_err(|e| format!("invalid saved_safe_point {s:?}: {e}"))
}

async fn run_safe_point_checker(
    pd_endpoints: Vec<String>,
    tls: Option<tidb_kv::kv::TlsConfig>,
    mut etcd: Option<EtcdClient>,
    safe_point: Weak<SafePointCache>,
    mut stop: tokio::sync::watch::Receiver<bool>,
    mut delay: Duration,
) {
    loop {
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = stop.changed() => break,
        }
        if *stop.borrow() {
            break;
        }
        let Some(cache) = safe_point.upgrade() else {
            break;
        };
        let sp_cached_time = Instant::now();
        if etcd.is_none() {
            match connect_etcd(&pd_endpoints, tls.as_ref()).await {
                Ok(cli) => etcd = Some(cli),
                Err(err_str) => {
                    tidb_base::log_error!(
                        "fail to load safepoint from pd",
                        "error" => err_str.as_str(),
                    );
                    delay = GC_SAFE_POINT_QUICK_REPEAT_INTERVAL;
                    continue;
                }
            }
        }
        let res = match etcd.as_mut() {
            Some(cli) => load_safe_point_once(cli).await,
            None => unreachable!(),
        };
        match res {
            Ok(sp) => {
                cache.update(sp, sp_cached_time);
                delay = GC_SAFE_POINT_UPDATE_INTERVAL;
            }
            Err(err_str) => {
                tidb_base::log_error!(
                    "fail to load safepoint from pd",
                    "error" => err_str.as_str(),
                );
                etcd = None;
                delay = GC_SAFE_POINT_QUICK_REPEAT_INTERVAL;
            }
        }
    }
}

/// Reads `TIDB_RS_POINT_GET`: unset or empty means this crate's own reads, `store-driver`
/// means point gets through the ported store driver (see [`KvClient`]). Any other value is an
/// error, so a misspelled or old value (`d07.1`, renamed to `store-driver`) cannot silently
/// fall back to this crate's reads and make the fault comparison compare it with itself.
/// The server checks this at startup.
pub fn point_get_store_driver_from_env() -> std::result::Result<bool, String> {
    match std::env::var("TIDB_RS_POINT_GET") {
        Err(_) => Ok(false),
        Ok(v) if v.is_empty() => Ok(false),
        Ok(v) if v == "store-driver" => Ok(true),
        Ok(v) if v == "d07.1" => Err(
            "TIDB_RS_POINT_GET=d07.1 was renamed: use TIDB_RS_POINT_GET=store-driver".to_string(),
        ),
        Ok(v) => Err(format!(
            "TIDB_RS_POINT_GET must be empty or store-driver, got {v:?}"
        )),
    }
}

/// Whether point gets go through the store driver; an invalid value was rejected at startup.
fn driver_point_gets() -> bool {
    point_get_store_driver_from_env().unwrap_or(false)
}

/// The copr store over `inner`, its workers on `pool` (N3 ExecPool) when given.
fn copr_store(
    inner: &TransactionClient,
    pool: Option<tidb_runtime::pool::ExecPool>,
    safe_point: &Arc<SafePointCache>,
) -> Result<CoprStore> {
    copr_store_arc(std::sync::Arc::new(inner.clone()), pool, safe_point)
}

/// The copr store over an existing `Arc<TransactionClient>`, its workers on `pool` when given.
fn copr_store_arc(
    client: std::sync::Arc<TransactionClient>,
    pool: Option<tidb_runtime::pool::ExecPool>,
    safe_point: &Arc<SafePointCache>,
) -> Result<CoprStore> {
    let store = tidb_store::copr::client_rust::ClientRustStore::with_safe_point(
        client,
        Arc::clone(safe_point),
    )
    .map_err(Error::Copr)?;
    Ok(tidb_store::copr::store::new_store(
        std::sync::Arc::new(store),
        pool,
        rand_seed(),
    ))
}

/// Go `rand.Uint32()` for the replica-read seed of `copr.NewStore`.
fn rand_seed() -> u32 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos())
}

impl KvClient {
    /// Connect to the PD endpoints (`host:port`), with one connection per TiKV store.
    pub async fn connect(pd_endpoints: Vec<String>) -> Result<KvClient> {
        Self::connect_with(pd_endpoints, 1).await
    }

    /// Connect to the PD endpoints, opening `store_connections` gRPC connections to each TiKV
    /// store (client-go: `grpc-connection-count`, default 4). Requests are spread over them.
    /// Also starts the background GC safe-point checker against `pd_endpoints` (an empty list
    /// would leave the [`SafePointCache`] unrefreshed, though PD connection rejects empty
    /// endpoints first).
    pub async fn connect_with(
        pd_endpoints: Vec<String>,
        store_connections: usize,
    ) -> Result<KvClient> {
        Self::connect_with_control(pd_endpoints, store_connections, None).await
    }

    /// Connect to the PD endpoints with `store_connections` gRPC connections per TiKV store,
    /// using the global TiDB configuration (`[pd-client]`, `[tikv-client]` batch/keepalive,
    /// `[security]` cluster TLS) and routing `tikv-client`'s `StoreLiveness` health-check loops
    /// and the background GC safe-point etcd checker onto `ctrl_handle` when supplied
    /// (`#474 R-5`, `#542 Part 4`).
    pub async fn connect_with_control(
        pd_endpoints: Vec<String>,
        store_connections: usize,
        ctrl_handle: Option<tokio::runtime::Handle>,
    ) -> Result<KvClient> {
        let driver = tidb_store::driver::TiKVDriver::from_global_defaults_with_options([
            tidb_store::driver::with_tikv_connections(store_connections),
        ]);
        let config = driver.build_tikv_client_config();
        let tls = tidb_store::driver::security_to_tls_config(
            &tidb_base::config::get_global_config()
                .security
                .cluster_security(),
        )
        .map_err(|e| Error::Driver(Box::new(e)))?;
        Self::connect_with_config_and_control(pd_endpoints, config, tls, ctrl_handle).await
    }

    /// Connect to the PD endpoints with an explicit [`tikv_client::Config`] and optional cluster
    /// [`tidb_kv::kv::TlsConfig`], routing `StoreLiveness`, the TiKV store connections' tasks and
    /// the background GC safe-point etcd checker onto `ctrl_handle` when supplied.
    pub async fn connect_with_config_and_control(
        pd_endpoints: Vec<String>,
        config: tikv_client::Config,
        tls: Option<tidb_kv::kv::TlsConfig>,
        ctrl_handle: Option<tokio::runtime::Handle>,
    ) -> Result<KvClient> {
        let mut inner = TransactionClient::new_with_config(pd_endpoints.clone(), config)
            .await
            .map_err(Error::from)?;
        // Install the control-plane liveness runtime handle immediately after client construction,
        // strictly before any store health checks or region requests can initialize StoreLiveness.
        // Store connections are opened on `ctrl_handle` too: a connection's tasks (tonic HTTP/2
        // driver, `BatchConn` send/receive loops) otherwise run on the runtime of the first
        // request to the store, which for the server's control-plane client is the ExecPool
        // (its `main` task reads `mysql.tidb` there), and control-plane reads such as the stats
        // sync-load workers' would stall whenever every ExecPool thread is blocked.
        if let Some(ref handle) = ctrl_handle {
            inner = inner
                .with_liveness_runtime(handle.clone())
                .with_connection_runtime(handle.clone());
        }
        let safe_point = Arc::new(SafePointCache::new());
        let checker_guard = if !pd_endpoints.is_empty() {
            let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
            let sp_for_init = Arc::clone(&safe_point);
            let endpoints_for_init = pd_endpoints.clone();
            let tls_for_init = tls.clone();
            let init_and_spawn = async move {
                let mut etcd = None;
                let mut initial_ok = false;
                match connect_etcd(&endpoints_for_init, tls_for_init.as_ref()).await {
                    Ok(mut cli) => {
                        match load_safe_point_once(&mut cli).await {
                            Ok(sp) => {
                                sp_for_init.update(sp, Instant::now());
                                initial_ok = true;
                            }
                            Err(err_str) => {
                                tidb_base::log_warn!(
                                    "initial GC safe point load failed; retrying in background",
                                    "error" => err_str.as_str(),
                                );
                            }
                        }
                        etcd = Some(cli);
                    }
                    Err(err_str) => {
                        tidb_base::log_warn!(
                            "connecting to PD etcd for safe point failed; retrying in background",
                            "error" => err_str.as_str(),
                        );
                    }
                }
                let delay = if initial_ok {
                    GC_SAFE_POINT_UPDATE_INTERVAL
                } else {
                    GC_SAFE_POINT_QUICK_REPEAT_INTERVAL
                };
                (etcd, delay)
            };
            if let Some(ref handle) = ctrl_handle {
                // Connect etcd on `ctrl_handle` so tonic's HTTP/2 driver and socket reactor live
                // on `ControlRuntime`, never on `ExecPool`.
                let (etcd, delay) = handle
                    .spawn(init_and_spawn)
                    .await
                    .map_err(|e| Error::from(tikv_client::Error::JoinError(e)))?;
                handle.spawn(run_safe_point_checker(
                    pd_endpoints,
                    tls,
                    etcd,
                    Arc::downgrade(&safe_point),
                    stop_rx,
                    delay,
                ));
            } else {
                let (etcd, delay) = init_and_spawn.await;
                tokio::spawn(run_safe_point_checker(
                    pd_endpoints,
                    tls,
                    etcd,
                    Arc::downgrade(&safe_point),
                    stop_rx,
                    delay,
                ));
            }
            Some(Arc::new(SafePointCheckerGuard { stop: stop_tx }))
        } else {
            None
        };
        let client_arc = Arc::new(inner.clone());
        tidb_store::driver::register_store_limit_client(&client_arc);
        let driver = driver_point_gets().then(|| {
            tidb_store::driver::tikv::KVStore::new_with_safe_point(
                Arc::clone(&client_arc),
                Arc::clone(&safe_point),
            )
        });
        let copr = std::sync::Arc::new(copr_store_arc(client_arc, None, &safe_point)?);
        Ok(KvClient {
            inner,
            retry: tidb_retry_options(),
            driver,
            copr,
            pool: None,
            safe_point,
            _safe_point_checker: checker_guard,
        })
    }

    /// Connect a lightweight control-plane [`KvClient`] (`grpc_connection_count = 1` per TiKV
    /// store) directly on `ctrl_handle`, so PD TSO (`TimestampOracle::run_tso`), TiKV
    /// `BatchConn::send_loop`, tonic HTTP/2 I/O, `StoreLiveness`, and the GC safe-point checker
    /// all live on `ControlRuntime` rather than `ExecPool` (`#474 R-5`, `#542 Part 4`).
    pub async fn connect_on_control(
        pd_endpoints: Vec<String>,
        ctrl_handle: tokio::runtime::Handle,
    ) -> Result<KvClient> {
        let handle = ctrl_handle.clone();
        ctrl_handle
            .spawn(async move { Self::connect_with_control(pd_endpoints, 1, Some(handle)).await })
            .await
            .map_err(|e| Error::from(tikv_client::Error::JoinError(e)))?
    }

    /// Like [`KvClient::connect_on_control`], using an explicit [`tikv_client::Config`] and
    /// optional cluster [`tidb_kv::kv::TlsConfig`] (built via `TiKVDriver::build_tikv_client_config`).
    pub async fn connect_on_control_with_config(
        pd_endpoints: Vec<String>,
        ctrl_handle: tokio::runtime::Handle,
        config: tikv_client::Config,
        tls: Option<tidb_kv::kv::TlsConfig>,
    ) -> Result<KvClient> {
        let handle = ctrl_handle.clone();
        ctrl_handle
            .spawn(async move {
                Self::connect_with_config_and_control(pd_endpoints, config, tls, Some(handle)).await
            })
            .await
            .map_err(|e| Error::from(tikv_client::Error::JoinError(e)))?
    }

    /// Stop any running background `StoreLiveness` health-check loops on this client.
    pub fn shutdown_liveness(&self) {
        self.inner.shutdown_liveness();
    }

    /// Run the coprocessor client's workers on `pool` (M-GO) instead of the current runtime.
    pub fn with_exec_pool(mut self, pool: tidb_runtime::pool::ExecPool) -> Result<KvClient> {
        self.copr = std::sync::Arc::new(copr_store(
            &self.inner,
            Some(pool.clone()),
            &self.safe_point,
        )?);
        self.pool = Some(pool);
        Ok(self)
    }

    /// Builds a [`KvClient`] sharing the underlying `TransactionClient` and [`SafePointCache`]
    /// of a driver-opened [`tidb_store::driver::TikvStore`] (`store::new`), running its
    /// coprocessor workers on `pool` with zero extra PD/TiKV connections (`Rule 11`).
    pub fn from_driver_store(
        store: &tidb_store::driver::TikvStore,
        pool: tidb_runtime::pool::ExecPool,
    ) -> Result<KvClient> {
        let inner = store.client().as_ref().clone();
        let safe_point = Arc::clone(store.safe_point_cache());
        let driver = driver_point_gets().then(|| Arc::clone(store.kv_store()));
        let copr = Arc::new(copr_store(&inner, Some(pool.clone()), &safe_point)?);
        Ok(KvClient {
            inner,
            retry: tidb_retry_options(),
            driver,
            copr,
            pool: Some(pool),
            safe_point,
            _safe_point_checker: None,
        })
    }

    /// Builds a lightweight [`KvClient`] view over a control-plane [`tidb_store::driver::TikvStore`]
    /// with zero extra PD/TiKV connections and no `ExecPool` binding (used solely for the legacy
    /// startup `mysql.tidb` read until the prototype session is retired).
    pub fn from_control_store(store: &tidb_store::driver::TikvStore) -> Result<KvClient> {
        let inner = store.client().as_ref().clone();
        let safe_point = Arc::clone(store.safe_point_cache());
        let driver = driver_point_gets().then(|| Arc::clone(store.kv_store()));
        let copr = Arc::new(copr_store(&inner, None, &safe_point)?);
        Ok(KvClient {
            inner,
            retry: tidb_retry_options(),
            driver,
            copr,
            pool: None,
            safe_point,
            _safe_point_checker: None,
        })
    }

    /// The ExecPool of [`with_exec_pool`](KvClient::with_exec_pool), if any: the new stack's
    /// sessions start their executors' tasks on it (N3 ExecPool).
    pub fn exec_pool(&self) -> Option<tidb_runtime::pool::ExecPool> {
        self.pool.clone()
    }

    /// The shared GC safe point cache refreshed from PD's etcd (for inspection or tests).
    pub fn safe_point_cache(&self) -> &Arc<SafePointCache> {
        &self.safe_point
    }

    /// The ported store driver (`tidb_store::driver::TikvStore`, D07.1) over this client's
    /// TiKV connections, for the new stack's sessions (VS1 plan §4.1); its coprocessor
    /// workers run on the same ExecPool.
    pub fn store_driver(&self) -> Result<tidb_store::driver::TikvStore> {
        tidb_store::driver::TikvStore::new_with_safe_point(
            std::sync::Arc::new(self.inner.clone()),
            self.pool.clone(),
            Arc::clone(&self.safe_point),
        )
        .map_err(Error::Copr)
    }

    /// Override the retry budgets used by snapshots created from now on (mainly for tests).
    pub fn with_retry_options(mut self, retry: RetryOptions) -> KvClient {
        self.retry = retry;
        self
    }

    /// A fresh timestamp from PD's TSO (TiDB's `start_ts`), as the 64-bit TSO version.
    /// Awaited at once, like Go's `GetTS` (`GetTSAsync().Wait()`).
    pub async fn current_ts(&self) -> Result<u64> {
        let start = Instant::now();
        let ts = self.fetch_ts().await;
        tikv_client::metrics::tso_wait(Duration::ZERO, start.elapsed());
        ts
    }

    /// Request a timestamp now and wait for it later (Go `GetTSAsync` / `Wait`, TiDB's
    /// `txnFuture`). Must be called inside a tokio runtime.
    pub fn ts_future(&self) -> TsFuture {
        let kv = self.clone();
        TsFuture {
            handle: tokio::spawn(async move { kv.fetch_ts().await }),
            requested: Instant::now(),
        }
    }

    async fn fetch_ts(&self) -> Result<u64> {
        Ok(self
            .inner
            .current_timestamp()
            .await
            .map_err(Error::from)?
            .version())
    }

    /// A snapshot that reads the latest committed version of each key without a TSO
    /// (TiDB's MaxTS autocommit point get). Only point gets are meant to use it: they are sent
    /// at high priority and handle locks like client-go does for `math.MaxUint64` reads (see
    /// `docs/adr/0005-schema-sync.md`). Every get observes some committed state at or after
    /// the moment it is sent; different gets of one such snapshot are not one snapshot.
    pub fn latest_snapshot(&self) -> KvSnapshot {
        self.snapshot(MAX_TS)
    }

    /// A `MAX_TS` snapshot configured with explicit [`ReadOptions`].
    pub fn latest_snapshot_with_options(&self, read_options: ReadOptions) -> KvSnapshot {
        self.snapshot_with_options(MAX_TS, read_options)
    }

    /// A read-only snapshot at `ts` (a TSO version) with default data-plane options.
    pub fn snapshot(&self, ts: u64) -> KvSnapshot {
        self.snapshot_with_options(ts, ReadOptions::default())
    }

    /// A read-only snapshot at `ts` configured with explicit [`ReadOptions`] (control-plane
    /// priority, internal request source, replica-read preference, and per-try read timeout).
    pub fn snapshot_with_options(&self, ts: u64, mut read_options: ReadOptions) -> KvSnapshot {
        read_options.timeout = read_options.timeout.filter(|d| !d.is_zero());
        let options = read_options.to_transaction_options(self.retry.clone());
        let driver = self.driver.as_ref().map(|kv| {
            let snap = tidb_store::driver::txn::snapshot::new_snapshot(kv.get_snapshot(ts));
            apply_read_options_to_driver(&snap, &read_options);
            snap
        });
        KvSnapshot {
            inner: self.inner.snapshot(Timestamp::from_version(ts), options),
            ts,
            driver,
            copr: self.copr.clone(),
            safe_point: Arc::clone(&self.safe_point),
            read_options,
        }
    }
}

/// A timestamp requested from PD ahead of the point where it is needed.
pub struct TsFuture {
    handle: tokio::task::JoinHandle<Result<u64>>,
    requested: Instant,
}

impl TsFuture {
    /// Wait for the timestamp, recording PD client's `tso_async_wait` (request to wait) and
    /// `wait` (the wait itself) like pd/client's `tso.Request.Wait`.
    pub async fn wait(self) -> Result<u64> {
        let waiting = Instant::now();
        let ts = match self.handle.await {
            Ok(ts) => ts,
            Err(e) => Err(Error::from(tikv_client::Error::JoinError(e))),
        };
        tikv_client::metrics::tso_wait(
            waiting.saturating_duration_since(self.requested),
            waiting.elapsed(),
        );
        ts
    }
}

/// Register tikv-client's client-go / PD client metrics (`tidb_tikvclient_*`,
/// `pd_client_*`) so they are exported from the start.
pub fn register_client_metrics() {
    tidb_store::driver::register_client_metrics();
}

/// Reads at one snapshot timestamp. Locks met on the read path are resolved (or waited for)
/// by tikv-client, using the client's retry options.
pub struct KvSnapshot {
    inner: tikv_client::Snapshot,
    ts: u64,
    /// The ported store driver's snapshot at the same timestamp (`TIDB_RS_POINT_GET=store-driver`).
    driver: Option<tidb_store::driver::txn::snapshot::TikvSnapshot>,
    copr: std::sync::Arc<CoprStore>,
    safe_point: Arc<SafePointCache>,
    read_options: ReadOptions,
}

/// Batch size of [`KvSnapshot::scan_all`].
const SCAN_BATCH: u32 = 256;

impl KvSnapshot {
    /// The snapshot timestamp.
    pub fn ts(&self) -> u64 {
        self.ts
    }

    fn check_visibility(&self) -> Result<()> {
        self.safe_point
            .check_visibility(self.ts)
            .map_err(|e| Error::SafePoint(Box::new(e)))
    }

    fn check_supported(&self) -> Result<()> {
        if self.read_options.replica_read == tidb_kv::option::ReplicaReadLearner {
            return Err(Error::Driver(Box::new(
                tidb_base::dbterror::plannererrors::ErrNotSupportedYet.gen_with_stack_by_args(
                    vec![tidb_base::gofmt::Arg::from(
                        "tidb_replica_read='learner' ('learner' is not supported)",
                    )],
                ),
            )));
        }
        Ok(())
    }

    fn local_timeout(&self) -> Option<Duration> {
        self.read_options
            .request_source
            .request_source_internal
            .then_some(self.read_options.timeout)
            .flatten()
    }

    pub async fn get(&mut self, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.check_supported()?;
        let timeout = self.local_timeout();
        if let Some(snap) = &self.driver {
            use tidb_kv::kv::Getter;
            let ctx = tidb_kv::Context::background();
            return with_read_timeout(timeout, async {
                match snap.get(&ctx, &tidb_kv::Key(key), &[]).await {
                    Ok(entry) => Ok(Some(entry.value)),
                    Err(e) if tidb_kv::error::is_err_not_found(&e) => Ok(None),
                    Err(e) => Err(Error::Driver(Box::new(e))),
                }
            })
            .await;
        }
        let val = with_read_timeout(timeout, async {
            self.inner.get(key).await.map_err(Error::from)
        })
        .await?;
        self.check_visibility()?;
        Ok(val)
    }

    /// Values of the keys that exist, in no particular order.
    pub async fn batch_get(&mut self, keys: Vec<Vec<u8>>) -> Result<Vec<KvPair>> {
        self.check_supported()?;
        let timeout = self.local_timeout();
        if let Some(snap) = &self.driver {
            use tidb_kv::kv::BatchGetter;
            let ctx = tidb_kv::Context::background();
            let keys: Vec<tidb_kv::Key> = keys.into_iter().map(tidb_kv::Key).collect();
            let values = with_read_timeout(timeout, async {
                snap.batch_get(&ctx, &keys, &[])
                    .await
                    .map_err(|e| Error::Driver(Box::new(e)))
            })
            .await?;
            return Ok(values.into_iter().map(|(k, v)| (k, v.value)).collect());
        }
        let pairs = with_read_timeout(timeout, async {
            self.inner.batch_get(keys).await.map_err(Error::from)
        })
        .await?;
        self.check_visibility()?;
        Ok(pairs.map(|p| (p.0.into(), p.1)).collect())
    }

    /// At most `limit` pairs of `range`, in ascending key order.
    pub async fn scan(&mut self, range: KeyRange, limit: u32) -> Result<Vec<KvPair>> {
        self.check_supported()?;
        let timeout = self.local_timeout();
        let pairs = with_read_timeout(timeout, async {
            self.inner
                .scan(BoundRange::from(range), limit)
                .await
                .map_err(Error::from)
        })
        .await?;
        self.check_visibility()?;
        Ok(pairs.map(|p| (p.0.into(), p.1)).collect())
    }

    /// Every pair of `range`, in ascending key order. Meant for small ranges such as meta
    /// hashes; it buffers the whole result.
    pub async fn scan_all(&mut self, range: KeyRange) -> Result<Vec<KvPair>> {
        let mut out: Vec<KvPair> = Vec::new();
        let mut start = range.start;
        loop {
            let batch = self
                .scan(KeyRange::new(start, range.end.clone()), SCAN_BATCH)
                .await?;
            let n = batch.len();
            out.extend(batch);
            if n < SCAN_BATCH as usize {
                return Ok(out);
            }
            // Continue right after the last key.
            let mut next = out.last().map(|p| p.0.clone()).unwrap_or_default();
            next.push(0);
            start = next;
        }
    }

    /// Send a coprocessor request at this snapshot through the coprocessor client of D07.2
    /// (`copr.CopClient.Send`, then `Next` until the end) and return every response's data,
    /// in the iterator's order. `req.start_ts` is the snapshot's timestamp.
    pub async fn coprocessor(
        &mut self,
        req: CopRequest,
        killed: Option<Arc<AtomicU32>>,
    ) -> Result<Vec<Vec<u8>>> {
        self.coprocessor_with_cancel(req, killed, None).await
    }

    /// Variant of [`Self::coprocessor`] also forwarding [`tidb_runtime::cancel::KillCancel`] so
    /// in-flight region RPCs/backoffs cancel cooperatively alongside `killed`.
    pub async fn coprocessor_with_cancel(
        &mut self,
        mut req: CopRequest,
        killed: Option<Arc<AtomicU32>>,
        kill_cancel: Option<tidb_runtime::cancel::KillCancel>,
    ) -> Result<Vec<Vec<u8>>> {
        req.start_ts = self.ts;
        apply_read_options_to_cop_request(&mut req, &self.read_options);
        let client = self.copr.get_client();
        // `tikv.Variables`: TiDB's default backoff weight (client-go parity P0-1).
        let vars: tidb_kv::kv::OptionValue = Box::new(tidb_store::copr::tikv::Variables {
            backoff_weight: DEFAULT_BACKOFF_WEIGHT as i64,
            killed,
            kill_cancel,
            exec_details: None,
            ru_details: None,
        });
        let option = tidb_kv::kv::ClientSendOption::default();
        let mut resp = client.send(&req, Some(&vars), &option);
        let ctx = tidb_kv::Context::background();
        let timeout = self.local_timeout();
        let mut out = Vec::new();
        loop {
            let next_res = match with_read_timeout(timeout, async {
                resp.next(&ctx).await.map_err(Error::Copr)
            })
            .await
            {
                Ok(v) => v,
                Err(e) => {
                    let _ = resp.close();
                    return Err(e);
                }
            };
            match next_res {
                Some(r) => out.push(r.get_data().to_vec()),
                None => break,
            }
        }
        let _ = resp.close();
        Ok(out)
    }
}

/// Read-write transactions (D05.2 PR C: the SET GLOBAL writer of tidb-systable, spec §6.2;
/// tidb-rs is otherwise read-only). The tikv-client transaction is returned as is: the
/// writer classifies its commit errors with [`is_write_conflict`].
impl KvClient {
    /// An optimistic transaction with a start ts from the TSO.
    /// A statement that finds nothing to write drops it without commit (a read-only
    /// optimistic transaction holds no locks), so the drop check is off.
    #[allow(clippy::result_large_err)] // tikv_client::Error, the client's own Result
    pub async fn begin_optimistic(&self) -> tikv_client::Result<tikv_client::Transaction> {
        let options = TransactionOptions::new_optimistic()
            .retry_options(self.retry.clone())
            .drop_check(tikv_client::CheckLevel::None);
        self.inner.begin_with_options(options).await
    }
}

/// Whether a commit failed on a write conflict, which Go's autocommit retry handles by
/// re-running the statement in a new transaction (`kv.ErrWriteConflict`). A key that already
/// exists (an inserted key another transaction committed first) is not retryable in Go
/// either: the client gets the duplicate-entry error.
pub fn is_write_conflict(e: &tikv_client::Error) -> bool {
    use tikv_client::Error as E;
    match e {
        E::KeyError(k) => k.conflict.is_some(),
        E::MultipleKeyErrors(v) => v.iter().any(is_write_conflict),
        E::PessimisticLockError { inner, .. } => is_write_conflict(inner),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_range_emptiness() {
        assert!(!KeyRange::new(b"a".to_vec(), vec![]).is_empty());
        assert!(!KeyRange::new(b"a".to_vec(), b"b".to_vec()).is_empty());
        assert!(KeyRange::new(b"b".to_vec(), b"b".to_vec()).is_empty());
        assert!(KeyRange::new(b"c".to_vec(), b"b".to_vec()).is_empty());
    }

    /// Both budgets are client-go's 40 s of sleep (20 s × `tidb_backoff_weight` 2), not
    /// tikv-client's ~1.5 s default.
    #[test]
    fn lock_backoff_budget_is_tidb_like() {
        assert!(tidb_retry_options().region_backoff.is_time_budget());
        assert!(tidb_retry_options().lock_backoff.is_time_budget());
        let mut lock = tidb_retry_options().lock_backoff;
        let mut total = std::time::Duration::ZERO;
        while let Some(d) = lock.next_delay_duration() {
            total += d;
        }
        assert!((38..=42).contains(&total.as_secs()), "{total:?}");

        let mut region = tidb_retry_options().region_backoff;
        let mut total = std::time::Duration::ZERO;
        while let Some(d) = region.next_delay_duration() {
            total += d;
        }
        assert!((38..=42).contains(&total.as_secs()), "{total:?}");
    }

    #[test]
    fn read_options_default_leaves_dataplane_untouched() {
        let def = ReadOptions::default();
        assert_eq!(def.priority, tidb_kv::kv::PriorityNormal);
        assert!(!def.request_source.request_source_internal);
        assert!(def.request_source.request_source_type.is_empty());
        assert!(def.timeout.is_none());
        assert_eq!(def.effective_request_source(), "unknown");
    }

    #[test]
    fn read_options_apply_kv_option_and_request_source_formatting() {
        use tidb_kv::option as o;
        let mut opts = ReadOptions::default();
        opts.apply_kv_option(o::Priority, &(Box::new(tidb_kv::kv::PriorityHigh) as _));
        opts.apply_kv_option(o::RequestSourceInternal, &(Box::new(true) as _));
        opts.apply_kv_option(
            o::RequestSourceType,
            &(Box::new(tidb_kv::option::InternalTxnMeta.to_owned()) as _),
        );
        opts.apply_kv_option(
            o::ExplicitRequestSourceType,
            &(Box::new("mdl_probe".to_owned()) as _),
        );
        opts.apply_kv_option(o::TiKVClientReadTimeout, &(Box::new(1000u64) as _));
        opts.apply_kv_option(
            o::ReplicaRead,
            &(Box::new(tidb_kv::option::ReplicaReadFollower) as _),
        );

        assert_eq!(opts.priority, tidb_kv::kv::PriorityHigh);
        assert!(opts.request_source.request_source_internal);
        assert_eq!(opts.request_source.request_source_type, "others");
        assert_eq!(
            opts.request_source.explicit_request_source_type,
            "mdl_probe"
        );
        assert_eq!(opts.effective_request_source(), "internal_others_mdl_probe");
        assert_eq!(opts.timeout, Some(Duration::from_millis(1000)));
        assert_eq!(opts.replica_read, tidb_kv::option::ReplicaReadFollower);

        // Zero timeout clears previous timeout.
        opts.apply_kv_option(o::TiKVClientReadTimeout, &(Box::new(0u64) as _));
        assert_eq!(opts.timeout, None);
    }

    #[test]
    fn read_options_forward_to_cop_request() {
        let opts = ReadOptions::internal_control(
            tidb_kv::option::InternalTxnMeta,
            Some(Duration::from_millis(1000)),
        );
        let mut req = CopRequest::default();
        apply_read_options_to_cop_request(&mut req, &opts);
        assert_eq!(req.priority, tidb_kv::kv::PriorityHigh);
        assert!(req.request_source.request_source_internal);
        assert_eq!(req.request_source.request_source_type, "others");
        assert_eq!(req.tikv_client_read_timeout, 1000);

        // Caller's explicit request overrides stay untouched.
        let mut explicit = CopRequest {
            priority: tidb_kv::kv::PriorityLow,
            tikv_client_read_timeout: 5000,
            ..Default::default()
        };
        explicit.request_source.request_source_type = "user_tag".to_owned();
        apply_read_options_to_cop_request(&mut explicit, &opts);
        assert_eq!(explicit.priority, tidb_kv::kv::PriorityLow);
        assert_eq!(explicit.request_source.request_source_type, "user_tag");
        assert_eq!(explicit.tikv_client_read_timeout, 5000);
    }

    #[tokio::test]
    async fn read_timeout_wrapper_aborts_stalled_future_promptly() {
        let start = Instant::now();
        let err = with_read_timeout(Some(Duration::from_millis(20)), async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok::<_, Error>(42)
        })
        .await
        .unwrap_err();
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(
            matches!(err, Error::Unavailable(_)),
            "expected Unavailable timeout error, got {err:?}"
        );
        assert!(err.to_string().contains("timed out after 20ms"), "{err}");

        let ok = with_read_timeout(None, async { Ok::<_, Error>(99) })
            .await
            .unwrap();
        assert_eq!(ok, 99);
    }

    #[test]
    fn read_options_to_transaction_options_forwards_priority_and_request_source() {
        let retry = tidb_retry_options();
        let meta = ReadOptions::internal_meta(Some(Duration::from_secs(1)));
        assert_eq!(
            meta.command_priority(),
            Some(tikv_client::proto::kvrpcpb::CommandPri::High)
        );
        assert_eq!(
            meta.wire_request_source().as_deref(),
            Some("internal_others")
        );
        assert_eq!(
            meta.to_transaction_options(retry.clone()),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(retry.clone())
                .read_timeout(Some(Duration::from_secs(1)))
                .priority(Some(tikv_client::proto::kvrpcpb::CommandPri::High))
                .request_source(Some("internal_others".to_owned()))
        );

        let priv_opts = ReadOptions::internal_control(
            tidb_kv::option::InternalTxnPrivilege,
            Some(Duration::from_secs(5)),
        );
        assert_eq!(
            priv_opts.wire_request_source().as_deref(),
            Some("internal_others")
        );

        let ddl_opts = ReadOptions::internal_control(
            tidb_kv::option::InternalTxnDDL,
            Some(Duration::from_secs(2)),
        );
        assert_eq!(
            ddl_opts.wire_request_source().as_deref(),
            Some("internal_ddl")
        );

        let plain = ReadOptions::default();
        assert_eq!(plain.command_priority(), None);
        assert_eq!(plain.wire_request_source(), None);
        assert_eq!(
            plain.to_transaction_options(retry.clone()),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(retry.clone())
                .read_timeout(None)
                .priority(None)
                .request_source(None)
        );

        let user_closest = ReadOptions {
            timeout: Some(Duration::from_millis(100)),
            replica_read: tidb_kv::option::ReplicaReadClosest,
            match_store_labels: vec![tidb_kv::copr::StoreLabel {
                key: "zone".to_owned(),
                value: "z1".to_owned(),
            }],
            ..Default::default()
        };
        assert_eq!(
            user_closest.to_transaction_options(retry.clone()),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(retry)
                .read_timeout(Some(Duration::from_millis(100)))
                .replica_read(tikv_client::ReplicaRead::mixed().with_match_labels([
                    tikv_client::proto::metapb::StoreLabel {
                        key: "zone".to_owned(),
                        value: "z1".to_owned(),
                    }
                ]))
        );
        let mut cop_req = CopRequest::default();
        apply_read_options_to_cop_request(&mut cop_req, &user_closest);
        assert_eq!(cop_req.tikv_client_read_timeout, 100);
        assert_eq!(cop_req.replica_read, tidb_kv::option::ReplicaReadClosest);
        assert_eq!(cop_req.match_store_labels, user_closest.match_store_labels);
    }

    #[test]
    fn client_replica_read_and_local_timeout_policy() {
        use tidb_kv::option::{
            ReplicaReadClosest, ReplicaReadClosestAdaptive, ReplicaReadFollower, ReplicaReadLeader,
            ReplicaReadMixed, ReplicaReadPreferLeader,
        };
        use tikv_client::ReplicaRead as ClientRR;

        let zone = tidb_kv::copr::StoreLabel {
            key: "zone".to_owned(),
            value: "z2".to_owned(),
        };
        let proto_zone = tikv_client::proto::metapb::StoreLabel {
            key: "zone".to_owned(),
            value: "z2".to_owned(),
        };

        let cases = [
            (ReplicaReadLeader, Vec::new(), ClientRR::leader()),
            (ReplicaReadFollower, Vec::new(), ClientRR::follower()),
            (ReplicaReadMixed, Vec::new(), ClientRR::mixed()),
            (
                ReplicaReadClosest,
                vec![zone.clone()],
                ClientRR::mixed().with_match_labels([proto_zone.clone()]),
            ),
            (
                ReplicaReadPreferLeader,
                vec![zone.clone()],
                ClientRR::prefer_leader().with_match_labels([proto_zone]),
            ),
            (ReplicaReadClosestAdaptive, vec![zone], ClientRR::leader()),
        ];
        for (rr, labels, expected) in cases {
            let opts = ReadOptions {
                replica_read: rr,
                match_store_labels: labels,
                ..Default::default()
            };
            assert_eq!(opts.client_replica_read(), expected, "rr={rr:?}");
        }

        // Non-internal user reads never arm the local tokio::time::timeout (letting
        // TransactionOptions::read_timeout drive client-rust follower failover), whereas
        // internal control-plane reads (`request_source_internal = true`) enforce local timeout.
        let user_opts = ReadOptions {
            timeout: Some(Duration::from_millis(100)),
            ..Default::default()
        };
        let user_local = user_opts
            .request_source
            .request_source_internal
            .then_some(user_opts.timeout)
            .flatten();
        assert_eq!(user_local, None);

        let internal_opts = ReadOptions::internal_meta(Some(Duration::from_millis(100)));
        let internal_local = internal_opts
            .request_source
            .request_source_internal
            .then_some(internal_opts.timeout)
            .flatten();
        assert_eq!(internal_local, Some(Duration::from_millis(100)));
    }
}
