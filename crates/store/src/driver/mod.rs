//! go-file: pkg/store/driver/tikv_driver.go
//!
//! `pkg/store/driver` (block D07.1): TiDB's `kv.Storage` over the TiKV client (`TiKVDriver`,
//! `TikvStore`), covering point reads, streaming scans, MVCC lookup helpers, `mc.cache` store
//! lifecycle, PD member/etcd discovery, TLS configuration, and `SafeTsCache` / `PdOracle`.
//!
//! client-go is replaced by the client-rust fork (L3, ADR 0008); [`tikv`] is the boundary.

pub mod backoff;
pub mod error;
pub mod helper;
pub mod options;
pub mod safepoint;
pub mod store_limit;
pub mod tikv;
pub mod txn;

pub use store_limit::{install_store_limit_hook, register_store_limit_client};

/// Registers `tikv-client`'s client-go / PD client Prometheus metrics (`tidb_tikvclient_*`,
/// `pd_client_*`) so they are exported from startup.
// glue: registers client-rust / PD Prometheus metrics
pub fn register_client_metrics() {
    tikv_client::metrics::register();
}

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use parking_lot::Mutex;
use safepoint::SafePointCache;
use tidb_base::config::{TikvPDClient, TikvSecurity, TikvTiKVClient, TikvTxnLocalLatches};
use tidb_base::gostd::url;
use tidb_base::{Error, errors};
use tidb_kv::Context;
use tidb_kv::kv::{
    Client, Driver, EtcdBackend, KvFuture, MvccInfo, MvccStorage, Oracle, RegionCacheStorage,
    Snapshot, Storage, TlsConfig, Transaction, TxnOption,
};
use tidb_kv::version::{Version, new_version};
use tidb_runtime::pool::ExecPool;
use tikv_client::TransactionClient;
use tikv_client::metrics::BackoffType;
use tikv_client::proto::{kvrpcpb, pdpb};
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

use crate::copr::client_rust::ClientRustStore;
use crate::copr::coprocessor::CopClient;
use crate::copr::coprocessor_cache::process_copr_cache;
use crate::copr::store::{Store as CoprStore, new_store_with_cache as new_copr_store_with_cache};
use error::to_tidb_err;
use tikv::{KVStore, PdOracle, TxnOptions};

/// Go `getAllMembersBackoff = 5000` (ms).
const GET_ALL_MEMBERS_BACKOFF: isize = 5000;

/// Global process-wide store cache (`mc`), keyed by `tikv-<cluster_id>`.
static MC: LazyLock<Mutex<HashMap<String, Arc<TikvStore>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Async callback fetching PD cluster members (overridden in unit tests for hermetic retry checks).
type MembersFuture = Pin<Box<dyn Future<Output = Result<Vec<pdpb::Member>, Error>> + Send>>;
type PdMembersFetcher = Arc<dyn Fn(&[String], Option<&TlsConfig>) -> MembersFuture + Send + Sync>;

/// RAII scope that binds a fresh `tikv_client::ExecDetails` and flushes accumulated
/// KV/PD/backoff wait timings into `dst` when dropped (even on cancellation or error).
///
/// Callers must declare `ExecDetailsScope` **before** pinning the inner RPC future so that
/// on cancellation/drop the inner future drops first (running client-rust's `KvWaitGuard` /
/// `BackoffGuard` / `PdWaitGuard`) and this scope flushes the final snapshot second.
// glue: bridge client-rust task-local ExecDetails into tidb-kv Context AtomicExecDetails
pub(crate) struct ExecDetailsScope<'a> {
    local: Option<Arc<tikv_client::ExecDetails>>,
    dst: Option<&'a tidb_execdetails::clientgo::AtomicExecDetails>,
    ru_local: Option<Arc<tikv_client::RuDetails>>,
    ru_dst: Option<&'a tidb_execdetails::clientgo::AtomicRUDetails>,
}

impl<'a> ExecDetailsScope<'a> {
    // glue: construct opt-in ExecDetailsScope without allocating when target is None
    pub(crate) fn new(
        target: Option<&'a Arc<tidb_execdetails::clientgo::AtomicExecDetails>>,
    ) -> Self {
        Self::new_with_ru(target, None)
    }

    // glue: construct opt-in ExecDetailsScope with optional RUDetails accumulator
    pub(crate) fn new_with_ru(
        target: Option<&'a Arc<tidb_execdetails::clientgo::AtomicExecDetails>>,
        ru_target: Option<&'a Arc<tidb_execdetails::clientgo::AtomicRUDetails>>,
    ) -> Self {
        let (local, dst) = match target {
            Some(dst) => (
                Some(Arc::new(tikv_client::ExecDetails::default())),
                Some(dst.as_ref()),
            ),
            None => (None, None),
        };
        let (ru_local, ru_dst) = match ru_target {
            Some(dst) => (
                Some(Arc::new(tikv_client::RuDetails::new())),
                Some(dst.as_ref()),
            ),
            None => (None, None),
        };
        Self {
            local,
            dst,
            ru_local,
            ru_dst,
        }
    }

    /// Polls `fut` inside the task-local `ExecDetails` and/or `RuDetails` scope(s) when active.
    /// Taking `Pin<&mut F>` keeps the wrapper future O(1)-sized.
    // glue: poll pinned RPC future under optional client-rust ExecDetails / RuDetails task-locals
    pub(crate) async fn run<F: Future>(&self, fut: Pin<&mut F>) -> F::Output {
        match (&self.local, &self.ru_local) {
            (Some(local), Some(ru_local)) => {
                tikv_client::with_exec_details(
                    Arc::clone(local),
                    tikv_client::with_ru_details(Arc::clone(ru_local), fut),
                )
                .await
            }
            (Some(local), None) => tikv_client::with_exec_details(Arc::clone(local), fut).await,
            (None, Some(ru_local)) => tikv_client::with_ru_details(Arc::clone(ru_local), fut).await,
            (None, None) => fut.await,
        }
    }
}

impl Drop for ExecDetailsScope<'_> {
    // glue: folds client-rust's per-request exec details into the statement's details on scope exit
    fn drop(&mut self) {
        if let (Some(local), Some(dst)) = (&self.local, self.dst) {
            let snap = local.snapshot();
            dst.add(tidb_execdetails::clientgo::ExecDetails {
                backoff_count: snap.backoff_count,
                backoff_duration: snap.backoff_duration,
                wait_kv_resp_duration: snap.wait_kv_resp_duration,
                wait_pd_resp_duration: snap.wait_pd_resp_duration,
            });
        }
        if let (Some(ru_local), Some(ru_dst)) = (&self.ru_local, self.ru_dst) {
            let snap = ru_local.snapshot();
            let wait_ns = i64::try_from(snap.ru_wait_duration.as_nanos()).unwrap_or(i64::MAX);
            ru_dst.add(tidb_execdetails::clientgo::RUDetails::new_with(
                snap.rru, snap.wru, wait_ns,
            ));
        }
    }
}

/// Runs `fut` inside a `tikv_client::with_exec_details` scope when `target` is `Some`,
/// flushing accumulated KV/PD/backoff wait timings into `target` on completion or drop
/// (even when cancelled or errored).
// glue: bridge client-rust task-local ExecDetails into tidb-kv Context AtomicExecDetails
pub(crate) async fn run_with_exec_details<F: Future>(
    target: Option<&Arc<tidb_execdetails::clientgo::AtomicExecDetails>>,
    fut: F,
) -> F::Output {
    let scope = ExecDetailsScope::new(target);
    let mut fut = std::pin::pin!(fut);
    scope.run(fut.as_mut()).await
}

/// Option is a function that changes some config of [`TiKVDriver`].
pub type DriverOption = Box<dyn FnOnce(&mut TiKVDriver) + Send>;

/// WithSecurity changes the `config.Security` used by tikv driver.
// go: WithSecurity L1
pub fn with_security(s: TikvSecurity) -> DriverOption {
    Box::new(move |c: &mut TiKVDriver| {
        c.security = s;
        c.security_overridden = true;
    })
}

/// Configures the `ExecPool` used for data-plane coprocessor workers (`#474 R-5` / `D06.5 Part 2f`).
// glue: L2 Rust runtime option injecting ExecPool into TiKVDriver
pub fn with_exec_pool(pool: ExecPool) -> DriverOption {
    Box::new(move |c: &mut TiKVDriver| {
        c.exec_pool = Some(pool);
    })
}

/// Configures the `ControlRuntime` handle for `StoreLiveness`, `LowResolutionTs`, and `SafeTsCache`
/// (`#474 R-5` / `D06.5 Part 2f`).
// glue: L2 Rust runtime option injecting ControlRuntime handle into TiKVDriver
pub fn with_control_handle(handle: tokio::runtime::Handle) -> DriverOption {
    Box::new(move |c: &mut TiKVDriver| {
        c.control_handle = Some(handle);
    })
}

/// Configures `grpc_connection_count` per TiKV store for the data-plane client.
// glue: L2 Rust connection-count option matching poc-server --tikv-connections
pub fn with_tikv_connections(count: usize) -> DriverOption {
    Box::new(move |c: &mut TiKVDriver| {
        c.tikv_connections = Some(count.max(1));
    })
}

/// Shares an externally refreshed [`SafePointCache`] (e.g. fed by `ctrl_kv` on `ControlRuntime`).
// glue: L2 Rust option sharing a control-plane SafePointCache across driver-opened stores
pub fn with_shared_safe_point(safe_point: Arc<SafePointCache>) -> DriverOption {
    Box::new(move |c: &mut TiKVDriver| {
        c.shared_safe_point = Some(safe_point);
    })
}

/// TiKVDriver implements engine TiKV.
#[derive(Clone, Default)]
pub struct TiKVDriver {
    pd_config: TikvPDClient,
    security: TikvSecurity,
    tikv_config: TikvTiKVClient,
    txn_local_latches: TikvTxnLocalLatches,
    security_overridden: bool,
    exec_pool: Option<ExecPool>,
    control_handle: Option<tokio::runtime::Handle>,
    tikv_connections: Option<usize>,
    shared_safe_point: Option<Arc<SafePointCache>>,
}

impl TiKVDriver {
    /// Creates a new default [`TiKVDriver`].
    // glue: constructor
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies persistent driver defaults (`ExecPool`, `ControlRuntime`, shared `SafePointCache`,
    /// connection count, or TLS) used when [`Driver::open`] / `store::new` invokes `open(path)`.
    // glue: builder applying DriverOptions onto registered driver defaults
    pub fn with_options(mut self, options: impl IntoIterator<Item = DriverOption>) -> Self {
        for f in options {
            f(&mut self);
        }
        self
    }

    /// Open opens or creates a TiKV storage with given path using global config (and any
    /// defaults configured on this driver).
    /// Path example: `tikv://etcd-node1:port,etcd-node2:port?cluster=1&disableGC=false`
    // go: TiKVDriver.Open L1
    pub async fn open(&self, path: &str) -> Result<Arc<dyn Storage>, Error> {
        self.open_with_options(path, Vec::new()).await
    }

    /// Creates a [`TiKVDriver`] pre-populated with the current global TiDB configuration
    /// (`[pd-client]`, `[tikv-client]`, `[security]`, `[txn-local-latches]`) and any explicit
    /// [`DriverOption`] overrides.
    // glue: constructor populating global TiDB defaults for config reuse (e.g. ctrl_kv)
    pub fn from_global_defaults_with_options(
        options: impl IntoIterator<Item = DriverOption>,
    ) -> Self {
        let mut driver = Self::default();
        driver.set_default_and_options(options.into_iter().collect());
        driver
    }

    // go: TiKVDriver.setDefaultAndOptions L2 (loads global config defaults, preserves pre-configured Rust runtime handles, and applies DriverOptions)
    fn set_default_and_options(&mut self, options: Vec<DriverOption>) {
        let tidb_cfg = tidb_base::config::get_global_config();
        self.pd_config = tidb_cfg.pd_client.clone();
        if !self.security_overridden {
            self.security = tidb_cfg.security.cluster_security();
        }
        self.tikv_config = tidb_cfg.tikv_client.clone();
        self.txn_local_latches = tidb_cfg.txn_local_latches.clone();
        for f in options {
            f(self);
        }
    }

    /// Builds the `client-rust` [`tikv_client::Config`] from this driver's resolved TiDB config
    /// (`[pd-client]`, `[tikv-client]`, `[security]`, and any explicit [`DriverOption`] overrides).
    // glue: translates resolved TiDB config into client-rust Config (batch, HTTP/2 keepalive, cluster TLS)
    pub fn build_tikv_client_config(&self) -> tikv_client::Config {
        let mut cfg = tikv_client::Config::default();
        if self.pd_config.pd_server_timeout > 0 {
            cfg = cfg.with_timeout(Duration::from_secs(self.pd_config.pd_server_timeout as u64));
        }
        // Match Go client-go `dialTimeout = 5 * time.Second` (`internal/client/client.go:86,316,341`),
        // which is fixed and independent of `[pd-client] pd-server-timeout` (#1511).
        cfg = cfg.with_tikv_dial_timeout(tikv_client::DEFAULT_TIKV_DIAL_TIMEOUT);
        let conn_count = self
            .tikv_connections
            .unwrap_or_else(|| self.tikv_config.grpc_connection_count.max(1));
        cfg = cfg.with_grpc_connection_count(conn_count);
        cfg = cfg.with_batch(tikv_client::BatchConfig {
            max_batch_size: self.tikv_config.max_batch_size,
            batch_policy: self.tikv_config.batch_policy.clone(),
            max_batch_wait_time: Duration::from_nanos(
                self.tikv_config.max_batch_wait_time.max(0) as u64
            ),
            batch_wait_size: self.tikv_config.batch_wait_size,
            overload_threshold: self.tikv_config.overload_threshold as u64,
            max_concurrency_request_limit: self.tikv_config.max_concurrency_request_limit,
        });
        let (keepalive_time, keepalive_timeout) = resolve_grpc_keepalive(&self.tikv_config);
        cfg = cfg.with_grpc_keepalive(keepalive_time, keepalive_timeout);
        cfg = cfg.with_store_limit(self.tikv_config.store_limit.max(0));

        let ca_empty = self.security.cluster_ssl_ca.is_empty();
        let cert_empty = self.security.cluster_ssl_cert.is_empty();
        let key_empty = self.security.cluster_ssl_key.is_empty();
        match (ca_empty, cert_empty, key_empty) {
            (true, true, true) => {}
            (false, true, true) => {
                cfg = cfg.with_ca(&self.security.cluster_ssl_ca);
            }
            // Full mTLS (all three set) and partial credentials (cert XOR key, or client
            // credentials without CA) both route through `with_security` so `client-rust`'s
            // `SecurityManager::load_optional` validates and never silently downgrades to plaintext.
            _ => {
                cfg = cfg.with_security(
                    &self.security.cluster_ssl_ca,
                    &self.security.cluster_ssl_cert,
                    &self.security.cluster_ssl_key,
                );
            }
        }
        cfg
    }

    /// OpenWithOptions opens or creates a [`TikvStore`] for `path` with explicit [`DriverOption`]
    /// overrides, reusing cached stores by `tikv-<cluster_id>` in `MC`.
    ///
    /// Note: non-empty `keyspaceName` is explicitly rejected (`N11 §1`: tidb-rs supports API V1 only).
    // go: TiKVDriver.OpenWithOptions L2 (rejects non-empty keyspaceName per N11 §1; uses client-rust TransactionClient instead of client-go/pd clients)
    pub async fn open_with_options(
        &self,
        path: &str,
        options: Vec<DriverOption>,
    ) -> Result<Arc<dyn Storage>, Error> {
        let mut d = self.clone();
        d.set_default_and_options(options);

        let (etcd_addrs, disable_gc, keyspace_name) = parse_path(path)?;
        if keyspace_name.is_empty() {
            tidb_base::log_info!("using API V1.");
        } else {
            // log-skip: pkg/store/driver/tikv_driver.go:200 "using API V2." omitted because non-empty keyspaceName is rejected (N11 §1)
            return Err(errors::new(format!(
                "API V2 keyspace is not supported in tidb-rs (keyspaceName={keyspace_name})"
            )));
        }

        let tls_config = security_to_tls_config(&d.security)?;
        let cfg = d.build_tikv_client_config();

        let mut client = TransactionClient::new_with_config(etcd_addrs.clone(), cfg)
            .await
            .map_err(|e| to_tidb_err(error::TiKVError::from(e)))?;
        if let Some(ref handle) = d.control_handle {
            // Install ControlRuntime handle immediately after construction, strictly before
            // StoreLiveness / LowResolutionTs / SafeTsCache spawn any background task (#474 R-5).
            client = client.with_liveness_runtime(handle.clone());
        }

        let uuid = format!("tikv-{}", client.cluster_id());
        if let Some(cached) = MC.lock().get(&uuid).map(Arc::clone) {
            client.shutdown_liveness();
            return Ok(cached);
        }

        let safe_point = d
            .shared_safe_point
            .unwrap_or_else(|| Arc::new(SafePointCache::new()));
        let client = Arc::new(client);
        register_store_limit_client(&client);
        let store = Arc::new(TikvStore::build_internal(
            client,
            d.exec_pool,
            safe_point,
            Some(etcd_addrs),
            tls_config,
            !disable_gc,
        )?);

        let mut cache = MC.lock();
        if let Some(cached) = cache.get(&uuid).map(Arc::clone) {
            store.kv_store.client().shutdown_liveness();
            return Ok(cached);
        }
        // go-l3: ADR-0008 client-go tikv.NewKVStore (starts background safeTSUpdater after store construction)
        store.kv_store.set_safe_ts_refresh_enabled(true);
        cache.insert(uuid, Arc::clone(&store));
        Ok(store)
    }
}

impl Driver for TiKVDriver {
    // glue: dispatch (Go TiKVDriver.Open)
    fn open<'a>(&'a self, path: &'a str) -> KvFuture<'a, Arc<dyn Storage>> {
        Box::pin(TiKVDriver::open(self, path))
    }
}

/// Parses a TiKV store URI (`tikv://pd1:2379,pd2:2379?disableGC=false&keyspaceName=...`),
/// matching client-go `config.ParsePath` (`client-go/config/config.go:190-215`).
// go-l3: ADR-0008 client-go config ParsePath
pub fn parse_path(path: &str) -> Result<(Vec<String>, bool, String), Error> {
    let u = url::parse(path).map_err(errors::new)?;
    let scheme = String::from_utf8_lossy(&u.scheme).into_owned();
    if !scheme.eq_ignore_ascii_case("tikv") {
        let err = errors::new(format!("Uri scheme expected [tikv] but found [{scheme}]"));
        tidb_base::log_error!("parsePath error", "error" => &err);
        return Err(err);
    }

    let query = u.query();
    let keyspace_name = query_first(&query, b"keyspaceName");
    let disable_gc_val = query_first(&query, b"disableGC");
    let disable_gc = match disable_gc_val.to_ascii_lowercase().as_str() {
        "true" => true,
        "false" | "" => false,
        _ => return Err(errors::new("disableGC flag should be true/false")),
    };
    let host = String::from_utf8_lossy(&u.host);
    let etcd_addrs = host.split(',').map(ToOwned::to_owned).collect();
    Ok((etcd_addrs, disable_gc, keyspace_name))
}

// glue: extracts first decoded query value from `url::Values`
fn query_first(query: &url::Values, key: &[u8]) -> String {
    query
        .get(key)
        .and_then(|vs| vs.first())
        .map(|v| String::from_utf8_lossy(v).into_owned())
        .unwrap_or_default()
}

/// Minimum HTTP/2 keepalive ping interval enforced by `grpc-go` `WithKeepaliveParams`
/// (`internal.KeepaliveMinPingTime = 10s`), matching Go TiDB v8.5.8 (`client-go` passes
/// `grpc-keepalive-time` in seconds and `grpc-go` clamps `0` and `< 10s` to `10s`).
const MIN_GRPC_KEEPALIVE_TIME_SECS: usize = 10;

/// Resolves `[tikv-client]` `grpc-keepalive-time` (seconds, clamped to `>= 10s` to match
/// `grpc-go`'s `WithKeepaliveParams`) and `grpc-keepalive-timeout` (`f64` seconds,
/// `client-go` `GetGrpcKeepAliveTimeout()`).
// glue: maps TikvTiKVClient keepalive fields with Go grpc-go clamping semantics
pub(crate) fn resolve_grpc_keepalive(tikv_cfg: &TikvTiKVClient) -> (Duration, Duration) {
    let time = Duration::from_secs(
        tikv_cfg
            .grpc_keep_alive_time
            .max(MIN_GRPC_KEEPALIVE_TIME_SECS) as u64,
    );
    let timeout_ns = tidb_base::gostd::conv::f64_to_i64(tikv_cfg.grpc_keep_alive_timeout * 1e9);
    let timeout = if timeout_ns > 0 {
        Duration::from_nanos(timeout_ns as u64)
    } else {
        Duration::from_secs(3)
    };
    (time, timeout)
}

/// Loads cluster CA and optional mTLS client key-pair PEM material from [`TikvSecurity`],
/// matching client-go `config.Security.ToTLSConfig` (`client-go/config/security.go:64-106`)
/// with explicit rejection of partial credentials (consistent with `client-rust` `SecurityManager`).
// go-l3: ADR-0008 client-go config Security.ToTLSConfig
pub fn security_to_tls_config(sec: &TikvSecurity) -> Result<Option<TlsConfig>, Error> {
    if sec.cluster_ssl_ca.is_empty() {
        if !sec.cluster_ssl_cert.is_empty() || !sec.cluster_ssl_key.is_empty() {
            return Err(errors::new(
                "cluster-ssl-ca must be set when cluster-ssl-cert or cluster-ssl-key is configured",
            ));
        }
        return Ok(None);
    }
    let ca_pem = std::fs::read(&sec.cluster_ssl_ca)
        .map_err(|e| errors::new(format!("could not read ca certificate: {e}")))?;
    if !contains_pem_block(&ca_pem, "CERTIFICATE") {
        return Err(errors::new("failed to append ca certs"));
    }

    let cert_and_key_pem = match (
        sec.cluster_ssl_cert.is_empty(),
        sec.cluster_ssl_key.is_empty(),
    ) {
        (true, true) => None,
        (false, false) => {
            let cert_pem = std::fs::read(&sec.cluster_ssl_cert)
                .map_err(|e| errors::new(format!("could not load client key pair: {e}")))?;
            let key_pem = std::fs::read(&sec.cluster_ssl_key)
                .map_err(|e| errors::new(format!("could not load client key pair: {e}")))?;
            if !contains_pem_block(&cert_pem, "CERTIFICATE") || !contains_private_key_pem(&key_pem)
            {
                return Err(errors::new(
                    "could not load client key pair: invalid PEM certificate or private key",
                ));
            }
            Some((cert_pem, key_pem))
        }
        _ => {
            return Err(errors::new(
                "both client certificate and private key must be provided for mTLS",
            ));
        }
    };

    Ok(Some(TlsConfig {
        ca_pem,
        cert_and_key_pem,
        verify_cn: sec.cluster_verify_cn.clone().unwrap_or_default(),
    }))
}

// glue: checks that PEM bytes carry at least one valid header/footer pair for `label`
fn contains_pem_block(pem: &[u8], label: &str) -> bool {
    let text = String::from_utf8_lossy(pem);
    let begin = format!("-----BEGIN {label}-----");
    let end = format!("-----END {label}-----");
    let Some(start) = text.find(&begin) else {
        return false;
    };
    let rest = &text[start + begin.len()..];
    let Some(stop) = rest.find(&end) else {
        return false;
    };
    let body = rest[..stop].trim();
    !body.is_empty()
        && body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'=' | b'\r' | b'\n'))
}

// glue: accepts standard PKCS#8, RSA, EC, or generic PEM private keys
fn contains_private_key_pem(pem: &[u8]) -> bool {
    ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"]
        .iter()
        .any(|label| contains_pem_block(pem, label))
}

/// Fetches PD `GetMembersResponse.members` via tonic gRPC.
// glue: default PD GetMembers gRPC client for TikvStore::EtcdAddrs
fn default_pd_members_fetcher() -> PdMembersFetcher {
    Arc::new(|addrs: &[String], tls: Option<&TlsConfig>| {
        let addrs = addrs.to_vec();
        let tls = tls.cloned();
        Box::pin(async move { fetch_pd_members_grpc(&addrs, tls.as_ref()).await })
    })
}

// glue: tries configured PD addresses until one responds to GetMembers
async fn fetch_pd_members_grpc(
    addrs: &[String],
    tls: Option<&TlsConfig>,
) -> Result<Vec<pdpb::Member>, Error> {
    if addrs.is_empty() {
        return Err(errors::new("no PD addresses configured"));
    }
    let mut last_err = errors::new("no PD endpoints reachable");
    for addr in addrs {
        let stripped = addr
            .trim()
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        if stripped.is_empty() {
            continue;
        }
        let scheme = if tls.is_some() { "https" } else { "http" };
        let uri = format!("{scheme}://{stripped}");
        let mut endpoint = match Endpoint::from_shared(uri) {
            Ok(ep) => ep.connect_timeout(Duration::from_secs(5)),
            Err(e) => {
                last_err = errors::new(e.to_string());
                continue;
            }
        };
        if let Some(tls) = tls {
            let mut client_tls =
                ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&tls.ca_pem));
            if let Some((cert, key)) = &tls.cert_and_key_pem {
                client_tls = client_tls.identity(Identity::from_pem(cert, key));
            }
            endpoint = match endpoint.tls_config(client_tls) {
                Ok(ep) => ep,
                Err(e) => {
                    last_err = errors::new(e.to_string());
                    continue;
                }
            };
        }
        let channel = match endpoint.connect().await {
            Ok(ch) => ch,
            Err(e) => {
                last_err = errors::new(
                    crate::diag::go_grpc_connect_error_text_resolved(stripped, &e).await,
                );
                continue;
            }
        };
        let mut pd = pdpb::pd_client::PdClient::new(channel);
        match pd.get_members(pdpb::GetMembersRequest::default()).await {
            Ok(resp) => return Ok(resp.into_inner().members),
            Err(status) => {
                last_err = errors::new(
                    crate::diag::go_grpc_status_error_text_resolved(Some(stripped), &status).await,
                );
            }
        }
    }
    Err(last_err)
}

/// client-go `tikv.Codec` for the API version tidb-rs runs on: API v1 without a keyspace
/// (keyspaces are #128 item 6). Keys and requests are not rewritten.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Codec {
    /// `GetAPIVersion()`.
    pub api_version: kvrpcpb::ApiVersion,
}

/// The TiKV store (Go `tikvStore`): the client-go `KVStore` and the coprocessor store.
pub struct TikvStore {
    kv_store: Arc<KVStore>,
    copr_store: Arc<CoprStore<ClientRustStore>>,
    codec: Codec,
    etcd_addrs: Option<Vec<String>>,
    tls_config: Option<TlsConfig>,
    enable_gc: bool,
    pd_members_fetcher: PdMembersFetcher,
    /// Stops the background GC safe-point etcd checker once the owning control-plane store drops.
    _safe_point_checker: Option<Arc<safepoint::SafePointCheckerGuard>>,
}

impl TikvStore {
    /// A store over a connected client-rust client with a standalone [`SafePointCache`] that
    /// is not refreshed automatically (reads fail with `9001` after 99 s unless updated;
    /// production callers should use [`Self::new_with_safe_point`] or [`TiKVDriver`]).
    // glue: standalone TikvStore wrapper over a pre-connected TransactionClient
    pub fn new(client: Arc<TransactionClient>, pool: Option<ExecPool>) -> Result<TikvStore, Error> {
        Self::new_with_safe_point(client, pool, Arc::new(SafePointCache::new()))
    }

    /// A store sharing an externally managed [`SafePointCache`] (e.g. fed from PD's etcd).
    // glue: shares a safe point cache between store driver and coprocessor store
    pub fn new_with_safe_point(
        client: Arc<TransactionClient>,
        pool: Option<ExecPool>,
        safe_point: Arc<SafePointCache>,
    ) -> Result<TikvStore, Error> {
        Self::build_internal(client, pool, safe_point, None, None, true)
    }

    /// Connects a lightweight control-plane [`TikvStore`] (`grpc_connection_count = 1` per TiKV
    /// store) directly on `ctrl_handle`, so PD TSO (`TimestampOracle::run_tso`), TiKV
    /// `BatchConn::send_loop`, tonic HTTP/2 I/O, `StoreLiveness`, and the background GC
    /// safe-point etcd checker all live on `ControlRuntime` rather than `ExecPool`
    /// (`#474 R-5`, `#542 Part 4`).
    ///
    /// Control-plane stores are deliberately excluded from the global `MC` cache so opening the
    /// multi-connection data-plane store for the same cluster via `store::new` does not reuse this
    /// 1-connection control-plane store.
    #[cfg(feature = "etcd")]
    // glue: connects control-plane TikvStore on ControlRuntime using global TiDB defaults
    pub async fn connect_on_control(
        pd_endpoints: Vec<String>,
        ctrl_handle: tokio::runtime::Handle,
    ) -> Result<Arc<TikvStore>, Error> {
        let driver = TiKVDriver::from_global_defaults_with_options([with_tikv_connections(1)]);
        let config = driver.build_tikv_client_config();
        let tls = security_to_tls_config(
            &tidb_base::config::get_global_config()
                .security
                .cluster_security(),
        )?;
        Self::connect_on_control_with_config(pd_endpoints, ctrl_handle, config, tls).await
    }

    /// Like [`TikvStore::connect_on_control`], using an explicit [`tikv_client::Config`] and
    /// optional cluster [`TlsConfig`] (built via [`TiKVDriver::build_tikv_client_config`]).
    #[cfg(feature = "etcd")]
    // glue: connects control-plane TikvStore on ControlRuntime with explicit client-rust Config
    pub async fn connect_on_control_with_config(
        pd_endpoints: Vec<String>,
        ctrl_handle: tokio::runtime::Handle,
        config: tikv_client::Config,
        tls: Option<TlsConfig>,
    ) -> Result<Arc<TikvStore>, Error> {
        let handle = ctrl_handle.clone();
        ctrl_handle
            .spawn(async move {
                let mut client = TransactionClient::new_with_config(pd_endpoints.clone(), config)
                    .await
                    .map_err(|e| to_tidb_err(error::TiKVError::from(e)))?;
                // Install the control-plane liveness and connection runtime handles immediately
                // after client construction, strictly before any store health checks or region
                // requests can initialize StoreLiveness or open TiKV store connections on ExecPool.
                client = client
                    .with_liveness_runtime(handle.clone())
                    .with_connection_runtime(handle.clone());
                let safe_point = Arc::new(SafePointCache::new());
                let checker_guard = safepoint::start_safe_point_checker(
                    pd_endpoints.clone(),
                    tls.clone(),
                    Arc::clone(&safe_point),
                    Some(handle),
                )
                .await?;
                let mut store = TikvStore::build_internal(
                    Arc::new(client),
                    None,
                    safe_point,
                    Some(pd_endpoints),
                    tls,
                    true,
                )?;
                store._safe_point_checker = checker_guard;
                Ok(Arc::new(store))
            })
            .await
            .map_err(|e| to_tidb_err(error::TiKVError::from(tikv_client::Error::JoinError(e))))?
    }

    /// Stops any running background `StoreLiveness` health-check loops on this store without
    /// modifying the global `MC` cache (used for standalone control-plane stores).
    // glue: stops StoreLiveness background tasks on control-plane TikvStore
    pub fn shutdown_liveness(&self) {
        self.kv_store.client().shutdown_liveness();
    }

    // glue: unified constructor shared by new_with_safe_point and TiKVDriver::open_with_options
    fn build_internal(
        client: Arc<TransactionClient>,
        pool: Option<ExecPool>,
        safe_point: Arc<SafePointCache>,
        etcd_addrs: Option<Vec<String>>,
        tls_config: Option<TlsConfig>,
        enable_gc: bool,
    ) -> Result<TikvStore, Error> {
        register_store_limit_client(&client);
        let copr = ClientRustStore::with_safe_point(client.clone(), safe_point.clone())?;
        // Go `copr.NewStore(s, &config.GetGlobalConfig().TiKVClient.CoprCache)`: the
        // process-wide cache, whose config error fails the open as in Go.
        let copr_cache = process_copr_cache()?;
        let copr_store = new_copr_store_with_cache(Arc::new(copr), copr_cache, pool, 0);
        Ok(TikvStore {
            kv_store: KVStore::new_with_safe_point(client, safe_point),
            copr_store: Arc::new(copr_store),
            codec: Codec {
                api_version: kvrpcpb::ApiVersion::V1,
            },
            etcd_addrs,
            tls_config,
            enable_gc,
            pd_members_fetcher: default_pd_members_fetcher(),
            _safe_point_checker: None,
        })
    }

    /// Whether `disableGC=false` (GC enabled on the cluster URI).
    // glue: accessor for enableGC parsed by TiKVDriver
    pub fn enable_gc(&self) -> bool {
        self.enable_gc
    }

    /// The shared GC safe point cache of this store.
    // glue: accessor of the shared SafePointCache
    pub fn safe_point_cache(&self) -> &Arc<SafePointCache> {
        self.kv_store.safe_point_cache()
    }

    /// Name gets the name of the storage engine.
    // go: tikvStore.Name L1
    pub fn name(&self) -> String {
        "TiKV".to_owned()
    }

    /// Describe returns a brief introduction of the storage.
    // go: tikvStore.Describe L1
    pub fn describe(&self) -> String {
        "TiKV is a distributed transactional key-value database".to_owned()
    }

    /// EtcdAddrs returns etcd server addresses discovered from PD `GetMembers`.
    // go: tikvStore.EtcdAddrs L2 (queries PD GetMembers via tonic with 5000ms Backoffer retry)
    pub async fn etcd_addrs(&self) -> Result<Vec<String>, Error> {
        let Some(addrs) = &self.etcd_addrs else {
            return Ok(Vec::new());
        };
        let ctx = Context::background();
        let mut bo = backoff::new_backoffer(&ctx, GET_ALL_MEMBERS_BACKOFF);
        loop {
            match (self.pd_members_fetcher)(addrs, self.tls_config.as_ref()).await {
                Ok(members) => {
                    let mut out = Vec::new();
                    for member in members {
                        if let Some(first_url) = member.client_urls.first() {
                            match url::parse(first_url) {
                                Ok(u) => {
                                    out.push(String::from_utf8_lossy(&u.host).into_owned());
                                }
                                Err(err_msg) => {
                                    let err = errors::new(err_msg);
                                    tidb_base::log_error!(
                                        "fail to parse client url from pd members",
                                        "client_url" => first_url.as_str(),
                                        "error" => &err,
                                    );
                                    return Err(err);
                                }
                            }
                        }
                    }
                    return Ok(out);
                }
                Err(err) => {
                    let retry_err = tikv_client::Error::StringError(err.to_string());
                    bo.backoff(BackoffType::RegionMiss, retry_err).await?;
                }
            }
        }
    }

    /// TLSConfig returns the TLS material used to connect to etcd.
    // go: tikvStore.TLSConfig L2 (returns pure-Rust TlsConfig converted in etcd.rs)
    pub fn tls_config(&self) -> Option<TlsConfig> {
        self.tls_config.clone()
    }

    // go: tikvStore.GetClient L1
    pub fn get_client(&self) -> CopClient<ClientRustStore> {
        self.copr_store.get_client()
    }

    /// GetSnapshot gets a snapshot that is able to read any data whose commit TS <= ver.
    /// If ver is MaxVersion or > current max committed version, uses the latest committed version.
    // go: tikvStore.GetSnapshot L1
    pub fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        Arc::new(txn::snapshot::new_snapshot(
            self.kv_store.get_snapshot(ver.ver),
        ))
    }

    /// CurrentVersion returns current max committed version with the given txnScope (local
    /// or global).
    // go: tikvStore.CurrentVersion L1 [M-ERRVAL]
    pub async fn current_version(&self, txn_scope: &str) -> Result<Version, Error> {
        let ver = self.kv_store.current_timestamp(txn_scope).await;
        ver.map(new_version).map_err(to_tidb_err)
    }

    // go: tikvStore.GetCodec L1
    pub fn get_codec(&self) -> Codec {
        self.codec
    }

    /// The client-go `KVStore` (Go's embedded `*tikv.KVStore`).
    // glue: accessor of the embedded KVStore
    pub fn kv_store(&self) -> &Arc<KVStore> {
        &self.kv_store
    }

    /// The underlying [`TransactionClient`] (zero-copy sharing with `poc-kv`).
    // glue: accessor of the underlying client-rust TransactionClient
    pub fn client(&self) -> &Arc<TransactionClient> {
        self.kv_store.client()
    }

    /// The shared [`ClientRustStore`] backing coprocessor and diagnostics gRPC channel caching.
    // glue: accessor of the shared ClientRustStore for gRPC channel caching
    pub(crate) fn copr_client_store(&self) -> &Arc<ClientRustStore> {
        &self.copr_store.kv_store
    }

    /// Begin a global transaction.
    // go: tikvStore.Begin L1
    pub async fn begin(&self, opts: &[TxnOption]) -> Result<Box<dyn Transaction>, Error> {
        let mut options = TxnOptions::default();
        for opt in opts {
            match opt {
                TxnOption::StartTS(ts) => options.start_ts = Some(*ts),
                TxnOption::TxnScope(scope) => options.txn_scope = scope.clone(),
            }
        }
        let txn = self.kv_store.begin(options).await.map_err(to_tidb_err)?;
        Ok(Box::new(txn::txn_driver::new_tikv_txn(txn)))
    }

    /// Close unregisters the store from `MC` (if this exact instance is cached there) and stops
    /// background liveness / cache loops.
    // go: tikvStore.Close L2 (no GCWorker or separate etcd client owned by TikvStore; stops liveness & background loops)
    pub fn close(&self) -> Result<(), Error> {
        let uuid = self.uuid();
        let mut cache = MC.lock();
        if cache
            .get(&uuid)
            .is_some_and(|cached| std::ptr::eq(Arc::as_ptr(cached), self))
        {
            cache.remove(&uuid);
        }
        drop(cache);
        self.kv_store.set_low_resolution_ts_refresh_enabled(false);
        self.kv_store.set_safe_ts_refresh_enabled(false);
        self.kv_store.client().shutdown_liveness();
        Ok(())
    }

    /// GetOracle gets a timestamp oracle client.
    // glue: dispatch (client-go KVStore.GetOracle, promoted through the embedding)
    pub fn get_oracle(&self) -> PdOracle {
        self.kv_store.get_oracle()
    }

    /// GetLockWaits returns lock-wait entries from all resolved TiKV stores in the region cache
    /// (`pkg/store/driver/tikv_driver.go:391-409`).
    ///
    /// Queries cached TiKV stores serially with a 30s per-store timeout, logging a warning and
    /// continuing on per-store RPC errors (matching Go, with no SQL warning).
    // go: tikvStore.GetLockWaits L2 (uses DiagStorage::get_cached_tikv_stores + get_lock_wait_info over client-rust)
    pub async fn get_lock_waits(&self) -> Result<Vec<tidb_kv::diag::DiagLockWaitEntry>, Error> {
        collect_lock_waits_from_diag(self).await
    }
}

/// Shared implementation of `tikvStore.GetLockWaits` over any [`tidb_kv::diag::DiagStorage`],
/// allowing unit tests to verify per-store error warning & continuation without a live cluster.
// glue: testable helper for tikvStore.GetLockWaits
pub(crate) async fn collect_lock_waits_from_diag(
    diag: &dyn tidb_kv::diag::DiagStorage,
) -> Result<Vec<tidb_kv::diag::DiagLockWaitEntry>, Error> {
    let stores = diag.get_cached_tikv_stores().await?;
    let mut result = Vec::new();
    let timeout = std::time::Duration::from_secs(30);
    for store in stores {
        match diag.get_lock_wait_info(&store.address, timeout).await {
            Ok(entries) => {
                // log-skip: pkg/store/driver/tikv_driver.go:402 "lock wait info from store is nil" cannot occur because client-rust returns a typed GetLockWaitInfoResponse
                result.extend(entries);
            }
            Err(err) => {
                tidb_base::log_warn!(
                    "query lock wait info failed",
                    "error" => &err,
                );
                continue;
            }
        }
    }
    Ok(result)
}

impl Storage for TikvStore {
    // glue: dispatch (Go tikvStore.Begin)
    fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(TikvStore::begin(self, opts))
    }

    // glue: dispatch (Go tikvStore.GetSnapshot)
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        TikvStore::get_snapshot(self, ver)
    }

    // glue: dispatch (Go tikvStore.GetClient)
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(TikvStore::get_client(self))
    }

    // glue: dispatch (Go tikvStore.Close)
    fn close(&self) -> Result<(), Error> {
        TikvStore::close(self)
    }

    // glue: dispatch (Go KVStore.UUID, tikv_driver.go:181 `tikv-<cluster_id>`)
    fn uuid(&self) -> String {
        format!("tikv-{}", self.kv_store.cluster_id())
    }

    // glue: dispatch (Go tikvStore.CurrentVersion)
    fn current_version<'a>(&'a self, txn_scope: &'a str) -> KvFuture<'a, Version> {
        Box::pin(TikvStore::current_version(self, txn_scope))
    }

    // glue: dispatch (Go tikvStore.Name)
    fn name(&self) -> String {
        TikvStore::name(self)
    }

    // glue: dispatch (Go tikvStore.Describe)
    fn describe(&self) -> String {
        TikvStore::describe(self)
    }

    // glue: dispatch (Go KVStore.GetMinSafeTS via CR-PR3 SafeTsCache)
    fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.kv_store.get_min_safe_ts(txn_scope)
    }

    // glue: N0 dependency inversion exposing Oracle from TikvStore
    fn get_oracle(&self) -> Option<Arc<dyn Oracle>> {
        Some(Arc::new(TikvStore::get_oracle(self)))
    }

    // glue: N0 dependency inversion exposing MvccStorage from TikvStore
    fn mvcc_storage(&self) -> Option<&dyn MvccStorage> {
        Some(self)
    }

    // glue: N0 dependency inversion exposing EtcdBackend from TikvStore
    fn as_etcd_backend(&self) -> Option<&dyn EtcdBackend> {
        Some(self)
    }

    // glue: N0 dependency inversion exposing RegionCacheStorage from TikvStore
    fn as_region_cache_storage(&self) -> Option<&dyn RegionCacheStorage> {
        Some(self)
    }

    // glue: N0 dependency inversion exposing DiagStorage from TikvStore (D12.13 CSD1)
    fn diag_storage(&self) -> Option<&dyn tidb_kv::diag::DiagStorage> {
        Some(self)
    }

    // glue: dispatch (Go tikvStore.GetLockWaits, D12.13 CSD5)
    fn get_lock_waits<'a>(&'a self) -> KvFuture<'a, Vec<tidb_kv::diag::DiagLockWaitEntry>> {
        Box::pin(TikvStore::get_lock_waits(self))
    }

    // glue: downcasts Arc<dyn Storage> back to Arc<TikvStore>
    fn into_any_arc(self: Arc<Self>) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        Some(self)
    }
}

impl RegionCacheStorage for TikvStore {
    /// `s.GetRegionCache().LoadRegionsInKeyRange(bo, startKey, endKey)` with client-go's
    /// `tikv.NewBackofferWithVars(context.Background(), maxSleep, nil)`: no session
    /// cancellation, as Go's background context.
    // glue: dispatch (Go tikv.KVStore.GetRegionCache().LoadRegionsInKeyRange)
    fn load_regions_in_key_range<'a>(
        &'a self,
        max_sleep_ms: isize,
        start_key: &'a tidb_kv::Key,
        end_key: &'a tidb_kv::Key,
    ) -> KvFuture<'a, Vec<tidb_kv::KeyRange>> {
        Box::pin(async move {
            let mut bo = backoff::tikv_new_backoffer_with_vars(max_sleep_ms, None);
            let locs = self
                .copr_store
                .kv_store
                .load_regions_in_key_range(&mut bo, &start_key.0, &end_key.0)
                .await?;
            Ok(locs
                .into_iter()
                .map(|l| tidb_kv::KeyRange {
                    start_key: tidb_kv::Key(l.start_key),
                    end_key: tidb_kv::Key(l.end_key),
                })
                .collect())
        })
    }
}

impl EtcdBackend for TikvStore {
    // glue: dispatch (Go tikvStore.EtcdAddrs)
    fn etcd_addrs<'a>(&'a self) -> KvFuture<'a, Vec<String>> {
        Box::pin(TikvStore::etcd_addrs(self))
    }

    // glue: dispatch (Go tikvStore.TLSConfig)
    fn tls_config(&self) -> Option<TlsConfig> {
        TikvStore::tls_config(self)
    }
}

impl MvccStorage for TikvStore {
    // glue: delegates tidb_kv::kv::MvccStorage to store/helper Helper.GetMvccByEncodedKeyWithTS
    fn get_mvcc_by_encoded_key_with_ts<'a>(
        &'a self,
        encoded_key: &'a [u8],
        start_ts: u64,
    ) -> KvFuture<'a, MvccInfo> {
        Box::pin(async move {
            let resp = helper::new_helper(self)
                .get_mvcc_by_encoded_key_with_ts(encoded_key, start_ts)
                .await?;
            Ok(helper::project_mvcc_info(resp.info.unwrap_or_default()))
        })
    }

    // glue: delegates tidb_kv::kv::MvccStorage to store/helper Helper.GetMvccByEncodedKey (D08.9 MISC5b-2)
    fn get_mvcc_by_encoded_key<'a>(
        &'a self,
        encoded_key: &'a [u8],
    ) -> KvFuture<'a, tidb_kv::kv::MvccGetByKeyResponse> {
        Box::pin(async move {
            let resp = helper::new_helper(self)
                .get_mvcc_by_encoded_key(encoded_key)
                .await?;
            Ok(helper::project_mvcc_response(resp))
        })
    }

    // glue: delegates tidb_kv::kv::MvccStorage to store/helper Helper.GetMvccByStartTs (D03.2 S2a)
    fn get_mvcc_by_start_ts<'a>(
        &'a self,
        start_ts: u64,
        start_key: &'a [u8],
        end_key: &'a [u8],
    ) -> KvFuture<'a, Option<tidb_kv::kv::MvccKV>> {
        let start_key = start_key.to_vec();
        let end_key = end_key.to_vec();
        Box::pin(async move {
            helper::new_helper(self)
                .get_mvcc_by_start_ts(start_ts, start_key, end_key)
                .await
        })
    }
}

#[cfg(test)]
pub(crate) static TEST_REDACT_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context as TaskContext, Poll};
    use std::time::Instant;

    use bytes::{BufMut, Bytes, BytesMut};
    use http_body_util::BodyExt as _;
    use hyper::body::{Frame, Incoming, SizeHint};
    use hyper::header::{CONTENT_TYPE, HeaderValue};
    use hyper::service::service_fn;
    use hyper::{HeaderMap, Request, Response, StatusCode};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto;
    use prost::Message as _;
    use tokio::net::TcpListener;

    use super::*;

    /// Serializes tests that exercise the global `MC` cache by cluster ID.
    static TEST_MC_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[derive(Default)]
    struct TestBody {
        chunks: Vec<Bytes>,
        trailers: Option<HeaderMap>,
    }

    impl hyper::body::Body for TestBody {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut TaskContext<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            let this = self.get_mut();
            if !this.chunks.is_empty() {
                return Poll::Ready(Some(Ok(Frame::data(this.chunks.remove(0)))));
            }
            Poll::Ready(this.trailers.take().map(|h| Ok(Frame::trailers(h))))
        }

        fn is_end_stream(&self) -> bool {
            self.chunks.is_empty() && self.trailers.is_none()
        }

        fn size_hint(&self) -> SizeHint {
            let len: usize = self.chunks.iter().map(Bytes::len).sum();
            let mut hint = SizeHint::new();
            hint.set_lower(len as u64);
            hint
        }
    }

    fn frame_msg(msg: &[u8]) -> Bytes {
        let mut out = BytesMut::with_capacity(5 + msg.len());
        out.put_u8(0);
        out.put_u32(msg.len() as u32);
        out.put_slice(msg);
        out.freeze()
    }

    #[test]
    fn parse_path_and_tls_validation_match_go() {
        let (addrs, disable_gc, ks) =
            parse_path("tikv://127.0.0.1:2379,127.0.0.2:2379?cluster=1&disableGC=false").unwrap();
        assert_eq!(addrs, vec!["127.0.0.1:2379", "127.0.0.2:2379"]);
        assert!(!disable_gc);
        assert!(ks.is_empty());

        let (addrs, disable_gc, ks) =
            parse_path("TIKV://10.0.0.1:2379?disableGC=TRUE&keyspaceName=tenant_a").unwrap();
        assert_eq!(addrs, vec!["10.0.0.1:2379"]);
        assert!(disable_gc);
        assert_eq!(ks, "tenant_a");

        let err = parse_path("tikv://127.0.0.1:2379?disableGC=maybe").unwrap_err();
        assert_eq!(err.to_string(), "disableGC flag should be true/false");

        let err = parse_path("mysql://127.0.0.1:4000").unwrap_err();
        assert_eq!(
            err.to_string(),
            "Uri scheme expected [tikv] but found [mysql]"
        );

        assert!(
            security_to_tls_config(&TikvSecurity::default())
                .unwrap()
                .is_none()
        );

        let missing = TikvSecurity {
            cluster_ssl_ca: "/nonexistent/ca.pem".to_owned(),
            ..Default::default()
        };
        let err = security_to_tls_config(&missing).unwrap_err();
        assert!(
            err.to_string().contains("could not read ca certificate"),
            "{err}"
        );

        let dir = std::env::temp_dir().join(format!("tidb-store-tls-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let bad_ca = dir.join("bad-ca.pem");
        std::fs::write(&bad_ca, b"not pem").unwrap();
        let err = security_to_tls_config(&TikvSecurity {
            cluster_ssl_ca: bad_ca.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(err.to_string(), "failed to append ca certs");

        let good_ca = dir.join("ca.pem");
        let good_cert = dir.join("cert.pem");
        let good_key = dir.join("key.pem");
        std::fs::write(
            &good_ca,
            b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        std::fs::write(
            &good_cert,
            b"-----BEGIN CERTIFICATE-----\nBBBB\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        std::fs::write(
            &good_key,
            b"-----BEGIN PRIVATE KEY-----\nCCCC\n-----END PRIVATE KEY-----\n",
        )
        .unwrap();

        let err = security_to_tls_config(&TikvSecurity {
            cluster_ssl_ca: good_ca.to_string_lossy().into_owned(),
            cluster_ssl_cert: "/nonexistent/cert.pem".to_owned(),
            cluster_ssl_key: good_key.to_string_lossy().into_owned(),
            cluster_verify_cn: None,
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("could not load client key pair"),
            "{err}"
        );

        // Partial credentials (cert XOR key, or cert/key without CA) fail explicitly.
        let err = security_to_tls_config(&TikvSecurity {
            cluster_ssl_ca: good_ca.to_string_lossy().into_owned(),
            cluster_ssl_cert: good_cert.to_string_lossy().into_owned(),
            cluster_ssl_key: String::new(),
            cluster_verify_cn: None,
        })
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("both client certificate and private key"),
            "{err}"
        );
        let err = security_to_tls_config(&TikvSecurity {
            cluster_ssl_ca: String::new(),
            cluster_ssl_cert: good_cert.to_string_lossy().into_owned(),
            cluster_ssl_key: good_key.to_string_lossy().into_owned(),
            cluster_verify_cn: None,
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("cluster-ssl-ca must be set"),
            "{err}"
        );

        // CA-only cluster TLS succeeds with cert_and_key_pem = None.
        let ca_only_tls = security_to_tls_config(&TikvSecurity {
            cluster_ssl_ca: good_ca.to_string_lossy().into_owned(),
            cluster_ssl_cert: String::new(),
            cluster_ssl_key: String::new(),
            cluster_verify_cn: None,
        })
        .unwrap()
        .expect("ca-only tls configured");
        assert!(ca_only_tls.cert_and_key_pem.is_none());

        let tls = security_to_tls_config(&TikvSecurity {
            cluster_ssl_ca: good_ca.to_string_lossy().into_owned(),
            cluster_ssl_cert: good_cert.to_string_lossy().into_owned(),
            cluster_ssl_key: good_key.to_string_lossy().into_owned(),
            cluster_verify_cn: Some(vec!["pd-node".to_owned()]),
        })
        .unwrap()
        .expect("tls configured");
        assert_eq!(tls.verify_cn, vec!["pd-node"]);
        assert!(tls.cert_and_key_pem.is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn open_with_options_rejects_non_empty_keyspace_and_preserves_custom_security() {
        let driver = TiKVDriver::new().with_options([with_security(TikvSecurity {
            cluster_ssl_ca: "/nonexistent/custom-ca.pem".to_owned(),
            ..Default::default()
        })]);
        let err = driver
            .open_with_options("tikv://127.0.0.1:2379?keyspaceName=tenant_x", Vec::new())
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("keyspace"), "{err}");

        // Overridden driver security is preserved when open(path) runs setDefaultAndOptions.
        let err = driver.open("tikv://127.0.0.1:2379").await.err().unwrap();
        assert!(
            err.to_string().contains("could not read ca certificate"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn etcd_addrs_parses_members_and_retries_backoff() {
        let _guard = TEST_MC_LOCK.lock().await;
        // Exercise `backoff` & URL parsing without real sockets by constructing a client against
        // a mock gRPC PD server.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_addr = listener.local_addr().unwrap().to_string();
        let pd_addr_srv = pd_addr.clone();
        let srv = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let io = TokioIo::new(stream);
                let pd_addr_srv = pd_addr_srv.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let pd_addr_srv = pd_addr_srv.clone();
                        async move {
                            let path = req.uri().path().to_owned();
                            let _ = req.into_body().collect().await;
                            let body = if path == "/pdpb.PD/GetMembers" {
                                let m = pdpb::Member {
                                    member_id: 1,
                                    client_urls: vec![format!("http://{pd_addr_srv}")],
                                    ..Default::default()
                                };
                                pdpb::GetMembersResponse {
                                    header: Some(pdpb::ResponseHeader {
                                        cluster_id: 777_001,
                                        ..Default::default()
                                    }),
                                    members: vec![m.clone()],
                                    leader: Some(m),
                                    ..Default::default()
                                }
                                .encode_to_vec()
                            } else {
                                Vec::new()
                            };
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                            let mut resp = Response::new(TestBody {
                                chunks: vec![frame_msg(&body)],
                                trailers: Some(trailers),
                            });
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
        });

        let uri = format!("tikv://{pd_addr}?disableGC=true");
        let driver = TiKVDriver::new().with_options([
            with_control_handle(tokio::runtime::Handle::current()),
            with_tikv_connections(2),
            with_shared_safe_point(Arc::new(SafePointCache::new())),
        ]);

        let s1 = driver.open(&uri).await.unwrap();
        assert_eq!(s1.uuid(), "tikv-777001");
        let s2 = driver.open(&uri).await.unwrap();
        assert!(
            Arc::ptr_eq(&s1, &s2),
            "MC cache should reuse same cluster store"
        );

        let ebd = s1.as_etcd_backend().expect("TikvStore exposes EtcdBackend");
        let discovered = ebd.etcd_addrs().await.unwrap();
        assert_eq!(discovered, vec![pd_addr.clone()]);
        assert!(ebd.tls_config().is_none());

        s1.close().unwrap();
        let s3 = driver.open(&uri).await.unwrap();
        assert!(
            !Arc::ptr_eq(&s1, &s3),
            "close must remove entry from MC cache"
        );
        s3.close().unwrap();

        // Now verify `TikvStore::etcd_addrs` retry + malformed URL error logging.
        let client = TransactionClient::new_with_config(
            vec![pd_addr.clone()],
            tikv_client::Config::default(),
        )
        .await
        .unwrap();
        let sp = Arc::new(SafePointCache::new());
        sp.update(0, Instant::now());
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_cb = Arc::clone(&attempts);
        let mut custom_store = TikvStore::build_internal(
            Arc::new(client),
            None,
            sp,
            Some(vec![pd_addr.clone()]),
            None,
            true,
        )
        .unwrap();
        custom_store.pd_members_fetcher = Arc::new(move |_, _| {
            let n = attempts_cb.fetch_add(1, Ordering::SeqCst) + 1;
            Box::pin(async move {
                if n == 1 {
                    return Err(errors::new("transient pd error"));
                }
                Ok(vec![pdpb::Member {
                    client_urls: vec!["http://127.0.0.1:2379".to_owned()],
                    ..Default::default()
                }])
            })
        });
        assert_eq!(
            custom_store.etcd_addrs().await.unwrap(),
            vec!["127.0.0.1:2379"]
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 2);

        custom_store.pd_members_fetcher = Arc::new(|_, _| {
            Box::pin(async {
                Ok(vec![pdpb::Member {
                    client_urls: vec!["http://[::1".to_owned()],
                    ..Default::default()
                }])
            })
        });
        assert!(custom_store.etcd_addrs().await.is_err());
        custom_store.close().unwrap();

        srv.abort();
    }

    #[tokio::test]
    async fn toml_tikv_client_config_plumbing_reaches_tikv_client_config() {
        let _guard = TEST_MC_LOCK.lock().await;

        struct RestoreGlobalConfig(Arc<tidb_base::config::Config>);
        impl Drop for RestoreGlobalConfig {
            fn drop(&mut self) {
                tidb_base::config::store_global_config(Arc::clone(&self.0));
            }
        }
        let _restore = RestoreGlobalConfig(tidb_base::config::get_global_config_arc());

        // 1. Defaults from TiDB new_config() match client-rust BatchConfig::default() + 4 conns
        //    and HTTP/2 keepalive defaults (10s / 3s).
        tidb_base::config::store_global_config(Arc::new(tidb_base::config::new_config()));
        let mut default_driver = TiKVDriver::new();
        default_driver.set_default_and_options(Vec::new());
        let default_cfg = default_driver.build_tikv_client_config();
        assert_eq!(default_cfg.batch, tikv_client::BatchConfig::default());
        assert_eq!(default_cfg.grpc_connection_count, 4);
        assert_eq!(default_cfg.timeout, Duration::from_secs(3));
        assert_eq!(
            default_cfg.tikv_dial_timeout,
            Some(tikv_client::DEFAULT_TIKV_DIAL_TIMEOUT)
        );
        assert_eq!(
            default_cfg.resolved_tikv_dial_timeout(),
            Duration::from_secs(5)
        );
        assert_eq!(default_cfg.grpc_keepalive_time, Duration::from_secs(10));
        assert_eq!(default_cfg.grpc_keepalive_timeout, Duration::from_secs(3));
        assert_eq!(default_cfg.ca_path, None);
        assert_eq!(default_cfg.cert_path, None);
        assert_eq!(default_cfg.key_path, None);

        // 2. Real TiDB TOML [tikv-client] + [security] overrides reach tikv_client::Config verbatim.
        let toml_src = br#"
[pd-client]
pd-server-timeout = 7

[security]
cluster-ssl-ca = "/etc/tidb/ca.pem"

[tikv-client]
grpc-connection-count = 8
grpc-keepalive-time = 25
grpc-keepalive-timeout = 0.2
max-batch-size = 64
batch-policy = "positive"
max-batch-wait-time = "2ms"
batch-wait-size = 16
overload-threshold = 350
max-concurrency-request-limit = 4096
"#;
        let mut parsed = tidb_base::config::new_config();
        parsed.load_data("test-tikv-client.toml", toml_src).unwrap();
        parsed.valid().unwrap();
        tidb_base::config::store_global_config(Arc::new(parsed));

        let mut driver = TiKVDriver::new();
        driver.set_default_and_options(Vec::new());
        let built = driver.build_tikv_client_config();
        assert_eq!(built.timeout, Duration::from_secs(7));
        assert_eq!(
            built.tikv_dial_timeout,
            Some(tikv_client::DEFAULT_TIKV_DIAL_TIMEOUT)
        );
        assert_eq!(built.resolved_tikv_dial_timeout(), Duration::from_secs(5));
        assert_eq!(built.grpc_connection_count, 8);
        assert_eq!(built.grpc_keepalive_time, Duration::from_secs(25));
        assert_eq!(built.grpc_keepalive_timeout, Duration::from_millis(200));
        assert_eq!(
            built.ca_path,
            Some(std::path::PathBuf::from("/etc/tidb/ca.pem"))
        );
        assert_eq!(built.cert_path, None);
        assert_eq!(built.key_path, None);
        assert_eq!(built.batch.max_batch_size, 64);
        assert_eq!(built.batch.batch_policy, "positive");
        assert_eq!(built.batch.max_batch_wait_time, Duration::from_millis(2));
        assert_eq!(built.batch.batch_wait_size, 16);
        assert_eq!(built.batch.overload_threshold, 350);
        assert_eq!(built.batch.max_concurrency_request_limit, 4096);

        // 3. ctrl_kv reuse pattern: from_global_defaults_with_options + with_tikv_connections(1)
        //    preserves cluster TLS, batch, keepalive, and pd-server-timeout with 1 connection.
        let ctrl_cfg = TiKVDriver::from_global_defaults_with_options([
            with_security(TikvSecurity {
                cluster_ssl_ca: "/etc/tidb/ca.pem".to_owned(),
                cluster_ssl_cert: "/etc/tidb/cert.pem".to_owned(),
                cluster_ssl_key: "/etc/tidb/key.pem".to_owned(),
                cluster_verify_cn: None,
            }),
            with_tikv_connections(1),
        ])
        .build_tikv_client_config();
        assert_eq!(ctrl_cfg.grpc_connection_count, 1);
        assert_eq!(ctrl_cfg.timeout, Duration::from_secs(7));
        assert_eq!(
            ctrl_cfg.tikv_dial_timeout,
            Some(tikv_client::DEFAULT_TIKV_DIAL_TIMEOUT)
        );
        assert_eq!(
            ctrl_cfg.resolved_tikv_dial_timeout(),
            Duration::from_secs(5)
        );
        assert_eq!(ctrl_cfg.grpc_keepalive_time, Duration::from_secs(25));
        assert_eq!(ctrl_cfg.grpc_keepalive_timeout, Duration::from_millis(200));
        assert_eq!(ctrl_cfg.batch, built.batch);
        assert_eq!(
            ctrl_cfg.ca_path,
            Some(std::path::PathBuf::from("/etc/tidb/ca.pem"))
        );
        assert_eq!(
            ctrl_cfg.cert_path,
            Some(std::path::PathBuf::from("/etc/tidb/cert.pem"))
        );
        assert_eq!(
            ctrl_cfg.key_path,
            Some(std::path::PathBuf::from("/etc/tidb/key.pem"))
        );

        // Partial TLS credentials propagate into tikv_client::Config (never downgraded).
        let partial_cfg =
            TiKVDriver::from_global_defaults_with_options([with_security(TikvSecurity {
                cluster_ssl_ca: "/etc/tidb/ca.pem".to_owned(),
                cluster_ssl_cert: "/etc/tidb/cert.pem".to_owned(),
                cluster_ssl_key: String::new(),
                cluster_verify_cn: None,
            })])
            .build_tikv_client_config();
        assert_eq!(
            partial_cfg.ca_path,
            Some(std::path::PathBuf::from("/etc/tidb/ca.pem"))
        );
        assert_eq!(
            partial_cfg.cert_path,
            Some(std::path::PathBuf::from("/etc/tidb/cert.pem"))
        );
        assert_eq!(partial_cfg.key_path, None);

        // 4. grpc-keepalive-time = 0 clamps to 10s (matching grpc-go WithKeepaliveParams),
        //    and max-batch-size = 0 (unary RPC mode) + integer nanosecond max-batch-wait-time.
        let unary_toml = br#"
[tikv-client]
grpc-keepalive-time = 0
max-batch-size = 0
max-batch-wait-time = 500000
"#;
        let mut parsed_unary = tidb_base::config::new_config();
        parsed_unary
            .load_data("test-tikv-unary.toml", unary_toml)
            .unwrap();
        parsed_unary.valid().unwrap();
        tidb_base::config::store_global_config(Arc::new(parsed_unary));

        let mut unary_driver = TiKVDriver::new();
        unary_driver.set_default_and_options(Vec::new());
        let built_unary = unary_driver.build_tikv_client_config();
        assert_eq!(built_unary.grpc_keepalive_time, Duration::from_secs(10));
        assert_eq!(built_unary.batch.max_batch_size, 0);
        assert_eq!(
            built_unary.batch.max_batch_wait_time,
            Duration::from_micros(500)
        );
    }

    #[tokio::test]
    async fn csd5_get_lock_waits_queries_cached_stores_serially_and_skips_errors() {
        use std::sync::Mutex;
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreMeta,
        };

        struct MockLockWaitDiag {
            stores: Vec<DiagStoreMeta>,
            seen: Mutex<Vec<(String, Duration)>>,
        }

        impl DiagStorage for MockLockWaitDiag {
            fn get_all_stores<'a>(&'a self, _: bool) -> KvFuture<'a, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_cached_tikv_stores<'a>(&'a self) -> KvFuture<'a, Vec<DiagStoreMeta>> {
                let s = self.stores.clone();
                Box::pin(async move { Ok(s) })
            }
            fn get_store<'a>(&'a self, _: u64) -> KvFuture<'a, DiagStoreMeta> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_region_by_id<'a>(&'a self, _: u64) -> KvFuture<'a, Option<DiagRegionInfo>> {
                Box::pin(async { Ok(None) })
            }
            fn get_members<'a>(&'a self) -> KvFuture<'a, DiagPdMembers> {
                Box::pin(async { Ok(DiagPdMembers::default()) })
            }
            fn pd_http_urls<'a>(&'a self) -> KvFuture<'a, Vec<String>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn pd_http_get<'a>(
                &'a self,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn list_resource_groups<'a>(&'a self) -> KvFuture<'a, Vec<DiagResourceGroup>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_lock_wait_info<'a>(
                &'a self,
                store_addr: &'a str,
                timeout: Duration,
            ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                self.seen
                    .lock()
                    .unwrap()
                    .push((store_addr.to_owned(), timeout));
                let addr = store_addr.to_owned();
                Box::pin(async move {
                    match addr.as_str() {
                        "127.0.0.1:20160" => Ok(vec![DiagLockWaitEntry {
                            txn: 10,
                            wait_for_txn: 20,
                            key_hash: 1,
                            key: b"k1".to_vec(),
                            resource_group_tag: Vec::new(),
                            wait_time: 0,
                        }]),
                        "127.0.0.1:20161" => Err(tidb_base::errors::new("store unreachable")),
                        "127.0.0.1:20162" => Ok(vec![DiagLockWaitEntry {
                            txn: 30,
                            wait_for_txn: 40,
                            key_hash: 2,
                            key: b"k2".to_vec(),
                            resource_group_tag: Vec::new(),
                            wait_time: 0,
                        }]),
                        _ => Ok(Vec::new()),
                    }
                })
            }
            fn get_ti_flash_system_table<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: Duration,
            ) -> KvFuture<'a, Vec<u8>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn fetch_server_info<'a>(
                &'a self,
                _: &'a str,
                _: i32,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn search_log<'a>(
                &'a self,
                _: &'a str,
                _: DiagSearchLogRequest,
            ) -> KvFuture<'a, DiagLogStream> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
        }

        let mock = MockLockWaitDiag {
            stores: vec![
                DiagStoreMeta {
                    id: 1,
                    address: "127.0.0.1:20160".to_owned(),
                    ..DiagStoreMeta::default()
                },
                DiagStoreMeta {
                    id: 2,
                    address: "127.0.0.1:20161".to_owned(),
                    ..DiagStoreMeta::default()
                },
                DiagStoreMeta {
                    id: 3,
                    address: "127.0.0.1:20162".to_owned(),
                    ..DiagStoreMeta::default()
                },
            ],
            seen: Mutex::new(Vec::new()),
        };

        let waits = collect_lock_waits_from_diag(&mock).await.unwrap();
        assert_eq!(waits.len(), 2);
        assert_eq!(waits[0].txn, 10);
        assert_eq!(waits[1].txn, 30);
        let seen = mock.seen.lock().unwrap();
        assert_eq!(seen.len(), 3);
        assert!(seen.iter().all(|(_, t)| *t == Duration::from_secs(30)));
    }

    #[tokio::test]
    async fn fetch_pd_members_grpc_formats_grpc_error_like_go() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_addr = listener.local_addr().unwrap().to_string();
        let srv = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let io = TokioIo::new(stream);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        let _ = req.into_body().collect().await;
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
                        Ok::<_, Infallible>(resp)
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .http2_only()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let err = fetch_pd_members_grpc(&[pd_addr], None).await.unwrap_err();
        srv.abort();
        assert_eq!(
            err.to_string(),
            "rpc error: code = Unknown desc = empty log file location configuration"
        );

        // Closed port -> Go Unavailable dial error format.
        let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed_listener.local_addr().unwrap().to_string();
        drop(closed_listener);
        let closed_err = fetch_pd_members_grpc(std::slice::from_ref(&closed_addr), None)
            .await
            .unwrap_err();
        assert_eq!(
            closed_err.to_string(),
            format!(
                "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp {closed_addr}: connect: connection refused\""
            )
        );
    }
}
