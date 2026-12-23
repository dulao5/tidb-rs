//! go-file: pkg/domain/infosync/info.go
//! go-file: pkg/domain/infosync/label_manager.go
//!
//! Node-side `InfoSyncer` port (D06.5 Part 2b, spec §2.2):
//! - `/tidb/server/info/<ddl_id>` registration (`ServerInfo`, 90s session lease, dynamic
//!   `server_id_getter`, ADR 0005 `disable_rpc`, and D1 `"role": "read-only"` label);
//! - `/topology/tidb/<ip>:<listening_port>/{info,ttl}` topology registration (default enabled
//!   per D1 unless `skip_register_to_dashboard = true`, `info` without lease, `ttl` with 45s
//!   lease refreshed every 30s);
//! - `GetAllServerInfo` / `GetServerInfoByID` / `getInfo` (5 retries x 1s timeout, 200ms sleep
//!   on etcd transport errors; immediate error on JSON unmarshal failure) + `tidb_kv::ServerInfoProvider`;
//! - `UpdateServerLabel` (preserves `"role": "read-only"`, skips etcd PUT on no-op, updates
//!   in-memory `DynamicServerInfo` only after etcd PUT succeeds, and refreshes topology `/info`);
//! - 4-way `ReportMinStartTS` (processlist + cursor + internal sessions + `InfoCache` recent TS
//!   + `tidb_kv::txn::get_min_inner_txn_start_ts`, bounded by `tidb_gc_max_wait_time`);
//! - Cached zero-blocking `GetDDLOwnerFn` backed by `/tidb/ddl/fg/owner` watch (`N3 M-BLOCK`);
//! - Cluster discovery helpers (`GetPrometheusAddr`, `GetTiProxyServerInfo`, `GetTiCDCServerInfo`)
//!   and `pdResponseHandler`.

// Keep Go package-level constant names (M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[cfg(feature = "etcd")]
use etcd_client::{GetOptions, PutOptions, SortOrder, SortTarget};
use futures::future::BoxFuture;
use parking_lot::RwLock;
use serde::{Deserialize, Deserializer, Serialize};
use tidb_base::dbterror::ClassDomain;
use tidb_base::errno::{
    ErrHTTPServiceError as ErrCodeHTTPServiceError,
    ErrPrometheusAddrIsNotSet as ErrCodePrometheusAddrIsNotSet,
};
use tidb_base::errors::{self, Error};
use tidb_base::gofmt::Arg;
use tidb_base::gostd::net as gonet;
use tidb_base::incompatible_metadata::DedupLogSet;
use tidb_kv::kv::{KvFuture, Storage};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_kv::{ServerInfoProvider, TiDBServerEndpoint};
use tidb_sessionctx::session_mgr::{InternalSession, SessionManager};
use tidb_sessionctx::variable::tidb_vars::GCMaxWaitTime;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, watch};

// ---------------------------------------------------------------------------
// Excluded Go functions in pkg/domain/infosync/info.go (43 total = 17 DEF.MPP + 6 test + 20 X)
// ---------------------------------------------------------------------------
// go-exception: DEF.MPP InfoSyncer.initTiFlashReplicaManager (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP DeleteTiFlashTableSyncProgress (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP MustGetTiFlashProgress (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP SyncTiFlashTableSchema (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP CalculateTiFlashProgress (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP UpdateTiFlashProgressCache (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP GetTiFlashProgressFromCache (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP CleanTiFlashProgressCache (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP SetTiFlashGroupConfig (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP SetTiFlashPlacementRule (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP DeleteTiFlashPlacementRules (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP GetTiFlashGroupRules (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP GetTiFlashRegionCountFromPD (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP GetTiFlashStoresStat (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP CloseTiFlashManager (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP ConfigureTiFlashPDForTable (TiFlash MPP is out of scope, spec §1.2)
// go-exception: DEF.MPP ConfigureTiFlashPDForPartitions (TiFlash MPP is out of scope, spec §1.2)
// go-exception: X SetPDHttpCliForTest (test-only hook in Go, spec §1.2)
// go-exception: X GetMockTiFlash (test-only TiFlash mock hook in Go, spec §1.2)
// go-exception: X SetMockTiFlash (test-only TiFlash mock hook in Go, spec §1.2)
// go-exception: X ContainsInternalSessionForTest (test-only helper in Go, spec §1.2)
// go-exception: X SetEtcdClient (test-only etcd client swapper in Go, spec §1.2)
// go-exception: X GetEtcdClient (test-only etcd client getter in Go, spec §1.2)
// go-exception: X InfoSyncer.initLabelRuleManager (PD label rule write manager, spec §1.2)
// go-exception: X InfoSyncer.initPlacementManager (PD placement rule write manager, spec §1.2)
// go-exception: X InfoSyncer.initResourceManagerClient (PD resource group write manager, spec §1.2)
// go-exception: X InfoSyncer.initScheduleManager (PD schedule config write manager, spec §1.2)
// go-exception: X GetAllRuleBundles (PD placement rule RPC, spec §1.2)
// go-exception: X GetRuleBundle (PD placement rule RPC, spec §1.2)
// go-exception: X PutRuleBundles (PD placement rule write RPC, spec §1.2)
// go-exception: X PutRuleBundlesWithRetry (PD placement rule write RPC, spec §1.2)
// go-exception: X PutRuleBundlesWithDefaultRetry (PD placement rule write RPC, spec §1.2)
// go-exception: X GetResourceGroup (PD resource group admin RPC, spec §1.2)
// go-exception: X ListResourceGroups (PD resource group admin RPC, spec §1.2)
// go-exception: X AddResourceGroup (PD resource group write RPC, spec §1.2)
// go-exception: X ModifyResourceGroup (PD resource group write RPC, spec §1.2)
// go-exception: X DeleteResourceGroup (PD resource group write RPC, spec §1.2)
// go-exception: X PutLabelRule (PD label rule write RPC, spec §1.2)
// go-exception: X UpdateLabelRules (PD label rule write RPC, spec §1.2)
// go-exception: X GetAllLabelRules (PD label rule global wrapper; I_S.ATTRIBUTES uses PDLabelManager.GetAllLabelRules in infoschema_reader.rs, spec §1.2)
// go-exception: X GetLabelRules (PD label rule admin RPC, spec §1.2)
// go-exception: X GetPDScheduleConfig (PD schedule config admin RPC, spec §1.2)
// go-exception: X SetPDScheduleConfig (PD schedule config write RPC, spec §1.2)

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// ServerInformationPath stores server information such as IP, port and labels.
pub const ServerInformationPath: &str = "/tidb/server/info";
/// ServerMinStartTSPath stores the server min start timestamp.
pub const ServerMinStartTSPath: &str = "/tidb/server/minstartts";
/// TiFlashTableSyncProgressPath stores the tiflash table replica sync progress.
pub const TiFlashTableSyncProgressPath: &str = "/tiflash/table/sync";
/// keyOpDefaultRetryCnt is the default retry count for etcd operations.
pub const keyOpDefaultRetryCnt: usize = 5;
/// keyOpDefaultTimeout is the default timeout for etcd operations.
pub const keyOpDefaultTimeout: Duration = Duration::from_secs(1);
/// ReportInterval is the interval of infoSyncerKeeper reporting min startTS.
pub const ReportInterval: Duration = Duration::from_secs(30);
/// TopologyInformationPath is the etcd prefix for storing TiDB topology info.
pub const TopologyInformationPath: &str = "/topology/tidb";
/// TopologySessionTTL is the etcd session TTL in seconds for topology aliveness.
pub const TopologySessionTTL: i64 = 45;
/// TopologyTimeToRefresh is the interval to refresh topology `/ttl`.
pub const TopologyTimeToRefresh: Duration = Duration::from_secs(30);
/// TopologyPrometheus is the etcd key for Prometheus topology info.
pub const TopologyPrometheus: &str = "/topology/prometheus";
/// TopologyTiProxy is the etcd prefix for TiProxy topology info.
pub const TopologyTiProxy: &str = "/topology/tiproxy";
/// infoSuffix is the suffix of TiDB/TiProxy topology info keys.
pub const infoSuffix: &str = "/info";
/// TopologyTiCDC is the etcd prefix for TiCDC topology info.
pub const TopologyTiCDC: &str = "/topology/ticdc";
/// TablePrometheusCacheExpiry is the expiry time for the Prometheus address cache.
pub const TablePrometheusCacheExpiry: Duration = Duration::from_secs(10);
/// RequestRetryInterval is the sleep time before next retry for HTTP/etcd retries.
pub const RequestRetryInterval: Duration = Duration::from_millis(200);
/// RequestPDMaxRetry is the max retry count for PD requests.
pub const RequestPDMaxRetry: usize = 3;

/// Default etcd session TTL in seconds (Go `pkg/ddl/util/util.go:67`).
pub const SESSION_TTL: i64 = 90;
/// Default timeout for `PutKVToEtcd` / `getOwnerInfo` (Go `pkg/ddl/util/util.go:54`).
pub const DDL_KEY_OP_DEFAULT_TIMEOUT: Duration = Duration::from_secs(2);
/// Retry interval for `PutKVToEtcd` / `getOwnerInfo` (Go `pkg/ddl/util/util.go:56`).
pub const DDL_KEY_OP_RETRY_INTERVAL: Duration = Duration::from_millis(30);
/// Retry interval for `util.NewSession` (Go `pkg/util/etcd.go:35`).
pub const NEW_SESSION_RETRY_INTERVAL: Duration = Duration::from_millis(200);
/// Log throttle period in failed attempts for `util.NewSession` (`3s / 200ms = 15`,
/// Go `pkg/util/etcd.go:36`).
pub const NEW_SESSION_LOG_INTERVAL_CNT: usize = 15;
/// Default retry count for creating an etcd session (Go `util.NewSessionDefaultRetryCnt`).
pub const NEW_SESSION_DEFAULT_RETRY_CNT: usize = 3;
/// Etcd prefix for DDL foreground owner election (Go `ddl.DDLOwnerKey`).
pub const DDL_OWNER_KEY: &str = "/tidb/ddl/fg/owner";
/// Etcd key for cluster global server state (Go `ddl/util.ServerGlobalState`).
pub const GLOBAL_SERVER_STATE_KEY: &str = "/tidb/server/global_state";
/// Normal running cluster state (Go `serverstate.StateNormalRunning`).
pub const STATE_NORMAL_RUNNING: &str = "";
/// Upgrading cluster state (Go `serverstate.StateUpgrading`).
pub const STATE_UPGRADING: &str = "upgrading";
/// PD HTTP endpoint path for cluster config (Go `pdhttp.Config`).
const PD_HTTP_CONFIG_PATH: &str = "/pd/api/v1/config";

/// Mandatory label key identifying a read-only `tidb-rs` node (owner decision `D1`).
pub const READ_ONLY_LABEL_KEY: &str = "role";
/// Mandatory label value identifying a read-only `tidb-rs` node (owner decision `D1`).
pub const READ_ONLY_LABEL_VALUE: &str = "read-only";

/// MySQL compatibility version prefix (`8.0.11`).
pub const MYSQL_VERSION: &str = "8.0.11";
/// Compile-time TiDB release version (`v8.5.8+tidb-rs.<short>`, ruling R35).
pub const TIDB_RELEASE: &str = tidb_log::DEFAULT_RELEASE_VERSION;
/// Compile-time git commit hash (or `"None"`).
pub const GIT_HASH: &str = tidb_log::TIDB_GIT_HASH;

/// `ErrPrometheusAddrIsNotSet`: Prometheus address is not set in PD and etcd.
// glue: Go ErrPrometheusAddrIsNotSet prototype
pub fn err_prometheus_addr_is_not_set() -> Error {
    ClassDomain.new_std(ErrCodePrometheusAddrIsNotSet)
}

/// `ErrHTTPServiceError.FastGen("%s", bodyBytes)`.
// glue: Go ErrHTTPServiceError prototype formatting
pub fn err_http_service_error(body: &str) -> Error {
    ClassDomain
        .new_std(ErrCodeHTTPServiceError)
        .fast_gen("%s", vec![Arg::from(body.to_owned())])
}

/// Ensures `"role": "read-only"` is present in `labels` (owner decision `D1`).
// glue: D1 read-only label invariant
pub fn enforce_read_only_label(labels: &mut BTreeMap<String, String>) {
    labels.insert(
        READ_ONLY_LABEL_KEY.to_owned(),
        READ_ONLY_LABEL_VALUE.to_owned(),
    );
}

/// Formats `8.0.11-TiDB-<TIDB_RS_RELEASE_VERSION>` (ruling R35).
// glue: R35 SemVer server version formatting
pub fn version_string() -> String {
    tidb_log::default_server_version()
}

/// Generates a fresh random UUIDv4 DDL ID, matching Go's `ownerManager`.
// glue: UUIDv4 ddl_id generator
pub fn new_ddl_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Formats `host` and `port` with IPv6 brackets when `host` contains `:` (`net.JoinHostPort`).
// glue: IPv6-safe host:port formatting
pub fn join_host_port(host: &str, port: u32) -> String {
    let trimmed = host.trim_matches(|c| c == '[' || c == ']');
    if trimmed.contains(':') {
        format!("[{trimmed}]:{port}")
    } else {
        format!("{trimmed}:{port}")
    }
}

/// Deserializes a JSON object or `null` into a `BTreeMap<String, String>` (Go `nil` map encodes
/// as `null`, empty non-nil map encodes as `{}`).
// glue: serde helper accepting JSON null for Go map[string]string
fn deserialize_labels_map<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    let opt = Option::<BTreeMap<String, String>>::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

// ---------------------------------------------------------------------------
// Data types
// ---------------------------------------------------------------------------

/// Dynamic getter returning the node's current `server_id`.
pub type ServerIdGetter = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Optional extra active `start_ts` source merged into `ReportMinStartTS` (for PoC
/// `MinStartTsTracker` during transition).
pub type ExtraMinStartTsFn = Arc<dyn Fn() -> Vec<u64> + Send + Sync>;

/// Zero-blocking cached DDL owner server ID lookup (`crates/executor/src/table_reader.rs`).
pub type GetDDLOwnerFn = Arc<dyn Fn(&tidb_kv::Context) -> Result<u64, Error> + Send + Sync>;

/// Async HTTP GET callback returning the response body for a URL (used by `getPrometheusAddr`).
pub type HttpGetFn = Arc<dyn Fn(String) -> BoxFuture<'static, Result<String, Error>> + Send + Sync>;

/// Narrow interface for `InfoCache::get_and_reset_recent_info_schema_ts` (`info.go:241`).
pub trait InfoSchemaMinTs: Send + Sync {
    /// Returns the minimal recent InfoSchema TS and resets it to `now`.
    // glue: infosync.infoschemaMinTS.GetAndResetRecentInfoSchemaTS
    fn get_and_reset_recent_info_schema_ts(&self, now: u64) -> u64;
}

impl InfoSchemaMinTs for tidb_infoschema::InfoCache {
    // glue: InfoCache implements InfoSchemaMinTs
    fn get_and_reset_recent_info_schema_ts(&self, now: u64) -> u64 {
        tidb_infoschema::InfoCache::get_and_reset_recent_info_schema_ts(self, now)
    }
}

/// ServerVersionInfo is the server version and `git_hash`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerVersionInfo {
    pub version: String,
    pub git_hash: String,
}

/// DynamicServerInfo represents the mutable portion of `ServerInfo` while TiDB is running.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DynamicServerInfo {
    #[serde(default, deserialize_with = "deserialize_labels_map")]
    pub labels: BTreeMap<String, String>,
}

impl DynamicServerInfo {
    /// Clones `DynamicServerInfo` (deep copy of labels).
    // go: DynamicServerInfo.clone L1
    pub fn clone_dynamic(&self) -> Self {
        Self {
            labels: self.labels.clone(),
        }
    }
}

/// Go `ServerInfo` JSON wire format (embedded `StaticServerInfo{ServerVersionInfo, ...}`, then
/// `DynamicServerInfo`, followed by ADR 0005 `disable_rpc`).
#[derive(Default, Serialize, Deserialize)]
pub struct ServerInfo {
    pub version: String,
    pub git_hash: String,
    pub ddl_id: String,
    pub ip: String,
    pub listening_port: u32,
    pub status_port: u32,
    pub lease: String,
    pub start_timestamp: i64,
    pub server_id: u64,
    #[serde(default, deserialize_with = "deserialize_labels_map")]
    pub labels: BTreeMap<String, String>,
    /// ADR 0005 extension (not in Go v8.5.8): true when status-port gRPC is disabled.
    #[serde(default)]
    pub disable_rpc: bool,
    /// Dynamic getter invoked by [`ServerInfo::marshal`] to always serialize the latest `server_id`.
    #[serde(skip)]
    pub server_id_getter: Option<ServerIdGetter>,
}

impl Clone for ServerInfo {
    // glue: Clone delegates to ServerInfo.clone
    fn clone(&self) -> Self {
        self.clone_info()
    }
}

impl fmt::Debug for ServerInfo {
    // glue: Debug ignoring non-Debug ServerIdGetter closure
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerInfo")
            .field("version", &self.version)
            .field("git_hash", &self.git_hash)
            .field("ddl_id", &self.ddl_id)
            .field("ip", &self.ip)
            .field("listening_port", &self.listening_port)
            .field("status_port", &self.status_port)
            .field("lease", &self.lease)
            .field("start_timestamp", &self.start_timestamp)
            .field("server_id", &self.server_id)
            .field("labels", &self.labels)
            .field("disable_rpc", &self.disable_rpc)
            .finish()
    }
}

impl PartialEq for ServerInfo {
    // glue: structural equality over serialized fields
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
            && self.git_hash == other.git_hash
            && self.ddl_id == other.ddl_id
            && self.ip == other.ip
            && self.listening_port == other.listening_port
            && self.status_port == other.status_port
            && self.lease == other.lease
            && self.start_timestamp == other.start_timestamp
            && self.server_id == other.server_id
            && self.labels == other.labels
            && self.disable_rpc == other.disable_rpc
    }
}

impl Eq for ServerInfo {}

impl ServerInfo {
    /// Constructs a local `ServerInfo` with R35 version, UUIDv4 `ddl_id`, `"role": "read-only"`,
    /// and `disable_rpc = true` by default (override via [`Self::with_disable_rpc`]).
    // glue: local ServerInfo constructor shared with poc-domain
    pub fn new(ip: String, listening_port: u32, status_port: u32) -> Self {
        let start_timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let mut labels = BTreeMap::new();
        enforce_read_only_label(&mut labels);
        Self {
            version: version_string(),
            git_hash: GIT_HASH.to_owned(),
            ddl_id: new_ddl_id(),
            ip,
            listening_port,
            status_port,
            // Match Go TiDB v8.5.8 DefSchemaLease (45s; owner decision 2026-12-02, D06.5 D5).
            lease: "45s".to_owned(),
            start_timestamp,
            server_id: 0,
            labels,
            disable_rpc: true,
            server_id_getter: None,
        }
    }

    /// Overrides the advertised schema lease duration string (e.g. `"15s"`, `"45s"`).
    // glue: builder helper for ServerInfo.lease
    pub fn with_lease(mut self, lease: String) -> Self {
        self.lease = lease;
        self
    }

    /// Overrides the advertised MySQL/TiDB version string.
    // glue: builder helper for ServerInfo.version
    pub fn with_version(mut self, version: String) -> Self {
        self.version = version;
        self
    }

    /// Overrides `server_id` advertised in `/tidb/server/info/<ddl_id>`.
    // glue: builder helper for ServerInfo.server_id
    pub fn with_server_id(mut self, server_id: u64) -> Self {
        self.server_id = server_id;
        self.server_id_getter = Some(Arc::new(move || server_id));
        self
    }

    /// Controls `disable_rpc` (`false` when the status-port gRPC service is active).
    // glue: builder helper for ServerInfo.disable_rpc
    pub fn with_disable_rpc(mut self, disable_rpc: bool) -> Self {
        self.disable_rpc = disable_rpc;
        self
    }

    /// Merges user-configured labels while enforcing `"role": "read-only"` (`D1`).
    // glue: builder helper for ServerInfo.labels with D1 role=read-only preservation
    pub fn with_labels(mut self, labels: BTreeMap<String, String>) -> Self {
        for (k, v) in labels {
            if k != READ_ONLY_LABEL_KEY {
                self.labels.insert(k, v);
            }
        }
        enforce_read_only_label(&mut self.labels);
        self
    }

    /// Returns the live `server_id` from `server_id_getter` if present, else `self.server_id`.
    // glue: Go info.ServerIDGetter() helper
    pub fn current_server_id(&self) -> u64 {
        match &self.server_id_getter {
            Some(getter) => getter(),
            None => self.server_id,
        }
    }

    /// Returns the HTTP/2 status-port base URL (`http://ip:status_port`) when RPC is enabled.
    // glue: status-port gRPC base URL helper for remote KILL / cluster RPC
    pub fn rpc_base_url(&self) -> Option<String> {
        if self.disable_rpc || self.status_port == 0 || self.ip.is_empty() {
            return None;
        }
        Some(format!(
            "http://{}",
            join_host_port(&self.ip, self.status_port)
        ))
    }

    /// Returns the etcd key (`/tidb/server/info/<ddl_id>`).
    // glue: etcd key path helper for ServerInfo
    pub fn key(&self) -> String {
        format!("{ServerInformationPath}/{}", self.ddl_id)
    }

    /// Serializes `ServerInfo` to a JSON string (refreshing `server_id` from `server_id_getter`
    /// when set).
    // glue: JSON string helper for ServerInfo
    pub fn to_json(&self) -> String {
        let mut copy = self.clone_info();
        let bytes = copy.marshal().expect("ServerInfo serializes");
        String::from_utf8(bytes).expect("JSON is valid UTF-8")
    }

    /// Clones `ServerInfo`, deep-cloning `DynamicServerInfo`.
    // go: ServerInfo.clone L1
    pub fn clone_info(&self) -> Self {
        let dyn_info = DynamicServerInfo {
            labels: self.labels.clone(),
        }
        .clone_dynamic();
        Self {
            version: self.version.clone(),
            git_hash: self.git_hash.clone(),
            ddl_id: self.ddl_id.clone(),
            ip: self.ip.clone(),
            listening_port: self.listening_port,
            status_port: self.status_port,
            lease: self.lease.clone(),
            start_timestamp: self.start_timestamp,
            server_id: self.server_id,
            labels: dyn_info.labels,
            disable_rpc: self.disable_rpc,
            server_id_getter: self.server_id_getter.as_ref().map(Arc::clone),
        }
    }

    /// Marshals `ServerInfo` into JSON bytes, refreshing `server_id` from `server_id_getter`.
    ///
    /// Note: `serde_json` does not apply Go `encoding/json`'s default HTML escaping for `<`, `>`,
    /// `&`, U+2028, or U+2029; standard JSON parsers (including Go `json.Unmarshal`) decode both
    /// identically, and standard `ServerInfo`/`TopologyInfo` fields do not contain those characters.
    // go: ServerInfo.Marshal L1
    pub fn marshal(&mut self) -> Result<Vec<u8>, Error> {
        if let Some(getter) = &self.server_id_getter {
            self.server_id = getter();
        }
        serde_json::to_vec(self).map_err(|e| errors::new(e.to_string()))
    }

    /// Unmarshals `ServerInfo` from JSON bytes and wires `server_id_getter` to return the decoded
    /// `server_id`.
    // go: ServerInfo.Unmarshal L1
    pub fn unmarshal(&mut self, v: &[u8]) -> Result<(), Error> {
        let mut parsed: ServerInfo =
            serde_json::from_slice(v).map_err(|e| errors::new(e.to_string()))?;
        let sid = parsed.server_id;
        parsed.server_id_getter = Some(Arc::new(move || sid));
        *self = parsed;
        Ok(())
    }

    /// Converts `ServerInfo` into [`TopologyInfo`] (note: `version` is `TiDBReleaseVersion`, NOT
    /// `ServerVersion`, matching Go `info.go:753`).
    // go: ServerInfo.asTopologyInfo L1
    pub fn as_topology_info(&self) -> TopologyInfo {
        let deploy_path = std::env::current_exe()
            .ok()
            .and_then(|p| p.parent().map(Path::to_path_buf))
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|| ".".to_owned());
        let version = resolved_release_version();
        TopologyInfo {
            version,
            git_hash: self.git_hash.clone(),
            ip: self.ip.clone(),
            status_port: self.status_port,
            deploy_path,
            start_timestamp: self.start_timestamp,
            labels: self.labels.clone(),
        }
    }
}

/// TopologyInfo stored at `/topology/tidb/<ip>:<listening_port>/info`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopologyInfo {
    pub version: String,
    pub git_hash: String,
    pub ip: String,
    pub status_port: u32,
    pub deploy_path: String,
    pub start_timestamp: i64,
    #[serde(default, deserialize_with = "deserialize_labels_map")]
    pub labels: BTreeMap<String, String>,
}

/// TiProxyServerInfo stored under `/topology/tiproxy/<addr>/info`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TiProxyServerInfo {
    pub version: String,
    pub git_hash: String,
    pub ip: String,
    pub port: String,
    pub status_port: String,
    pub start_timestamp: i64,
}

/// TiCDCInfo stored under `/topology/ticdc/<cluster_id>/...`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TiCDCInfo {
    pub id: String,
    pub address: String,
    pub version: String,
    #[serde(rename = "git-hash", default)]
    pub git_hash: String,
    #[serde(rename = "deploy-path", default)]
    pub deploy_path: String,
    #[serde(rename = "start-timestamp", default)]
    pub start_timestamp: i64,
    #[serde(rename = "cluster-id", default)]
    pub cluster_id: String,
}

#[derive(Deserialize)]
struct PrometheusTopology {
    ip: String,
    port: u32,
}

#[derive(Deserialize)]
struct PdConfigMetricStorage {
    #[serde(rename = "pd-server", default)]
    pd_server: PdServerMetricStorage,
}

#[derive(Default, Deserialize)]
struct PdServerMetricStorage {
    #[serde(rename = "metric-storage", default)]
    metric_storage: String,
}

/// Minimal HTTP response representation passed to [`pd_response_handler`].
#[derive(Clone, Debug)]
pub struct PdHttpResponse {
    pub status_code: u16,
    pub method: String,
    pub host: String,
    pub url: String,
    pub body: Vec<u8>,
}

// ---------------------------------------------------------------------------
// Etcd backend abstraction (production etcd_client::Client + test mocks)
// ---------------------------------------------------------------------------

/// One key-value pair returned by etcd.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EtcdKv {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

/// Active etcd lease session (mirrors Go's `concurrency.Session`).
pub struct EtcdSession {
    lease_id: i64,
    done_rx: watch::Receiver<bool>,
    stop_tx: Option<watch::Sender<bool>>,
}

impl EtcdSession {
    /// Creates an `EtcdSession` from its lease ID, done receiver, and optional stop sender.
    // glue: constructor for EtcdSession (production & tests)
    pub fn new(
        lease_id: i64,
        done_rx: watch::Receiver<bool>,
        stop_tx: Option<watch::Sender<bool>>,
    ) -> Self {
        Self {
            lease_id,
            done_rx,
            stop_tx,
        }
    }

    /// Returns the etcd lease ID.
    // glue: concurrency.Session.Lease
    pub fn lease(&self) -> i64 {
        self.lease_id
    }

    /// Returns a cloned watch receiver that transitions to `true` (or closes) when the session ends.
    // glue: concurrency.Session.Done
    pub fn done(&self) -> watch::Receiver<bool> {
        self.done_rx.clone()
    }

    /// Stops the background keepalive loop if one is running.
    // glue: cancel keepalive task on restart or shutdown
    pub fn stop(&self) {
        if let Some(tx) = &self.stop_tx {
            let _ = tx.send(true);
        }
    }
}

impl Drop for EtcdSession {
    // glue: ensure keepalive task stops when session is dropped
    fn drop(&mut self) {
        self.stop();
    }
}

/// Abstract async etcd backend used by [`InfoSyncer`] and [`DdlOwnerCache`].
pub trait EtcdBackend: Send + Sync {
    /// Returns the configured etcd/PD endpoints.
    // glue: clientv3.Client.Endpoints
    fn endpoints(&self) -> Vec<String>;

    /// Reads exact key, prefix (`prefix = true`), or oldest-created key under prefix
    /// (`first_create = true`).
    // glue: clientv3.Client.Get
    fn get(
        &self,
        key: &str,
        prefix: bool,
        first_create: bool,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<EtcdKv>, Error>>;

    /// Writes `key = value`, optionally attaching `lease`.
    // glue: clientv3.Client.Put
    fn put(
        &self,
        key: &str,
        value: &str,
        lease: Option<i64>,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<(), Error>>;

    /// Atomically reads `key`'s current `ModRevision` and executes
    /// `Txn.If(ModRevision(key) == prev_rev).Then(Put(key, value, lease))` under `timeout`.
    /// Returns `Ok(true)` if the compare-and-swap succeeded, `Ok(false)` on CAS contention.
    // glue: single attempt of util.PutKVToEtcdMono (Get + ModRevision CAS Txn)
    fn put_mono_once(
        &self,
        key: &str,
        value: &str,
        lease: Option<i64>,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<bool, Error>>;

    /// Deletes `key`.
    // glue: clientv3.Client.Delete
    fn delete(&self, key: &str, timeout: Duration) -> BoxFuture<'_, Result<(), Error>>;

    /// Grants a lease of `ttl_secs` and starts keepalive, returning an [`EtcdSession`].
    // glue: util.NewSession
    fn new_session(&self, ttl_secs: i64) -> BoxFuture<'_, Result<EtcdSession, Error>>;

    /// Revokes an active etcd lease immediately.
    // glue: clientv3.Client.Revoke
    fn revoke_lease(&self, lease_id: i64, timeout: Duration) -> BoxFuture<'_, Result<(), Error>>;

    /// Watches exact `key` and sends `()` on the channel whenever `key` changes.
    // glue: clientv3.Client.Watch (exact key)
    fn watch_key(&self, key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>>;

    /// Watches `prefix` and sends `()` on the channel whenever any key under `prefix` changes.
    // glue: clientv3.Client.Watch(WithPrefix)
    fn watch_prefix(&self, prefix: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>>;
}

/// Production [`EtcdBackend`] backed by `etcd_client::Client`.
#[cfg(feature = "etcd")]
#[derive(Clone)]
pub struct EtcdClientBackend {
    client: etcd_client::Client,
    endpoints: Vec<String>,
    keepalive_handle: Option<tokio::runtime::Handle>,
}

#[cfg(feature = "etcd")]
impl EtcdClientBackend {
    /// Wraps an `etcd_client::Client` and its endpoint list.
    // glue: EtcdClientBackend constructor
    pub fn new(client: etcd_client::Client, endpoints: Vec<String>) -> Self {
        Self {
            client,
            endpoints,
            keepalive_handle: None,
        }
    }

    /// Sets the Tokio runtime handle on which lease keepalive and watch tasks are spawned
    /// (typically `ControlRuntime`).
    // glue: explicit runtime handle injection for ControlRuntime isolation
    pub fn with_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.keepalive_handle = Some(handle);
        self
    }

    /// Returns a clone of the underlying `etcd_client::Client`.
    // glue: underlying etcd client accessor
    pub fn client(&self) -> etcd_client::Client {
        self.client.clone()
    }
}

#[cfg(feature = "etcd")]
impl EtcdBackend for EtcdClientBackend {
    // glue: EtcdClientBackend.endpoints
    fn endpoints(&self) -> Vec<String> {
        self.endpoints.clone()
    }

    // glue: EtcdClientBackend.get
    fn get(
        &self,
        key: &str,
        prefix: bool,
        first_create: bool,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<EtcdKv>, Error>> {
        let mut cli = self.client.clone();
        let key = key.to_owned();
        Box::pin(async move {
            let opts = if first_create {
                Some(
                    GetOptions::new()
                        .with_prefix()
                        .with_sort(SortTarget::Create, SortOrder::Ascend)
                        .with_limit(1),
                )
            } else if prefix {
                Some(GetOptions::new().with_prefix())
            } else {
                None
            };
            let resp = tokio::time::timeout(timeout, cli.get(key, opts))
                .await
                .map_err(|_| errors::new("context deadline exceeded"))?
                .map_err(|e| errors::new(e.to_string()))?;
            Ok(resp
                .kvs()
                .iter()
                .map(|kv| EtcdKv {
                    key: kv.key().to_vec(),
                    value: kv.value().to_vec(),
                })
                .collect())
        })
    }

    // glue: EtcdClientBackend.put
    fn put(
        &self,
        key: &str,
        value: &str,
        lease: Option<i64>,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<(), Error>> {
        let mut cli = self.client.clone();
        let key = key.to_owned();
        let value = value.to_owned();
        Box::pin(async move {
            let opts = lease.map(|id| PutOptions::new().with_lease(id));
            tokio::time::timeout(timeout, cli.put(key, value, opts))
                .await
                .map_err(|_| errors::new("context deadline exceeded"))?
                .map_err(|e| errors::new(e.to_string()))?;
            Ok(())
        })
    }

    // glue: EtcdClientBackend.put_mono_once
    fn put_mono_once(
        &self,
        key: &str,
        value: &str,
        lease: Option<i64>,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<bool, Error>> {
        let mut cli = self.client.clone();
        let key = key.to_owned();
        let value = value.to_owned();
        Box::pin(async move {
            tokio::time::timeout(timeout, async move {
                let resp = cli
                    .get(key.clone(), None)
                    .await
                    .map_err(|e| errors::new(e.to_string()))?;
                let prev_rev = resp.kvs().first().map_or(0, |kv| kv.mod_revision());
                let put_opts = lease.map(|id| PutOptions::new().with_lease(id));
                let txn = etcd_client::Txn::new()
                    .when([etcd_client::Compare::mod_revision(
                        key.clone(),
                        etcd_client::CompareOp::Equal,
                        prev_rev,
                    )])
                    .and_then([etcd_client::TxnOp::put(key, value, put_opts)]);
                let txn_resp = cli.txn(txn).await.map_err(|e| errors::new(e.to_string()))?;
                Ok(txn_resp.succeeded())
            })
            .await
            .map_err(|_| errors::new("context deadline exceeded"))?
        })
    }

    // glue: EtcdClientBackend.delete
    fn delete(&self, key: &str, timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
        let mut cli = self.client.clone();
        let key = key.to_owned();
        Box::pin(async move {
            tokio::time::timeout(timeout, cli.delete(key, None))
                .await
                .map_err(|_| errors::new("context deadline exceeded"))?
                .map_err(|e| errors::new(e.to_string()))?;
            Ok(())
        })
    }

    // glue: EtcdClientBackend.new_session
    fn new_session(&self, ttl_secs: i64) -> BoxFuture<'_, Result<EtcdSession, Error>> {
        let mut cli = self.client.clone();
        let rt_handle = self.keepalive_handle.clone();
        Box::pin(async move {
            let ttl_secs = ttl_secs.max(1);
            // Match Go `concurrency.NewSession`: no artificial 5s timeout on Grant/KeepAlive.
            let grant = cli
                .lease_grant(ttl_secs, None)
                .await
                .map_err(|e| errors::new(e.to_string()))?;
            let lease_id = grant.id();
            let effective_ttl = grant.ttl().max(1) as u64;
            let initial_stream = cli
                .lease_keep_alive(lease_id)
                .await
                .map_err(|e| errors::new(e.to_string()))?;
            let (done_tx, done_rx) = watch::channel(false);
            let (stop_tx, stop_rx) = watch::channel(false);
            let ttl_dur = Duration::from_secs(effective_ttl);
            let keepalive_interval = Duration::from_secs((effective_ttl / 3).max(1));
            let stream_state = Arc::new(tokio::sync::Mutex::new(Some(initial_stream)));
            let fut = async move {
                run_lease_keepalive_loop(
                    ttl_dur,
                    keepalive_interval,
                    Duration::from_secs(1),
                    stop_rx,
                    done_tx,
                    move || {
                        let mut cli = cli.clone();
                        let stream_state = Arc::clone(&stream_state);
                        async move {
                            let mut guard = stream_state.lock().await;
                            if guard.is_none() {
                                match cli.lease_keep_alive(lease_id).await {
                                    Ok(pair) => *guard = Some(pair),
                                    Err(_) => return KeepAliveOutcome::TransientError,
                                }
                            }
                            let Some((keeper, stream)) = guard.as_mut() else {
                                return KeepAliveOutcome::TransientError;
                            };
                            if keeper.keep_alive().await.is_err() {
                                *guard = None;
                                return KeepAliveOutcome::TransientError;
                            }
                            match stream.message().await {
                                Ok(Some(resp)) if resp.ttl() > 0 => KeepAliveOutcome::Renewed,
                                Ok(Some(_)) => {
                                    *guard = None;
                                    KeepAliveOutcome::Expired
                                }
                                _ => {
                                    *guard = None;
                                    KeepAliveOutcome::TransientError
                                }
                            }
                        }
                    },
                )
                .await;
            };
            if let Some(handle) = rt_handle {
                handle.spawn(fut);
            } else {
                tokio::spawn(fut);
            }
            Ok(EtcdSession::new(lease_id, done_rx, Some(stop_tx)))
        })
    }

    // glue: EtcdClientBackend.revoke_lease
    fn revoke_lease(&self, lease_id: i64, timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
        let mut cli = self.client.clone();
        Box::pin(async move {
            tokio::time::timeout(timeout, cli.lease_revoke(lease_id))
                .await
                .map_err(|_| errors::new("context deadline exceeded"))?
                .map_err(|e| errors::new(e.to_string()))?;
            Ok(())
        })
    }

    // glue: EtcdClientBackend.watch_key
    fn watch_key(&self, key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        let mut cli = self.client.clone();
        let key = key.to_owned();
        let rt_handle = self.keepalive_handle.clone();
        Box::pin(async move {
            let (watcher, mut stream) = cli
                .watch(key, None)
                .await
                .map_err(|e| errors::new(e.to_string()))?;
            let (tx, rx) = mpsc::channel(16);
            let fut = async move {
                let _keep_watcher = watcher;
                while let Ok(Some(resp)) = stream.message().await {
                    if resp.canceled() {
                        break;
                    }
                    if !resp.events().is_empty() && tx.try_send(()).is_err() && tx.is_closed() {
                        break;
                    }
                }
            };
            if let Some(handle) = rt_handle {
                handle.spawn(fut);
            } else {
                tokio::spawn(fut);
            }
            Ok(rx)
        })
    }

    // glue: EtcdClientBackend.watch_prefix
    fn watch_prefix(&self, prefix: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        let mut cli = self.client.clone();
        let prefix = prefix.to_owned();
        let rt_handle = self.keepalive_handle.clone();
        Box::pin(async move {
            let (watcher, mut stream) = cli
                .watch(prefix, Some(etcd_client::WatchOptions::new().with_prefix()))
                .await
                .map_err(|e| errors::new(e.to_string()))?;
            let (tx, rx) = mpsc::channel(16);
            let fut = async move {
                let _keep_watcher = watcher;
                while let Ok(Some(resp)) = stream.message().await {
                    if resp.canceled() {
                        break;
                    }
                    if !resp.events().is_empty() && tx.try_send(()).is_err() && tx.is_closed() {
                        break;
                    }
                }
            };
            if let Some(handle) = rt_handle {
                handle.spawn(fut);
            } else {
                tokio::spawn(fut);
            }
            Ok(rx)
        })
    }
}

// ---------------------------------------------------------------------------
// Etcd keepalive resilience & retry helpers (Go pkg/ddl/util/util.go & pkg/util/etcd.go)
// ---------------------------------------------------------------------------

/// Outcome of one keepalive probe in [`run_lease_keepalive_loop`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(any(feature = "etcd", test)), allow(dead_code))]
pub(crate) enum KeepAliveOutcome {
    /// Lease renewed with remaining TTL > 0.
    Renewed,
    /// Server confirmed lease expired (TTL <= 0): end session immediately.
    Expired,
    /// Transient transport/timeout/stream error: retry until `last_ok.elapsed() >= ttl`.
    TransientError,
}

/// Runs a lease keepalive loop resilient to transient transport errors, matching clientv3
/// `lease.go`:
/// - Sends the first keepalive probe immediately (instead of sleeping `ttl/3` first).
/// - Caps every probe at the remaining TTL (`ttl - last_ok.elapsed()`) and checks the deadline
///   before accepting a renewal so `done` never overshoots TTL expiry.
/// - Retries transient transport errors until either `stop_rx` triggers, the server reports
///   expiration (`TTL <= 0`), or `ttl` elapses since the last successful renewal (`last_ok`).
// glue: TTL-bounded keepalive retry loop resilient to transient etcd blips
#[cfg_attr(not(any(feature = "etcd", test)), allow(dead_code))]
pub(crate) async fn run_lease_keepalive_loop<F, Fut>(
    ttl: Duration,
    interval: Duration,
    retry_delay: Duration,
    mut stop_rx: watch::Receiver<bool>,
    done_tx: watch::Sender<bool>,
    mut probe: F,
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = KeepAliveOutcome>,
{
    let mut last_ok = tokio::time::Instant::now();
    let mut first = true;
    loop {
        if !first {
            let sleep_dur = interval.min(ttl.saturating_sub(last_ok.elapsed()));
            if sleep_dur.is_zero() {
                break;
            }
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(sleep_dur) => {}
            }
        }
        first = false;
        if *stop_rx.borrow() {
            break;
        }
        loop {
            let remaining = ttl.saturating_sub(last_ok.elapsed());
            if remaining.is_zero() {
                let _ = done_tx.send(true);
                return;
            }
            let outcome = tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        let _ = done_tx.send(true);
                        return;
                    }
                    KeepAliveOutcome::TransientError
                }
                res = tokio::time::timeout(remaining, probe()) => {
                    match res {
                        Ok(o) => o,
                        Err(_) => {
                            // Remaining TTL elapsed while probe was in flight.
                            let _ = done_tx.send(true);
                            return;
                        }
                    }
                }
            };
            match outcome {
                KeepAliveOutcome::Renewed => {
                    if last_ok.elapsed() >= ttl {
                        let _ = done_tx.send(true);
                        return;
                    }
                    last_ok = tokio::time::Instant::now();
                    break;
                }
                KeepAliveOutcome::Expired => {
                    let _ = done_tx.send(true);
                    return;
                }
                KeepAliveOutcome::TransientError => {
                    let remaining = ttl.saturating_sub(last_ok.elapsed());
                    if remaining.is_zero() {
                        let _ = done_tx.send(true);
                        return;
                    }
                    let wait = retry_delay.min(remaining);
                    tokio::select! {
                        _ = stop_rx.changed() => {
                            if *stop_rx.borrow() {
                                let _ = done_tx.send(true);
                                return;
                            }
                        }
                        _ = tokio::time::sleep(wait) => {}
                    }
                    if last_ok.elapsed() >= ttl {
                        let _ = done_tx.send(true);
                        return;
                    }
                }
            }
        }
    }
    let _ = done_tx.send(true);
}

// glue: mirrors Go pkg/util/etcd.go contextDone(ctx, err) early-exit check
fn is_context_done_err(err: &Error) -> bool {
    let msg = err.to_string();
    msg.contains("context canceled")
        || msg.contains("context deadline exceeded")
        || msg.contains("client connection is closing")
}

// glue: retry wrapper mirroring pkg/ddl/util/util.go:343-368 PutKVToEtcd (logutil.DDLLogger -> category=ddl).
// Note: Go checks only the *parent* ctx.Err() at the top of each iteration, never the per-attempt
// 2s childCtx timeout ("context deadline exceeded"), so transient per-attempt PUT timeouts always
// retry up to `retry_cnt` times.
async fn put_kv_to_etcd(
    etcd: &dyn EtcdBackend,
    retry_cnt: usize,
    key: &str,
    val: &str,
    lease: Option<i64>,
) -> Result<(), Error> {
    let mut last_err = None;
    for i in 0..retry_cnt {
        match etcd.put(key, val, lease, DDL_KEY_OP_DEFAULT_TIMEOUT).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                tidb_base::log_warn!(
                    "etcd-cli put kv failed",
                    "category" => "ddl",
                    "key" => key,
                    "value" => val,
                    "error" => &err,
                    "retryCnt" => i,
                );
                last_err = Some(err);
                tokio::time::sleep(DDL_KEY_OP_RETRY_INTERVAL).await;
            }
        }
    }
    Err(last_err.unwrap_or_else(|| errors::new("put kv to etcd failed")))
}

// glue: retry wrapper mirroring pkg/ddl/util/util.go:276-289 DeleteKeyFromEtcd (no sleep, category=ddl)
pub(crate) async fn delete_key_from_etcd(
    etcd: &dyn EtcdBackend,
    key: &str,
    retry_cnt: usize,
    timeout: Duration,
) -> Result<(), Error> {
    let mut last_err = None;
    for i in 0..retry_cnt.max(1) {
        match etcd.delete(key, timeout).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                tidb_base::log_warn!(
                    "etcd-cli delete key failed",
                    "category" => "ddl",
                    "key" => key,
                    "error" => &err,
                    "retryCnt" => i,
                );
                last_err = Some(err);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| errors::new("delete key from etcd failed")))
}

// glue: retry wrapper mirroring pkg/util/etcd.go:45-86 util.NewSession (exits on contextDone)
async fn new_etcd_session(
    etcd: &dyn EtcdBackend,
    log_prefix: &str,
    retry_cnt: usize,
    ttl_secs: i64,
) -> Result<EtcdSession, Error> {
    new_etcd_session_with_cancel(
        etcd,
        log_prefix,
        Some(retry_cnt),
        ttl_secs,
        NEW_SESSION_RETRY_INTERVAL,
        None,
    )
    .await
}

// glue: shared util.NewSession retry wrapper supporting unlimited retries (`retry_cnt = None`)
// and cancellation via `closed_rx` (used by both `InfoSyncer` and `EtcdSchemaSyncer`).
pub(crate) async fn new_etcd_session_with_cancel(
    etcd: &dyn EtcdBackend,
    log_prefix: &str,
    retry_cnt: Option<usize>,
    ttl_secs: i64,
    retry_interval: Duration,
    mut closed_rx: Option<&mut watch::Receiver<bool>>,
) -> Result<EtcdSession, Error> {
    let mut last_err = None;
    let mut failed_cnt = 0usize;
    loop {
        if let Some(max) = retry_cnt
            && failed_cnt >= max.max(1)
        {
            break;
        }
        if let Some(rx) = closed_rx.as_deref_mut()
            && *rx.borrow_and_update()
        {
            return Err(errors::new("context canceled"));
        }
        let res = match closed_rx.as_deref_mut() {
            Some(rx) => tokio::select! {
                biased;
                _ = crate::syncer::wait_watch_true(rx) => {
                    return Err(errors::new("context canceled"));
                }
                r = etcd.new_session(ttl_secs) => r,
            },
            None => etcd.new_session(ttl_secs).await,
        };
        match res {
            Ok(s) => return Ok(s),
            Err(err) => {
                if failed_cnt.is_multiple_of(NEW_SESSION_LOG_INTERVAL_CNT) {
                    tidb_base::log_warn!(
                        "failed to new session to etcd",
                        "ownerInfo" => log_prefix,
                        "error" => &err,
                    );
                }
                if is_context_done_err(&err) {
                    return Err(err);
                }
                last_err = Some(err);
                failed_cnt += 1;
                if retry_cnt.is_some_and(|max| failed_cnt >= max.max(1)) {
                    break;
                }
                match closed_rx.as_deref_mut() {
                    Some(rx) => tokio::select! {
                        biased;
                        _ = crate::syncer::wait_watch_true(rx) => {
                            return Err(errors::new("context canceled"));
                        }
                        _ = tokio::time::sleep(retry_interval) => {}
                    },
                    None => tokio::time::sleep(retry_interval).await,
                }
            }
        }
    }
    Err(last_err.unwrap_or_else(|| errors::new("new etcd session failed")))
}

// glue: awaits an optional mpsc::Receiver or pends forever when None
async fn recv_opt(rx: &mut Option<mpsc::Receiver<()>>) -> Option<()> {
    match rx {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

// ---------------------------------------------------------------------------
// Cached zero-blocking DDL Owner state (Go pkg/owner/manager.go:475-533)
// ---------------------------------------------------------------------------

/// Splits an etcd election value `<owner_id>_<op>` on `_` (Go `owner/manager.go:526-533`).
// glue: Go pkg/owner/manager.go splitOwnerValues for read-only DDL owner lookup
pub fn split_owner_values(val: &[u8]) -> (&[u8], u8) {
    let mut parts = val.split(|&b| b == b'_');
    let owner_id = parts.next().unwrap_or(&[]);
    let op = match (parts.next(), parts.next()) {
        (Some(second), None) if !second.is_empty() => second[0],
        _ => 0,
    };
    (owner_id, op)
}

/// Formats `owner.OpType` identically to Go `pkg/owner/manager.go:110-117`.
// glue: Go owner.OpType.String() for get owner log parity
fn owner_op_str(op: u8) -> &'static str {
    match op {
        1 => "sync upgrading state",
        _ => "none",
    }
}

/// Cached DDL owner snapshot plus optional Go `"get owner"` log fields emitted on query-time
/// consumption (keeping background watch/fallback refreshes silent, matching Go `GetOwnerID`).
#[derive(Clone, Debug)]
struct CachedDdlOwner {
    server_id: u64,
    log_meta: Option<(String, String, String, u8)>,
}

/// Non-blocking in-memory cache holding the latest DDL owner `server_id` (including `0`,
/// matching Go) or the exact Go lookup error (`"election: no leader"`, `"[info-syncer] get ..."`),
/// so synchronous `TableReaderExecutor::build_kv_req` reads it with zero I/O (`N3 M-BLOCK`).
#[derive(Clone, Default)]
pub struct DdlOwnerCache {
    state: Arc<RwLock<Option<Result<CachedDdlOwner, Error>>>>,
}

impl DdlOwnerCache {
    /// Creates an empty [`DdlOwnerCache`].
    // glue: constructor for DdlOwnerCache
    pub fn new() -> Self {
        Self {
            state: Arc::new(RwLock::new(None)),
        }
    }

    /// Updates the cached DDL owner lookup result (preserving exact Go errors and allowing
    /// `Ok(0)` when the owner has `server_id == 0`).
    // glue: setter for cached DDL owner Result<u64, Error>
    pub fn store_result(&self, res: Result<u64, Error>) {
        *self.state.write() = Some(res.map(|server_id| CachedDdlOwner {
            server_id,
            log_meta: None,
        }));
    }

    // glue: internal setter preserving Go "get owner" log fields for query-time emission
    fn store_owner_with_meta(
        &self,
        server_id: u64,
        owner_info: String,
        owner_key: String,
        owner_id: String,
        op: u8,
    ) {
        *self.state.write() = Some(Ok(CachedDdlOwner {
            server_id,
            log_meta: Some((owner_info, owner_key, owner_id, op)),
        }));
    }

    /// Updates the cached DDL owner `server_id` (`None` clears the cache).
    // glue: convenience setter for cached DDL owner server_id
    pub fn store(&self, server_id: Option<u64>) {
        *self.state.write() = server_id.map(|id| {
            Ok(CachedDdlOwner {
                server_id: id,
                log_meta: None,
            })
        });
    }

    /// Returns the cached DDL owner `server_id`, or `None` if uncached or last lookup errored.
    // glue: getter for cached DDL owner server_id
    pub fn load(&self) -> Option<u64> {
        match self.state.read().as_ref() {
            Some(Ok(entry)) => Some(entry.server_id),
            _ => None,
        }
    }

    /// Returns a synchronous, zero-blocking [`GetDDLOwnerFn`] closure reading from this cache.
    /// Emits Go's INFO `"get owner"` log on query-time lookup (never during background refresh).
    // glue: builds synchronous GetDDLOwnerFn for TableReaderExecutorContext
    pub fn ddl_owner_fn(&self) -> GetDDLOwnerFn {
        let slot = Arc::clone(&self.state);
        Arc::new(move |_ctx: &tidb_kv::Context| match slot.read().as_ref() {
            Some(Ok(entry)) => {
                if let Some((owner_info, owner_key, owner_id, op)) = &entry.log_meta {
                    tidb_base::log_info!(
                        "get owner",
                        "owner info" => owner_info.as_str(),
                        "owner key" => owner_key.as_str(),
                        "ownerID" => owner_id.as_str(),
                        "op" => owner_op_str(*op),
                    );
                }
                Ok(entry.server_id)
            }
            Some(Err(err)) => Err(err.clone()),
            None => Err(errors::new("election: no leader")),
        })
    }
}

// ---------------------------------------------------------------------------
// Global InfoSyncer registry
// ---------------------------------------------------------------------------

static GLOBAL_INFO_SYNCER: RwLock<Option<Arc<InfoSyncer>>> = RwLock::new(None);
static WARNED_PEER_JSON_DECODE: LazyLock<DedupLogSet<(String, String)>> =
    LazyLock::new(DedupLogSet::new);

/// Returns the process-global [`InfoSyncer`], or `"infoSyncer is not initialized"`.
// go: getGlobalInfoSyncer L1
pub fn get_global_info_syncer() -> Result<Arc<InfoSyncer>, Error> {
    let guard = GLOBAL_INFO_SYNCER.read();
    guard
        .as_ref()
        .map(Arc::clone)
        .ok_or_else(|| errors::new("infoSyncer is not initialized"))
}

/// Replaces the process-global [`InfoSyncer`] and wires `tidb_kv::set_global_server_info_provider`.
// go: setGlobalInfoSyncer L2 (also synchronizes tidb_kv::ServerInfoProvider global hook)
pub fn set_global_info_syncer(is: Option<Arc<InfoSyncer>>) {
    match &is {
        Some(syncer) => {
            tidb_kv::set_global_server_info_provider(
                Arc::clone(syncer) as Arc<dyn ServerInfoProvider>
            );
        }
        None => {
            tidb_kv::clear_global_server_info_provider();
        }
    }
    *GLOBAL_INFO_SYNCER.write() = is;
}

/// Clears the process-global [`InfoSyncer`] and `tidb_kv::ServerInfoProvider` hook.
// glue: shutdown/test helper for clearing global InfoSyncer
pub fn clear_global_info_syncer() {
    set_global_info_syncer(None);
}

// ---------------------------------------------------------------------------
// InfoSyncer
// ---------------------------------------------------------------------------

struct PrometheusCache {
    addr: String,
    modify_time: Option<Instant>,
}

/// InfoSyncer registers this TiDB node's server info, topology, and min start TS in etcd,
/// discovers cluster peers, and maintains a zero-blocking cache of the DDL owner `server_id`.
pub struct InfoSyncer {
    etcd_cli: Option<Arc<dyn EtcdBackend>>,
    unprefixed_etcd_cli: Option<Arc<dyn EtcdBackend>>,
    info: RwLock<Arc<ServerInfo>>,
    server_info_path: String,
    min_start_ts: AtomicU64,
    min_start_ts_path: String,
    session_mgr: RwLock<Option<Arc<dyn SessionManager>>>,
    session: RwLock<Option<EtcdSession>>,
    /// External etcd lease synchronized from `poc-domain::SchemaSync` during transition so
    /// `store_min_start_ts` / `update_server_label` bind to the live registration lease.
    external_lease: RwLock<Option<i64>>,
    topology_session: RwLock<Option<EtcdSession>>,
    /// Keeps `done()` / `topology_done()` receivers permanently pending when `etcd_cli` is `None`.
    never_done_tx: watch::Sender<bool>,
    prometheus_cache: RwLock<PrometheusCache>,
    info_cache: Option<Arc<dyn InfoSchemaMinTs>>,
    extra_min_start_ts: RwLock<Option<ExtraMinStartTsFn>>,
    http_get: RwLock<HttpGetFn>,
    ddl_owner_cache: DdlOwnerCache,
    upgrade_guard: RwLock<Option<Arc<crate::upgrade_guard::UpgradeGuard>>>,
    restart_lock: tokio::sync::Mutex<()>,
}

impl InfoSyncer {
    /// Returns the attached etcd backend, if any.
    // glue: etcd backend accessor for Domain::etcd_client / Domain::get_etcd_client
    pub fn etcd_backend(&self) -> Option<Arc<dyn EtcdBackend>> {
        self.etcd_cli.as_ref().map(Arc::clone)
    }

    /// Constructs an [`InfoSyncer`] with an explicit local [`ServerInfo`] without performing
    /// `/tidb/server/info/<ddl_id>` registration or overwriting the process-global singleton.
    ///
    /// Used by `poc-domain::SchemaSync` while `SchemaSync` owns `/tidb/server/info/<ddl_id>` so
    /// topology registration (`/topology/tidb/<ip>:<listening_port>/{info,ttl}`) and cluster
    /// discovery reuse `InfoSyncer` with zero double-registration.
    // glue: unregistered InfoSyncer constructor for transition topology & discovery sharing
    pub fn new_unregistered(
        mut info: ServerInfo,
        etcd_cli: Option<Arc<dyn EtcdBackend>>,
        unprefixed_etcd_cli: Option<Arc<dyn EtcdBackend>>,
        info_cache: Option<Arc<dyn InfoSchemaMinTs>>,
    ) -> Arc<Self> {
        enforce_read_only_label(&mut info.labels);
        let id = info.ddl_id.clone();
        let (never_done_tx, _) = watch::channel(false);
        Arc::new(Self {
            etcd_cli,
            unprefixed_etcd_cli,
            info: RwLock::new(Arc::new(info)),
            server_info_path: format!("{ServerInformationPath}/{id}"),
            min_start_ts: AtomicU64::new(0),
            min_start_ts_path: format!("{ServerMinStartTSPath}/{id}"),
            session_mgr: RwLock::new(None),
            session: RwLock::new(None),
            external_lease: RwLock::new(None),
            topology_session: RwLock::new(None),
            never_done_tx,
            prometheus_cache: RwLock::new(PrometheusCache {
                addr: String::new(),
                modify_time: None,
            }),
            info_cache,
            extra_min_start_ts: RwLock::new(None),
            http_get: RwLock::new(default_http_get_fn()),
            ddl_owner_cache: DdlOwnerCache::new(),
            upgrade_guard: RwLock::new(None),
            restart_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// Attaches the [`crate::upgrade_guard::UpgradeGuard`] notified with L1 peer versions
    /// whenever [`Self::get_all_server_info`] reads cluster `/tidb/server/info/*` entries.
    // glue: D06.5 Part 2d L1 peer version observer wiring
    pub fn set_upgrade_guard(&self, guard: Option<Arc<crate::upgrade_guard::UpgradeGuard>>) {
        *self.upgrade_guard.write() = guard;
    }

    /// Checks peer `/tidb/server/info/*` versions once with a single short-timeout etcd read
    /// (for non-blocking L1 observation on `Domain::reload_at`).
    // glue: D06.5 Part 2d L1 fast peer version check on Reload
    pub async fn observe_peer_versions_once(&self) {
        let Some(guard) = self.upgrade_guard.read().as_ref().map(Arc::clone) else {
            return;
        };
        let Some(etcd) = self.etcd_cli.as_deref() else {
            let local = self.get_local_server_info();
            guard.observe_peer_versions(std::iter::once(local.version.as_str()));
            return;
        };
        let Ok(kvs) = etcd
            .get(ServerInformationPath, true, false, keyOpDefaultTimeout)
            .await
        else {
            return;
        };
        let mut versions = Vec::with_capacity(kvs.len());
        for kv in kvs {
            match serde_json::from_slice::<ServerInfo>(&kv.value) {
                Ok(info) => versions.push(info.version),
                Err(e) => {
                    let key_str = String::from_utf8_lossy(&kv.key).into_owned();
                    let err_str = e.to_string();
                    if WARNED_PEER_JSON_DECODE
                        .should_log((key_str.clone(), err_str.clone()), "l1_peer_json_decode")
                    {
                        tidb_base::log_warn!(
                            "failed to decode peer /tidb/server/info JSON during L1 version check",
                            "key" => key_str.as_str(),
                            "error" => err_str.as_str(),
                        );
                    }
                }
            }
        }
        guard.observe_peer_versions(versions.iter().map(String::as_str));
    }

    /// Synchronizes an external registration lease (owned by `poc-domain::SchemaSync` during
    /// transition) so `store_server_info`, `store_min_start_ts`, and `update_server_label` bind
    /// to the active etcd lease.
    // glue: external registration lease hook for poc-domain transition
    pub fn set_external_lease(&self, lease: Option<i64>) {
        *self.external_lease.write() = lease;
    }

    /// Returns the active etcd lease from `self.session` or `self.external_lease`.
    // glue: resolves active registration lease without allowing lease-less writes
    fn active_lease(&self) -> Option<i64> {
        self.session
            .read()
            .as_ref()
            .map(EtcdSession::lease)
            .or_else(|| *self.external_lease.read())
    }

    /// Updates local in-memory labels while enforcing `"role": "read-only"` (`D1`), without
    /// writing `/tidb/server/info/<ddl_id>` (used when `SchemaSync` owns `/tidb/server/info`).
    // glue: sync local ServerInfo labels for topology updates
    pub fn set_local_labels(&self, mut labels: BTreeMap<String, String>) {
        enforce_read_only_label(&mut labels);
        self.set_dynamic_server_info(DynamicServerInfo { labels });
    }

    /// Stops the topology session, revokes its lease (immediately expiring `/ttl`), and
    /// best-effort deletes `/topology/tidb/<ip>:<listening_port>/{ttl,info}` so graceful shutdown
    /// leaves no stale topology keys in etcd or TiDB Dashboard.
    // glue: clean topology deregistration on graceful shutdown
    pub async fn remove_topology_info(&self) {
        let sess = self.topology_session.write().take();
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return;
        };
        if let Some(sess) = sess {
            sess.stop();
            let _ = etcd.revoke_lease(sess.lease(), keyOpDefaultTimeout).await;
        }
        let info = self.get_local_server_info();
        let host_port = join_host_port(&info.ip, info.listening_port);
        let ttl_key = format!("{TopologyInformationPath}/{host_port}/ttl");
        let info_key = format!("{TopologyInformationPath}/{host_port}{infoSuffix}");
        let _ =
            delete_key_from_etcd(etcd, &ttl_key, keyOpDefaultRetryCnt, keyOpDefaultTimeout).await;
        let _ =
            delete_key_from_etcd(etcd, &info_key, keyOpDefaultRetryCnt, keyOpDefaultTimeout).await;
    }

    /// Initializes sessions and publishes server info (and topology info unless
    /// `skip_register_to_dashboard` is `true`, default `false` per `D1`).
    // go: InfoSyncer.init L1
    pub async fn init(&self, skip_register_to_dashboard: bool) -> Result<(), Error> {
        self.new_session_and_store_server_info(NEW_SESSION_DEFAULT_RETRY_CNT)
            .await?;
        if skip_register_to_dashboard {
            return Ok(());
        }
        self.new_topology_session_and_store_server_info(NEW_SESSION_DEFAULT_RETRY_CNT)
            .await
    }

    /// Sets the [`SessionManager`] used by `ReportMinStartTS` and internal session tracking.
    // go: InfoSyncer.SetSessionManager L1
    pub fn set_session_manager(&self, manager: Arc<dyn SessionManager>) {
        *self.session_mgr.write() = Some(manager);
    }

    /// Returns the configured [`SessionManager`], if any.
    // go: InfoSyncer.GetSessionManager L1
    pub fn get_session_manager(&self) -> Option<Arc<dyn SessionManager>> {
        self.session_mgr.read().as_ref().map(Arc::clone)
    }

    /// Registers an optional extra start_ts source merged into [`Self::report_min_start_ts`]
    /// (for PoC `MinStartTsTracker` during transition).
    // glue: PoC transition hook for MinStartTsTracker merge
    pub fn set_extra_min_start_ts_fn(&self, f: Option<ExtraMinStartTsFn>) {
        *self.extra_min_start_ts.write() = f;
    }

    /// Overrides the HTTP GET transport used by [`Self::get_prometheus_addr`] (primarily for tests
    /// or custom TLS transports).
    // glue: injectable HTTP GET callback for getPrometheusAddr
    pub fn set_http_get_fn(&self, f: HttpGetFn) {
        *self.http_get.write() = f;
    }

    /// Returns the cached DDL owner `server_id` without performing any I/O.
    // glue: cached non-blocking DDL owner server_id accessor
    pub fn cached_ddl_owner_server_id(&self) -> Option<u64> {
        self.ddl_owner_cache.load()
    }

    /// Returns a synchronous zero-blocking [`GetDDLOwnerFn`] closure backed by this `InfoSyncer`'s
    /// DDL owner cache.
    // glue: GetDDLOwnerFn factory for TableReaderExecutorContext
    pub fn ddl_owner_fn(&self) -> GetDDLOwnerFn {
        self.ddl_owner_cache.ddl_owner_fn()
    }

    /// Queries `/tidb/ddl/fg/owner` and `/tidb/server/info/<owner_id>` to return
    /// `(owner_id, owner_address, self_id)` for `ADMIN SHOW DDL` (`D12.12 Slice 4`).
    // glue: D12.12 ADMIN SHOW DDL owner + server address lookup
    pub async fn fetch_ddl_owner_info(&self) -> Result<(String, String, String), Error> {
        let local = self.get_local_server_info();
        let self_id = local.ddl_id.clone();
        let Some(etcd) = self.etcd_cli.as_deref() else {
            let addr = format!("{}:{}", local.ip, local.listening_port);
            return Ok((self_id.clone(), addr, self_id));
        };
        let kvs = etcd
            .get(DDL_OWNER_KEY, true, true, Duration::from_secs(3))
            .await?;
        if kvs.is_empty() {
            return Err(errors::new("election: no leader"));
        }
        let (owner_id_bytes, _op) = split_owner_values(&kvs[0].value);
        let owner_id = String::from_utf8_lossy(owner_id_bytes).into_owned();
        let owner_info = self.get_server_info_by_id(&owner_id).await?;
        let owner_address = format!("{}:{}", owner_info.ip, owner_info.listening_port);
        Ok((owner_id, owner_address, self_id))
    }

    /// Queries `/tidb/ddl/fg/owner` (`WithFirstCreate()`, 3s timeout) and returns the current DDL
    /// owner's `ddl_id`, matching Go `OwnerManager.GetOwnerID(ctx)` used by `/info/all` and
    /// `/upgrade/show` (`D03.2`).
    // glue: D03.2 GetOwnerID lookup over EtcdBackend
    pub async fn get_ddl_owner_id(&self) -> Result<String, Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(self.get_local_server_info().ddl_id.clone());
        };
        let kvs = etcd
            .get(DDL_OWNER_KEY, true, true, Duration::from_secs(3))
            .await?;
        if kvs.is_empty() {
            return Err(errors::new("election: no leader"));
        }
        let (owner_id_bytes, _op) = split_owner_values(&kvs[0].value);
        Ok(String::from_utf8_lossy(owner_id_bytes).into_owned())
    }

    /// Reads `/tidb/server/global_state` from etcd (3s timeout) and returns the cluster state
    /// (`""` for normal running, `"upgrading"` when smooth upgrade is active), matching Go
    /// `serverstate.etcdSyncer.GetGlobalState` (`pkg/ddl/serverstate/syncer.go`, `D03.2`).
    ///
    /// When no etcd client is attached or the key does not exist yet, returns
    /// `Ok(STATE_NORMAL_RUNNING)` (empty string), matching Go's `memSyncer` and `Init` defaults.
    // glue: D03.2 read-only cluster global state lookup over EtcdBackend
    pub async fn get_global_server_state(&self) -> Result<String, Error> {
        #[derive(Deserialize)]
        struct StateInfoWire {
            #[serde(default)]
            state: String,
        }
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(STATE_NORMAL_RUNNING.to_owned());
        };
        let kvs = etcd
            .get(
                GLOBAL_SERVER_STATE_KEY,
                false,
                false,
                Duration::from_secs(3),
            )
            .await?;
        if kvs.is_empty() {
            return Ok(STATE_NORMAL_RUNNING.to_owned());
        }
        let parsed: StateInfoWire = serde_json::from_slice(&kvs[0].value)
            .map_err(|e| errors::new(format!("unmarshal global server state failed: {e}")))?;
        Ok(parsed.state)
    }

    /// Queries `/tidb/ddl/fg/owner` (`WithFirstCreate()`), splits `<ddl_id>_<op>`, maps `ddl_id`
    /// to `server_id` via [`Self::get_server_info_by_id`], and updates the local DDL owner cache
    /// (preserving Go's exact errors and allowing `server_id == 0`).
    ///
    /// Stays silent on `"get owner"` during background refreshes; Go's INFO `"get owner"` line
    /// is emitted only when a query consumes the owner via [`Self::ddl_owner_fn`].
    // glue: async DDL owner cache refresh (mirrors pkg/owner/manager.go:475-506)
    pub async fn refresh_ddl_owner_once(&self) -> Result<u64, Error> {
        self.refresh_ddl_owner_once_with_stop(None).await
    }

    // glue: cancellable DDL owner cache refresh checking stop before each retry attempt
    async fn refresh_ddl_owner_once_with_stop(
        &self,
        stop: Option<&watch::Receiver<bool>>,
    ) -> Result<u64, Error> {
        let local = self.get_local_server_info();
        let Some(etcd) = self.etcd_cli.as_deref() else {
            let sid = local.current_server_id();
            self.ddl_owner_cache.store_result(Ok(sid));
            return Ok(sid);
        };
        // Match Go `owner.NewOwnerManager` (`pkg/owner/manager.go:150-158`).
        let owner_log_info = format!("[ddl] {DDL_OWNER_KEY} ownerManager {}", local.ddl_id);
        let mut last_err = None;
        let mut kvs = None;
        for i in 0..3usize {
            if stop.is_some_and(|s| *s.borrow()) {
                return Err(errors::new("context canceled"));
            }
            match etcd
                .get(DDL_OWNER_KEY, true, true, DDL_KEY_OP_DEFAULT_TIMEOUT)
                .await
            {
                Ok(found) => {
                    kvs = Some(found);
                    break;
                }
                Err(err) => {
                    tidb_base::log_info!(
                        "etcd-cli get owner info failed",
                        "owner info" => owner_log_info.as_str(),
                        "key" => DDL_OWNER_KEY,
                        "retryCnt" => i,
                        "error" => &err,
                    );
                    last_err = Some(err);
                    tokio::time::sleep(DDL_KEY_OP_RETRY_INTERVAL).await;
                }
            }
        }
        let kvs = match kvs {
            Some(v) => v,
            None => {
                let err = last_err.unwrap_or_else(|| errors::new("etcd-cli get owner info failed"));
                tidb_base::log_warn!(
                    "etcd-cli get owner info failed",
                    "owner info" => owner_log_info.as_str(),
                    "error" => &err,
                );
                self.ddl_owner_cache.store_result(Err(err.clone()));
                return Err(err);
            }
        };
        if kvs.is_empty() {
            let err = errors::new("election: no leader");
            self.ddl_owner_cache.store_result(Err(err.clone()));
            return Err(err);
        }
        let owner_key = String::from_utf8_lossy(&kvs[0].key).into_owned();
        let (owner_id_bytes, op) = split_owner_values(&kvs[0].value);
        // Match Go: pass raw owner ID string straight into server-info lookup (no invented UTF-8 error).
        let owner_ddl_id = String::from_utf8_lossy(owner_id_bytes).into_owned();
        let owner_info = match self.get_server_info_by_id(&owner_ddl_id).await {
            Ok(info) => info,
            Err(err) => {
                self.ddl_owner_cache.store_result(Err(err.clone()));
                return Err(err);
            }
        };
        let sid = owner_info.current_server_id();
        self.ddl_owner_cache.store_owner_with_meta(
            sid,
            owner_log_info,
            owner_key,
            owner_ddl_id,
            op,
        );
        Ok(sid)
    }

    /// Background loop watching BOTH `/tidb/ddl/fg/owner` and `/tidb/server/info` (plus 30s
    /// fallback refresh) to keep [`Self::ddl_owner_fn`] up to date without blocking
    /// `TableReaderExecutor::build_kv_req`.
    // glue: async DDL owner + server info watch loop (D06.5 spec §2.2 #2, §2.3.2 #4)
    pub async fn watch_ddl_owner_loop(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let _ = self.refresh_ddl_owner_once_with_stop(Some(&stop)).await;
        let mut fallback = tokio::time::interval(ReportInterval);
        fallback.tick().await;
        loop {
            if *stop.borrow() {
                break;
            }
            let (mut owner_rx, mut info_rx) = match self.etcd_cli.as_deref() {
                Some(etcd) => (
                    etcd.watch_prefix(DDL_OWNER_KEY).await.ok(),
                    etcd.watch_prefix(ServerInformationPath).await.ok(),
                ),
                None => (None, None),
            };
            if owner_rx.is_some() || info_rx.is_some() {
                loop {
                    tokio::select! {
                        _ = stop.changed() => {
                            if *stop.borrow() {
                                return;
                            }
                        }
                        ev = recv_opt(&mut owner_rx) => {
                            match ev {
                                Some(()) => {
                                    let _ = self.refresh_ddl_owner_once_with_stop(Some(&stop)).await;
                                }
                                None => {
                                    // Owner watch closed: reconnect after brief backoff.
                                    break;
                                }
                            }
                        }
                        ev = recv_opt(&mut info_rx) => {
                            match ev {
                                Some(()) => {
                                    let _ = self.refresh_ddl_owner_once_with_stop(Some(&stop)).await;
                                }
                                None => {
                                    // Server-info watch closed: reconnect after brief backoff.
                                    break;
                                }
                            }
                        }
                        _ = fallback.tick() => {
                            let _ = self.refresh_ddl_owner_once_with_stop(Some(&stop)).await;
                        }
                    }
                }
            } else {
                tokio::select! {
                    _ = stop.changed() => {
                        if *stop.borrow() {
                            return;
                        }
                    }
                    _ = fallback.tick() => {
                        let _ = self.refresh_ddl_owner_once_with_stop(Some(&stop)).await;
                    }
                }
            }
            tokio::select! {
                _ = stop.changed() => {
                    if *stop.borrow() {
                        return;
                    }
                }
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    }

    // go: InfoSyncer.getServerInfoByID L1
    pub async fn get_server_info_by_id(&self, id: &str) -> Result<ServerInfo, Error> {
        let local_info = self.get_local_server_info();
        if self.etcd_cli.is_none() || id == local_info.ddl_id {
            return Ok((*local_info).clone_info());
        }
        let etcd = self.etcd_cli.as_deref().unwrap();
        let key = format!("{ServerInformationPath}/{id}");
        let info_map =
            get_info(etcd, &key, keyOpDefaultRetryCnt, keyOpDefaultTimeout, false).await?;
        info_map
            .get(id)
            .cloned()
            .ok_or_else(|| errors::new(format!("[info-syncer] get {key} failed")))
    }

    // go: InfoSyncer.getAllServerInfo L1
    pub async fn get_all_server_info(&self) -> Result<HashMap<String, ServerInfo>, Error> {
        let all_info = match self.etcd_cli.as_deref() {
            None => {
                let mut local_map = HashMap::new();
                let info = self.get_local_server_info();
                let fresh =
                    get_server_info(&info.ddl_id, info.server_id_getter.as_ref().map(Arc::clone));
                local_map.insert(info.ddl_id.clone(), fresh);
                local_map
            }
            Some(etcd) => {
                get_info(
                    etcd,
                    ServerInformationPath,
                    keyOpDefaultRetryCnt,
                    keyOpDefaultTimeout,
                    true,
                )
                .await?
            }
        };
        if let Some(guard) = self.upgrade_guard.read().as_ref().map(Arc::clone) {
            guard.observe_peer_versions(all_info.values().map(|s| s.version.as_str()));
        }
        Ok(all_info)
    }

    /// Stores self server info JSON into `/tidb/server/info/<ddl_id>` under the active session lease.
    // go: InfoSyncer.StoreServerInfo L1
    pub async fn store_server_info(&self) -> Result<(), Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(());
        };
        let Some(lease) = self.active_lease() else {
            return Err(errors::new("infoSyncer session is not initialized"));
        };
        let mut info = (*self.get_local_server_info()).clone_info();
        let info_buf = info.marshal()?;
        let payload = String::from_utf8(info_buf).map_err(|e| errors::new(e.to_string()))?;
        put_kv_to_etcd(
            etcd,
            keyOpDefaultRetryCnt,
            &self.server_info_path,
            &payload,
            Some(lease),
        )
        .await
    }

    /// Resolves `target_server_id`'s status/RPC URL (`http://ip:status_port`) from cluster
    /// `/tidb/server/info/*` entries via [`Self::get_all_server_info`], preferring the newest
    /// `start_timestamp` when multiple entries share `target_server_id`.
    // glue: lookup target server RPC endpoint via InfoSyncer::get_all_server_info for cross-node Global KILL
    pub async fn lookup_server_rpc_url(
        &self,
        target_server_id: u64,
    ) -> Result<Option<String>, Error> {
        let all = self.get_all_server_info().await?;
        let mut best: Option<(i64, String)> = None;
        for info in all.values() {
            if info.server_id != target_server_id {
                continue;
            }
            let Some(url) = info.rpc_base_url() else {
                continue;
            };
            match &best {
                Some((ts, _)) if info.start_timestamp <= *ts => {}
                _ => best = Some((info.start_timestamp, url)),
            }
        }
        Ok(best.map(|(_, url)| url))
    }

    /// Removes self server info from `/tidb/server/info/<ddl_id>`.
    // go: InfoSyncer.RemoveServerInfo L1
    pub async fn remove_server_info(&self) {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return;
        };
        if let Err(err) = delete_key_from_etcd(
            etcd,
            &self.server_info_path,
            keyOpDefaultRetryCnt,
            keyOpDefaultTimeout,
        )
        .await
        {
            tidb_base::log_error!("remove server info failed", "error" => &err);
        }
    }

    /// Stores `/topology/tidb/<ip>:<listening_port>/info` (NO lease) and initializes `/ttl`
    /// (45s lease).
    ///
    /// Note: as with [`ServerInfo::marshal`], `serde_json` does not HTML-escape `<`, `>`, `&`,
    /// or U+2028/U+2029, which standard JSON decoders (including Go `json.Unmarshal`) accept.
    // go: InfoSyncer.StoreTopologyInfo L1
    pub async fn store_topology_info(&self) -> Result<(), Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(());
        };
        let info = self.get_local_server_info();
        let topology_info = info.as_topology_info();
        let payload =
            serde_json::to_string(&topology_info).map_err(|e| errors::new(e.to_string()))?;
        let key = format!(
            "{TopologyInformationPath}/{}{infoSuffix}",
            join_host_port(&info.ip, info.listening_port)
        );
        // Note: no lease is required on `/info`.
        put_kv_to_etcd(etcd, keyOpDefaultRetryCnt, &key, &payload, None).await?;
        // Initialize `/ttl`.
        self.update_topology_aliveness().await
    }

    /// Returns the most recently reported `min_start_ts`.
    // go: InfoSyncer.GetMinStartTS L1
    pub fn get_min_start_ts(&self) -> u64 {
        self.min_start_ts.load(Ordering::SeqCst)
    }

    // go: InfoSyncer.storeMinStartTS L1
    async fn store_min_start_ts(&self) -> Result<(), Error> {
        let Some(etcd) = self.unprefixed_etcd_cli.as_deref() else {
            return Ok(());
        };
        let Some(lease) = self.active_lease() else {
            return Err(errors::new("infoSyncer session is not initialized"));
        };
        let val = self.min_start_ts.load(Ordering::SeqCst).to_string();
        put_kv_to_etcd(
            etcd,
            keyOpDefaultRetryCnt,
            &self.min_start_ts_path,
            &val,
            Some(lease),
        )
        .await
    }

    /// Removes self server min start timestamp from `/tidb/server/minstartts/<ddl_id>`.
    // go: InfoSyncer.RemoveMinStartTS L1
    pub async fn remove_min_start_ts(&self) {
        let Some(etcd) = self.unprefixed_etcd_cli.as_deref() else {
            return;
        };
        if let Err(err) = delete_key_from_etcd(
            etcd,
            &self.min_start_ts_path,
            keyOpDefaultRetryCnt,
            keyOpDefaultTimeout,
        )
        .await
        {
            tidb_base::log_warn!("remove minStartTS failed", "error" => &err);
        }
    }

    /// Removes `/tidb/server/info/<ddl_id>` and `/tidb/server/minstartts/<ddl_id>` and revokes
    /// the active server-info lease on L2/L4 node-level refusal so cluster DDL owners never
    /// stall waiting for a refused node; [`Self::restart`] re-creates the lease on recovery.
    // glue: dual-lease revocation on L2/L4 refusal
    pub async fn revoke_lease_for_refusal(&self) {
        self.remove_server_info().await;
        self.remove_min_start_ts().await;
        self.close_session().await;
    }

    /// Stops the server-info etcd keepalive task and proactively revokes its session lease on
    /// shutdown (Go deletes `/tidb/server/info/<ddl_id>` via `RemoveServerInfo` and drops its
    /// session; proactively revoking the lease matches Go's observable removal without waiting
    /// for the 90s TTL to expire).
    // glue: clean server-info session lease teardown on Domain::close
    pub async fn close_session(&self) {
        let sess = self.session.write().take();
        let Some(sess) = sess else {
            return;
        };
        sess.stop();
        if let Some(etcd) = self.etcd_cli.as_deref() {
            let _ = etcd.revoke_lease(sess.lease(), keyOpDefaultTimeout).await;
        }
    }

    /// Computes the 4-way minimum active start timestamp across user sessions (plus cursors),
    /// internal sessions, `InfoCache` recent TS, and `tidb_kv::txn::get_min_inner_txn_start_ts`,
    /// clamped by `GCMaxWaitTime`, and stores it to `/tidb/server/minstartts/<ddl_id>`.
    // go: InfoSyncer.ReportMinStartTS L1
    pub async fn report_min_start_ts(&self, store: &dyn Storage) {
        let Some(sm) = self.get_session_manager() else {
            return;
        };
        let pl = sm.show_process_list();
        let inner_session_start_ts_list = sm.get_internal_session_start_ts_list();

        // Calculate the lower limit of the start timestamp to avoid extremely old transactions
        // delaying GC.
        let current_ver = match store.current_version(GlobalTxnScope).await {
            Ok(v) => v,
            Err(err) => {
                tidb_base::log_warn!("update minStartTS failed", "error" => &err);
                return;
            }
        };
        let now = tidb_kv::txn::get_time_from_ts(current_ver.ver);
        let gc_max_wait_ms = GCMaxWaitTime.load(Ordering::SeqCst).saturating_mul(1000);
        let start_ts_lower_limit = go_time_to_lower_limit_start_ts(now, gc_max_wait_ms);
        let mut min_start_ts = go_time_to_ts(now);
        tidb_base::log_debug!(
            "ReportMinStartTS",
            "initial minStartTS" => min_start_ts,
            "StartTSLowerLimit" => start_ts_lower_limit,
        );
        for info in pl.values() {
            if info
                .stmt_ctx
                .as_ref()
                .is_some_and(|sc| sc.is_ddl_job_in_queue)
            {
                // Ignore DDL sessions.
                continue;
            }
            if info.cur_txn_start_ts > start_ts_lower_limit && info.cur_txn_start_ts < min_start_ts
            {
                min_start_ts = info.cur_txn_start_ts;
            }
            if let Some(tracker) = &info.cursor_tracker {
                tracker.range_cursor(&mut |handle| {
                    let cursor_ts = handle.get_state().start_ts;
                    if cursor_ts > start_ts_lower_limit && cursor_ts < min_start_ts {
                        min_start_ts = cursor_ts;
                    }
                    true
                });
            }
        }

        // Optional transition hook (PoC MinStartTsTracker): clone Arc and release read lock
        // before invoking the callback.
        let extra_fn = self.extra_min_start_ts.read().as_ref().map(Arc::clone);
        if let Some(extra_fn) = extra_fn {
            for extra_ts in extra_fn() {
                if extra_ts > start_ts_lower_limit && extra_ts < min_start_ts {
                    min_start_ts = extra_ts;
                }
            }
        }

        for inner_ts in inner_session_start_ts_list {
            tidb_base::log_debug!(
                "ReportMinStartTS",
                "Internal Session Transaction StartTS" => inner_ts,
            );
            tidb_kv::txn::print_long_time_internal_txn(now, inner_ts, false);
            if inner_ts > start_ts_lower_limit && inner_ts < min_start_ts {
                min_start_ts = inner_ts;
            }
        }

        if let Some(info_cache) = &self.info_cache {
            let schema_ts = info_cache.get_and_reset_recent_info_schema_ts(current_ver.ver);
            tidb_base::log_debug!(
                "ReportMinStartTS",
                "InfoSchema Recent StartTS" => schema_ts,
            );
            if schema_ts > start_ts_lower_limit && schema_ts < min_start_ts {
                min_start_ts = schema_ts;
            }
        }

        let final_min_start_ts =
            tidb_kv::txn::get_min_inner_txn_start_ts(now, start_ts_lower_limit, min_start_ts);
        self.min_start_ts
            .store(final_min_start_ts, Ordering::SeqCst);

        if let Err(err) = self.store_min_start_ts().await {
            tidb_base::log_warn!("update minStartTS failed", "error" => &err);
        }
        tidb_base::log_debug!(
            "ReportMinStartTS",
            "final minStartTS" => final_min_start_ts,
        );
    }

    /// Returns a watch channel signaling when the server-info etcd session ends.
    // go: InfoSyncer.Done L2 (tokio::sync::watch::Receiver<bool> for Go <-chan struct{})
    pub fn done(&self) -> watch::Receiver<bool> {
        if self.etcd_cli.is_none() {
            return self.never_done_tx.subscribe();
        }
        match self.session.read().as_ref() {
            Some(s) => s.done(),
            None => {
                let (_tx, rx) = watch::channel(true);
                rx
            }
        }
    }

    /// Returns a watch channel signaling when the topology etcd session ends.
    // go: InfoSyncer.TopologyDone L2 (tokio::sync::watch::Receiver<bool> for Go <-chan struct{})
    pub fn topology_done(&self) -> watch::Receiver<bool> {
        if self.etcd_cli.is_none() {
            return self.never_done_tx.subscribe();
        }
        match self.topology_session.read().as_ref() {
            Some(s) => s.done(),
            None => {
                let (_tx, rx) = watch::channel(true);
                rx
            }
        }
    }

    /// Restarts the server-info etcd session and re-stores `/tidb/server/info/<ddl_id>`.
    // go: InfoSyncer.Restart L1
    pub async fn restart(&self) -> Result<(), Error> {
        let _guard = self.restart_lock.lock().await;
        self.new_session_and_store_server_info(NEW_SESSION_DEFAULT_RETRY_CNT)
            .await
    }

    /// Restarts the server-info etcd session only if `self.done()` indicates no active session
    /// (serialized by `restart_lock` to avoid racing concurrent recovery in `reload_at` and
    /// `info_syncer_keeper`).
    // glue: idempotent post-refusal InfoSyncer session recovery
    pub async fn restart_if_done(&self) -> Result<(), Error> {
        if self.etcd_cli.is_none() {
            return Ok(());
        }
        let _guard = self.restart_lock.lock().await;
        if *self.done().borrow() {
            self.new_session_and_store_server_info(NEW_SESSION_DEFAULT_RETRY_CNT)
                .await?;
        }
        Ok(())
    }

    /// Restarts the topology etcd session and re-stores `/topology/tidb/<ip>:<listening_port>/{info,ttl}`.
    // go: InfoSyncer.RestartTopology L1
    pub async fn restart_topology(&self) -> Result<(), Error> {
        self.new_topology_session_and_store_server_info(NEW_SESSION_DEFAULT_RETRY_CNT)
            .await
    }

    /// Reads all `/topology/tidb/*/info` records from etcd.
    // go: InfoSyncer.GetAllTiDBTopology L1
    pub async fn get_all_tidb_topology(&self) -> Result<Vec<TopologyInfo>, Error> {
        let mut topos = Vec::new();
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(topos);
        };
        let kvs = etcd
            .get(TopologyInformationPath, true, false, keyOpDefaultTimeout)
            .await?;
        for kv in kvs {
            let key = String::from_utf8_lossy(&kv.key);
            if !key.ends_with(infoSuffix) {
                continue;
            }
            let topo: TopologyInfo =
                serde_json::from_slice(&kv.value).map_err(|e| errors::new(e.to_string()))?;
            topos.push(topo);
        }
        Ok(topos)
    }

    // go: InfoSyncer.newSessionAndStoreServerInfo L1
    async fn new_session_and_store_server_info(&self, retry_cnt: usize) -> Result<(), Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(());
        };
        let log_prefix = format!("[Info-syncer] {}", self.server_info_path);
        let session = new_etcd_session(etcd, &log_prefix, retry_cnt, SESSION_TTL).await?;
        if let Some(old) = self.session.write().replace(session) {
            old.stop();
        }
        self.store_server_info().await
    }

    // go: InfoSyncer.newTopologySessionAndStoreServerInfo L1
    async fn new_topology_session_and_store_server_info(
        &self,
        retry_cnt: usize,
    ) -> Result<(), Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(());
        };
        let info = self.get_local_server_info();
        let log_prefix = format!(
            "[topology-syncer] {TopologyInformationPath}/{}",
            join_host_port(&info.ip, info.listening_port)
        );
        let session = new_etcd_session(etcd, &log_prefix, retry_cnt, TopologySessionTTL).await?;
        *self.topology_session.write() = Some(session);
        self.store_topology_info().await
    }

    /// Refreshes `/topology/tidb/<ip>:<listening_port>/ttl` with current Unix nanoseconds under
    /// the 45s topology session lease.
    // go: InfoSyncer.updateTopologyAliveness L1
    pub async fn update_topology_aliveness(&self) -> Result<(), Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(());
        };
        let Some(lease) = self
            .topology_session
            .read()
            .as_ref()
            .map(EtcdSession::lease)
        else {
            return Err(errors::new("topology session is not initialized"));
        };
        let info = self.get_local_server_info();
        let key = format!(
            "{TopologyInformationPath}/{}/ttl",
            join_host_port(&info.ip, info.listening_port)
        );
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
            .to_string();
        put_kv_to_etcd(etcd, keyOpDefaultRetryCnt, &key, &nanos, Some(lease)).await
    }

    // go: InfoSyncer.getPrometheusAddr L2 (injectable async HTTP GET instead of blocking net/http)
    pub async fn get_prometheus_addr(&self) -> Result<String, Error> {
        let pd_addrs = match self.etcd_cli.as_deref() {
            Some(etcd) => etcd.endpoints(),
            None => Vec::new(),
        };
        if pd_addrs.is_empty() {
            return Err(errors::new("pd unavailable"));
        }
        let url = compose_url(&pd_addrs[0], PD_HTTP_CONFIG_PATH);
        let http_get = Arc::clone(&*self.http_get.read());
        let body = http_get(url).await?;
        let metric_storage: PdConfigMetricStorage =
            serde_json::from_str(&body).map_err(|e| errors::new(e.to_string()))?;
        let mut res = metric_storage.pd_server.metric_storage;

        if res.is_empty() {
            let values = self
                .get_prometheus_addr_from_etcd(TopologyPrometheus)
                .await?;
            if values.is_empty() {
                return Err(err_prometheus_addr_is_not_set());
            }
            let prom: PrometheusTopology =
                serde_json::from_str(&values).map_err(|e| errors::new(e.to_string()))?;
            res = format!("http://{}", join_host_port(&prom.ip, prom.port));
        }

        {
            let mut cache = self.prometheus_cache.write();
            cache.addr = res.clone();
            cache.modify_time = Some(Instant::now());
        }
        Ok(res)
    }

    // go: InfoSyncer.getPrometheusAddrFromEtcd L1
    async fn get_prometheus_addr_from_etcd(&self, key: &str) -> Result<String, Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(String::new());
        };
        let kvs = etcd.get(key, false, false, keyOpDefaultTimeout).await?;
        if let Some(first) = kvs.first() {
            return Ok(String::from_utf8_lossy(&first.value).into_owned());
        }
        Ok(String::new())
    }

    // go: InfoSyncer.getTiProxyServerInfo L1
    pub async fn get_tiproxy_server_info(
        &self,
    ) -> Result<HashMap<String, TiProxyServerInfo>, Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(HashMap::new());
        };
        let mut last_err = None;
        let mut all_info = HashMap::new();
        for _ in 0..keyOpDefaultRetryCnt {
            match etcd
                .get(TopologyTiProxy, true, false, keyOpDefaultTimeout)
                .await
            {
                Err(err) => {
                    tidb_base::log_info!(
                        "get key failed",
                        "key" => TopologyTiProxy,
                        "error" => &err,
                    );
                    last_err = Some(err);
                    tokio::time::sleep(RequestRetryInterval).await;
                    continue;
                }
                Ok(kvs) => {
                    for kv in kvs {
                        let key = String::from_utf8_lossy(&kv.key);
                        if !key.ends_with(infoSuffix) {
                            continue;
                        }
                        let prefix_len = TopologyTiProxy.len() + 1;
                        let suffix_start = key.len().saturating_sub(infoSuffix.len());
                        if prefix_len > suffix_start {
                            continue;
                        }
                        let addr = key[prefix_len..suffix_start].to_owned();
                        match serde_json::from_slice::<TiProxyServerInfo>(&kv.value) {
                            Ok(info) => {
                                all_info.insert(addr, info);
                            }
                            Err(e) => {
                                let err = errors::new(e.to_string());
                                let val_str = String::from_utf8_lossy(&kv.value);
                                tidb_base::log_info!(
                                    "unmarshal key failed",
                                    "key" => key.as_ref(),
                                    "value" => val_str.as_ref(),
                                    "error" => &err,
                                );
                                return Err(err);
                            }
                        }
                    }
                    return Ok(all_info);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| errors::new("get tiproxy server info failed")))
    }

    // go: InfoSyncer.getTiCDCServerInfo L1
    pub async fn get_ticdc_server_info(&self) -> Result<Vec<TiCDCInfo>, Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(Vec::new());
        };
        let mut last_err = None;
        let mut all_info = Vec::new();
        for _ in 0..keyOpDefaultRetryCnt {
            match etcd
                .get(TopologyTiCDC, true, false, keyOpDefaultTimeout)
                .await
            {
                Err(err) => {
                    tidb_base::log_info!(
                        "get key failed",
                        "key" => TopologyTiCDC,
                        "error" => &err,
                    );
                    last_err = Some(err);
                    tokio::time::sleep(RequestRetryInterval).await;
                    continue;
                }
                Ok(kvs) => {
                    for kv in kvs {
                        let key = String::from_utf8_lossy(&kv.key);
                        let key_parts: Vec<&str> = key.split('/').collect();
                        if key_parts.len() < 3 {
                            tidb_base::log_info!("invalid ticdc key", "key" => key.as_ref());
                            continue;
                        }
                        let cluster_id = key_parts[1].to_owned();
                        match serde_json::from_slice::<TiCDCInfo>(&kv.value) {
                            Ok(mut info) => {
                                info.version = info
                                    .version
                                    .strip_prefix('v')
                                    .unwrap_or(&info.version)
                                    .to_owned();
                                info.cluster_id = cluster_id;
                                all_info.push(info);
                            }
                            Err(e) => {
                                let err = errors::new(e.to_string());
                                let val_str = String::from_utf8_lossy(&kv.value);
                                tidb_base::log_info!(
                                    "unmarshal key failed",
                                    "key" => key.as_ref(),
                                    "value" => val_str.as_ref(),
                                    "error" => &err,
                                );
                                return Err(err);
                            }
                        }
                    }
                    return Ok(all_info);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| errors::new("get ticdc server info failed")))
    }

    /// Updates this `InfoSyncer`'s labels, enforcing `"role": "read-only"` (`D1`), skipping etcd
    /// writes when no value changed, committing memory only after etcd PUT succeeds, and
    /// refreshing `/topology/tidb/.../info` when topology registration is active.
    // glue: instance method backing UpdateServerLabel
    pub async fn update_server_label_inner(
        &self,
        labels: &BTreeMap<String, String>,
    ) -> Result<(), Error> {
        let Some(etcd) = self.etcd_cli.as_deref() else {
            return Ok(());
        };
        let mut dynamic_info = self.clone_dynamic_server_info();
        let mut changed = false;
        for (k, v) in labels {
            if k == READ_ONLY_LABEL_KEY {
                // D1 invariant: `role=read-only` cannot be overwritten via `/labels`.
                continue;
            }
            if dynamic_info.labels.get(k).map(String::as_str) != Some(v.as_str()) {
                changed = true;
                dynamic_info.labels.insert(k.clone(), v.clone());
            }
        }
        if dynamic_info
            .labels
            .get(READ_ONLY_LABEL_KEY)
            .map(String::as_str)
            != Some(READ_ONLY_LABEL_VALUE)
        {
            changed = true;
            enforce_read_only_label(&mut dynamic_info.labels);
        }
        if !changed {
            return Ok(());
        }
        let Some(lease) = self.active_lease() else {
            return Err(errors::new("infoSyncer session is not initialized"));
        };
        let mut info = (*self.get_local_server_info()).clone_info();
        info.labels = dynamic_info.labels.clone();
        let info_buf = info.marshal()?;
        let payload = String::from_utf8(info_buf).map_err(|e| errors::new(e.to_string()))?;
        put_kv_to_etcd(
            etcd,
            keyOpDefaultRetryCnt,
            &self.server_info_path,
            &payload,
            Some(lease),
        )
        .await?;
        // Only update in-memory DynamicServerInfo after etcd PUT succeeds.
        self.set_dynamic_server_info(dynamic_info);
        // Keep `/topology/tidb/<ip>:<listening_port>/info` labels in sync when enabled.
        if self.topology_session.read().is_some() {
            self.store_topology_info().await?;
        }
        Ok(())
    }

    /// Returns the local `ServerInfo` snapshot.
    // go: InfoSyncer.getLocalServerInfo L1
    pub fn get_local_server_info(&self) -> Arc<ServerInfo> {
        Arc::clone(&*self.info.read())
    }

    /// Returns a deep clone of the dynamic portion (`labels`) of local `ServerInfo`.
    // go: InfoSyncer.cloneDynamicServerInfo L1
    pub fn clone_dynamic_server_info(&self) -> DynamicServerInfo {
        DynamicServerInfo {
            labels: self.info.read().labels.clone(),
        }
        .clone_dynamic()
    }

    /// Atomically replaces the dynamic portion (`labels`) of local `ServerInfo`.
    // go: InfoSyncer.setDynamicServerInfo L1
    pub fn set_dynamic_server_info(&self, ds: DynamicServerInfo) {
        let mut guard = self.info.write();
        let mut new_info = (**guard).clone_info();
        new_info.labels = ds.labels;
        *guard = Arc::new(new_info);
    }
}

impl ServerInfoProvider for InfoSyncer {
    // glue: InfoSyncer implements tidb_kv::ServerInfoProvider for D07.2-1
    fn get_all_server_info(&self) -> KvFuture<'_, Vec<TiDBServerEndpoint>> {
        Box::pin(async move {
            let map = InfoSyncer::get_all_server_info(self).await?;
            let mut endpoints: Vec<TiDBServerEndpoint> = map
                .into_values()
                .map(|info| TiDBServerEndpoint {
                    server_id: info.current_server_id(),
                    ddl_id: info.ddl_id,
                    ip: info.ip,
                    status_port: info.status_port,
                })
                .collect();
            endpoints.sort_by(|a, b| a.ddl_id.cmp(&b.ddl_id));
            Ok(endpoints)
        })
    }
}

// ---------------------------------------------------------------------------
// Package-level functions (exact Go pkg/domain/infosync/info.go symbols)
// ---------------------------------------------------------------------------

/// Initializes a new [`InfoSyncer`], registers `/tidb/server/info/<ddl_id>` (and
/// `/topology/tidb/<ip>:<listening_port>/{info,ttl}` unless `skip_register_to_dashboard` is
/// `true`), and installs it as the process-global `InfoSyncer` and `ServerInfoProvider`.
// go: GlobalInfoSyncerInit L2 (read-only node omits PD write/TiFlash managers; D1 default topology)
pub async fn global_info_syncer_init(
    id: String,
    server_id_getter: Option<ServerIdGetter>,
    etcd_cli: Option<Arc<dyn EtcdBackend>>,
    unprefixed_etcd_cli: Option<Arc<dyn EtcdBackend>>,
    skip_register_to_dashboard: bool,
    info_cache: Option<Arc<dyn InfoSchemaMinTs>>,
) -> Result<Arc<InfoSyncer>, Error> {
    let info = get_server_info(&id, server_id_getter);
    let (never_done_tx, _) = watch::channel(false);
    let syncer = Arc::new(InfoSyncer {
        etcd_cli,
        unprefixed_etcd_cli,
        info: RwLock::new(Arc::new(info)),
        server_info_path: format!("{ServerInformationPath}/{id}"),
        min_start_ts: AtomicU64::new(0),
        min_start_ts_path: format!("{ServerMinStartTSPath}/{id}"),
        session_mgr: RwLock::new(None),
        session: RwLock::new(None),
        external_lease: RwLock::new(None),
        topology_session: RwLock::new(None),
        never_done_tx,
        prometheus_cache: RwLock::new(PrometheusCache {
            addr: String::new(),
            modify_time: None,
        }),
        info_cache,
        extra_min_start_ts: RwLock::new(None),
        http_get: RwLock::new(default_http_get_fn()),
        ddl_owner_cache: DdlOwnerCache::new(),
        upgrade_guard: RwLock::new(None),
        restart_lock: tokio::sync::Mutex::new(()),
    });
    syncer.init(skip_register_to_dashboard).await?;
    set_global_info_syncer(Some(Arc::clone(&syncer)));
    Ok(syncer)
}

/// Gets self server information from the global [`InfoSyncer`].
// go: GetServerInfo L1
pub fn get_server_info_global() -> Result<Arc<ServerInfo>, Error> {
    let is = get_global_info_syncer()?;
    Ok(is.get_local_server_info())
}

/// Gets specified server information by `ddl_id` from the global [`InfoSyncer`].
// go: GetServerInfoByID L1
pub async fn get_server_info_by_id(id: &str) -> Result<ServerInfo, Error> {
    let is = get_global_info_syncer()?;
    is.get_server_info_by_id(id).await
}

/// Gets all TiDB servers' information from the global [`InfoSyncer`].
// go: GetAllServerInfo L1
pub async fn get_all_server_info() -> Result<HashMap<String, ServerInfo>, Error> {
    let is = get_global_info_syncer()?;
    is.get_all_server_info().await
}

/// Updates labels on the global [`InfoSyncer`] (preserving `"role": "read-only"` per `D1`).
// go: UpdateServerLabel L2 (preserves D1 role=read-only label and refreshes topology info)
pub async fn update_server_label(labels: &BTreeMap<String, String>) -> Result<(), Error> {
    let is = get_global_info_syncer()?;
    is.update_server_label_inner(labels).await
}

/// Handles a PD HTTP response, decoding JSON on 200, ignoring 404/412 with a WARN log, and
/// returning [`err_http_service_error`] for any other non-200 status.
// go: pdResponseHandler L1
pub fn pd_response_handler<T: serde::de::DeserializeOwned>(
    resp: &PdHttpResponse,
    res: Option<&mut T>,
) -> Result<(), Error> {
    if resp.status_code == 200 {
        if let Some(target) = res
            && !resp.body.is_empty()
        {
            *target = serde_json::from_slice(&resp.body).map_err(|e| errors::new(e.to_string()))?;
        }
        return Ok(());
    }
    tidb_base::log_warn!(
        "response not 200",
        "method" => resp.method.as_str(),
        "host" => resp.host.as_str(),
        "url" => resp.url.as_str(),
        "http status" => resp.status_code,
    );
    if resp.status_code != 404 && resp.status_code != 412 {
        let body_str = String::from_utf8_lossy(&resp.body);
        return Err(err_http_service_error(&body_str));
    }
    Ok(())
}

/// Gets the cluster Prometheus address (cached for `TablePrometheusCacheExpiry = 10s`).
// go: GetPrometheusAddr L1
pub async fn get_prometheus_addr() -> Result<String, Error> {
    let is = get_global_info_syncer()?;
    {
        let cache = is.prometheus_cache.read();
        if let Some(modified) = cache.modify_time
            && modified.elapsed() < TablePrometheusCacheExpiry
        {
            return Ok(cache.addr.clone());
        }
    }
    is.get_prometheus_addr().await
}

/// Reads `ServerInfo` entries from etcd (`retry_cnt` x `timeout`, sleeping `200ms` on transport
/// errors; immediately failing without retry on JSON unmarshal errors). Keyed by `info.ddl_id`.
// go: getInfo L1
pub async fn get_info(
    etcd: &dyn EtcdBackend,
    key: &str,
    retry_cnt: usize,
    timeout: Duration,
    prefix: bool,
) -> Result<HashMap<String, ServerInfo>, Error> {
    let mut last_err = None;
    let mut all_info = HashMap::new();
    for _ in 0..retry_cnt.max(1) {
        match etcd.get(key, prefix, false, timeout).await {
            Err(err) => {
                tidb_base::log_info!(
                    "get key failed",
                    "key" => key,
                    "error" => &err,
                );
                last_err = Some(err);
                tokio::time::sleep(RequestRetryInterval).await;
                continue;
            }
            Ok(kvs) => {
                for kv in kvs {
                    let mut info = ServerInfo::default();
                    if let Err(err) = info.unmarshal(&kv.value) {
                        let kv_key = String::from_utf8_lossy(&kv.key);
                        let kv_val = String::from_utf8_lossy(&kv.value);
                        tidb_base::log_info!(
                            "get key failed",
                            "key" => kv_key.as_ref(),
                            "value" => kv_val.as_ref(),
                            "error" => &err,
                        );
                        return Err(err);
                    }
                    all_info.insert(info.ddl_id.clone(), info);
                }
                return Ok(all_info);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| errors::new("get info from etcd failed")))
}

/// Constructs self `ServerInfo` from the global config, automatically enforcing
/// `"role": "read-only"` (`D1`).
// go: getServerInfo L2 (injects D1 role=read-only label and ADR 0005 disable_rpc)
pub fn get_server_info(id: &str, server_id_getter: Option<ServerIdGetter>) -> ServerInfo {
    let cfg = tidb_base::config::get_global_config();
    let mut labels = cfg.labels.clone().unwrap_or_default();
    enforce_read_only_label(&mut labels);
    let start_timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let initial_server_id = server_id_getter.as_ref().map_or(0, |f| f());
    let has_status_server = cfg.status.report_status && cfg.status.status_port > 0;
    ServerInfo {
        version: resolved_server_version(),
        git_hash: GIT_HASH.to_owned(),
        ddl_id: id.to_owned(),
        ip: cfg.advertise_address.clone(),
        listening_port: cfg.port as u32,
        status_port: cfg.status.status_port as u32,
        lease: cfg.lease.clone(),
        start_timestamp,
        server_id: initial_server_id,
        labels,
        disable_rpc: !has_status_server,
        server_id_getter,
    }
}

/// Registers an internal session with the global [`InfoSyncer`]'s [`SessionManager`].
// go: StoreInternalSession L1
pub fn store_internal_session(se: Arc<dyn InternalSession>) -> bool {
    let Ok(is) = get_global_info_syncer() else {
        return false;
    };
    let Some(sm) = is.get_session_manager() else {
        return false;
    };
    sm.store_internal_session(se);
    true
}

/// Deletes an internal session from the global [`InfoSyncer`]'s [`SessionManager`].
// go: DeleteInternalSession L1
pub fn delete_internal_session(se_id: usize) {
    let Ok(is) = get_global_info_syncer() else {
        return;
    };
    let Some(sm) = is.get_session_manager() else {
        return;
    };
    sm.delete_internal_session(se_id);
}

/// Gets all TiProxy server info from etcd via the global [`InfoSyncer`].
// go: GetTiProxyServerInfo L1
pub async fn get_tiproxy_server_info() -> Result<HashMap<String, TiProxyServerInfo>, Error> {
    let is = get_global_info_syncer()?;
    is.get_tiproxy_server_info().await
}

/// Gets all TiCDC server info from etcd via the global [`InfoSyncer`].
// go: GetTiCDCServerInfo L1
pub async fn get_ticdc_server_info() -> Result<Vec<TiCDCInfo>, Error> {
    let is = get_global_info_syncer()?;
    is.get_ticdc_server_info().await
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// glue: resolves TiDBReleaseVersion falling back to compile-time R35 version before init_version
fn resolved_release_version() -> String {
    let v = tidb_base::mysql::TiDBReleaseVersion.read().clone();
    if v == "v8.4.0-this-is-a-placeholder" {
        TIDB_RELEASE.to_owned()
    } else {
        v
    }
}

// glue: resolves ServerVersion falling back to compile-time R35 version before init_version
fn resolved_server_version() -> String {
    let v = tidb_base::mysql::ServerVersion.read().clone();
    if v.ends_with("v8.4.0-this-is-a-placeholder") {
        version_string()
    } else {
        v
    }
}

// glue: oracle.GoTimeToTS arithmetic (physical ms << 18)
fn go_time_to_ts(t: SystemTime) -> u64 {
    let ms = t.duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64;
    ms << 18
}

// glue: oracle.GoTimeToLowerLimitStartTS arithmetic
fn go_time_to_lower_limit_start_ts(t: SystemTime, max_wait_ms: i64) -> u64 {
    let now_ms = t.duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64;
    let wait_ms = max_wait_ms.max(0) as u64;
    now_ms.saturating_sub(wait_ms) << 18
}

// glue: util.ComposeURL equivalent for PD HTTP URL composition
fn compose_url(endpoint: &str, path: &str) -> String {
    let base = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.trim_end_matches('/').to_owned()
    } else {
        format!("http://{}", endpoint.trim_end_matches('/'))
    };
    let path = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/{path}")
    };
    format!("{base}{path}")
}

// glue: split host[:port] or [ipv6][:port] for default_http_get_fn TCP dialing
fn split_http_host_port(host_port: &str) -> (&str, u16) {
    if let Some(rest) = host_port.strip_prefix('[') {
        if let Some((host, after)) = rest.split_once(']') {
            let port = after
                .strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or(80);
            return (host, port);
        }
    } else if let Some((host, port_str)) = host_port.rsplit_once(':')
        && let Ok(port) = port_str.parse::<u16>()
    {
        return (host, port);
    }
    (host_port, 80)
}

// glue: lightweight HTTP/1.1 GET over tokio::net::TcpStream (zero extra crates)
fn default_http_get_fn() -> HttpGetFn {
    Arc::new(|url: String| {
        Box::pin(async move {
            let get_err = |cause: &str| errors::new(format!("Get \"{url}\": {cause}"));
            let stripped = url
                .strip_prefix("http://")
                .ok_or_else(|| errors::new(format!("unsupported URL scheme: {url}")))?;
            let (host_port, path) = match stripped.find('/') {
                Some(idx) => (&stripped[..idx], &stripped[idx..]),
                None => (stripped, "/"),
            };
            let (host, port) = split_http_host_port(host_port);
            let mut stream = tokio::time::timeout(
                Duration::from_secs(5),
                crate::prometheus::connect_tcp_go(host, port),
            )
            .await
            .map_err(|_| get_err(&format!("dial tcp {host_port}: i/o timeout")))?
            .map_err(|e| get_err(&e))?;
            let local = stream.local_addr().ok();
            let remote = stream.peer_addr().ok();
            let req =
                format!("GET {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n");
            tokio::time::timeout(Duration::from_secs(5), stream.write_all(req.as_bytes()))
                .await
                .map_err(|_| get_err("context deadline exceeded"))?
                .map_err(|e| get_err(&gonet::conn_io_error("write", local, remote, &e)))?;
            let mut raw = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw))
                .await
                .map_err(|_| get_err("context deadline exceeded"))?
                .map_err(|e| get_err(&gonet::conn_io_error("read", local, remote, &e)))?;
            if raw.is_empty() {
                return Err(get_err("EOF"));
            }
            let header_end = raw
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .ok_or_else(|| get_err("unexpected EOF"))?;
            let headers = String::from_utf8_lossy(&raw[..header_end]);
            let body = &raw[header_end + 4..];
            if headers
                .to_ascii_lowercase()
                .contains("transfer-encoding: chunked")
            {
                decode_chunked_body(body)
            } else {
                Ok(String::from_utf8_lossy(body).into_owned())
            }
        })
    })
}

// glue: minimal HTTP/1.1 chunked transfer-encoding decoder
fn decode_chunked_body(mut input: &[u8]) -> Result<String, Error> {
    let mut out = Vec::new();
    while !input.is_empty() {
        let Some(crlf) = input.windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let size_line = std::str::from_utf8(&input[..crlf])
            .map_err(|e| errors::new(e.to_string()))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(size_line, 16)
            .map_err(|e| errors::new(format!("invalid chunk size: {e}")))?;
        input = &input[crlf + 2..];
        if size == 0 {
            break;
        }
        if input.len() < size {
            return Err(errors::new("truncated chunked HTTP body"));
        }
        out.extend_from_slice(&input[..size]);
        input = &input[size..];
        if input.starts_with(b"\r\n") {
            input = &input[2..];
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TEST_GLOBAL_LOCK as GLOBAL_TEST_LOCK;
    use parking_lot::Mutex;
    use std::sync::atomic::AtomicUsize;
    use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
    use tidb_kv::version::Version;
    use tidb_sessionctx::session_mgr::ProcessInfo;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;

    struct GlobalSyncerGuard;
    impl Drop for GlobalSyncerGuard {
        fn drop(&mut self) {
            set_global_info_syncer(None);
        }
    }

    #[derive(Default)]
    struct MockEtcdState {
        kvs: BTreeMap<String, (Vec<u8>, Option<i64>, u64)>,
        next_create_rev: u64,
        next_lease_id: i64,
        fail_put: bool,
        fail_get_remaining: usize,
        put_count: usize,
        watch_senders: Vec<(String, mpsc::Sender<()>)>,
    }

    struct MockEtcd {
        endpoints: Vec<String>,
        state: Mutex<MockEtcdState>,
    }

    impl MockEtcd {
        fn new(endpoints: Vec<String>) -> Arc<Self> {
            Arc::new(Self {
                endpoints,
                state: Mutex::new(MockEtcdState {
                    next_create_rev: 1,
                    next_lease_id: 100,
                    ..Default::default()
                }),
            })
        }

        fn insert_raw(&self, key: &str, val: &[u8]) {
            let mut st = self.state.lock();
            let rev = st.next_create_rev;
            st.next_create_rev += 1;
            st.kvs.insert(key.to_owned(), (val.to_vec(), None, rev));
            st.watch_senders.retain(|(prefix, tx)| {
                if key.starts_with(prefix) {
                    tx.try_send(()).is_ok()
                } else {
                    !tx.is_closed()
                }
            });
        }

        fn get_raw(&self, key: &str) -> Option<(Vec<u8>, Option<i64>)> {
            self.state
                .lock()
                .kvs
                .get(key)
                .map(|(v, l, _)| (v.clone(), *l))
        }

        fn put_count(&self) -> usize {
            self.state.lock().put_count
        }
    }

    impl EtcdBackend for MockEtcd {
        fn endpoints(&self) -> Vec<String> {
            self.endpoints.clone()
        }

        fn get(
            &self,
            key: &str,
            prefix: bool,
            first_create: bool,
            _timeout: Duration,
        ) -> BoxFuture<'_, Result<Vec<EtcdKv>, Error>> {
            let key = key.to_owned();
            Box::pin(async move {
                let mut st = self.state.lock();
                if st.fail_get_remaining > 0 {
                    st.fail_get_remaining -= 1;
                    return Err(errors::new("injected etcd get failure"));
                }
                let mut matched: Vec<(u64, EtcdKv)> = if prefix || first_create {
                    st.kvs
                        .iter()
                        .filter(|(k, _)| k.starts_with(&key))
                        .map(|(k, (v, _, rev))| {
                            (
                                *rev,
                                EtcdKv {
                                    key: k.as_bytes().to_vec(),
                                    value: v.clone(),
                                },
                            )
                        })
                        .collect()
                } else {
                    st.kvs
                        .get(&key)
                        .map(|(v, _, rev)| {
                            vec![(
                                *rev,
                                EtcdKv {
                                    key: key.as_bytes().to_vec(),
                                    value: v.clone(),
                                },
                            )]
                        })
                        .unwrap_or_default()
                };
                if first_create {
                    matched.sort_by_key(|(rev, _)| *rev);
                    matched.truncate(1);
                }
                Ok(matched.into_iter().map(|(_, kv)| kv).collect())
            })
        }

        fn put(
            &self,
            key: &str,
            value: &str,
            lease: Option<i64>,
            _timeout: Duration,
        ) -> BoxFuture<'_, Result<(), Error>> {
            let key = key.to_owned();
            let value = value.as_bytes().to_vec();
            Box::pin(async move {
                let mut st = self.state.lock();
                if st.fail_put {
                    return Err(errors::new("injected etcd put failure"));
                }
                st.put_count += 1;
                let rev = st.next_create_rev;
                st.next_create_rev += 1;
                st.kvs.insert(key.clone(), (value, lease, rev));
                st.watch_senders.retain(|(prefix, tx)| {
                    if key.starts_with(prefix) {
                        tx.try_send(()).is_ok()
                    } else {
                        !tx.is_closed()
                    }
                });
                Ok(())
            })
        }

        fn put_mono_once(
            &self,
            key: &str,
            value: &str,
            lease: Option<i64>,
            timeout: Duration,
        ) -> BoxFuture<'_, Result<bool, Error>> {
            let fut = self.put(key, value, lease, timeout);
            Box::pin(async move {
                fut.await?;
                Ok(true)
            })
        }

        fn delete(&self, key: &str, _timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
            let key = key.to_owned();
            Box::pin(async move {
                self.state.lock().kvs.remove(&key);
                Ok(())
            })
        }

        fn new_session(&self, _ttl_secs: i64) -> BoxFuture<'_, Result<EtcdSession, Error>> {
            Box::pin(async move {
                let mut st = self.state.lock();
                st.next_lease_id += 1;
                let lease_id = st.next_lease_id;
                let (_tx, done_rx) = watch::channel(false);
                Ok(EtcdSession::new(lease_id, done_rx, None))
            })
        }

        fn revoke_lease(
            &self,
            lease_id: i64,
            _timeout: Duration,
        ) -> BoxFuture<'_, Result<(), Error>> {
            Box::pin(async move {
                let mut st = self.state.lock();
                st.kvs.retain(|_, (_, lease, _)| *lease != Some(lease_id));
                Ok(())
            })
        }

        fn watch_key(&self, key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
            let key = key.to_owned();
            Box::pin(async move {
                let (tx, rx) = mpsc::channel(16);
                self.state.lock().watch_senders.push((key, tx));
                Ok(rx)
            })
        }

        fn watch_prefix(&self, prefix: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
            let prefix = prefix.to_owned();
            Box::pin(async move {
                let (tx, rx) = mpsc::channel(16);
                self.state.lock().watch_senders.push((prefix, tx));
                Ok(rx)
            })
        }
    }

    struct MockStorage {
        current_ts: u64,
    }

    impl Storage for MockStorage {
        fn begin<'a>(&'a self, _opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(errors::new("mock begin unused")) })
        }
        fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
            unimplemented!("mock snapshot unused")
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!("mock client unused")
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mock-store".to_owned()
        }
        fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
            let ts = self.current_ts;
            Box::pin(async move { Ok(Version { ver: ts }) })
        }
        fn name(&self) -> String {
            "mock".to_owned()
        }
        fn describe(&self) -> String {
            "mock".to_owned()
        }
        fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
            0
        }
    }

    struct MockInternalSession {
        id: usize,
        ts: u64,
    }

    impl InternalSession for MockInternalSession {
        fn id(&self) -> usize {
            self.id
        }
        fn start_ts(&self) -> u64 {
            self.ts
        }
    }

    struct MockSessionMgr {
        process_list: Mutex<HashMap<u64, Arc<ProcessInfo>>>,
        internal_sessions: Mutex<BTreeMap<usize, Arc<dyn InternalSession>>>,
    }

    impl MockSessionMgr {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                process_list: Mutex::new(HashMap::new()),
                internal_sessions: Mutex::new(BTreeMap::new()),
            })
        }
    }

    impl SessionManager for MockSessionMgr {
        fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
            self.process_list.lock().clone()
        }
        fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
            self.process_list.lock().get(&id).map(Arc::clone)
        }
        fn kill(&self, _: u64, _: bool, _: bool, _: bool) {}
        fn kill_all_connections(&self) {}
        fn server_id(&self) -> u64 {
            1
        }
        fn store_internal_session(&self, se: Arc<dyn InternalSession>) {
            self.internal_sessions.lock().insert(se.id(), se);
        }
        fn delete_internal_session(&self, se_id: usize) {
            self.internal_sessions.lock().remove(&se_id);
        }
        fn get_internal_session_start_ts_list(&self) -> Vec<u64> {
            self.internal_sessions
                .lock()
                .values()
                .map(|s| s.start_ts())
                .filter(|&ts| ts != 0)
                .collect()
        }
    }

    #[test]
    fn server_info_go_json_round_trip_and_null_labels() {
        let go_json = r#"{"version":"8.0.11-TiDB-v8.5.8","git_hash":"8b857efa20363d50a8fa2ea7dd9809a85a61b115","ddl_id":"f989950c-7c23-42e3-84c0-42c797d4063c","ip":"127.0.0.1","listening_port":29000,"status_port":35080,"lease":"45s","start_timestamp":1793090405,"server_id":841,"labels":{}}"#;
        let expected_with_disable_rpc = r#"{"version":"8.0.11-TiDB-v8.5.8","git_hash":"8b857efa20363d50a8fa2ea7dd9809a85a61b115","ddl_id":"f989950c-7c23-42e3-84c0-42c797d4063c","ip":"127.0.0.1","listening_port":29000,"status_port":35080,"lease":"45s","start_timestamp":1793090405,"server_id":841,"labels":{},"disable_rpc":false}"#;
        let mut info = ServerInfo::default();
        info.unmarshal(go_json.as_bytes()).unwrap();
        assert_eq!(info.ddl_id, "f989950c-7c23-42e3-84c0-42c797d4063c");
        assert_eq!(info.current_server_id(), 841);
        assert!(info.labels.is_empty());
        assert!(!info.disable_rpc);

        let encoded = String::from_utf8(info.marshal().unwrap()).unwrap();
        assert_eq!(encoded, expected_with_disable_rpc);

        // Dynamic server_id_getter refreshes server_id on marshal().
        let dyn_sid = Arc::new(AtomicU64::new(1001));
        let getter_sid = Arc::clone(&dyn_sid);
        info.server_id_getter = Some(Arc::new(move || getter_sid.load(Ordering::SeqCst)));
        let b1 = String::from_utf8(info.marshal().unwrap()).unwrap();
        assert_eq!(
            b1,
            expected_with_disable_rpc.replace(r#""server_id":841"#, r#""server_id":1001"#)
        );
        dyn_sid.store(2002, Ordering::SeqCst);
        let b2 = String::from_utf8(info.marshal().unwrap()).unwrap();
        assert_eq!(
            b2,
            expected_with_disable_rpc.replace(r#""server_id":841"#, r#""server_id":2002"#)
        );

        // Go nil map encodes as `"labels":null`, which must deserialize as empty BTreeMap.
        let null_labels_json = go_json.replace(r#""labels":{}"#, r#""labels":null"#);
        let mut parsed = ServerInfo::default();
        parsed.unmarshal(null_labels_json.as_bytes()).unwrap();
        assert!(parsed.labels.is_empty());
        let reencoded = String::from_utf8(parsed.marshal().unwrap()).unwrap();
        assert_eq!(reencoded, expected_with_disable_rpc);

        // Whole-value JSON equality for locally constructed ServerInfo with role=read-only,
        // custom lease, and disable_rpc.
        let mut local = ServerInfo::new("10.0.0.1".to_owned(), 4000, 10080)
            .with_server_id(42)
            .with_lease("30s".to_owned())
            .with_labels(BTreeMap::from([("zone".to_owned(), "us-east".to_owned())]));
        local.version = "8.0.11-TiDB-v8.5.8".to_owned();
        local.git_hash = "deadbeef".to_owned();
        local.ddl_id = "00000000-0000-4000-8000-000000000001".to_owned();
        local.start_timestamp = 1700000000;
        local.disable_rpc = true;
        let local_json = String::from_utf8(local.marshal().unwrap()).unwrap();
        assert_eq!(
            local_json,
            r#"{"version":"8.0.11-TiDB-v8.5.8","git_hash":"deadbeef","ddl_id":"00000000-0000-4000-8000-000000000001","ip":"10.0.0.1","listening_port":4000,"status_port":10080,"lease":"30s","start_timestamp":1700000000,"server_id":42,"labels":{"role":"read-only","zone":"us-east"},"disable_rpc":true}"#
        );
    }

    #[tokio::test]
    async fn topology_info_uses_release_version_listening_port_and_read_only_label() {
        let _lock = GLOBAL_TEST_LOCK.lock().await;
        let _guard = GlobalSyncerGuard;
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);

        let prev_cfg = tidb_base::config::get_global_config_arc();
        tidb_base::config::update_global_config(|c| {
            c.advertise_address = "2001:db8::10".to_owned();
            c.port = 4000;
            c.status.status_port = 10080;
            c.status.report_status = true;
            c.labels = Some(BTreeMap::from([("zone".to_owned(), "us-east".to_owned())]));
        });

        let syncer = global_info_syncer_init(
            "ddl-ipv6".to_owned(),
            Some(Arc::new(|| 77)),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            false,
            None,
        )
        .await
        .unwrap();
        tidb_base::config::store_global_config(prev_cfg);

        // /tidb/server/info/<ddl_id> has lease, role=read-only, and disable_rpc=false.
        let (srv_bytes, srv_lease) = etcd.get_raw("/tidb/server/info/ddl-ipv6").unwrap();
        assert!(srv_lease.is_some());
        let srv: ServerInfo = serde_json::from_slice(&srv_bytes).unwrap();
        assert_eq!(
            srv.labels.get("role").map(String::as_str),
            Some("read-only")
        );
        assert_eq!(srv.labels.get("zone").map(String::as_str), Some("us-east"));
        assert_eq!(srv.server_id, 77);
        assert!(!srv.disable_rpc);

        // /topology/tidb/[2001:db8::10]:4000/info has NO lease, uses listening_port=4000,
        // version == TiDBReleaseVersion (NOT ServerVersion), and labels include role=read-only.
        let (topo_bytes, topo_lease) = etcd
            .get_raw("/topology/tidb/[2001:db8::10]:4000/info")
            .unwrap();
        assert!(topo_lease.is_none(), "topology /info must have no lease");
        let topo: TopologyInfo = serde_json::from_slice(&topo_bytes).unwrap();
        assert_eq!(topo.version, resolved_release_version());
        assert!(!topo.version.starts_with("8.0.11-TiDB-"));
        assert_eq!(topo.status_port, 10080);
        assert_eq!(
            topo.labels.get("role").map(String::as_str),
            Some("read-only")
        );
        let expected_topo_json = format!(
            r#"{{"version":{},"git_hash":{},"ip":"2001:db8::10","status_port":10080,"deploy_path":{},"start_timestamp":{},"labels":{{"role":"read-only","zone":"us-east"}}}}"#,
            serde_json::to_string(&topo.version).unwrap(),
            serde_json::to_string(&topo.git_hash).unwrap(),
            serde_json::to_string(&topo.deploy_path).unwrap(),
            topo.start_timestamp,
        );
        assert_eq!(
            std::str::from_utf8(&topo_bytes).unwrap(),
            expected_topo_json
        );

        // /topology/tidb/[2001:db8::10]:4000/ttl has a 45s lease and numeric Unix nanos.
        let (ttl_bytes, ttl_lease) = etcd
            .get_raw("/topology/tidb/[2001:db8::10]:4000/ttl")
            .unwrap();
        assert!(ttl_lease.is_some(), "topology /ttl must have a lease");
        let ttl_str = std::str::from_utf8(&ttl_bytes).unwrap();
        let nanos: u128 = ttl_str.parse().unwrap();
        assert!(nanos > 0);
        assert_eq!(ttl_str, nanos.to_string());

        // GetAllTiDBTopology returns the record.
        let all_topos = syncer.get_all_tidb_topology().await.unwrap();
        assert_eq!(all_topos.len(), 1);
        assert_eq!(all_topos[0].ip, "2001:db8::10");
    }

    #[tokio::test]
    async fn update_server_label_preserves_read_only_skips_noop_and_atomic_on_error() {
        let _lock = GLOBAL_TEST_LOCK.lock().await;
        let _guard = GlobalSyncerGuard;
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);

        let prev_cfg = tidb_base::config::get_global_config_arc();
        tidb_base::config::update_global_config(|c| {
            c.advertise_address = "127.0.0.1".to_owned();
            c.port = 4000;
            c.status.status_port = 10080;
            c.labels = Some(BTreeMap::from([("env".to_owned(), "prod".to_owned())]));
        });

        let syncer = global_info_syncer_init(
            "ddl-labels".to_owned(),
            Some(Arc::new(|| 5)),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            false,
            None,
        )
        .await
        .unwrap();
        tidb_base::config::store_global_config(prev_cfg);

        let puts_after_init = etcd.put_count();

        // Attempting to overwrite role=read-only with role=read-write is ignored and triggers 0 PUTs.
        let attempt = BTreeMap::from([
            ("role".to_owned(), "read-write".to_owned()),
            ("env".to_owned(), "prod".to_owned()),
        ]);
        update_server_label(&attempt).await.unwrap();
        assert_eq!(etcd.put_count(), puts_after_init);
        assert_eq!(
            syncer
                .get_local_server_info()
                .labels
                .get("role")
                .map(String::as_str),
            Some("read-only")
        );

        // If etcd PUT fails, in-memory labels MUST NOT be mutated.
        etcd.state.lock().fail_put = true;
        let bad = BTreeMap::from([("tier".to_owned(), "gold".to_owned())]);
        assert!(update_server_label(&bad).await.is_err());
        assert!(!syncer.get_local_server_info().labels.contains_key("tier"));

        // Succeeding PUT updates both memory, /tidb/server/info, and /topology/tidb/.../info
        // while keeping role=read-only.
        etcd.state.lock().fail_put = false;
        let good = BTreeMap::from([
            ("role".to_owned(), "read-write".to_owned()),
            ("tier".to_owned(), "gold".to_owned()),
        ]);
        update_server_label(&good).await.unwrap();
        let local = syncer.get_local_server_info();
        assert_eq!(local.labels.get("tier").map(String::as_str), Some("gold"));
        assert_eq!(
            local.labels.get("role").map(String::as_str),
            Some("read-only")
        );

        let (topo_bytes, _) = etcd.get_raw("/topology/tidb/127.0.0.1:4000/info").unwrap();
        let topo: TopologyInfo = serde_json::from_slice(&topo_bytes).unwrap();
        assert_eq!(topo.labels.get("tier").map(String::as_str), Some("gold"));
        assert_eq!(
            topo.labels.get("role").map(String::as_str),
            Some("read-only")
        );
    }

    #[tokio::test]
    async fn report_min_start_ts_merges_four_sources_and_skips_ddl_and_ancient_ts() {
        let _lock = GLOBAL_TEST_LOCK.lock().await;
        let _guard = GlobalSyncerGuard;
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);
        let info_cache = Arc::new(tidb_infoschema::new_cache(None, 8));

        let syncer = global_info_syncer_init(
            "ddl-min-ts".to_owned(),
            Some(Arc::new(|| 1)),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            true,
            Some(Arc::clone(&info_cache) as Arc<dyn InfoSchemaMinTs>),
        )
        .await
        .unwrap();

        let sm = MockSessionMgr::new();
        syncer.set_session_manager(Arc::clone(&sm) as Arc<dyn SessionManager>);

        // Current TSO = 1_000_000_000 ms (physical << 18).
        let now_ms: u64 = 1_000_000_000;
        let current_ts = now_ms << 18;
        let store = MockStorage { current_ts };

        let prev_gc_wait = GCMaxWaitTime.swap(600, Ordering::SeqCst); // 600s = 600_000 ms
        // lower_limit = (now_ms - 600_000) << 18
        let too_old_ts = (now_ms - 700_000) << 18;
        let ddl_ts = (now_ms - 500_000) << 18;
        let proc_txn_ts = (now_ms - 100_000) << 18;
        let cursor_ts = (now_ms - 200_000) << 18;
        let internal_ts = (now_ms - 300_000) << 18;
        let schema_ts = (now_ms - 400_000) << 18;

        // 1) Processlist: one DDL session (ignored), one too-old session (ignored),
        //    one active user txn + older cursor.
        let cursor_tracker: Arc<dyn tidb_sessionctx::cursor::Tracker> =
            Arc::new(tidb_sessionctx::cursor::new_tracker());
        let cursor_handle = cursor_tracker.new_cursor(tidb_sessionctx::cursor::State {
            start_ts: cursor_ts,
        });
        {
            let mut pl = sm.process_list.lock();
            let mut ddl_sc = new_stmt_ctx();
            ddl_sc.is_ddl_job_in_queue = true;
            pl.insert(
                1,
                Arc::new(ProcessInfo {
                    id: 1,
                    cur_txn_start_ts: ddl_ts,
                    stmt_ctx: Some(Arc::new(ddl_sc)),
                    ..Default::default()
                }),
            );
            pl.insert(
                2,
                Arc::new(ProcessInfo {
                    id: 2,
                    cur_txn_start_ts: too_old_ts,
                    ..Default::default()
                }),
            );
            pl.insert(
                3,
                Arc::new(ProcessInfo {
                    id: 3,
                    cur_txn_start_ts: proc_txn_ts,
                    cursor_tracker: Some(cursor_tracker),
                    ..Default::default()
                }),
            );
        }

        // 2) Internal session tracked via StoreInternalSession.
        assert!(store_internal_session(Arc::new(MockInternalSession {
            id: 42,
            ts: internal_ts,
        })));

        // 3) InfoCache recent_min_ts (oldest valid source here).
        info_cache
            .data
            .recent_min_ts
            .store(schema_ts, Ordering::SeqCst);

        syncer.report_min_start_ts(&store).await;
        assert_eq!(syncer.get_min_start_ts(), schema_ts);
        let (stored_bytes, stored_lease) =
            etcd.get_raw("/tidb/server/minstartts/ddl-min-ts").unwrap();
        assert!(stored_lease.is_some());
        assert_eq!(
            std::str::from_utf8(&stored_bytes).unwrap(),
            schema_ts.to_string()
        );

        // Next round: InfoCache was reset to current_ts, so internal_ts wins.
        syncer.report_min_start_ts(&store).await;
        assert_eq!(syncer.get_min_start_ts(), internal_ts);

        // Delete internal session -> cursor_ts wins via live cursor_tracker.
        delete_internal_session(42);
        syncer.report_min_start_ts(&store).await;
        assert_eq!(syncer.get_min_start_ts(), cursor_ts);

        // Closing the cursor handle releases cursor_ts without refreshing ProcessInfo -> proc_txn_ts wins.
        cursor_handle.close();
        syncer.report_min_start_ts(&store).await;
        assert_eq!(syncer.get_min_start_ts(), proc_txn_ts);

        // Extra start_ts hook (e.g. PoC MinStartTsTracker) skips ancient ts and wins if lower.
        let extra_ts = (now_ms - 250_000) << 18;
        syncer.set_extra_min_start_ts_fn(Some(Arc::new(move || vec![too_old_ts, extra_ts])));
        syncer.report_min_start_ts(&store).await;
        assert_eq!(syncer.get_min_start_ts(), extra_ts);

        GCMaxWaitTime.store(prev_gc_wait, Ordering::SeqCst);
    }

    #[tokio::test]
    async fn ddl_owner_cache_and_zero_blocking_fn() {
        let _lock = GLOBAL_TEST_LOCK.lock().await;
        let _guard = GlobalSyncerGuard;
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);

        let syncer = global_info_syncer_init(
            "node-local".to_owned(),
            Some(Arc::new(|| 10)),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            true,
            None,
        )
        .await
        .unwrap();

        assert_eq!(
            split_owner_values(b"owner-abc_0"),
            (&b"owner-abc"[..], b'0')
        );
        assert_eq!(split_owner_values(b"owner-plain"), (&b"owner-plain"[..], 0));

        let owner_fn = syncer.ddl_owner_fn();
        let kv_ctx = tidb_kv::Context::background();
        assert!(owner_fn(&kv_ctx).is_err(), "uncached DDL owner returns Err");

        // Publish another node as the earliest election key under /tidb/ddl/fg/owner.
        let peer = ServerInfo::new("10.0.0.2".to_owned(), 4000, 10080).with_server_id(88);
        let peer_ddl_id = peer.ddl_id.clone();
        etcd.insert_raw(&peer.key(), peer.to_json().as_bytes());
        etcd.insert_raw(
            "/tidb/ddl/fg/owner/1001",
            format!("{peer_ddl_id}_0").as_bytes(),
        );
        etcd.insert_raw("/tidb/ddl/fg/owner/1002", b"node-local_0");

        let resolved = syncer.refresh_ddl_owner_once().await.unwrap();
        assert_eq!(resolved, 88);
        assert_eq!(syncer.cached_ddl_owner_server_id(), Some(88));
        assert_eq!(owner_fn(&kv_ctx).unwrap(), 88);
    }

    #[tokio::test]
    async fn get_info_retries_transport_errors_but_not_bad_json() {
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);
        let srv = ServerInfo::new("10.0.0.1".to_owned(), 4000, 10080).with_server_id(3);
        etcd.insert_raw(&srv.key(), srv.to_json().as_bytes());

        // 2 transient failures -> succeeds on 3rd attempt.
        etcd.state.lock().fail_get_remaining = 2;
        let map = get_info(
            etcd.as_ref(),
            ServerInformationPath,
            keyOpDefaultRetryCnt,
            keyOpDefaultTimeout,
            true,
        )
        .await
        .unwrap();
        assert_eq!(map.len(), 1);
        assert_eq!(map[&srv.ddl_id].server_id, 3);

        // Corrupt JSON fails immediately without retrying.
        etcd.insert_raw("/tidb/server/info/corrupt", b"{not-json");
        let err = get_info(
            etcd.as_ref(),
            ServerInformationPath,
            keyOpDefaultRetryCnt,
            keyOpDefaultTimeout,
            true,
        )
        .await
        .unwrap_err();
        assert!(!err.to_string().is_empty());
    }

    #[tokio::test]
    async fn tiproxy_ticdc_prometheus_and_pd_response_handler() {
        let _lock = GLOBAL_TEST_LOCK.lock().await;
        let _guard = GlobalSyncerGuard;
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);

        let syncer = global_info_syncer_init(
            "ddl-disc".to_owned(),
            Some(Arc::new(|| 1)),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            true,
            None,
        )
        .await
        .unwrap();

        // TiProxy discovery (ignores non-/info keys).
        etcd.insert_raw(
            "/topology/tiproxy/10.0.0.5:6000/info",
            br#"{"version":"v1.3.3","git_hash":"aaa","ip":"10.0.0.5","port":"6000","status_port":"3080","start_timestamp":1700000000}"#,
        );
        etcd.insert_raw("/topology/tiproxy/10.0.0.5:6000/ttl", b"12345");
        let tiproxy = get_tiproxy_server_info().await.unwrap();
        assert_eq!(tiproxy.len(), 1);
        assert_eq!(tiproxy["10.0.0.5:6000"].version, "v1.3.3");

        // TiCDC discovery strips leading 'v' and extracts cluster-id from keyParts[1].
        etcd.insert_raw(
            "/topology/ticdc/default/capture-1",
            br#"{"id":"cap1","address":"10.0.0.6:8300","version":"v8.5.8","git-hash":"bbb","deploy-path":"/cdc","start-timestamp":1700000001}"#,
        );
        let ticdc = get_ticdc_server_info().await.unwrap();
        assert_eq!(ticdc.len(), 1);
        assert_eq!(ticdc[0].version, "8.5.8");
        assert_eq!(ticdc[0].cluster_id, "topology");

        // Prometheus discovery: falls back to etcd /topology/prometheus when PD metric-storage is empty.
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);
        syncer.set_http_get_fn(Arc::new(move |_url| {
            calls_clone.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(r#"{"pd-server":{"metric-storage":""}}"#.to_owned()) })
        }));
        etcd.insert_raw(
            TopologyPrometheus,
            br#"{"ip":"10.0.0.9","binary_path":"/prom","port":9090}"#,
        );
        assert_eq!(get_prometheus_addr().await.unwrap(), "http://10.0.0.9:9090");
        // Second call hits 10s cache without another HTTP GET.
        assert_eq!(get_prometheus_addr().await.unwrap(), "http://10.0.0.9:9090");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // pdResponseHandler status codes: 200, 404, 412, 500.
        let mut decoded: serde_json::Value = serde_json::Value::Null;
        let ok_resp = PdHttpResponse {
            status_code: 200,
            method: "GET".to_owned(),
            host: "127.0.0.1:2379".to_owned(),
            url: "/pd/api/v1/config".to_owned(),
            body: br#"{"ok":true}"#.to_vec(),
        };
        pd_response_handler(&ok_resp, Some(&mut decoded)).unwrap();
        assert_eq!(decoded["ok"], true);

        for code in [404u16, 412u16] {
            let r = PdHttpResponse {
                status_code: code,
                method: "GET".to_owned(),
                host: "127.0.0.1:2379".to_owned(),
                url: "/pd/api/v1/rule".to_owned(),
                body: b"not found".to_vec(),
            };
            pd_response_handler::<serde_json::Value>(&r, None).unwrap();
        }

        let err_resp = PdHttpResponse {
            status_code: 500,
            method: "POST".to_owned(),
            host: "127.0.0.1:2379".to_owned(),
            url: "/pd/api/v1/rule".to_owned(),
            body: b"internal boom".to_vec(),
        };
        let err = pd_response_handler::<serde_json::Value>(&err_resp, None).unwrap_err();
        assert!(err.to_string().contains("internal boom"), "{err}");
    }

    #[tokio::test]
    async fn remove_topology_info_revokes_lease_and_deletes_ttl_and_info() {
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);
        let info = ServerInfo::new("10.0.0.8".to_owned(), 4000, 10080)
            .with_labels(BTreeMap::from([("dc".to_owned(), "us-west".to_owned())]));
        let syncer = InfoSyncer::new_unregistered(
            info,
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            None,
        );

        syncer.restart_topology().await.unwrap();
        let info_key = "/topology/tidb/10.0.0.8:4000/info";
        let ttl_key = "/topology/tidb/10.0.0.8:4000/ttl";
        assert!(etcd.get_raw(info_key).is_some());
        assert!(etcd.get_raw(ttl_key).is_some());

        // set_local_labels enforces role=read-only and store_topology_info refreshes /info.
        syncer.set_local_labels(BTreeMap::from([
            ("role".to_owned(), "read-write".to_owned()),
            ("tier".to_owned(), "ro".to_owned()),
        ]));
        syncer.store_topology_info().await.unwrap();
        let (topo_bytes, topo_lease) = etcd.get_raw(info_key).unwrap();
        assert!(topo_lease.is_none());
        let topo: TopologyInfo = serde_json::from_slice(&topo_bytes).unwrap();
        assert_eq!(
            topo.labels.get("role").map(String::as_str),
            Some("read-only")
        );
        assert_eq!(topo.labels.get("tier").map(String::as_str), Some("ro"));

        // remove_topology_info revokes lease and deletes both /ttl and /info.
        syncer.remove_topology_info().await;
        assert!(etcd.get_raw(ttl_key).is_none());
        assert!(etcd.get_raw(info_key).is_none());
    }

    #[tokio::test]
    async fn skip_register_to_dashboard_controls_topology_registration() {
        let _lock = GLOBAL_TEST_LOCK.lock().await;
        let _guard = GlobalSyncerGuard;
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);

        let prev_cfg = tidb_base::config::get_global_config_arc();
        tidb_base::config::update_global_config(|c| {
            c.advertise_address = "10.0.0.12".to_owned();
            c.port = 4000;
            c.status.status_port = 10080;
            c.labels = None;
        });

        let _syncer = global_info_syncer_init(
            "ddl-skip-topo".to_owned(),
            Some(Arc::new(|| 12)),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            true,
            None,
        )
        .await
        .unwrap();
        tidb_base::config::store_global_config(prev_cfg);

        assert!(etcd.get_raw("/tidb/server/info/ddl-skip-topo").is_some());
        assert!(etcd.get_raw("/topology/tidb/10.0.0.12:4000/info").is_none());
        assert!(etcd.get_raw("/topology/tidb/10.0.0.12:4000/ttl").is_none());
    }

    #[tokio::test]
    async fn keepalive_loop_survives_transient_errors_and_expires_after_ttl() {
        let ttl = Duration::from_millis(120);
        let interval = Duration::from_millis(20);
        let retry_delay = Duration::from_millis(10);
        let (stop_tx, stop_rx) = watch::channel(false);
        let (done_tx, done_rx) = watch::channel(false);

        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_probe = Arc::clone(&attempts);
        let renewed_tx = Arc::new(tokio::sync::Notify::new());
        let renewed_probe = Arc::clone(&renewed_tx);
        let handle = tokio::spawn(run_lease_keepalive_loop(
            ttl,
            interval,
            retry_delay,
            stop_rx,
            done_tx,
            move || {
                let n = attempts_probe.fetch_add(1, Ordering::SeqCst);
                let renewed_probe = Arc::clone(&renewed_probe);
                async move {
                    // First 3 attempts fail transiently (< TTL), 4th succeeds and resets last_ok;
                    // all subsequent attempts fail continuously until TTL expires.
                    if n < 3 {
                        KeepAliveOutcome::TransientError
                    } else if n == 3 {
                        renewed_probe.notify_one();
                        KeepAliveOutcome::Renewed
                    } else {
                        KeepAliveOutcome::TransientError
                    }
                }
            },
        ));

        // Wait until the 4th probe succeeds after 3 transient errors: done MUST remain false.
        tokio::time::timeout(Duration::from_secs(2), renewed_tx.notified())
            .await
            .expect("probe 4 must recover after transient errors");
        assert!(
            !*done_rx.borrow(),
            "transient errors shorter than TTL must NOT end session"
        );
        assert!(attempts.load(Ordering::SeqCst) >= 4);

        // Subsequent continuous failures past TTL MUST end the loop and signal done == true.
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("loop must exit once TTL expires")
            .unwrap();
        assert!(
            *done_rx.borrow(),
            "prolonged failure past TTL must signal done"
        );
        drop(stop_tx);

        // Server-reported expiration (TTL <= 0) must end session immediately without waiting TTL.
        let (stop_tx2, stop_rx2) = watch::channel(false);
        let (done_tx2, done_rx2) = watch::channel(false);
        let h2 = tokio::spawn(run_lease_keepalive_loop(
            Duration::from_secs(60),
            Duration::from_millis(5),
            Duration::from_millis(5),
            stop_rx2,
            done_tx2,
            || async { KeepAliveOutcome::Expired },
        ));
        tokio::time::timeout(Duration::from_secs(1), h2)
            .await
            .expect("Expired must terminate immediately")
            .unwrap();
        assert!(*done_rx2.borrow());
        drop(stop_tx2);
    }

    #[tokio::test]
    async fn lease_less_writes_return_error_and_perform_zero_etcd_puts() {
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);
        let info = ServerInfo::new("10.0.0.20".to_owned(), 4000, 10080).with_server_id(20);
        let syncer = InfoSyncer::new_unregistered(
            info,
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            None,
        );
        // No session and no external lease -> every leased write MUST fail with 0 etcd PUTs.
        assert_eq!(
            syncer.store_server_info().await.unwrap_err().to_string(),
            "infoSyncer session is not initialized"
        );
        assert_eq!(
            syncer.store_min_start_ts().await.unwrap_err().to_string(),
            "infoSyncer session is not initialized"
        );
        let new_labels = BTreeMap::from([("tier".to_owned(), "gold".to_owned())]);
        assert_eq!(
            syncer
                .update_server_label_inner(&new_labels)
                .await
                .unwrap_err()
                .to_string(),
            "infoSyncer session is not initialized"
        );
        assert_eq!(
            syncer
                .update_topology_aliveness()
                .await
                .unwrap_err()
                .to_string(),
            "topology session is not initialized"
        );
        assert_eq!(etcd.put_count(), 0);

        // Once external lease is wired (as SchemaSync does), min_start_ts and label writes succeed
        // using that lease (never lease = None).
        syncer.set_external_lease(Some(777));
        syncer.store_min_start_ts().await.unwrap();
        let (_, min_ts_lease) = etcd.get_raw(&syncer.min_start_ts_path).unwrap();
        assert_eq!(min_ts_lease, Some(777));

        syncer.update_server_label_inner(&new_labels).await.unwrap();
        let (_, info_lease) = etcd.get_raw(&syncer.server_info_path).unwrap();
        assert_eq!(info_lease, Some(777));
    }

    #[tokio::test]
    async fn done_and_topology_done_stay_pending_when_etcd_is_none() {
        let info = ServerInfo::new("127.0.0.1".to_owned(), 4000, 10080).with_server_id(1);
        let syncer = InfoSyncer::new_unregistered(info, None, None, None);

        let mut done_rx = syncer.done();
        let mut topo_done_rx = syncer.topology_done();
        assert!(!*done_rx.borrow());
        assert!(!*topo_done_rx.borrow());

        assert!(
            tokio::time::timeout(Duration::from_millis(20), done_rx.changed())
                .await
                .is_err(),
            "done().changed() must remain pending when etcd_cli is None"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), topo_done_rx.changed())
                .await
                .is_err(),
            "topology_done().changed() must remain pending when etcd_cli is None"
        );
    }

    #[tokio::test]
    async fn ddl_owner_cache_preserves_go_errors_allows_server_id_zero_and_watches_server_info() {
        let etcd = MockEtcd::new(vec!["http://127.0.0.1:2379".to_owned()]);
        let local_info = ServerInfo::new("10.0.0.1".to_owned(), 4000, 10080).with_server_id(10);
        let syncer = InfoSyncer::new_unregistered(
            local_info,
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
            None,
        );
        let owner_fn = syncer.ddl_owner_fn();
        let kv_ctx = tidb_kv::Context::background();

        // 1) No owner key -> preserves Go's "election: no leader".
        let err = syncer.refresh_ddl_owner_once().await.unwrap_err();
        assert_eq!(err.to_string(), "election: no leader");
        assert_eq!(
            owner_fn(&kv_ctx).unwrap_err().to_string(),
            "election: no leader"
        );

        // 2) Owner key exists but ServerInfo missing -> preserves "[info-syncer] get ... failed".
        let peer_id = "peer-owner-0";
        etcd.insert_raw("/tidb/ddl/fg/owner/1001", format!("{peer_id}_0").as_bytes());
        let err = syncer.refresh_ddl_owner_once().await.unwrap_err();
        let expected_missing =
            format!("[info-syncer] get {ServerInformationPath}/{peer_id} failed");
        assert_eq!(err.to_string(), expected_missing);
        assert_eq!(owner_fn(&kv_ctx).unwrap_err().to_string(), expected_missing);

        // 3) Start watch_ddl_owner_loop, then publish peer ServerInfo with server_id == 0:
        //    the /tidb/server/info watch MUST trigger an immediate refresh (no 30s wait) and
        //    allow server_id == 0!
        let (stop_tx, stop_rx) = watch::channel(false);
        let loop_handle = tokio::spawn(Arc::clone(&syncer).watch_ddl_owner_loop(stop_rx));
        // Deterministically wait until BOTH prefix watches (/tidb/ddl/fg/owner and
        // /tidb/server/info) have been established before inserting peer ServerInfo.
        for _ in 0..200 {
            if etcd.state.lock().watch_senders.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            etcd.state.lock().watch_senders.len() >= 2,
            "watch_ddl_owner_loop must register watches on both DDL owner and ServerInfo prefixes"
        );

        let mut peer_info = ServerInfo::new("10.0.0.2".to_owned(), 4000, 10080).with_server_id(0);
        peer_info.ddl_id = peer_id.to_owned();
        etcd.insert_raw(&peer_info.key(), peer_info.to_json().as_bytes());

        // Wait up to 500ms for immediate server-info watch refresh.
        let mut got_zero = false;
        for _ in 0..50 {
            if owner_fn(&kv_ctx).ok() == Some(0) {
                got_zero = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            got_zero,
            "server-info watch must immediately refresh owner and allow server_id == 0"
        );
        assert_eq!(syncer.cached_ddl_owner_server_id(), Some(0));

        let _ = stop_tx.send(true);
        loop_handle.await.unwrap();
    }

    #[tokio::test]
    async fn keepalive_loop_probes_immediately_and_caps_hanging_probe_at_ttl() {
        let ttl = Duration::from_millis(80);
        let (stop_tx, stop_rx) = watch::channel(false);
        let (done_tx, done_rx) = watch::channel(false);
        let started = tokio::time::Instant::now();
        let probe_calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&probe_calls);
        let handle = tokio::spawn(run_lease_keepalive_loop(
            ttl,
            Duration::from_secs(30), // much larger than TTL -> first probe must fire immediately
            Duration::from_millis(10),
            stop_rx,
            done_tx,
            move || {
                calls_cb.fetch_add(1, Ordering::SeqCst);
                async {
                    // Hang far longer than TTL; loop must cut it off right at TTL expiry.
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    KeepAliveOutcome::Renewed
                }
            },
        ));
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("hanging probe must be capped by remaining TTL")
            .unwrap();
        let elapsed = started.elapsed();
        assert_eq!(probe_calls.load(Ordering::SeqCst), 1);
        assert!(*done_rx.borrow());
        assert!(
            elapsed < Duration::from_millis(500),
            "keepalive must expire promptly at TTL without overshoot (got {elapsed:?})"
        );
        drop(stop_tx);
    }

    #[tokio::test]
    async fn new_etcd_session_exits_immediately_on_context_done_error() {
        struct ContextDoneEtcd(AtomicUsize);
        impl EtcdBackend for ContextDoneEtcd {
            fn endpoints(&self) -> Vec<String> {
                vec!["http://127.0.0.1:2379".to_owned()]
            }
            fn get(
                &self,
                _key: &str,
                _prefix: bool,
                _first_create: bool,
                _timeout: Duration,
            ) -> BoxFuture<'_, Result<Vec<EtcdKv>, Error>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn put(
                &self,
                _key: &str,
                _value: &str,
                _lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn put_mono_once(
                &self,
                _key: &str,
                _value: &str,
                _lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, Result<bool, Error>> {
                Box::pin(async { Ok(true) })
            }
            fn delete(&self, _key: &str, _timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn new_session(&self, _ttl_secs: i64) -> BoxFuture<'_, Result<EtcdSession, Error>> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Err(errors::new("context deadline exceeded")) })
            }
            fn revoke_lease(
                &self,
                _lease_id: i64,
                _timeout: Duration,
            ) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn watch_key(&self, _key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
                Box::pin(async {
                    let (_tx, rx) = mpsc::channel(1);
                    Ok(rx)
                })
            }
            fn watch_prefix(
                &self,
                _prefix: &str,
            ) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
                Box::pin(async {
                    let (_tx, rx) = mpsc::channel(1);
                    Ok(rx)
                })
            }
        }

        let etcd = ContextDoneEtcd(AtomicUsize::new(0));
        let err = new_etcd_session(&etcd, "[test]", 5, 90)
            .await
            .err()
            .expect("expected contextDone error");
        assert_eq!(err.to_string(), "context deadline exceeded");
        assert_eq!(
            etcd.0.load(Ordering::SeqCst),
            1,
            "contextDone error must stop retries immediately without looping"
        );
    }

    #[tokio::test]
    async fn put_kv_to_etcd_retries_per_attempt_deadline_exceeded() {
        struct FlakyTimeoutEtcd {
            fail_first_n: usize,
            calls: AtomicUsize,
        }
        impl EtcdBackend for FlakyTimeoutEtcd {
            fn endpoints(&self) -> Vec<String> {
                vec!["http://127.0.0.1:2379".to_owned()]
            }
            fn get(
                &self,
                _key: &str,
                _prefix: bool,
                _first_create: bool,
                _timeout: Duration,
            ) -> BoxFuture<'_, Result<Vec<EtcdKv>, Error>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn put(
                &self,
                _key: &str,
                _value: &str,
                _lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, Result<(), Error>> {
                let n = self.calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    if n < self.fail_first_n {
                        Err(errors::new("context deadline exceeded"))
                    } else {
                        Ok(())
                    }
                })
            }
            fn put_mono_once(
                &self,
                _key: &str,
                _value: &str,
                _lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, Result<bool, Error>> {
                Box::pin(async { Ok(true) })
            }
            fn delete(&self, _key: &str, _timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn new_session(&self, _ttl_secs: i64) -> BoxFuture<'_, Result<EtcdSession, Error>> {
                Box::pin(async { Err(errors::new("unused")) })
            }
            fn revoke_lease(
                &self,
                _lease_id: i64,
                _timeout: Duration,
            ) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn watch_key(&self, _key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
                Box::pin(async {
                    let (_tx, rx) = mpsc::channel(1);
                    Ok(rx)
                })
            }
            fn watch_prefix(
                &self,
                _prefix: &str,
            ) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
                Box::pin(async {
                    let (_tx, rx) = mpsc::channel(1);
                    Ok(rx)
                })
            }
        }

        // Two per-attempt "context deadline exceeded" timeouts followed by Ok must succeed on
        // attempt 3 (matching Go PutKVToEtcd, ddl/util/util.go:343-368).
        let recovering = FlakyTimeoutEtcd {
            fail_first_n: 2,
            calls: AtomicUsize::new(0),
        };
        put_kv_to_etcd(&recovering, 5, "/tidb/test/k", "v", None)
            .await
            .expect("per-attempt deadline exceeded must be retried until Ok");
        assert_eq!(recovering.calls.load(Ordering::SeqCst), 3);

        // Persistent per-attempt timeouts must exhaust all 5 retries.
        let persistent = FlakyTimeoutEtcd {
            fail_first_n: 10,
            calls: AtomicUsize::new(0),
        };
        let err = put_kv_to_etcd(&persistent, 5, "/tidb/test/k", "v", None)
            .await
            .expect_err("expected error after exhausting retries");
        assert_eq!(err.to_string(), "context deadline exceeded");
        assert_eq!(persistent.calls.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn server_info_go_json_wire_format_and_version_string() {
        const GO_JSON: &str = r#"{"version":"8.0.11-TiDB-v8.5.8","git_hash":"8b857efa20363d50a8fa2ea7dd9809a85a61b115","ddl_id":"f989950c-7c23-42e3-84c0-42c797d4063c","ip":"127.0.0.1","listening_port":29000,"status_port":35080,"lease":"45s","start_timestamp":1793090405,"server_id":841,"labels":{}}"#;
        let info: ServerInfo = serde_json::from_str(GO_JSON).unwrap();
        assert_eq!(info.ddl_id, "f989950c-7c23-42e3-84c0-42c797d4063c");
        assert_eq!(info.listening_port, 29000);
        assert_eq!(info.server_id, 841);
        assert!(!info.disable_rpc);
        let mut ours: serde_json::Value = serde_json::from_str(&info.to_json()).unwrap();
        assert_eq!(
            ours.as_object_mut().unwrap().remove("disable_rpc"),
            Some(false.into())
        );
        let go: serde_json::Value = serde_json::from_str(GO_JSON).unwrap();
        assert_eq!(ours, go);
        let encoded = info.to_json().replace(r#","disable_rpc":false"#, "");
        assert_eq!(encoded, GO_JSON, "field order and formatting match Go");

        let fresh = ServerInfo::new("10.0.0.5".to_owned(), 4001, 0);
        let fresh_json: serde_json::Value = serde_json::from_str(&fresh.to_json()).unwrap();
        assert_eq!(fresh_json["server_id"], 0);
        assert_eq!(fresh_json["disable_rpc"], true);
        assert_eq!(
            fresh_json["labels"],
            serde_json::json!({"role": "read-only"})
        );
        assert!(fresh.key().starts_with("/tidb/server/info/"));
        assert_eq!(
            uuid::Uuid::parse_str(&fresh.ddl_id)
                .unwrap()
                .get_version_num(),
            4
        );

        let v = version_string();
        let rest = &v[v.find("-TiDB-").unwrap() + "-TiDB-".len()..];
        let rest = rest.strip_prefix('v').unwrap();
        let (core, meta) = rest.split_once('+').unwrap();
        let nums: Vec<u32> = core.split('.').map(|p| p.parse().unwrap()).collect();
        assert!(nums >= vec![8, 4, 0], "{v}");
        assert!(meta.starts_with("tidb-rs."), "{v}");
        assert!(meta.matches('-').count() <= 1, "{v}");
        let formatted = &v[v.find("TiDB-").unwrap() + 5..][1..];
        assert!(formatted.starts_with("8.5.8+tidb-rs."), "{formatted}");
    }

    #[tokio::test]
    async fn get_global_server_state_and_ddl_owner_id() {
        // Without etcd attached: normal running state and local ddl_id as owner.
        let local = ServerInfo::new("127.0.0.1".to_owned(), 4000, 10080);
        let local_id = local.ddl_id.clone();
        let no_etcd = InfoSyncer::new_unregistered(local.clone(), None, None, None);
        assert_eq!(
            no_etcd.get_global_server_state().await.unwrap(),
            STATE_NORMAL_RUNNING
        );
        assert_eq!(no_etcd.get_ddl_owner_id().await.unwrap(), local_id);

        // With mock etcd: missing key -> normal running; no owner -> error.
        let etcd = MockEtcd::new(vec!["127.0.0.1:2379".to_owned()]);
        let syncer = InfoSyncer::new_unregistered(local, Some(Arc::clone(&etcd) as _), None, None);
        assert_eq!(
            syncer.get_global_server_state().await.unwrap(),
            STATE_NORMAL_RUNNING
        );
        assert!(syncer.get_ddl_owner_id().await.is_err());

        // Set upgrading state and DDL owner key.
        etcd.put(
            GLOBAL_SERVER_STATE_KEY,
            r#"{"state":"upgrading"}"#,
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        etcd.put(
            &format!("{DDL_OWNER_KEY}/lease1"),
            "owner-ddl-uuid_0",
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(
            syncer.get_global_server_state().await.unwrap(),
            STATE_UPGRADING
        );
        assert_eq!(syncer.get_ddl_owner_id().await.unwrap(), "owner-ddl-uuid");

        // Malformed JSON returns an error.
        etcd.put(
            GLOBAL_SERVER_STATE_KEY,
            "{not-json",
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert!(syncer.get_global_server_state().await.is_err());
    }

    #[tokio::test]
    async fn default_http_get_fn_errors_match_go_net_http_wording() {
        let http_get = default_http_get_fn();

        // 1. Closed port (IP literal & hostname `localhost`) -> Go resolved-IP `Get "<url>": dial tcp <ip>:<port>: connect: connection refused`.
        let dead_ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_ln.local_addr().unwrap();
        let dead_port = dead_addr.port();
        drop(dead_ln);
        let dead_url = format!("http://{dead_addr}/pd/api/v1/config");
        let err = http_get(dead_url.clone()).await.unwrap_err().to_string();
        assert_eq!(
            err,
            format!("Get \"{dead_url}\": dial tcp {dead_addr}: connect: connection refused")
        );

        let expected_localhost = tokio::net::lookup_host(("localhost", dead_port))
            .await
            .unwrap()
            .next()
            .unwrap();
        let localhost_url = format!("http://localhost:{dead_port}/pd/api/v1/config");
        let err = http_get(localhost_url.clone())
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            format!(
                "Get \"{localhost_url}\": dial tcp {expected_localhost}: connect: connection refused"
            )
        );

        // 2. Unresolvable DNS -> Go `Get "<url>": dial tcp: lookup <host>: no such host`.
        let dns_url = "http://nohost-1491.invalid:2379/pd/api/v1/config".to_owned();
        let err = http_get(dns_url.clone()).await.unwrap_err().to_string();
        assert_eq!(
            err,
            format!("Get \"{dns_url}\": dial tcp: lookup nohost-1491.invalid: no such host")
        );

        // 3. Clean FIN with 0 bytes -> Go `Get "<url>": EOF`.
        let fin_ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fin_addr = fin_ln.local_addr().unwrap();
        let fin_srv = tokio::spawn(async move {
            let (mut sock, _) = fin_ln.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = tokio::time::timeout(Duration::from_millis(200), sock.read(&mut buf)).await;
            let _ = sock.shutdown().await;
        });
        let fin_url = format!("http://{fin_addr}/pd/api/v1/config");
        let err = http_get(fin_url.clone()).await.unwrap_err().to_string();
        fin_srv.abort();
        assert_eq!(err, format!("Get \"{fin_url}\": EOF"));

        // 4. TCP RST -> Go `Get "<url>": read tcp <local>-><remote>: read: connection reset by peer`.
        let rst_ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rst_addr = rst_ln.local_addr().unwrap();
        let rst_srv = tokio::spawn(async move {
            let (mut sock, _) = rst_ln.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = tokio::time::timeout(Duration::from_millis(200), sock.read(&mut buf)).await;
            let _ = sock.set_zero_linger();
            drop(sock);
        });
        let rst_url = format!("http://{rst_addr}/pd/api/v1/config");
        let err = http_get(rst_url.clone()).await.unwrap_err().to_string();
        rst_srv.abort();
        assert!(
            err.starts_with(&format!("Get \"{rst_url}\": read tcp 127.0.0.1:"))
                && err.ends_with(&format!("->{rst_addr}: read: connection reset by peer")),
            "{err}"
        );
    }
}
