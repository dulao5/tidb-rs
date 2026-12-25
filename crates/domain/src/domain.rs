//! go-file: pkg/domain/domain.go
//!
//! Schema loading of the domain (D06.5 part 1, spec §2).
//!
//! Mapping:
//! - `Domain` keeps the store, `InfoCache`, `SchemaValidator`, optional [`SchemaSyncer`],
//!   reload lock `m`, and background `loadSchemaInLoop` lifecycle. Go's `do` is also the
//!   builder's `autoid.Requirement` (its `Store()`); here that is [`StoreRequirement`], a
//!   holder of the same store.
//! - `Reload` takes the timestamp from the caller ([`Domain::reload_at`]) when driven by the
//!   PoC domain's sync loop (VS1 plan §4.1), and [`Domain::reload`] fetches a fresh TSO.
//!   When a [`SchemaSyncer`] is attached, non-cached reloads that advance the schema version
//!   call `SchemaSyncer::update_self_version(0, version)` before resetting/updating
//!   [`SchemaValidator`], matching Go `domain.go:831-852`.
//! - Per owner decision (2026-12-02, replacing `D5`'s 15s default), [`DEFAULT_SCHEMA_LEASE`]
//!   matches Go's `45s` (`DefSchemaLease`), while `loadSchemaInLoop` reloads every `15s`
//!   ([`DEFAULT_SCHEMA_RELOAD_INTERVAL`], capped at `schema_lease / 2` for shorter leases) so each
//!   successful reload extends validity to `reload_start_ts + 45s` (`schema_validator.go:144-147`).
//!   Explicit leases remain configurable via [`new_domain_with_lease`].
//! - Only infoschema v2 exists (D06.3 spec §1.2): `useV2` is always true and there is no
//!   v1 / v2 switch (`shouldUseV2` returns `(true, false)` after the first load).
//! - `schemaFilter` (cross-keyspace, next-gen) and `domainutil.RepairInfo` (repair mode, a
//!   Go TiDB startup option) are not used by tidb-rs: both are always off.
//! - Failpoints and `infoschema_metrics.LoadSchema*` are not ported.
// go-exception: X deferFn.add (only used by Go for InfoSchema v1/v2 switch; tidb-rs has only InfoSchema v2, spec §1.2)
// go-exception: X deferFn.check (only used by Go for InfoSchema v1/v2 switch; tidb-rs has only InfoSchema v2, spec §1.2)
// go-exception: EXC.A3 Domain.ExpiredTimeStamp4PC (session-level plan cache excluded by exception A3, spec §1.2)
// go-exception: EXC.A3 Domain.SetExpiredTimeStamp4PC (session-level plan cache excluded by exception A3, spec §1.2)
// go-exception: X Domain.GetScope (Domain is not registered as a statusvar Statistics provider; zero non-test callers in Go v8.5.8)

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::config;
use tidb_base::incompatible_metadata::{
    IncompatibleMetadataKind, MAX_SUPPORTED_TABLE_INFO_VERSION, bare_detail, bare_msg,
    incompatible_metadata_kind, incompatible_systable_err, is_core_systable,
    is_incompatible_metadata, is_strict_json_metadata_error, unknown_schema_diff_action,
};
use tidb_base::panic_guard::{catch_unwind_future, panic_payload_log_value};
use tidb_infoschema::autoid::Requirement;
use tidb_infoschema::builder::{
    convert_charset_collate_to_lower_case_if_need, convert_old_version_utf8_to_utf8mb4_if_need,
};
use tidb_infoschema::infoschema_v2::{IncompatibleTableEntry, is_special_db};
use tidb_infoschema::meta::{self, Mutator};
use tidb_infoschema::table::TableCacheRuntime;
use tidb_infoschema::{
    Factory, InfoCache, InfoSchemaV2, new_builder, new_cache, new_data, table_cache_factory,
};
use tidb_kv::kv::{Snapshot, Storage};
use tidb_kv::version::new_version;
use tidb_model::{
    ActionSetTiFlashReplica, ActionType, ActionUpdateTiFlashReplicaStatus, DBInfo, PolicyInfo,
    ResourceGroupInfo, SchemaDiff,
};
use tidb_parser::model::CIStr;
use tidb_sessionctx::context::{
    DomainAccessor, LatestTableByNameLookup, LatestTableLookup, SqlBindingEntry,
};
use tidb_sessionctx::variable::names::TiDBAnalyzeSkipColumnTypes;
use tidb_sessionctx::variable::statusvar::{
    Statistics, register_statistics, unregister_statistics,
};
use tidb_sessionctx::variable::tidb_defs::DefTiDBLoadBindingTimeout;
use tidb_sessionctx::variable::tidb_vars::{
    SchemaCacheSize, SchemaVersionCacheLimit, register_binding_cache_capacity_hook,
};
use tidb_sessionctx::variable::varsutil::parse_analyze_skip_column_types;
use tidb_statistics::handle::bootstrap::store_init_stats_percentage;
use tidb_statistics::handle::logutil as statslogutil;
use tidb_statistics::handle::syncload::{
    SkipColumnTypesProvider, get_sync_load_concurrency_by_cpu,
};
use tidb_statistics::handle::{Handle as StatsHandle, InfoSchemaProvider, new_handle};
use tidb_systable::sysvar_cache::SysVarCache;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::bind_info::{
    BindInfoCache, DEFAULT_BIND_INFO_LEASE, PrepareBindingHintsFn,
    count_enabled_bindings_in_storage, global_prepare_binding_hints,
    load_bind_info_entries_for_digest_validated, load_bind_info_snapshot_validated,
    parse_bind_info_lease, warn_missing_binding_validator_once,
};
use crate::bind_info_write::{
    BindInfoStore, GlobalBindingSpec, InvalidBindingCache, create_global_binding_in_storage,
    drop_global_binding_in_storage, gc_global_binding_in_storage, new_invalid_binding_cache,
    set_global_binding_status_in_storage,
};
use crate::infosync::{InfoSyncer, ReportInterval, TopologyTimeToRefresh};
use crate::mdl::{
    DEFAULT_MDL_CHECK_LOOK_DURATION, DualStackMdlFilter, MDL_JOB_CACHE_LIMIT, MdlCheckTableInfo,
    MinJobIDRefresher, read_mdl_check_table_info,
};
use crate::meta_policy::{MetaReadPolicy, MetaReadTier};
use crate::schema_validator::{FlashbackKiller, SchemaValidator, new_schema_validator};
use crate::stats_kv::DomainStatsStorageReader;
use crate::status_vars::{DdlStatusProvider, GcStatusProvider};
use crate::syncer::{GlobalVersionEvent, SchemaSyncer, wait_watch_true};
use crate::upgrade_guard::{
    BootstrapSource, RefusalBackoff, SystableSource, UpgradeGuard, classify_systable_error,
    extract_core_systable_from_error, validate_core_systable_schema,
};

/// Default statistics lease (Go `config.Performance.StatsLease = 3s`).
pub const DEFAULT_STATS_LEASE: Duration = Duration::from_secs(3);

/// Default server ID for standalone deployment (`serverIDForStandalone` in Go `domain.go:1380`).
const SERVER_ID_FOR_STANDALONE: u64 = 1;

/// Async callback used by [`Domain::init`] to acquire a cluster-unique `/tidb/server_id/<id>`.
pub type AcquireServerIdFn = Arc<dyn Fn() -> BoxFuture<'static, Result<u64, Error>> + Send + Sync>;

/// Async callback used by [`Domain::close`] to release the node's `/tidb/server_id/<id>` before stopping loops.
pub type ReleaseServerIdFn = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// Callback allocating the next connection ID (`Domain.NextConnID`).
pub type NextConnIdFn = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Callback releasing a connection ID (`Domain.ReleaseConnID`).
pub type ReleaseConnIdFn = Arc<dyn Fn(u64) + Send + Sync>;

/// Callback invoked once during [`Domain::close`] (`Domain.SetOnClose`).
type OnCloseFn = Box<dyn FnOnce() + Send + Sync>;

/// Configuration for [`Domain::init`].
#[derive(Default)]
pub struct DomainInitConfig {
    /// Optional [`InfoSyncer`] attached and initialized during [`Domain::init`].
    pub info_syncer: Option<Arc<InfoSyncer>>,
    /// Optional [`SchemaSyncer`] attached and initialized during [`Domain::init`].
    pub schema_syncer: Option<Arc<dyn SchemaSyncer>>,
    /// When `true`, skips registering `/topology/tidb/<ip>:<listening_port>/{info,ttl}`.
    pub skip_register_to_dashboard: bool,
    /// Set to `true` when an external registration owner (e.g., `poc-domain::SchemaSync` in
    /// Phase 0/1) already holds etcd registration for this node.
    ///
    /// Enforces the single-registration-ownership invariant: `Domain` refuses to attach or start
    /// its own `InfoSyncer` / `SchemaSyncer` when `external_registration_owner` is `true`.
    pub external_registration_owner: bool,
    /// Requests enabling any cluster owner election (DDL / stats / bindinfo / autoid).
    ///
    /// Enforces the startup no-owner-election hard assertion (`N11` §4.1): a read-only `tidb-rs`
    /// node MUST NEVER campaign for any owner role, so `true` always fails [`Domain::init`].
    pub enable_owner_election: bool,
    /// Optional cluster `/tidb/server_id/<id>` acquisition callback (Go `domain.go:1472-1482`).
    pub acquire_server_id: Option<AcquireServerIdFn>,
    /// Optional cluster `/tidb/server_id/<id>` release callback invoked on [`Domain::close`] before stopping loops (Go `domain.go:1282`).
    pub release_server_id: Option<ReleaseServerIdFn>,
}

/// Default schema lease for `tidb-rs` (matching Go TiDB v8.5.8 `DefSchemaLease = 45s`; owner
/// decision 2026-12-02, `D06.5` spec §7.1 D5).
pub const DEFAULT_SCHEMA_LEASE: Duration = Duration::from_secs(45);

/// Background schema reload cadence for the default `45s` lease (owner decision 2026-12-02):
/// reloads every `15s` so each successful reload extends the `45s` lease validity window from the
/// reload's TSO (`schema_validator.go:144-147`).
pub const DEFAULT_SCHEMA_RELOAD_INTERVAL: Duration = Duration::from_secs(15);

/// Computes the background schema reload period for `schema_lease`: `15s` for the default `45s`
/// lease (owner decision 2026-12-02), capped at `schema_lease / 2` (floor `1ms`) so shorter
/// leases still reload at least twice per lease.
// glue: shared schema reload cadence helper used by Domain::load_schema_in_loop
pub fn schema_reload_interval(schema_lease: Duration) -> Duration {
    (schema_lease / 2)
        .min(DEFAULT_SCHEMA_RELOAD_INTERVAL)
        .max(Duration::from_millis(1))
}

/// Validates startup `--lease` and `--schema-sync-max-staleness` bounds (`schema_lease > 0` and
/// `max_staleness >= schema_lease`, `D06.5` spec §7.1 D5).
// glue: fail-fast startup validation for schema lease and max staleness bounds
pub fn validate_schema_lease_limits(
    schema_lease: Duration,
    max_staleness: Duration,
) -> Result<(), String> {
    if schema_lease.is_zero() {
        return Err("the schema lease must be greater than 0".to_owned());
    }
    if max_staleness < schema_lease {
        return Err(format!(
            "schema-sync max staleness ({max_staleness:?}) must not be shorter than the schema lease ({schema_lease:?})"
        ));
    }
    Ok(())
}

/// Callback invoked after [`Domain::reload_at`] successfully installs or renews a live
/// `InfoSchema`, receiving `(reload_ts, schema_version)`.
pub type OnSchemaReloadFn = Arc<dyn Fn(u64, i64) + Send + Sync>;

/// LoadSchemaDiffVersionGapThreshold is the threshold for version gap to reload domain by
/// loading schema diffs
pub const LOAD_SCHEMA_DIFF_VERSION_GAP_THRESHOLD: i64 = 10000;

/// fetchSchemaConcurrency controls the goroutines to load schemas, but more goroutines
/// increase the memory usage when calling json.Unmarshal(), which would cause OOM,
/// so we decrease the concurrency.
const FETCH_SCHEMA_CONCURRENCY: usize = 1;

/// client-go `transaction.RelatedSchemaChange`: the physical table IDs a diff load changed
/// and the action of each.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RelatedSchemaChange {
    pub phy_tbl_ids: Vec<i64>,
    pub action_types: Vec<u64>,
}

/// `autoid.Requirement` of the builder: Go passes the domain itself (`Domain.Store` and
/// `Domain.AutoIDClient`).
// glue: the domain as autoid.Requirement
pub struct StoreRequirement {
    store: Arc<dyn Storage>,
    auto_id_client: Arc<RwLock<Option<Arc<tidb_infoschema::autoid::ClientDiscover>>>>,
}

impl StoreRequirement {
    // glue: constructor sharing Domain's auto_id_client slot
    fn new(
        store: Arc<dyn Storage>,
        auto_id_client: Arc<RwLock<Option<Arc<tidb_infoschema::autoid::ClientDiscover>>>>,
    ) -> Self {
        Self {
            store,
            auto_id_client,
        }
    }
}

impl Requirement for StoreRequirement {
    // glue: interface method Requirement.Store (Domain.Store)
    fn store(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.store)
    }

    // glue: interface method Requirement.AutoIDClient (Domain.AutoIDClient)
    fn auto_id_client(&self) -> Option<Arc<tidb_infoschema::autoid::ClientDiscover>> {
        self.auto_id_client.read().as_ref().map(Arc::clone)
    }
}

/// Adapts `Domain`'s [`crate::infosync::EtcdBackend`] (`first_create = true`) to
/// [`tidb_infoschema::autoid::AutoIDLeaderDiscover`], routing etcd I/O onto `ctrl_handle` when
/// configured (`#474 R-5`).
struct EtcdBackendAutoIDDiscover {
    backend: Arc<dyn crate::infosync::EtcdBackend>,
    ctrl_handle: Arc<RwLock<Option<tokio::runtime::Handle>>>,
}

impl tidb_infoschema::autoid::AutoIDLeaderDiscover for EtcdBackendAutoIDDiscover {
    // glue: adapts EtcdBackend::get(first_create=true) to AutoIDLeaderDiscover
    fn get_first_create<'a>(
        &'a self,
        key: &'a str,
        timeout: Duration,
    ) -> futures::future::BoxFuture<'a, Result<Option<String>, Error>> {
        let backend = Arc::clone(&self.backend);
        let ctrl = self.ctrl_handle.read().clone();
        let key = key.to_owned();
        Box::pin(async move {
            let fut = async move {
                let kvs = backend.get(&key, false, true, timeout).await?;
                let Some(first) = kvs.into_iter().next() else {
                    return Ok(None);
                };
                let addr = String::from_utf8(first.value).map_err(|e| {
                    tidb_base::errors::new(format!("invalid autoid leader utf-8: {e}"))
                })?;
                if addr.is_empty() {
                    return Ok(None);
                }
                Ok(Some(addr))
            };
            if let Some(h) = ctrl {
                h.spawn(fut).await.map_err(|e| {
                    tidb_base::errors::new(format!("autoid etcd lookup task failed: {e}"))
                })?
            } else {
                fut.await
            }
        })
    }
}

/// What `loadInfoSchema` returns: the InfoSchema, whether it came from the cache, the
/// version before loading, the tables a diff load changed (`None`: full load).
pub type LoadResult = (Arc<InfoSchemaV2>, bool, i64, Option<RelatedSchemaChange>);

/// What `Reload` hands to the schema validator and the schema syncer (the PoC domain's
/// until part 2, see the module doc).
#[derive(Clone)]
pub struct ReloadResult {
    /// The loaded (or cached) InfoSchema.
    pub is: Arc<InfoSchemaV2>,
    /// `hitCache`.
    pub hit_cache: bool,
    /// `oldSchemaVersion`.
    pub old_schema_version: i64,
    /// `changes` (`None`: a full load, which resets the validator).
    pub changes: Option<RelatedSchemaChange>,
    /// The timestamp the schema was loaded at (`SchemaValidator.Update`'s `leaseGrantTS`).
    pub version: u64,
}

/// Optional gate consulted before reporting a new schema version to etcd when `EnableMDL`
/// is disabled, so a coexisting PoC `Registry` can require its own schema reload and
/// in-flight statement drain before advancing `/tidb/ddl/all_schema_versions/<ddl_id>`.
pub type SelfVersionGate = Arc<dyn Fn(i64) -> bool + Send + Sync>;

#[derive(Clone, Debug)]
struct StrictSystableFailure {
    table: String,
    table_id: i64,
    table_version: u16,
    detail: String,
}

#[derive(Default)]
struct StrictScanReport {
    incompatible: Mutex<Vec<IncompatibleTableEntry>>,
    systable_error: Mutex<Option<StrictSystableFailure>>,
    validated_mdl: AtomicBool,
}

impl StrictScanReport {
    // glue: D06.5 Part 2d L4 strict scan failure recorder
    fn record_systable_failure(
        &self,
        table: String,
        table_id: i64,
        table_version: u16,
        detail: String,
    ) {
        let mut slot = self.systable_error.lock();
        if slot.is_none() {
            *slot = Some(StrictSystableFailure {
                table,
                table_id,
                table_version,
                detail,
            });
        }
    }
}

enum DiffLoadFailure {
    UnknownDiff {
        action_type: i64,
        schema_version: i64,
    },
    Other(Error),
}

impl From<Error> for DiffLoadFailure {
    // glue: Error to DiffLoadFailure conversion
    fn from(err: Error) -> Self {
        Self::Other(err)
    }
}

/// Result cached by [`BindInfoSingleflight`]: `(valid_entries, validated_schema_version)`.
type BindInfoSingleflightResult = Result<(Vec<Arc<SqlBindingEntry>>, Option<i64>), String>;

/// Per-`(cache_generation, sql_digest)` singleflight map deduplicating concurrent
/// `LoadBindingsFromStorage` calls without allowing a post-reload caller to reuse a stale in-flight
/// load started under an earlier cache generation.
type BindInfoSingleflight =
    Arc<Mutex<HashMap<(u64, String), watch::Receiver<Option<BindInfoSingleflightResult>>>>>;

/// Domain represents a storage space. Different domains can use the same database name.
/// Multiple domains can be used in parallel without synchronization.
pub struct Domain {
    store: Arc<dyn Storage>,
    requirement: Arc<dyn Requirement>,
    pub(crate) info_cache: Arc<InfoCache>,
    schema_lease: Duration,
    schema_validator: Arc<SchemaValidator>,
    /// Optional node-side schema syncer (default `None` to preserve single-owner etcd
    /// registration while `poc-domain` still owns registration in Phase 0/1).
    schema_syncer: RwLock<Option<Arc<dyn SchemaSyncer>>>,
    /// Optional gate guarding MDL-OFF `update_self_version` reports (coexisting PoC drain).
    self_version_gate: RwLock<Option<SelfVersionGate>>,
    /// Optional node-side `InfoSyncer` (`do.info` in Go).
    info: Arc<RwLock<Option<Arc<InfoSyncer>>>>,
    /// Whether `/topology/tidb/<ip>:<listening_port>` registration is disabled.
    skip_register_to_dashboard: AtomicBool,
    /// Whether an external owner (`poc-domain::SchemaSync`) holds etcd registration.
    external_registration_owner: AtomicBool,
    /// Read-only invariant: owner election is always disabled (`false`).
    owner_election_enabled: AtomicBool,
    /// Cluster-unique server ID (`do.serverID` in Go).
    server_id: AtomicU64,
    /// `1` when `/tidb/server_id` acquisition failed / lost PD connection (`do.isLostConnectionToPD`).
    is_lost_connection_to_pd: AtomicU32,
    /// Optional cluster `/tidb/server_id/<id>` release callback invoked during [`Domain::close`].
    release_server_id: Mutex<Option<ReleaseServerIdFn>>,
    /// Optional lock-free cluster privilege handle (`do.privHandle` in Go).
    privilege_handle: RwLock<Option<Arc<tidb_privilege::Handle>>>,
    /// Optional wired connection ID allocator `NextID` callback (`do.connIDAllocator`).
    conn_id_next: RwLock<Option<NextConnIdFn>>,
    /// Optional wired connection ID allocator `Release` callback (`do.connIDAllocator`).
    conn_id_release: RwLock<Option<ReleaseConnIdFn>>,
    /// Fallback monotonic connection ID counter when no external `ServerSessionManager` allocator is wired.
    fallback_conn_id: AtomicU64,
    /// Optional callback invoked once during [`Domain::close`] (`do.onClose`).
    on_close: Mutex<Option<OnCloseFn>>,
    /// Shared system variable cache (`mysql.global_variables`, D06.5 spec §8).
    sys_var_cache: RwLock<Arc<SysVarCache>>,
    /// Shared `mysql.tidb` key-value snapshot (`tidb_gc_*`, etc.).
    tidb_table: crate::status_vars::SharedTidbTable,
    /// Registered `SHOW STATUS` provider for `server_id` and `ddl_schema_version` (`#1327`).
    ddl_status_provider: Arc<DdlStatusProvider>,
    /// Registered `SHOW STATUS` provider for `tidb_gc_*` (`#1327`).
    gc_status_provider: Arc<GcStatusProvider>,
    /// Read-only minimal pending DDL `job_id` refresher (`do.minJobIDRefresher`).
    min_job_id_refresher: Arc<MinJobIDRefresher>,
    /// Snapshot of pending MDL checks from `mysql.tidb_mdl_info` (`do.mdlCheckTableInfo`).
    mdl_check_table_info: Arc<Mutex<MdlCheckTableInfo>>,
    /// Capacity-1 wakeup channel notifying `mdl_check_loop` after `refresh_mdl_check_table_info`.
    mdl_check_tx: mpsc::Sender<()>,
    mdl_check_rx: Mutex<Option<mpsc::Receiver<()>>>,
    /// Check period for `mdl_check_loop` (Go `mdlCheckLookDuration = 50ms`).
    mdl_check_duration: RwLock<Duration>,
    /// Optional dual-stack MDL filter callback for coexisting PoC consumers (`#549` #1).
    dual_stack_mdl_filter: RwLock<Option<DualStackMdlFilter>>,
    /// Shutdown signal (`do.exit` in Go) stopping `loadSchemaInLoop`, `infoSyncerKeeper`,
    /// `topologySyncerKeeper`, `mustRestartSyncer`, and `mustReload`.
    pub(crate) exit_tx: watch::Sender<bool>,
    /// Background task handle for [`Domain::load_schema_in_loop`].
    schema_loop_handle: Mutex<Option<JoinHandle<()>>>,
    /// Background task handle for [`MinJobIDRefresher::start`].
    min_job_id_handle: Mutex<Option<JoinHandle<()>>>,
    /// Background task handle for [`Domain::mdl_check_loop`].
    mdl_check_handle: Mutex<Option<JoinHandle<()>>>,
    /// Background task handle for [`Domain::info_syncer_keeper`].
    info_keeper_handle: Mutex<Option<JoinHandle<()>>>,
    /// Background task handle for [`Domain::topology_syncer_keeper`].
    topology_keeper_handle: Mutex<Option<JoinHandle<()>>>,
    /// `m`: Reload runs once at a time (held across the loads' awaits).
    m: tokio::sync::Mutex<()>,
    /// Optional explicit control-plane runtime handle (`ControlRuntime`) for lazy domain tasks
    /// such as the instance plan cache background loops (`plan_cache.rs`) and `InfoCache` GC.
    pub(crate) ctrl_handle: Arc<RwLock<Option<tokio::runtime::Handle>>>,
    /// In-flight `InfoCache::gc_old_version` task spawned on `ControlRuntime` (at most one).
    gc_old_version_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
    /// Ensures `planCacheEvictTrigger` / `planCacheMetricsAndVars` are spawned at most once.
    pub(crate) plan_cache_loops_started: AtomicBool,
    /// Background task handles for the instance plan cache loops.
    pub(crate) plan_cache_handles: Mutex<Vec<JoinHandle<()>>>,
    /// Statistics refresh lease (`None` disables background stats loading, matching Go `statsLease < 0`).
    stats_lease: RwLock<Option<Duration>>,
    /// Read-only statistics handle (`do.statsHandle` in Go, D11.2 / D06.5).
    pub(crate) stats_handle: Arc<RwLock<Option<Arc<StatsHandle>>>>,
    /// Whether the stats background updater has been started (`do.statsUpdating` in Go).
    stats_updating: AtomicBool,
    /// Background task handles for `loadStatsWorker`, `asyncLoadHistogram`, and `SubLoadWorker`s.
    stats_loop_handles: Mutex<Vec<JoinHandle<()>>>,
    /// Cached enabled bindings from `mysql.bind_info` (`#832` Option 2 binding fallback, D13.2).
    bind_info_cache: Arc<BindInfoCache>,
    /// Keeps the weak `SET GLOBAL tidb_mem_quota_binding_cache` capacity hook alive for this Domain.
    _bind_info_capacity_hook: Arc<dyn Fn(i64) + Send + Sync>,
    /// Per-`sql_digest` singleflight map for Decision 4A on-demand binding reloads.
    bind_info_singleflight: BindInfoSingleflight,
    /// Refresh lease for `mysql.bind_info` (`config.performance.bind_info_lease`, default 3s).
    bind_info_lease: RwLock<Option<Duration>>,
    /// Timezone [`Location`](tidb_base::gostd::time::Location) latched once at the domain's first
    /// `mysql.bind_info` load (matching Go's pooled internal session in `do.sysSessionPool`, whose
    /// `loadCommonGlobalVariablesIfNeeded` / `CommonGlobalLoaded` loads `@@global.time_zone` once
    /// and retains that timezone across subsequent `SET GLOBAL time_zone` changes).
    bind_info_time_zone: std::sync::OnceLock<Arc<tidb_base::gostd::time::Location>>,
    /// Background task handle for `load_bind_info_loop`.
    bind_info_loop_handle: Mutex<Option<JoinHandle<()>>>,
    /// Optional control-plane pessimistic write store for `mysql.bind_info` (`D13.2 S4`).
    bind_info_store: RwLock<Option<Arc<dyn BindInfoStore>>>,
    /// Pending invalid global bindings queued by the optimizer for background soft-deletion (`D13.2 S4`).
    invalid_bindings: Arc<InvalidBindingCache>,
    /// Optional bindinfo owner predicate (`D13.2 S4`). Defaults to `None` (`false`), enforcing
    /// `N11` §4.1 so read-only `tidb-rs` nodes never run owner-only `GCGlobalBinding` in mixed
    /// Go+rs clusters (pure `tidb-rs` `/tidb/bindinfo/owner` election is tracked in `#1373`).
    bindinfo_owner_fn: RwLock<Option<Arc<dyn Fn() -> bool + Send + Sync>>>,
    /// When `true` (enforced by `Domain::start_cluster_on`), `reload_bind_info*` fails fast if
    /// no binding validator hook is registered instead of silently skipping validation (`#1329`).
    require_binding_validator: AtomicBool,
    /// Optional per-domain override for the binding validator hook (primarily for isolated tests).
    binding_validator_override: RwLock<Option<Option<PrepareBindingHintsFn>>>,
    /// Background task handle for periodic dump-file GC (`DumpFileGcChecker`, 10m lease / 1h retention).
    dump_file_gc_handle: Mutex<Option<JoinHandle<()>>>,
    /// In-memory top-N and recent slow query lists (`do.slowQuery` in Go, `ADMIN SHOW SLOW`).
    slow_query: Arc<crate::topn_slow_query::TopNSlowQueries>,
    /// Background task handle for `top_n_slow_query_loop`.
    top_n_slow_query_handle: Mutex<Option<JoinHandle<()>>>,
    /// Configurable control-plane metadata read timeouts, priority, and bounded retry policy.
    meta_read_policy: RwLock<MetaReadPolicy>,
    /// `instancePlanCache`: set once by `InitInstancePlanCache` (plan_cache.rs).
    pub(crate) instance_plan_cache:
        std::sync::OnceLock<Arc<dyn tidb_sessionctx::context::InstancePlanCache>>,
    /// Shared L1–L4 mixed-cluster rolling upgrade protection guard (D06.5 Part 2d).
    upgrade_guard: Arc<UpgradeGuard>,
    /// Forces the next live `load_info_schema` to run unified Strict Full Reload (e.g., on `Syncer::Restart`).
    force_strict_full_reload: AtomicBool,
    /// Tracks whether active `InfoSyncer`/`SchemaSyncer` leases were revoked due to node refusal.
    sessions_revoked_by_refusal: AtomicBool,
    /// Refusal generation last revoked by [`Domain::revoke_sessions_for_refusal`].
    last_revoked_gen: AtomicU64,
    /// Serializes refusal session revocation vs post-refusal session recovery (never held across
    /// `notified_*` or loop waits).
    session_lifecycle_lock: tokio::sync::Mutex<()>,
    /// Wakes `info_syncer_keeper` and `mdl_check_loop` once `recover_sessions_after_refusal` clears
    /// `sessions_revoked_by_refusal` and restores cluster sessions.
    sessions_recovered_notify: tokio::sync::Notify,
    /// Throttles L1 bootstrap version checks (`mBootstrapKey` / `mysql.tidb`) to `schema_lease`.
    last_l1_bootstrap_check: Mutex<Option<Instant>>,
    /// Throttles L1 peer `/tidb/server/info/*` checks to `schema_lease`.
    last_l1_peer_check: Mutex<Option<Instant>>,
    /// Singleflight channel for detached external-TS schema-lag reloads so `N` concurrent
    /// callers coalesce onto 1 reload and a caller timeout never cancels `Domain::reload()`.
    external_reload_flight: Mutex<Option<watch::Receiver<bool>>>,
    /// Control-plane runtime injected into cached tables on InfoSchema load / SIEVE reload
    /// (D06.4 part 2, `specs/D06.4-table/cached-table-spec.md` §3.3).
    table_cache_runtime: RwLock<Option<Arc<TableCacheRuntime>>>,
    /// Parent cancellation token cancelled on `Domain::close()` to stop all cached-table tasks.
    table_cache_shutdown: CancellationToken,
    /// Optional explicit etcd client backend (`do.etcdClient` in Go); falls back to `InfoSyncer::etcd_backend`.
    etcd_backend: RwLock<Option<Arc<dyn crate::infosync::EtcdBackend>>>,
    /// Shared `AUTO_ID_CACHE = 1` read-only `ClientDiscover` slot wired into [`StoreRequirement`].
    auto_id_client: Arc<RwLock<Option<Arc<tidb_infoschema::autoid::ClientDiscover>>>>,
    /// Node-local tracker for internal background system processes (`do.sysProcesses` in Go).
    sys_processes: Arc<SysProcesses>,
    /// Type-erased watchdog handles (`ExpensiveQueryHandle`, `MemoryUsageAlarmHandle`,
    /// `ServerMemoryLimitHandle`) wired by the server binary (N0 rank 12 cannot depend on
    /// `tidb-session` rank 14).
    expensive_query_handle: RwLock<Option<Arc<dyn std::any::Any + Send + Sync>>>,
    memory_usage_alarm_handle: RwLock<Option<Arc<dyn std::any::Any + Send + Sync>>>,
    server_memory_limit_handle: RwLock<Option<Arc<dyn std::any::Any + Send + Sync>>>,
    /// Shared active `start_ts` tracker reported to `/tidb/server/minstartts/<ddl_id>`.
    min_start_ts: Arc<crate::min_start_ts::MinStartTsTracker>,
    /// Optional callback invoked after live `reload_at` installs/renews an `InfoSchema`.
    on_schema_reload: RwLock<Option<OnSchemaReloadFn>>,
    /// Deferred MDL-OFF schema version awaiting `self_version_gate` clearance.
    pending_self_version: AtomicI64,
    /// Max staleness bound before a stalled sync loop self-deregisters (`>= schema_lease`).
    max_staleness: RwLock<Duration>,
    /// Optional stall-file test hook (`--schema-sync-stall-file`).
    stall_file: RwLock<Option<std::path::PathBuf>>,
    /// In-memory stall test hook (`Domain::set_stalled`).
    stalled: AtomicBool,
    /// Wakeup signal notifying `load_schema_in_loop` when `set_stalled` changes.
    stall_notify: tokio::sync::Notify,
    /// Whether the node self-deregistered due to the sync loop being stalled.
    stalled_deregistered: AtomicBool,
    /// Whether this domain has completed at least one live schema reload.
    ever_synced: AtomicBool,
    /// Monotonic registration epoch incremented on every registration/deregistration.
    reg_epoch: AtomicU64,
    /// Whether the most recent deregistration was caused by PD/etcd connectivity loss.
    deregistered_on_pd_loss: AtomicBool,
    /// Reporting interval for `/tidb/server/minstartts/<ddl_id>` (default 30s).
    min_start_ts_interval: RwLock<Duration>,
    /// Background task handle for `InfoSyncer::watch_ddl_owner_loop`.
    ddl_owner_watcher_handle: Mutex<Option<JoinHandle<()>>>,
    /// Background task handle for `ServerIdLease::spawn_keeper_on`.
    server_id_keeper_handle: Mutex<Option<JoinHandle<()>>>,
    /// Optional cluster `/tidb/server_id/<id>` lease handle when global kill is enabled.
    #[cfg(feature = "etcd")]
    server_id_lease: RwLock<Option<Arc<crate::server_id::ServerIdLease>>>,
    /// PD-backed resource group controller (`do.resourceGroupsController`, block D15.2).
    pub(crate) resource_groups_controller:
        Arc<RwLock<Option<Arc<tikv_client::ResourceGroupController>>>>,
    /// Read-only runaway query manager (`do.runawayManager`, block D15.2 / D1-A).
    pub(crate) runaway_manager: RwLock<Option<Arc<crate::runaway::Manager>>>,
    /// Cancellation token stopping [`runaway::Manager::runaway_watch_sync_loop`] on `Domain::close`.
    pub(crate) runaway_cancel: CancellationToken,
    /// Background task handle for [`runaway::Manager::runaway_watch_sync_loop`].
    runaway_sync_handle: Mutex<Option<JoinHandle<()>>>,
}

/// Interface implemented by internal system sessions tracked in [`SysProcesses`]
/// (Go `pkg/util/sysproctrack.TrackProc`).
pub trait TrackProc: Send + Sync {
    /// Returns the process's current `ProcessInfo` snapshot, if any.
    // glue: TrackProc.ShowProcess interface method
    fn show_process(&self) -> Option<Arc<tidb_sessionctx::session_mgr::ProcessInfo>>;
    /// Updates the session's `ConnectionID` (`0` when untracked).
    // glue: TrackProc.SetConnectionID interface method
    fn set_connection_id(&self, id: u64);
    /// Resets the session's kill signal (`SQLKiller.Reset()`).
    // glue: TrackProc.ResetKillSignal interface method
    fn reset_kill_signal(&self);
    /// Sends the query-interrupted kill signal (`SQLKiller.SendKillSignal(QueryInterrupted)`).
    // glue: TrackProc.KillQuery interface method
    fn kill_query(&self);
}

/// SysProcesses holds the tracked internal system processes (`pkg/domain/domain.go:3524-3574`).
#[derive(Default)]
pub struct SysProcesses {
    proc_map: RwLock<HashMap<u64, Arc<dyn TrackProc>>>,
}

impl SysProcesses {
    /// Creates an empty [`SysProcesses`] tracker.
    // glue: constructor for Domain.sys_processes
    pub fn new() -> Self {
        Self::default()
    }

    /// Track tracks the sys process into `proc_map` (`pkg/domain/domain.go:3530-3540`).
    // go: SysProcesses.Track L1
    pub fn track(&self, id: u64, proc: Arc<dyn TrackProc>) -> Result<(), Error> {
        let mut map = self.proc_map.write();
        if let Some(old_proc) = map.get(&id)
            && !Arc::ptr_eq(old_proc, &proc)
        {
            return Err(tidb_base::errors::new(format!("The ID is in use: {id}")));
        }
        proc.set_connection_id(id);
        proc.reset_kill_signal();
        map.insert(id, proc);
        Ok(())
    }

    /// UnTrack removes the sys process from `proc_map` (`pkg/domain/domain.go:3543-3551`).
    // go: SysProcesses.UnTrack L1
    pub fn untrack(&self, id: u64) {
        let mut map = self.proc_map.write();
        if let Some(proc) = map.remove(&id) {
            proc.set_connection_id(0);
            proc.reset_kill_signal();
        }
    }

    /// GetSysProcessList gets the map of active system `ProcessInfo` snapshots
    /// (`pkg/domain/domain.go:3554-3565`).
    // go: SysProcesses.GetSysProcessList L1
    pub fn get_sys_process_list(
        &self,
    ) -> HashMap<u64, Arc<tidb_sessionctx::session_mgr::ProcessInfo>> {
        let map = self.proc_map.read();
        let mut rs = HashMap::with_capacity(map.len());
        for (&conn_id, proc) in map.iter() {
            if let Some(pi) = proc.show_process()
                && pi.id == conn_id
            {
                rs.insert(conn_id, pi);
            }
        }
        rs
    }

    /// KillSysProcess kills the sys process with the specified ID
    /// (`pkg/domain/domain.go:3568-3574`).
    // go: SysProcesses.KillSysProcess L1
    pub fn kill_sys_process(&self, id: u64) {
        let map = self.proc_map.read();
        if let Some(proc) = map.get(&id) {
            proc.kill_query();
        }
    }

    /// Kills all currently tracked internal system processes during shutdown.
    // glue: shutdown drain helper for Domain::close
    pub(crate) fn kill_all(&self) {
        let map = self.proc_map.read();
        for proc in map.values() {
            proc.kill_query();
        }
    }
}

/// `NewDomain`: constructs a [`Domain`] with the default 45 s schema lease
/// ([`DEFAULT_SCHEMA_LEASE`], matching Go `DefSchemaLease`).
// go: NewDomain L2 (store, InfoCache, SchemaValidator, and optional SchemaSyncer)
pub fn new_domain(store: Arc<dyn Storage>) -> Domain {
    new_domain_with_lease(store, DEFAULT_SCHEMA_LEASE)
}

/// Constructs a [`Domain`] with an explicit schema lease duration.
// glue: NewDomain with explicit schema lease
pub fn new_domain_with_lease(store: Arc<dyn Storage>, schema_lease: Duration) -> Domain {
    new_domain_with_lease_and_guard(store, schema_lease, Arc::new(UpgradeGuard::new()))
}

/// Constructs a [`Domain`] with an explicit schema lease duration and shared [`UpgradeGuard`].
// glue: NewDomain with explicit schema lease and shared UpgradeGuard
pub fn new_domain_with_lease_and_guard(
    store: Arc<dyn Storage>,
    schema_lease: Duration,
    upgrade_guard: Arc<UpgradeGuard>,
) -> Domain {
    let capacity = SchemaVersionCacheLimit.load(Ordering::SeqCst).max(0) as usize;
    let auto_id_client: Arc<RwLock<Option<Arc<tidb_infoschema::autoid::ClientDiscover>>>> =
        Arc::new(RwLock::new(None));
    let requirement: Arc<dyn Requirement> = Arc::new(StoreRequirement::new(
        Arc::clone(&store),
        Arc::clone(&auto_id_client),
    ));
    let info_cache = Arc::new(new_cache(Some(Arc::clone(&requirement)), capacity));
    info_cache.data.enable_incompatible_table_gauge();
    let cache_for_validator = Arc::clone(&info_cache);
    let schema_validator = Arc::new(new_schema_validator(
        schema_lease,
        Some(Arc::new(move || {
            cache_for_validator
                .get_latest()
                .map_or(0, |is| is.schema_meta_version())
        })),
    ));
    let (exit_tx, _) = watch::channel(false);
    let (mdl_check_tx, mdl_check_rx) = mpsc::channel(1);
    let ctrl_handle: Arc<RwLock<Option<tokio::runtime::Handle>>> = Arc::new(RwLock::new(None));
    let gc_old_version_handle: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::new(Mutex::new(None));
    let gc_running = Arc::new(AtomicBool::new(false));
    {
        let ic_weak = Arc::downgrade(&info_cache);
        let ctrl_slot = Arc::clone(&ctrl_handle);
        let handle_slot = Arc::clone(&gc_old_version_handle);
        let running = Arc::clone(&gc_running);
        let exit_rx = exit_tx.subscribe();
        info_cache.set_gc_trigger(Some(Arc::new(move |current_version| {
            if *exit_rx.borrow() {
                return;
            }
            if running
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return;
            }
            let rt = ctrl_slot
                .read()
                .clone()
                .or_else(|| tokio::runtime::Handle::try_current().ok());
            let (Some(rt), Some(ic)) = (rt, ic_weak.upgrade()) else {
                running.store(false, Ordering::Release);
                return;
            };
            let running_done = Arc::clone(&running);
            let h = rt.spawn(async move {
                struct GcGuard(Arc<AtomicBool>);
                impl Drop for GcGuard {
                    // glue: clears in-flight gc_old_version flag on exit or abort
                    fn drop(&mut self) {
                        self.0.store(false, Ordering::Release);
                    }
                }
                let _guard = GcGuard(running_done);
                ic.gc_old_version(current_version).await;
            });
            *handle_slot.lock() = Some(h);
        })));
    }
    tidb_metrics::init_bindinfo_metrics();
    let bind_info_cache = Arc::new(BindInfoCache::new());
    register_statistics(Arc::clone(&bind_info_cache) as Arc<dyn Statistics>);
    let info: Arc<RwLock<Option<Arc<InfoSyncer>>>> = Arc::new(RwLock::new(None));
    let tidb_table: crate::status_vars::SharedTidbTable =
        Arc::new(RwLock::new(Arc::new(RwLock::new(HashMap::new()))));
    let ddl_status_provider = Arc::new(DdlStatusProvider::new(
        Arc::clone(&info),
        Arc::clone(&info_cache),
    ));
    let gc_status_provider = Arc::new(GcStatusProvider::new(Arc::clone(&tidb_table)));
    register_statistics(Arc::clone(&ddl_status_provider) as Arc<dyn Statistics>);
    register_statistics(Arc::clone(&gc_status_provider) as Arc<dyn Statistics>);
    let bind_info_capacity_hook: Arc<dyn Fn(i64) + Send + Sync> = {
        let weak_cache = Arc::downgrade(&bind_info_cache);
        Arc::new(move |cap: i64| {
            if let Some(cache) = weak_cache.upgrade() {
                cache.set_binding_cache_capacity(cap);
            }
        })
    };
    register_binding_cache_capacity_hook(Arc::downgrade(&bind_info_capacity_hook));

    let domain = Domain {
        info_cache,
        schema_lease,
        schema_validator,
        schema_syncer: RwLock::new(None),
        self_version_gate: RwLock::new(None),
        info,
        skip_register_to_dashboard: AtomicBool::new(false),
        external_registration_owner: AtomicBool::new(false),
        owner_election_enabled: AtomicBool::new(false),
        server_id: AtomicU64::new(0),
        is_lost_connection_to_pd: AtomicU32::new(0),
        release_server_id: Mutex::new(None),
        privilege_handle: RwLock::new(None),
        conn_id_next: RwLock::new(None),
        conn_id_release: RwLock::new(None),
        fallback_conn_id: AtomicU64::new(0),
        on_close: Mutex::new(None),
        sys_var_cache: RwLock::new(Arc::new(SysVarCache::new())),
        tidb_table,
        ddl_status_provider,
        gc_status_provider,
        min_job_id_refresher: Arc::new(MinJobIDRefresher::new()),
        mdl_check_table_info: Arc::new(Mutex::new(MdlCheckTableInfo::default())),
        mdl_check_tx,
        mdl_check_rx: Mutex::new(Some(mdl_check_rx)),
        mdl_check_duration: RwLock::new(DEFAULT_MDL_CHECK_LOOK_DURATION),
        dual_stack_mdl_filter: RwLock::new(None),
        exit_tx,
        schema_loop_handle: Mutex::new(None),
        min_job_id_handle: Mutex::new(None),
        mdl_check_handle: Mutex::new(None),
        info_keeper_handle: Mutex::new(None),
        topology_keeper_handle: Mutex::new(None),
        requirement,
        store,
        m: tokio::sync::Mutex::new(()),
        ctrl_handle,
        gc_old_version_handle,
        plan_cache_loops_started: AtomicBool::new(false),
        plan_cache_handles: Mutex::new(Vec::new()),
        stats_lease: RwLock::new(Some(DEFAULT_STATS_LEASE)),
        stats_handle: Arc::new(RwLock::new(None)),
        stats_updating: AtomicBool::new(false),
        stats_loop_handles: Mutex::new(Vec::new()),
        bind_info_cache,
        _bind_info_capacity_hook: bind_info_capacity_hook,
        bind_info_singleflight: Arc::new(Mutex::new(HashMap::new())),
        bind_info_lease: RwLock::new(parse_bind_info_lease(
            &config::get_global_config().performance.bind_info_lease,
        )),
        bind_info_time_zone: std::sync::OnceLock::new(),
        bind_info_loop_handle: Mutex::new(None),
        bind_info_store: RwLock::new(None),
        invalid_bindings: Arc::new(new_invalid_binding_cache()),
        bindinfo_owner_fn: RwLock::new(None),
        require_binding_validator: AtomicBool::new(false),
        binding_validator_override: RwLock::new(None),
        dump_file_gc_handle: Mutex::new(None),
        slow_query: Arc::new(crate::topn_slow_query::TopNSlowQueries::new(
            config::get_global_config()
                .in_mem_slow_query_top_n_num
                .max(0) as usize,
            crate::topn_slow_query::TopNSlowQueries::DEFAULT_PERIOD,
            config::get_global_config()
                .in_mem_slow_query_recent_num
                .max(0) as usize,
        )),
        top_n_slow_query_handle: Mutex::new(None),
        meta_read_policy: RwLock::new(MetaReadPolicy::default()),
        instance_plan_cache: std::sync::OnceLock::new(),
        upgrade_guard,
        force_strict_full_reload: AtomicBool::new(false),
        sessions_revoked_by_refusal: AtomicBool::new(false),
        last_revoked_gen: AtomicU64::new(0),
        session_lifecycle_lock: tokio::sync::Mutex::new(()),
        sessions_recovered_notify: tokio::sync::Notify::new(),
        last_l1_bootstrap_check: Mutex::new(None),
        last_l1_peer_check: Mutex::new(None),
        external_reload_flight: Mutex::new(None),
        table_cache_runtime: RwLock::new(None),
        table_cache_shutdown: CancellationToken::new(),
        etcd_backend: RwLock::new(None),
        auto_id_client,
        sys_processes: Arc::new(SysProcesses::new()),
        expensive_query_handle: RwLock::new(None),
        memory_usage_alarm_handle: RwLock::new(None),
        server_memory_limit_handle: RwLock::new(None),
        min_start_ts: crate::min_start_ts::MinStartTsTracker::new(),
        on_schema_reload: RwLock::new(None),
        pending_self_version: AtomicI64::new(0),
        max_staleness: RwLock::new(schema_lease),
        stall_file: RwLock::new(None),
        stalled: AtomicBool::new(false),
        stall_notify: tokio::sync::Notify::new(),
        stalled_deregistered: AtomicBool::new(false),
        ever_synced: AtomicBool::new(false),
        reg_epoch: AtomicU64::new(0),
        deregistered_on_pd_loss: AtomicBool::new(false),
        min_start_ts_interval: RwLock::new(ReportInterval),
        ddl_owner_watcher_handle: Mutex::new(None),
        server_id_keeper_handle: Mutex::new(None),
        #[cfg(feature = "etcd")]
        server_id_lease: RwLock::new(None),
        resource_groups_controller: Arc::new(RwLock::new(None)),
        runaway_manager: RwLock::new(None),
        runaway_cancel: CancellationToken::new(),
        runaway_sync_handle: Mutex::new(None),
    };
    domain.init_domain_sys_vars();
    domain
}

/// `mathutil.Divide2Batches`: split `total` into `batches` sizes differing by at most one.
// go-dep: util/mathutil.Divide2Batches L1
fn divide2_batches(mut total: usize, batches: usize) -> Vec<usize> {
    let mut result = Vec::with_capacity(batches);
    let quotient = total / batches;
    let mut remainder = total % batches;
    while total > 0 {
        let mut size = quotient;
        if remainder > 0 {
            size += 1;
            remainder -= 1;
        }
        result.push(size);
        total -= size;
    }
    result
}

/// shouldUseV2 decides whether to use infoschema v2.
/// When loading snapshot, infoschema should keep the same as before to avoid v1/v2 switch.
/// Otherwise, it is decided by enabledV2. Only v2 exists (module doc): `enableV2` and the
/// old schema's `IsV2` are always true.
// go: shouldUseV2 L1
pub fn should_use_v2(
    enable_v2: bool,
    old: Option<&InfoSchemaV2>,
    is_snapshot: bool,
) -> (bool, bool) {
    // case 1: no information about old
    let Some(old) = old else {
        return (enable_v2, false);
    };
    // case 2: snapshot load should keep the same as old
    let (old_is_v2, _) = tidb_infoschema::infoschema_v2::is_v2(old);
    if is_snapshot {
        return (old_is_v2, false);
    }
    // case 3: the most general case
    (enable_v2, old_is_v2 != enable_v2)
}

// go: canSkipSchemaCheckerDDL L1
pub fn can_skip_schema_checker_ddl(tp: ActionType) -> bool {
    tp == ActionUpdateTiFlashReplicaStatus || tp == ActionSetTiFlashReplica
}

impl Domain {
    // go: Domain.InfoCache L1
    pub fn info_cache(&self) -> &InfoCache {
        &self.info_cache
    }

    /// Returns a cloned `Arc` handle to this domain's [`InfoCache`] (for `InfoSyncer`
    /// `ReportMinStartTS` wiring).
    // glue: Arc accessor for Domain.info_cache
    pub fn info_cache_arc(&self) -> Arc<InfoCache> {
        Arc::clone(&self.info_cache)
    }

    /// Returns the domain-level cached-table shutdown token (cancelled in [`Domain::close`]).
    // glue: cached-table lifecycle shutdown token
    pub fn table_cache_shutdown_token(&self) -> CancellationToken {
        self.table_cache_shutdown.clone()
    }

    /// Installs the control-plane [`TableCacheRuntime`] passed to every `InfoSchema` [`Builder`]
    /// and `InfoSchemaV2` SIEVE reload so cached tables initialize with `CachedTable::init`
    /// (`specs/D06.4-table/cached-table-spec.md` §3.3).
    // glue: install TableCacheRuntime for InfoSchema cached-table Factory
    pub fn set_table_cache_runtime(&self, runtime: Arc<TableCacheRuntime>) {
        *self.table_cache_runtime.write() = Some(runtime);
    }

    // glue: build InfoSchema cached-table Factory from installed TableCacheRuntime
    fn table_cache_factory(&self) -> Option<Factory> {
        self.table_cache_runtime
            .read()
            .as_ref()
            .map(|rt| table_cache_factory(Arc::clone(rt)))
    }

    /// Returns this domain's [`SchemaValidator`].
    // glue: accessor for Go field Domain.SchemaValidator
    pub fn schema_validator(&self) -> &Arc<SchemaValidator> {
        &self.schema_validator
    }

    /// Returns the TSO watermark of the latest successful schema sync (falling back to the latest
    /// `InfoCache` diff commit timestamp when `SchemaValidator` has not been driven yet).
    // glue: synced schema TSO watermark for external read-ts schema-lag detection
    pub fn synced_ts(&self) -> u64 {
        let v = self.schema_validator.synced_ts();
        if v != 0 {
            v
        } else {
            self.info_cache.latest_schema_ts()
        }
    }

    /// Resolves an in-memory [`InfoSchemaV2`] for an externally supplied pinned `ts` without
    /// querying TiKV metadata (`specs/tiproxy-shadow-reads/brief.md` §3.2 #2(a)).
    // glue: O(1) in-memory external-ts schema drift resolution
    pub fn resolve_schema_for_external_ts(
        &self,
        ts: u64,
    ) -> tidb_infoschema::cache::ExternalTsSchema {
        self.info_cache.resolve_for_external_ts(ts)
    }

    /// Coalesces concurrent callers onto a single detached schema reload flight (spawned on
    /// `ctrl_handle` when configured, else the current Tokio runtime) when
    /// `external_ts > self.synced_ts()`, waiting at most `timeout` for completion and returning
    /// the updated `synced_ts` watermark.
    ///
    /// Timeout only aborts the caller's notification wait — it never cancels `Domain::reload()`
    /// mid-flight (preserving `force_strict_full_reload` cancellation safety and avoiding reload
    /// stampedes). If `timeout.is_zero()` or `self.synced_ts() >= external_ts`, returns
    /// immediately with zero waiting or TiKV/PD traffic (`specs/tiproxy-shadow-reads/brief.md`
    /// §3.2 #2(b)).
    // glue: cancel-safe singleflight schema reload for external read-ts schema lag
    pub async fn wait_or_reload_for_external_ts(
        self: &Arc<Self>,
        external_ts: u64,
        timeout: Duration,
    ) -> u64 {
        let cur = self.synced_ts();
        if cur >= external_ts || timeout.is_zero() {
            return cur;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        // At most two waits: if we joined an already-in-flight reload that started before
        // `external_ts` was committed and finished with `synced_ts < external_ts`, trigger one
        // fresh flight within the remaining timeout budget.
        for attempt in 0..2 {
            let (mut rx, started_new) = {
                let mut guard = self.external_reload_flight.lock();
                let cur = self.synced_ts();
                if cur >= external_ts {
                    return cur;
                }
                if let Some(existing) = guard.as_ref() {
                    (existing.clone(), false)
                } else {
                    let (tx, rx) = watch::channel(false);
                    *guard = Some(rx.clone());
                    let dom = Arc::clone(self);
                    let task = async move {
                        struct FlightGuard {
                            dom: Arc<Domain>,
                            tx: watch::Sender<bool>,
                        }
                        impl Drop for FlightGuard {
                            // glue: clears singleflight slot and wakes waiters on exit or panic
                            fn drop(&mut self) {
                                // Clear the slot before notifying waiters (even if `reload()`
                                // panics) so any follow-up flight observes an empty slot.
                                {
                                    let mut g = self.dom.external_reload_flight.lock();
                                    *g = None;
                                }
                                let _ = self.tx.send(true);
                            }
                        }
                        let _flight_guard = FlightGuard {
                            dom: Arc::clone(&dom),
                            tx,
                        };
                        let _ = dom.reload().await;
                    };
                    let handle = self
                        .ctrl_handle
                        .read()
                        .clone()
                        .unwrap_or_else(tokio::runtime::Handle::current);
                    handle.spawn(task);
                    (rx, true)
                }
            };
            let wait = async move {
                let _ = rx.wait_for(|done| *done).await;
            };
            if tokio::time::timeout_at(deadline, wait).await.is_err() {
                return self.synced_ts();
            }
            let after = self.synced_ts();
            if after >= external_ts || started_new || attempt == 1 {
                return after;
            }
        }
        self.synced_ts()
    }

    /// Returns this domain's shared [`UpgradeGuard`] (D06.5 Part 2d L1–L4 protection).
    // glue: D06.5 Part 2d UpgradeGuard accessor
    pub fn upgrade_guard(&self) -> &Arc<UpgradeGuard> {
        &self.upgrade_guard
    }

    /// Returns `true` when L2 or L4 node-level refusal is active on this domain.
    // glue: D06.5 Part 2d node refusal state check
    pub fn is_node_refused(&self) -> bool {
        self.upgrade_guard.is_refused()
    }

    /// Returns the active `1105 (HY000)` node-level refusal error, if any.
    // glue: D06.5 Part 2d node refusal error accessor
    fn node_refusal_error(&self) -> Option<Error> {
        self.upgrade_guard.refusal_error()
    }

    /// Returns the explicit `1105 (HY000)` Layer 3 incompatible table error for `db.table`, if any.
    // glue: D06.5 Part 2d L3 incompatible table lookup by name
    pub fn incompatible_table_error_by_name(&self, db: &str, table: &str) -> Option<Error> {
        self.info_schema()
            .and_then(|is| is.data().incompatible_error_by_name(db, table))
    }

    /// Marks that the schema syncer restarted so the next live reload runs a unified strict
    /// full reload (D06.5 Part 2d L2).
    // glue: D06.5 Part 2d Syncer::Restart strict full reload trigger
    pub fn mark_syncer_restarted(&self) {
        self.force_strict_full_reload.store(true, Ordering::Release);
    }

    /// Throttles periodic L1 metadata observations to at most once per `interval`.
    // glue: D06.5 Part 2d L1 schema-lease throttle helper
    fn should_run_throttled(slot: &Mutex<Option<Instant>>, interval: Duration) -> bool {
        if interval.is_zero() {
            return true;
        }
        let mut last = slot.lock();
        if last.is_none_or(|t| t.elapsed() >= interval) {
            *last = Some(Instant::now());
            true
        } else {
            false
        }
    }

    /// Returns `true` when active `InfoSyncer`/`SchemaSyncer` leases are currently revoked due to
    /// node refusal.
    // glue: D06.5 Part 2d refusal lease revocation state accessor
    pub fn is_sessions_revoked_by_refusal(&self) -> bool {
        self.sessions_revoked_by_refusal.load(Ordering::Acquire)
    }

    /// Returns `true` when active cluster sessions are intentionally revoked (either due to
    /// L2/L4 node refusal or stall self-deregistration).
    // glue: unified check for intentional session revocation across Domain loops
    pub fn sessions_intentionally_revoked(&self) -> bool {
        self.sessions_revoked_by_refusal.load(Ordering::Acquire)
            || self.stalled_deregistered.load(Ordering::Acquire)
    }

    /// Returns this domain's shared active `start_ts` tracker for `/tidb/server/minstartts`.
    // glue: MinStartTsTracker accessor on Domain
    pub fn min_start_ts_tracker(&self) -> &Arc<crate::min_start_ts::MinStartTsTracker> {
        &self.min_start_ts
    }

    /// Registers (or clears) a callback invoked after each successful live schema reload.
    // glue: schema reload notification callback for coexisting PoC adapter
    pub fn set_on_schema_reload(&self, cb: Option<OnSchemaReloadFn>) {
        *self.on_schema_reload.write() = cb;
    }

    /// Configures the max staleness bound before a stalled sync loop self-deregisters.
    // glue: max_staleness setter for Domain stall watchdog
    pub fn set_max_staleness(&self, max_staleness: Duration) {
        *self.max_staleness.write() = max_staleness.max(self.schema_lease);
    }

    /// Returns the configured max staleness bound.
    // glue: max_staleness getter
    pub fn max_staleness(&self) -> Duration {
        *self.max_staleness.read()
    }

    /// Configures the `/tidb/server/minstartts/<ddl_id>` reporting interval (default 30s).
    // glue: configurable minstartts reporting cadence for integration tests
    pub fn set_min_start_ts_interval(&self, interval: Duration) {
        *self.min_start_ts_interval.write() = interval.max(Duration::from_millis(10));
    }

    /// Configures the optional stall-file test hook (`--schema-sync-stall-file`).
    // glue: stall-file test hook setter
    pub fn set_stall_file(&self, path: Option<std::path::PathBuf>) {
        *self.stall_file.write() = path;
    }

    /// Enables or disables the in-memory stall test hook.
    // glue: in-memory stall test hook setter
    pub fn set_stalled(&self, stalled: bool) {
        self.stalled.store(stalled, Ordering::SeqCst);
        self.stall_notify.notify_one();
        self.notify_mdl_check();
    }

    /// Returns `true` when either the in-memory stall hook or the configured stall file is active.
    // glue: stall test hook predicate
    pub fn is_stalled(&self) -> bool {
        self.stalled.load(Ordering::SeqCst)
            || self.stall_file.read().as_ref().is_some_and(|p| p.exists())
    }

    /// Returns the current monotonic registration epoch (incremented on every registration or
    /// deregistration).
    // glue: registration epoch accessor for PoC statement fencing
    pub fn reg_epoch(&self) -> u64 {
        self.reg_epoch.load(Ordering::Acquire)
    }

    /// Returns `true` once at least one live schema reload has succeeded.
    // glue: ever_synced accessor for Go-compatible cached read serving
    pub fn ever_synced(&self) -> bool {
        self.ever_synced.load(Ordering::Acquire)
    }

    /// Returns `true` when this node is currently registered in etcd (neither refused,
    /// stall-deregistered, nor holding an expired info/schema session).
    // glue: live etcd registration status accessor
    pub fn is_registered(&self) -> bool {
        !self.is_node_refused()
            && !self.sessions_intentionally_revoked()
            && self.info_syncer().is_some_and(|i| !*i.done().borrow())
            && self.schema_syncer().is_some_and(|s| !*s.done().borrow())
    }

    /// Returns `true` when the most recent deregistration was caused by PD/etcd connectivity loss.
    // glue: PD-loss deregistration flag accessor
    pub fn is_deregistered_on_pd_loss(&self) -> bool {
        self.deregistered_on_pd_loss.load(Ordering::Acquire)
    }

    /// Returns `true` when reads that skip the schema-lease check in Go v8.5.8 (autocommit MaxTS
    /// point gets, new-stack reads) may safely use the cached `InfoSchema`.
    // glue: cached read serving predicate matching Go v8.5.8 read path
    pub fn can_serve_cached_read(&self) -> bool {
        !self.is_node_refused()
            && !self.sessions_intentionally_revoked()
            && self.ever_synced()
            && (self.is_registered() || self.is_deregistered_on_pd_loss())
    }

    /// Returns `true` when synced-mode admission is healthy now: registered, initial sync done,
    /// validator started, and schema lease not expired.
    // glue: synced-mode admission predicate on Domain
    pub fn is_admissible(&self) -> bool {
        self.is_registered()
            && self.ever_synced()
            && self.schema_validator.is_started()
            && !self.schema_validator.is_lease_expired()
    }

    /// Returns this node's registered `ddl_id` if an [`InfoSyncer`] is attached.
    // glue: ddl_id accessor via InfoSyncer
    pub fn ddl_id(&self) -> Option<String> {
        self.info_syncer()
            .map(|i| i.get_local_server_info().ddl_id.clone())
    }

    /// Computes and writes `/tidb/server/minstartts/<ddl_id>` once using the active registration
    /// lease (`Ok(None)` when not registered).
    // glue: immediate minstartts report helper for tests and diagnostics
    pub async fn report_min_start_ts_now(&self) -> Result<Option<u64>, Error> {
        if !self.is_registered() {
            return Ok(None);
        }
        let Some(info) = self.info_syncer() else {
            return Ok(None);
        };
        let gc_max_wait_secs =
            crate::min_start_ts::gc_max_wait_time_secs(Some(&self.sys_var_cache()));
        tidb_sessionctx::variable::tidb_vars::GCMaxWaitTime
            .store(gc_max_wait_secs, Ordering::SeqCst);
        info.report_min_start_ts(self.store.as_ref()).await;
        Ok(Some(info.get_min_start_ts()))
    }

    /// Waits up to `timeout` until [`Self::is_admissible`] holds and an `InfoSchema` is loaded.
    // glue: test helper waiting for synced admission on Domain
    pub async fn wait_admissible(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if self.is_admissible() && self.with_info_schema_uncounted(|_| ()).is_some() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    /// Returns the attached [`crate::server_id::ServerIdLease`] if cluster `server_id` tracking is
    /// enabled.
    #[cfg(feature = "etcd")]
    // glue: ServerIdLease accessor on Domain
    pub fn server_id_lease(&self) -> Option<Arc<crate::server_id::ServerIdLease>> {
        self.server_id_lease.read().clone()
    }

    #[cfg(feature = "etcd")]
    // glue: attaches ServerIdLease during Domain::start_cluster_on
    pub(crate) fn set_server_id_lease(&self, lease: Option<Arc<crate::server_id::ServerIdLease>>) {
        *self.server_id_lease.write() = lease;
    }

    #[cfg(feature = "etcd")]
    // glue: stores ServerIdLease keeper task handle for Domain::close join
    pub(crate) fn set_server_id_keeper_handle(&self, handle: JoinHandle<()>) {
        *self.server_id_keeper_handle.lock() = Some(handle);
    }

    // glue: revokes cluster etcd sessions when sync loop is stalled past max_staleness
    async fn revoke_sessions_for_stall(&self) {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        if self.stalled_deregistered.load(Ordering::Acquire) {
            return;
        }
        self.deregistered_on_pd_loss.store(false, Ordering::Release);
        self.stalled_deregistered.store(true, Ordering::Release);
        self.reg_epoch.fetch_add(1, Ordering::SeqCst);
        self.schema_validator.stop();
        *self.mdl_check_table_info.lock() = MdlCheckTableInfo::default();
        if let Some(info) = self.info_syncer() {
            info.revoke_lease_for_refusal().await;
        }
        if let Some(syncer) = self.schema_syncer() {
            syncer.revoke_session().await;
        }
        tidb_base::log_warn!(
            "deregistered from etcd",
            "why" => "not keeping up with the cluster",
            "pd_loss" => false,
        );
    }

    // glue: re-establishes cluster etcd sessions after stall clears
    async fn recover_sessions_after_stall(&self) {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        if self.is_stalled() || !self.stalled_deregistered.load(Ordering::Acquire) {
            return;
        }
        if self.is_node_refused() {
            self.stalled_deregistered.store(false, Ordering::Release);
            return;
        }
        if let Some(syncer) = self.schema_syncer()
            && *syncer.done().borrow()
        {
            if let Err(err) = syncer.restart().await {
                tidb_base::log_error!(
                    "reload schema in loop, schema syncer restart failed",
                    "error" => &err,
                );
                if self.is_node_refused() {
                    self.stalled_deregistered.store(false, Ordering::Release);
                    self.revoke_sessions_for_refusal_locked(true).await;
                }
                return;
            }
            if self.is_node_refused() {
                self.stalled_deregistered.store(false, Ordering::Release);
                self.revoke_sessions_for_refusal_locked(true).await;
                return;
            }
        }
        if let Some(info) = self.info_syncer() {
            if let Err(err) = info.restart_if_done().await {
                tidb_base::log_error!("server info syncer restart failed", "error" => &err);
                if self.is_node_refused() {
                    self.stalled_deregistered.store(false, Ordering::Release);
                    self.revoke_sessions_for_refusal_locked(true).await;
                }
                return;
            }
            info.report_min_start_ts(self.store.as_ref()).await;
        }
        if self.is_node_refused() {
            self.stalled_deregistered.store(false, Ordering::Release);
            self.revoke_sessions_for_refusal_locked(true).await;
            return;
        }
        self.mark_syncer_restarted();
        self.deregistered_on_pd_loss.store(false, Ordering::Release);
        self.stalled_deregistered.store(false, Ordering::Release);
        self.reg_epoch.fetch_add(1, Ordering::SeqCst);
        self.schema_validator.restart();
        self.sessions_recovered_notify.notify_waiters();
        tidb_base::log_info!("schema syncer restarted");
    }

    /// Stops schema validation and revokes BOTH `/tidb/server/info/<ddl_id>` and syncer etcd
    /// sessions once per refusal generation upon L2/L4 node-level refusal so cluster DDL owners
    /// never stall on this node while avoiding repeated etcd delete/revoke loops.
    // glue: D06.5 Part 2d dual-lease revocation on node refusal
    pub async fn revoke_sessions_for_refusal(&self) {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        self.revoke_sessions_for_refusal_locked(false).await;
    }

    // glue: locked inner revocation helper shared between revoke and recover re-check
    async fn revoke_sessions_for_refusal_locked(&self, force: bool) {
        if !self.is_node_refused() {
            return;
        }
        let cur_gen = self.upgrade_guard.refusal_generation();
        let prev_gen = self.last_revoked_gen.load(Ordering::Acquire);
        if !force
            && self.sessions_revoked_by_refusal.load(Ordering::Acquire)
            && prev_gen == cur_gen
            && cur_gen != 0
        {
            return;
        }
        self.last_revoked_gen.store(cur_gen, Ordering::Release);
        self.deregistered_on_pd_loss.store(false, Ordering::Release);
        self.reg_epoch.fetch_add(1, Ordering::SeqCst);
        self.schema_validator.stop();
        // Clear cached MDL check jobs on revoke so post-recovery wakeup can never replay
        // stale pre-refusal jobs to etcd (no lease) before `refresh_mdl_check_table_info` runs.
        *self.mdl_check_table_info.lock() = MdlCheckTableInfo::default();
        self.sessions_revoked_by_refusal
            .store(true, Ordering::Release);
        if let Some(info) = self.info_syncer() {
            info.revoke_lease_for_refusal().await;
        }
        if let Some(syncer) = self.schema_syncer() {
            syncer.revoke_session().await;
        }
    }

    /// Re-establishes syncer/info sessions and restarts the validator once all node-level
    /// refusals have cleared after recovery.
    // glue: D06.5 Part 2d post-refusal session recovery helper
    async fn recover_sessions_after_refusal(&self, new_ver: Option<i64>) {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        if self.is_node_refused() || !self.sessions_revoked_by_refusal.load(Ordering::Acquire) {
            return;
        }
        if let Some(syncer) = self.schema_syncer()
            && *syncer.done().borrow()
        {
            if let Err(err) = syncer.restart().await {
                tidb_base::log_error!(
                    "reload schema in loop, schema syncer restart failed",
                    "error" => &err,
                );
                if self.is_node_refused() {
                    self.revoke_sessions_for_refusal_locked(true).await;
                }
                return;
            }
            if self.is_node_refused() {
                self.revoke_sessions_for_refusal_locked(true).await;
                return;
            }
            if let Some(ver) = new_ver
                && ver > 0
            {
                let _ = syncer.update_self_version(0, ver).await;
            }
        }
        if self.is_node_refused() {
            self.revoke_sessions_for_refusal_locked(true).await;
            return;
        }
        if let Some(info) = self.info_syncer() {
            if let Err(err) = info.restart_if_done().await {
                tidb_base::log_error!("server info syncer restart failed", "error" => &err);
                if self.is_node_refused() {
                    self.revoke_sessions_for_refusal_locked(true).await;
                }
                return;
            }
            info.report_min_start_ts(self.store.as_ref()).await;
        }
        if self.is_node_refused() {
            // A new refusal fired while awaiting restart: revoke before dropping the lock so
            // the node is never left registered while refused.
            self.revoke_sessions_for_refusal_locked(true).await;
            return;
        }
        self.deregistered_on_pd_loss.store(false, Ordering::Release);
        self.reg_epoch.fetch_add(1, Ordering::SeqCst);
        self.sessions_revoked_by_refusal
            .store(false, Ordering::Release);
        self.schema_validator.restart();
        self.sessions_recovered_notify.notify_waiters();
        tidb_base::log_info!("schema syncer restarted");
    }

    /// Registers the callback invoked on `ActionFlashbackCluster` to kill non-flashback
    /// connections.
    // glue: wire SessionManager::kill_non_flashback_cluster_conn into Domain's validator
    pub fn set_flashback_killer(&self, killer: FlashbackKiller) {
        self.schema_validator.set_flashback_killer(killer);
    }

    /// Attaches the node-side [`SchemaSyncer`] used by [`Domain::reload_at`] and
    /// [`Domain::load_schema_in_loop`].
    // glue: optional SchemaSyncer wiring for single-owner etcd registration
    pub fn set_schema_syncer(&self, syncer: Arc<dyn SchemaSyncer>) {
        *self.schema_syncer.write() = Some(syncer);
    }

    /// Returns the attached [`SchemaSyncer`], if any.
    // glue: SchemaSyncer accessor
    pub fn schema_syncer(&self) -> Option<Arc<dyn SchemaSyncer>> {
        self.schema_syncer.read().as_ref().map(Arc::clone)
    }

    /// Installs or clears the optional MDL-OFF self-version gate consulted before reporting a
    /// new schema version to etcd.
    // glue: MDL-OFF two-version bound gate for coexisting PoC Registry
    pub fn set_self_version_gate(&self, gate: Option<SelfVersionGate>) {
        *self.self_version_gate.write() = gate;
    }

    /// Installs or clears the optional dual-stack MDL filter callback consulted by
    /// [`Domain::mdl_check_loop`] to withhold MDL ACKs while coexisting PoC consumers lag or
    /// hold active statements/transactions (`#549` #1).
    // glue: dual-stack MDL filter for coexisting PoC consumers
    pub fn set_dual_stack_mdl_filter(&self, filter: Option<DualStackMdlFilter>) {
        *self.dual_stack_mdl_filter.write() = filter;
    }

    /// Sends a non-blocking wakeup signal to [`Domain::mdl_check_loop`] (Go `mdlCheckCh`).
    // glue: non-blocking wakeup on Go mdlCheckCh
    pub fn notify_mdl_check(&self) {
        let _ = self.mdl_check_tx.try_send(());
    }

    /// Returns this domain's read-only [`MinJobIDRefresher`].
    // glue: read-only MinJobIDRefresher accessor
    pub fn min_job_id_refresher(&self) -> &Arc<MinJobIDRefresher> {
        &self.min_job_id_refresher
    }

    /// Configures the periodic check interval used by [`Domain::mdl_check_loop`] (defaults to
    /// [`DEFAULT_MDL_CHECK_LOOK_DURATION`], `50ms`).
    // glue: configurable mdl_check_loop tick interval for testing
    pub fn set_mdl_check_duration(&self, duration: Duration) {
        *self.mdl_check_duration.write() = duration.max(Duration::from_millis(1));
    }

    /// Returns a snapshot of the cached `mdl_check_table_info`.
    // glue: snapshot accessor for Domain::mdl_check_table_info
    pub fn mdl_check_table_info(&self) -> MdlCheckTableInfo {
        self.mdl_check_table_info.lock().clone()
    }

    /// Initializes `EnableMDL` from the snapshot meta `MetadataLock` key at `version` without
    /// writing meta when absent (read-only node invariant).
    // go: pkg/session/session.go InitMDLVariable L2 (read-only node reads snapshot MetadataLock without calling SetMetadataLock)
    async fn init_mdl_variable_at(&self, version: u64) -> Result<(), Error> {
        let policy = self.meta_read_policy();
        let mut exit_rx = self.exit_tx.subscribe();
        let (mut enable, is_null) = policy
            .retry_budgeted(
                self.schema_lease,
                Some(&mut exit_rx),
                MetaReadPolicy::is_retryable_meta_error,
                || async {
                    let m = self.meta_reader_at(version, MetaReadTier::Probe, false);
                    let (enable, is_null, err) = m.get_metadata_lock().await;
                    err?;
                    Ok((enable, is_null))
                },
            )
            .await?;
        if is_null {
            enable = tidb_sessionctx::variable::tidb_defs::DefTiDBEnableMDL;
            tidb_base::log_warn!("metadata lock is null");
        }
        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(enable, Ordering::SeqCst);
        Ok(())
    }

    /// Refreshes `EnableMDL` from TiKV meta at `version` when `mEnableMDL` is explicitly present,
    /// keeping `Domain::reload_at` race-free across online `tidb_enable_metadata_lock` toggles
    /// even ahead of `/tidb/sysvars` delivery or without `SysVarSync`.
    // glue: refresh EnableMDL from snapshot meta when explicitly set
    async fn refresh_mdl_variable_if_set(&self, version: u64) {
        let m = self.meta_reader_at(version, MetaReadTier::Probe, false);
        let (enable, is_null, err) = m.get_metadata_lock().await;
        if err.is_ok() && !is_null {
            tidb_sessionctx::variable::tidb_vars::EnableMDL.store(enable, Ordering::SeqCst);
        }
    }

    /// Reports `version` to etcd via the attached [`SchemaSyncer`] once this domain has loaded
    /// at least `version` and the optional [`SelfVersionGate`] allows it. Returns `Ok(true)` if
    /// the syncer updated etcd, or `Ok(false)` if still gated / not yet loaded.
    // glue: deferred MDL-OFF self-version report through single-owner SchemaSyncer
    pub async fn report_self_version_if_ready(&self, version: i64) -> Result<bool, Error> {
        if !self
            .info_schema()
            .is_some_and(|is| is.schema_meta_version() >= version)
        {
            return Ok(false);
        }
        if self
            .self_version_gate
            .read()
            .as_ref()
            .is_some_and(|gate| !gate(version))
        {
            return Ok(false);
        }
        let Some(syncer) = self.schema_syncer() else {
            return Ok(false);
        };
        syncer.update_self_version(0, version).await?;
        Ok(true)
    }

    /// Configures the control-plane metadata read policy (tiered timeouts and retry backoff).
    // glue: configurable meta read policy for testing and tuning
    pub fn set_meta_read_policy(&self, policy: MetaReadPolicy) {
        *self.meta_read_policy.write() = policy;
    }

    /// Returns a snapshot of the active [`MetaReadPolicy`].
    // glue: accessor for Domain.meta_read_policy
    pub fn meta_read_policy(&self) -> MetaReadPolicy {
        self.meta_read_policy.read().clone()
    }

    // glue: build a meta::Mutator tagged with PriorityHigh, InternalTxnMeta, and tiered timeout
    fn meta_reader_at(&self, start_ts: u64, tier: MetaReadTier, strict: bool) -> Mutator {
        let snapshot: Arc<dyn Snapshot> = self.store.get_snapshot(new_version(start_ts));
        self.meta_read_policy().apply_snapshot_options(
            snapshot.as_ref(),
            tier,
            tidb_kv::option::InternalTxnMeta,
        );
        meta::new_reader(snapshot).with_strict_meta_decode(strict)
    }

    // glue: helper for Domain::get_snapshot_meta and snapshot schema loads (single-attempt 3s timeout, default data-plane priority, domain.go:301)
    fn snapshot_meta_reader_at(&self, start_ts: u64, strict: bool) -> Mutator {
        let snapshot: Arc<dyn Snapshot> = self.store.get_snapshot(new_version(start_ts));
        snapshot.set_option(tidb_kv::option::TiKVClientReadTimeout, Box::new(3_000u64));
        meta::new_reader(snapshot).with_strict_meta_decode(strict)
    }

    /// GetSchemaLease returns the schema lease.
    // go: Domain.GetSchemaLease L1
    pub fn get_schema_lease(&self) -> Duration {
        self.schema_lease
    }

    /// Background reload tick interval used by [`Self::load_schema_in_loop`]: `15s` for the
    /// default `45s` lease (owner decision 2026-12-02), capped at `schema_lease / 2` so shorter
    /// leases still reload at least twice per lease.
    // glue: schema reload cadence (15s for 45s lease, capped at lease/2 for short leases)
    pub fn schema_reload_interval(&self) -> Duration {
        schema_reload_interval(self.schema_lease)
    }

    /// IsLeaseExpired returns whether the schema lease has expired.
    // go: Domain.IsLeaseExpired L1
    pub fn is_lease_expired(&self) -> bool {
        self.schema_validator.is_lease_expired()
    }

    /// InfoSchema gets the latest information schema from domain.
    // go: Domain.InfoSchema L1
    pub fn info_schema(&self) -> Option<Arc<InfoSchemaV2>> {
        self.info_cache.get_latest()
    }

    /// Reads the latest information schema from `InfoCache` without incrementing
    /// `tidb_domain_infocache_counters` (for `tidb-rs`-only internal plumbing).
    // glue: uncounted Domain.InfoSchema accessor for tidb-rs internal plumbing
    pub fn info_schema_uncounted(&self) -> Option<Arc<InfoSchemaV2>> {
        self.info_cache.get_latest_uncounted()
    }

    /// [`Self::info_schema_uncounted`] read in place, without writing the reference count that
    /// all sessions share.
    // glue: borrowed Domain.InfoSchema accessor for tidb-rs internal plumbing
    pub fn with_info_schema_uncounted<R>(
        &self,
        f: impl FnOnce(&Arc<InfoSchemaV2>) -> R,
    ) -> Option<R> {
        self.info_cache.with_latest_uncounted(f)
    }

    /// The counters of [`Self::info_schema`] only (`InfoCache.count_get_latest`).
    // glue: Domain.InfoSchema metric parity for a session that reads its own copy
    pub fn count_info_schema_read(&self) {
        self.info_cache.count_get_latest();
    }

    /// Store gets KV store from domain.
    // go: Domain.Store L1
    pub fn store(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.store)
    }

    /// GetSnapshotMeta gets a new snapshot meta at startTS.
    // go: Domain.GetSnapshotMeta L1
    pub fn get_snapshot_meta(&self, start_ts: u64) -> Mutator {
        self.snapshot_meta_reader_at(start_ts, false)
    }

    /// GetSnapshotInfoSchema gets a snapshot information schema.
    // go: Domain.GetSnapshotInfoSchema L1
    pub async fn get_snapshot_info_schema(
        &self,
        snapshot_ts: u64,
    ) -> Result<Arc<InfoSchemaV2>, Error> {
        // if the snapshotTS is new enough, we can get infoschema directly through snapshotTS.
        if let Some(is) = self.info_cache.get_by_snapshot_ts(snapshot_ts) {
            return Ok(is);
        }
        let res = self.load_info_schema(snapshot_ts, true).await;
        tidb_infoschema::metrics_vars::metrics_vars()
            .load_schema_counter_snapshot
            .inc();
        res.map(|(is, _, _, _)| is)
    }

    /// loadInfoSchema loads infoschema at startTS.
    /// It returns:
    /// 1. the needed infoschema
    /// 2. cache hit indicator
    /// 3. currentSchemaVersion(before loading)
    /// 4. the changed table IDs if it is not full load
    /// 5. an error if any
    // go: Domain.loadInfoSchema L2 (only v2: no v1/v2 switch; schemaFilter / repair mode are off, module doc)
    pub async fn load_info_schema(
        &self,
        start_ts: u64,
        is_snapshot: bool,
    ) -> Result<LoadResult, Error> {
        struct LoadSchemaTotalDurationGuard(Instant);
        impl Drop for LoadSchemaTotalDurationGuard {
            fn drop(&mut self) {
                tidb_infoschema::metrics_vars::metrics_vars()
                    .load_schema_duration_total
                    .observe(self.0.elapsed().as_secs_f64());
            }
        }
        let _total_duration_guard = LoadSchemaTotalDurationGuard(Instant::now());

        let policy = self.meta_read_policy();
        if !is_snapshot
            && Self::should_run_throttled(&self.last_l1_bootstrap_check, self.schema_lease)
        {
            let mut exit_rx = self.exit_tx.subscribe();
            if let Ok(ver) = policy
                .retry_budgeted(
                    self.schema_lease,
                    Some(&mut exit_rx),
                    MetaReadPolicy::is_retryable_meta_error,
                    || async {
                        let m = self.meta_reader_at(start_ts, MetaReadTier::Probe, true);
                        let (ver, err) = m.get_bootstrap_version().await;
                        err.map(|()| ver)
                    },
                )
                .await
            {
                self.upgrade_guard
                    .observe_meta_bootstrap_version_if_set(ver);
            }
            if let Some(ver) = self.tidb_table().read().get("tidb_server_version").cloned() {
                self.upgrade_guard
                    .observe_bootstrap_version_for(BootstrapSource::DomainTidbTable, &ver);
            }
        }
        let restart_forced =
            !is_snapshot && self.force_strict_full_reload.swap(false, Ordering::AcqRel);
        let res = self
            .load_info_schema_inner(&policy, start_ts, is_snapshot, restart_forced)
            .await;
        if let Err(ref err) = res
            && restart_forced
            && !is_incompatible_metadata(err)
        {
            // Transient reload failure after Syncer::Restart must keep strict full reload armed
            // for the subsequent retry instead of falling back to InfoCache hits (even when an
            // unrelated SysVar/Privilege refusal is currently active).
            self.force_strict_full_reload.store(true, Ordering::Release);
        }
        res
    }

    async fn wait_meta_retry(
        &self,
        policy: &MetaReadPolicy,
        retry_idx: &mut usize,
        started: Instant,
        exit_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        let Some(delay) = policy.sleep_delay(*retry_idx, started, self.schema_lease) else {
            return false;
        };
        *retry_idx += 1;
        if *exit_rx.borrow() {
            return false;
        }
        tokio::select! {
            biased;
            _ = wait_watch_true(exit_rx) => false,
            _ = tokio::time::sleep(delay) => true,
        }
    }

    // go-part: Domain.loadInfoSchema
    async fn load_info_schema_inner(
        &self,
        policy: &MetaReadPolicy,
        start_ts: u64,
        is_snapshot: bool,
        restart_forced: bool,
    ) -> Result<LoadResult, Error> {
        let retry_started = Instant::now();
        let mut retry_idx = 0usize;
        let mut exit_rx = self.exit_tx.subscribe();

        let (needed_schema_version, probe_m) = loop {
            let probe_m = if is_snapshot {
                self.snapshot_meta_reader_at(start_ts, true)
            } else {
                self.meta_reader_at(start_ts, MetaReadTier::Probe, true)
            };
            match probe_m.get_schema_version_with_non_empty_diff().await {
                Ok(v) => break (v, probe_m),
                Err(err) => {
                    if !is_snapshot
                        && MetaReadPolicy::is_retryable_meta_error(&err)
                        && self
                            .wait_meta_retry(policy, &mut retry_idx, retry_started, &mut exit_rx)
                            .await
                    {
                        continue;
                    }
                    return Err(err);
                }
            }
        };
        // fetch the commit timestamp of the schema diff
        let schema_ts = match self
            .get_timestamp_for_schema_version_with_non_empty_diff(
                &probe_m,
                needed_schema_version,
                start_ts,
            )
            .await
        {
            Ok(ts) => ts,
            Err(e) => {
                tidb_base::log_warn!(
                    "failed to get schema version",
                    "error" => &e,
                    "version" => needed_schema_version,
                );
                0
            }
        };

        // `variable.SchemaCacheSize.Load() > 0`: only v2 exists, 0 is an unbounded v2 cache
        // (D06.3 spec §5.4).
        let enable_v2 = true;
        let mut current_schema_version = 0;
        let old_info_schema = self.info_cache.get_latest();
        if let Some(old) = &old_info_schema {
            current_schema_version = old.schema_meta_version();
        }
        let (_use_v2, is_v1_v2_switch) =
            should_use_v2(enable_v2, old_info_schema.as_deref(), is_snapshot);
        // Only force strict full reload (skipping InfoCache & diff fast paths) when a schema-
        // level refusal (`Diff` / `Schema` / `Mdl`) is active; pure `SysVar`/`Privilege` refusals
        // leave user/DDL schema loading healthy.
        let schema_refused = !is_snapshot
            && (self.upgrade_guard.needs_schema_recovery_probe()
                || self.upgrade_guard.has_mdl_refusal());
        if !restart_forced
            && !schema_refused
            && current_schema_version != 0
            && let Some(is) = self.info_cache.get_by_version(needed_schema_version)
        {
            // Copy the infoschema V2 instance and update its ts.
            // For example, the DDL run 30 minutes ago, GC happened 10 minutes ago. If we use
            // that infoschema it would get error "GC life time is shorter than transaction
            // duration" when visiting TiKV.
            // So we keep updating the ts of the infoschema v2.
            let is = Arc::new(is.clone_and_update_ts(start_ts));

            // try to insert here as well to correct the schemaTs if previous is wrong
            // the insert method check if schemaTs is zero
            self.info_cache.insert(Arc::clone(&is), schema_ts);

            if !is_v1_v2_switch {
                return Ok((is, true, 0, None));
            }
        }

        // tryLoadSchemaDiffs is only used to diff upgrading the current latest infoschema, if:
        // 1. Not first time bootstrap loading, which needs a full load.
        // 2. It is newer than the current one, so it will be "the current one" after this function call.
        // 3. There are less 100 diffs.
        // 4. No regenerated schema diff.
        let mut unknown_diff_trigger: Option<(i64, i64)> = None;
        let start_time = Instant::now();
        if !is_v1_v2_switch
            && !restart_forced
            && !schema_refused
            && current_schema_version != 0
            && needed_schema_version > current_schema_version
            && needed_schema_version - current_schema_version
                < LOAD_SCHEMA_DIFF_VERSION_GAP_THRESHOLD
        {
            let mut diff_reader = probe_m;
            loop {
                match self
                    .try_load_schema_diffs(
                        &diff_reader,
                        current_schema_version,
                        needed_schema_version,
                        start_ts,
                    )
                    .await
                {
                    Ok((is, related_changes, diff_types)) => {
                        tidb_infoschema::metrics_vars::metrics_vars()
                            .load_schema_duration_load_diff
                            .observe(start_time.elapsed().as_secs_f64());
                        let is = Arc::new(is);
                        self.info_cache.insert(Arc::clone(&is), schema_ts);
                        let diff_type_strs: Vec<&str> =
                            diff_types.iter().map(String::as_str).collect();
                        tidb_base::log_info!(
                            "diff load InfoSchema success",
                            "isV2" => true,
                            "currentSchemaVersion" => current_schema_version,
                            "neededSchemaVersion" => needed_schema_version,
                            "elapsed time" => start_time.elapsed(),
                            "gotSchemaVersion" => is.schema_meta_version(),
                            "phyTblIDs" => related_changes.phy_tbl_ids.as_slice(),
                            "actionTypes" => related_changes.action_types.as_slice(),
                            "diffTypes" => diff_type_strs.as_slice(),
                        );
                        return Ok((is, false, current_schema_version, Some(related_changes)));
                    }
                    Err(DiffLoadFailure::UnknownDiff {
                        action_type,
                        schema_version,
                    }) => {
                        // D06.5 Part 2d L2: NEVER silently fall back to lenient reload on an unknown
                        // diff type. Run unified Strict Full Reload (L3 + L4) to determine whether the
                        // incompatible object is already gone (self-heal) or node refusal is required.
                        unknown_diff_trigger = Some((action_type, schema_version));
                        break;
                    }
                    Err(DiffLoadFailure::Other(e)) => {
                        if !is_snapshot
                            && MetaReadPolicy::is_retryable_meta_error(&e)
                            && !is_non_retryable_diff_error(&e)
                            && self
                                .wait_meta_retry(
                                    policy,
                                    &mut retry_idx,
                                    retry_started,
                                    &mut exit_rx,
                                )
                                .await
                        {
                            diff_reader = self.meta_reader_at(start_ts, MetaReadTier::Probe, true);
                            continue;
                        }
                        // Non-unknown diff load failure: fall through to strict full reload.
                        tidb_base::log_error!("failed to load schema diff", "error" => &e);
                        break;
                    }
                }
            }
        }

        // log-skip: pkg/domain/domain.go:375 failpoint mock-load-schema-long-time not ported
        // Unified Strict Full Reload (live loads collect L3/L4 results; snapshots stay isolated
        // with Go's single-attempt 3s GetSnapshotMeta behavior, domain.go:301).
        if is_snapshot {
            let full_m = self.snapshot_meta_reader_at(start_ts, true);
            let snap_report = StrictScanReport::default();
            let snap_force_full = unknown_diff_trigger.is_some()
                || self.upgrade_guard.has_diff_refusal()
                || self.upgrade_guard.needs_schema_recovery_probe();
            let schemas = self
                .fetch_all_schemas_with_tables(&full_m, &snap_report, snap_force_full)
                .await?;
            if let Some(fail) = snap_report.systable_error.lock().take() {
                return Err(incompatible_systable_err(
                    "mysql",
                    &fail.table,
                    (fail.table_version > MAX_SUPPORTED_TABLE_INFO_VERSION)
                        .then_some(fail.table_version),
                    &fail.detail,
                ));
            }
            let l3_entries = std::mem::take(&mut *snap_report.incompatible.lock());
            let policies = self.fetch_policies(&full_m).await?;
            let resource_groups = self.fetch_resource_groups(&full_m).await?;
            tidb_infoschema::metrics_vars::metrics_vars()
                .load_schema_duration_load_all
                .observe(start_time.elapsed().as_secs_f64());
            // Throwaway snapshot `Data` never enables live `kind="table"` gauge updates.
            let data = new_data();
            let mut builder = new_builder(
                Some(Arc::clone(&self.requirement)),
                self.table_cache_factory(),
                Arc::clone(&data),
            );
            builder.set_refuse_unknown_actions(true);
            builder
                .init_with_db_infos(schemas, policies, resource_groups, needed_schema_version)
                .await?;
            data.replace_incompatible_tables(l3_entries);
            let is = Arc::new(builder.build(start_ts).await);
            self.info_cache.insert(Arc::clone(&is), schema_ts);
            return Ok((is, false, current_schema_version, None));
        }

        loop {
            let full_m = self.meta_reader_at(start_ts, MetaReadTier::FullLoad, true);

            match self
                .load_info_schema_strict(
                    &full_m,
                    needed_schema_version,
                    current_schema_version,
                    start_ts,
                    schema_ts,
                    start_time,
                    unknown_diff_trigger,
                )
                .await
            {
                Ok(ok) => return Ok(ok),
                Err(e) => {
                    if unknown_diff_trigger.is_none()
                        && !self.is_node_refused()
                        && MetaReadPolicy::is_retryable_meta_error(&e)
                        && self
                            .wait_meta_retry(policy, &mut retry_idx, retry_started, &mut exit_rx)
                            .await
                    {
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Unified Strict Full Reload shared across L2 unknown DDL diff, cold start `Init`,
    /// `Syncer::Restart`, `gap >= 10000`, and refusal recovery probes (D06.5 Part 2d).
    // go-part: Domain.loadInfoSchema
    #[allow(clippy::too_many_arguments)]
    async fn load_info_schema_strict(
        &self,
        m: &Mutator,
        needed_schema_version: i64,
        current_schema_version: i64,
        start_ts: u64,
        schema_ts: u64,
        start_time: Instant,
        unknown_diff_trigger: Option<(i64, i64)>,
    ) -> Result<LoadResult, Error> {
        let report = StrictScanReport::default();
        // L2 recovery guardrail (D06.3 part2-560-spec.md §7.2 #3): keep full AST strict decode
        // whenever recovering from unknown schema diffs or active diff/schema refusal.
        let force_full_strict = unknown_diff_trigger.is_some()
            || self.upgrade_guard.has_diff_refusal()
            || self.upgrade_guard.needs_schema_recovery_probe();
        let schemas = match self
            .fetch_all_schemas_with_tables(m, &report, force_full_strict)
            .await
        {
            Ok(s) => s,
            Err(err) => {
                if let Some((diff_type, diff_ver)) = unknown_diff_trigger {
                    return Err(self.upgrade_guard.trigger_diff_refusal(diff_type, diff_ver));
                }
                let msg = bare_msg(&err);
                let matched_tbl = extract_core_systable_from_error(&msg);
                if incompatible_metadata_kind(&err) == Some(IncompatibleMetadataKind::SysTable)
                    || ((is_incompatible_metadata(&err) || is_strict_json_metadata_error(&err))
                        && matched_tbl.is_some())
                {
                    return Err(self.upgrade_guard.trigger_systable_refusal_error(
                        SystableSource::Schema,
                        matched_tbl,
                        0,
                        0,
                        &err,
                    ));
                }
                return Err(err);
            }
        };

        let systable_fail = report.systable_error.lock().take();
        let l3_entries = std::mem::take(&mut *report.incompatible.lock());

        if let Some((diff_type, diff_ver)) = unknown_diff_trigger {
            if systable_fail.is_some() || !l3_entries.is_empty() {
                return Err(self.upgrade_guard.trigger_diff_refusal(diff_type, diff_ver));
            }
            tidb_base::log_warn!(
                "skipping historical unknown schema diff after strict full reload",
                "diffType" => diff_type,
                "schemaVersion" => diff_ver,
            );
        }

        if let Some(fail) = systable_fail {
            return Err(self.upgrade_guard.trigger_systable_refusal(
                SystableSource::Schema,
                "mysql",
                &fail.table,
                fail.table_id,
                fail.table_version,
                &fail.detail,
            ));
        }

        if !l3_entries.is_empty() && self.upgrade_guard.has_diff_refusal() {
            let err = self
                .upgrade_guard
                .refusal_error()
                .unwrap_or_else(|| tidb_base::incompatible_metadata::unknown_schema_diff_err(0));
            return Err(err);
        }

        let policies = match self.fetch_policies(m).await {
            Ok(p) => p,
            Err(err) => {
                if let Some((diff_type, diff_ver)) = unknown_diff_trigger {
                    return Err(self.upgrade_guard.trigger_diff_refusal(diff_type, diff_ver));
                }
                return Err(err);
            }
        };
        let resource_groups = match self.fetch_resource_groups(m).await {
            Ok(r) => r,
            Err(err) => {
                if let Some((diff_type, diff_ver)) = unknown_diff_trigger {
                    return Err(self.upgrade_guard.trigger_diff_refusal(diff_type, diff_ver));
                }
                return Err(err);
            }
        };
        tidb_infoschema::metrics_vars::metrics_vars()
            .load_schema_duration_load_all
            .observe(start_time.elapsed().as_secs_f64());

        let data = Arc::clone(&self.info_cache.data);
        let mut builder = new_builder(
            Some(Arc::clone(&self.requirement)),
            self.table_cache_factory(),
            Arc::clone(&data),
        );
        builder.set_refuse_unknown_actions(true);
        if let Err(err) = builder
            .init_with_db_infos(schemas, policies, resource_groups, needed_schema_version)
            .await
        {
            if let Some((diff_type, diff_ver)) = unknown_diff_trigger {
                return Err(self.upgrade_guard.trigger_diff_refusal(diff_type, diff_ver));
            }
            if incompatible_metadata_kind(&err) == Some(IncompatibleMetadataKind::SysTable) {
                return Err(self.upgrade_guard.trigger_systable_refusal_error(
                    SystableSource::Schema,
                    None,
                    0,
                    0,
                    &err,
                ));
            }
            return Err(err);
        }

        let is = Arc::new(builder.build(start_ts).await);
        data.replace_incompatible_tables(l3_entries);
        self.upgrade_guard.clear_diff_refusal();
        self.upgrade_guard
            .clear_systable_refusal(SystableSource::Schema);
        // When `mysql.tidb_mdl_info` validated cleanly inside strict full reload, also clear any
        // prior `Mdl` systable refusal so recovery succeeds even while PoC/MDL loops paused.
        if report.validated_mdl.load(Ordering::Acquire) {
            self.upgrade_guard
                .clear_systable_refusal(SystableSource::Mdl);
        }

        tidb_base::log_info!(
            "full load InfoSchema success",
            "isV2" => true,
            "currentSchemaVersion" => current_schema_version,
            "neededSchemaVersion" => needed_schema_version,
            "elapsed time" => start_time.elapsed(),
        );

        // log-skip: pkg/domain/domain.go:424 only InfoSchema v2 exists in tidb-rs (no v1/v2 switch)
        // isV1V2Switch is never true (module doc): Go's Upsert branch is not reached.
        self.info_cache.insert(Arc::clone(&is), schema_ts);
        Ok((is, false, current_schema_version, None))
    }

    /// Returns the timestamp of a schema version, which is the commit timestamp of the
    /// schema diff.
    // go: Domain.getTimestampForSchemaVersionWithNonEmptyDiff L2 (N0 MvccStorage trait instead of Go store.(helper.Storage))
    async fn get_timestamp_for_schema_version_with_non_empty_diff(
        &self,
        m: &Mutator,
        version: i64,
        start_ts: u64,
    ) -> Result<u64, Error> {
        if let Some(mvcc) = self.store.mvcc_storage() {
            let encoded_key = m.encode_schema_diff_key(version);
            let mvcc_info = mvcc
                .get_mvcc_by_encoded_key_with_ts(&encoded_key, start_ts)
                .await?;
            if mvcc_info.writes.is_empty() {
                return Err(tidb_base::errors::new(
                    "There is no Write MVCC info for the schema version",
                ));
            }
            return Ok(mvcc_info.writes[0].commit_ts);
        }
        Err(tidb_base::errors::new("cannot get store from domain"))
    }

    // go: Domain.fetchPolicies L1
    async fn fetch_policies(&self, m: &Mutator) -> Result<Vec<PolicyInfo>, Error> {
        m.list_policies().await
    }

    // go: Domain.fetchResourceGroups L1
    async fn fetch_resource_groups(&self, m: &Mutator) -> Result<Vec<ResourceGroupInfo>, Error> {
        m.list_resource_groups().await
    }

    /// Go runs the groups on an errgroup limited to `min(groups, 128)` goroutines; here they
    /// are futures polled together (the meta reads are the I/O).
    // go: Domain.fetchAllSchemasWithTables L2 (schemaFilter is off; the groups are joined futures)
    async fn fetch_all_schemas_with_tables(
        &self,
        m: &Mutator,
        report: &StrictScanReport,
        force_full_strict: bool,
    ) -> Result<Vec<DBInfo>, Error> {
        let all_schemas = m.list_databases().await?;
        if all_schemas.is_empty() {
            return Ok(Vec::new());
        }

        let splitted_schemas = self.split_for_concurrent_fetch(all_schemas);
        let fetched =
            futures::future::try_join_all(splitted_schemas.into_iter().map(|schemas| {
                self.fetch_schemas_with_tables(schemas, m, report, force_full_strict)
            }))
            .await?;
        Ok(fetched.into_iter().flatten().collect())
    }

    // go: Domain.splitForConcurrentFetch L1
    fn split_for_concurrent_fetch(&self, schemas: Vec<DBInfo>) -> Vec<Vec<DBInfo>> {
        let mut group_cnt = FETCH_SCHEMA_CONCURRENCY;
        let schema_cnt = schemas.len();
        if SchemaCacheSize.load(Ordering::SeqCst) > 0 && schema_cnt > 1000 {
            // TODO: Temporary solution to speed up when too many databases, will refactor it later.
            group_cnt = 8;
        }

        let mut splitted = Vec::with_capacity(group_cnt);
        let mut rest = schemas.into_iter();
        for group_size in divide2_batches(schema_cnt, group_cnt) {
            splitted.push(rest.by_ref().take(group_size).collect());
        }
        splitted
    }

    /// Go fills the `DBInfo`s in place; here the group is returned filled. Go reads
    /// `variable.SchemaCacheSize` to choose between the v2 (names and must-load tables) and
    /// the v1 (all tables) fetch: v2 is always used (D06.3 spec §5.4), except for the
    /// memory databases as in Go.
    // go: Domain.fetchSchemasWithTables L2 (always the v2 fetch; repair mode is off)
    async fn fetch_schemas_with_tables(
        &self,
        mut schemas: Vec<DBInfo>,
        m: &Mutator,
        report: &StrictScanReport,
        force_full_strict: bool,
    ) -> Result<Vec<DBInfo>, Error> {
        let treat_old_utf8 =
            tidb_base::config::get_global_config().treat_old_version_utf8_as_utf8mb4;
        for di in &mut schemas {
            let is_special = is_special_db(&di.name.l);
            let is_mysql = di.name.l == "mysql";
            let scan = if force_full_strict || is_special || is_mysql {
                m.scan_db_tables_strict(di.id, &di.name.o, is_special || is_mysql)
                    .await?
            } else {
                m.scan_db_tables_fast_with_strict_keys(di.id, &di.name.o)
                    .await?
            };
            for inc in scan.incompatible {
                if is_mysql
                    && (is_core_systable("mysql", &inc.table_name.l)
                        || inc.table_name.l.starts_with("(table id "))
                {
                    report.record_systable_failure(
                        inc.table_name.o.clone(),
                        inc.table_id,
                        inc.table_info.version,
                        bare_detail(&inc.error),
                    );
                } else {
                    report.incompatible.lock().push(IncompatibleTableEntry {
                        table_id: inc.table_id,
                        db_name: di.name.o.clone(),
                        table_name: inc.table_name.o,
                        version: inc.table_info.version,
                        error: bare_detail(&inc.error),
                    });
                }
            }
            if is_mysql {
                let mut saw_mdl = false;
                let mut mdl_ok = true;
                for t in &scan.extra_checked_tables {
                    if t.name.l == "tidb_mdl_info" {
                        saw_mdl = true;
                    }
                    if let Err(err) = validate_core_systable_schema(t) {
                        if t.name.l == "tidb_mdl_info" {
                            mdl_ok = false;
                        }
                        report.record_systable_failure(
                            t.name.o.clone(),
                            t.id,
                            t.version,
                            bare_detail(&err),
                        );
                    }
                }
                if saw_mdl && mdl_ok {
                    report.validated_mdl.store(true, Ordering::Release);
                }
            }
            let mut tables = if is_special {
                scan.extra_checked_tables
            } else {
                di.table_name2_id = Some(
                    scan.name2_id
                        .into_iter()
                        .map(|(k, v)| (String::from_utf8_lossy(&k).into_owned(), v))
                        .collect(),
                );
                scan.must_load_tables
            };
            // If TreatOldVersionUTF8AsUTF8MB4 was enable, need to convert the old version schema UTF8 charset to UTF8MB4.
            if treat_old_utf8 {
                for tb_info in &mut tables {
                    convert_old_version_utf8_to_utf8mb4_if_need(tb_info);
                }
            }
            let mut di_tables = Vec::with_capacity(tables.len());
            for mut tbl in tables {
                convert_charset_collate_to_lower_case_if_need(&mut tbl);
                di_tables.push(Arc::new(tbl));
            }
            di.deprecated.tables = Some(di_tables);
        }
        Ok(schemas)
    }

    /// tryLoadSchemaDiffs tries to only load latest schema changes.
    /// Return true if the schema is loaded successfully.
    /// Return false if the schema can not be loaded by schema diff, then we need to do full load.
    /// The second returned value is the delta updated table and partition IDs.
    // go: Domain.tryLoadSchemaDiffs L2 (schemaFilter is off)
    async fn try_load_schema_diffs(
        &self,
        m: &Mutator,
        mut used_version: i64,
        new_version: i64,
        start_ts: u64,
    ) -> Result<(InfoSchemaV2, RelatedSchemaChange, Vec<String>), DiffLoadFailure> {
        let mut diffs: Vec<SchemaDiff> = Vec::new();
        while used_version < new_version {
            used_version += 1;
            let (diff, err) = m.get_schema_diff(used_version).await;
            err.map_err(DiffLoadFailure::Other)?;
            let Some(diff) = diff else {
                // Empty diff means the txn of generating schema version is committed, but the txn of `runDDLJob` is not or fail.
                // It is safe to skip the empty diff because the infoschema is new enough and consistent.
                tidb_base::log_info!(
                    "diff load InfoSchema get empty schema diff",
                    "version" => used_version,
                );
                self.info_cache.insert_empty_schema_version(used_version);
                continue;
            };
            diffs.push(diff);
        }

        let mut builder = new_builder(
            Some(Arc::clone(&self.requirement)),
            self.table_cache_factory(),
            Arc::clone(&self.info_cache.data),
        );
        let latest = self.info_cache.get_latest().ok_or_else(|| {
            DiffLoadFailure::Other(tidb_base::errors::new(
                "no InfoSchema to apply the schema diffs to",
            ))
        })?;
        builder
            .init_with_old_info_schema(&latest)
            .map_err(DiffLoadFailure::Other)?;

        builder = builder.with_store(Arc::clone(&self.store));
        builder.set_delta_update_bundles();
        // D06.5 Part 2d L2: explicitly reject unknown DDL action types instead of Go's default branch.
        builder.set_refuse_unknown_actions(true);
        let mut phy_tbl_ids = Vec::with_capacity(diffs.len());
        let mut actions = Vec::with_capacity(diffs.len());
        let mut diff_types = Vec::with_capacity(diffs.len());
        for diff in &diffs {
            if diff.regenerate_schema_map {
                return Err(DiffLoadFailure::Other(tidb_base::errors::new(
                    "Meets a schema diff with RegenerateSchemaMap flag",
                )));
            }
            if let Some(latest_base_ver) = self.info_cache.data.latest_base_version()
                && diff.version <= latest_base_ver
            {
                // S6b S1: `get_snapshot_info_schema` / retry paths can legitimately interleave
                // with background delta compaction so `diff.version <= latest_base_ver`; log for
                // observability instead of asserting in debug builds.
                tidb_base::log_debug!(
                    "tryLoadSchemaDiffs applying diff at or below latest BaseIndex version",
                    "diffVersion" => diff.version,
                    "latestBaseVersion" => latest_base_ver,
                );
            }
            let ids = match builder.apply_diff(m, diff).await {
                Ok(ids) => ids,
                Err(err) => {
                    if let Some(action_type) = unknown_schema_diff_action(&err) {
                        return Err(DiffLoadFailure::UnknownDiff {
                            action_type,
                            schema_version: diff.version,
                        });
                    }
                    return Err(DiffLoadFailure::Other(err));
                }
            };
            if can_skip_schema_checker_ddl(diff.type_) {
                continue;
            }
            diff_types.push(diff.type_.to_string().to_owned());
            actions.extend(std::iter::repeat_n(diff.type_.0 as u64, ids.len()));
            phy_tbl_ids.extend(ids);
        }

        let is = builder.build(start_ts).await;
        // Validate any updated L4 core system tables in `mysql` DB before adopting diff result.
        if let Some(mysql_db) = is.schema_by_name(&CIStr::new("mysql")) {
            let mut checked_ids = Vec::new();
            for diff in &diffs {
                if diff.schema_id == mysql_db.id && diff.table_id > 0 {
                    checked_ids.push(diff.table_id);
                }
                for opt in diff.affected_opts.iter().flatten() {
                    if opt.schema_id == mysql_db.id && opt.table_id > 0 {
                        checked_ids.push(opt.table_id);
                    }
                }
            }
            for tid in checked_ids {
                let is_in_mysql = is
                    .table_item_by_id(tid)
                    .is_some_and(|item| item.db_name.l == "mysql");
                if is_in_mysql
                    && let Ok(Some(tbl)) = is
                        .table_by_id_checked(tidb_infoschema::infoschema_v2::Ctx::background(), tid)
                        .await
                {
                    validate_core_systable_schema(tbl.meta()).map_err(DiffLoadFailure::Other)?;
                }
            }
        }
        Ok((
            is,
            RelatedSchemaChange {
                phy_tbl_ids,
                action_types: actions,
            },
            diff_types,
        ))
    }

    /// Reload reloads InfoSchema at a fresh TSO.
    // go: Domain.Reload L1
    pub async fn reload(&self) -> Result<ReloadResult, Error> {
        let ver = self
            .store
            .current_version(tidb_kv::txn_scope_var::GlobalTxnScope)
            .await?;
        self.reload_at(ver.ver).await
    }

    /// `Reload` after `do.store.CurrentVersion`: the PoC domain's sync loop passes the
    /// timestamp of its own reload (module doc).
    ///
    /// Note: `start_time` begins after acquiring `self.m` and excludes the caller's TSO fetch
    /// (`CurrentVersion`), whereas Go's `Reload` starts `startTime` before `CurrentVersion`.
    // go-part: Domain.Reload
    pub async fn reload_at(&self, mut version: u64) -> Result<ReloadResult, Error> {
        // Lock here for only once at the same time.
        let _guard = self.m.lock().await;
        let start_time = Instant::now();
        let was_refused = self.is_node_refused();

        let mut res = self.load_info_schema(version, false).await;
        if let Err(e) = &res {
            let v = get_flashback_start_ts_from_error_msg(e);
            if v != 0 {
                // use the latest available version to create domain
                version = v - 1;
                res = self.load_info_schema(version, false).await;
            }
        }
        let (is, hit_cache, old_schema_version, changes) = match res {
            Ok(v) => {
                tidb_metrics::load_schema_inc(tidb_metrics::LOAD_SCHEMA_SUCC);
                v
            }
            Err(e) => {
                tidb_metrics::load_schema_inc(tidb_metrics::LOAD_SCHEMA_FAILED);
                if self.is_node_refused() {
                    self.revoke_sessions_for_refusal().await;
                }
                return Err(e);
            }
        };

        if !self.is_node_refused() {
            if was_refused || self.sessions_revoked_by_refusal.load(Ordering::Acquire) {
                self.recover_sessions_after_refusal(Some(is.schema_meta_version()))
                    .await;
            }
            if !self.is_node_refused() {
                // only update if it is not from cache
                if !hit_cache {
                    // loaded newer schema
                    let new_ver = is.schema_meta_version();
                    if old_schema_version < new_ver
                        && let Some(syncer) = self.schema_syncer()
                    {
                        self.refresh_mdl_variable_if_set(version).await;
                        let gated = !tidb_sessionctx::variable::tidb_vars::EnableMDL
                            .load(Ordering::SeqCst)
                            && self
                                .self_version_gate
                                .read()
                                .as_ref()
                                .is_some_and(|gate| !gate(new_ver));
                        // Update self schema version to etcd (deferred when MDL-OFF gate holds it back).
                        if gated {
                            self.pending_self_version
                                .fetch_max(new_ver, Ordering::SeqCst);
                            // Re-check the gate after publishing `pending_self_version` so a
                            // concurrent `StmtGuard::drop` draining between the first check and
                            // `fetch_max` cannot cause a missed immediate wakeup.
                            let now_ready = self
                                .self_version_gate
                                .read()
                                .as_ref()
                                .is_none_or(|gate| gate(new_ver));
                            if now_ready {
                                self.notify_mdl_check();
                            }
                        } else if let Err(err) = syncer.update_self_version(0, new_ver).await {
                            tidb_base::log_info!(
                                "update self version failed",
                                "oldSchemaVersion" => old_schema_version,
                                "neededSchemaVersion" => new_ver,
                                "error" => &err,
                            );
                        } else {
                            let prev = self.pending_self_version.load(Ordering::Acquire);
                            if prev > 0 && prev <= new_ver {
                                let _ = self.pending_self_version.compare_exchange(
                                    prev,
                                    0,
                                    Ordering::SeqCst,
                                    Ordering::SeqCst,
                                );
                            }
                        }
                    }

                    // it is full load
                    if changes.is_none() {
                        tidb_base::log_info!("full load and reset schema validator");
                        self.schema_validator.reset();
                    }
                }

                if let Some(info) = self.info_syncer()
                    && Self::should_run_throttled(&self.last_l1_peer_check, self.schema_lease)
                {
                    info.observe_peer_versions_once().await;
                }

                // lease renew, so it must be executed despite it is cache or not
                self.schema_validator.update(
                    version,
                    old_schema_version,
                    is.schema_meta_version(),
                    changes.as_ref(),
                );
                self.ever_synced.store(true, Ordering::Release);
                if let Some(cb) = self.on_schema_reload.read().clone() {
                    cb(version, is.schema_meta_version());
                }
            }
        } else {
            self.revoke_sessions_for_refusal().await;
        }
        let lease = self.get_schema_lease();
        let sub = start_time.elapsed();
        // Reload interval is lease / 2, if load schema time elapses more than this interval,
        // some query may be responded by ErrInfoSchemaExpired error.
        if !lease.is_zero() && sub > lease / 2 {
            tidb_base::log_warn!(
                "loading schema takes a long time",
                "take time" => sub,
            );
        }

        Ok(ReloadResult {
            is,
            hit_cache,
            old_schema_version,
            changes,
            version,
        })
    }

    /// Spawns [`Domain::load_schema_in_loop`] on `handle` (typically `ControlRuntime`).
    /// Calling this when a loop task is already running is a no-op.
    // glue: spawn loadSchemaInLoop on an explicit runtime handle
    pub fn start_load_schema_loop(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        let mut slot = self.schema_loop_handle.lock();
        if slot.is_some() {
            return;
        }
        let domain = Arc::clone(self);
        *slot = Some(handle.spawn(async move {
            domain.load_schema_in_loop().await;
        }));
    }

    /// Spawns [`Domain::info_syncer_keeper`] on `handle` (typically `ControlRuntime`).
    /// Calling this when a keeper task is already running or no `InfoSyncer` is attached is a
    /// no-op.
    // glue: spawn infoSyncerKeeper on an explicit runtime handle
    pub fn start_info_syncer_keeper(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        if self.info_syncer().is_none() {
            return;
        }
        let mut slot = self.info_keeper_handle.lock();
        if slot.is_some() {
            return;
        }
        let domain = Arc::clone(self);
        *slot = Some(handle.spawn(async move {
            domain.info_syncer_keeper().await;
        }));
    }

    /// Asserts read-only startup invariants:
    /// 1. No cluster owner election (DDL / stats / bindinfo / autoid) may be enabled (`N11` §4.1).
    /// 2. Single registration ownership: if an external owner (e.g. `poc-domain::SchemaSync`) owns
    ///    etcd registration, this `Domain` must not hold an active `InfoSyncer` or `SchemaSyncer`.
    // glue: startup no-owner-election and single-registration-ownership assertions
    fn assert_startup_invariants(
        &self,
        enable_owner_election: bool,
        external_registration_owner: bool,
        has_info_syncer: bool,
        has_schema_syncer: bool,
    ) -> Result<(), Error> {
        if enable_owner_election || self.owner_election_enabled.load(Ordering::SeqCst) {
            return Err(tidb_base::errors::new(
                "read-only tidb-rs domain forbids owner election (DDL/stats/bindinfo/autoid)",
            ));
        }
        if external_registration_owner && (has_info_syncer || has_schema_syncer) {
            return Err(tidb_base::errors::new(
                "single-registration-ownership violation: external registration owner already holds etcd registration",
            ));
        }
        Ok(())
    }

    /// Initializes the [`Domain`]: enforces read-only invariants, optionally initializes attached
    /// `InfoSyncer` / `SchemaSyncer` and acquires `/tidb/server_id`, performs the initial schema
    /// reload, and re-reloads if the initial reload exceeded `schema_lease / 2`.
    // go: Domain.Init L2 (read-only node: no DDL/owner-election/resource-group/autoid; enforces startup no-owner-election and single-registration-ownership invariants)
    pub async fn init(&self, cfg: DomainInitConfig) -> Result<(), Error> {
        let has_info = cfg.info_syncer.is_some() || self.info_syncer().is_some();
        let has_syncer = cfg.schema_syncer.is_some() || self.schema_syncer().is_some();
        self.assert_startup_invariants(
            cfg.enable_owner_election,
            cfg.external_registration_owner,
            has_info,
            has_syncer,
        )?;
        self.external_registration_owner
            .store(cfg.external_registration_owner, Ordering::SeqCst);
        self.skip_register_to_dashboard
            .store(cfg.skip_register_to_dashboard, Ordering::SeqCst);

        // step 1: prepare the info/schema syncer which domain reload needed.
        if let Some(info) = cfg.info_syncer {
            info.set_upgrade_guard(Some(Arc::clone(&self.upgrade_guard)));
            info.init(cfg.skip_register_to_dashboard).await?;
            info.report_min_start_ts(self.store.as_ref()).await;
            let _ = info.get_all_server_info().await;
            *self.last_l1_peer_check.lock() = Some(Instant::now());
            *self.info.write() = Some(info);
        } else if let Some(info) = self.info_syncer() {
            info.set_upgrade_guard(Some(Arc::clone(&self.upgrade_guard)));
        }
        if let Some(syncer) = cfg.schema_syncer {
            syncer.init().await?;
            *self.schema_syncer.write() = Some(syncer);
        }
        if self.info_syncer().is_some() || self.schema_syncer().is_some() {
            self.reg_epoch.fetch_add(1, Ordering::SeqCst);
        }

        if let Some(release_fn) = cfg.release_server_id {
            *self.release_server_id.lock() = Some(release_fn);
        }

        // step 2: initialize global kill server ID if enabled & requested.
        if let Some(acquire_fn) = cfg.acquire_server_id {
            match acquire_fn().await {
                Err(err) => {
                    tidb_base::log_error!("acquire serverID failed", "error" => &err);
                    self.is_lost_connection_to_pd.store(1, Ordering::SeqCst);
                }
                Ok(id) => {
                    self.server_id.store(id, Ordering::SeqCst);
                    if let Some(info) = self.info_syncer() {
                        info.store_server_info().await?;
                    }
                    self.is_lost_connection_to_pd.store(0, Ordering::SeqCst);
                }
            }
        } else if tidb_base::config::get_global_config().enable_global_kill
            && !has_info
            && self.server_id.load(Ordering::SeqCst) == 0
        {
            // set serverID for standalone deployment to enable 'KILL'.
            self.server_id
                .store(SERVER_ID_FOR_STANDALONE, Ordering::SeqCst);
        }

        // glue: D06.5 Part 2d enter refused mode cleanly on L2/L4 startup failure
        let reload_or_refuse = async |ver_opt: Option<u64>| -> Result<bool, Error> {
            let res = match ver_opt {
                Some(v) => Box::pin(self.reload_at(v)).await,
                None => Box::pin(self.reload()).await,
            };
            if let Err(err) = res {
                if is_incompatible_metadata(&err) && self.is_node_refused() {
                    tidb_base::log_warn!(
                        "domain initialized in L2/L4 node-refusal mode; background probes will retry",
                        "error" => &err,
                    );
                    return Ok(false);
                }
                return Err(err);
            }
            Ok(true)
        };

        let start_reload_time = Instant::now();
        // step 3: initialize EnableMDL from snapshot meta (read-only) and domain reload InfoSchema.
        let ver = self
            .store
            .current_version(tidb_kv::txn_scope_var::GlobalTxnScope)
            .await?;
        self.init_mdl_variable_at(ver.ver).await?;
        if !reload_or_refuse(Some(ver.ver)).await? {
            return Ok(());
        }

        let sub = start_reload_time.elapsed();
        // The reload operation takes more than schemaLease / 2 and a new reload was not performed,
        // the next query may respond with ErrInfoSchemaExpired. Do a new reload to refresh lease.
        if !self.schema_lease.is_zero() && sub > self.schema_lease / 2 {
            tidb_base::log_warn!(
                "loading schema and starting ddl take a long time, we do a new reload",
                "take time" => sub,
            );
            let _ = reload_or_refuse(None).await?;
        }
        // Best-effort initial load of `mysql.bind_info` so the first query sees active
        // bindings immediately without waiting for the first lease tick.
        if let Err(err) = self.reload_bind_info().await {
            tidb_base::log_warn!(
                "initial mysql.bind_info load failed; background loop will retry",
                "error" => &err,
            );
        }
        Ok(())
    }

    /// Starts the [`Domain`]'s background loops on `handle` after re-asserting startup invariants.
    // go: Domain.Start L2 (read-only node: spawns schema, minJobIDRefresher, mdlCheck, infoSyncer, and topologySyncer loops without DDL/owner/write-path workers)
    pub fn start(self: &Arc<Self>, handle: &tokio::runtime::Handle) -> Result<(), Error> {
        self.assert_startup_invariants(
            false,
            self.external_registration_owner.load(Ordering::SeqCst),
            self.info_syncer().is_some(),
            self.schema_syncer().is_some(),
        )?;
        self.set_ctrl_handle(handle.clone());

        if self.schema_syncer().is_some() {
            {
                let mut slot = self.min_job_id_handle.lock();
                if slot.is_none() {
                    let domain = Arc::clone(self);
                    *slot = Some(handle.spawn(async move {
                        let mut exit_rx = domain.exit_tx.subscribe();
                        domain
                            .min_job_id_refresher
                            .start_with_policy(
                                &domain.store,
                                &domain.info_cache,
                                &domain.meta_read_policy,
                                &mut exit_rx,
                            )
                            .await;
                    }));
                }
            }
            self.start_load_schema_loop(handle);
            {
                let mut slot = self.mdl_check_handle.lock();
                if slot.is_none() {
                    let domain = Arc::clone(self);
                    *slot = Some(handle.spawn(async move {
                        domain.mdl_check_loop().await;
                    }));
                }
            }
        }
        if let Some(info) = self.info_syncer() {
            self.start_info_syncer_keeper(handle);
            {
                let mut slot = self.ddl_owner_watcher_handle.lock();
                if slot.is_none() {
                    let exit_rx = self.exit_tx.subscribe();
                    *slot = Some(handle.spawn(info.watch_ddl_owner_loop(exit_rx)));
                }
            }
            if !self.skip_register_to_dashboard.load(Ordering::SeqCst) {
                let mut slot = self.topology_keeper_handle.lock();
                if slot.is_none() {
                    let domain = Arc::clone(self);
                    *slot = Some(handle.spawn(async move {
                        domain.topology_syncer_keeper().await;
                    }));
                }
            }
        }
        if self.stats_lease().is_some() && self.stats_handle().is_none() {
            self.load_and_update_stats_loop(handle)?;
        }
        if self.bind_info_lease().is_some() {
            self.start_load_bind_info_loop(handle);
        }
        {
            let mut slot = self.dump_file_gc_handle.lock();
            if slot.is_none() {
                let mut exit_rx = self.exit_tx.subscribe();
                let checker = crate::optimize_trace::DumpFileGcChecker::new(vec![
                    crate::optimize_trace::get_optimizer_trace_dir_name(),
                ]);
                *slot = Some(handle.spawn(async move {
                    // Start after one full lease interval (like Go's time.NewTicker) so the first
                    // wait still listens for `exit_rx.changed()` on `Domain::close()`.
                    let start =
                        tokio::time::Instant::now() + crate::optimize_trace::DUMP_FILE_GC_LEASE;
                    let mut ticker =
                        tokio::time::interval_at(start, crate::optimize_trace::DUMP_FILE_GC_LEASE);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    loop {
                        tokio::select! {
                            _ = exit_rx.changed() => break,
                            _ = ticker.tick() => {
                                let c = checker.clone();
                                let _ = tokio::task::spawn_blocking(move || {
                                    c.gc_dump_files(
                                        crate::optimize_trace::DUMP_FILE_GC_DURATION_DEFAULT,
                                    );
                                })
                                .await;
                            }
                        }
                    }
                }));
            }
        }
        {
            let mut slot = self.top_n_slow_query_handle.lock();
            if slot.is_none() {
                let domain = Arc::clone(self);
                *slot = Some(handle.spawn(async move {
                    domain.top_n_slow_query_loop().await;
                }));
            }
        }
        if self.runaway_manager().is_some() {
            self.start_runaway_watch_sync_loop(handle);
        }
        Ok(())
    }

    /// Returns the runaway query manager (`pkg/domain/domain.go:2295-2298`).
    // go: Domain.RunawayManager L1
    pub fn runaway_manager(&self) -> Option<Arc<crate::runaway::Manager>> {
        self.runaway_manager.read().as_ref().map(Arc::clone)
    }

    /// Installs or clears the domain's runaway query manager.
    // glue: installs runaway::Manager (init_resource_groups_controller and unit tests)
    pub fn set_runaway_manager(&self, manager: Option<Arc<crate::runaway::Manager>>) {
        *self.runaway_manager.write() = manager;
    }

    /// Returns the PD-backed resource group controller (`pkg/domain/domain.go:2300-2303`).
    // go: Domain.ResourceGroupsController L1
    pub fn resource_groups_controller(&self) -> Option<Arc<tikv_client::ResourceGroupController>> {
        self.resource_groups_controller
            .read()
            .as_ref()
            .map(Arc::clone)
    }

    /// Installs or clears the domain's resource group controller (`pkg/domain/domain.go:2305-2308`).
    // go: Domain.SetResourceGroupsController L1
    pub fn set_resource_groups_controller(
        &self,
        controller: Option<Arc<tikv_client::ResourceGroupController>>,
    ) {
        *self.resource_groups_controller.write() = controller;
    }

    /// Spawns `RunawayManager::runaway_watch_sync_loop` on `handle` if not already running.
    // glue: spawns runaway watch sync background loop on control runtime
    pub fn start_runaway_watch_sync_loop(&self, handle: &tokio::runtime::Handle) {
        let Some(rm) = self.runaway_manager() else {
            return;
        };
        let mut slot = self.runaway_sync_handle.lock();
        if slot.is_none() {
            *slot = Some(handle.spawn(async move {
                rm.runaway_watch_sync_loop().await;
            }));
        }
    }

    /// Close closes the Domain and releases its resources (bounding background loop shutdown to 5s).
    // go: Domain.Close L2 (read-only node omits DDL/TTL/runaway/write-path handles; closes read-only stats handle and stats loops; intentional #576 / D06.5 spec §6 decision: removes topology info on shutdown instead of relying on TTL)
    pub async fn close(&self) {
        let start_time = Instant::now();
        // log-skip: pkg/domain/domain.go:1268 ttlJobManager write-path is not ported (read-only node)
        // log-skip: pkg/domain/domain.go:1277 ttlJobManager write-path is not ported (read-only node)
        // log-skip: pkg/domain/domain.go:1279 ttlJobManager write-path is not ported (read-only node)
        let info = self.info_syncer();
        if let Some(info) = &info {
            info.remove_server_info().await;
            info.remove_min_start_ts().await;
        }
        // Release `/tidb/server_id/<id>` before signaling `exit_tx` / stopping keepers (Go `domain.go:1282`).
        let release_fn = self.release_server_id.lock().take();
        if let Some(release_fn) = release_fn {
            release_fn().await;
        }
        self.exit_tx.send_replace(true);
        self.reg_epoch.fetch_add(1, Ordering::SeqCst);
        self.sys_processes.kill_all();
        self.slow_query.close();
        self.runaway_cancel.cancel();
        if let Some(rm) = self.runaway_manager() {
            rm.stop();
        }
        if let Some(ctl) = self.resource_groups_controller() {
            ctl.stop();
        }
        self.table_cache_shutdown.cancel();
        if let Some(rt) = self.table_cache_runtime.read().as_ref() {
            rt.shutdown();
        }
        self.info_cache.set_gc_trigger(None);
        let mut handles: Vec<JoinHandle<()>> = [
            self.schema_loop_handle.lock().take(),
            self.mdl_check_handle.lock().take(),
            self.min_job_id_handle.lock().take(),
            self.info_keeper_handle.lock().take(),
            self.topology_keeper_handle.lock().take(),
            self.ddl_owner_watcher_handle.lock().take(),
            self.server_id_keeper_handle.lock().take(),
            self.gc_old_version_handle.lock().take(),
            self.bind_info_loop_handle.lock().take(),
            self.dump_file_gc_handle.lock().take(),
            self.top_n_slow_query_handle.lock().take(),
            self.runaway_sync_handle.lock().take(),
        ]
        .into_iter()
        .flatten()
        .collect();
        handles.extend(self.plan_cache_handles.lock().drain(..));
        handles.extend(self.stats_loop_handles.lock().drain(..));
        for mut h in handles {
            if tokio::time::timeout(Duration::from_secs(5), &mut h)
                .await
                .is_err()
            {
                h.abort();
                let _ = h.await;
            }
        }
        // Close the stats handle after workers and loops exit (Go `domain.go:1316-1318`).
        self.set_stats_updating(false);
        if let Some(h) = self.stats_handle() {
            h.close();
        }
        if let Some(info) = &info {
            // Intentional #576 / D06.5 spec §6 decision (see Domain::close's `// go:` note):
            // Go relies on topology TTL to expire on shutdown, whereas tidb-rs explicitly removes
            // `/topology/tidb/<ip>:<port>/{info,ttl}` once `topologySyncerKeeper` has stopped.
            if !self.skip_register_to_dashboard.load(Ordering::SeqCst) {
                info.remove_topology_info().await;
            }
            info.close_session().await;
        }
        if let Some(syncer) = self.schema_syncer() {
            syncer.close().await;
        }
        if let Some(on_close) = self.on_close.lock().take() {
            on_close();
        }
        unregister_statistics(&(Arc::clone(&self.bind_info_cache) as Arc<dyn Statistics>));
        unregister_statistics(&(Arc::clone(&self.ddl_status_provider) as Arc<dyn Statistics>));
        unregister_statistics(&(Arc::clone(&self.gc_status_provider) as Arc<dyn Statistics>));
        tidb_base::log_info!("domain closed", "take time" => start_time.elapsed());
    }

    /// LogSlowQuery records a slow query in the domain's in-memory top-N / recent lists.
    // go: Domain.LogSlowQuery L2 (appends synchronously under Mutex instead of Go buffered ch send; drops writes once closed)
    pub fn log_slow_query(&self, query: crate::topn_slow_query::SlowQueryInfo) {
        self.slow_query.append(query);
    }

    /// ShowSlowQuery returns the slow queries requested by `ADMIN SHOW SLOW`.
    // go: Domain.ShowSlowQuery L2 (reads synchronously under Mutex instead of Go msgCh round-trip)
    pub fn show_slow_query(
        &self,
        show_slow: &tidb_parser::ast::ShowSlow,
    ) -> Vec<crate::topn_slow_query::SlowQueryInfo> {
        self.slow_query.query(show_slow)
    }

    // go: Domain.topNSlowQueryLoop L2 (10-minute expiration ticker; appends and queries are served directly under Mutex)
    async fn top_n_slow_query_loop(&self) {
        let mut exit_rx = self.exit_tx.subscribe();
        let mut ticker = tokio::time::interval(Duration::from_secs(60 * 10));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume tokio::time::interval's immediate first tick to match Go time.NewTicker.
        ticker.tick().await;
        loop {
            if *exit_rx.borrow() {
                break;
            }
            tokio::select! {
                _ = exit_rx.changed() => {
                    if *exit_rx.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    self.slow_query.remove_expired(&tidb_base::gostd::time::now());
                }
            }
        }
        tidb_base::log_info!("topNSlowQueryLoop exited.");
    }

    /// Returns the configured statistics refresh lease (`None` means stats loading is disabled).
    // glue: statsLease getter
    pub fn stats_lease(&self) -> Option<Duration> {
        *self.stats_lease.read()
    }

    /// Configures the statistics refresh lease (`None` disables stats loading, matching Go `statsLease < 0`).
    // glue: statsLease setter (for tests and server startup)
    pub fn set_stats_lease(&self, lease: Option<Duration>) {
        *self.stats_lease.write() = lease;
    }

    /// Returns the shared [`BindInfoCache`] holding enabled bindings from `mysql.bind_info`
    /// (`pkg/domain/domain.go` `Domain.BindHandle`).
    // go: Domain.BindHandle L2 (returns shared BindInfoCache handle for D13.2 global SQL bindings)
    pub fn bind_info_cache(&self) -> Arc<BindInfoCache> {
        Arc::clone(&self.bind_info_cache)
    }

    /// Attaches the control-plane [`BindInfoStore`] used for `mysql.bind_info` pessimistic writes
    /// (`D13.2 S4`).
    // glue: D13.2 S4 bind_info_store setter
    pub fn set_bind_info_store(&self, store: Option<Arc<dyn BindInfoStore>>) {
        *self.bind_info_store.write() = store;
    }

    /// Returns the configured control-plane [`BindInfoStore`], if any.
    // glue: D13.2 S4 bind_info_store getter
    pub fn bind_info_store(&self) -> Option<Arc<dyn BindInfoStore>> {
        self.bind_info_store.read().clone()
    }

    /// Configures the bindinfo owner predicate used to gate `GCGlobalBinding` (`D13.2 S4`).
    ///
    /// By default no predicate is set and [`Self::is_bindinfo_owner`] returns `false` so read-only
    /// `tidb-rs` nodes never run owner-only GC in mixed Go+rs clusters (`N11` §4.1; pure `tidb-rs`
    /// `/tidb/bindinfo/owner` election is tracked in `#1373`).
    // glue: D13.2 S4 bindinfo owner predicate setter (for tests and future #1373 owner wiring)
    pub fn set_bindinfo_owner_fn(&self, f: Option<Arc<dyn Fn() -> bool + Send + Sync>>) {
        *self.bindinfo_owner_fn.write() = f;
    }

    /// Returns `true` only when this node holds the `/tidb/bindinfo/owner` role.
    ///
    /// Always returns `false` unless explicitly enabled via [`Self::set_bindinfo_owner_fn`]
    /// (`N11` §4.1 / `#1373`).
    // glue: D13.2 S4 bindinfo owner gate (defaults to false per N11 §4.1)
    pub fn is_bindinfo_owner(&self) -> bool {
        self.bindinfo_owner_fn.read().as_ref().is_some_and(|f| f())
    }

    /// Queues a failed global binding into `invalid_bindings` for background soft-deletion
    /// (`D13.2 S4`, Go `globalBindingHandle.AddInvalidGlobalBinding`).
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.AddInvalidGlobalBinding L1
    pub fn add_invalid_global_binding(&self, entry: Arc<SqlBindingEntry>) {
        self.invalid_bindings.add(entry);
    }

    /// Returns a snapshot of currently queued invalid global bindings (for tests and diagnostics).
    // glue: D13.2 S4 invalid_bindings queue inspector
    pub fn invalid_global_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.invalid_bindings.get_all()
    }

    // glue: resolve attached BindInfoStore or return explicit unavailable error
    fn require_bind_info_store(&self) -> Result<Arc<dyn BindInfoStore>, Error> {
        self.bind_info_store().ok_or_else(|| {
            tidb_base::errors::new("mysql.bind_info write store is not configured on Domain")
        })
    }

    /// Persists one or more global SQL bindings to `mysql.bind_info` under `LockBindInfoSQL` and
    /// refreshes [`Self::bind_info_cache`] on success (`D13.2 S4`, Decision 1B).
    // glue: D13.2 S4 Domain wrapper for globalBindingHandle.CreateGlobalBinding
    pub async fn create_global_binding(&self, bindings: &[GlobalBindingSpec]) -> Result<(), Error> {
        let store = self.require_bind_info_store()?;
        create_global_binding_in_storage(
            &store,
            &self.info_cache,
            bindings,
            &std::time::SystemTime::now,
        )
        .await?;
        self.reload_bind_info().await
    }

    /// Soft-deletes global SQL bindings matching `sql_digests` in `mysql.bind_info` under
    /// `LockBindInfoSQL` and refreshes [`Self::bind_info_cache`] on success (`D13.2 S4`,
    /// Go `globalBindingHandle.DropGlobalBinding`).
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.DropGlobalBinding L1
    pub async fn drop_global_binding(&self, sql_digests: &[String]) -> Result<u64, Error> {
        if sql_digests.is_empty() {
            return Err(tidb_base::errors::new("sql digest is empty"));
        }
        let store = self.require_bind_info_store()?;
        let deleted_rows = drop_global_binding_in_storage(
            &store,
            &self.info_cache,
            sql_digests,
            &std::time::SystemTime::now,
        )
        .await?;
        self.reload_bind_info().await?;
        Ok(deleted_rows)
    }

    /// Updates global binding `status` (`enabled`/`disabled`) for `sql_digest` in `mysql.bind_info`
    /// under `LockBindInfoSQL` and refreshes [`Self::bind_info_cache`] (`D13.2 S4`, Go
    /// `globalBindingHandle.SetGlobalBindingStatus`, preserving Go v8.5.8 `Ok(false)` `go-bug-kept`).
    // glue: D13.2 S4 Domain wrapper for globalBindingHandle.SetGlobalBindingStatus
    pub async fn set_global_binding_status(
        &self,
        new_status: &str,
        sql_digest: &str,
    ) -> Result<bool, Error> {
        let store = self.require_bind_info_store()?;
        let ok = set_global_binding_status_in_storage(
            &store,
            &self.info_cache,
            new_status,
            sql_digest,
            &std::time::SystemTime::now,
        )
        .await?;
        self.reload_bind_info().await?;
        Ok(ok)
    }

    /// Physically deletes `status = 'deleted'` tombstones older than `10 * bind_info_lease`
    /// (`D13.2 S4`, Go `globalBindingHandle.GCGlobalBinding`).
    ///
    /// Strictly gated by [`Self::is_bindinfo_owner`] (`N11` §4.1 / `#1373`): returns `Ok(0)`
    /// without touching TiKV when this node is not the bindinfo owner.
    // glue: D13.2 S4 owner-gated Domain wrapper for globalBindingHandle.GCGlobalBinding
    pub async fn gc_global_binding(&self) -> Result<u64, Error> {
        if !self.is_bindinfo_owner() {
            return Ok(0);
        }
        let Some(store) = self.bind_info_store() else {
            return Ok(0);
        };
        let lease = self.bind_info_lease().unwrap_or(DEFAULT_BIND_INFO_LEASE);
        gc_global_binding_in_storage(&store, &self.info_cache, lease, &std::time::SystemTime::now)
            .await
    }

    /// Drains the node-local `invalid_bindings` queue, soft-deletes each binding in
    /// `mysql.bind_info` under `LockBindInfoSQL`, and reloads [`Self::bind_info_cache`]
    /// (`D13.2 S4`, Go `globalBindingHandle.DropInvalidGlobalBinding`).
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.DropInvalidGlobalBinding L1
    pub async fn drop_invalid_global_binding(&self) {
        let invalid = self.invalid_bindings.take_all();
        if let Some(store) = self.bind_info_store() {
            for binding in invalid {
                if binding.sql_digest.is_empty() {
                    continue;
                }
                if let Err(err) = drop_global_binding_in_storage(
                    &store,
                    &self.info_cache,
                    std::slice::from_ref(&binding.sql_digest),
                    &std::time::SystemTime::now,
                )
                .await
                {
                    tidb_base::log_debug!(
                        "flush bind record failed",
                        "sqlDigest" => binding.sql_digest.as_str(),
                        "error" => &err,
                    );
                }
            }
        }
        if let Err(err) = self.reload_bind_info().await {
            tidb_base::log_warn!(
                "drop invalid global binding error",
                "error" => &err,
            );
        }
    }

    /// Flushes queued invalid global bindings to `mysql.bind_info` and refreshes
    /// [`Self::bind_info_cache`] (`D13.2 S4`, Go `globalBindingHandle.FlushGlobalBindings`).
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.FlushGlobalBindings L1
    pub async fn flush_global_bindings(&self) -> Result<(), Error> {
        self.drop_invalid_global_binding().await;
        self.reload_bind_info().await
    }

    /// Loads `mysql.capture_plan_baselines_blacklist` from TiKV and builds a [`crate::CaptureFilter`]
    /// (`D13.2 S6`, Go `globalBindingHandle.extractCaptureFilterFromStorage`).
    // go: pkg/bindinfo/capture.go globalBindingHandle.extractCaptureFilterFromStorage L1
    pub async fn extract_capture_filter_from_storage(&self) -> crate::CaptureFilter {
        let policy = self.meta_read_policy();
        match crate::load_capture_blacklist_rows(&self.store, &self.info_cache, &policy).await {
            Ok(rows) => crate::extract_capture_filter_from_rows(&rows),
            Err(err) => {
                tidb_base::log_warn!(
                    "failed to load mysql.capture_plan_baselines_blacklist",
                    "error" => &err,
                );
                crate::CaptureFilter::default()
            }
        }
    }

    /// Captures plan baselines from the local v1 statements summary (`StmtSummaryByDigestMap`)
    /// respecting `mysql.capture_plan_baselines_blacklist` (`D13.2 S6`, Go
    /// `globalBindingHandle.CaptureBaselines`).
    ///
    /// When `tidb_stmt_summary_enable_persistent` is enabled (`D14.3` v2), safely returns without
    /// writing any bindings.
    // go: pkg/bindinfo/capture.go globalBindingHandle.CaptureBaselines L1
    pub async fn capture_baselines(&self) {
        let filter = self.extract_capture_filter_from_storage().await;
        let bindable_stmts =
            tidb_observe::stmtsummary::v2::get_more_than_cnt_bindable_stmt(filter.frequency);
        self.capture_baselines_from(&bindable_stmts, filter).await;
    }

    /// Inner helper for [`Self::capture_baselines`] accepting explicit candidate statements and
    /// filter (used by both [`Self::capture_baselines`] and deterministic unit tests).
    // glue: testable inner body of globalBindingHandle.CaptureBaselines
    pub async fn capture_baselines_from(
        &self,
        bindable_stmts: &[tidb_observe::stmtsummary::BindableStmt],
        mut capture_filter: crate::CaptureFilter,
    ) {
        let empty_capture_filter = capture_filter.is_empty();
        let charset = self
            .get_global_var("character_set_connection")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "utf8mb4".to_owned());
        let collation = self
            .get_global_var("collation_connection")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "utf8mb4_bin".to_owned());

        for bindable_stmt in bindable_stmts {
            let parse_opts = tidb_parser::ParseOptions::default().with_charsets(
                "utf8mb4",
                &bindable_stmt.charset,
                &bindable_stmt.collation,
            );
            let parsed = match tidb_parser::parse(&bindable_stmt.query, &parse_opts) {
                Ok(p) => p,
                Err(err) => {
                    let err_str = err.to_string();
                    tidb_base::log_debug!(
                        "parse SQL failed in baseline capture",
                        "SQL" => bindable_stmt.query.as_str(),
                        "error" => err_str.as_str(),
                    );
                    continue;
                }
            };
            if parsed.stmts.len() != 1 {
                continue;
            }
            let mut stmt = parsed.stmts.into_iter().next().expect("1 stmt");
            // Skip unported DML statements (`INSERT`/`UPDATE`/`DELETE`) safely without panicking.
            if matches!(stmt, tidb_parser::ast::Stmt::Unported(_)) {
                continue;
            }
            if !empty_capture_filter {
                if capture_filter.matches_stmt_tables(&stmt, &bindable_stmt.schema) {
                    continue;
                }
                if capture_filter.filters_all_users(bindable_stmt.users.iter().map(String::as_str))
                {
                    continue;
                }
            }
            let db_name =
                crate::bind_info_capture::capture_default_db(&stmt, &bindable_stmt.schema);
            let restored = stmt.restore_with_default_db(&db_name).unwrap_or_default();
            let (normalized_sql, digest) = tidb_parser::normalize_digest(&restored);
            let digest_str = digest.string();
            if self
                .bind_info_cache
                .load()
                .has_available_binding(digest_str)
            {
                continue;
            }
            let bind_sql =
                crate::generate_binding_sql(&mut stmt, &bindable_stmt.plan_hint, true, &db_name);
            if bind_sql.is_empty() {
                continue;
            }
            let spec = GlobalBindingSpec {
                original_sql: normalized_sql,
                bind_sql,
                default_db: db_name,
                status: crate::BINDING_STATUS_ENABLED.to_owned(),
                charset: charset.clone(),
                collation: collation.clone(),
                source: "capture".to_owned(),
                sql_digest: digest_str.to_owned(),
                plan_digest: String::new(),
            };
            if let Err(err) = self.create_global_binding(&[spec]).await {
                tidb_base::log_debug!(
                    "create bind record failed in baseline capture",
                    "SQL" => bindable_stmt.query.as_str(),
                    "error" => &err,
                );
            }
        }
    }

    /// Returns the configured `mysql.bind_info` refresh lease (`None` disables the background loop).
    // glue: D13.2 bind_info_lease getter
    pub fn bind_info_lease(&self) -> Option<Duration> {
        *self.bind_info_lease.read()
    }

    /// Configures the `mysql.bind_info` refresh lease (`None` disables the background loop).
    // glue: D13.2 bind_info_lease setter (for tests and server startup)
    pub fn set_bind_info_lease(&self, lease: Option<Duration>) {
        *self.bind_info_lease.write() = lease;
    }

    /// Returns `true` when `mysql.bind_info` exists in the domain's latest InfoSchema (or
    /// when no InfoSchema has been loaded yet). Returns `false` only when an InfoSchema is
    /// loaded and confirms `mysql.bind_info` does not exist (e.g. stripped mock unit tests).
    // glue: D13.2 fail-closed check for unloaded mysql.bind_info
    fn bind_info_table_exists(&self) -> bool {
        let Some(is) = self.info_schema() else {
            return true;
        };
        is.table_by_name_resident(&CIStr::new("mysql"), &CIStr::new("bind_info"))
            .is_ok()
    }

    /// Resolves and latches the timezone [`Location`](tidb_base::gostd::time::Location) used to
    /// decode `mysql.bind_info` `TIMESTAMP(3)` columns (`create_time`, `update_time`).
    ///
    /// Go's `globalHandle.readBindingsFromStorage` runs in a pooled internal session from
    /// `do.sysSessionPool`. Internal sessions call `loadCommonGlobalVariablesIfNeeded` only once
    /// (`CommonGlobalLoaded = true`), so later `SET GLOBAL time_zone` changes or
    /// `ADMIN RELOAD BINDINGS` do not alter the internal session's timezone: Go continues decoding
    /// both existing and newly created `mysql.bind_info` rows in the timezone effective when the
    /// domain first loaded `mysql.bind_info`. Latching the [`Location`] once on first load
    /// preserves that exact behavior.
    // glue: once-latched timezone Location for mysql.bind_info TIMESTAMP(3) decoding
    fn bind_info_time_zone_location(&self) -> Arc<tidb_base::gostd::time::Location> {
        Arc::clone(self.bind_info_time_zone.get_or_init(|| {
            let cache = self.sys_var_cache();
            if !cache.needs_rebuild()
                && let Ok(tz) = cache.global_var("time_zone")
                && let Ok(loc) = tidb_sessionctx::variable::varsutil::parse_time_zone(&tz)
            {
                return loc;
            }
            tidb_base::gostd::time::local()
        }))
    }

    /// Configures whether [`Self::reload_bind_info`] / [`Self::reload_bind_info_full`] must fail
    /// fast when no binding validator hook is registered (`#1329`).
    // glue: strict validator-registration invariant setter
    pub fn set_require_binding_validator(&self, require: bool) {
        self.require_binding_validator
            .store(require, Ordering::Release);
    }

    /// Overrides the binding validator hook for this [`Domain`] instance (for isolated tests).
    /// Pass `None` to restore the process-global hook; `Some(None)` forces unregistered mode.
    // glue: per-domain binding validator hook override for tests
    pub fn set_binding_validator_override(&self, validator: Option<Option<PrepareBindingHintsFn>>) {
        *self.binding_validator_override.write() = validator;
    }

    // glue: resolve active binding validator hook and enforce registration invariant (#1329)
    fn resolve_binding_validator(&self) -> Result<Option<PrepareBindingHintsFn>, Error> {
        let resolved = match *self.binding_validator_override.read() {
            Some(overridden) => overridden,
            None => global_prepare_binding_hints(),
        };
        if resolved.is_none() {
            if self.require_binding_validator.load(Ordering::Acquire) {
                return Err(tidb_base::errors::new(
                    "binding validator hook is not registered before bind_info load",
                ));
            }
            warn_missing_binding_validator_once();
        }
        Ok(resolved)
    }

    /// Refreshes [`Self::bind_info_cache`] from `mysql.bind_info` via a direct KV snapshot scan,
    /// matching Go `LoadFromStorageToCache(false)` (full validated load when unloaded or
    /// `last_update_time` is zero; incremental 10s-window load preserving already-cached bindings
    /// on steady-state `bind_info_lease` ticks).
    // glue: D13.2 steady-state mysql.bind_info reload
    pub async fn reload_bind_info(&self) -> Result<(), Error> {
        let validator = self.resolve_binding_validator()?;
        let policy = self.meta_read_policy();
        let loc = self.bind_info_time_zone_location();
        let is_loaded = self.bind_info_cache.is_loaded();
        let prev_snap = is_loaded.then(|| self.bind_info_cache.load());
        let prev_last = self.bind_info_cache.get_last_update_time();
        let full_load = !is_loaded || prev_last.is_zero();
        let prev = prev_snap.as_deref().map(|s| (s, prev_last));
        if let Some(snapshot) = load_bind_info_snapshot_validated(
            &self.store,
            &self.info_cache,
            &policy,
            &loc,
            prev,
            full_load,
            validator,
            Some(self.bind_info_cache.transient_failure_tracker()),
        )
        .await?
        {
            self.bind_info_cache.store(snapshot);
        }
        Ok(())
    }

    /// Forces a full rebuild of [`Self::bind_info_cache`] from `mysql.bind_info` regardless of
    /// whether the table fingerprint changed (for `ADMIN RELOAD BINDINGS`, matching Go
    /// `LoadFromStorageToCache(true)`).
    // glue: D13.2 S3 forced full mysql.bind_info reload for ADMIN RELOAD BINDINGS
    pub async fn reload_bind_info_full(&self) -> Result<(), Error> {
        let validator = self.resolve_binding_validator()?;
        let policy = self.meta_read_policy();
        let loc = self.bind_info_time_zone_location();
        if let Some(snapshot) = load_bind_info_snapshot_validated(
            &self.store,
            &self.info_cache,
            &policy,
            &loc,
            None,
            true,
            validator,
            Some(self.bind_info_cache.transient_failure_tracker()),
        )
        .await?
        {
            self.bind_info_cache.store_full(snapshot);
        }
        Ok(())
    }

    /// Returns all surviving non-`"deleted"` global bindings currently held in the LRU cache,
    /// sorted descending by `(update_time, create_time)` for `SHOW GLOBAL BINDINGS` (zero KV scan,
    /// matching Go `pkg/executor/show.go:338`).
    // glue: D13.2 S1 cache-backed global bindings read for SHOW GLOBAL BINDINGS
    pub fn list_global_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.bind_info_cache.all_bindings()
    }

    /// Loads global bindings for a single `sql_digest` from `mysql.bind_info` with per-digest
    /// singleflight deduplication and bounded by `timeout_ms` (`tidb_load_binding_timeout`,
    /// defaulting to `DefTiDBLoadBindingTimeout` if `0`).
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.LoadBindingsFromStorage L2 (timeout_ms == 0 falls back to DefTiDBLoadBindingTimeout per Decision 4A)
    pub async fn load_bindings_from_storage(
        &self,
        sql_digest: &str,
        timeout_ms: u64,
    ) -> Result<Vec<Arc<SqlBindingEntry>>, Error> {
        let (entries, _) = self
            .load_bindings_from_storage_for_gen(
                self.bind_info_cache.generation(),
                sql_digest,
                timeout_ms,
            )
            .await?;
        Ok(entries)
    }

    // glue: generation-scoped singleflight loader so post-reload callers never inherit a pre-reload scan
    async fn load_bindings_from_storage_for_gen(
        &self,
        cache_gen: u64,
        sql_digest: &str,
        timeout_ms: u64,
    ) -> Result<(Vec<Arc<SqlBindingEntry>>, Option<i64>), Error> {
        if sql_digest.is_empty() {
            return Ok((Vec::new(), None));
        }
        let effective_ms = if timeout_ms == 0 {
            DefTiDBLoadBindingTimeout as u64
        } else {
            timeout_ms
        };
        let validator = self.resolve_binding_validator()?;
        let sf_key = (cache_gen, sql_digest.to_owned());
        let mut rx = {
            let mut map = self.bind_info_singleflight.lock();
            if let Some(existing) = map.get(&sf_key) {
                existing.clone()
            } else {
                let (tx, rx) = watch::channel(None);
                map.insert(sf_key.clone(), rx.clone());
                let store = Arc::clone(&self.store);
                let info_cache = Arc::clone(&self.info_cache);
                let policy = self.meta_read_policy();
                let loc = self.bind_info_time_zone_location();
                let sf = Arc::clone(&self.bind_info_singleflight);
                let digest_owned = sql_digest.to_owned();
                tokio::spawn(async move {
                    struct SfGuard {
                        sf: BindInfoSingleflight,
                        key: (u64, String),
                    }
                    impl Drop for SfGuard {
                        // glue: remove singleflight key when task finishes or is cancelled
                        fn drop(&mut self) {
                            self.sf.lock().remove(&self.key);
                        }
                    }
                    let _guard = SfGuard { sf, key: sf_key };
                    let res = load_bindings_from_storage_internal(
                        &store,
                        &info_cache,
                        &policy,
                        &loc,
                        &digest_owned,
                        validator,
                    )
                    .await
                    .map_err(|e| e.to_string());
                    let _ = tx.send(Some(res));
                });
                rx
            }
        };

        let wait_fut = async move {
            loop {
                if let Some(res) = rx.borrow_and_update().clone() {
                    return res.map_err(tidb_base::errors::new);
                }
                if rx.changed().await.is_err() {
                    return Err(tidb_base::errors::new(
                        "load bindings from storage cancelled",
                    ));
                }
            }
        };
        match tokio::time::timeout(Duration::from_millis(effective_ms), wait_fut).await {
            Ok(res) => res,
            Err(_) => Err(tidb_base::errors::new("load bindings from storage timeout")),
        }
    }

    /// Asynchronously preloads any LRU-evicted `sql_digest` bindings matching `fuzzy_digest`
    /// from storage into the exact [`FuzzyBindingCache`] instance that observed the miss
    /// (Decision 4A).
    ///
    /// Returns `Some("loading binding from storage takes ...")` when at least one evicted digest
    /// was fetched (so the caller appends the Go-compatible session warning), or `None` when
    /// nothing was missing from cache. Errors/timeouts are logged as warnings without failing the
    /// query. If a reload swaps in a new [`FuzzyBindingCache`] before the load completes, the
    /// stale rows are discarded rather than merged into the new cache.
    // go: pkg/bindinfo/binding_cache.go fuzzyBindingCache.loadFromStore L2 (async pre-resolution before sync compile per Decision 4A)
    pub async fn preload_evicted_bindings(
        &self,
        fuzzy_digest: &str,
        timeout_ms: u64,
    ) -> Option<String> {
        let current_schema_ver = self
            .info_cache
            .get_latest_uncounted()
            .map(|is| is.schema_meta_version());
        let (cache_gen, target_cache) = self.bind_info_cache.fuzzy_cache_with_gen();
        let missing =
            target_cache.missing_sql_digests_at_schema_version(fuzzy_digest, current_schema_ver);
        if missing.is_empty() {
            return None;
        }
        if target_cache.should_metric() {
            tidb_metrics::binding_cache_miss_inc();
        }
        let total_start = Instant::now();
        for sql_digest in missing {
            let start = Instant::now();
            match self
                .load_bindings_from_storage_for_gen(cache_gen, &sql_digest, timeout_ms)
                .await
            {
                Ok((bindings, validated_schema_ver)) => {
                    self.bind_info_cache
                        .merge_loaded_bindings_into_at_schema_version(
                            &target_cache,
                            &sql_digest,
                            bindings,
                            validated_schema_ver,
                        );
                }
                Err(err) => {
                    tidb_base::log_warn!(
                        "failed to load binding from storage",
                        "sqlDigest" => sql_digest.as_str(),
                        "error" => &err,
                        "duration" => start.elapsed(),
                    );
                }
            }
        }
        Some(format!(
            "loading binding from storage takes {:?}",
            total_start.elapsed()
        ))
    }

    /// Scans `mysql.user` at a fresh TSO snapshot and returns raw `(user, host, attribute)` rows
    /// for `INFORMATION_SCHEMA.USER_ATTRIBUTES` (`D12.13 SM4`).
    // glue: D12.13 SM4 fresh mysql.user snapshot scan replacing ExecRestrictedSQL
    pub async fn fetch_user_attributes(
        &self,
    ) -> Result<Vec<crate::user_attributes::UserAttributeRow>, Error> {
        let policy = self.meta_read_policy();
        crate::user_attributes::load_user_attributes(&self.store, &self.info_cache, &policy).await
    }

    /// Returns active runaway watches for `INFORMATION_SCHEMA.RUNAWAY_WATCHES`.
    ///
    /// When `RunawayManager` is initialized, performs an incremental sync
    /// (`UpdateNewAndDoneWatch`) — logging a warning and falling back to the cached watch list if
    /// sync fails (matching Go `setDataFromRunawayWatches`) — and returns its bounded TTL watch
    /// list (including any node-local auto-watched records under D1-A Option 1B). Otherwise falls
    /// back to a fresh direct KV snapshot scan of `mysql.tidb_runaway_watch`.
    // glue: serves INFORMATION_SCHEMA.RUNAWAY_WATCHES via RunawayManager (fallback direct KV scan)
    pub async fn fetch_runaway_watches(
        &self,
    ) -> Result<Vec<crate::runaway_watches::RunawayWatchRow>, Error> {
        if let Some(rm) = self.runaway_manager() {
            if let Err(err) = rm.update_new_and_done_watch().await {
                tidb_base::log_warn!(
                    "read runaway watch list",
                    "error" => &err,
                );
            }
            return Ok(rm
                .get_watch_list()
                .into_iter()
                .map(|r| r.to_watch_row())
                .collect());
        }
        let policy = self.meta_read_policy();
        crate::runaway_watches::load_runaway_watches(&self.store, &self.info_cache, &policy).await
    }

    /// Removes a node-local auto-watch entry by ID (`QUERY WATCH REMOVE <id>`, D1-A Option 1B).
    // glue: D15.2 Option 1B node-local QUERY WATCH REMOVE hook for SimpleExec
    pub fn remove_local_runaway_watch(&self, id: i64) -> Result<(), Error> {
        let Some(rm) = self.runaway_manager() else {
            return Err(tidb_base::errors::new(
                "no runaway watch with the specific ID",
            ));
        };
        rm.remove_local_watch(id)
    }

    /// Scans `mysql.analyze_jobs` at a fresh TSO snapshot and returns up to 30 latest analyze
    /// jobs ordered by `update_time DESC` for `INFORMATION_SCHEMA.ANALYZE_STATUS` (`D12.13 CSD3`).
    // glue: D12.13 CSD3 fresh mysql.analyze_jobs snapshot scan replacing ExecRestrictedSQL
    pub async fn fetch_analyze_jobs(
        &self,
    ) -> Result<Vec<crate::analyze_jobs::AnalyzeJobRow>, Error> {
        let policy = self.meta_read_policy();
        crate::analyze_jobs::load_analyze_jobs(&self.store, &self.info_cache, &policy).await
    }

    /// Scans `mysql.column_stats_usage` at a fresh TSO snapshot for `SHOW COLUMN_STATS_USAGE` (`D12.12 SHOW6b`).
    // glue: D12.12 SHOW6b fresh mysql.column_stats_usage snapshot scan replacing ExecRows
    pub async fn fetch_column_stats_usage(
        &self,
    ) -> Result<Vec<crate::column_stats_usage::ColumnStatsUsageRow>, Error> {
        let policy = self.meta_read_policy();
        crate::column_stats_usage::load_column_stats_usage(&self.store, &self.info_cache, &policy)
            .await
    }

    /// Loads `mysql.column_stats_usage` entries for `table_id` in UTC for `/stats/dump/*` (`D03.2` S3).
    // glue: Domain helper delegating to column_stats_usage::load_column_stats_usage_for_table
    pub async fn load_column_stats_usage_for_table(
        &self,
        table_id: i64,
    ) -> Result<
        std::collections::HashMap<
            tidb_model::TableItemID,
            tidb_statistics::json_dump::ColStatsTimeInfo,
        >,
        Error,
    > {
        let policy = self.meta_read_policy();
        crate::column_stats_usage::load_column_stats_usage_for_table(
            &self.store,
            &self.info_cache,
            &policy,
            table_id,
        )
        .await
    }

    /// Reads historical stats for `physical_id` at or before `snapshot` from
    /// `mysql.stats_meta_history` and `mysql.stats_history` (`D03.2` S3).
    // glue: Domain helper delegating to stats_history::table_historical_stats_to_json
    pub async fn table_historical_stats_to_json(
        &self,
        physical_id: i64,
        snapshot: u64,
    ) -> Result<Option<tidb_statistics::json_dump::JsonTable>, Error> {
        let policy = self.meta_read_policy();
        crate::stats_history::table_historical_stats_to_json(
            &self.store,
            &self.info_cache,
            &policy,
            physical_id,
            snapshot,
        )
        .await
    }

    /// Scans `mysql.user` and `mysql.global_priv` at a single fresh TSO snapshot for `SHOW CREATE USER` (`D12.12 SHOW6b`).
    // glue: D12.12 SHOW6b fresh mysql.user + mysql.global_priv snapshot read replacing ExecRestrictedSQL
    pub async fn fetch_show_create_user(
        &self,
        user: &str,
        host: &str,
    ) -> Result<Option<crate::user_attributes::ShowCreateUserRow>, Error> {
        let policy = self.meta_read_policy();
        crate::user_attributes::load_show_create_user(
            &self.store,
            &self.info_cache,
            &policy,
            user,
            host,
        )
        .await
    }

    /// Returns `(bindings_in_cache, bindings_in_table, mem_usage_bytes, mem_capacity_bytes)`
    /// for `SHOW BINDING_CACHE STATUS` (`D12.12 SHOW6b`, `D13.2 S1`).
    ///
    /// Mirrors Go `pkg/executor/show.go:384-412`: counts `bindings_in_table` directly from storage
    /// without reloading or overwriting the LRU cache, and reads cache size, memory usage, and
    /// capacity from [`Self::bind_info_cache`].
    // glue: D12.12 SHOW6b / D13.2 S1 binding cache status snapshot
    pub async fn fetch_binding_cache_status(&self) -> Result<(i64, i64, i64, i64), Error> {
        let policy = self.meta_read_policy();
        let bindings_in_table =
            count_enabled_bindings_in_storage(&self.store, &self.info_cache, &policy).await?;
        let bindings_in_cache = self.bind_info_cache.enabled_count() as i64;
        let mem_usage = self.bind_info_cache.get_mem_usage();
        let mem_capacity = self.bind_info_cache.get_mem_capacity();
        Ok((
            bindings_in_cache,
            bindings_in_table,
            mem_usage,
            mem_capacity,
        ))
    }

    /// Spawns the background `mysql.bind_info` worker loop on `handle`
    /// (`pkg/domain/domain.go` `Domain.LoadBindInfoLoop`).
    // go: Domain.LoadBindInfoLoop L2 (spawns globalBindHandleWorkerLoop on explicit control runtime)
    pub fn start_load_bind_info_loop(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        let mut slot = self.bind_info_loop_handle.lock();
        if slot.is_none() {
            let domain = Arc::clone(self);
            *slot = Some(handle.spawn(async move {
                domain.load_bind_info_loop().await;
            }));
        }
    }

    /// Background loop that periodically reloads `mysql.bind_info`, drains node-local invalid
    /// global bindings (`DropInvalidGlobalBinding`), and runs owner-gated `GCGlobalBinding` every
    /// `100 * bind_info_lease` (`D13.2 S4`, matching Go `Domain.globalBindHandleWorkerLoop`).
    // go: Domain.globalBindHandleWorkerLoop L2 (periodic mysql.bind_info reload, invalid-binding drop, owner-gated GC, and baseline capture)
    async fn load_bind_info_loop(self: Arc<Self>) {
        let mut exit_rx = self.exit_tx.subscribe();
        if *exit_rx.borrow() {
            return;
        }
        if let Err(err) = self.reload_bind_info().await {
            tidb_base::log_warn!(
                "mysql.bind_info reload failed",
                "error" => &err,
            );
        }
        let mut gc_tick: u64 = 0;
        loop {
            let Some(lease) = self.bind_info_lease() else {
                return;
            };
            if lease.is_zero() {
                return;
            }
            tokio::select! {
                _ = wait_watch_true(&mut exit_rx) => return,
                _ = tokio::time::sleep(lease) => {}
            }
            if *exit_rx.borrow() {
                return;
            }
            if self.bind_info_store().is_some() && !self.invalid_bindings.is_empty() {
                self.drop_invalid_global_binding().await;
            } else if let Err(err) = self.reload_bind_info().await {
                tidb_base::log_warn!(
                    "mysql.bind_info reload failed",
                    "error" => &err,
                );
            }
            gc_tick = gc_tick.wrapping_add(1);
            if gc_tick.is_multiple_of(100)
                && self.is_bindinfo_owner()
                && let Err(err) = self.gc_global_binding().await
            {
                tidb_base::log_warn!(
                    "gc global binding failed",
                    "error" => &err,
                );
            }
            if self.bind_info_store().is_some()
                && self
                    .get_global_var("tidb_capture_plan_baselines")
                    .ok()
                    .is_some_and(|v| tidb_sessionctx::variable::varsutil::tidb_opt_on(&v))
            {
                self.capture_baselines().await;
            }
        }
    }

    /// Returns whether the background stats updater has been started.
    // glue: Go Domain.StatsUpdating (classified X in D06.5 spec §1.2)
    pub fn stats_updating(&self) -> bool {
        self.stats_updating.load(Ordering::SeqCst)
    }

    /// Sets whether the background stats updater is active.
    // glue: Go Domain.SetStatsUpdating (classified X in D06.5 spec §1.2)
    pub fn set_stats_updating(&self, val: bool) {
        self.stats_updating.store(val, Ordering::SeqCst);
    }

    /// StatsHandle returns the statistic handle.
    // go: Domain.StatsHandle L1
    pub fn stats_handle(&self) -> Option<Arc<StatsHandle>> {
        self.stats_handle.read().clone()
    }

    /// Replaces the statistics handle attached to this domain (used by tests to inject a
    /// controlled `StatsStorageReader`).
    // glue: test/setup setter for Domain.statsHandle
    pub fn set_stats_handle(&self, handle: Option<Arc<StatsHandle>>) {
        if let Some(ref h) = handle {
            let quota =
                tidb_sessionctx::variable::tidb_vars::StatsCacheMemQuota.load(Ordering::SeqCst);
            h.stats_cache().set_stats_cache_capacity(quota);
        }
        *self.stats_handle.write() = handle;
    }

    /// CreateStatsHandle creates and stores a read-only statistics handle backed by direct KV snapshots.
    // go: Domain.CreateStatsHandle L2 (constructs read-only Handle over DomainStatsStorageReader + InfoCache + SysVarCache instead of SysSessionPool/DDLNotifier)
    pub fn create_stats_handle(&self) -> Result<(), Error> {
        let lease = self.stats_lease().unwrap_or(Duration::ZERO);
        let reader = Arc::new(DomainStatsStorageReader::new(
            Arc::clone(&self.store),
            Arc::clone(&self.info_cache),
            self.meta_read_policy(),
        ));
        let info_cache = Arc::clone(&self.info_cache);
        let is_provider: InfoSchemaProvider = Arc::new(move || info_cache.get_latest());
        let h = new_handle(lease, reader, Some(is_provider))?;
        let sys_var_cache = self.sys_var_cache();
        let skip_provider: SkipColumnTypesProvider = Arc::new(move || {
            if sys_var_cache.needs_rebuild() {
                return Ok(std::collections::BTreeSet::new());
            }
            let val = sys_var_cache
                .global_var(TiDBAnalyzeSkipColumnTypes)
                .unwrap_or_default();
            Ok(parse_analyze_skip_column_types(&val))
        });
        h.set_skip_column_types_provider(Some(skip_provider));
        let quota = tidb_sessionctx::variable::tidb_vars::StatsCacheMemQuota.load(Ordering::SeqCst);
        h.stats_cache().set_stats_cache_capacity(quota);
        h.start_worker();
        *self.stats_handle.write() = Some(h);
        Ok(())
    }

    /// LoadAndUpdateStatsLoop starts the statistics updater loops and sync-load sub-workers on `handle`.
    // go: Domain.LoadAndUpdateStatsLoop L2 (spawns read-only stats loops and SubLoadWorkers on ControlRuntime without internal SQL sessions)
    pub fn load_and_update_stats_loop(
        self: &Arc<Self>,
        handle: &tokio::runtime::Handle,
    ) -> Result<(), Error> {
        self.update_table_stats_loop(handle)?;
        let cfg_concurrency = config::get_global_config()
            .performance
            .stats_load_concurrency;
        let worker_count = if cfg_concurrency == 0 {
            get_sync_load_concurrency_by_cpu()
        } else if cfg_concurrency < 0 {
            0
        } else {
            cfg_concurrency as usize
        };
        self.start_load_stats_sub_workers(worker_count, handle);
        Ok(())
    }

    /// UpdateTableStatsLoop creates the stats handle and spawns `loadStatsWorker` and `asyncLoadHistogram`
    /// on `handle` (read-only node: no stats owner election, delta dump, GC, or auto-analyze workers).
    // go: Domain.UpdateTableStatsLoop L2 (read-only node spawns only loadStatsWorker and asyncLoadHistogram; omits statsOwner election and write-path workers per N11 §4.1)
    pub fn update_table_stats_loop(
        self: &Arc<Self>,
        handle: &tokio::runtime::Handle,
    ) -> Result<(), Error> {
        // log-skip: pkg/domain/domain.go:2545 statsOwner election is not ported (read-only node)
        self.create_stats_handle()?;
        let Some(lease) = self.stats_lease() else {
            // Disabled (matching Go negative statsLease in test/br mode).
            return Ok(());
        };
        {
            let domain = Arc::clone(self);
            let h = handle.spawn(async move {
                domain.load_stats_worker().await;
            });
            self.stats_loop_handles.lock().push(h);
        }
        if lease.is_zero() {
            return Ok(());
        }
        self.set_stats_updating(true);
        {
            let domain = Arc::clone(self);
            let h = handle.spawn(async move {
                domain.async_load_histogram().await;
            });
            self.stats_loop_handles.lock().push(h);
        }
        Ok(())
    }

    /// StartLoadStatsSubWorkers starts `worker_count` concurrent sync-load workers on `handle`.
    // go: Domain.StartLoadStatsSubWorkers L2 (spawns async SubLoadWorker tasks on ControlRuntime instead of goroutines with SQL sessions)
    pub fn start_load_stats_sub_workers(
        self: &Arc<Self>,
        worker_count: usize,
        handle: &tokio::runtime::Handle,
    ) {
        let Some(stats_handle) = self.stats_handle() else {
            return;
        };
        for _ in 0..worker_count {
            let h = Arc::clone(&stats_handle);
            let exit_rx = self.exit_tx.subscribe();
            let jh = handle.spawn(async move {
                h.sub_load_worker(exit_rx).await;
            });
            self.stats_loop_handles.lock().push(jh);
        }
        tidb_base::log_info!(
            "start load stats sub workers",
            "worker count" => worker_count,
        );
    }

    /// initStats initializes the statistics cache (lite or full per `performance.lite-init-stats`).
    // go: Domain.initStats L2 (uses catch_unwind_future + drop guard for InitStatsDone instead of Go defer recover/close)
    pub async fn init_stats(&self) {
        let Some(stats_handle) = self.stats_handle() else {
            return;
        };
        struct InitStatsDoneGuard(Arc<StatsHandle>);
        impl Drop for InitStatsDoneGuard {
            // glue: Go `defer close(statsHandle.InitStatsDone)`
            fn drop(&mut self) {
                self.0.mark_init_stats_done();
            }
        }
        let _done_guard = InitStatsDoneGuard(Arc::clone(&stats_handle));

        let res = catch_unwind_future(AssertUnwindSafe(async {
            let t = Instant::now();
            let lite_init_stats = config::get_global_config().performance.lite_init_stats;
            store_init_stats_percentage(0.0);
            let err = if lite_init_stats {
                stats_handle.init_stats_lite().await
            } else {
                match self.info_schema() {
                    Some(is) => stats_handle.init_stats(&is).await,
                    None => Err(tidb_base::errors::new("infoschema is not initialized")),
                }
            };
            store_init_stats_percentage(100.0);
            let duration = t.elapsed();
            match err {
                Err(err) => {
                    tidb_base::log_error!(
                        "Init stats failed",
                        "category" => "stats",
                        "isLiteInitStats" => lite_init_stats,
                        "duration" => duration,
                        "error" => &err,
                    );
                }
                Ok(()) => {
                    tidb_base::log_info!(
                        "Init stats succeed",
                        "category" => "stats",
                        "isLiteInitStats" => lite_init_stats,
                        "duration" => duration,
                    );
                }
            }
        }))
        .await;

        if let Err((payload, bt)) = res {
            let r = panic_payload_log_value(&payload);
            let stack = bt.unwrap_or_default();
            tidb_base::log_error!(
                "panic when initiating stats",
                "r" => r,
                "stack" => stack.as_str(),
            );
        }
    }

    /// loadStatsWorker initializes stats and periodically runs incremental `StatsHandle.Update`.
    // go: Domain.loadStatsWorker L2 (async ControlRuntime ticker loop with watch exit signal and panic recovery)
    async fn load_stats_worker(&self) {
        struct LoadStatsExitGuard;
        impl Drop for LoadStatsExitGuard {
            // glue: Go defer log in Domain.loadStatsWorker
            fn drop(&mut self) {
                tidb_base::log_info!("loadStatsWorker exited.");
            }
        }
        let _exit_guard = LoadStatsExitGuard;

        let res = catch_unwind_future(AssertUnwindSafe(async {
            let mut lease = self.stats_lease().unwrap_or(Duration::ZERO);
            if lease.is_zero() {
                lease = DEFAULT_STATS_LEASE;
            }
            let mut exit_rx = self.exit_tx.subscribe();
            if *exit_rx.borrow() {
                return;
            }
            self.init_stats().await;
            let Some(stats_handle) = self.stats_handle() else {
                return;
            };
            let mut ticker = tokio::time::interval(lease);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // skip immediate tick to match Go time.NewTicker
            loop {
                tokio::select! {
                    biased;
                    _ = wait_watch_true(&mut exit_rx) => return,
                    _ = ticker.tick() => {
                        if let Some(is) = self.info_schema()
                            && let Err(err) = stats_handle.update(&is).await
                        {
                            tidb_base::log_warn!("update stats info failed", "error" => &err);
                        }
                    }
                }
            }
        }))
        .await;

        if let Err((payload, bt)) = res {
            let r = panic_payload_log_value(&payload);
            let stack = bt.unwrap_or_default();
            tidb_base::log_error!(
                "panic in the recoverable goroutine",
                "r" => r,
                "funcInfo" => "loadStatsWorker",
                "stack" => stack.as_str(),
            );
        }
    }

    /// asyncLoadHistogram periodically drains `AsyncLoadHistogramNeededItems` after `initStats` completes.
    // go: Domain.asyncLoadHistogram L2 (async ControlRuntime ticker loop awaiting InitStatsDone watch channel)
    async fn async_load_histogram(&self) {
        struct AsyncLoadExitGuard;
        impl Drop for AsyncLoadExitGuard {
            // glue: Go defer log in Domain.asyncLoadHistogram
            fn drop(&mut self) {
                tidb_base::log_info!("asyncLoadStats exited.");
            }
        }
        let _exit_guard = AsyncLoadExitGuard;

        let res = catch_unwind_future(AssertUnwindSafe(async {
            let mut lease = self.stats_lease().unwrap_or(Duration::ZERO);
            if lease.is_zero() {
                lease = DEFAULT_STATS_LEASE;
            }
            let Some(stats_handle) = self.stats_handle() else {
                return;
            };
            let mut exit_rx = self.exit_tx.subscribe();
            tokio::select! {
                biased;
                _ = wait_watch_true(&mut exit_rx) => return,
                _ = stats_handle.wait_init_stats_done() => {}
            }
            let mut ticker = tokio::time::interval(lease);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // skip immediate tick to match Go time.NewTicker
            loop {
                tokio::select! {
                    biased;
                    _ = wait_watch_true(&mut exit_rx) => return,
                    _ = ticker.tick() => {
                        if let Some(is) = self.info_schema()
                            && let Err(err) = stats_handle.load_needed_histograms(&is).await
                            && statslogutil::stats_err_verbose_sample_logger().should_emit(
                                tidb_base::structured_log::LogLevel::Warn,
                                "Load histograms failed",
                            )
                        {
                            tidb_base::log_err_verbose!(
                                tidb_base::structured_log::LogLevel::Warn,
                                "Load histograms failed",
                                "category" => "stats",
                                "error" => &err,
                            );
                        }
                    }
                }
            }
        }))
        .await;

        if let Err((payload, bt)) = res {
            let r = panic_payload_log_value(&payload);
            let stack = bt.unwrap_or_default();
            tidb_base::log_error!(
                "panic in the recoverable goroutine",
                "r" => r,
                "funcInfo" => "asyncLoadStats",
                "stack" => stack.as_str(),
            );
        }
    }

    /// Returns `(owner_id, owner_address, self_id)` for `ADMIN SHOW DDL` (`D12.12 Slice 4`).
    // glue: D12.12 ADMIN SHOW DDL owner info lookup via Domain::info_syncer or global InfoSyncer
    pub async fn fetch_ddl_owner_info(&self) -> Result<(String, String, String), Error> {
        if let Some(info) = self.info_syncer() {
            return info.fetch_ddl_owner_info().await;
        }
        let info = crate::infosync::get_global_info_syncer()?;
        info.fetch_ddl_owner_info().await
    }

    /// `InfoSyncer` returns the attached [`InfoSyncer`], if any.
    // go: Domain.InfoSyncer L1
    pub fn info_syncer(&self) -> Option<Arc<InfoSyncer>> {
        self.info.read().as_ref().map(Arc::clone)
    }

    /// Attaches an [`InfoSyncer`] to this [`Domain`] (used by tests without full cluster init).
    // glue: attach InfoSyncer handle for unit/session tests
    pub fn set_info_syncer(&self, info: Arc<InfoSyncer>) {
        *self.info.write() = Some(info);
    }

    /// `SetOnClose` registers a callback invoked once when [`Domain::close`] finishes.
    // go: Domain.SetOnClose L1
    pub fn set_on_close(&self, on_close: impl FnOnce() + Send + Sync + 'static) {
        *self.on_close.lock() = Some(Box::new(on_close));
    }

    /// Synchronizes `server_id` and `is_lost_connection_to_pd` from the active cluster lease keeper.
    // glue: sync server_id and PD loss flag when ServerIdLease reconnects or loses connectivity
    pub fn sync_server_id(&self, id: u64, lost_pd: bool) {
        self.server_id.store(id, Ordering::SeqCst);
        self.is_lost_connection_to_pd
            .store(u32::from(lost_pd), Ordering::SeqCst);
    }

    /// Returns the node's acquired server ID (`0` before initialization or on failure).
    // go: Domain.ServerID L1
    pub fn server_id(&self) -> u64 {
        self.server_id.load(Ordering::SeqCst)
    }

    /// Returns whether `/tidb/server_id` acquisition reported lost PD connectivity.
    // go: Domain.IsLostConnectionToPD L1
    pub fn is_lost_connection_to_pd(&self) -> bool {
        self.is_lost_connection_to_pd.load(Ordering::SeqCst) != 0
    }

    /// Wires the live cluster privilege [`Handle`](tidb_privilege::Handle) into this [`Domain`].
    // glue: wire PrivilegeSync Handle into Domain
    pub fn set_privilege_handle(&self, handle: Arc<tidb_privilege::Handle>) {
        *self.privilege_handle.write() = Some(handle);
    }

    /// Returns the domain's privilege [`Handle`](tidb_privilege::Handle), if initialized.
    // go: Domain.PrivilegeHandle L1
    pub fn privilege_handle(&self) -> Option<Arc<tidb_privilege::Handle>> {
        self.privilege_handle.read().as_ref().map(Arc::clone)
    }

    /// Wires connection ID allocation/release callbacks (e.g. from `ServerSessionManager`).
    // glue: N0 inversion hook wiring ServerSessionManager ConnIdAllocator into Domain
    pub fn set_conn_id_hooks(&self, next: NextConnIdFn, release: ReleaseConnIdFn) {
        *self.conn_id_next.write() = Some(next);
        *self.conn_id_release.write() = Some(release);
    }

    /// Returns the next connection ID from the wired allocator (or a monotonic fallback counter
    /// matching `SimpleAllocator` when no external allocator is attached).
    // go: Domain.NextConnID L2 (delegates to wired ServerSessionManager allocator or monotonic fallback)
    pub fn next_conn_id(&self) -> u64 {
        if let Some(next_fn) = self.conn_id_next.read().as_ref().map(Arc::clone) {
            return next_fn();
        }
        self.fallback_conn_id
            .fetch_add(1, Ordering::SeqCst)
            .wrapping_add(1)
    }

    /// Releases a previously allocated connection ID back to the wired allocator.
    // go: Domain.ReleaseConnID L2 (delegates to wired ServerSessionManager allocator)
    pub fn release_conn_id(&self, conn_id: u64) {
        if let Some(release_fn) = self.conn_id_release.read().as_ref().map(Arc::clone) {
            release_fn(conn_id);
        }
    }

    /// Returns the node-local internal system process tracker (`pkg/domain/domain.go:1856-1858`).
    // go: Domain.SysProcTracker L1
    pub fn sys_proc_tracker(&self) -> Arc<SysProcesses> {
        Arc::clone(&self.sys_processes)
    }

    /// Attaches an explicit etcd backend to this domain and updates its `AUTO_ID_CACHE = 1`
    /// [`tidb_infoschema::autoid::ClientDiscover`] accordingly.
    // glue: etcd backend setter for Domain::etcd_client / Domain::get_etcd_client / autoid ClientDiscover
    pub fn set_etcd_backend(&self, etcd: Option<Arc<dyn crate::infosync::EtcdBackend>>) {
        let client_discover = etcd.as_ref().map(|eb| {
            let discover: Arc<dyn tidb_infoschema::autoid::AutoIDLeaderDiscover> =
                Arc::new(EtcdBackendAutoIDDiscover {
                    backend: Arc::clone(eb),
                    ctrl_handle: Arc::clone(&self.ctrl_handle),
                });
            let dialer: Arc<dyn tidb_infoschema::autoid::AutoIDRpcDialer> = Arc::new(
                tidb_store::autoid_client::TonicAutoIDDialer::new()
                    .with_ctrl_handle(Arc::clone(&self.ctrl_handle)),
            );
            Arc::new(tidb_infoschema::autoid::new_client_discover(
                discover, dialer,
            ))
        });
        *self.etcd_backend.write() = etcd;
        *self.auto_id_client.write() = client_discover;
    }

    /// Installs or clears the explicit etcd client backend on this domain.
    // glue: explicit etcd backend setter for Domain::start_cluster_on
    pub fn set_etcd_client(&self, backend: Option<Arc<dyn crate::infosync::EtcdBackend>>) {
        self.set_etcd_backend(backend);
    }

    /// Returns the domain's `AUTO_ID_CACHE = 1` [`tidb_infoschema::autoid::ClientDiscover`], if
    /// an etcd backend (or test override) has been attached.
    // glue: accessor for Domain's autoid ClientDiscover
    pub fn auto_id_client(&self) -> Option<Arc<tidb_infoschema::autoid::ClientDiscover>> {
        self.auto_id_client.read().as_ref().map(Arc::clone)
    }

    /// Explicitly installs or clears the domain's `AUTO_ID_CACHE = 1`
    /// [`tidb_infoschema::autoid::ClientDiscover`] (useful for tests).
    // glue: setter for Domain's autoid ClientDiscover
    pub fn set_auto_id_client(&self, client: Option<Arc<tidb_infoschema::autoid::ClientDiscover>>) {
        *self.auto_id_client.write() = client;
    }

    /// Returns the domain's etcd client backend (`pkg/domain/domain.go:282-284`).
    // go: Domain.EtcdClient L2 (returns Arc<dyn EtcdBackend> from explicit slot or InfoSyncer)
    pub fn etcd_client(&self) -> Option<Arc<dyn crate::infosync::EtcdBackend>> {
        if let Some(cli) = self.etcd_backend.read().as_ref() {
            return Some(Arc::clone(cli));
        }
        self.info_syncer().and_then(|info| info.etcd_backend())
    }

    /// Returns the domain's etcd client backend (`pkg/domain/domain.go:1866-1868`).
    // go: Domain.GetEtcdClient L2 (returns Arc<dyn EtcdBackend> from explicit slot or InfoSyncer)
    pub fn get_etcd_client(&self) -> Option<Arc<dyn crate::infosync::EtcdBackend>> {
        self.etcd_client()
    }

    /// Returns the underlying PD diagnostic client interface if backed by a PD-connected store
    /// (`pkg/domain/domain.go:1876-1881`).
    // go: Domain.GetPDClient L2 (returns Storage::diag_storage read-only PD client handle)
    pub fn get_pd_client(&self) -> Option<&dyn tidb_kv::diag::DiagStorage> {
        self.store.diag_storage()
    }

    /// Returns a read-only PD HTTP helper client if backed by a PD-connected store
    /// (`pkg/domain/domain.go:1884-1889`).
    // go: Domain.GetPDHTTPClient L2 (returns PdHttpHelperClient over Storage::diag_storage)
    pub fn get_pd_http_client(&self) -> Option<tidb_store::driver::helper::PdHttpHelperClient<'_>> {
        self.store
            .diag_storage()
            .map(tidb_store::driver::helper::PdHttpHelperClient::from_diag)
    }

    /// Attaches the expensive-query watchdog handle (type-erased to satisfy N0 crate layering).
    // glue: N0 inversion setter for Domain.expensive_query_handle
    pub fn set_expensive_query_handle(&self, handle: Arc<dyn std::any::Any + Send + Sync>) {
        *self.expensive_query_handle.write() = Some(handle);
    }

    /// Returns the expensive-query watchdog handle (`pkg/domain/domain.go:2993-2995`).
    // go: Domain.ExpensiveQueryHandle L2 (type-erased Arc<dyn Any + Send + Sync> to satisfy N0 rank 12 < tidb-session rank 14)
    pub fn expensive_query_handle(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        self.expensive_query_handle.read().as_ref().map(Arc::clone)
    }

    /// Attaches the memory-usage-alarm watchdog handle (type-erased to satisfy N0 crate layering).
    // glue: N0 inversion setter for Domain.memory_usage_alarm_handle
    pub fn set_memory_usage_alarm_handle(&self, handle: Arc<dyn std::any::Any + Send + Sync>) {
        *self.memory_usage_alarm_handle.write() = Some(handle);
    }

    /// Returns the memory-usage-alarm watchdog handle (`pkg/domain/domain.go:2998-3000`).
    // go: Domain.MemoryUsageAlarmHandle L2 (type-erased Arc<dyn Any + Send + Sync> to satisfy N0 rank 12 < tidb-session rank 14)
    pub fn memory_usage_alarm_handle(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        self.memory_usage_alarm_handle
            .read()
            .as_ref()
            .map(Arc::clone)
    }

    /// Attaches the server-memory-limit watchdog handle (type-erased to satisfy N0 crate layering).
    // glue: N0 inversion setter for Domain.server_memory_limit_handle
    pub fn set_server_memory_limit_handle(&self, handle: Arc<dyn std::any::Any + Send + Sync>) {
        *self.server_memory_limit_handle.write() = Some(handle);
    }

    /// Returns the server-memory-limit watchdog handle (`pkg/domain/domain.go:3003-3005`).
    // go: Domain.ServerMemoryLimitHandle L2 (type-erased Arc<dyn Any + Send + Sync> to satisfy N0 rank 12 < tidb-session rank 14)
    pub fn server_memory_limit_handle(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        self.server_memory_limit_handle
            .read()
            .as_ref()
            .map(Arc::clone)
    }

    /// Wires a shared [`SysVarCache`] into this [`Domain`].
    // glue: shared SysVarCache wiring from SysVarSync
    pub fn set_sys_var_cache(&self, cache: Arc<SysVarCache>) {
        *self.sys_var_cache.write() = cache;
    }

    /// Returns the domain's [`SysVarCache`].
    // glue: shared SysVarCache accessor
    pub fn sys_var_cache(&self) -> Arc<SysVarCache> {
        Arc::clone(&self.sys_var_cache.read())
    }

    /// Wires a shared `mysql.tidb` snapshot map into this [`Domain`].
    // glue: shared mysql.tidb snapshot wiring from SysVarSync
    pub fn set_tidb_table(&self, table: Arc<RwLock<HashMap<String, String>>>) {
        *self.tidb_table.write() = table;
    }

    /// Returns the domain's `mysql.tidb` snapshot map.
    // glue: shared mysql.tidb snapshot accessor
    pub fn tidb_table(&self) -> Arc<RwLock<HashMap<String, String>>> {
        Arc::clone(&self.tidb_table.read())
    }

    /// Reads a key from the domain's synced `mysql.tidb` snapshot, returning an empty-result
    /// error when absent so `varsutil` falls back to its default.
    // glue: mysql.tidb snapshot lookup on Domain
    pub fn get_tidb_table_value(&self, name: &str) -> Result<String, Error> {
        let table = self.tidb_table();
        if let Some(val) = table.read().get(name).cloned() {
            return Ok(val);
        }
        Err(tidb_base::errors::new("empty result"))
    }

    /// `GetSessionCache` gets a copy of the session sysvar cache.
    // go: pkg/domain/sysvar_cache.go Domain.GetSessionCache L2 (delegates to shared SysVarCache without blocking TiKV rebuild on a session)
    pub fn get_session_cache(&self) -> Result<HashMap<String, String>, Error> {
        let cache = self.sys_var_cache();
        if cache.needs_rebuild() {
            return Err(tidb_base::errors::new(
                "the global variables of the cluster are not loaded yet (mysql.global_variables)",
            ));
        }
        Ok(cache.session_cache())
    }

    /// `GetGlobalVar` gets an individual global var from the sysvar cache.
    // go: pkg/domain/sysvar_cache.go Domain.GetGlobalVar L2 (delegates to shared SysVarCache without blocking TiKV rebuild on a session)
    pub fn get_global_var(&self, name: &str) -> Result<String, Error> {
        // log-skip: pkg/domain/sysvar_cache.go:81 emitted by delegated SysVarCache::global_var in crates/systable/src/sysvar_cache.rs
        let cache = self.sys_var_cache();
        if cache.needs_rebuild() {
            return Err(tidb_base::errors::new(
                "the global variables of the cluster are not loaded yet (mysql.global_variables)",
            ));
        }
        cache.global_var(name)
    }

    // glue: mutually exclusive InfoSyncer restart helper for info_syncer_keeper
    async fn restart_info_syncer_from_keeper(&self, info: &InfoSyncer, only_if_done: bool) {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        if self.is_node_refused()
            || (self.schema_syncer().is_some() && self.sessions_intentionally_revoked())
        {
            return;
        }
        let res = if only_if_done {
            info.restart_if_done().await
        } else {
            info.restart().await
        };
        if let Err(err) = res {
            tidb_base::log_error!("server info syncer restart failed", "error" => &err);
            tokio::task::yield_now().await;
        } else if !only_if_done {
            tidb_base::log_info!("server info syncer restarted");
        }
        if self.is_node_refused() {
            self.revoke_sessions_for_refusal_locked(true).await;
        }
    }

    /// Background keeper reporting `minstartts` and restarting the `InfoSyncer` etcd session.
    // go: Domain.infoSyncerKeeper L1
    pub async fn info_syncer_keeper(&self) {
        if let Some(info) = self.info_syncer() {
            let interval = *self.min_start_ts_interval.read();
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            let mut exit_rx = self.exit_tx.subscribe();
            loop {
                if *exit_rx.borrow_and_update() {
                    break;
                }
                let was_refused = self.is_node_refused();
                let mut waiting_for_domain_recovery = false;
                let mut restart_err = false;
                if was_refused {
                    self.revoke_sessions_for_refusal().await;
                } else if *info.done().borrow() {
                    if self.schema_syncer().is_none() {
                        self.recover_sessions_after_refusal(None).await;
                    }
                    if self.schema_syncer().is_some() && self.sessions_intentionally_revoked() {
                        // Unify re-registration through `recover_sessions_after_refusal` / stall
                        // recovery so `/tidb/server/info` is never republished ahead of
                        // `/tidb/ddl/all_schema_versions/<ddl_id>`.
                        waiting_for_domain_recovery = true;
                    } else if *info.done().borrow() && !self.is_node_refused() {
                        self.restart_info_syncer_from_keeper(&info, true).await;
                        restart_err = *info.done().borrow() && !self.is_node_refused();
                    }
                }
                let recovered = self.upgrade_guard.notified_recovered();
                tokio::pin!(recovered);
                recovered.as_mut().enable();
                let refused_notified = self.upgrade_guard.notified_refusal();
                tokio::pin!(refused_notified);
                refused_notified.as_mut().enable();
                let sessions_recovered = self.sessions_recovered_notify.notified();
                tokio::pin!(sessions_recovered);
                sessions_recovered.as_mut().enable();

                let refused = self.is_node_refused();
                if refused != was_refused {
                    continue;
                }
                let now_waiting_recovery = !refused
                    && self.schema_syncer().is_some()
                    && self.sessions_intentionally_revoked();
                if waiting_for_domain_recovery && !now_waiting_recovery {
                    continue;
                }
                waiting_for_domain_recovery = now_waiting_recovery;
                let mut done_rx = info.done();
                tokio::select! {
                    biased;
                    _ = wait_watch_true(&mut exit_rx) => {
                        break;
                    }
                    _ = ticker.tick() => {
                        if !self.is_node_refused()
                            && !self.sessions_intentionally_revoked()
                        {
                            info.report_min_start_ts(self.store.as_ref()).await;
                            if Self::should_run_throttled(&self.last_l1_peer_check, self.schema_lease)
                            {
                                let _ = info.get_all_server_info().await;
                            }
                        }
                    }
                    _ = &mut refused_notified => {
                        continue;
                    }
                    _ = &mut recovered => {
                        continue;
                    }
                    _ = &mut sessions_recovered, if waiting_for_domain_recovery => {
                        continue;
                    }
                    _ = async {
                        if refused {
                            std::future::pending::<()>().await;
                        } else if waiting_for_domain_recovery || restart_err {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        } else {
                            wait_watch_true(&mut done_rx).await;
                        }
                    } => {
                        if !self.is_node_refused()
                            && !(self.schema_syncer().is_some()
                                && self.sessions_intentionally_revoked())
                        {
                            tidb_base::log_info!("server info syncer need to restart");
                            self.restart_info_syncer_from_keeper(&info, false).await;
                        }
                    }
                }
            }
        }
        tidb_base::log_info!("infoSyncerKeeper exited.");
    }

    /// Background keeper refreshing `/topology/tidb` TTL and restarting its etcd session.
    // go: Domain.topologySyncerKeeper L1
    pub async fn topology_syncer_keeper(&self) {
        if let Some(info) = self.info_syncer() {
            let mut ticker = tokio::time::interval(TopologyTimeToRefresh);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            let mut exit_rx = self.exit_tx.subscribe();
            loop {
                let mut done_rx = info.topology_done();
                tokio::select! {
                    biased;
                    _ = wait_watch_true(&mut exit_rx) => {
                        break;
                    }
                    _ = ticker.tick() => {
                        if let Err(err) = info.store_topology_info().await {
                            tidb_base::log_error!("refresh topology in loop failed", "error" => &err);
                        }
                    }
                    _ = wait_watch_true(&mut done_rx) => {
                        tidb_base::log_info!("server topology syncer need to restart");
                        if let Err(err) = info.restart_topology().await {
                            tidb_base::log_error!("server topology syncer restart failed", "error" => &err);
                            tokio::task::yield_now().await;
                        } else {
                            tidb_base::log_info!("server topology syncer restarted");
                        }
                    }
                }
            }
        }
        tidb_base::log_info!("topologySyncerKeeper exited.");
    }

    /// Lightweight L4 recovery probe for `mysql.tidb_mdl_info` at a fresh TSO (D06.5 §2.4 & §2.5).
    // glue: D06.5 Part 2d/2e lightweight MDL systable probe before strict full reload
    async fn probe_mdl_schema_only(&self) -> Result<(), Error> {
        let Some(is) = self.info_schema() else {
            return Ok(());
        };
        let Some(mysql_db) = is.schema_by_name(&CIStr::new("mysql")) else {
            return Ok(());
        };
        let policy = self.meta_read_policy();
        let mut exit_rx = self.exit_tx.subscribe();
        let resident_mdl = is
            .table_by_name_resident(&CIStr::new("mysql"), &CIStr::new("tidb_mdl_info"))
            .ok()
            .flatten();

        policy
            .retry_budgeted(
                self.schema_lease,
                Some(&mut exit_rx),
                MetaReadPolicy::is_retryable_meta_error,
                || async {
                    let ver = self
                        .store
                        .current_version(tidb_kv::txn_scope_var::GlobalTxnScope)
                        .await?;
                    let m = self.meta_reader_at(ver.ver, MetaReadTier::Probe, true);
                    if let Some(tbl) = &resident_mdl {
                        return match m.get_table(mysql_db.id, tbl.meta().id).await {
                            (Some(fresh), Ok(())) => validate_core_systable_schema(&fresh),
                            (None, Ok(())) => Err(incompatible_systable_err(
                                "mysql",
                                "tidb_mdl_info",
                                None,
                                "table metadata missing during MDL recovery probe",
                            )),
                            (_, Err(err)) => {
                                if meta::ErrDBNotExists.equal(&err) {
                                    return validate_core_systable_schema(tbl.meta());
                                }
                                Err(err)
                            }
                        };
                    }
                    let scan = m.scan_db_tables_strict(mysql_db.id, "mysql", true).await?;
                    if let Some(inc) = scan
                        .incompatible
                        .into_iter()
                        .find(|inc| inc.table_name.l == "tidb_mdl_info")
                    {
                        return Err(inc.error);
                    }
                    let Some(mdl_tbl) = scan
                        .extra_checked_tables
                        .iter()
                        .find(|t| t.name.l == "tidb_mdl_info")
                    else {
                        return Err(incompatible_systable_err(
                            "mysql",
                            "tidb_mdl_info",
                            None,
                            "table metadata missing during MDL recovery probe",
                        ));
                    };
                    validate_core_systable_schema(mdl_tbl)
                },
            )
            .await
    }

    /// Refreshes `mdl_check_table_info` from `mysql.tidb_mdl_info` using `min_job_id_refresher`
    /// and the current loaded schema version.
    // go: Domain.refreshMDLCheckTableInfo L2 (read-only tidb-tablecodec scan; no sysSessionPool)
    pub async fn refresh_mdl_check_table_info(&self) {
        // log-skip: pkg/domain/domain.go:1023 no sysSessionPool (read-only tidb-tablecodec scan)
        let Some(is) = self.info_schema() else {
            return;
        };
        let domain_schema_ver = is.schema_meta_version();
        let min_job_id = self.min_job_id_refresher.get_curr_min_job_id();
        let policy = self.meta_read_policy();
        match read_mdl_check_table_info(
            self.store.as_ref(),
            is.as_ref(),
            min_job_id,
            domain_schema_ver,
            &policy,
        )
        .await
        {
            Err(err) => {
                tidb_base::log_warn!("get mdl info from tidb_mdl_info failed", "error" => &err);
                if !tidb_infoschema::error::ErrTableNotExists.equal(&err)
                    && let Some(sys_err) = classify_systable_error("mysql", "tidb_mdl_info", &err)
                {
                    let (tid, tver) = is
                        .table_by_name_resident(&CIStr::new("mysql"), &CIStr::new("tidb_mdl_info"))
                        .ok()
                        .flatten()
                        .map_or((0, 0), |t| (t.meta().id, t.meta().version));
                    self.upgrade_guard.trigger_systable_refusal_error(
                        SystableSource::Mdl,
                        Some("tidb_mdl_info"),
                        tid,
                        tver,
                        &sys_err,
                    );
                }
            }
            Ok(fresh) => {
                let mut tbl_info = self.mdl_check_table_info.lock();
                *tbl_info = fresh;
            }
        }
    }

    /// Periodically checks pending MDL jobs against running transactions and coexisting PoC
    /// consumers, reporting ready job versions to etcd (`PutKVToEtcdMono`, no lease).
    // go: Domain.mdlCheckLoop L2 (enforces SessionManager + dual-stack PoC consumer parity)
    pub async fn mdl_check_loop(&self) {
        let Some(rx) = self.mdl_check_rx.lock().take() else {
            return;
        };
        let mut rx_guard = RestoreMdlRx {
            slot: &self.mdl_check_rx,
            rx: Some(rx),
        };
        let look_duration = (*self.mdl_check_duration.read()).max(Duration::from_millis(1));
        let mut ticker = tokio::time::interval(look_duration);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Skip tokio::time::interval's immediate first tick to match Go's time.Tick.
        ticker.tick().await;

        let mut exit_rx = self.exit_tx.subscribe();
        let mut save_max_schema_version: i64 = 0;
        let mut job_need_to_sync = false;
        let mut job_cache: HashMap<i64, i64> = HashMap::with_capacity(MDL_JOB_CACHE_LIMIT);

        loop {
            let recovered = self.upgrade_guard.notified_recovered();
            tokio::pin!(recovered);
            recovered.as_mut().enable();
            let sessions_recovered = self.sessions_recovered_notify.notified();
            tokio::pin!(sessions_recovered);
            sessions_recovered.as_mut().enable();
            let refused_or_revoked =
                self.is_node_refused() || self.sessions_intentionally_revoked();

            let rx = rx_guard.rx.as_mut().expect("mdl_check_rx held by loop");
            tokio::select! {
                biased;
                _ = wait_watch_true(&mut exit_rx) => {
                    return;
                }
                maybe = rx.recv() => {
                    if maybe.is_none() {
                        return;
                    }
                }
                _ = &mut recovered, if refused_or_revoked => {}
                _ = &mut sessions_recovered, if refused_or_revoked => {}
                _ = ticker.tick() => {}
            }

            if *exit_rx.borrow_and_update() {
                return;
            }
            if self.is_node_refused() || self.sessions_intentionally_revoked() {
                continue;
            }
            if !tidb_sessionctx::variable::tidb_vars::EnableMDL.load(Ordering::SeqCst) {
                let pending = self.pending_self_version.load(Ordering::Acquire);
                if pending > 0 && !self.is_stalled() {
                    match self.report_self_version_if_ready(pending).await {
                        Ok(true) => {
                            let _ = self.pending_self_version.compare_exchange(
                                pending,
                                0,
                                Ordering::SeqCst,
                                Ordering::SeqCst,
                            );
                        }
                        Ok(false) => {}
                        Err(err) => {
                            tidb_base::log_warn!(
                                "updating all_schema_versions failed",
                                "error" => &err,
                            );
                        }
                    }
                }
                continue;
            }

            let (job_need_to_check_cnt, mut jobs_ver_map, jobs_ids_map) = {
                let info = self.mdl_check_table_info.lock();
                let max_ver = info.newest_ver;
                if max_ver > save_max_schema_version {
                    save_max_schema_version = max_ver;
                } else if !job_need_to_sync {
                    // Schema doesn't change, and no job to check in the last run.
                    continue;
                }
                let cnt = info.jobs_ver_map.len();
                if cnt == 0 {
                    job_need_to_sync = false;
                    continue;
                }
                (cnt, info.jobs_ver_map.clone(), info.jobs_ids_map.clone())
            };

            job_need_to_sync = true;

            match self
                .info_syncer()
                .and_then(|info| info.get_session_manager())
            {
                None => {
                    tidb_base::log_info!("session manager is nil");
                }
                Some(sm) => {
                    sm.check_old_running_txn(&mut jobs_ver_map, &jobs_ids_map);
                }
            }

            if let Some(filter) = self.dual_stack_mdl_filter.read().as_ref().map(Arc::clone) {
                filter(&mut jobs_ver_map, &jobs_ids_map);
            }

            let domain_schema_ver = self.info_schema().map_or(0, |is| is.schema_meta_version());
            jobs_ver_map.retain(|_, &mut ver| domain_schema_ver >= ver);

            if jobs_ver_map.len() == job_need_to_check_cnt {
                job_need_to_sync = false;
            }

            // Try to gc jobCache.
            if job_cache.len() > MDL_JOB_CACHE_LIMIT {
                job_cache = HashMap::with_capacity(MDL_JOB_CACHE_LIMIT);
            }

            let Some(syncer) = self.schema_syncer() else {
                job_need_to_sync = true;
                continue;
            };

            let mut ready_jobs: Vec<(i64, i64)> = jobs_ver_map.into_iter().collect();
            ready_jobs.sort_unstable_by_key(|&(job_id, _)| job_id);
            for (job_id, ver) in ready_jobs {
                if job_cache.get(&job_id).is_some_and(|&cver| cver >= ver) {
                    // Already update, skip it.
                    continue;
                }
                if self.is_node_refused() || self.sessions_intentionally_revoked() {
                    job_need_to_sync = true;
                    break;
                }
                tidb_base::log_info!(
                    "mdl gets lock, update self version to owner",
                    "jobID" => job_id,
                    "version" => ver,
                );
                if let Err(err) = syncer.update_self_version(job_id, ver).await {
                    job_need_to_sync = true;
                    tidb_base::log_warn!(
                        "mdl gets lock, update self version to owner failed",
                        "jobID" => job_id,
                        "version" => ver,
                        "error" => &err,
                    );
                } else {
                    job_cache.insert(job_id, ver);
                }
            }
        }
    }

    /// Background schema reload loop driven by [`Self::schema_reload_interval`] ticks (`15s` for
    /// the default `45s` lease, capped at `schema_lease / 2`), etcd
    /// `/tidb/ddl/global_schema_version` watch notifications, and etcd session expiry.
    // go: Domain.loadSchemaInLoop L2 (15s reload cadence on 45s lease; no failpoints or deferFn)
    pub async fn load_schema_in_loop(&self) {
        let Some(syncer) = self.schema_syncer() else {
            return;
        };
        // Reload every 15s on the default 45s lease (owner decision 2026-12-02), capped at
        // lease/2 for shorter leases; each successful reload extends validity from the reload TSO.
        let tick_interval = self.schema_reload_interval();
        let mut ticker = tokio::time::interval(tick_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Skip tokio::time::interval's immediate first tick to match Go's time.NewTicker.
        ticker.tick().await;

        let mut exit_rx = self.exit_tx.subscribe();
        if !self.is_node_refused() {
            self.refresh_mdl_check_table_info().await;
            if !self.is_node_refused() {
                self.notify_mdl_check();
            }
        }
        let mut handled_refusal_gen = 0;
        let mut backoff = RefusalBackoff::new(self.schema_lease);
        let mut stalled_since: Option<Instant> = None;
        loop {
            if *exit_rx.borrow_and_update() {
                break;
            }
            if self.is_stalled() {
                let since = *stalled_since.get_or_insert_with(Instant::now);
                if !self.stalled_deregistered.load(Ordering::Acquire)
                    && since.elapsed() >= self.max_staleness()
                {
                    self.revoke_sessions_for_stall().await;
                }
                tokio::select! {
                    biased;
                    _ = wait_watch_true(&mut exit_rx) => break,
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
                continue;
            } else {
                stalled_since = None;
                if self.stalled_deregistered.load(Ordering::Acquire) {
                    self.recover_sessions_after_stall().await;
                    if !self.stalled_deregistered.load(Ordering::Acquire) && !self.is_node_refused()
                    {
                        if let Err(err) = self.reload().await {
                            tidb_base::log_error!(
                                "reload schema after stall recovery failed",
                                "error" => &err,
                            );
                        }
                        if !self.is_node_refused() {
                            self.refresh_mdl_check_table_info().await;
                            if !self.is_node_refused() {
                                self.notify_mdl_check();
                            }
                        }
                    } else if self.stalled_deregistered.load(Ordering::Acquire) {
                        // Etcd still unreachable after stall cleared: skip schema reload and retry
                        // session recovery every 1s (matching Go `mustRestartSyncer`).
                        tokio::select! {
                            biased;
                            _ = wait_watch_true(&mut exit_rx) => break,
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        }
                    }
                    continue;
                }
            }
            let was_refused = self.is_node_refused();
            if was_refused {
                let cur_gen = self.upgrade_guard.refusal_generation();
                if cur_gen != handled_refusal_gen
                    || !self.sessions_revoked_by_refusal.load(Ordering::Acquire)
                {
                    handled_refusal_gen = cur_gen;
                    self.revoke_sessions_for_refusal().await;
                }
                let need_probe = self.upgrade_guard.needs_schema_recovery_probe()
                    || self.upgrade_guard.has_mdl_refusal();
                backoff.on_refused(tokio::time::Instant::now(), need_probe);
            } else {
                backoff.on_non_refused(tokio::time::Instant::now());
                if self.sessions_revoked_by_refusal.load(Ordering::Acquire) {
                    let ver = self.info_schema().map(|is| is.schema_meta_version());
                    self.recover_sessions_after_refusal(ver).await;
                    if !self.is_node_refused()
                        && !self.sessions_revoked_by_refusal.load(Ordering::Acquire)
                    {
                        self.mark_syncer_restarted();
                        if let Err(err) = self.reload().await {
                            tidb_base::log_error!(
                                "reload schema after refusal recovery failed",
                                "error" => &err,
                            );
                        }
                        if !self.is_node_refused() {
                            self.refresh_mdl_check_table_info().await;
                            if !self.is_node_refused() {
                                self.notify_mdl_check();
                            }
                        }
                    }
                }
            }

            // Register wakeup interest BEFORE re-evaluating `is_node_refused()` so clearances or
            // new refusals arriving during revoke/recover can never be lost before `select!`.
            let recovered = self.upgrade_guard.notified_recovered();
            tokio::pin!(recovered);
            recovered.as_mut().enable();
            let refused_notified = self.upgrade_guard.notified_refusal();
            tokio::pin!(refused_notified);
            refused_notified.as_mut().enable();

            let refused = self.is_node_refused();
            if refused != was_refused {
                continue;
            }
            let need_probe = self.upgrade_guard.needs_schema_recovery_probe()
                || self.upgrade_guard.has_mdl_refusal();
            if refused
                && (self.upgrade_guard.refusal_generation() != handled_refusal_gen
                    || !self.sessions_revoked_by_refusal.load(Ordering::Acquire)
                    || backoff.needs_rearm(need_probe))
            {
                continue;
            }
            let pending_recovery_retry =
                !refused && self.sessions_revoked_by_refusal.load(Ordering::Acquire);

            let has_stall_file = self.stall_file.read().is_some();
            let mut done_rx = syncer.done();
            tokio::select! {
                biased;
                _ = wait_watch_true(&mut exit_rx) => {
                    break;
                }
                _ = self.stall_notify.notified() => {
                    continue;
                }
                _ = async {
                    if has_stall_file && !pending_recovery_retry {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    continue;
                }
                _ = &mut refused_notified => {
                    continue;
                }
                _ = &mut recovered => {
                    continue;
                }
                _ = async {
                    if let Some(deadline) = backoff.next_deadline() {
                        tokio::time::sleep_until(deadline).await;
                    } else if pending_recovery_retry {
                        // Etcd still unreachable after refusal cleared: skip schema reload and
                        // retry session recovery every 1s (matching Go `mustRestartSyncer`).
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    if backoff.armed_active_probe() {
                        if self.upgrade_guard.has_mdl_refusal() {
                            match self.probe_mdl_schema_only().await {
                                Ok(()) => {
                                    let _ = self.reload().await;
                                }
                                Err(err) => {
                                    tidb_base::log_warn!(
                                        "MDL schema-only recovery probe failed",
                                        "error" => &err,
                                    );
                                }
                            }
                        } else {
                            let _ = self.reload().await;
                        }
                        let still_need = self.upgrade_guard.needs_schema_recovery_probe()
                            || self.upgrade_guard.has_mdl_refusal();
                        backoff.on_probe_finished(
                            tokio::time::Instant::now(),
                            self.is_node_refused(),
                            still_need,
                        );
                    } else if !pending_recovery_retry {
                        backoff.on_fallback_fired(tokio::time::Instant::now());
                    }
                    continue;
                }
                _ = async {
                    if refused || pending_recovery_retry {
                        std::future::pending::<()>().await;
                    } else {
                        ticker.tick().await;
                    }
                } => {
                    if let Err(err) = self.reload().await {
                        tidb_base::log_error!("reload schema in loop failed", "error" => &err);
                    }
                }
                ev = async {
                    if refused || pending_recovery_retry {
                        std::future::pending::<GlobalVersionEvent>().await
                    } else {
                        syncer.recv_global_version().await
                    }
                } => {
                    if let Err(err) = self.reload().await {
                        tidb_base::log_error!("reload schema in loop failed", "error" => &err);
                    }
                    if ev == GlobalVersionEvent::Closed {
                        tidb_base::log_warn!("reload schema in loop, schema syncer need rewatch");
                        // Make sure the rewatch doesn't affect load schema, so we watch the
                        // global schema version asynchronously.
                        syncer.watch_global_schema_ver();
                    }
                }
                _ = async {
                    if refused || pending_recovery_retry {
                        std::future::pending::<()>().await;
                    } else {
                        wait_watch_true(&mut done_rx).await;
                    }
                } => {
                    if self.is_node_refused() {
                        continue;
                    }
                    // The schema syncer stops, we need stop the schema validator to synchronize
                    // the schema version.
                    tidb_base::log_info!("reload schema in loop, schema syncer need restart");
                    self.deregistered_on_pd_loss.store(true, Ordering::Release);
                    self.reg_epoch.fetch_add(1, Ordering::SeqCst);
                    self.schema_validator.stop();
                    if let Err(err) = self.must_restart_syncer().await {
                        tidb_base::log_error!(
                            "reload schema in loop, schema syncer restart failed",
                            "error" => &err,
                        );
                        continue;
                    }
                    // Unified Strict Full Reload on Syncer::Restart (D06.5 Part 2d L2).
                    self.mark_syncer_restarted();
                    // The schema maybe changed, must reload schema then the schema validator can
                    // restart.
                    let exit_loop = self.must_reload().await;
                    // domain is closed.
                    if exit_loop {
                        tidb_base::log_error!("domain is closed, exit loadSchemaInLoop");
                        break;
                    }
                    let _lifecycle = self.session_lifecycle_lock.lock().await;
                    if self.is_node_refused() {
                        self.revoke_sessions_for_refusal_locked(true).await;
                    } else {
                        self.deregistered_on_pd_loss.store(false, Ordering::Release);
                        self.reg_epoch.fetch_add(1, Ordering::SeqCst);
                        self.sessions_revoked_by_refusal
                            .store(false, Ordering::Release);
                        self.sessions_recovered_notify.notify_waiters();
                        self.schema_validator.restart();
                        tidb_base::log_info!("schema syncer restarted");
                    }
                }
            }
            if !self.is_node_refused() {
                self.refresh_mdl_check_table_info().await;
                if !self.is_node_refused() {
                    self.notify_mdl_check();
                }
            }
        }
        tidb_base::log_info!("loadSchemaInLoop exited.");
    }

    /// `mustRestartSyncer` tries to restart the `SchemaSyncer`.
    /// It returns when restart succeeds or the domain is closed.
    // go: Domain.mustRestartSyncer L1
    pub(crate) async fn must_restart_syncer(&self) -> Result<(), Error> {
        let Some(syncer) = self.schema_syncer() else {
            return Err(tidb_base::errors::new("schema syncer is not configured"));
        };
        let mut exit_rx = self.exit_tx.subscribe();
        loop {
            if self.is_node_refused() {
                return Err(self
                    .node_refusal_error()
                    .unwrap_or_else(|| tidb_base::errors::new("node refused")));
            }
            let err = tokio::select! {
                biased;
                _ = wait_watch_true(&mut exit_rx) => {
                    let _ = self.is_close();
                    return Err(tidb_base::errors::new("domain is closed"));
                }
                res = syncer.restart() => match res {
                    Ok(()) => {
                        let _lifecycle = self.session_lifecycle_lock.lock().await;
                        if self.is_node_refused() {
                            self.revoke_sessions_for_refusal_locked(true).await;
                            return Err(self
                                .node_refusal_error()
                                .unwrap_or_else(|| tidb_base::errors::new("node refused")));
                        }
                        return Ok(());
                    }
                    Err(e) => e,
                },
            };
            // If the domain has stopped, we return an error immediately.
            if self.is_close() {
                return Err(err);
            }
            tidb_base::log_error!("restart the schema syncer failed", "error" => &err);
            tokio::select! {
                biased;
                _ = wait_watch_true(&mut exit_rx) => {
                    let _ = self.is_close();
                    return Err(err);
                }
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    }

    /// `mustReload` retries [`Domain::reload`] until it succeeds (`false`) or the domain is
    /// closed (`true`).
    // go: Domain.mustReload L1
    pub(crate) async fn must_reload(&self) -> bool {
        let mut exit_rx = self.exit_tx.subscribe();
        loop {
            let err = tokio::select! {
                biased;
                _ = wait_watch_true(&mut exit_rx) => {
                    let _ = self.is_close();
                    return true;
                }
                res = self.reload() => match res {
                    Ok(_) => {
                        tidb_base::log_info!("mustReload succeed");
                        return false;
                    }
                    Err(e) => e,
                },
            };

            if self.is_node_refused() {
                // Node entered L2/L4 refusal: leases are already revoked; return to outer
                // loop for low-frequency recovery probes instead of 200ms spinning.
                return false;
            }
            // If the domain is closed, we return immediately.
            tidb_base::log_info!("reload the schema failed", "error" => &err);
            if self.is_close() {
                return true;
            }
            tokio::select! {
                biased;
                _ = wait_watch_true(&mut exit_rx) => {
                    let _ = self.is_close();
                    return true;
                }
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        }
    }

    /// `isClose` returns whether the domain's exit channel has been signaled.
    // go: Domain.isClose L1
    pub(crate) fn is_close(&self) -> bool {
        if *self.exit_tx.borrow() {
            tidb_base::log_info!("domain is closed");
            return true;
        }
        false
    }
}

/// Restores `mdl_check_rx` when [`Domain::mdl_check_loop`] exits so tests can inspect or restart it.
struct RestoreMdlRx<'a> {
    slot: &'a Mutex<Option<mpsc::Receiver<()>>>,
    rx: Option<mpsc::Receiver<()>>,
}

impl Drop for RestoreMdlRx<'_> {
    // glue: return mdl_check_rx when mdl_check_loop exits
    fn drop(&mut self) {
        *self.slot.lock() = self.rx.take();
    }
}

impl DomainAccessor for Domain {
    // glue: N0 DomainAccessor.latest_schema_version
    fn latest_schema_version(&self) -> Option<i64> {
        self.with_info_schema_uncounted(|is| is.schema_meta_version())
    }

    // glue: N0 DomainAccessor.latest_table_by_id_resident
    fn latest_table_by_id_resident(&self, table_id: i64) -> LatestTableLookup {
        let Some(is) = self.info_schema_uncounted() else {
            return LatestTableLookup::NotFound;
        };
        let schema_version = is.schema_meta_version();
        match is.table_by_id_resident_checked(table_id) {
            Ok(Some(tbl)) => LatestTableLookup::Found(Arc::clone(tbl.meta())),
            Ok(None) => LatestTableLookup::NotFound,
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::NotResident) => {
                LatestTableLookup::NotResident {
                    table_id,
                    schema_version,
                }
            }
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::Incompatible(err)) => {
                LatestTableLookup::Incompatible(err)
            }
        }
    }

    // glue: N0 DomainAccessor.latest_table_by_name_resident
    fn latest_table_by_name_resident(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> LatestTableByNameLookup {
        let Some(is) = self.info_schema_uncounted() else {
            return LatestTableByNameLookup::NotFound;
        };
        let schema_version = is.schema_meta_version();
        match is.table_by_name_resident(schema, table) {
            Ok(Some(tbl)) => LatestTableByNameLookup::Found(Arc::clone(tbl.meta())),
            Ok(None) => LatestTableByNameLookup::NotResident { schema_version },
            Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => {
                LatestTableByNameLookup::Incompatible(err)
            }
            Err(_) => LatestTableByNameLookup::NotFound,
        }
    }

    // glue: N0 DomainAccessor.latest_schema_by_id
    fn latest_schema_by_id(&self, id: i64) -> Option<Arc<tidb_model::DBInfo>> {
        self.info_schema_uncounted()
            .and_then(|is| is.schema_by_id(id))
    }

    // glue: D06.5 Part 2d DomainAccessor.check_admission
    fn check_admission(&self) -> Result<(), Error> {
        self.upgrade_guard.check_admission()
    }

    // glue: D06.5 Part 2d DomainAccessor.incompatible_table_error_by_id
    fn incompatible_table_error_by_id(&self, table_id: i64) -> Option<Error> {
        self.with_info_schema_uncounted(|is| is.data().incompatible_error_by_id(table_id))
            .flatten()
    }

    // glue: D13.2 binding-fallback fast-path empty check (CacheNotLoaded skips silently in planner per Decision 6B)
    fn has_any_enabled_sql_binding(&self) -> bool {
        if !self.bind_info_cache.is_loaded() {
            return self.bind_info_table_exists();
        }
        self.bind_info_cache.has_any()
    }

    // glue: D13.2 SQL binding candidate lookup via DomainAccessor (reports CacheNotLoaded before first load; planner skips silently per Decision 6B)
    fn sql_binding_candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> tidb_sessionctx::context::SqlBindingLookup {
        if !self.bind_info_cache.is_loaded() {
            return if self.bind_info_table_exists() {
                tidb_sessionctx::context::SqlBindingLookup::CacheNotLoaded
            } else {
                tidb_sessionctx::context::SqlBindingLookup::None
            };
        }
        self.bind_info_cache.candidates(exact_digest, fuzzy_digest)
    }

    // glue: D13.2 S1 record global binding cache hit metric on successful match
    fn record_binding_cache_hit(&self) {
        if self.bind_info_cache.fuzzy_cache().should_metric() {
            tidb_metrics::binding_cache_hit_inc();
        }
    }

    // glue: D13.2 S4 queue invalid global binding for background soft-deletion
    fn add_invalid_global_binding(&self, entry: Arc<SqlBindingEntry>) {
        Domain::add_invalid_global_binding(self, entry);
    }

    // glue: Go-parity InfoCache.GetLatest accounting hook on DomainAccessor
    fn note_domain_info_schema_access(&self) {
        let _ = self.info_schema();
    }

    // glue: N0 DomainAccessor.log_slow_query -> Domain.LogSlowQuery
    fn log_slow_query(&self, query: crate::topn_slow_query::SlowQueryInfo) {
        Domain::log_slow_query(self, query);
    }

    // glue: N0 DomainAccessor.show_slow_query -> Domain.ShowSlowQuery
    fn show_slow_query(
        &self,
        show_slow: &tidb_parser::ast::ShowSlow,
    ) -> Vec<crate::topn_slow_query::SlowQueryInfo> {
        Domain::show_slow_query(self, show_slow)
    }
}

impl Drop for Domain {
    // glue: unregister Domain statusvar providers when Domain is dropped without close()
    fn drop(&mut self) {
        unregister_statistics(&(Arc::clone(&self.bind_info_cache) as Arc<dyn Statistics>));
        unregister_statistics(&(Arc::clone(&self.ddl_status_provider) as Arc<dyn Statistics>));
        unregister_statistics(&(Arc::clone(&self.gc_status_provider) as Arc<dyn Statistics>));
    }
}

// go: pkg/bindinfo/global_handle.go globalBindingHandle.loadBindingsFromStorageInternal L1
async fn load_bindings_from_storage_internal(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    loc: &Arc<tidb_base::gostd::time::Location>,
    sql_digest: &str,
    validator: Option<PrepareBindingHintsFn>,
) -> Result<(Vec<Arc<SqlBindingEntry>>, Option<i64>), Error> {
    load_bind_info_entries_for_digest_validated(
        store, info_cache, policy, loc, sql_digest, validator,
    )
    .await
}

/// Structural diff failures (`RegenerateSchemaMap` or missing baseline schema) should fall
/// straight through to full reload rather than burning diff retries.
// glue: non-retryable diff-load error classifier
fn is_non_retryable_diff_error(err: &Error) -> bool {
    let msg = bare_msg(err);
    msg.contains("Meets a schema diff with RegenerateSchemaMap flag")
        || msg.contains("no InfoSchema to apply the schema diffs to")
}

// go: getFlashbackStartTSFromErrorMsg L1
pub(crate) fn get_flashback_start_ts_from_error_msg(err: &Error) -> u64 {
    let msg = err.to_string();
    let slices: Vec<&str> = msg
        .split("is in flashback progress, FlashbackStartTS is ")
        .collect();
    if slices.len() != 2 {
        return 0;
    }
    slices[1].parse::<u64>().unwrap_or(0)
}

/// ErrInfoSchemaExpired returns the error that information schema is out of date.
#[allow(non_upper_case_globals)]
pub static ErrInfoSchemaExpired: std::sync::LazyLock<Error> = std::sync::LazyLock::new(|| {
    tidb_base::dbterror::ClassDomain.new_std(tidb_base::errno::ErrInfoSchemaExpired)
});

/// ErrInfoSchemaChanged returns the error that information schema is changed.
///
/// Go builds the message at package initialisation: the standard text plus ". " and
/// `kv.TxnRetryableMark`.
#[allow(non_upper_case_globals)]
pub static ErrInfoSchemaChanged: std::sync::LazyLock<Error> = std::sync::LazyLock::new(|| {
    let base = tidb_base::errno::MySQLErrName
        .get(&tidb_base::errno::ErrInfoSchemaChanged)
        .expect("registered error message");
    let raw: &'static str =
        Box::leak(format!("{}. {}", base.raw, tidb_kv::error::TxnRetryableMark).into_boxed_str());
    tidb_base::dbterror::ClassDomain.new_std_err(
        tidb_base::errno::ErrInfoSchemaChanged,
        &tidb_base::mysql::message(raw, base.redact_arg_pos),
    )
});

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn mock_test_domain() -> Arc<Domain> {
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Transaction, TxnOption};
        use tidb_kv::version::Version;

        struct StubStore;
        impl Storage for StubStore {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                unimplemented!("read-only test store must never open a write transaction")
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                unimplemented!()
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!()
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "stub".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                unimplemented!()
            }
            fn name(&self) -> String {
                "stub".to_owned()
            }
            fn describe(&self) -> String {
                "stub".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
        }

        Arc::new(new_domain(Arc::new(StubStore)))
    }

    #[test]
    fn divide_into_batches() {
        assert_eq!(divide2_batches(0, 1), Vec::<usize>::new());
        assert_eq!(divide2_batches(5, 1), vec![5]);
        assert_eq!(divide2_batches(10, 8), vec![2, 2, 1, 1, 1, 1, 1, 1]);
        assert_eq!(divide2_batches(3, 8), vec![1, 1, 1]);
    }

    #[test]
    fn flashback_start_ts() {
        let e = tidb_base::errors::new(
            "schema version 5 is in flashback progress, FlashbackStartTS is 1234",
        );
        assert_eq!(get_flashback_start_ts_from_error_msg(&e), 1234);
        assert_eq!(
            get_flashback_start_ts_from_error_msg(&tidb_base::errors::new("x")),
            0
        );
    }

    #[test]
    fn skip_schema_checker_ddl() {
        assert!(can_skip_schema_checker_ddl(ActionSetTiFlashReplica));
        assert!(can_skip_schema_checker_ddl(
            ActionUpdateTiFlashReplicaStatus
        ));
        assert!(!can_skip_schema_checker_ddl(tidb_model::ActionCreateTable));
    }

    #[tokio::test]
    async fn is_close_reflects_exit_channel() {
        let (exit_tx, _) = watch::channel(false);
        assert!(!*exit_tx.borrow());
        exit_tx.send_replace(true);
        assert!(*exit_tx.borrow());
    }

    #[test]
    fn privilege_handle_and_conn_id_hooks() {
        let dom = mock_test_domain();
        assert!(dom.privilege_handle().is_none());
        let handle = Arc::new(tidb_privilege::Handle::new(
            tidb_privilege::MySQLPrivilege::new(),
        ));
        dom.set_privilege_handle(Arc::clone(&handle));
        assert!(Arc::ptr_eq(&dom.privilege_handle().unwrap(), &handle));

        // Monotonic fallback before hooks are wired.
        assert_eq!(dom.next_conn_id(), 1);
        assert_eq!(dom.next_conn_id(), 2);
        dom.release_conn_id(1);

        // Wired allocator hooks delegate NextConnID and ReleaseConnID.
        let issued = Arc::new(AtomicU64::new(100));
        let released = Arc::new(Mutex::new(Vec::new()));
        let issued_cb = Arc::clone(&issued);
        let released_cb = Arc::clone(&released);
        dom.set_conn_id_hooks(
            Arc::new(move || issued_cb.fetch_add(1, Ordering::SeqCst)),
            Arc::new(move |id| released_cb.lock().push(id)),
        );
        assert_eq!(dom.next_conn_id(), 100);
        assert_eq!(dom.next_conn_id(), 101);
        dom.release_conn_id(100);
        assert_eq!(*released.lock(), vec![100]);
    }

    #[test]
    fn sys_processes_watchdogs_and_client_accessors() {
        struct FakeProc {
            conn_id: AtomicU64,
            killed: AtomicBool,
            resets: AtomicU32,
        }
        impl TrackProc for FakeProc {
            fn show_process(&self) -> Option<Arc<tidb_sessionctx::session_mgr::ProcessInfo>> {
                Some(Arc::new(tidb_sessionctx::session_mgr::ProcessInfo {
                    id: self.conn_id.load(Ordering::SeqCst),
                    ..Default::default()
                }))
            }
            fn set_connection_id(&self, id: u64) {
                self.conn_id.store(id, Ordering::SeqCst);
            }
            fn reset_kill_signal(&self) {
                self.killed.store(false, Ordering::SeqCst);
                self.resets.fetch_add(1, Ordering::SeqCst);
            }
            fn kill_query(&self) {
                self.killed.store(true, Ordering::SeqCst);
            }
        }

        let dom = mock_test_domain();
        let tracker = dom.sys_proc_tracker();
        let p1 = Arc::new(FakeProc {
            conn_id: AtomicU64::new(0),
            killed: AtomicBool::new(true),
            resets: AtomicU32::new(0),
        });
        let p2 = Arc::new(FakeProc {
            conn_id: AtomicU64::new(0),
            killed: AtomicBool::new(false),
            resets: AtomicU32::new(0),
        });

        tracker
            .track(7, Arc::clone(&p1) as Arc<dyn TrackProc>)
            .unwrap();
        assert_eq!(p1.conn_id.load(Ordering::SeqCst), 7);
        assert!(!p1.killed.load(Ordering::SeqCst));
        // Duplicate ID with a different proc fails; same proc is idempotent.
        assert!(
            tracker
                .track(7, Arc::clone(&p2) as Arc<dyn TrackProc>)
                .is_err()
        );
        tracker
            .track(7, Arc::clone(&p1) as Arc<dyn TrackProc>)
            .unwrap();

        let list = tracker.get_sys_process_list();
        assert_eq!(list.len(), 1);
        assert_eq!(list.get(&7).unwrap().id, 7);

        tracker.kill_sys_process(7);
        assert!(p1.killed.load(Ordering::SeqCst));

        tracker.untrack(7);
        assert_eq!(p1.conn_id.load(Ordering::SeqCst), 0);
        assert!(!p1.killed.load(Ordering::SeqCst));
        assert!(tracker.get_sys_process_list().is_empty());

        // Watchdog handle slots.
        assert!(dom.expensive_query_handle().is_none());
        assert!(dom.memory_usage_alarm_handle().is_none());
        assert!(dom.server_memory_limit_handle().is_none());
        dom.set_expensive_query_handle(Arc::new("eq"));
        dom.set_memory_usage_alarm_handle(Arc::new("mua"));
        dom.set_server_memory_limit_handle(Arc::new("sml"));
        assert_eq!(
            *dom.expensive_query_handle()
                .unwrap()
                .downcast::<&str>()
                .unwrap(),
            "eq"
        );
        assert_eq!(
            *dom.memory_usage_alarm_handle()
                .unwrap()
                .downcast::<&str>()
                .unwrap(),
            "mua"
        );
        assert_eq!(
            *dom.server_memory_limit_handle()
                .unwrap()
                .downcast::<&str>()
                .unwrap(),
            "sml"
        );

        // Client accessors return None on stub store without etcd/PD.
        assert!(dom.etcd_client().is_none());
        assert!(dom.get_etcd_client().is_none());
        assert!(dom.auto_id_client().is_none());
        assert!(dom.get_pd_client().is_none());
        assert!(dom.get_pd_http_client().is_none());
    }

    #[tokio::test]
    async fn domain_etcd_backend_wires_autoid_client_discover_and_handles_missing_leader() {
        use bytes::{BufMut, BytesMut};
        use http_body_util::{BodyExt, Full};
        use hyper::body::Incoming;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use hyper_util::server::conn::auto::Builder as ServerBuilder;
        use prost::Message;
        use tidb_infoschema::autoid::{
            AUTO_ID_LEADER_PATH, AllocOption, AllocOptionTableInfoVersion, AutoIncrementType,
            CustomAutoIncCacheOption, NULLSPACE_ID, new_allocator,
        };
        use tidb_model::TableInfoVersion5;
        use tidb_store::autoid_client::{ALLOC_AUTO_ID_PATH, AutoIdRequestPb, AutoIdResponsePb};
        use tokio::net::TcpListener;

        struct StubEtcd {
            leader: Mutex<Option<String>>,
        }
        impl crate::infosync::EtcdBackend for StubEtcd {
            fn endpoints(&self) -> Vec<String> {
                vec!["127.0.0.1:2379".to_owned()]
            }
            fn get(
                &self,
                key: &str,
                _prefix: bool,
                first_create: bool,
                _timeout: Duration,
            ) -> BoxFuture<'_, Result<Vec<crate::infosync::EtcdKv>, Error>> {
                assert_eq!(key, AUTO_ID_LEADER_PATH);
                assert!(first_create);
                let val = self.leader.lock().clone();
                Box::pin(async move {
                    Ok(match val {
                        Some(addr) => vec![crate::infosync::EtcdKv {
                            key: format!("{AUTO_ID_LEADER_PATH}/lease1").into_bytes(),
                            value: addr.into_bytes(),
                        }],
                        None => Vec::new(),
                    })
                })
            }
            fn put(
                &self,
                _: &str,
                _: &str,
                _: Option<i64>,
                _: Duration,
            ) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn put_mono_once(
                &self,
                _: &str,
                _: &str,
                _: Option<i64>,
                _: Duration,
            ) -> BoxFuture<'_, Result<bool, Error>> {
                Box::pin(async { Ok(true) })
            }
            fn delete(&self, _: &str, _: Duration) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn new_session(
                &self,
                _: i64,
            ) -> BoxFuture<'_, Result<crate::infosync::EtcdSession, Error>> {
                unimplemented!()
            }
            fn revoke_lease(&self, _: i64, _: Duration) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn watch_key(
                &self,
                _: &str,
            ) -> BoxFuture<'_, Result<tokio::sync::mpsc::Receiver<()>, Error>> {
                unimplemented!()
            }
            fn watch_prefix(
                &self,
                _: &str,
            ) -> BoxFuture<'_, Result<tokio::sync::mpsc::Receiver<()>, Error>> {
                unimplemented!()
            }
        }

        // 1. Live leader in etcd: Domain::set_etcd_client automatically wires StoreRequirement's
        //    ClientDiscover to talk to the in-process HTTP/2 gRPC server.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let _ = ServerBuilder::new(TokioExecutor::new())
                .http2_only()
                .serve_connection(
                    io,
                    service_fn(move |req: hyper::Request<Incoming>| async move {
                        assert_eq!(req.uri().path(), ALLOC_AUTO_ID_PATH);
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        let pb_req = AutoIdRequestPb::decode(&body[5..]).unwrap();
                        assert_eq!(pb_req.n, 0);
                        assert_eq!(pb_req.db_id, 3);
                        assert_eq!(pb_req.tbl_id, 88);
                        assert_eq!(pb_req.keyspace_id, NULLSPACE_ID);
                        let payload = AutoIdResponsePb {
                            min: 77,
                            max: 77,
                            errmsg: Vec::new(),
                        }
                        .encode_to_vec();
                        let mut frame = BytesMut::with_capacity(5 + payload.len());
                        frame.put_u8(0);
                        frame.put_u32(payload.len() as u32);
                        frame.put_slice(&payload);
                        Ok::<_, std::convert::Infallible>(
                            hyper::Response::builder()
                                .status(200)
                                .header("content-type", "application/grpc")
                                .header("grpc-status", "0")
                                .body(Full::new(frame.freeze()))
                                .unwrap(),
                        )
                    }),
                )
                .await;
        });

        let dom = mock_test_domain();
        let etcd = Arc::new(StubEtcd {
            leader: Mutex::new(Some(addr.to_string())),
        });
        dom.set_etcd_client(Some(
            Arc::clone(&etcd) as Arc<dyn crate::infosync::EtcdBackend>
        ));
        assert!(dom.auto_id_client().is_some());

        let opts = [
            AllocOption::CustomAutoIncCache(CustomAutoIncCacheOption(1)),
            AllocOption::TableInfoVersion(AllocOptionTableInfoVersion(TableInfoVersion5)),
        ];
        let alloc = new_allocator(
            Some(&dom.requirement),
            3,
            88,
            false,
            AutoIncrementType,
            &opts,
        )
        .unwrap();
        assert_eq!(alloc.next_global_auto_id().await.unwrap(), 78);
        srv.abort();

        // 2. Missing leader in etcd (no Go TiDB node): bounded timeout returns error cleanly
        //    without hanging the session.
        let empty_etcd: Arc<dyn crate::infosync::EtcdBackend> = Arc::new(StubEtcd {
            leader: Mutex::new(None),
        });
        let discover: Arc<dyn tidb_infoschema::autoid::AutoIDLeaderDiscover> =
            Arc::new(EtcdBackendAutoIDDiscover {
                backend: empty_etcd,
                ctrl_handle: Arc::clone(&dom.ctrl_handle),
            });
        let dialer: Arc<dyn tidb_infoschema::autoid::AutoIDRpcDialer> =
            Arc::new(tidb_store::autoid_client::TonicAutoIDDialer::new());
        dom.set_auto_id_client(Some(Arc::new(
            tidb_infoschema::autoid::new_client_discover(discover, dialer)
                .with_request_timeout(Duration::from_millis(550)),
        )));
        let alloc_no_leader = new_allocator(
            Some(&dom.requirement),
            3,
            88,
            false,
            AutoIncrementType,
            &opts,
        )
        .unwrap();
        let err = alloc_no_leader.next_global_auto_id().await.unwrap_err();
        assert!(
            err.to_string().contains("context deadline exceeded")
                && err.to_string().contains("autoid service leader not found"),
            "unexpected missing-leader error: {err}"
        );
    }
}
