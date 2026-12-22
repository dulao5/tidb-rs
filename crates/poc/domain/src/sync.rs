//! The background schema sync: etcd registration and keepalive, the reload loop driven by
//! `global_schema_version`, the MDL check and reports, and the watchdog that deregisters the
//! node when it is not keeping up. See `docs/adr/0005-schema-sync.md`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use etcd_client::Client as EtcdClient;
use etcd_client::Compare;
use etcd_client::CompareOp;
use etcd_client::PutOptions;
use etcd_client::Txn;
use etcd_client::TxnOp;
use etcd_client::WatchOptions;
use futures::future::BoxFuture;
use poc_executor::ExecContext;
use poc_kv::{KvClient, ReadOptions};
use tidb_distsql::DagContext;
use tidb_meta::InfoSchema;
use tidb_meta::MetaReader;
use tidb_mysql_protocol::Value;
use tidb_sql::PlanContext;
use tidb_sql::Statement;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::Error;
use crate::Result;
use crate::keys;
use crate::min_start_ts::{
    DEFAULT_MIN_START_TS_INTERVAL, MinStartTsTracker, gc_max_wait_time_secs,
};
use crate::registry::Limits;
use crate::registry::MdlJob;
use crate::registry::Registry;
use crate::server_id::{
    KillAllConnectionsFn, ServerIdChangeFn, ServerIdLease, ServerIdTiming, find_server_rpc_url,
};
use crate::serverinfo::ServerInfo;

/// Timeout of one etcd request (Go: `KeyOpDefaultTimeout`).
const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(2);
/// Reason passed to `deregister` by the staleness watchdog.
const WATCHDOG_DEREGISTER_REASON: &str = "not keeping up with the cluster";
/// Retries of the compare-and-swap job report (Go: `keyOpDefaultRetryCnt`, `KeyOpRetryInterval`).
const PUT_MONO_RETRIES: usize = 3;
const PUT_MONO_RETRY_INTERVAL: Duration = Duration::from_millis(30);
/// Go keeps at most this many reported jobs before clearing its cache.
const JOB_CACHE_LIMIT: usize = 1000;

/// Settings of [`SchemaSync`].
#[derive(Clone)]
pub struct SyncConfig {
    /// PD client URLs (PD embeds the cluster's etcd).
    pub pd_endpoints: Vec<String>,
    /// This node's server-info record (its `ddl_id` names every key it writes).
    pub info: ServerInfo,
    /// Lease TTL of the registration (Go: `SessionTTL`, 90 s).
    pub lease_ttl: Duration,
    /// Period of full cycles (reload check + MDL refresh) besides the watch. When zero (the
    /// default from [`SyncConfig::new`]), [`SyncConfig::effective_tick`] derives
    /// `min(limits.schema_lease / 2, 15s)` via [`tidb_domain::schema_reload_interval`].
    pub tick: Duration,
    /// Period of MDL re-checks while a job is held back (Go: `mdlCheckLookDuration`, 50 ms).
    pub mdl_recheck: Duration,
    pub limits: Limits,
    /// Coprocessor settings for the node's own `mysql.tidb_mdl_info` reads.
    pub dag: DagContext,
    /// Test hook: while this file exists the sync loop does nothing (as if stuck).
    pub stall_file: Option<PathBuf>,
    /// Build and reload the ported domain (D06.5 part 1) for the new stack: only when the
    /// new stack is on (`--new-stack` not `off`). Off by default.
    pub ported_domain: bool,
    /// Phase 2 schema sync switch (`--schema-sync-engine=domain`, default in `tidb-server`;
    /// `--schema-sync-engine=poc` rollback flag, D06.5 spec §3): hand ownership of
    /// `/tidb/ddl/all_schema_versions/<ddl_id>`, `/tidb/ddl/global_schema_version` watch, and
    /// `Domain::load_schema_in_loop` to `tidb-domain`'s `EtcdSchemaSyncer` + `Domain`.
    pub use_domain_sync_loop: bool,
    /// Acquire and maintain `/tidb/server_id/<id>` lease for cluster global KILL.
    pub acquire_server_id: bool,
    /// Prefer 32-bit global connection IDs (`[1, 2047]`) before upgrading to 64-bit.
    pub enable_32bits_conn_id: bool,
    /// Timing parameters for `/tidb/server_id/<id>` lease keepalive and 6h PD disconnect watchdog.
    pub server_id_timing: ServerIdTiming,
    /// Notified whenever the acquired `server_id` or its validity changes.
    pub on_server_id_change: Option<ServerIdChangeFn>,
    /// Invoked on > 6h PD disconnect to kill all active connections.
    pub kill_all_connections: Option<KillAllConnectionsFn>,
    /// Reporting period of `/tidb/server/minstartts/<ddl_id>` (Go: `infosync.ReportInterval`, 30 s).
    pub min_start_ts_interval: Duration,
    /// Optional global sysvar cache for reading live `tidb_gc_max_wait_time` (defaults to 86400s).
    pub sys_var_cache: Option<Arc<tidb_systable::sysvar_cache::SysVarCache>>,
    /// Live server session manager wired into `InfoSyncer::report_min_start_ts` (Rule 11).
    pub session_mgr: Option<Arc<dyn tidb_sessionctx::session_mgr::SessionManager>>,
    /// Optional shared `mysql.tidb` snapshot map wired into the ported `Domain`.
    pub tidb_table: Option<Arc<parking_lot::RwLock<HashMap<String, String>>>>,
    /// When `true`, skips registering `/topology/tidb/<ip>:<listening_port>/{info,ttl}` (D1
    /// defaults to `false`: register with `"role": "read-only"`).
    pub skip_register_to_dashboard: bool,
    /// Shared D06.5 Part 2d mixed-cluster upgrade guard coordinating L1–L4 across `Domain`,
    /// `InfoSyncer`, `SchemaSync`, `SysVarSync`, `PrivilegeSync`, and session admission.
    pub upgrade_guard: Option<Arc<tidb_domain::UpgradeGuard>>,
    /// Control-plane metadata read isolation, tiered timeout, and bounded retry policy.
    pub meta_read_policy: tidb_domain::MetaReadPolicy,
    /// Statistics lease of the ported domain (Go `[performance] stats-lease`, default
    /// [`tidb_domain::DEFAULT_STATS_LEASE`]): how often its stats loop loads new statistics.
    pub stats_lease: Duration,
}

impl std::fmt::Debug for SyncConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncConfig")
            .field("pd_endpoints", &self.pd_endpoints)
            .field("info", &self.info)
            .field("lease_ttl", &self.lease_ttl)
            .field("tick", &self.tick)
            .field("mdl_recheck", &self.mdl_recheck)
            .field("limits", &self.limits)
            .field("dag", &self.dag)
            .field("stall_file", &self.stall_file)
            .field("ported_domain", &self.ported_domain)
            .field("use_domain_sync_loop", &self.use_domain_sync_loop)
            .field("acquire_server_id", &self.acquire_server_id)
            .field("enable_32bits_conn_id", &self.enable_32bits_conn_id)
            .field("min_start_ts_interval", &self.min_start_ts_interval)
            .field("has_sys_var_cache", &self.sys_var_cache.is_some())
            .field("has_session_mgr", &self.session_mgr.is_some())
            .field("has_tidb_table", &self.tidb_table.is_some())
            .field(
                "skip_register_to_dashboard",
                &self.skip_register_to_dashboard,
            )
            .field("has_upgrade_guard", &self.upgrade_guard.is_some())
            .field("meta_read_policy", &self.meta_read_policy)
            .field("stats_lease", &self.stats_lease)
            .finish()
    }
}

impl SyncConfig {
    pub fn new(pd_endpoints: Vec<String>, info: ServerInfo, dag: DagContext) -> SyncConfig {
        SyncConfig {
            pd_endpoints,
            info,
            lease_ttl: Duration::from_secs(90),
            tick: Duration::ZERO,
            mdl_recheck: Duration::from_millis(50),
            limits: Limits::default(),
            dag,
            stall_file: None,
            ported_domain: false,
            use_domain_sync_loop: false,
            acquire_server_id: false,
            enable_32bits_conn_id: true,
            server_id_timing: ServerIdTiming::default(),
            on_server_id_change: None,
            kill_all_connections: None,
            min_start_ts_interval: DEFAULT_MIN_START_TS_INTERVAL,
            sys_var_cache: None,
            session_mgr: None,
            tidb_table: None,
            skip_register_to_dashboard: false,
            upgrade_guard: None,
            meta_read_policy: tidb_domain::MetaReadPolicy::default(),
            stats_lease: tidb_domain::DEFAULT_STATS_LEASE,
        }
    }

    /// Effective background reload cadence: uses [`Self::tick`] when explicitly set (non-zero),
    /// otherwise derives `min(limits.schema_lease / 2, 15s)` via
    /// [`tidb_domain::schema_reload_interval`].
    pub fn effective_tick(&self) -> Duration {
        if self.tick.is_zero() {
            tidb_domain::schema_reload_interval(self.limits.schema_lease)
        } else {
            self.tick
        }
    }
}

/// Fallback empty `SessionManager` used when `SyncConfig::session_mgr` is not supplied
/// (e.g. standalone `poc-domain` tests), so `InfoSyncer::report_min_start_ts` still runs
/// across `MinStartTsTracker`, `InfoCache`, and `get_min_inner_txn_start_ts`.
struct EmptySessionManager;

impl tidb_sessionctx::session_mgr::SessionManager for EmptySessionManager {
    fn show_process_list(&self) -> HashMap<u64, Arc<tidb_sessionctx::session_mgr::ProcessInfo>> {
        HashMap::new()
    }
    fn get_process_info(&self, _id: u64) -> Option<Arc<tidb_sessionctx::session_mgr::ProcessInfo>> {
        None
    }
    fn kill(&self, _connection_id: u64, _query: bool, _max_execution_time: bool, _runaway: bool) {}
    fn kill_all_connections(&self) {}
    fn server_id(&self) -> u64 {
        0
    }
}

/// Narrow KV backend abstraction for [`SchemaSync`] so production (`KvClient`) and unit tests
/// exercise the exact same schema-reload and `mysql.tidb_mdl_info` probe/read paths without
/// unreachable `kv = None` branches.
pub(crate) trait SyncKvBackend: Send + Sync {
    fn current_ts(&self) -> BoxFuture<'_, Result<u64>>;
    fn load_mysql_table_infos<'a>(
        &'a self,
        ts: u64,
        wanted: &'a [&'a str],
        policy: &'a tidb_domain::MetaReadPolicy,
    ) -> BoxFuture<'a, Result<HashMap<String, tidb_model::TableInfo>>>;
    fn load_poc_schema<'a>(
        &'a self,
        ts: u64,
        loaded_version: Option<i64>,
        force_full: bool,
        policy: &'a tidb_domain::MetaReadPolicy,
    ) -> BoxFuture<'a, Result<(i64, Option<InfoSchema>)>>;
    fn read_mdl_rows<'a>(
        &'a self,
        ts: u64,
        schema: &'a InfoSchema,
        dag: &'a DagContext,
        policy: &'a tidb_domain::MetaReadPolicy,
    ) -> BoxFuture<'a, Result<Vec<Vec<Value>>>>;
}

impl SyncKvBackend for KvClient {
    fn current_ts(&self) -> BoxFuture<'_, Result<u64>> {
        let kv = self.clone();
        Box::pin(async move { Ok(kv.current_ts().await?) })
    }

    fn load_mysql_table_infos<'a>(
        &'a self,
        ts: u64,
        wanted: &'a [&'a str],
        policy: &'a tidb_domain::MetaReadPolicy,
    ) -> BoxFuture<'a, Result<HashMap<String, tidb_model::TableInfo>>> {
        let opts = ReadOptions::internal_meta(Some(policy.probe_timeout));
        Box::pin(async move {
            crate::privilege_loader::load_mysql_table_infos_filtered_with_options(
                self, ts, wanted, &opts,
            )
            .await
        })
    }

    fn load_poc_schema<'a>(
        &'a self,
        ts: u64,
        loaded_version: Option<i64>,
        force_full: bool,
        policy: &'a tidb_domain::MetaReadPolicy,
    ) -> BoxFuture<'a, Result<(i64, Option<InfoSchema>)>> {
        let kv = self.clone();
        let probe_opts = ReadOptions::internal_meta(Some(policy.probe_timeout));
        let full_opts = ReadOptions::internal_meta(Some(policy.full_load_timeout));
        Box::pin(async move {
            let mut probe_snapshot = kv.snapshot_with_options(ts, probe_opts);
            let version = MetaReader::new(&mut probe_snapshot)
                .schema_version_with_non_empty_diff()
                .await?;
            let full_load = force_full || loaded_version.is_none_or(|loaded| loaded < version);
            let schema = if full_load {
                let mut full_snapshot = kv.snapshot_with_options(ts, full_opts);
                Some(InfoSchema::load(&mut full_snapshot).await?)
            } else {
                None
            };
            Ok((version, schema))
        })
    }

    fn read_mdl_rows<'a>(
        &'a self,
        ts: u64,
        schema: &'a InfoSchema,
        dag: &'a DagContext,
        policy: &'a tidb_domain::MetaReadPolicy,
    ) -> BoxFuture<'a, Result<Vec<Vec<Value>>>> {
        let kv = self.clone();
        let opts = ReadOptions::internal_meta(Some(policy.probe_timeout));
        Box::pin(async move {
            let lowered = tidb_sql::parse_and_lower(
                "SELECT job_id, version, table_ids FROM mysql.tidb_mdl_info",
            )?;
            let Statement::Select(sel) = &lowered.stmt else {
                unreachable!("a SELECT")
            };
            let plan = tidb_sql::plan_select(
                sel,
                schema,
                PlanContext {
                    current_db: None,
                    params: &[],
                    describe_only: false,
                },
            )?;
            let mut snapshot = kv.snapshot_with_options(ts, opts);
            let cx = ExecContext {
                dag: dag.clone(),
                schema_version: schema.version(),
                killer: None,
                kill_cancel: None,
            };
            Ok(poc_executor::execute(&plan, &mut snapshot, &cx).await?)
        })
    }
}

/// The node's live registration.
struct Registration {
    lease: i64,
    keepalive: Option<JoinHandle<()>>,
    fallback_session: Option<tidb_domain::infosync::EtcdSession>,
}

struct Inner {
    cfg: SyncConfig,
    kv: Arc<dyn SyncKvBackend>,
    storage: Arc<dyn tidb_kv::kv::Storage>,
    etcd: Option<EtcdClient>,
    etcd_backend: Arc<dyn tidb_domain::infosync::EtcdBackend>,
    ctrl_handle: tokio::runtime::Handle,
    registry: Arc<Registry>,
    /// The ported domain (D06.5 part 1), reloaded at the timestamp of every reload in `poc` mode
    /// or sole owner of schema/info/topology sync in `domain` mode; `None` when the new stack is off
    /// and `--schema-sync-engine=poc`.
    ported: Option<Arc<tidb_domain::Domain>>,
    /// Held while registering or deregistering.
    registration: tokio::sync::Mutex<Option<Registration>>,
    /// Serializes refusal revocation vs registration/deregistration (never held across
    /// `notified_*` or loop waits).
    session_lifecycle_lock: tokio::sync::Mutex<()>,
    /// Registration epoch used by `sync_loop` in `domain` mode (`Domain` owns the etcd session).
    domain_reg_epoch: std::sync::atomic::AtomicU64,
    /// JoinHandle of `sync_loop` so `shutdown()` awaits `"loadSchemaInLoop exited."` before
    /// logging `"domain closed"`.
    sync_loop_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    /// Cluster-unique `/tidb/server_id/<id>` lease handle when global kill is enabled.
    server_id_lease: Option<Arc<ServerIdLease>>,
    server_id: Arc<std::sync::atomic::AtomicU64>,
    labels: parking_lot::RwLock<std::collections::BTreeMap<String, String>>,
    /// Ported `InfoSyncer` handling `/tidb/server/info/<ddl_id>`, `/topology/tidb/...`,
    /// 4-way `ReportMinStartTS`, cached `GetDDLOwnerFn`, and `ServerInfoProvider` cluster
    /// discovery. In `domain` mode, owned and driven solely by `Domain`.
    info_syncer: Arc<tidb_domain::infosync::InfoSyncer>,
    server_id_keeper_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    topology_keeper_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    min_start_ts_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    ddl_owner_watcher_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    /// Shared D06.5 Part 2d L1–L4 mixed-cluster upgrade guard.
    upgrade_guard: Arc<tidb_domain::UpgradeGuard>,
    /// Throttles L1 peer `/tidb/server/info/*` checks to `cfg.limits.schema_lease`.
    last_l1_peer_check: parking_lot::Mutex<Option<Instant>>,
    wake: Notify,
    stalled: AtomicBool,
    stop: tokio::sync::watch::Sender<bool>,
}

/// Optional startup/shutdown hooks for testing `--schema-sync-engine=domain` without a real etcd
/// server.
type CustomServerIdHooks = Option<(
    tidb_domain::AcquireServerIdFn,
    tidb_domain::ReleaseServerIdFn,
)>;

/// Handle of the running schema sync.
#[derive(Clone)]
pub struct SchemaSync {
    inner: Arc<Inner>,
}

impl SchemaSync {
    /// Connect to PD's etcd and start the sync tasks on the current Tokio runtime.
    ///
    /// Production callers should prefer [`SchemaSync::start_on`] with `ControlRuntime::handle()`.
    pub async fn start(kv: KvClient, cfg: SyncConfig) -> Result<SchemaSync> {
        Self::start_on(kv, cfg, tokio::runtime::Handle::current()).await
    }

    /// Connect to PD's etcd and start all schema-sync, MDL, `minstartts`, and `/tidb/server_id`
    /// tasks explicitly on `ctrl_handle` (`#474 R-5`, `#542 Part 4`). The node registers itself
    /// once its first reload succeeds; statements use synced mode only after that (see
    /// [`Registry::admit`]).
    pub async fn start_on(
        kv: KvClient,
        cfg: SyncConfig,
        ctrl_handle: tokio::runtime::Handle,
    ) -> Result<SchemaSync> {
        cfg.limits.check().map_err(Error::Other)?;
        let handle = ctrl_handle.clone();
        ctrl_handle
            .spawn(async move {
                let etcd = tidb_store::etcd::connect_etcd_with_global_config(
                    &cfg.pd_endpoints,
                    Duration::from_secs(5),
                    None,
                )
                .await?;
                let etcd_backend = Arc::new(
                    tidb_domain::infosync::EtcdClientBackend::new(
                        etcd.clone(),
                        cfg.pd_endpoints.clone(),
                    )
                    .with_runtime_handle(handle.clone()),
                );
                let storage: Arc<dyn tidb_kv::kv::Storage> = Arc::new(kv.store_driver()?);
                let kv_backend: Arc<dyn SyncKvBackend> = Arc::new(kv);
                Self::start_with_backends_inner(
                    kv_backend,
                    storage,
                    Some(etcd),
                    etcd_backend,
                    cfg,
                    handle,
                    None,
                )
                .await
            })
            .await
            .map_err(|e| Error::Other(format!("schema sync startup task failed: {e}")))?
    }

    async fn start_with_backends_inner(
        kv: Arc<dyn SyncKvBackend>,
        storage: Arc<dyn tidb_kv::kv::Storage>,
        etcd: Option<EtcdClient>,
        etcd_backend: Arc<dyn tidb_domain::infosync::EtcdBackend>,
        mut cfg: SyncConfig,
        ctrl_handle: tokio::runtime::Handle,
        custom_server_id_hooks: CustomServerIdHooks,
    ) -> Result<SchemaSync> {
        cfg.limits.check().map_err(Error::Other)?;
        let use_domain = cfg.use_domain_sync_loop;
        let skip_topology = cfg.skip_register_to_dashboard;
        let server_id_atomic = Arc::new(std::sync::atomic::AtomicU64::new(cfg.info.server_id));
        let released_flag = Arc::new(AtomicBool::new(false));
        let (stop, _) = tokio::sync::watch::channel(false);
        let registry = Registry::new(cfg.limits);
        let upgrade_guard = cfg
            .upgrade_guard
            .clone()
            .unwrap_or_else(|| Arc::new(tidb_domain::UpgradeGuard::new()));
        let ported = should_build_ported_domain(&cfg).then(|| {
            let domain = Arc::new(tidb_domain::new_domain_with_lease_and_guard(
                Arc::clone(&storage),
                cfg.limits.schema_lease,
                Arc::clone(&upgrade_guard),
            ));
            if let Some(cache) = &cfg.sys_var_cache {
                domain.set_sys_var_cache(Arc::clone(cache));
            }
            if let Some(table) = &cfg.tidb_table {
                domain.set_tidb_table(Arc::clone(table));
            }
            domain.set_ctrl_handle(ctrl_handle.clone());
            if let Some(tikv_store) = Arc::clone(&storage)
                .into_any_arc()
                .and_then(|a| a.downcast::<tidb_store::driver::TikvStore>().ok())
            {
                let bind_store: Arc<dyn tidb_domain::BindInfoStore> = Arc::new(
                    tidb_store::bind_info::TikvBindInfoStore::new(Arc::clone(tikv_store.client())),
                );
                domain.set_bind_info_store(Some(bind_store));
                let rt = tidb_store::cached_table::new_tikv_table_cache_runtime(
                    tikv_store,
                    domain.info_cache_arc(),
                    ctrl_handle.clone(),
                    domain.table_cache_shutdown_token(),
                );
                domain.set_table_cache_runtime(rt);
            }
            domain.set_meta_read_policy(cfg.meta_read_policy.clone());
            domain.set_stats_lease(Some(cfg.stats_lease));
            domain
        });
        if ported.is_some() {
            // `Domain`'s validator is the sole log emitter when `ported` is active
            // (PoC's adapter never emits Prometheus metrics in any mode).
            registry.set_validator_emit_logs(false);
        }

        let server_id_lease = if cfg.acquire_server_id
            && let Some(etcd_cli) = etcd.as_ref()
        {
            let user_cb = cfg.on_server_id_change.clone();
            let sid_for_cb = Arc::clone(&server_id_atomic);
            let ported_for_cb = ported.as_ref().map(Arc::downgrade);
            let released_for_cb = Arc::clone(&released_flag);
            let combined_cb: Option<ServerIdChangeFn> = Some(Arc::new(move |id, valid| {
                if valid {
                    sid_for_cb.store(id, Ordering::SeqCst);
                } else {
                    sid_for_cb.store(0, Ordering::SeqCst);
                }
                if use_domain && let Some(dom) = ported_for_cb.as_ref().and_then(|w| w.upgrade()) {
                    let lost_pd = !valid && !released_for_cb.load(Ordering::SeqCst);
                    let store_id = if released_for_cb.load(Ordering::SeqCst) {
                        0
                    } else {
                        id
                    };
                    dom.sync_server_id(store_id, lost_pd);
                }
                if let Some(cb) = &user_cb {
                    cb(id, valid);
                }
            }));
            let lease = Arc::new(ServerIdLease::new(
                etcd_cli.clone(),
                cfg.enable_32bits_conn_id,
                cfg.server_id_timing,
                combined_cb,
                cfg.kill_all_connections.clone(),
            ));
            if !use_domain {
                // Legacy `--schema-sync-engine=poc`: `SchemaSync` acquires `/tidb/server_id` directly.
                match lease.acquire_server_id().await {
                    Ok(id) => {
                        cfg.info.server_id = id;
                    }
                    Err(e) => {
                        let err_str = e.to_string();
                        tidb_base::log_error!(
                            "acquire serverID failed",
                            "error" => err_str.as_str()
                        );
                        lease.mark_lost_connection_to_pd();
                        cfg.info.server_id = 0;
                    }
                }
                server_id_atomic.store(cfg.info.server_id, Ordering::SeqCst);
            }
            Some(lease)
        } else {
            None
        };

        let mut initial_labels = cfg.info.labels.clone();
        crate::serverinfo::enforce_read_only_label(&mut initial_labels);
        let mut initial_info = cfg.info.clone();
        initial_info.labels = initial_labels.clone();
        let sid_for_getter = Arc::clone(&server_id_atomic);
        initial_info.server_id_getter =
            Some(Arc::new(move || sid_for_getter.load(Ordering::SeqCst)));

        let info_cache = ported
            .as_ref()
            .map(|d| d.info_cache_arc() as Arc<dyn tidb_domain::infosync::InfoSchemaMinTs>);
        let info_syncer = tidb_domain::infosync::InfoSyncer::new_unregistered(
            initial_info,
            Some(Arc::clone(&etcd_backend)),
            Some(Arc::clone(&etcd_backend)),
            info_cache,
        );
        info_syncer.set_upgrade_guard(Some(Arc::clone(&upgrade_guard)));
        let session_mgr = cfg
            .session_mgr
            .clone()
            .unwrap_or_else(|| Arc::new(EmptySessionManager));
        info_syncer.set_session_manager(session_mgr);
        let tracker_for_syncer = Arc::clone(registry.min_start_ts_tracker());
        info_syncer.set_extra_min_start_ts_fn(Some(Arc::new(move || {
            tracker_for_syncer.active_start_ts()
        })));

        let inner = Arc::new(Inner {
            registry,
            ported,
            cfg,
            kv,
            storage,
            etcd,
            etcd_backend,
            ctrl_handle: ctrl_handle.clone(),
            registration: tokio::sync::Mutex::new(None),
            session_lifecycle_lock: tokio::sync::Mutex::new(()),
            domain_reg_epoch: std::sync::atomic::AtomicU64::new(0),
            sync_loop_handle: tokio::sync::Mutex::new(None),
            server_id_lease: server_id_lease.clone(),
            server_id: server_id_atomic,
            labels: parking_lot::RwLock::new(initial_labels),
            info_syncer: Arc::clone(&info_syncer),
            server_id_keeper_handle: tokio::sync::Mutex::new(None),
            topology_keeper_handle: tokio::sync::Mutex::new(None),
            min_start_ts_handle: tokio::sync::Mutex::new(None),
            ddl_owner_watcher_handle: tokio::sync::Mutex::new(None),
            upgrade_guard: Arc::clone(&upgrade_guard),
            last_l1_peer_check: parking_lot::Mutex::new(None),
            wake: Notify::new(),
            stalled: AtomicBool::new(false),
            stop: stop.clone(),
        });
        let weak_inner = Arc::downgrade(&inner);
        upgrade_guard.set_on_refusal(Some(Arc::new(move || {
            if let Some(inner) = weak_inner.upgrade() {
                inner.wake.notify_one();
            }
        })));

        if use_domain {
            // `--schema-sync-engine=domain`: `Domain` is the SOLE owner of `InfoSyncer` sessions
            // (`/tidb/server/info`, `/tidb/server/minstartts`, `/topology/tidb`), `EtcdSchemaSyncer`
            // (`/tidb/ddl/all_schema_versions`, `/tidb/ddl/global_schema_version`), `acquire_server_id`
            // / `release_server_id`, and `load_schema_in_loop` / `info_syncer_keeper` /
            // `topology_syncer_keeper`.
            let gc_max_wait_secs = gc_max_wait_time_secs(inner.cfg.sys_var_cache.as_deref());
            tidb_sessionctx::variable::tidb_vars::GCMaxWaitTime
                .store(gc_max_wait_secs, Ordering::SeqCst);
            let ported = inner
                .ported
                .as_ref()
                .expect("ported domain built when use_domain_sync_loop is true");
            let inner_for_wake = Arc::clone(&inner);
            let syncer = Arc::new(
                tidb_domain::new_etcd_syncer(
                    Arc::clone(&inner.etcd_backend),
                    inner.cfg.info.ddl_id.clone(),
                )
                .with_runtime_handle(inner.ctrl_handle.clone())
                .with_on_global_version(Arc::new(move || {
                    inner_for_wake.wake.notify_one();
                })),
            );
            // Preserve the two-version bound under MDL OFF while PoC statements coexist.
            let inner_for_gate = Arc::clone(&inner);
            ported.set_self_version_gate(Some(Arc::new(move |ver| {
                domain_self_version_gate_ready(
                    inner_for_gate.is_stalled(),
                    &inner_for_gate.registry,
                    ver,
                )
            })));
            // Enforce dual-stack MDL invariants across active schema consumers and PoC
            // explicit read-only transactions when MDL is ON (`#549` #1).
            let inner_for_mdl = Arc::clone(&inner);
            ported.set_dual_stack_mdl_filter(Some(Arc::new(move |jobs_ver_map, jobs_ids_map| {
                filter_dual_stack_mdl_jobs(
                    inner_for_mdl.is_stalled(),
                    &inner_for_mdl.registry,
                    jobs_ver_map,
                    jobs_ids_map,
                );
            })));
            let reg_on_close = Arc::clone(&inner.registry);
            ported.set_on_close(move || {
                let _ = reg_on_close.deregister();
            });
            let (acquire_fn, release_fn) = if let Some((acq, rel)) = custom_server_id_hooks {
                let sid_acq = Arc::clone(&inner.server_id);
                let acq_wrapped: tidb_domain::AcquireServerIdFn = Arc::new(move || {
                    let acq = Arc::clone(&acq);
                    let sid = Arc::clone(&sid_acq);
                    Box::pin(async move {
                        match acq().await {
                            Ok(id) => {
                                sid.store(id, Ordering::SeqCst);
                                Ok(id)
                            }
                            Err(e) => {
                                sid.store(0, Ordering::SeqCst);
                                Err(e)
                            }
                        }
                    })
                });
                let sid_rel = Arc::clone(&inner.server_id);
                let released_rel = Arc::clone(&released_flag);
                let ported_rel = Arc::downgrade(ported);
                let rel_wrapped: tidb_domain::ReleaseServerIdFn = Arc::new(move || {
                    let rel = Arc::clone(&rel);
                    let sid = Arc::clone(&sid_rel);
                    let released = Arc::clone(&released_rel);
                    let ported = ported_rel.clone();
                    Box::pin(async move {
                        released.store(true, Ordering::SeqCst);
                        rel().await;
                        sid.store(0, Ordering::SeqCst);
                        if let Some(dom) = ported.upgrade() {
                            dom.sync_server_id(0, false);
                        }
                    })
                });
                (Some(acq_wrapped), Some(rel_wrapped))
            } else if let Some(lease) = &inner.server_id_lease {
                let lease_acq = Arc::clone(lease);
                let sid_acq = Arc::clone(&inner.server_id);
                let acq: tidb_domain::AcquireServerIdFn = Arc::new(move || {
                    let lease = Arc::clone(&lease_acq);
                    let sid = Arc::clone(&sid_acq);
                    Box::pin(async move {
                        match lease.acquire_server_id().await {
                            Ok(id) => {
                                sid.store(id, Ordering::SeqCst);
                                Ok(id)
                            }
                            Err(e) => {
                                lease.mark_lost_connection_to_pd();
                                sid.store(0, Ordering::SeqCst);
                                Err(tidb_base::errors::new(e.to_string()))
                            }
                        }
                    })
                });
                let lease_rel = Arc::clone(lease);
                let sid_rel = Arc::clone(&inner.server_id);
                let released_rel = Arc::clone(&released_flag);
                let ported_rel = Arc::downgrade(ported);
                let rel: tidb_domain::ReleaseServerIdFn = Arc::new(move || {
                    let lease = Arc::clone(&lease_rel);
                    let sid = Arc::clone(&sid_rel);
                    let released = Arc::clone(&released_rel);
                    let ported = ported_rel.clone();
                    Box::pin(async move {
                        released.store(true, Ordering::SeqCst);
                        lease.release_server_id().await;
                        sid.store(0, Ordering::SeqCst);
                        if let Some(dom) = ported.upgrade() {
                            dom.sync_server_id(0, false);
                        }
                    })
                });
                (Some(acq), Some(rel))
            } else {
                (None, None)
            };
            if let Err(e) = ported
                .init(tidb_domain::DomainInitConfig {
                    info_syncer: Some(Arc::clone(&inner.info_syncer)),
                    schema_syncer: Some(syncer as Arc<dyn tidb_domain::SchemaSyncer>),
                    skip_register_to_dashboard: skip_topology,
                    external_registration_owner: false,
                    enable_owner_election: false,
                    acquire_server_id: acquire_fn,
                    release_server_id: release_fn,
                })
                .await
            {
                ported.close().await;
                return Err(Error::Other(format!("domain init: {e}")));
            }
            inner.server_id.store(ported.server_id(), Ordering::SeqCst);
            inner
                .registry
                .ported_reloaded(ported.info_schema().is_some());
            if let Err(e) = ported.start(&inner.ctrl_handle) {
                ported.close().await;
                return Err(Error::Other(format!("domain start: {e}")));
            }
        } else {
            // `--schema-sync-engine=poc`: `SchemaSync` owns etcd registration, topology, and
            // `minstartts`; `Domain`'s keepers (`init`/`start`/`close`) are NEVER started.
            if !skip_topology {
                if let Err(e) = inner.info_syncer.restart_topology().await {
                    return Err(Error::Other(format!("store topology info: {e}")));
                }
                let topo_handle = inner.ctrl_handle.spawn(inner.clone().topology_keeper());
                *inner.topology_keeper_handle.lock().await = Some(topo_handle);
            }
            inner
                .ctrl_handle
                .spawn(inner.clone().watch_global_version());
            let min_ts_handle = inner
                .ctrl_handle
                .spawn(inner.clone().report_min_start_ts_loop());
            *inner.min_start_ts_handle.lock().await = Some(min_ts_handle);
        }

        let ddl_owner_handle = inner
            .ctrl_handle
            .spawn(Arc::clone(&inner.info_syncer).watch_ddl_owner_loop(stop.subscribe()));
        *inner.ddl_owner_watcher_handle.lock().await = Some(ddl_owner_handle);
        if let Some(lease) = server_id_lease {
            let inner_for_restore = Arc::clone(&inner);
            let lease_for_restore = Arc::clone(&lease);
            let on_restored: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                let inner = Arc::clone(&inner_for_restore);
                let new_id = lease_for_restore.server_id();
                inner.server_id.store(new_id, Ordering::SeqCst);
                if inner.cfg.use_domain_sync_loop
                    && let Some(ported) = &inner.ported
                {
                    ported.sync_server_id(new_id, false);
                    let info_syncer = Arc::clone(&inner.info_syncer);
                    inner.ctrl_handle.spawn(async move {
                        if let Err(err) = info_syncer.store_server_info().await {
                            tidb_base::log_error!("StoreServerInfo failed", "error" => &err);
                        }
                    });
                } else {
                    let rt = inner.ctrl_handle.clone();
                    rt.spawn(async move {
                        inner.store_server_info().await;
                    });
                }
            });
            let keeper_handle =
                lease.spawn_keeper_on(&inner.ctrl_handle, stop.subscribe(), on_restored);
            *inner.server_id_keeper_handle.lock().await = Some(keeper_handle);
        }
        let loop_handle = inner.ctrl_handle.spawn(inner.clone().sync_loop());
        *inner.sync_loop_handle.lock().await = Some(loop_handle);
        inner.ctrl_handle.spawn(inner.clone().watchdog());
        tidb_base::log_info!(
            "schema sync started",
            "ddl_id" => inner.cfg.info.ddl_id.as_str(),
            "ip" => inner.cfg.info.ip.as_str(),
            "port" => inner.cfg.info.listening_port,
        );
        Ok(SchemaSync { inner })
    }

    /// The ported domain the new stack's sessions take their InfoSchema from.
    /// `None` when the new stack is off.
    pub fn ported_domain(&self) -> Option<&Arc<tidb_domain::Domain>> {
        self.inner.ported.as_ref()
    }

    pub fn registry(&self) -> &Arc<Registry> {
        &self.inner.registry
    }

    /// Returns the shared D06.5 Part 2d [`tidb_domain::UpgradeGuard`].
    pub fn upgrade_guard(&self) -> &Arc<tidb_domain::UpgradeGuard> {
        &self.inner.upgrade_guard
    }

    /// Active `start_ts` tracker reported to `/tidb/server/minstartts/<ddl_id>`.
    pub fn min_start_ts_tracker(&self) -> &Arc<MinStartTsTracker> {
        self.inner.registry.min_start_ts_tracker()
    }

    /// Computes and writes `/tidb/server/minstartts/<ddl_id>` once using the current etcd
    /// registration lease (`Ok(None)` when not currently registered).
    pub async fn report_min_start_ts_now(&self) -> Result<Option<u64>> {
        self.inner.report_min_start_ts_now().await
    }

    pub fn ddl_id(&self) -> &str {
        &self.inner.cfg.info.ddl_id
    }

    /// Updates dynamic server labels (preserving `"role": "read-only"`), republishes
    /// `/tidb/server/info/<ddl_id>` under the active registration lease, and refreshes
    /// `/topology/tidb/<ip>:<listening_port>/info` via the shared `InfoSyncer` (single etcd PUT).
    pub async fn update_server_labels(
        &self,
        labels: std::collections::BTreeMap<String, String>,
    ) -> Result<()> {
        self.inner
            .info_syncer
            .update_server_label_inner(&labels)
            .await
            .map_err(|e| Error::Other(e.to_string()))?;
        let updated = self
            .inner
            .info_syncer
            .get_local_server_info()
            .labels
            .clone();
        *self.inner.labels.write() = updated;
        Ok(())
    }

    /// Returns the live [`tidb_domain::infosync::InfoSyncer`] owned by this `SchemaSync` so the
    /// server can install it as the process-global `InfoSyncer` and `ServerInfoProvider`.
    pub fn info_syncer(&self) -> Arc<tidb_domain::infosync::InfoSyncer> {
        Arc::clone(&self.inner.info_syncer)
    }

    /// Returns the zero-blocking cached DDL owner callback backed by `watch_ddl_owner_loop`.
    pub fn ddl_owner_fn(&self) -> tidb_domain::infosync::GetDDLOwnerFn {
        self.inner.info_syncer.ddl_owner_fn()
    }

    /// Returns a [`tidb_kv::ServerInfoProvider`] backed by this `SchemaSync`'s `InfoSyncer`
    /// reading `/tidb/server/info` from etcd (D07.2-1).
    pub fn server_info_provider(&self) -> Arc<dyn tidb_kv::ServerInfoProvider> {
        Arc::clone(&self.inner.info_syncer) as Arc<dyn tidb_kv::ServerInfoProvider>
    }

    /// Returns this node's currently active cluster `server_id` (`0` if unleased).
    pub fn server_id(&self) -> u64 {
        if self.inner.cfg.use_domain_sync_loop
            && let Some(ported) = &self.inner.ported
        {
            return ported.server_id();
        }
        self.inner.server_id.load(Ordering::SeqCst)
    }

    /// Returns `true` when cluster global-kill is enabled and PD lease connectivity is lost
    /// or initial `/tidb/server_id` acquisition failed.
    pub fn is_lost_connection_to_pd(&self) -> bool {
        if self.inner.cfg.use_domain_sync_loop
            && let Some(ported) = &self.inner.ported
            && ported.is_lost_connection_to_pd()
        {
            return true;
        }
        self.inner
            .server_id_lease
            .as_ref()
            .is_some_and(|l| l.is_lost_connection_to_pd())
    }

    /// Returns the underlying [`ServerIdLease`] if cluster `server_id` tracking is enabled.
    pub fn server_id_lease(&self) -> Option<&Arc<ServerIdLease>> {
        self.inner.server_id_lease.as_ref()
    }

    /// Resolves `target_server_id`'s status/RPC URL (`http://ip:status_port`) from etcd.
    pub async fn lookup_server_rpc_url(&self, target_server_id: u64) -> Result<Option<String>> {
        let Some(etcd) = self.inner.etcd() else {
            return Ok(None);
        };
        find_server_rpc_url(&etcd, target_server_id)
            .await
            .map_err(Error::Base)
    }

    /// Test hook: stop (or resume) the sync loop as if it were stuck.
    pub fn set_stalled(&self, stalled: bool) {
        self.inner.stalled.store(stalled, Ordering::SeqCst);
        self.inner.wake.notify_one();
        if self.inner.cfg.use_domain_sync_loop
            && let Some(ported) = &self.inner.ported
        {
            ported.notify_mdl_check();
        }
    }

    /// Wait until statements can use synced mode (or `timeout` passes).
    pub async fn wait_admissible(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if self.inner.registry.admissible(Instant::now()) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    /// Graceful shutdown: stop the tasks, leave synced mode and delete this node's keys (by
    /// revoking the lease), so DDL stops waiting for it at once.
    pub async fn shutdown(&self) {
        let inner = Arc::clone(&self.inner);
        let handle = inner.ctrl_handle.clone();
        let _ = handle
            .spawn(async move {
                let started = Instant::now();
                inner.stop.send_replace(true);
                inner.wake.notify_one();
                if let Some(mut ddl_w) = inner.ddl_owner_watcher_handle.lock().await.take()
                    && tokio::time::timeout(Duration::from_secs(5), &mut ddl_w)
                        .await
                        .is_err()
                {
                    ddl_w.abort();
                    let _ = ddl_w.await;
                }
                if let Some(mut keeper) = inner.server_id_keeper_handle.lock().await.take()
                    && tokio::time::timeout(Duration::from_secs(5), &mut keeper)
                        .await
                        .is_err()
                {
                    keeper.abort();
                    let _ = keeper.await;
                }
                if let Some(loop_h) = inner.sync_loop_handle.lock().await.take() {
                    let _ = tokio::time::timeout(Duration::from_secs(5), loop_h).await;
                }
                if inner.cfg.use_domain_sync_loop
                    && let Some(ported) = &inner.ported
                {
                    // `--schema-sync-engine=domain`: `Domain::close` is the sole owner of
                    // server info / minstartts / topology cleanup, `release_server_id`,
                    // closing keeper loops and `EtcdSchemaSyncer`, `on_close`, and the
                    // `"domain closed"` log.
                    ported.close().await;
                    return;
                }
                if let Some(mut topo) = inner.topology_keeper_handle.lock().await.take()
                    && tokio::time::timeout(Duration::from_secs(5), &mut topo)
                        .await
                        .is_err()
                {
                    topo.abort();
                    let _ = topo.await;
                }
                if let Some(mut min_ts_h) = inner.min_start_ts_handle.lock().await.take()
                    && tokio::time::timeout(Duration::from_secs(5), &mut min_ts_h)
                        .await
                        .is_err()
                {
                    min_ts_h.abort();
                    let _ = min_ts_h.await;
                }
                if !inner.cfg.skip_register_to_dashboard {
                    inner.info_syncer.remove_topology_info().await;
                }
                if let Some(lease) = &inner.server_id_lease {
                    lease.release_server_id().await;
                }
                inner.deregister("shutdown").await;
                tidb_base::log_info!("domain closed", "take time" => started.elapsed());
            })
            .await;
    }
}

impl Inner {
    fn etcd(&self) -> Option<EtcdClient> {
        self.etcd.clone()
    }

    fn stopped(&self) -> bool {
        *self.stop.borrow()
    }

    /// Keeps `/topology/tidb/<ip>:<listening_port>/{info,ttl}` refreshed every 30s and restarts
    /// the 45s topology session if keepalive expires (Go `pkg/domain/domain.go:966-992`).
    async fn topology_keeper(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(tidb_domain::infosync::TopologyTimeToRefresh);
        ticker.tick().await;
        let mut topo_done = self.info_syncer.topology_done();
        let mut stop_rx = self.stop.subscribe();
        loop {
            if *stop_rx.borrow() {
                break;
            }
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    if let Err(err) = self.info_syncer.store_topology_info().await {
                        tidb_base::log_error!(
                            "refresh topology in loop failed",
                            "error" => &err,
                        );
                    }
                }
                res = topo_done.changed() => {
                    if res.is_err() || *topo_done.borrow() {
                        tidb_base::log_info!("server topology syncer need to restart");
                        match self.info_syncer.restart_topology().await {
                            Ok(()) => {
                                topo_done = self.info_syncer.topology_done();
                                tidb_base::log_info!("server topology syncer restarted");
                            }
                            Err(err) => {
                                tidb_base::log_error!(
                                    "server topology syncer restart failed",
                                    "error" => &err,
                                );
                                tokio::select! {
                                    _ = stop_rx.changed() => {
                                        if *stop_rx.borrow() {
                                            break;
                                        }
                                    }
                                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                                }
                            }
                        }
                    }
                }
            }
        }
        tidb_base::log_info!("topologySyncerKeeper exited.");
    }

    fn is_stalled(&self) -> bool {
        self.stalled.load(Ordering::SeqCst)
            || self.cfg.stall_file.as_ref().is_some_and(|p| p.exists())
    }

    /// Keep [`Registry`] informed of `global_schema_version` and wake the sync loop on every
    /// change (Go: `GlobalVersionCh`).
    async fn watch_global_version(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        while !self.stopped() {
            if let Err(e) = self.watch_once(&mut stop).await {
                let err_str = e.to_string();
                tidb_base::log_warn!(
                    "watch of global_schema_version failed; retrying",
                    "error" => err_str.as_str(),
                );
            }
            if self.stopped() {
                break;
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = stop.changed() => {}
            }
        }
    }

    async fn watch_once(&self, stop: &mut tokio::sync::watch::Receiver<bool>) -> Result<()> {
        let Some(mut etcd) = self.etcd() else {
            let mut rx = self
                .etcd_backend
                .watch_key(keys::GLOBAL_SCHEMA_VERSION)
                .await
                .map_err(|e| Error::Other(e.to_string()))?;
            loop {
                tokio::select! {
                    ev = rx.recv() => {
                        match ev {
                            Some(()) => {
                                if let Ok(kvs) = self
                                    .etcd_backend
                                    .get(keys::GLOBAL_SCHEMA_VERSION, false, false, ETCD_OP_TIMEOUT)
                                    .await
                                    && let Some(kv) = kvs.first()
                                {
                                    self.note_global(&kv.value);
                                } else {
                                    self.wake.notify_one();
                                }
                            }
                            None => return Err(Error::Other("watch stream ended".to_owned())),
                        }
                    }
                    _ = stop.changed() => return Ok(()),
                }
            }
        };
        let resp = timeout(etcd.get(keys::GLOBAL_SCHEMA_VERSION, None)).await?;
        let revision = resp.header().map_or(0, |h| h.revision());
        if let Some(kv) = resp.kvs().first() {
            self.note_global(kv.value());
        }
        let (_watcher, mut stream) = timeout(etcd.watch(
            keys::GLOBAL_SCHEMA_VERSION,
            Some(WatchOptions::new().with_start_revision(revision + 1)),
        ))
        .await?;
        loop {
            let msg = tokio::select! {
                m = stream.message() => m?,
                _ = stop.changed() => return Ok(()),
            };
            let Some(msg) = msg else {
                return Err(Error::Other("watch stream ended".to_owned()));
            };
            for event in msg.events() {
                if let Some(kv) = event.kv() {
                    self.note_global(kv.value());
                }
            }
            if msg.canceled() {
                return Err(Error::Other("watch canceled".to_owned()));
            }
        }
    }

    fn note_global(&self, value: &[u8]) {
        match std::str::from_utf8(value)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
        {
            Some(v) => {
                tidb_base::log_debug!("global schema version", "version" => v);
                self.registry.note_global(v, Instant::now());
                self.wake.notify_one();
            }
            None => tidb_base::log_warn!("bad global_schema_version", "value" => value),
        }
    }

    /// The sync loop (Go: `loadSchemaInLoop` + `mdlCheckLoop`). A *full cycle* reloads the
    /// schema at a fresh TSO when the version changed, registers the node if needed, and
    /// re-reads `mysql.tidb_mdl_info`; it runs on every global-version change and every
    /// `tick`. Between full cycles, while some job is held back by an in-flight statement,
    /// the registry is re-checked every `mdl_recheck`.
    async fn sync_loop(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        let mut jobs: Vec<MdlJob> = Vec::new();
        let mut reported: HashMap<i64, i64> = HashMap::new();
        let mut self_version_put: Option<i64> = None;
        let mut pending = false;
        let mut force_full = true;
        let mut last_full: Option<Instant> = None;
        let mut handled_refusal_gen = 0u64;
        let mut backoff = tidb_domain::RefusalBackoff::new(self.cfg.limits.schema_lease);
        loop {
            if self.stopped() {
                if !self.cfg.use_domain_sync_loop {
                    tidb_base::log_info!("loadSchemaInLoop exited.");
                }
                return;
            }
            let was_refused = self.upgrade_guard.is_refused();
            if was_refused {
                self.revoke_and_deregister_for_refusal(&mut handled_refusal_gen)
                    .await;
                let probe_schema = !self.cfg.use_domain_sync_loop
                    && self.upgrade_guard.needs_schema_recovery_probe();
                let probe_mdl =
                    !self.cfg.use_domain_sync_loop && self.upgrade_guard.has_mdl_refusal();
                backoff.on_refused(tokio::time::Instant::now(), probe_schema || probe_mdl);
            } else {
                backoff.on_non_refused(tokio::time::Instant::now());
            }

            // Register wakeup interest BEFORE re-evaluating `is_refused()` so clearances or
            // new refusals arriving during revoke can never be lost before `select!`.
            let recovered = self.upgrade_guard.notified_recovered();
            tokio::pin!(recovered);
            recovered.as_mut().enable();
            let refused_notified = self.upgrade_guard.notified_refusal();
            tokio::pin!(refused_notified);
            refused_notified.as_mut().enable();

            let refused = self.upgrade_guard.is_refused();
            if refused != was_refused {
                if !refused {
                    force_full = true;
                }
                continue;
            }
            if refused {
                let probe_schema = !self.cfg.use_domain_sync_loop
                    && self.upgrade_guard.needs_schema_recovery_probe();
                let probe_mdl =
                    !self.cfg.use_domain_sync_loop && self.upgrade_guard.has_mdl_refusal();
                if self.registry.is_registered()
                    || (self.upgrade_guard.refusal_generation() != handled_refusal_gen
                        && self.upgrade_guard.refusal_generation() != 0)
                    || backoff.needs_rearm(probe_schema || probe_mdl)
                {
                    continue;
                }
                tokio::select! {
                    biased;
                    _ = stop.changed() => {}
                    _ = &mut recovered => {
                        backoff.on_non_refused(tokio::time::Instant::now());
                        force_full = true;
                        continue;
                    }
                    _ = &mut refused_notified => {
                        continue;
                    }
                    _ = async {
                        if let Some(deadline) = backoff.next_deadline() {
                            tokio::time::sleep_until(deadline).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {
                        if backoff.armed_active_probe() {
                            self.run_refusal_recovery_probe(probe_schema, probe_mdl)
                                .await;
                            let still_refused = self.upgrade_guard.is_refused();
                            let still_need = still_refused
                                && !self.cfg.use_domain_sync_loop
                                && (self.upgrade_guard.needs_schema_recovery_probe()
                                    || self.upgrade_guard.has_mdl_refusal());
                            backoff.on_probe_finished(
                                tokio::time::Instant::now(),
                                still_refused,
                                still_need,
                            );
                            if !still_refused {
                                force_full = true;
                            }
                        } else {
                            backoff.on_fallback_fired(tokio::time::Instant::now());
                        }
                        continue;
                    }
                }
                if self.stopped() {
                    if !self.cfg.use_domain_sync_loop {
                        tidb_base::log_info!("loadSchemaInLoop exited.");
                    }
                    return;
                }
                continue;
            }

            if !force_full {
                let delay = if pending {
                    self.cfg.mdl_recheck
                } else {
                    self.cfg.effective_tick()
                };
                tokio::select! {
                    biased;
                    _ = stop.changed() => {}
                    _ = &mut refused_notified => {}
                    _ = &mut recovered => force_full = true,
                    _ = self.wake.notified() => force_full = true,
                    _ = tokio::time::sleep(delay) => {}
                }
            }
            if self.stopped() {
                if !self.cfg.use_domain_sync_loop {
                    tidb_base::log_info!("loadSchemaInLoop exited.");
                }
                return;
            }
            if self.upgrade_guard.is_refused() {
                continue;
            }
            if self.is_stalled() {
                force_full = false;
                pending = false;
                continue;
            }
            let full =
                force_full || last_full.is_none_or(|t| t.elapsed() >= self.cfg.effective_tick());
            force_full = false;
            let started = Instant::now();
            if full {
                last_full = Some(started);
                if let Err(e) = self.reload().await {
                    let err_str = e.to_string();
                    tidb_base::log_warn!("schema reload failed", "error" => err_str.as_str());
                    if self.upgrade_guard.is_refused() {
                        self.revoke_and_deregister_for_refusal(&mut handled_refusal_gen)
                            .await;
                    }
                    continue;
                }
                if self.upgrade_guard.is_refused() {
                    self.revoke_and_deregister_for_refusal(&mut handled_refusal_gen)
                        .await;
                    continue;
                }
                if !self.registry.is_registered() {
                    match self.register().await {
                        // Reload again at a TSO taken after the keys are visible.
                        Ok(()) => {
                            force_full = true;
                            if should_poc_put_self_version(&self.cfg) {
                                self_version_put = self.registry.loaded_version();
                            }
                        }
                        Err(e) => {
                            let err_str = e.to_string();
                            tidb_base::log_warn!(
                                "registering in etcd failed",
                                "error" => err_str.as_str(),
                            );
                        }
                    }
                    continue;
                }
                if self.cfg.use_domain_sync_loop {
                    let info_done = *self.info_syncer.done().borrow();
                    let syncer_done = self
                        .ported
                        .as_ref()
                        .and_then(|d| d.schema_syncer())
                        .is_none_or(|s| *s.done().borrow());
                    let epoch = self.domain_reg_epoch.load(Ordering::SeqCst);
                    if info_done || syncer_done {
                        self.registry.lease_lost(epoch);
                        continue;
                    }
                    self.registry
                        .lease_renewed(epoch, started + self.cfg.lease_ttl);
                    // Rule 11 single owner: `Domain::mdl_check_loop` exclusively reads
                    // `mysql.tidb_mdl_info` and reports `/tidb/ddl/all_schema_by_job_versions`.
                    // Wake it immediately after PoC Registry's reload so parity-held jobs proceed.
                    if let Some(ported) = &self.ported {
                        ported.notify_mdl_check();
                    }
                } else {
                    match self.read_mdl_jobs().await {
                        Ok(j) => jobs = j,
                        Err(e) => {
                            let err_str = e.to_string();
                            tidb_base::log_warn!(
                                "reading mysql.tidb_mdl_info failed",
                                "error" => err_str.as_str(),
                            );
                            if self.upgrade_guard.is_refused() {
                                self.revoke_and_deregister_for_refusal(&mut handled_refusal_gen)
                                    .await;
                            }
                            continue;
                        }
                    }
                }
            }
            if self.upgrade_guard.is_refused() || !self.registry.is_registered() {
                continue;
            }
            let mut ok = true;
            let mut self_pending = false;
            let loaded = self.registry.loaded_version();
            if loaded > self_version_put
                && let Some(v) = loaded
            {
                if should_poc_put_self_version(&self.cfg) {
                    if !self.registry.drained_below(v) {
                        self_pending = true;
                    } else {
                        match self.put_self_version(v).await {
                            Ok(()) => self_version_put = loaded,
                            Err(e) => {
                                ok = false;
                                let err_str = e.to_string();
                                tidb_base::log_warn!(
                                    "updating all_schema_versions failed",
                                    "error" => err_str.as_str(),
                                );
                            }
                        }
                    }
                } else if !tidb_sessionctx::variable::tidb_vars::EnableMDL.load(Ordering::SeqCst)
                    && let Some(ported) = &self.ported
                {
                    match ported.report_self_version_if_ready(v).await {
                        Ok(true) => self_version_put = loaded,
                        Ok(false) => self_pending = true,
                        Err(e) => {
                            ok = false;
                            let err_str = e.to_string();
                            tidb_base::log_warn!(
                                "updating all_schema_versions failed",
                                "error" => err_str.as_str(),
                            );
                        }
                    }
                }
            }
            let (still_pending, report_ok) = if self.cfg.use_domain_sync_loop {
                // Rule 11 single owner: suppress PoC `report()` when `Domain` owns MDL loop.
                (false, true)
            } else {
                self.report(&jobs, &mut reported).await
            };
            pending = still_pending || self_pending;
            if full && ok && report_ok {
                self.registry.cycle_completed(started);
            }
        }
    }

    /// Reload the schema at a fresh TSO if its version changed (full reload; Go applies schema
    /// diffs incrementally). The version is the one whose diff exists, as in ADR 0003.
    ///
    /// Every successful reload renews the schema lease at its TSO, whether or not the version
    /// changed (Go: `Domain.Reload` calls `SchemaValidator.Update` "despite it is cache or
    /// not").
    async fn reload(&self) -> Result<()> {
        self.reload_with_options(false).await
    }

    async fn reload_with_options(&self, force_poc_full: bool) -> Result<()> {
        let requested_at = Instant::now();
        let last_ts = parking_lot::Mutex::new(None);
        let mut stop_rx = self.stop.subscribe();
        let poc_res: Result<()> = self
            .cfg
            .meta_read_policy
            .retry_budgeted(
                self.cfg.limits.schema_lease,
                Some(&mut stop_rx),
                crate::privilege_loader::is_retryable_poc_error,
                || async {
                    let ts = self.kv.current_ts().await?;
                    *last_ts.lock() = Some(ts);
                    let loaded = self.registry.loaded_version();
                    let old_version = loaded.unwrap_or(0);
                    let (_, maybe_schema) = self
                        .kv
                        .load_poc_schema(ts, loaded, force_poc_full, &self.cfg.meta_read_policy)
                        .await?;
                    let full_load = maybe_schema.is_some();
                    if let Some(schema) = maybe_schema {
                        let started = Instant::now();
                        let version = schema.version();
                        self.registry.install(Arc::new(schema), Instant::now());
                        self.registry.count(|s| s.reloads += 1);
                        tidb_base::log_info!(
                            "schema loaded",
                            "version" => version,
                            "elapsed" => started.elapsed(),
                        );
                    }
                    self.registry
                        .reloaded(ts, requested_at, old_version, full_load);
                    Ok(())
                },
            )
            .await;
        // The ported domain loads the same version at the same timestamp (VS1 plan §4.1): a
        // diff load from its cached version, or a full load. A failure leaves the new stack
        // on its older version; the router sends statements to the PoC until a later reload
        // of the ported domain succeeds (`Registry::new_stack_schema_version`), even when the
        // versions compare equal. Also run when the PoC meta load failed after obtaining `ts`
        // so `Domain` records `tidb_domain_load_schema_total{type="failed"}`.
        if let Some(ported) = &self.ported {
            let maybe_ts = *last_ts.lock();
            if self.cfg.use_domain_sync_loop {
                // `Domain::load_schema_in_loop` drives `ported.reload()` independently; reflect
                // whether `ported` has loaded a schema without gating reads on lease expiry
                // (owner decision 2026-12-02: match Go's read path).
                self.registry
                    .ported_reloaded(ported.info_schema().is_some());
            } else if let Some(ts) = maybe_ts {
                let r = ported.reload_at(ts).await;
                if let Err(e) = &r {
                    tidb_base::log_warn!(
                        "reloading the ported domain's InfoSchema failed",
                        "error" => e,
                    );
                }
                self.registry.ported_reloaded(r.is_ok());
            }
            // When `maybe_ts` is `None` (PD/TSO unreachable so PoC did not advance either),
            // keep `ported_reload_failed` unchanged so cached reads continue as in Go.
        }
        poc_res
    }

    async fn run_refusal_recovery_probe(&self, probe_schema: bool, probe_mdl: bool) {
        if probe_mdl {
            match self.probe_mdl_schema_only().await {
                Ok(()) => {
                    if let Err(e) = self.reload_with_options(true).await {
                        let err_str = e.to_string();
                        tidb_base::log_warn!(
                            "MDL recovery reload failed; keeping refusal active",
                            "error" => err_str.as_str(),
                        );
                        return;
                    }
                    if !self.upgrade_guard.needs_schema_recovery_probe() {
                        if let Err(e) = self.read_mdl_jobs_inner().await {
                            let err_str = e.to_string();
                            tidb_base::log_warn!(
                                "MDL recovery read check failed; keeping refusal active",
                                "error" => err_str.as_str(),
                            );
                            return;
                        }
                        self.upgrade_guard
                            .clear_systable_refusal(tidb_domain::SystableSource::Mdl);
                    }
                }
                Err(e) => {
                    let err_str = e.to_string();
                    tidb_base::log_warn!(
                        "MDL schema-only recovery probe failed",
                        "error" => err_str.as_str(),
                    );
                }
            }
            return;
        }
        if probe_schema && let Err(e) = self.reload_with_options(true).await {
            let err_str = e.to_string();
            tidb_base::log_warn!(
                "refusal recovery schema probe failed",
                "error" => err_str.as_str(),
            );
        }
    }

    async fn validate_mdl_table_at(&self, ts: u64) -> Result<()> {
        let strict_tables = self
            .kv
            .load_mysql_table_infos(ts, &["tidb_mdl_info"], &self.cfg.meta_read_policy)
            .await?;
        if !strict_tables.contains_key("tidb_mdl_info")
            && let Some(schema) = self.registry.schema()
            && let Some(mdl_tbl) = schema.table_by_name("mysql", "tidb_mdl_info")
        {
            validate_poc_mdl_table_schema(&mdl_tbl)?;
        }
        Ok(())
    }

    async fn probe_mdl_schema_only(&self) -> Result<()> {
        let mut stop_rx = self.stop.subscribe();
        self.cfg
            .meta_read_policy
            .retry_budgeted(
                self.cfg.limits.schema_lease,
                Some(&mut stop_rx),
                crate::privilege_loader::is_retryable_poc_error,
                || async {
                    let ts = self.kv.current_ts().await?;
                    self.validate_mdl_table_at(ts).await
                },
            )
            .await
    }

    /// Pending DDL job steps this node must acknowledge (Go: `refreshMDLCheckTableInfo`): rows
    /// of `mysql.tidb_mdl_info` at a fresh TSO whose version is not newer than the loaded
    /// schema. Read through the node's own planner and executor, with the loaded schema.
    async fn read_mdl_jobs(&self) -> Result<Vec<MdlJob>> {
        match self.read_mdl_jobs_inner().await {
            Ok(jobs) => {
                self.upgrade_guard
                    .clear_systable_refusal(tidb_domain::SystableSource::Mdl);
                Ok(jobs)
            }
            Err(e) => {
                if let Some(base_err) = e.as_base_error() {
                    if tidb_base::incompatible_metadata::is_incompatible_metadata(base_err)
                        || tidb_base::incompatible_metadata::is_strict_json_metadata_error(base_err)
                    {
                        self.upgrade_guard.trigger_systable_refusal_error(
                            tidb_domain::SystableSource::Mdl,
                            Some("tidb_mdl_info"),
                            0,
                            0,
                            base_err,
                        );
                    }
                    return Err(e);
                }
                let msg = e.to_string();
                if let Some(sys_err) =
                    tidb_domain::classify_systable_error_msg("mysql", "tidb_mdl_info", &msg)
                {
                    let (tid, tver) = self
                        .registry
                        .schema()
                        .and_then(|s| s.table_by_name("mysql", "tidb_mdl_info"))
                        .map_or((0, 0), |t| (t.id, t.version));
                    self.upgrade_guard.trigger_systable_refusal_error(
                        tidb_domain::SystableSource::Mdl,
                        Some("tidb_mdl_info"),
                        tid,
                        tver,
                        &sys_err,
                    );
                }
                Err(e)
            }
        }
    }

    async fn read_mdl_jobs_inner(&self) -> Result<Vec<MdlJob>> {
        let Some(schema) = self.registry.schema() else {
            return Ok(Vec::new());
        };
        let mut stop_rx = self.stop.subscribe();
        let rows = self
            .cfg
            .meta_read_policy
            .retry_budgeted(
                self.cfg.limits.schema_lease,
                Some(&mut stop_rx),
                crate::privilege_loader::is_retryable_poc_error,
                || async {
                    let ts = self.kv.current_ts().await?;
                    self.validate_mdl_table_at(ts).await?;
                    self.kv
                        .read_mdl_rows(ts, &schema, &self.cfg.dag, &self.cfg.meta_read_policy)
                        .await
                },
            )
            .await?;
        let loaded = schema.version();
        let mut jobs = Vec::new();
        for row in rows {
            let (Some(job_id), Some(version)) = (int(row.first()), int(row.get(1))) else {
                let row_str = format!("{row:?}");
                tidb_base::log_warn!("unexpected mysql.tidb_mdl_info row", "row" => row_str.as_str());
                continue;
            };
            if version > loaded {
                continue;
            }
            let table_ids = match row.get(2) {
                Some(Value::Bytes(b)) => MdlJob::parse_table_ids(&String::from_utf8_lossy(b)),
                _ => Vec::new(),
            };
            jobs.push(MdlJob {
                job_id,
                version,
                table_ids,
            });
        }
        Ok(jobs)
    }

    /// Report every job no in-flight statement holds back (Go: `mdlCheckLoop` after
    /// `CheckOldRunningTxn`). Returns (some job still pending, no etcd error).
    async fn report(&self, jobs: &[MdlJob], reported: &mut HashMap<i64, i64>) -> (bool, bool) {
        if reported.len() > JOB_CACHE_LIMIT {
            reported.clear();
        }
        let ready = self.registry.jobs_ready(jobs);
        let mut pending = false;
        let mut ok = true;
        for (job, ready) in jobs.iter().zip(ready) {
            if reported.get(&job.job_id).is_some_and(|&v| v >= job.version) {
                continue;
            }
            if !ready {
                pending = true;
                continue;
            }
            let key = keys::job_schema_version(job.job_id, &self.cfg.info.ddl_id);
            tidb_base::log_info!(
                "mdl gets lock, update self version to owner",
                "jobID" => job.job_id,
                "version" => job.version,
            );
            match self.put_mono(&key, &job.version.to_string()).await {
                Ok(()) => {
                    reported.insert(job.job_id, job.version);
                    self.registry.count(|s| s.mdl_reports += 1);
                }
                Err(e) => {
                    let err_str = e.to_string();
                    tidb_base::log_warn!(
                        "mdl gets lock, update self version to owner failed",
                        "jobID" => job.job_id,
                        "version" => job.version,
                        "error" => err_str.as_str(),
                    );
                    pending = true;
                    ok = false;
                }
            }
        }
        (pending, ok)
    }

    /// Go's `PutKVToEtcdMono`: read the key's mod revision, then put without a lease only if it
    /// is unchanged; retried a few times.
    async fn put_mono(&self, key: &str, value: &str) -> Result<()> {
        let mut last = Error::Other("put_mono: no attempt".to_owned());
        for _ in 0..PUT_MONO_RETRIES {
            match self.put_mono_once(key, value).await {
                Ok(()) => return Ok(()),
                Err(e) => last = e,
            }
            tokio::time::sleep(PUT_MONO_RETRY_INTERVAL).await;
        }
        Err(last)
    }

    async fn put_mono_once(&self, key: &str, value: &str) -> Result<()> {
        let Some(mut etcd) = self.etcd() else {
            let ok = self
                .etcd_backend
                .put_mono_once(key, value, None, ETCD_OP_TIMEOUT)
                .await
                .map_err(|e| Error::Other(e.to_string()))?;
            return if ok {
                Ok(())
            } else {
                Err(Error::Other(
                    "compare-and-swap of the job schema version failed".to_owned(),
                ))
            };
        };
        let resp = timeout(etcd.get(key, None)).await?;
        let rev = resp.kvs().first().map_or(0, |kv| kv.mod_revision());
        let txn = Txn::new()
            .when([Compare::mod_revision(key, CompareOp::Equal, rev)])
            .and_then([TxnOp::put(key, value, None)]);
        let resp = timeout(etcd.txn(txn)).await?;
        if resp.succeeded() {
            Ok(())
        } else {
            Err(Error::Other(
                "compare-and-swap of the job schema version failed".to_owned(),
            ))
        }
    }

    fn current_info(&self) -> ServerInfo {
        let sid = self.server_id.load(Ordering::SeqCst);
        let mut info = self.cfg.info.clone();
        info.server_id = sid;
        info.labels = self.labels.read().clone();
        crate::serverinfo::enforce_read_only_label(&mut info.labels);
        info
    }

    async fn store_server_info(&self) {
        let lease = self.registration.lock().await.as_ref().map(|r| r.lease);
        let Some(lease) = lease else {
            return;
        };
        let info = self.current_info();
        let res = if let Some(mut etcd) = self.etcd() {
            timeout(etcd.put(
                info.key(),
                info.to_json(),
                Some(PutOptions::new().with_lease(lease)),
            ))
            .await
            .map(|_| ())
        } else {
            self.etcd_backend
                .put(&info.key(), &info.to_json(), Some(lease), ETCD_OP_TIMEOUT)
                .await
                .map_err(|e| Error::Other(e.to_string()))
        };
        if let Err(e) = res {
            let err_str = e.to_string();
            tidb_base::log_error!("StoreServerInfo failed", "error" => err_str.as_str());
        }
    }

    /// `all_schema_versions/<ddl_id>` = loaded version, bound to the lease.
    /// Skipped when `use_domain_sync_loop` is enabled (`EtcdSchemaSyncer` owns the key).
    async fn put_self_version(&self, version: i64) -> Result<()> {
        if !should_poc_put_self_version(&self.cfg) {
            return Ok(());
        }
        let lease = self.registration.lock().await.as_ref().map(|r| r.lease);
        let Some(lease) = lease else {
            return Ok(());
        };
        let key = keys::self_schema_version(&self.cfg.info.ddl_id);
        let val = version.to_string();
        if let Some(mut etcd) = self.etcd() {
            timeout(etcd.put(key, val, Some(PutOptions::new().with_lease(lease)))).await?;
        } else {
            self.etcd_backend
                .put(&key, &val, Some(lease), ETCD_OP_TIMEOUT)
                .await
                .map_err(|e| Error::Other(e.to_string()))?;
        }
        Ok(())
    }

    /// Register: a lease, the server-info record and `all_schema_versions/<ddl_id>` under it, and
    /// a keepalive task. In `domain` mode (`use_domain_sync_loop == true`), `Domain` owns the
    /// etcd sessions and keys, so this only mirrors active session liveness into `Registry`.
    async fn register(self: &Arc<Self>) -> Result<()> {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        self.register_locked().await
    }

    async fn register_locked(self: &Arc<Self>) -> Result<()> {
        let mut reg = self.registration.lock().await;
        if self.upgrade_guard.is_refused() {
            return Err(Error::Other(
                "node refused due to incompatible cluster metadata".to_owned(),
            ));
        }
        if self.registry.is_registered() || self.stopped() {
            return Ok(());
        }
        if self.cfg.use_domain_sync_loop {
            let info_done = *self.info_syncer.done().borrow();
            let syncer_done = self
                .ported
                .as_ref()
                .and_then(|d| d.schema_syncer())
                .is_none_or(|s| *s.done().borrow());
            if info_done || syncer_done {
                return Err(Error::Other("domain etcd session not active".to_owned()));
            }
            let deadline = Instant::now() + self.cfg.lease_ttl;
            let epoch = self.registry.registered(Instant::now(), deadline);
            self.domain_reg_epoch.store(epoch, Ordering::SeqCst);
        } else {
            if let Some(old) = reg.take() {
                // Leftover of a registration the registry already dropped.
                if let Some(ka) = old.keepalive {
                    ka.abort();
                }
                if let Some(sess) = old.fallback_session {
                    sess.stop();
                }
                if let Some(mut etcd) = self.etcd() {
                    let _ = timeout(etcd.lease_revoke(old.lease)).await;
                } else {
                    let _ = self
                        .etcd_backend
                        .revoke_lease(old.lease, ETCD_OP_TIMEOUT)
                        .await;
                }
            }
            let info_rec = self.current_info();
            let version = self.registry.loaded_version().unwrap_or(0);
            let put_pairs = poc_registration_puts(&self.cfg, &info_rec, version);
            let (lease, deadline, keepalive, fallback_session) = if let Some(mut etcd) = self.etcd()
            {
                let sent = Instant::now();
                let grant =
                    timeout(etcd.lease_grant(self.cfg.lease_ttl.as_secs() as i64, None)).await?;
                let lease = grant.id();
                let deadline = sent + Duration::from_secs(grant.ttl().max(0) as u64);
                let puts = async {
                    for (key, val) in put_pairs {
                        timeout(etcd.put(key, val, Some(PutOptions::new().with_lease(lease))))
                            .await?;
                    }
                    Ok::<(), Error>(())
                };
                if let Err(e) = puts.await {
                    let _ = timeout(etcd.lease_revoke(lease)).await;
                    return Err(e);
                }
                let epoch = self.registry.registered(Instant::now(), deadline);
                if let Some(ported) = &self.ported {
                    on_ported_registered(ported.schema_validator());
                }
                let keepalive = self
                    .ctrl_handle
                    .spawn(self.clone().keep_alive(lease, epoch));
                (lease, deadline, Some(keepalive), None)
            } else {
                let sent = Instant::now();
                let session = self
                    .etcd_backend
                    .new_session(self.cfg.lease_ttl.as_secs() as i64)
                    .await
                    .map_err(|e| Error::Other(e.to_string()))?;
                let lease = session.lease();
                let deadline = sent + self.cfg.lease_ttl;
                let puts = async {
                    for (key, val) in put_pairs {
                        self.etcd_backend
                            .put(&key, &val, Some(lease), ETCD_OP_TIMEOUT)
                            .await
                            .map_err(|e| Error::Other(e.to_string()))?;
                    }
                    Ok::<(), Error>(())
                };
                if let Err(e) = puts.await {
                    session.stop();
                    let _ = self.etcd_backend.revoke_lease(lease, ETCD_OP_TIMEOUT).await;
                    return Err(e);
                }
                let _epoch = self.registry.registered(Instant::now(), deadline);
                if let Some(ported) = &self.ported {
                    on_ported_registered(ported.schema_validator());
                }
                (lease, deadline, None, Some(session))
            };
            let _ = deadline;
            *reg = Some(Registration {
                lease,
                keepalive,
                fallback_session,
            });
            self.info_syncer.set_external_lease(Some(lease));
            self.report_min_start_ts_via_infosync().await;
            if self.should_run_l1_peer_check() {
                self.info_syncer.observe_peer_versions_once().await;
            }
            let lease_hex = format!("{lease:x}");
            tidb_base::log_info!(
                "registered in etcd",
                "ddl_id" => self.cfg.info.ddl_id.as_str(),
                "lease" => lease_hex.as_str(),
                "version" => version,
            );
        }
        drop(reg);
        if self.upgrade_guard.is_refused() {
            // A new refusal fired while awaiting etcd session/put in `register`: revoke and
            // deregister before releasing `session_lifecycle_lock` so the node never stays
            // registered while refused.
            if let Some(ported) = &self.ported {
                ported.revoke_sessions_for_refusal().await;
            }
            self.deregister_with_wake_locked("incompatible cluster metadata", false)
                .await;
            return Err(Error::Other(
                "node refused during etcd registration".to_owned(),
            ));
        }
        Ok(())
    }

    /// Keep the lease alive (Go's etcd session: every TTL/3) and tell the registry how long it
    /// is proven alive. A keepalive answer of TTL 0 means the lease is gone.
    async fn keep_alive(self: Arc<Self>, lease: i64, epoch: u64) {
        let Some(etcd_client) = self.etcd() else {
            return;
        };
        let interval = self.cfg.lease_ttl / 3;
        loop {
            let stream = timeout(etcd_client.clone().lease_keep_alive(lease)).await;
            let (mut keeper, mut stream) = match stream {
                Ok(s) => s,
                Err(e) => {
                    let err_str = e.to_string();
                    tidb_base::log_warn!(
                        "lease keepalive: cannot open stream",
                        "error" => err_str.as_str(),
                    );
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            loop {
                let sent = Instant::now();
                if let Err(e) = keeper.keep_alive().await {
                    let err_str = e.to_string();
                    tidb_base::log_warn!("lease keepalive failed", "error" => err_str.as_str());
                    break;
                }
                match tokio::time::timeout(ETCD_OP_TIMEOUT, stream.message()).await {
                    Ok(Ok(Some(resp))) if resp.ttl() > 0 => {
                        let deadline = sent + Duration::from_secs(resp.ttl() as u64);
                        self.registry.lease_renewed(epoch, deadline);
                    }
                    Ok(Ok(Some(_))) => {
                        let lease_hex = format!("{lease:x}");
                        tidb_base::log_warn!("lease expired", "lease" => lease_hex.as_str());
                        self.info_syncer.set_external_lease(None);
                        self.registry.lease_lost(epoch);
                        return;
                    }
                    Ok(Ok(None)) => {
                        tidb_base::log_warn!("lease keepalive stream ended");
                        break;
                    }
                    Ok(Err(e)) => {
                        let err_str = e.to_string();
                        tidb_base::log_warn!("lease keepalive failed", "error" => err_str.as_str());
                        break;
                    }
                    Err(_) => {
                        tidb_base::log_warn!("lease keepalive got no answer");
                        break;
                    }
                }
                tokio::time::sleep(interval).await;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Deregister the node when it is not keeping up (Go has no such bound: a stuck Go TiDB
    /// blocks DDL until its lease expires). The bound (`max_staleness`) is at least the schema
    /// lease, and admission already stops when the bound is reached, so the node never
    /// deregisters while it still admits statements.
    async fn watchdog(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        loop {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                _ = stop.changed() => return,
            }
            let now = Instant::now();
            if self.registry.should_deregister(now) {
                debug_assert!(
                    !self.registry.admissible(now),
                    "deregistering while statements are admitted"
                );
                self.deregister(WATCHDOG_DEREGISTER_REASON).await;
            }
        }
    }

    fn should_run_l1_peer_check(&self) -> bool {
        let interval = self.cfg.limits.schema_lease;
        if interval.is_zero() {
            return true;
        }
        let mut last = self.last_l1_peer_check.lock();
        if last.is_none_or(|t| t.elapsed() >= interval) {
            *last = Some(Instant::now());
            true
        } else {
            false
        }
    }

    async fn report_min_start_ts_loop(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        let period = self
            .cfg
            .min_start_ts_interval
            .max(Duration::from_millis(10));
        let mut ticker = tokio::time::interval(period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        while !self.stopped() {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = stop.changed() => break,
            }
            if self.stopped() {
                break;
            }
            if !self.upgrade_guard.is_refused() {
                let _ = self.report_min_start_ts_now().await;
                if self.should_run_l1_peer_check() {
                    self.info_syncer.observe_peer_versions_once().await;
                }
            }
        }
    }

    async fn report_min_start_ts_now(&self) -> Result<Option<u64>> {
        if !self.registry.is_registered()
            || (!self.cfg.use_domain_sync_loop && self.registration.lock().await.is_none())
        {
            return Ok(None);
        }
        let min_ts = self.report_min_start_ts_via_infosync().await;
        Ok(Some(min_ts))
    }

    /// Delegates 4-way `ReportMinStartTS` to the ported `InfoSyncer` (processlist + cursors +
    /// internal sessions + `InfoCache` + `MinStartTsTracker` + `get_min_inner_txn_start_ts`),
    /// using the synchronized active registration lease.
    async fn report_min_start_ts_via_infosync(&self) -> u64 {
        let gc_max_wait_secs = gc_max_wait_time_secs(self.cfg.sys_var_cache.as_deref());
        tidb_sessionctx::variable::tidb_vars::GCMaxWaitTime
            .store(gc_max_wait_secs, Ordering::SeqCst);
        self.info_syncer
            .report_min_start_ts(self.storage.as_ref())
            .await;
        self.info_syncer.get_min_start_ts()
    }

    async fn revoke_and_deregister_for_refusal(&self, handled_refusal_gen: &mut u64) {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        if !self.upgrade_guard.is_refused() {
            return;
        }
        let cur_gen = self.upgrade_guard.refusal_generation();
        if !self.registry.is_registered()
            && cur_gen == *handled_refusal_gen
            && cur_gen != 0
            && self
                .ported
                .as_ref()
                .is_none_or(|p| p.is_sessions_revoked_by_refusal())
        {
            return;
        }
        *handled_refusal_gen = cur_gen;
        if let Some(ported) = &self.ported {
            ported.revoke_sessions_for_refusal().await;
        }
        self.deregister_with_wake_locked("incompatible cluster metadata", false)
            .await;
    }

    /// Leave synced mode (new epoch: in-flight synced statements' results are refused) and
    /// revoke the lease, which deletes the server-info, `all_schema_versions`, and
    /// `minstartts` keys.
    async fn deregister(&self, why: &str) {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        self.deregister_with_wake_locked(why, true).await;
    }

    /// Quick reachability probe against PD's embedded etcd to distinguish a real PD/etcd
    /// outage from a local self-deregistration (stalled sync loop / lagging global version
    /// while PD/etcd is healthy).
    async fn etcd_reachable(&self) -> bool {
        if let Some(mut etcd) = self.etcd() {
            timeout(etcd.get(keys::GLOBAL_SCHEMA_VERSION, None))
                .await
                .is_ok()
        } else {
            self.etcd_backend
                .get(keys::GLOBAL_SCHEMA_VERSION, false, false, ETCD_OP_TIMEOUT)
                .await
                .is_ok()
        }
    }

    async fn deregister_with_wake_locked(&self, why: &str, wake_sync_loop: bool) {
        let mut reg = self.registration.lock().await;
        let is_watchdog = why == WATCHDOG_DEREGISTER_REASON;
        // Probe etcd reachability BEFORE flipping `registered_at` so a PD/etcd outage has zero
        // gap in `can_serve_cached_read()` (while healthy PD responds in <1ms and immediately
        // stops cached reads before lease revocation).
        let pd_loss = is_watchdog && !self.etcd_reachable().await;
        let was = self.registry.deregister_with_pd_loss(pd_loss);
        if self.cfg.use_domain_sync_loop {
            let _ = reg.take();
            if was {
                tidb_base::log_warn!(
                    "deregistered from etcd",
                    "why" => why,
                    "pd_loss" => pd_loss,
                );
            }
            if wake_sync_loop {
                self.wake.notify_one();
            }
            return;
        }
        self.info_syncer.set_external_lease(None);
        if let Some(ported) = &self.ported {
            on_ported_deregistered(ported.schema_validator(), was, why);
        }
        let Some(r) = reg.take() else {
            if was {
                tidb_base::log_warn!("deregistered (no lease held)", "why" => why);
            }
            return;
        };
        if let Some(ka) = r.keepalive {
            ka.abort();
        }
        if let Some(sess) = r.fallback_session {
            sess.stop();
        }
        let started = Instant::now();
        let revoke_res = if let Some(mut etcd) = self.etcd() {
            timeout(etcd.lease_revoke(r.lease)).await.map(|_| ())
        } else {
            self.etcd_backend
                .revoke_lease(r.lease, ETCD_OP_TIMEOUT)
                .await
                .map_err(|e| Error::Other(e.to_string()))
        };
        match revoke_res {
            Ok(_) => {
                // Lease revocation succeeded, so etcd is definitely reachable and the DDL
                // owner no longer waits for this node.
                self.registry.clear_deregistered_on_pd_loss();
            }
            Err(e) => {
                let err_str = e.to_string();
                tidb_base::log_warn!(
                    "lease revoke failed; deleting the keys",
                    "error" => err_str.as_str(),
                );
                let info_del_ok = if let Some(mut etcd) = self.etcd() {
                    let ok = timeout(etcd.delete(self.cfg.info.key(), None))
                        .await
                        .is_ok();
                    if should_poc_put_self_version(&self.cfg) {
                        let _ = timeout(
                            etcd.delete(keys::self_schema_version(&self.cfg.info.ddl_id), None),
                        )
                        .await;
                    }
                    let _ =
                        timeout(etcd.delete(keys::min_start_ts(&self.cfg.info.ddl_id), None)).await;
                    ok
                } else {
                    let ok = self
                        .etcd_backend
                        .delete(&self.cfg.info.key(), ETCD_OP_TIMEOUT)
                        .await
                        .is_ok();
                    if should_poc_put_self_version(&self.cfg) {
                        let _ = self
                            .etcd_backend
                            .delete(
                                &keys::self_schema_version(&self.cfg.info.ddl_id),
                                ETCD_OP_TIMEOUT,
                            )
                            .await;
                    }
                    let _ = self
                        .etcd_backend
                        .delete(&keys::min_start_ts(&self.cfg.info.ddl_id), ETCD_OP_TIMEOUT)
                        .await;
                    ok
                };
                if info_del_ok {
                    // etcd accepted the delete (even if the lease had already expired).
                    self.registry.clear_deregistered_on_pd_loss();
                } else if is_watchdog {
                    self.registry.mark_deregistered_on_pd_loss();
                }
            }
        }
        tidb_base::log_warn!(
            "deregistered from etcd",
            "why" => why,
            "pd_loss" => pd_loss,
            "elapsed" => started.elapsed(),
        );
        if wake_sync_loop {
            self.wake.notify_one();
        }
    }
}

fn validate_poc_mdl_table_schema(tbl: &tidb_meta::model::TableInfo) -> Result<()> {
    use tidb_base::incompatible_metadata::incompatible_systable_err;
    use tidb_base::mysql;
    if tbl.version > tidb_model::TableInfoVersion5 {
        return Err(Error::Base(incompatible_systable_err(
            "mysql",
            "tidb_mdl_info",
            Some(tbl.version),
            "",
        )));
    }
    for (col_name, expect_int) in [("job_id", true), ("version", true), ("table_ids", false)] {
        let Some(col) = tbl.find_column(col_name) else {
            return Err(Error::Base(incompatible_systable_err(
                "mysql",
                "tidb_mdl_info",
                None,
                &format!("required column '{col_name}' missing"),
            )));
        };
        let tp = col.field_type.tp;
        let ok = if expect_int {
            matches!(
                tp,
                mysql::TypeTiny
                    | mysql::TypeShort
                    | mysql::TypeInt24
                    | mysql::TypeLong
                    | mysql::TypeLonglong
            )
        } else {
            matches!(
                tp,
                mysql::TypeVarchar
                    | mysql::TypeVarString
                    | mysql::TypeString
                    | mysql::TypeTinyBlob
                    | mysql::TypeBlob
                    | mysql::TypeMediumBlob
                    | mysql::TypeLongBlob
            )
        };
        if !ok {
            return Err(Error::Base(incompatible_systable_err(
                "mysql",
                "tidb_mdl_info",
                None,
                &format!("incompatible core column '{col_name}' field type {tp}"),
            )));
        }
    }
    Ok(())
}

/// Two-version bound gate for `--schema-sync-engine=domain` when MDL is OFF:
/// `Domain::reload_at` must not advance `/tidb/ddl/all_schema_versions/<ddl_id>` past `ver`
/// while the sync loop is stalled, the PoC `Registry` has not yet loaded `ver`, or any
/// in-flight PoC statement is still executing on a schema version `< ver`.
fn domain_self_version_gate_ready(stalled: bool, registry: &Registry, ver: i64) -> bool {
    !stalled && registry.loaded_version().is_some_and(|lv| lv >= ver) && registry.drained_below(ver)
}

/// Phase 2 dual-stack MDL filter for `--schema-sync-engine=domain`:
/// 1. Withholds jobs if the PoC sync loop is stalled or PoC `Registry` has not yet loaded
///    `job.version` (version parity across all active schema consumers).
/// 2. Withholds jobs held back by in-flight synced PoC statements (`Registry::entries`) or
///    active PoC explicit read-only transactions (`Registry::txn_locks`, `#549` #1).
fn filter_dual_stack_mdl_jobs(
    stalled: bool,
    registry: &Registry,
    jobs_ver_map: &mut HashMap<i64, i64>,
    jobs_ids_map: &HashMap<i64, String>,
) {
    if jobs_ver_map.is_empty() {
        return;
    }
    if stalled {
        jobs_ver_map.clear();
        return;
    }
    let Some(poc_loaded) = registry.loaded_version() else {
        jobs_ver_map.clear();
        return;
    };
    jobs_ver_map.retain(|_, &mut ver| poc_loaded >= ver);
    if jobs_ver_map.is_empty() {
        return;
    }
    let ordered: Vec<MdlJob> = jobs_ver_map
        .iter()
        .map(|(&job_id, &version)| MdlJob {
            job_id,
            version,
            table_ids: jobs_ids_map
                .get(&job_id)
                .map_or_else(Vec::new, |s| MdlJob::parse_table_ids(s)),
        })
        .collect();
    let ready = registry.jobs_ready(&ordered);
    for (job, is_ready) in ordered.into_iter().zip(ready) {
        if !is_ready {
            jobs_ver_map.remove(&job.job_id);
        }
    }
}

/// Whether `SchemaSync` builds `tidb_domain::Domain` (either for the new stack or for
/// `--schema-sync-engine=domain`).
fn should_build_ported_domain(cfg: &SyncConfig) -> bool {
    cfg.ported_domain || cfg.use_domain_sync_loop
}

/// Whether `poc-domain` owns writing/deleting `/tidb/ddl/all_schema_versions/<ddl_id>`.
/// When `use_domain_sync_loop == true`, `EtcdSchemaSyncer` exclusively owns that key.
fn should_poc_put_self_version(cfg: &SyncConfig) -> bool {
    !cfg.use_domain_sync_loop
}

/// Computes the `(key, value)` pairs `poc-domain::register` writes under its etcd lease.
/// Enforces the single-registration ownership invariant (D06.5 spec §2.3.1 & §3):
/// when `use_domain_sync_loop == true`, `Domain` owns `/tidb/server/info/<ddl_id>` and
/// `/tidb/ddl/all_schema_versions/<ddl_id>`, so `poc-domain::register` writes nothing.
fn poc_registration_puts(
    cfg: &SyncConfig,
    info: &ServerInfo,
    version: i64,
) -> Vec<(String, String)> {
    if cfg.use_domain_sync_loop {
        return Vec::new();
    }
    vec![
        (info.key(), info.to_json()),
        (
            keys::self_schema_version(&cfg.info.ddl_id),
            version.to_string(),
        ),
    ]
}

/// Synchronizes the ported domain's `SchemaValidator` when etcd registration completes.
///
/// Go never calls `Restart` on initial startup registration — only after `Stop` when
/// reconnecting (`syncer.Done()`).
fn on_ported_registered(validator: &tidb_domain::SchemaValidator) {
    if !validator.is_started() {
        validator.restart();
    }
    // ADR 0005 glue: forget_lease waits for the post-registration reload to renew the lease;
    // Go keeps the old expiry in Restart.
    validator.forget_lease();
}

/// Synchronizes the ported domain's `SchemaValidator` on deregistration.
///
/// Go only calls `Stop` on session loss (never on `Close`/shutdown and never twice).
fn on_ported_deregistered(
    validator: &tidb_domain::SchemaValidator,
    was_registered: bool,
    why: &str,
) {
    if was_registered && why != "shutdown" {
        validator.stop();
    }
}

fn int(v: Option<&Value>) -> Option<i64> {
    match v? {
        Value::Int(i) => Some(*i),
        Value::UInt(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

async fn timeout<T>(
    f: impl std::future::Future<Output = std::result::Result<T, etcd_client::Error>>,
) -> Result<T> {
    match tokio::time::timeout(ETCD_OP_TIMEOUT, f).await {
        Ok(r) => Ok(r?),
        Err(_) => Err(Error::Timeout),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serializes tests that assert on process-global `tidb_domain_load_schema_total` counters
    /// (exclusive write guard) against tests that start a `ported_domain` / `use_domain_sync_loop`
    /// `SchemaSync` whose `tidb_domain::Domain` reloads drive `SchemaValidator::{reset,stop,restart}`
    /// (shared read guard via [`test_support::TestSchemaSync`]).
    ///
    /// Lock order: `SYSVAR_TEST_LOCK` -> `TEST_ENABLE_MDL_LOCK` -> `UPGRADE_METRIC_TEST_LOCK` -> `LOAD_SCHEMA_METRIC_LOCK`.
    static LOAD_SCHEMA_METRIC_LOCK: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

    #[test]
    fn ported_validator_lifecycle_matches_go_stop_and_restart_rules() {
        let _guard = LOAD_SCHEMA_METRIC_LOCK.blocking_write();
        let v = tidb_domain::new_schema_validator(Duration::from_secs(45), Some(Arc::new(|| 12)));
        let ts = 1_000u64 << 18;
        v.update(ts, 0, 12, None);

        let stop_0 = tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP);
        let restart_0 = tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESTART);

        // (i) Initial startup registration does NOT call restart() and clears pre-reg lease.
        on_ported_registered(&v);
        assert!(v.is_started());
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESTART),
            restart_0
        );
        assert_eq!(
            v.check(ts, 12, Some(&[]), false).1,
            tidb_domain::CheckResult::Unknown
        );

        // (ii) deregister("shutdown") does NOT call stop().
        on_ported_deregistered(&v, true, "shutdown");
        assert!(v.is_started());
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP),
            stop_0
        );

        // (iii) deregister("lost") when was_registered == false does NOT call stop().
        on_ported_deregistered(&v, false, "not keeping up with the cluster");
        assert!(v.is_started());
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP),
            stop_0
        );

        // (iv) deregister("lost") with was_registered == true -> stop() once; re-register -> restart() once.
        on_ported_deregistered(&v, true, "not keeping up with the cluster");
        assert!(!v.is_started());
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP),
            stop_0 + 1
        );
        // A duplicate deregister with was_registered == false is a no-op.
        on_ported_deregistered(&v, false, "not keeping up with the cluster");
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP),
            stop_0 + 1
        );

        on_ported_registered(&v);
        assert!(v.is_started());
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESTART),
            restart_0 + 1
        );
    }

    #[test]
    fn poc_registry_validator_never_emits_prometheus_metrics() {
        let _guard = LOAD_SCHEMA_METRIC_LOCK.blocking_write();
        let t0 = Instant::now();
        let r = Registry::new(Limits::default());
        let reset_before = tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESET);
        let stop_before = tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP);
        let restart_before =
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESTART);

        r.registered(t0, t0 + Duration::from_secs(90));
        r.reloaded(1_000u64 << 18, t0, 0, true);
        r.deregister();

        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESET),
            reset_before
        );
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP),
            stop_before
        );
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESTART),
            restart_before
        );
    }

    #[test]
    fn single_registration_ownership_separates_poc_and_domain_sync_loop() {
        let info = ServerInfo::new("127.0.0.1".to_owned(), 4001, 10081);
        let self_ver_key = keys::self_schema_version(&info.ddl_id);
        let server_info_key = info.key();

        // Phase 0 default (`--schema-sync-engine=poc`): PoC owns both keys and global watch.
        let poc_cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            info.clone(),
            DagContext::select_utc(),
        );
        assert!(!poc_cfg.use_domain_sync_loop);
        assert!(!should_build_ported_domain(&poc_cfg));
        assert!(should_poc_put_self_version(&poc_cfg));
        let poc_puts = poc_registration_puts(&poc_cfg, &info, 42);
        let poc_keys: Vec<&str> = poc_puts.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(
            poc_keys,
            vec![server_info_key.as_str(), self_ver_key.as_str()]
        );
        assert_eq!(poc_puts[1].1, "42");

        // Opt-in `--schema-sync-engine=domain`: Domain + InfoSyncer + EtcdSchemaSyncer
        // exclusively own `/tidb/server/info/<ddl_id>`, `/tidb/ddl/all_schema_versions/<ddl_id>`,
        // `/tidb/ddl/global_schema_version`, `/tidb/server/minstartts/<ddl_id>`, and `/topology/tidb`.
        let mut domain_cfg = poc_cfg.clone();
        domain_cfg.use_domain_sync_loop = true;
        assert!(should_build_ported_domain(&domain_cfg));
        assert!(!should_poc_put_self_version(&domain_cfg));
        let domain_puts = poc_registration_puts(&domain_cfg, &info, 42);
        assert!(
            domain_puts.is_empty(),
            "PoC must write zero registration keys when use_domain_sync_loop is enabled"
        );
    }

    #[tokio::test]
    async fn domain_sync_loop_owns_self_version_key_disjoint_from_poc_registration() {
        use std::collections::BTreeMap;

        use futures::future::BoxFuture;
        use tidb_domain::infosync::{EtcdBackend, EtcdKv, EtcdSession};
        use tokio::sync::{mpsc, watch};

        #[derive(Default)]
        struct RecordingEtcdState {
            kvs: BTreeMap<String, (Vec<u8>, Option<i64>)>,
            watch_keys: Vec<String>,
            revoked_leases: Vec<i64>,
            next_lease: i64,
            done_txs: Vec<watch::Sender<bool>>,
            watch_txs: Vec<mpsc::Sender<()>>,
        }

        struct RecordingEtcd {
            state: parking_lot::Mutex<RecordingEtcdState>,
        }

        impl EtcdBackend for RecordingEtcd {
            fn endpoints(&self) -> Vec<String> {
                vec!["127.0.0.1:2379".to_owned()]
            }

            fn new_session(
                &self,
                _ttl_secs: i64,
            ) -> BoxFuture<'_, std::result::Result<EtcdSession, tidb_base::Error>> {
                Box::pin(async move {
                    let mut st = self.state.lock();
                    st.next_lease += 1;
                    let lease = st.next_lease;
                    let (done_tx, done_rx) = watch::channel(false);
                    let (stop_tx, _stop_rx) = watch::channel(false);
                    st.done_txs.push(done_tx);
                    Ok(EtcdSession::new(lease, done_rx, Some(stop_tx)))
                })
            }

            fn put(
                &self,
                key: &str,
                val: &str,
                lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<(), tidb_base::Error>> {
                let key = key.to_owned();
                let val = val.as_bytes().to_vec();
                Box::pin(async move {
                    self.state.lock().kvs.insert(key, (val, lease));
                    Ok(())
                })
            }

            fn get(
                &self,
                key: &str,
                _prefix: bool,
                _first_create: bool,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<Vec<EtcdKv>, tidb_base::Error>> {
                let key = key.to_owned();
                Box::pin(async move {
                    let st = self.state.lock();
                    let kvs = st
                        .kvs
                        .get(&key)
                        .map(|(v, _)| EtcdKv {
                            key: key.into_bytes(),
                            value: v.clone(),
                        })
                        .into_iter()
                        .collect();
                    Ok(kvs)
                })
            }

            fn delete(
                &self,
                key: &str,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<(), tidb_base::Error>> {
                let key = key.to_owned();
                Box::pin(async move {
                    self.state.lock().kvs.remove(&key);
                    Ok(())
                })
            }

            fn revoke_lease(
                &self,
                lease_id: i64,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<(), tidb_base::Error>> {
                Box::pin(async move {
                    self.state.lock().revoked_leases.push(lease_id);
                    Ok(())
                })
            }

            fn watch_prefix(
                &self,
                prefix: &str,
            ) -> BoxFuture<'_, std::result::Result<mpsc::Receiver<()>, tidb_base::Error>>
            {
                let prefix = prefix.to_owned();
                Box::pin(async move {
                    let mut st = self.state.lock();
                    st.watch_keys.push(prefix);
                    let (tx, rx) = mpsc::channel(1);
                    st.watch_txs.push(tx);
                    Ok(rx)
                })
            }

            fn watch_key(
                &self,
                key: &str,
            ) -> BoxFuture<'_, std::result::Result<mpsc::Receiver<()>, tidb_base::Error>>
            {
                let key = key.to_owned();
                Box::pin(async move {
                    let mut st = self.state.lock();
                    st.watch_keys.push(key);
                    let (tx, rx) = mpsc::channel(1);
                    st.watch_txs.push(tx);
                    Ok(rx)
                })
            }

            fn put_mono_once(
                &self,
                key: &str,
                val: &str,
                lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<bool, tidb_base::Error>> {
                let key = key.to_owned();
                let val = val.as_bytes().to_vec();
                Box::pin(async move {
                    self.state.lock().kvs.insert(key, (val, lease));
                    Ok(true)
                })
            }
        }

        let info = ServerInfo::new("127.0.0.1".to_owned(), 4001, 10081);
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            info.clone(),
            DagContext::select_utc(),
        );
        cfg.use_domain_sync_loop = true;

        let etcd = Arc::new(RecordingEtcd {
            state: parking_lot::Mutex::new(RecordingEtcdState::default()),
        });
        let syncer = Arc::new(
            tidb_domain::new_etcd_syncer(
                Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
                info.ddl_id.clone(),
            )
            .with_runtime_handle(tokio::runtime::Handle::current()),
        );
        syncer.init().await.expect("syncer init succeeds");

        let syncer_keys: Vec<String> = etcd.state.lock().kvs.keys().cloned().collect();
        let self_ver_key = keys::self_schema_version(&info.ddl_id);
        assert_eq!(syncer_keys, vec![self_ver_key.clone()]);
        assert_eq!(
            etcd.state.lock().watch_keys,
            vec![tidb_domain::DDLGlobalSchemaVersion.to_owned()]
        );

        let poc_puts = poc_registration_puts(&cfg, &info, 7);
        for (k, _) in &poc_puts {
            assert!(
                !syncer_keys.contains(k),
                "PoC registration key {k} must be disjoint from EtcdSchemaSyncer keys {syncer_keys:?}"
            );
        }

        syncer.close().await;
        assert!(
            !etcd.state.lock().kvs.contains_key(&self_ver_key),
            "syncer close must remove {self_ver_key}"
        );
        assert_eq!(etcd.state.lock().revoked_leases, vec![1]);
    }

    #[test]
    fn domain_self_version_gate_holds_back_until_poc_loaded_drained_and_unstalled() {
        let t0 = Instant::now();
        let r = Registry::new(Limits::default());
        // Nothing loaded yet -> gate denies v10.
        assert!(!domain_self_version_gate_ready(false, &r, 10));

        r.install(Arc::new(InfoSchema::new(10, vec![])), t0);
        r.registered(t0, t0 + Duration::from_secs(90));
        r.reloaded(1_000u64 << 18, t0, 0, true);
        r.cycle_completed(t0);

        // Admit an in-flight PoC statement on v10.
        let lease = r.admit(t0).expect("admitted synced statement on v10");
        assert!(domain_self_version_gate_ready(false, &r, 10));
        // Stalled holds back even v10.
        assert!(!domain_self_version_gate_ready(true, &r, 10));
        // PoC has not loaded v11 yet -> gate denies v11.
        assert!(!domain_self_version_gate_ready(false, &r, 11));

        // PoC loads v11, but in-flight statement still holds v10 -> gate MUST still deny v11.
        r.install(Arc::new(InfoSchema::new(11, vec![])), t0);
        assert!(!domain_self_version_gate_ready(false, &r, 11));

        // Once the in-flight statement drains, gate permits v11 (unless stalled).
        drop(lease);
        assert!(!domain_self_version_gate_ready(true, &r, 11));
        assert!(domain_self_version_gate_ready(false, &r, 11));
    }

    #[tokio::test]
    async fn domain_single_global_watch_wakes_poc_notify_immediately() {
        use futures::future::BoxFuture;
        use tidb_domain::infosync::{EtcdBackend, EtcdKv, EtcdSession};
        use tokio::sync::{mpsc, watch};

        struct WatchEtcd {
            watch_keys: parking_lot::Mutex<Vec<String>>,
            watch_tx: parking_lot::Mutex<Option<mpsc::Sender<()>>>,
        }

        impl EtcdBackend for WatchEtcd {
            fn endpoints(&self) -> Vec<String> {
                vec!["127.0.0.1:2379".to_owned()]
            }
            fn new_session(
                &self,
                _ttl_secs: i64,
            ) -> BoxFuture<'_, std::result::Result<EtcdSession, tidb_base::Error>> {
                Box::pin(async {
                    let (_d_tx, d_rx) = watch::channel(false);
                    let (s_tx, _s_rx) = watch::channel(false);
                    Ok(EtcdSession::new(7, d_rx, Some(s_tx)))
                })
            }
            fn put(
                &self,
                _key: &str,
                _val: &str,
                _lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<(), tidb_base::Error>> {
                Box::pin(async { Ok(()) })
            }
            fn get(
                &self,
                _key: &str,
                _prefix: bool,
                _first_create: bool,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<Vec<EtcdKv>, tidb_base::Error>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn delete(
                &self,
                _key: &str,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<(), tidb_base::Error>> {
                Box::pin(async { Ok(()) })
            }
            fn revoke_lease(
                &self,
                _lease_id: i64,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<(), tidb_base::Error>> {
                Box::pin(async { Ok(()) })
            }
            fn watch_prefix(
                &self,
                key: &str,
            ) -> BoxFuture<'_, std::result::Result<mpsc::Receiver<()>, tidb_base::Error>>
            {
                self.watch_key(key)
            }
            fn watch_key(
                &self,
                key: &str,
            ) -> BoxFuture<'_, std::result::Result<mpsc::Receiver<()>, tidb_base::Error>>
            {
                let key = key.to_owned();
                Box::pin(async move {
                    self.watch_keys.lock().push(key);
                    let (tx, rx) = mpsc::channel(4);
                    *self.watch_tx.lock() = Some(tx);
                    Ok(rx)
                })
            }
            fn put_mono_once(
                &self,
                _key: &str,
                _val: &str,
                _lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<bool, tidb_base::Error>> {
                Box::pin(async { Ok(true) })
            }
        }

        let etcd = Arc::new(WatchEtcd {
            watch_keys: parking_lot::Mutex::new(Vec::new()),
            watch_tx: parking_lot::Mutex::new(None),
        });
        let wake = Arc::new(Notify::new());
        let wake_cb = Arc::clone(&wake);
        let syncer = tidb_domain::new_etcd_syncer(
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            "wake-test-node",
        )
        .with_runtime_handle(tokio::runtime::Handle::current())
        .with_on_global_version(Arc::new(move || {
            wake_cb.notify_one();
        }));
        syncer.init().await.unwrap();
        assert_eq!(
            *etcd.watch_keys.lock(),
            vec![tidb_domain::DDLGlobalSchemaVersion.to_owned()]
        );

        let notified = wake.notified();
        let tx = etcd.watch_tx.lock().clone().unwrap();
        tx.send(()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("single watch event must immediately wake PoC Notify");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), syncer.recv_global_version())
                .await
                .unwrap(),
            tidb_domain::GlobalVersionEvent::Updated
        );
        syncer.close().await;
    }

    mod test_support {
        use std::collections::{BTreeMap, HashMap};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
        use std::time::Duration;

        use futures::future::BoxFuture;
        use poc_kv::KeyRange;
        use tidb_distsql::DagContext;
        use tidb_domain::infosync::{EtcdBackend, EtcdKv, EtcdSession};
        use tidb_infoschema::meta;
        use tidb_infoschema::structure::new_structure;
        use tidb_kv::Context as KvContext;
        use tidb_kv::error::ErrNotExist;
        use tidb_kv::key::Key;
        use tidb_kv::kv::{
            BatchGetOption, BatchGetter, Client as KvClientTrait, GetOption, Getter,
            Iterator as KvIterator, KvFuture, OptionValue, Retriever, Snapshot, Storage,
            Transaction, TxnOption, ValueEntry, new_value_entry,
        };
        use tidb_kv::version::{Version, new_version};
        use tidb_meta::InfoSchema;
        use tidb_model::{
            ActionCreateTable, ColumnInfo, DBInfo, SchemaDiff, StatePublic, TableInfo,
        };
        use tidb_mysql_protocol::Value;
        use tidb_parser::model::CIStr;
        use tidb_parser::types::FieldType;
        use tidb_sql::{PlanContext, Statement};
        use tokio::sync::{Notify, mpsc, watch};

        use super::SyncKvBackend;
        use crate::{Error, Result, privilege_loader};

        pub type Pairs = BTreeMap<Vec<u8>, Vec<u8>>;

        pub struct MemSnap(pub Pairs);

        impl Getter for MemSnap {
            fn get<'a>(
                &'a self,
                _: &'a KvContext,
                k: &'a Key,
                _: &'a [GetOption],
            ) -> KvFuture<'a, ValueEntry> {
                let r = match self.0.get(&k.0) {
                    Some(v) => Ok(new_value_entry(v.clone(), 0)),
                    None => Err(ErrNotExist.clone()),
                };
                Box::pin(async move { r })
            }
        }

        struct MemIter {
            pairs: Vec<(Vec<u8>, Vec<u8>)>,
            idx: usize,
            key: Key,
        }

        impl KvIterator for MemIter {
            fn valid(&self) -> bool {
                self.idx < self.pairs.len()
            }
            fn key(&self) -> &Key {
                &self.key
            }
            fn value(&self) -> &[u8] {
                self.pairs.get(self.idx).map_or(&[], |p| p.1.as_slice())
            }
            fn next(&mut self) -> KvFuture<'_, ()> {
                self.idx += 1;
                self.key = Key(self
                    .pairs
                    .get(self.idx)
                    .map(|p| p.0.clone())
                    .unwrap_or_default());
                Box::pin(async { Ok(()) })
            }
            fn close(&mut self) {}
        }

        impl Retriever for MemSnap {
            fn iter<'a: 'f, 'f>(
                &'a self,
                k: &'f Key,
                upper: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                let pairs: Vec<_> = self
                    .0
                    .range(k.0.clone()..)
                    .take_while(|(key, _)| {
                        upper.0.is_empty() || key.as_slice() < upper.0.as_slice()
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let key = Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
                Box::pin(async move {
                    Ok(Box::new(MemIter { pairs, idx: 0, key }) as Box<dyn KvIterator + 'a>)
                })
            }
            fn iter_reverse<'a: 'f, 'f>(
                &'a self,
                _: &'f Key,
                _: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                unimplemented!()
            }
        }

        impl BatchGetter for MemSnap {
            fn batch_get<'a>(
                &'a self,
                _: &'a KvContext,
                _: &'a [Key],
                _: &'a [BatchGetOption],
            ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
                unimplemented!()
            }
        }

        impl Snapshot for MemSnap {
            fn set_option(&self, _: isize, _: OptionValue) {}
        }

        pub struct SwappableStorage {
            pub snap: parking_lot::RwLock<Arc<MemSnap>>,
            pub ts: AtomicU64,
            pub snapshot_calls: AtomicUsize,
        }

        impl SwappableStorage {
            pub fn new(initial: Arc<MemSnap>) -> Self {
                Self {
                    snap: parking_lot::RwLock::new(initial),
                    ts: AtomicU64::new(1000 << 18),
                    snapshot_calls: AtomicUsize::new(0),
                }
            }
        }

        impl Storage for SwappableStorage {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                unimplemented!()
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                self.snapshot_calls.fetch_add(1, Ordering::AcqRel);
                Arc::clone(&*self.snap.read()) as Arc<dyn Snapshot>
            }
            fn get_client(&self) -> Arc<dyn KvClientTrait> {
                unimplemented!()
            }
            fn close(&self) -> std::result::Result<(), tidb_base::Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "swappable-test-store".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                let ts = self.ts.fetch_add(1 << 18, Ordering::SeqCst);
                Box::pin(async move { Ok(new_version(ts)) })
            }
            fn name(&self) -> String {
                "swappable-test-store".to_owned()
            }
            fn describe(&self) -> String {
                "swappable-test-store".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
        }

        struct SnapMetaReader {
            storage: Arc<SwappableStorage>,
            policy: tidb_domain::MetaReadPolicy,
        }

        impl privilege_loader::MetaKvReader for SnapMetaReader {
            fn scan_all(
                &self,
                ts: u64,
                range: KeyRange,
            ) -> BoxFuture<'_, Result<Vec<(Vec<u8>, Vec<u8>)>>> {
                Box::pin(async move {
                    let snap = self.storage.get_snapshot(new_version(ts));
                    self.policy.apply_snapshot_options(
                        snap.as_ref(),
                        tidb_domain::MetaReadTier::Probe,
                        tidb_kv::option::InternalTxnMeta,
                    );
                    let mut it = snap
                        .iter(&Key(range.start), &Key(range.end))
                        .await
                        .map_err(Error::Base)?;
                    let mut pairs = Vec::new();
                    while it.valid() {
                        pairs.push((it.key().0.clone(), it.value().to_vec()));
                        it.next().await.map_err(Error::Base)?;
                    }
                    Ok(pairs)
                })
            }
        }

        pub struct StorageSyncKv {
            storage: Arc<SwappableStorage>,
        }

        impl StorageSyncKv {
            pub fn new(storage: Arc<SwappableStorage>) -> Self {
                Self { storage }
            }
        }

        impl SyncKvBackend for StorageSyncKv {
            fn current_ts(&self) -> BoxFuture<'_, Result<u64>> {
                Box::pin(async move {
                    self.storage
                        .current_version("")
                        .await
                        .map(|v| v.ver)
                        .map_err(|e| Error::Other(e.to_string()))
                })
            }

            fn load_mysql_table_infos<'a>(
                &'a self,
                ts: u64,
                wanted: &'a [&'a str],
                policy: &'a tidb_domain::MetaReadPolicy,
            ) -> BoxFuture<'a, Result<HashMap<String, TableInfo>>> {
                let policy = policy.clone();
                Box::pin(async move {
                    let reader = SnapMetaReader {
                        storage: Arc::clone(&self.storage),
                        policy,
                    };
                    privilege_loader::load_mysql_table_infos_filtered_with(&reader, ts, wanted)
                        .await
                })
            }

            fn load_poc_schema<'a>(
                &'a self,
                ts: u64,
                loaded_version: Option<i64>,
                force_full: bool,
                policy: &'a tidb_domain::MetaReadPolicy,
            ) -> BoxFuture<'a, Result<(i64, Option<InfoSchema>)>> {
                let policy = policy.clone();
                Box::pin(async move {
                    let probe_snap = self.storage.get_snapshot(new_version(ts));
                    policy.apply_snapshot_options(
                        probe_snap.as_ref(),
                        tidb_domain::MetaReadTier::Probe,
                        tidb_kv::option::InternalTxnMeta,
                    );
                    let reader = meta::new_reader(Arc::clone(&probe_snap));
                    let version = reader
                        .get_schema_version_with_non_empty_diff()
                        .await
                        .map_err(Error::Base)?;
                    let full_load = force_full || loaded_version.is_none_or(|l| l < version);
                    if !full_load {
                        return Ok((version, None));
                    }
                    let full_snap = self.storage.get_snapshot(new_version(ts));
                    policy.apply_snapshot_options(
                        full_snap.as_ref(),
                        tidb_domain::MetaReadTier::FullLoad,
                        tidb_kv::option::InternalTxnMeta,
                    );
                    let db_prefix = tidb_meta::keys::hash_data_prefix(tidb_meta::keys::DBS_KEY);
                    let db_upper = tidb_meta::keys::prefix_next(&db_prefix);
                    let mut it = full_snap
                        .iter(&Key(db_prefix), &Key(db_upper))
                        .await
                        .map_err(Error::Base)?;
                    let mut dbs = Vec::new();
                    while it.valid() {
                        let db: tidb_meta::model::DbInfo = serde_json::from_slice(it.value())
                            .map_err(|e| Error::Other(e.to_string()))?;
                        let tbl_prefix =
                            tidb_meta::keys::hash_data_prefix(&tidb_meta::keys::db_key(db.id));
                        let tbl_upper = tidb_meta::keys::prefix_next(&tbl_prefix);
                        let mut tbl_it = full_snap
                            .iter(&Key(tbl_prefix), &Key(tbl_upper))
                            .await
                            .map_err(Error::Base)?;
                        let mut tables = Vec::new();
                        while tbl_it.valid() {
                            let tbl: tidb_meta::model::TableInfo =
                                serde_json::from_slice(tbl_it.value())
                                    .map_err(|e| Error::Other(e.to_string()))?;
                            tables.push(tbl);
                            tbl_it.next().await.map_err(Error::Base)?;
                        }
                        dbs.push((db, tables));
                        it.next().await.map_err(Error::Base)?;
                    }
                    Ok((version, Some(InfoSchema::new(version, dbs))))
                })
            }

            fn read_mdl_rows<'a>(
                &'a self,
                _ts: u64,
                schema: &'a InfoSchema,
                _dag: &'a DagContext,
                _policy: &'a tidb_domain::MetaReadPolicy,
            ) -> BoxFuture<'a, Result<Vec<Vec<Value>>>> {
                Box::pin(async move {
                    if schema.schema_by_name("mysql").is_none() {
                        return Ok(Vec::new());
                    }
                    let lowered = tidb_sql::parse_and_lower(
                        "SELECT job_id, version, table_ids FROM mysql.tidb_mdl_info",
                    )?;
                    let Statement::Select(sel) = &lowered.stmt else {
                        unreachable!("a SELECT")
                    };
                    let _plan = tidb_sql::plan_select(
                        sel,
                        schema,
                        PlanContext {
                            current_db: None,
                            params: &[],
                            describe_only: false,
                        },
                    )?;
                    Ok(Vec::new())
                })
            }
        }

        #[derive(Default)]
        pub struct RecordedEtcdState {
            pub kvs: BTreeMap<String, (String, Option<i64>)>,
            pub put_keys: Vec<String>,
            pub put_mono_keys: Vec<String>,
            pub watch_keys: Vec<String>,
            pub sessions_created: usize,
            pub revoked_leases: Vec<i64>,
            pub next_lease: i64,
            pub done_txs: Vec<watch::Sender<bool>>,
            pub watch_txs: Vec<mpsc::Sender<()>>,
        }

        pub struct RecordedEtcd {
            pub state: parking_lot::Mutex<RecordedEtcdState>,
            pub fail_all_ops: AtomicBool,
            pub pause_next_revoke: AtomicBool,
            pub revoke_entered: Notify,
            pub release_revoke: Notify,
            pub pause_next_session: AtomicBool,
            pub session_entered: Notify,
            pub release_session: Notify,
        }

        impl RecordedEtcd {
            pub fn new() -> Arc<Self> {
                Arc::new(Self {
                    state: parking_lot::Mutex::new(RecordedEtcdState::default()),
                    fail_all_ops: AtomicBool::new(false),
                    pause_next_revoke: AtomicBool::new(false),
                    revoke_entered: Notify::new(),
                    release_revoke: Notify::new(),
                    pause_next_session: AtomicBool::new(false),
                    session_entered: Notify::new(),
                    release_session: Notify::new(),
                })
            }
        }

        impl EtcdBackend for RecordedEtcd {
            fn endpoints(&self) -> Vec<String> {
                vec!["127.0.0.1:2379".to_owned()]
            }
            fn new_session(
                &self,
                _ttl_secs: i64,
            ) -> BoxFuture<'_, std::result::Result<EtcdSession, tidb_base::Error>> {
                Box::pin(async move {
                    if self.fail_all_ops.load(Ordering::Acquire) {
                        return Err(tidb_base::errors::new("etcd unreachable"));
                    }
                    if self.pause_next_session.swap(false, Ordering::AcqRel) {
                        let notified = self.release_session.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        self.session_entered.notify_waiters();
                        notified.await;
                    }
                    let mut st = self.state.lock();
                    st.next_lease += 1;
                    st.sessions_created += 1;
                    let lease = st.next_lease;
                    let (done_tx, done_rx) = watch::channel(false);
                    let (stop_tx, _stop_rx) = watch::channel(false);
                    st.done_txs.push(done_tx);
                    Ok(EtcdSession::new(lease, done_rx, Some(stop_tx)))
                })
            }
            fn put(
                &self,
                key: &str,
                val: &str,
                lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<(), tidb_base::Error>> {
                let key = key.to_owned();
                let val = val.to_owned();
                Box::pin(async move {
                    if self.fail_all_ops.load(Ordering::Acquire) {
                        return Err(tidb_base::errors::new("etcd unreachable"));
                    }
                    let mut st = self.state.lock();
                    st.put_keys.push(key.clone());
                    st.kvs.insert(key, (val, lease));
                    Ok(())
                })
            }
            fn get(
                &self,
                key: &str,
                prefix: bool,
                _first_create: bool,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<Vec<EtcdKv>, tidb_base::Error>> {
                let key = key.to_owned();
                Box::pin(async move {
                    if self.fail_all_ops.load(Ordering::Acquire) {
                        return Err(tidb_base::errors::new("etcd unreachable"));
                    }
                    let st = self.state.lock();
                    let kvs = st
                        .kvs
                        .iter()
                        .filter(|(k, _)| {
                            if prefix {
                                k.starts_with(&key)
                            } else {
                                k.as_str() == key
                            }
                        })
                        .map(|(k, (v, _))| EtcdKv {
                            key: k.as_bytes().to_vec(),
                            value: v.as_bytes().to_vec(),
                        })
                        .collect();
                    Ok(kvs)
                })
            }
            fn delete(
                &self,
                key: &str,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<(), tidb_base::Error>> {
                let key = key.to_owned();
                Box::pin(async move {
                    if self.fail_all_ops.load(Ordering::Acquire) {
                        return Err(tidb_base::errors::new("etcd unreachable"));
                    }
                    self.state.lock().kvs.remove(&key);
                    Ok(())
                })
            }
            fn revoke_lease(
                &self,
                lease_id: i64,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<(), tidb_base::Error>> {
                Box::pin(async move {
                    if self.fail_all_ops.load(Ordering::Acquire) {
                        return Err(tidb_base::errors::new("etcd unreachable"));
                    }
                    if self.pause_next_revoke.swap(false, Ordering::AcqRel) {
                        let notified = self.release_revoke.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        self.revoke_entered.notify_waiters();
                        notified.await;
                    }
                    let mut st = self.state.lock();
                    st.revoked_leases.push(lease_id);
                    st.kvs.retain(|_, (_, l)| *l != Some(lease_id));
                    Ok(())
                })
            }
            fn watch_prefix(
                &self,
                prefix: &str,
            ) -> BoxFuture<'_, std::result::Result<mpsc::Receiver<()>, tidb_base::Error>>
            {
                let prefix = prefix.to_owned();
                Box::pin(async move {
                    let mut st = self.state.lock();
                    st.watch_keys.push(prefix);
                    let (tx, rx) = mpsc::channel(1);
                    st.watch_txs.push(tx);
                    Ok(rx)
                })
            }
            fn watch_key(
                &self,
                key: &str,
            ) -> BoxFuture<'_, std::result::Result<mpsc::Receiver<()>, tidb_base::Error>>
            {
                let key = key.to_owned();
                Box::pin(async move {
                    let mut st = self.state.lock();
                    st.watch_keys.push(key);
                    let (tx, rx) = mpsc::channel(1);
                    st.watch_txs.push(tx);
                    Ok(rx)
                })
            }
            fn put_mono_once(
                &self,
                key: &str,
                val: &str,
                lease: Option<i64>,
                _timeout: Duration,
            ) -> BoxFuture<'_, std::result::Result<bool, tidb_base::Error>> {
                let key = key.to_owned();
                let val = val.as_bytes().to_vec();
                let val_str = String::from_utf8_lossy(&val).into_owned();
                Box::pin(async move {
                    let mut st = self.state.lock();
                    st.put_keys.push(key.clone());
                    st.put_mono_keys.push(key.clone());
                    st.kvs.insert(key, (val_str, lease));
                    Ok(true)
                })
            }
        }

        pub fn valid_mdl_table() -> TableInfo {
            let col = |id: i64, name: &str, tp: u8| {
                Arc::new(ColumnInfo {
                    id,
                    name: CIStr::new(name),
                    offset: (id - 1) as isize,
                    field_type: FieldType::new(tp),
                    state: StatePublic,
                    ..Default::default()
                })
            };
            TableInfo {
                id: 11,
                name: CIStr::new("tidb_mdl_info"),
                columns: Some(vec![
                    col(1, "job_id", tidb_base::mysql::TypeLonglong),
                    col(2, "version", tidb_base::mysql::TypeLonglong),
                    col(3, "table_ids", tidb_base::mysql::TypeVarchar),
                ]),
                state: StatePublic,
                version: 5,
                max_column_id: 3,
                ..Default::default()
            }
        }

        pub fn build_snap(version: i64, include_mysql_mdl: Option<&str>) -> Arc<MemSnap> {
            let s = new_structure(Arc::new(MemSnap(Pairs::new())), b"m");
            let mut pairs = Pairs::new();
            let db = DBInfo {
                id: 2,
                name: CIStr::new("test"),
                charset: "utf8mb4".into(),
                collate: "utf8mb4_bin".into(),
                state: StatePublic,
                ..Default::default()
            };
            pairs.insert(
                s.encode_hash_data_key(b"DBs", &meta::db_key_of(2)),
                db.marshal_json().unwrap().into_bytes(),
            );
            if let Some(mdl_json) = include_mysql_mdl {
                let mysql_db = DBInfo {
                    id: 1,
                    name: CIStr::new("mysql"),
                    charset: "utf8mb4".into(),
                    collate: "utf8mb4_bin".into(),
                    state: StatePublic,
                    ..Default::default()
                };
                pairs.insert(
                    s.encode_hash_data_key(b"DBs", &meta::db_key_of(1)),
                    mysql_db.marshal_json().unwrap().into_bytes(),
                );
                pairs.insert(
                    s.encode_hash_data_key(&meta::db_key_of(1), &meta::table_key_of(11)),
                    mdl_json.as_bytes().to_vec(),
                );
            }
            for v in 1..=version {
                let diff = SchemaDiff {
                    version: v,
                    type_: ActionCreateTable,
                    schema_id: if include_mysql_mdl.is_some() && v == 1 {
                        1
                    } else {
                        2
                    },
                    table_id: 10 + v,
                    ..Default::default()
                };
                pairs.insert(
                    s.encode_string_data_key(format!("Diff:{v}").as_bytes()),
                    diff.marshal_json().unwrap().into_bytes(),
                );
            }
            pairs.insert(
                s.encode_string_data_key(b"SchemaVersionKey"),
                version.to_string().into_bytes(),
            );
            Arc::new(MemSnap(pairs))
        }

        /// Proof that the caller already holds [`crate::UPGRADE_METRIC_TEST_LOCK`] (in either
        /// shared or exclusive mode), so [`TestSchemaSync::start_with_held_upgrade_lock`] does not
        /// re-acquire it and preserves strict lock ordering (`UPGRADE_METRIC_TEST_LOCK` ->
        /// `LOAD_SCHEMA_METRIC_LOCK`).
        pub(super) trait HeldUpgradeLock {}
        impl HeldUpgradeLock for tokio::sync::RwLockReadGuard<'static, ()> {}
        impl HeldUpgradeLock for tokio::sync::RwLockWriteGuard<'static, ()> {}

        /// Test wrapper around [`super::SchemaSync`] that automatically acquires:
        /// 1. A shared read guard on [`crate::UPGRADE_METRIC_TEST_LOCK`] (unless the caller
        ///    already holds it via [`TestSchemaSync::start_with_held_upgrade_lock`]), because
        ///    every `SchemaSync` background loop writes `tidbrs_unknown_metadata{kind="systable"}`
        ///    via `UpgradeGuard::clear_systable_refusal(SystableSource::Mdl)`.
        /// 2. A shared read guard on [`super::LOAD_SCHEMA_METRIC_LOCK`] whenever
        ///    `should_build_ported_domain(&cfg)` is true.
        ///
        /// Both guards are held until [`TestSchemaSync::shutdown`] has awaited all background tasks.
        pub(super) struct TestSchemaSync {
            sync: super::SchemaSync,
            load_schema_metric_guard:
                parking_lot::Mutex<Option<tokio::sync::RwLockReadGuard<'static, ()>>>,
            upgrade_metric_guard:
                parking_lot::Mutex<Option<tokio::sync::RwLockReadGuard<'static, ()>>>,
        }

        impl std::ops::Deref for TestSchemaSync {
            type Target = super::SchemaSync;
            fn deref(&self) -> &super::SchemaSync {
                &self.sync
            }
        }

        impl TestSchemaSync {
            #[allow(clippy::too_many_arguments)]
            pub(super) async fn start(
                kv: Arc<dyn SyncKvBackend>,
                storage: Arc<dyn tidb_kv::kv::Storage>,
                etcd: Option<super::EtcdClient>,
                etcd_backend: Arc<dyn tidb_domain::infosync::EtcdBackend>,
                cfg: super::SyncConfig,
                ctrl_handle: tokio::runtime::Handle,
                server_id_hooks: Option<(
                    tidb_domain::AcquireServerIdFn,
                    tidb_domain::ReleaseServerIdFn,
                )>,
            ) -> Result<Self> {
                let upgrade_guard = crate::UPGRADE_METRIC_TEST_LOCK.read().await;
                Self::start_inner(
                    Some(upgrade_guard),
                    kv,
                    storage,
                    etcd,
                    etcd_backend,
                    cfg,
                    ctrl_handle,
                    server_id_hooks,
                )
                .await
            }

            #[allow(clippy::too_many_arguments)]
            pub(super) async fn start_with_held_upgrade_lock(
                _held: &impl HeldUpgradeLock,
                kv: Arc<dyn SyncKvBackend>,
                storage: Arc<dyn tidb_kv::kv::Storage>,
                etcd: Option<super::EtcdClient>,
                etcd_backend: Arc<dyn tidb_domain::infosync::EtcdBackend>,
                cfg: super::SyncConfig,
                ctrl_handle: tokio::runtime::Handle,
                server_id_hooks: Option<(
                    tidb_domain::AcquireServerIdFn,
                    tidb_domain::ReleaseServerIdFn,
                )>,
            ) -> Result<Self> {
                Self::start_inner(
                    None,
                    kv,
                    storage,
                    etcd,
                    etcd_backend,
                    cfg,
                    ctrl_handle,
                    server_id_hooks,
                )
                .await
            }

            #[allow(clippy::too_many_arguments)]
            async fn start_inner(
                upgrade_guard: Option<tokio::sync::RwLockReadGuard<'static, ()>>,
                kv: Arc<dyn SyncKvBackend>,
                storage: Arc<dyn tidb_kv::kv::Storage>,
                etcd: Option<super::EtcdClient>,
                etcd_backend: Arc<dyn tidb_domain::infosync::EtcdBackend>,
                cfg: super::SyncConfig,
                ctrl_handle: tokio::runtime::Handle,
                server_id_hooks: Option<(
                    tidb_domain::AcquireServerIdFn,
                    tidb_domain::ReleaseServerIdFn,
                )>,
            ) -> Result<Self> {
                let load_schema_guard = if super::should_build_ported_domain(&cfg) {
                    Some(super::LOAD_SCHEMA_METRIC_LOCK.read().await)
                } else {
                    None
                };
                let sync = super::SchemaSync::start_with_backends_inner(
                    kv,
                    storage,
                    etcd,
                    etcd_backend,
                    cfg,
                    ctrl_handle,
                    server_id_hooks,
                )
                .await?;
                Ok(Self {
                    sync,
                    load_schema_metric_guard: parking_lot::Mutex::new(load_schema_guard),
                    upgrade_metric_guard: parking_lot::Mutex::new(upgrade_guard),
                })
            }

            pub(super) fn holds_load_schema_read_guard(&self) -> bool {
                self.load_schema_metric_guard.lock().is_some()
            }

            pub(super) fn holds_upgrade_read_guard(&self) -> bool {
                self.upgrade_metric_guard.lock().is_some()
            }

            pub(super) async fn shutdown(&self) {
                self.sync.shutdown().await;
                self.load_schema_metric_guard.lock().take();
                self.upgrade_metric_guard.lock().take();
            }
        }
    }

    /// `SyncConfig::stats_lease` (the server's `[performance] stats-lease`)
    /// is the ported domain's statistics lease, so its stats loop loads statistics written by
    /// another TiDB at that period.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_lease_reaches_ported_domain() {
        let _mdl_guard = crate::TEST_ENABLE_MDL_LOCK.lock().await;
        use test_support::{RecordedEtcd, StorageSyncKv, SwappableStorage, build_snap};
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let etcd = RecordedEtcd::new();
        let storage = Arc::new(SwappableStorage::new(build_snap(1, None)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4012, 10092),
            DagContext::select_utc(),
        );
        assert_eq!(cfg.stats_lease, tidb_domain::DEFAULT_STATS_LEASE);
        cfg.ported_domain = true;
        cfg.use_domain_sync_loop = false;
        cfg.limits.schema_lease = Duration::from_secs(15);
        cfg.limits.max_staleness = Duration::from_secs(15);
        cfg.stats_lease = Duration::from_millis(100);

        let sync = test_support::TestSchemaSync::start(
            kv,
            storage as Arc<dyn Storage>,
            None,
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            cfg,
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("sync starts");
        let ported = sync.ported_domain().expect("ported domain present");
        assert_eq!(ported.stats_lease(), Some(Duration::from_millis(100)));
        sync.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn schema_sync_engine_poc_vs_domain_single_ownership() {
        let _mdl_guard = crate::TEST_ENABLE_MDL_LOCK.lock().await;
        let prev_mdl = tidb_sessionctx::variable::tidb_vars::EnableMDL.load(Ordering::SeqCst);
        struct RestoreMdl(bool);
        impl Drop for RestoreMdl {
            fn drop(&mut self) {
                tidb_sessionctx::variable::tidb_vars::EnableMDL.store(self.0, Ordering::SeqCst);
            }
        }
        let _restore_mdl = RestoreMdl(prev_mdl);
        use test_support::{RecordedEtcd, StorageSyncKv, SwappableStorage, build_snap};
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let handle = tokio::runtime::Handle::current();

        // 1. `--schema-sync-engine=poc` (default even with `ported_domain = true`):
        //    `SchemaSync` owns etcd registration, global watch, topology, and `minstartts`;
        //    `Domain`'s keepers (`init` / `start` / `close`) MUST NEVER be started.
        let poc_etcd = RecordedEtcd::new();
        let poc_storage = Arc::new(SwappableStorage::new(build_snap(1, None)));
        let poc_kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&poc_storage)));
        let poc_info = ServerInfo::new("127.0.0.1".to_owned(), 4001, 10081);
        let mut poc_cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            poc_info.clone(),
            DagContext::select_utc(),
        );
        poc_cfg.ported_domain = true;
        poc_cfg.use_domain_sync_loop = false;
        poc_cfg.tick = Duration::from_millis(25);
        poc_cfg.mdl_recheck = Duration::from_millis(10);
        poc_cfg.min_start_ts_interval = Duration::from_millis(30);
        poc_cfg.limits.schema_lease = Duration::from_secs(15);
        poc_cfg.limits.max_staleness = Duration::from_secs(15);

        let poc_sync = test_support::TestSchemaSync::start(
            poc_kv,
            poc_storage as Arc<dyn Storage>,
            None,
            Arc::clone(&poc_etcd) as Arc<dyn EtcdBackend>,
            poc_cfg,
            handle.clone(),
            None,
        )
        .await
        .expect("poc sync starts");
        assert!(
            poc_sync.wait_admissible(Duration::from_secs(15)).await,
            "poc mode must become admissible"
        );
        let poc_ported = poc_sync.ported_domain().expect("ported domain present");
        assert!(
            poc_ported.info_syncer().is_none(),
            "poc mode must NOT call Domain::init/start (no attached InfoSyncer)"
        );
        assert!(
            poc_ported.schema_syncer().is_none(),
            "poc mode must NOT attach EtcdSchemaSyncer to Domain"
        );
        assert!(poc_sync.inner.topology_keeper_handle.lock().await.is_some());
        assert!(poc_sync.inner.min_start_ts_handle.lock().await.is_some());
        let poc_min_ts_key = keys::min_start_ts(&poc_info.ddl_id);
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut poc_min_ts_writes = 0;
        while Instant::now() < deadline {
            poc_min_ts_writes = poc_etcd
                .state
                .lock()
                .put_keys
                .iter()
                .filter(|k| *k == &poc_min_ts_key)
                .count();
            if poc_min_ts_writes >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            poc_min_ts_writes >= 2,
            "poc mode must drive periodic minstartts writes via SchemaSync, got {poc_min_ts_writes}"
        );
        poc_sync.shutdown().await;
        assert!(poc_etcd.state.lock().kvs.is_empty());

        // 2. `--schema-sync-engine=domain`:
        //    `Domain::init`, `Domain::start` (`load_schema_in_loop` + `info_syncer_keeper` +
        //    `topology_syncer_keeper`), and `Domain::close` are wired cleanly with `Domain` as
        //    the SOLE owner of minstartts, topology, etcd registration, and server_id release.
        let dom_etcd = RecordedEtcd::new();
        let dom_storage = Arc::new(SwappableStorage::new(build_snap(1, None)));
        let dom_kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&dom_storage)));
        let dom_info = ServerInfo::new("127.0.0.1".to_owned(), 4002, 10082);
        let mut dom_cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            dom_info.clone(),
            DagContext::select_utc(),
        );
        dom_cfg.ported_domain = true;
        dom_cfg.use_domain_sync_loop = true;
        dom_cfg.tick = Duration::from_millis(25);
        dom_cfg.mdl_recheck = Duration::from_millis(10);
        dom_cfg.min_start_ts_interval = Duration::from_millis(25);
        dom_cfg.limits.schema_lease = Duration::from_secs(15);
        dom_cfg.limits.max_staleness = Duration::from_secs(15);

        let acquired = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));
        let acq_flag = Arc::clone(&acquired);
        let rel_flag = Arc::clone(&released);
        let acq_hook: tidb_domain::AcquireServerIdFn = Arc::new(move || {
            let f = Arc::clone(&acq_flag);
            Box::pin(async move {
                f.store(true, Ordering::SeqCst);
                Ok(42)
            })
        });
        let rel_hook: tidb_domain::ReleaseServerIdFn = Arc::new(move || {
            let f = Arc::clone(&rel_flag);
            Box::pin(async move {
                f.store(true, Ordering::SeqCst);
            })
        });

        let dom_sync = test_support::TestSchemaSync::start(
            dom_kv,
            dom_storage as Arc<dyn Storage>,
            None,
            Arc::clone(&dom_etcd) as Arc<dyn EtcdBackend>,
            dom_cfg,
            handle,
            Some((acq_hook, rel_hook)),
        )
        .await
        .expect("domain sync starts");
        assert!(
            dom_sync.wait_admissible(Duration::from_secs(15)).await,
            "domain mode must become admissible"
        );
        // Wait past several legacy PoC intervals (tick=25ms, min_start_ts_interval=25ms)
        // to prove legacy PoC minstartts / topology / registration loops do NOT fire.
        tokio::time::sleep(Duration::from_millis(110)).await;

        assert!(acquired.load(Ordering::SeqCst));
        assert_eq!(dom_sync.server_id(), 42);
        let dom_ported = dom_sync.ported_domain().expect("ported domain present");
        assert!(dom_ported.info_syncer().is_some());
        assert!(dom_ported.schema_syncer().is_some());
        assert_eq!(dom_ported.server_id(), 42);
        assert!(
            dom_sync.inner.topology_keeper_handle.lock().await.is_none(),
            "domain mode must NOT spawn SchemaSync topology_keeper"
        );
        assert!(
            dom_sync.inner.min_start_ts_handle.lock().await.is_none(),
            "domain mode must NOT spawn SchemaSync report_min_start_ts_loop"
        );

        let dom_min_ts_key = keys::min_start_ts(&dom_info.ddl_id);
        let dom_self_ver_key = keys::self_schema_version(&dom_info.ddl_id);
        let topo_info_key = format!(
            "{}/127.0.0.1:4002/info",
            tidb_domain::infosync::TopologyInformationPath
        );
        let topo_ttl_key = format!(
            "{}/127.0.0.1:4002/ttl",
            tidb_domain::infosync::TopologyInformationPath
        );
        {
            let st = dom_etcd.state.lock();
            // Single ownership: 3 etcd sessions total (InfoSyncer info, InfoSyncer topology, EtcdSchemaSyncer)
            // — zero duplicate session from SchemaSync::register!
            assert_eq!(st.sessions_created, 3);
            assert_eq!(
                st.put_keys.iter().filter(|k| *k == &dom_min_ts_key).count(),
                0,
                "legacy SchemaSync report_min_start_ts_loop must NOT write minstartts in domain mode"
            );
            assert_eq!(
                st.watch_keys
                    .iter()
                    .filter(|k| k.as_str() == tidb_domain::DDLGlobalSchemaVersion)
                    .count(),
                1,
                "exactly one global_schema_version watch (owned by EtcdSchemaSyncer), got {:?}",
                st.watch_keys
            );
            assert_eq!(
                st.put_keys
                    .iter()
                    .filter(|k| *k == &topo_info_key || *k == &topo_ttl_key)
                    .count(),
                2,
                "topology info+ttl written once by Domain::init with zero duplicate refresh"
            );
            let self_ver = st.kvs.get(&dom_self_ver_key).map(|(v, _)| v.as_str());
            assert!(
                matches!(self_ver, Some("0" | "1")),
                "EtcdSchemaSyncer must own {dom_self_ver_key}, got {self_ver:?}"
            );
            let stored_info: ServerInfo = serde_json::from_str(
                &st.kvs
                    .get(&dom_info.key())
                    .expect("Domain::init wrote /tidb/server/info")
                    .0,
            )
            .unwrap();
            assert_eq!(stored_info.server_id, 42);
        }

        dom_sync.shutdown().await;
        assert!(
            released.load(Ordering::SeqCst),
            "Domain::close must invoke release_server_id"
        );
        assert_eq!(dom_sync.server_id(), 0);
        {
            let st = dom_etcd.state.lock();
            for key in [
                dom_info.key(),
                dom_self_ver_key,
                dom_min_ts_key,
                topo_info_key,
                topo_ttl_key,
            ] {
                assert!(
                    !st.kvs.contains_key(&key),
                    "Domain::close must remove {key}"
                );
            }
            assert_eq!(st.revoked_leases.len(), 3);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn domain_mdl_loop_single_owner_and_dual_stack_withhold_release() {
        use test_support::{MemSnap, Pairs, RecordedEtcd, StorageSyncKv, SwappableStorage};
        use tidb_base::mysql::{PriKeyFlag, TypeLonglong, TypeString};
        use tidb_domain::infosync::EtcdBackend;
        use tidb_infoschema::meta;
        use tidb_infoschema::structure::new_structure;
        use tidb_kv::key::{Handle, IntHandle};
        use tidb_kv::kv::Storage;
        use tidb_model::{
            ActionCreateTable, ColumnInfo, DBInfo, SchemaDiff, StatePublic, TableInfo,
        };
        use tidb_parser::model::CIStr;
        use tidb_parser::types::FieldType;
        use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
        use tidb_tablecodec::rowcodec::Encoder;
        use tidb_tablecodec::tablecodec as tc;
        use tidb_types::datum::Datum;

        let _mdl_guard = crate::TEST_ENABLE_MDL_LOCK.lock().await;
        let prev_mdl = tidb_sessionctx::variable::tidb_vars::EnableMDL.load(Ordering::SeqCst);
        struct RestoreMdl(bool);
        impl Drop for RestoreMdl {
            fn drop(&mut self) {
                tidb_sessionctx::variable::tidb_vars::EnableMDL.store(self.0, Ordering::SeqCst);
            }
        }
        let _restore_mdl = RestoreMdl(prev_mdl);

        struct BlockerSm(parking_lot::Mutex<bool>);
        impl SessionManager for BlockerSm {
            fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
                HashMap::new()
            }
            fn get_process_info(&self, _: u64) -> Option<Arc<ProcessInfo>> {
                None
            }
            fn kill(&self, _: u64, _: bool, _: bool, _: bool) {}
            fn kill_all_connections(&self) {}
            fn server_id(&self) -> u64 {
                1
            }
            fn check_old_running_txn(
                &self,
                jobs_ver_map: &mut HashMap<i64, i64>,
                jobs_ids_map: &HashMap<i64, String>,
            ) {
                if *self.0.lock() {
                    jobs_ver_map.retain(|&jid, _| {
                        !jobs_ids_map
                            .get(&jid)
                            .is_some_and(|s| s.split(',').any(|p| p.trim() == "10"))
                    });
                }
            }
        }

        let col = |id: i64, name: &str, tp: u8, pk: bool| {
            let mut ft = FieldType::new(tp);
            if pk {
                ft.set_flag(PriKeyFlag);
            }
            Arc::new(ColumnInfo {
                id,
                name: CIStr::new(name),
                offset: (id - 1) as isize,
                field_type: ft,
                state: StatePublic,
                ..Default::default()
            })
        };
        let s = new_structure(Arc::new(MemSnap(Pairs::new())), b"m");
        let mut pairs = Pairs::new();
        let mysql_db = DBInfo {
            id: 1,
            name: CIStr::new("mysql"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            ..Default::default()
        };
        let test_db = DBInfo {
            id: 2,
            name: CIStr::new("test"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            ..Default::default()
        };
        let ddl_job_tbl = TableInfo {
            id: 51,
            name: CIStr::new("tidb_ddl_job"),
            columns: Some(vec![col(1, "job_id", TypeLonglong, true)]),
            pk_is_handle: true,
            state: StatePublic,
            version: 1,
            max_column_id: 1,
            ..Default::default()
        };
        let mdl_info_tbl = TableInfo {
            id: 52,
            name: CIStr::new("tidb_mdl_info"),
            columns: Some(vec![
                col(1, "job_id", TypeLonglong, true),
                col(2, "version", TypeLonglong, false),
                col(3, "table_ids", TypeString, false),
            ]),
            pk_is_handle: true,
            state: StatePublic,
            version: 1,
            max_column_id: 3,
            ..Default::default()
        };
        pairs.insert(
            s.encode_hash_data_key(b"DBs", &meta::db_key_of(1)),
            mysql_db.marshal_json().unwrap().into_bytes(),
        );
        pairs.insert(
            s.encode_hash_data_key(b"DBs", &meta::db_key_of(2)),
            test_db.marshal_json().unwrap().into_bytes(),
        );
        pairs.insert(
            s.encode_hash_data_key(&meta::db_key_of(1), &meta::table_key_of(51)),
            ddl_job_tbl.marshal_json().unwrap().into_bytes(),
        );
        pairs.insert(
            s.encode_hash_data_key(&meta::db_key_of(1), &meta::table_key_of(52)),
            mdl_info_tbl.marshal_json().unwrap().into_bytes(),
        );
        let t1_tbl = TableInfo {
            id: 10,
            name: CIStr::new("t1"),
            columns: Some(vec![col(1, "id", TypeLonglong, true)]),
            pk_is_handle: true,
            state: StatePublic,
            version: 1,
            max_column_id: 1,
            ..Default::default()
        };
        pairs.insert(
            s.encode_hash_data_key(&meta::db_key_of(2), &meta::table_key_of(10)),
            t1_tbl.marshal_json().unwrap().into_bytes(),
        );
        pairs.insert(s.encode_string_data_key(b"SchemaVersionKey"), b"1".to_vec());
        pairs.insert(s.encode_string_data_key(b"metadataLock"), b"1".to_vec());
        let diff = SchemaDiff {
            version: 1,
            type_: ActionCreateTable,
            schema_id: 2,
            table_id: 10,
            ..Default::default()
        };
        pairs.insert(
            s.encode_string_data_key(b"Diff:1"),
            diff.marshal_json().unwrap().into_bytes(),
        );

        let store = Arc::new(SwappableStorage::new(Arc::new(MemSnap(pairs.clone()))));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&store)));
        let etcd = RecordedEtcd::new();
        let sm = Arc::new(BlockerSm(parking_lot::Mutex::new(true)));
        let info = ServerInfo::new("127.0.0.1".to_owned(), 4010, 10090);
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            info.clone(),
            DagContext::select_utc(),
        );
        cfg.ported_domain = true;
        cfg.use_domain_sync_loop = true;
        cfg.tick = Duration::from_millis(25);
        cfg.mdl_recheck = Duration::from_millis(10);
        cfg.limits.schema_lease = Duration::from_secs(15);
        cfg.limits.max_staleness = Duration::from_secs(15);
        cfg.session_mgr = Some(Arc::clone(&sm) as Arc<dyn SessionManager>);

        let sync = test_support::TestSchemaSync::start(
            kv,
            Arc::clone(&store) as Arc<dyn Storage>,
            None,
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            cfg,
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("domain sync starts");
        assert!(sync.wait_admissible(Duration::from_secs(5)).await);

        let dom = sync.ported_domain().expect("ported domain present");
        dom.set_mdl_check_duration(Duration::from_millis(15));
        dom.min_job_id_refresher()
            .set_refresh_interval(Duration::from_millis(20));

        // Open a PoC explicit read-only transaction at v1 holding table 20 before DDL lands;
        // job 10 (table 10) is held by BlockerSm.
        let poc_txn_guard = sync.registry().register_txn_mdl();
        poc_txn_guard.lock_table(20, 1);

        // Advance schema to v2 and insert pending MDL rows for jobs 10 & 11 at version 2.
        pairs.insert(s.encode_string_data_key(b"SchemaVersionKey"), b"2".to_vec());
        let diff2 = SchemaDiff {
            version: 2,
            type_: ActionCreateTable,
            schema_id: 2,
            table_id: 10,
            ..Default::default()
        };
        pairs.insert(
            s.encode_string_data_key(b"Diff:2"),
            diff2.marshal_json().unwrap().into_bytes(),
        );
        pairs.insert(
            tc::encode_row_key_with_handle(51, &Handle::Int(IntHandle(10))).0,
            Vec::new(),
        );
        for (jid, tbl_ids) in [(10i64, "10"), (11i64, "20")] {
            let mut d_ver = Datum::default();
            d_ver.set_int64(2);
            let mut d_tbls = Datum::default();
            d_tbls.set_string(tbl_ids.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
            let mut enc = Encoder::default();
            enc.enable = true;
            let val =
                tc::encode_row(None, &[d_ver, d_tbls], &[2, 3], None, Some(&mut enc)).unwrap();
            pairs.insert(
                tc::encode_row_key_with_handle(52, &Handle::Int(IntHandle(jid))).0,
                val,
            );
        }
        *store.snap.write() = Arc::new(MemSnap(pairs));
        dom.reload().await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if sync.registry().loaded_version() == Some(2) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(sync.registry().loaded_version(), Some(2));
        dom.refresh_mdl_check_table_info().await;
        dom.notify_mdl_check();
        tokio::time::sleep(Duration::from_millis(120)).await;

        let job10_key = keys::job_schema_version(10, &info.ddl_id);
        let job11_key = keys::job_schema_version(11, &info.ddl_id);
        {
            let st = etcd.state.lock();
            assert!(
                !st.kvs.contains_key(&job10_key),
                "SessionManager blocker must withhold job 10"
            );
            assert!(
                !st.kvs.contains_key(&job11_key),
                "PoC TxnMdlGuard must withhold job 11"
            );
            assert_eq!(
                sync.registry().stats().mdl_reports,
                0,
                "SchemaSync::report must be suppressed in domain mode"
            );
        }

        // Release SessionManager blocker -> ONLY job 10 is written ONCE by Domain::mdl_check_loop.
        *sm.0.lock() = false;
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if etcd.state.lock().kvs.contains_key(&job10_key) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        {
            let st = etcd.state.lock();
            assert_eq!(
                st.put_mono_keys.iter().filter(|k| *k == &job10_key).count(),
                1,
                "Domain::mdl_check_loop must write job 10 exactly once"
            );
            assert!(
                !st.kvs.contains_key(&job11_key),
                "job 11 must remain withheld while PoC TxnMdlGuard stays open"
            );
        }

        // Drop PoC TxnMdlGuard -> job 11 is written ONCE by Domain::mdl_check_loop.
        drop(poc_txn_guard);
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if etcd.state.lock().kvs.contains_key(&job11_key) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        {
            let st = etcd.state.lock();
            assert_eq!(
                st.put_mono_keys.iter().filter(|k| *k == &job11_key).count(),
                1,
                "Domain::mdl_check_loop must write job 11 exactly once"
            );
            assert_eq!(
                sync.registry().stats().mdl_reports,
                0,
                "legacy SchemaSync::report must remain completely suppressed in domain mode"
            );
        }

        sync.shutdown().await;
    }

    #[test]
    fn poc_sync_mdl_validator_rejects_bad_schema_and_leaves_transient_errors_alone() {
        use tidb_base::mysql;
        use tidb_meta::model::{CIStr as MetaCIStr, ColumnInfo, FieldType, SchemaState, TableInfo};

        let col = |id: i64, name: &str, tp: u8| ColumnInfo {
            id,
            name: MetaCIStr {
                o: name.to_owned(),
                l: name.to_ascii_lowercase(),
            },
            field_type: FieldType {
                tp,
                ..Default::default()
            },
            state: SchemaState::Public,
            ..Default::default()
        };
        let valid_mdl = TableInfo {
            id: 11,
            name: MetaCIStr {
                o: "tidb_mdl_info".to_owned(),
                l: "tidb_mdl_info".to_owned(),
            },
            columns: vec![
                col(1, "job_id", mysql::TypeLonglong),
                col(2, "version", mysql::TypeLonglong),
                col(3, "table_ids", mysql::TypeVarchar),
            ],
            state: SchemaState::Public,
            version: 5,
            ..Default::default()
        };
        assert!(validate_poc_mdl_table_schema(&valid_mdl).is_ok());

        let mut bad_v6 = valid_mdl.clone();
        bad_v6.version = 6;
        let err_v6 = validate_poc_mdl_table_schema(&bad_v6).unwrap_err();
        assert!(
            tidb_domain::classify_systable_error_msg("mysql", "tidb_mdl_info", &err_v6.to_string())
                .is_some()
        );

        let mut bad_type = valid_mdl;
        bad_type.columns[0].field_type.tp = mysql::TypeVarchar;
        let err_tp = validate_poc_mdl_table_schema(&bad_type).unwrap_err();
        assert!(
            tidb_domain::classify_systable_error_msg("mysql", "tidb_mdl_info", &err_tp.to_string())
                .is_some()
        );
        assert!(
            tidb_domain::classify_systable_error_msg("mysql", "tidb_mdl_info", "TiKV RPC timeout")
                .is_none()
        );
    }

    #[tokio::test]
    async fn poc_mode_mdl_refusal_rollback_auto_recovery_and_backoff() {
        let metric_lock = crate::UPGRADE_METRIC_TEST_LOCK.write().await;
        use std::sync::atomic::Ordering;

        use test_support::{
            RecordedEtcd, StorageSyncKv, SwappableStorage, build_snap, valid_mdl_table,
        };
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let valid_mdl_json = valid_mdl_table().marshal_json().unwrap();
        let bad_mdl_json = format!(
            "{},\"future_mdl_feat\":true}}",
            valid_mdl_json.trim_end().strip_suffix('}').unwrap()
        );

        let storage = Arc::new(SwappableStorage::new(build_snap(1, Some(&valid_mdl_json))));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let etcd = RecordedEtcd::new();

        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4010, 10090),
            DagContext::select_utc(),
        );
        cfg.ported_domain = false;
        cfg.use_domain_sync_loop = false;
        cfg.tick = Duration::from_millis(20);
        cfg.mdl_recheck = Duration::from_millis(10);
        cfg.limits.schema_lease = Duration::from_millis(80);
        cfg.limits.max_staleness = Duration::from_secs(15);

        let sync = test_support::TestSchemaSync::start_with_held_upgrade_lock(
            &metric_lock,
            kv,
            Arc::clone(&storage) as Arc<dyn Storage>,
            None,
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            cfg,
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("start SchemaSync");
        assert!(sync.wait_admissible(Duration::from_secs(5)).await);

        // 1. Trigger L4 Privilege-only refusal: PoC mode MUST revoke once and do ZERO schema/KV
        // reloads while only Privilege/SysVar is refused (`armed_active_probe() == false`).
        etcd.state.lock().revoked_leases.clear();
        let snaps_before_priv = storage.snapshot_calls.load(Ordering::Acquire);
        sync.upgrade_guard().trigger_systable_refusal(
            tidb_domain::SystableSource::Privilege,
            "mysql",
            "user",
            3,
            6,
            "",
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while etcd.state.lock().revoked_leases.len() != 1 || sync.inner.registry.is_registered()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Privilege refusal must deregister");
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert_eq!(etcd.state.lock().revoked_leases.len(), 1);
        assert_eq!(
            storage.snapshot_calls.load(Ordering::Acquire),
            snaps_before_priv,
            "Privilege-only refusal must not trigger PoC schema reloads"
        );
        sync.upgrade_guard()
            .clear_systable_refusal(tidb_domain::SystableSource::Privilege);
        assert!(sync.wait_admissible(Duration::from_secs(2)).await);

        // 2. Real KV-backed L4 MDL refusal (bad `mysql.tidb_mdl_info` JSON detected by
        // `read_mdl_jobs()` -> `SyncKvBackend::load_mysql_table_infos()`): must trigger
        // `SystableSource::Mdl`, revoke once, probe `probe_mdl_schema_only()` with backoff, and
        // automatically recover via the real KV probe when `mysql.tidb_mdl_info` rolls back.
        etcd.state.lock().revoked_leases.clear();
        *storage.snap.write() = build_snap(1, Some(&bad_mdl_json));
        tokio::time::timeout(Duration::from_secs(2), async {
            while !sync.upgrade_guard().has_mdl_refusal()
                || etcd.state.lock().revoked_leases.len() != 1
                || sync.inner.registry.is_registered()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("KV bad tidb_mdl_info must automatically trigger Mdl refusal and deregister");

        let snaps_at_mdl = storage.snapshot_calls.load(Ordering::Acquire);
        tokio::time::sleep(Duration::from_millis(260)).await;
        let snaps_during_mdl = storage.snapshot_calls.load(Ordering::Acquire) - snaps_at_mdl;
        assert_eq!(
            etcd.state.lock().revoked_leases.len(),
            1,
            "active Mdl refusal must not repeat etcd revocations"
        );
        assert!(
            (1..=4).contains(&snaps_during_mdl),
            "Mdl refusal probe must use exponential backoff instead of busy-spin, got {snaps_during_mdl}"
        );
        assert!(sync.upgrade_guard().has_mdl_refusal());

        // Restore clean `mysql.tidb_mdl_info` -> background backoff probe auto-recovers!
        *storage.snap.write() = build_snap(1, Some(&valid_mdl_json));
        tokio::time::timeout(Duration::from_secs(3), async {
            while sync.upgrade_guard().is_refused() || !sync.inner.registry.is_registered() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Mdl refusal must auto-recover on rollback via real KV probe");
        assert!(!sync.upgrade_guard().has_mdl_refusal());
        assert!(sync.upgrade_guard().check_admission().is_ok());
        assert_eq!(
            crate::read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            0
        );

        sync.shutdown().await;
    }

    #[tokio::test]
    async fn poc_sync_loop_recovers_immediately_when_sysvar_clears_during_blocked_revoke() {
        use std::sync::atomic::Ordering;

        use test_support::{RecordedEtcd, StorageSyncKv, SwappableStorage, build_snap};
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let storage = Arc::new(SwappableStorage::new(build_snap(1, None)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let etcd = RecordedEtcd::new();

        // Realistic 30s schema_lease (`probe_max` = 60s, `tick` = 15s): without `enable()`
        // + pre-check `continue`, clearing SysVar while blocked in `revoke_lease` would park
        // the loop for 60s instead of recovering immediately.
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4011, 10091),
            DagContext::select_utc(),
        );
        cfg.ported_domain = true;
        cfg.use_domain_sync_loop = false;
        cfg.tick = Duration::from_secs(15);
        cfg.mdl_recheck = Duration::from_millis(20);
        cfg.limits.schema_lease = Duration::from_secs(30);
        cfg.limits.max_staleness = Duration::from_secs(30);

        let sync = test_support::TestSchemaSync::start(
            kv,
            Arc::clone(&storage) as Arc<dyn Storage>,
            None,
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            cfg,
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("start SchemaSync");
        assert!(sync.wait_admissible(Duration::from_secs(5)).await);
        let ported = sync.ported_domain().expect("ported domain present");
        assert!(ported.schema_validator().is_started());
        let sessions_before = etcd.state.lock().sessions_created;

        // Block inside `etcd_backend.revoke_lease`, then trigger SysVar refusal.
        let entered = etcd.revoke_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        etcd.pause_next_revoke.store(true, Ordering::Release);

        sync.upgrade_guard().trigger_systable_refusal(
            tidb_domain::SystableSource::SysVar,
            "mysql",
            "global_variables",
            2,
            6,
            "",
        );
        tokio::time::timeout(Duration::from_secs(2), entered)
            .await
            .expect("sync_loop must enter revoke_lease");

        // Advance KV schema to v2 and clear SysVar while revoke is still blocked.
        *storage.snap.write() = build_snap(2, None);
        sync.upgrade_guard()
            .clear_systable_refusal(tidb_domain::SystableSource::SysVar);
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Release revoke -> loop must wake immediately (well under 15s tick / 60s probe_max),
        // re-register in etcd, restart schema_validator, and reload schema v2.
        etcd.release_revoke.notify_waiters();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !sync.inner.registry.is_registered()
                || !ported.schema_validator().is_started()
                || sync.inner.registry.loaded_version() != Some(2)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("PoC sync_loop must recover, restart validator, and reload well under probe_max");

        assert!(etcd.state.lock().sessions_created > sessions_before);
        assert_eq!(
            ported.info_schema().map(|is| is.schema_meta_version()),
            Some(2)
        );
        sync.shutdown().await;
    }

    #[tokio::test]
    async fn poc_register_vs_revoke_race_never_leaves_refused_node_registered() {
        use std::sync::atomic::Ordering;

        use test_support::{RecordedEtcd, StorageSyncKv, SwappableStorage, build_snap};
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let storage = Arc::new(SwappableStorage::new(build_snap(1, None)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let etcd = RecordedEtcd::new();

        // Pause inside `new_session` during the first `register()` call.
        let session_entered = etcd.session_entered.notified();
        tokio::pin!(session_entered);
        session_entered.as_mut().enable();
        etcd.pause_next_session.store(true, Ordering::Release);

        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4012, 10092),
            DagContext::select_utc(),
        );
        cfg.ported_domain = false;
        cfg.use_domain_sync_loop = false;
        cfg.skip_register_to_dashboard = true;
        cfg.tick = Duration::from_secs(15);
        cfg.limits.schema_lease = Duration::from_secs(30);
        cfg.limits.max_staleness = Duration::from_secs(30);

        let sync = test_support::TestSchemaSync::start(
            kv,
            storage as Arc<dyn Storage>,
            None,
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            cfg,
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("start SchemaSync");

        tokio::time::timeout(Duration::from_secs(2), session_entered)
            .await
            .expect("sync_loop must enter new_session inside register");

        // While `register_locked()` holds `session_lifecycle_lock` and is paused inside
        // `new_session`, trigger a refusal and concurrently call `revoke_and_deregister_for_refusal`.
        sync.upgrade_guard().trigger_systable_refusal(
            tidb_domain::SystableSource::SysVar,
            "mysql",
            "global_variables",
            2,
            6,
            "",
        );
        let sync_clone = sync.clone();
        let revoke_task = tokio::spawn(async move {
            let mut refusal_gen = 0u64;
            sync_clone
                .inner
                .revoke_and_deregister_for_refusal(&mut refusal_gen)
                .await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !revoke_task.is_finished(),
            "concurrent revoke must serialize behind session_lifecycle_lock instead of racing"
        );

        // Release `new_session`: `register_locked()` finishes put, sees `is_refused()`, and
        // immediately revokes + deregisters before releasing `session_lifecycle_lock`.
        etcd.release_session.notify_waiters();
        tokio::time::timeout(Duration::from_secs(2), revoke_task)
            .await
            .expect("concurrent revoke task must finish")
            .expect("revoke task must not panic");

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !sync.inner.registry.is_registered(),
            "refused node must never stay registered after register vs revoke race"
        );
        assert!(sync.inner.registration.lock().await.is_none());
        {
            let st = etcd.state.lock();
            assert!(
                !st.revoked_leases.is_empty(),
                "lease created mid-refusal must be revoked"
            );
            assert!(
                st.kvs.is_empty(),
                "etcd registration keys must be cleaned up, got {:?}",
                st.kvs
            );
        }

        sync.shutdown().await;
    }

    #[tokio::test]
    async fn poc_schema_sync_applies_tiered_policy_retries_transient_and_skips_l4() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use test_support::{RecordedEtcd, valid_mdl_table};
        use tidb_base::incompatible_metadata::incompatible_systable_err;
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::{
            BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator,
            KvFuture, OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption,
            ValueEntry,
        };
        use tidb_kv::version::{Version, new_version};

        struct DummyStorage;
        impl Storage for DummyStorage {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                unimplemented!()
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                struct EmptySnap;
                impl Getter for EmptySnap {
                    fn get<'a>(
                        &'a self,
                        _: &'a tidb_kv::Context,
                        _: &'a tidb_kv::key::Key,
                        _: &'a [GetOption],
                    ) -> KvFuture<'a, ValueEntry> {
                        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
                    }
                }
                impl BatchGetter for EmptySnap {
                    fn batch_get<'a>(
                        &'a self,
                        _: &'a tidb_kv::Context,
                        _: &'a [tidb_kv::key::Key],
                        _: &'a [BatchGetOption],
                    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
                        Box::pin(async { Ok(HashMap::new()) })
                    }
                }
                impl Retriever for EmptySnap {
                    fn iter<'a: 'f, 'f>(
                        &'a self,
                        _: &'f tidb_kv::key::Key,
                        _: &'f tidb_kv::key::Key,
                    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                        unimplemented!()
                    }
                    fn iter_reverse<'a: 'f, 'f>(
                        &'a self,
                        _: &'f tidb_kv::key::Key,
                        _: &'f tidb_kv::key::Key,
                    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                        unimplemented!()
                    }
                }
                impl Snapshot for EmptySnap {
                    fn set_option(&self, _: isize, _: OptionValue) {}
                }
                Arc::new(EmptySnap)
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!()
            }
            fn close(&self) -> std::result::Result<(), tidb_base::Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                String::new()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(new_version(100)) })
            }
            fn name(&self) -> String {
                String::new()
            }
            fn describe(&self) -> String {
                String::new()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
        }

        struct FlakySyncKv {
            schema_calls: AtomicUsize,
            mdl_meta_calls: AtomicUsize,
            mdl_row_calls: AtomicUsize,
            fail_schema_times: AtomicUsize,
            fail_mdl_transient_times: AtomicUsize,
            fail_mdl_l4: AtomicBool,
            recorded_policies: parking_lot::Mutex<Vec<(Duration, Duration)>>,
        }

        impl SyncKvBackend for FlakySyncKv {
            fn current_ts(&self) -> BoxFuture<'_, Result<u64>> {
                Box::pin(async { Ok(42) })
            }
            fn load_mysql_table_infos<'a>(
                &'a self,
                _ts: u64,
                _wanted: &'a [&'a str],
                policy: &'a tidb_domain::MetaReadPolicy,
            ) -> BoxFuture<'a, Result<HashMap<String, tidb_model::TableInfo>>> {
                self.recorded_policies
                    .lock()
                    .push((policy.probe_timeout, policy.full_load_timeout));
                self.mdl_meta_calls.fetch_add(1, Ordering::SeqCst);
                if self.fail_mdl_l4.load(Ordering::Acquire) {
                    return Box::pin(async {
                        Err(Error::Base(incompatible_systable_err(
                            "mysql",
                            "tidb_mdl_info",
                            Some(6),
                            "",
                        )))
                    });
                }
                if self
                    .fail_mdl_transient_times
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
                {
                    return Box::pin(async {
                        Err(Error::Kv(poc_kv::Error::Unavailable(Box::new(
                            tikv_client::Error::StringError(
                                "KV read timed out after 1000ms".into(),
                            ),
                        ))))
                    });
                }
                let mdl_tbl = valid_mdl_table();
                let mut out = HashMap::new();
                out.insert("tidb_mdl_info".to_owned(), mdl_tbl);
                Box::pin(async move { Ok(out) })
            }
            fn load_poc_schema<'a>(
                &'a self,
                _ts: u64,
                _loaded_version: Option<i64>,
                _force_full: bool,
                policy: &'a tidb_domain::MetaReadPolicy,
            ) -> BoxFuture<'a, Result<(i64, Option<InfoSchema>)>> {
                self.recorded_policies
                    .lock()
                    .push((policy.probe_timeout, policy.full_load_timeout));
                self.schema_calls.fetch_add(1, Ordering::SeqCst);
                if self
                    .fail_schema_times
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
                {
                    return Box::pin(async {
                        Err(Error::Kv(poc_kv::Error::Unavailable(Box::new(
                            tikv_client::Error::StringError(
                                "KV read timed out after 1000ms".into(),
                            ),
                        ))))
                    });
                }
                Box::pin(async { Ok((1, Some(InfoSchema::new(1, vec![])))) })
            }
            fn read_mdl_rows<'a>(
                &'a self,
                _ts: u64,
                _schema: &'a InfoSchema,
                _dag: &'a DagContext,
                policy: &'a tidb_domain::MetaReadPolicy,
            ) -> BoxFuture<'a, Result<Vec<Vec<Value>>>> {
                self.recorded_policies
                    .lock()
                    .push((policy.probe_timeout, policy.full_load_timeout));
                self.mdl_row_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(Vec::new()) })
            }
        }

        let flaky = Arc::new(FlakySyncKv {
            schema_calls: AtomicUsize::new(0),
            mdl_meta_calls: AtomicUsize::new(0),
            mdl_row_calls: AtomicUsize::new(0),
            fail_schema_times: AtomicUsize::new(2),
            fail_mdl_transient_times: AtomicUsize::new(0),
            fail_mdl_l4: AtomicBool::new(false),
            recorded_policies: parking_lot::Mutex::new(Vec::new()),
        });
        let etcd = RecordedEtcd::new();
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4015, 10095),
            DagContext::select_utc(),
        );
        cfg.ported_domain = false;
        cfg.use_domain_sync_loop = false;
        cfg.skip_register_to_dashboard = true;
        cfg.tick = Duration::from_secs(60);
        cfg.limits.schema_lease = Duration::from_secs(15);
        cfg.meta_read_policy = tidb_domain::MetaReadPolicy {
            probe_timeout: Duration::from_secs(1),
            full_load_timeout: Duration::from_secs(5),
            retry_backoffs: vec![
                Duration::from_millis(2),
                Duration::from_millis(5),
                Duration::from_millis(10),
            ],
            jitter_percent: 0,
            max_retry_budget: None,
        };

        let sync = test_support::TestSchemaSync::start(
            Arc::clone(&flaky) as Arc<dyn SyncKvBackend>,
            Arc::new(DummyStorage) as Arc<dyn tidb_kv::kv::Storage>,
            None,
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            cfg,
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("start SchemaSync");
        assert!(sync.wait_admissible(Duration::from_secs(3)).await);
        assert!(flaky.schema_calls.load(Ordering::SeqCst) >= 3);
        assert!(
            flaky
                .recorded_policies
                .lock()
                .iter()
                .all(|&(probe, full)| probe == Duration::from_secs(1)
                    && full == Duration::from_secs(5))
        );

        // Transient timeout inside `read_mdl_jobs_inner` retries and succeeds.
        flaky.mdl_meta_calls.store(0, Ordering::SeqCst);
        flaky.mdl_row_calls.store(0, Ordering::SeqCst);
        flaky.fail_mdl_transient_times.store(2, Ordering::SeqCst);
        let jobs = sync.inner.read_mdl_jobs_inner().await.unwrap();
        assert!(jobs.is_empty());
        assert_eq!(flaky.mdl_meta_calls.load(Ordering::SeqCst), 3);
        assert_eq!(flaky.mdl_row_calls.load(Ordering::SeqCst), 1);

        // L4 incompatibility inside `probe_mdl_schema_only` and `read_mdl_jobs_inner` skips retry (1 call each).
        flaky.fail_mdl_l4.store(true, Ordering::SeqCst);
        flaky.mdl_meta_calls.store(0, Ordering::SeqCst);
        assert!(sync.inner.probe_mdl_schema_only().await.is_err());
        assert_eq!(flaky.mdl_meta_calls.load(Ordering::SeqCst), 1);
        flaky.mdl_meta_calls.store(0, Ordering::SeqCst);
        assert!(sync.inner.read_mdl_jobs_inner().await.is_err());
        assert_eq!(flaky.mdl_meta_calls.load(Ordering::SeqCst), 1);

        sync.shutdown().await;
    }

    #[test]
    fn sync_config_effective_tick_derives_from_schema_lease() {
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4016, 10096),
            DagContext::select_utc(),
        );
        assert_eq!(cfg.limits.schema_lease, Duration::from_secs(45));
        assert_eq!(cfg.effective_tick(), Duration::from_secs(15));
        cfg.limits.schema_lease = Duration::from_secs(10);
        assert_eq!(cfg.effective_tick(), Duration::from_secs(5));
        cfg.limits.schema_lease = Duration::from_secs(2);
        assert_eq!(cfg.effective_tick(), Duration::from_secs(1));
        cfg.tick = Duration::from_millis(250);
        assert_eq!(cfg.effective_tick(), Duration::from_millis(250));
    }

    #[tokio::test]
    async fn watchdog_distinguishes_self_deregistration_from_pd_loss() {
        use test_support::{
            RecordedEtcd, StorageSyncKv, SwappableStorage, build_snap, valid_mdl_table,
        };
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let valid_mdl_json = valid_mdl_table().marshal_json().unwrap();
        let storage = Arc::new(SwappableStorage::new(build_snap(1, Some(&valid_mdl_json))));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let etcd = RecordedEtcd::new();

        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4017, 10097),
            DagContext::select_utc(),
        );
        cfg.ported_domain = false;
        cfg.use_domain_sync_loop = false;
        cfg.skip_register_to_dashboard = true;
        cfg.limits.schema_lease = Duration::from_millis(250);
        cfg.limits.max_staleness = Duration::from_millis(300);

        let sync = test_support::TestSchemaSync::start(
            kv,
            Arc::clone(&storage) as Arc<dyn Storage>,
            None,
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            cfg,
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("start SchemaSync");
        assert!(sync.wait_admissible(Duration::from_secs(3)).await);
        assert!(sync.registry().can_serve_cached_read());
        assert_eq!(
            sync.registry().new_stack_schema_version(Instant::now()),
            Ok(1)
        );

        // 1. Self-deregistration while PD/etcd is healthy (sync loop stalled):
        // watchdog revokes lease and stops cached reads so queries fall back to ADR 0003.
        sync.set_stalled(true);
        tokio::time::timeout(Duration::from_secs(3), async {
            while sync.registry().is_registered() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("watchdog must deregister stalled node");
        assert!(
            !sync.registry().can_serve_cached_read(),
            "self-deregistration with healthy etcd must disable cached reads"
        );
        assert!(sync.registry().cached_schema_for_read().is_none());
        assert!(sync.registry().admit_cached().is_none());
        assert_eq!(
            sync.registry().new_stack_schema_version(Instant::now()),
            Err("deregistered")
        );

        // Recover to synced state.
        sync.set_stalled(false);
        assert!(sync.wait_admissible(Duration::from_secs(3)).await);
        assert!(sync.registry().can_serve_cached_read());

        // 2. PD/etcd outage (etcd unreachable + sync loop cannot progress):
        // watchdog deregisters with `pd_loss = true` and preserves cached reads (Go read path).
        etcd.fail_all_ops.store(true, Ordering::Release);
        sync.set_stalled(true);
        tokio::time::timeout(Duration::from_secs(3), async {
            while sync.registry().is_registered() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("watchdog must deregister on PD/etcd loss");
        assert!(
            sync.registry().can_serve_cached_read(),
            "PD/etcd outage must preserve cached reads until SafePointCache expires"
        );
        assert_eq!(
            sync.registry()
                .cached_schema_for_read()
                .map(|s| s.version()),
            Some(1)
        );
        assert_eq!(
            sync.registry().new_stack_schema_version(Instant::now()),
            Ok(1)
        );

        // 3. PD/etcd recovers and node observes a newer cluster schema version before re-registering:
        // cached reads immediately stop until re-registration completes.
        sync.registry().note_global(2, Instant::now());
        assert!(!sync.registry().can_serve_cached_read());
        assert!(sync.registry().cached_schema_for_read().is_none());

        etcd.fail_all_ops.store(false, Ordering::Release);
        sync.set_stalled(false);
        sync.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ported_sync_serializes_with_load_schema_metric_assertions() {
        use test_support::{
            RecordedEtcd, StorageSyncKv, SwappableStorage, TestSchemaSync, build_snap,
        };
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let _mdl_guard = crate::TEST_ENABLE_MDL_LOCK.lock().await;

        // 1. A ported_domain sync acquires a shared read guard on LOAD_SCHEMA_METRIC_LOCK,
        //    blocking exclusive metric-assertion tests (try_write() fails) while allowing
        //    other ported-domain tests to share the read lock concurrently.
        let etcd = RecordedEtcd::new();
        let storage = Arc::new(SwappableStorage::new(build_snap(1, None)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4019, 10099),
            DagContext::select_utc(),
        );
        cfg.ported_domain = true;
        cfg.use_domain_sync_loop = false;
        cfg.limits.schema_lease = Duration::from_secs(15);
        cfg.limits.max_staleness = Duration::from_secs(15);

        let sync = TestSchemaSync::start(
            kv,
            storage as Arc<dyn Storage>,
            None,
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            cfg,
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("sync starts");
        assert!(sync.wait_admissible(Duration::from_secs(5)).await);
        // Simulate a parallel exclusive metric test queued for the write lock (under tokio's
        // fair/write-preferring RwLock, a queued writer causes global `try_read()` to return Err
        // even while shared read guards are held; asserting via `holds_load_schema_read_guard()`
        // on the statically-typed `RwLockReadGuard` field is deterministic regardless of queue state).
        let queued_writer = tokio::spawn(async {
            let _w = LOAD_SCHEMA_METRIC_LOCK.write().await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            sync.holds_load_schema_read_guard(),
            "ported_domain TestSchemaSync must hold a shared RwLockReadGuard on LOAD_SCHEMA_METRIC_LOCK"
        );
        assert!(
            !queued_writer.is_finished(),
            "queued writer must stay blocked while a ported_domain sync is active"
        );
        assert!(
            LOAD_SCHEMA_METRIC_LOCK.try_write().is_err(),
            "exclusive load_schema metric assertions must be blocked while a ported_domain sync is active"
        );

        // 2. Once shutdown completes, the read guard is released so an exclusive writer can
        //    proceed, and no lingering background task moves `SCHEMA_VALIDATOR_RESET`.
        sync.shutdown().await;
        assert!(
            !sync.holds_load_schema_read_guard(),
            "shutdown must drop the LOAD_SCHEMA_METRIC_LOCK read guard"
        );
        tokio::time::timeout(Duration::from_secs(5), queued_writer)
            .await
            .expect("shutdown must unblock queued LOAD_SCHEMA_METRIC_LOCK writer")
            .expect("queued writer task must not panic");
        // Acquire UPGRADE_METRIC_TEST_LOCK before LOAD_SCHEMA_METRIC_LOCK to respect strict
        // global lock ordering before starting the PoC-only sync below.
        let upgrade_read = crate::UPGRADE_METRIC_TEST_LOCK.read().await;
        let write_guard =
            tokio::time::timeout(Duration::from_secs(5), LOAD_SCHEMA_METRIC_LOCK.write())
                .await
                .expect("shutdown must release LOAD_SCHEMA_METRIC_LOCK");
        let reset_after = tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESET);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESET),
            reset_after
        );

        // 3. While the exclusive write guard is still held, starting a PoC-only sync
        //    (`ported_domain = false && use_domain_sync_loop = false`) must not block on
        //    `LOAD_SCHEMA_METRIC_LOCK` and must not move `SCHEMA_VALIDATOR_RESET`.
        let poc_etcd = RecordedEtcd::new();
        let poc_storage = Arc::new(SwappableStorage::new(build_snap(1, None)));
        let poc_kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&poc_storage)));
        let mut poc_cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4020, 10100),
            DagContext::select_utc(),
        );
        poc_cfg.ported_domain = false;
        poc_cfg.use_domain_sync_loop = false;
        poc_cfg.skip_register_to_dashboard = true;
        let poc_sync = tokio::time::timeout(
            Duration::from_secs(5),
            TestSchemaSync::start_with_held_upgrade_lock(
                &upgrade_read,
                poc_kv,
                poc_storage as Arc<dyn Storage>,
                None,
                Arc::clone(&poc_etcd) as Arc<dyn EtcdBackend>,
                poc_cfg,
                tokio::runtime::Handle::current(),
                None,
            ),
        )
        .await
        .expect("PoC-only sync must not block on LOAD_SCHEMA_METRIC_LOCK")
        .expect("poc sync starts");
        assert!(
            !poc_sync.holds_load_schema_read_guard(),
            "PoC-only TestSchemaSync must not hold LOAD_SCHEMA_METRIC_LOCK"
        );
        poc_sync.shutdown().await;
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESET),
            reset_after
        );
        drop(write_guard);
        drop(upgrade_read);
    }

    /// Regression test for `#1334`: every `TestSchemaSync` (including PoC-only syncs) runs a
    /// background loop that calls `UpgradeGuard::clear_systable_refusal(SystableSource::Mdl)`,
    /// which writes `tidbrs_unknown_metadata{kind="systable"}`. Holding a shared read guard on
    /// `UPGRADE_METRIC_TEST_LOCK` until `shutdown().await` blocks exclusive gauge-assertion tests
    /// in `sysvar_loader` / `privilege_loader` / `sync` from racing with background resets.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_schema_sync_holds_upgrade_metric_lock_until_shutdown() {
        use test_support::{
            RecordedEtcd, StorageSyncKv, SwappableStorage, TestSchemaSync, build_snap,
        };
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let etcd = RecordedEtcd::new();
        let storage = Arc::new(SwappableStorage::new(build_snap(1, None)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4021, 10101),
            DagContext::select_utc(),
        );
        cfg.ported_domain = false;
        cfg.use_domain_sync_loop = false;
        cfg.skip_register_to_dashboard = true;
        cfg.tick = Duration::from_millis(10);
        cfg.mdl_recheck = Duration::from_millis(10);

        let sync = TestSchemaSync::start(
            kv,
            storage as Arc<dyn Storage>,
            None,
            Arc::clone(&etcd) as Arc<dyn EtcdBackend>,
            cfg,
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("sync starts");
        assert!(sync.wait_admissible(Duration::from_secs(5)).await);

        // 1. While the sync loop is active, `TestSchemaSync` holds a shared RwLockReadGuard on
        //    `UPGRADE_METRIC_TEST_LOCK`, blocking exclusive writers (`sysvar_loader` /
        //    `privilege_loader` L4 gauge assertions). Avoid calling global `try_read()`, which
        //    returns Err whenever a parallel writer is queued under tokio's fair RwLock.
        let queued_writer = tokio::spawn(async {
            let _w = crate::UPGRADE_METRIC_TEST_LOCK.write().await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            sync.holds_upgrade_read_guard(),
            "TestSchemaSync must hold a shared RwLockReadGuard on UPGRADE_METRIC_TEST_LOCK"
        );
        assert!(
            !queued_writer.is_finished(),
            "queued UPGRADE_METRIC_TEST_LOCK writer must stay blocked while a SchemaSync is active"
        );
        assert!(
            crate::UPGRADE_METRIC_TEST_LOCK.try_write().is_err(),
            "exclusive unknown-metadata gauge assertions must be blocked while a SchemaSync is active"
        );

        // 2. Once `shutdown().await` finishes joining the background tasks, an exclusive writer
        //    acquires `UPGRADE_METRIC_TEST_LOCK` and no lingering task resets `UNKNOWN_META_SYSTABLE`.
        sync.shutdown().await;
        assert!(
            !sync.holds_upgrade_read_guard(),
            "shutdown must drop the UPGRADE_METRIC_TEST_LOCK read guard"
        );
        tokio::time::timeout(Duration::from_secs(5), queued_writer)
            .await
            .expect("shutdown must unblock queued UPGRADE_METRIC_TEST_LOCK writer")
            .expect("queued writer task must not panic");
        let write_guard = tokio::time::timeout(
            Duration::from_secs(5),
            crate::UPGRADE_METRIC_TEST_LOCK.write(),
        )
        .await
        .expect("shutdown must release UPGRADE_METRIC_TEST_LOCK");
        let guard = tidb_domain::UpgradeGuard::new();
        guard.trigger_systable_refusal(
            tidb_domain::SystableSource::SysVar,
            "mysql",
            "global_variables",
            2,
            6,
            "",
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(
            crate::read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            1
        );
        guard.clear_systable_refusal(tidb_domain::SystableSource::SysVar);
        assert_eq!(
            crate::read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            0
        );
        drop(write_guard);
    }
}
