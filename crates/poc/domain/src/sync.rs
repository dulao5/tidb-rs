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
use futures::future::BoxFuture;
use poc_kv::{KvClient, ReadOptions};
use tidb_distsql::DagContext;
use tidb_domain::infosync::ServerInfo;
use tidb_meta::InfoSchema;
use tidb_meta::MetaReader;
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

/// Timeout of one etcd request (Go: `KeyOpDefaultTimeout`).
const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(2);
/// Reason passed to `deregister` by the staleness watchdog.
const WATCHDOG_DEREGISTER_REASON: &str = "not keeping up with the cluster";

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
/// exercise the PoC schema reload path cleanly until S2 retires `poc-domain`.
pub(crate) trait SyncKvBackend: Send + Sync {
    fn current_ts(&self) -> BoxFuture<'_, Result<u64>>;
    fn load_poc_schema<'a>(
        &'a self,
        ts: u64,
        loaded_version: Option<i64>,
        force_full: bool,
        policy: &'a tidb_domain::MetaReadPolicy,
    ) -> BoxFuture<'a, Result<(i64, Option<InfoSchema>)>>;
}

impl SyncKvBackend for KvClient {
    fn current_ts(&self) -> BoxFuture<'_, Result<u64>> {
        let kv = self.clone();
        Box::pin(async move { Ok(kv.current_ts().await?) })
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
}

struct Inner {
    cfg: SyncConfig,
    kv: Arc<dyn SyncKvBackend>,
    storage: Arc<dyn tidb_kv::kv::Storage>,
    etcd: Option<EtcdClient>,
    etcd_backend: Arc<dyn tidb_domain::infosync::EtcdBackend>,
    ctrl_handle: tokio::runtime::Handle,
    registry: Arc<Registry>,
    /// The ported domain (D06.5): sole owner of schema/info/topology/MDL sync loops and etcd sessions.
    ported: Arc<tidb_domain::Domain>,
    /// Serializes refusal revocation vs registration/deregistration (never held across
    /// `notified_*` or loop waits).
    session_lifecycle_lock: tokio::sync::Mutex<()>,
    /// Registration epoch mirroring `Domain`'s active etcd session into PoC `Registry`.
    domain_reg_epoch: std::sync::atomic::AtomicU64,
    /// JoinHandle of `sync_loop` so `shutdown()` awaits it before `Domain::close`.
    sync_loop_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    /// Cluster-unique `/tidb/server_id/<id>` lease handle when global kill is enabled.
    server_id_lease: Option<Arc<ServerIdLease>>,
    server_id: Arc<std::sync::atomic::AtomicU64>,
    labels: parking_lot::RwLock<std::collections::BTreeMap<String, String>>,
    /// Ported `InfoSyncer` owned and driven solely by `Domain`.
    info_syncer: Arc<tidb_domain::infosync::InfoSyncer>,
    server_id_keeper_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    ddl_owner_watcher_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    /// Shared D06.5 Part 2d L1–L4 mixed-cluster upgrade guard.
    upgrade_guard: Arc<tidb_domain::UpgradeGuard>,
    wake: Notify,
    stalled: AtomicBool,
    stop: tokio::sync::watch::Sender<bool>,
}

/// Optional startup/shutdown hooks for testing `SchemaSync` without a real etcd server.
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
        cfg: SyncConfig,
        ctrl_handle: tokio::runtime::Handle,
        custom_server_id_hooks: CustomServerIdHooks,
    ) -> Result<SchemaSync> {
        cfg.limits.check().map_err(Error::Other)?;
        let skip_topology = cfg.skip_register_to_dashboard;
        let server_id_atomic = Arc::new(std::sync::atomic::AtomicU64::new(cfg.info.server_id));
        let released_flag = Arc::new(AtomicBool::new(false));
        let (stop, _) = tokio::sync::watch::channel(false);
        let registry = Registry::new(cfg.limits);
        let upgrade_guard = cfg
            .upgrade_guard
            .clone()
            .unwrap_or_else(|| Arc::new(tidb_domain::UpgradeGuard::new()));
        let ported = {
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
        };
        // `Domain`'s validator is the sole log emitter (PoC's adapter never emits Prometheus metrics).
        registry.set_validator_emit_logs(false);

        let server_id_lease = if cfg.acquire_server_id
            && let Some(etcd_cli) = etcd.as_ref()
        {
            let user_cb = cfg.on_server_id_change.clone();
            let sid_for_cb = Arc::clone(&server_id_atomic);
            let ported_for_cb = Arc::downgrade(&ported);
            let released_for_cb = Arc::clone(&released_flag);
            let combined_cb: Option<ServerIdChangeFn> = Some(Arc::new(move |id, valid| {
                if valid {
                    sid_for_cb.store(id, Ordering::SeqCst);
                } else {
                    sid_for_cb.store(0, Ordering::SeqCst);
                }
                if let Some(dom) = ported_for_cb.upgrade() {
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
            Some(Arc::new(ServerIdLease::new(
                etcd_cli.clone(),
                cfg.enable_32bits_conn_id,
                cfg.server_id_timing,
                combined_cb,
                cfg.kill_all_connections.clone(),
            )))
        } else {
            None
        };

        let mut initial_labels = cfg.info.labels.clone();
        tidb_domain::infosync::enforce_read_only_label(&mut initial_labels);
        let mut initial_info = cfg.info.clone();
        initial_info.labels = initial_labels.clone();
        let sid_for_getter = Arc::clone(&server_id_atomic);
        initial_info.server_id_getter =
            Some(Arc::new(move || sid_for_getter.load(Ordering::SeqCst)));

        let info_cache =
            Some(ported.info_cache_arc() as Arc<dyn tidb_domain::infosync::InfoSchemaMinTs>);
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
            session_lifecycle_lock: tokio::sync::Mutex::new(()),
            domain_reg_epoch: std::sync::atomic::AtomicU64::new(0),
            sync_loop_handle: tokio::sync::Mutex::new(None),
            server_id_lease: server_id_lease.clone(),
            server_id: server_id_atomic,
            labels: parking_lot::RwLock::new(initial_labels),
            info_syncer: Arc::clone(&info_syncer),
            server_id_keeper_handle: tokio::sync::Mutex::new(None),
            ddl_owner_watcher_handle: tokio::sync::Mutex::new(None),
            upgrade_guard: Arc::clone(&upgrade_guard),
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

        // `Domain` is the SOLE owner of `InfoSyncer` sessions (`/tidb/server/info`,
        // `/tidb/server/minstartts`, `/topology/tidb`), `EtcdSchemaSyncer`
        // (`/tidb/ddl/all_schema_versions`, `/tidb/ddl/global_schema_version`), `acquire_server_id`
        // / `release_server_id`, and `load_schema_in_loop` / `info_syncer_keeper` /
        // `topology_syncer_keeper`.
        let gc_max_wait_secs = gc_max_wait_time_secs(inner.cfg.sys_var_cache.as_deref());
        tidb_sessionctx::variable::tidb_vars::GCMaxWaitTime
            .store(gc_max_wait_secs, Ordering::SeqCst);
        let ported = &inner.ported;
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
                inner.ported.sync_server_id(new_id, false);
                let info_syncer = Arc::clone(&inner.info_syncer);
                inner.ctrl_handle.spawn(async move {
                    if let Err(err) = info_syncer.store_server_info().await {
                        tidb_base::log_error!("StoreServerInfo failed", "error" => &err);
                    }
                });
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
    pub fn ported_domain(&self) -> Option<&Arc<tidb_domain::Domain>> {
        Some(&self.inner.ported)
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
        self.inner.ported.server_id()
    }

    /// Returns `true` when cluster global-kill is enabled and PD lease connectivity is lost
    /// or initial `/tidb/server_id` acquisition failed.
    pub fn is_lost_connection_to_pd(&self) -> bool {
        if self.inner.ported.is_lost_connection_to_pd() {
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
        self.inner.ported.notify_mdl_check();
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
    /// revoking the lease via `Domain::close`), so DDL stops waiting for it at once.
    pub async fn shutdown(&self) {
        let inner = Arc::clone(&self.inner);
        let handle = inner.ctrl_handle.clone();
        let _ = handle
            .spawn(async move {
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
                // `Domain::close` is the sole owner of server info / minstartts / topology cleanup,
                // `release_server_id`, closing keeper loops and `EtcdSchemaSyncer`, `on_close`,
                // and the `"domain closed"` log.
                inner.ported.close().await;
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

    fn is_stalled(&self) -> bool {
        self.stalled.load(Ordering::SeqCst)
            || self.cfg.stall_file.as_ref().is_some_and(|p| p.exists())
    }

    /// PoC `Registry` mirror loop synchronized with `Domain::load_schema_in_loop` and
    /// `Domain::mdl_check_loop`. Keeps the transitional PoC `InfoSchema` in lockstep with
    /// `Domain` until S2 retires `crates/poc/domain`.
    async fn sync_loop(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        let mut self_version_put: Option<i64> = None;
        let mut pending = false;
        let mut force_full = true;
        let mut last_full: Option<Instant> = None;
        let mut handled_refusal_gen = 0u64;
        let mut backoff = tidb_domain::RefusalBackoff::new(self.cfg.limits.schema_lease);
        loop {
            if self.stopped() {
                return;
            }
            let was_refused = self.upgrade_guard.is_refused();
            if was_refused {
                self.revoke_and_deregister_for_refusal(&mut handled_refusal_gen)
                    .await;
                backoff.on_refused(tokio::time::Instant::now(), false);
            } else {
                backoff.on_non_refused(tokio::time::Instant::now());
            }

            let recovered = self.upgrade_guard.notified_recovered();
            tokio::pin!(recovered);
            recovered.as_mut().enable();
            let refused_notified = self.upgrade_guard.notified_refusal();
            tokio::pin!(refused_notified);
            refused_notified.as_mut().enable();

            let refused = self.upgrade_guard.is_refused();
            if refused != was_refused {
                if !refused {
                    backoff.on_non_refused(tokio::time::Instant::now());
                    force_full = true;
                }
                continue;
            }
            if refused {
                if self.registry.is_registered()
                    || (self.upgrade_guard.refusal_generation() != handled_refusal_gen
                        && self.upgrade_guard.refusal_generation() != 0)
                    || backoff.needs_rearm(false)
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
                        backoff.on_fallback_fired(tokio::time::Instant::now());
                        continue;
                    }
                }
                if self.stopped() {
                    return;
                }
                continue;
            }

            if !force_full {
                let delay = if pending || !self.registry.is_registered() {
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
            let full = force_full
                || !self.registry.is_registered()
                || last_full.is_none_or(|t| t.elapsed() >= self.cfg.effective_tick());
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
                        Ok(()) => {
                            force_full = true;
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
                let info_done = *self.info_syncer.done().borrow();
                let syncer_done = self
                    .ported
                    .schema_syncer()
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
                self.ported.notify_mdl_check();
            }
            if self.upgrade_guard.is_refused() || !self.registry.is_registered() {
                continue;
            }
            let mut ok = true;
            let mut self_pending = false;
            let loaded = self.registry.loaded_version();
            if loaded > self_version_put
                && let Some(v) = loaded
                && !tidb_sessionctx::variable::tidb_vars::EnableMDL.load(Ordering::SeqCst)
            {
                match self.ported.report_self_version_if_ready(v).await {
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
            pending = self_pending;
            if full && ok {
                self.registry.cycle_completed(started);
            }
        }
    }

    async fn reload(&self) -> Result<()> {
        let requested_at = Instant::now();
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
                    let loaded = self.registry.loaded_version();
                    let old_version = loaded.unwrap_or(0);
                    let (_, maybe_schema) = self
                        .kv
                        .load_poc_schema(ts, loaded, false, &self.cfg.meta_read_policy)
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
        self.registry
            .ported_reloaded(self.ported.info_schema().is_some());
        poc_res
    }

    /// Mirrors `Domain`'s active etcd session liveness into `Registry`.
    async fn register(self: &Arc<Self>) -> Result<()> {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        if self.upgrade_guard.is_refused() {
            return Err(Error::Other(
                "node refused due to incompatible cluster metadata".to_owned(),
            ));
        }
        if self.registry.is_registered() || self.stopped() {
            return Ok(());
        }
        let info_done = *self.info_syncer.done().borrow();
        let syncer_done = self
            .ported
            .schema_syncer()
            .is_none_or(|s| *s.done().borrow());
        if info_done || syncer_done {
            return Err(Error::Other("domain etcd session not active".to_owned()));
        }
        let deadline = Instant::now() + self.cfg.lease_ttl;
        let epoch = self.registry.registered(Instant::now(), deadline);
        self.domain_reg_epoch.store(epoch, Ordering::SeqCst);
        if self.upgrade_guard.is_refused() {
            self.ported.revoke_sessions_for_refusal().await;
            self.deregister_with_wake_locked("incompatible cluster metadata", false)
                .await;
            return Err(Error::Other(
                "node refused during etcd registration".to_owned(),
            ));
        }
        Ok(())
    }

    /// Deregister the PoC `Registry` when it is not keeping up.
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

    async fn report_min_start_ts_now(&self) -> Result<Option<u64>> {
        if !self.registry.is_registered() {
            return Ok(None);
        }
        let gc_max_wait_secs = gc_max_wait_time_secs(self.cfg.sys_var_cache.as_deref());
        tidb_sessionctx::variable::tidb_vars::GCMaxWaitTime
            .store(gc_max_wait_secs, Ordering::SeqCst);
        self.info_syncer
            .report_min_start_ts(self.storage.as_ref())
            .await;
        Ok(Some(self.info_syncer.get_min_start_ts()))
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
            && self.ported.is_sessions_revoked_by_refusal()
        {
            return;
        }
        *handled_refusal_gen = cur_gen;
        self.ported.revoke_sessions_for_refusal().await;
        self.deregister_with_wake_locked("incompatible cluster metadata", false)
            .await;
    }

    async fn deregister(&self, why: &str) {
        let _lifecycle = self.session_lifecycle_lock.lock().await;
        self.deregister_with_wake_locked(why, true).await;
    }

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
        let is_watchdog = why == WATCHDOG_DEREGISTER_REASON;
        let pd_loss = is_watchdog && !self.etcd_reachable().await;
        let was = self.registry.deregister_with_pd_loss(pd_loss);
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
    }
}

/// Two-version bound gate when MDL is OFF:
/// `Domain::reload_at` must not advance `/tidb/ddl/all_schema_versions/<ddl_id>` past `ver`
/// while the sync loop is stalled, the PoC `Registry` has not yet loaded `ver`, or any
/// in-flight PoC statement is still executing on a schema version `< ver`.
fn domain_self_version_gate_ready(stalled: bool, registry: &Registry, ver: i64) -> bool {
    !stalled && registry.loaded_version().is_some_and(|lv| lv >= ver) && registry.drained_below(ver)
}

/// Dual-stack MDL filter:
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
    /// (exclusive write guard) against tests that start a `SchemaSync` whose `tidb_domain::Domain`
    /// reloads drive `SchemaValidator::{reset,stop,restart}` (shared read guard via
    /// [`test_support::TestSchemaSync`]).
    ///
    /// Lock order: `SYSVAR_TEST_LOCK` -> `TEST_ENABLE_MDL_LOCK` -> `UPGRADE_METRIC_TEST_LOCK` -> `LOAD_SCHEMA_METRIC_LOCK`.
    static LOAD_SCHEMA_METRIC_LOCK: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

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

    #[tokio::test]
    async fn domain_sync_loop_owns_self_version_key() {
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
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::time::Duration;

        use futures::future::BoxFuture;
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
        use tidb_model::{ActionCreateTable, DBInfo, SchemaDiff, StatePublic};
        use tidb_parser::model::CIStr;
        use tokio::sync::{mpsc, watch};

        use super::SyncKvBackend;
        use crate::{Error, Result};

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
        }

        impl SwappableStorage {
            pub fn new(initial: Arc<MemSnap>) -> Self {
                Self {
                    snap: parking_lot::RwLock::new(initial),
                    ts: AtomicU64::new(1000 << 18),
                }
            }
        }

        impl Storage for SwappableStorage {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                unimplemented!()
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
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
            pub revoke_entered: tokio::sync::Notify,
            pub release_revoke: tokio::sync::Notify,
        }

        impl RecordedEtcd {
            pub fn new() -> Arc<Self> {
                Arc::new(Self {
                    state: parking_lot::Mutex::new(RecordedEtcdState::default()),
                    fail_all_ops: AtomicBool::new(false),
                    pause_next_revoke: AtomicBool::new(false),
                    revoke_entered: tokio::sync::Notify::new(),
                    release_revoke: tokio::sync::Notify::new(),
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

        pub fn build_snap(version: i64) -> Arc<MemSnap> {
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
            for v in 1..=version {
                let diff = SchemaDiff {
                    version: v,
                    type_: ActionCreateTable,
                    schema_id: 2,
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

        /// Test wrapper around [`super::SchemaSync`] that automatically acquires:
        /// 1. A shared read guard on [`crate::UPGRADE_METRIC_TEST_LOCK`], because `Domain`
        ///    background loops write `tidbrs_unknown_metadata{kind="systable"}`.
        /// 2. A shared read guard on [`super::LOAD_SCHEMA_METRIC_LOCK`], because `Domain`
        ///    reloads drive `SchemaValidator::{reset,stop,restart}`.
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
                let load_schema_guard = super::LOAD_SCHEMA_METRIC_LOCK.read().await;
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
                    load_schema_metric_guard: parking_lot::Mutex::new(Some(load_schema_guard)),
                    upgrade_metric_guard: parking_lot::Mutex::new(Some(upgrade_guard)),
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
        let storage = Arc::new(SwappableStorage::new(build_snap(1)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4012, 10092),
            DagContext::select_utc(),
        );
        assert_eq!(cfg.stats_lease, tidb_domain::DEFAULT_STATS_LEASE);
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
    async fn domain_sync_engine_single_ownership() {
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

        // `Domain::init`, `Domain::start` (`load_schema_in_loop` + `info_syncer_keeper` +
        // `topology_syncer_keeper`), and `Domain::close` are wired cleanly with `Domain` as
        // the SOLE owner of minstartts, topology, etcd registration, and server_id release.
        let dom_etcd = RecordedEtcd::new();
        let dom_storage = Arc::new(SwappableStorage::new(build_snap(1)));
        let dom_kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&dom_storage)));
        let dom_info = ServerInfo::new("127.0.0.1".to_owned(), 4002, 10082);
        let mut dom_cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            dom_info.clone(),
            DagContext::select_utc(),
        );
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
        tokio::time::sleep(Duration::from_millis(110)).await;

        assert!(acquired.load(Ordering::SeqCst));
        assert_eq!(dom_sync.server_id(), 42);
        let dom_ported = dom_sync.ported_domain().expect("ported domain present");
        assert!(dom_ported.info_syncer().is_some());
        assert!(dom_ported.schema_syncer().is_some());
        assert_eq!(dom_ported.server_id(), 42);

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
            // — zero duplicate session from SchemaSync!
            assert_eq!(st.sessions_created, 3);
            assert_eq!(
                st.put_keys.iter().filter(|k| *k == &dom_min_ts_key).count(),
                0,
                "legacy SchemaSync must NOT write minstartts"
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn domain_mode_refusal_revokes_sessions_and_deregisters() {
        use test_support::{RecordedEtcd, StorageSyncKv, SwappableStorage, build_snap};
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let storage = Arc::new(SwappableStorage::new(build_snap(1)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let etcd = RecordedEtcd::new();

        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4010, 10090),
            DagContext::select_utc(),
        );
        cfg.tick = Duration::from_millis(20);
        cfg.mdl_recheck = Duration::from_millis(10);
        cfg.limits.schema_lease = Duration::from_secs(15);
        cfg.limits.max_staleness = Duration::from_secs(15);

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

        let dom = sync.ported_domain().expect("ported domain present");
        sync.upgrade_guard().trigger_systable_refusal(
            tidb_domain::SystableSource::Privilege,
            "mysql",
            "user",
            3,
            6,
            "",
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            while sync.inner.registry.is_registered() || !dom.is_sessions_revoked_by_refusal() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("refusal must revoke Domain etcd sessions and deregister Registry");
        assert!(!etcd.state.lock().revoked_leases.is_empty());

        sync.upgrade_guard()
            .clear_systable_refusal(tidb_domain::SystableSource::Privilege);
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn watchdog_distinguishes_self_deregistration_from_pd_loss() {
        use test_support::{RecordedEtcd, StorageSyncKv, SwappableStorage, build_snap};
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let storage = Arc::new(SwappableStorage::new(build_snap(1)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let etcd = RecordedEtcd::new();

        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4017, 10097),
            DagContext::select_utc(),
        );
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

        // 1. A TestSchemaSync acquires a shared read guard on LOAD_SCHEMA_METRIC_LOCK,
        //    blocking exclusive metric-assertion tests (try_write() fails) while allowing
        //    other sync tests to share the read lock concurrently.
        let etcd = RecordedEtcd::new();
        let storage = Arc::new(SwappableStorage::new(build_snap(1)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4019, 10099),
            DagContext::select_utc(),
        );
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
            "TestSchemaSync must hold a shared RwLockReadGuard on LOAD_SCHEMA_METRIC_LOCK"
        );
        assert!(
            !queued_writer.is_finished(),
            "queued writer must stay blocked while a sync is active"
        );
        assert!(
            LOAD_SCHEMA_METRIC_LOCK.try_write().is_err(),
            "exclusive load_schema metric assertions must be blocked while a sync is active"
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
        drop(write_guard);
    }

    /// Regression test for `#1334`: every `TestSchemaSync` runs background loops that write
    /// `tidbrs_unknown_metadata{kind="systable"}`. Holding a shared read guard on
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
        let storage = Arc::new(SwappableStorage::new(build_snap(1)));
        let kv: Arc<dyn SyncKvBackend> = Arc::new(StorageSyncKv::new(Arc::clone(&storage)));
        let mut cfg = SyncConfig::new(
            vec!["127.0.0.1:2379".to_owned()],
            ServerInfo::new("127.0.0.1".to_owned(), 4021, 10101),
            DagContext::select_utc(),
        );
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

    #[tokio::test]
    async fn domain_sync_loop_recovers_immediately_when_sysvar_clears_during_blocked_revoke() {
        use std::sync::atomic::Ordering;

        use test_support::{RecordedEtcd, StorageSyncKv, SwappableStorage, build_snap};
        use tidb_domain::infosync::EtcdBackend;
        use tidb_kv::kv::Storage;

        let storage = Arc::new(SwappableStorage::new(build_snap(1)));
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
        *storage.snap.write() = build_snap(2);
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
        .expect(
            "domain sync_loop must recover, restart validator, and reload well under probe_max",
        );

        assert!(etcd.state.lock().sessions_created > sessions_before);
        assert_eq!(
            ported.info_schema().map(|is| is.schema_meta_version()),
            Some(2)
        );
        sync.shutdown().await;
    }
}
