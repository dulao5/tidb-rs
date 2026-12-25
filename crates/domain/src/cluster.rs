//! Single-owner cluster bootstrap for [`Domain`] over PD's embedded etcd (`#[cfg(feature = "etcd")]`).
//!
//! Connects etcd, initializes [`InfoSyncer`], [`EtcdSchemaSyncer`], optional [`ServerIdLease`],
//! [`BindInfoStore`], and [`TableCacheRuntime`], and starts all read-only [`Domain`] background
//! loops on the supplied `ControlRuntime` handle.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_kv::kv::Storage;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_systable::sysvar_cache::SysVarCache;

use crate::bind_info::is_binding_hint_preparer_registered;
use crate::bind_info_write::BindInfoStore;
use crate::domain::{
    AcquireServerIdFn, DEFAULT_SCHEMA_LEASE, DEFAULT_STATS_LEASE, Domain, DomainInitConfig,
    ReleaseServerIdFn, new_domain_with_lease_and_guard, validate_schema_lease_limits,
};
use crate::infosync::{EtcdClientBackend, InfoSchemaMinTs, InfoSyncer, ServerInfo};
use crate::meta_policy::MetaReadPolicy;
use crate::min_start_ts::{DEFAULT_MIN_START_TS_INTERVAL, gc_max_wait_time_secs};
use crate::server_id::{KillAllConnectionsFn, ServerIdChangeFn, ServerIdLease, ServerIdTiming};
use crate::syncer::{SchemaSyncer, new_etcd_syncer};
use crate::upgrade_guard::UpgradeGuard;

/// Configuration for [`Domain::start_cluster_on`].
#[derive(Clone)]
pub struct ClusterDomainConfig {
    /// PD client URLs (PD embeds the cluster's etcd).
    pub pd_endpoints: Vec<String>,
    /// This node's server-info record (`ddl_id` names every etcd key it writes).
    pub info: ServerInfo,
    /// Schema lease duration (default 45s, matching Go `DefSchemaLease`).
    pub schema_lease: Duration,
    /// Max staleness before a stalled sync loop self-deregisters (`>= schema_lease`).
    pub max_staleness: Duration,
    /// Optional stall-file test hook (`--schema-sync-stall-file`).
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
    /// Reporting period of `/tidb/server/minstartts/<ddl_id>` (default 30s).
    pub min_start_ts_interval: Duration,
    /// Optional global sysvar cache for reading live `tidb_gc_max_wait_time` and `Domain` sysvars.
    pub sys_var_cache: Option<Arc<SysVarCache>>,
    /// Live server session manager wired into `InfoSyncer::report_min_start_ts`.
    pub session_mgr: Option<Arc<dyn SessionManager>>,
    /// Optional shared `mysql.tidb` snapshot map wired into `Domain`.
    pub tidb_table: Option<Arc<RwLock<HashMap<String, String>>>>,
    /// When `true`, skips registering `/topology/tidb/<ip>:<listening_port>/{info,ttl}`.
    pub skip_register_to_dashboard: bool,
    /// Shared D06.5 Part 2d mixed-cluster upgrade guard.
    pub upgrade_guard: Option<Arc<UpgradeGuard>>,
    /// Control-plane metadata read isolation, tiered timeout, and bounded retry policy.
    pub meta_read_policy: MetaReadPolicy,
    /// Statistics refresh lease (`None` disables stats loading).
    pub stats_lease: Option<Duration>,
    /// Test-only escape hatch allowing `Domain::start_cluster_on` to proceed without a registered
    /// planner binding validator hook (for integration tests inside `tidb-domain` where
    /// `tidb-planner` is not linked). Production callers MUST leave this `false` (`#1329`).
    pub allow_unregistered_binding_validator: bool,
}

impl ClusterDomainConfig {
    /// Creates a [`ClusterDomainConfig`] with production defaults matching Go v8.5.8.
    // glue: constructor for ClusterDomainConfig
    pub fn new(pd_endpoints: Vec<String>, info: ServerInfo) -> Self {
        Self {
            pd_endpoints,
            info,
            schema_lease: DEFAULT_SCHEMA_LEASE,
            max_staleness: DEFAULT_SCHEMA_LEASE,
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
            meta_read_policy: MetaReadPolicy::default(),
            stats_lease: Some(DEFAULT_STATS_LEASE),
            allow_unregistered_binding_validator: false,
        }
    }
}

/// Fallback empty `SessionManager` used when `ClusterDomainConfig::session_mgr` is not supplied.
struct EmptySessionManager;

impl SessionManager for EmptySessionManager {
    // glue: SessionManager::show_process_list fallback
    fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        HashMap::new()
    }
    // glue: SessionManager::get_process_info fallback
    fn get_process_info(&self, _id: u64) -> Option<Arc<ProcessInfo>> {
        None
    }
    // glue: SessionManager::kill fallback
    fn kill(&self, _connection_id: u64, _query: bool, _max_execution_time: bool, _runaway: bool) {}
    // glue: SessionManager::kill_all_connections fallback
    fn kill_all_connections(&self) {}
    // glue: SessionManager::server_id fallback
    fn server_id(&self) -> u64 {
        0
    }
}

impl Domain {
    /// Connects to PD's embedded etcd and starts a cluster-registered [`Domain`] on the current
    /// Tokio runtime.
    // glue: convenience wrapper over Domain::start_cluster_on using current Tokio handle
    pub async fn start_cluster(
        storage: Arc<dyn Storage>,
        cfg: ClusterDomainConfig,
    ) -> Result<Arc<Domain>, Error> {
        Box::pin(Self::start_cluster_on(
            storage,
            cfg,
            tokio::runtime::Handle::current(),
        ))
        .await
    }

    /// Connects to PD's embedded etcd and starts all read-only [`Domain`] background loops
    /// (`loadSchemaInLoop`, `mdlCheckLoop`, `minJobIDRefresher`, `infoSyncerKeeper`,
    /// `topologySyncerKeeper`, `watch_ddl_owner_loop`, `ServerIdLease` keeper, stats, bindinfo,
    /// slow query, dump-file GC) explicitly on `ctrl_handle` (`ControlRuntime`).
    // glue: single-owner Domain cluster bootstrap replacing poc-domain::SchemaSync
    pub async fn start_cluster_on(
        storage: Arc<dyn Storage>,
        cfg: ClusterDomainConfig,
        ctrl_handle: tokio::runtime::Handle,
    ) -> Result<Arc<Domain>, Error> {
        validate_schema_lease_limits(cfg.schema_lease, cfg.max_staleness)
            .map_err(tidb_base::errors::new)?;
        if !cfg.allow_unregistered_binding_validator && !is_binding_hint_preparer_registered() {
            return Err(tidb_base::errors::new(
                "binding validator hook is not registered before Domain::start_cluster_on",
            ));
        }
        let handle = ctrl_handle.clone();
        ctrl_handle
            .spawn(async move {
                let etcd = Box::pin(tidb_store::etcd::connect_etcd_with_global_config(
                    &cfg.pd_endpoints,
                    Duration::from_secs(5),
                    None,
                ))
                .await?;
                let etcd_backend: Arc<dyn crate::infosync::EtcdBackend> = Arc::new(
                    EtcdClientBackend::new(etcd.clone(), cfg.pd_endpoints.clone())
                        .with_runtime_handle(handle.clone()),
                );
                let upgrade_guard = cfg
                    .upgrade_guard
                    .clone()
                    .unwrap_or_else(|| Arc::new(UpgradeGuard::new()));
                let domain = Arc::new(new_domain_with_lease_and_guard(
                    Arc::clone(&storage),
                    cfg.schema_lease,
                    Arc::clone(&upgrade_guard),
                ));
                domain.set_max_staleness(cfg.max_staleness);
                domain.set_require_binding_validator(!cfg.allow_unregistered_binding_validator);
                domain.set_stall_file(cfg.stall_file.clone());
                domain.set_min_start_ts_interval(cfg.min_start_ts_interval);
                domain.set_etcd_client(Some(Arc::clone(&etcd_backend)));
                if let Some(cache) = &cfg.sys_var_cache {
                    domain.set_sys_var_cache(Arc::clone(cache));
                }
                if let Some(table) = &cfg.tidb_table {
                    domain.set_tidb_table(Arc::clone(table));
                }
                domain.set_ctrl_handle(handle.clone());
                if let Some(tikv_store) = Arc::clone(&storage)
                    .into_any_arc()
                    .and_then(|a| a.downcast::<tidb_store::driver::TikvStore>().ok())
                {
                    let bind_store: Arc<dyn BindInfoStore> =
                        Arc::new(tidb_store::bind_info::TikvBindInfoStore::new(Arc::clone(
                            tikv_store.client(),
                        )));
                    domain.set_bind_info_store(Some(bind_store));
                    let rt = tidb_store::cached_table::new_tikv_table_cache_runtime(
                        tikv_store,
                        domain.info_cache_arc(),
                        handle.clone(),
                        domain.table_cache_shutdown_token(),
                    );
                    domain.set_table_cache_runtime(rt);
                }
                domain.set_meta_read_policy(cfg.meta_read_policy.clone());
                domain.set_stats_lease(cfg.stats_lease);

                let server_id_atomic = Arc::new(AtomicU64::new(cfg.info.server_id));
                let released_flag = Arc::new(AtomicBool::new(false));
                let server_id_lease = if cfg.acquire_server_id {
                    let user_cb = cfg.on_server_id_change.clone();
                    let sid_for_cb = Arc::clone(&server_id_atomic);
                    let domain_for_cb = Arc::downgrade(&domain);
                    let released_for_cb = Arc::clone(&released_flag);
                    let combined_cb: Option<ServerIdChangeFn> = Some(Arc::new(move |id, valid| {
                        sid_for_cb.store(if valid { id } else { 0 }, Ordering::SeqCst);
                        if let Some(dom) = domain_for_cb.upgrade() {
                            let released = released_for_cb.load(Ordering::SeqCst);
                            let lost_pd = !valid && !released;
                            let store_id = if released { 0 } else { id };
                            dom.sync_server_id(store_id, lost_pd);
                        }
                        if let Some(cb) = &user_cb {
                            cb(id, valid);
                        }
                    }));
                    Some(Arc::new(ServerIdLease::new(
                        etcd.clone(),
                        cfg.enable_32bits_conn_id,
                        cfg.server_id_timing,
                        combined_cb,
                        cfg.kill_all_connections.clone(),
                    )))
                } else {
                    None
                };
                domain.set_server_id_lease(server_id_lease.clone());

                let mut initial_labels = cfg.info.labels.clone();
                crate::infosync::enforce_read_only_label(&mut initial_labels);
                let mut initial_info = cfg.info.clone();
                initial_info.labels = initial_labels;
                let sid_for_getter = Arc::clone(&server_id_atomic);
                initial_info.server_id_getter =
                    Some(Arc::new(move || sid_for_getter.load(Ordering::SeqCst)));

                let info_cache = Some(domain.info_cache_arc() as Arc<dyn InfoSchemaMinTs>);
                let info_syncer = InfoSyncer::new_unregistered(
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
                let tracker_for_syncer = Arc::clone(domain.min_start_ts_tracker());
                info_syncer.set_extra_min_start_ts_fn(Some(Arc::new(move || {
                    tracker_for_syncer.active_start_ts()
                })));

                let gc_max_wait_secs = gc_max_wait_time_secs(cfg.sys_var_cache.as_deref());
                tidb_sessionctx::variable::tidb_vars::GCMaxWaitTime
                    .store(gc_max_wait_secs, Ordering::SeqCst);

                let syncer: Arc<dyn SchemaSyncer> = Arc::new(
                    new_etcd_syncer(Arc::clone(&etcd_backend), cfg.info.ddl_id.clone())
                        .with_runtime_handle(handle.clone()),
                );

                let (acquire_fn, release_fn) = if let Some(lease) = &server_id_lease {
                    let lease_acq = Arc::clone(lease);
                    let sid_acq = Arc::clone(&server_id_atomic);
                    let acq: AcquireServerIdFn = Arc::new(move || {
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
                                    Err(e)
                                }
                            }
                        })
                    });
                    let lease_rel = Arc::clone(lease);
                    let sid_rel = Arc::clone(&server_id_atomic);
                    let released_rel = Arc::clone(&released_flag);
                    let domain_rel = Arc::downgrade(&domain);
                    let rel: ReleaseServerIdFn = Arc::new(move || {
                        let lease = Arc::clone(&lease_rel);
                        let sid = Arc::clone(&sid_rel);
                        let released = Arc::clone(&released_rel);
                        let dom = std::sync::Weak::clone(&domain_rel);
                        Box::pin(async move {
                            released.store(true, Ordering::SeqCst);
                            lease.release_server_id().await;
                            sid.store(0, Ordering::SeqCst);
                            if let Some(d) = dom.upgrade() {
                                d.sync_server_id(0, false);
                            }
                        })
                    });
                    (Some(acq), Some(rel))
                } else {
                    (None, None)
                };

                if let Err(e) = Box::pin(domain.init(DomainInitConfig {
                    info_syncer: Some(Arc::clone(&info_syncer)),
                    schema_syncer: Some(syncer),
                    skip_register_to_dashboard: cfg.skip_register_to_dashboard,
                    external_registration_owner: false,
                    enable_owner_election: false,
                    acquire_server_id: acquire_fn,
                    release_server_id: release_fn,
                }))
                .await
                {
                    Box::pin(domain.close()).await;
                    return Err(tidb_base::errors::new(format!("domain init: {e}")));
                }
                if cfg.acquire_server_id {
                    server_id_atomic.store(domain.server_id(), Ordering::SeqCst);
                }
                let server_addr = crate::domain_runaway::join_host_port(
                    &cfg.info.ip,
                    cfg.info.listening_port,
                );
                if let Err(e) = domain.init_resource_groups_controller(server_addr).await {
                    tidb_base::log_warn!(
                        "init resource groups controller failed; continuing without resource control",
                        "error" => &e,
                    );
                }
                if let Err(e) = domain.start(&handle) {
                    Box::pin(domain.close()).await;
                    return Err(tidb_base::errors::new(format!("domain start: {e}")));
                }

                if let Some(lease) = server_id_lease {
                    let dom_weak = Arc::downgrade(&domain);
                    let lease_for_restore = Arc::clone(&lease);
                    let sid_for_restore = Arc::clone(&server_id_atomic);
                    let info_for_restore = Arc::clone(&info_syncer);
                    let rt_for_restore = handle.clone();
                    let on_restored: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                        let new_id = lease_for_restore.server_id();
                        sid_for_restore.store(new_id, Ordering::SeqCst);
                        if let Some(dom) = dom_weak.upgrade() {
                            dom.sync_server_id(new_id, false);
                        }
                        let info_syncer = Arc::clone(&info_for_restore);
                        rt_for_restore.spawn(async move {
                            if let Err(err) = info_syncer.store_server_info().await {
                                tidb_base::log_error!("StoreServerInfo failed", "error" => &err);
                            }
                        });
                    });
                    let keeper_handle =
                        lease.spawn_keeper_on(&handle, domain.exit_tx.subscribe(), on_restored);
                    domain.set_server_id_keeper_handle(keeper_handle);
                }

                tidb_base::log_info!(
                    "schema sync started",
                    "ddl_id" => cfg.info.ddl_id.as_str(),
                    "ip" => cfg.info.ip.as_str(),
                    "port" => cfg.info.listening_port,
                );
                Ok(domain)
            })
            .await
            .map_err(|e| {
                tidb_base::errors::new(format!("domain cluster startup task failed: {e}"))
            })?
    }
}
