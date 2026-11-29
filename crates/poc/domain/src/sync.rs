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
use etcd_client::ConnectOptions;
use etcd_client::PutOptions;
use etcd_client::Txn;
use etcd_client::TxnOp;
use etcd_client::WatchOptions;
use poc_executor::ExecContext;
use poc_kv::KvClient;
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
    /// Period of full cycles (reload check + MDL refresh) besides the watch.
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
    /// Opt-in Phase 0 switch (`--schema-sync-engine=domain`, D06.5 spec §3): hand ownership of
    /// `/tidb/ddl/all_schema_versions/<ddl_id>`, `/tidb/ddl/global_schema_version` watch, and
    /// `Domain::load_schema_in_loop` to `tidb-domain`'s `EtcdSchemaSyncer` + `Domain`.
    /// Off (`false`) by default.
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
            .finish()
    }
}

impl SyncConfig {
    pub fn new(pd_endpoints: Vec<String>, info: ServerInfo, dag: DagContext) -> SyncConfig {
        SyncConfig {
            pd_endpoints,
            info,
            lease_ttl: Duration::from_secs(90),
            tick: Duration::from_secs(1),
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

/// The node's live registration.
struct Registration {
    lease: i64,
    keepalive: JoinHandle<()>,
}

struct Inner {
    cfg: SyncConfig,
    kv: KvClient,
    storage: crate::ported_domain::PocStorage,
    etcd: EtcdClient,
    ctrl_handle: tokio::runtime::Handle,
    registry: Arc<Registry>,
    /// The ported domain (D06.5 part 1), reloaded at the timestamp of every reload here;
    /// `None` when the new stack is off.
    ported: Option<Arc<tidb_domain::Domain>>,
    /// Held while registering or deregistering.
    registration: tokio::sync::Mutex<Option<Registration>>,
    /// JoinHandle of `sync_loop` so `shutdown()` awaits `"loadSchemaInLoop exited."` before
    /// logging `"domain closed"`.
    sync_loop_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    /// Cluster-unique `/tidb/server_id/<id>` lease handle when global kill is enabled.
    server_id_lease: Option<Arc<ServerIdLease>>,
    server_id: Arc<std::sync::atomic::AtomicU64>,
    labels: parking_lot::RwLock<std::collections::BTreeMap<String, String>>,
    /// Ported `InfoSyncer` handling `/topology/tidb/<ip>:<listening_port>/{info,ttl}`,
    /// 4-way `ReportMinStartTS`, cached `GetDDLOwnerFn`, and `ServerInfoProvider` cluster
    /// discovery without duplicating `/tidb/server/info/<ddl_id>` registration.
    info_syncer: Arc<tidb_domain::infosync::InfoSyncer>,
    server_id_keeper_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    topology_keeper_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    ddl_owner_watcher_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    wake: Notify,
    stalled: AtomicBool,
    stop: tokio::sync::watch::Sender<bool>,
}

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
        mut cfg: SyncConfig,
        ctrl_handle: tokio::runtime::Handle,
    ) -> Result<SchemaSync> {
        cfg.limits.check().map_err(Error::Other)?;
        let handle = ctrl_handle.clone();
        // Run etcd connect, initial `/tidb/server_id` lease acquisition, and background task
        // spawns inside `ctrl_handle` so tonic's HTTP/2 driver and socket reactors live on
        // `ControlRuntime` rather than `ExecPool`.
        ctrl_handle
            .spawn(async move {
                let etcd = EtcdClient::connect(
                    &cfg.pd_endpoints,
                    Some(
                        ConnectOptions::new()
                            .with_connect_timeout(Duration::from_secs(5))
                            .with_keep_alive(Duration::from_secs(10), Duration::from_secs(5)),
                    ),
                )
                .await?;
                let server_id_lease = if cfg.acquire_server_id {
                    let lease = Arc::new(ServerIdLease::new(
                        etcd.clone(),
                        cfg.enable_32bits_conn_id,
                        cfg.server_id_timing,
                        cfg.on_server_id_change.clone(),
                        cfg.kill_all_connections.clone(),
                    ));
                    match lease.acquire_server_id().await {
                        Ok(id) => {
                            cfg.info.server_id = id;
                        }
                        Err(e) => {
                            // Match Go domain.go:1474-1476: log ERROR, mark PD lost, and let the
                            // keeper retry acquiring /tidb/server_id in the background instead of
                            // failing startup.
                            let err_str = e.to_string();
                            tidb_base::log_error!(
                                "acquire serverID failed",
                                "error" => err_str.as_str()
                            );
                            lease.mark_lost_connection_to_pd();
                            cfg.info.server_id = 0;
                        }
                    }
                    Some(lease)
                } else {
                    None
                };
                let initial_server_id = cfg.info.server_id;
                let server_id_atomic =
                    Arc::new(std::sync::atomic::AtomicU64::new(initial_server_id));
                let mut initial_labels = cfg.info.labels.clone();
                crate::serverinfo::enforce_read_only_label(&mut initial_labels);
                let mut initial_info = cfg.info.clone();
                initial_info.labels = initial_labels.clone();
                let sid_for_getter = Arc::clone(&server_id_atomic);
                initial_info.server_id_getter =
                    Some(Arc::new(move || sid_for_getter.load(Ordering::SeqCst)));

                let (stop, _) = tokio::sync::watch::channel(false);
                let registry = Registry::new(cfg.limits);
                let ported = crate::ported_domain::ported_domain_if(
                    should_build_ported_domain(&cfg),
                    || {
                        let domain = crate::ported_domain::new_ported_domain_with_lease(
                            kv.clone(),
                            cfg.limits.schema_lease,
                        );
                        if let Some(cache) = &cfg.sys_var_cache {
                            domain.set_sys_var_cache(Arc::clone(cache));
                        }
                        if let Some(table) = &cfg.tidb_table {
                            domain.set_tidb_table(Arc::clone(table));
                        }
                        domain
                    },
                );
                if ported.is_some() {
                    // `Domain`'s validator is the sole log emitter when `ported` is active
                    // (PoC's adapter never emits Prometheus metrics in any mode).
                    registry.set_validator_emit_logs(false);
                }

                let etcd_backend = Arc::new(
                    tidb_domain::infosync::EtcdClientBackend::new(
                        etcd.clone(),
                        cfg.pd_endpoints.clone(),
                    )
                    .with_runtime_handle(handle.clone()),
                );
                let info_cache = ported
                    .as_ref()
                    .map(|d| d.info_cache_arc() as Arc<dyn tidb_domain::infosync::InfoSchemaMinTs>);
                let info_syncer = tidb_domain::infosync::InfoSyncer::new_unregistered(
                    initial_info,
                    Some(Arc::clone(&etcd_backend) as Arc<dyn tidb_domain::infosync::EtcdBackend>),
                    Some(Arc::clone(&etcd_backend) as Arc<dyn tidb_domain::infosync::EtcdBackend>),
                    info_cache,
                );
                let session_mgr = cfg
                    .session_mgr
                    .clone()
                    .unwrap_or_else(|| Arc::new(EmptySessionManager));
                info_syncer.set_session_manager(session_mgr);
                let tracker_for_syncer = Arc::clone(registry.min_start_ts_tracker());
                info_syncer.set_extra_min_start_ts_fn(Some(Arc::new(move || {
                    tracker_for_syncer.active_start_ts()
                })));
                let skip_topology = cfg.skip_register_to_dashboard;
                let storage = crate::ported_domain::PocStorage::new(kv.clone());
                let inner = Arc::new(Inner {
                    registry,
                    ported,
                    cfg,
                    kv,
                    storage,
                    etcd,
                    ctrl_handle: handle.clone(),
                    registration: tokio::sync::Mutex::new(None),
                    sync_loop_handle: tokio::sync::Mutex::new(None),
                    server_id_lease: server_id_lease.clone(),
                    server_id: server_id_atomic,
                    labels: parking_lot::RwLock::new(initial_labels),
                    info_syncer: Arc::clone(&info_syncer),
                    server_id_keeper_handle: tokio::sync::Mutex::new(None),
                    topology_keeper_handle: tokio::sync::Mutex::new(None),
                    ddl_owner_watcher_handle: tokio::sync::Mutex::new(None),
                    wake: Notify::new(),
                    stalled: AtomicBool::new(false),
                    stop: stop.clone(),
                });
                if inner.cfg.use_domain_sync_loop
                    && let Some(ported) = &inner.ported
                {
                    let inner_for_wake = Arc::clone(&inner);
                    let syncer = Arc::new(
                        tidb_domain::new_etcd_syncer(
                            Arc::clone(&etcd_backend)
                                as Arc<dyn tidb_domain::infosync::EtcdBackend>,
                            inner.cfg.info.ddl_id.clone(),
                        )
                        .with_runtime_handle(inner.ctrl_handle.clone())
                        .with_on_global_version(Arc::new(move || {
                            inner_for_wake.wake.notify_one();
                        })),
                    );
                    syncer
                        .init()
                        .await
                        .map_err(|e| Error::Other(format!("init schema syncer: {e}")))?;
                    ported.set_schema_syncer(syncer as Arc<dyn tidb_domain::SchemaSyncer>);
                    // Preserve the two-version bound under MDL OFF while PoC statements coexist:
                    // hold back `all_schema_versions/<ddl_id>` until PoC is unstalled, has loaded
                    // `ver`, and has drained all in-flight statements below `ver`.
                    let inner_for_gate = Arc::clone(&inner);
                    ported.set_self_version_gate(Some(Arc::new(move |ver| {
                        domain_self_version_gate_ready(
                            inner_for_gate.is_stalled(),
                            &inner_for_gate.registry,
                            ver,
                        )
                    })));
                    if let Err(e) = ported.reload().await {
                        ported.close().await;
                        return Err(Error::Other(format!("initial domain schema reload: {e}")));
                    }
                    inner.registry.ported_reloaded(!ported.is_lease_expired());
                }
                if !skip_topology {
                    // Fail startup on topology registration error, matching Go `InfoSyncer.Init`.
                    if let Err(e) = inner.info_syncer.restart_topology().await {
                        if inner.cfg.use_domain_sync_loop
                            && let Some(ported) = &inner.ported
                        {
                            ported.close().await;
                        }
                        return Err(Error::Other(format!("store topology info: {e}")));
                    }
                    let topo_handle = inner.ctrl_handle.spawn(inner.clone().topology_keeper());
                    *inner.topology_keeper_handle.lock().await = Some(topo_handle);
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
                        let rt = inner.ctrl_handle.clone();
                        rt.spawn(async move {
                            inner.store_server_info().await;
                        });
                    });
                    let keeper_handle =
                        lease.spawn_keeper_on(&inner.ctrl_handle, stop.subscribe(), on_restored);
                    *inner.server_id_keeper_handle.lock().await = Some(keeper_handle);
                }
                if should_spawn_poc_global_watch(&inner.cfg) {
                    inner
                        .ctrl_handle
                        .spawn(inner.clone().watch_global_version());
                } else if let Some(ported) = &inner.ported {
                    ported.start_load_schema_loop(&inner.ctrl_handle);
                }
                let loop_handle = inner.ctrl_handle.spawn(inner.clone().sync_loop());
                *inner.sync_loop_handle.lock().await = Some(loop_handle);
                inner.ctrl_handle.spawn(inner.clone().watchdog());
                inner
                    .ctrl_handle
                    .spawn(inner.clone().report_min_start_ts_loop());
                tidb_base::log_info!(
                    "schema sync started",
                    "ddl_id" => inner.cfg.info.ddl_id.as_str(),
                    "ip" => inner.cfg.info.ip.as_str(),
                    "port" => inner.cfg.info.listening_port,
                );
                Ok(SchemaSync { inner })
            })
            .await
            .map_err(|e| Error::Other(format!("schema sync startup task failed: {e}")))?
    }

    /// The ported domain the new stack's sessions take their InfoSchema from.
    /// `None` when the new stack is off.
    pub fn ported_domain(&self) -> Option<&Arc<tidb_domain::Domain>> {
        self.inner.ported.as_ref()
    }

    pub fn registry(&self) -> &Arc<Registry> {
        &self.inner.registry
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
        self.inner.server_id.load(Ordering::SeqCst)
    }

    /// Returns `true` when cluster global-kill is enabled and PD lease connectivity is lost
    /// or initial `/tidb/server_id` acquisition failed.
    pub fn is_lost_connection_to_pd(&self) -> bool {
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
        find_server_rpc_url(&self.inner.etcd(), target_server_id).await
    }

    /// Test hook: stop (or resume) the sync loop as if it were stuck.
    pub fn set_stalled(&self, stalled: bool) {
        self.inner.stalled.store(stalled, Ordering::SeqCst);
        self.inner.wake.notify_one();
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
                if let Some(mut topo) = inner.topology_keeper_handle.lock().await.take()
                    && tokio::time::timeout(Duration::from_secs(5), &mut topo)
                        .await
                        .is_err()
                {
                    topo.abort();
                    let _ = topo.await;
                }
                if !inner.cfg.skip_register_to_dashboard {
                    inner.info_syncer.remove_topology_info().await;
                }
                if let Some(mut keeper) = inner.server_id_keeper_handle.lock().await.take()
                    && tokio::time::timeout(Duration::from_secs(5), &mut keeper)
                        .await
                        .is_err()
                {
                    keeper.abort();
                    let _ = keeper.await;
                }
                if let Some(lease) = &inner.server_id_lease {
                    lease.release_server_id().await;
                }
                if let Some(loop_h) = inner.sync_loop_handle.lock().await.take() {
                    let _ = tokio::time::timeout(Duration::from_secs(5), loop_h).await;
                }
                if inner.cfg.use_domain_sync_loop
                    && let Some(ported) = &inner.ported
                {
                    ported.close().await;
                }
                inner.deregister("shutdown").await;
                tidb_base::log_info!("domain closed", "take time" => started.elapsed());
            })
            .await;
    }
}

impl Inner {
    fn etcd(&self) -> EtcdClient {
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
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = stop.changed() => {}
            }
        }
    }

    async fn watch_once(&self, stop: &mut tokio::sync::watch::Receiver<bool>) -> Result<()> {
        let resp = timeout(self.etcd().get(keys::GLOBAL_SCHEMA_VERSION, None)).await?;
        let revision = resp.header().map_or(0, |h| h.revision());
        if let Some(kv) = resp.kvs().first() {
            self.note_global(kv.value());
        }
        let (_watcher, mut stream) = timeout(self.etcd().watch(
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
        loop {
            if !force_full {
                let delay = if pending {
                    self.cfg.mdl_recheck
                } else {
                    self.cfg.tick
                };
                tokio::select! {
                    _ = self.wake.notified() => force_full = true,
                    _ = tokio::time::sleep(delay) => {}
                    _ = stop.changed() => {}
                }
            }
            if self.stopped() {
                if !self.cfg.use_domain_sync_loop {
                    tidb_base::log_info!("loadSchemaInLoop exited.");
                }
                return;
            }
            if self.is_stalled() {
                force_full = false;
                pending = false;
                continue;
            }
            let full = force_full || last_full.is_none_or(|t| t.elapsed() >= self.cfg.tick);
            force_full = false;
            let started = Instant::now();
            if full {
                last_full = Some(started);
                if let Err(e) = self.reload().await {
                    let err_str = e.to_string();
                    tidb_base::log_warn!("schema reload failed", "error" => err_str.as_str());
                    continue;
                }
                if !self.registry.is_registered() {
                    match self.register().await {
                        // Reload again at a TSO taken after the keys are visible.
                        Ok(()) => force_full = true,
                        Err(e) => {
                            let err_str = e.to_string();
                            tidb_base::log_warn!(
                                "registering in etcd failed",
                                "error" => err_str.as_str(),
                            );
                        }
                    }
                    if should_poc_put_self_version(&self.cfg) {
                        self_version_put = self.registry.loaded_version();
                    }
                    continue;
                }
                match self.read_mdl_jobs().await {
                    Ok(j) => jobs = j,
                    Err(e) => {
                        let err_str = e.to_string();
                        tidb_base::log_warn!(
                            "reading mysql.tidb_mdl_info failed",
                            "error" => err_str.as_str(),
                        );
                        continue;
                    }
                }
            }
            if !self.registry.is_registered() {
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
            let (still_pending, report_ok) = self.report(&jobs, &mut reported).await;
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
        let requested_at = Instant::now();
        let ts = self.kv.current_ts().await?;
        let poc_res: Result<()> = async {
            let mut snapshot = self.kv.snapshot(ts);
            let version = MetaReader::new(&mut snapshot)
                .schema_version_with_non_empty_diff()
                .await?;
            let loaded = self.registry.loaded_version();
            let old_version = loaded.unwrap_or(0);
            let full_load = loaded.is_none_or(|loaded| loaded < version);
            if full_load {
                let started = Instant::now();
                let schema = InfoSchema::load(&mut snapshot).await?;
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
        }
        .await;
        // The ported domain loads the same version at the same timestamp (VS1 plan §4.1): a
        // diff load from its cached version, or a full load. A failure leaves the new stack
        // on its older version; the router sends statements to the PoC until a later reload
        // of the ported domain succeeds (`Registry::new_stack_schema_version`), even when the
        // versions compare equal. Also run when the PoC meta load failed after obtaining `ts`
        // so `Domain` records `tidb_domain_load_schema_total{type="failed"}`.
        if let Some(ported) = &self.ported {
            if self.cfg.use_domain_sync_loop {
                // `Domain::load_schema_in_loop` drives `ported.reload()` independently; reflect
                // its live lease health in `Registry` without double-reloading `ported`.
                self.registry.ported_reloaded(!ported.is_lease_expired());
            } else {
                let r = ported.reload_at(ts).await;
                if let Err(e) = &r {
                    tidb_base::log_warn!(
                        "reloading the ported domain's InfoSchema failed",
                        "error" => e,
                    );
                }
                self.registry.ported_reloaded(r.is_ok());
            }
        }
        poc_res
    }

    /// Pending DDL job steps this node must acknowledge (Go: `refreshMDLCheckTableInfo`): rows
    /// of `mysql.tidb_mdl_info` at a fresh TSO whose version is not newer than the loaded
    /// schema. Read through the node's own planner and executor, with the loaded schema.
    async fn read_mdl_jobs(&self) -> Result<Vec<MdlJob>> {
        let Some(schema) = self.registry.schema() else {
            return Ok(Vec::new());
        };
        let lowered = tidb_sql::parse_and_lower(
            "SELECT job_id, version, table_ids FROM mysql.tidb_mdl_info",
        )?;
        let Statement::Select(sel) = &lowered.stmt else {
            unreachable!("a SELECT")
        };
        let plan = tidb_sql::plan_select(
            sel,
            &schema,
            PlanContext {
                current_db: None,
                params: &[],
                describe_only: false,
            },
        )?;
        let ts = self.kv.current_ts().await?;
        let mut snapshot = self.kv.snapshot(ts);
        let cx = ExecContext {
            dag: self.cfg.dag.clone(),
            schema_version: schema.version(),
            killer: None,
            kill_cancel: None,
        };
        let rows = poc_executor::execute(&plan, &mut snapshot, &cx).await?;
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
        let resp = timeout(self.etcd().get(key, None)).await?;
        let rev = resp.kvs().first().map_or(0, |kv| kv.mod_revision());
        let txn = Txn::new()
            .when([Compare::mod_revision(key, CompareOp::Equal, rev)])
            .and_then([TxnOp::put(key, value, None)]);
        let resp = timeout(self.etcd().txn(txn)).await?;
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
        if let Err(e) = timeout(self.etcd().put(
            info.key(),
            info.to_json(),
            Some(PutOptions::new().with_lease(lease)),
        ))
        .await
        {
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
        timeout(self.etcd().put(
            keys::self_schema_version(&self.cfg.info.ddl_id),
            version.to_string(),
            Some(PutOptions::new().with_lease(lease)),
        ))
        .await?;
        Ok(())
    }

    /// Register: a lease, the server-info record (and `all_schema_versions/<ddl_id>` unless
    /// `use_domain_sync_loop` delegates it to `EtcdSchemaSyncer`) under it, and a keepalive task.
    async fn register(self: &Arc<Self>) -> Result<()> {
        let mut reg = self.registration.lock().await;
        if self.registry.is_registered() || self.stopped() {
            return Ok(());
        }
        if let Some(old) = reg.take() {
            // Leftover of a registration the registry already dropped.
            old.keepalive.abort();
            let _ = timeout(self.etcd().lease_revoke(old.lease)).await;
        }
        let sent = Instant::now();
        let grant = timeout(
            self.etcd()
                .lease_grant(self.cfg.lease_ttl.as_secs() as i64, None),
        )
        .await?;
        let lease = grant.id();
        let deadline = sent + Duration::from_secs(grant.ttl().max(0) as u64);
        let info_rec = self.current_info();
        let version = self.registry.loaded_version().unwrap_or(0);
        let put_pairs = poc_registration_puts(&self.cfg, &info_rec, version);
        let puts = async {
            for (key, val) in put_pairs {
                timeout(
                    self.etcd()
                        .put(key, val, Some(PutOptions::new().with_lease(lease))),
                )
                .await?;
            }
            Ok::<(), Error>(())
        };
        if let Err(e) = puts.await {
            let _ = timeout(self.etcd().lease_revoke(lease)).await;
            return Err(e);
        }
        let epoch = self.registry.registered(Instant::now(), deadline);
        if !self.cfg.use_domain_sync_loop
            && let Some(ported) = &self.ported
        {
            on_ported_registered(ported.schema_validator());
        }
        let keepalive = self
            .ctrl_handle
            .spawn(self.clone().keep_alive(lease, epoch));
        *reg = Some(Registration { lease, keepalive });
        self.info_syncer.set_external_lease(Some(lease));
        self.report_min_start_ts_via_infosync().await;
        let lease_hex = format!("{lease:x}");
        tidb_base::log_info!(
            "registered in etcd",
            "ddl_id" => self.cfg.info.ddl_id.as_str(),
            "lease" => lease_hex.as_str(),
            "version" => version,
        );
        Ok(())
    }

    /// Keep the lease alive (Go's etcd session: every TTL/3) and tell the registry how long it
    /// is proven alive. A keepalive answer of TTL 0 means the lease is gone.
    async fn keep_alive(self: Arc<Self>, lease: i64, epoch: u64) {
        let interval = self.cfg.lease_ttl / 3;
        loop {
            let stream = timeout(self.etcd().lease_keep_alive(lease)).await;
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
                self.deregister("not keeping up with the cluster").await;
            }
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
            let _ = self.report_min_start_ts_now().await;
        }
    }

    async fn report_min_start_ts_now(&self) -> Result<Option<u64>> {
        if self.registration.lock().await.is_none() || !self.registry.is_registered() {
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
        self.info_syncer.report_min_start_ts(&self.storage).await;
        self.info_syncer.get_min_start_ts()
    }

    /// Leave synced mode (new epoch: in-flight synced statements' results are refused) and
    /// revoke the lease, which deletes the server-info, `all_schema_versions`, and
    /// `minstartts` keys.
    async fn deregister(&self, why: &str) {
        let mut reg = self.registration.lock().await;
        self.info_syncer.set_external_lease(None);
        let was = self.registry.deregister();
        if !self.cfg.use_domain_sync_loop
            && let Some(ported) = &self.ported
        {
            on_ported_deregistered(ported.schema_validator(), was, why);
        }
        let Some(r) = reg.take() else {
            if was {
                tidb_base::log_warn!("deregistered (no lease held)", "why" => why);
            }
            return;
        };
        r.keepalive.abort();
        let started = Instant::now();
        match timeout(self.etcd().lease_revoke(r.lease)).await {
            Ok(_) => {}
            Err(e) => {
                let err_str = e.to_string();
                tidb_base::log_warn!(
                    "lease revoke failed; deleting the keys",
                    "error" => err_str.as_str(),
                );
                let _ = timeout(self.etcd().delete(self.cfg.info.key(), None)).await;
                if should_poc_put_self_version(&self.cfg) {
                    let _ = timeout(
                        self.etcd()
                            .delete(keys::self_schema_version(&self.cfg.info.ddl_id), None),
                    )
                    .await;
                }
                let _ = timeout(
                    self.etcd()
                        .delete(keys::min_start_ts(&self.cfg.info.ddl_id), None),
                )
                .await;
            }
        }
        tidb_base::log_warn!(
            "deregistered from etcd",
            "why" => why,
            "elapsed" => started.elapsed(),
        );
        self.wake.notify_one();
    }
}

/// Two-version bound gate for `--schema-sync-engine=domain` when MDL is OFF:
/// `Domain::reload_at` must not advance `/tidb/ddl/all_schema_versions/<ddl_id>` past `ver`
/// while the sync loop is stalled, the PoC `Registry` has not yet loaded `ver`, or any
/// in-flight PoC statement is still executing on a schema version `< ver`.
fn domain_self_version_gate_ready(stalled: bool, registry: &Registry, ver: i64) -> bool {
    !stalled && registry.loaded_version().is_some_and(|lv| lv >= ver) && registry.drained_below(ver)
}

/// Whether `SchemaSync` builds `tidb_domain::Domain` (either for the new stack or for
/// `--schema-sync-engine=domain`).
fn should_build_ported_domain(cfg: &SyncConfig) -> bool {
    cfg.ported_domain || cfg.use_domain_sync_loop
}

/// Whether `poc-domain` spawns its own `/tidb/ddl/global_schema_version` watcher.
/// When `use_domain_sync_loop == true`, `EtcdSchemaSyncer` exclusively owns that watch.
fn should_spawn_poc_global_watch(cfg: &SyncConfig) -> bool {
    !cfg.use_domain_sync_loop
}

/// Whether `poc-domain` owns writing/deleting `/tidb/ddl/all_schema_versions/<ddl_id>`.
/// When `use_domain_sync_loop == true`, `EtcdSchemaSyncer` exclusively owns that key.
fn should_poc_put_self_version(cfg: &SyncConfig) -> bool {
    !cfg.use_domain_sync_loop
}

/// Computes the `(key, value)` pairs `poc-domain::register` writes under its etcd lease.
/// Enforces the single-registration ownership invariant (D06.5 spec §2.3.1 & §3):
/// when `use_domain_sync_loop == true`, `poc-domain` writes only `/tidb/server/info/<ddl_id>`
/// and never `/tidb/ddl/all_schema_versions/<ddl_id>`.
fn poc_registration_puts(
    cfg: &SyncConfig,
    info: &ServerInfo,
    version: i64,
) -> Vec<(String, String)> {
    let mut puts = vec![(info.key(), info.to_json())];
    if should_poc_put_self_version(cfg) {
        puts.push((
            keys::self_schema_version(&cfg.info.ddl_id),
            version.to_string(),
        ));
    }
    puts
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
    use std::sync::Mutex;

    use super::*;

    /// Serializes tests that assert on process-global `tidb_domain_load_schema_total` counters.
    static METRIC_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn ported_validator_lifecycle_matches_go_stop_and_restart_rules() {
        let _guard = METRIC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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
        let _guard = METRIC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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
        assert!(should_spawn_poc_global_watch(&poc_cfg));
        assert!(should_poc_put_self_version(&poc_cfg));
        let poc_puts = poc_registration_puts(&poc_cfg, &info, 42);
        let poc_keys: Vec<&str> = poc_puts.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(
            poc_keys,
            vec![server_info_key.as_str(), self_ver_key.as_str()]
        );
        assert_eq!(poc_puts[1].1, "42");

        // Opt-in `--schema-sync-engine=domain`: Domain + EtcdSchemaSyncer exclusively own
        // `/tidb/ddl/all_schema_versions/<ddl_id>` and `/tidb/ddl/global_schema_version`;
        // PoC builds `ported` even with `ported_domain == false` and writes only `/tidb/server/info/<ddl_id>`.
        let mut domain_cfg = poc_cfg.clone();
        domain_cfg.use_domain_sync_loop = true;
        assert!(should_build_ported_domain(&domain_cfg));
        assert!(!should_spawn_poc_global_watch(&domain_cfg));
        assert!(!should_poc_put_self_version(&domain_cfg));
        let domain_puts = poc_registration_puts(&domain_cfg, &info, 42);
        let domain_keys: Vec<&str> = domain_puts.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(domain_keys, vec![server_info_key.as_str()]);
        assert!(
            !domain_keys.contains(&self_ver_key.as_str()),
            "PoC must not write {self_ver_key} when use_domain_sync_loop is enabled"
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
                    let (_done_tx, done_rx) = watch::channel(false);
                    let (stop_tx, _stop_rx) = watch::channel(false);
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
                    self.state.lock().watch_keys.push(prefix);
                    let (_tx, rx) = mpsc::channel(1);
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
                    self.state.lock().watch_keys.push(key);
                    let (_tx, rx) = mpsc::channel(1);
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
}
