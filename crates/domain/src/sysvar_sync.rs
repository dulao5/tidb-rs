//! go-file: pkg/domain/sysvar_cache.go
//!
//! The read-only node's driver of the domain's sysvar cache (D06.5 spec §8, #521; Go:
//! `Domain.LoadSysVarCacheLoop`, `rebuildSysVarCache`, `fetchTableValues`).
//!
//! Go's domain rebuilds its sysvar cache from `mysql.global_variables` at start, on every
//! etcd watch event of `/tidb/sysvars` (the key a `SET GLOBAL` on any instance puts) and
//! every 30 s, and every new session copies the session values from it
//! (`loadCommonGlobalVariablesIfNeeded`). Here the cache is `tidb-systable`'s ported
//! [`SysVarCache`], driven asynchronously directly on the control-plane runtime
//! (`ControlRuntime`) over [`tidb_kv::kv::Storage`]:
//!
//! - `fetchTableValues`: the records of `mysql.global_variables` (and `mysql.tidb`,
//!   `mMetaDataLock`, and `mysql.tidb_ddl_job` existence probe) scanned at a single fresh TSO;
//! - the etcd watch (under `#[cfg(feature = "etcd")]`): a task on `ControlRuntime` forwards
//!   each watch event to the loop and reports a closed watch, then watches again by itself.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::incompatible_metadata::bare_msg;
use tidb_infoschema::meta;
use tidb_kv::kv::Storage;
use tidb_kv::txn_scope_var::GlobalTxnScope;
#[cfg(feature = "etcd")]
use tidb_systable::session_io::SYS_VAR_CACHE_KEY;
use tidb_systable::session_io::{LoopEvent, SYS_VAR_CACHE_PERIOD};
use tidb_systable::sysvar_cache::{SysVarCache, decode_global_variables};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::task::JoinHandle;

use crate::domain::DEFAULT_SCHEMA_LEASE;
use crate::meta_policy::{MetaReadPolicy, MetaReadTier};
use crate::min_start_ts::gc_max_wait_time_secs;
use crate::privilege::{
    SystableLoadError, load_mysql_table_infos_filtered, scan_table_records, table_has_any_record,
};
use crate::upgrade_guard::{
    BootstrapSource, SystableSource, UpgradeGuard, classify_systable_error,
    extract_core_systable_from_error,
};

/// Timeout of connecting to etcd and of creating the watch.
#[cfg(feature = "etcd")]
const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(5);
/// The longest wait between two attempts to watch etcd.
#[cfg(feature = "etcd")]
const MAX_WATCH_BACKOFF: Duration = Duration::from_secs(30);

/// Async `fetchTableValues` executed directly on `ControlRuntime`.
type Fetch = Box<dyn FnMut() -> BoxFuture<'static, Result<HashMap<String, String>, Error>> + Send>;

/// Cluster metadata state read at the same TSO as `mysql.global_variables`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct MdlClusterState {
    /// Persisted meta `mMetaDataLock` value (`Some(true)` for `"1"`, `Some(false)` for `"0"`,
    /// `None` when absent/empty), matching Go `meta.Mutator.GetMetadataLock` /
    /// `session.InitMDLVariable`.
    meta_mdl: Option<bool>,
    /// Whether `mysql.tidb_ddl_job` currently has at least one row (Go `ddl.SwitchMDL`:
    /// `select 1 from mysql.tidb_ddl_job`).
    has_running_ddl_jobs: bool,
    /// Persisted meta `mSchemaCacheSize` value (`Some(bytes)` when present, `None` when
    /// absent/empty), matching Go `meta.Reader.GetSchemaCacheSize` / `session.InitSchemaCacheSize`
    /// read-only startup fallback.
    meta_schema_cache_size: Option<u64>,
}

/// The sysvar cache of `mysql.global_variables` and the loop that keeps it in step with the
/// cluster. Dropping the last handle (or [`SysVarSync::shutdown`]) ends the loop and the
/// watch.
#[derive(Clone)]
pub struct SysVarSync {
    inner: Arc<Inner>,
}

/// Optional hook invoked right after each successful `SysVarCache::rebuild` (used by
/// `--protocol-engine=server` for one-shot startup TLS `ClientAuth` catch-up when the initial
/// sysvar load timed out).
pub type OnRebuildCallback = Arc<dyn Fn(&SysVarCache) + Send + Sync>;

struct Inner {
    cache: Arc<SysVarCache>,
    /// Cached key-value rows of `mysql.tidb` (`tidb_gc_*` variables).
    tidb_table: Arc<RwLock<HashMap<String, String>>>,
    /// Becomes `true` once `mysql.global_variables` has been loaded and read-only globals synced
    /// at least once.
    loaded: Arc<AtomicBool>,
    /// Becomes `true` after the very first rebuild attempt finishes (success or failure).
    first_attempt_done: Arc<AtomicBool>,
    /// Wakes `wait_initial_load` when `first_attempt_done` transitions to `true`.
    first_attempt_notify: Arc<tokio::sync::Notify>,
    /// Optional callback invoked after every successful rebuild.
    on_rebuild: Arc<Mutex<Option<OnRebuildCallback>>>,
    /// Wakes the loop (watch events come from the watch task's clone; `Exit` from here).
    events: Mutex<UnboundedSender<LoopEvent>>,
    /// Stops both the main loop and watch tasks.
    stop: tokio::sync::watch::Sender<bool>,
    /// Main loop task running on `ControlRuntime` (`tidb-rs-ctrl`).
    #[cfg_attr(not(test), allow(dead_code))]
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Inner {
    // glue: Go's do.exit for LoadSysVarCacheLoop (the domain's Close)
    fn drop(&mut self) {
        let _ = self.events.lock().send(LoopEvent::Exit);
        self.stop.send_replace(true);
    }
}

impl SysVarSync {
    /// Starts the loop directly on `ctrl_handle` (`ControlRuntime`, `tidb-rs-ctrl`) with optional
    /// D06.5 Part 2d [`UpgradeGuard`], and with PD endpoints watches `/tidb/sysvars` explicitly on
    /// `ctrl_handle`. Returns at once; the first rebuild runs asynchronously on `ctrl_handle`.
    // glue: the read-only node's start of Domain.LoadSysVarCacheLoop (D06.5 spec §8.1, ControlRuntime isolated)
    pub fn start_with_guard(
        store: Arc<dyn Storage>,
        pd_endpoints: Vec<String>,
        ctrl_handle: tokio::runtime::Handle,
        upgrade_guard: Option<Arc<UpgradeGuard>>,
    ) -> SysVarSync {
        let tidb_table = Arc::new(RwLock::new(HashMap::new()));
        let tidb_writer = Arc::clone(&tidb_table);
        let mdl_state = Arc::new(Mutex::new(MdlClusterState::default()));
        let mdl_writer = Arc::clone(&mdl_state);
        let policy = MetaReadPolicy::default();
        let (stop, _) = tokio::sync::watch::channel(false);
        let fetch_stop = stop.clone();
        let fetch: Fetch = Box::new(move || {
            let store = Arc::clone(&store);
            let tidb_writer = Arc::clone(&tidb_writer);
            let mdl_writer = Arc::clone(&mdl_writer);
            let policy = policy.clone();
            let mut stop_rx = fetch_stop.subscribe();
            Box::pin(async move {
                let (globals, tidb, mdl) = fetch_cluster_sysvar_state(
                    store.as_ref(),
                    &policy,
                    DEFAULT_SCHEMA_LEASE,
                    Some(&mut stop_rx),
                )
                .await?;
                *tidb_writer.write() = tidb;
                *mdl_writer.lock() = mdl;
                Ok(globals)
            })
        });
        let (sync, events) = Self::start_with_tables_and_guard(
            fetch,
            tidb_table,
            mdl_state,
            SYS_VAR_CACHE_PERIOD,
            &ctrl_handle,
            stop,
            upgrade_guard,
        );
        #[cfg(feature = "etcd")]
        if !pd_endpoints.is_empty() {
            let stop = sync.inner.stop.subscribe();
            ctrl_handle.spawn(watch_loop(pd_endpoints, events, stop));
        }
        #[cfg(not(feature = "etcd"))]
        let _ = (&pd_endpoints, &events);
        tidb_base::log_info!("sysvar cache loader started (mysql.global_variables)");
        sync
    }

    /// The async loop over `fetch`, waking every `period` without an event; returns the handle
    /// and a sender of loop events.
    // glue: the loop's ControlRuntime task and its event channel (D06.5 spec §8.1)
    #[cfg(test)]
    fn start_with(
        fetch: Fetch,
        ctrl_handle: &tokio::runtime::Handle,
        period: Duration,
    ) -> (SysVarSync, UnboundedSender<LoopEvent>) {
        let (stop, _) = tokio::sync::watch::channel(false);
        Self::start_with_tables_and_guard(
            fetch,
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(Mutex::new(MdlClusterState::default())),
            period,
            ctrl_handle,
            stop,
            None,
        )
    }

    // glue: parameterized SysVarSync startup helper for production and tests
    fn start_with_tables_and_guard(
        fetch: Fetch,
        tidb_table: Arc<RwLock<HashMap<String, String>>>,
        mdl_state: Arc<Mutex<MdlClusterState>>,
        period: Duration,
        ctrl_handle: &tokio::runtime::Handle,
        stop: tokio::sync::watch::Sender<bool>,
        upgrade_guard: Option<Arc<UpgradeGuard>>,
    ) -> (SysVarSync, UnboundedSender<LoopEvent>) {
        let cache = Arc::new(SysVarCache::new());
        let loaded = Arc::new(AtomicBool::new(false));
        let first_attempt_done = Arc::new(AtomicBool::new(false));
        let first_attempt_notify = Arc::new(tokio::sync::Notify::new());
        let on_rebuild: Arc<Mutex<Option<OnRebuildCallback>>> = Arc::new(Mutex::new(None));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let loop_cache = Arc::clone(&cache);
        let loop_tidb_table = Arc::clone(&tidb_table);
        let loop_loaded = Arc::clone(&loaded);
        let loop_first_done = Arc::clone(&first_attempt_done);
        let loop_first_notify = Arc::clone(&first_attempt_notify);
        let loop_on_rebuild = Arc::clone(&on_rebuild);
        let stop_rx = stop.subscribe();
        let task = ctrl_handle.spawn(async move {
            run_async(
                loop_cache,
                fetch,
                loop_tidb_table,
                mdl_state,
                rx,
                stop_rx,
                period,
                loop_loaded,
                loop_first_done,
                loop_first_notify,
                loop_on_rebuild,
                upgrade_guard,
            )
            .await
        });
        let sync = SysVarSync {
            inner: Arc::new(Inner {
                cache,
                tidb_table,
                loaded,
                first_attempt_done,
                first_attempt_notify,
                on_rebuild,
                events: Mutex::new(tx.clone()),
                stop,
                task: Mutex::new(Some(task)),
            }),
        };
        (sync, tx)
    }

    /// The cache every new session reads its global values from.
    // glue: shared SysVarCache accessor
    pub fn cache(&self) -> &Arc<SysVarCache> {
        &self.inner.cache
    }

    /// Shared readiness flag that becomes `true` after the first successful sysvar cache rebuild
    /// and read-only global atomic sync (including `require_secure_transport`).
    // glue: shared readiness AtomicBool handle
    pub fn loaded_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.inner.loaded)
    }

    /// Returns `true` once `mysql.global_variables` has been loaded and synced at least once.
    // glue: check whether initial sysvar load succeeded
    pub fn is_loaded(&self) -> bool {
        self.inner.loaded.load(Ordering::SeqCst)
    }

    /// Waits up to `timeout` for the very first rebuild attempt to complete (success or failure),
    /// so startup TLS loading sees persisted `require_secure_transport` on a healthy cluster.
    // glue: bounded startup barrier for initial mysql.global_variables load
    pub async fn wait_initial_load(&self, timeout: Duration) {
        if self.inner.first_attempt_done.load(Ordering::Acquire) {
            return;
        }
        let notified = self.inner.first_attempt_notify.notified();
        if self.inner.first_attempt_done.load(Ordering::Acquire) {
            return;
        }
        let _ = tokio::time::timeout(timeout, notified).await;
    }

    /// Installs a callback invoked synchronously after every successful `SysVarCache::rebuild`.
    // glue: install post-rebuild observer callback
    pub fn set_on_rebuild(&self, cb: OnRebuildCallback) {
        *self.inner.on_rebuild.lock() = Some(cb);
    }

    /// Shared snapshot of `mysql.tidb` (`tidb_gc_*`), updated alongside `cache`.
    // glue: shared mysql.tidb snapshot accessor
    pub fn tidb_table(&self) -> Arc<RwLock<HashMap<String, String>>> {
        Arc::clone(&self.inner.tidb_table)
    }

    /// Ends the loop and the watch (also done when the last handle is dropped).
    // glue: stops SysVarSync background loop and watch tasks
    pub fn shutdown(&self) {
        let _ = self.inner.events.lock().send(LoopEvent::Exit);
        self.inner.stop.send_replace(true);
    }
}

// glue: watch receiver helper awaiting shutdown signal
async fn wait_stop_true(rx: &mut tokio::sync::watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

/// Async sysvar refresh task running directly on `ControlRuntime` (`Domain.LoadSysVarCacheLoop`):
/// rebuilds at startup, on every etcd `/tidb/sysvars` watch event, and every 30 s until
/// shutdown.
// glue: async ControlRuntime loop replacing standalone sysvar-cache OS thread
#[allow(clippy::too_many_arguments)]
async fn run_async(
    cache: Arc<SysVarCache>,
    mut fetch: Fetch,
    tidb_table: Arc<RwLock<HashMap<String, String>>>,
    mdl_state: Arc<Mutex<MdlClusterState>>,
    mut rx: UnboundedReceiver<LoopEvent>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
    period: Duration,
    loaded: Arc<AtomicBool>,
    first_attempt_done: Arc<AtomicBool>,
    first_attempt_notify: Arc<tokio::sync::Notify>,
    on_rebuild: Arc<Mutex<Option<OnRebuildCallback>>>,
    upgrade_guard: Option<Arc<UpgradeGuard>>,
) {
    let mut built = false;
    tidb_metrics::sysvar_cache_loaded(false);
    let signal_first_attempt = || {
        if !first_attempt_done.swap(true, Ordering::AcqRel) {
            first_attempt_notify.notify_waiters();
        }
    };
    let mut rebuild = async || {
        let is_initial = !built;
        let mut rows = match fetch().await {
            Ok(rows) => rows,
            Err(e) => {
                if let Some(guard) = upgrade_guard.as_deref() {
                    let msg = bare_msg(&e);
                    let tbl_opt = extract_core_systable_from_error(&msg);
                    if let Some(tbl_name) = tbl_opt
                        && let Some(sys_err) = classify_systable_error("mysql", tbl_name, &e)
                    {
                        guard.trigger_systable_refusal_error(
                            SystableSource::SysVar,
                            Some(tbl_name),
                            0,
                            0,
                            &sys_err,
                        );
                    }
                }
                signal_first_attempt();
                return Err(e);
            }
        };
        let mdl_snapshot = *mdl_state.lock();
        let desired_mdl = rows.get("tidb_enable_metadata_lock").map_or(
            tidb_sessionctx::variable::tidb_defs::DefTiDBEnableMDL,
            |v| tidb_sessionctx::variable::varsutil::tidb_opt_on(v),
        );
        let effective_mdl = sync_enable_mdl(is_initial, desired_mdl, mdl_snapshot);
        rows.insert(
            "tidb_enable_metadata_lock".to_owned(),
            tidb_sessionctx::variable::varsutil::bool_to_on_off(effective_mdl).to_owned(),
        );
        let mut once = Some(rows);
        let res = cache.rebuild(None, &mut || {
            Ok(once.take().expect("SysVarCache::rebuild calls fetch once"))
        });
        if let Err(e) = res {
            signal_first_attempt();
            return Err(e);
        }
        if let Some(guard) = upgrade_guard.as_deref() {
            if let Some(ver) = tidb_table.read().get("tidb_server_version").cloned() {
                guard.observe_bootstrap_version_for(BootstrapSource::SysVarLoader, &ver);
            }
            guard.clear_systable_refusal(SystableSource::SysVar);
        }
        // Read-only startup fallback for `tidb_schema_cache_size` (Go `LoadSchemaCacheSize`):
        // seed from persisted TiKV meta `mSchemaCacheSize` once before the initial sync. When
        // `mysql.global_variables` has an invalid value, `SetGlobal` rejects it and preserves
        // this seeded value across subsequent rebuilds; when the row is absent, `SysVarCache`
        // fills the Go default (`512MB`, `sysvar_cache.go:124`) and applies it normally.
        if is_initial && let Some(meta_size) = mdl_snapshot.meta_schema_cache_size {
            tidb_sessionctx::variable::tidb_vars::SchemaCacheSize
                .store(meta_size, Ordering::SeqCst);
            if let Some(cb) = tidb_sessionctx::variable::hook_state::ChangeSchemaCacheSize
                .read()
                .clone()
            {
                let _ = cb(meta_size);
            }
        }
        // Sync the read-only global atomics (memory/OOM/log, binary plan) AND `require_secure_transport`
        // without running write/DDL/PD hooks.
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| {
            cache.global_var(name).ok()
        });
        let gc_max_wait_secs = gc_max_wait_time_secs(Some(&cache));
        tidb_sessionctx::variable::tidb_vars::GCMaxWaitTime
            .store(gc_max_wait_secs, Ordering::SeqCst);
        let require_tls = cache
            .global_var("require_secure_transport")
            .ok()
            .is_some_and(|v| tidb_sessionctx::variable::varsutil::tidb_opt_on(&v));
        tidb_sessionctx::variable::hook_state::RequireSecureTransport
            .store(require_tls, Ordering::SeqCst);
        let super_read_only = cache
            .global_var(tidb_sessionctx::variable::names::TiDBSuperReadOnly)
            .ok()
            .is_some_and(|v| tidb_sessionctx::variable::varsutil::tidb_opt_on(&v));
        tidb_sessionctx::variable::tidb_vars::VarTiDBSuperReadOnly
            .store(super_read_only, Ordering::SeqCst);
        let restricted_read_only = cache
            .global_var(tidb_sessionctx::variable::names::TiDBRestrictedReadOnly)
            .ok()
            .is_some_and(|v| tidb_sessionctx::variable::varsutil::tidb_opt_on(&v));
        tidb_sessionctx::variable::tidb_vars::RestrictedReadOnly
            .store(restricted_read_only, Ordering::SeqCst);
        let tso_interval_ms = cache
            .global_var("tidb_low_resolution_tso_update_interval")
            .ok()
            .map(|v| {
                tidb_sessionctx::variable::varsutil::tidb_opt_int64(
                    &v,
                    tidb_sessionctx::variable::tidb_defs::DefTiDBLowResolutionTSOUpdateInterval,
                )
                .clamp(10, 60_000) as u32
            })
            .unwrap_or(
                tidb_sessionctx::variable::tidb_defs::DefTiDBLowResolutionTSOUpdateInterval as u32,
            );
        let prev_tso_ms = tidb_sessionctx::variable::tidb_vars::LowResolutionTSOUpdateInterval
            .swap(tso_interval_ms, Ordering::SeqCst);
        if is_initial || prev_tso_ms != tso_interval_ms {
            let cb = tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval
                .read()
                .clone();
            if let Some(cb) = cb
                && let Err(err) = cb(Duration::from_millis(u64::from(tso_interval_ms)))
            {
                tidb_base::log_warn!(
                    "failed to apply tidb_low_resolution_tso_update_interval",
                    "interval_ms" => tso_interval_ms,
                    "error" => &err,
                );
            }
        }
        // Publish `loaded = true` BEFORE checking `on_rebuild` so a caller that installs
        // `set_on_rebuild` and then checks `is_loaded()` cannot miss the first load.
        loaded.store(true, Ordering::SeqCst);
        let cb = on_rebuild.lock().as_ref().map(Arc::clone);
        if let Some(cb) = cb {
            cb(&cache);
        }
        signal_first_attempt();
        if !std::mem::replace(&mut built, true) {
            tidb_metrics::sysvar_cache_loaded(true);
            tidb_base::log_info!("global variables loaded from mysql.global_variables");
        }
        Ok(())
    };

    let next_event = async |rx: &mut UnboundedReceiver<LoopEvent>,
                            stop_rx: &mut tokio::sync::watch::Receiver<bool>| {
        if *stop_rx.borrow() {
            return LoopEvent::Exit;
        }
        let event = tokio::select! {
            biased;
            _ = wait_stop_true(stop_rx) => LoopEvent::Exit,
            ev = rx.recv() => ev.unwrap_or(LoopEvent::Exit),
            _ = tokio::time::sleep(period) => LoopEvent::Tick,
        };
        if matches!(event, LoopEvent::Watch | LoopEvent::Tick) {
            tidb_base::log_debug!("Rebuilding sysvar cache from etcd watch event.");
        }
        event
    };

    let mut warned = false;
    loop {
        // Go `LoadSysVarCacheLoop` (`domain.go:2036`): initial rebuild does not increment
        // `LoadSysVarCacheCounter`; only watch/tick reloads inside the loop (`domain.go:2086`) do.
        let res = rebuild().await;
        match res {
            Ok(()) => break,
            Err(e) => {
                // Logged once, not at every retry (maintainer decision on #521).
                if !std::mem::replace(&mut warned, true) {
                    tidb_base::log_warn!(
                        "loading the global variables from mysql.global_variables failed; retrying, new-stack sessions stay on the PoC until it succeeds",
                        "error" => &e,
                    );
                }
                if next_event(&mut rx, &mut stop_rx).await == LoopEvent::Exit {
                    tidb_base::log_info!("LoadSysVarCacheLoop exited.");
                    return;
                }
            }
        }
    }

    let mut count: u64 = 0;
    loop {
        match next_event(&mut rx, &mut stop_rx).await {
            LoopEvent::Exit => break,
            LoopEvent::WatchClosed => {
                count += 1;
                if count > 10 {
                    let cancelled = tokio::select! {
                        biased;
                        _ = wait_stop_true(&mut stop_rx) => true,
                        _ = tokio::time::sleep(Duration::from_secs(count)) => false,
                    };
                    if cancelled {
                        break;
                    }
                }
                if let Err(e) = rebuild().await {
                    tidb_base::log_warn!("LoadSysVarCacheLoop failed", "error" => &e);
                }
                continue;
            }
            LoopEvent::Watch | LoopEvent::Tick => {}
        }
        count = 0;
        let res = rebuild().await;
        tidb_metrics::load_sysvar_cache_inc(res.is_ok());
        if let Err(e) = res {
            tidb_base::log_warn!("LoadSysVarCacheLoop failed", "error" => &e);
        }
    }
    tidb_base::log_info!("LoadSysVarCacheLoop exited.");
}

/// Syncs `tidb_enable_metadata_lock` into `EnableMDL`, matching Go's `InitMDLVariable`
/// (`pkg/session/session.go:3573-3596`) and `SwitchMDL` (`pkg/ddl/ddl.go:1209-1252`).
// glue: Go's InitMDLVariable (pkg/session/session.go:3573-3596) + ddl.SwitchMDL (pkg/ddl/ddl.go:1209-1252) read-only guard
fn sync_enable_mdl(is_initial: bool, desired_mdl: bool, mdl_state: MdlClusterState) -> bool {
    use tidb_sessionctx::variable::{tidb_defs::DefTiDBEnableMDL, tidb_vars::EnableMDL};

    if is_initial {
        let init_mdl = mdl_state.meta_mdl.unwrap_or(DefTiDBEnableMDL);
        EnableMDL.store(init_mdl, Ordering::SeqCst);
    }

    let current_mdl = EnableMDL.load(Ordering::SeqCst);
    if current_mdl == desired_mdl {
        return current_mdl;
    }

    if mdl_state.has_running_ddl_jobs {
        let err = tidb_base::errors::new("please wait for all jobs done");
        tidb_base::log_error!(
            "load global variable tidb_enable_metadata_lock error",
            "error" => &err,
        );
        return current_mdl;
    }

    EnableMDL.store(desired_mdl, Ordering::SeqCst);
    tidb_base::log_info!(
        "switch metadata lock feature",
        "category" => "ddl",
        "enable" => desired_mdl,
    );
    desired_mdl
}

// glue: tag sysvar row decode errors with mysql.<table> name
fn tag_sysvar_decode_error(table: &str, err: Error) -> Error {
    let mut msg = err.to_string();
    if table != "global_variables" {
        msg = msg.replace("mysql.global_variables", &format!("mysql.{table}"));
    }
    if msg.contains(&format!("mysql.{table}")) {
        tidb_base::errors::new(msg)
    } else {
        tidb_base::errors::new(format!("decode row of mysql.{table}: {msg}"))
    }
}

/// The rows of `mysql.tidb` (variable name to value, a NULL value read as "") at a fresh TSO,
/// for the server start. A read that fails for a transient reason, such as one stalled TiKV, is
/// retried so that it does not end the start.
// glue: the scan behind BootstrapSession's mysql.tidb reads
pub async fn load_mysql_tidb(store: &dyn Storage) -> Result<HashMap<String, String>, Error> {
    load_mysql_tidb_with_policy(store, &MetaReadPolicy::default(), DEFAULT_SCHEMA_LEASE).await
}

// glue: load_mysql_tidb under the given retry policy
async fn load_mysql_tidb_with_policy(
    store: &dyn Storage,
    policy: &MetaReadPolicy,
    schema_lease: Duration,
) -> Result<HashMap<String, String>, Error> {
    let source = tidb_kv::option::InternalTxnSysVar;
    policy
        .retry_budgeted(
            schema_lease,
            None,
            SystableLoadError::is_retryable,
            || async {
                let ver = store
                    .current_version(GlobalTxnScope)
                    .await
                    .map_err(SystableLoadError::Retryable)?;
                let tables =
                    load_mysql_table_infos_filtered(store, ver, &["tidb"], policy, source).await?;
                let Some(tbl) = tables.get("tidb") else {
                    return Err(SystableLoadError::NonRetryable(tidb_base::errors::new(
                        "mysql.tidb not found in the cluster's metadata",
                    )));
                };
                let rows = scan_table_records(store, ver, tbl.id, policy, source)
                    .await
                    .map_err(SystableLoadError::Retryable)?;
                decode_global_variables(tbl, &rows).map_err(|e| {
                    SystableLoadError::NonRetryable(tag_sysvar_decode_error("tidb", e))
                })
            },
        )
        .await
        .map_err(SystableLoadError::into_error)
}

/// Scans `mysql.global_variables`, `mysql.tidb` (`tidb_gc_*`), the meta `mMetaDataLock` key,
/// and checks whether `mysql.tidb_ddl_job` has any running DDL jobs — all at a single fresh TSO,
/// tagged with `PriorityHigh`, internal `RequestSource`, tiered read timeouts, and bounded retry
/// inside `schema_lease`.
// glue: the scan behind Domain.fetchTableValues, mysql.tidb reads, InitMDLVariable meta read, and SwitchMDL job check
async fn fetch_cluster_sysvar_state(
    store: &dyn Storage,
    policy: &MetaReadPolicy,
    schema_lease: Duration,
    exit_rx: Option<&mut tokio::sync::watch::Receiver<bool>>,
) -> Result<
    (
        HashMap<String, String>,
        HashMap<String, String>,
        MdlClusterState,
    ),
    Error,
> {
    policy
        .retry_budgeted(
            schema_lease,
            exit_rx,
            SystableLoadError::is_retryable,
            || async {
                let ver = store
                    .current_version(GlobalTxnScope)
                    .await
                    .map_err(SystableLoadError::Retryable)?;
                let tables = load_mysql_table_infos_filtered(
                    store,
                    ver,
                    &["global_variables", "tidb", "tidb_ddl_job"],
                    policy,
                    tidb_kv::option::InternalTxnSysVar,
                )
                .await?;
                let Some(tbl) = tables.get("global_variables") else {
                    return Err(SystableLoadError::NonRetryable(tidb_base::errors::new(
                        "mysql.global_variables not found in the cluster's metadata",
                    )));
                };
                let gv_rows = scan_table_records(
                    store,
                    ver,
                    tbl.id,
                    policy,
                    tidb_kv::option::InternalTxnSysVar,
                )
                .await
                .map_err(SystableLoadError::Retryable)?;
                let globals = decode_global_variables(tbl, &gv_rows).map_err(|e| {
                    SystableLoadError::NonRetryable(tag_sysvar_decode_error("global_variables", e))
                })?;
                let tidb = match tables.get("tidb") {
                    Some(tidb_tbl) => {
                        let tidb_rows = scan_table_records(
                            store,
                            ver,
                            tidb_tbl.id,
                            policy,
                            tidb_kv::option::InternalTxnSysVar,
                        )
                        .await
                        .map_err(SystableLoadError::Retryable)?;
                        decode_global_variables(tidb_tbl, &tidb_rows).map_err(|e| {
                            SystableLoadError::NonRetryable(tag_sysvar_decode_error("tidb", e))
                        })?
                    }
                    None => HashMap::new(),
                };
                let mdl_snap = store.get_snapshot(ver);
                policy.apply_snapshot_options(
                    mdl_snap.as_ref(),
                    MetaReadTier::Probe,
                    tidb_kv::option::InternalTxnMeta,
                );
                let meta_reader = meta::new_reader(mdl_snap);
                let (mdl_enabled, mdl_is_null, mdl_err) = meta_reader.get_metadata_lock().await;
                mdl_err.map_err(SystableLoadError::Retryable)?;
                let meta_mdl = (!mdl_is_null).then_some(mdl_enabled);
                let (meta_scs_val, meta_scs_is_null, meta_scs_err) =
                    meta_reader.get_schema_cache_size().await;
                let meta_schema_cache_size = match meta_scs_err {
                    Ok(()) => (!meta_scs_is_null).then_some(meta_scs_val),
                    Err(err) => {
                        tidb_base::log_warn!(
                            "failed to read mSchemaCacheSize from TiKV meta; ignoring fallback",
                            "error" => &err,
                        );
                        None
                    }
                };
                let has_running_ddl_jobs = match tables.get("tidb_ddl_job") {
                    Some(job_tbl) => table_has_any_record(
                        store,
                        ver,
                        job_tbl.id,
                        policy,
                        tidb_kv::option::InternalTxnSysVar,
                    )
                    .await
                    .map_err(SystableLoadError::Retryable)?,
                    None => false,
                };
                Ok((
                    globals,
                    tidb,
                    MdlClusterState {
                        meta_mdl,
                        has_running_ddl_jobs,
                        meta_schema_cache_size,
                    },
                ))
            },
        )
        .await
        .map_err(SystableLoadError::into_error)
}

/// The etcd watch of `/tidb/sysvars` (Go: `do.etcdClient.Watch(ctx, sysVarCacheKey)`).
// glue: the etcd I/O of Domain.LoadSysVarCacheLoop
#[cfg(feature = "etcd")]
async fn watch_loop(
    pd_endpoints: Vec<String>,
    events: UnboundedSender<LoopEvent>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let mut backoff = Duration::from_secs(1);
    while !*stop.borrow() {
        match watch_once(&pd_endpoints, &events, &mut stop, &mut backoff).await {
            Ok(WatchEnd::Stop) => return,
            Ok(WatchEnd::Closed) => {
                tidb_base::log_warn!("LoadSysVarCacheLoop loop watch channel closed");
                if events.send(LoopEvent::WatchClosed).is_err() {
                    return;
                }
            }
            Err(e) => {
                let err_str = e.to_string();
                tidb_base::log_warn!(
                    "sysvar cache etcd watch failed; retrying with backoff",
                    "error" => err_str.as_str(),
                    "retry_in_secs" => backoff.as_secs(),
                );
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = stop.changed() => return,
        }
        backoff = (backoff * 2).min(MAX_WATCH_BACKOFF);
    }
}

/// How an established watch ended.
#[cfg(feature = "etcd")]
enum WatchEnd {
    /// The loader stops.
    Stop,
    /// The watch stream ended, was canceled or failed.
    Closed,
}

/// One watch: connect, watch the key, forward its events until it ends.
// glue: one etcd watch stream of Domain.LoadSysVarCacheLoop
#[cfg(feature = "etcd")]
async fn watch_once(
    pd_endpoints: &[String],
    events: &UnboundedSender<LoopEvent>,
    stop: &mut tokio::sync::watch::Receiver<bool>,
    backoff: &mut Duration,
) -> Result<WatchEnd, Error> {
    let mut etcd =
        tidb_store::etcd::connect_etcd_with_global_config(pd_endpoints, ETCD_OP_TIMEOUT, None)
            .await?;
    let (_watcher, mut stream) =
        tokio::time::timeout(ETCD_OP_TIMEOUT, etcd.watch(SYS_VAR_CACHE_KEY, None))
            .await
            .map_err(|_| tidb_base::errors::new("etcd request timed out"))?
            .map_err(|e| tidb_base::errors::new(format!("etcd: {e}")))?;
    *backoff = Duration::from_secs(1);
    loop {
        let msg = tokio::select! {
            m = stream.message() => m,
            _ = stop.changed() => return Ok(WatchEnd::Stop),
        };
        match msg {
            Ok(Some(msg)) if msg.canceled() => return Ok(WatchEnd::Closed),
            Ok(Some(msg)) => {
                if msg.events().is_empty() {
                    continue;
                }
                if events.send(LoopEvent::Watch).is_err() {
                    return Ok(WatchEnd::Stop);
                }
            }
            Ok(None) | Err(_) => return Ok(WatchEnd::Closed),
        }
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use tidb_infoschema::structure::new_structure;
    use tidb_kv::context::Context;
    use tidb_kv::error::ErrNotExist;
    use tidb_kv::key::Key;
    use tidb_kv::kv::{
        BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
        OptionValue, PriorityHigh, Retriever, Snapshot, Storage, Transaction, TxnOption,
        ValueEntry, new_value_entry,
    };
    use tidb_kv::option::{
        InternalTxnMeta, InternalTxnSysVar, Priority, RequestSourceInternal, RequestSourceType,
        TiKVClientReadTimeout,
    };
    use tidb_kv::version::{Version, new_version};

    use super::*;

    fn read_unknown_metadata_gauge(kind: &str) -> i64 {
        let prefix = format!("tidbrs_unknown_metadata{{kind=\"{kind}\"}} ");
        let text = tidb_metrics::gather_text();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix(&prefix)
                && let Ok(val) = rest.trim().parse::<i64>()
            {
                return val;
            }
        }
        0
    }

    fn table(sql_mode: &str) -> HashMap<String, String> {
        [("sql_mode".to_owned(), sql_mode.to_owned())].into()
    }

    fn sync_fetch(
        mut f: impl FnMut() -> Result<HashMap<String, String>, Error> + Send + 'static,
    ) -> Fetch {
        Box::new(move || {
            let res = f();
            Box::pin(async move { res })
        })
    }

    fn eventually_on(rt: &tokio::runtime::Runtime, f: impl Fn() -> bool) {
        for _ in 0..6000 {
            if f() {
                return;
            }
            rt.block_on(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
            });
        }
        panic!("condition not reached");
    }

    fn eventually_ctrl(f: impl Fn() -> bool) {
        for _ in 0..6000 {
            if f() {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        panic!("condition not reached");
    }

    fn stop_and_join(rt: &tokio::runtime::Runtime, sync: SysVarSync) {
        let task = sync.inner.task.lock().take();
        drop(sync);
        if let Some(task) = task {
            rt.block_on(task).unwrap();
        }
    }

    #[test]
    fn failed_first_load_is_retried_and_the_cache_stays_unbuilt_meanwhile() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&calls);
        let fetch = sync_fetch(move || {
            if c.fetch_add(1, SeqCst) == 0 {
                Err(tidb_base::errors::new("TiKV unreachable"))
            } else {
                Ok(table("ANSI_QUOTES"))
            }
        });
        let (sync, events) = SysVarSync::start_with(fetch, rt.handle(), Duration::from_secs(3600));
        eventually_on(&rt, || calls.load(SeqCst) >= 1);
        assert!(sync.cache().needs_rebuild());
        events.send(LoopEvent::Tick).unwrap();
        eventually_on(&rt, || !sync.cache().needs_rebuild());
        assert_eq!(sync.cache().global_var("sql_mode").unwrap(), "ANSI_QUOTES");
        stop_and_join(&rt, sync);
    }

    #[test]
    fn watch_events_and_the_timer_rebuild_and_drop_ends_the_loop() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let value = Arc::new(Mutex::new(Ok::<_, String>("".to_owned())));
        let v = Arc::clone(&value);
        let calls = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&calls);
        let fetch = sync_fetch(move || {
            c.fetch_add(1, SeqCst);
            match &*v.lock() {
                Ok(m) => Ok(table(m)),
                Err(e) => Err(tidb_base::errors::new(e.clone())),
            }
        });
        let (sync, events) = SysVarSync::start_with(fetch, rt.handle(), Duration::from_secs(3600));
        eventually_on(&rt, || !sync.cache().needs_rebuild());
        let cache = Arc::clone(sync.cache());
        let sql_mode = || cache.global_var("sql_mode").unwrap();
        assert_eq!(sql_mode(), "");

        *value.lock() = Ok("PIPES_AS_CONCAT".to_owned());
        events.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || sql_mode() == "PIPES_AS_CONCAT");

        let before = calls.load(SeqCst);
        *value.lock() = Err("scan failed".to_owned());
        events.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || calls.load(SeqCst) > before);
        assert_eq!(sql_mode(), "PIPES_AS_CONCAT");

        *value.lock() = Ok("ANSI_QUOTES".to_owned());
        events.send(LoopEvent::WatchClosed).unwrap();
        eventually_on(&rt, || sql_mode() == "ANSI_QUOTES");

        let fetch = sync_fetch(|| Ok(table("REAL_AS_FLOAT")));
        let (timed, _tx) = SysVarSync::start_with(fetch, rt.handle(), Duration::from_millis(20));
        eventually_on(&rt, || !timed.cache().needs_rebuild());

        stop_and_join(&rt, timed);
        stop_and_join(&rt, sync);
    }

    #[test]
    fn rebuild_syncs_five_readonly_memory_globals() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let prev_limit = tidb_memory::tracker::ServerMemoryLimit.load(SeqCst);
        let prev_text = tidb_memory::tracker::ServerMemoryLimitOriginText.load_full();
        let prev_min = tidb_memory::tracker::ServerMemoryLimitSessMinSize.load(SeqCst);
        let prev_oom = tidb_sessionctx::variable::tidb_vars::OOMAction.load();
        let prev_tmp = tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.load(SeqCst);
        let prev_qlen = tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(SeqCst);

        let fetch = sync_fetch(|| {
            Ok(HashMap::from([
                ("tidb_server_memory_limit".to_owned(), "1GB".to_owned()),
                (
                    "tidb_server_memory_limit_sess_min_size".to_owned(),
                    "268435456".to_owned(),
                ),
                ("tidb_mem_oom_action".to_owned(), "LOG".to_owned()),
                (
                    "tidb_enable_tmp_storage_on_oom".to_owned(),
                    "OFF".to_owned(),
                ),
                ("tidb_query_log_max_len".to_owned(), "2048".to_owned()),
            ]))
        });
        let (sync, _tx) = SysVarSync::start_with(fetch, rt.handle(), Duration::from_secs(3600));
        eventually_on(&rt, || {
            !sync.cache().needs_rebuild()
                && tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(SeqCst) == 2048
        });

        assert_eq!(
            tidb_memory::tracker::ServerMemoryLimit.load(SeqCst),
            1 << 30
        );
        assert_eq!(
            tidb_memory::tracker::ServerMemoryLimitSessMinSize.load(SeqCst),
            268435456
        );
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::OOMAction.load(),
            "LOG"
        );
        assert!(!tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.load(SeqCst));
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(SeqCst),
            2048
        );

        stop_and_join(&rt, sync);

        tidb_memory::tracker::ServerMemoryLimit.store(prev_limit, SeqCst);
        tidb_memory::tracker::ServerMemoryLimitOriginText.store(prev_text);
        tidb_memory::tracker::ServerMemoryLimitSessMinSize.store(prev_min, SeqCst);
        tidb_sessionctx::variable::tidb_vars::OOMAction.store(prev_oom);
        tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.store(prev_tmp, SeqCst);
        tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.store(prev_qlen, SeqCst);
    }

    #[test]
    fn rebuild_syncs_max_prepared_stmt_count_atomic() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let prev = tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue.load(SeqCst);
        let value = Arc::new(Mutex::new(HashMap::from([(
            "max_prepared_stmt_count".to_owned(),
            "2".to_owned(),
        )])));
        let v = Arc::clone(&value);
        let fetch = sync_fetch(move || Ok(v.lock().clone()));
        let (sync, events) = SysVarSync::start_with(fetch, rt.handle(), Duration::from_secs(3600));
        eventually_on(&rt, || {
            !sync.cache().needs_rebuild()
                && tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue.load(SeqCst) == 2
        });
        assert_eq!(
            sync.cache().global_var("max_prepared_stmt_count").unwrap(),
            "2"
        );
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue.load(SeqCst),
            2
        );

        *value.lock() = HashMap::from([("max_prepared_stmt_count".to_owned(), "7".to_owned())]);
        events.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue.load(SeqCst) == 7
        });

        *value.lock() = HashMap::new();
        events.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue.load(SeqCst) == -1
        });

        stop_and_join(&rt, sync);
        tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue.store(prev, SeqCst);
    }

    #[test]
    fn sysvar_fetch_and_loop_run_directly_on_explicit_control_runtime() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();
        let ctrl_rt = tidb_runtime::ControlRuntime::new().unwrap();
        let ctrl_handle = ctrl_rt.handle();

        let observed_thread = Arc::new(Mutex::new(String::new()));
        let observed = Arc::clone(&observed_thread);
        let fetch: Fetch = Box::new(move || {
            let observed = Arc::clone(&observed);
            Box::pin(async move {
                *observed.lock() = std::thread::current().name().unwrap_or("").to_owned();
                Ok(table("STRICT_TRANS_TABLES"))
            })
        });
        let (sync, _tx) = SysVarSync::start_with(fetch, &ctrl_handle, Duration::from_secs(3600));
        eventually_ctrl(|| !sync.cache().needs_rebuild());
        assert_eq!(
            sync.cache().global_var("sql_mode").unwrap(),
            "STRICT_TRANS_TABLES"
        );
        assert_eq!(observed_thread.lock().as_str(), "tidb-rs-ctrl");

        let task = sync.inner.task.lock().take();
        drop(sync);
        if let Some(task) = task {
            ctrl_handle.block_on(task).unwrap();
        }
        ctrl_rt.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn syncs_enable_mdl_from_global_variables() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let val = Arc::new(Mutex::new(Some("OFF".to_owned())));
        let val_f = Arc::clone(&val);
        let fetch = sync_fetch(move || {
            let mut m = table("STRICT_TRANS_TABLES");
            if let Some(v) = val_f.lock().clone() {
                m.insert("tidb_enable_metadata_lock".to_owned(), v);
            }
            Ok(m)
        });
        let (sync, tx) = SysVarSync::start_with(fetch, rt.handle(), Duration::from_secs(3600));
        eventually_on(&rt, || {
            !sync.cache().needs_rebuild()
                && !tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst)
        });
        assert!(!tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        *val.lock() = Some("ON".to_owned());
        tx.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst)
        });
        assert!(tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(false, SeqCst);
        *val.lock() = None;
        tx.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst)
        });
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst),
            tidb_sessionctx::variable::tidb_defs::DefTiDBEnableMDL
        );

        stop_and_join(&rt, sync);
    }

    #[test]
    fn refuses_enable_mdl_switch_while_ddl_jobs_are_running() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        struct Fixture {
            sql_mode: String,
            mdl_var: String,
            mdl_state: MdlClusterState,
        }
        let fixture = Arc::new(Mutex::new(Fixture {
            sql_mode: "GEN1".to_owned(),
            mdl_var: "ON".to_owned(),
            mdl_state: MdlClusterState {
                meta_mdl: Some(true),
                has_running_ddl_jobs: false,
                ..Default::default()
            },
        }));
        let mdl_state = Arc::new(Mutex::new(MdlClusterState::default()));
        let mdl_writer = Arc::clone(&mdl_state);
        let fx = Arc::clone(&fixture);
        let fetch = sync_fetch(move || {
            let f = fx.lock();
            *mdl_writer.lock() = f.mdl_state;
            let mut m = table(&f.sql_mode);
            m.insert("tidb_enable_metadata_lock".to_owned(), f.mdl_var.clone());
            Ok(m)
        });
        let (stop, _) = tokio::sync::watch::channel(false);
        let (sync, tx) = SysVarSync::start_with_tables_and_guard(
            fetch,
            Arc::new(RwLock::new(HashMap::new())),
            mdl_state,
            Duration::from_secs(3600),
            rt.handle(),
            stop,
            None,
        );
        eventually_on(&rt, || {
            sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN1")
        });
        assert!(tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        // Remote switches MDL ON -> OFF while a DDL job is running: must refuse the switch.
        {
            let mut f = fixture.lock();
            f.sql_mode = "GEN2".to_owned();
            f.mdl_var = "OFF".to_owned();
            f.mdl_state = MdlClusterState {
                meta_mdl: Some(false),
                has_running_ddl_jobs: true,
                ..Default::default()
            };
        }
        tx.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN2")
        });
        assert!(
            tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst),
            "ON -> OFF must be refused while a DDL job is running"
        );
        assert_eq!(
            sync.cache()
                .global_var("tidb_enable_metadata_lock")
                .ok()
                .as_deref(),
            Some("ON"),
            "SysVarCache must keep reporting ON while ON -> OFF is refused"
        );

        // Once the DDL job finishes, the next rebuild switches EnableMDL to OFF.
        {
            let mut f = fixture.lock();
            f.sql_mode = "GEN3".to_owned();
            f.mdl_state.has_running_ddl_jobs = false;
        }
        tx.send(LoopEvent::Tick).unwrap();
        eventually_on(&rt, || {
            sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN3")
        });
        assert!(
            !tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst),
            "ON -> OFF must apply once DDL jobs finish"
        );
        assert_eq!(
            sync.cache()
                .global_var("tidb_enable_metadata_lock")
                .ok()
                .as_deref(),
            Some("OFF"),
            "SysVarCache must report OFF once ON -> OFF applies"
        );

        // Remote switches MDL OFF -> ON while a DDL job is running: must refuse the switch.
        {
            let mut f = fixture.lock();
            f.sql_mode = "GEN4".to_owned();
            f.mdl_var = "ON".to_owned();
            f.mdl_state = MdlClusterState {
                meta_mdl: Some(true),
                has_running_ddl_jobs: true,
                ..Default::default()
            };
        }
        tx.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN4")
        });
        assert!(
            !tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst),
            "OFF -> ON must be refused while a DDL job is running"
        );
        assert_eq!(
            sync.cache()
                .global_var("tidb_enable_metadata_lock")
                .ok()
                .as_deref(),
            Some("OFF"),
            "SysVarCache must keep reporting OFF while OFF -> ON is refused"
        );

        // Once the DDL job finishes, the next rebuild switches EnableMDL back to ON.
        {
            let mut f = fixture.lock();
            f.sql_mode = "GEN5".to_owned();
            f.mdl_state.has_running_ddl_jobs = false;
        }
        tx.send(LoopEvent::Tick).unwrap();
        eventually_on(&rt, || {
            sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN5")
        });
        assert!(
            tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst),
            "OFF -> ON must apply once DDL jobs finish"
        );
        assert_eq!(
            sync.cache()
                .global_var("tidb_enable_metadata_lock")
                .ok()
                .as_deref(),
            Some("ON"),
            "SysVarCache must report ON once OFF -> ON applies"
        );

        stop_and_join(&rt, sync);
    }

    #[test]
    fn initial_load_honors_meta_mdl_and_guards_mismatch_during_ddl() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();

        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
        sync_enable_mdl(
            true,
            false,
            MdlClusterState {
                meta_mdl: Some(false),
                has_running_ddl_jobs: true,
                ..Default::default()
            },
        );
        assert!(!tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        sync_enable_mdl(
            true,
            false,
            MdlClusterState {
                meta_mdl: Some(true),
                has_running_ddl_jobs: true,
                ..Default::default()
            },
        );
        assert!(tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        sync_enable_mdl(
            false,
            false,
            MdlClusterState {
                meta_mdl: Some(true),
                has_running_ddl_jobs: false,
                ..Default::default()
            },
        );
        assert!(!tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));
    }

    #[test]
    fn initial_load_falls_back_to_meta_schema_cache_size_when_global_var_invalid_or_missing() {
        use std::sync::atomic::Ordering::SeqCst;

        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();

        type SchemaCacheHook =
            Arc<dyn Fn(u64) -> Result<(), tidb_base::errors::Error> + Send + Sync>;
        struct Restore {
            prev_size: u64,
            prev_text: String,
            prev_hook: Option<SchemaCacheHook>,
        }
        impl Drop for Restore {
            fn drop(&mut self) {
                tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.store(self.prev_size, SeqCst);
                tidb_sessionctx::variable::tidb_vars::SchemaCacheSizeOriginText
                    .store(self.prev_text.clone());
                *tidb_sessionctx::variable::hook_state::ChangeSchemaCacheSize.write() =
                    self.prev_hook.take();
            }
        }
        let _restore = Restore {
            prev_size: tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.load(SeqCst),
            prev_text: tidb_sessionctx::variable::tidb_vars::SchemaCacheSizeOriginText.load(),
            prev_hook: tidb_sessionctx::variable::hook_state::ChangeSchemaCacheSize
                .read()
                .clone(),
        };

        let applied = Arc::new(Mutex::new(Vec::<u64>::new()));
        let applied_cb = Arc::clone(&applied);
        *tidb_sessionctx::variable::hook_state::ChangeSchemaCacheSize.write() =
            Some(Arc::new(move |sz| {
                applied_cb.lock().push(sz);
                Ok(())
            }));

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        // Case 1: `mysql.global_variables` carries an invalid `tidb_schema_cache_size` value
        // ("not_a_size"). Initial load must seed from TiKV meta `mSchemaCacheSize` (96 MiB)
        // and preserve it on both the initial load AND subsequent rebuilds (never reverting to
        // the compiled 512 MiB default).
        let mode1 = Arc::new(Mutex::new("INVALID_SCS_1".to_owned()));
        let mode1_r = Arc::clone(&mode1);
        let mdl_state = Arc::new(Mutex::new(MdlClusterState::default()));
        let mdl_writer = Arc::clone(&mdl_state);
        let fetch = sync_fetch(move || {
            *mdl_writer.lock() = MdlClusterState {
                meta_schema_cache_size: Some(96 << 20),
                ..Default::default()
            };
            let mut m = table(&mode1_r.lock());
            m.insert("tidb_schema_cache_size".to_owned(), "not_a_size".to_owned());
            Ok(m)
        });
        let (stop, _) = tokio::sync::watch::channel(false);
        let (sync, tx) = SysVarSync::start_with_tables_and_guard(
            fetch,
            Arc::new(RwLock::new(HashMap::new())),
            mdl_state,
            Duration::from_secs(3600),
            rt.handle(),
            stop,
            None,
        );
        eventually_on(&rt, || {
            sync.cache().global_var("sql_mode").ok().as_deref() == Some("INVALID_SCS_1")
        });
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.load(SeqCst),
            96 << 20,
            "invalid startup tidb_schema_cache_size must preserve persisted TiKV meta fallback"
        );
        assert!(
            applied.lock().contains(&(96 << 20)),
            "ChangeSchemaCacheSize callback must receive persisted TiKV meta fallback"
        );
        // Second rebuild with the same invalid value must keep preserving 96 MiB.
        *mode1.lock() = "INVALID_SCS_2".to_owned();
        tx.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            sync.cache().global_var("sql_mode").ok().as_deref() == Some("INVALID_SCS_2")
        });
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.load(SeqCst),
            96 << 20,
            "subsequent rebuild with invalid tidb_schema_cache_size must keep preserving meta fallback"
        );
        stop_and_join(&rt, sync);

        // Case 2: `mysql.global_variables` omits `tidb_schema_cache_size`, while TiKV meta
        // persists 80 MiB. Per Go `sysvar_cache.go:124`, an absent row uses the default (512 MiB)
        // on both the initial load and subsequent rebuilds.
        applied.lock().clear();
        let default_scs = tidb_sessionctx::variable::tidb_defs::DefTiDBSchemaCacheSize as u64;
        let mode2 = Arc::new(Mutex::new("MISSING_SCS_1".to_owned()));
        let mode2_r = Arc::clone(&mode2);
        let mdl_state2 = Arc::new(Mutex::new(MdlClusterState::default()));
        let mdl_writer2 = Arc::clone(&mdl_state2);
        let fetch2 = sync_fetch(move || {
            *mdl_writer2.lock() = MdlClusterState {
                meta_schema_cache_size: Some(80 << 20),
                ..Default::default()
            };
            Ok(table(&mode2_r.lock()))
        });
        let (stop2, _) = tokio::sync::watch::channel(false);
        let (sync2, tx2) = SysVarSync::start_with_tables_and_guard(
            fetch2,
            Arc::new(RwLock::new(HashMap::new())),
            mdl_state2,
            Duration::from_secs(3600),
            rt.handle(),
            stop2,
            None,
        );
        eventually_on(&rt, || {
            sync2.cache().global_var("sql_mode").ok().as_deref() == Some("MISSING_SCS_1")
        });
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.load(SeqCst),
            default_scs,
            "absent tidb_schema_cache_size row must use Go default (512 MiB) on initial load"
        );
        *mode2.lock() = "MISSING_SCS_2".to_owned();
        tx2.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            sync2.cache().global_var("sql_mode").ok().as_deref() == Some("MISSING_SCS_2")
        });
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.load(SeqCst),
            default_scs,
            "absent tidb_schema_cache_size row must remain at Go default on second rebuild"
        );
        stop_and_join(&rt, sync2);
    }

    #[test]
    fn sysvar_rebuild_syncs_require_secure_transport_and_fires_callback() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();
        let prev_rst = tidb_sessionctx::variable::hook_state::RequireSecureTransport
            .swap(false, Ordering::SeqCst);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let on_flag = Arc::new(AtomicBool::new(true));
        let on_flag_fetch = Arc::clone(&on_flag);
        let fetch = sync_fetch(move || {
            let mut m = HashMap::new();
            m.insert(
                "require_secure_transport".to_owned(),
                if on_flag_fetch.load(Ordering::SeqCst) {
                    "ON".to_owned()
                } else {
                    "OFF".to_owned()
                },
            );
            Ok(m)
        });
        let (sync, tx) = SysVarSync::start_with(fetch, rt.handle(), Duration::from_secs(3600));
        let cb_hits = Arc::new(AtomicUsize::new(0));
        let cb_hits_ref = Arc::clone(&cb_hits);
        sync.set_on_rebuild(Arc::new(move |_| {
            cb_hits_ref.fetch_add(1, Ordering::SeqCst);
        }));
        rt.block_on(sync.wait_initial_load(Duration::from_secs(2)));
        assert!(sync.loaded_flag().load(Ordering::Acquire));
        assert!(
            tidb_sessionctx::variable::hook_state::RequireSecureTransport.load(Ordering::SeqCst)
        );

        on_flag.store(false, Ordering::SeqCst);
        tx.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            !tidb_sessionctx::variable::hook_state::RequireSecureTransport.load(Ordering::SeqCst)
        });
        assert!(cb_hits.load(SeqCst) >= 1);

        stop_and_join(&rt, sync);
        tidb_sessionctx::variable::hook_state::RequireSecureTransport
            .store(prev_rst, Ordering::SeqCst);
    }

    #[test]
    fn sysvar_rebuild_syncs_low_resolution_tso_update_interval_and_invokes_hook() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();

        type TsoIntervalHookFn = dyn Fn(Duration) -> Result<(), Error> + Send + Sync;
        struct RestoreHook {
            prev_ms: u32,
            prev_cb: Option<Arc<TsoIntervalHookFn>>,
        }
        impl Drop for RestoreHook {
            fn drop(&mut self) {
                tidb_sessionctx::variable::tidb_vars::LowResolutionTSOUpdateInterval
                    .store(self.prev_ms, Ordering::SeqCst);
                *tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval.write() =
                    self.prev_cb.take();
            }
        }

        let prev_ms = tidb_sessionctx::variable::tidb_vars::LowResolutionTSOUpdateInterval
            .load(Ordering::SeqCst);
        let prev_cb = tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval
            .write()
            .take();
        let _restore = RestoreHook { prev_ms, prev_cb };

        let recorded = Arc::new(Mutex::new(Vec::<Duration>::new()));
        let recorded_cb = Arc::clone(&recorded);
        *tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval.write() =
            Some(Arc::new(move |interval| {
                recorded_cb.lock().push(interval);
                Ok(())
            }));

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let configured_ms = Arc::new(Mutex::new("750".to_owned()));
        let configured_fetch = Arc::clone(&configured_ms);
        let fetch = sync_fetch(move || {
            let mut m = HashMap::new();
            m.insert(
                "tidb_low_resolution_tso_update_interval".to_owned(),
                configured_fetch.lock().clone(),
            );
            Ok(m)
        });
        let (sync, tx) = SysVarSync::start_with(fetch, rt.handle(), Duration::from_secs(3600));
        rt.block_on(sync.wait_initial_load(Duration::from_secs(2)));
        assert!(sync.is_loaded());
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::LowResolutionTSOUpdateInterval
                .load(Ordering::SeqCst),
            750
        );
        assert_eq!(*recorded.lock(), vec![Duration::from_millis(750)]);

        let calls_before = Arc::new(AtomicUsize::new(0));
        let calls_before_cb = Arc::clone(&calls_before);
        sync.set_on_rebuild(Arc::new(move |_| {
            calls_before_cb.fetch_add(1, Ordering::SeqCst);
        }));
        tx.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || calls_before.load(SeqCst) >= 1);
        assert_eq!(*recorded.lock(), vec![Duration::from_millis(750)]);

        *configured_ms.lock() = "1500".to_owned();
        tx.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            tidb_sessionctx::variable::tidb_vars::LowResolutionTSOUpdateInterval
                .load(Ordering::SeqCst)
                == 1500
        });
        assert_eq!(
            *recorded.lock(),
            vec![Duration::from_millis(750), Duration::from_millis(1500)]
        );

        *configured_ms.lock() = "5".to_owned();
        tx.send(LoopEvent::Watch).unwrap();
        eventually_on(&rt, || {
            tidb_sessionctx::variable::tidb_vars::LowResolutionTSOUpdateInterval
                .load(Ordering::SeqCst)
                == 10
        });
        assert_eq!(
            *recorded.lock(),
            vec![
                Duration::from_millis(750),
                Duration::from_millis(1500),
                Duration::from_millis(10),
            ]
        );

        stop_and_join(&rt, sync);
    }

    #[test]
    fn sysvar_loader_l1_bootstrap_version_and_l4_refusal_vs_transient_kv_error() {
        let _guard = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let _mdl = crate::EnableMdlGuard::save();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let tidb_table = Arc::new(RwLock::new(HashMap::from([(
            "tidb_server_version".to_owned(),
            "233".to_owned(),
        )])));
        let fail_mode = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let fail_mode_fetch = Arc::clone(&fail_mode);
        let fetch = sync_fetch(move || match fail_mode_fetch.load(Ordering::SeqCst) {
            0 => Ok(table("NO_ENGINE_SUBSTITUTION")),
            1 => Err(tidb_base::errors::new("TiKV region timeout")),
            2 => Err(tidb_base::errors::new(
                "decode row of mysql.global_variables: invalid datum",
            )),
            _ => Err(tidb_base::incompatible_metadata::incompatible_systable_err(
                "mysql",
                "global_variables",
                None,
                "required column 'variable_name' missing",
            )),
        });
        let guard = Arc::new(UpgradeGuard::new());
        let (stop, _) = tokio::sync::watch::channel(false);
        let (sync, tx) = SysVarSync::start_with_tables_and_guard(
            fetch,
            Arc::clone(&tidb_table),
            Arc::new(Mutex::new(MdlClusterState::default())),
            Duration::from_secs(3600),
            rt.handle(),
            stop,
            Some(Arc::clone(&guard)),
        );
        rt.block_on(sync.wait_initial_load(Duration::from_secs(2)));
        assert!(sync.is_loaded());
        assert!(!guard.is_refused());
        assert_eq!(
            read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_BOOTSTRAP),
            1
        );

        tidb_table
            .write()
            .insert("tidb_server_version".to_owned(), "232".to_owned());
        tx.send(LoopEvent::Tick).unwrap();
        eventually_on(&rt, || {
            read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_BOOTSTRAP) == 0
        });
        assert!(!guard.is_refused());

        fail_mode.store(1, Ordering::SeqCst);
        tx.send(LoopEvent::Tick).unwrap();
        rt.block_on(async {
            tokio::time::sleep(Duration::from_millis(30)).await;
        });
        assert!(!guard.is_refused());
        assert_eq!(
            sync.cache().global_var("sql_mode").ok().as_deref(),
            Some("NO_ENGINE_SUBSTITUTION")
        );

        fail_mode.store(2, Ordering::SeqCst);
        tx.send(LoopEvent::Tick).unwrap();
        rt.block_on(async {
            tokio::time::sleep(Duration::from_millis(30)).await;
        });
        assert!(!guard.is_refused());
        assert_eq!(
            sync.cache().global_var("sql_mode").ok().as_deref(),
            Some("NO_ENGINE_SUBSTITUTION")
        );

        fail_mode.store(3, Ordering::SeqCst);
        tx.send(LoopEvent::Tick).unwrap();
        eventually_on(&rt, || guard.is_refused());
        let err = guard.check_admission().unwrap_err();
        assert_eq!(tidb_base::terror::to_sql_error(&err).code, 1105);
        assert_eq!(
            String::from_utf8_lossy(&tidb_base::terror::to_sql_error(&err).message),
            "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for mysql.global_variables: required column 'variable_name' missing"
        );
        assert_eq!(
            read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            1
        );

        fail_mode.store(0, Ordering::SeqCst);
        tx.send(LoopEvent::Tick).unwrap();
        eventually_on(&rt, || !guard.is_refused());
        assert_eq!(
            read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            0
        );

        stop_and_join(&rt, sync);
    }

    #[derive(Clone, Debug, Default)]
    struct RecordedSnapOpts {
        priority: Option<isize>,
        internal: Option<bool>,
        source_type: Option<String>,
        timeout_ms: Option<u64>,
    }

    struct MemIter {
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        idx: usize,
        cur_key: Key,
    }

    impl KvIterator for MemIter {
        fn valid(&self) -> bool {
            self.idx < self.entries.len()
        }
        fn key(&self) -> &Key {
            &self.cur_key
        }
        fn value(&self) -> &[u8] {
            self.entries.get(self.idx).map_or(&[], |p| p.1.as_slice())
        }
        fn next(&mut self) -> KvFuture<'_, ()> {
            self.idx += 1;
            self.cur_key = Key(self
                .entries
                .get(self.idx)
                .map(|p| p.0.clone())
                .unwrap_or_default());
            Box::pin(async { Ok(()) })
        }
        fn close(&mut self) {
            self.idx = self.entries.len();
        }
    }

    struct RecordingSysVarSnapshot {
        data: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
        opts: Mutex<RecordedSnapOpts>,
        recorded: Arc<Mutex<Vec<(&'static str, RecordedSnapOpts)>>>,
        transient_failures_left: Arc<AtomicUsize>,
        ddl_job_prefix: Vec<u8>,
    }

    impl Getter for RecordingSysVarSnapshot {
        fn get<'a>(
            &'a self,
            _: &'a Context,
            k: &'a Key,
            _: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            self.recorded
                .lock()
                .push(("mdl_key", self.opts.lock().clone()));
            let res = match self.data.lock().get(&k.0) {
                Some(v) => Ok(new_value_entry(v.clone(), 0)),
                None => Err(ErrNotExist.clone()),
            };
            Box::pin(async move { res })
        }
    }

    impl BatchGetter for RecordingSysVarSnapshot {
        fn batch_get<'a>(
            &'a self,
            _: &'a Context,
            keys: &'a [Key],
            _: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            let mut out = HashMap::new();
            let guard = self.data.lock();
            for k in keys {
                if let Some(v) = guard.get(&k.0) {
                    out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
                }
            }
            Box::pin(async move { Ok(out) })
        }
    }

    impl Retriever for RecordingSysVarSnapshot {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            let is_meta = k.0.starts_with(b"m");
            let kind = if is_meta {
                "meta"
            } else if k.0 == self.ddl_job_prefix {
                "ddl_limit"
            } else {
                "records"
            };
            self.recorded.lock().push((kind, self.opts.lock().clone()));
            if is_meta
                && self
                    .transient_failures_left
                    .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                    .is_ok()
            {
                return Box::pin(async {
                    Err(tidb_base::errors::new("KV read timed out after 1000ms"))
                });
            }
            let entries: Vec<(Vec<u8>, Vec<u8>)> = self
                .data
                .lock()
                .range(k.0.clone()..upper_bound.0.clone())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let cur_key = Key(entries.first().map(|p| p.0.clone()).unwrap_or_default());
            Box::pin(async move {
                Ok(Box::new(MemIter {
                    entries,
                    idx: 0,
                    cur_key,
                }) as Box<dyn KvIterator + 'a>)
            })
        }

        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _k: &'f Key,
            _lower_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            Box::pin(async {
                Ok(Box::new(MemIter {
                    entries: Vec::new(),
                    idx: 0,
                    cur_key: Key::default(),
                }) as Box<dyn KvIterator + 'a>)
            })
        }
    }

    impl Snapshot for RecordingSysVarSnapshot {
        fn set_option(&self, opt: isize, val: OptionValue) {
            let mut o = self.opts.lock();
            if opt == Priority {
                o.priority = val.downcast_ref::<isize>().copied();
            } else if opt == RequestSourceInternal {
                o.internal = val.downcast_ref::<bool>().copied();
            } else if opt == RequestSourceType {
                o.source_type = val.downcast_ref::<String>().cloned();
            } else if opt == TiKVClientReadTimeout {
                o.timeout_ms = val.downcast_ref::<u64>().copied();
            }
        }
    }

    struct RecordingSysVarStorage {
        data: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
        recorded: Arc<Mutex<Vec<(&'static str, RecordedSnapOpts)>>>,
        transient_failures_left: Arc<AtomicUsize>,
        ddl_job_prefix: Vec<u8>,
        ts_calls: AtomicUsize,
    }

    impl Storage for RecordingSysVarStorage {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!("unused")
        }
        fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
            Arc::new(RecordingSysVarSnapshot {
                data: Arc::clone(&self.data),
                opts: Mutex::new(RecordedSnapOpts::default()),
                recorded: Arc::clone(&self.recorded),
                transient_failures_left: Arc::clone(&self.transient_failures_left),
                ddl_job_prefix: self.ddl_job_prefix.clone(),
            })
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!("unused")
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "recording-sysvar-store".to_owned()
        }
        fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
            self.ts_calls.fetch_add(1, SeqCst);
            Box::pin(async { Ok(new_version(99)) })
        }
        fn name(&self) -> String {
            "recording".to_owned()
        }
        fn describe(&self) -> String {
            "recording".to_owned()
        }
        fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
            0
        }
    }

    fn system_table(id: i64, name: &str, cols: &[&str]) -> tidb_model::TableInfo {
        use tidb_parser::model::CIStr;
        tidb_model::TableInfo {
            id,
            name: CIStr::new(name),
            columns: Some(
                (0..)
                    .zip(cols)
                    .map(|(offset, name)| {
                        Arc::new(tidb_model::ColumnInfo {
                            id: offset as i64 + 1,
                            name: CIStr::new(name),
                            offset,
                            field_type: tidb_parser::types::FieldType::new(
                                tidb_base::mysql::TypeVarchar,
                            ),
                            state: tidb_model::StatePublic,
                            ..Default::default()
                        })
                    })
                    .collect(),
            ),
            state: tidb_model::StatePublic,
            version: 5,
            ..Default::default()
        }
    }

    /// Record `handle` of a (`VARIABLE_NAME`, `VARIABLE_VALUE`) table.
    fn variable_row(
        table_id: i64,
        handle: i64,
        name: &str,
        value: Option<&str>,
    ) -> (Vec<u8>, Vec<u8>) {
        use tidb_types::datum::{Datum, new_string_datum};
        let key = tidb_tablecodec::tablecodec::encode_row_key_with_handle(
            table_id,
            &tidb_kv::key::Handle::Int(tidb_kv::key::IntHandle(handle)),
        );
        let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
        enc.enable = true;
        let row = tidb_tablecodec::tablecodec::encode_row(
            Some(&tidb_base::gostd::time::utc()),
            &[
                new_string_datum(name.to_owned()),
                value.map_or_else(Datum::default, |v| new_string_datum(v.to_owned())),
            ],
            &[1, 2],
            None,
            Some(&mut enc),
        )
        .unwrap();
        (key.0, row)
    }

    /// The server start's read of `mysql.tidb`: a transient failure is retried at a new TSO, a
    /// NULL value is "", an absent row stays absent, and a missing table fails at once.
    #[tokio::test]
    async fn mysql_tidb_read_retries_and_keeps_null_apart_from_a_missing_row() {
        let data = Arc::new(Mutex::new(BTreeMap::new()));
        let store = RecordingSysVarStorage {
            data: Arc::clone(&data),
            recorded: Arc::new(Mutex::new(Vec::new())),
            transient_failures_left: Arc::new(AtomicUsize::new(1)),
            ddl_job_prefix: Vec::new(),
            ts_calls: AtomicUsize::new(0),
        };
        let encoder = new_structure(
            store.get_snapshot(new_version(1)) as Arc<dyn Retriever>,
            b"m",
        );
        let table_key = encoder.encode_hash_data_key(
            &meta::db_key_of(tidb_systable::session_io::MYSQL_DB_ID),
            &meta::table_key_of(23),
        );
        let tbl = system_table(23, "tidb", &["VARIABLE_NAME", "VARIABLE_VALUE", "COMMENT"]);
        {
            let mut map = data.lock();
            map.insert(table_key.clone(), tbl.marshal_json().unwrap().into_bytes());
            map.extend([
                variable_row(23, 1, "system_tz", Some("UTC")),
                variable_row(23, 2, "new_collation_enabled", None),
            ]);
        }
        let policy = MetaReadPolicy {
            retry_backoffs: vec![Duration::from_millis(1); 3],
            jitter_percent: 0,
            ..MetaReadPolicy::default()
        };
        let lease = Duration::from_secs(15);

        let got = load_mysql_tidb_with_policy(&store, &policy, lease)
            .await
            .unwrap();
        assert_eq!(store.ts_calls.load(SeqCst), 2);
        let get = |name: &str| got.get(name).map(String::as_str);
        assert_eq!(get("system_tz"), Some("UTC"));
        assert_eq!(get("new_collation_enabled"), Some(""));
        assert_eq!(get("tidb_server_version"), None);

        data.lock().remove(&table_key);
        store.ts_calls.store(0, SeqCst);
        let err = load_mysql_tidb_with_policy(&store, &policy, lease)
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "mysql.tidb not found in the cluster's metadata"
        );
        assert_eq!(store.ts_calls.load(SeqCst), 1);
    }

    #[tokio::test]
    async fn sysvar_cluster_fetch_applies_priority_source_tiered_timeouts_and_retry() {
        let gv_tbl = system_table(21, "global_variables", &["VARIABLE_NAME", "VARIABLE_VALUE"]);
        let ddl_tbl = system_table(22, "tidb_ddl_job", &["job_meta"]);
        let (row_key, row_val) = variable_row(21, 1, "sql_mode", Some("STRICT_ALL_TABLES"));
        let ddl_row_key = tidb_tablecodec::tablecodec::encode_row_key_with_handle(
            22,
            &tidb_kv::key::Handle::Int(tidb_kv::key::IntHandle(1)),
        );

        let data = Arc::new(Mutex::new(BTreeMap::new()));
        let store = RecordingSysVarStorage {
            data: Arc::clone(&data),
            recorded: Arc::new(Mutex::new(Vec::new())),
            transient_failures_left: Arc::new(AtomicUsize::new(2)),
            ddl_job_prefix: tidb_tablecodec::tablecodec::gen_table_record_prefix(22).0,
            ts_calls: AtomicUsize::new(0),
        };
        let encoder = new_structure(
            store.get_snapshot(new_version(1)) as Arc<dyn Retriever>,
            b"m",
        );
        let db_key = meta::db_key_of(tidb_systable::session_io::MYSQL_DB_ID);
        {
            let mut map = data.lock();
            map.insert(
                encoder.encode_hash_data_key(&db_key, &meta::table_key_of(21)),
                gv_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(
                encoder.encode_hash_data_key(&db_key, &meta::table_key_of(22)),
                ddl_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(row_key, row_val);
            map.insert(ddl_row_key.0, vec![2]);
            map.insert(
                encoder.encode_string_data_key(b"metadataLock"),
                b"1".to_vec(),
            );
        }

        let fast_policy = MetaReadPolicy {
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

        let (globals, _tidb, mdl) =
            fetch_cluster_sysvar_state(&store, &fast_policy, Duration::from_secs(15), None)
                .await
                .unwrap();
        assert_eq!(
            globals.get("sql_mode").map(String::as_str),
            Some("STRICT_ALL_TABLES")
        );
        assert_eq!(mdl.meta_mdl, Some(true));
        assert!(mdl.has_running_ddl_jobs);
        assert_eq!(mdl.meta_schema_cache_size, None);
        assert_eq!(store.ts_calls.load(SeqCst), 3);

        // Invalid/unparseable TiKV meta `mSchemaCacheSize` must warn and be ignored without
        // failing sysvar sync for other global variables.
        data.lock().insert(
            encoder.encode_string_data_key(b"SchemaCacheSize"),
            b"corrupt_size".to_vec(),
        );
        let (globals_bad_meta, _tidb, mdl_bad_meta) =
            fetch_cluster_sysvar_state(&store, &fast_policy, Duration::from_secs(15), None)
                .await
                .expect("invalid mSchemaCacheSize must not fail fetch_cluster_sysvar_state");
        assert_eq!(
            globals_bad_meta.get("sql_mode").map(String::as_str),
            Some("STRICT_ALL_TABLES")
        );
        assert_eq!(mdl_bad_meta.meta_mdl, Some(true));
        assert_eq!(mdl_bad_meta.meta_schema_cache_size, None);

        // Valid TiKV meta `mSchemaCacheSize` is parsed and returned.
        data.lock().insert(
            encoder.encode_string_data_key(b"SchemaCacheSize"),
            b"67108864".to_vec(),
        );
        let (_globals_ok_meta, _tidb, mdl_ok_meta) =
            fetch_cluster_sysvar_state(&store, &fast_policy, Duration::from_secs(15), None)
                .await
                .unwrap();
        assert_eq!(mdl_ok_meta.meta_schema_cache_size, Some(67_108_864));
        data.lock()
            .remove(&encoder.encode_string_data_key(b"SchemaCacheSize"));

        let recorded = std::mem::take(&mut *store.recorded.lock());
        for (kind, opts) in recorded {
            assert_eq!(opts.priority, Some(PriorityHigh), "{kind}");
            assert_eq!(opts.internal, Some(true), "{kind}");
            match kind {
                "meta" | "ddl_limit" => {
                    assert_eq!(opts.source_type.as_deref(), Some(InternalTxnSysVar));
                    assert_eq!(opts.timeout_ms, Some(1000));
                }
                "mdl_key" => {
                    assert_eq!(opts.source_type.as_deref(), Some(InternalTxnMeta));
                    assert_eq!(opts.timeout_ms, Some(1000));
                }
                "records" => {
                    assert_eq!(opts.source_type.as_deref(), Some(InternalTxnSysVar));
                    assert_eq!(opts.timeout_ms, Some(5000));
                }
                other => panic!("unexpected kind {other}"),
            }
        }

        // L4 incompatibility must fail fast in 1 attempt without retrying.
        let mut bad_gv = gv_tbl;
        bad_gv.version = 6;
        data.lock().insert(
            encoder.encode_hash_data_key(&db_key, &meta::table_key_of(21)),
            bad_gv.marshal_json().unwrap().into_bytes(),
        );
        store.ts_calls.store(0, SeqCst);
        let err = fetch_cluster_sysvar_state(&store, &fast_policy, Duration::from_secs(15), None)
            .await
            .unwrap_err();
        assert!(tidb_base::incompatible_metadata::is_incompatible_metadata(
            &err
        ));
        assert_eq!(store.ts_calls.load(SeqCst), 1);
    }
}
