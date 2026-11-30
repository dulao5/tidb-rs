//! The read-only node's driver of the domain's sysvar cache (D06.5 spec §8, #521; Go:
//! `Domain.LoadSysVarCacheLoop`, `rebuildSysVarCache`, `fetchTableValues`).
//!
//! Go's domain rebuilds its sysvar cache from `mysql.global_variables` at start, on every
//! etcd watch event of `/tidb/sysvars` (the key a `SET GLOBAL` on any instance puts) and
//! every 30 s, and every new session copies the session values from it
//! (`loadCommonGlobalVariablesIfNeeded`). Here the cache is tidb-systable's ported
//! [`SysVarCache`], the loop is the ported [`load_sys_var_cache_loop`] (run on a thread of
//! its own, because it blocks between events), and this module supplies its I/O:
//!
//! - `fetchTableValues`: the records of `mysql.global_variables` scanned at a fresh TSO and
//!   decoded ([`decode_global_variables`]);
//! - the etcd watch: a task on the runtime forwards each watch event to the loop and
//!   reports a closed watch, then watches again by itself.
//!
//! Differences from Go (D06.5 spec §8.4):
//! - the rebuild runs no SetGlobal hook ([`SysVarCache::rebuild`] without a hook session);
//! - a failed first rebuild does not stop the node: the loop keeps trying on every event,
//!   and until it succeeds the cache stays unbuilt and new sessions stay on the PoC (the
//!   router's step 0, "global variables not loaded");
//! - `metrics.LoadSysVarCacheCounter` is not kept.
//!
//! Built in every `--new-stack` mode (maintainer decision on #521): the new stack's
//! sessions read it, and so do the prototype's own decisions that Go takes from the
//! session's variables (the plan-cache warning of a PREPARE, D13.1 spec known difference
//! 13).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::time::Duration;

use etcd_client::{Client as EtcdClient, ConnectOptions};
use parking_lot::{Mutex, RwLock};
use poc_kv::KvClient;
use tidb_base::Error;
use tidb_base::incompatible_metadata::bare_msg;
use tidb_domain::{
    BootstrapSource, SystableSource, UpgradeGuard, classify_systable_error,
    extract_core_systable_from_error,
};
use tidb_systable::session_io::{
    LoopEvent, SYS_VAR_CACHE_KEY, SYS_VAR_CACHE_PERIOD, load_sys_var_cache_loop,
};
use tidb_systable::sysvar_cache::{SysVarCache, decode_global_variables};

use crate::privilege_loader::{
    load_mysql_table_infos_filtered, scan_table_records, table_has_any_record,
};
use crate::systable_io::EtcdNotifier;

/// Timeout of connecting to etcd and of creating the watch.
const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(5);
/// The longest wait between two attempts to watch etcd.
const MAX_WATCH_BACKOFF: Duration = Duration::from_secs(30);

/// `fetchTableValues` as the loop calls it (blocking).
type Fetch = Box<dyn FnMut() -> Result<HashMap<String, String>, Error> + Send>;

/// MDL cluster state read at the same TSO as `mysql.global_variables`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct MdlClusterState {
    /// Persisted meta `mMetaDataLock` value (`Some(true)` for `"1"`, `Some(false)` for `"0"`,
    /// `None` when absent/empty), matching Go `meta.Mutator.GetMetadataLock` /
    /// `session.InitMDLVariable`.
    meta_mdl: Option<bool>,
    /// Whether `mysql.tidb_ddl_job` currently has at least one row (Go `ddl.SwitchMDL`:
    /// `select 1 from mysql.tidb_ddl_job`).
    has_running_ddl_jobs: bool,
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
    events: Mutex<Sender<LoopEvent>>,
    /// Stops the watch task.
    stop: tokio::sync::watch::Sender<bool>,
    /// The loop's thread (joined only by tests).
    #[cfg_attr(not(test), allow(dead_code))]
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for Inner {
    // glue: Go's do.exit for LoadSysVarCacheLoop (the domain's Close)
    fn drop(&mut self) {
        let _ = self.events.lock().send(LoopEvent::Exit);
        self.stop.send_replace(true);
    }
}

impl SysVarSync {
    /// Starts the loop on a thread of its own with optional D06.5 Part 2d [`UpgradeGuard`], and
    /// with PD endpoints watches `/tidb/sysvars` explicitly on `ctrl_handle` (`#474 R-5`,
    /// `#542 Part 4`). Returns at once; the first rebuild runs on the loop's thread using
    /// `ctrl_handle` for all KV/etcd I/O.
    // glue: the read-only node's start of Domain.LoadSysVarCacheLoop (D06.5 spec §8.1)
    pub fn start_with_guard(
        kv: KvClient,
        pd_endpoints: Vec<String>,
        ctrl_handle: tokio::runtime::Handle,
        upgrade_guard: Option<Arc<UpgradeGuard>>,
    ) -> SysVarSync {
        let fetch_rt = ctrl_handle.clone();
        let tidb_table = Arc::new(RwLock::new(HashMap::new()));
        let tidb_writer = Arc::clone(&tidb_table);
        let mdl_state = Arc::new(Mutex::new(MdlClusterState::default()));
        let mdl_writer = Arc::clone(&mdl_state);
        let fetch: Fetch = Box::new(move || {
            let (globals, tidb, mdl) = fetch_rt.block_on(fetch_cluster_sysvar_state(&kv))?;
            *tidb_writer.write() = tidb;
            *mdl_writer.lock() = mdl;
            Ok(globals)
        });
        let notifier = EtcdNotifier {
            etcd: None,
            rt: ctrl_handle.clone(),
        };
        let (sync, events) = SysVarSync::start_with_tables_and_guard(
            fetch,
            tidb_table,
            mdl_state,
            notifier,
            SYS_VAR_CACHE_PERIOD,
            upgrade_guard,
        );
        if !pd_endpoints.is_empty() {
            let stop = sync.inner.stop.subscribe();
            ctrl_handle.spawn(watch_loop(pd_endpoints, events, stop));
        }
        tidb_base::log_info!("sysvar cache loader started (mysql.global_variables)");
        sync
    }

    /// The loop over `fetch`, waking every `period` without an event; returns the handle
    /// and a sender of loop events (the watch's).
    // glue: the loop's thread and its event channel (D06.5 spec §8.1)
    #[cfg(test)]
    fn start_with(
        fetch: Fetch,
        notifier: EtcdNotifier,
        period: Duration,
    ) -> (SysVarSync, Sender<LoopEvent>) {
        Self::start_with_tables_and_guard(
            fetch,
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(Mutex::new(MdlClusterState::default())),
            notifier,
            period,
            None,
        )
    }

    fn start_with_tables_and_guard(
        fetch: Fetch,
        tidb_table: Arc<RwLock<HashMap<String, String>>>,
        mdl_state: Arc<Mutex<MdlClusterState>>,
        notifier: EtcdNotifier,
        period: Duration,
        upgrade_guard: Option<Arc<UpgradeGuard>>,
    ) -> (SysVarSync, Sender<LoopEvent>) {
        let cache = Arc::new(SysVarCache::new());
        let loaded = Arc::new(AtomicBool::new(false));
        let first_attempt_done = Arc::new(AtomicBool::new(false));
        let first_attempt_notify = Arc::new(tokio::sync::Notify::new());
        let on_rebuild: Arc<Mutex<Option<OnRebuildCallback>>> = Arc::new(Mutex::new(None));
        let (tx, rx) = std::sync::mpsc::channel();
        let (stop, _) = tokio::sync::watch::channel(false);
        let loop_cache = Arc::clone(&cache);
        let loop_tidb_table = Arc::clone(&tidb_table);
        let loop_loaded = Arc::clone(&loaded);
        let loop_first_done = Arc::clone(&first_attempt_done);
        let loop_first_notify = Arc::clone(&first_attempt_notify);
        let loop_on_rebuild = Arc::clone(&on_rebuild);
        let thread = std::thread::Builder::new()
            .name("sysvar-cache".to_owned())
            .spawn(move || {
                run(
                    &loop_cache,
                    fetch,
                    &loop_tidb_table,
                    &mdl_state,
                    &rx,
                    period,
                    &notifier,
                    &loop_loaded,
                    &loop_first_done,
                    &loop_first_notify,
                    &loop_on_rebuild,
                    upgrade_guard.as_deref(),
                )
            })
            .expect("spawn the sysvar cache thread");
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
                thread: Mutex::new(Some(thread)),
            }),
        };
        (sync, tx)
    }

    /// The cache every new session reads its global values from.
    pub fn cache(&self) -> &Arc<SysVarCache> {
        &self.inner.cache
    }

    /// Shared readiness flag that becomes `true` after the first successful sysvar cache rebuild
    /// and read-only global atomic sync (including `require_secure_transport`).
    pub fn loaded_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.inner.loaded)
    }

    /// Returns `true` once `mysql.global_variables` has been loaded and synced at least once.
    pub fn is_loaded(&self) -> bool {
        self.inner.loaded.load(Ordering::SeqCst)
    }

    /// Waits up to `timeout` for the very first rebuild attempt to complete (success or failure),
    /// so startup TLS loading sees persisted `require_secure_transport` on a healthy cluster.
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
    pub fn set_on_rebuild(&self, cb: OnRebuildCallback) {
        *self.inner.on_rebuild.lock() = Some(cb);
    }

    /// Shared snapshot of `mysql.tidb` (`tidb_gc_*`), updated alongside `cache`.
    pub fn tidb_table(&self) -> Arc<RwLock<HashMap<String, String>>> {
        Arc::clone(&self.inner.tidb_table)
    }

    /// Ends the loop and the watch (also done when the last handle is dropped).
    pub fn shutdown(&self) {
        let _ = self.inner.events.lock().send(LoopEvent::Exit);
        self.inner.stop.send_replace(true);
    }
}

/// The loop's thread: Go's `LoadSysVarCacheLoop` (the ported [`load_sys_var_cache_loop`])
/// with the rebuild over `fetch`. Go returns the first rebuild's error to the bootstrap,
/// which stops the server; here the node keeps running with the cache unbuilt (new
/// sessions stay on the PoC) and the loop starts again at the next event (D06.5 spec §8.3).
// glue: the loop's I/O (events from the channel, the 30 s timer, sleeping) and its restart after a failed first rebuild
#[allow(clippy::too_many_arguments)]
fn run(
    cache: &SysVarCache,
    mut fetch: Fetch,
    tidb_table: &RwLock<HashMap<String, String>>,
    mdl_state: &Mutex<MdlClusterState>,
    rx: &Receiver<LoopEvent>,
    period: Duration,
    notifier: &EtcdNotifier,
    loaded: &AtomicBool,
    first_attempt_done: &AtomicBool,
    first_attempt_notify: &tokio::sync::Notify,
    on_rebuild: &Mutex<Option<OnRebuildCallback>>,
    upgrade_guard: Option<&UpgradeGuard>,
) {
    // Go's rebuildSysVarCache(ctx) on the loop's session; no hook session: no SetGlobal hook
    // runs (D06.5 spec §8.4). The first success is logged once (after a failed start it
    // ends the time in which new sessions stay on the PoC).
    // `tidbrs_sysvar_cache_loaded` is 0 until then.
    let mut built = false;
    tidb_metrics::sysvar_cache_loaded(false);
    let signal_first_attempt = || {
        if !first_attempt_done.swap(true, Ordering::AcqRel) {
            first_attempt_notify.notify_waiters();
        }
    };
    let mut rebuild = || {
        // Sync `tidb_enable_metadata_lock` into `EnableMDL` BEFORE publishing the new
        // `SysVarCache` snapshot, and pin the cached `tidb_enable_metadata_lock` entry to the
        // effective live `EnableMDL` value (matching Go `sysvar.go:1520` `GetGlobal -> EnableMDL.Load()`).
        // When a switch is refused due to running DDL jobs, `@@GLOBAL.tidb_enable_metadata_lock`
        // and `SHOW GLOBAL VARIABLES` continue reporting the node's active mode instead of leaking
        // the unapplied `mysql.global_variables` row.
        let is_initial = !built;
        let mut fetch_with_mdl = || -> Result<HashMap<String, String>, tidb_base::Error> {
            let mut rows = fetch()?;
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
            Ok(rows)
        };
        let res = cache.rebuild(None, &mut fetch_with_mdl);
        if let Err(e) = res {
            if let Some(guard) = upgrade_guard {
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
        if let Some(guard) = upgrade_guard {
            if let Some(ver) = tidb_table.read().get("tidb_server_version").cloned() {
                guard.observe_bootstrap_version_for(BootstrapSource::SysVarLoader, &ver);
            }
            guard.clear_systable_refusal(SystableSource::SysVar);
        }
        // Sync the 5 read-only global memory/OOM/log atomics AND `require_secure_transport`
        // without running write/DDL/PD hooks.
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| {
            cache.global_var(name).ok()
        });
        let gc_max_wait_secs = crate::min_start_ts::gc_max_wait_time_secs(Some(cache));
        tidb_sessionctx::variable::tidb_vars::GCMaxWaitTime
            .store(gc_max_wait_secs, Ordering::SeqCst);
        let require_tls = cache
            .global_var("require_secure_transport")
            .ok()
            .is_some_and(|v| tidb_sessionctx::variable::varsutil::tidb_opt_on(&v));
        tidb_sessionctx::variable::hook_state::RequireSecureTransport
            .store(require_tls, Ordering::SeqCst);
        // Publish `loaded = true` BEFORE checking `on_rebuild` so a caller that installs
        // `set_on_rebuild` and then checks `is_loaded()` cannot miss the first load.
        loaded.store(true, Ordering::SeqCst);
        let cb = on_rebuild.lock().as_ref().map(Arc::clone);
        if let Some(cb) = cb {
            cb(cache);
        }
        signal_first_attempt();
        if !std::mem::replace(&mut built, true) {
            tidb_metrics::sysvar_cache_loaded(true);
            tidb_base::log_info!("global variables loaded from mysql.global_variables");
        }
        Ok(())
    };
    let mut next = || {
        let event = match rx.recv_timeout(period) {
            Ok(event) => event,
            Err(RecvTimeoutError::Timeout) => LoopEvent::Tick,
            Err(RecvTimeoutError::Disconnected) => LoopEvent::Exit,
        };
        // Go logs this after its select for a watch event and for the timer alike
        // (`domain.go` line 2084).
        if matches!(event, LoopEvent::Watch | LoopEvent::Tick) {
            tidb_base::log_debug!("Rebuilding sysvar cache from etcd watch event.");
        }
        event
    };
    // The watch task watches again by itself after it reported a closed watch.
    let mut rewatch = || {};
    let mut sleep = std::thread::sleep;
    let mut warned = false;
    loop {
        match load_sys_var_cache_loop(&mut rebuild, &mut next, &mut rewatch, &mut sleep, notifier) {
            Ok(()) => break,
            Err(e) => {
                // Logged once, not at every retry (maintainer decision on #521).
                if !std::mem::replace(&mut warned, true) {
                    tidb_base::log_warn!(
                        "loading the global variables from mysql.global_variables failed; retrying, new-stack sessions stay on the PoC until it succeeds",
                        "error" => &e,
                    );
                }
                if next() == LoopEvent::Exit {
                    break;
                }
            }
        }
    }
    tidb_base::log_info!("LoadSysVarCacheLoop exited.");
}

/// Syncs `tidb_enable_metadata_lock` into `EnableMDL`, matching Go's `InitMDLVariable`
/// (`pkg/session/session.go:3573-3596`) and `SwitchMDL` (`pkg/ddl/ddl.go:1209-1252`).
///
/// - On the first successful sysvar load (`is_initial`), initializes `EnableMDL` from the
///   persisted meta `mMetaDataLock` key (`meta_mdl`), falling back to `DefTiDBEnableMDL`
///   (`true`) when unset.
/// - On any mode transition (`EnableMDL != desired_mdl`), refuses the switch while DDL jobs
///   are running (`has_running_ddl_jobs`), preserving the node's current mode until a
///   subsequent rebuild observes `mysql.tidb_ddl_job` empty.
///
/// Returns the effective live `EnableMDL` value after applying the guard.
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

fn into_base_error(e: crate::Error) -> tidb_base::Error {
    match e {
        crate::Error::Base(b) => b,
        other => tidb_base::errors::new(other.to_string()),
    }
}

/// Scans `mysql.global_variables`, `mysql.tidb` (`tidb_gc_*`), the meta `mMetaDataLock` key,
/// and checks whether `mysql.tidb_ddl_job` has any running DDL jobs — all at a single fresh TSO.
// glue: the scan behind Domain.fetchTableValues, mysql.tidb reads, InitMDLVariable meta read, and SwitchMDL job check
async fn fetch_cluster_sysvar_state(
    kv: &KvClient,
) -> Result<
    (
        HashMap<String, String>,
        HashMap<String, String>,
        MdlClusterState,
    ),
    Error,
> {
    let ts = kv
        .current_ts()
        .await
        .map_err(|e| into_base_error(e.into()))?;
    let tables =
        load_mysql_table_infos_filtered(kv, ts, &["global_variables", "tidb", "tidb_ddl_job"])
            .await
            .map_err(into_base_error)?;
    let Some(tbl) = tables.get("global_variables") else {
        return Err(tidb_base::errors::new(
            "mysql.global_variables not found in the cluster's metadata",
        ));
    };
    let globals = decode_global_variables(
        tbl,
        &scan_table_records(kv, ts, tbl.id)
            .await
            .map_err(into_base_error)?,
    )
    .map_err(|e| tag_sysvar_decode_error("global_variables", e))?;
    let tidb = match tables.get("tidb") {
        Some(tidb_tbl) => decode_global_variables(
            tidb_tbl,
            &scan_table_records(kv, ts, tidb_tbl.id)
                .await
                .map_err(into_base_error)?,
        )
        .map_err(|e| tag_sysvar_decode_error("tidb", e))?,
        None => HashMap::new(),
    };
    let meta_mdl = kv
        .snapshot(ts)
        .get(tidb_meta::keys::string_data_key(
            tidb_meta::keys::METADATA_LOCK_KEY,
        ))
        .await
        .map_err(|e| into_base_error(e.into()))?
        .filter(|v| !v.is_empty())
        .map(|v| v == b"1");
    let has_running_ddl_jobs = match tables.get("tidb_ddl_job") {
        Some(job_tbl) => table_has_any_record(kv, ts, job_tbl.id)
            .await
            .map_err(into_base_error)?,
        None => false,
    };
    Ok((
        globals,
        tidb,
        MdlClusterState {
            meta_mdl,
            has_running_ddl_jobs,
        },
    ))
}

/// The etcd watch of `/tidb/sysvars` (Go: `do.etcdClient.Watch(ctx, sysVarCacheKey)`): every
/// event wakes the loop ([`LoopEvent::Watch`]); when an established watch ends, the loop
/// is told ([`LoopEvent::WatchClosed`], which rebuilds) and the watch is created again.
/// A watch that cannot be created is retried with a growing wait (Go's etcd client
/// retries by itself); the 30 s timer covers the time without a watch.
// glue: the etcd I/O of Domain.LoadSysVarCacheLoop
async fn watch_loop(
    pd_endpoints: Vec<String>,
    events: Sender<LoopEvent>,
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
enum WatchEnd {
    /// The loader stops.
    Stop,
    /// The watch stream ended, was canceled or failed.
    Closed,
}

/// One watch: connect, watch the key, forward its events until it ends.
// glue: one etcd watch stream of Domain.LoadSysVarCacheLoop
async fn watch_once(
    pd_endpoints: &[String],
    events: &Sender<LoopEvent>,
    stop: &mut tokio::sync::watch::Receiver<bool>,
    backoff: &mut Duration,
) -> crate::Result<WatchEnd> {
    let mut etcd = tokio::time::timeout(
        ETCD_OP_TIMEOUT,
        EtcdClient::connect(
            pd_endpoints,
            Some(
                ConnectOptions::new()
                    .with_connect_timeout(ETCD_OP_TIMEOUT)
                    .with_keep_alive(Duration::from_secs(10), Duration::from_secs(5)),
            ),
        ),
    )
    .await
    .map_err(|_| crate::Error::Timeout)??;
    let (_watcher, mut stream) =
        tokio::time::timeout(ETCD_OP_TIMEOUT, etcd.watch(SYS_VAR_CACHE_KEY, None))
            .await
            .map_err(|_| crate::Error::Timeout)??;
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use super::*;

    fn table(sql_mode: &str) -> HashMap<String, String> {
        [("sql_mode".to_owned(), sql_mode.to_owned())].into()
    }

    fn notifier(rt: &tokio::runtime::Runtime) -> EtcdNotifier {
        EtcdNotifier {
            etcd: None,
            rt: rt.handle().clone(),
        }
    }

    /// Waits (up to 60 s: the first WARN resolves an error's backtrace, which takes seconds
    /// on a CI runner with debug info) until `f` holds.
    fn eventually(f: impl Fn() -> bool) {
        for _ in 0..6000 {
            if f() {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("condition not reached");
    }

    static SYSVAR_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn stop_and_join(sync: SysVarSync) {
        let thread = sync.inner.thread.lock().take();
        drop(sync);
        if let Some(thread) = thread {
            thread.join().unwrap();
        }
    }

    /// The first rebuild fails (TiKV unreachable): the node keeps running with the cache
    /// unbuilt, and the next event (here the timer) builds it.
    #[test]
    fn failed_first_load_is_retried_and_the_cache_stays_unbuilt_meanwhile() {
        let _guard = SYSVAR_TEST_LOCK.lock();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&calls);
        let fetch: Fetch = Box::new(move || {
            if c.fetch_add(1, SeqCst) == 0 {
                Err(tidb_base::errors::new("TiKV unreachable"))
            } else {
                Ok(table("ANSI_QUOTES"))
            }
        });
        let (sync, events) =
            SysVarSync::start_with(fetch, notifier(&rt), Duration::from_secs(3600));
        eventually(|| calls.load(SeqCst) >= 1);
        assert!(sync.cache().needs_rebuild());
        events.send(LoopEvent::Tick).unwrap();
        eventually(|| !sync.cache().needs_rebuild());
        assert_eq!(sync.cache().global_var("sql_mode").unwrap(), "ANSI_QUOTES");
        stop_and_join(sync);
    }

    /// A watch event (a `SET GLOBAL` on another instance) rebuilds the cache with the
    /// table's new value; a failed rebuild keeps the last good values (Go); a closed watch
    /// rebuilds too; the timer rebuilds without an event; dropping the handle ends the loop.
    #[test]
    fn watch_events_and_the_timer_rebuild_and_drop_ends_the_loop() {
        let _guard = SYSVAR_TEST_LOCK.lock();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let value = Arc::new(Mutex::new(Ok::<_, String>("".to_owned())));
        let v = Arc::clone(&value);
        let calls = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&calls);
        let fetch: Fetch = Box::new(move || {
            c.fetch_add(1, SeqCst);
            match &*v.lock() {
                Ok(m) => Ok(table(m)),
                Err(e) => Err(tidb_base::errors::new(e.clone())),
            }
        });
        let (sync, events) =
            SysVarSync::start_with(fetch, notifier(&rt), Duration::from_secs(3600));
        eventually(|| !sync.cache().needs_rebuild());
        let cache = Arc::clone(sync.cache());
        let sql_mode = || cache.global_var("sql_mode").unwrap();
        assert_eq!(sql_mode(), "");

        *value.lock() = Ok("PIPES_AS_CONCAT".to_owned());
        events.send(LoopEvent::Watch).unwrap();
        eventually(|| sql_mode() == "PIPES_AS_CONCAT");

        let before = calls.load(SeqCst);
        *value.lock() = Err("scan failed".to_owned());
        events.send(LoopEvent::Watch).unwrap();
        eventually(|| calls.load(SeqCst) > before);
        assert_eq!(sql_mode(), "PIPES_AS_CONCAT");

        *value.lock() = Ok("ANSI_QUOTES".to_owned());
        events.send(LoopEvent::WatchClosed).unwrap();
        eventually(|| sql_mode() == "ANSI_QUOTES");

        // The timer: a loop with a short period rebuilds by itself.
        let fetch: Fetch = Box::new(|| Ok(table("REAL_AS_FLOAT")));
        let (timed, _tx) = SysVarSync::start_with(fetch, notifier(&rt), Duration::from_millis(20));
        eventually(|| !timed.cache().needs_rebuild());

        stop_and_join(timed);
        stop_and_join(sync);
    }

    #[test]
    fn rebuild_syncs_five_readonly_memory_globals() {
        let _guard = SYSVAR_TEST_LOCK.lock();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let prev_limit = tidb_memory::tracker::ServerMemoryLimit.load(SeqCst);
        let prev_text = tidb_memory::tracker::ServerMemoryLimitOriginText.load_full();
        let prev_min = tidb_memory::tracker::ServerMemoryLimitSessMinSize.load(SeqCst);
        let prev_oom = tidb_sessionctx::variable::tidb_vars::OOMAction.load();
        let prev_tmp = tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.load(SeqCst);
        let prev_qlen = tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(SeqCst);

        let fetch: Fetch = Box::new(|| {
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
        let (sync, _tx) = SysVarSync::start_with(fetch, notifier(&rt), Duration::from_secs(3600));
        eventually(|| {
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

        stop_and_join(sync);

        tidb_memory::tracker::ServerMemoryLimit.store(prev_limit, SeqCst);
        tidb_memory::tracker::ServerMemoryLimitOriginText.store(prev_text);
        tidb_memory::tracker::ServerMemoryLimitSessMinSize.store(prev_min, SeqCst);
        tidb_sessionctx::variable::tidb_vars::OOMAction.store(prev_oom);
        tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.store(prev_tmp, SeqCst);
        tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.store(prev_qlen, SeqCst);
    }

    #[test]
    fn sysvar_fetch_and_notifier_run_on_explicit_control_runtime() {
        let _guard = SYSVAR_TEST_LOCK.lock();
        let ctrl_rt = tidb_runtime::ControlRuntime::new().unwrap();
        let ctrl_handle = ctrl_rt.handle();

        let observed_thread = Arc::new(Mutex::new(String::new()));
        let observed = Arc::clone(&observed_thread);
        let fetch_rt = ctrl_handle.clone();
        let fetch: Fetch = Box::new(move || {
            let thread_name = fetch_rt.block_on(async {
                tokio::spawn(async { std::thread::current().name().unwrap_or("").to_owned() })
                    .await
                    .unwrap()
            });
            *observed.lock() = thread_name;
            Ok(table("STRICT_TRANS_TABLES"))
        });
        let notifier = EtcdNotifier {
            etcd: None,
            rt: ctrl_handle,
        };
        let (sync, _tx) = SysVarSync::start_with(fetch, notifier, Duration::from_secs(3600));
        eventually(|| !sync.cache().needs_rebuild());
        assert_eq!(
            sync.cache().global_var("sql_mode").unwrap(),
            "STRICT_TRANS_TABLES"
        );
        assert_eq!(observed_thread.lock().as_str(), "tidb-rs-ctrl");

        stop_and_join(sync);
        ctrl_rt.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn syncs_enable_mdl_from_global_variables() {
        let _guard = SYSVAR_TEST_LOCK.lock();
        let _mdl_guard = crate::TEST_ENABLE_MDL_LOCK.blocking_lock();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let prev_mdl = tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst);

        let val = Arc::new(Mutex::new(Some("OFF".to_owned())));
        let val_f = Arc::clone(&val);
        let fetch: Fetch = Box::new(move || {
            let mut m = table("STRICT_TRANS_TABLES");
            if let Some(v) = val_f.lock().clone() {
                m.insert("tidb_enable_metadata_lock".to_owned(), v);
            }
            Ok(m)
        });
        let (sync, tx) = SysVarSync::start_with(fetch, notifier(&rt), Duration::from_secs(3600));
        eventually(|| {
            !sync.cache().needs_rebuild()
                && !tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst)
        });
        assert!(!tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        // Flip to ON -> watch event updates EnableMDL to true.
        *val.lock() = Some("ON".to_owned());
        tx.send(LoopEvent::Watch).unwrap();
        eventually(|| tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));
        assert!(tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        // Absent from mysql.global_variables -> defaults to DefTiDBEnableMDL (true).
        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(false, SeqCst);
        *val.lock() = None;
        tx.send(LoopEvent::Watch).unwrap();
        eventually(|| tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst),
            tidb_sessionctx::variable::tidb_defs::DefTiDBEnableMDL
        );

        stop_and_join(sync);
        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(prev_mdl, SeqCst);
    }

    /// Matching Go's `ddl.SwitchMDL` (`pkg/ddl/ddl.go:1209-1252`): switching
    /// `tidb_enable_metadata_lock` (ON -> OFF or OFF -> ON) while `mysql.tidb_ddl_job` has a
    /// running DDL job must refuse the switch and preserve the current `EnableMDL` value; once
    /// the DDL job completes, the next rebuild applies the transition.
    #[test]
    fn refuses_enable_mdl_switch_while_ddl_jobs_are_running() {
        let _guard = SYSVAR_TEST_LOCK.lock();
        let _mdl_guard = crate::TEST_ENABLE_MDL_LOCK.blocking_lock();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let prev_mdl = tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst);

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
            },
        }));
        let mdl_state = Arc::new(Mutex::new(MdlClusterState::default()));
        let mdl_writer = Arc::clone(&mdl_state);
        let fx = Arc::clone(&fixture);
        let fetch: Fetch = Box::new(move || {
            let f = fx.lock();
            *mdl_writer.lock() = f.mdl_state;
            let mut m = table(&f.sql_mode);
            m.insert("tidb_enable_metadata_lock".to_owned(), f.mdl_var.clone());
            Ok(m)
        });
        let (sync, tx) = SysVarSync::start_with_tables_and_guard(
            fetch,
            Arc::new(RwLock::new(HashMap::new())),
            mdl_state,
            notifier(&rt),
            Duration::from_secs(3600),
            None,
        );
        eventually(|| sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN1"));
        assert!(tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        // Remote switches MDL ON -> OFF while a DDL job is running: must refuse the switch.
        {
            let mut f = fixture.lock();
            f.sql_mode = "GEN2".to_owned();
            f.mdl_var = "OFF".to_owned();
            f.mdl_state = MdlClusterState {
                meta_mdl: Some(false),
                has_running_ddl_jobs: true,
            };
        }
        tx.send(LoopEvent::Watch).unwrap();
        eventually(|| sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN2"));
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
        eventually(|| sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN3"));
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
            };
        }
        tx.send(LoopEvent::Watch).unwrap();
        eventually(|| sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN4"));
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

        // Once the DDL job finishes, the next rebuild switches EnableMDL to ON.
        {
            let mut f = fixture.lock();
            f.sql_mode = "GEN5".to_owned();
            f.mdl_state.has_running_ddl_jobs = false;
        }
        tx.send(LoopEvent::Tick).unwrap();
        eventually(|| sync.cache().global_var("sql_mode").ok().as_deref() == Some("GEN5"));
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

        stop_and_join(sync);
        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(prev_mdl, SeqCst);
    }

    /// On initial load, `EnableMDL` is initialized from meta `mMetaDataLock` (Go's
    /// `InitMDLVariable`) before applying the `SwitchMDL` DDL-job guard.
    #[test]
    fn initial_load_honors_meta_mdl_and_guards_mismatch_during_ddl() {
        let _guard = SYSVAR_TEST_LOCK.lock();
        let _mdl_guard = crate::TEST_ENABLE_MDL_LOCK.blocking_lock();
        let prev_mdl = tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst);

        // Starting on an MDL=OFF cluster while a DDL job is running must adopt meta_mdl=false.
        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
        sync_enable_mdl(
            true,
            false,
            MdlClusterState {
                meta_mdl: Some(false),
                has_running_ddl_jobs: true,
            },
        );
        assert!(!tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        // Starting with meta_mdl=true and global_variables=OFF while a DDL job is running
        // initializes to true and refuses switching to false until the DDL job completes.
        sync_enable_mdl(
            true,
            false,
            MdlClusterState {
                meta_mdl: Some(true),
                has_running_ddl_jobs: true,
            },
        );
        assert!(tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        // Once the DDL job completes, a subsequent rebuild applies desired_mdl=false.
        sync_enable_mdl(
            false,
            false,
            MdlClusterState {
                meta_mdl: Some(true),
                has_running_ddl_jobs: false,
            },
        );
        assert!(!tidb_sessionctx::variable::tidb_vars::EnableMDL.load(SeqCst));

        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(prev_mdl, SeqCst);
    }

    #[test]
    fn sysvar_rebuild_syncs_require_secure_transport_and_fires_callback() {
        let _guard = SYSVAR_TEST_LOCK.lock();
        let prev_rst = tidb_sessionctx::variable::hook_state::RequireSecureTransport
            .swap(false, Ordering::SeqCst);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let notifier = EtcdNotifier {
            etcd: None,
            rt: rt.handle().clone(),
        };
        let on_flag = Arc::new(AtomicBool::new(true));
        let on_flag_fetch = Arc::clone(&on_flag);
        let fetch: Fetch = Box::new(move || {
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
        let (sync, tx) = SysVarSync::start_with(fetch, notifier, Duration::from_secs(3600));
        let cb_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cb_hits_ref = Arc::clone(&cb_hits);
        sync.set_on_rebuild(Arc::new(move |_| {
            cb_hits_ref.fetch_add(1, Ordering::SeqCst);
        }));
        rt.block_on(sync.wait_initial_load(Duration::from_secs(2)));
        assert!(sync.loaded_flag().load(Ordering::Acquire));
        assert!(
            tidb_sessionctx::variable::hook_state::RequireSecureTransport.load(Ordering::SeqCst),
            "persisted require_secure_transport=ON must sync into RequireSecureTransport atomic"
        );

        // Toggle to OFF and trigger a watch rebuild.
        on_flag.store(false, Ordering::SeqCst);
        tx.send(LoopEvent::Watch).unwrap();
        eventually(|| {
            !tidb_sessionctx::variable::hook_state::RequireSecureTransport.load(Ordering::SeqCst)
        });
        assert!(cb_hits.load(Ordering::SeqCst) >= 1);

        stop_and_join(sync);
        tidb_sessionctx::variable::hook_state::RequireSecureTransport
            .store(prev_rst, Ordering::SeqCst);
    }

    #[test]
    fn sysvar_loader_l1_bootstrap_version_and_l4_refusal_vs_transient_kv_error() {
        let _guard = SYSVAR_TEST_LOCK.lock();
        let _metric_lock = crate::UPGRADE_METRIC_TEST_LOCK.blocking_lock();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let tidb_table = Arc::new(RwLock::new(HashMap::from([(
            "tidb_server_version".to_owned(),
            "233".to_owned(),
        )])));
        let fail_mode = Arc::new(std::sync::atomic::AtomicU8::new(0));
        // 0 = healthy, 1 = transient KV timeout, 2 = transient row decode error, 3 = L4 schema incompat.
        let fail_mode_fetch = Arc::clone(&fail_mode);
        let fetch: Fetch = Box::new(move || match fail_mode_fetch.load(Ordering::SeqCst) {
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
        let (sync, tx) = SysVarSync::start_with_tables_and_guard(
            fetch,
            Arc::clone(&tidb_table),
            Arc::new(Mutex::new(MdlClusterState::default())),
            notifier(&rt),
            Duration::from_secs(3600),
            Some(Arc::clone(&guard)),
        );
        rt.block_on(sync.wait_initial_load(Duration::from_secs(2)));
        assert!(sync.is_loaded());
        assert!(!guard.is_refused());
        assert_eq!(
            crate::read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_BOOTSTRAP),
            1
        );

        // Downgrading tidb_server_version back to <= 232 clears L1 gauge.
        tidb_table
            .write()
            .insert("tidb_server_version".to_owned(), "232".to_owned());
        tx.send(LoopEvent::Tick).unwrap();
        eventually(|| {
            crate::read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_BOOTSTRAP) == 0
        });
        assert!(!guard.is_refused());

        // Transient KV failure preserves existing SysVarCache snapshot and NEVER triggers L4.
        fail_mode.store(1, Ordering::SeqCst);
        tx.send(LoopEvent::Tick).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        assert!(!guard.is_refused());
        assert_eq!(
            sync.cache().global_var("sql_mode").ok().as_deref(),
            Some("NO_ENGINE_SUBSTITUTION")
        );

        // Row-decode failure is ALSO transient: retains previous SysVarCache and does NOT refuse!
        fail_mode.store(2, Ordering::SeqCst);
        tx.send(LoopEvent::Tick).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        assert!(!guard.is_refused());
        assert_eq!(
            sync.cache().global_var("sql_mode").ok().as_deref(),
            Some("NO_ENGINE_SUBSTITUTION")
        );

        // Genuine core schema incompatibility triggers L4 node refusal (1105).
        fail_mode.store(3, Ordering::SeqCst);
        tx.send(LoopEvent::Tick).unwrap();
        eventually(|| guard.is_refused());
        let err = guard.check_admission().unwrap_err();
        assert_eq!(tidb_base::terror::to_sql_error(&err).code, 1105);
        assert_eq!(
            String::from_utf8_lossy(&tidb_base::terror::to_sql_error(&err).message),
            "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for mysql.global_variables: required column 'variable_name' missing"
        );
        assert_eq!(
            crate::read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            1
        );

        // Cluster repair clears L4 refusal automatically on the next tick.
        fail_mode.store(0, Ordering::SeqCst);
        tx.send(LoopEvent::Tick).unwrap();
        eventually(|| !guard.is_refused());
        assert_eq!(
            crate::read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            0
        );

        stop_and_join(sync);
    }
}
