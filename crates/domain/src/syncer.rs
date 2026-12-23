//! go-file: pkg/ddl/schemaver/syncer.go
//!
//! Node-side schema version syncer (`D06.5` Part 2c, spec §2.3.1).
//!
//! Ports only the 9 node-side follower methods of `pkg/ddl/schemaver/syncer.go`
//! (`NewEtcdSyncer`, `Init`, `Restart`, `UpdateSelfVersion`, `GlobalVersionCh`,
//! `WatchGlobalSchemaVer`, `Done`, `removeSelfVersionPath`, `Close`) backed by
//! [`EtcdBackend`]. DDL owner-only methods (`OwnerUpdateGlobalVersion`,
//! `WaitVersionSynced`, `SyncJobSchemaVerLoop`, `nodeVersions`) are intentionally
//! omitted so a read-only `tidb-rs` node never mutates cluster-global DDL owner state.
//!
//! Read-only safety invariants (spec §2.3.1 & §6 #2):
//! - `Init` strictly SKIPS Go's `Txn.If(CreateRevision(DDLGlobalSchemaVersion) == 0).Then(Put("0"))`
//!   CAS write; `tidb-rs` only watches `/tidb/ddl/global_schema_version`.
//! - Both `Init` and `Restart` unconditionally write `/tidb/ddl/all_schema_versions/<ddl_id> = "0"`
//!   attached to the 90s etcd session lease regardless of `EnableMDL`, matching Go's baseline
//!   protocol alongside live cluster `tidb_enable_metadata_lock` tracking via
//!   `Domain::init_mdl_variable_at` (Part 2e).

// Keep Go package-level constant names (M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use tidb_base::errors::{self, Error};
use tidb_sessionctx::variable::tidb_vars::EnableMDL;
use tokio::sync::{mpsc, watch};

use crate::infosync::{
    EtcdBackend, EtcdSession, NEW_SESSION_DEFAULT_RETRY_CNT, NEW_SESSION_RETRY_INTERVAL,
    delete_key_from_etcd, new_etcd_session_with_cancel,
};

/// Initial schema version written to `/tidb/ddl/all_schema_versions/<ddl_id>` on init/restart.
pub const InitialVersion: &str = "0";
/// Etcd key storing the cluster's latest global schema version (read/watched only by tidb-rs).
pub const DDLGlobalSchemaVersion: &str = "/tidb/ddl/global_schema_version";
/// Etcd prefix storing per-node schema versions when MDL is disabled (and initialized on startup).
pub const DDLAllSchemaVersions: &str = "/tidb/ddl/all_schema_versions";
/// Etcd prefix storing per-job, per-node schema versions when MDL is enabled:
/// `/tidb/ddl/all_schema_by_job_versions/<job-id>/<ddl-id>`.
pub const DDLAllSchemaVersionsByJob: &str = "/tidb/ddl/all_schema_by_job_versions";
/// Etcd session TTL in seconds (`pkg/ddl/util/util.go:67`, `util.SessionTTL`).
pub const DDL_SESSION_TTL: i64 = 90;
/// Default retry count for etcd key operations (`pkg/ddl/schemaver/syncer.go:48`).
pub const KEY_OP_DEFAULT_RETRY_CNT: usize = 3;
/// Default timeout for each etcd key operation (`pkg/ddl/util/util.go:54`).
pub const KEY_OP_DEFAULT_TIMEOUT: Duration = Duration::from_secs(2);
/// Retry interval between etcd key operation attempts (`pkg/ddl/util/util.go:56`).
pub const KEY_OP_RETRY_INTERVAL: Duration = Duration::from_millis(30);

/// Default backoff before retrying a failed `WatchGlobalSchemaVer` rewatch attempt.
const DEFAULT_REWATCH_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Notification delivered by [`SchemaSyncer::recv_global_version`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GlobalVersionEvent {
    /// `/tidb/ddl/global_schema_version` received an update event (`ok == true` in Go).
    Updated,
    /// The underlying watch stream closed and requires [`SchemaSyncer::watch_global_schema_ver`]
    /// (`ok == false` in Go).
    Closed,
}

/// Node-side schema version synchronization protocol (`pkg/ddl/schemaver.Syncer` follower subset).
pub trait SchemaSyncer: Send + Sync {
    /// Creates the etcd session, starts watching `/tidb/ddl/global_schema_version`, and
    /// initializes `/tidb/ddl/all_schema_versions/<ddl_id> = "0"` on the session lease.
    // glue: schemaver.Syncer.Init
    fn init(&self) -> BoxFuture<'_, Result<(), Error>>;

    /// Waits for the next `/tidb/ddl/global_schema_version` notification or watch-stream close.
    /// Cancel-safe for use inside `tokio::select!`.
    // glue: schemaver.Syncer.GlobalVersionCh receive
    fn recv_global_version(&self) -> BoxFuture<'_, GlobalVersionEvent>;

    /// Asynchronously re-establishes the `/tidb/ddl/global_schema_version` watch without
    /// blocking or busy-spinning [`Self::recv_global_version`].
    // glue: schemaver.Syncer.WatchGlobalSchemaVer
    fn watch_global_schema_ver(&self);

    /// Reports this node's schema version to etcd:
    /// - `EnableMDL == true`: CAS PUT `/tidb/ddl/all_schema_by_job_versions/<job_id>/<ddl_id>`
    ///   without lease;
    /// - `EnableMDL == false`: PUT `/tidb/ddl/all_schema_versions/<ddl_id>` with session lease.
    // glue: schemaver.Syncer.UpdateSelfVersion
    fn update_self_version(&self, job_id: i64, version: i64) -> BoxFuture<'_, Result<(), Error>>;

    /// Returns a watch receiver for the active session's lifecycle; becomes `true` (or closes)
    /// when the etcd session is lost.
    // glue: schemaver.Syncer.Done
    fn done(&self) -> watch::Receiver<bool>;

    /// Creates a fresh 90s etcd session and unconditionally re-writes
    /// `/tidb/ddl/all_schema_versions/<ddl_id> = "0"` on the new lease.
    // glue: schemaver.Syncer.Restart
    fn restart(&self) -> BoxFuture<'_, Result<(), Error>>;

    /// Deletes `/tidb/ddl/all_schema_versions/<ddl_id>` and revokes the active session lease.
    // glue: schemaver.Syncer.removeSelfVersionPath
    fn remove_self_version_path(&self) -> BoxFuture<'_, Result<(), Error>>;

    /// Deletes `/tidb/ddl/all_schema_versions/<ddl_id>` and revokes the active session lease on
    /// L2/L4 node-level refusal without permanently closing the syncer, allowing [`Self::restart`]
    /// to re-establish membership upon auto-recovery.
    // glue: D06.5 Part 2d dual-lease revocation on node refusal
    fn revoke_session(&self) -> BoxFuture<'_, ()>;

    /// Shuts down the watcher and removes this node's self-version path from etcd.
    // glue: schemaver.Syncer.Close
    fn close(&self) -> BoxFuture<'_, ()>;
}

/// Waits until a `watch::Receiver<bool>` observes `true` or its sender drops.
/// Unlike bare `rx.changed().await`, this never misses a `true` already stored before cloning.
// glue: missed-wakeup-safe watch::Receiver<bool> wait helper
pub(crate) async fn wait_watch_true(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow_and_update() {
        return;
    }
    loop {
        match rx.changed().await {
            Ok(()) => {
                if *rx.borrow_and_update() {
                    return;
                }
            }
            Err(_) => return,
        }
    }
}

/// Callback invoked on every `/tidb/ddl/global_schema_version` watch update event.
pub type OnGlobalVersionFn = Arc<dyn Fn() + Send + Sync>;

/// Guard that resets the rewatching flag and observes `tidb_ddl_deploy_syncer_duration_seconds`
/// (`type="rewatch", result="ok"`) once per `rewatch` task, matching Go's `defer` in
/// `WatchGlobalSchemaVer`.
// glue: RAII guard for deduplicating concurrent rewatches and recording rewatch duration on exit
struct RewatchGuard {
    flag: Arc<AtomicBool>,
    start_time: Instant,
}

impl Drop for RewatchGuard {
    // glue: release rewatching flag and record rewatch metric on task exit
    fn drop(&mut self) {
        tidb_metrics::deploy_syncer_duration(
            tidb_metrics::SYNCER_REWATCH,
            true,
            self.start_time.elapsed(),
        );
        self.flag.store(false, Ordering::Release);
    }
}

/// Asynchronous watcher adapter mirroring `pkg/ddl/util/watcher.go` without busy-spinning
/// while a rewatch is in progress.
struct GlobalVerWatcher {
    event_rx: tokio::sync::Mutex<mpsc::Receiver<GlobalVersionEvent>>,
    event_tx: mpsc::Sender<GlobalVersionEvent>,
    rewatching: Arc<AtomicBool>,
    cancel_forwarder: Mutex<Option<watch::Sender<bool>>>,
    on_global_version: RwLock<Option<OnGlobalVersionFn>>,
}

impl GlobalVerWatcher {
    // glue: util.NewWatcher
    fn new() -> Self {
        let (event_tx, event_rx) = mpsc::channel(16);
        Self {
            event_rx: tokio::sync::Mutex::new(event_rx),
            event_tx,
            rewatching: Arc::new(AtomicBool::new(false)),
            cancel_forwarder: Mutex::new(None),
            on_global_version: RwLock::new(None),
        }
    }

    // glue: set optional global-version fan-out callback
    fn set_on_global_version(&self, cb: OnGlobalVersionFn) {
        *self.on_global_version.write() = Some(cb);
    }

    // glue: install a backend watch receiver and spawn its forwarding task
    fn install_receiver(
        &self,
        mut backend_rx: mpsc::Receiver<()>,
        mut closed_rx: watch::Receiver<bool>,
        rt_handle: Option<tokio::runtime::Handle>,
    ) {
        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        if let Some(prev) = self.cancel_forwarder.lock().replace(cancel_tx) {
            prev.send_replace(true);
        }
        let event_tx = self.event_tx.clone();
        let on_global_version = self.on_global_version.read().as_ref().map(Arc::clone);
        let fut = async move {
            loop {
                tokio::select! {
                    biased;
                    _ = wait_watch_true(&mut closed_rx) => break,
                    _ = wait_watch_true(&mut cancel_rx) => break,
                    ev = backend_rx.recv() => {
                        match ev {
                            Some(()) => {
                                if let Some(cb) = &on_global_version {
                                    cb();
                                }
                                // Coalesce bursts while preserving at least one pending reload.
                                let _ = event_tx.try_send(GlobalVersionEvent::Updated);
                            }
                            None => {
                                // Deliver exactly one Closed event unless canceled/closed.
                                tokio::select! {
                                    biased;
                                    _ = wait_watch_true(&mut closed_rx) => {}
                                    _ = wait_watch_true(&mut cancel_rx) => {}
                                    _ = event_tx.send(GlobalVersionEvent::Closed) => {}
                                }
                                break;
                            }
                        }
                    }
                }
            }
        };
        if let Some(handle) = rt_handle {
            handle.spawn(fut);
        } else {
            tokio::spawn(fut);
        }
    }

    // glue: util.watcher.Watch
    async fn watch(
        &self,
        etcd: &dyn EtcdBackend,
        key: &str,
        closed_rx: watch::Receiver<bool>,
        rt_handle: Option<tokio::runtime::Handle>,
    ) -> Result<(), Error> {
        let backend_rx = etcd.watch_key(key).await?;
        self.install_receiver(backend_rx, closed_rx, rt_handle);
        Ok(())
    }

    // glue: util.watcher.Rewatch
    fn rewatch(
        self: &Arc<Self>,
        etcd: Arc<dyn EtcdBackend>,
        key: String,
        mut closed_rx: watch::Receiver<bool>,
        rt_handle: Option<tokio::runtime::Handle>,
        retry_interval: Duration,
    ) {
        // Cancel any previous forwarder immediately (Go: `w.wCh = nil`) so no stale Closed
        // event fires while the rewatch task is connecting.
        if let Some(prev) = self.cancel_forwarder.lock().take() {
            prev.send_replace(true);
        }
        if self.rewatching.swap(true, Ordering::AcqRel) {
            return;
        }
        let watcher = Arc::clone(self);
        let flag = Arc::clone(&self.rewatching);
        let spawn_handle = rt_handle.clone();
        let fut = async move {
            let _guard = RewatchGuard {
                flag,
                start_time: Instant::now(),
            };
            loop {
                if *closed_rx.borrow_and_update() {
                    return;
                }
                let watch_res = tokio::select! {
                    biased;
                    _ = wait_watch_true(&mut closed_rx) => return,
                    res = etcd.watch_key(&key) => res,
                };
                match watch_res {
                    Ok(backend_rx) => {
                        watcher.install_receiver(backend_rx, closed_rx, rt_handle);
                        tidb_base::log_info!(
                            "syncer rewatch global info finished",
                            "category" => "ddl",
                        );
                        return;
                    }
                    Err(_) => {
                        tokio::select! {
                            biased;
                            _ = wait_watch_true(&mut closed_rx) => return,
                            _ = tokio::time::sleep(retry_interval) => {}
                        }
                    }
                }
            }
        };
        if let Some(handle) = spawn_handle {
            handle.spawn(fut);
        } else {
            tokio::spawn(fut);
        }
    }

    // glue: cancel active forwarder on syncer close
    fn stop(&self) {
        if let Some(prev) = self.cancel_forwarder.lock().take() {
            prev.send_replace(true);
        }
    }

    // glue: cancel-safe receive of GlobalVersionEvent
    async fn recv(&self) -> GlobalVersionEvent {
        let mut rx = self.event_rx.lock().await;
        match rx.recv().await {
            Some(ev) => ev,
            None => std::future::pending().await,
        }
    }
}

/// Etcd-backed node-side schema version syncer (`pkg/ddl/schemaver.etcdSyncer` follower subset).
pub struct EtcdSchemaSyncer {
    ddl_id: String,
    self_schema_ver_path: String,
    etcd: Arc<dyn EtcdBackend>,
    session: RwLock<Option<EtcdSession>>,
    revoked_for_refusal: AtomicBool,
    never_done_tx: watch::Sender<bool>,
    watcher: Arc<GlobalVerWatcher>,
    closed_tx: watch::Sender<bool>,
    rt_handle: Option<tokio::runtime::Handle>,
    rewatch_retry_interval: Duration,
    session_retry_interval: Duration,
    /// Optional per-instance MDL flag override; `None` reads process-global [`EnableMDL`].
    mdl_flag: Option<Arc<AtomicBool>>,
}

/// `NewEtcdSyncer` creates a node-side [`EtcdSchemaSyncer`].
// go: NewEtcdSyncer L2 (follower-only: omits owner-only jobNodeVersions tracking)
pub fn new_etcd_syncer(etcd: Arc<dyn EtcdBackend>, ddl_id: impl Into<String>) -> EtcdSchemaSyncer {
    let ddl_id = ddl_id.into();
    let self_schema_ver_path = format!("{DDLAllSchemaVersions}/{ddl_id}");
    let (never_done_tx, _) = watch::channel(false);
    let (closed_tx, _) = watch::channel(false);
    EtcdSchemaSyncer {
        ddl_id,
        self_schema_ver_path,
        etcd,
        session: RwLock::new(None),
        revoked_for_refusal: AtomicBool::new(false),
        never_done_tx,
        watcher: Arc::new(GlobalVerWatcher::new()),
        closed_tx,
        rt_handle: None,
        rewatch_retry_interval: DEFAULT_REWATCH_RETRY_INTERVAL,
        session_retry_interval: NEW_SESSION_RETRY_INTERVAL,
        mdl_flag: None,
    }
}

impl EtcdSchemaSyncer {
    /// Sets the Tokio runtime handle on which watch/rewatch tasks are spawned
    /// (typically `ControlRuntime`).
    // glue: ControlRuntime handle injection for watch tasks
    pub fn with_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.rt_handle = Some(handle);
        self
    }

    /// Injects an explicit MDL toggle flag instead of reading process-global [`EnableMDL`].
    // glue: per-instance EnableMDL override for test isolation
    pub fn with_mdl_flag(mut self, flag: Arc<AtomicBool>) -> Self {
        self.mdl_flag = Some(flag);
        self
    }

    // glue: read injected MDL flag or fall back to process-global EnableMDL
    fn is_mdl_enabled(&self) -> bool {
        match &self.mdl_flag {
            Some(flag) => flag.load(Ordering::SeqCst),
            None => EnableMDL.load(Ordering::SeqCst),
        }
    }

    /// Registers a callback invoked on every `/tidb/ddl/global_schema_version` watch event,
    /// allowing coexisting consumers (such as `poc-domain`'s `Registry`) to wake immediately
    /// while keeping a single etcd watch.
    // glue: single-watch wake fan-out for coexisting PoC Registry
    pub fn with_on_global_version(self, cb: OnGlobalVersionFn) -> Self {
        self.watcher.set_on_global_version(cb);
        self
    }

    /// Overrides the backoff between failed rewatch attempts (for deterministic tests).
    // glue: test hook for fast rewatch retry
    #[cfg(test)]
    fn with_rewatch_retry_interval(mut self, interval: Duration) -> Self {
        self.rewatch_retry_interval = interval;
        self
    }

    /// Overrides `util.NewSession` retry backoff (default 200ms) for fast deterministic tests.
    // glue: test hook for fast session retry
    #[cfg(test)]
    fn with_session_retry_interval(mut self, interval: Duration) -> Self {
        self.session_retry_interval = interval;
        self
    }

    /// Returns the active etcd session lease ID if initialized.
    // glue: active lease ID accessor for tests
    #[cfg(test)]
    fn lease_id(&self) -> Option<i64> {
        self.session.read().as_ref().map(EtcdSession::lease)
    }

    /// `Init` initializes the 90s etcd session, watches `/tidb/ddl/global_schema_version`,
    /// and unconditionally writes `/tidb/ddl/all_schema_versions/<ddl_id> = "0"` on the lease.
    ///
    /// Read-only safety (D06.5 spec §2.3.1 & §6 #2): strictly skips Go's CAS initialization
    /// of `/tidb/ddl/global_schema_version` to `"0"`.
    // go: etcdSyncer.Init L2 (read-only node skips CAS put on DDLGlobalSchemaVersion)
    pub async fn init(&self) -> Result<(), Error> {
        let start_time = Instant::now();
        let res = self.init_inner().await;
        tidb_metrics::deploy_syncer_duration(
            tidb_metrics::SYNCER_INIT,
            res.is_ok(),
            start_time.elapsed(),
        );
        res
    }

    // glue: inner body of etcdSyncer.Init
    async fn init_inner(&self) -> Result<(), Error> {
        let mut closed_rx = self.closed_tx.subscribe();
        let log_prefix = format!("[ddl-syncer] {}", self.self_schema_ver_path);
        let session = new_etcd_session_with_cancel(
            self.etcd.as_ref(),
            &log_prefix,
            Some(NEW_SESSION_DEFAULT_RETRY_CNT),
            DDL_SESSION_TTL,
            self.session_retry_interval,
            Some(&mut closed_rx),
        )
        .await?;
        let lease_id = session.lease();
        *self.session.write() = Some(session);
        self.revoked_for_refusal.store(false, Ordering::Release);

        if let Err(err) = self
            .watcher
            .watch(
                self.etcd.as_ref(),
                DDLGlobalSchemaVersion,
                self.closed_tx.subscribe(),
                self.rt_handle.clone(),
            )
            .await
        {
            if let Some(s) = self.session.write().take() {
                s.stop();
            }
            return Err(err);
        }

        // Unconditionally write selfSchemaVerPath = "0" on the lease regardless of EnableMDL.
        if let Err(err) = put_kv_to_etcd(
            self.etcd.as_ref(),
            Some(KEY_OP_DEFAULT_RETRY_CNT),
            &self.self_schema_ver_path,
            InitialVersion,
            Some(lease_id),
            &mut closed_rx,
        )
        .await
        {
            self.watcher.stop();
            if let Some(s) = self.session.write().take() {
                s.stop();
            }
            return Err(err);
        }
        Ok(())
    }

    /// `Done` returns a watch receiver that signals `true` (or closes) when the active etcd
    /// session ends.
    // go: etcdSyncer.Done L1
    pub fn done(&self) -> watch::Receiver<bool> {
        // log-skip: pkg/ddl/schemaver/syncer.go:235 failpoint ErrorMockSessionDone not ported
        match self.session.read().as_ref() {
            Some(session) => session.done(),
            None if self.revoked_for_refusal.load(Ordering::Acquire) => {
                let (_tx, rx) = watch::channel(true);
                rx
            }
            None => self.never_done_tx.subscribe(),
        }
    }

    /// `Restart` creates a fresh 90s etcd session and unconditionally writes
    /// `/tidb/ddl/all_schema_versions/<ddl_id> = "0"` on the new lease.
    // go: etcdSyncer.Restart L1
    pub async fn restart(&self) -> Result<(), Error> {
        let start_time = Instant::now();
        let res = self.restart_inner().await;
        tidb_metrics::deploy_syncer_duration(
            tidb_metrics::SYNCER_RESTART,
            res.is_ok(),
            start_time.elapsed(),
        );
        res
    }

    // glue: inner body of etcdSyncer.Restart
    async fn restart_inner(&self) -> Result<(), Error> {
        let mut closed_rx = self.closed_tx.subscribe();
        let log_prefix = format!("[ddl-syncer] {}", self.self_schema_ver_path);
        // Go syncer.go:252: util.NewSessionRetryUnlimited
        let session = new_etcd_session_with_cancel(
            self.etcd.as_ref(),
            &log_prefix,
            None,
            DDL_SESSION_TTL,
            self.session_retry_interval,
            Some(&mut closed_rx),
        )
        .await?;
        let lease_id = session.lease();
        if let Some(old) = self.session.write().replace(session) {
            old.stop();
        }
        self.revoked_for_refusal.store(false, Ordering::Release);

        // Unconditionally write selfSchemaVerPath = "0" on the new lease regardless of EnableMDL
        // with Go syncer.go:260 `putKeyRetryUnlimited` bounded by `KEY_OP_DEFAULT_TIMEOUT` (2s).
        tokio::time::timeout(
            KEY_OP_DEFAULT_TIMEOUT,
            put_kv_to_etcd(
                self.etcd.as_ref(),
                None,
                &self.self_schema_ver_path,
                InitialVersion,
                Some(lease_id),
                &mut closed_rx,
            ),
        )
        .await
        .map_err(|_| errors::new("context deadline exceeded"))?
    }

    /// `GlobalVersionCh` awaits the next `/tidb/ddl/global_schema_version` update or watch close.
    // go: etcdSyncer.GlobalVersionCh L2 (async receive adapter replacing raw WatchChan)
    pub async fn recv_global_version(&self) -> GlobalVersionEvent {
        self.watcher.recv().await
    }

    /// `WatchGlobalSchemaVer` asynchronously rewatches `/tidb/ddl/global_schema_version`.
    // go: etcdSyncer.WatchGlobalSchemaVer L1
    pub fn watch_global_schema_ver(&self) {
        self.watcher.rewatch(
            Arc::clone(&self.etcd),
            DDLGlobalSchemaVersion.to_owned(),
            self.closed_tx.subscribe(),
            self.rt_handle.clone(),
            self.rewatch_retry_interval,
        );
    }

    /// `UpdateSelfVersion` reports `version` to etcd (job-scoped CAS key when `EnableMDL` is on;
    /// lease-bound `selfSchemaVerPath` when `EnableMDL` is off) and observes
    /// `tidb_ddl_update_self_ver_duration_seconds`.
    // go: etcdSyncer.UpdateSelfVersion L1
    pub async fn update_self_version(&self, job_id: i64, version: i64) -> Result<(), Error> {
        let start_time = Instant::now();
        let ver = version.to_string();
        let mut closed_rx = self.closed_tx.subscribe();
        let res = if self.is_mdl_enabled() {
            let path = format!("{DDLAllSchemaVersionsByJob}/{job_id}/{}", self.ddl_id);
            put_kv_to_etcd_mono(
                self.etcd.as_ref(),
                KEY_OP_DEFAULT_RETRY_CNT,
                &path,
                &ver,
                None,
                &mut closed_rx,
            )
            .await
        } else {
            let lease_id = self
                .session
                .read()
                .as_ref()
                .map(EtcdSession::lease)
                .ok_or_else(|| errors::new("schema syncer session is not initialized"))?;
            // Go syncer.go:287: `putKeyRetryUnlimited` bounded by `KEY_OP_DEFAULT_TIMEOUT` (2s).
            tokio::time::timeout(
                KEY_OP_DEFAULT_TIMEOUT,
                put_kv_to_etcd(
                    self.etcd.as_ref(),
                    None,
                    &self.self_schema_ver_path,
                    &ver,
                    Some(lease_id),
                    &mut closed_rx,
                ),
            )
            .await
            .map_err(|_| errors::new("context deadline exceeded"))
            .and_then(|r| r)
        };
        tidb_metrics::update_self_version_duration(res.is_ok(), start_time.elapsed());
        res
    }

    /// `removeSelfVersionPath` deletes `/tidb/ddl/all_schema_versions/<ddl_id>` and observes
    /// `tidb_ddl_deploy_syncer_duration_seconds{type="clear"}`.
    // go: etcdSyncer.removeSelfVersionPath L1
    pub async fn remove_self_version_path(&self) -> Result<(), Error> {
        let start_time = Instant::now();
        let res = delete_key_from_etcd(
            self.etcd.as_ref(),
            &self.self_schema_ver_path,
            KEY_OP_DEFAULT_RETRY_CNT,
            KEY_OP_DEFAULT_TIMEOUT,
        )
        .await;
        tidb_metrics::deploy_syncer_duration(
            tidb_metrics::SYNCER_CLEAR,
            res.is_ok(),
            start_time.elapsed(),
        );
        res
    }

    /// Removes `/tidb/ddl/all_schema_versions/<ddl_id>` and revokes the active session lease on
    /// L2/L4 node-level refusal without permanently closing `watcher` or `closed_tx`, allowing
    /// [`Self::restart`] to re-establish membership on recovery.
    // glue: dual-lease revocation on L2/L4 refusal (preserves recovery via restart)
    pub async fn revoke_session(&self) {
        self.revoked_for_refusal.store(true, Ordering::Release);
        if let Err(err) = self.remove_self_version_path().await {
            tidb_base::log_error!(
                "remove self version path failed",
                "category" => "ddl",
                "error" => &err,
            );
        }
        let taken_session = self.session.write().take();
        if let Some(session) = taken_session {
            let lease_id = session.lease();
            session.stop();
            let _ = self
                .etcd
                .revoke_lease(lease_id, KEY_OP_DEFAULT_TIMEOUT)
                .await;
        }
    }

    /// `Close` stops the watcher, removes this node's self-version path from etcd, and stops /
    /// revokes the active etcd session lease.
    // go: etcdSyncer.Close L1
    pub async fn close(&self) {
        self.closed_tx.send_replace(true);
        self.watcher.stop();
        if let Err(err) = self.remove_self_version_path().await {
            tidb_base::log_error!(
                "remove self version path failed",
                "category" => "ddl",
                "error" => &err,
            );
        }
        // glue: stop keepalive and revoke lease on close outside SYNCER_CLEAR timing
        let taken_session = self.session.write().take();
        if let Some(session) = taken_session {
            let lease_id = session.lease();
            session.stop();
            let _ = self
                .etcd
                .revoke_lease(lease_id, KEY_OP_DEFAULT_TIMEOUT)
                .await;
        }
    }
}

impl SchemaSyncer for EtcdSchemaSyncer {
    // glue: SchemaSyncer.init delegation
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(EtcdSchemaSyncer::init(self))
    }

    // glue: SchemaSyncer.recv_global_version delegation
    fn recv_global_version(&self) -> BoxFuture<'_, GlobalVersionEvent> {
        Box::pin(EtcdSchemaSyncer::recv_global_version(self))
    }

    // glue: SchemaSyncer.watch_global_schema_ver delegation
    fn watch_global_schema_ver(&self) {
        EtcdSchemaSyncer::watch_global_schema_ver(self)
    }

    // glue: SchemaSyncer.update_self_version delegation
    fn update_self_version(&self, job_id: i64, version: i64) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(EtcdSchemaSyncer::update_self_version(self, job_id, version))
    }

    // glue: SchemaSyncer.done delegation
    fn done(&self) -> watch::Receiver<bool> {
        EtcdSchemaSyncer::done(self)
    }

    // glue: SchemaSyncer.restart delegation
    fn restart(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(EtcdSchemaSyncer::restart(self))
    }

    // glue: SchemaSyncer.remove_self_version_path delegation
    fn remove_self_version_path(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(EtcdSchemaSyncer::remove_self_version_path(self))
    }

    // glue: SchemaSyncer.revoke_session delegation
    fn revoke_session(&self) -> BoxFuture<'_, ()> {
        Box::pin(EtcdSchemaSyncer::revoke_session(self))
    }

    // glue: SchemaSyncer.close delegation
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(EtcdSchemaSyncer::close(self))
    }
}

// ---------------------------------------------------------------------------
// Etcd retry helpers (mirroring pkg/ddl/util/util.go)
// ---------------------------------------------------------------------------

// glue: util.PutKVToEtcd retry wrapper (`retry_cnt = None` mirrors `putKeyRetryUnlimited`)
async fn put_kv_to_etcd(
    etcd: &dyn EtcdBackend,
    retry_cnt: Option<usize>,
    key: &str,
    val: &str,
    lease: Option<i64>,
    closed_rx: &mut watch::Receiver<bool>,
) -> Result<(), Error> {
    let mut last_err = None;
    let mut attempt = 0usize;
    loop {
        if let Some(max) = retry_cnt
            && attempt >= max.max(1)
        {
            break;
        }
        if *closed_rx.borrow_and_update() {
            return Err(errors::new("schema syncer is closed"));
        }
        match etcd.put(key, val, lease, KEY_OP_DEFAULT_TIMEOUT).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                tidb_base::log_warn!(
                    "etcd-cli put kv failed",
                    "category" => "ddl",
                    "key" => key,
                    "value" => val,
                    "error" => &err,
                    "retryCnt" => attempt,
                );
                last_err = Some(err);
                attempt += 1;
                if retry_cnt.is_some_and(|max| attempt >= max.max(1)) {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = wait_watch_true(closed_rx) => return Err(errors::new("schema syncer is closed")),
                    _ = tokio::time::sleep(KEY_OP_RETRY_INTERVAL) => {}
                }
            }
        }
    }
    Err(last_err.unwrap_or_else(|| errors::new("put kv to etcd failed")))
}

// glue: util.PutKVToEtcdMono CAS retry wrapper
async fn put_kv_to_etcd_mono(
    etcd: &dyn EtcdBackend,
    retry_cnt: usize,
    key: &str,
    val: &str,
    lease: Option<i64>,
    closed_rx: &mut watch::Receiver<bool>,
) -> Result<(), Error> {
    let mut last_err = None;
    for attempt in 0..retry_cnt.max(1) {
        if *closed_rx.borrow_and_update() {
            return Err(errors::new("schema syncer is closed"));
        }
        let err = match etcd
            .put_mono_once(key, val, lease, KEY_OP_DEFAULT_TIMEOUT)
            .await
        {
            Ok(true) => return Ok(()),
            Ok(false) => errors::new("performing compare-and-swap during PutKVToEtcd failed"),
            Err(e) => e,
        };
        tidb_base::log_warn!(
            "etcd-cli put kv failed",
            "category" => "ddl",
            "key" => key,
            "value" => val,
            "error" => &err,
            "retryCnt" => attempt,
        );
        last_err = Some(err);
        if attempt + 1 < retry_cnt {
            tokio::select! {
                biased;
                _ = wait_watch_true(closed_rx) => return Err(errors::new("schema syncer is closed")),
                _ = tokio::time::sleep(KEY_OP_RETRY_INTERVAL) => {}
            }
        }
    }
    Err(last_err.unwrap_or_else(|| errors::new("put kv mono to etcd failed")))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::TEST_GLOBAL_LOCK;
    use crate::infosync::EtcdKv;

    #[derive(Default)]
    struct MockSyncerEtcdState {
        kvs: BTreeMap<String, (Vec<u8>, Option<i64>)>,
        next_lease_id: i64,
        session_ttls: Vec<i64>,
        session_done_txs: Vec<watch::Sender<bool>>,
        session_stop_rxs: Vec<watch::Receiver<bool>>,
        revoked_leases: Vec<i64>,
        watch_keys: Vec<String>,
        watch_senders: Vec<Option<mpsc::Sender<()>>>,
        fail_watch_remaining: usize,
        fail_mono_cas_remaining: usize,
        fail_session_remaining: usize,
        fail_plain_put_remaining: usize,
        fail_revoke: bool,
        mono_put_calls: usize,
        plain_put_calls: usize,
        session_calls: usize,
    }

    struct MockSyncerEtcd {
        state: Mutex<MockSyncerEtcdState>,
    }

    impl MockSyncerEtcd {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Mutex::new(MockSyncerEtcdState {
                    next_lease_id: 1000,
                    ..Default::default()
                }),
            })
        }

        fn get_kv(&self, key: &str) -> Option<(String, Option<i64>)> {
            self.state
                .lock()
                .kvs
                .get(key)
                .map(|(v, l)| (String::from_utf8_lossy(v).into_owned(), *l))
        }

        fn send_watch_event(&self) {
            let senders: Vec<mpsc::Sender<()>> = self
                .state
                .lock()
                .watch_senders
                .iter()
                .flatten()
                .cloned()
                .collect();
            for tx in senders {
                let _ = tx.try_send(());
            }
        }

        fn close_active_watches(&self) {
            let mut st = self.state.lock();
            for slot in &mut st.watch_senders {
                slot.take();
            }
        }

        fn expire_latest_session(&self) {
            let st = self.state.lock();
            if let Some(tx) = st.session_done_txs.last() {
                tx.send_replace(true);
            }
        }
    }

    impl EtcdBackend for MockSyncerEtcd {
        fn endpoints(&self) -> Vec<String> {
            vec!["127.0.0.1:2379".to_owned()]
        }

        fn get(
            &self,
            key: &str,
            prefix: bool,
            _first_create: bool,
            _timeout: Duration,
        ) -> BoxFuture<'_, Result<Vec<EtcdKv>, Error>> {
            let key = key.to_owned();
            Box::pin(async move {
                let st = self.state.lock();
                let out = if prefix {
                    st.kvs
                        .iter()
                        .filter(|(k, _)| k.starts_with(&key))
                        .map(|(k, (v, _))| EtcdKv {
                            key: k.as_bytes().to_vec(),
                            value: v.clone(),
                        })
                        .collect()
                } else {
                    st.kvs
                        .get(&key)
                        .map(|(v, _)| {
                            vec![EtcdKv {
                                key: key.as_bytes().to_vec(),
                                value: v.clone(),
                            }]
                        })
                        .unwrap_or_default()
                };
                Ok(out)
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
                st.plain_put_calls += 1;
                if st.fail_plain_put_remaining > 0 {
                    st.fail_plain_put_remaining -= 1;
                    return Err(errors::new("injected plain put failure"));
                }
                st.kvs.insert(key, (value, lease));
                Ok(())
            })
        }

        fn put_mono_once(
            &self,
            key: &str,
            value: &str,
            lease: Option<i64>,
            _timeout: Duration,
        ) -> BoxFuture<'_, Result<bool, Error>> {
            let key = key.to_owned();
            let value = value.as_bytes().to_vec();
            Box::pin(async move {
                let mut st = self.state.lock();
                st.mono_put_calls += 1;
                if st.fail_mono_cas_remaining > 0 {
                    st.fail_mono_cas_remaining -= 1;
                    return Ok(false);
                }
                st.kvs.insert(key, (value, lease));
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

        fn new_session(&self, ttl_secs: i64) -> BoxFuture<'_, Result<EtcdSession, Error>> {
            Box::pin(async move {
                let mut st = self.state.lock();
                st.session_calls += 1;
                if st.fail_session_remaining > 0 {
                    st.fail_session_remaining -= 1;
                    return Err(errors::new("injected session failure"));
                }
                st.next_lease_id += 1;
                let lease_id = st.next_lease_id;
                st.session_ttls.push(ttl_secs);
                let (done_tx, done_rx) = watch::channel(false);
                let (stop_tx, stop_rx) = watch::channel(false);
                st.session_done_txs.push(done_tx);
                st.session_stop_rxs.push(stop_rx);
                Ok(EtcdSession::new(lease_id, done_rx, Some(stop_tx)))
            })
        }

        fn revoke_lease(
            &self,
            lease_id: i64,
            _timeout: Duration,
        ) -> BoxFuture<'_, Result<(), Error>> {
            Box::pin(async move {
                let mut st = self.state.lock();
                if st.fail_revoke {
                    return Err(errors::new("injected revoke failure"));
                }
                st.revoked_leases.push(lease_id);
                st.kvs.retain(|_, (_, lease)| *lease != Some(lease_id));
                Ok(())
            })
        }

        fn watch_key(&self, key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
            let key = key.to_owned();
            Box::pin(async move {
                let mut st = self.state.lock();
                st.watch_keys.push(key);
                if st.fail_watch_remaining > 0 {
                    st.fail_watch_remaining -= 1;
                    return Err(errors::new("injected watch failure"));
                }
                let (tx, rx) = mpsc::channel(16);
                st.watch_senders.push(Some(tx));
                Ok(rx)
            })
        }

        fn watch_prefix(&self, key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
            self.watch_key(key)
        }
    }

    #[tokio::test]
    async fn init_skips_global_version_write_and_writes_self_version_even_with_mdl() {
        let _lock = TEST_GLOBAL_LOCK.lock().await;
        let etcd = MockSyncerEtcd::new();
        let syncer = new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-1")
            .with_mdl_flag(Arc::new(AtomicBool::new(true)));

        let init_before = tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_INIT, true);
        syncer.init().await.unwrap();

        // Read-only safety: NEVER writes /tidb/ddl/global_schema_version.
        assert_eq!(etcd.get_kv(DDLGlobalSchemaVersion), None);
        // Unconditionally writes /tidb/ddl/all_schema_versions/<ddl_id> = "0" with 90s lease
        // even when EnableMDL == true (required for online MDL ON -> OFF transition).
        let lease_id = syncer.lease_id().expect("session lease created");
        assert_eq!(
            etcd.get_kv("/tidb/ddl/all_schema_versions/node-1"),
            Some(("0".to_owned(), Some(lease_id)))
        );
        assert_eq!(etcd.state.lock().session_ttls, vec![DDL_SESSION_TTL]);
        assert_eq!(
            etcd.state.lock().watch_keys,
            vec![DDLGlobalSchemaVersion.to_owned()]
        );
        assert_eq!(
            tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_INIT, true),
            init_before + 1
        );

        syncer.close().await;
    }

    #[tokio::test]
    async fn restart_creates_new_90s_session_and_unconditionally_writes_self_path() {
        let _lock = TEST_GLOBAL_LOCK.lock().await;
        let etcd = MockSyncerEtcd::new();
        let syncer = new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-2")
            .with_mdl_flag(Arc::new(AtomicBool::new(true)));
        syncer.init().await.unwrap();
        let old_lease = syncer.lease_id().unwrap();

        // Simulate session loss.
        let mut old_done = syncer.done();
        assert!(!*old_done.borrow());
        etcd.expire_latest_session();
        wait_watch_true(&mut old_done).await;

        let restart_before =
            tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_RESTART, true);
        syncer.restart().await.unwrap();
        let new_lease = syncer.lease_id().unwrap();
        assert_ne!(new_lease, old_lease);
        assert!(!*syncer.done().borrow());
        assert_eq!(
            etcd.get_kv("/tidb/ddl/all_schema_versions/node-2"),
            Some(("0".to_owned(), Some(new_lease)))
        );
        assert_eq!(
            etcd.state.lock().session_ttls,
            vec![DDL_SESSION_TTL, DDL_SESSION_TTL]
        );
        assert_eq!(
            tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_RESTART, true),
            restart_before + 1
        );

        syncer.close().await;
    }

    #[tokio::test]
    async fn update_self_version_routes_by_enable_mdl_and_observes_metrics() {
        let _lock = TEST_GLOBAL_LOCK.lock().await;
        let etcd = MockSyncerEtcd::new();
        let mdl_flag = Arc::new(AtomicBool::new(true));
        let syncer = new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-3")
            .with_mdl_flag(Arc::clone(&mdl_flag));
        syncer.init().await.unwrap();
        let lease_id = syncer.lease_id().unwrap();

        // MDL enabled -> CAS put to /tidb/ddl/all_schema_by_job_versions/<job>/<ddl_id>, no lease.
        {
            mdl_flag.store(true, Ordering::SeqCst);
            etcd.state.lock().fail_mono_cas_remaining = 1; // Exercise retry once before succeeding.
            let ok_before = tidb_metrics::update_self_version_sample_count(true);
            syncer.update_self_version(42, 17).await.unwrap();
            assert_eq!(
                etcd.get_kv("/tidb/ddl/all_schema_by_job_versions/42/node-3"),
                Some(("17".to_owned(), None))
            );
            assert_eq!(etcd.state.lock().mono_put_calls, 2);
            assert_eq!(
                tidb_metrics::update_self_version_sample_count(true),
                ok_before + 1
            );
        }

        // MDL disabled -> plain put to /tidb/ddl/all_schema_versions/<ddl_id> with lease.
        {
            mdl_flag.store(false, Ordering::SeqCst);
            let ok_before = tidb_metrics::update_self_version_sample_count(true);
            syncer.update_self_version(0, 18).await.unwrap();
            assert_eq!(
                etcd.get_kv("/tidb/ddl/all_schema_versions/node-3"),
                Some(("18".to_owned(), Some(lease_id)))
            );
            assert_eq!(
                tidb_metrics::update_self_version_sample_count(true),
                ok_before + 1
            );
        }

        syncer.close().await;
    }

    #[tokio::test]
    async fn remove_self_version_path_deletes_key_only_and_close_revokes_lease() {
        let _lock = TEST_GLOBAL_LOCK.lock().await;
        let etcd = MockSyncerEtcd::new();
        let syncer = new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-4")
            .with_mdl_flag(Arc::new(AtomicBool::new(false)));
        syncer.init().await.unwrap();
        let lease_id = syncer.lease_id().unwrap();

        // Even if lease revoke fails, remove_self_version_path only deletes the key and
        // records SYNCER_CLEAR ok (matching Go etcdSyncer.removeSelfVersionPath).
        etcd.state.lock().fail_revoke = true;
        let clear_before =
            tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_CLEAR, true);
        syncer.remove_self_version_path().await.unwrap();
        assert_eq!(etcd.get_kv("/tidb/ddl/all_schema_versions/node-4"), None);
        assert!(etcd.state.lock().revoked_leases.is_empty());
        assert_eq!(syncer.lease_id(), Some(lease_id));
        assert_eq!(
            tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_CLEAR, true),
            clear_before + 1
        );

        // close() stops the session and revokes its lease outside remove_self_version_path.
        etcd.state.lock().fail_revoke = false;
        syncer.close().await;
        assert_eq!(etcd.state.lock().revoked_leases, vec![lease_id]);
        assert!(syncer.lease_id().is_none());
        assert!(*etcd.state.lock().session_stop_rxs[0].borrow());
    }

    #[tokio::test]
    async fn restart_and_mdl_off_update_retry_past_three_transient_failures() {
        let _lock = TEST_GLOBAL_LOCK.lock().await;
        let etcd = MockSyncerEtcd::new();
        let syncer = new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-retry")
            .with_mdl_flag(Arc::new(AtomicBool::new(false)))
            .with_session_retry_interval(Duration::from_millis(5));
        syncer.init().await.unwrap();

        // Restart uses NewSessionRetryUnlimited + putKeyRetryUnlimited (bounded by 2s timeout):
        // 4 transient session failures and 4 transient put failures must both recover.
        {
            let mut st = etcd.state.lock();
            st.fail_session_remaining = 4;
            st.fail_plain_put_remaining = 4;
        }
        syncer.restart().await.unwrap();
        assert_eq!(etcd.state.lock().session_calls, 1 + 5);
        assert_eq!(
            etcd.get_kv("/tidb/ddl/all_schema_versions/node-retry"),
            Some(("0".to_owned(), syncer.lease_id()))
        );

        // UpdateSelfVersion with MDL OFF also uses putKeyRetryUnlimited bounded by 2s timeout.
        etcd.state.lock().fail_plain_put_remaining = 4;
        syncer.update_self_version(0, 99).await.unwrap();
        assert_eq!(
            etcd.get_kv("/tidb/ddl/all_schema_versions/node-retry"),
            Some(("99".to_owned(), syncer.lease_id()))
        );

        syncer.close().await;
    }

    #[tokio::test]
    async fn init_failure_on_watch_stops_and_clears_created_session() {
        let _lock = TEST_GLOBAL_LOCK.lock().await;
        let etcd = MockSyncerEtcd::new();
        etcd.state.lock().fail_watch_remaining = 1;
        let syncer = new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-fail-init");

        assert!(syncer.init().await.is_err());
        assert!(syncer.lease_id().is_none());
        assert!(
            *etcd.state.lock().session_stop_rxs[0].borrow(),
            "session created before failed watch must be stopped"
        );
    }

    #[tokio::test]
    async fn on_global_version_callback_fires_and_canceled_rewatch_records_metric() {
        use std::sync::atomic::AtomicUsize;

        let _lock = TEST_GLOBAL_LOCK.lock().await;
        let etcd = MockSyncerEtcd::new();
        let wakes = Arc::new(AtomicUsize::new(0));
        let wakes_cb = Arc::clone(&wakes);
        let syncer = new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-wake")
            .with_on_global_version(Arc::new(move || {
                wakes_cb.fetch_add(1, Ordering::SeqCst);
            }))
            .with_rewatch_retry_interval(Duration::from_millis(50));
        syncer.init().await.unwrap();

        etcd.send_watch_event();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), syncer.recv_global_version())
                .await
                .unwrap(),
            GlobalVersionEvent::Updated
        );
        assert_eq!(wakes.load(Ordering::SeqCst), 1);

        // Close mid-rewatch -> RewatchGuard still records SYNCER_REWATCH ok once.
        etcd.state.lock().fail_watch_remaining = 100;
        let rewatch_before =
            tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_REWATCH, true);
        syncer.watch_global_schema_ver();
        tokio::time::sleep(Duration::from_millis(10)).await;
        syncer.close().await;
        let deadline = Instant::now() + Duration::from_secs(1);
        while tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_REWATCH, true)
            == rewatch_before
        {
            assert!(
                Instant::now() < deadline,
                "canceled rewatch must record SYNCER_REWATCH metric"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn watch_global_schema_ver_delivers_events_and_rewatches_without_busy_spin() {
        let _lock = TEST_GLOBAL_LOCK.lock().await;
        let etcd = MockSyncerEtcd::new();
        let syncer = new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-5")
            .with_rewatch_retry_interval(Duration::from_millis(10));
        syncer.init().await.unwrap();

        // Deliver a normal version update.
        etcd.send_watch_event();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), syncer.recv_global_version())
                .await
                .unwrap(),
            GlobalVersionEvent::Updated
        );

        // Close watch stream -> delivers exactly ONE Closed event.
        etcd.close_active_watches();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), syncer.recv_global_version())
                .await
                .unwrap(),
            GlobalVersionEvent::Closed
        );

        // Inject one transient watch failure before rewatch succeeds.
        etcd.state.lock().fail_watch_remaining = 1;
        let rewatch_before =
            tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_REWATCH, true);
        syncer.watch_global_schema_ver();

        // While rewatch is in flight, recv_global_version MUST stay pending (no busy-spin).
        assert!(
            tokio::time::timeout(Duration::from_millis(5), syncer.recv_global_version())
                .await
                .is_err()
        );

        // Wait until rewatch completes and delivers new events.
        let deadline = Instant::now() + Duration::from_secs(2);
        while tidb_metrics::deploy_syncer_sample_count(tidb_metrics::SYNCER_REWATCH, true)
            == rewatch_before
        {
            assert!(Instant::now() < deadline, "rewatch did not finish in time");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        etcd.send_watch_event();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), syncer.recv_global_version())
                .await
                .unwrap(),
            GlobalVersionEvent::Updated
        );

        syncer.close().await;
    }

    #[tokio::test]
    async fn injected_mdl_flag_is_isolated_from_process_global_enable_mdl() {
        let _lock = TEST_GLOBAL_LOCK.lock().await;
        let _global_mdl = crate::EnableMdlGuard::set(true);

        let etcd = MockSyncerEtcd::new();
        let syncer = new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-iso")
            .with_mdl_flag(Arc::new(AtomicBool::new(false)));
        syncer.init().await.unwrap();
        let lease_id = syncer.lease_id().unwrap();

        // Global EnableMDL is true, but the injected flag is false -> writes plain leased key.
        syncer.update_self_version(77, 12).await.unwrap();
        assert_eq!(
            etcd.get_kv("/tidb/ddl/all_schema_versions/node-iso"),
            Some(("12".to_owned(), Some(lease_id)))
        );
        assert_eq!(
            etcd.get_kv("/tidb/ddl/all_schema_by_job_versions/77/node-iso"),
            None
        );

        // Without an injected flag, syncer falls back to process-global EnableMDL (true here).
        let default_syncer =
            new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, "node-global");
        default_syncer.init().await.unwrap();
        default_syncer.update_self_version(77, 13).await.unwrap();
        assert_eq!(
            etcd.get_kv("/tidb/ddl/all_schema_by_job_versions/77/node-global"),
            Some(("13".to_owned(), None))
        );

        syncer.close().await;
        default_syncer.close().await;
    }
}
