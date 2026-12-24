//! go-file: pkg/domain/domain.go
//!
//! Cluster-backed `mysql.*` privilege table loading and live etcd `/tidb/privilege` reload
//! (D04.1 Part 5/5 & D06.5 Phase 3; Go: `pkg/privilege/privileges/cache.go`, `pkg/domain/domain.go`).
//!
//! Reads the eight MySQL privilege tables directly from TiKV at a single consistent TSO snapshot
//! via [`tidb_kv::kv::Storage`] + `tidb-tablecodec`:
//! - `mysql.user` (required)
//! - `mysql.global_priv` (TLS/SSL/X509/SAN requirements)
//! - `mysql.db`
//! - `mysql.tables_priv`
//! - `mysql.columns_priv`
//! - `mysql.global_grants`
//! - `mysql.default_roles`
//! - `mysql.role_edges`
//! - plus `mysql.global_variables` (`default_password_lifetime`)
//!
//! Startup fails fast if the initial load fails (never silently falling back to open access),
//! and corrupted `TableInfo` JSON or missing required columns are hard errors. Subsequent
//! background reloads mirror Go's `LoadPrivilegeLoop` (`pkg/domain/domain.go:1891-2030`):
//! - Reload once immediately whenever the etcd `/tidb/privilege` watch is established or
//!   reconnected (closing the startup-load-to-watch and reconnect/compaction windows).
//! - Decode JSON [`PrivilegeEvent`] payloads (`decodePrivilegeEvent`), skipping self-originated
//!   events when `server_id != 0` and falling back to `all = true` on legacy empty values.
//! - Coalesce bursts of `/tidb/privilege` watch events for 5 ms (up to 128 events,
//!   `batchReadMoreData`) before running one reload (`privReloadEvent`).
//! - Periodic fallback refresh every 10 minutes when etcd is configured (5 minutes without
//!   etcd), resetting the timer after each watch-triggered reload.
//! - Transient runtime reload errors log a warning and preserve the last known good snapshot.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[cfg(feature = "etcd")]
use etcd_client::WatchOptions;
use parking_lot::RwLock;
use serde::{Deserialize, Deserializer, Serialize};
use tidb_base::Error;
use tidb_base::gostd::time::{Location, utc};
use tidb_base::incompatible_metadata::{
    bare_msg, incompatible_systable_err, is_core_systable, is_incompatible_metadata,
    is_strict_json_metadata_error,
};
use tidb_base::mysql::{PrivilegeType, new_priv_from_column, new_priv_from_set_enum};
use tidb_infoschema::meta;
use tidb_infoschema::structure::{HashPair, new_structure};
use tidb_kv::kv::{Retriever, Storage};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_kv::version::Version;
use tidb_model::{ColumnInfo, IndexInfo, StatePublic, TableInfo};
use tidb_parser::types::FieldType;
use tidb_privilege::{
    ColumnsPrivRecord, DbRecord, DynamicPrivRecord, GlobalPrivRecord, GlobalPrivValue, Handle,
    MySQLPrivilege, TablesPrivRecord, UserRecord,
};
#[cfg(feature = "etcd")]
use tidb_systable::session_io::SYS_VAR_CACHE_KEY;
use tidb_systable::session_io::{MYSQL_DB_ID, SYS_VAR_CACHE_PERIOD};
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{
    Datum, KindInt64, KindMysqlEnum, KindMysqlJSON, KindMysqlSet, KindMysqlTime, KindString,
    KindUint64,
};
use tokio::sync::Notify;

use crate::domain::DEFAULT_SCHEMA_LEASE;
#[cfg(feature = "etcd")]
use crate::keys;
use crate::meta_policy::{MetaReadPolicy, MetaReadTier};
use crate::upgrade_guard::{
    SystableSource, UpgradeGuard, classify_systable_error, decode_and_validate_core_systable,
    extract_core_systable_from_error,
};

/// Periodic fallback reload interval with etcd watch active (Go `domain.go:1974`: 10 min).
const PRIVILEGE_REFRESH_TICK_WITH_ETCD: Duration = Duration::from_secs(600);
/// Periodic fallback reload interval without etcd watch (Go `domain.go:1971`: 5 min).
const PRIVILEGE_REFRESH_TICK_NO_ETCD: Duration = Duration::from_secs(300);
/// Watch event batching window and max batch size (Go `domain.go:1928-1930`: 5 ms, 128 events).
const WATCH_BATCH_WINDOW: Duration = Duration::from_millis(5);
const WATCH_BATCH_MAX: usize = 128;
/// Timeout of one etcd get/watch request.
#[cfg(feature = "etcd")]
const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(2);

/// Deserializes JSON `null` as `T::default()` (Go `encoding/json` encodes nil slices as `null`).
// glue: serde helper for Go nil-slice JSON payloads
fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

/// Payload written to `/tidb/privilege` by TiDB nodes on privilege DDL (Go `PrivilegeEvent`,
/// `pkg/domain/domain.go:3015-3019`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivilegeEvent {
    #[serde(rename = "All", default)]
    pub all: bool,
    #[serde(rename = "ServerID", default)]
    pub server_id: u64,
    #[serde(
        rename = "UserList",
        default,
        deserialize_with = "deserialize_null_default"
    )]
    pub user_list: Vec<String>,
}

/// Decodes one batch of raw `/tidb/privilege` watch KV values into a [`PrivilegeEvent`],
/// matching Go's `Domain.decodePrivilegeEvent` (`pkg/domain/domain.go:1891-1925`).
///
/// - Skips events originating from `self_server_id` when `self_server_id != 0`.
/// - Short-circuits with `all = true` as soon as any event requests a full reload.
/// - Falls back to `all = true` when no modern JSON payload was present (legacy empty values) or
///   when an event payload fails to unmarshal.
// go: Domain.decodePrivilegeEvent L2 (takes raw event values slice so non-etcd builds and unit tests exercise the exact decoding logic)
pub fn decode_privilege_event<T: AsRef<[u8]>>(self_server_id: u64, values: &[T]) -> PrivilegeEvent {
    let mut msg = PrivilegeEvent::default();
    let mut is_new_version_events = false;
    for raw in values {
        let val = raw.as_ref();
        if val.is_empty() {
            continue;
        }
        let tmp: PrivilegeEvent = match serde_json::from_slice(val) {
            Ok(ev) => ev,
            Err(err) => {
                let err_str = err.to_string();
                tidb_base::log_warn!(
                    "decodePrivilegeEvent unmarshal fail",
                    "error" => err_str.as_str(),
                );
                break;
            }
        };
        is_new_version_events = true;
        if self_server_id != 0 && tmp.server_id == self_server_id {
            // Skip events originated by this TiDB server.
            continue;
        }
        if tmp.all {
            msg.all = true;
            break;
        }
        msg.user_list.extend(tmp.user_list);
    }

    // Legacy empty event values fall back to a full reload (matching Go domain.go:1919-1923).
    if msg.user_list.is_empty() && !is_new_version_events {
        msg.all = true;
    }
    msg
}

/// Async source of decoded [`PrivilegeEvent`] batches consumed by [`batch_read_more_data`].
#[async_trait::async_trait]
pub trait PrivilegeEventStream: Send {
    /// Returns the next watch batch, `Ok(None)` if the stream ended cleanly, or an error.
    // glue: async batch source method for Domain.batchReadMoreData
    async fn next_event(&mut self) -> Result<Option<PrivilegeEvent>, Error>;
}

/// Coalesces subsequent [`PrivilegeEvent`] notifications arriving within the 5 ms debounce window
/// (up to 128 batches, resetting the 5 ms timer on each arrival), matching Go's
/// `Domain.batchReadMoreData` (`pkg/domain/domain.go:1927-1954`).
// go: Domain.batchReadMoreData L2 (generic async stream shared by etcd WatchStream and unit tests)
pub async fn batch_read_more_data<S: PrivilegeEventStream>(
    mut initial: PrivilegeEvent,
    stream: &mut S,
) -> Result<PrivilegeEvent, Error> {
    for _ in 0..WATCH_BATCH_MAX {
        match tokio::time::timeout(WATCH_BATCH_WINDOW, stream.next_event()).await {
            Ok(Ok(Some(tmp))) => {
                if tmp.all {
                    initial.all = true;
                } else if !initial.all {
                    initial.user_list.extend(tmp.user_list);
                }
            }
            Ok(Ok(None)) => return Ok(initial),
            Ok(Err(err)) => return Err(err),
            Err(_) => return Ok(initial),
        }
    }
    Ok(initial)
}

/// Reloads `handle` from `store` in response to `event`, matching Go's `privReloadEvent`
/// (`pkg/domain/domain.go:2025-2030`).
///
/// Read-only `tidb-rs` loads all eight `mysql.*` privilege tables at one consistent TSO snapshot
/// via `tidb-tablecodec`, so both full and user-list events atomically swap a full consistent
/// snapshot into `handle`.
// go: privReloadEvent L2 (direct Storage tablecodec snapshot swap instead of Update(userList) SQL query)
// go: pkg/privilege/privileges/cache.go Handle.Update L2 (direct Storage tablecodec full snapshot swap instead of incremental SQL query)
pub async fn priv_reload_event(
    store: &dyn Storage,
    handle: &Handle,
    event: &PrivilegeEvent,
    policy: &MetaReadPolicy,
    schema_lease: Duration,
    exit_rx: Option<&mut tokio::sync::watch::Receiver<bool>>,
) -> Result<(), Error> {
    if !event.all && event.user_list.is_empty() {
        return Ok(());
    }
    let next =
        load_privileges_from_storage_with_policy(store, policy, schema_lease, exit_rx).await?;
    handle.replace(next);
    Ok(())
}

/// Live cluster privilege synchronization handle (`Domain.LoadPrivilegeLoop`).
#[derive(Clone)]
pub struct PrivilegeSync {
    inner: Arc<Inner>,
}

struct Inner {
    store: Arc<dyn Storage>,
    handle: Arc<Handle>,
    /// Live local server ID getter consulted on every `/tidb/privilege` event so self-skip
    /// tracks `/tidb/server_id` lease loss and re-acquisition (matching Go `do.ServerID()`).
    server_id_getter: RwLock<Option<crate::infosync::ServerIdGetter>>,
    /// Shared D06.5 Part 2d L4 core systable upgrade guard (if wired from server/sync).
    upgrade_guard: Option<Arc<UpgradeGuard>>,
    full_priv_incompat: AtomicBool,
    pwd_var_incompat: AtomicBool,
    /// Serializes reloads so an older snapshot can never overwrite a newer one.
    reload_lock: tokio::sync::Mutex<()>,
    /// Notified after each watch-triggered privilege reload so the periodic timer resets.
    reset_tick: Notify,
    /// Notified after each sysvar/privilege reload so the 30s `default_password_lifetime` timer resets.
    reset_sysvar_tick: Notify,
    stop: tokio::sync::watch::Sender<bool>,
}

impl PrivilegeSync {
    /// Performs the initial load of `mysql.*` privilege tables from TiKV (failing fast on error),
    /// wires a shared D06.5 Part 2d [`UpgradeGuard`], and spawns the background etcd
    /// `/tidb/privilege` + `/tidb/sysvars` watchers and periodic refresh loops onto `ctrl_handle`.
    // go: Domain.LoadPrivilegeLoop L2 (read-only ControlRuntime privilege sync loop over Storage + etcd watch)
    pub async fn start_on_with_guard(
        store: Arc<dyn Storage>,
        pd_endpoints: Vec<String>,
        ctrl_handle: tokio::runtime::Handle,
        upgrade_guard: Option<Arc<UpgradeGuard>>,
    ) -> Result<Self, Error> {
        let handle_for_tasks = ctrl_handle.clone();
        ctrl_handle
            .spawn(async move {
                let initial = load_privileges_from_storage(store.as_ref()).await?;
                let handle = Arc::new(Handle::new(initial));
                let (stop, _) = tokio::sync::watch::channel(false);
                let has_etcd = !pd_endpoints.is_empty();
                let inner = Arc::new(Inner {
                    store,
                    handle,
                    server_id_getter: RwLock::new(None),
                    upgrade_guard,
                    full_priv_incompat: AtomicBool::new(false),
                    pwd_var_incompat: AtomicBool::new(false),
                    reload_lock: tokio::sync::Mutex::new(()),
                    reset_tick: Notify::new(),
                    reset_sysvar_tick: Notify::new(),
                    stop,
                });
                #[cfg(feature = "etcd")]
                if has_etcd {
                    handle_for_tasks.spawn(Arc::clone(&inner).watch_loop(pd_endpoints));
                }
                #[cfg(not(feature = "etcd"))]
                let _ = &pd_endpoints;
                let tick = if has_etcd && cfg!(feature = "etcd") {
                    PRIVILEGE_REFRESH_TICK_WITH_ETCD
                } else {
                    PRIVILEGE_REFRESH_TICK_NO_ETCD
                };
                handle_for_tasks.spawn(Arc::clone(&inner).periodic_refresh_loop(tick));
                handle_for_tasks
                    .spawn(Arc::clone(&inner).periodic_sysvar_refresh_loop(SYS_VAR_CACHE_PERIOD));
                tidb_base::log_info!("cluster privilege cache loaded from mysql.*");
                Ok(Self { inner })
            })
            .await
            .map_err(|e| {
                tidb_base::errors::new(format!("privilege sync startup task failed: {e}"))
            })?
    }

    /// Installs a live getter for this node's current `server_id` (matching Go `do.ServerID()`)
    /// so `/tidb/privilege` self-event filtering tracks PD lease loss and re-acquisition.
    // glue: wire live server_id getter into PrivilegeSync self-event filter
    pub fn set_server_id_getter(&self, getter: crate::infosync::ServerIdGetter) {
        *self.inner.server_id_getter.write() = Some(getter);
    }

    /// Returns the live lock-free [`Handle`] shared by all sessions.
    // glue: lock-free privilege Handle accessor
    pub fn handle(&self) -> &Arc<Handle> {
        &self.inner.handle
    }

    /// Reloads all `mysql.*` privilege tables from TiKV at a fresh TSO and atomically swaps the
    /// [`Handle`] snapshot. On error, leaves the existing snapshot intact.
    // go: pkg/privilege/privileges/cache.go Handle.UpdateAll L2 (reloads full privilege snapshot from TiKV and atomically swaps Handle)
    pub async fn reload_now(&self) -> Result<(), Error> {
        self.inner
            .reload(&PrivilegeEvent {
                all: true,
                ..Default::default()
            })
            .await
    }

    /// Stops background watch and periodic refresh tasks.
    // glue: stops PrivilegeSync background tasks
    pub fn shutdown(&self) {
        self.inner.stop.send_replace(true);
    }
}

impl Inner {
    // glue: shutdown state helper
    fn stopped(&self) -> bool {
        *self.stop.borrow()
    }

    // glue: live server_id reader matching Go do.ServerID() on every privilege watch event
    #[cfg(any(feature = "etcd", test))]
    fn current_server_id(&self) -> u64 {
        self.server_id_getter
            .read()
            .as_ref()
            .map_or(0, |getter| getter())
    }

    // glue: decode raw /tidb/privilege watch values against the live local server_id
    #[cfg(any(feature = "etcd", test))]
    fn decode_values(&self, values: &[&[u8]]) -> PrivilegeEvent {
        decode_privilege_event(self.current_server_id(), values)
    }

    // glue: serialized reload wrapper updating UpgradeGuard
    async fn reload(&self, event: &PrivilegeEvent) -> Result<(), Error> {
        let _guard = self.reload_lock.lock().await;
        let mut stop_rx = self.stop.subscribe();
        let res = priv_reload_event(
            self.store.as_ref(),
            &self.handle,
            event,
            &MetaReadPolicy::default(),
            DEFAULT_SCHEMA_LEASE,
            Some(&mut stop_rx),
        )
        .await;
        self.report_reload_outcome(true, &res);
        res
    }

    /// Lightweight refresh of `@@global.default_password_lifetime` from `mysql.global_variables`,
    /// triggered by etcd `/tidb/sysvars` (`SET GLOBAL`) notifications and the 30s fallback tick.
    // glue: serialized default_password_lifetime refresh
    async fn reload_default_password_lifetime(&self) -> Result<(), Error> {
        let _guard = self.reload_lock.lock().await;
        let mut stop_rx = self.stop.subscribe();
        match load_default_password_lifetime_from_storage_with_policy(
            self.store.as_ref(),
            &MetaReadPolicy::default(),
            DEFAULT_SCHEMA_LEASE,
            Some(&mut stop_rx),
        )
        .await
        {
            Ok(next) => {
                self.report_reload_outcome(false, &Ok(()));
                let cur = self.handle.get();
                if cur.default_password_lifetime() == next {
                    return Ok(());
                }
                let mut updated = (*cur).clone();
                updated.set_default_password_lifetime_opt(next);
                self.handle.replace(updated);
                Ok(())
            }
            Err(e) => {
                let outcome = Err(e);
                self.report_reload_outcome(false, &outcome);
                outcome
            }
        }
    }

    // glue: report reload outcome to optional UpgradeGuard
    fn report_reload_outcome(&self, is_full: bool, res: &Result<(), Error>) {
        if let Some(guard) = &self.upgrade_guard {
            apply_privilege_reload_outcome(
                guard,
                is_full,
                &self.full_priv_incompat,
                &self.pwd_var_incompat,
                res,
            );
        }
    }

    // glue: periodic fallback privilege refresh task
    async fn periodic_refresh_loop(self: Arc<Self>, tick: Duration) {
        let mut stop = self.stop.subscribe();
        let all_event = PrivilegeEvent {
            all: true,
            ..Default::default()
        };
        while !self.stopped() {
            tokio::select! {
                _ = tokio::time::sleep(tick) => {
                    if self.stopped() {
                        return;
                    }
                    let res = self.reload(&all_event).await;
                    tidb_metrics::load_privilege_inc(res.is_ok());
                    if let Err(e) = res {
                        let err_str = e.to_string();
                        tidb_base::log_warn!(
                            "periodic privilege reload failed; keeping previous snapshot",
                            "error" => err_str.as_str(),
                        );
                    }
                }
                _ = self.reset_tick.notified() => {
                    // Watch reload succeeded; reset periodic countdown (Go `domain.go:1985`).
                }
                _ = stop.changed() => {
                    tidb_base::log_info!("loadPrivilegeInLoop exited.");
                    return;
                }
            }
        }
        tidb_base::log_info!("loadPrivilegeInLoop exited.");
    }

    // glue: periodic fallback default_password_lifetime + L4 recovery task
    async fn periodic_sysvar_refresh_loop(self: Arc<Self>, tick: Duration) {
        let mut stop = self.stop.subscribe();
        let all_event = PrivilegeEvent {
            all: true,
            ..Default::default()
        };
        while !self.stopped() {
            tokio::select! {
                _ = tokio::time::sleep(tick) => {
                    if self.stopped() {
                        return;
                    }
                    if let Err(e) = self.reload_default_password_lifetime().await {
                        let err_str = e.to_string();
                        tidb_base::log_warn!(
                            "periodic default_password_lifetime reload failed; keeping previous value",
                            "error" => err_str.as_str(),
                        );
                    }
                    // When an L4 privilege metadata refusal is active, also re-probe full privilege
                    // tables every 30s so cluster rollback/repair auto-recovers promptly.
                    if self.full_priv_incompat.load(Ordering::Acquire)
                        && let Err(e) = self.reload(&all_event).await
                    {
                        let err_str = e.to_string();
                        tidb_base::log_warn!(
                            "recovery privilege reload failed; keeping refusal active",
                            "error" => err_str.as_str(),
                        );
                    }
                }
                _ = self.reset_sysvar_tick.notified() => {
                    // Watch or full privilege reload refreshed global_variables; reset 30s countdown.
                }
                _ = stop.changed() => return,
            }
        }
    }

    // glue: etcd /tidb/privilege and /tidb/sysvars watch reconnection loop
    #[cfg(feature = "etcd")]
    async fn watch_loop(self: Arc<Self>, pd_endpoints: Vec<String>) {
        let mut stop = self.stop.subscribe();
        let mut backoff = Duration::from_secs(1);
        const MAX_BACKOFF: Duration = Duration::from_secs(30);
        while !self.stopped() {
            match self
                .watch_once(&pd_endpoints, &mut stop, &mut backoff)
                .await
            {
                Ok(()) => return,
                Err(e) => {
                    let err_str = e.to_string();
                    tidb_base::log_warn!(
                        "privilege etcd watch failed; retrying with backoff",
                        "error" => err_str.as_str(),
                        "retry_in_secs" => backoff.as_secs(),
                    );
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = stop.changed() => return,
            }
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    // glue: single etcd watch session for /tidb/privilege and /tidb/sysvars
    #[cfg(feature = "etcd")]
    async fn watch_once(
        &self,
        pd_endpoints: &[String],
        stop: &mut tokio::sync::watch::Receiver<bool>,
        backoff: &mut Duration,
    ) -> Result<(), Error> {
        let mut etcd = tidb_store::etcd::connect_etcd_with_global_config(
            pd_endpoints,
            Duration::from_secs(5),
            None,
        )
        .await?;
        let resp = tokio::time::timeout(ETCD_OP_TIMEOUT, etcd.get(keys::PRIVILEGE_NOTIFY, None))
            .await
            .map_err(|_| tidb_base::errors::new("etcd request timed out"))?
            .map_err(|e| tidb_base::errors::new(format!("etcd: {e}")))?;
        let revision = resp.header().map_or(0, |h| h.revision());
        let (_priv_watcher, mut priv_stream) = tokio::time::timeout(
            ETCD_OP_TIMEOUT,
            etcd.watch(
                keys::PRIVILEGE_NOTIFY,
                Some(WatchOptions::new().with_start_revision(revision + 1)),
            ),
        )
        .await
        .map_err(|_| tidb_base::errors::new("etcd request timed out"))?
        .map_err(|e| tidb_base::errors::new(format!("etcd: {e}")))?;
        let (_sysvar_watcher, mut sysvar_stream) = tokio::time::timeout(
            ETCD_OP_TIMEOUT,
            etcd.watch(
                SYS_VAR_CACHE_KEY,
                Some(WatchOptions::new().with_start_revision(revision + 1)),
            ),
        )
        .await
        .map_err(|_| tidb_base::errors::new("etcd request timed out"))?
        .map_err(|e| tidb_base::errors::new(format!("etcd: {e}")))?;

        // Reload once right after establishing/reconnecting both watch streams so any GRANT/REVOKE
        // or SET GLOBAL default_password_lifetime committed between startup (or a prior watch
        // error/compaction) and `revision + 1` is never missed.
        let all_event = PrivilegeEvent {
            all: true,
            ..Default::default()
        };
        if let Err(e) = self.reload(&all_event).await {
            let err_str = e.to_string();
            tidb_base::log_warn!(
                "privilege reload on watch connect failed; keeping previous snapshot",
                "error" => err_str.as_str(),
            );
        } else {
            *backoff = Duration::from_secs(1);
            self.reset_tick.notify_one();
            self.reset_sysvar_tick.notify_one();
        }

        enum WatchEvent {
            Privilege(Option<etcd_client::WatchResponse>),
            SysVar(Option<etcd_client::WatchResponse>),
            Stopped,
        }

        loop {
            let ev = tokio::select! {
                m = priv_stream.message() => WatchEvent::Privilege(m.map_err(|e| tidb_base::errors::new(format!("etcd: {e}")))?),
                m = sysvar_stream.message() => WatchEvent::SysVar(m.map_err(|e| tidb_base::errors::new(format!("etcd: {e}")))?),
                _ = stop.changed() => WatchEvent::Stopped,
            };
            match ev {
                WatchEvent::Stopped => return Ok(()),
                WatchEvent::Privilege(msg) => {
                    let Some(msg) = msg else {
                        return Err(tidb_base::errors::new("privilege watch stream ended"));
                    };
                    if msg.canceled() {
                        return Err(tidb_base::errors::new("privilege watch canceled"));
                    }
                    if msg.events().is_empty() {
                        continue;
                    }
                    let initial = decode_watch_response(self, &msg);
                    let mut adapter = EtcdPrivilegeEventStream {
                        stream: &mut priv_stream,
                        inner: self,
                    };
                    let batched = batch_read_more_data(initial, &mut adapter).await?;
                    if !batched.all && batched.user_list.is_empty() {
                        continue;
                    }
                    tidb_base::log_debug!(
                        "received /tidb/privilege notification; reloading privilege cache",
                        "all" => batched.all,
                        "users" => batched.user_list.len() as u64,
                    );
                    let res = self.reload(&batched).await;
                    tidb_metrics::load_privilege_inc(res.is_ok());
                    if let Err(e) = res {
                        let err_str = e.to_string();
                        tidb_base::log_warn!(
                            "privilege reload on etcd notification failed; keeping previous snapshot",
                            "error" => err_str.as_str(),
                        );
                    } else {
                        self.reset_tick.notify_one();
                        self.reset_sysvar_tick.notify_one();
                    }
                }
                WatchEvent::SysVar(msg) => {
                    let Some(msg) = msg else {
                        return Err(tidb_base::errors::new("sysvar watch stream ended"));
                    };
                    if msg.canceled() {
                        return Err(tidb_base::errors::new("sysvar watch canceled"));
                    }
                    if msg.events().is_empty() {
                        continue;
                    }
                    let batched =
                        drain_sysvar_watch_burst(&mut sysvar_stream, msg.events().len()).await?;
                    tidb_base::log_debug!(
                        "received /tidb/sysvars notification; reloading default_password_lifetime",
                        "events" => batched as u64,
                    );
                    if let Err(e) = self.reload_default_password_lifetime().await {
                        let err_str = e.to_string();
                        tidb_base::log_warn!(
                            "default_password_lifetime reload on etcd notification failed; keeping previous value",
                            "error" => err_str.as_str(),
                        );
                    } else {
                        self.reset_sysvar_tick.notify_one();
                    }
                }
            }
        }
    }
}

/// Adapter feeding an etcd [`WatchStream`](etcd_client::WatchStream) into [`batch_read_more_data`].
#[cfg(feature = "etcd")]
struct EtcdPrivilegeEventStream<'a> {
    stream: &'a mut etcd_client::WatchStream,
    inner: &'a Inner,
}

#[cfg(feature = "etcd")]
#[async_trait::async_trait]
impl PrivilegeEventStream for EtcdPrivilegeEventStream<'_> {
    // glue: etcd WatchStream adapter for Domain.batchReadMoreData
    async fn next_event(&mut self) -> Result<Option<PrivilegeEvent>, Error> {
        match self.stream.message().await {
            Ok(Some(more)) => {
                if more.canceled() {
                    return Err(tidb_base::errors::new("privilege watch canceled"));
                }
                Ok(Some(decode_watch_response(self.inner, &more)))
            }
            Ok(None) => Err(tidb_base::errors::new("privilege watch stream ended")),
            Err(e) => Err(tidb_base::errors::new(format!("etcd: {e}"))),
        }
    }
}

/// Extracts event values from an etcd `WatchResponse` and delegates to [`decode_privilege_event`].
// glue: etcd WatchResponse adapter for Domain.decodePrivilegeEvent
#[cfg(feature = "etcd")]
fn decode_watch_response(inner: &Inner, resp: &etcd_client::WatchResponse) -> PrivilegeEvent {
    let values: Vec<&[u8]> = resp
        .events()
        .iter()
        .filter_map(|ev| ev.kv().map(|kv| kv.value()))
        .collect();
    inner.decode_values(&values)
}

/// Coalesces burst `/tidb/sysvars` watch notifications for up to 5 ms / 128 events.
// glue: burst coalescer for /tidb/sysvars watch stream
#[cfg(feature = "etcd")]
async fn drain_sysvar_watch_burst(
    stream: &mut etcd_client::WatchStream,
    initial: usize,
) -> Result<usize, Error> {
    let mut batched = initial;
    let deadline = tokio::time::Instant::now() + WATCH_BATCH_WINDOW;
    while batched < WATCH_BATCH_MAX {
        let Some(remaining) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
            break;
        };
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, stream.message()).await {
            Ok(Ok(Some(more))) => {
                if more.canceled() {
                    return Err(tidb_base::errors::new("sysvar watch canceled"));
                }
                batched += more.events().len();
            }
            Ok(Ok(None)) => {
                return Err(tidb_base::errors::new("sysvar watch stream ended"));
            }
            Ok(Err(e)) => return Err(tidb_base::errors::new(format!("etcd: {e}"))),
            Err(_) => break,
        }
    }
    Ok(batched)
}

/// Internal retry classifier for `mysql.*` system-table scans so deterministic metadata/JSON/decode
/// errors fail fast in 1 attempt while transient KV errors retry inside `schema_lease`.
pub(crate) enum SystableLoadError {
    Retryable(Error),
    NonRetryable(Error),
}

impl SystableLoadError {
    // glue: retryability predicate for MetaReadPolicy::retry_budgeted
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::NonRetryable(_) => false,
            Self::Retryable(err) => MetaReadPolicy::is_retryable_meta_error(err),
        }
    }

    // glue: unwrap inner tidb_base::Error
    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::Retryable(e) | Self::NonRetryable(e) => e,
        }
    }
}

/// Loads all `mysql.*` privilege tables from `store` at a single consistent TSO snapshot.
// glue: default-policy privilege snapshot loader over Storage
pub async fn load_privileges_from_storage(store: &dyn Storage) -> Result<MySQLPrivilege, Error> {
    load_privileges_from_storage_with_policy(
        store,
        &MetaReadPolicy::default(),
        DEFAULT_SCHEMA_LEASE,
        None,
    )
    .await
}

/// Loads all `mysql.*` privilege tables from `store` under `policy` and `schema_lease`.
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.LoadAll L2 (loads all 8 mysql.* privilege tables + global_variables at a single TSO snapshot via tablecodec)
pub async fn load_privileges_from_storage_with_policy(
    store: &dyn Storage,
    policy: &MetaReadPolicy,
    schema_lease: Duration,
    exit_rx: Option<&mut tokio::sync::watch::Receiver<bool>>,
) -> Result<MySQLPrivilege, Error> {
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
                    LOADED_MYSQL_TABLES,
                    policy,
                    tidb_kv::option::InternalTxnPrivilege,
                )
                .await?;

                let mut mp = MySQLPrivilege::new();

                type DecoderFn =
                    fn(&TableInfo, &[(Vec<u8>, Vec<u8>)], &mut MySQLPrivilege) -> Result<(), Error>;

                // `mysql.user`, `mysql.global_priv`, and `mysql.global_grants` are mandatory
                // (matching Go `MySQLPrivilege.LoadAll`, `pkg/privilege/privileges/cache.go:440-460`).
                for (name, decoder) in [
                    ("user", decode_mysql_user as DecoderFn),
                    ("global_priv", decode_mysql_global_priv),
                    ("global_grants", decode_mysql_global_grants),
                ] {
                    let tbl = tables.get(name).ok_or_else(|| {
                        SystableLoadError::NonRetryable(tidb_base::errors::new(format!(
                            "mysql.{name} table not found in cluster metadata"
                        )))
                    })?;
                    let rows = scan_table_records(
                        store,
                        ver,
                        tbl.id,
                        policy,
                        tidb_kv::option::InternalTxnPrivilege,
                    )
                    .await
                    .map_err(SystableLoadError::Retryable)?;
                    decoder(tbl, &rows, &mut mp).map_err(SystableLoadError::NonRetryable)?;
                }

                // Optional privilege tables (Go `noSuchTable` fallback in `LoadAll`) plus
                // `mysql.global_variables` (for `default_password_lifetime`): skip with warning
                // when absent from metadata; fail the whole snapshot on decode/KV error.
                for (name, decoder) in [
                    ("db", decode_mysql_db as DecoderFn),
                    ("tables_priv", decode_mysql_tables_priv),
                    ("columns_priv", decode_mysql_columns_priv),
                    ("default_roles", decode_mysql_default_roles),
                    ("role_edges", decode_mysql_role_edges),
                    ("global_variables", decode_mysql_global_variables),
                ] {
                    match tables.get(name) {
                        Some(tbl) => {
                            let rows = scan_table_records(
                                store,
                                ver,
                                tbl.id,
                                policy,
                                tidb_kv::option::InternalTxnPrivilege,
                            )
                            .await
                            .map_err(SystableLoadError::Retryable)?;
                            decoder(tbl, &rows, &mut mp)
                                .map_err(SystableLoadError::NonRetryable)?;
                        }
                        None => {
                            tidb_base::log_warn!(
                                "optional mysql privilege table not found in metadata",
                                "table" => name,
                            );
                        }
                    }
                }

                mp.sort_all();
                Ok(mp)
            },
        )
        .await
        .map_err(SystableLoadError::into_error)
}

/// Lowercase names of `mysql.*` tables actually loaded by [`load_privileges_from_storage`].
/// Unrelated `mysql.*` system tables (e.g. `stats_*`, `bind_info`) are skipped before full
/// `TableInfo::unmarshal_json` so schema extensions on unrelated tables never break privilege sync.
const LOADED_MYSQL_TABLES: &[&str] = &[
    "user",
    "global_priv",
    "db",
    "tables_priv",
    "columns_priv",
    "global_grants",
    "default_roles",
    "role_edges",
    "global_variables",
];

// glue: pre-filter mysql.* TableInfo JSON by lowercase name before strict unmarshal
fn peek_mysql_table_lower_name(raw: &[u8]) -> Option<String> {
    let val: serde_json::Value = serde_json::from_slice(raw).ok()?;
    val.get("name")
        .and_then(|n| n.get("L"))
        .and_then(|s| s.as_str())
        .map(str::to_lowercase)
}

/// Loads only `@@global.default_password_lifetime` from `mysql.global_variables` at a fresh TSO.
// glue: default-policy default_password_lifetime loader over Storage
pub async fn load_default_password_lifetime_from_storage(
    store: &dyn Storage,
) -> Result<Option<u64>, Error> {
    load_default_password_lifetime_from_storage_with_policy(
        store,
        &MetaReadPolicy::default(),
        DEFAULT_SCHEMA_LEASE,
        None,
    )
    .await
}

/// Loads only `@@global.default_password_lifetime` under explicit [`MetaReadPolicy`].
// glue: tiered control-plane default_password_lifetime loader over Storage
pub async fn load_default_password_lifetime_from_storage_with_policy(
    store: &dyn Storage,
    policy: &MetaReadPolicy,
    schema_lease: Duration,
    exit_rx: Option<&mut tokio::sync::watch::Receiver<bool>>,
) -> Result<Option<u64>, Error> {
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
                    &["global_variables"],
                    policy,
                    tidb_kv::option::InternalTxnPrivilege,
                )
                .await?;
                let Some(tbl) = tables.get("global_variables") else {
                    return Ok(Some(0));
                };
                let rows = scan_table_records(
                    store,
                    ver,
                    tbl.id,
                    policy,
                    tidb_kv::option::InternalTxnPrivilege,
                )
                .await
                .map_err(SystableLoadError::Retryable)?;
                parse_default_password_lifetime(tbl, &rows).map_err(SystableLoadError::NonRetryable)
            },
        )
        .await
        .map_err(SystableLoadError::into_error)
}

/// Updates L4 privilege refusal state on `UpgradeGuard` without losing track of transient vs
/// genuine metadata errors across full privilege vs lightweight `global_variables` reloads.
// glue: D06.5 Part 2d L4 UpgradeGuard state transition for PrivilegeSync
pub fn apply_privilege_reload_outcome(
    guard: &UpgradeGuard,
    is_full: bool,
    full_priv_incompat: &AtomicBool,
    pwd_var_incompat: &AtomicBool,
    res: &Result<(), Error>,
) {
    match res {
        Ok(()) => {
            if is_full {
                full_priv_incompat.store(false, Ordering::Release);
            } else {
                pwd_var_incompat.store(false, Ordering::Release);
            }
            if !full_priv_incompat.load(Ordering::Acquire)
                && !pwd_var_incompat.load(Ordering::Acquire)
            {
                guard.clear_systable_refusal(SystableSource::Privilege);
            }
        }
        Err(err) => {
            let tbl_opt = extract_core_systable_from_error(&bare_msg(err))
                .or((!is_full).then_some("global_variables"));
            if is_incompatible_metadata(err) || is_strict_json_metadata_error(err) {
                if is_full {
                    full_priv_incompat.store(true, Ordering::Release);
                } else {
                    pwd_var_incompat.store(true, Ordering::Release);
                }
                guard.trigger_systable_refusal_error(SystableSource::Privilege, tbl_opt, 0, 0, err);
                return;
            }
            if let Some(tbl_name) = tbl_opt
                && let Some(sys_err) = classify_systable_error("mysql", tbl_name, err)
            {
                if is_full {
                    full_priv_incompat.store(true, Ordering::Release);
                } else {
                    pwd_var_incompat.store(true, Ordering::Release);
                }
                guard.trigger_systable_refusal_error(
                    SystableSource::Privilege,
                    Some(tbl_name),
                    0,
                    0,
                    &sys_err,
                );
            }
        }
    }
}

/// Reads and validates the requested `mysql.*` [`TableInfo`] metadata entries from `store` at `ver`.
// glue: Storage-backed mysql.* metadata hash reader with strict core-systable validation
pub(crate) async fn load_mysql_table_infos_filtered(
    store: &dyn Storage,
    ver: Version,
    wanted: &[&str],
    policy: &MetaReadPolicy,
    source_type: &str,
) -> Result<HashMap<String, TableInfo>, SystableLoadError> {
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(snap.as_ref(), MetaReadTier::Probe, source_type);
    let structure = new_structure(snap as Arc<dyn Retriever>, b"m");
    let (pairs, err) = structure.h_get_all(&meta::db_key_of(MYSQL_DB_ID)).await;
    err.map_err(SystableLoadError::Retryable)?;
    decode_mysql_table_infos_hash_pairs(pairs, wanted)
}

/// Decodes raw `TxStructure` hash pairs under `DB:MYSQL_DB_ID`, enforcing strict L4 validation on
/// core `mysql.*` tables while keeping non-core tables lenient.
// glue: mysql.* TableInfo decoder shared by PrivilegeSync and SysVarSync
pub(crate) fn decode_mysql_table_infos_hash_pairs(
    pairs: Vec<HashPair>,
    wanted: &[&str],
) -> Result<HashMap<String, TableInfo>, SystableLoadError> {
    let mut out = HashMap::new();
    for pair in pairs {
        let (table_id, parse_res) = meta::parse_table_key(&pair.field);
        if parse_res.is_err() {
            continue;
        }
        let lower_name = peek_mysql_table_lower_name(&pair.value);
        if let Some(lower) = lower_name.as_deref()
            && !wanted.contains(&lower)
        {
            continue;
        }
        let check_strict = lower_name
            .as_deref()
            .is_none_or(|n| is_core_systable("mysql", n));
        let t = if check_strict {
            decode_and_validate_core_systable(&pair.value, table_id, lower_name.as_deref())
                .map_err(SystableLoadError::NonRetryable)?
        } else {
            // Non-core `mysql.*` tables (e.g. `mysql.tidb_ddl_job`) stay lenient so unrelated
            // extensions never trigger L4 node refusal.
            let mut tbl = TableInfo::default();
            tbl.unmarshal_json(&pair.value).map_err(|e| {
                SystableLoadError::NonRetryable(tidb_base::errors::new(format!(
                    "corrupted TableInfo JSON in mysql meta (table_id={table_id}): {e}"
                )))
            })?;
            tbl
        };
        if t.state == StatePublic && wanted.contains(&t.name.l.as_str()) {
            out.insert(t.name.l.clone(), t);
        }
    }
    Ok(out)
}

/// Scans all record keys `t<table_id>_r...` of `table_id` at snapshot `ver`.
// go: pkg/privilege/privileges/cache.go loadTable L2 (direct Storage snapshot range scan replacing SQL query)
pub(crate) async fn scan_table_records(
    store: &dyn Storage,
    ver: Version,
    table_id: i64,
    policy: &MetaReadPolicy,
    source_type: &str,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(snap.as_ref(), MetaReadTier::FullLoad, source_type);
    let start = tc::gen_table_record_prefix(table_id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut rows = Vec::new();
    while it.valid() {
        rows.push((it.key().0.clone(), it.value().to_vec()));
        it.next().await?;
    }
    it.close();
    Ok(rows)
}

/// Returns `true` if `table_id` has at least one record key `t<table_id>_r...` at snapshot `ver`
/// (equivalent to `SELECT 1 FROM mysql.<table> LIMIT 1`).
// glue: Storage snapshot existence probe for mysql.tidb_ddl_job
pub(crate) async fn table_has_any_record(
    store: &dyn Storage,
    ver: Version,
    table_id: i64,
    policy: &MetaReadPolicy,
    source_type: &str,
) -> Result<bool, Error> {
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(snap.as_ref(), MetaReadTier::Probe, source_type);
    let start = tc::gen_table_record_prefix(table_id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let has = it.valid();
    it.close();
    Ok(has)
}

/// Precomputed table metadata for decoding multiple rows of one `mysql.*` table without
/// rebuilding the column type map on every row.
struct RowDecoder<'a> {
    table_name: &'a str,
    col_types: HashMap<i64, &'a FieldType>,
    handle_col_ids: Vec<i64>,
    loc: Arc<Location>,
}

impl<'a> RowDecoder<'a> {
    // glue: construct tablecodec row decoder for a mysql.* table
    fn new(tbl: &'a TableInfo) -> Self {
        let cols = tbl.columns.as_deref().unwrap_or(&[]);
        let col_types = cols.iter().map(|c| (c.id, &c.field_type)).collect();
        Self {
            table_name: &tbl.name.l,
            col_types,
            handle_col_ids: handle_col_ids(tbl),
            loc: utc(),
        }
    }

    // glue: decode one KV record and its PK handle columns into a datum map
    fn decode(&self, key: &[u8], val: &[u8]) -> Result<HashMap<i64, Datum>, Error> {
        let row =
            tc::decode_row_to_datum_map(val, &self.col_types, Some(&self.loc)).map_err(|e| {
                tidb_base::errors::new(format!("decode row of mysql.{}: {e}", self.table_name))
            })?;
        if self.handle_col_ids.is_empty() {
            return Ok(row);
        }
        let handle = tc::decode_row_key(key).map_err(|e| {
            tidb_base::errors::new(format!("decode handle of mysql.{}: {e}", self.table_name))
        })?;
        let (merged, res) = tc::decode_handle_to_datum_map(
            Some(&handle),
            &self.handle_col_ids,
            &self.col_types,
            Some(&self.loc),
            Some(row),
        );
        res.map_err(|e| {
            tidb_base::errors::new(format!(
                "decode handle datums of mysql.{}: {e}",
                self.table_name
            ))
        })?;
        Ok(merged)
    }
}

/// Returns primary-key handle column IDs for `tbl` (int-handle PK or common-handle primary index).
// glue: extract PK handle column IDs from TableInfo
fn handle_col_ids(tbl: &TableInfo) -> Vec<i64> {
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    if tbl.is_common_handle {
        if let Some(indices) = tbl.indices.as_deref()
            && let Some(pk) = indices.iter().find(|idx| idx.primary)
        {
            return primary_index_col_ids(pk, cols);
        }
    } else if tbl.pk_is_handle
        && let Some(pk_col) = cols
            .iter()
            .find(|c| tidb_base::mysql::has_pri_key_flag(c.field_type.get_flag()))
    {
        return vec![pk_col.id];
    }
    Vec::new()
}

// glue: resolve primary index column offsets to column IDs
fn primary_index_col_ids(pk: &IndexInfo, cols: &[Arc<ColumnInfo>]) -> Vec<i64> {
    pk.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter_map(|ic| {
            usize::try_from(ic.offset)
                .ok()
                .and_then(|off| cols.get(off))
                .map(|c| c.id)
        })
        .collect()
}

// glue: required column lookup returning L4 incompatible_systable_err when absent
fn require_col(tbl: &TableInfo, name_lower: &str) -> Result<i64, Error> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name_lower)
        .map(|c| c.id)
        .ok_or_else(|| {
            let tbl_display = if tbl.name.o.is_empty() {
                tbl.name.l.as_str()
            } else {
                tbl.name.o.as_str()
            };
            incompatible_systable_err(
                "mysql",
                tbl_display,
                None,
                &format!("required column '{name_lower}' missing"),
            )
        })
}

// glue: optional column lookup by lowercase name
fn optional_col(tbl: &TableInfo, name_lower: &str) -> Option<i64> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name_lower)
        .map(|c| c.id)
}

// glue: extract UTF-8 string value from a decoded Datum
#[allow(non_upper_case_globals)]
fn datum_string(d: &Datum) -> String {
    if d.is_null() {
        return String::new();
    }
    match d.kind() {
        KindMysqlEnum => String::from_utf8_lossy(&d.get_mysql_enum().name).into_owned(),
        KindMysqlSet => String::from_utf8_lossy(&d.get_mysql_set().name).into_owned(),
        KindString => String::from_utf8_lossy(d.get_string()).into_owned(),
        KindMysqlJSON => String::from_utf8_lossy(&d.get_mysql_json().string()).into_owned(),
        _ => String::from_utf8_lossy(d.get_bytes()).into_owned(),
    }
}

// glue: read optional string column from decoded datum map
fn col_str(row: &HashMap<i64, Datum>, col_id: Option<i64>) -> String {
    col_id
        .and_then(|id| row.get(&id))
        .map(datum_string)
        .unwrap_or_default()
}

/// Decodes `mysql.user.password_last_changed` (`TIMESTAMP`, decoded in UTC by [`RowDecoder`])
/// into a `gotime::Time` in `gotime::local()`, matching Go `decodeUserTableRow`
/// (`pkg/privilege/privileges/cache.go:1070-1075`).
// glue: decode mysql.user.password_last_changed into local Time
#[allow(non_upper_case_globals)]
fn decode_password_last_changed(
    row: &HashMap<i64, Datum>,
    col_id: Option<i64>,
) -> Option<tidb_base::gostd::time::Time> {
    let d = col_id.and_then(|id| row.get(&id))?;
    if d.is_null() {
        return None;
    }
    match d.kind() {
        KindMysqlTime => {
            let t = d.get_mysql_time();
            if t.is_zero() {
                return None;
            }
            let (gt, err) = t.go_time(&utc());
            if err.is_err() {
                return None;
            }
            Some(gt.in_loc(&tidb_base::gostd::time::local()))
        }
        _ => None,
    }
}

/// Decodes `mysql.user.password_lifetime` into `(lifetime_days, invalid)`.
// glue: decode mysql.user.password_lifetime with fail-closed type validation
#[allow(non_upper_case_globals)]
fn decode_password_lifetime(row: &HashMap<i64, Datum>, col_id: Option<i64>) -> (Option<u16>, bool) {
    let Some(d) = col_id.and_then(|id| row.get(&id)) else {
        return (None, false);
    };
    if d.is_null() {
        return (None, false);
    }
    match d.kind() {
        KindInt64 => {
            let v = d.get_int64();
            if v <= 0 {
                (Some(0), false)
            } else {
                (Some(u16::try_from(v).unwrap_or(u16::MAX)), false)
            }
        }
        KindUint64 => (
            Some(u16::try_from(d.get_uint64()).unwrap_or(u16::MAX)),
            false,
        ),
        _ => (None, true),
    }
}

/// Extracts `(has_failed_login_policy, email, resource_group)` from `mysql.user.User_attributes`
/// JSON (`$.Password_locking.*`, `$.metadata.email`, `$.resource_group`). Unparseable non-empty
/// JSON fails closed (`has_failed_login_policy = true`).
// glue: decode mysql.user.User_attributes JSON fields
fn decode_user_attributes(
    row: &HashMap<i64, Datum>,
    col_id: Option<i64>,
) -> (bool, String, String) {
    let Some(d) = col_id.and_then(|id| row.get(&id)) else {
        return (false, String::new(), String::new());
    };
    if d.is_null() {
        return (false, String::new(), String::new());
    }
    let raw = datum_string(d);
    if raw.trim().is_empty() {
        return (false, String::new(), String::new());
    }
    let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return (true, String::new(), String::new());
    };
    let email = val
        .get("metadata")
        .and_then(|m| m.get("email"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();
    let resource_group = val
        .get("resource_group")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();
    let has_policy = match val.get("Password_locking") {
        None => false,
        Some(locking) if locking.is_null() => false,
        Some(locking) => {
            let Some(obj) = locking.as_object() else {
                return (true, email, resource_group);
            };
            let attempts = obj
                .get("failed_login_attempts")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let lock_days = obj
                .get("password_lock_time_days")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let auto_locked = match obj.get("auto_account_locked") {
                Some(serde_json::Value::Bool(b)) => *b,
                Some(serde_json::Value::String(s)) => s.eq_ignore_ascii_case("Y") || s == "1",
                Some(serde_json::Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
                Some(serde_json::Value::Null) | None => false,
                Some(_) => true,
            };
            attempts > 0 || lock_days != 0 || auto_locked
        }
    };
    (has_policy, email, resource_group)
}

/// Converts a MySQL `SET` column string (e.g. `"Select,Insert,Update"`) into a [`PrivilegeType`]
/// bitmask (Go: `decodeSetToPrivilege` in `pkg/privilege/privileges/cache.go`).
// go: pkg/privilege/privileges/cache.go decodeSetToPrivilege L1
pub fn decode_set_to_privilege(s: &str) -> PrivilegeType {
    if s.is_empty() {
        return PrivilegeType(0);
    }
    let mut ret = PrivilegeType(0);
    for elem in s.split(',') {
        let (priv_, ok) = new_priv_from_set_enum(elem);
        if !ok {
            tidb_base::log_warn!(
                "unsupported privilege in SET column",
                "privilege" => elem,
            );
            continue;
        }
        ret = PrivilegeType(ret.0 | priv_.0);
    }
    ret
}

/// Resolves a privilege column name (`Select_priv`, etc.) to its [`PrivilegeType`].
// glue: map mysql.user / mysql.db column name to PrivilegeType
fn priv_from_col_name(col: &ColumnInfo) -> Option<PrivilegeType> {
    let (p, ok) = new_priv_from_column(&col.name.o);
    if ok {
        return Some(p);
    }
    let mut chars = col.name.l.chars();
    let first = chars.next()?.to_ascii_uppercase();
    let title: String = std::iter::once(first).chain(chars).collect();
    let (p, ok) = new_priv_from_column(&title);
    ok.then_some(p)
}

/// Decodes `mysql.user.max_user_connections` (`INT` / `BIGINT` / unsigned), defaulting to `0`.
// glue: decode mysql.user.max_user_connections datum
#[allow(non_upper_case_globals)]
fn decode_max_user_connections(row: &HashMap<i64, Datum>, col_id: Option<i64>) -> i64 {
    let Some(d) = col_id.and_then(|id| row.get(&id)) else {
        return 0;
    };
    if d.is_null() {
        return 0;
    }
    match d.kind() {
        KindInt64 => d.get_int64().max(0),
        KindUint64 => i64::try_from(d.get_uint64()).unwrap_or(i64::MAX),
        _ => 0,
    }
}

/// Decodes scanned TiKV records of `mysql.user` into `out`.
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.LoadUserTable L2 (direct tablecodec snapshot decode of mysql.user rows)
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.decodeUserTableRow L2 (decodes mysql.user columns into UserRecord)
pub fn decode_mysql_user(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<(), Error> {
    let host_id = require_col(tbl, "host")?;
    let user_id = require_col(tbl, "user")?;
    let auth_id = require_col(tbl, "authentication_string")?;
    let locked_id = optional_col(tbl, "account_locked");
    let plugin_id = optional_col(tbl, "plugin");
    let token_issuer_id = optional_col(tbl, "token_issuer");
    let pwd_expired_id = optional_col(tbl, "password_expired");
    let pwd_last_changed_id = optional_col(tbl, "password_last_changed");
    let pwd_lifetime_id = optional_col(tbl, "password_lifetime");
    let user_attrs_id = optional_col(tbl, "user_attributes");
    let max_user_conns_id = optional_col(tbl, "max_user_connections");
    let priv_cols: Vec<(i64, PrivilegeType)> = tbl
        .columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter(|c| c.field_type.get_type() == tidb_base::mysql::TypeEnum)
        .filter_map(|c| priv_from_col_name(c).map(|p| (c.id, p)))
        .collect();
    let decoder = RowDecoder::new(tbl);

    for (k, v) in records {
        if !tc::is_record_key(k) {
            continue;
        }
        let row = decoder.decode(k, v)?;
        let host = col_str(&row, Some(host_id)).to_lowercase();
        let user = col_str(&row, Some(user_id));
        let auth_string = col_str(&row, Some(auth_id));
        let plugin = col_str(&row, plugin_id);
        let token_issuer = col_str(&row, token_issuer_id);
        let account_locked = col_str(&row, locked_id).eq_ignore_ascii_case("Y");
        let password_expired = col_str(&row, pwd_expired_id).eq_ignore_ascii_case("Y");
        let password_last_changed = decode_password_last_changed(&row, pwd_last_changed_id);
        let (password_lifetime, password_lifetime_invalid) =
            decode_password_lifetime(&row, pwd_lifetime_id);
        let (has_failed_login_policy, email, resource_group) =
            decode_user_attributes(&row, user_attrs_id);
        let max_user_connections = decode_max_user_connections(&row, max_user_conns_id);
        let mut privs = 0u64;
        for &(cid, p) in &priv_cols {
            if col_str(&row, Some(cid)).eq_ignore_ascii_case("Y") {
                privs |= p.0;
            }
        }
        out.push_user(
            UserRecord::new(host, user, PrivilegeType(privs))
                .with_auth_string(auth_string)
                .with_auth_plugin(plugin)
                .with_auth_token_issuer(token_issuer)
                .with_email(email)
                .with_resource_group(resource_group)
                .with_max_user_connections(max_user_connections)
                .with_account_locked(account_locked)
                .with_password_expired(password_expired)
                .with_password_last_changed(password_last_changed)
                .with_password_lifetime(password_lifetime)
                .with_password_lifetime_invalid(password_lifetime_invalid)
                .with_failed_login_policy(has_failed_login_policy),
        );
    }
    Ok(())
}

/// Parses `default_password_lifetime` from scanned `mysql.global_variables` records.
// glue: extract default_password_lifetime from mysql.global_variables rows
fn parse_default_password_lifetime(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
) -> Result<Option<u64>, Error> {
    let name_id = require_col(tbl, "variable_name")?;
    let val_id = require_col(tbl, "variable_value")?;
    let decoder = RowDecoder::new(tbl);
    let mut parsed = Some(0);

    for (k, v) in records {
        if !tc::is_record_key(k) {
            continue;
        }
        let row = decoder.decode(k, v)?;
        let name = col_str(&row, Some(name_id));
        if !name.eq_ignore_ascii_case("default_password_lifetime") {
            continue;
        }
        let val = col_str(&row, Some(val_id));
        let trimmed = val.trim();
        parsed = if trimmed.is_empty() {
            Some(0)
        } else {
            match trimmed.parse::<u64>() {
                Ok(n) => Some(n),
                Err(_) => {
                    tidb_base::log_warn!(
                        "unparseable default_password_lifetime in mysql.global_variables; failing closed",
                        "value" => trimmed,
                    );
                    None
                }
            }
        };
    }
    Ok(parsed)
}

/// Decodes `default_password_lifetime` from `mysql.global_variables` into `out`.
// glue: decode mysql.global_variables default_password_lifetime into MySQLPrivilege
pub fn decode_mysql_global_variables(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<(), Error> {
    let parsed = parse_default_password_lifetime(tbl, records)?;
    out.set_default_password_lifetime_opt(parsed);
    Ok(())
}

/// Decodes scanned TiKV records of `mysql.global_priv` into `out` (Go `decodeGlobalPrivTableRow`).
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.LoadGlobalPrivTable L2 (direct tablecodec snapshot decode of mysql.global_priv rows)
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.decodeGlobalPrivTableRow L2 (decodes mysql.global_priv JSON into GlobalPrivRecord)
pub fn decode_mysql_global_priv(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<(), Error> {
    let host_id = require_col(tbl, "host")?;
    let user_id = require_col(tbl, "user")?;
    let priv_id = require_col(tbl, "priv")?;
    let decoder = RowDecoder::new(tbl);

    for (k, v) in records {
        if !tc::is_record_key(k) {
            continue;
        }
        let row = decoder.decode(k, v)?;
        let host = col_str(&row, Some(host_id)).to_lowercase();
        let user = col_str(&row, Some(user_id));
        let priv_data = col_str(&row, Some(priv_id));
        let (priv_val, broken) = parse_global_priv_json(&priv_data, &user, &host);
        out.push_global_priv(GlobalPrivRecord::with_priv(user, host, priv_val, broken));
    }
    Ok(())
}

/// Decodes `mysql.global_priv.Priv` JSON matching Go's `encoding/json.Unmarshal` semantics.
// glue: Go json.Unmarshal semantics for mysql.global_priv.Priv
fn parse_global_priv_json(priv_data: &str, user: &str, host: &str) -> (GlobalPrivValue, bool) {
    if priv_data.is_empty() {
        return (GlobalPrivValue::default(), false);
    }
    let log_broken = || {
        tidb_base::log_error!(
            "one user global priv data is broken, forbidden login until data be fixed",
            "user" => user,
            "host" => host,
        );
    };
    let mut val = match tidb_privilege::parse_global_priv_value_json(priv_data) {
        Ok(v) => v,
        Err(_) => {
            log_broken();
            return (GlobalPrivValue::default(), true);
        }
    };
    if !val.san.is_empty() {
        match tidb_base::tls::parse_and_check_san(&val.san) {
            Ok(parsed) => val.sans = parsed,
            Err(_) => {
                log_broken();
                return (GlobalPrivValue::default(), true);
            }
        }
    }
    (val, false)
}

/// Decodes scanned TiKV records of `mysql.db` into `out`.
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.LoadDBTable L2 (direct tablecodec snapshot decode of mysql.db rows)
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.decodeDBTableRow L2 (decodes mysql.db columns into DbRecord)
pub fn decode_mysql_db(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<(), Error> {
    let host_id = require_col(tbl, "host")?;
    let db_id = require_col(tbl, "db")?;
    let user_id = require_col(tbl, "user")?;
    let priv_cols: Vec<(i64, PrivilegeType)> = tbl
        .columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter(|c| c.field_type.get_type() == tidb_base::mysql::TypeEnum)
        .filter_map(|c| priv_from_col_name(c).map(|p| (c.id, p)))
        .collect();
    let decoder = RowDecoder::new(tbl);

    for (k, v) in records {
        if !tc::is_record_key(k) {
            continue;
        }
        let row = decoder.decode(k, v)?;
        let host = col_str(&row, Some(host_id)).to_lowercase();
        let db = col_str(&row, Some(db_id));
        let user = col_str(&row, Some(user_id));
        let mut privs = 0u64;
        for &(cid, p) in &priv_cols {
            if col_str(&row, Some(cid)).eq_ignore_ascii_case("Y") {
                privs |= p.0;
            }
        }
        out.push_db(DbRecord::new(user, host, db, PrivilegeType(privs)));
    }
    Ok(())
}

/// Decodes scanned TiKV records of `mysql.tables_priv` into `out`.
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.LoadTablesPrivTable L2 (direct tablecodec snapshot decode of mysql.tables_priv rows)
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.decodeTablesPrivTableRow L2 (decodes mysql.tables_priv columns into TablesPrivRecord)
pub fn decode_mysql_tables_priv(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<(), Error> {
    let host_id = require_col(tbl, "host")?;
    let db_id = require_col(tbl, "db")?;
    let user_id = require_col(tbl, "user")?;
    let table_name_id = require_col(tbl, "table_name")?;
    let table_priv_id = require_col(tbl, "table_priv")?;
    let column_priv_id = require_col(tbl, "column_priv")?;
    let decoder = RowDecoder::new(tbl);

    for (k, v) in records {
        if !tc::is_record_key(k) {
            continue;
        }
        let row = decoder.decode(k, v)?;
        let host = col_str(&row, Some(host_id)).to_lowercase();
        let db = col_str(&row, Some(db_id));
        let user = col_str(&row, Some(user_id));
        let table_name = col_str(&row, Some(table_name_id));
        let table_priv = decode_set_to_privilege(&col_str(&row, Some(table_priv_id)));
        let column_priv = decode_set_to_privilege(&col_str(&row, Some(column_priv_id)));
        out.push_table_priv(
            TablesPrivRecord::new(user, host, db, table_name, table_priv)
                .with_column_priv(column_priv),
        );
    }
    Ok(())
}

/// Decodes scanned TiKV records of `mysql.columns_priv` into `out`.
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.LoadColumnsPrivTable L2 (direct tablecodec snapshot decode of mysql.columns_priv rows)
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.decodeColumnsPrivTableRow L2 (decodes mysql.columns_priv columns into ColumnsPrivRecord)
pub fn decode_mysql_columns_priv(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<(), Error> {
    let host_id = require_col(tbl, "host")?;
    let db_id = require_col(tbl, "db")?;
    let user_id = require_col(tbl, "user")?;
    let table_name_id = require_col(tbl, "table_name")?;
    let column_name_id = require_col(tbl, "column_name")?;
    let column_priv_id = require_col(tbl, "column_priv")?;
    let decoder = RowDecoder::new(tbl);

    for (k, v) in records {
        if !tc::is_record_key(k) {
            continue;
        }
        let row = decoder.decode(k, v)?;
        let host = col_str(&row, Some(host_id)).to_lowercase();
        let db = col_str(&row, Some(db_id));
        let user = col_str(&row, Some(user_id));
        let table_name = col_str(&row, Some(table_name_id));
        let column_name = col_str(&row, Some(column_name_id));
        let column_priv = decode_set_to_privilege(&col_str(&row, Some(column_priv_id)));
        out.push_column_priv(ColumnsPrivRecord::new(
            user,
            host,
            db,
            table_name,
            column_name,
            column_priv,
        ));
    }
    Ok(())
}

/// Decodes scanned TiKV records of `mysql.global_grants` into `out`.
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.LoadGlobalGrantsTable L2 (direct tablecodec snapshot decode of mysql.global_grants rows)
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.decodeGlobalGrantsTableRow L2 (decodes mysql.global_grants columns into DynamicPrivRecord)
pub fn decode_mysql_global_grants(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<(), Error> {
    let host_id = require_col(tbl, "host")?;
    let user_id = require_col(tbl, "user")?;
    let priv_id = require_col(tbl, "priv")?;
    let grant_opt_id = require_col(tbl, "with_grant_option")?;
    let decoder = RowDecoder::new(tbl);

    for (k, v) in records {
        if !tc::is_record_key(k) {
            continue;
        }
        let row = decoder.decode(k, v)?;
        let host = col_str(&row, Some(host_id)).to_lowercase();
        let user = col_str(&row, Some(user_id));
        let priv_name = col_str(&row, Some(priv_id));
        let grant_option = col_str(&row, Some(grant_opt_id)).eq_ignore_ascii_case("Y");
        out.push_dynamic_priv(DynamicPrivRecord::new(user, host, priv_name, grant_option));
    }
    Ok(())
}

/// Decodes scanned TiKV records of `mysql.default_roles` into `out`.
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.LoadDefaultRoles L2 (direct tablecodec snapshot decode of mysql.default_roles rows)
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.decodeDefaultRoleTableRow L2 (decodes mysql.default_roles columns into DefaultRoleRecord)
pub fn decode_mysql_default_roles(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<(), Error> {
    let host_id = require_col(tbl, "host")?;
    let user_id = require_col(tbl, "user")?;
    let role_host_id = require_col(tbl, "default_role_host")?;
    let role_user_id = require_col(tbl, "default_role_user")?;
    let decoder = RowDecoder::new(tbl);

    for (k, v) in records {
        if !tc::is_record_key(k) {
            continue;
        }
        let row = decoder.decode(k, v)?;
        let host = col_str(&row, Some(host_id)).to_lowercase();
        let user = col_str(&row, Some(user_id));
        let role_host = col_str(&row, Some(role_host_id)).to_lowercase();
        let role_user = col_str(&row, Some(role_user_id));
        out.push_default_role(user, host, role_user, role_host);
    }
    Ok(())
}

/// Decodes scanned TiKV records of `mysql.role_edges` into `out`.
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.LoadRoleGraph L2 (direct tablecodec snapshot decode of mysql.role_edges rows)
// go: pkg/privilege/privileges/cache.go MySQLPrivilege.decodeRoleEdgesTable L2 (decodes mysql.role_edges columns into RoleGraph)
pub fn decode_mysql_role_edges(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<(), Error> {
    let from_host_id = require_col(tbl, "from_host")?;
    let from_user_id = require_col(tbl, "from_user")?;
    let to_host_id = require_col(tbl, "to_host")?;
    let to_user_id = require_col(tbl, "to_user")?;
    let decoder = RowDecoder::new(tbl);

    for (k, v) in records {
        if !tc::is_record_key(k) {
            continue;
        }
        let row = decoder.decode(k, v)?;
        let from_host = col_str(&row, Some(from_host_id)).to_lowercase();
        let from_user = col_str(&row, Some(from_user_id));
        let to_host = col_str(&row, Some(to_host_id)).to_lowercase();
        let to_user = col_str(&row, Some(to_user_id));
        out.add_role_edge(from_user, from_host, to_user, to_host);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicUsize;

    use parking_lot::Mutex;
    use tidb_base::mysql::{
        InsertPriv, SelectPriv, SuperPriv, TypeEnum, TypeJSON, TypeSet, TypeShort, TypeString,
        TypeTimestamp, TypeVarchar, UnsignedFlag, UpdatePriv,
    };
    use tidb_kv::context::Context;
    use tidb_kv::error::ErrNotExist;
    use tidb_kv::key::{Handle as KvHandle, IntHandle, Key, new_common_handle};
    use tidb_kv::kv::{
        BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
        OptionValue, PriorityHigh, Retriever, Snapshot, Storage, Transaction, TxnOption,
        ValueEntry, new_value_entry,
    };
    use tidb_kv::option::{
        InternalTxnPrivilege, Priority, RequestSourceInternal, RequestSourceType,
        TiKVClientReadTimeout,
    };
    use tidb_kv::version::new_version;
    use tidb_model::{IndexColumn, IndexInfo};
    use tidb_parser::model::CIStr;
    use tidb_privilege::{PrivilegeManager, SslType, UserPrivileges};
    use tidb_tablecodec::rowcodec::encoder::Encoder as RowEncoder;
    use tidb_types::core_time::ZeroCoreTime;
    use tidb_types::datum::{
        new_mysql_enum_datum, new_mysql_set_datum, new_string_datum, new_time_datum, new_uint_datum,
    };
    use tidb_types::enum_type::parse_enum_name;
    use tidb_types::json::parse_binary_json_from_string;
    use tidb_types::set_type::parse_set_name;
    use tidb_types::time::{from_date_checked, new_time};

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

    fn timestamp_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: FieldType::new(TypeTimestamp),
            state: StatePublic,
            ..Default::default()
        })
    }

    fn char_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
        let mut ft = FieldType::new(TypeString);
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    }

    fn varchar_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
        let mut ft = FieldType::new(TypeVarchar);
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    }

    fn enum_yn_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
        let mut ft = FieldType::new(TypeEnum);
        ft.set_elems(Some(vec![b"N".to_vec(), b"Y".to_vec()]));
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    }

    fn smallint_unsigned_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
        let mut ft = FieldType::new(TypeShort);
        ft.set_flag(UnsignedFlag);
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    }

    fn json_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: FieldType::new(TypeJSON),
            state: StatePublic,
            ..Default::default()
        })
    }

    fn set_priv_col(id: i64, offset: isize, name: &str, elems: &[&str]) -> Arc<ColumnInfo> {
        let mut ft = FieldType::new(TypeSet);
        ft.set_elems(Some(elems.iter().map(|s| s.as_bytes().to_vec()).collect()));
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    }

    fn encode_v2_record(
        table_id: i64,
        row_id: i64,
        col_ids: &[i64],
        datums: &[Datum],
    ) -> (Vec<u8>, Vec<u8>) {
        let mut enc = RowEncoder::default();
        enc.enable = true;
        let buf = enc
            .encode(Some(&utc()), col_ids, datums, None, Vec::new())
            .unwrap();
        let key = tc::encode_row_key_with_handle(table_id, &KvHandle::Int(IntHandle(row_id))).0;
        (key, buf)
    }

    fn encode_v1_record(
        table_id: i64,
        row_id: i64,
        col_ids: &[i64],
        datums: &[Datum],
    ) -> (Vec<u8>, Vec<u8>) {
        let mut enc = RowEncoder::default();
        enc.enable = false;
        let buf = tc::encode_row(Some(&utc()), datums, col_ids, None, Some(&mut enc)).unwrap();
        let key = tc::encode_row_key_with_handle(table_id, &KvHandle::Int(IntHandle(row_id))).0;
        (key, buf)
    }

    fn encode_common_handle_record(
        table_id: i64,
        pk_datums: &[Datum],
        val_col_ids: &[i64],
        val_datums: &[Datum],
    ) -> (Vec<u8>, Vec<u8>) {
        let mut encoded_pk = Vec::new();
        for d in pk_datums {
            tidb_codec::codec::encode_key(&utc(), &mut encoded_pk, std::slice::from_ref(d))
                .unwrap();
        }
        let handle = KvHandle::Common(Arc::new(new_common_handle(encoded_pk).unwrap()));
        let key = tc::encode_row_key_with_handle(table_id, &handle).0;
        let mut enc = RowEncoder::default();
        enc.enable = true;
        let buf = enc
            .encode(Some(&utc()), val_col_ids, val_datums, None, Vec::new())
            .unwrap();
        (key, buf)
    }

    #[test]
    fn decode_privilege_event_matches_go_semantics() {
        // Legacy empty payload -> All = true.
        let ev = decode_privilege_event(10, &[b"" as &[u8]]);
        assert!(ev.all);
        assert!(ev.user_list.is_empty());

        // Self-originated event skipped when self_server_id != 0.
        let self_json = br#"{"All":false,"ServerID":10,"UserList":["u1@%"]}"#;
        let ev = decode_privilege_event(10, &[self_json]);
        assert!(!ev.all);
        assert!(ev.user_list.is_empty());

        // Remote user list merged; null UserList handled cleanly.
        let r1 = br#"{"All":false,"ServerID":11,"UserList":["u1@%"]}"#;
        let r2 = br#"{"All":false,"ServerID":12,"UserList":null}"#;
        let r3 = br#"{"All":false,"ServerID":13,"UserList":["u2@localhost"]}"#;
        let ev = decode_privilege_event(10, &[r1 as &[u8], r2, r3]);
        assert!(!ev.all);
        assert_eq!(ev.user_list, vec!["u1@%", "u2@localhost"]);

        // All = true short-circuits.
        let all_json = br#"{"All":true,"ServerID":11,"UserList":null}"#;
        let ev = decode_privilege_event(10, &[r1 as &[u8], all_json, r3]);
        assert!(ev.all);

        // Invalid JSON falls back to All = true when no prior valid event was decoded.
        let ev = decode_privilege_event(10, &[b"{broken" as &[u8]]);
        assert!(ev.all);
    }

    #[tokio::test]
    async fn batch_read_more_data_coalesces_users_and_propagates_all() {
        struct QueueStream(std::collections::VecDeque<PrivilegeEvent>);

        #[async_trait::async_trait]
        impl PrivilegeEventStream for QueueStream {
            async fn next_event(&mut self) -> Result<Option<PrivilegeEvent>, Error> {
                Ok(self.0.pop_front())
            }
        }

        let mut stream = QueueStream(std::collections::VecDeque::from([
            PrivilegeEvent {
                all: false,
                server_id: 2,
                user_list: vec!["u2@%".to_owned()],
            },
            PrivilegeEvent {
                all: true,
                server_id: 3,
                user_list: Vec::new(),
            },
        ]));
        let initial = PrivilegeEvent {
            all: false,
            server_id: 1,
            user_list: vec!["u1@%".to_owned()],
        };
        let merged = batch_read_more_data(initial, &mut stream).await.unwrap();
        assert!(merged.all);
        assert_eq!(merged.user_list, vec!["u1@%", "u2@%"]);
    }

    #[test]
    fn decode_all_eight_mysql_privilege_tables_v1_v2_and_common_handle() {
        let mut mp = MySQLPrivilege::new();

        let user_tbl = TableInfo {
            id: 5,
            name: CIStr::new("user"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                varchar_col(3, 2, "authentication_string"),
                enum_yn_col(4, 3, "Select_priv"),
                enum_yn_col(5, 4, "Super_priv"),
                enum_yn_col(6, 5, "Account_locked"),
                char_col(7, 6, "Plugin"),
                enum_yn_col(8, 7, "password_expired"),
                smallint_unsigned_col(9, 8, "password_lifetime"),
                json_col(10, 9, "User_attributes"),
                timestamp_col(11, 10, "Password_last_changed"),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let yn = &[b"N".to_vec(), b"Y".to_vec()];
        let e_y = new_mysql_enum_datum(parse_enum_name(yn, b"Y", "").unwrap());
        let e_n = new_mysql_enum_datum(parse_enum_name(yn, b"N", "").unwrap());
        let ts_2026_utc = new_time_datum(new_time(
            from_date_checked(2026, 11, 1, 12, 30, 45, 0).0,
            TypeTimestamp,
            0,
        ));
        let ts_zero = new_time_datum(new_time(ZeroCoreTime, TypeTimestamp, 0));
        let mut lock_policy_json = Datum::default();
        lock_policy_json.set_mysql_json(
            parse_binary_json_from_string(
                br#"{"Password_locking":{"failed_login_attempts":3,"password_lock_time_days":2}}"#,
            )
            .unwrap(),
        );

        let user_rows = vec![
            encode_v1_record(
                5,
                1,
                &[1, 2, 3, 4, 5, 6, 7, 8],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("root".to_owned()),
                    new_string_datum("*23AE809DDACAF96AF0FD78ED04B6A265E05AA257".to_owned()),
                    e_y.clone(),
                    e_y.clone(),
                    e_n.clone(),
                    new_string_datum(String::new()),
                    e_n.clone(),
                ],
            ),
            encode_v2_record(
                5,
                2,
                &[1, 2, 3, 4, 5, 6, 7, 11],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("u_app".to_owned()),
                    new_string_datum(String::new()),
                    e_n.clone(),
                    e_n.clone(),
                    e_n.clone(),
                    new_string_datum("mysql_native_password".to_owned()),
                    ts_2026_utc,
                ],
            ),
            encode_v2_record(
                5,
                3,
                &[1, 2, 3, 4, 5, 6, 11],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("r_reader".to_owned()),
                    new_string_datum(String::new()),
                    e_n.clone(),
                    e_n.clone(),
                    e_y.clone(),
                    ts_zero,
                ],
            ),
            encode_v2_record(
                5,
                4,
                &[1, 2, 3, 4, 5, 6, 7],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("u_token".to_owned()),
                    new_string_datum(String::new()),
                    e_y.clone(),
                    e_n.clone(),
                    e_n.clone(),
                    new_string_datum("tidb_auth_token".to_owned()),
                ],
            ),
            encode_v2_record(
                5,
                5,
                &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("u_restricted".to_owned()),
                    new_string_datum(String::new()),
                    e_y.clone(),
                    e_n.clone(),
                    e_n.clone(),
                    new_string_datum("mysql_native_password".to_owned()),
                    e_y.clone(),
                    new_uint_datum(30),
                    lock_policy_json,
                ],
            ),
        ];
        decode_mysql_user(&user_tbl, &user_rows, &mut mp).unwrap();

        let gp_tbl = TableInfo {
            id: 12,
            name: CIStr::new("global_priv"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                varchar_col(3, 2, "Priv"),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let gp_rows = vec![
            encode_v2_record(
                12,
                1,
                &[1, 2, 3],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("u_ssl".to_owned()),
                    new_string_datum(r#"{"ssl_type":1}"#.to_owned()),
                ],
            ),
            encode_v2_record(
                12,
                2,
                &[1, 2, 3],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("u_broken_gp".to_owned()),
                    new_string_datum("{not-json".to_owned()),
                ],
            ),
            encode_v2_record(
                12,
                3,
                &[1, 2, 3],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("root".to_owned()),
                    new_string_datum(r#"{"ssl_type":0}"#.to_owned()),
                ],
            ),
        ];
        decode_mysql_global_priv(&gp_tbl, &gp_rows, &mut mp).unwrap();

        let db_tbl = TableInfo {
            id: 6,
            name: CIStr::new("db"),
            is_common_handle: true,
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "DB"),
                char_col(3, 2, "User"),
                enum_yn_col(4, 3, "Select_priv"),
                enum_yn_col(5, 4, "Insert_priv"),
            ]),
            indices: Some(vec![Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("PRIMARY"),
                primary: true,
                unique: true,
                columns: Some(vec![
                    IndexColumn {
                        name: CIStr::new("Host"),
                        offset: 0,
                        length: -1,
                        ..Default::default()
                    },
                    IndexColumn {
                        name: CIStr::new("DB"),
                        offset: 1,
                        length: -1,
                        ..Default::default()
                    },
                    IndexColumn {
                        name: CIStr::new("User"),
                        offset: 2,
                        length: -1,
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            })]),
            state: StatePublic,
            ..Default::default()
        };
        let db_rows = vec![encode_common_handle_record(
            6,
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("appdb".to_owned()),
                new_string_datum("u_app".to_owned()),
            ],
            &[4, 5],
            &[e_n.clone(), e_y.clone()],
        )];
        decode_mysql_db(&db_tbl, &db_rows, &mut mp).unwrap();

        let tbl_priv_elems = ["Select", "Insert", "Update", "Delete"];
        let col_priv_elems = ["Select", "Insert", "Update", "References"];
        let tables_priv_tbl = TableInfo {
            id: 7,
            name: CIStr::new("tables_priv"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "DB"),
                char_col(3, 2, "User"),
                char_col(4, 3, "Table_name"),
                set_priv_col(5, 4, "Table_priv", &tbl_priv_elems),
                set_priv_col(6, 5, "Column_priv", &col_priv_elems),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let tbl_priv_elems_bytes: Vec<Vec<u8>> = tbl_priv_elems
            .iter()
            .map(|s| s.as_bytes().to_vec())
            .collect();
        let col_priv_elems_bytes: Vec<Vec<u8>> = col_priv_elems
            .iter()
            .map(|s| s.as_bytes().to_vec())
            .collect();
        let set_sel_upd = new_mysql_set_datum(
            parse_set_name(&tbl_priv_elems_bytes, b"Select,Update", "").unwrap(),
            "",
        );
        let set_col_sel = new_mysql_set_datum(
            parse_set_name(&col_priv_elems_bytes, b"Select", "").unwrap(),
            "",
        );
        let tp_rows = vec![encode_v2_record(
            7,
            1,
            &[1, 2, 3, 4, 5, 6],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("test".to_owned()),
                new_string_datum("r_reader".to_owned()),
                new_string_datum("t_role".to_owned()),
                set_sel_upd,
                set_col_sel,
            ],
        )];
        decode_mysql_tables_priv(&tables_priv_tbl, &tp_rows, &mut mp).unwrap();

        let columns_priv_tbl = TableInfo {
            id: 8,
            name: CIStr::new("columns_priv"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "DB"),
                char_col(3, 2, "User"),
                char_col(4, 3, "Table_name"),
                char_col(5, 4, "Column_name"),
                set_priv_col(6, 5, "Column_priv", &col_priv_elems),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let cp_rows = vec![encode_v2_record(
            8,
            1,
            &[1, 2, 3, 4, 5, 6],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("test".to_owned()),
                new_string_datum("u_app".to_owned()),
                new_string_datum("t".to_owned()),
                new_string_datum("a".to_owned()),
                new_mysql_set_datum(
                    parse_set_name(&col_priv_elems_bytes, b"Select", "").unwrap(),
                    "",
                ),
            ],
        )];
        decode_mysql_columns_priv(&columns_priv_tbl, &cp_rows, &mut mp).unwrap();

        let gg_tbl = TableInfo {
            id: 9,
            name: CIStr::new("global_grants"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "Priv"),
                enum_yn_col(4, 3, "With_Grant_Option"),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let gg_rows = vec![encode_v2_record(
            9,
            1,
            &[1, 2, 3, 4],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("u_app".to_owned()),
                new_string_datum("BACKUP_ADMIN".to_owned()),
                e_y,
            ],
        )];
        decode_mysql_global_grants(&gg_tbl, &gg_rows, &mut mp).unwrap();

        let re_tbl = TableInfo {
            id: 10,
            name: CIStr::new("role_edges"),
            columns: Some(vec![
                char_col(1, 0, "FROM_HOST"),
                char_col(2, 1, "FROM_USER"),
                char_col(3, 2, "TO_HOST"),
                char_col(4, 3, "TO_USER"),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let re_rows = vec![encode_v2_record(
            10,
            1,
            &[1, 2, 3, 4],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("r_reader".to_owned()),
                new_string_datum("%".to_owned()),
                new_string_datum("u_app".to_owned()),
            ],
        )];
        decode_mysql_role_edges(&re_tbl, &re_rows, &mut mp).unwrap();

        let dr_tbl = TableInfo {
            id: 11,
            name: CIStr::new("default_roles"),
            columns: Some(vec![
                char_col(1, 0, "HOST"),
                char_col(2, 1, "USER"),
                char_col(3, 2, "DEFAULT_ROLE_HOST"),
                char_col(4, 3, "DEFAULT_ROLE_USER"),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let dr_rows = vec![encode_v2_record(
            11,
            1,
            &[1, 2, 3, 4],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("u_app".to_owned()),
                new_string_datum("%".to_owned()),
                new_string_datum("r_reader".to_owned()),
            ],
        )];
        decode_mysql_default_roles(&dr_tbl, &dr_rows, &mut mp).unwrap();

        let gv_tbl = TableInfo {
            id: 13,
            name: CIStr::new("global_variables"),
            columns: Some(vec![
                varchar_col(1, 0, "VARIABLE_NAME"),
                varchar_col(2, 1, "VARIABLE_VALUE"),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let gv_rows = vec![encode_v2_record(
            13,
            1,
            &[1, 2],
            &[
                new_string_datum("default_password_lifetime".to_owned()),
                new_string_datum("90".to_owned()),
            ],
        )];
        decode_mysql_global_variables(&gv_tbl, &gv_rows, &mut mp).unwrap();

        let handle = Arc::new(Handle::new(mp));
        let snap = handle.get();

        let root_rec = snap.match_user("root", "127.0.0.1").unwrap();
        assert_eq!(
            root_rec.auth_string,
            "*23AE809DDACAF96AF0FD78ED04B6A265E05AA257"
        );
        assert_eq!(root_rec.auth_plugin, "mysql_native_password");
        assert!(!root_rec.account_locked);
        assert!(!root_rec.password_expired);
        assert_eq!(root_rec.password_lifetime, None);
        assert!(!root_rec.has_failed_login_policy);
        assert_eq!(
            root_rec.privileges.0 & (SelectPriv.0 | SuperPriv.0),
            SelectPriv.0 | SuperPriv.0
        );

        let token_rec = snap.match_user("u_token", "127.0.0.1").unwrap();
        assert_eq!(token_rec.auth_plugin, "tidb_auth_token");

        let restricted_rec = snap.match_user("u_restricted", "127.0.0.1").unwrap();
        assert!(restricted_rec.password_expired);
        assert_eq!(restricted_rec.password_lifetime, Some(30));
        assert!(!restricted_rec.password_lifetime_invalid);
        assert!(restricted_rec.password_last_changed.is_none());
        assert!(restricted_rec.has_failed_login_policy);
        assert_eq!(snap.default_password_lifetime(), Some(90));

        let app_rec = snap.match_user("u_app", "127.0.0.1").unwrap();
        let (expected_gt, err) = new_time(
            from_date_checked(2026, 11, 1, 12, 30, 45, 0).0,
            TypeTimestamp,
            0,
        )
        .go_time(&utc());
        err.unwrap();
        assert_eq!(
            app_rec.password_last_changed.as_ref().map(|t| t.unix()),
            Some(expected_gt.unix())
        );
        let role_rec = snap.match_user("r_reader", "127.0.0.1").unwrap();
        assert!(role_rec.password_last_changed.is_none());

        let bad_gv_rows = vec![encode_v2_record(
            13,
            2,
            &[1, 2],
            &[
                new_string_datum("default_password_lifetime".to_owned()),
                new_string_datum("not-a-number".to_owned()),
            ],
        )];
        let mut mp_bad_gv = MySQLPrivilege::new();
        decode_mysql_global_variables(&gv_tbl, &bad_gv_rows, &mut mp_bad_gv).unwrap();
        assert_eq!(mp_bad_gv.default_password_lifetime(), None);

        assert_eq!(
            peek_mysql_table_lower_name(br#"{"name":{"O":"stats_meta","L":"stats_meta"}}"#)
                .as_deref(),
            Some("stats_meta")
        );
        assert!(!LOADED_MYSQL_TABLES.contains(&"stats_meta"));

        let gp_ssl = snap.match_global_priv("u_ssl", "127.0.0.1").unwrap();
        assert!(gp_ssl.require_ssl && !gp_ssl.broken);
        let gp_broken = snap.match_global_priv("u_broken_gp", "127.0.0.1").unwrap();
        assert!(gp_broken.broken && gp_broken.require_ssl);
        let gp_root = snap.match_global_priv("root", "127.0.0.1").unwrap();
        assert!(!gp_root.require_ssl && !gp_root.broken);

        let u_app = UserPrivileges::new("u_app", "%", Arc::clone(&handle));
        let default_roles = snap.get_default_roles("u_app", "%");
        assert_eq!(default_roles.len(), 1);
        assert_eq!(default_roles[0].username, "r_reader");

        assert!(u_app.request_verification(&[], "appdb", "x", "", InsertPriv));
        assert!(!u_app.request_verification(&[], "appdb", "x", "*", SelectPriv));
        assert!(u_app.db_is_visible(&[], "appdb"));

        assert!(u_app.request_verification(&[], "test", "t", "*", SelectPriv));
        assert!(u_app.request_verification(&[], "test", "t", "a", SelectPriv));
        assert!(!u_app.request_verification(&[], "test", "t", "b", SelectPriv));
        assert!(!u_app.request_verification(&[], "test", "t_role", "*", SelectPriv));
        assert!(u_app.request_verification(&default_roles, "test", "t_role", "*", SelectPriv));
        assert!(u_app.request_verification(&default_roles, "test", "t_role", "", UpdatePriv));
        assert!(u_app.request_dynamic_verification(&[], "BACKUP_ADMIN", true));

        let bad_user_tbl = TableInfo {
            id: 99,
            name: CIStr::new("user"),
            columns: Some(vec![char_col(1, 0, "Host")]),
            state: StatePublic,
            ..Default::default()
        };
        let mut mp_bad = MySQLPrivilege::new();
        assert!(decode_mysql_user(&bad_user_tbl, &[], &mut mp_bad).is_err());
    }

    #[test]
    fn decode_part2b_user_attrs_and_global_priv_x509_san() {
        use tidb_base::tls::SanType;

        let user_tbl = TableInfo {
            id: 50,
            name: CIStr::new("user"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "authentication_string"),
                char_col(4, 3, "plugin"),
                char_col(5, 4, "User_attributes"),
                char_col(6, 5, "Token_issuer"),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let user_rows = vec![encode_v2_record(
            50,
            1,
            &[1, 2, 3, 4, 5, 6],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("u_jwt".to_owned()),
                new_string_datum(String::new()),
                new_string_datum("tidb_auth_token".to_owned()),
                new_string_datum(
                    r#"{"metadata":{"email":"alice@example.com"},"resource_group":"rg1"}"#
                        .to_owned(),
                ),
                new_string_datum("https://issuer.example.com".to_owned()),
            ],
        )];
        let mut mp = MySQLPrivilege::new();
        decode_mysql_user(&user_tbl, &user_rows, &mut mp).unwrap();
        let rec = mp.match_user("u_jwt", "127.0.0.1").unwrap();
        assert_eq!(rec.email, "alice@example.com");
        assert_eq!(rec.auth_token_issuer, "https://issuer.example.com");
        assert_eq!(rec.resource_group, "rg1");

        let gp_tbl = TableInfo {
            id: 51,
            name: CIStr::new("global_priv"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "Priv"),
            ]),
            state: StatePublic,
            ..Default::default()
        };
        let gp_rows = vec![
            encode_v2_record(
                51,
                1,
                &[1, 2, 3],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("u_san".to_owned()),
                    new_string_datum(
                        r#"{"ssl_type":3,"ssl_cipher":"TLS_AES_256_GCM_SHA384","x509_issuer":"/C=US/O=PingCAP/CN=CA","x509_subject":"/CN=u_san","san":"URI:spiffe://cluster.local/ns/default/sa/u_san,DNS:u.local"}"#
                            .to_owned(),
                    ),
                ],
            ),
            encode_v2_record(
                51,
                2,
                &[1, 2, 3],
                &[
                    new_string_datum("%".to_owned()),
                    new_string_datum("u_bad_san".to_owned()),
                    new_string_datum(r#"{"ssl_type":3,"san":"INVALID:foo"}"#.to_owned()),
                ],
            ),
        ];
        decode_mysql_global_priv(&gp_tbl, &gp_rows, &mut mp).unwrap();
        let gp_san = mp.match_global_priv("u_san", "127.0.0.1").unwrap();
        assert!(!gp_san.broken);
        assert!(gp_san.require_ssl);
        assert_eq!(gp_san.priv_.ssl_type, SslType::Specified);
        assert_eq!(gp_san.priv_.ssl_cipher, "TLS_AES_256_GCM_SHA384");
        assert_eq!(gp_san.priv_.x509_issuer, "/C=US/O=PingCAP/CN=CA");
        assert_eq!(gp_san.priv_.x509_subject, "/CN=u_san");
        assert_eq!(
            gp_san.priv_.sans.get(&SanType::Uri),
            Some(&vec![
                "spiffe://cluster.local/ns/default/sa/u_san".to_owned()
            ])
        );
        assert_eq!(
            gp_san.priv_.sans.get(&SanType::Dns),
            Some(&vec!["u.local".to_owned()])
        );

        let gp_bad = mp.match_global_priv("u_bad_san", "127.0.0.1").unwrap();
        assert!(gp_bad.broken);
        assert!(gp_bad.require_ssl);
    }

    #[test]
    fn parse_global_priv_json_matches_go_json_unmarshal_strictness() {
        let (val, broken) = parse_global_priv_json(r#"{"SSL_TYPE":1}"#, "u1", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::Any);

        let (val, broken) = parse_global_priv_json("null", "u2", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::None);
        let (val, broken) =
            parse_global_priv_json(r#"{"ssl_type":null,"ssl_cipher":null}"#, "u2", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::None);
        assert!(val.ssl_cipher.is_empty());

        let (_, broken) = parse_global_priv_json(r#"{"ssl_type":"1"}"#, "u3", "%");
        assert!(broken);
        let (_, broken) = parse_global_priv_json(r#"{"ssl_cipher":123}"#, "u4", "%");
        assert!(broken);
        let (_, broken) = parse_global_priv_json(r#"{"san":true}"#, "u5", "%");
        assert!(broken);

        let (val, broken) = parse_global_priv_json(r#"{"ssl_type":1,"SSL_TYPE":2}"#, "u6", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::X509);
        let (val, broken) = parse_global_priv_json(r#"{"SSL_TYPE":2,"ssl_type":1}"#, "u6", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::Any);
        let (val, broken) = parse_global_priv_json("{\"\u{017F}sl_type\":2}", "u6", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::X509);

        let (_, broken) = parse_global_priv_json(r#"{"ssl_type":"x","ssl_type":1}"#, "u7", "%");
        assert!(broken);
        let (_, broken) = parse_global_priv_json(r#"{"SSL_TYPE":"x","ssl_type":1}"#, "u7", "%");
        assert!(broken);
    }

    #[test]
    fn decode_mysql_table_infos_strict_json_and_non_core_ddl_job() {
        let make_pair = |id: i64, json: String| HashPair {
            field: meta::table_key_of(id),
            value: json.into_bytes(),
        };
        let user_tbl = TableInfo {
            id: 3,
            name: CIStr::new("user"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "authentication_string"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let valid_json = user_tbl.marshal_json().unwrap();
        let zero_json = format!(
            "{},\"future_zero_str\":\"\",\"future_zero_bool\":false}}",
            valid_json.trim_end().strip_suffix('}').unwrap()
        );
        let nonzero_json = format!(
            "{},\"future_nonzero\":true}}",
            valid_json.trim_end().strip_suffix('}').unwrap()
        );
        let ddl_job_tbl = TableInfo {
            id: 99,
            name: CIStr::new("tidb_ddl_job"),
            columns: Some(vec![char_col(1, 0, "job_meta")]),
            state: StatePublic,
            version: 6,
            ..Default::default()
        };
        let ddl_job_nonzero = format!(
            "{},\"future_ddl_feature\":42}}",
            ddl_job_tbl
                .marshal_json()
                .unwrap()
                .trim_end()
                .strip_suffix('}')
                .unwrap()
        );

        let decoded = decode_mysql_table_infos_hash_pairs(
            vec![make_pair(3, zero_json), make_pair(99, ddl_job_nonzero)],
            &["user", "tidb_ddl_job"],
        )
        .map_err(SystableLoadError::into_error)
        .unwrap();
        assert!(decoded.contains_key("user"));
        assert!(decoded.contains_key("tidb_ddl_job"));

        let err = decode_mysql_table_infos_hash_pairs(vec![make_pair(3, nonzero_json)], &["user"])
            .err()
            .unwrap()
            .into_error();
        assert!(err.to_string().contains("future_nonzero"), "{err}");

        let mut user_v6 = user_tbl.clone();
        user_v6.version = 6;
        let err = decode_mysql_table_infos_hash_pairs(
            vec![make_pair(3, user_v6.marshal_json().unwrap())],
            &["user"],
        )
        .err()
        .unwrap()
        .into_error();
        assert_eq!(
            String::from_utf8_lossy(&tidb_base::terror::to_sql_error(&err).message),
            "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for mysql.user (version 6)"
        );

        let mut user_missing_col = user_tbl;
        user_missing_col.columns = Some(vec![char_col(1, 0, "Host")]);
        let err = decode_mysql_table_infos_hash_pairs(
            vec![make_pair(3, user_missing_col.marshal_json().unwrap())],
            &["user"],
        )
        .err()
        .unwrap()
        .into_error();
        assert!(err.to_string().contains("required column"), "{err}");
    }

    #[tokio::test]
    async fn privilege_reload_outcome_tracks_full_vs_lightweight_and_transient_errors() {
        let _global_lock = crate::TEST_GLOBAL_LOCK.lock().await;
        let guard = UpgradeGuard::new();
        let full_flag = AtomicBool::new(false);
        let pwd_flag = AtomicBool::new(false);

        apply_privilege_reload_outcome(
            &guard,
            true,
            &full_flag,
            &pwd_flag,
            &Err(tidb_base::errors::new("TiKV region timeout")),
        );
        assert!(!guard.is_refused());

        apply_privilege_reload_outcome(
            &guard,
            true,
            &full_flag,
            &pwd_flag,
            &Err(tidb_base::errors::new(
                "decode row of mysql.user: corrupt datum",
            )),
        );
        assert!(!guard.is_refused());
        apply_privilege_reload_outcome(
            &guard,
            true,
            &full_flag,
            &pwd_flag,
            &Err(tidb_base::errors::new(
                "decode handle of mysql.user: short key",
            )),
        );
        assert!(!guard.is_refused());

        apply_privilege_reload_outcome(
            &guard,
            true,
            &full_flag,
            &pwd_flag,
            &Err(incompatible_systable_err(
                "mysql",
                "user",
                None,
                "required column 'authentication_string' missing",
            )),
        );
        assert!(guard.is_refused());
        assert_eq!(
            String::from_utf8_lossy(
                &tidb_base::terror::to_sql_error(&guard.check_admission().unwrap_err()).message
            ),
            "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for mysql.user: required column 'authentication_string' missing"
        );
        assert_eq!(
            read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            1
        );

        apply_privilege_reload_outcome(&guard, false, &full_flag, &pwd_flag, &Ok(()));
        assert!(guard.is_refused());

        apply_privilege_reload_outcome(&guard, true, &full_flag, &pwd_flag, &Ok(()));
        assert!(!guard.is_refused());
        assert_eq!(
            read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            0
        );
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

    struct RecordingSnapshot {
        data: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
        opts: Mutex<RecordedSnapOpts>,
        recorded: Arc<Mutex<Vec<(&'static str, RecordedSnapOpts)>>>,
        transient_failures_left: Arc<AtomicUsize>,
    }

    impl Getter for RecordingSnapshot {
        fn get<'a>(
            &'a self,
            _: &'a Context,
            k: &'a Key,
            _: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            let res = match self.data.lock().get(&k.0) {
                Some(v) => Ok(new_value_entry(v.clone(), 0)),
                None => Err(ErrNotExist.clone()),
            };
            Box::pin(async move { res })
        }
    }

    impl BatchGetter for RecordingSnapshot {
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

    impl Retriever for RecordingSnapshot {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            let is_meta = k.0.starts_with(b"m");
            let label = if is_meta { "meta" } else { "records" };
            self.recorded.lock().push((label, self.opts.lock().clone()));
            if is_meta
                && self
                    .transient_failures_left
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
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

    impl Snapshot for RecordingSnapshot {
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

    struct RecordingStorage {
        data: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
        recorded: Arc<Mutex<Vec<(&'static str, RecordedSnapOpts)>>>,
        transient_failures_left: Arc<AtomicUsize>,
        ts_calls: AtomicUsize,
    }

    impl Storage for RecordingStorage {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!("unused")
        }
        fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
            Arc::new(RecordingSnapshot {
                data: Arc::clone(&self.data),
                opts: Mutex::new(RecordedSnapOpts::default()),
                recorded: Arc::clone(&self.recorded),
                transient_failures_left: Arc::clone(&self.transient_failures_left),
            })
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!("unused")
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "recording-priv-store".to_owned()
        }
        fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
            self.ts_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(new_version(42)) })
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

    #[tokio::test]
    async fn privilege_loads_apply_priority_internal_source_tiered_timeouts_and_retry() {
        let user_tbl = TableInfo {
            id: 3,
            name: CIStr::new("user"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "authentication_string"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let gv_tbl = TableInfo {
            id: 4,
            name: CIStr::new("global_variables"),
            columns: Some(vec![
                char_col(1, 0, "VARIABLE_NAME"),
                char_col(2, 1, "VARIABLE_VALUE"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let user_row = encode_v2_record(
            3,
            1,
            &[1, 2, 3],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("root".to_owned()),
                new_string_datum(String::new()),
            ],
        );
        let gv_row = encode_v2_record(
            4,
            1,
            &[1, 2],
            &[
                new_string_datum("default_password_lifetime".to_owned()),
                new_string_datum("90".to_owned()),
            ],
        );

        let data = Arc::new(Mutex::new(BTreeMap::new()));
        let store = RecordingStorage {
            data: Arc::clone(&data),
            recorded: Arc::new(Mutex::new(Vec::new())),
            transient_failures_left: Arc::new(AtomicUsize::new(2)),
            ts_calls: AtomicUsize::new(0),
        };
        let encoder = new_structure(
            store.get_snapshot(new_version(1)) as Arc<dyn Retriever>,
            b"m",
        );
        let db_key = meta::db_key_of(MYSQL_DB_ID);
        let global_priv_tbl = TableInfo {
            id: 5,
            name: CIStr::new("global_priv"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "Priv"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let global_grants_tbl = TableInfo {
            id: 6,
            name: CIStr::new("global_grants"),
            columns: Some(vec![
                char_col(1, 0, "User"),
                char_col(2, 1, "Host"),
                char_col(3, 2, "Priv"),
                char_col(4, 3, "With_grant_option"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        {
            let mut map = data.lock();
            map.insert(
                encoder.encode_hash_data_key(&db_key, &meta::table_key_of(3)),
                user_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(
                encoder.encode_hash_data_key(&db_key, &meta::table_key_of(4)),
                gv_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(
                encoder.encode_hash_data_key(&db_key, &meta::table_key_of(5)),
                global_priv_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(
                encoder.encode_hash_data_key(&db_key, &meta::table_key_of(6)),
                global_grants_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(user_row.0, user_row.1);
            map.insert(gv_row.0, gv_row.1);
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

        let mp = load_privileges_from_storage_with_policy(
            &store,
            &fast_policy,
            Duration::from_secs(15),
            None,
        )
        .await
        .unwrap();
        assert!(mp.match_user("root", "127.0.0.1").is_some());
        assert_eq!(mp.default_password_lifetime(), Some(90));
        assert_eq!(store.ts_calls.load(Ordering::SeqCst), 3);

        let recorded = std::mem::take(&mut *store.recorded.lock());
        let meta_opts: Vec<_> = recorded
            .iter()
            .filter(|(k, _)| *k == "meta")
            .map(|(_, o)| o)
            .collect();
        let rec_opts: Vec<_> = recorded
            .iter()
            .filter(|(k, _)| *k == "records")
            .map(|(_, o)| o)
            .collect();
        assert!(!meta_opts.is_empty());
        assert!(!rec_opts.is_empty());
        for o in meta_opts {
            assert_eq!(o.priority, Some(PriorityHigh));
            assert_eq!(o.internal, Some(true));
            assert_eq!(o.source_type.as_deref(), Some(InternalTxnPrivilege));
            assert_eq!(o.timeout_ms, Some(1000));
        }
        for o in rec_opts {
            assert_eq!(o.priority, Some(PriorityHigh));
            assert_eq!(o.internal, Some(true));
            assert_eq!(o.source_type.as_deref(), Some(InternalTxnPrivilege));
            assert_eq!(o.timeout_ms, Some(5000));
        }

        // Lightweight default_password_lifetime probe also applies tiered options and retries.
        store.ts_calls.store(0, Ordering::SeqCst);
        store.transient_failures_left.store(1, Ordering::SeqCst);
        let pwd = load_default_password_lifetime_from_storage_with_policy(
            &store,
            &fast_policy,
            Duration::from_secs(15),
            None,
        )
        .await
        .unwrap();
        assert_eq!(pwd, Some(90));
        assert_eq!(store.ts_calls.load(Ordering::SeqCst), 2);

        // L4 incompatible systable fails in 1 attempt without retrying.
        let mut bad_user = user_tbl;
        bad_user.version = 6;
        data.lock().insert(
            encoder.encode_hash_data_key(&db_key, &meta::table_key_of(3)),
            bad_user.marshal_json().unwrap().into_bytes(),
        );
        store.ts_calls.store(0, Ordering::SeqCst);
        let err = load_privileges_from_storage_with_policy(
            &store,
            &fast_policy,
            Duration::from_secs(15),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            is_incompatible_metadata(&err),
            "expected L4 error, got {err}"
        );
        assert_eq!(store.ts_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn privilege_sync_re_reads_live_server_id_after_lease_reacquire() {
        use std::sync::atomic::AtomicU64;

        let user_tbl = TableInfo {
            id: 3,
            name: CIStr::new("user"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "authentication_string"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let root_row = encode_v2_record(
            3,
            1,
            &[1, 2, 3],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("root".to_owned()),
                new_string_datum(String::new()),
            ],
        );
        let alice_row = encode_v2_record(
            3,
            2,
            &[1, 2, 3],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("alice".to_owned()),
                new_string_datum(String::new()),
            ],
        );
        let data = Arc::new(Mutex::new(BTreeMap::new()));
        let store = Arc::new(RecordingStorage {
            data: Arc::clone(&data),
            recorded: Arc::new(Mutex::new(Vec::new())),
            transient_failures_left: Arc::new(AtomicUsize::new(0)),
            ts_calls: AtomicUsize::new(0),
        });
        let encoder = new_structure(
            store.get_snapshot(new_version(1)) as Arc<dyn Retriever>,
            b"m",
        );
        let db_key = meta::db_key_of(MYSQL_DB_ID);
        let global_priv_tbl = TableInfo {
            id: 5,
            name: CIStr::new("global_priv"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "Priv"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let global_grants_tbl = TableInfo {
            id: 6,
            name: CIStr::new("global_grants"),
            columns: Some(vec![
                char_col(1, 0, "User"),
                char_col(2, 1, "Host"),
                char_col(3, 2, "Priv"),
                char_col(4, 3, "With_grant_option"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        {
            let mut map = data.lock();
            map.insert(
                encoder.encode_hash_data_key(&db_key, &meta::table_key_of(3)),
                user_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(
                encoder.encode_hash_data_key(&db_key, &meta::table_key_of(5)),
                global_priv_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(
                encoder.encode_hash_data_key(&db_key, &meta::table_key_of(6)),
                global_grants_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(root_row.0, root_row.1);
            map.insert(alice_row.0.clone(), alice_row.1);
        }

        let sync = PrivilegeSync::start_on_with_guard(
            Arc::clone(&store) as Arc<dyn Storage>,
            Vec::new(),
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("start PrivilegeSync");
        assert!(
            sync.handle()
                .get()
                .match_user("alice", "127.0.0.1")
                .is_some()
        );

        let live_sid = Arc::new(AtomicU64::new(42));
        let sid_reader = Arc::clone(&live_sid);
        sync.set_server_id_getter(Arc::new(move || sid_reader.load(Ordering::SeqCst)));

        let old_id_event = serde_json::to_vec(&PrivilegeEvent {
            server_id: 42,
            all: false,
            user_list: vec!["alice@%".to_owned()],
        })
        .unwrap();
        let new_id_event = serde_json::to_vec(&PrivilegeEvent {
            server_id: 99,
            all: false,
            user_list: vec!["alice@%".to_owned()],
        })
        .unwrap();

        // 1. While our live server_id is 42, an event carrying server_id=42 is skipped.
        let ev1 = sync.inner.decode_values(&[&old_id_event]);
        assert!(
            !ev1.all && ev1.user_list.is_empty(),
            "event from current server_id=42 must be skipped"
        );

        // 2. Simulate PD lease loss (0) and re-acquisition with a new ID (99); a Go TiDB node
        //    reusing our old ID 42 revokes/drops alice and publishes server_id=42.
        live_sid.store(0, Ordering::SeqCst);
        let ev_lost = sync.inner.decode_values(&[&old_id_event]);
        assert_eq!(
            ev_lost.user_list,
            vec!["alice@%".to_owned()],
            "when server_id=0 (PD lease lost), events carrying old ID 42 must not be skipped"
        );

        live_sid.store(99, Ordering::SeqCst);
        data.lock().remove(&alice_row.0);
        let ev2 = sync.inner.decode_values(&[&old_id_event]);
        assert_eq!(
            ev2.user_list,
            vec!["alice@%".to_owned()],
            "after server_id changes 42 -> 99, events carrying old ID 42 must still trigger reload"
        );
        sync.inner
            .reload(&ev2)
            .await
            .expect("reload after old-ID event");
        assert!(
            sync.handle()
                .get()
                .match_user("alice", "127.0.0.1")
                .is_none(),
            "REVOKE/DROP from peer reusing old server_id=42 must be reflected immediately"
        );

        // 3. Events carrying our new live server_id=99 are skipped.
        let ev3 = sync.inner.decode_values(&[&new_id_event]);
        assert!(
            !ev3.all && ev3.user_list.is_empty(),
            "event from new live server_id=99 must be skipped"
        );

        sync.shutdown();
    }

    #[tokio::test]
    async fn missing_required_global_priv_or_global_grants_fails_load_and_preserves_snapshot() {
        let user_tbl = TableInfo {
            id: 3,
            name: CIStr::new("user"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "authentication_string"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let global_priv_tbl = TableInfo {
            id: 5,
            name: CIStr::new("global_priv"),
            columns: Some(vec![
                char_col(1, 0, "Host"),
                char_col(2, 1, "User"),
                char_col(3, 2, "Priv"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let global_grants_tbl = TableInfo {
            id: 6,
            name: CIStr::new("global_grants"),
            columns: Some(vec![
                char_col(1, 0, "User"),
                char_col(2, 1, "Host"),
                char_col(3, 2, "Priv"),
                char_col(4, 3, "With_grant_option"),
            ]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let root_row = encode_v2_record(
            3,
            1,
            &[1, 2, 3],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("root".to_owned()),
                new_string_datum(String::new()),
            ],
        );

        let data = Arc::new(Mutex::new(BTreeMap::new()));
        let store = Arc::new(RecordingStorage {
            data: Arc::clone(&data),
            recorded: Arc::new(Mutex::new(Vec::new())),
            transient_failures_left: Arc::new(AtomicUsize::new(0)),
            ts_calls: AtomicUsize::new(0),
        });
        let encoder = new_structure(
            store.get_snapshot(new_version(1)) as Arc<dyn Retriever>,
            b"m",
        );
        let db_key = meta::db_key_of(MYSQL_DB_ID);
        let k_user = encoder.encode_hash_data_key(&db_key, &meta::table_key_of(3));
        let k_global_priv = encoder.encode_hash_data_key(&db_key, &meta::table_key_of(5));
        let k_global_grants = encoder.encode_hash_data_key(&db_key, &meta::table_key_of(6));

        let fast_policy = MetaReadPolicy {
            probe_timeout: Duration::from_secs(1),
            full_load_timeout: Duration::from_secs(5),
            retry_backoffs: vec![Duration::from_millis(2)],
            jitter_percent: 0,
            max_retry_budget: None,
        };

        // 1. All 3 required tables present (optional db/tables_priv/columns_priv/default_roles/role_edges absent) -> succeeds.
        {
            let mut map = data.lock();
            map.insert(
                k_user.clone(),
                user_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(
                k_global_priv.clone(),
                global_priv_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(
                k_global_grants.clone(),
                global_grants_tbl.marshal_json().unwrap().into_bytes(),
            );
            map.insert(root_row.0.clone(), root_row.1.clone());
        }
        let sync = PrivilegeSync::start_on_with_guard(
            Arc::clone(&store) as Arc<dyn Storage>,
            Vec::new(),
            tokio::runtime::Handle::current(),
            None,
        )
        .await
        .expect("load succeeds when user, global_priv, and global_grants are present");
        assert!(
            sync.handle()
                .get()
                .match_user("root", "127.0.0.1")
                .is_some()
        );

        // 2. Missing `mysql.global_priv` fails non-retryably in 1 attempt and preserves prior snapshot.
        let saved_gp = data.lock().remove(&k_global_priv).unwrap();
        store.ts_calls.store(0, Ordering::SeqCst);
        let err = load_privileges_from_storage_with_policy(
            store.as_ref(),
            &fast_policy,
            Duration::from_secs(15),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("mysql.global_priv"),
            "expected mysql.global_priv error, got {err}"
        );
        assert_eq!(store.ts_calls.load(Ordering::SeqCst), 1);
        assert!(sync.reload_now().await.is_err());
        assert!(
            sync.handle()
                .get()
                .match_user("root", "127.0.0.1")
                .is_some()
        );

        // 3. Missing `mysql.global_grants` fails non-retryably in 1 attempt and preserves prior snapshot.
        {
            let mut map = data.lock();
            map.insert(k_global_priv.clone(), saved_gp);
            map.remove(&k_global_grants).unwrap();
        }
        store.ts_calls.store(0, Ordering::SeqCst);
        let err = load_privileges_from_storage_with_policy(
            store.as_ref(),
            &fast_policy,
            Duration::from_secs(15),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("mysql.global_grants"),
            "expected mysql.global_grants error, got {err}"
        );
        assert_eq!(store.ts_calls.load(Ordering::SeqCst), 1);
        assert!(sync.reload_now().await.is_err());
        assert!(
            sync.handle()
                .get()
                .match_user("root", "127.0.0.1")
                .is_some()
        );

        sync.shutdown();
    }
}
