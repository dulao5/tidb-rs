//! Cluster-backed `mysql.*` privilege table loading and live etcd `/tidb/privilege` reload
//! (D04.1 Part 5/5; Go: `pkg/privilege/privileges/cache.go`, `pkg/domain/domain.go`).
//!
//! Reads the eight MySQL privilege tables directly from TiKV at a single consistent TSO snapshot
//! using `tidb-tablecodec`:
//! - `mysql.user` (required)
//! - `mysql.global_priv` (TLS/SSL/X509/SAN requirements)
//! - `mysql.db`
//! - `mysql.tables_priv`
//! - `mysql.columns_priv`
//! - `mysql.global_grants`
//! - `mysql.default_roles`
//! - `mysql.role_edges`
//!
//! Startup fails fast if the initial load fails (never silently falling back to open access),
//! and corrupted `TableInfo` JSON or missing required columns are hard errors. Subsequent
//! background reloads mirror Go's `LoadPrivilegeLoop` (`pkg/domain/domain.go:1927, 1971-1975`):
//! - Reload once immediately whenever the etcd `/tidb/privilege` watch is established or
//!   reconnected (closing the startup-load-to-watch and reconnect/compaction windows).
//! - Coalesce bursts of `/tidb/privilege` watch events for 5 ms (up to 128 events) before
//!   running one reload.
//! - Periodic fallback refresh every 10 minutes when etcd is configured (5 minutes without
//!   etcd), resetting the timer after each watch-triggered reload.
//! - Transient runtime reload errors log a warning and preserve the last known good snapshot.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use etcd_client::{Client as EtcdClient, ConnectOptions, WatchOptions};
use futures::future::BoxFuture;
use poc_kv::{KeyRange, KvClient, ReadOptions};
use tidb_base::gostd::time::{Location, utc};
use tidb_base::incompatible_metadata::{
    bare_msg, incompatible_systable_err, is_core_systable, is_incompatible_metadata,
    is_strict_json_metadata_error,
};
use tidb_base::mysql::{PrivilegeType, new_priv_from_column, new_priv_from_set_enum};
use tidb_domain::{
    DEFAULT_SCHEMA_LEASE, MetaReadPolicy, SystableSource, UpgradeGuard, classify_systable_error,
    classify_systable_error_msg, decode_and_validate_core_systable,
    extract_core_systable_from_error,
};
use tidb_meta::keys as meta_keys;
use tidb_model::{ColumnInfo, IndexInfo, StatePublic, TableInfo};
use tidb_parser::types::FieldType;
use tidb_privilege::{
    ColumnsPrivRecord, DbRecord, DynamicPrivRecord, GlobalPrivRecord, GlobalPrivValue, Handle,
    MySQLPrivilege, SslType, TablesPrivRecord, UserRecord,
};
use tidb_systable::session_io::{MYSQL_DB_ID, SYS_VAR_CACHE_KEY, SYS_VAR_CACHE_PERIOD};
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{
    Datum, KindInt64, KindMysqlEnum, KindMysqlJSON, KindMysqlSet, KindMysqlTime, KindString,
    KindUint64,
};
use tokio::sync::Notify;

use crate::{Error, Result, keys};

/// Periodic fallback reload interval with etcd watch active (Go `domain.go:1927`: 10 min).
const PRIVILEGE_REFRESH_TICK_WITH_ETCD: Duration = Duration::from_secs(600);
/// Periodic fallback reload interval without etcd watch (Go `domain.go:1927`: 5 min).
const PRIVILEGE_REFRESH_TICK_NO_ETCD: Duration = Duration::from_secs(300);
/// Watch event batching window and max batch size (Go `domain.go:1971-1975`: 5 ms, 128 events).
const WATCH_BATCH_WINDOW: Duration = Duration::from_millis(5);
const WATCH_BATCH_MAX: usize = 128;
/// Timeout of one etcd get/watch request.
const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(2);

/// Live cluster privilege synchronization handle.
#[derive(Clone)]
pub struct PrivilegeSync {
    inner: Arc<Inner>,
}

struct Inner {
    kv: KvClient,
    handle: Arc<Handle>,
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
    pub async fn start_on_with_guard(
        kv: KvClient,
        pd_endpoints: Vec<String>,
        ctrl_handle: tokio::runtime::Handle,
        upgrade_guard: Option<Arc<UpgradeGuard>>,
    ) -> Result<Self> {
        let handle_for_tasks = ctrl_handle.clone();
        ctrl_handle
            .spawn(async move {
                let initial = load_privileges_from_kv(&kv).await?;
                let handle = Arc::new(Handle::new(initial));
                let (stop, _) = tokio::sync::watch::channel(false);
                let has_etcd = !pd_endpoints.is_empty();
                let inner = Arc::new(Inner {
                    kv,
                    handle,
                    upgrade_guard,
                    full_priv_incompat: AtomicBool::new(false),
                    pwd_var_incompat: AtomicBool::new(false),
                    reload_lock: tokio::sync::Mutex::new(()),
                    reset_tick: Notify::new(),
                    reset_sysvar_tick: Notify::new(),
                    stop,
                });
                if has_etcd {
                    handle_for_tasks.spawn(inner.clone().watch_loop(pd_endpoints));
                }
                let tick = if has_etcd {
                    PRIVILEGE_REFRESH_TICK_WITH_ETCD
                } else {
                    PRIVILEGE_REFRESH_TICK_NO_ETCD
                };
                handle_for_tasks.spawn(inner.clone().periodic_refresh_loop(tick));
                handle_for_tasks.spawn(
                    inner
                        .clone()
                        .periodic_sysvar_refresh_loop(SYS_VAR_CACHE_PERIOD),
                );
                tidb_base::log_info!("cluster privilege cache loaded from mysql.*");
                Ok(Self { inner })
            })
            .await
            .map_err(|e| Error::Other(format!("privilege sync startup task failed: {e}")))?
    }

    /// Returns the live lock-free [`Handle`] shared by all sessions.
    pub fn handle(&self) -> &Arc<Handle> {
        &self.inner.handle
    }

    /// Reloads all `mysql.*` privilege tables from TiKV at a fresh TSO and atomically swaps the
    /// [`Handle`] snapshot. On error, leaves the existing snapshot intact.
    pub async fn reload_now(&self) -> Result<()> {
        self.inner.reload().await
    }

    /// Stops background watch and periodic refresh tasks.
    pub fn shutdown(&self) {
        self.inner.stop.send_replace(true);
    }
}

impl Inner {
    fn stopped(&self) -> bool {
        *self.stop.borrow()
    }

    async fn reload(&self) -> Result<()> {
        let _guard = self.reload_lock.lock().await;
        let mut stop_rx = self.stop.subscribe();
        let res = load_privileges_from_backend(
            &self.kv,
            &MetaReadPolicy::default(),
            DEFAULT_SCHEMA_LEASE,
            Some(&mut stop_rx),
        )
        .await;
        match res {
            Ok(next) => {
                self.handle.replace(next);
                self.report_reload_outcome(true, &Ok(()));
                Ok(())
            }
            Err(e) => {
                let outcome = Err(e);
                self.report_reload_outcome(true, &outcome);
                outcome
            }
        }
    }

    /// Lightweight refresh of `@@global.default_password_lifetime` from `mysql.global_variables`,
    /// triggered by etcd `/tidb/sysvars` (`SET GLOBAL`) notifications and the 30s fallback tick.
    async fn reload_default_password_lifetime(&self) -> Result<()> {
        let _guard = self.reload_lock.lock().await;
        let mut stop_rx = self.stop.subscribe();
        match load_default_password_lifetime_from_backend(
            &self.kv,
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

    fn report_reload_outcome(&self, is_full: bool, res: &Result<()>) {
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

    async fn periodic_refresh_loop(self: Arc<Self>, tick: Duration) {
        let mut stop = self.stop.subscribe();
        while !self.stopped() {
            tokio::select! {
                _ = tokio::time::sleep(tick) => {
                    if self.stopped() {
                        return;
                    }
                    if let Err(e) = self.reload().await {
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
                _ = stop.changed() => return,
            }
        }
    }

    async fn periodic_sysvar_refresh_loop(self: Arc<Self>, tick: Duration) {
        let mut stop = self.stop.subscribe();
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
                        && let Err(e) = self.reload().await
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

    async fn watch_once(
        &self,
        pd_endpoints: &[String],
        stop: &mut tokio::sync::watch::Receiver<bool>,
        backoff: &mut Duration,
    ) -> Result<()> {
        let mut etcd = EtcdClient::connect(
            pd_endpoints,
            Some(
                ConnectOptions::new()
                    .with_connect_timeout(Duration::from_secs(5))
                    .with_keep_alive(Duration::from_secs(10), Duration::from_secs(5)),
            ),
        )
        .await?;
        let resp = tokio::time::timeout(ETCD_OP_TIMEOUT, etcd.get(keys::PRIVILEGE_NOTIFY, None))
            .await
            .map_err(|_| Error::Timeout)??;
        let revision = resp.header().map_or(0, |h| h.revision());
        let (_priv_watcher, mut priv_stream) = tokio::time::timeout(
            ETCD_OP_TIMEOUT,
            etcd.watch(
                keys::PRIVILEGE_NOTIFY,
                Some(WatchOptions::new().with_start_revision(revision + 1)),
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        let (_sysvar_watcher, mut sysvar_stream) = tokio::time::timeout(
            ETCD_OP_TIMEOUT,
            etcd.watch(
                SYS_VAR_CACHE_KEY,
                Some(WatchOptions::new().with_start_revision(revision + 1)),
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??;

        // Reload once right after establishing/reconnecting both watch streams so any GRANT/REVOKE
        // or SET GLOBAL default_password_lifetime committed between startup (or a prior watch
        // error/compaction) and `revision + 1` is never missed.
        if let Err(e) = self.reload().await {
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
                m = priv_stream.message() => WatchEvent::Privilege(m?),
                m = sysvar_stream.message() => WatchEvent::SysVar(m?),
                _ = stop.changed() => WatchEvent::Stopped,
            };
            match ev {
                WatchEvent::Stopped => return Ok(()),
                WatchEvent::Privilege(msg) => {
                    let Some(msg) = msg else {
                        return Err(Error::Other("privilege watch stream ended".to_owned()));
                    };
                    if msg.canceled() {
                        return Err(Error::Other("privilege watch canceled".to_owned()));
                    }
                    if msg.events().is_empty() {
                        continue;
                    }
                    let batched =
                        drain_watch_burst(&mut priv_stream, msg.events().len(), "privilege")
                            .await?;
                    tidb_base::log_debug!(
                        "received /tidb/privilege notification; reloading privilege cache",
                        "events" => batched as u64,
                    );
                    if let Err(e) = self.reload().await {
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
                        return Err(Error::Other("sysvar watch stream ended".to_owned()));
                    };
                    if msg.canceled() {
                        return Err(Error::Other("sysvar watch canceled".to_owned()));
                    }
                    if msg.events().is_empty() {
                        continue;
                    }
                    let batched =
                        drain_watch_burst(&mut sysvar_stream, msg.events().len(), "sysvar").await?;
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

/// Coalesces burst watch notifications for up to 5 ms / 128 events (Go `domain.go:1971-1975`).
async fn drain_watch_burst(
    stream: &mut etcd_client::WatchStream,
    initial: usize,
    kind: &str,
) -> Result<usize> {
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
                    return Err(Error::Other(format!("{kind} watch canceled")));
                }
                batched += more.events().len();
            }
            Ok(Ok(None)) => {
                return Err(Error::Other(format!("{kind} watch stream ended")));
            }
            Ok(Err(e)) => return Err(e.into()),
            Err(_) => break, // batch window elapsed
        }
    }
    Ok(batched)
}

/// Returns `true` for transient KV/network/timeout errors during control-plane metadata &
/// privilege/sysvar scans, and `false` for deterministic metadata/JSON/systable/decode failures
/// that must fail immediately without burning retry budget inside `schema_lease`.
pub(crate) fn is_retryable_poc_error(err: &Error) -> bool {
    match err {
        Error::Base(base) => MetaReadPolicy::is_retryable_meta_error(base),
        Error::Kv(kv_err) => {
            if let Some(base) = kv_err.as_tidb_error() {
                return MetaReadPolicy::is_retryable_meta_error(base);
            }
            !matches!(kv_err, poc_kv::Error::KeyError(_))
        }
        Error::Meta(_) | Error::Sql(_) | Error::NonRetryableMeta(_) => false,
        Error::Etcd(_) | Error::Timeout => true,
        Error::Other(msg) => {
            let dummy = tidb_base::errors::new(msg.clone());
            MetaReadPolicy::is_retryable_meta_error(&dummy)
                && extract_core_systable_from_error(msg)
                    .and_then(|tbl| classify_systable_error_msg("mysql", tbl, msg))
                    .is_none()
        }
    }
}

/// Loads all `mysql.*` privilege tables from TiKV at a single consistent TSO snapshot.
pub async fn load_privileges_from_kv(kv: &KvClient) -> Result<MySQLPrivilege> {
    load_privileges_from_backend(kv, &MetaReadPolicy::default(), DEFAULT_SCHEMA_LEASE, None).await
}

pub(crate) async fn load_privileges_from_backend(
    kv: &dyn PrivilegeKvBackend,
    policy: &MetaReadPolicy,
    schema_lease: Duration,
    exit_rx: Option<&mut tokio::sync::watch::Receiver<bool>>,
) -> Result<MySQLPrivilege> {
    let meta_opts = ReadOptions::internal_control(
        tidb_kv::option::InternalTxnPrivilege,
        Some(policy.probe_timeout),
    );
    let data_opts = ReadOptions::internal_control(
        tidb_kv::option::InternalTxnPrivilege,
        Some(policy.full_load_timeout),
    );
    policy
        .retry_budgeted(schema_lease, exit_rx, is_retryable_poc_error, || async {
            let ts = kv.current_ts().await?;
            let tables = load_mysql_table_infos_filtered_with_options(
                kv,
                ts,
                LOADED_MYSQL_TABLES,
                &meta_opts,
            )
            .await?;

            let mut mp = MySQLPrivilege::new();

            // `mysql.user` is mandatory (matching Go `MySQLPrivilege.LoadAll`).
            let user_tbl = tables.get("user").ok_or_else(|| {
                Error::NonRetryableMeta("mysql.user table not found in cluster metadata".to_owned())
            })?;
            let user_rows =
                scan_table_records_with_options(kv, ts, user_tbl.id, &data_opts).await?;
            decode_mysql_user(user_tbl, &user_rows, &mut mp)?;

            // Remaining tables (7 privilege tables + `mysql.global_variables` for
            // `default_password_lifetime`): load if present; fail the whole snapshot on decode/KV error.
            type DecoderFn =
                fn(&TableInfo, &[(Vec<u8>, Vec<u8>)], &mut MySQLPrivilege) -> Result<()>;
            for (name, decoder) in [
                ("global_priv", decode_mysql_global_priv as DecoderFn),
                ("db", decode_mysql_db),
                ("tables_priv", decode_mysql_tables_priv),
                ("columns_priv", decode_mysql_columns_priv),
                ("global_grants", decode_mysql_global_grants),
                ("default_roles", decode_mysql_default_roles),
                ("role_edges", decode_mysql_role_edges),
                ("global_variables", decode_mysql_global_variables),
            ] {
                match tables.get(name) {
                    Some(tbl) => {
                        let rows =
                            scan_table_records_with_options(kv, ts, tbl.id, &data_opts).await?;
                        decoder(tbl, &rows, &mut mp)?;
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
        })
        .await
}

/// Lowercase names of `mysql.*` tables actually loaded by [`load_privileges_from_kv`].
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

fn peek_mysql_table_lower_name(raw: &[u8]) -> Option<String> {
    let val: serde_json::Value = serde_json::from_slice(raw).ok()?;
    val.get("name")
        .and_then(|n| n.get("L"))
        .and_then(|s| s.as_str())
        .map(str::to_lowercase)
}

/// Loads only `@@global.default_password_lifetime` from `mysql.global_variables` at a fresh TSO.
pub async fn load_default_password_lifetime_from_kv(kv: &KvClient) -> Result<Option<u64>> {
    load_default_password_lifetime_from_backend(
        kv,
        &MetaReadPolicy::default(),
        DEFAULT_SCHEMA_LEASE,
        None,
    )
    .await
}

pub(crate) async fn load_default_password_lifetime_from_backend(
    kv: &dyn PrivilegeKvBackend,
    policy: &MetaReadPolicy,
    schema_lease: Duration,
    exit_rx: Option<&mut tokio::sync::watch::Receiver<bool>>,
) -> Result<Option<u64>> {
    let meta_opts = ReadOptions::internal_control(
        tidb_kv::option::InternalTxnPrivilege,
        Some(policy.probe_timeout),
    );
    let data_opts = ReadOptions::internal_control(
        tidb_kv::option::InternalTxnPrivilege,
        Some(policy.full_load_timeout),
    );
    policy
        .retry_budgeted(schema_lease, exit_rx, is_retryable_poc_error, || async {
            let ts = kv.current_ts().await?;
            let tables = load_mysql_table_infos_filtered_with_options(
                kv,
                ts,
                &["global_variables"],
                &meta_opts,
            )
            .await?;
            let Some(tbl) = tables.get("global_variables") else {
                return Ok(Some(0));
            };
            let rows = scan_table_records_with_options(kv, ts, tbl.id, &data_opts).await?;
            parse_default_password_lifetime(tbl, &rows)
        })
        .await
}

/// Updates L4 privilege refusal state on `UpgradeGuard` without losing track of transient vs
/// genuine metadata errors across full privilege vs lightweight `global_variables` reloads.
pub(crate) fn apply_privilege_reload_outcome(
    guard: &UpgradeGuard,
    is_full: bool,
    full_priv_incompat: &AtomicBool,
    pwd_var_incompat: &AtomicBool,
    res: &Result<()>,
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
        Err(e) => {
            if let Some(base_err) = e.as_base_error() {
                let tbl_opt = extract_core_systable_from_error(&bare_msg(base_err))
                    .or((!is_full).then_some("global_variables"));
                if (is_incompatible_metadata(base_err) || is_strict_json_metadata_error(base_err))
                    || tbl_opt
                        .and_then(|tbl| classify_systable_error("mysql", tbl, base_err))
                        .is_some()
                {
                    if is_full {
                        full_priv_incompat.store(true, Ordering::Release);
                    } else {
                        pwd_var_incompat.store(true, Ordering::Release);
                    }
                    guard.trigger_systable_refusal_error(
                        SystableSource::Privilege,
                        tbl_opt,
                        0,
                        0,
                        base_err,
                    );
                }
                return;
            }
            let msg = e.to_string();
            let tbl_opt =
                extract_core_systable_from_error(&msg).or((!is_full).then_some("global_variables"));
            let Some(tbl_name) = tbl_opt else {
                return;
            };
            if let Some(sys_err) = classify_systable_error_msg("mysql", tbl_name, &msg) {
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

pub(crate) type KvPairsFuture<'a> = BoxFuture<'a, Result<Vec<(Vec<u8>, Vec<u8>)>>>;

#[cfg(test)]
pub(crate) trait MetaKvReader: Send + Sync {
    fn scan_all(&self, ts: u64, range: KeyRange) -> KvPairsFuture<'_>;
}

pub(crate) trait PrivilegeKvBackend: Send + Sync {
    fn current_ts(&self) -> BoxFuture<'_, Result<u64>>;
    fn scan_all_with_options(
        &self,
        ts: u64,
        range: KeyRange,
        options: &ReadOptions,
    ) -> KvPairsFuture<'_>;
    fn scan_limit_with_options(
        &self,
        ts: u64,
        range: KeyRange,
        limit: u32,
        options: &ReadOptions,
    ) -> KvPairsFuture<'_>;
}

impl PrivilegeKvBackend for KvClient {
    fn current_ts(&self) -> BoxFuture<'_, Result<u64>> {
        let kv = self.clone();
        Box::pin(async move { Ok(kv.current_ts().await?) })
    }

    fn scan_all_with_options(
        &self,
        ts: u64,
        range: KeyRange,
        options: &ReadOptions,
    ) -> KvPairsFuture<'_> {
        let kv = self.clone();
        let opts = options.clone();
        Box::pin(async move { Ok(kv.snapshot_with_options(ts, opts).scan_all(range).await?) })
    }

    fn scan_limit_with_options(
        &self,
        ts: u64,
        range: KeyRange,
        limit: u32,
        options: &ReadOptions,
    ) -> KvPairsFuture<'_> {
        let kv = self.clone();
        let opts = options.clone();
        Box::pin(async move {
            Ok(kv
                .snapshot_with_options(ts, opts)
                .scan(range, limit)
                .await?)
        })
    }
}

#[cfg(test)]
pub(crate) async fn load_mysql_table_infos_filtered_with(
    kv: &dyn MetaKvReader,
    ts: u64,
    wanted: &[&str],
) -> Result<HashMap<String, TableInfo>> {
    let prefix = meta_keys::hash_data_prefix(&meta_keys::db_key(MYSQL_DB_ID));
    let range = KeyRange::new(prefix.clone(), meta_keys::prefix_next(&prefix));
    let pairs = kv.scan_all(ts, range).await?;
    decode_mysql_table_infos_pairs(pairs, &prefix, wanted)
}

pub(crate) async fn load_mysql_table_infos_filtered_with_options(
    kv: &dyn PrivilegeKvBackend,
    ts: u64,
    wanted: &[&str],
    options: &ReadOptions,
) -> Result<HashMap<String, TableInfo>> {
    let prefix = meta_keys::hash_data_prefix(&meta_keys::db_key(MYSQL_DB_ID));
    let range = KeyRange::new(prefix.clone(), meta_keys::prefix_next(&prefix));
    let pairs = kv.scan_all_with_options(ts, range, options).await?;
    decode_mysql_table_infos_pairs(pairs, &prefix, wanted)
}

pub(crate) fn decode_mysql_table_infos_pairs(
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    prefix: &[u8],
    wanted: &[&str],
) -> Result<HashMap<String, TableInfo>> {
    let mut out = HashMap::new();
    for (k, v) in pairs {
        let Some(field) = meta_keys::decode_hash_field(&k, prefix) else {
            continue;
        };
        let Some(table_id) = meta_keys::parse_table_key(&field) else {
            continue;
        };
        let lower_name = peek_mysql_table_lower_name(&v);
        if let Some(lower) = lower_name.as_deref()
            && !wanted.contains(&lower)
        {
            continue;
        }
        let check_strict = lower_name
            .as_deref()
            .is_none_or(|n| is_core_systable("mysql", n));
        let t = if check_strict {
            decode_and_validate_core_systable(&v, table_id, lower_name.as_deref())?
        } else {
            // Non-core `mysql.*` tables (e.g. `mysql.tidb_ddl_job`) stay lenient so unrelated
            // extensions never trigger L4 node refusal.
            let mut tbl = TableInfo::default();
            tbl.unmarshal_json(&v).map_err(|e| {
                Error::NonRetryableMeta(format!(
                    "corrupted TableInfo JSON in mysql meta (table_id={table_id}): {e}"
                ))
            })?;
            tbl
        };
        if t.state == StatePublic && wanted.contains(&t.name.l.as_str()) {
            out.insert(t.name.l.clone(), t);
        }
    }
    Ok(out)
}

/// Scans all record keys `t<table_id>_r...` of `table_id` at snapshot `ts` with explicit options.
pub(crate) async fn scan_table_records_with_options(
    kv: &dyn PrivilegeKvBackend,
    ts: u64,
    table_id: i64,
    options: &ReadOptions,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let start = tc::gen_table_record_prefix(table_id);
    let end = start.prefix_next();
    kv.scan_all_with_options(ts, KeyRange::new(start.0, end.0), options)
        .await
}

/// Returns `true` if `table_id` has at least one record key `t<table_id>_r...` at snapshot `ts`
/// (equivalent to `SELECT 1 FROM mysql.<table> LIMIT 1`).
pub(crate) async fn table_has_any_record_with_options(
    kv: &dyn PrivilegeKvBackend,
    ts: u64,
    table_id: i64,
    options: &ReadOptions,
) -> Result<bool> {
    let start = tc::gen_table_record_prefix(table_id);
    let end = start.prefix_next();
    let pairs = kv
        .scan_limit_with_options(ts, KeyRange::new(start.0, end.0), 1, options)
        .await?;
    Ok(!pairs.is_empty())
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

    fn decode(&self, key: &[u8], val: &[u8]) -> Result<HashMap<i64, Datum>> {
        let row =
            tc::decode_row_to_datum_map(val, &self.col_types, Some(&self.loc)).map_err(|e| {
                Error::NonRetryableMeta(format!("decode row of mysql.{}: {e}", self.table_name))
            })?;
        if self.handle_col_ids.is_empty() {
            return Ok(row);
        }
        let handle = tc::decode_row_key(key).map_err(|e| {
            Error::NonRetryableMeta(format!("decode handle of mysql.{}: {e}", self.table_name))
        })?;
        let (merged, res) = tc::decode_handle_to_datum_map(
            Some(&handle),
            &self.handle_col_ids,
            &self.col_types,
            Some(&self.loc),
            Some(row),
        );
        res.map_err(|e| {
            Error::NonRetryableMeta(format!(
                "decode handle datums of mysql.{}: {e}",
                self.table_name
            ))
        })?;
        Ok(merged)
    }
}

/// Returns primary-key handle column IDs for `tbl` (int-handle PK or common-handle primary index).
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

fn require_col(tbl: &TableInfo, name_lower: &str) -> Result<i64> {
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
            Error::Base(incompatible_systable_err(
                "mysql",
                tbl_display,
                None,
                &format!("required column '{name_lower}' missing"),
            ))
        })
}

fn optional_col(tbl: &TableInfo, name_lower: &str) -> Option<i64> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name_lower)
        .map(|c| c.id)
}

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

fn col_str(row: &HashMap<i64, Datum>, col_id: Option<i64>) -> String {
    col_id
        .and_then(|id| row.get(&id))
        .map(datum_string)
        .unwrap_or_default()
}

/// Decodes `mysql.user.password_last_changed` (`TIMESTAMP`, decoded in UTC by [`RowDecoder`])
/// into a `gotime::Time` in `gotime::local()`, matching Go `decodeUserTableRow`
/// (`pkg/privilege/privileges/cache.go:1070-1075`: instant decoded in `time.Local` so
/// `AddDate(0, 0, lifetime)` follows local calendar days and DST transitions).
/// Returns `None` for SQL `NULL`, zero timestamps (`0000-00-00 00:00:00`), missing column, or
/// invalid/unexpected datum types (which treat the password as expired when effective lifetime > 0).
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
/// When the column holds an unexpected non-null datum type, returns `(None, true)` so
/// `is_password_expired_at` fails closed rather than treating it as a huge valid lifetime.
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
        return (true, String::new(), String::new()); // fail closed on unparseable JSON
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

/// Resolves a privilege column name (`Select_priv`, etc.) to its [`PrivilegeType`], matching Go's
/// `mysql.Col2PrivType` with case-insensitive fallback for safety.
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

/// Decodes `mysql.user.max_user_connections` (`INT` / `BIGINT` / unsigned), defaulting to `0`
/// when NULL, missing, or negative.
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
pub fn decode_mysql_user(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<()> {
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
/// Returns `Some(0)` if the variable is absent or empty, `Some(days)` if valid, and `None`
/// (fail-closed) if the stored value is non-empty and unparseable.
fn parse_default_password_lifetime(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
) -> Result<Option<u64>> {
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
///
/// Accounts whose `mysql.user.password_lifetime` is `NULL` (the `CREATE USER` default) inherit
/// `@@global.default_password_lifetime`. Unparseable non-empty values fail closed (`None`).
pub fn decode_mysql_global_variables(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<()> {
    let parsed = parse_default_password_lifetime(tbl, records)?;
    out.set_default_password_lifetime_opt(parsed);
    Ok(())
}

/// Decodes scanned TiKV records of `mysql.global_priv` into `out` (Go `decodeGlobalPrivTableRow`).
pub fn decode_mysql_global_priv(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<()> {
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

/// Unicode simple case-folding match against an ASCII lowercase target, matching Go
/// `encoding/json`'s `strings.EqualFold` field-name matching (including Latin long s `ſ` -> `s`
/// and Kelvin sign `K` -> `k`).
// glue: Go strings.EqualFold against ASCII lowercase JSON struct tags
fn go_equal_fold_ascii(key: &str, ascii_lower_target: &str) -> bool {
    let mut key_chars = key.chars();
    let mut target_bytes = ascii_lower_target.bytes();
    loop {
        match (key_chars.next(), target_bytes.next()) {
            (None, None) => return true,
            (Some(c), Some(t)) => {
                let folded = match c {
                    '\u{017F}' => 's',
                    '\u{212A}' => 'k',
                    other => other.to_ascii_lowercase(),
                };
                if folded != char::from(t) {
                    return false;
                }
            }
            _ => return false,
        }
    }
}

/// Streaming `serde::Deserialize` target for `mysql.global_priv.Priv` matching Go's
/// `encoding/json.Unmarshal` semantics on `privileges.GlobalPrivValue`:
/// - accepts JSON `null` (default values) or a JSON object;
/// - visits every `(key, value)` entry in exact document order using Go Unicode case folding;
/// - validates every matching occurrence's type strictly (so `{"ssl_type":"x","ssl_type":1}`
///   fails on `"x"` rather than ignoring it);
/// - overwrites on each subsequent matching occurrence (last key in document order wins, so
///   `{"ssl_type":1,"SSL_TYPE":2}` yields `SslType::X509`);
/// - treats per-field `null` as a no-op (matching Go `encoding/json`).
struct RawGlobalPrivJson {
    ssl_type: SslType,
    ssl_cipher: String,
    x509_issuer: String,
    x509_subject: String,
    san: String,
}

impl Default for RawGlobalPrivJson {
    fn default() -> Self {
        Self {
            ssl_type: SslType::None,
            ssl_cipher: String::new(),
            x509_issuer: String::new(),
            x509_subject: String::new(),
            san: String::new(),
        }
    }
}

impl<'de> serde::Deserialize<'de> for RawGlobalPrivJson {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct GlobalPrivVisitor;

        impl<'de> serde::de::Visitor<'de> for GlobalPrivVisitor {
            type Value = RawGlobalPrivJson;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object or null for mysql.global_priv.Priv")
            }

            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(RawGlobalPrivJson::default())
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut out = RawGlobalPrivJson::default();
                while let Some(key) = map.next_key::<String>()? {
                    if go_equal_fold_ascii(&key, "ssl_type") {
                        if let Some(n) = map.next_value::<Option<i64>>()? {
                            out.ssl_type = SslType::from_i64(n).ok_or_else(|| {
                                serde::de::Error::custom(format!("invalid ssl_type {n}"))
                            })?;
                        }
                    } else if go_equal_fold_ascii(&key, "ssl_cipher") {
                        if let Some(s) = map.next_value::<Option<String>>()? {
                            out.ssl_cipher = s;
                        }
                    } else if go_equal_fold_ascii(&key, "x509_issuer") {
                        if let Some(s) = map.next_value::<Option<String>>()? {
                            out.x509_issuer = s;
                        }
                    } else if go_equal_fold_ascii(&key, "x509_subject") {
                        if let Some(s) = map.next_value::<Option<String>>()? {
                            out.x509_subject = s;
                        }
                    } else if go_equal_fold_ascii(&key, "san") {
                        if let Some(s) = map.next_value::<Option<String>>()? {
                            out.san = s;
                        }
                    } else {
                        let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(out)
            }
        }

        deserializer.deserialize_any(GlobalPrivVisitor)
    }
}

/// Decodes `mysql.global_priv.Priv` JSON matching Go's `encoding/json.Unmarshal` semantics:
/// - empty string or JSON `null` -> default (`SslType::None`), not broken;
/// - JSON object keys match case-insensitively (Unicode case folding) in document order, with
///   the last matching key winning and every matching occurrence strictly type-checked;
/// - JSON `null` for an individual field is a no-op (not broken);
/// - any field type mismatch, invalid `ssl_type`, invalid SAN, or non-object/malformed JSON
///   marks the record broken (`broken = true`) and logs Go's error line.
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
    let raw = match serde_json::from_str::<RawGlobalPrivJson>(priv_data) {
        Ok(v) => v,
        Err(_) => {
            log_broken();
            return (GlobalPrivValue::default(), true);
        }
    };
    let sans = if !raw.san.is_empty() {
        match tidb_base::tls::parse_and_check_san(&raw.san) {
            Ok(parsed) => parsed,
            Err(_) => {
                log_broken();
                return (GlobalPrivValue::default(), true);
            }
        }
    } else {
        std::collections::BTreeMap::new()
    };
    (
        GlobalPrivValue {
            ssl_type: raw.ssl_type,
            ssl_cipher: raw.ssl_cipher,
            x509_issuer: raw.x509_issuer,
            x509_subject: raw.x509_subject,
            san: raw.san,
            sans,
        },
        false,
    )
}

/// Decodes scanned TiKV records of `mysql.db` into `out`.
pub fn decode_mysql_db(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<()> {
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
pub fn decode_mysql_tables_priv(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<()> {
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
pub fn decode_mysql_columns_priv(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<()> {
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
pub fn decode_mysql_global_grants(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<()> {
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
pub fn decode_mysql_default_roles(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<()> {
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
pub fn decode_mysql_role_edges(
    tbl: &TableInfo,
    records: &[(Vec<u8>, Vec<u8>)],
    out: &mut MySQLPrivilege,
) -> Result<()> {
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
    use tidb_base::mysql::{
        InsertPriv, SelectPriv, SuperPriv, TypeEnum, TypeJSON, TypeSet, TypeShort, TypeString,
        TypeTimestamp, TypeVarchar, UnsignedFlag, UpdatePriv,
    };
    use tidb_kv::key::{Handle as KvHandle, IntHandle, new_common_handle};
    use tidb_model::{IndexColumn, IndexInfo};
    use tidb_parser::model::CIStr;
    use tidb_privilege::{PrivilegeManager, UserPrivileges};
    use tidb_tablecodec::rowcodec::encoder::Encoder as RowEncoder;
    use tidb_types::core_time::ZeroCoreTime;
    use tidb_types::datum::{
        new_mysql_enum_datum, new_mysql_set_datum, new_string_datum, new_time_datum, new_uint_datum,
    };
    use tidb_types::enum_type::parse_enum_name;
    use tidb_types::json::parse_binary_json_from_string;
    use tidb_types::set_type::parse_set_name;
    use tidb_types::time::{from_date_checked, new_time};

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
    fn decode_all_eight_mysql_privilege_tables_v1_v2_and_common_handle() {
        let mut mp = MySQLPrivilege::new();

        // 1. mysql.user (bootstrap-style columns, mixing row format v1 and v2, plus plugin,
        // password_expired, password_lifetime, and User_attributes failed-login policy).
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
            // v1-encoded root row (empty Plugin normalizes to mysql_native_password).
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
            // v2-encoded normal account with a concrete UTC Password_last_changed timestamp.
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
            // v2-encoded locked role row with zero Password_last_changed (decodes to None).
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
            // v2-encoded non-native plugin (`tidb_auth_token`) with empty authentication_string.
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
            // v2-encoded expired password + password_lifetime + Password_locking JSON.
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

        // 1b. mysql.global_priv (REQUIRE SSL, NONE, and broken JSON).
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

        // 2. mysql.db (clustered common-handle CHAR PK on (Host, DB, User)).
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

        // 3. mysql.tables_priv (SET column decoding).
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

        // 4. mysql.columns_priv.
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

        // 5. mysql.global_grants.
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
                e_y.clone(),
            ],
        )];
        decode_mysql_global_grants(&gg_tbl, &gg_rows, &mut mp).unwrap();

        // 6 & 7. mysql.role_edges + mysql.default_roles.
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

        // 8. mysql.global_variables (`default_password_lifetime`).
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

        // Verify v1-encoded root row, auth_plugin normalization, and privileges.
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

        // Verify `Password_last_changed` decoding (exact instant in `local()` vs zero timestamp).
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

        // Verify unparseable `default_password_lifetime` fails closed (`None`).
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

        // Verify unrelated mysql.* table names are skipped by `peek_mysql_table_lower_name`.
        assert_eq!(
            peek_mysql_table_lower_name(br#"{"name":{"O":"stats_meta","L":"stats_meta"}}"#)
                .as_deref(),
            Some("stats_meta")
        );
        assert!(!LOADED_MYSQL_TABLES.contains(&"stats_meta"));

        // Verify mysql.global_priv SSL & broken JSON decoding.
        let gp_ssl = snap.match_global_priv("u_ssl", "127.0.0.1").unwrap();
        assert!(gp_ssl.require_ssl && !gp_ssl.broken);
        let gp_broken = snap.match_global_priv("u_broken_gp", "127.0.0.1").unwrap();
        assert!(gp_broken.broken && gp_broken.require_ssl);
        let gp_root = snap.match_global_priv("root", "127.0.0.1").unwrap();
        assert!(!gp_root.require_ssl && !gp_root.broken);

        // Verify common-handle mysql.db decoding.
        let u_app = UserPrivileges::new("u_app", "%", Arc::clone(&handle));
        let default_roles = snap.get_default_roles("u_app", "%");
        assert_eq!(default_roles.len(), 1);
        assert_eq!(default_roles[0].username, "r_reader");

        assert!(u_app.request_verification(&[], "appdb", "x", "", InsertPriv));
        assert!(!u_app.request_verification(&[], "appdb", "x", "*", SelectPriv));
        assert!(u_app.db_is_visible(&[], "appdb"));

        // Verify mysql.columns_priv, tables_priv via role edge, and global_grants.
        assert!(u_app.request_verification(&[], "test", "t", "*", SelectPriv));
        assert!(u_app.request_verification(&[], "test", "t", "a", SelectPriv));
        assert!(!u_app.request_verification(&[], "test", "t", "b", SelectPriv));
        assert!(!u_app.request_verification(&[], "test", "t_role", "*", SelectPriv));
        assert!(u_app.request_verification(&default_roles, "test", "t_role", "*", SelectPriv));
        assert!(u_app.request_verification(&default_roles, "test", "t_role", "", UpdatePriv));
        assert!(u_app.request_dynamic_verification(&[], "BACKUP_ADMIN", true));

        // Verify missing required column fails hard instead of silently defaulting to "".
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
        use tidb_privilege::cache::SslType;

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
        // Case-insensitive key matching (`SSL_TYPE` -> SslType::Any, not broken).
        let (val, broken) = parse_global_priv_json(r#"{"SSL_TYPE":1}"#, "u1", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::Any);

        // Top-level `null` and field-level `null` -> defaults, NOT broken (Go json.Unmarshal).
        let (val, broken) = parse_global_priv_json("null", "u2", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::None);
        let (val, broken) =
            parse_global_priv_json(r#"{"ssl_type":null,"ssl_cipher":null}"#, "u2", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::None);
        assert!(val.ssl_cipher.is_empty());

        // Type mismatches mark the record broken (login denied, matching Go).
        let (_, broken) = parse_global_priv_json(r#"{"ssl_type":"1"}"#, "u3", "%");
        assert!(broken, "string ssl_type must mark global_priv broken");
        let (_, broken) = parse_global_priv_json(r#"{"ssl_cipher":123}"#, "u4", "%");
        assert!(broken, "numeric ssl_cipher must mark global_priv broken");
        let (_, broken) = parse_global_priv_json(r#"{"san":true}"#, "u5", "%");
        assert!(broken, "bool san must mark global_priv broken");

        // Duplicate keys differing only in case: last matching key in document order wins
        // (matching Go encoding/json.Unmarshal).
        let (val, broken) = parse_global_priv_json(r#"{"ssl_type":1,"SSL_TYPE":2}"#, "u6", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::X509);
        let (val, broken) = parse_global_priv_json(r#"{"SSL_TYPE":2,"ssl_type":1}"#, "u6", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::Any);
        // Unicode case folding (Latin small letter long s `\u017f` -> `s`).
        let (val, broken) = parse_global_priv_json("{\"\u{017F}sl_type\":2}", "u6", "%");
        assert!(!broken);
        assert_eq!(val.ssl_type, SslType::X509);

        // Invalid type on an earlier duplicate key MUST still mark the record broken.
        let (_, broken) = parse_global_priv_json(r#"{"ssl_type":"x","ssl_type":1}"#, "u7", "%");
        assert!(
            broken,
            "invalid earlier duplicate key must fail json unmarshal and mark broken"
        );
        let (_, broken) = parse_global_priv_json(r#"{"SSL_TYPE":"x","ssl_type":1}"#, "u7", "%");
        assert!(
            broken,
            "invalid earlier case-folded duplicate key must mark broken"
        );
    }

    #[test]
    fn decode_mysql_table_infos_strict_json_and_non_core_ddl_job() {
        use tidb_parser::model::CIStr;
        let prefix = meta_keys::hash_data_prefix(&meta_keys::db_key(MYSQL_DB_ID));
        let make_pair = |id: i64, json: String| {
            let key = meta_keys::hash_data_key(
                &meta_keys::db_key(MYSQL_DB_ID),
                &meta_keys::table_key(id),
            );
            (key, json.into_bytes())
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

        // Zero-value unknown field on core mysql.user + non-zero/v6 on non-core tidb_ddl_job succeed.
        let decoded = decode_mysql_table_infos_pairs(
            vec![make_pair(3, zero_json), make_pair(99, ddl_job_nonzero)],
            &prefix,
            &["user", "tidb_ddl_job"],
        )
        .unwrap();
        assert!(decoded.contains_key("user"));
        assert!(decoded.contains_key("tidb_ddl_job"));

        // Non-zero unknown field on core mysql.user fails strictly.
        let err =
            decode_mysql_table_infos_pairs(vec![make_pair(3, nonzero_json)], &prefix, &["user"])
                .unwrap_err();
        assert!(err.to_string().contains("future_nonzero"), "{err}");

        // TableInfo version > 5 on core mysql.user fails with typed 1105 L4 message.
        let mut user_v6 = user_tbl.clone();
        user_v6.version = 6;
        let err = decode_mysql_table_infos_pairs(
            vec![make_pair(3, user_v6.marshal_json().unwrap())],
            &prefix,
            &["user"],
        )
        .unwrap_err();
        let base_v6 = err.as_base_error().expect("typed L4 base error");
        assert_eq!(
            String::from_utf8_lossy(&tidb_base::terror::to_sql_error(base_v6).message),
            "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for mysql.user (version 6)"
        );

        // Missing required column on core mysql.user fails.
        let mut user_missing_col = user_tbl;
        user_missing_col.columns = Some(vec![char_col(1, 0, "Host")]);
        let err = decode_mysql_table_infos_pairs(
            vec![make_pair(3, user_missing_col.marshal_json().unwrap())],
            &prefix,
            &["user"],
        )
        .unwrap_err();
        assert!(err.to_string().contains("required column"), "{err}");
    }

    #[test]
    fn privilege_reload_outcome_tracks_full_vs_lightweight_and_transient_errors() {
        let _metric_lock = crate::UPGRADE_METRIC_TEST_LOCK.blocking_lock();
        let guard = UpgradeGuard::new();
        let full_flag = AtomicBool::new(false);
        let pwd_flag = AtomicBool::new(false);

        // Transient KV error leaves UpgradeGuard admissible.
        apply_privilege_reload_outcome(
            &guard,
            true,
            &full_flag,
            &pwd_flag,
            &Err(Error::Other("TiKV region timeout".to_owned())),
        );
        assert!(!guard.is_refused());

        // Row/handle decode failures are treated as transient (keep previous snapshot, no L4 refusal).
        apply_privilege_reload_outcome(
            &guard,
            true,
            &full_flag,
            &pwd_flag,
            &Err(Error::Other(
                "decode row of mysql.user: corrupt datum".to_owned(),
            )),
        );
        assert!(!guard.is_refused());
        apply_privilege_reload_outcome(
            &guard,
            true,
            &full_flag,
            &pwd_flag,
            &Err(Error::Other(
                "decode handle of mysql.user: short key".to_owned(),
            )),
        );
        assert!(!guard.is_refused());

        // Genuine mysql.user schema error activates L4 refusal cleanly without nested [rfc].
        apply_privilege_reload_outcome(
            &guard,
            true,
            &full_flag,
            &pwd_flag,
            &Err(Error::Base(incompatible_systable_err(
                "mysql",
                "user",
                None,
                "required column 'authentication_string' missing",
            ))),
        );
        assert!(guard.is_refused());
        assert_eq!(
            String::from_utf8_lossy(
                &tidb_base::terror::to_sql_error(&guard.check_admission().unwrap_err()).message
            ),
            "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for mysql.user: required column 'authentication_string' missing"
        );
        assert_eq!(
            crate::read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            1
        );

        // Lightweight global_variables success MUST NOT clear active full-privilege refusal.
        apply_privilege_reload_outcome(&guard, false, &full_flag, &pwd_flag, &Ok(()));
        assert!(guard.is_refused());

        // Full privilege reload success clears L4 refusal cleanly.
        apply_privilege_reload_outcome(&guard, true, &full_flag, &pwd_flag, &Ok(()));
        assert!(!guard.is_refused());
        assert_eq!(
            crate::read_unknown_metadata_gauge(tidb_metrics::UNKNOWN_META_SYSTABLE),
            0
        );
    }

    type TestRecordMap = HashMap<i64, Vec<(Vec<u8>, Vec<u8>)>>;

    struct RecordingPrivilegeBackend {
        recorded: parking_lot::Mutex<Vec<(String, ReadOptions)>>,
        transient_failures_left: std::sync::atomic::AtomicUsize,
        meta_pairs: parking_lot::Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
        record_pairs: parking_lot::Mutex<TestRecordMap>,
        ts_calls: std::sync::atomic::AtomicUsize,
    }

    impl RecordingPrivilegeBackend {
        fn new(meta_pairs: Vec<(Vec<u8>, Vec<u8>)>, record_pairs: TestRecordMap) -> Self {
            Self {
                recorded: parking_lot::Mutex::new(Vec::new()),
                transient_failures_left: std::sync::atomic::AtomicUsize::new(0),
                meta_pairs: parking_lot::Mutex::new(meta_pairs),
                record_pairs: parking_lot::Mutex::new(record_pairs),
                ts_calls: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    impl PrivilegeKvBackend for RecordingPrivilegeBackend {
        fn current_ts(&self) -> BoxFuture<'_, Result<u64>> {
            self.ts_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { Ok(42) })
        }

        fn scan_all_with_options(
            &self,
            _ts: u64,
            range: KeyRange,
            options: &ReadOptions,
        ) -> KvPairsFuture<'_> {
            let meta_prefix = meta_keys::hash_data_prefix(&meta_keys::db_key(MYSQL_DB_ID));
            let is_meta = range.start == meta_prefix;
            let label = if is_meta {
                "meta".to_owned()
            } else {
                "records".to_owned()
            };
            self.recorded.lock().push((label, options.clone()));
            if is_meta
                && self
                    .transient_failures_left
                    .try_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |n| n.checked_sub(1),
                    )
                    .is_ok()
            {
                return Box::pin(async {
                    Err(Error::Kv(poc_kv::Error::Unavailable(Box::new(
                        tikv_client::Error::StringError("KV read timed out after 1000ms".into()),
                    ))))
                });
            }
            let pairs = if is_meta {
                self.meta_pairs.lock().clone()
            } else {
                let mut matched = Vec::new();
                for (tid, rows) in self.record_pairs.lock().iter() {
                    if tc::gen_table_record_prefix(*tid).0 == range.start {
                        matched = rows.clone();
                        break;
                    }
                }
                matched
            };
            Box::pin(async move { Ok(pairs) })
        }

        fn scan_limit_with_options(
            &self,
            _ts: u64,
            range: KeyRange,
            _limit: u32,
            options: &ReadOptions,
        ) -> KvPairsFuture<'_> {
            self.recorded
                .lock()
                .push(("limit".to_owned(), options.clone()));
            let mut matched = Vec::new();
            for (tid, rows) in self.record_pairs.lock().iter() {
                if tc::gen_table_record_prefix(*tid).0 == range.start {
                    if let Some(first) = rows.first() {
                        matched.push(first.clone());
                    }
                    break;
                }
            }
            Box::pin(async move { Ok(matched) })
        }
    }

    #[test]
    fn privilege_loads_apply_priority_internal_source_tiered_timeouts_and_retry() {
        use tidb_parser::model::CIStr;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let make_pair = |id: i64, json: String| {
            let key = meta_keys::hash_data_key(
                &meta_keys::db_key(MYSQL_DB_ID),
                &meta_keys::table_key(id),
            );
            (key, json.into_bytes())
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
        let user_rows = vec![encode_v2_record(
            3,
            1,
            &[1, 2, 3],
            &[
                new_string_datum("%".to_owned()),
                new_string_datum("root".to_owned()),
                new_string_datum(String::new()),
            ],
        )];
        let gv_rows = vec![encode_v2_record(
            4,
            1,
            &[1, 2],
            &[
                new_string_datum("default_password_lifetime".to_owned()),
                new_string_datum("90".to_owned()),
            ],
        )];
        let backend = RecordingPrivilegeBackend::new(
            vec![
                make_pair(3, user_tbl.marshal_json().unwrap()),
                make_pair(4, gv_tbl.marshal_json().unwrap()),
            ],
            HashMap::from([(3, user_rows), (4, gv_rows)]),
        );
        backend
            .transient_failures_left
            .store(2, std::sync::atomic::Ordering::SeqCst);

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

        rt.block_on(async {
            let mp =
                load_privileges_from_backend(&backend, &fast_policy, Duration::from_secs(15), None)
                    .await
                    .unwrap();
            assert!(mp.match_user("root", "127.0.0.1").is_some());
            assert_eq!(mp.default_password_lifetime(), Some(90));
            assert_eq!(
                backend.ts_calls.load(std::sync::atomic::Ordering::SeqCst),
                3
            );

            let recorded = std::mem::take(&mut *backend.recorded.lock());
            let meta_opts: Vec<_> = recorded
                .iter()
                .filter(|(k, _)| k == "meta")
                .map(|(_, o)| o)
                .collect();
            let rec_opts: Vec<_> = recorded
                .iter()
                .filter(|(k, _)| k == "records")
                .map(|(_, o)| o)
                .collect();
            assert!(!meta_opts.is_empty());
            assert!(!rec_opts.is_empty());
            for o in meta_opts {
                assert_eq!(o.priority, tidb_kv::kv::PriorityHigh);
                assert!(o.request_source.request_source_internal);
                assert_eq!(
                    o.request_source.request_source_type,
                    tidb_kv::option::InternalTxnPrivilege
                );
                assert_eq!(o.timeout, Some(Duration::from_secs(1)));
            }
            for o in rec_opts {
                assert_eq!(o.priority, tidb_kv::kv::PriorityHigh);
                assert!(o.request_source.request_source_internal);
                assert_eq!(
                    o.request_source.request_source_type,
                    tidb_kv::option::InternalTxnPrivilege
                );
                assert_eq!(o.timeout, Some(Duration::from_secs(5)));
            }

            // Lightweight default_password_lifetime probe also applies tiered options and retries.
            backend
                .ts_calls
                .store(0, std::sync::atomic::Ordering::SeqCst);
            backend
                .transient_failures_left
                .store(1, std::sync::atomic::Ordering::SeqCst);
            let pwd = load_default_password_lifetime_from_backend(
                &backend,
                &fast_policy,
                Duration::from_secs(15),
                None,
            )
            .await
            .unwrap();
            assert_eq!(pwd, Some(90));
            assert_eq!(
                backend.ts_calls.load(std::sync::atomic::Ordering::SeqCst),
                2
            );

            // L4 incompatible systable fails in 1 attempt without retrying.
            let mut bad_user = user_tbl;
            bad_user.version = 6;
            *backend.meta_pairs.lock() = vec![make_pair(3, bad_user.marshal_json().unwrap())];
            backend
                .ts_calls
                .store(0, std::sync::atomic::Ordering::SeqCst);
            let err =
                load_privileges_from_backend(&backend, &fast_policy, Duration::from_secs(15), None)
                    .await
                    .unwrap_err();
            assert!(
                err.as_base_error()
                    .is_some_and(tidb_base::incompatible_metadata::is_incompatible_metadata),
                "expected L4 error, got {err}"
            );
            assert_eq!(
                backend.ts_calls.load(std::sync::atomic::Ordering::SeqCst),
                1
            );
        });
    }
}
