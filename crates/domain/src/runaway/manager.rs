//! go-file: pkg/resourcegroup/runaway/manager.go
//!
//! Runaway query manager maintaining the bounded in-memory TTL watch list, per-group lock-free
//! `activeGroup` counters, and 1s read-only incremental watch sync loop.
//!
//! Under owner decision D1-A, `tidb-rs` never writes to `mysql.tidb_runaway_*` system tables;
//! `RunawayRecordFlushLoop`, `runawayRecordChan`, `quarantineRecordChan`,
//! `staleQuarantineRecordChan`, and `flushThreshold` are `X`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, utc};
use tidb_infoschema::InfoCache;
use tidb_kv::copr::RunawayAction;
use tidb_kv::kv::Storage;
use tikv_client::ResourceGroupController;
use tikv_client::proto::resource_manager;
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

use super::checker::Checker;
use super::record::{
    MANUAL_SOURCE, QuarantineRecord, Record, is_zero_time, time_unix_milli, watch_key,
};
use super::syncer::{Syncer, WATCH_SYNC_INTERVAL, WATCH_SYNC_OVERLAP, new_syncer};
use crate::meta_policy::MetaReadPolicy;

/// Max duration to wait for acquiring token buckets (Go `runaway.MaxWaitDuration`).
pub const MAX_WAIT_DURATION: Duration = Duration::from_secs(30);

/// Maximum entries kept in the in-memory watch list (Go `maxWatchListCap`).
pub const MAX_WATCH_LIST_CAP: usize = 10_000;

/// Starting ID for node-local auto-watches allocated under D1-A Option 1B (`10^15`).
///
/// Chosen well above realistic MySQL `AUTO_INCREMENT` IDs while fitting signed `i64` and SQL
/// `QUERY WATCH REMOVE <id>` unsigned `NUM` literals. Local watches are visible in
/// `INFORMATION_SCHEMA.RUNAWAY_WATCHES` on this node and removable via `QUERY WATCH REMOVE <id>`
/// without writing `mysql.tidb_runaway_watch`.
pub const LOCAL_WATCH_ID_BASE: i64 = 1_000_000_000_000_000;

/// Returns whether `id` identifies a node-local auto-watch rather than a cluster watch row.
// glue: D15.2 Option 1B local watch ID range predicate
pub fn is_local_watch_id(id: i64) -> bool {
    id == 0 || id >= LOCAL_WATCH_ID_BASE
}

/// Rate-limit window for `Manager::mark_runaway` WARN logs (matches Go 1/min `sampleLogger`).
const MARK_RUNAWAY_LOG_WINDOW: Duration = Duration::from_secs(60);

/// Cap on distinct keys tracked by the `mark_runaway` WARN rate limiter.
const MARK_RUNAWAY_LOG_CAP: usize = 1024;

type WarnLogKey = (String, String, String, String);

/// Per-key rate-limit state for `Manager::mark_runaway` WARN logs.
struct WarnLogState {
    last_logged: Instant,
    suppressed: u64,
}

/// One entry in the in-memory TTL watch list.
#[derive(Clone, Debug)]
struct WatchEntry {
    record: QuarantineRecord,
    /// `None` means no expiry (`end_time == NullTime` / `UNLIMITED`).
    expires_at: Option<Instant>,
    inserted_seq: u64,
}

impl WatchEntry {
    // glue: check whether TTL entry has expired
    fn is_expired(&self, now: Instant) -> bool {
        self.expires_at.is_some_and(|exp| now >= exp)
    }
}

/// Bounded in-memory TTL cache keyed by `(resource_group_name, watch_text)` (R97).
#[derive(Default)]
struct WatchListState {
    entries: HashMap<(String, String), WatchEntry>,
    next_seq: u64,
}

/// Manages runaway watch list state, per-resource-group active watch counters, and read-only
/// sync from `mysql.tidb_runaway_watch` / `mysql.tidb_runaway_watch_done`.
pub struct Manager {
    /// Optional PD-backed resource group controller (used for `RunawaySettings` lookup).
    pub(crate) resource_group_ctl: Option<Arc<ResourceGroupController>>,
    server_id: String,
    /// Serializes watch-list mutations (`addWatchList` / `removeWatch`) matching Go `queryLock`.
    query_lock: Mutex<()>,
    watch_list: RwLock<WatchListState>,
    /// Per-resource-group active watch counts for lock-free hot-path reads in `DeriveChecker`.
    active_group: RwLock<HashMap<String, Arc<AtomicI64>>>,
    /// Per-resource-group cached `tidb_server_query_runaway_check{..., type="hit", action=""}`
    /// counters (Go `Manager.MetricsMap`).
    metrics_map: RwLock<HashMap<String, tidb_metrics::RunawayCheckerCounter>>,
    /// Monotonic node-local ID generator for D1-A Option 1B auto-watches (`>= LOCAL_WATCH_ID_BASE`).
    next_local_watch_id: AtomicI64,
    /// Bounded 1-per-minute WARN log rate limiter for `mark_runaway` (matching Go `sampleLogger`).
    warn_log_limiter: Mutex<HashMap<WarnLogKey, WarnLogState>>,
    /// Syncer guarded by an async mutex (Go `syncer.mu`).
    runaway_syncer: AsyncMutex<Syncer>,
    stopped: AtomicBool,
    cancel: CancellationToken,
    info_cache: Arc<InfoCache>,
}

impl std::fmt::Debug for Manager {
    // glue: concise Debug impl for Manager
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("runaway::Manager")
            .field("server_id", &self.server_id)
            .field("has_controller", &self.resource_group_ctl.is_some())
            .finish()
    }
}

/// Creates a new runaway [`Manager`].
// go: NewRunawayManager L2 (omits D1-A write/GC flusher channels and DDL owner)
pub fn new_runaway_manager(
    resource_group_ctl: Option<Arc<ResourceGroupController>>,
    server_addr: String,
    store: Arc<dyn Storage>,
    info_cache: Arc<InfoCache>,
    meta_read_policy: MetaReadPolicy,
    cancel: CancellationToken,
) -> Arc<Manager> {
    let syncer = new_syncer(
        store,
        Arc::clone(&info_cache),
        meta_read_policy,
        cancel.clone(),
    );
    Arc::new(Manager {
        resource_group_ctl,
        server_id: server_addr,
        query_lock: Mutex::new(()),
        watch_list: RwLock::new(WatchListState::default()),
        active_group: RwLock::new(HashMap::new()),
        metrics_map: RwLock::new(HashMap::new()),
        next_local_watch_id: AtomicI64::new(LOCAL_WATCH_ID_BASE),
        warn_log_limiter: Mutex::new(HashMap::new()),
        runaway_syncer: AsyncMutex::new(syncer),
        stopped: AtomicBool::new(false),
        cancel,
        info_cache,
    })
}

/// Reports a syncer `CheckPoint` in Unix milliseconds, mapping zero `time.Time` to `0.0`
/// (Go `manager.go:439-444`).
// go: checkpointGaugeValue L1
pub(crate) fn checkpoint_gauge_value(checkpoint: &gotime::Time) -> f64 {
    if is_zero_time(checkpoint) {
        return 0.0;
    }
    time_unix_milli(checkpoint) as f64
}

impl Manager {
    // glue: returns the attached PD ResourceGroupController, if any
    pub fn resource_group_controller(&self) -> Option<&Arc<ResourceGroupController>> {
        self.resource_group_ctl.as_ref()
    }

    // glue: cached RunawayCheckerCounter{resource_group, type="hit", action=""} (Go Manager.MetricsMap)
    pub(crate) fn checker_hit_counter(&self, name: &str) -> tidb_metrics::RunawayCheckerCounter {
        if let Some(c) = self.metrics_map.read().get(name) {
            return c.clone();
        }
        let mut guard = self.metrics_map.write();
        guard
            .entry(name.to_owned())
            .or_insert_with(|| tidb_metrics::runaway_checker_counter(name, "hit", ""))
            .clone()
    }

    // glue: resolves a resource group from the PD controller cache, falling back to InfoSchema
    pub(crate) fn lookup_resource_group_sync(
        &self,
        name: &str,
    ) -> Option<resource_manager::ResourceGroup> {
        if let Some(ctl) = &self.resource_group_ctl {
            if let Some(g) = ctl.get_resource_group_cached(name) {
                return Some(g);
            }
            return None;
        }
        // Fallback when running unit tests without a live PD controller: derive minimal
        // ResourceGroup + RunawaySettings from InfoSchema if present.
        let is = self.info_cache.get_latest()?;
        let info = is
            .base()
            .resource_group_by_name(&tidb_parser::model::CIStr::new(name))?;
        let settings = info.resource_group_settings.as_ref()?;
        let runaway_settings = settings.runaway.as_ref().map(|r| {
            let has_rule =
                r.exec_elapsed_time_ms != 0 || r.processed_keys != 0 || r.request_unit != 0;
            let rule = has_rule.then_some(resource_manager::RunawayRule {
                exec_elapsed_time_ms: r.exec_elapsed_time_ms,
                processed_keys: r.processed_keys,
                request_unit: r.request_unit,
            });
            let watch = (r.watch_type.0 != 0).then_some(resource_manager::RunawayWatch {
                r#type: r.watch_type.0,
                lasting_duration_ms: r.watch_duration_ms,
            });
            resource_manager::RunawaySettings {
                rule,
                action: r.action.0,
                watch,
                switch_group_name: r.switch_group_name.clone(),
            }
        });
        Some(resource_manager::ResourceGroup {
            name: info.name.o.clone(),
            priority: settings.priority as u32,
            runaway_settings,
            ..Default::default()
        })
    }

    // glue: async lookup used by DeriveChecker on cache miss
    pub(crate) async fn lookup_resource_group_async(
        &self,
        name: &str,
    ) -> Option<resource_manager::ResourceGroup> {
        if let Some(g) = self.lookup_resource_group_sync(name) {
            return Some(g);
        }
        if let Some(ctl) = &self.resource_group_ctl {
            return ctl.get_resource_group(name).await.ok();
        }
        None
    }

    // glue: update MetaReadPolicy on underlying syncer
    pub async fn set_meta_read_policy(&self, policy: MetaReadPolicy) {
        self.runaway_syncer
            .lock()
            .await
            .set_meta_read_policy(policy);
    }

    #[cfg(test)]
    pub(crate) async fn set_test_sync_hooks(
        &self,
        now_fn: Option<super::syncer::NowFn>,
        scan_hook: Option<super::syncer::TestScanHook>,
    ) {
        self.runaway_syncer
            .lock()
            .await
            .set_test_hooks(now_fn, scan_hook);
    }

    #[cfg(test)]
    pub(crate) async fn syncer_checkpoints(&self) -> (gotime::Time, gotime::Time) {
        let s = self.runaway_syncer.lock().await;
        (
            s.new_watch_reader.check_point.clone(),
            s.deletion_watch_reader.check_point.clone(),
        )
    }

    /// Background 1-second sync loop (`pkg/resourcegroup/runaway/manager.go:235-250`).
    // go: Manager.RunawayWatchSyncLoop L1
    pub async fn runaway_watch_sync_loop(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(WATCH_SYNC_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Consume the immediate first tick so initial startup matches Go's `time.NewTicker`.
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    tidb_base::log_info!("runaway watch sync loop exit");
                    return;
                }
                _ = ticker.tick() => {
                    if self.stopped.load(Ordering::Acquire) {
                        return;
                    }
                    tokio::select! {
                        _ = self.cancel.cancelled() => {
                            tidb_base::log_info!("runaway watch sync loop exit");
                            return;
                        }
                        res = self.update_new_and_done_watch() => {
                            if let Err(err) = res {
                                tidb_base::log_warn!(
                                    "get runaway watch record failed",
                                    "error" => &err,
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /// Stops the watch list and background sync loop.
    // go: Manager.Stop L1
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.cancel.cancel();
    }

    /// Adds a local quarantine watch with a unique node-local ID (`>= LOCAL_WATCH_ID_BASE`)
    /// immediately to this node's in-memory watch list. Under D1-A Option 1B, does NOT write to
    /// `mysql.tidb_runaway_watch`, and can be removed on this node via `QUERY WATCH REMOVE <id>`.
    // go: Manager.markQuarantine L2 (adds node-local watch with unique local ID without writing mysql.tidb_runaway_watch under D1-A Option 1B)
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn mark_quarantine(
        &self,
        resource_group_name: &str,
        convict: &str,
        watch_type: i32,
        action: RunawayAction,
        switch_group_name: &str,
        ttl: Duration,
        now: &gotime::Time,
        exceed_cause: &str,
    ) {
        let now_utc = now.in_loc(&utc());
        let end_time = if !ttl.is_zero() {
            now_utc.add(ttl.as_nanos() as i64)
        } else {
            super::record::null_time()
        };
        let local_id = self.next_local_watch_id.fetch_add(1, Ordering::Relaxed);
        let record = QuarantineRecord {
            id: local_id,
            resource_group_name: resource_group_name.to_owned(),
            start_time: now_utc,
            end_time,
            watch: watch_type,
            watch_text: convict.to_owned(),
            source: self.server_id.clone(),
            action,
            switch_group_name: switch_group_name.to_owned(),
            exceed_cause: exceed_cause.to_owned(),
        };
        self.add_watch_list(record, ttl, false);
    }

    /// Removes a node-local auto-watch entry by its local ID (`QUERY WATCH REMOVE <id>`, D1-A
    /// Option 1B). Never writes `mysql.tidb_runaway_watch`; non-local cluster IDs return an error
    /// instructing operators to run `QUERY WATCH REMOVE` on a Go TiDB node.
    // glue: D15.2 Option 1B node-local QUERY WATCH REMOVE <id>
    pub fn remove_local_watch(&self, id: i64) -> Result<(), Error> {
        if !is_local_watch_id(id) {
            return Err(
                tidb_base::dbterror::plannererrors::ErrNotSupportedYet.fast_gen_by_args(
                    tidb_base::go_args![
                        "QUERY WATCH REMOVE for cluster watch IDs on read-only node (run on a Go TiDB node)"
                    ],
                ),
            );
        }
        let _guard = self.query_lock.lock();
        let now = Instant::now();
        let target_key = {
            let mut wl = self.watch_list.write();
            self.evict_expired_locked(&mut wl, now);
            wl.entries
                .iter()
                .find(|(_, e)| e.record.id == id)
                .map(|(k, _)| k.clone())
        };
        match target_key {
            Some(key) => {
                self.delete_watch_entry_locked(&key);
                Ok(())
            }
            None => Err(tidb_base::errors::new(
                "no runaway watch with the specific ID",
            )),
        }
    }

    /// Inserts or updates a watch entry in the bounded in-memory TTL cache while maintaining
    /// per-group `activeGroup` atomic counters (`pkg/resourcegroup/runaway/manager.go:281-316`).
    // go: Manager.addWatchList L2 (omits staleQuarantineRecord write channel under D1-A)
    pub(crate) fn add_watch_list(&self, record: QuarantineRecord, ttl: Duration, force: bool) {
        let key = record.get_record_key();
        let item = self.get_watch_from_watch_list(&key);
        if force {
            let _guard = self.query_lock.lock();
            if let Some(existing) = &item {
                if existing.id == record.id {
                    return;
                }
                self.delete_watch_entry_locked(&key);
            }
            self.set_watch_entry_locked(key, record, ttl);
        } else if item.is_none() {
            let _guard = self.query_lock.lock();
            if self.get_watch_from_watch_list(&key).is_none() {
                self.set_watch_entry_locked(key, record, ttl);
            }
        } else if let Some(existing) = item
            && is_local_watch_id(existing.id)
            && !is_local_watch_id(record.id)
        {
            // Synced cluster record replaces node-local auto-watch record.
            let _guard = self.query_lock.lock();
            self.set_watch_entry_locked(key, record, ttl);
        }
    }

    // glue: insert into watch_list with capacity cap and update activeGroup counter
    fn set_watch_entry_locked(
        &self,
        key: (String, String),
        record: QuarantineRecord,
        ttl: Duration,
    ) {
        let now = Instant::now();
        let expires_at = if ttl.is_zero() { None } else { Some(now + ttl) };
        let rg = record.resource_group_name.clone();
        let mut wl = self.watch_list.write();
        // Evict any expired entries if at capacity before checking cap.
        if wl.entries.len() >= MAX_WATCH_LIST_CAP && !wl.entries.contains_key(&key) {
            self.evict_expired_locked(&mut wl, now);
            if wl.entries.len() >= MAX_WATCH_LIST_CAP {
                // Evict oldest inserted entry to enforce maxWatchListCap = 10_000.
                if let Some((oldest_key, _)) = wl
                    .entries
                    .iter()
                    .min_by_key(|(_, e)| e.inserted_seq)
                    .map(|(k, e)| (k.clone(), e.inserted_seq))
                    && let Some(removed) = wl.entries.remove(&oldest_key)
                {
                    let (counter, _) =
                        self.load_or_store_active_counter(&removed.record.resource_group_name);
                    counter.fetch_sub(1, Ordering::Relaxed);
                }
            }
        }
        wl.next_seq = wl.next_seq.wrapping_add(1);
        let seq = wl.next_seq;
        let prev = wl.entries.insert(
            key,
            WatchEntry {
                record,
                expires_at,
                inserted_seq: seq,
            },
        );
        if let Some(old) = prev {
            if old.record.resource_group_name != rg {
                let (old_c, _) = self.load_or_store_active_counter(&old.record.resource_group_name);
                old_c.fetch_sub(1, Ordering::Relaxed);
                let (new_c, _) = self.load_or_store_active_counter(&rg);
                new_c.fetch_add(1, Ordering::Relaxed);
            }
        } else {
            let (counter, _) = self.load_or_store_active_counter(&rg);
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    // glue: remove from watch_list and decrement activeGroup counter
    fn delete_watch_entry_locked(&self, key: &(String, String)) {
        let mut wl = self.watch_list.write();
        if let Some(removed) = wl.entries.remove(key) {
            let (counter, _) =
                self.load_or_store_active_counter(&removed.record.resource_group_name);
            counter.fetch_sub(1, Ordering::Relaxed);
        }
    }

    // glue: prune expired watch entries while keeping activeGroup counters in sync
    fn evict_expired_locked(&self, wl: &mut WatchListState, now: Instant) {
        let expired_keys: Vec<(String, String)> = wl
            .entries
            .iter()
            .filter(|(_, e)| e.is_expired(now))
            .map(|(k, _)| k.clone())
            .collect();
        for k in expired_keys {
            if let Some(removed) = wl.entries.remove(&k) {
                let (counter, _) =
                    self.load_or_store_active_counter(&removed.record.resource_group_name);
                counter.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    /// Returns all currently active (non-expired) watch items.
    // go: Manager.GetWatchList L1
    pub fn get_watch_list(&self) -> Vec<QuarantineRecord> {
        let now = Instant::now();
        {
            let mut wl = self.watch_list.write();
            self.evict_expired_locked(&mut wl, now);
            wl.entries.values().map(|e| e.record.clone()).collect()
        }
    }

    /// Looks up one non-expired watch entry by key, evicting lazily if expired.
    // go: Manager.getWatchFromWatchList L1
    pub(crate) fn get_watch_from_watch_list(
        &self,
        key: &(String, String),
    ) -> Option<QuarantineRecord> {
        let now = Instant::now();
        {
            let wl = self.watch_list.read();
            match wl.entries.get(key) {
                None => return None,
                Some(entry) if !entry.is_expired(now) => return Some(entry.record.clone()),
                Some(_) => {}
            }
        }
        // Expired: take write lock to evict and decrement activeGroup counter.
        let mut wl = self.watch_list.write();
        if let Some(entry) = wl.entries.get(key)
            && entry.is_expired(now)
            && let Some(removed) = wl.entries.remove(key)
        {
            let (counter, _) =
                self.load_or_store_active_counter(&removed.record.resource_group_name);
            counter.fetch_sub(1, Ordering::Relaxed);
        }
        None
    }

    /// Records a runaway query match (rate-limited structured log under D1-A; never writes
    /// `mysql.tidb_runaway_queries`). Emits at most one WARN per 60s per
    /// `(resource_group, sql_digest, plan_digest, match_type)` with aggregated `repeats`.
    // go: Manager.markRunaway L2 (rate-limited WARN log without writing mysql.tidb_runaway_queries under D1-A)
    pub(crate) fn mark_runaway(
        &self,
        checker: &Checker,
        action: &str,
        match_type: &str,
        now: &gotime::Time,
        exceed_cause: &str,
    ) {
        let Some(repeats) = self.should_log_runaway_match(
            checker.resource_group_name(),
            checker.sql_digest(),
            checker.plan_digest(),
            match_type,
            Instant::now(),
        ) else {
            return;
        };
        let record = Record {
            resource_group_name: checker.resource_group_name().to_owned(),
            start_time: now.clone(),
            match_type: match_type.to_owned(),
            action: action.to_owned(),
            sample_text: checker.original_sql().to_owned(),
            sql_digest: checker.sql_digest().to_owned(),
            plan_digest: checker.plan_digest().to_owned(),
            source: self.server_id.clone(),
            exceed_cause: exceed_cause.to_owned(),
            repeats: repeats as usize,
        };
        tidb_base::log_warn!(
            "identified runaway query",
            "resource_group" => &record.resource_group_name,
            "match_type" => &record.match_type,
            "action" => &record.action,
            "sql_digest" => &record.sql_digest,
            "plan_digest" => &record.plan_digest,
            "rule" => &record.exceed_cause,
            "source" => &record.source,
            "repeats" => record.repeats,
        );
    }

    // glue: 1-per-minute bounded WARN log sampler keyed by (rg, sql_digest, plan_digest, match_type)
    pub(crate) fn should_log_runaway_match(
        &self,
        resource_group_name: &str,
        sql_digest: &str,
        plan_digest: &str,
        match_type: &str,
        now: Instant,
    ) -> Option<u64> {
        let key: WarnLogKey = (
            resource_group_name.to_owned(),
            sql_digest.to_owned(),
            plan_digest.to_owned(),
            match_type.to_owned(),
        );
        let mut map = self.warn_log_limiter.lock();
        if let Some(state) = map.get_mut(&key) {
            if now.duration_since(state.last_logged) < MARK_RUNAWAY_LOG_WINDOW {
                state.suppressed = state.suppressed.saturating_add(1);
                return None;
            }
            let repeats = state.suppressed.saturating_add(1);
            state.last_logged = now;
            state.suppressed = 0;
            return Some(repeats);
        }
        if map.len() >= MARK_RUNAWAY_LOG_CAP {
            map.retain(|_, s| now.duration_since(s.last_logged) < MARK_RUNAWAY_LOG_WINDOW);
            if map.len() >= MARK_RUNAWAY_LOG_CAP {
                map.clear();
            }
        }
        map.insert(
            key,
            WarnLogState {
                last_logged: now,
                suppressed: 0,
            },
        );
        Some(1)
    }

    /// Checks whether `(resource_group_name, convict)` matches an active watch entry.
    // go: Manager.examineWatchList L2 (uses structured tuple key per R97)
    pub(crate) fn examine_watch_list(
        &self,
        resource_group_name: &str,
        convict: &str,
    ) -> (bool, RunawayAction, String, String) {
        let key = watch_key(resource_group_name, convict);
        let Some(item) = self.get_watch_from_watch_list(&key) else {
            return (
                false,
                RunawayAction::NoneAction,
                String::new(),
                String::new(),
            );
        };
        (
            true,
            item.action,
            item.get_switch_group_name().to_owned(),
            item.get_exceed_cause().to_owned(),
        )
    }

    /// Returns the atomic active-watch counter for `name`, creating one if absent.
    // go: Manager.loadOrStoreActiveCounter L1
    pub(crate) fn load_or_store_active_counter(&self, name: &str) -> (Arc<AtomicI64>, bool) {
        if let Some(c) = self.active_group.read().get(name) {
            return (Arc::clone(c), true);
        }
        let mut guard = self.active_group.write();
        if let Some(c) = guard.get(name) {
            return (Arc::clone(c), true);
        }
        let c = Arc::new(AtomicI64::new(0));
        guard.insert(name.to_owned(), Arc::clone(&c));
        (c, false)
    }

    /// Returns the active watch count for `name` (read-lock fast path).
    // go: Manager.getActiveWatchCount L1
    pub(crate) fn get_active_watch_count(&self, name: &str) -> i64 {
        let guard = self.active_group.read();
        guard
            .get(name)
            .map_or(0, |c| c.load(Ordering::Relaxed).max(0))
    }

    /// Forces one incremental watch + watch_done sync (`pkg/resourcegroup/runaway/manager.go:411-433`).
    // go: Manager.UpdateNewAndDoneWatch L1
    pub async fn update_new_and_done_watch(&self) -> Result<(), Error> {
        let mut syncer = self.runaway_syncer.lock().await;
        let now = Instant::now();
        if let Some(prev) = syncer.last_sync_time {
            tidb_metrics::observe_runaway_syncer_interval(
                now.saturating_duration_since(prev).as_secs_f64(),
            );
        }
        syncer.last_sync_time = Some(now);
        let res = self.do_sync(&mut syncer).await;
        tidb_metrics::observe_runaway_syncer_duration(now.elapsed().as_secs_f64());
        if res.is_ok() {
            tidb_metrics::set_runaway_syncer_checkpoint_watch(checkpoint_gauge_value(
                &syncer.new_watch_reader.check_point,
            ));
            tidb_metrics::set_runaway_syncer_checkpoint_watch_done(checkpoint_gauge_value(
                &syncer.deletion_watch_reader.check_point,
            ));
        }
        if res.is_ok() {
            tidb_metrics::inc_runaway_syncer_ok();
        } else {
            tidb_metrics::inc_runaway_syncer_error();
        }
        res
    }

    /// Executes one sync cycle over `tidb_runaway_watch` and `tidb_runaway_watch_done`, skipping
    /// historical `watch_done` rows on the first sync (`pkg/resourcegroup/runaway/manager.go:447-480`).
    // go: Manager.doSync L2 (async KV scan; skips historical watch_done on first sync)
    pub(crate) async fn do_sync(&self, syncer: &mut Syncer) -> Result<(), Error> {
        // Evict any expired local/synced entries first so activeGroup stays clean.
        {
            let mut wl = self.watch_list.write();
            self.evict_expired_locked(&mut wl, Instant::now());
        }
        if !syncer.check_watch_table_exist().await {
            return Ok(());
        }
        let records = syncer.get_new_watch_records().await?;
        for r in records {
            self.add_watch(r);
        }
        if is_zero_time(&syncer.deletion_watch_reader.check_point) {
            let overlap_ns = WATCH_SYNC_OVERLAP.as_nanos() as i64;
            syncer.deletion_watch_reader.check_point =
                syncer.new_watch_reader.upper_bound.add(-overlap_ns);
        }
        if !syncer.check_watch_done_table_exist().await {
            return Ok(());
        }
        let done_records = syncer.get_new_watch_done_records().await?;
        for r in done_records {
            self.remove_watch(&r);
        }
        Ok(())
    }

    /// Adds a synced watch record to the watch list (`pkg/resourcegroup/runaway/manager.go:483-496`).
    /// Expired records (`end_time <= now`) are dropped (under D1-A, never written to `watch_done`).
    // go: Manager.AddWatch L2 (drops expired rows without writing watch_done under D1-A)
    pub fn add_watch(&self, record: QuarantineRecord) {
        self.add_watch_at(record, &gotime::now().in_loc(&utc()));
    }

    // glue: deterministic clock helper for AddWatch (also used by unit tests)
    pub(crate) fn add_watch_at(&self, record: QuarantineRecord, now_utc: &gotime::Time) {
        let ttl = if is_zero_time(&record.end_time) {
            Duration::ZERO
        } else {
            let diff_ns = record.end_time.sub(now_utc);
            if diff_ns <= 0 {
                return;
            }
            Duration::from_nanos(diff_ns as u64)
        };
        let force = record.source == MANUAL_SOURCE;
        self.add_watch_list(record, ttl, force);
    }

    /// Removes a watch entry only if its cached `ID` matches `record.id`
    /// (`pkg/resourcegroup/runaway/manager.go:499-510`).
    // go: Manager.removeWatch L1
    pub(crate) fn remove_watch(&self, record: &QuarantineRecord) {
        let _guard = self.query_lock.lock();
        let key = record.get_record_key();
        let Some(item) = self.get_watch_from_watch_list(&key) else {
            return;
        };
        if item.id == record.id {
            self.delete_watch_entry_locked(&key);
        }
    }
}
