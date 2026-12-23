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
    let syncer = new_syncer(store, Arc::clone(&info_cache), meta_read_policy);
    Arc::new(Manager {
        resource_group_ctl,
        server_id: server_addr,
        query_lock: Mutex::new(()),
        watch_list: RwLock::new(WatchListState::default()),
        active_group: RwLock::new(HashMap::new()),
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
                    if let Err(err) = self.update_new_and_done_watch().await {
                        tidb_base::log_warn!(
                            "get runaway watch record failed",
                            "error" => &err,
                        );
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

    /// Adds a local quarantine watch (`ID == 0`) immediately to this node's in-memory watch list.
    /// Under D1-A, does NOT write to `mysql.tidb_runaway_watch`.
    // go: Manager.markQuarantine L2 (adds local ID=0 watch without writing mysql.tidb_runaway_watch under D1-A)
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
        let record = QuarantineRecord {
            id: 0,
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
            && existing.id == 0
        {
            // Cluster record replaces local ID == 0 record.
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

    /// Records a runaway query match (structured log under D1-A; never writes
    /// `mysql.tidb_runaway_queries`).
    // go: Manager.markRunaway L2 (logs runaway match without writing mysql.tidb_runaway_queries under D1-A)
    pub(crate) fn mark_runaway(
        &self,
        checker: &Checker,
        action: &str,
        match_type: &str,
        now: &gotime::Time,
        exceed_cause: &str,
    ) {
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
            repeats: 1,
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
        );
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
        syncer.last_sync_time = Some(now);
        let res = self.do_sync(&mut syncer).await;
        let _watch_cp = checkpoint_gauge_value(&syncer.new_watch_reader.check_point);
        let _done_cp = checkpoint_gauge_value(&syncer.deletion_watch_reader.check_point);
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
