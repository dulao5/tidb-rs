//! go-file: pkg/infoschema/cache.go
//!
//! `InfoCache`: the domain's recent InfoSchema versions (D06.3 part 2, T8).
//!
//! Mapping:
//! - Go's `InfoSchema` interface values are `Arc<InfoSchemaV2>` (only v2 exists, spec §1.2;
//!   N13: every version is an immutable snapshot, the versions share one [`Data`]). A version
//!   leaves the cache by being dropped from the slice; it is freed when the last statement
//!   holding it ends.
//! - `cap(h.cache)` is the field `capacity` (Go's slice capacity is the cache size).
//! - `IsV2` is always true, so `Upsert` (the v1 / v2 switch) is never called by the domain
//!   (spec §5.4); it is ported for completeness. Its "destroy the old objects" closure has
//!   nothing to do in Rust: the old versions are dropped with the slice.
//! - `gcOldVersion` queries `meta.GetOldestSchemaVersion` through `Storage::mvcc_storage()`
//!   (`N0` dependency inversion for `store/helper`). `Insert` invokes an optional injected
//!   [`GcOldVersionTrigger`] after releasing `mu` so `Domain` can drive `gc_old_version`
//!   asynchronously on `ControlRuntime` without `tidb-infoschema` calling `Handle::current()`.
//! - metrics (`infoschema_metrics.*Counter`) are not ported (spec §4 item 3).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use parking_lot::RwLock;

use crate::autoid::Requirement;
use crate::infoschema_v2::{Data, InfoSchemaV2, new_data};

/// In-memory resolution of an [`InfoSchemaV2`] for an externally supplied pinned read timestamp
/// (`0 < ts < i64::MAX as u64`), performing zero TiKV metadata reads.
#[derive(Clone)]
pub enum ExternalTsSchema {
    /// No schema version has been inserted into the cache yet.
    Empty,
    /// Steady hot path: the latest synced schema has `schema_ts == 0 || ts >= schema_ts`
    /// (no newer DDL has been synced onto this node after `ts`).
    Latest(Arc<InfoSchemaV2>),
    /// Concurrent DDL drift detected (`ts < latest.timestamp`), and an exact historical
    /// [`InfoSchemaV2`] covering `ts` was found in memory (`used_cached_snapshot_schema = true`).
    CachedSnapshot(Arc<InfoSchemaV2>),
    /// Concurrent DDL drift detected (`ts < latest.timestamp`), and the historical schema for
    /// `ts` is no longer resident (evicted or version gap) -> classify as `skipped_schema_drift`.
    Drifted {
        latest_schema_ts: u64,
        latest_version: i64,
    },
}

/// One cached version and the commit ts of the schema diff that created it.
#[derive(Clone)]
struct SchemaAndTimestamp {
    infoschema: Arc<InfoSchemaV2>,
    timestamp: i64,
}

/// The fields Go guards with `mu`.
struct Inner {
    /// cache is sorted by both SchemaVersion and timestamp in descending order, assume they
    /// have same order
    cache: Vec<SchemaAndTimestamp>,
    /// `cap(cache)`.
    capacity: usize,
    /// emptySchemaVersions stores schema version which has no schema_diff.
    empty_schema_versions: HashMap<i64, ()>,
    /// first known schema version records the first known schema version, all schemas
    /// between [firstKnownSchemaVersion, latest) are known as long as we keep the DDL
    /// history correctly.
    first_known_schema_version: i64,
    last_check_version: i64,
    last_check_time: Option<Instant>,
}

/// Callback invoked by [`InfoCache::insert`] (after releasing `mu`) when the GC check
/// threshold (`version > last_check_version + 128 && elapsed > 60s`) triggers.
/// `Domain` wires this to spawn [`InfoCache::gc_old_version`] onto `ControlRuntime`.
pub type GcOldVersionTrigger = Arc<dyn Fn(i64) + Send + Sync>;

/// InfoCache handles information schema, including getting and setting.
/// The cache behavior, however, is transparent and under automatic management.
/// It only promised to cache the infoschema, if it is newer than all the cached.
pub struct InfoCache {
    mu: RwLock<Inner>,
    /// Wait-free mirror of `mu.cache.first()`, updated under `mu.write()` on every cache
    /// mutation (`insert`, `upsert`, `reset`, `re_size`) so `get_latest`, `latest_schema_ts`,
    /// and steady-state `resolve_for_external_ts` never contend on `mu` (`rs-native-opt`).
    latest: ArcSwapOption<SchemaAndTimestamp>,
    r: Option<Arc<dyn Requirement>>,
    gc_trigger: RwLock<Option<GcOldVersionTrigger>>,
    /// `Data`: shared by every version the domain builds.
    pub data: Arc<Data>,
}

/// NewCache creates a new InfoCache.
// go: NewCache L1
pub fn new_cache(r: Option<Arc<dyn Requirement>>, capacity: usize) -> InfoCache {
    let info_data = new_data();
    InfoCache {
        mu: RwLock::new(Inner {
            cache: Vec::with_capacity(capacity),
            capacity,
            empty_schema_versions: HashMap::new(),
            first_known_schema_version: 0,
            last_check_version: 0,
            last_check_time: None,
        }),
        latest: ArcSwapOption::empty(),
        r,
        gc_trigger: RwLock::new(None),
        data: info_data,
    }
}

/// `gcCheckInterval`.
const GC_CHECK_INTERVAL: i64 = 128;

/// `sort.Search(len(cache), func(i) bool { return cache[i].SchemaMetaVersion() <= version })`.
// glue: Go sort.Search over the descending cache
fn search_version(cache: &[SchemaAndTimestamp], version: i64) -> usize {
    cache.partition_point(|e| e.infoschema.schema_meta_version() > version)
}

impl InfoCache {
    /// Publishes `h.cache.first()` into the wait-free `latest` slot while holding `mu.write()`.
    // glue: wait-free latest-snapshot mirror sync (rs-native-opt)
    #[inline]
    fn sync_latest_locked(&self, h: &Inner) {
        self.latest
            .store(h.cache.first().map(|e| Arc::new(e.clone())));
    }

    /// GetAndResetRecentInfoSchemaTS provides the min start ts for infosync.InfoSyncer.
    /// Every round of ReportMinStartTS(), the minimal known TS used be InfoSchemaV2 APIs
    /// will be reported.
    // go: InfoCache.GetAndResetRecentInfoSchemaTS L1
    pub fn get_and_reset_recent_info_schema_ts(&self, now: u64) -> u64 {
        let ret = self.data.recent_min_ts.load(Ordering::SeqCst);
        self.data.recent_min_ts.store(now, Ordering::SeqCst);
        ret
    }

    /// ReSize re-size the cache.
    // go: InfoCache.ReSize L1
    pub fn re_size(&self, capacity: usize) {
        let mut h = self.mu.write();
        if h.capacity == capacity {
            return;
        }
        let old_cache = std::mem::take(&mut h.cache);
        h.capacity = capacity;
        h.cache = Vec::with_capacity(capacity);
        h.cache.extend(old_cache.into_iter().take(capacity));
        self.sync_latest_locked(&h);
    }

    /// Size returns the size of the cache, export for test.
    // go: InfoCache.Size L1
    pub fn size(&self) -> usize {
        self.mu.read().cache.len()
    }

    /// Returns the configured maximum number of schema versions retained in the cache.
    // glue: read-only capacity inspection for runtime tidb_schema_version_cache_limit sync
    pub fn capacity(&self) -> usize {
        self.mu.read().capacity
    }

    /// Reset resets the cache.
    // go: InfoCache.Reset L1
    pub fn reset(&self, capacity: usize) {
        let mut h = self.mu.write();
        h.cache = Vec::with_capacity(capacity);
        h.capacity = capacity;
        self.sync_latest_locked(&h);
    }

    /// Upsert is Resert and Insert combined, used during infoschema v1 v2 switch (never in
    /// tidb-rs, see the module doc). Go returns a function that destroys the old versions;
    /// here they are dropped with the old slice, so the returned function does nothing.
    // go: InfoCache.Upsert L2 (the old versions are dropped, not destroyed in place)
    pub fn upsert(&self, is: Arc<InfoSchemaV2>, schema_ts: u64) -> impl FnOnce() {
        let mut h = self.mu.write();
        let version = is.schema_meta_version();
        let capacity = h.capacity;
        let old = std::mem::replace(&mut h.cache, Vec::with_capacity(capacity));
        h.cache.push(SchemaAndTimestamp {
            infoschema: is,
            timestamp: schema_ts as i64,
        });
        h.first_known_schema_version = version;
        self.sync_latest_locked(&h);
        move || {
            drop(old);
            tidb_base::log_info!(
                "reset the old infoschema after v1 v2 switch, using the stale object will panic"
            );
        }
    }

    /// GetLatest gets the newest information schema and increments
    /// `tidb_domain_infocache_counters{type="latest"}` (`get` and `hit`), matching Go
    /// `InfoCache.GetLatest`.
    // go: InfoCache.GetLatest L1
    pub fn get_latest(&self) -> Option<Arc<InfoSchemaV2>> {
        self.count_get_latest();
        self.get_latest_uncounted()
    }

    /// Reads the newest information schema without incrementing `tidb_domain_infocache_counters`.
    ///
    /// Used by `tidb-rs`-only internal plumbing (router admission checks, SIEVE async preloader,
    /// `PlanCtx` pin checks) that has no Go `InfoCache.GetLatest()` counterpart, so
    /// `tidb_domain_infocache_counters{type="latest"}` matches Go v8.5.8 counts per statement.
    // glue: uncounted wait-free latest-schema read for tidb-rs internal plumbing
    #[inline]
    pub fn get_latest_uncounted(&self) -> Option<Arc<InfoSchemaV2>> {
        self.with_latest_uncounted(Arc::clone)
    }

    /// Reads the newest information schema in place, uncounted like [`Self::get_latest_uncounted`].
    /// Every session reads this object, so a caller that only looks at it must not write its
    /// reference count.
    // glue: borrowed latest-schema read for tidb-rs internal plumbing
    #[inline]
    pub fn with_latest_uncounted<R>(&self, f: impl FnOnce(&Arc<InfoSchemaV2>) -> R) -> Option<R> {
        let guard = self.latest.load();
        guard.as_deref().map(|e| f(&e.infoschema))
    }

    /// The counters of [`Self::get_latest`] without taking the schema, for a caller that keeps
    /// reading the one it already holds.
    // glue: the counter half of get_latest, shared with it
    pub fn count_get_latest(&self) {
        let m = crate::metrics_vars::metrics_vars();
        m.get_latest_counter.inc();
        if self.with_latest_uncounted(|_| ()).is_some() {
            m.hit_latest_counter.inc();
        }
    }

    /// Len returns the size of the cache
    // go: InfoCache.Len L1
    pub fn len(&self) -> usize {
        self.mu.read().cache.len()
    }

    /// Whether the cache is empty (clippy's companion of `len`).
    // glue: companion of Len
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// GetEmptySchemaVersions returns emptySchemaVersions, exports for testing.
    // go: InfoCache.GetEmptySchemaVersions L1
    pub fn get_empty_schema_versions(&self) -> HashMap<i64, ()> {
        self.mu.read().empty_schema_versions.clone()
    }

    // go: InfoCache.getSchemaByTimestampNoLock L1
    fn get_schema_by_timestamp_no_lock(h: &Inner, ts: u64) -> Option<Arc<InfoSchemaV2>> {
        tidb_base::log_debug!("SCHEMA CACHE get schema", "timestamp" => ts);
        // search one by one instead of binary search, because the timestamp of a schema could be 0
        // this is ok because the size of h.cache is small (currently set to 16)
        // moreover, the most likely hit element in the array is the first one in steady mode
        // thus it may have better performance than binary search
        for (i, is) in h.cache.iter().enumerate() {
            if is.timestamp == 0 || ts < is.timestamp as u64 {
                // is.timestamp == 0 means the schema ts is unknown, so we can't use it, then just skip it.
                // ts < is.timestamp means the schema is newer than ts, so we can't use it too, just skip it to find the older one.
                continue;
            }
            // ts >= is.timestamp must be true after the above condition.
            if i == 0 {
                // the first element is the latest schema, so we can return it directly.
                return Some(Arc::clone(&is.infoschema));
            }

            if h.cache[i - 1].timestamp as u64 > ts {
                // The first condition is to make sure the cache[i-1].timestamp > ts >= cache[i].timestamp, then the current schema is suitable for ts.
                let last_version = h.cache[i - 1].infoschema.schema_meta_version();
                let current_version = is.infoschema.schema_meta_version();
                if last_version == current_version + 1 {
                    // This condition is to make sure the schema version is continuous. If last(cache[i-1]) schema-version is 10,
                    // but current(cache[i]) schema-version is not 9, then current schema may not suitable for ts.
                    return Some(Arc::clone(&is.infoschema));
                }
                if last_version > current_version {
                    let found = (current_version + 1..last_version)
                        .all(|ver| h.empty_schema_versions.contains_key(&ver));
                    if found {
                        // This condition is to make sure the schema version is continuous. If last(cache[i-1]) schema-version is 10, and
                        // current(cache[i]) schema-version is 8, then there is a gap exist, and if all the gap version can be found in cache.emptySchemaVersions
                        // which means those gap versions don't have schema info, then current schema is also suitable for ts.
                        return Some(Arc::clone(&is.infoschema));
                    }
                }
            }
            // current schema is not suitable for ts, then break the loop to avoid the unnecessary search.
            break;
        }

        tidb_base::log_debug!("SCHEMA CACHE no schema found");
        None
    }

    /// GetByVersion gets the information schema based on schemaVersion. Returns nil if it
    /// is not loaded.
    // go: InfoCache.GetByVersion L1
    pub fn get_by_version(&self, version: i64) -> Option<Arc<InfoSchemaV2>> {
        let m = crate::metrics_vars::metrics_vars();
        m.get_version_counter.inc();
        let h = self.mu.read();
        let res = Self::get_by_version_no_lock(&h, version);
        if res.is_some() {
            m.hit_version_counter.inc();
        }
        res
    }

    // go: InfoCache.getByVersionNoLock L1
    fn get_by_version_no_lock(h: &Inner, version: i64) -> Option<Arc<InfoSchemaV2>> {
        let i = search_version(&h.cache, version);

        // `GetByVersion` is allowed to load the latest schema that is less than argument
        // `version` when the argument `version` <= the latest schema version.
        // if `version` > the latest schema version, always return nil, loadInfoSchema
        // will use this behavior to decide whether to load schema diffs or full reload.
        // Consider cache has values [10, 9, _, _, 6, 5, 4, 3, 2, 1], version 8 and 7 is empty because of the diff is empty.
        // If we want to get version 8, we can return version 6 because v7 and v8 do not change anything, they are totally the same,
        // in this case the `i` will not be 0.
        // If i == 0, it means the argument version is `10`, or greater than `10`, if `version` is 10
        // `h.cache[i].SchemaMetaVersion() == version` will be true, so we can return the latest schema, return nil if not.
        // upsert is a full reset of InfoCache, after upsert, the DDL history might lost and
        // the assumption does not hold anymore (see Go's comment).
        if i == h.cache.len() {
            return None;
        }

        let v = h.cache[i].infoschema.schema_meta_version();
        if v == version || (i != 0 && v >= h.first_known_schema_version) {
            return Some(Arc::clone(&h.cache[i].infoschema));
        }
        None
    }

    /// GetBySnapshotTS gets the information schema based on snapshotTS.
    /// It searches the schema cache and find the schema with max schema ts that equals or
    /// smaller than given snapshot ts, where the schema ts is the commitTs of the txn
    /// creates the schema diff.
    // go: InfoCache.GetBySnapshotTS L1
    pub fn get_by_snapshot_ts(&self, snapshot_ts: u64) -> Option<Arc<InfoSchemaV2>> {
        let m = crate::metrics_vars::metrics_vars();
        m.get_ts_counter.inc();
        let h = self.mu.read();
        let res = Self::get_schema_by_timestamp_no_lock(&h, snapshot_ts);
        if res.is_some() {
            m.hit_ts_counter.inc();
        }
        res
    }

    /// Returns the commit timestamp (`schema_ts`) of the latest cached schema, or `0` if empty or
    /// unknown.
    // glue: latest synced schema commit timestamp for external read-ts drift checks
    pub fn latest_schema_ts(&self) -> u64 {
        let guard = self.latest.load();
        guard
            .as_deref()
            .map_or(0, |e| u64::try_from(e.timestamp).unwrap_or(0))
    }

    /// Resolves the in-memory [`InfoSchemaV2`] for an externally supplied pinned `ts` without
    /// querying TiKV metadata (`specs/tiproxy-shadow-reads/brief.md` §3.2 #2(a)).
    // glue: O(1) in-memory external-ts schema drift resolution over InfoCache
    pub fn resolve_for_external_ts(&self, ts: u64) -> ExternalTsSchema {
        // Wait-free steady-state fast path: when `latest` has a known commit ts and `ts >= latest_ts`,
        // no concurrent DDL drift occurred and `latest` is directly usable without locking `mu`.
        {
            let guard = self.latest.load();
            if let Some(latest) = guard.as_deref() {
                let latest_ts = u64::try_from(latest.timestamp).unwrap_or(0);
                if latest_ts > 0 && ts >= latest_ts {
                    return ExternalTsSchema::Latest(Arc::clone(&latest.infoschema));
                }
            }
        }
        let h = self.mu.read();
        let Some(latest) = h.cache.first() else {
            return ExternalTsSchema::Empty;
        };
        let latest_ts = u64::try_from(latest.timestamp).unwrap_or(0);
        if latest_ts == 0 {
            if h.cache.len() == 1 {
                return ExternalTsSchema::Latest(Arc::clone(&latest.infoschema));
            }
            return ExternalTsSchema::Drifted {
                latest_schema_ts: 0,
                latest_version: latest.infoschema.schema_meta_version(),
            };
        }
        if ts >= latest_ts {
            return ExternalTsSchema::Latest(Arc::clone(&latest.infoschema));
        }
        if let Some(is) = Self::get_schema_by_timestamp_no_lock(&h, ts) {
            return ExternalTsSchema::CachedSnapshot(is);
        }
        ExternalTsSchema::Drifted {
            latest_schema_ts: latest_ts,
            latest_version: latest.infoschema.schema_meta_version(),
        }
    }

    /// Insert will **TRY** to insert the infoschema into the cache.
    /// It only promised to cache the newest infoschema.
    /// It returns 'true' if it is cached, 'false' otherwise.
    /// schemaTs is the commitTs of the txn creates the schema diff, which indicates since
    /// when the schema version is taking effect
    ///
    /// Go starts `gcOldVersion` on a new goroutine; the stub does no I/O and runs inline.
    // go: InfoCache.Insert L1
    pub fn insert(&self, is: Arc<InfoSchemaV2>, schema_ts: u64) -> bool {
        let version = is.schema_meta_version();
        tidb_base::log_debug!(
            "INSERT SCHEMA",
            "schema ts" => schema_ts,
            "schema version" => version,
        );
        let mut trigger_gc_version: Option<i64> = None;
        let inserted = {
            let mut h = self.mu.write();

            if h.last_check_version == 0 {
                h.last_check_version = version;
                h.last_check_time = Some(Instant::now());
            } else if version > h.last_check_version + GC_CHECK_INTERVAL
                && h.last_check_time
                    .is_none_or(|t| t.elapsed() > Duration::from_secs(60))
            {
                h.last_check_version = version;
                h.last_check_time = Some(Instant::now());
                trigger_gc_version = Some(h.last_check_version);
            }

            // assume this is the timestamp order as well
            let i = search_version(&h.cache, version);

            let inserted =
                if i < h.cache.len() && h.cache[i].infoschema.schema_meta_version() == version {
                    // IsV2 is true for both (spec §1.2).
                    // update timestamp if it is not 0 and cached one is 0
                    if schema_ts > 0 && h.cache[i].timestamp == 0 {
                        h.cache[i].timestamp = schema_ts as i64;
                    } else {
                        // update infoschema if it's infoschema v2
                        h.cache[i].infoschema = is;
                    }
                    true
                } else {
                    let entry = SchemaAndTimestamp {
                        infoschema: is,
                        timestamp: schema_ts as i64,
                    };
                    if h.cache.len() < h.capacity {
                        // has free space, grown the slice
                        h.cache.insert(i, entry);
                        if h.cache.len() == 1 {
                            h.first_known_schema_version = version;
                        }
                        true
                    } else if i < h.cache.len() {
                        // drop older schema
                        h.cache.pop();
                        h.cache.insert(i, entry);
                        true
                    } else {
                        // older than all cached schemas, refuse to cache it
                        false
                    }
                };
            if inserted {
                self.sync_latest_locked(&h);
            }
            inserted
        };

        if let Some(current_version) = trigger_gc_version
            && let Some(trigger) = self.gc_trigger.read().clone()
        {
            trigger(current_version);
        }

        inserted
    }

    /// Installs or clears the callback invoked when [`InfoCache::insert`] crosses the
    /// `gcOldVersion` threshold (`version > last_check_version + 128 && elapsed > 60s`).
    // glue: N0 dependency inversion so Domain schedules InfoCache::gc_old_version on ControlRuntime
    pub fn set_gc_trigger(&self, trigger: Option<GcOldVersionTrigger>) {
        *self.gc_trigger.write() = trigger;
    }

    /// Backdates `last_check_time` so `Domain` integration tests can exercise the
    /// `> 60s && delta > 128` GC trigger without sleeping.
    // glue: test helper for Domain ControlRuntime GC wiring
    #[doc(hidden)]
    pub fn backdate_gc_check_time_for_test(&self, age: Duration) {
        self.mu.write().last_check_time = Some(Instant::now() - age);
    }

    /// InsertEmptySchemaVersion inserts empty schema version into a map. If exceeded the
    /// cache capacity, remove the oldest version.
    // go: InfoCache.InsertEmptySchemaVersion L1
    pub fn insert_empty_schema_version(&self, version: i64) {
        let mut h = self.mu.write();
        h.empty_schema_versions.insert(version, ());
        if h.empty_schema_versions.len() > h.capacity {
            // remove oldest version.
            let mut versions: Vec<i64> = h.empty_schema_versions.keys().copied().collect();
            versions.sort_unstable();
            for ver in versions {
                h.empty_schema_versions.remove(&ver);
                if h.empty_schema_versions.len() <= h.capacity {
                    break;
                }
            }
        }
    }

    /// `gcOldVersion`: reads the oldest schema version from TiKV MVCC history via
    /// [`crate::meta::get_oldest_schema_version`] and compacts obsolete items in `Data`.
    // go: InfoCache.gcOldVersion L2 (async method driven on ControlRuntime via GcOldVersionTrigger; N0 no Handle::current in rank 9)
    pub async fn gc_old_version(&self, current_version: i64) {
        let Some(r) = self.r.as_ref() else {
            return;
        };
        let store = r.store();
        let Some(mvcc) = store.mvcc_storage() else {
            return;
        };
        let version = match crate::meta::get_oldest_schema_version(mvcc).await {
            Ok(v) => v,
            Err(err) => {
                tidb_base::log_warn!(
                    "failed to GC old schema version",
                    "error" => &err,
                );
                return;
            }
        };
        let start = Instant::now();
        // S3 (part2-560-spec.md §5.2): drain excess post-full-reload tombstones across bounded
        // cooperative rounds, yielding between full 1,024-item rounds so foreground queries stay
        // responsive without waiting for hundreds of future DDLs to reclaim memory.
        const GC_ROUND_LIMIT: usize = 1024;
        const MAX_GC_ROUNDS_PER_TRIGGER: usize = 64;
        let mut deleted = 0usize;
        let mut total = 0i64;
        for round in 0..MAX_GC_ROUNDS_PER_TRIGGER {
            let (round_deleted, aux_has_more, round_total) =
                self.data.gc_old_version_with_aux(version);
            deleted += round_deleted;
            total = round_total;
            if round_deleted < GC_ROUND_LIMIT && !aux_has_more {
                break;
            }
            if round + 1 < MAX_GC_ROUNDS_PER_TRIGGER {
                tokio::task::yield_now().await;
            }
        }
        // S6b (`rs-native-opt`, part2-560-spec.md §10.3.2): run off-lock delta compaction on the
        // background GC trigger path after old generations have been drained so `VmHWM` stays
        // bounded to at most 2 generations and steady-state readers recover 0-lock BaseIndex fast
        // paths without blocking foreground DDL or async Tokio worker threads (S5).
        let data = Arc::clone(&self.data);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let _ = handle
                .spawn_blocking(move || data.try_compact_delta())
                .await;
        } else {
            let _ = data.try_compact_delta();
        }
        tidb_base::log_info!(
            "GC compact old schema version",
            "current version" => current_version,
            "oldest version" => version,
            "deleted" => deleted,
            "total" => total,
            "takes" => start.elapsed(),
        );
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    //! `pkg/infoschema/test/cachetest/cache_test.go`. Go's
    //! `MockInfoSchemaWithSchemaVer` (v1, not ported) is an empty v2 InfoSchema with the
    //! version set ([`mock`]); Go's `require.Equal(isN, ...)` compares the version.

    use super::*;
    use crate::infoschema_v2::new_info_schema_v2;

    fn mock(ver: i64) -> Arc<InfoSchemaV2> {
        let mut is = new_info_schema_v2(None, None, new_data());
        Arc::make_mut(&mut is.misc).schema_meta_version = ver;
        Arc::new(is)
    }

    fn ver(is: Option<Arc<InfoSchemaV2>>) -> Option<i64> {
        is.map(|is| is.schema_meta_version())
    }

    #[test]
    fn new_cache_is_empty() {
        let ic = new_cache(None, 16);
        assert!(ic.get_latest().is_none());
    }

    #[test]
    fn insert() {
        let ic = new_cache(None, 3);
        ic.insert(mock(2), 2);
        assert_eq!(ver(ic.get_by_version(2)), Some(2));
        assert_eq!(ver(ic.get_by_snapshot_ts(2)), Some(2));
        assert_eq!(ver(ic.get_by_snapshot_ts(10)), Some(2));
        assert_eq!(ver(ic.get_by_snapshot_ts(0)), None);

        // newer
        ic.insert(mock(5), 5);
        assert_eq!(ver(ic.get_by_version(5)), Some(5));
        assert_eq!(ver(ic.get_by_version(2)), Some(2));
        // there is a gap in schema cache, so don't use this version
        assert_eq!(ver(ic.get_by_snapshot_ts(2)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(10)), Some(5));

        // older
        ic.insert(mock(0), 0);
        assert_eq!(ver(ic.get_by_version(5)), Some(5));
        assert_eq!(ver(ic.get_by_version(2)), Some(2));
        assert_eq!(ver(ic.get_by_version(0)), Some(0));

        // replace 5, drop 0
        ic.insert(mock(6), 6);
        assert_eq!(ver(ic.get_by_version(6)), Some(6));
        assert_eq!(ver(ic.get_by_version(5)), Some(5));
        assert_eq!(ver(ic.get_by_version(2)), Some(2));
        assert_eq!(ver(ic.get_by_version(0)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(2)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(5)), Some(5));
        assert_eq!(ver(ic.get_by_snapshot_ts(10)), Some(6));

        // replace 2, drop 2
        ic.insert(mock(3), 3);
        assert_eq!(ver(ic.get_by_version(6)), Some(6));
        assert_eq!(ver(ic.get_by_version(5)), Some(5));
        assert_eq!(ver(ic.get_by_version(3)), Some(3));
        assert_eq!(ver(ic.get_by_version(2)), None);
        assert_eq!(ver(ic.get_by_version(0)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(2)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(10)), Some(6));

        // insert 2, but failed silently
        assert!(!ic.insert(mock(2), 2));
        assert_eq!(ver(ic.get_by_version(3)), Some(3));
        assert_eq!(ver(ic.get_by_version(2)), None);

        // insert 5, but it is already in
        let is5 = ic.get_by_version(5).unwrap();
        ic.insert(Arc::clone(&is5), 5);
        assert!(Arc::ptr_eq(&ic.get_by_version(5).unwrap(), &is5));
        assert_eq!(ver(ic.get_by_snapshot_ts(5)), Some(5));
        assert_eq!(ver(ic.get_by_snapshot_ts(10)), Some(6));
    }

    #[test]
    fn get_by_version() {
        let ic = new_cache(None, 2);
        ic.insert(mock(1), 1);
        ic.insert(mock(3), 3);
        assert_eq!(ver(ic.get_by_version(1)), Some(1));
        assert_eq!(ver(ic.get_by_version(3)), Some(3));
        assert_eq!(ver(ic.get_by_version(0)), None, "index == 0, but not found");
        assert_eq!(ver(ic.get_by_version(2)), Some(1));
        assert_eq!(
            ver(ic.get_by_version(4)),
            None,
            "index == length, but not found"
        );
    }

    #[test]
    fn get_latest() {
        let ic = new_cache(None, 16);
        assert!(ic.get_latest().is_none());
        ic.insert(mock(1), 1);
        assert_eq!(ver(ic.get_latest()), Some(1));
        // newer change the newest
        ic.insert(mock(2), 2);
        assert_eq!(ver(ic.get_latest()), Some(2));
        // older schema doesn't change the newest
        ic.insert(mock(0), 0);
        assert_eq!(ver(ic.get_latest()), Some(2));
    }

    #[test]
    fn get_by_timestamp() {
        let ic = new_cache(None, 16);
        assert_eq!(ic.len(), 0);
        ic.insert(mock(1), 1);
        assert_eq!(ver(ic.get_by_snapshot_ts(0)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(1)), Some(1));
        assert_eq!(ver(ic.get_by_snapshot_ts(2)), Some(1));
        assert_eq!(ic.len(), 1);

        ic.insert(mock(3), 3);
        assert_eq!(ver(ic.get_latest()), Some(3));
        assert_eq!(ver(ic.get_by_snapshot_ts(0)), None);
        // there is a gap, no schema returned for ts 2
        assert_eq!(ver(ic.get_by_snapshot_ts(2)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(3)), Some(3));
        assert_eq!(ver(ic.get_by_snapshot_ts(4)), Some(3));
        assert_eq!(ic.len(), 2);

        // schema version 2 doesn't have timestamp set
        ic.insert(mock(2), 0);
        assert_eq!(ver(ic.get_latest()), Some(3));
        assert_eq!(ver(ic.get_by_snapshot_ts(0)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(1)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(2)), None);
        assert_eq!(ver(ic.get_by_snapshot_ts(3)), Some(3));
        assert_eq!(ver(ic.get_by_snapshot_ts(4)), Some(3));
        assert_eq!(ic.len(), 3);

        // insert is2 again with correct timestamp, to correct previous wrong timestamp
        ic.insert(mock(2), 2);
        assert_eq!(ver(ic.get_latest()), Some(3));
        assert_eq!(ver(ic.get_by_snapshot_ts(1)), Some(1));
        assert_eq!(ver(ic.get_by_snapshot_ts(2)), Some(2));
        assert_eq!(ver(ic.get_by_snapshot_ts(3)), Some(3));
        assert_eq!(ic.len(), 3);
    }

    #[test]
    fn re_size() {
        let ic = new_cache(None, 2);
        ic.insert(mock(1), 1);
        ic.insert(mock(2), 2);

        ic.re_size(3);
        assert_eq!(ic.size(), 2);
        assert_eq!(ver(ic.get_by_version(1)), Some(1));
        assert_eq!(ver(ic.get_by_version(2)), Some(2));
        assert!(ic.insert(mock(3), 3));
        assert_eq!(ver(ic.get_by_version(1)), Some(1));
        assert_eq!(ver(ic.get_by_version(2)), Some(2));
        assert_eq!(ver(ic.get_by_version(3)), Some(3));

        ic.re_size(1);
        assert_eq!(ic.size(), 1);
        assert_eq!(ver(ic.get_by_version(1)), None);
        assert_eq!(ver(ic.get_by_version(2)), None);
        assert_eq!(ver(ic.get_by_version(3)), Some(3));
        assert!(!ic.insert(mock(2), 2));
        assert_eq!(ic.size(), 1);
        assert!(ic.insert(mock(4), 4));
        assert_eq!(ic.size(), 1);
        assert_eq!(ver(ic.get_by_version(3)), None);
        assert_eq!(ver(ic.get_by_version(4)), Some(4));
    }

    #[test]
    fn cache_with_schema_ts_zero() {
        let check = |ic: &InfoCache, start: i64, end: i64, exist: bool| {
            assert!(start <= end);
            let latest = ic.get_latest().unwrap().schema_meta_version();
            for ts in start..=end {
                let is = ic.get_by_snapshot_ts(ts as u64);
                if exist {
                    let v = ver(is).unwrap_or_else(|| panic!("ts {ts}"));
                    assert_eq!(v, ts.min(latest), "ts {ts}");
                } else {
                    assert!(is.is_none(), "ts {ts}");
                }
            }
        };
        let ic = new_cache(None, 16);
        for i in 1..=8 {
            ic.insert(mock(i), i as u64);
        }
        check(&ic, 1, 8, true);
        check(&ic, 8, 10, true);

        // mock for meet error There is no Write MVCC info for the schema version
        ic.insert(mock(9), 0);
        check(&ic, 1, 7, true);
        check(&ic, 8, 9, false);
        check(&ic, 9, 10, false);

        for i in 10..=16 {
            ic.insert(mock(i), i as u64);
            check(&ic, 1, 7, true);
            check(&ic, 8, 9, false);
            check(&ic, 10, 16, true);
        }
        assert_eq!(ic.size(), 16);

        // refill the cache
        ic.insert(mock(9), 9);
        check(&ic, 1, 16, true);
        assert_eq!(ic.size(), 16);

        // Test more than capacity
        ic.insert(mock(17), 17);
        check(&ic, 1, 1, false);
        check(&ic, 2, 17, true);
        check(&ic, 2, 20, true);
        assert_eq!(ic.size(), 16);

        // Test for there is a hole in the middle.
        let ic = new_cache(None, 16);
        // mock for restart with full load the latest version schema.
        ic.insert(mock(100), 100);
        check(&ic, 1, 99, false);
        check(&ic, 100, 100, true);
        for i in 1..=16 {
            ic.insert(mock(i), i as u64);
        }
        check(&ic, 1, 1, false);
        check(&ic, 2, 15, true);
        check(&ic, 16, 16, false);
        check(&ic, 100, 100, true);
        assert_eq!(ic.size(), 16);
        for i in 85..100 {
            ic.insert(mock(i), i as u64);
        }
        check(&ic, 1, 84, false);
        check(&ic, 85, 100, true);
        assert_eq!(ic.size(), 16);

        // Test cache with schema version hole, which is cause by schema version doesn't has related schema-diff.
        let ic = new_cache(None, 16);
        for i in 1..=8 {
            ic.insert(mock(i), i as u64);
        }
        check(&ic, 1, 10, true);
        // mock for schema version hole, schema-version 9 is missing.
        ic.insert(mock(10), 10);
        check(&ic, 1, 7, true);
        // without empty schema version map, get snapshot by ts 8, 9 will both failed.
        check(&ic, 8, 9, false);
        check(&ic, 10, 10, true);
        // add empty schema version 9.
        ic.insert_empty_schema_version(9);
        // after set empty schema version, get snapshot by ts 8, 9 will both success.
        check(&ic, 1, 8, true);
        check(&ic, 10, 10, true);
        // since schema version 9 is empty, so get by ts 9 will get schema which version is 8.
        assert_eq!(ver(ic.get_by_snapshot_ts(9)), Some(8));
    }

    #[test]
    fn cache_empty_schema_version() {
        let ic = new_cache(None, 16);
        assert_eq!(ic.get_empty_schema_versions().len(), 0);
        for i in 0..16 {
            ic.insert_empty_schema_version(i);
        }
        let empty = ic.get_empty_schema_versions();
        assert_eq!(empty.len(), 16);
        assert!((0..16).all(|i| empty.contains_key(&i)));
        for i in 16..20 {
            ic.insert_empty_schema_version(i);
        }
        let empty = ic.get_empty_schema_versions();
        assert_eq!(empty.len(), 16);
        assert!((4..20).all(|i| empty.contains_key(&i)));
    }

    /// N13: a version that leaves the cache is freed once no statement holds it.
    #[test]
    fn evicted_versions_are_freed() {
        let ic = new_cache(None, 2);
        let first = mock(1);
        let weak = Arc::downgrade(&first);
        ic.insert(first, 1);
        ic.insert(mock(2), 2);
        let held = ic.get_by_version(2).unwrap();
        ic.insert(mock(3), 3);
        assert!(
            weak.upgrade().is_none(),
            "version 1 left the cache and is freed"
        );
        ic.insert(mock(4), 4);
        // Version 2 left the cache but a statement still holds it.
        assert_eq!(held.schema_meta_version(), 2);
        assert_eq!(ver(ic.get_by_version(2)), None);
    }

    #[test]
    fn resolve_for_external_ts_covers_empty_latest_cached_snapshot_and_drifted() {
        let ic = new_cache(None, 2);
        assert!(matches!(
            ic.resolve_for_external_ts(100),
            ExternalTsSchema::Empty
        ));

        // Unknown schema_ts (0) stays on Latest hot path.
        ic.insert(mock(1), 0);
        match ic.resolve_for_external_ts(50) {
            ExternalTsSchema::Latest(is) => assert_eq!(is.schema_meta_version(), 1),
            _ => panic!("expected Latest when latest schema_ts == 0"),
        }

        // Insert v2@200 and v3@300 (capacity=2 evicts v1@0).
        ic.insert(mock(2), 200);
        ic.insert(mock(3), 300);
        assert_eq!(ic.latest_schema_ts(), 300);

        // ts >= 300 -> Latest(v3).
        match ic.resolve_for_external_ts(350) {
            ExternalTsSchema::Latest(is) => assert_eq!(is.schema_meta_version(), 3),
            _ => panic!("expected Latest for ts >= latest_schema_ts"),
        }

        // 200 <= ts < 300 -> CachedSnapshot(v2) hit in memory.
        match ic.resolve_for_external_ts(250) {
            ExternalTsSchema::CachedSnapshot(is) => assert_eq!(is.schema_meta_version(), 2),
            _ => panic!("expected CachedSnapshot(v2) for ts in [200, 300)"),
        }

        // ts < 200 -> v1 evicted -> Drifted { latest_schema_ts: 300, latest_version: 3 }.
        match ic.resolve_for_external_ts(150) {
            ExternalTsSchema::Drifted {
                latest_schema_ts,
                latest_version,
            } => {
                assert_eq!(latest_schema_ts, 300);
                assert_eq!(latest_version, 3);
            }
            _ => panic!("expected Drifted when older schema was evicted"),
        }

        // Latest entry with unknown timestamp (0) in a multi-entry cache [v4@0, v3@300]
        // must NOT treat ts=150 as Latest(v4): report Drifted instead.
        ic.insert(mock(4), 0);
        match ic.resolve_for_external_ts(150) {
            ExternalTsSchema::Drifted {
                latest_schema_ts,
                latest_version,
            } => {
                assert_eq!(latest_schema_ts, 0);
                assert_eq!(latest_version, 4);
            }
            _ => panic!("expected Drifted when latest_ts == 0 in multi-entry cache"),
        }
    }

    struct MockMvccStore {
        mvcc: parking_lot::Mutex<Result<tidb_kv::kv::MvccInfo, tidb_base::Error>>,
        seen: parking_lot::Mutex<Vec<(Vec<u8>, u64)>>,
    }

    impl tidb_kv::kv::MvccStorage for MockMvccStore {
        fn get_mvcc_by_encoded_key_with_ts<'a>(
            &'a self,
            encoded_key: &'a [u8],
            start_ts: u64,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::MvccInfo> {
            self.seen.lock().push((encoded_key.to_vec(), start_ts));
            let res = self.mvcc.lock().clone();
            Box::pin(async move { res })
        }

        fn get_mvcc_by_encoded_key<'a>(
            &'a self,
            encoded_key: &'a [u8],
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::MvccGetByKeyResponse> {
            Box::pin(async move {
                let info = self.get_mvcc_by_encoded_key_with_ts(encoded_key, 0).await?;
                Ok(tidb_kv::kv::MvccGetByKeyResponse {
                    error: String::new(),
                    info: Some(tidb_kv::kv::MvccInfoDetail {
                        lock: None,
                        writes: info
                            .writes
                            .into_iter()
                            .map(|w| tidb_kv::kv::MvccWriteDetail {
                                op: match w.write_type {
                                    tidb_kv::kv::MvccWriteType::Put => 0,
                                    tidb_kv::kv::MvccWriteType::Delete => 1,
                                    tidb_kv::kv::MvccWriteType::Lock => 2,
                                    tidb_kv::kv::MvccWriteType::Rollback => 3,
                                    tidb_kv::kv::MvccWriteType::Unknown(v) => v,
                                },
                                start_ts: w.start_ts,
                                commit_ts: w.commit_ts,
                                short_value: w.short_value,
                                ..Default::default()
                            })
                            .collect(),
                        values: Vec::new(),
                    }),
                })
            })
        }
    }

    impl tidb_kv::kv::Storage for MockMvccStore {
        fn begin<'a>(
            &'a self,
            _: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
            unimplemented!()
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mock-mvcc".to_owned()
        }
        fn current_version<'a>(
            &'a self,
            _: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            unimplemented!()
        }
        fn name(&self) -> String {
            "mock-mvcc".to_owned()
        }
        fn describe(&self) -> String {
            "mock-mvcc".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
        fn mvcc_storage(&self) -> Option<&dyn tidb_kv::kv::MvccStorage> {
            Some(self)
        }
    }

    struct MockReq(Arc<dyn tidb_kv::kv::Storage>);
    impl Requirement for MockReq {
        fn store(&self) -> Arc<dyn tidb_kv::kv::Storage> {
            Arc::clone(&self.0)
        }
    }

    #[test]
    fn get_oldest_schema_version_and_gc_old_version_compact_safely() {
        use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};
        use tidb_kv::kv::{MvccInfo, MvccWrite, MvccWriteType};
        use tidb_model::{DBInfo, TableInfo};
        use tidb_parser::model::CIStr;

        // 1. Verify meta::get_oldest_schema_version reads writes.last() with start_ts = u64::MAX
        //    and exact mSchemaVersionKey encoding.
        let store = Arc::new(MockMvccStore {
            mvcc: parking_lot::Mutex::new(Ok(MvccInfo {
                has_lock: false,
                writes: vec![
                    MvccWrite {
                        write_type: MvccWriteType::Put,
                        start_ts: 300,
                        commit_ts: 301,
                        short_value: b"200".to_vec(),
                    },
                    MvccWrite {
                        write_type: MvccWriteType::Put,
                        start_ts: 200,
                        commit_ts: 201,
                        short_value: b"100".to_vec(),
                    },
                    MvccWrite {
                        write_type: MvccWriteType::Put,
                        start_ts: 100,
                        commit_ts: 101,
                        short_value: b"5".to_vec(),
                    },
                ],
            })),
            seen: parking_lot::Mutex::new(Vec::new()),
        });

        let oldest = futures::executor::block_on(crate::meta::get_oldest_schema_version(&*store))
            .expect("oldest schema version");
        assert_eq!(oldest, 5);
        {
            let seen = store.seen.lock();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].1, u64::MAX);
            let mut expected = Vec::new();
            expected.extend_from_slice(b"m");
            tidb_codec::encode_bytes(&mut expected, b"SchemaVersionKey");
            tidb_codec::encode_uint(
                &mut expected,
                u64::from(crate::structure::TypeFlag::StringData.0),
            );
            assert_eq!(seen[0].0, expected);
        }

        // Empty writes -> Go's exact error message.
        let empty_store = MockMvccStore {
            mvcc: parking_lot::Mutex::new(Ok(MvccInfo::default())),
            seen: parking_lot::Mutex::new(Vec::new()),
        };
        let err = futures::executor::block_on(crate::meta::get_oldest_schema_version(&empty_store))
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("There is no Write MVCC info for the schema version key"),
            "unexpected error: {err}"
        );

        // 2. Populate InfoCache::data with multi-version table entries at v1, v3, v8, v200.
        //    Running gc_old_version with oldest=5 removes v1 while keeping v3 (D06.3 spec §9
        //    item 7 cut-boundary protection) so a reader pinned at v5 still sees v3, and v200
        //    sees v200.
        let req: Arc<dyn Requirement> =
            Arc::new(MockReq(Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>));
        let ic = Arc::new(new_cache(Some(req), 16));
        let db_name = CIStr::new("test");
        ic.data.add_db(
            1,
            DBInfo {
                id: 1,
                name: db_name.clone(),
                ..Default::default()
            },
        );
        for v in [1_i64, 3, 8, 200] {
            let tbl = Arc::new(TableInfo {
                id: 10,
                name: CIStr::new("t1"),
                dbid: 1,
                state: tidb_model::StatePublic,
                version: v as u16,
                ..Default::default()
            });
            let t = crate::table::table_from_meta(crate::autoid::Allocators::default(), tbl)
                .expect("table");
            ic.data.add(
                crate::infoschema_v2::TableItem {
                    db_name: db_name.clone(),
                    db_id: 1,
                    table_name: CIStr::new("t1"),
                    table_id: 10,
                    schema_version: v,
                    tomb: false,
                },
                t,
            );
        }
        let mut is_v1 = new_info_schema_v2(None, None, Arc::clone(&ic.data));
        Arc::make_mut(&mut is_v1.misc).schema_meta_version = 1;
        let is_v1 = Arc::new(is_v1);
        let mut is_v5 = new_info_schema_v2(None, None, Arc::clone(&ic.data));
        Arc::make_mut(&mut is_v5.misc).schema_meta_version = 5;
        let is_v5 = Arc::new(is_v5);
        let mut is_v200 = new_info_schema_v2(None, None, Arc::clone(&ic.data));
        Arc::make_mut(&mut is_v200.misc).schema_meta_version = 200;
        let is_v200 = Arc::new(is_v200);

        // Before GC, v1 reader sees version 1.
        assert!(is_v1.table_item_by_id(10).is_some());

        // Trigger callback fires only when version > last_check_version + 128 AND elapsed > 60s.
        let triggered = Arc::new(AtomicI64::new(0));
        let triggered_cb = Arc::clone(&triggered);
        let ic_cb = Arc::clone(&ic);
        ic.set_gc_trigger(Some(Arc::new(move |ver| {
            // Must be able to acquire `ic.mu.read()` inside trigger (proves mu was released!).
            let _ = ic_cb.size();
            triggered_cb.store(ver, AtomicOrdering::SeqCst);
        })));
        ic.insert(Arc::clone(&is_v5), 100);
        assert_eq!(triggered.load(AtomicOrdering::SeqCst), 0);
        // Crossing > +128 within <= 60s must NOT trigger GC yet (verifies the > 60s time gate).
        let mut is_v199 = new_info_schema_v2(None, None, Arc::clone(&ic.data));
        Arc::make_mut(&mut is_v199.misc).schema_meta_version = 199;
        ic.insert(Arc::new(is_v199), 299);
        assert_eq!(
            triggered.load(AtomicOrdering::SeqCst),
            0,
            "crossing > +128 before 60s elapsed must not trigger GC"
        );
        // Backdate last_check_time > 60s ago so threshold fires deterministically on v200.
        ic.mu.write().last_check_time = Some(Instant::now() - Duration::from_secs(61));
        ic.insert(Arc::clone(&is_v200), 300);
        assert_eq!(triggered.load(AtomicOrdering::SeqCst), 200);

        // Run gc_old_version: compacts obsolete v1 (< oldest=5) while keeping v3 for the v5
        // pinned reader and v8/v200 for newer readers.
        futures::executor::block_on(ic.gc_old_version(200));
        assert!(
            is_v1.table_item_by_id(10).is_none(),
            "v1 item must be compacted once oldest_version=5"
        );
        assert!(is_v5.table_item_by_id(10).is_some());
        assert_eq!(
            futures::executor::block_on(is_v5.table_by_name(
                crate::infoschema_v2::Ctx::default(),
                &db_name,
                &CIStr::new("t1"),
            ))
            .expect("v5 reader still sees v3 table")
            .meta()
            .version,
            3
        );
        assert_eq!(
            futures::executor::block_on(is_v200.table_by_name(
                crate::infoschema_v2::Ctx::default(),
                &db_name,
                &CIStr::new("t1"),
            ))
            .expect("v200 reader still sees v200 table")
            .meta()
            .version,
            200
        );
    }

    #[test]
    fn lock_free_latest_stays_in_sync_across_insert_upsert_reset_resize_and_concurrency() {
        let ic = Arc::new(new_cache(None, 4));
        assert!(ic.get_latest().is_none());
        assert_eq!(ic.latest_schema_ts(), 0);
        assert!(matches!(
            ic.resolve_for_external_ts(100),
            ExternalTsSchema::Empty
        ));

        let make_ver = |ver: i64| {
            let mut is = new_info_schema_v2(None, None, Arc::clone(&ic.data));
            Arc::make_mut(&mut is.misc).schema_meta_version = ver;
            Arc::new(is)
        };

        assert!(ic.insert(make_ver(1), 100));
        assert_eq!(ic.get_latest().unwrap().schema_meta_version(), 1);
        assert_eq!(ic.latest_schema_ts(), 100);
        assert!(matches!(
            ic.resolve_for_external_ts(100),
            ExternalTsSchema::Latest(ref is) if is.schema_meta_version() == 1
        ));

        // Insert newer version -> latest advances immediately.
        assert!(ic.insert(make_ver(2), 200));
        assert_eq!(ic.get_latest().unwrap().schema_meta_version(), 2);
        assert_eq!(ic.latest_schema_ts(), 200);
        // Historical ts < 200 falls back to mu.read() and finds v1 snapshot.
        assert!(matches!(
            ic.resolve_for_external_ts(150),
            ExternalTsSchema::CachedSnapshot(ref is) if is.schema_meta_version() == 1
        ));

        // ReSize to 0 clears latest; Reset clears latest; Upsert replaces latest.
        ic.re_size(0);
        assert!(ic.get_latest().is_none());
        assert_eq!(ic.latest_schema_ts(), 0);
        ic.re_size(4);
        let drop_old = ic.upsert(make_ver(5), 500);
        drop_old();
        assert_eq!(ic.get_latest().unwrap().schema_meta_version(), 5);
        assert_eq!(ic.latest_schema_ts(), 500);
        ic.reset(4);
        assert!(ic.get_latest().is_none());
        assert_eq!(ic.latest_schema_ts(), 0);

        // Concurrent readers against concurrent insert/upsert/reset/re_size writers.
        assert!(ic.insert(make_ver(10), 1000));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut readers = Vec::new();
        for _ in 0..4 {
            let ic = Arc::clone(&ic);
            let stop = Arc::clone(&stop);
            readers.push(std::thread::spawn(move || {
                let mut seen = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    if let Some(is) = ic.get_latest() {
                        assert!(is.schema_meta_version() >= 10);
                    }
                    let ts = ic.latest_schema_ts();
                    let _ = ic.resolve_for_external_ts(ts.saturating_add(10));
                    seen += 1;
                }
                seen
            }));
        }
        for v in 11..200i64 {
            let ts = (v as u64) * 100;
            if v % 53 == 0 {
                ic.reset(4);
                ic.insert(make_ver(v), ts);
            } else if v % 41 == 0 {
                ic.re_size(2);
                ic.re_size(4);
                ic.insert(make_ver(v), ts);
            } else if v % 37 == 0 {
                let f = ic.upsert(make_ver(v), ts);
                f();
            } else {
                ic.insert(make_ver(v), ts);
            }
        }
        stop.store(true, Ordering::Relaxed);
        for r in readers {
            assert!(r.join().unwrap() > 0);
        }
        assert_eq!(ic.get_latest().unwrap().schema_meta_version(), 199);
        assert_eq!(ic.latest_schema_ts(), 19900);
    }

    #[test]
    fn infocache_counters_match_go_get_and_hit_semantics() {
        let m = crate::metrics_vars::metrics_vars();
        let snap = || {
            (
                m.get_latest_counter.get(),
                m.hit_latest_counter.get(),
                m.get_version_counter.get(),
                m.hit_version_counter.get(),
                m.get_ts_counter.get(),
                m.hit_ts_counter.get(),
            )
        };

        let ic = new_cache(None, 4);

        // Empty cache: get increments, hit does not.
        let b = snap();
        assert!(ic.get_latest().is_none());
        assert!(ic.get_by_version(1).is_none());
        assert!(ic.get_by_snapshot_ts(100).is_none());
        let a = snap();
        assert_eq!(
            (
                a.0 - b.0,
                a.1 - b.1,
                a.2 - b.2,
                a.3 - b.3,
                a.4 - b.4,
                a.5 - b.5
            ),
            (1, 0, 1, 0, 1, 0)
        );

        // Populated cache: hit increments both get and hit; missing version/ts increments get only.
        assert!(ic.insert(mock(5), 100));
        let b = snap();
        assert!(ic.get_latest().is_some());
        assert!(ic.get_by_version(5).is_some());
        assert!(ic.get_by_version(99).is_none());
        assert!(ic.get_by_snapshot_ts(150).is_some());
        assert!(ic.get_by_snapshot_ts(50).is_none());
        let a = snap();
        assert_eq!(
            (
                a.0 - b.0,
                a.1 - b.1,
                a.2 - b.2,
                a.3 - b.3,
                a.4 - b.4,
                a.5 - b.5
            ),
            (1, 1, 2, 1, 2, 1)
        );

        // Prometheus scrape flushes striped latest counters and exports all 6 labeled series.
        let text = tidb_metrics::gather_text();
        for (action, typ) in [
            ("get", "latest"),
            ("hit", "latest"),
            ("get", "version"),
            ("hit", "version"),
            ("get", "ts"),
            ("hit", "ts"),
        ] {
            let needle =
                format!(r#"tidb_domain_infocache_counters{{action="{action}",type="{typ}"}}"#);
            assert!(
                text.contains(&needle),
                "missing `{needle}` in Prometheus scrape"
            );
        }
    }
}
