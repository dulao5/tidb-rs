//! go-file: pkg/statistics/handle/cache/statscacheinner.go
//! go-file: pkg/statistics/handle/cache/statscache.go
//!
//! Two-layer statistics cache (`StatsCache` wrapper + `StatsCacheImpl` atomic pointer swapper)
//! with incremental `Update` over a single snapshot via `StatsStorageReader`.

pub mod lfu;
pub mod mapcache;
pub mod metrics;
pub mod stats_table_row_cache;

pub use stats_table_row_cache::{StatsTableRowCache, TableHistID};

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;

use tidb_base::Error;
use tidb_base::config;
use tidb_infoschema::InfoSchemaV2;
use tidb_model::TableInfo;
use tidb_sessionctx::variable::tidb_vars::StatsCacheMemQuota;

use crate::table::Table;

use super::metrics as handle_metrics;
use super::storage_read::{
    StatsReadSnapshot, StatsStorageReader, table_stats_from_storage_with_snap,
};
use super::util::{LeaseGetter, TableInfoGetterImpl, duration_to_ts};

/// LeaseOffset represents the time offset for the stats cache to load statistics from the store.
/// This value is crucial to ensure that the stats are retrieved at the correct interval.
pub const LEASE_OFFSET: u32 = 5;

const BATCH_SIZE_OF_UPDATE_BATCH: usize = 10;

/// Options controlling `StatsCacheImpl::update_stats_cache`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UpdateOptions {
    pub skip_move_forward: bool,
}

/// Batch update payload for `StatsCacheImpl::update_stats_cache`.
#[derive(Clone, Debug, Default)]
pub struct CacheUpdate {
    pub updated: Vec<Arc<Table>>,
    pub deleted: Vec<i64>,
    pub options: UpdateOptions,
}

/// Inner storage backend for `StatsCache` (`MapCache` or `Lfu`).
pub trait StatsCacheInner: Send + Sync {
    // glue: Go interface StatsCacheInner.Get
    fn get(&self, k: i64) -> Option<Arc<Table>>;
    // glue: Go interface StatsCacheInner.Put
    fn put(&self, k: i64, v: Arc<Table>) -> bool;
    // glue: Go interface StatsCacheInner.Del
    fn del(&self, k: i64);
    // glue: Go interface StatsCacheInner.Cost
    fn cost(&self) -> i64;
    // glue: Go interface StatsCacheInner.Keys
    fn keys(&self) -> Vec<i64>;
    // glue: Go interface StatsCacheInner.Values
    fn values(&self) -> Vec<Arc<Table>>;
    // glue: Go interface StatsCacheInner.Len
    fn len(&self) -> usize;
    // glue: convenience empty check
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    // glue: Go interface StatsCacheInner.Copy
    fn copy_inner(&self) -> Arc<dyn StatsCacheInner>;
    // glue: Go interface StatsCacheInner.SetCapacity
    fn set_capacity(&self, capacity: i64);
    // glue: Go interface StatsCacheInner.Close
    fn close(&self);
    // glue: whether this inner cache has been permanently closed (e.g. Lfu::close)
    fn is_closed(&self) -> bool {
        false
    }
    // glue: Go interface StatsCacheInner.TriggerEvict
    fn trigger_evict(&self);
    // glue: Go interface StatsCacheInner.WaitForAsyncUpdates
    fn wait_for_async_updates(&self);
}

/// StatsCache caches the tables in memory for Handle.
pub struct StatsCache {
    c: Arc<dyn StatsCacheInner>,
    /// The max table stats version the cache has in its lifecycle.
    max_tbl_stats_ver: AtomicU64, // N13-allow: cache-level version watermark, not shared stats metadata
}

/// NewStatsCache creates a new StatsCache wrapper choosing LFU or MapCache per global config.
// go: pkg/statistics/handle/cache/statscacheinner.go NewStatsCache L1
pub fn new_stats_cache() -> Result<Arc<StatsCache>, Error> {
    let enable_quota = config::get_global_config()
        .performance
        .enable_stats_cache_mem_quota;
    if enable_quota {
        let capacity = StatsCacheMemQuota.load(Ordering::SeqCst);
        let stats = lfu::new_lfu(capacity)?;
        return Ok(Arc::new(StatsCache {
            c: stats,
            max_tbl_stats_ver: AtomicU64::new(0), // N13-allow: cache version watermark constructor
        }));
    }
    Ok(Arc::new(StatsCache {
        c: Arc::new(mapcache::new_map_cache()),
        max_tbl_stats_ver: AtomicU64::new(0), // N13-allow: cache version watermark constructor
    }))
}

/// Creates a `StatsCache` explicitly backed by `MapCache` (for testing COW mode without mutating global config).
// glue: test helper to construct MapCache-backed StatsCache
pub fn new_map_stats_cache() -> Arc<StatsCache> {
    Arc::new(StatsCache {
        c: Arc::new(mapcache::new_map_cache()),
        max_tbl_stats_ver: AtomicU64::new(0), // N13-allow: cache version watermark constructor
    })
}

/// Creates a `StatsCache` explicitly backed by `Lfu` with explicit capacity.
// glue: test helper to construct LFU-backed StatsCache with custom quota
pub fn new_lfu_stats_cache(capacity: i64) -> Result<Arc<StatsCache>, Error> {
    Ok(Arc::new(StatsCache {
        c: lfu::new_lfu(capacity)?,
        max_tbl_stats_ver: AtomicU64::new(0), // N13-allow: cache version watermark constructor
    }))
}

impl StatsCache {
    /// Len returns the number of tables in the cache.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.Len L1
    pub fn len(&self) -> usize {
        self.c.len()
    }

    // glue: clippy len_without_is_empty companion
    pub fn is_empty(&self) -> bool {
        self.c.len() == 0
    }

    /// Get returns the immutable statistics snapshot of the specified Table ID.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.Get L1
    pub fn get(&self, id: i64) -> Option<Arc<Table>> {
        let result = self.c.get(id);
        if result.is_some() {
            metrics::inc_hit();
        } else {
            metrics::inc_miss();
        }
        result
    }

    /// Put puts the table statistics to the cache from query.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.Put L1
    pub fn put(&self, id: i64, t: Arc<Table>) {
        let _ = self.try_put_inner(id, t);
    }

    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.putCache L1
    fn put_cache(&self, id: i64, t: Arc<Table>) -> bool {
        metrics::inc_update();
        let ok = self.c.put(id, t);
        if ok {
            return true;
        }
        tidb_base::log_warn!("fail to put the stats cache", "id" => id);
        false
    }

    /// Inserts `t` into this `StatsCache` and advances `max_tbl_stats_ver`.
    ///
    /// Returns `false` immediately without sleeping when the inner cache has been permanently
    /// closed (preventing an infinite retry livelock when `StatsCacheImpl::put` races with
    /// `replace_inner` / `clear` / `close`, `#1400`). Both Rust backends (`Lfu` and `MapCache`)
    /// are synchronous and never reject writes due to a full async buffer like Go's Ristretto.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.put L2 (synchronous Lfu has no async buffer-full retry; exits immediately once closed instead of looping forever, #1400)
    fn try_put_inner(&self, id: i64, t: Arc<Table>) -> bool {
        if self.c.is_closed() {
            return false;
        }
        let ver = t.version;
        if !self.put_cache(id, t) {
            return false;
        }
        let mut v = self.max_tbl_stats_ver.load(Ordering::SeqCst);
        while v < ver {
            match self.max_tbl_stats_ver.compare_exchange(
                v,
                ver,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(cur) => v = cur,
            }
        }
        true
    }

    /// Values returns all the cached statistics tables.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.Values L1
    pub fn values(&self) -> Vec<Arc<Table>> {
        self.c.values()
    }

    /// Cost returns the memory usage of the cache.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.Cost L1
    pub fn cost(&self) -> i64 {
        self.c.cost()
    }

    /// SetCapacity sets the memory capacity of the cache.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.SetCapacity L1
    pub fn set_capacity(&self, c: i64) {
        self.c.set_capacity(c);
    }

    /// Close stops the cache.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.Close L1
    pub fn close(&self) {
        self.c.close();
    }

    /// Version returns the version of the current cache, which is defined as
    /// the max table stats version the cache has in its lifecycle.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.Version L1
    pub fn version(&self) -> u64 {
        self.max_tbl_stats_ver.load(Ordering::SeqCst)
    }

    /// CopyAndUpdate copies a new cache and updates the new statistics table cache.
    /// It is only used in the COW mode.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.CopyAndUpdate L1
    pub fn copy_and_update(&self, tables: &[Arc<Table>], deleted_ids: &[i64]) -> Arc<StatsCache> {
        let new_cache = StatsCache {
            c: self.c.copy_inner(),
            max_tbl_stats_ver: AtomicU64::new(self.max_tbl_stats_ver.load(Ordering::SeqCst)), // N13-allow: COW cache version copy
        };
        for tbl in tables {
            new_cache.c.put(tbl.physical_id, Arc::clone(tbl));
        }
        for &id in deleted_ids {
            new_cache.c.del(id);
        }
        for t in tables {
            if t.version > new_cache.max_tbl_stats_ver.load(Ordering::SeqCst) {
                new_cache
                    .max_tbl_stats_ver
                    .store(t.version, Ordering::SeqCst);
            }
        }
        Arc::new(new_cache)
    }

    /// Update updates the statistics table cache in place.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.Update L1
    pub fn update(
        &self,
        tables: &[Arc<Table>],
        deleted_ids: &[i64],
        skip_move_forward_stats_cache: bool,
    ) {
        for tbl in tables {
            metrics::inc_update();
            self.c.put(tbl.physical_id, Arc::clone(tbl));
        }
        for &id in deleted_ids {
            metrics::inc_del();
            self.c.del(id);
        }
        if !skip_move_forward_stats_cache {
            for t in tables {
                let mut old_version = self.max_tbl_stats_ver.load(Ordering::SeqCst);
                while t.version > old_version {
                    match self.max_tbl_stats_ver.compare_exchange(
                        old_version,
                        t.version,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => break,
                        Err(cur) => old_version = cur,
                    }
                }
            }
        }
    }

    /// TriggerEvict triggers the cache to evict some items.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.TriggerEvict L1
    pub fn trigger_evict(&self) {
        self.c.trigger_evict();
    }

    /// WaitForAsyncUpdates blocks until buffered asynchronous cache writes are visible.
    // go: pkg/statistics/handle/cache/statscacheinner.go StatsCache.WaitForAsyncUpdates L1
    pub fn wait_for_async_updates(&self) {
        self.c.wait_for_async_updates();
    }
}

/// Dependencies needed by `StatsCacheImpl::update` (lease, table info lookup, and KV reader).
pub struct StatsCacheDeps {
    pub lease_getter: Arc<dyn LeaseGetter>,
    pub table_info_getter: Arc<TableInfoGetterImpl>,
    pub storage_reader: Arc<dyn StatsStorageReader>,
}

/// StatsCacheImpl holds an atomically-swappable `Arc<StatsCache>`.
pub struct StatsCacheImpl {
    inner: ArcSwap<StatsCache>, // N13-allow: lock-free atomic pointer swap slot for StatsCache
    deps: Option<Arc<StatsCacheDeps>>,
}

/// NewStatsCacheImpl creates a new StatsCacheImpl.
// go: pkg/statistics/handle/cache/statscache.go NewStatsCacheImpl L1
pub fn new_stats_cache_impl(
    deps: Option<Arc<StatsCacheDeps>>,
) -> Result<Arc<StatsCacheImpl>, Error> {
    let new_cache = new_stats_cache()?;
    Ok(Arc::new(StatsCacheImpl {
        inner: ArcSwap::from(new_cache), // N13-allow: StatsCacheImpl slot constructor
        deps,
    }))
}

/// Creates a `StatsCacheImpl` wrapping a caller-supplied `StatsCache` (for explicit MapCache/LFU tests).
// glue: constructor with custom initial StatsCache backend
pub fn new_stats_cache_impl_with_inner(
    initial: Arc<StatsCache>,
    deps: Option<Arc<StatsCacheDeps>>,
) -> Arc<StatsCacheImpl> {
    Arc::new(StatsCacheImpl {
        inner: ArcSwap::from(initial), // N13-allow: StatsCacheImpl slot constructor
        deps,
    })
}

struct CacheOfBatchUpdate<F>
where
    F: FnMut(Vec<Arc<Table>>, Vec<i64>),
{
    op: F,
    to_update: Vec<Arc<Table>>,
    to_delete: Vec<i64>,
    batch_size: usize,
}

// go: pkg/statistics/handle/cache/statscache.go newCacheOfBatchUpdate L1
fn new_cache_of_batch_update<F>(batch_size: usize, op: F) -> CacheOfBatchUpdate<F>
where
    F: FnMut(Vec<Arc<Table>>, Vec<i64>),
{
    CacheOfBatchUpdate {
        op,
        to_update: Vec::with_capacity(batch_size),
        to_delete: Vec::with_capacity(batch_size),
        batch_size,
    }
}

impl<F> CacheOfBatchUpdate<F>
where
    F: FnMut(Vec<Arc<Table>>, Vec<i64>),
{
    // go: pkg/statistics/handle/cache/statscache.go cacheOfBatchUpdate.internalFlush L1
    fn internal_flush(&mut self) {
        let updated = std::mem::replace(&mut self.to_update, Vec::with_capacity(self.batch_size));
        let deleted = std::mem::replace(&mut self.to_delete, Vec::with_capacity(self.batch_size));
        (self.op)(updated, deleted);
    }

    // go: pkg/statistics/handle/cache/statscache.go cacheOfBatchUpdate.addToUpdate L1
    fn add_to_update(&mut self, table: Arc<Table>) {
        if self.to_update.len() == self.batch_size {
            self.internal_flush();
        }
        self.to_update.push(table);
    }

    // go: pkg/statistics/handle/cache/statscache.go cacheOfBatchUpdate.addToDelete L1
    fn add_to_delete(&mut self, table_id: i64) {
        if self.to_delete.len() == self.batch_size {
            self.internal_flush();
        }
        self.to_delete.push(table_id);
    }

    // go: pkg/statistics/handle/cache/statscache.go cacheOfBatchUpdate.flush L1
    fn flush(&mut self) {
        if !self.to_update.is_empty() || !self.to_delete.is_empty() {
            self.internal_flush();
        }
    }
}

impl StatsCacheImpl {
    // glue: load current StatsCache snapshot
    pub fn load(&self) -> Arc<StatsCache> {
        self.inner.load_full()
    }

    /// Update reads stats meta from store using a SINGLE snapshot and updates the stats cache.
    /// Incremental reads scan `mysql.stats_meta` via `idx_ver` (`version > last_version`).
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.Update L2 (uses single StatsReadSnapshot via StatsStorageReader instead of SysSessionPool SQL)
    pub async fn update(
        &self,
        is: &InfoSchemaV2,
        table_and_partition_ids: &[i64],
    ) -> Result<(), Error> {
        let deps = self
            .deps
            .as_ref()
            .ok_or_else(|| tidb_base::errors::new("StatsCacheImpl has no storage dependencies"))?;
        let only_for_analyzed_tables = !table_and_partition_ids.is_empty();
        let start = Instant::now();
        let last_version = self.get_next_check_version_with_offset();
        let skip_move_forward_stats_cache = only_for_analyzed_tables;

        let filter_ids: Option<Vec<i64>> = if only_for_analyzed_tables {
            let mut ids = table_and_partition_ids.to_vec();
            ids.sort_unstable();
            ids.dedup();
            Some(ids)
        } else {
            None
        };

        // Single Snapshot TS per Update: acquired once and reused across stats_meta + all
        // TableStatsFromStorage reads in this Update round.
        let snap: Arc<dyn StatsReadSnapshot> = deps.storage_reader.open_snapshot(None).await?;
        let rows = snap
            .read_stats_meta_since(last_version, filter_ids.as_deref())
            .await?;

        let mut tbl_to_update_or_delete =
            new_cache_of_batch_update(BATCH_SIZE_OF_UPDATE_BATCH, |to_update, to_delete| {
                self.update_stats_cache(CacheUpdate {
                    updated: to_update,
                    deleted: to_delete,
                    options: UpdateOptions {
                        skip_move_forward: skip_move_forward_stats_cache,
                    },
                });
            });

        let lease = deps.lease_getter.lease();
        for row in rows {
            let version = row.version;
            let physical_id = row.table_id;
            let modify_count = row.modify_count;
            let count = row.count;
            let snapshot = row.snapshot;
            let latest_hist_update_version = row.last_stats_histograms_version.unwrap_or(0);

            let Some(table_ref) = deps
                .table_info_getter
                .table_info_by_id(is, physical_id)
                .await
            else {
                tidb_base::log_debug!(
                    "unknown physical ID in stats meta table, maybe it has been dropped",
                    "category" => "stats",
                    "ID" => physical_id
                );
                tbl_to_update_or_delete.add_to_delete(physical_id);
                continue;
            };
            let table_info: &TableInfo = table_ref.meta().as_ref();

            let old_tbl = self.get(physical_id);
            if let Some(ref old) = old_tbl
                && old.version >= version
                && table_info.update_ts == old.tbl_info_update_ts
            {
                continue;
            }

            let mut need_load_col_and_idx_stats = true;
            let mut tbl_opt: Option<Table> = None;

            // If column/index stats have not been updated, reuse the old table stats via ShallowCopy.
            if let Some(ref old) = old_tbl
                && latest_hist_update_version > 0
                && old.last_stats_hist_version >= latest_hist_update_version
            {
                tbl_opt = Some(old.shallow_copy());
                need_load_col_and_idx_stats = false;
            }

            if need_load_col_and_idx_stats {
                match table_stats_from_storage_with_snap(
                    snap.as_ref(),
                    table_info,
                    physical_id,
                    false,
                    0,
                    lease,
                    old_tbl.as_deref(),
                )
                .await
                {
                    Err(err) => {
                        tidb_base::log_error!(
                            "error occurred when read table stats",
                            "category" => "stats",
                            "table" => table_info.name.o.as_str(),
                            "error" => &err
                        );
                        continue;
                    }
                    Ok(None) => {
                        tbl_to_update_or_delete.add_to_delete(physical_id);
                        continue;
                    }
                    Ok(Some(loaded)) => {
                        tbl_opt = Some(loaded);
                    }
                }
            }

            let mut tbl = tbl_opt.expect("tbl_opt populated");
            tbl.version = version;
            tbl.last_stats_hist_version = latest_hist_update_version;
            tbl.realtime_count = count;
            tbl.modify_count = modify_count;
            tbl.tbl_info_update_ts = table_info.update_ts;
            if tbl.last_analyze_version == 0 && snapshot != 0 {
                tbl.last_analyze_version = snapshot;
            }
            tbl_to_update_or_delete.add_to_update(Arc::new(tbl));
        }

        tbl_to_update_or_delete.flush();
        let dur = start.elapsed();
        tidb_metrics::stats_delta_load_observe(dur.as_secs_f64());
        Ok(())
    }

    /// GetNextCheckVersionWithOffset gets the last version with offset.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.GetNextCheckVersionWithOffset L1
    pub fn get_next_check_version_with_offset(&self) -> u64 {
        let last_version = self.max_table_stats_version();
        let lease = self
            .deps
            .as_ref()
            .map(|d| d.lease_getter.lease())
            .unwrap_or(Duration::ZERO);
        let offset = duration_to_ts(lease * LEASE_OFFSET);
        last_version.saturating_sub(offset)
    }

    /// Replace replaces this cache with another `StatsCacheImpl`'s inner cache.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.Replace L1
    pub fn replace(&self, cache: &StatsCacheImpl) {
        self.replace_inner(cache.load());
    }

    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.replace L1
    pub fn replace_inner(&self, new_cache: Arc<StatsCache>) {
        let cost = new_cache.cost();
        let old = self.inner.swap(new_cache);
        old.close();
        metrics::set_cost(cost as f64);
    }

    /// UpdateStatsCache updates the cache with the new batch.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.UpdateStatsCache L1
    pub fn update_stats_cache(&self, cache_update: CacheUpdate) {
        let enable_quota = config::get_global_config()
            .performance
            .enable_stats_cache_mem_quota;
        if enable_quota {
            self.inner.load().update(
                &cache_update.updated,
                &cache_update.deleted,
                cache_update.options.skip_move_forward,
            );
        } else {
            let new_cache = self
                .inner
                .load()
                .copy_and_update(&cache_update.updated, &cache_update.deleted);
            self.replace_inner(new_cache);
        }
    }

    /// Close closes this cache.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.Close L1
    pub fn close(&self) {
        self.inner.load().close();
    }

    /// Clear clears this cache by creating an empty cache and replacing the old one.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.Clear L1
    pub fn clear(&self) {
        match new_stats_cache() {
            Ok(cache) => self.replace_inner(cache),
            Err(err) => {
                tidb_base::log_warn!(
                    "create stats cache failed",
                    "category" => "stats",
                    "error" => &err
                );
            }
        }
    }

    /// MemConsumed returns its memory usage.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.MemConsumed L1
    pub fn mem_consumed(&self) -> i64 {
        self.inner.load().cost()
    }

    /// Get returns the specified table's immutable stats snapshot.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.Get L1
    pub fn get(&self, table_id: i64) -> Option<Arc<Table>> {
        self.inner.load().get(table_id)
    }

    /// Put puts this table stats into the cache.
    ///
    /// If a concurrent `replace_inner` / `clear` swaps out and closes the snapshot loaded at
    /// entry before the write completes, retries on the newly installed `StatsCache`. Stops
    /// immediately if the active `StatsCache` itself has been closed (`StatsCacheImpl::close`),
    /// preventing the `#1400` infinite-retry livelock.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.Put L2 (retries on replacement cache when racing with replace_inner/clear; exits immediately on close, #1400)
    pub fn put(&self, id: i64, t: Arc<Table>) {
        self.put_with_first_load_hook(id, t, || {});
    }

    // glue: shared Put implementation with zero-cost monomorphized hook for deterministic #1400 race testing
    fn put_with_first_load_hook(&self, id: i64, t: Arc<Table>, on_first_load: impl FnOnce()) {
        let mut current = self.inner.load_full();
        on_first_load();
        loop {
            if current.try_put_inner(id, Arc::clone(&t)) {
                return;
            }
            let latest = self.inner.load_full();
            if Arc::ptr_eq(&current, &latest) {
                return;
            }
            current = latest;
        }
    }

    /// TriggerEvict triggers the cache to evict some items.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.TriggerEvict L1
    pub fn trigger_evict(&self) {
        self.inner.load().trigger_evict();
    }

    /// WaitForAsyncUpdates blocks until buffered asynchronous cache writes are visible.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.WaitForAsyncUpdates L1
    pub fn wait_for_async_updates(&self) {
        self.inner.load().wait_for_async_updates();
    }

    /// MaxTableStatsVersion returns the version of the current cache.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.MaxTableStatsVersion L1
    pub fn max_table_stats_version(&self) -> u64 {
        self.inner.load().version()
    }

    /// Values returns all values in this cache.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.Values L1
    pub fn values(&self) -> Vec<Arc<Table>> {
        self.inner.load().values()
    }

    /// Len returns the length of this cache.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.Len L1
    pub fn len(&self) -> usize {
        self.inner.load().len()
    }

    // glue: clippy len_without_is_empty companion
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// SetStatsCacheCapacity sets the cache's capacity.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.SetStatsCacheCapacity L1
    pub fn set_stats_cache_capacity(&self, c: i64) {
        self.load().set_capacity(c);
    }

    /// UpdateStatsHealthyMetrics refreshes `handle_metrics::StatsHealthyGauges`.
    // go: pkg/statistics/handle/cache/statscache.go StatsCacheImpl.UpdateStatsHealthyMetrics L1
    pub fn update_stats_healthy_metrics(&self) {
        let mut buckets = [0i64; handle_metrics::StatsHealthyBucketCount];
        for tbl in self.load().values() {
            buckets[handle_metrics::StatsHealthyBucketTotal] += 1;

            if tbl.pseudo {
                buckets[handle_metrics::StatsHealthyBucketPseudo] += 1;
                continue;
            }
            if !Table::meet_auto_analyze_min_cnt(Some(tbl.as_ref())) && !tbl.is_analyzed() {
                buckets[handle_metrics::StatsHealthyBucketUnneededAnalyze] += 1;
                continue;
            }
            let (healthy, ok) = Table::get_stats_healthy(Some(tbl.as_ref()));
            if !ok {
                continue;
            }
            buckets[stats_healthy_bucket_index(healthy)] += 1;
        }
        for (idx, &count) in buckets.iter().enumerate() {
            handle_metrics::set_stats_healthy_gauge(idx, count as f64);
        }
    }
}

// go: pkg/statistics/handle/cache/statscache.go statsHealthyBucketIndex L1
pub fn stats_healthy_bucket_index(healthy: i64) -> usize {
    debug_assert!(
        (0..=100).contains(&healthy),
        "healthy value out of range: {healthy}"
    );
    for cfg in &handle_metrics::HealthyBucketConfigs {
        if cfg.upper_bound <= 0 {
            continue;
        }
        if healthy < cfg.upper_bound {
            return cfg.index;
        }
    }
    handle_metrics::StatsHealthyBucket100To100
}

#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "test code: bounded timeout wait on worker thread completion"
)]
mod put_replace_race_tests {
    use super::*;
    use std::sync::{Barrier, mpsc};

    fn make_table(physical_id: i64, version: u64) -> Arc<Table> {
        let mut t = Table {
            version,
            ..Default::default()
        };
        t.physical_id = physical_id;
        Arc::new(t)
    }

    /// Deterministic regression test for `#1400`: pauses `StatsCacheImpl::put` right after
    /// loading the old `StatsCache`, runs `replace_inner` (which swaps and closes the old LFU
    /// cache), and resumes `put`. Verifies `put` completes promptly without livelocking and
    /// writes the entry into the replacement cache.
    #[test]
    fn put_racing_with_replace_inner_retries_on_new_cache_without_hanging() {
        let cache = new_stats_cache_impl_with_inner(
            new_lfu_stats_cache(5_000_000).expect("initial LFU"),
            None,
        );
        let loaded_old = Arc::new(Barrier::new(2));
        let replaced_and_closed = Arc::new(Barrier::new(2));
        let (done_tx, done_rx) = mpsc::channel();

        let c_put = Arc::clone(&cache);
        let b1 = Arc::clone(&loaded_old);
        let b2 = Arc::clone(&replaced_and_closed);
        let handle = std::thread::spawn(move || {
            c_put.put_with_first_load_hook(42, make_table(42, 777), move || {
                b1.wait();
                b2.wait();
            });
            let _ = done_tx.send(());
        });

        // Wait until writer holds the old StatsCache, then swap and close it.
        loaded_old.wait();
        let replacement = new_lfu_stats_cache(5_000_000).expect("replacement LFU");
        cache.replace_inner(replacement);
        replaced_and_closed.wait();

        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("StatsCacheImpl::put hung after replace_inner closed the old LFU cache");
        handle.join().expect("put worker panicked");

        let got = cache
            .get(42)
            .expect("table 42 should be written into the replacement cache");
        assert_eq!(got.version, 777);
        assert_eq!(cache.max_table_stats_version(), 777);
        cache.close();
    }

    /// Deterministic regression test for `#1400`: calling `put` on a permanently closed
    /// `StatsCache` or `StatsCacheImpl` must return immediately instead of spinning forever.
    #[test]
    fn put_on_closed_stats_cache_returns_immediately() {
        let sc = new_lfu_stats_cache(5_000_000).expect("LFU");
        sc.close();
        let (tx1, rx1) = mpsc::channel();
        let sc_clone = Arc::clone(&sc);
        let h1 = std::thread::spawn(move || {
            sc_clone.put(1, make_table(1, 10));
            let _ = tx1.send(());
        });
        rx1.recv_timeout(Duration::from_secs(2))
            .expect("StatsCache::put hung on a closed LFU cache");
        h1.join().expect("worker 1 panicked");
        assert!(sc.get(1).is_none());

        let impl_cache =
            new_stats_cache_impl_with_inner(new_lfu_stats_cache(5_000_000).expect("LFU"), None);
        impl_cache.close();
        let (tx2, rx2) = mpsc::channel();
        let impl_clone = Arc::clone(&impl_cache);
        let h2 = std::thread::spawn(move || {
            impl_clone.put(2, make_table(2, 20));
            let _ = tx2.send(());
        });
        rx2.recv_timeout(Duration::from_secs(2))
            .expect("StatsCacheImpl::put hung after close()");
        h2.join().expect("worker 2 panicked");
        assert!(impl_cache.get(2).is_none());
    }
}
