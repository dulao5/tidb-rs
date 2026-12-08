//! go-file: pkg/executor/internal/applycache/apply_cache.go
//!
//! Thread-safe LRU cache used by serial and parallel Apply executors (`NestedLoopApplyExec`,
//! `ParallelNestedLoopApplyExec`) to memoize inner subquery result lists keyed by encoded
//! outer correlated column values (block D12.0 / D12.10).
//!
//! Mapping:
//! - Go's `applyCacheKey` (`[]byte`) is [`ApplyCacheKey`], implementing
//!   `tidb_sessionctx::kvcache::Key`.
//! - Cached values are `Arc<List>` so serial and parallel Apply workers can share and
//!   iterate cached inner result lists without copying or mutating them.
//! - Go's `syncutil.Mutex` is `parking_lot::Mutex` holding the `SimpleLRUCache`; `set`
//!   holds the lock across eviction, duplicate-key replacement, and insertion so concurrent
//!   Apply workers cannot race on capacity checks or leak memory-tracker accounting.
//! - Memory tracker `Consume` returns `Result<(), Error>` (N3 §3.4) rather than panicking.

use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_chunk::list::List;
use tidb_memory::tracker::{LabelForApplyCache, Tracker, new_tracker};
use tidb_sessionctx::kvcache::{Key, SimpleLRUCache, new_simple_lru_cache};

/// ApplyCache is used in the apply executor. When we get the same value of the outer row.
/// We fetch the inner rows in the cache not to fetch them in the inner executor.
pub struct ApplyCache {
    /// `cache.get` / `cache.put` are not thread-safe, so protected by the mutex.
    cache: Mutex<SimpleLRUCache<ApplyCacheKey, Arc<List>>>,
    /// Track memory usage.
    mem_tracker: Arc<Tracker>,
    mem_capacity: i64,
}

/// Key type for [`ApplyCache`] (encoded outer correlated column values).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApplyCacheKey(pub Vec<u8>);

impl Key for ApplyCacheKey {
    // go: applyCacheKey.Hash L1
    fn hash(&self) -> Vec<u8> {
        self.0.clone()
    }
}

// go: applyCacheKVMem L1
pub(crate) fn apply_cache_kv_mem(key: &[u8], value: &List) -> i64 {
    key.len() as i64 + value.get_mem_tracker().bytes_consumed()
}

/// NewApplyCache creates a new ApplyCache.
///
/// Go takes `sessionctx.Context` and reads `MemQuotaApplyCache`; under N2 the frozen
/// quota is passed directly (`M-CTX`).
// go: NewApplyCache L2 (takes frozen mem_quota_apply_cache instead of sessionctx.Context [M-CTX])
pub fn new_apply_cache(mem_quota_apply_cache: i64) -> Result<ApplyCache, Error> {
    // Since ApplyCache controls the memory usage by itself, set the capacity of
    // the underlying LRUCache to max to close its memory control.
    let cache = new_simple_lru_cache(usize::MAX, 0.1, 0);
    Ok(ApplyCache {
        cache: Mutex::new(cache),
        mem_capacity: mem_quota_apply_cache,
        mem_tracker: new_tracker(LabelForApplyCache, -1),
    })
}

impl ApplyCache {
    // go: ApplyCache.get L1
    fn get_inner(&self, key: &ApplyCacheKey) -> Option<Arc<List>> {
        let mut cache = self.cache.lock();
        cache.get(key).map(Arc::clone)
    }

    // go: ApplyCache.put L2 (caller holds cache mutex so eviction + put are atomic [M-LOCK])
    fn put_locked(
        cache: &mut SimpleLRUCache<ApplyCacheKey, Arc<List>>,
        key: ApplyCacheKey,
        value: Arc<List>,
    ) {
        cache.put(key, value);
    }

    // go: ApplyCache.removeOldest L2 (caller holds cache mutex so eviction + put are atomic [M-LOCK])
    fn remove_oldest_locked(
        cache: &mut SimpleLRUCache<ApplyCacheKey, Arc<List>>,
    ) -> Option<(ApplyCacheKey, Arc<List>)> {
        cache.remove_oldest()
    }

    /// Get gets a cache item according to cache key. It's thread-safe.
    // go: ApplyCache.Get L1
    pub fn get(&self, key: &[u8]) -> Result<Option<Arc<List>>, Error> {
        let k = ApplyCacheKey(key.to_vec());
        Ok(self.get_inner(&k))
    }

    /// Set inserts an item to the cache. It's thread-safe.
    ///
    /// Holds the lock across eviction, duplicate-key replacement, and insertion so concurrent
    /// parallel Apply workers cannot race on capacity checks or double-count memory.
    // go: ApplyCache.Set L2 (single lock hold across eviction + duplicate-key refund + put; Consume returns Result [M-MEM, M-LOCK])
    pub fn set(&self, key: Vec<u8>, value: Arc<List>) -> Result<bool, Error> {
        let mem = apply_cache_kv_mem(&key, &value);
        if mem > self.mem_capacity {
            // ignore this kv pair if its size is too large
            return Ok(false);
        }
        let k = ApplyCacheKey(key);
        let mut cache = self.cache.lock();
        // If two parallel workers raced on the same key, refund the replaced entry's memory
        // before enforcing capacity so mem_tracker stays exact.
        if let Some(old_val) = cache.get(&k).map(Arc::clone) {
            let old_mem = apply_cache_kv_mem(&k.0, &old_val);
            cache.delete(&k);
            let _ = self.mem_tracker.consume(-old_mem);
        }
        while mem + self.mem_tracker.bytes_consumed() > self.mem_capacity {
            let Some((evicted_key, evicted_value)) = Self::remove_oldest_locked(&mut cache) else {
                return Ok(false);
            };
            let _ = self
                .mem_tracker
                .consume(-apply_cache_kv_mem(&evicted_key.0, &evicted_value));
        }
        self.mem_tracker.consume(mem)?;
        Self::put_locked(&mut cache, k, value);
        Ok(true)
    }

    /// GetMemTracker returns the memory tracker of this apply cache.
    // go: ApplyCache.GetMemTracker L1
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }
}
