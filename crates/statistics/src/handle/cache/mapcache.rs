//! go-file: pkg/statistics/handle/cache/internal/mapcache/map_cache.go
//!
//! Map-backed statistics cache used when `EnableStatsCacheMemQuota` is disabled (COW mode).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use crate::table::Table;

use super::StatsCacheInner;

struct CacheItem {
    value: Arc<Table>,
    key: i64,
    cost: i64,
}

impl CacheItem {
    // go: cacheItem.copy L1
    fn copy(&self) -> Self {
        Self {
            key: self.key,
            value: Arc::clone(&self.value),
            cost: self.cost,
        }
    }
}

struct MapCacheState {
    tables: HashMap<i64, CacheItem>,
    mem_usage: i64,
}

/// MapCache is a cache based on map.
pub struct MapCache {
    state: RwLock<MapCacheState>, // N13-allow: cache container lock; stored values are immutable Arc<Table>
}

/// NewMapCache creates a new map cache.
// go: NewMapCache L1
pub fn new_map_cache() -> MapCache {
    let initial = MapCacheState {
        tables: HashMap::new(),
        mem_usage: 0,
    };
    MapCache {
        state: RwLock::new(initial), // N13-allow: cache container lock constructor
    }
}

impl Default for MapCache {
    // glue: Default impl for MapCache
    fn default() -> Self {
        new_map_cache()
    }
}

impl StatsCacheInner for MapCache {
    // go: MapCache.Get L1
    fn get(&self, k: i64) -> Option<Arc<Table>> {
        let state = self.state.read().expect("MapCache lock poisoned");
        state.tables.get(&k).map(|item| Arc::clone(&item.value))
    }

    // go: MapCache.Put L1
    fn put(&self, k: i64, v: Arc<Table>) -> bool {
        let mut state = self.state.write().expect("MapCache lock poisoned");
        let new_cost = v.memory_usage().total_mem_usage;
        if let Some(item) = state.tables.get_mut(&k) {
            let old_cost = item.cost;
            item.value = v;
            item.cost = new_cost;
            state.mem_usage += new_cost - old_cost;
            return true;
        }
        state.tables.insert(
            k,
            CacheItem {
                key: k,
                value: v,
                cost: new_cost,
            },
        );
        state.mem_usage += new_cost;
        true
    }

    // go: MapCache.Del L1
    fn del(&self, k: i64) {
        let mut state = self.state.write().expect("MapCache lock poisoned");
        if let Some(item) = state.tables.remove(&k) {
            state.mem_usage -= item.cost;
        }
    }

    // go: MapCache.Cost L1
    fn cost(&self) -> i64 {
        let state = self.state.read().expect("MapCache lock poisoned");
        state.mem_usage
    }

    // go: MapCache.Keys L1
    fn keys(&self) -> Vec<i64> {
        let state = self.state.read().expect("MapCache lock poisoned");
        state.tables.keys().copied().collect()
    }

    // go: MapCache.Values L1
    fn values(&self) -> Vec<Arc<Table>> {
        let state = self.state.read().expect("MapCache lock poisoned");
        state
            .tables
            .values()
            .map(|v| Arc::clone(&v.value))
            .collect()
    }

    // go: MapCache.Len L1
    fn len(&self) -> usize {
        let state = self.state.read().expect("MapCache lock poisoned");
        state.tables.len()
    }

    // go: MapCache.Copy L1
    fn copy_inner(&self) -> Arc<dyn StatsCacheInner> {
        let state = self.state.read().expect("MapCache lock poisoned");
        let mut tables = HashMap::with_capacity(state.tables.len());
        for (&k, v) in &state.tables {
            tables.insert(k, v.copy());
        }
        let copied = MapCacheState {
            tables,
            mem_usage: state.mem_usage,
        };
        Arc::new(MapCache {
            state: RwLock::new(copied), // N13-allow: COW cache copy lock constructor
        })
    }

    // go: MapCache.SetCapacity L1
    fn set_capacity(&self, _capacity: i64) {}

    // go: MapCache.Close L1
    fn close(&self) {}

    // go: MapCache.TriggerEvict L1
    fn trigger_evict(&self) {}

    // go: MapCache.WaitForAsyncUpdates L1
    fn wait_for_async_updates(&self) {}
}
