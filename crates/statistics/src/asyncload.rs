//! go-file: pkg/statistics/asyncload/async_load.go
//!
//! Sharded queue of columns and indexes whose histograms need to be loaded asynchronously
//! from storage (block D11.2).

use std::collections::HashMap;
use std::sync::{LazyLock, RwLock};

use tidb_model::{StatsLoadItem, TableItemID};

const SHARD_CNT: usize = 128;

/// AsyncLoadHistogramNeededItems stores the columns/indices whose Histograms need to be
/// loaded from physical kv layer.
/// Currently, we only load index/pk's Histogram from kv automatically. Columns' are loaded
/// by needs.
pub static AsyncLoadHistogramNeededItems: LazyLock<NeededStatsMap> =
    LazyLock::new(new_needed_stats_map);

struct NeededStatsInternalMap {
    /// The bool value indicates whether it is a full load or not.
    items: RwLock<HashMap<TableItemID, bool>>, // N13-allow: async load queue shard, not shared stats metadata
}

impl NeededStatsInternalMap {
    // glue: initialize empty shard map
    fn new() -> Self {
        Self {
            items: RwLock::new(HashMap::new()), // N13-allow: async load queue shard constructor
        }
    }

    // go: neededStatsInternalMap.AllItems L1
    fn all_items(&self) -> Vec<StatsLoadItem> {
        let guard = self.items.read().expect("neededStatsInternalMap poisoned");
        let mut keys = Vec::with_capacity(guard.len());
        for (key, &val) in guard.iter() {
            keys.push(StatsLoadItem {
                table_item_id: key.clone(),
                full_load: val,
            });
        }
        keys
    }

    // go: neededStatsInternalMap.Insert L1
    fn insert(&self, col: TableItemID, full_load: bool) {
        let mut guard = self.items.write().expect("neededStatsInternalMap poisoned");
        let cur = guard.get(&col).copied().unwrap_or(false);
        if cur {
            // If the existing one is full load. We don't need to update it.
            return;
        }
        guard.insert(col, full_load);
        // Otherwise, we could safely update it.
    }

    // go: neededStatsInternalMap.Delete L1
    fn delete(&self, col: &TableItemID) {
        let mut guard = self.items.write().expect("neededStatsInternalMap poisoned");
        guard.remove(col);
    }

    // go: neededStatsInternalMap.Length L1
    fn length(&self) -> usize {
        let guard = self.items.read().expect("neededStatsInternalMap poisoned");
        guard.len()
    }
}

/// Sharded map of pending asynchronous histogram load requests.
pub struct NeededStatsMap {
    items: [NeededStatsInternalMap; SHARD_CNT],
}

// go: getIdx L1
fn get_idx(tbl: &TableItemID) -> usize {
    let id = tbl.id.unsigned_abs();
    (id % (SHARD_CNT as u64)) as usize
}

// go: newNeededStatsMap L1
pub fn new_needed_stats_map() -> NeededStatsMap {
    NeededStatsMap {
        items: std::array::from_fn(|_| NeededStatsInternalMap::new()),
    }
}

impl NeededStatsMap {
    /// Returns all pending load items across all shards.
    // go: neededStatsMap.AllItems L1
    pub fn all_items(&self) -> Vec<StatsLoadItem> {
        let mut result = Vec::new();
        for shard in &self.items {
            result.extend(shard.all_items());
        }
        result
    }

    /// Inserts `col` into the async load queue with `full_load`.
    // go: neededStatsMap.Insert L1
    pub fn insert(&self, col: TableItemID, full_load: bool) {
        let idx = get_idx(&col);
        self.items[idx].insert(col, full_load);
    }

    /// Removes `col` from the async load queue.
    // go: neededStatsMap.Delete L1
    pub fn delete(&self, col: &TableItemID) {
        let idx = get_idx(col);
        self.items[idx].delete(col);
    }

    /// Returns the total number of pending items across all shards.
    // go: neededStatsMap.Length L1
    pub fn length(&self) -> usize {
        let mut result = 0usize;
        for shard in &self.items {
            result += shard.length();
        }
        result
    }

    /// Removes all pending items across all shards (helper for isolated tests).
    // glue: clear all shards in tests
    pub fn clear(&self) {
        for item in self.all_items() {
            self.delete(&item.table_item_id);
        }
    }
}

/// Convenience helper used by `column.rs` / `index.rs`:
/// `asyncload.AsyncLoadHistogramNeededItems.Insert(item, true)`.
// glue: crate-internal entry point for ColumnStatsIsInvalid / IndexStatsIsInvalid
pub(crate) fn insert_needed_item(item: TableItemID) {
    AsyncLoadHistogramNeededItems.insert(item, true);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn needed_stats_map_insert_upgrade_delete_and_negative_id() {
        let m = new_needed_stats_map();
        assert_eq!(m.length(), 0);
        assert!(m.all_items().is_empty());

        let item1 = TableItemID {
            table_id: 10,
            id: 1,
            is_index: false,
            is_sync_load_failed: false,
        };
        let item_neg = TableItemID {
            table_id: 10,
            id: -1,
            is_index: false,
            is_sync_load_failed: false,
        };

        m.insert(item1.clone(), false);
        assert_eq!(m.length(), 1);
        assert!(!m.all_items()[0].full_load);

        // Upgrade false -> true succeeds.
        m.insert(item1.clone(), true);
        assert!(m.all_items()[0].full_load);

        // Downgrade true -> false is ignored.
        m.insert(item1.clone(), false);
        assert!(m.all_items()[0].full_load);

        // Negative IDs (e.g. _tidb_rowid) hash safely.
        m.insert(item_neg.clone(), true);
        assert_eq!(m.length(), 2);

        m.delete(&item1);
        assert_eq!(m.length(), 1);
        m.delete(&item_neg);
        assert_eq!(m.length(), 0);
    }
}
