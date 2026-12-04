//! go-file: pkg/executor/join/concurrent_map.go
//!
//! The sharded map of hash join v1's hash table (spec `specs/D12.6-hash-join/spec.md` §4.4,
//! §4.8).
//!
//! - Go guards each shard with an `RWMutex` because the build goroutine inserts while nothing
//!   reads, and the probe workers read after all the writes (`Get` already skips the lock).
//!   Here the build task owns the map (`&mut` for `Insert`) and the probe tasks share it
//!   read-only after the build, so the shards have no lock (M-LOCK, L2).
//! - The values are entry references into the hash table's `entryStore` (Go `*entry`); the
//!   new entry's `Next` is set through the store (`Insert` takes it).
//! - The shard maps are allocated in the hash row container's `TrackedAlloc` (A1).

// Go identifiers for the constants (M-GONAME).
#![allow(non_upper_case_globals)]

use tidb_kv::hack::{MemAwareMap, new_mem_aware_map_in};
use tidb_memory::TrackedAlloc;

use super::hash_table_v1::{EntryRef, EntryStore};

/// ShardCount controls the shard maps within the concurrent map
pub const ShardCount: usize = 320;

/// A "thread" safe map of type string:Anything.
/// To avoid lock bottlenecks this map is dived to several (ShardCount) map shards.
#[derive(Debug)]
pub struct ConcurrentMap(Vec<ConcurrentMapShared>);

/// A "thread" safe string to anything map.
#[derive(Debug)]
pub struct ConcurrentMapShared {
    pub items: MemAwareMap<u64, EntryRef, TrackedAlloc>,
    // syncutil.RWMutex: not ported (module doc).
}

/// newConcurrentMap creates a new concurrent map.
///
/// The shards are allocated in `alloc` (A1). Go's `MockSeedForTest` under `intest` is not
/// ported (the Rust map's seed is per map and random, M-MAPORDER).
// go: newConcurrentMap L2 (shards in a TrackedAlloc, made by NewMemAwareMap(0), the same empty map; no test seed)
pub(crate) fn new_concurrent_map(alloc: &TrackedAlloc) -> ConcurrentMap {
    let mut m = Vec::with_capacity(ShardCount);
    for _ in 0..ShardCount {
        // `m[i].items.Init(make(map[uint64]*entry))`: an empty map without a size hint.
        m.push(ConcurrentMapShared {
            items: new_mem_aware_map_in(0, alloc.clone()),
        });
    }
    ConcurrentMap(m)
}

impl ConcurrentMap {
    /// The shards (Go ranges over the slice).
    // glue: M-SELF (Go's concurrentMap is a slice type)
    pub(crate) fn shards(&self) -> &[ConcurrentMapShared] {
        &self.0
    }

    /// getShard returns shard under given key
    // go: concurrentMap.getShard L1
    fn get_shard(&self, hash_key: u64) -> &ConcurrentMapShared {
        &self.0[(hash_key % ShardCount as u64) as usize]
    }

    // glue: getShard for the build (the map is written through &mut, module doc)
    fn get_shard_mut(&mut self, hash_key: u64) -> &mut ConcurrentMapShared {
        &mut self.0[(hash_key % ShardCount as u64) as usize]
    }

    /// Insert inserts a value in a shard safely
    // go: concurrentMap.Insert L2 (no shard lock; value.Next is set through the entry store, module doc)
    pub(crate) fn insert(&mut self, key: u64, value: EntryRef, store: &mut EntryStore) -> i64 {
        let mut mem_delta = 0;
        let shard = self.get_shard_mut(key);
        let old_value = shard.items.m.get(&key).copied().unwrap_or(EntryRef::NIL);
        store.entry_mut(value).next = old_value;
        mem_delta += shard.items.set(key, value);
        mem_delta
    }

    /// Get retrieves an element from map under given key.
    /// Note that in hash joins, reading proceeds after all writes, so we ignore RLock() here.
    /// Otherwise, we should use RLock() for concurrent reads and writes.
    // go: concurrentMap.Get L1
    pub(crate) fn get(&self, key: u64) -> (EntryRef, bool) {
        // Get shard
        let shard = self.get_shard(key);
        // Get item from shard.
        match shard.items.m.get(&key) {
            Some(&val) => (val, true),
            None => (EntryRef::NIL, false),
        }
    }

    /// IterCb iterates the map using a callback, cheapest way to read
    /// all elements in a map.
    ///
    /// Go's iteration order is random (M-MAPORDER); the only caller (`GetAllMatchedRows`)
    /// collects every entry.
    // go: concurrentMap.IterCb L2 (no shard lock, module doc)
    pub(crate) fn iter_cb(&self, f: &mut dyn FnMut(u64, EntryRef)) {
        for shard in &self.0 {
            for (&key, &value) in shard.items.m.iter() {
                f(key, value);
            }
        }
    }
}
