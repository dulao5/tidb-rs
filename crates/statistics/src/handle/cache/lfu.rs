//! go-file: pkg/statistics/handle/cache/internal/lfu/key_set.go
//! go-file: pkg/statistics/handle/cache/internal/lfu/key_set_shard.go
//! go-file: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go
//!
//! Capacity-bounded LFU statistics cache with 256-shard evicted-skeleton secondary map.
//! Enforces N13 immutability: eviction copies the `Table` before calling `drop_evicted()`.

use std::cell::Cell;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once, RwLock};

use arc_swap::ArcSwapOption;
use tidb_base::Error;
use tidb_base::panic_guard::{catch_unwind_capture, panic_payload_log_value};

use crate::table::Table;

use super::{StatsCacheInner, metrics};

const KEY_SET_CNT: usize = 256;
const COUNTER_STRIPES: usize = 32;
/// Number of independent wait-free read snapshot shards (power of 2).
/// A write invalidates and later rebuilds only its single shard, keeping 63/64 of the cache
/// wait-free and bounding per-rebuild work by `1/SNAP_SHARDS` of the table count.
const SNAP_SHARDS: usize = 64;
/// Minimum consecutive reads on a shard after a write before publishing its wait-free snapshot.
/// Actual rebuild threshold is `max(SNAP_BUILD_THRESHOLD, shard.len())` so churning workloads
/// amortize rebuild work to O(1) per read and never pay O(N) per write.
const SNAP_BUILD_THRESHOLD: u64 = 2;
/// Cap on per-shard entry count for publishing a cloned read snapshot (`64 * 4_096 = 262_144` total).
const SNAP_MAX_SHARD_ENTRIES: usize = 4_096;
/// Entries below this hit count always update `touch_seq`/`freq`/`last_touch` exactly
/// (preserving deterministic single-thread eviction order); hotter entries sample 1 in 64.
const HOT_FREQ_THRESHOLD: u64 = 16;
const HOT_SAMPLE_MASK: u32 = 63;

#[inline]
fn snap_shard(tid: i64) -> usize {
    // Fibonacci hash spreads sequential table IDs uniformly across all 64 shards.
    ((tid as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize
}

static NEXT_STRIPE: AtomicUsize = AtomicUsize::new(0); // N13-allow: round-robin thread stripe allocator for cache counters

thread_local! { // N13-allow: per-thread stripe index and sampling tick for LFU read-path counters
    static THREAD_STRIPE: usize = NEXT_STRIPE.fetch_add(1, Ordering::Relaxed) & (COUNTER_STRIPES - 1);
    static HOT_SAMPLE_TICK: Cell<u32> = const { Cell::new(0) }; // N13-allow: per-thread sampling counter, never touches shared metadata
}

#[inline]
fn current_stripe() -> usize {
    THREAD_STRIPE.try_with(|&idx| idx).unwrap_or(0)
}

#[inline]
fn should_sample_hot_touch() -> bool {
    HOT_SAMPLE_TICK
        .try_with(|tick| {
            let next = tick.get().wrapping_add(1);
            tick.set(next);
            (next & HOT_SAMPLE_MASK) == 0
        })
        .unwrap_or(true)
}

#[repr(align(128))]
struct PaddedAtomicU64(AtomicU64); // N13-allow: cache-line padded LFU counter stripe

struct StripedCounter {
    stripes: Box<[PaddedAtomicU64; COUNTER_STRIPES]>,
}

impl StripedCounter {
    fn new() -> Self {
        Self {
            stripes: Box::new(std::array::from_fn(|_| {
                PaddedAtomicU64(AtomicU64::new(0)) // N13-allow: counter stripe atomic constructor
            })),
        }
    }

    #[inline]
    fn inc(&self) {
        self.stripes[current_stripe()]
            .0
            .fetch_add(1, Ordering::Relaxed);
    }

    fn get(&self) -> u64 {
        self.stripes
            .iter()
            .map(|s| s.0.load(Ordering::Relaxed))
            .sum()
    }
}

type PrimaryReadSnap = HashMap<i64, Arc<PrimaryEntry>>;

struct KeySet {
    /// Value is `(table, tracked_cost)`: the cost recorded when the entry was stored, so every cost
    /// delta is derived from an atomic state transition of this map instead of re-measuring.
    set: RwLock<HashMap<i64, (Arc<Table>, i64)>>, // N13-allow: cache shard lock; values are immutable Arc<Table>
}

impl KeySet {
    // glue: initialize empty KeySet shard
    fn new() -> Self {
        Self {
            set: RwLock::new(HashMap::new()), // N13-allow: cache shard lock constructor
        }
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set.go keySet.Remove L1
    fn remove(&self, key: i64) -> i64 {
        let mut cost = 0i64;
        let mut guard = self.set.write().expect("keySet lock poisoned");
        if let Some((_, tracked)) = guard.remove(&key) {
            cost = tracked;
        }
        cost
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set.go keySet.Keys L1
    fn keys(&self) -> Vec<i64> {
        let guard = self.set.read().expect("keySet lock poisoned");
        guard.keys().copied().collect()
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set.go keySet.Len L1
    fn len(&self) -> usize {
        let guard = self.set.read().expect("keySet lock poisoned");
        guard.len()
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set.go keySet.AddKeyValue L1
    // Returns the tracked cost of the entry that was replaced (0 if none).
    fn add_key_value(&self, key: i64, value: Arc<Table>, cost: i64) -> i64 {
        let mut guard = self.set.write().expect("keySet lock poisoned");
        guard.insert(key, (value, cost)).map_or(0, |(_, c)| c)
    }

    // glue: replace the entry only if it still holds exactly `expected`; returns the replaced
    // tracked cost. Used by eviction so a concurrent put/del of the same key is never overwritten.
    fn replace_if_same(
        &self,
        key: i64,
        expected: &Arc<Table>,
        value: Arc<Table>,
        cost: i64,
    ) -> Option<i64> {
        let mut guard = self.set.write().expect("keySet lock poisoned");
        match guard.get_mut(&key) {
            Some(entry) if Arc::ptr_eq(&entry.0, expected) => {
                let old = entry.1;
                *entry = (value, cost);
                Some(old)
            }
            _ => None,
        }
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set.go keySet.Get L1
    fn get(&self, key: i64) -> Option<Arc<Table>> {
        let guard = self.set.read().expect("keySet lock poisoned");
        guard.get(&key).map(|(t, _)| Arc::clone(t))
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set.go keySet.Clear L1
    fn clear(&self) {
        let mut guard = self.set.write().expect("keySet lock poisoned");
        *guard = HashMap::new();
    }
}

struct KeySetShard {
    result_key_set: [KeySet; KEY_SET_CNT],
}

// go: pkg/statistics/handle/cache/internal/lfu/key_set_shard.go newKeySetShard L1
fn new_key_set_shard() -> KeySetShard {
    KeySetShard {
        result_key_set: std::array::from_fn(|_| KeySet::new()),
    }
}

impl KeySetShard {
    // glue: safe positive shard index for i64 table IDs
    fn shard_idx(key: i64) -> usize {
        key.rem_euclid(KEY_SET_CNT as i64) as usize
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set_shard.go keySetShard.Get L1
    fn get(&self, key: i64) -> Option<Arc<Table>> {
        self.result_key_set[Self::shard_idx(key)].get(key)
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set_shard.go keySetShard.AddKeyValue L1
    fn add_key_value(&self, key: i64, table: Arc<Table>, cost: i64) -> i64 {
        self.result_key_set[Self::shard_idx(key)].add_key_value(key, table, cost)
    }

    fn replace_if_same(
        &self,
        key: i64,
        expected: &Arc<Table>,
        value: Arc<Table>,
        cost: i64,
    ) -> Option<i64> {
        self.result_key_set[Self::shard_idx(key)].replace_if_same(key, expected, value, cost)
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set_shard.go keySetShard.Remove L1
    fn remove(&self, key: i64) -> i64 {
        self.result_key_set[Self::shard_idx(key)].remove(key)
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set_shard.go keySetShard.Keys L1
    fn keys(&self) -> Vec<i64> {
        let mut result = Vec::with_capacity(KEY_SET_CNT);
        for shard in &self.result_key_set {
            result.extend(shard.keys());
        }
        result
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set_shard.go keySetShard.Len L1
    fn len(&self) -> usize {
        let mut result = 0usize;
        for shard in &self.result_key_set {
            result += shard.len();
        }
        result
    }

    // go: pkg/statistics/handle/cache/internal/lfu/key_set_shard.go keySetShard.Clear L1
    fn clear(&self) {
        for shard in &self.result_key_set {
            shard.clear();
        }
    }
}

/// Metrics snapshot mirroring Go `ristretto.Metrics`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LfuMetrics {
    pub hits: u64,
    pub misses: u64,
    pub keys_added: u64,
    pub keys_updated: u64,
    pub keys_evicted: u64,
    pub cost_added: u64,
    pub cost_evicted: u64,
    pub sets_rejected: u64,
}

struct PrimaryEntry {
    value: Arc<Table>,
    cost: i64,
    freq: AtomicU64, // N13-allow: per-entry LFU hit counter updated on lock-free read path
    last_touch: AtomicU64, // N13-allow: per-entry access clock updated on lock-free read path
}

struct PrimaryCache {
    max_cost: i64,
    current_cost: i64,
    shards: Box<[HashMap<i64, Arc<PrimaryEntry>>; SNAP_SHARDS]>,
    reads_since_write: [u64; SNAP_SHARDS],
    keys_added: u64,
    keys_updated: u64,
    keys_evicted: u64,
    cost_added: u64,
    cost_evicted: u64,
    sets_rejected: u64,
}

struct LfuItem {
    key: i64,
    value: Option<Arc<Table>>,
}

/// Opaque in-flight eviction used only by tests.
#[cfg(feature = "test-util")]
#[doc(hidden)]
pub struct EvictionTicket(LfuItem);

/// LFU is a capacity-bounded LFU cache paired with a 256-shard secondary `KeySetShard`
/// holding evicted table skeletons (N13 immutable `Arc<Table>` snapshots).
pub struct Lfu {
    primary: Mutex<PrimaryCache>, // N13-allow: primary LFU write/eviction mutex; stored values are immutable Arc<Table>
    read_snaps: Box<[ArcSwapOption<PrimaryReadSnap>; SNAP_SHARDS]>, // N13-allow: sharded wait-free read-side snapshots of immutable Arc<PrimaryEntry>
    result_key_set: KeySetShard,
    cost: AtomicI64,      // N13-allow: tracked total memory cost counter
    closed: AtomicBool,   // N13-allow: cache lifecycle closed flag
    close_once: Once,     // N13-allow: idempotent Close guard
    touch_seq: AtomicU64, // N13-allow: monotonic access sequence counter
    hits: StripedCounter,
    misses: StripedCounter,
}

/// NewLFU creates a new LFU cache.
// go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go NewLFU L2 (pure-Rust synchronous LFU primary cache replacing dgraph-io/ristretto; same capacity/eviction/DropEvicted semantics without async admission lag)
pub fn new_lfu(total_mem_cost: i64) -> Result<Arc<Lfu>, Error> {
    let mut cost = adjust_mem_cost(total_mem_cost)?;
    if cfg!(test) && total_mem_cost == 0 {
        // In test, we set the cost to 5MB to avoid using too much memory.
        cost = 5_000_000;
    }
    metrics::set_capacity(cost as f64);
    let primary = PrimaryCache {
        max_cost: cost,
        current_cost: 0,
        shards: Box::new(std::array::from_fn(|_| HashMap::new())),
        reads_since_write: [0; SNAP_SHARDS],
        keys_added: 0,
        keys_updated: 0,
        keys_evicted: 0,
        cost_added: 0,
        cost_evicted: 0,
        sets_rejected: 0,
    };
    Ok(Arc::new(Lfu {
        primary: Mutex::new(primary), // N13-allow: primary LFU mutex constructor
        read_snaps: Box::new(std::array::from_fn(|_| {
            ArcSwapOption::empty() // N13-allow: wait-free read snapshot shard constructor
        })),
        result_key_set: new_key_set_shard(),
        cost: AtomicI64::new(0), // N13-allow: tracked cost atomic constructor
        closed: AtomicBool::new(false), // N13-allow: closed atomic constructor
        close_once: Once::new(), // N13-allow: Once constructor
        touch_seq: AtomicU64::new(0), // N13-allow: sequence atomic constructor
        hits: StripedCounter::new(),
        misses: StripedCounter::new(),
    }))
}

/// adjustMemCost adjusts the memory cost according to the total memory cost.
/// When the total memory cost is 0, the memory cost is set to 20% of the total memory.
// go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go adjustMemCost L1
pub fn adjust_mem_cost(total_mem_cost: i64) -> Result<i64, Error> {
    if total_mem_cost == 0 {
        let mem_total = tidb_memory::meminfo::mem_total()?;
        return Ok(((mem_total / 100) * 20) as i64);
    }
    Ok(total_mem_cost)
}

impl Lfu {
    #[inline]
    fn invalidate_shard(&self, guard: &mut PrimaryCache, shard: usize) {
        guard.reads_since_write[shard] = 0;
        if self.read_snaps[shard].load().is_some() {
            self.read_snaps[shard].store(None);
        }
    }

    fn invalidate_all_shards(&self, guard: &mut PrimaryCache) {
        for shard in 0..SNAP_SHARDS {
            self.invalidate_shard(guard, shard);
        }
    }

    #[inline]
    fn touch_entry(&self, entry: &PrimaryEntry) {
        if entry.freq.load(Ordering::Relaxed) < HOT_FREQ_THRESHOLD || should_sample_hot_touch() {
            let now = self
                .touch_seq
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1);
            entry.freq.fetch_add(1, Ordering::Relaxed);
            entry.last_touch.store(now, Ordering::Relaxed);
        }
    }

    // glue: select and remove lowest-frequency (tie-broken by oldest touch) entries until primary_cost <= max_cost
    fn evict_over_capacity(&self, protect_key: Option<i64>) -> Vec<LfuItem> {
        let mut evicted = Vec::new();
        let mut guard = self.primary.lock().expect("LFU primary lock poisoned");
        while guard.current_cost > guard.max_cost {
            let victim = guard
                .shards
                .iter()
                .flat_map(|m| m.iter())
                .filter(|&(&k, _)| Some(k) != protect_key)
                .min_by_key(|&(&k, e)| {
                    (
                        e.freq.load(Ordering::Relaxed),
                        e.last_touch.load(Ordering::Relaxed),
                        k,
                    )
                })
                .map(|(&k, _)| k);
            let Some(victim_key) = victim else {
                break;
            };
            let shard = snap_shard(victim_key);
            if let Some(entry) = guard.shards[shard].remove(&victim_key) {
                guard.current_cost -= entry.cost;
                guard.keys_evicted += 1;
                guard.cost_evicted += entry.cost.max(0) as u64;
                self.invalidate_shard(&mut guard, shard);
                evicted.push(LfuItem {
                    key: victim_key,
                    value: Some(Arc::clone(&entry.value)),
                });
            }
        }
        evicted
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.onReject L1
    fn on_reject(&self, item: LfuItem) {
        if let Err((payload, bt)) = catch_unwind_capture(AssertUnwindSafe(|| {
            self.drop_memory(&item);
            metrics::inc_reject();
        })) {
            let err_val = panic_payload_log_value(payload.as_ref());
            let stack_str = bt.unwrap_or_default();
            tidb_base::log_warn!(
                "panic in onReject",
                "error" => err_val,
                "stack" => stack_str.as_str()
            );
        }
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.onEvict L1
    fn on_evict(&self, item: LfuItem) {
        if let Err((payload, bt)) = catch_unwind_capture(AssertUnwindSafe(|| {
            self.drop_memory(&item);
            metrics::inc_evict();
        })) {
            let err_val = panic_payload_log_value(payload.as_ref());
            let stack_str = bt.unwrap_or_default();
            tidb_base::log_warn!(
                "panic in onEvict",
                "error" => err_val,
                "stack" => stack_str.as_str()
            );
        }
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.dropMemory L1
    fn drop_memory(&self, item: &LfuItem) {
        let Some(ref val) = item.value else {
            // Sometimes the same key may be passed to onEvict/onExit twice,
            // and in the second invocation the value is empty.
            return;
        };
        if self.closed.load(Ordering::SeqCst) {
            return;
        }
        // N13: copy before mutating; concurrent readers holding `val` see an untouched snapshot.
        let mut table = val.copy();
        table.drop_evicted();
        let after = table.memory_usage().total_tracking_mem_usage();
        // Swap in the skeleton only if the key still maps to the evicted table. If another thread
        // has put a newer table or deleted the key in the meantime, that operation already
        // accounted for the old entry, so we must neither overwrite it nor touch the cost.
        if let Some(old_cost) =
            self.result_key_set
                .replace_if_same(item.key, val, Arc::new(table), after)
        {
            self.add_cost(after - old_cost);
        }
        self.trigger_evict_inner();
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.triggerEvict L2 (synchronous eviction of lowest-frequency primary entries instead of ristretto fake-key injection)
    fn trigger_evict_inner(&self) {
        let max_cost = self
            .primary
            .lock()
            .expect("LFU primary lock poisoned")
            .max_cost;
        if self.cost() > max_cost {
            let evicted = self.evict_over_capacity(None);
            for item in evicted {
                let val = item.value.as_ref().map(Arc::clone);
                self.on_evict(item);
                self.on_exit(val);
            }
        }
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.onExit L1
    fn on_exit(&self, val: Option<Arc<Table>>) {
        if let Err((payload, bt)) = catch_unwind_capture(AssertUnwindSafe(|| {
            let Some(tbl) = val else {
                return;
            };
            if self.closed.load(Ordering::SeqCst) {
                return;
            }
            // Cost is derived from `result_key_set` transitions (put/del/drop_memory), so there
            // is nothing to subtract here; only re-check the capacity.
            let _ = tbl;
            self.trigger_evict_inner();
        })) {
            let err_val = panic_payload_log_value(payload.as_ref());
            let stack_str = bt.unwrap_or_default();
            tidb_base::log_warn!(
                "panic in onExit",
                "error" => err_val,
                "stack" => stack_str.as_str()
            );
        }
    }

    /// Test hook: take `key` out of primary as an eviction victim without finishing its
    /// eviction, so a test can interleave another operation before `finish_evict_for_test`.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    pub fn begin_evict_for_test(&self, key: i64) -> Option<EvictionTicket> {
        let shard = snap_shard(key);
        let mut guard = self.primary.lock().expect("LFU primary lock poisoned");
        let entry = guard.shards[shard].remove(&key)?;
        guard.current_cost -= entry.cost;
        guard.keys_evicted += 1;
        self.invalidate_shard(&mut guard, shard);
        Some(EvictionTicket(LfuItem {
            key,
            value: Some(Arc::clone(&entry.value)),
        }))
    }

    /// Test hook: ids present in primary whose key-set entry is not the same `Arc<Table>`.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    pub fn primary_key_set_mismatches_for_test(&self) -> Vec<i64> {
        let guard = self.primary.lock().expect("LFU primary lock poisoned");
        let mut bad = Vec::new();
        for shard in guard.shards.iter() {
            for (&k, e) in shard.iter() {
                match self.result_key_set.get(k) {
                    Some(t) if Arc::ptr_eq(&t, &e.value) => {}
                    _ => bad.push(k),
                }
            }
        }
        bad
    }

    /// Test hook: complete the eviction started by `begin_evict_for_test`.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    pub fn finish_evict_for_test(&self, ticket: EvictionTicket) {
        let item = ticket.0;
        let val = item.value.as_ref().map(Arc::clone);
        self.on_evict(item);
        self.on_exit(val);
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.metrics L2 (returns pure-Rust LfuMetrics snapshot instead of ristretto.Metrics)
    pub fn metrics(&self) -> LfuMetrics {
        let guard = self.primary.lock().expect("LFU primary lock poisoned");
        LfuMetrics {
            hits: self.hits.get(),
            misses: self.misses.get(),
            keys_added: guard.keys_added,
            keys_updated: guard.keys_updated,
            keys_evicted: guard.keys_evicted,
            cost_added: guard.cost_added,
            cost_evicted: guard.cost_evicted,
            sets_rejected: guard.sets_rejected,
        }
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.Clear L1
    pub fn clear(&self) {
        {
            let mut guard = self.primary.lock().expect("LFU primary lock poisoned");
            for shard in guard.shards.iter_mut() {
                shard.clear();
            }
            guard.current_cost = 0;
            self.invalidate_all_shards(&mut guard);
            // Under the primary lock so it is ordered with put/del's key-set + cost updates.
            self.result_key_set.clear();
            self.cost.store(0, Ordering::SeqCst);
            metrics::set_cost(0.0);
        }
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.addCost L1
    fn add_cost(&self, v: i64) {
        let newv = self.cost.fetch_add(v, Ordering::SeqCst) + v;
        metrics::set_cost(newv as f64);
    }
}

impl StatsCacheInner for Lfu {
    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.Get L1
    fn get(&self, tid: i64) -> Option<Arc<Table>> {
        // Wait-free fast path via per-shard published read snapshot (zero locks, zero shared
        // writes on the snapshot guard). Falls back to `primary` mutex only on a shard whose
        // snapshot was invalidated by a recent write.
        let shard = snap_shard(tid);
        let snap_guard = self.read_snaps[shard].load();
        if let Some(snap) = snap_guard.as_ref() {
            if let Some(entry) = snap.get(&tid) {
                self.touch_entry(entry);
                let val = Arc::clone(&entry.value);
                drop(snap_guard);
                self.hits.inc();
                return Some(val);
            }
            drop(snap_guard);
            self.misses.inc();
            return self.result_key_set.get(tid);
        }
        drop(snap_guard);

        let primary_hit = {
            let mut guard = self.primary.lock().expect("LFU primary lock poisoned");
            let hit = guard.shards[shard].get(&tid).map(|entry| {
                self.touch_entry(entry);
                Arc::clone(&entry.value)
            });
            let shard_len = guard.shards[shard].len();
            guard.reads_since_write[shard] = guard.reads_since_write[shard].saturating_add(1);
            let threshold = SNAP_BUILD_THRESHOLD.max(shard_len as u64);
            if guard.reads_since_write[shard] >= threshold
                && shard_len <= SNAP_MAX_SHARD_ENTRIES
                && self.read_snaps[shard].load().is_none()
            {
                self.read_snaps[shard].store(Some(Arc::new(guard.shards[shard].clone())));
            }
            hit
        };
        if primary_hit.is_some() {
            self.hits.inc();
            return primary_hit;
        }
        self.misses.inc();
        self.result_key_set.get(tid)
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.Put L2 (synchronous primary admission & eviction preserving Go resultKeySet + DropEvicted semantics)
    fn put(&self, tbl_id: i64, tbl: Arc<Table>) -> bool {
        if self.closed.load(Ordering::SeqCst) {
            return false;
        }
        let cost = tbl.memory_usage().total_tracking_mem_usage();

        let mut replaced_old = false;
        let mut rejected_item: Option<LfuItem> = None;

        {
            let shard = snap_shard(tbl_id);
            let mut guard = self.primary.lock().expect("LFU primary lock poisoned");
            // Lock order is always primary -> key-set shard. The key-set transition happens in
            // the same critical section as the primary write, so for one id every writer applies
            // both maps in the same order and they cannot diverge. The cost delta is the
            // transition of this key's tracked cost, decided under the key-set shard lock.
            let prev_cost = self
                .result_key_set
                .add_key_value(tbl_id, Arc::clone(&tbl), cost);
            self.add_cost(cost - prev_cost);
            let now = self
                .touch_seq
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1);

            if cost > guard.max_cost {
                // Too large to fit in primary cache: evict old entry if present and reject new item
                // so `onReject` calls `dropMemory` (copy + DropEvicted) into `resultKeySet`.
                if let Some(old) = guard.shards[shard].remove(&tbl_id) {
                    guard.current_cost -= old.cost;
                    replaced_old = true;
                }
                guard.sets_rejected += 1;
                rejected_item = Some(LfuItem {
                    key: tbl_id,
                    value: Some(tbl),
                });
            } else if let Some(existing) = guard.shards[shard].get(&tbl_id).cloned() {
                let old_cost = existing.cost;
                // A concurrent fast-path touch on `existing` racing with this copy may be lost;
                // harmless for sampled LFU ordering.
                let next_freq = existing.freq.load(Ordering::Relaxed).saturating_add(1);
                let replacement = Arc::new(PrimaryEntry {
                    value: tbl,
                    cost,
                    freq: AtomicU64::new(next_freq), // N13-allow: updated entry hit counter
                    last_touch: AtomicU64::new(now), // N13-allow: updated entry access clock
                });
                guard.shards[shard].insert(tbl_id, replacement);
                guard.current_cost += cost - old_cost;
                guard.keys_updated += 1;
                replaced_old = true;
            } else {
                guard.shards[shard].insert(
                    tbl_id,
                    Arc::new(PrimaryEntry {
                        value: tbl,
                        cost,
                        freq: AtomicU64::new(1), // N13-allow: initial entry hit counter
                        last_touch: AtomicU64::new(now), // N13-allow: initial entry access clock
                    }),
                );
                guard.current_cost += cost;
                guard.keys_added += 1;
                guard.cost_added += cost.max(0) as u64;
            }
            self.invalidate_shard(&mut guard, shard);
        }

        if replaced_old {
            self.trigger_evict_inner();
        }

        if let Some(item) = rejected_item {
            let val = item.value.as_ref().map(Arc::clone);
            self.on_reject(item);
            self.on_exit(val);
            return true;
        }

        let evicted = self.evict_over_capacity(Some(tbl_id));
        for item in evicted {
            let val = item.value.as_ref().map(Arc::clone);
            self.on_evict(item);
            self.on_exit(val);
        }
        true
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.Del L1
    fn del(&self, tbl_id: i64) {
        let (removed_primary, removed_key_set_cost) = {
            let shard = snap_shard(tbl_id);
            let mut guard = self.primary.lock().expect("LFU primary lock poisoned");
            // Same critical section as put (lock order primary -> key-set shard).
            let removed_key_set_cost = self.result_key_set.remove(tbl_id);
            let removed = guard.shards[shard].remove(&tbl_id).map(|e| {
                guard.current_cost -= e.cost;
                Arc::clone(&e.value)
            });
            if removed.is_some() {
                self.invalidate_shard(&mut guard, shard);
            }
            (removed, removed_key_set_cost)
        };
        // The tracked cost leaves together with the key-set entry (full table or skeleton).
        self.add_cost(-removed_key_set_cost);
        if let Some(old) = removed_primary {
            self.on_exit(Some(old));
        }
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.Cost L1
    fn cost(&self) -> i64 {
        self.cost.load(Ordering::SeqCst)
    }

    // glue: StatsCacheInner.Keys (implemented via resultKeySet.Keys)
    fn keys(&self) -> Vec<i64> {
        self.result_key_set.keys()
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.Values L1
    fn values(&self) -> Vec<Arc<Table>> {
        let keys = self.result_key_set.keys();
        let mut result = Vec::with_capacity(keys.len().max(16));
        for k in keys {
            if let Some(value) = self.result_key_set.get(k) {
                result.push(value);
            }
        }
        result
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.Len L1
    fn len(&self) -> usize {
        self.result_key_set.len()
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.Copy L2 (LFU is in-place; returns a shared handle copy)
    fn copy_inner(&self) -> Arc<dyn StatsCacheInner> {
        // LFU is never used in COW mode; if called, return a fresh snapshot of current entries.
        let max_cost = self
            .primary
            .lock()
            .expect("LFU primary lock poisoned")
            .max_cost;
        let cloned = new_lfu(max_cost).expect("copy_inner new_lfu");
        for tbl in self.values() {
            cloned.put(tbl.physical_id, tbl);
        }
        cloned
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.SetCapacity L1
    fn set_capacity(&self, max_cost: i64) {
        let cost = match adjust_mem_cost(max_cost) {
            Ok(c) => c,
            Err(err) => {
                tidb_base::log_warn!("adjustMemCost failed", "error" => &err);
                return;
            }
        };
        {
            let mut guard = self.primary.lock().expect("LFU primary lock poisoned");
            guard.max_cost = cost;
        }
        self.trigger_evict_inner();
        metrics::set_capacity(cost as f64);
        metrics::set_cost(self.cost() as f64);
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.WaitForAsyncUpdates L2 (writes are applied synchronously, no async buffer to drain)
    fn wait_for_async_updates(&self) {}

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.Close L1
    fn close(&self) {
        self.close_once.call_once(|| {
            self.closed.store(true, Ordering::SeqCst);
            self.clear();
        });
    }

    // glue: reports whether Close has permanently closed this LFU cache
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    // go: pkg/statistics/handle/cache/internal/lfu/lfu_cache.go LFU.TriggerEvict L1
    fn trigger_evict(&self) {
        self.trigger_evict_inner();
    }
}
