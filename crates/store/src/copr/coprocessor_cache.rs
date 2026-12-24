//! go-file: pkg/store/copr/coprocessor_cache.go
//!
//! The coprocessor cache (the coprocessor-cache part of the cache exception, A3; spec
//! `specs/exceptions/A3-copr-cache/spec.md`). What Go does is kept: the admission rules,
//! the key format, the value fields and the nil / error conditions of `newCoprCache`.
//! Go's ristretto cache is replaced (A3 spec §1.2, §3): the entries live in a sharded hash
//! map, each shard behind a `parking_lot::RwLock`; the data of an entry is a reference-counted
//! [`Bytes`], so a hit hands the response the cached bytes with one reference-count increment
//! instead of a copy. `Set` takes effect at once; when the total cost exceeds the capacity,
//! entries are evicted by sampling (the least recently used of 5 entries drawn uniformly
//! from the whole cache, A3 spec §3.3). `last_used` is written at most once per millisecond
//! per entry (A3 spec §3.2). Evicted and replaced values are dropped after the shard lock is
//! released. Go has one cache per process; [`process_copr_cache`] is that cache, built once
//! from the global config and shared by every coprocessor store (A3 spec §3.6).

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use arc_swap::ArcSwapOption;
use bytes::Bytes;
use parking_lot::RwLock;
use tidb_base::config::TikvCoprocessorCache;
use tidb_base::errors::Error;
use tidb_base::gostd::time::{Duration, MILLISECOND};
use tikv_client::proto::coprocessor;

/// coprCache is the coprocessor cache shared by all the workers of all the coprocessor stores
/// of the process.
// go-part: coprCache (the ristretto cache is a sharded map, A3 spec §3.2)
pub struct CoprCache {
    shards: Box<[CacheShard]>,
    shard_mask: u64,
    hasher: std::collections::hash_map::RandomState,
    /// ristretto's `MaxCost`.
    capacity: i64,
    /// The sum of the costs of the entries.
    tot_cost: AtomicI64,
    closed: AtomicBool,
    /// splitmix64 state of the eviction sampling.
    rng: AtomicU64,
    /// The origin of the monotonic `last_used` times.
    epoch: Instant,
    /// Go's `int(config.AdmissionMaxRanges)`.
    admission_max_ranges: i64,
    /// Go's `int(maxEntityInBytes)` (negative when the config is: nothing is admitted).
    admission_max_size: i64,
    /// `time.Duration` (nanoseconds).
    admission_min_process_time: Duration,
}

/// coprCacheValue is one cached coprocessor response.
///
/// `page_start` / `page_end` keep Go's difference between a nil and an empty slice: a
/// response with a paging range stores two non-nil (possibly empty) keys, and a hit restores
/// the range only when one of them is non-nil.
#[derive(Clone, Debug, Default)]
pub struct CoprCacheValue {
    pub key: Bytes,
    pub data: Bytes,
    pub time_stamp: u64,
    pub region_id: u64,
    pub region_data_version: u64,

    /// Used in coprocessor paging protocol
    pub page_start: Option<Vec<u8>>,
    pub page_end: Option<Vec<u8>>,
}

/// One cached response and its eviction metadata, shared between the authoritative [`Shard`]
/// and its wait-free [`ShardReadSnap`] so throttled `last_used` updates on lock-free reads
/// remain visible to eviction sampling (`rs-native-opt`, #658).
// glue: A3 spec §3.2 (a slot of a shard)
struct Slot {
    value: Arc<CoprCacheValue>,
    cost: i64,
    /// Monotonic nanoseconds of the last use.
    // interior: (b) eviction metadata of the shared cache, written by hits (throttled)
    last_used: AtomicU64,
}

/// Immutable per-shard read snapshot published lazily under `CacheShard::lock.read()` and
/// cleared in O(1) under `CacheShard::lock.write()` on every mutation (`rs-native-opt`, #658).
///
/// Snapshot publication allocates and populates `index` in `O(shard_len)` while holding
/// `CacheShard::lock.read()`, so a concurrent writer to the same shard waits for an in-progress
/// rebuild (the write-side latency trade-off for mutual exclusion between publish and clear).
struct ShardReadSnap {
    index: HashMap<Bytes, Arc<Slot>>,
}

/// One shard: key -> slot index, and the slots in an array for uniform sampling.
// glue: A3 spec §3.2
#[derive(Default)]
struct Shard {
    index: HashMap<Bytes, usize>,
    slots: Vec<Arc<Slot>>,
}

/// Cache-line padded shard container (`#[repr(align(128))]` covers ARM64/Apple Silicon and x86_64)
/// so adjacent shards never false-share on `lock`, `read_snap`, `reads_since_write`, or `len`.
#[repr(align(128))]
struct CacheShard {
    lock: RwLock<Shard>,
    read_snap: ArcSwapOption<ShardReadSnap>,
    reads_since_write: AtomicUsize,
    /// Entry count readable without `lock` for uniform eviction sampling (A3 spec §3.3);
    /// written under `lock.write()`.
    len: AtomicUsize,
}

impl Default for CacheShard {
    fn default() -> Self {
        Self {
            lock: RwLock::new(Shard::default()),
            read_snap: ArcSwapOption::from(None),
            reads_since_write: AtomicUsize::new(0),
            len: AtomicUsize::new(0),
        }
    }
}

/// `last_used` is written only when it moves by more than this (A3 spec §3.2).
const LAST_USED_GRANULARITY_NANOS: u64 = 1_000_000;

/// Minimum slow-path reads on a shard after a write before publishing a wait-free
/// [`ShardReadSnap`]. The effective threshold is `SNAP_BUILD_MIN_READS.max(shard_len)` so
/// amortized rebuild work per read is strictly O(1) even under continuous write churn (#658).
const SNAP_BUILD_MIN_READS: usize = 8;

/// The number of entries sampled for one eviction (ristretto's `lfuSample`).
const EVICTION_SAMPLES: usize = 5;

/// Uniform draws one sample tries before it falls back to a walk (A3 spec §3.3).
const SAMPLE_DRAWS: usize = 8;

/// The bytes an entry holds besides its key, data and paging keys: the value, the `Arc`
/// headers (`CoprCacheValue` + `Slot`), the slot and the index entry (A3 spec §3.4).
///
/// Note: the transient per-shard [`ShardReadSnap`] `HashMap` (~40–50 B per entry when
/// published) is not counted in `tot_cost`; it is small relative to cached coprocessor
/// payloads and is dropped on the next mutation to the shard.
const ENTRY_FIXED_BYTES: usize = std::mem::size_of::<CoprCacheValue>()
    + 4 * std::mem::size_of::<usize>()
    + std::mem::size_of::<Slot>()
    + std::mem::size_of::<(Bytes, usize)>();

// The cache is shared by every worker of a store.
const _: () = {
    // glue: compile-time check
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<CoprCache>();
};

impl fmt::Display for CoprCacheValue {
    // go: coprCacheValue.String L1
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{{ Ts = {}, RegionID = {}, RegionDataVersion = {}, len(Data) = {} }}",
            self.time_stamp,
            self.region_id,
            self.region_data_version,
            self.data.len()
        )
    }
}

impl CoprCacheValue {
    /// The cost of the entry in the cache: the bytes it holds (A3 spec §3.4; Go counts
    /// `unsafe.Sizeof(coprCacheValue{})` plus the slice lengths).
    // go: coprCacheValue.Len L2 (actual bytes held, A3 spec §3.4)
    #[allow(clippy::len_without_is_empty)] // Go's method set
    pub fn len(&self) -> usize {
        ENTRY_FIXED_BYTES
            + self.key.len()
            + self.data.len()
            + self.page_start.as_ref().map_or(0, Vec::len)
            + self.page_end.as_ref().map_or(0, Vec::len)
    }
}

/// The number of shards: a power of two, at least 64, four per CPU (A3 spec §3.2).
// glue: A3 spec §3.2
fn copr_cache_shard_count() -> usize {
    let cpus = std::thread::available_parallelism().map_or(8, |n| n.get());
    (cpus * 4).max(64).next_power_of_two()
}

/// newCoprCache builds the cache, `None` when the capacity is 0 (the cache is disabled).
// go: newCoprCache L2 (a sharded map instead of ristretto, A3 spec §3.2)
pub fn new_copr_cache(config: Option<&TikvCoprocessorCache>) -> Result<Option<CoprCache>, Error> {
    let Some(config) = config else {
        return Ok(None);
    };
    if config.capacity_mb == 0.0 {
        return Ok(None);
    }
    let capacity_in_bytes = (config.capacity_mb * 1024.0 * 1024.0) as i64;
    if capacity_in_bytes <= 0 {
        return Err(Error::plain("Capacity must be > 0 to enable the cache"));
    }
    let max_entity_in_bytes = (config.admission_max_result_mb * 1024.0 * 1024.0) as i64;
    if max_entity_in_bytes == 0 {
        return Err(Error::plain(
            "AdmissionMaxResultMB must be > 0 to enable the cache",
        ));
    }
    // `estimatedEntities` sizes ristretto's counters; the sharded map grows on demand.
    let n = copr_cache_shard_count();
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    Ok(Some(CoprCache {
        shards: (0..n).map(|_| CacheShard::default()).collect(),
        rng: AtomicU64::new(seed),
        shard_mask: (n - 1) as u64,
        hasher: std::collections::hash_map::RandomState::new(),
        capacity: capacity_in_bytes,
        tot_cost: AtomicI64::new(0),
        closed: AtomicBool::new(false),
        epoch: Instant::now(),
        admission_max_ranges: config.admission_max_ranges as i64,
        admission_max_size: max_entity_in_bytes,
        admission_min_process_time: (config.admission_min_process_ms as Duration)
            .wrapping_mul(MILLISECOND),
    }))
}

/// The process-wide coprocessor cache (Go has one: `copr.NewStore` is called once, with
/// `config.GetGlobalConfig().TiKVClient.CoprCache`). Built on first use from the global
/// config and shared by every coprocessor store; `Ok(None)` when the cache is disabled. A
/// config error is kept and returned to every caller (Go's `NewStore` error).
// glue: A3 spec §3.6 (one cache per process)
pub fn process_copr_cache() -> Result<Option<Arc<CoprCache>>, Error> {
    static CACHE: OnceLock<Result<Option<Arc<CoprCache>>, String>> = OnceLock::new();
    CACHE
        .get_or_init(|| {
            let config = tidb_base::config::get_global_config()
                .tikv_client
                .copr_cache
                .clone();
            new_copr_cache(Some(&config))
                .map(|c| c.map(Arc::new))
                .map_err(|e| e.to_string())
        })
        .clone()
        .map_err(Error::plain)
}

/// coprCacheBuildKey builds the cache key of a coprocessor request.
// go: coprCacheBuildKey L1
pub fn copr_cache_build_key(cop_req: &coprocessor::Request) -> Result<Vec<u8>, Error> {
    // Calculate amount of space to allocate
    if cop_req.tp > i64::from(u8::MAX) {
        return Err(Error::plain("Request Tp too big"));
    }
    if cop_req.data.len() > u32::MAX as usize {
        return Err(Error::plain("Cache data too big"));
    }
    let mut total_length = 1 + 4 + cop_req.data.len();
    for r in &cop_req.ranges {
        if r.start.len() > u16::MAX as usize {
            return Err(Error::plain("Cache start key too big"));
        }
        if r.end.len() > u16::MAX as usize {
            return Err(Error::plain("Cache end key too big"));
        }
        total_length += 2 + r.start.len() + 2 + r.end.len();
    }
    if cop_req.paging_size > 0 {
        total_length += 1;
    }

    let mut key = Vec::with_capacity(total_length);

    // 1 byte Tp
    key.push(cop_req.tp as u8);

    // 4 bytes Data len
    key.extend_from_slice(&(cop_req.data.len() as u32).to_le_bytes());

    // N bytes Data
    key.extend_from_slice(&cop_req.data);

    for r in &cop_req.ranges {
        // 2 bytes Key len
        key.extend_from_slice(&(r.start.len() as u16).to_le_bytes());

        // N bytes Key
        key.extend_from_slice(&r.start);

        // 2 bytes Key len
        key.extend_from_slice(&(r.end.len() as u16).to_le_bytes());

        // N bytes Key
        key.extend_from_slice(&r.end);
    }

    // 1 byte when use paging protocol
    if cop_req.paging_size > 0 {
        key.push(1);
    }

    Ok(key)
}

impl CoprCache {
    // glue: A3 spec §3.2 (shard of a key)
    fn shard_idx(&self, key: &[u8]) -> usize {
        use std::hash::BuildHasher;
        let h = self.hasher.hash_one(key);
        ((h >> 7) & self.shard_mask) as usize
    }

    // glue: A3 spec §3.2
    fn shard_of(&self, key: &[u8]) -> &CacheShard {
        &self.shards[self.shard_idx(key)]
    }

    // glue: A3 spec §3.2 (monotonic clock of last_used)
    fn now_nanos(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    #[inline]
    fn touch_slot(&self, slot: &Slot) {
        let now = self.now_nanos();
        if now.saturating_sub(slot.last_used.load(Ordering::Relaxed)) > LAST_USED_GRANULARITY_NANOS
        {
            slot.last_used.store(now, Ordering::Relaxed);
        }
    }

    /// Invalidates the shard's wait-free read snapshot in O(1) while the caller holds
    /// `shard.lock.write()`, returning any displaced snapshot to be dropped outside the lock.
    #[inline]
    fn invalidate_shard_snap_locked(shard: &CacheShard) -> Option<Arc<ShardReadSnap>> {
        shard.reads_since_write.store(0, Ordering::Relaxed);
        shard.read_snap.swap(None)
    }

    /// Get gets a cache item according to cache key.
    // go: coprCache.Get L2 (a shard lookup by the whole key, A3 spec §3.2)
    pub fn get(&self, key: &[u8]) -> Option<Arc<CoprCacheValue>> {
        if self.closed.load(Ordering::Relaxed) {
            return None;
        }
        let shard = self.shard_of(key);

        // Wait-free fast path (`rs-native-opt`, #658): borrow the per-shard snapshot via
        // `ArcSwap::load()` guard (zero lock, zero refcount write on the snapshot). Because
        // every mutation clears `read_snap` under `shard.lock.write()`, both hits and misses
        // against a published snapshot are authoritative; `HashMap<Bytes, _>` already enforces
        // full byte-slice equality so no post-lookup key comparison is needed.
        {
            let snap_guard = shard.read_snap.load();
            if let Some(snap) = snap_guard.as_deref() {
                let slot = snap.index.get(key)?;
                self.touch_slot(slot);
                return Some(Arc::clone(&slot.value));
            }
        }

        // Slow path: acquire the shard read lock and lazily publish a snapshot once read
        // traffic exceeds the O(shard_len) write-churn threshold.
        let mut discarded_snap: Option<Arc<ShardReadSnap>> = None;
        let result = {
            let guard = shard.lock.read();
            let res = guard.index.get(key).map(|&idx| {
                let slot = &guard.slots[idx];
                self.touch_slot(slot);
                Arc::clone(&slot.value)
            });

            let threshold = SNAP_BUILD_MIN_READS.max(guard.slots.len());
            let reads = shard.reads_since_write.fetch_add(1, Ordering::Relaxed) + 1;
            if reads >= threshold && shard.read_snap.load().is_none() {
                let mut index = HashMap::with_capacity(guard.slots.len());
                for slot in &guard.slots {
                    index.insert(slot.value.key.clone(), Arc::clone(slot));
                }
                let candidate = Arc::new(ShardReadSnap { index });
                let prev = shard
                    .read_snap
                    .compare_and_swap(&None::<Arc<ShardReadSnap>>, Some(Arc::clone(&candidate)));
                if prev.is_some() {
                    discarded_snap = Some(candidate);
                }
            }
            res
        };
        drop(discarded_snap);
        result
    }

    /// CheckRequestAdmission checks whether a response item is worth caching.
    // go: coprCache.CheckRequestAdmission L1
    pub fn check_request_admission(&self, ranges: usize) -> bool {
        if self.admission_max_ranges != 0 && ranges as i64 > self.admission_max_ranges {
            return false;
        }
        true
    }

    /// CheckResponseAdmission checks whether a response item is worth caching.
    // go: coprCache.CheckResponseAdmission L1
    pub fn check_response_admission(
        &self,
        data_size: usize,
        process_time: Duration,
        paging_task_idx: u32,
    ) -> bool {
        if data_size == 0 || data_size as i64 > self.admission_max_size {
            return false;
        }
        if paging_task_idx > 50 {
            return false;
        }

        let mut admission_min_process_time = self.admission_min_process_time;
        if paging_task_idx > 0 {
            admission_min_process_time /= 3;
        }
        if process_time < admission_min_process_time {
            return false;
        }
        true
    }

    /// Set inserts an item to the cache.
    /// It is recommended to call `CheckRequestAdmission` and `CheckResponseAdmission` before inserting
    /// the item to the cache.
    ///
    /// The item is visible at once; an item costing more than the capacity is rejected.
    // go: coprCache.Set L2 (synchronous insert and sampled eviction, A3 spec §3.3)
    pub fn set(&self, key: Bytes, mut value: CoprCacheValue) -> bool {
        if self.closed.load(Ordering::Relaxed) {
            return false;
        }
        // Always ensure that the `Key` in `value` is the `key` we received.
        value.key = key.clone();
        let cost = value.len() as i64;
        if cost > self.capacity {
            return false;
        }
        let value = Arc::new(value);
        let mut dropped: Vec<Arc<Slot>> = Vec::new();
        let old_snap = {
            let shard_idx = self.shard_idx(&key);
            let cache_shard = &self.shards[shard_idx];
            let mut shard = cache_shard.lock.write();
            // `close` sets `closed` before it clears each shard under its write lock, so a
            // set that takes the lock after the clearing sees it here and stores nothing.
            if self.closed.load(Ordering::SeqCst) {
                return false;
            }
            let old_snap = Self::invalidate_shard_snap_locked(cache_shard);
            let slot = Arc::new(Slot {
                value,
                cost,
                last_used: AtomicU64::new(self.now_nanos()),
            });
            if let Some(&i) = shard.index.get(key.as_ref()) {
                let old = std::mem::replace(&mut shard.slots[i], slot);
                self.tot_cost.fetch_add(cost - old.cost, Ordering::Relaxed);
                dropped.push(old);
            } else {
                let i = shard.slots.len();
                shard.slots.push(slot);
                shard.index.insert(key.clone(), i);
                cache_shard.len.store(i + 1, Ordering::Relaxed);
                self.tot_cost.fetch_add(cost, Ordering::Relaxed);
            }
            old_snap
        };
        drop(old_snap);
        let evicted = self.evict(&key, &mut dropped);
        if evicted > 0 {
            tidb_metrics::copr_cache_evict(evicted);
        }
        // The removed values (and their data) are freed here, outside the shard locks.
        drop(dropped);
        true
    }

    /// Evicts entries while the total cost exceeds the capacity: each round samples
    /// [`EVICTION_SAMPLES`] random entries of the whole cache (never `keep`, the entry just
    /// put) and removes the least recently used one. One shard lock is held at a time.
    /// Returns the number of evicted entries.
    // glue: A3 spec §3.3 (sampled eviction, replaces ristretto's policy)
    fn evict(&self, keep: &[u8], dropped: &mut Vec<Arc<Slot>>) -> u64 {
        let mut evicted = 0;
        while self.tot_cost.load(Ordering::Relaxed) > self.capacity {
            let mut victim: Option<(usize, Bytes, u64)> = None;
            for _ in 0..EVICTION_SAMPLES {
                let Some((shard_idx, key, lu)) = self.sample(keep) else {
                    break;
                };
                if victim.as_ref().is_none_or(|(_, _, v)| lu < *v) {
                    victim = Some((shard_idx, key, lu));
                }
            }
            // Nothing but `keep` is left.
            let Some((shard_idx, key, _)) = victim else {
                break;
            };
            let cache_shard = &self.shards[shard_idx];
            let old_snap = {
                let mut shard = cache_shard.lock.write();
                // Another thread may have removed or replaced it meanwhile: then sample again.
                if let Some(i) = shard.index.get(key.as_ref()).copied() {
                    let old_snap = Self::invalidate_shard_snap_locked(cache_shard);
                    let removed = shard.slots.swap_remove(i);
                    shard.index.remove(key.as_ref());
                    cache_shard.len.store(shard.slots.len(), Ordering::Relaxed);
                    if i < shard.slots.len() {
                        let moved_key = shard.slots[i].value.key.clone();
                        if let Some(idx) = shard.index.get_mut(moved_key.as_ref()) {
                            *idx = i;
                        }
                    }
                    self.tot_cost.fetch_sub(removed.cost, Ordering::Relaxed);
                    dropped.push(removed);
                    evicted += 1;
                    old_snap
                } else {
                    None
                }
            };
            drop(old_snap);
        }
        evicted
    }

    /// One random entry other than `keep`: its shard, key and `last_used`. Draws an index
    /// uniformly over all entries (the per-shard counts are read without locks) and redraws
    /// when it lands on `keep` or on a shard that changed meanwhile; after
    /// [`SAMPLE_DRAWS`] failed draws it walks from a random shard to an entry.
    // glue: A3 spec §3.3 (uniform sampling over the entries)
    fn sample(&self, keep: &[u8]) -> Option<(usize, Bytes, u64)> {
        let pick = |shard_idx: usize, shard: &Shard, i: usize| {
            let slot = &shard.slots[i];
            (
                shard_idx,
                slot.value.key.clone(),
                slot.last_used.load(Ordering::Relaxed),
            )
        };
        for _ in 0..SAMPLE_DRAWS {
            let total: usize = self
                .shards
                .iter()
                .map(|s| s.len.load(Ordering::Relaxed))
                .sum();
            if total == 0 {
                break;
            }
            let mut target = (self.next_random() % total as u64) as usize;
            let Some(shard_idx) = self.shards.iter().position(|s| {
                let len = s.len.load(Ordering::Relaxed);
                if target < len {
                    return true;
                }
                target -= len;
                false
            }) else {
                continue;
            };
            let shard = self.shards[shard_idx].lock.read();
            if target >= shard.slots.len() || shard.slots[target].value.key.as_ref() == keep {
                continue;
            }
            return Some(pick(shard_idx, &shard, target));
        }
        let n = self.shards.len();
        let r = self.next_random();
        let start = (r as usize) & (n - 1);
        for k in 0..n {
            let shard_idx = (start + k) & (n - 1);
            let shard = self.shards[shard_idx].lock.read();
            let len = shard.slots.len();
            if len == 0 {
                continue;
            }
            let mut i = ((r >> 32) % len as u64) as usize;
            if shard.slots[i].value.key.as_ref() == keep {
                if len == 1 {
                    continue;
                }
                i = (i + 1) % len;
            }
            return Some(pick(shard_idx, &shard, i));
        }
        None
    }

    // glue: A3 spec §3.3 (splitmix64, no new dependency)
    fn next_random(&self) -> u64 {
        let mut z = self
            .rng
            .fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed)
            .wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Closes the cache: drops every entry; afterwards `get` returns `None` and `set` false,
    /// also for a `set` that runs concurrently with `close` (ristretto's `Close`).
    // go-dep: github.com/dgraph-io/ristretto Cache.Close
    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        for cache_shard in self.shards.iter() {
            let (taken, old_snap) = {
                let mut guard = cache_shard.lock.write();
                let old_snap = Self::invalidate_shard_snap_locked(cache_shard);
                let taken = std::mem::take(&mut *guard);
                cache_shard.len.store(0, Ordering::Relaxed);
                (taken, old_snap)
            };
            drop(old_snap);
            let cost: i64 = taken.slots.iter().map(|s| s.cost).sum();
            self.tot_cost.fetch_sub(cost, Ordering::Relaxed);
            drop(taken);
        }
    }

    /// The sum of the entry costs (tests and diagnostics).
    // glue: A3 spec §3.4 (byte accounting)
    pub fn total_cost(&self) -> i64 {
        self.tot_cost.load(Ordering::Relaxed)
    }

    /// The number of entries (tests and diagnostics).
    // glue: A3 spec §3.2
    pub fn entry_count(&self) -> usize {
        self.shards.iter().map(|s| s.lock.read().slots.len()).sum()
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use super::*;
    use tikv_client::proto::coprocessor::{KeyRange, Request};

    fn cfg(
        capacity_mb: f64,
        max_result_mb: f64,
        min_ms: u64,
        max_ranges: u64,
    ) -> TikvCoprocessorCache {
        TikvCoprocessorCache {
            capacity_mb,
            admission_max_ranges: max_ranges,
            admission_max_result_mb: max_result_mb,
            admission_min_process_ms: min_ms,
        }
    }

    fn value(data: &[u8]) -> CoprCacheValue {
        CoprCacheValue {
            data: Bytes::copy_from_slice(data),
            time_stamp: 0x123,
            region_id: 0x1,
            region_data_version: 0x3,
            ..Default::default()
        }
    }

    #[test]
    fn build_cache_key() {
        let req = Request {
            tp: 0xAB,
            start_ts: 0xAABBCC,
            data: vec![0x18, 0x0, 0x20, 0x0, 0x40, 0x0, 0x5a, 0x0],
            ranges: vec![
                KeyRange {
                    start: vec![0x01],
                    end: vec![0x01, 0x02],
                },
                KeyRange {
                    start: vec![0x01, 0x01, 0x02],
                    end: vec![0x01, 0x01, 0x03],
                },
            ],
            ..Default::default()
        };
        let key = copr_cache_build_key(&req).unwrap();
        let mut expect: Vec<u8> = Vec::new();
        expect.extend_from_slice(b"\xab"); // 1 byte Tp
        expect.extend_from_slice(b"\x08\x00\x00\x00"); // 4 bytes Data len
        expect.extend_from_slice(b"\x18\x00\x20\x00\x40\x00\x5a\x00"); // Data
        expect.extend_from_slice(b"\x01\x00"); // 2 bytes StartKey len
        expect.extend_from_slice(b"\x01"); // StartKey
        expect.extend_from_slice(b"\x02\x00"); // 2 bytes EndKey len
        expect.extend_from_slice(b"\x01\x02"); // EndKey
        expect.extend_from_slice(b"\x03\x00"); // 2 bytes StartKey len
        expect.extend_from_slice(b"\x01\x01\x02"); // StartKey
        expect.extend_from_slice(b"\x03\x00"); // 2 bytes EndKey len
        expect.extend_from_slice(b"\x01\x01\x03"); // EndKey
        assert_eq!(key, expect);

        let mut paged = req.clone();
        paged.paging_size = 64;
        let mut expect_paged = expect.clone();
        expect_paged.push(1);
        assert_eq!(copr_cache_build_key(&paged).unwrap(), expect_paged);

        let req = Request {
            tp: 0xABCC, // Tp too big
            start_ts: 0xAABBCC,
            data: vec![0x18],
            ..Default::default()
        };
        assert_eq!(
            copr_cache_build_key(&req).unwrap_err().to_string(),
            "Request Tp too big"
        );

        let long = Request {
            ranges: vec![KeyRange {
                start: vec![0; 65536],
                end: vec![],
            }],
            ..Default::default()
        };
        assert_eq!(
            copr_cache_build_key(&long).unwrap_err().to_string(),
            "Cache start key too big"
        );
        let long = Request {
            ranges: vec![KeyRange {
                start: vec![],
                end: vec![0; 65536],
            }],
            ..Default::default()
        };
        assert_eq!(
            copr_cache_build_key(&long).unwrap_err().to_string(),
            "Cache end key too big"
        );
    }

    #[test]
    fn disable() {
        let cache = new_copr_cache(Some(&cfg(0.0, 0.0, 0, 0))).unwrap();
        assert!(cache.is_none());
        assert!(new_copr_cache(None).unwrap().is_none());

        let err = new_copr_cache(Some(&cfg(0.001, 0.0, 0, 0))).err().unwrap();
        assert_eq!(
            err.to_string(),
            "AdmissionMaxResultMB must be > 0 to enable the cache"
        );

        let cache = new_copr_cache(Some(&cfg(0.001, 1.0, 0, 0))).unwrap();
        assert!(cache.is_some());
    }

    #[test]
    fn admission() {
        let cache = new_copr_cache(Some(&cfg(1.0, 1.0, 5, 0))).unwrap().unwrap();
        let ms = |n: i64| n * MILLISECOND;
        assert!(cache.check_request_admission(0));
        assert!(cache.check_request_admission(1000));
        assert!(!cache.check_response_admission(0, ms(0), 0));
        assert!(!cache.check_response_admission(0, ms(4), 0));
        assert!(!cache.check_response_admission(0, ms(5), 0));
        assert!(!cache.check_response_admission(1, ms(0), 0));
        assert!(!cache.check_response_admission(1, ms(4), 0));
        assert!(cache.check_response_admission(1, ms(5), 0));
        assert!(cache.check_response_admission(1024, ms(5), 0));
        assert!(cache.check_response_admission(1024 * 1024, ms(5), 0));
        assert!(!cache.check_response_admission(1024 * 1024 + 1, ms(5), 0));
        assert!(!cache.check_response_admission(1024 * 1024 + 1, ms(4), 0));
        assert!(cache.check_response_admission(1024, ms(4), 1));
        assert!(!cache.check_response_admission(1024, ms(4), 51));
        // The paging threshold is a third of 5 ms.
        assert!(cache.check_response_admission(1024, 1_666_666, 1));
        assert!(!cache.check_response_admission(1024, 1_666_665, 1));
        assert!(cache.check_response_admission(1024, ms(5), 50));

        let cache = new_copr_cache(Some(&cfg(1.0, 1.0, 5, 5))).unwrap().unwrap();
        assert!(cache.check_request_admission(0));
        assert!(cache.check_request_admission(5));
        assert!(!cache.check_request_admission(6));
    }

    #[test]
    fn cache_value_len() {
        let mut v = value(b"");
        let base = v.len();
        assert_eq!(base, ENTRY_FIXED_BYTES);
        v.key = Bytes::from_static(b"foobar");
        v.data = Bytes::from_static(b"12345678");
        assert_eq!(v.len(), base + 6 + 8);
        v.page_end = Some(b"3235".to_vec());
        assert_eq!(v.len(), base + 6 + 8 + 4);
        v.page_start = Some(Vec::new());
        assert_eq!(v.len(), base + 6 + 8 + 4);
        assert_eq!(
            v.to_string(),
            "{ Ts = 291, RegionID = 1, RegionDataVersion = 3, len(Data) = 8 }"
        );
    }

    #[test]
    fn get_set() {
        let cache = new_copr_cache(Some(&cfg(1.0, 1.0, 5, 0))).unwrap().unwrap();
        assert!(cache.get(b"foo").is_none());
        assert!(cache.set(Bytes::from_static(b"foo"), value(b"bar")));
        let v = cache.get(b"foo").unwrap();
        assert_eq!(v.data.as_ref(), b"bar");
        assert_eq!(v.key.as_ref(), b"foo");
        assert_eq!(cache.total_cost(), v.len() as i64);

        // A hit shares the cached bytes: no copy.
        let again = cache.get(b"foo").unwrap();
        assert_eq!(v.data.as_ptr(), again.data.as_ptr());

        // Replacing a key keeps one entry and the cost of the new value.
        assert!(cache.set(Bytes::from_static(b"foo"), value(b"bazbaz")));
        assert_eq!(cache.entry_count(), 1);
        let v2 = cache.get(b"foo").unwrap();
        assert_eq!(v2.data.as_ref(), b"bazbaz");
        assert_eq!(cache.total_cost(), v2.len() as i64);
        // The old value stays valid for its holders.
        assert_eq!(v.data.as_ref(), b"bar");

        cache.close();
        assert!(cache.get(b"foo").is_none());
        assert!(!cache.set(Bytes::from_static(b"foo"), value(b"bar")));
        assert_eq!(cache.total_cost(), 0);
    }

    #[test]
    fn issue24118() {
        let err = new_copr_cache(Some(&cfg(-1.0, 1.0, 5, 0))).err().unwrap();
        assert_eq!(err.to_string(), "Capacity must be > 0 to enable the cache");
    }

    #[test]
    fn rejects_entry_larger_than_capacity() {
        // 0.001 MB = 1048 bytes.
        let cache = new_copr_cache(Some(&cfg(0.001, 1.0, 5, 0)))
            .unwrap()
            .unwrap();
        assert!(!cache.set(Bytes::from_static(b"k"), value(&[7; 2000])));
        assert!(cache.get(b"k").is_none());
        assert_eq!(cache.total_cost(), 0);
    }

    #[test]
    fn eviction_keeps_capacity_and_prefers_old_entries() {
        // 64 KiB capacity, 1 KiB values: about 50 entries fit.
        let cache = new_copr_cache(Some(&cfg(1.0 / 16.0, 1.0, 5, 0)))
            .unwrap()
            .unwrap();
        let cap = cache.capacity;
        let hot: Vec<Bytes> = (0..10).map(|i| Bytes::from(format!("hot{i}"))).collect();
        for k in &hot {
            assert!(cache.set(k.clone(), value(&[1; 1024])));
        }
        let mut hot_kept = 0;
        for round in 0..2000 {
            let k = Bytes::from(format!("cold{round}"));
            assert!(cache.set(k, value(&[2; 1024])));
            assert!(cache.total_cost() <= cap);
            if round % 5 == 0 {
                // Keep the hot entries recently used (past the 1 ms throttle).
                std::thread::sleep(std::time::Duration::from_millis(2));
                for k in &hot {
                    let _ = cache.get(k);
                }
            }
        }
        for k in &hot {
            hot_kept += usize::from(cache.get(k).is_some());
        }
        // Sampled LRU keeps most of the recently used entries; with only cold entries
        // evicted uniformly at random the expected count would be near 0.
        assert!(hot_kept >= 4, "hot entries kept: {hot_kept}");
        let sum: i64 = cache
            .shards
            .iter()
            .flat_map(|s| {
                s.lock
                    .read()
                    .slots
                    .iter()
                    .map(|x| x.cost)
                    .collect::<Vec<_>>()
            })
            .sum();
        assert_eq!(sum, cache.total_cost());
        // The index, the slots and the lock-free counts agree.
        for cs in cache.shards.iter() {
            let s = cs.lock.read();
            assert_eq!(s.index.len(), s.slots.len());
            assert_eq!(cs.len.load(Ordering::Relaxed), s.slots.len());
            for (i, slot) in s.slots.iter().enumerate() {
                assert_eq!(s.index[slot.value.key.as_ref()], i);
            }
        }
    }

    #[test]
    fn concurrent_get_set_keeps_accounting() {
        let cache = Arc::new(
            new_copr_cache(Some(&cfg(0.25, 1.0, 5, 0)))
                .unwrap()
                .unwrap(),
        );
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let cache = Arc::clone(&cache);
                std::thread::spawn(move || {
                    for i in 0..3000u32 {
                        let k = Bytes::from(format!("k{}", (i * 7 + t) % 600));
                        if i % 3 == 0 {
                            cache.set(k, value(&vec![t as u8; 100 + (i % 900) as usize]));
                        } else if let Some(v) = cache.get(&k) {
                            assert_eq!(v.key, k);
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert!(cache.total_cost() <= cache.capacity);
        let sum: i64 = cache
            .shards
            .iter()
            .flat_map(|s| {
                s.lock
                    .read()
                    .slots
                    .iter()
                    .map(|x| x.cost)
                    .collect::<Vec<_>>()
            })
            .sum();
        assert_eq!(sum, cache.total_cost());
    }

    #[test]
    fn sampling_is_uniform_over_entries() {
        // Far fewer entries than shards: a walk to the next non-empty shard would favour
        // the entries that follow runs of empty shards.
        let cache = new_copr_cache(Some(&cfg(1.0, 1.0, 5, 0))).unwrap().unwrap();
        assert!(cache.shards.len() >= 64);
        let keys: Vec<Bytes> = (0..16).map(|i| Bytes::from(format!("e{i}"))).collect();
        for k in &keys {
            assert!(cache.set(k.clone(), value(b"v")));
        }
        let draws = 32_000;
        let mut counts: HashMap<Bytes, usize> = HashMap::new();
        for _ in 0..draws {
            let (_, k, _) = cache.sample(b"").unwrap();
            *counts.entry(k).or_default() += 1;
        }
        let expect = draws / keys.len();
        for k in &keys {
            let c = counts.get(k).copied().unwrap_or(0);
            assert!(
                c > expect * 3 / 4 && c < expect * 5 / 4,
                "{k:?} drawn {c} times, expected about {expect}"
            );
        }
        // `keep` is never drawn.
        for _ in 0..1000 {
            assert_ne!(cache.sample(b"e3").unwrap().1.as_ref(), b"e3");
        }
        let one = new_copr_cache(Some(&cfg(1.0, 1.0, 5, 0))).unwrap().unwrap();
        assert!(one.set(Bytes::from_static(b"only"), value(b"v")));
        assert!(one.sample(b"only").is_none());
    }

    #[test]
    fn close_racing_set_leaves_nothing() {
        for _ in 0..20 {
            let cache = Arc::new(new_copr_cache(Some(&cfg(1.0, 1.0, 5, 0))).unwrap().unwrap());
            let start = Arc::new(std::sync::Barrier::new(5));
            let setters: Vec<_> = (0..4)
                .map(|t| {
                    let cache = Arc::clone(&cache);
                    let start = Arc::clone(&start);
                    std::thread::spawn(move || {
                        start.wait();
                        // Runs until a set sees the close.
                        for i in 0u64.. {
                            if !cache.set(Bytes::from(format!("k{t}-{i}")), value(b"data")) {
                                break;
                            }
                        }
                    })
                })
                .collect();
            start.wait();
            std::thread::sleep(std::time::Duration::from_millis(1));
            cache.close();
            for t in setters {
                t.join().unwrap();
            }
            assert_eq!(cache.entry_count(), 0);
            assert_eq!(cache.total_cost(), 0);
            assert!(
                cache
                    .shards
                    .iter()
                    .all(|s| s.len.load(Ordering::Relaxed) == 0 && s.read_snap.load().is_none())
            );
            assert!(!cache.set(Bytes::from_static(b"after"), value(b"data")));
            assert!(cache.get(b"after").is_none());
        }
    }

    #[test]
    fn waitfree_snapshot_publishes_updates_last_used_and_invalidates_immediately() {
        let cache = new_copr_cache(Some(&cfg(1.0, 1.0, 5, 0))).unwrap().unwrap();
        let key = Bytes::from_static(b"hot-copr-key");
        assert!(cache.set(key.clone(), value(b"v1")));
        let shard = cache.shard_of(&key);
        assert!(
            shard.read_snap.load().is_none(),
            "fresh write must leave read_snap empty"
        );

        // First SNAP_BUILD_MIN_READS reads populate the wait-free snapshot.
        for _ in 0..SNAP_BUILD_MIN_READS {
            assert_eq!(cache.get(&key).unwrap().data.as_ref(), b"v1");
        }
        assert!(
            shard.read_snap.load().is_some(),
            "read_snap must publish once reads reach threshold"
        );
        // Misses against a published snapshot return None without clearing it.
        assert!(cache.get(b"missing-key-same-or-other-shard").is_none());
        assert!(shard.read_snap.load().is_some());

        // Wait-free hit updates shared Slot::last_used past the 1ms throttle.
        let before_lu = shard.lock.read().slots[0].last_used.load(Ordering::Relaxed);
        std::thread::sleep(std::time::Duration::from_millis(3));
        assert_eq!(cache.get(&key).unwrap().data.as_ref(), b"v1");
        let after_lu = shard.lock.read().slots[0].last_used.load(Ordering::Relaxed);
        assert!(
            after_lu > before_lu,
            "wait-free read hit must advance shared Slot::last_used ({before_lu} -> {after_lu})"
        );

        // Overwriting the key immediately invalidates read_snap and serves the new value.
        assert!(cache.set(key.clone(), value(b"v2")));
        assert!(shard.read_snap.load().is_none());
        assert_eq!(cache.get(&key).unwrap().data.as_ref(), b"v2");

        // Re-warm snapshot, then close(): every shard's read_snap must be dropped.
        for _ in 0..SNAP_BUILD_MIN_READS {
            assert_eq!(cache.get(&key).unwrap().data.as_ref(), b"v2");
        }
        assert!(shard.read_snap.load().is_some());
        cache.close();
        assert!(cache.shards.iter().all(|s| s.read_snap.load().is_none()));
        assert!(cache.get(&key).is_none());
    }

    #[test]
    fn evict_invalidates_victim_shard_read_snap() {
        // Capacity fits roughly ~2 entries of 1 KiB payload each (~2.6 KiB total).
        let cache = new_copr_cache(Some(&cfg(0.0025, 1.0, 5, 0)))
            .unwrap()
            .unwrap();
        let victim_key = Bytes::from_static(b"victim-shard-key");
        let victim_shard_idx = cache.shard_idx(&victim_key);
        let victim_shard = &cache.shards[victim_shard_idx];

        assert!(cache.set(victim_key.clone(), value(&[0x11; 1024])));
        // Warm victim_shard's snapshot past SNAP_BUILD_MIN_READS.
        for _ in 0..SNAP_BUILD_MIN_READS {
            assert!(cache.get(&victim_key).is_some());
        }
        assert!(
            victim_shard.read_snap.load().is_some(),
            "victim shard read_snap must be published before eviction"
        );

        // Sleep past LAST_USED_GRANULARITY_NANOS so subsequent inserts on OTHER shards have a
        // strictly newer `last_used` and sampled eviction deterministically picks `victim_key`.
        std::thread::sleep(std::time::Duration::from_millis(3));

        let mut evicted_via_other_shards = false;
        for i in 0..256u32 {
            let k = Bytes::from(format!("other-shard-key-{i}"));
            if cache.shard_idx(&k) == victim_shard_idx {
                continue;
            }
            assert!(cache.set(k, value(&[0x22; 1024])));
            if !victim_shard
                .lock
                .read()
                .index
                .contains_key(victim_key.as_ref())
            {
                evicted_via_other_shards = true;
                break;
            }
        }
        assert!(
            evicted_via_other_shards,
            "victim key must be evicted by sets on other shards"
        );
        assert!(
            cache.get(&victim_key).is_none(),
            "evicted key must miss after eviction (must not be served from stale read_snap)"
        );
        assert!(
            victim_shard.read_snap.load().is_none(),
            "evict must invalidate the victim shard's read_snap"
        );
        assert!(
            cache.total_cost() <= cache.capacity,
            "total_cost ({}) must remain <= capacity ({})",
            cache.total_cost(),
            cache.capacity
        );
    }

    #[test]
    fn concurrent_reads_are_monotonic_across_updates_and_evictions() {
        // Small capacity (~12 KiB) so filler writes continuously force evictions while the
        // hot keys receive strictly increasing versions and concurrent readers warm/use snapshots.
        let cache = Arc::new(
            new_copr_cache(Some(&cfg(0.012, 1.0, 5, 0)))
                .unwrap()
                .unwrap(),
        );
        let hot_keys: Arc<Vec<Bytes>> = Arc::new(
            (0..4usize)
                .map(|i| Bytes::from(format!("mono-hot-{i}")))
                .collect(),
        );
        let start = Arc::new(std::sync::Barrier::new(5));
        let stop = Arc::new(AtomicBool::new(false));

        let readers: Vec<_> = (0..4)
            .map(|_| {
                let cache = Arc::clone(&cache);
                let hot_keys = Arc::clone(&hot_keys);
                let start = Arc::clone(&start);
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    let mut max_seen = vec![0u64; hot_keys.len()];
                    let mut hits = 0u64;
                    start.wait();
                    while !stop.load(Ordering::Relaxed) {
                        for (idx, key) in hot_keys.iter().enumerate() {
                            if let Some(v) = cache.get(key) {
                                let ver = v.time_stamp;
                                assert!(
                                    ver >= max_seen[idx],
                                    "reader observed non-monotonic version for key {idx}: {} < {}",
                                    ver,
                                    max_seen[idx]
                                );
                                max_seen[idx] = ver;
                                hits += 1;
                            }
                        }
                    }
                    hits
                })
            })
            .collect();

        start.wait();
        for step in 1..=600u64 {
            let key_idx = (step as usize) % hot_keys.len();
            let mut v = value(&[0x55; 512]);
            v.time_stamp = step;
            assert!(cache.set(hot_keys[key_idx].clone(), v));
            // Periodically insert distinct filler keys to trigger sampled evictions across shards.
            if step % 3 == 0 {
                let filler = Bytes::from(format!("mono-filler-{step}"));
                assert!(cache.set(filler, value(&[0xAA; 1024])));
            }
            // Give readers brief bursts to cross SNAP_BUILD_MIN_READS and publish snapshots.
            if step % 16 == 0 {
                std::thread::yield_now();
            }
        }
        stop.store(true, Ordering::Relaxed);
        let total_hits: u64 = readers.into_iter().map(|h| h.join().unwrap()).sum();
        assert!(total_hits > 0, "readers must observe cache hits");
        assert!(cache.total_cost() <= cache.capacity);
    }

    #[test]
    fn process_cache_is_built_once() {
        // The default global config enables the cache (capacity-mb = 1000).
        let a = process_copr_cache().unwrap().unwrap();
        let b = process_copr_cache().unwrap().unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(a.capacity, 1000 * 1024 * 1024);
    }

    /// Release microbenchmark for #658 P3: measures `CoprCache::get` scaling on 1 hot key,
    /// 1,024 distinct keys (`t = 1, 4, 8`, 3-run median), and 10k-entry churn (`8` readers +
    /// `1` writer at `100/s` and `1,000/s` with reader/writer p99).
    #[test]
    #[ignore]
    fn bench_658_p3_copr_cache_hit_and_churn_scaling() {
        use std::sync::Barrier;
        use std::time::Duration as StdDuration;

        const THREADS: [usize; 3] = [1, 4, 8];
        const RUNS: usize = 3;
        const SECS: f64 = 1.5;

        let median = |mut v: Vec<f64>| -> f64 {
            v.sort_by(|a, b| a.total_cmp(b));
            v[v.len() / 2]
        };
        let p99_ns = |v: &mut [u64]| -> f64 {
            if v.is_empty() {
                return 0.0;
            }
            v.sort_unstable();
            v[(v.len() * 99) / 100] as f64 / 1000.0
        };

        let make_key = |i: usize| -> Bytes {
            let mut k = vec![0x67u8; 64];
            k[..8].copy_from_slice(&(i as u64).to_le_bytes());
            Bytes::from(k)
        };

        // 1. Single hot key & 1,024 distinct keys (t=1, 4, 8)
        for (label, n_keys) in [
            ("CoprCache::get (1 hot key)", 1usize),
            ("CoprCache::get (1,024 distinct keys)", 1024usize),
        ] {
            let cache = Arc::new(
                new_copr_cache(Some(&cfg(64.0, 1.0, 5, 0)))
                    .unwrap()
                    .unwrap(),
            );
            let keys: Arc<Vec<Bytes>> = Arc::new((0..n_keys).map(make_key).collect());
            for k in keys.iter() {
                assert!(cache.set(k.clone(), value(&[0xAB; 256])));
            }
            // Warm read snapshots on every populated shard.
            for _ in 0..(SNAP_BUILD_MIN_READS + 1) {
                for k in keys.iter() {
                    let _ = cache.get(k);
                }
            }

            println!("\n--- {label} ---");
            let mut meds = Vec::new();
            for &t in &THREADS {
                let mut runs = Vec::with_capacity(RUNS);
                for _ in 0..RUNS {
                    let barrier = Arc::new(Barrier::new(t + 1));
                    let stop = Arc::new(AtomicBool::new(false));
                    let mut hs = Vec::with_capacity(t);
                    for tid in 0..t {
                        let b = Arc::clone(&barrier);
                        let st = Arc::clone(&stop);
                        let c = Arc::clone(&cache);
                        let ks = Arc::clone(&keys);
                        hs.push(std::thread::spawn(move || {
                            b.wait();
                            let mut ops = 0u64;
                            let mut idx = tid * 13;
                            while !st.load(Ordering::Relaxed) {
                                for _ in 0..128 {
                                    let k = &ks[idx % ks.len()];
                                    std::hint::black_box(c.get(k));
                                    idx = idx.wrapping_add(1);
                                    ops += 1;
                                }
                            }
                            ops
                        }));
                    }
                    barrier.wait();
                    let t0 = Instant::now();
                    std::thread::sleep(StdDuration::from_secs_f64(SECS));
                    stop.store(true, Ordering::Relaxed);
                    let total: u64 = hs.into_iter().map(|h| h.join().unwrap()).sum();
                    runs.push(total as f64 / t0.elapsed().as_secs_f64());
                }
                let med = median(runs.clone());
                meds.push(med);
                println!(
                    "  t={t}: {:>9.1} kops/s (runs: {:.1}/{:.1}/{:.1})",
                    med / 1e3,
                    runs[0] / 1e3,
                    runs[1] / 1e3,
                    runs[2] / 1e3
                );
            }
            println!("  summary: t8/t1 = {:.2}x", meds[2] / meds[0]);
        }

        // 2. Churn benchmark: 10,000 keys, 8 readers + 1 writer at 0/s, 100/s, 1,000/s (3s each).
        println!("\n--- CoprCache churn (10,000 keys, 8 readers + 1 writer, 3s/rate) ---");
        let n_churn = 10_000usize;
        let cache = Arc::new(
            new_copr_cache(Some(&cfg(64.0, 1.0, 5, 0)))
                .unwrap()
                .unwrap(),
        );
        let keys: Arc<Vec<Bytes>> = Arc::new((0..n_churn).map(make_key).collect());
        for k in keys.iter() {
            assert!(cache.set(k.clone(), value(&[0xCD; 256])));
        }
        for _ in 0..200 {
            for k in keys.iter() {
                let _ = cache.get(k);
            }
        }
        for rate in [0u64, 100, 1_000] {
            let barrier = Arc::new(Barrier::new(10));
            let stop = Arc::new(AtomicBool::new(false));
            let mut readers = Vec::with_capacity(8);
            for tid in 0..8usize {
                let b = Arc::clone(&barrier);
                let st = Arc::clone(&stop);
                let c = Arc::clone(&cache);
                let ks = Arc::clone(&keys);
                readers.push(std::thread::spawn(move || {
                    b.wait();
                    let mut ops = 0u64;
                    let mut lats = Vec::with_capacity(65_536);
                    let mut state = ((tid as u64 + 1) * 0x9E37_79B9_7F4A_7C15) | 1;
                    while !st.load(Ordering::Relaxed) {
                        for i in 0..64u32 {
                            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                            let k = &ks[((state >> 33) as usize) % ks.len()];
                            if i == 0 && lats.len() < 65_536 {
                                let t0 = Instant::now();
                                std::hint::black_box(c.get(k));
                                lats.push(t0.elapsed().as_nanos() as u64);
                            } else {
                                std::hint::black_box(c.get(k));
                            }
                            ops += 1;
                        }
                    }
                    (ops, lats)
                }));
            }
            let writer = {
                let b = Arc::clone(&barrier);
                let st = Arc::clone(&stop);
                let c = Arc::clone(&cache);
                let ks = Arc::clone(&keys);
                std::thread::spawn(move || {
                    b.wait();
                    let mut writes = 0u64;
                    let mut lats = Vec::new();
                    if rate == 0 {
                        while !st.load(Ordering::Relaxed) {
                            std::thread::sleep(StdDuration::from_millis(10));
                        }
                        return (writes, lats);
                    }
                    let interval = StdDuration::from_nanos(1_000_000_000 / rate);
                    let start = Instant::now();
                    while !st.load(Ordering::Relaxed) {
                        let k = ks[(writes as usize * 31) % ks.len()].clone();
                        let t0 = Instant::now();
                        c.set(k, value(&[0xEF; 256]));
                        lats.push(t0.elapsed().as_nanos() as u64);
                        writes += 1;
                        let target = start + interval.saturating_mul(writes as u32);
                        let now = Instant::now();
                        if target > now {
                            std::thread::sleep(target - now);
                        }
                    }
                    (writes, lats)
                })
            };
            barrier.wait();
            let t0 = Instant::now();
            std::thread::sleep(StdDuration::from_secs(3));
            stop.store(true, Ordering::Relaxed);
            let elapsed = t0.elapsed().as_secs_f64();
            let mut total_reads = 0u64;
            let mut all_r_lats = Vec::new();
            for h in readers {
                let (ops, lats) = h.join().unwrap();
                total_reads += ops;
                all_r_lats.extend(lats);
            }
            let (writes, mut w_lats) = writer.join().unwrap();
            println!(
                "  rate={rate:>4}/s: read={:>8.1} kops/s  read_p99={:>5.2} us  writes={:.1}/s  write_p99={:>6.2} us",
                total_reads as f64 / elapsed / 1e3,
                p99_ns(&mut all_r_lats),
                writes as f64 / elapsed,
                p99_ns(&mut w_lats),
            );
        }
    }
}
