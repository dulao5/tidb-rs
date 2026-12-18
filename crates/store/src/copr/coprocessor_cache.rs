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
    shards: Box<[RwLock<Shard>]>,
    /// The entry count of each shard, readable without its lock (uniform sampling, A3
    /// spec §3.3); written under the shard's write lock.
    shard_lens: Box<[AtomicUsize]>,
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

/// One cached response and its eviction metadata.
// glue: A3 spec §3.2 (a slot of a shard)
struct Slot {
    value: Arc<CoprCacheValue>,
    cost: i64,
    /// Monotonic nanoseconds of the last use.
    // interior: (b) eviction metadata of the shared cache, written by hits (throttled)
    last_used: AtomicU64,
}

/// One shard: key -> slot index, and the slots in an array for uniform sampling.
// glue: A3 spec §3.2
#[derive(Default)]
struct Shard {
    index: HashMap<Bytes, usize>,
    slots: Vec<Slot>,
}

/// `last_used` is written only when it moves by more than this (A3 spec §3.2).
const LAST_USED_GRANULARITY_NANOS: u64 = 1_000_000;

/// The number of entries sampled for one eviction (ristretto's `lfuSample`).
const EVICTION_SAMPLES: usize = 5;

/// Uniform draws one sample tries before it falls back to a walk (A3 spec §3.3).
const SAMPLE_DRAWS: usize = 8;

/// The bytes an entry holds besides its key, data and paging keys: the value, the `Arc`
/// header (two counters), the slot and the index entry (A3 spec §3.4).
const ENTRY_FIXED_BYTES: usize = std::mem::size_of::<CoprCacheValue>()
    + 2 * std::mem::size_of::<usize>()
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
        shards: (0..n).map(|_| RwLock::new(Shard::default())).collect(),
        shard_lens: (0..n).map(|_| AtomicUsize::new(0)).collect(),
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
    fn shard_of(&self, key: &[u8]) -> &RwLock<Shard> {
        &self.shards[self.shard_idx(key)]
    }

    // glue: A3 spec §3.2 (monotonic clock of last_used)
    fn now_nanos(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    /// Get gets a cache item according to cache key.
    // go: coprCache.Get L2 (a shard lookup by the whole key, A3 spec §3.2)
    pub fn get(&self, key: &[u8]) -> Option<Arc<CoprCacheValue>> {
        if self.closed.load(Ordering::Relaxed) {
            return None;
        }
        let shard = self.shard_of(key).read();
        let slot = &shard.slots[*shard.index.get(key)?];
        let now = self.now_nanos();
        if now.saturating_sub(slot.last_used.load(Ordering::Relaxed)) > LAST_USED_GRANULARITY_NANOS
        {
            slot.last_used.store(now, Ordering::Relaxed);
        }
        let typed_value = Arc::clone(&slot.value);
        drop(shard);
        // ristretto does not handle hash collision, so check the key equality after getting a value.
        if typed_value.key.as_ref() != key {
            return None;
        }
        Some(typed_value)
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
        let mut dropped: Vec<Arc<CoprCacheValue>> = Vec::new();
        {
            let shard_idx = self.shard_idx(&key);
            let mut shard = self.shards[shard_idx].write();
            // `close` sets `closed` before it clears each shard under its write lock, so a
            // set that takes the lock after the clearing sees it here and stores nothing.
            if self.closed.load(Ordering::SeqCst) {
                return false;
            }
            let slot = Slot {
                value,
                cost,
                last_used: AtomicU64::new(self.now_nanos()),
            };
            if let Some(&i) = shard.index.get(key.as_ref()) {
                let old = std::mem::replace(&mut shard.slots[i], slot);
                self.tot_cost.fetch_add(cost - old.cost, Ordering::Relaxed);
                dropped.push(old.value);
            } else {
                let i = shard.slots.len();
                shard.slots.push(slot);
                shard.index.insert(key.clone(), i);
                self.shard_lens[shard_idx].store(i + 1, Ordering::Relaxed);
                self.tot_cost.fetch_add(cost, Ordering::Relaxed);
            }
        }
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
    fn evict(&self, keep: &[u8], dropped: &mut Vec<Arc<CoprCacheValue>>) -> u64 {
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
            let mut shard = self.shards[shard_idx].write();
            // Another thread may have removed or replaced it meanwhile: then sample again.
            if let Some(i) = shard.index.get(key.as_ref()).copied() {
                let removed = shard.slots.swap_remove(i);
                shard.index.remove(key.as_ref());
                self.shard_lens[shard_idx].store(shard.slots.len(), Ordering::Relaxed);
                if i < shard.slots.len() {
                    let moved_key = shard.slots[i].value.key.clone();
                    if let Some(idx) = shard.index.get_mut(moved_key.as_ref()) {
                        *idx = i;
                    }
                }
                self.tot_cost.fetch_sub(removed.cost, Ordering::Relaxed);
                dropped.push(removed.value);
                evicted += 1;
            }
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
                .shard_lens
                .iter()
                .map(|l| l.load(Ordering::Relaxed))
                .sum();
            if total == 0 {
                break;
            }
            let mut target = (self.next_random() % total as u64) as usize;
            let Some(shard_idx) = self.shard_lens.iter().position(|l| {
                let len = l.load(Ordering::Relaxed);
                if target < len {
                    return true;
                }
                target -= len;
                false
            }) else {
                continue;
            };
            let shard = self.shards[shard_idx].read();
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
            let shard = self.shards[shard_idx].read();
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
        for (shard, len) in self.shards.iter().zip(self.shard_lens.iter()) {
            let mut guard = shard.write();
            let taken = std::mem::take(&mut *guard);
            len.store(0, Ordering::Relaxed);
            drop(guard);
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
        self.shards.iter().map(|s| s.read().slots.len()).sum()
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
            .flat_map(|s| s.read().slots.iter().map(|x| x.cost).collect::<Vec<_>>())
            .sum();
        assert_eq!(sum, cache.total_cost());
        // The index, the slots and the lock-free counts agree.
        for (s, len) in cache.shards.iter().zip(cache.shard_lens.iter()) {
            let s = s.read();
            assert_eq!(s.index.len(), s.slots.len());
            assert_eq!(len.load(Ordering::Relaxed), s.slots.len());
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
            .flat_map(|s| s.read().slots.iter().map(|x| x.cost).collect::<Vec<_>>())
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
                    .shard_lens
                    .iter()
                    .all(|l| l.load(Ordering::Relaxed) == 0)
            );
            assert!(!cache.set(Bytes::from_static(b"after"), value(b"data")));
            assert!(cache.get(b"after").is_none());
        }
    }

    #[test]
    fn process_cache_is_built_once() {
        // The default global config enables the cache (capacity-mb = 1000).
        let a = process_copr_cache().unwrap().unwrap();
        let b = process_copr_cache().unwrap().unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(a.capacity, 1000 * 1024 * 1024);
    }
}
