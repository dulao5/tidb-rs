//! go-file: pkg/planner/core/plan_cache_instance.go
//!
//! The instance-level plan cache, shared by all sessions (the plan-cache exception A3, spec
//! §3.4). Go's lock-free linked lists under a `sync.Map` are replaced (A3 spec §1.2): the
//! entries are in a sharded hash map, each shard behind a `parking_lot::RwLock`; a lookup
//! holds the read lock only for the hash lookup, the parameter type check and one
//! `Arc::clone`. What Go does is kept: the plans of one key are tried newest first, `Put`
//! fails silently (eviction in progress, over the hard limit, a compatible plan already
//! there), and `Evict` computes the threshold of the least recently used entries with
//! Go's algorithm (`calcEvictionThreshold`, L1).
//!
//! Differences (all A3 decisions): the memory of an entry is the bytes it holds (decision 4);
//! `last_used` is written at most once per millisecond per entry (decision 7); there is a
//! `delete_all` for `ADMIN FLUSH INSTANCE PLAN_CACHE` (decision 8), with a flush generation
//! so that a statement that started optimizing before the flush does not put its plan
//! afterwards. Removed entries are dropped after the shard lock is released: the last
//! reference of a large plan tree is never freed under a lock.

use std::collections::HashMap;
use std::hash::BuildHasherDefault;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::Instant;

use arc_swap::ArcSwap;
use crossbeam_utils::CachePadded;
use parking_lot::Mutex;
use smallvec::SmallVec;
use tidb_parser::types::FieldType;
use tidb_sessionctx::context::InstancePlanCache;

use crate::core::plan_cache_utils::{PlanCacheKey, PlanCacheValue, check_types_compatibility4_pc};

/// The map hashes the key's precomputed hash as it is (`PlanCacheKey` writes one `u64`).
// glue: A3 spec §3.4 (the key carries its seeded hash)
#[derive(Default)]
pub struct PassThroughHasher(u64);

impl std::hash::Hasher for PassThroughHasher {
    // glue: A3 spec §3.4
    fn finish(&self) -> u64 {
        self.0
    }
    // glue: A3 spec §3.4 (only write_u64 is used)
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(b);
        }
    }
    // glue: A3 spec §3.4
    fn write_u64(&mut self, v: u64) {
        self.0 = v;
    }
}

/// One cached plan (Go's `instancePCNode`, without the list link).
// glue: A3 spec §3.4 (instancePCNode)
struct Entry {
    value: Arc<PlanCacheValue>,
    /// Monotonic nanoseconds of the last use (Go's `lastUsed`, a `time.Time`).
    /// Cache-line padded to avoid false sharing with `value`'s pointer on concurrent hits
    /// (`rs-native-opt`).
    // interior: (b) shared state of the cache entry, written by every hit (throttled, decision 7)
    last_used: CachePadded<AtomicU64>,
}

/// The plans of one key, newest first (Go's list after the head node).
///
/// Each entry is wrapped in an `Arc` so cloning a shard map on rare writes (`put` / `evict`)
/// preserves the live `last_used` atomic of surviving entries in O(1) (`rs-native-opt`).
type Plans = SmallVec<[Arc<Entry>; 1]>;

type Shard = HashMap<PlanCacheKey, Plans, BuildHasherDefault<PassThroughHasher>>;

/// One cache shard: readers load an immutable snapshot via `ArcSwap` with zero shared lock or
/// refcount writes; writers (`put` / `evict` / `delete_all`) serialize on `write_lock`, copy-on-
/// write the shard map, swap the snapshot, and drop the old snapshot outside the lock
/// (`rs-native-opt`).
// glue: lock-free per-shard snapshot for InstancePlanCacheImpl (rs-native-opt)
struct ShardSlot {
    write_lock: Mutex<()>,
    // interior: (b) lock-free published shard map, replaced under write_lock
    snapshot: ArcSwap<Shard>,
}

impl ShardSlot {
    fn new() -> Self {
        Self {
            write_lock: Mutex::new(()),
            snapshot: ArcSwap::from_pointee(Shard::default()),
        }
    }
}

/// `last_used` is written only when it moves by more than this (A3 decision 7).
const LAST_USED_GRANULARITY_NANOS: u64 = 1_000_000;

/// instancePlanCache is the instance-level plan cache (see the module doc).
// glue: Go type instancePlanCache (a sharded map instead of lock-free lists, A3 spec §3.4)
// go-exception: EXC.A3 instancePlanCache.getHead (the sharded map has no head nodes, A3 spec §1.2)
// go-exception: EXC.A3 instancePlanCache.foreach (Evict walks the shards, A3 spec §1.2)
// go-exception: EXC.A3 instancePlanCache.headNodes (the sharded map has no head nodes, A3 spec §1.2)
// go-exception: EXC.A3 instancePlanCache.createNode (an entry is built in Put, A3 spec §1.2)
pub struct InstancePlanCacheImpl {
    shards: Box<[CachePadded<ShardSlot>]>,
    shard_mask: u64,
    tot_cost: AtomicI64,
    tot_plan: AtomicI64,

    evict_mutex: Mutex<()>,
    in_evict: AtomicBool,
    soft_mem_limit: AtomicI64,
    hard_mem_limit: AtomicI64,
    /// Incremented by `delete_all` (A3 spec §3.4, the flush generation).
    flush_gen: AtomicU64,
    /// The origin of the monotonic `last_used` times.
    epoch: Instant,
}

// A3 spec §3.1 item 5: the cache is shared by every session.
const _: () = {
    // glue: compile-time check
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<InstancePlanCacheImpl>();
    send_sync::<PlanCacheValue>();
};

/// The number of shards: a power of two, at least 64, four per CPU (A3 spec §3.4).
// glue: A3 spec §3.4
fn default_shard_count() -> usize {
    let cpus = std::thread::available_parallelism().map_or(8, |n| n.get());
    (cpus * 4).max(64).next_power_of_two()
}

/// NewInstancePlanCache creates a new instance level plan cache.
// go: NewInstancePlanCache L2 (the sharded map, A3 spec §3.4)
pub fn new_instance_plan_cache(soft_mem_limit: i64, hard_mem_limit: i64) -> InstancePlanCacheImpl {
    new_instance_plan_cache_with_shards(soft_mem_limit, hard_mem_limit, default_shard_count())
}

/// [`new_instance_plan_cache`] with `shards` shards (rounded up to a power of two).
// glue: A3 spec §3.4 (tests choose the shard count)
pub fn new_instance_plan_cache_with_shards(
    soft_mem_limit: i64,
    hard_mem_limit: i64,
    shards: usize,
) -> InstancePlanCacheImpl {
    let n = shards.max(1).next_power_of_two();
    InstancePlanCacheImpl {
        shards: (0..n).map(|_| CachePadded::new(ShardSlot::new())).collect(),
        shard_mask: (n - 1) as u64,
        tot_cost: AtomicI64::new(0),
        tot_plan: AtomicI64::new(0),
        evict_mutex: Mutex::new(()),
        in_evict: AtomicBool::new(false),
        soft_mem_limit: AtomicI64::new(soft_mem_limit),
        hard_mem_limit: AtomicI64::new(hard_mem_limit),
        flush_gen: AtomicU64::new(0),
        epoch: Instant::now(),
    }
}

/// The domain's factory (Go's `init` setting `domain.NewInstancePlanCache`).
// go: init L2 (the factory is registered by the caller that starts the domain, see tidb_domain)
pub fn register_instance_plan_cache_factory() {
    tidb_domain::set_new_instance_plan_cache(|soft, hard| {
        Arc::new(new_instance_plan_cache(soft, hard)) as Arc<dyn InstancePlanCache>
    });
    crate::bindinfo::register_binding_hint_preparer();
}

/// Resets `in_evict` when the eviction ends (Go's `defer pc.inEvict.Store(false)`).
struct InEvict<'a>(&'a AtomicBool);

impl Drop for InEvict<'_> {
    // glue: Go defer
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

impl InstancePlanCacheImpl {
    /// Monotonic nanoseconds since the cache was built, at least 1 (0 is Go's zero time).
    // glue: time.Now() of lastUsed (monotonic)
    fn now(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64 + 1
    }

    /// The shard of a key: bits 32.. of its hash (the map inside the shard uses the low bits
    /// for the bucket and the top 7 for its control bytes).
    // glue: A3 spec §3.4 (shard selection)
    fn shard(&self, key: &PlanCacheKey) -> &ShardSlot {
        &self.shards[((key.hash_value() >> 32) & self.shard_mask) as usize]
    }

    /// The flush generation: a statement reads it before optimizing and passes it to
    /// [`InstancePlanCacheImpl::put`] (A3 spec §3.4).
    // glue: A3 spec §3.4 (flush generation)
    pub fn flush_generation(&self) -> u64 {
        self.flush_gen.load(Ordering::SeqCst)
    }

    /// Runs `f` on a borrowed `&PlanCacheValue` for `(key, param_types)` under a lock-free
    /// `ArcSwap` guard, avoiding both shard `RwLock` contention and `Arc<PlanCacheValue>` refcount
    /// traffic on concurrent single-key hits (`rs-native-opt`).
    ///
    /// Preserves the exact 1ms-throttled `last_used` LRU update semantics of Go's
    /// `instancePlanCache.Get`.
    // go: instancePlanCache.Get L2 (borrows &PlanCacheValue under lock-free ArcSwap shard snapshot, rs-native-opt)
    pub fn with_cached_value<R>(
        &self,
        key: &PlanCacheKey,
        param_types: &[FieldType],
        f: impl FnOnce(&PlanCacheValue) -> R,
    ) -> Option<R> {
        let guard = self.shard(key).snapshot.load();
        let plans = guard.get(key)?; // cache miss
        let entry = self.find_matching_entry(plans, param_types)?;
        Some(f(&entry.value))
    }

    /// Get gets an owned `Arc<PlanCacheValue>` according to key and paramTypes (convenience
    /// wrapper over the lock-free shard snapshot for tests and callers needing ownership).
    // glue: owned Arc<PlanCacheValue> wrapper mirroring with_cached_value
    pub fn get(
        &self,
        key: &PlanCacheKey,
        param_types: &[FieldType],
    ) -> Option<Arc<PlanCacheValue>> {
        let guard = self.shard(key).snapshot.load();
        let plans = guard.get(key)?; // cache miss
        let entry = self.find_matching_entry(plans, param_types)?;
        Some(Arc::clone(&entry.value))
    }

    // go: instancePlanCache.getPlanFromList L2 (the last_used write is throttled, A3 decision 7)
    fn find_matching_entry<'a>(
        &self,
        plans: &'a Plans,
        param_types: &[FieldType],
    ) -> Option<&'a Arc<Entry>> {
        for node in plans {
            if check_types_compatibility4_pc(&node.value.param_types, param_types) {
                // v.Plan is read-only, no need to lock
                if !self.in_evict.load(Ordering::Relaxed) {
                    let now = self.now();
                    if now > node.last_used.load(Ordering::Relaxed) + LAST_USED_GRANULARITY_NANOS {
                        node.last_used.store(now, Ordering::Relaxed); // atomically update the lastUsed field
                    }
                }
                return Some(node);
            }
        }
        None
    }

    /// Put puts the key and values into the cache. `flush_gen` is the generation read when
    /// the statement started optimizing ([`InstancePlanCacheImpl::flush_generation`]).
    /// Due to some thread-safety issues, this Put operation might fail, use the returned succ to indicate it.
    // go: instancePlanCache.Put L2 (the compatibility check and the insert under one write lock; the flush generation, A3 spec §3.4)
    pub fn put(
        &self,
        key: &PlanCacheKey,
        value: Arc<PlanCacheValue>,
        param_types: &[FieldType],
        flush_gen: u64,
    ) -> bool {
        if self.in_evict.load(Ordering::SeqCst) {
            return false; // do nothing if eviction is in progress
        }
        let v_mem = value.memory_usage();
        let hard_limit = self.hard_mem_limit.load(Ordering::SeqCst);
        if v_mem + self.tot_cost.load(Ordering::SeqCst) > hard_limit {
            return false; // do nothing if it exceeds the hard limit
        }
        let slot = self.shard(key);
        let write_guard = slot.write_lock.lock();
        if self.in_evict.load(Ordering::SeqCst) {
            return false; // do nothing if eviction is in progress
        }
        if self.flush_gen.load(Ordering::SeqCst) != flush_gen {
            return false; // the cache was flushed after this statement started optimizing
        }
        let cur = slot.snapshot.load();
        if let Some(plans) = cur.get(key)
            && plans
                .iter()
                .any(|n| check_types_compatibility4_pc(&n.value.param_types, param_types))
        {
            return false; // some other thread has inserted the same plan before
        }
        // Atomically reserve memory within hard_mem_limit before mutating the shard so
        // concurrent puts across shards never overshoot the hard limit or drift accounting.
        let hard_limit = self.hard_mem_limit.load(Ordering::SeqCst);
        let mut cur_cost = self.tot_cost.load(Ordering::SeqCst);
        loop {
            let next_cost = cur_cost.saturating_add(v_mem);
            if next_cost > hard_limit {
                return false;
            }
            match self.tot_cost.compare_exchange_weak(
                cur_cost,
                next_cost,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => cur_cost = actual,
            }
        }
        let mut next: Shard = (**cur).clone();
        next.entry(key.clone()).or_default().insert(
            0,
            Arc::new(Entry {
                value,
                last_used: CachePadded::new(AtomicU64::new(self.now())),
            }),
        );
        self.tot_plan.fetch_add(1, Ordering::SeqCst);
        let old = slot.snapshot.swap(Arc::new(next));
        drop(write_guard);
        drop(old);
        true
    }

    /// Every cached value, one shard at a time (for tests and diagnostics).
    // glue: A3 spec §5.2 (the tests read the cached plans)
    pub fn values(&self) -> Vec<Arc<PlanCacheValue>> {
        let mut v = Vec::new();
        for shard in self.shards.iter() {
            let guard = shard.snapshot.load();
            for plans in guard.values() {
                v.extend(plans.iter().map(|e| Arc::clone(&e.value)));
            }
        }
        v
    }

    /// The `last_used` of every entry (the first pass of `Evict`), one shard at a time.
    // go-part: instancePlanCache.Evict (step 1)
    fn last_used_times(&self) -> Vec<u64> {
        let mut times = Vec::with_capacity(64);
        for shard in self.shards.iter() {
            let guard = shard.snapshot.load();
            for plans in guard.values() {
                times.extend(plans.iter().map(|n| n.last_used.load(Ordering::Relaxed)));
            }
        }
        times
    }

    /// Removes the entries `remove` selects, one shard at a time; the removed values and old
    /// shard snapshots are returned to be dropped by the caller after every lock is released.
    // glue: A3 spec §3.4 (the removal of Evict / delete_all)
    fn remove_where(&self, remove: impl Fn(&Entry) -> bool) -> (Vec<Arc<Shard>>, usize) {
        let mut old_snapshots = Vec::new();
        let mut num_removed = 0usize;
        for slot in self.shards.iter() {
            let write_guard = slot.write_lock.lock();
            let cur = slot.snapshot.load();
            let any_removed = cur.values().any(|plans| plans.iter().any(|e| remove(e)));
            if !any_removed {
                continue;
            }
            let mut next: Shard = (**cur).clone();
            next.retain(|_, plans| {
                let mut i = 0;
                while i < plans.len() {
                    if remove(&plans[i]) {
                        let e = plans.remove(i);
                        self.tot_cost
                            .fetch_sub(e.value.memory_usage(), Ordering::SeqCst);
                        self.tot_plan.fetch_sub(1, Ordering::SeqCst);
                        num_removed += 1;
                    } else {
                        i += 1;
                    }
                }
                // post operation: clear empty heads
                !plans.is_empty()
            });
            let old = slot.snapshot.swap(Arc::new(next));
            drop(write_guard);
            old_snapshots.push(old);
        }
        (old_snapshots, num_removed)
    }

    /// calcEvictionThreshold: the last-used time at or before which entries are evicted
    /// (0, Go's zero time, evicts nothing).
    // go: instancePlanCache.calcEvictionThreshold L1
    fn calc_eviction_threshold(&self, last_used_times: &mut [u64]) -> u64 {
        calc_eviction_threshold(
            last_used_times,
            self.tot_cost.load(Ordering::SeqCst),
            self.soft_mem_limit.load(Ordering::SeqCst),
        )
    }
}

/// calcEvictionThreshold over the given totals (the method reads them from the cache).
// go-part: instancePlanCache.calcEvictionThreshold
pub fn calc_eviction_threshold(
    last_used_times: &mut [u64],
    tot_cost: i64,
    soft_mem_limit: i64,
) -> u64 {
    if last_used_times.is_empty() {
        return 0;
    }
    let avg_per_plan = tot_cost / last_used_times.len() as i64;
    if avg_per_plan <= 0 {
        return 0;
    }
    let mem_to_release = tot_cost - soft_mem_limit;
    // (... +avgPerPlan-1) is used to try to keep the final memory usage below the soft mem limit.
    let num_to_evict = (mem_to_release + avg_per_plan - 1) / avg_per_plan;
    if num_to_evict <= 0 {
        return 0;
    }
    last_used_times.sort_unstable();
    if (last_used_times.len() as i64) < num_to_evict {
        return 0; // for safety, avoid index-of-range panic
    }
    last_used_times[(num_to_evict - 1) as usize]
}

impl InstancePlanCache for InstancePlanCacheImpl {
    /// Evict evicts some values. There should be a background thread to perform the eviction.
    /// step 1: iterate all values to collect their last_used
    /// step 2: estimate an eviction threshold time based on all last_used values
    /// step 3: iterate all values again and evict qualified values
    // go: instancePlanCache.Evict L2 (shard by shard; the evicted plans are dropped outside the locks)
    fn evict(&self) -> (String, usize) {
        let _guard = self.evict_mutex.lock(); // make sure only one thread to trigger eviction for safety
        self.in_evict.store(true, Ordering::SeqCst);
        let _reset = InEvict(&self.in_evict);
        let (current_tot, soft_limit) = (
            self.tot_cost.load(Ordering::SeqCst),
            self.soft_mem_limit.load(Ordering::SeqCst),
        );
        if current_tot < soft_limit {
            return (
                format!(
                    "memory usage is below the soft limit, currentTot: {current_tot}, softLimit: {soft_limit}"
                ),
                0,
            );
        }
        let mut last_used_times = self.last_used_times(); // step 1
        let threshold = self.calc_eviction_threshold(&mut last_used_times); // step 2
        let detail_info = format!("evict threshold: {threshold}");
        // step 3: if lastUsed<=threshold, evict this value
        let (old_snapshots, num_evicted) =
            self.remove_where(|e| e.last_used.load(Ordering::Relaxed) <= threshold);
        drop(_reset);
        drop(_guard);
        drop(old_snapshots);
        (detail_info, num_evicted)
    }

    /// Size returns the number of plans in this plan cache.
    // go: instancePlanCache.Size L1
    fn size(&self) -> i64 {
        self.tot_plan.load(Ordering::SeqCst)
    }

    /// MemUsage returns the memory usage of this plan cache.
    // go: instancePlanCache.MemUsage L1
    fn mem_usage(&self) -> i64 {
        self.tot_cost.load(Ordering::SeqCst)
    }

    /// GetLimits gets the memory limit of this plan cache.
    // go: instancePlanCache.GetLimits L1
    fn get_limits(&self) -> (i64, i64) {
        (
            self.soft_mem_limit.load(Ordering::SeqCst),
            self.hard_mem_limit.load(Ordering::SeqCst),
        )
    }

    /// SetLimits sets the memory limit of this plan cache.
    // go: instancePlanCache.SetLimits L1
    fn set_limits(&self, soft_limit: i64, hard_limit: i64) {
        self.soft_mem_limit.store(soft_limit, Ordering::SeqCst);
        self.hard_mem_limit.store(hard_limit, Ordering::SeqCst);
    }

    /// Removes every plan (`ADMIN FLUSH INSTANCE PLAN_CACHE`, A3 decision 8): bumps the flush
    /// generation first, so that no plan optimized before the flush is put afterwards.
    // glue: A3 decision 8 (delete_all)
    fn delete_all(&self) -> usize {
        let guard = self.evict_mutex.lock();
        self.flush_gen.fetch_add(1, Ordering::SeqCst);
        let (old_snapshots, n) = self.remove_where(|_| true);
        drop(guard);
        drop(old_snapshots);
        n
    }

    // glue: Go's type assertion of the any-typed Get / Put
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}
