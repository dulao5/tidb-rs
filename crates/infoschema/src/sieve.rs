//! go-file: pkg/infoschema/sieve.go
//!
//! The SIEVE cache of infoschema v2's table cache (`Data.tableCache`). Exception A3
//! (specs/D06.3-infoschema/spec.md §5 & part2-560-spec.md §5.1): the eviction policy is Go's
//! (SIEVE, the same hand movement, the same "at most 10 evictions per `Set`"), the memory and
//! concurrency layout is Rust's:
//! - the index map is 1024-way sharded (`RwLock<HashMap<K, Arc<EntryMeta<V>>>>`), decoupled from
//!   the eviction list lock (`evict_mu: Mutex<EvictState<K, V>>`) so `get`/`contains`/`peek`
//!   never contend on `evict_mu` and never hit a per-shard snapshot entry cliff (zero 262k cliff);
//!   hot small shards (`<= 64` entries/shard, i.e. <= 64k entries total) lazily publish a wait-free
//!   `ArcSwapOption` read snapshot after quiet read streaks (invalidated under the shard write lock)
//!   while larger caches bypass snapshots with zero extra memory overhead;
//! - lock order is strictly unidirectional: `evict_mu` -> at most one `shards[i]` lock (never
//!   two shards simultaneously, never `evict_mu` while holding a shard lock);
//! - the list is a slab of nodes linked by index instead of `container/list` elements, storing
//!   `Arc<EntryMeta<V>>` directly so `evict()` scans `visited` bits under `evict_mu` without
//!   acquiring any shard read lock until the single victim removal;
//! - an entry's size is [`SieveSize`] of its key and value plus the entry/node overhead, instead
//!   of Go's reflection walk (`internal.Sizeof`, Go memory layout);
//! - Go's `ctx` / `cancel` (never read) are not kept.
//!
//! The hand of a purged cache is kept as the purged key ([`Hand::Stale`]): Go's
//! `Purge` leaves `hand` on a removed `list.Element` whose `Prev()` is nil and whose
//! `Value` is still the key, and the next `evict` starts from it.

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};

use arc_swap::{ArcSwap, ArcSwapOption};
use parking_lot::{Mutex, RwLock};

/// Number of independent index-map shards (power of 2; ~684 entries/shard at 700k tables).
const MAP_SHARDS: usize = 1_024;
/// Maximum entries in a single shard eligible for a lazy wait-free read snapshot (1024 * 64 =
/// 65,536 max entries across the cache, bounding snapshot memory while keeping hot small/medium
/// working sets wait-free under heavy multi-thread contention on a single key; large caches above
/// ~65k entries automatically bypass snapshots and use the 1024-way sharded `RwLock` with zero
/// snapshot memory overhead and zero 262k cliff).
const SNAP_MAX_SHARD_ENTRIES: usize = 64;
/// Consecutive reads against a quiet eligible shard before publishing a wait-free snapshot
/// (keeps write/churn paths completely free of map cloning).
const SNAP_PUBLISH_READS: u32 = 8;

/// The heap size of a cached key or value (exception A3: replaces Go's reflection-based
/// `internal.Sizeof`; the entry's own struct is added by [`Sieve`]).
// glue: A3 (Rust memory layout of the cache entries)
pub trait SieveSize {
    // glue: A3
    fn heap_size(&self) -> u64;
}

impl SieveSize for i64 {
    // glue: A3
    fn heap_size(&self) -> u64 {
        0
    }
}

impl SieveSize for String {
    // glue: A3
    fn heap_size(&self) -> u64 {
        self.capacity() as u64
    }
}

/// Shared entry metadata stored behind `Arc` in both the shard map and the eviction slab so
/// lock-free shard readers and `evict_mu` hand scans observe the exact same `visited` and
/// `evicted` flags.
struct EntryMeta<V> {
    value: V,
    visited: AtomicBool,
    /// Set to `true` (Release) before removing or overwriting this entry in `shards[i].map`,
    /// allowing version-bound hot-slot readers to reject evicted entries lock-free without a
    /// global eviction epoch (`rs-native-opt`).
    evicted: AtomicBool,
    /// Slab index of this entry's node in `EvictState::ll` (immutable for the entry's lifetime).
    element: usize,
    /// Cached byte size charged against `capacity` (immutable for the entry's lifetime).
    size: u64,
}

/// Borrowed handle to a resident SIEVE entry shared by `InfoSchemaV2` version-bound hot slots
/// (`rs-native-opt`). Checking [`Self::is_evicted`] guarantees the entry is still resident in
/// SIEVE without locking any shard or invalidating unrelated hot tables when cold tables evict.
// glue: crate-internal shared SIEVE entry handle for InfoSchemaV2 hot slots (rs-native-opt)
pub(crate) struct SieveEntryRef<V>(Arc<EntryMeta<V>>);

impl<V> Clone for SieveEntryRef<V> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<V> SieveEntryRef<V> {
    #[inline]
    pub(crate) fn value(&self) -> &V {
        &self.0.value
    }

    #[inline]
    pub(crate) fn is_evicted(&self) -> bool {
        self.0.evicted.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn mark_visited(&self) {
        if !self.0.visited.load(Ordering::Relaxed) {
            self.0.visited.store(true, Ordering::Relaxed);
        }
    }

    #[cfg(test)]
    pub(crate) fn strong_count(&self) -> usize {
        Arc::strong_count(&self.0)
    }

    #[cfg(test)]
    pub(crate) fn is_visited(&self) -> bool {
        self.0.visited.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn clear_visited_for_test(&self) {
        self.0.visited.store(false, Ordering::Relaxed);
    }
}

impl<V: SieveSize> EntryMeta<V> {
    // go: entry.Size L2 (A3: the Rust entry/node structs plus the heap of key and value, not Go's reflection walk)
    fn compute_size<K: SieveSize>(key: &K, value: &V) -> u64 {
        (std::mem::size_of::<Self>() + std::mem::size_of::<Node<K, V>>()) as u64
            + key.heap_size()
            + value.heap_size()
    }
}

/// A list node (Go `list.Element`): the key and shared metadata, linked by slab index.
struct Node<K, V> {
    key: K,
    meta: Arc<EntryMeta<V>>,
    /// Towards the front (Go `Element.Prev`).
    prev: Option<usize>,
    /// Towards the back (Go `Element.Next`).
    next: Option<usize>,
}

/// Where the next eviction starts.
enum Hand<K> {
    /// Go `hand == nil`: start from the back.
    None,
    /// A node in the list.
    Node(usize),
    /// A node removed by `Purge` (Go keeps the removed element): its key is looked up again,
    /// and its `Prev()` is nil.
    Stale(K),
}

/// The doubly linked list of keys (Go `container/list`), front = most recently inserted.
struct List<K, V> {
    nodes: Vec<Option<Node<K, V>>>,
    free: Vec<usize>,
    front: Option<usize>,
    back: Option<usize>,
    len: usize,
}

impl<K: Clone, V> List<K, V> {
    // glue: container/list.New
    fn new() -> Self {
        List {
            nodes: Vec::new(),
            free: Vec::new(),
            front: None,
            back: None,
            len: 0,
        }
    }

    // glue: reserve next slab index before constructing immutable EntryMeta
    fn alloc_idx(&mut self) -> usize {
        match self.free.pop() {
            Some(i) => i,
            None => {
                self.nodes.push(None);
                self.nodes.len() - 1
            }
        }
    }

    // glue: container/list.PushFront at a pre-reserved slab index
    fn push_front_at(&mut self, idx: usize, key: K, meta: Arc<EntryMeta<V>>) {
        let node = Node {
            key,
            meta,
            prev: None,
            next: self.front,
        };
        self.nodes[idx] = Some(node);
        if let Some(f) = self.front {
            self.node_mut(f).prev = Some(idx);
        } else {
            self.back = Some(idx);
        }
        self.front = Some(idx);
        self.len += 1;
    }

    // glue: container/list.Remove
    fn remove(&mut self, idx: usize) {
        let node = self.nodes[idx]
            .take()
            .expect("sieve: removing a free list node");
        match node.prev {
            Some(p) => self.node_mut(p).next = node.next,
            None => self.front = node.next,
        }
        match node.next {
            Some(n) => self.node_mut(n).prev = node.prev,
            None => self.back = node.prev,
        }
        self.free.push(idx);
        self.len -= 1;
    }

    // glue: container/list.Element.Prev
    fn prev(&self, idx: usize) -> Option<usize> {
        self.node(idx).prev
    }

    // glue: container/list.Element.Value
    fn key(&self, idx: usize) -> &K {
        &self.node(idx).key
    }

    // glue: container/list.Init
    fn init(&mut self) {
        self.nodes.clear();
        self.free.clear();
        self.front = None;
        self.back = None;
        self.len = 0;
    }

    // glue: slab access
    fn node(&self, idx: usize) -> &Node<K, V> {
        self.nodes[idx].as_ref().expect("sieve: dangling list node")
    }

    // glue: slab access
    fn node_mut(&mut self, idx: usize) -> &mut Node<K, V> {
        self.nodes[idx].as_mut().expect("sieve: dangling list node")
    }
}

/// The status callbacks of a [`Sieve`] (Go `sieveStatusHook`); the metrics implementation
/// is [`crate::metrics::SieveStatusHookImpl`].
pub trait SieveStatusHook: Send + Sync {
    // glue: Go interface method sieveStatusHook.onHit
    fn on_hit(&self);
    // glue: Go interface method sieveStatusHook.onMiss
    fn on_miss(&self);
    // glue: Go interface method sieveStatusHook.onEvict
    fn on_evict(&self);
    // glue: Go interface method sieveStatusHook.onUpdateSize
    fn on_update_size(&self, size: u64);
    // glue: Go interface method sieveStatusHook.onUpdateLimit
    fn on_update_limit(&self, limit: u64);
}

/// The hook that does nothing.
pub struct EmptySieveStatusHook;

impl SieveStatusHook for EmptySieveStatusHook {
    // go: emptySieveStatusHook.onHit L1
    fn on_hit(&self) {}

    // go: emptySieveStatusHook.onMiss L1
    fn on_miss(&self) {}

    // go: emptySieveStatusHook.onEvict L1
    fn on_evict(&self) {}

    // go: emptySieveStatusHook.onUpdateSize L1
    fn on_update_size(&self, _size: u64) {}

    // go: emptySieveStatusHook.onUpdateLimit L1
    fn on_update_limit(&self, _limit: u64) {}
}

struct HookSlot(Arc<dyn SieveStatusHook>);

struct EvictState<K, V> {
    size: u64,
    /// capacity can be set to zero for disabling infoschema v2
    capacity: u64,
    ll: List<K, V>,
    hand: Hand<K>,
}

type ShardInnerMap<K, V> = HashMap<K, Arc<EntryMeta<V>>>;

struct Shard<K, V> {
    map: RwLock<ShardInnerMap<K, V>>,
    snap: ArcSwapOption<ShardInnerMap<K, V>>,
    has_snap: AtomicBool,
    read_streak: AtomicU32,
}

impl<K, V> Shard<K, V> {
    // glue: initialize one SIEVE index shard
    fn new() -> Self {
        Self {
            map: RwLock::new(HashMap::new()),
            snap: ArcSwapOption::empty(),
            has_snap: AtomicBool::new(false),
            read_streak: AtomicU32::new(0),
        }
    }

    // glue: invalidate wait-free snapshot while holding `self.map.write()`
    #[inline]
    fn invalidate_snap_locked(&self) {
        self.read_streak.store(0, Ordering::Relaxed);
        if self.has_snap.swap(false, Ordering::AcqRel) {
            self.snap.store(None);
        }
    }

    // glue: lazily publish a wait-free read snapshot while holding `self.map.read()`
    #[inline]
    fn maybe_publish_snap_locked(&self, map: &ShardInnerMap<K, V>)
    where
        K: Eq + Hash + Clone,
    {
        if map.is_empty() || map.len() > SNAP_MAX_SHARD_ENTRIES {
            return;
        }
        if self.read_streak.fetch_add(1, Ordering::Relaxed) + 1 == SNAP_PUBLISH_READS {
            self.snap.store(Some(Arc::new(map.clone())));
            self.has_snap.store(true, Ordering::Release);
        }
    }
}

/// Sieve is an efficient turn-Key eviction algorithm for web caches.
/// See blog post https://cachemon.github.io/SIEVE-website/blog/2023/12/17/sieve-is-simpler-than-lru/
/// and also the academic paper "SIEVE is simpler than LRU"
pub struct Sieve<K, V> {
    shards: Box<[Shard<K, V>; MAP_SHARDS]>,
    evict_mu: Mutex<EvictState<K, V>>,
    shard_hasher: RandomState,
    size: AtomicU64,
    capacity: AtomicU64,
    len: AtomicUsize,
    hook: ArcSwap<HookSlot>,
}

/// newSieve creates a cache of `capacity` bytes.
// go: newSieve L1 [M-LOCK]
pub fn new_sieve<K, V>(capacity: u64) -> Sieve<K, V>
where
    K: Eq + Hash + Clone + SieveSize,
    V: Clone + SieveSize,
{
    Sieve {
        shards: Box::new(std::array::from_fn(|_| Shard::new())),
        evict_mu: Mutex::new(EvictState {
            size: 0,
            capacity,
            ll: List::new(),
            hand: Hand::None,
        }),
        shard_hasher: RandomState::new(),
        size: AtomicU64::new(0),
        capacity: AtomicU64::new(capacity),
        len: AtomicUsize::new(0),
        hook: ArcSwap::from_pointee(HookSlot(Arc::new(EmptySieveStatusHook))),
    }
}

impl<K, V> Sieve<K, V>
where
    K: Eq + Hash + Clone + SieveSize,
    V: Clone + SieveSize,
{
    // glue: shard hash mapping key to one of MAP_SHARDS buckets
    #[inline]
    fn shard_of(&self, key: &K) -> usize {
        (self.shard_hasher.hash_one(key) as usize) & (MAP_SHARDS - 1)
    }

    // go: Sieve.SetStatusHook L1 [M-LOCK]
    pub fn set_status_hook(&self, hook: Box<dyn SieveStatusHook>) {
        self.hook.store(Arc::new(HookSlot(Arc::from(hook))));
    }

    // go: Sieve.SetCapacity L1 [M-LOCK]
    pub fn set_capacity(&self, capacity: u64) {
        let mut ev = self.evict_mu.lock();
        ev.capacity = capacity;
        self.capacity.store(capacity, Ordering::Release);
        self.hook.load().0.on_update_limit(capacity);
    }

    // go: Sieve.SetCapacityAndWaitEvict L1 [M-LOCK]
    pub fn set_capacity_and_wait_evict(&self, capacity: u64) {
        self.set_capacity(capacity);
        loop {
            let mut ev = self.evict_mu.lock();
            if ev.size <= ev.capacity {
                break;
            }
            let hook = self.hook.load();
            let mut i = 0;
            while ev.size > ev.capacity && i < 10 {
                self.evict_one(&mut ev, &*hook.0);
                i += 1;
            }
            self.len.store(ev.ll.len, Ordering::Release);
        }
    }

    // go: Sieve.Capacity L1 [M-LOCK]
    pub fn capacity(&self) -> u64 {
        self.capacity.load(Ordering::Acquire)
    }

    // go: Sieve.Set L1 [M-LOCK]
    pub fn set(&self, key: K, value: V) {
        let shard = self.shard_of(&key);
        let mut ev = self.evict_mu.lock();

        let existing = self.shards[shard]
            .map
            .read()
            .get(&key)
            .map(|m| (m.element, m.size));
        if let Some((element, size)) = existing {
            let new_meta = Arc::new(EntryMeta {
                value,
                visited: AtomicBool::new(true),
                evicted: AtomicBool::new(false),
                element,
                size,
            });
            ev.ll.node_mut(element).meta = Arc::clone(&new_meta);
            let mut map = self.shards[shard].map.write();
            if let Some(old) = map.insert(key, new_meta) {
                old.evicted.store(true, Ordering::Release);
            }
            self.shards[shard].invalidate_snap_locked();
            return;
        }

        let hook = self.hook.load();
        let mut i = 0;
        while ev.size > ev.capacity && i < 10 {
            self.evict_one(&mut ev, &*hook.0);
            i += 1;
        }

        let entry_size = EntryMeta::compute_size(&key, &value);
        ev.size += entry_size; // calculate the size first without putting to the list.
        self.size.store(ev.size, Ordering::Release);
        hook.0.on_update_size(ev.size);

        let idx = ev.ll.alloc_idx();
        let meta = Arc::new(EntryMeta {
            value,
            visited: AtomicBool::new(false),
            evicted: AtomicBool::new(false),
            element: idx,
            size: entry_size,
        });
        ev.ll.push_front_at(idx, key.clone(), Arc::clone(&meta));
        {
            let mut map = self.shards[shard].map.write();
            if let Some(old) = map.insert(key, meta) {
                old.evicted.store(true, Ordering::Release);
            }
            self.shards[shard].invalidate_snap_locked();
        }
        self.len.store(ev.ll.len, Ordering::Release);
    }

    /// Looks up `key` and returns the shared [`SieveEntryRef`] (observing SIEVE visited/metrics
    /// hooks identically to [`Self::get`]) so `InfoSchemaV2` hot slots can share the entry and
    /// check its per-entry `evicted` flag lock-free (`rs-native-opt`).
    // glue: shared entry-handle lookup for InfoSchemaV2 version-bound hot slots (rs-native-opt)
    pub(crate) fn get_entry_ref(&self, key: &K) -> Option<SieveEntryRef<V>> {
        let shard = &self.shards[self.shard_of(key)];
        let entry = {
            let snap_guard = shard.snap.load();
            if let Some(map) = snap_guard.as_deref() {
                map.get(key).map(|meta| {
                    if !meta.visited.load(Ordering::Relaxed) {
                        meta.visited.store(true, Ordering::Relaxed);
                    }
                    SieveEntryRef(Arc::clone(meta))
                })
            } else {
                let map = shard.map.read();
                let res = map.get(key).map(|meta| {
                    if !meta.visited.load(Ordering::Relaxed) {
                        meta.visited.store(true, Ordering::Relaxed);
                    }
                    SieveEntryRef(Arc::clone(meta))
                });
                shard.maybe_publish_snap_locked(&map);
                res
            }
        };
        let hook = self.hook.load();
        if entry.is_some() {
            hook.0.on_hit();
        } else {
            hook.0.on_miss();
        }
        entry
    }

    /// Conditional cache lookup that marks `visited` and records a cache hit ONLY when the key
    /// is present AND `accept(&meta.value)` returns `true`; misses and rejected entries (e.g.,
    /// views falling back to the async loader) leave `visited` and hit/miss counters untouched so
    /// the subsequent `table_by_name` lookup records the exact single hit/miss (`#1600` R2).
    // glue: conditional SIEVE entry lookup avoiding duplicate hit/miss/visited accounting (rs-native-opt)
    pub(crate) fn get_entry_ref_if(
        &self,
        key: &K,
        accept: impl FnOnce(&V) -> bool,
    ) -> Option<SieveEntryRef<V>> {
        let shard = &self.shards[self.shard_of(key)];
        let entry = {
            let snap_guard = shard.snap.load();
            if let Some(map) = snap_guard.as_deref() {
                map.get(key).and_then(|meta| {
                    if !accept(&meta.value) {
                        return None;
                    }
                    if !meta.visited.load(Ordering::Relaxed) {
                        meta.visited.store(true, Ordering::Relaxed);
                    }
                    Some(SieveEntryRef(Arc::clone(meta)))
                })
            } else {
                let map = shard.map.read();
                let res = map.get(key).and_then(|meta| {
                    if !accept(&meta.value) {
                        return None;
                    }
                    if !meta.visited.load(Ordering::Relaxed) {
                        meta.visited.store(true, Ordering::Relaxed);
                    }
                    Some(SieveEntryRef(Arc::clone(meta)))
                });
                shard.maybe_publish_snap_locked(&map);
                res
            }
        };
        if entry.is_some() {
            self.hook.load().0.on_hit();
        }
        entry
    }

    /// Records a cache hit through the installed [`SieveStatusHook`] when served from an
    /// `InfoSchemaV2` version-bound hot slot (`rs-native-opt`).
    // glue: keep SIEVE hit metrics exact on InfoSchemaV2 hot-slot hits (rs-native-opt)
    #[inline]
    pub(crate) fn record_hit(&self) {
        self.hook.load().0.on_hit();
    }

    // go: Sieve.Get L1 [M-LOCK]
    pub fn get(&self, key: &K) -> Option<V> {
        let shard = &self.shards[self.shard_of(key)];
        let val = {
            let snap_guard = shard.snap.load();
            if let Some(map) = snap_guard.as_deref() {
                map.get(key).map(|meta| {
                    if !meta.visited.load(Ordering::Relaxed) {
                        meta.visited.store(true, Ordering::Relaxed);
                    }
                    meta.value.clone()
                })
            } else {
                let map = shard.map.read();
                let res = map.get(key).map(|meta| {
                    if !meta.visited.load(Ordering::Relaxed) {
                        meta.visited.store(true, Ordering::Relaxed);
                    }
                    meta.value.clone()
                });
                shard.maybe_publish_snap_locked(&map);
                res
            }
        };
        let hook = self.hook.load();
        if val.is_some() {
            hook.0.on_hit();
        } else {
            hook.0.on_miss();
        }
        val
    }

    // go: Sieve.Remove L1 [M-LOCK]
    pub fn remove(&self, key: &K) -> bool {
        let shard = self.shard_of(key);
        let mut ev = self.evict_mu.lock();

        let element = self.shards[shard].map.read().get(key).map(|m| m.element);
        if let Some(element) = element {
            // if the element to be removed is the hand,
            // then move the hand to the previous one.
            if matches!(ev.hand, Hand::Node(h) if h == element) {
                ev.hand = match ev.ll.prev(element) {
                    Some(p) => Hand::Node(p),
                    None => Hand::None,
                };
            }

            let hook = self.hook.load();
            self.remove_entry(&mut ev, shard, key, &*hook.0);
            self.len.store(ev.ll.len, Ordering::Release);
            return true;
        }

        false
    }

    /// Removes all entries whose key satisfies `pred`, batching per shard so `evict_mu`,
    /// `shard.map.write()`, snapshot invalidation, and hook updates happen once per 64-entry chunk
    /// instead of per key, and dropping removed values strictly outside all locks (used by S6b
    /// generation GC to avoid stalling concurrent readers).
    // glue: S6b rs-native-opt batched O(cache_len) eviction on generation drop
    pub(crate) fn remove_where(&self, mut pred: impl FnMut(&K) -> bool) -> usize {
        const REMOVE_CHUNK: usize = 64;
        let mut total_removed = 0usize;
        let mut shard_keys: Vec<K> = Vec::new();
        for shard in 0..MAP_SHARDS {
            shard_keys.clear();
            {
                let map = self.shards[shard].map.read();
                for k in map.keys() {
                    if pred(k) {
                        shard_keys.push(k.clone());
                    }
                }
            }
            if shard_keys.is_empty() {
                continue;
            }
            for chunk in shard_keys.chunks(REMOVE_CHUNK) {
                let mut to_drop: Vec<Arc<EntryMeta<V>>> = Vec::with_capacity(chunk.len());
                {
                    let mut ev = self.evict_mu.lock();
                    {
                        let mut map = self.shards[shard].map.write();
                        for k in chunk {
                            if let Some(meta) = map.remove(k) {
                                meta.evicted.store(true, Ordering::Release);
                                to_drop.push(meta);
                            }
                        }
                        if !to_drop.is_empty() {
                            self.shards[shard].invalidate_snap_locked();
                        }
                    }
                    if !to_drop.is_empty() {
                        for meta in &to_drop {
                            let element = meta.element;
                            if matches!(ev.hand, Hand::Node(h) if h == element) {
                                ev.hand = match ev.ll.prev(element) {
                                    Some(p) => Hand::Node(p),
                                    None => Hand::None,
                                };
                            }
                            if ev.ll.nodes.get(element).is_some_and(Option::is_some) {
                                ev.ll.remove(element);
                            }
                            ev.size -= meta.size;
                        }
                        self.size.store(ev.size, Ordering::Release);
                        self.len.store(ev.ll.len, Ordering::Release);
                        let hook = self.hook.load();
                        hook.0.on_update_size(ev.size);
                        total_removed += to_drop.len();
                    }
                }
                // Drop removed `EntryMeta<V>` (and thus `TableRef` / `CachedTableImpl`) strictly
                // outside `evict_mu` and `shard.map`.
                drop(to_drop);
            }
        }
        total_removed
    }

    // go: Sieve.Contains L1 [M-LOCK]
    pub fn contains(&self, key: &K) -> bool {
        let shard = &self.shards[self.shard_of(key)];
        let snap_guard = shard.snap.load();
        if let Some(map) = snap_guard.as_deref() {
            return map.contains_key(key);
        }
        let map = shard.map.read();
        let res = map.contains_key(key);
        shard.maybe_publish_snap_locked(&map);
        res
    }

    // go: Sieve.Peek L1 [M-LOCK]
    pub fn peek(&self, key: &K) -> Option<V> {
        let shard = &self.shards[self.shard_of(key)];
        let snap_guard = shard.snap.load();
        if let Some(map) = snap_guard.as_deref() {
            return map.get(key).map(|meta| meta.value.clone());
        }
        let map = shard.map.read();
        let res = map.get(key).map(|meta| meta.value.clone());
        shard.maybe_publish_snap_locked(&map);
        res
    }

    // go: Sieve.Size L1 [M-LOCK]
    pub fn size(&self) -> u64 {
        self.size.load(Ordering::Acquire)
    }

    // go: Sieve.Len L1 [M-LOCK]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    /// Whether the cache has no entry (`Len() == 0`).
    // glue: clippy len_without_is_empty
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // go: Sieve.Purge L1 [M-LOCK]
    pub fn purge(&self) {
        let mut ev = self.evict_mu.lock();

        // Go's hand keeps pointing at its (now removed) element.
        if let Hand::Node(h) = ev.hand {
            let key = ev.ll.key(h).clone();
            ev.hand = Hand::Stale(key);
        }
        let hook = self.hook.load();
        for shard in 0..MAP_SHARDS {
            let drained: Vec<Arc<EntryMeta<V>>> = {
                let mut map = self.shards[shard].map.write();
                self.shards[shard].invalidate_snap_locked();
                if map.is_empty() {
                    continue;
                }
                map.drain()
                    .map(|(_, m)| {
                        m.evicted.store(true, Ordering::Release);
                        m
                    })
                    .collect()
            };
            for meta in drained {
                if ev.ll.nodes.get(meta.element).is_some_and(Option::is_some) {
                    ev.ll.remove(meta.element);
                }
                ev.size -= meta.size;
                self.size.store(ev.size, Ordering::Release);
                hook.0.on_update_size(ev.size);
            }
        }

        ev.ll.init();
        self.len.store(0, Ordering::Release);
    }

    /// Close purges the cache (Go also cancels the unused context).
    // go: Sieve.Close L1
    pub fn close(&self) {
        self.purge();
    }

    // go: Sieve.removeEntry L1
    fn remove_entry(
        &self,
        ev: &mut EvictState<K, V>,
        shard: usize,
        key: &K,
        hook: &dyn SieveStatusHook,
    ) {
        let removed = {
            let mut map = self.shards[shard].map.write();
            let r = map.remove(key);
            if let Some(ref meta) = r {
                meta.evicted.store(true, Ordering::Release);
                self.shards[shard].invalidate_snap_locked();
            }
            r
        };
        let Some(meta) = removed else {
            return;
        };
        if ev.ll.nodes.get(meta.element).is_some_and(Option::is_some) {
            ev.ll.remove(meta.element);
        }
        ev.size -= meta.size;
        self.size.store(ev.size, Ordering::Release);
        hook.on_update_size(ev.size);
    }

    // go: Sieve.evict L1
    fn evict_one(&self, ev: &mut EvictState<K, V>, hook: &dyn SieveStatusHook) {
        // if o is nil, then assign it to the tail element in the list
        let (mut o, mut key, mut meta) = match &ev.hand {
            Hand::Node(h) => {
                let n = ev.ll.node(*h);
                (Some(*h), n.key.clone(), Arc::clone(&n.meta))
            }
            Hand::Stale(k) => {
                let shard = self.shard_of(k);
                let found = self.shards[shard].map.read().get(k).map(Arc::clone);
                let Some(m) = found else {
                    panic!("sieve: evicting non-existent element");
                };
                (None, k.clone(), m)
            }
            Hand::None => {
                let b = ev.ll.back.expect("sieve: evicting from an empty list");
                let n = ev.ll.node(b);
                (Some(b), n.key.clone(), Arc::clone(&n.meta))
            }
        };

        while meta.visited.load(Ordering::Relaxed) {
            meta.visited.store(false, Ordering::Relaxed);
            // A stale (purged) element's Prev() is nil.
            o = match o.and_then(|x| ev.ll.prev(x)) {
                Some(p) => Some(p),
                None => ev.ll.back,
            };
            let x = o.expect("sieve: evicting from an empty list");
            let n = ev.ll.node(x);
            key = n.key.clone();
            meta = Arc::clone(&n.meta);
        }

        ev.hand = match o.and_then(|x| ev.ll.prev(x)) {
            Some(p) => Hand::Node(p),
            None => Hand::None,
        };
        let shard = self.shard_of(&key);
        self.remove_entry(ev, shard, &key, hook);
        hook.on_evict();
    }
}

#[cfg(test)]
mod tests {
    //! go-file: pkg/infoschema/sieve_test.go
    use super::*;

    const MB: u64 = 1024 * 1024;

    fn entry_size() -> u64 {
        (std::mem::size_of::<EntryMeta<i64>>() + std::mem::size_of::<Node<i64, i64>>()) as u64
    }

    #[test]
    fn s3_sieve_sharded_linearizability_and_beyond_262k() {
        let cache = new_sieve::<i64, i64>(10 * MB);
        cache.set(1, 100);
        // Find a second key that hashes to a different shard to verify shard isolation.
        let s1 = cache.shard_of(&1);
        let other_key = (2..100_000i64).find(|k| cache.shard_of(k) != s1).unwrap();
        let s2 = cache.shard_of(&other_key);
        assert_ne!(s1, s2);
        cache.set(other_key, 200);

        assert_eq!(cache.get(&1), Some(100));
        assert!(cache.contains(&1));
        assert_eq!(cache.peek(&other_key), Some(200));
        assert_eq!(cache.len(), 2);

        // Warm shard s1 past SNAP_PUBLISH_READS to verify lazy wait-free snapshot publication,
        // then verify Set/Remove/Purge invalidate it immediately with linearizable visibility.
        for _ in 0..=SNAP_PUBLISH_READS {
            assert_eq!(cache.get(&1), Some(100));
        }
        assert!(cache.shards[s1].has_snap.load(Ordering::Acquire));

        // Overwriting another shard leaves shard s1's snapshot intact.
        cache.set(other_key, 201);
        assert!(cache.shards[s1].has_snap.load(Ordering::Acquire));
        assert_eq!(cache.get(&1), Some(100));
        assert_eq!(cache.peek(&other_key), Some(201));

        // Overwrite existing key invalidates shard s1's snapshot and is immediately visible.
        let sz_before = cache.size();
        cache.set(1, 101);
        assert!(!cache.shards[s1].has_snap.load(Ordering::Acquire));
        assert_eq!(cache.size(), sz_before);
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get(&1), Some(101));
        assert_eq!(cache.peek(&1), Some(101));

        // Re-publish snapshot on s1, then verify Remove invalidates it immediately.
        for _ in 0..=SNAP_PUBLISH_READS {
            assert_eq!(cache.get(&1), Some(101));
        }
        assert!(cache.shards[s1].has_snap.load(Ordering::Acquire));
        assert!(cache.remove(&1));
        assert!(!cache.shards[s1].has_snap.load(Ordering::Acquire));
        assert_eq!(cache.get(&1), None);
        assert!(!cache.contains(&1));
        assert_eq!(cache.len(), 1);

        // Re-publish snapshot on s2, then verify Purge invalidates it immediately.
        for _ in 0..=SNAP_PUBLISH_READS {
            assert_eq!(cache.get(&other_key), Some(201));
        }
        assert!(cache.shards[s2].has_snap.load(Ordering::Acquire));
        cache.purge();
        assert!(!cache.shards[s2].has_snap.load(Ordering::Acquire));
        assert_eq!(cache.get(&other_key), None);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.size(), 0);
        cache.close();

        // Populate beyond the old 64 * 4096 = 262,144 snapshot cliff: every shard stays bounded
        // and bypasses snapshots (> SNAP_MAX_SHARD_ENTRIES per shard -> 0 snapshot memory).
        let big = new_sieve::<i64, i64>(1 << 40);
        let total = 275_000i64;
        for k in 0..total {
            big.set(k, k * 3);
        }
        assert_eq!(big.len(), total as usize);
        let max_shard = big.shards.iter().map(|s| s.map.read().len()).max().unwrap();
        assert!(
            max_shard < 1_024,
            "1024-shard distribution should stay well below 1024 entries/shard at 275k (got {max_shard})"
        );
        for probe in [0, 1, 123_456, 262_144, 274_999] {
            for _ in 0..=SNAP_PUBLISH_READS {
                assert_eq!(big.get(&probe), Some(probe * 3));
            }
            assert!(
                !big.shards[big.shard_of(&probe)]
                    .has_snap
                    .load(Ordering::Acquire),
                "shards above SNAP_MAX_SHARD_ENTRIES must not allocate snapshot copies"
            );
        }
        big.close();
    }

    #[test]
    fn test_get_and_set() {
        let items: Vec<i64> = (1..=10).collect();
        let cache = new_sieve::<i64, i64>(10 * MB);
        for &v in &items {
            cache.set(v, v * 10);
        }
        for &v in &items {
            assert_eq!(cache.get(&v), Some(v * 10));
        }
        cache.close();
    }

    #[test]
    fn test_remove() {
        let cache = new_sieve::<i64, i64>(10 * MB);
        cache.set(1, 10);
        assert_eq!(cache.get(&1), Some(10));
        // After removing the key, it should not be found
        assert!(cache.remove(&1));
        assert_eq!(cache.get(&1), None);
        // This should not panic
        assert!(!cache.remove(&-1));
        cache.close();
    }

    #[test]
    fn test_sieve_policy() {
        let cache = new_sieve::<i64, i64>(10 * entry_size());
        let one_hit_wonders = [1, 2, 3, 4, 5];
        let popular_objects = [6, 7, 8, 9, 10];
        // add objects to the cache
        for &v in one_hit_wonders.iter().chain(&popular_objects) {
            cache.set(v, v);
        }
        // hit popular objects
        for v in &popular_objects {
            assert!(cache.get(v).is_some());
        }
        // add another objects to the cache
        for &v in &one_hit_wonders {
            cache.set(v * 10, v * 10);
        }
        // check popular objects are not evicted
        for v in &popular_objects {
            assert!(cache.get(v).is_some());
        }
        cache.close();
    }

    #[test]
    fn test_contains() {
        let cache = new_sieve::<String, String>(10 * MB);
        assert!(!cache.contains(&"hello".to_owned()));
        cache.set("hello".to_owned(), "world".to_owned());
        assert!(cache.contains(&"hello".to_owned()));
        cache.close();
    }

    #[test]
    fn test_cache_size() {
        let sz = entry_size();
        let cache = new_sieve::<i64, i64>(10 * MB);
        assert_eq!(cache.size(), 0);
        cache.set(1, 1);
        assert_eq!(cache.size(), sz);
        // duplicated keys only update the recent-ness of the key and value
        cache.set(1, 1);
        assert_eq!(cache.size(), sz);
        cache.set(2, 2);
        assert_eq!(cache.size(), 2 * sz);
        cache.close();
    }

    #[test]
    fn test_purge() {
        let cache = new_sieve::<i64, i64>(10 * MB);
        cache.set(1, 1);
        cache.set(2, 2);
        assert_eq!(cache.len(), 2);
        cache.purge();
        assert_eq!(cache.len(), 0);
        cache.close();
    }

    #[test]
    fn d161_sieve_concurrent_stress() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::{Arc, Barrier};

        struct CountingHook {
            hits: AtomicU64,
            misses: AtomicU64,
            evicts: AtomicU64,
            last_size: AtomicU64,
        }
        impl SieveStatusHook for CountingHook {
            fn on_hit(&self) {
                self.hits.fetch_add(1, Ordering::Relaxed);
            }
            fn on_miss(&self) {
                self.misses.fetch_add(1, Ordering::Relaxed);
            }
            fn on_evict(&self) {
                self.evicts.fetch_add(1, Ordering::Relaxed);
            }
            fn on_update_size(&self, size: u64) {
                self.last_size.store(size, Ordering::Relaxed);
            }
            fn on_update_limit(&self, _limit: u64) {}
        }

        let hook_stats = Arc::new(CountingHook {
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evicts: AtomicU64::new(0),
            last_size: AtomicU64::new(0),
        });
        struct ArcHook(Arc<CountingHook>);
        impl SieveStatusHook for ArcHook {
            fn on_hit(&self) {
                self.0.on_hit();
            }
            fn on_miss(&self) {
                self.0.on_miss();
            }
            fn on_evict(&self) {
                self.0.on_evict();
            }
            fn on_update_size(&self, size: u64) {
                self.0.on_update_size(size);
            }
            fn on_update_limit(&self, limit: u64) {
                self.0.on_update_limit(limit);
            }
        }

        #[derive(Clone)]
        struct ArcVal(#[allow(dead_code)] Arc<i64>);
        impl SieveSize for ArcVal {
            fn heap_size(&self) -> u64 {
                8
            }
        }
        let arc_entry_size = (std::mem::size_of::<EntryMeta<ArcVal>>()
            + std::mem::size_of::<Node<i64, ArcVal>>()) as u64
            + 8;
        let cache = Arc::new(new_sieve::<i64, ArcVal>(64 * arc_entry_size));
        cache.set_status_hook(Box::new(ArcHook(Arc::clone(&hook_stats))));
        for k in 1..=64i64 {
            cache.set(k, ArcVal(Arc::new(k)));
        }

        let threads = 8usize;
        let barrier = Arc::new(Barrier::new(threads));
        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let c = Arc::clone(&cache);
            let b = Arc::clone(&barrier);
            let hs = Arc::clone(&hook_stats);
            handles.push(std::thread::spawn(move || {
                b.wait();
                if t < 6 {
                    for i in 0..20_000usize {
                        let k = ((i + t * 11) % 80 + 1) as i64;
                        let _ = c.get(&k);
                        if i % 512 == 0 {
                            let _ = c.contains(&k);
                            let _ = c.peek(&k);
                            let _ = c.len();
                        }
                    }
                } else if t == 6 {
                    for i in 0..2_000usize {
                        let k = ((i % 96) + 1) as i64;
                        c.set(k, ArcVal(Arc::new(k)));
                        if i % 17 == 0 {
                            c.remove(&k);
                        }
                    }
                } else {
                    // Do NOT call `purge()` concurrently with over-capacity `set()`: Go v8.5.8
                    // `pkg/infoschema/sieve.go:220` (`Purge`) intentionally leaves `hand` pointing
                    // at a removed element (`Hand::Stale`), so a subsequent eviction panics if
                    // that key is absent. Production only calls `Purge` from `Close` (tested below
                    // after writers join). Exercise concurrent capacity adjustments and hook swaps.
                    for i in 0..32usize {
                        let cap = if i % 2 == 0 {
                            48 * arc_entry_size
                        } else {
                            64 * arc_entry_size
                        };
                        c.set_capacity_and_wait_evict(cap);
                        c.set_status_hook(Box::new(ArcHook(Arc::clone(&hs))));
                        std::thread::yield_now();
                    }
                }
            }));
        }
        for h in handles {
            h.join().expect("sieve stress worker panicked");
        }
        assert_eq!(cache.size(), cache.len() as u64 * arc_entry_size);
        assert!(
            hook_stats.hits.load(Ordering::Relaxed) + hook_stats.misses.load(Ordering::Relaxed) > 0
        );
        cache.close();
        assert_eq!(cache.size(), 0);
        assert_eq!(cache.len(), 0);
    }

    /// D16.1 PR-1 microbenchmark (`cargo test --release -p tidb-infoschema --lib sieve::tests::d161_bench_sieve_get -- --ignored --nocapture`).
    #[test]
    #[ignore]
    fn d161_bench_sieve_get() {
        use std::hint::black_box;
        use std::sync::{Arc, Barrier};
        use std::time::Instant;

        #[derive(Clone)]
        struct ArcVal(#[allow(dead_code)] Arc<i64>);
        impl SieveSize for ArcVal {
            fn heap_size(&self) -> u64 {
                8
            }
        }

        for &(hook_label, with_metrics_hook) in &[("metrics-hook", true), ("noop-hook", false)] {
            let cache = Arc::new(new_sieve::<i64, ArcVal>(10 * MB));
            if with_metrics_hook {
                cache.set_status_hook(Box::new(crate::metrics::new_sieve_status_hook_impl()));
            }
            for k in 1..=64i64 {
                cache.set(k, ArcVal(Arc::new(k)));
            }

            let ops_per_thread = 1_000_000usize;
            for &(label, key_mask) in &[("1-hot-key", 1i64), ("64-keys", 64i64)] {
                for &n_threads in &[1usize, 4, 8] {
                    let barrier = Arc::new(Barrier::new(n_threads + 1));
                    let mut handles = Vec::with_capacity(n_threads);
                    for t in 0..n_threads {
                        let c = Arc::clone(&cache);
                        let b = Arc::clone(&barrier);
                        handles.push(std::thread::spawn(move || {
                            b.wait();
                            let mut sum = 0i64;
                            for i in 0..ops_per_thread {
                                let k = ((i + t * 13) as i64 % key_mask) + 1;
                                if let Some(v) = c.get(&k) {
                                    sum = sum.wrapping_add(*v.0);
                                }
                            }
                            black_box(sum)
                        }));
                    }
                    barrier.wait();
                    let start = Instant::now();
                    for h in handles {
                        black_box(h.join().unwrap());
                    }
                    let elapsed = start.elapsed();
                    let total_ops = (n_threads * ops_per_thread) as f64;
                    let mops = total_ops / elapsed.as_secs_f64() / 1e6;
                    let ns_per_op = elapsed.as_nanos() as f64 / total_ops;
                    println!(
                        "BENCH Sieve::get [{hook_label}][{label}] t={n_threads}: {mops:.2} Mops/s ({ns_per_op:.1} ns/op aggregate, {:.1} ns/op/thread)",
                        ns_per_op * n_threads as f64
                    );
                }
            }
            cache.close();
        }
    }

    /// D16.1 PR-1 churn microbenchmark (interleaved miss+set+3*get at N=1k/10k/50k,
    /// `cargo test --profile release-checked -p tidb-infoschema --lib sieve::tests::d161_bench_sieve_churn -- --ignored --nocapture`).
    #[test]
    #[ignore]
    fn d161_bench_sieve_churn() {
        use std::hint::black_box;
        use std::time::Instant;

        for &n in &[1_000i64, 10_000, 50_000] {
            let cache = new_sieve::<i64, i64>(1 << 40);
            for k in 0..n {
                cache.set(k, k);
            }
            let t = Instant::now();
            let mut sum = 0i64;
            for i in 0..2_000i64 {
                let k = n + i;
                let _ = black_box(cache.get(&k));
                cache.set(k, k);
                for j in 0..3 {
                    if let Some(v) = cache.get(&((i * 7 + j) % n)) {
                        sum = sum.wrapping_add(v);
                    }
                }
            }
            black_box(sum);
            println!(
                "BENCH Sieve churn n={n}: {:.2} us/iter",
                t.elapsed().as_secs_f64() * 1e6 / 2_000.0
            );
            cache.close();
        }
    }
}
