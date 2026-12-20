//! go-file: pkg/infoschema/sieve.go
//!
//! The SIEVE cache of infoschema v2's table cache (`Data.tableCache`). Exception A3
//! (specs/D06.3-infoschema/spec.md §5): the eviction policy is Go's (SIEVE, the same hand
//! movement, the same "at most 10 evictions per `Set`"), the memory layout is Rust's:
//! - the list is a slab of nodes linked by index instead of `container/list` elements;
//! - an entry's size is [`SieveSize`] of its key and value plus the entry itself, instead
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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arc_swap::{ArcSwap, ArcSwapOption};
use parking_lot::Mutex;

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

/// Shared read-side slot so wait-free `read_snap` hits update the exact same
/// `visited` flag observed by SIEVE eviction under `mu`.
struct SharedSlot<V> {
    value: V,
    visited: AtomicBool,
}

/// entry holds the key and value of a cache entry.
struct Entry<K, V> {
    key: K,
    slot: Arc<SharedSlot<V>>,
    /// The node of the entry in the list.
    element: usize,
    size: u64,
}

impl<K: SieveSize, V: SieveSize> Entry<K, V> {
    // go: entry.Size L2 (A3: the Rust entry's struct plus the heap of key and value, not Go's reflection walk)
    fn size(&mut self) -> u64 {
        if self.size == 0 {
            let size = std::mem::size_of::<Self>() as u64
                + std::mem::size_of::<SharedSlot<V>>() as u64
                + self.key.heap_size()
                + self.slot.value.heap_size();
            if size > 0 {
                self.size = size;
            }
        }
        self.size
    }
}

/// A list node (Go `list.Element`): the key, linked by slab index.
struct Node<K> {
    key: K,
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
struct List<K> {
    nodes: Vec<Option<Node<K>>>,
    free: Vec<usize>,
    front: Option<usize>,
    back: Option<usize>,
    len: usize,
}

impl<K: Clone> List<K> {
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

    // glue: container/list.PushFront
    fn push_front(&mut self, key: K) -> usize {
        let node = Node {
            key,
            prev: None,
            next: self.front,
        };
        let idx = match self.free.pop() {
            Some(i) => {
                self.nodes[i] = Some(node);
                i
            }
            None => {
                self.nodes.push(Some(node));
                self.nodes.len() - 1
            }
        };
        if let Some(f) = self.front {
            self.node_mut(f).prev = Some(idx);
        } else {
            self.back = Some(idx);
        }
        self.front = Some(idx);
        self.len += 1;
        idx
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
    fn node(&self, idx: usize) -> &Node<K> {
        self.nodes[idx].as_ref().expect("sieve: dangling list node")
    }

    // glue: slab access
    fn node_mut(&mut self, idx: usize) -> &mut Node<K> {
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

type SieveReadSnap<K, V> = HashMap<K, Arc<SharedSlot<V>>>;

struct Inner<K, V> {
    size: u64,
    /// capacity can be set to zero for disabling infoschema v2
    capacity: u64,
    shards: Box<[HashMap<K, Entry<K, V>>; SNAP_SHARDS]>,
    ll: List<K>,
    hand: Hand<K>,
    reads_since_write: [u64; SNAP_SHARDS],
}

/// Sieve is an efficient turn-Key eviction algorithm for web caches.
/// See blog post https://cachemon.github.io/SIEVE-website/blog/2023/12/17/sieve-is-simpler-than-lru/
/// and also the academic paper "SIEVE is simpler than LRU"
pub struct Sieve<K, V> {
    mu: Mutex<Inner<K, V>>,
    shard_hasher: RandomState,
    read_snaps: Box<[ArcSwapOption<SieveReadSnap<K, V>>; SNAP_SHARDS]>,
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
        mu: Mutex::new(Inner {
            size: 0,
            capacity,
            shards: Box::new(std::array::from_fn(|_| HashMap::new())),
            ll: List::new(),
            hand: Hand::None,
            reads_since_write: [0; SNAP_SHARDS],
        }),
        shard_hasher: RandomState::new(),
        read_snaps: Box::new(std::array::from_fn(|_| ArcSwapOption::empty())),
        len: AtomicUsize::new(0),
        hook: ArcSwap::from_pointee(HookSlot(Arc::new(EmptySieveStatusHook))),
    }
}

impl<K, V> Sieve<K, V>
where
    K: Eq + Hash + Clone + SieveSize,
    V: Clone + SieveSize,
{
    #[inline]
    fn shard_of(&self, key: &K) -> usize {
        (self.shard_hasher.hash_one(key) as usize) & (SNAP_SHARDS - 1)
    }

    #[inline]
    fn invalidate_shard(&self, s: &mut Inner<K, V>, shard: usize) {
        s.reads_since_write[shard] = 0;
        if self.read_snaps[shard].load().is_some() {
            self.read_snaps[shard].store(None);
        }
    }

    fn invalidate_all_shards(&self, s: &mut Inner<K, V>) {
        for shard in 0..SNAP_SHARDS {
            self.invalidate_shard(s, shard);
        }
    }

    #[inline]
    fn maybe_publish_shard(&self, s: &mut Inner<K, V>, shard: usize) {
        let shard_len = s.shards[shard].len();
        s.reads_since_write[shard] = s.reads_since_write[shard].saturating_add(1);
        let threshold = SNAP_BUILD_THRESHOLD.max(shard_len as u64);
        if s.reads_since_write[shard] >= threshold
            && shard_len <= SNAP_MAX_SHARD_ENTRIES
            && self.read_snaps[shard].load().is_none()
        {
            let mut snap = HashMap::with_capacity(shard_len);
            for (k, e) in &s.shards[shard] {
                snap.insert(k.clone(), Arc::clone(&e.slot));
            }
            self.read_snaps[shard].store(Some(Arc::new(snap)));
        }
    }

    // go: Sieve.SetStatusHook L1 [M-LOCK]
    pub fn set_status_hook(&self, hook: Box<dyn SieveStatusHook>) {
        self.hook.store(Arc::new(HookSlot(Arc::from(hook))));
    }

    // go: Sieve.SetCapacity L1 [M-LOCK]
    pub fn set_capacity(&self, capacity: u64) {
        let mut s = self.mu.lock();
        s.capacity = capacity;
        self.hook.load().0.on_update_limit(capacity);
    }

    // go: Sieve.SetCapacityAndWaitEvict L1 [M-LOCK]
    pub fn set_capacity_and_wait_evict(&self, capacity: u64) {
        self.set_capacity(capacity);
        loop {
            let mut s = self.mu.lock();
            if s.size <= s.capacity {
                break;
            }
            let hook = self.hook.load();
            let mut i = 0;
            while s.size > s.capacity && i < 10 {
                let evicted_shard = s.evict(&self.shard_hasher, &*hook.0);
                self.invalidate_shard(&mut s, evicted_shard);
                i += 1;
            }
            self.len.store(s.ll.len, Ordering::Release);
        }
    }

    // go: Sieve.Capacity L1 [M-LOCK]
    pub fn capacity(&self) -> u64 {
        self.mu.lock().capacity
    }

    // go: Sieve.Set L1 [M-LOCK]
    pub fn set(&self, key: K, value: V) {
        let shard = self.shard_of(&key);
        let mut s = self.mu.lock();

        if let Some(e) = s.shards[shard].get_mut(&key) {
            e.slot = Arc::new(SharedSlot {
                value,
                visited: AtomicBool::new(true),
            });
            self.invalidate_shard(&mut s, shard);
            return;
        }

        let hook = self.hook.load();
        let mut i = 0;
        while s.size > s.capacity && i < 10 {
            let evicted_shard = s.evict(&self.shard_hasher, &*hook.0);
            self.invalidate_shard(&mut s, evicted_shard);
            i += 1;
        }

        let mut e = Entry {
            key: key.clone(),
            slot: Arc::new(SharedSlot {
                value,
                visited: AtomicBool::new(false),
            }),
            element: 0,
            size: 0,
        };
        s.size += e.size(); // calculate the size first without putting to the list.
        let size = s.size;
        hook.0.on_update_size(size);
        e.element = s.ll.push_front(key.clone());

        s.shards[shard].insert(key, e);
        self.len.store(s.ll.len, Ordering::Release);
        self.invalidate_shard(&mut s, shard);
    }

    // go: Sieve.Get L1 [M-LOCK]
    pub fn get(&self, key: &K) -> Option<V> {
        // Wait-free fast path via per-shard published read snapshot (zero locks, zero shared
        // writes on the snapshot guard). Falls back to `mu` only on a shard whose snapshot
        // was invalidated by a recent write.
        let shard = self.shard_of(key);
        let val = {
            let snap_guard = self.read_snaps[shard].load();
            if let Some(snap) = snap_guard.as_ref() {
                snap.get(key).map(|slot| {
                    if !slot.visited.load(Ordering::Relaxed) {
                        slot.visited.store(true, Ordering::Relaxed);
                    }
                    slot.value.clone()
                })
            } else {
                drop(snap_guard);
                let mut s = self.mu.lock();
                let hit = s.shards[shard].get(key).map(|e| {
                    if !e.slot.visited.load(Ordering::Relaxed) {
                        e.slot.visited.store(true, Ordering::Relaxed);
                    }
                    e.slot.value.clone()
                });
                self.maybe_publish_shard(&mut s, shard);
                hit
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
        let mut s = self.mu.lock();

        if let Some(element) = s.shards[shard].get(key).map(|e| e.element) {
            // if the element to be removed is the hand,
            // then move the hand to the previous one.
            if matches!(s.hand, Hand::Node(h) if h == element) {
                s.hand = match s.ll.prev(element) {
                    Some(p) => Hand::Node(p),
                    None => Hand::None,
                };
            }

            let hook = self.hook.load();
            s.remove_entry(shard, key, &*hook.0);
            self.len.store(s.ll.len, Ordering::Release);
            self.invalidate_shard(&mut s, shard);
            return true;
        }

        false
    }

    // go: Sieve.Contains L1 [M-LOCK]
    pub fn contains(&self, key: &K) -> bool {
        let shard = self.shard_of(key);
        let snap_guard = self.read_snaps[shard].load();
        if let Some(snap) = snap_guard.as_ref() {
            return snap.contains_key(key);
        }
        drop(snap_guard);
        self.mu.lock().shards[shard].contains_key(key)
    }

    // go: Sieve.Peek L1 [M-LOCK]
    pub fn peek(&self, key: &K) -> Option<V> {
        let shard = self.shard_of(key);
        let snap_guard = self.read_snaps[shard].load();
        if let Some(snap) = snap_guard.as_ref() {
            return snap.get(key).map(|slot| slot.value.clone());
        }
        drop(snap_guard);
        self.mu.lock().shards[shard]
            .get(key)
            .map(|e| e.slot.value.clone())
    }

    // go: Sieve.Size L1 [M-LOCK]
    pub fn size(&self) -> u64 {
        self.mu.lock().size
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
        let mut s = self.mu.lock();

        // Go's hand keeps pointing at its (now removed) element.
        if let Hand::Node(h) = s.hand {
            let key = s.ll.key(h).clone();
            s.hand = Hand::Stale(key);
        }
        let hook = self.hook.load();
        for shard in 0..SNAP_SHARDS {
            let keys: Vec<K> = s.shards[shard].keys().cloned().collect();
            for k in &keys {
                s.remove_entry(shard, k, &*hook.0);
            }
        }

        s.ll.init();
        self.len.store(0, Ordering::Release);
        self.invalidate_all_shards(&mut s);
    }

    /// Close purges the cache (Go also cancels the unused context).
    // go: Sieve.Close L1
    pub fn close(&self) {
        self.purge();
    }
}

impl<K, V> Inner<K, V>
where
    K: Eq + Hash + Clone + SieveSize,
    V: Clone + SieveSize,
{
    // go: Sieve.removeEntry L1
    fn remove_entry(&mut self, shard: usize, key: &K, hook: &dyn SieveStatusHook) {
        let Some(mut e) = self.shards[shard].remove(key) else {
            return;
        };
        if self.ll.nodes.get(e.element).is_some_and(Option::is_some) {
            self.ll.remove(e.element);
        }
        self.size -= e.size();
        hook.on_update_size(self.size);
    }

    // go: Sieve.evict L1
    fn evict(&mut self, shard_hasher: &RandomState, hook: &dyn SieveStatusHook) -> usize {
        // if o is nil, then assign it to the tail element in the list
        let (mut o, mut key) = match &self.hand {
            Hand::Node(h) => (Some(*h), self.ll.key(*h).clone()),
            Hand::Stale(k) => (None, k.clone()),
            Hand::None => {
                let b = self.ll.back.expect("sieve: evicting from an empty list");
                (Some(b), self.ll.key(b).clone())
            }
        };

        let mut shard = (shard_hasher.hash_one(&key) as usize) & (SNAP_SHARDS - 1);
        if !self.shards[shard].contains_key(&key) {
            panic!("sieve: evicting non-existent element");
        }

        while self.shards[shard][&key]
            .slot
            .visited
            .load(Ordering::Relaxed)
        {
            self.shards[shard][&key]
                .slot
                .visited
                .store(false, Ordering::Relaxed);
            // A stale (purged) element's Prev() is nil.
            o = match o.and_then(|x| self.ll.prev(x)) {
                Some(p) => Some(p),
                None => self.ll.back,
            };
            let x = o.expect("sieve: evicting from an empty list");
            key = self.ll.key(x).clone();
            shard = (shard_hasher.hash_one(&key) as usize) & (SNAP_SHARDS - 1);

            if !self.shards[shard].contains_key(&key) {
                panic!("sieve: evicting non-existent element");
            }
        }

        self.hand = match o.and_then(|x| self.ll.prev(x)) {
            Some(p) => Hand::Node(p),
            None => Hand::None,
        };
        self.remove_entry(shard, &key, hook);
        hook.on_evict();
        shard
    }
}

#[cfg(test)]
mod tests {
    //! go-file: pkg/infoschema/sieve_test.go
    use super::*;

    const MB: u64 = 1024 * 1024;

    fn entry_size() -> u64 {
        (std::mem::size_of::<Entry<i64, i64>>() + std::mem::size_of::<SharedSlot<i64>>()) as u64
    }

    #[test]
    fn d161_sieve_read_snap_invalidation_linearizability() {
        let cache = new_sieve::<i64, i64>(10 * MB);
        cache.set(1, 100);
        // Find a second key that hashes to a different shard to verify shard isolation.
        let s1 = cache.shard_of(&1);
        let other_key = (2..10_000i64).find(|k| cache.shard_of(k) != s1).unwrap();
        let s2 = cache.shard_of(&other_key);
        cache.set(other_key, 200);

        // Trigger wait-free shard snapshot publication for key 1.
        for _ in 0..4 {
            assert_eq!(cache.get(&1), Some(100));
        }
        assert!(cache.read_snaps[s1].load().is_some());
        assert!(cache.contains(&1));
        assert_eq!(cache.peek(&other_key), Some(200));
        assert_eq!(cache.len(), 2);

        // Writing to a different shard must NOT invalidate key 1's shard snapshot.
        cache.set(other_key, 201);
        assert!(cache.read_snaps[s1].load().is_some());
        assert_eq!(cache.peek(&other_key), Some(201));

        // Overwrite existing key must invalidate its shard snapshot immediately.
        cache.set(1, 101);
        assert!(cache.read_snaps[s1].load().is_none());
        assert_eq!(cache.get(&1), Some(101));
        assert_eq!(cache.peek(&1), Some(101));

        // Re-publish, then remove must invalidate immediately.
        for _ in 0..4 {
            assert_eq!(cache.get(&1), Some(101));
        }
        assert!(cache.read_snaps[s1].load().is_some());
        assert!(cache.remove(&1));
        assert!(cache.read_snaps[s1].load().is_none());
        assert_eq!(cache.get(&1), None);
        assert!(!cache.contains(&1));

        // Re-publish other shard, then purge must invalidate all shards immediately.
        for _ in 0..4 {
            assert_eq!(cache.get(&other_key), Some(201));
        }
        assert!(cache.read_snaps[s2].load().is_some());
        cache.purge();
        assert!(cache.read_snaps[s2].load().is_none());
        assert_eq!(cache.get(&other_key), None);
        assert_eq!(cache.len(), 0);
        cache.close();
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
        let arc_entry_size = (std::mem::size_of::<Entry<i64, ArcVal>>()
            + std::mem::size_of::<SharedSlot<ArcVal>>()) as u64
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
