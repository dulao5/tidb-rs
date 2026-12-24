//! S6b (`rs-native-opt`) lock-free generational `BaseIndex` + 64-shard `DeltaIndex` for
//! `InfoSchemaV2` (`specs/D06.3-infoschema/part2-560-spec.md` §10.3.2).
//!
//! Departs intentionally from Go `v8.5.8` `Data.byName`/`byID` B-trees
//! (`pkg/infoschema/infoschema_v2.go:70-92`), `resetBeforeFullLoad` (`:561-612`), and
//! `GCOldVersion` (`:489-518`) so 700k full reloads build off-lock with zero write locks and
//! swap atomically via `ArcSwap<IndexState>` (1 `mutation_epoch` bump at swap), readers
//! skip empty/older delta shards via per-shard `AtomicI64` version watermarks (0 locks),
//! and `GCOldVersion` reclaims superseded generations in O(1) outside locks.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use parking_lot::RwLock;
use tidb_model::TableNameInfo;
use tidb_parser::model::CIStr;

use crate::infoschema_v2::TableCacheKey;

/// Number of shards in [`DeltaIndex`] (must be a power of two).
pub(crate) const DELTA_SHARDS: usize = 64;
/// Default number of delta entries strictly above `gens[0].base_version` before triggering
/// off-lock delta compaction (`specs/D06.3-infoschema/part2-560-spec.md` §10.3.2).
pub(crate) const DEFAULT_DELTA_COMPACT_THRESHOLD: usize = 4_096;
/// Default minimum cooldown interval between consecutive compaction attempts (both successful
/// and aborted) to prevent 700k rebuild storms under sustained interference.
pub(crate) const DEFAULT_DELTA_COMPACT_MIN_INTERVAL: Duration = Duration::from_secs(30);
/// Maximum retries within a single compaction attempt before entering cooldown.
pub(crate) const DELTA_COMPACT_MAX_RETRIES: usize = 2;
/// Hard cap on live `BaseIndex` generations before skipping compaction (M3): when a long
/// transaction pins `GCOldVersion`'s cutoff, delta continues serving writes without stacking
/// unbounded 700k `BaseIndex` copies.
pub(crate) const MAX_LIVE_GENERATIONS: usize = 2;

/// Interned database identity shared across all [`CompactTableItem`]s belonging to one DB
/// (`db_id`, original `CIStr` name `O`, and `Arc<str>` lowercase key `L`).
#[derive(Debug)]
pub(crate) struct InternedDb {
    pub(crate) id: i64,
    pub(crate) name: CIStr,
    pub(crate) name_l: Arc<str>,
}

/// Compact multi-version index item for `by_name` and `by_id` (D06.3 part2-560-spec.md §6.1 /
/// §10.3.2, exception A3): shared via `Arc<CompactTableItem>`, interning per-database
/// `Arc<InternedDb>`, sharing `table_name_l: Arc<str>` with `BaseIndex`/`DeltaIndex` keys,
/// and omitting `table_name_o` when `o == l`.
#[derive(Debug)]
pub(crate) struct CompactTableItem {
    pub(crate) db: Arc<InternedDb>,
    pub(crate) table_id: i64,
    pub(crate) schema_version: i64,
    pub(crate) table_name_l: Arc<str>,
    pub(crate) table_name_o: Option<Box<str>>,
    pub(crate) tomb: bool,
}

#[inline]
pub(crate) fn compact_table_name_from_orig(orig: String) -> (Arc<str>, Option<Box<str>>) {
    if orig.is_ascii() && !orig.bytes().any(|b| b.is_ascii_uppercase()) {
        (Arc::from(orig.as_str()), None)
    } else {
        let lower = tidb_base::gostd::to_lower(&orig);
        let l: Arc<str> = Arc::from(lower.as_str());
        let o = if lower == orig {
            None
        } else {
            Some(orig.into_boxed_str())
        };
        (l, o)
    }
}

impl CompactTableItem {
    // glue: original table name casing (borrows table_name_l when o == l)
    #[inline]
    pub(crate) fn table_name_o(&self) -> &str {
        self.table_name_o.as_deref().unwrap_or(&self.table_name_l)
    }

    // glue: reconstruct owned CIStr for API responses (SHOW TABLES, I_S.TABLES, TableItemByID)
    #[inline]
    pub(crate) fn table_name_cistr(&self) -> CIStr {
        CIStr {
            o: self.table_name_o().to_owned(),
            l: self.table_name_l.to_string(),
        }
    }

    // glue: full (o, l) CIStr table-name equality preserving Go's case-rename dedup quirk
    #[inline]
    pub(crate) fn same_table_cistr(&self, other: &Self) -> bool {
        self.table_name_l == other.table_name_l && self.table_name_o() == other.table_name_o()
    }

    // glue: full (o, l) CIStr db+table equality preserving Go's case-rename dedup quirk
    #[inline]
    pub(crate) fn same_db_and_table_cistr(&self, other: &Self) -> bool {
        self.db.name.l == other.db.name.l
            && self.db.name.o == other.db.name.o
            && self.same_table_cistr(other)
    }
}

pub(crate) enum VersionRemoveResult {
    NotFound,
    RemovedKept,
    RemovedLast,
}

/// Multi-version chain for a single `(db_l, table_l)` or `table_id` in [`DeltaIndex`], sorted
/// ascending by `schema_version`. Inline `One` avoids heap `Vec` allocation for single-version
/// keys, and `Many(Box<Vec<...>>)` keeps `size_of::<VersionChain>() == 16` bytes.
#[derive(Clone)]
#[allow(clippy::box_collection)] // thin Box keeps VersionChain at 16B (vs 32B) for common `One`
pub(crate) enum VersionChain {
    One(Arc<CompactTableItem>),
    Many(Box<Vec<Arc<CompactTableItem>>>),
}

impl VersionChain {
    #[inline]
    pub(crate) fn as_slice(&self) -> &[Arc<CompactTableItem>] {
        match self {
            Self::One(item) => std::slice::from_ref(item),
            Self::Many(v) => v.as_slice(),
        }
    }

    #[inline]
    pub(crate) fn latest(&self) -> &Arc<CompactTableItem> {
        self.as_slice().last().expect("VersionChain is non-empty")
    }

    /// Newest item with `floor_ver <= item.schema_version <= query_ver`.
    #[inline]
    pub(crate) fn latest_in_range(
        &self,
        floor_ver: i64,
        query_ver: i64,
    ) -> Option<&Arc<CompactTableItem>> {
        match self {
            Self::One(item) => (item.schema_version >= floor_ver
                && item.schema_version <= query_ver)
                .then_some(item),
            Self::Many(v) => v
                .iter()
                .rev()
                .find(|i| i.schema_version >= floor_ver && i.schema_version <= query_ver),
        }
    }

    /// Insert or replace by `schema_version`; returns `true` if a new version slot was added.
    pub(crate) fn insert(&mut self, item: Arc<CompactTableItem>) -> bool {
        let ver = item.schema_version;
        match self {
            Self::One(cur) => {
                if cur.schema_version == ver {
                    *cur = item;
                    return false;
                }
                let prev = Arc::clone(cur);
                let vec = if prev.schema_version < ver {
                    vec![prev, item]
                } else {
                    vec![item, prev]
                };
                *self = Self::Many(Box::new(vec));
                true
            }
            Self::Many(v) => match v.binary_search_by_key(&ver, |i| i.schema_version) {
                Ok(idx) => {
                    v[idx] = item;
                    false
                }
                Err(idx) => {
                    v.insert(idx, item);
                    true
                }
            },
        }
    }

    /// Remove exact `schema_version` ONLY when the stored `Arc<CompactTableItem>` is the exact
    /// same instance (`Arc::ptr_eq`) as `target` (M1: prevents by_name→by_id GC propagation of a
    /// rename tombstone from deleting the live renamed entry sharing `(table_id, schema_version)`).
    pub(crate) fn remove_matching_item(
        &mut self,
        ver: i64,
        target: &Arc<CompactTableItem>,
    ) -> VersionRemoveResult {
        match self {
            Self::One(cur) => {
                if cur.schema_version == ver && Arc::ptr_eq(cur, target) {
                    VersionRemoveResult::RemovedLast
                } else {
                    VersionRemoveResult::NotFound
                }
            }
            Self::Many(v) => match v.binary_search_by_key(&ver, |i| i.schema_version) {
                Err(_) => VersionRemoveResult::NotFound,
                Ok(idx) if Arc::ptr_eq(&v[idx], target) => {
                    v.remove(idx);
                    match v.len() {
                        0 => VersionRemoveResult::RemovedLast,
                        1 => {
                            let sole = v.pop().expect("len == 1");
                            *self = Self::One(sole);
                            VersionRemoveResult::RemovedKept
                        }
                        _ => VersionRemoveResult::RemovedKept,
                    }
                }
                Ok(_) => VersionRemoveResult::NotFound,
            },
        }
    }

    /// Remove exact `schema_version`, demoting `Many(len == 1)` back to `One`.
    pub(crate) fn remove_version(&mut self, ver: i64) -> VersionRemoveResult {
        match self {
            Self::One(cur) => {
                if cur.schema_version == ver {
                    VersionRemoveResult::RemovedLast
                } else {
                    VersionRemoveResult::NotFound
                }
            }
            Self::Many(v) => match v.binary_search_by_key(&ver, |i| i.schema_version) {
                Err(_) => VersionRemoveResult::NotFound,
                Ok(idx) => {
                    v.remove(idx);
                    match v.len() {
                        0 => VersionRemoveResult::RemovedLast,
                        1 => {
                            let sole = v.pop().expect("len == 1");
                            *self = Self::One(sole);
                            VersionRemoveResult::RemovedKept
                        }
                        _ => VersionRemoveResult::RemovedKept,
                    }
                }
            },
        }
    }

    /// Retains entries according to `#195` GC rules under generation floor `anchor_base_ver`:
    /// - Drops all entries with `schema_version < anchor_base_ver` (or `<= anchor_base_ver` when
    ///   `drop_at_anchor_base` is `true`, meaning the anchor generation already absorbed all
    ///   delta entries at `anchor_base_ver`).
    /// - Among remaining entries with `schema_version <= cut_ver`, keeps the newest entry (`#195`
    ///   anchor) and drops all strictly older ones.
    /// - Keeps all entries with `schema_version > cut_ver`.
    ///
    /// Returns `(removed_items, chain_is_now_empty)`.
    pub(crate) fn gc_prune(
        &mut self,
        anchor_base_ver: i64,
        cut_ver: i64,
        drop_at_anchor_base: bool,
    ) -> (Vec<Arc<CompactTableItem>>, bool) {
        let below_floor = |ver: i64| -> bool {
            if drop_at_anchor_base {
                ver <= anchor_base_ver
            } else {
                ver < anchor_base_ver
            }
        };
        let mut removed = Vec::new();
        match self {
            Self::One(cur) => {
                if below_floor(cur.schema_version) {
                    removed.push(Arc::clone(cur));
                    return (removed, true);
                }
                (removed, false)
            }
            Self::Many(v) => {
                // Find the newest index strictly within the retained [floor, cut_ver] window.
                let anchor_idx = v
                    .iter()
                    .rposition(|i| !below_floor(i.schema_version) && i.schema_version <= cut_ver);
                let mut kept = Vec::with_capacity(v.len());
                for (idx, item) in v.drain(..).enumerate() {
                    let drop_it = if below_floor(item.schema_version) {
                        true
                    } else if item.schema_version > cut_ver {
                        false
                    } else {
                        // In retained [floor, cut_ver]: keep only the anchor.
                        Some(idx) != anchor_idx
                    };
                    if drop_it {
                        removed.push(item);
                    } else {
                        kept.push(item);
                    }
                }
                match kept.len() {
                    0 => (removed, true),
                    1 => {
                        *self = Self::One(kept.pop().expect("len == 1"));
                        (removed, false)
                    }
                    _ => {
                        **v = kept;
                        (removed, false)
                    }
                }
            }
        }
    }
}

#[inline]
pub(crate) fn name_shard(db_l: &str) -> usize {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in db_l.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100000001b3);
    }
    (h as usize) & (DELTA_SHARDS - 1)
}

#[inline]
pub(crate) fn id_shard(table_id: i64) -> usize {
    ((table_id as u64).wrapping_mul(0x9e3779b97f4a7c15) >> 58) as usize
}

/// Per-DB sorted `(table_name_l, CompactTableItem)` slice in [`BaseIndex`].
pub(crate) type BaseDbTables = Box<[(Arc<str>, Arc<CompactTableItem>)]>;
/// Single `(db_name_l, tables)` entry in [`BaseIndex::by_name`].
pub(crate) type BaseDbEntry = (Arc<str>, BaseDbTables);
/// One `by_name` shard map in [`DeltaIndex`].
pub(crate) type NameShardMap = BTreeMap<Arc<str>, BTreeMap<Arc<str>, VersionChain>>;
/// Temporary visible delta chains grouped by `(db_l, tbl_l)` for `visit_all_reverse`.
type VisibleDeltaDbs = BTreeMap<Arc<str>, BTreeMap<Arc<str>, Vec<Arc<CompactTableItem>>>>;

/// Immutable full-load or compacted baseline snapshot at `base_version`.
/// Single version per live table; flat sorted slices eliminate B-tree node pointers and keep
/// `(table_name_l, CompactTableItem)` sharing a single `Arc<str>` allocation.
pub(crate) struct BaseIndex {
    pub(crate) base_version: i64,
    /// `true` iff built from a full load where every item has `item.schema_version == base_version`.
    /// `false` for compacted baselines (which carry forward untouched items with older
    /// `item.schema_version` SIEVE keys) and `empty(...)` placeholders.
    pub(crate) is_full_load: bool,
    /// `true` iff this generation already absorbed all delta entries at `schema_version == base_version`
    /// and no subsequent post-swap delta write landed at exact `base_version`.
    pub(crate) absorbed_base_ver: AtomicBool,
    /// Sorted ascending by `db_l`; each DB slice is sorted ascending by `table_l`.
    pub(crate) by_name: Box<[BaseDbEntry]>,
    /// Parallel sorted arrays (`by_id_keys.len() == by_id_vals.len()`).
    pub(crate) by_id_keys: Box<[i64]>,
    pub(crate) by_id_vals: Box<[Arc<CompactTableItem>]>,
    pub(crate) entry_count: usize,
}

impl BaseIndex {
    pub(crate) fn empty(base_version: i64) -> Self {
        Self {
            base_version,
            is_full_load: false,
            absorbed_base_ver: AtomicBool::new(false),
            by_name: Box::new([]),
            by_id_keys: Box::new([]),
            by_id_vals: Box::new([]),
            entry_count: 0,
        }
    }

    /// Builds a frozen [`BaseIndex`] from grouped `(db_l, items)` collected off-lock.
    /// Duplicate `db_l` buckets are merged; duplicate `table_l` or `table_id` entries keep the
    /// last occurrence (matching `BTreeMap::insert` semantics). Tombstones are omitted.
    pub(crate) fn from_grouped(
        base_version: i64,
        mut dbs: Vec<(Arc<str>, Vec<Arc<CompactTableItem>>)>,
    ) -> Self {
        // Stable sort so duplicate DB buckets preserve insertion order.
        dbs.sort_by(|a, b| a.0.as_ref().cmp(b.0.as_ref()));
        let mut merged_dbs: Vec<(Arc<str>, Vec<Arc<CompactTableItem>>)> =
            Vec::with_capacity(dbs.len());
        for (db_l, mut items) in dbs {
            if let Some(last) = merged_dbs.last_mut()
                && last.0.as_ref() == db_l.as_ref()
            {
                last.1.append(&mut items);
            } else {
                merged_dbs.push((db_l, items));
            }
        }

        let mut total_entries = 0usize;
        let mut by_name_vec: Vec<BaseDbEntry> = Vec::with_capacity(merged_dbs.len());
        let mut id_pairs: Vec<(i64, Arc<CompactTableItem>)> = Vec::new();

        for (db_l, mut items) in merged_dbs {
            if items.is_empty() {
                continue;
            }
            // Stable sort by `table_name_l` so duplicate names keep the last entry.
            items.sort_by(|a, b| a.table_name_l.as_ref().cmp(b.table_name_l.as_ref()));
            let mut tbl_entries: Vec<(Arc<str>, Arc<CompactTableItem>)> =
                Vec::with_capacity(items.len());
            for item in items {
                if let Some(last) = tbl_entries.last_mut()
                    && last.0.as_ref() == item.table_name_l.as_ref()
                {
                    if item.tomb {
                        tbl_entries.pop();
                    } else {
                        last.0 = Arc::clone(&item.table_name_l);
                        last.1 = item;
                    }
                    continue;
                }
                if !item.tomb {
                    let key = Arc::clone(&item.table_name_l);
                    tbl_entries.push((key, item));
                }
            }
            if tbl_entries.is_empty() {
                continue;
            }
            total_entries += tbl_entries.len();
            id_pairs.reserve(tbl_entries.len());
            for (_, item) in &tbl_entries {
                id_pairs.push((item.table_id, Arc::clone(item)));
            }
            by_name_vec.push((db_l, tbl_entries.into_boxed_slice()));
        }

        // Stable sort by `table_id` so duplicate IDs keep the last entry.
        id_pairs.sort_by_key(|(id, _)| *id);
        let mut by_id_keys = Vec::with_capacity(id_pairs.len());
        let mut by_id_vals = Vec::with_capacity(id_pairs.len());
        for (tid, item) in id_pairs {
            if by_id_keys.last().copied() == Some(tid) {
                if let Some(last_v) = by_id_vals.last_mut() {
                    *last_v = item;
                }
            } else {
                by_id_keys.push(tid);
                by_id_vals.push(item);
            }
        }

        Self {
            base_version,
            is_full_load: true,
            absorbed_base_ver: AtomicBool::new(true),
            by_name: by_name_vec.into_boxed_slice(),
            by_id_keys: by_id_keys.into_boxed_slice(),
            by_id_vals: by_id_vals.into_boxed_slice(),
            entry_count: total_entries,
        }
    }

    #[inline]
    pub(crate) fn db_slice(&self, db_l: &str) -> Option<&[(Arc<str>, Arc<CompactTableItem>)]> {
        let idx = self
            .by_name
            .binary_search_by(|(d, _)| d.as_ref().cmp(db_l))
            .ok()?;
        Some(&self.by_name[idx].1)
    }

    #[inline]
    pub(crate) fn lookup_by_name(&self, db_l: &str, tbl_l: &str) -> Option<&Arc<CompactTableItem>> {
        let slice = self.db_slice(db_l)?;
        let idx = slice
            .binary_search_by(|(t, _)| t.as_ref().cmp(tbl_l))
            .ok()?;
        Some(&slice[idx].1)
    }

    #[inline]
    pub(crate) fn lookup_by_id(&self, table_id: i64) -> Option<&Arc<CompactTableItem>> {
        let idx = self.by_id_keys.binary_search(&table_id).ok()?;
        Some(&self.by_id_vals[idx])
    }
}

const DELTA_SNAP_PUBLISH_READS: u32 = 8;
const DELTA_SNAP_MAX_ENTRIES: usize = 1024;

/// Wait-free lazily published per-shard read snapshot (same `RwLock` + `ArcSwapOption` protocol
/// as `Sieve::Shard`): writers invalidate while holding `map.write()`, readers publish while
/// holding `map.read()` after `DELTA_SNAP_PUBLISH_READS` reads, eliminating `RwLock` cacheline
/// bouncing across concurrent readers when `DeltaIndex` is non-empty.
struct DeltaSnap<M> {
    snap: ArcSwapOption<M>,
    has_snap: AtomicBool,
    read_streak: AtomicU32,
}

impl<M: Clone> DeltaSnap<M> {
    fn new() -> Self {
        Self {
            snap: ArcSwapOption::empty(),
            has_snap: AtomicBool::new(false),
            read_streak: AtomicU32::new(0),
        }
    }

    /// Must be called while holding the corresponding shard's `map.write()`.
    /// Returns any previously published snapshot so the caller drops it strictly AFTER releasing
    /// the shard write lock (Nit 1).
    #[inline]
    #[must_use]
    fn invalidate_locked(&self) -> Option<Arc<M>> {
        self.read_streak.store(0, Ordering::Relaxed);
        if self.has_snap.swap(false, Ordering::AcqRel) {
            self.snap.swap(None)
        } else {
            None
        }
    }

    /// Must be called while holding the corresponding shard's `map.read()`.
    #[inline]
    fn maybe_publish_locked(&self, map: &M, entry_count: impl FnOnce(&M) -> usize) {
        if self.read_streak.fetch_add(1, Ordering::Relaxed) + 1 == DELTA_SNAP_PUBLISH_READS {
            let n = entry_count(map);
            if n > 0 && n <= DELTA_SNAP_MAX_ENTRIES {
                self.snap.store(Some(Arc::new(map.clone())));
                self.has_snap.store(true, Ordering::Release);
            }
        }
    }
}

/// 64-shard incremental overlay shared via `Arc<DeltaIndex>` across [`IndexState`] generations.
///
/// Memory-ordering contract for `*_shard_max_ver`:
/// - Writers raise `shard_max_ver[s]` with `Ordering::Release` **inside** the shard write lock
///   after inserting into the shard map.
/// - Readers load `shard_max_ver[s]` with `Ordering::Acquire` and skip the shard read lock iff
///   `max_v == i64::MIN || max_v < floor_ver` (strict `<`, never `<=`).
/// - GC recomputes `shard_max_ver[s]` downward only while holding both `reload_write_mu` and
///   the shard write lock after pruning entries.
pub(crate) struct DeltaIndex {
    pub(crate) by_name_shards: [RwLock<NameShardMap>; DELTA_SHARDS],
    by_name_snaps: [DeltaSnap<NameShardMap>; DELTA_SHARDS],
    pub(crate) by_name_shard_max_ver: [AtomicI64; DELTA_SHARDS],
    pub(crate) by_id_shards: [RwLock<BTreeMap<i64, VersionChain>>; DELTA_SHARDS],
    by_id_snaps: [DeltaSnap<BTreeMap<i64, VersionChain>>; DELTA_SHARDS],
    pub(crate) by_id_shard_max_ver: [AtomicI64; DELTA_SHARDS],
    pub(crate) entry_count: AtomicUsize,
    pub(crate) entries_above_latest_base: AtomicUsize,
    pub(crate) write_seq: AtomicU64,
    pub(crate) stale_write_seq: AtomicU64,
    pub(crate) compaction_aborts: AtomicU64,
    /// Highest `cut_ver` swept by `GCOldVersion`, used during delta+BaseIndex merge scans so
    /// immutable `BaseIndex` entries superseded by a `<= last_gc_cut_ver` delta entry (e.g.
    /// case-only rename + drop) are treated as logically GC'd without mutating `BaseIndex`.
    pub(crate) last_gc_cut_ver: AtomicI64,
}

impl DeltaIndex {
    pub(crate) fn new() -> Self {
        Self {
            by_name_shards: std::array::from_fn(|_| RwLock::new(BTreeMap::new())),
            by_name_snaps: std::array::from_fn(|_| DeltaSnap::new()),
            by_name_shard_max_ver: std::array::from_fn(|_| AtomicI64::new(i64::MIN)),
            by_id_shards: std::array::from_fn(|_| RwLock::new(BTreeMap::new())),
            by_id_snaps: std::array::from_fn(|_| DeltaSnap::new()),
            by_id_shard_max_ver: std::array::from_fn(|_| AtomicI64::new(i64::MIN)),
            entry_count: AtomicUsize::new(0),
            entries_above_latest_base: AtomicUsize::new(0),
            write_seq: AtomicU64::new(0),
            stale_write_seq: AtomicU64::new(0),
            compaction_aborts: AtomicU64::new(0),
            last_gc_cut_ver: AtomicI64::new(i64::MIN),
        }
    }

    /// Inserts one item into both `by_id` and `by_name` shards (caller must hold `reload_write_mu`).
    /// Returns `true` if a new `(db, table, ver)` slot was added to `by_name`.
    pub(crate) fn insert_item(
        &self,
        compact: Arc<CompactTableItem>,
        above_latest_base: bool,
    ) -> bool {
        let ver = compact.schema_version;
        let tid = compact.table_id;
        let id_s = id_shard(tid);
        let dropped_id_snap = {
            let mut map = self.by_id_shards[id_s].write();
            match map.get_mut(&tid) {
                Some(chain) => {
                    chain.insert(Arc::clone(&compact));
                }
                None => {
                    map.insert(tid, VersionChain::One(Arc::clone(&compact)));
                }
            }
            self.by_id_shard_max_ver[id_s].fetch_max(ver, Ordering::Release);
            self.by_id_snaps[id_s].invalidate_locked()
        };
        drop(dropped_id_snap);

        let name_s = name_shard(compact.db.name_l.as_ref());
        let (added, dropped_name_snap) = {
            let mut outer = self.by_name_shards[name_s].write();
            let added = if let Some(inner) = outer.get_mut(compact.db.name_l.as_ref()) {
                if let Some(chain) = inner.get_mut(compact.table_name_l.as_ref()) {
                    chain.insert(compact)
                } else {
                    let tbl_key = Arc::clone(&compact.table_name_l);
                    inner.insert(tbl_key, VersionChain::One(compact));
                    true
                }
            } else {
                let db_key = Arc::clone(&compact.db.name_l);
                let tbl_key = Arc::clone(&compact.table_name_l);
                let mut inner = BTreeMap::new();
                inner.insert(tbl_key, VersionChain::One(compact));
                outer.insert(db_key, inner);
                true
            };
            self.by_name_shard_max_ver[name_s].fetch_max(ver, Ordering::Release);
            let old_snap = self.by_name_snaps[name_s].invalidate_locked();
            (added, old_snap)
        };
        drop(dropped_name_snap);

        if added {
            self.entry_count.fetch_add(1, Ordering::Relaxed);
            if above_latest_base {
                self.entries_above_latest_base
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        added
    }

    /// Bulk-inserts items for a single DB into delta shards (caller must hold `reload_write_mu`).
    pub(crate) fn insert_batch_for_db(
        &self,
        db_l: &Arc<str>,
        batch: &mut Vec<Arc<CompactTableItem>>,
        above_latest_base: bool,
    ) -> usize {
        if batch.is_empty() {
            return 0;
        }
        let ver = batch[0].schema_version;
        for compact in batch.iter() {
            let tid = compact.table_id;
            let id_s = id_shard(tid);
            let dropped_id_snap = {
                let mut map = self.by_id_shards[id_s].write();
                match map.get_mut(&tid) {
                    Some(chain) => {
                        chain.insert(Arc::clone(compact));
                    }
                    None => {
                        map.insert(tid, VersionChain::One(Arc::clone(compact)));
                    }
                }
                self.by_id_shard_max_ver[id_s].fetch_max(compact.schema_version, Ordering::Release);
                self.by_id_snaps[id_s].invalidate_locked()
            };
            drop(dropped_id_snap);
        }

        let name_s = name_shard(db_l.as_ref());
        let (added, dropped_name_snap) = {
            let mut outer = self.by_name_shards[name_s].write();
            let inner = match outer.get_mut(db_l.as_ref()) {
                Some(m) => m,
                None => {
                    outer.insert(Arc::clone(db_l), BTreeMap::new());
                    outer.get_mut(db_l.as_ref()).expect("just inserted db key")
                }
            };
            let mut added = 0usize;
            let mut max_v = ver;
            for compact in batch.drain(..) {
                max_v = max_v.max(compact.schema_version);
                if let Some(chain) = inner.get_mut(compact.table_name_l.as_ref()) {
                    if chain.insert(compact) {
                        added += 1;
                    }
                } else {
                    let tbl_key = Arc::clone(&compact.table_name_l);
                    inner.insert(tbl_key, VersionChain::One(compact));
                    added += 1;
                }
            }
            self.by_name_shard_max_ver[name_s].fetch_max(max_v, Ordering::Release);
            let old_snap = self.by_name_snaps[name_s].invalidate_locked();
            (added, old_snap)
        };
        drop(dropped_name_snap);

        if added > 0 {
            self.entry_count.fetch_add(added, Ordering::Relaxed);
            if above_latest_base {
                self.entries_above_latest_base
                    .fetch_add(added, Ordering::Relaxed);
            }
        }
        added
    }

    /// Removes all delta entries with `schema_version == target_ver` (used on same-version full
    /// reload/reset under `reload_write_mu`). Recomputes affected shard `max_ver` watermarks
    /// downward and returns whether any delta entry was removed.
    pub(crate) fn remove_exact_version(
        &self,
        target_ver: i64,
        latest_base_ver: Option<i64>,
    ) -> bool {
        let mut total_removed = 0usize;
        for s in 0..DELTA_SHARDS {
            if self.by_name_shard_max_ver[s].load(Ordering::Acquire) < target_ver {
                // Still count entries above latest_base if needed below.
                continue;
            }
            let dropped_snap = {
                let mut outer = self.by_name_shards[s].write();
                let mut new_max = i64::MIN;
                let mut removed_in_shard = false;
                outer.retain(|_, inner| {
                    inner.retain(|_, chain| {
                        let res = chain.remove_version(target_ver);
                        if !matches!(res, VersionRemoveResult::NotFound) {
                            total_removed += 1;
                            removed_in_shard = true;
                        }
                        if matches!(res, VersionRemoveResult::RemovedLast) {
                            false
                        } else {
                            new_max = new_max.max(chain.latest().schema_version);
                            true
                        }
                    });
                    !inner.is_empty()
                });
                self.by_name_shard_max_ver[s].store(new_max, Ordering::Release);
                if removed_in_shard {
                    self.by_name_snaps[s].invalidate_locked()
                } else {
                    None
                }
            };
            drop(dropped_snap);
        }
        for s in 0..DELTA_SHARDS {
            if self.by_id_shard_max_ver[s].load(Ordering::Acquire) < target_ver {
                continue;
            }
            let dropped_snap = {
                let mut map = self.by_id_shards[s].write();
                let mut new_max = i64::MIN;
                let mut removed_in_shard = false;
                map.retain(|_, chain| {
                    let res = chain.remove_version(target_ver);
                    if !matches!(res, VersionRemoveResult::NotFound) {
                        removed_in_shard = true;
                    }
                    if matches!(res, VersionRemoveResult::RemovedLast) {
                        false
                    } else {
                        new_max = new_max.max(chain.latest().schema_version);
                        true
                    }
                });
                self.by_id_shard_max_ver[s].store(new_max, Ordering::Release);
                if removed_in_shard {
                    self.by_id_snaps[s].invalidate_locked()
                } else {
                    None
                }
            };
            drop(dropped_snap);
        }
        if total_removed > 0 {
            self.entry_count.fetch_sub(total_removed, Ordering::Relaxed);
        }
        if let Some(lb) = latest_base_ver {
            self.entries_above_latest_base
                .store(self.count_entries_above(lb), Ordering::Relaxed);
        }
        total_removed > 0
    }

    /// Maximum `schema_version` currently present across all `by_name` delta shards, if non-empty.
    pub(crate) fn max_version(&self) -> Option<i64> {
        let mut max_v = i64::MIN;
        for s in 0..DELTA_SHARDS {
            let v = self.by_name_shard_max_ver[s].load(Ordering::Acquire);
            if v > max_v {
                max_v = v;
            }
        }
        (max_v != i64::MIN).then_some(max_v)
    }

    /// Counts entries strictly greater than `base_ver` across active shards.
    pub(crate) fn count_entries_above(&self, base_ver: i64) -> usize {
        let mut count = 0usize;
        for s in 0..DELTA_SHARDS {
            if self.by_name_shard_max_ver[s].load(Ordering::Acquire) <= base_ver {
                continue;
            }
            let outer = self.by_name_shards[s].read();
            for inner in outer.values() {
                for chain in inner.values() {
                    count += chain
                        .as_slice()
                        .iter()
                        .filter(|i| i.schema_version > base_ver)
                        .count();
                }
            }
        }
        count
    }

    #[inline]
    pub(crate) fn lookup_by_id_in_range(
        &self,
        table_id: i64,
        floor_ver: i64,
        query_ver: i64,
    ) -> Option<Arc<CompactTableItem>> {
        let s = id_shard(table_id);
        let max_v = self.by_id_shard_max_ver[s].load(Ordering::Acquire);
        if max_v == i64::MIN || max_v < floor_ver {
            return None;
        }
        let snap_guard = self.by_id_snaps[s].snap.load();
        if let Some(map) = snap_guard.as_deref() {
            return map
                .get(&table_id)
                .and_then(|chain| chain.latest_in_range(floor_ver, query_ver))
                .map(Arc::clone);
        }
        let map = self.by_id_shards[s].read();
        let res = map
            .get(&table_id)
            .and_then(|chain| chain.latest_in_range(floor_ver, query_ver))
            .map(Arc::clone);
        self.by_id_snaps[s].maybe_publish_locked(&map, BTreeMap::len);
        res
    }

    #[inline]
    pub(crate) fn lookup_by_name_in_range(
        &self,
        db_l: &str,
        tbl_l: &str,
        floor_ver: i64,
        query_ver: i64,
    ) -> Option<Arc<CompactTableItem>> {
        let s = name_shard(db_l);
        let max_v = self.by_name_shard_max_ver[s].load(Ordering::Acquire);
        if max_v == i64::MIN || max_v < floor_ver {
            return None;
        }
        let snap_guard = self.by_name_snaps[s].snap.load();
        if let Some(outer) = snap_guard.as_deref() {
            return outer
                .get(db_l)
                .and_then(|inner| inner.get(tbl_l))
                .and_then(|chain| chain.latest_in_range(floor_ver, query_ver))
                .map(Arc::clone);
        }
        let outer = self.by_name_shards[s].read();
        let res = outer
            .get(db_l)
            .and_then(|inner| inner.get(tbl_l))
            .and_then(|chain| chain.latest_in_range(floor_ver, query_ver))
            .map(Arc::clone);
        self.by_name_snaps[s].maybe_publish_locked(&outer, |m| m.values().map(BTreeMap::len).sum());
        res
    }

    /// Sweeps obsolete delta entries under `reload_write_mu`:
    /// - Drops all entries `< anchor_base_ver` (or `<= anchor_base_ver` when `drop_at_anchor_base`).
    /// - Prunes retained `[anchor_base_ver, cut_ver]` entries per `#195` anchor rule.
    /// - Recomputes `shard_max_ver` downward inside each shard write lock.
    /// - Returns `(removed_by_name_count, pruned_above_active_compact, sieve_evict_keys)` where
    ///   `sieve_evict_keys` includes dead removed delta items (never evicting an entry still
    ///   referenced by `anchor_gen`) AND surviving `BaseIndex` items strictly superseded by a
    ///   `<= cut_ver` delta anchor (so superseded `CachedTableImpl` drops promptly).
    ///
    /// Does NOT bump `stale_write_seq` (per §10.3.2 S2 proof: GC only removes superseded entries
    /// whose newer anchor remains in delta).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn gc_sweep(
        &self,
        anchor_base_ver: i64,
        cut_ver: i64,
        drop_at_anchor_base: bool,
        latest_base_ver: Option<i64>,
        active_compact_ver: Option<i64>,
        anchor_gen: Option<&BaseIndex>,
        surviving_gens: &[Arc<BaseIndex>],
    ) -> (usize, usize, Vec<TableCacheKey>) {
        // M2: while delta compaction is building a new BaseIndex at `cv`, clamp delta GC cutoff
        // to `min(cut_ver, cv)` so GC never prunes a `<= cv` tombstone (e.g. dropped `x@v<=cv`
        // superseded by recreated `x@v'>cv`) out from under `build_compacted_base`, which derives
        // the new BaseIndex's `by_id` from `by_name`.
        let effective_cut = active_compact_ver.map_or(cut_ver, |cv| cut_ver.min(cv));

        let mut removed_by_name = 0usize;
        let mut remaining_by_name = 0usize;
        let mut above_latest = 0usize;
        let mut pruned_above_compact = 0usize;
        let mut evict_keys: Vec<TableCacheKey> = Vec::new();
        let mut removed_id_items_by_shard: [Vec<(i64, i64, Arc<CompactTableItem>)>; DELTA_SHARDS] =
            std::array::from_fn(|_| Vec::new());

        for s in 0..DELTA_SHARDS {
            if self.by_name_shard_max_ver[s].load(Ordering::Acquire) == i64::MIN {
                continue;
            }
            let mut dropped_items: Vec<Arc<CompactTableItem>> = Vec::new();
            let dropped_snap = {
                let mut outer = self.by_name_shards[s].write();
                let mut new_max = i64::MIN;
                outer.retain(|_, inner| {
                    inner.retain(|_, chain| {
                        let (mut rem, empty) =
                            chain.gc_prune(anchor_base_ver, effective_cut, drop_at_anchor_base);
                        removed_by_name += rem.len();
                        for it in rem.drain(..) {
                            removed_id_items_by_shard[id_shard(it.table_id)].push((
                                it.table_id,
                                it.schema_version,
                                Arc::clone(&it),
                            ));
                            if active_compact_ver.is_some_and(|cv| it.schema_version > cv) {
                                pruned_above_compact += 1;
                            }
                            // Only evict SIEVE entries for non-tombstone items: a rename writes
                            // `tomb(old_name, tid, v)` and `live(new_name, tid, v)` at the same
                            // `(tid, v)`, so pruning the tombstone must never evict the live SIEVE
                            // entry for `new_name`.
                            if !it.tomb {
                                let still_live_in_anchor = anchor_gen.is_some_and(|g| {
                                    g.lookup_by_id(it.table_id).is_some_and(|live| {
                                        live.schema_version == it.schema_version
                                    })
                                });
                                if !still_live_in_anchor {
                                    evict_keys.push(TableCacheKey {
                                        table_id: it.table_id,
                                        schema_version: it.schema_version,
                                    });
                                }
                            }
                            dropped_items.push(it);
                        }
                        if empty {
                            false
                        } else {
                            let sl = chain.as_slice();
                            remaining_by_name += sl.len();
                            if let Some(lb) = latest_base_ver {
                                above_latest += sl.iter().filter(|i| i.schema_version > lb).count();
                            }
                            new_max = new_max.max(chain.latest().schema_version);
                            true
                        }
                    });
                    !inner.is_empty()
                });
                self.by_name_shard_max_ver[s].store(new_max, Ordering::Release);
                self.by_name_snaps[s].invalidate_locked()
            };
            drop(dropped_snap);
            drop(dropped_items);
        }

        for (s, removed_id_items) in removed_id_items_by_shard.iter_mut().enumerate() {
            if self.by_id_shard_max_ver[s].load(Ordering::Acquire) == i64::MIN
                && removed_id_items.is_empty()
            {
                continue;
            }
            let mut dropped_items: Vec<Arc<CompactTableItem>> = Vec::new();
            let dropped_snap = {
                let mut map = self.by_id_shards[s].write();
                // M1: remove `(table_id, schema_version)` entries pruned from `by_name` ONLY when
                // `by_id` still holds the exact same `Arc<CompactTableItem>` (`Arc::ptr_eq`).
                // On a rename `x -> y` at `(tid, v)`, `by_id` holds `live(y)` while `by_name`
                // prunes `tomb(x)`, so `Arc::ptr_eq` is false and the live rename entry is kept.
                for (tid, ver, target_item) in removed_id_items.drain(..) {
                    let remove_key = match map.get_mut(&tid) {
                        Some(chain) => matches!(
                            chain.remove_matching_item(ver, &target_item),
                            VersionRemoveResult::RemovedLast
                        ),
                        None => false,
                    };
                    if remove_key {
                        map.remove(&tid);
                    }
                    dropped_items.push(target_item);
                }
                let mut new_max = i64::MIN;
                map.retain(|&tid, chain| {
                    let (mut rem, empty) =
                        chain.gc_prune(anchor_base_ver, effective_cut, drop_at_anchor_base);
                    dropped_items.append(&mut rem);
                    if empty {
                        false
                    } else {
                        // If a surviving delta entry `<= effective_cut` strictly supersedes a
                        // surviving BaseIndex item for `tid`, evict that shadowed BaseIndex SIEVE
                        // key so CachedTableImpl instances release immediately (e.g. ALTER NOCACHE).
                        if let Some(anchor) = chain.latest_in_range(anchor_base_ver, effective_cut)
                        {
                            for g in surviving_gens {
                                if g.base_version < anchor.schema_version
                                    && let Some(base_item) = g.lookup_by_id(tid)
                                    && base_item.schema_version < anchor.schema_version
                                {
                                    evict_keys.push(TableCacheKey {
                                        table_id: tid,
                                        schema_version: base_item.schema_version,
                                    });
                                }
                            }
                        }
                        new_max = new_max.max(chain.latest().schema_version);
                        true
                    }
                });
                self.by_id_shard_max_ver[s].store(new_max, Ordering::Release);
                self.by_id_snaps[s].invalidate_locked()
            };
            drop(dropped_snap);
            drop(dropped_items);
        }

        self.entry_count.store(remaining_by_name, Ordering::Relaxed);
        self.entries_above_latest_base
            .store(above_latest, Ordering::Relaxed);
        self.last_gc_cut_ver
            .fetch_max(effective_cut, Ordering::Release);
        (removed_by_name, pruned_above_compact, evict_keys)
    }

    /// Total cloned entries currently held across published wait-free `DeltaSnap` shard snapshots
    /// (`by_name_snaps` + `by_id_snaps`, bench/diagnostics memory accounting for S4).
    pub(crate) fn delta_snap_entry_count(&self) -> usize {
        let mut total = 0usize;
        for s in 0..DELTA_SHARDS {
            if let Some(m) = self.by_name_snaps[s].snap.load().as_deref() {
                total += m.values().map(BTreeMap::len).sum::<usize>();
            }
            if let Some(m) = self.by_id_snaps[s].snap.load().as_deref() {
                total += m.len();
            }
        }
        total
    }

    /// Off-lock merge of `base` + delta entries in `[base.base_version, compact_ver]` into a new
    /// immutable [`BaseIndex`] at `compact_ver`. Never holds `reload_write_mu`; acquires each
    /// active shard read lock briefly one at a time, ignores concurrent forward writes
    /// `> compact_ver`, and aborts early (returning `None` before allocating or finishing the new
    /// `BaseIndex`) if `full_reload_in_flight` becomes non-zero so a concurrent full reload never
    /// triggers a transient third `BaseIndex` copy in memory.
    pub(crate) fn build_compacted_base(
        &self,
        base: &BaseIndex,
        compact_ver: i64,
        full_reload_in_flight: &AtomicUsize,
        #[cfg(test)] mid_scan_hook: Option<&(dyn Fn(usize) + Send + Sync)>,
    ) -> Option<BaseIndex> {
        let floor_ver = base.base_version;
        // 1. Collect newest overlay item in [floor_ver, compact_ver] across active shards.
        let mut overlay: BTreeMap<Arc<str>, BTreeMap<Arc<str>, Arc<CompactTableItem>>> =
            BTreeMap::new();
        for s in 0..DELTA_SHARDS {
            if full_reload_in_flight.load(Ordering::Acquire) > 0 {
                return None;
            }
            #[cfg(test)]
            if let Some(hook) = mid_scan_hook {
                hook(s);
                if full_reload_in_flight.load(Ordering::Acquire) > 0 {
                    return None;
                }
            }
            let max_v = self.by_name_shard_max_ver[s].load(Ordering::Acquire);
            if max_v == i64::MIN || max_v < floor_ver {
                continue;
            }
            let outer = self.by_name_shards[s].read();
            for (db_l, inner) in outer.iter() {
                for (tbl_l, chain) in inner.iter() {
                    if let Some(item) = chain.latest_in_range(floor_ver, compact_ver) {
                        overlay
                            .entry(Arc::clone(db_l))
                            .or_default()
                            .insert(Arc::clone(tbl_l), Arc::clone(item));
                    }
                }
            }
        }

        if full_reload_in_flight.load(Ordering::Acquire) > 0 {
            return None;
        }

        // 2. Linear sorted merge of `base.by_name` and `overlay`.
        let mut by_name_vec: Vec<BaseDbEntry> =
            Vec::with_capacity(base.by_name.len() + overlay.len());
        let mut id_pairs: Vec<(i64, Arc<CompactTableItem>)> =
            Vec::with_capacity(base.entry_count + 64);
        let mut total_entries = 0usize;

        let mut base_db_iter = base.by_name.iter().peekable();
        let mut delta_db_iter = overlay.into_iter().peekable();

        loop {
            if full_reload_in_flight.load(Ordering::Acquire) > 0 {
                return None;
            }
            match (base_db_iter.peek(), delta_db_iter.peek()) {
                (None, None) => break,
                (Some((b_db, _)), None) => {
                    let (db_l, tbls) = base_db_iter.next().unwrap();
                    let _ = b_db;
                    // Untouched DB: clone slice pointers reusing existing `Arc<str>` & `Arc<CompactTableItem>`.
                    let mut cloned: Vec<(Arc<str>, Arc<CompactTableItem>)> =
                        Vec::with_capacity(tbls.len());
                    for (t_l, item) in tbls.iter() {
                        id_pairs.push((item.table_id, Arc::clone(item)));
                        cloned.push((Arc::clone(t_l), Arc::clone(item)));
                    }
                    total_entries += cloned.len();
                    by_name_vec.push((Arc::clone(db_l), cloned.into_boxed_slice()));
                }
                (None, Some(_)) => {
                    let (db_l, d_tbls) = delta_db_iter.next().unwrap();
                    let mut out: Vec<(Arc<str>, Arc<CompactTableItem>)> =
                        Vec::with_capacity(d_tbls.len());
                    for (_, item) in d_tbls {
                        if !item.tomb {
                            id_pairs.push((item.table_id, Arc::clone(&item)));
                            out.push((Arc::clone(&item.table_name_l), item));
                        }
                    }
                    if !out.is_empty() {
                        total_entries += out.len();
                        by_name_vec.push((db_l, out.into_boxed_slice()));
                    }
                }
                (Some((b_db, _)), Some((d_db, _))) => match b_db.as_ref().cmp(d_db.as_ref()) {
                    std::cmp::Ordering::Less => {
                        let (db_l, tbls) = base_db_iter.next().unwrap();
                        let mut cloned: Vec<(Arc<str>, Arc<CompactTableItem>)> =
                            Vec::with_capacity(tbls.len());
                        for (t_l, item) in tbls.iter() {
                            id_pairs.push((item.table_id, Arc::clone(item)));
                            cloned.push((Arc::clone(t_l), Arc::clone(item)));
                        }
                        total_entries += cloned.len();
                        by_name_vec.push((Arc::clone(db_l), cloned.into_boxed_slice()));
                    }
                    std::cmp::Ordering::Greater => {
                        let (db_l, d_tbls) = delta_db_iter.next().unwrap();
                        let mut out: Vec<(Arc<str>, Arc<CompactTableItem>)> =
                            Vec::with_capacity(d_tbls.len());
                        for (_, item) in d_tbls {
                            if !item.tomb {
                                id_pairs.push((item.table_id, Arc::clone(&item)));
                                out.push((Arc::clone(&item.table_name_l), item));
                            }
                        }
                        if !out.is_empty() {
                            total_entries += out.len();
                            by_name_vec.push((db_l, out.into_boxed_slice()));
                        }
                    }
                    std::cmp::Ordering::Equal => {
                        let (db_l, b_tbls) = base_db_iter.next().unwrap();
                        let (_, d_tbls) = delta_db_iter.next().unwrap();
                        let mut out: Vec<(Arc<str>, Arc<CompactTableItem>)> =
                            Vec::with_capacity(b_tbls.len() + d_tbls.len());
                        let mut b_it = b_tbls.iter().peekable();
                        let mut d_it = d_tbls.into_iter().peekable();
                        loop {
                            match (b_it.peek(), d_it.peek()) {
                                (None, None) => break,
                                (Some(_), None) => {
                                    let (t_l, item) = b_it.next().unwrap();
                                    id_pairs.push((item.table_id, Arc::clone(item)));
                                    out.push((Arc::clone(t_l), Arc::clone(item)));
                                }
                                (None, Some(_)) => {
                                    let (_, item) = d_it.next().unwrap();
                                    if !item.tomb {
                                        id_pairs.push((item.table_id, Arc::clone(&item)));
                                        out.push((Arc::clone(&item.table_name_l), item));
                                    }
                                }
                                (Some((bt, _)), Some((dt, _))) => {
                                    match bt.as_ref().cmp(dt.as_ref()) {
                                        std::cmp::Ordering::Less => {
                                            let (t_l, item) = b_it.next().unwrap();
                                            id_pairs.push((item.table_id, Arc::clone(item)));
                                            out.push((Arc::clone(t_l), Arc::clone(item)));
                                        }
                                        std::cmp::Ordering::Greater => {
                                            let (_, item) = d_it.next().unwrap();
                                            if !item.tomb {
                                                id_pairs.push((item.table_id, Arc::clone(&item)));
                                                out.push((Arc::clone(&item.table_name_l), item));
                                            }
                                        }
                                        std::cmp::Ordering::Equal => {
                                            let _ = b_it.next();
                                            let (_, item) = d_it.next().unwrap();
                                            if !item.tomb {
                                                id_pairs.push((item.table_id, Arc::clone(&item)));
                                                out.push((Arc::clone(&item.table_name_l), item));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        if !out.is_empty() {
                            total_entries += out.len();
                            by_name_vec.push((Arc::clone(db_l), out.into_boxed_slice()));
                        }
                    }
                },
            }
        }

        if full_reload_in_flight.load(Ordering::Acquire) > 0 {
            return None;
        }

        // 3. Build parallel sorted `by_id_keys` / `by_id_vals` (newest schema_version wins on duplicate ID).
        id_pairs.sort_unstable_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.schema_version.cmp(&b.1.schema_version))
        });
        let mut by_id_keys = Vec::with_capacity(id_pairs.len());
        let mut by_id_vals = Vec::with_capacity(id_pairs.len());
        for (tid, item) in id_pairs {
            if by_id_keys.last().copied() == Some(tid) {
                if let Some(last_v) = by_id_vals.last_mut() {
                    *last_v = item;
                }
            } else {
                by_id_keys.push(tid);
                by_id_vals.push(item);
            }
        }

        Some(BaseIndex {
            base_version: compact_ver,
            is_full_load: false,
            absorbed_base_ver: AtomicBool::new(true),
            by_name: by_name_vec.into_boxed_slice(),
            by_id_keys: by_id_keys.into_boxed_slice(),
            by_id_vals: by_id_vals.into_boxed_slice(),
            entry_count: total_entries,
        })
    }
}

/// Top-level immutable index view published via `ArcSwap<IndexState>`.
pub(crate) struct IndexState {
    /// Active full-load / compacted baseline generations sorted strictly descending by
    /// `base_version` (`gens[0]` is newest; steady-state len == 1).
    pub(crate) gens: Vec<Arc<BaseIndex>>,
    /// Shared 64-shard incremental overlay (O(1) `Arc::clone` across generation switches).
    pub(crate) delta: Arc<DeltaIndex>,
}

impl IndexState {
    pub(crate) fn new() -> Self {
        Self {
            gens: Vec::new(),
            delta: Arc::new(DeltaIndex::new()),
        }
    }

    /// Selects the newest baseline generation with `base_version <= query_ver`.
    #[inline]
    pub(crate) fn gen_for(&self, query_ver: i64) -> Option<&Arc<BaseIndex>> {
        self.gens.iter().find(|g| g.base_version <= query_ver)
    }

    /// Total entry count across all active generations + delta (observability / GC reporting).
    pub(crate) fn total_entry_count(&self) -> usize {
        let gen_entries: usize = self.gens.iter().map(|g| g.entry_count).sum();
        gen_entries + self.delta.entry_count.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn search_by_id(
        &self,
        query_ver: i64,
        table_id: i64,
    ) -> Option<Arc<CompactTableItem>> {
        let gen_opt = self.gen_for(query_ver);
        let floor_ver = gen_opt.map_or(i64::MIN, |g| g.base_version);
        if let Some(item) = self
            .delta
            .lookup_by_id_in_range(table_id, floor_ver, query_ver)
        {
            return (!item.tomb).then_some(item);
        }
        gen_opt
            .and_then(|g| g.lookup_by_id(table_id))
            .map(Arc::clone)
    }

    #[inline]
    pub(crate) fn search_by_name(
        &self,
        query_ver: i64,
        db_l: &str,
        tbl_l: &str,
    ) -> Option<Arc<CompactTableItem>> {
        let gen_opt = self.gen_for(query_ver);
        let floor_ver = gen_opt.map_or(i64::MIN, |g| g.base_version);
        if let Some(item) = self
            .delta
            .lookup_by_name_in_range(db_l, tbl_l, floor_ver, query_ver)
        {
            return (!item.tomb).then_some(item);
        }
        gen_opt
            .and_then(|g| g.lookup_by_name(db_l, tbl_l))
            .map(Arc::clone)
    }

    /// Eviction lookup preserving Go `EvictTable` exact `(db.o, db.l, tbl.o, tbl.l)` matching.
    pub(crate) fn find_for_evict(
        &self,
        query_ver: i64,
        schema: &CIStr,
        tbl: &CIStr,
    ) -> Option<(i64, i64)> {
        let gen_opt = self.gen_for(query_ver);
        let floor_ver = gen_opt.map_or(i64::MIN, |g| g.base_version);

        let s = name_shard(&schema.l);
        let max_v = self.delta.by_name_shard_max_ver[s].load(Ordering::Acquire);
        if max_v != i64::MIN && max_v >= floor_ver {
            let outer = self.delta.by_name_shards[s].read();
            if let Some(chain) = outer
                .get(schema.l.as_str())
                .and_then(|m| m.get(tbl.l.as_str()))
            {
                for item in chain.as_slice().iter().rev() {
                    if item.schema_version < floor_ver {
                        break;
                    }
                    if &item.db.name != schema
                        || item.table_name_l.as_ref() != tbl.l
                        || item.table_name_o() != tbl.o
                    {
                        return None;
                    }
                    if item.schema_version > query_ver {
                        continue;
                    }
                    return (!item.tomb).then_some((item.table_id, item.schema_version));
                }
            }
        }

        gen_opt
            .and_then(|g| g.lookup_by_name(&schema.l, &tbl.l))
            .filter(|item| {
                &item.db.name == schema
                    && item.table_name_l.as_ref() == tbl.l
                    && item.table_name_o() == tbl.o
                    && !item.tomb
            })
            .map(|item| (item.table_id, item.schema_version))
    }

    /// Visits all visible items in a single DB in descending `table_l` order (preserving Go's
    /// full `(o, l)` `CIStr` dedup quirk for case-only renames). Returns `false` if the DB had
    /// zero visible entries (even tombstones) at `query_ver`.
    pub(crate) fn visit_db_reverse(
        &self,
        query_ver: i64,
        db_l: &str,
        mut on_item: impl FnMut(&CompactTableItem),
    ) -> bool {
        let gen_opt = self.gen_for(query_ver);
        let floor_ver = gen_opt.map_or(i64::MIN, |g| g.base_version);
        let base_slice = gen_opt.and_then(|g| g.db_slice(db_l));

        let s = name_shard(db_l);
        let max_v = self.delta.by_name_shard_max_ver[s].load(Ordering::Acquire);
        if max_v == i64::MIN || max_v < floor_ver {
            // Zero-lock fast path directly over contiguous BaseIndex slice!
            let Some(slice) = base_slice else {
                return false;
            };
            let mut saw_visible = false;
            for (_, item) in slice.iter().rev() {
                saw_visible = true;
                if !item.tomb {
                    on_item(item);
                }
            }
            return saw_visible;
        }

        let outer = self.delta.by_name_shards[s].read();
        let delta_map = outer.get(db_l);
        if base_slice.is_none() && delta_map.is_none() {
            return false;
        }

        let mut saw_visible = false;
        let mut curr: Option<Arc<CompactTableItem>> = None;
        let mut emit = |item: &Arc<CompactTableItem>| {
            saw_visible = true;
            if curr.as_ref().is_none_or(|c| !c.same_table_cistr(item)) {
                curr = Some(Arc::clone(item));
                if !item.tomb {
                    on_item(item);
                }
            }
        };

        let gc_cut = self.delta.last_gc_cut_ver.load(Ordering::Acquire);
        let mut b_iter = base_slice.unwrap_or(&[]).iter().rev().peekable();
        let mut d_iter = delta_map
            .map(|m| m.iter().rev())
            .into_iter()
            .flatten()
            .peekable();

        loop {
            match (b_iter.peek(), d_iter.peek()) {
                (None, None) => break,
                (Some(_), None) => {
                    let (_, b_item) = b_iter.next().unwrap();
                    emit(b_item);
                }
                (None, Some(_)) => {
                    let (_, chain) = d_iter.next().unwrap();
                    for item in chain.as_slice().iter().rev() {
                        if item.schema_version < floor_ver {
                            break;
                        }
                        if item.schema_version > query_ver {
                            continue;
                        }
                        emit(item);
                    }
                }
                (Some((bt, _)), Some((dt, _))) => match bt.as_ref().cmp(dt.as_ref()) {
                    std::cmp::Ordering::Greater => {
                        let (_, b_item) = b_iter.next().unwrap();
                        emit(b_item);
                    }
                    std::cmp::Ordering::Less => {
                        let (_, chain) = d_iter.next().unwrap();
                        for item in chain.as_slice().iter().rev() {
                            if item.schema_version < floor_ver {
                                break;
                            }
                            if item.schema_version > query_ver {
                                continue;
                            }
                            emit(item);
                        }
                    }
                    std::cmp::Ordering::Equal => {
                        let (_, b_item) = b_iter.next().unwrap();
                        let (_, chain) = d_iter.next().unwrap();
                        let mut skip_base = false;
                        for item in chain.as_slice().iter().rev() {
                            if item.schema_version < floor_ver {
                                break;
                            }
                            if item.schema_version > query_ver {
                                continue;
                            }
                            if item.schema_version == floor_ver
                                || (item.schema_version <= gc_cut
                                    && b_item.schema_version < item.schema_version)
                            {
                                skip_base = true;
                            }
                            emit(item);
                        }
                        if !skip_base {
                            emit(b_item);
                        }
                    }
                },
            }
        }
        saw_visible
    }

    /// Visits all visible items across all DBs in descending `(db_l, table_l)` order (preserving
    /// Go's `(o, l)` `CIStr` dedup quirk). Holds zero shard locks while invoking `on_item`.
    pub(crate) fn visit_all_reverse(
        &self,
        query_ver: i64,
        mut on_item: impl FnMut(&CompactTableItem) -> bool,
    ) {
        let gen_opt = self.gen_for(query_ver);
        let floor_ver = gen_opt.map_or(i64::MIN, |g| g.base_version);

        // Fast check: any active delta shard with max_ver >= floor_ver?
        let mut active_shards: Vec<usize> = Vec::new();
        for s in 0..DELTA_SHARDS {
            let max_v = self.delta.by_name_shard_max_ver[s].load(Ordering::Acquire);
            if max_v != i64::MIN && max_v >= floor_ver {
                active_shards.push(s);
            }
        }

        if active_shards.is_empty() {
            // Zero-lock fast path over contiguous BaseIndex slices!
            let Some(base) = gen_opt else {
                return;
            };
            for (_, tbls) in base.by_name.iter().rev() {
                for (_, item) in tbls.iter().rev() {
                    if !item.tomb && !on_item(item) {
                        return;
                    }
                }
            }
            return;
        }

        // Collect only the visible delta chains from active shards, releasing every shard read
        // lock before invoking the caller's callback.
        let mut delta_dbs: VisibleDeltaDbs = BTreeMap::new();
        for s in active_shards {
            let outer = self.delta.by_name_shards[s].read();
            for (db_l, inner) in outer.iter() {
                for (tbl_l, chain) in inner.iter() {
                    let mut vis: Vec<Arc<CompactTableItem>> = Vec::new();
                    for item in chain.as_slice().iter().rev() {
                        if item.schema_version < floor_ver {
                            break;
                        }
                        if item.schema_version > query_ver {
                            continue;
                        }
                        vis.push(Arc::clone(item));
                    }
                    if !vis.is_empty() {
                        delta_dbs
                            .entry(Arc::clone(db_l))
                            .or_default()
                            .insert(Arc::clone(tbl_l), vis);
                    }
                }
            }
        }

        let mut pivot: Option<Arc<CompactTableItem>> = None;
        let mut emit = |item: &Arc<CompactTableItem>| -> bool {
            if let Some(ref p) = pivot
                && p.same_db_and_table_cistr(item)
            {
                return true;
            }
            pivot = Some(Arc::clone(item));
            if !item.tomb {
                return on_item(item);
            }
            true
        };

        let gc_cut = self.delta.last_gc_cut_ver.load(Ordering::Acquire);
        let base_dbs: &[BaseDbEntry] = gen_opt.map_or(&[], |g| &g.by_name);
        let mut b_db_iter = base_dbs.iter().rev().peekable();
        let mut d_db_iter = delta_dbs.into_iter().rev().peekable();

        loop {
            match (b_db_iter.peek(), d_db_iter.peek()) {
                (None, None) => break,
                (Some(_), None) => {
                    let (_, tbls) = b_db_iter.next().unwrap();
                    for (_, item) in tbls.iter().rev() {
                        if !emit(item) {
                            return;
                        }
                    }
                }
                (None, Some(_)) => {
                    let (_, d_tbls) = d_db_iter.next().unwrap();
                    for (_, vis) in d_tbls.into_iter().rev() {
                        for item in &vis {
                            if !emit(item) {
                                return;
                            }
                        }
                    }
                }
                (Some((b_db, _)), Some((d_db, _))) => match b_db.as_ref().cmp(d_db.as_ref()) {
                    std::cmp::Ordering::Greater => {
                        let (_, tbls) = b_db_iter.next().unwrap();
                        for (_, item) in tbls.iter().rev() {
                            if !emit(item) {
                                return;
                            }
                        }
                    }
                    std::cmp::Ordering::Less => {
                        let (_, d_tbls) = d_db_iter.next().unwrap();
                        for (_, vis) in d_tbls.into_iter().rev() {
                            for item in &vis {
                                if !emit(item) {
                                    return;
                                }
                            }
                        }
                    }
                    std::cmp::Ordering::Equal => {
                        let (_, b_tbls) = b_db_iter.next().unwrap();
                        let (_, d_tbls) = d_db_iter.next().unwrap();
                        let mut b_it = b_tbls.iter().rev().peekable();
                        let mut d_it = d_tbls.into_iter().rev().peekable();
                        loop {
                            match (b_it.peek(), d_it.peek()) {
                                (None, None) => break,
                                (Some(_), None) => {
                                    let (_, b_item) = b_it.next().unwrap();
                                    if !emit(b_item) {
                                        return;
                                    }
                                }
                                (None, Some(_)) => {
                                    let (_, vis) = d_it.next().unwrap();
                                    for item in &vis {
                                        if !emit(item) {
                                            return;
                                        }
                                    }
                                }
                                (Some((bt, _)), Some((dt, _))) => {
                                    match bt.as_ref().cmp(dt.as_ref()) {
                                        std::cmp::Ordering::Greater => {
                                            let (_, b_item) = b_it.next().unwrap();
                                            if !emit(b_item) {
                                                return;
                                            }
                                        }
                                        std::cmp::Ordering::Less => {
                                            let (_, vis) = d_it.next().unwrap();
                                            for item in &vis {
                                                if !emit(item) {
                                                    return;
                                                }
                                            }
                                        }
                                        std::cmp::Ordering::Equal => {
                                            let (_, b_item) = b_it.next().unwrap();
                                            let (_, vis) = d_it.next().unwrap();
                                            let mut skip_base = false;
                                            for item in &vis {
                                                if item.schema_version == floor_ver
                                                    || (item.schema_version <= gc_cut
                                                        && b_item.schema_version
                                                            < item.schema_version)
                                                {
                                                    skip_base = true;
                                                }
                                                if !emit(item) {
                                                    return;
                                                }
                                            }
                                            if !skip_base && !emit(b_item) {
                                                return;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                },
            }
        }
    }

    /// Convenience helper for `schema_simple_table_infos` returning `Option<Vec<TableNameInfo>>`.
    pub(crate) fn simple_table_infos_for_db(
        &self,
        query_ver: i64,
        db_l: &str,
        mut keep: impl FnMut(&CompactTableItem) -> bool,
    ) -> Option<Vec<TableNameInfo>> {
        let mut ret = Vec::new();
        let saw_visible = self.visit_db_reverse(query_ver, db_l, |item| {
            if keep(item) {
                ret.push(TableNameInfo {
                    id: item.table_id,
                    name: item.table_name_cistr(),
                });
            }
        });
        if !saw_visible {
            return None;
        }
        Some(ret)
    }
}

/// Write-side coordinator protected by `Data::reload_write_mu` (readers never touch this).
pub(crate) struct WriteCoord {
    /// Incremented ONLY on generation insert/replace (NOT when `GCOldVersion` trims older tail
    /// generations `< gens[0]`), so concurrent GC tail trims do not abort compaction (S2).
    pub(crate) gens_insert_seq: u64,
    /// Target `compact_ver` of the currently running off-lock compaction, if any.
    pub(crate) active_compact_ver: Option<i64>,
    /// Exact count of external `delta` entries with `ver > active_compact_ver` added during the
    /// active compaction window; assigned to `entries_above_latest_base` in O(1) at swap.
    pub(crate) writes_above_active_compact: usize,
    /// End time of the last compaction attempt (whether succeeded or aborted), enforcing
    /// `compact_min_interval` cooldown against rebuild storms (S1).
    pub(crate) last_compact_attempt_at: Option<Instant>,
    /// True while `Builder::init_with_db_infos` is staging an off-lock full reload.
    pub(crate) full_reload_in_flight: bool,
    pub(crate) compact_threshold: usize,
    pub(crate) compact_min_interval: Duration,
}

impl WriteCoord {
    pub(crate) fn new() -> Self {
        Self {
            gens_insert_seq: 0,
            active_compact_ver: None,
            writes_above_active_compact: 0,
            last_compact_attempt_at: None,
            full_reload_in_flight: false,
            compact_threshold: DEFAULT_DELTA_COMPACT_THRESHOLD,
            compact_min_interval: DEFAULT_DELTA_COMPACT_MIN_INTERVAL,
        }
    }
}

/// Outcome of [`crate::infoschema_v2::Data::try_compact_delta`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactOutcome {
    Compacted { new_base_ver: i64 },
    SkippedNotNeeded,
    SkippedCooldown,
    SkippedBusy,
    SkippedGenerationCap,
    AbortedRetriesExhausted,
}

/// Inserts or replaces `new_base` into `gens` keeping strict descending `base_version` order.
/// Returns `(new_gens, replaced_same_version)`.
pub(crate) fn insert_generation_desc(
    current: &[Arc<BaseIndex>],
    new_base: Arc<BaseIndex>,
) -> (Vec<Arc<BaseIndex>>, bool) {
    let ver = new_base.base_version;
    let mut next = Vec::with_capacity(current.len() + 1);
    let mut inserted = false;
    let mut replaced = false;
    for g in current {
        if !inserted && g.base_version == ver {
            next.push(Arc::clone(&new_base));
            inserted = true;
            replaced = true;
        } else if !inserted && g.base_version < ver {
            next.push(Arc::clone(&new_base));
            inserted = true;
            next.push(Arc::clone(g));
        } else {
            next.push(Arc::clone(g));
        }
    }
    if !inserted {
        next.push(new_base);
    }
    (next, replaced)
}
