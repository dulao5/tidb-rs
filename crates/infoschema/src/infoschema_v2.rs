//! go-file: pkg/infoschema/infoschema_v2.go
//!
//! Infoschema v2: [`Data`], the multi-version index of all schemas and tables shared by
//! every InfoSchema version of a node, and [`InfoSchemaV2`], one version's view of it.
//!
//! Exception A3 (specs/D06.3-infoschema/spec.md §5). The business logic is Go's: the same
//! items keyed by (name or ID, schema version), tomb records, the version-visibility
//! search, the GC and full-load reset rules, the SIEVE table cache. The layout differs:
//! - each Go `atomic.Pointer[btree.BTreeG[T]]` (copy-on-write B-tree, compare-and-swap) is
//!   one `RwLock<BTreeMap<key, item>>` updated in place. The builder is the only writer
//!   (it runs under the domain's reload lock, as in Go), every item carries its schema
//!   version, and readers skip versions newer than theirs, so readers see what they would
//!   see in Go (§5.1);
//! - Go's `compareXxx` functions are the map keys;
//! - the table cache charges Rust sizes ([`crate::sieve`]);
//! - `specials` (Go `sync.Map`) is a map ordered by name (M-MAPORDER);
//! - `tidb_schema_cache_size = 0` (v1 in Go) is an unbounded cache (§5.4).

#![allow(non_upper_case_globals)]

// go-exception: A3 compareByID (D06.3 spec §5 / #560 S4: BTreeMap<i64, VersionChain> replaces Go BTreeG comparator)
// go-exception: A3 compareByName (D06.3 spec §5 / #560 S4: two-level db->table BTreeMap replaces Go BTreeG comparator)
// go-exception: A3 search (D06.3 spec §5 / #560 S4: VersionChain direct lookup replaces Go BTreeG generic search)
// go-exception: A3 tableByNameHelper.onItem (D06.3 spec §5 / #560 S4: two-level BTreeMap lookup replaces Go BTreeG visitor)

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::{Duration, Instant};

use arc_swap::{ArcSwap, ArcSwapOption};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::incompatible_metadata::{
    DedupLogSet, MAX_SUPPORTED_TABLE_INFO_VERSION, bare_detail, is_incompatible_metadata,
};
use tidb_base::terror;
use tidb_kv::kv::PriorityHigh;
use tidb_kv::option::{Priority, TiKVClientReadTimeout};
use tidb_kv::version::{MaxVersion, new_version};
use tidb_model::{
    AffectedOption, DBInfo, FKVersion1, PartitionDefinition, ReferredFKInfo, SchemaDiff, TableInfo,
    TableNameInfo,
};
use tidb_parser::model::CIStr;

use crate::autoid::{self, Requirement};
use crate::builder::{
    Builder, Factory, append_affected_ids, apply_create_table,
    convert_charset_collate_to_lower_case_if_need, convert_old_version_utf8_to_utf8mb4_if_need,
    drop_table_for_update, table_from_meta, table_id_is_valid,
};
use crate::bundle_builder::BundleInfoBuilder;
use crate::context::{self as infoschemacontext, SpecialAttributeFilter, TableInfoResult};
use crate::error::{ErrDatabaseExists, ErrDatabaseNotExists, ErrTableNotExists};
pub use crate::index_v2::CompactOutcome;
use crate::index_v2::{
    BaseIndex, CompactTableItem, DELTA_COMPACT_MAX_RETRIES, IndexState, InternedDb,
    MAX_LIVE_GENERATIONS, WriteCoord, compact_table_name_from_orig, insert_generation_desc,
};
use crate::infoschema::{
    InfoSchemaMisc, SchemaTables, get_table_info, get_table_info_list, new_info_schema,
};
use crate::meta::{self, ErrDBNotExists, Mutator};
use crate::metadef;
use crate::sieve::{Sieve, SieveEntryRef, new_sieve};
use crate::table::TableRef;

/// tableItem is the btree item sorted by name or by id.
#[derive(Clone, Debug, PartialEq)]
pub struct TableItem {
    pub db_name: CIStr,
    pub db_id: i64,
    pub table_name: CIStr,
    pub table_id: i64,
    pub schema_version: i64,
    pub tomb: bool,
}

#[derive(Clone)]
struct SchemaItem {
    schema_version: i64,
    db_info: Arc<DBInfo>,
    tomb: bool,
}

#[derive(Clone)]
struct SchemaIDName {
    schema_version: i64,
    id: i64,
    name: CIStr,
    tomb: bool,
}

#[derive(Clone)]
struct ReferredForeignKeyItem {
    schema_version: i64,
    db_name: String,
    table_name: String,
    referred_fk_info: Vec<Arc<ReferredFKInfo>>,
    tomb: bool,
}

impl SchemaItem {
    // go: schemaItem.Name L1
    fn name(&self) -> &str {
        &self.db_info.name.l
    }
}

/// versionAndTimestamp is the tuple of schema version and timestamp.
#[derive(Clone, Copy, Debug)]
struct VersionAndTimestamp {
    schema_version: i64,
    timestamp: u64,
}

/// One multi-version index (Go `atomic.Pointer[btree.BTreeG[T]]`, A3 §5.1).
type Index<K, V> = RwLock<BTreeMap<K, V>>;

/// Fixed direct-mapped hot-slot capacities per [`InfoSchemaV2`] snapshot (`rs-native-opt`,
/// aligned with `#560` / `#1571`). `InfoCache` bounds live snapshots (default 16), so total
/// hot-cache metadata across the node stays `< 20 KB` regardless of whether the cluster has 10
/// tables or 700,000 tables (`0 B/table`).
const HOT_TABLE_NAME_SLOTS: usize = 64;
const HOT_TABLE_ID_SLOTS: usize = 64;
const HOT_SCHEMA_NAME_SLOTS: usize = 16;

#[cfg(test)]
std::thread_local! {
    static HOT_SLOT_PRE_PUBLISH_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn invoke_hot_slot_pre_publish_hook() {
    HOT_SLOT_PRE_PUBLISH_HOOK.with(|cell| {
        let hook = cell.borrow_mut().take();
        if let Some(mut f) = hook {
            f();
            if cell.borrow().is_none() {
                *cell.borrow_mut() = Some(f);
            }
        }
    });
}

#[cfg(test)]
struct ScopedHotSlotPrePublishHook;

#[cfg(test)]
impl ScopedHotSlotPrePublishHook {
    fn install(f: impl FnMut() + 'static) -> Self {
        HOT_SLOT_PRE_PUBLISH_HOOK.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(f));
        });
        Self
    }
}

#[cfg(test)]
impl Drop for ScopedHotSlotPrePublishHook {
    fn drop(&mut self) {
        HOT_SLOT_PRE_PUBLISH_HOOK.with(|cell| {
            *cell.borrow_mut() = None;
        });
    }
}

#[inline]
fn fnv1a_step(mut h: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x1000_0000_01b3);
    }
    h
}

#[inline]
fn hot_table_name_slot_idx(db_l: &str, tbl_l: &str) -> usize {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    h = fnv1a_step(h, db_l.as_bytes());
    h = fnv1a_step(h, &[0xff]);
    h = fnv1a_step(h, tbl_l.as_bytes());
    ((h ^ (h >> 32)) as usize) & (HOT_TABLE_NAME_SLOTS - 1)
}

#[inline]
fn hot_table_id_slot_idx(table_id: i64) -> usize {
    let mut z = (table_id as u64).wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    ((z ^ (z >> 31)) as usize) & (HOT_TABLE_ID_SLOTS - 1)
}

#[inline]
fn hot_schema_name_slot_idx(db_l: &str) -> usize {
    let h = fnv1a_step(0xcbf2_9ce4_8422_2325u64, db_l.as_bytes());
    ((h ^ (h >> 32)) as usize) & (HOT_SCHEMA_NAME_SLOTS - 1)
}

struct HotTableNameSlot {
    bound_ver: i64,
    data_epoch: u64,
    db_l: Arc<str>,
    tbl_l: Arc<str>,
    entry: SieveEntryRef<TableRef>,
}

struct HotTableIdSlot {
    bound_ver: i64,
    data_epoch: u64,
    table_id: i64,
    entry: SieveEntryRef<TableRef>,
}

struct HotSchemaSlot {
    bound_ver: i64,
    data_epoch: u64,
    db_l: Arc<str>,
    db_info: Arc<DBInfo>,
}

/// Per-[`InfoSchemaV2`] wait-free direct-mapped hot lookup cache (`rs-native-opt`, no Go
/// counterpart, aligned with `#560` / `#1571`).
///
/// # Soundness Invariant
/// A hot-slot hit on `is: &InfoSchemaV2` returns `slot.entry.value()` (or `slot.db_info`) if
/// and only if ALL four guards hold simultaneously:
/// - **(a) Authority bypass guard**: the target is not a special/memory schema
///   (`!is_special_db` / `!is_mem_schema_id`) and `!data.has_incompatible.load(Acquire)` so
///   virtual tables and Layer-3 `1105` incompatible markers always take the authoritative path.
/// - **(b) Snapshot version guard**: `slot.bound_ver == is.schema_meta_version()`, binding the
///   slot strictly to this immutable snapshot version (never leaking across `AS OF TIMESTAMP` /
///   `tidb_snapshot` or newer DDL versions).
/// - **(c) Data mutation epoch guard**: `slot.data_epoch == data.mutation_epoch.load(Acquire)`.
///   Every mutation to `Data`'s indexes (`by_name`, `by_id`, `schema_map`, `schema_id2_name`,
///   `gc_old_version`, `reset_before_full_load*`, `replace_shared_db_info`, incompatible
///   markers) unconditionally increments `data.mutation_epoch` (`Release`) while holding the
///   index write lock. Populators capture `epoch_before = data.mutation_epoch.load(Acquire)`
///   *before* acquiring any read lock and MUST store `epoch_before` (never a re-read epoch at
///   store time) into the slot; thus even a mutation landing in the window between the post-read
///   `mutation_epoch == epoch_before` check and `slot.store(...)` causes all subsequent readers
///   to see `slot.data_epoch != current_epoch` and reject the slot automatically.
/// - **(d) Per-entry SIEVE residency guard**: `!slot.entry.is_evicted()`. `Sieve` sets
///   `evicted = true` (`Release`) before removing, purging, or overwriting an entry, so cold
///   evictions in a 700k-table cache never disturb unrelated hot slots while evicted entries
///   can never be served as resident.
///
/// Under (a)–(d), the authoritative index lookup at `is.schema_meta_version()` is unchanged
/// since population and maps to the exact same resident SIEVE entry, so the hot-slot result is
/// guaranteed identical to the authoritative path (and every table hit marks `entry.visited`
/// and invokes `table_cache.record_hit()`).
// glue: version-bound wait-free hot lookup slots for InfoSchemaV2 (rs-native-opt)
struct VersionHotCache {
    by_name: [ArcSwapOption<HotTableNameSlot>; HOT_TABLE_NAME_SLOTS],
    by_id: [ArcSwapOption<HotTableIdSlot>; HOT_TABLE_ID_SLOTS],
    by_schema: [ArcSwapOption<HotSchemaSlot>; HOT_SCHEMA_NAME_SLOTS],
}

impl VersionHotCache {
    fn new() -> Self {
        Self {
            by_name: std::array::from_fn(|_| ArcSwapOption::empty()),
            by_id: std::array::from_fn(|_| ArcSwapOption::empty()),
            by_schema: std::array::from_fn(|_| ArcSwapOption::empty()),
        }
    }

    fn clear(&self) {
        for slot in &self.by_name {
            if slot.load().is_some() {
                slot.store(None);
            }
        }
        for slot in &self.by_id {
            if slot.load().is_some() {
                slot.store(None);
            }
        }
        for slot in &self.by_schema {
            if slot.load().is_some() {
                slot.store(None);
            }
        }
    }
}

/// btreeSet updates the btree: insert, or replace the item with the same key.
// go: btreeSet L2 (A3: one map under a lock, updated in place, not a copy-on-write B-tree behind an atomic pointer)
fn btree_set<K: Ord, V>(ptr: &Index<K, V>, key: K, item: V) {
    // log-skip: pkg/infoschema/infoschema_v2.go:101 A3 RwLock<BTreeMap> cannot have CAS write conflicts
    ptr.write().insert(key, item);
}

// glue: btree_set that bumps Data::mutation_epoch while holding the write lock (rs-native-opt)
fn btree_set_with_epoch<K: Ord, V>(ptr: &Index<K, V>, key: K, item: V, mutation_epoch: &AtomicU64) {
    let mut m = ptr.write();
    m.insert(key, item);
    mutation_epoch.fetch_add(1, Ordering::Release);
}

#[cfg(test)]
type CompactMidScanHook = Arc<dyn Fn(usize) + Send + Sync>;

type IdKey = (i64, i64);
type SchemaKey = (String, i64);
type FkKey = (String, String, i64);
type ResidentKey = (String, i64, i64);

/// Data is the core data struct of infoschema V2.
pub struct Data {
    /// Lock-free generational `BaseIndex` + 64-shard `DeltaIndex` (`rs-native-opt`,
    /// `specs/D06.3-infoschema/part2-560-spec.md` §10.3.2). Departs from Go's flat B-trees
    /// (`byName`/`byID`) so 700k full reloads build off-lock with zero write locks and swap
    /// atomically via `ArcSwap<IndexState>`.
    pub(crate) index: ArcSwap<IndexState>,

    /// Serializes index writes (full-load commit, delta writes, compaction swap, GC gen trim);
    /// readers NEVER acquire this lock.
    reload_write_mu: Mutex<WriteCoord>,

    /// Single-flight flag for off-lock delta compaction ([`Self::try_compact_delta`]).
    compacting: AtomicBool,

    /// Lock-free mirror of active [`FullReloadGuard`]s checked per shard / per DB inside
    /// `DeltaIndex::build_compacted_base` so off-lock compaction aborts early instead of building
    /// a transient third `BaseIndex` (~200 MiB at 700k tables) when a full reload starts.
    full_reload_in_flight_count: AtomicUsize,

    /// Optional test hook invoked per shard inside `DeltaIndex::build_compacted_base` to
    /// deterministically exercise compaction race guards (S1/S2/S3).
    #[cfg(test)]
    compact_mid_scan_hook: Mutex<Option<CompactMidScanHook>>,

    /// Per-database `(id, O, L)` weak interner keyed by `db.l` so 700k tables share ~100
    /// `Arc<InternedDb>`s while dropped/renamed DBs are freed immediately and pruned on GC.
    db_interner: RwLock<HashMap<String, Vec<Weak<InternedDb>>>>,

    /// For the SchemaByName API, sorted by {dbName, schemaVersion} => model.DBInfo
    /// Stores the full data in memory.
    schema_map: Index<SchemaKey, SchemaItem>,

    /// For the SchemaByID API, sorted by {id, schemaVersion}
    /// Stores only id, name and schemaVersion in memory.
    schema_id2_name: Index<IdKey, SchemaIDName>,

    /// referredForeignKeys records all table's ReferredFKInfo.
    referred_foreign_keys: Index<FkKey, ReferredForeignKeyItem>,

    pub(crate) table_cache: Sieve<TableCacheKey, TableRef>,

    /// sorted by both SchemaVersion and timestamp in descending order, assume they have same
    /// order
    version_timestamps: RwLock<Vec<VersionAndTimestamp>>,

    /// For information_schema/metrics_schema/performance_schema etc
    specials: RwLock<BTreeMap<String, Arc<SchemaTables>>>,

    /// pid2tid is used by FindTableInfoByPartitionID, it stores {partitionID,
    /// schemaVersion} => table ID. Need full data in memory!
    pid2tid: Index<IdKey, PartitionItem>,
    /// Monotonic mutation counter & clean-GC watermark for `pid2tid` (#560 S6a).
    pid2tid_write_gen: AtomicU64,
    pid2tid_gc_clean_ver: AtomicI64,

    /// tableInfoResident stores {dbName, tableID, schemaVersion} => model.TableInfo
    /// It is part of the model.TableInfo data kept in memory to accelerate the list tables
    /// API. We observe the pattern that list table API always come with filter.
    /// All model.TableInfo with special attributes are here, currently the special
    /// attributes including: TTLInfo, TiFlashReplica
    /// PlacementPolicyRef, Partition might be added later, and also TableLock etc
    table_info_resident: Index<ResidentKey, TableInfoItem>,
    /// Monotonic mutation counter & clean-GC watermark for `table_info_resident` (#560 S6a).
    resident_write_gen: AtomicU64,
    resident_gc_clean_ver: AtomicI64,

    /// the minimum ts of the recent used infoschema (read and reset by `InfoCache`)
    pub recent_min_ts: AtomicU64,

    /// Layer 3 per-table incompatible metadata markers (D06.5 Part 2d): isolated tables whose
    /// `TableInfo.Version > 5` or strict JSON decode failed. Queries return `1105 (HY000)`
    /// without poisoning other tables or degrading to `1146 Table doesn't exist`.
    incompatible_by_id: RwLock<HashMap<i64, IncompatibleTableEntry>>,
    incompatible_by_name: RwLock<HashMap<(String, String), i64>>,
    /// Lock-free fast-path gate: `false` when `incompatible_by_id` is empty so hot lookups and
    /// user-facing listings take zero locks in the common compatible cluster case.
    has_incompatible: AtomicBool,
    /// Serializes concurrent `GCOldVersion` calls (`try_lock` skips duplicate runs).
    gc_mu: parking_lot::Mutex<()>,
    /// Only live `Domain.info_cache.data` should publish `tidbrs_unknown_metadata{kind="table"}`;
    /// throwaway snapshot `Data` instances keep this `false`.
    publish_incompatible_table_gauge: AtomicBool,
    /// Global index mutation epoch incremented (`Release`) while holding the write lock on every
    /// mutation to `by_name`, `by_id`, `schema_map`, `schema_id2_name`, `gc_old_version`,
    /// `reset_before_full_load*`, `replace_shared_db_info`, or incompatible markers
    /// (`rs-native-opt`, Rule A).
    mutation_epoch: AtomicU64,
    /// Weak registry of live [`VersionHotCache`] instances (bounded by `InfoCache` capacity,
    /// ~16 entries) so `evict_table`, `set_cache_capacity`, `gc_old_version`, and
    /// `reset_before_full_load*` can drop evicted `EntryMeta` references promptly
    /// (`rs-native-opt`).
    hot_caches: Mutex<Vec<Weak<VersionHotCache>>>,
}

/// Error returned by [`InfoSchemaV2::table_by_id_resident_checked`].
#[derive(Debug)]
pub enum ResidentTableByIdError {
    /// Table exists in the index, but its `TableInfo` is not currently resident in SIEVE.
    NotResident,
    /// Table is isolated by Layer 3 incompatible metadata (`1105`).
    Incompatible(Error),
}

/// Isolated incompatible table metadata record (D06.5 Part 2d Layer 3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncompatibleTableEntry {
    pub table_id: i64,
    pub db_name: String,
    pub table_name: String,
    pub version: u16,
    pub error: String,
}

static LOGGED_INCOMPATIBLE_TABLE_ERRORS: LazyLock<DedupLogSet<(String, i64, u16)>> =
    LazyLock::new(DedupLogSet::new);

/// Emits process-deduplicated L3/L4 `ERROR "cannot read metadata written by a newer TiDB: incompatible table metadata"`.
pub fn log_incompatible_table_once(
    kind: &str,
    db: &str,
    table: &str,
    table_id: i64,
    table_version: u16,
    error: &str,
) {
    let key = (kind.to_owned(), table_id, table_version);
    if LOGGED_INCOMPATIBLE_TABLE_ERRORS.should_log(key, "incompatible_table_errors") {
        let log_err;
        let err_field = if error.is_empty() && table_version > MAX_SUPPORTED_TABLE_INFO_VERSION {
            log_err = format!(
                "TableInfo version {table_version} exceeds supported maximum {MAX_SUPPORTED_TABLE_INFO_VERSION}"
            );
            log_err.as_str()
        } else {
            error
        };
        tidb_base::log_error!(
            "cannot read metadata written by a newer TiDB: incompatible table metadata",
            "kind" => kind,
            "db" => db,
            "table" => table,
            "tableID" => table_id,
            "tableVersion" => i64::from(table_version),
            "error" => err_field,
        );
    }
}

#[derive(Clone)]
pub(crate) struct TableInfoItem {
    db_name: CIStr,
    table_id: i64,
    schema_version: i64,
    table_info: Option<Arc<TableInfo>>,
    tomb: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PartitionItem {
    partition_id: i64,
    schema_version: i64,
    table_id: i64,
    tomb: bool,
}

/// The key of the table cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TableCacheKey {
    pub table_id: i64,
    pub schema_version: i64,
}

impl crate::sieve::SieveSize for TableCacheKey {
    // glue: A3
    fn heap_size(&self) -> u64 {
        0
    }
}

/// The schema cache size Go uses for `tidb_schema_cache_size` (A3 §5.4): 0 switches Go to
/// infoschema v1, which keeps every table in memory; tidb-rs has only v2 and keeps every
/// table by an unbounded cache instead.
// glue: A3 (tidb_schema_cache_size = 0)
pub fn schema_cache_capacity(size: u64) -> u64 {
    if size == 0 { u64::MAX } else { size }
}

impl Data {
    // go: Data.getVersionByTS L1 [M-LOCK]
    #[allow(dead_code)]
    fn get_version_by_ts(&self, ts: u64) -> (i64, bool) {
        let mu = self.version_timestamps.read();
        Self::get_version_by_ts_no_lock(&mu, ts)
    }

    // go: Data.getVersionByTSNoLock L1
    fn get_version_by_ts_no_lock(
        version_timestamps: &[VersionAndTimestamp],
        ts: u64,
    ) -> (i64, bool) {
        // search one by one instead of binary search, because the timestamp of a schema could be 0
        // this is ok because the size of h.tableCache is small (currently set to 16)
        // moreover, the most likely hit element in the array is the first one in steady mode
        // thus it may have better performance than binary search
        for (i, vt) in version_timestamps.iter().enumerate() {
            if vt.timestamp == 0 || ts < vt.timestamp {
                // is.timestamp == 0 means the schema ts is unknown, so we can't use it, then just skip it.
                // ts < is.timestamp means the schema is newer than ts, so we can't use it too, just skip it to find the older one.
                continue;
            }
            // ts >= is.timestamp must be true after the above condition.
            if i == 0 {
                // the first element is the latest schema, so we can return it directly.
                return (vt.schema_version, true);
            }
            if version_timestamps[i - 1].schema_version == vt.schema_version + 1
                && version_timestamps[i - 1].timestamp > ts
            {
                // This first condition is to make sure the schema version is continuous. If last(cache[i-1]) schema-version is 10,
                // but current(cache[i]) schema-version is not 9, then current schema is not suitable for ts.
                // The second condition is to make sure the cache[i-1].timestamp > ts >= cache[i].timestamp, then the current schema is suitable for ts.
                return (vt.schema_version, true);
            }
            // current schema is not suitable for ts, then break the loop to avoid the unnecessary search.
            break;
        }

        (0, false)
    }
}

const BTREE_DEGREE: usize = 16;

/// NewData creates an infoschema V2 data struct, its table cache with the metrics hook.
// go: NewData L2 (A3: maps instead of B-trees of degree 16)
pub fn new_data() -> Arc<Data> {
    let _ = BTREE_DEGREE;
    let table_cache = new_sieve(1024 * 1024 * (1 << 20));
    table_cache.set_status_hook(Box::new(crate::metrics::new_sieve_status_hook_impl()));
    Arc::new(Data {
        index: ArcSwap::from_pointee(IndexState::new()),
        reload_write_mu: Mutex::new(WriteCoord::new()),
        compacting: AtomicBool::new(false),
        full_reload_in_flight_count: AtomicUsize::new(0),
        #[cfg(test)]
        compact_mid_scan_hook: Mutex::new(None),
        db_interner: RwLock::new(HashMap::new()),
        schema_map: RwLock::new(BTreeMap::new()),
        schema_id2_name: RwLock::new(BTreeMap::new()),
        referred_foreign_keys: RwLock::new(BTreeMap::new()),
        table_cache,
        version_timestamps: RwLock::new(Vec::new()),
        specials: RwLock::new(BTreeMap::new()),
        pid2tid: RwLock::new(BTreeMap::new()),
        pid2tid_write_gen: AtomicU64::new(0),
        pid2tid_gc_clean_ver: AtomicI64::new(i64::MIN),
        table_info_resident: RwLock::new(BTreeMap::new()),
        resident_write_gen: AtomicU64::new(0),
        resident_gc_clean_ver: AtomicI64::new(i64::MIN),
        recent_min_ts: AtomicU64::new(0),
        incompatible_by_id: RwLock::new(HashMap::new()),
        incompatible_by_name: RwLock::new(HashMap::new()),
        has_incompatible: AtomicBool::new(false),
        gc_mu: parking_lot::Mutex::new(()),
        publish_incompatible_table_gauge: AtomicBool::new(false),
        mutation_epoch: AtomicU64::new(0),
        hot_caches: Mutex::new(Vec::new()),
    })
}

impl Data {
    // glue: register a VersionHotCache for prompt slot clearing on explicit eviction/reset (rs-native-opt)
    fn register_hot_cache(&self, hot: &Arc<VersionHotCache>) {
        let mut caches = self.hot_caches.lock();
        caches.retain(|w| w.strong_count() > 0);
        caches.push(Arc::downgrade(hot));
    }

    // glue: eagerly clear all live VersionHotCache slots so evicted SIEVE entries drop immediately (rs-native-opt)
    fn clear_all_hot_caches(&self) {
        let live: Vec<Arc<VersionHotCache>> = {
            let mut caches = self.hot_caches.lock();
            let mut out = Vec::with_capacity(caches.len());
            caches.retain(|w| match w.upgrade() {
                Some(arc) => {
                    out.push(arc);
                    true
                }
                None => false,
            });
            out
        };
        for hot in live {
            hot.clear();
        }
    }

    // glue: current Data mutation epoch (Acquire) for VersionHotCache validation (rs-native-opt)
    #[inline]
    fn mutation_epoch(&self) -> u64 {
        self.mutation_epoch.load(Ordering::Acquire)
    }

    /// Returns the current [`Data`] mutation epoch for tests and benchmarks (`rs-native-opt`).
    #[doc(hidden)]
    pub fn mutation_epoch_for_test(&self) -> u64 {
        self.mutation_epoch()
    }

    // glue: bump Data mutation epoch (Release) while holding an index write lock (rs-native-opt)
    #[inline]
    fn bump_mutation_epoch(&self) {
        self.mutation_epoch.fetch_add(1, Ordering::Release);
    }

    /// Configures delta compaction threshold and minimum cooldown interval (`rs-native-opt`,
    /// `specs/D06.3-infoschema/part2-560-spec.md` §10.3.2).
    pub fn set_delta_compact_config(&self, threshold: usize, min_interval: Duration) {
        let mut coord = self.reload_write_mu.lock();
        coord.compact_threshold = threshold;
        coord.compact_min_interval = min_interval;
    }

    /// Number of aborted delta compaction attempts (due to concurrent late diff / generation
    /// insert / full reload).
    pub fn compaction_aborts(&self) -> u64 {
        self.index
            .load()
            .delta
            .compaction_aborts
            .load(Ordering::Relaxed)
    }

    /// Number of active `BaseIndex` generations currently retained in [`Data`].
    pub fn generation_count(&self) -> usize {
        self.index.load().gens.len()
    }

    /// Current total number of entries in the 64-shard `DeltaIndex`.
    pub fn delta_entry_count(&self) -> usize {
        self.index.load().delta.entry_count.load(Ordering::Relaxed)
    }

    /// Current number of `DeltaIndex` entries strictly newer than `gens[0].base_version`.
    pub fn delta_entries_above_latest_base(&self) -> usize {
        self.index
            .load()
            .delta
            .entries_above_latest_base
            .load(Ordering::Relaxed)
    }

    /// Latest `BaseIndex` generation version, if any baseline has been committed.
    pub fn latest_base_version(&self) -> Option<i64> {
        self.index.load().gens.first().map(|g| g.base_version)
    }
}

impl Data {
    /// Marks this [`Data`] instance as the live node `InfoCache.data` owner allowed to update
    /// `tidbrs_unknown_metadata{kind="table"}` (throwaway snapshot instances stay isolated).
    pub fn enable_incompatible_table_gauge(&self) {
        self.publish_incompatible_table_gauge
            .store(true, Ordering::Release);
    }

    fn publish_table_gauge_count(&self, count: usize) {
        if self
            .publish_incompatible_table_gauge
            .load(Ordering::Acquire)
        {
            tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_TABLE, count as i64);
        }
    }

    /// Records a Layer 3 incompatible table entry, logs once per `(kind, table_id, version)`,
    /// updates `tidbrs_unknown_metadata{kind="table"}` when live, and returns the `1105 (HY000)` error.
    pub fn record_incompatible_table(&self, entry: IncompatibleTableEntry) -> Error {
        let db_l = tidb_base::gostd::to_lower(&entry.db_name);
        let tbl_l = tidb_base::gostd::to_lower(&entry.table_name);
        log_incompatible_table_once(
            "table",
            &entry.db_name,
            &entry.table_name,
            entry.table_id,
            entry.version,
            &entry.error,
        );
        let err = tidb_base::incompatible_metadata::incompatible_table_err(
            &entry.db_name,
            &entry.table_name,
            (entry.version > MAX_SUPPORTED_TABLE_INFO_VERSION).then_some(entry.version),
            &entry.error,
        );
        let tid = entry.table_id;
        let mut by_id = self.incompatible_by_id.write();
        let mut by_name = self.incompatible_by_name.write();
        if let Some(prev) = by_id.insert(tid, entry) {
            let prev_key = (
                tidb_base::gostd::to_lower(&prev.db_name),
                tidb_base::gostd::to_lower(&prev.table_name),
            );
            if by_name.get(&prev_key).copied() == Some(tid) {
                by_name.remove(&prev_key);
            }
        }
        by_name.insert((db_l, tbl_l), tid);
        self.has_incompatible.store(true, Ordering::Release);
        self.bump_mutation_epoch();
        self.publish_table_gauge_count(by_id.len());
        err
    }

    /// Clears a Layer 3 incompatible marker when a table is dropped or becomes compatible again.
    pub fn clear_incompatible_table(&self, table_id: i64) {
        let mut by_id = self.incompatible_by_id.write();
        let Some(prev) = by_id.remove(&table_id) else {
            return;
        };
        let mut by_name = self.incompatible_by_name.write();
        let key = (
            tidb_base::gostd::to_lower(&prev.db_name),
            tidb_base::gostd::to_lower(&prev.table_name),
        );
        if by_name.get(&key).copied() == Some(table_id) {
            by_name.remove(&key);
        }
        self.has_incompatible
            .store(!by_id.is_empty(), Ordering::Release);
        self.bump_mutation_epoch();
        self.publish_table_gauge_count(by_id.len());
    }

    /// Clears all Layer 3 incompatible markers belonging to schema `db_name`.
    pub fn clear_incompatible_schema(&self, db_name: &str) {
        let db_lower = tidb_base::gostd::to_lower(db_name);
        let mut by_id = self.incompatible_by_id.write();
        let mut by_name = self.incompatible_by_name.write();
        let doomed: Vec<(i64, String)> = by_id
            .iter()
            .filter(|(_, e)| tidb_base::gostd::to_lower(&e.db_name) == db_lower)
            .map(|(&id, e)| (id, tidb_base::gostd::to_lower(&e.table_name)))
            .collect();
        if doomed.is_empty() {
            return;
        }
        for (id, tbl_l) in doomed {
            by_id.remove(&id);
            let key = (db_lower.clone(), tbl_l);
            if by_name.get(&key).copied() == Some(id) {
                by_name.remove(&key);
            }
        }
        self.has_incompatible
            .store(!by_id.is_empty(), Ordering::Release);
        self.bump_mutation_epoch();
        self.publish_table_gauge_count(by_id.len());
    }

    /// Atomically replaces all Layer 3 incompatible table markers during a strict full reload
    /// and syncs `tidbrs_unknown_metadata{kind="table"}` when live.
    pub fn replace_incompatible_tables(&self, entries: Vec<IncompatibleTableEntry>) {
        for entry in &entries {
            log_incompatible_table_once(
                "table",
                &entry.db_name,
                &entry.table_name,
                entry.table_id,
                entry.version,
                &entry.error,
            );
        }
        let mut by_id = self.incompatible_by_id.write();
        let mut by_name = self.incompatible_by_name.write();
        by_id.clear();
        by_name.clear();
        for entry in entries {
            by_name.insert(
                (
                    tidb_base::gostd::to_lower(&entry.db_name),
                    tidb_base::gostd::to_lower(&entry.table_name),
                ),
                entry.table_id,
            );
            by_id.insert(entry.table_id, entry);
        }
        self.has_incompatible
            .store(!by_id.is_empty(), Ordering::Release);
        self.bump_mutation_epoch();
        self.publish_table_gauge_count(by_id.len());
    }

    /// Returns the explicit `1105 (HY000)` error if `db_name.table_name` is isolated by Layer 3.
    pub fn incompatible_error_by_name(&self, db_name: &str, table_name: &str) -> Option<Error> {
        if !self.has_incompatible.load(Ordering::Acquire) {
            return None;
        }
        let db_l = tidb_base::gostd::to_lower(db_name);
        let tbl_l = tidb_base::gostd::to_lower(table_name);
        self.incompatible_error_by_lower_name(&db_l, &tbl_l)
    }

    /// Lowercased variant of [`Self::incompatible_error_by_name`] avoiding redundant `to_lower()`
    /// allocations when callers already hold `CIStr::l`.
    fn incompatible_error_by_lower_name(&self, db_l: &str, tbl_l: &str) -> Option<Error> {
        if !self.has_incompatible.load(Ordering::Acquire) {
            return None;
        }
        let tid = self
            .incompatible_by_name
            .read()
            .get(&(db_l.to_owned(), tbl_l.to_owned()))
            .copied()?;
        self.incompatible_error_by_id(tid)
    }

    /// Returns the explicit `1105 (HY000)` error if `table_id` is isolated by Layer 3.
    pub fn incompatible_error_by_id(&self, table_id: i64) -> Option<Error> {
        if !self.has_incompatible.load(Ordering::Acquire) {
            return None;
        }
        let entry = self.incompatible_by_id.read().get(&table_id).cloned()?;
        Some(tidb_base::incompatible_metadata::incompatible_table_err(
            &entry.db_name,
            &entry.table_name,
            (entry.version > MAX_SUPPORTED_TABLE_INFO_VERSION).then_some(entry.version),
            &entry.error,
        ))
    }

    /// Snapshots isolated incompatible table IDs and lowercase `(db, table)` names when non-empty.
    /// Returns `None` in the common compatible cluster case without taking any lock.
    fn incompatible_filter_snapshot(&self) -> Option<IncompatibleFilterSnapshot> {
        if !self.has_incompatible.load(Ordering::Acquire) {
            return None;
        }
        let ids: std::collections::HashSet<i64> =
            self.incompatible_by_id.read().keys().copied().collect();
        let names: std::collections::HashSet<(String, String)> =
            self.incompatible_by_name.read().keys().cloned().collect();
        if ids.is_empty() && names.is_empty() {
            None
        } else {
            Some(IncompatibleFilterSnapshot { ids, names })
        }
    }
}

struct IncompatibleFilterSnapshot {
    ids: std::collections::HashSet<i64>,
    names: std::collections::HashSet<(String, String)>,
}

impl IncompatibleFilterSnapshot {
    fn contains(&self, table_id: i64, db_l: &str, tbl_l: &str) -> bool {
        self.ids.contains(&table_id) || self.names.contains(&(db_l.to_owned(), tbl_l.to_owned()))
    }
}

impl Data {
    /// CacheCapacity is exported for testing.
    // go: Data.CacheCapacity L1
    pub fn cache_capacity(&self) -> u64 {
        self.table_cache.capacity()
    }

    /// SetCacheCapacity sets the cache capacity size in bytes (`tidb_schema_cache_size`;
    /// 0 is unbounded, A3 §5.4).
    // go: Data.SetCacheCapacity L2 (A3: capacity 0 is unbounded)
    pub fn set_cache_capacity(&self, capacity: u64) {
        self.table_cache
            .set_capacity_and_wait_evict(schema_cache_capacity(capacity));
        self.clear_all_hot_caches();
    }

    /// Number of table entries currently resident in the SIEVE table cache (bench/diagnostics only).
    // glue: bench/diagnostics only (not a Go-mapped API; mirrors Go data.tableCache.Len)
    #[doc(hidden)]
    pub fn cache_len(&self) -> usize {
        self.table_cache.len()
    }

    /// Accounted byte size of entries currently resident in the SIEVE table cache (bench/diagnostics only).
    // glue: bench/diagnostics only (not a Go-mapped API; mirrors Go data.tableCache.Size)
    #[doc(hidden)]
    pub fn cache_size(&self) -> u64 {
        self.table_cache.size()
    }

    /// Total multi-version entries currently stored across `Data::by_name` (bench/diagnostics only).
    // glue: bench/diagnostics only (not a Go-mapped API; mirrors Go data.byName.Load().Len)
    #[doc(hidden)]
    pub fn by_name_entry_count(&self) -> usize {
        self.index.load().total_entry_count()
    }

    /// Total cloned entries currently held across published wait-free `DeltaSnap` shard snapshots
    /// (bench/diagnostics only, S4 memory accounting).
    // glue: bench/diagnostics only (S6b DeltaSnap memory accounting)
    #[doc(hidden)]
    pub fn delta_snap_entry_count(&self) -> usize {
        self.index.load().delta.delta_snap_entry_count()
    }

    /// Total multi-version entries currently stored in `Data::table_info_resident` (bench/diagnostics only).
    // glue: bench/diagnostics only (not a Go-mapped API; mirrors Go data.tableInfoResident.Load().Len)
    #[doc(hidden)]
    pub fn table_info_resident_entry_count(&self) -> usize {
        self.table_info_resident.read().len()
    }

    /// Total multi-version entries currently stored in `Data::pid2tid` (bench/diagnostics only).
    // glue: bench/diagnostics only (not a Go-mapped API; mirrors Go data.pid2tid.Load().Len)
    #[doc(hidden)]
    pub fn pid2tid_entry_count(&self) -> usize {
        self.pid2tid.read().len()
    }

    /// Replaces the SIEVE table cache status hook (bench/diagnostics only).
    // glue: bench/diagnostics only (not a Go-mapped API; mirrors Go data.tableCache.SetStatusHook)
    #[doc(hidden)]
    pub fn set_cache_status_hook(&self, hook: Box<dyn crate::sieve::SieveStatusHook>) {
        self.table_cache.set_status_hook(hook);
    }

    // glue: intern per-database `(id, CIStr, Arc<str>)` via Weak refs so live tables share one Arc
    // while dropped/renamed databases do not leak across churn
    fn intern_db(&self, db_id: i64, db: &CIStr) -> Arc<InternedDb> {
        {
            let guard = self.db_interner.read();
            if let Some(bucket) = guard.get(&db.l)
                && let Some(found) = bucket
                    .iter()
                    .find_map(|w| w.upgrade().filter(|c| c.id == db_id && c.name.o == db.o))
            {
                return found;
            }
        }
        let mut guard = self.db_interner.write();
        let bucket = guard.entry(db.l.clone()).or_default();
        bucket.retain(|w| w.strong_count() > 0);
        if let Some(found) = bucket
            .iter()
            .find_map(|w| w.upgrade().filter(|c| c.id == db_id && c.name.o == db.o))
        {
            return found;
        }
        let arc = Arc::new(InternedDb {
            id: db_id,
            name: db.clone(),
            name_l: Arc::from(db.l.as_str()),
        });
        bucket.push(Arc::downgrade(&arc));
        arc
    }

    // glue: sweep dead Weak<InternedDb> entries and empty db_interner buckets during GC
    fn prune_db_interner(&self) {
        let mut guard = self.db_interner.write();
        guard.retain(|_, bucket| {
            bucket.retain(|w| w.strong_count() > 0);
            !bucket.is_empty()
        });
    }

    // glue: build a shared Arc<CompactTableItem> from TableItem (interning db and table_name_l)
    fn make_compact_item(&self, item: TableItem) -> Arc<CompactTableItem> {
        let db = self.intern_db(item.db_id, &item.db_name);
        let table_name_l: Arc<str> = Arc::from(item.table_name.l.as_str());
        let table_name_o = if item.table_name.o == item.table_name.l {
            None
        } else {
            Some(item.table_name.o.into_boxed_str())
        };
        Arc::new(CompactTableItem {
            db,
            table_id: item.table_id,
            schema_version: item.schema_version,
            table_name_l,
            table_name_o,
            tomb: item.tomb,
        })
    }

    // glue: insert shared Arc<CompactTableItem> into 64-shard DeltaIndex under reload_write_mu
    fn insert_compact_item(&self, compact: Arc<CompactTableItem>) {
        let mut coord = self.reload_write_mu.lock();
        let state = self.index.load();
        let ver = compact.schema_version;
        let latest_base_ver = state.gens.first().map(|g| g.base_version);
        // Any post-swap delta write at exact `g.base_version` overrides that generation's slot,
        // so GC must keep it rather than treating `g` as having absorbed all `== base_version`.
        if let Some(g) = state.gens.iter().find(|g| g.base_version == ver) {
            g.absorbed_base_ver.store(false, Ordering::Release);
        }
        let above_latest = latest_base_ver.is_some_and(|lb| ver > lb);
        let added = state.delta.insert_item(compact, above_latest);
        state.delta.write_seq.fetch_add(1, Ordering::Relaxed);
        if let Some(cv) = coord.active_compact_ver {
            if ver <= cv {
                state.delta.stale_write_seq.fetch_add(1, Ordering::Relaxed);
            } else if added {
                coord.writes_above_active_compact += 1;
            }
        }
        self.bump_mutation_epoch();
    }

    // glue: insert into `table_info_resident` and invalidate its GC clean-version watermark under write lock
    fn insert_table_info_resident(&self, item: TableInfoItem) {
        let key = table_info_item_key(&item);
        let mut bt = self.table_info_resident.write();
        bt.insert(key, item);
        self.resident_write_gen.fetch_add(1, Ordering::Release);
        self.resident_gc_clean_ver
            .store(i64::MIN, Ordering::Release);
    }

    // glue: insert into `pid2tid` and invalidate its GC clean-version watermark under write lock
    fn insert_pid2tid(&self, item: PartitionItem) {
        let key = partition_item_key(&item);
        let mut bt = self.pid2tid.write();
        bt.insert(key, item);
        self.pid2tid_write_gen.fetch_add(1, Ordering::Release);
        self.pid2tid_gc_clean_ver.store(i64::MIN, Ordering::Release);
    }

    // go: Data.add L1
    pub fn add(&self, item: TableItem, tbl: TableRef) {
        let table_id = item.table_id;
        let schema_version = item.schema_version;
        let compact = self.make_compact_item(item);
        let db_arc = Arc::clone(&compact.db);
        self.insert_compact_item(compact);
        self.table_cache.set(
            TableCacheKey {
                table_id,
                schema_version,
            },
            Arc::clone(&tbl),
        );
        let ti = tbl.meta();
        if let Some(pi) = ti.get_partition_info() {
            for def in pi.definitions.iter().flatten() {
                let p = PartitionItem {
                    partition_id: def.id,
                    schema_version,
                    table_id: tbl.meta().id,
                    tomb: false,
                };
                self.insert_pid2tid(p);
            }
        }
        if infoschemacontext::has_special_attributes(ti) {
            let r = TableInfoItem {
                db_name: db_arc.name.clone(),
                table_id,
                schema_version,
                table_info: Some(Arc::clone(ti)),
                tomb: false,
            };
            self.insert_table_info_resident(r);
        }
    }

    /// The name-to-ID items of the tables a full load does not read (Go's
    /// `btreeSet(&b.infoData.byID, &item)` / `byName` in `createSchemaTablesForDB`).
    // go-part: Builder.createSchemaTablesForDB
    pub fn add_name_only(&self, item: TableItem) {
        let compact = self.make_compact_item(item);
        self.insert_compact_item(compact);
    }

    const RELOAD_WRITE_BATCH: usize = 256;

    // glue: write one prepared chunk of `CompactTableItem`s into 64-shard DeltaIndex
    fn insert_name_only_chunk(&self, db: &Arc<InternedDb>, batch: &mut Vec<Arc<CompactTableItem>>) {
        if batch.is_empty() {
            return;
        }
        let mut coord = self.reload_write_mu.lock();
        let state = self.index.load();
        let ver = batch[0].schema_version;
        let latest_base_ver = state.gens.first().map(|g| g.base_version);
        if let Some(g) = state.gens.iter().find(|g| g.base_version == ver) {
            g.absorbed_base_ver.store(false, Ordering::Release);
        }
        let above_latest = latest_base_ver.is_some_and(|lb| ver > lb);
        let added = state
            .delta
            .insert_batch_for_db(&db.name_l, batch, above_latest);
        state.delta.write_seq.fetch_add(1, Ordering::Relaxed);
        if let Some(cv) = coord.active_compact_ver {
            if ver <= cv {
                state.delta.stale_write_seq.fetch_add(1, Ordering::Relaxed);
            } else if added > 0 {
                coord.writes_above_active_compact += added;
            }
        }
        self.bump_mutation_epoch();
    }

    /// Bulk-insert name-to-ID mappings for a single database during full load (sync variant),
    /// interning the database metadata once and inserting in bounded chunks.
    // go-part: Builder.createSchemaTablesForDB
    pub fn add_name_only_batch(
        &self,
        db_name: &CIStr,
        db_id: i64,
        schema_version: i64,
        entries: impl IntoIterator<Item = (String, i64)>,
    ) {
        let db = self.intern_db(db_id, db_name);
        let mut iter = entries.into_iter();
        let mut batch: Vec<Arc<CompactTableItem>> = Vec::with_capacity(Self::RELOAD_WRITE_BATCH);
        loop {
            batch.clear();
            for (name, table_id) in iter.by_ref().take(Self::RELOAD_WRITE_BATCH) {
                let (table_name_l, table_name_o) = compact_table_name_from_orig(name);
                batch.push(Arc::new(CompactTableItem {
                    db: Arc::clone(&db),
                    table_id,
                    schema_version,
                    table_name_l,
                    table_name_o,
                    tomb: false,
                }));
            }
            if batch.is_empty() {
                break;
            }
            self.insert_name_only_chunk(&db, &mut batch);
        }
    }

    /// Non-starving async bulk-insert of name-to-ID mappings for a single database during full
    /// reload (D06.3 part2-560-spec.md §7.3), yielding cooperatively between 256-entry write
    /// batches so concurrent readers and Tokio tasks are not starved.
    // go-part: Builder.createSchemaTablesForDB
    pub async fn add_name_only_batch_async(
        &self,
        db_name: &CIStr,
        db_id: i64,
        schema_version: i64,
        entries: impl IntoIterator<Item = (String, i64)>,
    ) {
        let db = self.intern_db(db_id, db_name);
        let mut iter = entries.into_iter();
        let mut batch: Vec<Arc<CompactTableItem>> = Vec::with_capacity(Self::RELOAD_WRITE_BATCH);
        loop {
            batch.clear();
            for (name, table_id) in iter.by_ref().take(Self::RELOAD_WRITE_BATCH) {
                let (table_name_l, table_name_o) = compact_table_name_from_orig(name);
                batch.push(Arc::new(CompactTableItem {
                    db: Arc::clone(&db),
                    table_id,
                    schema_version,
                    table_name_l,
                    table_name_o,
                    tomb: false,
                }));
            }
            if batch.is_empty() {
                break;
            }
            self.insert_name_only_chunk(&db, &mut batch);
            tokio::task::yield_now().await;
        }
    }

    /// LoadOrStore: an existing entry is kept.
    // go: Data.addSpecialDB L1
    pub fn add_special_db(&self, di: &DBInfo, tables: Arc<SchemaTables>) {
        self.specials
            .write()
            .entry(di.name.l.clone())
            .or_insert(tables);
    }

    // go: Data.addDB L1
    pub fn add_db(&self, schema_version: i64, mut db_info: DBInfo) {
        db_info.deprecated.tables = None;
        db_info.table_name2_id = None;
        self.add_db_arc(schema_version, Arc::new(db_info));
    }

    /// `Data.addDB` with a `*model.DBInfo` the InfoSchema already holds (its tables are
    /// already nil).
    // go-part: Data.addDB
    pub fn add_db_arc(&self, schema_version: i64, db_info: Arc<DBInfo>) {
        let n = SchemaIDName {
            schema_version,
            id: db_info.id,
            name: db_info.name.clone(),
            tomb: false,
        };
        btree_set_with_epoch(
            &self.schema_id2_name,
            schema_id_name_key(&n),
            n,
            &self.mutation_epoch,
        );
        let s = SchemaItem {
            schema_version,
            db_info,
            tomb: false,
        };
        btree_set_with_epoch(
            &self.schema_map,
            schema_item_key(&s),
            s,
            &self.mutation_epoch,
        );
    }

    // go: Data.remove L1
    pub fn remove(&self, mut item: TableItem) {
        item.tomb = true;
        let table_id = item.table_id;
        let schema_version = item.schema_version;
        let compact = self.make_compact_item(item);
        let db_arc = Arc::clone(&compact.db);
        self.insert_compact_item(compact);
        let r = TableInfoItem {
            db_name: db_arc.name.clone(),
            table_id,
            schema_version,
            table_info: None,
            tomb: true,
        };
        self.insert_table_info_resident(r);
        self.table_cache.remove(&TableCacheKey {
            table_id,
            schema_version,
        });
    }

    // go: Data.deleteDB L1
    pub fn delete_db(&self, db_info: Arc<DBInfo>, schema_version: i64) {
        let n = SchemaIDName {
            schema_version,
            id: db_info.id,
            name: db_info.name.clone(),
            tomb: true,
        };
        let item = SchemaItem {
            schema_version,
            db_info,
            tomb: true,
        };
        btree_set_with_epoch(
            &self.schema_map,
            schema_item_key(&item),
            item,
            &self.mutation_epoch,
        );
        btree_set_with_epoch(
            &self.schema_id2_name,
            schema_id_name_key(&n),
            n,
            &self.mutation_epoch,
        );
    }

    /// Go mutates the `*model.DBInfo` that `SchemaByID` returned, which every schema item
    /// holding that pointer shares (older versions included). Rust replaces the `Arc` in
    /// those items, so later lookups see what they see in Go.
    // go-part: Builder.applyModifySchemaCharsetAndCollateV2
    fn replace_shared_db_info(&self, old: &Arc<DBInfo>, new: &Arc<DBInfo>) {
        let mut m = self.schema_map.write();
        let lo = (old.name.l.clone(), i64::MIN);
        let hi = (old.name.l.clone(), i64::MAX);
        for (_, item) in m.range_mut(lo..=hi) {
            if Arc::ptr_eq(&item.db_info, old) {
                item.db_info = Arc::clone(new);
            }
        }
        self.bump_mutation_epoch();
    }
}

struct ReferredForeignKeysHelper {
    start: ReferredForeignKeyItem,
    schema_version: i64,
    referred_fk_infos: Vec<Arc<ReferredFKInfo>>,
}

impl ReferredForeignKeysHelper {
    // go: referredForeignKeysHelper.onItem L1
    fn on_item(&mut self, item: &ReferredForeignKeyItem) -> bool {
        if item.db_name != self.start.db_name || item.table_name != self.start.table_name {
            return false;
        }

        if item.schema_version <= self.schema_version {
            if !item.tomb {
                // If the item is a tomb record, all the foreign keys are deleted.
                self.referred_fk_infos = item.referred_fk_info.clone();
            }
            return false;
        }
        true
    }
}

impl Data {
    // go: Data.getTableReferredForeignKeys L1
    pub fn get_table_referred_foreign_keys(
        &self,
        schema: &str,
        table: &str,
        schema_meta_version: i64,
    ) -> Vec<Arc<ReferredFKInfo>> {
        let mut helper = ReferredForeignKeysHelper {
            start: ReferredForeignKeyItem {
                schema_version: i64::MAX,
                db_name: schema.to_owned(),
                table_name: table.to_owned(),
                referred_fk_info: Vec::new(),
                tomb: false,
            },
            schema_version: schema_meta_version,
            referred_fk_infos: Vec::new(),
        };
        let bt = self.referred_foreign_keys.read();
        for (_, item) in bt
            .range(..=referred_foreign_key_item_key(&helper.start))
            .rev()
        {
            if !helper.on_item(item) {
                break;
            }
        }
        helper.referred_fk_infos
    }

    /// hasForeignKeyReference checks if a specific foreign key reference already exists
    // go: Data.hasForeignKeyReference L1
    fn has_foreign_key_reference(
        &self,
        refs: &[Arc<ReferredFKInfo>],
        schema: &CIStr,
        table: &CIStr,
        fk_name: &CIStr,
    ) -> bool {
        for r in refs {
            if r.child_schema.l == schema.l
                && r.child_table.l == table.l
                && r.child_fk_name.l == fk_name.l
            {
                return true;
            }
        }
        false
    }

    // go: Data.addReferredForeignKeys L1
    pub fn add_referred_foreign_keys(
        &self,
        schema: &CIStr,
        tb_info: &TableInfo,
        schema_meta_version: i64,
    ) {
        for fk in tb_info.foreign_keys.iter().flatten() {
            if fk.version < FKVersion1 {
                continue;
            }

            // Get current foreign key references for the table
            let (ref_schema, ref_table) = (&fk.ref_schema.l, &fk.ref_table.l);
            let existing_refs = self.get_table_referred_foreign_keys(
                &fk.ref_schema.l,
                &fk.ref_table.l,
                schema_meta_version,
            );

            // Skip if this specific foreign key reference already exists
            if self.has_foreign_key_reference(&existing_refs, schema, &tb_info.name, &fk.name) {
                continue;
            }

            // Create a new array with existing refs + new reference
            let mut new_refs = Vec::with_capacity(existing_refs.len() + 1);
            new_refs.extend(existing_refs);
            new_refs.push(Arc::new(ReferredFKInfo {
                cols: fk.ref_cols.clone(),
                child_schema: schema.clone(),
                child_table: tb_info.name.clone(),
                child_fk_name: fk.name.clone(),
            }));
            // sort.Slice is not stable; the three keys of the existing refs are distinct,
            // so any sort gives Go's order.
            new_refs.sort_by(|a, b| {
                (&a.child_schema.l, &a.child_table.l, &a.child_fk_name.l).cmp(&(
                    &b.child_schema.l,
                    &b.child_table.l,
                    &b.child_fk_name.l,
                ))
            });
            let item = ReferredForeignKeyItem {
                db_name: ref_schema.clone(),
                table_name: ref_table.clone(),
                schema_version: schema_meta_version,
                referred_fk_info: new_refs,
                tomb: false,
            };
            btree_set(
                &self.referred_foreign_keys,
                referred_foreign_key_item_key(&item),
                item,
            );
        }
    }

    // go: Data.deleteReferredForeignKeys L1
    pub fn delete_referred_foreign_keys(
        &self,
        schema: &CIStr,
        tb_info: &TableInfo,
        schema_meta_version: i64,
    ) {
        for fk in tb_info.foreign_keys.iter().flatten() {
            if fk.version < FKVersion1 {
                continue;
            }

            // Get current foreign key references for the table
            let (ref_schema, ref_table) = (&fk.ref_schema.l, &fk.ref_table.l);
            let existing_refs =
                self.get_table_referred_foreign_keys(ref_schema, ref_table, schema_meta_version);

            // Skip if this specific foreign key reference doesn't exist
            if !self.has_foreign_key_reference(&existing_refs, schema, &tb_info.name, &fk.name) {
                continue;
            }

            // Delete the reference
            let item = if existing_refs.len() == 1 {
                // If this is the only reference, mark the whole item as deleted
                ReferredForeignKeyItem {
                    db_name: ref_schema.clone(),
                    table_name: ref_table.clone(),
                    schema_version: schema_meta_version,
                    tomb: true,
                    referred_fk_info: Vec::new(),
                }
            } else {
                // If there are multiple references, create new array excluding this one
                // clone existingRefs to avoid modifying the original slice
                let new_refs: Vec<_> = existing_refs
                    .into_iter()
                    .filter(|r| {
                        !(r.child_schema.l == schema.l
                            && r.child_table.l == tb_info.name.l
                            && r.child_fk_name.l == fk.name.l)
                    })
                    .collect();
                ReferredForeignKeyItem {
                    db_name: ref_schema.clone(),
                    table_name: ref_table.clone(),
                    schema_version: schema_meta_version,
                    tomb: false,
                    referred_fk_info: new_refs,
                }
            };
            btree_set(
                &self.referred_foreign_keys,
                referred_foreign_key_item_key(&item),
                item,
            );
        }
    }
}

/// Off-lock staging buffer collected by `Builder::init_with_db_infos` so 700k full reloads
/// hold zero write locks and perform zero `mutation_epoch` bumps until the single atomic swap
/// (`rs-native-opt`, `specs/D06.3-infoschema/part2-560-spec.md` §10.3.2).
pub(crate) struct FullLoadStaging {
    pub(crate) schema_version: i64,
    pub(crate) grouped_items: Vec<(Arc<str>, Vec<Arc<CompactTableItem>>)>,
    pub(crate) cache_entries: Vec<(TableCacheKey, TableRef)>,
    pub(crate) user_dbs: Vec<Arc<DBInfo>>,
    pub(crate) special_dbs: Vec<(String, Arc<SchemaTables>)>,
    pub(crate) partitions: Vec<PartitionItem>,
    pub(crate) residents: Vec<TableInfoItem>,
    pub(crate) fk_tables: Vec<(CIStr, Arc<TableInfo>)>,
    pub(crate) cleared_incompat_ids: Vec<i64>,
    pub(crate) recorded_incompat: Vec<IncompatibleTableEntry>,
}

impl FullLoadStaging {
    pub(crate) fn new(schema_version: i64, db_capacity: usize) -> Self {
        Self {
            schema_version,
            grouped_items: Vec::with_capacity(db_capacity),
            cache_entries: Vec::new(),
            user_dbs: Vec::with_capacity(db_capacity),
            special_dbs: Vec::new(),
            partitions: Vec::new(),
            residents: Vec::new(),
            fk_tables: Vec::new(),
            cleared_incompat_ids: Vec::new(),
            recorded_incompat: Vec::new(),
        }
    }
}

/// RAII guard marking `WriteCoord::full_reload_in_flight` during off-lock full reload staging
/// so `try_compact_delta` defers cleanly even on early error or task cancellation.
pub(crate) struct FullReloadGuard {
    data: Arc<Data>,
}

impl Drop for FullReloadGuard {
    fn drop(&mut self) {
        let mut coord = self.data.reload_write_mu.lock();
        let prev = self
            .data
            .full_reload_in_flight_count
            .fetch_sub(1, Ordering::AcqRel);
        if prev <= 1 {
            coord.full_reload_in_flight = false;
        }
    }
}

/// RAII guard for [`Data::try_compact_delta`] ensuring `active_compact_ver`,
/// `writes_above_active_compact`, `last_compact_attempt_at` (for any actual attempt), and
/// `compacting` are always cleaned up on every exit path (success, abort, early return, panic).
struct CompactionGuard<'a> {
    data: &'a Data,
    record_attempt: bool,
}

impl Drop for CompactionGuard<'_> {
    fn drop(&mut self) {
        {
            let mut coord = self.data.reload_write_mu.lock();
            coord.active_compact_ver = None;
            coord.writes_above_active_compact = 0;
            if self.record_attempt {
                coord.last_compact_attempt_at = Some(Instant::now());
            }
        }
        self.data.compacting.store(false, Ordering::Release);
    }
}

impl Data {
    /// Marks a full reload as in-flight until the returned RAII guard drops.
    pub(crate) fn begin_full_reload_guard(data: &Arc<Data>) -> FullReloadGuard {
        let mut coord = data.reload_write_mu.lock();
        data.full_reload_in_flight_count
            .fetch_add(1, Ordering::AcqRel);
        coord.full_reload_in_flight = true;
        drop(coord);
        FullReloadGuard {
            data: Arc::clone(data),
        }
    }

    /// Interns a database identity off-lock for [`FullLoadStaging`].
    pub(crate) fn intern_db_for_staging(&self, db_id: i64, db: &CIStr) -> Arc<InternedDb> {
        self.intern_db(db_id, db)
    }

    /// Stages one must-load/virtual table into [`FullLoadStaging`] with zero `Data` write locks.
    pub(crate) fn stage_table_for_full_load(
        &self,
        staging: &mut FullLoadStaging,
        db_arc: &Arc<InternedDb>,
        tbl_info: &Arc<TableInfo>,
        tbl: TableRef,
        db_items: &mut Vec<Arc<CompactTableItem>>,
    ) {
        let schema_version = staging.schema_version;
        let table_id = tbl_info.id;
        staging.cleared_incompat_ids.push(table_id);
        if tbl_info
            .foreign_keys
            .as_ref()
            .is_some_and(|fks| fks.iter().any(|fk| fk.version >= FKVersion1))
        {
            staging
                .fk_tables
                .push((db_arc.name.clone(), Arc::clone(tbl_info)));
        }
        let table_name_l: Arc<str> = Arc::from(tbl_info.name.l.as_str());
        let table_name_o = if tbl_info.name.o == tbl_info.name.l {
            None
        } else {
            Some(tbl_info.name.o.clone().into_boxed_str())
        };
        db_items.push(Arc::new(CompactTableItem {
            db: Arc::clone(db_arc),
            table_id,
            schema_version,
            table_name_l,
            table_name_o,
            tomb: false,
        }));
        let ti = tbl.meta();
        if let Some(pi) = ti.get_partition_info() {
            for def in pi.definitions.iter().flatten() {
                staging.partitions.push(PartitionItem {
                    partition_id: def.id,
                    schema_version,
                    table_id: ti.id,
                    tomb: false,
                });
            }
        }
        if infoschemacontext::has_special_attributes(ti) {
            staging.residents.push(TableInfoItem {
                db_name: db_arc.name.clone(),
                table_id,
                schema_version,
                table_info: Some(Arc::clone(ti)),
                tomb: false,
            });
        }
        staging.cache_entries.push((
            TableCacheKey {
                table_id,
                schema_version,
            },
            tbl,
        ));
    }

    /// Stages one name-only table mapping off-lock for [`FullLoadStaging`].
    pub(crate) fn stage_name_only_for_full_load(
        db_arc: &Arc<InternedDb>,
        schema_version: i64,
        name: String,
        table_id: i64,
        db_items: &mut Vec<Arc<CompactTableItem>>,
    ) {
        let (table_name_l, table_name_o) = compact_table_name_from_orig(name);
        db_items.push(Arc::new(CompactTableItem {
            db: Arc::clone(db_arc),
            table_id,
            schema_version,
            table_name_l,
            table_name_o,
            tomb: false,
        }));
    }

    /// Builds the frozen [`BaseIndex`] off-lock and commits [`FullLoadStaging`] with a single
    /// atomic `ArcSwap<IndexState>` store and **exactly one** `mutation_epoch` bump.
    pub(crate) fn commit_full_load(&self, mut staging: FullLoadStaging) {
        let schema_version = staging.schema_version;
        let grouped = std::mem::take(&mut staging.grouped_items);
        let new_base = Arc::new(BaseIndex::from_grouped(schema_version, grouped));

        // Populate SIEVE table cache off-lock (keyed by `(table_id, schema_version)`).
        for (key, tbl) in staging.cache_entries.drain(..) {
            self.table_cache.set(key, tbl);
        }
        for entry in &staging.recorded_incompat {
            log_incompatible_table_once(
                "table",
                &entry.db_name,
                &entry.table_name,
                entry.table_id,
                entry.version,
                &entry.error,
            );
        }

        let clear_hot = {
            let mut coord = self.reload_write_mu.lock();

            // 1. Reset auxiliary small indices + apply staged entries without per-item epoch bumps.
            reset_table_info_resident_before_full_load(
                &self.table_info_resident,
                &self.resident_write_gen,
                &self.resident_gc_clean_ver,
                schema_version,
            );
            if !staging.residents.is_empty() {
                let mut m = self.table_info_resident.write();
                for r in staging.residents.drain(..) {
                    m.insert(table_info_item_key(&r), r);
                }
                self.resident_write_gen.fetch_add(1, Ordering::Release);
                self.resident_gc_clean_ver
                    .store(i64::MIN, Ordering::Release);
            }

            reset_schema_map_before_full_load(&self.schema_map, schema_version, None);
            reset_schema_id2_name_before_full_load(&self.schema_id2_name, schema_version, None);
            if !staging.user_dbs.is_empty() {
                {
                    let mut id2n = self.schema_id2_name.write();
                    for di in &staging.user_dbs {
                        let n = SchemaIDName {
                            schema_version,
                            id: di.id,
                            name: di.name.clone(),
                            tomb: false,
                        };
                        id2n.insert(schema_id_name_key(&n), n);
                    }
                }
                {
                    let mut sm = self.schema_map.write();
                    for di in staging.user_dbs.drain(..) {
                        let s = SchemaItem {
                            schema_version,
                            db_info: di,
                            tomb: false,
                        };
                        sm.insert(schema_item_key(&s), s);
                    }
                }
            }

            reset_pid2_tid_before_full_load(
                &self.pid2tid,
                &self.pid2tid_write_gen,
                &self.pid2tid_gc_clean_ver,
                schema_version,
            );
            if !staging.partitions.is_empty() {
                let mut m = self.pid2tid.write();
                for p in staging.partitions.drain(..) {
                    m.insert(partition_item_key(&p), p);
                }
                self.pid2tid_write_gen.fetch_add(1, Ordering::Release);
                self.pid2tid_gc_clean_ver.store(i64::MIN, Ordering::Release);
            }

            reset_fk_before_full_load(&self.referred_foreign_keys, schema_version);
            for (db_name, tbl_info) in staging.fk_tables.drain(..) {
                self.add_referred_foreign_keys(&db_name, &tbl_info, schema_version);
            }

            if !staging.special_dbs.is_empty() {
                let mut specials = self.specials.write();
                for (db_l, tables) in staging.special_dbs.drain(..) {
                    specials.entry(db_l).or_insert(tables);
                }
            }

            // Apply staged Layer-3 incompatible clears/records without extra epoch bumps.
            if (!staging.cleared_incompat_ids.is_empty()
                && self.has_incompatible.load(Ordering::Acquire))
                || !staging.recorded_incompat.is_empty()
            {
                let mut by_id = self.incompatible_by_id.write();
                let mut by_name = self.incompatible_by_name.write();
                for tid in staging.cleared_incompat_ids.drain(..) {
                    if let Some(prev) = by_id.remove(&tid) {
                        let key = (
                            tidb_base::gostd::to_lower(&prev.db_name),
                            tidb_base::gostd::to_lower(&prev.table_name),
                        );
                        if by_name.get(&key).copied() == Some(tid) {
                            by_name.remove(&key);
                        }
                    }
                }
                for entry in staging.recorded_incompat.drain(..) {
                    let db_l = tidb_base::gostd::to_lower(&entry.db_name);
                    let tbl_l = tidb_base::gostd::to_lower(&entry.table_name);
                    let tid = entry.table_id;
                    if let Some(prev) = by_id.insert(tid, entry) {
                        let prev_key = (
                            tidb_base::gostd::to_lower(&prev.db_name),
                            tidb_base::gostd::to_lower(&prev.table_name),
                        );
                        if by_name.get(&prev_key).copied() == Some(tid) {
                            by_name.remove(&prev_key);
                        }
                    }
                    by_name.insert((db_l, tbl_l), tid);
                }
                self.has_incompatible
                    .store(!by_id.is_empty(), Ordering::Release);
                self.publish_table_gauge_count(by_id.len());
            }

            // 2. Atomic generational swap + single mutation_epoch bump.
            let cur = self.index.load();
            let (next_gens, replaced) = insert_generation_desc(&cur.gens, new_base);
            let new_latest = next_gens.first().map(|g| g.base_version);
            // Always strip any pre-existing delta entries at `schema_version` (not just when
            // `replaced` is true): delta lookups are inclusive of `base.base_version`, so a stale
            // diff entry at `schema_version` would otherwise override the newly committed base.
            let removed_delta = cur.delta.remove_exact_version(schema_version, new_latest);
            coord.gens_insert_seq = coord.gens_insert_seq.wrapping_add(1);
            self.index.store(Arc::new(IndexState {
                gens: next_gens,
                delta: Arc::clone(&cur.delta),
            }));
            self.bump_mutation_epoch();
            replaced || removed_delta
        };

        if clear_hot {
            self.clear_all_hot_caches();
        }
    }

    /// Off-lock delta compaction (`rs-native-opt`, `specs/D06.3-infoschema/part2-560-spec.md`
    /// §10.3.2): merges `gens[0]` with `delta` entries in `[gens[0].base_version, compact_ver]`
    /// into a new immutable `BaseIndex` without holding `reload_write_mu` during the build.
    ///
    /// - Enforces single-flight (`compacting`), `compact_threshold`, and `compact_min_interval`
    ///   cooldown from the end of any prior compaction attempt (success or abort).
    /// - Uses `CompactionGuard` RAII Drop to guarantee cleanup on every exit path.
    /// - Re-verifies `stale_write_seq` (external `<= compact_ver` writes) and `gens_insert_seq`
    ///   (generation insert/replace; unaffected by GC tail trims) before swapping, retrying up to
    ///   `DELTA_COMPACT_MAX_RETRIES` before backing off into cooldown.
    pub fn try_compact_delta(&self) -> CompactOutcome {
        if self
            .compacting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return CompactOutcome::SkippedBusy;
        }
        let mut guard = CompactionGuard {
            data: self,
            record_attempt: false,
        };

        // Pre-flight gate under short `reload_write_mu` lock.
        {
            let coord = self.reload_write_mu.lock();
            if coord.full_reload_in_flight {
                return CompactOutcome::SkippedBusy;
            }
            let cur = self.index.load();
            if cur.gens.len() >= MAX_LIVE_GENERATIONS {
                return CompactOutcome::SkippedGenerationCap;
            }
            if cur.gens.is_empty()
                || cur.delta.entries_above_latest_base.load(Ordering::Relaxed)
                    < coord.compact_threshold
            {
                return CompactOutcome::SkippedNotNeeded;
            }
            if let Some(last) = coord.last_compact_attempt_at
                && last.elapsed() < coord.compact_min_interval
            {
                return CompactOutcome::SkippedCooldown;
            }
        }
        // Any exit past this point records an attempt timestamp for cooldown protection.
        guard.record_attempt = true;

        for attempt in 0..=DELTA_COMPACT_MAX_RETRIES {
            // Phase 1: short lock (< 1 us) to snapshot base, target `compact_ver`, and seqs.
            let (base, compact_ver, start_stale_seq, start_gens_insert_seq, delta) = {
                let mut coord = self.reload_write_mu.lock();
                if coord.full_reload_in_flight {
                    let cur = self.index.load();
                    cur.delta.compaction_aborts.fetch_add(1, Ordering::Relaxed);
                    return CompactOutcome::SkippedBusy;
                }
                let cur = self.index.load();
                if cur.gens.len() >= MAX_LIVE_GENERATIONS {
                    return CompactOutcome::SkippedGenerationCap;
                }
                let Some(base) = cur.gens.first().map(Arc::clone) else {
                    return CompactOutcome::SkippedNotNeeded;
                };
                let Some(compact_ver) = cur.delta.max_version() else {
                    return CompactOutcome::SkippedNotNeeded;
                };
                if compact_ver <= base.base_version {
                    return CompactOutcome::SkippedNotNeeded;
                }
                let start_stale_seq = cur.delta.stale_write_seq.load(Ordering::Acquire);
                let start_gens_insert_seq = coord.gens_insert_seq;
                coord.active_compact_ver = Some(compact_ver);
                coord.writes_above_active_compact = 0;
                (
                    base,
                    compact_ver,
                    start_stale_seq,
                    start_gens_insert_seq,
                    Arc::clone(&cur.delta),
                )
            };

            // Phase 2: 100% off-lock merge of `base` + `delta[base.base_version..=compact_ver]`.
            // Aborts early if a concurrent full reload starts so memory never holds a third copy.
            #[cfg(test)]
            let hook_opt = self.compact_mid_scan_hook.lock().clone();
            let Some(new_base) = delta.build_compacted_base(
                &base,
                compact_ver,
                &self.full_reload_in_flight_count,
                #[cfg(test)]
                hook_opt.as_deref(),
            ) else {
                drop(base);
                self.index
                    .load()
                    .delta
                    .compaction_aborts
                    .fetch_add(1, Ordering::Relaxed);
                return CompactOutcome::SkippedBusy;
            };
            let new_base = Arc::new(new_base);
            drop(base);

            // Phase 3: short lock (< 10 us) to verify race guards and swap atomically.
            let phase3 = {
                let mut coord = self.reload_write_mu.lock();
                let latest_state = self.index.load();
                let stale_changed =
                    latest_state.delta.stale_write_seq.load(Ordering::Acquire) != start_stale_seq;
                let gens_changed = coord.gens_insert_seq != start_gens_insert_seq;
                if latest_state.gens.len() >= MAX_LIVE_GENERATIONS {
                    coord.active_compact_ver = None;
                    coord.writes_above_active_compact = 0;
                    Some(CompactOutcome::SkippedGenerationCap)
                } else if stale_changed || gens_changed || coord.full_reload_in_flight {
                    latest_state
                        .delta
                        .compaction_aborts
                        .fetch_add(1, Ordering::Relaxed);
                    coord.active_compact_ver = None;
                    coord.writes_above_active_compact = 0;
                    None
                } else {
                    let (next_gens, _) =
                        insert_generation_desc(&latest_state.gens, Arc::clone(&new_base));
                    coord.gens_insert_seq = coord.gens_insert_seq.wrapping_add(1);
                    latest_state
                        .delta
                        .entries_above_latest_base
                        .store(coord.writes_above_active_compact, Ordering::Relaxed);
                    self.index.store(Arc::new(IndexState {
                        gens: next_gens,
                        delta: Arc::clone(&latest_state.delta),
                    }));
                    self.bump_mutation_epoch();
                    coord.active_compact_ver = None;
                    coord.writes_above_active_compact = 0;
                    Some(CompactOutcome::Compacted {
                        new_base_ver: compact_ver,
                    })
                }
            };

            if let Some(outcome) = phase3 {
                // Drop discarded `new_base` strictly OUTSIDE `reload_write_mu` on `SkippedGenerationCap`.
                drop(new_base);
                return outcome;
            }
            // Drop discarded `new_base` strictly OUTSIDE `reload_write_mu`.
            drop(new_base);
            if attempt == DELTA_COMPACT_MAX_RETRIES {
                tidb_base::log_warn!(
                    "infoschema delta compaction aborted after retries exhausted",
                    "compact_ver" => compact_ver,
                    "aborts" => delta.compaction_aborts.load(Ordering::Relaxed),
                );
                return CompactOutcome::AbortedRetriesExhausted;
            }
        }
        CompactOutcome::AbortedRetriesExhausted
    }
}

/// Maximum entries scanned per `referred_foreign_keys` read-lock chunk in
/// [`Data::gc_old_version`] (D06.3 part2-560-spec.md §5.2).
const GC_CHUNK_SCAN: usize = 4_096;
/// Maximum obsolete entries removed per independent write-lock batch in [`Data::gc_old_fk_version`].
const GC_DELETE_BATCH: usize = 64;

/// gcCollectReferredForeignKeyItem returns up to maxItems old referredForeignKeyItem
/// versions for GC using chunked read locks. Same deliberate deviation as [`gc_collect_table_item`] (#195).
// go: gcCollectReferredForeignKeyItem L2 (deviation #195: keep newest item <= cut; S3 chunked read lock)
fn gc_collect_referred_foreign_key_item(
    rf: &Index<FkKey, ReferredForeignKeyItem>,
    cut_ver: i64,
    max_items: usize,
) -> Vec<FkKey> {
    let mut dels = Vec::new();
    let mut cursor: Option<FkKey> = None;
    let mut prev_key: Option<(String, String)> = None;
    let mut anchored = false;
    loop {
        let mut scanned = 0usize;
        let mut reached_end = true;
        {
            let bt = rf.read();
            let upper = match &cursor {
                None => std::ops::Bound::Unbounded,
                Some(last) => std::ops::Bound::Excluded(last.clone()),
            };
            for (k, item) in bt.range((std::ops::Bound::Unbounded, upper)).rev() {
                scanned += 1;
                let same = prev_key
                    .as_ref()
                    .is_some_and(|(d, t)| *d == item.db_name && *t == item.table_name);
                if !same {
                    anchored = false;
                    prev_key = Some((item.db_name.clone(), item.table_name.clone()));
                }
                if anchored {
                    dels.push(k.clone());
                    if dels.len() >= max_items {
                        reached_end = true;
                        break;
                    }
                }
                if item.schema_version <= cut_ver {
                    anchored = true;
                }
                if scanned >= GC_CHUNK_SCAN {
                    cursor = Some(k.clone());
                    reached_end = false;
                    break;
                }
            }
        }
        if reached_end || dels.len() >= max_items {
            break;
        }
    }
    dels
}

/// Candidate entry collected during chunked read-lock GC of `pid2tid` (#560 S6a).
/// `Superseded` entries are always emitted before any `OrphanTomb` anchor of the same
/// `partition_id` group so batch deletes never temporarily expose an older live entry.
enum PidGcCandidate {
    Superseded(IdKey),
    OrphanTomb(IdKey),
}

/// Chunked read-lock collector for `Data::table_info_resident` (#560 S6a, `rs-native-opt`:
/// Go `GCOldVersion` at `pkg/infoschema/infoschema_v2.go:489-510` never prunes
/// `tableInfoResident`).
///
/// Pruning rule per `(db_name_l, table_id)`:
/// - Keep all entries with `schema_version > cut_ver`.
/// - Retain the newest entry with `schema_version <= cut_ver` as the `#195` anchor — **even if
///   it is a `tomb`** — and collect only strictly older entries (`Superseded`).
///   Keeping the tomb anchor is required to preserve Go's `ListTablesWithSpecialAttribute`
///   (`pkg/infoschema/infoschema_v2.go:1800-1811`) cross-group `lastTableID` dedup behavior
///   when a cross-DB rename leaves two adjacent `(db_l, tid)` groups; every full reload still
///   collapses to at most 1 entry per historical `(db_l, tid)` with zero per-reload growth.
///
/// Returns `(candidates, hit_limit)` where `hit_limit == false` means the full tree was scanned.
// glue: #560 S6a chunked GC collector for table_info_resident (rs-native-opt; Go GCOldVersion does not prune it)
fn gc_collect_table_info_resident(
    bt_lock: &Index<ResidentKey, TableInfoItem>,
    cut_ver: i64,
    max_items: usize,
) -> (Vec<ResidentKey>, bool) {
    let mut dels: Vec<ResidentKey> = Vec::new();
    let mut cursor: Option<ResidentKey> = None;
    let mut prev_group: Option<(String, i64)> = None;
    let mut anchored = false;
    let mut hit_limit = false;

    loop {
        let mut scanned = 0usize;
        let mut chunk_paused = false;
        {
            let bt = bt_lock.read();
            let upper = match &cursor {
                None => Bound::Unbounded,
                Some(last) => Bound::Excluded(last.clone()),
            };
            for (k, item) in bt.range((Bound::Unbounded, upper)).rev() {
                scanned += 1;
                let same = prev_group
                    .as_ref()
                    .is_some_and(|(d, tid)| *d == k.0 && *tid == k.1);
                if !same {
                    prev_group = Some((k.0.clone(), k.1));
                    anchored = false;
                }
                if anchored {
                    dels.push(k.clone());
                    if dels.len() >= max_items {
                        hit_limit = true;
                        break;
                    }
                } else if item.schema_version <= cut_ver {
                    anchored = true;
                }
                if scanned >= GC_CHUNK_SCAN {
                    cursor = Some(k.clone());
                    chunk_paused = true;
                    break;
                }
            }
        }
        if hit_limit || !chunk_paused {
            break;
        }
    }
    (dels, hit_limit)
}

/// Chunked read-lock collector for `Data::pid2tid` (#560 S6a, `rs-native-opt`: Go `GCOldVersion`
/// at `pkg/infoschema/infoschema_v2.go:489-510` never prunes `pid2tid`).
///
/// Per `partition_id`: keeps versions `> cut_ver`, retains the newest entry `<= cut_ver` as
/// `#195` anchor, collects strictly older entries as `Superseded`, and drops a `tomb` anchor
/// (`OrphanTomb`) once no older entry remains (`pid2tid` lookups are strictly per-`partition_id`
/// with no cross-group dedup, so absence is identical to tomb for all `V >= cut_ver`).
// glue: #560 S6a chunked GC collector for pid2tid (rs-native-opt; Go GCOldVersion does not prune it)
fn gc_collect_pid2tid(
    bt_lock: &Index<IdKey, PartitionItem>,
    cut_ver: i64,
    max_items: usize,
) -> (Vec<PidGcCandidate>, bool) {
    let mut dels: Vec<PidGcCandidate> = Vec::new();
    let mut cursor: Option<IdKey> = None;
    let mut prev_pid: Option<i64> = None;
    let mut anchor: Option<(IdKey, bool)> = None;
    let mut hit_limit = false;

    loop {
        let mut scanned = 0usize;
        let mut chunk_paused = false;
        {
            let bt = bt_lock.read();
            let upper = match &cursor {
                None => Bound::Unbounded,
                Some(last) => Bound::Excluded(*last),
            };
            for (k, item) in bt.range((Bound::Unbounded, upper)).rev() {
                scanned += 1;
                let same = prev_pid == Some(k.0);
                if !same {
                    if let Some((ak, true)) = anchor.take() {
                        dels.push(PidGcCandidate::OrphanTomb(ak));
                        if dels.len() >= max_items {
                            hit_limit = true;
                            break;
                        }
                    }
                    prev_pid = Some(k.0);
                    anchor = None;
                }
                if anchor.is_some() {
                    dels.push(PidGcCandidate::Superseded(*k));
                    if dels.len() >= max_items {
                        hit_limit = true;
                        break;
                    }
                } else if item.schema_version <= cut_ver {
                    anchor = Some((*k, item.tomb));
                }
                if scanned >= GC_CHUNK_SCAN {
                    cursor = Some(*k);
                    chunk_paused = true;
                    break;
                }
            }
        }
        if hit_limit || !chunk_paused {
            break;
        }
    }
    if !hit_limit && let Some((ak, true)) = anchor.take() {
        dels.push(PidGcCandidate::OrphanTomb(ak));
    }
    (dels, hit_limit)
}

impl Data {
    /// Chunked GC for `Data::table_info_resident` (#560 S6a, `rs-native-opt`).
    /// Prunes only entries strictly older than each `(db_name_l, table_id)` group's `<= cut_ver`
    /// `#195` anchor (keeping tomb anchors intact to preserve Go `ListTablesWithSpecialAttribute`
    /// `lastTableID` dedup). Drops freed `Arc<TableInfo>` outside the write lock and advances
    /// `resident_gc_clean_ver` only under `read()` when `resident_write_gen` is unchanged.
    // glue: #560 S6a rs-native-opt (departs from Go Data.GCOldVersion pkg/infoschema/infoschema_v2.go:489-510)
    fn gc_old_table_info_resident(&self, schema_version: i64) -> (usize, bool) {
        if schema_version <= self.resident_gc_clean_ver.load(Ordering::Acquire) {
            return (0, false);
        }
        let gen_before = self.resident_write_gen.load(Ordering::Acquire);
        {
            let bt = self.table_info_resident.read();
            if bt.is_empty() {
                if self.resident_write_gen.load(Ordering::Acquire) == gen_before {
                    self.resident_gc_clean_ver
                        .store(schema_version, Ordering::Release);
                }
                return (0, false);
            }
        }
        let (candidates, hit_limit) =
            gc_collect_table_info_resident(&self.table_info_resident, schema_version, 1024);
        let mut removed = 0usize;
        for batch in candidates.chunks(GC_DELETE_BATCH) {
            let mut dropped: Vec<TableInfoItem> = Vec::with_capacity(batch.len());
            {
                let mut bt = self.table_info_resident.write();
                for k in batch {
                    if k.2 < schema_version {
                        let upper = (k.0.clone(), k.1, schema_version);
                        let has_anchor = bt
                            .range((Bound::Excluded(k), Bound::Included(&upper)))
                            .next()
                            .is_some();
                        if has_anchor && let Some(v) = bt.remove(k) {
                            dropped.push(v);
                            removed += 1;
                        }
                    }
                }
            }
            // Drop freed `Arc<TableInfo>` outside the `table_info_resident` write lock.
            drop(dropped);
        }
        if !hit_limit {
            let _r = self.table_info_resident.read();
            if self.resident_write_gen.load(Ordering::Acquire) == gen_before {
                self.resident_gc_clean_ver
                    .store(schema_version, Ordering::Release);
            }
        }
        (removed, hit_limit)
    }

    /// Chunked GC for `Data::pid2tid` (#560 S6a, `rs-native-opt`).
    /// Returns `(removed, has_more)`.
    // glue: #560 S6a rs-native-opt (departs from Go Data.GCOldVersion pkg/infoschema/infoschema_v2.go:489-510)
    fn gc_old_pid2tid(&self, schema_version: i64) -> (usize, bool) {
        if schema_version <= self.pid2tid_gc_clean_ver.load(Ordering::Acquire) {
            return (0, false);
        }
        let gen_before = self.pid2tid_write_gen.load(Ordering::Acquire);
        {
            let bt = self.pid2tid.read();
            if bt.is_empty() {
                if self.pid2tid_write_gen.load(Ordering::Acquire) == gen_before {
                    self.pid2tid_gc_clean_ver
                        .store(schema_version, Ordering::Release);
                }
                return (0, false);
            }
        }
        let (candidates, hit_limit) = gc_collect_pid2tid(&self.pid2tid, schema_version, 1024);
        let mut removed = 0usize;
        let mut skipped_orphan = false;
        for batch in candidates.chunks(GC_DELETE_BATCH) {
            let mut bt = self.pid2tid.write();
            for cand in batch {
                match cand {
                    PidGcCandidate::Superseded(k) => {
                        if k.1 < schema_version {
                            let upper = (k.0, schema_version);
                            let has_anchor = bt
                                .range((Bound::Excluded(k), Bound::Included(&upper)))
                                .next()
                                .is_some();
                            if has_anchor && bt.remove(k).is_some() {
                                removed += 1;
                            }
                        }
                    }
                    PidGcCandidate::OrphanTomb(k) => {
                        if k.1 <= schema_version && bt.get(k).is_some_and(|v| v.tomb) {
                            let has_older = if k.1 == i64::MIN {
                                false
                            } else {
                                let lower = (k.0, i64::MIN);
                                bt.range((Bound::Included(&lower), Bound::Excluded(k)))
                                    .next()
                                    .is_some()
                            };
                            if !has_older {
                                if bt.remove(k).is_some() {
                                    removed += 1;
                                }
                            } else {
                                skipped_orphan = true;
                            }
                        }
                    }
                }
            }
        }
        if !hit_limit && !skipped_orphan {
            let _r = self.pid2tid.read();
            if self.pid2tid_write_gen.load(Ordering::Acquire) == gen_before {
                self.pid2tid_gc_clean_ver
                    .store(schema_version, Ordering::Release);
            }
        }
        (removed, hit_limit || skipped_orphan)
    }

    /// gcOldFKVersion performs GC of old referredForeignKeyItem entries up to maxItems using
    /// chunked read-lock collection and small-batch write-lock removal with re-verification.
    // go: Data.gcOldFKVersion L2 (A3: chunked read + small-batch write under lock; Go's CAS cannot conflict)
    fn gc_old_fk_version(&self, schema_version: i64) -> usize {
        // log-skip: pkg/infoschema/infoschema_v2.go:482 A3 RwLock<BTreeMap> cannot have CAS gc conflicts
        if self.referred_foreign_keys.read().is_empty() {
            return 0;
        }
        let rf_dels =
            gc_collect_referred_foreign_key_item(&self.referred_foreign_keys, schema_version, 1024);
        let mut removed = 0usize;
        for batch in rf_dels.chunks(GC_DELETE_BATCH) {
            let mut rf = self.referred_foreign_keys.write();
            for fk in batch {
                if fk.2 < schema_version {
                    let upper = (fk.0.clone(), fk.1.clone(), schema_version);
                    let has_anchor = rf
                        .range((
                            std::ops::Bound::Excluded(fk),
                            std::ops::Bound::Included(&upper),
                        ))
                        .next()
                        .is_some();
                    if has_anchor && rf.remove(fk).is_some() {
                        removed += 1;
                    }
                }
            }
        }
        removed
    }

    /// GCOldVersion reclaims superseded baseline generations in O(1) outside locks, sweeps
    /// obsolete 64-shard delta entries (`rs-native-opt`, `specs/D06.3-infoschema/part2-560-spec.md`
    /// §10.3.2), and prunes obsolete `table_info_resident`/`pid2tid` entries (§10.3.1 S6a).
    /// Departs from Go `Data.GCOldVersion` (`pkg/infoschema/infoschema_v2.go:489-518`):
    /// - Locates the newest generation `anchor_idx` with `base_version <= schema_version`,
    ///   publishes `gens[0..=anchor_idx]` without bumping `gens_insert_seq` (S2: tail trims never
    ///   abort an in-flight compaction), and drops `gens[anchor_idx + 1..]` outside all locks.
    /// - Sweeps obsolete `delta` entries (`< anchor_base_ver`, plus `#195` anchor pruning in
    ///   `[anchor_base_ver, schema_version]`) without bumping `stale_write_seq` (S2).
    /// - Evicts unreachable SIEVE entries outside locks so superseded `CachedTableImpl` drops
    ///   promptly while preserving live entries still referenced by compacted `BaseIndex`es.
    // go: Data.GCOldVersion L2 (rs-native-opt S6a+S6b: O(1) generation drop + sharded delta sweep + aux GC; deviation #195)
    pub fn gc_old_version(&self, schema_version: i64) -> (usize, i64) {
        let (deleted, _aux_has_more, remaining) = self.gc_old_version_with_aux(schema_version);
        (deleted, remaining)
    }

    /// Variant of [`Self::gc_old_version`] that also reports whether `table_info_resident` or
    /// `pid2tid` still have obsolete entries to drain in subsequent rounds.
    // glue: allows InfoCache::gc_old_version (and 700k bench) to continue draining aux indices after by_name finishes
    #[doc(hidden)]
    pub fn gc_old_version_with_aux(&self, schema_version: i64) -> (usize, bool, i64) {
        // log-skip: pkg/infoschema/infoschema_v2.go:510 A3 RwLock<BTreeMap> cannot have CAS write conflicts
        let Some(_gc_guard) = self.gc_mu.try_lock() else {
            return (0, false, self.index.load().total_entry_count() as i64);
        };
        if self.index.load().total_entry_count() == 0 {
            let _ = self.gc_old_fk_version(schema_version);
            let (_, res_more) = self.gc_old_table_info_resident(schema_version);
            let (_, pid_more) = self.gc_old_pid2tid(schema_version);
            self.prune_db_interner();
            return (0, res_more || pid_more, 0);
        }

        let (total_deleted, remaining, dropped_gens, anchor_gen, anchor_base_ver, evict_keys) = {
            let mut coord = self.reload_write_mu.lock();
            let cur = self.index.load();
            // M2: while compaction is active at `cv`, clamp GC cutoff to `min(schema_version, cv)`
            // so generation tail-trim and delta sweep keep `build_compacted_base`'s `[base, cv]`
            // input stable without aborting compaction.
            let effective_cut = coord
                .active_compact_ver
                .map_or(schema_version, |cv| schema_version.min(cv));
            let anchor_idx = cur
                .gens
                .iter()
                .position(|g| g.base_version <= effective_cut);
            let (surviving_gens, dropped_gens, anchor_gen) = match anchor_idx {
                Some(idx) => {
                    let anchor = Arc::clone(&cur.gens[idx]);
                    if idx + 1 < cur.gens.len() {
                        let surviving = cur.gens[..=idx].to_vec();
                        let dropped = cur.gens[idx + 1..].to_vec();
                        // Tail trim ONLY: intentionally do NOT bump `coord.gens_insert_seq` so
                        // concurrent delta compaction on `gens[0]` never livelocks (S2).
                        self.index.store(Arc::new(IndexState {
                            gens: surviving.clone(),
                            delta: Arc::clone(&cur.delta),
                        }));
                        (surviving, dropped, Some(anchor))
                    } else {
                        (cur.gens.clone(), Vec::new(), Some(anchor))
                    }
                }
                None => (cur.gens.clone(), Vec::new(), None),
            };
            let anchor_base_ver = anchor_gen.as_ref().map_or(i64::MIN, |g| g.base_version);
            let drop_at_anchor_base = anchor_gen
                .as_ref()
                .is_some_and(|g| g.absorbed_base_ver.load(Ordering::Acquire));
            let latest_base_ver = surviving_gens.first().map(|g| g.base_version);

            let (removed_delta, pruned_above_compact, evict_keys) = cur.delta.gc_sweep(
                anchor_base_ver,
                schema_version,
                drop_at_anchor_base,
                latest_base_ver,
                coord.active_compact_ver,
                anchor_gen.as_deref(),
                &surviving_gens,
            );
            if pruned_above_compact > 0 {
                coord.writes_above_active_compact = coord
                    .writes_above_active_compact
                    .saturating_sub(pruned_above_compact);
            }
            let removed_gens_entries: usize = dropped_gens.iter().map(|g| g.entry_count).sum();
            let total_deleted = removed_gens_entries + removed_delta;
            if total_deleted > 0 || !dropped_gens.is_empty() {
                self.bump_mutation_epoch();
            }
            let remaining = self.index.load().total_entry_count() as i64;
            (
                total_deleted,
                remaining,
                dropped_gens,
                anchor_gen,
                anchor_base_ver,
                evict_keys,
            )
        };

        let had_dropped_gens = !dropped_gens.is_empty();
        // Drop superseded `BaseIndex` generation(s) strictly OUTSIDE all locks.
        drop(dropped_gens);

        // Evict unreachable SIEVE entries outside all locks.
        if had_dropped_gens && let Some(ref anchor) = anchor_gen {
            if anchor.is_full_load {
                self.table_cache
                    .remove_where(|k| k.schema_version < anchor_base_ver);
            } else {
                self.table_cache.remove_where(|k| {
                    k.schema_version < anchor_base_ver
                        && anchor
                            .lookup_by_id(k.table_id)
                            .is_none_or(|it| it.schema_version != k.schema_version)
                });
            }
        }
        for key in evict_keys {
            self.table_cache.remove(&key);
        }
        drop(anchor_gen);

        let _ = self.gc_old_fk_version(schema_version);
        if total_deleted > 0 || had_dropped_gens {
            self.clear_all_hot_caches();
        }
        // S6a (rs-native-opt): prune obsolete versions and orphan tombs from `table_info_resident`
        // and `pid2tid` to prevent unbounded memory/CPU growth across full reloads.
        let (_, res_more) = self.gc_old_table_info_resident(schema_version);
        let (_, pid_more) = self.gc_old_pid2tid(schema_version);
        self.prune_db_interner();

        (total_deleted, res_more || pid_more, remaining)
    }

    /// resetBeforeFullLoad is called before a full recreate operation (unit-test / direct-caller
    /// path; `Builder::init_with_db_infos` uses [`Self::commit_full_load`] instead).
    /// Inserts an empty baseline generation at `schema_version` (zero 700k tombstone writes,
    /// `rs-native-opt` departing from Go `resetBeforeFullLoad` `infoschema_v2.go:561-612`).
    // go: Data.resetBeforeFullLoad L2 (rs-native-opt S6b: O(1) empty BaseIndex generation replaces 700k tomb writes)
    pub fn reset_before_full_load(&self, schema_version: i64) {
        {
            let mut coord = self.reload_write_mu.lock();
            reset_table_info_resident_before_full_load(
                &self.table_info_resident,
                &self.resident_write_gen,
                &self.resident_gc_clean_ver,
                schema_version,
            );
            reset_schema_map_before_full_load(&self.schema_map, schema_version, None);
            reset_schema_id2_name_before_full_load(&self.schema_id2_name, schema_version, None);
            reset_pid2_tid_before_full_load(
                &self.pid2tid,
                &self.pid2tid_write_gen,
                &self.pid2tid_gc_clean_ver,
                schema_version,
            );
            reset_fk_before_full_load(&self.referred_foreign_keys, schema_version);

            let cur = self.index.load();
            let empty_base = Arc::new(BaseIndex::empty(schema_version));
            let (next_gens, _replaced) = insert_generation_desc(&cur.gens, empty_base);
            let new_latest = next_gens.first().map(|g| g.base_version);
            // Always strip any pre-existing delta entries at `schema_version`: delta lookups are
            // inclusive of `base.base_version`, so stale diff entries at `schema_version` would
            // otherwise mask the freshly reset empty generation.
            let _ = cur.delta.remove_exact_version(schema_version, new_latest);
            coord.gens_insert_seq = coord.gens_insert_seq.wrapping_add(1);
            self.index.store(Arc::new(IndexState {
                gens: next_gens,
                delta: Arc::clone(&cur.delta),
            }));
            self.bump_mutation_epoch();
        }
        self.clear_all_hot_caches();
    }

    /// Async wrapper over [`Self::reset_before_full_load`] (O(1) under S6b generational index).
    // go-part: Data.resetBeforeFullLoad
    pub async fn reset_before_full_load_async(&self, schema_version: i64) {
        self.reset_before_full_load(schema_version);
    }
}

/// The items of `bt` a Go reset function marks, in its (descending) order: the greatest
/// item, then every item not `same` as the last one taken. Go walks the tree it loaded
/// before writing (its writes go to new copies); Rust collects first, then writes. Go's
/// batching (1000 items per walk) gives the same items.
// go-part: resetByIDBeforeFullLoad
fn reset_pivots<K: Ord, V: Clone>(bt: &BTreeMap<K, V>, same: impl Fn(&V, &V) -> bool) -> Vec<V> {
    let mut items: Vec<V> = Vec::new();
    for item in bt.values().rev() {
        match items.last() {
            Some(pivot) if same(pivot, item) => {} // skip MVCC version
            _ => items.push(item.clone()),
        }
    }
    items
}

const RESET_CHUNK: usize = 256;

// glue: chunked write helper for auxiliary index resets (avoids 1 write lock per tombstone)
fn btree_set_chunked<K: Ord, V>(
    ptr: &Index<K, V>,
    dirty: Option<(&AtomicU64, &AtomicI64)>,
    items: Vec<V>,
    mutation_epoch: Option<&AtomicU64>,
    mut to_tomb: impl FnMut(V) -> (K, V),
) {
    let mut iter = items.into_iter();
    loop {
        let mut batch = Vec::with_capacity(RESET_CHUNK);
        for item in iter.by_ref().take(RESET_CHUNK) {
            batch.push(to_tomb(item));
        }
        if batch.is_empty() {
            break;
        }
        let mut m = ptr.write();
        for (k, v) in batch {
            m.insert(k, v);
        }
        if let Some(ep) = mutation_epoch {
            ep.fetch_add(1, Ordering::Release);
        }
        if let Some((write_gen, clean_ver)) = dirty {
            write_gen.fetch_add(1, Ordering::Release);
            clean_ver.store(i64::MIN, Ordering::Release);
        }
    }
}

// go: resetTableInfoResidentBeforeFullLoad L2 (A3: collects the items, then writes in chunks)
fn reset_table_info_resident_before_full_load(
    ptr: &Index<ResidentKey, TableInfoItem>,
    write_gen: &AtomicU64,
    clean_ver: &AtomicI64,
    schema_version: i64,
) {
    let items = reset_pivots(&ptr.read(), |p, i| {
        p.db_name == i.db_name && p.table_id == i.table_id
    });
    btree_set_chunked(ptr, Some((write_gen, clean_ver)), items, None, |item| {
        let t = TableInfoItem {
            db_name: item.db_name,
            table_id: item.table_id,
            schema_version,
            table_info: None,
            tomb: true,
        };
        (table_info_item_key(&t), t)
    });
}

// go: resetSchemaMapBeforeFullLoad L2 (A3: collects the items, then writes in chunks)
fn reset_schema_map_before_full_load(
    ptr: &Index<SchemaKey, SchemaItem>,
    schema_version: i64,
    mutation_epoch: Option<&AtomicU64>,
) {
    let items = reset_pivots(&ptr.read(), |p, i| p.name() == i.name());
    btree_set_chunked(ptr, None, items, mutation_epoch, |item| {
        let s = SchemaItem {
            db_info: item.db_info,
            schema_version,
            tomb: true,
        };
        (schema_item_key(&s), s)
    });
}

// go: resetSchemaID2NameBeforeFullLoad L2 (A3: collects the items, then writes in chunks)
fn reset_schema_id2_name_before_full_load(
    ptr: &Index<IdKey, SchemaIDName>,
    schema_version: i64,
    mutation_epoch: Option<&AtomicU64>,
) {
    let items = reset_pivots(&ptr.read(), |p, i| p.id == i.id);
    btree_set_chunked(ptr, None, items, mutation_epoch, |item| {
        let s = SchemaIDName {
            id: item.id,
            name: item.name,
            schema_version,
            tomb: true,
        };
        (schema_id_name_key(&s), s)
    });
}

// go: resetPID2TIDBeforeFullLoad L2 (A3: collects the items, then writes in chunks; same items as Go's batches)
fn reset_pid2_tid_before_full_load(
    ptr: &Index<IdKey, PartitionItem>,
    write_gen: &AtomicU64,
    clean_ver: &AtomicI64,
    schema_version: i64,
) {
    let items = reset_pivots(&ptr.read(), |p, i| p.partition_id == i.partition_id);
    btree_set_chunked(ptr, Some((write_gen, clean_ver)), items, None, |item| {
        let p = PartitionItem {
            partition_id: item.partition_id,
            table_id: item.table_id,
            schema_version,
            tomb: true,
        };
        (partition_item_key(&p), p)
    });
}

// go: resetFKBeforeFullLoad L2 (A3: collects the items, then writes in chunks)
fn reset_fk_before_full_load(ptr: &Index<FkKey, ReferredForeignKeyItem>, schema_version: i64) {
    let items = reset_pivots(&ptr.read(), |p, i| {
        p.db_name == i.db_name && p.table_name == i.table_name
    });
    btree_set_chunked(ptr, None, items, None, |item| {
        let f = ReferredForeignKeyItem {
            db_name: item.db_name,
            table_name: item.table_name,
            schema_version,
            tomb: true,
            referred_fk_info: Vec::new(),
        };
        (referred_foreign_key_item_key(&f), f)
    });
}

// go: compareTableInfoItem L2 (A3: the order is the map key)
fn table_info_item_key(a: &TableInfoItem) -> ResidentKey {
    (a.db_name.l.clone(), a.table_id, a.schema_version)
}

// go: comparePartitionItem L2 (A3: the order is the map key)
fn partition_item_key(a: &PartitionItem) -> IdKey {
    (a.partition_id, a.schema_version)
}

// go: compareSchemaItem L2 (A3: the order is the map key)
fn schema_item_key(a: &SchemaItem) -> SchemaKey {
    (a.name().to_owned(), a.schema_version)
}

// go: compareSchemaByID L2 (A3: the order is the map key)
fn schema_id_name_key(a: &SchemaIDName) -> IdKey {
    (a.id, a.schema_version)
}

// go: compareReferredForeignKeyItem L2 (A3: the order is the map key)
fn referred_foreign_key_item_key(a: &ReferredForeignKeyItem) -> FkKey {
    (a.db_name.clone(), a.table_name.clone(), a.schema_version)
}

/// The values of Go's `context.Context` the v2 lookups read: the refill option
/// ([`with_refill_option`]).
#[derive(Clone, Debug, Default)]
pub struct Ctx {
    refill: Option<bool>,
    trace_span: Option<tidb_execdetails::tracing::util::SpanHandle>,
}

impl Ctx {
    /// `context.Background()`.
    // glue: Go context.Background (M-GOCTX)
    pub fn background() -> Ctx {
        Ctx::default()
    }

    /// Attaches an active `TRACE` span handle for `infoschema.loadTableInfo` (D14.3).
    // glue: D14.3 TRACE span propagation into InfoSchemaV2
    pub fn with_trace_span(
        mut self,
        span: Option<tidb_execdetails::tracing::util::SpanHandle>,
    ) -> Ctx {
        self.trace_span = span;
        self
    }
}

/// InfoSchema v2: one schema version's view of the shared [`Data`].
#[derive(Clone)]
pub struct InfoSchemaV2 {
    /// Go embeds `*infoSchema`; v2 uses only its `infoSchemaMisc`.
    pub(crate) misc: Arc<InfoSchemaMisc>,
    pub(crate) r: Option<Arc<dyn Requirement>>,
    pub(crate) factory: Option<Factory>,
    pub(crate) ts: u64,
    pub(crate) data: Arc<Data>,
    /// Version-bound wait-free hot lookup slots (`rs-native-opt`, aligned with `#560` / `#1571`).
    /// Shared across clones of this immutable snapshot; never shared across schema versions.
    hot: Arc<VersionHotCache>,
}

impl InfoSchemaV2 {
    /// Whether both are copies of the same schema snapshot. Copies share `hot`, and no two
    /// schema versions do. `ts` must match too: the domain publishes an unchanged schema again
    /// with a newer timestamp ([`Self::clone_and_update_ts`]), so that tables loaded later are
    /// not read below the GC safe point.
    // glue: Go infoschema pointer equality, across the copies sessions hold
    pub fn is_same_snapshot(&self, other: &InfoSchemaV2) -> bool {
        Arc::ptr_eq(&self.hot, &other.hot) && self.ts == other.ts
    }
}

/// NewInfoSchemaV2 create infoschemaV2.
// go: NewInfoSchemaV2 L1
pub fn new_info_schema_v2(
    r: Option<Arc<dyn Requirement>>,
    factory: Option<Factory>,
    info_data: Arc<Data>,
) -> InfoSchemaV2 {
    let hot = Arc::new(VersionHotCache::new());
    info_data.register_hot_cache(&hot);
    InfoSchemaV2 {
        misc: Arc::new(new_info_schema()),
        data: info_data,
        r,
        factory,
        ts: 0,
        hot,
    }
}

/// TableItem is exported from tableItem.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableItemOut {
    pub db_name: CIStr,
    pub table_name: CIStr,
}

/// The `singleflight.Group` of `loadTableInfo`: one load per key at a time.
type LoadResult = Result<Option<TableRef>, Error>;
static LOAD_TABLE_SF: LazyLock<Mutex<HashMap<String, Shared<BoxFuture<'static, LoadResult>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

impl InfoSchemaV2 {
    /// The schema version (Go reads `is.infoSchema.schemaMetaVersion`).
    // glue: field access of the embedded infoSchemaMisc
    pub fn schema_meta_version(&self) -> i64 {
        self.misc.schema_meta_version
    }

    // go: infoschemaV2.base L1
    pub fn base(&self) -> &InfoSchemaMisc {
        &self.misc
    }

    /// The shared data (Go: the embedded `*Data`).
    // glue: field access of the embedded *Data
    pub fn data(&self) -> &Arc<Data> {
        &self.data
    }

    /// Replaces this snapshot's [`VersionHotCache`] with a fresh instance once `Builder::build`
    /// finishes assembling the finalized `InfoSchemaV2` (`rs-native-opt`).
    // glue: finalize fresh VersionHotCache after Builder::build (rs-native-opt)
    pub(crate) fn reset_hot_cache(&mut self) {
        let hot = Arc::new(VersionHotCache::new());
        self.data.register_hot_cache(&hot);
        self.hot = hot;
    }

    // go: infoschemaV2.CloneAndUpdateTS L1
    pub fn clone_and_update_ts(&self, start_ts: u64) -> InfoSchemaV2 {
        let mut tmp = self.clone();
        tmp.ts = start_ts;
        tmp
    }

    // go: infoschemaV2.searchTableItemByID L2 (rs-native-opt S6b: lock-free BaseIndex + sharded DeltaIndex)
    fn search_table_item_by_id(&self, table_id: i64) -> Option<Arc<CompactTableItem>> {
        let ver = self.schema_meta_version();
        self.data.index.load().search_by_id(ver, table_id)
    }

    // glue: lock-free BaseIndex + sharded DeltaIndex lookup for TableByName / TableByNameResident
    fn search_table_item_by_name(
        &self,
        schema_l: &str,
        tbl_l: &str,
    ) -> Option<Arc<CompactTableItem>> {
        let ver = self.schema_meta_version();
        self.data.index.load().search_by_name(ver, schema_l, tbl_l)
    }

    /// TableByID implements the InfoSchema interface.
    /// As opposed to TableByName, TableByID will not refill cache when schema cache miss,
    /// unless the caller changes the behavior by passing a context use WithRefillOption.
    // go: infoschemaV2.TableByID L1
    pub async fn table_by_id(&self, ctx: Ctx, id: i64) -> Option<TableRef> {
        self.table_by_id_checked(ctx, id).await.ok().flatten()
    }

    /// Checked variant of [`Self::table_by_id`] preserving Layer 3/4 `1105` incompatible metadata errors.
    pub async fn table_by_id_checked(&self, ctx: Ctx, id: i64) -> Result<Option<TableRef>, Error> {
        match self.with_table_by_id_resident_checked(id, |t| t.map(Arc::clone)) {
            Ok(tbl) => return Ok(tbl),
            Err(ResidentTableByIdError::Incompatible(err)) => return Err(err),
            Err(ResidentTableByIdError::NotResident) => {}
        }

        // Maybe the table is evicted? need to reload.
        let Some(itm) = self.search_table_item_by_id(id) else {
            return Ok(None);
        };
        if let Some(err) = self.data.incompatible_error_by_id(itm.table_id) {
            return Err(err);
        }
        let key = TableCacheKey {
            table_id: itm.table_id,
            schema_version: itm.schema_version,
        };
        let refill = ctx.refill.unwrap_or(false);
        let ret = match self
            .load_table_info(
                ctx,
                id,
                itm.db.id,
                self.ts,
                self.schema_meta_version(),
                Some((itm.db.name.o.clone(), itm.table_name_o().to_owned())),
            )
            .await
        {
            Ok(r) => r,
            Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => {
                return Err(err);
            }
            Err(_) => return Ok(None),
        };

        if refill {
            self.data.table_cache.set(key, Arc::clone(&ret));
        }
        Ok(Some(ret))
    }

    /// TableItemByID implements the InfoSchema interface.
    /// It only contains memory operations, no worries about accessing the storage.
    // go: infoschemaV2.TableItemByID L1
    pub fn table_item_by_id(&self, table_id: i64) -> Option<TableItemOut> {
        if !table_id_is_valid(table_id) {
            return None;
        }
        let itm = self.search_table_item_by_id(table_id)?;
        Some(TableItemOut {
            db_name: itm.db.name.clone(),
            table_name: itm.table_name_cistr(),
        })
    }

    /// IterateAllTableItems is used for special performance optimization.
    /// Used by executor/infoschema_reader.go to handle reading from
    /// INFORMATION_SCHEMA.TABLES. If visit return false, stop the iterate process.
    // go: infoschemaV2.IterateAllTableItems L1
    pub fn iterate_all_table_items(&self, mut visit: impl FnMut(TableItemOut) -> bool) {
        let incompat = self.data.incompatible_filter_snapshot();
        let ver = self.schema_meta_version();
        self.data.index.load().visit_all_reverse(ver, |item| {
            if let Some(ref filter) = incompat
                && filter.contains(item.table_id, &item.db.name.l, item.table_name_l.as_ref())
            {
                return true;
            }
            visit(TableItemOut {
                db_name: item.db.name.clone(),
                table_name: item.table_name_cistr(),
            })
        });
    }

    /// TableIsCached checks whether the table is cached.
    // go: infoschemaV2.TableIsCached L1
    pub fn table_is_cached(&self, id: i64) -> bool {
        if !table_id_is_valid(id) {
            return false;
        }

        let Some(itm) = self.search_table_item_by_id(id) else {
            return false;
        };

        if autoid::is_mem_schema_id(id) {
            if let Some(sch_tbls) = self.data.specials.read().get(&itm.db.name.l) {
                return sch_tbls.tables.contains_key(itm.table_name_l.as_ref());
            }
            return false;
        }

        let key = TableCacheKey {
            table_id: itm.table_id,
            schema_version: itm.schema_version,
        };
        self.data.table_cache.get(&key).is_some()
    }

    /// EvictTable is exported for testing only.
    // go: infoschemaV2.EvictTable L1
    pub fn evict_table(&self, schema: &CIStr, tbl: &CIStr) {
        let ver = self.schema_meta_version();
        let found = self.data.index.load().find_for_evict(ver, schema, tbl);
        let Some((table_id, item_ver)) = found else {
            return;
        };
        self.data.table_cache.remove(&TableCacheKey {
            table_id,
            schema_version: ver,
        });
        self.data.table_cache.remove(&TableCacheKey {
            table_id,
            schema_version: item_ver,
        });
        self.data.clear_all_hot_caches();
    }
}

/// IsSpecialDB tells whether the database is a special database.
// go: IsSpecialDB L1
pub fn is_special_db(db_name: &str) -> bool {
    db_name == metadef::InformationSchemaName.l
        || db_name == metadef::PerformanceSchemaName.l
        || db_name == metadef::MetricSchemaName.l
}

/// Lowercased database name returned by `with_table_by_name_resident_inner` (`rs-native-opt`).
enum ResidentDbLower<'a> {
    Shared(&'a Arc<str>),
    Borrowed(&'a str),
}

impl InfoSchemaV2 {
    /// TableByName implements the InfoSchema interface.
    /// When schema cache miss, it will fetch the TableInfo from TikV and refill cache.
    /// Go observes `TableByNameHitDuration` / `TableByNameMissDuration` (pkg/metrics, not
    /// ported).
    // go: infoschemaV2.TableByName L1
    pub async fn table_by_name(
        &self,
        ctx: Ctx,
        schema: &CIStr,
        tbl: &CIStr,
    ) -> Result<TableRef, Error> {
        if let Some(res) = self.with_table_by_name_resident(schema, tbl, |t| t.map(Arc::clone))? {
            return Ok(res);
        }

        // Maybe the table is evicted? need to reload.
        let Some(itm) = self.search_table_item_by_name(&schema.l, &tbl.l) else {
            if let Some(err) = self
                .data
                .incompatible_error_by_lower_name(&schema.l, &tbl.l)
            {
                return Err(err);
            }
            return Err(ErrTableNotExists.fast_gen_by_args(vec![cistr_arg(schema), cistr_arg(tbl)]));
        };
        if let Some(err) = self.data.incompatible_error_by_id(itm.table_id) {
            return Err(err);
        }
        let old_key = TableCacheKey {
            table_id: itm.table_id,
            schema_version: itm.schema_version,
        };
        let refill = ctx.refill.unwrap_or(true);
        let ret = self
            .load_table_info(
                ctx,
                itm.table_id,
                itm.db.id,
                self.ts,
                self.schema_meta_version(),
                Some((schema.o.clone(), tbl.o.clone())),
            )
            .await?;

        if refill {
            self.data.table_cache.set(old_key, Arc::clone(&ret));
        }

        Ok(ret)
    }

    /// Borrowed zero-`Arc`-bump variant of [`Self::table_by_name_resident`] (`rs-native-opt`).
    /// Serves hot resident tables wait-free from [`Self::hot`] when soundness guards (a)–(d)
    /// hold, passing `Option<&TableRef>` to `f` without cloning `Arc<dyn Table>`.
    // glue: wait-free borrowed TableByNameResident using VersionHotCache (rs-native-opt)
    pub fn with_table_by_name_resident<R>(
        &self,
        schema: &CIStr,
        tbl: &CIStr,
        f: impl FnOnce(Option<&TableRef>) -> R,
    ) -> Result<R, Error> {
        self.with_table_by_name_resident_inner(schema, tbl, false, |res| f(res.map(|(_, t)| t)))
    }

    /// Resident-only non-view lookup returning `(db_lower, TableRef)` without calling
    /// `schema_by_id` / `schema_by_name` (`rs-native-opt`).
    ///
    /// Preserves `keep_alive()`, `VersionHotCache`, SIEVE `mark_visited()`, and cache-hit
    /// accounting ONLY when a resident non-view table is actually returned. On a view or evicted
    /// table, returns `Ok(None)` without touching `visited` or `on_hit`/`on_miss` so the caller's
    /// fallback to [`Self::table_by_name`] records exact `main` hit/miss counts (`#1600` R2).
    // glue: wait-free resident non-view lookup returning (db_lower, TableRef) for single-table pinning (rs-native-opt)
    pub fn table_by_name_resident_non_view_with_db_lower(
        &self,
        schema: &CIStr,
        tbl: &CIStr,
    ) -> Result<Option<(Arc<str>, TableRef)>, Error> {
        self.with_table_by_name_resident_inner(schema, tbl, true, |res| {
            res.map(|(db_l, t)| {
                let db_arc = match db_l {
                    ResidentDbLower::Shared(s) => Arc::clone(s),
                    ResidentDbLower::Borrowed(s) => Arc::from(s),
                };
                (db_arc, Arc::clone(t))
            })
        })
    }

    // glue: shared resident TableByName lookup body passing (db_lower, &TableRef) (rs-native-opt)
    fn with_table_by_name_resident_inner<R>(
        &self,
        schema: &CIStr,
        tbl: &CIStr,
        non_view_only: bool,
        f: impl FnOnce(Option<(ResidentDbLower<'_>, &TableRef)>) -> R,
    ) -> Result<R, Error> {
        if is_special_db(&schema.l) {
            if let Some(tb_names) = self.data.specials.read().get(&schema.l)
                && let Some(t) = tb_names.tables.get(&tbl.l)
            {
                if non_view_only && t.meta().view.is_some() {
                    return Ok(f(None));
                }
                return Ok(f(Some((
                    ResidentDbLower::Borrowed(&tb_names.db_info.name.l),
                    t,
                ))));
            }
            return Err(ErrTableNotExists.fast_gen_by_args(vec![cistr_arg(schema), cistr_arg(tbl)]));
        }
        self.keep_alive();
        let has_incompat = self.data.has_incompatible.load(Ordering::Acquire);
        let ver = self.schema_meta_version();
        let slot_idx = hot_table_name_slot_idx(&schema.l, &tbl.l);

        // Guard (a)-(d): wait-free hot-slot hit path.
        if !has_incompat {
            let cur_epoch = self.data.mutation_epoch();
            let guard = self.hot.by_name[slot_idx].load();
            if let Some(slot) = guard.as_deref() {
                if slot.bound_ver == ver && slot.data_epoch == cur_epoch && !slot.entry.is_evicted()
                {
                    if slot.db_l.as_ref() == schema.l.as_str()
                        && slot.tbl_l.as_ref() == tbl.l.as_str()
                    {
                        if non_view_only && slot.entry.value().meta().view.is_some() {
                            return Ok(f(None));
                        }
                        slot.entry.mark_visited();
                        self.data.table_cache.record_hit();
                        return Ok(f(Some((
                            ResidentDbLower::Shared(&slot.db_l),
                            slot.entry.value(),
                        ))));
                    }
                } else {
                    // Eagerly release stale/evicted entry Arc without racing a concurrent fill.
                    let _ = self.hot.by_name[slot_idx].compare_and_swap(&guard, None);
                }
            }
        }

        // Authoritative path: capture `epoch_before` BEFORE reading `Data::by_name`.
        let epoch_before = self.data.mutation_epoch();
        let Some(itm) = self.search_table_item_by_name(&schema.l, &tbl.l) else {
            if let Some(err) = self
                .data
                .incompatible_error_by_lower_name(&schema.l, &tbl.l)
            {
                return Err(err);
            }
            return Err(ErrTableNotExists.fast_gen_by_args(vec![cistr_arg(schema), cistr_arg(tbl)]));
        };
        if let Some(err) = self.data.incompatible_error_by_id(itm.table_id) {
            return Err(err);
        }
        let key = TableCacheKey {
            table_id: itm.table_id,
            schema_version: itm.schema_version,
        };
        let entry = if non_view_only {
            self.data
                .table_cache
                .get_entry_ref_if(&key, |t| t.meta().view.is_none())
        } else {
            self.data.table_cache.get_entry_ref(&key)
        };
        let Some(entry) = entry else {
            return Ok(f(None));
        };
        #[cfg(test)]
        invoke_hot_slot_pre_publish_hook();
        // Publish using `epoch_before` (NEVER re-reading `mutation_epoch` at store time) so any
        // mutation landing between the check below and `store(...)` makes `slot.data_epoch`
        // stale automatically for all subsequent readers. Skip `CachedTableImpl` so hot slots
        // never delay RAII `ImmutableKvCache` / `CancellationToken` cleanup on GC/eviction.
        if !self.data.has_incompatible.load(Ordering::Acquire)
            && self.data.mutation_epoch() == epoch_before
            && !entry.is_evicted()
            && entry.value().as_cached_table().is_none()
        {
            self.hot.by_name[slot_idx].store(Some(Arc::new(HotTableNameSlot {
                bound_ver: ver,
                data_epoch: epoch_before,
                db_l: Arc::clone(&itm.db.name_l),
                tbl_l: Arc::clone(&itm.table_name_l),
                entry: entry.clone(),
            })));
        }
        Ok(f(Some((
            ResidentDbLower::Shared(&itm.db.name_l),
            entry.value(),
        ))))
    }

    /// The part of [`Self::table_by_name`] that reads no TiKV, for the synchronous planner
    /// (spec §11.2): the same index search and cache lookup, `Ok(None)` where `TableByName`
    /// would load the table from TiKV (the session loads it with `table_by_name` before
    /// planning). Errors are `TableByName`'s.
    // glue: the in-memory part of infoschemaV2.TableByName (spec §11.2)
    pub fn table_by_name_resident(
        &self,
        schema: &CIStr,
        tbl: &CIStr,
    ) -> Result<Option<TableRef>, Error> {
        self.with_table_by_name_resident(schema, tbl, |t| t.map(Arc::clone))
    }

    /// Synchronous bridge for [`Self::table_by_name`]: hits [`Self::table_by_name_resident`]
    /// first and only falls back to blocking on the async TiKV load when the SIEVE cache
    /// misses.
    // glue: sync bridge over infoschemaV2.TableByName for expression/codec builtins
    pub fn table_by_name_blocking(&self, schema: &CIStr, tbl: &CIStr) -> Result<TableRef, Error> {
        if let Some(t) = self.table_by_name_resident(schema, tbl)? {
            return Ok(t);
        }
        run_sync_load(
            self.r.is_some(),
            self.table_by_name(Ctx::background(), schema, tbl),
        )?
    }

    /// Synchronous bridge for [`Self::table_by_id`]: hits [`Self::table_by_id_resident`] first
    /// and falls back to blocking on the async TiKV load when the SIEVE cache misses.
    // glue: sync bridge over infoschemaV2.TableByID for expression/codec builtins
    pub fn table_by_id_blocking(&self, id: i64) -> Option<TableRef> {
        self.table_by_id_blocking_checked(id).ok().flatten()
    }

    /// Checked variant of [`Self::table_by_id_blocking`] preserving Layer 3/4 `1105` errors.
    pub fn table_by_id_blocking_checked(&self, id: i64) -> Result<Option<TableRef>, Error> {
        match self.table_by_id_resident_checked(id) {
            Ok(t) => Ok(t),
            Err(ResidentTableByIdError::Incompatible(err)) => Err(err),
            Err(ResidentTableByIdError::NotResident) => {
                match run_sync_load(
                    self.r.is_some(),
                    self.table_by_id_checked(Ctx::background(), id),
                ) {
                    Ok(res) => res,
                    Err(err) if is_incompatible_metadata(&err) => Err(err),
                    Err(_) => Ok(None),
                }
            }
        }
    }

    /// Synchronous bridge for `infoschema.FindTableByTblOrPartID(is, id)` returning the
    /// logical table for either a table ID or a partition ID.
    // glue: sync bridge over infoschema.FindTableByTblOrPartID for expression_codec_fn
    pub fn find_table_by_tbl_or_part_id_blocking(&self, id: i64) -> Option<TableRef> {
        self.find_table_by_tbl_or_part_id_blocking_checked(id)
            .ok()
            .flatten()
    }

    /// Checked variant of [`Self::find_table_by_tbl_or_part_id_blocking`] preserving `1105` errors.
    pub fn find_table_by_tbl_or_part_id_blocking_checked(
        &self,
        id: i64,
    ) -> Result<Option<TableRef>, Error> {
        if let Some(tbl) = self.table_by_id_blocking_checked(id)? {
            return Ok(Some(tbl));
        }
        let Some(tbl_id) = self.table_id_by_partition_id(id) else {
            return Ok(None);
        };
        let Some(tbl) = self.table_by_id_blocking_checked(tbl_id)? else {
            return Ok(None);
        };
        // Match Go FindTableByPartitionID: requires schema_by_id(tbl.Meta().DBID) and
        // partition metadata to exist.
        if self.schema_by_id(tbl.meta().dbid).is_none() || tbl.meta().get_partition_info().is_none()
        {
            return Ok(None);
        }
        Ok(Some(tbl))
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "Handle::block_on runs inside block_in_place; futures block_on only for in-memory loads (no I/O) or outside any runtime"
)]
/// Runs an async InfoSchema cache-miss load synchronously from an expression evaluation
/// callback:
/// - Inside a multi-thread Tokio runtime, uses `tidb_runtime::block_in_place` so worker
///   threads and the I/O reactor are not starved.
/// - Inside a current-thread Tokio runtime (e.g. `Topology::NoSteal`), refuses to block on a
///   TiKV-backed load because `futures::executor::block_on` cannot drive the Tokio reactor
///   and would deadlock (mirrors `crates/session/src/session.rs` `EvalSubqueryFirstRow`).
/// - Outside any Tokio runtime, creates a temporary current-thread runtime with the time
///   driver when `has_store` is true, or uses `futures::executor::block_on` when purely
///   in-memory.
// glue: sync bridge for InfoSchemaV2 cache-miss lookups inside expression evaluation
fn run_sync_load<F: std::future::Future>(has_store: bool, fut: F) -> Result<F::Output, Error> {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            Ok(tidb_runtime::block_in_place("infoschema_load", || {
                handle.block_on(fut)
            }))
        }
        Ok(_) => {
            if has_store {
                return Err(tidb_base::errors::new(
                    "cannot load uncached infoschema table from TiKV on a current-thread tokio runtime",
                ));
            }
            Ok(futures::executor::block_on(fut))
        }
        Err(_) => {
            if !has_store {
                return Ok(futures::executor::block_on(fut));
            }
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .map_err(|e| tidb_base::errors::new(format!("tokio runtime build failed: {e}")))?;
            Ok(rt.block_on(fut))
        }
    }
}

impl InfoSchemaV2 {
    /// The part of [`Self::table_by_id`] that reads no TiKV (see
    /// [`Self::table_by_name_resident`]): `Ok(None)` if there is no such table, `Err(())`
    /// where `TableByID` would load the table from TiKV.
    // glue: the in-memory part of infoschemaV2.TableByID (spec §11.2)
    #[allow(clippy::result_unit_err)]
    pub fn table_by_id_resident(&self, id: i64) -> Result<Option<TableRef>, ()> {
        match self.table_by_id_resident_checked(id) {
            Ok(t) => Ok(t),
            Err(ResidentTableByIdError::Incompatible(_)) => Ok(None),
            Err(ResidentTableByIdError::NotResident) => Err(()),
        }
    }

    /// Borrowed zero-`Arc`-bump variant of [`Self::table_by_id_resident_checked`] (`rs-native-opt`).
    /// Serves hot resident tables wait-free from [`Self::hot`] when soundness guards (a)–(d)
    /// hold, passing `Option<&TableRef>` to `f` without cloning `Arc<dyn Table>`.
    // glue: wait-free borrowed TableByIDResident using VersionHotCache (rs-native-opt)
    pub fn with_table_by_id_resident_checked<R>(
        &self,
        id: i64,
        f: impl FnOnce(Option<&TableRef>) -> R,
    ) -> Result<R, ResidentTableByIdError> {
        if !table_id_is_valid(id) {
            return Ok(f(None));
        }
        self.keep_alive();
        let is_mem = autoid::is_mem_schema_id(id);
        let has_incompat = self.data.has_incompatible.load(Ordering::Acquire);
        let ver = self.schema_meta_version();
        let slot_idx = hot_table_id_slot_idx(id);

        // Guard (a)-(d): wait-free hot-slot hit path.
        if !is_mem && !has_incompat {
            let cur_epoch = self.data.mutation_epoch();
            let guard = self.hot.by_id[slot_idx].load();
            if let Some(slot) = guard.as_deref() {
                if slot.bound_ver == ver && slot.data_epoch == cur_epoch && !slot.entry.is_evicted()
                {
                    if slot.table_id == id {
                        slot.entry.mark_visited();
                        self.data.table_cache.record_hit();
                        return Ok(f(Some(slot.entry.value())));
                    }
                } else {
                    // Eagerly release stale/evicted entry Arc without racing a concurrent fill.
                    let _ = self.hot.by_id[slot_idx].compare_and_swap(&guard, None);
                }
            }
        }

        if let Some(err) = self.data.incompatible_error_by_id(id) {
            return Err(ResidentTableByIdError::Incompatible(err));
        }

        // Authoritative path: capture `epoch_before` BEFORE reading `Data::by_id`.
        let epoch_before = self.data.mutation_epoch();
        let Some(itm) = self.search_table_item_by_id(id) else {
            return Ok(f(None));
        };
        if is_mem {
            if let Some(sch_tbls) = self.data.specials.read().get(&itm.db.name.l) {
                return Ok(f(sch_tbls.tables.get(itm.table_name_l.as_ref())));
            }
            return Ok(f(None));
        }
        let Some(entry) = self.data.table_cache.get_entry_ref(&TableCacheKey {
            table_id: itm.table_id,
            schema_version: itm.schema_version,
        }) else {
            return Err(ResidentTableByIdError::NotResident);
        };
        #[cfg(test)]
        invoke_hot_slot_pre_publish_hook();
        // Publish using `epoch_before` (NEVER re-reading `mutation_epoch` at store time) so any
        // mutation landing between the check below and `store(...)` makes `slot.data_epoch`
        // stale automatically for all subsequent readers. Skip `CachedTableImpl` so hot slots
        // never delay RAII `ImmutableKvCache` / `CancellationToken` cleanup on GC/eviction.
        if !self.data.has_incompatible.load(Ordering::Acquire)
            && self.data.mutation_epoch() == epoch_before
            && !entry.is_evicted()
            && entry.value().as_cached_table().is_none()
        {
            self.hot.by_id[slot_idx].store(Some(Arc::new(HotTableIdSlot {
                bound_ver: ver,
                data_epoch: epoch_before,
                table_id: id,
                entry: entry.clone(),
            })));
        }
        Ok(f(Some(entry.value())))
    }

    /// Checked variant of [`Self::table_by_id_resident`] that surfaces Layer 3 `1105`
    /// incompatible metadata errors before checking index/cache residency.
    pub fn table_by_id_resident_checked(
        &self,
        id: i64,
    ) -> Result<Option<TableRef>, ResidentTableByIdError> {
        self.with_table_by_id_resident_checked(id, |t| t.map(Arc::clone))
    }

    /// TableInfoByName implements InfoSchema.TableInfoByName
    // go: infoschemaV2.TableInfoByName L1
    pub async fn table_info_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> (Option<Arc<TableInfo>>, Result<(), Error>) {
        match self.table_by_name(Ctx::background(), schema, table).await {
            Ok(t) => (get_table_info(Some(&t)), Ok(())),
            Err(e) => (None, Err(e)),
        }
    }

    /// TableInfoByID implements InfoSchema.TableInfoByID
    // go: infoschemaV2.TableInfoByID L1
    pub async fn table_info_by_id(&self, id: i64) -> Option<Arc<TableInfo>> {
        let tbl = self.table_by_id(Ctx::background(), id).await;
        get_table_info(tbl.as_ref())
    }

    /// Checked variant of [`Self::table_info_by_id`] preserving Layer 3/4 `1105` errors.
    pub async fn table_info_by_id_checked(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        let tbl = self.table_by_id_checked(Ctx::background(), id).await?;
        Ok(get_table_info(tbl.as_ref()))
    }

    /// keepAlive prevents the "GC life time is shorter than transaction duration" error on
    /// infoschema v2. It works by collecting the min TS of the during infoschem v2 API
    /// calls, and reports the min TS to info.InfoSyncer.
    // go: infoschemaV2.keepAlive L1
    fn keep_alive(&self) {
        loop {
            let v = self.data.recent_min_ts.load(Ordering::SeqCst);
            if v <= self.ts {
                break;
            }
            if self
                .data
                .recent_min_ts
                .compare_exchange(v, self.ts, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break;
            }
        }
    }

    /// The meta reader of a v2 lookup at the InfoSchema's timestamp.
    // go-part: infoschemaV2.SchemaTableInfos
    fn snapshot_reader(&self) -> Mutator {
        let r = self
            .r
            .as_ref()
            .expect("infoschema v2 needs an autoid.Requirement to read meta");
        let snapshot = r.store().get_snapshot(new_version(self.ts));
        snapshot.set_option(Priority, Box::new(PriorityHigh));
        // Using the KV timeout read feature to address the issue of potential DDL lease expiration when
        // the meta region leader is slow. Keep 3000ms for full DB table scans.
        snapshot.set_option(TiKVClientReadTimeout, Box::new(3000u64)); // 3000ms.
        meta::new_reader(snapshot).with_strict_meta_decode(true)
    }

    /// SchemaTableInfos implements MetaOnlyInfoSchema. `None` for Go's nil slice.
    // go: infoschemaV2.SchemaTableInfos L1 [M-GOCTX]
    pub async fn schema_table_infos(
        &self,
        _ctx: Ctx,
        schema: &CIStr,
    ) -> Result<Option<Vec<Arc<TableInfo>>>, Error> {
        if is_special_db(&schema.l) {
            if let Some(sch_tbls) = self.data.specials.read().get(&schema.l) {
                let tables: Vec<TableRef> = sch_tbls.tables.values().cloned().collect();
                return Ok(get_table_info_list(Some(&tables)));
            }
            return Ok(None); // something wrong?
        }

        if self.r.is_none() {
            // In-memory mock InfoSchemaV2 without an `autoid.Requirement` (test substitute for
            // Go's v1 `MockInfoSchemaWithSchemaVer`).
            let Some(simple) = self.schema_simple_table_infos(schema) else {
                return Ok(None);
            };
            let mut out = Vec::with_capacity(simple.len());
            for item in simple {
                match self.table_by_id_checked(_ctx.clone(), item.id).await {
                    Ok(Some(tbl)) => out.push(Arc::clone(tbl.meta())),
                    Ok(None) => {}
                    Err(err) if is_incompatible_metadata(&err) => {
                        if tidb_base::incompatible_metadata::is_core_systable(
                            &schema.o,
                            &item.name.o,
                        ) {
                            return Err(err);
                        }
                    }
                    Err(err) => return Err(err),
                }
            }
            return Ok(Some(out));
        }

        self.keep_alive();
        loop {
            let Some(db_info) = self.schema_by_name(schema) else {
                return Ok(None);
            };
            let m = self.snapshot_reader();
            match m
                .scan_db_tables_strict(db_info.id, &db_info.name.o, true)
                .await
            {
                Ok(scan) => {
                    for inc in scan.incompatible {
                        let version = inc.table_info.version;
                        let detail = bare_detail(&inc.error);
                        if tidb_base::incompatible_metadata::is_core_systable(
                            &db_info.name.o,
                            &inc.table_name.o,
                        ) {
                            log_incompatible_table_once(
                                "systable",
                                &db_info.name.o,
                                &inc.table_name.o,
                                inc.table_id,
                                version,
                                &detail,
                            );
                            return Err(
                                tidb_base::incompatible_metadata::incompatible_systable_err(
                                    &db_info.name.o,
                                    &inc.table_name.o,
                                    (version > MAX_SUPPORTED_TABLE_INFO_VERSION).then_some(version),
                                    &detail,
                                ),
                            );
                        }
                        let _ = self.data.record_incompatible_table(IncompatibleTableEntry {
                            table_id: inc.table_id,
                            db_name: db_info.name.o.clone(),
                            table_name: inc.table_name.o.clone(),
                            version,
                            error: detail,
                        });
                    }
                    return Ok(Some(
                        scan.extra_checked_tables
                            .into_iter()
                            .map(Arc::new)
                            .collect(),
                    ));
                }
                Err(err) => {
                    if ErrDBNotExists.equal(&err) {
                        return Ok(None);
                    }
                    // Flashback statement could cause such kind of error.
                    // In theory that error should be handled in the lower layer, like client-go.
                    // But it's not done, so we retry here.
                    if String::from_utf8_lossy(&err.error()).contains("in flashback progress") {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }
    }

    /// SchemaSimpleTableInfos implements MetaOnlyInfoSchema. `None` for Go's nil slice.
    // go: infoschemaV2.SchemaSimpleTableInfos L1
    pub fn schema_simple_table_infos(&self, schema: &CIStr) -> Option<Vec<TableNameInfo>> {
        if is_special_db(&schema.l) {
            if let Some(sch_tbls) = self.data.specials.read().get(&schema.l) {
                let mut ret = Vec::with_capacity(sch_tbls.tables.len());
                for tbl in sch_tbls.tables.values() {
                    ret.push(TableNameInfo {
                        id: tbl.meta().id,
                        name: tbl.meta().name.clone(),
                    });
                }
                return Some(ret);
            }
            return None; // something wrong?
        }

        // Direct single-DB reverse walk over generational `BaseIndex` + sharded `DeltaIndex`
        // (rs-native-opt S6b, zero-lock when this DB's shard has no delta >= floor_ver).
        let ver = self.schema_meta_version();
        let incompat = self.data.incompatible_filter_snapshot();
        self.data
            .index
            .load()
            .simple_table_infos_for_db(ver, &schema.l, |item| {
                !incompat.as_ref().is_some_and(|filter| {
                    filter.contains(item.table_id, &item.db.name.l, item.table_name_l.as_ref())
                })
            })
    }

    /// FindTableInfoByPartitionID implements InfoSchema.FindTableInfoByPartitionID
    // go: infoschemaV2.FindTableInfoByPartitionID L1
    pub async fn find_table_info_by_partition_id(
        &self,
        partition_id: i64,
    ) -> (
        Option<Arc<TableInfo>>,
        Option<Arc<DBInfo>>,
        Option<PartitionDefinition>,
    ) {
        let (tbl, db, part_def) = self.find_table_by_partition_id(partition_id).await;
        (get_table_info(tbl.as_ref()), db, part_def)
    }

    /// Checked variant of [`Self::find_table_info_by_partition_id`] preserving Layer 3/4 `1105` errors.
    pub async fn find_table_info_by_partition_id_checked(
        &self,
        partition_id: i64,
    ) -> Result<
        (
            Option<Arc<TableInfo>>,
            Option<Arc<DBInfo>>,
            Option<PartitionDefinition>,
        ),
        Error,
    > {
        let (tbl, db, part_def) = self
            .find_table_by_partition_id_checked(partition_id)
            .await?;
        Ok((get_table_info(tbl.as_ref()), db, part_def))
    }

    // go: infoschemaV2.SchemaByName L1
    pub fn schema_by_name(&self, schema: &CIStr) -> Option<Arc<DBInfo>> {
        if is_special_db(&schema.l) {
            return self
                .data
                .specials
                .read()
                .get(&schema.l)
                .map(|s| Arc::clone(&s.db_info));
        }

        let ver = self.schema_meta_version();
        let slot_idx = hot_schema_name_slot_idx(&schema.l);
        let cur_epoch = self.data.mutation_epoch();
        {
            let guard = self.hot.by_schema[slot_idx].load();
            if let Some(slot) = guard.as_deref()
                && slot.bound_ver == ver
                && slot.data_epoch == cur_epoch
                && slot.db_l.as_ref() == schema.l.as_str()
            {
                return Some(Arc::clone(&slot.db_info));
            }
        }

        let epoch_before = self.data.mutation_epoch();
        let mut val = None;
        let bt = self.data.schema_map.read();
        for item in bt
            .range(..=(schema.l.clone(), i64::MAX))
            .rev()
            .map(|(_, v)| v)
        {
            if item.name() != schema.l {
                break;
            }
            if item.schema_version <= ver {
                if !item.tomb {
                    // If the item is a tomb record, the database is dropped.
                    val = Some(Arc::clone(&item.db_info));
                }
                break;
            }
        }
        drop(bt);
        if let Some(ref db_info) = val
            && self.data.mutation_epoch() == epoch_before
        {
            self.hot.by_schema[slot_idx].store(Some(Arc::new(HotSchemaSlot {
                bound_ver: ver,
                data_epoch: epoch_before,
                db_l: Arc::from(db_info.name.l.as_str()),
                db_info: Arc::clone(db_info),
            })));
        }
        val
    }

    // go: infoschemaV2.allSchemas L1 [M-MAPORDER]
    fn all_schemas_visit(&self, mut visit: impl FnMut(&Arc<DBInfo>)) {
        {
            let bt = self.data.schema_map.read();
            let mut last: Option<&Arc<DBInfo>> = None;
            for item in bt.values().rev() {
                if item.schema_version > self.schema_meta_version() {
                    // Skip the versions that we are not looking for.
                    continue;
                }

                // Dedup the same db record of different versions.
                if last.is_some_and(|l| l.name == item.db_info.name) {
                    continue;
                }
                last = Some(&item.db_info);

                if !item.tomb {
                    visit(&item.db_info);
                }
            }
        }
        for sc in self.data.specials.read().values() {
            visit(&sc.db_info);
        }
    }

    // go: infoschemaV2.AllSchemas L1
    pub fn all_schemas(&self) -> Vec<Arc<DBInfo>> {
        let mut schemas = Vec::new();
        self.all_schemas_visit(|di| schemas.push(Arc::clone(di)));
        schemas
    }

    // go: infoschemaV2.AllSchemaNames L1
    pub fn all_schema_names(&self) -> Vec<CIStr> {
        let mut rs = Vec::with_capacity(self.data.schema_map.read().len());
        self.all_schemas_visit(|di| rs.push(di.name.clone()));
        rs
    }

    // go: infoschemaV2.SchemaExists L1
    pub fn schema_exists(&self, schema: &CIStr) -> bool {
        self.schema_by_name(schema).is_some()
    }

    // go: infoschemaV2.searchPartitionItemByPartitionID L1
    fn search_partition_item_by_partition_id(&self, partition_id: i64) -> (PartitionItem, bool) {
        let mut pi = PartitionItem {
            partition_id: 0,
            schema_version: 0,
            table_id: 0,
            tomb: false,
        };
        let mut ok = false;
        let bt = self.data.pid2tid.read();
        for item in bt.range(..=(partition_id, i64::MAX)).rev().map(|(_, v)| v) {
            if item.partition_id != partition_id {
                break;
            }
            if item.schema_version > self.schema_meta_version() {
                // Skip the record.
                continue;
            }
            if item.schema_version <= self.schema_meta_version() {
                pi = *item;
                ok = !item.tomb;
                break;
            }
        }
        (pi, ok)
    }

    /// TableItemByPartitionID implements InfoSchema.TableItemByPartitionID.
    /// It returns the lightweight meta info, no worries about access the storage.
    // go: infoschemaV2.TableItemByPartitionID L1
    pub fn table_item_by_partition_id(&self, partition_id: i64) -> Option<TableItemOut> {
        let (pi, ok) = self.search_partition_item_by_partition_id(partition_id);
        if !ok {
            return None;
        }
        self.table_item_by_id(pi.table_id)
    }

    /// TableIDByPartitionID implements InfoSchema.TableIDByPartitionID.
    // go: infoschemaV2.TableIDByPartitionID L1
    pub fn table_id_by_partition_id(&self, partition_id: i64) -> Option<i64> {
        let (pi, ok) = self.search_partition_item_by_partition_id(partition_id);
        if !ok {
            return None;
        }
        Some(pi.table_id)
    }

    // go: infoschemaV2.FindTableByPartitionID L1
    pub async fn find_table_by_partition_id(
        &self,
        partition_id: i64,
    ) -> (
        Option<TableRef>,
        Option<Arc<DBInfo>>,
        Option<PartitionDefinition>,
    ) {
        self.find_table_by_partition_id_checked(partition_id)
            .await
            .unwrap_or((None, None, None))
    }

    /// Checked variant of [`Self::find_table_by_partition_id`] preserving Layer 3/4 `1105` errors.
    pub async fn find_table_by_partition_id_checked(
        &self,
        partition_id: i64,
    ) -> Result<
        (
            Option<TableRef>,
            Option<Arc<DBInfo>>,
            Option<PartitionDefinition>,
        ),
        Error,
    > {
        let (pi, ok) = self.search_partition_item_by_partition_id(partition_id);
        if !ok {
            return Ok((None, None, None));
        }

        let Some(tbl) = self
            .table_by_id_checked(Ctx::background(), pi.table_id)
            .await?
        else {
            // something wrong?
            return Ok((None, None, None));
        };

        let db_id = tbl.meta().dbid;
        let Some(db_info) = self.schema_by_id(db_id) else {
            // something wrong?
            return Ok((None, None, None));
        };

        // Go dereferences GetPartitionInfo() without a nil check: a table that is not
        // partitioned (any more) panics.
        let part_info = tbl.meta().get_partition_info().unwrap_or_else(|| {
            panic!("runtime error: invalid memory address or nil pointer dereference")
        });
        let mut def = None;
        for pdef in part_info.definitions.iter().flatten() {
            if pdef.id == partition_id {
                def = Some(pdef.clone());
                break;
            }
        }

        Ok((Some(tbl), Some(db_info), def))
    }

    // go: infoschemaV2.TableExists L1
    pub async fn table_exists(&self, schema: &CIStr, table: &CIStr) -> bool {
        self.table_by_name(Ctx::background(), schema, table)
            .await
            .is_ok()
    }

    /// Checked variant of [`Self::table_exists`]: returns `Ok(false)` ONLY on genuine
    /// `ErrTableNotExists`, propagating incompatible metadata (`1105`) and transient storage
    /// errors so security-sensitive callers fail closed instead of treating errors as absence.
    pub async fn table_exists_checked(&self, schema: &CIStr, table: &CIStr) -> Result<bool, Error> {
        match self.table_by_name(Ctx::background(), schema, table).await {
            Ok(_) => Ok(true),
            Err(err) if ErrTableNotExists.equal(&err) => Ok(false),
            Err(err) => Err(err),
        }
    }

    // go: infoschemaV2.SchemaByID L1 [M-MAPORDER]
    pub fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        if autoid::is_mem_schema_id(id) {
            return self
                .data
                .specials
                .read()
                .values()
                .find(|tmp| tmp.db_info.id == id)
                .map(|st| Arc::clone(&st.db_info));
        }
        let mut ok = false;
        let mut name = CIStr::default();
        {
            let bt = self.data.schema_id2_name.read();
            for item in bt.range(..=(id, i64::MAX)).rev().map(|(_, v)| v) {
                if item.id != id {
                    ok = false;
                    break;
                }
                if item.schema_version <= self.schema_meta_version() {
                    if !item.tomb {
                        // If the item is a tomb record, the database is dropped.
                        ok = true;
                        name = item.name.clone();
                    }
                    break;
                }
            }
        }
        if !ok {
            return None;
        }
        self.schema_by_name(&name)
    }

    /// GetTableReferredForeignKeys implements InfoSchema.GetTableReferredForeignKeys
    // go: infoschemaV2.GetTableReferredForeignKeys L1
    pub fn get_table_referred_foreign_keys(
        &self,
        schema: &str,
        table: &str,
    ) -> Vec<Arc<ReferredFKInfo>> {
        self.keep_alive();
        self.data
            .get_table_referred_foreign_keys(schema, table, self.schema_meta_version())
    }

    /// Go's failpoint `mockLoadTableInfoError` is not ported.
    // go: infoschemaV2.loadTableInfo L1 [M-GOCTX]
    async fn load_table_info(
        &self,
        ctx: Ctx,
        tbl_id: i64,
        db_id: i64,
        ts: u64,
        schema_version: i64,
        name_hints: Option<(String, String)>,
    ) -> Result<TableRef, Error> {
        let _trace_region = tidb_execdetails::tracing::util::start_region(
            ctx.trace_span.as_ref(),
            "infoschema.loadTableInfo",
        );
        // Try to avoid repeated concurrency loading. Key includes `Data` pointer so isolated
        // test instances never share L3/L4 rejection state via the process global singleflight.
        let data_ptr = Arc::as_ptr(&self.data) as usize;
        let key = format!("{data_ptr:x}-{db_id}-{tbl_id}-{schema_version}");
        let r = self.r.clone();
        let factory = self.factory.clone();
        let data = Arc::clone(&self.data);
        let fut = {
            let mut sf = LOAD_TABLE_SF.lock();
            sf.entry(key.clone())
                .or_insert_with(|| {
                    load_table_info_once(r, factory, data, tbl_id, db_id, ts, name_hints)
                        .boxed()
                        .shared()
                })
                .clone()
        };
        // The guard removes the entry once the load has finished, or when its last waiter
        // is dropped before that (the load is cancelled with it).
        let guard = LoadTableSfGuard { key, fut };
        let res = guard.fut.clone().await;
        drop(guard);

        match res? {
            Some(t) => Ok(t),
            None => Err(ErrTableNotExists.fast_gen_by_args(vec![
                Arg::from(format!("(Schema ID {db_id})")),
                Arg::from(format!("(Table ID {tbl_id})")),
            ])),
        }
    }
}

/// Removes a `loadTableSF` entry when a waiter leaves: always once the load is done (Go:
/// `Do` deletes the key after the function returns), and when the last waiter is dropped
/// before that (Go's goroutine would finish the load alone; here the load is cancelled with
/// its last waiter, so a later call starts a new one instead of joining a dead future).
struct LoadTableSfGuard {
    key: String,
    fut: Shared<BoxFuture<'static, LoadResult>>,
}

impl Drop for LoadTableSfGuard {
    // glue: singleflight.Group's key removal under cancellation (M-GOCTX)
    fn drop(&mut self) {
        let mut sf = LOAD_TABLE_SF.lock();
        let ours = sf.get(&self.key).is_some_and(|f| f.ptr_eq(&self.fut));
        // The map holds one clone, this guard another: 2 means no other waiter.
        let last = self.fut.strong_count().is_none_or(|n| n <= 2);
        if ours && (self.fut.peek().is_some() || last) {
            sf.remove(&self.key);
        }
    }
}

/// The function `loadTableSF.Do` runs.
// go-part: infoschemaV2.loadTableInfo
async fn load_table_info_once(
    r: Option<Arc<dyn Requirement>>,
    factory: Option<Factory>,
    data: Arc<Data>,
    tbl_id: i64,
    db_id: i64,
    ts: u64,
    name_hints: Option<(String, String)>,
) -> LoadResult {
    let r = r.expect("infoschema v2 needs an autoid.Requirement to read meta");
    let (db_hint, tbl_hint) = name_hints.unwrap_or_else(|| {
        (
            format!("(Schema ID {db_id})"),
            format!("(Table ID {tbl_id})"),
        )
    });
    let mut transient_retry = 0usize;
    const TRANSIENT_BACKOFFS_MS: [u64; 3] = [200, 500, 1000];
    loop {
        let snapshot = r.store().get_snapshot(new_version(ts));
        snapshot.set_option(Priority, Box::new(PriorityHigh));
        // Short 1s per-try timeout for single-table meta backfill; fast retries recover within lease.
        snapshot.set_option(TiKVClientReadTimeout, Box::new(1000u64));
        let m = meta::new_reader(snapshot).with_strict_meta_decode(true);

        let (tbl_info, err) = m.get_table(db_id, tbl_id).await;
        if let Err(err) = err {
            // Flashback statement could cause such kind of error.
            // In theory that error should be handled in the lower layer, like client-go.
            // But it's not done, so we retry here.
            if String::from_utf8_lossy(&err.error()).contains("in flashback progress") {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            if tidb_base::incompatible_metadata::is_strict_json_metadata_error(&err) {
                let version = tbl_info.as_ref().map_or(0, |t| t.version);
                let actual_tbl = tbl_info
                    .as_ref()
                    .filter(|t| !t.name.o.is_empty())
                    .map_or_else(|| tbl_hint.clone(), |t| t.name.o.clone());
                let detail = bare_detail(&err);
                if tidb_base::incompatible_metadata::is_core_systable(&db_hint, &actual_tbl) {
                    log_incompatible_table_once(
                        "systable",
                        &db_hint,
                        &actual_tbl,
                        tbl_id,
                        version,
                        &detail,
                    );
                    return Err(tidb_base::incompatible_metadata::incompatible_systable_err(
                        &db_hint,
                        &actual_tbl,
                        (version > MAX_SUPPORTED_TABLE_INFO_VERSION).then_some(version),
                        &detail,
                    ));
                }
                return Err(data.record_incompatible_table(IncompatibleTableEntry {
                    table_id: tbl_id,
                    db_name: db_hint,
                    table_name: actual_tbl,
                    version,
                    error: detail,
                }));
            }
            let non_retryable = is_incompatible_metadata(&err)
                || ErrDBNotExists.equal(&err)
                || ErrTableNotExists.equal(&err)
                || tidb_base::blocked::blocked_by(&err).is_some()
                || u16::try_from(err.code()).ok() == Some(tidb_base::errno::ErrGCTooEarly);
            if !non_retryable && transient_retry < TRANSIENT_BACKOFFS_MS.len() {
                let delay = Duration::from_millis(TRANSIENT_BACKOFFS_MS[transient_retry]);
                transient_retry += 1;
                tokio::time::sleep(delay).await;
                continue;
            }

            return Err(err);
        }

        // table removed.
        let Some(mut tbl_info) = tbl_info else {
            return Err(ErrTableNotExists.fast_gen_by_args(vec![
                Arg::from(format!("(Schema ID {db_id})")),
                Arg::from(format!("(Table ID {tbl_id})")),
            ]));
        };

        if tbl_info.version > tidb_model::TableInfoVersion5 {
            let actual_tbl = if tbl_info.name.o.is_empty() {
                tbl_hint.clone()
            } else {
                tbl_info.name.o.clone()
            };
            if tidb_base::incompatible_metadata::is_core_systable(&db_hint, &actual_tbl) {
                log_incompatible_table_once(
                    "systable",
                    &db_hint,
                    &actual_tbl,
                    tbl_id,
                    tbl_info.version,
                    "",
                );
                return Err(tidb_base::incompatible_metadata::incompatible_systable_err(
                    &db_hint,
                    &actual_tbl,
                    Some(tbl_info.version),
                    "",
                ));
            }
            return Err(data.record_incompatible_table(IncompatibleTableEntry {
                table_id: tbl_id,
                db_name: db_hint,
                table_name: actual_tbl,
                version: tbl_info.version,
                error: String::new(),
            }));
        }

        convert_charset_collate_to_lower_case_if_need(&mut tbl_info);
        convert_old_version_utf8_to_utf8mb4_if_need(&mut tbl_info);
        let allocs = autoid::new_allocators_from_tbl_info(Some(&r), db_id, &tbl_info);
        let ret = table_from_meta(allocs, factory.as_ref(), Arc::new(tbl_info))?;
        return Ok(Some(ret));
    }
}

/// A `model.CIStr` argument (its `String()` is `O`).
// glue: Go fmt argument of type model.CIStr
pub(crate) fn cistr_arg(s: &CIStr) -> Arg {
    Arg::Stringer(s.o.clone().into_bytes(), "model.CIStr")
}

/// IsV2 tells whether an InfoSchema is v2 or not. tidb-rs has only v2.
// go: IsV2 L2 (only v2 exists: always true)
pub fn is_v2(is: &InfoSchemaV2) -> (bool, &InfoSchemaV2) {
    (true, is)
}

// go: applyTableUpdate L1
pub(crate) async fn apply_table_update(
    b: &mut Builder,
    m: &Mutator,
    diff: &SchemaDiff,
) -> Result<Vec<i64>, Error> {
    b.apply_table_update_v2(m, diff).await
}

// go: applyCreateSchema L1
pub(crate) async fn apply_create_schema(
    b: &mut Builder,
    m: &Mutator,
    diff: &SchemaDiff,
) -> Result<(), Error> {
    b.apply_create_schema(m, diff).await
}

// go: applyDropSchema L1
pub(crate) async fn apply_drop_schema(b: &mut Builder, diff: &SchemaDiff) -> Vec<i64> {
    b.apply_drop_schema_v2(diff).await
}

// go: applyRecoverSchema L1
pub(crate) async fn apply_recover_schema(
    b: &mut Builder,
    m: &Mutator,
    diff: &SchemaDiff,
) -> Result<Vec<i64>, Error> {
    if diff.read_table_from_meta {
        // recover tables under the database and set them to diff.AffectedOpts
        let tables = if let Some(store) = &b.store {
            let s = store.get_snapshot(MaxVersion);
            let recover_meta = meta::new_reader(s);
            recover_meta.list_simple_tables(diff.schema_id).await?
        } else {
            m.list_simple_tables(diff.schema_id).await?
        };
        let mut local_diff = diff.clone();
        local_diff.affected_opts = Some(
            tables
                .into_iter()
                .map(|t| AffectedOption {
                    schema_id: diff.schema_id,
                    old_schema_id: diff.schema_id,
                    table_id: t.id,
                    old_table_id: t.id,
                })
                .collect(),
        );
        return b.apply_recover_schema_v2(m, &local_diff).await;
    }

    b.apply_recover_schema_v2(m, diff).await
}

impl Builder {
    // go: Builder.applyRecoverSchemaV2 L1
    async fn apply_recover_schema_v2(
        &mut self,
        m: &Mutator,
        diff: &SchemaDiff,
    ) -> Result<Vec<i64>, Error> {
        if let Some(di) = self.is.schema_by_id(diff.schema_id) {
            return Err(ErrDatabaseExists
                .gen_with_stack_by_args(vec![Arg::from(format!("(Schema ID {})", di.id))]));
        }
        let (di, err) = m.get_database(diff.schema_id).await;
        err?;
        // Go passes a nil *DBInfo on to addDB, which dereferences it.
        let di = di.unwrap_or_else(|| {
            panic!("runtime error: invalid memory address or nil pointer dereference")
        });
        self.info_data.add_db(diff.version, di);
        apply_create_tables(self, m, diff).await
    }
}

// go: applyModifySchemaCharsetAndCollate L1
pub(crate) async fn apply_modify_schema_charset_and_collate(
    b: &mut Builder,
    m: &Mutator,
    diff: &SchemaDiff,
) -> Result<(), Error> {
    b.apply_modify_schema_charset_and_collate_v2(m, diff).await
}

// go: applyModifySchemaDefaultPlacement L1
pub(crate) async fn apply_modify_schema_default_placement(
    b: &mut Builder,
    m: &Mutator,
    diff: &SchemaDiff,
) -> Result<(), Error> {
    b.apply_modify_schema_default_placement_v2(m, diff).await
}

// go: applyDropTable L1
pub(crate) async fn apply_drop_table(
    b: &mut Builder,
    diff: &SchemaDiff,
    db_info: &DBInfo,
    table_id: i64,
    affected: Vec<i64>,
) -> Vec<i64> {
    b.apply_drop_table_v2(diff, db_info, table_id, affected)
        .await
}

// go: applyCreateTables L1
pub(crate) async fn apply_create_tables(
    b: &mut Builder,
    m: &Mutator,
    diff: &SchemaDiff,
) -> Result<Vec<i64>, Error> {
    b.apply_create_tables(m, diff).await
}

// go: updateInfoSchemaBundles L1
pub(crate) async fn update_info_schema_bundles(b: &mut Builder) {
    let is = b.is.clone();
    let misc = Arc::make_mut(&mut b.is.misc);
    b.bundle.update_info_schema_bundles_v2(&is, misc).await;
}

// go: oldSchemaInfo L1
pub(crate) fn old_schema_info(b: &Builder, diff: &SchemaDiff) -> Option<Arc<DBInfo>> {
    b.is.schema_by_id(diff.old_schema_id)
}

/// allocByID returns the Allocators of a table.
// go: allocByID L1
pub(crate) async fn alloc_by_id(b: &Builder, id: i64) -> (autoid::Allocators, bool) {
    match b.is.table_by_id(Ctx::background(), id).await {
        Some(tbl) => (tbl.allocators(), true),
        None => (autoid::Allocators::default(), false),
    }
}

impl Builder {
    // TODO: more UT to check the correctness.
    // go: Builder.applyTableUpdateV2 L1
    pub(crate) async fn apply_table_update_v2(
        &mut self,
        m: &Mutator,
        diff: &SchemaDiff,
    ) -> Result<Vec<i64>, Error> {
        let Some(old_db_info) = self.is.schema_by_id(diff.schema_id) else {
            return Err(
                ErrDatabaseNotExists.gen_with_stack_by_args(vec![Arg::from(format!(
                    "(Schema ID {})",
                    diff.schema_id
                ))]),
            );
        };

        let (old_table_id, new_table_id) = self.get_table_ids(m, diff).await?;
        self.update_bundle_for_table_update(diff, new_table_id, old_table_id);

        let (mut tbl_ids, allocs) =
            drop_table_for_update(self, new_table_id, old_table_id, &old_db_info, diff).await?;

        if table_id_is_valid(new_table_id) {
            // All types except DropTableOrView.
            tbl_ids = apply_create_table(
                self,
                m,
                &old_db_info,
                new_table_id,
                allocs,
                diff.type_,
                tbl_ids,
                diff.version,
            )
            .await?;
        }
        Ok(tbl_ids)
    }

    // go: Builder.applyDropSchemaV2 L1
    pub(crate) async fn apply_drop_schema_v2(&mut self, diff: &SchemaDiff) -> Vec<i64> {
        let Some(di) = self.is.schema_by_id(diff.schema_id) else {
            return Vec::new();
        };
        // Collect raw table IDs from the index BEFORE clearing incompatible markers so tables that
        // were isolated as incompatible still receive drop tombstones.
        let raw_table_ids: Vec<i64> = {
            let ver = self.is.schema_meta_version();
            let mut ids = Vec::new();
            self.is
                .data
                .index
                .load()
                .visit_db_reverse(ver, &di.name.l, |item| {
                    ids.push(item.table_id);
                });
            ids
        };
        self.info_data.clear_incompatible_schema(&di.name.l);

        let mut table_ids = Vec::with_capacity(di.deprecated.tables.as_ref().map_or(0, Vec::len));
        let tables = match self
            .is
            .schema_table_infos(Ctx::background(), &di.name)
            .await
        {
            Ok(t) => t,
            Err(err) => {
                terror::log(Some(&err));
                None
            }
        };
        for tbl in tables.iter().flatten() {
            table_ids = append_affected_ids(table_ids, tbl);
        }
        for id in raw_table_ids {
            if !table_ids.contains(&id) {
                table_ids.push(id);
            }
        }

        for &id in &table_ids {
            let misc = Arc::make_mut(&mut self.is.misc);
            self.bundle.delete_bundle(misc, id);
            self.apply_drop_table_v2(diff, &di, id, Vec::new()).await;
        }
        self.info_data.delete_db(di, diff.version);
        table_ids
    }

    /// Go returns nil when the table is not found (not `affected`).
    // go: Builder.applyDropTableV2 L1
    pub(crate) async fn apply_drop_table_v2(
        &mut self,
        diff: &SchemaDiff,
        db_info: &DBInfo,
        table_id: i64,
        mut affected: Vec<i64>,
    ) -> Vec<i64> {
        // Clear any Layer 3 incompatible table isolation marker on drop.
        self.info_data.clear_incompatible_table(table_id);

        // Remove the table in temporaryTables
        if let Some(ids) = &mut Arc::make_mut(&mut self.is.misc).temporary_table_ids {
            ids.remove(&table_id);
        }

        let raw_item = self.is.table_item_by_id(table_id);
        let table = match self
            .is
            .table_by_id_checked(Ctx::background(), table_id)
            .await
        {
            Ok(Some(table)) => table,
            Ok(None) => return Vec::new(),
            Err(err) => {
                tidb_base::log_warn!(
                    "dropping incompatible table via raw index fallback",
                    "db" => &db_info.name.o,
                    "tableID" => table_id,
                    "error" => &err,
                );
                // Re-clear marker in case `load_table_info_once` re-recorded it during drop.
                self.info_data.clear_incompatible_table(table_id);
                if let Some(item) = raw_item {
                    self.info_data.remove(TableItem {
                        db_name: db_info.name.clone(),
                        db_id: db_info.id,
                        table_name: item.table_name,
                        table_id,
                        schema_version: diff.version,
                        tomb: false,
                    });
                    affected.push(table_id);
                    return affected;
                }
                return Vec::new();
            }
        };
        let tbl_info = table.meta();

        // The old DBInfo still holds a reference to old table info, we need to remove it.
        // (Go also calls b.infoSchema.deleteReferredForeignKeys: the v1 map, empty under v2.)
        self.is
            .data
            .delete_referred_foreign_keys(&db_info.name, tbl_info, diff.version);

        if let Some(pi) = table.meta().get_partition_info() {
            for def in pi.definitions.iter().flatten() {
                let p = PartitionItem {
                    partition_id: def.id,
                    schema_version: diff.version,
                    table_id: table.meta().id,
                    tomb: true,
                };
                self.info_data.insert_pid2tid(p);
            }
        }

        self.info_data.remove(TableItem {
            db_name: db_info.name.clone(),
            db_id: db_info.id,
            table_name: tbl_info.name.clone(),
            table_id: tbl_info.id,
            schema_version: diff.version,
            tomb: false,
        });
        affected = append_affected_ids(affected, tbl_info);

        affected
    }

    /// Go writes the new charset into the `*DBInfo` it got from `SchemaByID`, which the
    /// older schema items share; [`Data::replace_shared_db_info`] gives the same lookups.
    /// A nil DBInfo panics as in Go.
    // go: Builder.applyModifySchemaCharsetAndCollateV2 L2 (Go mutates the shared *DBInfo; Rust replaces it in the items that share it)
    pub(crate) async fn apply_modify_schema_charset_and_collate_v2(
        &mut self,
        m: &Mutator,
        diff: &SchemaDiff,
    ) -> Result<(), Error> {
        let (di, err) = m.get_database(diff.schema_id).await;
        err?;
        let Some(di) = di else {
            // This should never happen.
            return Err(
                ErrDatabaseNotExists.gen_with_stack_by_args(vec![Arg::from(format!(
                    "(Schema ID {})",
                    diff.schema_id
                ))]),
            );
        };
        let old = self.is.schema_by_id(diff.schema_id).unwrap_or_else(|| {
            panic!("runtime error: invalid memory address or nil pointer dereference")
        });
        let mut new_db_info = old.copy();
        new_db_info.charset = di.charset.clone();
        new_db_info.collate = di.collate.clone();
        let new_db_info = Arc::new(new_db_info);
        self.info_data.replace_shared_db_info(&old, &new_db_info);
        self.info_data.delete_db(Arc::new(di), diff.version);
        self.info_data.add_db_arc(diff.version, new_db_info);
        Ok(())
    }

    // go: Builder.applyModifySchemaDefaultPlacementV2 L2 (Go mutates the shared *DBInfo; Rust replaces it in the items that share it)
    pub(crate) async fn apply_modify_schema_default_placement_v2(
        &mut self,
        m: &Mutator,
        diff: &SchemaDiff,
    ) -> Result<(), Error> {
        let (di, err) = m.get_database(diff.schema_id).await;
        err?;
        let Some(di) = di else {
            // This should never happen.
            return Err(
                ErrDatabaseNotExists.gen_with_stack_by_args(vec![Arg::from(format!(
                    "(Schema ID {})",
                    diff.schema_id
                ))]),
            );
        };
        let old = self.is.schema_by_id(diff.schema_id).unwrap_or_else(|| {
            panic!("runtime error: invalid memory address or nil pointer dereference")
        });
        let mut new_db_info = old.copy();
        new_db_info.placement_policy_ref = di.placement_policy_ref.clone();
        let new_db_info = Arc::new(new_db_info);
        self.info_data.replace_shared_db_info(&old, &new_db_info);
        self.info_data.delete_db(Arc::new(di), diff.version);
        self.info_data.add_db_arc(diff.version, new_db_info);
        Ok(())
    }
}

impl BundleInfoBuilder {
    // go: bundleInfoBuilder.updateInfoSchemaBundlesV2 L1 [M-MAPORDER]
    pub(crate) async fn update_info_schema_bundles_v2(
        &mut self,
        is: &InfoSchemaV2,
        misc: &mut InfoSchemaMisc,
    ) {
        if self.delta_update {
            self.complete_update_tables_v2(is);
            let ids: Vec<i64> = self.update_tables.keys().copied().collect();
            for tbl_id in ids {
                self.update_table_bundles(is, misc, tbl_id).await;
            }
            return;
        }

        // do full update bundles
        misc.rule_bundle_map = HashMap::new();
        let tmp =
            is.list_tables_with_special_attribute(infoschemacontext::placement_policy_attribute);
        for v in tmp {
            for tbl in &v.table_infos {
                self.update_table_bundles(is, misc, tbl.id).await;
            }
        }
    }

    // go: bundleInfoBuilder.completeUpdateTablesV2 L1
    fn complete_update_tables_v2(&mut self, is: &InfoSchemaV2) {
        if self.update_policies.is_empty() {
            return;
        }

        let dbs = is.list_tables_with_special_attribute(infoschemacontext::AllSpecialAttribute);
        for db in dbs {
            for tbl in &db.table_infos {
                let tbl_info = tbl;
                if let Some(r) = &tbl_info.placement_policy_ref
                    && self.update_policies.contains_key(&r.id)
                {
                    self.mark_table_bundle_should_update(tbl_info.id);
                }
            }
        }
    }
}

impl InfoSchemaV2 {
    // go: infoschemaV2.ListTablesWithSpecialAttribute L1
    pub fn list_tables_with_special_attribute(
        &self,
        filter: SpecialAttributeFilter,
    ) -> Vec<TableInfoResult> {
        let mut ret = Vec::with_capacity(10);
        let mut curr_db = String::new();
        let mut last_table_id = 0i64;
        let mut res = TableInfoResult::default();
        let bt = self.data.table_info_resident.read();
        for item in bt.values().rev() {
            if item.schema_version > self.schema_meta_version() {
                // Skip the versions that we are not looking for.
                continue;
            }
            // Dedup the same record of different versions.
            if last_table_id != 0 && last_table_id == item.table_id {
                continue;
            }
            last_table_id = item.table_id;

            if item.tomb {
                continue;
            }

            let table_info = item
                .table_info
                .as_ref()
                .expect("a resident item that is not a tomb has its table info");
            if !filter(table_info) {
                continue;
            }

            if curr_db.is_empty() {
                curr_db = item.db_name.l.clone();
                res = TableInfoResult {
                    db_name: item.db_name.clone(),
                    table_infos: Vec::new(),
                };
                res.table_infos.push(Arc::clone(table_info));
            } else if curr_db == item.db_name.l {
                res.table_infos.push(Arc::clone(table_info));
            } else {
                ret.push(std::mem::take(&mut res));
                res = TableInfoResult {
                    db_name: item.db_name.clone(),
                    table_infos: Vec::new(),
                };
                res.table_infos.push(Arc::clone(table_info));
            }
        }
        if !res.table_infos.is_empty() {
            ret.push(res);
        }
        ret
    }
}

/// WithRefillOption controls the infoschema v2 cache refill operation.
/// By default, TableByID does not refill schema cache, and TableByName does.
/// The behavior can be changed by providing the context.Context.
// go: WithRefillOption L1 [M-GOCTX]
pub fn with_refill_option(mut ctx: Ctx, refill: bool) -> Ctx {
    ctx.refill = Some(refill);
    ctx
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    //! go-file: pkg/infoschema/infoschema_v2_test.go (the tests on `Data` alone)
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::index_v2::VersionChain;
    use tidb_model::FKInfo;

    fn ci(s: &str) -> CIStr {
        CIStr::new(s)
    }

    fn rfk(cs: &str, ct: &str, cf: &str) -> ReferredFKInfo {
        ReferredFKInfo {
            cols: None,
            child_schema: ci(cs),
            child_table: ci(ct),
            child_fk_name: ci(cf),
        }
    }

    fn got(v: Vec<Arc<ReferredFKInfo>>) -> Vec<ReferredFKInfo> {
        v.iter().map(|r| (**r).clone()).collect()
    }

    fn fk(name: &str, ref_schema: &str, ref_table: &str) -> FKInfo {
        FKInfo {
            name: ci(name),
            ref_schema: ci(ref_schema),
            ref_table: ci(ref_table),
            version: FKVersion1,
            ..Default::default()
        }
    }

    /// Go's `NewData` installs `sieveStatusHookImpl` on the table cache
    /// (infoschema_v2.go:229): a lookup of an absent table counts in
    /// `tidb_domain_infoschema_v2_cache{type="miss"}`.
    #[test]
    fn table_cache_reports_to_the_infoschema_v2_cache_metrics() {
        let misses = || {
            let series = r#"tidb_domain_infoschema_v2_cache{type="miss"} "#;
            tidb_metrics::gather_text()
                .lines()
                .find_map(|l| l.strip_prefix(series))
                .map(|v| v.parse::<u64>().unwrap())
                .expect("the table cache's metrics hook created the series")
        };
        let data = new_data();
        let before = misses();
        let absent = TableCacheKey {
            table_id: -1,
            schema_version: -1,
        };
        assert!(data.table_cache.get(&absent).is_none());
        // Other tests use their own caches concurrently: the series can only grow.
        assert!(misses() > before);
    }

    #[test]
    fn test_referred_foreign_keys() {
        let data = new_data();

        // schema1.table1 with two FKs
        let tbl1 = TableInfo {
            name: ci("table1"),
            foreign_keys: Some(vec![fk("fk1", "db1", "table1"), fk("fk2", "db1", "table1")]),
            ..Default::default()
        };
        data.add_referred_foreign_keys(&ci("db1"), &tbl1, 1);
        let expected1 = vec![rfk("db1", "table1", "fk1"), rfk("db1", "table1", "fk2")];
        assert_eq!(
            got(data.get_table_referred_foreign_keys("db1", "table1", 1)),
            expected1
        );

        // schema1.table2 has none
        assert!(
            data.get_table_referred_foreign_keys("db1", "table2", 1)
                .is_empty()
        );

        // schema2.tableA with one FK
        let tbl_a = TableInfo {
            name: ci("tableA"),
            foreign_keys: Some(vec![fk("fkA", "db2", "tableA")]),
            ..Default::default()
        };
        data.add_referred_foreign_keys(&ci("db2"), &tbl_a, 2);
        let expected2 = vec![rfk("db2", "tableA", "fkA")];
        assert_eq!(
            got(data.get_table_referred_foreign_keys("db2", "tablea", 2)),
            expected2
        );

        // cross-schema/table lookups return empty
        assert!(
            data.get_table_referred_foreign_keys("db1", "tablea", 2)
                .is_empty()
        );
        assert!(
            data.get_table_referred_foreign_keys("db2", "table1", 2)
                .is_empty()
        );

        // delete all FKs for db1.table1
        data.delete_referred_foreign_keys(&ci("db1"), &tbl1, 3);
        assert!(
            data.get_table_referred_foreign_keys("db1", "table1", 3)
                .is_empty()
        );
        assert_eq!(
            got(data.get_table_referred_foreign_keys("db2", "tablea", 3)),
            expected2
        );

        // delete the FK for db2.tableA
        data.delete_referred_foreign_keys(&ci("db2"), &tbl_a, 4);
        assert!(
            data.get_table_referred_foreign_keys("db2", "tablea", 4)
                .is_empty()
        );

        // get with old version
        assert_eq!(
            got(data.get_table_referred_foreign_keys("db1", "table1", 2)),
            expected1
        );
        assert_eq!(
            got(data.get_table_referred_foreign_keys("db2", "tablea", 2)),
            expected2
        );
    }

    #[test]
    fn test_gc_old_fk_version() {
        let data = new_data();
        // helper to make items
        let mk = |db: &str, tbl: &str, ver: i64, tomb: bool| ReferredForeignKeyItem {
            db_name: db.to_owned(),
            table_name: tbl.to_owned(),
            schema_version: ver,
            tomb,
            referred_fk_info: vec![Arc::new(rfk("s", "t", "fk"))],
        };
        // prepare two groups: db1.table1.fkX and db2.table2.fkY
        let items = [
            mk("db1", "table1", 5, false),
            mk("db1", "table1", 4, true),
            mk("db1", "table1", 3, false),
            mk("db1", "table1", 2, true),
            mk("db1", "table1", 1, false),
            mk("db2", "table2", 1, false), // unaffected
        ];
        for it in items {
            btree_set(
                &data.referred_foreign_keys,
                referred_foreign_key_item_key(&it),
                it,
            );
        }
        assert_eq!(data.referred_foreign_keys.read().len(), 6);

        // GC entries older than version 4
        let deleted = data.gc_old_fk_version(4);
        assert_eq!(deleted, 3); // versions 3,2,1 for group1
        // kept version 5 & 4 for group1, and the single group2
        assert_eq!(data.referred_foreign_keys.read().len(), 3);

        // verify surviving versions
        let vers: Vec<i64> = data
            .referred_foreign_keys
            .read()
            .values()
            .map(|i| i.schema_version)
            .collect();
        assert_eq!(vers, [4, 5, 1]);

        // ensure getTableReferredForeignKeys respects GC boundary
        let g = data.get_table_referred_foreign_keys("db1", "table1", 5);
        assert_eq!(*g[0], rfk("s", "t", "fk"));
    }

    // ------------------------------------------------------------ singleflight guard

    use std::collections::HashMap;
    use std::future::Future;
    use std::task::{Context as TaskContext, Poll};

    use tidb_kv::Context as KvContext;
    use tidb_kv::key::Key;
    use tidb_kv::kv::{
        BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
        OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry,
    };
    use tidb_kv::version::Version;

    /// A snapshot whose reads never finish.
    struct PendingSnap;

    impl Getter for PendingSnap {
        fn get<'a>(
            &'a self,
            _: &'a KvContext,
            _: &'a Key,
            _: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            Box::pin(futures::future::pending())
        }
    }
    impl Retriever for PendingSnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            Box::pin(futures::future::pending())
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            Box::pin(futures::future::pending())
        }
    }
    impl BatchGetter for PendingSnap {
        fn batch_get<'a>(
            &'a self,
            _: &'a KvContext,
            _: &'a [Key],
            _: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            Box::pin(futures::future::pending())
        }
    }
    impl Snapshot for PendingSnap {
        fn set_option(&self, _: isize, _: OptionValue) {}
    }

    struct PendingStore;

    impl Storage for PendingStore {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            Arc::new(PendingSnap)
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            String::new()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            unimplemented!()
        }
        fn name(&self) -> String {
            String::new()
        }
        fn describe(&self) -> String {
            String::new()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

    struct PendingReq;

    impl Requirement for PendingReq {
        fn store(&self) -> Arc<dyn Storage> {
            Arc::new(PendingStore)
        }
    }

    fn poll_once<F: Future>(f: &mut std::pin::Pin<Box<F>>) -> Poll<F::Output> {
        let waker = futures::task::noop_waker();
        f.as_mut().poll(&mut TaskContext::from_waker(&waker))
    }

    /// A key's `loadTableSF` entry is removed when every waiter is dropped before the load
    /// finishes, so a later lookup starts a new load instead of joining a cancelled one.
    #[test]
    fn load_table_sf_entry_removed_when_waiters_cancelled() {
        let data = new_data();
        let db = DBInfo {
            id: 1_000_001,
            name: ci("sfdb"),
            ..Default::default()
        };
        data.add_db(1, db);
        // A name-only table (not in the cache): TableByID has to load it.
        data.add_name_only(TableItem {
            db_name: ci("sfdb"),
            db_id: 1_000_001,
            table_name: ci("sft"),
            table_id: 1_000_002,
            schema_version: 1,
            tomb: false,
        });
        let data_ptr = Arc::as_ptr(&data) as usize;
        let mut is = new_info_schema_v2(Some(Arc::new(PendingReq)), None, data);
        Arc::make_mut(&mut is.misc).schema_meta_version = 1;
        let key = format!("{data_ptr:x}-{}-{}-{}", 1_000_001, 1_000_002, 1);
        let has_key = || LOAD_TABLE_SF.lock().contains_key(&key);

        let mut a = Box::pin(is.table_by_id(Ctx::background(), 1_000_002));
        let mut b = Box::pin(is.table_by_id(Ctx::background(), 1_000_002));
        assert!(poll_once(&mut a).is_pending());
        assert!(poll_once(&mut b).is_pending());
        assert!(has_key());
        drop(a); // b still waits
        assert!(has_key());
        drop(b); // the last waiter
        assert!(!has_key());

        // A new lookup starts a new load.
        let mut c = Box::pin(is.table_by_id(Ctx::background(), 1_000_002));
        assert!(poll_once(&mut c).is_pending());
        assert!(has_key());
        drop(c);
        assert!(!has_key());
    }

    /// Deliberate deviation #195. Go's GC rule ("delete an item older than the cut if the
    /// previous, newer item is the same table") also deletes the item a reader **at** the
    /// cut needs when that newer item is above the cut: here Go deletes v3 and the reader at
    /// v5 no longer finds the table. tidb-rs keeps the newest item <= cut (v3) and deletes
    /// only what is older (v1); the same for the referred foreign keys.
    #[test]
    fn gc_keeps_the_item_a_reader_at_the_cut_needs() {
        let data = new_data();
        let item = |ver: i64| TableItem {
            db_name: ci("db"),
            db_id: 1,
            table_name: ci("t"),
            table_id: 10,
            schema_version: ver,
            tomb: false,
        };
        let tbl = crate::table::table_from_meta(
            crate::autoid::Allocators::default(),
            Arc::new(TableInfo {
                id: 10,
                name: ci("t"),
                // TableFromMeta rejects StateNone (D06.4).
                state: tidb_model::StatePublic,
                ..Default::default()
            }),
        )
        .unwrap();
        data.add(item(1), Arc::clone(&tbl)); // created at v1
        data.add(item(3), Arc::clone(&tbl)); // altered at v3
        data.add(item(8), tbl); // altered at v8
        let mut is5 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is5.misc).schema_meta_version = 5;
        assert!(is5.table_item_by_id(10).is_some());
        // The oldest version in use is 5 (the reader above): only v1 goes (Go: v1 and v3).
        assert_eq!(data.gc_old_version(5).0, 1);
        assert!(is5.table_item_by_id(10).is_some());
        let vers: Vec<i64> = {
            let state = data.index.load();
            let s = crate::index_v2::name_shard("db");
            state.delta.by_name_shards[s]
                .read()
                .values()
                .flat_map(|inner| inner.values())
                .flat_map(|chain| chain.as_slice().iter().map(|i| i.schema_version))
                .collect()
        };
        assert_eq!(vers, [3, 8]);

        // Referred foreign keys: v1, v3, v8 of db.p; cut 5 keeps v3 (Go deletes v1 and v3).
        let mk = |ver: i64| ReferredForeignKeyItem {
            db_name: "db".to_owned(),
            table_name: "p".to_owned(),
            schema_version: ver,
            tomb: false,
            referred_fk_info: vec![Arc::new(rfk("db", "t", &format!("fk{ver}")))],
        };
        for v in [1, 3, 8] {
            let it = mk(v);
            btree_set(
                &data.referred_foreign_keys,
                referred_foreign_key_item_key(&it),
                it,
            );
        }
        assert_eq!(data.gc_old_fk_version(5), 1);
        assert_eq!(
            got(data.get_table_referred_foreign_keys("db", "p", 5)),
            vec![rfk("db", "t", "fk3")]
        );
    }

    #[derive(Default)]
    struct RecordedSnapshotOptions {
        priority: Option<isize>,
        internal: Option<bool>,
        source_type: Option<String>,
        timeout_ms: Option<u64>,
    }

    struct RecordingSnap {
        recorded: Arc<Mutex<Vec<RecordedSnapshotOptions>>>,
        pairs: BTreeMap<Vec<u8>, Vec<u8>>,
        idx: usize,
    }

    impl Getter for RecordingSnap {
        fn get<'a>(
            &'a self,
            _: &'a KvContext,
            k: &'a Key,
            _: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            let res = match self.pairs.get(&k.0) {
                Some(v) => Ok(tidb_kv::kv::new_value_entry(v.clone(), 0)),
                None => Err(tidb_kv::error::ErrNotExist.clone()),
            };
            Box::pin(async move { res })
        }
    }

    struct RecordingIter {
        rows: Vec<(Key, Vec<u8>)>,
        pos: usize,
    }

    static RECORDING_EMPTY_KEY: Key = Key(Vec::new());

    impl KvIterator for RecordingIter {
        fn valid(&self) -> bool {
            self.pos < self.rows.len()
        }
        fn key(&self) -> &Key {
            self.rows
                .get(self.pos)
                .map_or(&RECORDING_EMPTY_KEY, |r| &r.0)
        }
        fn value(&self) -> &[u8] {
            self.rows.get(self.pos).map_or(&[], |r| &r.1)
        }
        fn next(&mut self) -> KvFuture<'_, ()> {
            self.pos += 1;
            Box::pin(async { Ok(()) })
        }
        fn close(&mut self) {}
    }

    impl Retriever for RecordingSnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            let rows: Vec<(Key, Vec<u8>)> = self
                .pairs
                .iter()
                .filter(|(key, _)| {
                    key.as_slice() >= k.0.as_slice()
                        && (upper.0.is_empty() || key.as_slice() < upper.0.as_slice())
                })
                .map(|(key, v)| (Key(key.clone()), v.clone()))
                .collect();
            Box::pin(
                async move { Ok(Box::new(RecordingIter { rows, pos: 0 }) as Box<dyn KvIterator>) },
            )
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            unimplemented!()
        }
    }

    impl BatchGetter for RecordingSnap {
        fn batch_get<'a>(
            &'a self,
            _: &'a KvContext,
            _: &'a [Key],
            _: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            unimplemented!()
        }
    }

    impl Snapshot for RecordingSnap {
        fn set_option(&self, opt: isize, val: OptionValue) {
            let mut list = self.recorded.lock();
            let entry = &mut list[self.idx];
            match opt {
                tidb_kv::option::Priority => entry.priority = val.downcast_ref::<isize>().copied(),
                tidb_kv::option::RequestSourceInternal => {
                    entry.internal = val.downcast_ref::<bool>().copied();
                }
                tidb_kv::option::RequestSourceType => {
                    entry.source_type = val.downcast_ref::<String>().cloned();
                }
                tidb_kv::option::TiKVClientReadTimeout => {
                    entry.timeout_ms = val.downcast_ref::<u64>().copied();
                }
                _ => {}
            }
        }
    }

    struct RecordingStore {
        recorded: Arc<Mutex<Vec<RecordedSnapshotOptions>>>,
        pairs: BTreeMap<Vec<u8>, Vec<u8>>,
    }

    impl Storage for RecordingStore {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            let mut list = self.recorded.lock();
            let idx = list.len();
            list.push(RecordedSnapshotOptions::default());
            Arc::new(RecordingSnap {
                recorded: Arc::clone(&self.recorded),
                pairs: self.pairs.clone(),
                idx,
            })
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            String::new()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            unimplemented!()
        }
        fn name(&self) -> String {
            String::new()
        }
        fn describe(&self) -> String {
            String::new()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

    struct RecordingReq(Arc<RecordingStore>);

    impl Requirement for RecordingReq {
        fn store(&self) -> Arc<dyn Storage> {
            Arc::clone(&self.0) as Arc<dyn Storage>
        }
    }

    #[test]
    fn snapshot_reader_and_load_table_info_set_priority_source_and_tiered_timeouts() {
        let data = new_data();
        let db = DBInfo {
            id: 2001,
            name: ci("test"),
            ..Default::default()
        };
        data.add_db(1, db.clone());
        data.add_name_only(TableItem {
            db_name: ci("test"),
            db_id: 2001,
            table_name: ci("t1"),
            table_id: 2002,
            schema_version: 1,
            tomb: false,
        });
        let s = crate::structure::new_structure(
            Arc::new(RecordingSnap {
                recorded: Arc::new(Mutex::new(vec![RecordedSnapshotOptions::default()])),
                pairs: BTreeMap::new(),
                idx: 0,
            }),
            b"m",
        );
        let mut pairs = BTreeMap::new();
        pairs.insert(
            s.encode_hash_data_key(b"DBs", &meta::db_key_of(2001)),
            db.marshal_json().unwrap().into_bytes(),
        );
        let tbl = TableInfo {
            id: 2002,
            name: ci("t1"),
            state: tidb_model::StatePublic,
            version: 5,
            ..Default::default()
        };
        pairs.insert(
            s.encode_hash_data_key(&meta::db_key_of(2001), &meta::table_key_of(2002)),
            tbl.marshal_json().unwrap().into_bytes(),
        );
        let store = Arc::new(RecordingStore {
            recorded: Arc::new(Mutex::new(Vec::new())),
            pairs,
        });
        let mut is = new_info_schema_v2(
            Some(Arc::new(RecordingReq(Arc::clone(&store)))),
            None,
            Arc::clone(&data),
        );
        Arc::make_mut(&mut is.misc).schema_meta_version = 1;

        // 1. Full DB list reader uses PriorityHigh, InternalTxnMeta, 3000ms.
        let _ = is.snapshot_reader();
        // 2. On-demand single-table backfill uses PriorityHigh, InternalTxnMeta, 1000ms.
        let loaded = futures::executor::block_on(is.table_by_id(Ctx::background(), 2002)).unwrap();
        assert_eq!(loaded.meta().id, 2002);

        let recorded = store.recorded.lock();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0].priority, Some(PriorityHigh));
        assert_eq!(recorded[0].internal, Some(true));
        assert_eq!(recorded[0].source_type.as_deref(), Some("others"));
        assert_eq!(recorded[0].timeout_ms, Some(3000));

        assert_eq!(recorded[1].priority, Some(PriorityHigh));
        assert_eq!(recorded[1].internal, Some(true));
        assert_eq!(recorded[1].source_type.as_deref(), Some("others"));
        assert_eq!(recorded[1].timeout_ms, Some(1000));
    }

    #[test]
    fn table_exists_checked_distinguishes_absence_from_metadata_and_storage_errors() {
        use crate::table::mock_table_from_meta;

        struct FailingSnap(String);
        impl Getter for FailingSnap {
            fn get<'a>(
                &'a self,
                _: &'a KvContext,
                _: &'a Key,
                _: &'a [GetOption],
            ) -> KvFuture<'a, ValueEntry> {
                let msg = self.0.clone();
                Box::pin(async move { Err(tidb_base::errors::new(msg)) })
            }
        }
        impl BatchGetter for FailingSnap {
            fn batch_get<'a>(
                &'a self,
                _: &'a KvContext,
                _: &'a [Key],
                _: &'a [BatchGetOption],
            ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
                let msg = self.0.clone();
                Box::pin(async move { Err(tidb_base::errors::new(msg)) })
            }
        }
        impl Retriever for FailingSnap {
            fn iter<'a: 'f, 'f>(
                &'a self,
                _: &'f Key,
                _: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                let msg = self.0.clone();
                Box::pin(async move { Err(tidb_base::errors::new(msg)) })
            }
            fn iter_reverse<'a: 'f, 'f>(
                &'a self,
                _: &'f Key,
                _: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                let msg = self.0.clone();
                Box::pin(async move { Err(tidb_base::errors::new(msg)) })
            }
        }
        impl Snapshot for FailingSnap {
            fn set_option(&self, _: isize, _: OptionValue) {}
        }

        struct FailingStore(String);
        impl Storage for FailingStore {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                unreachable!()
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                Arc::new(FailingSnap(self.0.clone()))
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unreachable!()
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "failing".into()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "failing".into()
            }
            fn describe(&self) -> String {
                "failing".into()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
        }
        struct FailingReq(Arc<FailingStore>);
        impl Requirement for FailingReq {
            fn store(&self) -> Arc<dyn Storage> {
                Arc::clone(&self.0) as Arc<dyn Storage>
            }
        }

        let data = new_data();
        let db = DBInfo {
            id: 10,
            name: ci("test"),
            ..Default::default()
        };
        data.add_db(1, db);
        let ok_tbl = TableInfo {
            id: 11,
            dbid: 10,
            name: ci("ok_tbl"),
            state: tidb_model::StatePublic,
            version: 5,
            ..Default::default()
        };
        data.add(
            TableItem {
                db_name: ci("test"),
                db_id: 10,
                table_name: ci("ok_tbl"),
                table_id: 11,
                schema_version: 1,
                tomb: false,
            },
            mock_table_from_meta(Arc::new(ok_tbl)).unwrap(),
        );
        let _ = data.record_incompatible_table(IncompatibleTableEntry {
            table_id: 12,
            db_name: "test".to_owned(),
            table_name: "incompat_tbl".to_owned(),
            version: 6,
            error: "unsupported table version 6".to_owned(),
        });
        data.add_name_only(TableItem {
            db_name: ci("test"),
            db_id: 10,
            table_name: ci("cold_tbl"),
            table_id: 13,
            schema_version: 1,
            tomb: false,
        });

        let store = Arc::new(FailingStore("injected storage timeout".to_owned()));
        let mut is = new_info_schema_v2(Some(Arc::new(FailingReq(store))), None, Arc::clone(&data));
        Arc::make_mut(&mut is.misc).schema_meta_version = 1;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            assert!(
                is.table_exists_checked(&ci("test"), &ci("ok_tbl"))
                    .await
                    .unwrap()
            );
            assert!(
                !is.table_exists_checked(&ci("test"), &ci("missing_tbl"))
                    .await
                    .unwrap()
            );
            let err_incompat = is
                .table_exists_checked(&ci("test"), &ci("incompat_tbl"))
                .await
                .unwrap_err();
            assert!(
                tidb_base::incompatible_metadata::is_incompatible_metadata(&err_incompat),
                "expected 1105 incompatible metadata error, got {err_incompat:?}"
            );
            let err_storage = is
                .table_exists_checked(&ci("test"), &ci("cold_tbl"))
                .await
                .unwrap_err();
            assert!(
                err_storage.to_string().contains("injected storage timeout"),
                "expected propagated storage error, got {err_storage:?}"
            );
        });
    }

    #[test]
    fn strict_decode_schema_table_infos_listing_hiding_checked_lookups_and_drop() {
        let data = new_data();
        let test_db = DBInfo {
            id: 3001,
            name: ci("test"),
            state: tidb_model::StatePublic,
            ..Default::default()
        };
        let mysql_db = DBInfo {
            id: 3002,
            name: ci("mysql"),
            state: tidb_model::StatePublic,
            ..Default::default()
        };
        data.add_db(1, test_db.clone());
        data.add_db(1, mysql_db.clone());

        for (tid, name) in [
            (3101, "ok_tbl"),
            (3102, "v6_tbl"),
            (3103, "unknown_tbl"),
            (3104, "part_v6"),
        ] {
            data.add_name_only(TableItem {
                db_name: ci("test"),
                db_id: 3001,
                table_name: ci(name),
                table_id: tid,
                schema_version: 1,
                tomb: false,
            });
        }
        data.add_name_only(TableItem {
            db_name: ci("mysql"),
            db_id: 3002,
            table_name: ci("user"),
            table_id: 3201,
            schema_version: 1,
            tomb: false,
        });
        data.insert_pid2tid(PartitionItem {
            partition_id: 31040,
            schema_version: 1,
            table_id: 3104,
            tomb: false,
        });

        let s = crate::structure::new_structure(
            Arc::new(RecordingSnap {
                recorded: Arc::new(Mutex::new(vec![RecordedSnapshotOptions::default()])),
                pairs: BTreeMap::new(),
                idx: 0,
            }),
            b"m",
        );
        let mut pairs = BTreeMap::new();
        pairs.insert(
            s.encode_hash_data_key(b"DBs", &meta::db_key_of(3001)),
            test_db.marshal_json().unwrap().into_bytes(),
        );
        pairs.insert(
            s.encode_hash_data_key(b"DBs", &meta::db_key_of(3002)),
            mysql_db.marshal_json().unwrap().into_bytes(),
        );

        let ok_tbl = TableInfo {
            id: 3101,
            dbid: 3001,
            name: ci("ok_tbl"),
            state: tidb_model::StatePublic,
            version: 5,
            ..Default::default()
        };
        let v6_tbl = TableInfo {
            id: 3102,
            dbid: 3001,
            name: ci("v6_tbl"),
            state: tidb_model::StatePublic,
            version: 6,
            ..Default::default()
        };
        let unknown_tbl = TableInfo {
            id: 3103,
            dbid: 3001,
            name: ci("unknown_tbl"),
            state: tidb_model::StatePublic,
            version: 5,
            ..Default::default()
        };
        let mut unknown_json = unknown_tbl.marshal_json().unwrap();
        assert!(unknown_json.ends_with('}'));
        unknown_json.pop();
        unknown_json.push_str(r#","future_visibility":1}"#);

        let part_v6 = TableInfo {
            id: 3104,
            dbid: 3001,
            name: ci("part_v6"),
            state: tidb_model::StatePublic,
            version: 6,
            ..Default::default()
        };
        let mysql_user_v6 = TableInfo {
            id: 3201,
            dbid: 3002,
            name: ci("user"),
            state: tidb_model::StatePublic,
            version: 6,
            ..Default::default()
        };

        pairs.insert(
            s.encode_hash_data_key(&meta::db_key_of(3001), &meta::table_key_of(3101)),
            ok_tbl.marshal_json().unwrap().into_bytes(),
        );
        pairs.insert(
            s.encode_hash_data_key(&meta::db_key_of(3001), &meta::table_key_of(3102)),
            v6_tbl.marshal_json().unwrap().into_bytes(),
        );
        pairs.insert(
            s.encode_hash_data_key(&meta::db_key_of(3001), &meta::table_key_of(3103)),
            unknown_json.into_bytes(),
        );
        pairs.insert(
            s.encode_hash_data_key(&meta::db_key_of(3001), &meta::table_key_of(3104)),
            part_v6.marshal_json().unwrap().into_bytes(),
        );
        pairs.insert(
            s.encode_hash_data_key(&meta::db_key_of(3002), &meta::table_key_of(3201)),
            mysql_user_v6.marshal_json().unwrap().into_bytes(),
        );

        let store = Arc::new(RecordingStore {
            recorded: Arc::new(Mutex::new(Vec::new())),
            pairs,
        });
        let mut is = new_info_schema_v2(
            Some(Arc::new(RecordingReq(Arc::clone(&store)))),
            None,
            Arc::clone(&data),
        );
        Arc::make_mut(&mut is.misc).schema_meta_version = 1;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // 1. Real-KV `schema_table_infos("test")` must strictly decode every table, isolate
            //    `v6_tbl`, `unknown_tbl`, and `part_v6`, and return ONLY `ok_tbl`.
            let listed = is
                .schema_table_infos(Ctx::background(), &ci("test"))
                .await
                .unwrap()
                .unwrap();
            let listed_names: Vec<&str> = listed.iter().map(|t| t.name.o.as_str()).collect();
            assert_eq!(listed_names, vec!["ok_tbl"]);

            // 2. Real-KV `schema_table_infos("mysql")` must return `1105` on an incompatible core
            //    system table (`mysql.user` v6).
            let mysql_err = is
                .schema_table_infos(Ctx::background(), &ci("mysql"))
                .await
                .unwrap_err();
            assert!(
                is_incompatible_metadata(&mysql_err),
                "expected 1105 on mysql.user v6, got {mysql_err:?}"
            );

            // 3. Name-only listings (`schema_simple_table_infos` & `iterate_all_table_items`)
            //    must hide tables isolated by `record_incompatible_table` (`v6_tbl`, `unknown_tbl`, `part_v6`).
            let simple: Vec<String> = is
                .schema_simple_table_infos(&ci("test"))
                .unwrap()
                .into_iter()
                .map(|t| t.name.o)
                .collect();
            assert_eq!(simple, vec!["ok_tbl"]);

            let mut iter_names = Vec::new();
            is.iterate_all_table_items(|item| {
                if item.db_name.l == "test" {
                    iter_names.push(item.table_name.o);
                }
                true
            });
            assert_eq!(iter_names, vec!["ok_tbl"]);

            // 4. Direct lookups (checked variants) must STILL return `1105` (never `1146` / `Ok(None)`).
            for (tid, name) in [(3102, "v6_tbl"), (3103, "unknown_tbl")] {
                assert!(is_incompatible_metadata(
                    &is.table_by_name(Ctx::background(), &ci("test"), &ci(name))
                        .await
                        .err()
                        .expect("expected 1105 from table_by_name")
                ));
                assert!(is_incompatible_metadata(
                    &is.table_by_name_resident(&ci("test"), &ci(name))
                        .err()
                        .expect("expected 1105 from table_by_name_resident")
                ));
                assert!(is_incompatible_metadata(
                    &is.table_by_id_checked(Ctx::background(), tid)
                        .await
                        .err()
                        .expect("expected 1105 from table_by_id_checked")
                ));
                assert!(is_incompatible_metadata(
                    &is.table_info_by_id_checked(tid).await.unwrap_err()
                ));
                assert!(matches!(
                    is.table_by_id_resident_checked(tid),
                    Err(ResidentTableByIdError::Incompatible(ref e)) if is_incompatible_metadata(e)
                ));
                assert!(is_incompatible_metadata(
                    &is.table_by_id_blocking_checked(tid)
                        .err()
                        .expect("expected 1105 from table_by_id_blocking_checked")
                ));
                assert!(is_incompatible_metadata(
                    &is.find_table_by_tbl_or_part_id_blocking_checked(tid)
                        .err()
                        .expect("expected 1105 from find_table_by_tbl_or_part_id_blocking_checked")
                ));
            }
            assert!(is_incompatible_metadata(
                &is.find_table_by_partition_id_checked(31040)
                    .await
                    .err()
                    .expect("expected 1105 from find_table_by_partition_id_checked")
            ));
            assert!(is_incompatible_metadata(
                &is.find_table_info_by_partition_id_checked(31040)
                    .await
                    .unwrap_err()
            ));
            assert!(is_incompatible_metadata(
                &is.find_table_by_tbl_or_part_id_blocking_checked(31040)
                    .err()
                    .expect(
                        "expected 1105 from find_table_by_tbl_or_part_id_blocking_checked(part)"
                    )
            ));

            // 5. Mock-mode `schema_table_infos` (r = None) hides isolated normal tables and
            //    returns `1105` on an isolated core system table.
            let mock_data = new_data();
            mock_data.add_db(1, test_db.clone());
            mock_data.add_db(1, mysql_db.clone());
            mock_data.add(
                TableItem {
                    db_name: ci("test"),
                    db_id: 3001,
                    table_name: ci("ok_tbl"),
                    table_id: 3101,
                    schema_version: 1,
                    tomb: false,
                },
                crate::table::mock_table_from_meta(Arc::new(ok_tbl.clone())).unwrap(),
            );
            mock_data.add_name_only(TableItem {
                db_name: ci("test"),
                db_id: 3001,
                table_name: ci("v6_tbl"),
                table_id: 3102,
                schema_version: 1,
                tomb: false,
            });
            let _ = mock_data.record_incompatible_table(IncompatibleTableEntry {
                table_id: 3102,
                db_name: "test".to_owned(),
                table_name: "v6_tbl".to_owned(),
                version: 6,
                error: String::new(),
            });
            let mut mock_is = new_info_schema_v2(None, None, Arc::clone(&mock_data));
            Arc::make_mut(&mut mock_is.misc).schema_meta_version = 1;
            let mock_listed = mock_is
                .schema_table_infos(Ctx::background(), &ci("test"))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                mock_listed
                    .iter()
                    .map(|t| t.name.o.as_str())
                    .collect::<Vec<_>>(),
                vec!["ok_tbl"]
            );

            // 6. `apply_drop_table_v2` & `apply_drop_schema_v2` still tombstone incompatible tables
            //    so no ghost index entries survive DROP TABLE / DROP DATABASE.
            let mut b = crate::builder::new_builder(
                Some(Arc::new(RecordingReq(Arc::clone(&store)))),
                None,
                Arc::clone(&data),
            );
            b.is = is.clone();
            let drop_tbl_diff = tidb_model::SchemaDiff {
                version: 2,
                type_: tidb_model::ActionDropTable,
                schema_id: 3001,
                table_id: 3102,
                ..Default::default()
            };
            let affected = b
                .apply_drop_table_v2(&drop_tbl_diff, &test_db, 3102, Vec::new())
                .await;
            assert!(
                affected.contains(&3102),
                "apply_drop_table_v2 must still tombstone incompatible table 3102"
            );
            let mut is_v2 = new_info_schema_v2(
                Some(Arc::new(RecordingReq(Arc::clone(&store)))),
                None,
                Arc::clone(&data),
            );
            Arc::make_mut(&mut is_v2.misc).schema_meta_version = 2;
            assert!(
                is_v2.table_item_by_id(3102).is_none(),
                "dropped incompatible table must be tombstoned at version 2"
            );

            b.is = is_v2;
            let drop_db_diff = tidb_model::SchemaDiff {
                version: 3,
                type_: tidb_model::ActionDropSchema,
                schema_id: 3001,
                ..Default::default()
            };
            let affected_db = b.apply_drop_schema_v2(&drop_db_diff).await;
            assert!(
                affected_db.contains(&3103),
                "apply_drop_schema_v2 must tombstone incompatible table 3103, got {affected_db:?}"
            );
            let mut is_v3 = new_info_schema_v2(
                Some(Arc::new(RecordingReq(Arc::clone(&store)))),
                None,
                Arc::clone(&data),
            );
            Arc::make_mut(&mut is_v3.misc).schema_meta_version = 3;
            assert!(
                is_v3.table_item_by_id(3103).is_none(),
                "dropped DB's incompatible table must be tombstoned at version 3"
            );
        });
    }

    #[test]
    fn s3_gc_old_version_chunked_concurrent_and_195_retention() {
        let data = new_data();
        let db = Arc::new(DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: tidb_model::StatePublic,
            ..Default::default()
        });
        data.add_db_arc(1, Arc::clone(&db));

        // Insert 2,600 tables x 3 versions (v1, v3, v8) = 7,800 entries (> GC_CHUNK_SCAN = 4,096)
        // plus 200 tables with only (v3, v8) to verify #195 retention at cut = 5.
        for i in 0..2_600i64 {
            let name = CIStr::new(&format!("t_{i:04}"));
            let tid = 10_000 + i;
            for ver in [1i64, 3, 8] {
                let ti = Arc::new(TableInfo {
                    id: tid,
                    dbid: 1,
                    name: name.clone(),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                });
                let tbl = crate::table::mock_table_from_meta(ti).unwrap();
                data.add(
                    TableItem {
                        db_name: db.name.clone(),
                        db_id: 1,
                        table_name: name.clone(),
                        table_id: tid,
                        schema_version: ver,
                        tomb: false,
                    },
                    tbl,
                );
            }
        }
        for i in 0..200i64 {
            let name = CIStr::new(&format!("keep_{i:04}"));
            let tid = 20_000 + i;
            for ver in [3i64, 8] {
                let ti = Arc::new(TableInfo {
                    id: tid,
                    dbid: 1,
                    name: name.clone(),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                });
                let tbl = crate::table::mock_table_from_meta(ti).unwrap();
                data.add(
                    TableItem {
                        db_name: db.name.clone(),
                        db_id: 1,
                        table_name: name.clone(),
                        table_id: tid,
                        schema_version: ver,
                        tomb: false,
                    },
                    tbl,
                );
            }
        }

        // Pin a reader at cut = 5 while GC runs concurrently.
        let mut is_v5 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is_v5.misc).schema_meta_version = 5;
        let is_v5 = Arc::new(is_v5);
        let done = Arc::new(AtomicBool::new(false));

        let reader = {
            let is_v5 = Arc::clone(&is_v5);
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    for probe in [10_000i64, 11_234, 12_599, 20_000, 20_199] {
                        let itm = is_v5
                            .table_item_by_id(probe)
                            .expect("table visible at v5 must never vanish during GC");
                        assert_eq!(itm.db_name.l, "test");
                    }
                }
            })
        };

        // Drain all 2,600 obsolete v1 entries across 3 rounds (1024 + 1024 + 552).
        let mut total_deleted = 0usize;
        for _ in 0..10 {
            let (d, _) = data.gc_old_version(5);
            total_deleted += d;
            if d == 0 {
                break;
            }
        }
        done.store(true, Ordering::Relaxed);
        reader.join().expect("reader thread");

        assert_eq!(
            total_deleted, 2_600,
            "all 2,600 obsolete v1 entries must be collected while retaining every v3 anchor (#195)"
        );
        // Every keep_* table (only v3 + v8) must retain its v3 anchor at cut = 5.
        let state = data.index.load();
        for i in 0..200i64 {
            let tid = 20_000 + i;
            let itm = is_v5
                .table_item_by_id(tid)
                .expect("#195 anchor v3 must survive GC at cut = 5");
            assert_eq!(itm.db_name.l, "test");
            let s = crate::index_v2::id_shard(tid);
            assert!(
                state.delta.by_id_shards[s]
                    .read()
                    .get(&tid)
                    .is_some_and(|c| c.as_slice().iter().any(|x| x.schema_version == 3))
            );
        }
        // Remaining entries: 2,600 * 2 (v3, v8) + 200 * 2 (v3, v8) = 5,600.
        assert_eq!(data.delta_entry_count(), 5_600);
        let by_id_entries: usize = state
            .delta
            .by_id_shards
            .iter()
            .map(|sh| {
                sh.read()
                    .values()
                    .map(|c| c.as_slice().len())
                    .sum::<usize>()
            })
            .sum();
        assert_eq!(by_id_entries, 5_600);
        // Verify gc_mu serialization: holding gc_mu makes a concurrent caller skip immediately.
        let _hold = data.gc_mu.lock();
        assert_eq!(data.gc_old_version(8).0, 0);
    }

    /// S4 compact index invariants (`specs/D06.3-infoschema/part2-560-spec.md` §6):
    /// - `size_of::<VersionChain>() == 16` (inline single-version + boxed multi-version).
    /// - `by_name` and `by_id` share the exact same `Arc<CompactTableItem>`, `db_name` is
    ///   interned across tables in the same DB, and `o == l` omits `table_name_o`.
    /// - Case-only table rename (`t` -> `T`) preserves Go's full `(o, l)` CIStr dedup in
    ///   `schema_simple_table_infos` and `iterate_all_table_items`.
    /// - `VersionChain` demotes back to `VersionChain::One` after `gc_old_version` removes
    ///   obsolete versions.
    #[test]
    fn s4_compact_index_sharing_case_rename_and_demotion() {
        assert_eq!(std::mem::size_of::<VersionChain>(), 16);

        let data = new_data();
        let mk_item = |db: &str, tbl: &str, tid: i64, ver: i64| TableItem {
            db_name: ci(db),
            db_id: 1,
            table_name: ci(tbl),
            table_id: tid,
            schema_version: ver,
            tomb: false,
        };
        data.add_name_only(mk_item("TestDB", "lower_tbl", 101, 1));
        data.add_name_only(mk_item("TestDB", "t", 102, 1));
        // Case-only rename at v2: same lowercase key `"t"`, different original `"T"`.
        data.add_name_only(mk_item("TestDB", "T", 102, 2));

        // Verify Arc sharing between by_name and by_id, DB interning, and o == l elision.
        {
            let state = data.index.load();
            let ns = crate::index_v2::name_shard("testdb");
            let bn = state.delta.by_name_shards[ns].read();
            let db_map = bn.get("testdb").expect("testdb present");
            let lower_bn = db_map.get("lower_tbl").unwrap().latest();
            let id_s101 = crate::index_v2::id_shard(101);
            let bi101 = state.delta.by_id_shards[id_s101].read();
            let lower_bi = bi101.get(&101).unwrap().latest();
            assert!(Arc::ptr_eq(lower_bn, lower_bi));
            assert!(lower_bn.table_name_o.is_none());

            let t_bn = db_map.get("t").unwrap().latest();
            assert!(Arc::ptr_eq(&lower_bn.db, &t_bn.db));
            assert_eq!(t_bn.table_name_o.as_deref(), Some("T"));
            assert!(matches!(db_map.get("t").unwrap(), VersionChain::Many(_)));
            assert!(std::mem::size_of::<CompactTableItem>() <= 64);
            assert_eq!(std::mem::size_of::<VersionChain>(), 16);
        }

        // At v2, Go's full `(o, l)` CIStr dedup keeps BOTH `"T"` (v2) and `"t"` (v1) in
        // `schema_simple_table_infos` and `iterate_all_table_items` (matching spec §6.2).
        let mut is_v2 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is_v2.misc).schema_meta_version = 2;
        let simple = is_v2.schema_simple_table_infos(&ci("testdb")).unwrap();
        let names: Vec<&str> = simple.iter().map(|t| t.name.o.as_str()).collect();
        assert_eq!(names, vec!["T", "t", "lower_tbl"]);

        let mut iter_names = Vec::new();
        is_v2.iterate_all_table_items(|out| {
            iter_names.push((out.db_name.o, out.table_name.o));
            true
        });
        assert_eq!(
            iter_names,
            vec![
                ("TestDB".to_owned(), "T".to_owned()),
                ("TestDB".to_owned(), "t".to_owned()),
                ("TestDB".to_owned(), "lower_tbl".to_owned()),
            ]
        );

        // GC at cut = 2 removes v1 (`"t"`), demoting both `by_name["testdb"]["t"]` and `by_id[102]`
        // back to `VersionChain::One`.
        let (deleted, remaining) = data.gc_old_version(2);
        assert_eq!(deleted, 1);
        assert_eq!(remaining, 2);
        let state = data.index.load();
        assert!(matches!(
            state.delta.by_name_shards[crate::index_v2::name_shard("testdb")]
                .read()
                .get("testdb")
                .unwrap()
                .get("t")
                .unwrap(),
            VersionChain::One(_)
        ));
        assert!(matches!(
            state.delta.by_id_shards[crate::index_v2::id_shard(102)]
                .read()
                .get(&102)
                .unwrap(),
            VersionChain::One(_)
        ));
    }

    /// Verifies chunked `add_name_only_batch` (>128), chunked `reset_before_full_load` (>256),
    /// and that `Data::add_db` drops transient `DBInfo.table_name2_id`.
    #[test]
    fn s4_chunked_reset_and_batch_load_cross_boundary() {
        let data = new_data();
        let mut next_id = 1000i64;
        for db_idx in 0..3 {
            let db_name = ci(&format!("DB_{db_idx}"));
            let db_id = db_idx + 1;
            let mut entries = BTreeMap::new();
            for t in 0..200 {
                let tname = if t % 5 == 0 {
                    format!("Mixed_{t:03}")
                } else {
                    format!("tbl_{t:03}")
                };
                entries.insert(tname, next_id);
                next_id += 1;
            }
            data.add_name_only_batch(&db_name, db_id, 1, entries.clone());
            let mut di = DBInfo {
                id: db_id,
                name: db_name,
                ..Default::default()
            };
            di.table_name2_id = Some(entries);
            data.add_db(1, di);
        }
        assert_eq!(data.index.load().total_entry_count(), 600);

        // `add_db` must not retain `table_name2_id` inside `schema_map`.
        let mut is_v1 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is_v1.misc).schema_meta_version = 1;
        let db0 = is_v1.schema_by_name(&ci("db_0")).expect("db_0 present");
        assert!(db0.table_name2_id.is_none());
        assert_eq!(
            is_v1.schema_simple_table_infos(&ci("db_0")).unwrap().len(),
            200
        );
        assert_eq!(
            is_v1.table_item_by_id(1000).unwrap().table_name.o,
            "Mixed_000"
        );

        // S6b generational reset at v2 inserts an empty `BaseIndex(2)` with zero tombstone
        // writes, masking all 600 v1 entries at v2 without disturbing v1 readers.
        data.reset_before_full_load(2);
        assert_eq!(data.index.load().total_entry_count(), 600);
        assert_eq!(data.generation_count(), 1);
        assert_eq!(
            is_v1.schema_simple_table_infos(&ci("db_2")).unwrap().len(),
            200
        );
        assert!(is_v1.table_item_by_id(1599).is_some());

        let mut is_v2 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is_v2.misc).schema_meta_version = 2;
        for db_idx in 0..3 {
            let simple = is_v2
                .schema_simple_table_infos(&ci(&format!("db_{db_idx}")))
                .unwrap_or_default();
            assert!(simple.is_empty());
        }
        assert!(is_v2.table_item_by_id(1000).is_none());
        assert!(is_v2.table_item_by_id(1599).is_none());

        // Non-ASCII case folding in `add_name_only_batch` must match Go `strings.ToLower` /
        // `CIStr::new` (not Rust `str::to_lowercase()`, which diverges on U+0130 and final sigma).
        let udata = new_data();
        udata.add_name_only_batch(
            &ci("test"),
            1,
            1,
            vec![("İ".to_owned(), 9001), ("ΑΟΣ".to_owned(), 9002)],
        );
        let mut uis = new_info_schema_v2(None, None, Arc::clone(&udata));
        Arc::make_mut(&mut uis.misc).schema_meta_version = 1;
        for (orig, tid) in [("İ", 9001), ("ΑΟΣ", 9002)] {
            let expected = ci(orig);
            assert_eq!(
                uis.search_table_item_by_name("test", &expected.l)
                    .map(|it| it.table_id),
                Some(tid)
            );
            assert_eq!(uis.table_item_by_id(tid).unwrap().table_name, expected);
        }
    }

    /// Concurrent reader consistency stress test across chunked full reloads (follow-up from
    /// #1442 review): a reader pinned at v1 repeatedly lists 3 DBs x 2,000 tables (20% mixed
    /// case) and runs name/id point lookups while the writer executes 38 rounds of
    /// `reset_before_full_load` + `add_name_only_batch`.
    #[test]
    fn s4_reader_pinned_during_chunked_reload() {
        let data = new_data();
        let mut next_id = 1000i64;
        let mut all = Vec::new();
        for db_idx in 0..3i64 {
            let db_name = ci(&format!("DB_{db_idx}"));
            let mut entries = BTreeMap::new();
            for t in 0..2000 {
                let tname = if t % 5 == 0 {
                    format!("Mixed_{t:04}")
                } else {
                    format!("tbl_{t:04}")
                };
                entries.insert(tname, next_id);
                next_id += 1;
            }
            data.add_name_only_batch(&db_name, db_idx + 1, 1, entries.clone());
            let mut di = DBInfo {
                id: db_idx + 1,
                name: db_name.clone(),
                ..Default::default()
            };
            di.table_name2_id = Some(entries.clone());
            data.add_db(1, di);
            all.push((db_name, db_idx + 1, entries));
        }

        let mut is_v1 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is_v1.misc).schema_meta_version = 1;
        let is_v1 = Arc::new(is_v1);
        let base: Vec<Vec<(i64, String)>> = (0..3)
            .map(|d| {
                is_v1
                    .schema_simple_table_infos(&ci(&format!("db_{d}")))
                    .unwrap()
                    .into_iter()
                    .map(|t| (t.id, t.name.o))
                    .collect()
            })
            .collect();
        assert_eq!(base[0].len(), 2000);

        let done = Arc::new(AtomicBool::new(false));
        let reader = {
            let is_v1 = Arc::clone(&is_v1);
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                let mut iters = 0u64;
                while !done.load(Ordering::Relaxed) {
                    for (d, expected) in base.iter().enumerate() {
                        let got: Vec<(i64, String)> = is_v1
                            .schema_simple_table_infos(&ci(&format!("db_{d}")))
                            .unwrap()
                            .into_iter()
                            .map(|t| (t.id, t.name.o))
                            .collect();
                        assert_eq!(&got, expected, "v1 listing changed during reload");
                        for (id, name) in expected.iter().step_by(97) {
                            let it = is_v1
                                .search_table_item_by_name(&format!("db_{d}"), &name.to_lowercase())
                                .expect("by name vanished");
                            assert_eq!(it.table_id, *id);
                            assert!(is_v1.table_item_by_id(*id).is_some(), "by id vanished");
                        }
                    }
                    iters += 1;
                }
                iters
            })
        };

        for v in 2..40i64 {
            data.reset_before_full_load(v);
            for (db_name, db_id, entries) in &all {
                data.add_name_only_batch(db_name, *db_id, v, entries.clone());
            }
        }
        done.store(true, Ordering::Relaxed);
        let iters = reader.join().expect("reader thread panicked");
        assert!(iters > 0);

        let mut is_new = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is_new.misc).schema_meta_version = 39;
        assert_eq!(
            is_new.schema_simple_table_infos(&ci("db_1")).unwrap().len(),
            2000
        );
    }

    /// Async counterpart to `s4_reader_pinned_during_chunked_reload`: verifies a reader pinned
    /// at v1 observes zero drift during cooperative `reset_before_full_load_async` +
    /// `add_name_only_batch_async` full reloads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn s5_reader_pinned_during_async_chunked_reload() {
        let data = new_data();
        let mut next_id = 10_000i64;
        let mut all = Vec::new();
        for db_idx in 0..3i64 {
            let db_name = ci(&format!("AsyncDB_{db_idx}"));
            let mut entries = BTreeMap::new();
            for t in 0..600 {
                let tname = if t % 5 == 0 {
                    format!("Mixed_{t:04}")
                } else {
                    format!("tbl_{t:04}")
                };
                entries.insert(tname, next_id);
                next_id += 1;
            }
            data.add_name_only_batch_async(&db_name, db_idx + 1, 1, entries.clone())
                .await;
            data.add_db(
                1,
                DBInfo {
                    id: db_idx + 1,
                    name: db_name.clone(),
                    ..Default::default()
                },
            );
            all.push((db_name, db_idx + 1, entries));
        }

        let mut is_v1 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is_v1.misc).schema_meta_version = 1;
        let is_v1 = Arc::new(is_v1);
        let base: Vec<Vec<(i64, String)>> = (0..3)
            .map(|d| {
                is_v1
                    .schema_simple_table_infos(&ci(&format!("asyncdb_{d}")))
                    .unwrap()
                    .into_iter()
                    .map(|t| (t.id, t.name.o))
                    .collect()
            })
            .collect();
        assert_eq!(base[0].len(), 600);

        let done = Arc::new(AtomicBool::new(false));
        let reader = {
            let is_v1 = Arc::clone(&is_v1);
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                let mut iters = 0u64;
                while !done.load(Ordering::Relaxed) {
                    for (d, expected) in base.iter().enumerate() {
                        let got: Vec<(i64, String)> = is_v1
                            .schema_simple_table_infos(&ci(&format!("asyncdb_{d}")))
                            .unwrap()
                            .into_iter()
                            .map(|t| (t.id, t.name.o))
                            .collect();
                        assert_eq!(&got, expected, "v1 listing changed during async reload");
                        for (id, name) in expected.iter().step_by(53) {
                            let it = is_v1
                                .search_table_item_by_name(
                                    &format!("asyncdb_{d}"),
                                    &name.to_lowercase(),
                                )
                                .expect("by name vanished during async reload");
                            assert_eq!(it.table_id, *id);
                            assert!(is_v1.table_item_by_id(*id).is_some());
                        }
                    }
                    iters += 1;
                }
                iters
            })
        };

        for v in 2..16i64 {
            data.reset_before_full_load_async(v).await;
            for (db_name, db_id, entries) in &all {
                data.add_name_only_batch_async(db_name, *db_id, v, entries.clone())
                    .await;
            }
        }
        done.store(true, Ordering::Relaxed);
        let iters = reader.join().expect("async reload reader panicked");
        assert!(iters > 0);
    }

    /// Regression test for #1442 review nit #2: `db_interner` must not grow unboundedly across
    /// database drop/recreate or case-rename churn; dead `Weak<InternedDb>` entries and empty
    /// buckets are pruned during `gc_old_version` and per-bucket `intern_db` inserts.
    #[test]
    fn s5_db_interner_reclaims_dropped_and_renamed_dbs() {
        let data = new_data();

        // 1. Recreate the same DB name with 50 distinct db_ids + alternating case spellings.
        for i in 1..=50i64 {
            let db_name = if i % 2 == 0 {
                ci("ChurnDB")
            } else {
                ci("churndb")
            };
            data.add_name_only_batch(&db_name, i, i, vec![("t1".to_owned(), 1000 + i)]);
        }
        // GC up to version 50 removes versions 1..=49 and prunes all 49 dead InternedDb entries.
        let (deleted, remaining) = data.gc_old_version(50);
        assert_eq!(deleted, 49);
        assert_eq!(remaining, 1);
        {
            let guard = data.db_interner.read();
            assert_eq!(guard.len(), 1);
            let bucket = guard.get("churndb").expect("surviving db bucket");
            assert_eq!(bucket.len(), 1);
            let live = bucket[0].upgrade().expect("latest InternedDb still live");
            assert_eq!(live.id, 50);
            assert_eq!(live.name.o, "ChurnDB");
        }

        // 2. Distinct transient DB names whose Arc<InternedDb> drops immediately once unreferenced
        // must have their empty buckets removed from `db_interner` by `gc_old_version`.
        for i in 0..200i64 {
            let _ephemeral = data.intern_db(5000 + i, &ci(&format!("temp_db_{i}")));
        }
        assert_eq!(data.db_interner.read().len(), 201);
        let _ = data.gc_old_version(50);
        assert_eq!(
            data.db_interner.read().len(),
            1,
            "empty db_interner buckets must be pruned on GC"
        );
    }

    fn make_versioned_table(db_id: i64, id: i64, name: &str, revision: u64) -> TableRef {
        let meta = Arc::new(TableInfo {
            id,
            dbid: db_id,
            name: ci(name),
            revision,
            state: tidb_model::StatePublic,
            ..Default::default()
        });
        crate::table::mock_table_from_meta(meta).expect("mock_table_from_meta")
    }

    fn make_is_at(data: &Arc<Data>, ver: i64, ts: u64) -> InfoSchemaV2 {
        let mut is = new_info_schema_v2(None, None, Arc::clone(data));
        Arc::make_mut(&mut is.misc).schema_meta_version = ver;
        is.ts = ts;
        is
    }

    /// PR-C (#1571 / #560): `AS OF TIMESTAMP` / `tidb_snapshot` multi-version isolation.
    /// Populating hot slots on V1 and V2/V3 concurrently across RENAME / DROP / TRUNCATE must
    /// never leak entries across schema versions.
    #[test]
    fn pr_c_hot_slots_as_of_timestamp_and_snapshot_isolation() {
        let data = new_data();
        let db = ci("app");
        data.add_db(
            1,
            DBInfo {
                id: 1,
                name: db.clone(),
                ..Default::default()
            },
        );
        // V1: t_a (id=10, rev=1), t_drop (id=20, rev=1), t_trunc (id=30, rev=1).
        for (id, name) in [(10, "t_a"), (20, "t_drop"), (30, "t_trunc")] {
            data.add(
                TableItem {
                    db_name: db.clone(),
                    db_id: 1,
                    table_name: ci(name),
                    table_id: id,
                    schema_version: 1,
                    tomb: false,
                },
                make_versioned_table(1, id, name, 1),
            );
        }
        // V2: RENAME t_a -> t_renamed (same id=10, rev=2), DROP t_drop (tomb), TRUNCATE t_trunc (new id=31).
        data.remove(TableItem {
            db_name: db.clone(),
            db_id: 1,
            table_name: ci("t_a"),
            table_id: 10,
            schema_version: 2,
            tomb: true,
        });
        data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: ci("t_renamed"),
                table_id: 10,
                schema_version: 2,
                tomb: false,
            },
            make_versioned_table(1, 10, "t_renamed", 2),
        );
        data.remove(TableItem {
            db_name: db.clone(),
            db_id: 1,
            table_name: ci("t_drop"),
            table_id: 20,
            schema_version: 2,
            tomb: true,
        });
        data.remove(TableItem {
            db_name: db.clone(),
            db_id: 1,
            table_name: ci("t_trunc"),
            table_id: 30,
            schema_version: 2,
            tomb: true,
        });
        data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: ci("t_trunc"),
                table_id: 31,
                schema_version: 2,
                tomb: false,
            },
            make_versioned_table(1, 31, "t_trunc", 2),
        );

        // Two snapshots sharing `data`: V1 (historical AS OF TIMESTAMP / tidb_snapshot) and V2 (latest).
        let is_v1 = Arc::new(make_is_at(&data, 1, 100));
        let is_v2 = Arc::new(make_is_at(&data, 2, 200));

        // Warm both snapshots' hot slots and verify strict isolation under concurrent reads.
        let mut handles = Vec::new();
        for _ in 0..4 {
            let v1 = Arc::clone(&is_v1);
            let v2 = Arc::clone(&is_v2);
            let db = db.clone();
            handles.push(std::thread::spawn(move || {
                let ta = ci("t_a");
                let tr = ci("t_renamed");
                let td = ci("t_drop");
                let tt = ci("t_trunc");
                for _ in 0..500 {
                    // V1 sees pre-DDL state.
                    assert_eq!(
                        v1.table_by_name_resident(&db, &ta)
                            .unwrap()
                            .unwrap()
                            .meta()
                            .revision,
                        1
                    );
                    assert!(v1.table_by_name_resident(&db, &tr).is_err());
                    assert_eq!(
                        v1.table_by_name_resident(&db, &td)
                            .unwrap()
                            .unwrap()
                            .meta()
                            .id,
                        20
                    );
                    assert_eq!(
                        v1.table_by_name_resident(&db, &tt)
                            .unwrap()
                            .unwrap()
                            .meta()
                            .id,
                        30
                    );
                    assert_eq!(
                        v1.table_by_id_resident_checked(10)
                            .unwrap()
                            .unwrap()
                            .meta()
                            .revision,
                        1
                    );
                    assert!(v1.table_by_id_resident_checked(31).unwrap().is_none());

                    // V2 sees post-DDL state.
                    assert!(v2.table_by_name_resident(&db, &ta).is_err());
                    assert_eq!(
                        v2.table_by_name_resident(&db, &tr)
                            .unwrap()
                            .unwrap()
                            .meta()
                            .revision,
                        2
                    );
                    assert!(v2.table_by_name_resident(&db, &td).is_err());
                    assert_eq!(
                        v2.table_by_name_resident(&db, &tt)
                            .unwrap()
                            .unwrap()
                            .meta()
                            .id,
                        31
                    );
                    assert_eq!(
                        v2.table_by_id_resident_checked(10)
                            .unwrap()
                            .unwrap()
                            .meta()
                            .revision,
                        2
                    );
                    assert!(v2.table_by_id_resident_checked(20).unwrap().is_none());
                    assert!(v2.table_by_id_resident_checked(30).unwrap().is_none());
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        // Cloned snapshot with updated ts (`clone_and_update_ts`) shares the same immutable version's slots.
        let v1_asof = is_v1.clone_and_update_ts(150);
        assert_eq!(
            v1_asof
                .table_by_name_resident(&db, &ci("t_a"))
                .unwrap()
                .unwrap()
                .meta()
                .revision,
            1
        );
    }

    /// PR-C (#1571 / #560): validates DDL epoch invalidation, per-entry SIEVE `evicted` isolation
    /// (evicting a cold table does NOT invalidate an unrelated hot slot, while evicting the hot
    /// table immediately invalidates it and releases memory), `replace_shared_db_info`,
    /// `reset_before_full_load`, Layer-3 `1105` priority, and 700k-table O(1) memory cap.
    #[test]
    fn pr_c_hot_slots_ddl_eviction_incompatible_and_memory_cap() {
        // 1. O(1) memory cap regardless of total cluster table count (700k tables -> 0 B/table).
        assert!(
            std::mem::size_of::<VersionHotCache>() < 4096,
            "VersionHotCache must stay strictly bounded (<4KB/version), got {}",
            std::mem::size_of::<VersionHotCache>()
        );

        let data = new_data();
        let db = ci("test");
        let db_v1 = Arc::new(DBInfo {
            id: 1,
            name: db.clone(),
            charset: "utf8".to_owned(),
            ..Default::default()
        });
        data.add_db_arc(1, Arc::clone(&db_v1));
        let hot_idx = hot_table_name_slot_idx("test", "hot_tbl");
        let cold_name = (0..64)
            .map(|i| format!("cold_tbl_{i}"))
            .find(|n| hot_table_name_slot_idx("test", n) != hot_idx)
            .expect("distinct direct-mapped slot");
        let cold_idx = hot_table_name_slot_idx("test", &cold_name);
        assert_ne!(hot_idx, cold_idx);
        for (id, name) in [(100, "hot_tbl"), (200, cold_name.as_str())] {
            data.add(
                TableItem {
                    db_name: db.clone(),
                    db_id: 1,
                    table_name: ci(name),
                    table_id: id,
                    schema_version: 1,
                    tomb: false,
                },
                make_versioned_table(1, id, name, 1),
            );
        }

        let is = make_is_at(&data, 1, 100);
        // Populate hot slots for hot_tbl, cold_tbl, and schema `test`.
        assert_eq!(
            is.table_by_name_resident(&db, &ci("hot_tbl"))
                .unwrap()
                .unwrap()
                .meta()
                .id,
            100
        );
        assert_eq!(
            is.table_by_id_resident_checked(100)
                .unwrap()
                .unwrap()
                .meta()
                .id,
            100
        );
        assert_eq!(
            is.table_by_name_resident(&db, &ci(&cold_name))
                .unwrap()
                .unwrap()
                .meta()
                .id,
            200
        );
        assert_eq!(is.schema_by_name(&db).unwrap().charset, "utf8");

        // 2. Per-entry SIEVE `evicted` isolation (Rule B): removing cold_tbl directly from SIEVE
        // invalidates cold_tbl's slot WITHOUT invalidating hot_tbl's slot!
        let hot_slot_before = is.hot.by_name[hot_idx].load_full().expect("hot populated");
        assert_eq!(hot_slot_before.tbl_l.as_ref(), "hot_tbl");
        assert!(data.table_cache.remove(&TableCacheKey {
            table_id: 200,
            schema_version: 1,
        }));
        assert!(
            !hot_slot_before.entry.is_evicted(),
            "evicting cold_tbl must not mark hot_tbl evicted"
        );
        assert!(
            is.table_by_name_resident(&db, &ci(&cold_name))
                .unwrap()
                .is_none(),
            "evicted cold_tbl must miss immediately via per-entry evicted flag"
        );
        assert_eq!(
            is.table_by_name_resident(&db, &ci("hot_tbl"))
                .unwrap()
                .unwrap()
                .meta()
                .id,
            100
        );
        // Same hot Arc slot was reused (no spurious invalidation from cold eviction).
        let hot_slot_after = is.hot.by_name[hot_idx].load_full().unwrap();
        assert!(Arc::ptr_eq(&hot_slot_before, &hot_slot_after));

        // 3. `evict_table` marks evicted AND eagerly clears VersionHotCache so EntryMeta drops.
        let hot_entry_handle = hot_slot_before.entry.clone();
        drop(hot_slot_after);
        drop(hot_slot_before);
        is.evict_table(&db, &ci("hot_tbl"));
        assert!(hot_entry_handle.is_evicted());
        assert_eq!(
            hot_entry_handle.strong_count(),
            1,
            "evict_table must eagerly release VersionHotCache references to evicted EntryMeta"
        );
        assert!(
            is.table_by_name_resident(&db, &ci("hot_tbl"))
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            is.table_by_id_resident_checked(100),
            Err(ResidentTableByIdError::NotResident)
        ));

        // 4. Re-add hot_tbl, verify `replace_shared_db_info` invalidates schema slot via epoch.
        data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: ci("hot_tbl"),
                table_id: 100,
                schema_version: 1,
                tomb: false,
            },
            make_versioned_table(1, 100, "hot_tbl", 2),
        );
        assert_eq!(
            is.table_by_name_resident(&db, &ci("hot_tbl"))
                .unwrap()
                .unwrap()
                .meta()
                .revision,
            2
        );
        let db_v2 = Arc::new(DBInfo {
            id: 1,
            name: db.clone(),
            charset: "utf8mb4".to_owned(),
            ..Default::default()
        });
        data.replace_shared_db_info(&db_v1, &db_v2);
        assert_eq!(is.schema_by_name(&db).unwrap().charset, "utf8mb4");

        // 5. Layer-3 `1105` incompatible marker ALWAYS takes precedence over hot slots.
        let _ = data.record_incompatible_table(IncompatibleTableEntry {
            table_id: 100,
            db_name: "test".to_owned(),
            table_name: "hot_tbl".to_owned(),
            version: 99,
            error: "newer version".to_owned(),
        });
        assert!(is_incompatible_metadata(
            &is.table_by_name_resident(&db, &ci("hot_tbl"))
                .err()
                .expect("expected 1105 incompatible error")
        ));
        assert!(matches!(
            is.table_by_id_resident_checked(100),
            Err(ResidentTableByIdError::Incompatible(err)) if is_incompatible_metadata(&err)
        ));
        data.clear_incompatible_table(100);
        assert_eq!(
            is.table_by_name_resident(&db, &ci("hot_tbl"))
                .unwrap()
                .unwrap()
                .meta()
                .revision,
            2
        );

        // 6. `reset_before_full_load` bumps epoch and clears slots.
        data.reset_before_full_load(2);
        let is2 = make_is_at(&data, 2, 200);
        assert!(is2.table_by_name_resident(&db, &ci("hot_tbl")).is_err());
    }

    /// PR-C (#1571): explicitly exercises the check-to-store race window (Maya point #1):
    /// a reader captures `epoch_before`, finishes its authoritative lookup, passes the
    /// `mutation_epoch == epoch_before` check, and is preempted before `slot.store(...)` while
    /// a DDL mutates `Data` (bumping `mutation_epoch`). Because the slot stores `epoch_before`
    /// (NEVER a re-read epoch at store time), every subsequent reader immediately rejects the
    /// stale slot and observes the post-DDL table.
    #[test]
    fn pr_c_hot_slots_epoch_before_check_to_store_race_window() {
        let data = new_data();
        let db = ci("race_db");
        let tbl = ci("race_tbl");
        data.add_db(
            1,
            DBInfo {
                id: 1,
                name: db.clone(),
                ..Default::default()
            },
        );
        data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: tbl.clone(),
                table_id: 500,
                schema_version: 1,
                tomb: false,
            },
            make_versioned_table(1, 500, "race_tbl", 1),
        );
        let is = make_is_at(&data, 1, 100);

        // Simulate Reader R capturing `epoch_before` and completing authoritative lookup.
        let epoch_before = data.mutation_epoch();
        let stale_itm = is.search_table_item_by_name("race_db", "race_tbl").unwrap();
        let stale_entry = data
            .table_cache
            .get_entry_ref(&TableCacheKey {
                table_id: stale_itm.table_id,
                schema_version: stale_itm.schema_version,
            })
            .unwrap();
        assert_eq!(data.mutation_epoch(), epoch_before);

        // Preemption window: AFTER the post-read check passed, BEFORE `slot.store(...)`, a
        // writer mutates `Data` at version 1 (replacing table_id 500 -> 501, bumping epoch).
        data.remove(TableItem {
            db_name: db.clone(),
            db_id: 1,
            table_name: tbl.clone(),
            table_id: 500,
            schema_version: 1,
            tomb: true,
        });
        data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: tbl.clone(),
                table_id: 501,
                schema_version: 1,
                tomb: false,
            },
            make_versioned_table(1, 501, "race_tbl", 2),
        );
        assert!(data.mutation_epoch() > epoch_before);

        // Reader R resumes and stores its pre-built slot tagged with `epoch_before`.
        let name_idx = hot_table_name_slot_idx("race_db", "race_tbl");
        is.hot.by_name[name_idx].store(Some(Arc::new(HotTableNameSlot {
            bound_ver: 1,
            data_epoch: epoch_before,
            db_l: Arc::clone(&stale_itm.db.name_l),
            tbl_l: Arc::clone(&stale_itm.table_name_l),
            entry: stale_entry.clone(),
        })));
        let id_idx = hot_table_id_slot_idx(500);
        is.hot.by_id[id_idx].store(Some(Arc::new(HotTableIdSlot {
            bound_ver: 1,
            data_epoch: epoch_before,
            table_id: 500,
            entry: stale_entry,
        })));

        // Subsequent readers MUST reject the stale slot automatically and observe id=501 (and None for id=500).
        let got = is
            .table_by_name_resident(&db, &tbl)
            .expect("must see new table")
            .expect("must be resident");
        assert_eq!(got.meta().id, 501);
        assert_eq!(got.meta().revision, 2);
        assert!(
            is.table_by_id_resident_checked(500).unwrap().is_none(),
            "stale id=500 slot must be rejected"
        );
    }

    /// PR-C (#1571 / #560): randomized differential test interleaving concurrent DDL
    /// (add / rename / drop / truncate / add_db / delete_db / gc_old_version), SIEVE evictions
    /// (per-key remove / purge / capacity churn), and hot-slot reads across multiple versions.
    /// Every hot-slot lookup is compared against the authoritative index+SIEVE path, including
    /// exercising the check-to-store race window under real thread contention.
    #[test]
    fn pr_c_hot_slots_randomized_concurrent_differential_ddl_eviction() {
        let data = new_data();
        let db = ci("diffdb");
        data.add_db(
            1,
            DBInfo {
                id: 1,
                name: db.clone(),
                ..Default::default()
            },
        );
        const NUM_NAMES: usize = 8;
        let names: Vec<CIStr> = (0..NUM_NAMES).map(|i| ci(&format!("t{i}"))).collect();
        for (i, n) in names.iter().enumerate() {
            let tid = (i + 1) as i64;
            data.add(
                TableItem {
                    db_name: db.clone(),
                    db_id: 1,
                    table_name: n.clone(),
                    table_id: tid,
                    schema_version: 1,
                    tomb: false,
                },
                make_versioned_table(1, tid, &n.o, 1),
            );
        }

        // Authoritative oracle bypassing `VersionHotCache` entirely.
        let auth_by_name =
            |is: &InfoSchemaV2, db: &CIStr, tbl: &CIStr| -> Option<Option<(i64, u64)>> {
                let itm = is.search_table_item_by_name(&db.l, &tbl.l)?;
                let res = is
                    .data
                    .table_cache
                    .peek(&TableCacheKey {
                        table_id: itm.table_id,
                        schema_version: itm.schema_version,
                    })
                    .map(|t| (t.meta().id, t.meta().revision));
                Some(res)
            };
        let auth_by_id = |is: &InfoSchemaV2, tid: i64| -> Option<Option<(i64, u64)>> {
            let itm = is.search_table_item_by_id(tid)?;
            let res = is
                .data
                .table_cache
                .peek(&TableCacheKey {
                    table_id: itm.table_id,
                    schema_version: itm.schema_version,
                })
                .map(|t| (t.meta().id, t.meta().revision));
            Some(res)
        };

        // Phase 1: deterministic step-by-step randomized differential fuzzing with exact
        // hot-slot vs authoritative comparison after EVERY mutation & eviction step.
        let mut rng = 0x517c_c1b7_2722_0a95u64;
        let mut next_rand = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let mut next_tid = 100i64;
        let mut cur_ver = 1i64;
        let mut snapshots: Vec<Arc<InfoSchemaV2>> = vec![Arc::new(make_is_at(&data, 1, 100))];

        for step in 0..300u64 {
            let op = next_rand() % 7;
            let idx = (next_rand() as usize) % NUM_NAMES;
            let tbl = &names[idx];
            match op {
                0 | 1 => {
                    // Add / replace (truncate-like new table ID) at next version.
                    cur_ver += 1;
                    let tid = next_tid;
                    next_tid += 1;
                    if let Some(prev) = snapshots
                        .last()
                        .unwrap()
                        .search_table_item_by_name(&db.l, &tbl.l)
                    {
                        data.remove(TableItem {
                            db_name: db.clone(),
                            db_id: 1,
                            table_name: tbl.clone(),
                            table_id: prev.table_id,
                            schema_version: cur_ver,
                            tomb: true,
                        });
                    }
                    data.add(
                        TableItem {
                            db_name: db.clone(),
                            db_id: 1,
                            table_name: tbl.clone(),
                            table_id: tid,
                            schema_version: cur_ver,
                            tomb: false,
                        },
                        make_versioned_table(1, tid, &tbl.o, step + 2),
                    );
                    snapshots.push(Arc::new(make_is_at(&data, cur_ver, (cur_ver as u64) * 100)));
                    if snapshots.len() > 6 {
                        snapshots.remove(0);
                    }
                }
                2 => {
                    // Drop table at next version.
                    if let Some(prev) = snapshots
                        .last()
                        .unwrap()
                        .search_table_item_by_name(&db.l, &tbl.l)
                    {
                        cur_ver += 1;
                        data.remove(TableItem {
                            db_name: db.clone(),
                            db_id: 1,
                            table_name: tbl.clone(),
                            table_id: prev.table_id,
                            schema_version: cur_ver,
                            tomb: true,
                        });
                        snapshots.push(Arc::new(make_is_at(
                            &data,
                            cur_ver,
                            (cur_ver as u64) * 100,
                        )));
                        if snapshots.len() > 6 {
                            snapshots.remove(0);
                        }
                    }
                }
                3 => {
                    // Rename table `tbl` -> `dst` at next version.
                    let dst_idx =
                        (idx + 1 + ((next_rand() as usize) % (NUM_NAMES - 1))) % NUM_NAMES;
                    let dst = &names[dst_idx];
                    if let Some(prev) = snapshots
                        .last()
                        .unwrap()
                        .search_table_item_by_name(&db.l, &tbl.l)
                        && snapshots
                            .last()
                            .unwrap()
                            .search_table_item_by_name(&db.l, &dst.l)
                            .is_none()
                    {
                        cur_ver += 1;
                        data.remove(TableItem {
                            db_name: db.clone(),
                            db_id: 1,
                            table_name: tbl.clone(),
                            table_id: prev.table_id,
                            schema_version: cur_ver,
                            tomb: true,
                        });
                        data.add(
                            TableItem {
                                db_name: db.clone(),
                                db_id: 1,
                                table_name: dst.clone(),
                                table_id: prev.table_id,
                                schema_version: cur_ver,
                                tomb: false,
                            },
                            make_versioned_table(1, prev.table_id, &dst.o, step + 2),
                        );
                        snapshots.push(Arc::new(make_is_at(
                            &data,
                            cur_ver,
                            (cur_ver as u64) * 100,
                        )));
                        if snapshots.len() > 6 {
                            snapshots.remove(0);
                        }
                    }
                }
                4 => {
                    // Direct SIEVE eviction of one random table (exercises per-entry `evicted` flag).
                    if let Some(prev) = snapshots
                        .last()
                        .unwrap()
                        .search_table_item_by_name(&db.l, &tbl.l)
                    {
                        data.table_cache.remove(&TableCacheKey {
                            table_id: prev.table_id,
                            schema_version: prev.schema_version,
                        });
                    }
                }
                5 => {
                    // Same-key SIEVE overwrite (exercises `evicted` on displaced EntryMeta).
                    if let Some(prev) = snapshots
                        .last()
                        .unwrap()
                        .search_table_item_by_name(&db.l, &tbl.l)
                    {
                        data.table_cache.set(
                            TableCacheKey {
                                table_id: prev.table_id,
                                schema_version: prev.schema_version,
                            },
                            make_versioned_table(1, prev.table_id, &tbl.o, step + 10_000),
                        );
                    }
                }
                _ => {
                    // GC versions strictly older than the oldest pinned snapshot.
                    let oldest_ver = snapshots.first().unwrap().schema_meta_version();
                    if oldest_ver > 1 {
                        let _ = data.gc_old_version(oldest_ver);
                    }
                }
            }

            // Differential assertion: check EVERY snapshot's hot-slot path twice (cold + hot)
            // against the authoritative oracle on EVERY table name and resident ID.
            for snap in &snapshots {
                for n in &names {
                    let expected = auth_by_name(snap, &db, n);
                    for _pass in 0..2 {
                        let actual = match snap.table_by_name_resident(&db, n) {
                            Ok(Some(t)) => Some(Some((t.meta().id, t.meta().revision))),
                            Ok(None) => Some(None),
                            Err(_) => None,
                        };
                        assert_eq!(
                            actual,
                            expected,
                            "step={step} ver={} name={}: hot-slot diverged from authoritative path",
                            snap.schema_meta_version(),
                            n.o
                        );
                    }
                    if let Some(Some((tid, _))) = expected {
                        let exp_id = auth_by_id(snap, tid);
                        for _pass in 0..2 {
                            let act_id = match snap.table_by_id_resident_checked(tid) {
                                Ok(Some(t)) => Some(Some((t.meta().id, t.meta().revision))),
                                Ok(None) => None,
                                Err(ResidentTableByIdError::NotResident) => Some(None),
                                Err(ResidentTableByIdError::Incompatible(e)) => {
                                    panic!("unexpected 1105: {e}")
                                }
                            };
                            assert_eq!(
                                act_id,
                                exp_id,
                                "step={step} ver={} id={tid}: hot-slot by_id diverged",
                                snap.schema_meta_version()
                            );
                        }
                    }
                }
            }
        }

        // Phase 2: multi-threaded concurrent DDL + SIEVE eviction + hot-slot readers
        // (exercises real check-to-store races and verifies zero panics / zero stale reads once
        // writers quiescent).
        let stop = Arc::new(AtomicBool::new(false));
        let latest = Arc::new(arc_swap::ArcSwap::from(Arc::clone(
            snapshots.last().unwrap(),
        )));
        let mut readers = Vec::new();
        for _ in 0..4 {
            let latest = Arc::clone(&latest);
            let stop = Arc::clone(&stop);
            let db = db.clone();
            let names = names.clone();
            readers.push(std::thread::spawn(move || {
                let mut ops = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let snap = latest.load();
                    for n in &names {
                        if let Ok(Some(t)) = snap.table_by_name_resident(&db, n) {
                            let id = t.meta().id;
                            let _ = snap.table_by_id_resident_checked(id);
                        }
                    }
                    let _ = snap.schema_by_name(&db);
                    ops += 1;
                }
                ops
            }));
        }
        // Concurrent DDL + eviction writer thread.
        for step in 0..250u64 {
            let idx = (next_rand() as usize) % NUM_NAMES;
            let tbl = &names[idx];
            cur_ver += 1;
            let tid = next_tid;
            next_tid += 1;
            if let Some(prev) = latest.load().search_table_item_by_name(&db.l, &tbl.l) {
                data.remove(TableItem {
                    db_name: db.clone(),
                    db_id: 1,
                    table_name: tbl.clone(),
                    table_id: prev.table_id,
                    schema_version: cur_ver,
                    tomb: true,
                });
            }
            data.add(
                TableItem {
                    db_name: db.clone(),
                    db_id: 1,
                    table_name: tbl.clone(),
                    table_id: tid,
                    schema_version: cur_ver,
                    tomb: false,
                },
                make_versioned_table(1, tid, &tbl.o, 100_000 + step),
            );
            if step % 15 == 0 {
                data.table_cache.purge();
            }
            latest.store(Arc::new(make_is_at(&data, cur_ver, (cur_ver as u64) * 100)));
        }
        stop.store(true, Ordering::Relaxed);
        for r in readers {
            assert!(r.join().unwrap() > 0);
        }
        // After writers stop, hot-slot view on final snapshot must match authoritative 100%.
        let final_snap = latest.load();
        for n in &names {
            let expected = auth_by_name(&final_snap, &db, n);
            for _ in 0..2 {
                let actual = match final_snap.table_by_name_resident(&db, n) {
                    Ok(Some(t)) => Some(Some((t.meta().id, t.meta().revision))),
                    Ok(None) => Some(None),
                    Err(_) => None,
                };
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn pr_c_hot_slots_concurrent_same_version_linearizability() {
        // S1 review test: readers pin ONE fixed snapshot `snap` at version `V = 5` while a writer
        // concurrently performs same-version mutations visible at `V` (`data.remove` / `data.add`,
        // `table_cache.set` overwrites with strictly monotonic revisions, `table_cache.remove`,
        // `table_cache.purge`, and `gc_old_version(V)`). Every reader lookup brackets its real
        // hot-slot call with atomic sequence numbers `[seq_before, seq_after]` and asserts the
        // returned result appears in the authoritative locked-path state history over that exact
        // interval — catching any stale check-to-store fill under real multi-threaded races.
        type NameObs = Option<Option<(i64, u64)>>; // None=ErrNotExists, Some(None)=NotResident, Some(Some((tid,rev)))=Hit
        type IdObs = Option<Option<(i64, u64)>>; // None=Ok(None), Some(None)=NotResident, Some(Some((tid,rev)))=Hit

        let make_test_db = |id: i64, name: &str| {
            Arc::new(DBInfo {
                id,
                name: CIStr::new(name),
                state: tidb_model::StatePublic,
                ..Default::default()
            })
        };
        let data = new_data();
        let db = CIStr::new("test");
        data.add_db_arc(1, make_test_db(1, "test"));
        const V: i64 = 5;
        const NUM_NAMES: usize = 6;
        let names: Vec<CIStr> = (0..NUM_NAMES)
            .map(|i| CIStr::new(&format!("lin_t{i}")))
            .collect();

        let mut next_tid: i64 = 500;
        let mut next_rev: u64 = 1;
        // Seed an older version (v=1) so `gc_old_version(V)` has real entries to reclaim, then
        // seed the active version `V`.
        let mut active_tids = Vec::with_capacity(NUM_NAMES);
        for n in &names {
            let old_tid = next_tid;
            next_tid += 1;
            data.add(
                TableItem {
                    db_name: db.clone(),
                    db_id: 1,
                    table_name: n.clone(),
                    table_id: old_tid,
                    schema_version: 1,
                    tomb: false,
                },
                make_versioned_table(1, old_tid, &n.o, next_rev),
            );
            next_rev += 1;

            let tid = next_tid;
            next_tid += 1;
            let rev = next_rev;
            next_rev += 1;
            data.add(
                TableItem {
                    db_name: db.clone(),
                    db_id: 1,
                    table_name: n.clone(),
                    table_id: tid,
                    schema_version: V,
                    tomb: false,
                },
                make_versioned_table(1, tid, &n.o, rev),
            );
            active_tids.push(tid);
        }

        let snap = Arc::new(make_is_at(&data, V, (V as u64) * 100));

        // Authoritative locked oracle bypassing `snap.hot`.
        let auth_name = |n: &CIStr| -> NameObs {
            let itm = snap.search_table_item_by_name(&db.l, &n.l)?;
            let key = TableCacheKey {
                table_id: itm.table_id,
                schema_version: itm.schema_version,
            };
            Some(
                data.table_cache
                    .peek(&key)
                    .map(|t| (t.meta().id, t.meta().revision)),
            )
        };
        let auth_id = |tid: i64| -> IdObs {
            let itm = snap.search_table_item_by_id(tid)?;
            let key = TableCacheKey {
                table_id: itm.table_id,
                schema_version: itm.schema_version,
            };
            Some(
                data.table_cache
                    .peek(&key)
                    .map(|t| (t.meta().id, t.meta().revision)),
            )
        };

        // Append-only per-step allowed-state history indexed by monotonic `write_seq`.
        // `history[seq]` holds the exact set of observations linearizable during step `seq`.
        #[derive(Clone)]
        struct HistStep {
            by_name: [Vec<NameObs>; NUM_NAMES],
            by_id: HashMap<i64, Vec<IdObs>>,
        }

        let snapshot_quiescent = |tids: &[i64]| -> HistStep {
            let by_name = std::array::from_fn(|i| vec![auth_name(&names[i])]);
            let mut by_id = HashMap::with_capacity(tids.len());
            for &tid in tids {
                by_id.insert(tid, vec![auth_id(tid)]);
            }
            HistStep { by_name, by_id }
        };

        let mut tracked_tids: Vec<i64> = active_tids.clone();
        let history = Arc::new(RwLock::new(vec![snapshot_quiescent(&tracked_tids)]));
        let write_seq = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let tracked_tids_shared = Arc::new(RwLock::new(tracked_tids.clone()));

        let mut readers = Vec::new();
        for r_id in 0..4usize {
            let snap = Arc::clone(&snap);
            let db = db.clone();
            let names = names.clone();
            let history = Arc::clone(&history);
            let write_seq = Arc::clone(&write_seq);
            let stop = Arc::clone(&stop);
            let tracked_tids_shared = Arc::clone(&tracked_tids_shared);
            readers.push(std::thread::spawn(move || {
                // Widen the lookup->publish window deterministically on reader threads (test-only
                // hook, zero release overhead) so concurrent same-version writes land inside it.
                let _hook = ScopedHotSlotPrePublishHook::install(|| {
                    std::thread::sleep(Duration::from_micros(50));
                });
                let mut checks = 0u64;
                let mut x = (r_id as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                while !stop.load(Ordering::Relaxed) {
                    x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                    let idx = (x as usize) % NUM_NAMES;
                    let n = &names[idx];

                    // Real hot-slot lookup by name, bracketed by [seq_before, seq_after].
                    let seq_before = write_seq.load(Ordering::Acquire);
                    let actual: NameObs = match snap.table_by_name_resident(&db, n) {
                        Ok(Some(t)) => Some(Some((t.meta().id, t.meta().revision))),
                        Ok(None) => Some(None),
                        Err(_) => None,
                    };
                    let seq_after = write_seq.load(Ordering::Acquire);
                    {
                        let h = history.read();
                        let valid = (seq_before..=seq_after)
                            .any(|s| h[s].by_name[idx].contains(&actual));
                        assert!(
                            valid,
                            "non-linearizable hot-slot by_name read on {}: actual={actual:?}, bracket=[{seq_before}..={seq_after}]",
                            n.o
                        );
                    }
                    checks += 1;

                    // Real hot-slot lookup by id on a tracked table ID, bracketed by [seq_before, seq_after].
                    let tid = {
                        let ts = tracked_tids_shared.read();
                        ts[(x as usize >> 8) % ts.len()]
                    };
                    let seq_before = write_seq.load(Ordering::Acquire);
                    let actual_id: IdObs = match snap.table_by_id_resident_checked(tid) {
                        Ok(Some(t)) => Some(Some((t.meta().id, t.meta().revision))),
                        Ok(None) => None,
                        Err(ResidentTableByIdError::NotResident) => Some(None),
                        Err(ResidentTableByIdError::Incompatible(e)) => {
                            panic!("unexpected 1105: {e}")
                        }
                    };
                    let seq_after = write_seq.load(Ordering::Acquire);
                    {
                        let h = history.read();
                        let valid = (seq_before..=seq_after).any(|s| {
                            h[s].by_id
                                .get(&tid)
                                .is_some_and(|v| v.contains(&actual_id))
                        });
                        assert!(
                            valid,
                            "non-linearizable hot-slot by_id read on tid={tid}: actual={actual_id:?}, bracket=[{seq_before}..={seq_after}]"
                        );
                    }
                    checks += 1;
                }
                checks
            }));
        }

        // Helper: push a transition step BEFORE mutating, run `op`, then push the exact quiescent
        // post-state step AFTER mutating.
        let push_step = |step: HistStep| {
            let mut h = history.write();
            h.push(step);
            let new_seq = h.len() - 1;
            write_seq.store(new_seq, Ordering::Release);
        };

        let mut rng: u64 = 0x5601_5811_beef_cafe;
        for step in 0..400u64 {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let idx = (rng as usize) % NUM_NAMES;
            let n = &names[idx];
            match (rng >> 8) % 6 {
                0 => {
                    // Same-version `table_cache.set` overwrite with a fresh monotonic revision.
                    if let Some(prev) = snap.search_table_item_by_name(&db.l, &n.l) {
                        let rev = next_rev;
                        next_rev += 1;
                        let mut trans = snapshot_quiescent(&tracked_tids);
                        trans.by_name[idx].push(Some(Some((prev.table_id, rev))));
                        trans
                            .by_id
                            .entry(prev.table_id)
                            .or_default()
                            .push(Some(Some((prev.table_id, rev))));
                        push_step(trans);

                        data.table_cache.set(
                            TableCacheKey {
                                table_id: prev.table_id,
                                schema_version: prev.schema_version,
                            },
                            make_versioned_table(1, prev.table_id, &n.o, rev),
                        );
                        push_step(snapshot_quiescent(&tracked_tids));
                    }
                }
                1 => {
                    // Same-version `data.remove` (tombstone at V).
                    if let Some(prev) = snap.search_table_item_by_name(&db.l, &n.l) {
                        let mut trans = snapshot_quiescent(&tracked_tids);
                        trans.by_name[idx].push(Some(None));
                        trans.by_name[idx].push(None);
                        let id_vec = trans.by_id.entry(prev.table_id).or_default();
                        id_vec.push(Some(None));
                        id_vec.push(None);
                        push_step(trans);

                        data.remove(TableItem {
                            db_name: db.clone(),
                            db_id: 1,
                            table_name: n.clone(),
                            table_id: prev.table_id,
                            schema_version: V,
                            tomb: true,
                        });
                        push_step(snapshot_quiescent(&tracked_tids));
                    }
                }
                2 => {
                    // Same-version `data.add` with a brand-new `(tid, rev)` at V.
                    let tid = next_tid;
                    next_tid += 1;
                    let rev = next_rev;
                    next_rev += 1;
                    tracked_tids.push(tid);
                    let mut trans = snapshot_quiescent(&tracked_tids);
                    trans.by_name[idx].push(Some(None));
                    trans.by_name[idx].push(Some(Some((tid, rev))));
                    let id_vec = trans.by_id.entry(tid).or_default();
                    id_vec.push(None);
                    id_vec.push(Some(None));
                    id_vec.push(Some(Some((tid, rev))));
                    push_step(trans);
                    tracked_tids_shared.write().push(tid);

                    data.add(
                        TableItem {
                            db_name: db.clone(),
                            db_id: 1,
                            table_name: n.clone(),
                            table_id: tid,
                            schema_version: V,
                            tomb: false,
                        },
                        make_versioned_table(1, tid, &n.o, rev),
                    );
                    push_step(snapshot_quiescent(&tracked_tids));
                }
                3 => {
                    // Single-entry SIEVE eviction (`table_cache.remove`).
                    if let Some(prev) = snap.search_table_item_by_name(&db.l, &n.l) {
                        let mut trans = snapshot_quiescent(&tracked_tids);
                        trans.by_name[idx].push(Some(None));
                        trans
                            .by_id
                            .entry(prev.table_id)
                            .or_default()
                            .push(Some(None));
                        push_step(trans);

                        data.table_cache.remove(&TableCacheKey {
                            table_id: prev.table_id,
                            schema_version: prev.schema_version,
                        });
                        push_step(snapshot_quiescent(&tracked_tids));
                    }
                }
                4 => {
                    // Full SIEVE `purge()` (evicts all resident entries concurrently with readers).
                    let mut trans = snapshot_quiescent(&tracked_tids);
                    for i in 0..NUM_NAMES {
                        if trans.by_name[i][0].is_some() {
                            trans.by_name[i].push(Some(None));
                        }
                    }
                    for v in trans.by_id.values_mut() {
                        if v[0].is_some() {
                            v.push(Some(None));
                        }
                    }
                    push_step(trans);

                    data.table_cache.purge();
                    push_step(snapshot_quiescent(&tracked_tids));
                }
                _ => {
                    // `gc_old_version(V)`: removes `< V` entries and MUST NOT disturb `V` lookups.
                    let trans = snapshot_quiescent(&tracked_tids);
                    push_step(trans);
                    let _ = data.gc_old_version(V);
                    push_step(snapshot_quiescent(&tracked_tids));
                }
            }
            if step % 20 == 0 {
                std::thread::yield_now();
            }
        }

        stop.store(true, Ordering::Relaxed);
        let total_checks: u64 = readers.into_iter().map(|h| h.join().unwrap()).sum();
        assert!(
            total_checks > 1000,
            "expected substantial concurrent checks, got {total_checks}"
        );

        // S3 check: after eviction, probing the hot slot eagerly releases its `Arc<SieveEntryRef>`.
        let clean_data = new_data();
        clean_data.add_db_arc(1, make_test_db(1, "test"));
        let t_name = CIStr::new("evict_drop");
        let tbl = make_versioned_table(1, 9001, "evict_drop", 1);
        let weak_tbl = Arc::downgrade(&tbl);
        clean_data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: t_name.clone(),
                table_id: 9001,
                schema_version: 1,
                tomb: false,
            },
            tbl,
        );
        let clean_snap = make_is_at(&clean_data, 1, 100);
        // Populate both by_name and by_id hot slots.
        assert!(
            clean_snap
                .table_by_name_resident(&db, &t_name)
                .unwrap()
                .is_some()
        );
        assert!(
            clean_snap
                .table_by_id_resident_checked(9001)
                .unwrap()
                .is_some()
        );
        // Evict from SIEVE, then probe both hot slots -> eager compare_and_swap clears both slots
        // so the evicted TableRef is immediately dropped (`weak_tbl.upgrade().is_none()`).
        clean_snap.evict_table(&db, &t_name);
        assert!(
            clean_snap
                .table_by_name_resident(&db, &t_name)
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            clean_snap.table_by_id_resident_checked(9001),
            Err(ResidentTableByIdError::NotResident)
        ));
        assert!(
            weak_tbl.upgrade().is_none(),
            "evicted table Arc must be released eagerly once hot slots observe eviction"
        );

        // Deterministic pre-publish race test (catches Mutant C on BOTH `by_name` and `by_id`
        // independently with zero timing dependence): seed `(old_tid, schema_version = 4)` (rev 10)
        // while the reader pins `race_snap` at `schema_version = 5`. Inside the lookup->publish
        // hook, `data.add` inserts an ALTER at `schema_version = 5` (rev 20) under cache key
        // `(old_tid, 5)`. Because the old SIEVE entry `(old_tid, 4)` is NOT evicted
        // (`entry.is_evicted() == false`), ONLY `epoch_before` guards against publishing rev 10
        // under the post-mutation epoch.
        for by_id_mode in [false, true] {
            let race_data = new_data();
            race_data.add_db_arc(1, make_test_db(1, "test"));
            let r_name = CIStr::new("det_race_t");
            let old_tid = 9100i64;
            race_data.add(
                TableItem {
                    db_name: db.clone(),
                    db_id: 1,
                    table_name: r_name.clone(),
                    table_id: old_tid,
                    schema_version: 4,
                    tomb: false,
                },
                make_versioned_table(1, old_tid, "det_race_t", 10),
            );
            let race_snap = make_is_at(&race_data, 5, 500);

            let fired = Arc::new(AtomicBool::new(false));
            let fired_c = Arc::clone(&fired);
            let data_c = Arc::clone(&race_data);
            let db_c = db.clone();
            let name_c = r_name.clone();
            {
                let _hook = ScopedHotSlotPrePublishHook::install(move || {
                    if fired_c.swap(true, Ordering::AcqRel) {
                        return;
                    }
                    // ALTER at snapshot's own version (v5): cache key `(old_tid, 5)` leaves
                    // `(old_tid, 4)` unevicted in SIEVE, so only `epoch_before` catches this race.
                    data_c.add(
                        TableItem {
                            db_name: db_c.clone(),
                            db_id: 1,
                            table_name: name_c.clone(),
                            table_id: old_tid,
                            schema_version: 5,
                            tomb: false,
                        },
                        make_versioned_table(1, old_tid, "det_race_t", 20),
                    );
                });

                // First lookup observes pre-ALTER v4 entry (rev 10); hook adds v5 entry (rev 20)
                // BEFORE hot-slot publish runs.
                if by_id_mode {
                    let first = race_snap
                        .table_by_id_resident_checked(old_tid)
                        .unwrap()
                        .unwrap();
                    assert_eq!(first.meta().revision, 10);
                } else {
                    let first = race_snap
                        .table_by_name_resident(&db, &r_name)
                        .unwrap()
                        .unwrap();
                    assert_eq!(first.meta().revision, 10);
                }
            }
            assert!(
                fired.load(Ordering::Acquire),
                "pre-publish hook must have fired"
            );

            // Second lookup (now that v5 ALTER is committed): MUST observe rev 20, never stale rev 10!
            if by_id_mode {
                let second = race_snap
                    .table_by_id_resident_checked(old_tid)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    second.meta().revision,
                    20,
                    "by_id hot slot must reject pre-publish stale entry (got rev={})",
                    second.meta().revision
                );
            } else {
                let second = race_snap
                    .table_by_name_resident(&db, &r_name)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    second.meta().revision,
                    20,
                    "by_name hot slot must reject pre-publish stale entry (got rev={})",
                    second.meta().revision
                );
            }
        }
    }

    // ------------------------------------------------------------ S6b generational CoW tests

    fn make_full_load_db(
        db_id: i64,
        db_name: &str,
        tables: &[(i64, &str)],
        name_only: &[(i64, &str)],
    ) -> DBInfo {
        let deprecated_tables: Vec<Arc<TableInfo>> = tables
            .iter()
            .map(|&(tid, name)| {
                Arc::new(TableInfo {
                    id: tid,
                    dbid: db_id,
                    name: ci(name),
                    state: tidb_model::StatePublic,
                    version: 5,
                    ..Default::default()
                })
            })
            .collect();
        let name2_id: BTreeMap<String, i64> = name_only
            .iter()
            .map(|&(tid, name)| (name.to_owned(), tid))
            .collect();
        let mut di = DBInfo {
            id: db_id,
            name: ci(db_name),
            state: tidb_model::StatePublic,
            ..Default::default()
        };
        if !deprecated_tables.is_empty() {
            di.deprecated.tables = Some(deprecated_tables);
        }
        if !name2_id.is_empty() {
            di.table_name2_id = Some(name2_id);
        }
        di
    }

    /// S6b §10.4: verifies `Builder::init_with_db_infos` stages all DBs/tables off-lock with
    /// `0` `mutation_epoch` increments during build and **exactly `1`** at the atomic swap,
    /// preserving `#1581` `VersionHotCache` hits for concurrent fixed-snapshot readers.
    #[test]
    fn s6b_full_reload_mutation_epoch_zero_during_build_one_at_swap() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let data = new_data();

        let build_dbs = |id_offset: i64| -> Vec<DBInfo> {
            let mut dbs = Vec::with_capacity(20);
            for d in 0..20i64 {
                let mut di = DBInfo {
                    id: d + 1,
                    name: ci(&format!("db_{d:02}")),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                };
                di.deprecated.tables = Some(vec![Arc::new(TableInfo {
                    id: id_offset + d * 1000,
                    dbid: d + 1,
                    name: ci("hot_tbl"),
                    state: tidb_model::StatePublic,
                    version: 5,
                    ..Default::default()
                })]);
                di.table_name2_id = Some(
                    (1..200i64)
                        .map(|t| (format!("tbl_{t:03}"), id_offset + d * 1000 + t))
                        .collect(),
                );
                dbs.push(di);
            }
            dbs
        };

        // Initial full load at v1 (20 DBs x 200 tables = 4,000 tables).
        let epoch_0 = data.mutation_epoch_for_test();
        let is_v1 = rt.block_on(async {
            let mut b = crate::builder::new_builder(None, None, Arc::clone(&data));
            b.init_with_db_infos(build_dbs(100_000), vec![], vec![], 1)
                .await
                .unwrap();
            b.build(10).await
        });
        assert_eq!(
            data.mutation_epoch_for_test() - epoch_0,
            1,
            "initial 4,000-table full load must bump mutation_epoch exactly once"
        );

        // Warm `#1581` hot slots on `is_v1`.
        let db0 = ci("db_00");
        let hot = ci("hot_tbl");
        assert_eq!(
            is_v1
                .table_by_name_resident(&db0, &hot)
                .unwrap()
                .unwrap()
                .meta()
                .id,
            100_000
        );
        assert_eq!(
            is_v1
                .table_by_id_resident_checked(100_000)
                .unwrap()
                .unwrap()
                .meta()
                .id,
            100_000
        );
        assert!(is_v1.schema_by_name(&db0).is_some());

        // Spawn a concurrent pinned v1 reader while executing a second 4,000-table full reload at v2.
        let epoch_before_v2 = data.mutation_epoch_for_test();
        let done = Arc::new(AtomicBool::new(false));
        let max_seen_epoch = Arc::new(AtomicU64::new(epoch_before_v2));
        let reader = {
            let is_v1 = is_v1.clone();
            let data = Arc::clone(&data);
            let done = Arc::clone(&done);
            let max_seen_epoch = Arc::clone(&max_seen_epoch);
            std::thread::spawn(move || {
                let mut reads = 0usize;
                while !done.load(Ordering::Acquire) || reads < 200 {
                    let ep = data.mutation_epoch_for_test();
                    max_seen_epoch.fetch_max(ep, Ordering::Relaxed);
                    // Epoch may only be `epoch_before_v2` (during build) or `epoch_before_v2 + 1` (after swap).
                    assert!(
                        ep == epoch_before_v2 || ep == epoch_before_v2 + 1,
                        "unexpected intermediate mutation_epoch {ep} (before={epoch_before_v2})"
                    );
                    let t = is_v1
                        .table_by_name_resident(&ci("db_00"), &ci("hot_tbl"))
                        .unwrap()
                        .unwrap();
                    assert_eq!(t.meta().id, 100_000);
                    assert_eq!(
                        is_v1.table_item_by_id(100_001).unwrap().table_name.l,
                        "tbl_001"
                    );
                    reads += 1;
                }
                reads
            })
        };

        let is_v2 = rt.block_on(async {
            let mut b = crate::builder::new_builder(None, None, Arc::clone(&data));
            b.init_with_db_infos(build_dbs(200_000), vec![], vec![], 2)
                .await
                .unwrap();
            b.build(20).await
        });
        done.store(true, Ordering::Release);
        let reads = reader.join().unwrap();
        assert!(reads >= 200);
        assert_eq!(
            data.mutation_epoch_for_test() - epoch_before_v2,
            1,
            "second 4,000-table full reload must bump mutation_epoch 0 times during build and 1 time at swap"
        );
        assert_eq!(
            is_v2
                .table_by_name_resident(&db0, &hot)
                .unwrap()
                .unwrap()
                .meta()
                .id,
            200_000
        );
        assert_eq!(
            is_v1
                .table_by_name_resident(&db0, &hot)
                .unwrap()
                .unwrap()
                .meta()
                .id,
            100_000
        );
    }

    /// S6b §10.4: older full-load middle/tail generation insertion (`[G_200, G_100]` with `G_150`
    /// and `G_50`), visibility across all intervals, `#195` GC anchor truncation, and
    /// `gens_insert_seq` aborting an in-flight compaction.
    #[test]
    fn s6b_older_full_load_middle_and_tail_gen_visibility_gc_and_compaction() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let data = new_data();
        let full = |ver: i64, dbs: Vec<DBInfo>| {
            let data = Arc::clone(&data);
            rt.block_on(async move {
                let mut b = crate::builder::new_builder(None, None, data);
                b.init_with_db_infos(dbs, vec![], vec![], ver)
                    .await
                    .unwrap();
                b.build(ver as u64 * 10).await
            })
        };

        // 1. G_100 (a=101, b=102) + delta DDLs (v120 a_alt=101, v160 c=103) + G_200 (a_200=201, c=103, d=204).
        let _is100 = full(
            100,
            vec![make_full_load_db(1, "d", &[(101, "a"), (102, "b")], &[])],
        );
        data.add(
            TableItem {
                db_name: ci("d"),
                db_id: 1,
                table_name: ci("a"),
                table_id: 101,
                schema_version: 120,
                tomb: false,
            },
            make_versioned_table(1, 101, "a", 120),
        );
        data.add(
            TableItem {
                db_name: ci("d"),
                db_id: 1,
                table_name: ci("c"),
                table_id: 103,
                schema_version: 160,
                tomb: false,
            },
            make_versioned_table(1, 103, "c", 160),
        );
        let _is200 = full(
            200,
            vec![make_full_load_db(
                1,
                "d",
                &[(201, "a_200"), (103, "c"), (204, "d")],
                &[],
            )],
        );
        assert_eq!(data.generation_count(), 2);

        // 2. Insert middle generation G_150 and tail generation G_50.
        let _is150 = full(
            150,
            vec![make_full_load_db(
                1,
                "d",
                &[(151, "a_150"), (152, "mid_only")],
                &[],
            )],
        );
        let _is50 = full(50, vec![make_full_load_db(1, "d", &[(51, "t_50")], &[])]);
        assert_eq!(data.generation_count(), 4);
        let gen_vers: Vec<i64> = data
            .index
            .load()
            .gens
            .iter()
            .map(|g| g.base_version)
            .collect();
        assert_eq!(gen_vers, vec![200, 150, 100, 50]);

        let view = |ver: i64| {
            let mut is = new_info_schema_v2(None, None, Arc::clone(&data));
            Arc::make_mut(&mut is.misc).schema_meta_version = ver;
            is
        };

        // Visibility across every interval:
        let v200 = view(200);
        assert!(v200.table_item_by_id(201).is_some());
        assert!(v200.table_item_by_id(152).is_none());
        let v160 = view(160);
        assert!(v160.table_item_by_id(151).is_some());
        assert!(v160.table_item_by_id(152).is_some());
        assert!(v160.table_item_by_id(103).is_some()); // delta at 160 overlays G_150!
        assert!(v160.table_item_by_id(102).is_none()); // G_100 masked by G_150!
        let v150 = view(150);
        assert!(v150.table_item_by_id(151).is_some());
        assert!(v150.table_item_by_id(103).is_none());
        let v120 = view(120);
        assert_eq!(
            v120.table_by_id_resident_checked(101)
                .unwrap()
                .unwrap()
                .meta()
                .revision,
            120
        );
        assert!(v120.table_item_by_id(102).is_some());
        let v50 = view(50);
        assert!(v50.table_item_by_id(51).is_some());
        assert!(v50.table_item_by_id(101).is_none());

        // 3. #195 GC anchor truncation across arbitrary ordered gens:
        let _ = data.gc_old_version(40); // < gens.last() (50): keeps all 4 gens!
        assert_eq!(data.generation_count(), 4);
        assert!(v50.table_item_by_id(51).is_some());

        let _ = data.gc_old_version(150); // keeps [G_200, G_150], drops G_100 & G_50!
        let gen_vers: Vec<i64> = data
            .index
            .load()
            .gens
            .iter()
            .map(|g| g.base_version)
            .collect();
        assert_eq!(gen_vers, vec![200, 150]);
        assert!(v160.table_item_by_id(152).is_some());
        assert!(v160.table_item_by_id(103).is_some());

        let _ = data.gc_old_version(200); // keeps only [G_200]!
        let gen_vers: Vec<i64> = data
            .index
            .load()
            .gens
            .iter()
            .map(|g| g.base_version)
            .collect();
        assert_eq!(gen_vers, vec![200]);

        // 4. Interaction with compaction: concurrent older middle generation insert bumps
        //    `gens_insert_seq` and forces compaction to abort and retry safely.
        data.add(
            TableItem {
                db_name: ci("d"),
                db_id: 1,
                table_name: ci("post_200"),
                table_id: 210,
                schema_version: 210,
                tomb: false,
            },
            make_versioned_table(1, 210, "post_200", 210),
        );
        data.set_delta_compact_config(1, Duration::ZERO);
        let injected = Arc::new(AtomicBool::new(false));
        {
            let data_c = Arc::clone(&data);
            let injected_c = Arc::clone(&injected);
            *data.compact_mid_scan_hook.lock() = Some(Arc::new(move |shard| {
                if shard == 0 && !injected_c.swap(true, Ordering::AcqRel) {
                    // Insert an older generation G_180 mid-compaction.
                    data_c.reset_before_full_load(180);
                }
            }));
        }
        let outcome = data.try_compact_delta();
        *data.compact_mid_scan_hook.lock() = None;
        // Mid-scan insertion of G_180 raised `gens` to `[200, 180]` (at MAX_LIVE_GENERATIONS=2),
        // so compaction skips instead of stacking a 3rd generation (M3).
        assert_eq!(outcome, CompactOutcome::SkippedGenerationCap);
        // Once GC trims G_180 back to 1 generation, compaction succeeds cleanly.
        data.gc_old_version(200);
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 210 }
        );
        let gen_vers: Vec<i64> = data
            .index
            .load()
            .gens
            .iter()
            .map(|g| g.base_version)
            .collect();
        assert_eq!(gen_vers, vec![210, 200]);
    }

    /// S6b §10.4: deterministic compaction race-guard verification:
    /// - (A) Late `<= compact_ver` external diff triggers `stale_write_seq` abort & retry so the
    ///   late diff is NEVER shadowed; retry exhaustion arms `last_compact_attempt_at` cooldown,
    ///   increments `compaction_aborts`, and `CompactionGuard` clears `active_compact_ver`/`compacting`.
    /// - (B) Sustained forward `> compact_ver` DDLs + concurrent `GCOldVersion` draining during
    ///   compaction succeed in 1 pass (ZERO GC livelock, S2), preserve all forward DDLs, and
    ///   produce exact `entries_above_latest_base` and 0-lock `shard_max_ver < floor_ver`.
    #[test]
    fn s6b_compaction_race_guards_late_diff_forward_ddl_concurrent_gc_and_cooldown() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let data = new_data();
        let _is1 = rt.block_on(async {
            let mut b = crate::builder::new_builder(None, None, Arc::clone(&data));
            b.init_with_db_infos(
                vec![make_full_load_db(1, "d", &[(100, "base_t")], &[])],
                vec![],
                vec![],
                1,
            )
            .await
            .unwrap();
            b.build(10).await
        });

        // Subtest A1: late `<= compact_ver` diff injected mid-scan on attempt 0 -> retry succeeds on attempt 1.
        for v in 2..=20i64 {
            data.add(
                TableItem {
                    db_name: ci("d"),
                    db_id: 1,
                    table_name: ci(&format!("t_{v}")),
                    table_id: 1000 + v,
                    schema_version: v,
                    tomb: false,
                },
                make_versioned_table(1, 1000 + v, &format!("t_{v}"), v as u64),
            );
        }
        data.set_delta_compact_config(1, Duration::ZERO);
        let late_injected = Arc::new(AtomicBool::new(false));
        {
            let data_c = Arc::clone(&data);
            let late_c = Arc::clone(&late_injected);
            *data.compact_mid_scan_hook.lock() = Some(Arc::new(move |shard| {
                if shard == 1 && !late_c.swap(true, Ordering::AcqRel) {
                    // Inject a late external diff with ver=15 <= compact_ver=20!
                    data_c.add(
                        TableItem {
                            db_name: ci("d"),
                            db_id: 1,
                            table_name: ci("late_tbl"),
                            table_id: 9999,
                            schema_version: 15,
                            tomb: false,
                        },
                        make_versioned_table(1, 9999, "late_tbl", 15),
                    );
                }
            }));
        }
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 20 }
        );
        *data.compact_mid_scan_hook.lock() = None;
        assert_eq!(data.compaction_aborts(), 1);
        let mut is20 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is20.misc).schema_meta_version = 20;
        assert!(
            is20.table_item_by_id(9999).is_some(),
            "late <= compact_ver diff must NEVER be shadowed by compacted BaseIndex(20)"
        );

        // Subtest A2: persistent late diffs exhaust retries -> AbortedRetriesExhausted, cooldown armed,
        // CompactionGuard resets `active_compact_ver` & `compacting`.
        data.add(
            TableItem {
                db_name: ci("d"),
                db_id: 1,
                table_name: ci("t_25"),
                table_id: 1025,
                schema_version: 25,
                tomb: false,
            },
            make_versioned_table(1, 1025, "t_25", 25),
        );
        let aborts_before = data.compaction_aborts();
        data.set_delta_compact_config(1, Duration::from_secs(60));
        // Clear previous attempt timestamp so this call actually enters the retry loop.
        data.reload_write_mu.lock().last_compact_attempt_at = None;
        // Drain superseded v10 gen so gens.len() == 1 before subtest A2.
        data.gc_old_version(20);
        assert_eq!(data.generation_count(), 1);
        let inject_seq = Arc::new(AtomicUsize::new(0));
        {
            let data_c = Arc::clone(&data);
            let seq_c = Arc::clone(&inject_seq);
            *data.compact_mid_scan_hook.lock() = Some(Arc::new(move |shard| {
                if shard == 0 {
                    let n = seq_c.fetch_add(1, Ordering::Relaxed) as i64;
                    data_c.add(
                        TableItem {
                            db_name: ci("d"),
                            db_id: 1,
                            table_name: ci(&format!("storm_{n}")),
                            table_id: 8000 + n,
                            schema_version: 22,
                            tomb: false,
                        },
                        make_versioned_table(1, 8000 + n, &format!("storm_{n}"), 22),
                    );
                }
            }));
        }
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::AbortedRetriesExhausted
        );
        *data.compact_mid_scan_hook.lock() = None;
        assert_eq!(
            data.compaction_aborts() - aborts_before,
            (DELTA_COMPACT_MAX_RETRIES + 1) as u64
        );
        assert!(!data.compacting.load(Ordering::Acquire));
        assert!(data.reload_write_mu.lock().active_compact_ver.is_none());
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::SkippedCooldown,
            "aborted compaction attempt must arm last_compact_attempt_at cooldown (S1)"
        );

        // Subtest B: sustained forward > compact_ver DDLs + concurrent GCOldVersion during compaction
        // MUST converge in 1 pass (0 aborts, zero GC livelock, S2).
        for v in 26..=30i64 {
            data.add(
                TableItem {
                    db_name: ci("d"),
                    db_id: 1,
                    table_name: ci(&format!("t_{v}")),
                    table_id: 1000 + v,
                    schema_version: v,
                    tomb: false,
                },
                make_versioned_table(1, 1000 + v, &format!("t_{v}"), v as u64),
            );
        }
        data.set_delta_compact_config(1, Duration::ZERO);
        let aborts_before_b = data.compaction_aborts();
        let fwd_fired = Arc::new(AtomicBool::new(false));
        {
            let data_c = Arc::clone(&data);
            let fwd_c = Arc::clone(&fwd_fired);
            *data.compact_mid_scan_hook.lock() = Some(Arc::new(move |shard| {
                if shard == 2 && !fwd_c.swap(true, Ordering::AcqRel) {
                    // Inject forward DDLs v31..=35 (> compact_ver = 30) AND run concurrent GC!
                    for fv in 31..=35i64 {
                        data_c.add(
                            TableItem {
                                db_name: ci(&format!("fwd_db_{fv}")),
                                db_id: fv,
                                table_name: ci("ft"),
                                table_id: 2000 + fv,
                                schema_version: fv,
                                tomb: false,
                            },
                            make_versioned_table(fv, 2000 + fv, "ft", fv as u64),
                        );
                    }
                    // Concurrent GC at v20 (drops G_1) and v32 (prunes old delta entries <= 32).
                    let _ = data_c.gc_old_version(20);
                    let _ = data_c.gc_old_version(32);
                }
            }));
        }
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 30 }
        );
        *data.compact_mid_scan_hook.lock() = None;
        assert_eq!(
            data.compaction_aborts(),
            aborts_before_b,
            "forward DDLs + concurrent GC must NOT abort compaction (zero livelock, S2)"
        );
        assert_eq!(
            data.delta_entries_above_latest_base(),
            5,
            "entries_above_latest_base must equal exact count of forward > 30 writes"
        );
        let mut is35 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is35.misc).schema_meta_version = 35;
        for fv in 31..=35i64 {
            assert!(is35.table_item_by_id(2000 + fv).is_some());
        }
        let mut is30 = new_info_schema_v2(None, None, Arc::clone(&data));
        Arc::make_mut(&mut is30.misc).schema_meta_version = 30;
        assert!(is30.table_item_by_id(1030).is_some());
        assert!(is30.table_item_by_id(2031).is_none());

        // GC up to v30 sweeps all <= 30 delta entries; untouched shards immediately have max_ver < 30.
        let _ = data.gc_old_version(30);
        assert_eq!(data.generation_count(), 1);
        assert_eq!(data.delta_entry_count(), 5);
        let untouched_shard = crate::index_v2::name_shard("d");
        assert!(
            data.index.load().delta.by_name_shard_max_ver[untouched_shard].load(Ordering::Acquire)
                < 30
        );
    }

    /// S6b §10.4: verifies that SIEVE entries still live in a compacted `BaseIndex` (carrying
    /// an older `item.schema_version < base_version`) are NOT wrongly evicted on generation GC,
    /// while a table altered/dropped in `delta` IS evicted immediately on `gc_old_version`.
    #[test]
    fn s6b_sieve_preserves_compacted_live_keys_and_evicts_superseded_ones() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let data = new_data();
        let _is1 = rt.block_on(async {
            let mut b = crate::builder::new_builder(None, None, Arc::clone(&data));
            b.init_with_db_infos(
                vec![make_full_load_db(
                    1,
                    "test",
                    &[(101, "keep_t"), (102, "alter_t")],
                    &[],
                )],
                vec![],
                vec![],
                1,
            )
            .await
            .unwrap();
            b.build(10).await
        });
        assert!(
            data.table_cache
                .get(&TableCacheKey {
                    table_id: 101,
                    schema_version: 1
                })
                .is_some()
        );
        assert!(
            data.table_cache
                .get(&TableCacheKey {
                    table_id: 102,
                    schema_version: 1
                })
                .is_some()
        );

        // Add unrelated table at v5 and compact to BaseIndex(5): keep_t & alter_t keep item.schema_version == 1.
        data.add(
            TableItem {
                db_name: ci("test"),
                db_id: 1,
                table_name: ci("other_t"),
                table_id: 103,
                schema_version: 5,
                tomb: false,
            },
            make_versioned_table(1, 103, "other_t", 5),
        );
        data.set_delta_compact_config(1, Duration::ZERO);
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 5 }
        );
        let _ = data.gc_old_version(5);
        assert_eq!(data.generation_count(), 1);
        assert_eq!(data.delta_entry_count(), 0);
        // Untouched tables in compacted BaseIndex(5) MUST remain resident in SIEVE!
        assert!(
            data.table_cache
                .get(&TableCacheKey {
                    table_id: 101,
                    schema_version: 1
                })
                .is_some(),
            "live untouched table in compacted BaseIndex must stay in SIEVE after GC"
        );
        assert!(
            data.table_cache
                .get(&TableCacheKey {
                    table_id: 102,
                    schema_version: 1
                })
                .is_some()
        );

        // Alter `alter_t` at v8 and GC at v8: old `(102, 1)` MUST be evicted immediately!
        data.add(
            TableItem {
                db_name: ci("test"),
                db_id: 1,
                table_name: ci("alter_t"),
                table_id: 102,
                schema_version: 8,
                tomb: false,
            },
            make_versioned_table(1, 102, "alter_t", 8),
        );
        let _ = data.gc_old_version(8);
        assert!(
            data.table_cache
                .get(&TableCacheKey {
                    table_id: 102,
                    schema_version: 1
                })
                .is_none(),
            "superseded BaseIndex SIEVE key must be evicted promptly on GC"
        );
        assert!(
            data.table_cache
                .get(&TableCacheKey {
                    table_id: 102,
                    schema_version: 8
                })
                .is_some()
        );
        assert!(
            data.table_cache
                .get(&TableCacheKey {
                    table_id: 101,
                    schema_version: 1
                })
                .is_some()
        );
    }

    /// S6b §10.4: multi-threaded concurrent linearizability stress test running full reloads,
    /// incremental `Data::add`/`remove`, delta compaction, and `gc_old_version` simultaneously
    /// with 4 readers exercising `#1581` hot slots and pinned snapshots.
    #[test]
    fn s6b_concurrent_linearizability_reload_diff_compact_gc_with_hot_slots() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let data = new_data();
        data.set_delta_compact_config(16, Duration::ZERO);

        let mk_snapshot_dbs = |ver: i64| -> Vec<DBInfo> {
            (0..4i64)
                .map(|d| {
                    let mut di = DBInfo {
                        id: d + 1,
                        name: ci(&format!("db_{d}")),
                        state: tidb_model::StatePublic,
                        ..Default::default()
                    };
                    di.deprecated.tables = Some(
                        (0..8i64)
                            .map(|t| {
                                let tid = d * 100 + t + 1;
                                Arc::new(TableInfo {
                                    id: tid,
                                    dbid: d + 1,
                                    name: ci(&format!("t_{t}")),
                                    state: tidb_model::StatePublic,
                                    revision: ver as u64,
                                    version: 5,
                                    ..Default::default()
                                })
                            })
                            .collect(),
                    );
                    di
                })
                .collect()
        };

        let pinned_v1 = Arc::new(rt.block_on(async {
            let mut b = crate::builder::new_builder(None, None, Arc::clone(&data));
            b.init_with_db_infos(mk_snapshot_dbs(1), vec![], vec![], 1)
                .await
                .unwrap();
            b.build(10).await
        }));
        let latest_slot = Arc::new(arc_swap::ArcSwap::from_pointee((*pinned_v1).clone()));
        let done = Arc::new(AtomicBool::new(false));

        // 4 concurrent readers: half pinned on v1 (never GC'd past v1), half tracking latest.
        let readers: Vec<_> = (0..4usize)
            .map(|r| {
                let pinned_v1 = Arc::clone(&pinned_v1);
                let latest_slot = Arc::clone(&latest_slot);
                let done = Arc::clone(&done);
                std::thread::spawn(move || {
                    let mut ops = 0usize;
                    while !done.load(Ordering::Acquire) || ops < 200 {
                        let d = (ops % 4) as i64;
                        let t = ((ops / 4) % 8) as i64;
                        let tid = d * 100 + t + 1;
                        let db = ci(&format!("db_{d}"));
                        let tbl = ci(&format!("t_{t}"));
                        if r < 2 {
                            // Pinned v1 reader must ALWAYS observe rev == 1.
                            let tr = pinned_v1
                                .table_by_name_resident(&db, &tbl)
                                .unwrap()
                                .unwrap();
                            assert_eq!(tr.meta().revision, 1);
                            let tr_id = pinned_v1
                                .table_by_id_resident_checked(tid)
                                .unwrap()
                                .unwrap();
                            assert_eq!(tr_id.meta().revision, 1);
                        } else {
                            let snap = latest_slot.load();
                            let v = snap.schema_meta_version() as u64;
                            let tr = snap.table_by_name_resident(&db, &tbl).unwrap().unwrap();
                            assert!(tr.meta().revision <= v);
                            let list = snap.schema_simple_table_infos(&db).unwrap();
                            assert!(list.len() >= 8);
                        }
                        ops += 1;
                    }
                    ops
                })
            })
            .collect();

        // Background compactor + GC thread (keeps cut_ver == 1 so pinned_v1 stays valid).
        let bg = {
            let data = Arc::clone(&data);
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                while !done.load(Ordering::Acquire) {
                    let _ = data.try_compact_delta();
                    let _ = data.gc_old_version(1);
                    std::thread::yield_now();
                }
            })
        };

        // Writer performs alternating incremental DDLs and full reloads from v2..=80.
        for ver in 2..=80i64 {
            if ver % 20 == 0 {
                let is_new = rt.block_on(async {
                    let mut b = crate::builder::new_builder(None, None, Arc::clone(&data));
                    b.init_with_db_infos(mk_snapshot_dbs(ver), vec![], vec![], ver)
                        .await
                        .unwrap();
                    b.build(ver as u64 * 10).await
                });
                latest_slot.store(Arc::new(is_new));
            } else {
                let d = ver % 4;
                let t = (ver / 4) % 8;
                let tid = d * 100 + t + 1;
                let db = ci(&format!("db_{d}"));
                let tbl = ci(&format!("t_{t}"));
                data.add(
                    TableItem {
                        db_name: db,
                        db_id: d + 1,
                        table_name: tbl.clone(),
                        table_id: tid,
                        schema_version: ver,
                        tomb: false,
                    },
                    make_versioned_table(d + 1, tid, &tbl.o, ver as u64),
                );
                let mut is_new = new_info_schema_v2(None, None, Arc::clone(&data));
                Arc::make_mut(&mut is_new.misc).schema_meta_version = ver;
                latest_slot.store(Arc::new(is_new));
            }
        }

        done.store(true, Ordering::Release);
        bg.join().unwrap();
        for h in readers {
            assert!(h.join().unwrap() >= 200);
        }
        // After pinned_v1 is released, GC at 80 reclaims older generations cleanly.
        let _ = data.gc_old_version(80);
        assert_eq!(data.generation_count(), 1);
    }

    fn make_special_table(id: i64, name: &str, revision: u64, pids: &[i64], ttl: bool) -> TableRef {
        let mut ti = TableInfo {
            id,
            name: ci(name),
            revision,
            state: tidb_model::StatePublic,
            ..Default::default()
        };
        if !pids.is_empty() {
            ti.partition = Some(Box::new(tidb_model::PartitionInfo {
                enable: true,
                definitions: pids
                    .iter()
                    .enumerate()
                    .map(|(i, &pid)| {
                        Some(PartitionDefinition {
                            id: pid,
                            name: ci(&format!("p{i}")),
                            ..Default::default()
                        })
                    })
                    .collect(),
                ..Default::default()
            }));
        }
        if ttl {
            ti.ttl_info = Some(Box::new(tidb_model::TTLInfo {
                enable: true,
                ..Default::default()
            }));
        }
        crate::table::table_from_meta(crate::autoid::Allocators::default(), Arc::new(ti)).unwrap()
    }

    fn make_is_at_s6a(data: &Arc<Data>, ver: i64) -> InfoSchemaV2 {
        let mut is = new_info_schema_v2(None, None, Arc::clone(data));
        Arc::make_mut(&mut is.misc).schema_meta_version = ver;
        is
    }

    type SpecialTablesSnapshot = Vec<(String, Vec<(i64, String, u64)>)>;

    fn snapshot_special_tables(data: &Arc<Data>, ver: i64) -> SpecialTablesSnapshot {
        let is = make_is_at_s6a(data, ver);
        is.list_tables_with_special_attribute(|_| true)
            .into_iter()
            .map(|r| {
                let tbls = r
                    .table_infos
                    .into_iter()
                    .map(|t| (t.id, t.name.l.clone(), t.revision))
                    .collect();
                (r.db_name.l, tbls)
            })
            .collect()
    }

    fn snapshot_pid_map(data: &Arc<Data>, ver: i64, pids: &[i64]) -> Vec<(i64, Option<i64>)> {
        let is = make_is_at_s6a(data, ver);
        pids.iter()
            .map(|&pid| (pid, is.table_id_by_partition_id(pid)))
            .collect()
    }

    fn add_tbl(data: &Data, db: &str, db_id: i64, ver: i64, tbl: TableRef) {
        let ti = tbl.meta();
        data.add(
            TableItem {
                db_name: ci(db),
                db_id,
                table_name: ti.name.clone(),
                table_id: ti.id,
                schema_version: ver,
                tomb: false,
            },
            tbl,
        );
    }

    fn drop_tbl(data: &Data, db: &str, db_id: i64, name: &str, tid: i64, ver: i64, pids: &[i64]) {
        for &pid in pids {
            data.insert_pid2tid(PartitionItem {
                partition_id: pid,
                schema_version: ver,
                table_id: tid,
                tomb: true,
            });
        }
        data.remove(TableItem {
            db_name: ci(db),
            db_id,
            table_name: ci(name),
            table_id: tid,
            schema_version: ver,
            tomb: false,
        });
    }

    /// #560 S6a differential test: across multi-reload + create/alter/drop/recreate/cross-DB-rename
    /// history, `ListTablesWithSpecialAttribute` and `TableIDByPartitionID` must return identical
    /// results before and after `gc_old_version(cut_ver)` for every snapshot `V >= cut_ver`, while
    /// reclaiming superseded versions, orphan tombs, and old `Arc<TableInfo>` allocations.
    #[test]
    fn s6a_gc_table_info_resident_and_pid2tid_differential_semantics() {
        let all_pids = [101, 102, 103, 201, 202, 203];

        let build_history = || -> (Arc<Data>, Weak<TableInfo>, Weak<TableInfo>) {
            let data = new_data();
            // v1: initial special & plain tables
            let t1_v1 = make_special_table(1, "t1", 1, &[101, 102], false);
            let t1_v1_weak = Arc::downgrade(t1_v1.meta());
            add_tbl(&data, "db1", 1, 1, t1_v1);
            add_tbl(
                &data,
                "db1",
                1,
                1,
                make_special_table(2, "t2", 1, &[201, 202], false),
            );
            let t3_v1 = make_special_table(3, "t3", 1, &[], true);
            let t3_v1_weak = Arc::downgrade(t3_v1.meta());
            add_tbl(&data, "db1", 1, 1, t3_v1);
            add_tbl(
                &data,
                "db1",
                1,
                1,
                make_special_table(4, "plain", 1, &[], false),
            );

            // v2: alter t1 (add pid 103), drop plain t4 (writes orphan tomb in table_info_resident)
            add_tbl(
                &data,
                "db1",
                1,
                2,
                make_special_table(1, "t1", 2, &[101, 102, 103], false),
            );
            drop_tbl(&data, "db1", 1, "plain", 4, 2, &[]);

            // v3: drop partitioned t2 (tomb in both table_info_resident and pid2tid)
            drop_tbl(&data, "db1", 1, "t2", 2, 3, &[201, 202]);

            // v4: full reload (resets all known keys with tombs, re-adds surviving t1 & t3)
            data.reset_before_full_load(4);
            add_tbl(
                &data,
                "db1",
                1,
                4,
                make_special_table(1, "t1", 4, &[101, 102, 103], false),
            );
            add_tbl(
                &data,
                "db1",
                1,
                4,
                make_special_table(3, "t3", 4, &[], true),
            );

            // v5: recreate t2 (same tid=2, new pid 203 + reused 201) & cross-DB rename t3 db1 -> db2
            add_tbl(
                &data,
                "db1",
                1,
                5,
                make_special_table(2, "t2", 5, &[201, 203], false),
            );
            drop_tbl(&data, "db1", 1, "t3", 3, 5, &[]);
            add_tbl(
                &data,
                "db2",
                2,
                5,
                make_special_table(3, "t3", 5, &[], true),
            );

            // v6: drop t1
            drop_tbl(&data, "db1", 1, "t1", 1, 6, &[101, 102, 103]);

            // v7: full reload (only t2 in db1 & t3 in db2 survive)
            data.reset_before_full_load(7);
            add_tbl(
                &data,
                "db1",
                1,
                7,
                make_special_table(2, "t2", 7, &[201, 203], false),
            );
            add_tbl(
                &data,
                "db2",
                2,
                7,
                make_special_table(3, "t3", 7, &[], true),
            );

            // v8: re-add t1 in db1 (live again after v6/v7 tomb!)
            add_tbl(
                &data,
                "db1",
                1,
                8,
                make_special_table(1, "t1", 8, &[101, 102], false),
            );

            // v9: full reload with t1, t2, t3 all live
            data.reset_before_full_load(9);
            add_tbl(
                &data,
                "db1",
                1,
                9,
                make_special_table(1, "t1", 9, &[101, 102], false),
            );
            add_tbl(
                &data,
                "db1",
                1,
                9,
                make_special_table(2, "t2", 9, &[201, 203], false),
            );
            add_tbl(
                &data,
                "db2",
                2,
                9,
                make_special_table(3, "t3", 9, &[], true),
            );

            (data, t1_v1_weak, t3_v1_weak)
        };

        for cut_ver in [2i64, 3, 5, 6, 7, 9] {
            let (data, t1_v1_weak, t3_v1_weak) = build_history();
            let before_special: Vec<_> = (cut_ver..=10)
                .map(|v| (v, snapshot_special_tables(&data, v)))
                .collect();
            let before_pids: Vec<_> = (cut_ver..=10)
                .map(|v| (v, snapshot_pid_map(&data, v, &all_pids)))
                .collect();

            // Drain GC completely for this cut_ver.
            loop {
                let (d, more, _) = data.gc_old_version_with_aux(cut_ver);
                if d == 0 && !more {
                    break;
                }
            }

            // Differential check: every snapshot V >= cut_ver must match pre-GC output exactly.
            for (v, expected) in before_special {
                assert_eq!(
                    snapshot_special_tables(&data, v),
                    expected,
                    "list_tables_with_special_attribute mismatch at cut_ver={cut_ver}, snapshot={v}"
                );
            }
            for (v, expected) in before_pids {
                assert_eq!(
                    snapshot_pid_map(&data, v, &all_pids),
                    expected,
                    "table_id_by_partition_id mismatch at cut_ver={cut_ver}, snapshot={v}"
                );
            }

            if cut_ver == 9 {
                // table_info_resident retains 1 entry per distinct historical (db, tid) group
                // (3 live: (db1,1), (db1,2), (db2,3) + 2 tomb anchors: (db1,3), (db1,4) = 5 total),
                // with zero superseded versions and zero per-reload growth; pid2tid drops orphan
                // tombs too, leaving only the 4 live partitions (101,102,201,203).
                assert_eq!(
                    data.table_info_resident.read().len(),
                    5,
                    "table_info_resident must keep exactly 1 anchor per historical (db, tid) at cut_ver=9"
                );
                assert_eq!(
                    data.pid2tid.read().len(),
                    4,
                    "all superseded partition entries and orphan tombs must be reclaimed at cut_ver=9"
                );
                assert!(
                    t1_v1_weak.upgrade().is_none(),
                    "superseded TableInfo Arc for t1@v1 must be dropped"
                );
                assert!(
                    t3_v1_weak.upgrade().is_none(),
                    "superseded TableInfo Arc for t3@v1 must be dropped"
                );
            }
            if cut_ver == 6 {
                // At cut_ver=6, t1 was dropped at v6 (tomb anchor, retained), reset at v7
                // (tomb > cut_ver), and re-added at v8: v1/v2/v4 are pruned, leaving [6, 7, 8, 9].
                let t1_vers: Vec<i64> = data
                    .table_info_resident
                    .read()
                    .range(("db1".to_owned(), 1, i64::MIN)..=("db1".to_owned(), 1, i64::MAX))
                    .map(|(k, _)| k.2)
                    .collect();
                assert_eq!(t1_vers, vec![6, 7, 8, 9]);
            }
            if cut_ver == 7 {
                // At cut_ver=7, v7 is the <= cut_ver tomb anchor (retained) and v6 is pruned,
                // leaving [7, 8, 9] for (db1, tid=1).
                let t1_vers: Vec<i64> = data
                    .table_info_resident
                    .read()
                    .range(("db1".to_owned(), 1, i64::MIN)..=("db1".to_owned(), 1, i64::MAX))
                    .map(|(k, _)| k.2)
                    .collect();
                assert_eq!(t1_vers, vec![7, 8, 9]);
            }
        }
    }

    /// #560 S6a M1 regression test: Go's `ListTablesWithSpecialAttribute` dedups by `lastTableID`
    /// across the whole `(db_name_l, table_id, ver)` descending scan, so an adjacent `(dbb, 5)`
    /// tomb suppresses `(dba, 5)`. Retaining tomb anchors in `table_info_resident` keeps pre-GC
    /// and post-GC output identical, while `pid2tid` (strictly per-`partition_id` lookup) safely
    /// drops orphan tombs without affecting adjacent partition IDs or re-added partitions.
    #[test]
    fn s6a_gc_adjacent_cross_db_rename_roundtrip_and_pid2tid_orphan_tomb() {
        // 1. table_info_resident adjacent cross-DB rename roundtrip probe: dba.t -> dbb.t -> dba.t
        let data = new_data();
        add_tbl(&data, "dba", 1, 1, make_special_table(5, "t", 1, &[], true));
        drop_tbl(&data, "dba", 1, "t", 5, 2, &[]);
        add_tbl(&data, "dbb", 2, 2, make_special_table(5, "t", 2, &[], true));
        drop_tbl(&data, "dbb", 2, "t", 5, 3, &[]);
        add_tbl(&data, "dba", 1, 3, make_special_table(5, "t", 3, &[], true));

        let before = snapshot_special_tables(&data, 3);
        // Go v8.5.8 hides dba.t because adjacent (dbb, 5, v3) tomb sets lastTableID=5.
        assert!(before.is_empty());
        for _ in 0..4 {
            let _ = data.gc_old_version(3);
        }
        assert_eq!(
            snapshot_special_tables(&data, 3),
            before,
            "GC must not change ListTablesWithSpecialAttribute output on adjacent cross-DB rename"
        );
        // Superseded versions (v1, v2) are pruned, leaving 1 anchor per (db, tid) group: (dba,5,v3) and (dbb,5,v3).
        assert_eq!(data.table_info_resident.read().len(), 2);

        // Repeat with a full reload at v4 to confirm zero per-reload growth for tomb anchors.
        data.reset_before_full_load(4);
        add_tbl(&data, "dba", 1, 4, make_special_table(5, "t", 4, &[], true));
        let before_v4 = snapshot_special_tables(&data, 4);
        for _ in 0..4 {
            let _ = data.gc_old_version(4);
        }
        assert_eq!(snapshot_special_tables(&data, 4), before_v4);
        assert_eq!(data.table_info_resident.read().len(), 2);

        // 2. pid2tid equivalent: adjacent partition IDs (500, 501) where 501 is dropped & re-added
        // across versions and 500 stays live; orphan-tomb removal on 501 never affects 500 or 501.
        let pdata = new_data();
        add_tbl(
            &pdata,
            "dba",
            1,
            1,
            make_special_table(10, "p_a", 1, &[500], false),
        );
        add_tbl(
            &pdata,
            "dbb",
            2,
            1,
            make_special_table(11, "p_b", 1, &[501], false),
        );
        drop_tbl(&pdata, "dbb", 2, "p_b", 11, 2, &[501]);
        // Re-add partition 501 on a new table at v4 (after cut_ver=3).
        add_tbl(
            &pdata,
            "dba",
            1,
            4,
            make_special_table(12, "p_c", 4, &[501], false),
        );
        let before_v3 = snapshot_pid_map(&pdata, 3, &[500, 501]);
        let before_v4 = snapshot_pid_map(&pdata, 4, &[500, 501]);
        loop {
            let (d, more, _) = pdata.gc_old_version_with_aux(3);
            if d == 0 && !more {
                break;
            }
        }
        assert_eq!(snapshot_pid_map(&pdata, 3, &[500, 501]), before_v3);
        assert_eq!(snapshot_pid_map(&pdata, 4, &[500, 501]), before_v4);
        // Partition 501's v1 & v2 orphan tomb are both reclaimed, leaving only (500, v1) and (501, v4).
        assert_eq!(pdata.pid2tid.read().len(), 2);
    }

    /// #560 S6a multi-cycle regression test: repeated full reloads + DDL churn across >1,024
    /// special-attribute tables (spanning multiple GC rounds and write batches) must leave
    /// `table_info_resident` and `pid2tid` flat after every cycle, and the `clean_ver` watermark
    /// must stay race-free and invalidate on subsequent writes.
    #[test]
    fn s6a_gc_multi_cycle_reload_keeps_resident_and_pid2tid_flat() {
        let data = new_data();
        let num_special = 1_500i64; // exceeds 1,024 per-round cap and 64-entry delete batch
        let num_plain = 400i64;
        let mut ver = 1i64;

        let load_all = |data: &Data, ver: i64| {
            for i in 1..=num_special {
                add_tbl(
                    data,
                    "db1",
                    1,
                    ver,
                    make_special_table(
                        i,
                        &format!("sp_{i}"),
                        ver as u64,
                        &[i * 10 + 1, i * 10 + 2],
                        false,
                    ),
                );
            }
        };

        load_all(&data, ver);
        for i in 1..=num_plain {
            let tid = 100_000 + i;
            add_tbl(
                &data,
                "db1",
                1,
                ver,
                make_special_table(tid, &format!("pl_{i}"), ver as u64, &[], false),
            );
        }
        ver += 1;
        // Drop all plain tables -> injects 400 tombs into table_info_resident (1 anchor per dropped
        // table is retained, with zero per-reload growth across subsequent reloads).
        for i in 1..=num_plain {
            let tid = 100_000 + i;
            drop_tbl(&data, "db1", 1, &format!("pl_{i}"), tid, ver, &[]);
        }

        // Run 5 full-reload -> GC-drain cycles and verify entry counts stay flat across all cycles.
        let expected_resident = (num_special + num_plain) as usize;
        for cycle in 1..=5 {
            ver += 1;
            data.reset_before_full_load(ver);
            load_all(&data, ver);
            assert!(
                data.table_info_resident.read().len() > expected_resident,
                "cycle {cycle}: reload must accumulate historical entries before GC"
            );

            let mut rounds = 0;
            loop {
                rounds += 1;
                let (d, more, _) = data.gc_old_version_with_aux(ver);
                if d == 0 && !more {
                    break;
                }
                assert!(rounds < 100, "GC drain did not converge");
            }
            assert_eq!(
                data.table_info_resident.read().len(),
                expected_resident,
                "cycle {cycle}: table_info_resident must stay flat (1 anchor per live + dropped group)"
            );
            assert_eq!(
                data.pid2tid.read().len(),
                (num_special * 2) as usize,
                "cycle {cycle}: pid2tid must return to exact live partition count"
            );
            assert_eq!(data.resident_gc_clean_ver.load(Ordering::Acquire), ver);
            assert_eq!(data.pid2tid_gc_clean_ver.load(Ordering::Acquire), ver);
        }

        // Verify a new write invalidates the clean_ver watermark immediately.
        ver += 1;
        drop_tbl(&data, "db1", 1, "sp_1", 1, ver, &[11, 12]);
        assert_eq!(data.resident_gc_clean_ver.load(Ordering::Acquire), i64::MIN);
        assert_eq!(data.pid2tid_gc_clean_ver.load(Ordering::Acquire), i64::MIN);
        loop {
            let (d, more, _) = data.gc_old_version_with_aux(ver);
            if d == 0 && !more {
                break;
            }
        }
        // sp_1's live v7 entry is pruned and its v8 tomb anchor stays; pid2tid drops its 2 orphan tombs.
        assert_eq!(data.table_info_resident.read().len(), expected_resident);
        assert!(
            data.table_info_resident
                .read()
                .get(&("db1".to_owned(), 1, ver))
                .is_some_and(|item| item.tomb)
        );
        assert_eq!(data.pid2tid.read().len(), ((num_special - 1) * 2) as usize);
    }

    /// #560 S6a concurrency test: deleting `[v1 (live), v2 (tomb)]` across multiple 64-entry
    /// write batches must never expose `v1` to a concurrent reader at `V = 2` (verifies
    /// `Superseded` is always removed before `OrphanTomb` on `pid2tid`, and tomb anchors stay
    /// intact on `table_info_resident`).
    #[test]
    fn s6a_gc_concurrent_readers_never_see_resurrected_live_under_orphan_tomb_pruning() {
        let data = new_data();
        let count = 300i64;
        for i in 1..=count {
            add_tbl(
                &data,
                "db1",
                1,
                1,
                make_special_table(i, &format!("t_{i}"), 1, &[i * 10 + 1], false),
            );
        }
        for i in 1..=count {
            drop_tbl(&data, "db1", 1, &format!("t_{i}"), i, 2, &[i * 10 + 1]);
        }

        let stop = Arc::new(AtomicBool::new(false));
        let mut readers = Vec::new();
        for _ in 0..4 {
            let data_r = Arc::clone(&data);
            let stop_r = Arc::clone(&stop);
            readers.push(std::thread::spawn(move || {
                let is_v2 = make_is_at_s6a(&data_r, 2);
                while !stop_r.load(Ordering::Relaxed) {
                    let special = is_v2.list_tables_with_special_attribute(|_| true);
                    assert!(
                        special.is_empty(),
                        "reader at v2 saw resurrected special tables during GC: {}",
                        special.len()
                    );
                    for i in (1..=count).step_by(17) {
                        assert_eq!(
                            is_v2.table_id_by_partition_id(i * 10 + 1),
                            None,
                            "reader at v2 saw resurrected partition during GC"
                        );
                    }
                }
            }));
        }

        loop {
            let (d, more, _) = data.gc_old_version_with_aux(2);
            if d == 0 && !more {
                break;
            }
        }
        stop.store(true, Ordering::Relaxed);
        for h in readers {
            h.join().expect("reader thread panicked");
        }
        // table_info_resident retains the 300 v2 tomb anchors (all 300 v1 live TableInfos freed);
        // pid2tid drops all 300 v1 entries and all 300 v2 orphan tombs -> 0 entries.
        assert_eq!(data.table_info_resident.read().len(), count as usize);
        assert!(
            data.table_info_resident
                .read()
                .values()
                .all(|v| v.tomb && v.table_info.is_none())
        );
        assert_eq!(data.pid2tid.read().len(), 0);
    }

    // ------------------------------------------------------------ S6b review probes & data-level mutation tests

    fn s6b_probe_item(db: &str, db_id: i64, name: &str, tid: i64, ver: i64) -> TableItem {
        TableItem {
            db_name: ci(db),
            db_id,
            table_name: ci(name),
            table_id: tid,
            schema_version: ver,
            tomb: false,
        }
    }

    fn s6b_probe_full(data: &Arc<Data>, db: &str, db_id: i64, ver: i64, tables: &[(i64, &str)]) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut b = crate::builder::new_builder(None, None, Arc::clone(data));
            b.init_with_db_infos(
                vec![make_full_load_db(db_id, db, tables, &[])],
                vec![],
                vec![],
                ver,
            )
            .await
            .unwrap();
            let _ = b.build(ver as u64 * 10).await;
        });
    }

    fn s6b_probe_view(data: &Arc<Data>, ver: i64) -> InfoSchemaV2 {
        let mut is = new_info_schema_v2(None, None, Arc::clone(data));
        Arc::make_mut(&mut is.misc).schema_meta_version = ver;
        is
    }

    /// M1 probe: rename `x -> y` (id 5) at v2, recreate `x` (id 6) at v3, `gc_old_version(3)`.
    /// Pruning `tomb(x, id=5, v=2)` in `by_name` must NOT delete live `y(id=5, v=2)` in `by_id`
    /// or evict live `(5, 2)` from SIEVE.
    #[test]
    fn s6b_probe_m1_gc_by_name_to_by_id_propagation_preserves_live_rename() {
        let data = new_data();
        s6b_probe_full(&data, "d", 1, 1, &[(5, "x")]);
        data.remove(s6b_probe_item("d", 1, "x", 5, 2));
        data.add(
            s6b_probe_item("d", 1, "y", 5, 2),
            make_versioned_table(1, 5, "y", 2),
        );
        data.add(
            s6b_probe_item("d", 1, "x", 6, 3),
            make_versioned_table(1, 6, "x", 3),
        );
        let before = s6b_probe_view(&data, 3)
            .table_item_by_id(5)
            .map(|o| o.table_name.l.clone());
        assert_eq!(before.as_deref(), Some("y"));
        data.gc_old_version(3);
        let after = s6b_probe_view(&data, 3)
            .table_item_by_id(5)
            .map(|o| o.table_name.l.clone());
        assert_eq!(
            after.as_deref(),
            Some("y"),
            "by_id(5) must keep live rename y after GC"
        );
        assert!(
            data.table_cache.contains(&TableCacheKey {
                table_id: 5,
                schema_version: 2,
            }),
            "live SIEVE entry (5, 2) for renamed table y must not be evicted by tomb(x@2) GC"
        );
    }

    /// M2 probe: drop `x` (id 5) at v2; compaction registers `compact_ver = 2`; mid-scan forward
    /// DDL recreates `x` (id 6) at v3 and `gc_old_version(3)` runs (`cut > compact_ver`).
    /// Clamping delta GC to `min(cut, compact_ver)` keeps `tomb(x@2)` intact for the build so
    /// dropped id 5 never resurrects in the new BaseIndex.
    #[test]
    fn s6b_probe_m2_compaction_gc_cut_above_compact_ver_never_resurrects_dropped_id() {
        let data = new_data();
        s6b_probe_full(&data, "d", 1, 1, &[(5, "x"), (7, "z")]);
        data.remove(s6b_probe_item("d", 1, "x", 5, 2));
        data.set_delta_compact_config(1, Duration::ZERO);
        let fired = Arc::new(AtomicBool::new(false));
        {
            let d = Arc::clone(&data);
            let f = Arc::clone(&fired);
            *data.compact_mid_scan_hook.lock() = Some(Arc::new(move |_s| {
                if !f.swap(true, Ordering::AcqRel) {
                    d.add(
                        s6b_probe_item("d", 1, "x", 6, 3),
                        make_versioned_table(1, 6, "x", 3),
                    );
                    d.gc_old_version(3);
                }
            }));
        }
        let out = data.try_compact_delta();
        *data.compact_mid_scan_hook.lock() = None;
        assert_eq!(out, CompactOutcome::Compacted { new_base_ver: 2 });
        let v3 = s6b_probe_view(&data, 3);
        assert_eq!(
            v3.table_item_by_id(6).map(|t| t.table_name.l),
            Some("x".to_owned())
        );
        assert!(
            v3.table_item_by_id(5).is_none(),
            "dropped table id 5 must NOT resurrect by ID at v3 after compaction"
        );
        assert!(v3.table_item_by_id(7).is_some());
    }

    /// M3 probe: when GC cut is pinned by a long transaction, live `BaseIndex` generations must
    /// stay strictly capped at `MAX_LIVE_GENERATIONS` (2), returning `SkippedGenerationCap` while
    /// delta continues serving all writes; once GC advances, compaction resumes normally.
    #[test]
    fn s6b_probe_m3_compaction_caps_live_generations_when_gc_pinned() {
        let data = new_data();
        s6b_probe_full(&data, "d", 1, 1, &[(5, "x")]);
        data.set_delta_compact_config(1, Duration::ZERO);
        let mut saw_cap = false;
        for v in 2..12i64 {
            data.add(
                s6b_probe_item("d", 1, &format!("t{v}"), 100 + v, v),
                make_versioned_table(1, 100 + v, &format!("t{v}"), v as u64),
            );
            let out = data.try_compact_delta();
            if out == CompactOutcome::SkippedGenerationCap {
                saw_cap = true;
            }
            data.gc_old_version(0);
            assert!(
                data.generation_count() <= MAX_LIVE_GENERATIONS,
                "gens exceeded cap: {}",
                data.generation_count()
            );
        }
        assert!(saw_cap, "must observe SkippedGenerationCap once gens == 2");
        assert_eq!(data.generation_count(), MAX_LIVE_GENERATIONS);
        // Every table written while capped is still visible via delta overlay.
        let v11 = s6b_probe_view(&data, 11);
        for v in 2..12i64 {
            assert!(
                v11.table_by_name_resident(&ci("d"), &ci(&format!("t{v}")))
                    .unwrap()
                    .is_some()
            );
            assert!(v11.table_item_by_id(100 + v).is_some());
        }
        // Advancing GC frees the older generation, allowing the next compaction to proceed.
        data.gc_old_version(11);
        assert_eq!(data.generation_count(), 1);
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 11 }
        );
    }

    /// S2 mutation test 1 (data-level `stale_write_seq`): injects a late write `<= compact_ver`
    /// into shard 0 from the LAST shard's mid-scan hook (`s == DELTA_SHARDS - 1`) on attempt 0.
    /// If `stale_write_seq` re-check were broken, attempt 0 would publish a `BaseIndex(20)` missing
    /// the late table and both `by_name` and `by_id` lookups at v20 would fail on data.
    #[test]
    fn s6b_mutation_guard_late_write_at_last_shard_data_visibility() {
        let data = new_data();
        // Find a DB name that hashes to shard 0 (already scanned before `DELTA_SHARDS - 1`).
        let target_db = (0..10_000)
            .map(|i| format!("late_db_{i}"))
            .find(|name| crate::index_v2::name_shard(name) == 0)
            .expect("db hashing to shard 0");
        s6b_probe_full(&data, &target_db, 1, 10, &[(1, "seed")]);
        data.add(
            s6b_probe_item(&target_db, 1, "trigger", 2, 20),
            make_versioned_table(1, 2, "trigger", 20),
        );
        data.set_delta_compact_config(1, Duration::ZERO);

        let fired = Arc::new(AtomicBool::new(false));
        {
            let d = Arc::clone(&data);
            let f = Arc::clone(&fired);
            let db_c = target_db.clone();
            *data.compact_mid_scan_hook.lock() = Some(Arc::new(move |s| {
                if s == crate::index_v2::DELTA_SHARDS - 1 && !f.swap(true, Ordering::AcqRel) {
                    d.add(
                        s6b_probe_item(&db_c, 1, "late_tbl", 7001, 15),
                        make_versioned_table(1, 7001, "late_tbl", 15),
                    );
                }
            }));
        }
        let out = data.try_compact_delta();
        *data.compact_mid_scan_hook.lock() = None;
        assert!(fired.load(Ordering::Acquire));
        assert_eq!(out, CompactOutcome::Compacted { new_base_ver: 20 });
        let v20 = s6b_probe_view(&data, 20);
        assert_eq!(
            v20.table_by_name_resident(&ci(&target_db), &ci("late_tbl"))
                .unwrap()
                .map(|t| t.meta().id),
            Some(7001),
            "late write in shard 0 must be visible by_name at v20"
        );
        assert_eq!(
            v20.table_item_by_id(7001).map(|t| t.table_name.l),
            Some("late_tbl".to_owned()),
            "late write in shard 0 must be visible by_id at v20"
        );
    }

    /// S2 mutation test 2 (data-level `gens_insert_seq`): mid-scan `commit_full_load` at v15
    /// introduces `extra_from_full` (id 7100) not present in v10 base or delta. Compaction must
    /// abort & retry on `gens_insert_seq` change (after GC trims v10) so v20 sees `extra_from_full`
    /// by both `by_name` and `by_id`.
    #[test]
    fn s6b_mutation_guard_mid_scan_full_load_gens_insert_seq_data_visibility() {
        let data = new_data();
        s6b_probe_full(&data, "d", 1, 10, &[(1, "seed")]);
        data.add(
            s6b_probe_item("d", 1, "delta_t", 2, 20),
            make_versioned_table(1, 2, "delta_t", 20),
        );
        data.set_delta_compact_config(1, Duration::ZERO);

        let fired = Arc::new(AtomicBool::new(false));
        {
            let d = Arc::clone(&data);
            let f = Arc::clone(&fired);
            *data.compact_mid_scan_hook.lock() = Some(Arc::new(move |_s| {
                if !f.swap(true, Ordering::AcqRel) {
                    s6b_probe_full(&d, "d", 1, 15, &[(1, "seed"), (7100, "extra_from_full")]);
                    // Trim old v10 gen so retry stays under MAX_LIVE_GENERATIONS=2.
                    d.gc_old_version(15);
                }
            }));
        }
        let out = data.try_compact_delta();
        *data.compact_mid_scan_hook.lock() = None;
        assert!(fired.load(Ordering::Acquire));
        assert_eq!(out, CompactOutcome::Compacted { new_base_ver: 20 });
        let v20 = s6b_probe_view(&data, 20);
        assert_eq!(
            v20.table_by_name_resident(&ci("d"), &ci("extra_from_full"))
                .unwrap()
                .map(|t| t.meta().id),
            Some(7100),
            "mid-scan full load table must be visible by_name at v20"
        );
        assert_eq!(
            v20.table_item_by_id(7100).map(|t| t.table_name.l),
            Some("extra_from_full".to_owned()),
            "mid-scan full load table must be visible by_id at v20"
        );
        assert!(v20.table_item_by_id(2).is_some());
    }

    /// S2 mutation test 3 (strict `<` vs `<=` read/list/compaction gates): a post-swap write at
    /// EXACTLY `base_version` (`ver == floor_ver`) must be visible via `by_name`, `by_id`,
    /// `schema_simple_table_infos` (list), AND survive into the next compacted `BaseIndex`.
    #[test]
    fn s6b_mutation_guard_exact_base_version_write_gate_strict_lt() {
        let data = new_data();
        s6b_probe_full(&data, "d", 1, 10, &[(1, "seed")]);
        // Post-swap write at EXACTLY base_version = 10.
        data.add(
            s6b_probe_item("d", 1, "exact_tbl", 7200, 10),
            make_versioned_table(1, 7200, "exact_tbl", 10),
        );
        let v10 = s6b_probe_view(&data, 10);
        assert_eq!(
            v10.table_by_name_resident(&ci("d"), &ci("exact_tbl"))
                .unwrap()
                .map(|t| t.meta().id),
            Some(7200),
            "by_name lookup must see write at exact base_version (fails under <=)"
        );
        assert_eq!(
            v10.table_item_by_id(7200).map(|t| t.table_name.l),
            Some("exact_tbl".to_owned()),
            "by_id lookup must see write at exact base_version (fails under <=)"
        );
        let listed: Vec<String> = v10
            .schema_simple_table_infos(&ci("d"))
            .unwrap()
            .into_iter()
            .map(|t| t.name.l)
            .collect();
        assert!(
            listed.contains(&"exact_tbl".to_owned()),
            "list scan must see write at exact base_version (fails under <=): {listed:?}"
        );

        // Next compaction must include `exact_tbl` in the new BaseIndex(11), surviving GC(11).
        data.add(
            s6b_probe_item("d", 1, "v11_tbl", 7201, 11),
            make_versioned_table(1, 7201, "v11_tbl", 11),
        );
        data.set_delta_compact_config(1, Duration::ZERO);
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 11 }
        );
        data.gc_old_version(11);
        assert_eq!(data.generation_count(), 1);
        let v11 = s6b_probe_view(&data, 11);
        assert_eq!(
            v11.table_by_name_resident(&ci("d"), &ci("exact_tbl"))
                .unwrap()
                .map(|t| t.meta().id),
            Some(7200),
            "exact base_version write must survive into compacted BaseIndex(11)"
        );
        assert_eq!(
            v11.table_item_by_id(7200).map(|t| t.table_name.l),
            Some("exact_tbl".to_owned()),
        );
    }

    /// S2 mutation test 4: `try_compact_delta` and `reset_before_full_load` each bump
    /// `mutation_epoch` by +1 and invalidate pre-warmed hot slots.
    #[test]
    fn s6b_mutation_guard_epoch_and_hot_slot_invalidation_on_compact_and_reset() {
        let data = new_data();
        s6b_probe_full(&data, "d", 1, 1, &[(7300, "hot_t")]);
        data.add(
            s6b_probe_item("d", 1, "hot_t", 7300, 1),
            make_versioned_table(1, 7300, "hot_t", 1),
        );
        data.add(
            s6b_probe_item("d", 1, "other_t", 7301, 2),
            make_versioned_table(1, 7301, "other_t", 2),
        );
        let is_v2 = make_is_at(&data, 2, 200);
        // Warm both hot slots before compaction.
        assert_eq!(
            is_v2
                .table_by_name_resident(&ci("d"), &ci("hot_t"))
                .unwrap()
                .unwrap()
                .meta()
                .revision,
            1
        );
        assert_eq!(
            is_v2
                .table_by_id_resident_checked(7300)
                .unwrap()
                .unwrap()
                .meta()
                .revision,
            1
        );
        data.set_delta_compact_config(1, Duration::ZERO);
        let ep_before_compact = data.mutation_epoch();
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 2 }
        );
        assert_eq!(
            data.mutation_epoch(),
            ep_before_compact + 1,
            "try_compact_delta must bump mutation_epoch by 1"
        );

        // Warm hot slots on v3, then call `reset_before_full_load(3)` -> epoch must bump and
        // hot slots must NOT serve stale pre-reset entries.
        let is_v3 = make_is_at(&data, 3, 300);
        assert!(
            is_v3
                .table_by_name_resident(&ci("d"), &ci("hot_t"))
                .unwrap()
                .is_some()
        );
        assert!(is_v3.table_by_id_resident_checked(7300).unwrap().is_some());
        let ep_before_reset = data.mutation_epoch();
        data.reset_before_full_load(3);
        assert!(
            data.mutation_epoch() > ep_before_reset,
            "reset_before_full_load must bump mutation_epoch"
        );
        assert!(
            is_v3
                .table_by_name_resident(&ci("d"), &ci("hot_t"))
                .is_err(),
            "hot slot by_name must be invalidated by reset_before_full_load"
        );
        assert!(
            is_v3.table_by_id_resident_checked(7300).unwrap().is_none(),
            "hot slot by_id must be invalidated by reset_before_full_load"
        );
    }

    /// S2 mutation test 5: a panic inside `build_compacted_base` (via mid-scan hook) must unwind
    /// through `CompactionGuard::drop`, clearing `compacting`, `active_compact_ver`, and
    /// `writes_above_active_compact`, and recording cooldown so the system never deadlocks.
    #[test]
    fn s6b_mutation_guard_panic_in_mid_scan_hook_resets_all_state() {
        let data = new_data();
        s6b_probe_full(&data, "d", 1, 1, &[(1, "seed")]);
        data.add(
            s6b_probe_item("d", 1, "t2", 2, 2),
            make_versioned_table(1, 2, "t2", 2),
        );
        data.set_delta_compact_config(1, Duration::from_secs(60));
        *data.compact_mid_scan_hook.lock() = Some(Arc::new(|_s| {
            panic!("injected mid-scan panic");
        }));

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = data.try_compact_delta();
        }))
        .is_err();
        *data.compact_mid_scan_hook.lock() = None;
        assert!(panicked, "expected injected panic");

        // Verify CompactionGuard reset every field cleanly.
        assert!(
            !data.compacting.load(Ordering::Acquire),
            "compacting must be reset after panic"
        );
        {
            let coord = data.reload_write_mu.lock();
            assert_eq!(
                coord.active_compact_ver, None,
                "active_compact_ver must be cleared on panic"
            );
            assert_eq!(
                coord.writes_above_active_compact, 0,
                "writes_above_active_compact must be cleared on panic"
            );
            assert!(
                coord.last_compact_attempt_at.is_some(),
                "cooldown timestamp must be recorded on panic"
            );
        }
        assert_eq!(data.try_compact_delta(), CompactOutcome::SkippedCooldown);

        // Once cooldown expires, subsequent compaction succeeds normally.
        data.set_delta_compact_config(1, Duration::ZERO);
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 2 }
        );
        assert!(s6b_probe_view(&data, 2).table_item_by_id(2).is_some());
    }

    /// S2 mutation test 6: S6b-local `DeltaSnap` invalidation across `add`, `remove`,
    /// `gc_old_version`, and same-version `reset_before_full_load` (`remove_exact_version`).
    #[test]
    fn s6b_delta_snap_invalidation_on_add_remove_gc_and_exact_remove() {
        let data = new_data();
        s6b_probe_full(&data, "d", 1, 1, &[(1, "seed")]);
        data.add(
            s6b_probe_item("d", 1, "snap_t", 7400, 2),
            make_versioned_table(1, 7400, "snap_t", 2),
        );
        let warm_snap = |ver: i64| {
            // Use fresh views so reads bypass VersionHotCache and directly hit DeltaIndex,
            // crossing `DELTA_SNAP_PUBLISH_READS` (8) for both `by_name_snaps` and `by_id_snaps`.
            for _ in 0..16 {
                let v = s6b_probe_view(&data, ver);
                let _ = v.table_by_name_resident(&ci("d"), &ci("snap_t"));
                let _ = v.table_item_by_id(7400);
            }
        };

        // 1. Warm snapshots (> DELTA_SNAP_PUBLISH_READS = 8), verify published, then mutate via add.
        warm_snap(2);
        assert!(
            data.delta_snap_entry_count() >= 2,
            "both by_name and by_id DeltaSnaps should be published after 16 reads"
        );
        data.add(
            s6b_probe_item("d", 1, "snap_t", 7400, 3),
            make_versioned_table(1, 7400, "snap_t", 3),
        );
        assert_eq!(data.delta_snap_entry_count(), 0);
        let v3 = s6b_probe_view(&data, 3);
        assert_eq!(
            v3.table_by_name_resident(&ci("d"), &ci("snap_t"))
                .unwrap()
                .map(|t| t.meta().revision),
            Some(3)
        );
        assert_eq!(
            v3.table_by_id_resident_checked(7400)
                .unwrap()
                .map(|t| t.meta().revision),
            Some(3)
        );

        // 2. Re-warm snapshots, then drop via remove -> must immediately see NotFound.
        warm_snap(3);
        assert!(data.delta_snap_entry_count() >= 2);
        data.remove(s6b_probe_item("d", 1, "snap_t", 7400, 4));
        assert_eq!(data.delta_snap_entry_count(), 0);
        let v4 = s6b_probe_view(&data, 4);
        assert!(v4.table_by_name_resident(&ci("d"), &ci("snap_t")).is_err());
        assert!(v4.table_item_by_id(7400).is_none());

        // 3. Re-warm snapshots, then GC -> snapshots cleared and v4 still NotFound.
        warm_snap(4);
        assert!(data.delta_snap_entry_count() >= 2);
        data.gc_old_version(4);
        assert_eq!(data.delta_snap_entry_count(), 0);
        assert!(v4.table_by_name_resident(&ci("d"), &ci("snap_t")).is_err());
        assert!(v4.table_item_by_id(7400).is_none());

        // 4. Re-add at v5, warm snapshots, then same-version reset_before_full_load(5) ->
        //    `remove_exact_version` must invalidate snapshots and v5 must see NotFound.
        data.add(
            s6b_probe_item("d", 1, "snap_t", 7400, 5),
            make_versioned_table(1, 7400, "snap_t", 5),
        );
        warm_snap(5);
        assert!(data.delta_snap_entry_count() >= 2);
        data.reset_before_full_load(5);
        assert_eq!(data.delta_snap_entry_count(), 0);
        let v5 = s6b_probe_view(&data, 5);
        assert!(v5.table_by_name_resident(&ci("d"), &ci("snap_t")).is_err());
        assert!(v5.table_item_by_id(7400).is_none());
    }

    /// Follow-up to #1587 (item 1): when a full reload begins while `build_compacted_base` is
    /// scanning delta shards off-lock, compaction must abort immediately at the next shard
    /// boundary (returning `SkippedBusy` without finishing the remaining shards or building a
    /// transient third `BaseIndex` copy), increment `compaction_aborts`, clean up all compaction
    /// state, and allow a subsequent compaction once the `FullReloadGuard` drops.
    #[test]
    fn s6b_compaction_aborts_early_when_full_reload_starts_mid_scan() {
        let data = new_data();
        s6b_probe_full(&data, "d", 1, 10, &[(1, "seed")]);
        data.add(
            s6b_probe_item("d", 1, "t11", 7500, 11),
            make_versioned_table(1, 7500, "t11", 11),
        );
        data.set_delta_compact_config(1, Duration::ZERO);

        let visited_shards = Arc::new(Mutex::new(Vec::<usize>::new()));
        let held_guard: Arc<Mutex<Option<FullReloadGuard>>> = Arc::new(Mutex::new(None));
        let visited_c = Arc::clone(&visited_shards);
        let held_c = Arc::clone(&held_guard);
        let data_c = Arc::clone(&data);
        *data.compact_mid_scan_hook.lock() = Some(Arc::new(move |s| {
            visited_c.lock().push(s);
            if s == 2 {
                *held_c.lock() = Some(Data::begin_full_reload_guard(&data_c));
            }
        }));

        let outcome = data.try_compact_delta();
        *data.compact_mid_scan_hook.lock() = None;

        assert_eq!(
            outcome,
            CompactOutcome::SkippedBusy,
            "compaction must abort early with SkippedBusy when full reload starts mid-scan"
        );
        assert_eq!(
            *visited_shards.lock(),
            vec![0, 1, 2],
            "build_compacted_base must stop right at shard 2 instead of scanning shards 3..64"
        );
        assert_eq!(data.generation_count(), 1);
        assert_eq!(data.compaction_aborts(), 1);
        assert!(!data.compacting.load(Ordering::Acquire));
        assert!(data.reload_write_mu.lock().active_compact_ver.is_none());

        // While the guard is still held, another compaction attempt is rejected immediately.
        assert_eq!(data.try_compact_delta(), CompactOutcome::SkippedBusy);

        // Once the FullReloadGuard drops, compaction succeeds cleanly.
        drop(held_guard.lock().take());
        assert_eq!(data.full_reload_in_flight_count.load(Ordering::Acquire), 0);
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 11 }
        );
        assert_eq!(data.generation_count(), 2);
    }

    /// Follow-up to #1587 (item 2): mutation-catching test for the strict `<` shard gate
    /// (`max_v < floor_ver`) inside `DeltaIndex::build_compacted_base`. Places a write at
    /// `ver == base_version` (`10`) in DB `"d_exact"` (shard `s1`) and the newer `compact_ver`
    /// (`11`) write in a DIFFERENT DB `"d_other"` (shard `s2 != s1`), so shard `s1` retains
    /// `max_ver == 10 == floor_ver` during compaction. Mutating `max_v < floor_ver` to
    /// `max_v <= floor_ver` skips shard `s1` and loses `"d_exact.exact_tbl"` after `gc_old_version(11)`.
    #[test]
    fn s6b_mutation_guard_build_compacted_base_scan_gate_strict_lt_cross_shard() {
        let data = new_data();
        let db_exact = "d_exact";
        let db_other = (0..64)
            .map(|i| format!("d_other_{i}"))
            .find(|name| crate::index_v2::name_shard(name) != crate::index_v2::name_shard(db_exact))
            .expect("distinct shard db name");
        let s_exact = crate::index_v2::name_shard(db_exact);
        let s_other = crate::index_v2::name_shard(&db_other);
        assert_ne!(s_exact, s_other);

        s6b_probe_full(&data, db_exact, 1, 10, &[(1, "seed")]);
        // Write at EXACTLY base_version = 10 into shard `s_exact`.
        data.add(
            s6b_probe_item(db_exact, 1, "exact_tbl", 7600, 10),
            make_versioned_table(1, 7600, "exact_tbl", 10),
        );
        // Write at v11 into a DIFFERENT shard `s_other`, leaving `s_exact`'s max_ver == 10 == floor_ver!
        data.add(
            s6b_probe_item(&db_other, 2, "v11_tbl", 7601, 11),
            make_versioned_table(2, 7601, "v11_tbl", 11),
        );

        data.set_delta_compact_config(1, Duration::ZERO);
        assert_eq!(
            data.try_compact_delta(),
            CompactOutcome::Compacted { new_base_ver: 11 }
        );
        // Drain BaseIndex(10) and all delta entries <= 11 so reads MUST be served from BaseIndex(11).
        data.gc_old_version(11);
        assert_eq!(data.generation_count(), 1);
        assert_eq!(data.latest_base_version(), Some(11));

        let v11 = s6b_probe_view(&data, 11);
        assert_eq!(
            v11.table_by_name_resident(&ci(db_exact), &ci("exact_tbl"))
                .unwrap()
                .map(|t| t.meta().id),
            Some(7600),
            "cross-shard write at exact floor_ver must survive into BaseIndex(11) (fails under <=)"
        );
        assert_eq!(
            v11.table_item_by_id(7600).map(|t| t.table_name.l),
            Some("exact_tbl".to_owned()),
            "by_id must preserve cross-shard exact floor_ver write in BaseIndex(11)"
        );
        assert_eq!(
            v11.table_by_name_resident(&ci(&db_other), &ci("v11_tbl"))
                .unwrap()
                .map(|t| t.meta().id),
            Some(7601)
        );
    }

    /// PR-a (`#658`): `table_by_name_resident_with_db_lower` must preserve SIEVE `visited` marks
    /// and cache-hit hook callbacks on hot-slot hits (so hot tables are never evicted as cold),
    /// skip `HotTableNameSlot` for `CachedTableImpl` (preserving RAII cleanup), and immediately
    /// reflect eviction and DDL schema version bumps.
    #[test]
    fn pr_a_resident_with_db_lower_preserves_sieve_visited_cached_table_and_ddl() {
        use std::sync::atomic::AtomicU64;

        struct HitMissCounterHook {
            hits: Arc<AtomicU64>,
            misses: Arc<AtomicU64>,
        }
        impl crate::sieve::SieveStatusHook for HitMissCounterHook {
            fn on_hit(&self) {
                self.hits.fetch_add(1, Ordering::Relaxed);
            }
            fn on_miss(&self) {
                self.misses.fetch_add(1, Ordering::Relaxed);
            }
            fn on_evict(&self) {}
            fn on_update_size(&self, _: u64) {}
            fn on_update_limit(&self, _: u64) {}
        }

        let hits = Arc::new(AtomicU64::new(0));
        let misses = Arc::new(AtomicU64::new(0));
        let data = new_data();
        data.table_cache
            .set_status_hook(Box::new(HitMissCounterHook {
                hits: Arc::clone(&hits),
                misses: Arc::clone(&misses),
            }));
        let db = ci("TestDB");
        data.add_db(
            1,
            DBInfo {
                id: 1,
                name: db.clone(),
                charset: "utf8mb4".into(),
                collate: "utf8mb4_bin".into(),
                state: tidb_model::StatePublic,
                ..Default::default()
            },
        );
        data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: ci("hot_t"),
                table_id: 501,
                schema_version: 1,
                tomb: false,
            },
            make_versioned_table(1, 501, "hot_t", 1),
        );

        // SQL view: fast-path non-view probe must return Ok(None) WITHOUT counting hit/miss or
        // setting SIEVE visited (#1600 R2).
        let view_info = Arc::new(TableInfo {
            id: 503,
            dbid: 1,
            name: ci("v_t"),
            state: tidb_model::StatePublic,
            view: Some(Box::new(tidb_model::ViewInfo {
                select_stmt: "SELECT 1".to_owned(),
                ..Default::default()
            })),
            ..Default::default()
        });
        let view_tbl = crate::tables::table_from_meta(
            crate::autoid::new_allocators_from_tbl_info(None, 1, &view_info),
            view_info,
        )
        .expect("build view table");
        data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: ci("v_t"),
                table_id: 503,
                schema_version: 1,
                tomb: false,
            },
            view_tbl,
        );

        // Cached table (`ALTER TABLE ... CACHE`): must resolve without populating VersionHotCache.
        let cached_info = Arc::new(TableInfo {
            id: 502,
            dbid: 1,
            name: ci("cached_t"),
            state: tidb_model::StatePublic,
            table_cache_status_type: tidb_model::TableCacheStatusEnable,
            ..Default::default()
        });
        let cached_tbl = crate::tables::table_from_meta(
            crate::autoid::new_allocators_from_tbl_info(None, 1, &cached_info),
            cached_info,
        )
        .expect("build CachedTableImpl");
        assert!(cached_tbl.as_cached_table().is_some());
        data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: ci("cached_t"),
                table_id: 502,
                schema_version: 1,
                tomb: false,
            },
            cached_tbl,
        );

        let is_v1 = s6b_probe_view(&data, 1);

        // 1. First lookup populates VersionHotCache and returns lowercased db_l + TableRef (1 hit, 0 misses).
        let (db_l1, tbl1) = is_v1
            .table_by_name_resident_non_view_with_db_lower(&ci("TESTDB"), &ci("HOT_T"))
            .unwrap()
            .expect("hot_t resident");
        assert_eq!(db_l1.as_ref(), "testdb");
        assert_eq!(tbl1.meta().id, 501);
        assert_eq!(
            (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed)),
            (1, 0)
        );
        let hot_idx = hot_table_name_slot_idx("testdb", "hot_t");
        let slot = is_v1.hot.by_name[hot_idx]
            .load_full()
            .expect("hot_t populated in VersionHotCache");

        // 2. Clear visited bit, then hit via `table_by_name_resident_non_view_with_db_lower`: must
        //    set SIEVE `visited = true` and increment `on_hit` by +1 so SIEVE never evicts hot tables!
        slot.entry.clear_visited_for_test();
        assert!(!slot.entry.is_visited());
        let hits_before = hits.load(Ordering::Relaxed);
        let (db_l2, tbl2) = is_v1
            .table_by_name_resident_non_view_with_db_lower(&ci("testdb"), &ci("hot_t"))
            .unwrap()
            .expect("hot_t hot-slot hit");
        assert!(Arc::ptr_eq(&db_l1, &db_l2));
        assert!(Arc::ptr_eq(&tbl1, &tbl2));
        assert!(
            slot.entry.is_visited(),
            "hot-slot hit must set SIEVE visited mark"
        );
        assert_eq!(
            hits.load(Ordering::Relaxed),
            hits_before + 1,
            "hot-slot hit must invoke SIEVE on_hit hook"
        );
        drop(slot);
        drop(tbl1);
        drop(tbl2);

        // 3. Resident SQL view (cold SIEVE and warm VersionHotCache): non-view probe returns
        //    Ok(None) with ZERO hit/miss increments and WITHOUT setting SIEVE visited.
        let (h0, m0) = (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed));
        assert!(
            is_v1
                .table_by_name_resident_non_view_with_db_lower(&ci("testdb"), &ci("v_t"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed)),
            (h0, m0),
            "SIEVE view probe must not record hit or miss"
        );
        // Warm the view into VersionHotCache via ordinary resident lookup, clear visited, then
        // re-probe via non-view fast path: must still leave visited=false and hit/miss unchanged.
        assert!(
            is_v1
                .table_by_name_resident(&ci("testdb"), &ci("v_t"))
                .unwrap()
                .is_some()
        );
        let view_slot = is_v1.hot.by_name[hot_table_name_slot_idx("testdb", "v_t")]
            .load_full()
            .expect("view populated in hot slot");
        view_slot.entry.clear_visited_for_test();
        let (h1, m1) = (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed));
        assert!(
            is_v1
                .table_by_name_resident_non_view_with_db_lower(&ci("testdb"), &ci("v_t"))
                .unwrap()
                .is_none()
        );
        assert!(
            !view_slot.entry.is_visited(),
            "hot-slot view probe must not set SIEVE visited"
        );
        assert_eq!(
            (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed)),
            (h1, m1),
            "hot-slot view probe must not record hit or miss"
        );
        drop(view_slot);

        // 4. CachedTableImpl resolves cleanly AND never occupies VersionHotCache.
        let cached_idx = hot_table_name_slot_idx("testdb", "cached_t");
        let (cdb_l, ctbl) = is_v1
            .table_by_name_resident_non_view_with_db_lower(&ci("testdb"), &ci("cached_t"))
            .unwrap()
            .expect("cached_t resident");
        assert_eq!(cdb_l.as_ref(), "testdb");
        assert!(ctbl.as_cached_table().is_some());
        assert!(
            is_v1.hot.by_name[cached_idx].load_full().is_none(),
            "CachedTableImpl must never be stored in VersionHotCache"
        );
        drop(ctbl);

        // 5. DDL version bump: v2 immediately sees the new table revision.
        data.add(
            TableItem {
                db_name: db.clone(),
                db_id: 1,
                table_name: ci("hot_t"),
                table_id: 501,
                schema_version: 2,
                tomb: false,
            },
            make_versioned_table(1, 501, "hot_t", 2),
        );
        let is_v2 = s6b_probe_view(&data, 2);
        let (_, tbl_v2) = is_v2
            .table_by_name_resident_non_view_with_db_lower(&ci("testdb"), &ci("hot_t"))
            .unwrap()
            .expect("hot_t v2");
        assert_eq!(tbl_v2.meta().revision, 2);

        // 6. Eviction returns Ok(None) with ZERO miss increment so the async fallback records the
        //    exact single miss matching main (#1600 R2).
        is_v2.evict_table(&db, &ci("hot_t"));
        let (h2, m2) = (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed));
        assert!(
            is_v2
                .table_by_name_resident_non_view_with_db_lower(&ci("testdb"), &ci("hot_t"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed)),
            (h2, m2),
            "evicted non-view probe must not record an extra miss"
        );
    }
}
