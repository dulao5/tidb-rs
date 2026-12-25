//! go-file: pkg/bindinfo/binding_cache.go
//! go-file: pkg/bindinfo/global_handle.go
//!
//! Direct read-only KV loader and in-memory LRU cache for `mysql.bind_info` (`D13.2`, `#832`).
//!
//! Scans `mysql.bind_info` directly from TiKV via `Storage` + `InfoCache` + `MetaReadPolicy`
//! (mirroring [`crate::stats_kv`]), reconciles rows by `(update_time, create_time)` order via
//! `merge_bindings` + `remove_deleted_bindings`, enforces `tidb_mem_quota_binding_cache` via an
//! O(1) safe LRU [`BindingCache`] + [`FuzzyBindingCache`] (Decision 4A), reports
//! `last_plan_binding_update_time` via [`tidb_sessionctx::variable::statusvar::Statistics`],
//! and serves candidate lookups through
//! [`DomainAccessor::sql_binding_candidates`](tidb_sessionctx::context::DomainAccessor::sql_binding_candidates).

use std::cmp::Ordering as CmpOrdering;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::time::{Location, SECOND as GO_SECOND, parse_duration, utc};
use tidb_base::incompatible_metadata::is_incompatible_metadata;
use tidb_base::mysql::has_pri_key_flag;
use tidb_infoschema::error::{ErrDatabaseNotExists, ErrTableNotExists};
use tidb_infoschema::infoschema_v2::{Ctx, with_refill_option};
use tidb_infoschema::{InfoCache, InfoSchemaV2, PinnedTables};
use tidb_kv::kv::Storage;
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::{ColumnInfo, TableInfo};
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{
    ParseOptions, collect_table_names, digest_normalized, normalize_stmt_for_binding,
};
use tidb_sessionctx::context::{
    SqlBindingEntry, SqlBindingLookup, bindings_size, merge_bindings, remove_deleted_bindings,
};
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::statusvar::{Statistics, StatusValue};
use tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache;
use tidb_sessionctx::variable::variable::{ScopeFlag, ScopeSession};
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{Datum, KindBytes, KindMysqlTime, KindString};
use tidb_types::time::{Time, ZeroTimestamp, from_go_time, new_time};

use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

/// Default refresh period for `mysql.bind_info` (`config.performance.bind_info_lease`).
pub const DEFAULT_BIND_INFO_LEASE: Duration = Duration::from_secs(3);

/// Time-lag tolerance window for incremental `mysql.bind_info` reloads (`pkg/bindinfo/global_handle.go:202`).
pub const BIND_INFO_TIME_LAG_TOLERANCE_SECS: i64 = 10;

/// Builtin lock row stored in `mysql.bind_info` (`pkg/bindinfo/global_handle.go`).
pub const BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK: &str = "builtin_pseudo_sql_for_bind_lock";

/// Status variable name reported by [`BindInfoCache`] via `SHOW STATUS`.
pub const LAST_PLAN_BINDING_UPDATE_TIME: &str = "last_plan_binding_update_time";

/// Error message returned when binding cache memory usage exceeds `tidb_mem_quota_binding_cache`
/// (`pkg/bindinfo/binding_cache.go:343`).
pub const ERR_BINDING_CACHE_MEM_EXCEEDED: &str = "The memory usage of all available bindings exceeds the cache's mem quota. As a result, all available bindings cannot be held on the cache. Please increase the value of the system variable 'tidb_mem_quota_binding_cache' and execute 'admin reload bindings' to ensure that all bindings exist in the cache and can be used normally";

/// Cooperative yield stride during KV range scans so 2-thread `ControlRuntime` workers
/// stay responsive for `mdl_check_loop` and `/health`.
const YIELD_STRIDE: usize = 256;

/// Cooperative yield stride during bulk `prepareHints` binding validation so `ControlRuntime`
/// workers stay responsive during large initial or full `mysql.bind_info` loads.
const VALIDATE_YIELD_STRIDE: usize = 16;

/// Safety ceiling on distinct tables/views pinned while validating a single binding (matches
/// `MAX_PINNED_TABLES_PER_STMT`); exceeding it classifies the binding as invalid instead of
/// stalling sync with a transient error (`#1329`).
const MAX_BINDING_VALIDATION_PINNED_TABLES: usize = 4096;

/// Consecutive reload rounds a single row may abort with transient validation errors before it is
/// skipped with a warning (like Go) so one bad row cannot halt binding sync indefinitely (`#1329`).
const MAX_CONSECUTIVE_TRANSIENT_FAILURES: usize = 3;

/// Tracks `sql_digest` values for which an unparsable `mysql.bind_info` row has already
/// emitted a warning, so periodic `bind_info_lease` reloads log each bad row once.
static WARNED_UNPARSABLE_BINDINGS: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// Key for deduplicating incremental invalid-binding load warnings and tracking per-row
/// consecutive transient validation failures: `(effective_digest, update_time)`.
pub(crate) type WarnedInvalidBindingKey = (String, Vec<u8>);

/// Per-Domain tracker of consecutive transient validation failure rounds per row.
pub(crate) type TransientFailureMap = Mutex<HashMap<WarnedInvalidBindingKey, usize>>;

/// Shared empty [`PinnedTables`] instance for pure-sync hint preparation without `InfoSchema`.
static EMPTY_PINNED_TABLES: LazyLock<Arc<PinnedTables>> =
    LazyLock::new(|| Arc::new(PinnedTables::default()));

/// Tracks `(effective_digest, update_time)` pairs already warned on incremental reloads so
/// repeated 10-second overlap scans do not spam logs for the same invalid row.
static WARNED_INVALID_LOAD_BINDINGS: LazyLock<Mutex<HashSet<WarnedInvalidBindingKey>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// Emits a one-time warning when binding loads run without a registered validator hook.
static WARNED_MISSING_BINDING_VALIDATOR: AtomicBool = AtomicBool::new(false);

/// Result of running `prepareHints` / `EXPLAIN FORMAT='hint'` validation on a loaded binding
/// (`pkg/bindinfo/binding.go:prepareHints`, `#1329`).
#[derive(Debug)]
pub enum BindingValidationOutcome {
    /// Binding is valid (or `"deleted"`, or skipped due to an unported `blocked-by:*` AST).
    Valid,
    /// Binding failed syntax, hint, schema, or planner validation and must be skipped.
    Invalid(Error),
    /// A referenced table or view was evicted from `InfoSchemaV2`'s SIEVE cache; the async
    /// loader should fetch it from TiKV and retry validation.
    NotResidentByName { schema: String, table: String },
    /// A referenced table ID was evicted from `InfoSchemaV2`'s SIEVE cache; retry after load.
    NotResidentById { table_id: i64 },
}

/// Callback registered by `tidb-planner` (at server startup / `Session::build`) to compile
/// `compiled_hints`/`compiled_id` and validate non-deleted, non-fuzzy, parameter-free bindings
/// against `InfoSchemaV2` (`pkg/bindinfo/global_handle.go:newBinding` + `prepareHints`) while
/// preserving `N0` crate layering (`tidb-domain` never depends on `tidb-planner`).
pub type PrepareBindingHintsFn = fn(
    &SqlBindingEntry,
    Option<&Arc<InfoSchemaV2>>,
    &Arc<PinnedTables>,
) -> BindingValidationOutcome;

static PREPARE_BINDING_HINTS: OnceLock<PrepareBindingHintsFn> = OnceLock::new();

/// Registers the hint-compilation and validation callback invoked when [`SqlBindingEntry`]
/// records are loaded from `mysql.bind_info` (idempotent: first registration wins).
// glue: N0 inversion callback so tidb-domain validates bindings via tidb-planner without reverse dep
pub fn set_prepare_binding_hints(f: PrepareBindingHintsFn) {
    let _ = PREPARE_BINDING_HINTS.set(f);
}

/// Returns `true` if a binding hint preparer/validator hook has been registered.
// glue: observable registration check for startup invariants and tests (#1329)
pub fn is_binding_hint_preparer_registered() -> bool {
    PREPARE_BINDING_HINTS.get().is_some()
}

// glue: read global binding validator hook
pub(crate) fn global_prepare_binding_hints() -> Option<PrepareBindingHintsFn> {
    PREPARE_BINDING_HINTS.get().copied()
}

// glue: warn once when a non-strict domain load runs without a registered validator hook
pub(crate) fn warn_missing_binding_validator_once() {
    if !WARNED_MISSING_BINDING_VALIDATOR.swap(true, Ordering::AcqRel) {
        tidb_base::log_warn!(
            "binding validator hook is not registered; skipping prepareHints validation during bind_info load"
        );
    }
}

// glue: invoke registered hint preparer in pure sync contexts without InfoSchema
fn prepare_binding_hints_if_registered(entry: &SqlBindingEntry) {
    if let Some(f) = PREPARE_BINDING_HINTS.get() {
        let _ = f(entry, None, &EMPTY_PINNED_TABLES);
    }
}

/// Computes the memory footprint (in bytes) of one `(key, bindings)` pair in [`BindingCache`].
///
/// Mirrors Go `pkg/bindinfo/binding_cache.go:calcBindCacheKVMem`.
// go: pkg/bindinfo/binding_cache.go calcBindCacheKVMem L1
pub fn calc_bind_cache_kv_mem(key: &str, value: &[Arc<SqlBindingEntry>]) -> i64 {
    let val_mem = bindings_size(value) as i64;
    key.len() as i64 + val_mem
}

// glue: build Go-identical binding cache quota exceeded error
fn err_binding_cache_mem_exceeded() -> Error {
    tidb_base::errors::new(ERR_BINDING_CACHE_MEM_EXCEEDED)
}

/// O(1) safe index-based doubly-linked LRU map backing [`BindingCache`].
struct LruNode {
    key: String,
    val: Vec<Arc<SqlBindingEntry>>,
    /// Memory footprint recorded at insert time so subtraction on replace/delete/eviction always
    /// matches addition even if `SqlBindingEntry.compiled_id` is lazily populated later.
    mem: i64,
    prev: Option<usize>,
    next: Option<usize>,
}

#[derive(Default)]
struct LruBindingMap {
    nodes: Vec<Option<LruNode>>,
    free: Vec<usize>,
    map: HashMap<String, usize>,
    /// Most-recently-used node index.
    head: Option<usize>,
    /// Least-recently-used node index.
    tail: Option<usize>,
}

impl LruBindingMap {
    // glue: unlink an occupied node from the doubly-linked list
    fn detach(&mut self, idx: usize) {
        let (prev, next) = {
            let n = self.nodes[idx].as_ref().expect("occupied LRU node");
            (n.prev, n.next)
        };
        if let Some(p) = prev {
            self.nodes[p].as_mut().expect("prev node").next = next;
        } else {
            self.head = next;
        }
        if let Some(nx) = next {
            self.nodes[nx].as_mut().expect("next node").prev = prev;
        } else {
            self.tail = prev;
        }
        let n = self.nodes[idx].as_mut().expect("occupied LRU node");
        n.prev = None;
        n.next = None;
    }

    // glue: attach an unlinked node at the MRU head
    fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        {
            let n = self.nodes[idx].as_mut().expect("occupied LRU node");
            n.prev = None;
            n.next = old_head;
        }
        if let Some(h) = old_head {
            self.nodes[h].as_mut().expect("head node").prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    // glue: O(1) get promoting key to MRU head
    fn get(&mut self, key: &str) -> Option<Vec<Arc<SqlBindingEntry>>> {
        let &idx = self.map.get(key)?;
        if self.head != Some(idx) {
            self.detach(idx);
            self.push_front(idx);
        }
        self.nodes[idx]
            .as_ref()
            .map(|n| n.val.iter().map(Arc::clone).collect())
    }

    // glue: O(1) presence check without mutating recency
    fn contains_key(&self, key: &str) -> bool {
        self.map.contains_key(key)
    }

    // glue: O(1) lookup of recorded insert-time memory footprint
    fn node_mem(&self, key: &str) -> Option<i64> {
        let &idx = self.map.get(key)?;
        self.nodes[idx].as_ref().map(|n| n.mem)
    }

    // glue: O(1) insert or replace promoting key to MRU head
    fn put(&mut self, key: String, val: Vec<Arc<SqlBindingEntry>>, mem: i64) {
        if let Some(&idx) = self.map.get(&key) {
            let n = self.nodes[idx].as_mut().expect("occupied LRU node");
            n.val = val;
            n.mem = mem;
            if self.head != Some(idx) {
                self.detach(idx);
                self.push_front(idx);
            }
            return;
        }
        let node = LruNode {
            key: key.clone(),
            val,
            mem,
            prev: None,
            next: None,
        };
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = Some(node);
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Some(node));
            slot
        };
        self.map.insert(key, idx);
        self.push_front(idx);
    }

    // glue: O(1) remove by key returning (val, recorded_mem)
    fn remove(&mut self, key: &str) -> Option<(Vec<Arc<SqlBindingEntry>>, i64)> {
        let idx = self.map.remove(key)?;
        self.detach(idx);
        let node = self.nodes[idx].take().expect("occupied LRU node");
        self.free.push(idx);
        Some((node.val, node.mem))
    }

    // glue: O(1) evict LRU tail returning (key, val, recorded_mem)
    fn remove_oldest(&mut self) -> Option<(String, Vec<Arc<SqlBindingEntry>>, i64)> {
        let idx = self.tail?;
        self.detach(idx);
        let node = self.nodes[idx].take().expect("occupied LRU node");
        self.map.remove(&node.key);
        self.free.push(idx);
        Some((node.key, node.val, node.mem))
    }

    // glue: return all keys ordered from LRU (oldest) to MRU (newest) so Copy preserves recency
    fn keys_lru_to_mru(&self) -> Vec<String> {
        let mut out = Vec::with_capacity(self.map.len());
        let mut cur = self.tail;
        while let Some(idx) = cur {
            let n = self.nodes[idx].as_ref().expect("occupied LRU node");
            out.push(n.key.clone());
            cur = n.prev;
        }
        out
    }

    // glue: collect all cached bindings across all keys
    fn all_values(&self) -> Vec<Arc<SqlBindingEntry>> {
        let mut out = Vec::new();
        let mut cur = self.head;
        while let Some(idx) = cur {
            let n = self.nodes[idx].as_ref().expect("occupied LRU node");
            out.extend(n.val.iter().map(Arc::clone));
            cur = n.next;
        }
        out
    }

    // glue: true if any cached binding is enabled
    fn has_any_enabled(&self) -> bool {
        let mut cur = self.head;
        while let Some(idx) = cur {
            let n = self.nodes[idx].as_ref().expect("occupied LRU node");
            if n.val.iter().any(|b| b.is_binding_enabled()) {
                return true;
            }
            cur = n.next;
        }
        false
    }

    // glue: number of distinct sql_digest keys in LRU
    fn len(&self) -> usize {
        self.map.len()
    }
}

struct BindingCacheInner {
    lru: LruBindingMap,
    mem_capacity: i64,
    mem_usage: i64,
}

impl BindingCacheInner {
    // go: pkg/bindinfo/binding_cache.go bindingCache.get L1
    fn get(&mut self, key: &str) -> Option<Vec<Arc<SqlBindingEntry>>> {
        self.lru.get(key)
    }

    // go: pkg/bindinfo/binding_cache.go bindingCache.set L1
    fn set(&mut self, key: String, value: Vec<Arc<SqlBindingEntry>>) -> (bool, Option<Error>) {
        let new_mem = calc_bind_cache_kv_mem(&key, &value);
        if new_mem > self.mem_capacity {
            return (false, Some(err_binding_cache_mem_exceeded()));
        }
        let mut delta = new_mem;
        if let Some(old_mem) = self.lru.node_mem(&key) {
            // Promote existing key (matching Go `c.get(key)`) so the eviction loop below will not
            // evict the key currently being updated, and subtract its exact insert-time `old_mem`.
            let _ = self.lru.get(&key);
            delta -= old_mem;
        }
        let mut err = None;
        while delta + self.mem_usage > self.mem_capacity {
            err = Some(err_binding_cache_mem_exceeded());
            let Some((_, _, evicted_mem)) = self.lru.remove_oldest() else {
                return (false, err);
            };
            self.mem_usage -= evicted_mem;
        }
        self.mem_usage += delta;
        self.lru.put(key, value, new_mem);
        (true, err)
    }

    // go: pkg/bindinfo/binding_cache.go bindingCache.delete L1
    fn delete(&mut self, key: &str) -> bool {
        if let Some((_, old_mem)) = self.lru.remove(key) {
            self.mem_usage -= old_mem;
            return true;
        }
        false
    }
}

/// Thread-safe LRU cache of SQL plan bindings bounded by `tidb_mem_quota_binding_cache`
/// (`pkg/bindinfo/binding_cache.go:bindingCache`).
pub struct BindingCache {
    inner: Mutex<BindingCacheInner>,
}

impl Default for BindingCache {
    // glue: default BindingCache initialized from MemQuotaBindingCache
    fn default() -> Self {
        Self::new()
    }
}

impl BindingCache {
    /// Creates a new [`BindingCache`] initialized with `MemQuotaBindingCache`.
    // go: pkg/bindinfo/binding_cache.go newBindCache L1
    pub fn new() -> Self {
        Self::with_capacity(MemQuotaBindingCache.load(Ordering::SeqCst))
    }

    /// Creates a new [`BindingCache`] with an explicit memory capacity in bytes.
    // glue: construct BindingCache with explicit memory quota
    pub fn with_capacity(mem_capacity: i64) -> Self {
        Self {
            inner: Mutex::new(BindingCacheInner {
                lru: LruBindingMap::default(),
                mem_capacity,
                mem_usage: 0,
            }),
        }
    }

    /// Gets the bindings for `sql_digest` and promotes the entry to MRU.
    // go: pkg/bindinfo/binding_cache.go bindingCache.GetBinding L1
    pub fn get_binding(&self, sql_digest: &str) -> Option<Vec<Arc<SqlBindingEntry>>> {
        self.inner.lock().get(sql_digest)
    }

    /// Returns `true` if `sql_digest` is resident in the LRU cache without changing recency.
    // glue: non-mutating presence check for evicted-digest detection
    pub fn contains_key(&self, sql_digest: &str) -> bool {
        self.inner.lock().lru.contains_key(sql_digest)
    }

    /// Returns all bindings currently held in the cache.
    // go: pkg/bindinfo/binding_cache.go bindingCache.GetAllBindings L1
    pub fn get_all_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.inner.lock().lru.all_values()
    }

    /// Inserts or replaces bindings for `sql_digest`, evicting LRU entries if needed.
    ///
    /// Returns `Err` when `mem_capacity` was exceeded (even if eviction succeeded to make room),
    /// matching Go `bindingCache.SetBinding`.
    // go: pkg/bindinfo/binding_cache.go bindingCache.SetBinding L1
    pub fn set_binding(
        &self,
        sql_digest: &str,
        meta: Vec<Arc<SqlBindingEntry>>,
    ) -> Result<(), Error> {
        let (_, err) = self.inner.lock().set(sql_digest.to_owned(), meta);
        match err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Removes `sql_digest` from the cache and reclaims its tracked memory.
    // go: pkg/bindinfo/binding_cache.go bindingCache.RemoveBinding L1
    pub fn remove_binding(&self, sql_digest: &str) {
        let _ = self.inner.lock().delete(sql_digest);
    }

    /// Updates the cache memory capacity without evicting already-cached bindings.
    // go: pkg/bindinfo/binding_cache.go bindingCache.SetMemCapacity L1
    pub fn set_mem_capacity(&self, capacity: i64) {
        self.inner.lock().mem_capacity = capacity;
    }

    /// Returns the tracked memory usage of cached bindings in bytes.
    // go: pkg/bindinfo/binding_cache.go bindingCache.GetMemUsage L1
    pub fn get_mem_usage(&self) -> i64 {
        self.inner.lock().mem_usage
    }

    /// Returns the configured memory capacity of the cache in bytes.
    // go: pkg/bindinfo/binding_cache.go bindingCache.GetMemCapacity L1
    pub fn get_mem_capacity(&self) -> i64 {
        self.inner.lock().mem_capacity
    }

    /// Copies cached bindings into a fresh [`BindingCache`] sized by the current
    /// `MemQuotaBindingCache` value.
    // go: pkg/bindinfo/binding_cache.go bindingCache.CopyBindingCache L1
    pub fn copy_binding_cache(&self) -> Result<BindingCache, Error> {
        let mut guard = self.inner.lock();
        let new_cache = BindingCache::new();
        let mut new_inner = new_cache.inner.lock();
        let mut quota_err: Option<Error> = None;
        if guard.mem_usage > new_inner.mem_capacity {
            quota_err = Some(err_binding_cache_mem_exceeded());
        }
        let keys = guard.lru.keys_lru_to_mru();
        for key in keys {
            if let Some(val) = guard.get(&key) {
                let (_, set_err) = new_inner.set(key, val);
                if let Some(e) = set_err {
                    return Err(e);
                }
            }
        }
        drop(new_inner);
        if let Some(e) = quota_err {
            return Err(e);
        }
        Ok(new_cache)
    }

    /// Returns the number of distinct `sql_digest` keys held in the LRU cache.
    // go: pkg/bindinfo/binding_cache.go bindingCache.Size L1
    pub fn size(&self) -> usize {
        self.inner.lock().lru.len()
    }

    // glue: true when any resident binding in LRU is enabled
    fn has_any_enabled(&self) -> bool {
        self.inner.lock().lru.has_any_enabled()
    }
}

#[derive(Default)]
struct FuzzyIndex {
    /// `fuzzy_digest -> Vec<sql_digest>` (preserved across LRU eviction for Decision 4A reload).
    fuzzy2sql_digests: HashMap<String, Vec<String>>,
    /// `sql_digest -> fuzzy_digest`.
    sql2fuzzy_digest: HashMap<String, String>,
    /// Fallback index for enabled non-universal bindings whose `bind_sql` failed to parse or used
    /// an unported AST (no `fuzzy_digest`), preserving fail-closed planner attribution.
    exact_unparsed: HashMap<String, Arc<SqlBindingEntry>>,
    /// Schema-versioned negative marker (`sql_digest -> schema_meta_version`) for evicted bindings
    /// whose on-demand storage reload returned no valid entries (`#1329`, `rs-native-opt`).
    /// Keeps `fuzzy2sql_digests` intact so DDL (e.g. recreating a dropped table) automatically
    /// retries on-demand loading once `schema_meta_version` advances, while avoiding per-query
    /// full scans of `mysql.bind_info` while the schema version is unchanged.
    invalid_on_demand_schema_version: HashMap<String, i64>,
}

/// Fuzzy-digest index layered over [`BindingCache`] (`pkg/bindinfo/binding_cache.go:fuzzyBindingCache`).
pub struct FuzzyBindingCache {
    binding_cache: BindingCache,
    index: RwLock<FuzzyIndex>,
    /// Set once any entry is evicted or rejected by `mem_capacity` (Decision 4A zero-cost guard).
    evicted: AtomicBool,
    /// Mirrors Go `loadBindingFromStorageFunc != nil` (`true` for global cache, `false` for session).
    has_storage_loader: bool,
}

impl FuzzyBindingCache {
    /// Creates a new [`FuzzyBindingCache`]. Pass `has_storage_loader = true` for global caches
    /// (enables binding-cache Prometheus hit/miss metrics) and `false` for session caches.
    // go: pkg/bindinfo/binding_cache.go newFuzzyBindingCache L2 (storage reload runs asynchronously in Domain::preload_evicted_bindings per Decision 4A)
    pub fn new(has_storage_loader: bool) -> Self {
        Self::with_capacity(
            has_storage_loader,
            MemQuotaBindingCache.load(Ordering::SeqCst),
        )
    }

    /// Creates a new [`FuzzyBindingCache`] with an explicit memory capacity in bytes.
    // glue: construct FuzzyBindingCache with explicit capacity
    pub fn with_capacity(has_storage_loader: bool, capacity: i64) -> Self {
        Self {
            binding_cache: BindingCache::with_capacity(capacity),
            index: RwLock::new(FuzzyIndex::default()),
            evicted: AtomicBool::new(false),
            has_storage_loader,
        }
    }

    /// Returns `true` when this cache reports binding-cache Prometheus metrics (global cache only).
    // go: pkg/bindinfo/binding_cache.go fuzzyBindingCache.shouldMetric L1
    pub fn should_metric(&self) -> bool {
        self.has_storage_loader
    }

    /// Returns `true` if LRU eviction or quota rejection has occurred since this cache was built.
    // glue: Decision 4A zero-cost fast guard before async pre-resolution
    pub fn has_evicted(&self) -> bool {
        self.evicted.load(Ordering::Acquire)
    }

    /// Looks up enabled bindings matching `(current_db, fuzzy_digest, table_names)` in memory,
    /// recording Prometheus hit/miss counters when [`Self::should_metric`] is true, and returns
    /// `(matched_binding, missing_sql_digests)` so callers can asynchronously preload evicted
    /// digests without blocking inside synchronous planning.
    // go: pkg/bindinfo/binding_cache.go fuzzyBindingCache.FuzzyMatchingBinding L2 (returns missing digests instead of blocking synchronously; async preload runs in Session::execute_stmt_with_raw_span_inner per Decision 4A)
    pub fn fuzzy_matching_binding(
        &self,
        current_db: &str,
        fuzzy_digest: &str,
        table_names: &[(String, String)],
        enable_fuzzy_binding: bool,
    ) -> (Option<Arc<SqlBindingEntry>>, Vec<String>) {
        let index = self.index.read();
        // Match Go `binding_cache.go:115` (`if bindingCache.Size() == 0 { return }`): when quota
        // is smaller than every single binding so nothing fits in cache, stay silent instead of
        // re-scanning storage on every query.
        if self.binding_cache.size() == 0 {
            return (None, Vec::new());
        }
        let mut matched: Option<Arc<SqlBindingEntry>> = None;
        let mut least_wildcards = table_names.len() + 1;
        let mut missing_sql_digests = Vec::new();
        let current_db_lower = current_db.to_lowercase();

        if let Some(sql_digests) = index.fuzzy2sql_digests.get(fuzzy_digest) {
            for sql_digest in sql_digests {
                if let Some(bindings) = self.binding_cache.get_binding(sql_digest) {
                    for binding in bindings {
                        if !binding.is_binding_enabled() {
                            continue;
                        }
                        if binding.is_universal && !enable_fuzzy_binding {
                            continue;
                        }
                        if let Some(wildcards) = fuzzy_match_binding_table_name_wildcards(
                            &current_db_lower,
                            table_names,
                            &binding.table_names,
                        ) && wildcards < least_wildcards
                        {
                            matched = Some(binding);
                            least_wildcards = wildcards;
                            break;
                        }
                    }
                } else {
                    missing_sql_digests.push(sql_digest.clone());
                }
            }
        }
        if missing_sql_digests.is_empty() {
            if self.should_metric() && matched.is_some() {
                tidb_metrics::binding_cache_hit_inc();
            }
        } else if self.should_metric() {
            tidb_metrics::binding_cache_miss_inc();
        }
        (matched, missing_sql_digests)
    }

    /// Returns any `sql_digest` values indexed under `fuzzy_digest` that were evicted from the
    /// underlying [`BindingCache`] LRU.
    ///
    /// Matches Go `pkg/bindinfo/binding_cache.go:115`: returns empty when the cache itself is
    /// completely empty (`size() == 0`), avoiding repeated full-table storage scans and warnings
    /// when `tidb_mem_quota_binding_cache` is smaller than every binding.
    // glue: Decision 4A non-mutating check for evicted digests matching fuzzy_digest
    pub fn missing_sql_digests(&self, fuzzy_digest: &str) -> Vec<String> {
        self.missing_sql_digests_at_schema_version(fuzzy_digest, None)
    }

    /// Like [`Self::missing_sql_digests`], skipping any `sql_digest` already marked invalid for
    /// `schema_version` so repeated queries under the same schema version do not re-scan
    /// `mysql.bind_info` (`#1329`, `rs-native-opt`). Once any DDL advances `schema_version`, the
    /// digest is returned again and retried.
    // glue: schema-version-gated evicted-digest check suppressing redundant scans (#1329)
    pub fn missing_sql_digests_at_schema_version(
        &self,
        fuzzy_digest: &str,
        schema_version: Option<i64>,
    ) -> Vec<String> {
        if !self.has_evicted() || fuzzy_digest.is_empty() || self.binding_cache.size() == 0 {
            return Vec::new();
        }
        let index = self.index.read();
        let Some(sql_digests) = index.fuzzy2sql_digests.get(fuzzy_digest) else {
            return Vec::new();
        };
        sql_digests
            .iter()
            .filter(|d| {
                if self.binding_cache.contains_key(d) {
                    return false;
                }
                if let Some(ver) = schema_version
                    && index.invalid_on_demand_schema_version.get(d.as_str()) == Some(&ver)
                {
                    return false;
                }
                true
            })
            .cloned()
            .collect()
    }

    /// Records a negative marker indicating that on-demand validation of `sql_digest` returned no
    /// valid bindings at `schema_version`, while preserving `fuzzy2sql_digests` for recovery once
    /// the schema version advances (`#1329`, `rs-native-opt`).
    // glue: record schema-versioned negative marker for failed on-demand binding reload
    pub fn mark_invalid_on_demand(&self, sql_digest: &str, schema_version: i64) {
        self.index
            .write()
            .invalid_on_demand_schema_version
            .insert(sql_digest.to_owned(), schema_version);
    }

    /// Inserts `bindings` under `sql_digest` and updates `fuzzy2SQLDigests` / `sql2FuzzyDigest`.
    // go: pkg/bindinfo/binding_cache.go fuzzyBindingCache.SetBinding L2 (reuses pre-parsed fuzzy_digest when populated; tracks evicted flag for Decision 4A)
    pub fn set_binding(
        &self,
        sql_digest: &str,
        bindings: Vec<Arc<SqlBindingEntry>>,
    ) -> Result<(), Error> {
        let mut fuzzy_digests = Vec::with_capacity(bindings.len());
        for binding in &bindings {
            if !binding.fuzzy_digest.is_empty() {
                fuzzy_digests.push(binding.fuzzy_digest.clone());
            } else if binding.is_binding_enabled() {
                let parse_opts = ParseOptions::default().with_charsets(
                    "utf8mb4",
                    &binding.charset,
                    &binding.collation,
                );
                match parse_fuzzy_binding(&binding.bind_sql, &parse_opts) {
                    ParsedBindingSql::Ok { fuzzy_digest, .. } => fuzzy_digests.push(fuzzy_digest),
                    _ => match parse_fuzzy_binding(&binding.original_sql, &parse_opts) {
                        ParsedBindingSql::Ok { fuzzy_digest, .. } => {
                            fuzzy_digests.push(fuzzy_digest)
                        }
                        _ => fuzzy_digests.push(String::new()),
                    },
                }
            } else {
                fuzzy_digests.push(String::new());
            }
        }

        let mut index = self.index.write();
        index.exact_unparsed.remove(sql_digest);
        index.invalid_on_demand_schema_version.remove(sql_digest);
        for (i, binding) in bindings.iter().enumerate() {
            let fd = &fuzzy_digests[i];
            if !fd.is_empty() {
                let list = index.fuzzy2sql_digests.entry(fd.clone()).or_default();
                if !list.iter().any(|d| d == sql_digest) {
                    list.push(sql_digest.to_owned());
                }
                index
                    .sql2fuzzy_digest
                    .insert(sql_digest.to_owned(), fd.clone());
            } else if binding.is_binding_enabled() && !binding.is_universal {
                index
                    .exact_unparsed
                    .insert(sql_digest.to_owned(), Arc::clone(binding));
            }
        }
        // NOTE: matching Go binding_cache.go:219-220, LRU eviction leaves fuzzy2SQLDigests and
        // sql2FuzzyDigest intact so subsequent queries detect cache misses and reload from storage.
        let res = self.binding_cache.set_binding(sql_digest, bindings);
        if res.is_err() {
            self.evicted.store(true, Ordering::Release);
            if !self.binding_cache.contains_key(sql_digest) {
                index.exact_unparsed.remove(sql_digest);
            }
        }
        res
    }

    /// Removes `sql_digest` from both the fuzzy index and the underlying LRU cache.
    // go: pkg/bindinfo/binding_cache.go fuzzyBindingCache.RemoveBinding L1
    pub fn remove_binding(&self, sql_digest: &str) {
        let mut index = self.index.write();
        index.exact_unparsed.remove(sql_digest);
        index.invalid_on_demand_schema_version.remove(sql_digest);
        if let Some(fuzzy_digest) = index.sql2fuzzy_digest.remove(sql_digest)
            && let Some(list) = index.fuzzy2sql_digests.get_mut(&fuzzy_digest)
        {
            list.retain(|d| d != sql_digest);
            if list.is_empty() {
                index.fuzzy2sql_digests.remove(&fuzzy_digest);
            }
        }
        self.binding_cache.remove_binding(sql_digest);
    }

    /// Deep-copies the fuzzy index and underlying LRU cache into a new [`FuzzyBindingCache`].
    // go: pkg/bindinfo/binding_cache.go fuzzyBindingCache.Copy L1
    pub fn copy_cache(&self) -> Result<Self, Error> {
        let index = self.index.read();
        let bc = self.binding_cache.copy_binding_cache()?;
        Ok(Self {
            binding_cache: bc,
            index: RwLock::new(FuzzyIndex {
                fuzzy2sql_digests: index.fuzzy2sql_digests.clone(),
                sql2fuzzy_digest: index.sql2fuzzy_digest.clone(),
                exact_unparsed: index
                    .exact_unparsed
                    .iter()
                    .map(|(k, v)| (k.clone(), Arc::clone(v)))
                    .collect(),
                invalid_on_demand_schema_version: index.invalid_on_demand_schema_version.clone(),
            }),
            evicted: AtomicBool::new(self.has_evicted()),
            has_storage_loader: self.has_storage_loader,
        })
    }

    /// Delegates [`BindingCache::get_binding`].
    // glue: FuzzyBindingCache delegation to BindingCache::get_binding
    pub fn get_binding(&self, sql_digest: &str) -> Option<Vec<Arc<SqlBindingEntry>>> {
        self.binding_cache.get_binding(sql_digest)
    }

    /// Delegates [`BindingCache::get_all_bindings`].
    // glue: FuzzyBindingCache delegation to BindingCache::get_all_bindings
    pub fn get_all_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.binding_cache.get_all_bindings()
    }

    /// Delegates [`BindingCache::set_mem_capacity`].
    // glue: FuzzyBindingCache delegation to BindingCache::set_mem_capacity
    pub fn set_mem_capacity(&self, capacity: i64) {
        self.binding_cache.set_mem_capacity(capacity);
    }

    /// Delegates [`BindingCache::get_mem_usage`].
    // glue: FuzzyBindingCache delegation to BindingCache::get_mem_usage
    pub fn get_mem_usage(&self) -> i64 {
        self.binding_cache.get_mem_usage()
    }

    /// Delegates [`BindingCache::get_mem_capacity`].
    // glue: FuzzyBindingCache delegation to BindingCache::get_mem_capacity
    pub fn get_mem_capacity(&self) -> i64 {
        self.binding_cache.get_mem_capacity()
    }

    /// Returns the number of distinct `sql_digest` keys held in the underlying LRU cache.
    // glue: FuzzyBindingCache delegation to BindingCache::size
    pub fn key_count(&self) -> usize {
        self.binding_cache.size()
    }

    /// Returns all cached bindings sorted descending by `(update_time, create_time)` for
    /// `SHOW GLOBAL BINDINGS` (`pkg/executor/show.go:343-350`).
    // glue: sorted view of cached bindings for SHOW GLOBAL BINDINGS
    pub fn all_bindings_sorted(&self) -> Vec<Arc<SqlBindingEntry>> {
        let mut all = self.binding_cache.get_all_bindings();
        sort_bindings_desc(&mut all);
        all
    }

    /// Returns the count of enabled bindings currently resident in the LRU cache
    /// (`SHOW BINDING_CACHE STATUS` `Bindings_in_cache`, Go `pkg/executor/show.go:395-401`).
    // glue: enabled binding count in cache
    pub fn enabled_count(&self) -> usize {
        self.binding_cache
            .get_all_bindings()
            .into_iter()
            .filter(|b| b.is_binding_enabled())
            .count()
    }

    /// Returns the total number of binding entries currently held in the LRU cache
    /// (Go `globalBindingHandle.Size()`).
    // glue: total binding count in cache
    pub fn total_bindings(&self) -> usize {
        self.binding_cache.get_all_bindings().len()
    }

    /// Returns `true` if any resident enabled binding or unparsed fallback exists.
    // glue: fast-path enabled check
    pub fn has_any_enabled(&self) -> bool {
        if self.binding_cache.has_any_enabled() {
            return true;
        }
        !self.index.read().exact_unparsed.is_empty()
    }

    /// Looks up candidate enabled bindings in the LRU cache for planner matching.
    // go: pkg/bindinfo/binding_cache.go fuzzyBindingCache.getFromMemory L2 (returns lookup result without blocking on storage reload per Decision 4A)
    pub fn candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        let index = self.index.read();
        let mut by_fuzzy = Vec::new();
        if let Some(fd) = fuzzy_digest
            && let Some(sql_digests) = index.fuzzy2sql_digests.get(fd)
        {
            for sql_digest in sql_digests {
                if let Some(entries) = self.binding_cache.get_binding(sql_digest) {
                    for entry in entries {
                        if entry.is_binding_enabled() {
                            by_fuzzy.push(entry);
                        }
                    }
                }
            }
        }
        let exact_fallback = exact_digest.and_then(|ed| {
            self.binding_cache
                .get_binding(ed)
                .and_then(|entries| {
                    entries
                        .into_iter()
                        .find(|e| e.is_binding_enabled() && !e.is_universal)
                })
                .or_else(|| index.exact_unparsed.get(ed).map(Arc::clone))
        });
        if by_fuzzy.is_empty() && exact_fallback.is_none() {
            SqlBindingLookup::None
        } else {
            SqlBindingLookup::Candidates {
                by_fuzzy,
                exact_fallback,
            }
        }
    }
}

enum ParsedBindingSql {
    Ok {
        fuzzy_digest: String,
        table_names: Vec<(String, String)>,
    },
    UnportedAst,
    ParseError,
}

// glue: parse a binding SQL string into (fuzzy_digest, table_names) without rewriting empty CTE schemas
fn parse_fuzzy_binding(sql: &str, opts: &ParseOptions) -> ParsedBindingSql {
    let Ok(parsed) = tidb_parser::parse(sql, opts) else {
        return ParsedBindingSql::ParseError;
    };
    if parsed.stmts.len() != 1 {
        return ParsedBindingSql::ParseError;
    }
    let stmt = &parsed.stmts[0];
    if matches!(stmt, Stmt::Unported(_)) {
        return ParsedBindingSql::UnportedAst;
    }
    let Some((_, fuzzy_digest)) = normalize_stmt_for_binding(stmt, "", true) else {
        return ParsedBindingSql::UnportedAst;
    };
    let table_names = collect_table_names(stmt);
    ParsedBindingSql::Ok {
        fuzzy_digest,
        table_names,
    }
}

/// Parses `config.performance.bind_info_lease` (Go duration string).
///
/// Mirrors Go's `config.toml` / `BindInfoLease`: non-positive values disable the periodic
/// loop (`None`); invalid strings fall back to [`DEFAULT_BIND_INFO_LEASE`].
// glue: parse performance.bind_info_lease duration
pub fn parse_bind_info_lease(raw: &str) -> Option<Duration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Some(DEFAULT_BIND_INFO_LEASE);
    }
    match parse_duration(trimmed) {
        Ok(nanos) if nanos <= 0 => None,
        Ok(nanos) => Some(Duration::from_nanos(nanos as u64)),
        Err(_) => Some(DEFAULT_BIND_INFO_LEASE),
    }
}

/// One decoded row from `mysql.bind_info`.
#[derive(Clone, Debug, Default)]
pub struct BindInfoRow {
    pub original_sql: String,
    pub bind_sql: String,
    pub default_db: String,
    pub status: String,
    pub create_time: Time,
    pub update_time: Time,
    pub charset: String,
    pub collation: String,
    pub source: String,
    pub sql_digest: String,
    pub plan_digest: String,
}

// glue: build SqlBindingEntry from BindInfoRow before async planner validation
fn build_binding_entry_unvalidated(row: BindInfoRow) -> Option<(String, Arc<SqlBindingEntry>)> {
    if row.original_sql == BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK
        || row.source.eq_ignore_ascii_case("builtin")
        || row.status.eq_ignore_ascii_case("builtin")
    {
        return None;
    }
    // Go global_handle.go:573: cache key is DigestNormalized(original_sql) when original_sql is
    // present; fall back to stored sql_digest only when original_sql is empty.
    let effective_digest = if !row.original_sql.is_empty() {
        digest_normalized(&row.original_sql).string().to_owned()
    } else if !row.sql_digest.is_empty() {
        row.sql_digest.clone()
    } else {
        return None;
    };

    // Go global_handle.go:556-562: map "using" -> "enabled", lowercase Db.
    let status = if row.status == "using" {
        "enabled".to_owned()
    } else {
        row.status
    };
    let default_db = row.default_db.to_lowercase();
    let enabled = is_binding_enabled(&status);

    let mut is_universal = default_db == "*";
    let (fuzzy_digest, table_names, unported_ast) = if enabled {
        let parse_opts =
            ParseOptions::default().with_charsets("utf8mb4", &row.charset, &row.collation);
        // Keep parsed schemas verbatim (no default_db rewrite): Go's CollectTableNames
        // leaves CTE references with schema "" so a CTE binding matches from any DB.
        let parsed = match parse_fuzzy_binding(&row.bind_sql, &parse_opts) {
            ParsedBindingSql::Ok {
                fuzzy_digest,
                table_names,
            } => Ok((fuzzy_digest, table_names)),
            first_err => match parse_fuzzy_binding(&row.original_sql, &parse_opts) {
                ParsedBindingSql::Ok {
                    fuzzy_digest,
                    table_names,
                } => {
                    let unported = matches!(first_err, ParsedBindingSql::UnportedAst);
                    Err((Some((fuzzy_digest, table_names)), unported))
                }
                second_err => {
                    let unported = matches!(first_err, ParsedBindingSql::UnportedAst)
                        || matches!(second_err, ParsedBindingSql::UnportedAst);
                    Err((None, unported))
                }
            },
        };

        match parsed {
            Ok((fd, tbls)) => {
                if tbls.iter().any(|(s, _)| s == "*") {
                    is_universal = true;
                }
                (fd, tbls, false)
            }
            Err((Some((fd, tbls)), unported)) => {
                if tbls.iter().any(|(s, _)| s == "*") {
                    is_universal = true;
                }
                (fd, tbls, unported)
            }
            Err((None, unported)) => {
                if row.original_sql.contains("`*` .") {
                    is_universal = true;
                }
                if WARNED_UNPARSABLE_BINDINGS
                    .lock()
                    .insert(effective_digest.clone())
                {
                    tidb_base::log_warn!(
                        "failed to parse mysql.bind_info row for fuzzy matching; falling back to exact digest",
                        "sqlDigest" => effective_digest.as_str(),
                        "defaultDB" => default_db.as_str(),
                        "isUniversal" => is_universal,
                    );
                }
                (String::new(), Vec::new(), unported)
            }
        }
    } else {
        (String::new(), Vec::new(), false)
    };

    let entry = Arc::new(SqlBindingEntry {
        original_sql: row.original_sql,
        bind_sql: row.bind_sql,
        default_db,
        status,
        create_time: row.create_time,
        update_time: row.update_time,
        charset: row.charset,
        collation: row.collation,
        source: row.source,
        sql_digest: effective_digest.clone(),
        raw_sql_digest: row.sql_digest,
        plan_digest: row.plan_digest,
        fuzzy_digest,
        table_names,
        is_universal,
        unported_ast,
        invalid: AtomicBool::new(false),
        compiled_id: OnceLock::new(),
        compiled_hints: OnceLock::new(),
    });
    Some((effective_digest, entry))
}

// go: pkg/bindinfo/global_handle.go newBinding L2 (reads BindInfoRow from direct KV instead of chunk.Row)
fn build_binding_entry(row: BindInfoRow) -> Option<(String, Arc<SqlBindingEntry>)> {
    let (effective_digest, entry) = build_binding_entry_unvalidated(row)?;
    // Go pkg/bindinfo/binding.go:142: skip prepareHints for deleted rows so compiled_id stays
    // empty and Binding.isSame falls back to BindSQL equality.
    if entry.status != "deleted" {
        prepare_binding_hints_if_registered(&entry);
    }
    Some((effective_digest, entry))
}

// glue: sort bindings descending by (update_time, create_time, sql_digest, bind_sql)
fn sort_bindings_desc(entries: &mut [Arc<SqlBindingEntry>]) {
    entries.sort_by(|a, b| {
        let u = compare_time(&b.update_time, &a.update_time);
        if u != CmpOrdering::Equal {
            return u;
        }
        let c = compare_time(&b.create_time, &a.create_time);
        if c != CmpOrdering::Equal {
            return c;
        }
        (&a.sql_digest, &a.bind_sql).cmp(&(&b.sql_digest, &b.bind_sql))
    });
}

/// Canonical fingerprint of surviving non-deleted bindings so unchanged periodic reloads keep
/// the existing [`BindInfoSnapshot`] (and its lazily compiled `HintsSet` caches).
type SnapshotFingerprint = Vec<(
    String,
    String,
    String,
    String,
    String,
    String,
    Vec<u8>,
    Vec<u8>,
    String,
    String,
    String,
    String,
)>;

/// Immutable snapshot of global SQL bindings from `mysql.bind_info`.
#[derive(Clone, Debug, Default)]
pub struct BindInfoSnapshot {
    /// Exact normalized binding digests (`DigestNormalized(original_sql)` or `sql_digest`)
    /// -> surviving enabled non-universal entry.
    exact_entries: HashMap<String, Arc<SqlBindingEntry>>,
    /// Fuzzy digest (`RestoreWithoutDB` + `NormalizeDigestForBinding`) -> enabled entries.
    fuzzy_entries: HashMap<String, Vec<Arc<SqlBindingEntry>>>,
    /// Surviving non-`"deleted"` bindings grouped by `effective_digest`, ordered ascending by
    /// each group's latest `(update_time, create_time)` so LRU insertion evicts oldest first.
    grouped_entries: Vec<(String, Vec<Arc<SqlBindingEntry>>)>,
    /// All surviving non-`"deleted"` global bindings (including `"disabled"`), sorted descending
    /// by `(update_time, create_time)` for `SHOW GLOBAL BINDINGS` (`pkg/executor/show.go:343-350`).
    all_entries: Vec<Arc<SqlBindingEntry>>,
    /// Number of surviving enabled binding rows in this snapshot.
    enabled_count: usize,
    /// Raw count of rows in `mysql.bind_info` whose `status` is `"enabled"` or `"using"`
    /// (`SELECT count(*) FROM mysql.bind_info WHERE status = 'enabled' OR status = 'using'`).
    raw_enabled_table_count: i64,
    /// Maximum `update_time` across all non-builtin rows in the snapshot (Go `lastUpdateTime`).
    max_update_time: Time,
    /// Sorted canonical metadata fingerprint of surviving non-deleted rows.
    fingerprint: SnapshotFingerprint,
}

impl BindInfoSnapshot {
    /// Builds a snapshot from raw rows scanned out of `mysql.bind_info`.
    ///
    /// Reconciles multiple rows per `sql_digest` in `(update_time, create_time)` ascending order
    /// via `merge_bindings` + `remove_deleted_bindings` (mirroring Go's `LoadFromStorageToCache`),
    /// keeping all non-`"deleted"` rows in [`Self::all_bindings`] and indexing rows whose final
    /// status is `"enabled"` or `"using"` for plan matching.
    // glue: reconcile mysql.bind_info rows into an immutable lookup snapshot
    pub fn from_rows(mut rows: Vec<BindInfoRow>) -> Self {
        let raw_enabled_table_count = rows
            .iter()
            .filter(|r| is_binding_enabled(&r.status))
            .count() as i64;
        rows.sort_by(|a, b| {
            let u = compare_time(&a.update_time, &b.update_time);
            if u != CmpOrdering::Equal {
                return u;
            }
            compare_time(&a.create_time, &b.create_time)
        });

        let mut max_update_time = *ZeroTimestamp;
        let mut grouped_map: HashMap<String, Vec<Arc<SqlBindingEntry>>> = HashMap::new();
        for row in rows {
            if row.original_sql == BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK
                || row.source.eq_ignore_ascii_case("builtin")
                || row.status.eq_ignore_ascii_case("builtin")
            {
                continue;
            }
            if compare_time(&row.update_time, &max_update_time) == CmpOrdering::Greater {
                max_update_time = row.update_time;
            }
            let Some((effective_digest, entry)) = build_binding_entry(row) else {
                continue;
            };
            let existing = grouped_map.remove(&effective_digest).unwrap_or_default();
            let merged = remove_deleted_bindings(merge_bindings(&existing, &[entry]));
            if !merged.is_empty() {
                grouped_map.insert(effective_digest, merged);
            }
        }

        Self::from_grouped_map(grouped_map, raw_enabled_table_count, max_update_time)
    }

    // glue: build immutable BindInfoSnapshot from a reconciled grouped_map
    fn from_grouped_map(
        grouped_map: HashMap<String, Vec<Arc<SqlBindingEntry>>>,
        raw_enabled_table_count: i64,
        max_update_time: Time,
    ) -> Self {
        // Order groups ascending by each group's latest `(update_time, create_time)` (break ties
        // by digest) so inserting into `FuzzyBindingCache` matches Go's `ORDER BY update_time,
        // create_time` eviction order.
        let mut grouped_entries: Vec<(String, Vec<Arc<SqlBindingEntry>>)> =
            grouped_map.into_iter().collect();
        grouped_entries.sort_by(|(da, a), (db, b)| {
            let latest_a = a
                .iter()
                .max_by(|x, y| {
                    compare_time(&x.update_time, &y.update_time)
                        .then_with(|| compare_time(&x.create_time, &y.create_time))
                })
                .expect("non-empty binding group");
            let latest_b = b
                .iter()
                .max_by(|x, y| {
                    compare_time(&x.update_time, &y.update_time)
                        .then_with(|| compare_time(&x.create_time, &y.create_time))
                })
                .expect("non-empty binding group");
            compare_time(&latest_a.update_time, &latest_b.update_time)
                .then_with(|| compare_time(&latest_a.create_time, &latest_b.create_time))
                .then_with(|| da.cmp(db))
        });

        let mut exact_entries: HashMap<String, Arc<SqlBindingEntry>> = HashMap::new();
        let mut fuzzy_entries: HashMap<String, Vec<Arc<SqlBindingEntry>>> = HashMap::new();
        let mut all_entries: Vec<Arc<SqlBindingEntry>> = Vec::new();
        let mut fingerprint: SnapshotFingerprint = Vec::new();
        let mut enabled_count = 0usize;

        for (effective_digest, entries) in &grouped_entries {
            for entry in entries {
                fingerprint.push((
                    effective_digest.clone(),
                    entry.raw_sql_digest.clone(),
                    entry.original_sql.clone(),
                    entry.bind_sql.clone(),
                    entry.default_db.clone(),
                    entry.status.clone(),
                    entry.create_time.string(),
                    entry.update_time.string(),
                    entry.charset.clone(),
                    entry.collation.clone(),
                    entry.source.clone(),
                    entry.plan_digest.clone(),
                ));
                if entry.is_binding_enabled() {
                    enabled_count += 1;
                    if !entry.fuzzy_digest.is_empty() {
                        fuzzy_entries
                            .entry(entry.fuzzy_digest.clone())
                            .or_default()
                            .push(Arc::clone(entry));
                    }
                    if !entry.is_universal {
                        exact_entries.insert(effective_digest.clone(), Arc::clone(entry));
                    }
                }
                all_entries.push(Arc::clone(entry));
            }
        }
        fingerprint.sort();
        sort_bindings_desc(&mut all_entries);

        Self {
            exact_entries,
            fuzzy_entries,
            grouped_entries,
            all_entries,
            enabled_count,
            raw_enabled_table_count,
            max_update_time,
            fingerprint,
        }
    }

    /// Number of enabled global bindings in this snapshot.
    // glue: diagnostic count of enabled bindings
    pub fn enabled_count(&self) -> usize {
        self.enabled_count
    }

    /// Raw count of `mysql.bind_info` rows with `status IN ('enabled', 'using')`.
    // glue: SHOW BINDING_CACHE STATUS bindings_in_table count
    pub fn raw_enabled_table_count(&self) -> i64 {
        self.raw_enabled_table_count
    }

    /// Maximum `update_time` observed across all non-builtin rows in this snapshot.
    // glue: last_plan_binding_update_time source
    pub fn max_update_time(&self) -> Time {
        self.max_update_time
    }

    /// All surviving non-`"deleted"` global bindings sorted descending by
    /// `(update_time, create_time)` (mirrors `BindHandle().GetAllGlobalBindings()` +
    /// `ShowExec.fetchShowBind`'s `sort.Slice`).
    // glue: list all non-deleted global bindings for SHOW GLOBAL BINDINGS
    pub fn all_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.all_entries.iter().map(Arc::clone).collect()
    }

    /// Returns `true` if any non-deleted (available) global binding exists for `sql_digest`
    /// (`HasAvailableBinding` check in `CaptureBaselines`).
    // glue: snapshot HasAvailableBinding lookup by sql_digest
    pub fn has_available_binding(&self, sql_digest: &str) -> bool {
        self.all_entries
            .iter()
            .any(|e| e.sql_digest == sql_digest && e.is_binding_available())
    }

    /// Returns candidate enabled global bindings matching `fuzzy_digest` (and an optional
    /// exact-digest entry for fail-closed handling when `bind_sql` used an unported AST).
    // glue: candidate lookup for planner bindinfo matching
    pub fn candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        if self.exact_entries.is_empty() && self.fuzzy_entries.is_empty() {
            return SqlBindingLookup::None;
        }
        let by_fuzzy: Vec<Arc<SqlBindingEntry>> = fuzzy_digest
            .and_then(|fd| self.fuzzy_entries.get(fd))
            .map(|v| v.iter().map(Arc::clone).collect())
            .unwrap_or_default();
        let exact_fallback = exact_digest
            .and_then(|ed| self.exact_entries.get(ed))
            .map(Arc::clone);
        if by_fuzzy.is_empty() && exact_fallback.is_none() {
            SqlBindingLookup::None
        } else {
            SqlBindingLookup::Candidates {
                by_fuzzy,
                exact_fallback,
            }
        }
    }

    /// Returns `true` if any enabled global binding matches the statement.
    // glue: convenience matcher used by domain unit tests
    pub fn matches(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
        current_db: &str,
        stmt_tables: &[(String, String)],
        enable_fuzzy_binding: bool,
    ) -> bool {
        if self.exact_entries.is_empty() && self.fuzzy_entries.is_empty() {
            return false;
        }
        if let Some(fd) = fuzzy_digest
            && let Some(entries) = self.fuzzy_entries.get(fd)
        {
            let current_db_lower = current_db.to_lowercase();
            for entry in entries {
                if entry.is_universal && !enable_fuzzy_binding {
                    continue;
                }
                if fuzzy_match_binding_table_name_wildcards(
                    &current_db_lower,
                    stmt_tables,
                    &entry.table_names,
                )
                .is_some()
                {
                    return true;
                }
            }
        }
        if let Some(ed) = exact_digest
            && self.exact_entries.contains_key(ed)
        {
            return true;
        }
        false
    }
}

/// Thread-safe global binding handle / cache backed by [`FuzzyBindingCache`] (LRU bounded by
/// `tidb_mem_quota_binding_cache`) and `last_plan_binding_update_time` status reporting.
pub struct BindInfoCache {
    snapshot: RwLock<Arc<BindInfoSnapshot>>,
    fuzzy_cache: RwLock<Arc<FuzzyBindingCache>>,
    generation: AtomicU64,
    last_update_time: RwLock<Time>,
    mem_capacity: AtomicI64,
    loaded: AtomicBool,
    /// Per-row consecutive transient validation failure counter across reload rounds (`#1329`).
    consecutive_transient_failures: TransientFailureMap,
}

impl Default for BindInfoCache {
    // glue: default unloaded BindInfoCache
    fn default() -> Self {
        Self::new()
    }
}

impl BindInfoCache {
    /// Creates an unloaded [`BindInfoCache`] sized from `MemQuotaBindingCache`.
    // go: pkg/bindinfo/global_handle.go NewGlobalBindingHandle L2 (lock-free BindInfoCache + FuzzyBindingCache)
    pub fn new() -> Self {
        let cap = MemQuotaBindingCache.load(Ordering::SeqCst);
        Self {
            snapshot: RwLock::new(Arc::new(BindInfoSnapshot::default())),
            fuzzy_cache: RwLock::new(Arc::new(FuzzyBindingCache::with_capacity(true, cap))),
            generation: AtomicU64::new(0),
            last_update_time: RwLock::new(*ZeroTimestamp),
            mem_capacity: AtomicI64::new(cap),
            loaded: AtomicBool::new(false),
            consecutive_transient_failures: Mutex::new(HashMap::new()),
        }
    }

    // glue: access per-domain consecutive transient validation failure counter (#1329)
    pub(crate) fn transient_failure_tracker(&self) -> &TransientFailureMap {
        &self.consecutive_transient_failures
    }

    /// Resets the binding cache and clears `last_update_time` (mirrors Go `globalBindingHandle.Reset`).
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.Reset L2 (statusvar registration lives on Domain lifecycle so dropped test domains unregister cleanly)
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.Clear L2 (clears cache and resets last_update_time together with Reset)
    pub fn reset(&self) {
        let mut snap_guard = self.snapshot.write();
        self.set_last_update_time(*ZeroTimestamp);
        let cap = MemQuotaBindingCache.load(Ordering::SeqCst);
        self.mem_capacity.store(cap, Ordering::SeqCst);
        {
            let mut fc_guard = self.fuzzy_cache.write();
            *fc_guard = Arc::new(FuzzyBindingCache::with_capacity(true, cap));
            self.generation.fetch_add(1, Ordering::AcqRel);
        }
        self.consecutive_transient_failures.lock().clear();
        *snap_guard = Arc::new(BindInfoSnapshot::default());
        self.loaded.store(false, Ordering::Release);
        drop(snap_guard);
        self.update_metrics();
    }

    /// Returns the newest `update_time` loaded from `mysql.bind_info`.
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.getLastUpdateTime L1
    pub fn get_last_update_time(&self) -> Time {
        *self.last_update_time.read()
    }

    /// Updates the cached `last_plan_binding_update_time`.
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.setLastUpdateTime L1
    pub fn set_last_update_time(&self, t: Time) {
        *self.last_update_time.write() = t;
    }

    /// Resets the memory capacity for the LRU binding cache without evicting existing entries.
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.SetBindingCacheCapacity L1
    pub fn set_binding_cache_capacity(&self, capacity: i64) {
        self.mem_capacity.store(capacity, Ordering::SeqCst);
        self.fuzzy_cache.read().set_mem_capacity(capacity);
        tidb_metrics::binding_cache_mem_limit_set(capacity as f64);
    }

    /// Returns the tracked memory usage (in bytes) of cached global bindings.
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.GetMemUsage L1
    pub fn get_mem_usage(&self) -> i64 {
        self.fuzzy_cache.read().get_mem_usage()
    }

    /// Returns the configured memory capacity (in bytes) of the global binding cache.
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.GetMemCapacity L1
    pub fn get_mem_capacity(&self) -> i64 {
        self.fuzzy_cache.read().get_mem_capacity()
    }

    /// Returns `true` once at least one [`BindInfoSnapshot`] has been successfully stored.
    // glue: track whether initial mysql.bind_info load has succeeded
    pub fn is_loaded(&self) -> bool {
        self.loaded.load(Ordering::Acquire)
    }

    /// Returns `true` if LRU eviction or quota rejection occurred on the active cache.
    // glue: Decision 4A zero-cost fast guard
    pub fn has_evicted(&self) -> bool {
        self.fuzzy_cache.read().has_evicted()
    }

    /// Returns any `sql_digest` values indexed under `fuzzy_digest` that are missing from LRU.
    // glue: Decision 4A evicted-digest query
    pub fn missing_sql_digests(&self, fuzzy_digest: &str) -> Vec<String> {
        self.fuzzy_cache.read().missing_sql_digests(fuzzy_digest)
    }

    /// Returns the current [`FuzzyBindingCache`] handle.
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.getCache L1
    pub fn fuzzy_cache(&self) -> Arc<FuzzyBindingCache> {
        Arc::clone(&self.fuzzy_cache.read())
    }

    /// Returns the current cache generation paired atomically with its [`FuzzyBindingCache`] handle.
    // glue: atomic (generation, FuzzyBindingCache) pair for stale-preload & singleflight isolation
    pub fn fuzzy_cache_with_gen(&self) -> (u64, Arc<FuzzyBindingCache>) {
        let guard = self.fuzzy_cache.read();
        (self.generation.load(Ordering::Acquire), Arc::clone(&guard))
    }

    /// Returns the current monotonic cache generation.
    // glue: cache generation counter bumped on every FuzzyBindingCache swap
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Replaces the active snapshot atomically, rebuilding the LRU [`FuzzyBindingCache`] only when
    /// the surviving rows changed (so steady-state `bind_info_lease` reloads preserve both lazily
    /// compiled `HintsSet` entries and hot preloaded LRU entries), and updates Prometheus gauges.
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.setCache L1
    pub fn store(&self, snapshot: BindInfoSnapshot) {
        self.store_inner(snapshot, false);
    }

    /// Forces a full rebuild of the LRU [`FuzzyBindingCache`] from `snapshot` (for explicit
    /// `ADMIN RELOAD BINDINGS`, matching Go `LoadFromStorageToCache(true)`).
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.LoadFromStorageToCache L2 (merges direct-KV BindInfoSnapshot into FuzzyBindingCache)
    pub fn store_full(&self, snapshot: BindInfoSnapshot) {
        self.store_inner(snapshot, true);
    }

    // glue: shared snapshot-swap implementation serialized by snapshot write lock
    fn store_inner(&self, snapshot: BindInfoSnapshot, force_full: bool) {
        let mut snap_guard = self.snapshot.write();
        let unchanged = !force_full
            && self.loaded.load(Ordering::Relaxed)
            && snap_guard.fingerprint == snapshot.fingerprint
            && snap_guard.raw_enabled_table_count == snapshot.raw_enabled_table_count;

        if force_full
            || compare_time(&snapshot.max_update_time, &self.get_last_update_time())
                == CmpOrdering::Greater
        {
            self.set_last_update_time(snapshot.max_update_time);
        }

        if !unchanged {
            let build_cap = self.mem_capacity.load(Ordering::SeqCst);
            let new_fuzzy = FuzzyBindingCache::with_capacity(true, build_cap);
            let mut warned_quota = false;
            // Insert groups ordered by `(update_time, create_time)` ascending (matching Go's
            // `ORDER BY update_time, create_time`) so under quota overflow the oldest bindings
            // are evicted first and the newest remain resident in LRU.
            let mut ordered: Vec<(&String, &Vec<Arc<SqlBindingEntry>>)> = snapshot
                .grouped_entries
                .iter()
                .map(|(k, v)| (k, v))
                .collect();
            ordered.sort_by(|(da, ea), (db, eb)| {
                let max_key = |entries: &[Arc<SqlBindingEntry>]| -> (Time, Time) {
                    entries
                        .iter()
                        .map(|e| (e.update_time, e.create_time))
                        .max_by(|(ua, ca), (ub, cb)| {
                            compare_time(ua, ub).then_with(|| compare_time(ca, cb))
                        })
                        .unwrap_or((*ZeroTimestamp, *ZeroTimestamp))
                };
                let (ua, ca) = max_key(ea);
                let (ub, cb) = max_key(eb);
                compare_time(&ua, &ub)
                    .then_with(|| compare_time(&ca, &cb))
                    .then_with(|| da.cmp(db))
            });
            for (sql_digest, entries) in ordered {
                let cloned: Vec<Arc<SqlBindingEntry>> = entries.iter().map(Arc::clone).collect();
                if let Err(err) = new_fuzzy.set_binding(sql_digest, cloned)
                    && !warned_quota
                {
                    warned_quota = true;
                    tidb_base::log_warn!("BindHandle.Update", "error" => &err);
                }
            }
            {
                let mut fc_guard = self.fuzzy_cache.write();
                // Re-apply latest mem_capacity under the write lock so a concurrent
                // `set_binding_cache_capacity` call during rebuild is never lost.
                let latest_cap = self.mem_capacity.load(Ordering::SeqCst);
                if latest_cap != build_cap {
                    new_fuzzy.set_mem_capacity(latest_cap);
                }
                *fc_guard = Arc::new(new_fuzzy);
                self.generation.fetch_add(1, Ordering::AcqRel);
            }
            *snap_guard = Arc::new(snapshot);
        }
        drop(snap_guard);
        self.loaded.store(true, Ordering::Release);
        self.update_metrics();
    }

    /// Merges bindings fetched on-demand from storage for an evicted `sql_digest` into `target_cache`
    /// ONLY if `target_cache` is still the active [`FuzzyBindingCache`] (`pkg/bindinfo/binding_cache.go:175-186`).
    ///
    /// If a concurrent reload (`ADMIN RELOAD BINDINGS` or `bind_info_lease`) swapped in a newer
    /// cache while the preload was in flight, the merge is skipped (and even in a concurrent swap
    /// window, mutations only touch `target_cache`, never the new live cache), so a stale preload
    /// can never resurrect a dropped binding.
    // glue: Decision 4A generation-safe merge of on-demand reloaded bindings
    pub fn merge_loaded_bindings_into(
        &self,
        target_cache: &Arc<FuzzyBindingCache>,
        sql_digest: &str,
        loaded: Vec<Arc<SqlBindingEntry>>,
    ) {
        self.merge_loaded_bindings_into_at_schema_version(target_cache, sql_digest, loaded, None);
    }

    /// Like [`Self::merge_loaded_bindings_into`], recording a schema-versioned negative marker on
    /// `target_cache` when on-demand validation returns no surviving bindings (`#1329`,
    /// `rs-native-opt`) while keeping `fuzzy2sql_digests` intact so recreating a dropped table
    /// recovers the binding automatically once `schema_meta_version` advances.
    // glue: Decision 4A generation-safe merge with schema-versioned negative marker (#1329)
    pub fn merge_loaded_bindings_into_at_schema_version(
        &self,
        target_cache: &Arc<FuzzyBindingCache>,
        sql_digest: &str,
        loaded: Vec<Arc<SqlBindingEntry>>,
        validated_schema_version: Option<i64>,
    ) {
        let is_current = {
            let cur = self.fuzzy_cache.read();
            Arc::ptr_eq(&cur, target_cache)
        };
        if !is_current {
            return;
        }
        let old = target_cache.get_binding(sql_digest).unwrap_or_default();
        let merged = remove_deleted_bindings(merge_bindings(&old, &loaded));
        if !merged.is_empty() {
            if let Err(err) = target_cache.set_binding(sql_digest, merged) {
                tidb_base::log_warn!("update binding cache error", "error" => &err);
            }
        } else if let Some(schema_ver) = validated_schema_version {
            // Preserve `fuzzy2sql_digests` (Go binding_cache.go:174-186) so recreating a dropped
            // table recovers the binding once DDL advances `schema_meta_version`, while skipping
            // redundant full scans of `mysql.bind_info` while the schema version is unchanged.
            target_cache.mark_invalid_on_demand(sql_digest, schema_ver);
        }
        self.update_metrics();
    }

    /// Merges bindings fetched on-demand from storage for an evicted `sql_digest` into the current
    /// live LRU cache (convenience wrapper over [`Self::merge_loaded_bindings_into`]).
    // glue: Decision 4A merge on-demand reloaded bindings into live FuzzyBindingCache
    pub fn merge_loaded_bindings(&self, sql_digest: &str, loaded: Vec<Arc<SqlBindingEntry>>) {
        let fuzzy = self.fuzzy_cache();
        self.merge_loaded_bindings_into(&fuzzy, sql_digest, loaded);
    }

    // glue: sync Prometheus gauges with current LRU cache state (Go global_handle.go:231-233)
    fn update_metrics(&self) {
        let fuzzy = self.fuzzy_cache();
        tidb_metrics::binding_cache_mem_usage_set(fuzzy.get_mem_usage() as f64);
        tidb_metrics::binding_cache_mem_limit_set(fuzzy.get_mem_capacity() as f64);
        tidb_metrics::binding_cache_num_bindings_set(fuzzy.total_bindings() as f64);
    }

    /// Returns the currently loaded [`BindInfoSnapshot`].
    // glue: load current BindInfoSnapshot
    pub fn load(&self) -> Arc<BindInfoSnapshot> {
        Arc::clone(&self.snapshot.read())
    }

    /// Returns the total number of binding entries currently held in the LRU cache
    /// (Go `globalBindingHandle.Size()`).
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.Size L1
    pub fn size(&self) -> usize {
        self.fuzzy_cache.read().total_bindings()
    }

    /// Returns the count of enabled bindings currently held in the LRU cache
    /// (`SHOW BINDING_CACHE STATUS` `Bindings_in_cache`).
    // glue: enabled cached binding entries
    pub fn enabled_count(&self) -> usize {
        self.fuzzy_cache.read().enabled_count()
    }

    /// Returns `true` if at least one enabled global binding is currently loaded.
    // glue: fast-path non-empty check
    pub fn has_any(&self) -> bool {
        self.fuzzy_cache.read().has_any_enabled()
    }

    /// Returns all surviving non-`"deleted"` global bindings held in the LRU cache sorted
    /// descending by `(update_time, create_time)` for `SHOW GLOBAL BINDINGS`.
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.GetAllGlobalBindings L1
    pub fn all_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.fuzzy_cache.read().all_bindings_sorted()
    }

    /// Looks up candidate enabled bindings in the live LRU cache.
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.MatchGlobalBinding L2 (returns candidates for planner match_sql_binding)
    pub fn candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        self.fuzzy_cache
            .read()
            .candidates(exact_digest, fuzzy_digest)
    }

    /// Matches a statement against the latest loaded snapshot.
    // glue: synchronous match helper used by domain unit tests
    pub fn matches(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
        current_db: &str,
        stmt_tables: &[(String, String)],
        enable_fuzzy_binding: bool,
    ) -> bool {
        self.load().matches(
            exact_digest,
            fuzzy_digest,
            current_db,
            stmt_tables,
            enable_fuzzy_binding,
        )
    }
}

impl Statistics for BindInfoCache {
    // go: pkg/bindinfo/global_handle.go globalBindingHandle.GetScope L1
    fn get_scope(&self, _status: &str) -> ScopeFlag {
        ScopeSession
    }

    // go: pkg/bindinfo/global_handle.go globalBindingHandle.Stats L1
    fn stats(&self, _vars: Option<&SessionVars>) -> Result<HashMap<String, StatusValue>, Error> {
        let mut m = HashMap::with_capacity(1);
        let ts = String::from_utf8_lossy(&self.get_last_update_time().string()).into_owned();
        m.insert(
            LAST_PLAN_BINDING_UPDATE_TIME.to_owned(),
            StatusValue::Str(ts),
        );
        Ok(m)
    }
}

// glue: check whether err is a permanent missing schema/table error (1049/1146)
fn is_missing_schema_object(mut err: &Error) -> bool {
    loop {
        if err.equal(&ErrTableNotExists)
            || err.equal(&ErrDatabaseNotExists)
            || matches!(err.code(), 1146 | 1049)
        {
            return true;
        }
        match err.cause() {
            Some(c) => err = c,
            None => return false,
        }
    }
}

// glue: lastUpdateTime - 10s incremental window boundary (Go pkg/bindinfo/global_handle.go:202-209)
fn subtract_time_lag_tolerance(t: Time, loc: &Arc<Location>) -> Time {
    if t.is_zero() {
        return *ZeroTimestamp;
    }
    let (gt, err) = t.go_time(loc);
    if err.is_err() {
        return *ZeroTimestamp;
    }
    let shifted = gt.add(-GO_SECOND * BIND_INFO_TIME_LAG_TOLERANCE_SECS);
    new_time(from_go_time(&shifted), t.tp(), t.fsp())
}

// glue: compare a scanned BindInfoRow against an already-validated cached SqlBindingEntry
fn row_matches_cached_entry(row: &BindInfoRow, entry: &SqlBindingEntry) -> bool {
    let norm_status = if row.status == "using" {
        "enabled"
    } else {
        row.status.as_str()
    };
    entry.status == norm_status
        && entry.original_sql == row.original_sql
        && entry.bind_sql == row.bind_sql
        && entry.default_db == row.default_db.to_lowercase()
        && compare_time(&entry.create_time, &row.create_time) == CmpOrdering::Equal
        && compare_time(&entry.update_time, &row.update_time) == CmpOrdering::Equal
        && entry.charset == row.charset
        && entry.collation == row.collation
        && entry.source == row.source
        && entry.plan_digest == row.plan_digest
}

// glue: compute effective cache digest matching build_binding_entry_unvalidated
fn effective_digest_for_row(row: &BindInfoRow) -> Option<String> {
    if !row.original_sql.is_empty() {
        Some(digest_normalized(&row.original_sql).string().to_owned())
    } else if !row.sql_digest.is_empty() {
        Some(row.sql_digest.clone())
    } else {
        None
    }
}

/// Validates `entry` asynchronously against `is` using `validator` (`#1329`).
///
/// Distinguishes two error classes:
/// - `Err(transient)`: TiKV/PD unreachable, schema load timeout, or non-resident retry exhaustion.
///   Caller MUST abort the reload round without replacing the cache or advancing `last_update_time`.
/// - `Ok(Err(invalid))`: permanent binding invalidity (dropped table/DB, syntax/hint/planner error,
///   incompatible metadata). Caller logs warn, advances `last_update_time`, and skips the row.
/// - `Ok(Ok(()))`: valid binding (or `"deleted"`, or unported `blocked-by:*` AST).
// glue: async binding validation with SIEVE preload (no-refill) and transient-vs-invalid error split (#1329)
pub(crate) async fn validate_binding_entry_async(
    entry: &SqlBindingEntry,
    is: &Arc<InfoSchemaV2>,
    validator: Option<PrepareBindingHintsFn>,
) -> Result<Result<(), Error>, Error> {
    // Go pkg/bindinfo/binding.go:142: deleted rows skip prepareHints so removeDeletedBindings runs.
    if entry.status == "deleted" {
        return Ok(Ok(()));
    }
    let Some(validator) = validator else {
        return Ok(Ok(()));
    };

    let mut pinned = Arc::new(PinnedTables::default());

    // Async preload referenced tables with `refill = false` so cold-table bindings never evict
    // the working set from InfoSchemaV2's SIEVE cache (M1). Missing-table errors are ignored here
    // (e.g. CTE names with empty schema) so the planner validator remains the single authority on
    // table/CTE resolution.
    if !entry.is_universal {
        for (raw_schema, raw_table) in &entry.table_names {
            if raw_table.is_empty() || raw_schema == "*" {
                continue;
            }
            let schema_name = if raw_schema.is_empty() {
                entry.default_db.as_str()
            } else {
                raw_schema.as_str()
            };
            if schema_name.is_empty() || schema_name == "*" {
                continue;
            }
            let schema_l = schema_name.to_lowercase();
            let table_l = raw_table.to_lowercase();
            if pinned.get_by_name(&schema_l, &table_l).is_some() {
                continue;
            }
            if pinned.len() >= MAX_BINDING_VALIDATION_PINNED_TABLES {
                return Ok(Err(tidb_base::errors::new(
                    "binding validation exceeded pinned table limit",
                )));
            }
            match is
                .table_by_name(
                    with_refill_option(Ctx::background(), false),
                    &CIStr::new(schema_name),
                    &CIStr::new(raw_table),
                )
                .await
            {
                Ok(tref) => {
                    Arc::make_mut(&mut pinned).insert(&schema_l, tref);
                }
                Err(err) if is_missing_schema_object(&err) => {}
                Err(err) if is_incompatible_metadata(&err) => return Ok(Err(err)),
                Err(err) => return Err(err),
            }
        }
    }

    loop {
        match validator(entry, Some(is), &pinned) {
            BindingValidationOutcome::Valid => return Ok(Ok(())),
            BindingValidationOutcome::Invalid(err) => return Ok(Err(err)),
            BindingValidationOutcome::NotResidentByName { schema, table } => {
                let schema_l = schema.to_lowercase();
                let table_l = table.to_lowercase();
                // Deterministic repeated miss for an already-pinned table is a validation bug,
                // not a transient storage error — classify as Invalid so sync never stalls (S1).
                if pinned.get_by_name(&schema_l, &table_l).is_some() {
                    return Ok(Err(tidb_base::errors::new(format!(
                        "binding validation repeated non-resident table miss for `{schema}`.`{table}`"
                    ))));
                }
                if pinned.len() >= MAX_BINDING_VALIDATION_PINNED_TABLES {
                    return Ok(Err(tidb_base::errors::new(
                        "binding validation exceeded pinned table limit",
                    )));
                }
                match is
                    .table_by_name(
                        with_refill_option(Ctx::background(), false),
                        &CIStr::new(&schema),
                        &CIStr::new(&table),
                    )
                    .await
                {
                    Ok(tref) => {
                        Arc::make_mut(&mut pinned).insert(&schema_l, tref);
                    }
                    Err(err)
                        if is_missing_schema_object(&err) || is_incompatible_metadata(&err) =>
                    {
                        return Ok(Err(err));
                    }
                    Err(err) => return Err(err),
                }
            }
            BindingValidationOutcome::NotResidentById { table_id } => {
                if pinned.get_by_id(table_id).is_some() || pinned.get_by_part_id(table_id).is_some()
                {
                    return Ok(Err(tidb_base::errors::new(format!(
                        "binding validation repeated non-resident table ID miss for {table_id}"
                    ))));
                }
                if pinned.len() >= MAX_BINDING_VALIDATION_PINNED_TABLES {
                    return Ok(Err(tidb_base::errors::new(
                        "binding validation exceeded pinned table limit",
                    )));
                }
                // Resolve table/partition ID via in-memory index first, then load through
                // `table_by_name(..., refill = false)` so TiKV/PD errors propagate as transient
                // instead of being swallowed to `Ok(None)` by `table_by_id_checked` (S2 + M1).
                let logical_id = if is.table_item_by_id(table_id).is_some() {
                    Some(table_id)
                } else {
                    is.table_id_by_partition_id(table_id)
                };
                let Some(item) = logical_id.and_then(|id| is.table_item_by_id(id)) else {
                    return Ok(Err(ErrTableNotExists.fast_gen_by_args(vec![
                        Arg::from("id"),
                        Arg::Int(table_id, "int64"),
                    ])));
                };
                match is
                    .table_by_name(
                        with_refill_option(Ctx::background(), false),
                        &item.db_name,
                        &item.table_name,
                    )
                    .await
                {
                    Ok(tref) => {
                        Arc::make_mut(&mut pinned).insert(&item.db_name.l, tref);
                    }
                    Err(err)
                        if is_missing_schema_object(&err) || is_incompatible_metadata(&err) =>
                    {
                        return Ok(Err(err));
                    }
                    Err(err) => return Err(err),
                }
            }
        }
    }
}

/// Scans `mysql.bind_info` directly from TiKV at a consistent snapshot (decoding `TIMESTAMP`
/// columns in UTC) and builds a [`BindInfoSnapshot`].
///
/// Returns `Ok(None)` when `InfoSchema` is not initialized or `mysql.bind_info` does not
/// exist in the schema (e.g. stripped mock stores in unrelated unit tests) without opening a
/// KV snapshot.
// glue: direct-KV full scan of mysql.bind_info (UTC convenience wrapper)
pub async fn load_bind_info_snapshot(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
) -> Result<Option<BindInfoSnapshot>, Error> {
    let loc = utc();
    load_bind_info_snapshot_with_loc(store, info_cache, policy, &loc).await
}

/// Like [`load_bind_info_snapshot`], decoding `mysql.bind_info` `TIMESTAMP(3)` columns in `loc`
/// (Go's pooled internal `do.sysSessionPool` session timezone latched once via
/// `loadCommonGlobalVariablesIfNeeded` / `CommonGlobalLoaded`).
// glue: direct-KV full scan of mysql.bind_info with explicit timestamp Location
pub async fn load_bind_info_snapshot_with_loc(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    loc: &Arc<Location>,
) -> Result<Option<BindInfoSnapshot>, Error> {
    load_bind_info_snapshot_validated(
        store,
        info_cache,
        policy,
        loc,
        None,
        true,
        global_prepare_binding_hints(),
        None,
    )
    .await
}

/// Loads `mysql.bind_info` with Go `LoadFromStorageToCache(fullLoad)` semantics (`#1329`):
///
/// - When `full_load` is `true` or `prev` is `None` / `prev_last_update_time.is_zero()`:
///   rebuilds from an empty map, validating every non-builtin, non-`"deleted"` row against
///   `InfoSchemaV2` via `validator`.
/// - When `full_load` is `false` and a previous snapshot exists: starts from a copy of the
///   previous cached groups (`h.getCache().Copy()`), processes rows with
///   `update_time > last_update_time - 10s`, preserves unchanged cached entries without
///   re-validating, and on validation failure advances `last_update_time` and skips the row
///   without removing any previously cached binding for the same `sql_digest`.
/// - On transient KV/schema-load errors, aborts the round so the caller retains the previous
///   cache and `last_update_time` untouched; if the same row fails transiently across
///   [`MAX_CONSECUTIVE_TRANSIENT_FAILURES`] consecutive rounds, it is skipped with a warning
///   (matching Go) on the next failure so one bad row cannot block other bindings indefinitely.
// glue: direct-KV full/incremental mysql.bind_info loader with planner validation (#1329)
#[allow(clippy::too_many_arguments)]
pub(crate) async fn load_bind_info_snapshot_validated(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    loc: &Arc<Location>,
    prev: Option<(&BindInfoSnapshot, Time)>,
    full_load: bool,
    validator: Option<PrepareBindingHintsFn>,
    transient_failures: Option<&TransientFailureMap>,
) -> Result<Option<BindInfoSnapshot>, Error> {
    let Some((is, tbl)) = resolve_bind_info_table_checked(info_cache).await? else {
        return Ok(None);
    };
    let mut rows = scan_bind_info_rows(store, &tbl, policy, loc).await?;
    let raw_enabled_table_count = rows
        .iter()
        .filter(|r| is_binding_enabled(&r.status))
        .count() as i64;
    rows.sort_by(|a, b| {
        let u = compare_time(&a.update_time, &b.update_time);
        if u != CmpOrdering::Equal {
            return u;
        }
        compare_time(&a.create_time, &b.create_time)
    });

    let incremental_prev = if full_load {
        None
    } else {
        prev.filter(|(_, last_update)| !last_update.is_zero())
    };
    // Bound WARNED_INVALID_LOAD_BINDINGS over process lifetime by clearing it on full reloads (N4).
    if incremental_prev.is_none() {
        WARNED_INVALID_LOAD_BINDINGS.lock().clear();
    }

    let (mut grouped_map, mut max_update_time, boundary) =
        if let Some((prev_snap, prev_last_update)) = incremental_prev {
            let map: HashMap<String, Vec<Arc<SqlBindingEntry>>> = prev_snap
                .grouped_entries
                .iter()
                .map(|(k, v)| (k.clone(), v.iter().map(Arc::clone).collect()))
                .collect();
            let boundary = subtract_time_lag_tolerance(prev_last_update, loc);
            (map, prev_last_update, Some(boundary))
        } else {
            (HashMap::new(), *ZeroTimestamp, None)
        };

    let mut validated_steps = 0usize;
    for row in rows {
        if row.original_sql == BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK
            || row.source.eq_ignore_ascii_case("builtin")
            || row.status.eq_ignore_ascii_case("builtin")
        {
            continue;
        }
        if let Some(ref b) = boundary
            && compare_time(&row.update_time, b) != CmpOrdering::Greater
        {
            continue;
        }
        // Go global_handle.go:243-247: advance lastUpdateTime even if this row is invalid.
        if compare_time(&row.update_time, &max_update_time) == CmpOrdering::Greater {
            max_update_time = row.update_time;
        }

        // On incremental reload, skip re-validating rows whose content is byte-for-byte
        // identical to an entry already present in the copied cache (`rs-native-opt`: avoids
        // redundant planner runs on 3s ticks and preserves cached entries if a table is dropped
        // within 10s).
        if incremental_prev.is_some()
            && let Some(digest) = effective_digest_for_row(&row)
            && let Some(existing) = grouped_map.get(&digest)
            && existing.iter().any(|e| row_matches_cached_entry(&row, e))
        {
            continue;
        }

        let Some((effective_digest, entry)) = build_binding_entry_unvalidated(row) else {
            continue;
        };

        validated_steps += 1;
        if validated_steps.is_multiple_of(VALIDATE_YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }

        let row_key: WarnedInvalidBindingKey =
            (effective_digest.clone(), entry.update_time.string());
        match validate_binding_entry_async(&entry, &is, validator).await {
            Ok(Ok(())) => {
                if let Some(failures) = transient_failures {
                    failures.lock().remove(&row_key);
                }
                let existing = grouped_map.remove(&effective_digest).unwrap_or_default();
                let merged = remove_deleted_bindings(merge_bindings(&existing, &[entry]));
                if !merged.is_empty() {
                    grouped_map.insert(effective_digest, merged);
                }
            }
            Ok(Err(err)) => {
                if let Some(failures) = transient_failures {
                    failures.lock().remove(&row_key);
                }
                let should_log = if incremental_prev.is_some() {
                    WARNED_INVALID_LOAD_BINDINGS.lock().insert(row_key)
                } else {
                    true
                };
                if should_log {
                    tidb_base::log_warn!(
                        "failed to generate bind record from data row",
                        "error" => &err,
                    );
                }
                // Go global_handle.go:251: continue without removing any prior cached binding.
                continue;
            }
            Err(err) => {
                if let Some(failures) = transient_failures {
                    let mut map = failures.lock();
                    let prev_count = map.get(&row_key).copied().unwrap_or(0);
                    if prev_count >= MAX_CONSECUTIVE_TRANSIENT_FAILURES {
                        map.remove(&row_key);
                        drop(map);
                        tidb_base::log_warn!(
                            "failed to generate bind record from data row",
                            "error" => &err,
                        );
                        continue;
                    }
                    map.insert(row_key, prev_count + 1);
                }
                return Err(err);
            }
        }
    }

    if let Some(failures) = transient_failures {
        failures.lock().clear();
    }

    Ok(Some(BindInfoSnapshot::from_grouped_map(
        grouped_map,
        raw_enabled_table_count,
        max_update_time,
    )))
}

/// Scans `mysql.bind_info` directly from TiKV and returns all valid non-builtin bindings matching
/// `sql_digest` (either stored `sql_digest` or `DigestNormalized(original_sql)`).
// glue: direct-KV scan filtered by sql_digest for Decision 4A on-demand reload
pub async fn load_bind_info_entries_for_digest(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    loc: &Arc<Location>,
    sql_digest: &str,
) -> Result<Vec<Arc<SqlBindingEntry>>, Error> {
    let (entries, _) = load_bind_info_entries_for_digest_validated(
        store,
        info_cache,
        policy,
        loc,
        sql_digest,
        global_prepare_binding_hints(),
    )
    .await?;
    Ok(entries)
}

// glue: direct-KV scan filtered by sql_digest with async binding validation and schema version (#1329)
pub(crate) async fn load_bind_info_entries_for_digest_validated(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    loc: &Arc<Location>,
    sql_digest: &str,
    validator: Option<PrepareBindingHintsFn>,
) -> Result<(Vec<Arc<SqlBindingEntry>>, Option<i64>), Error> {
    if sql_digest.is_empty() {
        return Ok((Vec::new(), None));
    }
    let Some((is, tbl)) = resolve_bind_info_table_checked(info_cache).await? else {
        return Ok((Vec::new(), None));
    };
    let validated_schema_version = Some(is.schema_meta_version());
    let rows = scan_bind_info_rows(store, &tbl, policy, loc).await?;
    let mut entries = Vec::new();
    let mut validated_steps = 0usize;
    for row in rows {
        let Some((effective_digest, entry)) = build_binding_entry_unvalidated(row) else {
            continue;
        };
        if effective_digest != sql_digest && entry.raw_sql_digest != sql_digest {
            continue;
        }
        validated_steps += 1;
        if validated_steps.is_multiple_of(VALIDATE_YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
        match validate_binding_entry_async(&entry, &is, validator).await? {
            Ok(()) => entries.push(entry),
            Err(err) => {
                tidb_base::log_warn!(
                    "failed to generate bind record from data row",
                    "error" => &err,
                );
            }
        }
    }
    Ok((entries, validated_schema_version))
}

/// Counts rows in `mysql.bind_info` with `status IN ('enabled', 'using')` directly from TiKV
/// without reloading or mutating [`BindInfoCache`], mirroring Go `ShowExec.fetchShowBindingCacheStatus`.
// glue: direct-KV count of enabled/using rows in mysql.bind_info for SHOW BINDING_CACHE STATUS
pub async fn count_enabled_bindings_in_storage(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
) -> Result<i64, Error> {
    let Some((_, tbl)) = resolve_bind_info_table_checked(info_cache).await? else {
        return Ok(0);
    };
    let status_col = req_col(&tbl, "status")?;
    let mut col_types: HashMap<i64, &FieldType> = HashMap::with_capacity(1);
    col_types.insert(status_col.id, &status_col.field_type);
    let handle_cols = handle_col_ids(&tbl);
    let loc = utc();

    let ver = store.current_version(GlobalTxnScope).await?;
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(
        snap.as_ref(),
        MetaReadTier::FullLoad,
        tidb_kv::option::InternalTxnBindInfo,
    );

    let start = tc::gen_table_record_prefix(tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut count = 0i64;
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let decoded =
                decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, &loc)?;
            let status = datum_string_or_empty(&decoded, status_col.id)?;
            if is_binding_enabled(&status) {
                count += 1;
            }
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();
    Ok(count)
}

// glue: resolve mysql.bind_info TableInfo from InfoCache, propagating transient KV errors
pub(crate) async fn resolve_bind_info_table_checked(
    info_cache: &InfoCache,
) -> Result<Option<(Arc<InfoSchemaV2>, Arc<TableInfo>)>, Error> {
    let Some(is) = info_cache.get_latest_uncounted() else {
        return Ok(None);
    };
    match is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("bind_info"),
        )
        .await
    {
        Ok(tbl_ref) => Ok(Some((is, Arc::clone(tbl_ref.meta())))),
        Err(err) if is_missing_schema_object(&err) => Ok(None),
        Err(err) => Err(err),
    }
}

// glue: direct-KV full table scan decoding all mysql.bind_info rows
async fn scan_bind_info_rows(
    store: &Arc<dyn Storage>,
    tbl: &TableInfo,
    policy: &MetaReadPolicy,
    loc: &Arc<Location>,
) -> Result<Vec<BindInfoRow>, Error> {
    let schema = BindInfoCols::resolve(tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(tbl);

    let ver = store.current_version(GlobalTxnScope).await?;
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(
        snap.as_ref(),
        MetaReadTier::FullLoad,
        tidb_kv::option::InternalTxnBindInfo,
    );

    let start = tc::gen_table_record_prefix(tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut rows = Vec::new();
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let decoded =
                decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, loc)?;
            rows.push(schema.decode(&decoded)?);
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();
    Ok(rows)
}

// glue: mirrors Go Binding.IsBindingEnabled (status == "enabled" || status == "using")
fn is_binding_enabled(status: &str) -> bool {
    status == "enabled" || status == "using"
}

// glue: mirrors Go pkg/bindinfo/binding_match.go fuzzyMatchBindingTableName returning wildcard count
fn fuzzy_match_binding_table_name_wildcards(
    current_db_lower: &str,
    stmt_tables: &[(String, String)],
    binding_tables: &[(String, String)],
) -> Option<usize> {
    if stmt_tables.len() != binding_tables.len() {
        return None;
    }
    let mut wildcards = 0usize;
    for ((stmt_schema, stmt_name), (bind_schema, bind_name)) in
        stmt_tables.iter().zip(binding_tables.iter())
    {
        if stmt_name != bind_name {
            return None;
        }
        if bind_schema == "*" {
            wildcards += 1;
            continue;
        }
        if bind_schema == stmt_schema || (stmt_schema.is_empty() && bind_schema == current_db_lower)
        {
            continue;
        }
        return None;
    }
    Some(wildcards)
}

// glue: compare two tidb_types::time::Time values using Time::compare
pub(crate) fn compare_time(a: &Time, b: &Time) -> CmpOrdering {
    match a.compare(b) {
        c if c < 0 => CmpOrdering::Less,
        c if c > 0 => CmpOrdering::Greater,
        _ => CmpOrdering::Equal,
    }
}

pub(crate) struct BindInfoCols<'a> {
    pub(crate) original_sql: &'a ColumnInfo,
    pub(crate) bind_sql: &'a ColumnInfo,
    pub(crate) default_db: &'a ColumnInfo,
    pub(crate) status: &'a ColumnInfo,
    pub(crate) create_time: Option<&'a ColumnInfo>,
    pub(crate) update_time: Option<&'a ColumnInfo>,
    pub(crate) charset: Option<&'a ColumnInfo>,
    pub(crate) collation: Option<&'a ColumnInfo>,
    pub(crate) source: Option<&'a ColumnInfo>,
    pub(crate) sql_digest: Option<&'a ColumnInfo>,
    pub(crate) plan_digest: Option<&'a ColumnInfo>,
}

impl<'a> BindInfoCols<'a> {
    // glue: resolve mysql.bind_info column metadata by lowercase name
    pub(crate) fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            original_sql: req_col(tbl, "original_sql")?,
            bind_sql: req_col(tbl, "bind_sql")?,
            default_db: req_col(tbl, "default_db")?,
            status: req_col(tbl, "status")?,
            create_time: opt_col(tbl, "create_time"),
            update_time: opt_col(tbl, "update_time"),
            charset: opt_col(tbl, "charset"),
            collation: opt_col(tbl, "collation"),
            source: opt_col(tbl, "source"),
            sql_digest: opt_col(tbl, "sql_digest"),
            plan_digest: opt_col(tbl, "plan_digest"),
        })
    }

    // glue: build col_id -> FieldType map for tablecodec row decoding
    pub(crate) fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(11);
        m.insert(self.original_sql.id, &self.original_sql.field_type);
        m.insert(self.bind_sql.id, &self.bind_sql.field_type);
        m.insert(self.default_db.id, &self.default_db.field_type);
        m.insert(self.status.id, &self.status.field_type);
        if let Some(c) = self.create_time {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.update_time {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.charset {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.collation {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.source {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.sql_digest {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.plan_digest {
            m.insert(c.id, &c.field_type);
        }
        m
    }

    // glue: decode one mysql.bind_info row from a datum map
    pub(crate) fn decode(&self, row: &HashMap<i64, Datum>) -> Result<BindInfoRow, Error> {
        Ok(BindInfoRow {
            original_sql: datum_string_or_empty(row, self.original_sql.id)?,
            bind_sql: datum_string_or_empty(row, self.bind_sql.id)?,
            default_db: datum_string_or_empty(row, self.default_db.id)?,
            status: datum_string_or_empty(row, self.status.id)?,
            create_time: self
                .create_time
                .map(|c| datum_time_or_zero(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            update_time: self
                .update_time
                .map(|c| datum_time_or_zero(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            charset: self
                .charset
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            collation: self
                .collation
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            source: self
                .source
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            sql_digest: self
                .sql_digest
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            plan_digest: self
                .plan_digest
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
        })
    }
}

// glue: find required column in TableInfo by lowercase name
fn req_col<'a>(tbl: &'a TableInfo, name: &str) -> Result<&'a ColumnInfo, Error> {
    opt_col(tbl, name).ok_or_else(|| {
        tidb_base::errors::new(format!("mysql.{} has no {} column", tbl.name.l, name))
    })
}

// glue: find optional column in TableInfo by lowercase name
fn opt_col<'a>(tbl: &'a TableInfo, name: &str) -> Option<&'a ColumnInfo> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name)
        .map(|c| c.as_ref())
}

// glue: compute handle column IDs for record decoding (mirrors stats_kv.rs)
pub(crate) fn handle_col_ids(tbl: &TableInfo) -> Vec<i64> {
    if tbl.is_common_handle {
        if let Some(pk) = tbl
            .indices
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|i| i.primary)
        {
            let cols = tbl.columns.as_deref().unwrap_or(&[]);
            return pk
                .columns
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .filter_map(|ic| cols.get(ic.offset as usize).map(|c| c.id))
                .collect();
        }
    } else if tbl.pk_is_handle
        && let Some(pk_col) = tbl
            .columns
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|c| has_pri_key_flag(c.field_type.get_flag()))
    {
        return vec![pk_col.id];
    }
    Vec::new()
}

// glue: decode rowcodec value and merge handle columns from record key (mirrors stats_kv.rs)
pub(crate) fn decode_record_datums(
    key: &[u8],
    val: &[u8],
    col_types: &HashMap<i64, &FieldType>,
    handle_cols: &[i64],
    loc: &Arc<tidb_base::gostd::time::Location>,
) -> Result<HashMap<i64, Datum>, Error> {
    let row = tc::decode_row_to_datum_map(val, col_types, Some(loc))?;
    if handle_cols.is_empty() {
        return Ok(row);
    }
    let handle = tc::decode_row_key(key)?;
    let (merged, res) =
        tc::decode_handle_to_datum_map(Some(&handle), handle_cols, col_types, Some(loc), Some(row));
    res?;
    Ok(merged)
}

// glue: extract UTF-8 string from Datum (empty when absent/null)
fn datum_string_or_empty(row: &HashMap<i64, Datum>, col_id: i64) -> Result<String, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(String::new());
    };
    if d.is_null() {
        return Ok(String::new());
    }
    match d.kind() {
        k if k == KindString => Ok(String::from_utf8_lossy(d.get_string()).into_owned()),
        k if k == KindBytes => Ok(String::from_utf8_lossy(d.get_bytes()).into_owned()),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for string column {col_id} in mysql.bind_info"
        ))),
    }
}

// glue: extract Time from Datum (zero when absent/null)
fn datum_time_or_zero(row: &HashMap<i64, Datum>, col_id: i64) -> Result<Time, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(Time::default());
    };
    if d.is_null() {
        return Ok(Time::default());
    }
    match d.kind() {
        k if k == KindMysqlTime => Ok(d.get_mysql_time()),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for timestamp column {col_id} in mysql.bind_info"
        ))),
    }
}
