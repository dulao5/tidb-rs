//! go-file: pkg/sessionctx/stmtctx/stmtctx.go
//!
//! `StatementContext` (block D00.1, part 1): the per-statement state the read path uses:
//! the type and error contexts, the warning handlers, the statement kind flags, the row
//! counters, the plan cache tracker and range fallback handler, the statement cache, the
//! push-down flags and the stale TSO provider.
//!
//! Not yet ported (registered as govec exemptions with the block they wait for): the
//! resource group tagger (Top SQL), the logical-plan build state (model.TableInfo keyed
//! maps, intset), and the statement label (ast). The SQL and plan digests are ported
//! (specs/D14.2-stmtsummary/spec.md §1).
//! `UsedStatsInfo` / `UsedStatsInfoForTable` (P1-1, VS2-05) are ported in this file.
//!
//! Mapping:
//! - In Go the statement context is itself the `WarnAppender` of its `types.Context`,
//!   `errctx.Context` and plan cache tracker (`sc` is passed to them). Here that role is a
//!   shared [`StmtWarnSink`]: it forwards to the current `WarnHandler`, so replacing the
//!   handler (as `Reset` may) is seen by the contexts, as with Go's pointer.
//! - `mu`, `stmtCache` and `StaleTSOProvider` are mutexes, as in Go. `Reset` takes
//!   `&mut self`, so their `TryLock` always succeeds (L2: Go's false result needs another
//!   goroutine holding a lock while the context is reset, which a `&mut` borrow excludes).
//! - `any` values are `Arc<dyn Any + Send + Sync>`.

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use tidb_parser::{Digest, normalize_digest};

use tidb_base::contextutil::{
    PlanCacheState, PlanCacheTracker, RangeFallbackHandler, SQLWarn, WarnAppender, WarnHandlerExt,
    WarnHandlerExtRef, gen_context_id, new_plan_cache_tracker, new_range_fallback_handler,
    new_static_warn_handler,
};
use tidb_base::dbterror::plannererrors;
use tidb_base::gostd::time::{Location, utc};
use tidb_base::mysql::PriorityEnum;
use tidb_base::{Arg, Error};
use tidb_execdetails::execdetails::{ExecDetails, RuntimeStatsColl, SyncExecDetails};
use tidb_types::context::{
    Context as TypeContext, DefaultStmtFlags, DefaultStmtNoWarningContext, Flags,
};

use crate::distsql_ctx::DistSQLContext;
use crate::errctx;
use tidb_kv::copr::{ResourceGroupTagBuilder, new_resource_group_tag_builder};
use tidb_kv::option::KvExecCounterHook;
use tidb_memory::action::{ActionRef, LogOnExceed};
use tidb_memory::tracker::Tracker;
use tidb_model::{StatsLoadItem, TableInfo, TableItemID};

static TASK_ID_ALLOC: AtomicU64 = AtomicU64::new(0);

/// AllocateTaskID allocates a new unique ID for a statement execution
// go: AllocateTaskID L1
pub fn allocate_task_id() -> u64 {
    TASK_ID_ALLOC.fetch_add(1, Ordering::SeqCst) + 1
}

/// ReferenceCount indicates the reference count of StmtCtx.
#[derive(Debug, Default)]
pub struct ReferenceCount(pub AtomicI32);

/// ReferenceCountIsFrozen indicates the current StmtCtx is resetting, it'll refuse all the
/// access from other sessions.
pub const ReferenceCountIsFrozen: i32 = -1;
/// ReferenceCountNoReference indicates the current StmtCtx is not accessed by other
/// sessions.
pub const ReferenceCountNoReference: i32 = 0;

impl ReferenceCount {
    /// TryIncrease tries to increase the reference count. There is a small chance that
    /// TryIncrease returns true while TryFreeze and UnFreeze are invoked successfully during
    /// the execution of TryIncrease.
    // go: ReferenceCount.TryIncrease L1
    pub fn try_increase(&self) -> bool {
        let mut ref_cnt = self.0.load(Ordering::SeqCst);
        while ref_cnt != ReferenceCountIsFrozen
            && self
                .0
                .compare_exchange(
                    ref_cnt,
                    ref_cnt.wrapping_add(1),
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_err()
        {
            ref_cnt = self.0.load(Ordering::SeqCst);
        }
        ref_cnt != ReferenceCountIsFrozen
    }

    /// Decrease decreases the reference count.
    // go: ReferenceCount.Decrease L1
    pub fn decrease(&self) {
        let mut ref_cnt = self.0.load(Ordering::SeqCst);
        while self
            .0
            .compare_exchange(
                ref_cnt,
                ref_cnt.wrapping_sub(1),
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            ref_cnt = self.0.load(Ordering::SeqCst);
        }
    }

    /// TryFreeze tries to freeze the StmtCtx to frozen before resetting the old StmtCtx.
    // go: ReferenceCount.TryFreeze L1
    pub fn try_freeze(&self) -> bool {
        self.0.load(Ordering::SeqCst) == ReferenceCountNoReference
            && self
                .0
                .compare_exchange(
                    ReferenceCountNoReference,
                    ReferenceCountIsFrozen,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
    }

    /// UnFreeze unfreeze the frozen StmtCtx thus the other session can access this StmtCtx.
    // go: ReferenceCount.UnFreeze L1
    pub fn un_freeze(&self) {
        self.0.store(ReferenceCountNoReference, Ordering::SeqCst);
    }
}

/// ReservedRowIDAlloc is used to reserve autoID for the auto_increment column.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReservedRowIDAlloc {
    base: i64,
    max: i64,
}

impl ReservedRowIDAlloc {
    /// Reset resets the base and max of reserved rowIDs.
    // go: ReservedRowIDAlloc.Reset L1
    pub fn reset(&mut self, base: i64, maxv: i64) {
        self.base = base;
        self.max = maxv;
    }

    /// Consume consumes a reserved rowID. If the second return value is false, it means the
    /// reserved rowID is exhausted.
    // go: ReservedRowIDAlloc.Consume L1
    pub fn consume(&mut self) -> (i64, bool) {
        if self.base < self.max {
            self.base += 1;
            return (self.base, true);
        }
        (0, false)
    }

    /// Exhausted returns whether the reserved rowID is exhausted.
    // go: ReservedRowIDAlloc.Exhausted L1
    pub fn exhausted(&self) -> bool {
        self.base >= self.max
    }
}

/// `stmtCtxMu`: the row counters and the message, under `StatementContext.mu`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct StmtCtxMu {
    affected_rows: u64,
    found_rows: u64,
    // These variables serve a similar purpose to those in MySQL's `COPY_INFO`, they are
    // used to count rows for INSERT/REPLACE/UPDATE queries.
    records: u64,
    deleted: u64,
    updated: u64,
    copied: u64,
    touched: u64,
    message: String,
}

impl StmtCtxMu {
    // go: stmtCtxMu.reset L1
    fn reset(&mut self) {
        self.affected_rows = 0;
        self.copied = 0;
        self.deleted = 0;
        self.found_rows = 0;
        self.message.clear();
        self.records = 0;
        self.touched = 0;
        self.updated = 0;
    }
}

/// The evaluator of a [`StaleTSOProvider`].
pub type StaleTSOEval = Box<dyn FnMut() -> Result<u64, Error> + Send>;

/// `staleTSOProvider`: the lazily evaluated stale read TSO of the statement.
#[derive(Default)]
struct StaleTSOProvider {
    value: Option<u64>,
    eval: Option<StaleTSOEval>,
}

impl StaleTSOProvider {
    // go: staleTSOProvider.reset L1
    fn reset(&mut self) {
        self.value = None;
        self.eval = None;
    }
}

/// The cells of a statement context that the session's expression context shares (N2): one
/// object, so that sharing them is one reference count.
#[derive(Default)]
pub struct StmtCells {
    /// LastInsertID is the auto-generated ID used in the current statement.
    ///
    /// Atomic: `LAST_INSERT_ID(expr)` writes it while the statement runs
    /// (`SessionVars.SetLastInsertID`); read with [`StatementContext::last_insert_id`].
    last_insert_id: AtomicU64,
    /// TableIDs (Go `[]int64`). Behind a lock: the executor builder appends to it while
    /// executors built earlier in the same statement already share the context (a join's
    /// second child); read with [`StatementContext::table_ids`].
    table_ids: Mutex<Vec<i64>>,
    /// `stmtCache`.
    stmt_cache: Mutex<StmtCache>,
    /// StaleTSOProvider is used to provide stale timestamp oracle for read-only queries
    /// (`sessionexpr`'s `getStmtTimestamp` reads `StmtCtx.GetStaleTSO()` through the session).
    stale_tso_provider: Mutex<StaleTSOProvider>,
}

impl StmtCells {
    /// Empties the cells for the next statement: in place when nothing else holds them, else
    /// what the holders must not see any more is cleared and the statement gets new cells.
    // glue: StatementContext.Reset of the shared cells
    fn reset(cells: &mut Arc<StmtCells>) {
        let Some(c) = Arc::get_mut(cells) else {
            cells.set_last_insert_id(0);
            clear_reusable_vec(&mut lock(&cells.table_ids));
            lock(&cells.stmt_cache).reset();
            *cells = Arc::default();
            return;
        };
        *c.last_insert_id.get_mut() = 0;
        clear_reusable_vec(c.table_ids.get_mut().unwrap_or_else(|e| e.into_inner()));
        c.stmt_cache
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .reset();
        c.stale_tso_provider
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .reset();
    }

    // glue: SessionVars.SetLastInsertID through the shared cell
    pub fn set_last_insert_id(&self, id: u64) {
        self.last_insert_id.store(id, Ordering::SeqCst);
    }

    /// Whether the statement reads no table so far (`len(StmtCtx.TableIDs) == 0`).
    // glue: StatementContext.TableIDs through the shared cell
    pub fn has_no_table_ids(&self) -> bool {
        lock(&self.table_ids).is_empty()
    }

    // glue: StatementContext.GetOrStoreStmtCache through the shared cell
    pub fn get_or_store_stmt_cache(
        &self,
        key: StmtCacheKey,
        value: StmtCacheValue,
    ) -> StmtCacheValue {
        lock(&self.stmt_cache).get_or_store(key, value)
    }

    /// `StmtCtx.GetStaleTSO()` (see [`StatementContext::get_stale_tso`]).
    // glue: StatementContext.GetStaleTSO through the shared provider
    pub fn get_stale_tso(&self) -> Result<u64, Error> {
        get_stale_tso(&self.stale_tso_provider)
    }
}

// go-part: StatementContext.GetStaleTSO (the body over the provider)
fn get_stale_tso(provider: &Mutex<StaleTSOProvider>) -> Result<u64, Error> {
    let mut p = lock(provider);
    if let Some(v) = p.value {
        return Ok(v);
    }
    let Some(eval) = p.eval.as_mut() else {
        return Ok(0);
    };
    let tso = eval()?;
    p.value = Some(tso);
    Ok(tso)
}

/// A value of the statement cache (Go `any`).
pub type StmtCacheValue = Arc<dyn Any + Send + Sync>;

/// `stmtCache`: values computed once per statement (`now()`, safe TS, external TS).
#[derive(Default)]
pub struct StmtCache {
    /// `nil` until the first store, as in Go.
    data: Option<HashMap<StmtCacheKey, StmtCacheValue>>,
}

impl StmtCache {
    // go: stmtCache.reset L1
    fn reset(&mut self) {
        self.data = None;
    }

    /// Gets the cached value of `key` if present, otherwise stores and returns `value`.
    // glue: shared helper backing StatementContext::get_or_store_stmt_cache and SessionView
    pub fn get_or_store(&mut self, key: StmtCacheKey, value: StmtCacheValue) -> StmtCacheValue {
        let data = self.data.get_or_insert_with(HashMap::new);
        Arc::clone(data.entry(key).or_insert(value))
    }
}

/// StmtCacheKey represents the key type in the StmtCache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct StmtCacheKey(pub i64);

/// StmtNowTsCacheKey is a variable for now/current_timestamp calculation/cache of one stmt.
pub const StmtNowTsCacheKey: StmtCacheKey = StmtCacheKey(0);
/// StmtSafeTSCacheKey is a variable for safeTS calculation/cache of one stmt.
pub const StmtSafeTSCacheKey: StmtCacheKey = StmtCacheKey(1);
/// StmtExternalTSCacheKey is a variable for externalTS calculation/cache of one stmt.
pub const StmtExternalTSCacheKey: StmtCacheKey = StmtCacheKey(2);

/// TableEntry presents table in db.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableEntry {
    pub db: String,
    pub table: String,
}

/// The `WarnAppender` role of the statement context: it forwards to the current
/// `WarnHandler` (Go passes `sc` itself to the type / error contexts and the trackers).
///
/// Go reads the interface field without a lock, and the evaluation workers of a statement
/// read it for every `WarningCount`; a lock or a reference count would be written by all of
/// them. Few statements replace the handler, so the one the sink was made with is read
/// directly until then, and a replacement is an `ArcSwap` (M-SNAP).
pub struct StmtWarnSink {
    first: WarnHandlerExtRef,
    /// Whether `replacement` is the current handler; never goes back to false.
    replaced: AtomicBool,
    replacement: ArcSwapOption<WarnHandlerExtRef>,
}

impl StmtWarnSink {
    // glue: the field sc.WarnHandler with its initial value
    fn new(h: WarnHandlerExtRef) -> StmtWarnSink {
        StmtWarnSink {
            first: h,
            replaced: AtomicBool::new(false),
            replacement: ArcSwapOption::empty(),
        }
    }

    /// The current `WarnHandler` (Go: `sc.WarnHandler`), for the session's expression
    /// context, which keeps the sink rather than the statement context (N2).
    // glue: reads sc.WarnHandler (an interface field)
    pub fn handler(&self) -> WarnHandlerExtRef {
        self.get()
    }

    /// Calls `f` with the current `WarnHandler` without taking a reference to it (Go:
    /// `sc.WarnHandler.Method(...)`).
    // glue: reads sc.WarnHandler (an interface field) for one method call
    pub fn with_handler<R>(&self, f: impl FnOnce(&(dyn WarnHandlerExt + Send + Sync)) -> R) -> R {
        if !self.replaced.load(Ordering::SeqCst) {
            return f(&*self.first);
        }
        match &*self.replacement.load() {
            Some(h) => f(&***h),
            None => f(&*self.first),
        }
    }

    // glue: reads sc.WarnHandler (an interface field)
    fn get(&self) -> WarnHandlerExtRef {
        if !self.replaced.load(Ordering::SeqCst) {
            return Arc::clone(&self.first);
        }
        match &*self.replacement.load() {
            Some(h) => Arc::clone(h),
            None => Arc::clone(&self.first),
        }
    }

    // glue: assigns sc.WarnHandler
    fn set(&self, h: WarnHandlerExtRef) {
        self.replacement.store(Some(Arc::new(h)));
        self.replaced.store(true, Ordering::SeqCst);
    }
}

impl WarnAppender for StmtWarnSink {
    // glue: StatementContext.AppendWarning through the WarnAppender interface
    fn append_warning(&self, err: Error) {
        self.get().append_warning(err);
    }

    // glue: StatementContext.AppendNote through the WarnAppender interface
    fn append_note(&self, err: Error) {
        self.get().append_note(err);
    }
}

/// DefaultStmtErrLevels is the default error levels for statement
pub const DefaultStmtErrLevels: errctx::LevelMap = {
    let mut l = [errctx::LevelError; 7];
    l[errctx::ErrGroupDividedByZero.0 as usize] = errctx::LevelWarn;
    l
};

/// Per-`PlanCacheValue` opaque slot for server-side column metadata and pre-serialized MySQL
/// `ColumnDefinition41` wire packets (`rs-native-opt`, #658).
///
/// Bound to a single immutable `PlanCacheValue` (keyed by SQL, `param_types`, table schema
/// versions, `sql_mode`, and session charset/collation), so DDL, schema changes, prepared
/// parameter-type changes (`R19`/`R20`/`R49`), and plan-cache flushes invalidate the slot
/// automatically.
// glue: opaque per-PlanCacheValue server column-metadata cache slot (#658)
pub struct PlanCacheColSlot {
    /// Number of output columns in the `PlanCacheValue` that owns this slot.
    output_names_len: usize,
    /// First `Arc<FieldName>` from `PlanCacheValue.output_columns` (`None` if 0 columns);
    /// checked with `Arc::ptr_eq` before attaching to a `RecordSet` so wrapper statements
    /// like `EXPLAIN` never inherit an inner query's column metadata slot.
    first_output_name: Option<Arc<tidb_types::field_name::FieldName>>,
    /// Lazily initialized server-owned cache payload (`tidb_server::column::CachedColumnMeta`).
    pub inner: OnceLock<Arc<dyn Any + Send + Sync>>,
}

impl PlanCacheColSlot {
    /// Maximum `current_db` byte length allowed when populating a `default_db`-dependent slot.
    ///
    /// Matches the per-column default-DB padding reserved by `plan_cache_value_heap_size` so
    /// `PlanCacheValue::memory_usage()` always remains an upper bound on actual heap usage even
    /// for 64-byte database names on wide derived tables/views (`#658`).
    pub const MAX_CACHED_DEFAULT_DB_LEN: usize = 16;

    /// Creates an empty column-metadata cache slot bound to `output_names`.
    // glue: constructor for PlanCacheValue::server_col_cache
    pub fn new(output_names: &[Arc<tidb_types::field_name::FieldName>]) -> Self {
        Self {
            output_names_len: output_names.len(),
            first_output_name: output_names.first().map(Arc::clone),
            inner: OnceLock::new(),
        }
    }

    /// Returns `true` iff `output_names` is the exact `NameSlice` of the `PlanCacheValue` that
    /// owns this slot (O(1) length + `Arc::ptr_eq` check).
    // glue: O(1) guard preventing EXPLAIN / wrapper plans from inheriting an inner SELECT's slot
    pub fn matches_output_names(
        &self,
        output_names: &[Arc<tidb_types::field_name::FieldName>],
    ) -> bool {
        if self.output_names_len != output_names.len() {
            return false;
        }
        match (&self.first_output_name, output_names.first()) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        }
    }
}

impl std::fmt::Debug for PlanCacheColSlot {
    // glue: Debug for PlanCacheColSlot
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlanCacheColSlot")
            .field("output_names_len", &self.output_names_len)
            .field("initialized", &self.inner.get().is_some())
            .finish()
    }
}

/// StatementContext contains variables for a statement. It should be reset before executing
/// a statement.
pub struct StatementContext {
    /// `hint.StmtHints`, embedded in Go (its fields are promoted to the statement context;
    /// here they are reached through this field).
    pub stmt_hints: crate::hint::StmtHints,

    ctx_id: u64,
    type_ctx: TypeContext,
    err_ctx: errctx::Context,
    ranger_ctx_cache: OnceLock<Arc<dyn Any + Send + Sync>>,
    build_pb_ctx_cache: OnceLock<Arc<dyn Any + Send + Sync>>,
    dist_sql_ctx_cache: parking_lot::Mutex<Option<Arc<DistSQLContext>>>,

    /// IsDDLJobInQueue is used to mark whether the DDL job is put into the queue. If
    /// IsDDLJobInQueue is true, it means the DDL job is in the queue of storage, and it can
    /// be handled by the DDL worker.
    pub is_ddl_job_in_queue: bool,
    pub ddl_job_id: i64,
    pub in_insert_stmt: bool,
    pub in_update_stmt: bool,
    pub in_delete_stmt: bool,
    pub in_select_stmt: bool,
    pub in_load_data_stmt: bool,
    pub in_explain_stmt: bool,
    pub in_explain_analyze_stmt: bool,
    pub explain_format: String,
    pub in_create_or_alter_stmt: bool,
    pub in_set_session_states_stmt: bool,
    pub in_prepared_plan_building: bool,
    pub in_show_warning: bool,

    /// `contextutil.PlanCacheTracker` (embedded in Go).
    pub plan_cache_tracker: Arc<PlanCacheTracker>,
    /// `contextutil.RangeFallbackHandler` (embedded in Go). Shared with the statement's
    /// `RangerContext` (Go: `&sc.RangeFallbackHandler`).
    pub range_fallback_handler: Arc<RangeFallbackHandler>,

    /// IgnoreExplainIDSuffix indicates whether to ignore the explain ID suffix.
    pub ignore_explain_id_suffix: bool,
    /// IsStaleness means whether read stale data now.
    pub is_staleness: bool,
    pub in_restricted_sql: bool,
    pub view_depth: i32,

    mu: Mutex<StmtCtxMu>,
    /// WarnHandler stores warnings and errors (the current handler behind [`StmtWarnSink`]).
    warn_sink: Arc<StmtWarnSink>,
    /// ExtraWarnHandler record the extra warnings and are only used by the slow log only
    /// now.
    pub extra_warn_handler: WarnHandlerExtRef,

    /// PrevAffectedRows is the affected-rows value(DDL is 0, DML is the number of affected
    /// rows).
    pub prev_affected_rows: i64,
    /// PrevLastInsertID is the last insert ID of previous statement.
    pub prev_last_insert_id: u64,
    /// InsertID is the given insert ID of an auto_increment column.
    pub insert_id: u64,
    /// ReservedRowIDAlloc is used to alloc auto ID from the reserved IDs.
    pub reserved_row_id_alloc: ReservedRowIDAlloc,

    pub priority: PriorityEnum,
    pub not_fill_cache: bool,
    /// ResourceGroupName is the name of the resource group of the statement.
    pub resource_group_name: String,
    /// RunawayChecker checks runaway query rules and watch list for this statement.
    pub runaway_checker: Option<Arc<dyn tidb_kv::copr::RunawayChecker>>,
    pub is_tikv: AtomicBool,
    pub is_tiflash: AtomicBool,
    /// IndexNames (Go `[]string`), behind a lock for the same reason as `table_ids`.
    index_names: Mutex<Vec<String>>,
    /// StmtType (Go `string`), behind a lock: `ExecStmt.Exec` labels the statement after its
    /// executors (which share the context) are open; read with
    /// [`StatementContext::stmt_type`].
    stmt_type: Mutex<String>,
    pub original_sql: String,
    /// BindSQL used to construct the key for plan cache. It records the binding used by the
    /// stmt. If the binding is not used by the stmt, the value is empty
    pub bind_sql: String,
    /// The several fields below are mainly for some diagnostic features, like stmt
    /// summary and slow query. We cache the values here to avoid calculating them multiple
    /// times. Note: Constructing and setting these fields is a part of the execution.
    pub exec_retry_count: u64,
    pub exec_success: bool,

    /// `digestMemo`: the normalized SQL and SQL digest, computed once (Go's `sync.Once`).
    digest_memo: OnceLock<(String, Digest)>,
    plan_normalized: String,
    plan_digest: Option<Digest>,
    encoded_plan: String,
    plan_hint: String,
    plan_hint_set: bool,
    binary_plan: String,
    /// To record whether a index force or not.
    index_force: bool,
    /// Fields below are for the plan; they are `any` in Go (the plan types are not here).
    flat_plan: Option<Arc<dyn Any + Send + Sync>>,
    plan: Option<Arc<dyn Any + Send + Sync>>,
    /// Per-`PlanCacheValue` column metadata / wire cache slot propagated from the planner to
    /// `RecordSet` (`rs-native-opt`, #658).
    plan_cache_col_slot: Option<Arc<PlanCacheColSlot>>,

    /// `execdetails.SyncExecDetails`, embedded in Go (its methods are promoted to the
    /// statement context; here they are called through this field). Read the details through
    /// [`StatementContext::get_exec_details`], not `sync_exec_details.get_exec_details()`: in Go
    /// the outer `GetExecDetails` shadows the promoted method and also fills `LockKeysDuration`.
    pub sync_exec_details: Arc<SyncExecDetails>,
    /// RuntimeStatsColl collects the executors' runtime stats (`EXPLAIN ANALYZE`); `nil` in Go
    /// until the executor builder sets it. Go REUSES the object (spec §4): `ResetContextOfStmt`
    /// (select.go:1229) passes the previous statement's collector to `NewRuntimeStatsColl` for
    /// every statement except `EXPLAIN FOR`, and `EXPLAIN ANALYZE` (builder.go:1349) creates one
    /// only when this is nil. The object is shared with `ProcessInfo`, so `EXPLAIN FOR CONNECTION`
    /// observes it being cleared in place; do not "simplify" to a new object per statement.
    pub runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,

    pub tables: Vec<TableEntry>,
    /// LockWaitStartTime stores the pessimistic lock wait start time
    lock_wait_start_time: AtomicI64,
    pub pessimistic_lock_waited: AtomicI32,
    pub lock_keys_duration: AtomicI64,
    pub lock_keys_count: AtomicI32,
    /// table IDs need to be locked, empty for lock all tables
    pub lock_table_ids: HashSet<i64>,
    /// unique ID for an execution of a statement
    pub task_id: u64,
    /// counter for
    pub task_map_bak_ts: u64,

    cells: Arc<StmtCells>,

    /// SetVarHintRestore record the variables that need to be restored after the statement.
    pub set_var_hint_restore: Option<HashMap<String, String>>,
    /// ReadFromTableCache indicates whether the statement is read from table cache.
    /// Written during executor build (including inner workers) through the shared statement context.
    pub read_from_table_cache: AtomicBool,
    /// InVerboseExplain indicates the statement is "explain format='verbose' ...".
    pub in_verbose_explain: bool,
    /// EnableOptimizeTrace indicates whether enable optimizer trace by 'trace plan statement'
    pub enable_optimize_trace: bool,
    /// OptimizeTracer holds the optimizer trace collected when `enable_optimize_trace` is set.
    pub optimize_tracer:
        Option<Arc<parking_lot::Mutex<tidb_execdetails::tracing::opt_trace::OptimizeTracer>>>,
    /// EnableOptimizerCETrace indicate if cardinality estimation internal process needs to be
    /// traced.
    pub enable_optimizer_ce_trace: bool,
    /// OptimizerCETrace holds the cardinality estimation trace collected when
    /// `enable_optimizer_ce_trace` is set (`None` on normal statements for zero hot-path overhead;
    /// inner `None` encodes as `"null\n"` when no record was collected and `refineCETrace` did not
    /// run, matching Go's nil `[]*CETraceRecord` slice).
    pub optimizer_ce_trace: Option<
        Arc<parking_lot::Mutex<Option<Vec<tidb_execdetails::tracing::opt_trace::CETraceRecord>>>>,
    >,
    /// EnableOptimizerDebugTrace indicates if optimizer debug trace should be enabled.
    ///
    /// Callers (e.g. `TRACE PLAN TARGET = 'debug'` or future plan-replayer capture) MUST enable
    /// tracing via [`crate::debugtrace::enable_debug_trace`] (which allocates the accompanying
    /// [`Self::optimizer_debug_trace`] slot) rather than setting this flag alone.
    pub enable_optimizer_debug_trace: bool,
    /// OptimizerDebugTrace holds the optimizer debug trace tree collected when
    /// `enable_optimizer_debug_trace` is set (`None` on normal statements for zero hot-path
    /// overhead; inner `None` initializes lazily via `debugtrace::get_or_init_debug_trace_root`
    /// and encodes as `"null\n"` when nothing was recorded).
    pub optimizer_debug_trace:
        Option<Arc<parking_lot::Mutex<Option<crate::debugtrace::OptimizerDebugTraceRoot>>>>,
    /// WaitLockLeaseTime is the duration of cached table read lease expiration time.
    pub wait_lock_lease_time: Duration,
    /// WeakConsistency is true when read consistency is weak and in a read statement and
    /// not in a transaction.
    pub weak_consistency: bool,
    /// StatsLoad.Timeout: the timeout of the synchronous stats loading.
    pub stats_load_timeout: Duration,
    /// StatsLoad.NeededItems: columns/indices whose stats are needed for planner.
    pub stats_load_needed_items: Vec<StatsLoadItem>,
    /// StatsLoad.ResultCh: waiters receiving synchronous stats loading results.
    pub stats_load_result_ch: Vec<Arc<StatsLoadWaiter>>,
    /// StatsLoad.LoadStartTime: load start time for latency metrics.
    pub stats_load_start_time: Option<Instant>,
    /// SysdateIsNow indicates whether sysdate() is an alias of now() in this statement
    pub sysdate_is_now: bool,
    /// RCCheckTS indicates the current read-consistency read select statement will use
    /// `RCCheckTS` path.
    pub rc_check_ts: bool,
    /// IsSQLRegistered uses to indicate whether the SQL has been registered for TopSQL.
    pub is_sql_registered: AtomicBool,
    /// IsSQLAndPlanRegistered uses to indicate whether the SQL and plan has been registered
    /// for TopSQL.
    pub is_sql_and_plan_registered: AtomicBool,
    /// Top SQL per-statement KV execution counter hook (`stmtstats.KvExecCounter`, D14.3).
    kv_exec_counter: parking_lot::Mutex<Option<Arc<dyn KvExecCounterHook>>>,
    /// IsReadOnly uses to indicate whether the SQL is read-only.
    pub is_read_only: bool,
    /// IsSyncStatsFailed indicates whether any failure happened during sync stats
    pub is_sync_stats_failed: bool,
    /// UseDynamicPruneMode indicates whether use UseDynamicPruneMode in query stmt
    pub use_dynamic_prune_mode: bool,
    pub alternative_logical_plan_decorrelated_apply: bool,
    /// Written by the index join's `Attach2Task` through the shared statement context
    /// (Go writes the field; an atomic here, as `is_sql_registered`).
    pub alternative_logical_plan_same_order_index_join: AtomicBool,
    pub alternative_logical_plan_prefer_correlate: bool,
    /// IsExplainAnalyzeDML is true if the statement is "explain analyze DML executors",
    /// before responding the explain results to the client, the transaction should be
    /// committed for optimistic transactions and rolled back for pessimistic transactions.
    pub is_explain_analyze_dml: bool,
    /// InHandleForeignKeyTrigger indicates currently are handling foreign key trigger.
    pub in_handle_foreign_key_trigger: bool,
    /// ForeignKeyTriggerCtx.SavepointName: the savepoint of the foreign key trigger.
    pub foreign_key_trigger_savepoint_name: String,
    /// ForeignKeyTriggerCtx.HasFKCascades: whether the statement has foreign key cascades.
    pub foreign_key_trigger_has_fk_cascades: bool,
    /// MPPQueryInfo: the query ID, TS, allocated task and gather IDs of an MPP query.
    pub mpp_query_id: AtomicU64,
    pub mpp_query_ts: AtomicU64,
    pub mpp_allocated_task_id: AtomicI64,
    pub mpp_allocated_gather_id: AtomicU64,
    /// TableStats stores the visited runtime table stats by table id during query
    pub table_stats: HashMap<i64, Arc<dyn Any + Send + Sync>>,
    /// useChunkAlloc indicates whether statement use chunk alloc
    ///
    /// Atomic and shared with the session's chunk allocator reuse hook, which sets it while
    /// executors run (Go's hook writes the field of `s.StmtCtx` when it fires). `Reset`
    /// keeps the cell and clears it, so the hook keeps marking the reset context.
    use_chunk_alloc: Arc<AtomicBool>,
    /// TiFlashEngineRemovedDueToStrictSQLMode indicates whether tiflash engine is removed
    /// due to strict sql mode.
    pub tiflash_engine_removed_due_to_strict_sql_mode: bool,
    /// Whether a TiFlash access path of some table was kept by the isolation read filter
    /// while planning this statement (no Go counterpart). The session re-plans a statement
    /// that stopped at a TiFlash / MPP boundary with TiKV-only access paths when this is set
    /// (temporary until MPP execution is ported: ruling R62, D05.3 spec §12). Atomic: the
    /// planner sets it through the shared statement context.
    // glue: TiFlash re-plan marker (ruling R62)
    pub tiflash_access_path_kept: AtomicBool,
    /// Whether this statement is being planned again with TiKV-only access paths after its
    /// first planning stopped at a TiFlash / MPP boundary (no Go counterpart; ruling R62, D05.3
    /// spec §12). The plan stands in for Go's TiFlash plan, which the plan cache does not keep.
    // glue: TiFlash re-plan marker (ruling R62)
    pub tiflash_replanned: AtomicBool,
    /// RelatedTableIDs records all table ids processing in this stmt.
    pub related_table_ids: HashSet<i64>,
    /// ForShareLockEnabledByNoop indicates whether the current statement contains `for
    /// share` clause and the `for share` execution is enabled by
    /// `tidb_enable_noop_functions`, no locks should be acquired in this case.
    pub for_share_lock_enabled_by_noop: bool,
    /// MemTracker is used to track and limit the memory usage of the statement.
    pub mem_tracker: Option<Arc<Tracker>>,
    /// DiskTracker is used to track the disk usage of the statement.
    pub disk_tracker: Option<Arc<Tracker>>,
    /// UsedStatsInfo records the stats used during the query (physical table id -> UsedStatsInfoForTable).
    used_stats_info: OnceLock<Arc<UsedStatsInfo>>,
    /// `CTEStorageMap`: weak/type-erased registry of CTE storage leases for `resetCTEStorageMap`.
    cte_storage_map: Mutex<Option<Box<dyn Any + Send + Sync>>>,
    /// Reusable unshared memory tracker & its default `LogOnExceed` action (Go `sc.cache`, #685 / I1).
    cached_mem_tracker: Option<Arc<Tracker>>,
    cached_mem_log_action: Option<Arc<LogOnExceed>>,
    /// Reusable unshared disk tracker & its default `LogOnExceed` action (Go `sc.cache`, #685 / I1).
    cached_disk_tracker: Option<Arc<Tracker>>,
    cached_disk_log_action: Option<Arc<LogOnExceed>>,
    /// Reusable unshared `RuntimeStatsColl` parked during `StatementContext::reset` (#685 / I1).
    cached_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
}

impl std::fmt::Debug for StatementContext {
    // glue: Debug for a struct holding trait objects
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementContext")
            .field("ctx_id", &self.ctx_id)
            .field("type_ctx", &self.type_ctx)
            .field("err_ctx", &self.err_ctx)
            .field("stmt_type", &*lock(&self.stmt_type))
            .finish_non_exhaustive()
    }
}

// glue: sync.Mutex.Lock (a panic while held does not poison the state, as in Go)
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// NewStmtCtx creates a new statement context
// go: NewStmtCtx L1
pub fn new_stmt_ctx() -> StatementContext {
    new_stmt_ctx_with_time_zone(utc())
}

/// NewStmtCtxWithTimeZone creates a new StatementContext with the given timezone
// go: NewStmtCtxWithTimeZone L1
pub fn new_stmt_ctx_with_time_zone(tz: Arc<Location>) -> StatementContext {
    let warn_sink = Arc::new(StmtWarnSink::new(Arc::new(new_static_warn_handler(0))));
    let appender: tidb_types::context::WarnHandler = warn_sink.clone();
    let type_ctx = tidb_types::context::new_context(DefaultStmtFlags, tz, appender.clone());
    let err_ctx = new_err_ctx(&type_ctx, DefaultStmtErrLevels, appender.clone());
    let plan_cache_tracker = Arc::new(new_plan_cache_tracker(Some(appender.clone())));
    let range_fallback_handler = Arc::new(new_range_fallback_handler(
        Arc::clone(&plan_cache_tracker),
        appender,
    ));
    StatementContext {
        stmt_hints: crate::hint::StmtHints::default(),
        ctx_id: gen_context_id(),
        type_ctx,
        err_ctx,
        ranger_ctx_cache: OnceLock::new(),
        build_pb_ctx_cache: OnceLock::new(),
        dist_sql_ctx_cache: parking_lot::Mutex::new(None),
        is_ddl_job_in_queue: false,
        ddl_job_id: 0,
        in_insert_stmt: false,
        in_update_stmt: false,
        in_delete_stmt: false,
        in_select_stmt: false,
        in_load_data_stmt: false,
        in_explain_stmt: false,
        in_explain_analyze_stmt: false,
        explain_format: String::new(),
        in_create_or_alter_stmt: false,
        in_set_session_states_stmt: false,
        in_prepared_plan_building: false,
        in_show_warning: false,
        plan_cache_tracker,
        range_fallback_handler,
        ignore_explain_id_suffix: false,
        is_staleness: false,
        in_restricted_sql: false,
        view_depth: 0,
        mu: Mutex::new(StmtCtxMu::default()),
        warn_sink,
        extra_warn_handler: Arc::new(new_static_warn_handler(0)),
        prev_affected_rows: 0,
        prev_last_insert_id: 0,
        insert_id: 0,
        reserved_row_id_alloc: ReservedRowIDAlloc::default(),
        priority: PriorityEnum::default(),
        not_fill_cache: false,
        resource_group_name: String::new(),
        runaway_checker: None,
        is_tikv: AtomicBool::new(false),
        is_tiflash: AtomicBool::new(false),
        index_names: Mutex::new(Vec::new()),
        stmt_type: Mutex::new(String::new()),
        original_sql: String::new(),
        bind_sql: String::new(),
        exec_retry_count: 0,
        exec_success: false,
        digest_memo: OnceLock::new(),
        plan_normalized: String::new(),
        plan_digest: None,
        encoded_plan: String::new(),
        plan_hint: String::new(),
        plan_hint_set: false,
        binary_plan: String::new(),
        index_force: false,
        flat_plan: None,
        plan: None,
        plan_cache_col_slot: None,
        sync_exec_details: Arc::new(SyncExecDetails::default()),
        runtime_stats_coll: None,
        tables: Vec::new(),
        lock_wait_start_time: AtomicI64::new(0),
        pessimistic_lock_waited: AtomicI32::new(0),
        lock_keys_duration: AtomicI64::new(0),
        lock_keys_count: AtomicI32::new(0),
        lock_table_ids: HashSet::new(),
        task_id: 0,
        task_map_bak_ts: 0,
        cells: Arc::default(),
        set_var_hint_restore: None,
        read_from_table_cache: AtomicBool::new(false),
        in_verbose_explain: false,
        enable_optimize_trace: false,
        optimize_tracer: None,
        enable_optimizer_ce_trace: false,
        optimizer_ce_trace: None,
        enable_optimizer_debug_trace: false,
        optimizer_debug_trace: None,
        wait_lock_lease_time: Duration::ZERO,
        weak_consistency: false,
        stats_load_timeout: Duration::ZERO,
        stats_load_needed_items: Vec::new(),
        stats_load_result_ch: Vec::new(),
        stats_load_start_time: None,
        sysdate_is_now: false,
        rc_check_ts: false,
        is_sql_registered: AtomicBool::new(false),
        is_sql_and_plan_registered: AtomicBool::new(false),
        kv_exec_counter: parking_lot::Mutex::new(None),
        is_read_only: false,
        is_sync_stats_failed: false,
        use_dynamic_prune_mode: false,
        alternative_logical_plan_decorrelated_apply: false,
        alternative_logical_plan_same_order_index_join: AtomicBool::new(false),
        alternative_logical_plan_prefer_correlate: false,
        is_explain_analyze_dml: false,
        in_handle_foreign_key_trigger: false,
        foreign_key_trigger_savepoint_name: String::new(),
        foreign_key_trigger_has_fk_cascades: false,
        mpp_query_id: AtomicU64::new(0),
        mpp_query_ts: AtomicU64::new(0),
        mpp_allocated_task_id: AtomicI64::new(0),
        mpp_allocated_gather_id: AtomicU64::new(0),
        table_stats: HashMap::new(),
        use_chunk_alloc: Arc::new(AtomicBool::new(false)),
        tiflash_engine_removed_due_to_strict_sql_mode: false,
        tiflash_access_path_kept: AtomicBool::new(false),
        tiflash_replanned: AtomicBool::new(false),
        related_table_ids: HashSet::new(),
        for_share_lock_enabled_by_noop: false,
        mem_tracker: None,
        disk_tracker: None,
        used_stats_info: OnceLock::new(),
        cte_storage_map: Mutex::new(None),
        cached_mem_tracker: None,
        cached_mem_log_action: None,
        cached_disk_tracker: None,
        cached_disk_log_action: None,
        cached_runtime_stats_coll: None,
    }
}

/// Clears a string buffer in place while retaining modest capacity across statement reuse
/// (shrinking oversized buffers so one huge ad-hoc query does not pin memory on the session).
// glue: bounded string buffer reuse for StatementContext::reset (#685 / I1)
fn clear_reusable_string(s: &mut String) {
    const MAX_RETAINED_BYTES: usize = 4096;
    s.clear();
    if s.capacity() > MAX_RETAINED_BYTES {
        s.shrink_to(MAX_RETAINED_BYTES);
    }
}

/// Clears a vec buffer in place while retaining modest capacity across statement reuse.
// glue: bounded vec buffer reuse for StatementContext::reset (#685 / I1)
fn clear_reusable_vec<T>(v: &mut Vec<T>) {
    const MAX_RETAINED_CAP: usize = 64;
    v.clear();
    if v.capacity() > MAX_RETAINED_CAP {
        v.shrink_to(MAX_RETAINED_CAP);
    }
}

/// Detaches and recycles a statement tracker into its cache slot when unshared (`Arc::get_mut`),
/// clearing its inner fields (including releasing its `LogOnExceed` action ref so the cached
/// action's strong count drops back to 1).
// glue: tracker recycling helper for StatementContext::reset (#685 / I1)
fn recycle_tracker(slot: &mut Option<Arc<Tracker>>, cache: &mut Option<Arc<Tracker>>) {
    if let Some(mut t) = slot.take() {
        let _ = t.detach_without_resetting_killer();
        if let Some(inner) = Arc::get_mut(&mut t) {
            inner.reset_for_reuse();
            *cache = Some(t);
        }
    }
}

/// Initializes a statement tracker in place from `tracker_cache` / `action_cache` when unshared,
/// falling back to fresh allocations if any external holder still references them.
// glue: shared body of StatementContext::init_mem_tracker / init_disk_tracker (#685 / I1)
fn init_cached_tracker(
    tracker_cache: &mut Option<Arc<Tracker>>,
    action_cache: &mut Option<Arc<LogOnExceed>>,
    label: isize,
    bytes_limit: i64,
) -> Arc<Tracker> {
    let action: ActionRef = match action_cache {
        Some(a) => {
            if let Some(inner) = Arc::get_mut(a) {
                inner.reset(0);
                Arc::clone(a) as ActionRef
            } else {
                let fresh = LogOnExceed::new(0);
                *a = Arc::clone(&fresh);
                fresh as ActionRef
            }
        }
        None => {
            let fresh = LogOnExceed::new(0);
            *action_cache = Some(Arc::clone(&fresh));
            fresh as ActionRef
        }
    };
    let mut t = tracker_cache.take().unwrap_or_default();
    if let Some(inner) = Arc::get_mut(&mut t) {
        inner.reinit(label, bytes_limit, Some(action));
        return t;
    }
    let mut fresh = Tracker::default();
    fresh.reinit(label, bytes_limit, Some(action));
    Arc::new(fresh)
}

impl StatementContext {
    /// Reset resets a statement context in place without reallocating its inner `Arc` handles
    /// when unshared (#685 / I1).
    ///
    /// Go keeps `CTEStorageMap`, `LockTableIDs`, `TableStats`, `RelatedTableIDs`,
    /// `TblInfo2UnionScan`, the warning handlers, `IndexUsageCollector` and the three
    /// mutex-guarded parts (reset in place); everything else gets its zero value.
    // go: StatementContext.Reset L2 (TryLock always succeeds under &mut self; exhaustive in-place reset)
    pub fn reset(&mut self) -> bool {
        // Destructure EVERY field exhaustively so adding a field to `StatementContext` fails
        // to compile until its reset behavior is explicitly specified here.
        let StatementContext {
            stmt_hints,
            ctx_id,
            type_ctx,
            err_ctx,
            ranger_ctx_cache,
            build_pb_ctx_cache,
            dist_sql_ctx_cache,
            is_ddl_job_in_queue,
            ddl_job_id,
            in_insert_stmt,
            in_update_stmt,
            in_delete_stmt,
            in_select_stmt,
            in_load_data_stmt,
            in_explain_stmt,
            in_explain_analyze_stmt,
            explain_format,
            in_create_or_alter_stmt,
            in_set_session_states_stmt,
            in_prepared_plan_building,
            in_show_warning,
            plan_cache_tracker,
            range_fallback_handler,
            ignore_explain_id_suffix,
            is_staleness,
            in_restricted_sql,
            view_depth,
            mu,
            warn_sink,
            extra_warn_handler,
            prev_affected_rows,
            prev_last_insert_id,
            insert_id,
            reserved_row_id_alloc,
            priority,
            not_fill_cache,
            resource_group_name,
            is_tikv,
            is_tiflash,
            index_names,
            stmt_type,
            original_sql,
            bind_sql,
            exec_retry_count,
            exec_success,
            digest_memo,
            plan_normalized,
            plan_digest,
            encoded_plan,
            plan_hint,
            plan_hint_set,
            binary_plan,
            index_force,
            flat_plan,
            plan,
            sync_exec_details,
            runtime_stats_coll,
            tables,
            lock_wait_start_time,
            pessimistic_lock_waited,
            lock_keys_duration,
            lock_keys_count,
            lock_table_ids: _, // kept across Reset (Go stmtctx.go:575); cleared in ResetContextOfStmt
            task_id,
            task_map_bak_ts,
            cells,
            set_var_hint_restore,
            read_from_table_cache,
            in_verbose_explain,
            enable_optimize_trace,
            optimize_tracer,
            enable_optimizer_ce_trace,
            optimizer_ce_trace,
            enable_optimizer_debug_trace,
            optimizer_debug_trace,
            wait_lock_lease_time,
            weak_consistency,
            stats_load_timeout,
            stats_load_needed_items,
            stats_load_result_ch,
            stats_load_start_time,
            sysdate_is_now,
            rc_check_ts,
            is_sql_registered,
            is_sql_and_plan_registered,
            kv_exec_counter,
            is_read_only,
            is_sync_stats_failed,
            use_dynamic_prune_mode,
            alternative_logical_plan_decorrelated_apply,
            alternative_logical_plan_same_order_index_join,
            alternative_logical_plan_prefer_correlate,
            is_explain_analyze_dml,
            in_handle_foreign_key_trigger,
            foreign_key_trigger_savepoint_name,
            foreign_key_trigger_has_fk_cascades,
            mpp_query_id,
            mpp_query_ts,
            mpp_allocated_task_id,
            mpp_allocated_gather_id,
            table_stats: _, // kept across Reset (Go stmtctx.go:576); cleared in ResetContextOfStmt
            use_chunk_alloc,
            tiflash_engine_removed_due_to_strict_sql_mode,
            tiflash_access_path_kept,
            tiflash_replanned,
            related_table_ids: _, // kept across Reset (Go stmtctx.go:577); cleared in ResetContextOfStmt
            for_share_lock_enabled_by_noop,
            mem_tracker,
            disk_tracker,
            used_stats_info,
            cte_storage_map,
            cached_mem_tracker,
            cached_mem_log_action: _, // released when recycled mem_tracker drops its hard-limit action
            cached_disk_tracker,
            cached_disk_log_action: _, // released when recycled disk_tracker drops its hard-limit action
            cached_runtime_stats_coll,
            runaway_checker,
            plan_cache_col_slot,
        } = self;

        *stmt_hints = crate::hint::StmtHints::default();
        *ctx_id = gen_context_id();

        let appender: tidb_types::context::WarnHandler = warn_sink.clone();
        *type_ctx = tidb_types::context::new_context(DefaultStmtFlags, utc(), appender.clone());
        *err_ctx = new_err_ctx(type_ctx, DefaultStmtErrLevels, appender.clone());

        *ranger_ctx_cache = OnceLock::new();
        *build_pb_ctx_cache = OnceLock::new();
        *dist_sql_ctx_cache.get_mut() = None;

        *is_ddl_job_in_queue = false;
        *ddl_job_id = 0;
        *in_insert_stmt = false;
        *in_update_stmt = false;
        *in_delete_stmt = false;
        *in_select_stmt = false;
        *in_load_data_stmt = false;
        *in_explain_stmt = false;
        *in_explain_analyze_stmt = false;
        clear_reusable_string(explain_format);
        *in_create_or_alter_stmt = false;
        *in_set_session_states_stmt = false;
        *in_prepared_plan_building = false;
        *in_show_warning = false;

        // `range_fallback_handler` holds the second clone of `plan_cache_tracker`, so the pair
        // is uniquely owned by this `StatementContext` iff strong counts are (2, 1) and weak counts 0.
        if Arc::strong_count(plan_cache_tracker) == 2
            && Arc::weak_count(plan_cache_tracker) == 0
            && let Some(rfh) = Arc::get_mut(range_fallback_handler)
        {
            plan_cache_tracker.reset_state();
            rfh.reset();
        } else {
            *plan_cache_tracker = Arc::new(new_plan_cache_tracker(Some(appender.clone())));
            *range_fallback_handler = Arc::new(new_range_fallback_handler(
                Arc::clone(plan_cache_tracker),
                appender,
            ));
        }

        *ignore_explain_id_suffix = false;
        *is_staleness = false;
        *in_restricted_sql = false;
        *view_depth = 0;

        mu.get_mut().unwrap_or_else(|e| e.into_inner()).reset();

        if !warn_sink.with_handler(|h| h.try_reset()) {
            warn_sink.set(Arc::new(new_static_warn_handler(0)));
        }
        if !extra_warn_handler.try_reset() {
            *extra_warn_handler = Arc::new(new_static_warn_handler(0));
        }

        *prev_affected_rows = 0;
        *prev_last_insert_id = 0;
        *insert_id = 0;
        *reserved_row_id_alloc = ReservedRowIDAlloc::default();
        *priority = PriorityEnum::default();
        *not_fill_cache = false;
        clear_reusable_string(resource_group_name);
        *is_tikv.get_mut() = false;
        *is_tiflash.get_mut() = false;
        clear_reusable_vec(index_names.get_mut().unwrap_or_else(|e| e.into_inner()));
        clear_reusable_string(stmt_type.get_mut().unwrap_or_else(|e| e.into_inner()));
        clear_reusable_string(original_sql);
        clear_reusable_string(bind_sql);
        *exec_retry_count = 0;
        *exec_success = false;
        *digest_memo = OnceLock::new();
        clear_reusable_string(plan_normalized);
        *plan_digest = None;
        clear_reusable_string(encoded_plan);
        clear_reusable_string(plan_hint);
        *plan_hint_set = false;
        clear_reusable_string(binary_plan);
        *index_force = false;
        *flat_plan = None;
        *plan = None;

        if let Some(details) = Arc::get_mut(sync_exec_details) {
            details.reset();
        } else {
            *sync_exec_details = Arc::new(SyncExecDetails::default());
        }
        if let Some(mut coll) = runtime_stats_coll.take()
            && Arc::get_mut(&mut coll).is_some()
        {
            *cached_runtime_stats_coll = Some(coll);
        }

        clear_reusable_vec(tables);
        *lock_wait_start_time.get_mut() = 0;
        *pessimistic_lock_waited.get_mut() = 0;
        *lock_keys_duration.get_mut() = 0;
        *lock_keys_count.get_mut() = 0;

        *task_id = 0;
        *task_map_bak_ts = 0;
        StmtCells::reset(cells);
        *set_var_hint_restore = None;
        *read_from_table_cache.get_mut() = false;
        *in_verbose_explain = false;
        *enable_optimize_trace = false;
        *optimize_tracer = None;
        *enable_optimizer_ce_trace = false;
        *optimizer_ce_trace = None;
        *enable_optimizer_debug_trace = false;
        *optimizer_debug_trace = None;
        *wait_lock_lease_time = Duration::ZERO;
        *weak_consistency = false;
        *stats_load_timeout = Duration::ZERO;
        clear_reusable_vec(stats_load_needed_items);
        clear_reusable_vec(stats_load_result_ch);
        *stats_load_start_time = None;
        *sysdate_is_now = false;
        *rc_check_ts = false;
        *is_sql_registered.get_mut() = false;
        *is_sql_and_plan_registered.get_mut() = false;
        *kv_exec_counter.get_mut() = None;
        *is_read_only = false;
        *is_sync_stats_failed = false;
        *use_dynamic_prune_mode = false;
        *alternative_logical_plan_decorrelated_apply = false;
        *alternative_logical_plan_same_order_index_join.get_mut() = false;
        *alternative_logical_plan_prefer_correlate = false;
        *is_explain_analyze_dml = false;
        *in_handle_foreign_key_trigger = false;
        clear_reusable_string(foreign_key_trigger_savepoint_name);
        *foreign_key_trigger_has_fk_cascades = false;
        *mpp_query_id.get_mut() = 0;
        *mpp_query_ts.get_mut() = 0;
        *mpp_allocated_task_id.get_mut() = 0;
        *mpp_allocated_gather_id.get_mut() = 0;
        use_chunk_alloc.store(false, Ordering::SeqCst);
        *tiflash_engine_removed_due_to_strict_sql_mode = false;
        *tiflash_access_path_kept.get_mut() = false;
        *tiflash_replanned.get_mut() = false;

        *for_share_lock_enabled_by_noop = false;
        recycle_tracker(mem_tracker, cached_mem_tracker);
        recycle_tracker(disk_tracker, cached_disk_tracker);
        *used_stats_info = OnceLock::new();
        *cte_storage_map.get_mut().unwrap_or_else(|e| e.into_inner()) = None;
        *runaway_checker = None;
        *plan_cache_col_slot = None;
        true
    }

    /// Reads/mutates the type-erased `CTEStorageMap` slot (`Go: sc.CTEStorageMap`).
    // glue: typed accessor for StatementContext.CTEStorageMap
    pub fn with_cte_storage_map<R>(
        &self,
        f: impl FnOnce(&mut Option<Box<dyn Any + Send + Sync>>) -> R,
    ) -> R {
        let mut guard = lock(&self.cte_storage_map);
        f(&mut guard)
    }

    /// Takes and clears `CTEStorageMap` (`Go: sc.CTEStorageMap = nil` in `resetCTEStorageMap`).
    // glue: take/clear StatementContext.CTEStorageMap
    pub fn take_cte_storage_map(&self) -> Option<Box<dyn Any + Send + Sync>> {
        lock(&self.cte_storage_map).take()
    }
}

/// Snapshot of statement-scoped planner state captured before building an alternative
/// logical-plan candidate from the same AST (`pkg/sessionctx/stmtctx/stmtctx.go`
/// `LogicalPlanBuildState`).
#[derive(Clone, Debug)]
pub struct LogicalPlanBuildState {
    warnings: Vec<SQLWarn>,
    extra_warnings: Vec<SQLWarn>,
    tables: Vec<TableEntry>,
    table_stats: HashMap<i64, Arc<dyn Any + Send + Sync>>,
    lock_table_ids: HashSet<i64>,
    use_dynamic_prune_mode: bool,
    view_depth: i32,
    plan_cache_state: PlanCacheState,
}

impl StatementContext {
    /// SaveLogicalPlanBuildState captures the statement-scoped planner state before building
    /// another logical plan candidate from the same AST (`stmtctx.go:608`).
    // go: StatementContext.SaveLogicalPlanBuildState L2 (omits write-path tblInfo2UnionScan and colRefFromUpdatePlan)
    pub fn save_logical_plan_build_state(&self) -> LogicalPlanBuildState {
        LogicalPlanBuildState {
            warnings: self.get_warnings(),
            extra_warnings: self.get_extra_warnings(),
            tables: self.tables.clone(),
            table_stats: self.table_stats.clone(),
            lock_table_ids: self.lock_table_ids.clone(),
            use_dynamic_prune_mode: self.use_dynamic_prune_mode,
            view_depth: self.view_depth,
            plan_cache_state: self.plan_cache_tracker.save(),
        }
    }

    /// RestoreLogicalPlanBuildState restores the statement-scoped planner state after a
    /// discarded logical plan build attempt (`stmtctx.go:630`).
    // go: StatementContext.RestoreLogicalPlanBuildState L2 (omits write-path tblInfo2UnionScan and colRefFromUpdatePlan)
    pub fn restore_logical_plan_build_state(&mut self, state: &LogicalPlanBuildState) {
        self.set_warnings(state.warnings.clone());
        self.set_extra_warnings(state.extra_warnings.clone());
        self.tables = state.tables.clone();
        self.table_stats = state.table_stats.clone();
        self.lock_table_ids = state.lock_table_ids.clone();
        self.use_dynamic_prune_mode = state.use_dynamic_prune_mode;
        self.view_depth = state.view_depth;
        self.plan_cache_tracker
            .restore(state.plan_cache_state.clone());
        self.range_fallback_handler = Arc::new(new_range_fallback_handler(
            Arc::clone(&self.plan_cache_tracker),
            self.warn_sink.clone(),
        ));
        self.ranger_ctx_cache = OnceLock::new();
    }
}

impl StatementContext {
    /// ResetAlternativeLogicalPlanSignals clears the statement-local signals used by the
    /// alternative logical plan feature.
    // go: StatementContext.ResetAlternativeLogicalPlanSignals L1
    pub fn reset_alternative_logical_plan_signals(&mut self) {
        self.alternative_logical_plan_decorrelated_apply = false;
        self.alternative_logical_plan_same_order_index_join
            .store(false, Ordering::SeqCst);
        self.alternative_logical_plan_prefer_correlate = false;
    }

    /// MarkAlternativeLogicalPlanDecorrelatedApply records that at least one Apply has been
    /// decorrelated into a Join in the current round.
    // go: StatementContext.MarkAlternativeLogicalPlanDecorrelatedApply L1
    pub fn mark_alternative_logical_plan_decorrelated_apply(&mut self) {
        self.alternative_logical_plan_decorrelated_apply = true;
    }

    /// MarkAlternativeLogicalPlanSameOrderIndexJoin records that the current first round has
    /// already produced a same-order index join candidate for a decorrelated Apply.
    // go: StatementContext.MarkAlternativeLogicalPlanSameOrderIndexJoin L1
    pub fn mark_alternative_logical_plan_same_order_index_join(&self) {
        self.alternative_logical_plan_same_order_index_join
            .store(true, Ordering::SeqCst);
    }

    /// MarkAlternativeLogicalPlanPreferCorrelate records that the current logical build
    /// round encountered a non-correlated IN subquery that is eligible for the
    /// correlate-to-Apply alternative.
    // go: StatementContext.MarkAlternativeLogicalPlanPreferCorrelate L1
    pub fn mark_alternative_logical_plan_prefer_correlate(&mut self) {
        self.alternative_logical_plan_prefer_correlate = true;
    }

    /// CtxID returns the context id of the statement
    // go: StatementContext.CtxID L1
    pub fn ctx_id(&self) -> u64 {
        self.ctx_id
    }

    /// TimeZone returns the timezone of the type context
    // go: StatementContext.TimeZone L1
    pub fn time_zone(&self) -> Arc<Location> {
        self.type_ctx.location()
    }

    /// SetTimeZone sets the timezone
    // go: StatementContext.SetTimeZone L1
    pub fn set_time_zone(&mut self, tz: Arc<Location>) {
        self.type_ctx = self.type_ctx.with_location(tz);
    }

    /// TypeCtx returns the type context
    // go: StatementContext.TypeCtx L1
    pub fn type_ctx(&self) -> TypeContext {
        self.type_ctx.clone()
    }

    /// TypeCtx without the copy: Go returns the context by value, a plain struct copy; the
    /// port's context holds `Arc`s, whose shared reference counts the per-row callers
    /// (several join workers at once) would keep writing.
    // glue: TypeCtx by reference (Go copies a struct; cloning the port's Arcs per row contends)
    pub fn type_ctx_ref(&self) -> &TypeContext {
        &self.type_ctx
    }

    /// ErrCtx returns the error context
    // go: StatementContext.ErrCtx L1
    pub fn err_ctx(&self) -> errctx::Context {
        self.err_ctx.clone()
    }

    /// SetErrLevels sets the error levels for statement The argument otherLevels is used to
    /// set the error levels except truncate
    // go: StatementContext.SetErrLevels L1
    pub fn set_err_levels(&mut self, other_levels: errctx::LevelMap) {
        self.err_ctx = new_err_ctx(&self.type_ctx, other_levels, self.warn_sink.clone());
    }

    /// ErrLevels returns the current `errctx.LevelMap`
    // go: StatementContext.ErrLevels L1
    pub fn err_levels(&self) -> errctx::LevelMap {
        self.err_ctx.level_map()
    }

    /// ErrGroupLevel returns the error level for the given error group
    // go: StatementContext.ErrGroupLevel L1
    pub fn err_group_level(&self, group: errctx::ErrGroup) -> errctx::Level {
        self.err_ctx.level_for_group(group)
    }

    /// TypeFlags returns the type flags
    // go: StatementContext.TypeFlags L1
    pub fn type_flags(&self) -> Flags {
        self.type_ctx.flags()
    }

    /// SetTypeFlags sets the type flags
    // go: StatementContext.SetTypeFlags L1
    pub fn set_type_flags(&mut self, flags: Flags) {
        self.type_ctx = self.type_ctx.with_flags(flags);
        self.err_ctx = new_err_ctx(
            &self.type_ctx,
            self.err_ctx.level_map(),
            self.warn_sink.clone(),
        );
    }

    /// HandleTruncate ignores or returns the error based on the TypeContext inside.
    // go: StatementContext.HandleTruncate L1
    pub fn handle_truncate(&self, err: Result<(), Error>) -> Result<(), Error> {
        self.type_ctx.handle_truncate(err)
    }

    /// HandleError handles the error based on `ErrCtx()`
    // go: StatementContext.HandleError L1
    pub fn handle_error(&self, err: Error) -> Result<(), Error> {
        self.err_ctx().handle_error(err)
    }

    /// HandleErrorWithAlias handles the error based on `ErrCtx()`
    // go: StatementContext.HandleErrorWithAlias L1
    pub fn handle_error_with_alias(
        &self,
        internal_err: Error,
        err: Error,
        warn_err: Error,
    ) -> Result<(), Error> {
        self.err_ctx()
            .handle_error_with_alias(internal_err, err, warn_err)
    }

    /// The cells of this statement shared with the session's expression context, so that
    /// planning and execution see the same statement cache (N2).
    // glue: shared handle for SessionView (N2)
    pub fn cells(&self) -> Arc<StmtCells> {
        Arc::clone(&self.cells)
    }

    /// GetOrStoreStmtCache gets the cached value of the given key if it exists, otherwise
    /// stores the value.
    // go: StatementContext.GetOrStoreStmtCache L1
    pub fn get_or_store_stmt_cache(
        &self,
        key: StmtCacheKey,
        value: StmtCacheValue,
    ) -> StmtCacheValue {
        lock(&self.cells.stmt_cache).get_or_store(key, value)
    }

    /// GetOrEvaluateStmtCache gets the cached value of the given key if it exists,
    /// otherwise calculate the value.
    // go: StatementContext.GetOrEvaluateStmtCache L1
    pub fn get_or_evaluate_stmt_cache(
        &self,
        key: StmtCacheKey,
        value_evaluator: impl FnOnce() -> Result<StmtCacheValue, Error>,
    ) -> Result<StmtCacheValue, Error> {
        let mut c = lock(&self.cells.stmt_cache);
        let data = c.data.get_or_insert_with(HashMap::new);
        if let std::collections::hash_map::Entry::Vacant(e) = data.entry(key) {
            e.insert(value_evaluator()?);
        }
        Ok(Arc::clone(&data[&key]))
    }

    /// ResetInStmtCache resets the cache of given key.
    // go: StatementContext.ResetInStmtCache L1
    pub fn reset_in_stmt_cache(&self, key: StmtCacheKey) {
        if let Some(data) = lock(&self.cells.stmt_cache).data.as_mut() {
            data.remove(&key);
        }
    }

    /// ResetStmtCache resets all cached values.
    // go: StatementContext.ResetStmtCache L1
    pub fn reset_stmt_cache(&self) {
        lock(&self.cells.stmt_cache).data = Some(HashMap::new());
    }

    /// SQLDigest gets normalized and digest for provided sql.
    /// it will cache result after first calling.
    // go: StatementContext.SQLDigest L2 (sync.Once is a OnceLock)
    pub fn sql_digest(&self) -> (&str, &Digest) {
        let (normalized, digest) = self
            .digest_memo
            .get_or_init(|| normalize_digest(&self.original_sql));
        (normalized, digest)
    }

    /// InitSQLDigest sets the normalized and digest for sql.
    // go: StatementContext.InitSQLDigest L2 (sync.Once is a OnceLock)
    pub fn init_sql_digest(&self, normalized: String, digest: Digest) {
        let _ = self.digest_memo.get_or_init(|| (normalized, digest));
    }

    /// ResetSQLDigest sets the normalized and digest for sql anyway, **DO NOT USE THIS UNLESS YOU KNOW WHAT YOU ARE DOING NOW**.
    // go: StatementContext.ResetSQLDigest L2 (the memo is replaced: a set OnceLock cannot be overwritten)
    pub fn reset_sql_digest(&mut self, s: &str) {
        self.digest_memo = OnceLock::from(normalize_digest(s));
    }

    /// GetPlanDigest gets the normalized plan and plan digest.
    // go: StatementContext.GetPlanDigest L1
    pub fn get_plan_digest(&self) -> (&str, Option<&Digest>) {
        (&self.plan_normalized, self.plan_digest.as_ref())
    }

    /// GetPlan gets the plan field of stmtctx
    // go: StatementContext.GetPlan L1
    pub fn get_plan(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        self.plan.clone()
    }

    /// SetPlan sets the plan field of stmtctx
    // go: StatementContext.SetPlan L1
    pub fn set_plan(&mut self, plan: Option<Arc<dyn Any + Send + Sync>>) {
        self.plan = plan;
    }

    /// Returns the per-`PlanCacheValue` column metadata cache slot for this statement, if any.
    // glue: accessor for PlanCacheColSlot propagated from planner to RecordSet (#658)
    pub fn plan_cache_col_slot(&self) -> Option<Arc<PlanCacheColSlot>> {
        self.plan_cache_col_slot.as_ref().map(Arc::clone)
    }

    /// Sets the per-`PlanCacheValue` column metadata cache slot for this statement.
    // glue: setter for PlanCacheColSlot propagated from planner to RecordSet (#658)
    pub fn set_plan_cache_col_slot(&mut self, slot: Option<Arc<PlanCacheColSlot>>) {
        self.plan_cache_col_slot = slot;
    }

    /// GetFlatPlan gets the flatPlan field of stmtctx
    // go: StatementContext.GetFlatPlan L1
    pub fn get_flat_plan(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        self.flat_plan.clone()
    }

    /// SetFlatPlan sets the flatPlan field of stmtctx
    // go: StatementContext.SetFlatPlan L1
    pub fn set_flat_plan(&mut self, flat: Option<Arc<dyn Any + Send + Sync>>) {
        self.flat_plan = flat;
    }

    /// GetBinaryPlan gets the binaryPlan field of stmtctx
    // go: StatementContext.GetBinaryPlan L1
    pub fn get_binary_plan(&self) -> &str {
        &self.binary_plan
    }

    /// SetBinaryPlan sets the binaryPlan field of stmtctx
    // go: StatementContext.SetBinaryPlan L1
    pub fn set_binary_plan(&mut self, binary_plan: String) {
        self.binary_plan = binary_plan;
    }

    /// SetPlanDigest sets the normalized plan and plan digest.
    // go: StatementContext.SetPlanDigest L1
    pub fn set_plan_digest(&mut self, normalized: String, plan_digest: Option<Digest>) {
        if let Some(plan_digest) = plan_digest {
            self.plan_normalized = normalized;
            self.plan_digest = Some(plan_digest);
            // Invalidate any `DistSQLContext` cached during compile (e.g. uncorrelated subquery)
            // so execution picks up the updated plan digest in `resource_group_tagger`.
            *self.dist_sql_ctx_cache.get_mut() = None;
        }
    }

    /// SetUseChunkAlloc set use chunk alloc status
    // go: StatementContext.SetUseChunkAlloc L1
    pub fn set_use_chunk_alloc(&self) {
        self.use_chunk_alloc.store(true, Ordering::SeqCst);
    }

    /// ClearUseChunkAlloc clear useChunkAlloc status
    // go: StatementContext.ClearUseChunkAlloc L1
    pub fn clear_use_chunk_alloc(&self) {
        self.use_chunk_alloc.store(false, Ordering::SeqCst);
    }

    /// LastInsertID is the auto-generated ID in the current statement (Go reads the field).
    // glue: accessor of the LastInsertID field (atomic, see the field)
    pub fn last_insert_id(&self) -> u64 {
        self.cells.last_insert_id.load(Ordering::SeqCst)
    }

    /// Sets LastInsertID (Go assigns the field).
    // glue: accessor of the LastInsertID field (atomic, see the field)
    pub fn set_last_insert_id(&self, id: u64) {
        self.cells.last_insert_id.store(id, Ordering::SeqCst);
    }

    /// StmtType (Go reads the field; a copy, the field is behind a lock).
    // glue: accessor of the StmtType field (locked, see the field)
    pub fn stmt_type(&self) -> String {
        lock(&self.stmt_type).clone()
    }

    /// Sets StmtType (Go `sc.StmtType = label`).
    // glue: accessor of the StmtType field (locked, see the field)
    pub fn set_stmt_type(&self, stmt_type: String) {
        *lock(&self.stmt_type) = stmt_type;
    }

    /// TableIDs (Go reads the field; a copy, the field is behind a lock).
    // glue: accessor of the TableIDs field (locked, see the field)
    pub fn table_ids(&self) -> Vec<i64> {
        lock(&self.cells.table_ids).clone()
    }

    /// Copies TableIDs into `dst`, reusing its buffer when unchanged or sized.
    // glue: D16.1 Item 1 zero-alloc copy for in-place ProcessInfo reuse
    pub fn copy_table_ids_into(&self, dst: &mut Vec<i64>) {
        let src = lock(&self.cells.table_ids);
        if dst.as_slice() != src.as_slice() {
            dst.clear();
            dst.extend_from_slice(&src);
        }
    }

    /// Appends to TableIDs (Go `sc.TableIDs = append(sc.TableIDs, id)`).
    // glue: accessor of the TableIDs field (locked, see the field)
    pub fn append_table_id(&self, id: i64) {
        lock(&self.cells.table_ids).push(id);
    }

    /// The length of TableIDs (to undo the builder's appends on fallback).
    // glue: accessor of the TableIDs field (locked, see the field)
    pub fn table_ids_len(&self) -> usize {
        lock(&self.cells.table_ids).len()
    }

    /// Truncates TableIDs to `len` (the builder's undo on fallback, spec D09.3 §11.2).
    // glue: accessor of the TableIDs field (locked, see the field)
    pub fn truncate_table_ids(&self, len: usize) {
        lock(&self.cells.table_ids).truncate(len);
    }

    /// IndexNames (Go reads the field; a copy, the field is behind a lock).
    // glue: accessor of the IndexNames field (locked, see the field)
    pub fn index_names(&self) -> Vec<String> {
        lock(&self.index_names).clone()
    }

    /// Copies IndexNames into `dst`, reusing its buffer when unchanged or sized.
    // glue: D16.1 Item 1 zero-alloc copy for in-place ProcessInfo reuse
    pub fn copy_index_names_into(&self, dst: &mut Vec<String>) {
        let src = lock(&self.index_names);
        if dst.as_slice() != src.as_slice() {
            dst.clear();
            dst.extend(src.iter().cloned());
        }
    }

    /// Appends to IndexNames (Go `sc.IndexNames = append(sc.IndexNames, name)`).
    // glue: accessor of the IndexNames field (locked, see the field)
    pub fn append_index_name(&self, name: String) {
        lock(&self.index_names).push(name);
    }

    /// The length of IndexNames (to undo the builder's appends on fallback).
    // glue: accessor of the IndexNames field (locked, see the field)
    pub fn index_names_len(&self) -> usize {
        lock(&self.index_names).len()
    }

    /// Truncates IndexNames to `len` (the builder's undo on fallback).
    // glue: accessor of the IndexNames field (locked, see the field)
    pub fn truncate_index_names(&self, len: usize) {
        lock(&self.index_names).truncate(len);
    }

    /// The shared cell behind `useChunkAlloc`, for the session's chunk allocator hook.
    // glue: the hook's reference to useChunkAlloc (Go: the closure reads s.StmtCtx)
    pub fn use_chunk_alloc_cell(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.use_chunk_alloc)
    }

    /// GetUseChunkAllocStatus returns useChunkAlloc status
    // go: StatementContext.GetUseChunkAllocStatus L1
    pub fn get_use_chunk_alloc_status(&self) -> bool {
        self.use_chunk_alloc.load(Ordering::SeqCst)
    }

    /// GetEncodedPlan gets the encoded plan, it is used to avoid repeated encode.
    // go: StatementContext.GetEncodedPlan L1
    pub fn get_encoded_plan(&self) -> &str {
        &self.encoded_plan
    }

    /// SetEncodedPlan sets the encoded plan, it is used to avoid repeated encode.
    // go: StatementContext.SetEncodedPlan L1
    pub fn set_encoded_plan(&mut self, encoded_plan: String) {
        self.encoded_plan = encoded_plan;
    }

    /// GetPlanHint gets the hint string generated from the plan.
    // go: StatementContext.GetPlanHint L1
    pub fn get_plan_hint(&self) -> (&str, bool) {
        (&self.plan_hint, self.plan_hint_set)
    }

    /// GetIndexForce gets the IndexForce boolean generated from the plan.
    // go: StatementContext.GetIndexForce L1
    pub fn get_index_force(&self) -> bool {
        self.index_force
    }

    /// SetPlanHint sets the hint for the plan.
    // go: StatementContext.SetPlanHint L1
    pub fn set_plan_hint(&mut self, hint: String) {
        self.plan_hint_set = true;
        self.plan_hint = hint;
    }

    /// SetIndexForce sets the IndexForce boolean for the plan.
    // go: StatementContext.SetIndexForce L1
    pub fn set_index_force(&mut self) {
        self.index_force = true;
    }

    /// SetHintWarning sets the hint warning and records the reason.
    // go: StatementContext.SetHintWarning L1
    pub fn set_hint_warning(&self, reason: &str) {
        self.append_warning(
            plannererrors::ErrInternal.fast_gen(reason.to_owned(), Vec::<Arg>::new()),
        );
    }

    /// SetHintWarningFromError sets the hint warning and records the reason.
    // go: StatementContext.SetHintWarningFromError L1
    pub fn set_hint_warning_from_error(&self, reason: Error) {
        self.append_warning(reason);
    }

    /// AddAffectedRows adds affected rows.
    // go: StatementContext.AddAffectedRows L1
    pub fn add_affected_rows(&self, rows: u64) {
        if self.in_handle_foreign_key_trigger {
            // For compatibility with MySQL, not add the affected row cause by the foreign
            // key trigger.
            return;
        }
        let mut mu = lock(&self.mu);
        mu.affected_rows = mu.affected_rows.wrapping_add(rows);
    }

    /// SetAffectedRows sets affected rows.
    // go: StatementContext.SetAffectedRows L1
    pub fn set_affected_rows(&self, rows: u64) {
        lock(&self.mu).affected_rows = rows;
    }

    /// AffectedRows gets affected rows.
    // go: StatementContext.AffectedRows L1
    pub fn affected_rows(&self) -> u64 {
        lock(&self.mu).affected_rows
    }

    /// FoundRows gets found rows.
    // go: StatementContext.FoundRows L1
    pub fn found_rows(&self) -> u64 {
        lock(&self.mu).found_rows
    }

    /// AddFoundRows adds found rows.
    // go: StatementContext.AddFoundRows L1
    pub fn add_found_rows(&self, rows: u64) {
        let mut mu = lock(&self.mu);
        mu.found_rows = mu.found_rows.wrapping_add(rows);
    }

    /// RecordRows is used to generate info message
    // go: StatementContext.RecordRows L1
    pub fn record_rows(&self) -> u64 {
        lock(&self.mu).records
    }

    /// AddRecordRows adds record rows.
    // go: StatementContext.AddRecordRows L1
    pub fn add_record_rows(&self, rows: u64) {
        let mut mu = lock(&self.mu);
        mu.records = mu.records.wrapping_add(rows);
    }

    /// DeletedRows is used to generate info message
    // go: StatementContext.DeletedRows L1
    pub fn deleted_rows(&self) -> u64 {
        lock(&self.mu).deleted
    }

    /// AddDeletedRows adds record rows.
    // go: StatementContext.AddDeletedRows L1
    pub fn add_deleted_rows(&self, rows: u64) {
        let mut mu = lock(&self.mu);
        mu.deleted = mu.deleted.wrapping_add(rows);
    }

    /// UpdatedRows is used to generate info message
    // go: StatementContext.UpdatedRows L1
    pub fn updated_rows(&self) -> u64 {
        lock(&self.mu).updated
    }

    /// AddUpdatedRows adds updated rows.
    // go: StatementContext.AddUpdatedRows L1
    pub fn add_updated_rows(&self, rows: u64) {
        let mut mu = lock(&self.mu);
        mu.updated = mu.updated.wrapping_add(rows);
    }

    /// CopiedRows is used to generate info message
    // go: StatementContext.CopiedRows L1
    pub fn copied_rows(&self) -> u64 {
        lock(&self.mu).copied
    }

    /// AddCopiedRows adds copied rows.
    // go: StatementContext.AddCopiedRows L1
    pub fn add_copied_rows(&self, rows: u64) {
        let mut mu = lock(&self.mu);
        mu.copied = mu.copied.wrapping_add(rows);
    }

    /// TouchedRows is used to generate info message
    // go: StatementContext.TouchedRows L1
    pub fn touched_rows(&self) -> u64 {
        lock(&self.mu).touched
    }

    /// AddTouchedRows adds touched rows.
    // go: StatementContext.AddTouchedRows L1
    pub fn add_touched_rows(&self, rows: u64) {
        let mut mu = lock(&self.mu);
        mu.touched = mu.touched.wrapping_add(rows);
    }

    /// GetMessage returns the extra message of the last executed command, if there is no
    /// message, it returns empty string
    // go: StatementContext.GetMessage L1
    pub fn get_message(&self) -> String {
        lock(&self.mu).message.clone()
    }

    /// SetMessage sets the info message generated by some commands
    // go: StatementContext.SetMessage L1
    pub fn set_message(&self, msg: String) {
        lock(&self.mu).message = msg;
    }

    /// The current `WarnHandler` (Go: the exported field `sc.WarnHandler`).
    // glue: reads the field sc.WarnHandler
    pub fn warn_handler(&self) -> WarnHandlerExtRef {
        self.warn_sink.get()
    }

    /// Assigns `sc.WarnHandler`; the type and error contexts see the new handler.
    // glue: assigns the field sc.WarnHandler
    pub fn set_warn_handler(&self, h: WarnHandlerExtRef) {
        self.warn_sink.set(h);
    }

    /// The statement context as a `WarnAppender` (Go passes `sc`).
    // glue: sc as a contextutil.WarnAppender interface value
    pub fn warn_appender(&self) -> Arc<StmtWarnSink> {
        Arc::clone(&self.warn_sink)
    }

    /// GetWarnings gets warnings.
    // go: StatementContext.GetWarnings L1
    pub fn get_warnings(&self) -> Vec<SQLWarn> {
        self.warn_handler().get_warnings()
    }

    /// CopyWarnings copies the warnings to the dst.
    // go: StatementContext.CopyWarnings L1
    pub fn copy_warnings(&self, dst: Vec<SQLWarn>) -> Vec<SQLWarn> {
        self.warn_handler().copy_warnings(dst)
    }

    /// TruncateWarnings truncates warnings begin from start and returns the truncated
    /// warnings.
    // go: StatementContext.TruncateWarnings L1
    pub fn truncate_warnings(&self, start: i64) -> Vec<SQLWarn> {
        self.warn_handler().truncate_warnings(start)
    }

    /// WarningCount gets warning count.
    // go: StatementContext.WarningCount L1
    pub fn warning_count(&self) -> u16 {
        if self.in_show_warning {
            return 0;
        }
        self.warn_sink.with_handler(|h| h.warning_count()) as u16
    }

    /// NumErrorWarnings gets warning and error count.
    // go: StatementContext.NumErrorWarnings L1
    pub fn num_error_warnings(&self) -> (u16, i64) {
        self.warn_handler().num_error_warnings()
    }

    /// SetWarnings sets warnings.
    // go: StatementContext.SetWarnings L1
    pub fn set_warnings(&self, warns: Vec<SQLWarn>) {
        self.warn_handler().set_warnings(warns);
    }

    /// AppendWarning appends a warning with level 'Warning'.
    // go: StatementContext.AppendWarning L1
    pub fn append_warning(&self, warn: Error) {
        self.warn_handler().append_warning(warn);
    }

    /// AppendWarnings appends some warnings.
    // go: StatementContext.AppendWarnings L1
    pub fn append_warnings(&self, warns: &[SQLWarn]) {
        self.warn_handler().append_warnings(warns);
    }

    /// AppendNote appends a warning with level 'Note'.
    // go: StatementContext.AppendNote L1
    pub fn append_note(&self, warn: Error) {
        self.warn_handler().append_note(warn);
    }

    /// AppendError appends a warning with level 'Error'.
    // go: StatementContext.AppendError L1
    pub fn append_error(&self, warn: Error) {
        self.warn_handler().append_error(warn);
    }

    /// GetExtraWarnings gets extra warnings.
    // go: StatementContext.GetExtraWarnings L1
    pub fn get_extra_warnings(&self) -> Vec<SQLWarn> {
        self.extra_warn_handler.get_warnings()
    }

    /// SetExtraWarnings sets extra warnings.
    // go: StatementContext.SetExtraWarnings L1
    pub fn set_extra_warnings(&self, warns: Vec<SQLWarn>) {
        self.extra_warn_handler.set_warnings(warns);
    }

    /// AppendExtraWarning appends an extra warning with level 'Warning'.
    // go: StatementContext.AppendExtraWarning L1
    pub fn append_extra_warning(&self, warn: Error) {
        self.extra_warn_handler.append_warning(warn);
    }

    /// AppendExtraNote appends an extra warning with level 'Note'.
    // go: StatementContext.AppendExtraNote L1
    pub fn append_extra_note(&self, warn: Error) {
        self.extra_warn_handler.append_note(warn);
    }

    /// AppendExtraError appends an extra warning with level 'Error'.
    // go: StatementContext.AppendExtraError L1
    pub fn append_extra_error(&self, warn: Error) {
        self.extra_warn_handler.append_error(warn);
    }

    // go: StatementContext.resetMuForRetry L1
    fn reset_mu_for_retry(&self) {
        let mut mu = lock(&self.mu);
        mu.affected_rows = 0;
        mu.found_rows = 0;
        mu.records = 0;
        mu.deleted = 0;
        mu.updated = 0;
        mu.copied = 0;
        mu.touched = 0;
        mu.message.clear();
    }

    /// ResetForRetry resets the changed states during execution.
    // go: StatementContext.ResetForRetry L1
    pub fn reset_for_retry(&mut self) {
        self.reset_mu_for_retry();
        self.reserved_row_id_alloc.reset(0, 0);
        lock(&self.cells.table_ids).clear();
        lock(&self.index_names).clear();
        self.task_id = allocate_task_id();
        self.sync_exec_details.reset();
        self.warn_handler().truncate_warnings(0);
        self.extra_warn_handler.truncate_warnings(0);
        // `TaskID` is reset, we'll need to reset distSQLCtx
        *self.dist_sql_ctx_cache.get_mut() = None;
    }

    /// GetExecDetails gets the execution details for the statement.
    // go: StatementContext.GetExecDetails L1
    pub fn get_exec_details(&self) -> ExecDetails {
        let _mu = lock(&self.mu);
        let mut details = self.sync_exec_details.get_exec_details();
        details.lock_keys_duration = self.lock_keys_duration.load(Ordering::SeqCst);
        details
    }

    /// PushDownFlags converts StatementContext to tipb.SelectRequest.Flags.
    // go: StatementContext.PushDownFlags L1
    pub fn push_down_flags(&self) -> u64 {
        let ec = self.err_ctx();
        let mut flags =
            push_down_flags_with_type_flags_and_err_levels(self.type_flags(), ec.level_map());
        if self.in_insert_stmt {
            flags |= tidb_model::FlagInInsertStmt as u64;
        } else if self.in_update_stmt || self.in_delete_stmt {
            flags |= tidb_model::FlagInUpdateOrDeleteStmt as u64;
        } else if self.in_select_stmt {
            flags |= tidb_model::FlagInSelectStmt as u64;
        }
        if self.in_load_data_stmt {
            flags |= tidb_model::FlagInLoadDataStmt as u64;
        }
        if self.in_restricted_sql {
            flags |= tidb_model::FlagInRestrictedSQL as u64;
        }
        flags
    }

    /// InitFromPBFlagAndTz set the flag and timezone of StatementContext from a
    /// `tipb.SelectRequest.Flags` and `*time.Location`.
    // go: StatementContext.InitFromPBFlagAndTz L1
    pub fn init_from_pb_flag_and_tz(&mut self, flags: u64, tz: Arc<Location>) {
        self.in_insert_stmt = (flags & tidb_model::FlagInInsertStmt as u64) > 0;
        self.in_select_stmt = (flags & tidb_model::FlagInSelectStmt as u64) > 0;
        self.in_delete_stmt = (flags & tidb_model::FlagInUpdateOrDeleteStmt as u64) > 0;
        let mut levels = self.err_levels();
        levels[errctx::ErrGroupDividedByZero.0 as usize] = errctx::resolve_err_level(
            false,
            (flags & tidb_model::FlagDividedByZeroAsWarning as u64) > 0,
        );
        self.set_err_levels(levels);
        self.set_time_zone(tz);
        self.set_type_flags(
            DefaultStmtFlags
                .with_ignore_truncate_err((flags & tidb_model::FlagIgnoreTruncate) > 0)
                .with_truncate_as_warning((flags & tidb_model::FlagTruncateAsWarning as u64) > 0)
                .with_ignore_zero_in_date((flags & tidb_model::FlagIgnoreZeroInDate as u64) > 0)
                .with_allow_negative_to_unsigned(!self.in_insert_stmt),
        );
    }

    /// GetLockWaitStartTime returns the statement pessimistic lock wait start time
    /// (Unix nanoseconds; Go returns `time.Unix(0, startTime)`).
    // go: StatementContext.GetLockWaitStartTime L1
    pub fn get_lock_wait_start_time(&self) -> i64 {
        let mut start_time = self.lock_wait_start_time.load(Ordering::SeqCst);
        if start_time == 0 {
            start_time = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos() as i64);
            self.lock_wait_start_time
                .store(start_time, Ordering::SeqCst);
        }
        start_time
    }

    /// UseDynamicPartitionPrune indicates whether dynamic partition is used during the
    /// query
    // go: StatementContext.UseDynamicPartitionPrune L1
    pub fn use_dynamic_partition_prune(&self) -> bool {
        self.use_dynamic_prune_mode
    }

    /// SetStaleTSOProviderIfNotExist sets the stale TSO provider if not exist.
    // go: StatementContext.SetStaleTSOProviderIfNotExist L1
    pub fn set_stale_tso_provider_if_not_exist(&self, eval: StaleTSOEval) {
        let mut p = lock(&self.cells.stale_tso_provider);
        if p.eval.is_some() {
            return;
        }
        p.value = None;
        p.eval = Some(eval);
    }

    /// GetStaleTSO returns the TSO for stale-read usage which calculate from PD's last
    /// response.
    // go: StatementContext.GetStaleTSO L1
    pub fn get_stale_tso(&self) -> Result<u64, Error> {
        get_stale_tso(&self.cells.stale_tso_provider)
    }

    /// AddSetVarHintRestore records the variables which are affected by SET_VAR hint. And
    /// restore them to the old value later.
    // go: StatementContext.AddSetVarHintRestore L1
    pub fn add_set_var_hint_restore(&mut self, name: String, val: String) {
        self.set_var_hint_restore
            .get_or_insert_with(HashMap::new)
            .entry(name)
            .or_insert(val);
    }

    /// GetOrInitDistSQLFromCache returns the `DistSQLContext` inside cache. If it didn't
    /// exist, return a new one created by the `create` function.
    // go: StatementContext.GetOrInitDistSQLFromCache L1
    pub fn get_or_init_dist_sql_from_cache(
        &self,
        create: impl FnOnce() -> Arc<DistSQLContext>,
    ) -> Arc<DistSQLContext> {
        if let Some(cached) = self.dist_sql_ctx_cache.lock().as_ref() {
            return Arc::clone(cached);
        }
        let created = create();
        let mut guard = self.dist_sql_ctx_cache.lock();
        Arc::clone(guard.get_or_insert(created))
    }

    /// GetResourceGroupTagger returns the ResourceGroupTagBuilder with auto-calculated
    /// sqlDigest and planDigest.
    // go: StatementContext.GetResourceGroupTagger L2 (the builder keeps the digests' bytes)
    pub fn get_resource_group_tagger(&self) -> Arc<ResourceGroupTagBuilder> {
        let mut tagger = new_resource_group_tag_builder();
        tagger.set_plan_digest_slice(self.plan_digest.as_ref().map(|d| d.bytes()));
        let (normalized, digest) = self.sql_digest();
        if !normalized.is_empty() {
            tagger.set_sql_digest_slice(Some(digest.bytes()));
        }
        Arc::new(tagger)
    }

    /// Sets the per-statement Top SQL `KvExecCounter` hook (`StatementContext.KvExecCounter`)
    /// and invalidates any cached `DistSQLContext` so subsequent execution picks up the hook.
    // glue: Top SQL KvExecCounter setter on StatementContext
    pub fn set_kv_exec_counter(&self, counter: Option<Arc<dyn KvExecCounterHook>>) {
        *self.kv_exec_counter.lock() = counter;
        *self.dist_sql_ctx_cache.lock() = None;
    }

    /// Returns the per-statement Top SQL `KvExecCounter` hook, if attached.
    // glue: Top SQL KvExecCounter getter on StatementContext
    pub fn kv_exec_counter(&self) -> Option<Arc<dyn KvExecCounterHook>> {
        self.kv_exec_counter.lock().clone()
    }

    /// Sets the per-statement [`RunawayChecker`](tidb_kv::copr::RunawayChecker) and clears any
    /// cached `DistSQLContext` so subsequent DistSQL requests observe both the checker and any
    /// `SwitchGroup`-updated `resource_group_name`.
    // glue: RunawayChecker setter on StatementContext
    pub fn set_runaway_checker(&mut self, checker: Option<Arc<dyn tidb_kv::copr::RunawayChecker>>) {
        self.runaway_checker = checker;
        *self.dist_sql_ctx_cache.get_mut() = None;
    }

    /// GetOrInitRangerCtxFromCache returns the `RangerContext` inside cache. If it didn't
    /// exist, return a new one created by the `create` function. It uses the `any` to avoid
    /// cycle dependency.
    // go: StatementContext.GetOrInitRangerCtxFromCache L1
    pub fn get_or_init_ranger_ctx_from_cache(
        &self,
        create: impl FnOnce() -> Arc<dyn Any + Send + Sync>,
    ) -> Arc<dyn Any + Send + Sync> {
        Arc::clone(self.ranger_ctx_cache.get_or_init(create))
    }

    /// GetOrInitBuildPBCtxFromCache returns the `BuildPBContext` inside cache. If it didn't
    /// exist, return a new one created by the `create` function. It uses the `any` to avoid
    /// cycle dependency.
    // go: StatementContext.GetOrInitBuildPBCtxFromCache L1
    pub fn get_or_init_build_pb_ctx_from_cache(
        &self,
        create: impl FnOnce() -> Arc<dyn Any + Send + Sync>,
    ) -> Arc<dyn Any + Send + Sync> {
        Arc::clone(self.build_pb_ctx_cache.get_or_init(create))
    }

    /// Takes an unshared `RuntimeStatsColl` stashed during `StatementContext::reset` for
    /// in-place reuse by `RuntimeStatsColl::new(reuse)` (#685 / I1).
    // glue: reusable RuntimeStatsColl for ResetContextOfStmt
    pub fn take_reusable_runtime_stats_coll(&mut self) -> Option<Arc<RuntimeStatsColl>> {
        self.cached_runtime_stats_coll
            .take()
            .filter(|c| Arc::strong_count(c) == 1 && Arc::weak_count(c) == 0)
    }

    /// InitDiskTracker initializes the sc.DiskTracker, reusing the cached tracker and
    /// `LogOnExceed` action in place when unshared (Go `sc.cache`, #685 / I1).
    // go: StatementContext.InitDiskTracker L1
    pub fn init_disk_tracker(&mut self, label: isize, bytes_limit: i64) {
        let t = init_cached_tracker(
            &mut self.cached_disk_tracker,
            &mut self.cached_disk_log_action,
            label,
            bytes_limit,
        );
        self.disk_tracker = Some(t);
    }

    /// InitMemTracker initializes the sc.MemTracker, reusing the cached tracker and
    /// `LogOnExceed` action in place when unshared (Go `sc.cache`, #685 / I1).
    // go: StatementContext.InitMemTracker L1
    pub fn init_mem_tracker(&mut self, label: isize, bytes_limit: i64) {
        let t = init_cached_tracker(
            &mut self.cached_mem_tracker,
            &mut self.cached_mem_log_action,
            label,
            bytes_limit,
        );
        self.mem_tracker = Some(t);
    }

    /// DetachMemDiskTracker detaches the memory and disk tracker from the sessionTracker.
    ///
    /// Go's nil receiver check is the caller holding no statement context.
    // go: StatementContext.DetachMemDiskTracker L1
    pub fn detach_mem_disk_tracker(&self) {
        if let Some(t) = &self.mem_tracker {
            // Go's Detach returns no error; the Rust `Consume` path's error is not reachable
            // from a detach (no kill signal is checked when releasing).
            let _ = t.detach();
        }
        if let Some(t) = &self.disk_tracker {
            let _ = t.detach();
        }
    }

    /// Detaches memory and disk trackers from the session tracker without resetting the
    /// session root's `SqlKiller` (a KILL that arrives while a statement ends or is refused is kept).
    // glue: DetachMemDiskTracker variant preserving an in-flight KILL
    pub fn detach_without_resetting_killer(&self) {
        if let Some(t) = &self.mem_tracker {
            let _ = t.detach_without_resetting_killer();
        }
        if let Some(t) = &self.disk_tracker {
            let _ = t.detach_without_resetting_killer();
        }
    }

    /// GetUsedStatsInfo returns the map for recording the used stats during query.
    /// If initIfNil is true, it will initialize it when this map is nil.
    // go: StatementContext.GetUsedStatsInfo L1
    pub fn get_used_stats_info(&self, init_if_nil: bool) -> Option<Arc<UsedStatsInfo>> {
        if init_if_nil {
            return Some(Arc::clone(
                self.used_stats_info
                    .get_or_init(|| Arc::new(UsedStatsInfo::default())),
            ));
        }
        self.used_stats_info.get().cloned()
    }

    /// RecordedStatsLoadStatusCnt returns the total number of recorded column/index stats status, which is not full loaded.
    // go: StatementContext.RecordedStatsLoadStatusCnt L2 (UsedStatsInfo stores non-nullable Arc<Mutex<UsedStatsInfoForTable>> in Mutex<BTreeMap> instead of Go sync.Map of nullable *UsedStatsInfoForTable)
    pub fn recorded_stats_load_status_cnt(&self) -> usize {
        let Some(all_status) = self.get_used_stats_info(false) else {
            return 0;
        };
        let mut cnt = 0;
        for status in all_status.values() {
            cnt += lock(&status).recorded_col_idx_count();
        }
        cnt
    }
}

/// UsedStatsInfoForTable records stats that are used during query and their information.
#[derive(Default)]
pub struct UsedStatsInfoForTable {
    /// Table (and optional partition/global) name.
    pub name: String,
    /// Table metadata for resolving column/index names by ID.
    pub tbl_info: Option<Arc<TableInfo>>,
    /// Statistics version (`0` == `PseudoVersion`).
    pub version: u64,
    /// Realtime row count.
    pub realtime_count: i64,
    /// Modify count.
    pub modify_count: i64,
    /// Un-FullLoad column stats statuses keyed by column ID.
    pub column_stats_load_status: BTreeMap<i64, String>,
    /// Un-FullLoad index stats statuses keyed by index ID.
    pub index_stats_load_status: BTreeMap<i64, String>,
    /// Type-erased `statistics.ColAndIdxExistenceMap` (Go `any`).
    /// Callers should pass `Arc<ColAndIdxExistenceMap>` coerced to `Arc<dyn Any + Send + Sync>`.
    pub col_and_idx_status: Option<Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for UsedStatsInfoForTable {
    // glue: Debug for a struct holding Arc<dyn Any>
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UsedStatsInfoForTable")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("realtime_count", &self.realtime_count)
            .field("modify_count", &self.modify_count)
            .field("column_stats_load_status", &self.column_stats_load_status)
            .field("index_stats_load_status", &self.index_stats_load_status)
            .finish_non_exhaustive()
    }
}

impl UsedStatsInfoForTable {
    /// FormatForExplain format the content in the format expected to be printed in the execution plan.
    /// case 1: if stats version is 0, print stats:pseudo.
    /// case 2: if stats version is not 0, and there are column/index stats that are not full loaded,
    /// print stats:partial, then print status of 3 column/index status at most. For the rest, only
    /// the count will be printed, in the format like (more: 1 onlyCmsEvicted, 2 onlyHistRemained).
    // go: UsedStatsInfoForTable.FormatForExplain L1
    pub fn format_for_explain(&self) -> String {
        // statistics.PseudoVersion == 0
        if self.version == 0 {
            return "stats:pseudo".to_string();
        }
        if self.column_stats_load_status.len() + self.index_stats_load_status.len() == 0 {
            return String::new();
        }
        let mut b = String::from("stats:partial");
        let mut output_nums_left: isize = 3;
        let mut status_cnt: BTreeMap<String, u64> = BTreeMap::new();
        let mut strs = Vec::new();
        strs.extend(self.collect_from_col_or_idx_status(
            false,
            Some(&mut output_nums_left),
            Some(&mut status_cnt),
        ));
        strs.extend(self.collect_from_col_or_idx_status(
            true,
            Some(&mut output_nums_left),
            Some(&mut status_cnt),
        ));
        b.push('[');
        b.push_str(&strs.join(", "));
        if !status_cnt.is_empty() {
            b.push_str("...(more: ");
            let mut cnt_strs = Vec::with_capacity(status_cnt.len());
            for (key, cnt) in &status_cnt {
                cnt_strs.push(format!("{cnt} {key}"));
            }
            b.push_str(&cnt_strs.join(", "));
            b.push(')');
        }
        b.push(']');
        b
    }

    /// WriteToSlowLog format the content in the format expected to be printed to the slow log, then write to w.
    /// The format is table name partition name:version[realtime row count;modify count][index load status][column load status].
    // go: UsedStatsInfoForTable.WriteToSlowLog L1
    pub fn write_to_slow_log<W: Write>(&self, w: &mut W) {
        let ver = if self.version != 0 {
            self.version.to_string()
        } else {
            "pseudo".to_string()
        };
        let _ = write!(
            w,
            "{}:{}[{};{}]",
            self.name, ver, self.realtime_count, self.modify_count
        );
        if ver == "pseudo" {
            return;
        }
        if self.column_stats_load_status.len() + self.index_stats_load_status.len() > 0 {
            let _ = write!(
                w,
                "[{}][{}]",
                self.collect_from_col_or_idx_status(false, None, None)
                    .join(","),
                self.collect_from_col_or_idx_status(true, None, None)
                    .join(","),
            );
        }
    }

    /// collectFromColOrIdxStatus prints the status of column or index stats to a slice
    /// of the string in the format of "col/idx name:status".
    /// If outputNumsLeft is not nil, this function will output outputNumsLeft column/index
    /// status at most, the rest will be counted in statusCnt, which is a map of status->count.
    // go: UsedStatsInfoForTable.collectFromColOrIdxStatus L1
    fn collect_from_col_or_idx_status(
        &self,
        for_column: bool,
        mut output_nums_left: Option<&mut isize>,
        mut status_cnt: Option<&mut BTreeMap<String, u64>>,
    ) -> Vec<String> {
        let status = if for_column {
            &self.column_stats_load_status
        } else {
            &self.index_stats_load_status
        };
        let mut strs = Vec::with_capacity(status.len());
        for (&id, st) in status {
            let take = match output_nums_left.as_deref() {
                None => true,
                Some(&left) => left > 0,
            };
            if take {
                let mut name = String::new();
                if let Some(tbl_info) = &self.tbl_info {
                    if for_column {
                        name = tbl_info.find_column_name_by_id(id);
                    } else {
                        name = tbl_info.find_index_name_by_id(id);
                    }
                }
                if name.is_empty() {
                    name = format!("ID {id}");
                }
                strs.push(format!("{name}:{st}"));
                if let Some(left) = output_nums_left.as_deref_mut() {
                    *left -= 1;
                }
            } else if let Some(cnt) = status_cnt.as_deref_mut() {
                *cnt.entry(st.clone()).or_insert(0) += 1;
            }
        }
        strs
    }

    // go: UsedStatsInfoForTable.recordedColIdxCount L1
    fn recorded_col_idx_count(&self) -> usize {
        self.index_stats_load_status.len() + self.column_stats_load_status.len()
    }
}

/// UsedStatsInfo is a map for recording the used stats during query.
/// The key is the table ID, and the value is the used stats info for the table.
///
/// L2: replaces Go's `sync.Map` of nullable `*UsedStatsInfoForTable` with
/// `Mutex<BTreeMap<i64, Arc<Mutex<UsedStatsInfoForTable>>>>`; `keys`/`values` iterate in
/// ascending `table_id` order (`M-MAPORDER`, callers do not depend on Go's randomized order).
#[derive(Debug, Default)]
pub struct UsedStatsInfo {
    store: Mutex<BTreeMap<i64, Arc<Mutex<UsedStatsInfoForTable>>>>,
}

impl UsedStatsInfo {
    /// GetUsedInfo gets the used stats info for the table.
    // go: UsedStatsInfo.GetUsedInfo L1
    pub fn get_used_info(&self, table_id: i64) -> Option<Arc<Mutex<UsedStatsInfoForTable>>> {
        lock(&self.store).get(&table_id).cloned()
    }

    /// RecordUsedInfo records the used stats info for the table.
    // go: UsedStatsInfo.RecordUsedInfo L1
    pub fn record_used_info(&self, table_id: i64, info: Arc<Mutex<UsedStatsInfoForTable>>) {
        lock(&self.store).insert(table_id, info);
    }

    /// Keys returns all the table IDs for the used stats info.
    // go: UsedStatsInfo.Keys L1 [M-MAPORDER]
    pub fn keys(&self) -> Vec<i64> {
        lock(&self.store).keys().copied().collect()
    }

    /// Values returns all the used stats info for the table.
    // go: UsedStatsInfo.Values L1 [M-MAPORDER]
    pub fn values(&self) -> Vec<Arc<Mutex<UsedStatsInfoForTable>>> {
        lock(&self.store).values().cloned().collect()
    }
}

/// Result channel waiter for a singleflight synchronous stats load request
/// (Go `<-chan singleflight.Result` stored in `StatementContext.StatsLoad.ResultCh`).
#[derive(Debug)]
pub struct StatsLoadWaiter {
    state: Mutex<Option<Result<StatsLoadResult, Error>>>,
    cvar: Condvar,
    notify: tokio::sync::Notify,
    /// Per-group deadline matching Go `statsSyncLoad.SendLoadRequests`'s `DoChan` timer.
    /// When set and `<= stmt_deadline`, expiry resolves the shared group with
    /// `"sync load took too long to return"` rather than failing the statement with
    /// `"sync load stats timeout"`.
    group_deadline: Option<Instant>,
}

impl StatsLoadWaiter {
    /// Creates an incomplete waiter without a per-group deadline.
    // glue: constructor for singleflight StatsLoadWaiter
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(None),
            cvar: Condvar::new(),
            notify: tokio::sync::Notify::new(),
            group_deadline: None,
        })
    }

    /// Creates an incomplete waiter with a per-group timeout deadline matching Go's `DoChan` timer.
    // glue: constructor for singleflight StatsLoadWaiter with group deadline
    pub fn with_group_deadline(group_deadline: Instant) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(None),
            cvar: Condvar::new(),
            notify: tokio::sync::Notify::new(),
            group_deadline: Some(group_deadline),
        })
    }

    /// Creates an already-completed waiter (e.g. immediate send timeout).
    // glue: constructor for pre-completed StatsLoadWaiter
    pub fn ready(res: Result<StatsLoadResult, Error>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(Some(res)),
            cvar: Condvar::new(),
            notify: tokio::sync::Notify::new(),
            group_deadline: None,
        })
    }

    /// Returns true if a result has already been recorded on this waiter.
    // glue: inspects completion state of StatsLoadWaiter
    pub fn is_completed(&self) -> bool {
        lock(&self.state).is_some()
    }

    /// Marks the waiter completed (idempotent: first completion wins) and wakes all waiters.
    // glue: completes singleflight StatsLoadWaiter
    pub fn complete(&self, res: Result<StatsLoadResult, Error>) {
        let mut guard = lock(&self.state);
        if guard.is_none() {
            *guard = Some(res);
            self.cvar.notify_all();
            self.notify.notify_waiters();
        }
    }

    #[allow(
        clippy::disallowed_methods,
        reason = "KNOWN HAZARD: the stats sync-load wait blocks the calling thread; wrapped in block_in_place under the steal topology since #1261, still blocks the worker under --runtime-topology no-steal (tidb-rs#1270)"
    )]
    /// Waits until `stmt_deadline` (or `self.group_deadline`, whichever is earlier).
    ///
    /// If `self.group_deadline` expires at or before `stmt_deadline` without a worker result,
    /// completes the shared waiter with `"sync load took too long to return"` and returns
    /// `Some(Err(...))`, matching Go's `DoChan` timer firing before `SyncWaitStatsLoad`'s timer.
    /// If `stmt_deadline` expires strictly before `self.group_deadline` (or `group_deadline` is
    /// `None`), returns `None` without completing the shared waiter.
    // glue: synchronous bounded wait with per-group deadline for SyncWaitStatsLoad
    pub fn wait_until(&self, stmt_deadline: Instant) -> Option<Result<StatsLoadResult, Error>> {
        let mut guard = lock(&self.state);
        if let Some(res) = guard.as_ref() {
            return Some(res.clone());
        }
        let group_wins = self.group_deadline.is_some_and(|gd| gd <= stmt_deadline);
        let effective_deadline = match self.group_deadline {
            Some(gd) if gd <= stmt_deadline => gd,
            _ => stmt_deadline,
        };
        loop {
            let now = Instant::now();
            if now >= effective_deadline {
                if let Some(res) = guard.as_ref() {
                    return Some(res.clone());
                }
                if group_wins {
                    let err = Err(tidb_base::errors::new("sync load took too long to return"));
                    *guard = Some(err.clone());
                    self.cvar.notify_all();
                    self.notify.notify_waiters();
                    return Some(err);
                }
                return None;
            }
            let (g, wait_res) = self
                .cvar
                .wait_timeout(guard, effective_deadline - now)
                .unwrap_or_else(|e| e.into_inner());
            guard = g;
            if let Some(res) = guard.as_ref() {
                return Some(res.clone());
            }
            if wait_res.timed_out() {
                if group_wins {
                    let err = Err(tidb_base::errors::new("sync load took too long to return"));
                    *guard = Some(err.clone());
                    self.cvar.notify_all();
                    self.notify.notify_waiters();
                    return Some(err);
                }
                return None;
            }
        }
    }

    /// Asynchronously waits until `stmt_deadline` (or `self.group_deadline`, whichever is earlier)
    /// without blocking the calling Tokio worker thread (`#1270`, works on both `steal` and
    /// `no-steal` topologies).
    ///
    /// Preserves the exact group-deadline vs statement-deadline semantics of [`Self::wait_until`].
    // glue: pure-async bounded wait with per-group deadline for SyncWaitStatsLoad (#1270)
    pub async fn wait_until_async(
        &self,
        stmt_deadline: Instant,
    ) -> Option<Result<StatsLoadResult, Error>> {
        if let Some(res) = lock(&self.state).as_ref() {
            return Some(res.clone());
        }
        let group_wins = self.group_deadline.is_some_and(|gd| gd <= stmt_deadline);
        let effective_deadline = match self.group_deadline {
            Some(gd) if gd <= stmt_deadline => gd,
            _ => stmt_deadline,
        };
        let tokio_deadline = tokio::time::Instant::from_std(effective_deadline);
        loop {
            // Register the waiter BEFORE checking `state` so a concurrent `complete()` cannot
            // be missed (lost-wakeup free).
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(res) = lock(&self.state).as_ref() {
                return Some(res.clone());
            }
            if Instant::now() >= effective_deadline {
                let mut guard = lock(&self.state);
                if let Some(res) = guard.as_ref() {
                    return Some(res.clone());
                }
                if group_wins {
                    let err = Err(tidb_base::errors::new("sync load took too long to return"));
                    *guard = Some(err.clone());
                    self.cvar.notify_all();
                    self.notify.notify_waiters();
                    return Some(err);
                }
                return None;
            }
            tokio::select! {
                biased;
                () = notified => {}
                () = tokio::time::sleep_until(tokio_deadline) => {
                    let mut guard = lock(&self.state);
                    if let Some(res) = guard.as_ref() {
                        return Some(res.clone());
                    }
                    if group_wins {
                        let err = Err(tidb_base::errors::new("sync load took too long to return"));
                        *guard = Some(err.clone());
                        self.cvar.notify_all();
                        self.notify.notify_waiters();
                        return Some(err);
                    }
                    return None;
                }
            }
        }
    }

    /// Waits up to `timeout` for the result; returns `None` on timeout.
    // glue: synchronous bounded wait for SyncWaitStatsLoad
    pub fn wait_timeout(&self, timeout: Duration) -> Option<Result<StatsLoadResult, Error>> {
        self.wait_until(Instant::now() + timeout)
    }
}

/// StatsLoadResult indicates result for StatsLoad
#[derive(Clone, Debug, Default)]
pub struct StatsLoadResult {
    /// Item is the stats item that was loaded.
    pub item: TableItemID,
    /// Error is the load error, if any.
    pub error: Option<Error>,
}

impl StatsLoadResult {
    /// HasError returns whether result has error
    // go: StatsLoadResult.HasError L1
    pub fn has_error(&self) -> bool {
        self.error.is_some()
    }

    /// ErrorMsg returns StatsLoadResult err msg
    // go: StatsLoadResult.ErrorMsg L1
    pub fn error_msg(&self) -> Vec<u8> {
        let Some(err) = &self.error else {
            return Vec::new();
        };
        let mut b = b"tableID:".to_vec();
        b.extend_from_slice(self.item.table_id.to_string().as_bytes());
        b.extend_from_slice(b", id:");
        b.extend_from_slice(self.item.id.to_string().as_bytes());
        b.extend_from_slice(b", isIndex:");
        b.extend_from_slice(if self.item.is_index {
            b"true"
        } else {
            b"false"
        });
        b.extend_from_slice(b", err:");
        b.extend_from_slice(&err.error());
        b
    }
}

/// TypeCtxOrDefault returns the reference to the `TypeCtx` inside the statement context. If
/// the statement context is nil, it'll return a newly created default type context.
/// **don't** use this function if you can make sure the `StatementContext` is not nil.
/// Otherwise, this function will hide the issue.
// go: StatementContext.TypeCtxOrDefault L1
pub fn type_ctx_or_default(sc: Option<&StatementContext>) -> TypeContext {
    match sc {
        Some(sc) => sc.type_ctx.clone(),
        None => DefaultStmtNoWarningContext.clone(),
    }
}

/// PushDownFlagsWithTypeFlagsAndErrLevels applies all type flags and error levels to
/// tipb.SelectRequest.Flags.
// go: PushDownFlagsWithTypeFlagsAndErrLevels L1
pub fn push_down_flags_with_type_flags_and_err_levels(
    tc_flags: Flags,
    err_levels: errctx::LevelMap,
) -> u64 {
    let mut flags: u64 = 0;
    if tc_flags.ignore_truncate_err() {
        flags |= tidb_model::FlagIgnoreTruncate;
    } else if tc_flags.truncate_as_warning() {
        flags |= tidb_model::FlagTruncateAsWarning as u64;
        // TODO: remove this flag from TiKV.
        flags |= tidb_model::FlagOverflowAsWarning as u64;
    }
    if tc_flags.ignore_zero_in_date() {
        flags |= tidb_model::FlagIgnoreZeroInDate as u64;
    }
    if err_levels[errctx::ErrGroupDividedByZero.0 as usize] != errctx::LevelError {
        flags |= tidb_model::FlagDividedByZeroAsWarning as u64;
    }
    flags
}

// go: newErrCtx L1
fn new_err_ctx(
    tc: &TypeContext,
    mut other_levels: errctx::LevelMap,
    handler: tidb_types::context::WarnHandler,
) -> errctx::Context {
    let flags = tc.flags();
    let l = if flags.ignore_truncate_err() {
        errctx::LevelIgnore
    } else if flags.truncate_as_warning() {
        errctx::LevelWarn
    } else {
        errctx::LevelError
    };
    other_levels[errctx::ErrGroupTruncate.0 as usize] = l;
    errctx::new_context_with_levels(other_levels, handler)
}

/// The name of an unported statement in a refusal, from its grammar rule: `CreateTableStmt#0`
/// gives `CREATE TABLE`.
// glue: statement name for the refusals of the read-only node
pub fn unported_stmt_name(kind: &str) -> String {
    let rule = kind.split('#').next().unwrap_or("");
    let rule = match rule {
        "BRIEStmt" => return "BACKUP / RESTORE".to_owned(),
        "UpdateStmtNoWith" => "UpdateStmt",
        "DeleteFromStmt" | "DeleteWithoutUsingStmt" | "DeleteWithUsingStmt" => "DeleteStmt",
        "NonTransactionalDMLStmt" => "BatchStmt",
        r => r,
    };
    let mut name = String::new();
    for c in rule.strip_suffix("Stmt").unwrap_or(rule).chars() {
        if c.is_ascii_uppercase() && !name.is_empty() {
            name.push(' ');
        }
        name.push(c.to_ascii_uppercase());
    }
    name
}

/// GetStmtLabel generates a label for a statement. Go first takes a label put in the context
/// (`stmtLabelKey`), which no caller on tidb-rs sets. Unported statements (primarily
/// DML/DDL write path, plus a small set of unported non-DML statements) hit this temporary stub.
// go: GetStmtLabel L2 (no context label; an unported statement is blocked-by:D09.15)
pub fn get_stmt_label(node: &tidb_parser::ast::Stmt) -> Result<String, Error> {
    match tidb_parser::ast::get_stmt_label(node) {
        Some(label) => Ok(label.to_owned()),
        // glue: blocked-by:D09.15 (the label of an unported statement, primarily DML/DDL write path)
        None => Err(tidb_base::blocked::blocked(
            "D09.15",
            &match node {
                tidb_parser::ast::Stmt::Unported(n) => unported_stmt_name(n.kind),
                _ => "an unported statement".to_owned(),
            },
        )),
    }
}
