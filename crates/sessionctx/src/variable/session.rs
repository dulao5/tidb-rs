//! go-file: pkg/sessionctx/variable/session.go
//!
//! The part of `SessionVars` (pkg/sessionctx/variable/session.go, block D05.2) and of
//! `stmtctx.StatementContext` (D05.2) that the D05.1 validation code reads or writes.
//!
//! stand-in: D05.2 (not counted by converge: every item is `glue:`). Block D05.2 replaces
//! this file with the faithful `SessionVars` (N2 /
//! N8 §3.2); the fields here keep Go's names and meaning so the validation hooks do not
//! change when it does. Only what the validation hooks touch is here.

#![allow(non_upper_case_globals)]

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::Location;

use tidb_base::gofmt::Arg;

use super::error::{ErrNotSupportedYet, ErrUnknownSystemVar};
use super::names::{CharacterSetConnection, CollationConnection, ErrorCount, WarningCount};
use super::variable::{ScopeGlobal, ScopeSession, get_sys_var};

pub use crate::stmtctx::StatementContext;
pub use tidb_base::contextutil::{SQLWarn, WarnLevelWarning};

/// GlobalVarAccessor is the interface for accessing global scope system and status variables.
// go-part: GlobalVarAccessor (variable.go interface) L2 (read-path methods only; synchronous, like Go)
pub trait GlobalVarAccessor: Send {
    /// GetGlobalSysVar gets the global system variable value for name.
    // go-part: GlobalVarAccessor.GetGlobalSysVar (interface method)
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error>;
    /// SetGlobalSysVarOnly sets the global system variable without calling the validation
    /// function or updating aliases.
    // go-part: GlobalVarAccessor.SetGlobalSysVarOnly (interface method)
    fn set_global_sys_var_only(
        &mut self,
        name: &str,
        value: &str,
        update_local: bool,
    ) -> Result<(), Error>;
    /// GetTiDBTableValue gets a value from mysql.tidb for the key 'name'
    // go-part: GlobalVarAccessor.GetTiDBTableValue (interface method)
    fn get_tidb_table_value(&self, name: &str) -> Result<String, Error>;
    /// SetTiDBTableValue sets a value+comment for the mysql.tidb key 'name'
    // go-part: GlobalVarAccessor.SetTiDBTableValue (interface method)
    fn set_tidb_table_value(&mut self, name: &str, value: &str, comment: &str)
    -> Result<(), Error>;
    /// `domain.GetDomain(s).GetSessionCache()`: a copy of the domain's session sysvar cache,
    /// which a new session copies into its `systems` (`loadCommonGlobalVariablesIfNeeded`).
    /// The Rust session has no domain handle, so the accessor that reads the domain's sysvar
    /// cache hands it over; `None` (the default) when the accessor has no such cache, and
    /// the session then builds the map from `get_global_sys_var` (tidb-session's stand-in).
    // glue: Domain.GetSessionCache reached through the accessor (the session holds no domain, D06.5 spec §8.2)
    fn session_cache(&self) -> Option<Result<HashMap<String, String>, Error>> {
        None
    }
    /// True when global values come from a sysvar cache rebuilt without running `SetGlobal`
    /// hooks (#539). `SysVar::get_global_from_hook` then reads `ScopeGlobal` variables
    /// (`!skip_sysvar_cache()`) from `get_global_sys_var` instead of process-wide atomics
    /// that were never populated by `SetGlobal`, and cache-aware `GetGlobal` hooks (such as
    /// `tidb_slow_log_max_per_sec`) read `get_global_sys_var` directly.
    // glue: read cluster global values from SysVarCache when SetGlobal hooks are disabled (#539, #541)
    fn uses_cached_globals(&self) -> bool {
        false
    }
}

/// Shared handle to a session's [`GlobalVarAccessor`] so `Send + Sync` expression views
/// (`SessionView`) can lazily read live cluster global system variables without snapshotting
/// or locking on every statement build (N2).
// glue: N2 shared handle over GlobalVarAccessor
#[derive(Clone)]
pub struct SharedGlobalVarAccessor(Arc<parking_lot::Mutex<Box<dyn GlobalVarAccessor>>>);

impl SharedGlobalVarAccessor {
    /// Wraps a `GlobalVarAccessor` in a cloneable shared handle.
    // glue: N2 shared handle constructor
    pub fn new(inner: Box<dyn GlobalVarAccessor>) -> Self {
        Self(Arc::new(parking_lot::Mutex::new(inner)))
    }

    /// `GlobalVarAccessor::get_global_sys_var`.
    // glue: N2 shared handle delegation
    pub fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        self.0.lock().get_global_sys_var(name)
    }

    /// `GlobalVarAccessor::set_global_sys_var_only`.
    // glue: N2 shared handle delegation
    pub fn set_global_sys_var_only(
        &mut self,
        name: &str,
        value: &str,
        update_local: bool,
    ) -> Result<(), Error> {
        self.0
            .lock()
            .set_global_sys_var_only(name, value, update_local)
    }

    /// `GlobalVarAccessor::get_tidb_table_value`.
    // glue: N2 shared handle delegation
    pub fn get_tidb_table_value(&self, name: &str) -> Result<String, Error> {
        self.0.lock().get_tidb_table_value(name)
    }

    /// `GlobalVarAccessor::set_tidb_table_value`.
    // glue: N2 shared handle delegation
    pub fn set_tidb_table_value(
        &mut self,
        name: &str,
        value: &str,
        comment: &str,
    ) -> Result<(), Error> {
        self.0.lock().set_tidb_table_value(name, value, comment)
    }

    /// `GlobalVarAccessor::session_cache`.
    // glue: N2 shared handle delegation
    pub fn session_cache(&self) -> Option<Result<HashMap<String, String>, Error>> {
        self.0.lock().session_cache()
    }

    /// `GlobalVarAccessor::uses_cached_globals`.
    // glue: N2 shared handle delegation
    pub fn uses_cached_globals(&self) -> bool {
        self.0.lock().uses_cached_globals()
    }
}

impl GlobalVarAccessor for SharedGlobalVarAccessor {
    // glue: N2 shared handle delegation
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        SharedGlobalVarAccessor::get_global_sys_var(self, name)
    }

    // glue: N2 shared handle delegation
    fn set_global_sys_var_only(
        &mut self,
        name: &str,
        value: &str,
        update_local: bool,
    ) -> Result<(), Error> {
        SharedGlobalVarAccessor::set_global_sys_var_only(self, name, value, update_local)
    }

    // glue: N2 shared handle delegation
    fn get_tidb_table_value(&self, name: &str) -> Result<String, Error> {
        SharedGlobalVarAccessor::get_tidb_table_value(self, name)
    }

    // glue: N2 shared handle delegation
    fn set_tidb_table_value(
        &mut self,
        name: &str,
        value: &str,
        comment: &str,
    ) -> Result<(), Error> {
        SharedGlobalVarAccessor::set_tidb_table_value(self, name, value, comment)
    }

    // glue: N2 shared handle delegation
    fn session_cache(&self) -> Option<Result<HashMap<String, String>, Error>> {
        SharedGlobalVarAccessor::session_cache(self)
    }

    // glue: N2 shared handle delegation
    fn uses_cached_globals(&self) -> bool {
        SharedGlobalVarAccessor::uses_cached_globals(self)
    }
}

/// The fields of `SessionVars` the D05.1 validation hooks use.
// glue: stand-in: D05.2, SessionVars
pub struct SessionVars {
    /// StmtCtx holds variables for current executing statement (Go `*StatementContext`;
    /// shared, so other holders such as `ProcessInfo` keep it alive — N2). Read with
    /// [`SessionVars::stmt_ctx`], replace with [`SessionVars::set_stmt_ctx`].
    stmt_ctx: Arc<StatementContext>,
    /// The `useChunkAlloc` cell of the current statement context, which the chunk
    /// allocator's reuse hook sets: Go's hook reads `s.StmtCtx` when it fires, which may be
    /// a context installed after `SetAlloc`. Holding the cell (not the context) keeps
    /// `stmt_ctx_mut` working.
    stmt_ctx_slot: Arc<parking_lot::Mutex<Arc<std::sync::atomic::AtomicBool>>>,
    /// chunkPool Several chunks and columns are cached
    chunk_pool: Option<Arc<dyn tidb_chunk::alloc::Allocator>>,
    /// GlobalVarsAccessor is used to set and get global variables.
    pub global_vars_accessor: SharedGlobalVarAccessor,
    /// systems variables, don't modify it directly, use GetSystemVar/SetSystemVar method.
    pub(crate) systems: super::systems::Systems,
    /// The scalar fields of Go's `SessionVars` (generated, D05.2 T2), reached through
    /// `Deref` as Go code reads them on the struct itself.
    pub fields: super::session_fields::SessionVarsFields,
    /// TimeZone is the time zone of the session (`nil`: the system location).
    pub time_zone: Option<Arc<Location>>,
    /// TLSConnectionState is the TLS state of the connection (rank-0 `tidb_base::tls::TlsConnectionState`).
    pub tls_connection_state: Option<Arc<tidb_base::tls::TlsConnectionState>>,
    /// The non-scalar fields of Go's `SessionVars` that the session hooks use (D05.2 T6).
    pub state: SessionState,
    /// StartTime is the start time of the last query.
    pub start_time: tidb_base::gostd::time::Time,
    /// PrevStmt is used to store the previous executed statement in the current session
    /// (`None`: Go's nil pointer, before the first statement finishes).
    pub prev_stmt: Option<super::lazy_text::LazyStmtText>,
    /// PlannerSelectBlockAsName stores the derived-table alias (`HintTable`) for each SELECT
    /// query block offset (Go `SessionVars.PlannerSelectBlockAsName`). `None` means
    /// `PlanBuilder::init` has not initialized it yet; `Some(vec![])` is Go's empty slice
    /// `&[]ast.HintTable{}`.
    pub planner_select_block_as_name: Option<Vec<tidb_parser::ast::HintTable>>,
    /// nonPreparedPlanCacheStmts stores PlanCacheStmts for non-prepared plan cache
    /// (lazily created by `AddNonPreparedPlanCacheStmt`; values are planner objects).
    pub(crate) non_prepared_plan_cache_stmts: Option<StmtCache>,
    /// prepareStmtDedupCache caches PrepareStmtCacheEntry by SQL+context key so repeated
    /// COM_STMT_PREPARE calls for the same query can skip parse+preprocess.
    pub(crate) prepare_stmt_dedup_cache: Option<StmtCache>,
    /// SequenceState cache all sequence's latest value accessed by lastval() builtins.
    pub sequence_state: Arc<super::sequence_state::SequenceState>,
    /// LastQueryInfo keeps track the info of last query.
    pub last_query_info: crate::sessionstates::QueryInfo,
    /// LastDDLInfo keeps track the info of last DDL.
    pub last_ddl_info: crate::sessionstates::LastDDLInfo,
    /// HypoIndexes are for the Index Advisor (`None`: Go's nil map).
    pub hypo_indexes: Option<crate::sessionstates::HypoIndexes>,
    /// HypoTiFlashReplicas are for the Index Advisor (`None`: Go's nil map).
    pub hypo_tiflash_replicas: Option<crate::sessionstates::HypoTiFlashReplicas>,
    /// SQLCPUUsages records per-SQL TiDB and TiKV CPU usage (Go `SessionVars.SQLCPUUsages`).
    pub sql_cpu_usages: Arc<tidb_execdetails::ppcpuusage::SQLCPUUsages>,
    /// User is the user identity with which the session login (`SessionVars.User`).
    pub user: Option<tidb_parser::auth::UserIdentity>,
    /// ActiveRoles are active roles for current session (`SessionVars.ActiveRoles`).
    pub active_roles: Vec<tidb_parser::auth::RoleIdentity>,
    /// Persistent session-root memory tracker (`SessionVars.MemTracker`,
    /// `is_root_tracker_of_sess = true`, `label = LabelForSession`).
    pub mem_root: Arc<tidb_memory::tracker::Tracker>,
    /// Persistent session-root disk tracker (`SessionVars.DiskTracker`,
    /// `label = LabelForSession`).
    pub disk_root: Arc<tidb_memory::tracker::Tracker>,
    /// InPacketBytes records the total incoming packet bytes from clients for current session.
    pub in_packet_bytes: std::sync::atomic::AtomicU64,
    /// OutPacketBytes records the total outgoing packet bytes to clients for current session.
    pub out_packet_bytes: std::sync::atomic::AtomicU64,
    /// ConnectionInfo stores client connection metadata (Go `SessionVars.ConnectionInfo`).
    pub connection_info: Option<super::session_methods::ConnectionInfo>,
    /// Live metadata-lock snapshot shared with `ServerSessionManager::check_old_running_txn`.
    pub live_mdl: Arc<parking_lot::Mutex<crate::session_mgr::SessionMdlState>>,
    /// Tracks whether the missing-`zone` label warning for `tidb_replica_read = 'closest-replicas'`
    /// has already been logged in this session since the last switch into `closest-replicas`.
    missing_closest_zone_warned: std::sync::atomic::AtomicBool,
    /// Spare `StatementContext` parked when [`SessionVars::set_stmt_ctx`] swaps in the next
    /// statement's context, enabling Go-like ping-pong reuse (`cachedStmtCtx [2]`) guarded by
    /// `Arc::get_mut` exclusivity (#685 / I1).
    pub(super) cached_stmt_ctx: Option<Arc<StatementContext>>,
    /// Reusable `PanicOnExceed` / `LogOnExceed` actions for `mem_root` in `ResetContextOfStmt`
    /// (#685 / I1). Reset in place when `Arc::get_mut` confirms no other holder retains them.
    cached_oom_panic: Option<Arc<tidb_memory::action::PanicOnExceed>>,
    cached_oom_log: Option<Arc<tidb_memory::action::LogOnExceed>>,
    /// Per-statement cache of cluster/inspection tables keyed by lowercase table name
    /// (Go `SessionVars.InspectionTableCache`, shared with internal restricted SQL sessions
    /// during `INSPECTION_RESULT` and cleared by RAII guard on exit/cancel/panic).
    pub inspection_table_cache: Option<InspectionTableCache>,
}

/// Cached snapshot of one cluster/inspection table within a single `INSPECTION_RESULT` statement
/// (Go `variable.TableSnapshot`).
// glue: D12.15 InspectionTableCache entry
#[derive(Clone, Debug)]
pub struct InspectionTableSnapshot {
    pub rows: Vec<Vec<tidb_types::datum::Datum>>,
    pub err: Option<tidb_base::Error>,
}

/// Shared per-statement inspection table cache keyed by lowercase table name
/// (Go `SessionVars.InspectionTableCache`).
// glue: D12.15 InspectionTableCache handle
pub type InspectionTableCache =
    Arc<parking_lot::Mutex<std::collections::HashMap<String, InspectionTableSnapshot>>>;

/// The value type of the session's statement caches (Go `any`: planner objects).
pub type StmtCacheValue = Arc<dyn std::any::Any + Send + Sync>;
/// A session statement cache (`*kvcache.SimpleLRUCache`).
pub type StmtCache =
    crate::kvcache::SimpleLRUCache<super::session_methods::PlanCacheStmtKey, StmtCacheValue>;

/// The non-scalar fields of Go's `SessionVars` the session hooks read or write (D05.2 T6).
/// Go's map-typed sets (`map[kv.StoreType]struct{}`, `map[string]struct{}`) are ordered sets
/// here (M-MAPORDER: only membership is observable).
// glue: the non-scalar part of SessionVars (field names as in Go)
#[derive(Clone, Debug)]
pub struct SessionState {
    /// status stands for the session status. e.g. in transaction or not, auto commit is on or off, and so on.
    pub status: u32,
    /// TxnCtx Should be reset on transaction finished.
    pub txn_ctx: super::session_state::TransactionContext,
    /// KVVars is the variables for KV storage.
    pub kv_vars: super::session_state::KVVars,
    /// txnIsolationLevelOneShot is used to implements "set transaction isolation level ..."
    pub txn_isolation_level_one_shot: super::session_state::TxnIsolationLevelOneShot,
    /// TxnReadTS is used for staleness transaction, it provides next staleness transaction startTS.
    pub txn_read_ts: Option<super::session_state::TxnReadTS>,
    /// IsolationReadEngines is used to isolation read, tidb only read from the stores whose engine type is in the engines.
    pub isolation_read_engines: std::collections::BTreeSet<tidb_base::kv::StoreType>,
    /// AllowFallbackToTiKV indicates the engine types whose unavailability triggers fallback to TiKV.
    pub allow_fallback_to_tikv: std::collections::BTreeSet<tidb_base::kv::StoreType>,
    /// PartitionPruneMode indicates how and when to prune partitions.
    pub partition_prune_mode: String,
    /// TxnScope indicates the scope of the transactions.
    pub txn_scope: tidb_kv::txn_scope_var::TxnScopeVar,
    /// Rng stores the rand_seed1 and rand_seed2 for Rand() function
    pub rng: super::session_state::SharedField<super::session_state::MysqlRng>,
    /// StatsLoadSyncWait indicates how long to wait for stats load before timeout.
    pub stats_load_sync_wait: i64,
    /// When true, `SyncWaitStatsLoadPoint` yields to `Session`'s async compile loop via
    /// `ErrStatsLoadNeedsAsyncWait` instead of blocking the calling worker thread (`#1270`).
    pub stats_load_async_wait: bool,
    /// Items already awaited via `handle_stats_load_async_wait_retry` during the current
    /// statement's compile loop so timed-out/failed `DoChan` items are not re-requested on retry.
    pub stats_load_waited_items: Option<std::collections::HashSet<tidb_model::TableItemID>>,
    /// The bytes limit of MemTracker (`MemTracker.SetBytesLimit`).
    pub mem_tracker_bytes_limit: i64,
    /// OptimizerFixControl control some details of the optimizer behavior through the tidb_opt_fix_control variable.
    pub optimizer_fix_control: HashMap<u64, String>,
    /// runtimeFilterTypes the types of runtime filter.
    pub runtime_filter_types: Vec<super::session_state::RuntimeFilterType>,
    /// AnalyzeSkipColumnTypes indicates the column types whose statistics would not be collected when executing the ANALYZE command.
    ///
    /// Performance deviation: shared (`Arc`) and replaced as a whole by its SET hook, the only
    /// writer. The router's statement checkpoint copies this state for every statement, and
    /// the set's six strings were most of that copy's allocations
    /// (specs/VS1-vertical-slice/perf-point-select.md §4).
    pub analyze_skip_column_types: Arc<std::collections::BTreeSet<String>>,
    /// SlowLogRules holds the slow log rules of the session.
    pub slow_log_rules: super::session_state::SessionSlowLogRules,
    /// RowEncoder is reused in session for encode row data (`RowEncoder.Enable`).
    pub row_encoder_enable: bool,
    /// SnapshotInfoschema is used with SnapshotTS (`pkg/sessionctx/variable/session.go`).
    pub snapshot_infoschema: Option<super::session_state::TxnInfoSchema>,
    /// UserVars is used to provide user variable operations.
    pub user_vars: Arc<super::uservars::UserVars>,
    /// PlanCacheParams is used to provide parameters for plan cache.
    pub plan_cache_params:
        super::session_state::SharedField<super::plan_cache_params::PlanCacheParamList>,
    /// PreparedStmts stores prepared statement (Go `map[uint32]any`; the planner's
    /// `PlanCacheStmt`).
    pub prepared_stmts: HashMap<u32, Arc<dyn std::any::Any + Send + Sync>>,
    /// PreparedStmtNameToID maps a prepared statement name to its ID.
    pub prepared_stmt_name_to_id: HashMap<String, u32>,
    /// Transient prepared-statement encoding result populated by
    /// `TiDBContext::encode_session_states` before executing `SHOW SESSION_STATES` (`D03.1`).
    pub server_encoded_prepared_stmts:
        Option<Result<HashMap<u32, crate::sessionstates::PreparedStmtInfo>, tidb_base::Error>>,
    /// PlanID is the unique id of logical and physical plan.
    pub plan_id: super::session_state::AtomicI32Field,
    /// PlanColumnID is the unique id for column when building plan.
    pub plan_column_id: super::session_state::AtomicI64Field,
    /// MapScalarSubQ maps the scalar sub queries from its ID to its struct.
    pub map_scalar_sub_q: Vec<Arc<dyn std::any::Any + Send + Sync>>,
    /// MapHashCode2UniqueID4ExtendedCol maps the hash code of an extended column expression
    /// to its allocated unique ID (Go `MapHashCode2UniqueID4ExtendedCol map[string]int`).
    pub map_hash_code_to_unique_id_4_extended_col: HashMap<Vec<u8>, isize>,
    /// PlanReplayerFinishedTaskKey used to record the finished plan replayer task key in order not to record the
    /// duplicate task in plan replayer continues capture
    pub plan_replayer_finished_task_key:
        Option<std::collections::HashSet<super::session_state::PlanReplayerTaskKey>>,
    /// RetryInfo saves retry information.
    pub retry_info: super::session_state::RetryInfo,
    /// Session-scoped SQL binding handle (`D13.2` Slice 2, Decision 2A).
    pub session_binding_handle: Option<Arc<dyn crate::session_binding::SessionBindingStore>>,
    /// Transient prefetched `cluster_statements_summary` rows keyed by `plan_digest` for
    /// `CREATE [GLOBAL|SESSION] BINDING FROM HISTORY` (`D13.2` Slice 6).
    pub prefetched_history_bindings:
        Option<HashMap<String, Option<crate::session_binding::HistoryBindableStmt>>>,
    /// Transient async-prefetched start timestamp (or validation error) for synchronous
    /// `PlanBuilder::build_simple` on `START TRANSACTION ... AS OF` / `BEGIN` under
    /// `tidb_enable_external_ts_read` (`D05.4` SR4/SR5).
    pub prefetched_begin_stale_ts: Option<Result<u64, tidb_base::Error>>,
}

impl Default for SessionState {
    // go-part: NewSessionVars L2 (the non-scalar fields; the store engines come from config.IsolationRead.Engines)
    fn default() -> Self {
        use tidb_base::kv::{TiDB, TiFlash, TiKV};
        let mut isolation_read_engines = std::collections::BTreeSet::new();
        for engine in tidb_base::config::get_global_config()
            .isolation_read
            .engines
            .iter()
            .flatten()
        {
            if engine == TiFlash.name() {
                isolation_read_engines.insert(TiFlash);
            } else if engine == TiKV.name() {
                isolation_read_engines.insert(TiKV);
            } else if engine == TiDB.name() {
                isolation_read_engines.insert(TiDB);
            }
        }
        let txn_scope =
            if !super::tidb_vars::EnableLocalTxn.load(std::sync::atomic::Ordering::SeqCst) {
                tidb_kv::txn_scope_var::new_global_txn_scope_var()
            } else {
                tidb_kv::txn_scope_var::new_default_txn_scope_var()
            };
        SessionState {
            status: u32::from(tidb_base::mysql::ServerStatusAutocommit),
            txn_ctx: Default::default(),
            kv_vars: Default::default(),
            txn_isolation_level_one_shot: Default::default(),
            txn_read_ts: None,
            isolation_read_engines,
            allow_fallback_to_tikv: Default::default(),
            partition_prune_mode: super::tidb_defs::DefTiDBPartitionPruneMode.to_owned(),
            txn_scope,
            rng: super::session_state::SharedField::new(
                super::session_state::MysqlRng::new_with_time(),
            ),
            stats_load_sync_wait: super::tidb_vars::StatsLoadSyncWait
                .load(std::sync::atomic::Ordering::SeqCst),
            stats_load_async_wait: false,
            stats_load_waited_items: None,
            mem_tracker_bytes_limit: super::tidb_vars::DefTiDBMemQuotaQuery,
            optimizer_fix_control: HashMap::new(),
            runtime_filter_types: Vec::new(),
            analyze_skip_column_types: Default::default(),
            slow_log_rules: Default::default(),
            row_encoder_enable: false,
            snapshot_infoschema: None,
            user_vars: super::uservars::new_user_vars(),
            plan_cache_params: super::session_state::SharedField::new(
                super::plan_cache_params::new_plan_cache_param_list(),
            ),
            prepared_stmts: HashMap::new(),
            prepared_stmt_name_to_id: HashMap::new(),
            server_encoded_prepared_stmts: None,
            plan_id: Default::default(),
            plan_column_id: Default::default(),
            map_scalar_sub_q: Vec::new(),
            map_hash_code_to_unique_id_4_extended_col: HashMap::new(),
            plan_replayer_finished_task_key: None,
            retry_info: Default::default(),
            session_binding_handle: None,
            prefetched_history_bindings: None,
            prefetched_begin_stale_ts: None,
        }
    }
}

impl SessionState {
    /// A copy for the statement checkpoint (VS1 plan §4.6): a `clone`, with the user variables
    /// copied too (the clone shares their table).
    // glue: VS1 plan §4.6
    pub fn checkpoint_copy(&self) -> SessionState {
        let mut c = self.clone();
        c.user_vars = Arc::new(self.user_vars.deep_copy());
        c
    }

    /// Restores `saved` (a [`SessionState::checkpoint_copy`]) while keeping this state's shared
    /// cells (`PlanCacheParams`, `PlanColumnID`, `Rng`, `UserVars`): their values are written
    /// back into the cells, so the session's expression contexts that hold them see the
    /// restored values (D05.3 spec §8.1).
    // glue: VS1 plan §4.6
    pub fn restore_keeping_shared_cells(&mut self, mut saved: SessionState) {
        *self.plan_cache_params.lock() = saved.plan_cache_params.lock().clone();
        self.plan_column_id.0.store(
            saved
                .plan_column_id
                .0
                .load(std::sync::atomic::Ordering::SeqCst),
            std::sync::atomic::Ordering::SeqCst,
        );
        *self.rng.lock() = saved.rng.lock().clone();
        self.user_vars.copy_from(&saved.user_vars);
        std::mem::swap(&mut saved.plan_cache_params, &mut self.plan_cache_params);
        std::mem::swap(&mut saved.plan_column_id, &mut self.plan_column_id);
        std::mem::swap(&mut saved.rng, &mut self.rng);
        std::mem::swap(&mut saved.user_vars, &mut self.user_vars);
        *self = saved;
    }
}

impl std::ops::Deref for SessionVars {
    type Target = super::session_fields::SessionVarsFields;
    // glue: Go reads the scalar fields on SessionVars itself
    fn deref(&self) -> &Self::Target {
        &self.fields
    }
}

impl std::ops::DerefMut for SessionVars {
    // glue: Go writes the scalar fields on SessionVars itself
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.fields
    }
}

impl SessionVars {
    /// StmtCtx holds variables for current executing statement.
    // glue: accessor of the StmtCtx field (Go reads s.StmtCtx)
    pub fn stmt_ctx(&self) -> &StatementContext {
        &self.stmt_ctx
    }

    /// The shared handle of the current statement context (Go copies the pointer).
    // glue: accessor of the StmtCtx field
    pub fn stmt_ctx_arc(&self) -> Arc<StatementContext> {
        Arc::clone(&self.stmt_ctx)
    }

    /// Installs the statement context (Go `vars.StmtCtx = sc`), parking the displaced context
    /// in the spare reuse slot when it is distinct from `sc` (#685 / I1).
    // glue: assignment of the StmtCtx field
    pub fn set_stmt_ctx(&mut self, sc: Arc<StatementContext>) {
        *self.stmt_ctx_slot.lock() = sc.use_chunk_alloc_cell();
        let prev = std::mem::replace(&mut self.stmt_ctx, sc);
        if !Arc::ptr_eq(&prev, &self.stmt_ctx) {
            self.cached_stmt_ctx = Some(prev);
        }
    }

    /// Returns a reset `PanicOnExceed` action for `mem_root`, reusing the session's cached
    /// `Arc` in place when unshared (`Arc::get_mut`) (#685 / I1).
    // glue: reusable mem_root PanicOnExceed action for ResetContextOfStmt
    pub fn reuse_oom_panic(
        &mut self,
        killer: Option<Arc<tidb_memory::sqlkiller::SqlKiller>>,
        conn_id: u64,
        log_hook: Option<tidb_memory::action::LogHook>,
    ) -> Arc<tidb_memory::action::PanicOnExceed> {
        let action = match &mut self.cached_oom_panic {
            Some(cached) => {
                if let Some(inner) = Arc::get_mut(cached) {
                    inner.reset(killer, conn_id);
                    Arc::clone(cached)
                } else {
                    let fresh = tidb_memory::action::PanicOnExceed::new(killer, conn_id);
                    *cached = Arc::clone(&fresh);
                    fresh
                }
            }
            None => {
                let fresh = tidb_memory::action::PanicOnExceed::new(killer, conn_id);
                self.cached_oom_panic = Some(Arc::clone(&fresh));
                fresh
            }
        };
        action.set_log_hook(log_hook);
        action
    }

    /// Returns a reset `LogOnExceed` action for `mem_root`, reusing the session's cached
    /// `Arc` in place when unshared (`Arc::get_mut`) (#685 / I1).
    // glue: reusable mem_root LogOnExceed action for ResetContextOfStmt
    pub fn reuse_oom_log(
        &mut self,
        conn_id: u64,
        log_hook: Option<tidb_memory::action::LogHook>,
    ) -> Arc<tidb_memory::action::LogOnExceed> {
        let action = match &mut self.cached_oom_log {
            Some(cached) => {
                if let Some(inner) = Arc::get_mut(cached) {
                    inner.reset(conn_id);
                    Arc::clone(cached)
                } else {
                    let fresh = tidb_memory::action::LogOnExceed::new(conn_id);
                    *cached = Arc::clone(&fresh);
                    fresh
                }
            }
            None => {
                let fresh = tidb_memory::action::LogOnExceed::new(conn_id);
                self.cached_oom_log = Some(Arc::clone(&fresh));
                fresh
            }
        };
        action.set_log_hook(log_hook);
        action
    }

    /// Mutable access to the statement context's plain fields, for the session thread while
    /// nothing else holds the context (Go writes the fields through the pointer).
    ///
    /// Panics if the context is shared: fields written while the statement runs are atomic
    /// (`set_last_insert_id`, `set_use_chunk_alloc`, the warnings) and go through
    /// [`SessionVars::stmt_ctx`].
    // glue: field writes through s.StmtCtx (N2: the session owns the context until it shares it)
    pub fn stmt_ctx_mut(&mut self) -> &mut StatementContext {
        Arc::get_mut(&mut self.stmt_ctx)
            .expect("statement context is shared; write atomic fields through stmt_ctx()")
    }

    /// [`Self::stmt_ctx_mut`] when nothing else holds the context, `None` while it is shared
    /// (an open record set's executors hold it).
    // glue: field writes through s.StmtCtx that may run while a record set is open
    pub fn try_stmt_ctx_mut(&mut self) -> Option<&mut StatementContext> {
        Arc::get_mut(&mut self.stmt_ctx)
    }

    // glue: field access for session_methods.rs (chunkPool, cachedStmtCtx)
    pub(super) fn chunk_pool(&self) -> Option<&Arc<dyn tidb_chunk::alloc::Allocator>> {
        self.chunk_pool.as_ref()
    }

    // glue: field access for session_methods.rs
    pub(super) fn set_chunk_pool(&mut self, p: Option<Arc<dyn tidb_chunk::alloc::Allocator>>) {
        self.chunk_pool = p;
    }

    // glue: field access for session_methods.rs
    pub(super) fn has_chunk_pool(&self) -> bool {
        self.chunk_pool.is_some()
    }

    // glue: field access for session_methods.rs
    pub(super) fn stmt_ctx_slot(
        &self,
    ) -> Arc<parking_lot::Mutex<Arc<std::sync::atomic::AtomicBool>>> {
        Arc::clone(&self.stmt_ctx_slot)
    }
}

impl SessionVars {
    /// A session with Go's `NewSessionVars` defaults for the fields above.
    // glue: stand-in: D05.2, NewSessionVars
    pub fn new(global_vars_accessor: Box<dyn GlobalVarAccessor>) -> SessionVars {
        let stmt_ctx = Arc::new(crate::stmtctx::new_stmt_ctx());
        let mem_root = tidb_memory::tracker::new_tracker(
            tidb_memory::tracker::LabelForSession,
            super::tidb_vars::DefTiDBMemQuotaQuery,
        );
        mem_root
            .is_root_tracker_of_sess
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let disk_root =
            tidb_memory::tracker::new_tracker(tidb_memory::tracker::LabelForSession, -1);
        // Go `pkg/sessionctx/variable/session.go:2270`: initialize from global config so
        // `--log-slow-query` / `log.slow-query-file` propagates to every SQL & Coprocessor session.
        let fields = super::session_fields::SessionVarsFields {
            slow_query_file: tidb_base::config::get_global_config()
                .log
                .slow_query_file
                .clone(),
            ..Default::default()
        };
        SessionVars {
            stmt_ctx_slot: Arc::new(parking_lot::Mutex::new(stmt_ctx.use_chunk_alloc_cell())),
            stmt_ctx,
            chunk_pool: None,
            global_vars_accessor: SharedGlobalVarAccessor::new(global_vars_accessor),
            systems: super::systems::Systems::from([
                // charset.GetDefaultCharsetAndCollate()
                (CharacterSetConnection.to_owned(), "utf8mb4".to_owned()),
                (CollationConnection.to_owned(), "utf8mb4_bin".to_owned()),
            ]),
            fields,
            time_zone: None,
            tls_connection_state: None,
            state: SessionState::default(),
            start_time: tidb_base::gostd::time::Time::zero(),
            prev_stmt: None,
            planner_select_block_as_name: None,
            non_prepared_plan_cache_stmts: None,
            prepare_stmt_dedup_cache: None,
            sequence_state: Arc::new(super::sequence_state::SequenceState::new()),
            last_query_info: Default::default(),
            last_ddl_info: Default::default(),
            hypo_indexes: None,
            hypo_tiflash_replicas: None,
            sql_cpu_usages: Arc::new(tidb_execdetails::ppcpuusage::SQLCPUUsages::default()),
            user: None,
            active_roles: Vec::new(),
            mem_root,
            disk_root,
            in_packet_bytes: std::sync::atomic::AtomicU64::new(0),
            out_packet_bytes: std::sync::atomic::AtomicU64::new(0),
            connection_info: None,
            live_mdl: Arc::new(parking_lot::Mutex::new(
                crate::session_mgr::SessionMdlState::default(),
            )),
            missing_closest_zone_warned: std::sync::atomic::AtomicBool::new(false),
            cached_stmt_ctx: None,
            cached_oom_panic: None,
            cached_oom_log: None,
            inspection_table_cache: None,
        }
    }

    /// Marks the missing-`zone` label warning as emitted for the current session's
    /// `closest-replicas` configuration, returning `true` only on the first call since session
    /// start or the last switch away from `closest-replicas`.
    // glue: deduplicates missing-zone warning across repeated queries in a session
    pub fn take_missing_closest_zone_warn(&self) -> bool {
        !self
            .missing_closest_zone_warned
            .swap(true, std::sync::atomic::Ordering::AcqRel)
    }

    /// Re-arms the missing-`zone` label warning when a session switches out of `closest-replicas`.
    // glue: resets missing-zone warning gate on mode switch
    pub fn reset_missing_closest_zone_warn(&self) {
        self.missing_closest_zone_warned
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Returns a cloned handle to the live metadata-lock snapshot shared with `SessionManager`.
    // glue: live MDL slot accessor for ConnControl binding
    pub fn live_mdl_slot(&self) -> Arc<parking_lot::Mutex<crate::session_mgr::SessionMdlState>> {
        Arc::clone(&self.live_mdl)
    }

    /// Synchronizes the current `txn_ctx` and `in_restricted_sql` fields into `live_mdl`.
    // glue: updates lock-free-readable MDL snapshot for background CheckOldRunningTxn
    pub fn sync_live_mdl(&self) {
        let mut slot = self.live_mdl.lock();
        slot.in_restricted_sql = self.in_restricted_sql;
        slot.start_ts = self.state.txn_ctx.start_ts;
        slot.create_time = self.state.txn_ctx.create_time;
        slot.related_table_for_mdl
            .clone_from(&self.state.txn_ctx.related_table_for_mdl);
    }

    /// Cleans up `state.txn_ctx` and refreshes `live_mdl`.
    // glue: TransactionContext::cleanup + live MDL synchronization
    pub fn cleanup_txn_ctx(&mut self) {
        self.state.txn_ctx.cleanup();
        self.sync_live_mdl();
    }

    /// GetSessionOrGlobalSystemVar gets a system variable.
    /// If it is a session only variable, use the default value defined in code.
    /// Returns error if there is no such variable.
    // go: SessionVars.GetSessionOrGlobalSystemVar L2 (no context argument)
    pub fn get_session_or_global_system_var(&mut self, name: &str) -> Result<String, Error> {
        let Some(sv) = get_sys_var(name) else {
            return Err(
                ErrUnknownSystemVar.gen_with_stack_by_args(vec![Arg::from(name.to_owned())])
            );
        };
        if sv.has_none_scope() {
            return Ok(sv.value.clone());
        }
        if sv.has_session_scope() {
            // Populate the value to s.systems if it is not there already.
            // in future should be already loaded on session init
            if sv.get_session.is_some() {
                // shortcut to the getter, we won't use the value
                return sv.get_session_from_hook(self);
            }
            if !self.systems.contains_key(sv.name) {
                if sv.has_global_scope() {
                    if let Ok(val) = self.global_vars_accessor.get_global_sys_var(sv.name) {
                        self.systems.insert(sv.name.to_owned(), val);
                    }
                } else {
                    self.systems.insert(sv.name.to_owned(), sv.value.clone()); // no global scope, use default
                }
            }
            return sv.get_session_from_hook(self);
        }
        sv.get_global_from_hook(self)
    }

    /// GetSessionStatesSystemVar gets the session variable value for session states.
    /// It's only used for encoding session states when migrating a session.
    /// The returned boolean indicates whether to keep this value in the session states.
    // go: SessionVars.GetSessionStatesSystemVar L1
    pub fn get_session_states_system_var(&mut self, name: &str) -> Result<(String, bool), Error> {
        let Some(sv) = get_sys_var(name) else {
            return Err(
                ErrUnknownSystemVar.gen_with_stack_by_args(vec![Arg::from(name.to_owned())])
            );
        };
        // Call GetStateValue first if it exists. Otherwise, call GetSession.
        if let Some(get_state_value) = sv.get_state_value {
            return get_state_value(self);
        }
        if sv.get_session.is_some() {
            let val = sv.get_session_from_hook(self)?;
            return Ok((val, true));
        }
        // Only get the cached value. No need to check the global or default value.
        if let Some(val) = self.systems.get(sv.name) {
            return Ok((val.clone(), true));
        }
        Ok((String::new(), false))
    }

    /// GetGlobalSystemVar gets a global system variable.
    // go: SessionVars.GetGlobalSystemVar L2 (no context argument)
    pub fn get_global_system_var(&mut self, name: &str) -> Result<String, Error> {
        let Some(sv) = get_sys_var(name) else {
            return Err(
                ErrUnknownSystemVar.gen_with_stack_by_args(vec![Arg::from(name.to_owned())])
            );
        };
        sv.get_global_from_hook(self)
    }

    /// Whether noop variables are enabled: reads `tidb_enable_noop_variables` from the cluster
    /// sysvar cache when `SetGlobal` hooks are not executed (#539), otherwise reads the
    /// process-wide atomic directly as Go does.
    // glue: reads tidb_enable_noop_variables from SysVarCache when SetGlobal hooks are disabled (#539, #541)
    pub fn is_noop_variables_enabled(&mut self) -> bool {
        if self.global_vars_accessor.uses_cached_globals()
            && let Ok(v) = self.get_global_system_var("tidb_enable_noop_variables")
        {
            return super::varsutil::tidb_opt_on(&v);
        }
        super::tidb_vars::EnableNoopVariables.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// SetSystemVar sets the value of a system variable for session scope.
    /// Values are automatically normalized (i.e. oN / on / 1 => ON)
    /// and the validation function is run. To set with less validation, see
    /// SetSystemVarWithRelaxedValidation.
    // go: SessionVars.SetSystemVar L1
    pub fn set_system_var(&mut self, name: &str, val: &str) -> Result<(), Error> {
        let Some(sv) = get_sys_var(name) else {
            return Err(
                ErrUnknownSystemVar.gen_with_stack_by_args(vec![Arg::from(name.to_owned())])
            );
        };
        let (val, err) = sv.validate(self, val, ScopeSession);
        err?;
        sv.set_session_from_hook(self, &val)
    }

    /// SetSystemVarWithOldValAsRet is wrapper of SetSystemVar. Return the old value for later use.
    // go: SessionVars.SetSystemVarWithOldValAsRet L1
    pub fn set_system_var_with_old_val_as_ret(
        &mut self,
        name: &str,
        val: &str,
    ) -> (String, Result<(), Error>) {
        let Some(sv) = get_sys_var(name) else {
            return (
                String::new(),
                Err(ErrUnknownSystemVar.gen_with_stack_by_args(vec![Arg::from(name.to_owned())])),
            );
        };
        let (val, err) = sv.validate(self, val, ScopeSession);
        if let Err(e) = err {
            return (String::new(), Err(e));
        }
        // The map s.systems[sv.Name] is lazy initialized. If we directly read it, we might read empty result.
        // Since this code path is not a hot path, we directly call GetSessionOrGlobalSystemVar to get the value safely.
        let old_v = match self.get_session_or_global_system_var(sv.name) {
            Ok(v) => v,
            Err(e) => return (String::new(), Err(e)),
        };
        let err = sv.set_session_from_hook(self, &val);
        (old_v, err)
    }

    /// SetSystemVarWithoutValidation sets the value of a system variable for session scope.
    /// Deprecated: Values are NOT normalized or Validated.
    // go: SessionVars.SetSystemVarWithoutValidation L1
    pub fn set_system_var_without_validation(
        &mut self,
        name: &str,
        val: &str,
    ) -> Result<(), Error> {
        let Some(sv) = get_sys_var(name) else {
            return Err(
                ErrUnknownSystemVar.gen_with_stack_by_args(vec![Arg::from(name.to_owned())])
            );
        };
        sv.set_session_from_hook(self, val)
    }

    /// SetSystemVarWithRelaxedValidation sets the value of a system variable for session scope.
    /// Validation functions are called, but scope validation is skipped.
    /// Errors are not expected to be returned because this could cause upgrade issues.
    // go: SessionVars.SetSystemVarWithRelaxedValidation L1
    pub fn set_system_var_with_relaxed_validation(
        &mut self,
        name: &str,
        val: &str,
    ) -> Result<(), Error> {
        let Some(sv) = get_sys_var(name) else {
            return Err(
                ErrUnknownSystemVar.gen_with_stack_by_args(vec![Arg::from(name.to_owned())])
            );
        };
        let val = sv.validate_with_relaxed_validation(self, val, ScopeSession);
        sv.set_session_from_hook(self, &val)
    }

    /// `SET GLOBAL` in the read-only phase (owner issue #58, option (a); session.go
    /// `session.SetGlobalSysVar`): the value is validated as in Go; INSTANCE-scope variables
    /// run their SetGlobal hook (Go returns before persisting them too); any other variable
    /// would be persisted to mysql.global_variables by Go, which tidb-rs does not write:
    /// it returns "not supported".
    // glue: session.SetGlobalSysVar (block D05.3) restricted to the read-only phase
    pub fn set_global_sys_var(&mut self, name: &str, value: &str) -> Result<(), Error> {
        let Some(sv) = get_sys_var(name) else {
            return Err(
                ErrUnknownSystemVar.gen_with_stack_by_args(vec![Arg::from(name.to_owned())])
            );
        };
        let (value, err) = sv.validate(self, value, ScopeGlobal);
        err?;
        if sv.has_instance_scope() {
            return sv.set_global_from_hook(self, &value, false);
        }
        Err(ErrNotSupportedYet.gen_with_stack_by_args(vec![Arg::from(
            "SET GLOBAL on tidb-rs; run it on Go TiDB".to_owned(),
        )]))
    }

    /// GetSystemVar gets the string value of a system variable.
    // go: SessionVars.GetSystemVar L1
    pub fn get_system_var(&self, name: &str) -> (String, bool) {
        if name == WarningCount {
            return (self.sys_warning_count.to_string(), true);
        } else if name == ErrorCount {
            return (self.sys_error_count.to_string(), true);
        }
        match self.systems.get(name) {
            Some(v) => (v.clone(), true),
            None => (String::new(), false),
        }
    }

    /// Zero-allocation borrow of a string system variable from `self.systems` (does not cover
    /// dynamic `warning_count` / `error_count`).
    // glue: zero-alloc borrow counterpart to SessionVars.GetSystemVar for SessionView hot path
    pub fn get_system_var_ref(&self, name: &str) -> Option<&str> {
        self.systems.get(name).map(String::as_str)
    }

    /// The session values (`systems`), for inspection by tests and SHOW (Go reads the map
    /// directly inside the package).
    // glue: read access to SessionVars.systems
    pub fn systems(&self) -> &super::systems::Systems {
        &self.systems
    }

    /// Sets a session value without validation or hooks (test setup; Go's
    /// `SetSystemVarWithoutValidation` also runs the SetSession hook, block D05.2).
    // glue: stand-in: D05.2 (systems map only)
    pub fn set_system_var_for_test(&mut self, name: &str, value: &str) {
        // SetSessionFromHook writes systems[name] and systems[alias] for every alias.
        self.systems.insert(name.to_owned(), value.to_owned());
        if let Some(sv) = super::variable::get_sys_var(name) {
            for alias in sv.aliases {
                self.systems.insert((*alias).to_owned(), value.to_owned());
            }
        }
    }

    /// Sets allowMPPExecution (Go: the SetSession hook of tidb_allow_mpp).
    // glue: stand-in: D05.2 —
    pub fn set_allow_mpp_execution(&mut self, on: bool) {
        self.allow_mpp_execution = on;
    }

    /// SetStatusFlag sets the session server status variable.
    /// If on is true sets the flag in session status,
    /// otherwise removes the flag.
    // The session owns its status, so no CAS loop is needed.
    // go: SessionVars.SetStatusFlag L1
    pub fn set_status_flag(&mut self, flag: u16, on: bool) {
        if on {
            self.state.status |= u32::from(flag);
        } else {
            self.state.status &= !u32::from(flag);
        }
    }

    /// HasStatusFlag gets the session server status variable, returns true if it is on.
    // go: SessionVars.HasStatusFlag L1
    pub fn has_status_flag(&self, flag: u16) -> bool {
        self.state.status & u32::from(flag) > 0
    }

    /// Status returns the server status.
    // go: SessionVars.Status L1
    pub fn status(&self) -> u16 {
        self.state.status as u16
    }

    /// SetInTxn sets whether the session is in transaction.
    /// It also updates the IsExplicit flag in TxnCtx if val is true.
    // go: SessionVars.SetInTxn L1
    pub fn set_in_txn(&mut self, val: bool) {
        self.set_status_flag(tidb_base::mysql::ServerStatusInTrans, val);
        if val {
            self.state.txn_ctx.is_explicit = val;
        }
    }

    /// InTxn returns if the session is in transaction.
    // go: SessionVars.InTxn L1
    pub fn in_txn(&self) -> bool {
        self.has_status_flag(tidb_base::mysql::ServerStatusInTrans)
    }

    /// IsAutocommit returns if the session is set to autocommit.
    // go: SessionVars.IsAutocommit L1
    pub fn is_autocommit(&self) -> bool {
        self.has_status_flag(tidb_base::mysql::ServerStatusAutocommit)
    }

    /// SetReplicaRead set SessionVars.replicaRead.
    // go: SessionVars.SetReplicaRead L1
    pub fn set_replica_read(&mut self, val: tidb_kv::option::ReplicaReadType) {
        self.replica_read = val.0;
    }

    /// ChooseMppVersion indicates the mpp-version used to build mpp plan, if mpp-version is unspecified, use the latest version.
    // go: SessionVars.ChooseMppVersion L1
    pub fn choose_mpp_version(&self) -> i64 {
        if self.mpp_version == tidb_kv::mpp::MppVersionUnspecified.0 {
            return tidb_kv::mpp::get_newest_mpp_version().0;
        }
        self.mpp_version
    }

    /// Location gets the time zone of the session.
    // go: SessionVars.Location L2 (timeutil.SystemLocation: the process local zone, gostd time::local)
    pub fn location(&self) -> Arc<Location> {
        match &self.time_zone {
            Some(l) => l.clone(),
            None => tidb_base::gostd::time::local(),
        }
    }
}

/// Whitelisted read-only global system variables synced into process-wide atomics during
/// `SysVarSync::rebuild` and startup initialization without running write/DDL/PD hooks:
/// the memory/OOM/log atomics, `tidb_generate_binary_plan`, whose hook only stores
/// `GenerateBinaryPlan` (read by the statements summary's `BINARY_PLAN` and the slow log),
/// the slow log rules and rate limit, whose hooks only store `GlobalSlowLogRules` and
/// `GlobalSlowLogRateLimiter` (read by the slow log), `max_prepared_stmt_count`, whose
/// hook only stores `MaxPreparedStmtCountValue` (instance-wide prepared-statement cap, #964),
/// `tidb_table_cache_lease`, whose hook only stores `TableCacheLease` (D06.4 part 2),
/// the 6 dynamic statements-summary global variables (whose hooks only update the in-memory
/// `stmt_summary::*` atomics and LRU map), and the 3 TopSQL tuning/sampling global variables
/// (`tidb_top_sql_max_time_series_count`, `tidb_top_sql_max_meta_count`, and
/// `tidb_top_sql_sample_rate`), `tidb_simplified_metrics` (whose hook toggles the ported
/// `unusedMetricsByGrafana` collectors in the default Prometheus registry), and
/// `tidb_schema_cache_size` (whose hook updates `SchemaCacheSize`, `SchemaCacheSizeOriginText`,
/// and the local read-only `InfoCache` SIEVE capacity without writing TiKV meta), and
/// `tidb_store_limit` (whose hook updates `hook_state::StoreLimit` and fans out via
/// `hook_state::SetStoreLimit` to every live `client-rust` `TransactionClient`).
/// `tidb_enable_top_sql` is intentionally excluded because Go `sysvar.go:1056` has no `SetGlobal`
/// hook for it: `TopSQLEnable` is controlled solely by `DefaultDataSinkRegisterer`
/// (`datasink.go:88/104`) as subscribers register/deregister.
pub const READONLY_MEMORY_GLOBAL_SYSVARS: [&str; 40] = [
    super::names::TiDBServerMemoryLimit,
    super::names::TiDBServerMemoryLimitSessMinSize,
    "tidb_mem_oom_action",
    "tidb_enable_tmp_storage_on_oom",
    "tidb_query_log_max_len",
    "tidb_generate_binary_plan",
    "tidb_slow_log_rules",
    "tidb_slow_log_max_per_sec",
    "max_prepared_stmt_count",
    "tidb_table_cache_lease",
    "tidb_enable_stmt_summary",
    "tidb_stmt_summary_internal_query",
    "tidb_stmt_summary_refresh_interval",
    "tidb_stmt_summary_history_size",
    "tidb_stmt_summary_max_stmt_count",
    "tidb_stmt_summary_max_sql_length",
    "tidb_top_sql_max_time_series_count",
    "tidb_top_sql_max_meta_count",
    super::variable::TiDBTopSQLSampleRate,
    // Read-path / SHOW VARIABLES pure-atomic ScopeGlobal sysvars (D06.5 S2 B2).
    "tidb_enable_noop_variables",
    "tidb_enable_instance_plan_cache",
    "tidb_prepared_plan_cache_memory_guard_ratio",
    "tidb_instance_plan_cache_reserved_percentage",
    "tidb_instance_plan_cache_max_size",
    "tidb_ignore_inlist_plan_digest",
    "tidb_stats_load_pseudo_timeout",
    "tidb_stats_load_sync_wait",
    "tidb_mem_quota_binding_cache",
    "tidb_schema_version_cache_limit",
    "tidb_max_delta_schema_count",
    "max_user_connections",
    "performance_schema_session_connect_attrs_size",
    "tidb_enable_local_txn",
    "tidb_redact_log",
    // Memory alarm config atomics (no alarm watchdog goroutine runs in tidb-rs yet; keeping
    // the atomics synced ensures SHOW/SELECT and any future alarm hook see cluster values).
    "tidb_memory_usage_alarm_ratio",
    "tidb_memory_usage_alarm_keep_record_num",
    // Resource control strict mode (pure atomic, D15.2 S1).
    "tidb_resource_control_strict_mode",
    // Simplified metrics mode toggle (D14.1, Go sysvar.go:L2785).
    "tidb_simplified_metrics",
    // InfoSchema v2 SIEVE table cache capacity (local InfoCache only; never writes TiKV meta).
    super::names::TiDBSchemaCacheSize,
    // Per-store in-flight request limit (local client-rust StoreLimiter fan-out, #1602).
    "tidb_store_limit",
];

pub(super) struct DefaultOnlyGlobalAccessor;

impl GlobalVarAccessor for DefaultOnlyGlobalAccessor {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        get_sys_var(name).map(|sv| sv.value.clone()).ok_or_else(|| {
            ErrUnknownSystemVar.gen_with_stack_by_args(vec![Arg::from(name.to_owned())])
        })
    }

    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }

    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Err(tidb_base::errors::new("empty result"))
    }

    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

/// Synchronizes the whitelisted read-only global atomics from `lookup`
/// (matching Go `pkg/domain/sysvar_cache.go:141-146`: relaxed validation followed by
/// `SetGlobal`, logging an ERROR and preserving the previous atomic value on error).
///
/// Only runs the pure atomic-updating `SetGlobal` hooks for [`READONLY_MEMORY_GLOBAL_SYSVARS`];
/// never runs write/DDL/PD hooks. Variables in [`super::variable::TIDB_RS_DEFAULT_OVERRIDES`]
/// (e.g. `tidb_enable_instance_plan_cache`, R14 / plan-cache exception A3) are skipped so
/// cluster-stored Go defaults cannot overwrite tidb-rs's intentional defaults.
// go-part: pkg/domain/sysvar_cache.go rebuildSysVarCache (read-only process-wide whitelist)
pub fn sync_readonly_memory_globals(lookup: impl Fn(&str) -> Option<String>) {
    let mut scratch = SessionVars::new(Box::new(DefaultOnlyGlobalAccessor));
    for name in READONLY_MEMORY_GLOBAL_SYSVARS {
        if super::variable::TIDB_RS_DEFAULT_OVERRIDES
            .iter()
            .any(|(override_name, _)| *override_name == name)
        {
            continue;
        }
        let Some(sv) = get_sys_var(name) else {
            continue;
        };
        let raw = lookup(name).unwrap_or_else(|| sv.value.clone());
        let val = sv.validate_with_relaxed_validation(&mut scratch, &raw, ScopeGlobal);
        if let Err(err) = sv.set_global_from_hook(&mut scratch, &val, false) {
            let msg = format!("load global variable {} error", sv.name);
            tidb_base::log_error!(msg.as_str(), "error" => &err);
        }
    }
    // `tidb_enable_resource_control` (Go sysvar.go:L3112): sync the atomic directly and invoke
    // `SetGlobalResourceControl` only when registered (avoiding a nil-callback panic in unit
    // tests or before Domain registers its hook, while preserving Go's `sg_tidb_enable_resource_control`
    // hook parity for govec).
    if let Some(sv) = get_sys_var("tidb_enable_resource_control") {
        let raw = lookup(sv.name).unwrap_or_else(|| sv.value.clone());
        let val = sv.validate_with_relaxed_validation(&mut scratch, &raw, ScopeGlobal);
        let next = super::varsutil::tidb_opt_on(&val);
        let prev =
            super::tidb_vars::EnableResourceControl.swap(next, std::sync::atomic::Ordering::SeqCst);
        if prev != next
            && let Some(cb) = super::hook_state::SetGlobalResourceControl.read().clone()
        {
            cb(next);
        }
    }
    // `tidb_stats_cache_mem_quota` (Go sysvar.go:L2015): sync the atomic directly and invoke
    // `SetStatsCacheCapacity` only when registered (avoiding a nil-callback panic in unit tests
    // or before Domain registers its hook, while preserving Go's `sg_tidb_stats_cache_mem_quota`
    // hook parity for govec).
    if let Some(sv) = get_sys_var("tidb_stats_cache_mem_quota") {
        let raw = lookup(sv.name).unwrap_or_else(|| sv.value.clone());
        let val = sv.validate_with_relaxed_validation(&mut scratch, &raw, ScopeGlobal);
        let next =
            super::varsutil::tidb_opt_int64(&val, super::tidb_defs::DefTiDBStatsCacheMemQuota);
        let prev =
            super::tidb_vars::StatsCacheMemQuota.swap(next, std::sync::atomic::Ordering::SeqCst);
        if prev != next
            && let Some(cb) = super::hook_state::SetStatsCacheCapacity.read().clone()
        {
            cb(next);
        }
    }
}

/// Initializes the whitelisted read-only global atomics from defaults.
// glue: startup default initialization for read-only memory/OOM atomics (#542 Part 2)
pub fn sync_readonly_memory_globals_from_defaults() {
    sync_readonly_memory_globals(|_| None);
}

// SessionVars: Send + !Sync (N2 §5 item 1, D05.2 T9): a session moves between runtime
// threads but is used by one task at a time.
// glue: compile-time assertions
const _: () = {
    // glue: compile-time assertion
    const fn assert_send<T: Send>() {}
    assert_send::<SessionVars>();
};

/// `SessionVars` is `!Sync`: this impl would be ambiguous with the blanket one if it were
/// `Sync` (the usual compile-time negative assertion).
// glue: compile-time assertion that SessionVars is not Sync
#[allow(dead_code)]
trait AmbiguousIfSync<A> {
    // glue: assertion helper
    fn some_item() {}
}
impl<T: ?Sized> AmbiguousIfSync<()> for T {}
#[allow(dead_code)]
struct Invalid;
impl<T: ?Sized + Sync> AmbiguousIfSync<Invalid> for T {}
const _: fn() = || {
    let _ = <SessionVars as AmbiguousIfSync<_>>::some_item;
};

#[cfg(test)]
pub(super) mod readonly_global_sync_tests {
    use super::super::hook_state::{TopSQLMaxCollect, TopSQLMaxStatementCount, stmt_summary};
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::Ordering;

    pub(in crate::variable) static SYNC_TEST_LOCK: Mutex<()> = Mutex::new(());

    pub(in crate::variable) struct GlobalsRestore {
        table_cache_lease: i64,
        enabled: bool,
        enable_internal: bool,
        refresh_interval: i64,
        history_size: i32,
        max_stmt_count: u32,
        max_sql_length: i32,
        top_sql_enabled: bool,
        top_sql_max_stmt: i64,
        top_sql_max_collect: i64,
        top_sql_sample_rate: f64,
    }

    impl GlobalsRestore {
        pub(in crate::variable) fn capture() -> Self {
            Self {
                table_cache_lease: super::super::tidb_vars::TableCacheLease.load(Ordering::SeqCst),
                enabled: stmt_summary::Enabled.load(Ordering::SeqCst),
                enable_internal: stmt_summary::EnableInternalQuery.load(Ordering::SeqCst),
                refresh_interval: stmt_summary::RefreshInterval.load(Ordering::SeqCst),
                history_size: stmt_summary::HistorySize.load(Ordering::SeqCst),
                max_stmt_count: stmt_summary::MaxStmtCount.load(Ordering::SeqCst),
                max_sql_length: stmt_summary::MaxSQLLength.load(Ordering::SeqCst),
                top_sql_enabled: crate::topsql_state::top_sql_enabled(),
                top_sql_max_stmt: TopSQLMaxStatementCount.load(Ordering::SeqCst),
                top_sql_max_collect: TopSQLMaxCollect.load(Ordering::SeqCst),
                top_sql_sample_rate: crate::topsql_state::top_sql_sample_rate(),
            }
        }
    }

    impl Drop for GlobalsRestore {
        fn drop(&mut self) {
            super::super::tidb_vars::TableCacheLease
                .store(self.table_cache_lease, Ordering::SeqCst);
            stmt_summary::Enabled.store(self.enabled, Ordering::SeqCst);
            stmt_summary::EnableInternalQuery.store(self.enable_internal, Ordering::SeqCst);
            stmt_summary::RefreshInterval.store(self.refresh_interval, Ordering::SeqCst);
            stmt_summary::HistorySize.store(self.history_size, Ordering::SeqCst);
            stmt_summary::MaxStmtCount.store(self.max_stmt_count, Ordering::SeqCst);
            stmt_summary::MaxSQLLength.store(self.max_sql_length, Ordering::SeqCst);
            if self.top_sql_enabled {
                crate::topsql_state::enable_top_sql();
            } else {
                crate::topsql_state::disable_top_sql();
            }
            TopSQLMaxStatementCount.store(self.top_sql_max_stmt, Ordering::SeqCst);
            TopSQLMaxCollect.store(self.top_sql_max_collect, Ordering::SeqCst);
            crate::topsql_state::set_top_sql_sample_rate(self.top_sql_sample_rate);
        }
    }

    #[test]
    fn sync_readonly_memory_globals_updates_table_cache_lease() {
        let _lock = SYNC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = GlobalsRestore::capture();
        sync_readonly_memory_globals(|name| {
            (name == "tidb_table_cache_lease").then(|| "7".to_owned())
        });
        assert_eq!(
            super::super::tidb_vars::TableCacheLease.load(Ordering::SeqCst),
            7
        );
    }

    #[test]
    fn sync_readonly_memory_globals_updates_stmt_summary_and_top_sql_vars() {
        let _lock = SYNC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = GlobalsRestore::capture();

        // `sync_readonly_memory_globals` must NOT touch `topsql_state::top_sql_enabled()`
        // (controlled solely by `DefaultDataSinkRegisterer`, matching Go `datasink.go:88/104`).
        crate::topsql_state::disable_top_sql();
        sync_readonly_memory_globals(|name| match name {
            "tidb_enable_stmt_summary" => Some("OFF".to_owned()),
            "tidb_stmt_summary_internal_query" => Some("ON".to_owned()),
            "tidb_stmt_summary_refresh_interval" => Some("600".to_owned()),
            "tidb_stmt_summary_history_size" => Some("12".to_owned()),
            "tidb_stmt_summary_max_stmt_count" => Some("128".to_owned()),
            "tidb_stmt_summary_max_sql_length" => Some("256".to_owned()),
            "tidb_enable_top_sql" => Some("ON".to_owned()),
            "tidb_top_sql_max_time_series_count" => Some("250".to_owned()),
            "tidb_top_sql_max_meta_count" => Some("6000".to_owned()),
            _ => None,
        });
        assert!(!stmt_summary::Enabled.load(Ordering::SeqCst));
        assert!(stmt_summary::EnableInternalQuery.load(Ordering::SeqCst));
        assert_eq!(stmt_summary::RefreshInterval.load(Ordering::SeqCst), 600);
        assert_eq!(stmt_summary::HistorySize.load(Ordering::SeqCst), 12);
        assert_eq!(stmt_summary::MaxStmtCount.load(Ordering::SeqCst), 128);
        assert_eq!(stmt_summary::MaxSQLLength.load(Ordering::SeqCst), 256);
        assert!(!crate::topsql_state::top_sql_enabled());
        assert_eq!(TopSQLMaxStatementCount.load(Ordering::SeqCst), 250);
        assert_eq!(TopSQLMaxCollect.load(Ordering::SeqCst), 6000);

        // Likewise, syncing `tidb_enable_top_sql = OFF` must not clobber an active sink's ON state.
        crate::topsql_state::enable_top_sql();
        sync_readonly_memory_globals(|name| {
            (name == "tidb_enable_top_sql").then(|| "OFF".to_owned())
        });
        assert!(crate::topsql_state::top_sql_enabled());
        crate::topsql_state::disable_top_sql();

        // Relaxed validation clamps out-of-range values to [min, max] before SetGlobal,
        // and invalid strings fall back to default (stmt_summary) or keep previous (top_sql).
        for (raw, expected) in [
            ("0", 1u32),
            ("-1", 1),
            ("99999", 32767),
            ("", 3000),
            ("notanint", 3000),
        ] {
            sync_readonly_memory_globals(|name| {
                (name == "tidb_stmt_summary_max_stmt_count").then(|| raw.to_owned())
            });
            assert_eq!(
                stmt_summary::MaxStmtCount.load(Ordering::SeqCst),
                expected,
                "max_stmt_count for raw={raw:?}"
            );
        }

        // TopSQL hooks: out-of-range clamped; unparseable string logs ERROR and keeps previous.
        sync_readonly_memory_globals(|name| match name {
            "tidb_top_sql_max_time_series_count" => Some("0".to_owned()),
            "tidb_top_sql_max_meta_count" => Some("-5".to_owned()),
            _ => None,
        });
        assert_eq!(TopSQLMaxStatementCount.load(Ordering::SeqCst), 1);
        assert_eq!(TopSQLMaxCollect.load(Ordering::SeqCst), 1);

        sync_readonly_memory_globals(|name| match name {
            "tidb_top_sql_max_time_series_count" => Some("garbage".to_owned()),
            "tidb_top_sql_max_meta_count" => Some("garbage".to_owned()),
            _ => None,
        });
        assert_eq!(TopSQLMaxStatementCount.load(Ordering::SeqCst), 1);
        assert_eq!(TopSQLMaxCollect.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn session_vars_new_reads_global_config_slow_query_file() {
        let _lock = SYNC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev = tidb_base::config::get_global_config_arc();
        struct Restore(Arc<tidb_base::config::Config>);
        impl Drop for Restore {
            fn drop(&mut self) {
                tidb_base::config::store_global_config(Arc::clone(&self.0));
            }
        }
        let _restore = Restore(Arc::clone(&prev));

        let mut custom = (*prev).clone();
        custom.log.slow_query_file = "/tmp/custom-tidb-slow.log".to_owned();
        tidb_base::config::store_global_config(Arc::new(custom));

        let vars = SessionVars::new(Box::new(DefaultOnlyGlobalAccessor));
        assert_eq!(vars.fields.slow_query_file, "/tmp/custom-tidb-slow.log");
    }

    /// Regression test for #1453 B2: `sync_readonly_memory_globals` must propagate cluster-global
    /// `tidb_enable_noop_variables` and the other pure-atomic read-path `ScopeGlobal` variables.
    #[test]
    fn sync_readonly_memory_globals_updates_noop_and_read_path_atomics() {
        use super::super::tidb_vars;

        let _lock = SYNC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = GlobalsRestore::capture();
        struct ExtraRestore {
            noop: bool,
            inst_pc: bool,
            ignore_inlist: bool,
            pseudo_timeout: bool,
            sync_wait: i64,
            binding_quota: i64,
            schema_cache_lim: i64,
            max_delta: i64,
            max_user_conns: u32,
            conn_attrs: i64,
            local_txn: bool,
            redact: String,
        }
        impl Drop for ExtraRestore {
            fn drop(&mut self) {
                tidb_vars::EnableNoopVariables.store(self.noop, Ordering::SeqCst);
                tidb_vars::EnableInstancePlanCache.store(self.inst_pc, Ordering::SeqCst);
                tidb_vars::IgnoreInlistPlanDigest.store(self.ignore_inlist, Ordering::SeqCst);
                tidb_vars::StatsLoadPseudoTimeout.store(self.pseudo_timeout, Ordering::SeqCst);
                tidb_vars::StatsLoadSyncWait.store(self.sync_wait, Ordering::SeqCst);
                tidb_vars::MemQuotaBindingCache.store(self.binding_quota, Ordering::SeqCst);
                tidb_vars::SchemaVersionCacheLimit.store(self.schema_cache_lim, Ordering::SeqCst);
                super::super::varsutil::set_max_delta_schema_count(self.max_delta);
                tidb_vars::MaxUserConnectionsValue.store(self.max_user_conns, Ordering::SeqCst);
                tidb_vars::ConnectAttrsSize.store(self.conn_attrs, Ordering::SeqCst);
                tidb_vars::EnableLocalTxn.store(self.local_txn, Ordering::SeqCst);
                tidb_base::errors::redact_log_enabled_store(&self.redact);
            }
        }
        let _extra = ExtraRestore {
            noop: tidb_vars::EnableNoopVariables.load(Ordering::SeqCst),
            inst_pc: tidb_vars::EnableInstancePlanCache.load(Ordering::SeqCst),
            ignore_inlist: tidb_vars::IgnoreInlistPlanDigest.load(Ordering::SeqCst),
            pseudo_timeout: tidb_vars::StatsLoadPseudoTimeout.load(Ordering::SeqCst),
            sync_wait: tidb_vars::StatsLoadSyncWait.load(Ordering::SeqCst),
            binding_quota: tidb_vars::MemQuotaBindingCache.load(Ordering::SeqCst),
            schema_cache_lim: tidb_vars::SchemaVersionCacheLimit.load(Ordering::SeqCst),
            max_delta: super::super::varsutil::get_max_delta_schema_count(),
            max_user_conns: tidb_vars::MaxUserConnectionsValue.load(Ordering::SeqCst),
            conn_attrs: tidb_vars::ConnectAttrsSize.load(Ordering::SeqCst),
            local_txn: tidb_vars::EnableLocalTxn.load(Ordering::SeqCst),
            redact: tidb_base::errors::redact_log_enabled_load().to_owned(),
        };

        sync_readonly_memory_globals(|name| match name {
            "tidb_enable_noop_variables" => Some("OFF".to_owned()),
            "tidb_enable_instance_plan_cache" => Some("OFF".to_owned()),
            "tidb_ignore_inlist_plan_digest" => Some("OFF".to_owned()),
            "tidb_stats_load_pseudo_timeout" => Some("OFF".to_owned()),
            "tidb_stats_load_sync_wait" => Some("250".to_owned()),
            "tidb_mem_quota_binding_cache" => Some("33554432".to_owned()),
            "tidb_schema_version_cache_limit" => Some("32".to_owned()),
            "tidb_max_delta_schema_count" => Some("512".to_owned()),
            "max_user_connections" => Some("42".to_owned()),
            "performance_schema_session_connect_attrs_size" => Some("1024".to_owned()),
            "tidb_enable_local_txn" => Some("ON".to_owned()),
            "tidb_redact_log" => Some("MARKER".to_owned()),
            _ => None,
        });

        assert!(!tidb_vars::EnableNoopVariables.load(Ordering::SeqCst));
        // `tidb_enable_instance_plan_cache` is in `TIDB_RS_DEFAULT_OVERRIDES`, so cluster `OFF`
        // must not overwrite tidb-rs's intentional `ON` default (#1453 B3).
        assert!(tidb_vars::EnableInstancePlanCache.load(Ordering::SeqCst));
        assert!(!tidb_vars::IgnoreInlistPlanDigest.load(Ordering::SeqCst));
        assert!(!tidb_vars::StatsLoadPseudoTimeout.load(Ordering::SeqCst));
        assert_eq!(tidb_vars::StatsLoadSyncWait.load(Ordering::SeqCst), 250);
        assert_eq!(
            tidb_vars::MemQuotaBindingCache.load(Ordering::SeqCst),
            33_554_432
        );
        assert_eq!(
            tidb_vars::SchemaVersionCacheLimit.load(Ordering::SeqCst),
            32
        );
        assert_eq!(super::super::varsutil::get_max_delta_schema_count(), 512);
        assert_eq!(
            tidb_vars::MaxUserConnectionsValue.load(Ordering::SeqCst),
            42
        );
        assert_eq!(tidb_vars::ConnectAttrsSize.load(Ordering::SeqCst), 1024);
        assert!(tidb_vars::EnableLocalTxn.load(Ordering::SeqCst));
        assert_eq!(tidb_base::errors::redact_log_enabled_load(), "MARKER");
    }

    /// Regression test for #1453 B3: `sync_readonly_memory_globals` skips every variable in
    /// `TIDB_RS_DEFAULT_OVERRIDES` so cluster-stored Go defaults (such as
    /// `tidb_enable_instance_plan_cache = OFF`) never overwrite tidb-rs's intentional `ON`
    /// default.
    #[test]
    fn sync_readonly_memory_globals_skips_tidb_rs_default_overrides() {
        use super::super::tidb_vars;
        use super::super::variable::TIDB_RS_DEFAULT_OVERRIDES;

        let _lock = SYNC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = GlobalsRestore::capture();
        struct PlanCacheRestore(bool);
        impl Drop for PlanCacheRestore {
            fn drop(&mut self) {
                tidb_vars::EnableInstancePlanCache.store(self.0, Ordering::SeqCst);
            }
        }
        let _pc_restore =
            PlanCacheRestore(tidb_vars::EnableInstancePlanCache.swap(true, Ordering::SeqCst));

        assert!(
            TIDB_RS_DEFAULT_OVERRIDES
                .iter()
                .any(|(name, val)| *name == "tidb_enable_instance_plan_cache" && *val == "ON")
        );

        sync_readonly_memory_globals(|name| {
            (name == "tidb_enable_instance_plan_cache").then(|| "OFF".to_owned())
        });

        assert!(
            tidb_vars::EnableInstancePlanCache.load(Ordering::SeqCst),
            "cluster tidb_enable_instance_plan_cache=OFF must not disable tidb-rs's plan cache"
        );
    }

    #[test]
    fn sync_readonly_memory_globals_syncs_resource_control_atomics() {
        use super::super::tidb_vars;

        let _lock = SYNC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = GlobalsRestore::capture();
        struct RcRestore(bool, bool);
        impl Drop for RcRestore {
            fn drop(&mut self) {
                tidb_vars::EnableResourceControl.store(self.0, Ordering::SeqCst);
                tidb_vars::EnableResourceControlStrictMode.store(self.1, Ordering::SeqCst);
            }
        }
        let _rc_restore = RcRestore(
            tidb_vars::EnableResourceControl.load(Ordering::SeqCst),
            tidb_vars::EnableResourceControlStrictMode.load(Ordering::SeqCst),
        );

        // Default sync enables both variables (Go v8.5.8 default ON) without panicking when
        // SetGlobalResourceControl callback is unset.
        sync_readonly_memory_globals(|_| None);
        assert!(tidb_vars::EnableResourceControl.load(Ordering::SeqCst));
        assert!(tidb_vars::EnableResourceControlStrictMode.load(Ordering::SeqCst));

        sync_readonly_memory_globals(|name| match name {
            "tidb_enable_resource_control" => Some("OFF".to_owned()),
            "tidb_resource_control_strict_mode" => Some("OFF".to_owned()),
            _ => None,
        });
        assert!(!tidb_vars::EnableResourceControl.load(Ordering::SeqCst));
        assert!(!tidb_vars::EnableResourceControlStrictMode.load(Ordering::SeqCst));

        sync_readonly_memory_globals(|name| match name {
            "tidb_enable_resource_control" => Some("ON".to_owned()),
            "tidb_resource_control_strict_mode" => Some("ON".to_owned()),
            _ => None,
        });
        assert!(tidb_vars::EnableResourceControl.load(Ordering::SeqCst));
        assert!(tidb_vars::EnableResourceControlStrictMode.load(Ordering::SeqCst));
    }

    #[test]
    fn sync_readonly_memory_globals_syncs_tidb_simplified_metrics() {
        let _lock = SYNC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = GlobalsRestore::capture();
        struct SimplifiedRestore(bool);
        impl Drop for SimplifiedRestore {
            fn drop(&mut self) {
                tidb_metrics::toggle_simplified_mode(self.0);
            }
        }
        let _simplified_restore = SimplifiedRestore(tidb_metrics::registry::is_simplified_mode());

        // Ensure collectors are registered before toggling.
        tidb_metrics::registry::register_metrics();

        // 1. Startup reading an existing persisted `tidb_simplified_metrics = ON` from
        //    `mysql.global_variables` enables simplified mode immediately.
        sync_readonly_memory_globals(|name| {
            (name == "tidb_simplified_metrics").then(|| "ON".to_owned())
        });
        assert!(tidb_metrics::registry::is_simplified_mode());
        let text_on = tidb_metrics::gather_text();
        assert!(
            !text_on.contains("# TYPE tidb_server_tokens "),
            "simplified mode ON must unregister tidb_server_tokens"
        );

        // 2. Subsequent SysVarSync::rebuild picking up a remote `SET GLOBAL = OFF` restores them.
        sync_readonly_memory_globals(|name| {
            (name == "tidb_simplified_metrics").then(|| "OFF".to_owned())
        });
        assert!(!tidb_metrics::registry::is_simplified_mode());
        let text_off = tidb_metrics::gather_text();
        assert!(
            text_off.contains("# TYPE tidb_server_tokens "),
            "simplified mode OFF must re-register tidb_server_tokens"
        );

        // 3. Remote `SET GLOBAL = 1` toggles back ON.
        sync_readonly_memory_globals(|name| {
            (name == "tidb_simplified_metrics").then(|| "1".to_owned())
        });
        assert!(tidb_metrics::registry::is_simplified_mode());
    }

    #[test]
    fn sync_readonly_memory_globals_syncs_tidb_schema_cache_size() {
        use super::super::tidb_vars;
        use std::sync::{
            Arc,
            atomic::{AtomicU64, AtomicUsize},
        };

        let _lock = SYNC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = GlobalsRestore::capture();
        type SchemaCacheHook = Arc<dyn Fn(u64) -> Result<(), Error> + Send + Sync>;
        struct SchemaCacheRestore {
            prev_size: u64,
            prev_text: String,
            prev_hook: Option<SchemaCacheHook>,
        }
        impl Drop for SchemaCacheRestore {
            fn drop(&mut self) {
                tidb_vars::SchemaCacheSize.store(self.prev_size, Ordering::SeqCst);
                tidb_vars::SchemaCacheSizeOriginText.store(self.prev_text.clone());
                *super::super::hook_state::ChangeSchemaCacheSize.write() = self.prev_hook.take();
            }
        }
        let _schema_restore = SchemaCacheRestore {
            prev_size: tidb_vars::SchemaCacheSize.load(Ordering::SeqCst),
            prev_text: tidb_vars::SchemaCacheSizeOriginText.load(),
            prev_hook: super::super::hook_state::ChangeSchemaCacheSize
                .read()
                .clone(),
        };

        let calls = Arc::new(AtomicUsize::new(0));
        let last_arg = Arc::new(AtomicU64::new(u64::MAX));
        let calls_cb = Arc::clone(&calls);
        let last_cb = Arc::clone(&last_arg);
        *super::super::hook_state::ChangeSchemaCacheSize.write() = Some(Arc::new(move |sz| {
            calls_cb.fetch_add(1, Ordering::SeqCst);
            last_cb.store(sz, Ordering::SeqCst);
            Ok(())
        }));

        // Reset to compiled default first (512 MiB).
        sync_readonly_memory_globals(|_| None);
        assert_eq!(tidb_vars::SchemaCacheSize.load(Ordering::SeqCst), 512 << 20);
        let base_calls = calls.load(Ordering::SeqCst);

        // 1. Human-readable unit ("64MB") updates atomic, origin text, and hook once.
        sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "64MB".to_owned())
        });
        assert_eq!(tidb_vars::SchemaCacheSize.load(Ordering::SeqCst), 64 << 20);
        assert_eq!(tidb_vars::SchemaCacheSizeOriginText.load(), "64MB");
        assert_eq!(calls.load(Ordering::SeqCst), base_calls + 1);
        assert_eq!(last_arg.load(Ordering::SeqCst), 64 << 20);

        // 2. Idempotence: identical value or numerically equivalent spelling ("67108864" / "64MiB")
        //    must NOT re-invoke the ChangeSchemaCacheSize hook.
        sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "64MB".to_owned())
        });
        sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "67108864".to_owned())
        });
        sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "64MiB".to_owned())
        });
        assert_eq!(calls.load(Ordering::SeqCst), base_calls + 1);
        assert_eq!(tidb_vars::SchemaCacheSizeOriginText.load(), "64MiB");

        // 3. Different unit ("128MiB") updates once.
        sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "128MiB".to_owned())
        });
        assert_eq!(tidb_vars::SchemaCacheSize.load(Ordering::SeqCst), 128 << 20);
        assert_eq!(calls.load(Ordering::SeqCst), base_calls + 2);
        assert_eq!(last_arg.load(Ordering::SeqCst), 128 << 20);

        // 4. Below lower bound (>0 and <64MiB) clamps to 64MB, matching Go parseSchemaCacheSize.
        sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "10KB".to_owned())
        });
        assert_eq!(tidb_vars::SchemaCacheSize.load(Ordering::SeqCst), 64 << 20);
        assert_eq!(tidb_vars::SchemaCacheSizeOriginText.load(), "64MB");
        assert_eq!(calls.load(Ordering::SeqCst), base_calls + 3);

        // 5. Above upper bound (> i64::MAX) clamps to i64::MAX.
        sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "9999999999999999999".to_owned())
        });
        assert_eq!(
            tidb_vars::SchemaCacheSize.load(Ordering::SeqCst),
            i64::MAX as u64
        );
        assert_eq!(calls.load(Ordering::SeqCst), base_calls + 4);

        // 6. Zero disables the bound (unbounded cache).
        sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "0".to_owned())
        });
        assert_eq!(tidb_vars::SchemaCacheSize.load(Ordering::SeqCst), 0);
        assert_eq!(tidb_vars::SchemaCacheSizeOriginText.load(), "0");
        assert_eq!(calls.load(Ordering::SeqCst), base_calls + 5);
        assert_eq!(last_arg.load(Ordering::SeqCst), 0);

        // 7. Invalid values (including percentages, which Go v8.5.8 parseSchemaCacheSize rejects)
        //    must log an error and preserve the previous SchemaCacheSize without calling the hook.
        sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "64MB".to_owned())
        });
        let before_invalid = calls.load(Ordering::SeqCst);
        for bad in ["50%", "bogus", "-1", ""] {
            sync_readonly_memory_globals(|name| {
                (name == "tidb_schema_cache_size").then(|| bad.to_owned())
            });
            assert_eq!(
                tidb_vars::SchemaCacheSize.load(Ordering::SeqCst),
                64 << 20,
                "invalid value {bad:?} must preserve previous SchemaCacheSize"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                before_invalid,
                "invalid value {bad:?} must not invoke ChangeSchemaCacheSize"
            );
        }
    }

    #[test]
    fn sync_readonly_memory_globals_syncs_tidb_store_limit() {
        let _lock = SYNC_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        use crate::variable::hook_state;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicI64, AtomicUsize};

        struct Restore {
            prev_val: i64,
            prev_hook: Option<Arc<dyn Fn(i64) + Send + Sync>>,
        }
        impl Drop for Restore {
            fn drop(&mut self) {
                hook_state::StoreLimit.store(self.prev_val, Ordering::SeqCst);
                *hook_state::SetStoreLimit.write() = self.prev_hook.take();
            }
        }
        let _restore = Restore {
            prev_val: hook_state::StoreLimit.load(Ordering::SeqCst),
            prev_hook: hook_state::SetStoreLimit.read().clone(),
        };

        let calls = Arc::new(AtomicUsize::new(0));
        let last_arg = Arc::new(AtomicI64::new(-1));
        {
            let calls = Arc::clone(&calls);
            let last_arg = Arc::clone(&last_arg);
            *hook_state::SetStoreLimit.write() = Some(Arc::new(move |limit: i64| {
                calls.fetch_add(1, Ordering::SeqCst);
                last_arg.store(limit, Ordering::SeqCst);
            }));
        }

        // 0 -> N
        sync_readonly_memory_globals(|name| (name == "tidb_store_limit").then(|| "16".to_owned()));
        assert_eq!(hook_state::StoreLimit.load(Ordering::SeqCst), 16);
        assert_eq!(last_arg.load(Ordering::SeqCst), 16);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // N -> M
        sync_readonly_memory_globals(|name| (name == "tidb_store_limit").then(|| "4".to_owned()));
        assert_eq!(hook_state::StoreLimit.load(Ordering::SeqCst), 4);
        assert_eq!(last_arg.load(Ordering::SeqCst), 4);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // M -> 0 (unlimited)
        sync_readonly_memory_globals(|name| (name == "tidb_store_limit").then(|| "0".to_owned()));
        assert_eq!(hook_state::StoreLimit.load(Ordering::SeqCst), 0);
        assert_eq!(last_arg.load(Ordering::SeqCst), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // Negative values clamp to 0 under relaxed validation.
        sync_readonly_memory_globals(|name| (name == "tidb_store_limit").then(|| "-5".to_owned()));
        assert_eq!(hook_state::StoreLimit.load(Ordering::SeqCst), 0);
        assert_eq!(last_arg.load(Ordering::SeqCst), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }
}
