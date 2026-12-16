//! go-file: pkg/expression/expropt/sessionvars.go
//!
//! The session variables optional evaluation property provider (block D00.1).
//!
//! Mapping (N2): Go's `SessionVarsPropProvider` holds `variable.SessionVarsProvider` and
//! `GetSessionVars` returns `*variable.SessionVars`. Under N2, `EvalContext` is `Send + Sync`
//! and shared with executor workers, so `SessionVarsPropProvider` holds an
//! `Arc<dyn ExprSessionVars>` (internally synchronized `Arc<UserVars>` + `AtomicU64` +
//! immutable snapshots) and `GetSessionVars` returns `Arc<dyn ExprSessionVars>`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tidb_base::Error;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;

use super::optional::{RequireOptionalEvalProps, get_prop_provider};
use crate::exprctx::{
    EvalContext, OptPropSessionVars, OptionalEvalPropDesc, OptionalEvalPropKeySet,
    OptionalEvalPropProvider,
};
use crate::stmtctx::{StmtCache, StmtCacheKey, StmtCacheValue};
use crate::variable::expr_vars::ExprSessionVars;
use crate::variable::names::TiDBCurrentTS;
use crate::variable::sequence_state::SequenceState;
use crate::variable::uservars::{UserVars, new_user_vars};

/// Shared handle to the narrow N2 view of `SessionVars`.
pub type ExprSessionVarsRef = Arc<dyn ExprSessionVars + Send + Sync>;

/// SessionVarsPropProvider is a provider to get the session variables
#[derive(Clone)]
pub struct SessionVarsPropProvider {
    vars: ExprSessionVarsRef,
}

/// NewSessionVarsProvider returns a new SessionVarsPropProvider
// go: NewSessionVarsProvider L2 (holds N2 narrow ExprSessionVars instead of variable.SessionVarsProvider)
pub fn new_session_vars_provider(vars: ExprSessionVarsRef) -> SessionVarsPropProvider {
    SessionVarsPropProvider { vars }
}

impl OptionalEvalPropProvider for SessionVarsPropProvider {
    /// Desc implements the OptionalEvalPropProvider interface.
    // go: SessionVarsPropProvider.Desc L1
    fn desc(&self) -> &'static OptionalEvalPropDesc {
        OptPropSessionVars.desc()
    }

    // glue: Go type assertion on an interface value
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

/// SessionVarsPropReader is used by expression to read property context.OptPropSessionVars
#[derive(Clone, Copy, Debug, Default)]
pub struct SessionVarsPropReader;

impl RequireOptionalEvalProps for SessionVarsPropReader {
    /// RequiredOptionalEvalProps implements the RequireOptionalEvalProps interface.
    // go: SessionVarsPropReader.RequiredOptionalEvalProps L1
    fn required_optional_eval_props(&self) -> OptionalEvalPropKeySet {
        OptPropSessionVars.as_prop_key_set()
    }
}

impl SessionVarsPropReader {
    /// GetSessionVars returns the session vars from the context
    // go: SessionVarsPropReader.GetSessionVars L2 (returns N2 narrow ExprSessionVars; intest location assertion omitted)
    pub fn get_session_vars(&self, ctx: &dyn EvalContext) -> Result<ExprSessionVarsRef, Error> {
        let p = get_prop_provider::<SessionVarsPropProvider>(ctx, OptPropSessionVars)?;
        Ok(Arc::clone(&p.vars))
    }
}

/// Lightweight standalone [`ExprSessionVars`] backed by a shared [`UserVars`] table and
/// connection charset/collation (for `exprstatic::EvalContext` tests and `govec` harnesses).
// glue: standalone ExprSessionVars implementation for static eval contexts and tests (N2)
pub struct StaticExprSessionVars {
    user_vars: Arc<UserVars>,
    charset: String,
    collation: String,
    prev_last_insert_id: u64,
    prev_affected_rows: i64,
    last_insert_id: AtomicU64,
    connection_id: u64,
    last_found_rows: u64,
    hint_resource_group_name: String,
    max_execution_time: u64,
    tidb_current_ts: String,
    global_sys_vars: HashMap<String, String>,
    stmt_cache: Mutex<StmtCache>,
    sql_killer: Option<Arc<SqlKiller>>,
    reset_sleep_kill: bool,
    mem_tracker: Option<Arc<tidb_memory::Tracker>>,
    curr_insert_values: Option<tidb_chunk::RowHandle>,
    user: Option<UserIdentity>,
    sequence_state: Arc<SequenceState>,
}

impl StaticExprSessionVars {
    /// Creates a standalone `ExprSessionVars` sharing `user_vars` with the given charset/collation.
    // glue: constructor of StaticExprSessionVars
    pub fn new(
        user_vars: Arc<UserVars>,
        charset: impl Into<String>,
        collation: impl Into<String>,
    ) -> Self {
        Self {
            user_vars,
            charset: charset.into(),
            collation: collation.into(),
            prev_last_insert_id: 0,
            prev_affected_rows: 0,
            last_insert_id: AtomicU64::new(0),
            connection_id: 0,
            last_found_rows: 0,
            hint_resource_group_name: String::new(),
            max_execution_time: 0,
            tidb_current_ts: "0".to_owned(),
            global_sys_vars: HashMap::new(),
            stmt_cache: Mutex::new(StmtCache::default()),
            sql_killer: None,
            reset_sleep_kill: true,
            mem_tracker: None,
            curr_insert_values: None,
            user: None,
            sequence_state: Arc::new(SequenceState::new()),
        }
    }

    /// Creates a standalone `ExprSessionVars` with fresh empty `UserVars` and default utf8mb4 charset/collation.
    // glue: default constructor of StaticExprSessionVars
    pub fn with_defaults() -> Self {
        Self::new(
            new_user_vars(),
            tidb_base::mysql::DefaultCharset,
            tidb_base::mysql::DefaultCollationName,
        )
    }

    /// Sets `PrevLastInsertID` for `LAST_INSERT_ID()` tests and govec.
    // glue: builder helper for tests and govec
    pub fn with_prev_last_insert_id(mut self, id: u64) -> Self {
        self.prev_last_insert_id = id;
        self
    }

    /// Sets `PrevAffectedRows` for `ROW_COUNT()` tests and govec.
    // glue: builder helper for tests and govec
    pub fn with_prev_affected_rows(mut self, rows: i64) -> Self {
        self.prev_affected_rows = rows;
        self
    }

    /// Sets `ConnectionID` for `CONNECTION_ID()` tests and govec.
    // glue: builder helper for tests and govec
    pub fn with_connection_id(mut self, id: u64) -> Self {
        self.connection_id = id;
        self
    }

    /// Sets `LastFoundRows` for `FOUND_ROWS()` tests and govec.
    // glue: builder helper for tests and govec
    pub fn with_last_found_rows(mut self, rows: u64) -> Self {
        self.last_found_rows = rows;
        self
    }

    /// Sets `CURRENT_RESOURCE_GROUP()` value for tests and govec.
    // glue: builder helper for tests and govec
    pub fn with_hint_resource_group_name(mut self, name: impl Into<String>) -> Self {
        self.hint_resource_group_name = name.into();
        self
    }

    /// Sets `GetMaxExecutionTime()` (ms) for tests and govec.
    // glue: builder helper for tests and govec
    pub fn with_max_execution_time(mut self, ms: u64) -> Self {
        self.max_execution_time = ms;
        self
    }

    /// Reads the `LastInsertID` written by `LAST_INSERT_ID(expr)`.
    // glue: getter helper for tests and govec
    pub fn last_insert_id(&self) -> u64 {
        self.last_insert_id.load(Ordering::SeqCst)
    }

    /// Sets the `tidb_current_ts` system variable value returned by `get_system_var`.
    // glue: builder helper for tests and govec
    pub fn with_tidb_current_ts(mut self, ts: impl Into<String>) -> Self {
        self.tidb_current_ts = ts.into();
        self
    }

    /// Overrides a global system variable value returned by `get_global_sys_var`.
    // glue: builder helper for tests and govec
    pub fn with_global_sys_var(mut self, name: impl Into<String>, val: impl Into<String>) -> Self {
        self.global_sys_vars
            .insert(name.into().to_ascii_lowercase(), val.into());
        self
    }

    /// Attaches a `SqlKiller` for `SLEEP()` kill-signal handling (and whether a kill resets it).
    // glue: builder helper for tests
    pub fn with_sql_killer(mut self, killer: Arc<SqlKiller>, reset_on_kill: bool) -> Self {
        self.sql_killer = Some(killer);
        self.reset_sleep_kill = reset_on_kill;
        self
    }

    /// Attaches a memory [`tidb_memory::Tracker`] for `UNCOMPRESS()` memory tracking.
    // glue: builder helper for tests and govec
    pub fn with_mem_tracker(mut self, tracker: Arc<tidb_memory::Tracker>) -> Self {
        self.mem_tracker = Some(tracker);
        self
    }

    /// Attaches a `CurrInsertValues` row for `VALUES()` evaluation in tests and govec.
    // glue: builder helper for tests and govec
    pub fn with_curr_insert_values(mut self, row: tidb_chunk::RowHandle) -> Self {
        self.curr_insert_values = Some(row);
        self
    }

    /// Sets `SessionVars.User` for privilege-denied error formatting in tests and govec.
    // glue: builder helper for tests and govec
    pub fn with_user(mut self, user: Option<UserIdentity>) -> Self {
        self.user = user;
        self
    }

    /// Sets `SessionVars.SequenceState` for `LASTVAL()` tests and govec.
    // glue: builder helper for tests and govec
    pub fn with_sequence_state(mut self, sequence_state: Arc<SequenceState>) -> Self {
        self.sequence_state = sequence_state;
        self
    }
}

impl ExprSessionVars for StaticExprSessionVars {
    // glue: N2 narrow interface
    fn prev_last_insert_id(&self) -> u64 {
        self.prev_last_insert_id
    }

    // glue: N2 narrow interface
    fn prev_affected_rows(&self) -> i64 {
        self.prev_affected_rows
    }

    // glue: N2 narrow interface
    fn set_last_insert_id(&self, insert_id: u64) {
        self.last_insert_id.store(insert_id, Ordering::SeqCst);
    }

    // glue: N2 narrow interface
    fn user_vars(&self) -> Arc<UserVars> {
        Arc::clone(&self.user_vars)
    }

    // glue: N2 narrow interface
    fn get_system_var(&self, name: &str) -> (String, bool) {
        if name.eq_ignore_ascii_case(TiDBCurrentTS) {
            return (self.tidb_current_ts.clone(), true);
        }
        (String::new(), false)
    }

    // glue: N2 narrow interface
    fn get_charset_info(&self) -> (String, String) {
        (self.charset.clone(), self.collation.clone())
    }

    // glue: N2 narrow interface
    fn get_or_store_stmt_cache(&self, key: StmtCacheKey, value: StmtCacheValue) -> StmtCacheValue {
        self.stmt_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_store(key, value)
    }

    // glue: N2 narrow interface (for doSleep)
    fn handle_sleep_kill(&self) -> bool {
        if let Some(killer) = &self.sql_killer
            && killer.handle_signal().is_err()
        {
            if self.reset_sleep_kill {
                killer.reset();
            }
            return true;
        }
        false
    }

    // glue: N2 narrow interface (for GlobalVarsAccessor.GetGlobalSysVar)
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        let key = name.to_ascii_lowercase();
        if let Some(v) = self.global_sys_vars.get(&key) {
            return Ok(v.clone());
        }
        crate::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
            .ok_or_else(|| {
                crate::variable::error::ErrUnknownSystemVar
                    .gen_with_stack_by_args(vec![tidb_base::gofmt::Arg::from(name.to_owned())])
            })
    }

    // glue: N2 narrow interface (for StmtCtx.MemTracker)
    fn mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>> {
        self.mem_tracker.clone()
    }

    // glue: N2 narrow interface (for CurrInsertValues)
    fn curr_insert_values(&self) -> Option<tidb_chunk::Row<'_>> {
        self.curr_insert_values.as_ref().map(|h| h.row())
    }

    // glue: N2 narrow interface (for ConnectionID)
    fn connection_id(&self) -> u64 {
        self.connection_id
    }

    // glue: N2 narrow interface (for LastFoundRows)
    fn last_found_rows(&self) -> u64 {
        self.last_found_rows
    }

    // glue: N2 narrow interface (for CURRENT_RESOURCE_GROUP)
    fn hint_resource_group_name(&self) -> String {
        self.hint_resource_group_name.clone()
    }

    // glue: N2 narrow interface (for GetMaxExecutionTime)
    fn max_execution_time(&self) -> u64 {
        self.max_execution_time
    }

    // glue: N2 narrow interface (for SessionVars.User)
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }

    // glue: N2 narrow interface (for SessionVars.SequenceState)
    fn sequence_state(&self) -> Arc<SequenceState> {
        Arc::clone(&self.sequence_state)
    }
}
