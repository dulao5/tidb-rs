//! go-file: pkg/expression/sessionexpr/sessionctx.go
//!
//! The session's expression context (`sessionctx.Context.GetExprCtx()`): the `ExprContext` /
//! `EvalContext` over the live session (D05.3 tasks P1-1, inherited from D00.1). Spec:
//! `specs/D05.3-session/spec.md` §8.
//!
//! Go keeps one `ExprContext` per session that reads `SessionVars` on every call. Under N2 the
//! expression context is `Send + Sync` and shared (`Arc`), while the session owns its
//! variables (`&mut`), so the context cannot hold the session. It holds a [`SessionView`]
//! built from the session when the session hands the context out (`GetExprCtx` /
//! `GetPlanCtx`, once per statement), in the three layers of N2 §3.1:
//!
//! - the scalar session variables the context reads (SQL mode, current database, charset,
//!   `max_allowed_packet`, ...): a snapshot taken when the view is built. Nothing on tidb-rs
//!   changes them while a statement runs (N2 §3.2; `SET_VAR` hints, which would, are
//!   a boundary of the hint parser, D02.2);
//! - what Go changes while the statement runs and reads back through the session: the
//!   parameter values of an EXECUTE (`SessionVars.PlanCacheParams`, set by the plan cache's
//!   miss path inside `Optimize`), the plan column id counter, the `RAND()` generator and the
//!   user variables. These are cells shared with `SessionVars` (`SharedField`,
//!   `AtomicI64Field::share`, `Arc<UserVars>`), so the context sees the session's current
//!   values;
//! - the statement context: the context keeps the statement's warning sink, plan cache
//!   tracker and stale TSO provider (shared handles) and copies its id, type context and
//!   error context. It does not keep the `StatementContext` itself: the planner writes its
//!   plain fields through `SessionVars::stmt_ctx_mut`, which needs the context unshared.
//!
//! Optional properties (`NewEvalContext`): all nine Go registers are registered (Go code
//! branches on whether a property exists). Backed: the InfoSchema, the store, the DDL owner
//! (`FIXED_PROPS.ddl_owner`, returning `false`: tidb-rs never takes part in the DDL owner
//! election), the current user and active roles (`SessionVars::user` / `active_roles`), the
//! privilege checker (delegated to the session's `PrivilegeManager`, allowing all checks when
//! `None` as in Go's nil-manager branch), the session variables provider (`SessionVars` via
//! `ExprSessionVars`), the read-only sequence operator (`InfoSchemaV2` sequence lookup for
//! `LASTVAL`; write methods `GetSequenceNextVal`/`SetSequenceVal` are blocked-by:X), the
//! read-only advisory-lock provider (`RELEASE_LOCK`/`RELEASE_ALL_LOCKS` return `false`/`0` on an
//! always-empty session lock map; write-path `GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK` are
//! blocked-by:X), and the non-blocking restricted SQL executor (`PrefetchedOnlySqlExecutor`,
//! backed by compile-time or per-operator async prefetch for `TIDB_DECODE_SQL_DIGESTS`, `#1526`).

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::contextutil::{PlanCacheTracker, SQLWarn, WarnAppender, WarnHandler};
use tidb_base::gofmt::Arg;
use tidb_base::gostd::time::{Location, Time};
use tidb_base::mysql::{PrivilegeType, SQLMode};
use tidb_kv::kv::Storage;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::model::CIStr;
use tidb_privilege::PrivilegeManagerRef;
use tidb_sessionctx::errctx;
use tidb_sessionctx::exprctx::{
    BuildContext, EvalContext as EvalContextTrait, EvalContextRef, ExprContext as ExprContextTrait,
    MysqlRngRef, OptPropAdvisoryLock, OptPropCurrentUser, OptPropDDLOwnerInfo, OptPropInfoSchema,
    OptPropKVStore, OptPropPrivilegeChecker, OptPropSQLExecutor, OptPropSequenceOperator,
    OptPropSessionVars, OptionalEvalPropKey, OptionalEvalPropKeySet, OptionalEvalPropProviderRef,
    ParamValues, StaticConvertibleEvalContext, StaticConvertibleEvalContextRef,
    StaticConvertibleExprContext, WarnHandlerRef, err_param_index_exceed_param_counts,
};
use tidb_sessionctx::expropt::{
    AdvisoryLockContext, CurrentUserPropProvider, DDLOwnerInfoProvider, ExprSessionVarsRef,
    InfoSchemaPropProvider, KVStorePropProvider, MetaOnlyInfoSchemaRef, PrefetchedOnlySqlExecutor,
    PrefetchedSqlDigests, PrivilegeChecker, PrivilegeCheckerProvider, SQLExecutorPropProvider,
    SQLExecutorRef, SequenceOperator, SequenceOperatorProvider, SequenceOperatorRef,
    new_advisory_lock_prop_provider, new_session_vars_provider,
};
use tidb_sessionctx::exprstatic;
use tidb_sessionctx::stmtctx::{StmtCacheKey, StmtCacheValue, StmtCells, StmtWarnSink};
use tidb_sessionctx::variable::expr_vars::ExprSessionVars;
use tidb_sessionctx::variable::names::{TiDBCurrentTS, Timestamp};
use tidb_sessionctx::variable::plan_cache_params::PlanCacheParamList;
use tidb_sessionctx::variable::sequence_state::SequenceState;
use tidb_sessionctx::variable::session::{SessionVars, SharedGlobalVarAccessor};
use tidb_sessionctx::variable::tidb_defs::{
    DefBlockEncryptionMode, DefDefaultWeekFormat, DefTimestamp, DefaultWeekFormat,
};
use tidb_sessionctx::variable::uservars::{UserVars, UserVarsReaderRef};
use tidb_types::context::Context as TypeContext;
use tidb_types::datum::Datum;

use tidb_sessiontxn::sctx::InfoSchemaRef;

/// Go `variable.BlockEncryptionMode`.
#[allow(non_upper_case_globals)]
const BlockEncryptionMode: &str = "block_encryption_mode";

/// Interns common constant session-variable strings as `Cow::Borrowed` so hot-path
/// `SessionView` construction avoids heap-allocating defaults on every statement.
// glue: zero-alloc interning for common static session variable values
fn cow_common_str(value: &str, common: &[&'static str]) -> Cow<'static, str> {
    if value.is_empty() {
        return Cow::Borrowed("");
    }
    for &c in common {
        if value == c {
            return Cow::Borrowed(c);
        }
    }
    Cow::Owned(value.to_owned())
}

const COMMON_REDACT_LOG: &[&str] = &["0", "OFF", "MARKER", "ON"];
const COMMON_CHARSETS: &[&str] = &["utf8mb4", "utf8", "latin1", "ascii", "binary"];
const COMMON_COLLATIONS: &[&str] = &[
    "utf8mb4_bin",
    "utf8mb4_general_ci",
    "utf8mb4_0900_ai_ci",
    "utf8mb4_unicode_ci",
    "utf8_bin",
    "utf8_general_ci",
    "latin1_bin",
    "ascii_bin",
    "binary",
];

/// What the expression context shares with the session for as long as the session keeps it: one
/// object, so that a view of the session, which is built for every statement, takes one
/// reference instead of one for each.
// glue: N2 (the session's own handles as sessionexpr reads them)
pub(crate) struct SessionHandles {
    // The cells shared with the session variables.
    user_vars: Arc<UserVars>,
    sequence_state: Arc<SequenceState>,
    plan_cache_params: Arc<Mutex<PlanCacheParamList>>,
    plan_column_id: Arc<AtomicI64>,
    rng: MysqlRngRef,
    global_vars_accessor: SharedGlobalVarAccessor,

    // The session's services.
    killer: Arc<SqlKiller>,
    store: Arc<dyn Storage>,
    prefetched_sql_digests: Arc<PrefetchedSqlDigests>,
}

impl SessionHandles {
    // glue: N2 (the handles of the session whose variables are `vars`)
    pub(crate) fn new(
        vars: &SessionVars,
        store: Arc<dyn Storage>,
        killer: Arc<SqlKiller>,
        prefetched_sql_digests: Arc<PrefetchedSqlDigests>,
    ) -> Arc<SessionHandles> {
        Arc::new(SessionHandles {
            user_vars: Arc::clone(&vars.state.user_vars),
            sequence_state: Arc::clone(&vars.sequence_state),
            plan_cache_params: vars.state.plan_cache_params.share(),
            plan_column_id: vars.state.plan_column_id.share(),
            rng: vars.state.rng.share(),
            global_vars_accessor: vars.global_vars_accessor.clone(),
            killer,
            store,
            prefetched_sql_digests,
        })
    }

    /// Whether these still are the cells of `vars` (its state can be replaced as a whole).
    // glue: N2 (identity of the cells shared with the session variables)
    pub(crate) fn are_of(&self, vars: &SessionVars) -> bool {
        Arc::ptr_eq(&self.user_vars, &vars.state.user_vars)
            && Arc::ptr_eq(&self.sequence_state, &vars.sequence_state)
            && vars.state.plan_cache_params.is(&self.plan_cache_params)
            && vars.state.plan_column_id.is(&self.plan_column_id)
            && vars.state.rng.is(&self.rng)
            && self.global_vars_accessor.is(&vars.global_vars_accessor)
    }
}

/// What the expression context reads of the session (Go's `sctx sessionctx.Context`, read
/// through `GetSessionVars()` and the session's methods): see the module doc for the three
/// layers.
// glue: N2 (the session as sessionexpr reads it: snapshot, shared cells, statement handles)
pub struct SessionView {
    // The scalar session variables, as of the view's build.
    sql_mode: SQLMode,
    current_db: Arc<str>,
    max_allowed_packet: u64,
    enable_redact_log: Cow<'static, str>,
    /// `GetSystemVar(DefaultWeekFormat)` (value, found).
    default_week_format: (Cow<'static, str>, bool),
    div_precision_increment: i64,
    charset_info: (Cow<'static, str>, Cow<'static, str>),
    default_collation_for_utf8mb4: Cow<'static, str>,
    /// `GetSystemVar(BlockEncryptionMode)` (Go ignores whether it is found).
    block_encryption_mode: Cow<'static, str>,
    sysdate_is_now: bool,
    noop_funcs_mode: i64,
    windowing_use_high_precision: bool,
    group_concat_max_len: u64,
    connection_id: u64,
    last_found_rows: u64,
    max_execution_time: u64,
    hint_resource_group_name: String,
    user: Option<UserIdentity>,
    active_roles: Vec<RoleIdentity>,
    privilege_manager: Option<PrivilegeManagerRef>,
    /// The session's `timestamp` variable when it is set (`SET timestamp = ...`); `None` is
    /// the default, whose value is the current time.
    timestamp: Option<String>,
    /// `GetPlanCtx().GetReadonlyUserVarMap()`: the user variables the preprocessor found
    /// read-only in this statement (`None` when empty, avoiding `HashSet` clones).
    readonly_user_vars: Option<Arc<HashSet<String>>>,

    // The statement context (`SessionVars.StmtCtx`).
    ctx_id: u64,
    type_ctx: TypeContext,
    err_ctx: errctx::Context,
    in_show_warning: bool,
    prev_last_insert_id: u64,
    prev_affected_rows: i64,
    warn_sink: Arc<StmtWarnSink>,
    plan_cache_tracker: Arc<PlanCacheTracker>,
    stmt_cells: Arc<StmtCells>,
    in_dml: bool,
    mem_tracker: Option<Arc<tidb_memory::Tracker>>,
    /// `SessionVars.TxnCtx.StartTS` for `@@tidb_current_ts`. Changes within the statement when its
    /// transaction starts, after planning; `SessCtx::expr_ctx` then updates it here (Go reads
    /// the field through the session) instead of building another view.
    tidb_current_ts: AtomicU64,

    session: Arc<SessionHandles>,
    info_schema: InfoSchemaRef,
    domain_info_schema: InfoSchemaRef,
}

impl SessionView {
    /// The view of the session whose variables are `vars`, read-only variable map
    /// `readonly_user_vars`, store `store` and InfoSchemas (`GetInfoSchema()`,
    /// `GetDomainInfoSchema()`).
    // glue: N2 (builds the view of the session sessionexpr reads)
    pub fn new(
        vars: &SessionVars,
        readonly_user_vars: &HashSet<String>,
        store: Arc<dyn Storage>,
        info_schema: InfoSchemaRef,
        domain_info_schema: InfoSchemaRef,
        killer: Arc<SqlKiller>,
    ) -> SessionView {
        let readonly =
            (!readonly_user_vars.is_empty()).then(|| Arc::new(readonly_user_vars.clone()));
        let current_db: Arc<str> = Arc::from(vars.current_db.as_str());
        Self::new_shared(
            vars,
            current_db,
            readonly,
            SessionHandles::new(
                vars,
                store,
                killer,
                Arc::new(PrefetchedSqlDigests::new_compile_only()),
            ),
            info_schema,
            domain_info_schema,
            None,
        )
    }

    /// Hot-path constructor sharing pre-interned `current_db` and optional `readonly_user_vars`.
    // glue: zero-clone SessionView constructor for SessCtx hot path
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_shared(
        vars: &SessionVars,
        current_db: Arc<str>,
        readonly_user_vars: Option<Arc<HashSet<String>>>,
        session: Arc<SessionHandles>,
        info_schema: InfoSchemaRef,
        domain_info_schema: InfoSchemaRef,
        privilege_manager: Option<PrivilegeManagerRef>,
    ) -> SessionView {
        let sc = vars.stmt_ctx();
        let timestamp = vars
            .get_system_var_ref(Timestamp)
            .filter(|v| *v != DefTimestamp)
            .map(str::to_owned);
        let default_week_format = match vars.get_system_var_ref(DefaultWeekFormat) {
            Some(v) => (cow_common_str(v, &[DefDefaultWeekFormat]), true),
            None => (Cow::Borrowed(""), false),
        };
        let block_encryption_mode = match vars.get_system_var_ref(BlockEncryptionMode) {
            Some(v) => cow_common_str(v, &[DefBlockEncryptionMode]),
            None => Cow::Borrowed(""),
        };
        let (cs, coll) = vars.get_charset_info_ref();
        let hint_resource_group_name = if sc.stmt_hints.has_resource_group {
            sc.stmt_hints.resource_group.clone()
        } else {
            sc.resource_group_name.clone()
        };
        SessionView {
            sql_mode: SQLMode(vars.sql_mode),
            current_db,
            max_allowed_packet: vars.max_allowed_packet,
            enable_redact_log: cow_common_str(&vars.enable_redact_log, COMMON_REDACT_LOG),
            default_week_format,
            div_precision_increment: vars.get_div_precision_increment(),
            charset_info: (
                cow_common_str(cs, COMMON_CHARSETS),
                cow_common_str(coll, COMMON_COLLATIONS),
            ),
            default_collation_for_utf8mb4: cow_common_str(
                &vars.default_collation_for_utf8mb4,
                COMMON_COLLATIONS,
            ),
            block_encryption_mode,
            sysdate_is_now: vars.sysdate_is_now,
            noop_funcs_mode: vars.noop_funcs_mode,
            windowing_use_high_precision: vars.windowing_use_high_precision,
            group_concat_max_len: vars.group_concat_max_len,
            connection_id: vars.connection_id,
            last_found_rows: vars.last_found_rows,
            max_execution_time: vars.get_max_execution_time(),
            hint_resource_group_name,
            user: vars.user.clone(),
            active_roles: vars.active_roles.clone(),
            privilege_manager,
            timestamp,
            readonly_user_vars,
            ctx_id: sc.ctx_id(),
            type_ctx: sc.type_ctx(),
            err_ctx: sc.err_ctx(),
            in_show_warning: sc.in_show_warning,
            prev_last_insert_id: sc.prev_last_insert_id,
            prev_affected_rows: sc.prev_affected_rows,
            warn_sink: sc.warn_appender(),
            plan_cache_tracker: Arc::clone(&sc.plan_cache_tracker),
            stmt_cells: sc.cells(),
            in_dml: sc.in_insert_stmt || sc.in_update_stmt || sc.in_delete_stmt,
            mem_tracker: sc.mem_tracker.clone(),
            tidb_current_ts: AtomicU64::new(vars.state.txn_ctx.start_ts),
            session,
            info_schema,
            domain_info_schema,
        }
    }

    /// Takes over the start timestamp of the statement's transaction (see the field).
    // glue: Go reads SessionVars.TxnCtx.StartTS through the session
    pub(crate) fn follow_current_ts(&self, vars: &SessionVars) {
        let ts = vars.state.txn_ctx.start_ts;
        if self.tidb_current_ts.load(Ordering::SeqCst) != ts {
            self.tidb_current_ts.store(ts, Ordering::SeqCst);
        }
    }

    /// Returns `true` iff every snapshot field in `self` still matches the live session state,
    /// allowing `SessCtx::expr_ctx` to hand out a cached `Arc<ExprContext>` with zero allocations.
    // glue: zero-alloc freshness check for per-statement ExprContext reuse
    pub(crate) fn matches_session(
        &self,
        vars: &SessionVars,
        info_schema: &InfoSchemaRef,
        domain_info_schema: &InfoSchemaRef,
        privilege_manager: Option<&PrivilegeManagerRef>,
    ) -> bool {
        // Exhaustive destructure (intentionally no `..`) so any newly added `SessionView`
        // field fails to compile here until it is either checked below or explicitly classified
        // as an invariant handle.
        let Self {
            sql_mode,
            current_db,
            max_allowed_packet,
            enable_redact_log,
            default_week_format,
            div_precision_increment,
            charset_info,
            default_collation_for_utf8mb4,
            block_encryption_mode,
            sysdate_is_now,
            noop_funcs_mode,
            windowing_use_high_precision,
            group_concat_max_len,
            connection_id,
            last_found_rows,
            max_execution_time,
            hint_resource_group_name,
            user,
            active_roles,
            privilege_manager: view_privilege_manager,
            timestamp,
            readonly_user_vars,
            ctx_id,
            type_ctx,
            err_ctx,
            in_show_warning,
            prev_last_insert_id,
            prev_affected_rows,
            plan_cache_tracker,
            in_dml,
            mem_tracker,
            info_schema: view_info_schema,
            domain_info_schema: view_domain_info_schema,
            // Per-StmtCtx shared handles: `ctx_id` changes whenever `StmtCtx` is replaced.
            warn_sink: _,
            stmt_cells: _,
            // Follows the session: updated by `follow_current_ts` after a match.
            tidb_current_ts: _,
            session,
        } = self;

        let sc = vars.stmt_ctx();
        let live_rg = if sc.stmt_hints.has_resource_group {
            sc.stmt_hints.resource_group.as_str()
        } else {
            sc.resource_group_name.as_str()
        };
        let pm_matches = match (view_privilege_manager, privilege_manager) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        };
        if *ctx_id != sc.ctx_id()
            || !session.are_of(vars)
            || !Arc::ptr_eq(view_info_schema, info_schema)
            || !Arc::ptr_eq(view_domain_info_schema, domain_info_schema)
            || !pm_matches
            || readonly_user_vars.is_some()
            || *sql_mode != SQLMode(vars.sql_mode)
            || current_db.as_ref() != vars.current_db
            || *max_allowed_packet != vars.max_allowed_packet
            || enable_redact_log.as_ref() != vars.enable_redact_log
            || *div_precision_increment != vars.get_div_precision_increment()
            || default_collation_for_utf8mb4.as_ref() != vars.default_collation_for_utf8mb4
            || *sysdate_is_now != vars.sysdate_is_now
            || *noop_funcs_mode != vars.noop_funcs_mode
            || *windowing_use_high_precision != vars.windowing_use_high_precision
            || *group_concat_max_len != vars.group_concat_max_len
            || *connection_id != vars.connection_id
            || *last_found_rows != vars.last_found_rows
            || *max_execution_time != vars.get_max_execution_time()
            || hint_resource_group_name.as_str() != live_rg
            || user != &vars.user
            || active_roles != &vars.active_roles
            || *in_show_warning != sc.in_show_warning
            || *prev_last_insert_id != sc.prev_last_insert_id
            || *prev_affected_rows != sc.prev_affected_rows
            || *in_dml != (sc.in_insert_stmt || sc.in_update_stmt || sc.in_delete_stmt)
            || !Arc::ptr_eq(plan_cache_tracker, &sc.plan_cache_tracker)
        {
            return false;
        }
        let tc = sc.type_ctx();
        if type_ctx.flags() != tc.flags()
            || !Arc::ptr_eq(&type_ctx.location(), &tc.location())
            || err_ctx.level_map() != sc.err_ctx().level_map()
        {
            return false;
        }
        let mem_matches = match (mem_tracker, &sc.mem_tracker) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        };
        if !mem_matches {
            return false;
        }
        let dwf_matches = match vars.get_system_var_ref(DefaultWeekFormat) {
            Some(v) => default_week_format.1 && default_week_format.0.as_ref() == v,
            None => !default_week_format.1,
        };
        if !dwf_matches {
            return false;
        }
        let bem = vars.get_system_var_ref(BlockEncryptionMode).unwrap_or("");
        if block_encryption_mode.as_ref() != bem {
            return false;
        }
        let ts = vars
            .get_system_var_ref(Timestamp)
            .filter(|v| *v != DefTimestamp);
        if timestamp.as_deref() != ts {
            return false;
        }
        let (cs, coll) = vars.get_charset_info_ref();
        charset_info.0.as_ref() == cs && charset_info.1.as_ref() == coll
    }
}

impl ExprSessionVars for SessionView {
    // glue: N2 narrow interface over SessionView
    fn prev_last_insert_id(&self) -> u64 {
        self.prev_last_insert_id
    }

    // glue: N2 narrow interface over SessionView
    fn prev_affected_rows(&self) -> i64 {
        self.prev_affected_rows
    }

    // glue: N2 narrow interface over SessionView
    fn set_last_insert_id(&self, insert_id: u64) {
        self.stmt_cells.set_last_insert_id(insert_id);
    }

    // glue: N2 narrow interface over SessionView
    fn user_vars(&self) -> Arc<UserVars> {
        Arc::clone(&self.session.user_vars)
    }

    // glue: N2 narrow interface over SessionView
    fn get_system_var(&self, name: &str) -> (String, bool) {
        if name.eq_ignore_ascii_case(DefaultWeekFormat) {
            return (
                self.default_week_format.0.as_ref().to_owned(),
                self.default_week_format.1,
            );
        }
        if name.eq_ignore_ascii_case(BlockEncryptionMode) {
            return (self.block_encryption_mode.as_ref().to_owned(), true);
        }
        if name.eq_ignore_ascii_case(Timestamp) {
            return match &self.timestamp {
                Some(ts) => (ts.clone(), true),
                None => (DefTimestamp.to_owned(), true),
            };
        }
        if name.eq_ignore_ascii_case(TiDBCurrentTS) {
            return (
                self.tidb_current_ts.load(Ordering::SeqCst).to_string(),
                true,
            );
        }
        (String::new(), false)
    }

    // glue: N2 narrow interface over SessionView
    fn get_charset_info(&self) -> (String, String) {
        (
            self.charset_info.0.as_ref().to_owned(),
            self.charset_info.1.as_ref().to_owned(),
        )
    }

    // glue: N2 narrow interface over SessionView
    fn get_or_store_stmt_cache(&self, key: StmtCacheKey, value: StmtCacheValue) -> StmtCacheValue {
        self.stmt_cells.get_or_store_stmt_cache(key, value)
    }

    // glue: N2 narrow interface over SessionView (for doSleep)
    fn handle_sleep_kill(&self) -> bool {
        if self.session.killer.handle_signal().is_err() {
            let no_tables = self.stmt_cells.has_no_table_ids();
            if no_tables && !self.in_dml {
                self.session.killer.reset();
            }
            return true;
        }
        false
    }

    // glue: N2 narrow interface over SessionView (offload SLEEP off Tokio async worker threads)
    fn run_sleep_blocking(&self, f: &mut dyn FnMut() -> bool) -> bool {
        if let Ok(handle) = tokio::runtime::Handle::try_current()
            && handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
        {
            return tidb_runtime::block_in_place("sleep", f);
        }
        f()
    }

    // glue: N2 narrow interface over SessionView (lazy read via SharedGlobalVarAccessor)
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        self.session.global_vars_accessor.get_global_sys_var(name)
    }

    // glue: N2 narrow interface over SessionView (for StmtCtx.MemTracker)
    fn mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>> {
        self.mem_tracker.clone()
    }

    // glue: N2 narrow interface over SessionView (read-only compute node has no CurrInsertValues;
    // the DML write path / block X `INSERT ... ON DUPLICATE KEY UPDATE` executor would wire this)
    fn curr_insert_values(&self) -> Option<tidb_chunk::Row<'_>> {
        None
    }

    // glue: N2 narrow interface over SessionView (for ConnectionID)
    fn connection_id(&self) -> u64 {
        self.connection_id
    }

    // glue: N2 narrow interface over SessionView (for LastFoundRows)
    fn last_found_rows(&self) -> u64 {
        self.last_found_rows
    }

    // glue: N2 narrow interface over SessionView (for CURRENT_RESOURCE_GROUP)
    fn hint_resource_group_name(&self) -> String {
        self.hint_resource_group_name.clone()
    }

    // glue: N2 narrow interface over SessionView (for GetMaxExecutionTime)
    fn max_execution_time(&self) -> u64 {
        self.max_execution_time
    }

    // glue: N2 narrow interface over SessionView (for SessionVars.User)
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }

    // glue: N2 narrow interface over SessionView (for SessionVars.SequenceState)
    fn sequence_state(&self) -> Arc<SequenceState> {
        Arc::clone(&self.session.sequence_state)
    }
}

/// ExprContext implements `ExprContext`
pub struct ExprContext {
    sctx: Arc<SessionView>,
    eval_ctx: Arc<EvalContext>,
}

/// NewExprContext creates a new ExprContext.
///
/// Go builds it once per session; here the session builds it from the [`SessionView`] each
/// time it hands the context out (module doc).
// go: NewExprContext L2 (built per statement over a view of the session, N2)
pub fn new_expr_context(sctx: SessionView) -> Arc<ExprContext> {
    let kv_store_prop = new_kv_store_prop(Arc::clone(&sctx.session.store));
    new_expr_context_with_kv_store_prop(sctx, kv_store_prop)
}

/// Builds the session-scoped `KVStorePropProvider` once per `SessCtx` so per-statement
/// `ExprContext` construction reuses it via `Arc::clone` instead of allocating two `Arc`s.
// glue: session-scoped KVStorePropProvider (store is immutable for the session lifetime)
pub(crate) fn new_kv_store_prop(store: Arc<dyn Storage>) -> OptionalEvalPropProviderRef {
    Arc::new(KVStorePropProvider(Arc::new(move || Arc::clone(&store))))
}

/// Hot-path constructor reusing the session's pre-built `kv_store_prop`.
// glue: NewExprContext reusing session-scoped KVStorePropProvider
pub(crate) fn new_expr_context_with_kv_store_prop(
    sctx: SessionView,
    kv_store_prop: OptionalEvalPropProviderRef,
) -> Arc<ExprContext> {
    let sctx = Arc::new(sctx);
    Arc::new(ExprContext {
        eval_ctx: new_eval_context_with_kv_store_prop(Arc::clone(&sctx), kv_store_prop),
        sctx,
    })
}

impl ExprContext {
    /// IntoStatic turns the ExprContext into a ExprContext.
    // go: ExprContext.IntoStatic L1
    pub fn into_static(&self) -> Arc<exprstatic::ExprContext> {
        exprstatic::make_expr_context_static(self)
    }

    /// The `*EvalContext` Go embeds.
    // glue: Go struct embedding of *EvalContext
    pub fn eval(&self) -> &Arc<EvalContext> {
        &self.eval_ctx
    }

    /// Underlying `SessionView` snapshot held by this context.
    // glue: inspect cached SessionView freshness in SessCtx::expr_ctx
    pub(crate) fn sctx(&self) -> &SessionView {
        &self.sctx
    }
}

impl BuildContext for ExprContext {
    /// GetEvalCtx returns the EvalContext.
    // go: ExprContext.GetEvalCtx L1
    fn get_eval_ctx(&self) -> EvalContextRef {
        Arc::clone(&self.eval_ctx) as EvalContextRef
    }

    /// GetCharsetInfo gets charset and collation for current context.
    // go: ExprContext.GetCharsetInfo L1
    fn get_charset_info(&self) -> (String, String) {
        (
            self.sctx.charset_info.0.as_ref().to_owned(),
            self.sctx.charset_info.1.as_ref().to_owned(),
        )
    }

    /// GetDefaultCollationForUTF8MB4 returns the default collation of UTF8MB4.
    // go: ExprContext.GetDefaultCollationForUTF8MB4 L1
    fn get_default_collation_for_utf8mb4(&self) -> String {
        self.sctx.default_collation_for_utf8mb4.as_ref().to_owned()
    }

    /// GetBlockEncryptionMode returns the variable block_encryption_mode
    // go: ExprContext.GetBlockEncryptionMode L1
    fn get_block_encryption_mode(&self) -> String {
        self.sctx.block_encryption_mode.as_ref().to_owned()
    }

    /// GetSysdateIsNow returns a bool to determine whether Sysdate is an alias of Now function.
    /// It is the value of variable `tidb_sysdate_is_now`.
    // go: ExprContext.GetSysdateIsNow L1
    fn get_sysdate_is_now(&self) -> bool {
        self.sctx.sysdate_is_now
    }

    /// GetNoopFuncsMode returns the noop function mode: OFF/ON/WARN values as 0/1/2.
    // go: ExprContext.GetNoopFuncsMode L1
    fn get_noop_funcs_mode(&self) -> i64 {
        self.sctx.noop_funcs_mode
    }

    /// Rng is used to generate random values.
    // go: ExprContext.Rng L1
    fn rng(&self) -> MysqlRngRef {
        Arc::clone(&self.sctx.session.rng)
    }

    /// IsUseCache indicates whether to cache the build expression in plan cache.
    /// If SetSkipPlanCache is invoked, it should return false.
    // go: ExprContext.IsUseCache L1
    fn is_use_cache(&self) -> bool {
        self.sctx.plan_cache_tracker.use_cache()
    }

    /// SetSkipPlanCache sets to skip the plan cache and records the reason.
    // go: ExprContext.SetSkipPlanCache L1
    fn set_skip_plan_cache(&self, reason: &str) {
        self.sctx.plan_cache_tracker.set_skip_plan_cache(reason);
    }

    /// AllocPlanColumnID allocates column id for plan.
    // go: ExprContext.AllocPlanColumnID L1
    fn alloc_plan_column_id(&self) -> i64 {
        // SessionVars.AllocPlanColumnID: Go's atomic.Int64.Add wraps on overflow.
        self.sctx
            .session
            .plan_column_id
            .fetch_add(1, Ordering::SeqCst)
            .wrapping_add(1)
    }

    /// IsInNullRejectCheck returns whether the expression is in null reject check.
    // go: ExprContext.IsInNullRejectCheck L1
    fn is_in_null_reject_check(&self) -> bool {
        false
    }

    /// IsConstantPropagateCheck returns whether the ctx is in constant propagate check.
    // go: ExprContext.IsConstantPropagateCheck L1
    fn is_constant_propagate_check(&self) -> bool {
        false
    }

    /// ConnectionID indicates the connection ID of the current session.
    /// If the context is not in a session, it should return 0.
    // go: ExprContext.ConnectionID L1
    fn connection_id(&self) -> u64 {
        self.sctx.connection_id
    }

    /// IsReadonlyUserVar checks whether the user variable is readonly.
    // go: ExprContext.IsReadonlyUserVar L1
    fn is_readonly_user_var(&self, name: &str) -> bool {
        self.sctx
            .readonly_user_vars
            .as_ref()
            .is_some_and(|set| set.contains(name))
    }
}

impl ExprContextTrait for ExprContext {
    /// GetWindowingUseHighPrecision determines whether to compute window operations without
    /// loss of precision. see
    /// https://dev.mysql.com/doc/refman/8.0/en/window-function-optimization.html for more
    /// details.
    // go: ExprContext.GetWindowingUseHighPrecision L1
    fn get_windowing_use_high_precision(&self) -> bool {
        self.sctx.windowing_use_high_precision
    }

    /// GetGroupConcatMaxLen returns the value of the 'group_concat_max_len' system variable.
    // go: ExprContext.GetGroupConcatMaxLen L1
    fn get_group_concat_max_len(&self) -> u64 {
        self.sctx.group_concat_max_len
    }
}

impl StaticConvertibleExprContext for ExprContext {
    /// GetStaticConvertibleEvalContext implements context.StaticConvertibleExprContext.
    // go: ExprContext.GetStaticConvertibleEvalContext L1
    fn get_static_convertible_eval_context(&self) -> StaticConvertibleEvalContextRef {
        Arc::clone(&self.eval_ctx) as StaticConvertibleEvalContextRef
    }

    /// GetPlanCacheTracker implements context.StaticConvertibleExprContext.
    // go: ExprContext.GetPlanCacheTracker L1
    fn get_plan_cache_tracker(&self) -> Arc<PlanCacheTracker> {
        Arc::clone(&self.sctx.plan_cache_tracker)
    }

    /// GetLastPlanColumnID implements context.StaticConvertibleExprContext.
    // go: ExprContext.GetLastPlanColumnID L1
    fn get_last_plan_column_id(&self) -> i64 {
        self.sctx.session.plan_column_id.load(Ordering::SeqCst)
    }
}

/// Bitmask of all 9 optional eval properties exposed by `sessionexpr::EvalContext` (#658 PR-c).
const ALL_SESSION_PROP_KEYS: OptionalEvalPropKeySet = OptionalEvalPropKeySet(
    (1u64 << OptPropCurrentUser.0)
        | (1u64 << OptPropSessionVars.0)
        | (1u64 << OptPropInfoSchema.0)
        | (1u64 << OptPropKVStore.0)
        | (1u64 << OptPropSQLExecutor.0)
        | (1u64 << OptPropSequenceOperator.0)
        | (1u64 << OptPropAdvisoryLock.0)
        | (1u64 << OptPropDDLOwnerInfo.0)
        | (1u64 << OptPropPrivilegeChecker.0),
);

/// EvalContext implements the `expression.EvalContext` interface to provide evaluation
/// context in session.
///
/// The 5 session-dependent optional property providers (`CurrentUser`, `SessionVars`,
/// `InfoSchema`, `SequenceOperator`, `PrivilegeChecker`) are initialized lazily via `OnceLock`
/// on first `get_optional_prop_provider` call so ordinary OLTP queries avoid ~9–11 heap `Arc`
/// allocations per statement while preserving exact `get_optional_prop_set` and provider
/// semantics (#658 PR-c).
pub struct EvalContext {
    sctx: Arc<SessionView>,
    kv_store_prop: OptionalEvalPropProviderRef,
    lazy_sql_executor: OnceLock<OptionalEvalPropProviderRef>,
    lazy_current_user: OnceLock<OptionalEvalPropProviderRef>,
    lazy_session_vars: OnceLock<OptionalEvalPropProviderRef>,
    lazy_info_schema: OnceLock<OptionalEvalPropProviderRef>,
    lazy_sequence_operator: OnceLock<OptionalEvalPropProviderRef>,
    lazy_privilege_checker: OnceLock<OptionalEvalPropProviderRef>,
}

/// NewEvalContext creates a new EvalContext.
///
/// All nine providers are registered; two of them (advisory locks, restricted SQL executor)
/// answer a boundary error when taken, and the sequence operator answers read-only ID lookups
/// while returning a write-path boundary error for `NEXTVAL`/`SETVAL` (module doc, spec §8.3).
// go: NewEvalContext L2 (advisory lock and restricted SQL executor answer a boundary error: spec §8.3)
pub fn new_eval_context(sctx: Arc<SessionView>) -> Arc<EvalContext> {
    let kv_store_prop = new_kv_store_prop(Arc::clone(&sctx.session.store));
    new_eval_context_with_kv_store_prop(sctx, kv_store_prop)
}

// glue: NewEvalContext reusing session-scoped KVStorePropProvider and lazy session-dependent providers (#658 PR-c)
fn new_eval_context_with_kv_store_prop(
    sctx: Arc<SessionView>,
    kv_store_prop: OptionalEvalPropProviderRef,
) -> Arc<EvalContext> {
    Arc::new(EvalContext {
        sctx,
        kv_store_prop,
        lazy_sql_executor: OnceLock::new(),
        lazy_current_user: OnceLock::new(),
        lazy_session_vars: OnceLock::new(),
        lazy_info_schema: OnceLock::new(),
        lazy_sequence_operator: OnceLock::new(),
        lazy_privilege_checker: OnceLock::new(),
    })
}

/// Per-session `PrivilegeChecker` backed by [`SessionView`]'s `privilege_manager` and
/// `active_roles` (matches Go `EvalContext.RequestVerification` / `RequestDynamicVerification`
/// without creating an `Arc` cycle between `EvalContext` and its optional prop providers).
// glue: per-session PrivilegeChecker backed by SessionView (no Arc cycle)
struct SessionPrivilegeChecker(Arc<SessionView>);

impl PrivilegeChecker for SessionPrivilegeChecker {
    // glue: delegates to SessionView privilege_manager / active_roles (matches EvalContext.RequestVerification)
    fn request_verification(
        &self,
        db: &str,
        table: &str,
        column: &str,
        priv_: PrivilegeType,
    ) -> bool {
        match &self.0.privilege_manager {
            Some(checker) => {
                checker.request_verification(&self.0.active_roles, db, table, column, priv_)
            }
            None => true,
        }
    }

    // glue: delegates to SessionView privilege_manager / active_roles (matches EvalContext.RequestDynamicVerification)
    fn request_dynamic_verification(&self, priv_name: &str, grantable: bool) -> bool {
        match &self.0.privilege_manager {
            Some(checker) => {
                checker.request_dynamic_verification(&self.0.active_roles, priv_name, grantable)
            }
            None => true,
        }
    }
}

/// The providers of `NewEvalContext` that do not depend on the session: built once and
/// shared by every context (Go builds them once per session, with its `ExprContext`; the
/// session's context is built per use here, N2, so they would be allocated for every use).
///
/// The read-only advisory-lock provider (`RELEASE_*` returns `false`/`0`,
/// `GET_LOCK`/`IS_FREE_LOCK`/`IS_USED_LOCK` return `blocked-by:X`) and the DDL owner answer
/// (always `false` on tidb-rs) are stateless and remain shared.
// glue: the session-independent providers of NewEvalContext, shared (perf, N2); a provider leaves this set when ported
struct FixedProps {
    advisory_lock: OptionalEvalPropProviderRef,
    ddl_owner: OptionalEvalPropProviderRef,
}

/// Read-only `expropt.AdvisoryLockContext` for `OptPropAdvisoryLock`:
/// - `GET_LOCK`, `IS_FREE_LOCK`, and `IS_USED_LOCK` require pessimistic writes to
///   `mysql.advisory_locks` and are permanently refused with `ERROR 1235` (`blocked-by:X`).
/// - `RELEASE_LOCK` and `RELEASE_ALL_LOCKS` only inspect the session's in-memory lock map;
///   since `GET_LOCK` is `X`, this session never holds a lock, so Go's exact results are
///   `false` / `0`.
// glue: read-only AdvisoryLockContext (GET_LOCK/IS_USED_LOCK write-path X; RELEASE_* always empty)
struct ReadOnlyAdvisoryLockCtx;

impl AdvisoryLockContext for ReadOnlyAdvisoryLockCtx {
    // glue: blocked-by:X (GET_LOCK writes to mysql.advisory_locks; Go session.GetAdvisoryLock)
    fn get_advisory_lock(&self, _name: &str, _timeout: i64) -> Result<(), Error> {
        Err(blocked(
            "X",
            "advisory locks (GET_LOCK writes to mysql.advisory_locks)",
        ))
    }

    // glue: blocked-by:X (IS_FREE_LOCK / IS_USED_LOCK write to mysql.advisory_locks; Go session.IsUsedAdvisoryLock)
    fn is_used_advisory_lock(&self, _name: &str) -> Result<u64, Error> {
        Err(blocked(
            "X",
            "advisory locks (IS_FREE_LOCK / IS_USED_LOCK write to mysql.advisory_locks)",
        ))
    }

    // glue: delegates to SessionCore::release_advisory_lock_readonly (always-empty lock map: GET_LOCK is X)
    fn release_advisory_lock(&self, name: &str) -> bool {
        crate::session::SessionCore::release_advisory_lock_readonly(name)
    }

    // glue: delegates to SessionCore::release_all_advisory_locks_readonly (always-empty lock map: GET_LOCK is X)
    fn release_all_advisory_locks(&self) -> i64 {
        crate::session::SessionCore::release_all_advisory_locks_readonly()
    }
}

static FIXED_PROPS: std::sync::LazyLock<FixedProps> = std::sync::LazyLock::new(|| FixedProps {
    advisory_lock: Arc::new(new_advisory_lock_prop_provider(Arc::new(
        ReadOnlyAdvisoryLockCtx,
    ))),
    ddl_owner: Arc::new(DDLOwnerInfoProvider(Arc::new(
        crate::session::SessionCore::is_ddl_owner_readonly,
    ))),
});

impl EvalContext {
    /// Sctx returns the innert session context (here the view of the session the context
    /// was built from, module doc).
    // go: EvalContext.Sctx L2 (the view of the session, N2)
    pub fn sctx(&self) -> &SessionView {
        &self.sctx
    }

    /// IntoStatic turns the EvalContext into a EvalContext.
    // go: EvalContext.IntoStatic L1
    pub fn into_static(self: &Arc<Self>) -> Arc<exprstatic::EvalContext> {
        exprstatic::make_eval_context_static(&(Arc::clone(self) as StaticConvertibleEvalContextRef))
    }
}

impl WarnAppender for EvalContext {
    /// AppendWarning append warnings to the context.
    // go: EvalContext.AppendWarning L1
    fn append_warning(&self, err: Error) {
        self.sctx.warn_sink.handler().append_warning(err);
    }

    /// AppendNote appends notes to the context.
    // go: EvalContext.AppendNote L1
    fn append_note(&self, err: Error) {
        self.sctx.warn_sink.handler().append_note(err);
    }
}

impl WarnHandler for EvalContext {
    /// WarningCount gets warning count.
    // go: EvalContext.WarningCount L1
    fn warning_count(&self) -> i64 {
        // StmtCtx.WarningCount(): 0 while SHOW WARNINGS runs.
        if self.sctx.in_show_warning {
            return 0;
        }
        i64::from(self.sctx.warn_sink.with_handler(|h| h.warning_count()) as u16)
    }

    /// TruncateWarnings truncates warnings begin from start and returns the truncated warnings.
    // go: EvalContext.TruncateWarnings L1
    fn truncate_warnings(&self, start: i64) -> Vec<SQLWarn> {
        self.sctx.warn_sink.handler().truncate_warnings(start)
    }

    /// CopyWarnings copies the warnings to dst
    // go: EvalContext.CopyWarnings L1
    fn copy_warnings(&self, dst: Vec<SQLWarn>) -> Vec<SQLWarn> {
        self.sctx.warn_sink.handler().copy_warnings(dst)
    }
}

impl ParamValues for EvalContext {
    /// GetParamValue returns the value of the parameter by index.
    // go: EvalContext.GetParamValue L1
    fn get_param_value(&self, idx: i64) -> Result<Datum, Error> {
        let params = self.sctx.session.plan_cache_params.lock();
        let params = params.all_param_values();
        // Go indexes with an int that is never negative here; a negative index is out of
        // range too.
        match usize::try_from(idx).ok().and_then(|i| params.get(i)) {
            Some(d) => Ok(d.clone()),
            None => Err(err_param_index_exceed_param_counts()),
        }
    }
}

impl EvalContextTrait for EvalContext {
    /// CtxID returns the context id.
    // go: EvalContext.CtxID L1
    fn ctx_id(&self) -> u64 {
        self.sctx.ctx_id
    }

    /// SQLMode returns the sql mode
    // go: EvalContext.SQLMode L1
    fn sql_mode(&self) -> SQLMode {
        self.sctx.sql_mode
    }

    /// TypeCtx returns the types.Context
    ///
    /// Go's `intest` assertion `exprctx.AssertLocationWithSessionVars` is not made: the
    /// statement context's location is set by `ResetContextOfStmt` only, so a session that
    /// has not run a statement has the zero context's UTC (the stand-in `StatementContext`,
    /// as in the Rust `assert_location_with_session_vars`).
    // go: EvalContext.TypeCtx L2 (the intest location assertion is not made)
    fn type_ctx(&self) -> TypeContext {
        self.sctx.type_ctx.clone()
    }
    // glue: borrowed TypeCtx accessor avoiding per-row Arc refcount bouncing
    fn type_ctx_ref(&self) -> std::borrow::Cow<'_, TypeContext> {
        std::borrow::Cow::Borrowed(&self.sctx.type_ctx)
    }

    /// ErrCtx returns the errctx.Context
    // go: EvalContext.ErrCtx L1
    fn err_ctx(&self) -> errctx::Context {
        self.sctx.err_ctx.clone()
    }

    /// Location returns the timezone info
    // go: EvalContext.Location L1
    fn location(&self) -> Arc<Location> {
        let tc = self.type_ctx();
        tc.location()
    }

    /// CurrentDB returns the current database name
    // go: EvalContext.CurrentDB L1
    fn current_db(&self) -> String {
        self.sctx.current_db.as_ref().to_owned()
    }

    /// CurrentTime returns the current time
    // go: EvalContext.CurrentTime L1
    fn current_time(&self) -> Result<Time, Error> {
        get_stmt_timestamp(Some(&self.sctx))
    }

    /// GetMaxAllowedPacket returns the value of the 'max_allowed_packet' system variable.
    // go: EvalContext.GetMaxAllowedPacket L1
    fn get_max_allowed_packet(&self) -> u64 {
        self.sctx.max_allowed_packet
    }

    /// GetTiDBRedactLog returns the value of the 'tidb_redact_log' system variable.
    // go: EvalContext.GetTiDBRedactLog L1
    fn get_tidb_redact_log(&self) -> String {
        self.sctx.enable_redact_log.as_ref().to_owned()
    }

    /// GetDefaultWeekFormatMode returns the value of the 'default_week_format' system variable.
    // go: EvalContext.GetDefaultWeekFormatMode L1
    fn get_default_week_format_mode(&self) -> String {
        let (mode, ok) = &self.sctx.default_week_format;
        if !ok || mode.is_empty() {
            return "0".to_owned();
        }
        mode.as_ref().to_owned()
    }

    /// GetDivPrecisionIncrement returns the specified value of DivPrecisionIncrement.
    // go: EvalContext.GetDivPrecisionIncrement L1
    fn get_div_precision_increment(&self) -> i64 {
        self.sctx.div_precision_increment
    }

    /// GetUserVarsReader returns the user variables.
    // go: EvalContext.GetUserVarsReader L1
    fn get_user_vars_reader(&self) -> UserVarsReaderRef {
        Arc::clone(&self.sctx.session.user_vars) as UserVarsReaderRef
    }

    /// GetOptionalPropSet gets the optional property set from context
    // go: EvalContext.GetOptionalPropSet L1
    fn get_optional_prop_set(&self) -> OptionalEvalPropKeySet {
        ALL_SESSION_PROP_KEYS
    }

    /// GetOptionalPropProvider gets the optional property provider by key
    // go: EvalContext.setOptionalProp L2 (lazy OnceLock init on first lookup replaces eager provider-map population)
    // go: EvalContext.GetOptionalPropProvider L1
    #[allow(non_upper_case_globals)]
    fn get_optional_prop_provider(
        &self,
        key: OptionalEvalPropKey,
    ) -> Option<OptionalEvalPropProviderRef> {
        match key {
            OptPropKVStore => Some(Arc::clone(&self.kv_store_prop)),
            OptPropSQLExecutor => Some(Arc::clone(self.lazy_sql_executor.get_or_init(|| {
                Arc::new(sql_executor_prop(Arc::clone(
                    &self.sctx.session.prefetched_sql_digests,
                )))
            }))),
            OptPropAdvisoryLock => Some(Arc::clone(&FIXED_PROPS.advisory_lock)),
            OptPropDDLOwnerInfo => Some(Arc::clone(&FIXED_PROPS.ddl_owner)),
            OptPropCurrentUser => {
                Some(Arc::clone(self.lazy_current_user.get_or_init(|| {
                    Arc::new(current_user_prop(Arc::clone(&self.sctx)))
                })))
            }
            OptPropSessionVars => Some(Arc::clone(self.lazy_session_vars.get_or_init(|| {
                Arc::new(new_session_vars_provider(
                    Arc::clone(&self.sctx) as ExprSessionVarsRef
                ))
            }))),
            OptPropInfoSchema => {
                Some(Arc::clone(self.lazy_info_schema.get_or_init(|| {
                    Arc::new(info_schema_prop(Arc::clone(&self.sctx)))
                })))
            }
            OptPropSequenceOperator => {
                Some(Arc::clone(self.lazy_sequence_operator.get_or_init(|| {
                    Arc::new(sequence_operator_prop(Arc::clone(&self.sctx)))
                })))
            }
            OptPropPrivilegeChecker => {
                Some(Arc::clone(self.lazy_privilege_checker.get_or_init(|| {
                    let priv_checker: Arc<dyn PrivilegeChecker> =
                        Arc::new(SessionPrivilegeChecker(Arc::clone(&self.sctx)));
                    Arc::new(PrivilegeCheckerProvider(Arc::new(move || {
                        Arc::clone(&priv_checker)
                    })))
                })))
            }
            _ => None,
        }
    }

    // glue: M-IFACE hook implementing Go `(*sessionexpr.EvalContext).IntoStatic()` for detach.go
    fn detach_into_static(&self) -> Option<EvalContextRef> {
        Some(exprstatic::make_eval_context_static_ref(self) as EvalContextRef)
    }
}

impl PrivilegeChecker for EvalContext {
    /// RequestVerification verifies user privilege
    // go: EvalContext.RequestVerification L1
    fn request_verification(
        &self,
        db: &str,
        table: &str,
        column: &str,
        priv_: PrivilegeType,
    ) -> bool {
        match &self.sctx.privilege_manager {
            Some(checker) => {
                checker.request_verification(&self.sctx.active_roles, db, table, column, priv_)
            }
            None => true,
        }
    }

    /// RequestDynamicVerification verifies user privilege for a DYNAMIC privilege.
    // go: EvalContext.RequestDynamicVerification L1
    fn request_dynamic_verification(&self, priv_name: &str, grantable: bool) -> bool {
        match &self.sctx.privilege_manager {
            Some(checker) => {
                checker.request_dynamic_verification(&self.sctx.active_roles, priv_name, grantable)
            }
            None => true,
        }
    }
}

impl StaticConvertibleEvalContext for EvalContext {
    /// AllParamValues implements context.StaticConvertibleEvalContext.
    // go: EvalContext.AllParamValues L1
    fn all_param_values(&self) -> Vec<Datum> {
        self.sctx
            .session
            .plan_cache_params
            .lock()
            .all_param_values()
            .to_vec()
    }

    /// GetWarnHandler implements context.StaticConvertibleEvalContext.
    // go: EvalContext.GetWarnHandler L1
    fn get_warn_handler(&self) -> WarnHandlerRef {
        self.sctx.warn_sink.handler() as WarnHandlerRef
    }
}

/// `getStmtTimestamp`: the stale read TSO's time when the statement reads stale data, else
/// the session's `timestamp` variable (the current time when it is not set).
///
/// Go logs the error of `GetStaleTSO` and goes on; the logger here is `log`.
// go: getStmtTimestamp L1
fn get_stmt_timestamp(ctx: Option<&SessionView>) -> Result<Time, Error> {
    if let Some(ctx) = ctx {
        match ctx.stmt_cells.get_stale_tso() {
            Ok(stale_tso) if stale_tso != 0 => {
                let t = tidb_kv::txn::get_time_from_ts(stale_tso)
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default();
                return Ok(tidb_base::gostd::time::unix(
                    t.as_secs() as i64,
                    i64::from(t.subsec_nanos()),
                ));
            }
            Ok(_) => {}
            Err(err) => tidb_base::log_error!("get stale tso failed", "error" => &err),
        }
    }

    let now = tidb_base::gostd::time::now();

    let Some(ctx) = ctx else {
        return Ok(now);
    };

    // sessionVars.GetSessionOrGlobalSystemVar(ctx, "timestamp"): the variable's GetSession
    // hook answers the set value, or the current time.
    let timestamp_str = match &ctx.timestamp {
        Some(ts) => ts.clone(),
        None => return Ok(now),
    };

    let (timestamp, res) =
        tidb_types::convert::str_to_float(&ctx.type_ctx, timestamp_str.as_bytes(), false);
    res?;
    let seconds = timestamp.trunc();
    let fractional_seconds = timestamp - seconds;
    Ok(tidb_base::gostd::time::unix(
        seconds as i64,
        (fractional_seconds * 1e9) as i64,
    ))
}

/// `currentUserProp`: provides `SessionVars.User` and `SessionVars.ActiveRoles` from
/// [`SessionView`].
// go: currentUserProp L1
fn current_user_prop(sctx: Arc<SessionView>) -> CurrentUserPropProvider {
    CurrentUserPropProvider(Arc::new(move || {
        (sctx.user.clone(), sctx.active_roles.clone())
    }))
}

// go: infoSchemaProp L1
fn info_schema_prop(sctx: Arc<SessionView>) -> InfoSchemaPropProvider {
    InfoSchemaPropProvider(Arc::new(move |is_domain| {
        if is_domain {
            return Some(Arc::clone(&sctx.domain_info_schema) as MetaOnlyInfoSchemaRef);
        }
        Some(Arc::clone(&sctx.info_schema) as MetaOnlyInfoSchemaRef)
    }))
}

/// `sqlExecutorProp`: returns the non-blocking [`PrefetchedOnlySqlExecutor`] backed by the
/// session's compile-time [`PrefetchedSqlDigests`] cache (`#1526`). Outside compile-time constant
/// folding, lookups on this base cache fail loudly (`TIDB_DECODE_SQL_DIGESTS evaluated without
/// async prefetch`); every runtime operator that evaluates `TIDB_DECODE_SQL_DIGESTS` wraps its
/// own [`ArmedSqlDigestEvalContext`] around a private per-operator cache without mutating shared
/// statement state.
// go: sqlExecutorProp L2 (non-blocking PrefetchedOnlySqlExecutor; compile-time cache on base context, per-operator ArmedSqlDigestEvalContext at runtime, #1526)
fn sql_executor_prop(compile_cache: Arc<PrefetchedSqlDigests>) -> SQLExecutorPropProvider {
    SQLExecutorPropProvider(Arc::new(move || -> Result<SQLExecutorRef, Error> {
        Ok(Arc::new(PrefetchedOnlySqlExecutor(Arc::clone(&compile_cache))) as SQLExecutorRef)
    }))
}

/// Read-only `expropt.SequenceOperator` backed by the resolved sequence table's ID.
/// `GetSequenceID` is used by `LASTVAL()`; mutating methods (`GetSequenceNextVal`,
/// `SetSequenceVal`) belong to the write path (`X`).
// glue: read-only sequenceOperator backed by InfoSchemaV2 sequence metadata (write path X)
struct SessionSequenceOperator {
    seq_id: i64,
}

const SEQUENCE_WRITE_BLOCK: &str = "X";

// glue: write-path boundary error for sequence mutating methods
fn sequence_write_blocked(what: &str) -> Error {
    blocked(SEQUENCE_WRITE_BLOCK, what)
}

impl SequenceOperator for SessionSequenceOperator {
    // go: sequenceOperator.GetSequenceID L1
    fn get_sequence_id(&self) -> i64 {
        self.seq_id
    }

    // glue: stub of sequenceOperator.GetSequenceNextVal, blocked-by:X (sequence mutation NEXTVAL is write path)
    fn get_sequence_next_val(&self) -> Result<i64, Error> {
        Err(sequence_write_blocked(
            "NEXTVAL mutates sequence state (write path)",
        ))
    }

    // glue: stub of sequenceOperator.SetSequenceVal, blocked-by:X (sequence mutation SETVAL is write path)
    fn set_sequence_val(&self, _new_val: i64) -> Result<(i64, bool), Error> {
        Err(sequence_write_blocked(
            "SETVAL mutates sequence state (write path)",
        ))
    }
}

/// `sequenceOperatorProp`: resolves `(db, name)` in the session's `InfoSchemaV2` (matching
/// Go's `infoschema.GetSequenceByName` error contract: `ErrTableNotExists` when missing,
/// `ErrWrongObject(..., "SEQUENCE")` when the target is not a sequence) and returns a
/// read-only operator supporting `GetSequenceID` for `LASTVAL()`.
// go: sequenceOperatorProp L2 (read-only InfoSchemaV2 lookup; NEXTVAL/SETVAL methods are blocked-by:X)
fn sequence_operator_prop(sctx: Arc<SessionView>) -> SequenceOperatorProvider {
    SequenceOperatorProvider(Arc::new(
        move |db: &str, name: &str| -> Result<SequenceOperatorRef, Error> {
            let db_ci = CIStr::new(db);
            let name_ci = CIStr::new(name);
            let tbl = sctx.info_schema.table_by_name_blocking(&db_ci, &name_ci)?;
            if !tbl.meta().is_sequence() {
                return Err(
                    tidb_infoschema::error::ErrWrongObject.gen_with_stack_by_args(vec![
                        Arg::from(db_ci.o),
                        Arg::from(name_ci.o),
                        Arg::from("SEQUENCE"),
                    ]),
                );
            }
            Ok(Arc::new(SessionSequenceOperator {
                seq_id: tbl.meta().id,
            }))
        },
    ))
}
