//! go-file: pkg/server/driver_tidb.go
//!
//! `TiDBDriver` and `TiDBContext` wiring `tidb-server` to layered `tidb_session::Session`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::contextutil::{SQLWarn, WarnLevelWarning};
use tidb_base::dbterror::exeerrors;
use tidb_base::errno;
use tidb_base::go_args;
use tidb_base::mysql;
use tidb_base::tls::TlsConnectionState;
use tidb_chunk::chunk::Chunk;
use tidb_domain::Domain;
use tidb_expression::param::BinaryParam;
use tidb_kv::kv::Storage;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::Tracker;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::FieldType;
use tidb_planner::core::plan_cache_utils::{PlanCacheStmt, session_plan_cache_key};
use tidb_privilege::{Handle as PrivHandle, UserPrivileges};
use tidb_runtime::cancel::KillCancel;
use tidb_runtime::pool::ExecPool;
use tidb_session::start_ts_guards::{StartTsGuards, TrackedOracle};
use tidb_session::{Dialect, Session};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager, SessionMdlState};
use tidb_sessionctx::sessionstates::{PreparedStmtInfo, SessionStates, TombstonePreparedStmt};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessionctx::variable::tidb_defs::DefWaitTimeout;
use tidb_sessiontxn::sctx::Oracle;
use tidb_sessiontxn::{StmtErrorAction, StmtErrorHandlePoint};

use crate::column::Info;
use crate::cursor::{CursorResultSet, CursorRowContainer};
use crate::driver::{self, IDriver, PreparedStatement, QueryCtx, QueryStmt};

/// Factory closure producing a per-session `GlobalVarAccessor`.
pub type GlobalVarsFactory = Arc<dyn Fn() -> Box<dyn GlobalVarAccessor> + Send + Sync>;

/// Callback invoked by an authorized `SHUTDOWN` / `COM_SHUTDOWN` statement (D03.1-D6(a)).
pub type ShutdownHook = Arc<dyn Fn() + Send + Sync>;

/// Callback invoked by an authorized `FLUSH PRIVILEGES` / `COM_REFRESH 0x01` to reload the
/// local read-only privilege snapshot.
pub type ReloadPrivilegesHook = Arc<dyn Fn() -> Result<(), Error> + Send + Sync>;

/// Layered driver opening `TiDBContext` instances over a `tidb_kv::kv::Storage`.
pub struct TiDBDriver {
    store: Arc<dyn Storage>,
    oracle: Arc<dyn Oracle>,
    global_vars: GlobalVarsFactory,
    priv_handle: Option<Arc<PrivHandle>>,
    info_schema: Option<tidb_sessiontxn::sctx::InfoSchemaRef>,
    domain: Option<Arc<Domain>>,
    exec_pool: Option<ExecPool>,
    shutdown_hook: Option<ShutdownHook>,
    reload_privileges_hook: Option<ReloadPrivilegesHook>,
}

/// Counts a statement in `tidbrs_route_total` and the route trace, which the coverage census and
/// the weekly comparison read: it ran (`new`), or it met a feature that is not ported (`none`,
/// with the block as the reason).
// glue: coverage counters of tidb-rs (no Go counterpart)
fn note_route(conn_id: u64, err: Option<&Error>) {
    let blocked = err.and_then(blocked_by);
    let (engine, reason) = match (err, blocked) {
        (None, _) => ("new", "ok"),
        (Some(_), None) => ("new", "error"),
        (Some(_), Some(block)) => ("none", block),
    };
    tidb_metrics::route(engine, reason);
    crate::route_trace::record(conn_id, engine, reason);
}

impl TiDBDriver {
    /// Creates a new [`TiDBDriver`] over `store`, `oracle`, and a global-variable accessor factory.
    // go: NewTiDBDriver L1
    pub fn new(
        store: Arc<dyn Storage>,
        oracle: Arc<dyn Oracle>,
        global_vars: GlobalVarsFactory,
    ) -> Self {
        Self {
            store,
            oracle,
            global_vars,
            priv_handle: None,
            info_schema: None,
            domain: None,
            exec_pool: None,
            shutdown_hook: None,
            reload_privileges_hook: None,
        }
    }

    /// Attaches a cluster privilege [`PrivHandle`] used for handshake authentication and
    /// per-session privilege checks.
    // glue: privilege handle builder
    pub fn with_privilege_handle(mut self, handle: Arc<PrivHandle>) -> Self {
        self.priv_handle = Some(handle);
        self
    }

    /// Attaches a domain `InfoSchemaV2` snapshot seeded onto opened sessions.
    // glue: domain infoschema builder for COM_FIELD_LIST / query execution
    pub fn with_info_schema(mut self, is: tidb_sessiontxn::sctx::InfoSchemaRef) -> Self {
        self.info_schema = Some(is);
        self
    }

    /// Opens sessions of `domain`: they follow its InfoSchema, share its instance plan cache and
    /// report their start timestamps to its `/tidb/server/minstartts` key.
    // glue: domain.BindDomain of createSessionWithDomain
    pub fn with_domain(mut self, domain: Arc<Domain>) -> Self {
        // Go's `init` of planner/core (`domain.NewInstancePlanCache`) and the domain's
        // `InitInstancePlanCache` at start; both idempotent.
        tidb_planner::core::plan_cache_instance::register_instance_plan_cache_factory();
        domain.init_instance_plan_cache();
        self.domain = Some(domain);
        self
    }

    /// The executors of the opened sessions start their tasks on `pool`, the pool the
    /// connections run on (N3, the runtime layout).
    // glue: N3 ExecPool of the connections
    pub fn with_exec_pool(mut self, pool: ExecPool) -> Self {
        self.exec_pool = Some(pool);
        self
    }

    /// Attaches a local graceful-shutdown callback for authorized `SHUTDOWN` / `COM_SHUTDOWN`
    /// commands (D03.1-D6(a)).
    // glue: local shutdown callback builder
    pub fn with_shutdown_hook(mut self, hook: ShutdownHook) -> Self {
        self.shutdown_hook = Some(hook);
        self
    }

    /// Attaches a local read-only privilege reload callback for authorized `FLUSH PRIVILEGES` /
    /// `COM_REFRESH 0x01`.
    // glue: local privilege reload callback builder
    pub fn with_reload_privileges_hook(mut self, hook: ReloadPrivilegesHook) -> Self {
        self.reload_privileges_hook = Some(hook);
        self
    }
}

/// Shared protocol state for binary-protocol prepared statements (`COM_STMT_SEND_LONG_DATA`
/// accumulation + memory/packet-size accounting, saved `param_types`, and active server-side
/// cursor / spillable [`CursorRowContainer`] handles).
pub struct PreparedStmtCore {
    id: u32,
    num_params: usize,
    bound_params: Vec<Option<Vec<u8>>>,
    /// Tracks whether a single `COM_STMT_SEND_LONG_DATA` parameter exceeded `max_allowed_packet`.
    bound_params_too_large: bool,
    /// Tracks whether further `COM_STMT_SEND_LONG_DATA` was refused because the session
    /// `MemTracker` would exceed `tidb_mem_quota_query`.
    bound_params_mem_quota_exceeded: bool,
    /// Bytes currently held by this statement for `COM_STMT_SEND_LONG_DATA` and charged to
    /// the session `MemTracker`.
    bound_long_data_bytes: i64,
    /// Shared handle to the session `MemTracker` charged with `bound_long_data_bytes`,
    /// guaranteeing cleanup even if the statement is dropped abnormally on unwind.
    mem_tracker: Option<Arc<Tracker>>,
    params_type: Vec<u8>,
    rs: Option<Box<dyn CursorResultSet>>,
    row_container: Option<Arc<CursorRowContainer>>,
    sql: String,
    has_active_cursor: bool,
}

impl PreparedStmtCore {
    /// Creates a new [`PreparedStmtCore`] for `id`, `num_params`, and `sql`.
    // glue: shared constructor for TiDBStatement and PocPreparedStatement
    pub fn new(id: u32, num_params: usize, sql: String) -> Self {
        Self {
            id,
            num_params,
            bound_params: vec![None; num_params],
            bound_params_too_large: false,
            bound_params_mem_quota_exceeded: false,
            bound_long_data_bytes: 0,
            mem_tracker: None,
            params_type: Vec::new(),
            rs: None,
            row_container: None,
            sql,
            has_active_cursor: false,
        }
    }

    /// Returns the statement ID.
    // glue: statement ID accessor
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Appends `COM_STMT_SEND_LONG_DATA` bytes to `param_id`, enforcing `max_allowed_packet`
    /// and `tidb_mem_quota_query` silently so errors are deferred until `COM_STMT_EXECUTE`.
    // glue: shared COM_STMT_SEND_LONG_DATA accumulator
    pub fn append_param(
        &mut self,
        ctx: &dyn QueryCtx,
        param_id: usize,
        data: &[u8],
    ) -> Result<(), Error> {
        if param_id >= self.bound_params.len() {
            return Err(crate::err::mysql_sql_error(mysql::new_err(
                mysql::ErrWrongArguments,
                go_args!("stmt_send_longdata"),
            )));
        }
        // Empty chunk distinguishes an explicitly empty long-data parameter (`Some([])`)
        // from an unbound parameter (`None`), releasing any bytes previously buffered for it.
        if data.is_empty() {
            if let Some(prev) = self.bound_params[param_id].as_ref() {
                let released = i64::try_from(prev.len()).unwrap_or(i64::MAX);
                if released > 0 {
                    if let Some(mt) = ctx.mem_tracker().or_else(|| self.mem_tracker.clone()) {
                        let _ = mt.consume(-released);
                    }
                    self.bound_long_data_bytes =
                        self.bound_long_data_bytes.saturating_sub(released);
                }
            }
            self.bound_params[param_id] = Some(Vec::new());
            return Ok(());
        }
        // Once either limit has been exceeded, keep SEND_LONG_DATA silent and refuse further
        // growth until RESET / EXECUTE clears the buffers.
        if self.bound_params_too_large || self.bound_params_mem_quota_exceeded {
            return Ok(());
        }

        let chunk_size = i64::try_from(data.len()).unwrap_or(i64::MAX);
        let cur_len = self.bound_params[param_id]
            .as_ref()
            .map_or(0u64, |v| v.len() as u64);
        if cur_len.saturating_add(data.len() as u64) > ctx.max_allowed_packet() {
            // MySQL reports packet-too-large on the following EXECUTE, not on SEND_LONG_DATA.
            self.bound_params_too_large = true;
            return Ok(());
        }

        // Charge COM_STMT_SEND_LONG_DATA to the session MemTracker so it counts toward
        // tidb_mem_quota_query. Refuse before Consume to avoid triggering OOM actions
        // on a protocol command that has no response packet.
        if let Some(mem_tracker) = ctx.mem_tracker() {
            let quota = ctx.mem_quota_query();
            if quota > 0 && mem_tracker.bytes_consumed().saturating_add(chunk_size) >= quota {
                self.bound_params_mem_quota_exceeded = true;
                return Ok(());
            }
            let _ = mem_tracker.consume(chunk_size);
            self.mem_tracker = Some(mem_tracker);
        }
        self.bound_params[param_id]
            .get_or_insert_with(Vec::new)
            .extend_from_slice(data);
        self.bound_long_data_bytes = self.bound_long_data_bytes.saturating_add(chunk_size);
        Ok(())
    }

    /// Checks whether accumulated `COM_STMT_SEND_LONG_DATA` buffers exceeded memory quota
    /// (`8175`) or `max_allowed_packet` (`1153`).
    // glue: shared long-data size/quota check
    pub fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
        if self.bound_params_mem_quota_exceeded {
            return Err(exeerrors::ErrMemoryExceedForQuery
                .gen_with_stack_by_args(go_args!(ctx.connection_id())));
        }
        if self.bound_params_too_large {
            return Err(crate::err::ErrNetPacketTooLarge.clone());
        }
        let max_allowed_packet = ctx.max_allowed_packet();
        for bound in self.bound_params.iter().flatten() {
            if (bound.len() as u64) > max_allowed_packet {
                return Err(crate::err::ErrNetPacketTooLarge.clone());
            }
        }
        Ok(())
    }

    /// Releases all buffered `COM_STMT_SEND_LONG_DATA` bytes and credits them back to `MemTracker`.
    // glue: shared long-data release
    pub fn release_bound_long_data(&mut self, ctx: Option<&dyn QueryCtx>) {
        if self.bound_long_data_bytes > 0 {
            let tracker = ctx
                .and_then(|c| c.mem_tracker())
                .or_else(|| self.mem_tracker.clone());
            if let Some(mt) = tracker {
                let _ = mt.consume(-self.bound_long_data_bytes);
            }
            self.bound_long_data_bytes = 0;
        }
        self.bound_params.fill(None);
        self.bound_params_too_large = false;
        self.bound_params_mem_quota_exceeded = false;
    }

    /// Returns whether bound long data, deferred size/quota error flags, or active cursor state
    /// require [`Self::reset`] before/during `COM_STMT_EXECUTE`.
    // glue: shared PreparedStatement.needs_reset helper
    pub fn needs_reset(&self) -> bool {
        self.bound_params_too_large
            || self.bound_params_mem_quota_exceeded
            || self.bound_long_data_bytes > 0
            || self.rs.is_some()
            || self.has_active_cursor
            || self.row_container.is_some()
            || self.bound_params.iter().any(Option::is_some)
    }

    /// Returns the number of parameter placeholders.
    // glue: parameter count accessor
    pub fn num_params(&self) -> usize {
        self.num_params
    }

    /// Returns currently bound long-data parameter buffers.
    // glue: bound params accessor
    pub fn bound_params(&self) -> &[Option<Vec<u8>>] {
        &self.bound_params
    }

    /// Stores parameter type bytes received on `COM_STMT_EXECUTE`.
    // glue: param types setter
    pub fn set_params_type(&mut self, params_type: Vec<u8>) {
        self.params_type = params_type;
    }

    /// Returns stored parameter type bytes.
    // glue: param types accessor
    pub fn get_params_type(&self) -> &[u8] {
        &self.params_type
    }

    /// Stores a cursor result set for subsequent `COM_STMT_FETCH` calls.
    // glue: cursor result set setter
    pub fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>) {
        self.rs = rs;
    }

    /// Returns the stored cursor result set, if any.
    // glue: cursor result set accessor
    pub fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
        self.rs.as_deref_mut()
    }

    /// Returns whether a cursor result set is currently stored on this statement.
    // glue: read-only check whether cursor result set is attached
    pub fn has_result_set(&self) -> bool {
        self.rs.is_some()
    }

    /// Takes ownership of the stored cursor result set temporarily.
    // glue: cursor result set checkout
    pub fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>> {
        self.rs.take()
    }

    /// Resets bound long data and closes any active cursor/row container.
    // glue: shared statement reset
    pub async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.release_bound_long_data(Some(ctx));
        self.has_active_cursor = false;

        if let Some(mut rs) = self.rs.take() {
            rs.get_row_iterator().close(ctx).await;
        }

        if let Some(rc) = self.row_container.take() {
            let _ = rc.get_mem_tracker().detach();
            rc.close()?;
        }

        Ok(())
    }

    /// Returns whether this statement currently has an active cursor.
    // glue: cursor active flag getter
    pub fn get_cursor_active(&self) -> bool {
        self.has_active_cursor
    }

    /// Sets whether this statement currently has an active cursor.
    // glue: cursor active flag setter
    pub fn set_cursor_active(&mut self, active: bool) {
        self.has_active_cursor = active;
    }

    /// Stores a cursor row container into this prepared statement.
    // glue: row container setter
    pub fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>) {
        self.row_container = container;
    }

    /// Returns the stored cursor row container, if any.
    // glue: row container getter
    pub fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
        self.row_container.as_ref()
    }

    /// Returns the original SQL text of this prepared statement.
    // glue: SQL text getter
    pub fn sql(&self) -> &str {
        &self.sql
    }
}

impl Drop for PreparedStmtCore {
    // glue: ensure bound long data and cursor row containers are released even on unwind
    fn drop(&mut self) {
        self.release_bound_long_data(None);
        if let Some(rc) = self.row_container.take() {
            let _ = rc.close();
        }
    }
}

/// Binary-protocol prepared statement backed by `tidb_session::Session` (`driver_tidb.go:65-89`).
///
/// Strictly follows rulings `R19` / `R20`: never caches column metadata on `PlanCacheStmt`
/// across re-executions.
pub struct TiDBStatement {
    core: PreparedStmtCore,
}

impl TiDBStatement {
    /// Creates a new [`TiDBStatement`] for a prepared statement allocated on the session.
    // glue: constructor
    pub fn new(id: u32, num_params: usize, sql: String) -> Self {
        Self {
            core: PreparedStmtCore::new(id, num_params, sql),
        }
    }

    /// Returns the statement ID (`driver_tidb.go:92`).
    // go: TiDBStatement.ID L1
    pub fn id(&self) -> u32 {
        self.core.id()
    }

    /// Executes this prepared statement with bound arguments (`driver_tidb.go:97`).
    ///
    /// Strictly obeys `R19` / `R20`: never passes `PlanCacheStmt` to `ResultSet::new` so
    /// column metadata is freshly computed on every execution.
    // go: TiDBStatement.Execute L2 (R19/R20: never caches column metadata on PlanCacheStmt across re-executions)
    pub async fn execute(
        &mut self,
        ctx: &mut dyn QueryCtx,
        args: Vec<BinaryParam>,
    ) -> Result<Option<Box<dyn driver::ResultSet>>, Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBStatement requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        se.follow_domain_info_schema();
        let res = se.execute_prepared_stmt_binary(self.core.id(), args).await;
        note_route(se.vars().connection_id, res.as_ref().err());
        let tidb_record_set = match res {
            Ok(rs) => rs,
            Err(err) => {
                se.vars().stmt_ctx().append_error(err.clone());
                return Err(err);
            }
        };
        let Some(tidb_record_set) = tidb_record_set else {
            return Ok(None);
        };
        Ok(Some(Box::new(crate::resultset::ResultSet::new(
            tidb_record_set,
        ))))
    }

    /// Appends `COM_STMT_SEND_LONG_DATA` bytes to `param_id`, enforcing `max_allowed_packet`
    /// and `tidb_mem_quota_query` silently so the error is deferred until `COM_STMT_EXECUTE`
    /// (`driver_tidb.go:110-153`).
    // go: TiDBStatement.AppendParam L1
    pub fn append_param(
        &mut self,
        ctx: &dyn QueryCtx,
        param_id: usize,
        data: &[u8],
    ) -> Result<(), Error> {
        self.core.append_param(ctx, param_id, data)
    }

    /// Checks whether accumulated `COM_STMT_SEND_LONG_DATA` buffers exceeded memory quota
    /// (`8175`) or `max_allowed_packet` (`1153`), matching Go `driver_tidb.go:156-170`.
    // go: TiDBStatement.CheckLongDataSize L1
    pub fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
        self.core.check_long_data_size(ctx)
    }

    /// Releases all buffered `COM_STMT_SEND_LONG_DATA` bytes and credits them back to the
    /// session `MemTracker`, matching Go `driver_tidb.go:172-182`.
    // go: TiDBStatement.releaseBoundLongData L1
    pub fn release_bound_long_data(&mut self, ctx: Option<&dyn QueryCtx>) {
        self.core.release_bound_long_data(ctx);
    }

    /// Returns the number of parameter placeholders (`driver_tidb.go:185`).
    // go: TiDBStatement.NumParams L1
    pub fn num_params(&self) -> usize {
        self.core.num_params()
    }

    /// Returns currently bound long-data parameter buffers (`driver_tidb.go:190`).
    // go: TiDBStatement.BoundParams L1
    pub fn bound_params(&self) -> &[Option<Vec<u8>>] {
        self.core.bound_params()
    }

    /// Stores parameter type bytes received on `COM_STMT_EXECUTE` (`driver_tidb.go:195`).
    // go: TiDBStatement.SetParamsType L1
    pub fn set_params_type(&mut self, params_type: Vec<u8>) {
        self.core.set_params_type(params_type);
    }

    /// Returns stored parameter type bytes (`driver_tidb.go:200`).
    // go: TiDBStatement.GetParamsType L1
    pub fn get_params_type(&self) -> &[u8] {
        self.core.get_params_type()
    }

    /// Stores a cursor result set for subsequent `COM_STMT_FETCH` calls (`driver_tidb.go:205`).
    // go: TiDBStatement.StoreResultSet L1
    pub fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>) {
        self.core.store_result_set(rs);
    }

    /// Returns the stored cursor result set, if any (`driver_tidb.go:212`).
    // go: TiDBStatement.GetResultSet L1
    pub fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
        self.core.get_result_set()
    }

    /// Resets bound long data and closes any active cursor/row container (`driver_tidb.go:217-240`).
    // go: TiDBStatement.Reset L1
    pub async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.core.reset(ctx).await
    }

    /// Closes this prepared statement, releasing long data, cursors, row containers, and
    /// removing the statement from `SessionVars` and plan cache (`driver_tidb.go:243-285`).
    // go: TiDBStatement.Close L1
    pub async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.core.reset(ctx).await?;

        let stmt_id = self.core.id();
        if let Some(se) = ctx.as_tidb_session_mut() {
            if se.vars().state.txn_ctx.could_retry {
                se.drop_prepared_stmt(stmt_id)?;
            } else {
                if se.vars().enable_prepared_plan_cache {
                    let prepared_ptr = se.vars().state.prepared_stmts.get(&stmt_id).cloned();
                    if let Some(ptr) = prepared_ptr {
                        let plan_cache_stmt = ptr
                            .downcast::<parking_lot::Mutex<PlanCacheStmt>>()
                            .map_err(|_| {
                            tidb_base::errors::new("invalid PlanCacheStmt type")
                        })?;
                        let (cache_key, ..) = session_plan_cache_key(&plan_cache_stmt.lock())?;
                        if !se.vars().ignore_prepared_cache_close_stmt
                            && let Some(cache) = se.get_session_plan_cache()
                        {
                            cache.delete(&cache_key);
                        }
                    }
                }
                se.vars_mut().remove_prepared_stmt(stmt_id);
            }
        }
        Ok(())
    }

    /// Returns whether this statement currently has an active cursor (`driver_tidb.go:288`).
    // go: TiDBStatement.GetCursorActive L1
    pub fn get_cursor_active(&self) -> bool {
        self.core.get_cursor_active()
    }

    /// Sets whether this statement currently has an active cursor (`driver_tidb.go:293`).
    // go: TiDBStatement.SetCursorActive L1
    pub fn set_cursor_active(&mut self, active: bool) {
        self.core.set_cursor_active(active);
    }

    /// Stores a cursor row container into this prepared statement (`driver_tidb.go:298`).
    // go: TiDBStatement.StoreRowContainer L1
    pub fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>) {
        self.core.store_row_container(container);
    }

    /// Returns the stored cursor row container, if any (`driver_tidb.go:303`).
    // go: TiDBStatement.GetRowContainer L1
    pub fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
        self.core.get_row_container()
    }

    /// Returns the original SQL text of this prepared statement.
    // glue: accessor for handle_stmt_fetch SetProcessInfo
    pub fn sql(&self) -> &str {
        self.core.sql()
    }
}

/// `util.SyntaxWarn` (`pkg/session/session.go:1603-1605` wraps every parser warning): a
/// warning that is not a TiDB error (a parser [`tidb_parser::Diagnostic`] with code `0`, such
/// as the `near '/*+' at line 1` of a hint after `FOR UPDATE`) becomes `ErrParse` (1064) with
/// the syntax error prefix; a TiDB error (code other than `0`) is passed through unchanged.
/// `msg` is the warning's Go text as bytes ([`tidb_parser::Diagnostic::msg_bytes`]): Go's
/// `err.Error()` keeps the raw SQL bytes of a `near "..."` text (for example under a gbk client
/// charset), as the syntax-error path does (`tidb_parser::format_parse_error_bytes`).
// go-part: pkg/util/misc.go SyntaxWarn (the non-terror branch) L1
fn syntax_warn(msg: &[u8]) -> Error {
    tidb_base::terror::ClassParser
        .new_std(errno::ErrParse)
        .fast_gen_by_args(vec![
            tidb_base::gofmt::Arg::from(
                "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use",
            ),
            // err.Error(): a Go string, bytes that need not be UTF-8.
            tidb_base::gofmt::Arg::Str(std::borrow::Cow::Owned(msg.to_vec())),
        ])
}

#[async_trait]
impl PreparedStatement for TiDBStatement {
    // glue: PreparedStatement.id
    fn id(&self) -> u32 {
        TiDBStatement::id(self)
    }

    // glue: PreparedStatement.execute
    async fn execute(
        &mut self,
        ctx: &mut dyn QueryCtx,
        args: Vec<BinaryParam>,
    ) -> Result<Option<Box<dyn driver::ResultSet>>, Error> {
        TiDBStatement::execute(self, ctx, args).await
    }

    // glue: PreparedStatement.needs_reset
    fn needs_reset(&self, _ctx: &dyn QueryCtx) -> bool {
        self.core.needs_reset()
    }

    // glue: PreparedStatement.append_param
    fn append_param(
        &mut self,
        ctx: &dyn QueryCtx,
        param_id: usize,
        data: &[u8],
    ) -> Result<(), Error> {
        TiDBStatement::append_param(self, ctx, param_id, data)
    }

    // glue: PreparedStatement.check_long_data_size
    fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
        TiDBStatement::check_long_data_size(self, ctx)
    }

    // glue: PreparedStatement.num_params
    fn num_params(&self) -> usize {
        TiDBStatement::num_params(self)
    }

    // glue: PreparedStatement.bound_params
    fn bound_params(&self) -> &[Option<Vec<u8>>] {
        TiDBStatement::bound_params(self)
    }

    // glue: PreparedStatement.set_params_type
    fn set_params_type(&mut self, params_type: Vec<u8>) {
        TiDBStatement::set_params_type(self, params_type)
    }

    // glue: PreparedStatement.get_params_type
    fn get_params_type(&self) -> &[u8] {
        TiDBStatement::get_params_type(self)
    }

    // glue: PreparedStatement.store_result_set
    fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>) {
        TiDBStatement::store_result_set(self, rs)
    }

    // glue: PreparedStatement.get_result_set
    fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
        TiDBStatement::get_result_set(self)
    }

    // glue: PreparedStatement.take_result_set
    fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>> {
        self.core.take_result_set()
    }

    // glue: PreparedStatement.reset
    async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        TiDBStatement::reset(self, ctx).await
    }

    // glue: PreparedStatement.close
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        TiDBStatement::close(self, ctx).await
    }

    // glue: PreparedStatement.get_cursor_active
    fn get_cursor_active(&self) -> bool {
        TiDBStatement::get_cursor_active(self)
    }

    // glue: PreparedStatement.set_cursor_active
    fn set_cursor_active(&mut self, active: bool) {
        TiDBStatement::set_cursor_active(self, active)
    }

    // glue: PreparedStatement.store_row_container
    fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>) {
        TiDBStatement::store_row_container(self, container)
    }

    // glue: PreparedStatement.get_row_container
    fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
        TiDBStatement::get_row_container(self)
    }

    // glue: PreparedStatement.sql
    fn sql(&self) -> &str {
        TiDBStatement::sql(self)
    }
}

/// Returns `true` iff `err` is an explicit read-only write refusal (`1836`, `1290`) or a
/// `blocked-by:*` (`1235`) unported-feature error eligible for deferred tombstone isolation
/// during `SET SESSION_STATES` prepared-statement restoration.
// glue: DML/blocked error classifier for SET SESSION_STATES prepared-statement tombstones
pub fn is_read_only_or_blocked_prepare_error(err: &Error) -> bool {
    blocked_by(err).is_some()
        || err.code() == errno::ErrReadOnlyMode as isize
        || err.code() == errno::ErrOptionPreventsStatement as isize
}

/// Deferred-error placeholder stored in `TiDBContext.stmts` (and `PocSessionCtx.stmts`) when
/// `SET SESSION_STATES` encounters a prepared DML or not-yet-ported statement on a read-only
/// node. Preserves the original `stmt_id` and `param_types`, logs a `WARN`, and always fails
/// loudly with `deferred_err` if executed.
pub struct TombstonePreparedStatement {
    core: PreparedStmtCore,
    deferred_err: Error,
}

impl TombstonePreparedStatement {
    /// Constructs a [`TombstonePreparedStatement`] preserving `id`, `param_types`, `sql`, and
    /// `deferred_err`. When `param_types` is empty (e.g. a statement prepared on Go but never
    /// executed yet before `SHOW SESSION_STATES`), derives `num_params` from `tidb_parser::parse`.
    // glue: constructor for SET SESSION_STATES DML/blocked prepared-statement tombstones
    pub fn new(id: u32, sql: String, param_types: Vec<u8>, deferred_err: Error) -> Self {
        let num_params = if param_types.is_empty() {
            tidb_parser::parse(&sql, &tidb_parser::ParseOptions::default())
                .map(|out| out.param_markers)
                .unwrap_or(0)
        } else {
            param_types.len() / 2
        };
        let mut core = PreparedStmtCore::new(id, num_params, sql);
        core.set_params_type(param_types);
        Self { core, deferred_err }
    }
}

#[async_trait]
impl PreparedStatement for TombstonePreparedStatement {
    // glue: PreparedStatement.id
    fn id(&self) -> u32 {
        self.core.id()
    }

    // glue: PreparedStatement.execute (always returns the deferred read-only / blocked error)
    async fn execute(
        &mut self,
        _ctx: &mut dyn QueryCtx,
        _args: Vec<BinaryParam>,
    ) -> Result<Option<Box<dyn driver::ResultSet>>, Error> {
        Err(self.deferred_err.clone())
    }

    // glue: PreparedStatement.needs_reset
    fn needs_reset(&self, _ctx: &dyn QueryCtx) -> bool {
        self.core.needs_reset()
    }

    // glue: PreparedStatement.append_param
    fn append_param(
        &mut self,
        ctx: &dyn QueryCtx,
        param_id: usize,
        data: &[u8],
    ) -> Result<(), Error> {
        self.core.append_param(ctx, param_id, data)
    }

    // glue: PreparedStatement.check_long_data_size
    fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
        self.core.check_long_data_size(ctx)
    }

    // glue: PreparedStatement.num_params
    fn num_params(&self) -> usize {
        self.core.num_params()
    }

    // glue: PreparedStatement.bound_params
    fn bound_params(&self) -> &[Option<Vec<u8>>] {
        self.core.bound_params()
    }

    // glue: PreparedStatement.set_params_type
    fn set_params_type(&mut self, params_type: Vec<u8>) {
        self.core.set_params_type(params_type);
    }

    // glue: PreparedStatement.get_params_type
    fn get_params_type(&self) -> &[u8] {
        self.core.get_params_type()
    }

    // glue: PreparedStatement.store_result_set
    fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>) {
        self.core.store_result_set(rs);
    }

    // glue: PreparedStatement.get_result_set
    fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
        self.core.get_result_set()
    }

    // glue: PreparedStatement.take_result_set
    fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>> {
        self.core.take_result_set()
    }

    // glue: PreparedStatement.reset
    async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.core.reset(ctx).await
    }

    // glue: PreparedStatement.close
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.core.reset(ctx).await?;
        if let Some(se) = ctx.as_tidb_session_mut() {
            se.vars_mut().remove_prepared_stmt(self.core.id());
        }
        Ok(())
    }

    // glue: PreparedStatement.get_cursor_active
    fn get_cursor_active(&self) -> bool {
        self.core.get_cursor_active()
    }

    // glue: PreparedStatement.set_cursor_active
    fn set_cursor_active(&mut self, active: bool) {
        self.core.set_cursor_active(active);
    }

    // glue: PreparedStatement.store_row_container
    fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>) {
        self.core.store_row_container(container);
    }

    // glue: PreparedStatement.get_row_container
    fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
        self.core.get_row_container()
    }

    // glue: PreparedStatement.sql
    fn sql(&self) -> &str {
        self.core.sql()
    }

    // glue: tombstone is not backed by a PlanCacheStmt
    fn cache_stmt_id(&self) -> Option<u32> {
        None
    }
}

impl TiDBDriver {
    /// Opens a new [`TiDBContext`] configured with connection ID, capability, collation, and TLS state.
    // go: TiDBDriver.OpenCtx L2 (extensions deferred per #448; session-state encode/decode wired directly on TiDBContext)
    pub fn open_tidb_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        collation: u8,
        _dbname: &str,
        tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<TiDBContext, Error> {
        let accessor = (self.global_vars)();
        let start_ts = StartTsGuards::default();
        let oracle = TrackedOracle::new(Arc::clone(&self.oracle), start_ts.clone());
        let mut se = Session::with_store(
            Dialect::MySQL,
            accessor,
            Arc::clone(&self.store),
            Arc::new(oracle),
        );
        if let Some(domain) = self.domain.as_ref() {
            start_ts.set_tracker(Arc::clone(domain.min_start_ts_tracker()));
            se.set_instance_plan_cache(domain.get_instance_plan_cache());
            se.set_ddl_owner_fn(domain.info_syncer().map(|i| i.ddl_owner_fn()));
            se.set_domain(Some(Arc::clone(domain)));
        }
        se.set_start_ts_guards(start_ts);
        se.set_exec_pool(self.exec_pool.clone());
        if let Some(is) = self.info_schema.as_ref() {
            se.set_domain_info_schema(Arc::clone(is));
        }
        se.set_tls_state(tls_state);
        se.set_collation(i32::from(collation))?;
        se.set_client_capability(capability);
        se.set_connection_id(conn_id);
        let mut ctx = TiDBContext::from_session(se);
        ctx.priv_handle = self.priv_handle.as_ref().map(Arc::clone);
        ctx.shutdown_hook = self.shutdown_hook.as_ref().map(Arc::clone);
        ctx.reload_privileges_hook = self.reload_privileges_hook.as_ref().map(Arc::clone);
        Ok(ctx)
    }
}

#[async_trait]
impl IDriver for TiDBDriver {
    // glue: IDriver trait bridge to TiDBDriver::open_tidb_ctx
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        collation: u8,
        dbname: &str,
        tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let tc = self.open_tidb_ctx(conn_id, capability, collation, dbname, tls_state)?;
        Ok(Box::new(tc))
    }
}

/// Layered query execution context wrapping a single `tidb_session::Session`.
pub struct TiDBContext {
    session: Session,
    stmts: HashMap<u32, Box<dyn PreparedStatement>>,
    priv_handle: Option<Arc<PrivHandle>>,
    shutdown_hook: Option<ShutdownHook>,
    reload_privileges_hook: Option<ReloadPrivilegesHook>,
    last_parsed_sql_bytes: Option<Arc<[u8]>>,
}

impl TiDBContext {
    /// Wraps an already-constructed `tidb_session::Session` directly without creating a second one.
    // glue: allows poc-session::NewSession to own a single Session inside TiDBContext
    pub fn from_session(session: Session) -> Self {
        Self {
            session,
            stmts: HashMap::new(),
            priv_handle: None,
            shutdown_hook: None,
            reload_privileges_hook: None,
            last_parsed_sql_bytes: None,
        }
    }

    /// Attaches a privilege handle for handshake authentication.
    // glue: privilege handle builder for TiDBContext
    pub fn with_privilege_handle(mut self, handle: Arc<PrivHandle>) -> Self {
        self.priv_handle = Some(handle);
        self
    }

    /// Borrows the underlying `tidb_session::Session`.
    // glue: session accessor
    pub fn session(&self) -> &Session {
        &self.session
    }

    /// Mutably borrows the underlying `tidb_session::Session`.
    // glue: mutable session accessor
    pub fn session_mut(&mut self) -> &mut Session {
        &mut self.session
    }

    /// Consumes this context and returns the underlying `tidb_session::Session`.
    // glue: unwrap inner session
    pub fn into_session(self) -> Session {
        self.session
    }

    /// Returns the warnings accumulated on the current statement context.
    // go: TiDBContext.GetWarnings L1
    pub fn get_warnings(&self) -> Vec<SQLWarn> {
        self.session.vars().stmt_ctx().get_warnings()
    }

    /// Returns the number of warnings accumulated on the current statement context.
    // go: TiDBContext.WarningCount L1
    pub fn warning_count(&self) -> u16 {
        self.session.vars().stmt_ctx().warning_count()
    }

    /// Executes a parsed statement against the underlying `tidb_session::Session`.
    // go: TiDBContext.ExecuteStmt L2 (read-only node omits NonTransactionalDMLStmt and sandbox mode per D04.1 §6)
    pub async fn execute_stmt(
        &mut self,
        stmt: QueryStmt,
    ) -> Result<Option<crate::resultset::ResultSet>, Error> {
        self.execute_stmt_inner(stmt, None).await
    }

    /// Executes a parsed statement with explicit full-query `source_sql` for AST `Span`
    /// resolution while keeping `stmt.raw_sql` as per-statement text.
    // glue: TiDBContext.ExecuteStmt with full-query source SQL for multi-statement spans
    pub async fn execute_stmt_with_source(
        &mut self,
        stmt: QueryStmt,
        source_sql: &str,
    ) -> Result<Option<crate::resultset::ResultSet>, Error> {
        self.execute_stmt_inner(stmt, Some(source_sql.as_bytes()))
            .await
    }

    /// Executes a parsed statement with explicit full-query raw `source_bytes` for AST `Span`
    /// resolution (`#582`).
    // glue: TiDBContext.ExecuteStmt with raw full-query source bytes
    pub async fn execute_stmt_with_source_bytes(
        &mut self,
        stmt: QueryStmt,
        source_bytes: &[u8],
    ) -> Result<Option<crate::resultset::ResultSet>, Error> {
        self.execute_stmt_inner(stmt, Some(source_bytes)).await
    }

    // glue: records the route of TiDBContext.ExecuteStmt for the coverage census
    async fn execute_stmt_inner(
        &mut self,
        stmt: QueryStmt,
        source_bytes: Option<&[u8]>,
    ) -> Result<Option<crate::resultset::ResultSet>, Error> {
        let res = self.run_stmt(stmt, source_bytes).await;
        note_route(self.session.vars().connection_id, res.as_ref().err());
        res
    }

    // glue: shared body of TiDBContext::execute_stmt and execute_stmt_with_source_bytes
    async fn run_stmt(
        &mut self,
        stmt: QueryStmt,
        source_bytes: Option<&[u8]>,
    ) -> Result<Option<crate::resultset::ResultSet>, Error> {
        // First, because `SET SESSION_STATES` may be the first command of a connection and plans
        // the session bindings it restores.
        self.session.follow_domain_info_schema();
        if let tidb_parser::ast::Stmt::SetSessionStates(ref s) = *stmt.node {
            let mut last_explain_sc = None;
            let res: Result<(), Error> = async {
                self.session.load_common_global_variables_if_needed()?;
                self.session
                    .reset_context_for_set_session_states(&stmt.raw_sql)?;
                let states = tidb_executor::simple::parse_set_session_states(&s.session_states)?;
                // D13.2 Decision 2A: decode and validate session SQL bindings (including async
                // `EXPLAIN FORMAT='hint'` via `getHintsForSQL`) BEFORE mutating prepared
                // statements or session variables, and commit atomically only once all succeed.
                let decoded_bindings = match self
                    .session
                    .prepare_session_bindings_for_decode(&states.bindings)
                    .await
                {
                    Ok((bindings, explain_sc)) => {
                        last_explain_sc = explain_sc;
                        bindings
                    }
                    Err((err, explain_sc)) => {
                        last_explain_sc = explain_sc;
                        return Err(err);
                    }
                };
                self.decode_session_states(&states).await?;
                self.session
                    .decode_session_states_with_prevalidated_bindings(&states, decoded_bindings)?;
                Ok(())
            }
            .await;
            self.session.summary_set_session_states(
                &stmt.raw_sql,
                last_explain_sc,
                res.as_ref().err(),
            );
            return match res {
                Ok(()) => Ok(None),
                Err(err) => {
                    self.session.vars().stmt_ctx().append_error(err.clone());
                    Err(err)
                }
            };
        }
        let QueryStmt {
            node,
            raw_sql,
            orig_bytes,
            client_enc,
        } = stmt;
        if let Some(res) = self.try_execute_server_admin_stmt(&node) {
            return match res {
                Ok(()) => Ok(None),
                Err(err) => {
                    self.session.vars().stmt_ctx().append_error(err.clone());
                    Err(err)
                }
            };
        }
        // Only sync when an outer wrapper (such as `PocSessionCtx`, which owns the wire `stmts`
        // map over an embedded `TiDBContext`) has not already populated the snapshot.
        let sync_session_states = stmt_may_encode_session_states(&node)
            && self
                .session
                .vars()
                .state
                .server_encoded_prepared_stmts
                .is_none();
        if sync_session_states {
            self.sync_binary_prepared_stmts_for_session_states(None);
        }
        let stmt_orig = if orig_bytes.is_empty() {
            raw_sql.as_bytes()
        } else {
            orig_bytes.as_slice()
        };
        let span_bytes = source_bytes
            .or(self.last_parsed_sql_bytes.as_deref())
            .unwrap_or(stmt_orig);
        let exec_res = self
            .session
            .execute_stmt_with_raw_span(*node, &raw_sql, span_bytes, client_enc)
            .await;
        if sync_session_states {
            self.clear_binary_prepared_stmts_for_session_states();
        }
        let rs = match exec_res {
            Ok(rs) => rs,
            Err(err) => {
                self.session.vars().stmt_ctx().append_error(err.clone());
                return Err(err);
            }
        };
        Ok(rs.map(crate::resultset::ResultSet::new))
    }

    // glue: D03.1-D6(a) local SHUTDOWN and COM_REFRESH 0x01 FLUSH PRIVILEGES handling
    fn try_execute_server_admin_stmt(
        &mut self,
        stmt: &tidb_parser::ast::Stmt,
    ) -> Option<Result<(), Error>> {
        let tidb_parser::ast::Stmt::Unported(node) = stmt else {
            return None;
        };
        // Without its hook a statement would report success and do nothing: it is left to the
        // session, which refuses it.
        if node.kind == "ShutdownStmt#0"
            && let Some(hook) = self.shutdown_hook.as_ref()
        {
            if let Some(pm) = self.session.privilege_manager()
                && !pm.request_verification(
                    &self.session.vars().active_roles,
                    "",
                    "",
                    "",
                    tidb_base::mysql::ShutdownPriv,
                )
            {
                return Some(Err(
                    tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                        .gen_with_stack_by_args(tidb_base::go_args!("SHUTDOWN")),
                ));
            }
            tidb_base::log_info!(
                "execute shutdown statement",
                "conn" => self.session.vars().connection_id,
            );
            hook();
            return Some(Ok(()));
        }
        if node.kind == "FlushStmt#0"
            && let Some(opt) = node
                .children
                .get(1)
                .and_then(|c| c.downcast_ref::<Box<tidb_parser::gen_types::FlushStmt>>())
            && opt.0.as_deref().map(|n| n.kind) == Some("FlushOption#0")
            && let Some(hook) = self.reload_privileges_hook.as_ref()
        {
            if let Some(pm) = self.session.privilege_manager()
                && !pm.request_verification(
                    &self.session.vars().active_roles,
                    "",
                    "",
                    "",
                    tidb_base::mysql::ReloadPriv,
                )
            {
                return Some(Err(
                    tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                        .gen_with_stack_by_args(tidb_base::go_args!("RELOAD")),
                ));
            }
            return Some(hook());
        }
        None
    }

    /// Closes all open prepared statements and the underlying session (`driver_tidb.go:374-382`).
    // go: TiDBContext.Close L1
    pub fn close(&mut self) -> Result<(), Error> {
        // Drop all statement handles first so bound long data and cursor row containers
        // release their trackers and temporary spill files before Session::close().
        self.stmts.clear();
        crate::route_trace::forget(self.session.vars().connection_id);
        self.session.close();
        Ok(())
    }

    /// Returns protocol column metadata (including default values) for `COM_FIELD_LIST`.
    // go: TiDBContext.FieldList L1
    pub async fn field_list(&mut self, table: &str) -> Result<Vec<Info>, Error> {
        self.session.follow_domain_info_schema();
        let fields = self.session.field_list(table).await?;
        Ok(fields
            .iter()
            .map(crate::convert::convert_column_info)
            .collect())
    }

    /// Looks up a prepared statement by ID (`driver_tidb.go:398-404`).
    // go: TiDBContext.GetStatement L1
    pub fn get_statement(&self, stmt_id: u32) -> Option<&dyn PreparedStatement> {
        self.stmts.get(&stmt_id).map(|s| s.as_ref())
    }

    /// Returns all currently registered binary prepared statement IDs in ascending order.
    // glue: accessor for PocSessionCtx thin SET SESSION_STATES bridge
    pub fn prepared_stmt_ids(&self) -> Vec<u32> {
        let mut ids: Vec<u32> = self.stmts.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// If `stmt_id` is a deferred-error tombstone recorded during `SET SESSION_STATES`, returns
    /// its deferred error.
    // glue: accessor for PocSessionCtx thin SET SESSION_STATES bridge
    pub fn tombstone_error(&self, stmt_id: u32) -> Option<Error> {
        self.session
            .vars()
            .state
            .prepared_stmts
            .get(&stmt_id)
            .and_then(|ptr| ptr.downcast_ref::<TombstonePreparedStmt>())
            .map(|t| t.deferred_err.clone())
    }

    /// Prepares a binary-protocol SQL statement and registers it in `self.stmts`
    /// (`driver_tidb.go:407-432`).
    // glue: UTF-8 wrapper delegating to TiDBContext::prepare_bytes
    pub async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        self.prepare_bytes(sql.as_bytes()).await
    }

    /// Prepares a binary-protocol SQL statement from raw wire bytes (`#582`).
    // go: TiDBContext.Prepare L2 (raw-byte entry point accepting wire bytes for per-token charset parsing per #582)
    pub async fn prepare_bytes(
        &mut self,
        sql: &[u8],
    ) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        self.session.follow_domain_info_schema();
        let info = self.session.prepare_stmt_bytes(sql).await?;
        let stmt_id = info.stmt_id;
        let param_count = info.param_count;
        let decoded_sql = self
            .session
            .vars()
            .state
            .prepared_stmts
            .get(&stmt_id)
            .and_then(|ptr| {
                ptr.downcast_ref::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
            })
            .map(|ps| ps.lock().stmt_text.clone())
            .unwrap_or_else(|| tidb_parser::go_utf8_replace_per_byte(sql));
        let stmt = TiDBStatement::new(stmt_id, param_count, decoded_sql);
        let columns: Vec<Info> = info
            .fields
            .iter()
            .map(crate::convert::convert_column_info)
            .collect();
        let params: Vec<Info> = (0..param_count)
            .map(|_| Info {
                tp: mysql::TypeBlob,
                ..Info::default()
            })
            .collect();
        self.stmts.insert(stmt_id, Box::new(stmt));
        Ok((stmt_id, columns, params))
    }

    /// Temporarily removes a prepared statement by ID for mutable execution/fetch.
    // glue: checkout statement from TiDBContext.stmts
    pub fn take_statement(&mut self, stmt_id: u32) -> Option<Box<dyn PreparedStatement>> {
        self.stmts.remove(&stmt_id)
    }

    /// Restores a previously checked-out prepared statement into `TiDBContext.stmts`.
    // glue: return checked-out statement to TiDBContext.stmts
    pub fn put_statement(&mut self, stmt: Box<dyn PreparedStatement>) {
        self.stmts.insert(stmt.id(), stmt);
    }

    /// Encodes all prepared statements (text `PREPARE` and binary `COM_STMT_PREPARE`) into
    /// `session_states` (Go `pkg/server/driver_tidb.go:440-476`). Rejects migration with
    /// `ErrCannotMigrateSession` (8146) when any binary prepared statement has unbound
    /// `COM_STMT_SEND_LONG_DATA` parameter buffers or an active cursor with unfetched rows.
    // go: TiDBContext.EncodeSessionStates L1
    pub fn encode_session_states(&self, session_states: &mut SessionStates) -> Result<(), Error> {
        Self::encode_session_states_for(self.session.vars(), &self.stmts, None, session_states)
    }

    /// Canonical implementation of `TiDBContext.EncodeSessionStates`, shared by direct
    /// [`TiDBContext::encode_session_states`], binary-executed `SHOW SESSION_STATES` (where the
    /// executing statement is temporarily checked out of `stmts`), and `PocSessionCtx`.
    // glue: shared server-layer implementation for TiDBContext.EncodeSessionStates
    pub fn encode_session_states_for(
        session_vars: &tidb_sessionctx::variable::session::SessionVars,
        stmts: &HashMap<u32, Box<dyn PreparedStatement>>,
        active: Option<&dyn PreparedStatement>,
        session_states: &mut SessionStates,
    ) -> Result<(), Error> {
        let mut prepared_stmts: HashMap<u32, PreparedStmtInfo> =
            HashMap::with_capacity(session_vars.state.prepared_stmts.len());
        for (&prepared_id, prepared_obj) in &session_vars.state.prepared_stmts {
            if let Some(ps_mutex) = prepared_obj.downcast_ref::<parking_lot::Mutex<PlanCacheStmt>>()
            {
                let ps = ps_mutex.lock();
                prepared_stmts.insert(
                    prepared_id,
                    PreparedStmtInfo {
                        name: String::new(),
                        stmt_text: ps.stmt_text.clone(),
                        stmt_db: ps.stmt_db.clone(),
                        param_types: Vec::new(),
                    },
                );
            } else if let Some(tomb) = prepared_obj.downcast_ref::<TombstonePreparedStmt>() {
                prepared_stmts.insert(
                    prepared_id,
                    PreparedStmtInfo {
                        name: String::new(),
                        stmt_text: tomb.sql.clone(),
                        stmt_db: String::new(),
                        param_types: Vec::new(),
                    },
                );
            } else {
                return Err(tidb_base::errors::new("invalid PlanCacheStmt type"));
            }
        }
        for (name, &id) in &session_vars.state.prepared_stmt_name_to_id {
            // Only text protocol statements have names.
            if let Some(info) = prepared_stmts.get_mut(&id) {
                info.name = name.clone();
            }
        }
        let mut stmt_entries: Vec<(u32, &dyn PreparedStatement)> =
            stmts.iter().map(|(&id, s)| (id, s.as_ref())).collect();
        if let Some(stmt) = active {
            stmt_entries.push((stmt.id(), stmt));
        }
        stmt_entries.sort_unstable_by_key(|(id, _)| *id);
        for (id, stmt) in stmt_entries {
            // Only binary protocol statements have paramTypes.
            let prepared_stmt_info = match prepared_stmts.get_mut(&id) {
                Some(info) => info,
                None => {
                    if let Some(stmt_db) = stmt.fallback_stmt_db() {
                        prepared_stmts
                            .entry(id)
                            .or_insert_with(|| PreparedStmtInfo {
                                name: String::new(),
                                stmt_text: stmt.sql().to_owned(),
                                stmt_db: stmt_db.to_owned(),
                                param_types: Vec::new(),
                            })
                    } else {
                        return Err(tidb_base::errors::new(format!(
                            "prepared statement {id} not found"
                        )));
                    }
                }
            };
            // Bound params are sent by COM_STMT_SEND_LONG_DATA, the proxy can wait for COM_STMT_EXECUTE.
            if stmt.bound_params().iter().any(|p| p.is_some()) {
                return Err(tidb_privilege::ErrCannotMigrateSession
                    .gen_with_stack_by_args(go_args!["prepared statements have bound params"]));
            }
            if stmt.get_cursor_active() {
                return Err(tidb_privilege::ErrCannotMigrateSession
                    .gen_with_stack_by_args(go_args!["prepared statements have unfetched rows"]));
            }
            prepared_stmt_info.param_types = stmt.get_params_type().to_vec();
        }
        session_states.prepared_stmts = Some(prepared_stmts);
        Ok(())
    }

    /// Restores prepared statements from `session_states` (Go `pkg/server/driver_tidb.go:480-520`):
    /// preserves each statement's original `stmt_id`, `stmt_db`, `param_types`, and text-protocol
    /// `prepared_stmt_name_to_id` mapping. Prepared DML or not-yet-ported statements (`1836`,
    /// `1290`, or `blocked-by:*`) are isolated as explicit deferred-error tombstones so they do
    /// not poison restoration of the rest of the session's read-only prepared statements.
    // go: TiDBContext.DecodeSessionStates L2 (restores binary & named text prepared statements; isolates DML/blocked statements as deferred-error tombstones)
    pub async fn decode_session_states(
        &mut self,
        session_states: &SessionStates,
    ) -> Result<(), Error> {
        let Some(prepared_stmts) = session_states.prepared_stmts.as_ref() else {
            return Ok(());
        };
        if prepared_stmts.is_empty() {
            return Ok(());
        }

        let saved_prepared_stmt_id = self.session.vars_mut().get_next_prepared_stmt_id();
        let saved_current_db = self.session.vars().current_db.clone();

        let mut entries: Vec<(u32, &tidb_sessionctx::sessionstates::PreparedStmtInfo)> =
            prepared_stmts
                .iter()
                .map(|(&id, info)| (id, info))
                .collect();
        entries.sort_by_key(|(id, _)| *id);

        let result: Result<(), Error> = async {
            for (id, info) in entries {
                self.session
                    .vars_mut()
                    .set_next_prepared_stmt_id(id.wrapping_sub(1));
                self.session.vars_mut().current_db = info.stmt_db.clone();

                if info.name.is_empty() {
                    match self.prepare(&info.stmt_text).await {
                        Ok((stmt_id, _, _)) => {
                            if let Some(stmt) = self.stmts.get_mut(&stmt_id) {
                                stmt.set_params_type(info.param_types.clone());
                            }
                        }
                        Err(err) if is_read_only_or_blocked_prepare_error(&err) => {
                            tidb_base::log_warn!(
                                "deferring unsupported or write prepared statement during SET SESSION_STATES",
                                "stmt_id" => id,
                                "error" => &err,
                            );
                            let tombstone_session = Arc::new(TombstonePreparedStmt {
                                stmt_id: id,
                                sql: info.stmt_text.clone(),
                                deferred_err: err.clone(),
                            });
                            self.session
                                .vars_mut()
                                .add_prepared_stmt(id, tombstone_session)?;
                            self.stmts.insert(
                                id,
                                Box::new(TombstonePreparedStatement::new(
                                    id,
                                    info.stmt_text.clone(),
                                    info.param_types.clone(),
                                    err,
                                )),
                            );
                        }
                        Err(err) => return Err(err),
                    }
                } else {
                    match self
                        .session
                        .prepare_named_stmt(&info.name, &info.stmt_text)
                        .await
                    {
                        Ok(_) => {}
                        Err(err) if is_read_only_or_blocked_prepare_error(&err) => {
                            tidb_base::log_warn!(
                                "deferring unsupported or write named prepared statement during SET SESSION_STATES",
                                "stmt_id" => id,
                                "name" => info.name.as_str(),
                                "error" => &err,
                            );
                            let tombstone_session = Arc::new(TombstonePreparedStmt {
                                stmt_id: id,
                                sql: info.stmt_text.clone(),
                                deferred_err: err,
                            });
                            self.session
                                .vars_mut()
                                .add_prepared_stmt(id, tombstone_session)?;
                            self.session
                                .vars_mut()
                                .state
                                .prepared_stmt_name_to_id
                                .insert(info.name.clone(), id);
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            Ok(())
        }
        .await;

        self.session
            .vars_mut()
            .set_next_prepared_stmt_id(saved_prepared_stmt_id.wrapping_sub(1));
        self.session.vars_mut().current_db = saved_current_db;
        result
    }

    /// Returns TopSQL statement statistics (`None` until TopSQL is ported).
    // go: TiDBContext.GetStmtStats L2 (TopSQL statement stats are not ported yet)
    pub fn get_stmt_stats(&self) -> Option<()> {
        None
    }
}

#[async_trait]
impl QueryCtx for TiDBContext {
    // glue: QueryCtx.status
    fn status(&self) -> u16 {
        self.session.vars().status()
    }

    // glue: QueryCtx.last_message
    fn last_message(&self) -> String {
        self.session.vars().stmt_ctx().get_message()
    }

    // glue: QueryCtx.affected_rows
    fn affected_rows(&self) -> u64 {
        self.session.vars().stmt_ctx().affected_rows()
    }

    // glue: QueryCtx.last_insert_id
    fn last_insert_id(&self) -> u64 {
        self.session.last_insert_id()
    }

    // glue: QueryCtx.warnings
    fn warnings(&self) -> Vec<SQLWarn> {
        self.get_warnings()
    }

    // glue: QueryCtx.warning_count
    fn warning_count(&self) -> u16 {
        self.warning_count()
    }

    // glue: QueryCtx.max_allowed_packet
    fn max_allowed_packet(&self) -> u64 {
        self.session.vars().max_allowed_packet
    }

    // glue: QueryCtx.connection_id
    fn connection_id(&self) -> u64 {
        self.session.vars().connection_id
    }

    // glue: QueryCtx.session_alias
    fn session_alias(&self) -> String {
        self.session.vars().session_alias.clone()
    }

    // glue: QueryCtx.enable_redact_log
    fn enable_redact_log(&self) -> String {
        self.session.vars().enable_redact_log.clone()
    }

    // glue: QueryCtx.set_connection_status
    fn set_connection_status(&mut self, status: i32) {
        self.session.vars_mut().connection_status = status;
    }

    // glue: QueryCtx.add_in_packet_bytes
    fn add_in_packet_bytes(&self, bytes: u64) {
        self.session
            .vars()
            .in_packet_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    // glue: QueryCtx.add_out_packet_bytes
    fn add_out_packet_bytes(&self, bytes: u64) {
        self.session
            .vars()
            .out_packet_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    // glue: QueryCtx.get_character_set_results
    fn get_character_set_results(&mut self) -> Result<String, Error> {
        self.session
            .vars_mut()
            .get_session_or_global_system_var("character_set_results")
    }

    // glue: QueryCtx.character_set_results_fast
    fn character_set_results_fast(&self) -> Option<&str> {
        self.session
            .vars()
            .systems()
            .get("character_set_results")
            .map(String::as_str)
    }

    // glue: QueryCtx.get_character_set_client
    fn get_character_set_client(&mut self) -> Result<String, Error> {
        self.session
            .vars_mut()
            .get_session_or_global_system_var("character_set_client")
    }

    // glue: QueryCtx.character_set_client_fast
    fn character_set_client_fast(&self) -> Option<&str> {
        self.session
            .vars()
            .systems()
            .get("character_set_client")
            .map(String::as_str)
    }

    // glue: QueryCtx.fast_wait_timeout
    fn fast_wait_timeout(&self) -> Option<u64> {
        match self.session.vars().systems().get("wait_timeout") {
            Some(s) => s.parse::<u64>().ok(),
            None => Some(DefWaitTimeout as u64),
        }
    }

    // glue: QueryCtx.try_add_metrics
    fn try_add_metrics(&self, cmd: u8, cost: std::time::Duration, err: Option<&Error>) -> bool {
        if cmd == mysql::ComQuery && self.is_last_execute_ddl() {
            return true;
        }
        let vars = self.session.vars();
        let rg = if vars.resource_group_name.is_empty() {
            tidb_metrics::DEFAULT_RESOURCE_GROUP
        } else {
            vars.resource_group_name.as_str()
        };
        tidb_metrics::query_total_inc(cmd, err.is_none(), rg);
        let sc = vars.stmt_ctx();
        let stmt_type = sc.stmt_type();
        let sql_type = if stmt_type.is_empty() {
            tidb_metrics::GENERAL
        } else {
            stmt_type.as_str()
        };
        let stmt_rg = if sc.resource_group_name.is_empty() {
            vars.resource_group_name.as_str()
        } else {
            sc.resource_group_name.as_str()
        };
        let ed = sc.get_exec_details();
        let req_count = u64::try_from(ed.request_count).unwrap_or(0) as f64;
        let processed_keys = ed
            .scan_detail
            .as_ref()
            .map(|sd| u64::try_from(sd.processed_keys).unwrap_or(0) as f64);
        if !tidb_base::config::get_global_config()
            .status
            .record_db_label
        {
            tidb_metrics::observe_query_duration(sql_type, "", stmt_rg, cost);
            tidb_metrics::observe_query_rpc_count(sql_type, "", req_count);
            if let Some(keys) = processed_keys {
                tidb_metrics::observe_query_processed_keys(sql_type, "", keys);
            }
            return true;
        }
        for db_name in &self.db_names() {
            tidb_metrics::observe_query_duration(sql_type, db_name, stmt_rg, cost);
            tidb_metrics::observe_query_rpc_count(sql_type, db_name, req_count);
            if let Some(keys) = processed_keys {
                tidb_metrics::observe_query_processed_keys(sql_type, db_name, keys);
            }
        }
        true
    }

    // glue: QueryCtx.get_global_system_var
    fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
        self.session
            .vars()
            .global_vars_accessor
            .get_global_sys_var(name)
    }

    // glue: QueryCtx.match_identity
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        self.session
            .match_identity(self.priv_handle.as_ref(), user, host)
    }

    // glue: QueryCtx.auth_plugin_for_user
    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error> {
        self.session
            .auth_plugin_for_user(self.priv_handle.as_ref(), auth_user, auth_host)
    }

    // glue: QueryCtx.get_user_resources
    fn get_user_resources(&self, auth_user: &str, auth_host: &str) -> Result<i64, Error> {
        let Some(handle) = self.priv_handle.as_ref() else {
            return Ok(0);
        };
        let up = UserPrivileges::new("", "", Arc::clone(handle));
        up.get_user_resources(auth_user, auth_host)
    }

    // glue: QueryCtx.auth
    async fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        self.session
            .auth(
                self.priv_handle.as_ref(),
                user,
                auth_data,
                salt,
                is_unix_socket,
            )
            .await
    }

    // glue: QueryCtx.auth_without_verification
    fn auth_without_verification(&mut self, user: &UserIdentity) -> bool {
        self.session
            .auth_without_verification(self.priv_handle.as_ref(), user)
    }

    // glue: QueryCtx.set_port
    fn set_port(&mut self, port: &str) {
        self.session.set_port(port);
    }

    // glue: QueryCtx.set_compression_level
    fn set_compression_level(&mut self, level: i32) {
        self.session.set_compression_level(level);
    }

    // glue: QueryCtx.set_compression_algorithm
    fn set_compression_algorithm(&mut self, alg: isize) {
        self.session.set_compression_algorithm(alg);
    }

    // glue: QueryCtx.has_connection_admin_priv
    fn has_connection_admin_priv(&self) -> bool {
        let Some(pm) = self.session.privilege_manager() else {
            return false;
        };
        pm.request_dynamic_verification(
            &self.session.vars().active_roles,
            "CONNECTION_ADMIN",
            false,
        )
    }

    // glue: QueryCtx.set_client_capability
    fn set_client_capability(&mut self, capability: u32) {
        self.session.set_client_capability(capability);
    }

    // glue: QueryCtx.set_collation
    fn set_collation(&mut self, co_id: i32) -> Result<(), Error> {
        self.session.set_collation(co_id)
    }

    // glue: QueryCtx.set_session_manager
    fn set_session_manager(&mut self, sm: Option<Arc<dyn SessionManager>>) {
        self.session.set_session_manager(sm);
    }

    // glue: QueryCtx.show_process
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        self.session.show_process()
    }

    // glue: QueryCtx.sql_killer
    fn sql_killer(&self) -> Arc<SqlKiller> {
        self.session.sql_killer()
    }

    // glue: QueryCtx.kill_cancel
    fn kill_cancel(&self) -> KillCancel {
        self.session.kill_cancel()
    }

    // glue: QueryCtx.process_info_slot
    fn process_info_slot(&self) -> Arc<tidb_sessionctx::session_mgr::ProcessInfoSlot> {
        self.session.process_info_slot()
    }

    // glue: QueryCtx.txn_info_provider
    fn txn_info_provider(&self) -> Option<tidb_sessionctx::session_mgr::TxnInfoProvider> {
        Some(self.session.txn_info_provider())
    }

    // glue: QueryCtx.on_stmt_error_for_next_action
    fn on_stmt_error_for_next_action(
        &mut self,
        point: StmtErrorHandlePoint,
        err: Error,
    ) -> (StmtErrorAction, Result<(), Error>) {
        self.session.on_stmt_error_for_next_action(point, err)
    }

    // glue: QueryCtx.set_retrying
    fn set_retrying(&mut self, retrying: bool) {
        self.session.vars_mut().state.retry_info.retrying = retrying;
    }

    // glue: QueryCtx.is_retrying
    fn is_retrying(&self) -> bool {
        self.session.vars().state.retry_info.retrying
    }

    // glue: QueryCtx.parse
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        self.parse_bytes(sql.as_bytes())
    }

    // glue: QueryCtx.parse_bytes delegating to Session::parse_bytes (Go session.Parse)
    fn parse_bytes(&mut self, sql: &[u8]) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let parsed = self.session.parse_bytes(sql)?;
        let out = parsed.output;
        let opts = parsed.opts;
        let client_enc = parsed.client_enc;
        let warns = out.warnings.iter().map(parser_warning).collect();
        let is_exact_single = out.stmts.len() == 1
            && out
                .stmt_spans
                .first()
                .is_some_and(|sp| sp.start() == 0 && sp.end() == sql.len());
        self.last_parsed_sql_bytes = (!is_exact_single).then(|| Arc::from(sql));
        let mut stmts = Vec::with_capacity(out.stmts.len());
        for idx in 0..out.stmts.len() {
            let orig_bytes = out.stmt_raw_bytes(sql, idx).to_vec();
            let raw_sql = out.stmt_text_decoded(sql, opts.charset_client, idx);
            stmts.push((orig_bytes, raw_sql));
        }
        let stmts = out
            .stmts
            .into_iter()
            .zip(stmts)
            .map(|(node, (orig_bytes, raw_sql))| QueryStmt {
                node: Box::new(node),
                raw_sql,
                orig_bytes,
                client_enc,
            })
            .collect();
        Ok((stmts, warns))
    }

    // glue: QueryCtx.execute_stmt delegating to TiDBContext::execute_stmt
    async fn execute_stmt(
        &mut self,
        stmt: QueryStmt,
    ) -> Result<Option<Box<dyn driver::ResultSet>>, Error> {
        let rs = TiDBContext::execute_stmt(self, stmt).await?;
        Ok(rs.map(|r| Box::new(r) as Box<dyn driver::ResultSet>))
    }

    // glue: QueryCtx.execute_stmt_with_source delegating to TiDBContext::execute_stmt_with_source
    async fn execute_stmt_with_source(
        &mut self,
        stmt: QueryStmt,
        source_sql: &str,
    ) -> Result<Option<Box<dyn driver::ResultSet>>, Error> {
        let rs = TiDBContext::execute_stmt_with_source(self, stmt, source_sql).await?;
        Ok(rs.map(|r| Box::new(r) as Box<dyn driver::ResultSet>))
    }

    // glue: QueryCtx.execute_stmt_with_source_bytes delegating to TiDBContext::execute_stmt_with_source_bytes
    async fn execute_stmt_with_source_bytes(
        &mut self,
        stmt: QueryStmt,
        source_bytes: &[u8],
    ) -> Result<Option<Box<dyn driver::ResultSet>>, Error> {
        let rs = TiDBContext::execute_stmt_with_source_bytes(self, stmt, source_bytes).await?;
        Ok(rs.map(|r| Box::new(r) as Box<dyn driver::ResultSet>))
    }

    // glue: QueryCtx.close
    fn close(&mut self) -> Result<(), Error> {
        TiDBContext::close(self)
    }

    // glue: QueryCtx.user
    fn user(&self) -> Option<UserIdentity> {
        self.session.vars().user.clone()
    }

    // glue: QueryCtx.resource_group_name
    fn resource_group_name(&self) -> String {
        self.session.vars().resource_group_name.clone()
    }

    // glue: QueryCtx.client_capability
    fn client_capability(&self) -> u32 {
        self.session.vars().client_capability
    }

    // glue: QueryCtx.in_txn
    fn in_txn(&self) -> bool {
        self.session.vars().in_txn()
    }

    // glue: QueryCtx.idle_transaction_timeout
    fn idle_transaction_timeout(&self) -> i64 {
        self.session.vars().idle_transaction_timeout
    }

    // glue: QueryCtx.get_system_var
    fn get_system_var(&self, name: &str) -> (String, bool) {
        self.session.vars().get_system_var(name)
    }

    // glue: QueryCtx.multi_statement_mode
    fn multi_statement_mode(&self) -> i64 {
        self.session.vars().multi_statement_mode
    }

    // glue: QueryCtx.set_in_multi_stmts
    fn set_in_multi_stmts(&mut self, in_multi: bool) {
        self.session.vars_mut().in_multi_stmts = in_multi;
    }

    // glue: QueryCtx.append_warnings
    fn append_warnings(&mut self, warns: &[SQLWarn]) {
        self.session.vars().stmt_ctx().append_warnings(warns);
    }

    // glue: QueryCtx.detach_mem_disk_tracker
    fn detach_mem_disk_tracker(&self) {
        self.session.vars().stmt_ctx().detach_mem_disk_tracker();
    }

    // glue: QueryCtx.readable_txn_mode
    fn readable_txn_mode(&self) -> String {
        self.session.vars().get_readable_txn_mode()
    }

    // glue: QueryCtx.txn_timestamp
    fn txn_timestamp(&self) -> u64 {
        let txn_ctx = &self.session.vars().state.txn_ctx;
        if txn_ctx.start_ts != 0 {
            txn_ctx.start_ts
        } else {
            txn_ctx.stale_read_ts
        }
    }

    // glue: QueryCtx.stmt_type
    fn stmt_type(&self) -> String {
        self.session.vars().stmt_ctx().stmt_type()
    }

    // glue: QueryCtx.stmt_resource_group_name
    fn stmt_resource_group_name(&self) -> String {
        let rg = self.session.vars().stmt_ctx().resource_group_name.clone();
        if rg.is_empty() {
            self.session.vars().resource_group_name.clone()
        } else {
            rg
        }
    }

    // glue: QueryCtx.exec_details_metrics
    fn exec_details_metrics(&self) -> (u64, Option<u64>) {
        let ed = self.session.vars().stmt_ctx().get_exec_details();
        let req_cnt = u64::try_from(ed.request_count).unwrap_or(0);
        let processed = ed
            .scan_detail
            .as_ref()
            .map(|sd| u64::try_from(sd.processed_keys).unwrap_or(0));
        (req_cnt, processed)
    }

    // glue: QueryCtx.db_names (Go session.GetDBNames)
    fn db_names(&self) -> Vec<String> {
        tidb_session::session::get_db_names(self.session.vars())
    }

    // glue: QueryCtx.is_last_execute_ddl
    fn is_last_execute_ddl(&self) -> bool {
        self.session
            .value(tidb_session::session::LastExecuteDDL)
            .is_some()
    }

    // glue: QueryCtx.set_command_value
    fn set_command_value(&mut self, cmd: u8) {
        self.session.set_command_value(cmd);
    }

    // glue: QueryCtx.set_process_info
    fn set_process_info(
        &mut self,
        sql: &str,
        t: std::time::SystemTime,
        command: u8,
        max_execution_time: u64,
    ) {
        self.session
            .set_process_info(sql, t, command, max_execution_time);
    }

    // glue: QueryCtx.reset_packet_bytes
    fn reset_packet_bytes(&self) {
        self.session
            .vars()
            .in_packet_bytes
            .store(0, Ordering::Relaxed);
        self.session
            .vars()
            .out_packet_bytes
            .store(0, Ordering::Relaxed);
    }

    // glue: QueryCtx.set_connection_info
    fn set_connection_info(
        &mut self,
        info: tidb_sessionctx::variable::session_methods::ConnectionInfo,
    ) {
        self.session.vars_mut().connection_info = Some(info);
    }

    // glue: QueryCtx.field_list
    async fn field_list(&mut self, table: &str) -> Result<Vec<Info>, Error> {
        TiDBContext::field_list(self, table).await
    }

    // glue: QueryCtx.prepare
    async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        TiDBContext::prepare(self, sql).await
    }

    // glue: QueryCtx.prepare_bytes
    async fn prepare_bytes(&mut self, sql: &[u8]) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        TiDBContext::prepare_bytes(self, sql).await
    }

    // glue: QueryCtx.get_statement
    fn get_statement(&self, stmt_id: u32) -> Option<&dyn PreparedStatement> {
        TiDBContext::get_statement(self, stmt_id)
    }

    // glue: QueryCtx.take_statement
    fn take_statement(&mut self, stmt_id: u32) -> Option<Box<dyn PreparedStatement>> {
        TiDBContext::take_statement(self, stmt_id)
    }

    // glue: QueryCtx.put_statement
    fn put_statement(&mut self, stmt: Box<dyn PreparedStatement>) {
        TiDBContext::put_statement(self, stmt);
    }

    // glue: QueryCtx.set_status_flag
    fn set_status_flag(&mut self, flag: u16, on: bool) {
        self.session.vars_mut().set_status_flag(flag, on);
    }

    // glue: QueryCtx.mem_tracker
    fn mem_tracker(&self) -> Option<Arc<Tracker>> {
        Some(Arc::clone(&self.session.vars().mem_root))
    }

    // glue: QueryCtx.mem_quota_query
    fn mem_quota_query(&self) -> i64 {
        self.session.vars().mem_quota_query
    }

    // glue: QueryCtx.init_chunk_size
    fn init_chunk_size(&self) -> usize {
        self.session.vars().init_chunk_size.max(1) as usize
    }

    // glue: QueryCtx.max_chunk_size
    fn max_chunk_size(&self) -> usize {
        self.session.vars().max_chunk_size.max(1) as usize
    }

    // glue: QueryCtx.enable_lazy_cursor_fetch
    fn enable_lazy_cursor_fetch(&self) -> bool {
        self.session.vars().enable_lazy_cursor_fetch
    }

    // glue: QueryCtx.prepare_for_stmt_fetch
    fn prepare_for_stmt_fetch(&mut self) {
        let vars = self.session.vars_mut();
        vars.start_time = tidb_base::gostd::time::now();
        vars.stmt_ctx().set_warnings(Vec::new());
        vars.sys_error_count = 0;
        vars.sys_warning_count = 0;
    }

    // glue: QueryCtx.set_alloc
    fn set_alloc(&mut self, alloc: Option<Arc<dyn tidb_chunk::alloc::Allocator>>) {
        self.session.vars_mut().set_alloc(alloc);
    }

    // glue: QueryCtx.clear_alloc
    fn clear_alloc(
        &mut self,
        alloc: Option<&mut Arc<dyn tidb_chunk::alloc::Allocator>>,
        has_err: bool,
    ) {
        self.session.vars_mut().clear_alloc(alloc, has_err);
    }

    // glue: QueryCtx.sql_cpu_usages
    fn sql_cpu_usages(&self) -> Option<Arc<tidb_execdetails::ppcpuusage::SQLCPUUsages>> {
        Some(Arc::clone(&self.session.vars().sql_cpu_usages))
    }

    // glue: QueryCtx.txn_info_snapshot
    fn txn_info_snapshot(&self) -> Option<tidb_sessionctx::session_mgr::TxnInfoSnapshot> {
        self.session.txn_info_snapshot()
    }

    // glue: QueryCtx.related_table_for_mdl
    fn related_table_for_mdl(
        &self,
    ) -> Option<tidb_sessionctx::variable::session_state::RelatedTableForMDL> {
        self.session
            .vars()
            .state
            .txn_ctx
            .related_table_for_mdl()
            .cloned()
    }

    // glue: QueryCtx.in_restricted_sql
    fn in_restricted_sql(&self) -> bool {
        self.session.vars().in_restricted_sql
    }

    // glue: QueryCtx.as_tidb_session
    fn as_tidb_session(&self) -> Option<&Session> {
        Some(&self.session)
    }

    // glue: QueryCtx.as_tidb_session_mut
    fn as_tidb_session_mut(&mut self) -> Option<&mut Session> {
        Some(&mut self.session)
    }

    // glue: QueryCtx.live_mdl_slots
    fn live_mdl_slots(&self) -> Vec<Arc<parking_lot::Mutex<SessionMdlState>>> {
        vec![self.session.vars().live_mdl_slot()]
    }

    // glue: QueryCtx.sync_binary_prepared_stmts_for_session_states
    fn sync_binary_prepared_stmts_for_session_states(
        &mut self,
        active: Option<&dyn PreparedStatement>,
    ) {
        let mut states = SessionStates::default();
        let res = match active {
            None => self.encode_session_states(&mut states),
            Some(stmt) => Self::encode_session_states_for(
                self.session.vars(),
                &self.stmts,
                Some(stmt),
                &mut states,
            ),
        };
        let encoded = res.map(|()| states.prepared_stmts.unwrap_or_default());
        self.session.vars_mut().state.server_encoded_prepared_stmts = Some(encoded);
    }

    // glue: QueryCtx.clear_binary_prepared_stmts_for_session_states
    fn clear_binary_prepared_stmts_for_session_states(&mut self) {
        self.session.vars_mut().state.server_encoded_prepared_stmts = None;
    }

    // glue: QueryCtx.as_any
    fn as_any(&self) -> &dyn Any {
        self
    }

    // glue: QueryCtx.as_any_mut
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Returns true when `stmt` may invoke `SHOW SESSION_STATES` (directly or via SQL `EXECUTE`).
// glue: pre-filter for syncing server-layer binary prepared statements before SHOW SESSION_STATES
pub fn stmt_may_encode_session_states(stmt: &tidb_parser::ast::Stmt) -> bool {
    matches!(
        stmt,
        tidb_parser::ast::Stmt::Show(s) if s.tp == tidb_parser::ast::ShowStmtType::SessionStates
    ) || matches!(stmt, tidb_parser::ast::Stmt::Execute(_))
}

#[async_trait]
impl driver::ResultSet for crate::resultset::ResultSet {
    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::new_chunk
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        crate::resultset::ResultSet::new_chunk(self)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::reuse_or_new_chunk
    fn reuse_or_new_chunk(&mut self, cached: &mut Option<Chunk>) -> Result<Chunk, Error> {
        crate::resultset::ResultSet::reuse_or_new_chunk(self, cached)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::next
    async fn next(&mut self, ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::next(self, se, req).await
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::finish
    async fn finish(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::finish(self, se).await
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::close
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::close(self, se).await
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::is_closed
    fn is_closed(&self) -> bool {
        crate::resultset::ResultSet::is_closed(self)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::columns
    fn columns<'a>(&'a mut self, ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::columns(self, se)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::columns_arc
    fn columns_arc(&mut self, ctx: &dyn QueryCtx) -> Result<Arc<Vec<Info>>, Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::columns_arc(self, se)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::cached_column_meta
    fn cached_column_meta(
        &mut self,
        ctx: &dyn QueryCtx,
    ) -> Result<Option<Arc<crate::column::CachedColumnMeta>>, Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::cached_column_meta(self, se)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::field_types
    fn field_types(&mut self, ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::field_types(self, se)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::on_fetch_returned
    fn on_fetch_returned(&mut self, ctx: &mut dyn QueryCtx) {
        // Go's OnFetchReturned has no error: a context without a session has no slow log.
        if let Some(se) = ctx.as_tidb_session_mut() {
            crate::resultset::ResultSet::on_fetch_returned(self, se);
        }
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::try_detach
    async fn try_detach(
        &mut self,
        ctx: &mut dyn QueryCtx,
    ) -> Result<driver::TryDetachResult, Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::try_detach(self, se).await
    }
}

/// A parser warning as Go's `ParseSQL` appends it (`util.SyntaxWarn`): a TiDB error keeps its
/// class and code (see [`tidb_parser::Diagnostic::class`]), anything else is `ErrParse`.
// glue: util.SyntaxWarn of a parser warning (the Rust parser keeps the code and class apart)
fn parser_warning(d: &tidb_parser::Diagnostic) -> SQLWarn {
    SQLWarn {
        level: WarnLevelWarning.into(),
        err: if d.code != 0 {
            d.class.synthesize(d.code, d.msg_bytes().to_vec())
        } else {
            syntax_warn(d.msg_bytes())
        },
    }
}

#[cfg(test)]
mod syntax_warn_tests {
    use super::*;

    /// The decimal literal overflow warning is `types.ErrTruncatedWrongValue` (`ClassTypes`),
    /// so the client sees 1292, not `ErrUnknown` (1105).
    #[test]
    fn decimal_overflow_warning_is_truncated_wrong_value() {
        let sql = format!("select 9999999998{}", "7".repeat(81));
        let out = tidb_parser::parse(&sql, &tidb_parser::ParseOptions::default()).expect("parses");
        assert_eq!(out.warnings.len(), 1);
        let w = parser_warning(&out.warnings[0]);
        assert_eq!(w.level, WarnLevelWarning);
        let e = tidb_base::terror::to_sql_error(&w.err);
        assert_eq!(e.code, 1292);
        assert_eq!(
            String::from_utf8(e.message).unwrap(),
            format!("Truncated incorrect DECIMAL value: '{}'", "7".repeat(81))
        );
    }

    /// The parse errors of other `terror` classes keep their code: `1e500` is
    /// `types.ErrIllegalValueForType` (1367, `ClassTypes`), an unknown collation
    /// `charset.ErrUnknownCollation` (1273, `ClassDDL`).
    #[test]
    fn parse_errors_of_other_classes_keep_their_code() {
        for (sql, code, msg) in [
            (
                "select 1e500",
                1367,
                "Illegal double '1e500' value found during parsing",
            ),
            (
                "select 'a' collate no_such_collation",
                1273,
                "Unknown collation: 'no_such_collation'",
            ),
        ] {
            let err = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
                .expect_err("parse error");
            let e = tidb_base::terror::to_sql_error(&tidb_parser::format_parse_error_bytes(
                sql.as_bytes(),
                &err,
            ));
            assert_eq!(
                (e.code, String::from_utf8(e.message).unwrap()),
                (code, msg.to_owned()),
                "{sql}"
            );
        }
    }

    /// A parser warning that is not a TiDB error becomes Go's `ErrParse` warning.
    #[test]
    fn plain_parser_warning_becomes_err_parse() {
        let e = tidb_base::terror::to_sql_error(&syntax_warn(b"near '/*+' at line 1"));
        assert_eq!(e.code, 1064);
        assert_eq!(
            String::from_utf8(e.message).unwrap(),
            "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '/*+' at line 1"
        );
    }

    /// The `Scanner.Errorf` warning of `WITH PARSER` under a gbk client charset: Go's
    /// `SyntaxWarn` text keeps the raw gbk bytes of the `near` text (`pkg/parser/lexer.go:131-141`,
    /// `pkg/util/misc.go:173-186`), as the syntax-error path does.
    #[test]
    fn errorf_warning_keeps_the_raw_sql_bytes() {
        let opts = tidb_parser::ParseOptions {
            charset_client: "gbk",
            ..tidb_parser::ParseOptions::default()
        };
        let sql: &[u8] = b"CREATE INDEX idx ON t (a) WITH PARSER ngram COMMENT '\xc4\xe3\xba\xc3'";
        let out = tidb_parser::parse_bytes(sql, &opts).expect("parses");
        assert_eq!(out.warnings.len(), 1);
        let e = tidb_base::terror::to_sql_error(&syntax_warn(out.warnings[0].msg_bytes()));
        assert_eq!(e.code, 1064);
        let want: &[u8] = b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 51 near \"COMMENT '\xc4\xe3\xba\xc3'\"The WITH PARASER clause is parsed but ignored by all storage engines. ";
        assert_eq!(e.message, want);
    }
}
