//! go-file: pkg/executor/simple.go
//!
//! Utility / administrative simple executors (`ADMIN FLUSH ... PLAN_CACHE`, `KILL`).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use tidb_base::blocked::blocked;
use tidb_base::{Error, config, errors};
use tidb_chunk::chunk::Chunk;
use tidb_expression::errors::ErrFunctionsNoopImpl;
use tidb_parser::ast::SetRoleStmtType;
use tidb_parser::model::CIStr;
use tidb_planner::core::common_plans::{
    SimpleBeginStmt, SimpleKillStmt, SimpleRollbackStmt, SimpleSetRoleStmt, SimpleStmt,
    SimpleUseStmt,
};
use tidb_sessionctx::context::InstancePlanCache;
use tidb_sessionctx::globalconn::parse_conn_id;
use tidb_sessionctx::session_mgr::SessionManager;
use tidb_sessionctx::sessionstates::SessionStates;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::varsutil::{OffInt, OnInt};

use crate::exec::ExecCtx;
use crate::glue::{InfoSchemaRef, SessionContext};
use crate::internal::exec::executor::{BaseExecutor, BaseExecutorV2, Executor};

/// `ast.StatementScope` of `ADMIN FLUSH <scope> PLAN_CACHE`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatementScope {
    /// `ast.StatementScopeSession` (also the default, no keyword).
    Session,
    /// `ast.StatementScopeGlobal`.
    Global,
    /// `ast.StatementScopeInstance`.
    Instance,
}

/// executeAdminFlushPlanCache: the checks and the warning are Go's; `LastUpdateTime4PC`,
/// the session-level cache's `DeleteAll` and the domain's `SetExpiredTimeStamp4PC` only act on
/// session-level caches, which tidb-rs does not have (A3 spec §1.2); for `INSTANCE` the
/// instance-level cache is cleared (A3 decision 8). `cache` is
/// `domain.GetDomain(ctx).GetInstancePlanCache()`.
// go: SimpleExec.executeAdminFlushPlanCache L2 (clears the instance plan cache for INSTANCE, A3 decision 8; no session-level cache)
pub fn execute_admin_flush_plan_cache(
    vars: &mut SessionVars,
    scope: StatementScope,
    cache: Option<&dyn InstancePlanCache>,
) -> Result<(), Error> {
    // s.Tp != ast.AdminFlushPlanCache: the caller routes only this statement here.
    if scope == StatementScope::Global {
        return Err(errors::new(
            "Do not support the 'admin flush global scope.'",
        ));
    }
    if !vars.enable_prepared_plan_cache {
        vars.stmt_ctx()
            .append_warning(tidb_base::errors::new_no_stack_error(
                "The plan cache is disable. So there no need to flush the plan cache",
            ));
        return Ok(());
    }
    // now := ...; LastUpdateTime4PC = now; GetSessionPlanCache().DeleteAll(): there is no
    // session-level cache.
    if scope == StatementScope::Instance {
        // domain.SetExpiredTimeStamp4PC(now): read by session-level caches only.
        if let Some(cache) = cache {
            cache.delete_all();
        }
    }
    Ok(())
}

/// Decodes the JSON payload of `SET SESSION_STATES '<json>'` into [`SessionStates`] with exact
/// 64-bit integer precision (matching Go `SimpleExec.executeSetSessionStates` `json.Decoder` with
/// `UseNumber()`).
///
/// The session / server caller applies `TiDBContext::decode_session_states` (prepared statements)
/// followed by `Session::decode_session_states` (bindings boundary, `OrderByDependency` system
/// variables, and `SessionVars::decode_session_states`).
// go: SimpleExec.executeSetSessionStates L2 (parses SessionStates JSON; DecodeSessionStates runs in higher-rank Session/TiDBContext)
pub fn parse_set_session_states(session_states_json: &str) -> Result<SessionStates, Error> {
    let mut states = SessionStates::default();
    states.unmarshal_json(session_states_json.as_bytes())?;
    Ok(states)
}

/// Shared `KILL` statement execution used by both [`SimpleExec`] (new stack) and `--new-stack=off`.
// go: SimpleExec.executeKillStmt L2 (delegates cross-node kill via SessionManager::kill_remote_conn and guards unleased cluster server_id)
pub async fn execute_kill_stmt(
    stmt_ctx: Option<&StatementContext>,
    connection_id: u64,
    session_mgr: Option<&dyn SessionManager>,
    is_from_remote: bool,
    source_addr: &str,
    kill_stmt: &SimpleKillStmt,
) -> Result<(), Error> {
    let invalid_op = "Invalid operation. Please use 'KILL TIDB [CONNECTION | QUERY] [connectionID | CONNECTION_ID()]' instead";
    if kill_stmt.expr_invalid {
        return Err(errors::new(invalid_op));
    }
    if let Some(fn_name) = &kill_stmt.expr_func_name {
        if fn_name == "connection_id" {
            if let Some(sm) = session_mgr {
                sm.kill(connection_id, kill_stmt.query, false, false);
            }
            return Ok(());
        }
        return Err(errors::new(invalid_op));
    }

    let cfg = config::get_global_config();
    if !cfg.enable_global_kill {
        if kill_stmt.tidb_extension || cfg.compatible_kill_query {
            if let Some(sm) = session_mgr {
                sm.kill(kill_stmt.connection_id, kill_stmt.query, false, false);
            }
        } else if let Some(sc) = stmt_ctx {
            sc.append_warning(tidb_base::errors::new_no_stack_error(invalid_op));
        }
        return Ok(());
    }

    let Some(sm) = session_mgr else {
        return Ok(());
    };
    if is_from_remote {
        tidb_base::log_info!(
            "Killing connection in current instance redirected from remote TiDB",
            "conn" => kill_stmt.connection_id,
            "query" => kill_stmt.query,
            "sourceAddr" => source_addr,
        );
        sm.kill(kill_stmt.connection_id, kill_stmt.query, false, false);
        return Ok(());
    }

    let (gcid, is_truncated) = match parse_conn_id(kill_stmt.connection_id) {
        Ok(parsed) => parsed,
        Err(err) => {
            if let Some(sc) = stmt_ctx {
                sc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                    "Parse ConnectionID failed: {err}"
                )));
            }
            return Ok(());
        }
    };
    if is_truncated {
        let message = "Kill failed: Received a 32bits truncated ConnectionID, expect 64bits. Please execute 'KILL [CONNECTION | QUERY] ConnectionID' to send a Kill without truncating ConnectionID.";
        tidb_base::log_warn!(
            "Kill failed: Received a 32bits truncated ConnectionID, expect 64bits. Please execute 'KILL [CONNECTION | QUERY] ConnectionID' to send a Kill without truncating ConnectionID.",
            "conn" => kill_stmt.connection_id,
        );
        if let Some(sc) = stmt_ctx {
            sc.append_warning(tidb_base::errors::new_no_stack_error(message));
        }
        return Ok(());
    }

    let local_server_id = sm.server_id();
    if gcid.server_id != local_server_id {
        let res = if gcid.server_id == 0 {
            Err(errors::new(
                "Unexpected ZERO ServerID. Please file a bug to the TiDB Team",
            ))
        } else {
            sm.kill_remote_conn(gcid.server_id, gcid.to_conn_id(), kill_stmt.query)
                .await
        };
        if let Err(err) = res
            && let Some(sc) = stmt_ctx
        {
            sc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                "KILL remote connection failed: {err}"
            )));
        }
    } else if !sm.has_valid_server_id() {
        return Err(errors::new(
            "Kill failed: node does not hold a valid /tidb/server_id lease",
        ));
    } else {
        sm.kill(kill_stmt.connection_id, kill_stmt.query, false, false);
    }

    Ok(())
}

/// `SimpleExec` executes non-relational utility and transaction statements (`KILL`, `BEGIN`,
/// `COMMIT`, `ROLLBACK`, `USE`, etc.).
pub struct SimpleExec {
    pub(crate) base: BaseExecutor,
    pub(crate) stmt: SimpleStmt,
    pub(crate) is: Option<InfoSchemaRef>,
    pub(crate) stale_txn_start_ts: u64,
    pub(crate) is_from_remote: bool,
    pub(crate) done: bool,
    pub(crate) session_mgr: Option<Arc<dyn SessionManager>>,
    pub(crate) connection_id: u64,
    pub(crate) source_addr: String,
}

impl SimpleExec {
    /// Constructs a [`SimpleExec`].
    // glue: constructor from ExecutorBuilder::build_simple
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        base: BaseExecutor,
        stmt: SimpleStmt,
        is: Option<InfoSchemaRef>,
        stale_txn_start_ts: u64,
        is_from_remote: bool,
        session_mgr: Option<Arc<dyn SessionManager>>,
        connection_id: u64,
        source_addr: String,
    ) -> SimpleExec {
        SimpleExec {
            base,
            stmt,
            is,
            stale_txn_start_ts,
            is_from_remote,
            done: false,
            session_mgr,
            connection_id,
            source_addr,
        }
    }

    /// `SimpleExec.autoNewTxn` (`pkg/executor/simple.go:3040`): none of `KILL`, `BEGIN`,
    /// `COMMIT`, `ROLLBACK`, `USE`, `SET ROLE` triggers an implicit auto-new-txn commit here.
    // glue: SimpleExec.autoNewTxn subset for KILL/BEGIN/COMMIT/ROLLBACK/USE/SET ROLE
    pub fn auto_new_txn(&self) -> bool {
        match &self.stmt {
            SimpleStmt::Kill(_)
            | SimpleStmt::SetSessionStates(_)
            | SimpleStmt::SetResourceGroup(_)
            | SimpleStmt::DropQueryWatch(_)
            | SimpleStmt::Begin(_)
            | SimpleStmt::Commit(_)
            | SimpleStmt::Rollback(_)
            | SimpleStmt::Use(_)
            | SimpleStmt::SetRole(_) => false,
        }
    }

    /// `SimpleExec.Next`: runs the simple statement on the first call with session context,
    /// then returns empty.
    // go: SimpleExec.Next L2 (supports KILL, BEGIN, COMMIT, ROLLBACK, USE, SET ROLE; remaining SimpleExec arms handled on their paths)
    pub async fn next_with_sctx(
        &mut self,
        sctx: &mut dyn SessionContext,
        _ctx: &ExecCtx,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        let _ = self.auto_new_txn();
        let res = match self.stmt.clone() {
            SimpleStmt::Kill(kill_stmt) => {
                let stmt_ctx = self.base.ctx().map(Arc::as_ref);
                execute_kill_stmt(
                    stmt_ctx,
                    self.connection_id,
                    self.session_mgr.as_deref(),
                    self.is_from_remote,
                    &self.source_addr,
                    &kill_stmt,
                )
                .await
            }
            SimpleStmt::SetSessionStates(_json_text) => Err(
                tidb_base::dbterror::ErrNotSupportedYet.gen_with_stack_by_args(
                    tidb_base::go_args!["SET SESSION_STATES outside TiDBContext"],
                ),
            ),
            SimpleStmt::Begin(begin_stmt) => self.execute_begin(sctx, &begin_stmt).await,
            SimpleStmt::Commit(_) => {
                self.execute_commit(sctx);
                Ok(())
            }
            SimpleStmt::Rollback(rollback_stmt) => self.execute_rollback(sctx, &rollback_stmt),
            SimpleStmt::Use(use_stmt) => self.execute_use(sctx, &use_stmt),
            SimpleStmt::SetResourceGroup(name) => self.execute_set_resource_group_name(sctx, &name),
            SimpleStmt::DropQueryWatch(id) => sctx.remove_local_runaway_watch(id),
            SimpleStmt::SetRole(set_role_stmt) => self.execute_set_role(sctx, &set_role_stmt),
        };
        self.done = true;
        res
    }

    /// `SimpleExec.executeSetResourceGroupName` (`pkg/executor/simple.go:3176`).
    // go: SimpleExec.executeSetResourceGroupName L1
    fn execute_set_resource_group_name(
        &self,
        sctx: &mut dyn SessionContext,
        name: &tidb_parser::model::CIStr,
    ) -> Result<(), Error> {
        let target = if !name.l.is_empty() {
            let is = self.is.clone().or_else(|| sctx.get_info_schema());
            let exists = is
                .as_ref()
                .is_some_and(|is| is.base().resource_group_by_name(name).is_some());
            if !exists {
                return Err(tidb_infoschema::error::ErrResourceGroupNotExists
                    .gen_with_stack_by_args(tidb_base::go_args![name.o.clone()]));
            }
            name.l.as_str()
        } else {
            "default"
        };
        sctx.get_session_vars_mut().set_resource_group_name(target);
        Ok(())
    }

    /// `SimpleExec.setRoleRegular` (`pkg/executor/simple.go:464`).
    // go: SimpleExec.setRoleRegular L1 [M-MAPORDER]
    fn set_role_regular(
        &self,
        sctx: &mut dyn SessionContext,
        s: &SimpleSetRoleStmt,
    ) -> Result<(), Error> {
        let mut seen = HashSet::with_capacity(s.role_list.len());
        let mut role_list = Vec::with_capacity(s.role_list.len());
        for r in &s.role_list {
            if seen.insert(r.to_string()) {
                role_list.push(r.clone());
            }
        }
        let Some(checker) = sctx.get_privilege_manager() else {
            return Ok(());
        };
        let vars = sctx.get_session_vars_mut();
        let (ok, role_name) = checker.active_roles(&mut vars.active_roles, role_list);
        if !ok {
            let user_str = vars
                .user
                .as_ref()
                .map_or_else(String::new, |u| u.to_string());
            return Err(tidb_base::dbterror::exeerrors::ErrRoleNotGranted
                .gen_with_stack_by_args(vec![role_name.into(), user_str.into()]));
        }
        Ok(())
    }

    /// `SimpleExec.setRoleAll` (`pkg/executor/simple.go:486`).
    // go: SimpleExec.setRoleAll L1
    fn set_role_all(&self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
        let Some(checker) = sctx.get_privilege_manager() else {
            return Ok(());
        };
        let (user, host) = match sctx.get_session_vars().user.as_ref() {
            Some(u) => (u.auth_username.clone(), u.auth_hostname.clone()),
            None => (String::new(), String::new()),
        };
        let roles = checker.get_all_roles(&user, &host);
        let vars = sctx.get_session_vars_mut();
        let (ok, role_name) = checker.active_roles(&mut vars.active_roles, roles);
        if !ok {
            let user_str = vars
                .user
                .as_ref()
                .map_or_else(String::new, |u| u.to_string());
            return Err(tidb_base::dbterror::exeerrors::ErrRoleNotGranted
                .gen_with_stack_by_args(vec![role_name.into(), user_str.into()]));
        }
        Ok(())
    }

    /// `SimpleExec.setRoleAllExcept` (`pkg/executor/simple.go:499`).
    // go: SimpleExec.setRoleAllExcept L1
    fn set_role_all_except(
        &self,
        sctx: &mut dyn SessionContext,
        s: &SimpleSetRoleStmt,
    ) -> Result<(), Error> {
        let mut ban_list = s.role_list.clone();
        for r in &mut ban_list {
            if r.hostname.is_empty() {
                r.hostname = "%".to_owned();
            }
        }
        let Some(checker) = sctx.get_privilege_manager() else {
            return Ok(());
        };
        let (user, host) = match sctx.get_session_vars().user.as_ref() {
            Some(u) => (u.auth_username.clone(), u.auth_hostname.clone()),
            None => (String::new(), String::new()),
        };
        let mut roles = checker.get_all_roles(&user, &host);
        roles.retain(|r| {
            !ban_list
                .iter()
                .any(|ban| ban.hostname == r.hostname && ban.username == r.username)
        });
        let vars = sctx.get_session_vars_mut();
        let (ok, role_name) = checker.active_roles(&mut vars.active_roles, roles);
        if !ok {
            let user_str = vars
                .user
                .as_ref()
                .map_or_else(String::new, |u| u.to_string());
            return Err(tidb_base::dbterror::exeerrors::ErrRoleNotGranted
                .gen_with_stack_by_args(vec![role_name.into(), user_str.into()]));
        }
        Ok(())
    }

    /// `SimpleExec.setRoleDefault` (`pkg/executor/simple.go:538`).
    // go: SimpleExec.setRoleDefault L1
    fn set_role_default(&self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
        let Some(checker) = sctx.get_privilege_manager() else {
            return Ok(());
        };
        let (user, host) = match sctx.get_session_vars().user.as_ref() {
            Some(u) => (u.auth_username.clone(), u.auth_hostname.clone()),
            None => (String::new(), String::new()),
        };
        let roles = checker.get_default_roles(&user, &host);
        let vars = sctx.get_session_vars_mut();
        let (ok, role_name) = checker.active_roles(&mut vars.active_roles, roles);
        if !ok {
            let user_str = vars
                .user
                .as_ref()
                .map_or_else(String::new, |u| u.to_string());
            return Err(tidb_base::dbterror::exeerrors::ErrRoleNotGranted
                .gen_with_stack_by_args(vec![role_name.into(), user_str.into()]));
        }
        Ok(())
    }

    /// `SimpleExec.setRoleNone` (`pkg/executor/simple.go:551`).
    // go: SimpleExec.setRoleNone L1
    fn set_role_none(&self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
        let Some(checker) = sctx.get_privilege_manager() else {
            return Ok(());
        };
        let vars = sctx.get_session_vars_mut();
        let (ok, role_name) = checker.active_roles(&mut vars.active_roles, Vec::new());
        if !ok {
            let user_str = vars
                .user
                .as_ref()
                .map_or_else(String::new, |u| u.to_string());
            return Err(tidb_base::dbterror::exeerrors::ErrRoleNotGranted
                .gen_with_stack_by_args(vec![role_name.into(), user_str.into()]));
        }
        Ok(())
    }

    /// `SimpleExec.executeSetRole` (`pkg/executor/simple.go:563`).
    // go: SimpleExec.executeSetRole L1
    fn execute_set_role(
        &self,
        sctx: &mut dyn SessionContext,
        s: &SimpleSetRoleStmt,
    ) -> Result<(), Error> {
        match s.set_role_opt {
            SetRoleStmtType::Regular => self.set_role_regular(sctx, s),
            SetRoleStmtType::All => self.set_role_all(sctx),
            SetRoleStmtType::AllExcept => self.set_role_all_except(sctx, s),
            SetRoleStmtType::None => self.set_role_none(sctx),
            SetRoleStmtType::Default => self.set_role_default(sctx),
        }
    }

    /// `SimpleExec.dbAccessDenied` (`pkg/executor/simple.go:579`).
    // go: SimpleExec.dbAccessDenied L1
    fn db_access_denied(sctx: &dyn SessionContext, dbname: &str) -> Error {
        let (u, h) = match sctx.get_session_vars().user.as_ref() {
            Some(user) if !user.auth_username.is_empty() && !user.auth_hostname.is_empty() => {
                (user.auth_username.as_str(), user.auth_hostname.as_str())
            }
            Some(user) => (user.username.as_str(), user.hostname.as_str()),
            None => ("", ""),
        };
        tidb_base::dbterror::exeerrors::ErrDBaccessDenied.gen_with_stack_by_args(vec![
            u.to_owned().into(),
            h.to_owned().into(),
            dbname.to_owned().into(),
        ])
    }

    /// `SimpleExec.executeUse` (`pkg/executor/simple.go:590`).
    // go: SimpleExec.executeUse L1
    fn execute_use(&self, sctx: &mut dyn SessionContext, s: &SimpleUseStmt) -> Result<(), Error> {
        let dbname = CIStr::new(&s.db_name);
        if sctx.get_session_vars().user.is_some() && !sctx.db_is_visible(&dbname.o) {
            return Err(Self::db_access_denied(sctx, &dbname.o));
        }
        let is = self.is.clone().or_else(|| sctx.get_info_schema());
        let Some(dbinfo) = is.as_ref().and_then(|is| is.schema_by_name(&dbname)) else {
            return Err(tidb_infoschema::error::ErrDatabaseNotExists
                .gen_with_stack_by_args(vec![dbname.o.into()]));
        };
        let vars = sctx.get_session_vars_mut();
        vars.current_db_changed = dbname.o != vars.current_db;
        vars.current_db = dbname.o;
        let db_collate = use_db_collate(&dbinfo.charset, &dbinfo.collate);
        set_use_db_collation(vars, &db_collate)
    }

    /// `SimpleExec.executeBegin` (`pkg/executor/simple.go:618`).
    // go: SimpleExec.executeBegin L1
    async fn execute_begin(
        &mut self,
        sctx: &mut dyn SessionContext,
        s: &SimpleBeginStmt,
    ) -> Result<(), Error> {
        if s.read_only {
            let noop_funcs_mode = sctx.get_session_vars().noop_funcs_mode;
            if !s.has_as_of && noop_funcs_mode != OnInt {
                let err = ErrFunctionsNoopImpl.fast_gen_by_args(vec!["READ ONLY".into()]);
                if noop_funcs_mode == OffInt {
                    return Err(err);
                }
                sctx.get_session_vars().stmt_ctx().append_warning(err);
            }
            if s.has_as_of
                && sctx
                    .get_session_vars()
                    .state
                    .txn_read_ts
                    .as_ref()
                    .is_some_and(|t| t.peak_txn_read_ts() > 0)
            {
                return Err(errors::new(
                    "start transaction read only as of is forbidden after set transaction read only as of",
                ));
            }
        }

        sctx.enter_new_txn_with_begin_stmt(
            s.mode.to_owned(),
            s.causal_consistency_only,
            self.stale_txn_start_ts,
        )
        .await
    }

    /// `SimpleExec.executeCommit` (`pkg/executor/simple.go:778`).
    // go: SimpleExec.executeCommit L1
    fn execute_commit(&self, sctx: &mut dyn SessionContext) {
        sctx.get_session_vars_mut().set_in_txn(false);
    }

    /// `SimpleExec.executeRollback` (`pkg/executor/simple.go:782`).
    // go: SimpleExec.executeRollback L2 (ROLLBACK TO SAVEPOINT is write fence blocked-by:X; ClearDelta is a no-op on read-only node)
    fn execute_rollback(
        &self,
        sctx: &mut dyn SessionContext,
        s: &SimpleRollbackStmt,
    ) -> Result<(), Error> {
        let conn_id = sctx.get_session_vars().connection_id;
        tidb_base::log_debug!("execute rollback statement", "conn" => conn_id);
        if !s.savepoint_name.is_empty() {
            // ROLLBACK TO SAVEPOINT is on the write fence (X).
            return Err(blocked("X", "ROLLBACK TO SAVEPOINT"));
        }

        let (txn_valid, is_internal) = sctx.txn_valid_and_internal();
        let (create_time, is_pessimistic) = {
            let vars = sctx.get_session_vars_mut();
            vars.set_in_txn(false);
            (
                vars.state.txn_ctx.create_time,
                vars.state.txn_ctx.is_pessimistic,
            )
        };
        if txn_valid {
            let duration = create_time
                .and_then(|ct| SystemTime::now().duration_since(ct).ok())
                .unwrap_or(Duration::ZERO);
            tidb_metrics::transaction_ended_scoped(
                duration,
                is_pessimistic,
                tidb_metrics::TxnEnd::Rollback,
                is_internal,
            );
            // TxnCtx.ClearDelta() is a no-op on the read-only node (no table deltas).
            return sctx.rollback_active_txn();
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for SimpleExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.SimpleExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    // glue: M-IFACE (type assertion to *SimpleExec)
    fn as_simple_mut(&mut self) -> Option<&mut SimpleExec> {
        Some(self)
    }

    /// Fallback `Executor::next` for session-less `KILL` invocations; `ExecStmt::handle_no_delay_executor`
    /// invokes [`SimpleExec::next_with_sctx`] directly with `&mut dyn SessionContext`.
    // glue: Executor::next fallback for session-less SimpleExec
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        self.done = true;
        match &self.stmt {
            SimpleStmt::Kill(kill_stmt) => {
                let stmt_ctx = self.base.ctx().map(Arc::as_ref);
                execute_kill_stmt(
                    stmt_ctx,
                    self.connection_id,
                    self.session_mgr.as_deref(),
                    self.is_from_remote,
                    &self.source_addr,
                    kill_stmt,
                )
                .await
            }
            SimpleStmt::SetSessionStates(_json_text) => Err(
                tidb_base::dbterror::ErrNotSupportedYet.gen_with_stack_by_args(
                    tidb_base::go_args!["SET SESSION_STATES outside TiDBContext"],
                ),
            ),
            SimpleStmt::Begin(_)
            | SimpleStmt::Commit(_)
            | SimpleStmt::Rollback(_)
            | SimpleStmt::Use(_)
            | SimpleStmt::SetResourceGroup(_)
            | SimpleStmt::DropQueryWatch(_)
            | SimpleStmt::SetRole(_) => {
                Err(errors::new("SimpleExec statement requires SessionContext"))
            }
        }
    }
}

/// The collation `USE` gives the session's `collation_database` (and through its `SetSession`
/// hook `character_set_database`): the database's own collation, the default collation of
/// its charset when it has none, switched to the default collation when new collations do
/// not support it. Called by [`SimpleExec::execute_use`] and by the PoC fallback `use_db` path.
// go-part: SimpleExec.executeUse (from `dbCollate := dbinfo.Collate` to the end)
pub fn use_db_collate(db_charset: &str, db_collate: &str) -> String {
    let mut db_collate = db_collate.to_owned();
    if db_collate.is_empty() {
        db_collate = crate::show::get_default_collate(db_charset);
    }
    // If new collations are enabled, switch to the default
    // collation if this one is not supported.
    // The SetSystemVar will also update the CharsetDatabase
    tidb_types::collate::substitute_missing_collation_to_default(&db_collate)
}

/// `sessionVars.SetSystemVarWithoutValidation(variable.CollationDatabase, dbCollate)`, the
/// last step of `executeUse`, with the collation [`use_db_collate`] chose.
// go-part: SimpleExec.executeUse (the final SetSystemVarWithoutValidation)
pub fn set_use_db_collation(vars: &mut SessionVars, db_collate: &str) -> Result<(), Error> {
    vars.set_system_var_without_validation(
        tidb_sessionctx::variable::names::CollationDatabase,
        db_collate,
    )
}

#[cfg(test)]
mod use_db_tests {
    use tidb_sessionctx::variable::session::GlobalVarAccessor;

    use super::*;

    struct NoGlobals;

    impl GlobalVarAccessor for NoGlobals {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test]
    fn use_db_collate_follows_the_database() {
        // The database's own collation.
        assert_eq!(use_db_collate("utf8", "utf8_bin"), "utf8_bin");
        // No collation: the charset's default.
        assert_eq!(use_db_collate("latin1", ""), "latin1_bin");
        // A collation new collations do not support: the default collation.
        assert_eq!(use_db_collate("utf8", "utf8_no_such_ci"), "utf8mb4_bin");
    }

    #[test]
    fn set_use_db_collation_also_sets_the_charset() {
        let mut vars = SessionVars::new(Box::new(NoGlobals));
        set_use_db_collation(&mut vars, "utf8_bin").unwrap();
        assert_eq!(
            vars.systems().get("collation_database").map(String::as_str),
            Some("utf8_bin")
        );
        assert_eq!(
            vars.systems()
                .get("character_set_database")
                .map(String::as_str),
            Some("utf8")
        );
    }
}
