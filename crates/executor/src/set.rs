//! go-file: pkg/executor/set.go
//!
//! `SetExecutor` (block D12.12 + D05.4 `loadSnapshotInfoSchemaIfNeeded`): user-defined
//! variables (`SET @a = expr, ...`), session-scope system variables (`SET x = ...`,
//! `SET @@session.x = ...`, including `tidb_snapshot`, `tx_read_ts`, `tidb_read_staleness`,
//! `tidb_enable_external_ts_read`), instance-scope `SET GLOBAL`
//! (`specs/D05.3-session/closeout-spec.md` §2.1(3)), and `SET NAMES` / `SET CHARSET`
//! (`specs/D12.12-set`, `specs/D05.4-sessiontxn/staleread-spec.md`). A `SET GLOBAL` this
//! read-only node does not run fails here with 1235, after the checks Go makes first (unknown
//! variable 1193, scope 1228 / 1238, invalid value 1231).

use async_trait::async_trait;
use tidb_base::{Arg, Error};
use tidb_chunk::Row;
use tidb_chunk::chunk::Chunk;
use tidb_expression::{EvalState, VarAssignment};
use tidb_sessionctx::variable::names::{
    CharacterSetConnection, CharsetDatabase, CollationConnection, CollationDatabase, TiDBSnapshot,
    TiDBTxnReadTS, TxnIsolationOneShot,
};
use tidb_sessionctx::variable::{SetCharsetVariables, SetNamesVariables, SysVar};

use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{BaseExecutor, BaseExecutorV2, Executor};

/// SetExecutor executes `set` statement (`pkg/executor/set.go:47`).
pub struct SetExecutor {
    base: BaseExecutor,
    vars: Vec<VarAssignment>,
    done: bool,
}

/// Captured `Send` handles for async `TIDB_DECODE_SQL_DIGESTS` prefetch inside `SetExecutor`
/// without holding `&dyn SessionContext` across `.await` (`#1526`).
// glue: Send prefetch context for SetExecutor::eval_set_expr (#1526)
struct SetDigestPrefetch {
    cache: Option<std::sync::Arc<tidb_sessionctx::expropt::PrefetchedSqlDigests>>,
    exec: Option<tidb_sessionctx::expropt::SQLExecutorRef>,
    tracker: Option<std::sync::Arc<tidb_memory::tracker::Tracker>>,
    killer: std::sync::Arc<tidb_memory::sqlkiller::SqlKiller>,
}

impl SetExecutor {
    /// Creates a new [`SetExecutor`].
    // glue: constructor of SetExecutor (used by executorBuilder.buildSet)
    pub fn new(base: BaseExecutor, vars: Vec<VarAssignment>) -> Self {
        Self {
            base,
            vars,
            done: false,
        }
    }

    /// Next implements the Executor Next interface with `&mut dyn SessionContext` (N2).
    // go: SetExecutor.Next L1 [M-CTX]
    pub async fn next_with_sctx(
        &mut self,
        sctx: &mut dyn SessionContext,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        self.done = true;
        let vars = std::mem::take(&mut self.vars);
        let r = self.next_assignments(sctx, &vars).await;
        self.vars = vars;
        r
    }

    // glue: async expression evaluation for SET assignments containing SLEEP (#1270) or TIDB_DECODE_SQL_DIGESTS (#1526)
    async fn eval_set_expr(
        eval_ctx: tidb_sessionctx::exprctx::EvalContextRef,
        cancel: tidb_runtime::cancel::KillCancel,
        digest_prefetch: Option<SetDigestPrefetch>,
        expr: &tidb_expression::expression::ExprRef,
    ) -> Result<tidb_types::datum::Datum, Error> {
        let eval_ctx = if let Some(dp) = digest_prefetch {
            let armed = crate::decode_sql_digests::prefetch_for_scalar_expr(
                &eval_ctx,
                dp.cache.as_ref(),
                dp.exec.as_ref(),
                dp.tracker.as_ref(),
                expr,
            )
            .await?;
            dp.killer.handle_signal()?;
            armed
        } else {
            eval_ctx
        };
        if let Some(arg) = tidb_expression::util::sleep_arg(expr)
            && !tidb_expression::util::expr_has_sleep(arg)
        {
            return crate::sleep::eval_async_sleep_scalar(&eval_ctx, arg, &cancel).await;
        }
        if tidb_expression::util::expr_has_sleep(expr) {
            let expr_c = std::sync::Arc::clone(expr);
            return crate::sleep::spawn_blocking_eval(move || {
                expr_c.eval(&*eval_ctx, &EvalState::default(), Row::default())
            })
            .await?;
        }
        expr.eval(&*eval_ctx, &EvalState::default(), Row::default())
    }

    // glue: captures Send inputs for eval_set_expr without holding &dyn SessionContext across .await (#1526)
    fn capture_digest_prefetch(
        sctx: &dyn SessionContext,
        expr: &tidb_expression::expression::ExprRef,
    ) -> Option<SetDigestPrefetch> {
        if tidb_expression::util::expr_has_decode_sql_digests(expr) {
            Some(SetDigestPrefetch {
                cache: sctx.prefetched_sql_digests(),
                exec: sctx.get_restricted_sql_executor(),
                tracker: sctx.get_session_vars().stmt_ctx().mem_tracker.clone(),
                killer: sctx.sql_killer(),
            })
        } else {
            None
        }
    }

    // glue: the loop body of SetExecutor.Next (split out so `self.vars` is borrowed once)
    async fn next_assignments(
        &mut self,
        sctx: &mut dyn SessionContext,
        vars: &[VarAssignment],
    ) -> Result<(), Error> {
        for v in vars {
            // Variable is case insensitive, we use lower case.
            if v.name == tidb_parser::ast::SET_NAMES || v.name == tidb_parser::ast::SET_CHARSET {
                // This is set charset stmt.
                if v.is_default {
                    self.set_charset(
                        sctx,
                        tidb_base::mysql::DefaultCharset,
                        "",
                        v.name == tidb_parser::ast::SET_NAMES,
                    )?;
                    continue;
                }
                let expr = v.expr.as_ref().ok_or_else(|| {
                    tidb_base::errors::new("SET NAMES/CHARSET missing expression".to_owned())
                })?;
                let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
                let cancel = sctx.kill_cancel();
                let digest_prefetch = Self::capture_digest_prefetch(sctx, expr);
                let dt = Self::eval_set_expr(eval_ctx, cancel, digest_prefetch, expr).await?;
                let cs = String::from_utf8_lossy(dt.get_string()).into_owned();
                let co = v
                    .extend_value
                    .as_ref()
                    .map(|ev| String::from_utf8_lossy(ev.value.get_string()).into_owned())
                    .unwrap_or_default();
                self.set_charset(sctx, &cs, &co, v.name == tidb_parser::ast::SET_NAMES)?;
                continue;
            }
            let name = tidb_base::gostd::to_lower(&v.name);
            if !v.is_system {
                // Set user variable.
                let expr = v.expr.as_ref().ok_or_else(|| {
                    tidb_base::errors::new("SET user variable missing expression".to_owned())
                })?;
                let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
                let cancel = sctx.kill_cancel();
                let digest_prefetch = Self::capture_digest_prefetch(sctx, expr);
                let value = Self::eval_set_expr(eval_ctx, cancel, digest_prefetch, expr).await?;
                let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
                let ret_tp = expr.get_type(&*eval_ctx).into_owned();
                let session_vars = sctx.get_session_vars_mut();
                if value.is_null() {
                    session_vars.state.user_vars.unset_user_var(&name);
                } else {
                    session_vars.set_user_var_val(&name, value);
                    session_vars
                        .state
                        .user_vars
                        .set_user_var_type(&name, ret_tp);
                }
                continue;
            }

            self.set_sys_variable(sctx, &name, v).await?;
        }
        Ok(())
    }

    // go: SetExecutor.setSysVariable L2 (GLOBAL writes to mysql.global_variables and of excluded instance variables are refused with 1235 after validation; INSTANCE-scope SET GLOBAL delegates to session.SetGlobalSysVar without Audit plugin or DXF TiDBServiceScope InitMetaSession; RequireDynamicPrivileges is set only by extension sysvars, which tidb-rs does not register; on tidb_snapshot/tx_read_ts validation or InfoSchema load failure, full rollback restores snapshot_ts, txn_read_ts, and snapshot_infoschema per Constitution Art. 9.3, ruling R113, #1547)
    async fn set_sys_variable(
        &mut self,
        sctx: &mut dyn SessionContext,
        name: &str,
        v: &VarAssignment,
    ) -> Result<(), Error> {
        let Some(sys_var) = tidb_sessionctx::variable::get_sys_var(name) else {
            if tidb_sessionctx::variable::removed::is_removed_sys_var(name) {
                return Ok(()); // removed vars permit parse-but-ignore
            }
            return Err(tidb_sessionctx::variable::error::ErrUnknownSystemVar
                .gen_with_stack_by_args(vec![Arg::from(name.to_owned())]));
        };
        let session_vars = sctx.get_session_vars_mut();

        // `sysVar.RequireDynamicPrivileges` is nil for every built-in variable.

        if sys_var.is_noop && !session_vars.is_noop_variables_enabled() {
            // The variable is a noop. For compatibility we allow it to still
            // be changed, but we append a warning since users might be expecting
            // something that's not going to happen.
            session_vars.stmt_ctx().append_warning(
                tidb_base::dbterror::exeerrors::ErrSettingNoopVariable
                    .fast_gen_by_args(vec![Arg::from(sys_var.name.to_owned())]),
            );
        }
        let mut is_global = v.is_global;
        if sys_var.has_instance_scope() && !is_global && session_vars.enable_legacy_instance_scope {
            // For backward compatibility we change is_global to true,
            // and append a warning saying this will not be supported in future.
            is_global = true;
            session_vars.stmt_ctx().append_warning(
                tidb_base::dbterror::exeerrors::ErrInstanceScope
                    .fast_gen_by_args(vec![Arg::from(sys_var.name.to_owned())]),
            );
        }

        if is_global {
            let val_str = self.get_var_value(sctx, v, Some(&sys_var)).await?;
            if sys_var.has_instance_scope()
                && !tidb_planner::core::planbuilder::is_supported_instance_scope_set(&sys_var)
            {
                // An instance variable whose subsystem is not on this node: its hook would
                // change nothing, so it is refused, after the validation of SetGlobalSysVar.
                // The variables without instance scope are refused there.
                let (_, validated) = sys_var.validate(
                    sctx.get_session_vars_mut(),
                    &val_str,
                    tidb_sessionctx::variable::ScopeGlobal,
                );
                validated?;
                return Err(tidb_base::dbterror::plannererrors::ErrNotSupportedYet
                    .gen_with_stack_by_args(vec![Arg::from(format!(
                        "SET GLOBAL {} on tidb-rs",
                        sys_var.name
                    ))]));
            }
            sctx.set_global_sys_var(name, &val_str)?;
            // Audit plugin hooks and DXF `TiDBServiceScope` `InitMetaSession` are omitted on the
            // read-only node (`TiDBCloudStorageURI` is ScopeGlobal, not ScopeInstance).
            let conn = sctx.get_session_vars().connection_id;
            tidb_base::log_info!("set global var",
                "conn" => conn,
                "name" => name,
                "val" => val_str.as_str());
            return Ok(());
        }
        // Set session variable
        let val_str = self.get_var_value(sctx, v, None).await?;
        let get_snapshot_ts_by_name =
            |vars: &tidb_sessionctx::variable::session::SessionVars| -> u64 {
                if name == TiDBSnapshot {
                    vars.snapshot_ts
                } else if name == TiDBTxnReadTS {
                    vars.state
                        .txn_read_ts
                        .as_ref()
                        .map_or(0, |t| t.peak_txn_read_ts())
                } else {
                    0
                }
            };
        let session_vars = sctx.get_session_vars_mut();
        let old_snapshot_ts = get_snapshot_ts_by_name(session_vars);
        let old_tidb_snapshot_ts = session_vars.snapshot_ts;
        let old_txn_read_ts = session_vars.state.txn_read_ts.clone();
        let old_snapshot_infoschema = session_vars.state.snapshot_infoschema.clone();
        let fallback_old_snapshot_ts =
            |vars: &mut tidb_sessionctx::variable::session::SessionVars| {
                if name == TiDBSnapshot {
                    vars.snapshot_ts = old_snapshot_ts;
                    vars.state.txn_read_ts = old_txn_read_ts.clone();
                    vars.state.snapshot_infoschema = old_snapshot_infoschema.clone();
                } else if name == TiDBTxnReadTS {
                    vars.state.txn_read_ts = Some(
                        tidb_sessionctx::variable::session_state::TxnReadTS::new(old_snapshot_ts),
                    );
                    vars.snapshot_ts = old_tidb_snapshot_ts;
                    vars.state.snapshot_infoschema = old_snapshot_infoschema.clone();
                }
            };
        if session_vars.in_txn() {
            if name == TxnIsolationOneShot || name == TiDBTxnReadTS {
                return Err(
                    tidb_base::dbterror::exeerrors::ErrCantChangeTxCharacteristics
                        .gen_with_stack_by_args(vec![]),
                );
            }
            if name == TiDBSnapshot && session_vars.state.txn_ctx.is_staleness {
                return Err(
                    tidb_base::dbterror::exeerrors::ErrCantChangeTxCharacteristics
                        .gen_with_stack_by_args(vec![]),
                );
            }
        }
        session_vars.set_system_var(name, &val_str)?;
        let new_snapshot_ts = get_snapshot_ts_by_name(sctx.get_session_vars());
        let new_snapshot_is_set = new_snapshot_ts > 0 && new_snapshot_ts != old_snapshot_ts;
        if new_snapshot_is_set {
            let is_stale_read = name == TiDBTxnReadTS;
            let mut err = sctx
                .validate_snapshot_read_ts(new_snapshot_ts, is_stale_read, !is_stale_read)
                .await;
            if name != TiDBTxnReadTS {
                // Also check gc safe point for snapshot read.
                // We don't check snapshot with gc safe point for read_ts:
                // client-go/TiKV checks snapshotTS against gc safe point on read.
                if err.is_ok() {
                    let exec = sctx.get_restricted_sql_executor();
                    err = tidb_sessionctx::gcutil::validate_snapshot(
                        exec.as_deref(),
                        new_snapshot_ts,
                    )
                    .await;
                }
            }
            if let Err(err) = err {
                fallback_old_snapshot_ts(sctx.get_session_vars_mut());
                return Err(err);
            }
        }

        if let Err(err) = self
            .load_snapshot_info_schema_if_needed(sctx, name, new_snapshot_ts)
            .await
        {
            fallback_old_snapshot_ts(sctx.get_session_vars_mut());
            return Err(err);
        }
        // Clients are often noisy in setting session variables such as
        // autocommit, timezone, query cache
        tidb_base::log_debug!("set session var",
            "conn" => sctx.get_session_vars().connection_id,
            "name" => name,
            "val" => val_str.as_str());
        Ok(())
    }

    // go: SetExecutor.loadSnapshotInfoSchemaIfNeeded L1 [M-CTX]
    async fn load_snapshot_info_schema_if_needed(
        &mut self,
        sctx: &mut dyn SessionContext,
        name: &str,
        snapshot_ts: u64,
    ) -> Result<(), Error> {
        if name != TiDBSnapshot && name != TiDBTxnReadTS {
            return Ok(());
        }
        load_snapshot_info_schema_if_needed(sctx, snapshot_ts).await
    }

    // go: SetExecutor.setCharset L1 [M-CTX]
    fn set_charset(
        &mut self,
        sctx: &mut dyn SessionContext,
        cs: &str,
        co: &str,
        is_set_name: bool,
    ) -> Result<(), Error> {
        let session_vars = sctx.get_session_vars_mut();
        let co = if co.is_empty() {
            if cs == tidb_base::mysql::UTF8MB4Charset {
                session_vars.default_collation_for_utf8mb4.clone()
            } else {
                tidb_parser::gocharset::get_default_collation(cs)?
            }
        } else {
            let coll = tidb_types::collate::get_collation_by_name(co)?;
            if coll.charset_name != cs {
                return Err(tidb_parser::gocharset::ErrCollationCharsetMismatch
                    .gen_with_stack_by_args(vec![
                        Arg::from(coll.name.clone()),
                        Arg::from(cs.to_owned()),
                    ]));
            }
            co.to_owned()
        };
        if is_set_name {
            for v in SetNamesVariables {
                session_vars.set_system_var(v, cs)?;
            }
            return session_vars.set_system_var(CollationConnection, &co);
        }
        // Set charset statement, see also https://dev.mysql.com/doc/refman/8.0/en/set-character-set.html.
        for v in SetCharsetVariables {
            session_vars.set_system_var(v, cs)?;
        }
        let cs_db = session_vars
            .global_vars_accessor
            .get_global_sys_var(CharsetDatabase)?;
        let co_db = session_vars
            .global_vars_accessor
            .get_global_sys_var(CollationDatabase)?;
        session_vars.set_system_var(CharacterSetConnection, &cs_db)?;
        session_vars.set_system_var(CollationConnection, &co_db)
    }

    // go: SetExecutor.getVarValue L2 (the session context as in M-CTX; the value text is a Rust String: sysvar values are UTF-8 in the session variables port, so invalid UTF-8 bytes become U+FFFD)
    async fn get_var_value(
        &mut self,
        sctx: &mut dyn SessionContext,
        v: &VarAssignment,
        sys_var: Option<&SysVar>,
    ) -> Result<String, Error> {
        if v.is_default {
            // To set a SESSION variable to the GLOBAL value or a GLOBAL value
            // to the compiled-in MySQL default value, use the DEFAULT keyword.
            // See http://dev.mysql.com/doc/refman/5.7/en/set-statement.html
            if let Some(sys_var) = sys_var {
                return Ok(
                    tidb_sessionctx::variable::global_system_variable_initial_value(
                        sys_var.name,
                        &sys_var.value,
                    ),
                );
            }
            return sctx.get_session_vars_mut().get_global_system_var(&v.name);
        }
        let expr = v.expr.as_ref().ok_or_else(|| {
            tidb_base::errors::new("SET system variable missing expression".to_owned())
        })?;
        let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        let cancel = sctx.kill_cancel();
        let digest_prefetch = Self::capture_digest_prefetch(sctx, expr);
        let native_val = Self::eval_set_expr(eval_ctx, cancel, digest_prefetch, expr).await?;
        if native_val.is_null() {
            return Ok(String::new());
        }
        let value = native_val.to_string()?;
        Ok(String::from_utf8_lossy(&value).into_owned())
    }
}

/// `loadSnapshotInfoSchemaIfNeeded` (`pkg/executor/set.go:338`): clears `SnapshotInfoschema`
/// when `snapshot_ts == 0`, otherwise loads the historical `InfoSchema` at `snapshot_ts` via
/// `Domain::get_snapshot_info_schema` (reusing `InfoCache` when cached; `AttachLocalTemporaryTableInfoSchema`
/// is an identity passthrough without local temporary tables, D06.4).
// go: loadSnapshotInfoSchemaIfNeeded L1 [M-CTX]
async fn load_snapshot_info_schema_if_needed(
    sctx: &mut dyn SessionContext,
    snapshot_ts: u64,
) -> Result<(), Error> {
    if snapshot_ts == 0 {
        sctx.get_session_vars_mut().state.snapshot_infoschema = None;
        return Ok(());
    }
    tidb_base::log_info!(
        "load snapshot info schema",
        "conn" => sctx.get_session_vars().connection_id,
        "SnapshotTS" => snapshot_ts,
    );
    let snap_info = sctx.get_snapshot_info_schema(snapshot_ts).await?;
    sctx.get_session_vars_mut().state.snapshot_infoschema =
        snap_info.map(|is| tidb_sessionctx::variable::session_state::TxnInfoSchema(is as _));
    Ok(())
}

#[async_trait]
impl Executor for SetExecutor {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.SetExecutor"
    }

    // glue: Go struct embedding of BaseExecutor
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: Go struct embedding of BaseExecutor
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    // glue: M-IFACE (type assertion to *SetExecutor)
    fn as_set_mut(&mut self) -> Option<&mut SetExecutor> {
        Some(self)
    }

    // glue: fallback Executor::next; handle_no_delay_executor invokes next_with_sctx directly
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        Err(tidb_base::errors::new(
            "SetExecutor requires SessionContext via handle_no_delay_executor".to_owned(),
        ))
    }
}

#[cfg(test)]
mod d054_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::SystemTime;

    use futures::future::BoxFuture;
    use tidb_base::Error;
    use tidb_base::mysql::TypeVarString;
    use tidb_expression::{Constant, Expr, VarAssignment};
    use tidb_infoschema::infoschema_v2::{new_data, new_info_schema_v2};
    use tidb_memory::sqlkiller::SqlKiller;
    use tidb_sessionctx::expropt::{
        RestrictedSqlArg, RestrictedSqlOptions, RestrictedSqlResult, SQLExecutor, SQLExecutorRef,
    };
    use tidb_sessionctx::variable::names::{TiDBSnapshot, TiDBTxnReadTS};
    use tidb_sessionctx::variable::session::SessionVars;
    use tidb_types::datum::new_string_datum;
    use tidb_types::field_type::new_field_type;

    use super::*;
    use crate::adapter::tests::MockSession;
    use crate::glue::{InfoSchemaRef, Plan, SessionContext};
    use crate::internal::exec::executor::new_base_executor;

    struct MockGcExec {
        gc_safe_point: String,
    }
    impl SQLExecutor for MockGcExec {
        fn exec_restricted_sql_async<'a>(
            &'a self,
            _sql: &'a str,
            _args: &'a [RestrictedSqlArg<'a>],
            _opts: RestrictedSqlOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>,
        > {
            let v = self.gc_safe_point.clone();
            Box::pin(async move {
                Ok(RestrictedSqlResult {
                    columns: vec!["variable_value".to_owned()],
                    rows: vec![vec![new_string_datum(v)]],
                    warnings: Vec::new(),
                })
            })
        }
    }

    struct MockSetSctx {
        inner: MockSession,
        max_valid_ts: u64,
        gc_safe_point: String,
        fail_is_load: bool,
        is_loads: Arc<AtomicUsize>,
    }

    impl MockSetSctx {
        fn new(max_valid_ts: u64, gc_safe_point: &str) -> Self {
            let mut inner = MockSession::new(0);
            inner.vars.set_system_var("time_zone", "+00:00").unwrap();
            Self {
                inner,
                max_valid_ts,
                gc_safe_point: gc_safe_point.to_owned(),
                fail_is_load: false,
                is_loads: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    impl SessionContext for MockSetSctx {
        fn get_session_vars(&self) -> &SessionVars {
            self.inner.get_session_vars()
        }
        fn get_session_vars_mut(&mut self) -> &mut SessionVars {
            self.inner.get_session_vars_mut()
        }
        fn sql_killer(&self) -> Arc<SqlKiller> {
            self.inner.sql_killer()
        }
        fn get_stmt_read_ts(&mut self) -> BoxFuture<'_, Result<u64, Error>> {
            self.inner.get_stmt_read_ts()
        }
        fn get_txn_info_schema(&mut self) -> Option<InfoSchemaRef> {
            self.inner.get_txn_info_schema()
        }
        fn get_txn_scope(&self) -> String {
            self.inner.get_txn_scope()
        }
        fn get_read_replica_scope(&self) -> String {
            self.inner.get_read_replica_scope()
        }
        fn is_stmt_staleness(&self) -> bool {
            self.inner.is_stmt_staleness()
        }
        fn txn_start_ts(&mut self) -> Result<Option<u64>, Error> {
            self.inner.txn_start_ts()
        }
        fn set_process_info(&mut self, sql: &str, t: SystemTime, cmd: u8, max_ms: u64) {
            self.inner.set_process_info(sql, t, cmd, max_ms)
        }
        fn advise_optimize_with_plan_and_then_warm_up(&mut self, p: &Plan) -> Result<(), Error> {
            self.inner.advise_optimize_with_plan_and_then_warm_up(p)
        }
        fn get_expr_ctx(&self) -> tidb_sessionctx::exprctx::ExprContextRef {
            self.inner.get_expr_ctx()
        }
        fn get_dist_sql_ctx(&self) -> Arc<tidb_sessionctx::distsql_ctx::DistSQLContext> {
            self.inner.get_dist_sql_ctx()
        }
        fn get_build_pb_ctx(&self) -> Result<Arc<tidb_sessionctx::planctx::BuildPBContext>, Error> {
            self.inner.get_build_pb_ctx()
        }
        fn get_ranger_ctx(&self) -> Arc<tidb_sessionctx::ranger::context::RangerContext> {
            self.inner.get_ranger_ctx()
        }
        fn get_plan_ctx(&self) -> tidb_planner::planctx::SessionPlanCtx {
            self.inner.get_plan_ctx()
        }
        fn get_snapshot_with_stmt_read_ts(
            &mut self,
        ) -> BoxFuture<'_, Result<Arc<dyn tidb_kv::kv::Snapshot>, Error>> {
            self.inner.get_snapshot_with_stmt_read_ts()
        }
        fn validate_snapshot_read_ts(
            &mut self,
            read_ts: u64,
            _is_stale_read: bool,
            _for_tidb_snapshot: bool,
        ) -> BoxFuture<'_, Result<(), Error>> {
            let max = self.max_valid_ts;
            Box::pin(async move {
                if read_ts > max {
                    Err(Error::plain(format!(
                        "cannot set read timestamp to a future time, readTS: {read_ts}, currentTS: {max}"
                    )))
                } else {
                    Ok(())
                }
            })
        }
        fn get_restricted_sql_executor(&self) -> Option<SQLExecutorRef> {
            Some(Arc::new(MockGcExec {
                gc_safe_point: self.gc_safe_point.clone(),
            }))
        }
        fn get_snapshot_info_schema(
            &mut self,
            _snapshot_ts: u64,
        ) -> BoxFuture<'_, Result<Option<InfoSchemaRef>, Error>> {
            let fail = self.fail_is_load;
            let loads = Arc::clone(&self.is_loads);
            Box::pin(async move {
                loads.fetch_add(1, Ordering::SeqCst);
                if fail {
                    return Err(Error::plain("mock snapshot infoschema load failed"));
                }
                let is = Arc::new(new_info_schema_v2(None, None, new_data()));
                Ok(Some(is))
            })
        }
    }

    fn sys_assign(name: &str, val: &str) -> VarAssignment {
        VarAssignment {
            name: name.to_owned(),
            expr: Some(Arc::new(Expr::Constant(Constant::new(
                new_string_datum(val.to_owned()),
                new_field_type(TypeVarString),
            )))),
            is_default: false,
            is_global: false,
            is_system: true,
            extend_value: None,
        }
    }

    #[tokio::test]
    async fn set_tidb_snapshot_and_tx_read_ts_validate_cache_and_rollback_on_error() {
        // GC safe point = 2023-11-14 22:13:20 UTC; max_valid_ts = 2023-11-14 22:13:30 UTC.
        let gc_ts = tidb_sessionctx::variable::go_time_to_ts(
            &tidb_sessionctx::gcutil::compatible_parse_gc_time("20231114-22:13:20 +0000").unwrap(),
        );
        let valid_ts = gc_ts + (5_000 << 18);
        let max_ts = gc_ts + (10_000 << 18);
        let future_ts = max_ts + (5_000 << 18);
        let too_old_ts = gc_ts - (1_000 << 18);

        let mut sctx = MockSetSctx::new(max_ts, "20231114-22:13:20 +0000");
        let base = new_base_executor(&sctx.inner.vars, &sctx.inner.killer, None, 0, Vec::new());
        let mut exec = SetExecutor::new(base, Vec::new());

        // 1. Valid SET tidb_snapshot loads SnapshotInfoschema once.
        let assign_valid = sys_assign(TiDBSnapshot, &valid_ts.to_string());
        exec.set_sys_variable(&mut sctx, TiDBSnapshot, &assign_valid)
            .await
            .unwrap();
        assert_eq!(sctx.inner.vars.snapshot_ts, valid_ts);
        assert!(sctx.inner.vars.state.snapshot_infoschema.is_some());
        assert_eq!(sctx.is_loads.load(Ordering::SeqCst), 1);

        // 2. Repeating SET tidb_snapshot with identical ts still calls loadSnapshotInfoSchemaIfNeeded
        // (matching Go set.go:246; Domain::get_snapshot_info_schema returns the cached Arc).
        exec.set_sys_variable(&mut sctx, TiDBSnapshot, &assign_valid)
            .await
            .unwrap();
        assert_eq!(sctx.is_loads.load(Ordering::SeqCst), 2);
        assert!(sctx.inner.vars.state.snapshot_infoschema.is_some());
        let is_v1 = sctx
            .inner
            .vars
            .state
            .snapshot_infoschema
            .clone()
            .expect("snapshot infoschema reloaded");

        // 3. Future ts fails ValidateSnapshotReadTS and rolls back BOTH snapshot_ts and SnapshotInfoschema.
        let assign_future = sys_assign(TiDBSnapshot, &future_ts.to_string());
        let err = exec
            .set_sys_variable(&mut sctx, TiDBSnapshot, &assign_future)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot set read timestamp to a future time"),
            "{err}"
        );
        assert_eq!(sctx.inner.vars.snapshot_ts, valid_ts);
        assert_eq!(
            sctx.inner.vars.state.snapshot_infoschema.as_ref(),
            Some(&is_v1)
        );

        // 4. Too-old ts fails gcutil::validate_snapshot (8055) and rolls back BOTH snapshot_ts and SnapshotInfoschema.
        let assign_old = sys_assign(TiDBSnapshot, &too_old_ts.to_string());
        let err = exec
            .set_sys_variable(&mut sctx, TiDBSnapshot, &assign_old)
            .await
            .unwrap_err();
        assert_eq!(err.code(), 8055, "{err}");
        assert!(
            err.to_string()
                .contains("snapshot is older than GC safe point"),
            "{err}"
        );
        assert_eq!(sctx.inner.vars.snapshot_ts, valid_ts);
        assert_eq!(
            sctx.inner.vars.state.snapshot_infoschema.as_ref(),
            Some(&is_v1)
        );

        // 5. InfoSchema load failure rolls back BOTH snapshot_ts and SnapshotInfoschema.
        sctx.fail_is_load = true;
        let valid_ts2 = gc_ts + (6_000 << 18);
        let assign_v2 = sys_assign(TiDBSnapshot, &valid_ts2.to_string());
        let err = exec
            .set_sys_variable(&mut sctx, TiDBSnapshot, &assign_v2)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("mock snapshot infoschema load failed")
        );
        assert_eq!(sctx.inner.vars.snapshot_ts, valid_ts);
        assert_eq!(
            sctx.inner.vars.state.snapshot_infoschema.as_ref(),
            Some(&is_v1)
        );
        sctx.fail_is_load = false;

        // 6. Failed SET tx_read_ts (future timestamp) rolls back tx_read_ts, snapshot_ts, and SnapshotInfoschema.
        let assign_future_read_ts = sys_assign(TiDBTxnReadTS, "2023-11-14 22:13:40");
        let err = exec
            .set_sys_variable(&mut sctx, TiDBTxnReadTS, &assign_future_read_ts)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot set read timestamp to a future time"),
            "{err}"
        );
        assert_eq!(sctx.inner.vars.snapshot_ts, valid_ts);
        assert_eq!(
            sctx.inner.vars.state.snapshot_infoschema.as_ref(),
            Some(&is_v1)
        );
        assert_eq!(
            sctx.inner
                .vars
                .state
                .txn_read_ts
                .as_ref()
                .map_or(0, |t| t.peak_txn_read_ts()),
            0
        );

        // 7. Case B (#1547): SET tx_read_ts = valid, then failed SET tidb_snapshot = future
        // rolls back snapshot_ts=0, preserves tx_read_ts and SnapshotInfoschema (avoiding Go's
        // mismatched historical schema on latest data).
        let assign_valid_read_ts = sys_assign(TiDBTxnReadTS, "2023-11-14 22:13:25");
        exec.set_sys_variable(&mut sctx, TiDBTxnReadTS, &assign_valid_read_ts)
            .await
            .unwrap();
        let saved_read_ts = sctx
            .inner
            .vars
            .state
            .txn_read_ts
            .as_ref()
            .map_or(0, |t| t.peak_txn_read_ts());
        assert_eq!(saved_read_ts, valid_ts);
        let is_read_ts = sctx
            .inner
            .vars
            .state
            .snapshot_infoschema
            .clone()
            .expect("tx_read_ts infoschema loaded");
        let err = exec
            .set_sys_variable(&mut sctx, TiDBSnapshot, &assign_future)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot set read timestamp to a future time"),
            "{err}"
        );
        assert_eq!(sctx.inner.vars.snapshot_ts, 0);
        assert_eq!(
            sctx.inner
                .vars
                .state
                .txn_read_ts
                .as_ref()
                .map_or(0, |t| t.peak_txn_read_ts()),
            saved_read_ts
        );
        assert_eq!(
            sctx.inner.vars.state.snapshot_infoschema.as_ref(),
            Some(&is_read_ts)
        );

        // 8. Clearing tidb_snapshot clears SnapshotInfoschema without loading from domain.
        let loads_before_clear = sctx.is_loads.load(Ordering::SeqCst);
        let assign_clear = sys_assign(TiDBSnapshot, "");
        exec.set_sys_variable(&mut sctx, TiDBSnapshot, &assign_clear)
            .await
            .unwrap();
        assert_eq!(sctx.inner.vars.snapshot_ts, 0);
        assert!(sctx.inner.vars.state.snapshot_infoschema.is_none());
        assert_eq!(sctx.is_loads.load(Ordering::SeqCst), loads_before_clear);
    }
}
