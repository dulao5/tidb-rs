//! go-file: pkg/executor/set.go
//!
//! `SetExecutor` (block D12.12): user-defined variables (`SET @a = expr, ...`), session-scope
//! system variables (`SET x = ...`, `SET @@session.x = ...`), instance-scope `SET GLOBAL`
//! (`specs/D05.3-session/closeout-spec.md` §2.1(3)), and `SET NAMES` / `SET CHARSET`
//! (`specs/D12.12-set`). Non-instance `SET GLOBAL` and `tidb_snapshot` / `tx_read_ts` are
//! refused by `PlanBuilder::build_set` before the executor opens
//! (`tidb_planner::core::planbuilder::set_stmt_unported`).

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

/// The error of an assignment `PlanBuilder::build_set` refuses before the executor opens
/// (`set_stmt_unported`): reaching it here is a bug of the planner boundary.
// glue: guard of the planner boundary of system-variable SET
fn refused_by_planner(what: &str) -> Error {
    tidb_base::errors::new(format!(
        "{what} reached SetExecutor: PlanBuilder::build_set refuses it before open"
    ))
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

    // glue: async expression evaluation for SET assignments containing SLEEP (#1270)
    async fn eval_set_expr(
        eval_ctx: tidb_sessionctx::exprctx::EvalContextRef,
        cancel: tidb_runtime::cancel::KillCancel,
        expr: &tidb_expression::expression::ExprRef,
    ) -> Result<tidb_types::datum::Datum, Error> {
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
                let dt = Self::eval_set_expr(eval_ctx, cancel, expr).await?;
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
                let value = Self::eval_set_expr(eval_ctx, cancel, expr).await?;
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

    // go: SetExecutor.setSysVariable L2 (non-instance GLOBAL and snapshot read-TS validation of tidb_snapshot / tx_read_ts are refused by PlanBuilder::build_set before open; INSTANCE-scope SET GLOBAL delegates to session.SetGlobalSysVar without Audit plugin or DXF TiDBServiceScope InitMetaSession; RequireDynamicPrivileges is set only by extension sysvars, which tidb-rs does not register)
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
            if !sys_var.has_instance_scope()
                || (!sys_var.read_only
                    && !tidb_planner::core::planbuilder::is_supported_instance_scope_set(&sys_var))
            {
                return Err(refused_by_planner("SET GLOBAL"));
            }
            let val_str = self.get_var_value(sctx, v, Some(&sys_var)).await?;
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
        let session_vars = sctx.get_session_vars_mut();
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
        if name == TiDBSnapshot || name == TiDBTxnReadTS {
            // Go validates the new snapshot ts and loads the snapshot InfoSchema
            // (`set.go:198-247`).
            return Err(refused_by_planner("SET tidb_snapshot / tx_read_ts"));
        }
        session_vars.set_system_var(name, &val_str)?;
        // Clients are often noisy in setting session variables such as
        // autocommit, timezone, query cache
        tidb_base::log_debug!("set session var",
            "conn" => session_vars.connection_id,
            "name" => name,
            "val" => val_str.as_str());
        Ok(())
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
        let native_val = Self::eval_set_expr(eval_ctx, cancel, expr).await?;
        if native_val.is_null() {
            return Ok(String::new());
        }
        let value = native_val.to_string()?;
        Ok(String::from_utf8_lossy(&value).into_owned())
    }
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
