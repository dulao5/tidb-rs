//! go-file: pkg/executor/set.go
//!
//! `SetExecutor` for user-defined variable assignments (`SET @a = expr, ...`, block D12.12).
//! System variables (`SET @@var = ...`, `SET NAMES`/`CHARSET`) stay on the PoC+sync
//! path (`PlanBuilder::build_set` rejects `is_system` before executor open).

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::Row;
use tidb_chunk::chunk::Chunk;
use tidb_expression::{EvalState, VarAssignment};

use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{BaseExecutor, BaseExecutorV2, Executor};

/// SetExecutor executes `set` statement (`pkg/executor/set.go:47`).
pub struct SetExecutor {
    base: BaseExecutor,
    vars: Vec<VarAssignment>,
    done: bool,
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
    // go: SetExecutor.Next L2 (user-variable assignments; system variables and SET NAMES/CHARSET stay on PoC)
    pub fn next_with_sctx(
        &mut self,
        sctx: &mut dyn SessionContext,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        self.done = true;
        let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        for v in &self.vars {
            let name = tidb_base::gostd::to_lower(&v.name);
            if !v.is_system {
                let expr = v.expr.as_ref().ok_or_else(|| {
                    tidb_base::errors::new("SET user variable missing expression".to_owned())
                })?;
                let value = expr.eval(&*eval_ctx, &EvalState::default(), Row::default())?;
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
            // PlanBuilder::build_set rejects `v.is_system` before executor open.
            return Err(tidb_base::errors::new(format!(
                "system variable SET reached SetExecutor unexpectedly: {name}"
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for SetExecutor {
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
