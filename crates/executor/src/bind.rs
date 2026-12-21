//! go-file: pkg/executor/bind.go
//!
//! `SQLBindExec` (`ADMIN RELOAD BINDINGS`, D13.2 Slice 3; extended in S5/S6 with
//! `CREATE/DROP/SET/FLUSH/CAPTURE/EVOLVE BINDINGS`).

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_domain::Domain;
use tidb_planner::core::common_plans::SQLBindOpType;

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// `SQLBindExec` represents a SQL plan binding executor (`pkg/executor/bind.go:30`).
pub struct SQLBindExec {
    pub base: BaseExecutorV2,
    pub sql_bind_op: SQLBindOpType,
    pub domain: Option<Arc<Domain>>,
    done: bool,
}

impl SQLBindExec {
    // glue: Go composite literal &SQLBindExec{...}
    pub fn new(
        base: BaseExecutorV2,
        sql_bind_op: SQLBindOpType,
        domain: Option<Arc<Domain>>,
    ) -> Self {
        Self {
            base,
            sql_bind_op,
            domain,
            done: false,
        }
    }

    // go: pkg/executor/bind.go SQLBindExec.reloadBindings L1
    async fn reload_bindings(&mut self) -> Result<(), Error> {
        let Some(domain) = &self.domain else {
            return Err(tidb_base::errors::new(
                "domain is not initialized for ADMIN RELOAD BINDINGS",
            ));
        };
        domain.reload_bind_info_full().await
    }
}

#[async_trait]
impl Executor for SQLBindExec {
    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    // glue: M-IFACE (non-DML no-delay executor classification in ExecStmt::handle_no_delay)
    fn is_sql_bind(&self) -> bool {
        true
    }

    /// Next implements the Executor Next interface (`pkg/executor/bind.go:39-64`).
    // go: pkg/executor/bind.go SQLBindExec.Next L2 (OpReloadBindings in S3; Create/Drop/Set/Flush/Capture/Evolve added in S5/S6)
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        self.done = true;
        match self.sql_bind_op {
            SQLBindOpType::OpReloadBindings => self.reload_bindings().await,
            other => Err(tidb_base::errors::new(format!(
                "unsupported SQL bind operation: {other:?}"
            ))),
        }
    }
}
