//! go-file: pkg/executor/bind.go
//!
//! `SQLBindExec` (`D13.2` Slices 3 & 5: `CREATE/DROP [GLOBAL|SESSION] BINDING`,
//! `SET BINDING [ENABLED|DISABLED]`, `ADMIN FLUSH/EVOLVE/RELOAD BINDINGS`; `ADMIN CAPTURE`
//! wired to `CaptureBaselines` in S6).

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_domain::Domain;
use tidb_domain::bind_info_write::{BINDING_STATUS_ENABLED, GlobalBindingSpec};
use tidb_planner::core::common_plans::{SQLBindOpDetail, SQLBindOpType};
use tidb_planner::session_binding::{SessionBindingHandle, SessionBindingSpec};

use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// `SQLBindExec` represents a SQL plan binding executor (`pkg/executor/bind.go:30`).
pub struct SQLBindExec {
    pub base: BaseExecutorV2,
    pub is_global: bool,
    pub sql_bind_op: SQLBindOpType,
    pub details: Vec<SQLBindOpDetail>,
    pub domain: Option<Arc<Domain>>,
    done: bool,
}

impl SQLBindExec {
    // glue: Go composite literal &SQLBindExec{...}
    pub fn new(
        base: BaseExecutorV2,
        is_global: bool,
        sql_bind_op: SQLBindOpType,
        details: Vec<SQLBindOpDetail>,
        domain: Option<Arc<Domain>>,
    ) -> Self {
        Self {
            base,
            is_global,
            sql_bind_op,
            details,
            domain,
            done: false,
        }
    }

    // glue: unwrap configured Domain or return descriptive error
    fn require_domain(&self, op: &str) -> Result<&Arc<Domain>, Error> {
        self.domain
            .as_ref()
            .ok_or_else(|| tidb_base::errors::new(format!("domain is not initialized for {op}")))
    }

    // glue: downcast SessionVars's SessionBindingStore to concrete SessionBindingHandle
    fn session_binding_handle(sctx: &dyn SessionContext) -> Result<&SessionBindingHandle, Error> {
        let store = sctx
            .get_session_vars()
            .state
            .session_binding_handle
            .as_deref()
            .ok_or_else(|| tidb_base::errors::new("session binding handle is not initialized"))?;
        store
            .as_any()
            .downcast_ref::<SessionBindingHandle>()
            .ok_or_else(|| tidb_base::errors::new("unexpected SessionBindingStore implementation"))
    }

    /// Executes the binding operation with `&mut dyn SessionContext` (`pkg/executor/bind.go:39-64`).
    // go: pkg/executor/bind.go SQLBindExec.Next L1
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
        match self.sql_bind_op {
            SQLBindOpType::OpSQLBindCreate => self.create_sql_bind(sctx).await,
            SQLBindOpType::OpSQLBindDrop => self.drop_sql_bind(sctx).await,
            SQLBindOpType::OpSQLBindDropByDigest => self.drop_sql_bind_by_digest(sctx).await,
            SQLBindOpType::OpFlushBindings => self.flush_bindings().await,
            SQLBindOpType::OpCaptureBindings => self.capture_bindings().await,
            SQLBindOpType::OpEvolveBindings => Ok(()), // not support yet (Go bind.go:52-53)
            SQLBindOpType::OpReloadBindings => self.reload_bindings().await,
            SQLBindOpType::OpSetBindingStatus => self.set_binding_status(sctx).await,
            SQLBindOpType::OpSetBindingStatusByDigest => {
                self.set_binding_status_by_digest(sctx).await
            }
        }
    }

    // go: pkg/executor/bind.go SQLBindExec.dropSQLBind L1
    async fn drop_sql_bind(&mut self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
        if self.details.len() != 1 {
            return Err(tidb_base::errors::new(
                "SQLBindExec: dropSQLBind should only have one SQLBindOpDetail",
            ));
        }
        let digest = self.details[0].sql_digest.clone();
        if !self.is_global {
            let handle = Self::session_binding_handle(sctx)?;
            return handle.drop_session_binding(&[digest]);
        }
        let domain = self.require_domain("DROP GLOBAL BINDING")?;
        let affected = domain.drop_global_binding(&[digest]).await?;
        sctx.get_session_vars()
            .stmt_ctx()
            .add_affected_rows(affected);
        Ok(())
    }

    // go: pkg/executor/bind.go SQLBindExec.dropSQLBindByDigest L1
    async fn drop_sql_bind_by_digest(
        &mut self,
        sctx: &mut dyn SessionContext,
    ) -> Result<(), Error> {
        let mut sql_digests = Vec::with_capacity(self.details.len());
        for detail in &self.details {
            if detail.sql_digest.is_empty() {
                return Err(tidb_base::errors::new(
                    "SQLBindExec: dropSQLBindByDigest shouldn't contain empty SQLDigest",
                ));
            }
            sql_digests.push(detail.sql_digest.clone());
        }
        if !self.is_global {
            let handle = Self::session_binding_handle(sctx)?;
            return handle.drop_session_binding(&sql_digests);
        }
        let domain = self.require_domain("DROP GLOBAL BINDING")?;
        let affected = domain.drop_global_binding(&sql_digests).await?;
        sctx.get_session_vars()
            .stmt_ctx()
            .add_affected_rows(affected);
        Ok(())
    }

    // go: pkg/executor/bind.go SQLBindExec.setBindingStatus L1
    async fn set_binding_status(&mut self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
        if self.details.len() != 1 {
            return Err(tidb_base::errors::new(
                "SQLBindExec: setBindingStatus should only have one SQLBindOpDetail",
            ));
        }
        let (_, sql_digest) =
            tidb_parser::normalize_digest_for_binding(&self.details[0].normd_orig_sql);
        let domain = self.require_domain("SET BINDING STATUS")?;
        let ok = domain
            .set_global_binding_status(&self.details[0].new_status, sql_digest.string())
            .await?;
        if !ok {
            // Go v8.5.8 `SetGlobalBindingStatus` never sets `ok = true` (go-bug-kept, spec §1.4.4).
            sctx.get_session_vars().stmt_ctx().append_warning(
                tidb_base::errors::new_no_stack_error(
                    "There are no bindings can be set the status. Please check the SQL text",
                ),
            );
        }
        Ok(())
    }

    // go: pkg/executor/bind.go SQLBindExec.setBindingStatusByDigest L1
    async fn set_binding_status_by_digest(
        &mut self,
        sctx: &mut dyn SessionContext,
    ) -> Result<(), Error> {
        if self.details.len() != 1 {
            return Err(tidb_base::errors::new(
                "SQLBindExec: setBindingStatusByDigest should only have one SQLBindOpDetail",
            ));
        }
        let domain = self.require_domain("SET BINDING STATUS")?;
        let ok = domain
            .set_global_binding_status(&self.details[0].new_status, &self.details[0].sql_digest)
            .await?;
        if !ok {
            // Go v8.5.8 `SetGlobalBindingStatus` never sets `ok = true` (go-bug-kept, spec §1.4.4).
            sctx.get_session_vars().stmt_ctx().append_warning(
                tidb_base::errors::new_no_stack_error(
                    "There are no bindings can be set the status. Please check the SQL text",
                ),
            );
        }
        Ok(())
    }

    // go: pkg/executor/bind.go SQLBindExec.createSQLBind L2 (async getHintsForSQL runs in tidb-session before commit)
    async fn create_sql_bind(&mut self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
        if !self.is_global {
            let specs: Vec<SessionBindingSpec> = self
                .details
                .iter()
                .map(|d| SessionBindingSpec {
                    original_sql: d.normd_orig_sql.clone(),
                    bind_sql: d.bind_sql.clone(),
                    default_db: d.db.clone(),
                    status: BINDING_STATUS_ENABLED.to_owned(),
                    charset: d.charset.clone(),
                    collation: d.collation.clone(),
                    source: d.source.clone(),
                    sql_digest: d.sql_digest.clone(),
                    plan_digest: d.plan_digest.clone(),
                })
                .collect();
            let loc = sctx.get_session_vars().location();
            let handle = Self::session_binding_handle(sctx)?;
            return handle.create_session_binding(specs, &loc);
        }
        let specs: Vec<GlobalBindingSpec> = self
            .details
            .iter()
            .map(|d| GlobalBindingSpec {
                original_sql: d.normd_orig_sql.clone(),
                bind_sql: d.bind_sql.clone(),
                default_db: d.db.clone(),
                status: BINDING_STATUS_ENABLED.to_owned(),
                charset: d.charset.clone(),
                collation: d.collation.clone(),
                source: d.source.clone(),
                sql_digest: d.sql_digest.clone(),
                plan_digest: d.plan_digest.clone(),
            })
            .collect();
        let domain = self.require_domain("CREATE GLOBAL BINDING")?;
        domain.create_global_binding(&specs).await
    }

    // go: pkg/executor/bind.go SQLBindExec.flushBindings L1
    async fn flush_bindings(&mut self) -> Result<(), Error> {
        let domain = self.require_domain("ADMIN FLUSH BINDINGS")?;
        domain.flush_global_bindings().await
    }

    // go: pkg/executor/bind.go SQLBindExec.captureBindings L1
    async fn capture_bindings(&mut self) -> Result<(), Error> {
        let domain = self.require_domain("ADMIN CAPTURE BINDINGS")?;
        domain.capture_baselines().await;
        Ok(())
    }

    // go: pkg/executor/bind.go SQLBindExec.reloadBindings L1
    async fn reload_bindings(&mut self) -> Result<(), Error> {
        let domain = self.require_domain("ADMIN RELOAD BINDINGS")?;
        domain.reload_bind_info_full().await
    }
}

#[async_trait]
impl Executor for SQLBindExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.SQLBindExec"
    }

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

    // glue: M-IFACE (type assertion to *SQLBindExec)
    fn as_sql_bind_mut(&mut self) -> Option<&mut SQLBindExec> {
        Some(self)
    }

    /// Fallback `Executor::next` when invoked without `SessionContext` (`OpReloadBindings`,
    /// `OpFlushBindings`, `OpEvolveBindings`, `OpCaptureBindings`).
    // glue: fallback Executor::next; handle_no_delay_executor invokes next_with_sctx directly
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        self.done = true;
        match self.sql_bind_op {
            SQLBindOpType::OpReloadBindings => self.reload_bindings().await,
            SQLBindOpType::OpFlushBindings => self.flush_bindings().await,
            SQLBindOpType::OpCaptureBindings => self.capture_bindings().await,
            SQLBindOpType::OpEvolveBindings => Ok(()),
            _ => Err(tidb_base::errors::new(
                "SQLBindExec requires SessionContext via handle_no_delay_executor",
            )),
        }
    }
}
