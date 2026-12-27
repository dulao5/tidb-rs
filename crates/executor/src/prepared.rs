//! go-file: pkg/executor/prepared.go
//!
//! `PrepareExec` and `DeallocateExec` (block D12.12):
//! - `PrepareExec` parses and prepares a statement for both binary `COM_STMT_PREPARE`
//!   (`need_reset = true`) and text-protocol `PREPARE <name> FROM ...` (`need_reset = false`),
//!   building its `PlanCacheStmt` (D13.1) and registering it in the session.
//! - `DeallocateExec` immediately releases a named text-protocol prepared statement
//!   (`DEALLOCATE PREPARE <name>` / `DROP PREPARE <name>`).
//! - `ExecuteExec` is unreachable in production because `ExecStmt::inherit_context_from_execute_stmt`
//!   unwraps `execute_plan.plan` before `build_executor` (CLAUDE.md Rule 11).

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::dbterror::exeerrors::ErrPrepareMulti;
use tidb_base::dbterror::plannererrors::{ErrInternal, ErrStmtNotFound};
use tidb_chunk::chunk::Chunk;
use tidb_parser::{format_parse_error_bytes, parse_bytes};
use tidb_planner::core::plan_cache_utils::{
    PlanCacheStmt, generate_plan_cache_stmt_with_ast_bytes,
};

use crate::adapter::col_names2_result_fields;
use crate::exec::ExecCtx;
use crate::glue::{PlanCacheStmtRef, ResultField, SessionContext};
use crate::internal::exec::executor::{BaseExecutor, BaseExecutorV2, Executor};
use crate::select::reset_context_of_stmt;

/// PrepareExec represents a PREPARE executor.
pub struct PrepareExec {
    base: Option<BaseExecutor>,
    name: String,
    sql_bytes: Vec<u8>,

    pub id: u32,
    pub param_count: usize,
    pub fields: Vec<ResultField>,
    pub stmt: Option<PlanCacheStmtRef>,

    /// If it's generated from executing "prepare stmt from '...'", the process is parse -> plan -> executor
    /// If it's generated from the prepare protocol, the process is session.PrepareStmt -> NewPrepareExec
    /// They both generate a PrepareExec struct, but the second case needs to reset the statement context while the first already do that.
    /// Also, the second case need charset_client param since SQL is directly passed from clients.
    /// While the text-prepare already transformed charset by parser.
    need_reset: bool,
}

/// NewPrepareExec creates a new PrepareExec from UTF-8 SQL text (for tests and UTF-8 callers).
// glue: UTF-8 wrapper delegating to new_prepare_exec_bytes
pub fn new_prepare_exec(sql_txt: &str) -> PrepareExec {
    new_prepare_exec_bytes(sql_txt.as_bytes().to_vec(), true)
}

/// Creates a new `PrepareExec` from raw wire SQL bytes (`need_reset = true` for binary
/// `COM_STMT_PREPARE` using `character_set_client`; `false` for text `PREPARE stmt FROM '...'`).
// go: NewPrepareExec L2 (raw-byte entry point, #582)
pub fn new_prepare_exec_bytes(sql_bytes: Vec<u8>, need_reset: bool) -> PrepareExec {
    PrepareExec {
        base: None,
        name: String::new(),
        sql_bytes,
        id: 0,
        param_count: 0,
        fields: Vec::new(),
        stmt: None,
        need_reset,
    }
}

impl PrepareExec {
    /// Attaches a [`BaseExecutor`] when constructed by `executorBuilder.buildPrepare`.
    // glue: text-protocol PrepareExec builder
    pub fn with_base(mut self, base: BaseExecutor) -> Self {
        self.base = Some(base);
        self
    }

    /// Attaches a statement name for text-protocol `PREPARE <name> FROM '...'`
    /// and `SET SESSION_STATES` restoration.
    // glue: named text-protocol prepare builder
    pub fn with_name(mut self, name: &str) -> Self {
        self.name = name.to_owned();
        self
    }

    /// Next implements the Executor Next interface.
    ///
    /// Differences (spec): Top SQL registration is not ported (D14.3). The stale read
    /// processor of `GeneratePlanCacheStmtWithAST`'s `Preprocess` takes inputs the session
    /// evaluates over the parsed statement first (D05.4 stale read spec §2.7), so `Next` is
    /// async.
    // go: PrepareExec.Next L2 (Top SQL: D14.3; the stale read inputs are evaluated before GeneratePlanCacheStmtWithAST)
    pub async fn next(&mut self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
        if self.id != 0 {
            // Must be the case when we retry a prepare.
            // Make sure it is idempotent.
            if sctx
                .get_session_vars()
                .state
                .prepared_stmts
                .contains_key(&self.id)
            {
                return Ok(());
            }
        }
        // Align with Go `pkg/executor/prepared.go:97-105`:
        // - `need_reset == true` (binary `COM_STMT_PREPARE`): use full `GetParseParams()`
        //   (`character_set_client`, `character_set_connection`, `collation_connection`).
        // - `need_reset == false` (text `PREPARE stmt FROM '...'`): SQL was already decoded by the
        //   outer parser, so keep UTF-8 `charset_client` and pass only connection charset/collation.
        let opts = sctx.get_session_vars_mut().parse_options(self.need_reset);
        let out = parse_bytes(&self.sql_bytes, &opts)
            .map_err(|e| format_parse_error_bytes(&self.sql_bytes, &e))?;
        // Match Go `pkg/executor/prepared.go:108`: `COM_STMT_PREPARE` discards parser warnings
        // (`warnings = 0`, `SHOW WARNINGS = []`).
        let decoded_text = out.stmt_text_decoded(&self.sql_bytes, opts.charset_client, 0);
        let param_markers = out.param_markers;
        let mut stmts = out.stmts;
        if stmts.len() != 1 {
            return Err(ErrPrepareMulti.clone());
        }
        let stmt0 = stmts.remove(0);
        // `GeneratePlanCacheStmtWithAST` plans the statement, which evaluates its subqueries.
        crate::retry_guard::check_retry_safe_subqueries(&stmt0)?;
        if self.need_reset {
            reset_context_of_stmt(sctx, &stmt0, &decoded_text)?;
        }
        let domain_is = sctx.get_domain_info_schema_lookup();
        let Some(is) = sctx.get_txn_info_schema_lookup() else {
            // sessiontxn.GetTxnManager(e.Ctx()).GetTxnInfoSchema() is set by PrepareStmt and
            // never nil in Go: an internal error (D05.4 stale read spec §1.3).
            return Err(
                ErrInternal.gen_with_stack("the session has no transaction InfoSchema", vec![])
            );
        };
        // The stale read processor's inputs of GeneratePlanCacheStmtWithAST's Preprocess, over
        // the statement it walks (D05.4 stale read spec §2.7).
        let stale_read_inputs = sctx.prefetch_stale_read_inputs(&stmt0).await?;
        // The statement's planning context, built like planner.Optimize's (GetPlanCtx).
        let mut plan_ctx = sctx.get_plan_ctx();
        plan_ctx.eval_subquery_first_row = sctx.build_eval_subquery_first_row(
            &plan_ctx,
            crate::retry_guard::subquery_side_effect(&stmt0),
        );
        let (stmt, p, param_cnt) = generate_plan_cache_stmt_with_ast_bytes(
            &mut plan_ctx.into_plan_ctx(sctx.get_session_vars_mut()),
            true,
            &self.sql_bytes,
            &decoded_text,
            &opts,
            stmt0,
            param_markers,
            is.as_ref(),
            domain_is.as_deref(),
            stale_read_inputs,
        )?;
        let _topsql_guard = if tidb_sessionctx::topsql_state::top_sql_enabled() {
            let vars = sctx.get_session_vars();
            vars.stmt_ctx()
                .is_sql_registered
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Some(tidb_observe::topsql::attach_and_register_sql_info(
                &stmt.normalized_sql,
                Some(&stmt.sql_digest),
                vars.in_restricted_sql,
            ))
        } else {
            None
        };

        let vars = sctx.get_session_vars_mut();
        vars.state
            .plan_id
            .0
            .store(0, std::sync::atomic::Ordering::SeqCst);
        vars.state
            .plan_column_id
            .0
            .store(0, std::sync::atomic::Ordering::SeqCst);
        vars.state.map_hash_code_to_unique_id_4_extended_col.clear();
        // In MySQL prepare protocol, the server need to tell the client how many column the prepared statement would return when executing it.
        // For a query with on result, e.g. an insert statement, there will be no result, so 'e.Fields' is not set.
        // Usually, p.Schema().Len() == 0 means no result. A special case is the 'do' statement, it looks like 'select' but discard the result.
        // isNoResultPlan(p): an empty schema (the `DO` statement's projection, Go's other
        // case, is not in the Rust AST).
        if let Some(p) = &p
            && !p.schema.is_empty()
        {
            self.fields = col_names2_result_fields(&p.schema, &p.output_names, &vars.current_db);
        }
        if self.id == 0 {
            self.id = vars.get_next_prepared_stmt_id();
        }
        if !self.name.is_empty() {
            vars.state
                .prepared_stmt_name_to_id
                .insert(self.name.clone(), self.id);
        }

        self.param_count = param_cnt;
        let stmt: PlanCacheStmtRef = Arc::new(parking_lot::Mutex::new(stmt));
        self.stmt = Some(Arc::clone(&stmt));
        vars.add_prepared_stmt(self.id, stmt)
    }
}

#[async_trait]
impl Executor for PrepareExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.PrepareExec"
    }

    // glue: Go struct embedding of BaseExecutor
    fn base(&self) -> &BaseExecutorV2 {
        &self
            .base
            .as_ref()
            .expect("PrepareExec used as Executor without BaseExecutor")
            .base
    }

    // glue: Go struct embedding of BaseExecutor
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self
            .base
            .as_mut()
            .expect("PrepareExec used as Executor without BaseExecutor")
            .base
    }

    // glue: M-IFACE (type assertion to *PrepareExec)
    fn as_prepare_mut(&mut self) -> Option<&mut PrepareExec> {
        Some(self)
    }

    // glue: fallback Executor::next; handle_no_delay_executor invokes PrepareExec::next directly
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        Err(tidb_base::errors::new(
            "PrepareExec requires SessionContext via handle_no_delay_executor".to_owned(),
        ))
    }
}

/// DeallocateExec represents a DEALLOCATE executor (`pkg/executor/prepared.go:198`).
pub struct DeallocateExec {
    base: BaseExecutor,
    pub name: String,
}

impl DeallocateExec {
    /// Creates a new [`DeallocateExec`].
    // glue: constructor of DeallocateExec (used by executorBuilder.buildDeallocate)
    pub fn new(base: BaseExecutor, name: String) -> Self {
        Self { base, name }
    }

    /// Next implements the Executor Next interface with `&mut dyn SessionContext` (N2)
    /// (`pkg/executor/prepared.go:205`).
    // go: DeallocateExec.Next L1
    pub fn next_with_sctx(
        &mut self,
        sctx: &mut dyn SessionContext,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        req.reset();
        let vars = sctx.get_session_vars_mut();
        let Some(&id) = vars.state.prepared_stmt_name_to_id.get(&self.name) else {
            return Err(ErrStmtNotFound.clone());
        };
        let is_valid = vars
            .state
            .prepared_stmts
            .get(&id)
            .is_some_and(|p| p.is::<parking_lot::Mutex<PlanCacheStmt>>());
        if !is_valid {
            return Err(tidb_base::errors::new(
                "invalid PlanCacheStmt type".to_owned(),
            ));
        }
        vars.state.prepared_stmt_name_to_id.remove(&self.name);
        // A3: tidb-rs uses only the shared instance-level plan cache, so there is no
        // per-session plan cache entry to delete here.
        vars.remove_prepared_stmt(id);
        Ok(())
    }
}

#[async_trait]
impl Executor for DeallocateExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.DeallocateExec"
    }

    // glue: Go struct embedding of BaseExecutor
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: Go struct embedding of BaseExecutor
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    // glue: M-IFACE (type assertion to *DeallocateExec)
    fn as_deallocate_mut(&mut self) -> Option<&mut DeallocateExec> {
        Some(self)
    }

    // glue: fallback Executor::next; handle_no_delay_executor invokes next_with_sctx directly
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        Err(tidb_base::errors::new(
            "DeallocateExec requires SessionContext via handle_no_delay_executor".to_owned(),
        ))
    }
}
