//! go-file: pkg/executor/prepared.go
//!
//! `PrepareExec` (block D12.12, the prepare executor; the part prepared-statement planning
//! needs, VS1-15): parses the statement of a binary-protocol PREPARE, builds its
//! `PlanCacheStmt` (D13.1) and adds it to the session. `ExecuteExec` and `DeallocateExec`
//! serve the text-protocol `EXECUTE` / `DEALLOCATE`, which are not in the Rust AST (D02.2).
//!
//! Go's `PrepareExec` is an executor whose `Next` does the work and returns no rows; nothing
//! drives it but the session, so here it is a plain struct with `next` (no `BaseExecutor`:
//! no children, no chunk).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::dbterror::exeerrors::ErrPrepareMulti;
use tidb_parser::{format_parse_error_bytes, parse_bytes};
use tidb_planner::core::plan_cache_utils::generate_plan_cache_stmt_with_ast_bytes;

use crate::adapter::col_names2_result_fields;
use crate::glue::{PlanCacheStmtRef, ResultField, SessionContext};
use crate::select::reset_context_of_stmt;

/// PrepareExec represents a PREPARE executor.
pub struct PrepareExec {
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
    /// Attaches a statement name for restoring named text-protocol prepared statements
    /// (`PREPARE <name> FROM '...'`) during `SET SESSION_STATES`.
    // glue: named text-protocol prepare builder
    pub fn with_name(mut self, name: &str) -> Self {
        self.name = name.to_owned();
        self
    }

    /// Next implements the Executor Next interface.
    ///
    /// Differences (spec): Top SQL registration is not ported (D14.3) and
    /// `MapHashCode2UniqueID4ExtendedCol` is not on the Rust session.
    // go: PrepareExec.Next L2 (Top SQL: D14.3)
    pub fn next(&mut self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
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
        if self.need_reset {
            reset_context_of_stmt(sctx, &stmt0, &decoded_text)?;
        }
        let domain_is = sctx.get_domain_info_schema();
        let Some(is) = sctx.get_txn_info_schema() else {
            // sessiontxn.GetTxnManager(e.Ctx()).GetTxnInfoSchema() is set by PrepareStmt.
            return Err(blocked("D05.4", "the transaction's InfoSchema"));
        };
        // The statement's planning context, built like planner.Optimize's (GetPlanCtx).
        let mut plan_ctx = sctx.get_plan_ctx();
        plan_ctx.eval_subquery_first_row = sctx.build_eval_subquery_first_row(&plan_ctx);
        let (stmt, p, param_cnt) = generate_plan_cache_stmt_with_ast_bytes(
            &mut plan_ctx.plan_ctx(sctx.get_session_vars_mut()),
            true,
            &self.sql_bytes,
            &decoded_text,
            &opts,
            stmt0,
            param_markers,
            is.as_ref(),
            domain_is
                .as_deref()
                .map(|d| d as &dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup),
        )?;
        // topsqlstate.TopSQLEnabled(): Top SQL is not ported (D14.3).

        let vars = sctx.get_session_vars_mut();
        vars.state
            .plan_id
            .0
            .store(0, std::sync::atomic::Ordering::SeqCst);
        vars.state
            .plan_column_id
            .0
            .store(0, std::sync::atomic::Ordering::SeqCst);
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
