//! The "previous statement" state of VS1 plan §4.5. The next statement may run on the other
//! engine, so whichever engine ran a statement writes all of this, and the router copies it
//! to the other side: into the new session's `SessionVars`, or into the PoC's copy (the PoC
//! keeps no such state of its own and answers none of these reads yet; they need D08.9
//! functions or system variables it rejects).
//!
//! The values are what the *next* statement observes. Go computes them when that statement
//! starts (`ResetContextOfStmt`, `pkg/executor/select.go:1211-1251`, and `recordSet.Next`
//! for `LastFoundRows`, `pkg/executor/adapter.go:180`); [`LastStmtInfo::from_new`] mirrors
//! that computation on the finished statement.
//!
//! The warning and error *texts* are not copied: SHOW WARNINGS / SHOW ERRORS go to the engine
//! that ran the previous statement (§4.5, first bullet).
//!
//! TODO(VS1-14): once `ResetContextOfStmt` is ported, [`LastStmtInfo::apply_to`] writes its
//! inputs (the finished statement context) rather than its outputs, and the PoC's start TS
//! fills `tidb_last_query_info` (the PoC does not report it: 0 until then).

use tidb_mysql_protocol::{Response, SqlError};
use tidb_sessionctx::sessionstates::QueryInfo;
use tidb_sessionctx::variable::session::SessionVars;

/// Which engine ran a statement.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Engine {
    /// The ported stack (`tidb-session`).
    New,
    /// The PoC (`tidb-sql` + `poc-executor`).
    #[default]
    Poc,
}

impl Engine {
    /// The `engine` label of `tidbrs_route_total`.
    pub fn label(self) -> &'static str {
        match self {
            Engine::New => "new",
            Engine::Poc => "poc",
        }
    }
}

/// The previous statement's state, one field per row of the table in VS1 plan §4.5.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LastStmtInfo {
    /// The engine that ran it (SHOW WARNINGS goes there).
    pub engine: Engine,
    /// `@@warning_count` (`SessionVars.SysWarningCount`; errors count as warnings).
    pub warning_count: i64,
    /// `@@error_count` (`SessionVars.SysErrorCount`).
    pub error_count: u16,
    /// `ROW_COUNT()` (`StmtCtx.PrevAffectedRows`: -1 after a SELECT).
    pub affected_rows: i64,
    /// `FOUND_ROWS()` (`SessionVars.LastFoundRows`).
    pub found_rows: u64,
    /// `LAST_INSERT_ID()` (`StmtCtx.PrevLastInsertID`; a read-only node never changes it).
    pub last_insert_id: u64,
    /// `@@last_plan_from_cache` (`SessionVars.PrevFoundInPlanCache`; always false on the PoC).
    pub plan_from_cache: bool,
    /// `@@last_plan_from_binding` (`SessionVars.PrevFoundInBinding`; false in VS1).
    pub plan_from_binding: bool,
    /// `@@last_sql_use_alloc` (`SessionVars.preUseChunkAlloc`).
    pub use_chunk_alloc: bool,
    /// `@@tidb_last_query_info` (`SessionVars.LastQueryInfo`: start_ts, for_update_ts, error).
    pub query_info: QueryInfo,
    /// `@@tidb_last_txn_info` (`SessionVars.LastTxnInfo`).
    pub txn_info: String,
}

impl LastStmtInfo {
    /// After the PoC ran a statement with `result`; `prev` is the state before it (what a
    /// statement leaves unchanged).
    pub fn from_poc(prev: &LastStmtInfo, result: &Result<Response, SqlError>) -> LastStmtInfo {
        Self::from_poc_stmt(prev, result, true)
    }

    /// After the PoC ran a statement with `result`; `is_select` sets `ROW_COUNT()` (`-1` for
    /// `SELECT`, `0` for `SHOW` / non-row-returning statements).
    pub fn from_poc_stmt(
        prev: &LastStmtInfo,
        result: &Result<Response, SqlError>,
        is_select: bool,
    ) -> LastStmtInfo {
        let mut info = LastStmtInfo {
            engine: Engine::Poc,
            last_insert_id: prev.last_insert_id,
            found_rows: prev.found_rows,
            txn_info: prev.txn_info.clone(),
            ..LastStmtInfo::default()
        };
        match result {
            Ok(Response::ResultSet(rs)) => {
                info.warning_count = i64::from(rs.warnings);
                info.affected_rows = if is_select { -1 } else { 0 };
                info.found_rows = rs.rows.len() as u64;
            }
            // Only the new stack answers with encoded rows, and its state is read from the
            // new session (`from_new`); kept for completeness.
            Ok(Response::Encoded(rs)) => {
                info.warning_count = i64::from(rs.warnings);
                info.affected_rows = if is_select { -1 } else { 0 };
                info.found_rows = rs.rows.len() as u64;
            }
            Ok(Response::Ok(ok)) => {
                info.warning_count = i64::from(ok.warnings);
                info.affected_rows = 0;
            }
            Err(e) => {
                info.warning_count = 1;
                info.error_count = 1;
                info.query_info.err_msg = e.message.clone();
            }
        }
        info
    }

    /// After the PoC ran `SHOW WARNINGS` or `SHOW ERRORS`: Go's `ResetContextOfStmt` copies
    /// the previous statement's warnings into the `SHOW WARNINGS` context, so `@@warning_count`
    /// and `@@error_count` stay unchanged while `ROW_COUNT()` resets to `0` and `FOUND_ROWS()`
    /// reflects the returned warning rows.
    pub fn from_poc_show_warnings(
        prev: &LastStmtInfo,
        result: &Result<Response, SqlError>,
    ) -> LastStmtInfo {
        let mut info = Self::from_poc_stmt(prev, result, false);
        if result.is_ok() {
            info.warning_count = prev.warning_count;
            info.error_count = prev.error_count;
        }
        info
    }

    /// After a parse error (`session.Parse`, `session.go:1583-1592`): Go does not call
    /// `ResetContextOfStmt`, appending the error to the previous statement context instead.
    /// Thus `ROW_COUNT()`, `FOUND_ROWS()`, `LAST_INSERT_ID()`, active engine (for
    /// `SHOW WARNINGS`), and the other previous-statement fields stay unchanged while
    /// `@@warning_count` and `@@error_count` increase by 1.
    pub fn from_parse_error(prev: &LastStmtInfo, append_error: bool) -> LastStmtInfo {
        if !append_error {
            return prev.clone();
        }
        LastStmtInfo {
            warning_count: prev.warning_count.saturating_add(1),
            error_count: prev.error_count.saturating_add(1),
            ..prev.clone()
        }
    }

    /// After the new session ran a statement: Go's `ResetContextOfStmt` computation on the
    /// finished statement context.
    pub fn from_new(vars: &SessionVars) -> LastStmtInfo {
        let sc = vars.stmt_ctx();
        let (error_count, warning_count) = sc.num_error_warnings();
        let affected_rows = if sc.in_update_stmt
            || sc.in_delete_stmt
            || sc.in_insert_stmt
            || sc.in_set_session_states_stmt
        {
            sc.affected_rows() as i64
        } else if sc.in_select_stmt {
            -1
        } else {
            0
        };
        LastStmtInfo {
            engine: Engine::New,
            warning_count,
            error_count,
            affected_rows,
            found_rows: vars.last_found_rows,
            last_insert_id: if sc.last_insert_id() > 0 {
                sc.last_insert_id()
            } else {
                sc.prev_last_insert_id
            },
            plan_from_cache: vars.found_in_plan_cache,
            plan_from_binding: vars.found_in_binding,
            use_chunk_alloc: sc.get_use_chunk_alloc_status(),
            query_info: vars.last_query_info.clone(),
            txn_info: vars.last_txn_info.clone(),
        }
    }

    /// Writes the state into the new session, where its system variables and functions read
    /// it (`@@warning_count` reads `SysWarningCount`, ...).
    pub fn apply_to(&self, vars: &mut SessionVars) {
        vars.sys_warning_count = self.warning_count;
        vars.sys_error_count = self.error_count;
        vars.last_found_rows = self.found_rows;
        vars.prev_found_in_plan_cache = self.plan_from_cache;
        vars.prev_found_in_binding = self.plan_from_binding;
        vars.pre_use_chunk_alloc = self.use_chunk_alloc;
        vars.last_query_info = self.query_info.clone();
        vars.last_txn_info = self.txn_info.clone();
        // Between statements nothing else holds the statement context.
        let sc = vars.stmt_ctx_mut();
        sc.prev_affected_rows = self.affected_rows;
        sc.prev_last_insert_id = self.last_insert_id;
    }

    /// Seeds the `ResetContextOfStmt` inputs on `vars` before executing on the new stack after a
    /// PoC statement ran, so `ResetContextOfStmt` carries over `@@warning_count`,
    /// `@@error_count`, the actual PoC warning/error list (`SHOW WARNINGS` / `SHOW ERRORS`,
    /// `#1627` R1-S2), `ROW_COUNT()`, `FOUND_ROWS()`, `LAST_INSERT_ID()`,
    /// `@@last_plan_from_cache`, `@@last_plan_from_binding`, and `@@last_sql_use_alloc` while
    /// installing a fresh statement context.
    pub(super) fn apply_reset_inputs(
        &self,
        vars: &mut SessionVars,
        poc_warnings: Vec<tidb_base::contextutil::SQLWarn>,
    ) {
        use std::sync::Arc;
        use tidb_base::contextutil::{SQLWarn, WarnLevelError, WarnLevelWarning};

        vars.sys_warning_count = self.warning_count;
        vars.sys_error_count = self.error_count;
        vars.last_found_rows = self.found_rows;
        vars.prev_found_in_plan_cache = self.plan_from_cache;
        vars.prev_found_in_binding = self.plan_from_binding;
        vars.pre_use_chunk_alloc = self.use_chunk_alloc;
        vars.last_query_info = self.query_info.clone();
        vars.last_txn_info = self.txn_info.clone();
        vars.found_in_plan_cache = self.plan_from_cache;
        vars.found_in_binding = self.plan_from_binding;

        // Install a fresh StatementContext instead of mutating `vars.stmt_ctx_mut()` while a
        // `StmtCheckpoint` holds an `Arc` clone of the previous one.
        let mut sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        sc.prev_affected_rows = self.affected_rows;
        sc.prev_last_insert_id = self.last_insert_id;
        sc.in_select_stmt = self.affected_rows == -1;
        if self.use_chunk_alloc {
            sc.set_use_chunk_alloc();
        } else {
            sc.clear_use_chunk_alloc();
        }
        let err_n = usize::from(self.error_count);
        let warn_n = usize::try_from(self.warning_count).unwrap_or(0);
        let total = err_n.max(warn_n);
        let warns = if total == 0 {
            Vec::new()
        } else if !poc_warnings.is_empty() {
            poc_warnings
        } else {
            let mut synthesized = Vec::with_capacity(total);
            for i in 0..total {
                let level = if i < err_n {
                    WarnLevelError
                } else {
                    WarnLevelWarning
                };
                synthesized.push(SQLWarn {
                    level: level.into(),
                    err: tidb_base::errors::new(""),
                });
            }
            synthesized
        };
        sc.set_warnings(warns);
        vars.set_stmt_ctx(Arc::new(sc));
    }
}
