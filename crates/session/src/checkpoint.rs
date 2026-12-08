//! The statement checkpoint of VS1 plan §4.6: a statement that falls back to the PoC after
//! the new session has started on it (`ExecuteStmt` → `Compile` → `Optimize`, before any
//! executor is opened) must leave the session as if it had never run here.
//!
//! glue: VS1-02 (no Go counterpart: Go never abandons a statement half-way to re-run it
//! elsewhere).
//!
//! The checkpoint covers the parts of `SessionVars` that the statement path writes:
//!
//! - the statement context: the `Arc` itself (Go's `ResetContextOfStmt` installs a new one),
//!   plus its warnings and extra warnings (appended through the shared reference);
//! - the scalar fields (`LastFoundRows`, `FoundInPlanCache`, `PrevFoundInPlanCache`, the
//!   statement counters, `preparedStmtID`, ...) and the non-scalar session state (`TxnCtx` and
//!   the transaction status flags, `PlanCacheParams`, `PlanID` / `PlanColumnID`,
//!   `LastQueryInfo`, the prepared statements);
//! - `SessionVars.LastQueryInfo`.
//!
//! Shared cells (D05.3 spec §8.1): `PlanCacheParams`, `PlanColumnID`, `Rng` and `UserVars`
//! are shared with the session's expression contexts. The checkpoint copies their values
//! (the user variables too), and `restore` writes the values back into the same cells, so a
//! holder of a cell sees the restored value. Not restored: caches shared with other
//! sessions; a planner-time cache in shared state would escape the restore and must not be
//! added without extending this.
//!
//! Cost (Lucky, #212 review): `checkpoint()` + drop about 330 ns per statement, with
//! `restore` about 390 ns (release build), against a ~100 µs point select. It stays cheap
//! because the cloned parts hold `Arc`s (`prepared_stmts`): O(#prepared) refcount bumps;
//! the user variables are copied (usually none). Keep it so when the field list is narrowed.
//!
//! VS1-14 (spec `specs/D05.3-session/spec.md` §3): the field list of the statement path is in
//! the spec (§3.1); the checkpoint keeps the whole scalar and non-scalar state rather than
//! that list (cheaper to get right, and the cost above is already small). Besides
//! `SessionVars`, the session has its transaction (`LazyTxn`), the transaction manager and
//! the running statement (§3.2): the router only runs the new stack on an idle session
//! (autocommit, no transaction: plan §4.3 step 0), so the checkpoint records that the
//! session was idle and `restore` makes it idle again, dropping a pending TSO request and
//! the provider (Go's `RollbackTxn`; the hand-over to the PoC is §3.3). A checkpoint of a session that was not
//! idle cannot be restored: `restore` returns an error and the router reports it (a bug).
//! The new statement path installs a fresh statement context before writing its plain
//! fields (`ResetContextOfStmt` never writes the old one), so the checkpointed context is
//! unchanged.

use std::sync::Arc;

use tidb_base::contextutil::SQLWarn;
use tidb_sessionctx::sessionstates::QueryInfo;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::session::SessionState;
use tidb_sessionctx::variable::session_fields::SessionVarsFields;

use crate::session::Session;

/// The session state before a statement started on the new stack.
pub struct StmtCheckpoint {
    stmt_ctx: Arc<StatementContext>,
    warnings: Vec<SQLWarn>,
    extra_warnings: Vec<SQLWarn>,
    fields: Box<SessionVarsFields>,
    state: Box<SessionState>,
    last_query_info: QueryInfo,
    /// The transaction, the transaction manager and the running statement were idle.
    idle: bool,
}

impl StmtCheckpoint {
    /// Restores only `UserVars` (values and types) from the checkpoint when a statement hits
    /// a `Blocked` boundary after executor `open` (so partial `@var := ...` writes never leak).
    // glue: user-variable rollback on post-open Blocked error
    pub fn restore_user_vars(&self, vars: &tidb_sessionctx::variable::session::SessionVars) {
        vars.state.user_vars.copy_from(&self.state.user_vars);
    }
}

impl Session {
    /// The state to restore if the statement falls back (VS1 plan §4.6).
    // glue: VS1-02
    pub fn checkpoint(&self) -> StmtCheckpoint {
        let vars = self.vars();
        let sc = vars.stmt_ctx_arc();
        StmtCheckpoint {
            warnings: sc.get_warnings(),
            extra_warnings: sc.get_extra_warnings(),
            stmt_ctx: sc,
            fields: Box::new(vars.fields.clone()),
            state: Box::new(vars.state.checkpoint_copy()),
            last_query_info: vars.last_query_info.clone(),
            idle: self.is_idle(),
        }
    }

    /// No transaction (valid or pending), not in a transaction, no statement whose rows
    /// are being read (spec §3.2). A provider left by a statement that failed before
    /// `Compile` (Go keeps it too) does not count: the next statement enters a new one,
    /// since the transaction is not valid or pending.
    // glue: VS1-14 spec §3.2
    pub fn is_idle(&self) -> bool {
        !self.core.sctx.lazy_txn().valid_or_pending()
            && !self.core.sctx.vars.in_txn()
            && self.running.is_none()
    }

    /// Whether an unclosed streaming result set is still active (`self.running.is_some()`).
    /// Unlike [`Self::is_idle`], an active new-stack transaction (`vars.in_txn()`) allows
    /// subsequent `COM_QUERY` / `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` statements as long
    /// as no prior streaming result set remains open.
    // glue: VS2-09 active-transaction readiness check
    pub fn has_running_stmt(&self) -> bool {
        self.running.is_some()
    }

    /// Puts the session back to `cp`.
    // glue: VS1-02
    pub fn restore(&mut self, cp: StmtCheckpoint) -> Result<(), tidb_base::Error> {
        if !cp.idle {
            return Err(tidb_base::errors::new(
                "VS1 checkpoint: the session was not idle when the statement started",
            ));
        }
        // Go's RollbackTxn: the transaction (a pending TSO request is dropped, spec §3.3),
        // the provider, the running statement.
        self.running = None;
        self.core.sctx.txn.change_to_invalid();
        self.core.txn_manager = crate::txnmanager::new_txn_manager();
        let vars = self.vars_mut();
        // Detach any aborted new-stack tracker without wiping an in-flight SqlKiller signal.
        vars.stmt_ctx().detach_without_resetting_killer();
        cp.stmt_ctx.set_warnings(cp.warnings);
        cp.stmt_ctx.set_extra_warnings(cp.extra_warnings);
        vars.set_stmt_ctx(cp.stmt_ctx);
        vars.fields = *cp.fields;
        vars.state.restore_keeping_shared_cells(*cp.state);
        vars.sync_live_mdl();
        vars.last_query_info = cp.last_query_info;
        Ok(())
    }

    /// Cleans up execution state left by a new-stack attempt that hit a `blocked-by` boundary
    /// before any executor opened when no [`StmtCheckpoint`] was taken (`fallback == false`,
    /// e.g. `--new-stack=strict`, `external_shadow`, or `Owner::New`, #685 / I1).
    ///
    /// Leaves the session idle (`self.is_idle() == true`), resets `txn_ctx`, and detaches the
    /// aborted statement's trackers without wiping an in-flight `SqlKiller` signal.
    // glue: VS1-02 / I1 strict-mode cleanup without fallback checkpoint
    pub fn abort_unopened_attempt(&mut self) {
        self.running = None;
        self.core.sctx.txn.change_to_invalid();
        self.core.txn_manager = crate::txnmanager::new_txn_manager();
        let vars = self.vars_mut();
        vars.stmt_ctx().detach_without_resetting_killer();
        vars.duration_parse = 0;
        vars.set_status_flag(tidb_base::mysql::ServerStatusInTrans, false);
        vars.state.txn_ctx = Default::default();
        vars.sync_live_mdl();
    }

    /// A serialized snapshot of the session state the router keeps in sync and restores:
    /// every scalar field, the non-scalar state, `LastQueryInfo` and the statement context's
    /// warnings and previous-statement fields. Two snapshots are equal iff the state is
    /// (VS1 plan §4.6 item 3, the snapshot tests).
    // glue: VS1-02 (test support)
    pub fn state_snapshot(&self) -> String {
        use std::fmt::Write;
        let vars = self.vars();
        let mut out = String::new();
        for (k, v) in vars.fields.scalar_strings() {
            let _ = writeln!(out, "{k}={v}");
        }
        let sc = vars.stmt_ctx();
        let _ = writeln!(
            out,
            "StmtCtx.warnings={:?}\nStmtCtx.extraWarnings={:?}\nStmtCtx.PrevAffectedRows={}\n\
             StmtCtx.PrevLastInsertID={}",
            sc.get_warnings(),
            sc.get_extra_warnings(),
            sc.prev_affected_rows,
            sc.prev_last_insert_id,
        );
        let _ = writeln!(out, "LastQueryInfo={:?}", vars.last_query_info);
        let _ = writeln!(out, "state={:?}", vars.state);
        let _ = writeln!(
            out,
            "txn={} txnInfo={:?} running={}",
            self.core.sctx.lazy_txn().string(),
            self.core.sctx.lazy_txn().txn_info(),
            self.running.is_some()
        );
        out
    }
}
