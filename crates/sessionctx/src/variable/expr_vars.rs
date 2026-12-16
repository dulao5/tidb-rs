//! The narrow view of `SessionVars` that expression evaluation needs (D05.2 PR E; Lucky's
//! review of tidb-rs #71).
//!
//! Go's `expression` package reaches the session through `EvalContext` and, in 45 places,
//! reads or writes `SessionVars` directly: the user, the previous statement's last insert
//! id and affected rows, `CurrInsertValues`, system variables; and it WRITES the last insert
//! id (`LAST_INSERT_ID(expr)`) and user variables (`@a := ...`). Evaluation runs on executor
//! workers, which never get `&mut SessionVars` (N2 §3), so the view is `&self` only and every
//! written field is internally synchronized: the last insert id is atomic in the statement
//! context, user variables are an `Arc<UserVars>` with their own lock.
//!
//! `SessionVars` implements it for the session thread. The executor-side implementation
//! (`Send + Sync`, built when a statement starts) lives in `tidb-session` (`SessionView`).
//! Not yet in the view, because their types are not ported: the user identity
//! (`auth.UserIdentity`, D04.1) and `CurrInsertValues` (`chunk.Row` of the INSERT being
//! executed; the write path is X, kept for `VALUES()` in `ON DUPLICATE KEY UPDATE`).
//! `tidb-expression` takes `&dyn ExprSessionVars` (defined here so the expression crate,
//! one rank above, does not depend on `SessionVars`).

use std::sync::Arc;

use tidb_parser::auth::UserIdentity;
use tidb_types::datum::new_collation_string_datum;

use super::names::TiDBCurrentTS;
use super::sequence_state::SequenceState;
use super::session::SessionVars;
use super::uservars::UserVars;
use crate::stmtctx::{StmtCacheKey, StmtCacheValue};

/// The `SessionVars` reads and writes of expression evaluation.
// glue: N2 narrow interface over SessionVars (no Go counterpart)
pub trait ExprSessionVars {
    /// `vars.StmtCtx.PrevLastInsertID` (`LAST_INSERT_ID()`).
    // glue: N2 narrow interface method
    fn prev_last_insert_id(&self) -> u64;
    /// `vars.StmtCtx.PrevAffectedRows` (`ROW_COUNT()`).
    // glue: N2 narrow interface method
    fn prev_affected_rows(&self) -> i64;
    /// `vars.SetLastInsertID` (`LAST_INSERT_ID(expr)`).
    // glue: N2 narrow interface method
    fn set_last_insert_id(&self, insert_id: u64);
    /// `vars.GetUserVarVal` / `SetUserVarVal` / `GetUserVarType` / `SetUserVarType` go through
    /// the shared table.
    // glue: N2 narrow interface method
    fn user_vars(&self) -> Arc<UserVars>;
    /// `vars.GetSystemVar` (`@@name` of session-only variables read at evaluation time).
    // glue: N2 narrow interface method
    fn get_system_var(&self, name: &str) -> (String, bool);
    /// `vars.GetCharsetInfo` (`character_set_connection`, `collation_connection`).
    // glue: N2 narrow interface method
    fn get_charset_info(&self) -> (String, String);
    /// `vars.StmtCtx.GetOrStoreStmtCache` (`StmtSafeTSCacheKey`, etc.).
    // glue: N2 narrow interface method
    fn get_or_store_stmt_cache(&self, key: StmtCacheKey, value: StmtCacheValue) -> StmtCacheValue;
    /// `vars.SetStringUserVar` (`builtinSetStringVarSig.evalString`).
    // glue: N2 narrow interface method
    fn set_string_user_var(&self, name: &str, str_val: &[u8], collation: &str) {
        let name = tidb_base::gostd::to_lower(name);
        let coll = if !collation.is_empty() {
            collation.to_owned()
        } else {
            self.get_charset_info().1
        };
        self.user_vars()
            .set_user_var_val(&name, new_collation_string_datum(str_val.to_vec(), coll));
    }
    /// Checks `vars.SQLKiller.HandleSignal()` during `SLEEP()`.
    ///
    /// Returns `true` if the statement has been killed; when the statement touches no tables
    /// and is not an INSERT/UPDATE/DELETE (`len(StmtCtx.TableIDs) == 0 && !InInsertStmt
    /// && !InUpdateStmt && !InDeleteStmt`), also resets `SQLKiller`, matching Go `doSleep`.
    // glue: N2 narrow interface method (for doSleep)
    fn handle_sleep_kill(&self) -> bool {
        false
    }
    /// Runs `f` off the async worker pool when supported by the host runtime (`SessionView`
    /// uses `tokio::task::block_in_place` on multi-thread Tokio runtimes so concurrent
    /// statements and `KILL` are never starved by `SLEEP()`).
    // glue: N2 narrow interface method (for doSleep non-starving wait)
    fn run_sleep_blocking(&self, f: &mut dyn FnMut() -> bool) -> bool {
        f()
    }
    /// `vars.GlobalVarsAccessor.GetGlobalSysVar(name)` (`builtinValidatePasswordStrengthSig`).
    // glue: N2 narrow interface method (for GlobalVarsAccessor.GetGlobalSysVar)
    fn get_global_sys_var(&self, name: &str) -> Result<String, tidb_base::Error>;
    /// `vars.StmtCtx.MemTracker` (`builtinUncompressSig.getMemTracker`).
    // glue: N2 narrow interface method (for StmtCtx.MemTracker)
    fn mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>>;
    /// `vars.CurrInsertValues` (`builtinValues*Sig`; always `None` on read-only compute sessions,
    /// injectable via `StaticExprSessionVars::with_curr_insert_values` for tests and govec).
    // glue: N2 narrow interface method (for CurrInsertValues)
    fn curr_insert_values(&self) -> Option<tidb_chunk::Row<'_>>;
    /// `vars.ConnectionID` (`CONNECTION_ID()`).
    // glue: N2 narrow interface method (for ConnectionID)
    fn connection_id(&self) -> u64;
    /// `vars.LastFoundRows` (`FOUND_ROWS()`).
    // glue: N2 narrow interface method (for LastFoundRows)
    fn last_found_rows(&self) -> u64;
    /// `getHintResourceGroupName(vars)` (`CURRENT_RESOURCE_GROUP()`): returns
    /// `StmtCtx.StmtHints.ResourceGroup` when `StmtCtx.HasResourceGroup` is set, else
    /// `StmtCtx.ResourceGroupName`.
    // glue: N2 narrow interface method (for CURRENT_RESOURCE_GROUP)
    fn hint_resource_group_name(&self) -> String;
    /// `vars.GetMaxExecutionTime()` (`TIDB_DECODE_SQL_DIGESTS` query timeout, milliseconds).
    // glue: N2 narrow interface method (for GetMaxExecutionTime)
    fn max_execution_time(&self) -> u64;
    /// `vars.User` (`TIDB_ENCODE_RECORD_KEY` / `TIDB_ENCODE_INDEX_KEY` / `LASTVAL` privilege error formatting).
    // glue: N2 narrow interface method (for SessionVars.User)
    fn user(&self) -> Option<UserIdentity>;
    /// `vars.SequenceState` (`LASTVAL()` session-local last sequence value map).
    // glue: N2 narrow interface method (for SessionVars.SequenceState)
    fn sequence_state(&self) -> Arc<SequenceState>;
}

impl ExprSessionVars for SessionVars {
    // glue: N2 narrow interface
    fn prev_last_insert_id(&self) -> u64 {
        self.stmt_ctx().prev_last_insert_id
    }

    // glue: N2 narrow interface
    fn prev_affected_rows(&self) -> i64 {
        self.stmt_ctx().prev_affected_rows
    }

    // glue: N2 narrow interface
    fn set_last_insert_id(&self, insert_id: u64) {
        SessionVars::set_last_insert_id(self, insert_id);
    }

    // glue: N2 narrow interface
    fn user_vars(&self) -> Arc<UserVars> {
        Arc::clone(&self.state.user_vars)
    }

    // glue: N2 narrow interface
    fn get_system_var(&self, name: &str) -> (String, bool) {
        if name.eq_ignore_ascii_case(TiDBCurrentTS) {
            return (self.state.txn_ctx.start_ts.to_string(), true);
        }
        SessionVars::get_system_var(self, name)
    }

    // glue: N2 narrow interface
    fn get_charset_info(&self) -> (String, String) {
        SessionVars::get_charset_info(self)
    }

    // glue: N2 narrow interface
    fn get_or_store_stmt_cache(&self, key: StmtCacheKey, value: StmtCacheValue) -> StmtCacheValue {
        self.stmt_ctx().get_or_store_stmt_cache(key, value)
    }

    // glue: N2 narrow interface
    fn set_string_user_var(&self, name: &str, str_val: &[u8], collation: &str) {
        SessionVars::set_string_user_var(self, name, str_val, collation);
    }

    // glue: N2 narrow interface
    fn get_global_sys_var(&self, name: &str) -> Result<String, tidb_base::Error> {
        self.global_vars_accessor.get_global_sys_var(name)
    }

    // glue: N2 narrow interface
    fn mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>> {
        self.stmt_ctx().mem_tracker.clone()
    }

    // glue: N2 narrow interface (read-only compute node has no INSERT CurrInsertValues row;
    // the DML write path / block X `INSERT ... ON DUPLICATE KEY UPDATE` executor would wire this)
    fn curr_insert_values(&self) -> Option<tidb_chunk::Row<'_>> {
        None
    }

    // glue: N2 narrow interface
    fn connection_id(&self) -> u64 {
        self.connection_id
    }

    // glue: N2 narrow interface
    fn last_found_rows(&self) -> u64 {
        self.last_found_rows
    }

    // glue: N2 narrow interface
    fn hint_resource_group_name(&self) -> String {
        let sc = self.stmt_ctx();
        if sc.stmt_hints.has_resource_group {
            sc.stmt_hints.resource_group.clone()
        } else {
            sc.resource_group_name.clone()
        }
    }

    // glue: N2 narrow interface
    fn max_execution_time(&self) -> u64 {
        self.get_max_execution_time()
    }

    // glue: N2 narrow interface
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }

    // glue: N2 narrow interface
    fn sequence_state(&self) -> Arc<SequenceState> {
        Arc::clone(&self.sequence_state)
    }
}
