//! Inversion trait for session-scoped SQL plan bindings (`D13.2` Slice 2, Decision 2A).
//!
//! `tidb-sessionctx` (N0 rank 7) owns the trait stored on [`crate::variable::session::SessionState`],
//! while `tidb-planner` (N0 rank 13) implements [`SessionBindingStore`] with `SessionBindingHandle`
//! (hint compilation, fuzzy matching, and `SESSION_STATES` JSON encode/decode).

use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

use tidb_base::Error;

use crate::context::{SqlBindingEntry, SqlBindingLookup};
use crate::sessionstates::SessionStates;

/// Session-scoped SQL binding storage interface (`pkg/bindinfo/session_handle.go:SessionBindingHandle`).
pub trait SessionBindingStore: Debug + Send + Sync {
    /// Fast-path check: returns `true` when at least one enabled session binding is stored.
    // glue: fast-path session binding check in planner match_sql_binding
    fn has_any_enabled(&self) -> bool;

    /// Looks up candidate enabled session bindings matching `(exact_digest, fuzzy_digest)`.
    // glue: session candidate lookup in planner match_sql_binding
    fn lookup_candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup;

    /// Returns all session bindings sorted descending by `(update_time, create_time)` for
    /// `SHOW [SESSION] BINDINGS`.
    // glue: session bindings listing for ShowExec.fetchShowBind
    fn get_all_session_bindings(&self) -> Vec<Arc<SqlBindingEntry>>;

    /// Encodes all session bindings into `states.bindings` for `SHOW SESSION_STATES`.
    // glue: SessionStatesHandler.EncodeSessionStates inversion hook
    fn encode_session_states(&self, states: &mut SessionStates) -> Result<(), Error>;

    /// Atomically merges validated decoded session bindings into the handle under a single lock
    /// (preserving bindings under unrelated digests, matching Go `session_handle.go:164-170`,
    /// while committing only after all bindings, prepared statements, and session variables pass).
    // glue: atomic merge-commit for SET SESSION_STATES
    fn append_all(&self, entries: Vec<Arc<SqlBindingEntry>>);

    /// Releases resources held by the session binding handle (`Session::close`).
    // glue: SessionBindingHandle.Close inversion hook
    fn close(&self);

    /// Downcast hook for concrete `SessionBindingHandle` operations (`Create`/`Drop` DDL in S5).
    // glue: Any downcast for concrete SessionBindingHandle
    fn as_any(&self) -> &dyn Any;
}

/// Prefetched statement-summary payload for `CREATE [GLOBAL|SESSION] BINDING FROM HISTORY USING
/// PLAN DIGEST ...` (`D13.2` Slice 6), populated asynchronously in `tidb-session` before planning.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HistoryBindableStmt {
    pub schema: String,
    pub query: String,
    pub plan_hint: String,
    pub charset: String,
    pub collation: String,
}
