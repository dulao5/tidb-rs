//! The VS1 router (glue, VS1-02; `specs/VS1-vertical-slice/plan.md` §4.3–§4.7).
//!
//! With `--new-stack=fallback|strict`, every statement of a session passes here before the PoC
//! sees it. VS1-shaped `SELECT`s (text and prepared) go to the ported stack (`tidb-session`);
//! everything else, and every statement the new stack answers with a boundary stub
//! (`tidb_base::blocked`), runs on the PoC. With `--new-stack=off` (the default) no router
//! exists and the PoC runs exactly as before.
//!
//! Routing order, once per statement (§4.3):
//!
//! 0. session conditions ([`Router::session_condition`]): an explicit transaction,
//!    `autocommit = 0`, `tidb_snapshot` / `tidb_read_staleness` / `tx_read_ts` /
//!    `tidb_txn_mode` off their defaults, a variable the new session does not know
//!    (diverged in the sync, [`sync`]), a cursor; then an admissible schema lease and equal
//!    InfoSchema versions ([`Router::schema_check`]);
//!    Under a stale-read state ([`Router::stale_read_state`]: those variables or
//!    `tidb_enable_external_ts_read`) a statement that reaches the PoC and reads tables is
//!    refused with 1235 in every mode: the PoC reads at the latest timestamp;
//! 1. the statement kind (`SELECT` only) and 2. the AST pre-check ([`precheck`]);
//! 3. the new stack plans; `Blocked(block)` (before any executor opened) restores the new
//!    session ([`tidb_session::StmtCheckpoint`], §4.6) and falls back to the PoC (`fallback`) or
//!    returns the 1235 error (`strict`). Any other error of the new stack is a Go-ported error
//!    and goes to the client as it is;
//! 4. prepared statements: §4.7, by statement id ([`Owner`]). Both sides prepare a candidate;
//!    the new session's `PrepareStmt` ends `Blocked` until prepared-statement planning
//!    (VS1-15) lands, so for now the PoC owns every prepared statement with the block as the
//!    reason, and the new session is restored like after any fallback
//!    (`specs/D05.3-session/spec.md` §6).
//!
//! After each statement the engine that ran it writes the "previous statement" state
//! ([`LastStmtInfo`], §4.5) and the router copies it to the other side.
//!
//! Routing of the other statement commands (§4.7): `COM_STMT_CLOSE` goes to the owner, to
//! both when both prepared ([`Router::close`]). `COM_STMT_SEND_LONG_DATA` and
//! `COM_STMT_RESET` never reach a session: the protocol layer owns long data and decodes the
//! parameters once (ADR 0010 §4.1), so whichever engine runs an EXECUTE gets the same decoded
//! parameters, long data included — "to the owner, to both when both" holds by construction.
//! `COM_STMT_FETCH` is answered by the protocol layer as the PoC answers it (1235: no cursor
//! is ever opened); a cursor flag on `COM_STMT_EXECUTE` is a step-0 condition, so a
//! new-only statement executed with a cursor gets the 1235 of §4.7 row 3.

pub mod last_stmt;
pub mod newstack;
mod precheck;
pub mod sync;
#[cfg(test)]
mod tests;
pub mod trace;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_metrics::StmtType;
use tidb_mysql_protocol::{ColumnDef, OkInfo, Param, PreparedInfo, RawParams, Response, SqlError};
use tidb_parser::ast;
use tidb_sql::{Lowered, Statement};

pub use last_stmt::{Engine, LastStmtInfo};

/// A boxed `Send` future (the engines are trait objects).
pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// `--new-stack` / `TIDB_RS_NEW_STACK`: which statements run on the ported (new) stack
/// (vertical-slice plan §4.3).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NewStackMode {
    /// Everything on the PoC, as before. The default.
    #[default]
    Off,
    /// Statements the new stack supports run there; when it reaches code that is not ported
    /// yet (`Blocked`), the statement falls back to the PoC.
    Fallback,
    /// Statements the new stack supports run there; reaching unported code (`Blocked`) is returned as 1235 (the weekly build's
    /// measure of what the new stack runs). Other statements still run on the PoC.
    Strict,
}

impl NewStackMode {
    /// Whether the schema sync builds the ported domain the new sessions plan with: only
    /// when the new stack is on, so `off` leaves the PoC's sync loop as it was.
    pub fn uses_ported_domain(self) -> bool {
        self != NewStackMode::Off
    }
}

impl std::str::FromStr for NewStackMode {
    type Err = String;

    fn from_str(s: &str) -> Result<NewStackMode, String> {
        match s {
            "off" => Ok(NewStackMode::Off),
            "fallback" => Ok(NewStackMode::Fallback),
            "strict" => Ok(NewStackMode::Strict),
            _ => Err(format!(
                "--new-stack must be off, fallback or strict, got {s:?}"
            )),
        }
    }
}

/// Why a statement runs on the PoC (the `reason` label of `tidbrs_route_total`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reason {
    /// Step 0: a session condition.
    Session(&'static str),
    /// Step 0: the two InfoSchema versions differ.
    SchemaVersion,
    /// Step 0: the schema sync has not completed initial sync yet, or the ported domain's last
    /// reload failed relative to the PoC ([`PocEngine::admissible_schema_version`] is `None`).
    /// Once initially synced, schema lease expiry alone does not trigger this fallback (owner
    /// decision 2026-12-02: match Go's read path).
    SchemaLease,
    /// Step 0 (PREPARE): the new stack's InfoSchema has not loaded any metadata version yet
    /// (`schema_meta_version() == 0`).
    SchemaUninitialized,
    /// Step 1: not a `SELECT`.
    Kind,
    /// Step 2: the AST pre-check (the detail is for tests and logs).
    Ast(&'static str),
    /// Step 3: the new stack hit a boundary stub of this block.
    Blocked(String),
    /// The new session was not idle when a statement was to start there (a transaction, a
    /// running statement): a bug of the router (step 0 should have caught it).
    NotIdle,
}

impl Reason {
    /// The label value.
    pub fn label(&self) -> &str {
        match self {
            Reason::Session(_) => "session",
            Reason::SchemaVersion => "schema_version",
            Reason::SchemaLease => "schema_lease",
            Reason::SchemaUninitialized => "schema_uninitialized",
            Reason::Kind => "kind",
            Reason::Ast(_) => "ast",
            Reason::Blocked(block) => block,
            Reason::NotIdle => "not_idle",
        }
    }
}

/// Outcome of [`Router::try_query_streaming`] for `PocSessionCtx`.
pub(crate) enum StreamingOutcome {
    /// Streaming new-stack result set (caller finishes router state on `finish`/`close`).
    ResultSet(
        tidb_server::resultset::ResultSet,
        Option<newstack::ClearGuards>,
    ),
    /// Statement completed on the new stack with no result set (send OK).
    Ok,
    /// Statement was routed to or fell back to the PoC engine.
    Poc(Result<Response, SqlError>),
    /// Authoritative error returned directly by the new stack (or strict-mode 1235).
    Error(Error),
}

/// Where steps 0–2 send a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    /// The new stack.
    New,
    /// The PoC, and why.
    Poc(Reason),
}

/// A statement prepared by the new stack: its id there and its metadata (Go's column
/// definitions, which the client caches).
#[derive(Clone, Debug, PartialEq)]
pub struct NewPrepared {
    /// The new session's statement id.
    pub stmt_id: u32,
    /// Parameter count and column definitions.
    pub info: PreparedInfo,
    /// Lossless `tidb-server` column metadata from `convert_column_info`, preserving
    /// non-UTF-8 column header bytes (`raw_name`, `#582`) and MySQL wire types absent from
    /// frozen `tidb_mysql_protocol::ColumnType` (e.g. `TypeTiDBVectorFloat32`, `#1028`).
    pub column_infos: Vec<tidb_server::column::Info>,
}

/// The ported stack as the router sees it: the new session plus the glue that turns its
/// results into protocol responses (D03.1, VS1-16). [`newstack::NewSession`] is the real one.
pub trait NewStack: Send {
    /// The new session.
    fn session(&self) -> &tidb_session::Session;
    /// The new session, for writing (sync, checkpoint restore).
    fn session_mut(&mut self) -> &mut tidb_session::Session;
    /// Borrows the embedded `TiDBContext` when backed by `NewSession`.
    fn tidb_ctx(&self) -> Option<&tidb_server::driver_tidb::TiDBContext> {
        None
    }
    /// Mutably borrows the embedded `TiDBContext` when backed by `NewSession`.
    fn tidb_ctx_mut(&mut self) -> Option<&mut tidb_server::driver_tidb::TiDBContext> {
        None
    }
    /// The version of the InfoSchema the new stack would plan with, `None` while it has none.
    fn info_schema_version(&self) -> Option<i64>;
    /// A command starts: take the domain's newest InfoSchema. The version compared in step 0
    /// is then the one the statement plans with (§4.1: compared once, fixed for the
    /// statement).
    fn refresh_info_schema(&mut self) {}
    /// The cluster's global variables can be loaded into the new session: the loader's
    /// sysvar cache was built (D06.5 spec §8.3). Until then the router does not load them
    /// (Go's load would block on a rebuild of the cache; the read-only node does not block
    /// a session on TiKV) and keeps the session's statements on the PoC.
    fn globals_ready(&self) -> bool {
        true
    }
    /// `COM_QUERY`. The statement is handed over: the new session's `Compile` writes to it
    /// (D05.3 spec §9.2).
    fn execute<'a>(
        &'a mut self,
        stmt: ast::Stmt,
        sql: &'a str,
    ) -> BoxFut<'a, Result<Response, Error>>;
    /// Streaming `COM_QUERY` for `tidb-server`'s `ClientConn::write_result_set` path:
    /// executes on the single embedded `TiDBContext` and yields the live `ResultSet`
    /// without buffering rows into `ResultPackets`.
    fn execute_streaming<'a>(
        &'a mut self,
        stmt: tidb_server::driver::QueryStmt,
    ) -> BoxFut<'a, Result<Option<tidb_server::resultset::ResultSet>, Error>> {
        let _ = stmt;
        Box::pin(async {
            Err(tidb_base::blocked::blocked(
                "D03.1",
                "streaming execution on this NewStack",
            ))
        })
    }
    /// Streaming `COM_QUERY` passing the full-query source SQL for AST `Span` resolution
    /// on multi-statements and trimmed leading whitespace.
    fn execute_streaming_with_source<'a>(
        &'a mut self,
        stmt: tidb_server::driver::QueryStmt,
        _source_sql: &'a str,
    ) -> BoxFut<'a, Result<Option<tidb_server::resultset::ResultSet>, Error>> {
        self.execute_streaming(stmt)
    }
    /// Streaming `COM_QUERY` passing raw full-query wire bytes for AST `Span` resolution (`#582`).
    fn execute_streaming_with_source_bytes<'a>(
        &'a mut self,
        stmt: tidb_server::driver::QueryStmt,
        source_bytes: &'a [u8],
    ) -> BoxFut<'a, Result<Option<tidb_server::resultset::ResultSet>, Error>> {
        match std::str::from_utf8(source_bytes) {
            Ok(s) => self.execute_streaming_with_source(stmt, s),
            Err(_) => self.execute_streaming(stmt),
        }
    }
    /// RAII guard for streaming execution cleanup on Drop: prunes transient statement
    /// `StartTsGuard`s while preserving an active transaction's `start_ts` guard.
    fn clear_guards(&self) -> Option<newstack::ClearGuards> {
        None
    }
    /// Synchronizes retained transaction `StartTsGuard` state after a statement finishes
    /// or a transaction ends (buffered, streaming, or `SET autocommit = 1`).
    fn sync_ts_guards(&self) {}
    /// Whether prepared statements can be compiled on this new stack without hitting an
    /// uninitialized `schema_version == 0` guard in `new_plan_cache_key`.
    fn can_prepare(&self) -> bool {
        true
    }
    /// `COM_STMT_PREPARE` of `sql` (Go's `PrepareStmt` parses the text itself).
    fn prepare<'a>(&'a mut self, sql: &'a str) -> BoxFut<'a, Result<NewPrepared, Error>>;
    /// Raw-bytes `COM_STMT_PREPARE` (`#582`).
    fn prepare_bytes<'a>(&'a mut self, sql: &'a [u8]) -> BoxFut<'a, Result<NewPrepared, Error>> {
        match std::str::from_utf8(sql) {
            Ok(s) => self.prepare(s),
            Err(_) => {
                let decoded = tidb_parser::go_utf8_replace_per_byte(sql);
                Box::pin(async move { self.prepare(&decoded).await })
            }
        }
    }
    /// `COM_STMT_EXECUTE` of statement `stmt_id` (the new session's id). `raw` is the
    /// packet's parameter section, which the new stack decodes itself (Go's
    /// `parseBinaryParams`); `params` is the protocol layer's decoding of it.
    fn execute_prepared<'a>(
        &'a mut self,
        stmt_id: u32,
        params: &'a [Param],
        raw: &'a RawParams,
    ) -> BoxFut<'a, Result<Response, Error>>;
    /// Streaming `COM_STMT_EXECUTE` for `tidb-server`'s `ClientConn::write_result_set` /
    /// cursor fetch path: executes on the single embedded `TiDBContext`, evaluating
    /// `BinaryParam` values inside `Session::execute_stmt` after `reset_context_of_stmt`, and
    /// yields the live `ResultSet` without buffering rows into `ResultPackets`.
    fn execute_prepared_streaming<'a>(
        &'a mut self,
        stmt_id: u32,
        args: Vec<tidb_expression::param::BinaryParam>,
    ) -> BoxFut<'a, Result<Option<tidb_server::resultset::ResultSet>, Error>> {
        let _ = (stmt_id, args);
        Box::pin(async {
            Err(tidb_base::errors::new(
                "streaming prepared execution not implemented on this NewStack",
            ))
        })
    }
    /// The new session's count of statements whose executors were built and opened (plan
    /// §4.3: a `Blocked` after that is a bug).
    fn executed_stmts(&self) -> u64 {
        self.session().executed_stmts()
    }
    /// `COM_STMT_CLOSE` (Go's `DropPreparedStmt`: the statement is only marked closed).
    fn close(&mut self, stmt_id: u32);
    /// A transaction ended on the PoC (§4.7, closed statements): the new session removes the
    /// statements closed in it, as Go's `cleanRetryInfo` at the end of that statement would.
    fn txn_ended_elsewhere(&mut self) {
        self.session_mut().clean_closed_prepared_stmts();
    }
}

/// The PoC session's state the router syncs from (§4.1).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PocValues {
    /// `USE`.
    pub current_db: Option<String>,
    /// The `collation_database` the last `USE` set (Go `executeUse`); `None` before any.
    pub collation_database: Option<String>,
    /// `SET NAMES` charset (`character_set_client` / `connection`).
    pub charset: String,
    /// `SET NAMES` collation (`collation_connection`).
    pub collation: String,
    /// `@@character_set_results` (`None`: NULL).
    pub results_charset: Option<String>,
}

/// The PoC as the router sees it ([`crate::Session`] implements it).
pub trait PocEngine: Send {
    /// The version of the synced schema while the schema sync admits statements on the new
    /// stack; `None` when it does not (the schema lease has expired, the node is not
    /// registered, the ported domain's last reload failed) or there is no schema sync. Not
    /// the version of a schema the PoC would only use on its ADR 0003 path.
    fn admissible_schema_version(&self) -> Option<i64>;
    /// Whether the PoC session is in an explicit transaction.
    fn in_txn(&self) -> bool;
    /// The state synced into the new session.
    fn values(&self) -> PocValues;
    /// How many assignments of the `SET` it just ran the PoC applied: all of them when the
    /// statement succeeded; when it failed, the ones before the failing assignment, which stay
    /// applied as in Go's `SetExecutor.Next`.
    fn set_applied(&self) -> usize;
    /// A command starts (statement timing, metadata lock).
    fn begin_command(&mut self);
    /// The statement's type is known (statement metrics; once per command).
    fn start_statement(&mut self, kind: StmtType, parse: Duration);
    /// The statement is handled by the new stack, which observes `tidb_executor_statement_total`
    /// and `tidb_session_compile_duration_seconds` itself; record only metadata/timer on the PoC
    /// side so `StmtMetrics::finish` does not double-count them.
    fn start_new_stack_statement(&mut self, kind: StmtType, parse: Duration);
    /// A new-stack attempt fell back to the PoC after already emitting one or both of
    /// `statement_total` / `compile_duration_seconds`.
    fn start_fallback_statement(
        &mut self,
        kind: StmtType,
        parse: Duration,
        stmt_already_counted: bool,
        compile_already_recorded: bool,
    );
    /// Runs a lowered `COM_QUERY` statement (the statement was started).
    fn run<'a>(&'a mut self, lowered: &'a Lowered) -> BoxFut<'a, Result<Response, SqlError>>;
    /// `COM_STMT_PREPARE` of a lowered statement.
    fn prepare(
        &mut self,
        stmt_id: u32,
        lowered: Lowered,
    ) -> BoxFut<'_, Result<PreparedInfo, SqlError>>;
    /// Standby `COM_STMT_PREPARE` when the new stack already prepared and validated the statement.
    /// Real `PocState` skips legacy `SchemaCache` full-catalog loads while in synced mode so
    /// preparing a ported statement never triggers `tidb_meta::InfoSchema::load` (#1612).
    fn prepare_standby(
        &mut self,
        stmt_id: u32,
        lowered: Lowered,
    ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
        self.prepare(stmt_id, lowered)
    }
    /// `COM_STMT_EXECUTE` (starts the statement itself).
    fn execute(
        &mut self,
        stmt_id: u32,
        params: Vec<Param>,
    ) -> BoxFut<'_, Result<Response, SqlError>>;
    /// Streaming-protocol `COM_STMT_EXECUTE` passing raw `BinaryParam` values so `PocState`
    /// evaluates them after `reset_warnings` with the current statement's `TypeContext`.
    #[cfg(not(test))]
    fn execute_binary(
        &mut self,
        stmt_id: u32,
        params: Vec<tidb_expression::param::BinaryParam>,
    ) -> BoxFut<'_, Result<Response, SqlError>>;
    /// Streaming-protocol `COM_STMT_EXECUTE` passing raw `BinaryParam` values so `PocState`
    /// evaluates them after `reset_warnings` with the current statement's `TypeContext`.
    ///
    /// Default fallback is `#[cfg(test)]`-only so production `PocEngine` implementations must
    /// explicitly evaluate binary parameters with the session `TypeContext` while test fakes stay
    /// concise.
    #[cfg(test)]
    fn execute_binary(
        &mut self,
        stmt_id: u32,
        params: Vec<tidb_expression::param::BinaryParam>,
    ) -> BoxFut<'_, Result<Response, SqlError>> {
        let type_ctx = tidb_types::context::DefaultStmtNoWarningContext.clone();
        match tidb_expression::util::exec_binary_param(&type_ctx, &params) {
            Ok(consts) => {
                let datums: Vec<tidb_types::datum::Datum> =
                    consts.into_iter().map(|c| c.value).collect();
                match crate::server_driver::datums_to_params(&datums) {
                    Ok(params) => self.execute(stmt_id, params),
                    Err(e) => Box::pin(async move { Err(e) }),
                }
            }
            Err(e) => Box::pin(async move { Err(sql_error(&e)) }),
        }
    }
    /// Borrow-friendly `execute_binary` avoiding parameter vector clones on hot paths.
    fn execute_binary_ref<'a>(
        &'a mut self,
        stmt_id: u32,
        params: &'a [tidb_expression::param::BinaryParam],
    ) -> BoxFut<'a, Result<Response, SqlError>> {
        self.execute_binary(stmt_id, params.to_vec())
    }
    /// `COM_STMT_CLOSE`.
    fn close(&mut self, stmt_id: u32);
    /// A statement started that the PoC did not run (the router answered it itself, or the
    /// PoC could not lower it): the PoC's warning list belongs to an older statement and
    /// goes (#512).
    fn clear_warnings(&mut self) {}
    /// Number of warnings currently held by the PoC's warning list.
    fn warning_count(&self) -> i64 {
        0
    }
    /// Snapshot of the PoC's current statement warning list so a subsequent new-stack
    /// `SHOW WARNINGS` / `SHOW ERRORS` sees the exact warnings and errors produced by a
    /// PoC-handled or router-failed statement (`#1627` R1-S2).
    fn warnings(&self) -> Vec<tidb_base::contextutil::SQLWarn> {
        Vec::new()
    }
    /// The plan-cache decision of a statement the PoC prepared (#512): keep its reason for
    /// every EXECUTE and add the PREPARE's warnings.
    fn set_cacheability(&mut self, stmt_id: u32, c: crate::plan_cache::PrepareCacheability) {
        let _ = (stmt_id, c);
    }
    /// The error of a statement that writes or takes locks while the PoC's session is in a
    /// read-only transaction (D05.4 spec §6.2: 1792), checked after parsing and before
    /// lowering; `None` for any other statement.
    fn txn_write_error(&mut self, stmt: &ast::Stmt) -> Option<SqlError> {
        let _ = stmt;
        None
    }
    /// The previous statement's state (VS1 plan §4.5: the PoC writes it into its own
    /// fields), before the PoC runs a statement that may read it.
    fn set_prev_stmt(&mut self, last: &LastStmtInfo) {
        let _ = last;
    }
    /// The PoC's one-shot isolation level state, when tracked by the engine (`None` for test
    /// mocks).
    fn isolation_one_shot(
        &self,
    ) -> Option<tidb_sessionctx::variable::session_state::TxnIsolationLevelOneShot> {
        None
    }
    /// Syncs the one-shot isolation level state into the PoC after the new stack ran a
    /// statement.
    fn set_isolation_one_shot(
        &mut self,
        _one_shot: tidb_sessionctx::variable::session_state::TxnIsolationLevelOneShot,
    ) {
    }
    /// Syncs the current database and `collation_database` into the PoC after `USE` ran on the
    /// new stack.
    fn set_db_from_new(&mut self, _db: Option<String>, _collation_database: Option<String>) {}
    /// Syncs `resource_group_name` into the PoC after `SET RESOURCE GROUP` ran on the new stack.
    fn set_resource_group_from_new(&mut self, _name: String) {}
    /// Syncs `active_roles` into the PoC after `SET ROLE` ran on the new stack.
    fn set_active_roles_from_new(&mut self, _roles: Vec<tidb_parser::auth::RoleIdentity>) {}
    /// Writes the session variables a `SET` changed on the new stack into the PoC
    /// (`specs/D12.12-set` §3.3: the new session is the source of truth, the PoC only receives
    /// the values). Returns the variables the PoC cannot honour (the write failed, or the value
    /// is beyond the PoC); the router keeps later statements off the PoC while any is set.
    fn set_session_values_from_new(&mut self, _changed: &[(String, String)]) -> Vec<String> {
        Vec::new()
    }
    /// Tells the PoC whether an explicit or active `autocommit = 0` transaction is currently open
    /// on the new stack so PoC-delegated `SET` / `SHOW WARNINGS` statements enforce MySQL `1568`
    /// (`ER_CANT_CHANGE_TX_CHARACTERISTICS`) and preserve `OneShotState` while in-txn.
    fn set_new_in_txn(&mut self, _in_txn: bool) {}
    /// Appends an error warning (such as a parse error) to the PoC's current statement warning
    /// list without clearing prior warnings (`session.Parse`, `session.go:1591`).
    fn append_error_warning(&mut self, warn: tidb_base::contextutil::SQLWarn) {
        let _ = warn;
    }
    /// Marks `SHOW WARNINGS` / `SHOW ERRORS` active so wire `warning_count` returns `0`
    /// (`StmtCtx.InShowWarning`).
    fn set_show_warnings(&mut self) {}
}

/// The scope of `ADMIN FLUSH <scope> PLAN_CACHE` (`AdminStmt#28` of the grammar; still untyped
/// in `Stmt::Admin`), `None` for any other statement. The label is positional (a grammar
/// regeneration can renumber it); `crates/parser/tests/placeholder_labels.rs` pins it and the
/// `StatementScope` child read here.
// glue: untyped AdminStmt#28 alternative and its StatementScope child
fn admin_flush_plan_cache_scope(stmt: &ast::Stmt) -> Option<tidb_executor::simple::StatementScope> {
    use tidb_executor::simple::StatementScope;
    let ast::Stmt::Unported(node) = stmt else {
        return None;
    };
    if node.kind != "AdminStmt#28" {
        return None;
    }
    let scope = node
        .children
        .first()?
        .downcast_ref::<tidb_parser::gen_types::StatementScope>()?;
    Some(match scope.0.as_ref().map(|n| n.kind) {
        Some("StatementScope#1") => StatementScope::Global,
        Some("StatementScope#2") => StatementScope::Instance,
        // StatementScope#0 (no keyword) and #3 (SESSION): ast.StatementScopeSession
        _ => StatementScope::Session,
    })
}

/// Who owns a prepared statement (§4.7, the four combinations).
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Owner {
    /// Prepared on both sides: executes on the new stack, falls back once per `Blocked`.
    Both {
        new_id: u32,
        /// The column definitions sent at PREPARE (the new stack's).
        columns: Vec<ColumnDef>,
    },
    /// Only the PoC: always the PoC (the reason, a block if the new stack was `Blocked`).
    Poc(Reason),
    /// Only the new stack (the PoC cannot prepare it): nothing to fall back to.
    New { new_id: u32 },
}

/// Why the new stack did not answer a statement.
#[derive(Debug)]
enum NotRun {
    /// Blocked by a boundary stub of this block before any executor opened; the new session
    /// is restored (§4.6). Carries the original `Error` so fail-closed callers preserve exact
    /// block/feature attribution.
    Blocked(String, Error),
    /// The new session was not idle, so it was not tried (a router bug; the PoC runs it).
    NotIdle,
    /// `Blocked`, but the checkpoint could not be restored (a bug): the error for the client.
    Unrestorable(Error),
}

/// VS1 plan §4.3: a fallback only happens before any executor opened. `before` / `after` are
/// the new session's executed-statement counts around the attempt.
fn fallback_after_open(before: u64, after: u64) -> bool {
    after != before
}

/// Whether the PoC reads table data at a read timestamp for `stmt`: a `SELECT ... FROM` (the
/// PoC lowers no subqueries, so a `SELECT` without `FROM` reads no table) or a `BEGIN`, whose
/// transaction would read at its start timestamp. Under a stale-read state these are refused
/// ([`Router::stale_read_state`]); `SET`, `USE`, `SHOW WARNINGS` / `SHOW VARIABLES`, `KILL`,
/// `COMMIT`, `ROLLBACK` and table-free `SELECT`s return no table rows and still run.
fn reads_at_read_ts(stmt: &Statement) -> bool {
    match stmt {
        Statement::Select(sel) => sel.from.is_some(),
        Statement::Begin(_) => true,
        Statement::Use(_)
        | Statement::Set(_)
        | Statement::Commit
        | Statement::Rollback
        | Statement::ShowWarnings { .. }
        | Statement::Kill(_)
        | Statement::ShowVariables { .. } => false,
    }
}

/// The stale-read state of `vars` ([`Router::stale_read_state`]); also checked by the PoC's
/// own table reads on its session variables (`--new-stack=off` included).
pub(crate) fn stale_read_state_of(
    vars: &tidb_sessionctx::variable::session::SessionVars,
) -> Option<&'static str> {
    if vars.snapshot_ts != 0 {
        return Some("tidb_snapshot");
    }
    if vars.read_staleness != 0 {
        return Some("tidb_read_staleness");
    }
    if vars
        .state
        .txn_read_ts
        .as_ref()
        .is_some_and(|t| t.peak_txn_read_ts() != 0)
    {
        return Some("tx_read_ts");
    }
    if vars.in_restricted_sql {
        return None;
    }
    if vars.enable_external_ts_read {
        return Some("tidb_enable_external_ts_read");
    }
    if vars.state.txn_ctx.is_staleness {
        return Some("stale read transaction");
    }
    None
}

/// Error 1235 (`ErrNotSupportedYet`) for a table read under the stale-read state `state`
/// ([`Router::stale_read_state`]): never a fallback to the PoC, which ignores the stale
/// timestamp.
pub(crate) fn stale_read_unsupported(state: &str) -> Error {
    tidb_base::dbterror::plannererrors::ErrNotSupportedYet.gen_with_stack_by_args(vec![
        tidb_base::gofmt::Arg::from(format!("{state} (stale reads)")),
    ])
}

/// A statement for the new stack.
enum NewOp<'a> {
    /// `COM_QUERY` (buffered): the statement (handed over, D05.3 spec §9.2), its text, and its
    /// parse duration in nanoseconds (`SessionVars.duration_parse`).
    Query(ast::Stmt, &'a str, i64),
    /// `COM_QUERY` (streaming `tidb-server` path), paired with the full query raw bytes for spans
    /// and its parse duration in nanoseconds (`SessionVars.duration_parse`).
    QueryStreaming(tidb_server::driver::QueryStmt, &'a [u8], i64),
    /// `COM_STMT_EXECUTE` of the new session's statement (buffered).
    Execute(u32, &'a [Param], &'a RawParams),
    /// `COM_STMT_EXECUTE` of the new session's statement (streaming `tidb-server` path).
    ExecuteStreaming(u32, &'a [tidb_expression::param::BinaryParam]),
}

impl NewOp<'_> {
    fn parse_ns(&self) -> Option<i64> {
        match self {
            NewOp::Query(_, _, ns) | NewOp::QueryStreaming(_, _, ns) => Some(*ns),
            NewOp::Execute(..) | NewOp::ExecuteStreaming(..) => None,
        }
    }
}

/// Prepared-execution parameter source shared by buffered [`Router::execute`] and streaming
/// [`Router::try_execute_prepared_streaming`].
enum ExecParams<'a> {
    Poc(Vec<Param>, &'a RawParams),
    Binary(&'a [tidb_expression::param::BinaryParam]),
}

impl ExecParams<'_> {
    async fn run_poc(self, poc: &mut dyn PocEngine, stmt_id: u32) -> Result<Response, SqlError> {
        match self {
            ExecParams::Poc(params, _) => poc.execute(stmt_id, params).await,
            ExecParams::Binary(params) => poc.execute_binary_ref(stmt_id, params).await,
        }
    }
}

/// Unified outcome of [`Router::try_new_core`].
enum NewExecOutcome {
    Buffered(Response),
    Streaming(
        Option<tidb_server::resultset::ResultSet>,
        Option<newstack::ClearGuards>,
    ),
}

/// Internal unified outcome of [`Router::query_parsed_core`].
enum QueryCoreOutcome {
    Buffered(Result<Response, SqlError>),
    StreamingResultSet(
        tidb_server::resultset::ResultSet,
        Option<newstack::ClearGuards>,
    ),
    StreamingOk,
    StreamingError(Error),
    Poc(Result<Response, SqlError>),
}

/// The routing state of one session.
pub struct Router {
    mode: NewStackMode,
    new: Box<dyn NewStack>,
    owners: HashMap<u32, Owner>,
    /// Prepared statement ids whose lowered statement is a `SELECT` (used to set `ROW_COUNT()`
    /// `-1` vs `0` when the PoC executes or falls back to execute).
    select_stmts: HashSet<u32>,
    /// Prepared statement ids whose PoC lowering reads table data at a read timestamp
    /// ([`reads_at_read_ts`]): refused on the PoC under a stale-read state
    /// ([`Router::stale_read_state`]).
    ///
    /// Filled only on the PoC-prepare branch; the PoC's own `build_poc_read_options` backstop
    /// catches a path that misses it, but that backstop sees only the PoC session's variables.
    /// A stale-read state that exists only in the new session (restored by
    /// `SET SESSION_STATES`) is refused by the router-side check alone (`stale_read_state`
    /// reads the new session), so that check must stay in front of every PoC table read.
    poc_ts_reads: HashSet<u32>,
    /// Metric statement type recorded at `PREPARE` so `COM_STMT_EXECUTE` reports the actual
    /// statement kind (`Select`, `Begin`, `Commit`, `Rollback`, etc.) instead of `Select`.
    prepared_stmt_types: HashMap<u32, StmtType>,
    /// Unported function names that kept a PoC-owned prepared statement off the new stack at
    /// `PREPARE` (#983), so PoC 1235 refusals at `EXECUTE` attribute the refusal to the right
    /// function.
    unported_fn_stmts: HashMap<u32, precheck::UnportedFnInfo>,
    /// True after a PoC statement ran so the next new-stack statement seeds `ResetContextOfStmt`
    /// inputs from `last` before compiling/executing.
    poc_dirty: bool,
    /// The previous statement's state (§4.5): the PoC's copy, and what was last written.
    last: LastStmtInfo,
    /// Synced variables the new session rejected (step 0).
    diverged: BTreeSet<String>,
    /// Session variables a new-stack `SET` gave values the PoC cannot honour
    /// (`specs/D12.12-set` §3.3): while any is set, statements do not run on the PoC.
    poc_unfit: BTreeSet<String>,
    /// `SET x = DEFAULT` (or `SET CHARACTER SET`) issued while globals were not loaded yet,
    /// deferred until `ensure_globals()` loads `mysql.global_variables`.
    pending_defaults: BTreeMap<String, &'static str>,
    /// The new session's global variables were loaded from the cluster's
    /// `mysql.global_variables` (step 0 keeps the session's statements on the PoC until then:
    /// the fail-safe of D06.5 spec §8.3).
    globals_loaded: bool,
    /// Loading them failed (a SetSession hook rejected a value of the table): Go's load runs
    /// once per session, so the session stays on the PoC.
    globals_failed: bool,
    /// The input of the PoC's plan-cache decision while the global variables are not loaded:
    /// a session with the compiled defaults (made at the first such PREPARE).
    default_vars: Option<Box<tidb_sessionctx::variable::session::SessionVars>>,
    /// `COM_STMT_EXECUTE` of the current command asked for a cursor.
    cursor: bool,
    /// The raw parameter section of the current `COM_STMT_EXECUTE`.
    raw_params: RawParams,
    /// The statements closed (`COM_STMT_CLOSE`) in the current transaction, in order: Go
    /// keeps a closed statement executable until the transaction ends (`DropPreparedStmt` /
    /// `cleanRetryInfo`), so the router keeps its owner and closes the PoC's copy then.
    closed: Vec<u32>,
    /// A statement ran (on either engine) since the last transaction-end check.
    stmt_ended: bool,
    /// The router answered a statement itself ([`Router::fail`]) after the PoC's last one:
    /// the PoC's warning list (#512) is cleared at the end of the command, so a SHOW
    /// WARNINGS that goes to the PoC does not show an older statement's warnings.
    poc_warnings_stale: bool,
    /// The current `COM_STMT_PREPARE` failed in the parse of its text or the one-statement
    /// check ([`crate::parse_prepare_bytes`]), before Go's `ResetContextOfStmt`.
    prepare_text_failed: bool,
    /// The connection's id, for the route trace ([`trace`]).
    conn_id: u64,
    /// Shared D06.5 Part 2d L2/L4 node-level refusal admission gate.
    upgrade_guard: Option<Arc<tidb_domain::UpgradeGuard>>,
    /// `(last_stmt_node_counted, last_compile_duration_recorded)` captured from the new stack
    /// immediately after `try_new_core` executes, before any fallback checkpoint restore.
    last_new_stack_metrics: (bool, bool),
}

/// A new-stack error as the client sees it: the code, SQLSTATE and message Go's
/// `clientConn.writeError` (pkg/server/conn.go:1580) puts in the ERR packet, while preserving the
/// original `tidb_base::Error` so `command dispatched failed` emits `[component:code]` and stacks.
/// A TiDB error goes through `terror.ToSQLError`: its MySQL code if its class registered the code,
/// else `ErrUnknown` (1105), with its message; any other error is `ErrUnknown` with its text. The
/// SQLSTATE follows from the code (`mysql.NewErrf`, Go's `MySQLState` table), so a coprocessor
/// error TiKV returns (`ClassTiKV.Synthesize`, distsql's select result) such as 1690 gets
/// `22003`. A boundary stub's error ([`tidb_base::blocked::blocked`]) is tidb-rs's own: it
/// keeps its 1235 (Go has no such error; its class is not in Go's registry).
// glue: the error-to-packet-fields step of clientConn.writeError (the function itself is the server block's part 2, D03.1, with the connection loop)
pub(crate) fn sql_error(e: &Error) -> SqlError {
    if blocked_by(e).is_some() {
        return SqlError::new(
            tidb_base::mysql::ErrNotSupportedYet,
            String::from_utf8_lossy(&e.get_msg()).into_owned(),
        )
        .with_source_err(e.clone());
    }
    let m = if e.is_normalized() && e.rfc_code().starts_with("mysql:") {
        let code = u16::try_from(e.code()).unwrap_or(tidb_base::mysql::ErrUnknown);
        tidb_base::mysql::new_errf(
            code,
            "%s",
            &[],
            vec![tidb_base::gofmt::Arg::go_string(e.get_msg())],
        )
    } else if e.is_normalized() {
        tidb_base::terror::to_sql_error(e)
    } else {
        tidb_base::mysql::new_errf(
            tidb_base::mysql::ErrUnknown,
            "%s",
            &[],
            vec![tidb_base::gofmt::Arg::go_string(e.error())],
        )
    };
    let err = SqlError::new(m.code, String::from_utf8_lossy(&m.message).into_owned())
        .with_source_err(e.clone());
    debug_assert_eq!(err.state, m.state, "the SQLSTATE of code {}", m.code);
    err
}

/// Emit Go `session.go:1590` `WARN` `"parse SQL failed"` (preserving raw `\n`, applying
/// `redact::string`) and attach a `[parser:1064]` (or semantic parse error code) `source_err` on
/// `SqlError` for `command dispatched failed`.
pub(crate) fn log_and_wrap_parse_error(
    conn_id: u64,
    session_alias: &str,
    redact_mode: &str,
    sql: &str,
    err: SqlError,
) -> SqlError {
    let src = err
        .source_err
        .clone()
        .unwrap_or_else(|| parse_error_warn(&err));
    let sql_log = tidb_base::redact::string(redact_mode, sql);
    tidb_base::log_warn!(
        "parse SQL failed",
        "conn" => conn_id,
        "session_alias" => session_alias,
        "error" => &src,
        "SQL" => &sql_log,
    );
    err.with_source_err(src)
}

/// Builds the `tidb_base::Error` recorded in `StmtCtx.AppendError` for a SQL parse failure.
pub(crate) fn parse_error_warn(err: &SqlError) -> Error {
    if let Some(src) = &err.source_err {
        return src.clone();
    }
    let code = if err.code != 0 {
        err.code
    } else {
        tidb_base::errno::ErrParse
    };
    let class = if code == tidb_base::errno::ErrUnknownCollation {
        tidb_base::terror::ClassDDL
    } else {
        tidb_base::terror::ClassParser
    };
    // `err.message` is already formatted by the parser; use "%s" instead of ErrParse's
    // "%s %s" template so we do not append an extra trailing space.
    class
        .new_std(code)
        .fast_gen("%s", tidb_base::go_args![&err.message])
}

/// The 1235 error of a statement only the new stack can run when it cannot (§4.7, row 3).
fn nothing_to_fall_back(why: &str) -> SqlError {
    SqlError::new(
        1235,
        format!(
            "This version of TiDB doesn't yet support 'this prepared statement on the PoC, \
             and the new stack cannot run it now ({why})'"
        ),
    )
}

/// The `engine` label of a statement that ran nowhere (1235 in `strict` mode, or a
/// new-only prepared statement the new stack cannot run now).
const NOWHERE: &str = "none";

/// §4.7: a fallback's result set must carry exactly the column definitions sent at PREPARE.
fn check_columns(prepared: &[ColumnDef], resp: &Response) -> Result<(), SqlError> {
    let Response::ResultSet(rs) = resp else {
        return Ok(());
    };
    if rs.columns.len() != prepared.len() {
        return Err(SqlError::unknown(format!(
            "VS1 column metadata mismatch: {} columns prepared, {} returned by the PoC",
            prepared.len(),
            rs.columns.len()
        )));
    }
    for (i, (p, e)) in prepared.iter().zip(&rs.columns).enumerate() {
        if p != e {
            return Err(SqlError::unknown(format!(
                "VS1 column metadata mismatch: column {i}: prepared {p:?}, PoC {e:?}"
            )));
        }
    }
    Ok(())
}

/// A SetSession hook rejected a value of `mysql.global_variables` while a new session loaded
/// it: logged once per process for each error, with the variables whose value is rejected
/// (found by setting each value of the session map on a session with the compiled
/// defaults), so that an operator sees why sessions stay on the PoC.
// glue: the router's log of a failed loadCommonGlobalVariablesIfNeeded (D06.5 spec §8.3)
fn log_rejected_globals(session: &tidb_session::Session, err: &Error) {
    static LOGGED: std::sync::LazyLock<parking_lot::Mutex<BTreeSet<String>>> =
        std::sync::LazyLock::new(Default::default);
    let key = err.to_string();
    {
        let mut logged = LOGGED.lock();
        if logged.len() >= 64 || !logged.insert(key) {
            return;
        }
    }
    let mut rejected = Vec::new();
    if let Some(Ok(cache)) = session.vars().global_vars_accessor.session_cache()
        && let Ok(mut probe) = crate::plan_cache::compiled_defaults_vars()
    {
        let mut names: Vec<_> = cache.into_iter().collect();
        names.sort();
        for (name, value) in names {
            if let Err(e) = probe.set_system_var_with_relaxed_validation(&name, &value)
                && !tidb_sessionctx::variable::error::ErrUnknownSystemVar.equal(&e)
            {
                rejected.push(name);
            }
        }
    }
    let rejected = rejected.join(",");
    tidb_base::log_warn!(
        "VS1 router: a value of mysql.global_variables is rejected by its hook, sessions stay on the PoC (logged once)",
        "variables" => rejected.as_str(),
        "error" => err,
    );
}

impl Router {
    /// A router for a session whose PoC state is `poc` (the handshake's charset).
    pub fn new(mode: NewStackMode, new: Box<dyn NewStack>, poc: &PocValues) -> Router {
        let mut r = Router {
            mode,
            new,
            owners: HashMap::new(),
            select_stmts: HashSet::new(),
            poc_ts_reads: HashSet::new(),
            prepared_stmt_types: HashMap::new(),
            unported_fn_stmts: HashMap::new(),
            poc_dirty: false,
            last: LastStmtInfo::default(),
            diverged: BTreeSet::new(),
            poc_unfit: BTreeSet::new(),
            pending_defaults: BTreeMap::new(),
            globals_loaded: false,
            globals_failed: false,
            default_vars: None,
            cursor: false,
            raw_params: RawParams::default(),
            closed: Vec::new(),
            stmt_ended: false,
            poc_warnings_stale: false,
            prepare_text_failed: false,
            conn_id: 0,
            upgrade_guard: None,
            last_new_stack_metrics: (false, false),
        };
        r.ensure_globals();
        let names = [tidb_sql::ir::SetAssignment::Names {
            charset: None,
            collation: None,
        }];
        let globals_loaded = r.globals_loaded;
        let vars = r.new.session_mut().vars_mut();
        sync::sync_set(
            vars,
            &mut r.diverged,
            &mut r.pending_defaults,
            globals_loaded,
            &names,
            poc,
        );
        sync::sync_db(vars, poc);
        r
    }

    /// Go's session loads the global values of its variables at its first statement
    /// (`loadCommonGlobalVariablesIfNeeded`); the router loads them when the session opens
    /// and, while the loader's sysvar cache is not built yet, retries at the start of each
    /// command until it is (Go's load would block on `rebuildSysVarCacheIfNeeded`; D06.5
    /// spec §8.3). Until then step 0 keeps the session's statements on the PoC. Go's load
    /// skips the variables already set: the synced ones are set before or after it and win
    /// the same way. Once loaded, step 0 compares `tidb_txn_mode` with the value the session
    /// has then (the cluster's global value; the router syncs no `tidb_txn_mode`). If a
    /// SetSession hook rejects a value of the table, the session's variables are not the
    /// cluster's, so the session stays on the PoC for its lifetime (Go's load does not run
    /// twice either).
    // glue: when the router runs loadCommonGlobalVariablesIfNeeded (D06.5 spec §8.3)
    fn ensure_globals(&mut self) {
        if self.globals_loaded || self.globals_failed || !self.new.globals_ready() {
            return;
        }
        match self
            .new
            .session_mut()
            .load_common_global_variables_if_needed()
        {
            Ok(()) => {
                self.globals_loaded = true;
                let pending = std::mem::take(&mut self.pending_defaults);
                let vars = self.new.session_mut().vars_mut();
                for (target, source) in pending {
                    match vars.get_global_system_var(source) {
                        Ok(v) => sync::set(vars, &mut self.diverged, &target, &v),
                        Err(_) => {
                            self.diverged.insert(target);
                        }
                    }
                }
            }
            Err(e) => {
                self.globals_failed = true;
                log_rejected_globals(self.new.session(), &e);
            }
        }
    }

    /// The connection's id (the route trace and new-stack SessionVars record under it).
    pub fn set_connection_id(&mut self, id: u64) {
        self.conn_id = id;
        self.new.session_mut().vars_mut().connection_id = id;
    }

    /// Installs the shared D06.5 Part 2d [`tidb_domain::UpgradeGuard`] for statement admission.
    pub fn set_upgrade_guard(&mut self, guard: Option<Arc<tidb_domain::UpgradeGuard>>) {
        self.upgrade_guard = guard;
    }

    /// Checks whether the node is currently refusing admission due to L2/L4 incompatible metadata.
    fn check_admission(&self) -> Result<(), Error> {
        if let Some(guard) = &self.upgrade_guard {
            guard.check_admission()?;
        }
        Ok(())
    }

    /// A routing decision: `tidbrs_route_total{engine, reason}` and the route trace.
    fn note(&self, engine: &'static str, reason: &str) {
        tidb_metrics::route(engine, reason);
        trace::record(self.conn_id, engine, reason);
    }

    /// The mode.
    pub fn mode(&self) -> NewStackMode {
        self.mode
    }

    /// The previous statement's state as last recorded (§4.5).
    pub fn last_stmt(&self) -> &LastStmtInfo {
        &self.last
    }

    /// The last `COM_STMT_PREPARE` failed in the parse of its text or the one-statement check,
    /// before Go's `ResetContextOfStmt` (`pkg/executor/prepared.go:118-126`).
    pub fn prepare_text_failed(&self) -> bool {
        self.prepare_text_failed
    }

    /// The new stack.
    pub fn new_stack(&self) -> &dyn NewStack {
        &*self.new
    }

    /// Mutable access to the new stack (for connection control / command state sync).
    pub fn new_stack_mut(&mut self) -> &mut dyn NewStack {
        &mut *self.new
    }

    /// The new session's stale-read state, if any: Go reads tables at an older timestamp
    /// (`tidb_snapshot`, `tidb_read_staleness`, `tx_read_ts`, `tidb_enable_external_ts_read`
    /// from the session or inherited from the global value, or a stale-read transaction), and
    /// the PoC, which reads at the latest timestamp, must never answer such a read (#1226).
    /// Restricted (internal) SQL ignores the external ts read, as in Go's
    /// `validateStatementReadOnlyInStaleness` (`pkg/session/session.go:2240`).
    pub fn stale_read_state(&self) -> Option<&'static str> {
        stale_read_state_of(self.new.session().vars())
    }

    /// The 1235 for a statement that would read tables on the PoC under a stale-read state:
    /// stale reads are not ported (D05.4, stale read transactions), and the PoC would return
    /// the latest rows instead of the rows at the stale timestamp. `None` when the session has
    /// no stale-read state.
    fn stale_read_refusal(&self) -> Option<SqlError> {
        let state = self.stale_read_state()?;
        Some(sql_error(&stale_read_unsupported(state)))
    }

    /// Whether `stmt` is a stale read by its own `AS OF TIMESTAMP` (D05.4 stale read spec §4
    /// SR3): a table name with `AS OF` on which `Preprocess` reaches the stale read
    /// processor's `OnSelectTable`, or an `EXECUTE` of a statement whose `PREPARE` left a
    /// `SnapshotTSEvaluator`. Such a statement never falls back to the PoC, which reads at
    /// the latest timestamp (it refuses `AS OF` itself, `tidb_sql::ir`): a boundary stub of
    /// the new stack is returned as its 1235.
    // glue: router fallback guard for statement-level stale reads (D05.4 stale read spec §4 SR3)
    fn stale_read_as_of(&self, stmt: &ast::Stmt) -> bool {
        use tidb_planner::core::preprocess::{StaleReadCallSites, stale_read_call_sites};
        match stale_read_call_sites(self.new.session().vars(), stmt) {
            StaleReadCallSites::SelectTables(tables) => tables.iter().any(|t| t.as_of.is_some()),
            StaleReadCallSites::ExecutePrepared(prepared) => {
                prepared.lock().snapshot_ts_evaluator.is_some()
            }
        }
    }

    /// Step 0: the session condition that keeps statements on the PoC, if any.
    pub fn session_condition(&self, poc: &dyn PocEngine) -> Option<&'static str> {
        let vars = self.new.session().vars();
        if !self.globals_loaded {
            return Some("global variables not loaded");
        }
        if poc.in_txn() {
            return Some("explicit transaction");
        }
        // Shadow read (`COM_SHADOW_EXEC`) executes single read-only queries against a pinned
        // external `read_ts` and must never enter or run inside a multi-statement transaction
        // (either an active new-stack txn or `autocommit=0`).
        if self.new.session().external_read_config().is_some() {
            if vars.in_txn() {
                return Some("explicit transaction");
            }
            if !vars.is_autocommit() {
                return Some("autocommit=0");
            }
        }
        if !self.diverged.is_empty() {
            return Some("variable unknown to the new session");
        }
        if self.cursor {
            return Some("cursor");
        }
        None
    }

    /// Parser options for the active session (`sql_mode`, parser config, and `GetParseParams()`).
    fn parse_options(&self) -> tidb_parser::ParseOptions {
        self.new.session().vars().parse_options(true)
    }

    /// Step 0 for a PREPARE: the new session's global variables are loaded (the other session
    /// conditions do not apply to a PREPARE, §4.7: both sides prepare it).
    fn globals_check(&self) -> Result<(), Reason> {
        if self.globals_loaded {
            Ok(())
        } else {
            Err(Reason::Session("global variables not loaded"))
        }
    }

    /// Step 0: the new stack may plan with its InfoSchema. The new stack gets it from the
    /// ported `Domain` (`refresh_info_schema()`); a session without a domain (no schema sync)
    /// has none, and its planner returns `Blocked`, so the check passes. Otherwise initial
    /// schema sync must have completed and the ported domain must still be admissible
    /// ([`Reason::SchemaLease`]), and both the session's snapshot and the domain must hold an
    /// initialized schema version (`> 0`, [`Reason::SchemaVersion`]). A concurrent DDL advancing
    /// `Domain` from `N` to `N+1` between `refresh_info_schema()` and `schema_check()` does NOT
    /// divert the statement to the legacy PoC (which would trigger a full-catalog `SchemaCache`
    /// scan): matching Go v8.5.8, the statement stays on its statement-start `InfoSchema` `N` and
    /// MDL re-checks live `Domain` schema when locking tables (#1612).
    fn schema_check(&self, poc: &dyn PocEngine) -> Result<(), Reason> {
        let Some(v) = self.new.info_schema_version() else {
            return Ok(());
        };
        match poc.admissible_schema_version() {
            None => Err(Reason::SchemaLease),
            Some(pv) if v <= 0 || pv <= 0 => Err(Reason::SchemaVersion),
            Some(_) => Ok(()),
        }
    }

    /// Steps 1–2 (test helper returning just [`Reason`]).
    #[cfg(test)]
    fn candidate(stmt: &ast::Stmt, allow_params: bool, current_db: &str) -> Result<(), Reason> {
        Self::candidate_with_detail(stmt, allow_params, current_db).map_err(|r| r.reason)
    }

    /// Steps 1–2, preserving the unported function name when `Reason::Ast("function not ported")`
    /// rejected the statement (#983).
    fn candidate_with_detail(
        stmt: &ast::Stmt,
        allow_params: bool,
        _current_db: &str,
    ) -> Result<(), precheck::Reject> {
        if let Some(q) = precheck::query_of(stmt, allow_params) {
            return precheck::ast_precheck(q, allow_params);
        }
        match stmt {
            ast::Stmt::Begin(_) => Ok(()),
            ast::Stmt::Commit(_) => Ok(()),
            ast::Stmt::Rollback(r) => {
                if !r.savepoint_name.is_empty() {
                    Err(precheck::Reject::reason(Reason::Ast("SAVEPOINT")))
                } else {
                    Ok(())
                }
            }
            ast::Stmt::Use(_) => Ok(()),
            ast::Stmt::SetResourceGroup(_) => Ok(()),
            ast::Stmt::DropQueryWatch(_) => Ok(()),
            ast::Stmt::SetRole(_) => Ok(()),
            ast::Stmt::Set(set) => precheck::set_precheck(set, allow_params),
            ast::Stmt::Prepare(prep) => precheck::prepare_precheck(prep),
            ast::Stmt::Execute(exec) => precheck::execute_precheck(exec),
            ast::Stmt::Deallocate(_) => Ok(()),
            ast::Stmt::CreateIndex(c) if c.is_hypo() && !allow_params => Ok(()),
            ast::Stmt::DropIndex(d) if d.is_hypo && !allow_params => Ok(()),
            ast::Stmt::Show(show) => precheck::show_precheck(show, allow_params),
            ast::Stmt::Admin(admin) => precheck::admin_precheck(admin, allow_params),
            ast::Stmt::Do(do_stmt) => precheck::do_precheck(do_stmt, allow_params),
            ast::Stmt::ExplainFor(_) if !allow_params => Ok(()),
            ast::Stmt::CreateBinding(_)
            | ast::Stmt::DropBinding(_)
            | ast::Stmt::SetBinding(_)
            | ast::Stmt::Kill(_)
                if !allow_params =>
            {
                Ok(())
            }
            ast::Stmt::Explain(explain) => match &explain.stmt {
                ast::Stmt::Show(show) => precheck::show_precheck(show, allow_params),
                _ => Err(precheck::Reject::reason(Reason::Kind)),
            },
            ast::Stmt::Trace(trace) if !allow_params => match &trace.stmt {
                ast::Stmt::Set(set) => precheck::set_precheck(set, false),
                _ => Err(precheck::Reject::reason(Reason::Kind)),
            },
            stmt if allow_params
                && tidb_planner::core::plan_cache_utils::is_prepare_only_dml(stmt) =>
            {
                Ok(())
            }
            _ => Err(precheck::Reject::reason(Reason::Kind)),
        }
    }

    /// Metric statement type for an AST statement routed to the new stack.
    fn ast_stmt_type(stmt: &ast::Stmt) -> StmtType {
        match stmt {
            ast::Stmt::Select(_) | ast::Stmt::SetOpr(_) => StmtType::Select,
            ast::Stmt::Begin(_) => StmtType::Begin,
            ast::Stmt::Commit(_) => StmtType::Commit,
            ast::Stmt::Rollback(_) => StmtType::Rollback,
            ast::Stmt::Use(_) => StmtType::Use,
            ast::Stmt::Set(_) => StmtType::Set,
            ast::Stmt::Show(_) => StmtType::Show,
            _ => StmtType::General,
        }
    }

    /// Whether `stmt` is `SHOW WARNINGS` or `SHOW ERRORS`.
    fn is_show_warnings_stmt(stmt: &ast::Stmt) -> bool {
        matches!(
            stmt,
            ast::Stmt::Show(s)
                if s.unported.is_none()
                    && !s.full
                    && !s.extended
                    && matches!(s.tp, ast::ShowStmtType::Warnings | ast::ShowStmtType::Errors)
        )
    }

    /// Returns 1792 (`ErrCantExecuteInReadOnlyTransaction`) when `stmt` writes or takes locks
    /// inside an active new-stack transaction or with `autocommit = 0` (N11 D8 / VS2-09).
    fn new_stack_txn_write_error(&self, poc: &dyn PocEngine, stmt: &ast::Stmt) -> Option<SqlError> {
        if poc.in_txn() {
            return None;
        }
        let vars = self.new.session().vars();
        if (vars.in_txn() || !vars.is_autocommit())
            && tidb_session::session::is_read_only_txn_write_or_lock(stmt, vars)
        {
            return Some(crate::read_only_txn_error());
        }
        None
    }

    /// Error 1235 (`ErrNotSupportedYet`) returned when a statement cannot execute on the new
    /// stack inside an active new-stack transaction (silent fallback to PoC is forbidden).
    fn unsupported_in_new_txn_err(detail: &str) -> Error {
        tidb_base::dbterror::plannererrors::ErrNotSupportedYet.gen_with_stack_by_args(vec![
            tidb_base::gofmt::Arg::from(format!(
                "{detail} inside an active read-only transaction on the new stack"
            )),
        ])
    }

    /// Returns `true` for plain `COMMIT` / `ROLLBACK` (no savepoint) that terminate an active
    /// transaction on the new stack.
    fn is_new_txn_end_stmt(stmt: &ast::Stmt) -> bool {
        matches!(stmt, ast::Stmt::Commit(_))
            || matches!(stmt, ast::Stmt::Rollback(r) if r.savepoint_name.is_empty())
    }

    /// Whether a PoC 1235 error already names an unported Go v8.5.8 built-in function
    /// (`function X` where `X` is in Go's `funcs` map but absent from `PORTED_FUNCTION_CLASSES`),
    /// in which case the PoC message is already accurate and must not be overwritten.
    fn poc_err_already_names_unported_fn(msg: &str) -> bool {
        let Some(name) = msg
            .strip_prefix("This version of TiDB doesn't yet support 'function ")
            .and_then(|s| s.strip_suffix('\''))
        else {
            return false;
        };
        let lower = name.to_ascii_lowercase();
        !lower.is_empty()
            && tidb_expression::builtin_registry::lookup(&lower).is_some()
            && tidb_expression::builtin_registry::function_class(&lower).is_none()
    }

    /// When the AST precheck kept a statement off the new stack because of an unported function
    /// and the PoC refused it with a PoC-originated 1235 (`source_err.is_none()`) that does not
    /// already name an unported function, attribute the refusal to the unported function chosen
    /// for PoC reporting instead of an outer ported function or a PoC lowering gap (#983).
    fn attribute_unported_fn_err(
        e: SqlError,
        unported_fn: Option<&precheck::UnportedFnInfo>,
    ) -> SqlError {
        if e.code == tidb_base::mysql::ErrNotSupportedYet
            && e.source_err.is_none()
            && !Self::poc_err_already_names_unported_fn(&e.message)
            && let Some(name) = unported_fn.and_then(|info| info.for_poc.as_deref())
        {
            SqlError::not_supported(format!("function {name}"))
        } else {
            e
        }
    }

    /// Detail string passed to [`Self::unsupported_in_new_txn_err`]: names the first unported
    /// function when one triggered the precheck rejection, otherwise falls back to `reason.label()`.
    fn in_new_txn_detail<'a>(
        reason: &'a Reason,
        unported_fn: Option<&precheck::UnportedFnInfo>,
    ) -> std::borrow::Cow<'a, str> {
        match unported_fn {
            Some(info) => std::borrow::Cow::Owned(format!("function {}", info.first)),
            None => std::borrow::Cow::Borrowed(reason.label()),
        }
    }

    /// Steps 0–2 for a statement.
    pub fn route(&self, stmt: &ast::Stmt, poc: &dyn PocEngine, allow_params: bool) -> Route {
        self.route_with_detail(stmt, poc, allow_params).0
    }

    /// Steps 0–2 for a statement, also returning the unported function info when the AST precheck
    /// rejected the statement on an unported function (#983).
    fn route_with_detail(
        &self,
        stmt: &ast::Stmt,
        poc: &dyn PocEngine,
        allow_params: bool,
    ) -> (Route, Option<precheck::UnportedFnInfo>) {
        // Always allow COMMIT and plain ROLLBACK to terminate an active new-stack transaction
        // even if the schema lease was lost or a session condition (e.g. `self.diverged` or
        // `tidb_snapshot`) appeared mid-txn, so MDL and `StartTsGuard` can always be released.
        if self.new.session().vars().in_txn()
            && self.new.session().external_read_config().is_none()
            && Self::is_new_txn_end_stmt(stmt)
        {
            return (Route::New, None);
        }
        if let Some(c) = self.session_condition(poc) {
            return (Route::Poc(Reason::Session(c)), None);
        }
        if let Err(reason) = self.schema_check(poc) {
            return (Route::Poc(reason), None);
        }
        let current_db = self.new.session().vars().current_db.as_str();
        match Self::candidate_with_detail(stmt, allow_params, current_db) {
            Ok(()) => {
                if let ast::Stmt::Execute(exec) = stmt
                    && let Ok(prep_stmt) = tidb_planner::core::plan_cache_utils::get_prepared_stmt(
                        exec,
                        self.new.session().vars(),
                    )
                    && let Err(reject) =
                        precheck::check_prepared_inner_stmt(&prep_stmt.lock().prepared_ast.stmt)
                {
                    return (Route::Poc(reject.reason), reject.unported_fn);
                }
                (Route::New, None)
            }
            Err(reject) => (Route::Poc(reject.reason), reject.unported_fn),
        }
    }

    /// Mirrors `current_db` and `collation_database` from the new stack back into the PoC after
    /// `USE` succeeds on the new stack so fallback queries and `COM_FIELD_LIST` stay in sync.
    fn sync_new_db_to_poc(&self, poc: &mut dyn PocEngine) {
        let vars = self.new.session().vars();
        let db = (!vars.current_db.is_empty()).then(|| vars.current_db.clone());
        let (val, ok) = vars.get_system_var(tidb_sessionctx::variable::names::CollationDatabase);
        let collation_db = ok.then_some(val).filter(|s| !s.is_empty());
        poc.set_db_from_new(db, collation_db);
    }

    /// Whether `op` runs a `SET RESOURCE GROUP` statement on the new stack (direct or prepared `EXECUTE`).
    fn op_runs_set_resource_group(&self, op: &NewOp<'_>) -> bool {
        let vars = self.new.session().vars();
        let prepared_is_set_rg =
            |ps: Arc<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>| {
                matches!(
                    ps.lock().prepared_ast.stmt.as_ref(),
                    ast::Stmt::SetResourceGroup(_)
                )
            };
        let stmt_runs_set_rg = |stmt: &ast::Stmt| match stmt {
            ast::Stmt::SetResourceGroup(_) => true,
            ast::Stmt::Execute(exec) => {
                tidb_planner::core::plan_cache_utils::get_prepared_stmt(exec, vars)
                    .is_ok_and(prepared_is_set_rg)
            }
            _ => false,
        };
        match op {
            NewOp::Query(stmt, ..) => stmt_runs_set_rg(stmt),
            NewOp::QueryStreaming(q, ..) => stmt_runs_set_rg(&q.node),
            NewOp::Execute(id, ..) | NewOp::ExecuteStreaming(id, ..) => vars
                .get_prepared_stmt_by_id(*id)
                .ok()
                .and_then(|ps| {
                    ps.downcast::<parking_lot::Mutex<
                        tidb_planner::core::plan_cache_utils::PlanCacheStmt,
                    >>()
                    .ok()
                })
                .is_some_and(prepared_is_set_rg),
        }
    }

    /// Whether `op` runs a `SET ROLE` statement on the new stack (direct or prepared `EXECUTE`).
    fn op_runs_set_role(&self, op: &NewOp<'_>) -> bool {
        let vars = self.new.session().vars();
        let prepared_is_set_role =
            |ps: Arc<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>| {
                matches!(ps.lock().prepared_ast.stmt.as_ref(), ast::Stmt::SetRole(_))
            };
        let stmt_runs_set_role = |stmt: &ast::Stmt| match stmt {
            ast::Stmt::SetRole(_) => true,
            ast::Stmt::Execute(exec) => {
                tidb_planner::core::plan_cache_utils::get_prepared_stmt(exec, vars)
                    .is_ok_and(prepared_is_set_role)
            }
            _ => false,
        };
        match op {
            NewOp::Query(stmt, ..) => stmt_runs_set_role(stmt),
            NewOp::QueryStreaming(q, ..) => stmt_runs_set_role(&q.node),
            NewOp::Execute(id, ..) | NewOp::ExecuteStreaming(id, ..) => vars
                .get_prepared_stmt_by_id(*id)
                .ok()
                .and_then(|ps| {
                    ps.downcast::<parking_lot::Mutex<
                        tidb_planner::core::plan_cache_utils::PlanCacheStmt,
                    >>()
                    .ok()
                })
                .is_some_and(prepared_is_set_role),
        }
    }

    /// Whether `op` runs a `SET` statement on the new stack: a `SET` query, or a text `EXECUTE`
    /// / `COM_STMT_EXECUTE` of a prepared `SET` (`specs/D12.12-set` §3.3).
    // glue: router back-sync of system-variable SET (the PoC side of the new-stack SET)
    fn op_runs_set(&self, op: &NewOp<'_>) -> bool {
        let vars = self.new.session().vars();
        let prepared_is_set =
            |ps: Arc<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>| {
                matches!(ps.lock().prepared_ast.stmt.as_ref(), ast::Stmt::Set(_))
            };
        let stmt_runs_set = |stmt: &ast::Stmt| match stmt {
            ast::Stmt::Set(_) => true,
            ast::Stmt::Execute(exec) => {
                tidb_planner::core::plan_cache_utils::get_prepared_stmt(exec, vars)
                    .is_ok_and(prepared_is_set)
            }
            _ => false,
        };
        match op {
            NewOp::Query(stmt, ..) => stmt_runs_set(stmt),
            NewOp::QueryStreaming(q, ..) => stmt_runs_set(&q.node),
            NewOp::Execute(id, ..) | NewOp::ExecuteStreaming(id, ..) => vars
                .get_prepared_stmt_by_id(*id)
                .ok()
                .and_then(|ps| {
                    ps.downcast::<parking_lot::Mutex<
                        tidb_planner::core::plan_cache_utils::PlanCacheStmt,
                    >>()
                    .ok()
                })
                .is_some_and(prepared_is_set),
        }
    }

    /// The new session's stored values (`SessionVars.systems`, which every `SetSystemVar`
    /// writes, hooks included) of every session variable the PoC reads (`SYNCED_SYSVARS` and
    /// the noop variables, which include the PoC's charset / collation / results charset): the
    /// snapshot a new-stack `SET` is compared against (`specs/D12.12-set` §3.3). Stored values,
    /// not getters: a getter such as `timestamp`'s reads the clock.
    // glue: router back-sync of system-variable SET (the PoC side of the new-stack SET)
    fn poc_visible_values(&self) -> BTreeMap<&'static str, String> {
        let vars = self.new.session().vars();
        sync::poc_visible_sysvars()
            .iter()
            .filter_map(|&name| match vars.get_system_var(name) {
                (v, true) => Some((name, v)),
                (_, false) => None,
            })
            .collect()
    }

    /// After a `SET` ran on the new stack (successfully or not: Go keeps the assignments before
    /// a failing one), writes every PoC-visible variable whose value changed into the PoC, and
    /// records the ones the PoC cannot honour (`specs/D12.12-set` §3.3).
    // glue: router back-sync of system-variable SET (the PoC side of the new-stack SET)
    fn sync_set_back(
        &mut self,
        poc: &mut dyn PocEngine,
        before: Option<BTreeMap<&'static str, String>>,
    ) {
        let Some(before) = before else {
            return;
        };
        let changed: Vec<(String, String)> = self
            .poc_visible_values()
            .into_iter()
            .filter(|(name, v)| before.get(name) != Some(v))
            .map(|(name, v)| (name.to_owned(), v))
            .collect();
        if changed.is_empty() {
            return;
        }
        let unfit = poc.set_session_values_from_new(&changed);
        for (name, _) in &changed {
            self.poc_unfit.remove(name);
        }
        self.poc_unfit.extend(unfit);
    }

    /// The error of a statement that would run on the PoC while the new session holds a value
    /// the PoC cannot honour (`specs/D12.12-set` §3.3 & §3.4, `specs/D06.5-domain` §8.4): never
    /// run it there silently.
    ///
    /// Skipped before global variables load (step 0, §3.3 item 5). Checks both:
    /// 1. `self.poc_unfit` (SET1: synced variables whose value the PoC rejected), and
    /// 2. `sync::unsynced_non_default_sysvar` (SET2: any unsynced, non-noop session variable
    ///    whose current value differs from its compile-time default, covering session `SET`,
    ///    non-default cluster global values, `COM_RESET_CONNECTION`, and `SET x = DEFAULT`).
    ///
    /// Returns a plain `1235` error (same shape as `nothing_to_fall_back`, without any
    /// `blocked-by:D06.5` tag) because this refusal is a frozen legacy-PoC limitation.
    // glue: router guard of PoC execution after a new-stack SET or non-default unsynced sysvar
    fn poc_unfit_error(&self, poc: &dyn PocEngine) -> Option<SqlError> {
        if !self.globals_loaded {
            return None;
        }
        let name = self.poc_unfit.first().map(String::as_str).or_else(|| {
            sync::unsynced_non_default_sysvar(
                self.new.session().vars(),
                poc.values().collation_database.as_deref(),
            )
        })?;
        Some(SqlError::new(
            1235,
            format!(
                "This version of TiDB doesn't yet support 'this statement on the PoC while the session variable '{name}' has a value the PoC cannot honour'"
            ),
        ))
    }

    /// The new stack finished a statement: record its state and copy it to the PoC side.
    pub(crate) fn finish_new(&mut self, poc: &mut dyn PocEngine) {
        self.new.sync_ts_guards();
        let vars = self.new.session().vars();
        self.last = LastStmtInfo::from_new(vars);
        poc.set_isolation_one_shot(vars.state.txn_isolation_level_one_shot.clone());
        self.poc_dirty = false;
        self.stmt_ended = true;
    }

    /// Finalizes router state after a streaming new-stack result set finishes or closes.
    pub(crate) fn finish_streaming_new(&mut self, poc: &mut dyn PocEngine) {
        self.finish_new(poc);
        self.flush_poc_warnings(poc);
        self.end_of_command(poc);
    }

    /// Synchronizes actual PoC warning/error counts after the server driver appends a failed
    /// statement's error warning to `PocState::warnings` (#628), preserving count parity when
    /// warnings preceded the error.
    pub(crate) fn sync_poc_error_counts(&mut self, warning_count: i64, error_count: u16) {
        self.last.warning_count = warning_count;
        self.last.error_count = error_count;
        self.last.apply_to(self.new.session_mut().vars_mut());
        self.poc_dirty = true;
    }

    /// Clears previous-statement warnings and counts before `COM_STMT_FETCH` handle lookup
    /// (`pkg/server/conn_stmt.go:509-514`).
    pub(crate) fn clear_warnings_for_stmt_fetch(&mut self) {
        let vars = self.new.session_mut().vars_mut();
        vars.start_time = tidb_base::gostd::time::now();
        vars.stmt_ctx().set_warnings(Vec::new());
        vars.sys_error_count = 0;
        vars.sys_warning_count = 0;
        self.last.warning_count = 0;
        self.last.error_count = 0;
    }

    /// Records a SQL parse error matching Go `session.Parse` (`session.go:1583-1592`):
    /// logs `WARN "parse SQL failed"`, appends the error warning to whichever engine owns
    /// the previous statement context, and updates `LastStmtInfo` without calling
    /// `ResetContextOfStmt`. Every error the parser returns comes here, whatever its code
    /// (1064, 1115, 1273, 1300, 1367, ...); the callers send non-parser rejections (empty
    /// query 1065, several statements 1235) through [`Self::fail`] instead.
    pub(crate) fn handle_parse_error(
        &mut self,
        poc: &mut dyn PocEngine,
        sql: &str,
        e: SqlError,
    ) -> SqlError {
        let restricted = self.new.session().vars().in_restricted_sql;
        let wrapped = if !restricted {
            let vars = self.new.session().vars();
            log_and_wrap_parse_error(
                self.conn_id,
                &vars.session_alias,
                &vars.enable_redact_log,
                sql,
                e,
            )
        } else {
            e
        };
        if !restricted {
            let err_warn = parse_error_warn(&wrapped);
            match self.last.engine {
                Engine::New => {
                    self.new
                        .session_mut()
                        .vars_mut()
                        .stmt_ctx()
                        .append_error(err_warn);
                }
                Engine::Poc => {
                    poc.append_error_warning(tidb_base::contextutil::SQLWarn {
                        level: tidb_base::contextutil::WarnLevelError.into(),
                        err: err_warn,
                    });
                    self.poc_dirty = true;
                }
            }
        }
        self.last = LastStmtInfo::from_parse_error(&self.last, !restricted);
        self.last.apply_to(self.new.session_mut().vars_mut());
        wrapped
    }

    /// Executes `stmt` via the VS1 router on the streaming `tidb-server` path:
    /// shares the exact same routing, checkpoint, fallback, and `ADMIN FLUSH PLAN_CACHE` logic
    /// as [`Router::query`] via [`Self::query_parsed_core`].
    ///
    /// `span_sql` carries the full string passed to `tidb_parser::parse` (`None` when
    /// `stmt.raw_sql` itself is the full input) so AST `Span`s index valid offsets on
    /// multi-statements and whitespace-trimmed statements.
    pub(crate) async fn try_query_streaming(
        &mut self,
        poc: &mut dyn PocEngine,
        stmt: tidb_server::driver::QueryStmt,
        span_bytes: Option<&[u8]>,
        parse: Duration,
        new_parse: Duration,
    ) -> StreamingOutcome {
        self.new.refresh_info_schema();
        self.ensure_globals();
        self.cursor = false;
        poc.begin_command();
        if let Err(err) = self.check_admission() {
            let _ = self.fail(poc, sql_error(&err));
            self.flush_poc_warnings(poc);
            self.end_of_command(poc);
            return StreamingOutcome::Error(err);
        }
        let sql = stmt.raw_sql;
        let orig_bytes = if stmt.orig_bytes.is_empty() {
            sql.as_bytes().to_vec()
        } else {
            stmt.orig_bytes
        };
        let client_enc = stmt.client_enc;
        let span_slice = span_bytes.unwrap_or(&orig_bytes);
        match self
            .query_parsed_core(
                poc,
                *stmt.node,
                &sql,
                &orig_bytes,
                span_slice,
                client_enc,
                parse,
                new_parse,
                true,
            )
            .await
        {
            QueryCoreOutcome::StreamingResultSet(rs, guards) => {
                // `finish_streaming_new` runs when the caller finishes or closes `rs`.
                StreamingOutcome::ResultSet(rs, guards)
            }
            QueryCoreOutcome::StreamingOk => {
                self.flush_poc_warnings(poc);
                self.end_of_command(poc);
                StreamingOutcome::Ok
            }
            QueryCoreOutcome::StreamingError(err) => {
                self.flush_poc_warnings(poc);
                self.end_of_command(poc);
                StreamingOutcome::Error(err)
            }
            QueryCoreOutcome::Poc(res) | QueryCoreOutcome::Buffered(res) => {
                self.flush_poc_warnings(poc);
                self.end_of_command(poc);
                StreamingOutcome::Poc(res)
            }
        }
    }

    /// Single shared routing & execution core for both buffered [`Router::query`] and streaming
    /// [`Router::try_query_streaming`]. Callers invoke `poc.begin_command()` once before parsing
    /// (buffered) or before dispatch (streaming) so parse timing is never reset.
    #[allow(clippy::too_many_arguments)]
    async fn query_parsed_core(
        &mut self,
        poc: &mut dyn PocEngine,
        stmt: ast::Stmt,
        sql: &str,
        orig_bytes: &[u8],
        span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
        parse: Duration,
        new_parse: Duration,
        streaming: bool,
    ) -> QueryCoreOutcome {
        self.cursor = false;
        // Mirror Go's `ResetContextOfStmt` (`pkg/executor/select.go:934-940`): every statement
        // that gets past parsing restores any `SET_VAR(...)` hint overrides recorded by the
        // previous new-stack statement before routing, early-error returns, `SHOW WARNINGS`,
        // or PoC execution. New-stack statements then enter `reset_context_of_stmt` with
        // `set_var_hint_restore` already drained (so the restore never runs twice and
        // `old.num_error_warnings()` still includes the restore warnings).
        self.flush_set_var_hint_restore().await;
        if let Some(scope) = admin_flush_plan_cache_scope(&stmt) {
            // The plan cache lives in the new stack (the plan-cache exception A3, decision 8):
            // the new session runs the statement in every mode (the prototype has no plan
            // cache and fences ADMIN statements).
            poc.start_statement(StmtType::General, parse);
            self.note(Engine::New.label(), "ok");
            let r = self
                .new
                .session_mut()
                .admin_flush_plan_cache(&stmt, sql, scope);
            if let Err(ref e) = r {
                self.new.session().vars().stmt_ctx().append_error(e.clone());
            } else if !poc.in_txn() && !self.new.session().vars().in_txn() {
                self.new
                    .session_mut()
                    .vars_mut()
                    .set_txn_isolation_level_one_shot_state_for_next_txn();
            }
            self.finish_new(poc);
            return if streaming {
                match r {
                    Ok(()) => QueryCoreOutcome::StreamingOk,
                    Err(e) => QueryCoreOutcome::StreamingError(e),
                }
            } else {
                QueryCoreOutcome::Buffered(match r {
                    Ok(()) => Ok(Response::Ok(OkInfo {
                        warnings: u16::try_from(self.last.warning_count).unwrap_or(u16::MAX),
                        ..OkInfo::default()
                    })),
                    // Go's `writeError`: an `errors.New` error is ErrUnknown (1105).
                    Err(e) => Err(sql_error(&e)),
                })
            };
        }

        // Stale-read write/locking check runs before N11 D8's 1792 so staleness transactions,
        // `tx_read_ts`, and `tidb_enable_external_ts_read` return Go's verbatim 1105 error
        // (`staleread-spec.md` §2.3 / §7.2 Decision 1A).
        if let Err(err) = tidb_session::session::validate_statement_read_only_in_staleness(
            self.new.session().vars(),
            &stmt,
        ) {
            let sqle = sql_error(&err);
            let _ = self.fail(poc, sqle.clone());
            return if streaming {
                QueryCoreOutcome::StreamingError(err)
            } else {
                QueryCoreOutcome::Buffered(Err(sqle))
            };
        }

        if let Some(e) = self.new_stack_txn_write_error(poc, &stmt) {
            let _ = self.fail(poc, e.clone());
            return if streaming {
                QueryCoreOutcome::StreamingError(tidb_sessiontxn::isolation::err_read_only_txn())
            } else {
                QueryCoreOutcome::Buffered(Err(e))
            };
        }

        let opts = self.parse_options();
        let new_parse_ns = i64::try_from(new_parse.as_nanos()).unwrap_or(i64::MAX);
        let external_shadow = self.new.session().external_read_config().is_some();
        let mut started = false;
        let in_new_txn = self.new.session().vars().in_txn();
        let (route, unported_fn) = self.route_with_detail(&stmt, poc, false);
        let (poc_stmt, poc_span_bytes, poc_unported_fn) = match route {
            Route::Poc(reason @ Reason::Ast("tidb_current_ts with subquery"))
                if external_shadow =>
            {
                // Fail closed under COM_SHADOW_EXEC too: lazy read-TS retry on the new stack
                // would expose a non-zero `@@tidb_current_ts` to expressions planned before the
                // first KV subquery.
                self.note(NOWHERE, reason.label());
                let err = tidb_server::shadow::shadow_unsupported_error(reason.label());
                let sqle = sql_error(&err);
                let _ = self.fail(poc, sqle.clone());
                return if streaming {
                    QueryCoreOutcome::StreamingError(err)
                } else {
                    QueryCoreOutcome::Buffered(Err(sqle))
                };
            }
            Route::New | Route::Poc(Reason::Kind | Reason::Ast(_)) if external_shadow => {
                // Under COM_SHADOW_EXEC, never route or fall back to the frozen PoC engine:
                // run strictly on the new stack so ExternalReadConfig is always enforced.
                let stmt_type = Self::ast_stmt_type(&stmt);
                poc.start_new_stack_statement(stmt_type, parse);
                let op = if streaming {
                    NewOp::QueryStreaming(
                        tidb_server::driver::QueryStmt {
                            node: Box::new(stmt),
                            raw_sql: sql.to_owned(),
                            orig_bytes: orig_bytes.to_vec(),
                            client_enc,
                        },
                        span_bytes,
                        new_parse_ns,
                    )
                } else {
                    NewOp::Query(stmt, sql, new_parse_ns)
                };
                match self
                    .try_new_core(poc, op, false, stmt_type == StmtType::Use, None)
                    .await
                {
                    Ok(Ok(NewExecOutcome::Buffered(resp))) => {
                        return QueryCoreOutcome::Buffered(Ok(resp));
                    }
                    Ok(Ok(NewExecOutcome::Streaming(Some(rs), guards))) => {
                        return QueryCoreOutcome::StreamingResultSet(rs, guards);
                    }
                    Ok(Ok(NewExecOutcome::Streaming(None, _))) => {
                        return QueryCoreOutcome::StreamingOk;
                    }
                    Ok(Err(e)) | Err(NotRun::Unrestorable(e)) => {
                        return if streaming {
                            QueryCoreOutcome::StreamingError(e)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sql_error(&e)))
                        };
                    }
                    Err(NotRun::Blocked(block, _)) => {
                        let err = tidb_server::shadow::shadow_unsupported_error(&format!(
                            "blocked-by:{block}"
                        ));
                        let sqle = sql_error(&err);
                        let _ = self.fail(poc, sqle.clone());
                        return if streaming {
                            QueryCoreOutcome::StreamingError(err)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sqle))
                        };
                    }
                    Err(NotRun::NotIdle) => {
                        let err = tidb_server::shadow::shadow_unsupported_error(
                            "new-stack session is not idle",
                        );
                        let sqle = sql_error(&err);
                        let _ = self.fail(poc, sqle.clone());
                        return if streaming {
                            QueryCoreOutcome::StreamingError(err)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sqle))
                        };
                    }
                }
            }
            Route::Poc(reason) if external_shadow => {
                // Step-0 session / schema conditions cannot safely run on PoC under an external
                // read_ts (PoC ignores read_ts). Fail closed with 1235 unsupported.
                self.note(NOWHERE, reason.label());
                let msg = match &reason {
                    Reason::Blocked(block) => format!("blocked-by:{block}"),
                    _ => reason.label().to_owned(),
                };
                let err = tidb_server::shadow::shadow_unsupported_error(&msg);
                let sqle = sql_error(&err);
                let _ = self.fail(poc, sqle.clone());
                return if streaming {
                    QueryCoreOutcome::StreamingError(err)
                } else {
                    QueryCoreOutcome::Buffered(Err(sqle))
                };
            }
            Route::New => {
                let stmt_type = Self::ast_stmt_type(&stmt);
                // Statement-level or session-level stale reads never fall back to the PoC,
                // which ignores stale/snapshot timestamps and would silently read latest data
                // (`staleread-spec.md` §4 SR3-SR6, §6 #5).
                let fallback = self.mode != NewStackMode::Strict
                    && !in_new_txn
                    && self.stale_read_state().is_none()
                    && !self.stale_read_as_of(&stmt);
                // D06.5 §8.4.3: if the session holds a PoC-unfit sysvar value, fail closed on a
                // real new-stack `Blocked(<owner>, <what>)` error instead of falling back to PoC
                // or masking it with `poc_unfit_error`. Only evaluated when `fallback` is enabled
                // so `strict` mode pays zero scan overhead.
                let poc_unfit_for_stmt = fallback
                    && !matches!(stmt, ast::Stmt::Set(_))
                    && !Self::is_show_warnings_stmt(&stmt)
                    && self.poc_unfit_error(poc).is_some();
                let op = if streaming {
                    NewOp::QueryStreaming(
                        tidb_server::driver::QueryStmt {
                            node: Box::new(stmt),
                            raw_sql: sql.to_owned(),
                            orig_bytes: orig_bytes.to_vec(),
                            client_enc,
                        },
                        span_bytes,
                        new_parse_ns,
                    )
                } else {
                    NewOp::Query(stmt, sql, new_parse_ns)
                };
                match self
                    .try_new_core(
                        poc,
                        op,
                        fallback && !poc_unfit_for_stmt,
                        stmt_type == StmtType::Use,
                        Some((stmt_type, parse)),
                    )
                    .await
                {
                    Ok(Ok(NewExecOutcome::Buffered(resp))) => {
                        return QueryCoreOutcome::Buffered(Ok(resp));
                    }
                    Ok(Ok(NewExecOutcome::Streaming(Some(rs), guards))) => {
                        return QueryCoreOutcome::StreamingResultSet(rs, guards);
                    }
                    Ok(Ok(NewExecOutcome::Streaming(None, _))) => {
                        return QueryCoreOutcome::StreamingOk;
                    }
                    Ok(Err(e)) => {
                        return if streaming {
                            QueryCoreOutcome::StreamingError(e)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sql_error(&e)))
                        };
                    }
                    Err(NotRun::Unrestorable(e)) => {
                        poc.start_new_stack_statement(stmt_type, parse);
                        return if streaming {
                            QueryCoreOutcome::StreamingError(e)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sql_error(&e)))
                        };
                    }
                    Err(NotRun::NotIdle) => {
                        if in_new_txn {
                            poc.start_new_stack_statement(stmt_type, parse);
                            let err = Self::unsupported_in_new_txn_err("session not ready");
                            let sqle = sql_error(&err);
                            let _ = self.fail(poc, sqle.clone());
                            return if streaming {
                                QueryCoreOutcome::StreamingError(err)
                            } else {
                                QueryCoreOutcome::Buffered(Err(sqle))
                            };
                        }
                    }
                    Err(NotRun::Blocked(block, orig_err)) => {
                        if poc_unfit_for_stmt {
                            poc.start_new_stack_statement(stmt_type, parse);
                            let sqle = sql_error(&orig_err);
                            let _ = self.fail(poc, sqle.clone());
                            return if streaming {
                                QueryCoreOutcome::StreamingError(orig_err)
                            } else {
                                QueryCoreOutcome::Buffered(Err(sqle))
                            };
                        }
                        if !fallback {
                            poc.start_new_stack_statement(stmt_type, parse);
                            let err = tidb_base::blocked::blocked(
                                &block,
                                "this statement on the new stack",
                            );
                            let sqle = sql_error(&err);
                            let _ = self.fail(poc, sqle.clone());
                            return if streaming {
                                QueryCoreOutcome::StreamingError(err)
                            } else {
                                QueryCoreOutcome::Buffered(Err(sqle))
                            };
                        }
                    }
                }
                let (stmt_counted, compile_recorded) = self.last_new_stack_metrics;
                poc.start_fallback_statement(stmt_type, parse, stmt_counted, compile_recorded);
                started = true;
                // The new stack took the statement (its `Compile` writes to it, D05.3 spec
                // §9.2): the PoC lowers a new parse of the same raw bytes. Only statements
                // that fall back are parsed twice, and the new AST's spans index into `orig_bytes`.
                match tidb_sql::ir::parse_one_with_bytes(orig_bytes, &opts) {
                    Ok(reparsed) => (reparsed, orig_bytes, None),
                    Err(pe) => return QueryCoreOutcome::Poc(Err(pe)),
                }
            }
            Route::Poc(reason) => {
                if let Reason::Blocked(ref block) = reason
                    && (self.mode == NewStackMode::Strict
                        || in_new_txn
                        || self.stale_read_state().is_some()
                        || (!matches!(stmt, ast::Stmt::Set(_))
                            && !Self::is_show_warnings_stmt(&stmt)
                            && self.poc_unfit_error(poc).is_some()))
                {
                    poc.start_new_stack_statement(Self::ast_stmt_type(&stmt), parse);
                    self.note(NOWHERE, block);
                    let err = tidb_base::blocked::blocked(block, "this statement on the new stack");
                    let sqle = sql_error(&err);
                    let _ = self.fail(poc, sqle.clone());
                    return if streaming {
                        QueryCoreOutcome::StreamingError(err)
                    } else {
                        QueryCoreOutcome::Buffered(Err(sqle))
                    };
                }
                if in_new_txn
                    && !matches!(stmt, ast::Stmt::Set(_))
                    && !Self::is_show_warnings_stmt(&stmt)
                {
                    self.note(NOWHERE, reason.label());
                    let detail = Self::in_new_txn_detail(&reason, unported_fn.as_ref());
                    let err = Self::unsupported_in_new_txn_err(&detail);
                    let sqle = sql_error(&err);
                    let _ = self.fail(poc, sqle.clone());
                    return if streaming {
                        QueryCoreOutcome::StreamingError(err)
                    } else {
                        QueryCoreOutcome::Buffered(Err(sqle))
                    };
                }
                self.note(Engine::Poc.label(), reason.label());
                (stmt, span_bytes, unported_fn)
            }
        };

        let res = self
            .run_poc_stmt(
                poc,
                &poc_stmt,
                poc_span_bytes,
                client_enc,
                parse,
                started,
                poc_unported_fn.as_ref(),
            )
            .await;
        QueryCoreOutcome::Poc(res)
    }

    /// Runs a routed/fallback statement on the PoC engine and synchronizes `SET`/`USE`/warnings
    /// back into the single embedded new-stack session.
    #[allow(clippy::too_many_arguments)]
    async fn run_poc_stmt(
        &mut self,
        poc: &mut dyn PocEngine,
        stmt: &ast::Stmt,
        span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
        parse: Duration,
        started: bool,
        unported_fn: Option<&precheck::UnportedFnInfo>,
    ) -> Result<Response, SqlError> {
        // A write in the PoC's read-only transaction (D05.4 spec §6.2): the statements of a
        // transaction stay on the PoC (step 0), so this is the only place it is checked.
        if let Some(e) = poc.txn_write_error(stmt) {
            return self.fail(poc, e);
        }
        let lowered = match tidb_sql::ir::lower_statement_bytes(stmt, span_bytes, client_enc) {
            Ok(l) => l,
            Err(e) => return self.fail(poc, Self::attribute_unported_fn_err(e, unported_fn)),
        };
        if !started {
            poc.start_statement(crate::stmt_type(&lowered.stmt), parse);
        }
        // The PoC reads at the latest timestamp: under a stale-read state a table read there
        // would silently return the wrong rows, so it is refused (never a fallback).
        if reads_at_read_ts(&lowered.stmt)
            && let Some(e) = self.stale_read_refusal()
        {
            return self.fail(poc, e);
        }
        // Go labels every statement's context before it runs (`ExecStmt.Exec`,
        // `pkg/executor/adapter.go:624-626`: `StmtCtx.StmtType = GetStmtLabel(stmt)`), and
        // `clientConn.addMetrics` labels the command's `sql_type` with it. The new session's
        // context still has the previous new-stack statement's label (the handshake's `USE`
        // before a driver's `SET NAMES`), so the PoC's statement labels it. Every statement the
        // PoC lowers has a label: an `Unported` one fails to lower above.
        if let Some(label) = ast::get_stmt_label(stmt) {
            self.new
                .session()
                .vars()
                .stmt_ctx()
                .set_stmt_type(label.to_owned());
        }
        if lowered.param_count > 0 {
            return self.fail(poc, crate::param_in_query());
        }
        // §4.5: SHOW WARNINGS / SHOW ERRORS go to the engine that ran the previous
        // statement. Go's SHOW WARNINGS keeps the previous statement's warnings (its
        // `ResetContextOfStmt` copies them), while resetting `ROW_COUNT()` to `0`,
        // `FOUND_ROWS()` to the warning rows, and per-statement plan/query flags
        // (`@@last_plan_from_cache`, `@@last_plan_from_binding`, `@@last_sql_use_alloc`,
        // `@@tidb_last_query_info`) because SHOW WARNINGS itself did not use a cached plan
        // or binding (#965).
        if let Statement::ShowWarnings { errors } = &lowered.stmt
            && self.last.engine == Engine::New
        {
            poc.set_show_warnings();
            let mut rs = self.new_stack_warnings(*errors);
            let results_cs = poc.values().results_charset;
            for c in &mut rs.columns {
                tidb_sql::types::apply_result_charset(c, results_cs.as_deref());
            }
            self.last.affected_rows = 0;
            self.last.found_rows = rs.rows.len() as u64;
            self.last.plan_from_cache = false;
            self.last.plan_from_binding = false;
            self.last.use_chunk_alloc = false;
            let vars = self.new.session_mut().vars_mut();
            // Match Go's `PrepareTxnCtx` + `ExecStmt.recordLastQueryInfo`
            // (`crates/executor/src/adapter.rs:1161`): `ShowStmt` does not activate a new
            // transaction, so outside an active transaction (`!vars.in_txn()`) `start_ts` and
            // `for_update_ts` are `0` (while `txn_scope` is preserved); inside a transaction they
            // reflect the active transaction.
            let in_txn = vars.in_txn();
            self.last.query_info = tidb_sessionctx::sessionstates::QueryInfo {
                txn_scope: vars.check_and_get_txn_scope(),
                start_ts: if in_txn {
                    vars.state.txn_ctx.start_ts
                } else {
                    0
                },
                for_update_ts: if in_txn {
                    vars.state.txn_ctx.get_for_update_ts()
                } else {
                    0
                },
                ru_consumption: 0.0,
                err_msg: String::new(),
            };
            self.last.apply_to(vars);
            vars.found_in_plan_cache = false;
            vars.found_in_binding = false;
            let sc = vars.stmt_ctx_mut();
            sc.in_select_stmt = false;
            sc.in_update_stmt = false;
            sc.in_delete_stmt = false;
            sc.in_insert_stmt = false;
            sc.in_set_session_states_stmt = false;
            sc.clear_use_chunk_alloc();
            return Ok(Response::ResultSet(rs));
        }
        // A new-stack `SET` left a value the PoC cannot honour (`specs/D12.12-set` §3.3): the
        // statement must not run on the PoC with a stale setting. `SET` itself (the way back to
        // a usable session) and `SHOW WARNINGS` / `SHOW ERRORS` still run.
        if !matches!(
            lowered.stmt,
            Statement::Set(_) | Statement::ShowWarnings { .. }
        ) && let Some(e) = self.poc_unfit_error(poc)
        {
            return self.fail(poc, e);
        }
        let was_in_new_txn = self.new.session().vars().in_txn();
        poc.set_prev_stmt(&self.last);
        poc.set_new_in_txn(was_in_new_txn);
        let result = poc
            .run(&lowered)
            .await
            .map_err(|e| Self::attribute_unported_fn_err(e, unported_fn));
        poc.set_new_in_txn(false);
        let globals_loaded = self.globals_loaded;
        let vars = self.new.session_mut().vars_mut();
        match &lowered.stmt {
            // A failing SET keeps the assignments before the failing one (Go's
            // `SetExecutor.Next`), so the new session gets those too.
            Statement::Set(assignments) => {
                let applied = if result.is_ok() {
                    assignments.len()
                } else {
                    poc.set_applied().min(assignments.len())
                };
                sync::sync_set(
                    vars,
                    &mut self.diverged,
                    &mut self.pending_defaults,
                    globals_loaded,
                    &assignments[..applied],
                    &poc.values(),
                );
                // The PoC accepted these values itself: they are no longer beyond it.
                for name in sync::poc_written_sysvars(&assignments[..applied]) {
                    self.poc_unfit.remove(name);
                }
            }
            Statement::Use(_) if result.is_ok() => sync::sync_db(vars, &poc.values()),
            _ => {}
        }
        // If `SET autocommit = 1` turned autocommit from OFF to ON while a new-stack
        // transaction was active, `ss_autocommit` cleared `in_txn`; finish the new-stack
        // transaction now (commit on OK, rollback on error) and release its `StartTsGuard`.
        if was_in_new_txn && !self.new.session().vars().in_txn() {
            if result.is_ok() {
                let _ = self.new.session_mut().core_mut().commit_txn().await;
            } else {
                self.new.session_mut().core_mut().rollback_txn();
            }
            self.new.sync_ts_guards();
        }
        if matches!(lowered.stmt, Statement::ShowWarnings { .. }) {
            self.record_poc_stmt(LastStmtInfo::from_poc_show_warnings(&self.last, &result));
            if let Some(one_shot) = poc.isolation_one_shot() {
                self.new
                    .session_mut()
                    .vars_mut()
                    .state
                    .txn_isolation_level_one_shot = one_shot;
            }
        } else {
            let is_select = matches!(lowered.stmt, Statement::Select(_));
            self.finish_poc(poc, &result, is_select);
        }
        result
    }

    /// After a command: if a statement ran and no transaction is open on either side, the
    /// transaction (an explicit one, or the autocommit statement itself) has ended, and the
    /// statements closed in it are removed now (§4.7): the PoC's copies are closed, the new
    /// session removes its own (`cleanRetryInfo`; a no-op when the new stack ran the
    /// statement and has already done it), and the router forgets the owners.
    fn end_of_command(&mut self, poc: &mut dyn PocEngine) {
        if !std::mem::take(&mut self.stmt_ended) || self.closed.is_empty() {
            return;
        }
        if poc.in_txn() || self.new.session().in_txn() {
            return;
        }
        self.new.txn_ended_elsewhere();
        for stmt_id in std::mem::take(&mut self.closed) {
            self.select_stmts.remove(&stmt_id);
            self.poc_ts_reads.remove(&stmt_id);
            self.prepared_stmt_types.remove(&stmt_id);
            self.unported_fn_stmts.remove(&stmt_id);
            match self.owners.remove(&stmt_id) {
                Some(Owner::Both { .. }) | Some(Owner::Poc(_)) => poc.close(stmt_id),
                Some(Owner::New { .. }) | None => {}
            }
        }
    }

    /// The PoC finished a statement with `result`: record its state and copy it into the new
    /// session.
    fn finish_poc(
        &mut self,
        poc: &dyn PocEngine,
        result: &Result<Response, SqlError>,
        is_select: bool,
    ) {
        self.record_poc_stmt(LastStmtInfo::from_poc_stmt(&self.last, result, is_select));
        if let Some(one_shot) = poc.isolation_one_shot() {
            self.new
                .session_mut()
                .vars_mut()
                .state
                .txn_isolation_level_one_shot = one_shot;
        }
    }

    /// Records `info` from the PoC and mirrors it into the new session's `SessionVars`.
    fn record_poc_stmt(&mut self, info: LastStmtInfo) {
        self.last = info;
        self.last.apply_to(self.new.session_mut().vars_mut());
        self.poc_dirty = true;
        self.stmt_ended = true;
    }

    /// Runs `op` on the new stack with a checkpoint outside an active new-stack transaction
    /// (shared by buffered and streaming paths). Inside an active new-stack transaction
    /// (`vars.in_txn() == true`), no VS1 checkpoint is taken and `Blocked` never restores or
    /// falls back to the PoC.
    async fn try_new_core(
        &mut self,
        poc: &mut dyn PocEngine,
        op: NewOp<'_>,
        fallback: bool,
        is_use_op: bool,
        stmt_start: Option<(StmtType, Duration)>,
    ) -> Result<Result<NewExecOutcome, Error>, NotRun> {
        // A result dropped before it was closed is finished first: the checkpoint must not
        // undo that finish (spec §2.3).
        self.last_new_stack_metrics = (false, false);
        self.new.session_mut().finish_unfinished_stmt().await;
        {
            let vars = self.new.session_mut().vars_mut();
            vars.last_stmt_node_counted = false;
            vars.last_compile_duration_recorded = false;
        }
        let in_new_txn = self.new.session().vars().in_txn();
        let not_ready = if in_new_txn {
            self.new.session().has_running_stmt()
        } else {
            !self.new.session().is_idle()
        };
        if not_ready {
            tidb_base::log_error!(
                "VS1 router bug: the new session is not idle at the start of a statement; the PoC runs it",
            );
            let label = Reason::NotIdle.label();
            if fallback {
                self.note(Engine::Poc.label(), label);
            } else {
                self.note(NOWHERE, label);
            }
            return Err(NotRun::NotIdle);
        }
        // Only take the PoC fallback checkpoint when fallback to PoC is possible (`#685` / I1)
        // and not inside an active new-stack transaction (`VS2-09`).
        // In `--new-stack=strict`, `external_shadow`, and `Owner::New`, a `blocked-by` boundary
        // returns 1235 directly and never replays on PoC, so taking a full session snapshot on
        // every statement is pure overhead; `abort_unopened_attempt` cleans up if blocked outside
        // a transaction, while `in_new_txn` keeps the active transaction intact.
        let cp = (fallback && !in_new_txn).then(|| self.new.session().checkpoint());
        // A `SET` on the new stack: snapshot the PoC-visible session variables so every value
        // it changes is written back to the PoC afterwards (`specs/D12.12-set` §3.3).
        let mut set_before = self.op_runs_set(&op).then(|| self.poc_visible_values());
        let is_set_rg_op = self.op_runs_set_resource_group(&op);
        let is_set_role_op = self.op_runs_set_role(&op);
        // Always snapshot `UserVars` when no full `StmtCheckpoint` is taken (`in_new_txn` or
        // `!fallback` strict mode) so a `Blocked` exit never leaks partial `@var` types/values.
        let user_vars_cp = cp
            .is_none()
            .then(|| self.new.session().vars().state.user_vars.deep_copy());
        if self.poc_dirty {
            let poc_warnings = poc.warnings();
            self.last
                .apply_reset_inputs(self.new.session_mut().vars_mut(), poc_warnings);
        }
        if let Some(parse_ns) = op.parse_ns() {
            self.new.session_mut().vars_mut().duration_parse = parse_ns;
        }
        let executed = self.new.executed_stmts();
        let needs_fallback_after_open_append = !matches!(op, NewOp::QueryStreaming(..));
        let r = match op {
            NewOp::Query(stmt, sql, _) => self
                .new
                .execute(stmt, sql)
                .await
                .map(NewExecOutcome::Buffered),
            NewOp::QueryStreaming(stmt, span_bytes, _) => {
                let guards = self.new.clear_guards();
                match self
                    .new
                    .execute_streaming_with_source_bytes(stmt, span_bytes)
                    .await
                {
                    Ok(rs) => {
                        if rs.is_none() {
                            self.new.sync_ts_guards();
                        }
                        Ok(NewExecOutcome::Streaming(rs, guards))
                    }
                    Err(e) => {
                        self.new.sync_ts_guards();
                        drop(guards);
                        Err(e)
                    }
                }
            }
            NewOp::Execute(id, params, raw) => self
                .new
                .execute_prepared(id, params, raw)
                .await
                .map(NewExecOutcome::Buffered),
            NewOp::ExecuteStreaming(id, args) => {
                let guards = self.new.clear_guards();
                match self.new.execute_prepared_streaming(id, args.to_vec()).await {
                    Ok(rs) => {
                        if rs.is_none() {
                            self.new.sync_ts_guards();
                        }
                        Ok(NewExecOutcome::Streaming(rs, guards))
                    }
                    Err(e) => {
                        self.new.sync_ts_guards();
                        drop(guards);
                        Err(e)
                    }
                }
            }
        };
        self.last_new_stack_metrics = {
            let vars = self.new.session().vars();
            (
                vars.last_stmt_node_counted,
                vars.last_compile_duration_recorded,
            )
        };
        match r {
            Ok(NewExecOutcome::Buffered(resp)) => {
                drop(cp);
                if let Some((stmt_type, parse)) = stmt_start {
                    poc.start_new_stack_statement(stmt_type, parse);
                }
                if is_use_op {
                    self.sync_new_db_to_poc(poc);
                }
                if is_set_rg_op {
                    poc.set_resource_group_from_new(
                        self.new.session().vars().resource_group_name.clone(),
                    );
                }
                if is_set_role_op {
                    poc.set_active_roles_from_new(self.new.session().vars().active_roles.clone());
                }
                self.sync_set_back(poc, set_before.take());
                self.finish_new(poc);
                self.note(Engine::New.label(), "ok");
                Ok(Ok(NewExecOutcome::Buffered(resp)))
            }
            Ok(NewExecOutcome::Streaming(Some(rs), guards)) => {
                drop(cp);
                if let Some((stmt_type, parse)) = stmt_start {
                    poc.start_new_stack_statement(stmt_type, parse);
                }
                self.note(Engine::New.label(), "ok");
                Ok(Ok(NewExecOutcome::Streaming(Some(rs), guards)))
            }
            Ok(NewExecOutcome::Streaming(None, guards)) => {
                drop(cp);
                if let Some((stmt_type, parse)) = stmt_start {
                    poc.start_new_stack_statement(stmt_type, parse);
                }
                if is_use_op {
                    self.sync_new_db_to_poc(poc);
                }
                if is_set_rg_op {
                    poc.set_resource_group_from_new(
                        self.new.session().vars().resource_group_name.clone(),
                    );
                }
                if is_set_role_op {
                    poc.set_active_roles_from_new(self.new.session().vars().active_roles.clone());
                }
                self.sync_set_back(poc, set_before.take());
                self.finish_new(poc);
                drop(guards);
                self.note(Engine::New.label(), "ok");
                Ok(Ok(NewExecOutcome::Streaming(None, None)))
            }
            Err(e) => match blocked_by(&e) {
                Some(block) if in_new_txn => {
                    // Active new-stack explicit/autocommit=0 transaction: NEVER fall back to PoC
                    // and NEVER call StmtCheckpoint::restore or abort_unopened_attempt (which
                    // would destroy the active transaction). Detach statement trackers, preserve
                    // 1235 in SHOW WARNINGS (#691), and return 1235 directly with the txn intact.
                    if let Some((stmt_type, parse)) = stmt_start {
                        poc.start_new_stack_statement(stmt_type, parse);
                    }
                    let vars = self.new.session_mut().vars_mut();
                    if let Some(uv) = user_vars_cp {
                        vars.state.user_vars.copy_from(&uv);
                    }
                    vars.duration_parse = 0;
                    vars.stmt_ctx().detach_mem_disk_tracker();
                    vars.stmt_ctx().append_error(e.clone());
                    self.new.sync_ts_guards();
                    self.note(NOWHERE, block);
                    self.sync_set_back(poc, set_before.take());
                    self.finish_new(poc);
                    Ok(Err(e))
                }
                Some(block) if fallback_after_open(executed, self.new.executed_stmts()) => {
                    // Plan §4.3: a fallback only before an executor opened; after that the
                    // statement may have read data and changed the session, and running it
                    // again on the PoC is not allowed. A boundary stub there is a bug of the
                    // new stack: the client gets its 1235 (constitution article 5), the
                    // statement ends on the new stack.
                    if let Some((stmt_type, parse)) = stmt_start {
                        poc.start_new_stack_statement(stmt_type, parse);
                    }
                    tidb_base::log_error!(
                        "VS1 router bug: blocked after the new stack's executors opened",
                        "block" => block,
                    );
                    self.note(Engine::New.label(), "bug_blocked_after_open");
                    if let Some(cp) = cp {
                        cp.restore_user_vars(self.new.session().vars());
                    } else if let Some(uv) = user_vars_cp {
                        self.new.session().vars().state.user_vars.copy_from(&uv);
                    }
                    if needs_fallback_after_open_append {
                        self.new.session().vars().stmt_ctx().append_error(e.clone());
                    }
                    self.sync_set_back(poc, set_before.take());
                    self.finish_new(poc);
                    Ok(Err(e))
                }
                Some(block) => {
                    debug_assert!(
                        !tidb_memory::sqlkiller::is_runtime_kill_or_oom_error(&e),
                        "kill/OOM/runaway errors must never carry a blocked-by tag"
                    );
                    let block = block.to_owned();
                    if let Some(cp) = cp {
                        if let Err(e) = self.new.session_mut().restore(cp) {
                            // Checked idle above: a bug of the checkpoint.
                            self.note(Engine::New.label(), "error");
                            return Err(NotRun::Unrestorable(e));
                        }
                    } else {
                        if let Some(uv) = user_vars_cp {
                            self.new.session().vars().state.user_vars.copy_from(&uv);
                        }
                        self.new.session_mut().abort_unopened_attempt();
                    }
                    self.new.sync_ts_guards();
                    if fallback {
                        self.note(Engine::Poc.label(), &block);
                    } else {
                        self.note(NOWHERE, &block);
                    }
                    Err(NotRun::Blocked(block, e))
                }
                None => {
                    // Kill, timeout, OOM, and runaway errors (1317/3024/8175/8176/8253) always take
                    // this branch and never fall back to the PoC.
                    drop(cp);
                    if let Some((stmt_type, parse)) = stmt_start {
                        poc.start_new_stack_statement(stmt_type, parse);
                    }
                    self.sync_set_back(poc, set_before.take());
                    self.finish_new(poc);
                    self.note(Engine::New.label(), "error");
                    Ok(Err(e))
                }
            },
        }
    }

    /// `COM_STMT_PREPARE` on the new stack, guarded like [`Router::try_new_core`]: an unfinished
    /// statement is finished first, a busy session is not tried (a router bug), and outside an
    /// active new-stack transaction a `Blocked` restores the session to its state before the
    /// PREPARE (§4.6). Inside an active new-stack transaction (`vars.in_txn() == true`), no
    /// checkpoint restore is performed and `Blocked` preserves the active transaction.
    async fn try_prepare_new_bytes(
        &mut self,
        sql: &[u8],
    ) -> Result<Result<NewPrepared, Error>, NotRun> {
        self.new.session_mut().finish_unfinished_stmt().await;
        let in_new_txn = self.new.session().vars().in_txn();
        let not_ready = if in_new_txn {
            self.new.session().has_running_stmt()
        } else {
            !self.new.session().is_idle()
        };
        if not_ready {
            tidb_base::log_error!(
                "VS1 router bug: the new session is not idle at a PREPARE; only the PoC prepares it",
            );
            return Err(NotRun::NotIdle);
        }
        let cp = (!in_new_txn).then(|| self.new.session().checkpoint());
        let r = self.new.prepare_bytes(sql).await;
        match r {
            Err(e) => match blocked_by(&e) {
                Some(block) => {
                    let block = block.to_owned();
                    if let Some(cp) = cp {
                        if let Err(e) = self.new.session_mut().restore(cp) {
                            let err_str = e.to_string();
                            tidb_base::log_error!(
                                "VS1 router bug: checkpoint of PREPARE not restorable",
                                "error" => err_str.as_str(),
                            );
                            return Err(NotRun::Unrestorable(e));
                        }
                        self.new.sync_ts_guards();
                    }
                    Err(NotRun::Blocked(block, e))
                }
                None => Ok(Err(e)),
            },
            Ok(n) => Ok(Ok(n)),
        }
    }

    /// An error the router itself returns for a statement (1235 in `strict` mode, nothing
    /// to fall back to): recorded as the previous statement's state like the PoC's errors.
    fn fail(&mut self, poc: &dyn PocEngine, e: SqlError) -> Result<Response, SqlError> {
        let r = Err(e);
        self.finish_poc(poc, &r, false);
        self.poc_warnings_stale = true;
        r
    }

    /// The end of a command: drop the PoC's warnings when the router answered the statement
    /// itself (see `poc_warnings_stale`).
    fn flush_poc_warnings(&mut self, poc: &mut dyn PocEngine) {
        if std::mem::take(&mut self.poc_warnings_stale) {
            poc.clear_warnings();
        }
    }

    /// `COM_QUERY`.
    pub async fn query(
        &mut self,
        poc: &mut dyn PocEngine,
        sql: &str,
    ) -> Result<Response, SqlError> {
        self.new.refresh_info_schema();
        self.ensure_globals();
        let r = self.query_inner(poc, sql).await;
        self.flush_poc_warnings(poc);
        self.end_of_command(poc);
        r
    }

    /// [`Router::query`] before the transaction-end check.
    async fn query_inner(
        &mut self,
        poc: &mut dyn PocEngine,
        sql: &str,
    ) -> Result<Response, SqlError> {
        self.cursor = false;
        poc.begin_command();
        if let Err(err) = self.check_admission() {
            return self.fail(poc, sql_error(&err));
        }
        let opts = self.parse_options();
        let client_enc = tidb_parser::resolve_parse_encoding(opts.charset_client);
        let start = Instant::now();
        let stmt = match tidb_parser::parse_bytes(sql.as_bytes(), &opts) {
            Ok(out) => match tidb_sql::ir::single_statement(out.stmts) {
                Ok(s) => s,
                // An empty query and several statements are not parse errors.
                Err(e) => return self.fail(poc, e),
            },
            Err(e) => {
                let sqle = tidb_sql::ir::parse_error_bytes(sql.as_bytes(), &e);
                return Err(self.handle_parse_error(poc, sql, sqle));
            }
        };
        let parse = start.elapsed();
        tidb_metrics::parse_duration(parse);
        match self
            .query_parsed_core(
                poc,
                stmt,
                sql,
                sql.as_bytes(),
                sql.as_bytes(),
                client_enc,
                parse,
                parse,
                false,
            )
            .await
        {
            QueryCoreOutcome::Buffered(res) | QueryCoreOutcome::Poc(res) => res,
            QueryCoreOutcome::StreamingResultSet(..)
            | QueryCoreOutcome::StreamingOk
            | QueryCoreOutcome::StreamingError(_) => {
                unreachable!("query_inner only dispatches buffered mode")
            }
        }
    }

    /// Restores any `SET_VAR(...)` hint overrides recorded on the new stack's statement context
    /// (`ResetContextOfStmt`, `pkg/executor/select.go:934-940`) before the next parsed statement
    /// runs (whether routed to the new stack, routed to PoC, or failing early). Updates
    /// `self.last`'s error/warning counts only while `self.last` still describes the new-stack
    /// statement that recorded the restore.
    async fn flush_set_var_hint_restore(&mut self) {
        if self
            .new
            .session()
            .vars()
            .stmt_ctx()
            .set_var_hint_restore
            .is_none()
        {
            return;
        }
        self.new.session_mut().finish_unfinished_stmt().await;
        let vars = self.new.session_mut().vars_mut();
        let Some(restore) = vars.stmt_ctx_mut().set_var_hint_restore.take() else {
            return;
        };
        for (name, val) in restore {
            if vars.set_system_var(&name, &val).is_err() {
                tidb_base::log_warn!(
                    "Failed to restore the variable after SET_VAR hint",
                    "variable name" => name.as_str(),
                    "expected value" => val.as_str(),
                );
            }
        }
        if self.last.engine == Engine::New {
            let (err_cnt, warn_cnt) = vars.stmt_ctx().num_error_warnings();
            self.last.error_count = err_cnt;
            self.last.warning_count = warn_cnt;
        }
    }

    /// The rows of `SHOW WARNINGS` (`errors`: `SHOW ERRORS`) for a previous statement the
    /// new stack ran, from its statement context, as Go's `ShowExec.fetchShowWarnings` makes
    /// them: a TiDB error is shown with its MySQL code and message (`terror.ToSQLError`),
    /// any other error with `ErrUnknown` and its text. The columns are the PoC's (the same
    /// definitions as Go's SHOW WARNINGS). With `sql_select_limit` set, `SHOW WARNINGS` keeps
    /// only its first rows (the `Limit` Go's `TryAddExtraLimit` plans over the show); `SHOW
    /// ERRORS` keeps all (not in Go's `NeedLimitRSRow`).
    // glue: VS1 plan §4.5 (SHOW WARNINGS answered by the engine that ran the previous statement)
    fn new_stack_warnings(&self, errors: bool) -> tidb_mysql_protocol::ResultSet {
        let vars = self.new.session().vars();
        let mut rs = crate::warnings_result_set(vars.stmt_ctx().get_warnings().as_slice(), errors);
        // Go's `TryAddExtraLimit`: the `Limit` of `sql_select_limit` over `SHOW WARNINGS`.
        crate::apply_select_limit_to_show_warnings(&mut rs, errors, vars.select_limit);
        rs
    }

    /// `COM_INIT_DB` / the handshake's database, after the PoC accepted it.
    pub fn use_db(&mut self, poc: &dyn PocEngine) {
        sync::sync_db(self.new.session_mut().vars_mut(), &poc.values());
    }

    /// `COM_STMT_PREPARE` (§4.7): both sides prepare; the table decides the owner.
    ///
    /// A PREPARE ends a statement like a query: Go's `PrepareStmt` calls `rollbackOnError`
    /// after the prepare executor whether it succeeded or not (the parse is inside it), which
    /// outside a transaction is `RollbackTxn` → `cleanRetryInfo`. So the transaction-end
    /// check runs after it too.
    pub async fn prepare(
        &mut self,
        poc: &mut dyn PocEngine,
        stmt_id: u32,
        sql: &str,
    ) -> Result<PreparedInfo, SqlError> {
        self.prepare_bytes(poc, stmt_id, sql.as_bytes())
            .await
            .map(|(info, _)| info)
    }

    /// Raw-bytes `COM_STMT_PREPARE` (`#582`, `#1028`): passes raw bytes directly to both
    /// `tidb-session` and PoC fallback, returning `(PreparedInfo, Option<Vec<Info>>)` so the
    /// server driver uses the new stack's lossless `tidb_server::column::Info` without
    /// round-tripping through frozen `ColumnDef`.
    pub async fn prepare_bytes(
        &mut self,
        poc: &mut dyn PocEngine,
        stmt_id: u32,
        sql: &[u8],
    ) -> Result<(PreparedInfo, Option<Vec<tidb_server::column::Info>>), SqlError> {
        self.new.refresh_info_schema();
        self.ensure_globals();
        self.prepare_text_failed = false;
        let r = self
            .prepare_inner_bytes(poc, Some(stmt_id), sql)
            .await
            .map(|(_, info, cols)| (info, cols));
        self.stmt_ended = true;
        self.end_of_command(poc);
        r
    }

    /// Raw-bytes `COM_STMT_PREPARE` allocating the wire statement ID from the single shared
    /// `SessionVars::get_next_prepared_stmt_id()` counter (matching Go `pkg/server/driver_tidb.go`
    /// so text `PREPARE` and binary `COM_STMT_PREPARE` never diverge in ID or `SHOW SESSION_STATES`).
    pub async fn prepare_bytes_alloc_id(
        &mut self,
        poc: &mut dyn PocEngine,
        sql: &[u8],
    ) -> Result<(u32, PreparedInfo, Option<Vec<tidb_server::column::Info>>), SqlError> {
        self.new.refresh_info_schema();
        self.ensure_globals();
        self.prepare_text_failed = false;
        let r = self.prepare_inner_bytes(poc, None, sql).await;
        self.stmt_ended = true;
        self.end_of_command(poc);
        r
    }

    /// Resets warning ownership and counts to the PoC engine after an early-return
    /// `COM_STMT_PREPARE` rejection (`check_admission` or read-only transaction `1792`) so
    /// neither stale PoC counts nor an earlier new-stack `StmtCtx` leak into `SHOW WARNINGS` or
    /// `@@warning_count`/`@@error_count` (#684).
    fn clear_warnings_on_prepare_reject(&mut self, poc: &mut dyn PocEngine) {
        poc.clear_warnings();
        self.last.engine = Engine::Poc;
        self.last.warning_count = 0;
        self.last.error_count = 0;
        self.last.apply_to(self.new.session_mut().vars_mut());
        self.poc_dirty = true;
    }

    /// [`Router::prepare_bytes`] before the transaction-end check.
    async fn prepare_inner_bytes(
        &mut self,
        poc: &mut dyn PocEngine,
        explicit_stmt_id: Option<u32>,
        sql: &[u8],
    ) -> Result<(u32, PreparedInfo, Option<Vec<tidb_server::column::Info>>), SqlError> {
        if let Err(err) = self.check_admission() {
            self.clear_warnings_on_prepare_reject(poc);
            return Err(sql_error(&err));
        }
        let opts = self.parse_options();
        let client_enc = tidb_parser::resolve_parse_encoding(opts.charset_client);
        let stmt = crate::parse_prepare_bytes(sql, &opts)
            .inspect_err(|_| self.prepare_text_failed = true)?;
        self.flush_set_var_hint_restore().await;
        // A write in the PoC's read-only transaction (D05.4 spec §6.2): the PoC cannot prepare
        // writes, so 1792 comes at PREPARE when the PoC owns the transaction. Inside a new-stack
        // transaction, PREPARE of locking reads and DML succeeds (matching Go) and EXECUTE
        // returns 1792 via `validate_statement_in_txn`.
        if let Some(e) = poc.txn_write_error(&stmt) {
            self.clear_warnings_on_prepare_reject(poc);
            return Err(e);
        }
        let stmt_type = Self::ast_stmt_type(&stmt);
        let in_new_txn = self.new.session().vars().in_txn();
        // Not on the new stack when the InfoSchema versions differ: its column definitions
        // would come from another version, and a later fallback would fail check_columns.
        // Nor when the schema lease is not admissible (step 0). Nor before the new stack's
        // InfoSchema has loaded a metadata version (`schema_meta_version() == 0`). Nor before
        // the session's global variables are loaded (step 0): its variables, `sql_mode`
        // included, are not the cluster's.
        let candidate =
            Self::candidate_with_detail(&stmt, true, &self.new.session().vars().current_db)
                .and_then(|()| self.globals_check().map_err(precheck::Reject::reason))
                .and_then(|()| self.schema_check(poc).map_err(precheck::Reject::reason))
                .and_then(|()| {
                    if self.new.can_prepare() {
                        Ok(())
                    } else {
                        Err(precheck::Reject::reason(Reason::SchemaUninitialized))
                    }
                });
        let mut unported_fn = None;
        let new = match candidate {
            Ok(()) => match self.try_prepare_new_bytes(sql).await {
                Ok(r) => Ok(r),
                Err(NotRun::NotIdle) => Err(Reason::NotIdle),
                Err(NotRun::Blocked(block, _)) => Err(Reason::Blocked(block)),
                Err(NotRun::Unrestorable(e)) => return Err(sql_error(&e)),
            },
            Err(reject) => {
                unported_fn = reject.unported_fn;
                Err(reject.reason)
            }
        };
        // Inside an active new-stack explicit/autocommit=0 transaction, NEVER silently fall back
        // to preparing on the PoC when the new stack cannot prepare the statement: return 1235
        // directly while keeping the active transaction intact.
        if in_new_txn && let Err(reason) = &new {
            self.clear_warnings_on_prepare_reject(poc);
            if let Some(e) = self.new_stack_txn_write_error(poc, &stmt) {
                return Err(e);
            }
            let err = match reason {
                Reason::Blocked(block) => {
                    tidb_base::blocked::blocked(block, "preparing this statement on the new stack")
                }
                other => {
                    let detail = Self::in_new_txn_detail(other, unported_fn.as_ref());
                    Self::unsupported_in_new_txn_err(&detail)
                }
            };
            return Err(sql_error(&err));
        }
        // A statement-level stale read (`AS OF`, spec §4 SR3) the new stack could not
        // prepare: the PoC refuses `AS OF` when it lowers the statement, so the client gets
        // the new stack's boundary error (as in the query path, which never falls back for
        // it), not the PoC's refusal.
        if let Err(Reason::Blocked(block)) = &new
            && self.stale_read_as_of(&stmt)
        {
            self.clear_warnings_on_prepare_reject(poc);
            let err =
                tidb_base::blocked::blocked(block, "preparing this statement on the new stack");
            return Err(sql_error(&err));
        }
        // A Go-ported error from the new stack is returned as it is (§4.3 step 3); when the
        // caller asked for session-counter allocation (`explicit_stmt_id == None`), avoid
        // preparing with a dummy ID 0 on the PoC.
        if explicit_stmt_id.is_none()
            && let Ok(Err(e)) = new
        {
            self.finish_new(poc);
            poc.clear_warnings();
            return Err(sql_error(&e));
        }
        // Resolve the wire statement ID before populating PoC/router maps: when the caller asks
        // for session-counter allocation (`explicit_stmt_id == None`), reuse the exact ID just
        // allocated by `SessionVars::get_next_prepared_stmt_id()` on the new stack (or allocate
        // from that same counter for PoC-only fallback) so client wire ID == `SessionVars` ID.
        let mut stmt_id = match explicit_stmt_id {
            Some(id) => id,
            None => match &new {
                Ok(Ok(n)) => n.stmt_id,
                _ => 0,
            },
        };
        let old = match tidb_sql::ir::lower_statement_bytes(&stmt, sql, client_enc) {
            Ok(lowered) => {
                if stmt_id == 0 && new.is_err() {
                    stmt_id = self
                        .new
                        .session_mut()
                        .vars_mut()
                        .get_next_prepared_stmt_id();
                }
                if matches!(lowered.stmt, Statement::Select(_)) {
                    self.select_stmts.insert(stmt_id);
                } else {
                    self.select_stmts.remove(&stmt_id);
                }
                if reads_at_read_ts(&lowered.stmt) {
                    self.poc_ts_reads.insert(stmt_id);
                } else {
                    self.poc_ts_reads.remove(&stmt_id);
                }
                if matches!(new, Ok(Ok(_))) {
                    poc.prepare_standby(stmt_id, lowered).await
                } else {
                    poc.prepare(stmt_id, lowered).await
                }
            }
            Err(e) => {
                // Go would have started the PREPARE: the PoC's older warnings go.
                poc.clear_warnings();
                Err(e)
            }
        };
        // The PoC keeps the statement: take Go's prepare-time plan-cache decision for its
        // EXECUTEs (#512).
        let old = match (old, &new) {
            (Ok(info), Ok(Err(_))) => Ok(info),
            (Ok(info), _) => match self.prepare_cacheability(poc, &stmt).await {
                Ok(c) => {
                    poc.set_cacheability(stmt_id, c);
                    Ok(info)
                }
                // A boundary the decision reaches: the PoC's copy cannot answer as Go
                // would, so it goes. The new stack keeps the statement when it prepared it
                // (owner `New`); otherwise the PREPARE fails with the boundary's 1235.
                Err(e) => {
                    poc.close(stmt_id);
                    Err(e)
                }
            },
            (Err(e), _) => Err(e),
        };
        // SHOW WARNINGS and @@warning_count/@@error_count after the PREPARE follow the engine
        // whose statement context holds its warnings (#628):
        // - When the new stack ran `ResetContextOfStmt` (`Ok(Ok(_))` or post-reset `Ok(Err(_))`),
        //   sync `self.last` from the new session, clear `poc_dirty`, and drop stale PoC warnings.
        // - Otherwise the PoC owns the warnings; sync its count into `self.last` and `SessionVars`.
        match &new {
            Ok(_) => {
                self.finish_new(poc);
                poc.clear_warnings();
            }
            Err(_) => {
                self.last.engine = Engine::Poc;
                self.last.warning_count = poc.warning_count();
                self.last.error_count = 0;
                self.last.apply_to(self.new.session_mut().vars_mut());
                self.poc_dirty = true;
            }
        }
        let (owner, result) = match (new, old) {
            (Ok(Ok(n)), Ok(_)) => (
                Some(Owner::Both {
                    new_id: n.stmt_id,
                    columns: n.info.columns.clone(),
                }),
                Ok((
                    n.info,
                    (!n.column_infos.is_empty()).then_some(n.column_infos),
                )),
            ),
            (Ok(Ok(n)), Err(_)) => (
                Some(Owner::New { new_id: n.stmt_id }),
                Ok((
                    n.info,
                    (!n.column_infos.is_empty()).then_some(n.column_infos),
                )),
            ),
            // A Go-ported error: returned as it is (§4.3 step 3).
            (Ok(Err(e)), old) => {
                if old.is_ok() {
                    poc.close(stmt_id);
                }
                (None, Err(sql_error(&e)))
            }
            (Err(reason), Ok(info)) => (Some(Owner::Poc(reason)), Ok((info, None))),
            (Err(_), Err(pe)) => (
                None,
                Err(Self::attribute_unported_fn_err(pe, unported_fn.as_ref())),
            ),
        };
        if let Some(owner) = owner {
            if matches!(owner, Owner::Poc(_))
                && let Some(name) = unported_fn
            {
                self.unported_fn_stmts.insert(stmt_id, name);
            } else {
                self.unported_fn_stmts.remove(&stmt_id);
            }
            self.owners.insert(stmt_id, owner);
            self.prepared_stmt_types.insert(stmt_id, stmt_type);
        }
        result.map(|(info, cols)| (stmt_id, info, cols))
    }

    /// Go's prepare-time plan-cache decision for a statement the PoC prepared (#512): with
    /// the new session's synced variables, and the new session's InfoSchema when it is the
    /// one the PoC's schema agrees with (step 0's version check); otherwise no InfoSchema,
    /// which leaves out the table checks (a known difference, plan cache spec §5).
    // glue: the router's input to the prototype's plan-cache decision (#512)
    async fn prepare_cacheability(
        &mut self,
        poc: &mut dyn PocEngine,
        stmt: &ast::Stmt,
    ) -> Result<crate::plan_cache::PrepareCacheability, SqlError> {
        let with_is = self.new.info_schema_version().is_some() && self.schema_check(poc).is_ok();
        if !with_is || !self.globals_loaded {
            return self.decide_cacheability(false, stmt, None);
        }
        let (is, pinned_map) =
            tidb_session::session::load_stmt_tables_pinned(self.new.session().sctx(), stmt)
                .await
                .map_err(|e| sql_error(&e))?;
        let mut pinned = Arc::new(pinned_map);
        let mut no_progress_retries = 0usize;
        const MAX_NO_PROGRESS_RETRIES: usize = 2;
        const MAX_PINNED_TABLES_PER_STMT: usize = 4096;
        loop {
            let preloaded = tidb_planner::core::plan_cache_utils::PreloadedInfoSchema::new(
                Arc::clone(&is) as Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>,
                Arc::clone(&pinned),
            );
            let res = crate::plan_cache::prepare_time_cacheability_raw(
                self.new.session().vars(),
                stmt,
                Some(&preloaded),
            );
            drop(preloaded);
            match res {
                Ok(v) => return Ok(v),
                Err(err) => {
                    let Some(target) =
                        tidb_planner::core::plan_cache_utils::is_table_not_resident(&err)
                    else {
                        return Err(sql_error(&err));
                    };
                    let before_len = pinned.len();
                    let ctx = tidb_infoschema::infoschema_v2::with_refill_option(
                        tidb_infoschema::infoschema_v2::Ctx::background(),
                        true,
                    );
                    let loaded = match target {
                        tidb_planner::core::plan_cache_utils::NotResidentTarget::ByName {
                            schema,
                            table,
                            ..
                        } => match is
                            .table_by_name(
                                ctx,
                                &tidb_parser::model::CIStr::new(&schema),
                                &tidb_parser::model::CIStr::new(&table),
                            )
                            .await
                        {
                            Ok(tbl) => Some((Some(schema.to_lowercase()), tbl)),
                            Err(e)
                                if tidb_base::incompatible_metadata::is_incompatible_metadata(
                                    &e,
                                ) || tidb_infoschema::error::ErrTableNotExists.equal(&e) =>
                            {
                                return Err(sql_error(&e));
                            }
                            Err(_) => None,
                        },
                        tidb_planner::core::plan_cache_utils::NotResidentTarget::ById {
                            table_id,
                            ..
                        } => match is.table_by_id_checked(ctx, table_id).await {
                            Ok(Some(tbl)) => {
                                let schema_lower =
                                    is.schema_by_id(tbl.meta().dbid).map(|db| db.name.l.clone());
                                Some((schema_lower, tbl))
                            }
                            Ok(None) => None,
                            Err(e) => return Err(sql_error(&e)),
                        },
                    };
                    if let Some((schema_lower, tbl)) = loaded {
                        Arc::make_mut(&mut pinned).insert_by_id(schema_lower.as_deref(), tbl);
                    }
                    if pinned.len() > MAX_PINNED_TABLES_PER_STMT {
                        return Err(sql_error(&tidb_domain::ErrInfoSchemaChanged));
                    }
                    if pinned.len() > before_len {
                        no_progress_retries = 0;
                    } else {
                        no_progress_retries += 1;
                        if no_progress_retries >= MAX_NO_PROGRESS_RETRIES {
                            return Err(sql_error(&tidb_domain::ErrInfoSchemaChanged));
                        }
                    }
                }
            }
        }
    }

    /// [`Router::prepare_cacheability`] after the table loads. Before the session's global
    /// variables are loaded, the variables are the compiled defaults' (as with
    /// `--new-stack=off` before the sysvar cache is built), not the new session's unloaded
    /// ones.
    fn decide_cacheability(
        &mut self,
        with_is: bool,
        stmt: &ast::Stmt,
        is_lookup: Option<&dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>,
    ) -> Result<crate::plan_cache::PrepareCacheability, SqlError> {
        if !self.globals_loaded {
            if self.default_vars.is_none() {
                self.default_vars = Some(Box::new(crate::plan_cache::compiled_defaults_vars()?));
            }
            let vars = self.default_vars.as_deref().expect("set above");
            return crate::plan_cache::prepare_time_cacheability(vars, stmt, None);
        }
        let session = self.new.session();
        if !with_is {
            return crate::plan_cache::prepare_time_cacheability(session.vars(), stmt, None);
        }
        if let Some(is) = is_lookup {
            return crate::plan_cache::prepare_time_cacheability(session.vars(), stmt, Some(is));
        }
        let is = session.sctx().get_info_schema();
        crate::plan_cache::prepare_time_cacheability(
            session.vars(),
            stmt,
            Some(is.as_ref() as &dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup),
        )
    }

    /// `COM_STMT_EXECUTE` (§4.7).
    pub async fn execute(
        &mut self,
        poc: &mut dyn PocEngine,
        stmt_id: u32,
        params: Vec<Param>,
    ) -> Result<Response, SqlError> {
        self.new.refresh_info_schema();
        self.ensure_globals();
        let raw = std::mem::take(&mut self.raw_params);
        let outcome = self
            .execute_inner_core(poc, stmt_id, ExecParams::Poc(params, &raw), false)
            .await;
        self.flush_poc_warnings(poc);
        self.end_of_command(poc);
        match outcome {
            QueryCoreOutcome::Buffered(res) | QueryCoreOutcome::Poc(res) => res,
            QueryCoreOutcome::StreamingResultSet(..)
            | QueryCoreOutcome::StreamingOk
            | QueryCoreOutcome::StreamingError(_) => {
                unreachable!("Router::execute only dispatches buffered mode")
            }
        }
    }

    /// Streaming `COM_STMT_EXECUTE` for `tidb-server`'s `PocSessionCtx`: shares the exact same
    /// routing, checkpoint, fallback, and `check_columns` logic as [`Router::execute`].
    ///
    /// Unlike the buffered [`Router::execute`] path used by `tidb-mysql-protocol`,
    /// `tidb-server`'s `ClientConn::execute_with_cursor` implements `CURSOR_TYPE_READ_ONLY`
    /// over any returned [`ServerResultSet`] (both new-stack streaming and PoC fallback), so
    /// `self.cursor` is cleared here rather than forcing a step-0 fallback to PoC.
    pub(crate) async fn try_execute_prepared_streaming(
        &mut self,
        poc: &mut dyn PocEngine,
        stmt_id: u32,
        args: &[tidb_expression::param::BinaryParam],
    ) -> StreamingOutcome {
        self.new.refresh_info_schema();
        self.ensure_globals();
        self.cursor = false;
        match self
            .execute_inner_core(poc, stmt_id, ExecParams::Binary(args), true)
            .await
        {
            QueryCoreOutcome::StreamingResultSet(rs, guards) => {
                // `finish_streaming_new` runs when the caller finishes or closes `rs`.
                StreamingOutcome::ResultSet(rs, guards)
            }
            QueryCoreOutcome::StreamingOk => {
                self.flush_poc_warnings(poc);
                self.end_of_command(poc);
                StreamingOutcome::Ok
            }
            QueryCoreOutcome::StreamingError(err) => {
                self.flush_poc_warnings(poc);
                self.end_of_command(poc);
                StreamingOutcome::Error(err)
            }
            QueryCoreOutcome::Poc(res) | QueryCoreOutcome::Buffered(res) => {
                self.flush_poc_warnings(poc);
                self.end_of_command(poc);
                StreamingOutcome::Poc(res)
            }
        }
    }

    /// Shared core for buffered [`Router::execute`] and streaming
    /// [`Router::try_execute_prepared_streaming`].
    async fn execute_inner_core(
        &mut self,
        poc: &mut dyn PocEngine,
        stmt_id: u32,
        exec_params: ExecParams<'_>,
        streaming: bool,
    ) -> QueryCoreOutcome {
        if let Err(err) = self.check_admission() {
            let sqle = sql_error(&err);
            let _ = self.fail(poc, sqle.clone());
            return if streaming {
                QueryCoreOutcome::StreamingError(err)
            } else {
                QueryCoreOutcome::Buffered(Err(sqle))
            };
        }
        self.flush_set_var_hint_restore().await;
        let external_shadow = self.new.session().external_read_config().is_some();
        let owner = self.owners.get(&stmt_id).cloned();
        let stmt_type = self
            .prepared_stmt_types
            .get(&stmt_id)
            .copied()
            .unwrap_or(StmtType::Select);
        let in_new_txn = self.new.session().vars().in_txn();
        let is_end_txn = in_new_txn
            && !external_shadow
            && matches!(stmt_type, StmtType::Commit | StmtType::Rollback);
        let result = match owner {
            // Unknown here: the PoC reports Go's error for an unknown statement, except under
            // external shadow execution where PoC must never run.
            None if external_shadow => {
                self.cursor = false;
                let err = tidb_server::shadow::shadow_unsupported_error(
                    "prepared statement not registered on new stack",
                );
                let sqle = sql_error(&err);
                let _ = self.fail(poc, sqle.clone());
                return if streaming {
                    QueryCoreOutcome::StreamingError(err)
                } else {
                    QueryCoreOutcome::Buffered(Err(sqle))
                };
            }
            None => {
                self.cursor = false;
                poc.set_prev_stmt(&self.last);
                self.run_poc_execute(poc, exec_params, stmt_id).await
            }
            Some(Owner::Poc(reason)) => {
                self.cursor = false;
                match reason {
                    Reason::Blocked(block)
                        if self.mode == NewStackMode::Strict || external_shadow || in_new_txn =>
                    {
                        self.note(NOWHERE, &block);
                        let err = tidb_base::blocked::blocked(
                            &block,
                            "this prepared statement on the new stack",
                        );
                        let sqle = sql_error(&err);
                        let _ = self.fail(poc, sqle.clone());
                        return if streaming {
                            QueryCoreOutcome::StreamingError(err)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sqle))
                        };
                    }
                    reason if external_shadow => {
                        self.note(NOWHERE, reason.label());
                        let err = tidb_server::shadow::shadow_unsupported_error(reason.label());
                        let sqle = sql_error(&err);
                        let _ = self.fail(poc, sqle.clone());
                        return if streaming {
                            QueryCoreOutcome::StreamingError(err)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sqle))
                        };
                    }
                    reason if in_new_txn => {
                        self.note(NOWHERE, reason.label());
                        let unported_fn = self.unported_fn_stmts.get(&stmt_id);
                        let detail = Self::in_new_txn_detail(&reason, unported_fn);
                        let err = Self::unsupported_in_new_txn_err(&detail);
                        let sqle = sql_error(&err);
                        let _ = self.fail(poc, sqle.clone());
                        return if streaming {
                            QueryCoreOutcome::StreamingError(err)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sqle))
                        };
                    }
                    reason => {
                        self.note(Engine::Poc.label(), reason.label());
                        poc.set_prev_stmt(&self.last);
                        let unported_fn = self.unported_fn_stmts.get(&stmt_id).cloned();
                        self.run_poc_execute(poc, exec_params, stmt_id)
                            .await
                            .map_err(|e| Self::attribute_unported_fn_err(e, unported_fn.as_ref()))
                    }
                }
            }
            Some(Owner::Both { new_id, columns }) => {
                let sess_cond = if is_end_txn {
                    None
                } else {
                    self.session_condition(poc)
                };
                self.cursor = false;
                let schema_res = if is_end_txn {
                    Ok(())
                } else {
                    self.schema_check(poc)
                };
                if let Some(c) = sess_cond {
                    if external_shadow || in_new_txn {
                        self.note(NOWHERE, Reason::Session(c).label());
                        let err = if external_shadow {
                            tidb_server::shadow::shadow_unsupported_error(c)
                        } else {
                            Self::unsupported_in_new_txn_err(c)
                        };
                        let sqle = sql_error(&err);
                        let _ = self.fail(poc, sqle.clone());
                        return if streaming {
                            QueryCoreOutcome::StreamingError(err)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sqle))
                        };
                    }
                    self.note(Engine::Poc.label(), Reason::Session(c).label());
                    poc.set_prev_stmt(&self.last);
                    self.run_poc_execute(poc, exec_params, stmt_id).await
                } else if let Err(reason) = schema_res {
                    if external_shadow || in_new_txn {
                        self.note(NOWHERE, reason.label());
                        let err = if external_shadow {
                            tidb_server::shadow::shadow_unsupported_error(reason.label())
                        } else {
                            Self::unsupported_in_new_txn_err(reason.label())
                        };
                        let sqle = sql_error(&err);
                        let _ = self.fail(poc, sqle.clone());
                        return if streaming {
                            QueryCoreOutcome::StreamingError(err)
                        } else {
                            QueryCoreOutcome::Buffered(Err(sqle))
                        };
                    }
                    self.note(Engine::Poc.label(), reason.label());
                    poc.set_prev_stmt(&self.last);
                    self.run_poc_execute(poc, exec_params, stmt_id).await
                } else {
                    // The statement is started (metrics) only once it is known which engine
                    // answers: the PoC's EXECUTE path starts it itself.
                    poc.begin_command();
                    let in_stale_read = self.stale_read_state().is_some();
                    let can_fallback = !external_shadow
                        && self.mode != NewStackMode::Strict
                        && !in_new_txn
                        && !in_stale_read;
                    let poc_unfit = can_fallback && self.poc_unfit_error(poc).is_some();
                    let fallback = can_fallback && !poc_unfit;
                    let (new_res, fallback_exec) = match exec_params {
                        ExecParams::Poc(params, raw) => {
                            let res = self
                                .try_new_core(
                                    poc,
                                    NewOp::Execute(new_id, &params, raw),
                                    fallback,
                                    stmt_type == StmtType::Use,
                                    Some((stmt_type, Duration::ZERO)),
                                )
                                .await;
                            (res, fallback.then_some(ExecParams::Poc(params, raw)))
                        }
                        ExecParams::Binary(args) => {
                            let res = self
                                .try_new_core(
                                    poc,
                                    NewOp::ExecuteStreaming(new_id, args),
                                    fallback,
                                    stmt_type == StmtType::Use,
                                    Some((stmt_type, Duration::ZERO)),
                                )
                                .await;
                            (res, fallback.then_some(ExecParams::Binary(args)))
                        }
                    };
                    match new_res {
                        Ok(Ok(NewExecOutcome::Buffered(resp))) => {
                            self.cursor = false;
                            return QueryCoreOutcome::Buffered(Ok(resp));
                        }
                        Ok(Ok(NewExecOutcome::Streaming(Some(rs), guards))) => {
                            self.cursor = false;
                            return QueryCoreOutcome::StreamingResultSet(rs, guards);
                        }
                        Ok(Ok(NewExecOutcome::Streaming(None, _))) => {
                            self.cursor = false;
                            return QueryCoreOutcome::StreamingOk;
                        }
                        Ok(Err(e)) => {
                            self.cursor = false;
                            return if streaming {
                                QueryCoreOutcome::StreamingError(e)
                            } else {
                                QueryCoreOutcome::Buffered(Err(sql_error(&e)))
                            };
                        }
                        Err(NotRun::Unrestorable(e)) => {
                            poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                            self.cursor = false;
                            return if streaming {
                                QueryCoreOutcome::StreamingError(e)
                            } else {
                                QueryCoreOutcome::Buffered(Err(sql_error(&e)))
                            };
                        }
                        Err(NotRun::Blocked(block, orig_err))
                            if self.mode == NewStackMode::Strict
                                || external_shadow
                                || in_new_txn
                                || in_stale_read
                                || poc_unfit =>
                        {
                            poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                            self.cursor = false;
                            let err = if self.mode == NewStackMode::Strict
                                || external_shadow
                                || in_new_txn
                                || in_stale_read
                            {
                                tidb_base::blocked::blocked(
                                    &block,
                                    "this prepared statement on the new stack",
                                )
                            } else {
                                orig_err
                            };
                            let sqle = sql_error(&err);
                            let _ = self.fail(poc, sqle.clone());
                            return if streaming {
                                QueryCoreOutcome::StreamingError(err)
                            } else {
                                QueryCoreOutcome::Buffered(Err(sqle))
                            };
                        }
                        Err(NotRun::NotIdle) if external_shadow => {
                            poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                            self.cursor = false;
                            let err = tidb_server::shadow::shadow_unsupported_error(
                                "new-stack session is not idle",
                            );
                            let sqle = sql_error(&err);
                            let _ = self.fail(poc, sqle.clone());
                            return if streaming {
                                QueryCoreOutcome::StreamingError(err)
                            } else {
                                QueryCoreOutcome::Buffered(Err(sqle))
                            };
                        }
                        Err(_) if in_new_txn => {
                            poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                            self.cursor = false;
                            let err = Self::unsupported_in_new_txn_err("session not ready");
                            let sqle = sql_error(&err);
                            let _ = self.fail(poc, sqle.clone());
                            return if streaming {
                                QueryCoreOutcome::StreamingError(err)
                            } else {
                                QueryCoreOutcome::Buffered(Err(sqle))
                            };
                        }
                        Err(_) => {
                            let (stmt_counted, compile_recorded) = self.last_new_stack_metrics;
                            if stmt_counted || compile_recorded {
                                poc.start_fallback_statement(
                                    stmt_type,
                                    Duration::ZERO,
                                    stmt_counted,
                                    compile_recorded,
                                );
                            }
                            poc.set_prev_stmt(&self.last);
                            match fallback_exec {
                                Some(fb) => match self.run_poc_execute(poc, fb, stmt_id).await {
                                    Ok(resp) => check_columns(&columns, &resp).map(|()| resp),
                                    Err(e) => Err(e),
                                },
                                None => {
                                    Err(SqlError::unknown("unexpected fallback in strict mode"))
                                }
                            }
                        }
                    }
                }
            }
            Some(Owner::New { new_id }) => {
                // The metric's reason: the schema lease's like its other routes; any other
                // step-0 condition is counted as `session`, as before. Plain COMMIT/ROLLBACK
                // inside an active new-stack txn bypass step-0 guards so the txn can always end.
                let why = if is_end_txn {
                    None
                } else {
                    match self.session_condition(poc) {
                        Some(c) => Some((Reason::Session(c), format!("session condition: {c}"))),
                        None => match self.schema_check(poc) {
                            Err(Reason::SchemaLease) => Some((
                                Reason::SchemaLease,
                                "the schema lease is not admissible".to_owned(),
                            )),
                            Err(_) => Some((
                                Reason::Session("schema version"),
                                "InfoSchema versions differ".to_owned(),
                            )),
                            Ok(()) => None,
                        },
                    }
                };
                self.cursor = false;
                if let Some((reason, why)) = why {
                    self.note(NOWHERE, reason.label());
                    if external_shadow && streaming {
                        let err = tidb_server::shadow::shadow_unsupported_error(&why);
                        let _ = self.fail(poc, sql_error(&err));
                        return QueryCoreOutcome::StreamingError(err);
                    }
                    return QueryCoreOutcome::Buffered(self.fail(poc, nothing_to_fall_back(&why)));
                }
                poc.begin_command();
                let op =
                    match exec_params {
                        ExecParams::Poc(params, raw) => {
                            let r = self
                                .try_new_core(
                                    poc,
                                    NewOp::Execute(new_id, &params, raw),
                                    false,
                                    stmt_type == StmtType::Use,
                                    Some((stmt_type, Duration::ZERO)),
                                )
                                .await;
                            return match r {
                                Ok(Ok(NewExecOutcome::Buffered(answered))) => {
                                    QueryCoreOutcome::Buffered(Ok(answered))
                                }
                                Ok(Ok(NewExecOutcome::Streaming(..))) => {
                                    unreachable!("buffered NewOp::Execute returned streaming")
                                }
                                Ok(Err(e)) => QueryCoreOutcome::Buffered(Err(sql_error(&e))),
                                Err(NotRun::Unrestorable(e)) => {
                                    poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                                    QueryCoreOutcome::Buffered(Err(sql_error(&e)))
                                }
                                Err(NotRun::Blocked(block, _)) => {
                                    poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                                    QueryCoreOutcome::Buffered(self.fail(
                                        poc,
                                        nothing_to_fall_back(&format!("blocked-by:{block}")),
                                    ))
                                }
                                Err(NotRun::NotIdle) => {
                                    poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                                    QueryCoreOutcome::Buffered(self.fail(
                                        poc,
                                        nothing_to_fall_back("the new session is not idle"),
                                    ))
                                }
                            };
                        }
                        ExecParams::Binary(args) => NewOp::ExecuteStreaming(new_id, args),
                    };
                let r = self
                    .try_new_core(
                        poc,
                        op,
                        false,
                        stmt_type == StmtType::Use,
                        Some((stmt_type, Duration::ZERO)),
                    )
                    .await;
                return match r {
                    Ok(Ok(NewExecOutcome::Streaming(Some(rs), guards))) => {
                        QueryCoreOutcome::StreamingResultSet(rs, guards)
                    }
                    Ok(Ok(NewExecOutcome::Streaming(None, _))) => QueryCoreOutcome::StreamingOk,
                    Ok(Ok(NewExecOutcome::Buffered(..))) => {
                        unreachable!("streaming NewOp::ExecuteStreaming returned buffered")
                    }
                    Ok(Err(e)) => QueryCoreOutcome::StreamingError(e),
                    Err(NotRun::Unrestorable(e)) => {
                        poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                        QueryCoreOutcome::StreamingError(e)
                    }
                    Err(NotRun::Blocked(block, _)) => {
                        poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                        if external_shadow {
                            let err = tidb_server::shadow::shadow_unsupported_error(&format!(
                                "blocked-by:{block}"
                            ));
                            let _ = self.fail(poc, sql_error(&err));
                            QueryCoreOutcome::StreamingError(err)
                        } else {
                            QueryCoreOutcome::Buffered(
                                self.fail(
                                    poc,
                                    nothing_to_fall_back(&format!("blocked-by:{block}")),
                                ),
                            )
                        }
                    }
                    Err(NotRun::NotIdle) => {
                        poc.start_new_stack_statement(stmt_type, Duration::ZERO);
                        if external_shadow {
                            let err = tidb_server::shadow::shadow_unsupported_error(
                                "new-stack session is not idle",
                            );
                            let _ = self.fail(poc, sql_error(&err));
                            QueryCoreOutcome::StreamingError(err)
                        } else {
                            QueryCoreOutcome::Buffered(
                                self.fail(poc, nothing_to_fall_back("the new session is not idle")),
                            )
                        }
                    }
                };
            }
        };
        self.cursor = false;
        if stmt_type == StmtType::Use && result.is_ok() {
            sync::sync_db(self.new.session_mut().vars_mut(), &poc.values());
        }
        let is_select = self.select_stmts.contains(&stmt_id);
        self.finish_poc(poc, &result, is_select);
        QueryCoreOutcome::Poc(result)
    }

    /// Runs a PoC-prepared statement on the PoC, unless it reads tables under a stale-read
    /// state ([`Router::stale_read_state`]): then it is refused with 1235 like the text path
    /// ([`Router::run_poc_stmt`]), never answered with the latest rows, or while the session
    /// holds a value the PoC cannot honour ([`Router::poc_unfit_error`]). The caller records
    /// the result as the previous statement's state.
    async fn run_poc_execute(
        &mut self,
        poc: &mut dyn PocEngine,
        exec_params: ExecParams<'_>,
        stmt_id: u32,
    ) -> Result<Response, SqlError> {
        if self.poc_ts_reads.contains(&stmt_id)
            && let Some(e) = self.stale_read_refusal()
        {
            // Like `fail`: the PoC's older warnings go at the end of the command.
            self.poc_warnings_stale = true;
            return Err(e);
        }
        // A new-stack `SET` or non-default unsynced sysvar left a value the PoC cannot honour (`specs/D12.12-set` §3.3 & §3.4).
        if let Some(e) = self.poc_unfit_error(poc) {
            return Err(e);
        }
        exec_params.run_poc(poc, stmt_id).await
    }

    /// Returns the new-stack statement ID for `stmt_id`, if the new stack owns or shares it.
    pub(crate) fn new_stack_stmt_id(&self, stmt_id: u32) -> Option<u32> {
        match self.owners.get(&stmt_id) {
            Some(Owner::Both { new_id, .. } | Owner::New { new_id }) => Some(*new_id),
            _ => None,
        }
    }

    /// Clears stale prepared-statement ownership and variable-sync state after a new-stack
    /// `SET SESSION_STATES` succeeds, and finalizes new-stack statement state (`finish_new`)
    /// so `poc_dirty` is cleared and `last.engine = Engine::New` (keeping `SHOW WARNINGS` and
    /// subsequent `ROW_COUNT()` / `FOUND_ROWS()` / `LAST_INSERT_ID()` accurate).
    pub(crate) fn reset_after_set_session_states(&mut self, poc: &mut dyn PocEngine) {
        self.owners.clear();
        self.select_stmts.clear();
        self.poc_ts_reads.clear();
        self.prepared_stmt_types.clear();
        self.unported_fn_stmts.clear();
        self.closed.clear();
        self.diverged.clear();
        self.pending_defaults.clear();
        // The restored session states replace every value a new-stack `SET` left beyond the
        // PoC (`specs/D12.12-set` §3.3).
        self.poc_unfit.clear();
        self.poc_warnings_stale = false;
        self.finish_new(poc);
        poc.set_prev_stmt(&self.last);
    }

    /// Registers a prepared statement restored on the new stack by `SET SESSION_STATES`.
    pub(crate) fn register_restored_new_stmt(&mut self, stmt_id: u32) {
        self.owners.insert(stmt_id, Owner::New { new_id: stmt_id });
        if let Some(prepared_ptr) = self
            .new
            .session()
            .vars()
            .state
            .prepared_stmts
            .get(&stmt_id)
            .cloned()
            && let Ok(ps) = prepared_ptr
                .downcast::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>(
                )
        {
            let guard = ps.lock();
            let stmt: &ast::Stmt = &guard.prepared_ast.stmt;
            self.prepared_stmt_types
                .insert(stmt_id, Self::ast_stmt_type(stmt));
            if matches!(stmt, ast::Stmt::Select(_) | ast::Stmt::SetOpr(_)) {
                self.select_stmts.insert(stmt_id);
            }
        }
    }

    /// Refreshes InfoSchema and global variables, then returns the new-stack [`TiDBContext`].
    pub(crate) fn tidb_ctx_mut_refreshed(
        &mut self,
    ) -> Option<&mut tidb_server::driver_tidb::TiDBContext> {
        self.new.refresh_info_schema();
        self.ensure_globals();
        self.new.tidb_ctx_mut()
    }

    /// `COM_STMT_CLOSE`: to the owner, to both when both prepared it. As Go
    /// (`DropPreparedStmt`), the statement stays executable until the transaction ends: the
    /// new session only marks it closed, and the PoC's copy is closed and the owner
    /// forgotten at the end of the next statement that ends a transaction
    /// ([`Router::end_of_command`]). A statement the router does not know goes to the PoC at
    /// once (it reports Go's error).
    pub fn close(&mut self, poc: &mut dyn PocEngine, stmt_id: u32) {
        match self.owners.get(&stmt_id) {
            Some(Owner::Both { new_id, .. }) | Some(Owner::New { new_id }) => {
                self.new.close(*new_id)
            }
            Some(Owner::Poc(_)) => {}
            None => {
                poc.close(stmt_id);
                return;
            }
        }
        if !self.closed.contains(&stmt_id) {
            self.closed.push(stmt_id);
        }
    }

    /// The flags of the coming `COM_STMT_EXECUTE` (`CURSOR_TYPE_READ_ONLY` is step 0).
    pub fn set_execute_flags(&mut self, flags: u8) {
        self.cursor = flags & tidb_mysql_protocol::constants::cursor_type::READ_ONLY != 0;
    }

    /// The raw parameters of the coming `COM_STMT_EXECUTE` (for the new stack's
    /// `parseBinaryParams`).
    pub fn set_execute_raw_params(&mut self, raw: RawParams) {
        self.raw_params = raw;
    }

    /// The owner of a prepared statement, for tests.
    #[cfg(test)]
    pub(crate) fn owner(&self, stmt_id: u32) -> Option<&Owner> {
        self.owners.get(&stmt_id)
    }
}
