//! go-file: pkg/server/driver_tidb.go
//!
//! `TiDBDriver` and `TiDBContext` wiring `tidb-server` to layered `tidb_session::Session`.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::contextutil::{SQLWarn, WarnLevelWarning};
use tidb_base::mysql::SQLMode;
use tidb_chunk::chunk::Chunk;
use tidb_kv::kv::Storage;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseError, ParseOptions};
use tidb_session::{Dialect, Session};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::Oracle;

use crate::column::Info;
use crate::driver::{self, IDriver, QueryCtx, QueryStmt};

/// Factory closure producing a per-session `GlobalVarAccessor`.
pub type GlobalVarsFactory = Arc<dyn Fn() -> Box<dyn GlobalVarAccessor> + Send + Sync>;

/// Layered driver opening `TiDBContext` instances over a `tidb_kv::kv::Storage`.
pub struct TiDBDriver {
    store: Arc<dyn Storage>,
    oracle: Arc<dyn Oracle>,
    global_vars: GlobalVarsFactory,
}

impl TiDBDriver {
    /// Creates a new [`TiDBDriver`] over `store`, `oracle`, and a global-variable accessor factory.
    // go: NewTiDBDriver L1
    pub fn new(
        store: Arc<dyn Storage>,
        oracle: Arc<dyn Oracle>,
        global_vars: GlobalVarsFactory,
    ) -> Self {
        Self {
            store,
            oracle,
            global_vars,
        }
    }

    /// Opens a new [`TiDBContext`] configured with connection ID, capability, collation, and TLS state.
    // go: TiDBDriver.OpenCtx L2 (session-state migration handler and extensions deferred; read-only node)
    pub fn open_tidb_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        collation: u8,
        _dbname: &str,
        tls_state: Option<()>,
    ) -> Result<TiDBContext, Error> {
        let accessor = (self.global_vars)();
        let mut se = Session::with_store(
            Dialect::MySQL,
            accessor,
            Arc::clone(&self.store),
            Arc::clone(&self.oracle),
        );
        se.vars_mut().tls_connection_state = tls_state;
        se.set_collation(i32::from(collation))?;
        se.set_client_capability(capability);
        se.set_connection_id(conn_id);
        Ok(TiDBContext::from_session(se))
    }
}

#[async_trait]
impl IDriver for TiDBDriver {
    // glue: IDriver trait bridge to TiDBDriver::open_tidb_ctx
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        collation: u8,
        dbname: &str,
        tls_state: Option<()>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let tc = self.open_tidb_ctx(conn_id, capability, collation, dbname, tls_state)?;
        Ok(Box::new(tc))
    }
}

/// Layered query execution context wrapping a single `tidb_session::Session`.
pub struct TiDBContext {
    session: Session,
}

impl TiDBContext {
    /// Wraps an already-constructed `tidb_session::Session` directly without creating a second one.
    // glue: allows poc-session::NewSession to own a single Session inside TiDBContext
    pub fn from_session(session: Session) -> Self {
        Self { session }
    }

    /// Borrows the underlying `tidb_session::Session`.
    // glue: session accessor
    pub fn session(&self) -> &Session {
        &self.session
    }

    /// Mutably borrows the underlying `tidb_session::Session`.
    // glue: mutable session accessor
    pub fn session_mut(&mut self) -> &mut Session {
        &mut self.session
    }

    /// Consumes this context and returns the underlying `tidb_session::Session`.
    // glue: unwrap inner session
    pub fn into_session(self) -> Session {
        self.session
    }

    /// Returns the warnings accumulated on the current statement context.
    // go: TiDBContext.GetWarnings L1
    pub fn get_warnings(&self) -> Vec<SQLWarn> {
        self.session.vars().stmt_ctx().get_warnings()
    }

    /// Returns the number of warnings accumulated on the current statement context.
    // go: TiDBContext.WarningCount L1
    pub fn warning_count(&self) -> u16 {
        self.session.vars().stmt_ctx().warning_count()
    }

    /// Executes a parsed statement against the underlying `tidb_session::Session`.
    // go: TiDBContext.ExecuteStmt L2 (read-only node omits NonTransactionalDMLStmt and sandbox mode per D04.1 §6)
    pub async fn execute_stmt(
        &mut self,
        stmt: QueryStmt,
    ) -> Result<Option<crate::resultset::ResultSet>, Error> {
        let rs = match self.session.execute_stmt(*stmt.node, &stmt.raw_sql).await {
            Ok(rs) => rs,
            Err(err) => {
                self.session.vars().stmt_ctx().append_error(err.clone());
                return Err(err);
            }
        };
        Ok(rs.map(crate::resultset::ResultSet::new))
    }

    /// Closes the session and releases its resources.
    // go: TiDBContext.Close L2 (prepared statement table closes move here in Part 2d)
    pub fn close(&mut self) -> Result<(), Error> {
        self.session.close();
        Ok(())
    }

    /// Returns TopSQL statement statistics (`None` until TopSQL is ported).
    // go: TiDBContext.GetStmtStats L2 (TopSQL statement stats are not ported yet)
    pub fn get_stmt_stats(&self) -> Option<()> {
        None
    }
}

// glue: format tidb_parser::ParseError into a MySQL 1064/semantic tidb_base::Error
fn format_parse_error(sql: &str, err: ParseError) -> Error {
    match err {
        ParseError::Syntax { pos, .. } | ParseError::Lex { pos, .. } => {
            let safe_pos = pos.min(sql.len());
            let line = sql[..safe_pos].matches('\n').count() + 1;
            let near: String = sql.get(safe_pos..).unwrap_or("").chars().take(80).collect();
            let msg = format!(
                "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line {line} column {pos} near \"{near}\" "
            );
            tidb_base::terror::ClassParser.synthesize(tidb_base::errno::ErrParse, msg)
        }
        ParseError::Semantic(d) if d.code != 0 => {
            tidb_base::terror::ClassParser.synthesize(d.code, d.msg)
        }
        ParseError::Semantic(d) => {
            tidb_base::terror::ClassParser.synthesize(tidb_base::errno::ErrParse, d.msg)
        }
    }
}

#[async_trait]
impl QueryCtx for TiDBContext {
    // glue: QueryCtx.status
    fn status(&self) -> u16 {
        self.session.vars().status()
    }

    // glue: QueryCtx.last_message
    fn last_message(&self) -> String {
        self.session.vars().stmt_ctx().get_message()
    }

    // glue: QueryCtx.affected_rows
    fn affected_rows(&self) -> u64 {
        self.session.vars().stmt_ctx().affected_rows()
    }

    // glue: QueryCtx.last_insert_id
    fn last_insert_id(&self) -> u64 {
        self.session.vars().stmt_ctx().last_insert_id()
    }

    // glue: QueryCtx.warnings
    fn warnings(&self) -> Vec<SQLWarn> {
        self.get_warnings()
    }

    // glue: QueryCtx.warning_count
    fn warning_count(&self) -> u16 {
        self.warning_count()
    }

    // glue: QueryCtx.max_allowed_packet
    fn max_allowed_packet(&self) -> u64 {
        self.session.vars().max_allowed_packet
    }

    // glue: QueryCtx.connection_id
    fn connection_id(&self) -> u64 {
        self.session.vars().connection_id
    }

    // glue: QueryCtx.session_alias
    fn session_alias(&self) -> String {
        self.session.vars().session_alias.clone()
    }

    // glue: QueryCtx.enable_redact_log
    fn enable_redact_log(&self) -> String {
        self.session.vars().enable_redact_log.clone()
    }

    // glue: QueryCtx.original_sql
    fn original_sql(&self) -> String {
        self.session.vars().stmt_ctx().original_sql.clone()
    }

    // glue: QueryCtx.set_connection_status
    fn set_connection_status(&mut self, status: i32) {
        self.session.vars_mut().connection_status = status;
    }

    // glue: QueryCtx.add_in_packet_bytes
    fn add_in_packet_bytes(&self, bytes: u64) {
        self.session
            .vars()
            .in_packet_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    // glue: QueryCtx.add_out_packet_bytes
    fn add_out_packet_bytes(&self, bytes: u64) {
        self.session
            .vars()
            .out_packet_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    // glue: QueryCtx.get_character_set_results
    fn get_character_set_results(&mut self) -> Result<String, Error> {
        self.session
            .vars_mut()
            .get_session_or_global_system_var("character_set_results")
    }

    // glue: QueryCtx.get_character_set_client
    fn get_character_set_client(&mut self) -> Result<String, Error> {
        self.session
            .vars_mut()
            .get_session_or_global_system_var("character_set_client")
    }

    // glue: QueryCtx.set_client_capability
    fn set_client_capability(&mut self, capability: u32) {
        self.session.set_client_capability(capability);
    }

    // glue: QueryCtx.set_collation
    fn set_collation(&mut self, co_id: i32) -> Result<(), Error> {
        self.session.set_collation(co_id)
    }

    // glue: QueryCtx.set_session_manager
    fn set_session_manager(&mut self, sm: Option<Arc<dyn SessionManager>>) {
        self.session.set_session_manager(sm);
    }

    // glue: QueryCtx.show_process
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        self.session.show_process()
    }

    // glue: QueryCtx.sql_killer
    fn sql_killer(&self) -> Arc<SqlKiller> {
        self.session.sql_killer()
    }

    // glue: QueryCtx.parse
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let vars = self.session.vars();
        let opts = ParseOptions {
            window_functions: vars.enable_window_function,
            sql_mode: SQLMode(vars.sql_mode),
        };
        let out = tidb_parser::parse(sql, &opts).map_err(|e| format_parse_error(sql, e))?;
        let warns = out
            .warnings
            .into_iter()
            .map(|d| SQLWarn {
                level: WarnLevelWarning.into(),
                err: if d.code != 0 {
                    tidb_base::terror::ClassParser.synthesize(d.code, d.msg)
                } else {
                    tidb_base::errors::new(d.msg)
                },
            })
            .collect();
        let stmts = out
            .stmts
            .into_iter()
            .map(|node| QueryStmt {
                node: Box::new(node),
                raw_sql: sql.to_owned(),
            })
            .collect();
        Ok((stmts, warns))
    }

    // glue: QueryCtx.execute_stmt delegating to TiDBContext::execute_stmt
    async fn execute_stmt(
        &mut self,
        stmt: QueryStmt,
    ) -> Result<Option<Box<dyn driver::ResultSet>>, Error> {
        let rs = TiDBContext::execute_stmt(self, stmt).await?;
        Ok(rs.map(|r| Box::new(r) as Box<dyn driver::ResultSet>))
    }

    // glue: QueryCtx.close
    fn close(&mut self) -> Result<(), Error> {
        TiDBContext::close(self)
    }

    // glue: QueryCtx.as_tidb_session
    fn as_tidb_session(&self) -> Option<&Session> {
        Some(&self.session)
    }

    // glue: QueryCtx.as_tidb_session_mut
    fn as_tidb_session_mut(&mut self) -> Option<&mut Session> {
        Some(&mut self.session)
    }

    // glue: QueryCtx.as_any
    fn as_any(&self) -> &dyn Any {
        self
    }

    // glue: QueryCtx.as_any_mut
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

#[async_trait]
impl driver::ResultSet for crate::resultset::ResultSet {
    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::new_chunk
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        crate::resultset::ResultSet::new_chunk(self)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::next
    async fn next(&mut self, ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::next(self, se, req).await
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::finish
    async fn finish(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::finish(self, se).await
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::close
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let se = ctx.as_tidb_session_mut().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::close(self, se).await
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::is_closed
    fn is_closed(&self) -> bool {
        crate::resultset::ResultSet::is_closed(self)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::columns
    fn columns<'a>(&'a mut self, ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::columns(self, se)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::field_types
    fn field_types(&mut self, ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::field_types(self, se)
    }

    // glue: driver::ResultSet bridge for crate::resultset::ResultSet::try_detach
    fn try_detach(&mut self, ctx: &dyn QueryCtx) -> Result<bool, Error> {
        let se = ctx.as_tidb_session().ok_or_else(|| {
            tidb_base::errors::new(
                "TiDBResultSet requires a QueryCtx backed by tidb_session::Session",
            )
        })?;
        crate::resultset::ResultSet::try_detach(self, se)
    }
}
