//! go-file: pkg/server/driver.go
//!
//! Async protocol-execution traits (`IDriver`, `QueryCtx`, `PreparedStatement`, and `ResultSet`)
//! decoupling the MySQL wire connection (`ClientConn`) from both the layered `TiDBContext`
//! and the coexistence-period `PocSessionCtx`.

use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::contextutil::SQLWarn;
use tidb_base::tls::TlsConnectionState;
use tidb_chunk::chunk::Chunk;
use tidb_execdetails::ppcpuusage::SQLCPUUsages;
use tidb_expression::param::BinaryParam;
pub use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::Tracker;
use tidb_parser::ast::Stmt;
pub use tidb_parser::auth::UserIdentity;
use tidb_parser::types::FieldType;
use tidb_runtime::cancel::KillCancel;
use tidb_session::Session;
pub use tidb_sessionctx::session_mgr::ProcessInfoSlot as QueryCtxProcessInfoSlot;
use tidb_sessionctx::session_mgr::{
    ProcessInfo, ProcessInfoSlot, SessionManager, SessionMdlState, TxnInfoProvider, TxnInfoSnapshot,
};
use tidb_sessionctx::variable::session_state::RelatedTableForMDL;
use tidb_sessiontxn::{StmtErrorAction, StmtErrorHandlePoint, error_action};

use crate::column::Info;
use crate::cursor::{CursorResultSet, CursorRowContainer};

/// One parsed SQL statement paired with its decoded UTF-8 SQL text, original wire bytes, and
/// parse-time client encoding.
#[derive(Debug)]
pub struct QueryStmt {
    pub node: Box<Stmt>,
    /// Decoded UTF-8 SQL text (for `OriginalSQL`, `ProcessInfo`, and logs).
    pub raw_sql: String,
    /// Original raw wire SQL bytes (for `SelectField` `Span` slicing, retries, and PoC fallback).
    /// Empty when built via [`QueryStmt::from_utf8`], in which case [`QueryStmt::orig_bytes`]
    /// falls back to `raw_sql.as_bytes()`.
    pub orig_bytes: Vec<u8>,
    /// Client encoding active when this statement was parsed.
    pub client_enc: tidb_parser::gocharset::encoding::Encoding,
}

impl QueryStmt {
    /// Constructs a `QueryStmt` from already-UTF-8 SQL text (used by UTF-8 unit tests and mocks).
    // glue: convenience constructor for UTF-8 QueryStmt callers
    pub fn from_utf8(node: Box<Stmt>, raw_sql: String) -> Self {
        Self {
            node,
            raw_sql,
            orig_bytes: Vec::new(),
            client_enc: tidb_parser::gocharset::encoding::Encoding::UTF8,
        }
    }

    /// Returns the raw SQL bytes for this statement, falling back to `raw_sql.as_bytes()` when
    /// `orig_bytes` was not populated.
    // glue: raw SQL byte accessor on QueryStmt
    pub fn orig_bytes(&self) -> &[u8] {
        if self.orig_bytes.is_empty() {
            self.raw_sql.as_bytes()
        } else {
            &self.orig_bytes
        }
    }
}

/// Factory interface that opens a per-connection query execution context.
#[async_trait]
pub trait IDriver: Send + Sync {
    /// Opens a query execution context for a newly accepted connection.
    // glue: async trait method for IDriver.OpenCtx
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        collation: u8,
        dbname: &str,
        tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error>;
}

/// Outcome of [`ResultSet::try_detach`] (`pkg/server/internal/resultset/resultset.go:41`).
pub enum TryDetachResult {
    /// Not detachable; caller may fall back to eager execution using the original result set.
    NotDetached,
    /// Detached into a session-independent result set (autocommit statement already finished).
    Detached(Box<dyn ResultSet>),
    /// Detached, but `finishStmt` failed; original result set is consumed and must not be reused.
    DetachedFinishFailed(Error),
}

/// Streaming row source returned by statement execution.
///
/// Methods receive the owning [`QueryCtx`] per call so implementations backed by
/// `tidb_session::Session` borrow the session directly with zero `Arc<Mutex<_>>`
/// overhead and zero borrow conflicts with `ClientConn`'s transport state.
#[async_trait]
pub trait ResultSet: Send {
    /// Allocates a new chunk matching the result set's column schema.
    // glue: trait method for ResultSet.NewChunk
    fn new_chunk(&mut self) -> Result<Chunk, Error>;

    /// Reuses a connection-cached chunk if compatible with this result set's schema and
    /// initial capacity, otherwise falls back to [`Self::new_chunk`] (#1415).
    // glue: per-connection result chunk reuse matching Go clientConn.chunkAlloc
    fn reuse_or_new_chunk(&mut self, cached: &mut Option<Chunk>) -> Result<Chunk, Error> {
        let _ = cached.take();
        self.new_chunk()
    }

    /// Fetches the next batch of rows into `req` (0 rows signals end of stream).
    // glue: async trait method for ResultSet.Next
    async fn next(&mut self, ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error>;

    /// Finalizes statement execution after all rows have been read.
    // glue: async trait method for ResultSet.Finish
    async fn finish(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error>;

    /// Closes the result set and releases its underlying resources.
    // glue: async trait method for ResultSet.Close
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error>;

    /// Returns whether `close` has already been called.
    // glue: trait method for ResultSet.IsClosed
    fn is_closed(&self) -> bool;

    /// Returns the protocol column metadata for this result set.
    // glue: trait method for ResultSet.Columns
    fn columns<'a>(&'a mut self, ctx: &dyn QueryCtx) -> Result<&'a [Info], Error>;

    /// Returns the protocol column metadata as a shared `Arc<Vec<Info>>` (`rs-native-opt`, #658).
    // glue: zero-clone Arc accessor for ResultSet::columns
    fn columns_arc(&mut self, ctx: &dyn QueryCtx) -> Result<Arc<Vec<Info>>, Error> {
        Ok(Arc::new(self.columns(ctx)?.to_vec()))
    }

    /// Returns per-`PlanCacheValue` cached column metadata and pre-serialized wire-packet cache,
    /// if this result set came from an eligible cached plan (`rs-native-opt`, #658).
    // glue: optional pre-serialized ColumnDefinition41 wire cache accessor (#658)
    fn cached_column_meta(
        &mut self,
        _ctx: &dyn QueryCtx,
    ) -> Result<Option<Arc<crate::column::CachedColumnMeta>>, Error> {
        Ok(None)
    }

    /// Returns the underlying parser `FieldType`s of the result columns.
    // glue: trait method for ResultSet.FieldTypes
    fn field_types(&mut self, ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error>;

    /// Invoked after `COM_STMT_FETCH` completes a batch (Go `FetchNotifier.OnFetchReturned`).
    // glue: FetchNotifier hook on ResultSet
    fn on_fetch_returned(&mut self, _ctx: &mut dyn QueryCtx) {}

    /// Downcasts to [`CursorResultSet`] when this result set is a server-side cursor.
    // glue: Go type assertion `rs.(resultset.CursorResultSet)` in writeResultSet
    fn as_cursor_mut(&mut self) -> Option<&mut dyn CursorResultSet> {
        None
    }

    /// Attempts to detach this result set from the session for lazy cursor fetch
    /// (`pkg/server/internal/resultset/resultset.go:41`).
    // glue: trait method for ResultSet.TryDetach
    async fn try_detach(&mut self, _ctx: &mut dyn QueryCtx) -> Result<TryDetachResult, Error> {
        Ok(TryDetachResult::NotDetached)
    }

    /// Returns a direct materialized row serializer when rows are already in memory, skipping
    /// intermediate `Chunk` allocation and extra `next()` round trips.
    // glue: optional zero-chunk fast path for pre-materialized result sets
    fn as_direct_row_source(&mut self) -> Option<&mut dyn DirectRowSource> {
        None
    }
}

/// Optional zero-chunk wire serializer for pre-materialized result sets.
pub trait DirectRowSource: Send {
    /// Returns the protocol column metadata slice without cloning.
    // glue: direct column metadata accessor
    fn columns(&self) -> &[Info];

    /// Returns the total number of materialized rows.
    // glue: direct row count accessor
    fn num_rows(&self) -> usize;

    /// Appends one wire-formatted row (`binary = true` for binary protocol, `false` for text)
    /// into `buf`.
    // glue: direct row serializer avoiding Chunk materialization
    fn write_row(
        &self,
        row_idx: usize,
        binary: bool,
        buf: &mut Vec<u8>,
        encoder: Option<&mut crate::column::ResultEncoder>,
    ) -> Result<(), Error>;

    /// Releases stored rows and marks the owning result set closed.
    // glue: direct materialized state cleanup
    fn clear_closed(&mut self);
}

/// Interface for managing a MySQL binary-protocol prepared statement.
#[async_trait]
pub trait PreparedStatement: Send {
    /// Returns the statement ID.
    // glue: interface method PreparedStatement.ID
    fn id(&self) -> u32;

    /// Executes the prepared statement with raw binary-protocol arguments, evaluated inside the
    /// session after `reset_context_of_stmt` using the statement's `TypeContext`.
    // glue: interface method PreparedStatement.Execute
    async fn execute(
        &mut self,
        ctx: &mut dyn QueryCtx,
        args: Vec<BinaryParam>,
    ) -> Result<Option<Box<dyn ResultSet>>, Error>;

    /// Executes the prepared statement borrowing `args`, avoiding cloning `Vec<BinaryParam>`
    /// when the underlying engine consumes slices directly.
    // glue: borrow-friendly PreparedStatement.Execute fast path
    async fn execute_ref(
        &mut self,
        ctx: &mut dyn QueryCtx,
        args: &[BinaryParam],
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        self.execute(ctx, args.to_vec()).await
    }

    /// Returns whether `COM_STMT_EXECUTE` needs `reset(ctx)` (bound long data, active cursor, or
    /// engine-side reset state).
    // glue: fast check avoiding boxed async reset future when nothing needs resetting
    fn needs_reset(&self, _ctx: &dyn QueryCtx) -> bool {
        true
    }

    /// Appends `COM_STMT_SEND_LONG_DATA` bytes to `param_id`.
    // glue: interface method PreparedStatement.AppendParam
    fn append_param(
        &mut self,
        ctx: &dyn QueryCtx,
        param_id: usize,
        data: &[u8],
    ) -> Result<(), Error>;

    /// Verifies accumulated long data does not exceed `max_allowed_packet` or memory quota.
    // glue: interface method PreparedStatement.CheckLongDataSize
    fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error>;

    /// Returns the number of parameter placeholders.
    // glue: interface method PreparedStatement.NumParams
    fn num_params(&self) -> usize;

    /// Returns currently bound long-data parameter buffers.
    // glue: interface method PreparedStatement.BoundParams
    fn bound_params(&self) -> &[Option<Vec<u8>>];

    /// Records the parameter type bytes received on `COM_STMT_EXECUTE`.
    // glue: interface method PreparedStatement.SetParamsType
    fn set_params_type(&mut self, params_type: Vec<u8>);

    /// Returns the recorded parameter type bytes.
    // glue: interface method PreparedStatement.GetParamsType
    fn get_params_type(&self) -> &[u8];

    /// Stores a cursor result set for subsequent `COM_STMT_FETCH` calls.
    // glue: interface method PreparedStatement.StoreResultSet
    fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>);

    /// Returns the stored cursor result set, if any.
    // glue: interface method PreparedStatement.GetResultSet
    fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)>;

    /// Takes ownership of the stored cursor result set temporarily (e.g., during `COM_STMT_FETCH`).
    // glue: borrow-friendly checkout for CursorResultSet during write_result_set
    fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>>;

    /// Resets bound parameters and closes any active cursor state.
    // glue: interface method PreparedStatement.Reset
    async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error>;

    /// Closes the prepared statement and frees all associated resources.
    // glue: interface method PreparedStatement.Close
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error>;

    /// Returns whether this statement currently has an active cursor.
    // glue: interface method PreparedStatement.GetCursorActive
    fn get_cursor_active(&self) -> bool;

    /// Sets whether this statement currently has an active cursor.
    // glue: interface method PreparedStatement.SetCursorActive
    fn set_cursor_active(&mut self, active: bool);

    /// Stores a materialized row container owned by an active cursor.
    // glue: interface method PreparedStatement.StoreRowContainer
    fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>);

    /// Returns the stored row container, if any.
    // glue: interface method PreparedStatement.GetRowContainer
    fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>>;

    /// Returns the original SQL text of this prepared statement.
    // glue: accessor for handle_stmt_fetch SetProcessInfo
    fn sql(&self) -> &str;

    /// Returns the statement ID stored in `SessionVars.prepared_stmts` when backed by
    /// `tidb_session::Session` (`None` for PoC-only statements).
    // glue: maps protocol statement ID to SessionVars.prepared_stmts key
    fn cache_stmt_id(&self) -> Option<u32> {
        Some(self.id())
    }

    /// For a PoC-only fallback statement (`cache_stmt_id().is_none()`) not registered in
    /// `SessionVars.state.prepared_stmts`, returns its prepare-time default database so
    /// `TiDBContext::encode_session_states_for` can encode it in Go's `PreparedStmtInfo` format
    /// instead of failing session migration with `prepared statement <id> not found`.
    // glue: prepare-time default DB for PoC-only fallback statements during SessionStates encoding
    fn fallback_stmt_db(&self) -> Option<&str> {
        None
    }
}

/// Per-connection execution context used by [`crate::conn::ClientConn`].
#[async_trait]
pub trait QueryCtx: Send {
    /// Returns the MySQL server status bitmask (`SERVER_STATUS_*`).
    // glue: QueryCtx status accessor
    fn status(&self) -> u16;

    /// Returns the last statement's info message (`OK` packet info).
    // glue: QueryCtx last_message accessor
    fn last_message(&self) -> String;

    /// Returns the number of rows affected by the last statement.
    // glue: QueryCtx affected_rows accessor
    fn affected_rows(&self) -> u64;

    /// Returns the last insert ID generated by the last statement.
    // glue: QueryCtx last_insert_id accessor
    fn last_insert_id(&self) -> u64;

    /// Returns warnings collected on the current statement context.
    // glue: QueryCtx warnings accessor
    fn warnings(&self) -> Vec<SQLWarn>;

    /// Returns the count of warnings on the current statement context.
    // glue: QueryCtx warning_count accessor
    fn warning_count(&self) -> u16;

    /// Returns the live `@@session.max_allowed_packet` value.
    // glue: QueryCtx max_allowed_packet accessor
    fn max_allowed_packet(&self) -> u64;

    /// Returns the session's connection ID.
    // glue: QueryCtx connection_id accessor
    fn connection_id(&self) -> u64;

    /// Returns the session alias (`@@tidb_session_alias`) for structured logs.
    // glue: QueryCtx session_alias accessor
    fn session_alias(&self) -> String;

    /// Returns the active redaction mode (`@@tidb_redact_log`).
    // glue: QueryCtx enable_redact_log accessor
    fn enable_redact_log(&self) -> String;

    /// Updates `SessionVars.connection_status` alongside `ClientConn.status`.
    // glue: QueryCtx connection_status updater
    fn set_connection_status(&mut self, status: i32);

    /// Adds incoming packet bytes to `SessionVars.in_packet_bytes`.
    // glue: QueryCtx in_packet_bytes counter
    fn add_in_packet_bytes(&self, bytes: u64);

    /// Adds outgoing packet bytes to `SessionVars.out_packet_bytes`.
    // glue: QueryCtx out_packet_bytes counter
    fn add_out_packet_bytes(&self, bytes: u64);

    /// Reads `@@character_set_results` for `init_result_encoder`.
    // glue: QueryCtx character_set_results accessor
    fn get_character_set_results(&mut self) -> Result<String, Error>;

    /// Zero-alloc lookup of `@@character_set_results` when already cached (`None` falls back to
    /// [`Self::get_character_set_results`]).
    // glue: zero-alloc character_set_results lookup
    fn character_set_results_fast(&self) -> Option<&str> {
        None
    }

    /// Reads `@@character_set_client` for `init_input_encoder`.
    // glue: QueryCtx character_set_client accessor
    fn get_character_set_client(&mut self) -> Result<String, Error>;

    /// Zero-alloc lookup of `@@character_set_client` when already cached (`None` falls back to
    /// [`Self::get_character_set_client`]).
    // glue: zero-alloc character_set_client lookup
    fn character_set_client_fast(&self) -> Option<&str> {
        None
    }

    /// Zero-alloc lookup of `@@wait_timeout` in seconds (`None` falls back to [`Self::get_system_var`]).
    // glue: zero-alloc wait_timeout lookup
    fn fast_wait_timeout(&self) -> Option<u64> {
        None
    }

    /// Zero-alloc fast path for `ClientConn::add_metrics`; returns `true` when metrics were recorded.
    // glue: zero-alloc command metrics hook
    fn try_add_metrics(&self, _cmd: u8, _cost: std::time::Duration, _err: Option<&Error>) -> bool {
        false
    }

    /// Reads a global system variable (e.g. `default_authentication_plugin`, `init_connect`).
    // glue: QueryCtx get_global_system_var
    fn get_global_system_var(&self, name: &str) -> Result<String, Error>;

    /// Matches `(user, host)` against `mysql.user`, returning `(auth_user, auth_host)`.
    // glue: QueryCtx match_identity
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error>;

    /// Returns the authentication plugin configured for `(auth_user, auth_host)`.
    // glue: QueryCtx auth_plugin_for_user
    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error>;

    /// Authenticates `user` with `auth_data` and `salt` against the privilege manager.
    // glue: QueryCtx auth
    async fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error>;

    /// Re-authenticates an already-authenticated user without re-checking credentials
    /// (used by `COM_RESET_CONNECTION`).
    // glue: QueryCtx auth_without_verification
    fn auth_without_verification(&mut self, _user: &UserIdentity) -> bool {
        false
    }

    /// Records the client peer port string on the session.
    // glue: QueryCtx set_port
    fn set_port(&mut self, port: &str);

    /// Records the negotiated zstd compression level on the session.
    // glue: QueryCtx set_compression_level
    fn set_compression_level(&mut self, level: i32);

    /// Records the negotiated protocol compression algorithm on the session.
    // glue: QueryCtx set_compression_algorithm
    fn set_compression_algorithm(&mut self, alg: isize);

    /// Returns whether the authenticated user holds `CONNECTION_ADMIN` (or `SUPER`),
    /// skipping `init_connect` execution.
    // glue: QueryCtx has_connection_admin_priv
    fn has_connection_admin_priv(&self) -> bool;

    /// Sets the client's capability bitmask on the session.
    // glue: QueryCtx set_client_capability
    fn set_client_capability(&mut self, capability: u32);

    /// Applies the handshake collation ID to the session's charset/collation variables.
    // glue: QueryCtx set_collation
    fn set_collation(&mut self, co_id: i32) -> Result<(), Error>;

    /// Attaches or clears the server's `SessionManager`.
    // glue: QueryCtx set_session_manager
    fn set_session_manager(&mut self, sm: Option<Arc<dyn SessionManager>>);

    /// Returns the current `ProcessInfo` snapshot, if any.
    // glue: QueryCtx show_process
    fn show_process(&self) -> Option<Arc<ProcessInfo>>;

    /// Returns the shared `SqlKiller` handle for this connection/session.
    // glue: QueryCtx sql_killer accessor
    fn sql_killer(&self) -> Arc<SqlKiller>;

    /// Returns the resettable `KillCancel` paired with [`Self::sql_killer`].
    // glue: QueryCtx kill_cancel accessor for ConnControl registration
    fn kill_cancel(&self) -> KillCancel {
        let killer = self.sql_killer();
        KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle())
    }

    /// Returns whether `ClientConn` should install the non-blocking socket-liveness probe on
    /// `SqlKiller` during `execute_stmt` / `PreparedStatement::execute` even for non-DML
    /// statements (needed by `PocQueryCtx` when materializing buffered `SELECT`s before returning
    /// a `ResultSet`). Pure streaming `TiDBContext` keeps the default `false` (Go installs during
    /// `execute_stmt` only for autocommit non-txn DML and during `write_result_set` for `SELECT`).
    // glue: allows buffered QueryCtx (PocQueryCtx) to detect peer disconnect during SELECT execution
    fn check_connection_alive_during_execute(&self) -> bool {
        false
    }

    /// Returns the session's shared per-connection `ProcessInfo` slot for
    /// `ServerSessionManager`.
    // glue: QueryCtx process_info_slot accessor for ConnControl registration
    fn process_info_slot(&self) -> Arc<ProcessInfoSlot> {
        Arc::new(ProcessInfoSlot::empty())
    }

    /// Returns a lazy copy-on-read provider for [`TxnInfoSnapshot`] (`TIDB_TRX`),
    /// avoiding per-statement snapshot allocations on the query hot path.
    // glue: QueryCtx txn_info_provider accessor for ConnControl registration
    fn txn_info_provider(&self) -> Option<TxnInfoProvider> {
        None
    }

    /// Returns the session's live MDL state slots shared with `ServerSessionManager`.
    // glue: QueryCtx live_mdl_slots accessor for ConnControl registration
    fn live_mdl_slots(&self) -> Vec<Arc<parking_lot::Mutex<SessionMdlState>>> {
        Vec::new()
    }

    /// Advises `ClientConn::handle_query` on the next action after a statement error
    /// (`sessiontxn.GetTxnManager(sctx).OnStmtErrorForNextAction`).
    // glue: QueryCtx on_stmt_error_for_next_action (Go conn.go:1824)
    fn on_stmt_error_for_next_action(
        &mut self,
        _point: StmtErrorHandlePoint,
        err: Error,
    ) -> (StmtErrorAction, Result<(), Error>) {
        error_action(err)
    }

    /// Sets `SessionVars.RetryInfo.Retrying` around a transparent statement retry.
    // glue: QueryCtx set_retrying (Go conn.go:1831-1833)
    fn set_retrying(&mut self, _retrying: bool) {}

    /// Returns `SessionVars.RetryInfo.Retrying`.
    // glue: QueryCtx is_retrying accessor
    fn is_retrying(&self) -> bool {
        false
    }

    /// Parses one SQL string (possibly multi-statement) into AST statements and parser warnings.
    // glue: QueryCtx parse
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error>;

    /// Parses raw wire SQL bytes (possibly multi-statement) using the session's
    /// `character_set_client` / `character_set_connection` / `collation_connection` (`#582`).
    // glue: QueryCtx parse_bytes (raw wire entry point)
    fn parse_bytes(&mut self, sql: &[u8]) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let decoded = match std::str::from_utf8(sql) {
            Ok(s) => std::borrow::Cow::Borrowed(s),
            Err(_) => std::borrow::Cow::Owned(tidb_parser::go_utf8_replace_per_byte(sql)),
        };
        self.parse(&decoded)
    }

    /// Executes one parsed statement and optionally returns a streaming [`ResultSet`].
    // glue: QueryCtx execute_stmt
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error>;

    /// Executes one parsed statement with the original full query string passed to [`Self::parse`],
    /// preserving whole-query AST `Span` offsets on multi-statements and trimmed leading whitespace.
    // glue: QueryCtx execute_stmt_with_source
    async fn execute_stmt_with_source(
        &mut self,
        stmt: QueryStmt,
        _source_sql: &str,
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        self.execute_stmt(stmt).await
    }

    /// Executes one parsed statement with the original raw wire query bytes passed to
    /// [`Self::parse_bytes`], preserving raw-byte AST `Span` offsets on multi-statements and
    /// non-UTF-8 `character_set_client` payloads (`#582`).
    // glue: QueryCtx execute_stmt_with_source_bytes
    async fn execute_stmt_with_source_bytes(
        &mut self,
        stmt: QueryStmt,
        source_bytes: &[u8],
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        match std::str::from_utf8(source_bytes) {
            Ok(s) => self.execute_stmt_with_source(stmt, s).await,
            Err(_) => self.execute_stmt(stmt).await,
        }
    }

    /// Closes the underlying session and releases its resources.
    // glue: QueryCtx close
    fn close(&mut self) -> Result<(), Error>;

    /// Returns the authenticated `UserIdentity`, if any (`SessionVars.user`).
    // glue: QueryCtx user accessor
    fn user(&self) -> Option<UserIdentity> {
        None
    }

    /// Returns the active resource group name (`SessionVars.resource_group_name`).
    // glue: QueryCtx resource_group_name accessor
    fn resource_group_name(&self) -> String {
        String::new()
    }

    /// Returns the client capability bitmask stored on `SessionVars`.
    // glue: QueryCtx client_capability accessor
    fn client_capability(&self) -> u32 {
        0
    }

    /// Returns whether the session is currently in a transaction (`SessionVars.in_txn()`).
    // glue: QueryCtx in_txn accessor
    fn in_txn(&self) -> bool {
        (self.status() & tidb_base::mysql::ServerStatusInTrans) > 0
    }

    /// Returns `@@tidb_idle_transaction_timeout` in seconds (`0` = disabled).
    // glue: QueryCtx idle_transaction_timeout accessor
    fn idle_transaction_timeout(&self) -> i64 {
        0
    }

    /// Returns a session system variable (`SessionVars.get_system_var`).
    // glue: QueryCtx get_system_var accessor
    fn get_system_var(&self, _name: &str) -> (String, bool) {
        (String::new(), false)
    }

    /// Returns `@@tidb_multi_statement_mode` (`0` = OFF, `1` = ON, `2` = WARN).
    // glue: QueryCtx multi_statement_mode accessor
    fn multi_statement_mode(&self) -> i64 {
        0
    }

    /// Sets `SessionVars.in_multi_stmts`.
    // glue: QueryCtx set_in_multi_stmts updater
    fn set_in_multi_stmts(&mut self, _in_multi: bool) {}

    /// Appends parser/command warnings to the current statement context.
    // glue: QueryCtx append_warnings updater
    fn append_warnings(&mut self, _warns: &[SQLWarn]) {}

    /// Detaches statement memory/disk trackers on execution error (`StmtCtx.DetachMemDiskTracker`).
    // glue: QueryCtx detach_mem_disk_tracker
    fn detach_mem_disk_tracker(&self) {}

    /// Returns readable transaction mode (`"OPTIMISTIC"` / `"PESSIMISTIC"`).
    // glue: QueryCtx readable_txn_mode accessor
    fn readable_txn_mode(&self) -> String {
        "OPTIMISTIC".to_owned()
    }

    /// Returns the active transaction `StartTS`, falling back to `StaleReadTs` when `0`.
    // glue: QueryCtx txn_timestamp accessor
    fn txn_timestamp(&self) -> u64 {
        0
    }

    /// Returns the current statement type label (`StmtCtx.StmtType`) for metrics.
    // glue: QueryCtx stmt_type accessor
    fn stmt_type(&self) -> String {
        String::new()
    }

    /// Returns the statement-level resource group name (`StmtCtx.ResourceGroupName`), if set.
    // glue: QueryCtx stmt_resource_group_name accessor
    fn stmt_resource_group_name(&self) -> String {
        self.resource_group_name()
    }

    /// Returns `(request_count, Option<processed_keys>)` from `StmtCtx.GetExecDetails()` for metrics.
    // glue: QueryCtx exec_details_metrics accessor
    fn exec_details_metrics(&self) -> (u64, Option<u64>) {
        (0, None)
    }

    /// Returns the database names touched by the current statement (Go `session.GetDBNames`).
    // glue: QueryCtx db_names accessor
    fn db_names(&self) -> Vec<String> {
        vec![String::new()]
    }

    /// Returns `true` when the last executed `COM_QUERY` was a DDL statement (`LastExecuteDDL`).
    // glue: QueryCtx is_last_execute_ddl accessor
    fn is_last_execute_ddl(&self) -> bool {
        false
    }

    /// Sets the active MySQL command byte (`SessionVars.command_value`).
    // glue: QueryCtx set_command_value updater
    fn set_command_value(&mut self, _cmd: u8) {}

    /// Updates `ProcessInfo` for the current command (`Session.SetProcessInfo`).
    // glue: QueryCtx set_process_info updater
    fn set_process_info(
        &mut self,
        _sql: &str,
        _t: std::time::SystemTime,
        _command: u8,
        _max_execution_time: u64,
    ) {
    }

    /// Resets `in_packet_bytes` and `out_packet_bytes` counters to `0` at dispatch exit.
    // glue: QueryCtx reset_packet_bytes
    fn reset_packet_bytes(&self) {}

    /// Called at dispatch exit after a `COM_QUERY` / `COM_STMT_EXECUTE` response was written
    /// (also after errors); `total` is the time since the command packet was read. Also called
    /// by `ClientConn::use_db_bytes` once its `USE` ran (the handshake's database,
    /// `COM_INIT_DB`, `COM_RESET_CONNECTION`), with `total` the time since it started. The PoC
    /// fallback session releases the statement's metadata-lock entry here and records its
    /// statement metrics, as the retired `tidb-mysql-protocol` engine did through
    /// `SessionHandler::command_done` (#729).
    // glue: QueryCtx command_done hook (no Go counterpart: the ported session has no PoC state)
    fn command_done(&mut self, _total: std::time::Duration) {}

    /// Stores connection metadata (`SessionVars.connection_info`) on reset/change-user.
    // glue: QueryCtx set_connection_info updater
    fn set_connection_info(
        &mut self,
        _info: tidb_sessionctx::variable::session_methods::ConnectionInfo,
    ) {
    }

    /// Returns column definitions (including default values) for `COM_FIELD_LIST`.
    // glue: QueryCtx field_list
    async fn field_list(&mut self, table: &str) -> Result<Vec<Info>, Error> {
        Err(tidb_infoschema::error::ErrTableNotExists
            .fast_gen_by_args(tidb_base::go_args!("", table.to_owned())))
    }

    /// Prepares a binary-protocol SQL statement, returning `(stmt_id, columns, params)`.
    // glue: QueryCtx prepare
    async fn prepare(&mut self, _sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        Err(tidb_base::terror::ClassServer.synthesize(
            tidb_base::errno::ErrNotSupportedYet,
            "prepared statements not supported on this context",
        ))
    }

    /// Prepares a binary-protocol SQL statement from raw wire bytes (`#582`).
    // glue: QueryCtx prepare_bytes (raw wire entry point)
    async fn prepare_bytes(&mut self, sql: &[u8]) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        let decoded = match std::str::from_utf8(sql) {
            Ok(s) => std::borrow::Cow::Borrowed(s),
            Err(_) => std::borrow::Cow::Owned(tidb_parser::go_utf8_replace_per_byte(sql)),
        };
        self.prepare(&decoded).await
    }

    /// Looks up a prepared statement by ID without removing it.
    // glue: QueryCtx get_statement
    fn get_statement(&self, _stmt_id: u32) -> Option<&dyn PreparedStatement> {
        None
    }

    /// Temporarily removes a prepared statement by ID so `ClientConn` can mutate both
    /// the statement and `QueryCtx` without aliasing borrows.
    // glue: QueryCtx take_statement
    fn take_statement(&mut self, _stmt_id: u32) -> Option<Box<dyn PreparedStatement>> {
        None
    }

    /// Restores a previously checked-out prepared statement into the context.
    // glue: QueryCtx put_statement
    fn put_statement(&mut self, _stmt: Box<dyn PreparedStatement>) {}

    /// Sets or clears a `SERVER_STATUS_*` flag bit (e.g. `ServerStatusCursorExists`).
    // glue: QueryCtx set_status_flag
    fn set_status_flag(&mut self, _flag: u16, _on: bool) {}

    /// Returns the session memory tracker (`SessionVars.mem_root`), if available.
    // glue: QueryCtx mem_tracker accessor
    fn mem_tracker(&self) -> Option<Arc<Tracker>> {
        None
    }

    /// Returns `@@tidb_mem_quota_query` (`<= 0` means unlimited).
    // glue: QueryCtx mem_quota_query accessor
    fn mem_quota_query(&self) -> i64 {
        -1
    }

    /// Returns `@@tidb_init_chunk_size`.
    // glue: QueryCtx init_chunk_size accessor
    fn init_chunk_size(&self) -> usize {
        32
    }

    /// Returns `@@tidb_max_chunk_size`.
    // glue: QueryCtx max_chunk_size accessor
    fn max_chunk_size(&self) -> usize {
        1024
    }

    /// Returns `@@tidb_enable_lazy_cursor_fetch`.
    // glue: QueryCtx enable_lazy_cursor_fetch accessor
    fn enable_lazy_cursor_fetch(&self) -> bool {
        false
    }

    /// Prepares session state at the start of `COM_STMT_FETCH` (resetting start time,
    /// warnings, and error/warning counters; Go `conn_stmt.go:505-514`).
    // glue: QueryCtx prepare_for_stmt_fetch
    fn prepare_for_stmt_fetch(&mut self) {}

    /// `cc.ctx.GetSessionVars().SetAlloc(alloc)`: lends the connection's chunk allocator to
    /// the session for the command. A context without session variables has nothing to set.
    // glue: QueryCtx access to SessionVars.SetAlloc
    fn set_alloc(&mut self, _alloc: Option<Arc<dyn tidb_chunk::alloc::Allocator>>) {}

    /// `cc.ctx.GetSessionVars().ClearAlloc(alloc, hasErr)`: takes the chunk allocator back from
    /// the session (with `hasErr`, `alloc` gets a new allocator). A context without session
    /// variables has nothing to clear.
    // glue: QueryCtx access to SessionVars.ClearAlloc
    fn clear_alloc(
        &mut self,
        _alloc: Option<&mut Arc<dyn tidb_chunk::alloc::Allocator>>,
        _has_err: bool,
    ) {
    }

    /// Borrows the underlying layered `tidb_session::Session`, when backed by one.
    // glue: zero-lock Session borrow for TiDBResultSet
    fn as_tidb_session(&self) -> Option<&Session> {
        None
    }

    /// Mutably borrows the underlying layered `tidb_session::Session`, when backed by one.
    // glue: zero-lock mutable Session borrow for TiDBResultSet
    fn as_tidb_session_mut(&mut self) -> Option<&mut Session> {
        None
    }

    /// Returns `mysql.user.max_user_connections` for `(auth_user, auth_host)` via
    /// `PrivilegeManager::get_user_resources` (default `0` = inherit global `@@max_user_connections`).
    // glue: QueryCtx get_user_resources
    fn get_user_resources(&self, _auth_user: &str, _auth_host: &str) -> Result<i64, Error> {
        Ok(0)
    }

    /// Returns the shared `SQLCPUUsages` handle for `Server::UpdateProcessCPUTime` and Top SQL
    /// per-statement `Tidb_cpu_time` accounting.
    // glue: QueryCtx sql_cpu_usages accessor
    fn sql_cpu_usages(&self) -> Option<Arc<SQLCPUUsages>> {
        self.as_tidb_session()
            .map(|se| Arc::clone(&se.vars().sql_cpu_usages))
    }

    /// Returns a snapshot of the active transaction for `Server::ShowTxnList` (`TIDB_TRX`).
    // glue: QueryCtx txn_info_snapshot accessor
    fn txn_info_snapshot(&self) -> Option<TxnInfoSnapshot> {
        None
    }

    /// Returns the session's `RelatedTableForMDL` map (if allocated) for `CheckOldRunningTxn`.
    // glue: QueryCtx related_table_for_mdl accessor
    fn related_table_for_mdl(&self) -> Option<RelatedTableForMDL> {
        None
    }

    /// Returns whether this session is in restricted SQL mode (exempt from MDL blocking).
    // glue: QueryCtx in_restricted_sql accessor
    fn in_restricted_sql(&self) -> bool {
        false
    }

    /// Syncs server-layer binary prepared statement metadata (`param_types`, `bound_params`,
    /// `cursor_active`) into `SessionVars` before executing `SHOW SESSION_STATES` (including an
    /// optional currently checked-out statement when `SHOW SESSION_STATES` itself runs via
    /// `COM_STMT_EXECUTE`).
    // glue: server-layer binary prepared stmt sync for TiDBContext.EncodeSessionStates
    fn sync_binary_prepared_stmts_for_session_states(
        &mut self,
        _active: Option<&dyn PreparedStatement>,
    ) {
    }

    /// Clears transient server-layer binary prepared statement metadata after `SHOW SESSION_STATES`.
    // glue: clear transient binary prepared stmt sync after SHOW SESSION_STATES
    fn clear_binary_prepared_stmts_for_session_states(&mut self) {}

    /// Downcast hook for driver-specific adapters (such as `PocSessionCtx`).
    // glue: Any downcast hook
    fn as_any(&self) -> &dyn Any;

    /// Mutable downcast hook for driver-specific adapters (such as `PocSessionCtx`).
    // glue: mutable Any downcast hook
    fn as_any_mut(&mut self) -> &mut dyn Any;
}
