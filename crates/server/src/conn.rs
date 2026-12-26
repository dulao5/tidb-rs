//! go-file: pkg/server/conn.go
//!
//! MySQL client connection transport, packet/response helpers (`readPacket`, `writePacket`,
//! `flush`, `writeOK`, `writeOkWith`, `writeError`, `writeEOF`), streaming result-set writing
//! (`writeResultSet`, `writeChunks`, `writeColumnInfo`), connection status CAS, and SQL killer
//! liveness probes.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Once};
use std::time::{Duration, Instant, SystemTime};

use tidb_base::contextutil::{SQLWarn, WarnLevelWarning};
use tidb_base::gofmt::Arg;
use tidb_base::tls::TlsConnectionState;
use tidb_base::{Error, errno, errors, go_args, mysql, terror};
use tidb_execdetails::execdetails::StmtExecDetails;
use tidb_expression::param::BinaryParam;
use tidb_memory::sqlkiller::{AliveFn, QueryInterrupted, SqlKiller};
use tidb_parser::ast;
use tidb_parser::auth::UserIdentity;
use tidb_runtime::admission::Token;
use tidb_runtime::cancel::ChildToken;
use tidb_session::Session;
use tidb_sessionctx::variable::names::InitConnect;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::statusvar::{Statistics, StatusValue, register_statistics};
use tidb_sessionctx::variable::tidb_defs::{
    DefHostname, DefMaxAllowedPacket, DefWaitTimeout, DefaultAuthPlugin,
};
use tidb_sessionctx::variable::varsutil::{OffInt, OnInt};
use tidb_sessionctx::variable::{ScopeFlag, ScopeSession};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::buffered_read_conn::BufferedReadConn;
use crate::column::{Info, ResultEncoder, dump_binary_row, dump_text_row};
use crate::driver::{self, QueryCtx, QueryStmt};
use crate::dump;
use crate::err::{
    ErrAccessDenied, ErrAccessDeniedNoPassword, ErrMultiStatementDisabled,
    ErrNewAbortingConnection, ErrNotSupportedAuthMode, ErrSecureTransportRequired,
    ErrServerShutdown,
};
use crate::movable_socket::SocketMover;
use crate::packetio::{PacketIO, is_eof_error};
use crate::parse::{self, Response41};
use crate::resultset::ResultSet as TiDBResultSet;
use crate::server::Server;
use crate::session_mgr::ConnControl;
use crate::shadow::{
    COM_SHADOW_EXEC, DigestPacketSink, ShadowCompareHandler, ShadowEnvelopeHeader,
    ShadowExecConfig, ShadowExecInput, default_shadow_digest_verdict, format_sql_state,
    is_shadow_read_stmt, shadow_unsupported_error,
};
use crate::tls::{RewindDuplex, TlsServerConfig, extract_tls_connection_state};
use crate::util::{InputDecoder, length_encoded_int_size, parse_null_term_string};

/// Connection status: actively dispatching / executing a command.
pub const CONN_STATUS_DISPATCHING: i32 = 0;
/// Connection status: idle and waiting to read the next client packet.
pub const CONN_STATUS_READING: i32 = 1;
/// Connection status: closed by server (`variable.ConnStatusShutdown`).
pub const CONN_STATUS_SHUTDOWN: i32 = 2;
/// Connection status: notified by server (`KILL CONNECTION` / drain) to close.
pub const CONN_STATUS_WAIT_SHUTDOWN: i32 = 3;

/// Zero-alloc RAII guard toggling `SqlKiller` connection-alive probing on enter/drop
/// without per-query `ArcSwapOption::store` cross-core coordination (D16.1 Item 1, `rs-native-opt`).
pub(crate) struct ConnectionAliveGuard {
    killer: Arc<SqlKiller>,
    prev_enabled: bool,
}

impl Drop for ConnectionAliveGuard {
    // glue: restore alive_probe_enabled flag on exit, error, cancel, or unwind
    fn drop(&mut self) {
        if !self.prev_enabled {
            self.killer.set_alive_probe_enabled(false);
        }
    }
}

/// RAII guard restoring `SqlKiller.in_write_result_set`, finish callback, and connection-alive
/// probe on drop.
struct WriteResultGuard {
    killer: Arc<SqlKiller>,
    _alive_guard: ConnectionAliveGuard,
}

impl Drop for WriteResultGuard {
    // glue: restore in_write_result_set, finish callback, and alive probe on exit, cancel, or unwind
    fn drop(&mut self) {
        self.killer.clear_finish_func();
        self.killer
            .in_write_result_set
            .store(false, Ordering::SeqCst);
    }
}

/// RAII guard ensuring `SqlKiller::reset` and statement-admission token release run on normal
/// exit, error, cancellation, or unwind during `ClientConn::dispatch`.
struct DispatchGuard {
    limiter: Option<tidb_runtime::admission::TokenLimiter>,
    token: Option<Token>,
    killer: Option<Arc<SqlKiller>>,
}

impl Drop for DispatchGuard {
    // glue: release token and reset SqlKiller at dispatch exit
    fn drop(&mut self) {
        if let Some(killer) = self.killer.take() {
            killer.reset();
        }
        if let (Some(limiter), Some(tok)) = (self.limiter.take(), self.token.take()) {
            limiter.put(tok);
            tidb_metrics::token_released();
        }
    }
}
/// Represents a MySQL client connection and its protocol transport state.
pub struct ClientConn {
    pub(crate) pkt: Option<PacketIO>,
    buf_read_conn: Option<Arc<BufferedReadConn>>,
    /// Lets the socket follow the connection to another thread.
    pub(crate) socket_mover: Option<SocketMover>,
    pub(crate) server: Option<Arc<Server>>,
    capability: u32,
    pub(crate) connection_id: u64,
    pub(crate) user: String,
    pub(crate) dbname: Vec<u8>,
    pub(crate) salt: [u8; 20],
    last_packet: Vec<u8>,
    pub(crate) ctx: Option<Box<dyn QueryCtx>>,
    pub(crate) attrs: HashMap<String, String>,
    pub(crate) peer_host: String,
    pub(crate) peer_port: String,
    pub(crate) server_host: String,
    status: Arc<AtomicI32>,
    in_txn: Arc<AtomicBool>,
    last_code: u16,
    collation: u8,
    last_active: Instant,
    pub(crate) auth_plugin: String,
    pub(crate) is_unix_socket: bool,
    pub(crate) socket_cred_uid: Option<u32>,
    pub(crate) pp_enabled: bool,
    pub(crate) tls_state: Option<Arc<TlsConnectionState>>,
    pub(crate) rs_encoder: Option<ResultEncoder>,
    pub(crate) input_decoder: Option<InputDecoder>,
    input_decoder_charset: String,
    pub(crate) write_buf: Vec<u8>,
    /// Reusable result chunk cached across statements on this connection (matches Go
    /// `clientConn.chunkAlloc` recycling `writeChunks`'s `req` chunk across queries, #1415).
    pub(crate) result_chunk: Option<tidb_chunk::chunk::Chunk>,
    pub(crate) stmt_args: Vec<BinaryParam>,
    /// chunkAlloc: the connection's chunk allocator, lent to the session per command
    /// (`SetAlloc` / `ClearAlloc`).
    pub(crate) chunk_alloc: Arc<dyn tidb_chunk::alloc::Allocator>,
    cached_alive_probe: Option<Arc<AliveFn>>,
    installed_alive_killer_ptr: usize,
    reusable_dispatch_cancel: Option<CancellationToken>,
    fallback_finish_cancel: Option<Arc<ChildToken>>,
    conn_ctrl_static_synced: AtomicBool,
    conn_ctrl_shares_process_info: AtomicBool,
    conn_ctrl_has_txn_provider: AtomicBool,
    conn_ctrl_had_txn_state: AtomicBool,
    /// Per-statement cancellation token checked at packet boundaries during streaming writes.
    finish_cancel: Option<Arc<ChildToken>>,
    /// Per-connection shutdown token attached to `PacketIO` for `KILL CONNECTION`.
    conn_shutdown: Option<ChildToken>,
    /// Per-connection flag marking that `KILL CONNECTION` requested loop exit after cleanup
    /// (shared with [`ConnControl::wait_shutdown`] across `ctx` swaps).
    wait_shutdown: Arc<AtomicBool>,
    /// Per-dispatch cancellation token cancelled by `cancel_dispatch`.
    dispatch_cancel: Arc<parking_lot::RwLock<Option<CancellationToken>>>,
    /// Shared per-connection control handle registered in `ServerSessionManager`.
    conn_ctrl: Option<Arc<ConnControl>>,
    /// Key counted in `Server::user_resource` (`user.String()`, Go `countedUser`).
    counted_user: String,
    /// Ensures `close_conn` runs at most once (Go `closeOnce`).
    closed: AtomicBool,
    /// Set to `true` before notifying [`Self::quit`] when `ClientConn::run` exits.
    quit_done: Arc<AtomicBool>,
    /// Notified when `ClientConn::run` exits (Go `close(cc.quit)`).
    quit: Arc<Notify>,
    /// Optional per-connection override for opt-in `COM_SHADOW_EXEC (0xf8)` config.
    shadow_exec_override: Option<ShadowExecConfig>,
    /// Optional per-connection override for [`ShadowCompareHandler`].
    shadow_handler_override: Option<Arc<dyn ShadowCompareHandler>>,
    /// Active zero-wire-output digest sink while dispatching a `COM_SHADOW_EXEC` envelope.
    pub(crate) shadow_sink: Option<Box<DigestPacketSink>>,
    /// Optional OS username override for `auth_socket` unit tests (Go `mockOSUserForAuthSocketTest`).
    #[cfg(test)]
    mock_os_user: Option<String>,
}

// glue: generate a 20-byte MySQL handshake salt matching Go fastrand.Buf(20) (bytes in 1..=126 excluding '$')
fn generate_handshake_salt() -> [u8; 20] {
    let mut raw = [0u8; 80];
    getrandom::fill(&mut raw).expect("OS RNG failed when generating MySQL handshake salt");
    let mut salt = [0u8; 20];
    for (i, dst) in salt.iter_mut().enumerate() {
        let word = u32::from_le_bytes([raw[i * 4], raw[i * 4 + 1], raw[i * 4 + 2], raw[i * 4 + 3]]);
        let mut b = ((u64::from(word) * 127) >> 32) as u8;
        if b == 0 || b == b'$' {
            b += 1;
        }
        *dst = b;
    }
    salt
}

// glue: Go bytes.Trim(data, "\x00") for caching_sha2_password / tidb_sm3_password responses
fn trim_nul_bytes(data: &[u8]) -> Vec<u8> {
    let start = data.iter().position(|&b| b != 0).unwrap_or(data.len());
    let end = data
        .iter()
        .rposition(|&b| b != 0)
        .map_or(start, |idx| idx + 1);
    data[start..end].to_vec()
}

// glue: detect i/o timeout errors from PacketIO::read_packet
fn is_timeout_error(err: &Error) -> bool {
    err.to_string().contains("i/o timeout")
}

// glue: Go metrics.ExecuteErrorToLabel(err)
fn execute_error_to_label(err: &Error) -> String {
    if err.is_normalized() {
        err.rfc_code().into_owned()
    } else {
        "unknown".to_owned()
    }
}

// glue: check whether err matches Go parser.ErrParse (code 1064)
fn is_err_parse(err: &Error) -> bool {
    err.is_normalized() && err.code() == errno::ErrParse as isize
}

// go-part: clientConn.writeError (the error-to-SQLError selection; the blocked and "mysql:"
// branches are glue for the Rust error carrier)
pub(crate) fn error_to_wire_sql_error(e: &Error) -> mysql::SQLError {
    // `originErr := errors.Cause(e)`: annotations (the statement text of COM_STMT_EXECUTE)
    // never reach the client.
    let origin_err = errors::cause(e);
    let e = &origin_err;
    if tidb_base::blocked::blocked_by(e).is_some() {
        mysql::new_errf(
            mysql::ErrNotSupportedYet,
            "%s",
            &[],
            vec![Arg::go_string(e.get_msg())],
        )
    } else if e.is_normalized() && e.rfc_code().starts_with("mysql:") {
        let code = u16::try_from(e.code()).unwrap_or(mysql::ErrUnknown);
        mysql::new_errf(code, "%s", &[], vec![Arg::go_string(e.get_msg())])
    } else if e.is_normalized() {
        terror::to_sql_error(e)
    } else {
        mysql::new_errf(
            mysql::ErrUnknown,
            "%s",
            &[],
            vec![Arg::go_string(e.error())],
        )
    }
}

/// Formats an error for the `err` field of `"command dispatched failed"`, matching Go
/// `pkg/server/conn.go:1241-1257` (`errStrForLog`):
/// - When `redact_mode != "OFF"` and error is `ErrParse` (1064): fixed redaction message.
/// - For `ErrKeyExists` (1062), `ErrParse` (1064), or `ErrTableNotExists` (1146): message only,
///   without stack trace.
/// - For all other errors: `errors::error_stack(err)` (full stack regardless of
///   `disable-error-stack`).
// go: errStrForLog L1
pub fn err_str_for_log(err: &Error, redact_mode: &str) -> Vec<u8> {
    if redact_mode != errors::RedactLogDisable && is_err_parse(err) {
        return b"fail to parse SQL, and must redact the whole error when enable log redaction"
            .to_vec();
    }
    if tidb_kv::error::ErrKeyExists.equal(err)
        || is_err_parse(err)
        || tidb_infoschema::error::ErrTableNotExists.equal(err)
    {
        // Do not log stack for duplicated entry / parse / table-not-exists error.
        err.error()
    } else {
        errors::error_stack(err)
    }
}

impl Drop for ClientConn {
    // glue: clear persistent SqlKiller connection-alive probe when ClientConn drops
    fn drop(&mut self) {
        if let Some(ctx) = self.ctx.as_ref() {
            ctx.sql_killer().install_connection_alive_probe(None);
        }
    }
}

/// Idempotently closes `cc`, releasing its connection ID, closing the underlying transport,
/// decrementing `tidb_server_connections{resource_group}`, and closing its `QueryCtx`.
// go: closeConn L1
pub fn close_conn(cc: &mut ClientConn) -> Result<(), Error> {
    if cc.closed.swap(true, Ordering::SeqCst) {
        return Ok(());
    }
    if cc.connection_id > 0 {
        if let Some(server) = cc.server.as_ref() {
            server.release_conn_id(cc.connection_id);
        }
        cc.connection_id = 0;
    }
    // Drop PacketIO before closing BufferedReadConn so the write half disconnects immediately.
    cc.pkt = None;
    if let Some(ctx) = cc.ctx.as_ref() {
        ctx.sql_killer().install_connection_alive_probe(None);
    }
    cc.cached_alive_probe = None;
    cc.installed_alive_killer_ptr = 0;
    if let Some(buf_conn) = cc.buf_read_conn.as_ref()
        && let Err(io_err) = buf_conn.close()
    {
        let err = errors::new(io_err.to_string());
        tidb_base::log_debug!("could not close connection", "error" => &err);
    }
    if let Some(ctx) = cc.ctx.as_deref_mut() {
        let rg = ctx.resource_group_name();
        tidb_metrics::connection_dec(&rg);
        ctx.close()
    } else {
        tidb_metrics::connection_dec(tidb_metrics::DEFAULT_RESOURCE_GROUP);
        Ok(())
    }
}

/// Reports whether a connection-alive probe should be installed during statement execution
/// (only autocommit, non-transaction DML statements), matching Go `conn.go:2087-2104`.
// go: shouldInstallConnectionAliveDuringExecute L2 (unported DML AST nodes matched via Node.kind)
pub fn should_install_connection_alive_during_execute(
    stmt: &ast::Stmt,
    sess_vars: &SessionVars,
) -> bool {
    if !sess_vars.is_autocommit() || sess_vars.in_txn() {
        return false;
    }
    if let ast::Stmt::Execute(exec_stmt) = stmt {
        let Some(entry) = sess_vars
            .state
            .prepared_stmts
            .get(&exec_stmt.prep_stmt_id)
            .or_else(|| {
                sess_vars
                    .state
                    .prepared_stmt_name_to_id
                    .get(&exec_stmt.name)
                    .and_then(|id| sess_vars.state.prepared_stmts.get(id))
            })
        else {
            return false;
        };
        let Some(plan_cache_stmt) =
            entry.downcast_ref::<parking_lot::Mutex<tidb_executor::glue::PlanCacheStmt>>()
        else {
            return false;
        };
        let guard = plan_cache_stmt.lock();
        return is_dml_stmt(&guard.prepared_ast.stmt);
    }
    is_dml_stmt(stmt)
}

// glue: checks whether an AST statement is INSERT / REPLACE / UPDATE / DELETE
fn is_dml_stmt(stmt: &ast::Stmt) -> bool {
    let ast::Stmt::Unported(node) = stmt else {
        return false;
    };
    node.kind.starts_with("InsertIntoStmt#")
        || node.kind.starts_with("ReplaceIntoStmt#")
        || node.kind.starts_with("UpdateStmt#")
        || node.kind.starts_with("UpdateStmtNoWith#")
        || node.kind.starts_with("DeleteFromStmt#")
        || node.kind.starts_with("DeleteWithoutUsingStmt#")
        || node.kind.starts_with("DeleteWithUsingStmt#")
}

// glue: net.SplitHostPort equivalent handling IPv4, IPv6 `[::1]:port`, and hostnames
fn split_host_port(addr: &str) -> Result<(&str, &str), Error> {
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, port_part) = rest
            .split_once("]:")
            .ok_or_else(|| errors::new(format!("missing port in address {addr}")))?;
        return Ok((host, port_part));
    }
    let (host, port) = addr
        .rsplit_once(':')
        .ok_or_else(|| errors::new(format!("missing port in address {addr}")))?;
    if host.contains(':') {
        return Err(errors::new(format!("too many colons in address {addr}")));
    }
    Ok((host, port))
}

// glue: resolves active @@tidb_redact_log mode for shadow diagnostics, combining session vars,
// process-wide global atomic (`redact_log_enabled_load`, R1), and live global sysvar lookup.
// Intentionally fail-safe under R1 (ScopeGlobal-only): a session value of `OFF` cannot override
// a live global `ON` or `MARKER` redaction setting.
fn effective_shadow_redact_mode(ctx: Option<&dyn QueryCtx>) -> String {
    if let Some(c) = ctx {
        let mode = c.enable_redact_log();
        if !mode.is_empty() && !mode.eq_ignore_ascii_case(errors::RedactLogDisable) {
            return mode;
        }
    }
    let process_mode = errors::redact_log_enabled_load();
    if !process_mode.is_empty() && !process_mode.eq_ignore_ascii_case(errors::RedactLogDisable) {
        return process_mode.to_owned();
    }
    if let Some(c) = ctx
        && let Ok(global) = c.get_global_system_var("tidb_redact_log")
        && !global.is_empty()
    {
        return global;
    }
    errors::RedactLogDisable.to_owned()
}

impl ClientConn {
    /// Creates a new [`ClientConn`] initialized with default collation, status, salt, and auth plugin.
    // go: newClientConn L2 (arena/chunk allocators wire in Part 2c)
    pub fn new(connection_id: u64) -> Self {
        init();
        Self {
            pkt: None,
            buf_read_conn: None,
            socket_mover: None,
            server: None,
            capability: 0,
            connection_id,
            user: String::new(),
            dbname: Vec::new(),
            salt: generate_handshake_salt(),
            last_packet: Vec::new(),
            ctx: None,
            attrs: HashMap::new(),
            peer_host: String::new(),
            peer_port: String::new(),
            server_host: String::new(),
            status: Arc::new(AtomicI32::new(CONN_STATUS_DISPATCHING)),
            in_txn: Arc::new(AtomicBool::new(false)),
            last_code: 0,
            collation: mysql::DefaultCollationID as u8,
            last_active: Instant::now(),
            auth_plugin: mysql::AuthNativePassword.to_owned(),
            is_unix_socket: false,
            socket_cred_uid: None,
            pp_enabled: false,
            tls_state: None,
            rs_encoder: None,
            input_decoder: None,
            input_decoder_charset: String::new(),
            write_buf: Vec::new(),
            result_chunk: None,
            stmt_args: Vec::new(),
            chunk_alloc: tidb_chunk::alloc::new_allocator(),
            cached_alive_probe: None,
            installed_alive_killer_ptr: 0,
            reusable_dispatch_cancel: None,
            fallback_finish_cancel: None,
            conn_ctrl_static_synced: AtomicBool::new(false),
            conn_ctrl_shares_process_info: AtomicBool::new(false),
            conn_ctrl_has_txn_provider: AtomicBool::new(false),
            conn_ctrl_had_txn_state: AtomicBool::new(false),
            finish_cancel: None,
            conn_shutdown: Some(ChildToken::new()),
            wait_shutdown: Arc::new(AtomicBool::new(false)),
            dispatch_cancel: Arc::new(parking_lot::RwLock::new(None)),
            conn_ctrl: None,
            counted_user: String::new(),
            closed: AtomicBool::new(false),
            quit_done: Arc::new(AtomicBool::new(false)),
            quit: Arc::new(Notify::new()),
            shadow_exec_override: None,
            shadow_handler_override: None,
            shadow_sink: None,
            #[cfg(test)]
            mock_os_user: None,
        }
    }

    /// Creates a [`ClientConn`] attached to `server` and `conn`, ready for [`Self::handshake`].
    // glue: Server-bound ClientConn constructor for handshake & connection lifecycle
    pub fn with_server(
        connection_id: u64,
        server: Arc<Server>,
        conn: Arc<BufferedReadConn>,
    ) -> Self {
        let mut cc = Self::new(connection_id);
        cc.server = Some(server);
        cc.is_unix_socket = conn.is_unix_socket();
        cc.socket_cred_uid = conn.socket_cred_uid();
        cc.set_conn(conn);
        cc
    }

    /// Returns a shared reference to the attached [`QueryCtx`].
    // go: clientConn.getCtx L1
    pub fn get_ctx(&self) -> Option<&dyn QueryCtx> {
        self.ctx.as_deref()
    }

    /// Returns a mutable reference to the attached [`QueryCtx`].
    // glue: mutable QueryCtx accessor
    pub fn get_ctx_mut(&mut self) -> Option<&mut (dyn QueryCtx + 'static)> {
        self.ctx.as_deref_mut()
    }

    /// Replaces the attached [`QueryCtx`].
    // go: clientConn.SetCtx L1
    pub fn set_ctx(&mut self, ctx: Option<Box<dyn QueryCtx>>) {
        if let Some(old_ctx) = self.ctx.as_ref() {
            old_ctx.sql_killer().install_connection_alive_probe(None);
        }
        self.installed_alive_killer_ptr = 0;
        self.ctx = ctx;
        self.rs_encoder = None;
        self.input_decoder = None;
        self.input_decoder_charset.clear();
        self.conn_ctrl_static_synced.store(false, Ordering::Relaxed);
        self.conn_ctrl_shares_process_info
            .store(false, Ordering::Relaxed);
        self.conn_ctrl_has_txn_provider
            .store(false, Ordering::Relaxed);
        self.conn_ctrl_had_txn_state.store(false, Ordering::Relaxed);
    }

    /// Overrides opt-in `COM_SHADOW_EXEC (0xf8)` config on this connection (takes precedence over
    /// [`Server::shadow_exec_config`] when `Some`).
    // glue: per-connection shadow-exec configuration override
    pub fn set_shadow_exec_config(&mut self, cfg: Option<ShadowExecConfig>) {
        self.shadow_exec_override = cfg;
    }

    /// Overrides the [`ShadowCompareHandler`] on this connection (takes precedence over
    /// [`Server::shadow_compare_handler`] when `Some`).
    // glue: per-connection shadow comparator override
    pub fn set_shadow_compare_handler(&mut self, handler: Option<Arc<dyn ShadowCompareHandler>>) {
        self.shadow_handler_override = handler;
    }

    /// Installs or clears the active [`DigestPacketSink`] (used by tests exercising low-level
    /// `write_result_set` / `write_ok` / `write_error` sink routing directly).
    // glue: shadow DigestPacketSink setter
    pub fn set_shadow_sink(&mut self, sink: Option<DigestPacketSink>) {
        self.shadow_sink = sink.map(Box::new);
    }

    /// Takes the active [`DigestPacketSink`], if any.
    // glue: shadow DigestPacketSink taker
    pub fn take_shadow_sink(&mut self) -> Option<DigestPacketSink> {
        self.shadow_sink.take().map(|b| *b)
    }

    // glue: idempotently clears active shadow sink and session ExternalReadConfig
    fn clear_shadow_state(&mut self) {
        self.shadow_sink = None;
        if let Some(se) = self
            .ctx
            .as_deref_mut()
            .and_then(|c| c.as_tidb_session_mut())
        {
            se.clear_external_read_config();
        }
    }

    // glue: checks whether a parsed COM_QUERY statement is allowed inside COM_SHADOW_EXEC
    fn is_shadow_allowed_query_stmt(&self, stmt: &ast::Stmt) -> bool {
        if is_shadow_read_stmt(stmt) {
            return true;
        }
        if let ast::Stmt::Execute(exec) = stmt {
            let Some(se) = self.ctx.as_ref().and_then(|c| c.as_tidb_session()) else {
                return false;
            };
            let stmt_id = if exec.prep_stmt_id != 0 {
                Some(exec.prep_stmt_id)
            } else {
                se.vars()
                    .state
                    .prepared_stmt_name_to_id
                    .get(&exec.name)
                    .copied()
            };
            let Some(id) = stmt_id else {
                // Unknown statement name: allow execution to produce authentic ErrStmtNotFound.
                return true;
            };
            let (ps_opt, _invalid) = self.prepared_stmt_id_to_cache_prepared_stmt(id);
            return match ps_opt {
                Some(ps) => is_shadow_read_stmt(&ps.lock().prepared_ast.stmt),
                // Tombstone or missing: allow execution to return deferred tombstone/not-found error.
                None => true,
            };
        }
        false
    }

    // glue: resolves effective shadow-exec config from connection override or Server
    fn effective_shadow_exec_config(&self) -> ShadowExecConfig {
        if let Some(cfg) = self.shadow_exec_override.as_ref() {
            return cfg.clone();
        }
        self.server
            .as_ref()
            .map(|s| s.shadow_exec_config())
            .unwrap_or_default()
    }

    // glue: resolves effective shadow comparator handler from connection override or Server
    fn effective_shadow_compare_handler(&self) -> Option<Arc<dyn ShadowCompareHandler>> {
        if let Some(h) = self.shadow_handler_override.as_ref() {
            return Some(Arc::clone(h));
        }
        self.server
            .as_ref()
            .and_then(|s| s.shadow_compare_handler())
    }

    /// Registers (or refreshes) this connection's [`ConnControl`] in [`ServerSessionManager`]
    /// using the active session's own `SqlKiller`, `KillCancel`, and `ProcessInfo` slot paired
    /// with this connection's persistent `conn_shutdown` token and `wait_shutdown` flag.
    ///
    /// Preserves the session's own `on_kill` hook and keeps per-connection
    /// `KILL CONNECTION` state intact across `ctx` swaps (`COM_CHANGE_USER`,
    /// `COM_RESET_CONNECTION`, and `COM_CHANGE_USER` failure rollback).
    // glue: ServerSessionManager ConnControl sync across handshake and ctx swaps
    pub fn sync_session_manager_registration(&mut self) {
        let Some(server) = self.server.clone() else {
            return;
        };
        if self.ctx.is_none() {
            return;
        }
        let ctrl = self.ensure_conn_control();
        server.server_session_manager().register_conn(ctrl);
    }

    /// Formats connection summary matching Go `clientConn.String()`.
    // go: clientConn.String L1
    pub fn conn_string(&self) -> String {
        let collation_str = mysql::Collations
            .get(&u16::from(self.collation))
            .copied()
            .unwrap_or("");
        let remote_addr = self
            .buf_read_conn
            .as_ref()
            .map(|c| c.remote_addr())
            .unwrap_or_default();
        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        format!(
            "id:{}, addr:{} status:{:b}, collation:{}, user:{}",
            self.connection_id, remote_addr, status, collation_str, self.user
        )
    }

    /// Sets the connection status atomically and mirrors it into `SessionVars.connection_status`.
    // go: clientConn.setStatus L1
    pub fn set_status(&mut self, status: i32) {
        self.status.store(status, Ordering::SeqCst);
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.set_connection_status(status);
        }
    }

    /// Loads the current connection status atomically.
    // go: clientConn.getStatus L1
    pub fn get_status(&self) -> i32 {
        self.status.load(Ordering::SeqCst)
    }

    /// Atomically compares and swaps the connection status.
    // go: clientConn.CompareAndSwapStatus L1
    pub fn compare_and_swap_status(&self, old_status: i32, new_status: i32) -> bool {
        self.status
            .compare_exchange(old_status, new_status, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    /// Sends an `AuthSwitchRequest` (`0xfe`) asking the client to switch authentication plugin
    /// and returns the client's follow-up auth response packet.
    // go: clientConn.authSwitchRequest L2 (LDAP SASL method and extension plugins omitted per D03.1-D2(b) / #448)
    pub async fn auth_switch_request(&mut self, plugin: &str) -> Result<Vec<u8>, Error> {
        let client_plugin = if plugin == mysql::AuthLDAPSASL {
            format!("{plugin}_client")
        } else if plugin == mysql::AuthLDAPSimple {
            mysql::AuthMySQLClearPassword.to_owned()
        } else {
            plugin.to_owned()
        };

        let enclen = 1 + client_plugin.len() + 1 + self.salt.len() + 1;
        let mut data = Vec::with_capacity(4 + enclen);
        data.extend_from_slice(&[0u8; 4]);
        data.push(mysql::AuthSwitchRequest);
        data.extend_from_slice(client_plugin.as_bytes());
        data.push(0x00);
        data.extend_from_slice(&self.salt);
        data.push(0x00);

        if let Err(err) = self.write_packet(&mut data).await {
            tidb_base::log_debug!(
                "write response to client failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        if let Err(err) = self.flush(None).await {
            tidb_base::log_debug!(
                "flush response to client failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        let resp = match self.read_packet().await {
            Ok(r) => r,
            Err(err) => {
                if is_eof_error(&err) {
                    tidb_base::log_warn!(
                        "authSwitchRequest response fail due to connection has be closed by client-side",
                        "conn" => self.connection_id,
                    );
                } else {
                    tidb_base::log_warn!(
                        "authSwitchRequest response fail",
                        "conn" => self.connection_id,
                        "error" => &err,
                    );
                }
                return Err(err);
            }
        };
        self.auth_plugin = plugin.to_owned();
        Ok(resp)
    }

    /// Runs the full MySQL connection handshake: initial greeting, optional TLS upgrade,
    /// `HandshakeResponse41` parsing, plugin authentication, `use_db`, `init_connect` (`1184` on
    /// error), final handshake OK packet (resetting `sequence = 0`), and compression activation.
    // go: clientConn.handshake L1
    pub async fn handshake(&mut self) -> Result<(), Error> {
        if let Err(err) = self.write_initial_handshake().await {
            if is_eof_error(&err) {
                tidb_base::log_debug!(
                    "Could not send handshake due to connection has be closed by client-side",
                    "conn" => self.connection_id,
                );
            } else {
                tidb_base::log_debug!(
                    "Write init handshake to client fail",
                    "conn" => self.connection_id,
                    "error" => &err,
                );
            }
            return Err(err);
        }

        if let Err(err) = self
            .read_optional_ssl_request_and_handshake_response()
            .await
        {
            if let Err(err1) = self.write_error(&err, None).await {
                tidb_base::log_debug!(
                    "writeError failed",
                    "conn" => self.connection_id,
                    "error" => &err1,
                );
            }
            return Err(err);
        }

        // MySQL supports an "init_connect" query run on initial connection before sending OK.
        if let Err(err) = self.init_connect().await {
            tidb_base::log_warn!(
                "init_connect failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            let init_err = ErrNewAbortingConnection.fast_gen_by_args(go_args!(
                self.connection_id,
                "unconnected",
                self.user.clone(),
                self.peer_host.clone(),
                "init_connect command failed"
            ));
            if let Err(err1) = self.write_error(&init_err, None).await {
                terror::log(Some(&err1));
            }
            return Err(init_err);
        }

        let mut data = Vec::with_capacity(4 + 32);
        data.extend_from_slice(&[0u8; 4]);
        data.push(mysql::OKHeader);
        data.extend_from_slice(&[0, 0]);
        if self.capability & mysql::ClientProtocol41 > 0 {
            dump::uint16(&mut data, mysql::ServerStatusAutocommit);
            data.extend_from_slice(&[0, 0]);
        }

        let write_res = self.write_packet(&mut data).await;
        if let Some(pkt) = self.pkt.as_mut() {
            pkt.set_sequence(0);
        }
        if let Err(err) = write_res {
            tidb_base::log_debug!(
                "write response to client failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }

        if let Err(err) = self.flush(None).await {
            tidb_base::log_debug!(
                "flush response to client failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }

        // With `mysql --compression-algorithms=zlib,zstd` both flags are set; zlib takes precedence.
        if self.capability & mysql::ClientCompress > 0 {
            if let Some(pkt) = self.pkt.as_mut() {
                pkt.set_compression_algorithm(mysql::CompressionZlib).await;
            }
            if let Some(ctx) = self.ctx.as_deref_mut() {
                ctx.set_compression_algorithm(mysql::CompressionZlib);
            }
        } else if self.capability & mysql::ClientZstdCompressionAlgorithm > 0 {
            if let Some(pkt) = self.pkt.as_mut() {
                pkt.set_compression_algorithm(mysql::CompressionZstd).await;
            }
            if let Some(ctx) = self.ctx.as_deref_mut() {
                ctx.set_compression_algorithm(mysql::CompressionZstd);
            }
        }

        Ok(())
    }

    /// Re-entrantly removes this connection from the server registry and closes it via
    /// [`close_conn`].
    // go: clientConn.Close L2 (DDL temp-index-write metric omitted on read-only node)
    pub fn close(&mut self) -> Result<(), Error> {
        if let Some(server) = self.server.as_ref() {
            server.remove_client(self.connection_id);
        }
        close_conn(self)
    }

    /// Removes this connection from the server registry and closes it via [`close_conn`].
    // go: clientConn.closeWithoutLock L1
    pub fn close_without_lock(&mut self) -> Result<(), Error> {
        if let Some(server) = self.server.as_ref() {
            server.remove_client(self.connection_id);
        }
        close_conn(self)
    }

    /// Returns the active session's resource group name, defaulting to `"default"`.
    // go: clientConn.currentResourceGroupName L1
    pub fn current_resource_group_name(&self) -> String {
        if let Some(ctx) = self.ctx.as_ref() {
            let name = ctx.resource_group_name();
            if !name.is_empty() {
                return name;
            }
        }
        tidb_metrics::DEFAULT_RESOURCE_GROUP.to_owned()
    }

    /// Moves the `tidb_server_connections` gauge from `old_group` to the current resource group.
    // go: clientConn.moveResourceGroupCounter L1
    pub fn move_resource_group_counter(&self, old_group: &str) {
        let old = if old_group.is_empty() {
            tidb_metrics::DEFAULT_RESOURCE_GROUP
        } else {
            old_group
        };
        let new_group = self.current_resource_group_name();
        if old != new_group {
            tidb_metrics::connection_dec(old);
            tidb_metrics::connection_inc(&new_group);
        }
    }

    /// Writes the server's initial MySQL v10 handshake greeting packet.
    ///
    /// Opens a temporary session to enforce the 1st `max-connections` (`1040`) check point and
    /// read `@@global.default_authentication_plugin`, then closes and clears the temporary session
    /// before sending the greeting packet.
    // go: clientConn.writeInitialHandshake L1
    pub async fn write_initial_handshake(&mut self) -> Result<(), Error> {
        let server_cap = self
            .server
            .as_ref()
            .map_or(crate::server::DEFAULT_CAPABILITY, |s| s.capability());

        let mut data = Vec::with_capacity(128);
        data.extend_from_slice(&[0u8; 4]);

        // min protocol version 10
        data.push(10);
        // server version[00] (R35 unified version string from tidb-log)
        let global_cfg = tidb_base::config::get_global_config();
        let version = tidb_log::server_version(&global_cfg);
        data.extend_from_slice(version.as_bytes());
        data.push(0);
        // connection id (low 32 bits)
        data.extend_from_slice(&(self.connection_id as u32).to_le_bytes());
        // auth-plugin-data-part-1 (8 bytes)
        data.extend_from_slice(&self.salt[0..8]);
        // filler [00]
        data.push(0);
        // capability flags lower 2 bytes
        data.push(server_cap as u8);
        data.push((server_cap >> 8) as u8);
        // default collation byte
        if self.collation == 0 {
            self.collation = mysql::DefaultCollationID as u8;
        }
        data.push(self.collation);
        // server status
        dump::uint16(&mut data, mysql::ServerStatusAutocommit);
        // capability flags upper 2 bytes
        data.push((server_cap >> 16) as u8);
        data.push((server_cap >> 24) as u8);
        // length of auth-plugin-data (20 + 1)
        data.push((self.salt.len() + 1) as u8);
        // reserved 10 [00]
        data.extend_from_slice(&[0u8; 10]);
        // auth-plugin-data-part-2 (12 bytes) + NUL
        data.extend_from_slice(&self.salt[8..]);
        data.push(0);

        // Open temporary session for 1st max-connections check and default_authentication_plugin.
        if self.ctx.is_none() {
            self.open_session().await?;
        }
        let def_auth_plugin = {
            let ctx = self
                .ctx
                .as_ref()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.get_global_system_var(DefaultAuthPlugin)?
        };
        self.auth_plugin = def_auth_plugin.clone();
        data.extend_from_slice(def_auth_plugin.as_bytes());

        // Close the temporary session so it is reopened with client capability/collation/TLS state.
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.close()?;
        }
        self.set_ctx(None);

        data.push(0);
        self.write_packet(&mut data).await?;
        self.flush(None).await
    }

    /// Reads one MySQL packet after syncing `PacketIO::max_allowed_packet` from `SessionVars`
    /// (closes `#215`), and accounts incoming bytes on `SessionVars.in_packet_bytes`.
    // go: clientConn.readPacket L1
    pub async fn read_packet(&mut self) -> Result<Vec<u8>, Error> {
        let mut data = Vec::new();
        self.read_packet_into(&mut data).await?;
        Ok(data)
    }

    // glue: buffer-reusing read_packet for ClientConn::run command loop
    pub(crate) async fn read_packet_into(&mut self, data: &mut Vec<u8>) -> Result<(), Error> {
        let max_allowed = self.ctx.as_ref().map(|c| c.max_allowed_packet());
        let Some(pkt) = self.pkt.as_mut() else {
            return Err(errors::new("clientConn has no PacketIO"));
        };
        if let Some(limit) = max_allowed {
            pkt.set_max_allowed_packet(limit);
        }
        pkt.read_packet_into(data).await?;
        if let Some(ctx) = self.ctx.as_ref() {
            ctx.add_in_packet_bytes(data.len() as u64);
        }
        Ok(())
    }

    /// Writes one MySQL packet (with 4 leading header bytes) and accounts outgoing bytes on
    /// `SessionVars.out_packet_bytes`.
    // go: clientConn.writePacket L1
    pub async fn write_packet(&mut self, data: &mut [u8]) -> Result<(), Error> {
        if let Some(ctx) = self.ctx.as_ref() {
            ctx.add_out_packet_bytes(data.len() as u64);
        }
        Self::write_packet_parts(self.pkt.as_mut(), data).await
    }

    // glue: split-borrow helper writing packet without borrowing self.ctx across .await
    pub(crate) async fn write_packet_parts(
        pkt: Option<&mut PacketIO>,
        data: &mut [u8],
    ) -> Result<(), Error> {
        let Some(pkt) = pkt else {
            return Ok(());
        };
        pkt.write_packet(data).await
    }

    // glue: borrows reusable 4-byte-prefixed scratch buffer from ClientConn
    pub(crate) fn take_write_buf(&mut self) -> Vec<u8> {
        let mut buf = std::mem::take(&mut self.write_buf);
        buf.clear();
        buf.resize(4, 0);
        buf
    }

    // glue: returns scratch write buffer to ClientConn, shrinking oversized allocations
    pub(crate) fn restore_write_buf(&mut self, mut buf: Vec<u8>) {
        if buf.capacity() > 64 * 1024 {
            buf = Vec::new();
        }
        self.write_buf = buf;
    }

    /// Returns the active idle read timeout in seconds: `tidb_idle_transaction_timeout` when in
    /// a transaction and `> 0`, otherwise `wait_timeout` (`0` means infinite wait).
    // go: clientConn.getWaitTimeout L1
    pub fn get_wait_timeout(&self) -> u64 {
        if let Some(ctx) = self.ctx.as_ref()
            && ctx.in_txn()
        {
            let idle_txn = ctx.idle_transaction_timeout();
            if idle_txn > 0 {
                return idle_txn as u64;
            }
        }
        self.get_session_vars_wait_timeout()
    }

    /// Reads the session variable `wait_timeout`, falling back to `DefWaitTimeout` (`28800`) on
    /// missing or malformed values.
    // go: clientConn.getSessionVarsWaitTimeout L1
    pub fn get_session_vars_wait_timeout(&self) -> u64 {
        let Some(ctx) = self.ctx.as_ref() else {
            return DefWaitTimeout as u64;
        };
        if let Some(secs) = ctx.fast_wait_timeout() {
            return secs;
        }
        let (val_str, exists) = ctx.get_system_var("wait_timeout");
        if !exists {
            return DefWaitTimeout as u64;
        }
        match val_str.parse::<u64>() {
            Ok(v) => v,
            Err(e) => {
                let err = errors::new(e.to_string());
                tidb_base::log_warn!(
                    "get sysval wait_timeout failed, use default value",
                    "conn" => self.connection_id,
                    "error" => &err,
                );
                DefWaitTimeout as u64
            }
        }
    }

    /// Reads the client's `SSLRequest` (optional) and `HandshakeResponse41`, upgrades to TLS
    /// when negotiated, enforces `@@global.require_secure_transport` (`3159`), runs plugin
    /// negotiation & full auth exchanges, and authenticates the session.
    // go: clientConn.readOptionalSSLRequestAndHandshakeResponse L2 (audit plugin hook marked #448)
    pub async fn read_optional_ssl_request_and_handshake_response(&mut self) -> Result<(), Error> {
        let mut data = match self.read_packet().await {
            Ok(d) => d,
            Err(err) => {
                if is_eof_error(&err) {
                    tidb_base::log_debug!(
                        "wait handshake response fail due to connection has be closed by client-side",
                        "conn" => self.connection_id,
                    );
                } else {
                    tidb_base::log_debug!(
                        "wait handshake response fail",
                        "conn" => self.connection_id,
                        "error" => &err,
                    );
                }
                return Err(err);
            }
        };

        if data.len() < 2 {
            tidb_base::log_warn!(
                "got malformed handshake response",
                "conn" => self.connection_id,
                "packetData" => data.as_slice(),
            );
            return Err(mysql::ErrMalformPacket.clone());
        }

        let cap_low = u32::from(u16::from_le_bytes([data[0], data[1]]));
        if cap_low & mysql::ClientProtocol41 == 0 {
            tidb_base::log_warn!(
                "ClientProtocol41 flag is not set, please upgrade client",
                "conn" => self.connection_id,
            );
            return Err(ErrNotSupportedAuthMode.clone());
        }

        let mut resp = Response41::default();
        let mut pos = match parse::handshake_response_header(self.connection_id, &mut resp, &data) {
            Ok(p) => p,
            Err(err) => {
                terror::log(Some(&err));
                return Err(err);
            }
        };

        if let Err(err) = self.peer_host("", true) {
            terror::log(Some(&err));
            return Err(err);
        }

        // TODO(audit-plugin #448): Go calls cc.server.checkAuditPlugin(cc) (plugin.PreAuth) at pkg/server/conn.go:599 when PROXY protocol is enabled

        // Close the pre-bootstrap window: before `mysql.global_variables` has loaded at least once,
        // `require_secure_transport` is unknown, so fail closed on TCP logins.
        if !self.is_unix_socket && self.server.as_ref().is_some_and(|s| !s.is_sysvar_ready()) {
            let err = ErrSecureTransportRequired.fast_gen_by_args(vec![]);
            terror::log(Some(&err));
            return Err(err);
        }

        if resp.capability & mysql::ClientSSL > 0 {
            let tls_cfg = self.server.as_ref().and_then(|s| s.get_tls_config());
            if let Some(tls_cfg) = tls_cfg {
                self.upgrade_to_tls(tls_cfg).await?;
                data = match self.read_packet().await {
                    Ok(d) => d,
                    Err(err) => {
                        tidb_base::log_warn!(
                            "read handshake response failure after upgrade to TLS",
                            "conn" => self.connection_id,
                            "error" => &err,
                        );
                        return Err(err);
                    }
                };
                pos = match parse::handshake_response_header(self.connection_id, &mut resp, &data) {
                    Ok(p) => p,
                    Err(err) => {
                        terror::log(Some(&err));
                        return Err(err);
                    }
                };
            }
        } else if tidb_sessionctx::variable::hook_state::RequireSecureTransport
            .load(Ordering::SeqCst)
            && !self.is_unix_socket
        {
            let err = ErrSecureTransportRequired.fast_gen_by_args(vec![]);
            terror::log(Some(&err));
            return Err(err);
        }

        if let Err(err) = parse::handshake_response_body(self.connection_id, &mut resp, &data, pos)
        {
            terror::log(Some(&err));
            return Err(err);
        }

        let server_cap = self
            .server
            .as_ref()
            .map_or(crate::server::DEFAULT_CAPABILITY, |s| s.capability());
        self.capability = resp.capability & server_cap;
        self.user = resp.user.clone();
        self.dbname = resp.db_name.clone();
        self.collation = resp.collation;
        self.attrs = resp.attrs.clone();
        self.conn_ctrl_static_synced.store(false, Ordering::Relaxed);
        if let Some(pkt) = self.pkt.as_mut() {
            pkt.set_zstd_level(resp.zstd_level);
        }

        self.handle_auth_plugin(&mut resp).await?;

        match resp.auth_plugin.as_str() {
            mysql::AuthCachingSha2Password => {
                resp.auth = self.auth_sha(&resp).await?;
            }
            mysql::AuthTiDBSM3Password => {
                resp.auth = self.auth_sm3(&resp).await?;
            }
            mysql::AuthNativePassword
            | mysql::AuthSocket
            | mysql::AuthTiDBSessionToken
            | mysql::AuthTiDBAuthToken
            | mysql::AuthMySQLClearPassword
            | mysql::AuthLDAPSASL
            | mysql::AuthLDAPSimple => {}
            _ => return Err(errors::new("Unknown auth plugin")),
        }

        if let Err(err) = self
            .open_session_and_do_auth(&resp.auth, &resp.auth_plugin, resp.zstd_level)
            .await
        {
            tidb_base::log_warn!(
                "open new session or authentication failure",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        Ok(())
    }

    /// Negotiates the client/server authentication plugin based on `CLIENT_PLUGIN_AUTH` and
    /// the matched account's configured plugin.
    // go: clientConn.handleAuthPlugin L2 (extension authPlugins omitted per #448)
    pub async fn handle_auth_plugin(&mut self, resp: &mut Response41) -> Result<(), Error> {
        if resp.capability & mysql::ClientPluginAuth > 0 {
            let new_auth = match self.check_auth_plugin(resp).await {
                Ok(a) => a,
                Err(err) => {
                    tidb_base::log_warn!(
                        "failed to check the user authplugin",
                        "conn" => self.connection_id,
                        "error" => &err,
                    );
                    return Err(err);
                }
            };
            if let Some(new_auth) = new_auth
                && !new_auth.is_empty()
            {
                resp.auth = new_auth;
            }
            match resp.auth_plugin.as_str() {
                mysql::AuthCachingSha2Password
                | mysql::AuthTiDBSM3Password
                | mysql::AuthNativePassword
                | mysql::AuthSocket
                | mysql::AuthTiDBSessionToken
                | mysql::AuthMySQLClearPassword
                | mysql::AuthLDAPSASL
                | mysql::AuthLDAPSimple => {}
                _ => {
                    tidb_base::log_warn!(
                        "Unknown Auth Plugin",
                        "conn" => self.connection_id,
                        "plugin" => resp.auth_plugin.as_str(),
                    );
                }
            }
        } else {
            // MySQL 5.1 and older clients don't support authentication plugins.
            tidb_base::log_warn!(
                "Client without Auth Plugin support; Please upgrade client",
                "conn" => self.connection_id,
            );
            self.check_auth_plugin(resp).await?;
            resp.auth_plugin = mysql::AuthNativePassword.to_owned();
        }
        Ok(())
    }

    /// Implements the `caching_sha2_password` full-authentication round trip (`AuthMoreData [0x01, 0x04]`).
    ///
    /// Enforces ruling `R39` (`D03.1-D2(a)`): non-empty passwords are accepted only over TLS or
    /// local Unix domain socket (plain TCP and RSA public-key request `0x02` are rejected with `1045`).
    // go: clientConn.authSha L2 (ruling R39 rejects non-empty password on plain TCP and 0x02 RSA pubkey request; delegates wire I/O through AuthConn methods)
    pub async fn auth_sha(&mut self, resp: &Response41) -> Result<Vec<u8>, Error> {
        const REQUEST_RSA_PUB_KEY: u8 = 2;
        const FAST_AUTH_FAIL: u8 = 4;

        // Empty password (`[]` or libmysqlclient's `[0x00]`): skip FastAuthFail (matches Go #40831).
        if resp.auth.is_empty() || resp.auth == [0] {
            return Ok(Vec::new());
        }

        // Ruling R39: non-empty password full-auth requires TLS or Unix socket.
        if self.tls_state.is_none() && !self.is_unix_socket {
            let host = if self.peer_host.is_empty() {
                DefHostname.to_owned()
            } else {
                self.peer_host.clone()
            };
            return Err(ErrAccessDenied.fast_gen_by_args(go_args!(self.user.clone(), host, "YES")));
        }

        if let Err(err) = self.write_auth_more_data(&[FAST_AUTH_FAIL]).await {
            tidb_base::log_warn!(
                "authSha packet write failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        if let Err(err) = self.flush_auth().await {
            tidb_base::log_warn!(
                "authSha packet flush failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        let data = match self.read_packet_auth().await {
            Ok(d) => d,
            Err(err) => {
                tidb_base::log_warn!(
                    "authSha packet read failed",
                    "conn" => self.connection_id,
                    "error" => &err,
                );
                return Err(err);
            }
        };
        if data == [REQUEST_RSA_PUB_KEY] {
            let host = if self.peer_host.is_empty() {
                DefHostname.to_owned()
            } else {
                self.peer_host.clone()
            };
            return Err(ErrAccessDenied.fast_gen_by_args(go_args!(self.user.clone(), host, "YES")));
        }
        Ok(trim_nul_bytes(&data))
    }

    /// Implements the `tidb_sm3_password` full-authentication round trip (`AuthMoreData [0x01, 0x04]`).
    ///
    /// Enforces ruling `R39` (`D03.1-D2(a)`): unified with `caching_sha2_password` to allow
    /// non-empty passwords over TLS or Unix domain socket and reject plain TCP (`1045`).
    // go: clientConn.authSM3 L2 (ruling R39 rejects non-empty password on plain TCP and 0x02 RSA pubkey request; delegates wire I/O through AuthConn methods)
    pub async fn auth_sm3(&mut self, resp: &Response41) -> Result<Vec<u8>, Error> {
        const REQUEST_RSA_PUB_KEY: u8 = 2;
        const FAST_AUTH_FAIL: u8 = 4;

        if resp.auth.is_empty() || resp.auth == [0] {
            return Ok(Vec::new());
        }

        // Ruling R39: unified with caching_sha2_password — require TLS or Unix socket.
        if self.tls_state.is_none() && !self.is_unix_socket {
            let host = if self.peer_host.is_empty() {
                DefHostname.to_owned()
            } else {
                self.peer_host.clone()
            };
            return Err(ErrAccessDenied.fast_gen_by_args(go_args!(self.user.clone(), host, "YES")));
        }

        if let Err(err) = self.write_auth_more_data(&[FAST_AUTH_FAIL]).await {
            tidb_base::log_error!(
                "authSM3 packet write failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        if let Err(err) = self.flush_auth().await {
            tidb_base::log_error!(
                "authSM3 packet flush failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        let data = match self.read_packet_auth().await {
            Ok(d) => d,
            Err(err) => {
                tidb_base::log_error!(
                    "authSM3 packet read failed",
                    "conn" => self.connection_id,
                    "error" => &err,
                );
                return Err(err);
            }
        };
        if data == [REQUEST_RSA_PUB_KEY] {
            let host = if self.peer_host.is_empty() {
                DefHostname.to_owned()
            } else {
                self.peer_host.clone()
            };
            return Err(ErrAccessDenied.fast_gen_by_args(go_args!(self.user.clone(), host, "YES")));
        }
        Ok(trim_nul_bytes(&data))
    }

    /// Formats the session's `inTxn` and `autocommit` flags (`"inTxn:0, autocommit:1"`).
    // go: clientConn.SessionStatusToString L1
    pub fn session_status_to_string(&self) -> String {
        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        let in_txn = u8::from((status & mysql::ServerStatusInTrans) > 0);
        let auto_commit = u8::from((status & mysql::ServerStatusAutocommit) > 0);
        format!("inTxn:{in_txn}, autocommit:{auto_commit}")
    }

    /// Opens a fresh [`QueryCtx`] from the server driver and checks `instance.max-connections` (`1040`).
    // go: clientConn.openSession L1
    pub async fn open_session(&mut self) -> Result<(), Error> {
        let server = self
            .server
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| errors::new("clientConn has no Server"))?;
        let dbname_utf8 = self.dbname();
        let ctx = server
            .driver()
            .open_ctx(
                self.connection_id,
                self.capability,
                self.collation,
                &dbname_utf8,
                self.tls_state.as_ref().map(Arc::clone),
            )
            .await?;
        self.set_ctx(Some(ctx));
        server.check_connection_count()?;
        Ok(())
    }

    /// Ensures a session is open, runs credential/SSL/lock/expiration authentication, configures
    /// port/compression/default database (`use_db`), and attaches the `SessionManager`.
    // go: clientConn.openSessionAndDoAuth L1
    pub async fn open_session_and_do_auth(
        &mut self,
        auth_data: &[u8],
        auth_plugin: &str,
        zstd_level: i32,
    ) -> Result<(), Error> {
        if self.ctx.is_none() {
            self.open_session().await?;
        }

        let has_password = if auth_data.is_empty() { "NO" } else { "YES" };
        let (host, port) = self.peer_host(has_password, false)?;

        // Defensive Go conn.go:839-841 check: TCP auth_socket returns 1698 if reached directly.
        if !self.is_unix_socket && auth_plugin == mysql::AuthSocket {
            return Err(
                ErrAccessDeniedNoPassword.fast_gen_by_args(go_args!(self.user.clone(), host))
            );
        }

        let user_identity = UserIdentity {
            username: self.user.clone(),
            hostname: host,
            current_user: false,
            auth_username: String::new(),
            auth_hostname: String::new(),
            auth_plugin: auth_plugin.to_owned(),
        };

        {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.auth(&user_identity, auth_data, &self.salt, self.is_unix_socket)
                .await?;
            ctx.set_port(&port);
            ctx.set_compression_level(zstd_level);
        }

        if !self.dbname.is_empty() {
            let db = self.dbname.clone();
            self.use_db_bytes(&db).await?;
        }

        if let Some(ctx) = self.ctx.as_deref_mut() {
            if let Some(server) = self.server.as_ref() {
                ctx.set_session_manager(Some(server.session_manager()));
            }
            ctx.set_process_info("", SystemTime::now(), mysql::ComSleep, 0);
        }
        Ok(())
    }

    /// Resolves the user's configured authentication plugin and triggers `authSwitchRequest`
    /// (including empty-password fallback to `mysql_native_password`, `tidb_auth_token` ->
    /// `mysql_clear_password`, and Unix `SO_PEERCRED` lookup for `auth_socket`).
    ///
    /// Returns `None` where Go returns a nil slice and `Some(data)` where Go returns a non-nil
    /// one (possibly empty, e.g. an empty auth-switch response): `handleChangeUser` replaces the
    /// client's auth data whenever the result is non-nil.
    // go: clientConn.checkAuthPlugin L1
    pub async fn check_auth_plugin(
        &mut self,
        resp: &mut Response41,
    ) -> Result<Option<Vec<u8>>, Error> {
        if self.ctx.is_none() {
            self.open_session().await?;
        }

        if resp.auth_plugin == mysql::AuthTiDBSessionToken {
            return Ok(Some(resp.auth.clone()));
        }

        let has_password = if resp.auth.is_empty() { "NO" } else { "YES" };
        let (host, _) = self.peer_host(has_password, false)?;

        let (auth_user, auth_host) = {
            let ctx = self
                .ctx
                .as_ref()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            match ctx.match_identity(&self.user, &host) {
                Ok(id) => id,
                Err(_) => {
                    return Err(ErrAccessDenied.fast_gen_by_args(go_args!(
                        self.user.clone(),
                        host,
                        has_password
                    )));
                }
            }
        };

        let user_plugin = {
            let ctx = self
                .ctx
                .as_ref()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            match ctx.auth_plugin_for_user(&auth_user, &auth_host) {
                Ok(p) => p,
                Err(_) => {
                    tidb_base::log_warn!(
                        "Failed to get authentication method for user",
                        "conn" => self.connection_id,
                        "user" => self.user.as_str(),
                        "host" => host.as_str(),
                    );
                    String::new()
                }
            }
        };

        if user_plugin == mysql::AuthSocket {
            if !self.is_unix_socket {
                return Err(ErrAccessDenied.fast_gen_by_args(go_args!(
                    self.user.clone(),
                    host,
                    has_password
                )));
            }
            resp.auth_plugin = mysql::AuthSocket.to_owned();
            let uname = self.resolve_unix_socket_username()?;
            return Ok(Some(uname.into_bytes()));
        }

        if user_plugin.is_empty() {
            if resp.auth_plugin != mysql::AuthNativePassword
                && resp.capability & mysql::ClientPluginAuth > 0
            {
                resp.auth_plugin = mysql::AuthNativePassword.to_owned();
                let auth_data = self.auth_switch_request(mysql::AuthNativePassword).await?;
                return Ok(Some(auth_data));
            }
            return Ok(None);
        }

        if self.auth_plugin != user_plugin || self.auth_plugin != resp.auth_plugin {
            let target_plugin = if user_plugin == mysql::AuthTiDBAuthToken {
                mysql::AuthMySQLClearPassword
            } else {
                user_plugin.as_str()
            };
            if resp.capability & mysql::ClientPluginAuth > 0 {
                let auth_data = self.auth_switch_request(target_plugin).await?;
                resp.auth_plugin = target_plugin.to_owned();
                return Ok(Some(auth_data));
            } else if target_plugin != mysql::AuthNativePassword {
                return Err(ErrNotSupportedAuthMode.clone());
            }
        }

        Ok(None)
    }

    /// Resolves and caches the peer `(host, port)`. On Unix domain sockets, sets `peer_host` and
    /// `server_host` to `"localhost"` (`DefHostname`).
    // go: clientConn.PeerHost L1
    pub fn peer_host(
        &mut self,
        has_password: &str,
        update: bool,
    ) -> Result<(String, String), Error> {
        if !self.peer_host.is_empty() && (!self.pp_enabled || !update) {
            return Ok((self.peer_host.clone(), self.peer_port.clone()));
        }
        if self.is_unix_socket {
            self.peer_host = DefHostname.to_owned();
            self.server_host = DefHostname.to_owned();
            self.conn_ctrl_static_synced.store(false, Ordering::Relaxed);
            return Ok((self.peer_host.clone(), String::new()));
        }
        let remote_addr = self
            .buf_read_conn
            .as_ref()
            .map(|c| c.remote_addr())
            .unwrap_or_default();
        let (host, port) = split_host_port(&remote_addr).map_err(|_| {
            ErrAccessDenied.gen_with_stack_by_args(go_args!(
                self.user.clone(),
                remote_addr.clone(),
                has_password.to_owned()
            ))
        })?;
        self.peer_host = host.to_owned();
        self.peer_port = port.to_owned();
        self.conn_ctrl_static_synced.store(false, Ordering::Relaxed);

        let local_addr = self
            .buf_read_conn
            .as_ref()
            .map(|c| c.local_addr())
            .unwrap_or_default();
        let (server_host, _) = split_host_port(&local_addr).map_err(|_| {
            ErrAccessDenied.gen_with_stack_by_args(go_args!(
                self.user.clone(),
                remote_addr.clone(),
                has_password.to_owned()
            ))
        })?;
        self.server_host = server_host.to_owned();

        Ok((self.peer_host.clone(), self.peer_port.clone()))
    }

    /// Returns whether `init_connect` should be skipped (`CONNECTION_ADMIN` or `SUPER`).
    // go: clientConn.skipInitConnect L1
    pub fn skip_init_connect(&self) -> bool {
        self.ctx
            .as_ref()
            .is_some_and(|ctx| ctx.has_connection_admin_priv())
    }

    /// Initializes `rs_encoder` from `@@character_set_results` (empty if reading fails).
    // go: clientConn.initResultEncoder L1
    pub fn init_result_encoder(&mut self) {
        if let Some(chs) = self
            .ctx
            .as_deref()
            .and_then(QueryCtx::character_set_results_fast)
        {
            if self
                .rs_encoder
                .as_ref()
                .is_some_and(|enc| enc.charset_name() == chs)
            {
                return;
            }
            self.rs_encoder = Some(ResultEncoder::new(chs));
            return;
        }
        let chs = match self.ctx.as_deref_mut() {
            Some(ctx) => match ctx.get_character_set_results() {
                Ok(chs) => chs,
                Err(err) => {
                    tidb_base::log_warn!(
                        "get character_set_results system variable failed",
                        "error" => &err,
                    );
                    String::new()
                }
            },
            None => String::new(),
        };
        if self
            .rs_encoder
            .as_ref()
            .is_some_and(|enc| enc.charset_name() == chs)
        {
            return;
        }
        self.rs_encoder = Some(ResultEncoder::new(&chs));
    }

    /// Initializes `input_decoder` from `@@character_set_client` (empty if reading fails).
    // go: clientConn.initInputEncoder L1
    pub fn init_input_encoder(&mut self) {
        if let Some(chs) = self
            .ctx
            .as_deref()
            .and_then(QueryCtx::character_set_client_fast)
        {
            if self.input_decoder.is_some() && self.input_decoder_charset == chs {
                return;
            }
            self.input_decoder_charset.clear();
            self.input_decoder_charset.push_str(chs);
            self.input_decoder = Some(InputDecoder::new(chs));
            return;
        }
        let chs = match self.ctx.as_deref_mut() {
            Some(ctx) => match ctx.get_character_set_client() {
                Ok(chs) => chs,
                Err(err) => {
                    tidb_base::log_warn!(
                        "get character_set_client system variable failed",
                        "error" => &err,
                    );
                    String::new()
                }
            },
            None => String::new(),
        };
        if self.input_decoder.is_some() && self.input_decoder_charset == chs {
            return;
        }
        self.input_decoder = Some(InputDecoder::new(&chs));
        self.input_decoder_charset = chs;
    }

    /// Executes `@@global.init_connect` statements during handshake unless empty or skipped by
    /// `CONNECTION_ADMIN`, draining any returned result sets.
    // go: clientConn.initConnect L1
    pub async fn init_connect(&mut self) -> Result<(), Error> {
        let val = {
            let ctx = self
                .ctx
                .as_ref()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.get_global_system_var(InitConnect)?
        };
        if val.is_empty() || self.skip_init_connect() {
            return Ok(());
        }
        tidb_base::log_debug!("init_connect starting", "conn" => self.connection_id);
        let (stmts, _warns) = {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.parse(&val)?
        };
        for stmt in stmts {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            if let Some(mut rs) = ctx.execute_stmt(stmt).await? {
                let mut req = rs.new_chunk()?;
                loop {
                    rs.next(ctx, &mut req).await?;
                    if req.num_rows() == 0 {
                        break;
                    }
                }
                let _ = rs.close(ctx).await;
            }
        }
        tidb_base::log_debug!("init_connect complete", "conn" => self.connection_id);
        Ok(())
    }

    /// Runs the MySQL connection command loop (`Dispatching <=> Reading`), enforcing idle
    /// timeouts (`wait_timeout` / `tidb_idle_transaction_timeout`), graceful shutdown drain
    /// between transactions, panic recovery via [`tidb_base::panic_guard::catch_unwind_future`],
    /// structured error logging, metrics, and connection cleanup on exit.
    // go: clientConn.Run L2 (uses catch_unwind_future instead of Go defer recover; omits OpenTracing/chunkAlloc; panic ERR 1105 writes the Rust panic string, e.g. "index out of bounds: ...", whereas Go writes "runtime error: index out of range ...")
    pub async fn run(&mut self) {
        let loop_res = tidb_base::panic_guard::catch_unwind_future(async {
            let mut read_buf = Vec::with_capacity(256);
            loop {
                // The last command's response is out: a long one may have left the thread.
                tidb_runtime::place::command_ended().await;
                if let Some(mover) = &self.socket_mover
                    && tidb_runtime::place::follow_advice().await
                {
                    mover.move_to(tokio::runtime::Handle::current());
                }
                self.sync_conn_control_fast();
                if self
                    .server
                    .as_ref()
                    .is_some_and(|s| s.is_in_shutdown_mode())
                    && !self.ctx.as_ref().is_some_and(|c| c.in_txn())
                {
                    return;
                }

                if !self.compare_and_swap_status(CONN_STATUS_DISPATCHING, CONN_STATUS_READING)
                    || self.get_status() == CONN_STATUS_WAIT_SHUTDOWN
                    || self.wait_shutdown.load(Ordering::SeqCst)
                    || self
                        .conn_shutdown
                        .as_ref()
                        .is_some_and(|tok| tok.is_cancelled())
                {
                    return;
                }

                let wait_timeout = self.get_wait_timeout();
                if let Some(pkt) = self.pkt.as_mut() {
                    pkt.set_read_timeout(Duration::from_secs(wait_timeout));
                }
                let start = Instant::now();
                let read_res = self.read_packet_into(&mut read_buf).await;
                if let Err(err) = read_res {
                    if !is_eof_error(&err) {
                        if is_timeout_error(&err) {
                            if self.get_status() == CONN_STATUS_WAIT_SHUTDOWN
                                || self.wait_shutdown.load(Ordering::SeqCst)
                                || self
                                    .conn_shutdown
                                    .as_ref()
                                    .is_some_and(|tok| tok.is_cancelled())
                            {
                                tidb_base::log_info!(
                                    "read packet timeout because of killed connection",
                                    "conn" => self.connection_id,
                                );
                            } else {
                                let idle_time = start.elapsed();
                                tidb_base::log_info!(
                                    "read packet timeout, close this connection",
                                    "conn" => self.connection_id,
                                    "idle" => idle_time,
                                    "waitTimeout" => wait_timeout,
                                    "error" => &err,
                                );
                            }
                        } else if err.code() == errno::ErrNetPacketTooLarge as isize {
                            if let Err(write_err) = self.write_error(&err, None).await {
                                terror::log(Some(&write_err));
                            }
                        } else {
                            let err_stack = errors::error_stack(&err);
                            if !String::from_utf8_lossy(&err_stack)
                                .contains("use of closed network connection")
                            {
                                tidb_base::log_warn!(
                                    "read packet failed, close this connection",
                                    "conn" => self.connection_id,
                                    "error" => &err,
                                );
                            }
                        }
                    }
                    tidb_metrics::disconnected(tidb_metrics::Disconnect::Error);
                    return;
                }

                if !self.compare_and_swap_status(CONN_STATUS_READING, CONN_STATUS_DISPATCHING) {
                    return;
                }

                if self
                    .server
                    .as_ref()
                    .is_some_and(|s| s.is_in_shutdown_mode())
                    && !self.ctx.as_ref().is_some_and(|c| c.in_txn())
                {
                    return;
                }

                tidb_runtime::place::command_started();
                let start_time = Instant::now();
                let cmd = read_buf[0];
                let dispatch_res = self.dispatch(&read_buf).await;
                if let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.clear_alloc(Some(&mut self.chunk_alloc), dispatch_res.is_err());
                }
                self.chunk_alloc.reset();
                if let Err(err) = dispatch_res {
                    // TODO(audit-plugin #448): Go calls cc.audit(context.Background(), plugin.Error) at pkg/server/conn.go:1189
                    if is_eof_error(&err) {
                        self.add_metrics(cmd, start_time, None);
                        tidb_metrics::disconnected(tidb_metrics::Disconnect::Ok);
                        return;
                    } else if terror::ErrResultUndetermined.equal(&err) {
                        tidb_base::log_warn!(
                            "result undetermined, close this connection",
                            "conn" => self.connection_id,
                            "error" => &err,
                        );
                        tidb_metrics::disconnected(tidb_metrics::Disconnect::Undetermined);
                        return;
                    } else if terror::ErrCritical.equal(&err) {
                        tidb_metrics::critical_error_inc();
                        tidb_base::log_fatal!(
                            "critical error, stop the server",
                            "conn" => self.connection_id,
                            "error" => &err,
                        );
                        let _ = tidb_base::structured_log::logger().sync();
                        if let Some(server) = self.server.as_ref() {
                            server.handle_critical_error();
                        }
                        return;
                    }

                    let (txn_mode, db_names, rg, session_alias, timestamp, redact_mode) =
                        match self.ctx.as_ref() {
                            Some(ctx) => (
                                ctx.readable_txn_mode(),
                                ctx.db_names(),
                                ctx.resource_group_name(),
                                ctx.session_alias(),
                                ctx.txn_timestamp(),
                                ctx.enable_redact_log(),
                            ),
                            None => (
                                String::new(),
                                vec![String::new()],
                                tidb_metrics::DEFAULT_RESOURCE_GROUP.to_owned(),
                                String::new(),
                                0,
                                errors::RedactLogDisable.to_owned(),
                            ),
                        };

                    let err_label = execute_error_to_label(&err);
                    for db_name in &db_names {
                        tidb_metrics::execute_error_inc(&err_label, db_name, &rg);
                    }

                    if err.code() == errno::ErrLockAcquireFailAndNoWaitSet as isize {
                        tidb_base::log_debug!(
                            "Expected error for FOR UPDATE NOWAIT",
                            "conn" => self.connection_id,
                            "error" => &err,
                        );
                    } else {
                        let conn_info = self.conn_string();
                        let cmd_name = mysql::Command2Str.get(&cmd).copied().unwrap_or("");
                        let status_str = self.session_status_to_string();
                        let last_sql = GetLastStmtInConn::new(self).format();
                        let err_bytes = err_str_for_log(&err, &redact_mode);
                        tidb_base::log_info!(
                            "command dispatched failed",
                            "conn" => self.connection_id,
                            "session_alias" => session_alias.as_str(),
                            "connInfo" => conn_info.as_str(),
                            "command" => cmd_name,
                            "status" => status_str.as_str(),
                            "sql" => last_sql.as_str(),
                            "txn_mode" => txn_mode.as_str(),
                            "timestamp" => timestamp,
                            "err" => err_bytes.as_slice(),
                        );
                    }

                    if let Err(err1) = self.write_error(&err, None).await {
                        terror::log(Some(&err1));
                    }
                    self.add_metrics(cmd, start_time, Some(&err));
                } else {
                    self.add_metrics(cmd, start_time, None);
                }

                if read_buf.capacity() > 64 * 1024 {
                    read_buf = Vec::with_capacity(256);
                }
                if self.write_buf.capacity() > 64 * 1024 {
                    self.write_buf = Vec::new();
                }
                if self.last_packet.capacity() > 64 * 1024 {
                    self.last_packet = Vec::new();
                }

                if let Some(pkt) = self.pkt.as_mut() {
                    pkt.set_sequence(0);
                    pkt.set_compressed_sequence(0);
                }
            }
        })
        .await;

        if let Err((payload, bt)) = loop_res {
            self.clear_shadow_state();
            let err_msg = if let Some(s) = payload.downcast_ref::<&str>() {
                (*s).to_owned()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else if let Some(e) = payload.downcast_ref::<Error>() {
                e.to_string()
            } else {
                "panic".to_owned()
            };
            let session_alias = self
                .ctx
                .as_ref()
                .map(|c| c.session_alias())
                .unwrap_or_default();
            let last_sql = GetLastStmtInConn::new(self).format();
            let stack = bt.unwrap_or_else(|| {
                tidb_base::errors::format_backtrace_string(
                    &std::backtrace::Backtrace::force_capture(),
                )
            });
            tidb_base::log_error!(
                "connection running loop panic",
                "conn" => self.connection_id,
                "session_alias" => session_alias.as_str(),
                "lastSQL" => last_sql.as_str(),
                "err" => err_msg.as_str(),
                "stack" => stack.as_str(),
            );
            let err = errors::new(err_msg);
            if let Err(write_err) = self.write_error(&err, None).await {
                terror::log(Some(&write_err));
            }
            tidb_metrics::panicked(tidb_metrics::PANIC_SESSION);
        }

        if self.get_status() != CONN_STATUS_SHUTDOWN
            && let Err(err) = self.close()
        {
            terror::log(Some(&err));
        }
        self.quit_done.store(true, Ordering::SeqCst);
        self.quit.notify_waiters();
    }

    /// Records command totals, query duration, RPC count, and processed keys in `tidb-metrics`,
    /// skipping DDL queries (`LastExecuteDDL`), matching Go `conn.go:1259-1306`.
    // go: clientConn.addMetrics L2 (omits TxnWriteThroughputSLI write-throughput metric)
    pub fn add_metrics(&self, cmd: u8, start_time: Instant, err: Option<&Error>) {
        let cost = start_time.elapsed();
        if let Some(ctx) = self.ctx.as_ref()
            && ctx.try_add_metrics(cmd, cost, err)
        {
            return;
        }
        if cmd == mysql::ComQuery && self.ctx.as_ref().is_some_and(|c| c.is_last_execute_ddl()) {
            return;
        }
        let resource_group_name = self.current_resource_group_name();
        tidb_metrics::query_total_inc(cmd, err.is_none(), &resource_group_name);

        let (sql_type, stmt_rg, db_names, req_count, processed_keys) = match self.ctx.as_ref() {
            Some(ctx) => {
                let st = ctx.stmt_type();
                let sql_type = if st.is_empty() {
                    tidb_metrics::GENERAL.to_owned()
                } else {
                    st
                };
                let (req_cnt, processed) = ctx.exec_details_metrics();
                (
                    sql_type,
                    ctx.stmt_resource_group_name(),
                    ctx.db_names(),
                    req_cnt,
                    processed,
                )
            }
            None => (
                tidb_metrics::GENERAL.to_owned(),
                resource_group_name,
                vec![String::new()],
                0,
                None,
            ),
        };

        for db_name in &db_names {
            tidb_metrics::observe_query_duration(&sql_type, db_name, &stmt_rg, cost);
            tidb_metrics::observe_query_rpc_count(&sql_type, db_name, req_count as f64);
            if let Some(keys) = processed_keys {
                tidb_metrics::observe_query_processed_keys(&sql_type, db_name, keys as f64);
            }
        }
    }

    /// Dispatches one MySQL protocol command packet (`data[0]` = `COM_*` opcode), acquiring an
    /// admission token, refreshing `InputDecoder` for non-UTF-8 charsets, updating `ProcessInfo`,
    /// and resetting `SqlKiller` and packet counters on exit.
    // go: clientConn.dispatch L2 (omits pprof/TopSQL/OpenTracing)
    pub async fn dispatch(&mut self, data: &[u8]) -> Result<(), Error> {
        // Defensively clear any leftover shadow state before starting a new command.
        self.clear_shadow_state();
        let now_instant = Instant::now();
        let now_sys = SystemTime::now();
        let in_txn = self
            .ctx
            .as_ref()
            .is_some_and(|c| (c.status() & mysql::ServerStatusInTrans) > 0);
        tidb_metrics::command_started(
            now_instant.saturating_duration_since(self.last_active),
            in_txn,
        );

        let cancel_tok = match self.reusable_dispatch_cancel.take() {
            Some(tok) if !tok.is_cancelled() => tok,
            _ => CancellationToken::new(),
        };
        *self.dispatch_cancel.write() = Some(cancel_tok);

        self.last_packet.clear();
        if self.last_packet.capacity() > 64 * 1024 && data.len() <= 64 * 1024 {
            self.last_packet = Vec::with_capacity(data.len());
        }
        self.last_packet.extend_from_slice(data);
        let cmd = data[0];
        let mut payload = &data[1..];

        // Top SQL process/statement tag attachment (`pkg/server/conn.go:1341-1346`, N9 D3 `#116` / `#122`).
        // Gated on `top_sql_enabled()` so OFF mode incurs zero extra heap allocations per command.
        let _topsql_proc_guard = if tidb_sessionctx::topsql_state::top_sql_enabled() {
            let usages = self.ctx.as_ref().and_then(|c| c.sql_cpu_usages());
            let (sql_id, sink) = match usages {
                Some(u) => (
                    u.alloc_new_sql_id(),
                    Some(Arc::new(tidb_observe::topsql::WeakSqlCpuSink::new(&u))
                        as Arc<dyn tidb_runtime::topsql_cpu::StmtCpuSink>),
                ),
                None => (0, None),
            };
            let (sampled, weight, account_stmt_cpu) =
                tidb_observe::topsql::sample_top_sql_decision();
            Some(tidb_observe::topsql::attach_and_register_process_info(
                self.connection_id,
                sql_id,
                sink,
                sampled,
                weight,
                account_stmt_cpu,
            ))
        } else {
            None
        };

        let (limiter, token) = match self.server.as_ref().map(Arc::clone) {
            Some(server) => {
                let (lim, tok) = server.get_token_with_limiter().await;
                (Some(lim), Some(tok))
            }
            None => (None, None),
        };
        let killer = self.ctx.as_ref().map(|c| c.sql_killer());
        if let Some(k) = killer.as_ref() {
            k.reset();
        }
        // vars.SQLCPUUsages.ResetCPUTimes(): the TiDB / TiKV CPU times of the slow log
        // (`Tidb_cpu_time`, `Tikv_cpu_time`) are per command.
        // Also snapshot `TraceInfo` (`connection_id`, `session_alias`) once per command packet
        // (matching Go `pkg/server/conn.go:1103-1112`, `#1454`).
        let _cmd_trace_guard = self
            .ctx
            .as_ref()
            .and_then(|c| c.as_tidb_session())
            .map(|se| {
                se.vars().sql_cpu_usages.reset_cpu_times();
                se.enter_command_trace_info()
            });
        let _guard = DispatchGuard {
            limiter,
            token,
            killer,
        };

        if let Some(ctx) = self.ctx.as_deref_mut()
            && cmd < mysql::ComEnd
        {
            ctx.set_command_value(cmd);
        }

        // For ComStmtPrepare, strip optional single trailing NUL byte (Go issue #1989 / #39132);
        // ComQuery strips NUL and decodes via shared `dispatch_com_query` so `dispatch` and
        // `dispatch_shadow_exec` execute identical query entry logic (including #582 raw-byte parse).
        if cmd == mysql::ComStmtPrepare && payload.last() == Some(&0) {
            payload = &payload[..payload.len() - 1];
        }

        // Raw command bytes pass directly to per-token parser / command handlers without upfront
        // whole-payload InputDecoder / UTF-8 validation (#582).
        if let Some(ctx) = self.ctx.as_deref_mut() {
            match cmd {
                mysql::ComPing
                | mysql::ComStmtClose
                | mysql::ComStmtSendLongData
                | mysql::ComStmtReset
                | mysql::ComSetOption
                | mysql::ComChangeUser => {
                    ctx.set_process_info("", now_sys, cmd, 0);
                }
                mysql::ComInitDB => {
                    let client_cs = ctx
                        .character_set_client_fast()
                        .map(str::to_owned)
                        .or_else(|| ctx.get_character_set_client().ok())
                        .unwrap_or_default();
                    let enc = if client_cs.is_empty() {
                        tidb_parser::gocharset::encoding::Encoding::UTF8
                    } else {
                        tidb_parser::resolve_parse_encoding(&client_cs)
                    };
                    let (decoded_bytes, _) =
                        enc.transform(payload, tidb_parser::gocharset::encoding::OpDecodeReplace);
                    let decoded = match std::str::from_utf8(decoded_bytes.as_ref()) {
                        Ok(s) => s.to_owned(),
                        Err(_) => tidb_parser::go_utf8_replace_per_byte(decoded_bytes.as_ref()),
                    };
                    let info = format!("use {decoded}");
                    ctx.set_process_info(&info, now_sys, cmd, 0);
                }
                _ => {}
            }
        }

        let res = match cmd {
            mysql::ComQuit => Err(crate::packetio::ERR_EOF.share()),
            mysql::ComInitDB => match self.use_db_bytes(payload).await {
                Ok(()) => self.write_ok(None).await,
                Err(err) => Err(err),
            },
            mysql::ComQuery => self.dispatch_com_query(payload).await,
            mysql::ComFieldList => self.handle_field_list_bytes(payload).await,
            mysql::ComRefresh => {
                // Match Go conn.go:1423: index payload[0] directly (empty payload panics and
                // is recovered by ClientConn::run as 1105; Rust writes the Rust panic message
                // "index out of bounds: ...", whereas Go writes
                // "runtime error: index out of range [0] with length 0").
                let sub_cmd = payload[0];
                self.handle_refresh(sub_cmd).await
            }
            mysql::ComShutdown => {
                self.handle_query("SHUTDOWN").await?;
                self.write_ok(None).await
            }
            mysql::ComStatistics => self.write_stats().await,
            mysql::ComPing => {
                if self.server.as_ref().is_none_or(|s| s.is_healthy()) {
                    self.write_ok(None).await
                } else {
                    Err(ErrServerShutdown.clone())
                }
            }
            mysql::ComChangeUser => self.handle_change_user(payload).await,
            mysql::ComStmtPrepare => self.handle_stmt_prepare_bytes(payload).await,
            mysql::ComStmtExecute => self.handle_stmt_execute(payload).await,
            mysql::ComStmtSendLongData => self.handle_stmt_send_long_data(payload),
            mysql::ComStmtClose => self.handle_stmt_close(payload).await,
            mysql::ComStmtReset => self.handle_stmt_reset(payload).await,
            mysql::ComSetOption => self.handle_set_option(payload).await,
            mysql::ComStmtFetch => self.handle_stmt_fetch(payload).await,
            mysql::ComResetConnection => self.handle_reset_connection().await,
            COM_SHADOW_EXEC if self.effective_shadow_exec_config().enabled => {
                self.dispatch_shadow_exec(data, payload, now_instant).await
            }
            _ => Err(terror::ClassServer.synthesize(
                errno::ErrUnknown,
                format!("command {cmd} not supported now"),
            )),
        };

        let mut end_instant = None;
        if let Some(ctx) = self.ctx.as_deref_mut() {
            if matches!(
                cmd,
                mysql::ComQuery | mysql::ComStmtExecute | COM_SHADOW_EXEC
            ) {
                let end = Instant::now();
                ctx.command_done(end.saturating_duration_since(now_instant));
                end_instant = Some(end);
            }
            ctx.set_process_info("", now_sys, mysql::ComSleep, 0);
            ctx.reset_packet_bytes();
        }
        if let Some(tok) = self.dispatch_cancel.write().take()
            && !tok.is_cancelled()
        {
            self.reusable_dispatch_cancel = Some(tok);
        }
        self.last_active = end_instant.unwrap_or_else(Instant::now);
        res
    }

    // glue: shared COM_QUERY entry path used by both dispatch() and dispatch_shadow_exec()
    async fn dispatch_com_query(&mut self, mut payload: &[u8]) -> Result<(), Error> {
        // Strip optional single trailing NUL byte (Go issue #1989 / #39132).
        if payload.last() == Some(&0) {
            payload = &payload[..payload.len() - 1];
        }
        self.handle_query_bytes(payload).await
    }

    /// Dispatches an opt-in `COM_SHADOW_EXEC (0xf8)` envelope (`brief.md` §3.3.1 / §3.3.2):
    /// validates the 165-byte header, binds `ExternalReadConfig` and `DigestPacketSink` under a
    /// cancellation/panic-safe drop guard, runs the inner `COM_QUERY` or `COM_STMT_EXECUTE` frame
    /// through the shared native command handlers with zero result bytes sent over the socket,
    /// invokes [`ShadowCompareHandler`], and writes one compact MySQL OK packet (`shadow:<verdict>`).
    // glue: COM_SHADOW_EXEC (0xf8) envelope dispatcher (no Go counterpart)
    async fn dispatch_shadow_exec(
        &mut self,
        data: &[u8],
        payload: &[u8],
        start_instant: Instant,
    ) -> Result<(), Error> {
        let max_allowed = self
            .ctx
            .as_ref()
            .map_or(DefMaxAllowedPacket, |c| c.max_allowed_packet());
        if (data.len() as u64) > max_allowed {
            return Err(crate::err::ErrNetPacketTooLarge.clone());
        }

        let (header, inner_frame) = ShadowEnvelopeHeader::decode(payload)?;
        let inner_cmd = header.inner_cmd;
        let inner_payload = &inner_frame[1..];
        let shadow_cfg = self.effective_shadow_exec_config();

        self.last_packet.clear();
        self.last_packet.extend_from_slice(inner_frame);

        let has_new_stack = self
            .ctx
            .as_ref()
            .and_then(|c| c.as_tidb_session())
            .is_some();
        if !has_new_stack {
            let err = shadow_unsupported_error("requires new-stack session");
            let m = error_to_wire_sql_error(&err);
            let mut sink = DigestPacketSink::new(header.expected.proto_mode);
            sink.record_error(m.code, format_sql_state(&m.state), &m.message);
            let digest_out = sink.finalize();
            let redact_mode = effective_shadow_redact_mode(self.ctx.as_deref());
            let raw_sql = match inner_cmd {
                mysql::ComQuery => {
                    let s = inner_payload.strip_suffix(&[0]).unwrap_or(inner_payload);
                    String::from_utf8_lossy(s).into_owned()
                }
                mysql::ComStmtExecute if inner_payload.len() >= 4 => {
                    let stmt_id = u32::from_le_bytes([
                        inner_payload[0],
                        inner_payload[1],
                        inner_payload[2],
                        inner_payload[3],
                    ]);
                    self.prepared_stmt_to_string_no_args(stmt_id)
                }
                _ => String::new(),
            };
            let input = ShadowExecInput {
                conn_id: self.connection_id,
                header,
                actual: digest_out.digest,
                sample_rows: digest_out.sample_rows,
                sample_truncated: digest_out.sample_truncated,
                actual_err: Some(err),
                actual_err_msg: digest_out.err_msg,
                external_report: None,
                physical_plan: None,
                raw_sql,
                elapsed: start_instant.elapsed(),
                redact_mode,
                order_checked: false,
                order_violated: false,
                first_order_violation_row: None,
                param_types: Vec::new(),
                bound_params_redacted: Vec::new(),
            };
            let outcome = match self.effective_shadow_compare_handler() {
                Some(handler) => handler.on_shadow_exec(input),
                None => default_shadow_digest_verdict(&input),
            };
            return self.write_shadow_ok(&outcome.ok_info_message()).await;
        }

        // RAII guard ensures `shadow_sink` and `ExternalReadConfig` are always cleared even if
        // this future is dropped/cancelled mid-await or unwinds outside `ClientConn::run()`.
        struct ShadowDispatchGuard<'a>(&'a mut ClientConn);
        impl Drop for ShadowDispatchGuard<'_> {
            fn drop(&mut self) {
                self.0.clear_shadow_state();
            }
        }
        let guard = ShadowDispatchGuard(self);

        if let Some(ctx) = guard.0.ctx.as_deref_mut() {
            ctx.set_command_value(inner_cmd);
            if let Some(se) = ctx.as_tidb_session_mut() {
                se.set_external_read_config(
                    header.external_read_config(shadow_cfg.schema_wait_timeout),
                );
            }
        }
        guard.0.shadow_sink = Some(Box::new(DigestPacketSink::new(header.expected.proto_mode)));

        // A shadow read runs one statement at the timestamp of its envelope. It must not enter or
        // run inside a transaction of several statements, whose timestamp is another one.
        let txn_refusal = guard
            .0
            .ctx
            .as_deref()
            .and_then(|c| c.as_tidb_session())
            .and_then(|se| {
                if se.vars().in_txn() {
                    Some("explicit transaction")
                } else if !se.vars().is_autocommit() {
                    Some("autocommit=0")
                } else {
                    None
                }
            });

        let mut raw_sql = String::new();
        let inner_res: Result<(), Error> = match (txn_refusal, inner_cmd) {
            (Some(reason), _) => Err(shadow_unsupported_error(reason)),
            (None, mysql::ComQuery) => {
                let s = inner_payload.strip_suffix(&[0]).unwrap_or(inner_payload);
                raw_sql = String::from_utf8_lossy(s).into_owned();
                guard.0.dispatch_com_query(inner_payload).await
            }
            (None, mysql::ComStmtExecute) => {
                if inner_payload.len() >= 4 {
                    let stmt_id = u32::from_le_bytes([
                        inner_payload[0],
                        inner_payload[1],
                        inner_payload[2],
                        inner_payload[3],
                    ]);
                    raw_sql = guard.0.prepared_stmt_to_string_no_args(stmt_id);
                }
                guard.0.handle_stmt_execute(inner_payload).await
            }
            _ => unreachable!("ShadowEnvelopeHeader::decode restricts inner_cmd to 0x03 | 0x17"),
        };

        let mut sink = guard
            .0
            .shadow_sink
            .take()
            .expect("shadow_sink installed for COM_SHADOW_EXEC");
        let (external_report, physical_plan, redact_mode) = match guard.0.ctx.as_deref_mut() {
            Some(ctx) => {
                let redact_mode = effective_shadow_redact_mode(Some(&*ctx));
                let (report, plan) = match ctx.as_tidb_session_mut() {
                    Some(se) => {
                        se.clear_external_read_config();
                        (se.last_external_read_report(), se.take_last_executed_plan())
                    }
                    None => (None, None),
                };
                (report, plan, redact_mode)
            }
            None => (None, None, errors::RedactLogDisable.to_owned()),
        };
        drop(guard);

        // Fatal transport / server errors must propagate to `ClientConn::run()` so undetermined
        // connections close and `ErrCritical` halts the server instead of replying with `OK`.
        if let Err(ref err) = inner_res
            && (is_eof_error(err)
                || terror::ErrResultUndetermined.equal(err)
                || terror::ErrCritical.equal(err))
        {
            return Err(err.clone());
        }

        let actual_err = match inner_res {
            Ok(()) => None,
            Err(err) => {
                let m = error_to_wire_sql_error(&err);
                sink.record_error(m.code, format_sql_state(&m.state), &m.message);
                Some(err)
            }
        };

        let digest_out = sink.finalize();
        let input = ShadowExecInput {
            conn_id: self.connection_id,
            header,
            actual: digest_out.digest,
            sample_rows: digest_out.sample_rows,
            sample_truncated: digest_out.sample_truncated,
            actual_err,
            actual_err_msg: digest_out.err_msg,
            external_report,
            physical_plan,
            raw_sql,
            elapsed: start_instant.elapsed(),
            redact_mode,
            order_checked: digest_out.order_checked,
            order_violated: digest_out.order_violated,
            first_order_violation_row: digest_out.first_order_violation_row,
            param_types: digest_out.param_types,
            bound_params_redacted: digest_out.bound_params,
        };

        let outcome = match self.effective_shadow_compare_handler() {
            Some(handler) => handler.on_shadow_exec(input),
            None => default_shadow_digest_verdict(&input),
        };
        self.write_shadow_ok(&outcome.ok_info_message()).await
    }

    /// Writes the single compact MySQL OK packet returned to TiProxy after `COM_SHADOW_EXEC`.
    // glue: compact wire OK writer for COM_SHADOW_EXEC (no Go counterpart)
    async fn write_shadow_ok(&mut self, info_msg: &str) -> Result<(), Error> {
        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        let mut data = self.take_write_buf();
        data.push(mysql::OKHeader);
        dump::length_encoded_int(&mut data, 0);
        dump::length_encoded_int(&mut data, 0);
        if self.capability & mysql::ClientProtocol41 > 0 {
            dump::uint16(&mut data, status);
            dump::uint16(&mut data, 0);
        }
        if !info_msg.is_empty() {
            dump::length_encoded_string(&mut data, info_msg.as_bytes());
        }
        let write_res = self.write_packet(&mut data).await;
        self.restore_write_buf(data);
        write_res?;
        match self.pkt.as_mut() {
            Some(pkt) => pkt.flush().await,
            None => Ok(()),
        }
    }

    /// Writes the `COM_STATISTICS` (`0x09`) server statistics string packet matching Go
    /// `pkg/server/conn.go:1468-1489`.
    // go: clientConn.writeStats L1
    pub async fn write_stats(&mut self) -> Result<(), Error> {
        let mut uptime: i64 = 0;
        if let Some(server) = self.server.as_ref() {
            match server.start_timestamp() {
                Err(err) => {
                    tidb_base::log_error!(
                        "Failed to get ServerInfo for uptime status",
                        "error" => &err,
                    );
                }
                Ok(start_ts) => {
                    let now_secs = SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs() as i64;
                    uptime = now_secs.saturating_sub(start_ts);
                }
            }
        }
        let msg = format!(
            "Uptime: {uptime}  Threads: 0  Questions: 0  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: 0.000"
        );
        let mut data = Vec::with_capacity(4 + msg.len());
        data.extend_from_slice(&[0u8; 4]);
        data.extend_from_slice(msg.as_bytes());
        self.write_packet(&mut data).await?;
        self.flush(None).await
    }

    /// Switches the active database by parsing and executing `use \`<db>\``.
    // glue: UTF-8 wrapper delegating to ClientConn::use_db_bytes
    pub async fn use_db(&mut self, db: &str) -> Result<(), Error> {
        self.use_db_bytes(db.as_bytes()).await
    }

    /// Raw-bytes entry point for switching the active database (`COM_INIT_DB`, handshake default
    /// database, `COM_CHANGE_USER`, and `COM_RESET_CONNECTION`; `#582`).
    // go: clientConn.useDB L2 (raw-byte entry point passing wire bytes to per-token charset parser per #582)
    pub async fn use_db_bytes(&mut self, db: &[u8]) -> Result<(), Error> {
        let start = Instant::now();
        let mut sql = Vec::with_capacity(6 + db.len());
        sql.extend_from_slice(b"use `");
        sql.extend_from_slice(db);
        sql.push(b'`');
        let (mut stmts, _warns) = {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.parse_bytes(&sql)?
        };
        let Some(stmt) = stmts.drain(..).next() else {
            return Err(mysql::ErrMalformPacket.clone());
        };
        {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            let res = ctx.execute_stmt(stmt).await;
            // glue: the USE runs outside a COM_QUERY / COM_STMT_EXECUTE (the handshake,
            // COM_INIT_DB, COM_RESET_CONNECTION), whose dispatch exit would end it: end it
            // here, so the next command's statement is counted and labelled on its own.
            ctx.command_done(start.elapsed());
            let _ = res?;
        }
        self.dbname = db.to_vec();
        Ok(())
    }

    /// Flushes buffered outgoing packets, records `WriteSQLRespDuration`, and increments warning
    /// counters matching Go `clientConn.flush`.
    // go: clientConn.flush L1
    pub async fn flush(&mut self, stmt_detail: Option<&mut StmtExecDetails>) -> Result<(), Error> {
        if self.shadow_sink.is_some() {
            return Ok(());
        }
        let start_time = stmt_detail.as_ref().map(|_| Instant::now());
        let res = match self.pkt.as_mut() {
            Some(pkt) => pkt.flush().await,
            None => Ok(()),
        };
        if let (Some(detail), Some(start)) = (stmt_detail, start_time) {
            detail.write_sql_resp_duration = detail
                .write_sql_resp_duration
                .saturating_add(i64::try_from(start.elapsed().as_nanos()).unwrap_or(i64::MAX));
        }
        if let Some(ctx) = self.ctx.as_ref()
            && ctx.warning_count() > 0
        {
            for warn in ctx.warnings() {
                let code = warn.err.code();
                if code > 0 && code <= u16::MAX as isize {
                    errno::increment_warning(code as u16, &self.user, &self.peer_host);
                }
            }
        }
        res
    }

    /// Writes a standard OK packet with current session status and flushes.
    // go: clientConn.writeOK L1
    pub async fn write_ok(
        &mut self,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        self.write_ok_with(mysql::OKHeader, true, status, stmt_detail)
            .await
    }

    /// Writes an OK (or EOF-as-OK when `ClientDeprecateEOF` is set) packet.
    // go: clientConn.writeOkWith L1
    pub async fn write_ok_with(
        &mut self,
        header: u8,
        flush: bool,
        status: u16,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let (msg, affected_rows, last_insert_id, warn_cnt) = match self.ctx.as_ref() {
            Some(ctx) => (
                ctx.last_message(),
                ctx.affected_rows(),
                ctx.last_insert_id(),
                ctx.warning_count(),
            ),
            None => (String::new(), 0, 0, 0),
        };

        if let Some(sink) = self.shadow_sink.as_mut() {
            if header == mysql::EOFHeader {
                sink.finish_result_set(warn_cnt);
            } else {
                sink.record_ok(affected_rows, warn_cnt);
            }
            return Ok(());
        }

        let enclen = if !msg.is_empty() {
            length_encoded_int_size(msg.len() as u64) + msg.len()
        } else {
            0
        };

        let mut data = self.take_write_buf();
        data.push(header);
        dump::length_encoded_int(&mut data, affected_rows);
        dump::length_encoded_int(&mut data, last_insert_id);
        if self.capability & mysql::ClientProtocol41 > 0 {
            dump::uint16(&mut data, status);
            dump::uint16(&mut data, warn_cnt);
        }
        if enclen > 0 {
            // Although MySQL manual says the info message is string<EOF>,
            // it is actually string<lenenc>.
            dump::length_encoded_string(&mut data, msg.as_bytes());
        }

        let write_res = self.write_packet(&mut data).await;
        self.restore_write_buf(data);
        write_res?;
        if flush {
            return self.flush(stmt_detail).await;
        }
        Ok(())
    }

    /// Writes a MySQL ERR packet, updates `last_code`, increments error statistics, and flushes.
    // go: clientConn.writeError L1
    pub async fn write_error(
        &mut self,
        e: &Error,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let m = error_to_wire_sql_error(e);

        self.last_code = m.code;
        if let Some(sink) = self.shadow_sink.as_mut() {
            sink.record_error(m.code, format_sql_state(&m.state), &m.message);
            return Ok(());
        }
        let code = m.code;
        let mut data = self.take_write_buf();
        data.push(mysql::ErrHeader);
        data.push((m.code & 0xff) as u8);
        data.push((m.code >> 8) as u8);
        if self.capability & mysql::ClientProtocol41 > 0 {
            data.push(b'#');
            data.extend_from_slice(m.state.as_bytes());
        }
        data.extend_from_slice(&m.message);

        let write_res = self.write_packet(&mut data).await;
        self.restore_write_buf(data);
        let res = match write_res {
            Ok(()) => self.flush(stmt_detail).await,
            Err(err) => Err(err),
        };
        errno::increment_error(code, &self.user, &self.peer_host);
        res
    }

    /// Writes an EOF packet, or an OK-with-EOF-header packet when `ClientDeprecateEOF` is set.
    /// Does not flush the stream because more packets may follow.
    // go: clientConn.writeEOF L1
    pub async fn write_eof(
        &mut self,
        server_status: u16,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        if let Some(sink) = self.shadow_sink.as_mut() {
            let warn_cnt = self.ctx.as_ref().map_or(0, |c| c.warning_count());
            sink.finish_result_set(warn_cnt);
            return Ok(());
        }
        if self.capability & mysql::ClientDeprecateEOF > 0 {
            return self
                .write_ok_with(mysql::EOFHeader, false, server_status, stmt_detail)
                .await;
        }

        let warn_cnt = self.ctx.as_ref().map_or(0, |c| c.warning_count());
        let mut data = self.take_write_buf();
        data.push(mysql::EOFHeader);
        if self.capability & mysql::ClientProtocol41 > 0 {
            dump::uint16(&mut data, warn_cnt);
            dump::uint16(&mut data, server_status);
        }
        let res = self.write_packet(&mut data).await;
        self.restore_write_buf(data);
        res
    }

    /// Parses and executes a SQL query string (single or multi-statement), enforcing
    /// `CLIENT_MULTI_STATEMENTS` / `tidb_multi_statement_mode` (`OFF` -> `8130`, `WARN` ->
    /// `8130` warning, `ON` -> allow) and setting `SERVER_MORE_RESULTS_EXISTS` on non-final
    /// statements, matching Go `pkg/server/conn.go:1747-1863`.
    // glue: UTF-8 wrapper delegating to ClientConn::handle_query_bytes
    pub async fn handle_query(&mut self, sql: &str) -> Result<(), Error> {
        self.handle_query_bytes(sql.as_bytes()).await
    }

    /// Raw-bytes entry point for `COM_QUERY` (`#582`): passes wire bytes directly to
    /// `QueryCtx::parse_bytes` and preserves raw bytes across retries.
    // go: clientConn.handleQuery L2 (raw-byte entry point)
    pub async fn handle_query_bytes(&mut self, sql: &[u8]) -> Result<(), Error> {
        let (stmts, mut parser_warns) = {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.set_alloc(Some(Arc::clone(&self.chunk_alloc)));
            ctx.parse_bytes(sql)?
        };

        if stmts.is_empty() {
            if self.shadow_sink.is_some() {
                return Err(shadow_unsupported_error(
                    "empty query is not allowed in COM_SHADOW_EXEC",
                ));
            }
            return self.write_ok(None).await;
        }

        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.set_in_multi_stmts(false);
        }

        if stmts.len() > 1 {
            if self.shadow_sink.is_some() {
                return Err(shadow_unsupported_error(
                    "multi-statement query is not allowed in COM_SHADOW_EXEC",
                ));
            }
            // Fall back to cc.capability when 0 (synthetic contexts leaving SessionVars.ClientCapability unset); matches Go whenever the session sets it.
            let capabilities = self
                .ctx
                .as_ref()
                .map(|c| c.client_capability())
                .filter(|&cap| cap != 0)
                .unwrap_or(self.capability);
            if capabilities & mysql::ClientMultiStatements == 0 {
                let mode = self
                    .ctx
                    .as_ref()
                    .map_or(OffInt, |c| c.multi_statement_mode());
                if mode == OffInt {
                    return Err(ErrMultiStatementDisabled.clone());
                } else if mode != OnInt {
                    parser_warns.push(SQLWarn {
                        level: WarnLevelWarning.into(),
                        err: ErrMultiStatementDisabled.clone(),
                    });
                }
            }
            if let Some(ctx) = self.ctx.as_deref_mut() {
                ctx.set_in_multi_stmts(true);
            }
            tidb_metrics::multi_query(stmts.len());
        } else if self.shadow_sink.is_some() && !self.is_shadow_allowed_query_stmt(&stmts[0].node) {
            return Err(shadow_unsupported_error(
                "non-read statement is not allowed in COM_SHADOW_EXEC",
            ));
        }

        let total = stmts.len();
        let mut final_res = Ok(());
        for (i, stmt) in stmts.into_iter().enumerate() {
            let is_last = i + 1 == total;
            let raw_bytes = if total > 1 {
                Some(stmt.orig_bytes().to_vec())
            } else {
                None
            };
            let (retryable, res) = self
                .handle_stmt_with_source_bytes(stmt, &parser_warns, is_last, Some(sql))
                .await;
            if let Err(mut err) = res {
                let (action, txn_res) = match self.ctx.as_deref_mut() {
                    Some(ctx) => ctx.on_stmt_error_for_next_action(
                        tidb_sessiontxn::StmtErrorHandlePoint::StmtErrAfterQuery,
                        err.clone(),
                    ),
                    None => tidb_sessiontxn::error_action(err.clone()),
                };
                if let Err(txn_err) = txn_res {
                    err = txn_err;
                    final_res = Err(err);
                    break;
                }
                if retryable && action == tidb_sessiontxn::StmtErrorAction::StmtActionRetryReady {
                    let retry_src = raw_bytes.as_deref().unwrap_or(sql);
                    let retry_stmt = {
                        let ctx = self
                            .ctx
                            .as_deref_mut()
                            .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
                        let mut reparsed = ctx.parse_bytes(retry_src)?.0;
                        reparsed
                            .drain(..)
                            .next()
                            .ok_or_else(|| errors::new("retry statement missing after reparse"))?
                    };
                    if let Some(ctx) = self.ctx.as_deref_mut() {
                        ctx.set_retrying(true);
                    }
                    if let Some(sink) = self.shadow_sink.as_mut() {
                        sink.reset();
                    }
                    let (_retryable2, retry_res) = self
                        .handle_stmt_with_source_bytes(
                            retry_stmt,
                            &parser_warns,
                            is_last,
                            Some(retry_src),
                        )
                        .await;
                    if let Some(ctx) = self.ctx.as_deref_mut() {
                        ctx.set_retrying(false);
                    }
                    if let Err(retry_err) = retry_res {
                        final_res = Err(retry_err);
                        break;
                    }
                    continue;
                }
                // TiFlash fallback on ErrTiFlashServerTimeout / IsolationReadEngines is omitted (L2 above).
                final_res = Err(err);
                break;
            }
        }
        final_res
    }

    /// Cancels the active command dispatch token, if any (Go `conn.go:2078-2085`).
    // go: clientConn.cancelDispatch L1
    pub fn cancel_dispatch(&self) {
        if let Some(t) = self.dispatch_cancel.read().as_ref() {
            t.cancel();
        }
    }

    /// Executes one parsed statement, attaching `parser_warns` to the final statement or setting
    /// `SERVER_MORE_RESULTS_EXISTS` on non-final statements, and streams any `ResultSet` or OK
    /// response packet (Go `pkg/server/conn.go:2108-2196`).
    // go: clientConn.handleStmt L2 (read-only node omits LOAD DATA LOCAL / file-transfer branches)
    pub async fn handle_stmt(
        &mut self,
        stmt: QueryStmt,
        warns: &[SQLWarn],
        last_stmt: bool,
    ) -> (bool, Result<(), Error>) {
        self.handle_stmt_with_source_bytes(stmt, warns, last_stmt, None)
            .await
    }

    /// `context.WithValue(ctx, execdetails.StmtExecDetailKey, &stmtDetail)` (M-GOCTX): the
    /// statement's `StmtExecDetails` as the new stack's session reads it (the slow log's
    /// `Write_sql_response_total`). Go shares one pointer between the context and the writer;
    /// here the value is copied to the session when the statement starts and again before its
    /// result set is closed.
    // glue: the StmtExecDetailKey context value (M-GOCTX)
    pub(crate) fn set_stmt_exec_details(&mut self, stmt_detail: StmtExecDetails) {
        if let Some(se) = self
            .ctx
            .as_deref_mut()
            .and_then(|ctx| ctx.as_tidb_session_mut())
        {
            se.set_stmt_exec_details(Some(stmt_detail));
        }
    }

    // go-part: clientConn.handleStmt L2
    async fn handle_stmt_with_source_bytes(
        &mut self,
        stmt: QueryStmt,
        warns: &[SQLWarn],
        last_stmt: bool,
        source_bytes: Option<&[u8]>,
    ) -> (bool, Result<(), Error>) {
        // TODO(audit-plugin #448): Go calls cc.audit(context.Background(), plugin.Starting) at pkg/server/conn.go:2116

        let mut stmt_detail = StmtExecDetails::default();
        self.set_stmt_exec_details(stmt_detail);
        let checking_alive = self.ctx.as_ref().is_some_and(|c| {
            c.check_connection_alive_during_execute()
                || c.as_tidb_session().is_some_and(|se| {
                    should_install_connection_alive_during_execute(&stmt.node, se.vars())
                })
        });
        let mut alive_guard = if checking_alive {
            self.install_connection_alive_guard()
        } else {
            None
        };

        let exec_res = match (self.ctx.as_deref_mut(), source_bytes) {
            (Some(ctx), Some(src)) => ctx.execute_stmt_with_source_bytes(stmt, src).await,
            (Some(ctx), None) => ctx.execute_stmt(stmt).await,
            (None, _) => Err(errors::new("clientConn has no QueryCtx")),
        };

        let mut rs = match exec_res {
            Ok(rs) => {
                if rs.is_none() {
                    drop(alive_guard.take());
                }
                rs
            }
            Err(err) => {
                drop(alive_guard.take());
                if let Some(ctx) = self.ctx.as_ref() {
                    ctx.detach_mem_disk_tracker();
                }
                return (true, Err(err));
            }
        };

        let mut status = self.ctx.as_ref().map_or(0, |c| c.status());
        if last_stmt {
            if let Some(ctx) = self.ctx.as_deref_mut() {
                ctx.append_warnings(warns);
            }
        } else {
            status |= mysql::ServerMoreResultsExists;
        }

        if let Some(mut result_set) = rs.take() {
            if self.get_status() == CONN_STATUS_SHUTDOWN {
                if !result_set.is_closed()
                    && let Some(ctx) = self.ctx.as_deref_mut()
                {
                    let _ = result_set.close(ctx).await;
                }
                drop(alive_guard.take());
                return (
                    false,
                    Err(tidb_base::dbterror::exeerrors::ErrQueryInterrupted.clone()),
                );
            }

            let res = self
                .write_result_set(&mut *result_set, false, status, 0, Some(&mut stmt_detail))
                .await;
            // Go's StmtExecDetails is a pointer in the context: the write time is read by the
            // slow log when the result set closes.
            self.set_stmt_exec_details(stmt_detail);
            if !result_set.is_closed()
                && let Some(ctx) = self.ctx.as_deref_mut()
            {
                let _ = result_set.close(ctx).await;
            }
            drop(alive_guard.take());
            return match res {
                (_, Ok(())) => (false, Ok(())),
                (retryable, Err(err)) => (retryable, Err(err)),
            };
        }

        drop(alive_guard.take());
        let res = self
            .write_ok_with(mysql::OKHeader, true, status, Some(&mut stmt_detail))
            .await;
        (false, res)
    }

    /// Handles `COM_FIELD_LIST` (`0x04`): returns column definitions (with default values) for
    /// the requested table followed by an EOF packet (Go `pkg/server/conn.go:2319-2339`).
    // glue: UTF-8 wrapper delegating to ClientConn::handle_field_list_bytes
    pub async fn handle_field_list(&mut self, sql: &str) -> Result<(), Error> {
        self.handle_field_list_bytes(sql.as_bytes()).await
    }

    /// Raw-bytes entry point for `COM_FIELD_LIST` (`#582`): splits on `0x00` without
    /// `character_set_client` decoding or `1300`, converting the table name via per-byte `U+FFFD`
    /// replacement (`go_utf8_replace_per_byte`) to match Go's `CIStr` lookup (`session.go:440-469`).
    // go: clientConn.handleFieldList L2 (raw-byte entry point avoiding whole-payload charset decode per #582)
    pub async fn handle_field_list_bytes(&mut self, payload: &[u8]) -> Result<(), Error> {
        let table_bytes = payload.split(|&b| b == 0).next().unwrap_or(&[]);
        let table = match std::str::from_utf8(table_bytes) {
            Ok(s) => s.to_owned(),
            Err(_) => tidb_parser::go_utf8_replace_per_byte(table_bytes),
        };
        let columns = {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.field_list(&table).await?
        };
        let mut data = self.take_write_buf();
        self.init_result_encoder();
        let write_res = async {
            for col in &columns {
                data.truncate(4);
                col.dump_with_default(&mut data, self.rs_encoder.as_mut());
                if let Some(ctx) = self.ctx.as_deref() {
                    ctx.add_out_packet_bytes(data.len() as u64);
                }
                Self::write_packet_parts(self.pkt.as_mut(), &mut data).await?;
            }
            let status = self.ctx.as_ref().map_or(0, |c| c.status());
            self.write_eof(status, None).await?;
            self.flush(None).await
        }
        .await;
        self.restore_write_buf(data);
        if let Some(enc) = self.rs_encoder.as_mut() {
            enc.clean();
        }
        write_res
    }

    /// Installs a synchronous connection-liveness probe on the session's `SqlKiller` and returns
    /// an idempotent cleanup closure that removes the probe only if it is still the active one.
    ///
    /// Retained for the Go `clientConn.setSQLKillerConnectionAlive` port and external callers;
    /// internal query hot paths use [`Self::install_connection_alive_guard`] instead.
    // go: clientConn.setSQLKillerConnectionAlive L1
    pub fn set_sql_killer_connection_alive(&self) -> Box<dyn FnOnce() + Send> {
        let Some(ctx) = self.ctx.as_ref() else {
            return Box::new(|| {});
        };
        let killer = ctx.sql_killer();
        let probe = match self.cached_alive_probe.as_ref() {
            Some(p) => Arc::clone(p),
            None => match self.buf_read_conn.as_ref() {
                Some(conn) => Arc::new(conn.is_alive_probe()),
                None => Arc::new(Box::new(|| true) as AliveFn),
            },
        };
        killer.set_connection_alive_probe(Some(Arc::clone(&probe)));
        Box::new(move || {
            let current = killer.is_connection_alive.load();
            if let Some(cur) = current.as_ref()
                && Arc::ptr_eq(cur, &probe)
            {
                killer.set_connection_alive_probe(None);
            }
        })
    }

    // glue: one-time probe install + zero-CAS AtomicBool guard activation (D16.1 Item 1, rs-native-opt)
    pub(crate) fn install_connection_alive_guard(&mut self) -> Option<ConnectionAliveGuard> {
        let killer = self.ctx.as_ref()?.sql_killer();
        let killer_ptr = Arc::as_ptr(&killer) as usize;
        if self.cached_alive_probe.is_none()
            || self.installed_alive_killer_ptr != killer_ptr
            || killer.is_connection_alive.load().is_none()
        {
            let probe = match self.cached_alive_probe.as_ref() {
                Some(p) => Arc::clone(p),
                None => {
                    let p = match self.buf_read_conn.as_ref() {
                        Some(conn) => Arc::new(conn.is_alive_probe()),
                        None => Arc::new(Box::new(|| true) as AliveFn),
                    };
                    self.cached_alive_probe = Some(Arc::clone(&p));
                    p
                }
            };
            killer.install_connection_alive_probe(Some(probe));
            self.installed_alive_killer_ptr = killer_ptr;
        }
        let prev_enabled = killer.enable_alive_probe();
        Some(ConnectionAliveGuard {
            killer,
            prev_enabled,
        })
    }

    /// Returns whether the underlying connection is still alive (treating unknown `-1` as alive).
    // go: clientConn.isConnectionAlive L1
    pub fn is_connection_alive(&self) -> bool {
        if let Some(conn) = self.buf_read_conn.as_ref() {
            return conn.is_alive() != 0;
        }
        true
    }

    /// Streams a result set directly into `PacketIO`, returning `(retryable, Result<(), Error>)`.
    ///
    /// Wraps execution in [`tidb_base::panic_guard::catch_unwind_future`] matching Go's
    /// `defer recover()`: catches only the 4 runtime kill/OOM codes (`1317`/`3024`/`8175`/`8176`),
    /// logs Go's exact `ERROR "write query result panic"`, and rethrows all other panics.
    // go: clientConn.writeResultSet L2 (catches 4 runtime codes via catch_unwind_future and logs Go panic line)
    pub async fn write_result_set(
        &mut self,
        rs: &mut dyn driver::ResultSet,
        binary: bool,
        server_status: u16,
        fetch_size: usize,
        mut stmt_detail: Option<&mut StmtExecDetails>,
    ) -> (bool, Result<(), Error>) {
        self.init_result_encoder();

        let finish_tok = if let Some(tok) = self.finish_cancel.as_ref() {
            Arc::clone(tok)
        } else {
            match self.fallback_finish_cancel.as_ref() {
                Some(tok) if !tok.is_cancelled() => Arc::clone(tok),
                _ => {
                    let tok = Arc::new(ChildToken::new());
                    self.fallback_finish_cancel = Some(Arc::clone(&tok));
                    tok
                }
            }
        };

        let _write_guard = if self.ctx.is_some() {
            let alive_guard = self
                .install_connection_alive_guard()
                .expect("ctx checked above");
            let killer = Arc::clone(&alive_guard.killer);
            let finish_tok_for_killer = Arc::clone(&finish_tok);
            killer.set_finish_func(Box::new(move || finish_tok_for_killer.cancel()));
            killer.in_write_result_set.store(true, Ordering::SeqCst);
            Some(WriteResultGuard {
                killer,
                _alive_guard: alive_guard,
            })
        } else {
            None
        };

        let fut_res = tidb_base::panic_guard::catch_unwind_future(async {
            if mysql::has_cursor_exists_flag(server_status) {
                let Some(crs) = rs.as_cursor_mut() else {
                    return (false, Err(errors::new("this cursor is not a resultSet")));
                };
                if let Err(err) = self
                    .write_chunks_with_fetch_size(
                        crs,
                        server_status,
                        fetch_size,
                        stmt_detail.as_deref_mut(),
                    )
                    .await
                {
                    return (false, Err(err));
                }
                return (false, self.flush(stmt_detail).await);
            }
            self.write_chunks_with_cancel(
                rs,
                binary,
                server_status,
                stmt_detail,
                Some(&finish_tok),
                true,
            )
            .await
        })
        .await;

        let (err, bt) = match fut_res {
            Ok(res) => {
                if let Some(enc) = self.rs_encoder.as_mut() {
                    enc.clean();
                }
                return res;
            }
            Err((payload, bt)) => {
                if let Some(err) = payload.downcast_ref::<Error>()
                    && tidb_memory::sqlkiller::is_runtime_kill_or_oom_error(err)
                {
                    (err.clone(), bt)
                } else {
                    if let Some(enc) = self.rs_encoder.as_mut() {
                        enc.clean();
                    }
                    drop(_write_guard);
                    std::panic::resume_unwind(payload);
                }
            }
        };

        if let Some(enc) = self.rs_encoder.as_mut() {
            enc.clean();
        }
        let (conn_id, session_alias, last_sql) = self.write_result_panic_log_fields();
        let stack = bt.unwrap_or_else(|| {
            tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture())
        });
        tidb_base::log_error!(
            "write query result panic",
            "conn" => conn_id,
            "session_alias" => session_alias.as_str(),
            "lastSQL" => last_sql.as_str(),
            "stack" => stack.as_str(),
            "recover" => &err,
        );
        (false, Err(err))
    }

    // glue: pre-serialized column-count + ColumnDefinition41 wire writer (#658)
    async fn write_cached_column_info_parts(
        pkt: &mut Option<PacketIO>,
        shadow_sink: Option<&mut DigestPacketSink>,
        rs_encoder: &mut Option<ResultEncoder>,
        data: &mut Vec<u8>,
        meta: &crate::column::CachedColumnMeta,
    ) -> (u64, Result<(), Error>) {
        let Some(wire) = meta.get_or_build_wire(rs_encoder.as_mut()) else {
            return Self::write_column_info_parts(
                pkt,
                shadow_sink,
                rs_encoder,
                data,
                &meta.columns,
            )
            .await;
        };
        if let Some(sink) = shadow_sink {
            sink.begin_result_set(u32::try_from(meta.columns.len()).unwrap_or(u32::MAX));
            for i in 1..wire.packet_offsets.len() {
                let start = wire.packet_offsets[i] as usize + 4;
                let end = wire
                    .packet_offsets
                    .get(i + 1)
                    .map_or(wire.framed_bytes.len(), |&o| o as usize);
                sink.push_column(&wire.framed_bytes[start..end]);
            }
            return (0, Ok(()));
        }
        let Some(pkt_io) = pkt.as_mut() else {
            return (0, Err(mysql::ErrBadConn.clone()));
        };
        let bytes_out = wire.framed_bytes.len() as u64;
        let packet_count = wire.packet_offsets.len();
        let start_seq = pkt_io.sequence();
        if start_seq == 1 {
            let res = pkt_io
                .write_raw_packets(&wire.framed_bytes, packet_count)
                .await;
            return (bytes_out, res);
        }
        data.clear();
        data.extend_from_slice(&wire.framed_bytes);
        for (idx, &off) in wire.packet_offsets.iter().enumerate() {
            data[off as usize + 3] = start_seq.wrapping_add(idx as u8);
        }
        let res = pkt_io.write_raw_packets(data, packet_count).await;
        (bytes_out, res)
    }

    // glue: split-borrow helper writing column count and column info packets into reused buffer
    async fn write_column_info_parts(
        pkt: &mut Option<PacketIO>,
        shadow_sink: Option<&mut DigestPacketSink>,
        rs_encoder: &mut Option<ResultEncoder>,
        data: &mut Vec<u8>,
        columns: &[Info],
    ) -> (u64, Result<(), Error>) {
        if let Some(sink) = shadow_sink {
            sink.begin_result_set(u32::try_from(columns.len()).unwrap_or(u32::MAX));
            for col in columns {
                data.resize(4, 0);
                data.truncate(4);
                col.dump(data, rs_encoder.as_mut());
                sink.push_column(&data[4..]);
            }
            return (0, Ok(()));
        }
        let mut bytes_out = 0u64;
        data.resize(4, 0);
        dump::length_encoded_int(data, columns.len() as u64);
        bytes_out += data.len() as u64;
        if let Err(err) = Self::write_packet_parts(pkt.as_mut(), data).await {
            return (bytes_out, Err(err));
        }
        for col in columns {
            data.truncate(4);
            col.dump(data, rs_encoder.as_mut());
            bytes_out += data.len() as u64;
            if let Err(err) = Self::write_packet_parts(pkt.as_mut(), data).await {
                return (bytes_out, Err(err));
            }
        }
        (bytes_out, Ok(()))
    }

    /// Writes the column-count packet followed by one column-definition packet per column.
    // go: clientConn.writeColumnInfo L1
    pub async fn write_column_info(&mut self, columns: &[Info]) -> Result<(), Error> {
        let mut data = self.take_write_buf();
        let (bytes_out, res) = Self::write_column_info_parts(
            &mut self.pkt,
            self.shadow_sink.as_deref_mut(),
            &mut self.rs_encoder,
            &mut data,
            columns,
        )
        .await;
        if let Some(ctx) = self.ctx.as_deref() {
            ctx.add_out_packet_bytes(bytes_out);
        }
        self.restore_write_buf(data);
        res
    }

    /// Streams chunks from `rs` into `PacketIO`, returning `(first_next, Result<(), Error>)`.
    // go: clientConn.writeChunks L2 (checks kill/finish_cancel once per chunk boundary to avoid torn frames)
    pub async fn write_chunks(
        &mut self,
        rs: &mut dyn driver::ResultSet,
        binary: bool,
        server_status: u16,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> (bool, Result<(), Error>) {
        self.write_chunks_with_cancel(rs, binary, server_status, stmt_detail, None, false)
            .await
    }

    // glue: shared streaming body of write_result_set and write_chunks with chunk-boundary kill check
    async fn write_chunks_with_cancel(
        &mut self,
        rs: &mut dyn driver::ResultSet,
        binary: bool,
        server_status: u16,
        mut stmt_detail: Option<&mut StmtExecDetails>,
        finish_tok: Option<&ChildToken>,
        flush_after_eof: bool,
    ) -> (bool, Result<(), Error>) {
        if let Some(direct) = rs.as_direct_row_source() {
            if let Err(err) = self.check_kill_boundary(finish_tok) {
                return (true, Err(err));
            }
            let mut data = self.take_write_buf();
            // Merge adjacent column-metadata + row-encoding timing spans into one pair
            // (D16.1 Item 1, rs-native-opt), keeping `rs.finish` outside the timed span.
            let start_write = stmt_detail.as_ref().map(|_| Instant::now());
            let (bytes_out, meta_res) = Self::write_column_info_parts(
                &mut self.pkt,
                self.shadow_sink.as_deref_mut(),
                &mut self.rs_encoder,
                &mut data,
                direct.columns(),
            )
            .await;
            if let Some(ctx) = self.ctx.as_deref() {
                ctx.add_out_packet_bytes(bytes_out);
            }
            if let Err(err) = meta_res {
                self.restore_write_buf(data);
                return (false, Err(err));
            }
            if self.capability & mysql::ClientDeprecateEOF == 0 && self.shadow_sink.is_none() {
                self.restore_write_buf(data);
                if let Err(err) = self.write_eof(server_status, None).await {
                    return (false, Err(err));
                }
                data = self.take_write_buf();
            }

            let total_rows = direct.num_rows();
            for row_idx in 0..total_rows {
                if row_idx > 0
                    && row_idx % 1024 == 0
                    && let Err(err) = self.check_kill_boundary(finish_tok)
                {
                    self.restore_write_buf(data);
                    return (false, Err(err));
                }
                data.truncate(4);
                if let Err(err) =
                    direct.write_row(row_idx, binary, &mut data, self.rs_encoder.as_mut())
                {
                    self.restore_write_buf(data);
                    return (false, Err(err));
                }
                if let Some(sink) = self.shadow_sink.as_mut() {
                    sink.push_row(&data[4..]);
                } else {
                    if let Some(ctx) = self.ctx.as_deref() {
                        ctx.add_out_packet_bytes(data.len() as u64);
                    }
                    if let Err(err) = Self::write_packet_parts(self.pkt.as_mut(), &mut data).await {
                        self.restore_write_buf(data);
                        return (false, Err(err));
                    }
                }
            }
            self.restore_write_buf(data);
            if let (Some(detail), Some(s)) = (stmt_detail.as_deref_mut(), start_write) {
                detail.write_sql_resp_duration = detail
                    .write_sql_resp_duration
                    .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
            }
            {
                let Some(ctx) = self.ctx.as_deref_mut() else {
                    return (false, Err(errors::new("clientConn has no QueryCtx")));
                };
                if let Err(err) = rs.finish(ctx).await {
                    return (false, Err(err));
                }
            }
            if let Some(direct) = rs.as_direct_row_source() {
                direct.clear_closed();
            }
            let start_eof = stmt_detail.as_ref().map(|_| Instant::now());
            if let Err(err) = self.write_eof(server_status, None).await {
                return (false, Err(err));
            }
            let flush_res = if flush_after_eof {
                self.flush(None).await
            } else {
                Ok(())
            };
            if let (Some(detail), Some(s)) = (stmt_detail, start_eof) {
                detail.write_sql_resp_duration = detail
                    .write_sql_resp_duration
                    .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
            }
            return (false, flush_res);
        }

        let mut data = self.take_write_buf();
        let mut cached_chunk = self.result_chunk.take();
        let mut req = match rs.reuse_or_new_chunk(&mut cached_chunk) {
            Ok(chunk) => chunk,
            Err(err) => {
                self.restore_write_buf(data);
                return (false, Err(err));
            }
        };
        let mut got_column_info = false;
        let mut row_columns: Option<Arc<Vec<Info>>> = None;
        let mut first_next = true;
        let mut shadow_eval_ctx: Option<(
            tidb_sessionctx::exprctx::EvalContextRef,
            tidb_types::context::Context,
        )> = None;
        if let Some(sink) = self.shadow_sink.as_mut()
            && let Some(se) = self.ctx.as_deref().and_then(|c| c.as_tidb_session())
            && let Some(plan) = se.last_executed_plan()
            && let Some(keys) = crate::shadow_compare::extract_streaming_sort_keys(plan.as_dyn())
        {
            use tidb_executor::glue::SessionContext as _;
            let ectx = se.core().get_expr_ctx().get_eval_ctx();
            let tctx = tidb_expression::context::type_ctx(ectx.as_ref());
            sink.set_order_monitor(Some(crate::shadow::RowOrderMonitor::new(keys)));
            shadow_eval_ctx = Some((ectx, tctx));
        }

        loop {
            if let Err(err) = self.check_kill_boundary(finish_tok) {
                self.restore_write_buf(data);
                return (first_next, Err(err));
            }

            {
                let Some(ctx) = self.ctx.as_deref_mut() else {
                    self.restore_write_buf(data);
                    return (first_next, Err(errors::new("clientConn has no QueryCtx")));
                };
                if let Err(err) = rs.next(ctx, &mut req).await {
                    self.restore_write_buf(data);
                    return (first_next, Err(err));
                }
            }

            // Coalesce adjacent column-metadata + first-chunk row writes into a single
            // `Instant::now()` pair (D16.1 Item 1, rs-native-opt).
            let row_count = req.num_rows();
            let start = if !got_column_info || row_count > 0 {
                stmt_detail.as_ref().map(|_| Instant::now())
            } else {
                None
            };

            if !got_column_info {
                // We need to call Next before we get columns.
                // Otherwise, we will get incorrect columns info.
                let cols_res = {
                    let cached_meta = {
                        let Some(ctx_ref) = self.ctx.as_deref() else {
                            self.restore_write_buf(data);
                            return (false, Err(errors::new("clientConn has no QueryCtx")));
                        };
                        rs.cached_column_meta(ctx_ref)
                    };
                    match cached_meta {
                        Ok(Some(meta)) => {
                            let (bytes_out, res) = Self::write_cached_column_info_parts(
                                &mut self.pkt,
                                self.shadow_sink.as_deref_mut(),
                                &mut self.rs_encoder,
                                &mut data,
                                &meta,
                            )
                            .await;
                            if let Some(ctx) = self.ctx.as_deref() {
                                ctx.add_out_packet_bytes(bytes_out);
                            }
                            if res.is_ok() {
                                row_columns = Some(Arc::clone(&meta.columns));
                            }
                            res
                        }
                        Ok(None) => {
                            let cols_arc = {
                                let Some(ctx_ref) = self.ctx.as_deref() else {
                                    self.restore_write_buf(data);
                                    return (false, Err(errors::new("clientConn has no QueryCtx")));
                                };
                                rs.columns_arc(ctx_ref)
                            };
                            match cols_arc {
                                Ok(cols) => {
                                    let (bytes_out, res) = Self::write_column_info_parts(
                                        &mut self.pkt,
                                        self.shadow_sink.as_deref_mut(),
                                        &mut self.rs_encoder,
                                        &mut data,
                                        &cols,
                                    )
                                    .await;
                                    if let Some(ctx) = self.ctx.as_deref() {
                                        ctx.add_out_packet_bytes(bytes_out);
                                    }
                                    if res.is_ok() {
                                        row_columns = Some(cols);
                                    }
                                    res
                                }
                                Err(err) => Err(err),
                            }
                        }
                        Err(err) => Err(err),
                    }
                };
                if let Err(err) = cols_res {
                    self.restore_write_buf(data);
                    return (false, Err(err));
                }
                if self.capability & mysql::ClientDeprecateEOF == 0 && self.shadow_sink.is_none() {
                    // Metadata only needs EOF marker for old clients without ClientDeprecateEOF.
                    self.restore_write_buf(data);
                    if let Err(err) = self.write_eof(server_status, None).await {
                        return (false, Err(err));
                    }
                    data = self.take_write_buf();
                }
                got_column_info = true;
            }

            if row_count == 0 {
                if let (Some(detail), Some(s)) = (stmt_detail.as_deref_mut(), start) {
                    detail.write_sql_resp_duration = detail
                        .write_sql_resp_duration
                        .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
                }
                break;
            }
            first_next = false;

            let columns = row_columns.as_deref().map_or(&[][..], Vec::as_slice);
            for i in 0..row_count {
                data.truncate(4);
                let row = req.get_row(i);
                let dump_res = if binary {
                    dump_binary_row(&mut data, columns, &row, self.rs_encoder.as_mut())
                } else {
                    dump_text_row(&mut data, columns, &row, self.rs_encoder.as_mut())
                };
                if let Err(err) = dump_res {
                    self.restore_write_buf(data);
                    return (false, Err(err));
                }
                if let Some(sink) = self.shadow_sink.as_mut() {
                    if let Some((ectx, tctx)) = shadow_eval_ctx.as_ref() {
                        sink.observe_chunk_row(req.get_row(i), ectx.as_ref(), tctx);
                    }
                    sink.push_row(&data[4..]);
                } else {
                    if let Some(ctx) = self.ctx.as_deref() {
                        ctx.add_out_packet_bytes(data.len() as u64);
                    }
                    if let Err(err) = Self::write_packet_parts(self.pkt.as_mut(), &mut data).await {
                        self.restore_write_buf(data);
                        return (false, Err(err));
                    }
                }
            }
            if let (Some(detail), Some(s)) = (stmt_detail.as_deref_mut(), start) {
                detail.write_sql_resp_duration = detail
                    .write_sql_resp_duration
                    .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
            }
        }

        self.restore_write_buf(data);
        self.result_chunk = Some(req);
        {
            let Some(ctx) = self.ctx.as_deref_mut() else {
                return (false, Err(errors::new("clientConn has no QueryCtx")));
            };
            if let Err(err) = rs.finish(ctx).await {
                return (false, Err(err));
            }
        }

        let start = stmt_detail.as_ref().map(|_| Instant::now());
        if let Err(err) = self.write_eof(server_status, None).await {
            return (false, Err(err));
        }
        let flush_res = if flush_after_eof {
            self.flush(None).await
        } else {
            Ok(())
        };
        if let (Some(detail), Some(s)) = (stmt_detail, start) {
            detail.write_sql_resp_duration = detail
                .write_sql_resp_duration
                .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
        }
        (false, flush_res)
    }

    /// Writes up to `fetch_size` binary-protocol rows from a server-side [`crate::cursor::CursorResultSet`]
    /// and emits the terminating EOF packet (`SERVER_STATUS_CURSOR_EXISTS` while rows remain, or
    /// `SERVER_STATUS_LAST_ROW_SEND` once exhausted), matching Go `conn.go:2511-2569`.
    // go: clientConn.writeChunksWithFetchSize L1
    pub async fn write_chunks_with_fetch_size(
        &mut self,
        rs: &mut dyn crate::cursor::CursorResultSet,
        mut server_status: u16,
        fetch_size: usize,
        mut stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let mut data = Vec::with_capacity(1024);
        data.resize(4, 0);
        let start = stmt_detail.as_ref().map(|_| Instant::now());

        let columns: Arc<Vec<Info>> = {
            let Some(ctx) = self.ctx.as_deref() else {
                return Err(errors::new("clientConn has no QueryCtx"));
            };
            rs.columns_arc(ctx)?
        };

        let mut sent = 0usize;
        while sent < fetch_size {
            let has_row = {
                let Some(ctx) = self.ctx.as_deref_mut() else {
                    return Err(errors::new("clientConn has no QueryCtx"));
                };
                rs.get_row_iterator().current(ctx).await
            };
            if !has_row {
                break;
            }
            data.truncate(4);
            {
                let row = rs.get_row_iterator().current_row();
                let enc = self.rs_encoder.as_mut();
                dump_binary_row(&mut data, &columns, &row, enc)?;
            }
            self.write_packet(&mut data).await?;
            {
                let Some(ctx) = self.ctx.as_deref_mut() else {
                    return Err(errors::new("clientConn has no QueryCtx"));
                };
                rs.get_row_iterator().next(ctx).await;
            }
            sent += 1;
        }
        if let Some(err) = rs.get_row_iterator().error() {
            return Err(err.clone());
        }

        // Tell the client COM_STMT_FETCH has finished by setting proper serverStatus.
        let at_end = {
            let Some(ctx) = self.ctx.as_deref_mut() else {
                return Err(errors::new("clientConn has no QueryCtx"));
            };
            !rs.get_row_iterator().current(ctx).await
        };
        if let Some(err) = rs.get_row_iterator().error() {
            return Err(err.clone());
        }
        if at_end {
            server_status &= !mysql::ServerStatusCursorExists;
            server_status |= mysql::ServerStatusLastRowSend;
        }

        // Don't include the time consumed by `on_fetch_returned()` in `WriteSQLRespDuration`.
        if let (Some(detail), Some(s)) = (stmt_detail.as_deref_mut(), start) {
            detail.write_sql_resp_duration = detail
                .write_sql_resp_duration
                .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
        }

        if let Some(ctx) = self.ctx.as_deref_mut() {
            rs.on_fetch_returned(ctx);
        }

        let start = stmt_detail.as_ref().map(|_| Instant::now());
        let res = self
            .write_eof(server_status, stmt_detail.as_deref_mut())
            .await;
        if let (Some(detail), Some(s)) = (stmt_detail, start) {
            detail.write_sql_resp_duration = detail
                .write_sql_resp_duration
                .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
        }
        res
    }

    /// Handles `COM_CHANGE_USER` (`0x11`): parses credentials, skips the 2-byte charset without
    /// changing `self.collation`, re-checks `max-connections` (`1040`), authenticates with
    /// `zstd_level = 0`, and rolls back completely to the previous session on any error
    /// (Go `pkg/server/conn.go:2592-2670`). The account's plugin is always checked, also when
    /// the client names none, followed by SHA-2 / SM3 full authentication (upstream fix
    /// `72990` / `73015`, after v8.5.8).
    // go: clientConn.handleChangeUser L1
    // go-fix: release-8.5 commit f688aad6db (upstream PR `72990` / `73015`, R106)
    pub async fn handle_change_user(&mut self, data: &[u8]) -> Result<(), Error> {
        let old_resource_group = self.current_resource_group_name();
        let old_user = self.user.clone();
        let old_dbname = self.dbname.clone();
        let old_auth_plugin = self.auth_plugin.clone();

        let (user_bytes, rest) = parse_null_term_string(data);
        let new_user = String::from_utf8_lossy(user_bytes.unwrap_or_default()).into_owned();
        if rest.is_empty() {
            return Err(mysql::ErrMalformPacket.clone());
        }
        let pass_len = usize::from(rest[0]);
        let rest = &rest[1..];
        if pass_len > rest.len() {
            return Err(mysql::ErrMalformPacket.clone());
        }
        let pass = rest[..pass_len].to_vec();
        let rest = &rest[pass_len..];
        let (db_bytes, mut rest) = parse_null_term_string(rest);
        let new_dbname = db_bytes.unwrap_or_default().to_vec();
        let mut plugin_name = String::new();
        if !rest.is_empty() {
            // Skip 2-byte character set without mutating cc.collation.
            if self.capability & mysql::ClientProtocol41 > 0 && rest.len() >= 2 {
                rest = &rest[2..];
            }
            if self.capability & mysql::ClientPluginAuth > 0 && !rest.is_empty() {
                let (plugin_bytes, _) = parse_null_term_string(rest);
                plugin_name =
                    String::from_utf8_lossy(plugin_bytes.unwrap_or_default()).into_owned();
            }
        }

        let mut old_ctx = self.ctx.take();
        self.user = new_user;
        self.dbname = new_dbname;

        let switch_res: Result<(), Error> = async {
            self.open_session().await?;
            let mut fake_resp = Response41 {
                auth: pass,
                auth_plugin: plugin_name,
                capability: self.capability,
                zstd_level: 0,
                ..Response41::default()
            };
            // go-fix upstream PR `72990` / `73015` (R106):
            // check the account's plugin even if the client omits it, so auth_socket always
            // validates the transport and uses the Unix peer's OS credentials.
            if let Some(new_pass) = self.check_auth_plugin(&mut fake_resp).await? {
                fake_resp.auth = new_pass;
            }
            // SHA-2 and SM3 need full authentication even when no plugin switch occurs.
            match fake_resp.auth_plugin.as_str() {
                mysql::AuthCachingSha2Password => {
                    fake_resp.auth = self.auth_sha(&fake_resp).await?;
                }
                mysql::AuthTiDBSM3Password => {
                    fake_resp.auth = self.auth_sm3(&fake_resp).await?;
                }
                _ => {}
            }
            self.open_session_and_do_auth(
                &fake_resp.auth,
                &fake_resp.auth_plugin,
                fake_resp.zstd_level,
            )
            .await
        }
        .await;

        if let Err(err) = switch_res {
            if let Some(mut new_ctx) = self.ctx.take()
                && let Err(close_err) = new_ctx.close()
            {
                tidb_base::log_debug!(
                    "close new context failed",
                    "conn" => self.connection_id,
                    "error" => &close_err,
                );
            }
            self.set_ctx(old_ctx);
            self.user = old_user;
            self.dbname = old_dbname;
            self.auth_plugin = old_auth_plugin;
            self.sync_session_manager_registration();
            return Err(err);
        }

        if let Some(mut old) = old_ctx.take()
            && let Err(close_err) = old.close()
        {
            tidb_base::log_debug!(
                "close old context failed",
                "conn" => self.connection_id,
                "error" => &close_err,
            );
        }
        self.move_resource_group_counter(&old_resource_group);
        self.sync_session_manager_registration();
        self.handle_common_connection_reset().await
    }

    /// Handles `COM_RESET_CONNECTION` (`0x1f`): closes the current session, opens a fresh
    /// session for the same `UserIdentity` without password re-verification, restores `self.dbname`
    /// (`conn_db`), and sends OK (Go `pkg/server/conn.go:2672-2702`).
    // go: clientConn.handleResetConnection L1
    pub async fn handle_reset_connection(&mut self) -> Result<(), Error> {
        let old_resource_group = self.current_resource_group_name();
        let user = self.ctx.as_ref().and_then(|c| c.user()).unwrap_or_default();

        if let Some(mut old_ctx) = self.ctx.take()
            && let Err(close_err) = old_ctx.close()
        {
            tidb_base::log_debug!(
                "close old context failed",
                "conn" => self.connection_id,
                "error" => &close_err,
            );
        }

        let server = self
            .server
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| errors::new("clientConn has no Server"))?;
        let dbname_utf8 = self.dbname();
        let tidb_ctx = server
            .driver()
            .open_ctx(
                self.connection_id,
                self.capability,
                self.collation,
                &dbname_utf8,
                self.tls_state.as_ref().map(Arc::clone),
            )
            .await?;
        self.set_ctx(Some(tidb_ctx));
        self.move_resource_group_counter(&old_resource_group);
        self.sync_session_manager_registration();

        let auth_ok = self
            .ctx
            .as_deref_mut()
            .is_some_and(|c| c.auth_without_verification(&user));
        if !auth_ok {
            return Err(errors::new("Could not reset connection"));
        }
        if let Some(ctx) = self.ctx.as_deref_mut() {
            if !self.peer_port.is_empty() {
                ctx.set_port(&self.peer_port);
            }
            ctx.set_session_manager(Some(server.session_manager()));
        }

        if !self.dbname.is_empty() {
            let db = self.dbname.clone();
            self.use_db_bytes(&db).await?;
        }

        self.handle_common_connection_reset().await
    }

    /// Populates `SessionVars.connection_info` after `COM_CHANGE_USER` or `COM_RESET_CONNECTION`
    /// and writes the OK response (Go `pkg/server/conn.go:2704-2724`).
    // go: clientConn.handleCommonConnectionReset L2 (audit plugin hook marked #448)
    pub async fn handle_common_connection_reset(&mut self) -> Result<(), Error> {
        let conn_info = self.connect_info();
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.set_connection_info(conn_info);
            ctx.set_process_info("", SystemTime::now(), mysql::ComSleep, 0);
        }
        self.sync_conn_control();
        // TODO(audit-plugin #448): Go calls plugin.ForeachPlugin(plugin.Audit, plugin.ChangeUser, connInfo) at pkg/server/conn.go:2709-2719
        self.write_ok(None).await
    }

    /// Handles `COM_REFRESH` (`0x07`): executes `"FLUSH PRIVILEGES"` for subcommand `0x01`
    /// (triggering local read-only privilege reload) and writes OK (Go `conn.go:2727-2734`).
    // go: clientConn.handleRefresh L1
    pub async fn handle_refresh(&mut self, sub_command: u8) -> Result<(), Error> {
        if sub_command == 0x01 {
            self.handle_query("FLUSH PRIVILEGES").await?;
        }
        self.write_ok(None).await
    }

    /// Binds (or replaces) the underlying [`BufferedReadConn`], creating `PacketIO` on first
    /// attach or preserving the packet sequence number when replacing it (e.g. TLS upgrade).
    // go: clientConn.setConn L1
    pub fn set_conn(&mut self, conn: Arc<BufferedReadConn>) {
        if let Some(ctx) = self.ctx.as_ref() {
            ctx.sql_killer().install_connection_alive_probe(None);
        }
        self.cached_alive_probe = None;
        self.installed_alive_killer_ptr = 0;
        self.buf_read_conn = Some(Arc::clone(&conn));
        match self.pkt.as_mut() {
            None => {
                let mut pkt = PacketIO::new(conn);
                pkt.set_conn_shutdown(self.conn_shutdown.clone());
                self.pkt = Some(pkt);
            }
            Some(pkt) => {
                // Preserve current sequence number.
                pkt.set_buffered_read_conn(conn);
            }
        }
    }

    /// Upgrades the active connection in-place to TLS using `tls_cfg`, replaying any already
    /// buffered `ClientHello` bytes behind `SSLRequest` via [`RewindDuplex`], and recording
    /// the negotiated [`TlsConnectionState`].
    // go: clientConn.upgradeToTLS L1
    pub async fn upgrade_to_tls(&mut self, tls_cfg: Arc<TlsServerConfig>) -> Result<(), Error> {
        if let Some(ctx) = self.ctx.as_ref() {
            ctx.sql_killer().install_connection_alive_probe(None);
        }
        self.cached_alive_probe = None;
        self.installed_alive_killer_ptr = 0;
        let pkt_conn = self.pkt.as_mut().and_then(|p| p.take_conn_for_upgrade());
        let conn = self
            .buf_read_conn
            .take()
            .or(pkt_conn)
            .ok_or_else(|| errors::new("clientConn has no BufferedReadConn for TLS upgrade"))?;

        let addr_slot = conn.addr_slot();
        let is_unix_socket = conn.is_unix_socket();
        let socket_cred_uid = conn.socket_cred_uid();

        let (buffered, reader, writer_opt) = conn
            .into_parts()
            .map_err(|_| errors::new("cannot upgrade to TLS while connection is shared"))?;
        let writer = writer_opt
            .ok_or_else(|| errors::new("BufferedReadConn missing write half for TLS upgrade"))?;

        let rewind = RewindDuplex::new(buffered, reader, writer);
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::clone(&tls_cfg.server_config));
        let tls_stream = acceptor
            .accept(rewind)
            .await
            .map_err(|e| errors::new(e.to_string()))?;

        let state = extract_tls_connection_state(tls_stream.get_ref().1, tls_cfg.has_client_ca);
        self.tls_state = Some(Arc::new(state));

        let (r, w) = tokio::io::split(tls_stream);
        let upgraded = BufferedReadConn::from_split_with_addr_slot(
            Box::new(r),
            Box::new(w),
            addr_slot,
            is_unix_socket,
            socket_cred_uid,
        );
        self.set_conn(upgraded);
        Ok(())
    }

    /// Writes an `AuthMoreData` (`0x01`) packet (`conn.AuthConn` interface).
    // go: clientConn.WriteAuthMoreData L1
    pub async fn write_auth_more_data(&mut self, payload: &[u8]) -> Result<(), Error> {
        let mut buf = Vec::with_capacity(5 + payload.len());
        buf.extend_from_slice(&[0u8; 4]);
        buf.push(0x01);
        buf.extend_from_slice(payload);
        self.write_packet(&mut buf).await
    }

    /// Reads one packet during authentication (`conn.AuthConn` interface).
    // go: clientConn.ReadPacket L1
    pub async fn read_packet_auth(&mut self) -> Result<Vec<u8>, Error> {
        self.read_packet().await
    }

    /// Flushes outgoing authentication packets (`conn.AuthConn` interface).
    // go: clientConn.Flush L1
    pub async fn flush_auth(&mut self) -> Result<(), Error> {
        self.flush(None).await
    }

    // glue: resolve OS username from Unix SO_PEERCRED uid (with optional test override)
    fn resolve_unix_socket_username(&self) -> Result<String, Error> {
        #[cfg(test)]
        if let Some(mock) = self.mock_os_user.as_ref() {
            return Ok(mock.clone());
        }
        let uid = self
            .socket_cred_uid
            .ok_or_else(|| errors::new("Unix socket peer credentials unavailable"))?;
        let user = nix::unistd::User::from_uid(nix::unistd::Uid::from_raw(uid))
            .map_err(|e| errors::new(format!("user: lookup userid {uid}: {e}")))?
            .ok_or_else(|| errors::new(format!("user: unknown userid {uid}")))?;
        Ok(user.name)
    }

    // glue: chunk-boundary kill / finish_cancel check
    fn check_kill_boundary(&self, finish_tok: Option<&ChildToken>) -> Result<(), Error> {
        if let Some(ctx) = self.ctx.as_ref() {
            let killer = ctx.sql_killer();
            killer.handle_signal()?;
            if killer.is_finish_result_set_triggered() {
                return Err(SqlKiller::signal_to_error(
                    QueryInterrupted,
                    ctx.connection_id(),
                ));
            }
            return Ok(());
        }
        let cancelled = finish_tok.is_some_and(|tok| tok.is_cancelled())
            || self
                .finish_cancel
                .as_ref()
                .is_some_and(|tok| tok.is_cancelled());
        if cancelled {
            return Err(SqlKiller::signal_to_error(
                QueryInterrupted,
                self.connection_id,
            ));
        }
        Ok(())
    }

    // glue: gather conn_id, session_alias, and formatted lastSQL for writeResultSet panic log
    fn write_result_panic_log_fields(&self) -> (u64, String, String) {
        let conn_id = self
            .ctx
            .as_ref()
            .map_or(self.connection_id, |c| c.connection_id());
        let session_alias = self
            .ctx
            .as_ref()
            .map(|c| c.session_alias())
            .unwrap_or_default();
        let last_sql = GetLastStmtInConn::new(self).format();
        (conn_id, session_alias, last_sql)
    }

    /// Returns the connection ID.
    // glue: accessor
    pub fn connection_id(&self) -> u64 {
        self.connection_id
    }

    /// Returns the client capability bitmask.
    // glue: accessor
    pub fn capability(&self) -> u32 {
        self.capability
    }

    /// Sets the client capability bitmask.
    // glue: setter
    pub fn set_capability(&mut self, capability: u32) {
        self.capability = capability;
    }

    /// Sets the authenticated user name for metrics/logging.
    // glue: setter
    pub fn set_user(&mut self, user: impl Into<String>) {
        self.user = user.into();
        self.conn_ctrl_static_synced.store(false, Ordering::Relaxed);
    }

    /// Sets the peer host string for metrics/logging.
    // glue: setter
    pub fn set_peer_host(&mut self, host: impl Into<String>) {
        self.peer_host = host.into();
        self.conn_ctrl_static_synced.store(false, Ordering::Relaxed);
    }

    /// Sets the connection collation byte.
    // glue: setter
    pub fn set_collation_id(&mut self, collation: u8) {
        self.collation = collation;
    }

    /// Records the raw command packet currently being dispatched (for `GetLastStmtInConn`).
    // glue: setter
    pub fn set_last_packet(&mut self, packet: Vec<u8>) {
        self.last_packet = packet;
    }

    /// Returns the last MySQL error code written by `write_error`.
    // glue: accessor
    pub fn last_code(&self) -> u16 {
        self.last_code
    }

    /// Returns the default database name decoded as UTF-8 (via per-byte `U+FFFD` replacement).
    // glue: accessor
    pub fn dbname(&self) -> String {
        tidb_parser::go_utf8_replace_per_byte(&self.dbname)
    }

    /// Returns the raw default database name bytes (`#582`).
    // glue: raw byte accessor
    pub fn dbname_bytes(&self) -> &[u8] {
        &self.dbname
    }

    /// Sets the default database name recorded for the connection (accepting UTF-8 or raw bytes).
    // glue: setter
    pub fn set_dbname(&mut self, dbname: impl Into<Vec<u8>>) {
        self.dbname = dbname.into();
    }

    /// Returns the default authentication plugin name.
    // glue: accessor
    pub fn auth_plugin(&self) -> &str {
        &self.auth_plugin
    }

    /// Returns the timestamp when the connection was last active.
    // glue: accessor
    pub fn last_active(&self) -> Instant {
        self.last_active
    }

    /// Returns a mutable reference to `PacketIO`, if attached.
    // glue: PacketIO accessor
    pub fn pkt_mut(&mut self) -> Option<&mut PacketIO> {
        self.pkt.as_mut()
    }

    /// Returns a reference to `PacketIO`, if attached.
    // glue: PacketIO accessor
    pub fn pkt(&self) -> Option<&PacketIO> {
        self.pkt.as_ref()
    }

    /// Attaches a per-statement `finish_cancel` token checked at packet boundaries.
    // glue: binds ConnControl::finish_cancel
    pub fn set_finish_cancel(&mut self, token: Option<Arc<ChildToken>>) {
        self.finish_cancel = token;
    }

    /// Attaches a per-connection `conn_shutdown` token forwarded to `PacketIO`.
    // glue: binds ConnControl::conn_shutdown
    pub fn set_conn_shutdown(&mut self, token: Option<ChildToken>) {
        self.conn_shutdown = token.clone();
        if let Some(pkt) = self.pkt.as_mut() {
            pkt.set_conn_shutdown(token);
        }
    }

    /// Returns the current `InputDecoder`, if initialized.
    // glue: InputDecoder accessor
    pub fn input_decoder(&self) -> Option<&InputDecoder> {
        self.input_decoder.as_ref()
    }

    /// Returns a mutable reference to the current `ResultEncoder`, if initialized.
    // glue: ResultEncoder accessor
    pub fn rs_encoder_mut(&mut self) -> Option<&mut ResultEncoder> {
        self.rs_encoder.as_mut()
    }

    /// Returns the remote peer address string (empty if unavailable).
    // glue: remote address accessor
    pub fn remote_addr(&self) -> String {
        self.buf_read_conn
            .as_ref()
            .map(|c| c.remote_addr())
            .unwrap_or_default()
    }

    /// Attaches a shared [`ConnControl`] so `Server` / `SessionManager` hooks observe live status,
    /// `in_txn`, `quit`, `ProcessInfo`, `SQLCPUUsages`, `TxnInfo`, MDL tables, and `GetConAttrs`.
    // glue: binds shared ConnControl to ClientConn
    pub fn attach_conn_control(&mut self, ctrl: Arc<ConnControl>) {
        self.status = Arc::clone(&ctrl.status);
        self.in_txn = Arc::clone(&ctrl.in_txn);
        self.quit_done = Arc::clone(&ctrl.quit_done);
        self.quit = Arc::clone(&ctrl.quit);
        self.dispatch_cancel = Arc::clone(&ctrl.dispatch_cancel);
        self.wait_shutdown = Arc::clone(&ctrl.wait_shutdown);
        self.set_conn_shutdown(Some(ctrl.conn_shutdown.clone()));
        self.conn_ctrl = Some(ctrl);
        self.conn_ctrl_static_synced.store(false, Ordering::Relaxed);
        self.conn_ctrl_shares_process_info
            .store(false, Ordering::Relaxed);
        self.conn_ctrl_has_txn_provider
            .store(false, Ordering::Relaxed);
        self.conn_ctrl_had_txn_state.store(false, Ordering::Relaxed);
    }

    /// Returns the attached [`ConnControl`], creating one bound to `connection_id` and the active
    /// `QueryCtx`'s `SqlKiller`, `KillCancel`, and `ProcessInfo` slot if absent (or upgrading its
    /// session link when `ctx` changes across `COM_CHANGE_USER` / `COM_RESET_CONNECTION`), while
    /// preserving the connection's persistent `conn_shutdown`, `wait_shutdown`, `status`, `in_txn`,
    /// `quit`, and `dispatch_cancel` handles.
    // glue: ensures ConnControl exists and shares QueryCtx's SqlKiller for registerConn
    pub(crate) fn ensure_conn_control(&mut self) -> Arc<ConnControl> {
        if let Some(ctx) = self.ctx.as_ref() {
            let killer = ctx.sql_killer();
            let already_bound = self
                .conn_ctrl
                .as_ref()
                .is_some_and(|c| Arc::ptr_eq(&c.killer, &killer));
            if !already_bound {
                let conn_shutdown = self.conn_shutdown.clone().unwrap_or_default();
                let ctrl = ConnControl::from_client_parts(
                    self.connection_id,
                    killer,
                    ctx.kill_cancel(),
                    ctx.process_info_slot(),
                    conn_shutdown,
                    Arc::clone(&self.wait_shutdown),
                    Arc::clone(&self.status),
                    Arc::clone(&self.in_txn),
                    Arc::clone(&self.quit_done),
                    Arc::clone(&self.quit),
                    Arc::clone(&self.dispatch_cancel),
                );
                let mdl_slots = ctx.live_mdl_slots();
                if !mdl_slots.is_empty() {
                    *ctrl.live_mdl_slots.write() = mdl_slots;
                }
                self.set_conn_shutdown(Some(ctrl.conn_shutdown.clone()));
                self.conn_ctrl = Some(Arc::clone(&ctrl));
                self.conn_ctrl_static_synced.store(false, Ordering::Relaxed);
                self.sync_conn_control();
                return ctrl;
            }
        }
        if let Some(ctrl) = self.conn_ctrl.as_ref() {
            self.conn_ctrl_static_synced.store(false, Ordering::Relaxed);
            self.sync_conn_control();
            return Arc::clone(ctrl);
        }
        let ctrl = ConnControl::new(self.connection_id);
        self.attach_conn_control(Arc::clone(&ctrl));
        self.sync_conn_control();
        ctrl
    }

    /// Synchronizes live `QueryCtx` metadata (`in_txn`, `ProcessInfo`, `SQLCPUUsages`,
    /// `TxnInfoSnapshot`, `RelatedTableForMDL`, `live_mdl_slots`, `user`/`peer_host`/`attrs`)
    /// into [`ConnControl`].
    // glue: mirrors session state into lock-free ConnControl
    pub fn sync_conn_control(&self) {
        let Some(ctrl) = self.conn_ctrl.as_ref() else {
            return;
        };
        ctrl.set_client_meta(&self.user, &self.peer_host, &self.attrs);
        if let Some(ctx) = self.ctx.as_ref() {
            let shares_pi = Arc::ptr_eq(&ctrl.process_info, &ctx.process_info_slot());
            self.conn_ctrl_shares_process_info
                .store(shares_pi, Ordering::Relaxed);
            let provider = ctx.txn_info_provider();
            let has_provider = provider.is_some();
            ctrl.txn_info_provider.store(provider.map(Arc::new));
            self.conn_ctrl_has_txn_provider
                .store(has_provider, Ordering::Relaxed);
            let in_txn = ctx.in_txn();
            ctrl.in_txn.store(in_txn, Ordering::SeqCst);
            ctrl.in_restricted_sql
                .store(ctx.in_restricted_sql(), Ordering::SeqCst);
            if !shares_pi && let Some(pi) = ctx.show_process() {
                ctrl.process_info.store(Some(pi));
            }
            if let Some(cpu) = ctx.sql_cpu_usages() {
                ctrl.sql_cpu_usages.store(Some(cpu));
            }
            let snap = if has_provider {
                None
            } else {
                ctx.txn_info_snapshot()
            };
            let mdl = ctx.related_table_for_mdl();
            self.conn_ctrl_had_txn_state
                .store(in_txn || snap.is_some() || mdl.is_some(), Ordering::Relaxed);
            if !has_provider {
                ctrl.txn_info_snapshot.store(snap.map(Arc::new));
            }
            ctrl.related_table_for_mdl.store(mdl.map(Arc::new));
            let mdl_slots = ctx.live_mdl_slots();
            if !mdl_slots.is_empty() {
                *ctrl.live_mdl_slots.write() = mdl_slots;
            }
            self.conn_ctrl_static_synced.store(true, Ordering::Release);
        }
    }

    // glue: zero-alloc per-loop ConnControl sync updating dynamic txn/process flags without cloning client meta
    fn sync_conn_control_fast(&self) {
        if !self.conn_ctrl_static_synced.load(Ordering::Relaxed) {
            self.sync_conn_control();
            return;
        }
        let Some(ctrl) = self.conn_ctrl.as_ref() else {
            return;
        };
        let Some(ctx) = self.ctx.as_ref() else {
            return;
        };
        let in_txn = ctx.in_txn();
        if ctrl.in_txn.load(Ordering::Relaxed) != in_txn {
            ctrl.in_txn.store(in_txn, Ordering::SeqCst);
        }
        let restricted = ctx.in_restricted_sql();
        if ctrl.in_restricted_sql.load(Ordering::Relaxed) != restricted {
            ctrl.in_restricted_sql.store(restricted, Ordering::SeqCst);
        }
        if !self.conn_ctrl_shares_process_info.load(Ordering::Relaxed)
            && let Some(pi) = ctx.show_process()
        {
            ctrl.process_info.store(Some(pi));
        }
        if in_txn || self.conn_ctrl_had_txn_state.load(Ordering::Relaxed) {
            let has_provider = self.conn_ctrl_has_txn_provider.load(Ordering::Relaxed);
            let snap = if has_provider {
                None
            } else {
                ctx.txn_info_snapshot()
            };
            let mdl = ctx.related_table_for_mdl();
            self.conn_ctrl_had_txn_state
                .store(in_txn || snap.is_some() || mdl.is_some(), Ordering::Relaxed);
            if !has_provider {
                ctrl.txn_info_snapshot.store(snap.map(Arc::new));
            }
            ctrl.related_table_for_mdl.store(mdl.map(Arc::new));
        }
    }

    /// Stores the user key counted in `Server::user_resource`.
    // glue: counted_user setter for user_connections.rs
    pub(crate) fn set_counted_user(&mut self, user: String) {
        self.counted_user = user;
    }

    /// Takes and clears the counted user key for idempotent decrement.
    // glue: counted_user taker for user_connections.rs
    pub(crate) fn take_counted_user(&mut self) -> String {
        std::mem::take(&mut self.counted_user)
    }

    /// Enables or disables PROXY protocol address refresh on this connection.
    // glue: pp_enabled setter for Server.newConn
    pub fn set_pp_enabled(&mut self, enabled: bool) {
        self.pp_enabled = enabled;
    }

    /// Returns the negotiated TLS connection state, if upgraded to TLS.
    // glue: TLS state accessor
    pub fn tls_state(&self) -> Option<&Arc<TlsConnectionState>> {
        self.tls_state.as_ref()
    }

    /// Returns the parsed `CLIENT_CONNECT_ATTRS` map from the handshake.
    // glue: connect attrs accessor
    pub fn attrs(&self) -> &HashMap<String, String> {
        &self.attrs
    }

    /// Returns the 20-byte handshake salt sent in the initial greeting.
    // glue: salt accessor
    pub fn salt(&self) -> &[u8; 20] {
        &self.salt
    }

    /// Overrides the handshake salt (deterministic tests).
    // glue: salt setter for tests
    pub fn set_salt(&mut self, salt: [u8; 20]) {
        self.salt = salt;
    }

    /// Overrides the OS username resolved for Unix `auth_socket` (Go `mockOSUserForAuthSocketTest`).
    // glue: auth_socket OS username override for tests
    #[cfg(test)]
    pub fn set_mock_os_user(&mut self, user: Option<String>) {
        self.mock_os_user = user;
    }
}

impl fmt::Display for ClientConn {
    // glue: Display delegating to ClientConn::conn_string
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.conn_string())
    }
}

/// Formatter wrapper mirroring Go `getLastStmtInConn` for structured panic/error logs.
pub struct GetLastStmtInConn<'a> {
    cc: &'a ClientConn,
}

impl<'a> GetLastStmtInConn<'a> {
    /// Wraps a [`ClientConn`] for last-statement formatting.
    // glue: constructor
    pub fn new(cc: &'a ClientConn) -> Self {
        Self { cc }
    }

    /// Formats the connection's last command packet for redacted logging.
    // go: getLastStmtInConn.String L1
    pub fn format(&self) -> String {
        if self.cc.last_packet.is_empty() {
            return String::new();
        }
        let cmd = self.cc.last_packet[0];
        let data = &self.cc.last_packet[1..];
        match cmd {
            mysql::ComInitDB => format!("Use {}", tidb_parser::go_utf8_replace_per_byte(data)),
            mysql::ComFieldList => {
                format!("ListFields {}", tidb_parser::go_utf8_replace_per_byte(data))
            }
            mysql::ComQuery | mysql::ComStmtPrepare => {
                let trimmed = if data.last() == Some(&0) {
                    &data[..data.len() - 1]
                } else {
                    data
                };
                let redact = self
                    .cc
                    .ctx
                    .as_ref()
                    .map(|c| c.enable_redact_log())
                    .unwrap_or_default();
                let normalized = tidb_parser::normalize_bytes(trimmed, &redact);
                tidb_executor::adapter::format_sql(&normalized)
            }
            mysql::ComStmtExecute | mysql::ComStmtFetch if data.len() >= 4 => {
                let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
                tidb_executor::adapter::format_sql(&self.cc.prepared_stmt_to_string(stmt_id))
            }
            mysql::ComStmtClose | mysql::ComStmtReset if data.len() >= 4 => {
                let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
                let cmd_str = mysql::Command2Str.get(&cmd).copied().unwrap_or("");
                format!("{cmd_str} {stmt_id}")
            }
            _ => {
                if let Some(&cmd_str) = mysql::Command2Str.get(&cmd) {
                    cmd_str.to_owned()
                } else {
                    String::from_utf8_lossy(data).into_owned()
                }
            }
        }
    }
}

impl fmt::Display for GetLastStmtInConn<'_> {
    // glue: Display delegating to GetLastStmtInConn::format
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format())
    }
}

/// Session status variable name for compression on/off state.
pub const STATUS_COMPRESSION: &str = "Compression";
/// Session status variable name for the active compression algorithm (`""`, `"zlib"`, `"zstd"`).
pub const STATUS_COMPRESSION_ALGORITHM: &str = "Compression_algorithm";
/// Session status variable name for the active compression level.
pub const STATUS_COMPRESSION_LEVEL: &str = "Compression_level";

static COMPRESSION_STATS_INIT: Once = Once::new();

/// Status variable provider reporting per-session wire protocol compression state
/// (`Compression`, `Compression_algorithm`, `Compression_level`), matching Go
/// `pkg/server/conn.go` `compressionStats`.
pub struct CompressionStats;

impl Statistics for CompressionStats {
    /// Returns the per-session compression status variables (`Compression`,
    /// `Compression_algorithm`, `Compression_level`), matching Go `pkg/server/conn.go:2817-2844`.
    // go: compressionStats.Stats L1
    fn stats(&self, vars: Option<&SessionVars>) -> Result<HashMap<String, StatusValue>, Error> {
        let mut m = HashMap::with_capacity(3);
        let (alg, level) = match vars {
            Some(v) => (v.compression_algorithm as isize, v.compression_level),
            None => (mysql::CompressionNone, 0),
        };

        match alg {
            mysql::CompressionNone => {
                m.insert(
                    STATUS_COMPRESSION.to_owned(),
                    StatusValue::Str("OFF".to_owned()),
                );
                m.insert(
                    STATUS_COMPRESSION_ALGORITHM.to_owned(),
                    StatusValue::Str(String::new()),
                );
                m.insert(STATUS_COMPRESSION_LEVEL.to_owned(), StatusValue::Int(0));
            }
            mysql::CompressionZlib => {
                m.insert(
                    STATUS_COMPRESSION.to_owned(),
                    StatusValue::Str("ON".to_owned()),
                );
                m.insert(
                    STATUS_COMPRESSION_ALGORITHM.to_owned(),
                    StatusValue::Str("zlib".to_owned()),
                );
                m.insert(
                    STATUS_COMPRESSION_LEVEL.to_owned(),
                    StatusValue::Int(mysql::ZlibCompressDefaultLevel as i64),
                );
            }
            mysql::CompressionZstd => {
                m.insert(
                    STATUS_COMPRESSION.to_owned(),
                    StatusValue::Str("ON".to_owned()),
                );
                m.insert(
                    STATUS_COMPRESSION_ALGORITHM.to_owned(),
                    StatusValue::Str("zstd".to_owned()),
                );
                m.insert(STATUS_COMPRESSION_LEVEL.to_owned(), StatusValue::Int(level));
            }
            other => {
                tidb_base::log_debug!(
                    "unexpected compression algorithm value",
                    "algorithm" => other as i64,
                );
                m.insert(
                    STATUS_COMPRESSION.to_owned(),
                    StatusValue::Str("OFF".to_owned()),
                );
                m.insert(
                    STATUS_COMPRESSION_ALGORITHM.to_owned(),
                    StatusValue::Str(String::new()),
                );
                m.insert(STATUS_COMPRESSION_LEVEL.to_owned(), StatusValue::Int(0));
            }
        }

        Ok(m)
    }

    /// Returns `ScopeSession` for all compression status variables, matching Go
    /// `pkg/server/conn.go:2847-2849`.
    // go: compressionStats.GetScope L1
    fn get_scope(&self, _status: &str) -> ScopeFlag {
        ScopeSession
    }
}

/// Registers [`CompressionStats`] with `tidb_sessionctx::variable::statusvar` once
/// (Go `pkg/server/conn.go:2851-2853` `init`).
// go: init L1
pub fn init() {
    COMPRESSION_STATS_INIT.call_once(|| {
        register_statistics(Arc::new(CompressionStats));
    });
}

// ---------------------------------------------------------------------------
// Legacy PoC compatibility helpers (--protocol-engine=poc, retired in Part 2g)
// ---------------------------------------------------------------------------

/// The payloads of a result set's packets, in order: one per column definition, then one
/// per row. Retained as coexistence glue for `--protocol-engine=poc` until Part 2g retires
/// `tidb-mysql-protocol`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResultPackets {
    pub columns: Vec<Vec<u8>>,
    pub rows: Vec<Vec<u8>>,
    /// The column definitions as sent (for the router's metadata checks).
    pub infos: Vec<Info>,
}

/// Coexistence helper building an [`InputDecoder`] directly from a [`Session`] for
/// `--protocol-engine=poc` (`crates/poc/session/src/router/newstack.rs`).
// glue: PoC coexistence bridge for init_input_encoder without ClientConn
pub fn init_input_encoder_for_session(se: &mut Session) -> InputDecoder {
    let chs = match se
        .vars_mut()
        .get_session_or_global_system_var("character_set_client")
    {
        Ok(chs) => chs,
        Err(err) => {
            tidb_base::log_warn!(
                "get character_set_client system variable failed",
                "error" => &err,
            );
            String::new()
        }
    };
    InputDecoder::new(&chs)
}

/// Coexistence helper encoding a [`TiDBResultSet`] into [`ResultPackets`] for
/// `--protocol-engine=poc` (`Response::Encoded`). Production `--protocol-engine=server`
/// uses streaming [`ClientConn::write_result_set`] directly.
// glue: PoC coexistence bridge encoding ResultSet into buffered ResultPackets
pub async fn write_result_set_buffered(
    se: &mut Session,
    rs: &mut TiDBResultSet,
    binary: bool,
    rs_encoder: &mut Option<ResultEncoder>,
    out: &mut ResultPackets,
) -> Result<bool, Error> {
    let chs = match se
        .vars_mut()
        .get_session_or_global_system_var("character_set_results")
    {
        Ok(chs) => chs,
        Err(err) => {
            tidb_base::log_warn!(
                "get character_set_results system variable failed",
                "error" => &err,
            );
            String::new()
        }
    };
    let enc = rs_encoder.insert(ResultEncoder::new(&chs));
    let mut req = rs.new_chunk()?;
    let mut got_column_info = false;
    let mut first_next = true;

    let res: Result<bool, Error> = async {
        loop {
            rs.next(se, &mut req).await?;
            if !got_column_info {
                let cols = rs.columns(se)?;
                for v in cols {
                    let mut data = Vec::with_capacity(128);
                    v.dump(&mut data, Some(enc));
                    out.columns.push(data);
                }
                got_column_info = true;
            }
            let row_count = req.num_rows();
            if row_count == 0 {
                break;
            }
            first_next = false;
            let columns = rs.columns(se)?;
            for i in 0..row_count {
                let mut data = Vec::with_capacity(64);
                if binary {
                    dump_binary_row(&mut data, columns, &req.get_row(i), Some(enc))?;
                } else {
                    dump_text_row(&mut data, columns, &req.get_row(i), Some(enc))?;
                }
                out.rows.push(data);
            }
        }
        out.infos = rs.take_columns();
        rs.finish(se).await?;
        Ok(first_next)
    }
    .await;

    enc.clean();
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn last_packet_capacity_shrinks_after_large_packet() {
        let (server_io, mut client_io) = tokio::io::duplex(256 * 1024);
        let mut cc = ClientConn::new(42);
        cc.set_capability(mysql::ClientProtocol41);
        cc.set_conn(BufferedReadConn::new(server_io));

        // 1. Direct dispatch() > 64 KiB retains last_packet until next small packet, then shrinks.
        let big_payload = vec![mysql::ComPing; 100 * 1024];
        cc.dispatch(&big_payload).await.unwrap();
        assert!(cc.last_packet.capacity() > 64 * 1024);
        let mut ack = [0u8; 4 + 7];
        client_io.read_exact(&mut ack).await.unwrap();

        cc.dispatch(&[mysql::ComPing]).await.unwrap();
        assert!(
            cc.last_packet.capacity() <= 64 * 1024,
            "last_packet capacity must shrink after <=64 KiB packet, got {}",
            cc.last_packet.capacity()
        );
        client_io.read_exact(&mut ack).await.unwrap();

        // 2. ClientConn::run() shrinks last_packet immediately at the end of a > 64 KiB iteration.
        cc.pkt_mut().unwrap().set_sequence(0);
        let mut big_wire = Vec::with_capacity(4 + 90 * 1024);
        let len = 90 * 1024;
        big_wire.extend_from_slice(&[
            (len & 0xff) as u8,
            ((len >> 8) & 0xff) as u8,
            ((len >> 16) & 0xff) as u8,
            0,
        ]);
        big_wire.push(mysql::ComPing);
        big_wire.resize(4 + len, 0);

        let reader_handle = tokio::spawn(async move {
            client_io.write_all(&big_wire).await.unwrap();
            client_io.flush().await.unwrap();
            let mut ok = [0u8; 11];
            client_io.read_exact(&mut ok).await.unwrap();
            assert_eq!(ok[4], mysql::OKHeader);
            client_io
                .write_all(&[1, 0, 0, 0, mysql::ComQuit])
                .await
                .unwrap();
            client_io.flush().await.unwrap();
        });

        cc.run().await;
        reader_handle.await.unwrap();
        assert!(
            cc.last_packet.capacity() <= 64 * 1024,
            "run() loop must shrink last_packet capacity after >64 KiB packet, got {}",
            cc.last_packet.capacity()
        );
    }

    /// Issue #625: `tidb_sessiontxn::isolation::err_read_only_txn()` must serialize over
    /// `ClientConn::write_error` as exact `(1792, "25006", "Cannot execute statement in a READ ONLY transaction.")`
    /// rather than degrading to `1105/HY000`.
    #[tokio::test]
    async fn sessiontxn_err_read_only_txn_preserves_1792_and_25006_on_wire() {
        let err = tidb_sessiontxn::isolation::err_read_only_txn();
        assert!(err.is_normalized());
        assert_eq!(err.code(), 1792);
        assert_eq!(err.rfc_code(), "mysql:1792");

        let go_err = mysql::new_err(mysql::ErrCantExecuteInReadOnlyTransaction, vec![]);
        let go_msg = String::from_utf8(go_err.message).unwrap();
        assert_eq!(
            (go_err.code, go_err.state.as_str(), go_msg.as_str()),
            (
                1792,
                "25006",
                "Cannot execute statement in a READ ONLY transaction."
            )
        );

        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let mut cc = ClientConn::new(94);
        cc.set_capability(mysql::ClientProtocol41);
        cc.set_conn(BufferedReadConn::new(server_io));

        let writer = tokio::spawn(async move { cc.write_error(&err, None).await });
        let mut hdr = [0u8; 4];
        client_io.read_exact(&mut hdr).await.unwrap();
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        let mut pkt = vec![0u8; len];
        client_io.read_exact(&mut pkt).await.unwrap();
        writer.await.unwrap().unwrap();

        assert_eq!(pkt[0], mysql::ErrHeader);
        assert_eq!(u16::from_le_bytes([pkt[1], pkt[2]]), go_err.code);
        assert_eq!(pkt[3], b'#');
        assert_eq!(&pkt[4..9], go_err.state.as_bytes());
        assert_eq!(&pkt[9..], go_msg.as_bytes());
    }

    /// D16.1 PR-2 (Item 1): `ConnectionAliveGuard` installs the Weak probe once, handles
    /// nested guards via `prev_enabled`, refreshes cleanly across `set_conn`, and clears the
    /// probe on `close_conn` and `Drop`.
    #[tokio::test]
    async fn d161_connection_alive_guard_nested_set_conn_and_close_lifecycle() {
        let (server1, _client1) = tokio::io::duplex(4096);
        let mut cc = ClientConn::new(95);
        let brc1 = BufferedReadConn::new(server1);
        cc.set_conn(Arc::clone(&brc1));
        struct DummySnapshot;
        impl tidb_kv::kv::Getter for DummySnapshot {
            fn get<'a>(
                &'a self,
                _: &'a tidb_kv::Context,
                _: &'a tidb_kv::key::Key,
                _: &'a [tidb_kv::kv::GetOption],
            ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
                Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
            }
        }
        impl tidb_kv::kv::Retriever for DummySnapshot {
            fn iter<'a: 'f, 'f>(
                &'a self,
                _: &'f tidb_kv::key::Key,
                _: &'f tidb_kv::key::Key,
            ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
                unreachable!()
            }
            fn iter_reverse<'a: 'f, 'f>(
                &'a self,
                _: &'f tidb_kv::key::Key,
                _: &'f tidb_kv::key::Key,
            ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
                unreachable!()
            }
        }
        impl tidb_kv::kv::BatchGetter for DummySnapshot {
            fn batch_get<'a>(
                &'a self,
                _: &'a tidb_kv::Context,
                _: &'a [tidb_kv::key::Key],
                _: &'a [tidb_kv::kv::BatchGetOption],
            ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
                Box::pin(async { Ok(HashMap::new()) })
            }
        }
        impl tidb_kv::kv::Snapshot for DummySnapshot {
            fn set_option(&self, _: isize, _: tidb_kv::kv::OptionValue) {}
        }

        struct DummyResponse;
        impl tidb_kv::kv::Response for DummyResponse {
            fn next<'a>(
                &'a mut self,
                _: &'a tidb_kv::Context,
            ) -> tidb_kv::kv::KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>> {
                Box::pin(async { Ok(None) })
            }
            fn close(&mut self) -> Result<(), Error> {
                Ok(())
            }
        }
        struct DummyClient;
        impl tidb_kv::kv::Client for DummyClient {
            fn send(
                &self,
                _: &tidb_kv::Context,
                _: &tidb_kv::kv::Request,
                _: Option<tidb_kv::kv::OptionValue>,
                _: &tidb_kv::kv::ClientSendOption,
            ) -> Box<dyn tidb_kv::kv::Response> {
                Box::new(DummyResponse)
            }
            fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
                true
            }
        }

        struct DummyStore;
        impl tidb_sessiontxn::sctx::Oracle for DummyStore {
            fn get_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
                Box::pin(async { Ok(1) })
            }
            fn get_low_resolution_timestamp_async(
                &self,
                _: &str,
            ) -> tidb_sessiontxn::sctx::TsFuture {
                Box::pin(async { Ok(1) })
            }
        }
        impl tidb_kv::kv::Storage for DummyStore {
            fn begin<'a>(
                &'a self,
                _: &'a [tidb_kv::kv::TxnOption],
            ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
                Box::pin(async { Err(errors::new("unused")) })
            }
            fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
                Arc::new(DummySnapshot)
            }
            fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
                Arc::new(DummyClient)
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "dummy".to_owned()
            }
            fn current_version<'a>(
                &'a self,
                _: &'a str,
            ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
                Box::pin(async { Ok(tidb_kv::version::new_version(1)) })
            }
            fn name(&self) -> String {
                "dummy".to_owned()
            }
            fn describe(&self) -> String {
                "dummy".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
        }
        struct DummyGlobals;
        impl tidb_sessionctx::variable::session::GlobalVarAccessor for DummyGlobals {
            fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
                Ok(tidb_sessionctx::variable::get_sys_var(name)
                    .map(|v| v.value.clone())
                    .unwrap_or_default())
            }
            fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
                Ok(())
            }
            fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
                Ok(String::new())
            }
            fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
                Ok(())
            }
        }
        let store = Arc::new(DummyStore);
        let ctx = crate::driver_tidb::TiDBContext::from_session(tidb_session::Session::with_store(
            tidb_session::Dialect::MySQL,
            Box::new(DummyGlobals),
            Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
            store,
        ));
        let killer = ctx.sql_killer();
        cc.set_ctx(Some(Box::new(ctx)));
        assert!(!killer.has_active_connection_alive_probe());

        // Outer guard installs probe once and activates it.
        let outer = cc.install_connection_alive_guard().expect("outer guard");
        assert!(killer.has_active_connection_alive_probe());
        let first_probe = killer.is_connection_alive.load_full().unwrap();
        // Nested inner guard keeps outer active after inner drops.
        let inner = cc.install_connection_alive_guard().expect("inner guard");
        assert!(killer.has_active_connection_alive_probe());
        drop(inner);
        assert!(
            killer.has_active_connection_alive_probe(),
            "dropping nested inner guard must keep outer guard active"
        );
        drop(outer);
        assert!(
            !killer.has_active_connection_alive_probe(),
            "dropping outer guard must deactivate probing"
        );
        // Probe stays installed (dormant) so the next query does zero ArcSwapOption::store.
        let guard2 = cc.install_connection_alive_guard().expect("second guard");
        let second_probe = killer.is_connection_alive.load_full().unwrap();
        assert!(Arc::ptr_eq(&first_probe, &second_probe));
        drop(second_probe);
        drop(guard2);

        // Replacing connection via `set_conn` (as in `upgrade_to_tls`) clears old probe so next
        // guard installs a fresh Weak probe for the new connection.
        let (server2, _client2) = tokio::io::duplex(4096);
        cc.set_conn(BufferedReadConn::new(server2));
        assert!(killer.is_connection_alive.load().is_none());
        let guard3 = cc.install_connection_alive_guard().expect("third guard");
        assert!(killer.has_active_connection_alive_probe());
        let third_probe = killer.is_connection_alive.load_full().unwrap();
        assert!(!Arc::ptr_eq(&first_probe, &third_probe));
        drop(first_probe);
        drop(third_probe);
        drop(guard3);

        // `close_conn` explicitly clears the probe from `SqlKiller`.
        close_conn(&mut cc).unwrap();
        assert!(killer.is_connection_alive.load().is_none());
        assert!(!killer.has_active_connection_alive_probe());
        // `brc1` was never retained strongly by `SqlKiller`.
        drop(cc);
        assert_eq!(Arc::strong_count(&brc1), 1);
    }

    /// D16.1 PR-2 (Item 1): `sessVars.StartTime` is sampled at statement start (after admission
    /// token wait and COM_QUERY parsing, matching Go `session.go:2031`), so `Query_time`
    /// (`get_total_cost_duration() = now - StartTime + DurationParse`) does not include token
    /// wait and does not double-count parse time.
    #[tokio::test]
    async fn d161_query_time_excludes_token_wait_and_double_counted_parse() {
        use tokio::io::AsyncReadExt;

        struct DummySnapshot;
        impl tidb_kv::kv::Getter for DummySnapshot {
            fn get<'a>(
                &'a self,
                _: &'a tidb_kv::Context,
                _: &'a tidb_kv::key::Key,
                _: &'a [tidb_kv::kv::GetOption],
            ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
                Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
            }
        }
        impl tidb_kv::kv::Retriever for DummySnapshot {
            fn iter<'a: 'f, 'f>(
                &'a self,
                _: &'f tidb_kv::key::Key,
                _: &'f tidb_kv::key::Key,
            ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
                unreachable!()
            }
            fn iter_reverse<'a: 'f, 'f>(
                &'a self,
                _: &'f tidb_kv::key::Key,
                _: &'f tidb_kv::key::Key,
            ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
                unreachable!()
            }
        }
        impl tidb_kv::kv::BatchGetter for DummySnapshot {
            fn batch_get<'a>(
                &'a self,
                _: &'a tidb_kv::Context,
                _: &'a [tidb_kv::key::Key],
                _: &'a [tidb_kv::kv::BatchGetOption],
            ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
                Box::pin(async { Ok(HashMap::new()) })
            }
        }
        impl tidb_kv::kv::Snapshot for DummySnapshot {
            fn set_option(&self, _: isize, _: tidb_kv::kv::OptionValue) {}
        }

        struct DummyResponse;
        impl tidb_kv::kv::Response for DummyResponse {
            fn next<'a>(
                &'a mut self,
                _: &'a tidb_kv::Context,
            ) -> tidb_kv::kv::KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>> {
                Box::pin(async { Ok(None) })
            }
            fn close(&mut self) -> Result<(), Error> {
                Ok(())
            }
        }
        struct DummyClient;
        impl tidb_kv::kv::Client for DummyClient {
            fn send(
                &self,
                _: &tidb_kv::Context,
                _: &tidb_kv::kv::Request,
                _: Option<tidb_kv::kv::OptionValue>,
                _: &tidb_kv::kv::ClientSendOption,
            ) -> Box<dyn tidb_kv::kv::Response> {
                Box::new(DummyResponse)
            }
            fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
                true
            }
        }

        struct DummyStore;
        impl tidb_sessiontxn::sctx::Oracle for DummyStore {
            fn get_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
                Box::pin(async { Ok(1) })
            }
            fn get_low_resolution_timestamp_async(
                &self,
                _: &str,
            ) -> tidb_sessiontxn::sctx::TsFuture {
                Box::pin(async { Ok(1) })
            }
        }
        impl tidb_kv::kv::Storage for DummyStore {
            fn begin<'a>(
                &'a self,
                _: &'a [tidb_kv::kv::TxnOption],
            ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
                Box::pin(async { Err(errors::new("unused")) })
            }
            fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
                Arc::new(DummySnapshot)
            }
            fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
                Arc::new(DummyClient)
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "dummy".to_owned()
            }
            fn current_version<'a>(
                &'a self,
                _: &'a str,
            ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
                Box::pin(async { Ok(tidb_kv::version::new_version(1)) })
            }
            fn name(&self) -> String {
                "dummy".to_owned()
            }
            fn describe(&self) -> String {
                "dummy".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
        }
        struct DummyGlobals;
        impl tidb_sessionctx::variable::session::GlobalVarAccessor for DummyGlobals {
            fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
                Ok(tidb_sessionctx::variable::get_sys_var(name)
                    .map(|v| v.value.clone())
                    .unwrap_or_default())
            }
            fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
                Ok(())
            }
            fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
                Ok(String::new())
            }
            fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
                Ok(())
            }
        }
        struct DummyDriver;
        #[async_trait::async_trait]
        impl crate::driver::IDriver for DummyDriver {
            async fn open_ctx(
                &self,
                _conn_id: u64,
                _capability: u32,
                _collation: u8,
                _dbname: &str,
                _tls_state: Option<Arc<tidb_base::tls::TlsConnectionState>>,
            ) -> Result<Box<dyn crate::driver::QueryCtx>, Error> {
                Err(errors::new("unused"))
            }
        }

        // Part A: admission token wait (80 ms) must not be charged to StartTime / Query_time.
        let cfg = tidb_base::config::Config {
            token_limit: 1,
            ..Default::default()
        };
        let srv = crate::server::Server::new_with_config_and_sysvar_ready(
            cfg,
            Arc::new(DummyDriver),
            crate::session_mgr::ServerSessionManager::new_standalone(),
            None,
            Arc::new(AtomicBool::new(true)),
        )
        .unwrap();
        let (lim, tok) = srv.get_token_with_limiter().await;

        let (server_io, mut client_io) = tokio::io::duplex(8192);
        let drainer = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            while let Ok(n) = client_io.read(&mut buf).await {
                if n == 0 {
                    break;
                }
            }
        });

        let store = Arc::new(DummyStore);
        let ctx = crate::driver_tidb::TiDBContext::from_session(tidb_session::Session::with_store(
            tidb_session::Dialect::MySQL,
            Box::new(DummyGlobals),
            Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
            store,
        ));
        let mut cc = ClientConn::new(96);
        cc.server = Some(Arc::clone(&srv));
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));

        let released_at = Arc::new(parking_lot::Mutex::new(
            None::<(tidb_base::gostd::time::Time, Instant)>,
        ));
        let released_at_clone = Arc::clone(&released_at);
        let dispatch_start_inst = Instant::now();
        let dispatch_start_time = tidb_base::gostd::time::now();
        let releaser = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            *released_at_clone.lock() = Some((tidb_base::gostd::time::now(), Instant::now()));
            lim.put(tok);
        });

        let mut pkt = vec![mysql::ComQuery];
        pkt.extend_from_slice(b"SELECT 1");
        cc.dispatch(&pkt).await.expect("dispatch SELECT 1");
        let dispatch_elapsed = dispatch_start_inst.elapsed();
        releaser.await.expect("releaser join");

        let (token_released_time, token_released_inst) = released_at
            .lock()
            .take()
            .expect("token must have been released");
        let token_released_sys = token_released_time.to_system_time();
        let se = cc
            .ctx
            .as_ref()
            .and_then(|c| c.as_tidb_session())
            .expect("TiDB session");
        let now_time = tidb_base::gostd::time::now();
        let stmt_start_sys = se.vars().start_time.to_system_time();
        let query_time_ns = se.vars().get_total_cost_duration_at(&now_time);
        let token_wait = token_released_inst.saturating_duration_since(dispatch_start_inst);
        let post_token_wall_ns = now_time.sub(&token_released_time);
        let total_wall_ns = now_time.sub(&dispatch_start_time);
        const CLOCK_SLACK_NS: i64 = 10_000_000;
        assert!(
            dispatch_elapsed >= Duration::from_millis(75)
                && token_wait >= Duration::from_millis(75),
            "dispatch must wait for the held admission token (elapsed={dispatch_elapsed:?}, token_wait={token_wait:?})"
        );
        assert!(
            stmt_start_sys + Duration::from_millis(5) >= token_released_sys,
            "sessVars.StartTime ({stmt_start_sys:?}) must be taken after admission token release ({token_released_sys:?})"
        );
        // Machine-speed-independent bound (#1386): `parse_bytes` and `execute_stmt` both run
        // strictly after token release, so `Query_time = (now - StartTime) + DurationParse`
        // cannot exceed the wall time elapsed since token release (`now - token_released`) —
        // regardless of how slow `SELECT 1` or CI runner scheduling is. If `StartTime` were
        // sampled before token wait, `query_time_ns` would include `token_wait` (~80 ms) and
        // exceed `post_token_wall_ns + CLOCK_SLACK_NS` by ~70 ms.
        assert!(
            query_time_ns <= post_token_wall_ns + CLOCK_SLACK_NS,
            "Query_time ({query_time_ns} ns) must exclude the admission token wait (post_token_wall={post_token_wall_ns} ns, total_wall={total_wall_ns} ns, token_wait={token_wait:?})"
        );

        // Part B: parse duration must be counted once (via DurationParse), never doubled by an
        // earlier StartTime taken before parse_bytes.
        let ctx_mut = cc.ctx.as_deref_mut().expect("ctx");
        let (stmts, _) = ctx_mut.parse_bytes(b"SELECT 1").expect("parse");
        tokio::time::sleep(Duration::from_millis(60)).await;
        const FAKE_PARSE_NS: i64 = 60_000_000;
        ctx_mut
            .as_tidb_session_mut()
            .expect("session")
            .vars_mut()
            .duration_parse = FAKE_PARSE_NS;
        let after_parse_time = tidb_base::gostd::time::now();
        let after_parse_sys = after_parse_time.to_system_time();
        let stmt = stmts.into_iter().next().expect("stmt");
        let _rs = ctx_mut.execute_stmt(stmt).await.expect("execute_stmt");
        let se = cc
            .ctx
            .as_ref()
            .and_then(|c| c.as_tidb_session())
            .expect("session");
        let now_after_exec = tidb_base::gostd::time::now();
        let stmt_start_after_parse = se.vars().start_time.to_system_time();
        let total_cost_ns = se.vars().get_total_cost_duration_at(&now_after_exec);
        let exec_wall_ns = now_after_exec.sub(&after_parse_time);
        assert!(
            stmt_start_after_parse + Duration::from_millis(5) >= after_parse_sys,
            "sessVars.StartTime ({stmt_start_after_parse:?}) must be taken after parse ({after_parse_sys:?})"
        );
        // Machine-speed-independent bound (#1386): `total_cost_ns = (now - StartTime) + DurationParse`.
        // Since `StartTime >= after_parse_time`, `(now - StartTime) <= exec_wall_ns`, so
        // `FAKE_PARSE_NS <= total_cost_ns <= FAKE_PARSE_NS + exec_wall_ns + CLOCK_SLACK_NS`
        // holds regardless of runner speed, while double-counting the 60 ms parse sleep into
        // `StartTime` would exceed the upper bound by ~50 ms.
        assert!(
            total_cost_ns >= FAKE_PARSE_NS
                && total_cost_ns <= FAKE_PARSE_NS + exec_wall_ns + CLOCK_SLACK_NS,
            "Query_time ({total_cost_ns} ns) must count the 60 ms parse duration once, not twice (exec_wall={exec_wall_ns} ns)"
        );

        drop(cc);
        drainer.await.expect("drainer join");
        let stat_arc: Arc<dyn tidb_sessionctx::variable::statusvar::Statistics> = srv;
        tidb_sessionctx::variable::statusvar::unregister_statistics(&stat_arc);
    }
}
