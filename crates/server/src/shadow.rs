//! Shadow-read wire envelope (`COM_SHADOW_EXEC`, `0xf8`) and zero-wire-output streaming
//! [`DigestPacketSink`].
//!
//! Implements the opt-in shadow execution protocol defined in
//! `specs/tiproxy-shadow-reads/brief.md` (§2.6, §3.3.1, §3.3.2, §4.2.3):
//!
//! - [`COM_SHADOW_EXEC`] (`0xf8`) carries a fixed 165-byte little-endian metadata header
//!   (ending with `inner_cmd` at offset 164) followed by `inner_payload` (`&payload[164..]`
//!   is the exact inner `COM_QUERY` or `COM_STMT_EXECUTE` frame).
//! - [`DigestPacketSink`] computes bit-exact streaming `SHA-256` column, ordered-row,
//!   4-lane wrapping-add multiset unordered-row, and error-message digests directly from the
//!   wire payloads produced by `ClientConn` without writing result rows back over the socket.
//! - Disabled by default (`ShadowExecConfig::enabled == false`); when disabled, opcode `0xf8`
//!   falls through to standard `ErrUnknown` so normal MySQL clients observe zero behavior change.

use std::time::Duration;

use sha2::{Digest as _, Sha256};
use tidb_base::{Error, dbterror, errno, go_args, mysql};
use tidb_chunk::row::Row;
use tidb_expression::{EvalContext, EvalState, ExprRef};
use tidb_parser::ast;
use tidb_planner::PhysicalPlanRef;
use tidb_session::{ExternalReadClassification, ExternalReadConfig, ExternalReadReport};
use tidb_sessiontxn::sctx::ExternalReadTs;
use tidb_types::collate;
use tidb_types::context::Context as TypeContext;
use tidb_types::datum::Datum;

/// Opt-in MySQL extension command opcode for shadow execution (`specs/tiproxy-shadow-reads/brief.md` §3.3.1).
pub const COM_SHADOW_EXEC: u8 = 0xf8;

/// Current binary envelope format version (`spec_version = 1`).
pub const SHADOW_ENVELOPE_VERSION: u8 = 1;

/// Fixed byte length of the `COM_SHADOW_EXEC` header after the outer `0xf8` opcode byte,
/// including `inner_cmd` at byte offset 164 (`[0..165]`).
pub const SHADOW_ENVELOPE_HEADER_LEN: usize = 165;

/// Envelope flag bit 0: read timestamp is pinned (`0 < read_ts < i64::MAX`, or `0` for non-KV).
pub const SHADOW_FLAG_TS_PINNED: u8 = 1 << 0;
/// Envelope flag bit 1: read timestamp came from Phase 2 PD batch TSO injection (`pd_injected`).
pub const SHADOW_FLAG_TS_SOURCE_PD_INJECTED: u8 = 1 << 1;
/// Envelope flag bit 2: statement executed inside an explicit transaction.
pub const SHADOW_FLAG_IN_EXPLICIT_TXN: u8 = 1 << 2;
/// Envelope flag bit 3: Phase 1' unpinned fresh mode (`unpinned_fresh`).
pub const SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH: u8 = 1 << 3;
/// Mask of all recognized envelope flag bits.
pub const SHADOW_FLAGS_KNOWN_MASK: u8 = SHADOW_FLAG_TS_PINNED
    | SHADOW_FLAG_TS_SOURCE_PD_INJECTED
    | SHADOW_FLAG_IN_EXPLICIT_TXN
    | SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH;

/// Wire protocol mode for `COM_QUERY` text result sets.
pub const SHADOW_PROTO_MODE_TEXT: u8 = 0;
/// Wire protocol mode for `COM_STMT_EXECUTE` binary result sets.
pub const SHADOW_PROTO_MODE_BINARY: u8 = 1;

/// `result_kind`: standalone MySQL OK packet.
pub const SHADOW_RESULT_KIND_OK: u8 = 1;
/// `result_kind`: MySQL ResultSet (columns + rows + terminating EOF/OK-EOF).
pub const SHADOW_RESULT_KIND_RESULT_SET: u8 = 2;
/// `result_kind`: MySQL ERR packet (including mid-stream `ERR (0xff)` transition).
pub const SHADOW_RESULT_KIND_ERR: u8 = 3;

/// Maximum number of raw wire row payloads retained in memory for mismatch diagnostics.
pub const SHADOW_MAX_SAMPLE_ROWS: usize = 5;
/// Maximum aggregate byte size of diagnostic sample rows retained in memory (`4 KiB`).
pub const SHADOW_MAX_SAMPLE_BYTES: usize = 4 * 1024;
/// Streaming forward packet threshold matching MySQL `MaxPayloadLen` (`16 MiB - 1`).
pub const SHADOW_STREAMING_FORWARD_THRESHOLD: u64 = mysql::MaxPayloadLen as u64;

/// Prefix identifying internal shadow-execution `1235` (`ErrNotSupportedYet`) boundary errors
/// (non-read statement in envelope, missing new-stack session, or non-shadowable router condition).
const SHADOW_UNSUPPORTED_PREFIX: &str = "shadow execution: ";

/// Constructs a MySQL `1235` (`ErrNotSupportedYet`) error for statements or routes rejected by
/// the shadow-execution safety boundary (distinct from ported Go `ErrNotSupportedYet` branches).
// glue: shadow-execution 1235 unsupported boundary error constructor
pub fn shadow_unsupported_error(reason: &str) -> Error {
    dbterror::ErrNotSupportedYet
        .gen_with_stack_by_args(go_args!(format!("{SHADOW_UNSUPPORTED_PREFIX}{reason}")))
}

/// Returns `true` if `err` was produced by [`shadow_unsupported_error`].
// glue: shadow-execution 1235 unsupported boundary error detector
pub fn is_shadow_unsupported_error(err: &Error) -> bool {
    err.code() == errno::ErrNotSupportedYet as isize
        && String::from_utf8_lossy(&err.get_msg()).contains(SHADOW_UNSUPPORTED_PREFIX)
}

// glue: visits expressions inside an ast::Expr recursively, short-circuiting on first match
pub(crate) fn ast_expr_any(expr: &ast::Expr, pred: &mut impl FnMut(&ast::Expr) -> bool) -> bool {
    if pred(expr) {
        return true;
    }
    match expr {
        ast::Expr::Binary(b) => ast_expr_any(&b.l, pred) || ast_expr_any(&b.r, pred),
        ast::Expr::Unary(u) => ast_expr_any(&u.v, pred),
        ast::Expr::FuncCall(f) => f.args.iter().any(|a| ast_expr_any(a, pred)),
        ast::Expr::FuncCast(c) => ast_expr_any(&c.expr, pred),
        ast::Expr::Aggregate(a) => {
            a.args.iter().any(|e| ast_expr_any(e, pred))
                || a.order
                    .as_ref()
                    .is_some_and(|o| o.items.iter().any(|it| ast_expr_any(&it.expr, pred)))
        }
        ast::Expr::Window(w) => w.args.iter().any(|e| ast_expr_any(e, pred)),
        ast::Expr::Paren(inner) => ast_expr_any(inner, pred),
        ast::Expr::PatternIn(p) => {
            ast_expr_any(&p.expr, pred)
                || p.list.iter().any(|e| ast_expr_any(e, pred))
                || p.sel.as_ref().is_some_and(|s| ast_expr_any(s, pred))
        }
        ast::Expr::PatternLike(p) => ast_expr_any(&p.expr, pred) || ast_expr_any(&p.pattern, pred),
        ast::Expr::PatternRegexp(p) => {
            ast_expr_any(&p.expr, pred) || ast_expr_any(&p.pattern, pred)
        }
        ast::Expr::Between(b) => {
            ast_expr_any(&b.expr, pred)
                || ast_expr_any(&b.left, pred)
                || ast_expr_any(&b.right, pred)
        }
        ast::Expr::IsNull(n) => ast_expr_any(&n.expr, pred),
        ast::Expr::IsTruth(t) => ast_expr_any(&t.expr, pred),
        ast::Expr::Case(c) => {
            c.value.as_ref().is_some_and(|v| ast_expr_any(v, pred))
                || c.when_clauses
                    .iter()
                    .any(|w| ast_expr_any(&w.expr, pred) || ast_expr_any(&w.result, pred))
                || c.else_clause
                    .as_ref()
                    .is_some_and(|e| ast_expr_any(e, pred))
        }
        ast::Expr::Subquery(sq) => ast_result_set_any_expr(&sq.query, pred),
        ast::Expr::Exists(ex) => ast_expr_any(&ex.sel, pred),
        ast::Expr::CompareSubquery(cs) => ast_expr_any(&cs.l, pred) || ast_expr_any(&cs.r, pred),
        ast::Expr::Variable(v) => v.value.as_ref().is_some_and(|e| ast_expr_any(e, pred)),
        ast::Expr::Row(r) => r.values.iter().any(|e| ast_expr_any(e, pred)),
        ast::Expr::SetCollation(sc) => ast_expr_any(&sc.expr, pred),
        ast::Expr::MatchAgainst(ma) => ast_expr_any(&ma.against, pred),
        ast::Expr::Column(_)
        | ast::Expr::Value(_)
        | ast::Expr::ParamMarker(_)
        | ast::Expr::Default(_)
        | ast::Expr::Values(_)
        | ast::Expr::TableName(_)
        | ast::Expr::TimeUnit(_)
        | ast::Expr::GetFormatSelector(_)
        | ast::Expr::TrimDirection(_)
        | ast::Expr::Position(_)
        | ast::Expr::Unported(_) => false,
    }
}

// glue: visits expressions inside an ast::ResultSetNode recursively
fn ast_result_set_any_expr(
    rs: &ast::ResultSetNode,
    pred: &mut impl FnMut(&ast::Expr) -> bool,
) -> bool {
    match rs {
        ast::ResultSetNode::Select(sel) => ast_select_any_expr(sel, pred),
        ast::ResultSetNode::SetOpr(opr) => ast_set_opr_any_expr(opr, pred),
        ast::ResultSetNode::TableSource(ts) => ast_result_set_any_expr(&ts.source, pred),
        ast::ResultSetNode::Join(j) => {
            j.left
                .as_ref()
                .is_some_and(|l| ast_result_set_any_expr(l, pred))
                || j.right
                    .as_ref()
                    .is_some_and(|r| ast_result_set_any_expr(r, pred))
                || j.on.as_ref().is_some_and(|o| ast_expr_any(&o.expr, pred))
        }
        ast::ResultSetNode::TableName(_) | ast::ResultSetNode::Unported(_) => false,
    }
}

// glue: visits expressions inside an ast::SelectStmt recursively
fn ast_select_any_expr(sel: &ast::SelectStmt, pred: &mut impl FnMut(&ast::Expr) -> bool) -> bool {
    if sel
        .with
        .as_ref()
        .is_some_and(|w| w.ctes.iter().any(|cte| ast_expr_any(&cte.query, pred)))
    {
        return true;
    }
    if sel
        .lists
        .iter()
        .any(|row| row.values.iter().any(|e| ast_expr_any(e, pred)))
    {
        return true;
    }
    if sel
        .fields
        .fields
        .iter()
        .any(|f| f.expr.as_ref().is_some_and(|e| ast_expr_any(e, pred)))
    {
        return true;
    }
    if sel.from.as_ref().is_some_and(|f| {
        f.table_refs
            .left
            .as_ref()
            .is_some_and(|l| ast_result_set_any_expr(l, pred))
            || f.table_refs
                .right
                .as_ref()
                .is_some_and(|r| ast_result_set_any_expr(r, pred))
            || f.table_refs
                .on
                .as_ref()
                .is_some_and(|o| ast_expr_any(&o.expr, pred))
    }) {
        return true;
    }
    if sel.where_.as_ref().is_some_and(|e| ast_expr_any(e, pred)) {
        return true;
    }
    if sel
        .group_by
        .as_ref()
        .is_some_and(|g| g.items.iter().any(|it| ast_expr_any(&it.expr, pred)))
    {
        return true;
    }
    if sel
        .having
        .as_ref()
        .is_some_and(|h| ast_expr_any(&h.expr, pred))
    {
        return true;
    }
    if sel
        .order_by
        .as_ref()
        .is_some_and(|o| o.items.iter().any(|it| ast_expr_any(&it.expr, pred)))
    {
        return true;
    }
    if sel.limit.as_ref().is_some_and(|l| {
        ast_expr_any(&l.count, pred) || l.offset.as_ref().is_some_and(|o| ast_expr_any(o, pred))
    }) {
        return true;
    }
    false
}

// glue: visits expressions inside an ast::SetOprSelectList recursively
fn ast_set_opr_list_any_expr(
    list: &ast::SetOprSelectList,
    pred: &mut impl FnMut(&ast::Expr) -> bool,
) -> bool {
    list.selects.iter().any(|node| match node {
        ast::SetOprNode::Select(sel) => ast_select_any_expr(sel, pred),
        ast::SetOprNode::List(sub) => ast_set_opr_list_any_expr(sub, pred),
        ast::SetOprNode::Unported(_) => false,
    })
}

// glue: visits expressions inside an ast::SetOprStmt recursively
fn ast_set_opr_any_expr(opr: &ast::SetOprStmt, pred: &mut impl FnMut(&ast::Expr) -> bool) -> bool {
    ast_set_opr_list_any_expr(&opr.select_list, pred)
        || opr
            .order_by
            .as_ref()
            .is_some_and(|o| o.items.iter().any(|it| ast_expr_any(&it.expr, pred)))
        || opr.limit.as_ref().is_some_and(|l| {
            ast_expr_any(&l.count, pred) || l.offset.as_ref().is_some_and(|o| ast_expr_any(o, pred))
        })
}

// glue: visits all expressions inside an eligible read ast::Stmt
pub(crate) fn ast_stmt_any_expr(
    stmt: &ast::Stmt,
    pred: &mut impl FnMut(&ast::Expr) -> bool,
) -> bool {
    match stmt {
        ast::Stmt::Select(sel) => ast_select_any_expr(sel, pred),
        ast::Stmt::SetOpr(opr) => ast_set_opr_any_expr(opr, pred),
        ast::Stmt::Explain(exp) => ast_stmt_any_expr(&exp.stmt, pred),
        _ => false,
    }
}

// glue: returns true if an expression can mutate session or lock state (user-var assignment,
// LAST_INSERT_ID(expr), GET_LOCK/RELEASE_LOCK/RELEASE_ALL_LOCKS)
fn is_shadow_mutating_expr(expr: &ast::Expr) -> bool {
    match expr {
        // `@x := expr` mutates session user variables.
        ast::Expr::Variable(v) => !v.is_system && v.value.is_some(),
        ast::Expr::FuncCall(f) => {
            let name = f.fn_name.l();
            matches!(
                name.as_str(),
                "get_lock" | "release_lock" | "release_all_locks" | "nextval" | "setval"
            ) || (name.as_str() == "last_insert_id" && !f.args.is_empty())
        }
        _ => false,
    }
}

// glue: checks whether a parsed SELECT has no locking, INTO, or session/lock-mutating expressions
fn is_shadow_read_select(sel: &ast::SelectStmt) -> bool {
    let has_lock = sel
        .lock_info
        .as_ref()
        .is_some_and(|li| li.lock_type != ast::SelectLockType::None || li.unported.is_some());
    if has_lock || sel.select_into_opt.is_some() {
        return false;
    }
    !ast_select_any_expr(sel, &mut is_shadow_mutating_expr)
}

// glue: checks whether every arm of a UNION/EXCEPT/INTERSECT list is an eligible read SELECT
fn is_shadow_read_set_opr_list(list: &ast::SetOprSelectList) -> bool {
    list.selects.iter().all(|node| match node {
        ast::SetOprNode::Select(sel) => is_shadow_read_select(sel),
        ast::SetOprNode::List(sub) => is_shadow_read_set_opr_list(sub),
        ast::SetOprNode::Unported(_) => false,
    })
}

/// Returns `true` iff `stmt` is a read-only statement eligible for `COM_SHADOW_EXEC`
/// (`SELECT` without locking clauses, `INTO`, or session/lock-mutating expressions such as
/// `@x := ...`, `LAST_INSERT_ID(expr)`, `GET_LOCK`, `RELEASE_LOCK`, `RELEASE_ALL_LOCKS`;
/// `UNION`/`EXCEPT`/`INTERSECT` whose arms satisfy the same rule; or `EXPLAIN` of an eligible
/// read statement).
///
/// Rejects session-state and control statements (`BEGIN`, `COMMIT`, `ROLLBACK`, `USE`, `SET`,
/// `SET SESSION_STATES`, `SHOW`, `KILL`, DML/DDL/ADMIN) before execution so a shadow envelope
/// cannot mutate connection state.
// glue: shadow-exec read-only statement gate
pub fn is_shadow_read_stmt(stmt: &ast::Stmt) -> bool {
    match stmt {
        ast::Stmt::Select(sel) => is_shadow_read_select(sel),
        ast::Stmt::SetOpr(opr) => {
            is_shadow_read_set_opr_list(&opr.select_list)
                && !ast_set_opr_any_expr(opr, &mut is_shadow_mutating_expr)
        }
        ast::Stmt::Explain(exp) => is_shadow_read_stmt(&exp.stmt),
        _ => false,
    }
}

/// Returns the maximum inner command frame length (`inner_cmd || inner_payload`) that can be
/// wrapped inside `COM_SHADOW_EXEC` without exceeding `min(16 MiB - 1, max_allowed_packet)`
/// once the 165-byte outer opcode + metadata prefix is prepended.
// glue: shadow envelope max_allowed_packet exclusion boundary
pub const fn max_shadow_inner_frame_len(max_allowed_packet: u64) -> u64 {
    let cap = if max_allowed_packet < SHADOW_STREAMING_FORWARD_THRESHOLD {
        max_allowed_packet
    } else {
        SHADOW_STREAMING_FORWARD_THRESHOLD
    };
    cap.saturating_sub(SHADOW_ENVELOPE_HEADER_LEN as u64)
}

/// Server-level configuration for opt-in `COM_SHADOW_EXEC` handling.
///
/// Defaults to disabled (`enabled = false`) and zero schema-lag wait timeout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowExecConfig {
    /// Enables `COM_SHADOW_EXEC (0xf8)` dispatch on this server. Off by default.
    pub enabled: bool,
    /// Bounded wait timeout passed into [`ExternalReadConfig::schema_wait_timeout`] when
    /// pinned external timestamps lag behind the local `Domain` schema watermark.
    pub schema_wait_timeout: Duration,
}

impl Default for ShadowExecConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            schema_wait_timeout: Duration::ZERO,
        }
    }
}

/// Source of the read timestamp carried by a `COM_SHADOW_EXEC` envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShadowTsSource {
    LastQueryInfo,
    UnpinnedFresh,
    PdInjected,
}

impl ShadowTsSource {
    /// Returns the canonical diagnostic label string.
    // glue: shadow ts_source label helper
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LastQueryInfo => "last_query_info",
            Self::UnpinnedFresh => "unpinned_fresh",
            Self::PdInjected => "pd_injected",
        }
    }
}

/// Bit-exact wire digest aligned 1:1 with TiProxy's `WireDigest` (`brief.md` §2.6.3 / §4.2.2).
///
/// Intentionally omits `last_insert_id` so Go `WireDigest` and `COM_SHADOW_EXEC` fields align
/// identically across read-only shadow statements.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WireDigest {
    pub proto_mode: u8,
    pub result_kind: u8,
    pub col_digest: [u8; 32],
    pub ordered_digest: [u8; 32],
    pub unordered_digest: [u8; 32],
    pub row_count: u64,
    pub affected_rows: u64,
    pub warning_count: u16,
    pub err_code: u16,
    pub sql_state: [u8; 5],
    pub err_msg_digest: [u8; 32],
}

impl Default for WireDigest {
    fn default() -> Self {
        Self {
            proto_mode: SHADOW_PROTO_MODE_TEXT,
            result_kind: SHADOW_RESULT_KIND_OK,
            col_digest: [0u8; 32],
            ordered_digest: [0u8; 32],
            unordered_digest: [0u8; 32],
            row_count: 0,
            affected_rows: 0,
            warning_count: 0,
            err_code: 0,
            sql_state: [0u8; 5],
            err_msg_digest: [0u8; 32],
        }
    }
}

/// Computes `SHA256(err_msg_bytes)` matching `brief.md` §2.6.3.
// glue: wire error message SHA-256 digest
pub fn digest_error_message(err_msg: &[u8]) -> [u8; 32] {
    Sha256::digest(err_msg).into()
}

/// Formats a MySQL SQLSTATE string into a fixed 5-byte array (`HY000` fallback if empty).
// glue: fixed 5-byte SQLSTATE formatter
pub fn format_sql_state(state: &str) -> [u8; 5] {
    let bytes = state.as_bytes();
    if bytes.is_empty() {
        return *b"HY000";
    }
    let mut out = *b"     ";
    let n = bytes.len().min(5);
    out[..n].copy_from_slice(&bytes[..n]);
    out
}

/// Decoded 165-byte header of a `COM_SHADOW_EXEC (0xf8)` command packet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowEnvelopeHeader {
    pub spec_version: u8,
    pub flags: u8,
    pub read_ts: u64,
    pub external_read_ts: ExternalReadTs,
    pub ts_source: ShadowTsSource,
    pub expected: WireDigest,
    pub inner_cmd: u8,
}

impl ShadowEnvelopeHeader {
    /// Returns whether envelope flag bit 0 (`ts_pinned`) is set.
    // glue: envelope ts_pinned accessor
    pub const fn ts_pinned(&self) -> bool {
        (self.flags & SHADOW_FLAG_TS_PINNED) != 0
    }

    /// Returns whether envelope flag bit 2 (`is_in_explicit_txn`) is set.
    // glue: envelope explicit-txn flag accessor
    pub const fn in_explicit_txn(&self) -> bool {
        (self.flags & SHADOW_FLAG_IN_EXPLICIT_TXN) != 0
    }

    /// Builds the [`ExternalReadConfig`] for executing this envelope's inner command.
    // glue: converts envelope metadata into session ExternalReadConfig
    pub const fn external_read_config(&self, schema_wait_timeout: Duration) -> ExternalReadConfig {
        ExternalReadConfig {
            mode: self.external_read_ts,
            schema_wait_timeout,
        }
    }

    /// Parses and validates a `COM_SHADOW_EXEC` payload (the slice **after** the outer `0xf8`
    /// command byte), returning `(header, inner_frame)` where `inner_frame == &payload[164..]`
    /// begins with `inner_cmd` (`0x03` or `0x17`) followed by `inner_payload`.
    // glue: COM_SHADOW_EXEC 165-byte header parser and validator
    pub fn decode(payload: &[u8]) -> Result<(Self, &[u8]), Error> {
        if payload.len() < SHADOW_ENVELOPE_HEADER_LEN {
            return Err(mysql::ErrMalformPacket.clone());
        }

        let spec_version = payload[0];
        if spec_version != SHADOW_ENVELOPE_VERSION {
            return Err(mysql::ErrMalformPacket.clone());
        }

        let flags = payload[1];
        if (flags & !SHADOW_FLAGS_KNOWN_MASK) != 0 {
            return Err(mysql::ErrMalformPacket.clone());
        }

        let ts_pinned = (flags & SHADOW_FLAG_TS_PINNED) != 0;
        let is_pd_injected = (flags & SHADOW_FLAG_TS_SOURCE_PD_INJECTED) != 0;
        let is_unpinned_fresh = (flags & SHADOW_FLAG_TS_SOURCE_UNPINNED_FRESH) != 0;
        if is_pd_injected && is_unpinned_fresh {
            return Err(mysql::ErrMalformPacket.clone());
        }
        let ts_source = if is_pd_injected {
            ShadowTsSource::PdInjected
        } else if is_unpinned_fresh {
            ShadowTsSource::UnpinnedFresh
        } else {
            ShadowTsSource::LastQueryInfo
        };

        let read_ts = u64::from_le_bytes(payload[2..10].try_into().expect("8 bytes"));
        let external_read_ts = ExternalReadTs::from_wire(read_ts, ts_pinned)
            .map_err(|_| mysql::ErrMalformPacket.clone())?;
        if is_unpinned_fresh && external_read_ts != ExternalReadTs::UnpinnedFresh {
            return Err(mysql::ErrMalformPacket.clone());
        }
        if is_pd_injected && !matches!(external_read_ts, ExternalReadTs::Pinned(_)) {
            return Err(mysql::ErrMalformPacket.clone());
        }

        let result_kind = payload[10];
        if !matches!(
            result_kind,
            SHADOW_RESULT_KIND_OK | SHADOW_RESULT_KIND_RESULT_SET | SHADOW_RESULT_KIND_ERR
        ) {
            return Err(mysql::ErrMalformPacket.clone());
        }

        let inner_cmd = payload[164];
        let proto_mode = match inner_cmd {
            mysql::ComQuery => SHADOW_PROTO_MODE_TEXT,
            mysql::ComStmtExecute => SHADOW_PROTO_MODE_BINARY,
            _ => return Err(mysql::ErrMalformPacket.clone()),
        };

        let mut col_digest = [0u8; 32];
        col_digest.copy_from_slice(&payload[11..43]);
        let mut ordered_digest = [0u8; 32];
        ordered_digest.copy_from_slice(&payload[43..75]);
        let mut unordered_digest = [0u8; 32];
        unordered_digest.copy_from_slice(&payload[75..107]);
        let row_count = u64::from_le_bytes(payload[107..115].try_into().expect("8 bytes"));
        let affected_rows = u64::from_le_bytes(payload[115..123].try_into().expect("8 bytes"));
        let warning_count = u16::from_le_bytes(payload[123..125].try_into().expect("2 bytes"));
        let err_code = u16::from_le_bytes(payload[125..127].try_into().expect("2 bytes"));
        let mut sql_state = [0u8; 5];
        sql_state.copy_from_slice(&payload[127..132]);
        let mut err_msg_digest = [0u8; 32];
        err_msg_digest.copy_from_slice(&payload[132..164]);

        let header = Self {
            spec_version,
            flags,
            read_ts,
            external_read_ts,
            ts_source,
            expected: WireDigest {
                proto_mode,
                result_kind,
                col_digest,
                ordered_digest,
                unordered_digest,
                row_count,
                affected_rows,
                warning_count,
                err_code,
                sql_state,
                err_msg_digest,
            },
            inner_cmd,
        };
        Ok((header, &payload[164..]))
    }

    /// Encodes the 165-byte header (bytes `[0..165]` after `COM_SHADOW_EXEC`) into `dst`.
    // glue: COM_SHADOW_EXEC 165-byte header encoder
    pub fn encode_header_into(&self, dst: &mut Vec<u8>) {
        dst.reserve(SHADOW_ENVELOPE_HEADER_LEN);
        dst.push(self.spec_version);
        dst.push(self.flags);
        dst.extend_from_slice(&self.read_ts.to_le_bytes());
        dst.push(self.expected.result_kind);
        dst.extend_from_slice(&self.expected.col_digest);
        dst.extend_from_slice(&self.expected.ordered_digest);
        dst.extend_from_slice(&self.expected.unordered_digest);
        dst.extend_from_slice(&self.expected.row_count.to_le_bytes());
        dst.extend_from_slice(&self.expected.affected_rows.to_le_bytes());
        dst.extend_from_slice(&self.expected.warning_count.to_le_bytes());
        dst.extend_from_slice(&self.expected.err_code.to_le_bytes());
        dst.extend_from_slice(&self.expected.sql_state);
        dst.extend_from_slice(&self.expected.err_msg_digest);
        dst.push(self.inner_cmd);
    }

    /// Encodes a complete `COM_SHADOW_EXEC` command packet (`0xf8 || 165B header || inner_payload`).
    // glue: COM_SHADOW_EXEC full command packet encoder
    pub fn encode_packet(&self, inner_payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + SHADOW_ENVELOPE_HEADER_LEN + inner_payload.len());
        out.push(COM_SHADOW_EXEC);
        self.encode_header_into(&mut out);
        out.extend_from_slice(inner_payload);
        out
    }
}

/// One sort key expression paired with its direction (`desc`) for O(1)-memory streaming
/// all-row `ORDER BY` monotonicity verification (`brief.md` §3.3.2 & §3.3.3 #4).
#[derive(Clone)]
pub struct SortKeyItem {
    pub expr: ExprRef,
    pub desc: bool,
}

/// Stateful O(1)-memory streaming adjacent-row sort-key monotonicity checker attached to
/// [`DigestPacketSink`] during `write_chunks_with_cancel`.
///
/// Evaluates `keys` on every output `Chunk::Row` (not just the `<= 5` diagnostic samples),
/// keeping only the previous row's sort key `Vec<Datum>` in memory.
pub struct RowOrderMonitor {
    keys: Vec<SortKeyItem>,
    eval_state: EvalState,
    prev_key: Option<Vec<Datum>>,
    rows_seen: u64,
    violated: bool,
    first_violation_row: Option<u64>,
    eval_failed: bool,
}

impl RowOrderMonitor {
    /// Creates a new streaming order monitor for `keys`.
    // glue: O(1) streaming ORDER BY monotonicity monitor constructor
    pub fn new(keys: Vec<SortKeyItem>) -> Self {
        Self {
            keys,
            eval_state: EvalState::new(),
            prev_key: None,
            rows_seen: 0,
            violated: false,
            first_violation_row: None,
            eval_failed: false,
        }
    }

    /// Resets per-attempt state on statement retry.
    // glue: streaming ORDER BY monitor retry reset
    pub fn reset(&mut self) {
        self.prev_key = None;
        self.rows_seen = 0;
        self.violated = false;
        self.first_violation_row = None;
        self.eval_failed = false;
    }

    /// Evaluates sort keys on `row` and checks adjacent-row monotonicity against the previous row.
    // glue: O(1) streaming ORDER BY adjacent-row monotonicity check
    pub fn observe_row(
        &mut self,
        row: Row<'_>,
        eval_ctx: &dyn EvalContext,
        type_ctx: &TypeContext,
    ) {
        let row_idx = self.rows_seen;
        self.rows_seen = self.rows_seen.saturating_add(1);
        if self.violated || self.eval_failed || self.keys.is_empty() {
            return;
        }
        let mut curr = Vec::with_capacity(self.keys.len());
        for item in &self.keys {
            match item.expr.eval(eval_ctx, &self.eval_state, row) {
                Ok(d) => curr.push(d),
                Err(_) => {
                    self.eval_failed = true;
                    return;
                }
            }
        }
        if let Some(prev) = self.prev_key.as_ref() {
            for (i, item) in self.keys.iter().enumerate() {
                // Align NULL, ENUM, and SET ordering with `SortExec` (`tidb_chunk::compare`):
                // - NULL always sorts smallest (`NULL < non-NULL`, including `NULL < JSON`),
                // - ENUM and SET sort by numeric `.value` ordinal / bitmask, not string name.
                let mut cmp = match (prev[i].is_null(), curr[i].is_null()) {
                    (true, true) => 0,
                    (true, false) => -1,
                    (false, true) => 1,
                    (false, false) => match (prev[i].kind(), curr[i].kind()) {
                        (tidb_types::datum::KindMysqlEnum, tidb_types::datum::KindMysqlEnum) => {
                            match prev[i]
                                .get_mysql_enum()
                                .value
                                .cmp(&curr[i].get_mysql_enum().value)
                            {
                                std::cmp::Ordering::Less => -1,
                                std::cmp::Ordering::Equal => 0,
                                std::cmp::Ordering::Greater => 1,
                            }
                        }
                        (tidb_types::datum::KindMysqlSet, tidb_types::datum::KindMysqlSet) => {
                            match prev[i]
                                .get_mysql_set()
                                .value
                                .cmp(&curr[i].get_mysql_set().value)
                            {
                                std::cmp::Ordering::Less => -1,
                                std::cmp::Ordering::Equal => 0,
                                std::cmp::Ordering::Greater => 1,
                            }
                        }
                        _ => {
                            let collator =
                                collate::get_collator(item.expr.get_type(eval_ctx).get_collate());
                            let (c, err) = prev[i].compare(type_ctx, &curr[i], collator);
                            if err.is_err() {
                                self.eval_failed = true;
                                return;
                            }
                            c
                        }
                    },
                };
                if item.desc {
                    cmp = -cmp;
                }
                if cmp > 0 {
                    self.violated = true;
                    self.first_violation_row = Some(row_idx);
                    break;
                }
                if cmp < 0 {
                    break;
                }
            }
        }
        self.prev_key = Some(curr);
    }

    /// Returns `true` if monotonicity was checked across streamed rows without evaluation errors.
    // glue: streaming ORDER BY monitor checked accessor
    pub const fn is_checked(&self) -> bool {
        !self.keys.is_empty() && !self.eval_failed
    }

    /// Returns `true` if any adjacent row pair violated the expected `ORDER BY` direction.
    // glue: streaming ORDER BY monitor violation accessor
    pub const fn is_violated(&self) -> bool {
        self.violated
    }

    /// Returns the 0-based index of the first row that violated monotonicity, if any.
    // glue: streaming ORDER BY monitor first violation row accessor
    pub const fn first_violation_row(&self) -> Option<u64> {
        self.first_violation_row
    }
}

/// Output produced by [`DigestPacketSink::finalize`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowDigestOutput {
    pub digest: WireDigest,
    /// Up to [`SHADOW_MAX_SAMPLE_ROWS`] raw wire row payloads, bounded in total to
    /// [`SHADOW_MAX_SAMPLE_BYTES`].
    pub sample_rows: Vec<Vec<u8>>,
    /// `true` if sample rows were truncated due to row count or byte budget limits.
    pub sample_truncated: bool,
    /// Raw wire error message bytes when `digest.result_kind == SHADOW_RESULT_KIND_ERR`.
    pub err_msg: Option<Vec<u8>>,
    /// `true` if a streaming [`RowOrderMonitor`] inspected output rows for `ORDER BY` monotonicity.
    pub order_checked: bool,
    /// `true` if the streaming [`RowOrderMonitor`] observed an adjacent-row monotonicity violation.
    pub order_violated: bool,
    /// 0-based row index of the first detected monotonicity violation, if any.
    pub first_order_violation_row: Option<u64>,
    /// Binary parameter type bytes captured for `COM_STMT_EXECUTE`.
    pub param_types: Vec<u8>,
    /// Unredacted parameter preview strings captured for `COM_STMT_EXECUTE` (redacted downstream
    /// according to `@@tidb_redact_log`).
    pub bound_params: Vec<String>,
}

struct ResultSetDigestState {
    col_hasher: Option<Sha256>,
    expected_cols: u32,
    cols_seen: u32,
    col_digest: [u8; 32],
    ordered_hasher: Option<Sha256>,
    unordered_acc: [u64; 4],
    row_count: u64,
    warning_count: u16,
    sample_rows: Vec<Vec<u8>>,
    sample_bytes: usize,
    sample_truncated: bool,
}

enum DigestSinkState {
    Empty,
    Ok {
        affected_rows: u64,
        warning_count: u16,
    },
    ResultSet(Box<ResultSetDigestState>),
    Err {
        err_code: u16,
        sql_state: [u8; 5],
        err_msg_digest: [u8; 32],
        err_msg: Vec<u8>,
    },
}

/// Zero-wire-output streaming MySQL result-set digest sink (`brief.md` §2.6.3 & §3.3.2).
///
/// Consumes logical column-definition payloads, row payloads (already reassembled across any
/// `> 16 MiB` packet boundary, without 4-byte physical headers), OK metadata, and ERR payloads
/// directly from `ClientConn` while writing zero result bytes to the network.
pub struct DigestPacketSink {
    proto_mode: u8,
    state: DigestSinkState,
    order_monitor: Option<RowOrderMonitor>,
    param_types: Vec<u8>,
    bound_params: Vec<String>,
}

impl DigestPacketSink {
    /// Creates a new streaming sink for `proto_mode` (`0 = text`, `1 = binary`).
    // glue: DigestPacketSink constructor
    pub fn new(proto_mode: u8) -> Self {
        Self {
            proto_mode,
            state: DigestSinkState::Empty,
            order_monitor: None,
            param_types: Vec::new(),
            bound_params: Vec::new(),
        }
    }

    /// Records binary parameter metadata from `COM_STMT_EXECUTE` for diagnostic logging.
    // glue: DigestPacketSink binary parameter recorder
    pub fn set_bound_params(&mut self, param_types: Vec<u8>, bound_params: Vec<String>) {
        self.param_types = param_types;
        self.bound_params = bound_params;
    }

    /// Resets accumulated digest state (used before statement retries on retryable errors).
    // glue: DigestPacketSink retry reset
    pub fn reset(&mut self) {
        self.state = DigestSinkState::Empty;
        if let Some(m) = self.order_monitor.as_mut() {
            m.reset();
        }
    }

    /// Attaches an O(1) streaming [`RowOrderMonitor`] for all-row `ORDER BY` monotonicity
    /// verification during `write_chunks_with_cancel`.
    // glue: DigestPacketSink streaming ORDER BY monitor installer
    pub fn set_order_monitor(&mut self, monitor: Option<RowOrderMonitor>) {
        self.order_monitor = monitor;
    }

    /// Feeds one `Chunk::Row` to the active streaming [`RowOrderMonitor`], if any.
    // glue: DigestPacketSink per-row ChunkRow monotonicity hook
    pub fn observe_chunk_row(
        &mut self,
        row: Row<'_>,
        eval_ctx: &dyn EvalContext,
        type_ctx: &TypeContext,
    ) {
        if let Some(m) = self.order_monitor.as_mut() {
            m.observe_row(row, eval_ctx, type_ctx);
        }
    }

    /// Returns the protocol mode (`0 = text`, `1 = binary`).
    // glue: DigestPacketSink proto_mode accessor
    pub const fn proto_mode(&self) -> u8 {
        self.proto_mode
    }

    /// Begins a `ResultSet` with `col_count` columns (`brief.md` §2.6.3).
    // glue: DigestPacketSink ResultSet column header start
    pub fn begin_result_set(&mut self, col_count: u32) {
        let mut col_hasher = Sha256::new();
        col_hasher.update([self.proto_mode]);
        col_hasher.update(col_count.to_le_bytes());

        if col_count == 0 {
            let col_digest: [u8; 32] = col_hasher.finalize().into();
            let mut ordered_hasher = Sha256::new();
            ordered_hasher.update([self.proto_mode]);
            ordered_hasher.update(col_digest);
            self.state = DigestSinkState::ResultSet(Box::new(ResultSetDigestState {
                col_hasher: None,
                expected_cols: 0,
                cols_seen: 0,
                col_digest,
                ordered_hasher: Some(ordered_hasher),
                unordered_acc: [0u64; 4],
                row_count: 0,
                warning_count: 0,
                sample_rows: Vec::new(),
                sample_bytes: 0,
                sample_truncated: false,
            }));
        } else {
            self.state = DigestSinkState::ResultSet(Box::new(ResultSetDigestState {
                col_hasher: Some(col_hasher),
                expected_cols: col_count,
                cols_seen: 0,
                col_digest: [0u8; 32],
                ordered_hasher: None,
                unordered_acc: [0u64; 4],
                row_count: 0,
                warning_count: 0,
                sample_rows: Vec::new(),
                sample_bytes: 0,
                sample_truncated: false,
            }));
        }
    }

    /// Feeds one logical `ColumnDefinition41` payload (without 4-byte MySQL packet header).
    // glue: DigestPacketSink column definition feeder
    pub fn push_column(&mut self, col_payload: &[u8]) {
        let DigestSinkState::ResultSet(rs) = &mut self.state else {
            return;
        };
        if let Some(h) = rs.col_hasher.as_mut() {
            let len_u32 = u32::try_from(col_payload.len()).unwrap_or(u32::MAX);
            h.update(len_u32.to_le_bytes());
            h.update(col_payload);
            rs.cols_seen = rs.cols_seen.saturating_add(1);
            if rs.cols_seen >= rs.expected_cols {
                let finished = rs.col_hasher.take().expect("checked Some");
                rs.col_digest = finished.finalize().into();
                let mut oh = Sha256::new();
                oh.update([self.proto_mode]);
                oh.update(rs.col_digest);
                rs.ordered_hasher = Some(oh);
            }
        }
    }

    /// Feeds one logical row payload (without 4-byte physical headers and already reassembled
    /// across any `> 16 MiB` packet splits).
    // glue: DigestPacketSink streaming row feeder
    pub fn push_row(&mut self, row_payload: &[u8]) {
        let DigestSinkState::ResultSet(rs) = &mut self.state else {
            return;
        };

        // Guard against callers pushing rows if fewer columns than declared arrived.
        if rs.ordered_hasher.is_none() {
            if let Some(h) = rs.col_hasher.take() {
                rs.col_digest = h.finalize().into();
            }
            let mut oh = Sha256::new();
            oh.update([self.proto_mode]);
            oh.update(rs.col_digest);
            rs.ordered_hasher = Some(oh);
        }

        let len_le = u32::try_from(row_payload.len())
            .unwrap_or(u32::MAX)
            .to_le_bytes();

        // 1. Ordered chain digest.
        if let Some(oh) = rs.ordered_hasher.as_mut() {
            oh.update(len_le);
            oh.update(row_payload);
        }

        // 2. Four-lane 64-bit wrapping-add multiset digest (commutative, duplicate-safe).
        let mut row_hasher = Sha256::new();
        row_hasher.update(len_le);
        row_hasher.update(row_payload);
        let r = row_hasher.finalize();
        for (k, acc) in rs.unordered_acc.iter_mut().enumerate() {
            let lane = u64::from_le_bytes(r[k * 8..(k + 1) * 8].try_into().expect("8 bytes"));
            *acc = acc.wrapping_add(lane);
        }

        rs.row_count = rs.row_count.saturating_add(1);

        // 3. Bounded diagnostic sample capture (<= 5 rows and <= 4 KiB aggregate).
        if rs.sample_rows.len() < SHADOW_MAX_SAMPLE_ROWS
            && rs.sample_bytes < SHADOW_MAX_SAMPLE_BYTES
        {
            let remaining = SHADOW_MAX_SAMPLE_BYTES - rs.sample_bytes;
            if row_payload.len() <= remaining {
                rs.sample_bytes += row_payload.len();
                rs.sample_rows.push(row_payload.to_vec());
            } else {
                rs.sample_bytes = SHADOW_MAX_SAMPLE_BYTES;
                rs.sample_rows.push(row_payload[..remaining].to_vec());
                rs.sample_truncated = true;
            }
        } else {
            rs.sample_truncated = true;
        }
    }

    /// Finalizes the terminating EOF / OK-EOF packet of a `ResultSet`, recording its
    /// `warning_count` (`ClientDeprecateEOF` on/off agnostic).
    // glue: DigestPacketSink ResultSet terminator
    pub fn finish_result_set(&mut self, warning_count: u16) {
        if let DigestSinkState::ResultSet(rs) = &mut self.state {
            rs.warning_count = warning_count;
        }
    }

    /// Records a standalone MySQL OK packet (`affected_rows`, `warning_count`; no `last_insert_id`).
    // glue: DigestPacketSink OK packet recorder
    pub fn record_ok(&mut self, affected_rows: u64, warning_count: u16) {
        self.state = DigestSinkState::Ok {
            affected_rows,
            warning_count,
        };
    }

    /// Records a MySQL ERR packet (`err_code`, `sql_state`, `err_msg`).
    ///
    /// If a `ResultSet` was already in progress (mid-stream `ERR (0xff)` transition per
    /// `brief.md` §2.6.3), discards the partial `ResultSet` digest and transitions cleanly to
    /// `result_kind = 3 (ERR)`.
    // glue: DigestPacketSink ERR packet recorder (including mid-stream ResultSet -> ERR)
    pub fn record_error(&mut self, err_code: u16, sql_state: [u8; 5], err_msg: &[u8]) {
        self.state = DigestSinkState::Err {
            err_code,
            sql_state,
            err_msg_digest: digest_error_message(err_msg),
            err_msg: err_msg.to_vec(),
        };
    }

    /// Finalizes the sink into a [`ShadowDigestOutput`] containing the exact [`WireDigest`].
    // glue: DigestPacketSink finalizer
    pub fn finalize(self) -> ShadowDigestOutput {
        let proto_mode = self.proto_mode;
        let param_types = self.param_types;
        let bound_params = self.bound_params;
        let (order_checked, order_violated, first_order_violation_row) =
            match self.order_monitor.as_ref() {
                Some(m) => (m.is_checked(), m.is_violated(), m.first_violation_row()),
                None => (false, false, None),
            };
        match self.state {
            DigestSinkState::Empty => ShadowDigestOutput {
                digest: WireDigest {
                    proto_mode,
                    result_kind: SHADOW_RESULT_KIND_OK,
                    ..WireDigest::default()
                },
                sample_rows: Vec::new(),
                sample_truncated: false,
                err_msg: None,
                order_checked: false,
                order_violated: false,
                first_order_violation_row: None,
                param_types,
                bound_params,
            },
            DigestSinkState::Ok {
                affected_rows,
                warning_count,
            } => ShadowDigestOutput {
                digest: WireDigest {
                    proto_mode,
                    result_kind: SHADOW_RESULT_KIND_OK,
                    affected_rows,
                    warning_count,
                    ..WireDigest::default()
                },
                sample_rows: Vec::new(),
                sample_truncated: false,
                err_msg: None,
                order_checked: false,
                order_violated: false,
                first_order_violation_row: None,
                param_types,
                bound_params,
            },
            DigestSinkState::ResultSet(rs) => {
                let ResultSetDigestState {
                    col_hasher,
                    mut col_digest,
                    ordered_hasher,
                    unordered_acc,
                    row_count,
                    warning_count,
                    sample_rows,
                    sample_truncated,
                    ..
                } = *rs;
                if let Some(h) = col_hasher {
                    col_digest = h.finalize().into();
                }
                let mut oh = ordered_hasher.unwrap_or_else(|| {
                    let mut h = Sha256::new();
                    h.update([proto_mode]);
                    h.update(col_digest);
                    h
                });
                oh.update(row_count.to_le_bytes());
                let ordered_digest: [u8; 32] = oh.finalize().into();

                let mut unordered_digest = [0u8; 32];
                for (k, acc) in unordered_acc.iter().enumerate() {
                    unordered_digest[k * 8..(k + 1) * 8].copy_from_slice(&acc.to_le_bytes());
                }

                ShadowDigestOutput {
                    digest: WireDigest {
                        proto_mode,
                        result_kind: SHADOW_RESULT_KIND_RESULT_SET,
                        col_digest,
                        ordered_digest,
                        unordered_digest,
                        row_count,
                        warning_count,
                        ..WireDigest::default()
                    },
                    sample_rows,
                    sample_truncated,
                    err_msg: None,
                    order_checked,
                    order_violated,
                    first_order_violation_row,
                    param_types,
                    bound_params,
                }
            }
            DigestSinkState::Err {
                err_code,
                sql_state,
                err_msg_digest,
                err_msg,
            } => ShadowDigestOutput {
                digest: WireDigest {
                    proto_mode,
                    result_kind: SHADOW_RESULT_KIND_ERR,
                    err_code,
                    sql_state,
                    err_msg_digest,
                    ..WireDigest::default()
                },
                sample_rows: Vec::new(),
                sample_truncated: false,
                err_msg: Some(err_msg),
                order_checked: false,
                order_violated: false,
                first_order_violation_row: None,
                param_types,
                bound_params,
            },
        }
    }
}

/// Complete post-execution bundle passed to [`ShadowCompareHandler`] after `COM_SHADOW_EXEC`.
#[derive(Debug)]
pub struct ShadowExecInput {
    pub conn_id: u64,
    pub header: ShadowEnvelopeHeader,
    pub actual: WireDigest,
    pub sample_rows: Vec<Vec<u8>>,
    pub sample_truncated: bool,
    pub actual_err: Option<Error>,
    pub actual_err_msg: Option<Vec<u8>>,
    pub external_report: Option<ExternalReadReport>,
    pub physical_plan: Option<PhysicalPlanRef>,
    pub raw_sql: String,
    pub elapsed: Duration,
    pub redact_mode: String,
    /// `true` if the streaming [`RowOrderMonitor`] inspected all streamed output rows.
    pub order_checked: bool,
    /// `true` if the streaming [`RowOrderMonitor`] detected an adjacent-row monotonicity violation.
    pub order_violated: bool,
    /// 0-based index of the first row that violated monotonicity, if any.
    pub first_order_violation_row: Option<u64>,
    /// Binary parameter type bytes from `COM_STMT_EXECUTE` (empty for text `COM_QUERY`).
    pub param_types: Vec<u8>,
    /// Redacted parameter previews from `COM_STMT_EXECUTE` (empty for text `COM_QUERY`).
    pub bound_params_redacted: Vec<String>,
}

/// Compact verdict returned by [`ShadowCompareHandler`] for the `COM_SHADOW_EXEC` OK packet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowExecOutcome {
    pub verdict_label: String,
}

impl ShadowExecOutcome {
    /// Formats the compact OK info message (`shadow:<verdict>`).
    // glue: COM_SHADOW_EXEC OK info message formatter
    pub fn ok_info_message(&self) -> String {
        format!("shadow:{}", self.verdict_label)
    }
}

/// Pluggable comparator/observer hook invoked by `ClientConn` on every `COM_SHADOW_EXEC`.
pub trait ShadowCompareHandler: Send + Sync {
    /// Classifies and records one shadow execution, returning its compact verdict label.
    // glue: shadow comparison hook trait method
    fn on_shadow_exec(&self, input: ShadowExecInput) -> ShadowExecOutcome;
}

/// Built-in digest-level fallback verdict used when no plan-aware [`ShadowCompareHandler`] is
/// registered on `Server`.
// glue: default wire-digest shadow verdict classifier
pub fn default_shadow_digest_verdict(input: &ShadowExecInput) -> ShadowExecOutcome {
    let expected = &input.header.expected;
    let actual = &input.actual;

    // Exact error parity (`both_error`) takes precedence over external read-TS skip reasons
    // (e.g. a genuinely nonexistent table/column returning identical 1146/1054 on both Go and
    // tidb-rs must not be hidden as `skipped_schema_lag`).
    if actual.result_kind == SHADOW_RESULT_KIND_ERR
        && expected.result_kind == SHADOW_RESULT_KIND_ERR
        && actual.err_code == expected.err_code
        && actual.sql_state == expected.sql_state
        && actual.err_msg_digest == expected.err_msg_digest
    {
        return ShadowExecOutcome {
            verdict_label: "both_error".to_owned(),
        };
    }

    if let Some(report) = input.external_report {
        match report.classification {
            ExternalReadClassification::MismatchPlanKvUnderZeroTs => {
                return ShadowExecOutcome {
                    verdict_label: "mismatch_plan_kv_under_zero_ts".to_owned(),
                };
            }
            ExternalReadClassification::SkippedGc { .. } => {
                return ShadowExecOutcome {
                    verdict_label: "skipped_gc".to_owned(),
                };
            }
            ExternalReadClassification::SkippedSchemaDrift { .. } => {
                return ShadowExecOutcome {
                    verdict_label: "skipped_schema_drift".to_owned(),
                };
            }
            ExternalReadClassification::SkippedSchemaLag { .. } => {
                return ShadowExecOutcome {
                    verdict_label: "skipped_schema_lag".to_owned(),
                };
            }
            ExternalReadClassification::Normal => {}
        }
    }

    // Both Pinned(ts) and ZeroNonKv(0) are deterministic (even when flags bit 0 is 0 for ts=0);
    // only UnpinnedFresh (MaxTS / fresh TSO) uses the unpinned verdict labels.
    let deterministic_ts = input.header.external_read_ts != ExternalReadTs::UnpinnedFresh;

    let is_unsupported_err = input.actual_err.as_ref().is_some_and(|err| {
        tidb_base::blocked::blocked_by(err).is_some()
            || is_shadow_unsupported_error(err)
            || tidb_executor::retry_guard::is_retry_unsafe_error(err)
    });

    let verdict = if actual.result_kind == SHADOW_RESULT_KIND_ERR {
        if expected.result_kind == SHADOW_RESULT_KIND_ERR {
            if actual.err_code == expected.err_code
                && actual.sql_state == expected.sql_state
                && actual.err_msg_digest == expected.err_msg_digest
            {
                "both_error"
            } else if expected.err_code == errno::ErrNotSupportedYet && is_unsupported_err {
                "unsupported"
            } else if actual.err_code == expected.err_code && actual.sql_state == expected.sql_state
            {
                "mismatch_err_msg"
            } else {
                "mismatch_err"
            }
        } else if is_unsupported_err {
            "unsupported"
        } else {
            "mismatch_err"
        }
    } else if input.external_report.is_none() {
        // Fail closed if execution produced a non-error result without going through the
        // new-stack external read-TS session path (never report a false match).
        "unsupported"
    } else if expected.result_kind == SHADOW_RESULT_KIND_ERR {
        "mismatch_err"
    } else if actual.result_kind != expected.result_kind {
        "mismatch_shape"
    } else if actual.result_kind == SHADOW_RESULT_KIND_OK {
        if actual.warning_count != expected.warning_count {
            "mismatch_warnings"
        } else if actual.affected_rows != expected.affected_rows {
            "mismatch_rows"
        } else if deterministic_ts {
            "match"
        } else {
            "match_unpinned"
        }
    } else if actual.col_digest != expected.col_digest {
        "mismatch_cols"
    } else if actual.warning_count != expected.warning_count {
        "mismatch_warnings"
    } else if actual.row_count != expected.row_count
        || actual.unordered_digest != expected.unordered_digest
    {
        if deterministic_ts {
            "mismatch_rows"
        } else {
            "mismatch_unpinned_maxts"
        }
    } else if actual.ordered_digest == expected.ordered_digest {
        if deterministic_ts {
            "match"
        } else {
            "match_unpinned"
        }
    } else {
        "tie_or_order_diff"
    };

    ShadowExecOutcome {
        verdict_label: verdict.to_owned(),
    }
}
