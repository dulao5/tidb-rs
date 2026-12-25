//! Coexistence adapter connecting `tidb-server`'s async driver traits (`IDriver`, `QueryCtx`,
//! `ResultSet`) to `poc-session::Session` and its VS1 [`crate::router::Router`].
//!
//! [`PocSessionCtx`] wraps [`crate::Session`] directly without opening a second
//! `tidb_session::Session`: `NewSession` owns the single `TiDBContext` shared by both the
//! router and `PocSessionCtx`. Statements routed to `Route::New` stream directly through
//! `TiDBContext -> TiDBResultSet`; statements handled by the PoC wrap their materialized
//! `tidb_mysql_protocol::ResultSet` in [`MaterializedResultSet`].

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::contextutil::{SQLWarn, WarnLevelWarning};
use tidb_base::mysql;
use tidb_base::tls::{TlsConnectionState, tls_cipher_to_string};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_expression::param::BinaryParam;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_mysql_protocol::{
    ColumnDef, ColumnType, ConnectionInfo, OkInfo, Response, ResultSet as PocResultSet,
    SessionHandler as _, SqlError, Value,
};
use tidb_parser::auth::UserIdentity;
use tidb_parser::gocharset::CharsetUTF8MB4;
use tidb_parser::types::FieldType;
use tidb_privilege::UserPrivileges;
use tidb_runtime::cancel::KillCancel;
use tidb_server::column::{Info, ResultEncoder, format_i64_ascii, format_u64_ascii};
use tidb_server::cursor::{CursorResultSet, CursorRowContainer};
use tidb_server::driver::{
    DirectRowSource, IDriver, PreparedStatement, QueryCtx, QueryStmt, ResultSet as ServerResultSet,
    TryDetachResult,
};
use tidb_server::driver_tidb::{PreparedStmtCore, TombstonePreparedStatement};
use tidb_server::dump;
use tidb_server::resultset::ResultSet as TiDBResultSet;
use tidb_server::util::append_format_float;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager, SessionMdlState, TxnInfoProvider};
use tidb_sessionctx::variable::tidb_defs::{DefMaxAllowedPacket, DefWaitTimeout};
use tidb_sessiontxn::{StmtErrorAction, StmtErrorHandlePoint, error_action};

/// Constructs a [`SqlError`] from a parser error on raw SQL bytes, preserving error code and
/// source text (inlined from `tidb_sql::ir::parse_error_bytes` so `server_driver` has no
/// production dependency on `tidb-sql`).
fn parse_error_bytes(sql: &[u8], e: &tidb_parser::ParseError) -> SqlError {
    let (code, msg) = tidb_parser::format_parse_error_parts_bytes(sql, e);
    SqlError::new(code, tidb_parser::go_utf8_replace_per_byte(&msg))
        .with_source_err(tidb_parser::format_parse_error_bytes(sql, e))
}
#[cfg(test)]
use tidb_types::datum::{self, Datum};
use tidb_types::enum_type::Enum;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::set_type::Set;

use crate::router::newstack::ClearGuards;
use crate::router::{Engine, StreamingOutcome};
use crate::{Factory, RouterGuard, Session};

const MATERIALIZED_BATCH_SIZE: usize = 1024;

/// Computes `(@@warning_count, @@error_count)` from a PoC warning list immediately after a
/// failing statement appends its error warning (expects at least one `WarnLevelError` entry).
pub(crate) fn poc_error_warning_counts(warnings: &[SQLWarn]) -> (i64, u16) {
    let warn_count = warnings.len() as i64;
    let raw_err_count = warnings
        .iter()
        .filter(|w| w.level == tidb_base::contextutil::WarnLevelError)
        .count();
    debug_assert!(
        raw_err_count >= 1,
        "poc_error_warning_counts called without an appended error warning"
    );
    let err_count = u16::try_from(raw_err_count).unwrap_or(u16::MAX).max(1);
    (warn_count, err_count)
}

/// Shared state surface implemented by [`PocSessionCtx`] (production) and in-process wire test
/// harnesses so the exact production adapter logic for error warnings, `StreamingOutcome`
/// dispatch, `COM_STMT_FETCH` clearing, `prepare_bytes` state sync, and `--new-stack=off` parse
/// errors runs under unit tests with zero duplicated adapter code (#628, #684).
trait PocAdapterParts {
    fn warnings_mut(&mut self) -> &mut Vec<SQLWarn>;
    fn prev_stmt_mut(&mut self) -> &mut crate::router::LastStmtInfo;
    fn default_vars_mut(&mut self) -> Option<&mut tidb_sessionctx::variable::session::SessionVars>;
    fn last_ok_mut(&mut self) -> &mut OkInfo;
    fn last_was_new_stack_mut(&mut self) -> &mut bool;
    fn router_mut(&mut self) -> Option<&mut crate::router::Router>;
    fn router_last_engine_is_new(&self) -> bool;
    /// The current `COM_STMT_PREPARE` failed in the parse of its text or the one-statement
    /// check ([`crate::parse_prepare_bytes`]), on whichever engine parsed it.
    fn prepare_text_failed(&self) -> bool;
}

/// Result of converting a [`StreamingOutcome`] through the shared production adapter.
enum StreamingAdapterAction {
    /// Return directly from `execute_stmt_inner` / `execute_prepared_stmt_ctx_ref`.
    Return(Option<Box<dyn ServerResultSet>>),
    /// Convert the PoC `Response` via `response_to_server_result`.
    PocResponse(Response),
}

/// Refreshes `prev_stmt` and (when active) `Router::last_stmt` / new-stack `SessionVars`
/// warning and error counts from the PoC warning list, preserving count parity when warnings
/// preceded a failing statement (#628).
fn sync_poc_warning_counts_after_error(ctx: &mut impl PocAdapterParts) {
    let (warn_count, err_count) = poc_error_warning_counts(ctx.warnings_mut());
    *ctx.last_ok_mut() = OkInfo::default();
    let prev = ctx.prev_stmt_mut();
    prev.warning_count = warn_count;
    prev.error_count = err_count;
    if let Some(router) = ctx.router_mut() {
        router.sync_poc_error_counts(warn_count, err_count);
    }
}

/// Appends a failed PoC statement's error warning to the PoC warning list (matching Go
/// `TiDBContext.ExecuteStmt` -> `stmtCtx.AppendError`, `#628`) and synchronizes
/// `@@warning_count` / `@@error_count` with the actual warning list.
fn record_poc_stmt_error_adapter(
    ctx: &mut impl PocAdapterParts,
    err: SqlError,
    already_pushed_parse_err: bool,
) -> Error {
    let base = sql_error_to_base(err);
    if !already_pushed_parse_err {
        ctx.warnings_mut().push(SQLWarn {
            level: tidb_base::contextutil::WarnLevelError.into(),
            err: base.clone(),
        });
    }
    sync_poc_warning_counts_after_error(ctx);
    base
}

/// Appends a failed router-owned (`Engine::Poc`, e.g. `--new-stack=strict` `1235` or admission
/// refusal) `tidb_base::Error` to the PoC warning list and synchronizes counts.
fn record_poc_base_error_adapter(ctx: &mut impl PocAdapterParts, err: &Error) {
    ctx.warnings_mut().push(SQLWarn {
        level: tidb_base::contextutil::WarnLevelError.into(),
        err: err.clone(),
    });
    sync_poc_warning_counts_after_error(ctx);
}

/// Shared production dispatch for [`StreamingOutcome`] used by both `execute_stmt_inner` and
/// `execute_prepared_stmt_ctx_ref`.
fn finish_streaming_outcome_adapter(
    ctx: &mut impl PocAdapterParts,
    outcome: StreamingOutcome,
    engine_is_new: bool,
) -> Result<StreamingAdapterAction, Error> {
    match outcome {
        StreamingOutcome::ResultSet(rs, guards) => {
            *ctx.last_was_new_stack_mut() = true;
            *ctx.last_ok_mut() = OkInfo::default();
            Ok(StreamingAdapterAction::Return(Some(Box::new(
                StreamingNewStackResultSet {
                    inner: rs,
                    router_finished: false,
                    _guards: guards,
                },
            ))))
        }
        StreamingOutcome::Ok => {
            *ctx.last_was_new_stack_mut() = true;
            *ctx.last_ok_mut() = OkInfo::default();
            Ok(StreamingAdapterAction::Return(None))
        }
        StreamingOutcome::Error(err) => {
            *ctx.last_was_new_stack_mut() = engine_is_new;
            *ctx.last_ok_mut() = OkInfo::default();
            if !engine_is_new {
                record_poc_base_error_adapter(ctx, &err);
            }
            Err(err)
        }
        StreamingOutcome::Poc(r) => {
            *ctx.last_was_new_stack_mut() = false;
            match r {
                Ok(resp) => Ok(StreamingAdapterAction::PocResponse(resp)),
                Err(e) => Err(record_poc_stmt_error_adapter(ctx, e, false)),
            }
        }
    }
}

/// Shared production `--new-stack=off` parse-error warning & count recording matching Go
/// `session.Parse` (`pkg/session/session.go:1583-1592`): preserves prior warnings, appends the
/// parse error, and increments `prev_stmt` counts.
fn record_off_mode_parse_error_adapter(
    ctx: &mut impl PocAdapterParts,
    conn_id: u64,
    session_alias: &str,
    redact_mode: &str,
    sql_for_log: &str,
    sqle: SqlError,
) -> Error {
    let wrapped = crate::router::log_and_wrap_parse_error(
        conn_id,
        session_alias,
        redact_mode,
        sql_for_log,
        sqle,
    );
    let err_warn = crate::router::parse_error_warn(&wrapped);
    ctx.warnings_mut().push(SQLWarn {
        level: tidb_base::contextutil::WarnLevelError.into(),
        err: err_warn,
    });
    let updated = crate::router::LastStmtInfo::from_parse_error(ctx.prev_stmt_mut(), true);
    *ctx.prev_stmt_mut() = updated;
    sql_error_to_base(wrapped)
}

/// Shared production post-`prepare_bytes` state sync: updates `last_was_new_stack` before `?`
/// error propagation and resets `last_ok` whenever `PREPARE` got past the parse of its text and
/// the one-statement check (Go `PrepareExec.Next`, `pkg/executor/prepared.go:118-126`, returns
/// from both before `ResetContextOfStmt`).
fn finish_prepare_bytes_adapter<T>(
    ctx: &mut impl PocAdapterParts,
    res: Result<T, SqlError>,
) -> Result<T, Error> {
    *ctx.last_was_new_stack_mut() = ctx.router_last_engine_is_new();
    // Decided by where the error came from, not by its code: any parse error (the lexer's
    // 1367 as much as the grammar's 1064) and 8115 keep the earlier statement's OK info.
    if res.is_ok() || !ctx.prepare_text_failed() {
        *ctx.last_ok_mut() = OkInfo::default();
    }
    res.map_err(sql_error_to_base)
}

/// Shared production `COM_STMT_FETCH` pre-lookup warning/count clearing matching Go
/// `clientConn.handleStmtFetch` (`pkg/server/conn_stmt.go:509-514`).
fn prepare_for_stmt_fetch_adapter(ctx: &mut impl PocAdapterParts) {
    ctx.warnings_mut().clear();
    let prev = ctx.prev_stmt_mut();
    prev.warning_count = 0;
    prev.error_count = 0;
    ctx.last_ok_mut().warnings = 0;
    if let Some(router) = ctx.router_mut() {
        router.clear_warnings_for_stmt_fetch();
    } else if let Some(vars) = ctx.default_vars_mut() {
        vars.start_time = tidb_base::gostd::time::now();
        vars.stmt_ctx().set_warnings(Vec::new());
        vars.sys_error_count = 0;
        vars.sys_warning_count = 0;
    }
}

/// Converts a PoC [`SqlError`] into a normalized [`tidb_base::Error`]:
/// - returns `source_err` untouched when the error originated from a Go-ported crate;
/// - synthesizes a registered `terror` error when `err.code` belongs to an `ErrClass` in
///   `ErrClassToMySQLCodes` (preserving exact RFC class + wire code: `1045`, `1146`, `1235`, etc.);
/// - otherwise wraps it via [`tidb_server::err::mysql_sql_error`] (`rfc_code = "mysql:<code>"`,
///   matching Go's `mysql.NewErr` / `originErr.(*mysql.SQLError)` path) so unregistered MySQL
///   codes such as `1792`, `1096`, `1243`, and `1065` preserve their exact code, SQLSTATE, and
///   message instead of degrading to `1105/HY000`.
pub fn sql_error_to_base(err: SqlError) -> Error {
    if let Some(src) = err.source_err {
        return src;
    }
    if let Some(class) = tidb_base::terror::class_for_mysql_code(err.code) {
        return class.synthesize(err.code, err.message);
    }
    tidb_server::err::mysql_sql_error(mysql::SQLError {
        code: err.code,
        message: err.message.into_bytes(),
        state: err.state.to_owned(),
    })
}

/// Converts a PoC [`ColumnDef`] to `tidb-server`'s [`Info`] metadata struct by move.
pub(crate) fn column_def_to_info_owned(col: ColumnDef) -> Info {
    let tp = match col.column_type {
        ColumnType::Decimal => mysql::TypeNewDecimal,
        ColumnType::NewDate => mysql::TypeDate,
        other => other as u8,
    };
    Info {
        schema: col.schema,
        table: col.table,
        org_table: col.org_table,
        name: col.name,
        raw_name: None,
        org_name: col.org_name,
        column_length: col.column_length,
        charset: col.charset,
        flag: col.flags,
        decimal: col.decimals,
        tp,
        default_value: None,
    }
}

/// Converts `prepare_bytes` column metadata to `tidb-server`'s [`Info`] vector: uses the
/// new stack's lossless `Vec<Info>` directly when available (`#582`, `#1028`), and falls back
/// to converting PoC `ColumnDef`s only for PoC-prepared statements.
fn prepare_columns_to_infos(
    info: &tidb_mysql_protocol::PreparedInfo,
    column_infos: Option<Vec<Info>>,
) -> Vec<Info> {
    match column_infos {
        Some(cols) => cols,
        None => info.columns.iter().map(column_def_to_info).collect(),
    }
}

/// Converts a PoC [`ColumnDef`] to `tidb-server`'s [`Info`] metadata struct.
fn column_def_to_info(col: &ColumnDef) -> Info {
    let tp = match col.column_type {
        ColumnType::Decimal => mysql::TypeNewDecimal,
        ColumnType::NewDate => mysql::TypeDate,
        other => other as u8,
    };
    Info {
        schema: col.schema.clone(),
        table: col.table.clone(),
        org_table: col.org_table.clone(),
        name: col.name.clone(),
        raw_name: None,
        org_name: col.org_name.clone(),
        column_length: col.column_length,
        charset: col.charset,
        flag: col.flags,
        decimal: col.decimals,
        tp,
        default_value: None,
    }
}

/// Builds a `FieldType` suitable for `Chunk` column storage from a protocol [`Info`].
fn info_to_field_type(info: &Info) -> FieldType {
    let mut ft = tidb_types::field_type::new_field_type(info.tp);
    ft.set_flag(usize::from(info.flag));
    ft.set_decimal(isize::from(info.decimal));
    ft
}

/// Appends one PoC [`Value`] cell into `chunk` column `col_idx` described by `info`.
fn append_poc_value(
    chunk: &mut Chunk,
    col_idx: usize,
    info: &Info,
    val: &Value,
) -> Result<(), Error> {
    if matches!(val, Value::Null) || info.tp == mysql::TypeNull {
        chunk.append_null(col_idx);
        return Ok(());
    }
    match info.tp {
        mysql::TypeTiny
        | mysql::TypeShort
        | mysql::TypeInt24
        | mysql::TypeLong
        | mysql::TypeYear => {
            let v = match *val {
                Value::Int(i) => i,
                Value::UInt(u) => u as i64,
                _ => {
                    return Err(tidb_server::err::ErrInvalidType.clone());
                }
            };
            chunk.append_int64(col_idx, v);
        }
        mysql::TypeLonglong => {
            if mysql::has_unsigned_flag(usize::from(info.flag)) {
                let u = match *val {
                    Value::UInt(u) => u,
                    Value::Int(i) => i as u64,
                    _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                };
                chunk.append_uint64(col_idx, u);
            } else {
                let i = match *val {
                    Value::Int(i) => i,
                    Value::UInt(u) => u as i64,
                    _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                };
                chunk.append_int64(col_idx, i);
            }
        }
        mysql::TypeFloat => {
            let f = match *val {
                Value::Float(f) => f,
                Value::Double(d) => d as f32,
                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
            };
            chunk.append_float32(col_idx, f);
        }
        mysql::TypeDouble => {
            let d = match *val {
                Value::Double(d) => d,
                Value::Float(f) => f64::from(f),
                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
            };
            chunk.append_float64(col_idx, d);
        }
        mysql::TypeNewDecimal => {
            let s = match val {
                Value::Decimal(s) => s.as_bytes(),
                Value::Bytes(b) => b.as_slice(),
                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
            };
            let mut dec = MyDecimal::default();
            let _ = dec.from_string(s);
            chunk.append_my_decimal(col_idx, &dec);
        }
        mysql::TypeDate | mysql::TypeDatetime | mysql::TypeTimestamp => {
            let Value::DateTime(dt) = *val else {
                return Err(tidb_server::err::ErrInvalidType.clone());
            };
            let ct = tidb_types::time::from_date(
                dt.year as isize,
                isize::from(dt.month),
                isize::from(dt.day),
                isize::from(dt.hour),
                isize::from(dt.minute),
                isize::from(dt.second),
                dt.microsecond as isize,
            );
            let fsp = if info.decimal == mysql::NotFixedDec as u8 {
                0
            } else {
                isize::from(info.decimal)
            };
            chunk.append_time(col_idx, tidb_types::time::new_time(ct, info.tp, fsp));
        }
        mysql::TypeDuration => {
            let Value::Time(dur) = *val else {
                return Err(tidb_server::err::ErrInvalidType.clone());
            };
            let total_ns = (i64::from(dur.hours) * 3600
                + i64::from(dur.minutes) * 60
                + i64::from(dur.seconds))
                * 1_000_000_000
                + i64::from(dur.microseconds) * 1_000;
            let signed = if dur.negative { -total_ns } else { total_ns };
            let fsp = if info.decimal == mysql::NotFixedDec as u8 {
                0
            } else {
                isize::from(info.decimal)
            };
            chunk.append_duration(
                col_idx,
                tidb_types::time::Duration {
                    duration: signed,
                    fsp,
                },
            );
        }
        mysql::TypeEnum => {
            let Value::Bytes(b) = val else {
                return Err(tidb_server::err::ErrInvalidType.clone());
            };
            chunk.append_enum(
                col_idx,
                &Enum {
                    name: b.clone(),
                    value: 0,
                },
            );
        }
        mysql::TypeSet => {
            let Value::Bytes(b) = val else {
                return Err(tidb_server::err::ErrInvalidType.clone());
            };
            chunk.append_set(
                col_idx,
                &Set {
                    name: b.clone(),
                    value: 0,
                },
            );
        }
        mysql::TypeJSON => {
            let Value::Bytes(b) = val else {
                return Err(tidb_server::err::ErrInvalidType.clone());
            };
            let j = tidb_types::json::parse_binary_json_from_string(b)?;
            chunk.append_json(col_idx, &j);
        }
        mysql::TypeVarchar
        | mysql::TypeVarString
        | mysql::TypeString
        | mysql::TypeBit
        | mysql::TypeTinyBlob
        | mysql::TypeMediumBlob
        | mysql::TypeLongBlob
        | mysql::TypeBlob
        | mysql::TypeGeometry => {
            let bytes: &[u8] = match val {
                Value::Bytes(b) => b.as_slice(),
                Value::Decimal(s) => s.as_bytes(),
                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
            };
            chunk.append_bytes(col_idx, bytes);
        }
        _ => return Err(tidb_server::err::ErrInvalidType.clone()),
    }
    Ok(())
}

/// [`ServerResultSet`] backed by a materialized PoC [`PocResultSet`].
///
/// Supports direct wire-packet serialization via [`DirectRowSource`] without intermediate
/// `Chunk` allocation, and falls back to sized `Chunk` batches when consumed directly.
pub struct MaterializedResultSet {
    infos: Vec<Info>,
    field_types: Option<Vec<FieldType>>,
    rows: Vec<Vec<Value>>,
    cursor: usize,
    closed: bool,
}

impl MaterializedResultSet {
    /// Wraps a materialized PoC result set for `ClientConn::write_result_set`.
    pub fn new(rs: PocResultSet) -> Self {
        let infos = rs
            .columns
            .into_iter()
            .map(column_def_to_info_owned)
            .collect();
        Self {
            infos,
            field_types: None,
            rows: rs.rows,
            cursor: 0,
            closed: false,
        }
    }

    fn ensure_field_types(&mut self) -> &[FieldType] {
        self.field_types
            .get_or_insert_with(|| self.infos.iter().map(info_to_field_type).collect())
    }
}

impl DirectRowSource for MaterializedResultSet {
    fn columns(&self) -> &[Info] {
        &self.infos
    }

    fn num_rows(&self) -> usize {
        if self.closed { 0 } else { self.rows.len() }
    }

    fn write_row(
        &self,
        row_idx: usize,
        binary: bool,
        buffer: &mut Vec<u8>,
        encoder: Option<&mut ResultEncoder>,
    ) -> Result<(), Error> {
        let row = &self.rows[row_idx];
        let mut own;
        let d = match encoder {
            Some(d) => d,
            None => {
                own = ResultEncoder::new(CharsetUTF8MB4);
                &mut own
            }
        };
        if binary {
            buffer.push(mysql::OKHeader);
            let null_bitmap_off = buffer.len();
            let num_bytes4_null = (self.infos.len() + 7 + 2) / 8;
            buffer.resize(buffer.len() + num_bytes4_null, 0);
            for (i, (col, val)) in self.infos.iter().zip(row.iter()).enumerate() {
                if matches!(val, Value::Null) || col.tp == mysql::TypeNull {
                    let byte_pos = (i + 2) / 8;
                    let bit_pos = ((i + 2) % 8) as u8;
                    buffer[null_bitmap_off + byte_pos] |= 1 << bit_pos;
                    continue;
                }
                match col.tp {
                    mysql::TypeTiny => {
                        let v = match *val {
                            Value::Int(i) => i,
                            Value::UInt(u) => u as i64,
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        buffer.push(v as u8);
                    }
                    mysql::TypeShort | mysql::TypeYear => {
                        let v = match *val {
                            Value::Int(i) => i,
                            Value::UInt(u) => u as i64,
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        dump::uint16(buffer, v as u16);
                    }
                    mysql::TypeInt24 | mysql::TypeLong => {
                        let v = match *val {
                            Value::Int(i) => i,
                            Value::UInt(u) => u as i64,
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        dump::uint32(buffer, v as u32);
                    }
                    mysql::TypeLonglong => {
                        let u = match *val {
                            Value::UInt(u) => u,
                            Value::Int(i) => i as u64,
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        dump::uint64(buffer, u);
                    }
                    mysql::TypeFloat => {
                        let f = match *val {
                            Value::Float(f) => f,
                            Value::Double(d) => d as f32,
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        dump::uint32(buffer, f.to_bits());
                    }
                    mysql::TypeDouble => {
                        let d_val = match *val {
                            Value::Double(d) => d,
                            Value::Float(f) => f64::from(f),
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        dump::uint64(buffer, d_val.to_bits());
                    }
                    mysql::TypeNewDecimal => {
                        let s = match val {
                            Value::Decimal(s) => s.as_bytes(),
                            Value::Bytes(b) => b.as_slice(),
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        let mut dec = MyDecimal::default();
                        let _ = dec.from_string(s);
                        dump::length_encoded_string(buffer, dec.string().as_bytes());
                    }
                    mysql::TypeString
                    | mysql::TypeVarString
                    | mysql::TypeVarchar
                    | mysql::TypeBit
                    | mysql::TypeTinyBlob
                    | mysql::TypeMediumBlob
                    | mysql::TypeLongBlob
                    | mysql::TypeBlob => {
                        let bytes: &[u8] = match val {
                            Value::Bytes(b) => b.as_slice(),
                            Value::Decimal(s) => s.as_bytes(),
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        d.update_data_encoding(col.charset);
                        dump::length_encoded_string(buffer, &d.encode_data(bytes));
                    }
                    mysql::TypeDate | mysql::TypeDatetime | mysql::TypeTimestamp => {
                        let Value::DateTime(dt) = *val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        let ct = tidb_types::time::from_date(
                            dt.year as isize,
                            isize::from(dt.month),
                            isize::from(dt.day),
                            isize::from(dt.hour),
                            isize::from(dt.minute),
                            isize::from(dt.second),
                            dt.microsecond as isize,
                        );
                        let fsp = if col.decimal == mysql::NotFixedDec as u8 {
                            0
                        } else {
                            isize::from(col.decimal)
                        };
                        dump::binary_date_time(buffer, tidb_types::time::new_time(ct, col.tp, fsp));
                    }
                    mysql::TypeDuration => {
                        let Value::Time(dur) = *val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        let total_ns = (i64::from(dur.hours) * 3600
                            + i64::from(dur.minutes) * 60
                            + i64::from(dur.seconds))
                            * 1_000_000_000
                            + i64::from(dur.microseconds) * 1_000;
                        let signed = if dur.negative { -total_ns } else { total_ns };
                        buffer.extend_from_slice(&dump::binary_time(signed));
                    }
                    mysql::TypeEnum => {
                        let Value::Bytes(b) = val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        d.update_data_encoding(col.charset);
                        let e = Enum {
                            name: b.clone(),
                            value: 0,
                        };
                        dump::length_encoded_string(buffer, &d.encode_data(&e.string()));
                    }
                    mysql::TypeSet => {
                        let Value::Bytes(b) = val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        d.update_data_encoding(col.charset);
                        let s = Set {
                            name: b.clone(),
                            value: 0,
                        };
                        dump::length_encoded_string(buffer, &d.encode_data(&s.string()));
                    }
                    mysql::TypeJSON => {
                        let Value::Bytes(b) = val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        let j = tidb_types::json::parse_binary_json_from_string(b)?;
                        d.update_data_encoding(mysql::DefaultCollationID as u16);
                        dump::length_encoded_string(buffer, &d.encode_data(&j.string()));
                    }
                    _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                }
            }
        } else {
            let mut tmp: Vec<u8> = Vec::new();
            let mut int_buf = [0u8; 24];
            for (col, val) in self.infos.iter().zip(row.iter()) {
                if matches!(val, Value::Null) || col.tp == mysql::TypeNull {
                    buffer.push(0xfb);
                    continue;
                }
                match col.tp {
                    mysql::TypeTiny | mysql::TypeShort | mysql::TypeInt24 | mysql::TypeLong => {
                        let v = match *val {
                            Value::Int(i) => i,
                            Value::UInt(u) => u as i64,
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        dump::length_encoded_string(buffer, format_i64_ascii(&mut int_buf, v));
                    }
                    mysql::TypeYear => {
                        let year = match *val {
                            Value::Int(i) => i,
                            Value::UInt(u) => u as i64,
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        if year == 0 {
                            dump::length_encoded_string(buffer, b"0000");
                        } else {
                            dump::length_encoded_string(
                                buffer,
                                format_i64_ascii(&mut int_buf, year),
                            );
                        }
                    }
                    mysql::TypeLonglong => {
                        if mysql::has_unsigned_flag(usize::from(col.flag)) {
                            let u = match *val {
                                Value::UInt(u) => u,
                                Value::Int(i) => i as u64,
                                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                            };
                            dump::length_encoded_string(buffer, format_u64_ascii(&mut int_buf, u));
                        } else {
                            let i = match *val {
                                Value::Int(i) => i,
                                Value::UInt(u) => u as i64,
                                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                            };
                            dump::length_encoded_string(buffer, format_i64_ascii(&mut int_buf, i));
                        }
                    }
                    mysql::TypeFloat => {
                        let f = match *val {
                            Value::Float(f) => f,
                            Value::Double(d) => d as f32,
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        let mut prec = -1;
                        if col.decimal > 0
                            && isize::from(col.decimal) != mysql::NotFixedDec
                            && col.table.is_empty()
                        {
                            prec = isize::from(col.decimal);
                        }
                        tmp.clear();
                        append_format_float(&mut tmp, f64::from(f), prec, 32);
                        dump::length_encoded_string(buffer, &tmp);
                    }
                    mysql::TypeDouble => {
                        let d_val = match *val {
                            Value::Double(d) => d,
                            Value::Float(f) => f64::from(f),
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        let mut prec = tidb_types::field_type::UnspecifiedLength;
                        if col.decimal > 0
                            && isize::from(col.decimal) != mysql::NotFixedDec
                            && col.table.is_empty()
                        {
                            prec = isize::from(col.decimal);
                        }
                        tmp.clear();
                        append_format_float(&mut tmp, d_val, prec, 64);
                        dump::length_encoded_string(buffer, &tmp);
                    }
                    mysql::TypeNewDecimal => {
                        let s = match val {
                            Value::Decimal(s) => s.as_bytes(),
                            Value::Bytes(b) => b.as_slice(),
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        let mut dec = MyDecimal::default();
                        let _ = dec.from_string(s);
                        dump::length_encoded_string(buffer, dec.string().as_bytes());
                    }
                    mysql::TypeString
                    | mysql::TypeVarString
                    | mysql::TypeVarchar
                    | mysql::TypeBit
                    | mysql::TypeTinyBlob
                    | mysql::TypeMediumBlob
                    | mysql::TypeLongBlob
                    | mysql::TypeBlob => {
                        let bytes: &[u8] = match val {
                            Value::Bytes(b) => b.as_slice(),
                            Value::Decimal(s) => s.as_bytes(),
                            _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                        };
                        d.update_data_encoding(col.charset);
                        dump::length_encoded_string(buffer, &d.encode_data(bytes));
                    }
                    mysql::TypeDate | mysql::TypeDatetime | mysql::TypeTimestamp => {
                        let Value::DateTime(dt) = *val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        let ct = tidb_types::time::from_date(
                            dt.year as isize,
                            isize::from(dt.month),
                            isize::from(dt.day),
                            isize::from(dt.hour),
                            isize::from(dt.minute),
                            isize::from(dt.second),
                            dt.microsecond as isize,
                        );
                        let fsp = if col.decimal == mysql::NotFixedDec as u8 {
                            0
                        } else {
                            isize::from(col.decimal)
                        };
                        dump::length_encoded_string(
                            buffer,
                            &tidb_types::time::new_time(ct, col.tp, fsp).string(),
                        );
                    }
                    mysql::TypeDuration => {
                        let Value::Time(dur) = *val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        let total_ns = (i64::from(dur.hours) * 3600
                            + i64::from(dur.minutes) * 60
                            + i64::from(dur.seconds))
                            * 1_000_000_000
                            + i64::from(dur.microseconds) * 1_000;
                        let signed = if dur.negative { -total_ns } else { total_ns };
                        let t_dur = tidb_types::time::Duration {
                            duration: signed,
                            fsp: isize::from(col.decimal),
                        };
                        dump::length_encoded_string(buffer, &t_dur.string());
                    }
                    mysql::TypeEnum => {
                        let Value::Bytes(b) = val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        d.update_data_encoding(col.charset);
                        let e = Enum {
                            name: b.clone(),
                            value: 0,
                        };
                        dump::length_encoded_string(buffer, &d.encode_data(&e.string()));
                    }
                    mysql::TypeSet => {
                        let Value::Bytes(b) = val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        d.update_data_encoding(col.charset);
                        let s = Set {
                            name: b.clone(),
                            value: 0,
                        };
                        dump::length_encoded_string(buffer, &d.encode_data(&s.string()));
                    }
                    mysql::TypeJSON => {
                        let Value::Bytes(b) = val else {
                            return Err(tidb_server::err::ErrInvalidType.clone());
                        };
                        let j = tidb_types::json::parse_binary_json_from_string(b)?;
                        d.update_data_encoding(mysql::DefaultCollationID as u16);
                        dump::length_encoded_string(buffer, &d.encode_data(&j.string()));
                    }
                    _ => return Err(tidb_server::err::ErrInvalidType.clone()),
                }
            }
        }
        Ok(())
    }

    fn clear_closed(&mut self) {
        self.closed = true;
        self.rows.clear();
    }
}

#[async_trait]
impl ServerResultSet for MaterializedResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        let cap = self.rows.len().clamp(1, MATERIALIZED_BATCH_SIZE);
        let fts = self.ensure_field_types();
        Ok(new_chunk_with_capacity(fts, cap))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.closed || self.cursor >= self.rows.len() {
            return Ok(());
        }
        let end = (self.cursor + MATERIALIZED_BATCH_SIZE).min(self.rows.len());
        for row in &self.rows[self.cursor..end] {
            for (col_idx, (info, val)) in self.infos.iter().zip(row.iter()).enumerate() {
                append_poc_value(req, col_idx, info, val)?;
            }
        }
        self.cursor = end;
        Ok(())
    }

    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.closed = true;
        self.rows.clear();
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.infos)
    }

    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self.ensure_field_types().to_vec())
    }

    fn as_direct_row_source(&mut self) -> Option<&mut dyn DirectRowSource> {
        Some(self)
    }
}

/// Streaming [`ServerResultSet`] wrapper over the new stack's [`TiDBResultSet`] that finalizes
/// router state (`Router::finish_streaming_new`) on `finish`/`close` and unconditionally releases
/// autocommit `StartTsGuard`s via [`ClearGuards`] on `Drop`.
struct StreamingNewStackResultSet {
    inner: TiDBResultSet,
    router_finished: bool,
    _guards: Option<ClearGuards>,
}

impl StreamingNewStackResultSet {
    fn finish_router_once(&mut self, ctx: &mut dyn QueryCtx) {
        if !self.router_finished {
            self.router_finished = true;
            if let Some(poc_ctx) = ctx.as_any_mut().downcast_mut::<PocSessionCtx>() {
                poc_ctx.finish_streaming_new();
            }
            #[cfg(test)]
            if let Some(test_ctx) = ctx.as_any_mut().downcast_mut::<tests::TestDualStackCtx>() {
                test_ctx.router.finish_streaming_new(&mut test_ctx.poc);
            }
            #[cfg(test)]
            if let Some(pctx) = ctx.as_any_mut().downcast_mut::<tests::ParityCtx>()
                && let Some(router) = pctx.router.as_mut()
            {
                router.finish_streaming_new(&mut pctx.poc);
            }
        }
    }
}

#[async_trait]
impl ServerResultSet for StreamingNewStackResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        self.inner.new_chunk()
    }

    fn reuse_or_new_chunk(&mut self, cached: &mut Option<Chunk>) -> Result<Chunk, Error> {
        self.inner.reuse_or_new_chunk(cached)
    }

    async fn next(&mut self, ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        ServerResultSet::next(&mut self.inner, ctx, req).await
    }

    async fn finish(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let res = ServerResultSet::finish(&mut self.inner, ctx).await;
        self.finish_router_once(ctx);
        res
    }

    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        let res = ServerResultSet::close(&mut self.inner, ctx).await;
        self.finish_router_once(ctx);
        self._guards = None;
        res
    }

    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    fn columns<'a>(&'a mut self, ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        ServerResultSet::columns(&mut self.inner, ctx)
    }

    fn field_types(&mut self, ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        ServerResultSet::field_types(&mut self.inner, ctx)
    }

    fn on_fetch_returned(&mut self, ctx: &mut dyn QueryCtx) {
        ServerResultSet::on_fetch_returned(&mut self.inner, ctx);
    }

    async fn try_detach(&mut self, ctx: &mut dyn QueryCtx) -> Result<TryDetachResult, Error> {
        let res = ServerResultSet::try_detach(&mut self.inner, ctx).await?;
        if matches!(
            res,
            TryDetachResult::Detached(_) | TryDetachResult::DetachedFinishFailed(_)
        ) {
            self.finish_router_once(ctx);
            self._guards = None;
        }
        Ok(res)
    }
}

/// The command metrics of `clientConn.addMetrics` (`query_total`, the handling time, RPC count
/// and processed keys by the statement's `sql_type`), read from the new session's statement
/// context when routed, or from the PoC's last statement label (`fallback_sql_type`) when
/// `--new-stack=off` (matching Go `pkg/server/conn.go:1293-1301`).
// glue: the body of PocSessionCtx::try_add_metrics (clientConn.addMetrics over the routed session)
pub(crate) fn add_command_metrics(
    session: Option<&tidb_session::Session>,
    fallback_sql_type: Option<&str>,
    cmd: u8,
    cost: Duration,
    err: Option<&Error>,
) {
    if let Some(se) = session {
        let vars = se.vars();
        let rg = if vars.resource_group_name.is_empty() {
            tidb_metrics::DEFAULT_RESOURCE_GROUP
        } else {
            vars.resource_group_name.as_str()
        };
        tidb_metrics::query_total_inc(cmd, err.is_none(), rg);
        let sc = vars.stmt_ctx();
        let stmt_type = sc.stmt_type();
        let sql_type = if stmt_type.is_empty() {
            tidb_metrics::GENERAL
        } else {
            stmt_type.as_str()
        };
        let stmt_rg = if sc.resource_group_name.is_empty() {
            vars.resource_group_name.as_str()
        } else {
            sc.resource_group_name.as_str()
        };
        let ed = sc.get_exec_details();
        let req_count = u64::try_from(ed.request_count).unwrap_or(0) as f64;
        let processed_keys = ed
            .scan_detail
            .as_ref()
            .map(|sd| u64::try_from(sd.processed_keys).unwrap_or(0) as f64);
        tidb_metrics::observe_query_duration(sql_type, "", stmt_rg, cost);
        tidb_metrics::observe_query_rpc_count(sql_type, "", req_count);
        if let Some(keys) = processed_keys {
            tidb_metrics::observe_query_processed_keys(sql_type, "", keys);
        }
        return;
    }
    let sql_type = fallback_sql_type
        .filter(|s| !s.is_empty())
        .unwrap_or(tidb_metrics::GENERAL);
    tidb_metrics::query_total_inc(cmd, err.is_none(), tidb_metrics::DEFAULT_RESOURCE_GROUP);
    tidb_metrics::observe_query_duration(sql_type, "", "", cost);
    tidb_metrics::observe_query_rpc_count(sql_type, "", 0.0);
}

/// Converts evaluated `tidb_types::datum::Datum` binary parameters into PoC
/// [`tidb_mysql_protocol::Param`] values when a prepared statement runs on `PocState`
/// (`--new-stack=off`, `Owner::Poc`, or fallback from `Owner::Both`).
#[cfg(test)]
use tidb_mysql_protocol::Param;

#[cfg(test)]
pub(crate) fn datums_to_params(datums: &[Datum]) -> Result<Vec<Param>, SqlError> {
    datums
        .iter()
        .map(|d| {
            Ok(match d.kind() {
                datum::KindNull => Param::null(),
                datum::KindInt64 => Param {
                    ty: ColumnType::LongLong,
                    unsigned: false,
                    value: Value::Int(d.get_int64()),
                },
                datum::KindUint64 => Param {
                    ty: ColumnType::LongLong,
                    unsigned: true,
                    value: Value::UInt(d.get_uint64()),
                },
                datum::KindFloat32 => Param {
                    ty: ColumnType::Float,
                    unsigned: false,
                    value: Value::Float(d.get_float32()),
                },
                datum::KindFloat64 => Param {
                    ty: ColumnType::Double,
                    unsigned: false,
                    value: Value::Double(d.get_float64()),
                },
                datum::KindMysqlDecimal => Param {
                    ty: ColumnType::NewDecimal,
                    unsigned: false,
                    value: Value::Decimal(
                        String::from_utf8_lossy(&d.get_mysql_decimal().to_string()).into_owned(),
                    ),
                },
                datum::KindString => Param {
                    ty: ColumnType::VarString,
                    unsigned: false,
                    value: Value::Bytes(d.get_string().to_vec()),
                },
                datum::KindBytes => Param {
                    ty: ColumnType::Blob,
                    unsigned: false,
                    value: Value::Bytes(d.get_bytes().to_vec()),
                },
                datum::KindMysqlTime => {
                    let t = d.get_mysql_time();
                    Param {
                        ty: ColumnType::Datetime,
                        unsigned: false,
                        value: Value::DateTime(tidb_mysql_protocol::DateTime {
                            year: u16::try_from(t.year()).unwrap_or(0),
                            month: u8::try_from(t.month()).unwrap_or(0),
                            day: u8::try_from(t.day()).unwrap_or(0),
                            hour: u8::try_from(t.hour()).unwrap_or(0),
                            minute: u8::try_from(t.minute()).unwrap_or(0),
                            second: u8::try_from(t.second()).unwrap_or(0),
                            microsecond: u32::try_from(t.microsecond()).unwrap_or(0),
                        }),
                    }
                }
                datum::KindMysqlDuration => {
                    let dur = d.get_mysql_duration();
                    Param {
                        ty: ColumnType::Duration,
                        unsigned: false,
                        value: Value::Time(tidb_mysql_protocol::Duration {
                            negative: dur.duration < 0,
                            hours: u32::try_from(dur.hour()).unwrap_or(0),
                            minutes: u8::try_from(dur.minute()).unwrap_or(0),
                            seconds: u8::try_from(dur.second()).unwrap_or(0),
                            microseconds: u32::try_from(dur.micro_second()).unwrap_or(0),
                        }),
                    }
                }
                _ => {
                    return Err(SqlError::unknown("unexpected datum parameter kind"));
                }
            })
        })
        .collect()
}

/// Binary-protocol prepared statement owned by [`PocSessionCtx`], delegating long-data / cursor
/// state to [`PreparedStmtCore`] and executing through the single underlying [`Session`].
struct PocPreparedStatement {
    core: PreparedStmtCore,
    stmt_db: String,
    new_id: Option<u32>,
}

impl PocPreparedStatement {
    fn new(id: u32, num_params: usize, sql: String, stmt_db: String, new_id: Option<u32>) -> Self {
        Self {
            core: PreparedStmtCore::new(id, num_params, sql),
            stmt_db,
            new_id,
        }
    }
}

#[async_trait]
impl PreparedStatement for PocPreparedStatement {
    fn id(&self) -> u32 {
        self.core.id()
    }

    async fn execute(
        &mut self,
        ctx: &mut dyn QueryCtx,
        args: Vec<BinaryParam>,
    ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
        self.execute_ref(ctx, &args).await
    }

    async fn execute_ref(
        &mut self,
        ctx: &mut dyn QueryCtx,
        args: &[BinaryParam],
    ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
        let stmt_id = self.core.id();
        let stmt_sql = self.core.sql();
        let poc_ctx = ctx
            .as_any_mut()
            .downcast_mut::<PocSessionCtx>()
            .ok_or_else(|| tidb_base::errors::new("PocPreparedStatement requires PocSessionCtx"))?;
        poc_ctx
            .execute_prepared_stmt_ctx_ref(stmt_id, stmt_sql, args)
            .await
    }

    fn needs_reset(&self, ctx: &dyn QueryCtx) -> bool {
        if self.core.needs_reset() {
            return true;
        }
        ctx.as_any()
            .downcast_ref::<PocSessionCtx>()
            .is_none_or(|poc_ctx| poc_ctx.session.router.is_some())
    }

    fn append_param(
        &mut self,
        ctx: &dyn QueryCtx,
        param_id: usize,
        data: &[u8],
    ) -> Result<(), Error> {
        self.core.append_param(ctx, param_id, data)
    }

    fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
        self.core.check_long_data_size(ctx)
    }

    fn num_params(&self) -> usize {
        self.core.num_params()
    }

    fn bound_params(&self) -> &[Option<Vec<u8>>] {
        self.core.bound_params()
    }

    fn set_params_type(&mut self, params_type: Vec<u8>) {
        self.core.set_params_type(params_type);
    }

    fn get_params_type(&self) -> &[u8] {
        self.core.get_params_type()
    }

    fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>) {
        self.core.store_result_set(rs);
    }

    fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
        self.core.get_result_set()
    }

    fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>> {
        self.core.take_result_set()
    }

    async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.core.reset(ctx).await?;
        if let Some(poc_ctx) = ctx.as_any_mut().downcast_mut::<PocSessionCtx>() {
            poc_ctx.session.reset_stmt(self.core.id());
        }
        Ok(())
    }

    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.core.reset(ctx).await?;
        if let Some(poc_ctx) = ctx.as_any_mut().downcast_mut::<PocSessionCtx>() {
            poc_ctx.session.close(self.core.id());
        }
        Ok(())
    }

    fn get_cursor_active(&self) -> bool {
        self.core.get_cursor_active()
    }

    fn set_cursor_active(&mut self, active: bool) {
        self.core.set_cursor_active(active);
    }

    fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>) {
        self.core.store_row_container(container);
    }

    fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
        self.core.get_row_container()
    }

    fn sql(&self) -> &str {
        self.core.sql()
    }

    fn cache_stmt_id(&self) -> Option<u32> {
        self.new_id
    }

    fn fallback_stmt_db(&self) -> Option<&str> {
        self.new_id.is_none().then_some(self.stmt_db.as_str())
    }
}

/// [`IDriver`] opening [`PocSessionCtx`] instances over a [`Factory`].
pub struct PocDriver {
    factory: Factory,
}

impl PocDriver {
    /// Creates a new [`PocDriver`] backed by `factory`.
    pub fn new(factory: Factory) -> Self {
        Self { factory }
    }
}

#[async_trait]
impl IDriver for PocDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        collation: u8,
        dbname: &str,
        tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let tls_cipher = tls_state
            .as_deref()
            .map(|s| tls_cipher_to_string(s.cipher_suite).to_owned());
        let info = ConnectionInfo {
            connection_id: conn_id,
            user: String::new(),
            peer: String::new(),
            auth_user: None,
            auth_host: None,
            database: (!dbname.is_empty()).then(|| dbname.to_owned()),
            collation,
            capability,
            tls_cipher,
        };
        let mut session = self
            .factory
            .open_unauthenticated_session(&info)
            .map_err(sql_error_to_base)?;
        if let Some(router) = &mut session.router {
            let ns = router.new_stack_mut().session_mut();
            ns.vars_mut().tls_connection_state = tls_state.as_ref().map(Arc::clone);
            ns.set_collation(i32::from(collation))?;
            ns.set_client_capability(capability);
            ns.set_connection_id(conn_id);
        }
        Ok(Box::new(PocSessionCtx::new_with_tls(session, tls_state)))
    }
}

/// Coexistence [`QueryCtx`] wrapping a single [`Session`].
///
/// When `--new-stack=fallback|strict` is active, [`PocSessionCtx::as_tidb_session`] and
/// [`PocSessionCtx::as_tidb_session_mut`] borrow the exact same `tidb_session::Session` owned
/// inside `Session::router`'s `NewSession.ctx` (`TiDBContext`) — never a second session.
pub struct PocSessionCtx {
    session: Session,
    stmts: HashMap<u32, Box<dyn PreparedStatement>>,
    next_stmt_id: u32,
    fallback_status_flags: u16,
    last_ok: OkInfo,
    last_was_new_stack: bool,
    last_parse_duration: Duration,
    /// Parse duration of the current `COM_QUERY` waiting to be attached to the first
    /// statement dispatched to the new stack (subsequent statements in a multi-statement
    /// batch see `Duration::ZERO`, matching Go's `FinishExecuteStmt` reset).
    pending_new_parse_duration: Duration,
    last_parsed_sql_bytes: Option<Arc<[u8]>>,
    tls_state: Option<Arc<TlsConnectionState>>,
    fallback_in_bytes: AtomicU64,
    fallback_out_bytes: AtomicU64,
}

impl PocAdapterParts for PocSessionCtx {
    fn warnings_mut(&mut self) -> &mut Vec<SQLWarn> {
        &mut self.session.state.warnings
    }
    fn prev_stmt_mut(&mut self) -> &mut crate::router::LastStmtInfo {
        &mut self.session.state.prev_stmt
    }
    fn default_vars_mut(&mut self) -> Option<&mut tidb_sessionctx::variable::session::SessionVars> {
        self.session.state.default_vars.as_deref_mut()
    }
    fn last_ok_mut(&mut self) -> &mut OkInfo {
        &mut self.last_ok
    }
    fn last_was_new_stack_mut(&mut self) -> &mut bool {
        &mut self.last_was_new_stack
    }
    fn router_mut(&mut self) -> Option<&mut crate::router::Router> {
        self.session.router.as_deref_mut()
    }
    fn router_last_engine_is_new(&self) -> bool {
        self.session
            .router
            .as_ref()
            .is_some_and(|r| r.last_stmt().engine == Engine::New)
    }
    fn prepare_text_failed(&self) -> bool {
        self.session.router.as_deref().map_or(
            self.session.state.prepare_text_failed,
            crate::router::Router::prepare_text_failed,
        )
    }
}

impl PocSessionCtx {
    /// Wraps an already-opened [`Session`].
    pub fn new(session: Session) -> Self {
        Self::new_with_tls(session, None)
    }

    /// Wraps an already-opened [`Session`] with an optional [`TlsConnectionState`].
    pub fn new_with_tls(session: Session, tls_state: Option<Arc<TlsConnectionState>>) -> Self {
        Self {
            session,
            stmts: HashMap::new(),
            next_stmt_id: 1,
            fallback_status_flags: 0,
            last_ok: OkInfo::default(),
            last_was_new_stack: false,
            last_parse_duration: Duration::ZERO,
            pending_new_parse_duration: Duration::ZERO,
            last_parsed_sql_bytes: None,
            tls_state,
            fallback_in_bytes: AtomicU64::new(0),
            fallback_out_bytes: AtomicU64::new(0),
        }
    }

    /// Borrows the underlying [`Session`].
    pub fn session(&self) -> &Session {
        &self.session
    }

    /// Mutably borrows the underlying [`Session`].
    pub fn session_mut(&mut self) -> &mut Session {
        &mut self.session
    }

    /// Finalizes router state after a streaming new-stack result set finishes/closes.
    pub(crate) fn finish_streaming_new(&mut self) {
        if let Some(mut router) = RouterGuard::take(&mut self.session.router) {
            router.finish_streaming_new(&mut self.session.state);
        }
    }

    async fn execute_stmt_inner(
        &mut self,
        stmt: QueryStmt,
        source_bytes: Option<&[u8]>,
    ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
        // Match Go `session.Parse` (`pkg/session/session.go:1597`): `DurationParse` is recorded
        // once per `COM_QUERY` and stays visible to every statement in a multi-statement batch
        // until the next `parse()` overwrites it.
        let parse_dur = self.last_parse_duration;
        let new_parse_dur = std::mem::take(&mut self.pending_new_parse_duration);
        self.session
            .set_process_info_command(&stmt.raw_sql, mysql::ComQuery);
        let owned_span = if source_bytes.is_none() {
            self.last_parsed_sql_bytes.as_ref().map(Arc::clone)
        } else {
            None
        };
        let span_opt = source_bytes.or(owned_span.as_deref());
        if let tidb_parser::ast::Stmt::SetSessionStates(set_states) = &*stmt.node
            && self.session.router.is_some()
        {
            let raw_json = set_states.session_states.clone();
            let mut router = RouterGuard::take(&mut self.session.router)
                .expect("checked router.is_some() above");
            let Some(tidb_ctx) = router.tidb_ctx_mut_refreshed() else {
                return Err(
                    tidb_base::dbterror::ErrNotSupportedYet.gen_with_stack_by_args(
                        tidb_base::go_args!["SET SESSION_STATES (requires new-stack TiDBContext)"],
                    ),
                );
            };
            let res = tidb_ctx.execute_stmt(stmt).await;
            if let Err(err) = res {
                router.finish_new(&mut self.session.state);
                self.last_was_new_stack = true;
                return Err(err);
            }
            let mut states = tidb_sessionctx::sessionstates::SessionStates::default();
            states.unmarshal_json(raw_json.as_bytes())?;
            let restored_warnings = tidb_ctx.get_warnings();
            let last_stmt = crate::router::LastStmtInfo::from_new(tidb_ctx.session().vars());
            let restored_next_id = tidb_ctx
                .session()
                .vars()
                .prepared_stmt_id
                .saturating_add(1)
                .max(1);
            struct RestoredStmt {
                id: u32,
                num_params: usize,
                sql: String,
                stmt_db: String,
                param_types: Vec<u8>,
                tombstone_err: Option<Error>,
            }
            let restored_stmts: Vec<RestoredStmt> = tidb_ctx
                .prepared_stmt_ids()
                .into_iter()
                .filter_map(|id| {
                    let s = tidb_ctx.get_statement(id)?;
                    let stmt_db = states
                        .prepared_stmts
                        .as_ref()
                        .and_then(|m| m.get(&id))
                        .map(|info| info.stmt_db.clone())
                        .unwrap_or_default();
                    Some(RestoredStmt {
                        id,
                        num_params: s.num_params(),
                        sql: s.sql().to_owned(),
                        stmt_db,
                        param_types: s.get_params_type().to_vec(),
                        tombstone_err: tidb_ctx.tombstone_error(id),
                    })
                })
                .collect();

            self.session
                .state
                .apply_restored_session_states(&states, restored_warnings, last_stmt)
                .map_err(sql_error_to_base)?;
            router.reset_after_set_session_states(&mut self.session.state);
            self.stmts.clear();
            self.next_stmt_id = restored_next_id;
            for rs in restored_stmts {
                if let Some(err) = rs.tombstone_err {
                    self.stmts.insert(
                        rs.id,
                        Box::new(TombstonePreparedStatement::new(
                            rs.id,
                            rs.sql,
                            rs.param_types,
                            err,
                        )),
                    );
                } else {
                    router.register_restored_new_stmt(rs.id);
                    let mut ps = PocPreparedStatement::new(
                        rs.id,
                        rs.num_params,
                        rs.sql,
                        rs.stmt_db,
                        Some(rs.id),
                    );
                    ps.set_params_type(rs.param_types);
                    self.stmts.insert(rs.id, Box::new(ps));
                }
            }
            self.last_was_new_stack = true;
            self.last_ok = OkInfo::default();
            return Ok(None);
        }
        let resp = if self.session.router.is_some() {
            let sync_session_states =
                tidb_server::driver_tidb::stmt_may_encode_session_states(&stmt.node);
            if sync_session_states {
                self.sync_binary_prepared_stmts_for_session_states(None);
            }
            let (outcome, engine_is_new) = {
                let mut router = RouterGuard::take(&mut self.session.router)
                    .expect("checked router.is_some() above");
                let outcome = router
                    .try_query_streaming(
                        &mut self.session.state,
                        stmt,
                        span_opt,
                        parse_dur,
                        new_parse_dur,
                    )
                    .await;
                let engine_is_new = router.last_stmt().engine == Engine::New;
                (outcome, engine_is_new)
            };
            if sync_session_states {
                self.clear_binary_prepared_stmts_for_session_states();
            }
            match finish_streaming_outcome_adapter(self, outcome, engine_is_new)? {
                StreamingAdapterAction::Return(rs) => return Ok(rs),
                StreamingAdapterAction::PocResponse(resp) => resp,
            }
        } else {
            self.last_was_new_stack = false;
            let span_bytes = span_opt.unwrap_or(stmt.orig_bytes());
            match Box::pin(self.session.query_parsed_bytes(
                &stmt.node,
                &stmt.raw_sql,
                span_bytes,
                stmt.client_enc,
                parse_dur,
            ))
            .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    let already_pushed = self.session.state.stmt.stmt_type.is_none()
                        && matches!(e.code, 1064 | 1115 | 1273 | 1300);
                    return Err(record_poc_stmt_error_adapter(self, e, already_pushed));
                }
            }
        };
        self.response_to_server_result(resp)
    }

    /// Borrows the active new-stack session variables or, when `--new-stack=off`, the PoC's
    /// `default_vars` holding synced variables and trackers.
    fn active_or_default_vars(&self) -> Option<&tidb_sessionctx::variable::session::SessionVars> {
        self.as_tidb_session()
            .map(|se| se.vars())
            .or(self.session.state.default_vars.as_deref())
    }

    /// Converts a PoC/router `Response` into `ClientConn`'s streaming `ResultSet` or `Ok(None)`.
    fn response_to_server_result(
        &mut self,
        resp: Response,
    ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
        match resp {
            Response::Ok(ok) => {
                self.last_ok = ok;
                Ok(None)
            }
            Response::ResultSet(rs) => {
                self.last_ok = OkInfo {
                    warnings: rs.warnings,
                    ..OkInfo::default()
                };
                Ok(Some(Box::new(MaterializedResultSet::new(rs))))
            }
            Response::Encoded(_) => Err(tidb_base::errors::new(
                "unexpected pre-encoded Response::Encoded on PocSessionCtx fallback path",
            )),
        }
    }

    /// Executes a prepared statement through the single underlying `Session` (routing through
    /// `Router` when `--new-stack=fallback|strict`, or directly through `PocState` when
    /// `--new-stack=off`).
    async fn execute_prepared_stmt_ctx_ref(
        &mut self,
        stmt_id: u32,
        stmt_sql: &str,
        args: &[BinaryParam],
    ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
        self.session
            .set_process_info_command(stmt_sql, mysql::ComStmtExecute);
        let resp = if self.session.router.is_some() {
            let (outcome, engine_is_new) = {
                let mut router = RouterGuard::take(&mut self.session.router)
                    .expect("checked router.is_some() above");
                let outcome = router
                    .try_execute_prepared_streaming(&mut self.session.state, stmt_id, args)
                    .await;
                let engine_is_new = router.last_stmt().engine == Engine::New;
                (outcome, engine_is_new)
            };
            match finish_streaming_outcome_adapter(self, outcome, engine_is_new)? {
                StreamingAdapterAction::Return(rs) => return Ok(rs),
                StreamingAdapterAction::PocResponse(resp) => resp,
            }
        } else {
            self.last_was_new_stack = false;
            match self.session.execute_binary_ref(stmt_id, args).await {
                Ok(resp) => resp,
                Err(e) => return Err(record_poc_stmt_error_adapter(self, e, false)),
            }
        };
        self.response_to_server_result(resp)
    }
}

#[async_trait]
impl QueryCtx for PocSessionCtx {
    fn status(&self) -> u16 {
        self.session.status_flags() | self.fallback_status_flags
    }

    fn last_message(&self) -> String {
        if self.last_was_new_stack
            && let Some(se) = self.as_tidb_session()
        {
            return se.vars().stmt_ctx().get_message();
        }
        self.last_ok.info.clone()
    }

    fn affected_rows(&self) -> u64 {
        if self.last_was_new_stack
            && let Some(se) = self.as_tidb_session()
        {
            return se.vars().stmt_ctx().affected_rows();
        }
        self.last_ok.affected_rows
    }

    fn last_insert_id(&self) -> u64 {
        if self.last_was_new_stack
            && let Some(se) = self.as_tidb_session()
        {
            return se.vars().stmt_ctx().last_insert_id();
        }
        self.last_ok.last_insert_id
    }

    fn warnings(&self) -> Vec<SQLWarn> {
        if self.last_was_new_stack
            && let Some(se) = self.as_tidb_session()
        {
            return se.vars().stmt_ctx().get_warnings();
        }
        self.session.state.warnings.clone()
    }

    fn warning_count(&self) -> u16 {
        if self.last_was_new_stack
            && let Some(se) = self.as_tidb_session()
        {
            return se.vars().stmt_ctx().warning_count();
        }
        if self.session.state.stmt.show_warnings {
            return 0;
        }
        self.last_ok.warnings.max(crate::stmt_wire_warning_count(
            false,
            self.session.state.warnings.len(),
        ))
    }

    fn max_allowed_packet(&self) -> u64 {
        if let Some(se) = self.as_tidb_session() {
            return se.vars().max_allowed_packet;
        }
        self.session
            .state
            .default_vars
            .as_ref()
            .map_or(DefMaxAllowedPacket, |v| v.max_allowed_packet)
    }

    fn connection_id(&self) -> u64 {
        self.session.state.connection_id
    }

    fn session_alias(&self) -> String {
        self.session.session_alias().to_owned()
    }

    fn enable_redact_log(&self) -> String {
        self.session.redact_mode().to_owned()
    }

    fn set_connection_status(&mut self, status: i32) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().connection_status = status;
        }
    }

    fn add_in_packet_bytes(&self, bytes: u64) {
        if let Some(se) = self.as_tidb_session() {
            se.vars()
                .in_packet_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        } else {
            self.fallback_in_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    fn add_out_packet_bytes(&self, bytes: u64) {
        if let Some(se) = self.as_tidb_session() {
            se.vars()
                .out_packet_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        } else {
            self.fallback_out_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    fn get_character_set_results(&mut self) -> Result<String, Error> {
        if let Some(se) = self.as_tidb_session_mut() {
            return se
                .vars_mut()
                .get_session_or_global_system_var("character_set_results");
        }
        Ok(self
            .session
            .state
            .results_charset
            .clone()
            .unwrap_or_default())
    }

    fn character_set_results_fast(&self) -> Option<&str> {
        if let Some(se) = self.as_tidb_session() {
            return se
                .vars()
                .systems()
                .get("character_set_results")
                .map(String::as_str);
        }
        Some(self.session.state.results_charset.as_deref().unwrap_or(""))
    }

    fn get_character_set_client(&mut self) -> Result<String, Error> {
        if let Some(se) = self.as_tidb_session_mut() {
            return se
                .vars_mut()
                .get_session_or_global_system_var("character_set_client");
        }
        Ok(self.session.state.charset.clone())
    }

    fn character_set_client_fast(&self) -> Option<&str> {
        if let Some(se) = self.as_tidb_session() {
            return se
                .vars()
                .systems()
                .get("character_set_client")
                .map(String::as_str);
        }
        Some(self.session.state.charset.as_str())
    }

    fn fast_wait_timeout(&self) -> Option<u64> {
        if let Some(se) = self.as_tidb_session() {
            return match se.vars().systems().get("wait_timeout") {
                Some(s) => s.parse::<u64>().ok(),
                None => Some(DefWaitTimeout as u64),
            };
        }
        if let Some(v) = self.session.state.default_vars.as_ref() {
            return match v.systems().get("wait_timeout") {
                Some(val) => val.parse::<u64>().ok(),
                None => Some(DefWaitTimeout as u64),
            };
        }
        Some(DefWaitTimeout as u64)
    }

    fn try_add_metrics(&self, cmd: u8, cost: Duration, err: Option<&Error>) -> bool {
        let fallback_sql_type = self
            .session
            .state
            .stmt
            .last_sql_type()
            .map(tidb_metrics::StmtType::as_str);
        add_command_metrics(self.as_tidb_session(), fallback_sql_type, cmd, cost, err);
        true
    }

    fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
        if let Some(se) = self.as_tidb_session() {
            return se.vars().global_vars_accessor.get_global_sys_var(name);
        }
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
            .unwrap_or_default())
    }

    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        let Some(privs) = self.session.state.shared.privileges.as_ref() else {
            return Ok((user.to_owned(), host.to_owned()));
        };
        let up = UserPrivileges::new("", "", Arc::clone(privs.handle()));
        up.match_identity(user, host, true)
            .ok_or_else(|| tidb_base::errors::new("user not found"))
    }

    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error> {
        let Some(privs) = self.session.state.shared.privileges.as_ref() else {
            return Ok(mysql::AuthNativePassword.to_owned());
        };
        let up = UserPrivileges::new("", "", Arc::clone(privs.handle()));
        up.get_auth_plugin_for_connection(auth_user, auth_host)
    }

    fn get_user_resources(&self, auth_user: &str, auth_host: &str) -> Result<i64, Error> {
        let Some(privs) = self.session.state.shared.privileges.as_ref() else {
            return Ok(0);
        };
        let up = UserPrivileges::new("", "", Arc::clone(privs.handle()));
        up.get_user_resources(auth_user, auth_host)
    }

    async fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        let Some(handle) = self
            .session
            .state
            .shared
            .privileges
            .as_ref()
            .map(|p| Arc::clone(p.handle()))
        else {
            let verified = user.username == self.session.state.shared.user
                && self
                    .session
                    .state
                    .shared
                    .credential
                    .verify_native(salt, auth_data);
            if !verified {
                let has_pwd = if auth_data.is_empty() { "NO" } else { "YES" };
                return Err(
                    tidb_privilege::ErrAccessDenied.fast_gen_by_args(tidb_base::go_args!(
                        user.username.clone(),
                        user.hostname.clone(),
                        has_pwd
                    )),
                );
            }
            let auth_user = user.username.clone();
            let auth_host = "%".to_owned();
            self.session.state.raw_user = user.username.clone();
            self.session.state.peer_host = user.hostname.clone();
            self.session.state.user = format!("{}@{}", user.username, user.hostname);
            self.session.state.auth_user = auth_user.clone();
            self.session.state.auth_host = auth_host.clone();
            self.session.state.current_user = format!("{auth_user}@{auth_host}");
            self.session.state.reopen.info.user = user.username.clone();
            self.session.state.reopen.info.peer = user.hostname.clone();
            self.session.state.reopen.info.auth_user = Some(auth_user.clone());
            self.session.state.reopen.info.auth_host = Some(auth_host.clone());
            if let Some(se) = self.as_tidb_session_mut() {
                se.vars_mut().user = Some(UserIdentity {
                    username: user.username.clone(),
                    hostname: user.hostname.clone(),
                    current_user: false,
                    auth_username: auth_user,
                    auth_hostname: auth_host,
                    auth_plugin: user.auth_plugin.clone(),
                });
            }
            return Ok(());
        };
        let mut up = UserPrivileges::new("", "", Arc::clone(&handle));
        let Some((auth_user, auth_host)) = up.match_identity(&user.username, &user.hostname, true)
        else {
            let has_pwd = if auth_data.is_empty() { "NO" } else { "YES" };
            return Err(
                tidb_privilege::ErrAccessDenied.fast_gen_by_args(tidb_base::go_args!(
                    user.username.clone(),
                    user.hostname.clone(),
                    has_pwd
                )),
            );
        };
        let info = up
            .connection_verification_async(
                user,
                &auth_user,
                &auth_host,
                auth_data,
                salt,
                self.tls_state.as_deref(),
                is_unix_socket,
                None,
            )
            .await?;
        up.auth_success(&auth_user, &auth_host);
        let default_roles = handle.get().get_default_roles(&auth_user, &auth_host);
        let pm: tidb_privilege::PrivilegeManagerRef = Arc::new(up);
        self.session.state.raw_user = user.username.clone();
        self.session.state.peer_host = user.hostname.clone();
        self.session.state.user = format!("{}@{}", user.username, user.hostname);
        self.session.state.auth_user = auth_user.clone();
        self.session.state.auth_host = auth_host.clone();
        self.session.state.current_user = format!("{auth_user}@{auth_host}");
        self.session.state.reopen.info.user = user.username.clone();
        self.session.state.reopen.info.peer = user.hostname.clone();
        self.session.state.reopen.info.auth_user = Some(auth_user.clone());
        self.session.state.reopen.info.auth_host = Some(auth_host.clone());
        self.session.state.privilege_manager = Some(Arc::clone(&pm));
        self.session.state.active_roles = default_roles.clone();
        if let Some(se) = self.as_tidb_session_mut() {
            se.set_privilege_manager(Some(pm));
            let vars = se.vars_mut();
            vars.user = Some(UserIdentity {
                username: user.username.clone(),
                hostname: user.hostname.clone(),
                current_user: false,
                auth_username: auth_user,
                auth_hostname: auth_host,
                auth_plugin: user.auth_plugin.clone(),
            });
            vars.active_roles = default_roles;
            if tidb_sessionctx::variable::tidb_vars::EnableResourceControl
                .load(std::sync::atomic::Ordering::SeqCst)
                && !info.resource_group_name.is_empty()
            {
                vars.resource_group_name = info.resource_group_name;
            }
        }
        Ok(())
    }

    fn auth_without_verification(&mut self, user: &UserIdentity) -> bool {
        let Some(handle) = self
            .session
            .state
            .shared
            .privileges
            .as_ref()
            .map(|p| Arc::clone(p.handle()))
        else {
            self.session.state.raw_user = user.username.clone();
            self.session.state.peer_host = user.hostname.clone();
            self.session.state.user = format!("{}@{}", user.username, user.hostname);
            if let Some(se) = self.as_tidb_session_mut() {
                se.vars_mut().user = Some(user.clone());
            }
            return true;
        };
        let mut up = UserPrivileges::new("", "", Arc::clone(&handle));
        let auth_user = if user.auth_username.is_empty() {
            user.username.as_str()
        } else {
            user.auth_username.as_str()
        };
        let auth_host = if user.auth_hostname.is_empty() {
            user.hostname.as_str()
        } else {
            user.auth_hostname.as_str()
        };
        if !up.get_auth_without_verification(auth_user, auth_host) {
            return false;
        }
        let matched_user = up.user.clone();
        let matched_host = up.host.clone();
        let default_roles = handle.get().get_default_roles(&matched_user, &matched_host);
        let pm: tidb_privilege::PrivilegeManagerRef = Arc::new(up);
        self.session.state.raw_user = user.username.clone();
        self.session.state.peer_host = user.hostname.clone();
        self.session.state.user = format!("{}@{}", user.username, user.hostname);
        self.session.state.auth_user = matched_user.clone();
        self.session.state.auth_host = matched_host.clone();
        self.session.state.current_user = format!("{matched_user}@{matched_host}");
        self.session.state.reopen.info.user = user.username.clone();
        self.session.state.reopen.info.peer = user.hostname.clone();
        self.session.state.reopen.info.auth_user = Some(matched_user);
        self.session.state.reopen.info.auth_host = Some(matched_host);
        self.session.state.privilege_manager = Some(Arc::clone(&pm));
        self.session.state.active_roles = default_roles.clone();
        if let Some(se) = self.as_tidb_session_mut() {
            se.set_privilege_manager(Some(pm));
            let vars = se.vars_mut();
            vars.user = Some(user.clone());
            vars.active_roles = default_roles;
        }
        true
    }

    fn set_port(&mut self, port: &str) {
        self.session.state.peer_port = port.to_owned();
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().port = port.to_owned();
        }
    }

    fn set_compression_level(&mut self, level: i32) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().compression_level = i64::from(level);
        }
    }

    fn set_compression_algorithm(&mut self, alg: isize) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().compression_algorithm = alg as i64;
        }
    }

    fn has_connection_admin_priv(&self) -> bool {
        if let Some(se) = self.as_tidb_session()
            && let Some(pm) = se.privilege_manager()
        {
            return pm.request_dynamic_verification(
                &se.vars().active_roles,
                "CONNECTION_ADMIN",
                false,
            );
        }
        if let Some(pm) = self.session.state.privilege_manager.as_ref() {
            return pm.request_dynamic_verification(
                &self.session.state.active_roles,
                "CONNECTION_ADMIN",
                false,
            );
        }
        false
    }

    fn set_client_capability(&mut self, capability: u32) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.set_client_capability(capability);
        }
    }

    fn set_collation(&mut self, co_id: i32) -> Result<(), Error> {
        let (cs, co, err) = tidb_parser::gocharset::get_charset_info_by_id(co_id as isize);
        err?;
        let co = tidb_types::collate::substitute_missing_collation_to_default(&co);
        if let Some(se) = self.as_tidb_session_mut() {
            se.set_collation(co_id)?;
        }
        self.session.state.charset = cs.clone();
        self.session.state.collation = co;
        self.session.state.results_charset = Some(cs);
        Ok(())
    }

    fn set_session_manager(&mut self, sm: Option<Arc<dyn SessionManager>>) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.set_session_manager(sm);
        }
    }

    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        self.session.state.ctrl.process_info.load_full()
    }

    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.session.state.ctrl.killer)
    }

    fn kill_cancel(&self) -> KillCancel {
        self.session.state.ctrl.kill_cancel.clone()
    }

    fn check_connection_alive_during_execute(&self) -> bool {
        true
    }

    fn process_info_slot(&self) -> Arc<tidb_sessionctx::session_mgr::ProcessInfoSlot> {
        Arc::clone(&self.session.state.ctrl.process_info)
    }

    fn txn_info_provider(&self) -> Option<TxnInfoProvider> {
        self.as_tidb_session().map(|se| se.txn_info_provider())
    }

    fn live_mdl_slots(&self) -> Vec<Arc<parking_lot::Mutex<SessionMdlState>>> {
        self.session.state.ctrl.live_mdl_slots.read().clone()
    }

    fn on_stmt_error_for_next_action(
        &mut self,
        point: StmtErrorHandlePoint,
        err: Error,
    ) -> (StmtErrorAction, Result<(), Error>) {
        if self.last_was_new_stack
            && let Some(se) = self.as_tidb_session_mut()
        {
            return se.on_stmt_error_for_next_action(point, err);
        }
        error_action(err)
    }

    fn set_retrying(&mut self, retrying: bool) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().state.retry_info.retrying = retrying;
        }
    }

    fn is_retrying(&self) -> bool {
        self.as_tidb_session()
            .is_some_and(|se| se.vars().state.retry_info.retrying)
    }

    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        self.parse_bytes(sql.as_bytes())
    }

    fn parse_bytes(&mut self, sql: &[u8]) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let opts = if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().parse_options(true)
        } else {
            self.session
                .state
                .parse_options()
                .map_err(sql_error_to_base)?
        };
        let client_enc = tidb_parser::resolve_parse_encoding(opts.charset_client);
        let start = Instant::now();
        let out = match tidb_parser::parse_bytes(sql, &opts) {
            Ok(out) => out,
            Err(e) => {
                let sqle = parse_error_bytes(sql, &e);
                let sql_for_log = tidb_parser::go_utf8_replace_per_byte(sql);
                if self.session.router.is_some() {
                    let (wrapped, is_new) = {
                        let mut router = RouterGuard::take(&mut self.session.router)
                            .expect("checked router.is_some() above");
                        let wrapped =
                            router.handle_parse_error(&mut self.session.state, &sql_for_log, sqle);
                        let is_new = router.last_stmt().engine == Engine::New;
                        (wrapped, is_new)
                    };
                    self.last_was_new_stack = is_new;
                    return Err(sql_error_to_base(wrapped));
                }
                let conn_id = self.session.state.connection_id;
                let alias = self.session.session_alias().to_owned();
                let redact = self.session.redact_mode().to_owned();
                return Err(record_off_mode_parse_error_adapter(
                    self,
                    conn_id,
                    &alias,
                    &redact,
                    &sql_for_log,
                    sqle,
                ));
            }
        };
        let parse_dur = start.elapsed();
        tidb_metrics::parse_duration(parse_dur);
        self.last_parse_duration = parse_dur;
        self.pending_new_parse_duration = parse_dur;

        let warns = out
            .warnings
            .iter()
            .map(|d| SQLWarn {
                level: WarnLevelWarning.into(),
                err: if d.code != 0 {
                    d.class.synthesize(d.code, d.msg.clone())
                } else {
                    tidb_base::errors::new(d.msg.clone())
                },
            })
            .collect();
        let is_exact_single = out.stmts.len() == 1
            && out
                .stmt_spans
                .first()
                .is_some_and(|sp| sp.start() == 0 && sp.end() == sql.len());
        self.last_parsed_sql_bytes = (!is_exact_single).then(|| Arc::from(sql));

        let stmt_meta: Vec<(Vec<u8>, String)> = (0..out.stmts.len())
            .map(|idx| {
                (
                    out.stmt_raw_bytes(sql, idx).to_vec(),
                    out.stmt_text_decoded(sql, opts.charset_client, idx),
                )
            })
            .collect();
        let stmts = out
            .stmts
            .into_iter()
            .zip(stmt_meta)
            .map(|(node, (orig_bytes, raw_sql))| QueryStmt {
                node: Box::new(node),
                raw_sql,
                orig_bytes,
                client_enc,
            })
            .collect();
        Ok((stmts, warns))
    }

    async fn execute_stmt(
        &mut self,
        stmt: QueryStmt,
    ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
        self.execute_stmt_inner(stmt, None).await
    }

    async fn execute_stmt_with_source(
        &mut self,
        stmt: QueryStmt,
        source_sql: &str,
    ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
        self.execute_stmt_inner(stmt, Some(source_sql.as_bytes()))
            .await
    }

    async fn execute_stmt_with_source_bytes(
        &mut self,
        stmt: QueryStmt,
        source_bytes: &[u8],
    ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
        self.execute_stmt_inner(stmt, Some(source_bytes)).await
    }

    fn close(&mut self) -> Result<(), Error> {
        // Drop all statement handles first so bound long data and cursor row containers
        // release their trackers before Session::close().
        self.stmts.clear();
        self.session.state.stmts.clear();
        drop(self.session.state.txn.take());
        if let Some(router) = &mut self.session.router {
            if let Some(tc) = router.new_stack_mut().tidb_ctx_mut() {
                let _ = tc.close();
            } else {
                router.new_stack_mut().session_mut().close();
            }
        }
        self.session.state.ctrl.process_info.store(None);
        Ok(())
    }

    fn user(&self) -> Option<UserIdentity> {
        if let Some(se) = self.as_tidb_session()
            && let Some(u) = se.vars().user.clone()
        {
            return Some(u);
        }
        (!self.session.state.user.is_empty()).then(|| UserIdentity {
            username: self.session.state.user.clone(),
            hostname: self.session.state.reopen.info.peer.clone(),
            current_user: false,
            auth_username: self
                .session
                .state
                .reopen
                .info
                .auth_user
                .clone()
                .unwrap_or_else(|| self.session.state.user.clone()),
            auth_hostname: self
                .session
                .state
                .reopen
                .info
                .auth_host
                .clone()
                .unwrap_or_else(|| self.session.state.reopen.info.peer.clone()),
            auth_plugin: String::new(),
        })
    }

    fn resource_group_name(&self) -> String {
        self.as_tidb_session()
            .map(|se| se.vars().resource_group_name.clone())
            .unwrap_or_default()
    }

    fn client_capability(&self) -> u32 {
        if let Some(se) = self.as_tidb_session() {
            return se.vars().client_capability;
        }
        self.session.state.reopen.info.capability
    }

    fn in_txn(&self) -> bool {
        if self.session.state.txn.is_some() {
            return true;
        }
        self.as_tidb_session().is_some_and(|se| se.vars().in_txn())
    }

    fn idle_transaction_timeout(&self) -> i64 {
        self.as_tidb_session()
            .map(|se| se.vars().idle_transaction_timeout)
            .unwrap_or(0)
    }

    fn get_system_var(&self, name: &str) -> (String, bool) {
        if let Some(se) = self.as_tidb_session() {
            return se.vars().get_system_var(name);
        }
        if let Some(v) = self.session.state.default_vars.as_ref() {
            return v.get_system_var(name);
        }
        (String::new(), false)
    }

    fn multi_statement_mode(&self) -> i64 {
        if let Some(se) = self.as_tidb_session() {
            return se.vars().multi_statement_mode;
        }
        // Without the new stack, the prototype's session variables hold what `SET
        // tidb_multi_statement_mode` wrote (and the cluster's global value before that).
        self.session
            .state
            .default_vars
            .as_ref()
            .map_or(0, |v| v.multi_statement_mode)
    }

    fn set_in_multi_stmts(&mut self, in_multi: bool) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().in_multi_stmts = in_multi;
        }
    }

    fn append_warnings(&mut self, warns: &[SQLWarn]) {
        if let Some(se) = self.as_tidb_session() {
            se.vars().stmt_ctx().append_warnings(warns);
        }
        self.session.state.warnings.extend(warns.iter().cloned());
    }

    fn detach_mem_disk_tracker(&self) {
        if let Some(se) = self.as_tidb_session() {
            se.vars().stmt_ctx().detach_mem_disk_tracker();
        }
    }

    fn readable_txn_mode(&self) -> String {
        self.as_tidb_session()
            .map(|se| se.vars().get_readable_txn_mode())
            .unwrap_or_else(|| "PESSIMISTIC".to_owned())
    }

    fn txn_timestamp(&self) -> u64 {
        if let Some(se) = self.as_tidb_session() {
            let txn_ctx = &se.vars().state.txn_ctx;
            if txn_ctx.start_ts != 0 {
                return txn_ctx.start_ts;
            }
            if txn_ctx.stale_read_ts != 0 {
                return txn_ctx.stale_read_ts;
            }
        }
        0
    }

    fn stmt_type(&self) -> String {
        if let Some(se) = self.as_tidb_session() {
            return se.vars().stmt_ctx().stmt_type();
        }
        self.session
            .state
            .stmt
            .last_sql_type()
            .map(|t| t.as_str().to_owned())
            .unwrap_or_default()
    }

    fn stmt_resource_group_name(&self) -> String {
        if let Some(se) = self.as_tidb_session() {
            let rg = se.vars().stmt_ctx().resource_group_name.clone();
            if !rg.is_empty() {
                return rg;
            }
            return se.vars().resource_group_name.clone();
        }
        String::new()
    }

    fn exec_details_metrics(&self) -> (u64, Option<u64>) {
        if let Some(se) = self.as_tidb_session() {
            let ed = se.vars().stmt_ctx().get_exec_details();
            let req_cnt = u64::try_from(ed.request_count).unwrap_or(0);
            let processed = ed
                .scan_detail
                .as_ref()
                .map(|sd| u64::try_from(sd.processed_keys).unwrap_or(0));
            return (req_cnt, processed);
        }
        (0, None)
    }

    fn set_command_value(&mut self, cmd: u8) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.set_command_value(cmd);
        }
    }

    fn set_process_info(
        &mut self,
        sql: &str,
        t: std::time::SystemTime,
        command: u8,
        max_execution_time: u64,
    ) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.set_process_info(sql, t, command, max_execution_time);
        } else {
            self.session.set_process_info_command(sql, command);
        }
    }

    fn reset_packet_bytes(&self) {
        if let Some(se) = self.as_tidb_session() {
            se.vars().in_packet_bytes.store(0, Ordering::Relaxed);
            se.vars().out_packet_bytes.store(0, Ordering::Relaxed);
        } else {
            self.fallback_in_bytes.store(0, Ordering::Relaxed);
            self.fallback_out_bytes.store(0, Ordering::Relaxed);
        }
    }

    /// Releases the PoC statement's metadata-lock entry (`StmtGuard`, held while its response
    /// is written) and records its statement metrics, as `ClientConn::run` of the retired
    /// `tidb-mysql-protocol` engine did. Without this the entry stayed registered until the
    /// connection's next statement (`begin_command`), so an idle connection whose last
    /// statement fell back to the PoC held back every DDL on the tables it read (#729).
    /// The server engine does not time the response write separately, so the phase timing's
    /// `Write` share is folded into `Total`.
    fn command_done(&mut self, total: Duration) {
        self.session.command_done(Duration::ZERO, total);
    }

    fn set_connection_info(
        &mut self,
        info: tidb_sessionctx::variable::session_methods::ConnectionInfo,
    ) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().connection_info = Some(info);
        }
    }

    async fn field_list(&mut self, table: &str) -> Result<Vec<Info>, Error> {
        self.session.state.check_admission()?;
        if let Some(db) = self.session.state.current_db.clone() {
            self.session.state.check_l3_table_by_name(&db, table)?;
        }
        if let Some(se) = self.as_tidb_session_mut() {
            let fields = se.field_list(table).await?;
            return Ok(fields
                .iter()
                .map(tidb_server::convert::convert_column_info)
                .collect());
        }
        Err(tidb_base::terror::ClassSchema.synthesize(
            tidb_base::errno::ErrNoSuchTable,
            format!("Table '{table}' doesn't exist"),
        ))
    }

    async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        self.prepare_bytes(sql.as_bytes()).await
    }

    async fn prepare_bytes(&mut self, sql: &[u8]) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        let mut fallback_id = self.next_stmt_id;
        while self.stmts.contains_key(&fallback_id) {
            fallback_id = fallback_id.checked_add(1).unwrap_or(1);
        }

        let res = self.session.prepare_bytes_alloc_id(fallback_id, sql).await;
        let (stmt_id, info, column_infos) = finish_prepare_bytes_adapter(self, res)?;
        self.next_stmt_id = stmt_id.checked_add(1).unwrap_or(1).max(self.next_stmt_id);
        let new_id = self
            .session
            .router
            .as_ref()
            .and_then(|r| r.new_stack_stmt_id(stmt_id));

        let param_count = usize::from(info.param_count);
        let columns = prepare_columns_to_infos(&info, column_infos);
        let params: Vec<Info> = (0..param_count)
            .map(|_| Info {
                tp: mysql::TypeBlob,
                ..Info::default()
            })
            .collect();
        let decoded_sql = tidb_parser::go_utf8_replace_per_byte(sql);
        let stmt_db = self
            .as_tidb_session()
            .map(|se| se.vars().current_db.clone())
            .unwrap_or_else(|| self.session.state.current_db.clone().unwrap_or_default());
        self.stmts.insert(
            stmt_id,
            Box::new(PocPreparedStatement::new(
                stmt_id,
                param_count,
                decoded_sql,
                stmt_db,
                new_id,
            )),
        );
        Ok((stmt_id, columns, params))
    }

    fn get_statement(&self, stmt_id: u32) -> Option<&dyn PreparedStatement> {
        self.stmts.get(&stmt_id).map(|s| s.as_ref())
    }

    fn take_statement(&mut self, stmt_id: u32) -> Option<Box<dyn PreparedStatement>> {
        self.stmts.remove(&stmt_id)
    }

    fn put_statement(&mut self, stmt: Box<dyn PreparedStatement>) {
        self.stmts.insert(stmt.id(), stmt);
    }

    fn set_status_flag(&mut self, flag: u16, on: bool) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().set_status_flag(flag, on);
        } else if on {
            self.fallback_status_flags |= flag;
        } else {
            self.fallback_status_flags &= !flag;
        }
    }

    fn mem_tracker(&self) -> Option<Arc<tidb_memory::tracker::Tracker>> {
        self.active_or_default_vars()
            .map(|v| Arc::clone(&v.mem_root))
    }

    fn mem_quota_query(&self) -> i64 {
        self.active_or_default_vars()
            .map_or(-1, |v| v.mem_quota_query)
    }

    fn max_chunk_size(&self) -> usize {
        self.active_or_default_vars()
            .map_or(1024, |v| v.max_chunk_size.max(1) as usize)
    }

    fn init_chunk_size(&self) -> usize {
        self.active_or_default_vars()
            .map_or(32, |v| v.init_chunk_size.max(1) as usize)
    }

    fn enable_lazy_cursor_fetch(&self) -> bool {
        self.active_or_default_vars()
            .is_some_and(|v| v.enable_lazy_cursor_fetch)
    }

    fn prepare_for_stmt_fetch(&mut self) {
        prepare_for_stmt_fetch_adapter(self);
    }

    // The new stack's session keeps the chunk allocator (`@@last_sql_use_alloc`); the PoC
    // engine has none.
    fn set_alloc(&mut self, alloc: Option<Arc<dyn tidb_chunk::alloc::Allocator>>) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().set_alloc(alloc);
        }
    }

    fn clear_alloc(
        &mut self,
        alloc: Option<&mut Arc<dyn tidb_chunk::alloc::Allocator>>,
        has_err: bool,
    ) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().clear_alloc(alloc, has_err);
        }
    }

    fn as_tidb_session(&self) -> Option<&tidb_session::Session> {
        self.session
            .router
            .as_ref()
            .map(|r| r.new_stack().session())
    }

    fn as_tidb_session_mut(&mut self) -> Option<&mut tidb_session::Session> {
        self.session
            .router
            .as_mut()
            .map(|r| r.new_stack_mut().session_mut())
    }

    fn sync_binary_prepared_stmts_for_session_states(
        &mut self,
        active: Option<&dyn PreparedStatement>,
    ) {
        if let Some(se) = self
            .session
            .router
            .as_mut()
            .map(|r| r.new_stack_mut().session_mut())
        {
            let mut states = tidb_sessionctx::sessionstates::SessionStates::default();
            let res = tidb_server::driver_tidb::TiDBContext::encode_session_states_for(
                se.vars(),
                &self.stmts,
                active,
                &mut states,
            );
            let encoded = res.map(|()| states.prepared_stmts.unwrap_or_default());
            se.vars_mut().state.server_encoded_prepared_stmts = Some(encoded);
        }
    }

    fn clear_binary_prepared_stmts_for_session_states(&mut self) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().state.server_encoded_prepared_stmts = None;
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::router::newstack::{NewSession, compiled_defaults_cache};
    use crate::router::{
        BoxFut, Engine, NewStack as _, NewStackMode, PocEngine, PocValues, Router,
    };
    use tidb_base::contextutil::WarnLevelError;
    use tidb_metrics::StmtType;
    use tidb_mysql_protocol::{DateTime, Duration as PocDuration, Param, PreparedInfo};
    use tidb_server::buffered_read_conn::BufferedReadConn;
    use tidb_server::conn::ClientConn;
    use tidb_server::driver_tidb::TiDBContext;
    use tidb_sql::Lowered;
    use tokio::io::AsyncReadExt;

    async fn read_packet(stream: &mut tokio::io::DuplexStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 4];
        stream.read_exact(&mut hdr).await.unwrap();
        let len =
            (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
        let mut body = vec![0u8; len];
        if len > 0 {
            stream.read_exact(&mut body).await.unwrap();
        }
        (hdr[3], body)
    }

    pub(super) struct StubPoc {
        values: PocValues,
        in_txn: bool,
        set_applied: usize,
        poc_runs: usize,
        begin_command_calls: usize,
        last_parse_dur: Option<Duration>,
        last_poc_is_select: Option<bool>,
        last_poc_cols: Vec<String>,
        /// The PoC's admissible schema version (`None`: no schema sync).
        schema_version: Option<i64>,
        /// The statement metrics of `PocState` (`None`: not recorded, so that the tests
        /// that leave it off do not move the process-wide counters).
        stmt: Option<crate::StmtMetrics>,
    }

    impl StubPoc {
        fn new() -> Self {
            Self {
                values: PocValues {
                    current_db: None,
                    collation_database: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                },
                in_txn: false,
                set_applied: 0,
                poc_runs: 0,
                begin_command_calls: 0,
                last_parse_dur: None,
                last_poc_is_select: None,
                last_poc_cols: Vec::new(),
                schema_version: None,
                stmt: None,
            }
        }
    }

    impl PocEngine for StubPoc {
        fn admissible_schema_version(&self) -> Option<i64> {
            self.schema_version
        }
        fn in_txn(&self) -> bool {
            self.in_txn
        }
        fn values(&self) -> PocValues {
            self.values.clone()
        }
        fn set_db_from_new(&mut self, db: Option<String>, collation_database: Option<String>) {
            self.values.current_db = db;
            if collation_database.is_some() {
                self.values.collation_database = collation_database;
            }
        }
        fn set_applied(&self) -> usize {
            self.set_applied
        }
        fn begin_command(&mut self) {
            self.set_applied = 0;
            self.begin_command_calls += 1;
            // `PocState::begin_command`.
            if let Some(stmt) = &mut self.stmt {
                stmt.stmt_type = None;
                stmt.show_warnings = false;
            }
        }
        fn start_statement(&mut self, kind: StmtType, parse: Duration) {
            self.last_parse_dur = Some(parse);
            // `PocState::start_statement`.
            if let Some(stmt) = &mut self.stmt {
                stmt.start(kind, parse);
            }
        }
        fn start_new_stack_statement(&mut self, kind: StmtType, parse: Duration) {
            self.last_parse_dur = Some(parse);
            if let Some(stmt) = &mut self.stmt {
                stmt.start_new_stack(kind, parse);
            }
        }
        fn start_fallback_statement(
            &mut self,
            kind: StmtType,
            parse: Duration,
            stmt_already_counted: bool,
            compile_already_recorded: bool,
        ) {
            self.last_parse_dur = Some(parse);
            if let Some(stmt) = &mut self.stmt {
                stmt.start_fallback(kind, parse, stmt_already_counted, compile_already_recorded);
            }
        }
        fn run<'a>(&'a mut self, lowered: &'a Lowered) -> BoxFut<'a, Result<Response, SqlError>> {
            self.poc_runs += 1;
            self.last_poc_is_select = Some(matches!(lowered.stmt, tidb_sql::Statement::Select(_)));
            if let tidb_sql::Statement::Select(sel) = &lowered.stmt {
                self.last_poc_cols = sel
                    .fields
                    .iter()
                    .map(|f| match f {
                        tidb_sql::ir::Field::Expr { alias, text, .. } => {
                            if !alias.is_empty() {
                                alias.clone()
                            } else {
                                text.clone()
                            }
                        }
                        tidb_sql::ir::Field::Wildcard { .. } => "*".to_owned(),
                    })
                    .collect();
            } else {
                self.last_poc_cols.clear();
            }
            let resp = match &lowered.stmt {
                tidb_sql::Statement::Set(assigns) => {
                    self.set_applied = assigns.len();
                    Response::ok()
                }
                _ => Response::ResultSet(PocResultSet {
                    columns: vec![
                        ColumnDef::new("id", ColumnType::LongLong),
                        ColumnDef::new("label", ColumnType::VarString),
                    ],
                    rows: vec![vec![Value::Int(42), Value::from("from_poc")]],
                    warnings: 0,
                }),
            };
            Box::pin(async move { Ok(resp) })
        }
        fn prepare(
            &mut self,
            _stmt_id: u32,
            lowered: Lowered,
        ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
            let info = match &lowered.stmt {
                tidb_sql::Statement::Select(_) => PreparedInfo {
                    param_count: u16::try_from(lowered.param_count).unwrap_or(0),
                    columns: vec![ColumnDef {
                        name: "?".to_owned(),
                        org_name: String::new(),
                        charset: mysql::BinaryDefaultCollationID as u16,
                        column_length: 20,
                        column_type: ColumnType::LongLong,
                        flags: 128, // BINARY_FLAG matching TiDB integer result
                        decimals: 0,
                        ..ColumnDef::new("?", ColumnType::LongLong)
                    }],
                    ..Default::default()
                },
                _ => PreparedInfo {
                    param_count: u16::try_from(lowered.param_count).unwrap_or(0),
                    columns: vec![
                        ColumnDef::new("id", ColumnType::LongLong),
                        ColumnDef::new("label", ColumnType::VarString),
                    ],
                    ..Default::default()
                },
            };
            Box::pin(async move { Ok(info) })
        }
        fn execute(
            &mut self,
            _stmt_id: u32,
            params: Vec<Param>,
        ) -> BoxFut<'_, Result<Response, SqlError>> {
            self.poc_runs += 1;
            let resp = if let Some(first) = params.first() {
                let v = match first.value {
                    Value::Int(i) => i,
                    Value::UInt(u) => u as i64,
                    _ => 42,
                };
                Response::ResultSet(PocResultSet {
                    columns: vec![ColumnDef::new("?", ColumnType::LongLong)],
                    rows: vec![vec![Value::Int(v)], vec![Value::Int(v + 1)]],
                    warnings: 0,
                })
            } else {
                Response::ResultSet(PocResultSet {
                    columns: vec![
                        ColumnDef::new("id", ColumnType::LongLong),
                        ColumnDef::new("label", ColumnType::VarString),
                    ],
                    rows: vec![
                        vec![Value::Int(10), Value::from("p1")],
                        vec![Value::Int(20), Value::from("p2")],
                    ],
                    warnings: 0,
                })
            };
            Box::pin(async move { Ok(resp) })
        }
        fn close(&mut self, _: u32) {}
    }

    struct TestDualPreparedStatement {
        core: PreparedStmtCore,
        new_id: Option<u32>,
    }

    #[async_trait]
    impl PreparedStatement for TestDualPreparedStatement {
        fn id(&self) -> u32 {
            self.core.id()
        }
        async fn execute(
            &mut self,
            ctx: &mut dyn QueryCtx,
            args: Vec<BinaryParam>,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            let stmt_id = self.core.id();
            let dual = ctx
                .as_any_mut()
                .downcast_mut::<TestDualStackCtx>()
                .ok_or_else(|| tidb_base::errors::new("expected TestDualStackCtx"))?;
            match dual
                .router
                .try_execute_prepared_streaming(&mut dual.poc, stmt_id, &args)
                .await
            {
                StreamingOutcome::ResultSet(rs, guards) => {
                    Ok(Some(Box::new(StreamingNewStackResultSet {
                        inner: rs,
                        router_finished: false,
                        _guards: guards,
                    })))
                }
                StreamingOutcome::Ok => Ok(None),
                StreamingOutcome::Error(err) => Err(err),
                StreamingOutcome::Poc(r) => match r.map_err(sql_error_to_base)? {
                    Response::Ok(_) => Ok(None),
                    Response::ResultSet(rs) => Ok(Some(Box::new(MaterializedResultSet::new(rs)))),
                    Response::Encoded(_) => Err(tidb_base::errors::new(
                        "unexpected Response::Encoded on PoC fallback path",
                    )),
                },
            }
        }
        fn needs_reset(&self, _ctx: &dyn QueryCtx) -> bool {
            self.core.needs_reset()
        }
        fn append_param(
            &mut self,
            ctx: &dyn QueryCtx,
            param_id: usize,
            data: &[u8],
        ) -> Result<(), Error> {
            self.core.append_param(ctx, param_id, data)
        }
        fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
            self.core.check_long_data_size(ctx)
        }
        fn num_params(&self) -> usize {
            self.core.num_params()
        }
        fn bound_params(&self) -> &[Option<Vec<u8>>] {
            self.core.bound_params()
        }
        fn set_params_type(&mut self, params_type: Vec<u8>) {
            self.core.set_params_type(params_type);
        }
        fn get_params_type(&self) -> &[u8] {
            self.core.get_params_type()
        }
        fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>) {
            self.core.store_result_set(rs);
        }
        fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
            self.core.get_result_set()
        }
        fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>> {
            self.core.take_result_set()
        }
        async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
            self.core.reset(ctx).await
        }
        async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
            self.core.reset(ctx).await?;
            if let Some(dual) = ctx.as_any_mut().downcast_mut::<TestDualStackCtx>() {
                dual.router.close(&mut dual.poc, self.core.id());
            }
            Ok(())
        }
        fn get_cursor_active(&self) -> bool {
            self.core.get_cursor_active()
        }
        fn set_cursor_active(&mut self, active: bool) {
            self.core.set_cursor_active(active);
        }
        fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>) {
            self.core.store_row_container(container);
        }
        fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
            self.core.get_row_container()
        }
        fn sql(&self) -> &str {
            self.core.sql()
        }
        fn cache_stmt_id(&self) -> Option<u32> {
            self.new_id
        }
    }

    /// Minimal `QueryCtx` wrapper around a `Router` + `StubPoc` exercising the exact same
    /// single-session streaming and PoC fallback wiring as `PocSessionCtx` without needing PD.
    pub(super) struct TestDualStackCtx {
        pub(super) router: Router,
        pub(super) poc: StubPoc,
        pub(super) last_parse_dur: Duration,
        pub(super) last_parsed_sql_bytes: Option<Arc<[u8]>>,
        pub(super) stmts: HashMap<u32, Box<dyn PreparedStatement>>,
        pub(super) next_stmt_id: u32,
        /// Records the command metrics as `PocSessionCtx` does (`add_command_metrics`); off
        /// by default, so that the tests that leave it off do not move the process-wide
        /// counters.
        pub(super) command_metrics: bool,
    }

    impl TestDualStackCtx {
        fn new(router: Router, poc: StubPoc) -> Self {
            Self {
                router,
                poc,
                last_parse_dur: Duration::ZERO,
                last_parsed_sql_bytes: None,
                stmts: HashMap::new(),
                next_stmt_id: 1,
                command_metrics: false,
            }
        }

        async fn execute_stmt_inner(
            &mut self,
            stmt: QueryStmt,
            source_bytes: Option<&[u8]>,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            let parse_dur = self.last_parse_dur;
            let owned_span = if source_bytes.is_none() {
                self.last_parsed_sql_bytes.as_ref().map(Arc::clone)
            } else {
                None
            };
            let span_opt = source_bytes.or(owned_span.as_deref());
            match self
                .router
                .try_query_streaming(&mut self.poc, stmt, span_opt, parse_dur, parse_dur)
                .await
            {
                StreamingOutcome::ResultSet(rs, guards) => {
                    Ok(Some(Box::new(StreamingNewStackResultSet {
                        inner: rs,
                        router_finished: false,
                        _guards: guards,
                    })))
                }
                StreamingOutcome::Ok => Ok(None),
                StreamingOutcome::Error(err) => Err(err),
                StreamingOutcome::Poc(r) => match r.map_err(sql_error_to_base)? {
                    Response::Ok(_) => Ok(None),
                    Response::ResultSet(rs) => Ok(Some(Box::new(MaterializedResultSet::new(rs)))),
                    Response::Encoded(_) => Err(tidb_base::errors::new(
                        "unexpected pre-encoded Response::Encoded on PocSessionCtx fallback path",
                    )),
                },
            }
        }
    }

    #[async_trait]
    impl QueryCtx for TestDualStackCtx {
        fn try_add_metrics(&self, cmd: u8, cost: Duration, err: Option<&Error>) -> bool {
            if !self.command_metrics {
                return false;
            }
            super::add_command_metrics(
                Some(self.router.new_stack().session()),
                None,
                cmd,
                cost,
                err,
            );
            true
        }
        fn command_done(&mut self, total: Duration) {
            // `Session::command_done`: the statement's metrics are recorded.
            if let Some(stmt) = &mut self.poc.stmt {
                stmt.finish(total);
            }
        }
        fn status(&self) -> u16 {
            self.router.new_stack().session().vars().status()
        }
        fn last_message(&self) -> String {
            String::new()
        }
        fn affected_rows(&self) -> u64 {
            0
        }
        fn last_insert_id(&self) -> u64 {
            0
        }
        fn warnings(&self) -> Vec<SQLWarn> {
            self.router
                .new_stack()
                .session()
                .vars()
                .stmt_ctx()
                .get_warnings()
        }
        fn warning_count(&self) -> u16 {
            self.router
                .new_stack()
                .session()
                .vars()
                .stmt_ctx()
                .warning_count()
        }
        fn max_allowed_packet(&self) -> u64 {
            self.router.new_stack().session().vars().max_allowed_packet
        }
        fn connection_id(&self) -> u64 {
            self.router.new_stack().session().vars().connection_id
        }
        fn session_alias(&self) -> String {
            String::new()
        }
        fn enable_redact_log(&self) -> String {
            "OFF".to_owned()
        }
        fn set_connection_status(&mut self, status: i32) {
            self.router
                .new_stack_mut()
                .session_mut()
                .vars_mut()
                .connection_status = status;
        }
        fn add_in_packet_bytes(&self, bytes: u64) {
            self.router
                .new_stack()
                .session()
                .vars()
                .in_packet_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
        fn add_out_packet_bytes(&self, bytes: u64) {
            self.router
                .new_stack()
                .session()
                .vars()
                .out_packet_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
        fn get_character_set_results(&mut self) -> Result<String, Error> {
            self.router
                .new_stack_mut()
                .session_mut()
                .vars_mut()
                .get_session_or_global_system_var("character_set_results")
        }
        fn get_character_set_client(&mut self) -> Result<String, Error> {
            self.router
                .new_stack_mut()
                .session_mut()
                .vars_mut()
                .get_session_or_global_system_var("character_set_client")
        }
        fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
            self.router
                .new_stack()
                .session()
                .vars()
                .global_vars_accessor
                .get_global_sys_var(name)
        }
        fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
            Ok((user.to_owned(), host.to_owned()))
        }
        fn auth_plugin_for_user(&self, _u: &str, _h: &str) -> Result<String, Error> {
            Ok(mysql::AuthNativePassword.to_owned())
        }
        async fn auth(
            &mut self,
            _user: &UserIdentity,
            _auth_data: &[u8],
            _salt: &[u8],
            _is_unix_socket: bool,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn set_port(&mut self, port: &str) {
            self.router.new_stack_mut().session_mut().vars_mut().port = port.to_owned();
        }
        fn set_compression_level(&mut self, level: i32) {
            self.router
                .new_stack_mut()
                .session_mut()
                .vars_mut()
                .compression_level = i64::from(level);
        }
        fn set_compression_algorithm(&mut self, alg: isize) {
            self.router
                .new_stack_mut()
                .session_mut()
                .vars_mut()
                .compression_algorithm = alg as i64;
        }
        fn has_connection_admin_priv(&self) -> bool {
            false
        }
        fn set_client_capability(&mut self, capability: u32) {
            self.router
                .new_stack_mut()
                .session_mut()
                .set_client_capability(capability);
        }
        fn set_collation(&mut self, co_id: i32) -> Result<(), Error> {
            self.router
                .new_stack_mut()
                .session_mut()
                .set_collation(co_id)
        }
        fn set_session_manager(&mut self, sm: Option<Arc<dyn SessionManager>>) {
            self.router
                .new_stack_mut()
                .session_mut()
                .set_session_manager(sm);
        }
        fn show_process(&self) -> Option<Arc<ProcessInfo>> {
            None
        }
        fn sql_killer(&self) -> Arc<SqlKiller> {
            self.router.new_stack().session().sql_killer()
        }
        fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
            self.parse_bytes(sql.as_bytes())
        }
        fn parse_bytes(&mut self, sql: &[u8]) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
            let start = Instant::now();
            let opts = tidb_parser::ParseOptions::default();
            let out = match tidb_parser::parse_bytes(sql, &opts) {
                Ok(out) => out,
                Err(e) => {
                    let sqle = parse_error_bytes(sql, &e);
                    let sql_str = tidb_parser::go_utf8_replace_per_byte(sql);
                    let wrapped = self
                        .router
                        .handle_parse_error(&mut self.poc, &sql_str, sqle);
                    return Err(sql_error_to_base(wrapped));
                }
            };
            self.last_parse_dur = start.elapsed().max(Duration::from_nanos(1));
            let is_exact_single = out.stmts.len() == 1
                && out
                    .stmt_spans
                    .first()
                    .is_some_and(|sp| sp.start() == 0 && sp.end() == sql.len());
            self.last_parsed_sql_bytes = (!is_exact_single).then(|| Arc::from(sql));
            let stmt_meta: Vec<(Vec<u8>, String)> = (0..out.stmts.len())
                .map(|idx| {
                    (
                        out.stmt_raw_bytes(sql, idx).to_vec(),
                        out.stmt_text_decoded(sql, opts.charset_client, idx),
                    )
                })
                .collect();
            Ok((
                out.stmts
                    .into_iter()
                    .zip(stmt_meta)
                    .map(|(node, (orig_bytes, raw_sql))| QueryStmt {
                        node: Box::new(node),
                        raw_sql,
                        orig_bytes,
                        client_enc: tidb_parser::gocharset::encoding::Encoding::UTF8,
                    })
                    .collect(),
                Vec::new(),
            ))
        }
        async fn execute_stmt(
            &mut self,
            stmt: QueryStmt,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            self.execute_stmt_inner(stmt, None).await
        }
        async fn execute_stmt_with_source(
            &mut self,
            stmt: QueryStmt,
            source_sql: &str,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            self.execute_stmt_inner(stmt, Some(source_sql.as_bytes()))
                .await
        }
        async fn execute_stmt_with_source_bytes(
            &mut self,
            stmt: QueryStmt,
            source_bytes: &[u8],
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            self.execute_stmt_inner(stmt, Some(source_bytes)).await
        }
        async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
            self.prepare_bytes(sql.as_bytes()).await
        }
        async fn prepare_bytes(
            &mut self,
            sql: &[u8],
        ) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
            let mut stmt_id = self.next_stmt_id;
            while self.stmts.contains_key(&stmt_id) {
                stmt_id = stmt_id.checked_add(1).unwrap_or(1);
            }
            self.next_stmt_id = stmt_id.checked_add(1).unwrap_or(1);
            let (info, column_infos) = self
                .router
                .prepare_bytes(&mut self.poc, stmt_id, sql)
                .await
                .map_err(sql_error_to_base)?;
            let new_id = self.router.new_stack_stmt_id(stmt_id);
            let param_count = usize::from(info.param_count);
            let columns = prepare_columns_to_infos(&info, column_infos);
            let params: Vec<Info> = (0..param_count)
                .map(|_| Info {
                    tp: mysql::TypeBlob,
                    ..Info::default()
                })
                .collect();
            self.stmts.insert(
                stmt_id,
                Box::new(TestDualPreparedStatement {
                    core: PreparedStmtCore::new(
                        stmt_id,
                        param_count,
                        tidb_parser::go_utf8_replace_per_byte(sql),
                    ),
                    new_id,
                }),
            );
            Ok((stmt_id, columns, params))
        }
        fn get_statement(&self, stmt_id: u32) -> Option<&dyn PreparedStatement> {
            self.stmts.get(&stmt_id).map(|s| s.as_ref())
        }
        fn take_statement(&mut self, stmt_id: u32) -> Option<Box<dyn PreparedStatement>> {
            self.stmts.remove(&stmt_id)
        }
        fn put_statement(&mut self, stmt: Box<dyn PreparedStatement>) {
            self.stmts.insert(stmt.id(), stmt);
        }
        fn set_status_flag(&mut self, flag: u16, on: bool) {
            self.router
                .new_stack_mut()
                .session_mut()
                .vars_mut()
                .set_status_flag(flag, on);
        }
        fn mem_tracker(&self) -> Option<Arc<tidb_memory::tracker::Tracker>> {
            Some(Arc::clone(
                &self.router.new_stack().session().vars().mem_root,
            ))
        }
        fn mem_quota_query(&self) -> i64 {
            self.router.new_stack().session().vars().mem_quota_query
        }
        fn max_chunk_size(&self) -> usize {
            self.router
                .new_stack()
                .session()
                .vars()
                .max_chunk_size
                .max(1) as usize
        }
        fn init_chunk_size(&self) -> usize {
            self.router
                .new_stack()
                .session()
                .vars()
                .init_chunk_size
                .max(1) as usize
        }
        fn enable_lazy_cursor_fetch(&self) -> bool {
            self.router
                .new_stack()
                .session()
                .vars()
                .enable_lazy_cursor_fetch
        }
        fn prepare_for_stmt_fetch(&mut self) {
            let vars = self.router.new_stack_mut().session_mut().vars_mut();
            vars.start_time = tidb_base::gostd::time::now();
            vars.stmt_ctx().set_warnings(Vec::new());
            vars.sys_error_count = 0;
            vars.sys_warning_count = 0;
        }
        fn close(&mut self) -> Result<(), Error> {
            self.stmts.clear();
            self.router.new_stack_mut().session_mut().close();
            Ok(())
        }
        fn as_tidb_session(&self) -> Option<&tidb_session::Session> {
            Some(self.router.new_stack().session())
        }
        fn as_tidb_session_mut(&mut self) -> Option<&mut tidb_session::Session> {
            Some(self.router.new_stack_mut().session_mut())
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
    }

    #[tokio::test]
    async fn dual_stack_single_session_streaming_and_poc_fallback() {
        let mut ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        // Verify NewSession exposes its single embedded TiDBContext directly.
        let ptr_via_ctx: *const tidb_session::Session = ns.tidb_ctx().session();
        let ptr_via_trait: *const tidb_session::Session = ns.session();
        assert_eq!(ptr_via_ctx, ptr_via_trait);
        ns.tidb_ctx_mut().session_mut().set_collation(45).unwrap();
        assert_eq!(
            ns.session().vars().get_system_var("collation_connection").0,
            "utf8mb4_general_ci"
        );

        let poc = StubPoc::new();
        let router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());
        let ctx = TestDualStackCtx::new(router, poc);

        let (server_io, mut client_io) = tokio::io::duplex(16 * 1024);
        let mut cc = ClientConn::new(77);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));

        // 1. New-stack streaming SELECT 1 + 1 -> Route::New -> TiDBContext::execute_stmt -> StreamingNewStackResultSet.
        let (mut stmts, _) = cc.get_ctx_mut().unwrap().parse("SELECT 1 + 1").unwrap();
        let mut rs = cc
            .get_ctx_mut()
            .unwrap()
            .execute_stmt(stmts.remove(0))
            .await
            .unwrap()
            .expect("SELECT 1 + 1 produces streaming TiDBResultSet");
        let (retryable, write_res) = cc
            .write_result_set(&mut *rs, false, mysql::ServerStatusAutocommit, 0, None)
            .await;
        assert!(!retryable);
        write_res.unwrap();
        rs.close(cc.get_ctx_mut().unwrap()).await.unwrap();

        let (seq0, col_cnt) = read_packet(&mut client_io).await;
        assert_eq!((seq0, col_cnt), (0, vec![1]));
        let (seq1, _) = read_packet(&mut client_io).await;
        assert_eq!(seq1, 1);
        let (seq2, row) = read_packet(&mut client_io).await;
        assert_eq!(seq2, 2);
        assert_eq!(row, vec![1, b'2']);
        let (seq3, eof) = read_packet(&mut client_io).await;
        assert_eq!(seq3, 3);
        assert_eq!(eof[0], mysql::EOFHeader);
        assert_eq!(
            cc.get_ctx()
                .unwrap()
                .as_any()
                .downcast_ref::<TestDualStackCtx>()
                .unwrap()
                .router
                .last_stmt()
                .engine,
            Engine::New,
            "StreamingNewStackResultSet::finish must finalize Router to Engine::New"
        );

        // 2. A session SET runs on the new stack (D12.12) in the SAME shared
        //    tidb_session::Session (`max_execution_time = 250`).
        let (mut stmts, _) = cc
            .get_ctx_mut()
            .unwrap()
            .parse("SET SESSION max_execution_time = 250")
            .unwrap();
        assert!(
            cc.get_ctx_mut()
                .unwrap()
                .execute_stmt(stmts.remove(0))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            cc.get_ctx()
                .unwrap()
                .as_tidb_session()
                .unwrap()
                .vars()
                .max_execution_time,
            250
        );

        // 3. PoC fallback SELECT (`SELECT 1` while inside a PoC transaction -> Route::Poc) wraps
        //    rows in MaterializedResultSet and streams cleanly.
        cc.get_ctx_mut()
            .unwrap()
            .as_any_mut()
            .downcast_mut::<TestDualStackCtx>()
            .unwrap()
            .poc
            .in_txn = true;
        cc.pkt_mut().unwrap().set_sequence(0);
        let (mut stmts, _) = cc.get_ctx_mut().unwrap().parse("SELECT 1").unwrap();
        let mut poc_rs = cc
            .get_ctx_mut()
            .unwrap()
            .execute_stmt(stmts.remove(0))
            .await
            .unwrap()
            .expect("PoC fallback SELECT produces MaterializedResultSet");
        let (_, write_res) = cc
            .write_result_set(&mut *poc_rs, false, mysql::ServerStatusAutocommit, 0, None)
            .await;
        write_res.unwrap();
        poc_rs.close(cc.get_ctx_mut().unwrap()).await.unwrap();

        let (seq0, col_cnt) = read_packet(&mut client_io).await;
        assert_eq!((seq0, col_cnt), (0, vec![2]));
        let _ = read_packet(&mut client_io).await;
        let _ = read_packet(&mut client_io).await;
        let (_, row) = read_packet(&mut client_io).await;
        assert_eq!(row, b"\x0242\x08from_poc");
        let (_, eof) = read_packet(&mut client_io).await;
        assert_eq!(eof[0], mysql::EOFHeader);

        let dual = cc
            .get_ctx()
            .unwrap()
            .as_any()
            .downcast_ref::<TestDualStackCtx>()
            .unwrap();
        assert_eq!(dual.poc.poc_runs, 1);
        assert_eq!(dual.router.last_stmt().engine, Engine::Poc);
    }

    #[tokio::test]
    async fn materialized_result_set_encodes_all_common_value_types() {
        let poc_rs = PocResultSet {
            columns: vec![
                ColumnDef::new("i", ColumnType::LongLong),
                ColumnDef::new("u", ColumnType::LongLong)
                    .with_flags(tidb_mysql_protocol::constants::column_flag::UNSIGNED),
                ColumnDef::new("f", ColumnType::Float),
                ColumnDef::new("d", ColumnType::Double),
                ColumnDef::new("dec", ColumnType::NewDecimal),
                ColumnDef::new("s", ColumnType::VarString),
                ColumnDef::new("dt", ColumnType::Datetime),
                ColumnDef::new("tm", ColumnType::Duration),
                ColumnDef::new("n", ColumnType::VarString),
            ],
            rows: vec![vec![
                Value::Int(-7),
                Value::UInt(99),
                Value::Float(1.5),
                Value::Double(2.25),
                Value::Decimal("12.34".to_owned()),
                Value::from("abc"),
                Value::DateTime(DateTime {
                    year: 2026,
                    month: 11,
                    day: 29,
                    hour: 1,
                    minute: 2,
                    second: 3,
                    microsecond: 0,
                }),
                Value::Time(PocDuration {
                    negative: false,
                    hours: 1,
                    minutes: 2,
                    seconds: 3,
                    microseconds: 0,
                }),
                Value::Null,
            ]],
            warnings: 0,
        };

        let mut rs = MaterializedResultSet::new(poc_rs);
        let (server_io, mut client_io) = tokio::io::duplex(16 * 1024);
        let mut cc = ClientConn::new(88);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        let ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let se = ns.tidb_ctx().session();
        let _ = se;
        cc.set_ctx(Some(Box::new(TiDBContext::from_session(
            crate::router::newstack::new_test_session(Box::new(
                crate::router::newstack::ClusterGlobals::compiled_defaults(),
            )),
        ))));

        let (_, res) = cc
            .write_result_set(&mut rs, false, mysql::ServerStatusAutocommit, 0, None)
            .await;
        res.unwrap();
        rs.close(cc.get_ctx_mut().unwrap()).await.unwrap();

        let (_, col_cnt) = read_packet(&mut client_io).await;
        assert_eq!(col_cnt, vec![9]);
        for _ in 0..9 {
            let _ = read_packet(&mut client_io).await;
        }
        let (_, row_pkt) = read_packet(&mut client_io).await;
        // Row ends with 0xfb (NULL marker for column `n`).
        assert_eq!(*row_pkt.last().unwrap(), 0xfb);
        assert!(row_pkt.windows(5).any(|w| w == b"12.34"));
        assert!(row_pkt.windows(3).any(|w| w == b"abc"));
        let (_, eof) = read_packet(&mut client_io).await;
        assert_eq!(eof[0], mysql::EOFHeader);
    }

    #[tokio::test]
    async fn multi_statement_parse_slices_individual_raw_sql_for_fallback_and_records_parse_errors()
    {
        let ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let poc = StubPoc::new();
        let router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());
        let mut ctx = TestDualStackCtx::new(router, poc);

        // Multi-statement batch: stmt 0 (`SELECT 1;`) runs on new stack, stmt 1 (` SELECT 2;`
        // under cost_model_version=1) hits Blocked (EXC.B) and falls back to PoC — proving PoC
        // re-parses ONLY stmt 1's own Go-exact `stmt.Text()` instead of the entire batch, and
        // every statement in the batch sees the same COM_QUERY `DurationParse`.
        let (stmts, warns) = ctx
            .parse("SELECT 1; SELECT 2; SET tidb_opt_agg_push_down = `nextval`()")
            .unwrap();
        assert!(warns.is_empty());
        assert_eq!(stmts.len(), 3);
        assert_eq!(stmts[0].raw_sql, "SELECT 1;");
        assert_eq!(stmts[1].raw_sql, " SELECT 2;");
        assert_eq!(
            stmts[2].raw_sql,
            " SET tidb_opt_agg_push_down = `nextval`()"
        );

        let mut iter = stmts.into_iter();
        let mut rs0 = ctx
            .execute_stmt(iter.next().unwrap())
            .await
            .unwrap()
            .unwrap();
        rs0.close(&mut ctx).await.unwrap();
        assert_eq!(ctx.router.last_stmt().engine, Engine::New);
        let first_parse_dur = ctx.poc.last_parse_dur.unwrap();
        assert!(first_parse_dur > Duration::ZERO);
        assert_eq!(ctx.poc.begin_command_calls, 1);

        // Stmt 1 falls back from Route::New -> Blocked (EXC.B) -> PoC re-parse of ONLY " SELECT 2;"
        // (would fail with 1235 multi-statement error if raw_sql were the whole batch!).
        ctx.as_tidb_session_mut()
            .unwrap()
            .vars_mut()
            .cost_model_version = 1;
        let mut rs1 = ctx
            .execute_stmt(iter.next().unwrap())
            .await
            .unwrap()
            .unwrap();
        rs1.close(&mut ctx).await.unwrap();
        assert_eq!(ctx.poc.last_poc_is_select, Some(true));
        assert_eq!(ctx.router.last_stmt().engine, Engine::Poc);
        assert_eq!(ctx.poc.last_parse_dur, Some(first_parse_dur));
        assert_eq!(ctx.poc.begin_command_calls, 2);

        // Stmt 2 routes directly to PoC and still receives the same COM_QUERY parse duration.
        let rs2 = ctx.execute_stmt(iter.next().unwrap()).await.unwrap();
        assert!(rs2.is_none());
        assert_eq!(ctx.poc.last_poc_is_select, Some(false));
        assert_eq!(ctx.poc.last_parse_dur, Some(first_parse_dur));
        assert_eq!(ctx.poc.begin_command_calls, 3);

        // Buffered `Router::query` must also call `begin_command()` exactly ONCE so parse
        // timing on the production path is never reset before `start_statement`.
        let before_buffered = ctx.poc.begin_command_calls;
        ctx.router.query(&mut ctx.poc, "SELECT 42").await.unwrap();
        assert_eq!(ctx.poc.begin_command_calls, before_buffered + 1);

        // Parse error updates router LastStmtInfo and emits Go-exact within-line column 1064.
        let err = ctx.parse("SELECT 1\nFROM ???").unwrap_err();
        assert_eq!(err.code(), tidb_base::errno::ErrParse as isize);
        let msg = String::from_utf8_lossy(&err.get_msg()).into_owned();
        assert_eq!(
            msg,
            "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 2 column 7 near \"???\" "
        );
    }

    #[test]
    fn tidb_context_and_query_ctx_propagate_live_mdl_slots_to_server_session_manager() {
        use std::collections::HashMap;
        use std::time::SystemTime;
        use tidb_base::tls::TlsConnectionState;
        use tidb_server::driver_tidb::TiDBContext;
        use tidb_server::session_mgr::ServerSessionManager;
        use tidb_sessionctx::session_mgr::SessionManager;

        struct StubDriver;
        #[async_trait]
        impl IDriver for StubDriver {
            async fn open_ctx(
                &self,
                _: u64,
                _: u32,
                _: u8,
                _: &str,
                _: Option<Arc<TlsConnectionState>>,
            ) -> Result<Box<dyn QueryCtx>, Error> {
                unreachable!()
            }
        }

        let mgr = ServerSessionManager::new_standalone();
        let server = tidb_server::server::Server::new(Arc::new(StubDriver), Arc::clone(&mgr), None);
        let mut se = crate::router::newstack::new_test_session(Box::new(
            crate::router::newstack::ClusterGlobals::compiled_defaults(),
        ));
        se.vars_mut().connection_id = 55;
        se.vars_mut()
            .get_related_table_for_mdl()
            .0
            .lock()
            .insert(110, 2);
        se.vars_mut().state.txn_ctx.create_time = Some(SystemTime::now());
        se.vars().sync_live_mdl();

        let tc = TiDBContext::from_session(se);
        let (server_io, _client_io) = tokio::io::duplex(1024);
        let mut cc =
            ClientConn::with_server(55, Arc::clone(&server), BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(tc)));
        cc.sync_session_manager_registration();

        let job_ids = HashMap::from([(1i64, "110".to_owned()), (2i64, "200".to_owned())]);
        let mut jobs = HashMap::from([(1i64, 3i64), (2i64, 3i64)]);
        mgr.check_old_running_txn(&mut jobs, &job_ids);
        assert_eq!(
            jobs,
            HashMap::from([(2i64, 3i64)]),
            "ClientConn registration must wire TiDBContext live_mdl_slots into ServerSessionManager"
        );
        mgr.unregister_conn(55);
    }

    #[tokio::test]
    async fn dual_stack_prepared_statements_and_cursors_streaming_and_fallback() {
        use tokio::io::AsyncWriteExt as _;

        // 0. Uninitialized schema (schema_meta_version == 0) must keep PREPARE on Owner::Poc
        //    instead of hitting "Schema version uninitialized" at EXECUTE.
        let ns_uninit = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let mut poc_uninit = StubPoc::new();
        let mut router_uninit = Router::new(
            NewStackMode::Fallback,
            Box::new(ns_uninit),
            &poc_uninit.values(),
        );
        router_uninit
            .prepare(&mut poc_uninit, 1, "SELECT ?")
            .await
            .unwrap();
        assert_eq!(
            router_uninit.owner(1),
            Some(&crate::router::Owner::Poc(
                crate::router::Reason::SchemaUninitialized
            ))
        );
        let res_uninit = router_uninit
            .execute(
                &mut poc_uninit,
                1,
                vec![Param {
                    ty: ColumnType::LongLong,
                    unsigned: false,
                    value: Value::Int(40),
                }],
            )
            .await;
        assert!(res_uninit.is_ok());
        assert_eq!(router_uninit.last_stmt().engine, Engine::Poc);

        let mut ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        b.init_with_db_infos(vec![], vec![], vec![], 1)
            .await
            .unwrap();
        ns.session_mut()
            .set_domain_info_schema(Arc::new(b.build(1).await));
        let poc = StubPoc::new();
        let router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());
        let ctx = TestDualStackCtx::new(router, poc);

        let (server_io, mut client_io) = tokio::io::duplex(32 * 1024);
        let mut cc = ClientConn::new(89);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));
        let conn_task = tokio::spawn(async move {
            cc.run().await;
        });

        async fn send(s: &mut tokio::io::DuplexStream, payload: &[u8]) {
            let len = payload.len();
            let hdr = [
                (len & 0xff) as u8,
                ((len >> 8) & 0xff) as u8,
                ((len >> 16) & 0xff) as u8,
                0u8,
            ];
            s.write_all(&hdr).await.unwrap();
            s.write_all(payload).await.unwrap();
            s.flush().await.unwrap();
        }

        // 1. Prepare `SELECT ? + 1` -> Owner::Both -> executes & cursors via NewSession (`StreamingNewStackResultSet`).
        let mut prep_new = vec![mysql::ComStmtPrepare];
        prep_new.extend_from_slice(b"SELECT ? + 1");
        send(&mut client_io, &prep_new).await;
        let (_, hdr1) = read_packet(&mut client_io).await;
        assert_eq!(hdr1[0], 0);
        let stmt_new = u32::from_le_bytes([hdr1[1], hdr1[2], hdr1[3], hdr1[4]]);
        let _ = read_packet(&mut client_io).await; // param meta
        let _ = read_packet(&mut client_io).await; // col meta

        let mut exec_cur_new = vec![mysql::ComStmtExecute];
        exec_cur_new.extend_from_slice(&stmt_new.to_le_bytes());
        exec_cur_new.push(mysql::CursorTypeReadOnly as u8);
        exec_cur_new.extend_from_slice(&1u32.to_le_bytes());
        exec_cur_new.push(0x00); // null bitmap
        exec_cur_new.push(1); // new_params_bound
        exec_cur_new.extend_from_slice(&[mysql::TypeLonglong, 0x00]);
        exec_cur_new.extend_from_slice(&40i64.to_le_bytes());
        send(&mut client_io, &exec_cur_new).await;
        let _ = read_packet(&mut client_io).await; // col count
        let _ = read_packet(&mut client_io).await; // col def
        let (_, eof_cur_new) = read_packet(&mut client_io).await;
        assert_ne!(
            u16::from_le_bytes([eof_cur_new[3], eof_cur_new[4]]) & mysql::ServerStatusCursorExists,
            0
        );

        let mut fetch_new = vec![mysql::ComStmtFetch];
        fetch_new.extend_from_slice(&stmt_new.to_le_bytes());
        fetch_new.extend_from_slice(&5u32.to_le_bytes());
        send(&mut client_io, &fetch_new).await;
        let (_, row_new) = read_packet(&mut client_io).await;
        let (_, eof_new_done) = read_packet(&mut client_io).await;
        assert_eq!(i64::from_le_bytes(row_new[2..10].try_into().unwrap()), 41);
        assert_ne!(
            u16::from_le_bytes([eof_new_done[3], eof_new_done[4]]) & mysql::ServerStatusLastRowSend,
            0
        );

        // 2. Prepare a PoC-owned statement (`SET tidb_opt_agg_push_down = `nextval`()`, an
        //    unported function) -> Owner::Poc -> streams via MaterializedResultSet +
        //    multi-batch cursor!
        let mut prep_poc = vec![mysql::ComStmtPrepare];
        prep_poc.extend_from_slice(b"SET tidb_opt_agg_push_down = `nextval`()");
        send(&mut client_io, &prep_poc).await;
        let (_, hdr2) = read_packet(&mut client_io).await;
        assert_eq!(hdr2[0], 0);
        let stmt_poc = u32::from_le_bytes([hdr2[1], hdr2[2], hdr2[3], hdr2[4]]);
        let _ = read_packet(&mut client_io).await; // col 0
        let _ = read_packet(&mut client_io).await; // col 1

        let mut exec_cur_poc = vec![mysql::ComStmtExecute];
        exec_cur_poc.extend_from_slice(&stmt_poc.to_le_bytes());
        exec_cur_poc.push(mysql::CursorTypeReadOnly as u8);
        exec_cur_poc.extend_from_slice(&1u32.to_le_bytes());
        send(&mut client_io, &exec_cur_poc).await;
        let (_, ccnt_poc) = read_packet(&mut client_io).await;
        assert_eq!(ccnt_poc, vec![2]);
        let _ = read_packet(&mut client_io).await;
        let _ = read_packet(&mut client_io).await;
        let (_, eof_poc0) = read_packet(&mut client_io).await;
        assert_ne!(
            u16::from_le_bytes([eof_poc0[3], eof_poc0[4]]) & mysql::ServerStatusCursorExists,
            0
        );

        // Fetch batch 1 (1 row of 2) -> CURSOR_EXISTS.
        let mut fetch_poc = vec![mysql::ComStmtFetch];
        fetch_poc.extend_from_slice(&stmt_poc.to_le_bytes());
        fetch_poc.extend_from_slice(&1u32.to_le_bytes());
        send(&mut client_io, &fetch_poc).await;
        let (_, row_poc1) = read_packet(&mut client_io).await;
        let (_, eof_poc1) = read_packet(&mut client_io).await;
        assert_eq!(i64::from_le_bytes(row_poc1[2..10].try_into().unwrap()), 10);
        assert_eq!(row_poc1[10], 2);
        assert_eq!(&row_poc1[11..13], b"p1");
        assert_ne!(
            u16::from_le_bytes([eof_poc1[3], eof_poc1[4]]) & mysql::ServerStatusCursorExists,
            0
        );

        // Fetch batch 2 (row 2 of 2) -> LAST_ROW_SEND.
        send(&mut client_io, &fetch_poc).await;
        let (_, row_poc2) = read_packet(&mut client_io).await;
        let (_, eof_poc2) = read_packet(&mut client_io).await;
        assert_eq!(i64::from_le_bytes(row_poc2[2..10].try_into().unwrap()), 20);
        assert_ne!(
            u16::from_le_bytes([eof_poc2[3], eof_poc2[4]]) & mysql::ServerStatusLastRowSend,
            0
        );

        // Close statement and verify 1243.
        let mut close_poc = vec![mysql::ComStmtClose];
        close_poc.extend_from_slice(&stmt_poc.to_le_bytes());
        send(&mut client_io, &close_poc).await;
        send(&mut client_io, &exec_cur_poc).await;
        let (_, err_closed) = read_packet(&mut client_io).await;
        assert_eq!(u16::from_le_bytes([err_closed[1], err_closed[2]]), 1243);

        send(&mut client_io, &[mysql::ComQuit]).await;
        conn_task.await.unwrap();
    }

    #[test]
    fn datums_to_params_converts_all_supported_kinds() {
        let mut null_d = Datum::default();
        null_d.set_null();
        let mut dec = MyDecimal::default();
        let _ = dec.from_string(b"123.45");
        let ct = tidb_types::time::from_date(2026, 11, 29, 12, 34, 56, 789);
        let tm = tidb_types::time::new_time(ct, mysql::TypeDatetime, 6);
        let dur = tidb_types::time::Duration {
            duration: -((2 * 3600 + 3 * 60 + 4) * 1_000_000_000 + 500_000),
            fsp: 6,
        };
        let mut d_str = Datum::default();
        d_str.set_string(b"hello".to_vec(), "utf8mb4_bin");

        let datums = vec![
            null_d,
            tidb_types::datum::new_int_datum(-9),
            tidb_types::datum::new_uint_datum(99),
            tidb_types::datum::new_float32_datum(1.5),
            tidb_types::datum::new_float64_datum(2.25),
            tidb_types::datum::new_decimal_datum(dec),
            d_str,
            tidb_types::datum::new_bytes_datum(vec![0xde, 0xad]),
            tidb_types::datum::new_time_datum(tm),
            tidb_types::datum::new_duration_datum(dur),
        ];
        let params = datums_to_params(&datums).unwrap();
        assert_eq!(params[0].value, Value::Null);
        assert_eq!(params[1].value, Value::Int(-9));
        assert_eq!(params[2].value, Value::UInt(99));
        assert!(params[2].unsigned);
        assert_eq!(params[3].value, Value::Float(1.5));
        assert_eq!(params[4].value, Value::Double(2.25));
        assert_eq!(params[5].value, Value::Decimal("123.45".to_owned()));
        assert_eq!(params[6].value, Value::Bytes(b"hello".to_vec()));
        assert_eq!(params[7].value, Value::Bytes(vec![0xde, 0xad]));
        assert_eq!(
            params[8].value,
            Value::DateTime(DateTime {
                year: 2026,
                month: 11,
                day: 29,
                hour: 12,
                minute: 34,
                second: 56,
                microsecond: 789,
            })
        );
        assert_eq!(
            params[9].value,
            Value::Time(PocDuration {
                negative: true,
                hours: 2,
                minutes: 3,
                seconds: 4,
                microseconds: 500,
            })
        );
    }

    #[tokio::test]
    async fn dual_stack_binary_param_after_reset_keeps_warning_on_new_and_router_execute() {
        // 1. Router::execute (NewSession::execute_prepared, newstack.rs) evaluates over-precise
        //    NEWDECIMAL BinaryParam AFTER reset_context_of_stmt even if previous statement was SET.
        let mut ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        b.init_with_db_infos(vec![], vec![], vec![], 1)
            .await
            .unwrap();
        ns.session_mut()
            .set_domain_info_schema(Arc::new(b.build(1).await));
        let mut poc = StubPoc::new();
        let mut router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());

        router.prepare(&mut poc, 1, "SELECT ?").await.unwrap();
        let show_stmt = tidb_parser::parse("SHOW VARIABLES", &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .pop()
            .unwrap();
        {
            let se = router.new_stack_mut().session_mut();
            tidb_executor::select::reset_context_of_stmt(
                se.core_mut(),
                &show_stmt,
                "SHOW VARIABLES",
            )
            .unwrap();
            se.vars_mut()
                .stmt_ctx()
                .append_warning(tidb_base::errors::new("stale new-stack warning"));
        }

        let over_precise = format!("0.{}", "1".repeat(90)).into_bytes();
        let mut raw_vals = vec![u8::try_from(over_precise.len()).unwrap()];
        raw_vals.extend_from_slice(&over_precise);
        router.set_execute_raw_params(tidb_mysql_protocol::RawParams {
            null_bitmap: vec![0x00],
            param_types: vec![mysql::TypeNewDecimal, 0x00],
            param_values: raw_vals.clone(),
            bound: vec![],
        });
        let resp = router
            .execute(
                &mut poc,
                1,
                vec![Param {
                    ty: ColumnType::Decimal,
                    unsigned: false,
                    value: Value::Decimal(String::from_utf8(over_precise.clone()).unwrap()),
                }],
            )
            .await
            .unwrap();
        let Response::Encoded(rs) = resp else {
            panic!("expected Encoded response from NewSession");
        };
        let warns = router
            .new_stack()
            .session()
            .vars()
            .stmt_ctx()
            .get_warnings();
        assert_eq!(
            rs.warnings,
            u16::try_from(warns.len()).unwrap(),
            "EncodedResultSet warning count must match StmtCtx warnings: {warns:?}"
        );
        assert!(
            warns
                .iter()
                .all(|w| !w.err.to_string().contains("stale new-stack warning")),
            "reset_context_of_stmt must clear stale warnings: {warns:?}"
        );
        assert_eq!(
            warns[0].err.code(),
            mysql::WarnDataTruncated as isize,
            "expected ExecBinaryParam WarnDataTruncated (1265), got: {warns:?}"
        );

        // 2. Streaming PoC fallback path via ClientConn + TestDualStackCtx also preserves warning.
        let ns2 = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let poc2 = StubPoc::new();
        let router2 = Router::new(NewStackMode::Fallback, Box::new(ns2), &poc2.values());
        let ctx = TestDualStackCtx::new(router2, poc2);
        let (mut client_io, server_io) = tokio::io::duplex(32 * 1024);
        let mut cc = ClientConn::new(90);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));

        let mut prep = vec![mysql::ComStmtPrepare];
        prep.extend_from_slice(b"SELECT ?");
        cc.dispatch(&prep).await.unwrap();
        let (_, hdr) = read_packet(&mut client_io).await;
        let stmt_id = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
        let _ = read_packet(&mut client_io).await;
        let _ = read_packet(&mut client_io).await;

        let mut exec = vec![mysql::ComStmtExecute];
        exec.extend_from_slice(&stmt_id.to_le_bytes());
        exec.push(0x00);
        exec.extend_from_slice(&1u32.to_le_bytes());
        exec.push(0x00);
        exec.push(0x01);
        exec.extend_from_slice(&[mysql::TypeNewDecimal, 0x00]);
        exec.extend_from_slice(&raw_vals);
        cc.dispatch(&exec).await.unwrap();
        let (_, col_cnt) = read_packet(&mut client_io).await;
        assert_eq!(col_cnt, vec![1]);
        let _ = read_packet(&mut client_io).await; // column def
        let (_, row1) = read_packet(&mut client_io).await;
        assert_eq!(row1[0], 0x00);
        let (_, row2) = read_packet(&mut client_io).await;
        assert_eq!(row2[0], 0x00);
        let (_, eof) = read_packet(&mut client_io).await;
        // Over-precise NEWDECIMAL under Owner::Poc path emits WarnDataTruncated when PoC
        // preserves warnings (default StubPoc drops warnings unless PocState is used, and
        // PocState path is covered directly by `eval_poc_binary_params_uses_stmt_type_ctx_for_truncation_warnings`).
        assert_eq!(eof[0], mysql::EOFHeader);
        let dual = cc
            .get_ctx()
            .unwrap()
            .as_any()
            .downcast_ref::<TestDualStackCtx>()
            .unwrap();
        assert_eq!(dual.poc.poc_runs, 1);
    }

    #[test]
    fn materialized_direct_row_source_matches_chunk_dump_for_all_types() {
        use tidb_server::column::{dump_binary_row, dump_text_row};

        fn col(name: &str, column_type: ColumnType, flags: u16, decimals: u8) -> ColumnDef {
            ColumnDef {
                schema: "sbtest".to_owned(),
                table: String::new(),
                org_table: String::new(),
                name: name.to_owned(),
                org_name: name.to_owned(),
                charset: mysql::DefaultCollationID as u16,
                column_length: 20,
                column_type,
                flags,
                decimals,
            }
        }

        let columns = vec![
            col("c_null", ColumnType::Null, 0, 0),
            col("c_tiny_s", ColumnType::Tiny, 0, 0),
            col("c_tiny_u", ColumnType::Tiny, mysql::UnsignedFlag as u16, 0),
            col("c_short", ColumnType::Short, 0, 0),
            col("c_year0", ColumnType::Year, mysql::UnsignedFlag as u16, 0),
            col("c_year", ColumnType::Year, mysql::UnsignedFlag as u16, 0),
            col("c_long", ColumnType::Long, 0, 0),
            col("c_u64", ColumnType::LongLong, mysql::UnsignedFlag as u16, 0),
            col("c_i64", ColumnType::LongLong, 0, 0),
            col("c_float", ColumnType::Float, 0, 2),
            col("c_double", ColumnType::Double, 0, 31),
            col("c_dec", ColumnType::NewDecimal, 0, 4),
            col("c_varchar", ColumnType::Varchar, 0, 0),
            col("c_date", ColumnType::Date, 0, 0),
            col("c_dt", ColumnType::Datetime, 0, 3),
            col("c_dur", ColumnType::Duration, 0, 2),
            col("c_enum", ColumnType::Enum, 0, 0),
            col("c_set", ColumnType::Set, 0, 0),
            col("c_json", ColumnType::Json, 0, 0),
        ];
        let row = vec![
            Value::Null,
            Value::Int(-17),
            Value::UInt(250),
            Value::Int(-32000),
            Value::Int(0),
            Value::Int(2026),
            Value::Int(123_456_789),
            Value::UInt(u64::MAX - 5),
            Value::Int(i64::MIN + 7),
            Value::Float(12.34),
            Value::Double(9876.54321),
            Value::Decimal("12345.6789".to_owned()),
            Value::Bytes(b"hello-caf\xc3\xa9".to_vec()),
            Value::DateTime(DateTime::date(2026, 11, 30)),
            Value::DateTime(DateTime {
                year: 2026,
                month: 11,
                day: 30,
                hour: 13,
                minute: 27,
                second: 45,
                microsecond: 123_000,
            }),
            Value::Time(PocDuration {
                negative: true,
                hours: 12,
                minutes: 34,
                seconds: 56,
                microseconds: 780_000,
            }),
            Value::Bytes(b"alpha".to_vec()),
            Value::Bytes(b"a,b".to_vec()),
            Value::Bytes(br#"{"k":1}"#.to_vec()),
        ];

        for charset in ["utf8mb4", "latin1"] {
            for binary in [false, true] {
                let mut rs_direct = MaterializedResultSet::new(PocResultSet {
                    columns: columns.clone(),
                    rows: vec![row.clone()],
                    ..Default::default()
                });
                let direct = rs_direct.as_direct_row_source().expect("direct source");
                assert_eq!(direct.num_rows(), 1);
                let mut direct_buf = Vec::new();
                let mut direct_enc = ResultEncoder::new(charset);
                direct
                    .write_row(0, binary, &mut direct_buf, Some(&mut direct_enc))
                    .unwrap();

                let mut rs_chunk = MaterializedResultSet::new(PocResultSet {
                    columns: columns.clone(),
                    rows: vec![row.clone()],
                    ..Default::default()
                });
                let mut chunk = rs_chunk.new_chunk().unwrap();
                assert_eq!(chunk.num_rows(), 0);
                // Populate chunk directly via append_poc_value and format via server column dumpers.
                for (col_idx, (info, val)) in direct.columns().iter().zip(row.iter()).enumerate() {
                    append_poc_value(&mut chunk, col_idx, info, val).unwrap();
                }
                let mut chunk_buf = Vec::new();
                let mut chunk_enc = ResultEncoder::new(charset);
                let chunk_row = chunk.get_row(0);
                if binary {
                    dump_binary_row(
                        &mut chunk_buf,
                        direct.columns(),
                        &chunk_row,
                        Some(&mut chunk_enc),
                    )
                    .unwrap();
                } else {
                    dump_text_row(
                        &mut chunk_buf,
                        direct.columns(),
                        &chunk_row,
                        Some(&mut chunk_enc),
                    )
                    .unwrap();
                }
                assert_eq!(
                    direct_buf, chunk_buf,
                    "mismatch for charset={charset} binary={binary}"
                );
            }
        }

        // TIME with NotFixedDec (decimal = 31): DirectRowSource must match dump_text_row /
        // dump_binary_row behavior (binary succeeds with identical bytes; text matches Go's
        // DumpTextRow panic enforced by govec_protocol).
        let nf_cols = vec![col(
            "c_dur_not_fixed",
            ColumnType::Duration,
            0,
            mysql::NotFixedDec as u8,
        )];
        let nf_row = vec![Value::Time(PocDuration {
            negative: false,
            hours: 12,
            minutes: 34,
            seconds: 56,
            microseconds: 780_000,
        })];
        for binary in [false, true] {
            let mut rs_direct = MaterializedResultSet::new(PocResultSet {
                columns: nf_cols.clone(),
                rows: vec![nf_row.clone()],
                ..Default::default()
            });
            let direct = rs_direct.as_direct_row_source().unwrap();
            let mut direct_buf = Vec::new();
            let direct_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut enc = ResultEncoder::new("utf8mb4");
                direct
                    .write_row(0, binary, &mut direct_buf, Some(&mut enc))
                    .unwrap();
                direct_buf
            }));

            let mut rs_chunk = MaterializedResultSet::new(PocResultSet {
                columns: nf_cols.clone(),
                rows: vec![nf_row.clone()],
                ..Default::default()
            });
            let mut chunk = rs_chunk.new_chunk().unwrap();
            append_poc_value(&mut chunk, 0, &direct.columns()[0], &nf_row[0]).unwrap();
            let mut chunk_buf = Vec::new();
            let chunk_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut enc = ResultEncoder::new("utf8mb4");
                let chunk_row = chunk.get_row(0);
                if binary {
                    dump_binary_row(&mut chunk_buf, direct.columns(), &chunk_row, Some(&mut enc))
                        .unwrap();
                } else {
                    dump_text_row(&mut chunk_buf, direct.columns(), &chunk_row, Some(&mut enc))
                        .unwrap();
                }
                chunk_buf
            }));
            match (direct_res, chunk_res) {
                (Ok(a), Ok(b)) => {
                    assert!(binary);
                    assert_eq!(a, b);
                }
                (Err(_), Err(_)) => assert!(!binary),
                (d, c) => {
                    panic!("NotFixedDec TIME parity mismatch (binary={binary}): {d:?} vs {c:?}")
                }
            }
        }
    }

    #[tokio::test]
    async fn poc_prepared_statement_needs_reset_clears_single_chunk_long_data_limit_flags() {
        use tokio::io::AsyncWriteExt as _;

        // 1. Direct PocPreparedStatement check with single oversized chunk (bound_params stays None).
        let mut session = crate::router::newstack::new_test_session(Box::new(
            crate::router::newstack::ClusterGlobals::compiled_defaults(),
        ));
        session.load_common_global_variables_if_needed().unwrap();
        session.vars_mut().max_allowed_packet = 1024;
        let mut tidb_ctx = TiDBContext::from_session(session);
        let mut poc_stmt =
            PocPreparedStatement::new(1, 1, "SELECT ?".to_owned(), String::new(), Some(1));

        assert!(!poc_stmt.core.needs_reset());
        poc_stmt.append_param(&tidb_ctx, 0, &[b'x'; 1200]).unwrap();
        assert!(
            poc_stmt.bound_params().iter().all(Option::is_none),
            "single oversized chunk leaves bound_params[0] as None"
        );
        assert!(
            poc_stmt.core.needs_reset() && poc_stmt.needs_reset(&tidb_ctx),
            "PocPreparedStatement::needs_reset must detect bound_params_too_large"
        );
        assert_eq!(
            poc_stmt.check_long_data_size(&tidb_ctx).unwrap_err().code(),
            1153
        );
        poc_stmt.reset(&mut tidb_ctx).await.unwrap();
        assert!(!poc_stmt.core.needs_reset());
        poc_stmt.check_long_data_size(&tidb_ctx).unwrap();

        // Single chunk exceeding tidb_mem_quota_query also triggers needs_reset and clears on reset.
        tidb_ctx.session_mut().vars_mut().max_allowed_packet = 64 * 1024;
        tidb_ctx.session_mut().vars_mut().mem_quota_query = 1024;
        poc_stmt.append_param(&tidb_ctx, 0, &[b'y'; 1200]).unwrap();
        assert!(poc_stmt.bound_params().iter().all(Option::is_none));
        assert!(poc_stmt.core.needs_reset() && poc_stmt.needs_reset(&tidb_ctx));
        assert_eq!(
            poc_stmt.check_long_data_size(&tidb_ctx).unwrap_err().code(),
            8175
        );
        poc_stmt.reset(&mut tidb_ctx).await.unwrap();
        assert!(!poc_stmt.core.needs_reset());
        poc_stmt.check_long_data_size(&tidb_ctx).unwrap();

        // 2. ClientConn wire test via TestDualStackCtx (where TestDualPreparedStatement::needs_reset
        // forwards to core.needs_reset()): single-chunk 1153 -> EXECUTE 1153 -> plain EXECUTE succeeds!
        let mut ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        b.init_with_db_infos(vec![], vec![], vec![], 1)
            .await
            .unwrap();
        ns.session_mut()
            .set_domain_info_schema(Arc::new(b.build(1).await));
        let poc = StubPoc::new();
        let router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());
        let mut ctx = TestDualStackCtx::new(router, poc);
        ctx.router
            .new_stack_mut()
            .session_mut()
            .vars_mut()
            .max_allowed_packet = 1024;

        let (server_io, mut client_io) = tokio::io::duplex(32 * 1024);
        let mut cc = ClientConn::new(91);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));

        let mut prep = vec![mysql::ComStmtPrepare];
        prep.extend_from_slice(b"SELECT ?");
        cc.dispatch(&prep).await.unwrap();
        let (_, hdr) = read_packet(&mut client_io).await;
        let stmt_id = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
        let _ = read_packet(&mut client_io).await;
        let _ = read_packet(&mut client_io).await;

        let mut ld = vec![mysql::ComStmtSendLongData];
        ld.extend_from_slice(&stmt_id.to_le_bytes());
        ld.extend_from_slice(&0u16.to_le_bytes());
        ld.extend_from_slice(&[b'a'; 1200]);
        cc.dispatch(&ld).await.unwrap();

        let mut exec_ld = vec![mysql::ComStmtExecute];
        exec_ld.extend_from_slice(&stmt_id.to_le_bytes());
        exec_ld.push(0);
        exec_ld.extend_from_slice(&1u32.to_le_bytes());
        exec_ld.push(0x01);
        exec_ld.push(0x01);
        exec_ld.extend_from_slice(&[mysql::TypeVarString, 0x00]);
        let err = cc.dispatch(&exec_ld).await.expect_err("must surface 1153");
        assert_eq!(err.code(), 1153);

        // Plain inline EXECUTE after 1153 must succeed cleanly.
        let mut exec_ok = vec![mysql::ComStmtExecute];
        exec_ok.extend_from_slice(&stmt_id.to_le_bytes());
        exec_ok.push(0);
        exec_ok.extend_from_slice(&1u32.to_le_bytes());
        exec_ok.push(0x00);
        exec_ok.push(0x01);
        exec_ok.extend_from_slice(&[mysql::TypeLonglong, 0x00]);
        exec_ok.extend_from_slice(&77i64.to_le_bytes());
        cc.dispatch(&exec_ok)
            .await
            .expect("plain EXECUTE after 1153 must succeed");
        let _ = read_packet(&mut client_io).await; // col count
        let _ = read_packet(&mut client_io).await; // col def
        let (_, row) = read_packet(&mut client_io).await;
        assert_eq!(i64::from_le_bytes(row[2..10].try_into().unwrap()), 77);
        let _ = read_packet(&mut client_io).await; // eof
        client_io.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn multi_stmt_and_leading_newline_column_names_across_new_stack_and_poc_lowering() {
        use tokio::io::AsyncWriteExt as _;

        fn decode_col_name(pkt: &[u8]) -> String {
            let mut pos = 0usize;
            for idx in 0..5 {
                let (len, _, n) = tidb_server::util::parse_length_encoded_int(&pkt[pos..]);
                let start = pos + n;
                let end = start + len as usize;
                if idx == 4 {
                    return String::from_utf8_lossy(&pkt[start..end]).into_owned();
                }
                pos = end;
            }
            unreachable!()
        }

        // 1. `--new-stack=fallback` full wire ClientConn::run() on `"SELECT 1; SELECT 1+1"`
        //    and `"\nSELECT 1+1"` (both routed to NewSession streaming path).
        let ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let poc = StubPoc::new();
        let router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());
        let ctx = TestDualStackCtx::new(router, poc);

        let (server_io, mut client_io) = tokio::io::duplex(32 * 1024);
        let mut cc = ClientConn::new(92);
        cc.set_capability(
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF | mysql::ClientMultiStatements,
        );
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));
        let task = tokio::spawn(async move { cc.run().await });

        async fn send_wire(s: &mut tokio::io::DuplexStream, payload: &[u8]) {
            let len = payload.len();
            let hdr = [
                (len & 0xff) as u8,
                ((len >> 8) & 0xff) as u8,
                ((len >> 16) & 0xff) as u8,
                0u8,
            ];
            s.write_all(&hdr).await.unwrap();
            s.write_all(payload).await.unwrap();
            s.flush().await.unwrap();
        }

        let mut q1 = vec![mysql::ComQuery];
        q1.extend_from_slice(b"SELECT 1; SELECT 1+1");
        send_wire(&mut client_io, &q1).await;
        let _ = read_packet(&mut client_io).await; // col count 1
        let (_, col1) = read_packet(&mut client_io).await;
        assert_eq!(decode_col_name(&col1), "1");
        let _ = read_packet(&mut client_io).await; // row 1
        let _ = read_packet(&mut client_io).await; // eof 1

        let _ = read_packet(&mut client_io).await; // col count 2
        let (_, col2) = read_packet(&mut client_io).await;
        assert_eq!(decode_col_name(&col2), "1+1");
        let _ = read_packet(&mut client_io).await; // row 2
        let _ = read_packet(&mut client_io).await; // eof 2

        let mut q2 = vec![mysql::ComQuery];
        q2.extend_from_slice(b"\nSELECT 1+1");
        send_wire(&mut client_io, &q2).await;
        let _ = read_packet(&mut client_io).await; // col count
        let (_, col3) = read_packet(&mut client_io).await;
        assert_eq!(decode_col_name(&col3), "1+1");
        let _ = read_packet(&mut client_io).await; // row
        let _ = read_packet(&mut client_io).await; // eof

        send_wire(&mut client_io, &[mysql::ComQuit]).await;
        task.await.unwrap();

        // 2. PoC fallback path inside `Router::try_query_streaming_with_span` (`Route::Poc` without
        //    reparse, keeping full-query `Span` offsets!) AND `--new-stack=off` AST lowering.
        let ns_poc = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let poc2 = StubPoc::new();
        let router2 = Router::new(NewStackMode::Fallback, Box::new(ns_poc), &poc2.values());
        let mut ctx2 = TestDualStackCtx::new(router2, poc2);
        // Force Route::Poc directly (explicit PoC txn keeps statements on PoC without reparsing;
        // `tidb_snapshot` now runs on the new stack per D05.4).
        ctx2.poc.in_txn = true;

        let sql_multi = "SELECT 1; SELECT 1=1";
        let (stmts, _) = ctx2.parse(sql_multi).unwrap();
        let mut iter = stmts.into_iter();
        let mut rs0 = ctx2
            .execute_stmt_with_source(iter.next().unwrap(), sql_multi)
            .await
            .unwrap()
            .unwrap();
        rs0.close(&mut ctx2).await.unwrap();
        assert_eq!(ctx2.poc.last_poc_cols, vec!["1"]);

        let mut rs1 = ctx2
            .execute_stmt_with_source(iter.next().unwrap(), sql_multi)
            .await
            .unwrap()
            .unwrap();
        rs1.close(&mut ctx2).await.unwrap();
        assert_eq!(ctx2.poc.last_poc_cols, vec!["1=1"]);

        let sql_nl = "\nSELECT 1=1";
        let (stmts_nl, _) = ctx2.parse(sql_nl).unwrap();
        let mut rs_nl = ctx2
            .execute_stmt_with_source(stmts_nl.into_iter().next().unwrap(), sql_nl)
            .await
            .unwrap()
            .unwrap();
        rs_nl.close(&mut ctx2).await.unwrap();
        assert_eq!(ctx2.poc.last_poc_cols, vec!["1=1"]);

        // 3. Verify direct PoC lowering (exact `--new-stack=off` IR lowering).
        for (input, idx, expected_col) in [
            ("SELECT 1; SELECT 1=1", 1, "1=1"),
            ("\nSELECT 1=1", 0, "1=1"),
        ] {
            let out = tidb_parser::parse(input, &tidb_parser::ParseOptions::default()).unwrap();
            let lowered = tidb_sql::ir::lower_statement(&out.stmts[idx], input).unwrap();
            let tidb_sql::Statement::Select(sel) = &lowered.stmt else {
                panic!("expected SELECT");
            };
            let tidb_sql::ir::Field::Expr { text, .. } = &sel.fields[0] else {
                panic!("expected expression field");
            };
            assert_eq!(text, expected_col, "input={input:?} idx={idx}");
        }
    }

    async fn write_err_and_decode_packet(err: &Error) -> (u16, String, String) {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let mut cc = ClientConn::new(93);
        cc.set_capability(mysql::ClientProtocol41);
        cc.set_conn(BufferedReadConn::new(server_io));
        let err_clone = err.clone();
        let writer = tokio::spawn(async move { cc.write_error(&err_clone, None).await });
        let (_, pkt) = read_packet(&mut client_io).await;
        writer.await.unwrap().unwrap();
        assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet: {pkt:?}");
        assert_eq!(pkt[3], b'#', "expected SQLSTATE marker '#': {pkt:?}");
        let code = u16::from_le_bytes([pkt[1], pkt[2]]);
        let state = String::from_utf8(pkt[4..9].to_vec()).unwrap();
        let msg = String::from_utf8(pkt[9..].to_vec()).unwrap();
        (code, state, msg)
    }

    async fn assert_sql_error_matches_go_wire(
        sqle: SqlError,
        expected_code: u16,
        expected_state: &str,
        expected_msg: &str,
    ) {
        let base_err = sql_error_to_base(sqle);
        // Wire ERR packet emitted by `ClientConn::write_error` (`--protocol-engine=server`).
        let (wire_code, wire_state, wire_msg) = write_err_and_decode_packet(&base_err).await;
        assert_eq!(
            (wire_code, wire_state.as_str(), wire_msg.as_str()),
            (expected_code, expected_state, expected_msg),
            "wire ERR packet mismatch for code {expected_code}"
        );

        // Round-trip through router::sql_error, SqlError::from_tidb_error, and SHOW WARNINGS.
        let rt_router = crate::router::sql_error(&base_err);
        assert_eq!(
            (rt_router.code, rt_router.state, rt_router.message.as_str()),
            (expected_code, expected_state, expected_msg),
            "router::sql_error mismatch for code {expected_code}"
        );
        let rt_proto = SqlError::from_tidb_error(&base_err);
        assert_eq!(
            (rt_proto.code, rt_proto.state, rt_proto.message.as_str()),
            (expected_code, expected_state, expected_msg),
            "SqlError::from_tidb_error mismatch for code {expected_code}"
        );
        let warn_rs = crate::warnings_result_set(
            &[SQLWarn {
                level: std::borrow::Cow::Borrowed(tidb_base::contextutil::WarnLevelError),
                err: base_err,
            }],
            true,
        );
        assert_eq!(warn_rs.rows.len(), 1);
        assert_eq!(warn_rs.rows[0][1], Value::Int(i64::from(expected_code)));
        assert_eq!(
            warn_rs.rows[0][2],
            Value::Bytes(expected_msg.as_bytes().to_vec())
        );
    }

    /// Issue #621: `1792` (`ErrCantExecuteInReadOnlyTransaction`, SQLSTATE `25006`) must not
    /// degrade to `1105/HY000` through `sql_error_to_base` -> `ClientConn::write_error`,
    /// matching Go `mysql.NewErr(mysql.ErrCantExecuteInReadOnlyTransaction)` (`pkg/parser/mysql`).
    #[tokio::test]
    async fn sql_error_to_base_preserves_1792_read_only_txn_wire_err() {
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
        assert_sql_error_matches_go_wire(
            crate::read_only_txn_error(),
            go_err.code,
            &go_err.state,
            &go_msg,
        )
        .await;
    }

    /// Issue #621: `1096` (`ErrNoTablesUsed`, SQLSTATE `HY000`) emitted by `constant.rs`
    /// (`SELECT *`) must preserve code, SQLSTATE, and message matching Go `mysql.NewErr(1096)`.
    #[tokio::test]
    async fn sql_error_to_base_preserves_1096_no_tables_used_wire_err() {
        let go_err = mysql::new_err(mysql::ErrNoTablesUsed, vec![]);
        let go_msg = String::from_utf8(go_err.message).unwrap();
        assert_eq!(
            (go_err.code, go_err.state.as_str(), go_msg.as_str()),
            (1096, "HY000", "No tables used")
        );
        assert_sql_error_matches_go_wire(
            SqlError::new(1096, "No tables used"),
            go_err.code,
            &go_err.state,
            &go_msg,
        )
        .await;
    }

    /// Issue #621: `1243` (`ErrUnknownStmtHandler`, SQLSTATE `HY000`) must preserve code,
    /// SQLSTATE, and message matching Go `mysql.NewErr(mysql.ErrUnknownStmtHandler, ...)`
    /// (`pkg/server/conn_stmt.go:148`).
    #[tokio::test]
    async fn sql_error_to_base_preserves_1243_unknown_stmt_handler_wire_err() {
        let go_err = mysql::new_err(
            mysql::ErrUnknownStmtHandler,
            vec![
                tidb_base::gofmt::Arg::go_string(b"999".as_slice()),
                tidb_base::gofmt::Arg::go_string(b"stmt_execute".as_slice()),
            ],
        );
        let go_msg = String::from_utf8(go_err.message).unwrap();
        assert_eq!(
            (go_err.code, go_err.state.as_str(), go_msg.as_str()),
            (
                1243,
                "HY000",
                "Unknown prepared statement handler 999 given to stmt_execute"
            )
        );
        assert_sql_error_matches_go_wire(
            SqlError::new(1243, go_msg.clone()),
            go_err.code,
            &go_err.state,
            &go_msg,
        )
        .await;
    }

    /// Issue #621: `1065` (`ErrEmptyQuery`, SQLSTATE `42000`) must preserve code, SQLSTATE,
    /// and message matching Go `mysql.NewErr(mysql.ErrEmptyQuery)`.
    #[tokio::test]
    async fn sql_error_to_base_preserves_1065_empty_query_wire_err() {
        let go_err = mysql::new_err(mysql::ErrEmptyQuery, vec![]);
        let go_msg = String::from_utf8(go_err.message).unwrap();
        assert_eq!(
            (go_err.code, go_err.state.as_str(), go_msg.as_str()),
            (1065, "42000", "Query was empty")
        );
        assert_sql_error_matches_go_wire(
            SqlError::new(1065, go_msg.clone()),
            go_err.code,
            &go_err.state,
            &go_msg,
        )
        .await;
    }

    /// Workstream B3a (B1 / Lucky M1): `COM_SHADOW_EXEC` through `Router` (`fallback` and
    /// `strict`) and `--new-stack=off` (`as_tidb_session() == None`) must NEVER execute on or
    /// fall back to the frozen PoC engine under `autocommit=0`, `BEGIN`, blocked queries, or
    /// prepared statements — failing closed with `shadow:unsupported` and `poc_runs == 0`.
    #[tokio::test]
    async fn shadow_exec_never_routes_or_falls_back_to_poc_across_modes_and_txn_states() {
        use tidb_server::shadow::{
            SHADOW_ENVELOPE_VERSION, SHADOW_FLAG_IN_EXPLICIT_TXN, SHADOW_FLAG_TS_PINNED,
            SHADOW_PROTO_MODE_BINARY, SHADOW_PROTO_MODE_TEXT, SHADOW_RESULT_KIND_RESULT_SET,
            ShadowEnvelopeHeader, ShadowExecConfig, ShadowTsSource, WireDigest,
        };

        let read_ok_info = |pkt: &[u8]| -> String {
            assert_eq!(pkt[0], mysql::OKHeader, "expected OK packet, got {pkt:?}");
            // aff(1B=0), lid(1B=0), status(2B), warnings(2B), lenenc info msg
            let msg_len = usize::from(pkt[7]);
            String::from_utf8_lossy(&pkt[8..8 + msg_len]).into_owned()
        };

        #[derive(Default)]
        struct CaptureErrHandler(parking_lot::Mutex<Vec<String>>);
        impl tidb_server::shadow::ShadowCompareHandler for CaptureErrHandler {
            fn on_shadow_exec(
                &self,
                input: tidb_server::shadow::ShadowExecInput,
            ) -> tidb_server::shadow::ShadowExecOutcome {
                let msg = input
                    .actual_err_msg
                    .as_deref()
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .unwrap_or_default();
                self.0.lock().push(msg);
                tidb_server::shadow::default_shadow_digest_verdict(&input)
            }
        }

        crate::router::trace::enable();
        for (mode_idx, mode) in [NewStackMode::Fallback, NewStackMode::Strict]
            .into_iter()
            .enumerate()
        {
            let route_conn_id = 77_000 + mode_idx as u64;
            let mut ns =
                NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
            let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
            b.init_with_db_infos(vec![], vec![], vec![], 1)
                .await
                .unwrap();
            ns.session_mut()
                .set_domain_info_schema(Arc::new(b.build(1).await));
            let poc = StubPoc::new();
            let mut router = Router::new(mode, Box::new(ns), &poc.values());
            router.set_connection_id(route_conn_id);
            let ctx = TestDualStackCtx::new(router, poc);
            let err_capture = Arc::new(CaptureErrHandler::default());

            let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
            let mut cc = ClientConn::new(88);
            cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
            cc.set_conn(BufferedReadConn::new(server_io));
            cc.set_shadow_exec_config(Some(ShadowExecConfig {
                enabled: true,
                schema_wait_timeout: Duration::ZERO,
            }));
            cc.set_shadow_compare_handler(Some(
                Arc::clone(&err_capture) as Arc<dyn tidb_server::shadow::ShadowCompareHandler>
            ));
            cc.set_ctx(Some(Box::new(ctx)));

            let pinned_hdr = |flags: u8, inner_cmd: u8| ShadowEnvelopeHeader {
                spec_version: SHADOW_ENVELOPE_VERSION,
                flags,
                read_ts: 450_000_000_000_000_000,
                external_read_ts: tidb_sessiontxn::sctx::ExternalReadTs::Pinned(
                    450_000_000_000_000_000,
                ),
                ts_source: ShadowTsSource::LastQueryInfo,
                expected: WireDigest {
                    proto_mode: if inner_cmd == mysql::ComStmtExecute {
                        SHADOW_PROTO_MODE_BINARY
                    } else {
                        SHADOW_PROTO_MODE_TEXT
                    },
                    result_kind: SHADOW_RESULT_KIND_RESULT_SET,
                    ..WireDigest::default()
                },
                inner_cmd,
            };

            // 1. autocommit=1 SELECT 1 + 1 runs on new stack (poc_runs == 0) and compares.
            cc.dispatch(
                &pinned_hdr(SHADOW_FLAG_TS_PINNED, mysql::ComQuery).encode_packet(b"SELECT 1 + 1"),
            )
            .await
            .unwrap();
            let (_, ok) = read_packet(&mut client_io).await;
            let info = read_ok_info(&ok);
            assert_eq!(
                info, "shadow:mismatch_cols",
                "mode={mode:?}: autocommit=1 runs on new stack and compares against zeroed expected digest"
            );
            assert_eq!(
                cc.get_ctx()
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TestDualStackCtx>()
                    .unwrap()
                    .poc
                    .poc_runs,
                0
            );

            // 2. Prepare a statement (`SELECT 1`), then switch to `autocommit=0`:
            //    both COM_QUERY and COM_STMT_EXECUTE under COM_SHADOW_EXEC must fail closed
            //    with `shadow:unsupported` and `poc_runs == 0`.
            let mut prep = vec![mysql::ComStmtPrepare];
            prep.extend_from_slice(b"SELECT 1");
            cc.dispatch(&prep).await.unwrap();
            let _ = read_packet(&mut client_io).await; // prepare OK
            let _ = read_packet(&mut client_io).await; // 1 col def

            cc.get_ctx_mut()
                .unwrap()
                .as_tidb_session_mut()
                .unwrap()
                .vars_mut()
                .set_status_flag(mysql::ServerStatusAutocommit, false);
            cc.dispatch(
                &pinned_hdr(SHADOW_FLAG_TS_PINNED, mysql::ComQuery).encode_packet(b"SELECT 1 + 1"),
            )
            .await
            .unwrap();
            let (_, ok) = read_packet(&mut client_io).await;
            assert_eq!(
                read_ok_info(&ok),
                "shadow:unsupported",
                "mode={mode:?}: autocommit=0 must fail closed as unsupported, never run PoC"
            );
            assert!(
                err_capture
                    .0
                    .lock()
                    .last()
                    .unwrap()
                    .contains("shadow execution:"),
                "mode={mode:?}: autocommit=0 query must fail explicitly in router, not via backstop"
            );

            let mut exec_payload = Vec::new();
            exec_payload.extend_from_slice(&1u32.to_le_bytes());
            exec_payload.push(0); // flags
            exec_payload.extend_from_slice(&1u32.to_le_bytes());
            cc.dispatch(
                &pinned_hdr(SHADOW_FLAG_TS_PINNED, mysql::ComStmtExecute)
                    .encode_packet(&exec_payload),
            )
            .await
            .unwrap();
            let (_, ok) = read_packet(&mut client_io).await;
            assert_eq!(
                read_ok_info(&ok),
                "shadow:unsupported",
                "mode={mode:?}: prepared EXECUTE under autocommit=0 must fail closed as unsupported"
            );
            assert!(
                err_capture
                    .0
                    .lock()
                    .last()
                    .unwrap()
                    .contains("shadow execution:"),
                "mode={mode:?}: autocommit=0 EXECUTE must fail explicitly in router, not via backstop"
            );
            assert_eq!(
                cc.get_ctx()
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TestDualStackCtx>()
                    .unwrap()
                    .poc
                    .poc_runs,
                0
            );

            // 3. Explicit transaction (`BEGIN`, `poc.in_txn = true`) with `autocommit=1`:
            //    both COM_QUERY and COM_STMT_EXECUTE must fail closed with `poc_runs == 0`.
            cc.get_ctx_mut()
                .unwrap()
                .as_tidb_session_mut()
                .unwrap()
                .vars_mut()
                .set_status_flag(mysql::ServerStatusAutocommit, true);
            cc.get_ctx_mut()
                .unwrap()
                .as_any_mut()
                .downcast_mut::<TestDualStackCtx>()
                .unwrap()
                .poc
                .in_txn = true;
            cc.dispatch(
                &pinned_hdr(
                    SHADOW_FLAG_TS_PINNED | SHADOW_FLAG_IN_EXPLICIT_TXN,
                    mysql::ComQuery,
                )
                .encode_packet(b"SELECT 1 + 1"),
            )
            .await
            .unwrap();
            let (_, ok) = read_packet(&mut client_io).await;
            assert_eq!(
                read_ok_info(&ok),
                "shadow:unsupported",
                "mode={mode:?}: BEGIN / in_txn must fail closed as unsupported"
            );
            assert!(
                err_capture
                    .0
                    .lock()
                    .last()
                    .unwrap()
                    .contains("shadow execution:"),
                "mode={mode:?}: in_txn COM_QUERY must fail explicitly in router"
            );
            cc.dispatch(
                &pinned_hdr(
                    SHADOW_FLAG_TS_PINNED | SHADOW_FLAG_IN_EXPLICIT_TXN,
                    mysql::ComStmtExecute,
                )
                .encode_packet(&exec_payload),
            )
            .await
            .unwrap();
            let (_, ok) = read_packet(&mut client_io).await;
            assert_eq!(
                read_ok_info(&ok),
                "shadow:unsupported",
                "mode={mode:?}: BEGIN / in_txn COM_STMT_EXECUTE must fail closed as unsupported"
            );
            assert!(
                err_capture
                    .0
                    .lock()
                    .last()
                    .unwrap()
                    .contains("shadow execution:"),
                "mode={mode:?}: in_txn COM_STMT_EXECUTE must fail explicitly in router"
            );
            assert_eq!(
                cc.get_ctx()
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TestDualStackCtx>()
                    .unwrap()
                    .poc
                    .poc_runs,
                0
            );

            // 4. Unported query hitting `blocked-by:*` in Fallback mode must NEVER fall back
            //    to PoC; must return `shadow:unsupported` with `poc_runs == 0`.
            cc.get_ctx_mut()
                .unwrap()
                .as_any_mut()
                .downcast_mut::<TestDualStackCtx>()
                .unwrap()
                .poc
                .in_txn = false;
            cc.dispatch(
                &pinned_hdr(SHADOW_FLAG_TS_PINNED, mysql::ComQuery)
                    .encode_packet(b"SELECT 1 UNION SELECT 2"),
            )
            .await
            .unwrap();
            let (_, ok) = read_packet(&mut client_io).await;
            assert_eq!(
                read_ok_info(&ok),
                "shadow:unsupported",
                "mode={mode:?}: blocked query under COM_SHADOW_EXEC must not fall back to PoC"
            );
            assert!(
                err_capture
                    .0
                    .lock()
                    .last()
                    .unwrap()
                    .contains("shadow execution: blocked-by:"),
                "mode={mode:?}: blocked query must return explicit blocked-by shadow error"
            );
            assert_eq!(
                cc.get_ctx()
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TestDualStackCtx>()
                    .unwrap()
                    .poc
                    .poc_runs,
                0
            );

            // 4b. Prepared statement with unknown router owner (not registered on new stack)
            //     must fail closed explicitly rather than delegating to PoC.
            let unknown_res = cc
                .get_ctx_mut()
                .unwrap()
                .as_any_mut()
                .downcast_mut::<TestDualStackCtx>()
                .unwrap();
            unknown_res
                .router
                .new_stack_mut()
                .session_mut()
                .set_external_read_config(tidb_session::ExternalReadConfig {
                    mode: tidb_sessiontxn::sctx::ExternalReadTs::Pinned(450_000_000_000_000_000),
                    schema_wait_timeout: Duration::ZERO,
                });
            let exec_err = match unknown_res
                .router
                .try_execute_prepared_streaming(&mut unknown_res.poc, 999, &[])
                .await
            {
                crate::router::StreamingOutcome::Error(err) => err,
                _ => panic!("unknown stmt owner under shadow must error"),
            };
            assert!(
                String::from_utf8_lossy(&exec_err.get_msg())
                    .contains("prepared statement not registered on new stack"),
                "unexpected unknown-owner error: {exec_err}"
            );
            unknown_res
                .router
                .new_stack_mut()
                .session_mut()
                .clear_external_read_config();
            assert_eq!(unknown_res.poc.poc_runs, 0);

            // 4c. Kill R4 (EXECUTE session-condition guard on genuine Owner::Both): prepare stmt 50
            //     through `Router::prepare` (so `owners` holds `Owner::Both`, NOT `Owner::New`) and
            //     verify `try_execute_prepared_streaming` fails closed with the exact session-condition
            //     reason (`autocommit=0` and `explicit transaction`) and `poc_runs == 0`.
            let before_ids: std::collections::HashSet<u32> = unknown_res
                .router
                .new_stack_mut()
                .session_mut()
                .vars()
                .state
                .prepared_stmts
                .keys()
                .copied()
                .collect();
            unknown_res
                .router
                .prepare(&mut unknown_res.poc, 50, "SELECT 1")
                .await
                .expect("prepare Owner::Both stmt 50");
            assert_eq!(
                unknown_res.router.last_stmt().engine,
                Engine::New,
                "mode={mode:?}: stmt 50 must be prepared on both stacks (Owner::Both)"
            );
            let new_stmt_id = *unknown_res
                .router
                .new_stack_mut()
                .session_mut()
                .vars()
                .state
                .prepared_stmts
                .keys()
                .find(|id| !before_ids.contains(id))
                .expect("new-stack stmt id created by Router::prepare");

            unknown_res
                .router
                .new_stack_mut()
                .session_mut()
                .vars_mut()
                .set_status_flag(mysql::ServerStatusAutocommit, false);
            unknown_res
                .router
                .new_stack_mut()
                .session_mut()
                .set_external_read_config(tidb_session::ExternalReadConfig {
                    mode: tidb_sessiontxn::sctx::ExternalReadTs::Pinned(450_000_000_000_000_000),
                    schema_wait_timeout: Duration::ZERO,
                });
            let ac_err = match unknown_res
                .router
                .try_execute_prepared_streaming(&mut unknown_res.poc, 50, &[])
                .await
            {
                crate::router::StreamingOutcome::Error(err) => err,
                _ => panic!("mode={mode:?}: Owner::Both EXECUTE under autocommit=0 must error"),
            };
            let ac_msg = String::from_utf8_lossy(&ac_err.get_msg()).into_owned();
            assert!(
                ac_msg.contains("shadow execution:") && ac_msg.contains("autocommit=0"),
                "mode={mode:?}: expected autocommit=0 shadow error on Owner::Both EXECUTE, got `{ac_msg}`"
            );
            assert_eq!(unknown_res.poc.poc_runs, 0);

            unknown_res
                .router
                .new_stack_mut()
                .session_mut()
                .vars_mut()
                .set_status_flag(mysql::ServerStatusAutocommit, true);
            unknown_res.poc.in_txn = true;
            let txn_err = match unknown_res
                .router
                .try_execute_prepared_streaming(&mut unknown_res.poc, 50, &[])
                .await
            {
                crate::router::StreamingOutcome::Error(err) => err,
                _ => panic!("mode={mode:?}: Owner::Both EXECUTE under in_txn must error"),
            };
            let txn_msg = String::from_utf8_lossy(&txn_err.get_msg()).into_owned();
            assert!(
                txn_msg.contains("shadow execution:") && txn_msg.contains("explicit transaction"),
                "mode={mode:?}: expected explicit transaction shadow error on Owner::Both EXECUTE, got `{txn_msg}`"
            );
            assert_eq!(unknown_res.poc.poc_runs, 0);
            unknown_res.poc.in_txn = false;

            // 4d. Kill R3 (EXECUTE `!external_shadow` fallback flag on genuine Owner::Both in
            //     Fallback mode): swap stmt 50's cached new-stack AST to an unported UNION so
            //     `NewStack::execute_prepared_streaming` returns `blocked-by:*`, and verify
            //     `try_execute_prepared_streaming` returns the blocked error without falling back to PoC.
            let union_stmt = tidb_parser::Parser::new()
                .parse(
                    "SELECT 1 UNION SELECT 2",
                    &tidb_parser::ParseOptions::default(),
                )
                .unwrap()
                .stmts
                .pop()
                .unwrap();
            {
                let se = unknown_res.router.new_stack_mut().session_mut();
                let ps_any = se
                    .vars()
                    .get_prepared_stmt_by_id(new_stmt_id)
                    .expect("cached prepared stmt");
                let ps = ps_any
                    .downcast::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
                    .expect("PlanCacheStmt");
                *ps.lock().prepared_ast.stmt = union_stmt;
            }
            let blocked_exec_err = match unknown_res
                .router
                .try_execute_prepared_streaming(&mut unknown_res.poc, 50, &[])
                .await
            {
                crate::router::StreamingOutcome::Error(err) => err,
                _ => panic!(
                    "mode={mode:?}: Owner::Both blocked EXECUTE under shadow must error, never fall back to PoC"
                ),
            };
            let blocked_exec_msg =
                String::from_utf8_lossy(&blocked_exec_err.get_msg()).into_owned();
            assert!(
                blocked_exec_msg.contains("shadow execution: blocked-by:")
                    || tidb_base::blocked::blocked_by(&blocked_exec_err).is_some(),
                "mode={mode:?}: expected blocked-by error from Owner::Both EXECUTE, got `{blocked_exec_msg}`"
            );
            assert_eq!(
                unknown_res.poc.poc_runs, 0,
                "mode={mode:?}: R3 fallback flag must never allow PoC execution under shadow"
            );
            let routed = crate::router::trace::get(route_conn_id);
            assert_eq!(
                routed.engine, "none",
                "mode={mode:?}: R3 fallback flag must record route engine='none' (NOWHERE), got `{routed:?}`"
            );
            unknown_res
                .router
                .new_stack_mut()
                .session_mut()
                .clear_external_read_config();
            crate::router::trace::forget(route_conn_id);
        }

        // 5. `--new-stack=off` (`as_tidb_session() == None`): must fail closed with
        //    `shadow:unsupported` and never execute the query on the PoC engine.
        struct OffModeCtx(TestDualStackCtx);
        #[async_trait]
        impl QueryCtx for OffModeCtx {
            fn status(&self) -> u16 {
                self.0.status()
            }
            fn last_message(&self) -> String {
                self.0.last_message()
            }
            fn affected_rows(&self) -> u64 {
                self.0.affected_rows()
            }
            fn last_insert_id(&self) -> u64 {
                self.0.last_insert_id()
            }
            fn warnings(&self) -> Vec<SQLWarn> {
                self.0.warnings()
            }
            fn warning_count(&self) -> u16 {
                self.0.warning_count()
            }
            fn max_allowed_packet(&self) -> u64 {
                self.0.max_allowed_packet()
            }
            fn connection_id(&self) -> u64 {
                self.0.connection_id()
            }
            fn session_alias(&self) -> String {
                self.0.session_alias()
            }
            fn enable_redact_log(&self) -> String {
                self.0.enable_redact_log()
            }
            fn set_connection_status(&mut self, s: i32) {
                self.0.set_connection_status(s)
            }
            fn add_in_packet_bytes(&self, b: u64) {
                self.0.add_in_packet_bytes(b)
            }
            fn add_out_packet_bytes(&self, b: u64) {
                self.0.add_out_packet_bytes(b)
            }
            fn get_character_set_results(&mut self) -> Result<String, Error> {
                self.0.get_character_set_results()
            }
            fn get_character_set_client(&mut self) -> Result<String, Error> {
                self.0.get_character_set_client()
            }
            fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
                self.0.get_global_system_var(name)
            }
            fn match_identity(&self, u: &str, h: &str) -> Result<(String, String), Error> {
                self.0.match_identity(u, h)
            }
            fn auth_plugin_for_user(&self, u: &str, h: &str) -> Result<String, Error> {
                self.0.auth_plugin_for_user(u, h)
            }
            async fn auth(
                &mut self,
                u: &tidb_parser::auth::UserIdentity,
                d: &[u8],
                s: &[u8],
                sock: bool,
            ) -> Result<(), Error> {
                self.0.auth(u, d, s, sock).await
            }
            fn set_port(&mut self, p: &str) {
                self.0.set_port(p)
            }
            fn set_compression_level(&mut self, l: i32) {
                self.0.set_compression_level(l)
            }
            fn set_compression_algorithm(&mut self, a: isize) {
                self.0.set_compression_algorithm(a)
            }
            fn has_connection_admin_priv(&self) -> bool {
                self.0.has_connection_admin_priv()
            }
            fn set_collation(&mut self, c: i32) -> Result<(), Error> {
                self.0.set_collation(c)
            }
            fn set_session_manager(
                &mut self,
                sm: Option<Arc<dyn tidb_sessionctx::session_mgr::SessionManager>>,
            ) {
                self.0.set_session_manager(sm)
            }
            fn show_process(&self) -> Option<Arc<tidb_sessionctx::session_mgr::ProcessInfo>> {
                self.0.show_process()
            }
            fn sql_killer(&self) -> Arc<SqlKiller> {
                self.0.sql_killer()
            }
            fn idle_transaction_timeout(&self) -> i64 {
                self.0.idle_transaction_timeout()
            }
            fn in_txn(&self) -> bool {
                self.0.in_txn()
            }
            fn set_process_info(&mut self, s: &str, t: std::time::SystemTime, c: u8, ts: u64) {
                self.0.set_process_info(s, t, c, ts)
            }
            fn set_command_value(&mut self, c: u8) {
                self.0.set_command_value(c)
            }
            fn reset_packet_bytes(&self) {
                self.0.reset_packet_bytes()
            }
            fn command_done(&mut self, total: Duration) {
                self.0.command_done(total)
            }
            fn set_in_multi_stmts(&mut self, b: bool) {
                self.0.set_in_multi_stmts(b)
            }
            fn multi_statement_mode(&self) -> i64 {
                self.0.multi_statement_mode()
            }
            fn append_warnings(&mut self, w: &[SQLWarn]) {
                self.0.append_warnings(w)
            }
            fn parse(&mut self, s: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
                self.0.parse(s)
            }
            async fn execute_stmt(
                &mut self,
                s: QueryStmt,
            ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
                panic!(
                    "--new-stack=off must never execute COM_SHADOW_EXEC inner statement: {}",
                    s.raw_sql
                );
            }
            async fn field_list(&mut self, t: &str) -> Result<Vec<Info>, Error> {
                self.0.field_list(t).await
            }
            fn get_statement(&self, id: u32) -> Option<&dyn PreparedStatement> {
                self.0.get_statement(id)
            }
            fn take_statement(&mut self, id: u32) -> Option<Box<dyn PreparedStatement>> {
                self.0.take_statement(id)
            }
            fn put_statement(&mut self, s: Box<dyn PreparedStatement>) {
                self.0.put_statement(s)
            }
            async fn prepare(&mut self, s: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
                self.0.prepare(s).await
            }
            fn set_status_flag(&mut self, f: u16, on: bool) {
                self.0.set_status_flag(f, on)
            }
            fn set_client_capability(&mut self, c: u32) {
                self.0.set_client_capability(c)
            }
            fn set_retrying(&mut self, r: bool) {
                self.0.set_retrying(r)
            }
            fn on_stmt_error_for_next_action(
                &mut self,
                p: StmtErrorHandlePoint,
                e: Error,
            ) -> (StmtErrorAction, Result<(), Error>) {
                self.0.on_stmt_error_for_next_action(p, e)
            }
            fn as_tidb_session(&self) -> Option<&tidb_session::Session> {
                None
            }
            fn as_tidb_session_mut(&mut self) -> Option<&mut tidb_session::Session> {
                None
            }
            fn close(&mut self) -> Result<(), Error> {
                self.0.close()
            }
            fn as_any(&self) -> &dyn Any {
                self
            }
            fn as_any_mut(&mut self) -> &mut dyn Any {
                self
            }
        }

        let ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let poc = StubPoc::new();
        let router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());
        let off_ctx = OffModeCtx(TestDualStackCtx::new(router, poc));
        let (server_io, mut client_io) = tokio::io::duplex(16 * 1024);
        let mut cc = ClientConn::new(89);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_shadow_exec_config(Some(ShadowExecConfig {
            enabled: true,
            schema_wait_timeout: Duration::ZERO,
        }));
        let off_capture = Arc::new(CaptureErrHandler::default());
        cc.set_shadow_compare_handler(Some(
            Arc::clone(&off_capture) as Arc<dyn tidb_server::shadow::ShadowCompareHandler>
        ));
        cc.set_ctx(Some(Box::new(off_ctx)));
        let hdr = ShadowEnvelopeHeader {
            spec_version: SHADOW_ENVELOPE_VERSION,
            flags: SHADOW_FLAG_TS_PINNED,
            read_ts: 450_000_000_000_000_000,
            external_read_ts: tidb_sessiontxn::sctx::ExternalReadTs::Pinned(
                450_000_000_000_000_000,
            ),
            ts_source: ShadowTsSource::LastQueryInfo,
            expected: WireDigest {
                proto_mode: SHADOW_PROTO_MODE_TEXT,
                result_kind: SHADOW_RESULT_KIND_RESULT_SET,
                ..WireDigest::default()
            },
            inner_cmd: mysql::ComQuery,
        };
        cc.dispatch(&hdr.encode_packet(b"SELECT 1 + 1"))
            .await
            .unwrap();
        let (_, ok) = read_packet(&mut client_io).await;
        assert_eq!(read_ok_info(&ok), "shadow:unsupported");
        assert!(
            off_capture
                .0
                .lock()
                .last()
                .unwrap()
                .contains("requires new-stack session"),
            "--new-stack=off must fail explicitly with requires new-stack session"
        );
    }

    // -----------------------------------------------------------------------
    // #628 Protocol Error & Warning Parity Tests (Items 1, 2, 3 across
    // --new-stack=off, fallback, and strict)
    // -----------------------------------------------------------------------

    /// Realistic PoC engine backing `ParityCtx` so dual-stack (`fallback`/`strict`) and
    /// `--new-stack=off` wire tests exercise `USE`, `COM_INIT_DB`, `SET`, `SHOW WARNINGS`,
    /// `SHOW ERRORS`, `@@warning_count`/`@@error_count`, `SELECT 1/0`, warning-before-error,
    /// `COM_STMT_PREPARE` (`parse_prepare_bytes` / `Router::prepare_inner_bytes`), and
    /// `COM_STMT_EXECUTE` over real `ClientConn` wire packets.
    pub(super) struct ParityPoc {
        values: PocValues,
        in_txn: bool,
        warnings: Vec<SQLWarn>,
        prev_stmt: crate::router::LastStmtInfo,
        stmts: HashMap<u32, tidb_sql::Statement>,
        set_applied: usize,
        vars: Box<tidb_sessionctx::variable::session::SessionVars>,
    }

    impl ParityPoc {
        fn new() -> Self {
            Self {
                values: PocValues {
                    current_db: Some("test".to_owned()),
                    collation_database: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                },
                in_txn: false,
                warnings: Vec::new(),
                prev_stmt: crate::router::LastStmtInfo::default(),
                stmts: HashMap::new(),
                set_applied: 0,
                vars: crate::build_default_vars(
                    crate::router::newstack::ClusterGlobals::compiled_defaults(),
                    &[],
                )
                .unwrap(),
            }
        }

        fn run_stmt_inner(&mut self, stmt: &tidb_sql::Statement) -> Result<Response, SqlError> {
            match stmt {
                tidb_sql::Statement::ShowWarnings { errors } => Ok(Response::ResultSet(
                    crate::warnings_result_set(&self.warnings, *errors),
                )),
                tidb_sql::Statement::Use(db) => {
                    self.warnings.clear();
                    if db.eq_ignore_ascii_case("test") {
                        self.values.current_db = Some(db.clone());
                        Ok(Response::ok())
                    } else {
                        Err(SqlError::bad_db(db))
                    }
                }
                tidb_sql::Statement::Set(assigns) => {
                    self.warnings.clear();
                    for a in assigns {
                        if let tidb_sql::ir::SetAssignment::SysVar { name, .. } = a {
                            if name.eq_ignore_ascii_case("tx_isolation") {
                                return Err(SqlError::new(
                                    8048,
                                    "The isolation level 'SERIALIZABLE' is not supported. Set tidb_skip_isolation_level_check=1 to skip this error",
                                ));
                            }
                            if name.eq_ignore_ascii_case("no_such_var_628") {
                                return Err(SqlError::new(
                                    1193,
                                    "Unknown system variable 'no_such_var_628'",
                                ));
                            }
                            if name.eq_ignore_ascii_case("tidb_opt_agg_push_down") {
                                // Emit a warning before failing to verify warning-before-error
                                // count parity across Off, Fallback, and Strict (a variable
                                // outside the PoC-honoured set, whose SET stays on the PoC).
                                self.warnings.push(SQLWarn {
                                    level: WarnLevelWarning.into(),
                                    err: tidb_base::errors::new(
                                        "noop variable warning before error",
                                    ),
                                });
                                return Err(SqlError::new(
                                    1054,
                                    "Unknown column 'bad_col' in 'field list'",
                                ));
                            }
                        }
                    }
                    self.set_applied = assigns.len();
                    Ok(Response::ok())
                }
                tidb_sql::Statement::Select(sel) => {
                    self.warnings.clear();
                    if let Some(from) = &sel.from {
                        // Simulate table lookup failure for unknown table on PoC path.
                        let table_name = format!("{from:?}");
                        if table_name.contains("no_such_table_628") {
                            return Err(SqlError::new(
                                1146,
                                "Table 'test.no_such_table_628' doesn't exist",
                            ));
                        }
                        if table_name.contains("warn_then_fail_628") {
                            // Emit a warning first, then fail with 1054 to verify count parity.
                            self.warnings.push(SQLWarn {
                                level: WarnLevelWarning.into(),
                                err: tidb_base::errors::new("noop variable warning before error"),
                            });
                            return Err(SqlError::new(
                                1054,
                                "Unknown column 'bad_col' in 'field list'",
                            ));
                        }
                    }
                    // Handle `SELECT @@warning_count, @@error_count` and `SELECT 1/0` in --new-stack=off.
                    let mut env = crate::constant::ConstEnv {
                        server_version: "8.0.11-TiDB-v8.5.8",
                        current_db: self.values.current_db.as_deref(),
                        user: "root@127.0.0.1",
                        current_user: "root@%",
                        connection_id: 628,
                        have_ssl: "DISABLED",
                        vars: &mut self.vars,
                        warnings: &mut self.warnings,
                    };
                    self.prev_stmt.apply_to(env.vars);
                    let mut rs = env.select(sel, &[])?;
                    rs.warnings = crate::stmt_wire_warning_count(false, self.warnings.len());
                    Ok(Response::ResultSet(rs))
                }
                _ => {
                    self.warnings.clear();
                    Ok(Response::ok())
                }
            }
        }
    }

    impl PocEngine for ParityPoc {
        fn admissible_schema_version(&self) -> Option<i64> {
            Some(1)
        }
        fn in_txn(&self) -> bool {
            self.in_txn
        }
        fn txn_write_error(&mut self, stmt: &tidb_parser::ast::Stmt) -> Option<SqlError> {
            if self.in_txn && tidb_sql::ir::writes_in_txn(stmt) {
                Some(SqlError::new(
                    1792,
                    "Cannot execute statement in a READ ONLY transaction.",
                ))
            } else {
                None
            }
        }
        fn values(&self) -> PocValues {
            self.values.clone()
        }
        fn set_db_from_new(&mut self, db: Option<String>, collation_database: Option<String>) {
            self.values.current_db = db;
            if collation_database.is_some() {
                self.values.collation_database = collation_database;
            }
        }
        fn set_applied(&self) -> usize {
            self.set_applied
        }
        fn begin_command(&mut self) {
            self.set_applied = 0;
        }
        fn start_statement(&mut self, _: StmtType, _: Duration) {}
        fn start_new_stack_statement(&mut self, _: StmtType, _: Duration) {}
        fn start_fallback_statement(&mut self, _: StmtType, _: Duration, _: bool, _: bool) {}
        fn run<'a>(&'a mut self, lowered: &'a Lowered) -> BoxFut<'a, Result<Response, SqlError>> {
            let res = self.run_stmt_inner(&lowered.stmt);
            Box::pin(async move { res })
        }
        fn prepare(
            &mut self,
            stmt_id: u32,
            lowered: Lowered,
        ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
            self.warnings.clear();
            let param_count = u16::try_from(lowered.param_count).unwrap_or(0);
            if let tidb_sql::Statement::Select(sel) = &lowered.stmt
                && let Some(from) = &sel.from
                && format!("{from:?}").contains("no_such_table_628")
            {
                return Box::pin(async {
                    Err(SqlError::new(
                        1146,
                        "Table 'test.no_such_table_628' doesn't exist",
                    ))
                });
            }
            self.stmts.insert(stmt_id, lowered.stmt);
            Box::pin(async move {
                Ok(PreparedInfo {
                    param_count,
                    columns: vec![ColumnDef::new("1", ColumnType::LongLong)],
                    ..Default::default()
                })
            })
        }
        fn execute(
            &mut self,
            stmt_id: u32,
            _params: Vec<Param>,
        ) -> BoxFut<'_, Result<Response, SqlError>> {
            let stmt = self.stmts.get(&stmt_id).cloned();
            let res = match stmt {
                Some(s) => self.run_stmt_inner(&s),
                None => Err(SqlError::unknown_stmt(stmt_id, "stmt_execute")),
            };
            Box::pin(async move { res })
        }
        fn close(&mut self, stmt_id: u32) {
            self.stmts.remove(&stmt_id);
        }
        fn clear_warnings(&mut self) {
            self.warnings.clear();
        }
        fn warning_count(&self) -> i64 {
            self.warnings.len() as i64
        }
        fn warnings(&self) -> Vec<SQLWarn> {
            self.warnings.clone()
        }
        fn set_prev_stmt(&mut self, last: &crate::router::LastStmtInfo) {
            self.prev_stmt = last.clone();
        }
        fn append_error_warning(&mut self, warn: SQLWarn) {
            self.warnings.push(warn);
        }
    }

    struct ParityPreparedStmt {
        core: PreparedStmtCore,
        stmt_db: String,
        new_id: Option<u32>,
    }

    #[async_trait]
    impl PreparedStatement for ParityPreparedStmt {
        fn id(&self) -> u32 {
            self.core.id()
        }
        async fn execute(
            &mut self,
            ctx: &mut dyn QueryCtx,
            args: Vec<BinaryParam>,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            let stmt_id = self.core.id();
            let pctx = ctx
                .as_any_mut()
                .downcast_mut::<ParityCtx>()
                .ok_or_else(|| tidb_base::errors::new("expected ParityCtx"))?;
            pctx.execute_prepared_inner(stmt_id, &args).await
        }
        fn needs_reset(&self, _ctx: &dyn QueryCtx) -> bool {
            self.core.needs_reset()
        }
        fn append_param(
            &mut self,
            ctx: &dyn QueryCtx,
            param_id: usize,
            data: &[u8],
        ) -> Result<(), Error> {
            self.core.append_param(ctx, param_id, data)
        }
        fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
            self.core.check_long_data_size(ctx)
        }
        fn num_params(&self) -> usize {
            self.core.num_params()
        }
        fn bound_params(&self) -> &[Option<Vec<u8>>] {
            self.core.bound_params()
        }
        fn set_params_type(&mut self, params_type: Vec<u8>) {
            self.core.set_params_type(params_type);
        }
        fn get_params_type(&self) -> &[u8] {
            self.core.get_params_type()
        }
        fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>) {
            self.core.store_result_set(rs);
        }
        fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
            self.core.get_result_set()
        }
        fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>> {
            self.core.take_result_set()
        }
        async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
            self.core.reset(ctx).await
        }
        async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
            self.core.reset(ctx).await?;
            if let Some(pctx) = ctx.as_any_mut().downcast_mut::<ParityCtx>() {
                if let Some(router) = pctx.router.as_mut() {
                    router.close(&mut pctx.poc, self.core.id());
                } else {
                    pctx.poc.close(self.core.id());
                }
            }
            Ok(())
        }
        fn get_cursor_active(&self) -> bool {
            self.core.get_cursor_active()
        }
        fn set_cursor_active(&mut self, active: bool) {
            self.core.set_cursor_active(active);
        }
        fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>) {
            self.core.store_row_container(container);
        }
        fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
            self.core.get_row_container()
        }
        fn sql(&self) -> &str {
            self.core.sql()
        }
        fn cache_stmt_id(&self) -> Option<u32> {
            self.new_id
        }
        fn fallback_stmt_db(&self) -> Option<&str> {
            self.new_id.is_none().then_some(self.stmt_db.as_str())
        }
    }

    /// Mirrors `PocSessionCtx` across `--new-stack=off`, `fallback`, and `strict` without PD.
    pub(super) struct ParityCtx {
        pub(super) router: Option<Router>,
        pub(super) poc: ParityPoc,
        last_was_new_stack: bool,
        last_ok: OkInfo,
        stmts: HashMap<u32, Box<dyn PreparedStatement>>,
        next_stmt_id: u32,
        last_parsed_sql_bytes: Option<Arc<[u8]>>,
        /// `PocState::prepare_text_failed` of the harness's `--new-stack=off` prepare.
        poc_prepare_text_failed: bool,
    }

    impl PocAdapterParts for ParityCtx {
        fn warnings_mut(&mut self) -> &mut Vec<SQLWarn> {
            &mut self.poc.warnings
        }
        fn prev_stmt_mut(&mut self) -> &mut crate::router::LastStmtInfo {
            &mut self.poc.prev_stmt
        }
        fn default_vars_mut(
            &mut self,
        ) -> Option<&mut tidb_sessionctx::variable::session::SessionVars> {
            Some(&mut self.poc.vars)
        }
        fn last_ok_mut(&mut self) -> &mut OkInfo {
            &mut self.last_ok
        }
        fn last_was_new_stack_mut(&mut self) -> &mut bool {
            &mut self.last_was_new_stack
        }
        fn router_mut(&mut self) -> Option<&mut crate::router::Router> {
            self.router.as_mut()
        }
        fn router_last_engine_is_new(&self) -> bool {
            self.router
                .as_ref()
                .is_some_and(|r| r.last_stmt().engine == Engine::New)
        }
        fn prepare_text_failed(&self) -> bool {
            self.router
                .as_ref()
                .map_or(self.poc_prepare_text_failed, Router::prepare_text_failed)
        }
    }

    impl ParityCtx {
        async fn new(mode: NewStackMode) -> Self {
            let poc = ParityPoc::new();
            let router = if mode == NewStackMode::Off {
                None
            } else {
                let col = Arc::new(tidb_model::ColumnInfo {
                    id: 1,
                    name: tidb_parser::model::CIStr::new("a"),
                    offset: 0,
                    field_type: tidb_types::field_type::new_field_type(mysql::TypeLonglong),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                });
                let tbl = Arc::new(tidb_model::TableInfo {
                    id: 10,
                    dbid: 1,
                    name: tidb_parser::model::CIStr::new("t"),
                    columns: Some(vec![col]),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                });
                let mut db = tidb_model::DBInfo {
                    id: 1,
                    name: tidb_parser::model::CIStr::new("test"),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                };
                db.deprecated.tables = Some(vec![tbl]);
                let mut builder = tidb_infoschema::new_builder(
                    None,
                    None,
                    tidb_infoschema::infoschema_v2::new_data(),
                );
                builder
                    .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
                    .await
                    .unwrap();
                let is = Arc::new(builder.build(u64::MAX).await);

                let mut ns =
                    NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
                ns.session_mut().set_domain_info_schema(is);
                ns.session_mut().vars_mut().current_db = "test".to_owned();
                ns.session_mut().vars_mut().user = Some(UserIdentity {
                    username: "root".to_owned(),
                    hostname: "localhost".to_owned(),
                    current_user: false,
                    auth_username: "root".to_owned(),
                    auth_hostname: "%".to_owned(),
                    auth_plugin: String::new(),
                });
                Some(Router::new(mode, Box::new(ns), &poc.values()))
            };
            Self {
                router,
                poc,
                last_was_new_stack: false,
                last_ok: OkInfo::default(),
                stmts: HashMap::new(),
                next_stmt_id: 1,
                last_parsed_sql_bytes: None,
                poc_prepare_text_failed: false,
            }
        }

        fn response_to_server_result(
            &mut self,
            resp: Response,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            match resp {
                Response::Ok(ok) => {
                    self.last_ok = ok;
                    Ok(None)
                }
                Response::ResultSet(rs) => {
                    self.last_ok = OkInfo {
                        warnings: rs.warnings,
                        ..OkInfo::default()
                    };
                    Ok(Some(Box::new(MaterializedResultSet::new(rs))))
                }
                Response::Encoded(_) => unreachable!(),
            }
        }

        async fn execute_stmt_inner(
            &mut self,
            stmt: QueryStmt,
            source_bytes: Option<&[u8]>,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            if let tidb_parser::ast::Stmt::SetSessionStates(set_states) = &*stmt.node
                && let Some(router) = self.router.as_mut()
            {
                let raw_json = set_states.session_states.clone();
                let Some(tidb_ctx) = router.tidb_ctx_mut_refreshed() else {
                    return Err(tidb_base::errors::new("missing tidb_ctx"));
                };
                tidb_ctx.execute_stmt(stmt).await?;
                let mut states = tidb_sessionctx::sessionstates::SessionStates::default();
                states.unmarshal_json(raw_json.as_bytes())?;
                let restored_next_id = tidb_ctx
                    .session()
                    .vars()
                    .prepared_stmt_id
                    .saturating_add(1)
                    .max(1);
                let restored_stmts: Vec<(u32, usize, String, String, Vec<u8>)> = tidb_ctx
                    .prepared_stmt_ids()
                    .into_iter()
                    .filter_map(|id| {
                        let s = tidb_ctx.get_statement(id)?;
                        let stmt_db = states
                            .prepared_stmts
                            .as_ref()
                            .and_then(|m| m.get(&id))
                            .map(|info| info.stmt_db.clone())
                            .unwrap_or_default();
                        Some((
                            id,
                            s.num_params(),
                            s.sql().to_owned(),
                            stmt_db,
                            s.get_params_type().to_vec(),
                        ))
                    })
                    .collect();
                router.reset_after_set_session_states(&mut self.poc);
                self.stmts.clear();
                self.next_stmt_id = restored_next_id;
                for (id, num_params, sql, stmt_db, param_types) in restored_stmts {
                    router.register_restored_new_stmt(id);
                    let mut ps = ParityPreparedStmt {
                        core: PreparedStmtCore::new(id, num_params, sql),
                        stmt_db,
                        new_id: Some(id),
                    };
                    ps.set_params_type(param_types);
                    self.stmts.insert(id, Box::new(ps));
                }
                self.last_was_new_stack = true;
                self.last_ok = OkInfo::default();
                return Ok(None);
            }
            let owned_span = if source_bytes.is_none() {
                self.last_parsed_sql_bytes.as_ref().map(Arc::clone)
            } else {
                None
            };
            let span_opt = source_bytes.or(owned_span.as_deref());
            let resp = if self.router.is_some() {
                let sync_session_states =
                    tidb_server::driver_tidb::stmt_may_encode_session_states(&stmt.node);
                if sync_session_states {
                    self.sync_binary_prepared_stmts_for_session_states(None);
                }
                let (outcome, engine_is_new) = {
                    let router = self.router.as_mut().expect("checked router.is_some()");
                    let outcome = router
                        .try_query_streaming(
                            &mut self.poc,
                            stmt,
                            span_opt,
                            Duration::ZERO,
                            Duration::ZERO,
                        )
                        .await;
                    let engine_is_new = router.last_stmt().engine == Engine::New;
                    (outcome, engine_is_new)
                };
                if sync_session_states {
                    self.clear_binary_prepared_stmts_for_session_states();
                }
                match finish_streaming_outcome_adapter(self, outcome, engine_is_new)? {
                    StreamingAdapterAction::Return(rs) => return Ok(rs),
                    StreamingAdapterAction::PocResponse(resp) => resp,
                }
            } else {
                self.last_was_new_stack = false;
                if stmt.raw_sql.trim().eq_ignore_ascii_case("SELECT 1/0") {
                    self.poc.warnings = vec![SQLWarn {
                        level: WarnLevelWarning.into(),
                        err: tidb_base::terror::ClassExpression
                            .synthesize(1365, "Division by 0".to_owned()),
                    }];
                    let rs = PocResultSet {
                        columns: vec![ColumnDef::new("1/0", ColumnType::Decimal)],
                        rows: vec![vec![Value::Null]],
                        warnings: 1,
                    };
                    let resp = Response::ResultSet(rs);
                    self.poc.prev_stmt = crate::router::LastStmtInfo::from_poc_stmt(
                        &self.poc.prev_stmt,
                        &Ok(resp.clone()),
                        true,
                    );
                    return self.response_to_server_result(resp);
                }
                let span_bytes = span_opt.unwrap_or(stmt.orig_bytes());
                let lowered = match tidb_sql::ir::lower_statement_bytes(
                    &stmt.node,
                    span_bytes,
                    stmt.client_enc,
                ) {
                    Ok(l) => l,
                    Err(e) => {
                        self.poc.warnings.clear();
                        self.poc.prev_stmt = crate::router::LastStmtInfo::from_poc_stmt(
                            &self.poc.prev_stmt,
                            &Err(e.clone()),
                            false,
                        );
                        return Err(record_poc_stmt_error_adapter(self, e, false));
                    }
                };
                let is_show_warnings =
                    matches!(lowered.stmt, tidb_sql::Statement::ShowWarnings { .. });
                let is_select = matches!(lowered.stmt, tidb_sql::Statement::Select(_));
                let r = self.poc.run_stmt_inner(&lowered.stmt);
                self.poc.prev_stmt = if is_show_warnings {
                    crate::router::LastStmtInfo::from_poc_show_warnings(&self.poc.prev_stmt, &r)
                } else {
                    crate::router::LastStmtInfo::from_poc_stmt(&self.poc.prev_stmt, &r, is_select)
                };
                match r {
                    Ok(resp) => resp,
                    Err(e) => return Err(record_poc_stmt_error_adapter(self, e, false)),
                }
            };
            self.response_to_server_result(resp)
        }

        async fn execute_prepared_inner(
            &mut self,
            stmt_id: u32,
            args: &[BinaryParam],
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            let resp = if self.router.is_some() {
                let (outcome, engine_is_new) = {
                    let router = self.router.as_mut().expect("checked router.is_some()");
                    let outcome = router
                        .try_execute_prepared_streaming(&mut self.poc, stmt_id, args)
                        .await;
                    let engine_is_new = router.last_stmt().engine == Engine::New;
                    (outcome, engine_is_new)
                };
                match finish_streaming_outcome_adapter(self, outcome, engine_is_new)? {
                    StreamingAdapterAction::Return(rs) => return Ok(rs),
                    StreamingAdapterAction::PocResponse(resp) => resp,
                }
            } else {
                self.last_was_new_stack = false;
                let r = self.poc.execute(stmt_id, Vec::new()).await;
                self.poc.prev_stmt =
                    crate::router::LastStmtInfo::from_poc_stmt(&self.poc.prev_stmt, &r, true);
                match r {
                    Ok(resp) => resp,
                    Err(e) => return Err(record_poc_stmt_error_adapter(self, e, false)),
                }
            };
            self.response_to_server_result(resp)
        }
    }

    #[async_trait]
    impl QueryCtx for ParityCtx {
        fn status(&self) -> u16 {
            mysql::ServerStatusAutocommit
        }
        fn last_message(&self) -> String {
            String::new()
        }
        fn affected_rows(&self) -> u64 {
            0
        }
        fn last_insert_id(&self) -> u64 {
            0
        }
        fn warnings(&self) -> Vec<SQLWarn> {
            if self.last_was_new_stack
                && let Some(r) = self.router.as_ref()
            {
                return r.new_stack().session().vars().stmt_ctx().get_warnings();
            }
            self.poc.warnings.clone()
        }
        fn warning_count(&self) -> u16 {
            if self.last_was_new_stack
                && let Some(r) = self.router.as_ref()
            {
                return r.new_stack().session().vars().stmt_ctx().warning_count();
            }
            self.last_ok.warnings.max(crate::stmt_wire_warning_count(
                false,
                self.poc.warnings.len(),
            ))
        }
        fn max_allowed_packet(&self) -> u64 {
            DefMaxAllowedPacket
        }
        fn connection_id(&self) -> u64 {
            628
        }
        fn session_alias(&self) -> String {
            String::new()
        }
        fn enable_redact_log(&self) -> String {
            "OFF".to_owned()
        }
        fn set_connection_status(&mut self, _: i32) {}
        fn add_in_packet_bytes(&self, _: u64) {}
        fn add_out_packet_bytes(&self, _: u64) {}
        fn get_character_set_results(&mut self) -> Result<String, Error> {
            Ok("utf8mb4".to_owned())
        }
        fn get_character_set_client(&mut self) -> Result<String, Error> {
            Ok("utf8mb4".to_owned())
        }
        fn get_global_system_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn match_identity(&self, u: &str, h: &str) -> Result<(String, String), Error> {
            Ok((u.to_owned(), h.to_owned()))
        }
        fn auth_plugin_for_user(&self, _: &str, _: &str) -> Result<String, Error> {
            Ok(mysql::AuthNativePassword.to_owned())
        }
        async fn auth(
            &mut self,
            _: &UserIdentity,
            _: &[u8],
            _: &[u8],
            _: bool,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn set_port(&mut self, _: &str) {}
        fn set_compression_level(&mut self, _: i32) {}
        fn set_compression_algorithm(&mut self, _: isize) {}
        fn has_connection_admin_priv(&self) -> bool {
            false
        }
        fn set_client_capability(&mut self, _: u32) {}
        fn set_collation(&mut self, _: i32) -> Result<(), Error> {
            Ok(())
        }
        fn set_session_manager(&mut self, _: Option<Arc<dyn SessionManager>>) {}
        fn show_process(&self) -> Option<Arc<ProcessInfo>> {
            None
        }
        fn sql_killer(&self) -> Arc<SqlKiller> {
            SqlKiller::new()
        }
        fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
            self.parse_bytes(sql.as_bytes())
        }
        fn parse_bytes(&mut self, sql: &[u8]) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
            let opts = tidb_parser::ParseOptions::default();
            let out = match tidb_parser::parse_bytes(sql, &opts) {
                Ok(out) => out,
                Err(e) => {
                    let sqle = parse_error_bytes(sql, &e);
                    let sql_for_log = tidb_parser::go_utf8_replace_per_byte(sql);
                    if let Some(router) = self.router.as_mut() {
                        let wrapped = router.handle_parse_error(&mut self.poc, &sql_for_log, sqle);
                        self.last_was_new_stack = router.last_stmt().engine == Engine::New;
                        return Err(sql_error_to_base(wrapped));
                    }
                    return Err(record_off_mode_parse_error_adapter(
                        self,
                        628,
                        "",
                        "OFF",
                        &sql_for_log,
                        sqle,
                    ));
                }
            };
            let is_exact_single = out.stmts.len() == 1
                && out
                    .stmt_spans
                    .first()
                    .is_some_and(|sp| sp.start() == 0 && sp.end() == sql.len());
            self.last_parsed_sql_bytes = (!is_exact_single).then(|| Arc::from(sql));
            let stmt_meta: Vec<(Vec<u8>, String)> = (0..out.stmts.len())
                .map(|idx| {
                    (
                        out.stmt_raw_bytes(sql, idx).to_vec(),
                        out.stmt_text_decoded(sql, opts.charset_client, idx),
                    )
                })
                .collect();
            let stmts = out
                .stmts
                .into_iter()
                .zip(stmt_meta)
                .map(|(node, (orig_bytes, raw_sql))| QueryStmt {
                    node: Box::new(node),
                    raw_sql,
                    orig_bytes,
                    client_enc: tidb_parser::gocharset::encoding::Encoding::UTF8,
                })
                .collect();
            Ok((stmts, Vec::new()))
        }
        async fn execute_stmt(
            &mut self,
            stmt: QueryStmt,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            self.execute_stmt_inner(stmt, None).await
        }
        async fn execute_stmt_with_source(
            &mut self,
            stmt: QueryStmt,
            source_sql: &str,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            self.execute_stmt_inner(stmt, Some(source_sql.as_bytes()))
                .await
        }
        async fn execute_stmt_with_source_bytes(
            &mut self,
            stmt: QueryStmt,
            source_bytes: &[u8],
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            self.execute_stmt_inner(stmt, Some(source_bytes)).await
        }
        async fn field_list(&mut self, _: &str) -> Result<Vec<Info>, Error> {
            Ok(Vec::new())
        }
        async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
            self.prepare_bytes(sql.as_bytes()).await
        }
        async fn prepare_bytes(
            &mut self,
            sql: &[u8],
        ) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
            let mut fallback_id = self.next_stmt_id;
            while self.stmts.contains_key(&fallback_id) {
                fallback_id = fallback_id.checked_add(1).unwrap_or(1);
            }
            self.poc_prepare_text_failed = false;
            let res = if let Some(router) = self.router.as_mut() {
                router.prepare_bytes_alloc_id(&mut self.poc, sql).await
            } else {
                let opts = tidb_parser::ParseOptions::default();
                match crate::parse_prepare_bytes(sql, &opts) {
                    Ok(stmt) => {
                        match tidb_sql::ir::lower_statement_bytes(
                            &stmt,
                            sql,
                            tidb_parser::gocharset::encoding::Encoding::UTF8,
                        ) {
                            Ok(lowered) => {
                                let prep = self.poc.prepare(fallback_id, lowered).await;
                                self.poc.prev_stmt.warning_count = self.poc.warnings.len() as i64;
                                self.poc.prev_stmt.error_count = 0;
                                prep.map(|info| (fallback_id, info, None))
                            }
                            Err(e) => {
                                self.poc.warnings.clear();
                                self.poc.prev_stmt.warning_count = 0;
                                self.poc.prev_stmt.error_count = 0;
                                Err(e)
                            }
                        }
                    }
                    Err(e) => {
                        self.poc_prepare_text_failed = true;
                        Err(e)
                    }
                }
            };
            let (stmt_id, info, column_infos) = finish_prepare_bytes_adapter(self, res)?;
            self.next_stmt_id = stmt_id.checked_add(1).unwrap_or(1).max(self.next_stmt_id);
            let new_id = self
                .router
                .as_ref()
                .and_then(|r| r.new_stack_stmt_id(stmt_id));
            let param_count = usize::from(info.param_count);
            let columns = prepare_columns_to_infos(&info, column_infos);
            let params: Vec<Info> = (0..param_count)
                .map(|_| Info {
                    tp: mysql::TypeBlob,
                    ..Info::default()
                })
                .collect();
            let stmt_db = self
                .as_tidb_session()
                .map(|se| se.vars().current_db.clone())
                .unwrap_or_else(|| self.poc.values.current_db.clone().unwrap_or_default());
            self.stmts.insert(
                stmt_id,
                Box::new(ParityPreparedStmt {
                    core: PreparedStmtCore::new(
                        stmt_id,
                        param_count,
                        String::from_utf8_lossy(sql).into_owned(),
                    ),
                    stmt_db,
                    new_id,
                }),
            );
            Ok((stmt_id, columns, params))
        }
        fn get_statement(&self, stmt_id: u32) -> Option<&dyn PreparedStatement> {
            self.stmts.get(&stmt_id).map(|s| s.as_ref())
        }
        fn take_statement(&mut self, stmt_id: u32) -> Option<Box<dyn PreparedStatement>> {
            self.stmts.remove(&stmt_id)
        }
        fn put_statement(&mut self, stmt: Box<dyn PreparedStatement>) {
            self.stmts.insert(stmt.id(), stmt);
        }
        fn set_status_flag(&mut self, _: u16, _: bool) {}
        fn prepare_for_stmt_fetch(&mut self) {
            prepare_for_stmt_fetch_adapter(self);
        }
        fn as_tidb_session(&self) -> Option<&tidb_session::Session> {
            self.router.as_ref().map(|r| r.new_stack().session())
        }
        fn as_tidb_session_mut(&mut self) -> Option<&mut tidb_session::Session> {
            self.router
                .as_mut()
                .map(|r| r.new_stack_mut().session_mut())
        }
        fn sync_binary_prepared_stmts_for_session_states(
            &mut self,
            active: Option<&dyn PreparedStatement>,
        ) {
            if let Some(se) = self
                .router
                .as_mut()
                .map(|r| r.new_stack_mut().session_mut())
            {
                let mut states = tidb_sessionctx::sessionstates::SessionStates::default();
                let res = tidb_server::driver_tidb::TiDBContext::encode_session_states_for(
                    se.vars(),
                    &self.stmts,
                    active,
                    &mut states,
                );
                let encoded = res.map(|()| states.prepared_stmts.unwrap_or_default());
                se.vars_mut().state.server_encoded_prepared_stmts = Some(encoded);
            }
        }
        fn clear_binary_prepared_stmts_for_session_states(&mut self) {
            if let Some(se) = self.as_tidb_session_mut() {
                se.vars_mut().state.server_encoded_prepared_stmts = None;
            }
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
        fn close(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    fn decode_text_row(mut slice: &[u8]) -> Vec<Option<String>> {
        let mut cols = Vec::new();
        while !slice.is_empty() {
            if slice[0] == 0xfb {
                cols.push(None);
                slice = &slice[1..];
            } else {
                let (len, _, n) = tidb_server::util::parse_length_encoded_int(slice);
                let end = n + len as usize;
                cols.push(Some(String::from_utf8_lossy(&slice[n..end]).into_owned()));
                slice = &slice[end..];
            }
        }
        cols
    }

    fn parse_err(pkt: &[u8]) -> (u16, String, String) {
        assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet, got {pkt:?}");
        let code = u16::from_le_bytes([pkt[1], pkt[2]]);
        assert_eq!(pkt[3], b'#');
        let state = String::from_utf8_lossy(&pkt[4..9]).into_owned();
        let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
        (code, state, msg)
    }

    async fn parity_dispatch(cc: &mut ClientConn, payload: &[u8]) {
        if let Err(err) = cc.dispatch(payload).await {
            cc.write_error(&err, None).await.unwrap();
        }
    }

    async fn parity_query(
        cc: &mut ClientConn,
        client: &mut tokio::io::DuplexStream,
        sql: &str,
    ) -> Result<Vec<Vec<Option<String>>>, (u16, String, String)> {
        let mut payload = Vec::with_capacity(1 + sql.len());
        payload.push(mysql::ComQuery);
        payload.extend_from_slice(sql.as_bytes());
        parity_dispatch(cc, &payload).await;
        let (_, first) = read_packet(client).await;
        if first[0] == mysql::ErrHeader {
            return Err(parse_err(&first));
        }
        if first[0] == mysql::OKHeader {
            return Ok(Vec::new());
        }
        let (col_count, _, _) = tidb_server::util::parse_length_encoded_int(&first);
        for _ in 0..col_count {
            let _ = read_packet(client).await;
        }
        let mut rows = Vec::new();
        loop {
            let (_, pkt) = read_packet(client).await;
            if pkt[0] == mysql::EOFHeader && pkt.len() < 9 {
                break;
            }
            rows.push(decode_text_row(&pkt));
        }
        Ok(rows)
    }

    async fn parity_init_db(
        cc: &mut ClientConn,
        client: &mut tokio::io::DuplexStream,
        db: &[u8],
    ) -> Result<(), (u16, String, String)> {
        let mut payload = Vec::with_capacity(1 + db.len());
        payload.push(mysql::ComInitDB);
        payload.extend_from_slice(db);
        parity_dispatch(cc, &payload).await;
        let (_, pkt) = read_packet(client).await;
        if pkt[0] == mysql::ErrHeader {
            Err(parse_err(&pkt))
        } else {
            assert_eq!(pkt[0], mysql::OKHeader);
            Ok(())
        }
    }

    async fn parity_prepare(
        cc: &mut ClientConn,
        client: &mut tokio::io::DuplexStream,
        sql: &[u8],
    ) -> Result<u32, (u16, String, String)> {
        let mut payload = Vec::with_capacity(1 + sql.len());
        payload.push(mysql::ComStmtPrepare);
        payload.extend_from_slice(sql);
        parity_dispatch(cc, &payload).await;
        let (_, hdr) = read_packet(client).await;
        if hdr[0] == mysql::ErrHeader {
            return Err(parse_err(&hdr));
        }
        assert_eq!(hdr[0], 0);
        let stmt_id = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
        let num_cols = u16::from_le_bytes([hdr[5], hdr[6]]) as usize;
        let num_params = u16::from_le_bytes([hdr[7], hdr[8]]) as usize;
        for _ in 0..num_params {
            let _ = read_packet(client).await;
        }
        for _ in 0..num_cols {
            let _ = read_packet(client).await;
        }
        Ok(stmt_id)
    }

    async fn parity_err_cmd(
        cc: &mut ClientConn,
        client: &mut tokio::io::DuplexStream,
        payload: &[u8],
    ) -> (u16, String, String) {
        parity_dispatch(cc, payload).await;
        let (_, pkt) = read_packet(client).await;
        parse_err(&pkt)
    }

    async fn parity_show_warnings(
        cc: &mut ClientConn,
        client: &mut tokio::io::DuplexStream,
    ) -> Vec<(String, String, String)> {
        parity_query(cc, client, "SHOW WARNINGS")
            .await
            .unwrap()
            .into_iter()
            .map(|r| {
                (
                    r[0].clone().unwrap(),
                    r[1].clone().unwrap(),
                    r[2].clone().unwrap(),
                )
            })
            .collect()
    }

    async fn parity_show_errors(
        cc: &mut ClientConn,
        client: &mut tokio::io::DuplexStream,
    ) -> Vec<(String, String, String)> {
        parity_query(cc, client, "SHOW ERRORS")
            .await
            .unwrap()
            .into_iter()
            .map(|r| {
                (
                    r[0].clone().unwrap(),
                    r[1].clone().unwrap(),
                    r[2].clone().unwrap(),
                )
            })
            .collect()
    }

    async fn parity_counts(
        cc: &mut ClientConn,
        client: &mut tokio::io::DuplexStream,
    ) -> (String, String) {
        let rows = parity_query(cc, client, "SELECT @@warning_count, @@error_count")
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        (rows[0][0].clone().unwrap(), rows[0][1].clone().unwrap())
    }

    async fn new_parity_conn(mode: NewStackMode) -> (ClientConn, tokio::io::DuplexStream) {
        let ctx = ParityCtx::new(mode).await;
        let (server_io, client_io) = tokio::io::duplex(256 * 1024);
        let mut cc = ClientConn::new(628);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));
        (cc, client_io)
    }

    #[tokio::test]
    async fn r47_unknown_and_closed_stmt_handler_across_off_fallback_strict() {
        for mode in [
            NewStackMode::Off,
            NewStackMode::Fallback,
            NewStackMode::Strict,
        ] {
            let (mut cc, mut client) = new_parity_conn(mode).await;
            let closed_id = parity_prepare(&mut cc, &mut client, b"SELECT 1")
                .await
                .unwrap();
            let mut close_pkt = vec![mysql::ComStmtClose];
            close_pkt.extend_from_slice(&closed_id.to_le_bytes());
            cc.dispatch(&close_pkt).await.unwrap();

            for stmt_id in [999u32, closed_id] {
                let mut exec_pkt = vec![mysql::ComStmtExecute];
                exec_pkt.extend_from_slice(&stmt_id.to_le_bytes());
                exec_pkt.push(0);
                exec_pkt.extend_from_slice(&1u32.to_le_bytes());

                let mut reset_pkt = vec![mysql::ComStmtReset];
                reset_pkt.extend_from_slice(&stmt_id.to_le_bytes());

                let mut long_pkt = vec![mysql::ComStmtSendLongData];
                long_pkt.extend_from_slice(&stmt_id.to_le_bytes());
                long_pkt.extend_from_slice(&0u16.to_le_bytes());
                long_pkt.extend_from_slice(b"abc");

                let mut fetch_pkt = vec![mysql::ComStmtFetch];
                fetch_pkt.extend_from_slice(&stmt_id.to_le_bytes());
                fetch_pkt.extend_from_slice(&1u32.to_le_bytes());

                for (name, pkt) in [
                    ("stmt_execute", exec_pkt),
                    ("stmt_reset", reset_pkt),
                    ("stmt_send_longdata", long_pkt),
                ] {
                    let _ = parity_query(&mut cc, &mut client, "SELECT 1/0")
                        .await
                        .unwrap();
                    assert_eq!(
                        parity_err_cmd(&mut cc, &mut client, &pkt).await,
                        (
                            1243,
                            "HY000".to_owned(),
                            format!("Unknown prepared statement handler {stmt_id} given to {name}"),
                        ),
                        "mode={mode:?} stmt_id={stmt_id} cmd={name}"
                    );
                    assert_eq!(
                        parity_show_warnings(&mut cc, &mut client).await,
                        vec![(
                            "Warning".to_owned(),
                            "1365".to_owned(),
                            "Division by 0".to_owned(),
                        )],
                        "mode={mode:?} cmd={name} must preserve prior SHOW WARNINGS"
                    );
                    assert_eq!(
                        parity_counts(&mut cc, &mut client).await,
                        ("1".to_owned(), "0".to_owned())
                    );
                }

                // COM_STMT_FETCH clears warnings and counts to [] / (0, 0) before handle check
                // (even when the prior warning lived on the PoC engine).
                let _ = parity_query(&mut cc, &mut client, "USE no_such_db_628")
                    .await
                    .unwrap_err();
                assert_eq!(
                    parity_err_cmd(&mut cc, &mut client, &fetch_pkt).await,
                    (
                        1243,
                        "HY000".to_owned(),
                        format!("Unknown prepared statement handler {stmt_id} given to stmt_fetch"),
                    ),
                    "mode={mode:?} stmt_id={stmt_id} cmd=stmt_fetch"
                );
                assert!(
                    parity_show_warnings(&mut cc, &mut client).await.is_empty(),
                    "mode={mode:?} COM_STMT_FETCH must clear SHOW WARNINGS"
                );
                assert_eq!(
                    parity_counts(&mut cc, &mut client).await,
                    ("0".to_owned(), "0".to_owned()),
                    "mode={mode:?} COM_STMT_FETCH must clear @@warning_count/@@error_count"
                );
            }
        }
    }

    #[tokio::test]
    async fn item2_com_stmt_prepare_8115_and_cross_engine_sync_across_modes() {
        for mode in [
            NewStackMode::Off,
            NewStackMode::Fallback,
            NewStackMode::Strict,
        ] {
            let (mut cc, mut client) = new_parity_conn(mode).await;

            // 1. All 7 8115 payloads return exact (8115, HY000, "Can not prepare multiple statements")
            //    and preserve prior SELECT 1/0 warning & (1, 0).
            let _ = parity_query(&mut cc, &mut client, "SELECT 1/0")
                .await
                .unwrap();
            for payload in [
                b"".as_slice(),
                b"   \t\n  ",
                b";",
                b"/* comment */",
                b"SELECT 1; SELECT 2",
                b"\0",
                b"  \0",
            ] {
                assert_eq!(
                    parity_prepare(&mut cc, &mut client, payload).await,
                    Err((
                        8115,
                        "HY000".to_owned(),
                        "Can not prepare multiple statements".to_owned(),
                    )),
                    "mode={mode:?} payload={payload:?}"
                );
                assert_eq!(
                    parity_show_warnings(&mut cc, &mut client).await,
                    vec![(
                        "Warning".to_owned(),
                        "1365".to_owned(),
                        "Division by 0".to_owned(),
                    )],
                    "mode={mode:?} payload={payload:?} must preserve warnings"
                );
            }
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("1".to_owned(), "0".to_owned())
            );

            // 2. Single statement with trailing semicolon succeeds and clears warnings & counts.
            let _ = parity_query(&mut cc, &mut client, "SELECT 1/0")
                .await
                .unwrap();
            let stmt_id = parity_prepare(&mut cc, &mut client, b"SELECT 1;")
                .await
                .unwrap();
            assert!(stmt_id >= 1);
            assert!(parity_show_warnings(&mut cc, &mut client).await.is_empty());
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("0".to_owned(), "0".to_owned())
            );

            // 3. Mandatory cross-engine fix: prior PoC error (8048) -> PREPARE "SELECT 1;" (Ok(Ok))
            //    and PREPARE "SELECT * FROM test.no_such_table_628" (post-reset Ok(Err(1146)))
            //    must both clear poc_dirty / stale PoC warnings and report [] / (0, 0).
            let err = parity_query(
                &mut cc,
                &mut client,
                "SET @@session.tx_isolation = 'SERIALIZABLE'",
            )
            .await
            .unwrap_err();
            assert_eq!(err.0, 8048);
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("1".to_owned(), "1".to_owned())
            );

            let _ = parity_prepare(&mut cc, &mut client, b"SELECT 1;")
                .await
                .unwrap();
            assert!(
                parity_show_warnings(&mut cc, &mut client).await.is_empty(),
                "mode={mode:?} PREPARE SELECT 1; after PoC 8048 must clear SHOW WARNINGS"
            );
            assert!(parity_show_errors(&mut cc, &mut client).await.is_empty());
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("0".to_owned(), "0".to_owned()),
                "mode={mode:?} PREPARE SELECT 1; after PoC 8048 must clear counts"
            );

            let err = parity_query(
                &mut cc,
                &mut client,
                "SET @@session.tx_isolation = 'SERIALIZABLE'",
            )
            .await
            .unwrap_err();
            assert_eq!(err.0, 8048);
            assert_eq!(
                parity_prepare(
                    &mut cc,
                    &mut client,
                    b"SELECT * FROM test.no_such_table_628"
                )
                .await,
                Err((
                    1146,
                    "42S02".to_owned(),
                    "Table 'test.no_such_table_628' doesn't exist".to_owned(),
                ))
            );
            if mode != NewStackMode::Off {
                let pctx = cc
                    .get_ctx()
                    .unwrap()
                    .as_any()
                    .downcast_ref::<ParityCtx>()
                    .unwrap();
                assert!(
                    pctx.last_was_new_stack,
                    "mode={mode:?} post-reset new-stack prepare error must update last_was_new_stack before ?"
                );
            }
            assert!(
                parity_show_warnings(&mut cc, &mut client).await.is_empty(),
                "mode={mode:?} post-reset PREPARE 1146 after PoC 8048 must clear SHOW WARNINGS"
            );
            assert!(parity_show_errors(&mut cc, &mut client).await.is_empty());
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("0".to_owned(), "0".to_owned()),
                "mode={mode:?} post-reset PREPARE 1146 after PoC 8048 must clear counts"
            );
        }
    }

    /// Go `session.Parse` (`pkg/session/session.go:1583-1592`) appends every parse error, of any
    /// code, to the current statement context without resetting it, and the next statement that
    /// runs resets it. The statement sequence and every expected `SHOW WARNINGS` row are from a
    /// Go v8.5.8 server (each statement followed only by `SHOW WARNINGS`, which does not reset
    /// the statement context). The lexer's 1367 (`types.ErrIllegalValueForType`) was never
    /// appended, and the parse errors after it went to the PoC's warnings, which came back
    /// after a later 1367.
    #[tokio::test]
    async fn every_parse_error_is_appended_once_and_reset_by_the_next_statement() {
        let err = |code: &str, msg: &str| ("Error".to_owned(), code.to_owned(), msg.to_owned());
        let e1367 = err("1367", "Illegal double '1e500' value found during parsing");
        let e1273 = err("1273", "Unknown collation: 'no_such_collation'");
        let e1115 = err("1115", "Unknown character set: 'nosuch'");
        let w1365 = (
            "Warning".to_owned(),
            "1365".to_owned(),
            "Division by 0".to_owned(),
        );
        for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
            let (mut cc, mut client) = new_parity_conn(mode).await;
            type Step<'a> = (&'a str, Option<u16>, Vec<(String, String, String)>);
            let steps: Vec<Step<'_>> = vec![
                ("select 1e500", Some(1367), vec![e1367.clone()]),
                (
                    "select -1e500",
                    Some(1367),
                    vec![e1367.clone(), e1367.clone()],
                ),
                (
                    "select 'a' collate no_such_collation",
                    Some(1273),
                    vec![e1367.clone(), e1367.clone(), e1273.clone()],
                ),
                (
                    "set names nosuch",
                    Some(1115),
                    vec![e1367.clone(), e1367.clone(), e1273.clone(), e1115.clone()],
                ),
                (
                    "select _nosuch'a'",
                    Some(1054),
                    vec![err("1054", "Unknown column '_nosuch' in 'field list'")],
                ),
                ("select 1/0", None, vec![w1365.clone()]),
                (
                    "select 1.7976931348623157e309",
                    Some(1367),
                    vec![
                        w1365.clone(),
                        err(
                            "1367",
                            "Illegal double '1.7976931348623157e309' value found during parsing",
                        ),
                    ],
                ),
                ("select 1", None, vec![]),
                ("select 1e500", Some(1367), vec![e1367.clone()]),
            ];
            for (sql, want_err, want_warns) in steps {
                let res = parity_query(&mut cc, &mut client, sql).await;
                match want_err {
                    Some(code) => assert_eq!(
                        res.as_ref().map_err(|e| e.0).err(),
                        Some(code),
                        "mode={mode:?} {sql}"
                    ),
                    None => assert!(res.is_ok(), "mode={mode:?} {sql}: {res:?}"),
                }
                assert_eq!(
                    parity_show_warnings(&mut cc, &mut client).await,
                    want_warns,
                    "mode={mode:?} SHOW WARNINGS after {sql}"
                );
            }
        }
    }

    /// The four sequences Go v8.5.8 was probed with for SQL `PREPARE` and `COM_STMT_PREPARE`
    /// (#1087, a follow-up of the router's parse errors, #1080). `COM_STMT_PREPARE` fails in the
    /// parse of its text, or in the one-statement check (8115), before `ResetContextOfStmt`
    /// (`pkg/executor/prepared.go:118-126`): the earlier warnings stay, the error is not
    /// appended, and the earlier statement's OK info stays. Which error the parse returns (the
    /// lexer's 1367 or the grammar's 1064) does not matter. SQL `PREPARE` runs as a statement:
    /// the context was reset first, and its error is then the only warning.
    #[tokio::test]
    async fn prepare_text_errors_keep_the_statement_context_only_for_com_stmt_prepare() {
        let e1367 = (
            1367,
            "22007".to_owned(),
            "Illegal double '1e500' value found during parsing".to_owned(),
        );
        let e1064 = (
            1064,
            "42000".to_owned(),
            "You have an error in your SQL syntax; check the manual that corresponds to your \
             TiDB version for the right syntax to use line 1 column 13 near \"\" "
                .to_owned(),
        );
        let w1365 = vec![(
            "Warning".to_owned(),
            "1365".to_owned(),
            "Division by 0".to_owned(),
        )];
        // No statement leaves OK info on the PoC side in strict mode (the router's own answers
        // are errors, which clear it), so the test sets one after a PoC-owned statement.
        let seeded = OkInfo {
            affected_rows: 7,
            last_insert_id: 9,
            warnings: 1,
            info: "seeded".to_owned(),
        };
        for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
            let (mut cc, mut client) = new_parity_conn(mode).await;
            for (text, want) in [("select 1e500", &e1367), ("select 1 from", &e1064)] {
                // SQL `PREPARE`: the error replaces the warnings.
                let _ = parity_query(&mut cc, &mut client, "select 1/0")
                    .await
                    .unwrap();
                assert_eq!(
                    parity_query(&mut cc, &mut client, &format!("prepare s from '{text}'"))
                        .await
                        .as_ref()
                        .err(),
                    Some(want),
                    "mode={mode:?} SQL PREPARE {text}"
                );
                assert_eq!(
                    parity_show_warnings(&mut cc, &mut client).await,
                    vec![("Error".to_owned(), want.0.to_string(), want.2.clone())],
                    "mode={mode:?} SHOW WARNINGS after SQL PREPARE {text}"
                );

                // `COM_STMT_PREPARE`: the warnings stay and the error is not appended.
                let _ = parity_query(&mut cc, &mut client, "select 1/0")
                    .await
                    .unwrap();
                assert_eq!(
                    parity_prepare(&mut cc, &mut client, text.as_bytes())
                        .await
                        .as_ref()
                        .err(),
                    Some(want),
                    "mode={mode:?} COM_STMT_PREPARE {text}"
                );
                assert_eq!(
                    parity_show_warnings(&mut cc, &mut client).await,
                    w1365,
                    "mode={mode:?} SHOW WARNINGS after COM_STMT_PREPARE {text}"
                );

                // The OK info after a PoC-owned statement stays too. Only fallback mode still
                // has one since #1627 R1-S4 (the PoC answers the refused `SET` with 1054); strict
                // mode answers it on the new stack.
                if mode == NewStackMode::Fallback {
                    assert_eq!(
                        parity_query(
                            &mut cc,
                            &mut client,
                            "SET tidb_opt_agg_push_down = `nextval`()",
                        )
                        .await
                        .map_err(|e| e.0),
                        Err(1054),
                        "mode={mode:?} PoC-owned statement"
                    );
                    let before = parity_show_warnings(&mut cc, &mut client).await;
                    // Re-run the PoC-owned statement so `last_was_new_stack` is `false` before checking
                    // that a failing `COM_STMT_PREPARE` preserves the PoC's `last_ok` and warnings
                    // (SHOW WARNINGS itself now runs on the new stack in Fallback/Strict per #1627 R1-S2).
                    assert_eq!(
                        parity_query(
                            &mut cc,
                            &mut client,
                            "SET tidb_opt_agg_push_down = `nextval`()",
                        )
                        .await
                        .map_err(|e| e.0),
                        Err(1054),
                        "mode={mode:?} PoC-owned statement (re-arm)"
                    );
                    let pctx = cc
                        .get_ctx_mut()
                        .unwrap()
                        .as_any_mut()
                        .downcast_mut::<ParityCtx>()
                        .unwrap();
                    assert!(!pctx.last_was_new_stack, "mode={mode:?} PoC SET");
                    pctx.last_ok = seeded.clone();
                    assert_eq!(
                        parity_prepare(&mut cc, &mut client, text.as_bytes())
                            .await
                            .as_ref()
                            .err(),
                        Some(want),
                        "mode={mode:?} COM_STMT_PREPARE {text} after a PoC-owned statement"
                    );
                    let pctx = cc
                        .get_ctx()
                        .unwrap()
                        .as_any()
                        .downcast_ref::<ParityCtx>()
                        .unwrap();
                    assert!(!pctx.last_was_new_stack, "mode={mode:?} {text}");
                    assert_eq!(
                        pctx.last_ok, seeded,
                        "mode={mode:?} OK info after COM_STMT_PREPARE {text}"
                    );
                    assert_eq!(
                        parity_show_warnings(&mut cc, &mut client).await,
                        before,
                        "mode={mode:?} SHOW WARNINGS after the second COM_STMT_PREPARE {text}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn item3_failed_use_init_db_admin_strict_off_parse_and_warning_before_error() {
        for mode in [
            NewStackMode::Off,
            NewStackMode::Fallback,
            NewStackMode::Strict,
        ] {
            let (mut cc, mut client) = new_parity_conn(mode).await;

            // 1. Prior SELECT 1/0 -> COM_QUERY("USE no_such_db_628") -> 1049 + SHOW WARNINGS/ERRORS + (1, 1).
            let _ = parity_query(&mut cc, &mut client, "SELECT 1/0")
                .await
                .unwrap();
            assert_eq!(
                parity_query(&mut cc, &mut client, "USE no_such_db_628").await,
                Err((
                    1049,
                    "42000".to_owned(),
                    "Unknown database 'no_such_db_628'".to_owned(),
                ))
            );
            let expected_1049 = vec![(
                "Error".to_owned(),
                "1049".to_owned(),
                "Unknown database 'no_such_db_628'".to_owned(),
            )];
            assert_eq!(
                parity_show_warnings(&mut cc, &mut client).await,
                expected_1049,
                "mode={mode:?} USE 1049 SHOW WARNINGS"
            );
            assert_eq!(
                parity_show_errors(&mut cc, &mut client).await,
                expected_1049,
                "mode={mode:?} USE 1049 SHOW ERRORS"
            );
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("1".to_owned(), "1".to_owned())
            );

            // 2. Prior SELECT 1/0 -> COM_INIT_DB("no_such_db_628") -> exact same 1049 + warnings + (1, 1).
            let _ = parity_query(&mut cc, &mut client, "SELECT 1/0")
                .await
                .unwrap();
            assert_eq!(
                parity_init_db(&mut cc, &mut client, b"no_such_db_628").await,
                Err((
                    1049,
                    "42000".to_owned(),
                    "Unknown database 'no_such_db_628'".to_owned(),
                ))
            );
            assert_eq!(
                parity_show_warnings(&mut cc, &mut client).await,
                expected_1049,
                "mode={mode:?} COM_INIT_DB 1049 SHOW WARNINGS"
            );
            assert_eq!(
                parity_show_errors(&mut cc, &mut client).await,
                expected_1049,
                "mode={mode:?} COM_INIT_DB 1049 SHOW ERRORS"
            );
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("1".to_owned(), "1".to_owned())
            );

            // 3. Failing SELECT (1146) & failing SET (1193).
            assert_eq!(
                parity_query(&mut cc, &mut client, "SELECT * FROM test.no_such_table_628").await,
                Err((
                    1146,
                    "42S02".to_owned(),
                    "Table 'test.no_such_table_628' doesn't exist".to_owned(),
                ))
            );
            let expected_1146 = vec![(
                "Error".to_owned(),
                "1146".to_owned(),
                "Table 'test.no_such_table_628' doesn't exist".to_owned(),
            )];
            assert_eq!(
                parity_show_warnings(&mut cc, &mut client).await,
                expected_1146
            );
            assert_eq!(
                parity_show_errors(&mut cc, &mut client).await,
                expected_1146
            );
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("1".to_owned(), "1".to_owned())
            );

            assert_eq!(
                parity_query(&mut cc, &mut client, "SET @@session.no_such_var_628 = 1").await,
                Err((
                    1193,
                    "HY000".to_owned(),
                    "Unknown system variable 'no_such_var_628'".to_owned(),
                ))
            );
            let expected_1193 = vec![(
                "Error".to_owned(),
                "1193".to_owned(),
                "Unknown system variable 'no_such_var_628'".to_owned(),
            )];
            assert_eq!(
                parity_show_warnings(&mut cc, &mut client).await,
                expected_1193
            );
            assert_eq!(
                parity_show_errors(&mut cc, &mut client).await,
                expected_1193
            );
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("1".to_owned(), "1".to_owned())
            );

            // 4. Parse error via COM_QUERY and COM_INIT_DB preserves prior 1365 warning and appends 1064 -> (2, 1).
            let _ = parity_query(&mut cc, &mut client, "SELECT 1/0")
                .await
                .unwrap();
            let err = parity_query(&mut cc, &mut client, "SELECT FROM")
                .await
                .unwrap_err();
            assert_eq!(err.0, 1064);
            let warns = parity_show_warnings(&mut cc, &mut client).await;
            assert_eq!(
                warns.len(),
                2,
                "mode={mode:?} parse error must keep prior warning"
            );
            assert_eq!(
                warns[0],
                (
                    "Warning".to_owned(),
                    "1365".to_owned(),
                    "Division by 0".to_owned(),
                )
            );
            assert_eq!(warns[1].0, "Error");
            assert_eq!(warns[1].1, "1064");
            let errs = parity_show_errors(&mut cc, &mut client).await;
            assert_eq!(errs.len(), 1);
            assert_eq!(errs[0].1, "1064");
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("2".to_owned(), "1".to_owned()),
                "mode={mode:?} parse error counts must be (2, 1)"
            );

            let _ = parity_query(&mut cc, &mut client, "SELECT 1/0")
                .await
                .unwrap();
            let err = parity_init_db(&mut cc, &mut client, b"bad`db")
                .await
                .unwrap_err();
            assert_eq!(err.0, 1064);
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("2".to_owned(), "1".to_owned()),
                "mode={mode:?} COM_INIT_DB parse error counts must be (2, 1)"
            );

            // 5. Warning-before-error on PoC path keeps @@warning_count == SHOW WARNINGS rows (2, 1).
            // Strict mode never reaches the PoC since #1627 R1-S4: the new stack refuses the
            // unported function itself.
            if mode != NewStackMode::Strict {
                let err = parity_query(
                    &mut cc,
                    &mut client,
                    "SET tidb_opt_agg_push_down = `nextval`()",
                )
                .await
                .unwrap_err();
                assert_eq!(err.0, 1054);
                let warns = parity_show_warnings(&mut cc, &mut client).await;
                assert_eq!(
                    warns,
                    vec![
                        (
                            "Warning".to_owned(),
                            "1105".to_owned(),
                            "noop variable warning before error".to_owned(),
                        ),
                        (
                            "Error".to_owned(),
                            "1054".to_owned(),
                            "Unknown column 'bad_col' in 'field list'".to_owned(),
                        ),
                    ],
                    "mode={mode:?} warning-before-error must preserve both entries"
                );
                let errs = parity_show_errors(&mut cc, &mut client).await;
                assert_eq!(errs.len(), 1);
                assert_eq!(errs[0].1, "1054");
                assert_eq!(
                    parity_counts(&mut cc, &mut client).await,
                    ("2".to_owned(), "1".to_owned()),
                    "mode={mode:?} warning-before-error counts must match SHOW WARNINGS len"
                );
            }

            // 6. Dual-stack specific paths: ADMIN FLUSH GLOBAL PLAN_CACHE (1105), new-stack
            //    COM_STMT_EXECUTE (8113 streaming & buffered), and --new-stack=strict 1235.
            if mode != NewStackMode::Off {
                let err = parity_query(&mut cc, &mut client, "ADMIN FLUSH GLOBAL PLAN_CACHE")
                    .await
                    .unwrap_err();
                assert_eq!(err.0, 1105);
                let warns = parity_show_warnings(&mut cc, &mut client).await;
                assert_eq!(
                    warns,
                    vec![("Error".to_owned(), "1105".to_owned(), err.2.clone())],
                    "mode={mode:?} ADMIN FLUSH GLOBAL PLAN_CACHE must record 1105 in SHOW WARNINGS"
                );
                assert_eq!(
                    parity_show_errors(&mut cc, &mut client).await,
                    vec![("Error".to_owned(), "1105".to_owned(), err.2)]
                );
                assert_eq!(
                    parity_counts(&mut cc, &mut client).await,
                    ("1".to_owned(), "1".to_owned())
                );

                // New-stack streaming COM_STMT_EXECUTE failure (8113 after table drop).
                let stmt_id = parity_prepare(&mut cc, &mut client, b"SELECT a FROM test.t")
                    .await
                    .unwrap();
                {
                    let db_only = tidb_model::DBInfo {
                        id: 1,
                        name: tidb_parser::model::CIStr::new("test"),
                        state: tidb_model::StatePublic,
                        ..Default::default()
                    };
                    let mut builder = tidb_infoschema::new_builder(
                        None,
                        None,
                        tidb_infoschema::infoschema_v2::new_data(),
                    );
                    builder
                        .init_with_db_infos(vec![db_only], Vec::new(), Vec::new(), 1)
                        .await
                        .unwrap();
                    let new_is = Arc::new(builder.build(u64::MAX).await);
                    cc.get_ctx_mut()
                        .unwrap()
                        .as_tidb_session_mut()
                        .unwrap()
                        .set_domain_info_schema(new_is);
                }
                let mut exec_pkt = vec![mysql::ComStmtExecute];
                exec_pkt.extend_from_slice(&stmt_id.to_le_bytes());
                exec_pkt.push(0);
                exec_pkt.extend_from_slice(&1u32.to_le_bytes());
                let (code, state, msg) = parity_err_cmd(&mut cc, &mut client, &exec_pkt).await;
                assert_eq!(code, 8113);
                assert_eq!(state, "HY000");
                assert_eq!(
                    parity_show_warnings(&mut cc, &mut client).await,
                    vec![("Error".to_owned(), "8113".to_owned(), msg.clone())]
                );
                assert_eq!(
                    parity_show_errors(&mut cc, &mut client).await,
                    vec![("Error".to_owned(), "8113".to_owned(), msg.clone())]
                );
                assert_eq!(
                    parity_counts(&mut cc, &mut client).await,
                    ("1".to_owned(), "1".to_owned())
                );

                // Buffered `NewSession::execute_prepared` path via `Router::execute` also records
                // 8113 in `stmt_ctx()` and `SHOW WARNINGS` (and never mutates on blocked-by).
                {
                    let pctx = cc
                        .get_ctx_mut()
                        .unwrap()
                        .as_any_mut()
                        .downcast_mut::<ParityCtx>()
                        .unwrap();
                    let router = pctx.router.as_mut().unwrap();
                    let err = router
                        .execute(&mut pctx.poc, stmt_id, Vec::new())
                        .await
                        .unwrap_err();
                    assert_eq!(err.code, 8113);
                    let sc_warns = router
                        .new_stack()
                        .session()
                        .vars()
                        .stmt_ctx()
                        .get_warnings();
                    assert_eq!(sc_warns.len(), 1);
                    assert_eq!(sc_warns[0].level, WarnLevelError);
                    assert_eq!(router.last_stmt().warning_count, 1);
                    assert_eq!(router.last_stmt().error_count, 1);
                }
            }

            // 7. Strict-mode 1235 failures (`Route::Poc` unsupported and `Route::New` ->
            //    `NotRun::Blocked` `blocked-by:*`) both sync `last_was_new_stack=false`,
            //    write code 1235 (not 1105, #688) into `SHOW WARNINGS` / `SHOW ERRORS`,
            //    and report `(1, 1)` counts.
            if mode == NewStackMode::Strict {
                // REGEXP (D08.6 STR6a), SLEEP (D08.9 MISC2b), and MD5 (D08.9 MISC3a) are ported
                // and evaluate on the new stack.
                assert_eq!(
                    parity_query(&mut cc, &mut client, "SELECT 'a' REGEXP 'a'")
                        .await
                        .unwrap(),
                    vec![vec![Some("1".to_owned())]]
                );
                assert_eq!(
                    parity_query(&mut cc, &mut client, "SELECT SLEEP(0)")
                        .await
                        .unwrap(),
                    vec![vec![Some("0".to_owned())]]
                );
                assert_eq!(
                    parity_query(&mut cc, &mut client, "SELECT MD5('a')")
                        .await
                        .unwrap(),
                    vec![vec![Some("0cc175b9c0f1b6a831c399e269772661".to_owned())]]
                );
                assert_eq!(
                    parity_query(&mut cc, &mut client, "SELECT BIT_COUNT(1)")
                        .await
                        .unwrap(),
                    vec![vec![Some("1".to_owned())]]
                );
                assert_eq!(
                    parity_query(
                        &mut cc,
                        &mut client,
                        "SELECT CAST('1' AS JSON) IN (CAST('1' AS JSON), CAST('2' AS JSON))",
                    )
                    .await
                    .unwrap(),
                    vec![vec![Some("1".to_owned())]]
                );
                for (sql, expect_blocked_by) in [
                    ("SELECT `NEXTVAL`()", true),
                    // `VALUES(col)` hits the new-stack `blocked-by:D09.15` stub in
                    // `expression_rewriter`.
                    ("SELECT VALUES(a)", true),
                ] {
                    let _ = parity_query(&mut cc, &mut client, "SELECT 1/0")
                        .await
                        .unwrap();
                    let err = parity_query(&mut cc, &mut client, sql).await.unwrap_err();
                    assert_eq!(err.0, 1235, "sql={sql}");
                    if expect_blocked_by {
                        assert!(
                            err.2.contains("blocked-by:"),
                            "expected new-stack NotRun::Blocked for `{sql}`, got `{}`",
                            err.2
                        );
                    }
                    let pctx = cc
                        .get_ctx()
                        .unwrap()
                        .as_any()
                        .downcast_ref::<ParityCtx>()
                        .unwrap();
                    assert!(
                        !pctx.last_was_new_stack,
                        "strict Router::fail must sync last_was_new_stack = false (sql={sql})"
                    );
                    assert_eq!(
                        parity_show_warnings(&mut cc, &mut client).await,
                        vec![("Error".to_owned(), "1235".to_owned(), err.2.clone())],
                        "SHOW WARNINGS must preserve code 1235 for `{sql}` (#688)"
                    );
                    assert_eq!(
                        parity_show_errors(&mut cc, &mut client).await,
                        vec![("Error".to_owned(), "1235".to_owned(), err.2)],
                        "SHOW ERRORS must preserve code 1235 for `{sql}` (#688)"
                    );
                    assert_eq!(
                        parity_counts(&mut cc, &mut client).await,
                        ("1".to_owned(), "1".to_owned()),
                        "counts after `{sql}`"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn poc_adapter_already_pushed_parse_err_and_off_default_vars_fetch_clear() {
        let mut ctx = ParityCtx::new(NewStackMode::Off).await;
        // Simulate `--new-stack=off` where `lower_and_run_parsed_bytes` already preserved a prior
        // 1365 warning and appended a 1064 parse error before returning `Err(1064)`.
        ctx.poc.warnings = vec![
            SQLWarn {
                level: WarnLevelWarning.into(),
                err: tidb_base::terror::ClassExpression
                    .synthesize(1365, "Division by 0".to_owned()),
            },
            SQLWarn {
                level: WarnLevelError.into(),
                err: tidb_base::terror::ClassParser.synthesize(1064, "syntax error".to_owned()),
            },
        ];
        let base =
            record_poc_stmt_error_adapter(&mut ctx, SqlError::new(1064, "syntax error"), true);
        assert_eq!(tidb_base::terror::to_sql_error(&base).code, 1064);
        assert_eq!(
            ctx.poc.warnings.len(),
            2,
            "already_pushed_parse_err=true must not double-append 1064"
        );
        assert_eq!(ctx.poc.prev_stmt.warning_count, 2);
        assert_eq!(ctx.poc.prev_stmt.error_count, 1);

        // Seed `default_vars` warnings/counts in `--new-stack=off` and confirm
        // `prepare_for_stmt_fetch_adapter` clears both `poc.warnings` and `default_vars`.
        ctx.poc
            .vars
            .stmt_ctx()
            .set_warnings(ctx.poc.warnings.clone());
        ctx.poc.vars.sys_warning_count = 2;
        ctx.poc.vars.sys_error_count = 1;
        ctx.last_ok.warnings = 2;
        prepare_for_stmt_fetch_adapter(&mut ctx);
        assert!(ctx.poc.warnings.is_empty());
        assert_eq!(ctx.poc.prev_stmt.warning_count, 0);
        assert_eq!(ctx.poc.prev_stmt.error_count, 0);
        assert_eq!(ctx.last_ok.warnings, 0);
        assert!(ctx.poc.vars.stmt_ctx().get_warnings().is_empty());
        assert_eq!(ctx.poc.vars.sys_warning_count, 0);
        assert_eq!(ctx.poc.vars.sys_error_count, 0);
    }

    #[tokio::test]
    async fn router_prepare_early_reject_and_buffered_query_error_parity() {
        for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
            let (mut cc, mut client) = new_parity_conn(mode).await;

            // 1. MUST-2: `BEGIN; USE no_such_db; COM_STMT_PREPARE "INSERT INTO test.t VALUES (1)"`
            //    rejects with 1792 in Router::prepare_inner_bytes -> SHOW WARNINGS == [] and
            //    @@warning_count, @@error_count == (0, 0) (not stale (1, 1) from USE).
            {
                let pctx = cc
                    .get_ctx_mut()
                    .unwrap()
                    .as_any_mut()
                    .downcast_mut::<ParityCtx>()
                    .unwrap();
                pctx.poc.in_txn = true;
            }
            assert_eq!(
                parity_query(&mut cc, &mut client, "USE no_such_db_in_txn_684").await,
                Err((
                    1049,
                    "42000".to_owned(),
                    "Unknown database 'no_such_db_in_txn_684'".to_owned(),
                ))
            );
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("1".to_owned(), "1".to_owned())
            );
            let prep_err = parity_prepare(&mut cc, &mut client, b"INSERT INTO test.t VALUES (1)")
                .await
                .unwrap_err();
            assert_eq!(prep_err.0, 1792);
            assert!(
                parity_show_warnings(&mut cc, &mut client).await.is_empty(),
                "mode={mode:?} early 1792 PREPARE reject must clear SHOW WARNINGS"
            );
            assert!(parity_show_errors(&mut cc, &mut client).await.is_empty());
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("0".to_owned(), "0".to_owned()),
                "mode={mode:?} early 1792 PREPARE reject must clear @@warning_count/@@error_count"
            );

            // 2. MUST-2: prior new-stack `SELECT 1/0` ([1365], (1, 0)) -> admission refusal on
            //    COM_STMT_PREPARE switches warning ownership off Engine::New and clears counts
            //    to [] / (0, 0).
            {
                let pctx = cc
                    .get_ctx_mut()
                    .unwrap()
                    .as_any_mut()
                    .downcast_mut::<ParityCtx>()
                    .unwrap();
                pctx.poc.in_txn = false;
            }
            let _ = parity_query(&mut cc, &mut client, "SELECT 1/0")
                .await
                .unwrap();
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("1".to_owned(), "0".to_owned())
            );
            let guard = Arc::new(tidb_domain::UpgradeGuard::new());
            let _ = guard.trigger_diff_refusal(999, 2);
            {
                let pctx = cc
                    .get_ctx_mut()
                    .unwrap()
                    .as_any_mut()
                    .downcast_mut::<ParityCtx>()
                    .unwrap();
                pctx.router
                    .as_mut()
                    .unwrap()
                    .set_upgrade_guard(Some(Arc::clone(&guard)));
            }
            let admit_err = parity_prepare(&mut cc, &mut client, b"SELECT 1")
                .await
                .unwrap_err();
            assert_eq!(admit_err.0, 1105);
            guard.clear_diff_refusal();
            {
                let pctx = cc
                    .get_ctx()
                    .unwrap()
                    .as_any()
                    .downcast_ref::<ParityCtx>()
                    .unwrap();
                assert!(
                    !pctx.last_was_new_stack,
                    "mode={mode:?} admission refusal on PREPARE must switch off Engine::New"
                );
            }
            assert!(
                parity_show_warnings(&mut cc, &mut client).await.is_empty(),
                "mode={mode:?} admission refusal on PREPARE must clear SHOW WARNINGS"
            );
            assert_eq!(
                parity_counts(&mut cc, &mut client).await,
                ("0".to_owned(), "0".to_owned()),
                "mode={mode:?} admission refusal on PREPARE must clear counts"
            );

            // 3. SHOULD-1: buffered `Router::query` (`NewSession::execute`) failing with 1146
            //    appends the error to `StmtCtx` and updates `router.last_stmt()` to (1, 1).
            {
                let pctx = cc
                    .get_ctx_mut()
                    .unwrap()
                    .as_any_mut()
                    .downcast_mut::<ParityCtx>()
                    .unwrap();
                let router = pctx.router.as_mut().unwrap();
                let err = router
                    .query(&mut pctx.poc, "SELECT * FROM test.no_such_table_628")
                    .await
                    .unwrap_err();
                assert_eq!(err.code, 1146);
                let sc_warns = router
                    .new_stack()
                    .session()
                    .vars()
                    .stmt_ctx()
                    .get_warnings();
                assert_eq!(sc_warns.len(), 1);
                assert_eq!(sc_warns[0].level, WarnLevelError);
                assert_eq!(tidb_base::terror::to_sql_error(&sc_warns[0].err).code, 1146);
                assert_eq!(router.last_stmt().warning_count, 1);
                assert_eq!(router.last_stmt().error_count, 1);
            }
        }
    }

    #[test]
    fn warnings_result_set_preserves_1235_for_blocked_by_errors() {
        let blocked_err = tidb_base::blocked::blocked("D08.6", "this statement on the new stack");
        let plain_err = tidb_base::errors::new("plain unknown error");
        let warns = vec![
            SQLWarn {
                level: WarnLevelWarning.into(),
                err: plain_err.clone(),
            },
            SQLWarn {
                level: WarnLevelError.into(),
                err: blocked_err.clone(),
            },
            SQLWarn {
                level: WarnLevelError.into(),
                err: plain_err,
            },
        ];

        let all = crate::warnings_result_set(&warns, false);
        assert_eq!(all.rows.len(), 3);
        assert_eq!(
            all.rows[0],
            vec![
                Value::Bytes(b"Warning".to_vec()),
                Value::Int(1105),
                Value::Bytes(b"plain unknown error".to_vec()),
            ]
        );
        assert_eq!(
            all.rows[1],
            vec![
                Value::Bytes(b"Error".to_vec()),
                Value::Int(1235),
                Value::Bytes(blocked_err.get_msg()),
            ]
        );
        assert_eq!(
            all.rows[2],
            vec![
                Value::Bytes(b"Error".to_vec()),
                Value::Int(1105),
                Value::Bytes(b"plain unknown error".to_vec()),
            ]
        );

        let only_errors = crate::warnings_result_set(&warns, true);
        assert_eq!(only_errors.rows.len(), 2);
        assert_eq!(only_errors.rows[0], all.rows[1]);
        assert_eq!(only_errors.rows[1], all.rows[2]);
    }

    /// Go `ShowExec.Next` widens each varchar column's flen to its longest value (bytes), never
    /// below the schema's 64; the wire length is `flen * 4` (utf8mb4).
    #[test]
    fn warnings_result_set_widens_message_column_to_longest_value() {
        let warn = |msg: String| SQLWarn {
            level: WarnLevelWarning.into(),
            err: tidb_base::errors::new(msg),
        };
        let lengths = |rs: &PocResultSet| -> Vec<u32> {
            rs.columns.iter().map(|c| c.column_length).collect()
        };

        assert_eq!(
            lengths(&crate::warnings_result_set(&[], false)),
            vec![256, 19, 256]
        );
        let short = vec![warn("x".repeat(64))];
        assert_eq!(
            lengths(&crate::warnings_result_set(&short, false)),
            vec![256, 19, 256]
        );
        let long = vec![
            warn("x".repeat(10)),
            warn("y".repeat(88)),
            warn("z".repeat(65)),
        ];
        assert_eq!(
            lengths(&crate::warnings_result_set(&long, false)),
            vec![256, 19, 352]
        );
        // Bytes, not characters: 30 three-byte characters are 90 bytes.
        let multibyte = vec![warn("\u{3042}".repeat(30))];
        assert_eq!(
            lengths(&crate::warnings_result_set(&multibyte, false)),
            vec![256, 19, 360]
        );
        // SHOW ERRORS widens over the rows it keeps, not the filtered-out warnings.
        assert_eq!(
            lengths(&crate::warnings_result_set(&long, true)),
            vec![256, 19, 256]
        );
    }

    /// The value of the series `name{labels}` in `/metrics` (0 when absent).
    fn metric_value(name_and_labels: &str) -> f64 {
        let text = tidb_metrics::gather_text();
        let prefix = format!("{name_and_labels} ");
        text.lines()
            .find_map(|l| l.strip_prefix(prefix.as_str()))
            .map_or(0.0, |v| v.trim().parse().unwrap())
    }

    /// Re-executes `test_name` in an isolated subprocess so concurrent tests in `poc-session`
    /// cannot bump the process-global Prometheus counters (`tidb_executor_statement_total`,
    /// `tidb_session_compile_duration_seconds_count`) between before/after snapshots (same
    /// isolation pattern as `lib.rs` `stmt_metrics_text_max_ts_point_get_commits_prepared_does_not`).
    /// Returns `true` if the isolated child process ran and succeeded (caller should return).
    fn run_isolated_metrics_test(test_name: &str) -> bool {
        const ISOLATED_ENV: &str = "POC_SESSION_SERVER_DRIVER_METRICS_ISOLATED";
        if std::env::var_os(ISOLATED_ENV).is_some() {
            return false;
        }
        let exe = std::env::current_exe().expect("locate current test binary");
        let output = std::process::Command::new(exe)
            .args(["--exact", test_name, "--test-threads=1", "--nocapture"])
            .env(ISOLATED_ENV, "1")
            .output()
            .expect("spawn isolated metrics test subprocess");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "isolated metrics test `{test_name}` failed (status={}):\nstdout:\n{stdout}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr),
        );
        assert!(
            stdout.contains("1 passed; 0 failed"),
            "expected isolated subprocess to run 1 test `{test_name}`, got stdout:\n{stdout}"
        );
        true
    }

    /// A driver's connection setup under `--new-stack=strict`, as PyMySQL connects: the
    /// handshake's database runs `useDB` (a `USE` on the new stack), then the first COM_QUERY
    /// is `SET NAMES utf8mb4`, which the PoC runs. Go v8.5.8 counts the `SET` as a `Set`
    /// statement (`CountStmtNode`) and `clientConn.addMetrics` labels the command
    /// `sql_type="Set"` (`StmtCtx.StmtType`, set by `ExecStmt.Exec`); the COM_QUIT after it
    /// keeps that label. The `USE` of the handshake is a `Use` statement, but no command.
    #[tokio::test]
    async fn connection_setup_set_names_counts_as_set_statement() {
        if run_isolated_metrics_test(
            "server_driver::tests::connection_setup_set_names_counts_as_set_statement",
        ) {
            return;
        }
        use tidb_model::{DBInfo, StatePublic};
        use tidb_parser::model::CIStr;
        use tokio::io::AsyncWriteExt;
        let stmts = |t: &str| {
            metric_value(&format!(
                r#"tidb_executor_statement_total{{db="",resource_group="default",type="{t}"}}"#
            ))
        };
        let commands = |t: &str| {
            metric_value(&format!(
                r#"tidb_server_handle_query_duration_seconds_count{{db="",resource_group="default",sql_type="{t}"}}"#
            ))
        };
        let before = [stmts("Use"), stmts("Set"), commands("Use"), commands("Set")];

        let mut ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let db = DBInfo {
            id: 2,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        b.init_with_db_infos(vec![db], vec![], vec![], 1)
            .await
            .unwrap();
        ns.session_mut()
            .set_domain_info_schema(Arc::new(b.build(1).await));
        let mut poc = StubPoc::new();
        poc.schema_version = Some(1);
        poc.stmt = Some(crate::StmtMetrics::default());
        let router = Router::new(NewStackMode::Strict, Box::new(ns), &poc.values());
        let mut ctx = TestDualStackCtx::new(router, poc);
        ctx.command_metrics = true;

        let (server_io, mut client_io) = tokio::io::duplex(16 * 1024);
        let mut cc = ClientConn::new(1014);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));
        // `openSessionAndDoAuth`: the handshake's database.
        cc.use_db("test").await.unwrap();
        let conn_task = tokio::spawn(async move {
            cc.run().await;
            cc
        });

        async fn send(s: &mut tokio::io::DuplexStream, payload: &[u8]) {
            let len = payload.len();
            let hdr = [
                (len & 0xff) as u8,
                ((len >> 8) & 0xff) as u8,
                ((len >> 16) & 0xff) as u8,
                0u8,
            ];
            s.write_all(&hdr).await.unwrap();
            s.write_all(payload).await.unwrap();
            s.flush().await.unwrap();
        }
        let mut set_names = vec![mysql::ComQuery];
        set_names.extend_from_slice(b"SET NAMES utf8mb4");
        send(&mut client_io, &set_names).await;
        let (_, ok) = read_packet(&mut client_io).await;
        assert_eq!(ok[0], 0x00, "OK packet expected, got {ok:?}");
        send(&mut client_io, &[mysql::ComQuit]).await;
        let cc = conn_task.await.unwrap();

        let router = &cc
            .get_ctx()
            .unwrap()
            .as_any()
            .downcast_ref::<TestDualStackCtx>()
            .unwrap()
            .router;
        assert_eq!(
            router.last_stmt().engine,
            Engine::New,
            "the new stack ran the SET (D12.12)"
        );
        let label = router.new_stack().session().vars().stmt_ctx().stmt_type();
        let after = [stmts("Use"), stmts("Set"), commands("Use"), commands("Set")];
        let delta: Vec<f64> = after.iter().zip(&before).map(|(a, b)| a - b).collect();
        // The statement context's label, then [Use statements, Set statements, Use commands,
        // Set commands]: the handshake's USE, the SET, and the COM_QUERY and COM_QUIT
        // labelled `Set` (Go v8.5.8 moves the same four series by 1, 1, 0 and 2).
        assert_eq!((label.as_str(), delta), ("Set", vec![1.0, 1.0, 0.0, 2.0]));
    }

    /// Regression test for `#1589` M2: through the real `ClientConn` + `Router` path, each
    /// statement must increment `tidb_executor_statement_total` and
    /// `tidb_session_compile_duration_seconds_count` exactly once across:
    /// 1. new-stack execution (`Engine::New`),
    /// 2. fallback to PoC (`Engine::Poc`), and
    /// 3. error paths (pre-compile error counts 0 as in Go; post-compile execution error counts 1).
    #[tokio::test]
    async fn dual_stack_router_counts_statement_and_compile_once_across_paths() {
        if run_isolated_metrics_test(
            "server_driver::tests::dual_stack_router_counts_statement_and_compile_once_across_paths",
        ) {
            return;
        }
        use tidb_model::{DBInfo, StatePublic};
        use tidb_parser::model::CIStr;
        use tokio::io::AsyncWriteExt;

        async fn run_one_query(
            sql: &[u8],
            poc_in_txn: bool,
            expect_err: bool,
        ) -> (Engine, f64, f64) {
            let mut ns =
                NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
            let db = DBInfo {
                id: 2,
                name: CIStr::new("test"),
                state: StatePublic,
                ..Default::default()
            };
            let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
            b.init_with_db_infos(vec![db], vec![], vec![], 1)
                .await
                .unwrap();
            ns.session_mut()
                .set_domain_info_schema(Arc::new(b.build(1).await));
            let mut poc = StubPoc::new();
            poc.schema_version = Some(1);
            poc.in_txn = poc_in_txn;
            poc.stmt = Some(crate::StmtMetrics::default());
            let router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());
            let mut ctx = TestDualStackCtx::new(router, poc);
            ctx.command_metrics = true;

            let (server_io, mut client_io) = tokio::io::duplex(16 * 1024);
            let mut cc = ClientConn::new(1015);
            cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
            cc.set_conn(BufferedReadConn::new(server_io));
            cc.set_ctx(Some(Box::new(ctx)));
            let conn_task = tokio::spawn(async move {
                cc.run().await;
                cc
            });

            let before_stmt = metric_value(
                r#"tidb_executor_statement_total{db="",resource_group="default",type="Select"}"#,
            );
            let before_compile =
                metric_value(r#"tidb_session_compile_duration_seconds_count{sql_type="general"}"#);

            let mut payload = vec![mysql::ComQuery];
            payload.extend_from_slice(sql);
            let len = payload.len();
            let hdr = [
                (len & 0xff) as u8,
                ((len >> 8) & 0xff) as u8,
                ((len >> 16) & 0xff) as u8,
                0u8,
            ];
            client_io.write_all(&hdr).await.unwrap();
            client_io.write_all(&payload).await.unwrap();
            client_io.flush().await.unwrap();

            // Drain response packets until terminal OK/ERR/EOF packet.
            let (_, first) = read_packet(&mut client_io).await;
            if expect_err {
                assert_eq!(first[0], 0xff, "expected ERR packet, got {first:?}");
            } else {
                assert_ne!(first[0], 0xff, "unexpected ERR packet: {first:?}");
                if first[0] != 0x00 {
                    // Result set: read col count, column defs, rows, final EOF/OK (0xfe).
                    loop {
                        let (_, pkt) = read_packet(&mut client_io).await;
                        if pkt.first() == Some(&0xfe) && pkt.len() < 9 {
                            break;
                        }
                    }
                }
            }

            let quit = [1u8, 0, 0, 0, mysql::ComQuit];
            client_io.write_all(&quit).await.unwrap();
            client_io.flush().await.unwrap();
            let cc = conn_task.await.unwrap();
            let engine = cc
                .get_ctx()
                .unwrap()
                .as_any()
                .downcast_ref::<TestDualStackCtx>()
                .unwrap()
                .router
                .last_stmt()
                .engine;
            let after_stmt = metric_value(
                r#"tidb_executor_statement_total{db="",resource_group="default",type="Select"}"#,
            );
            let after_compile =
                metric_value(r#"tidb_session_compile_duration_seconds_count{sql_type="general"}"#);
            (
                engine,
                after_stmt - before_stmt,
                after_compile - before_compile,
            )
        }

        // 1. New-stack execution: counted exactly once (no PoC double-count).
        let (eng, d_stmt, d_compile) = run_one_query(b"SELECT 1", false, false).await;
        assert_eq!(eng, Engine::New);
        assert_eq!(
            (d_stmt, d_compile),
            (1.0, 1.0),
            "new-stack SELECT must increment statement_total and compile_duration by 1"
        );

        // 2. Fallback / routed to PoC (active PoC txn forces Route::Poc): counted once.
        let (eng, d_stmt, d_compile) = run_one_query(b"SELECT 1", true, false).await;
        assert_eq!(eng, Engine::Poc);
        assert_eq!(
            (d_stmt, d_compile),
            (1.0, 1.0),
            "PoC-fallback SELECT must increment statement_total and compile_duration by 1"
        );

        // 3a. Pre-compile error on new stack (unknown table): Go counts 0.
        let (eng, d_stmt, d_compile) =
            run_one_query(b"SELECT * FROM test.no_such_table_m2", false, true).await;
        assert_eq!(eng, Engine::New);
        assert_eq!(
            (d_stmt, d_compile),
            (0.0, 0.0),
            "compile error on new stack must not increment statement_total or compile_duration"
        );

        // 3b. Post-compile execution error on new stack: counted once (not twice).
        let (eng, d_stmt, d_compile) =
            run_one_query(b"SELECT JSON_EXTRACT('{bad', '$')", false, true).await;
        assert_eq!(eng, Engine::New);
        assert_eq!(
            (d_stmt, d_compile),
            (1.0, 1.0),
            "execution error after compile must increment statement_total and compile_duration by 1"
        );

        // 4. Post-compile fallback to PoC (T1): new stack compiles (counting statement_total +
        //    compile_duration_scoped) and then returns `Blocked` during executor build before
        //    opening any executor, so the router restores the checkpoint, calls
        //    `start_fallback_statement`, and falls back to the PoC. Both counters must still
        //    advance by exactly 1 (gutting `start_fallback_statement` causes 2.0 / 2.0).
        struct PostCompileBlockedNewStack(NewSession);
        impl crate::router::NewStack for PostCompileBlockedNewStack {
            fn session(&self) -> &tidb_session::Session {
                self.0.session()
            }
            fn session_mut(&mut self) -> &mut tidb_session::Session {
                self.0.session_mut()
            }
            fn info_schema_version(&self) -> Option<i64> {
                self.0.info_schema_version()
            }
            fn execute<'a>(
                &'a mut self,
                _stmt: tidb_parser::ast::Stmt,
                _sql: &'a str,
            ) -> crate::router::BoxFut<'a, Result<tidb_mysql_protocol::Response, Error>>
            {
                Box::pin(async move {
                    tidb_metrics::stmt_node_inc("Select", "", tidb_metrics::DEFAULT_RESOURCE_GROUP);
                    tidb_metrics::compile_duration_scoped(Duration::from_micros(1), false);
                    let vars = self.0.session_mut().vars_mut();
                    vars.last_stmt_node_counted = true;
                    vars.last_compile_duration_recorded = true;
                    Err(tidb_base::blocked::blocked(
                        "D12.7",
                        "simulated post-compile executor-builder block",
                    ))
                })
            }
            fn execute_streaming<'a>(
                &'a mut self,
                _stmt: tidb_server::driver::QueryStmt,
            ) -> crate::router::BoxFut<'a, Result<Option<tidb_server::resultset::ResultSet>, Error>>
            {
                Box::pin(async move {
                    tidb_metrics::stmt_node_inc("Select", "", tidb_metrics::DEFAULT_RESOURCE_GROUP);
                    tidb_metrics::compile_duration_scoped(Duration::from_micros(1), false);
                    let vars = self.0.session_mut().vars_mut();
                    vars.last_stmt_node_counted = true;
                    vars.last_compile_duration_recorded = true;
                    Err(tidb_base::blocked::blocked(
                        "D12.7",
                        "simulated post-compile executor-builder block",
                    ))
                })
            }
            fn prepare<'a>(
                &'a mut self,
                sql: &'a str,
            ) -> crate::router::BoxFut<'a, Result<crate::router::NewPrepared, Error>> {
                self.0.prepare(sql)
            }
            fn execute_prepared<'a>(
                &'a mut self,
                stmt_id: u32,
                params: &'a [tidb_mysql_protocol::Param],
                raw: &'a tidb_mysql_protocol::RawParams,
            ) -> crate::router::BoxFut<'a, Result<tidb_mysql_protocol::Response, Error>>
            {
                self.0.execute_prepared(stmt_id, params, raw)
            }
            fn close(&mut self, stmt_id: u32) {
                self.0.close(stmt_id);
            }
        }

        let mut ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let db = DBInfo {
            id: 2,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        b.init_with_db_infos(vec![db], vec![], vec![], 1)
            .await
            .unwrap();
        ns.session_mut()
            .set_domain_info_schema(Arc::new(b.build(1).await));
        let mut poc = StubPoc::new();
        poc.schema_version = Some(1);
        poc.stmt = Some(crate::StmtMetrics::default());
        let router = Router::new(
            NewStackMode::Fallback,
            Box::new(PostCompileBlockedNewStack(ns)),
            &poc.values(),
        );
        let mut ctx = TestDualStackCtx::new(router, poc);
        ctx.command_metrics = true;

        let (server_io, mut client_io) = tokio::io::duplex(16 * 1024);
        let mut cc = ClientConn::new(1016);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));
        let conn_task = tokio::spawn(async move {
            cc.run().await;
            cc
        });

        let before_stmt = metric_value(
            r#"tidb_executor_statement_total{db="",resource_group="default",type="Select"}"#,
        );
        let before_compile =
            metric_value(r#"tidb_session_compile_duration_seconds_count{sql_type="general"}"#);
        let mut payload = vec![mysql::ComQuery];
        payload.extend_from_slice(b"SELECT 1");
        let len = payload.len();
        let hdr = [
            (len & 0xff) as u8,
            ((len >> 8) & 0xff) as u8,
            ((len >> 16) & 0xff) as u8,
            0u8,
        ];
        client_io.write_all(&hdr).await.unwrap();
        client_io.write_all(&payload).await.unwrap();
        client_io.flush().await.unwrap();

        let (_, first) = read_packet(&mut client_io).await;
        assert_ne!(first[0], 0xff, "post-compile fallback must succeed on PoC");
        loop {
            let (_, pkt) = read_packet(&mut client_io).await;
            if pkt.first() == Some(&0xfe) && pkt.len() < 9 {
                break;
            }
        }
        client_io
            .write_all(&[1u8, 0, 0, 0, mysql::ComQuit])
            .await
            .unwrap();
        client_io.flush().await.unwrap();
        let cc = conn_task.await.unwrap();
        let ctx_ref = cc
            .get_ctx()
            .unwrap()
            .as_any()
            .downcast_ref::<TestDualStackCtx>()
            .unwrap();
        assert_eq!(ctx_ref.router.last_stmt().engine, Engine::Poc);
        assert_eq!(
            ctx_ref.poc.poc_runs, 1,
            "PoC must have executed the fallback"
        );
        let after_stmt = metric_value(
            r#"tidb_executor_statement_total{db="",resource_group="default",type="Select"}"#,
        );
        let after_compile =
            metric_value(r#"tidb_session_compile_duration_seconds_count{sql_type="general"}"#);
        assert_eq!(
            (after_stmt - before_stmt, after_compile - before_compile),
            (1.0, 1.0),
            "post-compile fallback to PoC must increment statement_total and compile_duration by 1"
        );
    }

    /// Regression test for `#1028`: `COM_STMT_PREPARE` over `ClientConn` must preserve
    /// `tidb_server::column::Info` without lossy downgrade through `ColumnDef`, so VECTOR
    /// casts emit `TypeLongBlob (251)` (matching `COM_QUERY` and Go v8.5.8) instead of
    /// `TypeBlob (252)`.
    #[tokio::test]
    async fn prepared_vector_cast_wire_column_type_is_long_blob() {
        use tokio::io::AsyncWriteExt as _;

        let mut ns = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        b.init_with_db_infos(vec![], vec![], vec![], 1)
            .await
            .unwrap();
        ns.session_mut()
            .set_domain_info_schema(Arc::new(b.build(1).await));
        let mut poc = StubPoc::new();
        poc.schema_version = Some(1);
        let router = Router::new(NewStackMode::Fallback, Box::new(ns), &poc.values());
        let ctx = TestDualStackCtx::new(router, poc);

        let (server_io, mut client_io) = tokio::io::duplex(32 * 1024);
        let mut cc = ClientConn::new(1028);
        cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
        cc.set_conn(BufferedReadConn::new(server_io));
        cc.set_ctx(Some(Box::new(ctx)));
        let conn_task = tokio::spawn(async move {
            cc.run().await;
        });

        async fn send(s: &mut tokio::io::DuplexStream, payload: &[u8]) {
            let len = payload.len();
            let hdr = [
                (len & 0xff) as u8,
                ((len >> 8) & 0xff) as u8,
                ((len >> 16) & 0xff) as u8,
                0u8,
            ];
            s.write_all(&hdr).await.unwrap();
            s.write_all(payload).await.unwrap();
            s.flush().await.unwrap();
        }

        fn parse_col_def_fixed(pkt: &[u8]) -> (u16, u32, u8, u16, u8) {
            let mut pos = 0usize;
            for _ in 0..6 {
                let first = pkt[pos];
                pos += 1;
                let len = match first {
                    0..=0xfa => first as usize,
                    0xfc => {
                        let v = u16::from_le_bytes([pkt[pos], pkt[pos + 1]]) as usize;
                        pos += 2;
                        v
                    }
                    0xfd => {
                        let v =
                            u32::from_le_bytes([pkt[pos], pkt[pos + 1], pkt[pos + 2], 0]) as usize;
                        pos += 3;
                        v
                    }
                    other => panic!("unexpected lenenc prefix {other:#x}"),
                };
                pos += len;
            }
            assert_eq!(pkt[pos], 0x0c, "expected fixed-fields length 0x0c");
            pos += 1;
            let charset = u16::from_le_bytes([pkt[pos], pkt[pos + 1]]);
            let col_len =
                u32::from_le_bytes([pkt[pos + 2], pkt[pos + 3], pkt[pos + 4], pkt[pos + 5]]);
            let col_type = pkt[pos + 6];
            let flags = u16::from_le_bytes([pkt[pos + 7], pkt[pos + 8]]);
            let decimals = pkt[pos + 9];
            (charset, col_len, col_type, flags, decimals)
        }

        for sql in [
            "SELECT CAST('[1,2,3]' AS VECTOR(3))",
            "SELECT CAST('[1,2,3]' AS VECTOR<FLOAT>(3))",
            "SELECT CAST('[1,2,3]' AS VECTOR)",
        ] {
            // COM_STMT_PREPARE wire column definition.
            let mut prep = vec![mysql::ComStmtPrepare];
            prep.extend_from_slice(sql.as_bytes());
            send(&mut client_io, &prep).await;
            let (_, ok) = read_packet(&mut client_io).await;
            assert_eq!(ok[0], 0, "{sql}: prepare failed: {ok:?}");
            let (_, prep_col_pkt) = read_packet(&mut client_io).await;

            // COM_QUERY wire column definition for the same SQL.
            let mut query = vec![mysql::ComQuery];
            query.extend_from_slice(sql.as_bytes());
            send(&mut client_io, &query).await;
            let (_, col_cnt) = read_packet(&mut client_io).await;
            assert_eq!(col_cnt, vec![1], "{sql}: query failed: {col_cnt:?}");
            let (_, query_col_pkt) = read_packet(&mut client_io).await;
            let _ = read_packet(&mut client_io).await; // row
            let _ = read_packet(&mut client_io).await; // eof

            let (charset, col_len, col_type, flags, _decimals) = parse_col_def_fixed(&prep_col_pkt);
            assert_eq!(
                col_type,
                mysql::TypeLongBlob,
                "{sql}: prepared column type must be LONG_BLOB (251), got {col_type}"
            );
            assert_eq!(
                charset,
                mysql::DefaultCollationID as u16,
                "{sql}: prepared VECTOR charset must be DefaultCollationID"
            );
            assert_eq!(
                col_len,
                mysql::MaxLongBlobWidth as u32,
                "{sql}: prepared VECTOR column_length must be MaxLongBlobWidth"
            );
            assert_eq!(
                flags & (mysql::BinaryFlag as u16),
                0,
                "{sql}: prepared VECTOR must not carry BinaryFlag"
            );
            assert_eq!(
                prep_col_pkt, query_col_pkt,
                "{sql}: COM_STMT_PREPARE column packet must match COM_QUERY byte-for-byte"
            );
        }

        send(&mut client_io, &[mysql::ComQuit]).await;
        conn_task.await.unwrap();
    }

    /// Wire-level regression test for #983 through `ClientConn` + `PocSessionCtx`:
    /// - In `Fallback` and `Strict`, nested unported functions return 1235 naming the unported
    ///   inner function (and `SHOW WARNINGS` mirrors that exact error), while PoC-supported
    ///   standalone `SELECT USER()` still succeeds.
    /// - In `Off`, no router is active so the PoC reports its own top-down lowering error.
    #[tokio::test]
    async fn wire_nested_unported_function_1235_names_inner_function() {
        for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
            let (mut cc, mut client) = new_parity_conn(mode).await;

            // Newly ported D08.9 MISC5a functions succeed directly on the new stack in both modes.
            for sql in [
                "SELECT USER()",
                "SELECT CURRENT_USER()",
                "SELECT DATABASE()",
                "SELECT coercibility(user())",
                "SELECT collation(format_bytes(1024))",
                "SELECT database(), coercibility(user())",
                "SELECT user(), format_bytes(1024)",
                "SELECT user(), @a := 1",
                "SELECT last_insert_id()",
                "SELECT json_schema_valid('{}', '{}')",
                "SELECT json_schema_valid('{\"type\":\"integer\"}', '42')",
            ] {
                let rows = parity_query(&mut cc, &mut client, sql).await.unwrap();
                assert_eq!(rows.len(), 1, "{mode:?}: {sql} should return 1 row");
            }

            // #1627 R1-S4: the new stack's boundary stub names the unported function, nested or
            // not, whatever ported function comes first. In fallback mode the PoC answers after
            // it, with its own text.
            let nextval = "This version of TiDB doesn't yet support 'the built-in function nextval (nextValFunctionClass) (blocked-by:X)'";
            for (sql, expected_msg) in [
                ("SELECT coercibility(`nextval`())", nextval),
                ("SELECT collation(`nextval`())", nextval),
                ("SELECT `nextval`()", nextval),
                ("SELECT user(), `nextval`()", nextval),
                ("SELECT coercibility(user()), `nextval`()", nextval),
                ("SELECT database(), coercibility(`nextval`())", nextval),
                (
                    "SELECT user() FROM t FOR UPDATE",
                    if mode == NewStackMode::Strict {
                        "This version of TiDB doesn't yet support 'exhaustPhysicalPlans4LogicalLock (SELECT ... FOR UPDATE / FOR SHARE, write path) (blocked-by:X)'"
                    } else {
                        "This version of TiDB doesn't yet support 'locking reads (FOR UPDATE/SHARE)'"
                    },
                ),
            ] {
                let err = parity_query(&mut cc, &mut client, sql).await.unwrap_err();
                assert_eq!(err.0, 1235, "{mode:?}: {sql}");
                if mode == NewStackMode::Fallback && expected_msg == nextval {
                    continue;
                }
                assert_eq!(err.2, expected_msg, "{mode:?}: {sql}");
                assert_eq!(
                    parity_show_warnings(&mut cc, &mut client).await,
                    vec![(
                        "Error".to_owned(),
                        "1235".to_owned(),
                        expected_msg.to_owned()
                    )],
                    "{mode:?}: SHOW WARNINGS after {sql}"
                );
            }
            // A sequence that does not exist: Go's 1146, before the function is looked at.
            if mode == NewStackMode::Strict {
                let err = parity_query(&mut cc, &mut client, "SELECT nextval(seq)")
                    .await
                    .unwrap_err();
                assert_eq!(err.0, 1146, "{err:?}");
            }
        }

        // `--new-stack=off`: router is inactive, so PoC reports its own lowering error.
        let (mut cc, mut client) = new_parity_conn(NewStackMode::Off).await;
        let err = parity_query(&mut cc, &mut client, "SELECT coercibility(user())")
            .await
            .unwrap_err();
        assert_eq!(err.0, 1235);
        assert_eq!(
            err.2,
            "This version of TiDB doesn't yet support 'function coercibility'"
        );
    }

    #[test]
    fn new_stack_off_add_command_metrics_uses_last_stmt_type() {
        let metric = |prefix: &str| -> f64 {
            tidb_metrics::gather_text()
                .lines()
                .find_map(|l| l.strip_prefix(prefix).and_then(|v| v.trim().parse().ok()))
                .unwrap_or(0.0)
        };
        let dur = |t: &str| {
            metric(&format!(
                "tidb_server_handle_query_duration_seconds_count{{db=\"\",resource_group=\"default\",sql_type=\"{t}\"}} "
            ))
        };
        let rpc = |t: &str| {
            metric(&format!(
                "tidb_server_query_statement_rpc_count_count{{db=\"\",sql_type=\"{t}\"}} "
            ))
        };

        // Use labels (`Select`, `Show`, `other`) not emitted by other parallel tests in this
        // binary (which only touch `Use`, `Set`, and `general`), so their deltas are exact;
        // `general` is shared with parallel `ClientConn` tests, so assert `>= 2.0` for `None`
        // and `Some("")`.
        let before = (
            dur("Select"),
            rpc("Select"),
            dur("Show"),
            rpc("Show"),
            dur("other"),
            rpc("other"),
            dur("general"),
            rpc("general"),
        );

        super::add_command_metrics(
            None,
            Some("Select"),
            mysql::ComQuery,
            Duration::from_micros(10),
            None,
        );
        super::add_command_metrics(
            None,
            Some("Show"),
            mysql::ComQuit,
            Duration::from_micros(5),
            None,
        );
        super::add_command_metrics(
            None,
            Some("other"),
            mysql::ComQuery,
            Duration::from_micros(5),
            None,
        );
        super::add_command_metrics(
            None,
            None,
            mysql::ComStmtPrepare,
            Duration::from_micros(5),
            None,
        );
        super::add_command_metrics(
            None,
            Some(""),
            mysql::ComStmtPrepare,
            Duration::from_micros(5),
            None,
        );

        let after = (
            dur("Select"),
            rpc("Select"),
            dur("Show"),
            rpc("Show"),
            dur("other"),
            rpc("other"),
            dur("general"),
            rpc("general"),
        );
        assert_eq!(
            (
                after.0 - before.0,
                after.1 - before.1,
                after.2 - before.2,
                after.3 - before.3,
                after.4 - before.4,
                after.5 - before.5,
            ),
            (1.0, 1.0, 1.0, 1.0, 1.0, 1.0)
        );
        assert!(after.6 - before.6 >= 2.0);
        assert!(after.7 - before.7 >= 2.0);
    }

    /// Regression test for Lydia's D03.1 review finding on #1573: interleaved text `PREPARE` /
    /// `DEALLOCATE PREPARE` and binary `COM_STMT_PREPARE` / `COM_STMT_CLOSE` through the routed
    /// `PocSessionCtx` / `Router::prepare_bytes_alloc_id` path must share the single
    /// `SessionVars::get_next_prepared_stmt_id()` counter in both `--new-stack=fallback` and
    /// `--new-stack=strict` so wire stmt IDs equal `SessionVars` IDs and `SHOW SESSION_STATES`
    /// keys match the client handles.
    #[tokio::test]
    async fn interleaved_prepared_stmt_ids_and_session_states_export_in_fallback_and_strict() {
        // Install an ephemeral self-signed Ed25519 cert/key for SHOW SESSION_STATES token signing.
        let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let cert = rcgen::CertificateParams::new(vec!["poc-session-states".to_owned()])
            .unwrap()
            .self_signed(&kp)
            .unwrap();
        let dir = std::env::temp_dir();
        let pid = std::process::id();
        let cert_path = dir.join(format!("tidb-rs-poc-ss-{pid}.crt"));
        let key_path = dir.join(format!("tidb-rs-poc-ss-{pid}.key"));
        std::fs::write(&cert_path, cert.pem()).unwrap();
        std::fs::write(&key_path, kp.serialize_pem()).unwrap();
        tidb_privilege::session_token::GLOBAL_SESSION_TOKEN_CERT
            .configure_paths(cert_path.to_str().unwrap(), key_path.to_str().unwrap());
        tidb_privilege::session_token::GLOBAL_SESSION_TOKEN_CERT
            .reload_from_disk()
            .unwrap();

        for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
            let (mut cc, mut client) = new_parity_conn(mode).await;

            // 1. Text PREPARE s1 -> allocates ID 1 in SessionVars.
            parity_query(&mut cc, &mut client, "PREPARE s1 FROM 'SELECT ? * 2'")
                .await
                .unwrap();

            // 2. Binary COM_STMT_PREPARE -> must get wire ID 2 (not 1!).
            let id2 = parity_prepare(&mut cc, &mut client, b"SELECT ? + 100")
                .await
                .unwrap();
            assert_eq!(id2, 2, "{mode:?}: binary prepare after text PREPARE s1");

            // 3. Text PREPARE s2 -> ID 3; DEALLOCATE PREPARE s1 removes ID 1.
            parity_query(&mut cc, &mut client, "PREPARE s2 FROM 'SELECT ? * 3'")
                .await
                .unwrap();
            parity_query(&mut cc, &mut client, "DEALLOCATE PREPARE s1")
                .await
                .unwrap();

            // 4. Binary COM_STMT_PREPARE -> ID 4.
            let id4 = parity_prepare(&mut cc, &mut client, b"SELECT ? + 200")
                .await
                .unwrap();
            assert_eq!(id4, 4, "{mode:?}: binary prepare after DEALLOCATE s1");

            // 5. Binary COM_STMT_PREPARE -> ID 5, then COM_STMT_CLOSE(5) removes it immediately
            //    outside a txn so it does not leak into SHOW SESSION_STATES.
            let id5 = parity_prepare(&mut cc, &mut client, b"SELECT ? + 300")
                .await
                .unwrap();
            assert_eq!(id5, 5, "{mode:?}: third binary prepare");
            let mut close_pkt = vec![mysql::ComStmtClose];
            close_pkt.extend_from_slice(&id5.to_le_bytes());
            cc.dispatch(&close_pkt).await.unwrap();

            // 6. Execute IDs 2 and 4 with new_params_bound_flag=1 to record param_types [0x08, 0x00].
            for (stmt_id, arg, expected) in [(id2, 42i64, 142i64), (id4, 5i64, 205i64)] {
                let mut exec_pkt = vec![mysql::ComStmtExecute];
                exec_pkt.extend_from_slice(&stmt_id.to_le_bytes());
                exec_pkt.push(0x00);
                exec_pkt.extend_from_slice(&1u32.to_le_bytes());
                exec_pkt.push(0x00); // null_bitmap
                exec_pkt.push(0x01); // new_params_bound_flag = 1
                exec_pkt.extend_from_slice(&[mysql::TypeLonglong, 0x00]);
                exec_pkt.extend_from_slice(&arg.to_le_bytes());
                parity_dispatch(&mut cc, &exec_pkt).await;
                let (_, cnt) = read_packet(&mut client).await;
                assert_eq!(cnt, vec![1], "{mode:?}: exec stmt {stmt_id} col count");
                let _ = read_packet(&mut client).await; // col def
                let (_, row) = read_packet(&mut client).await;
                assert_eq!(
                    i64::from_le_bytes(row[2..10].try_into().unwrap()),
                    expected,
                    "{mode:?}: exec stmt {stmt_id}"
                );
                let (_, eof) = read_packet(&mut client).await;
                assert_eq!(eof[0], mysql::EOFHeader);
            }

            // 7. SHOW SESSION_STATES via TiDBContext::encode_session_states_for must export
            //    exact keys {2, 3, 4} with prepared-stmt-id=5 and types=[0x08, 0x00] on 2 & 4.
            let rows = parity_query(&mut cc, &mut client, "SHOW SESSION_STATES")
                .await
                .unwrap();
            assert_eq!(rows.len(), 1, "{mode:?}: SHOW SESSION_STATES rows");
            let json = rows[0][0].as_deref().unwrap();
            let mut decoded = tidb_sessionctx::sessionstates::SessionStates::default();
            decoded
                .unmarshal_json(json.as_bytes())
                .expect("SHOW SESSION_STATES JSON must unmarshal");
            assert_eq!(decoded.prepared_stmt_id, 5, "{mode:?}: prepared-stmt-id");
            let pstmts = decoded
                .prepared_stmts
                .as_ref()
                .expect("prepared-stmts must be present");
            let mut keys: Vec<u32> = pstmts.keys().copied().collect();
            keys.sort_unstable();
            assert_eq!(keys, vec![2, 3, 4], "{mode:?}: exported keys {pstmts:?}");
            assert_eq!(pstmts[&2].param_types, vec![mysql::TypeLonglong, 0x00]);
            assert_eq!(pstmts[&3].name, "s2");
            assert_eq!(pstmts[&4].param_types, vec![mysql::TypeLonglong, 0x00]);

            // 8. COM_STMT_SEND_LONG_DATA on ID 4 must reject SHOW SESSION_STATES with 8146.
            let mut long_pkt = vec![mysql::ComStmtSendLongData];
            long_pkt.extend_from_slice(&id4.to_le_bytes());
            long_pkt.extend_from_slice(&0u16.to_le_bytes());
            long_pkt.extend_from_slice(b"abc");
            cc.dispatch(&long_pkt).await.unwrap();
            let err = parity_query(&mut cc, &mut client, "SHOW SESSION_STATES")
                .await
                .unwrap_err();
            assert_eq!(
                err.0,
                tidb_base::errno::ErrCannotMigrateSession,
                "{mode:?}: {err:?}"
            );
            assert!(
                err.2.contains("prepared statements have bound params"),
                "{mode:?}: {err:?}"
            );

            // 9. COM_STMT_RESET(4) clears long data -> SHOW SESSION_STATES succeeds again.
            let mut rst_pkt = vec![mysql::ComStmtReset];
            rst_pkt.extend_from_slice(&id4.to_le_bytes());
            parity_dispatch(&mut cc, &rst_pkt).await;
            let (_, ok) = read_packet(&mut client).await;
            assert_eq!(ok[0], mysql::OKHeader);
            let rows_after = parity_query(&mut cc, &mut client, "SHOW SESSION_STATES")
                .await
                .unwrap();
            assert_eq!(rows_after.len(), 1);
        }

        let _ = std::fs::remove_file(&cert_path);
        let _ = std::fs::remove_file(&key_path);
    }

    /// Regression test for Lydia's second review finding on #1573: in `--new-stack=fallback` mode,
    /// binary prepared statements prepared only by the prototype engine (`Owner::Poc`, such as
    /// `SHOW WARNINGS` and `SHOW VARIABLES LIKE ?`) allocate their ID from `SessionVars` but are
    /// not registered in `SessionVars.state.prepared_stmts`. `SHOW SESSION_STATES` must encode
    /// them with their SQL text, prepare-time `db`, and recorded `param_types` alongside new-stack
    /// prepared statements (while still enforcing 8146 bound-params checks) instead of failing
    /// with `1105 prepared statement <id> not found`, and migrating the snapshot onto a fresh
    /// connection must allow executing every restored statement under its original ID.
    #[tokio::test]
    async fn fallback_poc_only_prepared_stmts_encode_and_migrate_with_new_stack_stmts() {
        let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let cert = rcgen::CertificateParams::new(vec!["poc-fallback-ss".to_owned()])
            .unwrap()
            .self_signed(&kp)
            .unwrap();
        let dir = std::env::temp_dir();
        let pid = std::process::id();
        let cert_path = dir.join(format!("tidb-rs-poc-fb-ss-{pid}.crt"));
        let key_path = dir.join(format!("tidb-rs-poc-fb-ss-{pid}.key"));
        std::fs::write(&cert_path, cert.pem()).unwrap();
        std::fs::write(&key_path, kp.serialize_pem()).unwrap();
        tidb_privilege::session_token::GLOBAL_SESSION_TOKEN_CERT
            .configure_paths(cert_path.to_str().unwrap(), key_path.to_str().unwrap());
        tidb_privilege::session_token::GLOBAL_SESSION_TOKEN_CERT
            .reload_from_disk()
            .unwrap();

        let (mut cc, mut client) = new_parity_conn(NewStackMode::Fallback).await;
        parity_query(&mut cc, &mut client, "USE test")
            .await
            .unwrap();

        // 1. PoC-only binary prepare ("SHOW WARNINGS") -> Owner::Poc, ID 1.
        let id1 = parity_prepare(&mut cc, &mut client, b"SHOW WARNINGS")
            .await
            .unwrap();
        assert_eq!(id1, 1);

        // 2. New-stack binary prepare ("SELECT ? + 100") -> Owner::Both, ID 2.
        let id2 = parity_prepare(&mut cc, &mut client, b"SELECT ? + 100")
            .await
            .unwrap();
        assert_eq!(id2, 2);

        // 3. PoC-only binary prepare with parameter ("SHOW VARIABLES LIKE ?") -> Owner::Poc, ID 3.
        let id3 = parity_prepare(&mut cc, &mut client, b"SHOW VARIABLES LIKE ?")
            .await
            .unwrap();
        assert_eq!(id3, 3);

        // 4. Execute ID 2 (BIGINT 42 => 142) and ID 3 (VAR_STRING "autocommit") to record param_types.
        let mut exec2 = vec![mysql::ComStmtExecute];
        exec2.extend_from_slice(&id2.to_le_bytes());
        exec2.push(0x00);
        exec2.extend_from_slice(&1u32.to_le_bytes());
        exec2.push(0x00); // null_bitmap
        exec2.push(0x01); // new_params_bound_flag = 1
        exec2.extend_from_slice(&[mysql::TypeLonglong, 0x00]);
        exec2.extend_from_slice(&42i64.to_le_bytes());
        parity_dispatch(&mut cc, &exec2).await;
        let (_, cnt2) = read_packet(&mut client).await;
        assert_eq!(cnt2, vec![1]);
        let _ = read_packet(&mut client).await;
        let (_, row2) = read_packet(&mut client).await;
        assert_eq!(i64::from_le_bytes(row2[2..10].try_into().unwrap()), 142);
        assert_eq!(read_packet(&mut client).await.1[0], mysql::EOFHeader);

        let mut exec3 = vec![mysql::ComStmtExecute];
        exec3.extend_from_slice(&id3.to_le_bytes());
        exec3.push(0x00);
        exec3.extend_from_slice(&1u32.to_le_bytes());
        exec3.push(0x00); // null_bitmap
        exec3.push(0x01); // new_params_bound_flag = 1
        exec3.extend_from_slice(&[mysql::TypeVarString, 0x00]);
        exec3.push(10); // lenenc "autocommit"
        exec3.extend_from_slice(b"autocommit");
        parity_dispatch(&mut cc, &exec3).await;
        let (_, first3) = read_packet(&mut client).await;
        assert_ne!(
            first3[0],
            mysql::ErrHeader,
            "exec SHOW VARIABLES LIKE ? failed: {first3:?}"
        );
        if first3[0] != mysql::OKHeader {
            let (cols3, _, _) = tidb_server::util::parse_length_encoded_int(&first3);
            for _ in 0..cols3 {
                let _ = read_packet(&mut client).await;
            }
            loop {
                let (_, pkt) = read_packet(&mut client).await;
                if pkt[0] == mysql::EOFHeader && pkt.len() < 9 {
                    break;
                }
            }
        }

        // 5. SHOW SESSION_STATES must encode all 3 statements (1 & 3 from PoC fallback, 2 from new stack).
        let rows = parity_query(&mut cc, &mut client, "SHOW SESSION_STATES")
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        let exported_json = rows[0][0].as_deref().unwrap().to_owned();
        let mut decoded = tidb_sessionctx::sessionstates::SessionStates::default();
        decoded
            .unmarshal_json(exported_json.as_bytes())
            .expect("SHOW SESSION_STATES JSON must unmarshal");
        assert_eq!(decoded.prepared_stmt_id, 3);
        let pstmts = decoded
            .prepared_stmts
            .as_ref()
            .expect("prepared-stmts must be present");
        let mut keys: Vec<u32> = pstmts.keys().copied().collect();
        keys.sort_unstable();
        assert_eq!(keys, vec![1, 2, 3], "exported keys mismatch: {pstmts:?}");
        assert_eq!(pstmts[&1].stmt_text, "SHOW WARNINGS");
        assert_eq!(pstmts[&1].stmt_db, "test");
        assert!(pstmts[&1].param_types.is_empty());
        assert_eq!(pstmts[&2].stmt_text, "SELECT ? + 100");
        assert_eq!(pstmts[&2].stmt_db, "test");
        assert_eq!(pstmts[&2].param_types, vec![mysql::TypeLonglong, 0x00]);
        assert_eq!(pstmts[&3].stmt_text, "SHOW VARIABLES LIKE ?");
        assert_eq!(pstmts[&3].stmt_db, "test");
        assert_eq!(pstmts[&3].param_types, vec![mysql::TypeVarString, 0x00]);

        // 6. Bound long data on PoC-only ID 3 must still reject SHOW SESSION_STATES with 8146.
        let mut long_pkt = vec![mysql::ComStmtSendLongData];
        long_pkt.extend_from_slice(&id3.to_le_bytes());
        long_pkt.extend_from_slice(&0u16.to_le_bytes());
        long_pkt.extend_from_slice(b"auto");
        cc.dispatch(&long_pkt).await.unwrap();
        let err = parity_query(&mut cc, &mut client, "SHOW SESSION_STATES")
            .await
            .unwrap_err();
        assert_eq!(err.0, tidb_base::errno::ErrCannotMigrateSession);
        assert!(err.2.contains("prepared statements have bound params"));

        // 7. Migrate onto a fresh connection and execute all 3 restored statements with their IDs
        //    (using new_params_bound_flag=0 for parameterized statements 2 and 3).
        let (mut cc2, mut client2) = new_parity_conn(NewStackMode::Fallback).await;
        let escaped = exported_json.replace('\\', "\\\\").replace('\'', "\\'");
        parity_query(
            &mut cc2,
            &mut client2,
            &format!("SET SESSION_STATES '{escaped}'"),
        )
        .await
        .unwrap();

        // Execute migrated ID 1 ("SHOW WARNINGS")
        let mut m_exec1 = vec![mysql::ComStmtExecute];
        m_exec1.extend_from_slice(&1u32.to_le_bytes());
        m_exec1.push(0x00);
        m_exec1.extend_from_slice(&1u32.to_le_bytes());
        parity_dispatch(&mut cc2, &m_exec1).await;
        let (_, m_first1) = read_packet(&mut client2).await;
        assert_ne!(
            m_first1[0],
            mysql::ErrHeader,
            "migrated SHOW WARNINGS failed: {m_first1:?}"
        );
        let (m_cols1, _, _) = tidb_server::util::parse_length_encoded_int(&m_first1);
        for _ in 0..m_cols1 {
            let _ = read_packet(&mut client2).await;
        }
        loop {
            let (_, pkt) = read_packet(&mut client2).await;
            if pkt[0] == mysql::EOFHeader && pkt.len() < 9 {
                break;
            }
        }

        // Execute migrated ID 2 ("SELECT ? + 100", new_params_bound_flag=0, arg=23 => 123)
        let mut m_exec2 = vec![mysql::ComStmtExecute];
        m_exec2.extend_from_slice(&2u32.to_le_bytes());
        m_exec2.push(0x00);
        m_exec2.extend_from_slice(&1u32.to_le_bytes());
        m_exec2.push(0x00); // null_bitmap
        m_exec2.push(0x00); // new_params_bound_flag = 0
        m_exec2.extend_from_slice(&23i64.to_le_bytes());
        parity_dispatch(&mut cc2, &m_exec2).await;
        let (_, m_cnt2) = read_packet(&mut client2).await;
        assert_eq!(m_cnt2, vec![1]);
        let _ = read_packet(&mut client2).await;
        let (_, m_row2) = read_packet(&mut client2).await;
        assert_eq!(i64::from_le_bytes(m_row2[2..10].try_into().unwrap()), 123);
        assert_eq!(read_packet(&mut client2).await.1[0], mysql::EOFHeader);

        // Execute migrated ID 3 ("SHOW VARIABLES LIKE ?", new_params_bound_flag=0, arg="autocommit")
        let mut m_exec3 = vec![mysql::ComStmtExecute];
        m_exec3.extend_from_slice(&3u32.to_le_bytes());
        m_exec3.push(0x00);
        m_exec3.extend_from_slice(&1u32.to_le_bytes());
        m_exec3.push(0x00); // null_bitmap
        m_exec3.push(0x00); // new_params_bound_flag = 0
        m_exec3.push(10);
        m_exec3.extend_from_slice(b"autocommit");
        parity_dispatch(&mut cc2, &m_exec3).await;
        let (_, m_first3) = read_packet(&mut client2).await;
        assert_ne!(
            m_first3[0],
            mysql::ErrHeader,
            "migrated SHOW VARIABLES LIKE ? failed: {m_first3:?}"
        );
        let (m_cols3, _, _) = tidb_server::util::parse_length_encoded_int(&m_first3);
        for _ in 0..m_cols3 {
            let _ = read_packet(&mut client2).await;
        }
        let mut m_rows3 = 0usize;
        loop {
            let (_, pkt) = read_packet(&mut client2).await;
            if pkt[0] == mysql::EOFHeader && pkt.len() < 9 {
                break;
            }
            m_rows3 += 1;
        }
        assert_eq!(m_rows3, 1, "expected 1 autocommit row after migration");

        let _ = std::fs::remove_file(&cert_path);
        let _ = std::fs::remove_file(&key_path);
    }
}
