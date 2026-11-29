//! Coexistence adapter connecting `tidb-server`'s async driver traits (`IDriver`, `QueryCtx`,
//! `ResultSet`) to `poc-session::Session` and its VS1 [`crate::router::Router`].
//!
//! [`PocSessionCtx`] wraps [`crate::Session`] directly without opening a second
//! `tidb_session::Session`: `NewSession` owns the single `TiDBContext` shared by both the
//! router and `PocSessionCtx`. Statements routed to `Route::New` stream directly through
//! `TiDBContext -> TiDBResultSet`; statements handled by the PoC wrap their materialized
//! `tidb_mysql_protocol::ResultSet` in [`MaterializedResultSet`].

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::contextutil::{SQLWarn, WarnLevelWarning};
use tidb_base::mysql::{self, SQLMode};
use tidb_base::tls::{TlsConnectionState, tls_cipher_to_string};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_mysql_protocol::{
    ColumnDef, ColumnType, ConnectionInfo, OkInfo, Response, ResultSet as PocResultSet,
    SessionHandler as _, SqlError, Value,
};
use tidb_parser::ParseOptions;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::FieldType;
use tidb_privilege::UserPrivileges;
use tidb_runtime::cancel::KillCancel;
use tidb_server::column::Info;
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet as ServerResultSet};
use tidb_server::resultset::ResultSet as TiDBResultSet;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager, SessionMdlState};
use tidb_sessionctx::variable::tidb_defs::DefMaxAllowedPacket;
use tidb_sessiontxn::{StmtErrorAction, StmtErrorHandlePoint, error_action};
use tidb_types::enum_type::Enum;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::set_type::Set;

use crate::router::StreamingOutcome;
use crate::router::newstack::ClearGuards;
use crate::{Factory, RouterGuard, Session};

const MATERIALIZED_BATCH_SIZE: usize = 1024;

/// Converts a PoC [`SqlError`] back into a [`tidb_base::Error`] preserving any originating
/// Go-ported error and its code.
/// Converts a PoC [`SqlError`] into a normalized [`tidb_base::Error`] using the authoritative
/// `terror::class_for_mysql_code` registry lookup so `terror::to_sql_error` preserves exact wire
/// codes (`1045`, `1862`, `3118`, `1235`, `1251`, `1146`, etc.).
pub fn sql_error_to_base(err: SqlError) -> Error {
    if let Some(src) = err.source_err {
        return src;
    }
    let class =
        tidb_base::terror::class_for_mysql_code(err.code).unwrap_or(tidb_base::terror::ClassServer);
    class.synthesize(err.code, err.message)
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
        org_name: col.org_name.clone(),
        column_length: col.column_length,
        charset: col.charset,
        flag: col.flags,
        decimal: col.decimals,
        tp,
        default_value: None,
    }
}

/// Builds a `FieldType` suitable for `Chunk` column storage from a PoC [`ColumnDef`].
fn column_def_to_field_type(col: &ColumnDef) -> FieldType {
    let tp = match col.column_type {
        ColumnType::Decimal => mysql::TypeNewDecimal,
        ColumnType::NewDate => mysql::TypeDate,
        other => other as u8,
    };
    let mut ft = tidb_types::field_type::new_field_type(tp);
    ft.set_flag(usize::from(col.flags));
    ft.set_decimal(isize::from(col.decimals));
    ft
}

/// Appends one PoC [`Value`] cell into `chunk` column `col_idx`.
fn append_poc_value(
    chunk: &mut Chunk,
    col_idx: usize,
    col: &ColumnDef,
    val: &Value,
) -> Result<(), Error> {
    if matches!(val, Value::Null) {
        chunk.append_null(col_idx);
        return Ok(());
    }
    match col.column_type {
        ColumnType::Null => chunk.append_null(col_idx),
        ColumnType::Tiny
        | ColumnType::Short
        | ColumnType::Int24
        | ColumnType::Long
        | ColumnType::Year => {
            let v = match *val {
                Value::Int(i) => i,
                Value::UInt(u) => u as i64,
                _ => {
                    return Err(tidb_server::err::ErrInvalidType.clone());
                }
            };
            chunk.append_int64(col_idx, v);
        }
        ColumnType::LongLong => {
            if col.is_unsigned() {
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
        ColumnType::Float => {
            let f = match *val {
                Value::Float(f) => f,
                Value::Double(d) => d as f32,
                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
            };
            chunk.append_float32(col_idx, f);
        }
        ColumnType::Double => {
            let d = match *val {
                Value::Double(d) => d,
                Value::Float(f) => f64::from(f),
                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
            };
            chunk.append_float64(col_idx, d);
        }
        ColumnType::Decimal | ColumnType::NewDecimal => {
            let s = match val {
                Value::Decimal(s) => s.as_bytes(),
                Value::Bytes(b) => b.as_slice(),
                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
            };
            let mut dec = MyDecimal::default();
            let _ = dec.from_string(s);
            chunk.append_my_decimal(col_idx, &dec);
        }
        ColumnType::Date | ColumnType::NewDate | ColumnType::Datetime | ColumnType::Timestamp => {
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
            let tp = match col.column_type {
                ColumnType::NewDate => mysql::TypeDate,
                other => other as u8,
            };
            let fsp = if col.decimals == mysql::NotFixedDec as u8 {
                0
            } else {
                isize::from(col.decimals)
            };
            chunk.append_time(col_idx, tidb_types::time::new_time(ct, tp, fsp));
        }
        ColumnType::Duration => {
            let Value::Time(dur) = *val else {
                return Err(tidb_server::err::ErrInvalidType.clone());
            };
            let total_ns = (i64::from(dur.hours) * 3600
                + i64::from(dur.minutes) * 60
                + i64::from(dur.seconds))
                * 1_000_000_000
                + i64::from(dur.microseconds) * 1_000;
            let signed = if dur.negative { -total_ns } else { total_ns };
            let fsp = if col.decimals == mysql::NotFixedDec as u8 {
                0
            } else {
                isize::from(col.decimals)
            };
            chunk.append_duration(
                col_idx,
                tidb_types::time::Duration {
                    duration: signed,
                    fsp,
                },
            );
        }
        ColumnType::Enum => {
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
        ColumnType::Set => {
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
        ColumnType::Json => {
            let Value::Bytes(b) = val else {
                return Err(tidb_server::err::ErrInvalidType.clone());
            };
            let j = tidb_types::json::parse_binary_json_from_string(b)?;
            chunk.append_json(col_idx, &j);
        }
        ColumnType::Varchar
        | ColumnType::VarString
        | ColumnType::String
        | ColumnType::Bit
        | ColumnType::TinyBlob
        | ColumnType::MediumBlob
        | ColumnType::LongBlob
        | ColumnType::Blob
        | ColumnType::Geometry => {
            let bytes: &[u8] = match val {
                Value::Bytes(b) => b.as_slice(),
                Value::Decimal(s) => s.as_bytes(),
                _ => return Err(tidb_server::err::ErrInvalidType.clone()),
            };
            chunk.append_bytes(col_idx, bytes);
        }
    }
    Ok(())
}

/// [`ServerResultSet`] backed by a materialized PoC [`PocResultSet`].
///
/// Yields rows in batches of up to 1024 into `Chunk` without borrowing the session.
pub struct MaterializedResultSet {
    poc_cols: Vec<ColumnDef>,
    infos: Vec<Info>,
    field_types: Vec<FieldType>,
    rows: Vec<Vec<Value>>,
    cursor: usize,
    closed: bool,
}

impl MaterializedResultSet {
    /// Wraps a materialized PoC result set for `ClientConn::write_result_set`.
    pub fn new(rs: PocResultSet) -> Self {
        let infos = rs.columns.iter().map(column_def_to_info).collect();
        let field_types = rs.columns.iter().map(column_def_to_field_type).collect();
        Self {
            poc_cols: rs.columns,
            infos,
            field_types,
            rows: rs.rows,
            cursor: 0,
            closed: false,
        }
    }
}

#[async_trait]
impl ServerResultSet for MaterializedResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(new_chunk_with_capacity(
            &self.field_types,
            MATERIALIZED_BATCH_SIZE,
        ))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.closed || self.cursor >= self.rows.len() {
            return Ok(());
        }
        let end = (self.cursor + MATERIALIZED_BATCH_SIZE).min(self.rows.len());
        for row in &self.rows[self.cursor..end] {
            for (col_idx, (col, val)) in self.poc_cols.iter().zip(row.iter()).enumerate() {
                append_poc_value(req, col_idx, col, val)?;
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
        Ok(self.field_types.clone())
    }

    fn try_detach(&mut self, _ctx: &dyn QueryCtx) -> Result<bool, Error> {
        Ok(false)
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
        }
    }
}

#[async_trait]
impl ServerResultSet for StreamingNewStackResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        self.inner.new_chunk()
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

    fn try_detach(&mut self, ctx: &dyn QueryCtx) -> Result<bool, Error> {
        ServerResultSet::try_detach(&mut self.inner, ctx)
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
    last_ok: OkInfo,
    last_was_new_stack: bool,
    last_parse_duration: Duration,
    tls_state: Option<Arc<TlsConnectionState>>,
    fallback_in_bytes: AtomicU64,
    fallback_out_bytes: AtomicU64,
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
            last_ok: OkInfo::default(),
            last_was_new_stack: false,
            last_parse_duration: Duration::ZERO,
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
}

#[async_trait]
impl QueryCtx for PocSessionCtx {
    fn status(&self) -> u16 {
        self.session.status_flags()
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
        self.last_ok
            .warnings
            .max(u16::try_from(self.session.state.warnings.len()).unwrap_or(u16::MAX))
    }

    fn max_allowed_packet(&self) -> u64 {
        if let Some(se) = self.as_tidb_session() {
            return se.vars().max_allowed_packet;
        }
        self.session
            .state
            .default_vars
            .as_ref()
            .map_or(DefMaxAllowedPacket, |s| s.vars().max_allowed_packet)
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

    fn get_character_set_client(&mut self) -> Result<String, Error> {
        if let Some(se) = self.as_tidb_session_mut() {
            return se
                .vars_mut()
                .get_session_or_global_system_var("character_set_client");
        }
        Ok(self.session.state.charset.clone())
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

    fn auth(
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
        let info = up.connection_verification(
            user,
            &auth_user,
            &auth_host,
            auth_data,
            salt,
            self.tls_state.as_deref(),
            is_unix_socket,
            None,
        )?;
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

    fn process_info_slot(&self) -> Arc<ArcSwapOption<ProcessInfo>> {
        Arc::clone(&self.session.state.ctrl.process_info)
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
        let opts = if let Some(se) = self.as_tidb_session() {
            let vars = se.vars();
            ParseOptions {
                window_functions: vars.enable_window_function,
                sql_mode: SQLMode(vars.sql_mode),
            }
        } else {
            self.session
                .state
                .parse_options()
                .map_err(sql_error_to_base)?
        };
        let start = Instant::now();
        let out = match tidb_parser::parse(sql, &opts) {
            Ok(out) => out,
            Err(e) => {
                let (code, msg) = tidb_parser::format_parse_error_parts(sql, &e);
                let base_err = tidb_parser::format_parse_error(sql, &e);
                let sqle = SqlError::new(code, msg).with_source_err(base_err);
                if let Some(mut router) = RouterGuard::take(&mut self.session.router) {
                    let wrapped = router.handle_parse_error(&mut self.session.state, sql, sqle);
                    return Err(sql_error_to_base(wrapped));
                }
                let wrapped = crate::router::log_and_wrap_parse_error(
                    self.session.state.connection_id,
                    self.session.session_alias(),
                    self.session.redact_mode(),
                    sql,
                    sqle,
                );
                return Err(sql_error_to_base(wrapped));
            }
        };
        let parse_dur = start.elapsed();
        tidb_metrics::parse_duration(parse_dur);
        self.last_parse_duration = parse_dur;

        let warns = out
            .warnings
            .iter()
            .map(|d| SQLWarn {
                level: WarnLevelWarning.into(),
                err: if d.code != 0 {
                    tidb_base::terror::ClassParser.synthesize(d.code, d.msg.clone())
                } else {
                    tidb_base::errors::new(d.msg.clone())
                },
            })
            .collect();
        let stmt_texts: Vec<String> = (0..out.stmts.len())
            .map(|idx| out.stmt_text(sql, idx).to_owned())
            .collect();
        let stmts = out
            .stmts
            .into_iter()
            .zip(stmt_texts)
            .map(|(node, raw_sql)| QueryStmt {
                node: Box::new(node),
                raw_sql,
            })
            .collect();
        Ok((stmts, warns))
    }

    async fn execute_stmt(
        &mut self,
        stmt: QueryStmt,
    ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
        let raw_sql = stmt.raw_sql.clone();
        // Match Go `session.Parse` (`pkg/session/session.go:1597`): `DurationParse` is recorded
        // once per `COM_QUERY` and stays visible to every statement in a multi-statement batch
        // until the next `parse()` overwrites it.
        let parse_dur = self.last_parse_duration;
        self.session
            .set_process_info_command(&raw_sql, mysql::ComQuery);
        let resp = if let Some(mut router) = RouterGuard::take(&mut self.session.router) {
            match router
                .try_query_streaming(&mut self.session.state, stmt, parse_dur)
                .await
            {
                StreamingOutcome::ResultSet(rs, guards) => {
                    self.last_was_new_stack = true;
                    self.last_ok = OkInfo::default();
                    return Ok(Some(Box::new(StreamingNewStackResultSet {
                        inner: rs,
                        router_finished: false,
                        _guards: guards,
                    })));
                }
                StreamingOutcome::Ok => {
                    self.last_was_new_stack = true;
                    self.last_ok = OkInfo::default();
                    return Ok(None);
                }
                StreamingOutcome::Error(err) => {
                    self.last_was_new_stack = true;
                    return Err(err);
                }
                StreamingOutcome::Poc(r) => {
                    self.last_was_new_stack = false;
                    r.map_err(sql_error_to_base)?
                }
            }
        } else {
            self.last_was_new_stack = false;
            self.session
                .query(&raw_sql)
                .await
                .map_err(sql_error_to_base)?
        };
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

    fn close(&mut self) -> Result<(), Error> {
        drop(self.session.state.txn.take());
        if let Some(router) = &mut self.session.router {
            router.new_stack_mut().session_mut().close();
        } else {
            self.session.state.ctrl.process_info.store(None);
        }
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
        if let Some(s) = self.session.state.default_vars.as_ref() {
            return s.vars().get_system_var(name);
        }
        (String::new(), false)
    }

    fn multi_statement_mode(&self) -> i64 {
        self.as_tidb_session()
            .map(|se| se.vars().multi_statement_mode)
            .unwrap_or(0)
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
        self.as_tidb_session()
            .map(|se| se.vars().stmt_ctx().stmt_type.clone())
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

    fn set_connection_info(
        &mut self,
        info: tidb_sessionctx::variable::session_methods::ConnectionInfo,
    ) {
        if let Some(se) = self.as_tidb_session_mut() {
            se.vars_mut().connection_info = Some(info);
        }
    }

    async fn field_list(&mut self, table: &str) -> Result<Vec<Info>, Error> {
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
        set_applied: usize,
        poc_runs: usize,
        begin_command_calls: usize,
        last_parse_dur: Option<Duration>,
        last_poc_is_select: Option<bool>,
    }

    impl StubPoc {
        fn new() -> Self {
            Self {
                values: PocValues {
                    current_db: None,
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    results_charset: Some("utf8mb4".to_owned()),
                },
                set_applied: 0,
                poc_runs: 0,
                begin_command_calls: 0,
                last_parse_dur: None,
                last_poc_is_select: None,
            }
        }
    }

    impl PocEngine for StubPoc {
        fn admissible_schema_version(&self) -> Option<i64> {
            None
        }
        fn in_txn(&self) -> bool {
            false
        }
        fn values(&self) -> PocValues {
            self.values.clone()
        }
        fn set_applied(&self) -> usize {
            self.set_applied
        }
        fn begin_command(&mut self) {
            self.set_applied = 0;
            self.begin_command_calls += 1;
        }
        fn start_statement(&mut self, _: StmtType, parse: Duration) {
            self.last_parse_dur = Some(parse);
        }
        fn run<'a>(&'a mut self, lowered: &'a Lowered) -> BoxFut<'a, Result<Response, SqlError>> {
            self.poc_runs += 1;
            self.last_poc_is_select = Some(matches!(lowered.stmt, tidb_sql::Statement::Select(_)));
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
        fn prepare(&mut self, _: u32, _: Lowered) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
            Box::pin(async { Ok(PreparedInfo::default()) })
        }
        fn execute(&mut self, _: u32, _: Vec<Param>) -> BoxFut<'_, Result<Response, SqlError>> {
            Box::pin(async { Ok(Response::ok()) })
        }
        fn close(&mut self, _: u32) {}
    }

    /// Minimal `QueryCtx` wrapper around a `Router` + `StubPoc` exercising the exact same
    /// single-session streaming and PoC fallback wiring as `PocSessionCtx` without needing PD.
    pub(super) struct TestDualStackCtx {
        pub(super) router: Router,
        pub(super) poc: StubPoc,
        pub(super) last_parse_dur: Duration,
    }

    #[async_trait]
    impl QueryCtx for TestDualStackCtx {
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
        fn auth(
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
            let start = Instant::now();
            let out = match tidb_parser::parse(sql, &ParseOptions::default()) {
                Ok(out) => out,
                Err(e) => {
                    let (code, msg) = tidb_parser::format_parse_error_parts(sql, &e);
                    let base_err = tidb_parser::format_parse_error(sql, &e);
                    let sqle = SqlError::new(code, msg).with_source_err(base_err);
                    let wrapped = self.router.handle_parse_error(&mut self.poc, sql, sqle);
                    return Err(sql_error_to_base(wrapped));
                }
            };
            self.last_parse_dur = start.elapsed().max(Duration::from_nanos(1));
            let stmt_texts: Vec<String> = (0..out.stmts.len())
                .map(|idx| out.stmt_text(sql, idx).to_owned())
                .collect();
            Ok((
                out.stmts
                    .into_iter()
                    .zip(stmt_texts)
                    .map(|(node, raw_sql)| QueryStmt {
                        node: Box::new(node),
                        raw_sql,
                    })
                    .collect(),
                Vec::new(),
            ))
        }
        async fn execute_stmt(
            &mut self,
            stmt: QueryStmt,
        ) -> Result<Option<Box<dyn ServerResultSet>>, Error> {
            let parse_dur = self.last_parse_dur;
            match self
                .router
                .try_query_streaming(&mut self.poc, stmt, parse_dur)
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
        fn close(&mut self) -> Result<(), Error> {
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
        let ctx = TestDualStackCtx {
            router,
            poc,
            last_parse_dur: Duration::ZERO,
        };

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

        // 2. PoC SET syncs into the SAME shared tidb_session::Session (`max_execution_time = 250`).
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

        // 3. PoC fallback SELECT (`SHOW VARIABLES`) wraps rows in MaterializedResultSet and streams cleanly.
        cc.pkt_mut().unwrap().set_sequence(0);
        let (mut stmts, _) = cc.get_ctx_mut().unwrap().parse("SHOW VARIABLES").unwrap();
        let mut poc_rs = cc
            .get_ctx_mut()
            .unwrap()
            .execute_stmt(stmts.remove(0))
            .await
            .unwrap()
            .expect("SHOW VARIABLES produces MaterializedResultSet");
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
        assert_eq!(dual.poc.poc_runs, 2);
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
            tidb_session::Session::new(
                tidb_session::Dialect::MySQL,
                Box::new(crate::router::newstack::ClusterGlobals::compiled_defaults()),
            ),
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
        let mut ctx = TestDualStackCtx {
            router,
            poc,
            last_parse_dur: Duration::ZERO,
        };

        // Multi-statement batch: stmt 0 (`SELECT 1;`) runs on new stack, stmt 1 (` SELECT 2;`
        // under cost_model_version=1) hits Blocked (EXC.B) and falls back to PoC — proving PoC
        // re-parses ONLY stmt 1's own Go-exact `stmt.Text()` instead of the entire batch, and
        // every statement in the batch sees the same COM_QUERY `DurationParse`.
        let (stmts, warns) = ctx.parse("SELECT 1; SELECT 2; SHOW VARIABLES").unwrap();
        assert!(warns.is_empty());
        assert_eq!(stmts.len(), 3);
        assert_eq!(stmts[0].raw_sql, "SELECT 1;");
        assert_eq!(stmts[1].raw_sql, " SELECT 2;");
        assert_eq!(stmts[2].raw_sql, " SHOW VARIABLES");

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
        let mut rs2 = ctx
            .execute_stmt(iter.next().unwrap())
            .await
            .unwrap()
            .unwrap();
        rs2.close(&mut ctx).await.unwrap();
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
        use tidb_session::{Dialect, Session};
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
        let mut se = Session::new(
            Dialect::MySQL,
            Box::new(crate::router::newstack::ClusterGlobals::compiled_defaults()),
        );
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
}
