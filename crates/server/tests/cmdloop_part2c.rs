//! Comprehensive D03.1 Part 2c protocol & command-loop integration tests:
//! - Multi-statement `COM_QUERY` (`OFF` -> `8130`, `WARN` -> `8130` warning + execution, `ON`,
//!   `CLIENT_MULTI_STATEMENTS`, `SERVER_MORE_RESULTS_EXISTS`, error short-circuit, trailing `\0`)
//! - `COM_SET_OPTION` (`0` enable / `1` disable / malformed)
//! - `COM_CHANGE_USER` (success, charset skip preserving `collation`, `zstd_level = 0`,
//!   resource-group counter migration, `1040` check, and full rollback on failure)
//! - `COM_RESET_CONNECTION` (preserves `conn_db`, resets session without password check)
//! - `COM_FIELD_LIST` (default values including `NULL` / `CURRENT_TIMESTAMP` via `TiDBDriver` +
//!   `InfoSchemaV2`, and `1142` privilege check)
//! - `COM_REFRESH` (`0x01` `FLUSH PRIVILEGES` with `ReloadPriv` + local reload hook, `0x02` noop,
//!   empty-payload panic recovery to `1105`)
//! - `COM_SHUTDOWN` (`D03.1-D6(a)`: `ShutdownPriv` check -> `1227` vs authorized local shutdown)
//! - `COM_STATISTICS`, `COM_PING` (healthy OK vs shutting down `1053`), `COM_INIT_DB`, `COM_QUIT`
//! - `InputDecoder` non-UTF-8 (`gbk`) decoding + `ResultEncoder` (`gbk` / `binary`) round-trip
//! - `SHOW SESSION STATUS LIKE 'Uptime'` via `stat.rs` (`DefaultStatusVarScopeFlag`) + TLS cert
//!   `Ssl_server_not_before` / `Ssl_server_not_after`
//! - `wait_timeout` (including `0` = infinite), `tidb_idle_transaction_timeout`, shutdown drain
//!   `!in_txn` vs `in_txn`, and `should_install_connection_alive_during_execute`

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tidb_base::contextutil::SQLWarn;
use tidb_base::mysql::{self, PrivilegeType, ReloadPriv, SelectPriv, ShutdownPriv};
use tidb_base::tls::TlsConnectionState;
use tidb_base::{Error, errno, errors, go_args, terror};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_infoschema::infoschema_v2::new_data;
use tidb_infoschema::new_builder;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_model::{AnyValue, ColumnInfo, DBInfo, StatePublic, TableInfo};
use tidb_parser::auth::UserIdentity;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_privilege::{
    Handle as PrivHandle, MySQLPrivilege, PrivilegeManager as _, UserPrivileges, UserRecord,
};
use tidb_runtime::cancel::KillCancel;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::Info;
use tidb_server::conn::{ClientConn, should_install_connection_alive_during_execute};
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::driver_tidb::TiDBDriver;
use tidb_server::server::Server;
use tidb_server::session_mgr::{ConnControl, ServerSessionManager};
use tidb_server::tls::load_tls_certificates;
use tidb_sessiontxn::{StmtErrorAction, StmtErrorHandlePoint, error_action, retry_ready};

fn encode_native_password(pwd: &str) -> String {
    use sha1::Digest as _;
    if pwd.is_empty() {
        return String::new();
    }
    let s1 = sha1::Sha1::digest(pwd.as_bytes());
    let s2 = sha1::Sha1::digest(s1);
    let mut out = String::with_capacity(41);
    out.push('*');
    for b in s2 {
        out.push_str(&format!("{b:02X}"));
    }
    out
}

fn scramble_native_password(salt: &[u8], pwd: &str) -> [u8; 20] {
    use sha1::Digest as _;
    let s1 = sha1::Sha1::digest(pwd.as_bytes());
    let s2 = sha1::Sha1::digest(s1);
    let mut h = sha1::Sha1::new();
    h.update(salt);
    h.update(s2);
    let mask = h.finalize();
    let mut out = [0u8; 20];
    for i in 0..20 {
        out[i] = s1[i] ^ mask[i];
    }
    out
}
struct MockTestStore;

impl tidb_sessiontxn::sctx::Oracle for MockTestStore {
    fn get_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
        Box::pin(async { Ok(1) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
        Box::pin(async { Ok(1) })
    }
}

impl tidb_kv::kv::Storage for MockTestStore {
    fn begin<'a>(
        &'a self,
        _: &'a [tidb_kv::kv::TxnOption],
    ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
        Box::pin(async { Err(tidb_base::errors::new("unused")) })
    }
    fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
        unreachable!()
    }
    fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
        unreachable!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock".to_owned()
    }
    fn current_version<'a>(
        &'a self,
        _: &'a str,
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
        Box::pin(async { Ok(tidb_kv::version::new_version(1)) })
    }
    fn name(&self) -> String {
        "mock".to_owned()
    }
    fn describe(&self) -> String {
        "mock".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::ScopeSession;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::session_methods::ConnectionInfo;
use tidb_sessionctx::variable::statusvar::{
    DefaultStatusVarScopeFlag, Statistics as _, StatusValue, get_status_vars, register_statistics,
    unregister_statistics,
};
use tidb_sessionctx::variable::varsutil::{OffInt, OnInt, WarnInt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// ---------------------------------------------------------------------------
// Wire framing helpers
// ---------------------------------------------------------------------------

async fn send_pkt(stream: &mut tokio::io::DuplexStream, seq: u8, payload: &[u8]) {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ];
    stream.write_all(&hdr).await.unwrap();
    stream.write_all(payload).await.unwrap();
    stream.flush().await.unwrap();
}

async fn recv_pkt(stream: &mut tokio::io::DuplexStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await.unwrap();
    let len = (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await.unwrap();
    }
    (hdr[3], body)
}

fn parse_ok_status_and_warnings(pkt: &[u8]) -> (u16, u16) {
    assert_eq!(pkt[0], mysql::OKHeader, "expected OK packet, got {pkt:?}");
    // affected_rows=0 (1B), last_insert_id=0 (1B), status (2B), warnings (2B)
    let status = u16::from_le_bytes([pkt[3], pkt[4]]);
    let warnings = u16::from_le_bytes([pkt[5], pkt[6]]);
    (status, warnings)
}

fn parse_err_code(pkt: &[u8]) -> u16 {
    assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet, got {pkt:?}");
    u16::from_le_bytes([pkt[1], pkt[2]])
}

// ---------------------------------------------------------------------------
// Minimal single-row string ResultSet for wire tests
// ---------------------------------------------------------------------------

struct SingleStringRs {
    col_name: String,
    rows: Vec<Vec<Vec<u8>>>,
    idx: usize,
    closed: bool,
    infos: Vec<Info>,
}

impl SingleStringRs {
    fn new(col_names: &[&str], rows: Vec<Vec<String>>) -> Self {
        Self::new_raw(
            col_names,
            rows.into_iter()
                .map(|r| r.into_iter().map(String::into_bytes).collect())
                .collect(),
        )
    }

    fn new_raw(col_names: &[&str], rows: Vec<Vec<Vec<u8>>>) -> Self {
        let infos = col_names
            .iter()
            .map(|n| Info {
                name: (*n).to_owned(),
                org_name: (*n).to_owned(),
                column_length: 256,
                charset: mysql::DefaultCollationID as u16,
                tp: mysql::TypeVarString,
                ..Info::default()
            })
            .collect();
        Self {
            col_name: col_names.first().copied().unwrap_or("").to_owned(),
            rows,
            idx: 0,
            closed: false,
            infos,
        }
    }
}

#[async_trait]
impl ResultSet for SingleStringRs {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        let fts: Vec<FieldType> = self
            .infos
            .iter()
            .map(|_| tidb_types::field_type::new_field_type(mysql::TypeVarString))
            .collect();
        Ok(new_chunk_with_capacity(&fts, 32))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.closed || self.idx >= self.rows.len() {
            return Ok(());
        }
        for row in &self.rows[self.idx..] {
            for (c, val) in row.iter().enumerate() {
                req.append_bytes(c, val);
            }
        }
        self.idx = self.rows.len();
        Ok(())
    }

    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.closed = true;
        let _ = &self.col_name;
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.infos)
    }

    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self
            .infos
            .iter()
            .map(|_| tidb_types::field_type::new_field_type(mysql::TypeVarString))
            .collect())
    }
}

// ---------------------------------------------------------------------------
// Configurable Mock Driver & QueryCtx for protocol/command tests
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StmtErrorTestMode {
    None,
    RetryOnce,
    AlwaysRetry,
    ReplaceErr,
    RetryNonRetryableResultSet,
}

struct PartialFailRs {
    emitted: bool,
    closed: bool,
    infos: Vec<Info>,
}

impl PartialFailRs {
    fn new() -> Self {
        Self {
            emitted: false,
            closed: false,
            infos: vec![Info {
                name: "v".to_owned(),
                org_name: "v".to_owned(),
                column_length: 256,
                charset: mysql::DefaultCollationID as u16,
                tp: mysql::TypeVarString,
                ..Info::default()
            }],
        }
    }
}

#[async_trait]
impl ResultSet for PartialFailRs {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(new_chunk_with_capacity(
            &[tidb_types::field_type::new_field_type(mysql::TypeVarString)],
            4,
        ))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if !self.emitted {
            self.emitted = true;
            req.append_bytes(0, b"first_chunk");
            return Ok(());
        }
        Err(tidb_kv::error::ErrWriteConflict.clone())
    }

    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.closed = true;
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.infos)
    }

    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(vec![tidb_types::field_type::new_field_type(
            mysql::TypeVarString,
        )])
    }
}

struct CmdTestDriver {
    priv_handle: Arc<PrivHandle>,
    last_compression_level: Arc<AtomicI32>,
    last_conn_info: Arc<parking_lot::Mutex<Option<ConnectionInfo>>>,
    seen_queries: Arc<parking_lot::Mutex<Vec<String>>>,
    shutdown_count: Arc<AtomicUsize>,
    flush_priv_count: Arc<AtomicUsize>,
    server_slot: Arc<parking_lot::RwLock<Option<Arc<Server>>>>,
    default_wait_timeout: Arc<parking_lot::RwLock<String>>,
    default_idle_txn_timeout: Arc<AtomicI32>,
    query_started_notify: Arc<tokio::sync::Notify>,
    stmt_error_mode: Arc<parking_lot::Mutex<StmtErrorTestMode>>,
    seen_retrying_states: Arc<parking_lot::Mutex<Vec<bool>>>,
    retrying_attempts: Arc<AtomicUsize>,
    command_done_calls: Arc<AtomicUsize>,
}

impl CmdTestDriver {
    fn new(mp: MySQLPrivilege) -> Arc<Self> {
        Arc::new(Self {
            priv_handle: Arc::new(PrivHandle::new(mp)),
            last_compression_level: Arc::new(AtomicI32::new(-1)),
            last_conn_info: Arc::new(parking_lot::Mutex::new(None)),
            seen_queries: Arc::new(parking_lot::Mutex::new(Vec::new())),
            shutdown_count: Arc::new(AtomicUsize::new(0)),
            flush_priv_count: Arc::new(AtomicUsize::new(0)),
            server_slot: Arc::new(parking_lot::RwLock::new(None)),
            default_wait_timeout: Arc::new(parking_lot::RwLock::new("28800".to_owned())),
            default_idle_txn_timeout: Arc::new(AtomicI32::new(0)),
            query_started_notify: Arc::new(tokio::sync::Notify::new()),
            stmt_error_mode: Arc::new(parking_lot::Mutex::new(StmtErrorTestMode::None)),
            seen_retrying_states: Arc::new(parking_lot::Mutex::new(Vec::new())),
            retrying_attempts: Arc::new(AtomicUsize::new(0)),
            command_done_calls: Arc::new(AtomicUsize::new(0)),
        })
    }
}

struct CmdTestCtx {
    conn_id: u64,
    capability: u32,
    status: u16,
    user: Option<UserIdentity>,
    pm: Option<Arc<UserPrivileges>>,
    current_db: String,
    resource_group: String,
    multi_stmt_mode: i64,
    in_multi_stmts: bool,
    warnings: Vec<SQLWarn>,
    charset_client: String,
    charset_connection: String,
    charset_results: String,
    sql_mode: i64,
    wait_timeout: String,
    idle_txn_timeout: i64,
    killer: Arc<SqlKiller>,
    kill_cancel: KillCancel,
    process_info: Arc<tidb_sessionctx::session_mgr::ProcessInfoSlot>,
    retrying: bool,
    driver: Arc<CmdTestDriver>,
}

#[async_trait]
impl IDriver for CmdTestDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        _collation: u8,
        dbname: &str,
        _tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let wt = self.default_wait_timeout.read().clone();
        let idle_txn = i64::from(self.default_idle_txn_timeout.load(Ordering::SeqCst));
        let killer = SqlKiller::new();
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        let kill_cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
        {
            let notify = kill_cancel.clone();
            killer.set_on_kill(Some(Box::new(move || notify.notify())));
        }
        {
            let notify = kill_cancel.clone();
            killer.set_on_reset(Some(Box::new(move || notify.on_reset())));
        }
        Ok(Box::new(CmdTestCtx {
            conn_id,
            capability,
            status: mysql::ServerStatusAutocommit,
            user: None,
            pm: None,
            current_db: dbname.to_owned(),
            resource_group: "default".to_owned(),
            multi_stmt_mode: OffInt,
            in_multi_stmts: false,
            warnings: Vec::new(),
            charset_client: "utf8mb4".to_owned(),
            charset_connection: "utf8mb4".to_owned(),
            charset_results: "utf8mb4".to_owned(),
            sql_mode: mysql::ModeStrictTransTables.0,
            wait_timeout: wt,
            idle_txn_timeout: idle_txn,
            killer,
            kill_cancel,
            process_info: Arc::new(tidb_sessionctx::session_mgr::ProcessInfoSlot::empty()),
            retrying: false,
            driver: Arc::new(CmdTestDriver {
                priv_handle: Arc::clone(&self.priv_handle),
                last_compression_level: Arc::clone(&self.last_compression_level),
                last_conn_info: Arc::clone(&self.last_conn_info),
                seen_queries: Arc::clone(&self.seen_queries),
                shutdown_count: Arc::clone(&self.shutdown_count),
                flush_priv_count: Arc::clone(&self.flush_priv_count),
                server_slot: Arc::clone(&self.server_slot),
                default_wait_timeout: Arc::clone(&self.default_wait_timeout),
                default_idle_txn_timeout: Arc::clone(&self.default_idle_txn_timeout),
                query_started_notify: Arc::clone(&self.query_started_notify),
                stmt_error_mode: Arc::clone(&self.stmt_error_mode),
                seen_retrying_states: Arc::clone(&self.seen_retrying_states),
                retrying_attempts: Arc::clone(&self.retrying_attempts),
                command_done_calls: Arc::clone(&self.command_done_calls),
            }),
        }))
    }
}

#[async_trait]
impl QueryCtx for CmdTestCtx {
    fn status(&self) -> u16 {
        self.status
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
        self.warnings.clone()
    }
    fn warning_count(&self) -> u16 {
        self.warnings.len() as u16
    }
    fn max_allowed_packet(&self) -> u64 {
        64 * 1024 * 1024
    }
    fn connection_id(&self) -> u64 {
        self.conn_id
    }
    fn session_alias(&self) -> String {
        String::new()
    }
    fn enable_redact_log(&self) -> String {
        "OFF".to_owned()
    }
    fn set_connection_status(&mut self, _status: i32) {}
    fn add_in_packet_bytes(&self, _bytes: u64) {}
    fn add_out_packet_bytes(&self, _bytes: u64) {}
    fn get_character_set_results(&mut self) -> Result<String, Error> {
        Ok(self.charset_results.clone())
    }
    fn get_character_set_client(&mut self) -> Result<String, Error> {
        Ok(self.charset_client.clone())
    }
    fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
        if name == "default_authentication_plugin" {
            return Ok(mysql::AuthNativePassword.to_owned());
        }
        Ok(String::new())
    }
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.driver.priv_handle));
        up.match_identity(user, host, true)
            .ok_or_else(|| errors::new("user not found"))
    }
    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.driver.priv_handle));
        up.get_auth_plugin_for_connection(auth_user, auth_host)
    }
    async fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        let mut up = UserPrivileges::new("", "", Arc::clone(&self.driver.priv_handle));
        let Some((au, ah)) = up.match_identity(&user.username, &user.hostname, true) else {
            return Err(tidb_privilege::ErrAccessDenied.fast_gen_by_args(go_args!(
                user.username.clone(),
                user.hostname.clone(),
                if auth_data.is_empty() { "NO" } else { "YES" }
            )));
        };
        let info = up
            .connection_verification_async(
                user,
                &au,
                &ah,
                auth_data,
                salt,
                None,
                is_unix_socket,
                None,
            )
            .await?;
        up.auth_success(&au, &ah);
        self.pm = Some(Arc::new(up));
        self.user = Some(UserIdentity {
            username: user.username.clone(),
            hostname: user.hostname.clone(),
            current_user: false,
            auth_username: au,
            auth_hostname: ah,
            auth_plugin: user.auth_plugin.clone(),
        });
        if !info.resource_group_name.is_empty() {
            self.resource_group = info.resource_group_name;
        }
        Ok(())
    }
    fn auth_without_verification(&mut self, user: &UserIdentity) -> bool {
        let mut up = UserPrivileges::new("", "", Arc::clone(&self.driver.priv_handle));
        let au = if user.auth_username.is_empty() {
            &user.username
        } else {
            &user.auth_username
        };
        let ah = if user.auth_hostname.is_empty() {
            &user.hostname
        } else {
            &user.auth_hostname
        };
        if !up.get_auth_without_verification(au, ah) {
            return false;
        }
        self.pm = Some(Arc::new(up));
        self.user = Some(user.clone());
        true
    }
    fn set_port(&mut self, _port: &str) {}
    fn set_compression_level(&mut self, level: i32) {
        self.driver
            .last_compression_level
            .store(level, Ordering::SeqCst);
    }
    fn set_compression_algorithm(&mut self, _alg: isize) {}
    fn has_connection_admin_priv(&self) -> bool {
        false
    }
    fn set_client_capability(&mut self, capability: u32) {
        self.capability = capability;
    }
    fn set_collation(&mut self, _co_id: i32) -> Result<(), Error> {
        Ok(())
    }
    fn set_session_manager(&mut self, _sm: Option<Arc<dyn SessionManager>>) {}
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        self.process_info.load_full()
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn kill_cancel(&self) -> KillCancel {
        self.kill_cancel.clone()
    }
    fn process_info_slot(&self) -> Arc<tidb_sessionctx::session_mgr::ProcessInfoSlot> {
        Arc::clone(&self.process_info)
    }
    fn set_process_info(&mut self, sql: &str, t: SystemTime, command: u8, max_execution_time: u64) {
        let user = self
            .user
            .as_ref()
            .map(|u| u.username.clone())
            .unwrap_or_default();
        let host = self
            .user
            .as_ref()
            .map(|u| u.hostname.clone())
            .unwrap_or_default();
        self.process_info.store(Some(Arc::new(ProcessInfo {
            id: self.conn_id,
            user,
            host,
            db: self.current_db.clone(),
            command,
            time: t,
            state: self.status,
            info: sql.to_owned(),
            max_execution_time,
            ..ProcessInfo::default()
        })));
    }
    fn on_stmt_error_for_next_action(
        &mut self,
        point: StmtErrorHandlePoint,
        err: Error,
    ) -> (StmtErrorAction, Result<(), Error>) {
        if point != StmtErrorHandlePoint::StmtErrAfterQuery {
            return error_action(err);
        }
        match *self.driver.stmt_error_mode.lock() {
            StmtErrorTestMode::None => error_action(err),
            StmtErrorTestMode::RetryOnce
            | StmtErrorTestMode::AlwaysRetry
            | StmtErrorTestMode::RetryNonRetryableResultSet => retry_ready(),
            StmtErrorTestMode::ReplaceErr => (
                StmtErrorAction::StmtActionError,
                Err(tidb_kv::error::ErrWriteConflict.clone()),
            ),
        }
    }
    fn command_done(&mut self, _total: Duration) {
        self.driver
            .command_done_calls
            .fetch_add(1, Ordering::SeqCst);
    }
    fn set_retrying(&mut self, retrying: bool) {
        self.retrying = retrying;
    }
    fn is_retrying(&self) -> bool {
        self.retrying
    }
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }
    fn resource_group_name(&self) -> String {
        self.resource_group.clone()
    }
    fn client_capability(&self) -> u32 {
        self.capability
    }
    fn in_txn(&self) -> bool {
        (self.status & mysql::ServerStatusInTrans) > 0
    }
    fn idle_transaction_timeout(&self) -> i64 {
        self.idle_txn_timeout
    }
    fn get_system_var(&self, name: &str) -> (String, bool) {
        if name == "wait_timeout" {
            return (self.wait_timeout.clone(), true);
        }
        (String::new(), false)
    }
    fn multi_statement_mode(&self) -> i64 {
        self.multi_stmt_mode
    }
    fn set_in_multi_stmts(&mut self, in_multi: bool) {
        self.in_multi_stmts = in_multi;
    }
    fn append_warnings(&mut self, warns: &[SQLWarn]) {
        self.warnings.extend(warns.iter().cloned());
    }
    fn set_connection_info(&mut self, info: ConnectionInfo) {
        *self.driver.last_conn_info.lock() = Some(info);
    }
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        self.parse_bytes(sql.as_bytes())
    }
    fn parse_bytes(&mut self, sql: &[u8]) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let client_cs = match tidb_parser::normalize_charset_name(&self.charset_client) {
            "" => tidb_parser::gocharset::CharsetUTF8MB4,
            cs => cs,
        };
        let conn_cs = match tidb_parser::normalize_charset_name(&self.charset_connection) {
            "" => tidb_parser::gocharset::CharsetUTF8MB4,
            cs => cs,
        };
        let opts = tidb_parser::ParseOptions {
            sql_mode: mysql::SQLMode(self.sql_mode),
            charset_client: client_cs,
            charset_connection: conn_cs,
            ..tidb_parser::ParseOptions::default()
        };
        let client_enc = tidb_parser::resolve_parse_encoding(opts.charset_client);
        let out = tidb_parser::parse_bytes(sql, &opts)
            .map_err(|e| tidb_parser::format_parse_error_bytes(sql, &e))?;
        let warns = out
            .warnings
            .iter()
            .map(|d| SQLWarn {
                level: tidb_base::contextutil::WarnLevelWarning.into(),
                err: if d.code != 0 {
                    d.class.synthesize(d.code, d.msg.clone())
                } else {
                    errors::new(d.msg.clone())
                },
            })
            .collect();
        let meta: Vec<(Vec<u8>, String)> = (0..out.stmts.len())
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
            .zip(meta)
            .map(|(node, (orig_bytes, raw_sql))| QueryStmt {
                node: Box::new(node),
                raw_sql,
                orig_bytes,
                client_enc,
            })
            .collect();
        Ok((stmts, warns))
    }
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        self.warnings.clear();
        self.set_process_info(&stmt.raw_sql, SystemTime::now(), mysql::ComQuery, 0);
        self.driver.seen_queries.lock().push(stmt.raw_sql.clone());
        self.driver.seen_retrying_states.lock().push(self.retrying);

        match &*stmt.node {
            tidb_parser::ast::Stmt::Use(u) => {
                if u.db_name == "forbidden_db" {
                    return Err(terror::ClassOptimizer
                        .new_std(errno::ErrDBaccessDenied)
                        .fast_gen_by_args(go_args!("user", "%", u.db_name.clone())));
                }
                self.current_db = u.db_name.clone();
                Ok(None)
            }
            tidb_parser::ast::Stmt::Begin(_) => {
                self.status |= mysql::ServerStatusInTrans;
                Ok(None)
            }
            tidb_parser::ast::Stmt::Commit(_) | tidb_parser::ast::Stmt::Rollback(_) => {
                self.status &= !mysql::ServerStatusInTrans;
                Ok(None)
            }
            tidb_parser::ast::Stmt::Set(_) => {
                let low = stmt.raw_sql.to_ascii_lowercase();
                if low.contains("tidb_multi_statement_mode = 'off'") {
                    self.multi_stmt_mode = OffInt;
                } else if low.contains("tidb_multi_statement_mode = 'warn'") {
                    self.multi_stmt_mode = WarnInt;
                } else if low.contains("tidb_multi_statement_mode = 'on'") {
                    self.multi_stmt_mode = OnInt;
                } else if low.contains("character_set_client = 'gbk'") {
                    self.charset_client = "gbk".to_owned();
                } else if low.contains("character_set_connection = 'gbk'") {
                    self.charset_connection = "gbk".to_owned();
                } else if low.contains("character_set_results = 'gbk'") {
                    self.charset_results = "gbk".to_owned();
                } else if low.contains("character_set_results = 'binary'") {
                    self.charset_results = "binary".to_owned();
                } else if low.contains("sql_mode = ''") {
                    self.sql_mode = 0;
                } else if low.contains("wait_timeout = 0") {
                    self.wait_timeout = "0".to_owned();
                } else if low.contains("wait_timeout = 1") {
                    self.wait_timeout = "1".to_owned();
                } else if low.contains("tidb_idle_transaction_timeout = 1") {
                    self.idle_txn_timeout = 1;
                }
                Ok(None)
            }
            tidb_parser::ast::Stmt::Show(_) => {
                let low = stmt.raw_sql.to_ascii_lowercase();
                if low.contains("session status like 'uptime'") {
                    let all = get_status_vars(None)?;
                    let mut rows = Vec::new();
                    if let Some(sv) = all.get("Uptime")
                        && (sv.scope.0 & ScopeSession.0) != 0
                    {
                        rows.push(vec!["Uptime".to_owned(), sv.value.to_string()]);
                    }
                    return Ok(Some(Box::new(SingleStringRs::new(
                        &["Variable_name", "Value"],
                        rows,
                    ))));
                }
                Ok(None)
            }
            tidb_parser::ast::Stmt::Select(sel) => {
                let sql = stmt.raw_sql.as_str();
                if sql.contains("SLEEP") {
                    self.driver.query_started_notify.notify_waiters();
                    tokio::select! {
                        _ = self.kill_cancel.cancelled() => {
                            self.killer.handle_signal()?;
                        }
                        _ = tokio::time::sleep(Duration::from_secs(10)) => {}
                    }
                    self.killer.handle_signal()?;
                    return Ok(Some(Box::new(SingleStringRs::new(
                        &["sleep"],
                        vec![vec!["0".to_owned()]],
                    ))));
                }
                if sql.contains("RETRY_TEST") {
                    let attempt = self.driver.retrying_attempts.fetch_add(1, Ordering::SeqCst);
                    let mode = *self.driver.stmt_error_mode.lock();
                    match mode {
                        StmtErrorTestMode::RetryOnce if !self.retrying && attempt == 0 => {
                            return Err(tidb_kv::error::ErrWriteConflict.clone());
                        }
                        StmtErrorTestMode::RetryOnce => {
                            return Ok(Some(Box::new(SingleStringRs::new(
                                &["v"],
                                vec![vec!["retried".to_owned()]],
                            ))));
                        }
                        StmtErrorTestMode::AlwaysRetry => {
                            return Err(terror::ClassOptimizer.synthesize(
                                errno::ErrUnknown,
                                if self.retrying {
                                    "retry_still_failed"
                                } else {
                                    "initial_fail"
                                },
                            ));
                        }
                        StmtErrorTestMode::ReplaceErr => {
                            return Err(terror::ClassOptimizer
                                .synthesize(errno::ErrUnknown, "original_err"));
                        }
                        StmtErrorTestMode::RetryNonRetryableResultSet => {
                            return Ok(Some(Box::new(PartialFailRs::new())));
                        }
                        StmtErrorTestMode::None => {}
                    }
                }
                if sql.contains("FAIL_SECOND") {
                    return Err(terror::ClassOptimizer.synthesize(errno::ErrUnknown, "boom"));
                }
                if sql.contains("DATABASE()") {
                    return Ok(Some(Box::new(SingleStringRs::new(
                        &["DATABASE()"],
                        vec![vec![self.current_db.clone()]],
                    ))));
                }
                if let Some(f0) = sel.fields.fields.first()
                    && let Some(tidb_parser::ast::Expr::Value(v)) = f0.expr.as_ref()
                {
                    match &v.datum {
                        tidb_parser::ast::Datum::Str(s) => {
                            return Ok(Some(Box::new(SingleStringRs::new(
                                &["val"],
                                vec![vec![s.clone()]],
                            ))));
                        }
                        tidb_parser::ast::Datum::RawBytes(b) => {
                            return Ok(Some(Box::new(SingleStringRs::new_raw(
                                &["val"],
                                vec![vec![b.clone()]],
                            ))));
                        }
                        _ => {}
                    }
                }
                if let Some(start) = sql.find('\'')
                    && let Some(end) = sql[start + 1..].find('\'')
                {
                    let lit = sql[start + 1..start + 1 + end].to_owned();
                    return Ok(Some(Box::new(SingleStringRs::new(
                        &["val"],
                        vec![vec![lit]],
                    ))));
                }
                Ok(Some(Box::new(SingleStringRs::new(
                    &["v"],
                    vec![vec![sql.to_owned()]],
                ))))
            }
            tidb_parser::ast::Stmt::Unported(node) => {
                if node.kind == "ShutdownStmt#0" {
                    if let Some(pm) = self.pm.as_ref()
                        && !pm.request_verification(&[], "", "", "", ShutdownPriv)
                    {
                        return Err(tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                            .gen_with_stack_by_args(go_args!("SHUTDOWN")));
                    }
                    self.driver.shutdown_count.fetch_add(1, Ordering::SeqCst);
                    if let Some(srv) = self.driver.server_slot.read().as_ref() {
                        srv.trigger_local_shutdown();
                    }
                    return Ok(None);
                }
                if node.kind == "FlushStmt#0" {
                    if let Some(pm) = self.pm.as_ref()
                        && !pm.request_verification(&[], "", "", "", ReloadPriv)
                    {
                        return Err(tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                            .gen_with_stack_by_args(go_args!("RELOAD")));
                    }
                    self.driver.flush_priv_count.fetch_add(1, Ordering::SeqCst);
                    return Ok(None);
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

fn make_user(name: &str, pwd: &str, privs: PrivilegeType, rg: &str) -> UserRecord {
    let mut u = UserRecord::new("%", name, privs)
        .with_auth_plugin(mysql::AuthNativePassword)
        .with_auth_string(if pwd.is_empty() {
            String::new()
        } else {
            encode_native_password(pwd)
        });
    u.resource_group = rg.to_owned();
    u
}

fn build_privilege(users: Vec<UserRecord>) -> MySQLPrivilege {
    let mut mp = MySQLPrivilege::new();
    for u in users {
        mp.add_user(u);
    }
    mp
}

fn start_conn(
    server: Arc<Server>,
    conn_id: u64,
    cap: u32,
    user: &str,
    db: &str,
    salt: [u8; 20],
    ctx: Box<dyn QueryCtx>,
) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
    let (server_io, client_io) = tokio::io::duplex(64 * 1024);
    let mut cc = ClientConn::with_server(
        conn_id,
        server,
        BufferedReadConn::new_with_addr(server_io, "127.0.0.1:41000"),
    );
    cc.set_capability(cap);
    cc.set_user(user);
    cc.set_dbname(db);
    cc.set_salt(salt);
    cc.set_ctx(Some(ctx));
    cc.sync_session_manager_registration();
    let handle = tokio::spawn(async move {
        cc.run().await;
    });
    (client_io, handle)
}

async fn open_authed_ctx(
    driver: &Arc<CmdTestDriver>,
    conn_id: u64,
    cap: u32,
    user: &str,
    pwd: &str,
    salt: &[u8; 20],
    db: &str,
) -> Box<dyn QueryCtx> {
    let mut ctx = driver
        .open_ctx(conn_id, cap, mysql::DefaultCollationID as u8, db, None)
        .await
        .unwrap();
    let uid = UserIdentity {
        username: user.to_owned(),
        hostname: "127.0.0.1".to_owned(),
        auth_plugin: mysql::AuthNativePassword.to_owned(),
        ..UserIdentity::default()
    };
    let auth = if pwd.is_empty() {
        Vec::new()
    } else {
        scramble_native_password(salt, pwd).to_vec()
    };
    ctx.auth(&uid, &auth, salt, false).await.unwrap();
    ctx.set_process_info("", SystemTime::now(), mysql::ComSleep, 0);
    ctx
}

// Serializes all tests in this binary: every test runs `ClientConn::run()`, which mutates
// process-global connection/disconnection/multi-query metrics (`disconnection_total`,
// `multi_query_sample_count`, `connections_for_group`) and/or `instance.max_connections`.
// Any new test in this binary must acquire this lock (#588, #634).
static GLOBAL_METRICS_AND_CONFIG_MUTEX: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// ---------------------------------------------------------------------------
// 1. Multi-statement OFF / WARN / ON + COM_SET_OPTION + trailing NUL + SERVER_MORE_RESULTS_EXISTS
// ---------------------------------------------------------------------------

#[tokio::test]
async fn multi_statement_modes_and_com_set_option_and_trailing_nul() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![make_user("root", "", SelectPriv, "default")]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let salt = [b's'; 20];
    // Start WITHOUT ClientMultiStatements.
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let ctx = open_authed_ctx(&driver, 1, cap, "root", "", &salt, "test").await;
    let (mut cli, task) = start_conn(server, 1, cap, "root", "test", salt, ctx);

    // Trailing NUL byte in COM_QUERY (Go #1989) + empty/comment query -> OK.
    send_pkt(&mut cli, 0, b"\x03/* empty */\0").await;
    let (_, ok) = recv_pkt(&mut cli).await;
    let (status, warns) = parse_ok_status_and_warnings(&ok);
    assert_eq!(status & mysql::ServerMoreResultsExists, 0);
    assert_eq!(warns, 0);

    // Mode OFF (default) without CLIENT_MULTI_STATEMENTS -> 8130.
    send_pkt(&mut cli, 0, b"\x03SELECT 'a'; SELECT 'b'").await;
    let (_, err_pkt) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_pkt), errno::ErrMultiStatementDisabled);

    // Switch to WARN -> runs both statements; first has SERVER_MORE_RESULTS_EXISTS; last has warning_count = 1.
    send_pkt(&mut cli, 0, b"\x03SET tidb_multi_statement_mode = 'WARN'").await;
    let (_, ok) = recv_pkt(&mut cli).await;
    assert_eq!(ok[0], mysql::OKHeader);

    let multi_before = tidb_metrics::multi_query_sample_count();
    send_pkt(&mut cli, 0, b"\x03SELECT 'a'; SELECT 'b'").await;
    // Statement 1: col_cnt(1), col_def, row('a'), EOF-as-OK with SERVER_MORE_RESULTS_EXISTS
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, row1) = recv_pkt(&mut cli).await;
    assert_eq!(row1, b"\x01a");
    let (_, eof1) = recv_pkt(&mut cli).await;
    assert_eq!(eof1[0], mysql::EOFHeader);
    let st1 = u16::from_le_bytes([eof1[3], eof1[4]]);
    assert_ne!(st1 & mysql::ServerMoreResultsExists, 0);
    // Statement 2: col_cnt(1), col_def, row('b'), EOF-as-OK without MORE_RESULTS and warnings = 1
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, row2) = recv_pkt(&mut cli).await;
    assert_eq!(row2, b"\x01b");
    let (_, eof2) = recv_pkt(&mut cli).await;
    assert_eq!(eof2[0], mysql::EOFHeader);
    let st2 = u16::from_le_bytes([eof2[3], eof2[4]]);
    let w2 = u16::from_le_bytes([eof2[5], eof2[6]]);
    assert_eq!(st2 & mysql::ServerMoreResultsExists, 0);
    assert_eq!(
        w2, 1,
        "WARN mode must attach 8130 warning to final statement"
    );
    assert_eq!(tidb_metrics::multi_query_sample_count(), multi_before + 1);

    // Switch to ON -> runs both with 0 warnings.
    send_pkt(&mut cli, 0, b"\x03SET tidb_multi_statement_mode = 'ON'").await;
    let (_, ok) = recv_pkt(&mut cli).await;
    assert_eq!(ok[0], mysql::OKHeader);
    send_pkt(&mut cli, 0, b"\x03SELECT 'x'; SELECT 'y'").await;
    for _ in 0..7 {
        let _ = recv_pkt(&mut cli).await;
    }
    let (_, eof_last) = recv_pkt(&mut cli).await;
    let w_on = u16::from_le_bytes([eof_last[5], eof_last[6]]);
    assert_eq!(w_on, 0);

    // Switch back to OFF, then use COM_SET_OPTION(0) to enable CLIENT_MULTI_STATEMENTS dynamically!
    send_pkt(&mut cli, 0, b"\x03SET tidb_multi_statement_mode = 'OFF'").await;
    let _ = recv_pkt(&mut cli).await;
    send_pkt(&mut cli, 0, &[mysql::ComSetOption, 0, 0]).await;
    let (_, eof_opt) = recv_pkt(&mut cli).await;
    assert_eq!(eof_opt[0], mysql::EOFHeader);

    // Now multi-stmt succeeds even with mode=OFF; and mid-batch error aborts remaining statements!
    send_pkt(
        &mut cli,
        0,
        b"\x03SELECT 'ok1'; SELECT 'FAIL_SECOND'; SELECT 'never_runs'",
    )
    .await;
    // First result set succeeds:
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, r1) = recv_pkt(&mut cli).await;
    assert_eq!(r1, b"\x03ok1");
    let _ = recv_pkt(&mut cli).await;
    // Second fails -> ERR packet; third never runs.
    let (_, err2) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err2), errno::ErrUnknown);
    assert!(
        !driver
            .seen_queries
            .lock()
            .iter()
            .any(|q| q.contains("never_runs")),
        "third statement must not run after second failed"
    );

    // COM_SET_OPTION(1) disables CLIENT_MULTI_STATEMENTS -> 8130 again.
    send_pkt(&mut cli, 0, &[mysql::ComSetOption, 1, 0]).await;
    let (_, eof_opt2) = recv_pkt(&mut cli).await;
    assert_eq!(eof_opt2[0], mysql::EOFHeader);
    send_pkt(&mut cli, 0, b"\x03SELECT 'a'; SELECT 'b'").await;
    let (_, err_off) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_off), errno::ErrMultiStatementDisabled);

    // Invalid COM_SET_OPTION (value 2 / truncated) -> ErrMalformPacket (1105).
    send_pkt(&mut cli, 0, &[mysql::ComSetOption, 2, 0]).await;
    let (_, err_bad) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_bad), errno::ErrUnknown);

    // COM_QUIT cleanly ends connection.
    let ok_before = tidb_metrics::disconnection_total(tidb_metrics::Disconnect::Ok);
    send_pkt(&mut cli, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
    assert_eq!(
        tidb_metrics::disconnection_total(tidb_metrics::Disconnect::Ok),
        ok_before + 1
    );
}

// ---------------------------------------------------------------------------
// 2. COM_CHANGE_USER (rollback, ZstdLevel=0, 1040, charset skip) & COM_RESET_CONNECTION
// ---------------------------------------------------------------------------

struct ResetMaxConnectionsGuard;

impl Drop for ResetMaxConnectionsGuard {
    fn drop(&mut self) {
        tidb_base::config::update_global_config(|c| c.instance.max_connections = 0);
    }
}

#[tokio::test]
async fn com_change_user_rollback_1040_zstd0_and_com_reset_connection_preserves_conn_db() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![
        make_user("alice", "pw1", SelectPriv, "rg_a"),
        make_user("bob", "pw2", SelectPriv, "rg_b"),
    ]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let salt = [b'z'; 20];
    let cap = mysql::ClientProtocol41 | mysql::ClientPluginAuth | mysql::ClientDeprecateEOF;
    let ctx = open_authed_ctx(&driver, 2, cap, "alice", "pw1", &salt, "db1").await;
    let (mut cli, task) = start_conn(Arc::clone(&server), 2, cap, "alice", "db1", salt, ctx);

    // Helper to build COM_CHANGE_USER payload.
    let build_change_user = |user: &str, pwd: &str, db: &str, charset: u16, plugin: &str| {
        let mut p = vec![mysql::ComChangeUser];
        p.extend_from_slice(user.as_bytes());
        p.push(0);
        let auth = scramble_native_password(&salt, pwd);
        p.push(auth.len() as u8);
        p.extend_from_slice(&auth);
        p.extend_from_slice(db.as_bytes());
        p.push(0);
        p.extend_from_slice(&charset.to_le_bytes());
        if !plugin.is_empty() {
            p.extend_from_slice(plugin.as_bytes());
            p.push(0);
        }
        p
    };

    // 2a. Failure rollback on wrong password: must return 1045 AND restore alice/db1 session.
    let bad_pwd = build_change_user("bob", "WRONG", "db2", 33, mysql::AuthNativePassword);
    send_pkt(&mut cli, 0, &bad_pwd).await;
    let (_, err_pkt) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_pkt), errno::ErrAccessDenied);

    // Verify original session (db1) is still intact!
    send_pkt(&mut cli, 0, b"\x03SELECT DATABASE()").await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, row) = recv_pkt(&mut cli).await;
    assert_eq!(row, b"\x03db1");
    let _ = recv_pkt(&mut cli).await;

    // 2b. Failure rollback on 1040 max-connections check (while current connection is counted).
    mgr.register_conn(ConnControl::new(999));
    {
        let _reset_max_conn = ResetMaxConnectionsGuard;
        tidb_base::config::update_global_config(|c| c.instance.max_connections = 1);
        let good_bob = build_change_user("bob", "pw2", "db2", 33, mysql::AuthNativePassword);
        send_pkt(&mut cli, 0, &good_bob).await;
        let (_, err_1040) = recv_pkt(&mut cli).await;
        assert_eq!(parse_err_code(&err_1040), errno::ErrConCount);
    }
    mgr.remove_client(999);
    let good_bob = build_change_user("bob", "pw2", "db2", 33, mysql::AuthNativePassword);

    // 2c. Successful COM_CHANGE_USER to bob@db2: sets zstd_level=0, updates ConnectionInfo,
    // migrates resource group counter (rg_a -> rg_b), and skips charset without crashing.
    let rg_a_before = tidb_metrics::connections_for_group("rg_a");
    let rg_b_before = tidb_metrics::connections_for_group("rg_b");
    driver.last_compression_level.store(7, Ordering::SeqCst);
    send_pkt(&mut cli, 0, &good_bob).await;
    let (_, ok) = recv_pkt(&mut cli).await;
    assert_eq!(ok[0], mysql::OKHeader);
    assert_eq!(
        driver.last_compression_level.load(Ordering::SeqCst),
        0,
        "COM_CHANGE_USER must pass ZstdLevel=0"
    );
    assert_eq!(tidb_metrics::connections_for_group("rg_a"), rg_a_before - 1);
    assert_eq!(tidb_metrics::connections_for_group("rg_b"), rg_b_before + 1);
    let ci = driver.last_conn_info.lock().clone().unwrap();
    assert_eq!(ci.user, "bob");
    assert_eq!(ci.db, "db2");

    // 2d. COM_INIT_DB switches conn_db to `select` (reserved keyword with backticks);
    // COM_RESET_CONNECTION preserves that conn_db!
    let mut init_db = vec![mysql::ComInitDB];
    init_db.extend_from_slice(b"select");
    send_pkt(&mut cli, 0, &init_db).await;
    let (_, ok) = recv_pkt(&mut cli).await;
    assert_eq!(ok[0], mysql::OKHeader);

    // Unauthorized COM_INIT_DB returns 1044 and keeps `select`.
    let mut bad_db = vec![mysql::ComInitDB];
    bad_db.extend_from_slice(b"forbidden_db");
    send_pkt(&mut cli, 0, &bad_db).await;
    let (_, err_1044) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_1044), errno::ErrDBaccessDenied);

    // COM_RESET_CONNECTION preserves conn_db == "select" and re-authenticates bob without pwd.
    send_pkt(&mut cli, 0, &[mysql::ComResetConnection]).await;
    let (_, ok_reset) = recv_pkt(&mut cli).await;
    assert_eq!(ok_reset[0], mysql::OKHeader);
    send_pkt(&mut cli, 0, b"\x03SELECT DATABASE()").await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, row) = recv_pkt(&mut cli).await;
    assert_eq!(row, b"\x06select");
    let _ = recv_pkt(&mut cli).await;

    send_pkt(&mut cli, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

// ---------------------------------------------------------------------------
// 3. COM_REFRESH, COM_SHUTDOWN (D03.1-D6(a)), COM_STATISTICS, COM_PING,
//    InputDecoder (gbk) & SHOW SESSION STATUS LIKE 'Uptime' via stat.rs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn com_refresh_shutdown_stats_ping_gbk_input_decoder_and_show_session_uptime() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![
        make_user("reader", "", SelectPriv, "default"),
        make_user(
            "admin",
            "",
            PrivilegeType(SelectPriv.0 | ReloadPriv.0 | ShutdownPriv.0),
            "default",
        ),
    ]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();

    // Generate a real auto-TLS cert so stat.rs reports Ssl_server_not_before / Ssl_server_not_after!
    let tmp_dir =
        std::env::temp_dir().join(format!("tidb-server-part2c-stat-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let (tls_cfg, _) = load_tls_certificates(
        "",
        "",
        "",
        true,
        4096,
        "TLSv1.2",
        tmp_dir.to_str().unwrap(),
        false,
    )
    .unwrap();
    let server = Server::new(Arc::clone(&driver) as Arc<dyn IDriver>, mgr, tls_cfg);
    let start_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 42;
    server.set_start_timestamp(start_ts);
    *driver.server_slot.write() = Some(Arc::clone(&server));

    // Register Server as statusvar provider and verify ScopeGlobal | ScopeSession + TLS dates.
    let stat_arc: Arc<dyn tidb_sessionctx::variable::statusvar::Statistics> =
        Arc::clone(&server) as Arc<dyn tidb_sessionctx::variable::statusvar::Statistics>;
    register_statistics(Arc::clone(&stat_arc));
    assert_eq!(server.get_scope("Uptime"), DefaultStatusVarScopeFlag);
    let stat_map = server.stats(None).unwrap();
    match stat_map.get("Ssl_server_not_before") {
        Some(StatusValue::Str(s)) => {
            assert!(s.ends_with(" UTC"), "unexpected not_before: {s:?}");
        }
        other => panic!("unexpected Ssl_server_not_before: {other:?}"),
    }
    match stat_map.get("Ssl_server_not_after") {
        Some(StatusValue::Str(s)) => {
            assert!(s.ends_with(" UTC"), "unexpected not_after: {s:?}");
        }
        other => panic!("unexpected Ssl_server_not_after: {other:?}"),
    }

    let salt = [b'k'; 20];
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;

    // 3a. Unprivileged `reader`: COM_REFRESH 0x01 -> 1227, COM_REFRESH 0x02 -> OK,
    //     COM_SHUTDOWN -> 1227, COM_STATISTICS, COM_PING, GBK InputDecoder, SHOW SESSION STATUS LIKE 'Uptime'.
    let ctx = open_authed_ctx(&driver, 10, cap, "reader", "", &salt, "test").await;
    let (mut cli, task) = start_conn(Arc::clone(&server), 10, cap, "reader", "test", salt, ctx);

    send_pkt(&mut cli, 0, &[mysql::ComRefresh, 0x01]).await;
    let (_, err_reload) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_reload), errno::ErrSpecificAccessDenied);

    send_pkt(&mut cli, 0, &[mysql::ComRefresh, 0x02]).await;
    let (_, ok_noop) = recv_pkt(&mut cli).await;
    assert_eq!(ok_noop[0], mysql::OKHeader);

    send_pkt(&mut cli, 0, &[mysql::ComShutdown]).await;
    let (_, err_shut) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_shut), errno::ErrSpecificAccessDenied);
    assert_eq!(driver.shutdown_count.load(Ordering::SeqCst), 0);
    assert!(server.is_healthy());

    // COM_STATISTICS
    send_pkt(&mut cli, 0, &[mysql::ComStatistics]).await;
    let (_, stats_pkt) = recv_pkt(&mut cli).await;
    let stats_str = String::from_utf8(stats_pkt).unwrap();
    assert!(
        stats_str.starts_with("Uptime: ")
            && stats_str.contains(
                "  Threads: 0  Questions: 0  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: 0.000"
            ),
        "unexpected COM_STATISTICS: {stats_str:?}"
    );

    // SHOW SESSION STATUS LIKE 'Uptime' via stat.rs
    send_pkt(&mut cli, 0, b"\x03SHOW SESSION STATUS LIKE 'Uptime'").await;
    let _ = recv_pkt(&mut cli).await; // col count
    let _ = recv_pkt(&mut cli).await; // Variable_name
    let _ = recv_pkt(&mut cli).await; // Value
    let (_, row) = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await; // EOF
    assert!(
        row.starts_with(b"\x06Uptime"),
        "expected Uptime row, got {row:?}"
    );
    let val_len = row[7] as usize;
    let uptime_str = std::str::from_utf8(&row[8..8 + val_len]).unwrap();
    let uptime_val: i64 = uptime_str.parse().unwrap();
    assert!(uptime_val >= 42, "expected uptime >= 42, got {uptime_val}");

    // Per-token non-UTF-8 (`gbk`) lexer conversion + ResultEncoder (`gbk` & `binary`):
    // "中文" in GBK is 0xd6 0xd0 0xce 0xc4.
    send_pkt(&mut cli, 0, b"\x03SET character_set_client = 'gbk'").await;
    let _ = recv_pkt(&mut cli).await;
    send_pkt(&mut cli, 0, b"\x03SET character_set_connection = 'gbk'").await;
    let _ = recv_pkt(&mut cli).await;
    send_pkt(&mut cli, 0, b"\x03SET character_set_results = 'gbk'").await;
    let _ = recv_pkt(&mut cli).await;
    let mut gbk_query = vec![mysql::ComQuery];
    gbk_query.extend_from_slice(b"SELECT '\xd6\xd0\xce\xc4'");
    send_pkt(&mut cli, 0, &gbk_query).await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, gbk_row) = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    // ResultEncoder encoded "中文" back to 4 GBK bytes: [len=4, 0xd6, 0xd0, 0xce, 0xc4].
    assert_eq!(gbk_row, b"\x04\xd6\xd0\xce\xc4");
    assert_eq!(
        driver.seen_queries.lock().last().map(String::as_str),
        Some("SELECT '中文'"),
        "per-token GBK parser path must decode GBK query cleanly"
    );

    // Switch character_set_results to 'binary' -> returns raw UTF-8 bytes without transcoding.
    send_pkt(&mut cli, 0, b"\x03SET character_set_results = 'binary'").await;
    let _ = recv_pkt(&mut cli).await;
    send_pkt(&mut cli, 0, &gbk_query).await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, utf8_row) = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    assert_eq!(&utf8_row[1..], "中文".as_bytes());

    // COM_PING while healthy -> OK.
    send_pkt(&mut cli, 0, &[mysql::ComPing]).await;
    let (_, ok_ping) = recv_pkt(&mut cli).await;
    assert_eq!(ok_ping[0], mysql::OKHeader);

    send_pkt(&mut cli, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();

    // 3b. Privileged `admin`: COM_REFRESH 0x01 reloads local privileges; COM_SHUTDOWN triggers
    //     local graceful shutdown (health -> false, COM_PING -> 1053).
    let ctx_admin = open_authed_ctx(&driver, 11, cap, "admin", "", &salt, "test").await;
    let (mut cli_a, task_a) = start_conn(
        Arc::clone(&server),
        11,
        cap,
        "admin",
        "test",
        salt,
        ctx_admin,
    );

    send_pkt(&mut cli_a, 0, &[mysql::ComRefresh, 0x01]).await;
    let (_, ok_flush_1) = recv_pkt(&mut cli_a).await;
    assert_eq!(ok_flush_1[0], mysql::OKHeader);
    let (_, ok_flush_2) = recv_pkt(&mut cli_a).await;
    assert_eq!(ok_flush_2[0], mysql::OKHeader);
    assert_eq!(driver.flush_priv_count.load(Ordering::SeqCst), 1);

    let hook_called = Arc::new(AtomicBool::new(false));
    let hc = Arc::clone(&hook_called);
    server.set_shutdown_hook(Some(Arc::new(move || {
        hc.store(true, Ordering::SeqCst);
    })));
    send_pkt(&mut cli_a, 0, &[mysql::ComShutdown]).await;
    let (_, ok_shut_1) = recv_pkt(&mut cli_a).await;
    assert_eq!(ok_shut_1[0], mysql::OKHeader);
    let (_, ok_shut_2) = recv_pkt(&mut cli_a).await;
    assert_eq!(ok_shut_2[0], mysql::OKHeader);
    assert!(hook_called.load(Ordering::SeqCst));
    assert!(!server.is_healthy());
    assert!(server.is_in_shutdown_mode());
    // Loop exits cleanly now that in_shutdown_mode == true and !in_txn.
    task_a.await.unwrap();

    // On a connection while health == false (and in_txn so shutdown drain doesn't eject it first),
    // COM_PING returns 1053 (ErrServerShutdown).
    server.set_in_shutdown_mode(false);
    let ctx_p = open_authed_ctx(&driver, 12, cap, "reader", "", &salt, "test").await;
    let (mut cli_p, task_p) =
        start_conn(Arc::clone(&server), 12, cap, "reader", "test", salt, ctx_p);
    send_pkt(&mut cli_p, 0, &[mysql::ComPing]).await;
    let (_, err_1053) = recv_pkt(&mut cli_p).await;
    assert_eq!(parse_err_code(&err_1053), errno::ErrServerShutdown);
    send_pkt(&mut cli_p, 0, &[mysql::ComQuit]).await;
    task_p.await.unwrap();

    unregister_statistics(&stat_arc);
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

// ---------------------------------------------------------------------------
// 4. COM_FIELD_LIST via real TiDBDriver / TiDBContext / Session::field_list / InfoSchemaV2
// ---------------------------------------------------------------------------

struct StubGlobalVars;
impl GlobalVarAccessor for StubGlobalVars {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
            .unwrap_or_default())
    }
    fn set_global_sys_var_only(&mut self, _n: &str, _v: &str, _u: bool) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _n: &str, _v: &str, _c: &str) -> Result<(), Error> {
        Ok(())
    }
}

async fn build_field_list_infoschema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    let c_id = ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        state: StatePublic,
        field_type: tidb_types::field_type::new_field_type(mysql::TypeLong),
        default_value: AnyValue::Value(tidb_base::gostd::json::Value::Int(42)),
        ..ColumnInfo::default()
    };
    let c_name = ColumnInfo {
        id: 2,
        name: CIStr::new("name"),
        offset: 1,
        state: StatePublic,
        field_type: tidb_types::field_type::new_field_type(mysql::TypeVarchar),
        default_value: AnyValue::Value(tidb_base::gostd::json::Value::String("anon".to_owned())),
        ..ColumnInfo::default()
    };
    let c_ts = ColumnInfo {
        id: 3,
        name: CIStr::new("created_at"),
        offset: 2,
        state: StatePublic,
        field_type: tidb_types::field_type::new_field_type(mysql::TypeTimestamp),
        default_value: AnyValue::Value(tidb_base::gostd::json::Value::String(
            "CURRENT_TIMESTAMP".to_owned(),
        )),
        ..ColumnInfo::default()
    };
    let tbl = TableInfo {
        id: 100,
        name: CIStr::new("users"),
        state: StatePublic,
        columns: Some(vec![Arc::new(c_id), Arc::new(c_name), Arc::new(c_ts)]),
        ..TableInfo::default()
    };
    let mut db = DBInfo {
        id: 10,
        name: CIStr::new("app"),
        state: StatePublic,
        ..DBInfo::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(tbl)]);

    let mut b = new_builder(None, None, new_data());
    b.init_with_db_infos(vec![db], vec![], vec![], 1)
        .await
        .unwrap();
    Arc::new(b.build(1).await)
}

#[tokio::test]
async fn com_field_list_returns_default_values_and_enforces_1142_privilege() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![
        make_user(
            "allowed",
            "",
            PrivilegeType(SelectPriv.0 | ReloadPriv.0 | ShutdownPriv.0),
            "default",
        ),
        make_user("denied", "", PrivilegeType(0), "default"),
    ]);
    let is = build_field_list_infoschema().await;
    let store = Arc::new(MockTestStore);
    let tidb_shutdown = Arc::new(AtomicBool::new(false));
    let tidb_reload = Arc::new(AtomicUsize::new(0));
    let ts_flag = Arc::clone(&tidb_shutdown);
    let tr_cnt = Arc::clone(&tidb_reload);
    let driver = Arc::new(
        TiDBDriver::new(
            Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
            store,
            Arc::new(|| Box::new(StubGlobalVars)),
        )
        .with_privilege_handle(Arc::new(PrivHandle::new(mp)))
        .with_info_schema(is)
        .with_shutdown_hook(Arc::new(move || {
            ts_flag.store(true, Ordering::SeqCst);
        }))
        .with_reload_privileges_hook(Arc::new(move || {
            tr_cnt.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })),
    );
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let salt = [b'f'; 20];

    // 1. Authorized user -> receives 3 ColumnDefinition41 packets WITH default values + EOF.
    let mut ctx = driver
        .open_tidb_ctx(20, cap, mysql::DefaultCollationID as u8, "app", None)
        .unwrap();
    ctx.session_mut().vars_mut().current_db = "app".to_owned();
    let uid = UserIdentity {
        username: "allowed".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        auth_plugin: mysql::AuthNativePassword.to_owned(),
        ..UserIdentity::default()
    };
    ctx.auth(&uid, &[], &salt, false).await.unwrap();

    let (mut cli, task) = start_conn(
        Arc::clone(&server),
        20,
        cap,
        "allowed",
        "app",
        salt,
        Box::new(ctx),
    );
    send_pkt(&mut cli, 0, b"\x04users\0").await;
    let (_, col1) = recv_pkt(&mut cli).await;
    let (_, col2) = recv_pkt(&mut cli).await;
    let (_, col3) = recv_pkt(&mut cli).await;
    let (_, eof) = recv_pkt(&mut cli).await;
    assert_eq!(eof[0], mysql::EOFHeader);
    // Tail of ColumnDefinition41 with DumpWithDefault:
    // col1 ("id"): default "42" -> lenenc [2, b'4', b'2']
    assert!(
        col1.ends_with(b"\x0242"),
        "col1 missing default '42': {col1:?}"
    );
    // col2 ("name"): default "anon" -> lenenc [4, b'a', b'n', b'o', b'n']
    assert!(
        col2.ends_with(b"\x04anon"),
        "col2 missing default 'anon': {col2:?}"
    );
    // col3 ("created_at"): default "CURRENT_TIMESTAMP" -> NULL marker 0xfb
    assert_eq!(
        col3.last().copied(),
        Some(0xfb),
        "CURRENT_TIMESTAMP must encode as 0xfb: {col3:?}"
    );
    // Also verify real TiDBContext handles COM_REFRESH 0x01 and COM_SHUTDOWN hooks & privileges!
    send_pkt(&mut cli, 0, &[mysql::ComRefresh, 0x01]).await;
    let (_, ok_f1) = recv_pkt(&mut cli).await;
    let (_, ok_f2) = recv_pkt(&mut cli).await;
    assert_eq!(ok_f1[0], mysql::OKHeader);
    assert_eq!(ok_f2[0], mysql::OKHeader);
    assert_eq!(tidb_reload.load(Ordering::SeqCst), 1);

    send_pkt(&mut cli, 0, &[mysql::ComShutdown]).await;
    let (_, ok_s1) = recv_pkt(&mut cli).await;
    let (_, ok_s2) = recv_pkt(&mut cli).await;
    assert_eq!(ok_s1[0], mysql::OKHeader);
    assert_eq!(ok_s2[0], mysql::OKHeader);
    assert!(tidb_shutdown.load(Ordering::SeqCst));

    send_pkt(&mut cli, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();

    // 2. Denied user -> receives 1142 ErrTableaccessDenied on COM_FIELD_LIST and 1227 on COM_SHUTDOWN/COM_REFRESH 0x01.
    let mut ctx_d = driver
        .open_tidb_ctx(21, cap, mysql::DefaultCollationID as u8, "app", None)
        .unwrap();
    ctx_d.session_mut().vars_mut().current_db = "app".to_owned();
    let uid_d = UserIdentity {
        username: "denied".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        auth_plugin: mysql::AuthNativePassword.to_owned(),
        ..UserIdentity::default()
    };
    ctx_d.auth(&uid_d, &[], &salt, false).await.unwrap();

    let (mut cli_d, task_d) = start_conn(
        Arc::clone(&server),
        21,
        cap,
        "denied",
        "app",
        salt,
        Box::new(ctx_d),
    );
    send_pkt(&mut cli_d, 0, b"\x04users\0").await;
    let (_, err_1142) = recv_pkt(&mut cli_d).await;
    assert_eq!(parse_err_code(&err_1142), errno::ErrTableaccessDenied);
    send_pkt(&mut cli_d, 0, &[mysql::ComShutdown]).await;
    let (_, err_1227_shut) = recv_pkt(&mut cli_d).await;
    assert_eq!(
        parse_err_code(&err_1227_shut),
        errno::ErrSpecificAccessDenied
    );
    send_pkt(&mut cli_d, 0, &[mysql::ComRefresh, 0x01]).await;
    let (_, err_1227_flush) = recv_pkt(&mut cli_d).await;
    assert_eq!(
        parse_err_code(&err_1227_flush),
        errno::ErrSpecificAccessDenied
    );
    send_pkt(&mut cli_d, 0, &[mysql::ComQuit]).await;
    task_d.await.unwrap();
}

// ---------------------------------------------------------------------------
// 5. wait_timeout (1s vs 0 = infinite), tidb_idle_transaction_timeout,
//    shutdown drain (!in_txn vs in_txn), and should_install_connection_alive_during_execute
// ---------------------------------------------------------------------------

#[tokio::test]
async fn wait_timeout_zero_infinite_and_idle_txn_timeout_and_shutdown_drain() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![make_user("root", "", SelectPriv, "default")]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let salt = [b'w'; 20];

    // 5a. wait_timeout = 0 means infinite (does not disconnect while idle).
    *driver.default_wait_timeout.write() = "0".to_owned();
    let ctx0 = open_authed_ctx(&driver, 30, cap, "root", "", &salt, "test").await;
    let (mut cli0, task0) = start_conn(Arc::clone(&server), 30, cap, "root", "test", salt, ctx0);
    tokio::time::sleep(Duration::from_millis(120)).await;
    send_pkt(&mut cli0, 0, &[mysql::ComPing]).await;
    let (_, ok0) = recv_pkt(&mut cli0).await;
    assert_eq!(ok0[0], mysql::OKHeader);
    send_pkt(&mut cli0, 0, &[mysql::ComQuit]).await;
    task0.await.unwrap();

    // 5b. tidb_idle_transaction_timeout = 1 overrides wait_timeout = 28800 while in_txn.
    *driver.default_wait_timeout.write() = "28800".to_owned();
    driver.default_idle_txn_timeout.store(1, Ordering::SeqCst);
    let ctx_txn = open_authed_ctx(&driver, 31, cap, "root", "", &salt, "test").await;
    let (mut cli_txn, task_txn) =
        start_conn(Arc::clone(&server), 31, cap, "root", "test", salt, ctx_txn);
    send_pkt(&mut cli_txn, 0, b"\x03BEGIN").await;
    let (_, ok_begin) = recv_pkt(&mut cli_txn).await;
    assert_eq!(ok_begin[0], mysql::OKHeader);
    // Connection should disconnect after ~1s due to tidb_idle_transaction_timeout.
    tokio::time::timeout(Duration::from_secs(3), task_txn)
        .await
        .expect("idle in-txn connection must time out within 3s")
        .unwrap();

    // 5c. in_shutdown_mode == true allows continuing an open txn, then exits after COMMIT.
    driver.default_idle_txn_timeout.store(0, Ordering::SeqCst);
    let ctx_s = open_authed_ctx(&driver, 32, cap, "root", "", &salt, "test").await;
    let (mut cli_s, task_s) = start_conn(Arc::clone(&server), 32, cap, "root", "test", salt, ctx_s);
    send_pkt(&mut cli_s, 0, b"\x03BEGIN").await;
    let _ = recv_pkt(&mut cli_s).await;
    server.set_in_shutdown_mode(true);
    // Still inside txn -> SELECT succeeds.
    send_pkt(&mut cli_s, 0, b"\x03SELECT 'in_txn'").await;
    let _ = recv_pkt(&mut cli_s).await;
    let _ = recv_pkt(&mut cli_s).await;
    let (_, row) = recv_pkt(&mut cli_s).await;
    assert_eq!(row, b"\x06in_txn");
    let _ = recv_pkt(&mut cli_s).await;
    // COMMIT clears in_txn -> loop exits cleanly on next iteration.
    send_pkt(&mut cli_s, 0, b"\x03COMMIT").await;
    let (_, ok_commit) = recv_pkt(&mut cli_s).await;
    assert_eq!(ok_commit[0], mysql::OKHeader);
    tokio::time::timeout(Duration::from_secs(2), task_s)
        .await
        .expect("connection must exit after COMMIT during shutdown drain")
        .unwrap();

    // 5d. should_install_connection_alive_during_execute unit check.
    let mut vars = SessionVars::new(Box::new(StubGlobalVars));
    let sel = tidb_parser::parse("SELECT 1", &tidb_parser::ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let ins = tidb_parser::parse(
        "INSERT INTO t VALUES (1)",
        &tidb_parser::ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .pop()
    .unwrap();
    let upd = tidb_parser::parse("UPDATE t SET a = 1", &tidb_parser::ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let del = tidb_parser::parse(
        "DELETE FROM t WHERE a = 1",
        &tidb_parser::ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .pop()
    .unwrap();
    assert!(!should_install_connection_alive_during_execute(&sel, &vars));
    assert!(should_install_connection_alive_during_execute(&ins, &vars));
    assert!(should_install_connection_alive_during_execute(&upd, &vars));
    assert!(should_install_connection_alive_during_execute(&del, &vars));
    vars.set_in_txn(true);
    assert!(!should_install_connection_alive_during_execute(&ins, &vars));
}

// ---------------------------------------------------------------------------
// 6. Issue #582: Raw command bytes pass through to per-token charset lexing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn raw_bytes_dispatch_per_token_charset_conversion_matches_go() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![make_user("root", "", SelectPriv, "default")]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let salt = [b'u'; 20];
    let ctx = open_authed_ctx(&driver, 40, cap, "root", "", &salt, "test").await;
    let (mut cli, task) = start_conn(server, 40, cap, "root", "test", salt, ctx);

    // 1. Under utf8mb4: raw non-UTF-8 bytes in string literals pass through untouched without
    //    upfront 1105 whole-payload rejection; COM_INIT_DB & COM_FIELD_LIST also pass through.
    let mut raw_utf8_query = vec![mysql::ComQuery];
    raw_utf8_query.extend_from_slice(b"SELECT '\xff\xfe'");
    send_pkt(&mut cli, 0, &raw_utf8_query).await;
    let _ = recv_pkt(&mut cli).await; // col count
    let _ = recv_pkt(&mut cli).await; // col def
    let (_, raw_row) = recv_pkt(&mut cli).await; // text row: [len=2, 0xff, 0xfe]
    let _ = recv_pkt(&mut cli).await; // ok/eof
    assert_eq!(
        raw_row, b"\x02\xff\xfe",
        "utf8mb4 string literal must preserve raw bytes"
    );

    let mut raw_init_db = vec![mysql::ComInitDB];
    raw_init_db.extend_from_slice(b"db_\xff\xfe");
    send_pkt(&mut cli, 0, &raw_init_db).await;
    let (_, ok_db) = recv_pkt(&mut cli).await;
    assert_eq!(
        ok_db[0],
        mysql::OKHeader,
        "COM_INIT_DB with non-UTF-8 bytes must reach parser (warning only, not upfront 1105)"
    );

    let mut raw_fl = vec![mysql::ComFieldList];
    raw_fl.extend_from_slice(b"tbl_\xe9\x80\0");
    send_pkt(&mut cli, 0, &raw_fl).await;
    let (_, err_fl) = recv_pkt(&mut cli).await;
    // Table does not exist -> 1146 with per-byte U+FFFD replacement (not upfront 1105 / 1300).
    assert_eq!(parse_err_code(&err_fl), errno::ErrNoSuchTable);
    assert!(
        String::from_utf8_lossy(&err_fl).contains("tbl_\u{FFFD}\u{FFFD}"),
        "COM_FIELD_LIST must apply per-byte U+FFFD replacement, got: {:?}",
        String::from_utf8_lossy(&err_fl)
    );

    // 2. Under gbk (client=gbk, connection=gbk, strict mode):
    //    - Valid GBK including trail byte 0x5c (`\x81\` = '乗') decodes cleanly.
    //    - Invalid GBK in string literals fails with 1300 in strict mode.
    //    - Syntax error before invalid GBK returns 1064 (lazy t.invalid ordering).
    //    - Non-strict mode turns invalid GBK string literal into warning 1300 + '?' replacement.
    //    - COM_INIT_DB & COM_FIELD_LIST never fail with 1300.
    send_pkt(&mut cli, 0, b"\x03SET character_set_client = 'gbk'").await;
    let (_, ok) = recv_pkt(&mut cli).await;
    assert_eq!(ok[0], mysql::OKHeader);
    send_pkt(&mut cli, 0, b"\x03SET character_set_connection = 'gbk'").await;
    let (_, ok) = recv_pkt(&mut cli).await;
    assert_eq!(ok[0], mysql::OKHeader);

    let mut valid_gbk = vec![mysql::ComQuery];
    valid_gbk.extend_from_slice(b"SELECT '\xd6\xd0\xce\xc4'");
    send_pkt(&mut cli, 0, &valid_gbk).await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, row) = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    assert_eq!(&row[1..], "中文".as_bytes());

    let mut gbk_trail_backslash = vec![mysql::ComQuery];
    gbk_trail_backslash.extend_from_slice(b"SELECT '\x81\\'");
    send_pkt(&mut cli, 0, &gbk_trail_backslash).await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, trail_row) = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    assert_eq!(&trail_row[1..], "乗".as_bytes());

    let seen_before = driver.seen_queries.lock().len();
    for bad_bytes in [
        b"SELECT '\xff\xfe'".as_slice(),
        b"SELECT '\x81\x00'".as_slice(),
        b"SELECT '\xd6'".as_slice(),
    ] {
        let mut pkt = vec![mysql::ComQuery];
        pkt.extend_from_slice(bad_bytes);
        send_pkt(&mut cli, 0, &pkt).await;
        let (_, err_gbk) = recv_pkt(&mut cli).await;
        assert_eq!(
            parse_err_code(&err_gbk),
            mysql::ErrInvalidCharacterString,
            "strict GBK {bad_bytes:?} must return 1300"
        );
    }
    assert_eq!(driver.seen_queries.lock().len(), seen_before);

    // Syntax error before invalid GBK -> 1064 (lazy t.invalid ordering).
    let mut syntax_before_bad_gbk = vec![mysql::ComQuery];
    syntax_before_bad_gbk.extend_from_slice(b"SELECT FROM '\x80a'");
    send_pkt(&mut cli, 0, &syntax_before_bad_gbk).await;
    let (_, err_syntax) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_syntax), errno::ErrParse);

    // COM_INIT_DB under GBK with invalid byte -> convert2_system warns 1300, never errors 1300.
    let mut bad_gbk_init_db = vec![mysql::ComInitDB];
    bad_gbk_init_db.extend_from_slice(b"db_\xff");
    send_pkt(&mut cli, 0, &bad_gbk_init_db).await;
    let (_, ok_gbk_db) = recv_pkt(&mut cli).await;
    assert_eq!(ok_gbk_db[0], mysql::OKHeader);

    // COM_FIELD_LIST under GBK with invalid byte -> no 1300, looks up with U+FFFD -> 1146.
    let mut bad_gbk_fl = vec![mysql::ComFieldList];
    bad_gbk_fl.extend_from_slice(b"tbl_\xff\0");
    send_pkt(&mut cli, 0, &bad_gbk_fl).await;
    let (_, err_gbk_fl) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_gbk_fl), errno::ErrNoSuchTable);

    // Non-strict mode under GBK -> invalid GBK succeeds with '?' replacement and warning 1300.
    send_pkt(&mut cli, 0, b"\x03SET sql_mode = ''").await;
    let (_, ok_ns) = recv_pkt(&mut cli).await;
    assert_eq!(ok_ns[0], mysql::OKHeader);

    let mut bad_gbk_ns = vec![mysql::ComQuery];
    bad_gbk_ns.extend_from_slice(b"SELECT '\xff\xfe'");
    send_pkt(&mut cli, 0, &bad_gbk_ns).await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, ns_row) = recv_pkt(&mut cli).await;
    let (_, ns_ok) = recv_pkt(&mut cli).await;
    // GBK `Peek` consumes the 2-byte high-bit sequence `[0xff, 0xfe]` as one replacement `?`.
    assert_eq!(&ns_row[1..], b"?");
    // Warning count in OK/EOF packet is > 0 (warning 1300 attached).
    let warn_count = u16::from_le_bytes([ns_ok[ns_ok.len() - 2], ns_ok[ns_ok.len() - 1]]);
    assert!(warn_count >= 1, "expected 1300 warning, got ok={ns_ok:?}");

    send_pkt(&mut cli, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

// ---------------------------------------------------------------------------
// 7. Review #581 Must-Fix 2: Live ProcessInfo & KILL QUERY / KILL CONNECTION across ctx swaps
// ---------------------------------------------------------------------------

#[tokio::test]
async fn conn_control_resyncs_across_change_user_rollback_and_reset_connection() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![
        make_user("alice", "pw1", SelectPriv, "default"),
        make_user("bob", "pw2", SelectPriv, "default"),
    ]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let salt = [b'k'; 20];
    let cap = mysql::ClientProtocol41 | mysql::ClientPluginAuth | mysql::ClientDeprecateEOF;
    let conn_id = 50u64;
    let ctx = open_authed_ctx(&driver, conn_id, cap, "alice", "pw1", &salt, "db1").await;
    let (mut cli, task) = start_conn(Arc::clone(&server), conn_id, cap, "alice", "db1", salt, ctx);

    // 1. Live ProcessInfo visible immediately via show_process_list / get_process_info.
    let pi0 = mgr
        .get_process_info(conn_id)
        .expect("ProcessInfo must be visible after handshake/registration");
    assert_eq!(pi0.user, "alice");
    assert_eq!(pi0.db, "db1");
    assert!(mgr.show_process_list().contains_key(&conn_id));

    let build_change_user = |user: &str, pwd: &str, db: &str| {
        let mut p = vec![mysql::ComChangeUser];
        p.extend_from_slice(user.as_bytes());
        p.push(0);
        let auth = scramble_native_password(&salt, pwd);
        p.push(auth.len() as u8);
        p.extend_from_slice(&auth);
        p.extend_from_slice(db.as_bytes());
        p.push(0);
        p.extend_from_slice(&45u16.to_le_bytes());
        p.extend_from_slice(mysql::AuthNativePassword.as_bytes());
        p.push(0);
        p
    };

    // 2. Failed COM_CHANGE_USER rolls back and restores alice's ConnControl.
    send_pkt(&mut cli, 0, &build_change_user("bob", "WRONG", "db2")).await;
    let (_, err_1045) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_1045), errno::ErrAccessDenied);
    let pi_after_fail = mgr.get_process_info(conn_id).unwrap();
    assert_eq!(pi_after_fail.user, "alice");
    assert_eq!(pi_after_fail.db, "db1");

    // Helper: run blocking SELECT SLEEP(10), verify live ProcessInfo, and interrupt via KILL QUERY.
    async fn run_blocking_and_kill_query(
        cli: &mut tokio::io::DuplexStream,
        driver: &CmdTestDriver,
        mgr: &ServerSessionManager,
        conn_id: u64,
        expected_user: &str,
        expected_db: &str,
    ) {
        let notified = driver.query_started_notify.notified();
        send_pkt(cli, 0, b"\x03SELECT SLEEP(10)").await;
        tokio::time::timeout(Duration::from_secs(2), notified)
            .await
            .expect("blocking query should start");

        let pi = mgr
            .get_process_info(conn_id)
            .expect("live ProcessInfo during running query");
        assert_eq!(pi.user, expected_user);
        assert_eq!(pi.db, expected_db);
        assert_eq!(pi.command, mysql::ComQuery);
        assert_eq!(pi.info, "SELECT SLEEP(10)");
        assert!(mgr.show_process_list().contains_key(&conn_id));

        mgr.kill(conn_id, true, false, false);
        let (_, err_kill) = tokio::time::timeout(Duration::from_secs(2), recv_pkt(cli))
            .await
            .expect("KILL QUERY must interrupt running query");
        assert_eq!(parse_err_code(&err_kill), errno::ErrQueryInterrupted);
        assert!(
            String::from_utf8_lossy(&err_kill).contains("Query execution was interrupted"),
            "unexpected 1317 message: {:?}",
            String::from_utf8_lossy(&err_kill)
        );
    }

    run_blocking_and_kill_query(&mut cli, &driver, &mgr, conn_id, "alice", "db1").await;

    // 3. Successful COM_CHANGE_USER to bob@db2 -> ProcessInfo updates & KILL QUERY works.
    send_pkt(&mut cli, 0, &build_change_user("bob", "pw2", "db2")).await;
    let (_, ok_cu) = recv_pkt(&mut cli).await;
    assert_eq!(ok_cu[0], mysql::OKHeader);
    let pi_bob = mgr.get_process_info(conn_id).unwrap();
    assert_eq!(pi_bob.user, "bob");
    assert_eq!(pi_bob.db, "db2");
    run_blocking_and_kill_query(&mut cli, &driver, &mgr, conn_id, "bob", "db2").await;

    // 4. COM_RESET_CONNECTION -> ProcessInfo stays live & KILL QUERY works on the fresh session.
    send_pkt(&mut cli, 0, &[mysql::ComResetConnection]).await;
    let (_, ok_reset) = recv_pkt(&mut cli).await;
    assert_eq!(ok_reset[0], mysql::OKHeader);
    run_blocking_and_kill_query(&mut cli, &driver, &mgr, conn_id, "bob", "db2").await;

    // 5. KILL CONNECTION after ctx swaps still cancels persistent conn_shutdown / wait_shutdown.
    mgr.kill(conn_id, false, false, false);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("KILL CONNECTION must close connection even after ctx swaps")
        .unwrap();
}

// ---------------------------------------------------------------------------
// 8. Review #581 Must-Fix 3: OnStmtErrorForNextAction(StmtErrAfterQuery) retry & txn_err
// ---------------------------------------------------------------------------

#[tokio::test]
async fn handle_query_retries_once_on_stmt_action_retry_ready_and_replaces_txn_err() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![make_user("root", "", SelectPriv, "default")]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let salt = [b'r'; 20];
    let ctx = open_authed_ctx(&driver, 60, cap, "root", "", &salt, "test").await;
    let (mut cli, task) = start_conn(server, 60, cap, "root", "test", salt, ctx);

    // 1. StmtActionRetryReady triggers 1-shot retry with RetryInfo.retrying = true, then resets false.
    *driver.stmt_error_mode.lock() = StmtErrorTestMode::RetryOnce;
    driver.retrying_attempts.store(0, Ordering::SeqCst);
    driver.seen_retrying_states.lock().clear();

    send_pkt(&mut cli, 0, b"\x03SELECT 'RETRY_TEST'").await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let (_, row) = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    assert_eq!(row, b"\x07retried");
    assert_eq!(*driver.seen_retrying_states.lock(), vec![false, true]);

    // Verify retrying was reset to false after the retry succeeded.
    *driver.stmt_error_mode.lock() = StmtErrorTestMode::None;
    driver.seen_retrying_states.lock().clear();
    send_pkt(&mut cli, 0, b"\x03SELECT 'ok'").await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    assert_eq!(*driver.seen_retrying_states.lock(), vec![false]);

    // 2. If retry also fails, it returns the retry error without looping and resets retrying = false.
    *driver.stmt_error_mode.lock() = StmtErrorTestMode::AlwaysRetry;
    driver.retrying_attempts.store(0, Ordering::SeqCst);
    driver.seen_retrying_states.lock().clear();
    send_pkt(&mut cli, 0, b"\x03SELECT 'RETRY_TEST'").await;
    let (_, err_retry_fail) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_retry_fail), errno::ErrUnknown);
    assert!(String::from_utf8_lossy(&err_retry_fail).contains("retry_still_failed"));
    assert_eq!(*driver.seen_retrying_states.lock(), vec![false, true]);

    *driver.stmt_error_mode.lock() = StmtErrorTestMode::None;
    driver.seen_retrying_states.lock().clear();
    send_pkt(&mut cli, 0, b"\x03SELECT 'after_fail'").await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    let _ = recv_pkt(&mut cli).await;
    assert_eq!(*driver.seen_retrying_states.lock(), vec![false]);

    // 3. txn_err returned by OnStmtErrorForNextAction replaces original statement error.
    *driver.stmt_error_mode.lock() = StmtErrorTestMode::ReplaceErr;
    send_pkt(&mut cli, 0, b"\x03SELECT 'RETRY_TEST'").await;
    let (_, err_replaced) = recv_pkt(&mut cli).await;
    assert_eq!(
        parse_err_code(&err_replaced),
        errno::ErrWriteConflict,
        "expected replaced ErrWriteConflict (9007), got {:?}",
        String::from_utf8_lossy(&err_replaced)
    );

    // 4. Non-retryable ResultSet failure (after first chunk flushed) must NOT retry even on RetryReady.
    *driver.stmt_error_mode.lock() = StmtErrorTestMode::RetryNonRetryableResultSet;
    driver.retrying_attempts.store(0, Ordering::SeqCst);
    send_pkt(&mut cli, 0, b"\x03SELECT 'RETRY_TEST'").await;
    let _ = recv_pkt(&mut cli).await; // col_count
    let _ = recv_pkt(&mut cli).await; // col_def
    let (_, first_row) = recv_pkt(&mut cli).await;
    assert_eq!(first_row, b"\x0bfirst_chunk");
    let (_, err_mid_stream) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_mid_stream), errno::ErrWriteConflict);
    assert_eq!(
        driver.retrying_attempts.load(Ordering::SeqCst),
        1,
        "non-retryable mid-stream failure must not trigger retry"
    );

    send_pkt(&mut cli, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

// ---------------------------------------------------------------------------
// 9. Review #581 Must-Fix 4: unknown opcode 1105 (COM_STMT_* wired in Part 2d)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn com_stmt_opcodes_dispatch_and_unknown_opcode_returns_1105() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![make_user("root", "", SelectPriv, "default")]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let salt = [b'b'; 20];
    let ctx = open_authed_ctx(&driver, 70, cap, "root", "", &salt, "test").await;
    let (mut cli, task) = start_conn(server, 70, cap, "root", "test", salt, ctx);

    // Unknown statement ID on COM_STMT_EXECUTE / FETCH / RESET / SEND_LONG_DATA returns 1243
    // (not the Part 2c blocked-by:D03.1 1235 stub), and COM_STMT_PREPARE enforces strict UTF-8.
    for (cmd, payload) in [
        (mysql::ComStmtExecute, &[99, 0, 0, 0, 0, 1, 0, 0, 0][..]),
        (mysql::ComStmtFetch, &[99, 0, 0, 0, 1, 0, 0, 0][..]),
        (mysql::ComStmtReset, &[99, 0, 0, 0][..]),
        (mysql::ComStmtSendLongData, &[99, 0, 0, 0, 0, 0][..]),
    ] {
        let mut pkt = vec![cmd];
        pkt.extend_from_slice(payload);
        send_pkt(&mut cli, 0, &pkt).await;
        let (_, err_pkt) = recv_pkt(&mut cli).await;
        assert_eq!(
            parse_err_code(&err_pkt),
            mysql::ErrUnknownStmtHandler,
            "cmd {cmd} must return 1243 ErrUnknownStmtHandler"
        );
    }

    // COM_STMT_PREPARE passes raw bytes directly to `QueryCtx::prepare_bytes` without upfront
    // 1105 whole-payload UTF-8 rejection (#582); `CmdTestCtx` reports unsupported prepare.
    let mut raw_prep = vec![mysql::ComStmtPrepare];
    raw_prep.extend_from_slice(b"SELECT '\xff'");
    send_pkt(&mut cli, 0, &raw_prep).await;
    let (_, err_prep) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_prep), errno::ErrUnknown);
    assert!(
        String::from_utf8_lossy(&err_prep).contains("prepared statements not supported"),
        "COM_STMT_PREPARE raw bytes must reach prepare_bytes directly: {:?}",
        String::from_utf8_lossy(&err_prep)
    );

    // Opcode that Go itself rejects with ErrUnknown ("command %d not supported now").
    send_pkt(&mut cli, 0, &[0xfe]).await;
    let (_, err_unk) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_unk), errno::ErrUnknown);
    assert!(
        String::from_utf8_lossy(&err_unk).contains("command 254 not supported now"),
        "unexpected unknown command error: {:?}",
        String::from_utf8_lossy(&err_unk)
    );

    // `QueryCtx::command_done` runs once at the end of each COM_STMT_EXECUTE / COM_QUERY
    // dispatch, also when it failed, and never for other commands (#729: the PoC fallback
    // session releases its statement MDL entry there).
    assert_eq!(driver.command_done_calls.load(Ordering::SeqCst), 1);
    let mut begin = vec![mysql::ComQuery];
    begin.extend_from_slice(b"BEGIN");
    send_pkt(&mut cli, 0, &begin).await;
    let (_, ok_pkt) = recv_pkt(&mut cli).await;
    assert_eq!(ok_pkt[0], 0x00, "BEGIN must return OK: {ok_pkt:?}");
    // The hook runs after the response is written: the PING reply orders the read after it.
    for _ in 0..2 {
        send_pkt(&mut cli, 0, &[mysql::ComPing]).await;
        let _ = recv_pkt(&mut cli).await;
        assert_eq!(driver.command_done_calls.load(Ordering::SeqCst), 2);
    }

    send_pkt(&mut cli, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

// ---------------------------------------------------------------------------
// COM_CHANGE_USER always checks the account's plugin (upstream fix `72990` / `73015`, R106)
// ---------------------------------------------------------------------------

fn build_change_user_payload(user: &str, auth: &[u8], plugin: Option<&[u8]>) -> Vec<u8> {
    let mut p = vec![mysql::ComChangeUser];
    p.extend_from_slice(user.as_bytes());
    p.push(0);
    p.push(auth.len() as u8);
    p.extend_from_slice(auth);
    p.push(0); // empty database
    p.extend_from_slice(&45u16.to_le_bytes());
    if let Some(plugin) = plugin {
        p.extend_from_slice(plugin);
    }
    p
}

fn err_message(pkt: &[u8]) -> String {
    assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet, got {pkt:?}");
    // 0xff, 2-byte code, '#', 5-byte SQLSTATE, message.
    String::from_utf8_lossy(&pkt[9..]).into_owned()
}

/// Mirrors Go `TestChangeUserAuthSocket` (upstream fix `72990` / `73015`): a TCP user must not
/// switch to an `auth_socket` account by sending the account (or mapped OS) name as auth data,
/// whatever the client says about the plugin. Before the fix the plugin was checked only when
/// the client named one, and `auth_socket` verification accepted the forged bytes.
#[tokio::test]
async fn com_change_user_to_auth_socket_over_tcp_is_denied_without_plugin_name() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mut socket_user = UserRecord::new("%", "socket_user", SelectPriv)
        .with_auth_plugin(mysql::AuthSocket)
        .with_auth_string("");
    socket_user.resource_group = "default".to_owned();
    let mut socket_mapped = UserRecord::new("%", "socket_mapped", SelectPriv)
        .with_auth_plugin(mysql::AuthSocket)
        .with_auth_string("socket_os_user");
    socket_mapped.resource_group = "default".to_owned();
    let mp = build_privilege(vec![
        make_user("low_priv", "pw1", SelectPriv, "default"),
        socket_user,
        socket_mapped,
    ]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let salt = [b's'; 20];

    let native_plugin = [mysql::AuthNativePassword.as_bytes(), b"\0"].concat();
    let protocols: [(&str, u32, Option<&[u8]>); 4] = [
        (
            "legacy",
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF,
            None,
        ),
        (
            "empty_plugin",
            mysql::ClientProtocol41 | mysql::ClientPluginAuth | mysql::ClientDeprecateEOF,
            Some(b"\0"),
        ),
        (
            "omitted_plugin",
            mysql::ClientProtocol41 | mysql::ClientPluginAuth | mysql::ClientDeprecateEOF,
            None,
        ),
        (
            "native_plugin",
            mysql::ClientProtocol41 | mysql::ClientPluginAuth | mysql::ClientDeprecateEOF,
            Some(&native_plugin),
        ),
    ];
    let cases: [(&str, &str, &str); 3] = [
        ("tcp_forged_username", "socket_user", "socket_user"),
        ("tcp_empty_auth", "socket_user", ""),
        ("tcp_forged_mapping", "socket_mapped", "socket_os_user"),
    ];

    let mut conn_id = 700u64;
    for (proto_name, cap, plugin) in protocols {
        for (case_name, user, auth) in cases {
            conn_id += 1;
            let ctx = open_authed_ctx(&driver, conn_id, cap, "low_priv", "pw1", &salt, "db1").await;
            let (mut cli, task) = start_conn(
                Arc::clone(&server),
                conn_id,
                cap,
                "low_priv",
                "db1",
                salt,
                ctx,
            );

            send_pkt(
                &mut cli,
                0,
                &build_change_user_payload(user, auth.as_bytes(), plugin),
            )
            .await;
            let (_, resp) = recv_pkt(&mut cli).await;
            assert_eq!(
                resp[0],
                mysql::ErrHeader,
                "{proto_name}/{case_name}: COM_CHANGE_USER to auth_socket over TCP must fail, got {resp:?}"
            );
            assert_eq!(
                parse_err_code(&resp),
                errno::ErrAccessDenied,
                "{proto_name}/{case_name}"
            );
            let has_password = if auth.is_empty() { "NO" } else { "YES" };
            assert_eq!(
                err_message(&resp),
                format!(
                    "Access denied for user '{user}'@'127.0.0.1' (using password: {has_password})"
                ),
                "{proto_name}/{case_name}"
            );

            // The old session is restored (CLIENT_DEPRECATE_EOF: no EOF after the column).
            let pi = mgr.get_process_info(conn_id).expect("process info");
            assert_eq!(pi.user, "low_priv", "{proto_name}/{case_name}");
            assert_eq!(pi.db, "db1", "{proto_name}/{case_name}");
            send_pkt(&mut cli, 0, b"\x03SELECT DATABASE()").await;
            let _ = recv_pkt(&mut cli).await;
            let _ = recv_pkt(&mut cli).await;
            let (_, row) = recv_pkt(&mut cli).await;
            assert_eq!(row, b"\x03db1", "{proto_name}/{case_name}");
            let _ = recv_pkt(&mut cli).await;

            send_pkt(&mut cli, 0, &[mysql::ComQuit]).await;
            task.await.unwrap();
        }
    }
}

/// Mirrors the native cases of Go `TestChangeUserAuthSwitch` (upstream fix `72990` / `73015`):
/// without a plugin name the server checks the account's plugin and sends an AuthSwitchRequest;
/// the switch response replaces the auth data even when it is empty, so an empty response is
/// denied although the initial auth data was a valid scramble.
#[tokio::test]
async fn com_change_user_without_plugin_name_switches_to_the_account_plugin() {
    let _global_lock = GLOBAL_METRICS_AND_CONFIG_MUTEX.lock().await;
    let mp = build_privilege(vec![
        make_user("low_priv", "pw1", SelectPriv, "default"),
        make_user("native_user", "password", SelectPriv, "default"),
    ]);
    let driver = CmdTestDriver::new(mp);
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(
        Arc::clone(&driver) as Arc<dyn IDriver>,
        Arc::clone(&mgr),
        None,
    );
    let salt = [b'n'; 20];
    let cap = mysql::ClientProtocol41 | mysql::ClientPluginAuth;
    let scramble = scramble_native_password(&salt, "password");
    let mut expected_switch = vec![mysql::AuthSwitchRequest];
    expected_switch.extend_from_slice(mysql::AuthNativePassword.as_bytes());
    expected_switch.push(0);
    expected_switch.extend_from_slice(&salt);
    expected_switch.push(0);

    for (case_name, plugin, empty_switch) in [
        ("native_empty_response/omitted_plugin", None, true),
        ("native_empty_response/empty_plugin", Some(&b"\0"[..]), true),
        ("native/omitted_plugin", None, false),
        ("native/empty_plugin", Some(&b"\0"[..]), false),
    ] {
        let conn_id = if empty_switch { 801 } else { 811 } + u64::from(plugin.is_some());
        let ctx = open_authed_ctx(&driver, conn_id, cap, "low_priv", "pw1", &salt, "db1").await;
        let (mut cli, task) = start_conn(
            Arc::clone(&server),
            conn_id,
            cap,
            "low_priv",
            "db1",
            salt,
            ctx,
        );

        send_pkt(
            &mut cli,
            0,
            &build_change_user_payload("native_user", &scramble, plugin),
        )
        .await;
        let (seq, switch) = recv_pkt(&mut cli).await;
        assert_eq!(
            switch, expected_switch,
            "{case_name}: expected AuthSwitchRequest"
        );
        let response: &[u8] = if empty_switch { &[] } else { &scramble };
        send_pkt(&mut cli, seq + 1, response).await;
        let (_, resp) = recv_pkt(&mut cli).await;
        let pi = mgr.get_process_info(conn_id).expect("process info");
        if empty_switch {
            assert_eq!(parse_err_code(&resp), errno::ErrAccessDenied, "{case_name}");
            assert_eq!(
                err_message(&resp),
                "Access denied for user 'native_user'@'127.0.0.1' (using password: NO)",
                "{case_name}"
            );
            assert_eq!(pi.user, "low_priv", "{case_name}");
        } else {
            assert_eq!(resp[0], mysql::OKHeader, "{case_name}: {resp:?}");
            assert_eq!(pi.user, "native_user", "{case_name}");
        }

        send_pkt(&mut cli, 0, &[mysql::ComQuit]).await;
        task.await.unwrap();
    }
}
