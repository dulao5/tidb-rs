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
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::Info;
use tidb_server::conn::{ClientConn, should_install_connection_alive_during_execute};
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::driver_tidb::TiDBDriver;
use tidb_server::server::Server;
use tidb_server::session_mgr::{ConnControl, ServerSessionManager};
use tidb_server::tls::load_tls_certificates;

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
use tidb_session::glue::UnwiredStore;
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
    rows: Vec<Vec<String>>,
    idx: usize,
    closed: bool,
    infos: Vec<Info>,
}

impl SingleStringRs {
    fn new(col_names: &[&str], rows: Vec<Vec<String>>) -> Self {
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
                req.append_bytes(c, val.as_bytes());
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

    fn try_detach(&mut self, _ctx: &dyn QueryCtx) -> Result<bool, Error> {
        Ok(false)
    }
}

// ---------------------------------------------------------------------------
// Configurable Mock Driver & QueryCtx for protocol/command tests
// ---------------------------------------------------------------------------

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
    charset_results: String,
    wait_timeout: String,
    idle_txn_timeout: i64,
    killer: Arc<SqlKiller>,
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
            charset_results: "utf8mb4".to_owned(),
            wait_timeout: wt,
            idle_txn_timeout: idle_txn,
            killer: SqlKiller::new(),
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
    fn auth(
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
        let info = up.connection_verification(
            user,
            &au,
            &ah,
            auth_data,
            salt,
            None,
            is_unix_socket,
            None,
        )?;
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
        None
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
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
        let out = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .map_err(|e| terror::ClassParser.synthesize(errno::ErrParse, format!("{e:?}")))?;
        let pieces: Vec<&str> = sql
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        let stmts = out
            .stmts
            .into_iter()
            .enumerate()
            .map(|(idx, node)| QueryStmt {
                node: Box::new(node),
                raw_sql: pieces.get(idx).copied().unwrap_or(sql).to_owned(),
            })
            .collect();
        Ok((stmts, Vec::new()))
    }
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        self.warnings.clear();
        self.driver.seen_queries.lock().push(stmt.raw_sql.clone());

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
                } else if low.contains("character_set_results = 'gbk'") {
                    self.charset_results = "gbk".to_owned();
                } else if low.contains("character_set_results = 'binary'") {
                    self.charset_results = "binary".to_owned();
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
            tidb_parser::ast::Stmt::Select(_) => {
                let sql = stmt.raw_sql.as_str();
                if sql.contains("FAIL_SECOND") {
                    return Err(terror::ClassOptimizer.synthesize(errno::ErrUnknown, "boom"));
                }
                if sql.contains("DATABASE()") {
                    return Ok(Some(Box::new(SingleStringRs::new(
                        &["DATABASE()"],
                        vec![vec![self.current_db.clone()]],
                    ))));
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
    ctx.auth(&uid, &auth, salt, false).unwrap();
    ctx
}

// ---------------------------------------------------------------------------
// 1. Multi-statement OFF / WARN / ON + COM_SET_OPTION + trailing NUL + SERVER_MORE_RESULTS_EXISTS
// ---------------------------------------------------------------------------

#[tokio::test]
async fn multi_statement_modes_and_com_set_option_and_trailing_nul() {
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

#[tokio::test]
async fn com_change_user_rollback_1040_zstd0_and_com_reset_connection_preserves_conn_db() {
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
    tidb_base::config::update_global_config(|c| c.instance.max_connections = 1);
    let good_bob = build_change_user("bob", "pw2", "db2", 33, mysql::AuthNativePassword);
    send_pkt(&mut cli, 0, &good_bob).await;
    let (_, err_1040) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_1040), errno::ErrConCount);
    tidb_base::config::update_global_config(|c| c.instance.max_connections = 0);
    mgr.remove_client(999);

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

    // InputDecoder non-UTF-8 (`gbk`) + ResultEncoder (`gbk` & `binary`):
    // "中文" in GBK is 0xd6 0xd0 0xce 0xc4.
    send_pkt(&mut cli, 0, b"\x03SET character_set_client = 'gbk'").await;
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
        "InputDecoder must decode GBK query to UTF-8 before parse/execute"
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
    fn get_global_sys_var(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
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
    let store = Arc::new(UnwiredStore);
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
    ctx.auth(&uid, &[], &salt, false).unwrap();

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
    ctx_d.auth(&uid_d, &[], &salt, false).unwrap();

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
