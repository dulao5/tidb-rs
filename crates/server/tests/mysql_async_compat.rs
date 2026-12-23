//! End-to-end `mysql_async` compatibility, TLS, `caching_sha2_password`, prepared statement
//! parameters, text/binary type encoding, >16 MiB packet splitting, `COM_RESET_CONNECTION`, and
//! graceful shutdown drain tests against loopback `tidb_server::server::Server`.

use std::any::Any;
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};
use std::time::{Duration as StdDuration, Instant};

use async_trait::async_trait;
use mysql_async::prelude::*;
use mysql_async::{Opts, OptsBuilder, Row, SslOpts};
use tidb_base::config::Config;
use tidb_base::contextutil::SQLWarn;
use tidb_base::mysql::SelectPriv;
use tidb_base::tls::TlsConnectionState;
use tidb_base::{Error, errno, errors, mysql, terror};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_expression::param::BinaryParam;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::FieldType;
use tidb_privilege::auth_crypto::{hash_crypt, new_sha256_hash, sha256_hash};
use tidb_privilege::{Handle, MySQLPrivilege, UserPrivileges, UserRecord};
use tidb_server::column::Info;
use tidb_server::cursor::{CursorResultSet, CursorRowContainer};
use tidb_server::driver::{IDriver, PreparedStatement, QueryCtx, QueryStmt, ResultSet};
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_server::tls::{TlsServerConfig, load_tls_certificates};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_types::MyDecimal;
use tidb_types::field_type::new_field_type;
use tidb_types::time::{Duration as TidbDuration, Time, from_date, new_time};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::rustls;

const PASSWORD: &str = "s3cret";

fn native_hash(password: &str) -> String {
    use sha1::Digest as _;
    if password.is_empty() {
        return String::new();
    }
    let s1 = sha1::Sha1::digest(password.as_bytes());
    let s2 = sha1::Sha1::digest(s1);
    let mut out = String::with_capacity(41);
    out.push('*');
    for b in s2 {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02X}");
    }
    out
}

fn native_scramble(password: &str, salt: &[u8]) -> [u8; 20] {
    use sha1::Digest as _;
    let s1 = sha1::Sha1::digest(password.as_bytes());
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

fn sha2_hash(password: &str) -> String {
    let salt = b"01234567890123456789";
    String::from_utf8(hash_crypt(
        password.as_bytes(),
        salt,
        5000,
        sha256_hash,
        new_sha256_hash,
    ))
    .unwrap()
}

// ---------------------------------------------------------------------------
// Generic multi-type Chunk-backed ResultSet
// ---------------------------------------------------------------------------

enum Cell {
    Null,
    Int(i64),
    UInt(u64),
    Double(f64),
    Bytes(Vec<u8>),
    Decimal(MyDecimal),
    Time(Time),
    Duration(TidbDuration),
}

struct VecResultSet {
    cols: Vec<Info>,
    fts: Vec<FieldType>,
    rows: Vec<Vec<Cell>>,
    idx: usize,
    closed: bool,
}

#[async_trait]
impl ResultSet for VecResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        let fts: Vec<Arc<FieldType>> = self.fts.iter().cloned().map(Arc::new).collect();
        Ok(new_chunk_with_capacity(&fts, 64))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        let end = (self.idx + 64).min(self.rows.len());
        while self.idx < end {
            for (c, cell) in self.rows[self.idx].iter().enumerate() {
                match cell {
                    Cell::Null => chk.append_null(c),
                    Cell::Int(v) => chk.append_int64(c, *v),
                    Cell::UInt(v) => chk.append_uint64(c, *v),
                    Cell::Double(v) => chk.append_float64(c, *v),
                    Cell::Bytes(b) => chk.append_bytes(c, b),
                    Cell::Decimal(d) => chk.append_my_decimal(c, d),
                    Cell::Time(t) => chk.append_time(c, *t),
                    Cell::Duration(d) => chk.append_duration(c, *d),
                }
            }
            self.idx += 1;
        }
        Ok(())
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
        Ok(&self.cols)
    }

    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self.fts.clone())
    }
}

fn col_info(name: &str, col_type: u8, decimal: u8, flag: u16) -> Info {
    let charset = match col_type {
        mysql::TypeVarchar | mysql::TypeVarString | mysql::TypeString => 46,
        _ => 63,
    };
    Info {
        name: name.to_owned(),
        tp: col_type,
        decimal,
        flag,
        charset,
        column_length: 256,
        ..Info::default()
    }
}

fn typed_result_set() -> Box<dyn ResultSet> {
    let mut ft_dec = new_field_type(mysql::TypeNewDecimal);
    ft_dec.set_decimal(2);
    let mut ft_dt = new_field_type(mysql::TypeDatetime);
    ft_dt.set_decimal(6);
    let mut ft_str = new_field_type(mysql::TypeVarchar);
    ft_str.set_charset("utf8mb4");
    ft_str.set_collate("utf8mb4_bin");
    let fts = vec![
        new_field_type(mysql::TypeLonglong),
        new_field_type(mysql::TypeTiny),
        new_field_type(mysql::TypeDouble),
        ft_str,
        ft_dec,
        ft_dt,
        new_field_type(mysql::TypeDate),
        new_field_type(mysql::TypeDuration),
        new_field_type(mysql::TypeLonglong),
    ];
    let cols = vec![
        col_info("i", mysql::TypeLonglong, 0, 0),
        col_info("t", mysql::TypeTiny, 0, 0),
        col_info("d", mysql::TypeDouble, 31, 0),
        col_info("s", mysql::TypeVarchar, 0, 0),
        col_info("dec", mysql::TypeNewDecimal, 2, 0),
        col_info("dt", mysql::TypeDatetime, 6, 0),
        col_info("day", mysql::TypeDate, 0, 0),
        col_info("tm", mysql::TypeDuration, 0, 0),
        col_info("n", mysql::TypeLonglong, 0, 0),
    ];
    let mut dec = MyDecimal::default();
    dec.from_string(b"12.34").unwrap();
    let dt = new_time(
        from_date(2024, 2, 29, 13, 14, 15, 123_456),
        mysql::TypeDatetime,
        6,
    );
    let day = new_time(from_date(1999, 12, 31, 0, 0, 0, 0), mysql::TypeDate, 0);
    let neg_ns: i64 = -((25 * 3600 + 60 + 2) * 1_000_000_000i64);
    let tm = TidbDuration {
        duration: neg_ns,
        fsp: 0,
    };
    Box::new(VecResultSet {
        cols,
        fts,
        rows: vec![vec![
            Cell::Int(-42),
            Cell::Int(7),
            Cell::Double(2.5),
            Cell::Bytes("h\u{00e9}llo".as_bytes().to_vec()),
            Cell::Decimal(dec),
            Cell::Time(dt),
            Cell::Time(day),
            Cell::Duration(tm),
            Cell::Null,
        ]],
        idx: 0,
        closed: false,
    })
}

fn single_int_rs(name: &str, v: i64) -> Box<dyn ResultSet> {
    Box::new(VecResultSet {
        cols: vec![col_info(name, mysql::TypeLonglong, 0, 0)],
        fts: vec![new_field_type(mysql::TypeLonglong)],
        rows: vec![vec![Cell::Int(v)]],
        idx: 0,
        closed: false,
    })
}

fn single_opt_str_rs(name: &str, v: Option<&str>) -> Box<dyn ResultSet> {
    let mut ft = new_field_type(mysql::TypeVarchar);
    ft.set_charset("utf8mb4");
    ft.set_collate("utf8mb4_bin");
    Box::new(VecResultSet {
        cols: vec![col_info(name, mysql::TypeVarchar, 0, 0)],
        fts: vec![ft],
        rows: vec![vec![
            v.map_or(Cell::Null, |s| Cell::Bytes(s.as_bytes().to_vec())),
        ]],
        idx: 0,
        closed: false,
    })
}

// ---------------------------------------------------------------------------
// PreparedStatement implementation for echo / select types
// ---------------------------------------------------------------------------

struct CompatStmt {
    id: u32,
    sql: String,
    num_params: usize,
    bound: Vec<Option<Vec<u8>>>,
    params_type: Vec<u8>,
}

#[async_trait]
impl PreparedStatement for CompatStmt {
    fn id(&self) -> u32 {
        self.id
    }

    async fn execute(
        &mut self,
        _ctx: &mut dyn QueryCtx,
        args: Vec<BinaryParam>,
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        if self.sql == "select types" {
            return Ok(Some(typed_result_set()));
        }
        let mut cols = Vec::with_capacity(args.len());
        let mut fts = Vec::with_capacity(args.len());
        let mut row = Vec::with_capacity(args.len());
        for (i, p) in args.into_iter().enumerate() {
            let cname = format!("p{i}");
            if p.is_null || p.tp == mysql::TypeNull {
                cols.push(col_info(&cname, mysql::TypeLonglong, 0, 0));
                fts.push(new_field_type(mysql::TypeLonglong));
                row.push(Cell::Null);
                continue;
            }
            match p.tp {
                mysql::TypeLonglong => {
                    let bytes: [u8; 8] = p.val.try_into().map_err(|_| errors::new("bad i64"))?;
                    if p.is_unsigned {
                        let mut ft = new_field_type(mysql::TypeLonglong);
                        ft.add_flag(mysql::UnsignedFlag);
                        cols.push(col_info(
                            &cname,
                            mysql::TypeLonglong,
                            0,
                            mysql::UnsignedFlag as u16,
                        ));
                        fts.push(ft);
                        row.push(Cell::UInt(u64::from_le_bytes(bytes)));
                    } else {
                        cols.push(col_info(&cname, mysql::TypeLonglong, 0, 0));
                        fts.push(new_field_type(mysql::TypeLonglong));
                        row.push(Cell::Int(i64::from_le_bytes(bytes)));
                    }
                }
                mysql::TypeLong => {
                    let bytes: [u8; 4] = p.val.try_into().map_err(|_| errors::new("bad i32"))?;
                    cols.push(col_info(&cname, mysql::TypeLonglong, 0, 0));
                    fts.push(new_field_type(mysql::TypeLonglong));
                    row.push(Cell::Int(i64::from(i32::from_le_bytes(bytes))));
                }
                mysql::TypeDouble => {
                    let bytes: [u8; 8] = p.val.try_into().map_err(|_| errors::new("bad f64"))?;
                    cols.push(col_info(&cname, mysql::TypeDouble, 31, 0));
                    fts.push(new_field_type(mysql::TypeDouble));
                    row.push(Cell::Double(f64::from_le_bytes(bytes)));
                }
                _ => {
                    let mut ft = new_field_type(mysql::TypeVarchar);
                    ft.set_charset("utf8mb4");
                    ft.set_collate("utf8mb4_bin");
                    cols.push(col_info(&cname, mysql::TypeVarchar, 0, 0));
                    fts.push(ft);
                    row.push(Cell::Bytes(p.val));
                }
            }
        }
        Ok(Some(Box::new(VecResultSet {
            cols,
            fts,
            rows: vec![row],
            idx: 0,
            closed: false,
        })))
    }

    fn append_param(
        &mut self,
        _ctx: &dyn QueryCtx,
        param_id: usize,
        data: &[u8],
    ) -> Result<(), Error> {
        if param_id >= self.bound.len() {
            return Err(errors::new("invalid param_id"));
        }
        self.bound[param_id]
            .get_or_insert_with(Vec::new)
            .extend_from_slice(data);
        Ok(())
    }

    fn check_long_data_size(&self, _ctx: &dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }

    fn num_params(&self) -> usize {
        self.num_params
    }

    fn bound_params(&self) -> &[Option<Vec<u8>>] {
        &self.bound
    }

    fn set_params_type(&mut self, params_type: Vec<u8>) {
        self.params_type = params_type;
    }

    fn get_params_type(&self) -> &[u8] {
        &self.params_type
    }

    fn store_result_set(&mut self, _rs: Option<Box<dyn CursorResultSet>>) {}
    fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
        None
    }
    fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>> {
        None
    }
    async fn reset(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.bound.fill(None);
        Ok(())
    }
    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }
    fn get_cursor_active(&self) -> bool {
        false
    }
    fn set_cursor_active(&mut self, _active: bool) {}
    fn store_row_container(&mut self, _container: Option<Arc<CursorRowContainer>>) {}
    fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
        None
    }
    fn sql(&self) -> &str {
        &self.sql
    }
}

// ---------------------------------------------------------------------------
// CompatDriver & CompatCtx backed by tidb_privilege::Handle
// ---------------------------------------------------------------------------

struct CompatDriver {
    handle: Arc<Handle>,
    default_plugin: String,
}

struct CompatCtx {
    conn_id: u64,
    cap: u32,
    handle: Arc<Handle>,
    default_plugin: String,
    tls_state: Option<Arc<TlsConnectionState>>,
    user: Option<UserIdentity>,
    db: Option<String>,
    in_txn: bool,
    next_stmt_id: u32,
    stmts: HashMap<u32, Box<dyn PreparedStatement>>,
    killer: Arc<SqlKiller>,
    proc_info: Arc<tidb_sessionctx::session_mgr::ProcessInfoSlot>,
}

#[async_trait]
impl IDriver for CompatDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        _collation: u8,
        dbname: &str,
        tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        let killer = Arc::new(SqlKiller::default());
        killer.conn_id.store(conn_id, Ordering::SeqCst);
        let db = (!dbname.is_empty()).then(|| dbname.to_owned());
        Ok(Box::new(CompatCtx {
            conn_id,
            cap: capability,
            handle: Arc::clone(&self.handle),
            default_plugin: self.default_plugin.clone(),
            tls_state,
            user: None,
            db,
            in_txn: false,
            next_stmt_id: 1,
            stmts: HashMap::new(),
            killer,
            proc_info: Arc::new(tidb_sessionctx::session_mgr::ProcessInfoSlot::empty()),
        }))
    }
}

#[async_trait]
impl QueryCtx for CompatCtx {
    fn status(&self) -> u16 {
        if self.in_txn {
            mysql::ServerStatusAutocommit | mysql::ServerStatusInTrans
        } else {
            mysql::ServerStatusAutocommit
        }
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
        Vec::new()
    }
    fn warning_count(&self) -> u16 {
        0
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
        Ok("utf8mb4".to_owned())
    }
    fn get_character_set_client(&mut self) -> Result<String, Error> {
        Ok("utf8mb4".to_owned())
    }
    fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
        match name {
            "default_authentication_plugin" => Ok(self.default_plugin.clone()),
            _ => Ok(String::new()),
        }
    }
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.handle));
        up.match_identity(user, host, true)
            .ok_or_else(|| errors::new("user not found"))
    }
    fn auth_plugin_for_user(&self, auth_user: &str, auth_host: &str) -> Result<String, Error> {
        let up = UserPrivileges::new("", "", Arc::clone(&self.handle));
        up.get_auth_plugin_for_connection(auth_user, auth_host)
    }
    async fn auth(
        &mut self,
        user: &UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        let mut up = UserPrivileges::new("", "", Arc::clone(&self.handle));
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
        let _info = up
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
        let mut u = user.clone();
        u.auth_username = auth_user;
        u.auth_hostname = auth_host;
        self.user = Some(u);
        Ok(())
    }
    fn auth_without_verification(&mut self, user: &UserIdentity) -> bool {
        self.user = Some(user.clone());
        true
    }
    fn set_port(&mut self, _port: &str) {}
    fn set_compression_level(&mut self, _level: i32) {}
    fn set_compression_algorithm(&mut self, _alg: isize) {}
    fn has_connection_admin_priv(&self) -> bool {
        true
    }
    fn set_client_capability(&mut self, capability: u32) {
        self.cap = capability;
    }
    fn set_collation(&mut self, _co_id: i32) -> Result<(), Error> {
        Ok(())
    }
    fn set_session_manager(&mut self, _sm: Option<Arc<dyn SessionManager>>) {}
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        self.proc_info.load_full()
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn process_info_slot(&self) -> Arc<tidb_sessionctx::session_mgr::ProcessInfoSlot> {
        Arc::clone(&self.proc_info)
    }
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }
    fn client_capability(&self) -> u32 {
        self.cap
    }
    fn in_txn(&self) -> bool {
        self.in_txn
    }
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let mut parsed = tidb_parser::parse(sql, &Default::default())
            .or_else(|_| tidb_parser::parse("SELECT 1", &Default::default()))
            .map_err(|e| errors::new(e.to_string()))?;
        let node = parsed.stmts.remove(0);
        Ok((
            vec![QueryStmt::from_utf8(Box::new(node), sql.to_owned())],
            Vec::new(),
        ))
    }
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        if let tidb_parser::ast::Stmt::Use(u) = &*stmt.node {
            if u.db_name == "missing" {
                return Err(terror::ClassSchema
                    .new_std(errno::ErrBadDB)
                    .fast_gen_by_args(tidb_base::go_args!(u.db_name.clone())));
            }
            self.db = Some(u.db_name.clone());
            return Ok(None);
        }
        match stmt.raw_sql.trim().to_ascii_lowercase().as_str() {
            "select 1" => Ok(Some(single_int_rs("1", 1))),
            "select many" => Ok(Some(Box::new(VecResultSet {
                cols: vec![col_info("n", mysql::TypeLonglong, 0, 0)],
                fts: vec![new_field_type(mysql::TypeLonglong)],
                rows: (0..1000).map(|i| vec![Cell::Int(i)]).collect(),
                idx: 0,
                closed: false,
            }))),
            "select big" => {
                let mut ft = new_field_type(mysql::TypeLongBlob);
                ft.set_charset("binary");
                Ok(Some(Box::new(VecResultSet {
                    cols: vec![col_info("b", mysql::TypeLongBlob, 0, 0)],
                    fts: vec![ft],
                    rows: vec![vec![Cell::Bytes(vec![b'x'; (1 << 24) + 100])]],
                    idx: 0,
                    closed: false,
                })))
            }
            "select types" => Ok(Some(typed_result_set())),
            "select database()" => Ok(Some(single_opt_str_rs("database()", self.db.as_deref()))),
            "select cipher" => {
                let c = self
                    .tls_state
                    .as_ref()
                    .map(|s| tidb_base::tls::tls_cipher_to_string(s.cipher_suite));
                Ok(Some(single_opt_str_rs("cipher", c)))
            }
            "select current_user()" => {
                let cu = self
                    .user
                    .as_ref()
                    .map(|u| format!("{}@{}", u.auth_username, u.auth_hostname));
                Ok(Some(single_opt_str_rs("cu", cu.as_deref())))
            }
            "begin" => {
                self.in_txn = true;
                Ok(None)
            }
            "commit" => {
                self.in_txn = false;
                Ok(None)
            }
            "select @@max_allowed_packet,@@wait_timeout" => Ok(Some(Box::new(VecResultSet {
                cols: vec![
                    col_info("@@max_allowed_packet", mysql::TypeLonglong, 0, 0),
                    col_info("@@wait_timeout", mysql::TypeLonglong, 0, 0),
                ],
                fts: vec![
                    new_field_type(mysql::TypeLonglong),
                    new_field_type(mysql::TypeLonglong),
                ],
                rows: vec![vec![Cell::Int(64 << 20), Cell::Int(28800)]],
                idx: 0,
                closed: false,
            }))),
            other => Err(terror::ClassOptimizer
                .new_std(errno::ErrNotSupportedYet)
                .fast_gen_by_args(tidb_base::go_args!(other.to_owned()))),
        }
    }
    async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        let lower = sql.trim().to_ascii_lowercase();
        if !lower.starts_with("select") {
            return Err(terror::ClassOptimizer
                .new_std(errno::ErrNotSupportedYet)
                .fast_gen_by_args(tidb_base::go_args!(sql.to_owned())));
        }
        let num_params = lower.matches('?').count();
        let id = self.next_stmt_id;
        self.next_stmt_id += 1;
        let params: Vec<Info> = (0..num_params)
            .map(|_| col_info("?", mysql::TypeBlob, 0, 0))
            .collect();
        let stmt = Box::new(CompatStmt {
            id,
            sql: lower,
            num_params,
            bound: vec![None; num_params],
            params_type: Vec::new(),
        });
        self.stmts.insert(id, stmt);
        Ok((id, Vec::new(), params))
    }
    fn get_statement(&self, stmt_id: u32) -> Option<&dyn PreparedStatement> {
        self.stmts.get(&stmt_id).map(|b| b.as_ref())
    }
    fn take_statement(&mut self, stmt_id: u32) -> Option<Box<dyn PreparedStatement>> {
        self.stmts.remove(&stmt_id)
    }
    fn put_statement(&mut self, stmt: Box<dyn PreparedStatement>) {
        self.stmts.insert(stmt.id(), stmt);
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

fn build_privs() -> Arc<Handle> {
    let mut snap = MySQLPrivilege::default();
    snap.push_user(UserRecord::new("%", "root", SelectPriv));
    snap.push_user(
        UserRecord::new("127.0.%", "alice", SelectPriv)
            .with_auth_string(native_hash(PASSWORD))
            .with_auth_plugin(mysql::AuthNativePassword),
    );
    snap.push_user(
        UserRecord::new("127.0.%", "u_locked", SelectPriv)
            .with_auth_string(native_hash(PASSWORD))
            .with_account_locked(true),
    );
    snap.push_user(
        UserRecord::new("127.0.%", "u_expired", SelectPriv)
            .with_auth_string(native_hash(PASSWORD))
            .with_password_expired(true),
    );
    snap.push_user(
        UserRecord::new("%", "bob", SelectPriv)
            .with_auth_string(sha2_hash(PASSWORD))
            .with_auth_plugin(mysql::AuthCachingSha2Password),
    );
    snap.push_user(
        UserRecord::new("%", "bob_nopass", SelectPriv)
            .with_auth_string("")
            .with_auth_plugin(mysql::AuthCachingSha2Password),
    );
    snap.push_user(
        UserRecord::new("%", "bob_locked", SelectPriv)
            .with_auth_string(sha2_hash(PASSWORD))
            .with_auth_plugin(mysql::AuthCachingSha2Password)
            .with_account_locked(true),
    );
    snap.push_user(
        UserRecord::new("%", "bob_expired", SelectPriv)
            .with_auth_string(sha2_hash(PASSWORD))
            .with_auth_plugin(mysql::AuthCachingSha2Password)
            .with_password_expired(true),
    );
    snap.sort_all();
    Arc::new(Handle::new(snap))
}

async fn start_server(
    default_plugin: &str,
    tls: Option<Arc<TlsServerConfig>>,
) -> (SocketAddr, Arc<Server>, tokio::task::JoinHandle<()>) {
    let cfg = Config {
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..Config::default()
    };
    let srv = Server::new_with_config_and_sysvar_ready(
        cfg,
        Arc::new(CompatDriver {
            handle: build_privs(),
            default_plugin: default_plugin.to_owned(),
        }),
        ServerSessionManager::new_standalone(),
        tls,
        Arc::new(AtomicBool::new(true)),
    )
    .unwrap();
    srv.set_allow_ephemeral_port(true);
    srv.init_tidb_listener().unwrap();
    let addr = srv.listen_addr().unwrap();
    let srv_run = Arc::clone(&srv);
    let task = tokio::spawn(async move {
        let _ = srv_run.run().await;
    });
    (addr, srv, task)
}

fn generate_self_signed_tls() -> (Arc<TlsServerConfig>, String) {
    let dir = std::env::temp_dir().join(format!(
        "tidb-rs-mysql-async-tls-{}-{}",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cert_path = dir.join("server.crt");
    let key_path = dir.join("server.key");
    let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let cert = params.self_signed(&kp).unwrap();
    let cert_pem = cert.pem();
    let key_pem = kp.serialize_pem();
    std::fs::write(&cert_path, &cert_pem).unwrap();
    std::fs::write(&key_path, &key_pem).unwrap();
    let (tls, _) = load_tls_certificates(
        "",
        key_path.to_str().unwrap(),
        cert_path.to_str().unwrap(),
        false,
        4096,
        "TLSv1.2",
        "",
        false,
    )
    .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    (tls.expect("TLS config loaded"), cert_pem)
}

fn opts(addr: SocketAddr, user: &str, pass: Option<&str>, db: Option<&str>) -> Opts {
    OptsBuilder::default()
        .ip_or_hostname(addr.ip().to_string())
        .tcp_port(addr.port())
        .user(Some(user))
        .pass(pass)
        .db_name(db)
        .prefer_socket(false)
        .into()
}

fn check_typed_row(row: Row) {
    let i: i64 = row.get(0).unwrap();
    let t: i64 = row.get(1).unwrap();
    let d: f64 = row.get(2).unwrap();
    let s: String = row.get(3).unwrap();
    let dec: String = row.get(4).unwrap();
    let dt: String = row.get::<mysql_async::Value, _>(5).unwrap().as_sql(true);
    let day: String = row.get::<mysql_async::Value, _>(6).unwrap().as_sql(true);
    let tm = row.get::<mysql_async::Value, _>(7).unwrap();
    let n: Option<i64> = row.get(8).unwrap();
    assert_eq!(
        (i, t, d, s.as_str(), dec.as_str()),
        (-42, 7, 2.5, "h\u{00e9}llo", "12.34")
    );
    assert_eq!(dt, "'2024-02-29 13:14:15.123456'");
    assert!(
        day == "'1999-12-31'" || day == "'1999-12-31 00:00:00'",
        "{day}"
    );
    match tm {
        mysql_async::Value::Bytes(b) => assert_eq!(b, b"-25:01:02"),
        mysql_async::Value::Time(neg, days, h, m, s, us) => {
            assert_eq!((neg, days, h, m, s, us), (true, 1, 1, 1, 2, 0))
        }
        other => panic!("unexpected TIME {other:?}"),
    }
    assert_eq!(n, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn mysql_async_text_and_binary_types_and_ping() {
    let (addr, srv, task) = start_server(mysql::AuthNativePassword, None).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    let v: Option<i64> = conn.query_first("select 1").await.unwrap();
    assert_eq!(v, Some(1));
    let n: Vec<i64> = conn.query("select many").await.unwrap();
    assert_eq!(n, (0..1000).collect::<Vec<_>>());
    conn.ping().await.unwrap();
    assert_eq!(conn.server_version(), (8, 0, 11));

    let text_row: Row = conn.query_first("select types").await.unwrap().unwrap();
    check_typed_row(text_row);

    let bin_row: Row = conn.exec_first("select types", ()).await.unwrap().unwrap();
    check_typed_row(bin_row);

    conn.disconnect().await.unwrap();
    srv.close().await;
    let _ = task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mysql_async_prepared_statement_params_and_large_packet() {
    let (addr, srv, task) = start_server(mysql::AuthNativePassword, None).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();

    let v: Option<i64> = conn.exec_first("SELECT ?", (42,)).await.unwrap();
    assert_eq!(v, Some(42));
    let v: Option<String> = conn.exec_first("SELECT ?", ("hello",)).await.unwrap();
    assert_eq!(v.as_deref(), Some("hello"));
    let v: Option<f64> = conn.exec_first("SELECT ?", (1.25f64,)).await.unwrap();
    assert_eq!(v, Some(1.25));
    let v: Option<u64> = conn.exec_first("SELECT ?", (u64::MAX,)).await.unwrap();
    assert_eq!(v, Some(u64::MAX));
    let v: Option<(Option<i64>, String, i64)> = conn
        .exec_first("SELECT ?, ?, ?", (None::<i64>, "x", -3))
        .await
        .unwrap();
    assert_eq!(v, Some((None, "x".to_owned(), -3)));

    let stmt = conn.prep("SELECT ?").await.unwrap();
    for i in 0..20i64 {
        let v: Option<i64> = conn.exec_first(&stmt, (i,)).await.unwrap();
        assert_eq!(v, Some(i));
    }
    conn.close(stmt).await.unwrap();

    // Prepare error returns 1235 (42000) and keeps connection usable.
    let err = conn.prep("DELETE FROM t").await.unwrap_err();
    match err {
        mysql_async::Error::Server(e) => assert_eq!((e.code, e.state.as_str()), (1235, "42000")),
        other => panic!("unexpected {other:?}"),
    }
    let v: Option<i64> = conn.query_first("select 1").await.unwrap();
    assert_eq!(v, Some(1));

    // >16 MiB single row split across multiple packets.
    let big: Vec<u8> = conn.query_first("select big").await.unwrap().unwrap();
    assert_eq!(big.len(), (1 << 24) + 100);
    assert!(big.iter().all(|&b| b == b'x'));

    conn.disconnect().await.unwrap();
    srv.close().await;
    let _ = task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mysql_async_native_auth_auth_switch_locked_expired_and_reset() {
    let (addr, srv, task) = start_server(mysql::AuthNativePassword, None).await;

    // 1. Native password auth with default DB.
    let mut conn = mysql_async::Conn::new(opts(addr, "alice", Some(PASSWORD), Some("db1")))
        .await
        .unwrap();
    let db: Option<String> = conn.query_first("select database()").await.unwrap();
    assert_eq!(db.as_deref(), Some("db1"));
    let cu: Option<String> = conn.query_first("select current_user()").await.unwrap();
    assert_eq!(cu.as_deref(), Some("alice@127.0.%"));
    conn.disconnect().await.unwrap();

    for (user, pass) in [
        ("alice", Some("wrong")),
        ("alice", None),
        ("nobody", Some(PASSWORD)),
    ] {
        match mysql_async::Conn::new(opts(addr, user, pass, None)).await {
            Err(mysql_async::Error::Server(e)) => {
                assert_eq!((e.code, e.state.as_str()), (1045, "28000"));
                let using = if pass.is_some() { "YES" } else { "NO" };
                assert_eq!(
                    e.message,
                    format!(
                        "Access denied for user '{user}'@'127.0.0.1' (using password: {using})"
                    )
                );
            }
            other => panic!("expected 1045 for {user}, got {:?}", other.map(|_| ())),
        }
    }

    // 2. Locked (3118) and expired (1862) accounts via mysql_async.
    match mysql_async::Conn::new(opts(addr, "u_locked", Some(PASSWORD), None)).await {
        Err(mysql_async::Error::Server(e)) => {
            assert_eq!((e.code, e.state.as_str()), (3118, "HY000"));
            assert_eq!(
                e.message,
                "Access denied for user 'u_locked'@'127.0.0.1'. Account is locked."
            );
        }
        other => panic!("expected 3118, got {:?}", other.map(|_| ())),
    }
    match mysql_async::Conn::new(opts(addr, "u_locked", Some("wrong"), None)).await {
        Err(mysql_async::Error::Server(e)) => {
            assert_eq!((e.code, e.state.as_str()), (1045, "28000"))
        }
        other => panic!("expected 1045, got {:?}", other.map(|_| ())),
    }
    match mysql_async::Conn::new(opts(addr, "u_expired", Some(PASSWORD), None)).await {
        Err(mysql_async::Error::Server(e)) => {
            assert_eq!((e.code, e.state.as_str()), (1862, "HY000"))
        }
        other => panic!("expected 1862, got {:?}", other.map(|_| ())),
    }

    // 3. Bad default DB -> 1049; COM_RESET_CONNECTION clears IN_TRANS status (#547).
    let err = mysql_async::Conn::new(opts(addr, "root", None, Some("missing")))
        .await
        .unwrap_err();
    assert!(matches!(err, mysql_async::Error::Server(ref e) if e.code == 1049));

    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    conn.query_drop("begin").await.unwrap();
    conn.reset().await.unwrap();
    let v: Option<i64> = conn.query_first("select 1").await.unwrap();
    assert_eq!(v, Some(1));
    conn.disconnect().await.unwrap();

    // 4. 20 mid-session disconnects + truncated headers leave server healthy.
    for _ in 0..20 {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&[1, 0]).await.unwrap();
        drop(s);
    }
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("select 1").await.unwrap(),
        Some(1)
    );
    conn.disconnect().await.unwrap();

    srv.close().await;
    let _ = task.await;

    // 5. Server advertising caching_sha2_password switches native client alice cleanly.
    let (addr_sha2, srv_sha2, task_sha2) = start_server(mysql::AuthCachingSha2Password, None).await;
    let mut conn = mysql_async::Conn::new(opts(addr_sha2, "alice", Some(PASSWORD), None))
        .await
        .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("select 1").await.unwrap(),
        Some(1)
    );
    conn.disconnect().await.unwrap();

    let err = mysql_async::Conn::new(opts(addr_sha2, "alice", Some("nope"), None))
        .await
        .unwrap_err();
    assert!(matches!(err, mysql_async::Error::Server(ref e) if e.code == 1045));

    srv_sha2.close().await;
    let _ = task_sha2.await;
}

/// Client stream that coalesces `SSLRequest` with the first TLS `ClientHello` record in a single
/// TCP write, exercising buffered-byte rewind across the TLS upgrade.
struct Coalesce {
    held: Option<Vec<u8>>,
    pending: Vec<u8>,
    caller_len: usize,
    inner: TcpStream,
}

impl AsyncRead for Coalesce {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Coalesce {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if let Some(mut held) = this.held.take() {
            held.extend_from_slice(buf);
            this.pending = held;
            this.caller_len = buf.len();
        }
        while !this.pending.is_empty() {
            let n = ready!(Pin::new(&mut this.inner).poll_write(cx, &this.pending))?;
            this.pending.drain(..n);
        }
        if this.caller_len > 0 {
            return Poll::Ready(Ok(std::mem::take(&mut this.caller_len)));
        }
        Pin::new(&mut this.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn tls_client_config(cert_pem: &str) -> Arc<rustls::ClientConfig> {
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::pem::PemObject;
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(cert_pem.as_bytes()).unwrap())
        .unwrap();
    Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth(),
    )
}

async fn read_raw_pkt<S: AsyncRead + Unpin>(s: &mut S) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).await.unwrap();
    let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut body = vec![0u8; len];
    if len > 0 {
        s.read_exact(&mut body).await.unwrap();
    }
    (hdr[3], body)
}

async fn write_raw_pkt<S: AsyncWrite + Unpin>(s: &mut S, seq: u8, payload: &[u8]) {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ];
    s.write_all(&hdr).await.unwrap();
    if !payload.is_empty() {
        s.write_all(payload).await.unwrap();
    }
    s.flush().await.unwrap();
}

fn build_ssl_request(caps: u32) -> Vec<u8> {
    let mut pkt = vec![32, 0, 0, 1];
    pkt.extend_from_slice(&caps.to_le_bytes());
    pkt.extend_from_slice(&(16u32 << 20).to_le_bytes());
    pkt.push(46);
    pkt.extend_from_slice(&[0u8; 23]);
    pkt
}

fn build_handshake_resp(caps: u32, user: &str, auth: &[u8], plugin: &str) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&caps.to_le_bytes());
    out.extend_from_slice(&(16u32 << 20).to_le_bytes());
    out.push(46);
    out.extend_from_slice(&[0u8; 23]);
    out.extend_from_slice(user.as_bytes());
    out.push(0);
    out.push(auth.len() as u8);
    out.extend_from_slice(auth);
    out.extend_from_slice(plugin.as_bytes());
    out.push(0);
    out
}

fn parse_handshake_caps_and_salt(hs: &[u8]) -> (u32, Vec<u8>) {
    let p = hs.iter().position(|&b| b == 0).unwrap() + 1 + 4;
    let mut salt = hs[p..p + 8].to_vec();
    let caps_lo = u16::from_le_bytes([hs[p + 9], hs[p + 10]]);
    let caps_hi = u16::from_le_bytes([hs[p + 14], hs[p + 15]]);
    let p2 = p + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
    salt.extend_from_slice(&hs[p2..p2 + 12]);
    (u32::from(caps_lo) | (u32::from(caps_hi) << 16), salt)
}

#[tokio::test(flavor = "multi_thread")]
async fn mysql_async_over_tls_and_caching_sha2() {
    let (tls_cfg, cert_pem) = generate_self_signed_tls();
    let (addr, srv, task) =
        start_server(mysql::AuthNativePassword, Some(Arc::clone(&tls_cfg))).await;
    let ssl = SslOpts::default().with_danger_accept_invalid_certs(true);

    // 1. mysql_async over TLS: check cipher + 10 prepared statements + plain TCP fallback.
    let mut conn = mysql_async::Conn::new(
        OptsBuilder::default()
            .ip_or_hostname(addr.ip().to_string())
            .tcp_port(addr.port())
            .user(Some("alice"))
            .pass(Some(PASSWORD))
            .prefer_socket(false)
            .ssl_opts(Some(ssl.clone())),
    )
    .await
    .unwrap();
    let cipher: Option<String> = conn.query_first("select cipher").await.unwrap();
    let cipher = cipher.expect("connection should be TLS");
    assert!(
        cipher.starts_with("TLS13_") || cipher.starts_with("TLS_"),
        "{cipher}"
    );
    for i in 0..10i64 {
        let v: Option<i64> = conn.exec_first("SELECT ?", (i,)).await.unwrap();
        assert_eq!(v, Some(i));
    }
    conn.disconnect().await.unwrap();

    // Plain TCP still works on TLS-enabled server.
    let mut conn = mysql_async::Conn::new(opts(addr, "alice", Some(PASSWORD), None))
        .await
        .unwrap();
    let cipher: Option<Option<String>> = conn.query_first("select cipher").await.unwrap();
    assert_eq!(cipher, Some(None));
    conn.disconnect().await.unwrap();

    // Wrong password over TLS -> 1045.
    let err = mysql_async::Conn::new(
        OptsBuilder::default()
            .ip_or_hostname(addr.ip().to_string())
            .tcp_port(addr.port())
            .user(Some("alice"))
            .pass(Some("nope"))
            .prefer_socket(false)
            .ssl_opts(Some(ssl.clone())),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, mysql_async::Error::Server(ref e) if e.code == 1045));

    // 2. Raw SSLRequest upgrade with coalesce=false and coalesce=true.
    for coalesce in [false, true] {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        let (_, hs) = read_raw_pkt(&mut tcp).await;
        let (server_caps, salt) = parse_handshake_caps_and_salt(&hs);
        assert_ne!(server_caps & mysql::ClientSSL, 0);

        let caps = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientSSL
            | mysql::ClientDeprecateEOF;
        let req = build_ssl_request(caps);
        let stream = if coalesce {
            Coalesce {
                held: Some(req),
                pending: Vec::new(),
                caller_len: 0,
                inner: tcp,
            }
        } else {
            tcp.write_all(&req).await.unwrap();
            Coalesce {
                held: None,
                pending: Vec::new(),
                caller_len: 0,
                inner: tcp,
            }
        };
        let connector = tokio_rustls::TlsConnector::from(tls_client_config(&cert_pem));
        let mut tls = connector
            .connect("localhost".try_into().unwrap(), stream)
            .await
            .unwrap();
        let scramble = native_scramble(PASSWORD, &salt);
        let resp = build_handshake_resp(caps, "alice", &scramble, mysql::AuthNativePassword);
        write_raw_pkt(&mut tls, 2, &resp).await;
        let (seq, ok) = read_raw_pkt(&mut tls).await;
        assert_eq!(seq, 3);
        assert_eq!(ok[0], mysql::OKHeader);
    }

    srv.close().await;
    let _ = task.await;

    // 3. caching_sha2_password over TLS & plain TCP for both default plugins.
    for default_plugin in [mysql::AuthNativePassword, mysql::AuthCachingSha2Password] {
        let (addr, srv, task) = start_server(default_plugin, Some(Arc::clone(&tls_cfg))).await;

        let mut conn = mysql_async::Conn::new(
            OptsBuilder::default()
                .ip_or_hostname(addr.ip().to_string())
                .tcp_port(addr.port())
                .user(Some("bob"))
                .pass(Some(PASSWORD))
                .prefer_socket(false)
                .ssl_opts(Some(ssl.clone())),
        )
        .await
        .unwrap_or_else(|e| panic!("bob TLS login failed (default={default_plugin}): {e}"));
        assert_eq!(
            conn.query_first::<i64, _>("select 1").await.unwrap(),
            Some(1)
        );
        conn.disconnect().await.unwrap();

        let err = mysql_async::Conn::new(
            OptsBuilder::default()
                .ip_or_hostname(addr.ip().to_string())
                .tcp_port(addr.port())
                .user(Some("bob"))
                .pass(Some("wrong-pw"))
                .prefer_socket(false)
                .ssl_opts(Some(ssl.clone())),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, mysql_async::Error::Server(ref e) if e.code == 1045));

        let err = mysql_async::Conn::new(
            OptsBuilder::default()
                .ip_or_hostname(addr.ip().to_string())
                .tcp_port(addr.port())
                .user(Some("bob"))
                .prefer_socket(false)
                .ssl_opts(Some(ssl.clone())),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, mysql_async::Error::Server(ref e) if e.code == 1045 && e.message.contains("using password: NO")),
            "default={default_plugin}: {err:?}"
        );

        let err = mysql_async::Conn::new(
            OptsBuilder::default()
                .ip_or_hostname(addr.ip().to_string())
                .tcp_port(addr.port())
                .user(Some("bob_locked"))
                .pass(Some(PASSWORD))
                .prefer_socket(false)
                .ssl_opts(Some(ssl.clone())),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, mysql_async::Error::Server(ref e) if e.code == 3118));

        let err = mysql_async::Conn::new(
            OptsBuilder::default()
                .ip_or_hostname(addr.ip().to_string())
                .tcp_port(addr.port())
                .user(Some("bob_expired"))
                .pass(Some(PASSWORD))
                .prefer_socket(false)
                .ssl_opts(Some(ssl.clone())),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, mysql_async::Error::Server(ref e) if e.code == 1862));

        // Passwordless caching_sha2 succeeds over TLS and plain TCP; rejects non-empty password.
        for use_ssl in [Some(ssl.clone()), None] {
            let mut conn = mysql_async::Conn::new(
                OptsBuilder::default()
                    .ip_or_hostname(addr.ip().to_string())
                    .tcp_port(addr.port())
                    .user(Some("bob_nopass"))
                    .prefer_socket(false)
                    .ssl_opts(use_ssl),
            )
            .await
            .unwrap();
            assert_eq!(
                conn.query_first::<i64, _>("select 1").await.unwrap(),
                Some(1)
            );
            conn.disconnect().await.unwrap();
        }
        let err = mysql_async::Conn::new(
            OptsBuilder::default()
                .ip_or_hostname(addr.ip().to_string())
                .tcp_port(addr.port())
                .user(Some("bob_nopass"))
                .pass(Some("unexpected"))
                .prefer_socket(false)
                .ssl_opts(Some(ssl.clone())),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, mysql_async::Error::Server(ref e) if e.code == 1045));

        // Full-auth NUL trimming over TLS matches Go `bytes.Trim(data, "\x00")`.
        {
            let mut tcp = TcpStream::connect(addr).await.unwrap();
            let _ = read_raw_pkt(&mut tcp).await;
            let caps = mysql::ClientProtocol41
                | mysql::ClientSecureConnection
                | mysql::ClientPluginAuth
                | mysql::ClientSSL
                | mysql::ClientLongPassword;
            tcp.write_all(&build_ssl_request(caps)).await.unwrap();
            let connector = tokio_rustls::TlsConnector::from(tls_client_config(&cert_pem));
            let mut tls = connector
                .connect("localhost".try_into().unwrap(), tcp)
                .await
                .unwrap();
            let resp =
                build_handshake_resp(caps, "bob", &[0x11; 32], mysql::AuthCachingSha2Password);
            write_raw_pkt(&mut tls, 2, &resp).await;
            let (mut seq, mut pkt) = read_raw_pkt(&mut tls).await;
            if pkt[0] == mysql::EOFHeader {
                write_raw_pkt(&mut tls, seq.wrapping_add(1), &[0x11; 32]).await;
                let next = read_raw_pkt(&mut tls).await;
                seq = next.0;
                pkt = next.1;
            }
            assert_eq!(pkt, [0x01, 0x04]);
            let mut padded = vec![0x00, 0x00];
            padded.extend_from_slice(PASSWORD.as_bytes());
            padded.extend_from_slice(&[0x00, 0x00]);
            write_raw_pkt(&mut tls, seq.wrapping_add(1), &padded).await;
            let (_, ok) = read_raw_pkt(&mut tls).await;
            assert_eq!(ok[0], mysql::OKHeader);
        }

        srv.close().await;
        let _ = task.await;
    }

    // 4. SSLRequest without TLS configured is rejected.
    let (addr_plain, srv_plain, task_plain) = start_server(mysql::AuthNativePassword, None).await;
    let mut tcp = TcpStream::connect(addr_plain).await.unwrap();
    let (_, hs) = read_raw_pkt(&mut tcp).await;
    let (server_caps, _) = parse_handshake_caps_and_salt(&hs);
    assert_eq!(server_caps & mysql::ClientSSL, 0);
    tcp.write_all(&build_ssl_request(
        mysql::ClientProtocol41 | mysql::ClientSSL,
    ))
    .await
    .unwrap();
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(StdDuration::from_secs(2), tcp.read(&mut buf))
        .await
        .expect("server must reject SSLRequest without TLS")
        .unwrap_or(0);
    assert!(
        n == 0 || (n >= 5 && buf[4] == mysql::ErrHeader),
        "expected EOF or ERR for SSLRequest without TLS, got n={n}"
    );
    srv_plain.close().await;
    let _ = task_plain.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_drops_listener_immediately_and_waits_for_in_txn_drain() {
    // Case 1: in-txn client commits during drain -> completes promptly after COMMIT.
    let (addr, srv, task) = start_server(mysql::AuthNativePassword, None).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    conn.query_drop("begin").await.unwrap();

    let post_drain = Arc::new(AtomicBool::new(false));
    let post_drain_flag = Arc::clone(&post_drain);
    let srv_shutdown = Arc::clone(&srv);
    let shutdown_task = tokio::spawn(async move {
        srv_shutdown.close().await;
        let _ = task.await;
        srv_shutdown
            .drain_clients(StdDuration::from_secs(5), StdDuration::from_secs(1))
            .await;
        post_drain_flag.store(true, Ordering::SeqCst);
    });

    // Listener is dropped immediately (new TCP connects are refused).
    let deadline = tokio::time::Instant::now() + StdDuration::from_secs(2);
    loop {
        match TcpStream::connect(addr).await {
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => break,
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {}
            Err(e) => panic!("unexpected connect error during drain: {e}"),
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }

    tokio::time::sleep(StdDuration::from_millis(100)).await;
    assert!(
        !post_drain.load(Ordering::SeqCst),
        "post-drain cleanup must not run while transaction is still open"
    );

    // Existing in-txn client can still query and COMMIT during drain.
    assert_eq!(
        conn.query_first::<i64, _>("select 1").await.unwrap(),
        Some(1)
    );
    conn.query_drop("commit").await.unwrap();

    tokio::time::timeout(StdDuration::from_secs(2), shutdown_task)
        .await
        .expect("drain did not complete promptly after COMMIT")
        .unwrap();
    assert!(post_drain.load(Ordering::SeqCst));
    drop(conn);

    // Case 2: active transaction that does not commit waits full drain_wait before returning.
    let (addr2, srv2, task2) = start_server(mysql::AuthNativePassword, None).await;
    let mut conn2 = mysql_async::Conn::new(opts(addr2, "root", None, None))
        .await
        .unwrap();
    conn2.query_drop("begin").await.unwrap();

    let t0 = Instant::now();
    srv2.close().await;
    let _ = task2.await;
    srv2.drain_clients(StdDuration::from_millis(250), StdDuration::from_secs(1))
        .await;
    let elapsed = t0.elapsed();
    assert!(
        elapsed >= StdDuration::from_millis(200),
        "drain_clients returned before drain_wait elapsed: {elapsed:?}"
    );
    drop(conn2);
}
