//! A MySQL client on one end of an in-memory pipe and tidb-rs's connection loop
//! (`ClientConn::run`) on the other.
//!
//! With `E2E_GO_TIDB=127.0.0.1:4000` in the environment, [`Client::new`] connects to the server at
//! that address instead (user `root` without a password): the tests that use it then check their
//! expected answers against Go TiDB.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;
use tidb_base::mysql;
use tidb_domain::Domain;
use tidb_infoschema::InfoSchemaV2;
use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
use tidb_parser::auth::UserIdentity;
use tidb_parser::model::CIStr;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::ClientConn;
use tidb_server::driver::{IDriver, QueryCtx};
use tidb_server::driver_tidb::TiDBDriver;
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_server::util::parse_length_encoded_int;
use tidb_session::Session;
use tidb_session::cluster_globals::ClusterGlobals;
use tidb_systable::sysvar_cache::SysVarCache;
use tidb_types::field_type::new_field_type;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::store::EmptyStore;

const CAPABILITY: u32 = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;

/// A value of a text or binary row, as text; `None` is NULL.
pub type Cell = Option<String>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub tp: u8,
    pub charset: u16,
    pub length: u32,
    pub flag: u16,
}

/// The answer to a statement: an OK packet (no columns) or a result set.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reply {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Cell>>,
    /// The server status and the warning count of the OK packet that ends the answer.
    pub status: u16,
    pub warnings: u16,
}

impl Reply {
    pub fn names(&self) -> Vec<&str> {
        self.columns.iter().map(|c| c.name.as_str()).collect()
    }

    /// The rows with NULL written as `NULL`.
    pub fn text(&self) -> Vec<Vec<&str>> {
        self.rows
            .iter()
            .map(|r| r.iter().map(|c| c.as_deref().unwrap_or("NULL")).collect())
            .collect()
    }

    /// The columns' types.
    pub fn types(&self) -> Vec<u8> {
        self.columns.iter().map(|c| c.tp).collect()
    }

    pub fn in_txn(&self) -> bool {
        self.status & mysql::ServerStatusInTrans != 0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlErr {
    pub code: u16,
    pub state: String,
    pub message: String,
}

impl SqlErr {
    pub fn brief(&self) -> (u16, &str) {
        (self.code, &self.message)
    }

    pub fn full(&self) -> (u16, &str, &str) {
        (self.code, &self.state, &self.message)
    }
}

/// The answer to `COM_STMT_PREPARE`.
#[derive(Clone, Debug)]
pub struct Prepared {
    pub id: u32,
    pub params: u16,
    pub columns: Vec<Column>,
}

/// A parameter of `COM_STMT_EXECUTE`.
#[derive(Clone, Copy, Debug)]
pub enum Param<'a> {
    Int(i64),
    Double(f64),
    Str(&'a str),
}

/// What the server under test is made of; [`Default`] is a cluster without data where every
/// variable has its default and the database `test` has the table `e2e`.
pub struct Setup {
    pub globals: Arc<SysVarCache>,
    /// The rows of `mysql.tidb`.
    pub mysql_tidb: HashMap<String, String>,
    pub tables: Vec<TableInfo>,
    pub user: UserIdentity,
    /// The current database, `""` for none.
    pub db: &'static str,
    /// Changes the session before the client's first command.
    pub session: Box<dyn FnOnce(&mut Session) + Send>,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            globals: cluster_variables(&[]),
            mysql_tidb: HashMap::new(),
            tables: vec![e2e_table()],
            user: UserIdentity {
                username: "root".to_owned(),
                hostname: "127.0.0.1".to_owned(),
                auth_username: "root".to_owned(),
                auth_hostname: "%".to_owned(),
                ..Default::default()
            },
            db: "test",
            session: Box::new(|_| {}),
        }
    }
}

/// The cache of `mysql.global_variables` when the table has `rows`.
pub fn cluster_variables(rows: &[(&str, &str)]) -> Arc<SysVarCache> {
    let table: HashMap<String, String> = rows
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let cache = SysVarCache::new();
    cache.rebuild(None, &mut || Ok(table.clone())).unwrap();
    Arc::new(cache)
}

pub fn column(id: i64, name: &str, tp: u8) -> Arc<ColumnInfo> {
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset: (id - 1) as isize,
        field_type: new_field_type(tp),
        state: StatePublic,
        ..Default::default()
    })
}

/// `test.e2e (id BIGINT PRIMARY KEY, c CHAR(120))`.
pub fn e2e_table() -> TableInfo {
    let mut id = Arc::unwrap_or_clone(column(1, "id", mysql::TypeLonglong));
    id.field_type
        .add_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
    let mut c = Arc::unwrap_or_clone(column(2, "c", mysql::TypeString));
    c.field_type.set_flen(120);
    TableInfo {
        id: 110,
        dbid: 2,
        name: CIStr::new("e2e"),
        columns: Some(vec![Arc::new(id), Arc::new(c)]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    }
}

/// The InfoSchema of a cluster whose database `test` has `tables`, loaded as the domain loads it.
pub async fn info_schema(tables: Vec<TableInfo>, version: i64) -> Arc<InfoSchemaV2> {
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(tables.into_iter().map(Arc::new).collect());
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    b.set_refuse_unknown_actions(true);
    b.init_with_db_infos(vec![db], vec![], vec![], version)
        .await
        .unwrap();
    Arc::new(b.build(1).await)
}

/// What the variables' hooks and process globals read; the server sets them at its start.
fn start_process() {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_sessionctx::variable::{hook_state::GetExternalTimestamp, tidb_vars::EnableMDL};
    static START: std::sync::Once = std::sync::Once::new();
    START.call_once(|| {
        // `tidb_enable_metadata_lock` is ON on a cluster.
        EnableMDL.store(true, SeqCst);
        // The default of `deprecate-integer-display-length`.
        tidb_parser::types::TiDBStrictIntegerDisplayWidth.store(true, SeqCst);
        *GetExternalTimestamp.write() = Some(Arc::new(|| Ok(0)));
    });
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

pub struct Client {
    io: Box<dyn Stream>,
}

impl Client {
    /// Connects to tidb-rs, or with `E2E_GO_TIDB` to that server, where it creates the table
    /// `test.e2e` if there is none.
    pub async fn new() -> Self {
        match std::env::var("E2E_GO_TIDB") {
            Ok(addr) => Self::connect_go(&addr).await,
            Err(_) => Self::connect(Setup::default()).await,
        }
    }

    async fn connect_go(addr: &str) -> Self {
        let mut c = Self {
            io: Box::new(TcpStream::connect(addr).await.unwrap()),
        };
        c.packet().await.unwrap(); // the server's handshake
        let capability = CAPABILITY | mysql::ClientSecureConnection | mysql::ClientConnectWithDB;
        let mut body = capability.to_le_bytes().to_vec();
        body.extend_from_slice(&(16u32 << 20).to_le_bytes());
        body.push(mysql::DefaultCollationID as u8);
        body.resize(body.len() + 23, 0);
        body.extend_from_slice(b"root\0\0test\0");
        c.send_packet(1, &body).await;
        c.packet().await.unwrap();
        c.run("CREATE TABLE IF NOT EXISTS e2e (id BIGINT PRIMARY KEY, c CHAR(120))")
            .await;
        c
    }

    /// A client whose `mysql.global_variables` has `rows`.
    pub async fn with_globals(rows: &[(&str, &str)]) -> Self {
        Self::connect(Setup {
            globals: cluster_variables(rows),
            ..Default::default()
        })
        .await
    }

    pub async fn connect(setup: Setup) -> Self {
        Self::connect_with_domain(setup).await.0
    }

    /// A client, and the domain of the server it is connected to.
    pub async fn connect_with_domain(setup: Setup) -> (Self, Arc<Domain>) {
        start_process();
        let store = EmptyStore::new();
        let domain = Arc::new(tidb_domain::new_domain(Arc::clone(&store) as _));
        // The schema of the version is read at a timestamp far above the store's.
        domain
            .info_cache()
            .insert(info_schema(setup.tables, 1).await, u64::MAX >> 1);
        let (globals, tidb_table) = (setup.globals, Arc::new(RwLock::new(setup.mysql_tidb)));
        let driver = Arc::new(
            TiDBDriver::new(
                Arc::clone(&store) as _,
                store,
                Arc::new(move || {
                    Box::new(
                        ClusterGlobals::new(Arc::clone(&globals))
                            .with_tidb_table(Arc::clone(&tidb_table)),
                    )
                }),
            )
            .with_domain(Arc::clone(&domain)),
        );
        let mut ctx = driver
            .open_tidb_ctx(
                1,
                CAPABILITY,
                mysql::DefaultCollationID as u8,
                setup.db,
                None,
            )
            .unwrap();
        ctx.session_mut().vars_mut().user = Some(setup.user);
        ctx.session_mut().vars_mut().current_db = setup.db.to_owned();
        (setup.session)(ctx.session_mut());

        let sessions = ServerSessionManager::new_simple();
        ctx.set_session_manager(Some(Arc::clone(&sessions) as _));
        let server = Server::new(driver as Arc<dyn IDriver>, sessions, None);
        let (server_io, io) = tokio::io::duplex(64 * 1024);
        let mut cc = ClientConn::with_server(
            1,
            server,
            BufferedReadConn::new_with_addr(server_io, "127.0.0.1:41000"),
        );
        cc.set_capability(CAPABILITY);
        cc.set_user("root");
        cc.set_dbname(setup.db);
        cc.set_ctx(Some(Box::new(ctx)));
        cc.init_result_encoder();
        cc.sync_session_manager_registration();
        tokio::spawn(async move { cc.run().await });
        (Self { io: Box::new(io) }, domain)
    }

    async fn send_packet(&mut self, sequence: u8, body: &[u8]) {
        let mut packet = u32::try_from(body.len()).unwrap().to_le_bytes().to_vec();
        packet[3] = sequence;
        packet.extend_from_slice(body);
        self.io.write_all(&packet).await.unwrap();
    }

    async fn send(&mut self, command: u8, body: &[u8]) {
        self.send_packet(0, &[&[command], body].concat()).await;
    }

    /// Sends a command whose answer is an OK or an error packet.
    pub async fn command(&mut self, command: u8, body: &[u8]) -> Result<Reply, SqlErr> {
        self.send(command, body).await;
        self.reply(false).await
    }

    async fn packet(&mut self) -> Result<Vec<u8>, SqlErr> {
        let mut head = [0u8; 4];
        self.io.read_exact(&mut head).await.unwrap();
        let mut body = vec![0; u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize];
        self.io.read_exact(&mut body).await.unwrap();
        if body[0] != mysql::ErrHeader {
            return Ok(body);
        }
        assert_eq!(body[3], b'#');
        Err(SqlErr {
            code: u16::from_le_bytes([body[1], body[2]]),
            state: string(&body[4..9]),
            message: string(&body[9..]),
        })
    }

    async fn columns(&mut self, n: usize) -> Vec<Column> {
        let mut columns = Vec::with_capacity(n);
        for _ in 0..n {
            columns.push(parse_column(&self.packet().await.unwrap()));
        }
        columns
    }

    async fn reply(&mut self, binary: bool) -> Result<Reply, SqlErr> {
        let first = self.packet().await?;
        if first[0] == mysql::OKHeader {
            return Ok(parse_ok(&first));
        }
        let columns = self.columns(usize::from(first[0])).await;
        let mut rows = Vec::new();
        loop {
            let packet = self.packet().await?;
            if packet[0] == mysql::EOFHeader {
                return Ok(Reply {
                    columns,
                    rows,
                    ..parse_ok(&packet)
                });
            }
            rows.push(if binary {
                parse_binary_row(&packet, &columns)
            } else {
                parse_text_row(&packet, columns.len())
            });
        }
    }

    pub async fn query(&mut self, sql: &str) -> Result<Reply, SqlErr> {
        self.send(mysql::ComQuery, sql.as_bytes()).await;
        self.reply(false).await
    }

    /// Runs the statements of one packet, which must succeed.
    pub async fn run_all(&mut self, sql: &str) -> Vec<Reply> {
        let mut replies = vec![self.run(sql).await];
        while replies.last().unwrap().status & mysql::ServerMoreResultsExists != 0 {
            replies.push(self.reply(false).await.unwrap());
        }
        replies
    }

    /// Runs a statement that must succeed.
    #[track_caller]
    pub fn run<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> impl std::future::Future<Output = Reply> + Send + 'a {
        let at = std::panic::Location::caller();
        async move {
            self.query(sql)
                .await
                .unwrap_or_else(|e| panic!("{at}: {sql}: {e:?}"))
        }
    }

    /// Runs a statement that must fail.
    #[track_caller]
    pub fn fail<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> impl std::future::Future<Output = SqlErr> + Send + 'a {
        let at = std::panic::Location::caller();
        async move {
            match self.query(sql).await {
                Err(e) => e,
                Ok(r) => panic!("{at}: {sql} succeeded: {r:?}"),
            }
        }
    }

    /// The rows of a query that must succeed, NULL written as `NULL`.
    #[track_caller]
    pub fn rows<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> impl std::future::Future<Output = Vec<Vec<String>>> + Send + 'a {
        let run = self.run(sql);
        async move { owned(&run.await) }
    }

    /// The rows of `SHOW WARNINGS`.
    pub async fn warnings(&mut self) -> Vec<Vec<String>> {
        self.rows("SHOW WARNINGS").await
    }

    /// `@@warning_count` and `@@error_count`.
    pub async fn counts(&mut self) -> (String, String) {
        let row = self
            .rows("SELECT @@warning_count, @@error_count")
            .await
            .remove(0);
        (row[0].clone(), row[1].clone())
    }

    pub async fn prepare(&mut self, sql: &str) -> Result<Prepared, SqlErr> {
        self.send(mysql::ComStmtPrepare, sql.as_bytes()).await;
        let head = self.packet().await?;
        let u16_at = |i: usize| u16::from_le_bytes([head[i], head[i + 1]]);
        let (n_columns, params) = (u16_at(5), u16_at(7));
        self.columns(usize::from(params)).await;
        Ok(Prepared {
            id: u32::from_le_bytes([head[1], head[2], head[3], head[4]]),
            params,
            columns: self.columns(usize::from(n_columns)).await,
        })
    }

    pub async fn execute(&mut self, id: u32, params: &[Param<'_>]) -> Result<Reply, SqlErr> {
        let mut body = id.to_le_bytes().to_vec();
        body.push(0); // no cursor
        body.extend_from_slice(&1u32.to_le_bytes());
        if !params.is_empty() {
            body.resize(body.len() + params.len().div_ceil(8), 0); // no parameter is NULL
            body.push(1); // the types follow
            let mut values = Vec::new();
            for p in params {
                let tp = match p {
                    Param::Int(v) => {
                        values.extend_from_slice(&v.to_le_bytes());
                        mysql::TypeLonglong
                    }
                    Param::Double(v) => {
                        values.extend_from_slice(&v.to_le_bytes());
                        mysql::TypeDouble
                    }
                    Param::Str(s) => {
                        assert!(s.len() < 251, "one length byte");
                        values.push(s.len() as u8);
                        values.extend_from_slice(s.as_bytes());
                        mysql::TypeVarString
                    }
                };
                body.extend_from_slice(&[tp, 0]);
            }
            body.extend_from_slice(&values);
        }
        self.send(mysql::ComStmtExecute, &body).await;
        self.reply(true).await
    }

    /// `COM_STMT_CLOSE`, which has no answer.
    pub async fn close(&mut self, id: u32) {
        self.send(mysql::ComStmtClose, &id.to_le_bytes()).await;
    }
}

fn owned(r: &Reply) -> Vec<Vec<String>> {
    r.text()
        .into_iter()
        .map(|row| row.into_iter().map(str::to_owned).collect())
        .collect()
}

fn string(b: &[u8]) -> String {
    String::from_utf8(b.to_vec()).unwrap()
}

fn parse_ok(packet: &[u8]) -> Reply {
    let (_, _, a) = parse_length_encoded_int(&packet[1..]);
    let (_, _, b) = parse_length_encoded_int(&packet[1 + a..]);
    let rest = &packet[1 + a + b..];
    Reply {
        status: u16::from_le_bytes([rest[0], rest[1]]),
        warnings: u16::from_le_bytes([rest[2], rest[3]]),
        ..Default::default()
    }
}

/// Takes a length-encoded string off `b`.
fn take(b: &mut &[u8]) -> Cell {
    let (len, null, n) = parse_length_encoded_int(b);
    let (value, rest) = b[n..].split_at(if null { 0 } else { len as usize });
    *b = rest;
    (!null).then(|| string(value))
}

fn parse_column(mut b: &[u8]) -> Column {
    // catalog, schema, table, original table
    for _ in 0..4 {
        take(&mut b);
    }
    let name = take(&mut b).unwrap();
    take(&mut b); // original name
    Column {
        name,
        charset: u16::from_le_bytes([b[1], b[2]]),
        length: u32::from_le_bytes([b[3], b[4], b[5], b[6]]),
        tp: b[7],
        flag: u16::from_le_bytes([b[8], b[9]]),
    }
}

fn parse_text_row(mut b: &[u8], n: usize) -> Vec<Cell> {
    let row = (0..n).map(|_| take(&mut b)).collect();
    assert!(b.is_empty(), "a row longer than its columns");
    row
}

fn parse_binary_row(packet: &[u8], columns: &[Column]) -> Vec<Cell> {
    let (nulls, mut b) = packet[1..].split_at((columns.len() + 7 + 2) / 8);
    let row = columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            if nulls[(i + 2) / 8] & (1 << ((i + 2) % 8)) != 0 {
                return None;
            }
            let fixed = match c.tp {
                mysql::TypeLonglong => {
                    let v = i64::from_le_bytes(b[..8].try_into().unwrap());
                    let unsigned = u32::from(c.flag) & mysql::UnsignedFlag as u32 != 0;
                    (
                        8,
                        if unsigned {
                            (v as u64).to_string()
                        } else {
                            v.to_string()
                        },
                    )
                }
                mysql::TypeLong => (
                    4,
                    i32::from_le_bytes(b[..4].try_into().unwrap()).to_string(),
                ),
                mysql::TypeDouble => (
                    8,
                    f64::from_le_bytes(b[..8].try_into().unwrap()).to_string(),
                ),
                mysql::TypeFloat => (
                    4,
                    f32::from_le_bytes(b[..4].try_into().unwrap()).to_string(),
                ),
                _ => return take(&mut b),
            };
            b = &b[fixed.0..];
            Some(fixed.1)
        })
        .collect();
    assert!(b.is_empty(), "a row longer than its columns");
    row
}
