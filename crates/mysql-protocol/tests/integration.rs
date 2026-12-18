//! End-to-end tests: a real server on a loopback port, driven by `mysql_async` (a real MySQL
//! client library) and by a minimal hand-written client for exact packet checks.

use std::net::SocketAddr;

use mysql_async::prelude::*;
use mysql_async::{Opts, OptsBuilder, Row};
use tidb_mysql_protocol::constants::{auth_plugin, capability::*, command, status};
use tidb_mysql_protocol::packet::PacketIo;
use tidb_mysql_protocol::{
    ColumnDef, ColumnType, ConnectionInfo, Credential, DateTime, Duration, Param, PreparedInfo,
    Response, ResultSet, Server, ServerConfig, SessionFactory, SessionHandler, SqlError, Value,
};
use tokio::net::{TcpListener, TcpStream};

const PASSWORD: &str = "s3cret";

struct Factory;

impl SessionFactory for Factory {
    type Session = Session;

    async fn lookup_user(&self, user: &str, _host: &str) -> Option<Credential> {
        match user {
            "root" => Some(Credential::native_from_password("")),
            "alice" => Some(Credential::native_from_password(PASSWORD)),
            _ => None,
        }
    }

    fn open_session(&self, info: &ConnectionInfo) -> Result<Session, SqlError> {
        Ok(Session {
            db: info.database.clone(),
            stmts: Default::default(),
            raw: Default::default(),
            in_txn: false,
        })
    }
}

struct Session {
    db: Option<String>,
    stmts: std::collections::HashMap<u32, String>,
    /// The raw parameter section of the last `COM_STMT_EXECUTE` (`execute_raw_params`).
    raw: tidb_mysql_protocol::RawParams,
    /// After `begin`, until `COM_RESET_CONNECTION`.
    in_txn: bool,
}

/// One row exercising most column types.
fn typed_result() -> ResultSet {
    let mut dec = ColumnDef::new("dec", ColumnType::NewDecimal);
    dec.decimals = 2;
    let mut dt = ColumnDef::new("dt", ColumnType::Datetime);
    dt.decimals = 6;
    ResultSet {
        columns: vec![
            ColumnDef::new("i", ColumnType::LongLong),
            ColumnDef::new("t", ColumnType::Tiny),
            ColumnDef::new("d", ColumnType::Double),
            ColumnDef::new("s", ColumnType::VarString),
            dec,
            dt,
            ColumnDef::new("day", ColumnType::Date),
            ColumnDef::new("tm", ColumnType::Duration),
            ColumnDef::new("n", ColumnType::LongLong),
        ],
        rows: vec![vec![
            Value::Int(-42),
            Value::Int(7),
            Value::Double(2.5),
            Value::from("héllo"),
            Value::Decimal("12.34".into()),
            Value::DateTime(DateTime {
                year: 2024,
                month: 2,
                day: 29,
                hour: 13,
                minute: 14,
                second: 15,
                microsecond: 123_456,
            }),
            Value::DateTime(DateTime::date(1999, 12, 31)),
            Value::Time(Duration {
                negative: true,
                hours: 25,
                minutes: 1,
                seconds: 2,
                microseconds: 0,
            }),
            Value::Null,
        ]],
        warnings: 0,
    }
}

impl SessionHandler for Session {
    async fn query(&mut self, sql: &str) -> Result<Response, SqlError> {
        match sql.trim().to_ascii_lowercase().as_str() {
            "select 1" => Ok(Response::ResultSet(ResultSet {
                columns: vec![ColumnDef::new("1", ColumnType::LongLong)],
                rows: vec![vec![Value::Int(1)]],
                warnings: 0,
            })),
            "select many" => Ok(Response::ResultSet(ResultSet {
                columns: vec![ColumnDef::new("n", ColumnType::LongLong)],
                rows: (0..1000).map(|i| vec![Value::Int(i)]).collect(),
                warnings: 0,
            })),
            "select big" => Ok(Response::ResultSet(ResultSet {
                columns: vec![ColumnDef::new("b", ColumnType::LongBlob)],
                // Larger than one 16 MiB packet.
                rows: vec![vec![Value::Bytes(vec![b'x'; (1 << 24) + 100])]],
                warnings: 0,
            })),
            "select types" => Ok(Response::ResultSet(typed_result())),
            "select database()" => Ok(Response::ResultSet(ResultSet {
                columns: vec![ColumnDef::new("database()", ColumnType::VarString)],
                rows: vec![vec![self.db.clone().map_or(Value::Null, Value::from)]],
                warnings: 0,
            })),
            "set names utf8mb4" => Ok(Response::ok()),
            "begin" => {
                self.in_txn = true;
                Ok(Response::ok())
            }
            "commit" => {
                self.in_txn = false;
                Ok(Response::ok())
            }
            // Sent by mysql_async right after connecting.
            "select @@max_allowed_packet,@@wait_timeout" => Ok(Response::ResultSet(ResultSet {
                columns: vec![
                    ColumnDef::new("@@max_allowed_packet", ColumnType::LongLong),
                    ColumnDef::new("@@wait_timeout", ColumnType::LongLong),
                ],
                rows: vec![vec![Value::Int(64 << 20), Value::Int(28800)]],
                warnings: 0,
            })),
            _ => Err(SqlError::not_supported(sql)),
        }
    }

    async fn prepare(&mut self, stmt_id: u32, sql: &str) -> Result<PreparedInfo, SqlError> {
        let lower = sql.trim().to_ascii_lowercase();
        let param_count = lower.matches('?').count() as u16;
        if !lower.starts_with("select") {
            return Err(SqlError::not_supported(sql));
        }
        self.stmts.insert(stmt_id, lower);
        Ok(PreparedInfo {
            param_count,
            columns: vec![],
            ..Default::default()
        })
    }

    async fn execute(&mut self, stmt_id: u32, params: Vec<Param>) -> Result<Response, SqlError> {
        let sql = self
            .stmts
            .get(&stmt_id)
            .ok_or_else(|| SqlError::unknown_stmt(stmt_id, "execute"))?;
        if sql == "select types" {
            return Ok(Response::ResultSet(typed_result()));
        }
        if sql == "select raw ?" {
            // The raw parameter section the new stack decodes (types, then values).
            return Ok(Response::ResultSet(ResultSet {
                columns: vec![
                    ColumnDef::new("types", ColumnType::VarString),
                    ColumnDef::new("values", ColumnType::VarString),
                ],
                rows: vec![vec![
                    Value::Bytes(self.raw.param_types.clone()),
                    Value::Bytes(self.raw.param_values.clone()),
                ]],
                warnings: 0,
            }));
        }
        // Echo the parameters, one column each, typed after the value.
        let columns = params
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let ty = match &p.value {
                    Value::Null => ColumnType::Null,
                    Value::Int(_) | Value::UInt(_) => ColumnType::LongLong,
                    Value::Float(_) => ColumnType::Float,
                    Value::Double(_) => ColumnType::Double,
                    Value::Decimal(_) => ColumnType::NewDecimal,
                    Value::Bytes(_) => ColumnType::VarString,
                    Value::DateTime(_) => ColumnType::Datetime,
                    Value::Time(_) => ColumnType::Duration,
                };
                let mut c = ColumnDef::new(format!("p{i}"), ty);
                if matches!(p.value, Value::UInt(_)) {
                    c.flags |= tidb_mysql_protocol::constants::column_flag::UNSIGNED;
                }
                c
            })
            .collect();
        Ok(Response::ResultSet(ResultSet {
            columns,
            rows: vec![params.into_iter().map(|p| p.value).collect()],
            warnings: 0,
        }))
    }

    fn execute_raw_params(&mut self, _stmt_id: u32, raw: tidb_mysql_protocol::RawParams) {
        self.raw = raw;
    }

    fn close(&mut self, stmt_id: u32) {
        self.stmts.remove(&stmt_id);
    }

    fn status_flags(&self) -> u16 {
        if self.in_txn {
            status::AUTOCOMMIT | status::IN_TRANS
        } else {
            status::AUTOCOMMIT
        }
    }

    async fn reset_connection(&mut self) -> Result<(), SqlError> {
        // Like a new session: no transaction, no prepared statements.
        assert!(
            self.stmts.is_empty(),
            "statements are closed before the reset"
        );
        self.in_txn = false;
        Ok(())
    }

    async fn use_db(&mut self, db: &str) -> Result<(), SqlError> {
        if db == "missing" {
            return Err(SqlError::bad_db(db));
        }
        self.db = Some(db.to_string());
        Ok(())
    }
}

async fn start(config: ServerConfig) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::new(config, Factory)
            .serve(listener, std::future::pending())
            .await
            .unwrap();
    });
    addr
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

fn sha2_config() -> ServerConfig {
    ServerConfig {
        default_auth_plugin: auth_plugin::CACHING_SHA2_PASSWORD.into(),
        ..ServerConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn text_query_and_ping() {
    let addr = start(ServerConfig::default()).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    let v: Option<i64> = conn.query_first("select 1").await.unwrap();
    assert_eq!(v, Some(1));
    let n: Vec<i64> = conn.query("select many").await.unwrap();
    assert_eq!(n, (0..1000).collect::<Vec<_>>());
    conn.ping().await.unwrap();
    assert_eq!(conn.server_version(), (8, 0, 11));
    conn.disconnect().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn text_protocol_types() {
    let addr = start(ServerConfig::default()).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    let row: Row = conn.query_first("select types").await.unwrap().unwrap();
    check_typed_row(row);
}

#[tokio::test(flavor = "multi_thread")]
async fn binary_protocol_types() {
    let addr = start(ServerConfig::default()).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    let row: Row = conn.exec_first("select types", ()).await.unwrap().unwrap();
    check_typed_row(row);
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
        (-42, 7, 2.5, "héllo", "12.34")
    );
    assert_eq!(dt, "'2024-02-29 13:14:15.123456'");
    assert!(
        day == "'1999-12-31'" || day == "'1999-12-31 00:00:00'",
        "{day}"
    );
    match tm {
        // Text protocol: the TIME as text.
        mysql_async::Value::Bytes(b) => assert_eq!(b, b"-25:01:02"),
        // Binary protocol: negative, 1 day, 1 hour, 1 minute, 2 seconds.
        mysql_async::Value::Time(neg, days, h, m, s, us) => {
            assert_eq!((neg, days, h, m, s, us), (true, 1, 1, 1, 2, 0))
        }
        other => panic!("unexpected TIME {other:?}"),
    }
    assert_eq!(n, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_statement_params() {
    let addr = start(ServerConfig::default()).await;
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
    assert_eq!(v, Some((None, "x".to_string(), -3)));
    // A reused prepared statement: later executes may omit the parameter types.
    let stmt = conn.prep("SELECT ?").await.unwrap();
    for i in 0..20i64 {
        let v: Option<i64> = conn.exec_first(&stmt, (i,)).await.unwrap();
        assert_eq!(v, Some(i));
    }
    conn.close(stmt).await.unwrap();
    // Prepare errors come back as SQL errors and the connection stays usable.
    let err = conn.prep("DELETE FROM t").await.unwrap_err();
    match err {
        mysql_async::Error::Server(e) => assert_eq!((e.code, e.state.as_str()), (1235, "42000")),
        other => panic!("unexpected {other:?}"),
    }
    let v: Option<i64> = conn.query_first("select 1").await.unwrap();
    assert_eq!(v, Some(1));
}

/// The raw parameter section handed to the session (`execute_raw_params`, read by the new
/// stack's `parseBinaryParams`) carries the parameter values the client sent, for the first
/// execute (with types) and a later one (types omitted, kept from the first); the PoC's own
/// decoding of the same bytes still works.
#[tokio::test(flavor = "multi_thread")]
async fn raw_params_carry_the_values() {
    let addr = start(ServerConfig::default()).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    let stmt = conn.prep("SELECT raw ?").await.unwrap();
    for i in [42i64, -7] {
        let v: Option<(Vec<u8>, Vec<u8>)> = conn.exec_first(&stmt, (i,)).await.unwrap();
        let (types, values) = v.unwrap();
        assert_eq!(types, [8, 0], "LONGLONG, signed");
        assert_eq!(values, i.to_le_bytes(), "{i}");
    }
    conn.close(stmt).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn large_result_packet_is_split() {
    let addr = start(ServerConfig::default()).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    let v: Option<Vec<u8>> = conn.query_first("select big").await.unwrap();
    let v = v.unwrap();
    assert_eq!(v.len(), (1 << 24) + 100);
    assert!(v.iter().all(|&b| b == b'x'));
}

#[tokio::test(flavor = "multi_thread")]
async fn native_password_auth() {
    let addr = start(ServerConfig::default()).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "alice", Some(PASSWORD), Some("db1")))
        .await
        .unwrap();
    let v: Option<String> = conn.query_first("select database()").await.unwrap();
    assert_eq!(v.as_deref(), Some("db1"));
    conn.disconnect().await.unwrap();

    for (user, pass) in [
        ("alice", Some("wrong")),
        ("alice", None),
        ("bob", Some(PASSWORD)),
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
            other => panic!(
                "expected access denied for {user}, got {:?}",
                other.map(|_| ())
            ),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn caching_sha2_client_is_switched_to_native() {
    // The server advertises caching_sha2_password, so the client answers with a SHA-256
    // scramble; the server must switch it to mysql_native_password.
    let addr = start(sha2_config()).await;
    let mut conn = mysql_async::Conn::new(opts(addr, "alice", Some(PASSWORD), None))
        .await
        .unwrap();
    let v: Option<i64> = conn.query_first("select 1").await.unwrap();
    assert_eq!(v, Some(1));
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    let v: Option<i64> = conn.exec_first("SELECT ?", (5,)).await.unwrap();
    assert_eq!(v, Some(5));
    let err = mysql_async::Conn::new(opts(addr, "alice", Some("nope"), None))
        .await
        .unwrap_err();
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1045),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_default_db_and_init_db() {
    let addr = start(ServerConfig::default()).await;
    let err = mysql_async::Conn::new(opts(addr, "root", None, Some("missing")))
        .await
        .unwrap_err();
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1049),
        "{err:?}"
    );
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    conn.reset().await.unwrap();
    let v: Option<i64> = conn.query_first("select 1").await.unwrap();
    assert_eq!(v, Some(1));
}

// ---------------------------------------------------------------------------------------------
// Minimal raw client, to check exact packet sequences with and without CLIENT_DEPRECATE_EOF.

struct Raw {
    io: PacketIo<TcpStream>,
}

impl Raw {
    async fn connect(
        addr: SocketAddr,
        caps: u32,
        user: &str,
        password: &str,
        plugin: &str,
    ) -> (Self, Vec<u8>) {
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut io = PacketIo::new(stream, 1 << 30);
        let hs = io.read_packet().await.unwrap();
        assert_eq!(hs[0], 10);
        // Salt: 8 bytes after version + conn id, 12 more after the reserved bytes.
        let ver_end = hs.iter().position(|&b| b == 0).unwrap();
        let p = ver_end + 1 + 4;
        let mut salt = hs[p..p + 8].to_vec();
        let p2 = p + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
        salt.extend_from_slice(&hs[p2..p2 + 12]);
        let scramble =
            tidb_mysql_protocol::auth::native_password_scramble(password.as_bytes(), &salt);
        let resp = tidb_mysql_protocol::handshake::encode_handshake_response(
            caps, user, &scramble, None, plugin,
        );
        io.write_packet(&resp).await.unwrap();
        io.flush().await.unwrap();
        let reply = io.read_packet().await.unwrap();
        (Raw { io }, reply)
    }

    async fn command(&mut self, cmd: u8, body: &[u8]) {
        self.io.reset_sequence();
        let mut p = vec![cmd];
        p.extend_from_slice(body);
        self.io.write_packet(&p).await.unwrap();
        self.io.flush().await.unwrap();
    }

    async fn read(&mut self) -> Vec<u8> {
        self.io.read_packet().await.unwrap()
    }
}

const BASE_CAPS: u32 =
    CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH | CLIENT_LONG_PASSWORD;

fn is_eof(p: &[u8]) -> bool {
    p[0] == 0xfe && p.len() == 5
}

fn is_ok_eof(p: &[u8]) -> bool {
    p[0] == 0xfe && p.len() == 7
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_without_deprecate_eof() {
    let addr = start(ServerConfig::default()).await;
    let (mut c, ok) = Raw::connect(
        addr,
        BASE_CAPS,
        "alice",
        PASSWORD,
        auth_plugin::MYSQL_NATIVE_PASSWORD,
    )
    .await;
    // OK, affected 0, insert id 0, status AUTOCOMMIT, warnings 0.
    assert_eq!(ok, [0, 0, 0, 2, 0, 0, 0]);

    c.command(command::QUERY, b"select 1").await;
    assert_eq!(c.read().await, [1]); // column count
    let col = c.read().await;
    assert_eq!(&col[..4], b"\x03def");
    let eof = c.read().await;
    assert!(is_eof(&eof), "{eof:?}");
    assert_eq!(&eof[3..5], &status::AUTOCOMMIT.to_le_bytes());
    assert_eq!(c.read().await, [1, b'1']);
    assert!(is_eof(&c.read().await));

    // Prepare "SELECT ?, ?": stmt ok, 2 param defs + EOF, no columns.
    c.command(command::STMT_PREPARE, b"SELECT ?, ?").await;
    let ok = c.read().await;
    assert_eq!(ok[0], 0);
    let stmt_id = u32::from_le_bytes([ok[1], ok[2], ok[3], ok[4]]);
    assert_eq!(&ok[5..], &[0, 0, 2, 0, 0, 0, 0]);
    for _ in 0..2 {
        let def = c.read().await;
        assert_eq!(def[def.len() - 6], ColumnType::Blob as u8);
    }
    assert!(is_eof(&c.read().await));

    // Execute with a NULL and a LONGLONG.
    let mut body = stmt_id.to_le_bytes().to_vec();
    body.push(0); // flags
    body.extend_from_slice(&1u32.to_le_bytes());
    body.push(0b01); // null bitmap: param 0 is NULL
    body.push(1); // new params bound
    body.extend_from_slice(&[ColumnType::Null as u8, 0, ColumnType::LongLong as u8, 0]);
    body.extend_from_slice(&99i64.to_le_bytes());
    c.command(command::STMT_EXECUTE, &body).await;
    assert_eq!(c.read().await, [2]);
    c.read().await;
    c.read().await;
    assert!(is_eof(&c.read().await));
    let row = c.read().await;
    // 0x00 header, 1 bitmap byte with column 0 -> bit 2, then 99 as 8 bytes.
    let mut expected = vec![0, 0b100];
    expected.extend_from_slice(&99i64.to_le_bytes());
    assert_eq!(row, expected);
    assert!(is_eof(&c.read().await));

    // Re-execute without types (new-params-bound = 0) and with long data for param 1.
    let mut ld = stmt_id.to_le_bytes().to_vec();
    ld.extend_from_slice(&1u16.to_le_bytes());
    ld.extend_from_slice(b"long");
    c.command(command::STMT_SEND_LONG_DATA, &ld).await; // no response
    let mut body = stmt_id.to_le_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(&1u32.to_le_bytes());
    body.push(0b01);
    body.push(0);
    c.command(command::STMT_EXECUTE, &body).await;
    assert_eq!(c.read().await, [2]);
    c.read().await;
    let col1 = c.read().await;
    assert_eq!(col1[col1.len() - 6], ColumnType::VarString as u8);
    assert!(is_eof(&c.read().await));
    assert_eq!(c.read().await, [0, 0b100, 4, b'l', b'o', b'n', b'g']);
    assert!(is_eof(&c.read().await));

    // COM_STMT_RESET drops the long data (VS1 plan §4.7: the protocol layer owns it for
    // both engines): the same execute now sends the bound NULL of param 1.
    c.command(command::STMT_SEND_LONG_DATA, &ld).await; // no response
    c.command(command::STMT_RESET, &stmt_id.to_le_bytes()).await;
    assert_eq!(c.read().await, [0, 0, 0, 2, 0, 0, 0]);
    let mut body = stmt_id.to_le_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(&1u32.to_le_bytes());
    body.push(0b11); // both NULL
    body.push(0);
    c.command(command::STMT_EXECUTE, &body).await;
    assert_eq!(c.read().await, [2]);
    c.read().await;
    c.read().await;
    assert!(is_eof(&c.read().await));
    assert_eq!(c.read().await, [0, 0b1100]);
    assert!(is_eof(&c.read().await));

    // COM_STMT_FETCH: no cursor is ever opened (cursor EXECUTEs run on the PoC, which
    // answers FETCH like this): 1235.
    let mut fetch = stmt_id.to_le_bytes().to_vec();
    fetch.extend_from_slice(&1u32.to_le_bytes());
    c.command(command::STMT_FETCH, &fetch).await;
    let err = c.read().await;
    assert_eq!(err[0], 0xff);
    assert_eq!(u16::from_le_bytes([err[1], err[2]]), 1235);

    // Unknown statement -> ERR 1243; unknown command -> ERR 1105.
    c.command(command::STMT_RESET, &999u32.to_le_bytes()).await;
    let err = c.read().await;
    assert_eq!(err[0], 0xff);
    assert_eq!(u16::from_le_bytes([err[1], err[2]]), 1243);
    c.command(command::SLEEP, &[]).await;
    let err = c.read().await;
    assert_eq!(&err[..9], b"\xff\x51\x04#HY000");
    assert_eq!(&err[9..], b"command 0 not supported now");

    c.command(command::STMT_CLOSE, &stmt_id.to_le_bytes()).await; // no response
    c.command(command::PING, &[]).await;
    assert_eq!(c.read().await, [0, 0, 0, 2, 0, 0, 0]);
    c.command(command::QUIT, &[]).await;
}

/// `COM_RESET_CONNECTION` (Go's `handleResetConnection`): the open statements are closed,
/// the session is reset, and the OK packet carries the reset session's status flags, so a
/// transaction's `SERVER_STATUS_IN_TRANS` is gone on the wire (#547). The OK packet of a
/// statement in a transaction carries it.
#[tokio::test(flavor = "multi_thread")]
async fn reset_connection_resets_the_session_status() {
    let addr = start(ServerConfig::default()).await;
    let (mut c, ok) = Raw::connect(
        addr,
        BASE_CAPS,
        "alice",
        PASSWORD,
        auth_plugin::MYSQL_NATIVE_PASSWORD,
    )
    .await;
    assert_eq!(ok, [0, 0, 0, 2, 0, 0, 0]);
    c.command(command::STMT_PREPARE, b"SELECT ?").await;
    assert_eq!(c.read().await[0], 0);
    let _param = c.read().await;
    assert!(is_eof(&c.read().await));
    c.command(command::QUERY, b"begin").await;
    // OK, status AUTOCOMMIT | IN_TRANS.
    assert_eq!(c.read().await, [0, 0, 0, 3, 0, 0, 0]);
    c.command(command::RESET_CONNECTION, b"").await;
    assert_eq!(c.read().await, [0, 0, 0, 2, 0, 0, 0]);
    c.command(command::QUERY, b"select 1").await;
    assert_eq!(c.read().await, [1]);
    let _col = c.read().await;
    let eof = c.read().await;
    assert_eq!(&eof[3..5], &status::AUTOCOMMIT.to_le_bytes());
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_with_deprecate_eof() {
    let addr = start(ServerConfig::default()).await;
    let caps = BASE_CAPS | CLIENT_DEPRECATE_EOF;
    let (mut c, ok) =
        Raw::connect(addr, caps, "root", "", auth_plugin::MYSQL_NATIVE_PASSWORD).await;
    assert_eq!(ok[0], 0);

    c.command(command::QUERY, b"select 1").await;
    assert_eq!(c.read().await, [1]);
    c.read().await; // column def, no EOF after it
    assert_eq!(c.read().await, [1, b'1']);
    let end = c.read().await;
    assert!(is_ok_eof(&end), "{end:?}");
    assert_eq!(end, [0xfe, 0, 0, 2, 0, 0, 0]);

    c.command(command::STMT_PREPARE, b"SELECT ?").await;
    let ok = c.read().await;
    assert_eq!(&ok[5..9], &[0, 0, 1, 0]);
    c.read().await; // param def, no EOF
    // The next packet must be the response to the next command.
    c.command(command::PING, &[]).await;
    assert_eq!(c.read().await, [0, 0, 0, 2, 0, 0, 0]);

    // Errors carry SQLSTATE.
    c.command(command::QUERY, b"select nope").await;
    let err = c.read().await;
    assert_eq!(&err[..9], b"\xff\xd3\x04#42000");
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_auth_switch_from_caching_sha2() {
    let addr = start(sha2_config()).await;
    let stream = TcpStream::connect(addr).await.unwrap();
    let mut io = PacketIo::new(stream, 1 << 30);
    let hs = io.read_packet().await.unwrap();
    assert!(hs.ends_with(b"caching_sha2_password\0"));
    let resp = tidb_mysql_protocol::handshake::encode_handshake_response(
        BASE_CAPS,
        "alice",
        &[0xaa; 32],
        None,
        auth_plugin::CACHING_SHA2_PASSWORD,
    );
    io.write_packet(&resp).await.unwrap();
    io.flush().await.unwrap();
    let switch = io.read_packet().await.unwrap();
    assert_eq!(io.sequence(), 3);
    assert_eq!(switch[0], 0xfe);
    assert_eq!(&switch[1..23], b"mysql_native_password\0");
    let salt = &switch[23..43];
    let scramble = tidb_mysql_protocol::auth::native_password_scramble(PASSWORD.as_bytes(), salt);
    io.write_packet(&scramble).await.unwrap();
    io.flush().await.unwrap();
    let ok = io.read_packet().await.unwrap();
    assert_eq!(ok, [0, 0, 0, 2, 0, 0, 0]);
    assert_eq!(io.sequence(), 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn client_disconnect_mid_session_is_harmless() {
    let addr = start(ServerConfig::default()).await;
    for _ in 0..20 {
        let (c, _) = Raw::connect(
            addr,
            BASE_CAPS,
            "root",
            "",
            auth_plugin::MYSQL_NATIVE_PASSWORD,
        )
        .await;
        drop(c);
        // Truncated packet header, then hang up.
        let mut s = TcpStream::connect(addr).await.unwrap();
        tokio::io::AsyncWriteExt::write_all(&mut s, &[1, 0])
            .await
            .unwrap();
        drop(s);
    }
    let mut conn = mysql_async::Conn::new(opts(addr, "root", None, None))
        .await
        .unwrap();
    let v: Option<i64> = conn.query_first("select 1").await.unwrap();
    assert_eq!(v, Some(1));
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_native_client_with_sha2_server_is_switched() {
    // `mysql --default-auth=mysql_native_password` against a server advertising
    // caching_sha2_password sends the native plugin name with empty auth data; the server must
    // send an AuthSwitchRequest (TiDB: cc.authPlugin != resp.AuthPlugin).
    let addr = start(sha2_config()).await;
    let stream = TcpStream::connect(addr).await.unwrap();
    let mut io = PacketIo::new(stream, 1 << 30);
    io.read_packet().await.unwrap();
    let resp = tidb_mysql_protocol::handshake::encode_handshake_response(
        BASE_CAPS,
        "alice",
        &[],
        None,
        auth_plugin::MYSQL_NATIVE_PASSWORD,
    );
    io.write_packet(&resp).await.unwrap();
    io.flush().await.unwrap();
    let switch = io.read_packet().await.unwrap();
    assert_eq!(&switch[..23], b"\xfemysql_native_password\0");
    let scramble =
        tidb_mysql_protocol::auth::native_password_scramble(PASSWORD.as_bytes(), &switch[23..43]);
    io.write_packet(&scramble).await.unwrap();
    io.flush().await.unwrap();
    assert_eq!(io.read_packet().await.unwrap(), [0, 0, 0, 2, 0, 0, 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn account_locked_returns_3118_after_password_check() {
    struct LockedFactory;
    struct BoundSession {
        bound: String,
    }
    impl SessionFactory for LockedFactory {
        type Session = BoundSession;

        async fn lookup_user(&self, _user: &str, _host: &str) -> Option<Credential> {
            None
        }

        async fn lookup_account(
            &self,
            user: &str,
            _host: &str,
        ) -> Option<tidb_mysql_protocol::AccountAuth> {
            match user {
                "u_locked" => Some(tidb_mysql_protocol::AccountAuth {
                    credential: Credential::native_from_password(PASSWORD),
                    auth_user: Some("u_locked".to_owned()),
                    auth_host: Some("127.0.%".to_owned()),
                    account_locked: true,
                    password_expired: false,
                }),
                "u_ok" => Some(tidb_mysql_protocol::AccountAuth {
                    credential: Credential::native_from_password(PASSWORD),
                    auth_user: Some("u_ok".to_owned()),
                    auth_host: Some("127.0.%".to_owned()),
                    account_locked: false,
                    password_expired: false,
                }),
                _ => None,
            }
        }

        fn open_session(&self, info: &ConnectionInfo) -> Result<BoundSession, SqlError> {
            let au = info
                .auth_user
                .as_deref()
                .ok_or_else(|| SqlError::access_denied(&info.user, "127.0.0.1", false))?;
            let ah = info
                .auth_host
                .as_deref()
                .ok_or_else(|| SqlError::access_denied(&info.user, "127.0.0.1", false))?;
            Ok(BoundSession {
                bound: format!("{au}@{ah}"),
            })
        }
    }
    impl SessionHandler for BoundSession {
        async fn query(&mut self, sql: &str) -> Result<Response, SqlError> {
            match sql.trim().to_ascii_lowercase().as_str() {
                "select @@max_allowed_packet,@@wait_timeout" => {
                    Ok(Response::ResultSet(ResultSet {
                        columns: vec![
                            ColumnDef::new("@@max_allowed_packet", ColumnType::LongLong),
                            ColumnDef::new("@@wait_timeout", ColumnType::LongLong),
                        ],
                        rows: vec![vec![Value::Int(64 << 20), Value::Int(28800)]],
                        warnings: 0,
                    }))
                }
                _ => Ok(Response::ResultSet(ResultSet {
                    columns: vec![ColumnDef::new("cu", ColumnType::VarString)],
                    rows: vec![vec![Value::from(self.bound.as_str())]],
                    warnings: 0,
                })),
            }
        }

        async fn prepare(&mut self, _stmt_id: u32, _sql: &str) -> Result<PreparedInfo, SqlError> {
            Err(SqlError::not_supported("prepare"))
        }

        async fn execute(
            &mut self,
            _stmt_id: u32,
            _params: Vec<Param>,
        ) -> Result<Response, SqlError> {
            Err(SqlError::not_supported("execute"))
        }

        fn close(&mut self, _stmt_id: u32) {}

        async fn use_db(&mut self, _db: &str) -> Result<(), SqlError> {
            Ok(())
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::new(ServerConfig::default(), LockedFactory)
            .serve(listener, std::future::pending())
            .await
            .unwrap();
    });

    // Locked account + valid password -> 3118 (HY000) matching Go TiDB's ConnectionVerification.
    match mysql_async::Conn::new(opts(addr, "u_locked", Some(PASSWORD), None)).await {
        Err(mysql_async::Error::Server(e)) => {
            assert_eq!((e.code, e.state.as_str()), (3118, "HY000"));
            assert_eq!(
                e.message,
                "Access denied for user 'u_locked'@'127.0.0.1'. Account is locked."
            );
        }
        other => panic!(
            "expected 3118 for locked account, got {:?}",
            other.map(|_| ())
        ),
    }

    // Locked account + wrong password -> 1045 (28000) (password checked before lock status).
    match mysql_async::Conn::new(opts(addr, "u_locked", Some("wrong"), None)).await {
        Err(mysql_async::Error::Server(e)) => {
            assert_eq!((e.code, e.state.as_str()), (1045, "28000"));
        }
        other => panic!(
            "expected 1045 for wrong password, got {:?}",
            other.map(|_| ())
        ),
    }

    // Unlocked account -> succeeds and receives the exact matched (auth_user, auth_host).
    let mut conn = mysql_async::Conn::new(opts(addr, "u_ok", Some(PASSWORD), None))
        .await
        .unwrap();
    let cu: Option<String> = conn.query_first("SELECT CURRENT_USER()").await.unwrap();
    assert_eq!(cu.as_deref(), Some("u_ok@127.0.%"));
    conn.disconnect().await.unwrap();
}

/// Match Go graceful shutdown order (`cmd/tidb-server/main.go:327-334`, #570):
/// once `shutdown` fires while an explicit transaction is draining, the TCP listen socket is
/// dropped immediately (refusing new connections), and `Server::serve` does not return until
/// the active transaction finishes so post-`serve` cleanup runs strictly after drain.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_drops_listener_immediately_and_waits_for_in_txn_drain() {
    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration as StdDuration;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let post_serve_ran = Arc::new(AtomicBool::new(false));
    let post_serve_flag = Arc::clone(&post_serve_ran);
    let config = ServerConfig {
        drain_wait: StdDuration::from_secs(5),
        cancel_wait: StdDuration::from_secs(1),
        ..ServerConfig::default()
    };
    let server_task = tokio::spawn(async move {
        Server::new(config, Factory)
            .serve(listener, async move {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
        post_serve_flag.store(true, Ordering::SeqCst);
    });

    // Open a client and enter an explicit transaction so `needs_drain_wait()` is true.
    let (mut c, ok) = Raw::connect(
        addr,
        BASE_CAPS,
        "root",
        "",
        auth_plugin::MYSQL_NATIVE_PASSWORD,
    )
    .await;
    assert_eq!(ok[0], 0);
    c.command(command::QUERY, b"begin").await;
    assert_eq!(c.read().await, [0, 0, 0, 3, 0, 0, 0]);

    // Trigger graceful shutdown while the transaction is still open.
    stop_tx.send(()).unwrap();

    // 1. New TCP connections must be refused immediately once `drop(listener)` executes,
    //    before the active transaction finishes draining.
    let deadline = tokio::time::Instant::now() + StdDuration::from_secs(2);
    loop {
        match TcpStream::connect(addr).await {
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => break,
            // A connect racing with `drop(listener)` can be accepted into the backlog and
            // immediately reset by the kernel when the listen fd closes.
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {}
            Err(e) => panic!("unexpected connect error during drain: {e}"),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "listener stayed open after shutdown"
        );
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }

    // 2. While the transaction remains open, `Server::serve` must still be draining and
    //    post-`serve` cleanup (cluster lease / server_id release) must not have run.
    tokio::time::sleep(StdDuration::from_millis(150)).await;
    assert!(
        !server_task.is_finished(),
        "Server::serve returned before active transaction finished"
    );
    assert!(
        !post_serve_ran.load(Ordering::SeqCst),
        "post-serve cleanup ran before drain completed"
    );
    let err = TcpStream::connect(addr).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);

    // The in-flight transaction can still run queries and commit cleanly during drain.
    c.command(command::QUERY, b"select 1").await;
    assert_eq!(c.read().await, [1]);
    let _col = c.read().await;
    assert!(is_eof(&c.read().await));
    assert_eq!(c.read().await, [1, b'1']);
    assert!(is_eof(&c.read().await));

    c.command(command::QUERY, b"commit").await;
    assert_eq!(c.read().await, [0, 0, 0, 2, 0, 0, 0]);

    // 3. Once the transaction finishes, drain completes promptly and post-`serve` cleanup runs.
    tokio::time::timeout(StdDuration::from_secs(2), server_task)
        .await
        .expect("Server::serve did not finish promptly after COMMIT")
        .unwrap();
    assert!(post_serve_ran.load(Ordering::SeqCst));
}

/// When an active transaction does not finish before `drain_wait` expires, `Server::serve`
/// refuses new connections immediately, waits the full `drain_wait` window, kills remaining
/// connections, and only then returns so post-`serve` cleanup runs strictly afterwards (#570).
#[tokio::test(flavor = "current_thread")]
async fn shutdown_waits_full_drain_wait_before_post_serve_cleanup() {
    use std::io;
    use std::sync::{Arc, Mutex};
    use std::time::Duration as StdDuration;

    struct TrackedFactory {
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    struct TrackedSession {
        inner: Session,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Drop for TrackedSession {
        fn drop(&mut self) {
            self.events.lock().unwrap().push("session_dropped");
        }
    }

    impl SessionFactory for TrackedFactory {
        type Session = TrackedSession;

        async fn lookup_user(&self, user: &str, host: &str) -> Option<Credential> {
            Factory.lookup_user(user, host).await
        }

        fn open_session(&self, info: &ConnectionInfo) -> Result<TrackedSession, SqlError> {
            Ok(TrackedSession {
                inner: Factory.open_session(info)?,
                events: Arc::clone(&self.events),
            })
        }
    }

    impl SessionHandler for TrackedSession {
        async fn query(&mut self, sql: &str) -> Result<Response, SqlError> {
            self.inner.query(sql).await
        }

        async fn prepare(&mut self, stmt_id: u32, sql: &str) -> Result<PreparedInfo, SqlError> {
            self.inner.prepare(stmt_id, sql).await
        }

        async fn execute(
            &mut self,
            stmt_id: u32,
            params: Vec<Param>,
        ) -> Result<Response, SqlError> {
            self.inner.execute(stmt_id, params).await
        }

        fn close(&mut self, stmt_id: u32) {
            self.inner.close(stmt_id);
        }

        async fn use_db(&mut self, db: &str) -> Result<(), SqlError> {
            self.inner.use_db(db).await
        }

        async fn reset_connection(&mut self) -> Result<(), SqlError> {
            self.inner.reset_connection().await
        }

        fn status_flags(&self) -> u16 {
            self.inner.status_flags()
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let drain_wait = StdDuration::from_secs(60);
    let config = ServerConfig {
        drain_wait,
        cancel_wait: StdDuration::from_secs(5),
        ..ServerConfig::default()
    };
    let factory = TrackedFactory {
        events: Arc::clone(&events),
    };
    let post_serve_events = Arc::clone(&events);
    let server_task = tokio::spawn(async move {
        Server::new(config, factory)
            .serve(listener, async move {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
        post_serve_events.lock().unwrap().push("post_serve_cleanup");
    });

    // Establish the connection and enter an explicit transaction on real I/O before pausing time.
    let (mut c, ok) = Raw::connect(
        addr,
        BASE_CAPS,
        "root",
        "",
        auth_plugin::MYSQL_NATIVE_PASSWORD,
    )
    .await;
    assert_eq!(ok[0], 0);
    c.command(command::QUERY, b"begin").await;
    assert_eq!(c.read().await, [0, 0, 0, 3, 0, 0, 0]);

    // Pause Tokio's timer wheel so virtual `drain_wait` is driven solely by explicit advances,
    // eliminating wall-clock scheduling races between shutdown, connect refusal, and cleanup.
    tokio::time::pause();
    let drain_start = tokio::time::Instant::now();
    stop_tx.send(()).unwrap();
    tokio::task::yield_now().await;

    // 1. New connections are refused immediately while the transaction is still open.
    for attempt in 0..200 {
        match TcpStream::connect(addr).await {
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => break,
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {}
            Err(e) => panic!("unexpected connect error during drain: {e}"),
        }
        assert!(attempt < 199, "listener stayed open after shutdown");
        tokio::task::yield_now().await;
    }
    events.lock().unwrap().push("conn_refused");

    // 2. Just before the full `drain_wait` window expires, the active session must still be alive
    //    and post-serve cleanup must not have run.
    let before_expiry = drain_start + drain_wait - StdDuration::from_millis(50);
    let now = tokio::time::Instant::now();
    assert!(
        now < before_expiry,
        "virtual clock advanced unexpectedly past drain_wait before refusal check"
    );
    tokio::time::advance(before_expiry - now).await;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert!(
        !server_task.is_finished(),
        "Server::serve returned before full drain_wait expired"
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec!["conn_refused"],
        "session kill and post-serve cleanup must wait for full drain_wait"
    );

    // 3. Advancing past `drain_wait` kills the remaining connection and only then returns so
    //    post-serve cleanup runs strictly afterwards.
    tokio::time::advance(StdDuration::from_millis(100)).await;
    tokio::time::timeout(StdDuration::from_secs(5), server_task)
        .await
        .expect("Server::serve did not finish after drain_wait expired")
        .unwrap();
    assert_eq!(
        *events.lock().unwrap(),
        vec!["conn_refused", "session_dropped", "post_serve_cleanup"],
    );
    drop(c);
}
