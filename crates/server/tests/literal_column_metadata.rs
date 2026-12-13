//! Result-column metadata of literal select fields, end to end over `ClientConn` and
//! `TiDBContext`: every field of each column definition packet (name, org name, table, org
//! table, schema, charset, length, type, flags, decimals) equals what a Go v8.5.8 server sends
//! for the same statement on the text protocol. The expected values were read from a v8.5.8
//! server with a MySQL client (`tests/integrationtest` statements `executor/executor:3`,
//! `expression/builtin:491` and `:492`, `select:93` for the length; `executor/executor:1673`
//! to `:1719`, `expression/builtin:963`, `select:94` to `:96` and `:104` for the name).
//!
//! Go computes the length in `ConvertColumnInfo` (`pkg/server/internal/column/convert.go:43-72`,
//! one more for the sign of a decimal and one for its point, the flen times the charset's
//! `Maxlen` for strings) from the field type the planner inferred: a `_utf8` literal gets
//! `utf8`'s `Maxlen` of 3 from its own charset, not 4, and a negated decimal gets
//! `unaryMinus`'s `argFlen + 1` (`pkg/expression/builtin_op.go:1002`).

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::{Error, mysql};
use tidb_infoschema::infoschema_v2::new_data;
use tidb_infoschema::new_builder;
use tidb_kv::context::Context;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, Retriever, Snapshot, Storage,
    Transaction, TxnOption, ValueEntry,
};
use tidb_kv::version::Version;
use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::ClientConn;
use tidb_server::driver_tidb::{GlobalVarsFactory, TiDBDriver};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_types::field_type::new_field_type;
use tokio::io::AsyncReadExt;

// ---------------------------------------------------------------------------
// TiDBContext harness (as in protocol_error_parity.rs)
// ---------------------------------------------------------------------------

async fn read_pkt(stream: &mut tokio::io::DuplexStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await.unwrap();
    let len = (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await.unwrap();
    }
    (hdr[3], body)
}

struct StaticGlobalVars;

impl GlobalVarAccessor for StaticGlobalVars {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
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

struct MockClient;
impl Client for MockClient {
    fn send(
        &self,
        _: &Context,
        _: &Request,
        _: Option<Box<dyn Any + Send + Sync>>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!()
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        false
    }
}

struct MockSnapshot;
impl Getter for MockSnapshot {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl Retriever for MockSnapshot {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unreachable!()
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unreachable!()
    }
}
impl BatchGetter for MockSnapshot {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl Snapshot for MockSnapshot {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct MockTxn(u64);
impl Getter for MockTxn {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl Retriever for MockTxn {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unreachable!()
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unreachable!()
    }
}
impl BatchGetter for MockTxn {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl Transaction for MockTxn {
    fn size(&self) -> isize {
        0
    }
    fn len(&self) -> isize {
        0
    }
    fn commit<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn rollback(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn string(&self) -> String {
        format!("txn {}", self.0)
    }
    fn set_option(&mut self, _: isize, _: OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        self.0
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::new(MockSnapshot)
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

struct MockStore;
impl Storage for MockStore {
    fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        let start_ts = opts
            .iter()
            .find_map(|o| match o {
                TxnOption::StartTS(ts) => Some(*ts),
                _ => None,
            })
            .unwrap_or(100);
        Box::pin(async move { Ok(Box::new(MockTxn(start_ts)) as Box<dyn Transaction>) })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(MockSnapshot)
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(MockClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock".into()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(Version { ver: 100 }) })
    }
    fn name(&self) -> String {
        "mock".into()
    }
    fn describe(&self) -> String {
        "mock".into()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

struct MockOracle;
impl tidb_sessiontxn::sctx::Oracle for MockOracle {
    fn get_timestamp_async(
        &self,
        _: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        Box::pin(async { Ok(100) })
    }
    fn get_low_resolution_timestamp_async(
        &self,
        _: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        Box::pin(async { Ok(100) })
    }
}

async fn new_tidb_conn() -> (ClientConn, tokio::io::DuplexStream) {
    let col = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("a"),
        offset: 0,
        field_type: new_field_type(mysql::TypeLonglong),
        state: StatePublic,
        ..Default::default()
    });
    let tbl = Arc::new(TableInfo {
        id: 10,
        dbid: 1,
        name: CIStr::new("t"),
        columns: Some(vec![col]),
        state: StatePublic,
        ..Default::default()
    });
    let mut db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![tbl]);
    let mut builder = new_builder(None, None, new_data());
    builder
        .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    let is = Arc::new(builder.build(u64::MAX).await);

    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let driver =
        TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory).with_info_schema(is);
    let mut ctx = driver
        .open_tidb_ctx(628, cap, mysql::DefaultCollationID as u8, "test", None)
        .unwrap();
    ctx.session_mut()
        .load_common_global_variables_if_needed()
        .unwrap();

    let (client, server) = tokio::io::duplex(256 * 1024);
    let mut cc = ClientConn::new(628);
    cc.set_capability(cap);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(Box::new(ctx)));
    (cc, client)
}

// ---------------------------------------------------------------------------
// Column definitions as sent on the wire
// ---------------------------------------------------------------------------

/// Every field of a `Protocol::ColumnDefinition41` packet.
#[derive(Debug, PartialEq, Eq)]
struct ColumnDef {
    catalog: String,
    schema: String,
    table: String,
    org_table: String,
    name: String,
    org_name: String,
    charset: u16,
    length: u32,
    tp: u8,
    flags: u16,
    decimals: u8,
}

/// The column definition of a literal select field: no schema, table or org name.
fn lit(name: &str, charset: u16, length: u32, tp: u8, flags: u16, decimals: u8) -> ColumnDef {
    ColumnDef {
        catalog: "def".to_owned(),
        schema: String::new(),
        table: String::new(),
        org_table: String::new(),
        name: name.to_owned(),
        org_name: String::new(),
        charset,
        length,
        tp,
        flags,
        decimals,
    }
}

fn take_lenenc_str(pkt: &mut &[u8]) -> String {
    let (len, _, n) = tidb_server::util::parse_length_encoded_int(pkt);
    let s = String::from_utf8(pkt[n..n + len as usize].to_vec()).unwrap();
    *pkt = &pkt[n + len as usize..];
    s
}

fn parse_column_def(mut pkt: &[u8]) -> ColumnDef {
    let catalog = take_lenenc_str(&mut pkt);
    let schema = take_lenenc_str(&mut pkt);
    let table = take_lenenc_str(&mut pkt);
    let org_table = take_lenenc_str(&mut pkt);
    let name = take_lenenc_str(&mut pkt);
    let org_name = take_lenenc_str(&mut pkt);
    assert_eq!(pkt[0], 0x0c, "length of the fixed-length fields");
    let def = ColumnDef {
        catalog,
        schema,
        table,
        org_table,
        name,
        org_name,
        charset: u16::from_le_bytes([pkt[1], pkt[2]]),
        length: u32::from_le_bytes([pkt[3], pkt[4], pkt[5], pkt[6]]),
        tp: pkt[7],
        flags: u16::from_le_bytes([pkt[8], pkt[9]]),
        decimals: pkt[10],
    };
    assert_eq!(&pkt[11..], [0, 0], "filler");
    def
}

/// Runs `sql` as `COM_QUERY` and returns the column definitions of its result set.
async fn query_columns(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    sql: &str,
) -> Vec<ColumnDef> {
    let mut payload = Vec::with_capacity(1 + sql.len());
    payload.push(mysql::ComQuery);
    payload.extend_from_slice(sql.as_bytes());
    if let Err(err) = cc.dispatch(&payload).await {
        panic!("{sql}: {err}");
    }
    let (_, first) = read_pkt(client).await;
    assert!(
        first[0] != mysql::ErrHeader && first[0] != mysql::OKHeader,
        "{sql}: expected a result set, got {first:?}"
    );
    let (col_count, _, _) = tidb_server::util::parse_length_encoded_int(&first);
    let mut cols = Vec::new();
    for _ in 0..col_count {
        let (_, pkt) = read_pkt(client).await;
        cols.push(parse_column_def(&pkt));
    }
    loop {
        let (_, pkt) = read_pkt(client).await;
        if pkt[0] == mysql::EOFHeader && pkt.len() < 9 {
            break;
        }
    }
    cols
}

async fn assert_columns(cases: Vec<(&str, Vec<ColumnDef>)>) {
    let (mut cc, mut client) = new_tidb_conn().await;
    for (sql, want) in cases {
        assert_eq!(
            query_columns(&mut cc, &mut client, sql).await,
            want,
            "{sql}"
        );
    }
}

/// The column length of a `_utf8` string literal and of negative and negated integer and
/// decimal literals.
#[tokio::test]
async fn literal_column_length_matches_go() {
    assert_columns(vec![
        (
            "select -9223372036854775809",
            vec![lit("-9223372036854775809", 63, 21, 246, 129, 0)],
        ),
        (
            "select --9223372036854775809",
            vec![lit("--9223372036854775809", 63, 22, 246, 129, 0)],
        ),
        (
            "select + - 1, --1, +-+-+1, + \"123\"",
            vec![
                lit("+ - 1", 63, 2, 8, 129, 0),
                lit("--1", 63, 3, 8, 129, 0),
                lit("+-+-+1", 63, 3, 8, 129, 0),
                lit("123", 46, 12, 253, 1, 31),
            ],
        ),
        (
            "select _utf8\"string\"",
            vec![lit("string", 46, 18, 253, 1, 31)],
        ),
    ])
    .await;
}

/// The column name of a literal select field (`buildProjectionFieldNameFromExpressions`,
/// `pkg/planner/core/logical_plan_builder.go:1440-1502`): unary plus and parentheses are
/// looked through, every NULL spelling is named `NULL`, a string literal is named by its
/// content without the leading non-graphic characters and, for adjacent string literals, by
/// the first one only, and other literals by their text without leading `\t\n +(` and
/// trailing `\t\n )`.
#[tokio::test]
async fn literal_column_name_matches_go() {
    assert_columns(vec![
        (
            "select +1, +0, +(-9), +(-0.001), +0.999, +null, +\"aaa\"",
            vec![
                lit("1", 63, 1, 8, 129, 0),
                lit("0", 63, 1, 8, 129, 0),
                lit("+(-9)", 63, 2, 8, 129, 0),
                lit("+(-0.001)", 63, 9, 246, 129, 3),
                lit("0.999", 63, 8, 246, 129, 3),
                lit("NULL", 63, 0, 6, 128, 0),
                lit("aaa", 46, 12, 253, 1, 31),
            ],
        ),
        (
            "select --------------------1, ++++++++++++++++++++1",
            vec![
                lit("--------------------1", 63, 21, 8, 129, 0),
                lit("1", 63, 1, 8, 129, 0),
            ],
        ),
        (
            "select +(+(1)), (-+1), ((+1)), +1.23, +1e23, +1E23, +null, +true, +false, + ( ( 1 ) )",
            vec![
                lit("1", 63, 1, 8, 129, 0),
                lit("(-+1)", 63, 2, 8, 129, 0),
                lit("1", 63, 1, 8, 129, 0),
                lit("1.23", 63, 7, 246, 129, 2),
                lit("1e23", 63, 24, 5, 129, 31),
                lit("1E23", 63, 24, 5, 129, 31),
                lit("NULL", 63, 0, 6, 128, 0),
                lit("TRUE", 63, 1, 8, 129, 0),
                lit("FALSE", 63, 1, 8, 129, 0),
                lit("1", 63, 1, 8, 129, 0),
            ],
        ),
        (
            "select +\n(\n+\n(\n1\n)\n)\n",
            vec![lit("1", 63, 1, 8, 129, 0)],
        ),
        ("select +\t(\t+\t1\t)", vec![lit("1", 63, 1, 8, 129, 0)]),
        ("select \\N", vec![lit("NULL", 63, 0, 6, 128, 0)]),
        ("select nUll", vec![lit("NULL", 63, 0, 6, 128, 0)]),
        ("select (null)", vec![lit("NULL", 63, 0, 6, 128, 0)]),
        (
            "select null+NULL",
            vec![lit("null+NULL", 63, 22, 5, 128, 31)],
        ),
        ("select 'abc'", vec![lit("abc", 46, 12, 253, 1, 31)]),
        ("select (('abc'))", vec![lit("abc", 46, 12, 253, 1, 31)]),
        (
            "select 'abc'+'def'",
            vec![lit("'abc'+'def'", 63, 22, 5, 129, 31)],
        ),
        ("select '\\n'", vec![lit("", 46, 4, 253, 1, 31)]),
        ("select '\\t   col'", vec![lit("col", 46, 28, 253, 1, 31)]),
        ("select '\\t   Col'", vec![lit("Col", 46, 28, 253, 1, 31)]),
        (
            "select '\\n\\t   中文 col'",
            vec![lit("中文 col", 46, 60, 253, 1, 31)],
        ),
        (
            "select ' \\r\\n  .col'",
            vec![lit(".col", 46, 36, 253, 1, 31)],
        ),
        ("select '   😆col'", vec![lit("😆col", 46, 40, 253, 1, 31)]),
        ("select 'abc   '", vec![lit("abc   ", 46, 24, 253, 1, 31)]),
        (
            "select '  abc   123   '",
            vec![lit("abc   123   ", 46, 56, 253, 1, 31)],
        ),
        (
            "select 'a' ' ' 'string'",
            vec![lit("a", 46, 32, 253, 1, 31)],
        ),
        (
            "select 'a' \" \" \"string\"",
            vec![lit("a", 46, 32, 253, 1, 31)],
        ),
        (
            "select 'string' 'string'",
            vec![lit("string", 46, 48, 253, 1, 31)],
        ),
        ("select \"ss\" \"a\"", vec![lit("ss", 46, 12, 253, 1, 31)]),
        (
            "select \"ss\" \"a\" \"b\"",
            vec![lit("ss", 46, 16, 253, 1, 31)],
        ),
        (
            "select \"ss\" \"a\" ' ' \"b\"",
            vec![lit("ss", 46, 20, 253, 1, 31)],
        ),
        (
            "select \"ss\" \"a\" ' ' \"b\" ' ' \"d\"",
            vec![lit("ss", 46, 28, 253, 1, 31)],
        ),
    ])
    .await;
}

/// The name of the last expression field before `FROM DUAL` (`parser.y`
/// `SelectStmtFromDualTable`, `lastEnd := yyS[yypt-1].offset - 1`): the source up to one byte
/// before `FROM`, untrimmed, with `/*!` version markers and `*/` removed by the planner
/// (`parser.SpecFieldPattern`). Other fields and statements without `FROM DUAL` keep the
/// trimmed text. The expected names were read from a Go v8.5.8 server.
#[tokio::test]
async fn last_field_name_before_from_dual_matches_go() {
    let (mut cc, mut client) = new_tidb_conn().await;
    for (sql, want) in [
        ("select 1    from dual where 1", vec!["1"]),
        ("select 1+1   from dual", vec!["1+1  "]),
        ("select 1+1   from dual where 1", vec!["1+1  "]),
        ("select 1+1  , 2+2   from dual", vec!["1+1", "2+2  "]),
        ("select 1+1\t\n  from dual", vec!["1+1\t\n "]),
        ("select 1+1 /* c */  from dual", vec!["1+1 /* c  "]),
        ("select 1+1 -- c\n  from dual", vec!["1+1 -- c\n "]),
        (
            "select concat('a', 'b')   from dual",
            vec!["concat('a', 'b')  "],
        ),
        ("select 1+1 /*!40101  from dual */", vec!["1+1  "]),
        ("select 1+1/* c */from dual", vec!["1+1/* c *"]),
        ("select (1+1)from dual", vec!["(1+1"]),
        (
            "select 1+1   from dual where 1 group by 1 order by 1 limit 1",
            vec!["1+1  "],
        ),
        (
            "select 1+1   from dual union select 2+2   from dual",
            vec!["1+1  "],
        ),
        (
            "select (select 1+1   from dual)   from dual",
            vec!["(select 1+1   from dual)  "],
        ),
        // Unchanged: no FROM DUAL, an alias, a literal.
        ("select 1+1   ", vec!["1+1"]),
        ("select 1+1   ;", vec!["1+1"]),
        ("select 1+1   limit 1", vec!["1+1"]),
        ("select 1+1   order by 1", vec!["1+1"]),
        ("select 1+1   group by 1", vec!["1+1"]),
        ("select 1+1   union select 2+2   ", vec!["1+1"]),
        ("select (select 1+1   ) from dual", vec!["(select 1+1   )"]),
        ("select 1+1  as x   from dual", vec!["x"]),
        ("select 'abc'   from dual", vec!["abc"]),
    ] {
        let got: Vec<String> = query_columns(&mut cc, &mut client, sql)
            .await
            .into_iter()
            .map(|c| c.name)
            .collect();
        assert_eq!(got, want, "{sql:?}");
    }
}
