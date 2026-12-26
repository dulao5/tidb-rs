//! End-to-end MySQL wire-protocol error and warning parity tests (`#628`, `R47`) for
//! `ClientConn` + `TiDBContext`:
//!
//! 1. Item 1 (`R47`, `#628` Option A / `#631`): `COM_STMT_EXECUTE`, `COM_STMT_RESET`,
//!    `COM_STMT_FETCH`, and `COM_STMT_SEND_LONG_DATA` on unknown and closed handles return clean
//!    wire `1243 (HY000)` `"Unknown prepared statement handler <id> given to stmt_*"` while
//!    matching Go `v8.5.8` warning semantics (`EXECUTE`/`RESET`/`SEND_LONG_DATA` preserve prior
//!    `SHOW WARNINGS`; `FETCH` clears warnings and counts first per `conn_stmt.go:509-514`).
//! 2. Item 2 (`8115`): `COM_STMT_PREPARE` on empty/whitespace/comment/multi-statement/trailing-NUL
//!    payloads returns exact `8115 (HY000)` `"Can not prepare multiple statements"` and preserves
//!    prior warnings, whereas `"SELECT 1;"` prepares and clears warnings and post-reset compile
//!    errors (`1146`) clear prior warnings without appending the prepare error.
//! 3. Item 3 (`USE` / `COM_INIT_DB` & failing statements): failed `COM_QUERY("USE ...")`,
//!    `COM_INIT_DB`, failing `SELECT`/`SET`, and failing `COM_STMT_EXECUTE` (`TiDBStatement::execute`)
//!    clear prior warnings, append the error to `StmtCtx`, and expose matching `@@warning_count`
//!    and `@@error_count` `(1, 1)`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::contextutil::{SQLWarn, WarnLevelError, WarnLevelWarning};
use tidb_base::{Error, mysql, terror};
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
// Minimal wire helpers & TiDBContext harness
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

fn parse_err_pkt(pkt: &[u8]) -> (u16, String, String) {
    assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet, got {pkt:?}");
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    assert_eq!(pkt[3], b'#');
    let state = String::from_utf8_lossy(&pkt[4..9]).into_owned();
    let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
    (code, state, msg)
}

fn decode_lenenc_str(mut slice: &[u8]) -> Vec<Option<String>> {
    let mut cols = Vec::new();
    while !slice.is_empty() {
        if slice[0] == 0xfb {
            cols.push(None);
            slice = &slice[1..];
        } else {
            let (len, _, n) = tidb_server::util::parse_length_encoded_int(slice);
            let start = n;
            let end = start + len as usize;
            cols.push(Some(
                String::from_utf8_lossy(&slice[start..end]).into_owned(),
            ));
            slice = &slice[end..];
        }
    }
    cols
}

async fn dispatch_with_err_reply(cc: &mut ClientConn, payload: &[u8]) {
    if let Err(err) = cc.dispatch(payload).await {
        cc.write_error(&err, None).await.unwrap();
    }
}

async fn dispatch_query(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (u16, String, String)> {
    let mut payload = Vec::with_capacity(1 + sql.len());
    payload.push(mysql::ComQuery);
    payload.extend_from_slice(sql.as_bytes());
    dispatch_with_err_reply(cc, &payload).await;
    let (_, first) = read_pkt(client).await;
    if first[0] == mysql::ErrHeader {
        return Err(parse_err_pkt(&first));
    }
    if first[0] == mysql::OKHeader {
        return Ok(Vec::new());
    }
    let (col_count, _, _) = tidb_server::util::parse_length_encoded_int(&first);
    for _ in 0..col_count {
        let _ = read_pkt(client).await;
    }
    let mut rows = Vec::new();
    loop {
        let (_, pkt) = read_pkt(client).await;
        if pkt[0] == mysql::EOFHeader && pkt.len() < 9 {
            break;
        }
        rows.push(decode_lenenc_str(&pkt));
    }
    Ok(rows)
}

async fn dispatch_init_db(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    db: &[u8],
) -> Result<(), (u16, String, String)> {
    let mut payload = Vec::with_capacity(1 + db.len());
    payload.push(mysql::ComInitDB);
    payload.extend_from_slice(db);
    dispatch_with_err_reply(cc, &payload).await;
    let (_, pkt) = read_pkt(client).await;
    if pkt[0] == mysql::ErrHeader {
        Err(parse_err_pkt(&pkt))
    } else {
        assert_eq!(pkt[0], mysql::OKHeader);
        Ok(())
    }
}

async fn dispatch_prepare(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    sql: &[u8],
) -> Result<u32, (u16, String, String)> {
    let mut payload = Vec::with_capacity(1 + sql.len());
    payload.push(mysql::ComStmtPrepare);
    payload.extend_from_slice(sql);
    dispatch_with_err_reply(cc, &payload).await;
    let (_, hdr) = read_pkt(client).await;
    if hdr[0] == mysql::ErrHeader {
        return Err(parse_err_pkt(&hdr));
    }
    assert_eq!(hdr[0], 0, "expected prepare OK header, got {hdr:?}");
    let stmt_id = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    let num_cols = u16::from_le_bytes([hdr[5], hdr[6]]) as usize;
    let num_params = u16::from_le_bytes([hdr[7], hdr[8]]) as usize;
    for _ in 0..num_params {
        let _ = read_pkt(client).await;
    }
    for _ in 0..num_cols {
        let _ = read_pkt(client).await;
    }
    Ok(stmt_id)
}

async fn dispatch_err_cmd(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
    payload: &[u8],
) -> (u16, String, String) {
    dispatch_with_err_reply(cc, payload).await;
    let (_, pkt) = read_pkt(client).await;
    parse_err_pkt(&pkt)
}

fn build_stmt_execute(
    stmt_id: u32,
    flags: u8,
    null_bitmap: &[u8],
    new_params_bound: Option<(&[u8], &[u8])>,
) -> Vec<u8> {
    let mut pkt = Vec::new();
    pkt.push(mysql::ComStmtExecute);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt.push(flags);
    pkt.extend_from_slice(&1u32.to_le_bytes());
    if !null_bitmap.is_empty() || new_params_bound.is_some() {
        pkt.extend_from_slice(null_bitmap);
        if let Some((types, vals)) = new_params_bound {
            pkt.push(1);
            pkt.extend_from_slice(types);
            pkt.extend_from_slice(vals);
        }
    }
    pkt
}

fn build_stmt_reset(stmt_id: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(5);
    pkt.push(mysql::ComStmtReset);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt
}

fn build_stmt_fetch(stmt_id: u32, fetch_size: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(9);
    pkt.push(mysql::ComStmtFetch);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt.extend_from_slice(&fetch_size.to_le_bytes());
    pkt
}

fn build_stmt_send_long_data(stmt_id: u32, param_id: u16, data: &[u8]) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(7 + data.len());
    pkt.push(mysql::ComStmtSendLongData);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt.extend_from_slice(&param_id.to_le_bytes());
    pkt.extend_from_slice(data);
    pkt
}

fn build_stmt_close(stmt_id: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(5);
    pkt.push(mysql::ComStmtClose);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt
}

fn decode_warnings(warns: &[SQLWarn]) -> Vec<(String, u16, String)> {
    warns
        .iter()
        .map(|w| {
            let (code, msg) = if w.err.is_normalized() && w.err.rfc_code().starts_with("mysql:") {
                let c = u16::try_from(w.err.code()).unwrap_or(mysql::ErrUnknown);
                (c, String::from_utf8_lossy(&w.err.get_msg()).into_owned())
            } else if w.err.is_normalized() {
                let se = terror::to_sql_error(&w.err);
                (se.code, String::from_utf8_lossy(&se.message).into_owned())
            } else {
                (
                    mysql::ErrUnknown,
                    String::from_utf8_lossy(&w.err.error()).into_owned(),
                )
            };
            (w.level.as_ref().to_owned(), code, msg)
        })
        .collect()
}

async fn read_warning_and_error_counts(
    cc: &mut ClientConn,
    client: &mut tokio::io::DuplexStream,
) -> (String, String) {
    let rows = dispatch_query(cc, client, "SELECT @@warning_count, @@error_count")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    (rows[0][0].clone().unwrap(), rows[0][1].clone().unwrap())
}

async fn seed_div_by_zero_warning(cc: &mut ClientConn, client: &mut tokio::io::DuplexStream) {
    let rows = dispatch_query(cc, client, "SELECT 1/0").await.unwrap();
    assert_eq!(rows, vec![vec![None]]);
    let warns = decode_warnings(&cc.get_ctx().unwrap().warnings());
    assert_eq!(
        warns,
        vec![(
            WarnLevelWarning.to_owned(),
            1365,
            "Division by 0".to_owned()
        )]
    );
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
// Item 1 (R47): Unknown & closed prepared statement handles -> clean 1243
// ---------------------------------------------------------------------------

#[tokio::test]
async fn r47_unknown_and_closed_stmt_handler_returns_clean_1243() {
    let (mut cc, mut client) = new_tidb_conn().await;

    // 1. Never-prepared unknown stmt_id = 999:
    //    EXECUTE / RESET / SEND_LONG_DATA preserve prior 1365 warning & (1, 0);
    //    FETCH clears warnings & counts to [] / (0, 0) before the handle lookup (conn_stmt.go:509-514).
    seed_div_by_zero_warning(&mut cc, &mut client).await;
    assert_eq!(
        dispatch_err_cmd(&mut cc, &mut client, &build_stmt_execute(999, 0, &[], None)).await,
        (
            1243,
            "HY000".to_owned(),
            "Unknown prepared statement handler 999 given to stmt_execute".to_owned()
        )
    );
    assert_eq!(
        decode_warnings(&cc.get_ctx().unwrap().warnings()),
        vec![(
            WarnLevelWarning.to_owned(),
            1365,
            "Division by 0".to_owned()
        )]
    );
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("1".to_owned(), "0".to_owned())
    );

    seed_div_by_zero_warning(&mut cc, &mut client).await;
    assert_eq!(
        dispatch_err_cmd(&mut cc, &mut client, &build_stmt_reset(999)).await,
        (
            1243,
            "HY000".to_owned(),
            "Unknown prepared statement handler 999 given to stmt_reset".to_owned()
        )
    );
    assert_eq!(
        decode_warnings(&cc.get_ctx().unwrap().warnings()),
        vec![(
            WarnLevelWarning.to_owned(),
            1365,
            "Division by 0".to_owned()
        )]
    );
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("1".to_owned(), "0".to_owned())
    );

    seed_div_by_zero_warning(&mut cc, &mut client).await;
    assert_eq!(
        dispatch_err_cmd(
            &mut cc,
            &mut client,
            &build_stmt_send_long_data(999, 0, b"abc")
        )
        .await,
        (
            1243,
            "HY000".to_owned(),
            "Unknown prepared statement handler 999 given to stmt_send_longdata".to_owned()
        )
    );
    assert_eq!(
        decode_warnings(&cc.get_ctx().unwrap().warnings()),
        vec![(
            WarnLevelWarning.to_owned(),
            1365,
            "Division by 0".to_owned()
        )]
    );
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("1".to_owned(), "0".to_owned())
    );

    seed_div_by_zero_warning(&mut cc, &mut client).await;
    assert_eq!(
        dispatch_err_cmd(&mut cc, &mut client, &build_stmt_fetch(999, 1)).await,
        (
            1243,
            "HY000".to_owned(),
            "Unknown prepared statement handler 999 given to stmt_fetch".to_owned()
        )
    );
    assert!(cc.get_ctx().unwrap().warnings().is_empty());
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("0".to_owned(), "0".to_owned())
    );

    // 2. Prepared and then closed handle (COM_STMT_PREPARE -> COM_STMT_CLOSE):
    let closed_id = dispatch_prepare(&mut cc, &mut client, b"SELECT 1")
        .await
        .unwrap();
    cc.dispatch(&build_stmt_close(closed_id)).await.unwrap();

    for (cmd_name, payload) in [
        ("stmt_execute", build_stmt_execute(closed_id, 0, &[], None)),
        ("stmt_reset", build_stmt_reset(closed_id)),
        (
            "stmt_send_longdata",
            build_stmt_send_long_data(closed_id, 0, b"xyz"),
        ),
    ] {
        seed_div_by_zero_warning(&mut cc, &mut client).await;
        assert_eq!(
            dispatch_err_cmd(&mut cc, &mut client, &payload).await,
            (
                1243,
                "HY000".to_owned(),
                format!("Unknown prepared statement handler {closed_id} given to {cmd_name}")
            )
        );
        assert_eq!(
            decode_warnings(&cc.get_ctx().unwrap().warnings()),
            vec![(
                WarnLevelWarning.to_owned(),
                1365,
                "Division by 0".to_owned()
            )]
        );
        assert_eq!(
            read_warning_and_error_counts(&mut cc, &mut client).await,
            ("1".to_owned(), "0".to_owned())
        );
    }

    seed_div_by_zero_warning(&mut cc, &mut client).await;
    assert_eq!(
        dispatch_err_cmd(&mut cc, &mut client, &build_stmt_fetch(closed_id, 1)).await,
        (
            1243,
            "HY000".to_owned(),
            format!("Unknown prepared statement handler {closed_id} given to stmt_fetch")
        )
    );
    assert!(cc.get_ctx().unwrap().warnings().is_empty());
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("0".to_owned(), "0".to_owned())
    );
}

/// The other errors that Go wraps in 1105 (`ERROR <code> (<state>): <message>`) on their way to
/// the client keep their own code, state and message, like the unknown statement handler above.
#[tokio::test]
async fn other_protocol_errors_keep_their_own_code_and_message() {
    let (mut cc, mut client) = new_tidb_conn().await;
    let stmt_id = dispatch_prepare(&mut cc, &mut client, b"SELECT ?")
        .await
        .unwrap();
    for (payload, code, state, msg) in [
        (
            build_stmt_fetch(stmt_id, 1),
            1326,
            "24000",
            "Cursor is not open",
        ),
        (
            build_stmt_send_long_data(stmt_id, 5, b"abc"),
            1210,
            "HY000",
            "Incorrect arguments to stmt_send_longdata",
        ),
        (
            build_stmt_execute(stmt_id, mysql::CursorTypeForUpdate as u8, &[], None),
            1105,
            "HY000",
            "unsupported flag: CursorTypeForUpdate",
        ),
        (
            build_stmt_execute(stmt_id, mysql::CursorTypeScrollable as u8, &[], None),
            1105,
            "HY000",
            "unsupported flag: CursorTypeScrollable",
        ),
        (vec![48], 1105, "HY000", "command 48 not supported now"),
    ] {
        assert_eq!(
            dispatch_err_cmd(&mut cc, &mut client, &payload).await,
            (code, state.to_owned(), msg.to_owned())
        );
    }
}

// ---------------------------------------------------------------------------
// Item 2: COM_STMT_PREPARE 8115 + warning preservation / post-reset clearing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn com_stmt_prepare_8115_preserves_warnings_and_single_stmt_clears() {
    let (mut cc, mut client) = new_tidb_conn().await;

    seed_div_by_zero_warning(&mut cc, &mut client).await;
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
            dispatch_prepare(&mut cc, &mut client, payload).await,
            Err((
                8115,
                "HY000".to_owned(),
                "Can not prepare multiple statements".to_owned()
            )),
            "payload {payload:?} must return exact 8115"
        );
        assert_eq!(
            decode_warnings(&cc.get_ctx().unwrap().warnings()),
            vec![(
                WarnLevelWarning.to_owned(),
                1365,
                "Division by 0".to_owned()
            )],
            "8115 on {payload:?} must preserve prior warnings"
        );
    }
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("1".to_owned(), "0".to_owned())
    );

    // Single statement with trailing semicolon succeeds and clears prior warnings.
    seed_div_by_zero_warning(&mut cc, &mut client).await;
    let stmt_id = dispatch_prepare(&mut cc, &mut client, b"SELECT 1;")
        .await
        .unwrap();
    assert!(stmt_id >= 1);
    assert!(cc.get_ctx().unwrap().warnings().is_empty());
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("0".to_owned(), "0".to_owned())
    );

    // Post-reset prepare error (1146) clears prior warnings and does not append the prepare error.
    seed_div_by_zero_warning(&mut cc, &mut client).await;
    assert_eq!(
        dispatch_prepare(
            &mut cc,
            &mut client,
            b"SELECT * FROM test.no_such_table_628"
        )
        .await,
        Err((
            1146,
            "42S02".to_owned(),
            "Table 'test.no_such_table_628' doesn't exist".to_owned()
        ))
    );
    assert!(cc.get_ctx().unwrap().warnings().is_empty());
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("0".to_owned(), "0".to_owned())
    );
}

// ---------------------------------------------------------------------------
// Item 3: USE / COM_INIT_DB, failing queries, and TiDBStatement::execute
// ---------------------------------------------------------------------------

#[tokio::test]
async fn failed_queries_and_prepared_exec_populate_warnings_and_counts() {
    let (mut cc, mut client) = new_tidb_conn().await;

    // 1. Failing SELECT (1146) clears prior 1365 and appends 1146 Error.
    seed_div_by_zero_warning(&mut cc, &mut client).await;
    assert_eq!(
        dispatch_query(&mut cc, &mut client, "SELECT * FROM test.no_such_table_628").await,
        Err((
            1146,
            "42S02".to_owned(),
            "Table 'test.no_such_table_628' doesn't exist".to_owned()
        ))
    );
    assert_eq!(
        decode_warnings(&cc.get_ctx().unwrap().warnings()),
        vec![(
            WarnLevelError.to_owned(),
            1146,
            "Table 'test.no_such_table_628' doesn't exist".to_owned()
        )]
    );
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("1".to_owned(), "1".to_owned())
    );

    // 2. Failing COM_STMT_EXECUTE through TiDBStatement::execute (table dropped between PREPARE
    //    and EXECUTE -> schema change / missing table error inside execute_prepared_stmt_binary)
    //    clears prior 1365 warning, appends the error to StmtCtx, and reports (1, 1).
    let stmt_id = dispatch_prepare(&mut cc, &mut client, b"SELECT a FROM test.t")
        .await
        .unwrap();
    {
        let db_only = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(vec![db_only], Vec::new(), Vec::new(), 2)
            .await
            .unwrap();
        let new_is = Arc::new(builder.build(u64::MAX).await);
        cc.get_ctx_mut()
            .unwrap()
            .as_tidb_session_mut()
            .unwrap()
            .set_domain_info_schema(new_is);
    }
    seed_div_by_zero_warning(&mut cc, &mut client).await;
    let (code, state, msg) = dispatch_err_cmd(
        &mut cc,
        &mut client,
        &build_stmt_execute(stmt_id, 0, &[], None),
    )
    .await;
    assert_eq!(code, 8113);
    assert_eq!(state, "HY000");
    assert_eq!(
        msg,
        "Schema change caused error: [schema:1146]Table 'test.t' doesn't exist"
    );
    assert_eq!(
        decode_warnings(&cc.get_ctx().unwrap().warnings()),
        vec![(WarnLevelError.to_owned(), 8113, msg)]
    );
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("1".to_owned(), "1".to_owned())
    );

    // 4. Parse error via COM_QUERY preserves prior warning and appends 1064 Error -> (2, 1).
    seed_div_by_zero_warning(&mut cc, &mut client).await;
    let (code, state, msg) = dispatch_query(&mut cc, &mut client, "SELECT FROM")
        .await
        .unwrap_err();
    assert_eq!(code, 1064);
    assert_eq!(state, "42000");
    assert_eq!(
        decode_warnings(&cc.get_ctx().unwrap().warnings()),
        vec![
            (
                WarnLevelWarning.to_owned(),
                1365,
                "Division by 0".to_owned()
            ),
            (WarnLevelError.to_owned(), 1064, msg),
        ]
    );
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("2".to_owned(), "1".to_owned())
    );

    // 5. Parse error via COM_INIT_DB (backtick in db name -> `use `bad`db``) also appends 1064
    //    while preserving prior 1365 warning -> (2, 1).
    seed_div_by_zero_warning(&mut cc, &mut client).await;
    let (code, state, msg) = dispatch_init_db(&mut cc, &mut client, b"bad`db")
        .await
        .unwrap_err();
    assert_eq!(code, 1064);
    assert_eq!(state, "42000");
    assert_eq!(
        decode_warnings(&cc.get_ctx().unwrap().warnings()),
        vec![
            (
                WarnLevelWarning.to_owned(),
                1365,
                "Division by 0".to_owned()
            ),
            (WarnLevelError.to_owned(), 1064, msg),
        ]
    );
    assert_eq!(
        read_warning_and_error_counts(&mut cc, &mut client).await,
        ("2".to_owned(), "1".to_owned())
    );
}

/// Parser diagnostics of another `terror` class than `ClassParser` reach the client with their
/// own code (Go v8.5.8 server, unistore): the decimal literal overflow warning is
/// `types.ErrTruncatedWrongValue` (1292), the out-of-range float literal error
/// `types.ErrIllegalValueForType` (1367) and an unknown collation `charset.ErrUnknownCollation`
/// (1273), not `ErrUnknown` (1105).
#[tokio::test]
async fn parser_diagnostics_of_other_classes_keep_their_code() {
    let (mut cc, mut client) = new_tidb_conn().await;

    let sevens = "7".repeat(81);
    let rows = dispatch_query(&mut cc, &mut client, &format!("SELECT 9999999998{sevens}"))
        .await
        .unwrap();
    assert_eq!(rows, vec![vec![Some("9".repeat(65))]]);
    let warning = format!("Truncated incorrect DECIMAL value: '{sevens}'");
    assert_eq!(
        decode_warnings(&cc.get_ctx().unwrap().warnings()),
        vec![(WarnLevelWarning.to_owned(), 1292, warning)]
    );
    // `SHOW WARNINGS` itself is not ported on this path (D12.12, the SHOW executor); it reads
    // these statement-context warnings.

    for (sql, code, state, msg) in [
        (
            "SELECT 1e500",
            1367,
            "22007",
            "Illegal double '1e500' value found during parsing",
        ),
        (
            "SELECT 'a' COLLATE no_such_collation",
            1273,
            "HY000",
            "Unknown collation: 'no_such_collation'",
        ),
    ] {
        assert_eq!(
            dispatch_query(&mut cc, &mut client, sql).await,
            Err((code, state.to_owned(), msg.to_owned())),
            "{sql}"
        );
        // A parse error comes before the statement context is reset, so it is appended to
        // the warnings of the previous statement, as in Go.
        assert_eq!(
            decode_warnings(&cc.get_ctx().unwrap().warnings()).last(),
            Some(&(WarnLevelError.to_owned(), code, msg.to_owned())),
            "{sql}"
        );
    }
}

/// Errors returned by `COM_STMT_EXECUTE` are annotated with the statement text and its
/// arguments (`conn_stmt.go` `executePreparedStmtAndWriteResult`), and `writeError` strips the
/// annotation with `errors.Cause` before writing the ERR packet (Go v8.5.8 server: `GROUP BY ?`
/// with 3 returns `1105 Unknown column '3' in 'group statement'`). The text `EXECUTE` path carries
/// no annotation and gives the same packet.
#[tokio::test]
async fn binary_execute_error_packet_strips_statement_annotation() {
    let (mut cc, mut client) = new_tidb_conn().await;

    for (sql, code, state, msg) in [
        (
            "SELECT count(*) FROM test.t GROUP BY ?",
            1105,
            "HY000",
            "Unknown column '3' in 'group statement'",
        ),
        (
            "SELECT a FROM test.t ORDER BY ?",
            1054,
            "42S22",
            "Unknown column '?' in 'order clause'",
        ),
    ] {
        let stmt_id = dispatch_prepare(&mut cc, &mut client, sql.as_bytes())
            .await
            .unwrap();
        let (got_code, got_state, got) = dispatch_err_cmd(
            &mut cc,
            &mut client,
            &build_stmt_execute(
                stmt_id,
                0,
                &[0],
                Some((&[mysql::TypeLonglong, 0], &3i64.to_le_bytes())),
            ),
        )
        .await;
        assert_eq!(
            (got_code, got_state.as_str(), got.as_str()),
            (code, state, msg),
            "binary {sql}"
        );

        assert_eq!(
            dispatch_query(&mut cc, &mut client, &format!("PREPARE s FROM '{sql}'")).await,
            Ok(Vec::new())
        );
        assert_eq!(
            dispatch_query(&mut cc, &mut client, "SET @p = 3").await,
            Ok(Vec::new())
        );
        assert_eq!(
            dispatch_query(&mut cc, &mut client, "EXECUTE s USING @p").await,
            Err((code, state.to_owned(), msg.to_owned())),
            "text {sql}"
        );
    }
}
