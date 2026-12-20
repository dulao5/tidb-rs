//! Comprehensive D03.1 Part 2d prepared statement and server-side cursor protocol tests:
//! - `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` wire round-trip (with & without `ClientDeprecateEOF`,
//!   trailing NUL stripping, `new_params_bound_flag = 1` & `0` parameter type reuse)
//! - Rulings `R19` / `R20`: rebinding parameter types across executions produces fresh column
//!   metadata every time (never cached on `PlanCacheStmt`)
//! - `COM_STMT_SEND_LONG_DATA`: multi-chunk append, empty-chunk release & distinction from NULL,
//!   invalid `param_id` (`1210`), unknown `stmt_id` (`1243`), `max_allowed_packet` (`1153`) and
//!   `tidb_mem_quota_query` (`8175 [conn=<id>]`) silently deferred to `COM_STMT_EXECUTE`
//! - Server-side eager `RowContainerCursor`: `CURSOR_TYPE_READ_ONLY` multi-batch `COM_STMT_FETCH`,
//!   `SERVER_STATUS_CURSOR_EXISTS` (`0x40`) -> `SERVER_STATUS_LAST_ROW_SEND` (`0x80`) transitions,
//!   exact-boundary and empty-result fetches, `1326` after exhaustion, `FOR_UPDATE`/`SCROLLABLE`
//!   rejection, `maxFetchSize = 1024` clamping, and in-memory `MemTracker` accounting + OOM action
//! - `tidb_enable_lazy_cursor_fetch` streams detachable cursors lazily (`TryDetach`) and falls back to eager materialization when non-detachable
//! - Binary parameter evaluation after `reset_context_of_stmt` (preserving `TypeContext` & warnings)
//! - `COM_STMT_RESET` (clears active cursor + long data, returns OK, keeps statement reusable)
//!   and `COM_STMT_CLOSE` (`< 4` bytes ignored, valid close silent, close error retains handle,
//!   subsequent execute returns `1243`)
//! - `tidb_server_prepared_stmts` metric synchronization and `GetLastStmtInConn` / `preparedStmt2String`

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use tidb_base::contextutil::SQLWarn;
use tidb_base::mysql;
use tidb_base::{Error, errors};
use tidb_chunk::chunk::{self, Chunk};
use tidb_expression::param::BinaryParam;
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
use tidb_memory::action::PanicOnExceed;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::{LabelForCursorFetch, new_tracker};
use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
use tidb_parser::auth::UserIdentity;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::Info;
use tidb_server::conn::{ClientConn, GetLastStmtInConn};
use tidb_server::cursor::{CursorResultSet, CursorRowContainer, CursorRowContainerReader};
use tidb_server::driver::{IDriver, PreparedStatement, QueryCtx, QueryStmt, ResultSet};
use tidb_server::driver_tidb::{GlobalVarsFactory, TiDBDriver};
use tidb_server::parse;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_types::field_type::new_field_type;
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

fn parse_err_code_state_msg(pkt: &[u8]) -> (u16, String, String) {
    assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet, got {pkt:?}");
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    assert_eq!(pkt[3], b'#');
    let state = String::from_utf8_lossy(&pkt[4..9]).into_owned();
    let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
    (code, state, msg)
}

fn parse_eof_status(pkt: &[u8], deprecate_eof: bool) -> u16 {
    assert_eq!(pkt[0], mysql::EOFHeader, "expected EOF packet, got {pkt:?}");
    if deprecate_eof {
        // OK-with-0xfe header: [0xfe, affected=0, last_insert_id=0, status(2B), warnings(2B)]
        u16::from_le_bytes([pkt[3], pkt[4]])
    } else {
        // Legacy EOF: [0xfe, warnings(2B), status(2B)]
        u16::from_le_bytes([pkt[3], pkt[4]])
    }
}

fn parse_eof_warnings(pkt: &[u8], deprecate_eof: bool) -> u16 {
    assert_eq!(pkt[0], mysql::EOFHeader, "expected EOF packet, got {pkt:?}");
    if deprecate_eof {
        // OK-with-0xfe header: [0xfe, affected=0(1B), last_insert_id=0(1B), status(2B), warnings(2B)]
        u16::from_le_bytes([pkt[5], pkt[6]])
    } else {
        // Legacy EOF: [0xfe, warnings(2B), status(2B)]
        u16::from_le_bytes([pkt[1], pkt[2]])
    }
}

fn parse_column_name(col_pkt: &[u8]) -> String {
    let mut pos = 0usize;
    for idx in 0..5 {
        let (len, _, n) = tidb_server::util::parse_length_encoded_int(&col_pkt[pos..]);
        let start = pos + n;
        let end = start + len as usize;
        if idx == 4 {
            return String::from_utf8_lossy(&col_pkt[start..end]).into_owned();
        }
        pos = end;
    }
    unreachable!()
}

fn parse_column_type(col_pkt: &[u8]) -> u8 {
    // ColumnDefinition41: 6 length-encoded strings (catalog, schema, table, org_table, name, org_name),
    // then 0x0c, charset(2B), column_length(4B), column_type(1B).
    let mut pos = 0usize;
    for _ in 0..6 {
        let (len, _, n) = tidb_server::util::parse_length_encoded_int(&col_pkt[pos..]);
        pos += n + len as usize;
    }
    assert_eq!(col_pkt[pos], 0x0c);
    pos += 1 + 2 + 4;
    col_pkt[pos]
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
    pkt.extend_from_slice(&1u32.to_le_bytes()); // iteration_count = 1
    if !null_bitmap.is_empty() || new_params_bound.is_some() {
        pkt.extend_from_slice(null_bitmap);
        if let Some((types, vals)) = new_params_bound {
            if types.is_empty() {
                pkt.push(0); // reuse saved param types
            } else {
                pkt.push(1);
                pkt.extend_from_slice(types);
            }
            pkt.extend_from_slice(vals);
        }
    }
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

fn build_stmt_fetch(stmt_id: u32, fetch_size: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(9);
    pkt.push(mysql::ComStmtFetch);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt.extend_from_slice(&fetch_size.to_le_bytes());
    pkt
}

fn build_stmt_reset(stmt_id: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(5);
    pkt.push(mysql::ComStmtReset);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt
}

fn build_stmt_close(stmt_id: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(5);
    pkt.push(mysql::ComStmtClose);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt
}

// ---------------------------------------------------------------------------
// Real TiDBDriver / TiDBContext test harness
// ---------------------------------------------------------------------------

struct StaticGlobalVars;

impl GlobalVarAccessor for StaticGlobalVars {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
            .unwrap_or_default())
    }

    fn set_global_sys_var_only(
        &mut self,
        _name: &str,
        _value: &str,
        _is_default: bool,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn get_tidb_table_value(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
    }

    fn set_tidb_table_value(
        &mut self,
        _name: &str,
        _value: &str,
        _comment: &str,
    ) -> Result<(), Error> {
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
    fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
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
        _txn_scope: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        Box::pin(async { Ok(100) })
    }

    fn get_low_resolution_timestamp_async(
        &self,
        _txn_scope: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, Error>> + Send + 'static>>
    {
        Box::pin(async { Ok(100) })
    }
}

async fn test_info_schema() -> Arc<tidb_infoschema::infoschema_v2::InfoSchemaV2> {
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
    Arc::new(builder.build(u64::MAX).await)
}

async fn open_tidb_conn(
    conn_id: u64,
    capability: u32,
) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
    open_tidb_conn_with_vars(conn_id, capability, |_| {}).await
}

async fn open_tidb_ctx_with_vars(
    conn_id: u64,
    capability: u32,
    configure: impl FnOnce(&mut tidb_sessionctx::variable::session::SessionVars),
) -> tidb_server::driver_tidb::TiDBContext {
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let driver =
        TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory).with_info_schema(is);
    let mut ctx = driver
        .open_tidb_ctx(
            conn_id,
            capability,
            mysql::DefaultCollationID as u8,
            "",
            None,
        )
        .unwrap();
    ctx.session_mut()
        .load_common_global_variables_if_needed()
        .unwrap();
    configure(ctx.session_mut().vars_mut());
    ctx
}

async fn open_tidb_conn_with_vars(
    conn_id: u64,
    capability: u32,
    configure: impl FnOnce(&mut tidb_sessionctx::variable::session::SessionVars),
) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
    let ctx = open_tidb_ctx_with_vars(conn_id, capability, configure).await;
    let (client, server) = tokio::io::duplex(256 * 1024);
    let mut cc = ClientConn::new(conn_id);
    cc.set_capability(capability);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(Box::new(ctx)));
    let task = tokio::spawn(async move {
        cc.run().await;
    });
    (client, task)
}

async fn prepare_on_wire(
    client: &mut tokio::io::DuplexStream,
    sql: &[u8],
    deprecate_eof: bool,
) -> (u32, Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let mut req = Vec::with_capacity(1 + sql.len());
    req.push(mysql::ComStmtPrepare);
    req.extend_from_slice(sql);
    send_pkt(client, 0, &req).await;

    let (_, hdr) = recv_pkt(client).await;
    assert_eq!(hdr[0], 0, "expected prepare OK header, got {hdr:?}");
    let stmt_id = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    let num_cols = u16::from_le_bytes([hdr[5], hdr[6]]) as usize;
    let num_params = u16::from_le_bytes([hdr[7], hdr[8]]) as usize;
    assert_eq!(hdr[9], 0);
    assert_eq!(&hdr[10..12], &[0, 0]);

    let mut param_pkts = Vec::with_capacity(num_params);
    if num_params > 0 {
        for _ in 0..num_params {
            let (_, p) = recv_pkt(client).await;
            param_pkts.push(p);
        }
        if !deprecate_eof {
            let (_, eof) = recv_pkt(client).await;
            assert_eq!(eof[0], mysql::EOFHeader);
        }
    }

    let mut col_pkts = Vec::with_capacity(num_cols);
    if num_cols > 0 {
        for _ in 0..num_cols {
            let (_, c) = recv_pkt(client).await;
            col_pkts.push(c);
        }
        if !deprecate_eof {
            let (_, eof) = recv_pkt(client).await;
            assert_eq!(eof[0], mysql::EOFHeader);
        }
    }

    (stmt_id, col_pkts, param_pkts)
}

async fn recv_binary_resultset(
    client: &mut tokio::io::DuplexStream,
    deprecate_eof: bool,
) -> (Vec<Vec<u8>>, Vec<Vec<u8>>, u16) {
    let (_, count_pkt) = recv_pkt(client).await;
    assert_ne!(
        count_pkt[0],
        mysql::ErrHeader,
        "unexpected ERR packet instead of resultset: {:?}",
        String::from_utf8_lossy(&count_pkt)
    );
    let (col_count, _, _) = tidb_server::util::parse_length_encoded_int(&count_pkt);
    let mut cols = Vec::with_capacity(col_count as usize);
    for _ in 0..col_count {
        let (_, c) = recv_pkt(client).await;
        cols.push(c);
    }
    if !deprecate_eof {
        let (_, eof) = recv_pkt(client).await;
        assert_eq!(eof[0], mysql::EOFHeader);
    }
    let mut rows = Vec::new();
    let final_status = loop {
        let (_, pkt) = recv_pkt(client).await;
        if pkt[0] == mysql::EOFHeader && pkt.len() < 9 {
            break parse_eof_status(&pkt, deprecate_eof);
        }
        assert_eq!(pkt[0], 0x00, "expected binary row packet header 0x00");
        rows.push(pkt);
    };
    (cols, rows, final_status)
}

// ---------------------------------------------------------------------------
// 1. Prepare, Execute, Param Type Reuse, and R19/R20 Fresh Column Metadata
// ---------------------------------------------------------------------------

#[tokio::test]
async fn prepare_execute_param_reuse_and_r19_r20_fresh_columns() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let (mut client, task) = open_tidb_conn(1001, cap).await;

    // Prepare with trailing NUL byte (Go issue #39132).
    let (stmt_id, prep_cols, prep_params) = prepare_on_wire(&mut client, b"SELECT ?\0", true).await;
    assert!(stmt_id >= 1);
    assert_eq!(prep_cols.len(), 1);
    assert_eq!(prep_params.len(), 1);
    assert_eq!(parse_column_type(&prep_params[0]), mysql::TypeBlob);
    assert!(tidb_metrics::prepared_stmts() >= 1.0);

    // Execute #1: bind TypeLonglong (42).
    let exec1 = build_stmt_execute(
        stmt_id,
        0,
        &[0x00],
        Some((&[mysql::TypeLonglong, 0x00], &42i64.to_le_bytes())),
    );
    send_pkt(&mut client, 0, &exec1).await;
    let (cols1, rows1, _) = recv_binary_resultset(&mut client, true).await;
    assert_eq!(cols1.len(), 1);
    assert_eq!(parse_column_type(&cols1[0]), mysql::TypeLonglong);
    assert_eq!(rows1.len(), 1);
    // Binary row: [0x00, null_bitmap(1B)=0x00, int64(42)]
    assert_eq!(&rows1[0][2..10], &42i64.to_le_bytes());

    // Execute #2: reuse saved param types (new_params_bound_flag = 0) with value 99.
    let exec2 = build_stmt_execute(stmt_id, 0, &[0x00], Some((&[], &99i64.to_le_bytes())));
    send_pkt(&mut client, 0, &exec2).await;
    let (cols2, rows2, _) = recv_binary_resultset(&mut client, true).await;
    assert_eq!(parse_column_type(&cols2[0]), mysql::TypeLonglong);
    assert_eq!(&rows2[0][2..10], &99i64.to_le_bytes());

    // Execute #3 (R19 / R20): rebind same statement to TypeVarString ("hello").
    // Column metadata MUST reflect VarString, NOT cached TypeLonglong from Execute #1!
    let mut str_val = vec![5u8];
    str_val.extend_from_slice(b"hello");
    let exec3 = build_stmt_execute(
        stmt_id,
        0,
        &[0x00],
        Some((&[mysql::TypeVarString, 0x00], &str_val)),
    );
    send_pkt(&mut client, 0, &exec3).await;
    let (cols3, rows3, _) = recv_binary_resultset(&mut client, true).await;
    assert_eq!(
        parse_column_type(&cols3[0]),
        mysql::TypeVarString,
        "R19/R20: column metadata must be recomputed on parameter type rebind"
    );
    assert_eq!(&rows3[0][2..], &str_val[..]);

    // Execute #4 (R19 / R20): rebind again to TypeDouble (3.5).
    let exec4 = build_stmt_execute(
        stmt_id,
        0,
        &[0x00],
        Some((&[mysql::TypeDouble, 0x00], &3.5f64.to_le_bytes())),
    );
    send_pkt(&mut client, 0, &exec4).await;
    let (cols4, rows4, _) = recv_binary_resultset(&mut client, true).await;
    assert_eq!(parse_column_type(&cols4[0]), mysql::TypeDouble);
    assert_eq!(&rows4[0][2..10], &3.5f64.to_le_bytes());

    // Close statement & verify subsequent EXECUTE returns 1243 (ErrUnknownStmtHandler).
    send_pkt(&mut client, 0, &build_stmt_close(stmt_id)).await;
    send_pkt(&mut client, 0, &exec1).await;
    let (_, err_pkt) = recv_pkt(&mut client).await;
    let (code, state, msg) = parse_err_code_state_msg(&err_pkt);
    assert_eq!(code, 1243);
    assert_eq!(state, "HY000");
    assert!(msg.contains("stmt_execute"), "got: {msg}");

    // Short COM_STMT_CLOSE (< 4 bytes) is silently ignored.
    send_pkt(&mut client, 0, &[mysql::ComStmtClose, 1, 2]).await;
    send_pkt(&mut client, 0, &[mysql::ComPing]).await;
    let (_, ok) = recv_pkt(&mut client).await;
    assert_eq!(ok[0], mysql::OKHeader);

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

#[tokio::test]
async fn prepare_legacy_client_sends_metadata_eof_packets() {
    // Legacy client without ClientDeprecateEOF.
    let cap = mysql::ClientProtocol41;
    let (mut client, task) = open_tidb_conn(1002, cap).await;

    let (stmt_id, cols, params) = prepare_on_wire(&mut client, b"SELECT ?, ?", false).await;
    assert_eq!(cols.len(), 2);
    assert_eq!(params.len(), 2);

    // Execute with NULL and int to verify legacy EOF between columns and rows.
    let exec = build_stmt_execute(
        stmt_id,
        0,
        &[0x01], // param 0 is NULL, param 1 is non-NULL
        Some((
            &[mysql::TypeNull, 0x00, mysql::TypeLonglong, 0x00],
            &7i64.to_le_bytes(),
        )),
    );
    send_pkt(&mut client, 0, &exec).await;
    let (rcols, rows, _) = recv_binary_resultset(&mut client, false).await;
    assert_eq!(rcols.len(), 2);
    assert_eq!(rows.len(), 1);
    // Binary row null bitmap starts at bit 2: col 0 is NULL => bit 2 set (0x04).
    assert_eq!(rows[0][1], 0x04);
    assert_eq!(&rows[0][2..10], &7i64.to_le_bytes());

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

// ---------------------------------------------------------------------------
// 2. COM_STMT_SEND_LONG_DATA: concat, empty chunk, 1210, 1153, and 8175
// ---------------------------------------------------------------------------

#[tokio::test]
async fn send_long_data_concat_empty_chunk_and_deferred_1153_8175() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let conn_id = 1003;
    let (mut client, task) = open_tidb_conn(conn_id, cap).await;

    let (stmt_id, _, _) = prepare_on_wire(&mut client, b"SELECT ?", true).await;

    // Invalid param_id >= num_params -> 1210 (ErrWrongArguments).
    send_pkt(
        &mut client,
        0,
        &build_stmt_send_long_data(stmt_id, 5, b"bad"),
    )
    .await;
    let (_, err_pkt) = recv_pkt(&mut client).await;
    let (code, _, msg) = parse_err_code_state_msg(&err_pkt);
    assert_eq!(code, 1210);
    assert!(msg.contains("stmt_send_longdata"), "got: {msg}");

    // Multi-chunk SEND_LONG_DATA (no response packets) + EXECUTE with NULL bitmap set
    // (MariaDB client quirk: SEND_LONG_DATA overrides NULL bitmap).
    send_pkt(
        &mut client,
        0,
        &build_stmt_send_long_data(stmt_id, 0, b"hello "),
    )
    .await;
    send_pkt(
        &mut client,
        0,
        &build_stmt_send_long_data(stmt_id, 0, b"world"),
    )
    .await;
    let exec_ld = build_stmt_execute(
        stmt_id,
        0,
        &[0x01],
        Some((&[mysql::TypeVarString, 0x00], &[])),
    );
    send_pkt(&mut client, 0, &exec_ld).await;
    let (_, rows, _) = recv_binary_resultset(&mut client, true).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], 0x00, "not NULL");
    assert_eq!(rows[0][2], 11);
    assert_eq!(&rows[0][3..14], b"hello world");

    // Empty chunk resets previous buffer and distinguishes empty string from NULL.
    send_pkt(
        &mut client,
        0,
        &build_stmt_send_long_data(stmt_id, 0, b"discard-me"),
    )
    .await;
    send_pkt(&mut client, 0, &build_stmt_send_long_data(stmt_id, 0, b"")).await;
    send_pkt(&mut client, 0, &exec_ld).await;
    let (_, rows, _) = recv_binary_resultset(&mut client, true).await;
    assert_eq!(rows[0][1], 0x00, "empty chunk must NOT be NULL");
    assert_eq!(rows[0][2], 0, "empty string length = 0");

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();

    // Deferred 1153: max_allowed_packet = 1024, send 600 + 600 = 1200 bytes via SEND_LONG_DATA.
    // SEND_LONG_DATA stays silent; EXECUTE surfaces 1153 (08S01) and resets bound long data.
    let (mut client_pkt, task_pkt) = open_tidb_conn_with_vars(1006, cap, |vars| {
        vars.max_allowed_packet = 1024;
    })
    .await;
    let (stmt_id_pkt, _, _) = prepare_on_wire(&mut client_pkt, b"SELECT ?", true).await;
    let exec_ld_pkt = build_stmt_execute(
        stmt_id_pkt,
        0,
        &[0x01],
        Some((&[mysql::TypeVarString, 0x00], &[])),
    );

    send_pkt(
        &mut client_pkt,
        0,
        &build_stmt_send_long_data(stmt_id_pkt, 0, &[b'a'; 600]),
    )
    .await;
    send_pkt(
        &mut client_pkt,
        0,
        &build_stmt_send_long_data(stmt_id_pkt, 0, &[b'b'; 600]),
    )
    .await;
    // Ping confirms SEND_LONG_DATA sent no error packet on the wire.
    send_pkt(&mut client_pkt, 0, &[mysql::ComPing]).await;
    let (_, ok) = recv_pkt(&mut client_pkt).await;
    assert_eq!(ok[0], mysql::OKHeader);

    // EXECUTE now surfaces 1153 (ErrNetPacketTooLarge) and resets bound long data.
    send_pkt(&mut client_pkt, 0, &exec_ld_pkt).await;
    let (_, err_pkt) = recv_pkt(&mut client_pkt).await;
    let (code, state, _) = parse_err_code_state_msg(&err_pkt);
    assert_eq!(code, 1153);
    assert_eq!(state, "08S01");

    // Subsequent valid SEND_LONG_DATA + EXECUTE works after reset.
    send_pkt(
        &mut client_pkt,
        0,
        &build_stmt_send_long_data(stmt_id_pkt, 0, b"small"),
    )
    .await;
    send_pkt(&mut client_pkt, 0, &exec_ld_pkt).await;
    let (_, rows, _) = recv_binary_resultset(&mut client_pkt, true).await;
    assert_eq!(&rows[0][3..8], b"small");
    send_pkt(&mut client_pkt, 0, &[mysql::ComQuit]).await;
    task_pkt.await.unwrap();

    // Deferred 8175: tight tidb_mem_quota_query = 2048; SEND_LONG_DATA stays silent and
    // EXECUTE surfaces 8175 with [conn=1007], then resets MemTracker cleanly.
    let conn_id_oom = 1007;
    let (mut client_oom, task_oom) = open_tidb_conn_with_vars(conn_id_oom, cap, |vars| {
        vars.mem_quota_query = 2048;
    })
    .await;
    let (stmt_id_oom, _, _) = prepare_on_wire(&mut client_oom, b"SELECT ?", true).await;
    let exec_ld_oom = build_stmt_execute(
        stmt_id_oom,
        0,
        &[0x01],
        Some((&[mysql::TypeVarString, 0x00], &[])),
    );

    send_pkt(
        &mut client_oom,
        0,
        &build_stmt_send_long_data(stmt_id_oom, 0, &[b'x'; 1500]),
    )
    .await;
    send_pkt(
        &mut client_oom,
        0,
        &build_stmt_send_long_data(stmt_id_oom, 0, &[b'y'; 1500]),
    )
    .await;
    // Still silent on SEND_LONG_DATA!
    send_pkt(&mut client_oom, 0, &[mysql::ComPing]).await;
    let (_, ok) = recv_pkt(&mut client_oom).await;
    assert_eq!(ok[0], mysql::OKHeader);

    // EXECUTE surfaces 8175 with [conn=1007].
    send_pkt(&mut client_oom, 0, &exec_ld_oom).await;
    let (_, err_pkt) = recv_pkt(&mut client_oom).await;
    let (code, _, msg) = parse_err_code_state_msg(&err_pkt);
    assert_eq!(code, 8175);
    assert!(
        msg.contains(&format!("[conn={conn_id_oom}]")),
        "expected [conn={conn_id_oom}] in 8175 message, got: {msg}"
    );

    // After EXECUTE reset, a small valid SEND_LONG_DATA + EXECUTE works again.
    send_pkt(
        &mut client_oom,
        0,
        &build_stmt_send_long_data(stmt_id_oom, 0, b"ok"),
    )
    .await;
    send_pkt(&mut client_oom, 0, &exec_ld_oom).await;
    let (_, rows, _) = recv_binary_resultset(&mut client_oom, true).await;
    assert_eq!(&rows[0][3..5], b"ok");

    send_pkt(&mut client_oom, 0, &[mysql::ComQuit]).await;
    task_oom.await.unwrap();

    // Regression (Must #1): single-chunk oversized COM_STMT_SEND_LONG_DATA sets
    // bound_params_too_large while bound_params[0] remains None; EXECUTE returns 1153,
    // needs_reset() MUST return true so reset clears the flag and subsequent plain EXECUTE succeeds.
    let (server_io_1153, mut client_io_1153) = tokio::io::duplex(32 * 1024);
    let ctx_1153 = open_tidb_ctx_with_vars(1009, cap, |vars| {
        vars.max_allowed_packet = 1024;
    })
    .await;
    let mut cc_1153 = ClientConn::new(1009);
    cc_1153.set_capability(cap);
    cc_1153.set_conn(BufferedReadConn::new(server_io_1153));
    cc_1153.set_ctx(Some(Box::new(ctx_1153)));

    cc_1153
        .dispatch(&[&[mysql::ComStmtPrepare][..], b"SELECT ?"].concat())
        .await
        .unwrap();
    let (_, prep_ok) = recv_pkt(&mut client_io_1153).await;
    let prep_id = u32::from_le_bytes([prep_ok[1], prep_ok[2], prep_ok[3], prep_ok[4]]);
    let _ = recv_pkt(&mut client_io_1153).await;
    let _ = recv_pkt(&mut client_io_1153).await;

    // Single chunk (1200 > 1024) sets bound_params_too_large with bound_params[0] == None!
    cc_1153
        .dispatch(&build_stmt_send_long_data(prep_id, 0, &[b'a'; 1200]))
        .await
        .unwrap();
    assert!(
        cc_1153
            .get_ctx()
            .unwrap()
            .get_statement(prep_id)
            .unwrap()
            .bound_params()
            .iter()
            .all(Option::is_none),
        "single oversized chunk must leave bound_params[0] as None"
    );
    let exec_err_1153 = cc_1153
        .dispatch(&build_stmt_execute(
            prep_id,
            0,
            &[0x01],
            Some((&[mysql::TypeVarString, 0x00], &[])),
        ))
        .await
        .expect_err("first EXECUTE must fail with 1153");
    assert_eq!(exec_err_1153.code(), 1153);

    // Subsequent plain inline EXECUTE (without another SEND_LONG_DATA!) MUST succeed!
    cc_1153
        .dispatch(&build_stmt_execute(
            prep_id,
            0,
            &[0x00],
            Some((&[mysql::TypeLonglong, 0x00], &42i64.to_le_bytes())),
        ))
        .await
        .expect("subsequent plain EXECUTE must not stay poisoned by 1153");
    let (_, rows_1153, _) = recv_binary_resultset(&mut client_io_1153, true).await;
    assert_eq!(
        i64::from_le_bytes(rows_1153[0][2..10].try_into().unwrap()),
        42
    );

    // Also test malformed EXECUTE after valid SEND_LONG_DATA: reset still clears bound_params!
    cc_1153
        .dispatch(&build_stmt_send_long_data(prep_id, 0, b"stale"))
        .await
        .unwrap();
    let mut malformed = vec![mysql::ComStmtExecute];
    malformed.extend_from_slice(&prep_id.to_le_bytes());
    malformed.push(0x00);
    malformed.extend_from_slice(&1u32.to_le_bytes());
    // Missing null_bitmap / new_params_bound -> ErrMalformPacket before parse_binary_params.
    let mal_err = cc_1153
        .dispatch(&malformed)
        .await
        .expect_err("truncated EXECUTE must return ErrMalformPacket");
    assert_eq!(mal_err.code(), mysql::ErrMalformPacket.code());
    assert!(
        cc_1153
            .get_ctx()
            .unwrap()
            .get_statement(prep_id)
            .unwrap()
            .bound_params()
            .iter()
            .all(Option::is_none),
        "malformed EXECUTE must still trigger stmt.reset() to clear bound long data"
    );

    // Full ClientConn::run() wire test: single-chunk SEND_LONG_DATA hitting mem_quota_query
    // leaves bound_params[0] == None -> EXECUTE returns 8175 -> subsequent plain EXECUTE succeeds!
    let (mut client_single_oom, task_single_oom) = open_tidb_conn_with_vars(1010, cap, |vars| {
        vars.mem_quota_query = 1024;
    })
    .await;
    let (stmt_single_oom, _, _) = prepare_on_wire(&mut client_single_oom, b"SELECT ?", true).await;
    send_pkt(
        &mut client_single_oom,
        0,
        &build_stmt_send_long_data(stmt_single_oom, 0, &[b'q'; 1200]),
    )
    .await;
    send_pkt(
        &mut client_single_oom,
        0,
        &build_stmt_execute(
            stmt_single_oom,
            0,
            &[0x01],
            Some((&[mysql::TypeVarString, 0x00], &[])),
        ),
    )
    .await;
    let (_, err_8175) = recv_pkt(&mut client_single_oom).await;
    assert_eq!(parse_err_code_state_msg(&err_8175).0, 8175);

    send_pkt(
        &mut client_single_oom,
        0,
        &build_stmt_execute(
            stmt_single_oom,
            0,
            &[0x00],
            Some((&[mysql::TypeLonglong, 0x00], &99i64.to_le_bytes())),
        ),
    )
    .await;
    let (_, rows_oom_ok, _) = recv_binary_resultset(&mut client_single_oom, true).await;
    assert_eq!(
        i64::from_le_bytes(rows_oom_ok[0][2..10].try_into().unwrap()),
        99
    );
    send_pkt(&mut client_single_oom, 0, &[mysql::ComQuit]).await;
    task_single_oom.await.unwrap();
}

#[tokio::test]
async fn multi_stmt_and_leading_newline_column_names_on_tidb_context() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF | mysql::ClientMultiStatements;
    let (mut client, task) = open_tidb_conn(1011, cap).await;

    // 1. Multi-statement over ClientConn::run() wire.
    let mut query1 = vec![mysql::ComQuery];
    query1.extend_from_slice(b"SELECT 1; SELECT 1+1");
    send_pkt(&mut client, 0, &query1).await;
    let (_, c1) = recv_pkt(&mut client).await;
    assert_eq!(c1, vec![1]);
    let (_, col1) = recv_pkt(&mut client).await;
    assert_eq!(parse_column_name(&col1), "1");
    let _ = recv_pkt(&mut client).await; // row
    let _ = recv_pkt(&mut client).await; // eof (MORE_RESULTS_EXISTS)

    let (_, c2) = recv_pkt(&mut client).await;
    assert_eq!(c2, vec![1]);
    let (_, col2) = recv_pkt(&mut client).await;
    assert_eq!(parse_column_name(&col2), "1+1");
    let _ = recv_pkt(&mut client).await; // row
    let _ = recv_pkt(&mut client).await; // eof

    // 2. Leading newline over ClientConn::run() wire.
    let mut query2 = vec![mysql::ComQuery];
    query2.extend_from_slice(b"\nSELECT 1+1");
    send_pkt(&mut client, 0, &query2).await;
    let (_, c3) = recv_pkt(&mut client).await;
    assert_eq!(c3, vec![1]);
    let (_, col3) = recv_pkt(&mut client).await;
    assert_eq!(parse_column_name(&col3), "1+1");
    let _ = recv_pkt(&mut client).await; // row
    let _ = recv_pkt(&mut client).await; // eof

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();

    // 3. Direct TiDBContext::parse() + TiDBContext::execute_stmt() (uses last_parsed_sql).
    let mut ctx = open_tidb_ctx_with_vars(1012, cap, |_| {}).await;
    let (stmts, _) = ctx.parse("SELECT 1; SELECT 1+1").unwrap();
    assert_eq!(stmts.len(), 2);
    let mut iter = stmts.into_iter();
    let mut rs0 = ctx
        .execute_stmt(iter.next().unwrap())
        .await
        .unwrap()
        .unwrap();
    rs0.close(ctx.session_mut()).await.unwrap();
    let mut rs1 = ctx
        .execute_stmt(iter.next().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rs1.columns(ctx.session()).unwrap()[0].name, "1+1");
    rs1.close(ctx.session_mut()).await.unwrap();

    let (stmts_nl, _) = ctx.parse("\nSELECT 1+1").unwrap();
    let mut rs_nl = ctx
        .execute_stmt(stmts_nl.into_iter().next().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rs_nl.columns(ctx.session()).unwrap()[0].name, "1+1");
    rs_nl.close(ctx.session_mut()).await.unwrap();
}

// ---------------------------------------------------------------------------
// 3. Eager Cursor: CURSOR_TYPE_READ_ONLY, multi-batch FETCH, status flags,
//    FOR_UPDATE/SCROLLABLE rejection, RESET, and 1326
// ---------------------------------------------------------------------------

#[tokio::test]
async fn eager_cursor_multi_batch_fetch_status_transitions_and_reset() {
    // Use non-detachable multi-row ResultSet through ClientConn::execute_with_cursor to exercise
    // eager RowContainerCursor materialization, multi-batch COM_STMT_FETCH, exact-boundary
    // exhaustion, empty-result cursor, FOR_UPDATE/SCROLLABLE rejection, COM_STMT_RESET, and 1326.
    let next_calls = Arc::new(AtomicUsize::new(0));
    let fetch_notifies = Arc::new(AtomicUsize::new(0));
    let closed_flag = Arc::new(AtomicBool::new(false));
    let ctx = CursorMockCtx {
        status: mysql::ServerStatusAutocommit,
        killer: SqlKiller::new(),
        stmts: HashMap::new(),
        next_id: 0,
        batches: vec![vec![1, 2], vec![3, 4], vec![5]],
        next_calls: Arc::clone(&next_calls),
        fetch_notifies: Arc::clone(&fetch_notifies),
        closed_flag: Arc::clone(&closed_flag),
        fail_close_once: Arc::new(AtomicBool::new(false)),
        mem_root: None,
    };

    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let (mut client, server) = tokio::io::duplex(256 * 1024);
    let mut cc = ClientConn::new(1004);
    cc.set_capability(cap);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(Box::new(ctx)));
    let task = tokio::spawn(async move {
        cc.run().await;
    });

    let (stmt_id, _, _) = prepare_on_wire(&mut client, b"SELECT v FROM t", true).await;

    // Unsupported cursor flags: FOR_UPDATE (2) and SCROLLABLE (4).
    send_pkt(
        &mut client,
        0,
        &build_stmt_execute(stmt_id, mysql::CursorTypeForUpdate as u8, &[], None),
    )
    .await;
    let (_, err_pkt) = recv_pkt(&mut client).await;
    let (code, _, msg) = parse_err_code_state_msg(&err_pkt);
    assert_eq!(code, 1105);
    assert_eq!(msg, "unsupported flag: CursorTypeForUpdate");

    send_pkt(
        &mut client,
        0,
        &build_stmt_execute(stmt_id, mysql::CursorTypeScrollable as u8, &[], None),
    )
    .await;
    let (_, err_pkt) = recv_pkt(&mut client).await;
    let (code, _, msg) = parse_err_code_state_msg(&err_pkt);
    assert_eq!(code, 1105);
    assert_eq!(msg, "unsupported flag: CursorTypeScrollable");

    // FETCH before cursor is opened -> 1326 (ErrSpCursorNotOpen, SQLSTATE 24000).
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 2)).await;
    let (_, err_pkt) = recv_pkt(&mut client).await;
    let (code, state, _) = parse_err_code_state_msg(&err_pkt);
    assert_eq!(code, 1326);
    assert_eq!(state, "24000");

    // EXECUTE with CURSOR_TYPE_READ_ONLY: eagerly drains all chunks into RowContainer, closes rs,
    // and returns col_count + col_def + EOF(CURSOR_EXISTS).
    send_pkt(
        &mut client,
        0,
        &build_stmt_execute(stmt_id, mysql::CursorTypeReadOnly as u8, &[], None),
    )
    .await;
    let (_, count_pkt) = recv_pkt(&mut client).await;
    assert_eq!(count_pkt, vec![1]);
    let (_, col_pkt) = recv_pkt(&mut client).await;
    assert_eq!(parse_column_type(&col_pkt), mysql::TypeLonglong);
    let (_, eof_pkt) = recv_pkt(&mut client).await;
    let status = parse_eof_status(&eof_pkt, true);
    assert_ne!(status & mysql::ServerStatusCursorExists, 0);
    assert_eq!(status & mysql::ServerStatusLastRowSend, 0);
    assert!(
        closed_flag.load(Ordering::SeqCst),
        "eager cursor must drain and close underlying ResultSet during EXECUTE"
    );

    // Batch 1: fetch 2 rows -> rows [1, 2], EOF keeps CURSOR_EXISTS.
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 2)).await;
    let (_, r1) = recv_pkt(&mut client).await;
    let (_, r2) = recv_pkt(&mut client).await;
    let (_, eof1) = recv_pkt(&mut client).await;
    assert_eq!(i64::from_le_bytes(r1[2..10].try_into().unwrap()), 1);
    assert_eq!(i64::from_le_bytes(r2[2..10].try_into().unwrap()), 2);
    let s1 = parse_eof_status(&eof1, true);
    assert_ne!(s1 & mysql::ServerStatusCursorExists, 0);
    assert_eq!(s1 & mysql::ServerStatusLastRowSend, 0);

    // Batch 2: fetch 2 rows -> rows [3, 4], EOF keeps CURSOR_EXISTS.
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 2)).await;
    let (_, r3) = recv_pkt(&mut client).await;
    let (_, r4) = recv_pkt(&mut client).await;
    let (_, eof2) = recv_pkt(&mut client).await;
    assert_eq!(i64::from_le_bytes(r3[2..10].try_into().unwrap()), 3);
    assert_eq!(i64::from_le_bytes(r4[2..10].try_into().unwrap()), 4);
    let s2 = parse_eof_status(&eof2, true);
    assert_ne!(s2 & mysql::ServerStatusCursorExists, 0);
    assert_eq!(s2 & mysql::ServerStatusLastRowSend, 0);

    // Batch 3: fetch 2 rows -> row [5], EOF clears CURSOR_EXISTS and sets LAST_ROW_SEND!
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 2)).await;
    let (_, r5) = recv_pkt(&mut client).await;
    let (_, eof3) = recv_pkt(&mut client).await;
    assert_eq!(i64::from_le_bytes(r5[2..10].try_into().unwrap()), 5);
    let s3 = parse_eof_status(&eof3, true);
    assert_eq!(s3 & mysql::ServerStatusCursorExists, 0);
    assert_ne!(s3 & mysql::ServerStatusLastRowSend, 0);

    // Batch 4: cursor was auto-reset on exhaustion -> 1326.
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 1)).await;
    let (_, err_pkt) = recv_pkt(&mut client).await;
    assert_eq!(parse_err_code_state_msg(&err_pkt).0, 1326);

    // Re-open cursor, then COM_STMT_RESET closes active cursor and returns OK.
    send_pkt(
        &mut client,
        0,
        &build_stmt_execute(stmt_id, mysql::CursorTypeReadOnly as u8, &[], None),
    )
    .await;
    let _ = recv_pkt(&mut client).await; // col count
    let _ = recv_pkt(&mut client).await; // col def
    let _ = recv_pkt(&mut client).await; // eof

    send_pkt(&mut client, 0, &build_stmt_reset(stmt_id)).await;
    let (_, ok) = recv_pkt(&mut client).await;
    assert_eq!(ok[0], mysql::OKHeader);

    // Fetch after RESET -> 1326.
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 1)).await;
    let (_, err_pkt) = recv_pkt(&mut client).await;
    assert_eq!(parse_err_code_state_msg(&err_pkt).0, 1326);

    // Exact boundary test: 5 rows with fetch_size = 5 transitions immediately to LAST_ROW_SEND!
    send_pkt(
        &mut client,
        0,
        &build_stmt_execute(stmt_id, mysql::CursorTypeReadOnly as u8, &[], None),
    )
    .await;
    let _ = recv_pkt(&mut client).await;
    let _ = recv_pkt(&mut client).await;
    let _ = recv_pkt(&mut client).await;

    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 5)).await;
    for expected in 1..=5i64 {
        let (_, row) = recv_pkt(&mut client).await;
        assert_eq!(i64::from_le_bytes(row[2..10].try_into().unwrap()), expected);
    }
    let (_, eof_exact) = recv_pkt(&mut client).await;
    let s_exact = parse_eof_status(&eof_exact, true);
    assert_eq!(s_exact & mysql::ServerStatusCursorExists, 0);
    assert_ne!(s_exact & mysql::ServerStatusLastRowSend, 0);

    // Test COM_STMT_FETCH with unknown stmt_id -> 1243.
    send_pkt(&mut client, 0, &build_stmt_fetch(99999, 1)).await;
    let (_, err_pkt) = recv_pkt(&mut client).await;
    assert_eq!(parse_err_code_state_msg(&err_pkt).0, 1243);

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

#[tokio::test]
async fn eager_cursor_real_tidb_driver_execute_and_fetch() {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let (mut client, task) = open_tidb_conn(1005, cap).await;

    let (stmt_id, _, _) = prepare_on_wire(&mut client, b"SELECT ?", true).await;
    let exec = build_stmt_execute(
        stmt_id,
        mysql::CursorTypeReadOnly as u8,
        &[0x00],
        Some((&[mysql::TypeLonglong, 0x00], &777i64.to_le_bytes())),
    );
    send_pkt(&mut client, 0, &exec).await;
    let (_, count_pkt) = recv_pkt(&mut client).await;
    assert_eq!(count_pkt, vec![1]);
    let (_, col_pkt) = recv_pkt(&mut client).await;
    assert_eq!(parse_column_type(&col_pkt), mysql::TypeLonglong);
    let (_, eof0) = recv_pkt(&mut client).await;
    assert_ne!(
        parse_eof_status(&eof0, true) & mysql::ServerStatusCursorExists,
        0
    );

    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 10)).await;
    let (_, row) = recv_pkt(&mut client).await;
    assert_eq!(i64::from_le_bytes(row[2..10].try_into().unwrap()), 777);
    let (_, eof1) = recv_pkt(&mut client).await;
    let s1 = parse_eof_status(&eof1, true);
    assert_eq!(s1 & mysql::ServerStatusCursorExists, 0);
    assert_ne!(s1 & mysql::ServerStatusLastRowSend, 0);

    // Exhausted -> 1326.
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 1)).await;
    let (_, err_pkt) = recv_pkt(&mut client).await;
    assert_eq!(parse_err_code_state_msg(&err_pkt).0, 1326);

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

// ---------------------------------------------------------------------------
// 4. StmtFetchCmd clamping & validation
// ---------------------------------------------------------------------------

#[test]
fn stmt_fetch_cmd_clamps_to_1024_and_rejects_malformed() {
    assert!(parse::stmt_fetch_cmd(&[1, 2, 3]).is_err());
    assert!(parse::stmt_fetch_cmd(&[0u8; 9]).is_err());

    let mut data = Vec::new();
    data.extend_from_slice(&42u32.to_le_bytes());
    data.extend_from_slice(&5000u32.to_le_bytes());
    assert_eq!(parse::stmt_fetch_cmd(&data).unwrap(), (42, 1024));

    let mut data2 = Vec::new();
    data2.extend_from_slice(&7u32.to_le_bytes());
    data2.extend_from_slice(&10u32.to_le_bytes());
    assert_eq!(parse::stmt_fetch_cmd(&data2).unwrap(), (7, 10));
}

// ---------------------------------------------------------------------------
// 5. Eager CursorRowContainer in-memory MemTracker accounting + session OOM action
// ---------------------------------------------------------------------------

#[test]
fn cursor_row_container_in_memory_mem_tracker_and_oom_action() {
    let fts = vec![
        new_field_type(mysql::TypeLonglong),
        new_field_type(mysql::TypeVarString),
    ];

    // 1. Under sufficient quota: chunks stay in memory, charge MemTracker (LabelForCursorFetch),
    //    read back identically via CursorRowContainerReader, and close() releases all bytes.
    let root_mem = new_tracker(0, 64 * 1024);
    root_mem
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    root_mem.set_killer(Some(SqlKiller::new()));
    let rc = CursorRowContainer::new(fts.clone(), 16);
    rc.get_mem_tracker().set_label(LabelForCursorFetch).unwrap();
    rc.get_mem_tracker().attach_to(&root_mem).unwrap();

    for batch in 0..4i64 {
        let mut chk = chunk::new(&fts, 10, 10);
        for row in 0..10i64 {
            let id = batch * 10 + row;
            chk.append_int64(0, id);
            let s = format!("row-{id:04}-{}", "z".repeat(200));
            chk.append_string(1, s.as_bytes());
        }
        rc.add(chk).unwrap();
    }
    assert_eq!(rc.num_chunks(), 4);
    assert!(rc.get_mem_tracker().bytes_consumed() > 0);
    assert_eq!(
        rc.get_mem_tracker().bytes_consumed(),
        root_mem.bytes_consumed()
    );

    let mut reader = CursorRowContainerReader::new(Arc::clone(&rc));
    let mut read_ids = Vec::new();
    while reader.has_current() {
        let row = reader.current_row();
        let id = row.get_int64(0);
        let s = String::from_utf8(row.get_bytes(1).to_vec()).unwrap();
        assert_eq!(s, format!("row-{id:04}-{}", "z".repeat(200)));
        read_ids.push(id);
        reader.advance();
    }
    assert!(reader.error().is_none());
    assert_eq!(read_ids, (0..40i64).collect::<Vec<_>>());
    reader.close();

    rc.close().unwrap();
    assert_eq!(rc.get_mem_tracker().bytes_consumed(), 0);
    assert_eq!(root_mem.bytes_consumed(), 0);

    // 2. Under tight quota on a real session root tracker (`is_root_tracker_of_sess = true`):
    //    setting `LabelForCursorFetch` before `attach_to` preserves `PanicOnExceed` so
    //    exceeding memory triggers session OOM action (8175) cleanly (no disk spill).
    let tight_mem = new_tracker(0, 4096); // 4 KiB quota
    tight_mem
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    let killer = SqlKiller::new();
    tight_mem.set_killer(Some(Arc::clone(&killer)));
    let panic_action = PanicOnExceed::new(Some(killer), 77);
    tight_mem.set_action_on_exceed(Some(panic_action));
    let rc_oom = CursorRowContainer::new(fts.clone(), 16);
    rc_oom
        .get_mem_tracker()
        .set_label(LabelForCursorFetch)
        .unwrap();
    rc_oom.get_mem_tracker().attach_to(&tight_mem).unwrap();

    let mut oom_err = None;
    for batch in 0..4i64 {
        let mut chk = chunk::new(&fts, 10, 10);
        for row in 0..10i64 {
            let id = batch * 10 + row;
            chk.append_int64(0, id);
            let s = format!("row-{id:04}-{}", "z".repeat(200));
            chk.append_string(1, s.as_bytes());
        }
        if let Err(err) = rc_oom.add(chk) {
            oom_err = Some(err);
            break;
        }
    }
    let err = oom_err.expect("expected session OOM action to fail CursorRowContainer::add");
    assert_eq!(
        err.code(),
        tidb_base::errno::ErrMemoryExceedForQuery as isize,
        "got: {err}"
    );
    rc_oom.close().unwrap();
    assert_eq!(tight_mem.bytes_consumed(), 0);
}

// ---------------------------------------------------------------------------
// 6. Eager cursor behavior with lazy cursor deferred (D12.12) & handle_stmt_close
// ---------------------------------------------------------------------------

struct CursorTestRs {
    batches: Vec<Vec<i64>>,
    batch_idx: usize,
    next_calls: Arc<AtomicUsize>,
    fetch_notifies: Arc<AtomicUsize>,
    closed_flag: Arc<AtomicBool>,
    infos: Vec<Info>,
    fts: Vec<FieldType>,
}

impl CursorTestRs {
    fn new(
        batches: Vec<Vec<i64>>,
        next_calls: Arc<AtomicUsize>,
        fetch_notifies: Arc<AtomicUsize>,
        closed_flag: Arc<AtomicBool>,
    ) -> Self {
        let fts = vec![new_field_type(mysql::TypeLonglong)];
        let infos = vec![Info {
            name: "v".to_owned(),
            org_name: "v".to_owned(),
            column_length: 20,
            charset: 63,
            tp: mysql::TypeLonglong,
            ..Info::default()
        }];
        Self {
            batches,
            batch_idx: 0,
            next_calls,
            fetch_notifies,
            closed_flag,
            infos,
            fts,
        }
    }
}

#[async_trait]
impl ResultSet for CursorTestRs {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(chunk::new(&self.fts, 4, 4))
    }

    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        let idx = self.batch_idx;
        self.next_calls.fetch_add(1, Ordering::SeqCst);
        if idx < self.batches.len() {
            for &v in &self.batches[idx] {
                req.append_int64(0, v);
            }
            self.batch_idx += 1;
        }
        Ok(())
    }

    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.closed_flag.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed_flag.load(Ordering::SeqCst)
    }

    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.infos)
    }

    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self.fts.clone())
    }

    fn on_fetch_returned(&mut self, _ctx: &mut dyn QueryCtx) {
        self.fetch_notifies.fetch_add(1, Ordering::SeqCst);
    }
}

struct CursorTestStmt {
    id: u32,
    sql: String,
    batches: Vec<Vec<i64>>,
    next_calls: Arc<AtomicUsize>,
    fetch_notifies: Arc<AtomicUsize>,
    closed_flag: Arc<AtomicBool>,
    fail_close_once: Arc<AtomicBool>,
    rs: Option<Box<dyn CursorResultSet>>,
    rc: Option<Arc<CursorRowContainer>>,
    cursor_active: bool,
}

#[async_trait]
impl PreparedStatement for CursorTestStmt {
    fn id(&self) -> u32 {
        self.id
    }
    async fn execute(
        &mut self,
        _ctx: &mut dyn QueryCtx,
        _args: Vec<BinaryParam>,
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        Ok(Some(Box::new(CursorTestRs::new(
            self.batches.clone(),
            Arc::clone(&self.next_calls),
            Arc::clone(&self.fetch_notifies),
            Arc::clone(&self.closed_flag),
        ))))
    }
    fn append_param(&mut self, _ctx: &dyn QueryCtx, _id: usize, _data: &[u8]) -> Result<(), Error> {
        Ok(())
    }
    fn check_long_data_size(&self, _ctx: &dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }
    fn num_params(&self) -> usize {
        0
    }
    fn bound_params(&self) -> &[Option<Vec<u8>>] {
        &[]
    }
    fn set_params_type(&mut self, _t: Vec<u8>) {}
    fn get_params_type(&self) -> &[u8] {
        &[]
    }
    fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>) {
        self.rs = rs;
    }
    fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
        self.rs.as_deref_mut()
    }
    fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>> {
        self.rs.take()
    }
    async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.cursor_active = false;
        if let Some(mut rs) = self.rs.take() {
            rs.get_row_iterator().close(ctx).await;
        }
        self.rc = None;
        Ok(())
    }
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        if self.fail_close_once.swap(false, Ordering::SeqCst) {
            return Err(errors::new("injected close failure"));
        }
        self.reset(ctx).await
    }
    fn get_cursor_active(&self) -> bool {
        self.cursor_active
    }
    fn set_cursor_active(&mut self, active: bool) {
        self.cursor_active = active;
    }
    fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>) {
        self.rc = container;
    }
    fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
        self.rc.as_ref()
    }
    fn sql(&self) -> &str {
        &self.sql
    }
}

struct CursorMockCtx {
    status: u16,
    killer: Arc<SqlKiller>,
    stmts: HashMap<u32, Box<dyn PreparedStatement>>,
    next_id: u32,
    batches: Vec<Vec<i64>>,
    next_calls: Arc<AtomicUsize>,
    fetch_notifies: Arc<AtomicUsize>,
    closed_flag: Arc<AtomicBool>,
    fail_close_once: Arc<AtomicBool>,
    mem_root: Option<Arc<tidb_memory::tracker::Tracker>>,
}

#[async_trait]
impl QueryCtx for CursorMockCtx {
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
        Vec::new()
    }
    fn warning_count(&self) -> u16 {
        0
    }
    fn max_allowed_packet(&self) -> u64 {
        64 * 1024 * 1024
    }
    fn connection_id(&self) -> u64 {
        2001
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
    fn get_global_system_var(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        Ok((user.to_owned(), host.to_owned()))
    }
    fn auth_plugin_for_user(&self, _u: &str, _h: &str) -> Result<String, Error> {
        Ok(mysql::AuthNativePassword.to_owned())
    }
    async fn auth(
        &mut self,
        _u: &UserIdentity,
        _a: &[u8],
        _s: &[u8],
        _unix: bool,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn auth_without_verification(&mut self, _u: &UserIdentity) -> bool {
        true
    }
    fn set_port(&mut self, _port: &str) {}
    fn set_compression_level(&mut self, _level: i32) {}
    fn set_compression_algorithm(&mut self, _alg: isize) {}
    fn has_connection_admin_priv(&self) -> bool {
        false
    }
    fn set_client_capability(&mut self, _cap: u32) {}
    fn set_collation(&mut self, _co: i32) -> Result<(), Error> {
        Ok(())
    }
    fn set_session_manager(&mut self, _sm: Option<Arc<dyn SessionManager>>) {}
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        None
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn parse(&mut self, _sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        Ok((Vec::new(), Vec::new()))
    }
    async fn execute_stmt(
        &mut self,
        _stmt: QueryStmt,
    ) -> Result<Option<Box<dyn ResultSet>>, Error> {
        Ok(None)
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
    async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
        self.next_id += 1;
        let id = self.next_id;
        let col = Info {
            name: "v".to_owned(),
            org_name: "v".to_owned(),
            column_length: 20,
            charset: 63,
            tp: mysql::TypeLonglong,
            ..Info::default()
        };
        self.stmts.insert(
            id,
            Box::new(CursorTestStmt {
                id,
                sql: sql.to_owned(),
                batches: self.batches.clone(),
                next_calls: Arc::clone(&self.next_calls),
                fetch_notifies: Arc::clone(&self.fetch_notifies),
                closed_flag: Arc::clone(&self.closed_flag),
                fail_close_once: Arc::clone(&self.fail_close_once),
                rs: None,
                rc: None,
                cursor_active: false,
            }),
        );
        Ok((id, vec![col], Vec::new()))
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
        if on {
            self.status |= flag;
        } else {
            self.status &= !flag;
        }
    }
    fn mem_tracker(&self) -> Option<Arc<tidb_memory::tracker::Tracker>> {
        self.mem_root.clone()
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

#[tokio::test]
async fn lazy_cursor_flag_executes_eagerly_and_closes_result_set() {
    // 1. Even with @@tidb_enable_lazy_cursor_fetch = ON on a real TiDBDriver connection,
    //    cursor execution runs eagerly and returns all rows via COM_STMT_FETCH.
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let (mut client, task) =
        open_tidb_conn_with_vars(2001, cap, |vars| vars.enable_lazy_cursor_fetch = true).await;

    let (stmt_id, _, _) = prepare_on_wire(&mut client, b"SELECT ?", true).await;
    let exec = build_stmt_execute(
        stmt_id,
        mysql::CursorTypeReadOnly as u8,
        &[0x00],
        Some((&[mysql::TypeLonglong, 0x00], &919i64.to_le_bytes())),
    );
    send_pkt(&mut client, 0, &exec).await;
    let (_, count_pkt) = recv_pkt(&mut client).await;
    assert_eq!(count_pkt, vec![1]);
    let _ = recv_pkt(&mut client).await; // col def
    let (_, eof0) = recv_pkt(&mut client).await;
    assert_ne!(
        parse_eof_status(&eof0, true) & mysql::ServerStatusCursorExists,
        0
    );

    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 1)).await;
    let (_, row) = recv_pkt(&mut client).await;
    assert_eq!(i64::from_le_bytes(row[2..10].try_into().unwrap()), 919);
    let (_, eof1) = recv_pkt(&mut client).await;
    let s1 = parse_eof_status(&eof1, true);
    assert_eq!(s1 & mysql::ServerStatusCursorExists, 0);
    assert_ne!(s1 & mysql::ServerStatusLastRowSend, 0);

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();

    // 2. Verify via CursorMockCtx that EXECUTE eagerly drains and closes the ResultSet.
    let next_calls = Arc::new(AtomicUsize::new(0));
    let fetch_notifies = Arc::new(AtomicUsize::new(0));
    let closed_flag = Arc::new(AtomicBool::new(false));
    let mock_ctx = CursorMockCtx {
        status: mysql::ServerStatusAutocommit,
        killer: SqlKiller::new(),
        stmts: HashMap::new(),
        next_id: 0,
        batches: vec![vec![10, 20]],
        next_calls: Arc::clone(&next_calls),
        fetch_notifies: Arc::clone(&fetch_notifies),
        closed_flag: Arc::clone(&closed_flag),
        fail_close_once: Arc::new(AtomicBool::new(false)),
        mem_root: None,
    };
    let (mut mock_client, mock_server) = tokio::io::duplex(16 * 1024);
    let mut mock_cc = ClientConn::new(2011);
    mock_cc.set_capability(cap);
    mock_cc.set_conn(BufferedReadConn::new(mock_server));
    mock_cc.set_ctx(Some(Box::new(mock_ctx)));
    let mock_task = tokio::spawn(async move {
        mock_cc.run().await;
    });
    let (mock_id, _, _) = prepare_on_wire(&mut mock_client, b"SELECT v FROM t", true).await;
    send_pkt(
        &mut mock_client,
        0,
        &build_stmt_execute(mock_id, mysql::CursorTypeReadOnly as u8, &[], None),
    )
    .await;
    let _ = recv_pkt(&mut mock_client).await;
    let _ = recv_pkt(&mut mock_client).await;
    let _ = recv_pkt(&mut mock_client).await;
    assert!(
        closed_flag.load(Ordering::SeqCst),
        "cursor EXECUTE must drain and close ResultSet eagerly"
    );
    assert!(next_calls.load(Ordering::SeqCst) >= 2);
    assert_eq!(
        fetch_notifies.load(Ordering::SeqCst),
        0,
        "eager cursor EXECUTE must not call rs.on_fetch_returned (Go tidbCursorResultSet is not a FetchNotifier)"
    );
    send_pkt(&mut mock_client, 0, &[mysql::ComQuit]).await;
    mock_task.await.unwrap();
}

#[tokio::test]
async fn handle_stmt_close_restores_statement_when_close_fails() {
    let ctx = CursorMockCtx {
        status: mysql::ServerStatusAutocommit,
        killer: SqlKiller::new(),
        stmts: HashMap::new(),
        next_id: 0,
        batches: vec![vec![1]],
        next_calls: Arc::new(AtomicUsize::new(0)),
        fetch_notifies: Arc::new(AtomicUsize::new(0)),
        closed_flag: Arc::new(AtomicBool::new(false)),
        fail_close_once: Arc::new(AtomicBool::new(true)),
        mem_root: None,
    };

    let (mut client, server) = tokio::io::duplex(16 * 1024);
    let mut cc = ClientConn::new(2002);
    cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(Box::new(ctx)));

    cc.dispatch(&{
        let mut p = vec![mysql::ComStmtPrepare];
        p.extend_from_slice(b"SELECT 1");
        p
    })
    .await
    .unwrap();
    let (_, hdr) = recv_pkt(&mut client).await;
    let stmt_id = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    let _ = recv_pkt(&mut client).await;

    let close_pkt = build_stmt_close(stmt_id);
    // First close fails: handle MUST stay registered in ctx.stmts.
    let err = cc.dispatch(&close_pkt).await.unwrap_err();
    assert!(
        err.to_string().contains("injected close failure"),
        "got: {err}"
    );
    assert!(
        cc.get_ctx().unwrap().get_statement(stmt_id).is_some(),
        "statement handle must not be lost when close() returns Err"
    );

    // Second close succeeds and removes the handle.
    cc.dispatch(&close_pkt).await.unwrap();
    assert!(cc.get_ctx().unwrap().get_statement(stmt_id).is_none());
}

#[tokio::test]
async fn stmt_execute_binary_param_uses_current_type_ctx_and_preserves_warnings() {
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let driver =
        TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory).with_info_schema(is);
    let ctx = driver
        .open_ctx(
            2003,
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF,
            mysql::DefaultCollationID as u8,
            "",
            None,
        )
        .await
        .unwrap();

    let (mut client, server) = tokio::io::duplex(64 * 1024);
    let mut cc = ClientConn::new(2003);
    cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(ctx));

    // Prepare SELECT ? first, then install a non-SELECT StatementContext whose
    // `reset_context_of_stmt` sets `ignore_truncate_err = true` and `truncate_as_warning = false`,
    // plus a stale prior warning. Before Should-Fix 1, `ExecBinaryParam` ran with that stale
    // `TypeContext` (suppressing truncation warnings) and any emitted warnings were wiped by
    // `reset_context_of_stmt`.
    let mut prep_pkt = vec![mysql::ComStmtPrepare];
    prep_pkt.extend_from_slice(b"SELECT ?");
    cc.dispatch(&prep_pkt).await.unwrap();
    let (_, hdr) = recv_pkt(&mut client).await;
    let stmt_id = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    let _ = recv_pkt(&mut client).await; // param meta
    let _ = recv_pkt(&mut client).await; // col meta

    let show_stmt = tidb_parser::parse("SHOW VARIABLES", &tidb_parser::ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    {
        let se = cc.get_ctx_mut().unwrap().as_tidb_session_mut().unwrap();
        tidb_executor::select::reset_context_of_stmt(se.core_mut(), &show_stmt, "SHOW VARIABLES")
            .unwrap();
        se.vars_mut()
            .stmt_ctx()
            .append_warning(errors::new("stale previous warning"));
        assert!(!se.vars().stmt_ctx().type_flags().truncate_as_warning());
        assert!(se.vars().stmt_ctx().type_flags().ignore_truncate_err());
    }

    // Execute SELECT ? with an over-precise NEWDECIMAL (> 81 digits -> ErrTruncated ->
    // WarnDataTruncated 1265 when SELECT's `truncate_as_warning` TypeContext is active).
    let over_precise = format!("0.{}", "1".repeat(90));
    let mut param_bytes = vec![u8::try_from(over_precise.len()).unwrap()];
    param_bytes.extend_from_slice(over_precise.as_bytes());
    let exec_pkt = build_stmt_execute(
        stmt_id,
        0,
        &[0x00],
        Some((&[mysql::TypeNewDecimal, 0x00], &param_bytes)),
    );
    cc.dispatch(&exec_pkt).await.unwrap();
    let _ = recv_pkt(&mut client).await; // col count
    let _ = recv_pkt(&mut client).await; // col def
    let _ = recv_pkt(&mut client).await; // binary row
    let (_, eof) = recv_pkt(&mut client).await;
    let warns = cc.get_ctx().unwrap().warnings();
    assert_eq!(
        parse_eof_warnings(&eof, true),
        u16::try_from(warns.len()).unwrap(),
        "wire EOF packet warning count must match StmtCtx warnings ({warns:?})"
    );
    assert!(
        warns
            .iter()
            .all(|w| !w.err.to_string().contains("stale previous warning")),
        "prior warning must be wiped by reset_context_of_stmt, got: {warns:?}"
    );
    assert_eq!(
        warns[0].err.code(),
        mysql::WarnDataTruncated as isize,
        "expected ExecBinaryParam WarnDataTruncated (1265), got: {warns:?}"
    );
    assert!(
        cc.get_ctx()
            .unwrap()
            .as_tidb_session()
            .unwrap()
            .vars()
            .stmt_ctx()
            .type_flags()
            .truncate_as_warning()
    );
}

// ---------------------------------------------------------------------------
// 7. preparedStmt2String / GetLastStmtInConn formatting
// ---------------------------------------------------------------------------

#[tokio::test]
async fn prepared_stmt_string_formatting_and_last_stmt_in_conn() {
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let driver =
        TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory).with_info_schema(is);
    let ctx = driver
        .open_ctx(
            3001,
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF,
            mysql::DefaultCollationID as u8,
            "",
            None,
        )
        .await
        .unwrap();

    let (mut client, server) = tokio::io::duplex(64 * 1024);
    let mut cc = ClientConn::new(3001);
    cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(ctx));

    // Prepare directly via dispatch so last_packet is populated too.
    let mut prep_pkt = vec![mysql::ComStmtPrepare];
    prep_pkt.extend_from_slice(b"SELECT ? + 1");
    cc.dispatch(&prep_pkt).await.unwrap();
    let (_, hdr) = recv_pkt(&mut client).await;
    let stmt_id = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    let _ = recv_pkt(&mut client).await; // param meta
    let _ = recv_pkt(&mut client).await; // col meta

    assert_eq!(cc.prepared_stmt_to_string_no_args(stmt_id), "SELECT ? + 1");
    assert_eq!(
        cc.prepared_stmt_to_string_no_args(999),
        "prepared statement not found, ID: 999"
    );
    assert!(
        cc.prepared_stmt_id_to_cache_prepared_stmt(stmt_id)
            .0
            .is_some()
    );
    assert!(!cc.prepared_stmt_id_to_cache_prepared_stmt(stmt_id).1);

    let exec_pkt = build_stmt_execute(
        stmt_id,
        0,
        &[0x00],
        Some((&[mysql::TypeLonglong, 0x00], &10i64.to_le_bytes())),
    );
    cc.dispatch(&exec_pkt).await.unwrap();
    let last = GetLastStmtInConn::new(&cc).format();
    assert!(
        last.contains("SELECT ? + 1"),
        "GetLastStmtInConn for COM_STMT_EXECUTE should contain prepared SQL, got: {last}"
    );
}

// ---------------------------------------------------------------------------
// 8. OnStmtErrorForNextAction retry & txn_err replacement (#581 parity)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn execute_plan_cache_stmt_retries_and_replaces_txn_err_via_on_stmt_error() {
    use parking_lot::Mutex;
    use tidb_sessiontxn::{StmtErrorAction, StmtErrorHandlePoint};

    struct RetryStmt {
        id: u32,
        fail_first: bool,
        retrying_observed: Arc<Mutex<Vec<bool>>>,
        core: tidb_server::driver_tidb::PreparedStmtCore,
    }

    #[async_trait]
    impl PreparedStatement for RetryStmt {
        fn id(&self) -> u32 {
            self.id
        }
        async fn execute(
            &mut self,
            ctx: &mut dyn QueryCtx,
            _args: Vec<BinaryParam>,
        ) -> Result<Option<Box<dyn ResultSet>>, Error> {
            let retries = ctx
                .as_any()
                .downcast_ref::<RetryMockCtx>()
                .unwrap()
                .retries
                .load(Ordering::SeqCst);
            self.retrying_observed.lock().push(retries > 0);
            if self.fail_first {
                self.fail_first = false;
                return Err(tidb_base::errors::new("initial query error"));
            }
            Ok(None)
        }
        fn append_param(
            &mut self,
            ctx: &dyn QueryCtx,
            id: usize,
            data: &[u8],
        ) -> Result<(), Error> {
            self.core.append_param(ctx, id, data)
        }
        fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
            self.core.check_long_data_size(ctx)
        }
        fn num_params(&self) -> usize {
            0
        }
        fn bound_params(&self) -> &[Option<Vec<u8>>] {
            self.core.bound_params()
        }
        fn set_params_type(&mut self, pt: Vec<u8>) {
            self.core.set_params_type(pt);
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
            self.core.reset(ctx).await
        }
        fn get_cursor_active(&self) -> bool {
            self.core.get_cursor_active()
        }
        fn set_cursor_active(&mut self, active: bool) {
            self.core.set_cursor_active(active);
        }
        fn store_row_container(&mut self, rc: Option<Arc<CursorRowContainer>>) {
            self.core.store_row_container(rc);
        }
        fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
            self.core.get_row_container()
        }
        fn sql(&self) -> &str {
            "SELECT 1"
        }
    }

    struct RetryMockCtx {
        killer: Arc<SqlKiller>,
        stmts: HashMap<u32, Box<dyn PreparedStatement>>,
        retries: AtomicUsize,
        retrying_flags: Arc<Mutex<Vec<bool>>>,
        points: Arc<Mutex<Vec<StmtErrorHandlePoint>>>,
        replace_txn_err: bool,
    }

    #[async_trait]
    impl QueryCtx for RetryMockCtx {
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
            Vec::new()
        }
        fn warning_count(&self) -> u16 {
            0
        }
        fn max_allowed_packet(&self) -> u64 {
            64 * 1024 * 1024
        }
        fn connection_id(&self) -> u64 {
            4001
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
        fn get_global_system_var(&self, _name: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
            Ok((user.to_owned(), host.to_owned()))
        }
        fn auth_plugin_for_user(&self, _u: &str, _h: &str) -> Result<String, Error> {
            Ok(mysql::AuthNativePassword.to_owned())
        }
        async fn auth(
            &mut self,
            _u: &UserIdentity,
            _a: &[u8],
            _s: &[u8],
            _unix: bool,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn set_port(&mut self, _port: &str) {}
        fn set_compression_level(&mut self, _level: i32) {}
        fn set_compression_algorithm(&mut self, _alg: isize) {}
        fn has_connection_admin_priv(&self) -> bool {
            false
        }
        fn set_client_capability(&mut self, _cap: u32) {}
        fn set_collation(&mut self, _co: i32) -> Result<(), Error> {
            Ok(())
        }
        fn set_session_manager(&mut self, _sm: Option<Arc<dyn SessionManager>>) {}
        fn show_process(&self) -> Option<Arc<ProcessInfo>> {
            None
        }
        fn sql_killer(&self) -> Arc<SqlKiller> {
            Arc::clone(&self.killer)
        }
        fn parse(&mut self, _sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
            Ok((Vec::new(), Vec::new()))
        }
        async fn execute_stmt(
            &mut self,
            _stmt: QueryStmt,
        ) -> Result<Option<Box<dyn ResultSet>>, Error> {
            Ok(None)
        }
        async fn prepare(&mut self, _sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
            Ok((1, Vec::new(), Vec::new()))
        }
        fn close(&mut self) -> Result<(), Error> {
            Ok(())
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
        fn on_stmt_error_for_next_action(
            &mut self,
            point: StmtErrorHandlePoint,
            err: Error,
        ) -> (StmtErrorAction, Result<(), Error>) {
            self.points.lock().push(point);
            if self.replace_txn_err {
                return (
                    StmtErrorAction::StmtActionNoIdea,
                    Err(tidb_base::errors::new("replaced txn error")),
                );
            }
            let _ = err;
            (StmtErrorAction::StmtActionRetryReady, Ok(()))
        }
        fn set_retrying(&mut self, retrying: bool) {
            self.retrying_flags.lock().push(retrying);
            if retrying {
                self.retries.fetch_add(1, Ordering::SeqCst);
            }
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
    }

    // 1. Transparent 1-shot retry via StmtActionRetryReady.
    let points = Arc::new(Mutex::new(Vec::new()));
    let retrying_flags = Arc::new(Mutex::new(Vec::new()));
    let exec_retries = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = RetryMockCtx {
        killer: SqlKiller::new(),
        stmts: HashMap::new(),
        retries: AtomicUsize::new(0),
        retrying_flags: Arc::clone(&retrying_flags),
        points: Arc::clone(&points),
        replace_txn_err: false,
    };
    ctx.stmts.insert(
        1,
        Box::new(RetryStmt {
            id: 1,
            fail_first: true,
            retrying_observed: Arc::clone(&exec_retries),
            core: tidb_server::driver_tidb::PreparedStmtCore::new(1, 0, "SELECT 1".to_owned()),
        }),
    );

    let (mut client, server) = tokio::io::duplex(16 * 1024);
    let mut cc = ClientConn::new(4001);
    cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(Box::new(ctx)));

    let exec_pkt = build_stmt_execute(1, 0, &[], None);
    cc.dispatch(&exec_pkt).await.unwrap();
    let (_, ok) = recv_pkt(&mut client).await;
    assert_eq!(ok[0], mysql::OKHeader);
    assert_eq!(
        *points.lock(),
        vec![StmtErrorHandlePoint::StmtErrAfterQuery]
    );
    assert_eq!(*retrying_flags.lock(), vec![true, false]);
    assert_eq!(*exec_retries.lock(), vec![false, true]);

    // 2. Error replacement when on_stmt_error_for_next_action returns Err(txn_err).
    let mut ctx2 = RetryMockCtx {
        killer: SqlKiller::new(),
        stmts: HashMap::new(),
        retries: AtomicUsize::new(0),
        retrying_flags: Arc::new(Mutex::new(Vec::new())),
        points: Arc::new(Mutex::new(Vec::new())),
        replace_txn_err: true,
    };
    ctx2.stmts.insert(
        1,
        Box::new(RetryStmt {
            id: 1,
            fail_first: true,
            retrying_observed: Arc::new(Mutex::new(Vec::new())),
            core: tidb_server::driver_tidb::PreparedStmtCore::new(1, 0, "SELECT 1".to_owned()),
        }),
    );
    let (_c2, s2) = tokio::io::duplex(16 * 1024);
    let mut cc2 = ClientConn::new(4002);
    cc2.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
    cc2.set_conn(BufferedReadConn::new(s2));
    cc2.set_ctx(Some(Box::new(ctx2)));
    let err = cc2.dispatch(&exec_pkt).await.unwrap_err();
    assert!(err.to_string().contains("replaced txn error"), "got: {err}");
}

#[tokio::test]
async fn cursor_execute_preserves_session_root_oom_action_8175() {
    // Regression: execute_with_cursor must call set_label(LabelForCursorFetch) BEFORE
    // attach_to(mem_root). When mem_root has `is_root_tracker_of_sess = true` (as in real
    // SessionVars), calling set_label after attach_to detaches the child and clears
    // `action_on_exceed` on mem_root, silently bypassing PanicOnExceed (8175).
    let killer = SqlKiller::new();
    let mem_root = new_tracker(0, 256); // 256 B quota; 8 chunks x 4 INT64 rows easily exceed it
    mem_root
        .is_root_tracker_of_sess
        .store(true, Ordering::SeqCst);
    mem_root.set_killer(Some(Arc::clone(&killer)));
    mem_root.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 4003)));

    let batches: Vec<Vec<i64>> = (0..8)
        .map(|b| vec![b * 4, b * 4 + 1, b * 4 + 2, b * 4 + 3])
        .collect();
    let ctx = CursorMockCtx {
        status: mysql::ServerStatusAutocommit,
        killer: Arc::clone(&killer),
        stmts: HashMap::new(),
        next_id: 0,
        batches,
        next_calls: Arc::new(AtomicUsize::new(0)),
        fetch_notifies: Arc::new(AtomicUsize::new(0)),
        closed_flag: Arc::new(AtomicBool::new(false)),
        fail_close_once: Arc::new(AtomicBool::new(false)),
        mem_root: Some(Arc::clone(&mem_root)),
    };

    let (mut client, server) = tokio::io::duplex(16 * 1024);
    let mut cc = ClientConn::new(4003);
    cc.set_capability(mysql::ClientProtocol41 | mysql::ClientDeprecateEOF);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(Box::new(ctx)));

    let mut prep_pkt = vec![mysql::ComStmtPrepare];
    prep_pkt.extend_from_slice(b"SELECT v FROM big");
    cc.dispatch(&prep_pkt).await.unwrap();
    let (_, ok) = recv_pkt(&mut client).await;
    assert_eq!(ok[0], mysql::OKHeader);
    let stmt_id = u32::from_le_bytes([ok[1], ok[2], ok[3], ok[4]]);
    let _ = recv_pkt(&mut client).await; // 1 column def

    let exec_pkt = build_stmt_execute(stmt_id, mysql::CursorTypeReadOnly as u8, &[], None);
    let err = cc.dispatch(&exec_pkt).await.unwrap_err();
    assert_eq!(
        err.code(),
        tidb_base::errno::ErrMemoryExceedForQuery as isize,
        "expected 8175 OOM cancel on cursor materialization, got: {err}"
    );
    assert_eq!(
        mem_root.bytes_consumed(),
        0,
        "failed cursor materialization must release RowContainer memory"
    );
    // Statement remains registered with no active cursor: COM_STMT_FETCH returns 1326.
    let mut fetch_pkt = vec![mysql::ComStmtFetch];
    fetch_pkt.extend_from_slice(&stmt_id.to_le_bytes());
    fetch_pkt.extend_from_slice(&1u32.to_le_bytes());
    let fetch_err = cc.dispatch(&fetch_pkt).await.unwrap_err();
    assert_eq!(
        fetch_err.code(),
        mysql::ErrSpCursorNotOpen as isize,
        "failed cursor open must leave statement registered without active cursor, got: {fetch_err}"
    );
}

/// D12.12 Slice 5a: lazy cursor fetch (`tidb_enable_lazy_cursor_fetch = ON`) pulls chunks on
/// demand during `COM_STMT_FETCH` without draining during `COM_STMT_EXECUTE`, and closes the
/// detached result set on exhaustion or `COM_STMT_CLOSE`.
#[tokio::test]
async fn lazy_cursor_fetch_streams_chunks_on_demand_and_closes_on_stmt_close() {
    use tidb_server::driver::TryDetachResult;

    struct LazyDetachRs {
        inner: CursorTestRs,
        detach_calls: Arc<AtomicUsize>,
        detached_closed: Arc<AtomicBool>,
    }

    #[async_trait]
    impl ResultSet for LazyDetachRs {
        fn new_chunk(&mut self) -> Result<Chunk, Error> {
            self.inner.new_chunk()
        }
        async fn next(&mut self, ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
            self.inner.next(ctx, req).await
        }
        async fn finish(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
            self.inner.finish(ctx).await
        }
        async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
            self.inner.close(ctx).await
        }
        fn is_closed(&self) -> bool {
            self.inner.is_closed()
        }
        fn columns<'a>(&'a mut self, ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
            self.inner.columns(ctx)
        }
        fn field_types(&mut self, ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
            self.inner.field_types(ctx)
        }
        async fn try_detach(&mut self, _ctx: &mut dyn QueryCtx) -> Result<TryDetachResult, Error> {
            self.detach_calls.fetch_add(1, Ordering::SeqCst);
            let detached = CursorTestRs::new(
                self.inner.batches.clone(),
                Arc::clone(&self.inner.next_calls),
                Arc::clone(&self.inner.fetch_notifies),
                Arc::clone(&self.detached_closed),
            );
            Ok(TryDetachResult::Detached(Box::new(detached)))
        }
    }

    struct LazyStmt {
        inner: CursorTestStmt,
        detach_calls: Arc<AtomicUsize>,
        detached_closed: Arc<AtomicBool>,
    }

    #[async_trait]
    impl PreparedStatement for LazyStmt {
        fn id(&self) -> u32 {
            self.inner.id()
        }
        async fn execute(
            &mut self,
            _ctx: &mut dyn QueryCtx,
            _args: Vec<BinaryParam>,
        ) -> Result<Option<Box<dyn ResultSet>>, Error> {
            let rs = LazyDetachRs {
                inner: CursorTestRs::new(
                    self.inner.batches.clone(),
                    Arc::clone(&self.inner.next_calls),
                    Arc::clone(&self.inner.fetch_notifies),
                    Arc::clone(&self.inner.closed_flag),
                ),
                detach_calls: Arc::clone(&self.detach_calls),
                detached_closed: Arc::clone(&self.detached_closed),
            };
            Ok(Some(Box::new(rs)))
        }
        fn append_param(
            &mut self,
            ctx: &dyn QueryCtx,
            id: usize,
            data: &[u8],
        ) -> Result<(), Error> {
            self.inner.append_param(ctx, id, data)
        }
        fn check_long_data_size(&self, ctx: &dyn QueryCtx) -> Result<(), Error> {
            self.inner.check_long_data_size(ctx)
        }
        fn num_params(&self) -> usize {
            self.inner.num_params()
        }
        fn bound_params(&self) -> &[Option<Vec<u8>>] {
            self.inner.bound_params()
        }
        fn set_params_type(&mut self, t: Vec<u8>) {
            self.inner.set_params_type(t)
        }
        fn get_params_type(&self) -> &[u8] {
            self.inner.get_params_type()
        }
        fn store_result_set(&mut self, rs: Option<Box<dyn CursorResultSet>>) {
            self.inner.store_result_set(rs)
        }
        fn get_result_set(&mut self) -> Option<&mut (dyn CursorResultSet + 'static)> {
            self.inner.get_result_set()
        }
        fn take_result_set(&mut self) -> Option<Box<dyn CursorResultSet>> {
            self.inner.take_result_set()
        }
        async fn reset(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
            self.inner.reset(ctx).await
        }
        async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
            self.inner.close(ctx).await
        }
        fn get_cursor_active(&self) -> bool {
            self.inner.get_cursor_active()
        }
        fn set_cursor_active(&mut self, active: bool) {
            self.inner.set_cursor_active(active)
        }
        fn store_row_container(&mut self, container: Option<Arc<CursorRowContainer>>) {
            self.inner.store_row_container(container)
        }
        fn get_row_container(&self) -> Option<&Arc<CursorRowContainer>> {
            self.inner.get_row_container()
        }
        fn sql(&self) -> &str {
            self.inner.sql()
        }
    }

    struct LazyCtx {
        inner: CursorMockCtx,
        detach_calls: Arc<AtomicUsize>,
        detached_closed: Arc<AtomicBool>,
    }

    #[async_trait]
    impl QueryCtx for LazyCtx {
        fn status(&self) -> u16 {
            self.inner.status()
        }
        fn last_insert_id(&self) -> u64 {
            self.inner.last_insert_id()
        }
        fn last_message(&self) -> String {
            self.inner.last_message()
        }
        fn affected_rows(&self) -> u64 {
            self.inner.affected_rows()
        }
        fn warnings(&self) -> Vec<SQLWarn> {
            self.inner.warnings()
        }
        fn warning_count(&self) -> u16 {
            self.inner.warning_count()
        }
        fn max_allowed_packet(&self) -> u64 {
            self.inner.max_allowed_packet()
        }
        fn connection_id(&self) -> u64 {
            2020
        }
        fn session_alias(&self) -> String {
            self.inner.session_alias()
        }
        fn enable_redact_log(&self) -> String {
            self.inner.enable_redact_log()
        }
        fn set_connection_status(&mut self, status: i32) {
            self.inner.set_connection_status(status)
        }
        fn add_in_packet_bytes(&self, bytes: u64) {
            self.inner.add_in_packet_bytes(bytes)
        }
        fn add_out_packet_bytes(&self, bytes: u64) {
            self.inner.add_out_packet_bytes(bytes)
        }
        fn get_character_set_results(&mut self) -> Result<String, Error> {
            self.inner.get_character_set_results()
        }
        fn get_character_set_client(&mut self) -> Result<String, Error> {
            self.inner.get_character_set_client()
        }
        fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
            self.inner.get_global_system_var(name)
        }
        fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
            self.inner.match_identity(user, host)
        }
        fn auth_plugin_for_user(&self, u: &str, h: &str) -> Result<String, Error> {
            self.inner.auth_plugin_for_user(u, h)
        }
        async fn auth(
            &mut self,
            u: &UserIdentity,
            a: &[u8],
            s: &[u8],
            unix: bool,
        ) -> Result<(), Error> {
            self.inner.auth(u, a, s, unix).await
        }
        fn auth_without_verification(&mut self, u: &UserIdentity) -> bool {
            self.inner.auth_without_verification(u)
        }
        fn set_port(&mut self, port: &str) {
            self.inner.set_port(port)
        }
        fn set_compression_level(&mut self, level: i32) {
            self.inner.set_compression_level(level)
        }
        fn set_compression_algorithm(&mut self, alg: isize) {
            self.inner.set_compression_algorithm(alg)
        }
        fn has_connection_admin_priv(&self) -> bool {
            self.inner.has_connection_admin_priv()
        }
        fn set_client_capability(&mut self, cap: u32) {
            self.inner.set_client_capability(cap)
        }
        fn set_collation(&mut self, co: i32) -> Result<(), Error> {
            self.inner.set_collation(co)
        }
        fn set_session_manager(&mut self, sm: Option<Arc<dyn SessionManager>>) {
            self.inner.set_session_manager(sm)
        }
        fn show_process(&self) -> Option<Arc<ProcessInfo>> {
            self.inner.show_process()
        }
        fn sql_killer(&self) -> Arc<SqlKiller> {
            self.inner.sql_killer()
        }
        fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
            self.inner.parse(sql)
        }
        async fn execute_stmt(
            &mut self,
            stmt: QueryStmt,
        ) -> Result<Option<Box<dyn ResultSet>>, Error> {
            self.inner.execute_stmt(stmt).await
        }
        fn close(&mut self) -> Result<(), Error> {
            self.inner.close()
        }
        async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<Info>, Vec<Info>), Error> {
            self.inner.next_id += 1;
            let id = self.inner.next_id;
            let col = Info {
                name: "v".to_owned(),
                org_name: "v".to_owned(),
                column_length: 20,
                charset: 63,
                tp: mysql::TypeLonglong,
                ..Info::default()
            };
            self.inner.stmts.insert(
                id,
                Box::new(LazyStmt {
                    inner: CursorTestStmt {
                        id,
                        sql: sql.to_owned(),
                        batches: self.inner.batches.clone(),
                        next_calls: Arc::clone(&self.inner.next_calls),
                        fetch_notifies: Arc::clone(&self.inner.fetch_notifies),
                        closed_flag: Arc::clone(&self.inner.closed_flag),
                        fail_close_once: Arc::clone(&self.inner.fail_close_once),
                        rs: None,
                        rc: None,
                        cursor_active: false,
                    },
                    detach_calls: Arc::clone(&self.detach_calls),
                    detached_closed: Arc::clone(&self.detached_closed),
                }),
            );
            Ok((id, vec![col], Vec::new()))
        }
        fn get_statement(&self, stmt_id: u32) -> Option<&dyn PreparedStatement> {
            self.inner.get_statement(stmt_id)
        }
        fn take_statement(&mut self, stmt_id: u32) -> Option<Box<dyn PreparedStatement>> {
            self.inner.take_statement(stmt_id)
        }
        fn put_statement(&mut self, stmt: Box<dyn PreparedStatement>) {
            self.inner.put_statement(stmt);
        }
        fn set_status_flag(&mut self, flag: u16, on: bool) {
            self.inner.set_status_flag(flag, on);
        }
        fn enable_lazy_cursor_fetch(&self) -> bool {
            true
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
    }

    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let next_calls = Arc::new(AtomicUsize::new(0));
    let detach_calls = Arc::new(AtomicUsize::new(0));
    let orig_closed = Arc::new(AtomicBool::new(false));
    let detached_closed = Arc::new(AtomicBool::new(false));
    let ctx = LazyCtx {
        inner: CursorMockCtx {
            status: mysql::ServerStatusAutocommit,
            killer: SqlKiller::new(),
            stmts: HashMap::new(),
            next_id: 0,
            batches: vec![vec![10, 20, 30], vec![40]],
            next_calls: Arc::clone(&next_calls),
            fetch_notifies: Arc::new(AtomicUsize::new(0)),
            closed_flag: Arc::clone(&orig_closed),
            fail_close_once: Arc::new(AtomicBool::new(false)),
            mem_root: None,
        },
        detach_calls: Arc::clone(&detach_calls),
        detached_closed: Arc::clone(&detached_closed),
    };
    let (mut client, server) = tokio::io::duplex(16 * 1024);
    let mut cc = ClientConn::new(2020);
    cc.set_capability(cap);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(Box::new(ctx)));
    let task = tokio::spawn(async move {
        cc.run().await;
    });

    let (stmt_id, _, _) = prepare_on_wire(&mut client, b"SELECT v FROM t", true).await;
    send_pkt(
        &mut client,
        0,
        &build_stmt_execute(stmt_id, mysql::CursorTypeReadOnly as u8, &[], None),
    )
    .await;
    let _ = recv_pkt(&mut client).await; // col count
    let _ = recv_pkt(&mut client).await; // col def
    let (_, eof0) = recv_pkt(&mut client).await;
    assert_ne!(
        parse_eof_status(&eof0, true) & mysql::ServerStatusCursorExists,
        0
    );
    assert_eq!(detach_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        next_calls.load(Ordering::SeqCst),
        0,
        "lazy cursor EXECUTE must NOT drain rows eagerly"
    );
    assert!(
        !orig_closed.load(Ordering::SeqCst),
        "lazy cursor EXECUTE must not close original ResultSet after detach"
    );
    assert!(!detached_closed.load(Ordering::SeqCst));

    // Fetch 1 row: pulls batch 1 ([10, 20, 30]) lazily and returns 10.
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 1)).await;
    let (_, r1) = recv_pkt(&mut client).await;
    assert_eq!(i64::from_le_bytes(r1[2..10].try_into().unwrap()), 10);
    let (_, eof1) = recv_pkt(&mut client).await;
    assert_ne!(
        parse_eof_status(&eof1, true) & mysql::ServerStatusCursorExists,
        0
    );
    assert_eq!(next_calls.load(Ordering::SeqCst), 1);

    // Fetch 1 more row: served purely from cached batch 1 (20), still 1 next() call.
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 1)).await;
    let (_, r2) = recv_pkt(&mut client).await;
    assert_eq!(i64::from_le_bytes(r2[2..10].try_into().unwrap()), 20);
    let (_, eof2) = recv_pkt(&mut client).await;
    assert_ne!(
        parse_eof_status(&eof2, true) & mysql::ServerStatusCursorExists,
        0
    );
    assert_eq!(next_calls.load(Ordering::SeqCst), 1);

    // Fetch 1 more row (30): exhausts batch 1 and advances iterator into batch 2 ([40]).
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 1)).await;
    let (_, r3) = recv_pkt(&mut client).await;
    assert_eq!(i64::from_le_bytes(r3[2..10].try_into().unwrap()), 30);
    let (_, eof3) = recv_pkt(&mut client).await;
    assert_ne!(
        parse_eof_status(&eof3, true) & mysql::ServerStatusCursorExists,
        0
    );
    assert_eq!(next_calls.load(Ordering::SeqCst), 2);

    // Fetch 2 rows: emits 40 from batch 2, pulls EOF chunk, emits LAST_ROW_SEND, closes detached RS.
    send_pkt(&mut client, 0, &build_stmt_fetch(stmt_id, 2)).await;
    let (_, r4) = recv_pkt(&mut client).await;
    assert_eq!(i64::from_le_bytes(r4[2..10].try_into().unwrap()), 40);
    let (_, eof4) = recv_pkt(&mut client).await;
    let s4 = parse_eof_status(&eof4, true);
    assert_eq!(s4 & mysql::ServerStatusCursorExists, 0);
    assert_ne!(s4 & mysql::ServerStatusLastRowSend, 0);
    assert_eq!(next_calls.load(Ordering::SeqCst), 3);
    assert!(detached_closed.load(Ordering::SeqCst));

    // Re-execute and close mid-stream via COM_STMT_CLOSE -> detached RS must be closed.
    detached_closed.store(false, Ordering::SeqCst);
    send_pkt(
        &mut client,
        0,
        &build_stmt_execute(stmt_id, mysql::CursorTypeReadOnly as u8, &[], None),
    )
    .await;
    let _ = recv_pkt(&mut client).await;
    let _ = recv_pkt(&mut client).await;
    let _ = recv_pkt(&mut client).await;
    assert!(!detached_closed.load(Ordering::SeqCst));

    let mut close_pkt = vec![mysql::ComStmtClose];
    close_pkt.extend_from_slice(&stmt_id.to_le_bytes());
    send_pkt(&mut client, 0, &close_pkt).await;
    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
    assert!(
        detached_closed.load(Ordering::SeqCst),
        "COM_STMT_CLOSE mid-stream must close detached lazy cursor ResultSet"
    );
}
