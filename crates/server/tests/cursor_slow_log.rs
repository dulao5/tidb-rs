//! Server-level eager cursor slow log, statements summary, and transaction lifecycle tests.
//!
//! Dedicated integration test binary: installs the process-wide slow query logger memory sink
//! and sets `tidb_slow_log_threshold = 0` while each test runs, so it must stay isolated from
//! unrelated server test binaries.
//!
//! Verifies Go TiDB v8.5.8 parity:
//! - Eager cursor `COM_STMT_EXECUTE` drains the result set into `RowContainer` and closes the
//!   underlying `ResultSet` before returning (`conn_stmt.go:333-337, 459`), emitting exactly ONE
//!   slow log record (`Has_more_results: false`) and ONE `statements_summary` entry, and ending
//!   autocommit transactions (while preserving explicit transactions).
//! - Neither `COM_STMT_EXECUTE` nor `COM_STMT_FETCH` / `COM_STMT_RESET` / `COM_STMT_CLOSE`
//!   emits `Has_more_results: true` or additional slow log / summary records, matching Go v8.5.8
//!   where `tidbCursorResultSet` embeds the `ResultSet` interface without `OnFetchReturned`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql;
use tidb_chunk::chunk::{self, Chunk};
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
use tidb_observe::stmtsummary::new_stmt_summary_reader;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::Info;
use tidb_server::conn::ClientConn;
use tidb_server::cursor::{
    CursorRowContainer, CursorRowContainerReader, wrap_with_row_container_cursor,
};
use tidb_server::driver::{IDriver, QueryCtx, ResultSet};
use tidb_server::driver_tidb::{GlobalVarsFactory, TiDBDriver};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_types::field_type::new_field_type;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

static PROCESS_LOGGER: std::sync::Mutex<()> = std::sync::Mutex::new(());

// ---------------------------------------------------------------------------
// Minimal wire framing helpers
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

fn parse_eof_status(pkt: &[u8]) -> u16 {
    assert_eq!(pkt[0], mysql::EOFHeader, "expected EOF packet, got {pkt:?}");
    u16::from_le_bytes([pkt[3], pkt[4]])
}

async fn run_simple_query_ok(client: &mut tokio::io::DuplexStream, sql: &str) -> u16 {
    let mut pkt = vec![mysql::ComQuery];
    pkt.extend_from_slice(sql.as_bytes());
    send_pkt(client, 0, &pkt).await;
    let (_, resp) = recv_pkt(client).await;
    assert_eq!(
        resp[0],
        mysql::OKHeader,
        "expected OK for `{sql}`, got {resp:?}"
    );
    // OK packet: [0x00, affected=0(1B), last_insert_id=0(1B), status(2B), warnings(2B)]
    u16::from_le_bytes([resp[3], resp[4]])
}

async fn run_select_1_barrier(client: &mut tokio::io::DuplexStream) {
    let mut pkt = vec![mysql::ComQuery];
    pkt.extend_from_slice(b"SELECT 1");
    send_pkt(client, 0, &pkt).await;
    let (_, col_cnt) = recv_pkt(client).await;
    assert_eq!(col_cnt, vec![1]);
    let _ = recv_pkt(client).await; // col def
    let _ = recv_pkt(client).await; // row
    let (_, eof) = recv_pkt(client).await;
    assert_eq!(eof[0], mysql::EOFHeader);
}

async fn prepare_on_wire(client: &mut tokio::io::DuplexStream, sql: &[u8]) -> (u32, u16, u16) {
    let mut pkt = vec![mysql::ComStmtPrepare];
    pkt.extend_from_slice(sql);
    send_pkt(client, 0, &pkt).await;
    let (_, hdr) = recv_pkt(client).await;
    assert_eq!(hdr[0], mysql::OKHeader, "prepare failed: {hdr:?}");
    let stmt_id = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    let num_cols = u16::from_le_bytes([hdr[5], hdr[6]]);
    let num_params = u16::from_le_bytes([hdr[7], hdr[8]]);
    for _ in 0..num_params {
        let _ = recv_pkt(client).await;
    }
    for _ in 0..num_cols {
        let _ = recv_pkt(client).await;
    }
    (stmt_id, num_cols, num_params)
}

async fn execute_cursor_on_wire(
    client: &mut tokio::io::DuplexStream,
    stmt_id: u32,
    expected_cols: u16,
) -> u16 {
    let mut pkt = Vec::with_capacity(10);
    pkt.push(mysql::ComStmtExecute);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt.push(mysql::CursorTypeReadOnly as u8);
    pkt.extend_from_slice(&1u32.to_le_bytes());
    send_pkt(client, 0, &pkt).await;
    let (_, col_cnt) = recv_pkt(client).await;
    assert_eq!(col_cnt, vec![expected_cols as u8]);
    for _ in 0..expected_cols {
        let _ = recv_pkt(client).await;
    }
    let (_, eof) = recv_pkt(client).await;
    parse_eof_status(&eof)
}

async fn fetch_on_wire(
    client: &mut tokio::io::DuplexStream,
    stmt_id: u32,
    fetch_size: u32,
) -> (usize, u16) {
    let mut pkt = Vec::with_capacity(9);
    pkt.push(mysql::ComStmtFetch);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    pkt.extend_from_slice(&fetch_size.to_le_bytes());
    send_pkt(client, 0, &pkt).await;
    let mut rows = 0usize;
    loop {
        let (_, p) = recv_pkt(client).await;
        assert_ne!(p[0], mysql::ErrHeader, "fetch failed: {p:?}");
        if p[0] == mysql::EOFHeader && p.len() < 9 {
            return (rows, parse_eof_status(&p));
        }
        rows += 1;
    }
}

async fn reset_on_wire(client: &mut tokio::io::DuplexStream, stmt_id: u32) {
    let mut pkt = Vec::with_capacity(5);
    pkt.push(mysql::ComStmtReset);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    send_pkt(client, 0, &pkt).await;
    let (_, ok) = recv_pkt(client).await;
    assert_eq!(ok[0], mysql::OKHeader, "reset failed: {ok:?}");
}

async fn close_on_wire(client: &mut tokio::io::DuplexStream, stmt_id: u32) {
    let mut pkt = Vec::with_capacity(5);
    pkt.push(mysql::ComStmtClose);
    pkt.extend_from_slice(&stmt_id.to_le_bytes());
    send_pkt(client, 0, &pkt).await;
}

// ---------------------------------------------------------------------------
// Minimal TiDBDriver harness (no KV reads required for TableDual/Union queries)
// ---------------------------------------------------------------------------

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
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        // Rowcodec v2 empty non-PK value (table `test.t` has only the PKIsHandle column `a`).
        let mut out = HashMap::with_capacity(keys.len());
        for k in keys {
            out.insert(
                k.to_vec(),
                ValueEntry {
                    value: vec![0x80, 0x00, 0x00, 0x00, 0x00, 0x00],
                    commit_ts: 0,
                },
            );
        }
        Box::pin(async move { Ok(out) })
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
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        let mut out = HashMap::with_capacity(keys.len());
        for k in keys {
            out.insert(
                k.to_vec(),
                ValueEntry {
                    value: vec![0x80, 0x00, 0x00, 0x00, 0x00, 0x00],
                    commit_ts: 0,
                },
            );
        }
        Box::pin(async move { Ok(out) })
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

async fn test_info_schema() -> Arc<tidb_infoschema::infoschema_v2::InfoSchemaV2> {
    let mut ft = new_field_type(mysql::TypeLonglong);
    ft.set_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
    let col = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("a"),
        offset: 0,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    });
    let tbl = Arc::new(TableInfo {
        id: 10,
        dbid: 1,
        name: CIStr::new("t"),
        columns: Some(vec![col]),
        pk_is_handle: true,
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
    let db2 = DBInfo {
        id: 2,
        name: CIStr::new("db2"),
        charset: "utf8".to_owned(),
        collate: "utf8_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    let mut builder = new_builder(None, None, new_data());
    builder
        .init_with_db_infos(vec![db, db2], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    Arc::new(builder.build(u64::MAX).await)
}

async fn open_tidb_conn(conn_id: u64) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let driver =
        TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory).with_info_schema(is);
    let mut ctx = driver
        .open_ctx(conn_id, cap, mysql::DefaultCollationID as u8, "test", None)
        .await
        .unwrap();
    let se = ctx.as_tidb_session_mut().unwrap();
    se.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let (client, server) = tokio::io::duplex(64 * 1024);
    let mut cc = ClientConn::new(conn_id);
    cc.set_capability(cap);
    cc.set_conn(BufferedReadConn::new(server));
    cc.set_ctx(Some(ctx));
    let task = tokio::spawn(async move {
        cc.run().await;
    });
    (client, task)
}

// ---------------------------------------------------------------------------
// Slow log & statements summary inspection helpers
// ---------------------------------------------------------------------------

struct SlowLogGuard {
    sink: Arc<tidb_log::MemorySink>,
    old_threshold: u64,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl SlowLogGuard {
    fn install() -> Self {
        let lock = PROCESS_LOGGER.lock().unwrap_or_else(|e| e.into_inner());
        let main_sink = tidb_log::MemorySink::new();
        let slow_sink = tidb_log::MemorySink::new();
        tidb_log::init_logger_with_slow_query_sink(
            &tidb_base::config::LogConfig {
                level: "info".to_owned(),
                ..Default::default()
            },
            "",
            main_sink as Arc<dyn tidb_log::LogSink>,
            Arc::clone(&slow_sink) as Arc<dyn tidb_log::LogSink>,
        )
        .unwrap();
        let old_threshold = tidb_base::config::get_global_config()
            .instance
            .slow_threshold;
        tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 0);
        Self {
            sink: slow_sink,
            old_threshold,
            _lock: lock,
        }
    }

    fn records_with(&self, marker: &str) -> Vec<String> {
        let text = self.sink.snapshot_string();
        text.split("# Time: ")
            .skip(1)
            .filter(|part| part.contains(marker))
            .map(|part| format!("# Time: {part}"))
            .collect()
    }
}

impl Drop for SlowLogGuard {
    fn drop(&mut self) {
        let old = self.old_threshold;
        tidb_base::config::update_global_config(|c| c.instance.slow_threshold = old);
    }
}

fn summary_rows_with(marker: &str) -> Vec<(i64, i64)> {
    let reader = new_stmt_summary_reader(
        None,
        true,
        &["EXEC_COUNT", "AVG_RESULT_ROWS", "QUERY_SAMPLE_TEXT"],
        "127.0.0.1:4000".to_owned(),
        utc(),
    )
    .unwrap();
    reader
        .get_stmt_summary_current_rows()
        .unwrap()
        .into_iter()
        .filter_map(|row| {
            let sample = std::str::from_utf8(row[2].get_string()).unwrap_or_default();
            if sample.contains(marker) {
                Some((row[0].get_int64(), row[1].get_int64()))
            } else {
                None
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn eager_cursor_autocommit_logs_single_false_record_and_summary_at_execute() {
    let guard = SlowLogGuard::install();
    let (mut client, task) = open_tidb_conn(5001).await;

    let marker = "cursor_eager_ac_marker";
    let sql = format!("SELECT /* {marker} */ a AS ac_col FROM test.t WHERE a IN (1, 2, 3)");
    let (stmt_id, num_cols, _) = prepare_on_wire(&mut client, sql.as_bytes()).await;
    assert_eq!(num_cols, 1);

    // 1. COM_STMT_EXECUTE (CURSOR_TYPE_READ_ONLY): drains eagerly, closes rs, ends autocommit
    //    txn, writes ONE Has_more_results: false slow log record + ONE summary entry.
    let status = execute_cursor_on_wire(&mut client, stmt_id, num_cols).await;
    assert_ne!(status & mysql::ServerStatusCursorExists, 0);
    assert_eq!(
        status & mysql::ServerStatusInTrans,
        0,
        "autocommit cursor EXECUTE must finish its implicit txn (status=0x{status:x})"
    );

    let recs = guard.records_with(marker);
    assert_eq!(
        recs.len(),
        1,
        "expected exactly 1 slow log record at EXECUTE, got: {recs:?}"
    );
    assert!(
        recs[0].contains("# Has_more_results: false\n"),
        "expected Has_more_results: false, got:\n{}",
        recs[0]
    );
    assert!(
        recs[0].contains("# Result_rows: 3\n"),
        "expected Result_rows: 3, got:\n{}",
        recs[0]
    );
    assert!(
        recs[0].contains("# IsExplicitTxn: false\n"),
        "expected IsExplicitTxn: false, got:\n{}",
        recs[0]
    );
    assert!(
        recs[0].contains("# Write_sql_response_total: "),
        "expected Write_sql_response_total line, got:\n{}",
        recs[0]
    );
    assert_eq!(
        summary_rows_with(marker),
        vec![(1, 3)],
        "expected EXEC_COUNT=1, AVG_RESULT_ROWS=3 at EXECUTE"
    );

    // 2. First COM_STMT_FETCH(1): returns 1 row, still CURSOR_EXISTS, 0 new slow log / summary.
    let (n1, st1) = fetch_on_wire(&mut client, stmt_id, 1).await;
    assert_eq!(n1, 1);
    assert_ne!(st1 & mysql::ServerStatusCursorExists, 0);
    assert_eq!(st1 & mysql::ServerStatusInTrans, 0);
    assert_eq!(guard.records_with(marker).len(), 1);
    assert_eq!(summary_rows_with(marker), vec![(1, 3)]);

    // 3. Second COM_STMT_FETCH(10): returns remaining 2 rows, LAST_ROW_SEND, 0 new records.
    let (n2, st2) = fetch_on_wire(&mut client, stmt_id, 10).await;
    assert_eq!(n2, 2);
    assert_eq!(st2 & mysql::ServerStatusCursorExists, 0);
    assert_ne!(st2 & mysql::ServerStatusLastRowSend, 0);
    assert_eq!(guard.records_with(marker).len(), 1);
    assert_eq!(summary_rows_with(marker), vec![(1, 3)]);

    // 4. COM_STMT_RESET and COM_STMT_CLOSE: 0 new slow log / summary records.
    reset_on_wire(&mut client, stmt_id).await;
    assert_eq!(guard.records_with(marker).len(), 1);
    assert_eq!(summary_rows_with(marker), vec![(1, 3)]);

    close_on_wire(&mut client, stmt_id).await;
    run_select_1_barrier(&mut client).await;
    assert_eq!(guard.records_with(marker).len(), 1);
    assert_eq!(summary_rows_with(marker), vec![(1, 3)]);

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

#[tokio::test]
async fn eager_cursor_explicit_txn_and_early_reset_close_match_go() {
    let guard = SlowLogGuard::install();
    let (mut client, task) = open_tidb_conn(5002).await;

    let begin_status = run_simple_query_ok(&mut client, "BEGIN").await;
    assert_ne!(begin_status & mysql::ServerStatusInTrans, 0);

    let marker = "cursor_eager_explicit_txn_marker";
    let sql = format!("SELECT /* {marker} */ a AS txn_col FROM test.t WHERE a IN (10, 20, 30)");
    let (stmt_id, num_cols, _) = prepare_on_wire(&mut client, sql.as_bytes()).await;

    // 1. EXECUTE inside explicit txn: keeps IN_TRANS set, logs 1 Has_more_results: false record.
    let status = execute_cursor_on_wire(&mut client, stmt_id, num_cols).await;
    assert_ne!(status & mysql::ServerStatusCursorExists, 0);
    assert_ne!(
        status & mysql::ServerStatusInTrans,
        0,
        "explicit txn must remain open after cursor EXECUTE (status=0x{status:x})"
    );
    let recs = guard.records_with(marker);
    assert_eq!(recs.len(), 1, "expected 1 slow log record, got: {recs:?}");
    assert!(recs[0].contains("# Has_more_results: false\n"));
    assert!(recs[0].contains("# IsExplicitTxn: true\n"));
    assert!(recs[0].contains("# Result_rows: 3\n"));
    assert_eq!(summary_rows_with(marker), vec![(1, 3)]);

    // 2. Partial fetch (1 of 3 rows) followed by early RESET + CLOSE: 0 new records, txn stays open.
    let (n1, st1) = fetch_on_wire(&mut client, stmt_id, 1).await;
    assert_eq!(n1, 1);
    assert_ne!(st1 & mysql::ServerStatusCursorExists, 0);
    assert_ne!(st1 & mysql::ServerStatusInTrans, 0);
    assert_eq!(guard.records_with(marker).len(), 1);

    reset_on_wire(&mut client, stmt_id).await;
    close_on_wire(&mut client, stmt_id).await;
    run_select_1_barrier(&mut client).await;
    assert_eq!(guard.records_with(marker).len(), 1);
    assert_eq!(summary_rows_with(marker), vec![(1, 3)]);

    let commit_status = run_simple_query_ok(&mut client, "COMMIT").await;
    assert_eq!(commit_status & mysql::ServerStatusInTrans, 0);
    assert_eq!(guard.records_with(marker).len(), 1);

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    task.await.unwrap();
}

#[tokio::test]
async fn tidb_cursor_result_set_on_fetch_returned_is_noop_even_with_wrapped_rs() {
    struct CountingRs {
        notifies: Arc<AtomicUsize>,
        cols: Vec<Info>,
        fts: Vec<FieldType>,
    }

    #[async_trait]
    impl ResultSet for CountingRs {
        fn new_chunk(&mut self) -> Result<Chunk, Error> {
            Ok(chunk::new(&self.fts, 4, 4))
        }
        async fn next(&mut self, _: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
            req.reset();
            Ok(())
        }
        async fn finish(&mut self, _: &mut dyn QueryCtx) -> Result<(), Error> {
            Ok(())
        }
        async fn close(&mut self, _: &mut dyn QueryCtx) -> Result<(), Error> {
            Ok(())
        }
        fn is_closed(&self) -> bool {
            false
        }
        fn columns<'a>(&'a mut self, _: &dyn QueryCtx) -> Result<&'a [Info], Error> {
            Ok(&self.cols)
        }
        fn field_types(&mut self, _: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
            Ok(self.fts.clone())
        }
        fn on_fetch_returned(&mut self, _: &mut dyn QueryCtx) {
            self.notifies.fetch_add(1, Ordering::SeqCst);
        }
    }

    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let driver = TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory);
    let mut ctx = driver
        .open_ctx(
            5003,
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF,
            mysql::DefaultCollationID as u8,
            "test",
            None,
        )
        .await
        .unwrap();

    let notifies = Arc::new(AtomicUsize::new(0));
    let fts = vec![new_field_type(mysql::TypeLonglong)];
    let rc = CursorRowContainer::new(fts.clone(), 4);
    let reader = CursorRowContainerReader::new(Arc::clone(&rc));
    let mut crs = wrap_with_row_container_cursor(
        Some(Box::new(CountingRs {
            notifies: Arc::clone(&notifies),
            cols: Vec::new(),
            fts: fts.clone(),
        })),
        Vec::new(),
        fts,
        reader,
    );

    crs.on_fetch_returned(ctx.as_mut());
    assert_eq!(
        notifies.load(Ordering::SeqCst),
        0,
        "TidbCursorResultSet::on_fetch_returned must be a no-op like Go tidbCursorResultSet"
    );
    crs.close(ctx.as_mut()).await.unwrap();
    rc.close().unwrap();
}

/// Server-level wire test pinning `Parse_time`, `KV_total`, `PD_total`, and `Backoff_total`
/// across `COM_QUERY` (single and multi-statement) and `COM_STMT_EXECUTE`:
/// - `TiDBContext::parse_bytes` measures parse time into `SessionVars.duration_parse`
///   (`Parse_time > 0` for single `COM_QUERY` and statement 0 of a multi-statement batch;
///   `Parse_time: 0` for statement 1 after `FinishExecuteStmt` resets it, and for
///   `COM_STMT_EXECUTE`).
/// - None of `Parse_time`, `KV_total`, `PD_total`, `Backoff_total` appear in `# Blocked_fields:`.
#[tokio::test]
async fn com_query_multi_stmt_and_execute_emit_parse_kv_pd_backoff_timing() {
    let guard = SlowLogGuard::install();
    let cap = mysql::ClientProtocol41
        | mysql::ClientDeprecateEOF
        | mysql::ClientMultiStatements
        | mysql::ClientMultiResults;
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let driver =
        TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory).with_info_schema(is);
    let mut ctx = driver
        .open_ctx(5004, cap, mysql::DefaultCollationID as u8, "test", None)
        .await
        .unwrap();
    let se = ctx.as_tidb_session_mut().unwrap();
    se.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let (mut client, server_task) = {
        let (c, s) = tokio::io::duplex(64 * 1024);
        let mut cc = ClientConn::new(5004);
        cc.set_capability(cap);
        cc.set_conn(BufferedReadConn::new(s));
        cc.set_ctx(Some(ctx));
        let task = tokio::spawn(async move {
            cc.run().await;
        });
        (c, task)
    };

    // Helper: drain one or more text result sets from COM_QUERY (ClientDeprecateEOF).
    async fn run_text_query(client: &mut tokio::io::DuplexStream, sql: &str) {
        let mut pkt = vec![mysql::ComQuery];
        pkt.extend_from_slice(sql.as_bytes());
        send_pkt(client, 0, &pkt).await;
        loop {
            let (_, col_cnt_pkt) = recv_pkt(client).await;
            let col_cnt = col_cnt_pkt[0] as usize;
            assert!(
                col_cnt >= 1,
                "expected result set for `{sql}`, got {col_cnt_pkt:?}"
            );
            for _ in 0..col_cnt {
                let _ = recv_pkt(client).await;
            }
            let status = loop {
                let (_, row_pkt) = recv_pkt(client).await;
                if row_pkt[0] == mysql::EOFHeader && row_pkt.len() < 9 {
                    break parse_eof_status(&row_pkt);
                }
            };
            if (status & mysql::ServerMoreResultsExists) == 0 {
                break;
            }
        }
    }

    let parse_time_of = |rec: &str| -> f64 {
        rec.lines()
            .find_map(|l| l.strip_prefix("# Parse_time: "))
            .unwrap_or_else(|| panic!("missing Parse_time in:\n{rec}"))
            .parse::<f64>()
            .unwrap_or_else(|e| panic!("invalid Parse_time in:\n{rec}: {e}"))
    };

    // 1. Single COM_QUERY: Parse_time > 0, all 4 timing fields present and unblocked.
    run_text_query(&mut client, "SELECT /* timing single */ 1").await;
    let recs = guard.records_with("timing single");
    assert_eq!(recs.len(), 1, "{}", guard.sink.snapshot_string());
    assert!(
        parse_time_of(&recs[0]) > 0.0,
        "expected Parse_time > 0 for COM_QUERY:\n{}",
        recs[0]
    );
    assert!(recs[0].contains("# KV_total: 0\n"), "{}", recs[0]);
    assert!(recs[0].contains("# PD_total: 0\n"), "{}", recs[0]);
    assert!(recs[0].contains("# Backoff_total: 0\n"), "{}", recs[0]);
    assert!(
        !recs[0].contains("# Blocked_fields:"),
        "no blocked fields expected for literal SELECT without current DB:\n{}",
        recs[0]
    );

    // 2. Multi-statement COM_QUERY: stmt 0 gets Parse_time > 0, stmt 1 gets Parse_time: 0.
    run_text_query(
        &mut client,
        "SELECT /* timing multi0 */ 1; SELECT /* timing multi1 */ 2",
    )
    .await;
    let m0 = guard.records_with("timing multi0");
    let m1 = guard.records_with("timing multi1");
    assert_eq!(m0.len(), 1, "{}", guard.sink.snapshot_string());
    assert_eq!(m1.len(), 1, "{}", guard.sink.snapshot_string());
    assert!(
        parse_time_of(&m0[0]) > 0.0,
        "expected Parse_time > 0 on multi-stmt 0:\n{}",
        m0[0]
    );
    assert!(
        m1[0].contains("# Parse_time: 0\n"),
        "expected Parse_time: 0 on multi-stmt 1:\n{}",
        m1[0]
    );

    // 3. COM_STMT_EXECUTE: Parse_time: 0 (no SQL parse during execute).
    let (stmt_id, _, _) = prepare_on_wire(
        &mut client,
        b"SELECT /* timing exec */ a FROM test.t WHERE a IN (1, 2)",
    )
    .await;
    let mut exec_pkt = vec![mysql::ComStmtExecute];
    exec_pkt.extend_from_slice(&stmt_id.to_le_bytes());
    exec_pkt.push(0); // CURSOR_TYPE_NO_CURSOR
    exec_pkt.extend_from_slice(&1u32.to_le_bytes());
    send_pkt(&mut client, 0, &exec_pkt).await;
    let (_, col_cnt_pkt) = recv_pkt(&mut client).await;
    assert_eq!(col_cnt_pkt[0], 1);
    let _ = recv_pkt(&mut client).await;
    loop {
        let (_, row_pkt) = recv_pkt(&mut client).await;
        if row_pkt[0] == mysql::EOFHeader && row_pkt.len() < 9 {
            break;
        }
    }
    let exec_recs = guard.records_with("timing exec");
    assert_eq!(exec_recs.len(), 1, "{}", guard.sink.snapshot_string());
    assert!(
        exec_recs[0].contains("# Parse_time: 0\n"),
        "expected Parse_time: 0 for COM_STMT_EXECUTE:\n{}",
        exec_recs[0]
    );
    assert!(exec_recs[0].contains("# KV_total: 0\n"), "{}", exec_recs[0]);
    assert!(exec_recs[0].contains("# PD_total: 0\n"), "{}", exec_recs[0]);
    assert!(
        exec_recs[0].contains("# Backoff_total: 0\n"),
        "{}",
        exec_recs[0]
    );
    assert!(
        !exec_recs[0].contains("# Blocked_fields:"),
        "expected no Blocked_fields for COM_STMT_EXECUTE:\n{}",
        exec_recs[0]
    );

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    server_task.await.unwrap();
}

/// Wire-level `COM_INIT_DB` routes through `ClientConn::use_db_bytes` -> `execute_stmt`
/// (`SimpleExec::execute_use`) on the new stack, tracking `current_db_changed` and emitting
/// `use <db>;` in the slow log without listing `use` in `# Blocked_fields:`.
#[tokio::test]
async fn com_init_db_and_use_emit_slow_log_use_line() {
    let guard = SlowLogGuard::install();

    let cap = mysql::ClientProtocol41 | mysql::ClientTransactions | mysql::ClientDeprecateEOF;
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let driver =
        TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory).with_info_schema(is);
    let mut ctx = driver
        .open_ctx(5005, cap, mysql::DefaultCollationID as u8, "test", None)
        .await
        .unwrap();
    let se = ctx.as_tidb_session_mut().unwrap();
    se.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let (mut client, server_task) = {
        let (c, s) = tokio::io::duplex(64 * 1024);
        let mut cc = ClientConn::new(5005);
        cc.set_capability(cap);
        cc.set_conn(BufferedReadConn::new(s));
        cc.set_ctx(Some(ctx));
        let task = tokio::spawn(async move {
            cc.run().await;
        });
        (c, task)
    };

    async fn run_text_select(client: &mut tokio::io::DuplexStream, sql: &str) {
        let mut pkt = vec![mysql::ComQuery];
        pkt.extend_from_slice(sql.as_bytes());
        send_pkt(client, 0, &pkt).await;
        let (_, col_cnt_pkt) = recv_pkt(client).await;
        assert_eq!(col_cnt_pkt, vec![1]);
        let _ = recv_pkt(client).await; // col def
        let _ = recv_pkt(client).await; // row
        let (_, eof) = recv_pkt(client).await;
        assert_eq!(eof[0], mysql::EOFHeader);
    }

    async fn send_init_db(client: &mut tokio::io::DuplexStream, db: &str) {
        let mut pkt = vec![mysql::ComInitDB];
        pkt.extend_from_slice(db.as_bytes());
        send_pkt(client, 0, &pkt).await;
        let (_, resp) = recv_pkt(client).await;
        assert_eq!(
            resp[0],
            mysql::OKHeader,
            "expected OK for COM_INIT_DB `{db}`, got {resp:?}"
        );
    }

    // 1. Fast COM_INIT_DB (high threshold): not slow-logged, leaves `current_db_changed = true`.
    tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 60_000);
    send_init_db(&mut client, "db2").await;

    // Lower threshold to 0: first SELECT emits `use db2;`, second SELECT omits it.
    tidb_base::config::update_global_config(|c| c.instance.slow_threshold = 0);
    run_text_select(&mut client, "SELECT /* after fast init_db 1 */ 1").await;
    run_text_select(&mut client, "SELECT /* after fast init_db 2 */ 2").await;

    let r1 = guard.records_with("after fast init_db 1");
    assert_eq!(r1.len(), 1, "{}", guard.sink.snapshot_string());
    assert!(r1[0].contains("# DB: db2\n"), "{}", r1[0]);
    assert!(
        r1[0].ends_with("use db2;\nSELECT /* after fast init_db 1 */ 1;\n"),
        "expected `use db2;` line after fast COM_INIT_DB:\n{}",
        r1[0]
    );
    assert!(
        !r1[0].contains(",use") && !r1[0].contains("Blocked_fields: use"),
        "{}",
        r1[0]
    );

    let r2 = guard.records_with("after fast init_db 2");
    assert_eq!(r2.len(), 1, "{}", guard.sink.snapshot_string());
    assert!(r2[0].contains("# DB: db2\n"), "{}", r2[0]);
    assert!(!r2[0].contains("\nuse "), "{}", r2[0]);

    // 2. Slow COM_INIT_DB (threshold = 0): `use `test`` itself is slow-logged with `use test;`
    //    and clears `current_db_changed`, so the following SELECT does NOT emit `use test;`.
    send_init_db(&mut client, "test").await;
    run_text_select(&mut client, "SELECT /* after slow init_db */ 3").await;

    let init_recs = guard.records_with("use `test`;");
    assert_eq!(init_recs.len(), 1, "{}", guard.sink.snapshot_string());
    assert!(
        init_recs[0].ends_with("use test;\nuse `test`;\n"),
        "expected `use test;` before `use `test`;`:\n{}",
        init_recs[0]
    );
    let r3 = guard.records_with("after slow init_db");
    assert_eq!(r3.len(), 1, "{}", guard.sink.snapshot_string());
    assert!(r3[0].contains("# DB: test\n"), "{}", r3[0]);
    assert!(!r3[0].contains("\nuse "), "{}", r3[0]);

    // 3. Prepared `USE db2` (`COM_STMT_PREPARE` + `COM_STMT_EXECUTE`) on the wire:
    //    succeeds with OK and logs `# Prepared: true` + `use db2;\nUSE db2;\n`.
    let (use_stmt_id, num_cols, num_params) = prepare_on_wire(&mut client, b"USE db2").await;
    assert_eq!(num_cols, 0);
    assert_eq!(num_params, 0);
    let mut exec_use_pkt = vec![mysql::ComStmtExecute];
    exec_use_pkt.extend_from_slice(&use_stmt_id.to_le_bytes());
    exec_use_pkt.push(0); // CURSOR_TYPE_NO_CURSOR
    exec_use_pkt.extend_from_slice(&1u32.to_le_bytes());
    send_pkt(&mut client, 0, &exec_use_pkt).await;
    let (_, use_resp) = recv_pkt(&mut client).await;
    assert_eq!(
        use_resp[0],
        mysql::OKHeader,
        "expected OK for prepared USE db2, got {use_resp:?}"
    );
    run_text_select(&mut client, "SELECT /* after prep wire use */ 4").await;

    let prep_use_recs = guard.records_with("USE db2;");
    assert_eq!(prep_use_recs.len(), 1, "{}", guard.sink.snapshot_string());
    assert!(
        prep_use_recs[0].contains("# Prepared: true\n"),
        "{}",
        prep_use_recs[0]
    );
    assert!(
        prep_use_recs[0].ends_with("use db2;\nUSE db2;\n"),
        "expected `use db2;` before `USE db2;`:\n{}",
        prep_use_recs[0]
    );
    let r4 = guard.records_with("after prep wire use");
    assert_eq!(r4.len(), 1, "{}", guard.sink.snapshot_string());
    assert!(r4[0].contains("# DB: db2\n"), "{}", r4[0]);
    assert!(!r4[0].contains("\nuse "), "{}", r4[0]);

    send_pkt(&mut client, 0, &[mysql::ComQuit]).await;
    server_task.await.unwrap();
}
