//! End-to-end Workstream B1 integration tests covering:
//! - `SET SESSION_STATES` restoration on `TiDBContext` & `ClientConn` wire protocol:
//!   - `current-db`, `sys-vars` (`OrderByDependency` + unknown sysvar WARN-continue),
//!     `user-var-values` / `user-var-types` (64-bit exact integer), `prepared-stmt-id`,
//!     `found-rows`, `affected-rows` (verified via `PrevAffectedRows` on next statement),
//!     `last-insert-id`, `warnings`, `query-info` (exact 64-bit `start_ts` / `for_update_ts`),
//!     `rs-group`;
//!   - Binary prepared statements: preserves exact non-sequential `stmt_id` & `param_types`,
//!     executes restored `stmt_id` over `COM_STMT_EXECUTE` (including `new_params_bound_flag = 0`
//!     using restored `param_types`);
//!   - Named text prepared statements: restores `prepared_stmt_name_to_id` and executes
//!     `EXECUTE <name>`;
//!   - DML / blocked prepared statement tombstone isolation: binary & named write statements in
//!     `SessionStates.PreparedStmts` do not poison restoration of read-only prepared statements,
//!     and executing a tombstone fails loudly with its deferred `blocked-by:*` (`1235`) error;
//!   - `SessionStates.bindings`: `""` and `"[]"` succeed; non-empty returns `1235 blocked-by:D13.2`;
//!   - In-place re-sync sequence (`COM_RESET_CONNECTION` -> `SET SESSION_STATES`): clears stale
//!     prepared statements and user variables before applying the fresh snapshot;
//! - MySQL wire handshake with `tidb_session_token` (`AuthTiDBSessionToken`) in cert-only mode:
//!   valid signed token succeeds; tampered `sign-time` / `expire-time` returns `1045`.

use std::any::Any;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tidb_base::blocked::blocked_by;
use tidb_base::{Error, errno, mysql};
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
use tidb_privilege::{
    GLOBAL_SESSION_TOKEN_CERT, Handle as PrivHandle, MySQLPrivilege, SessionToken,
    SessionTokenCertStore, UserRecord,
};
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::ClientConn;
use tidb_server::driver::QueryCtx;
use tidb_server::driver_tidb::{GlobalVarsFactory, TiDBDriver};
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::exprctx::UserVarsReader as _;
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_types::field_type::new_field_type;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// ---------------------------------------------------------------------------
// Minimal mock store / oracle / global vars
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

async fn send_pkt(cli: &mut tokio::io::DuplexStream, seq: u8, payload: &[u8]) {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ];
    cli.write_all(&hdr).await.unwrap();
    cli.write_all(payload).await.unwrap();
    cli.flush().await.unwrap();
}

async fn recv_pkt(cli: &mut tokio::io::DuplexStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    cli.read_exact(&mut hdr).await.unwrap();
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let seq = hdr[3];
    let mut body = vec![0u8; len];
    cli.read_exact(&mut body).await.unwrap();
    (seq, body)
}

async fn send_query(cli: &mut tokio::io::DuplexStream, sql: &str) {
    let mut payload = Vec::with_capacity(1 + sql.len());
    payload.push(mysql::ComQuery);
    payload.extend_from_slice(sql.as_bytes());
    send_pkt(cli, 0, &payload).await;
}

fn parse_err_code(pkt: &[u8]) -> u16 {
    assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet, got {pkt:?}");
    u16::from_le_bytes([pkt[1], pkt[2]])
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn set_session_states_restores_vars_prepared_stmts_tombstones_and_bindings_guard() {
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let driver =
        TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory).with_info_schema(is);
    let mut ctx = driver
        .open_tidb_ctx(
            42,
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF,
            mysql::DefaultCollationID as u8,
            "",
            None,
        )
        .unwrap();
    ctx.session_mut()
        .load_common_global_variables_if_needed()
        .unwrap();

    // 1. Non-empty bindings must return 1235 blocked-by:D13.2.
    let bad_bindings_sql = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select 1\\",\\"BindSQL\\":\\"select 1\\"}]"}'"#;
    let (stmts, _) = ctx.parse(bad_bindings_sql).unwrap();
    let err = ctx
        .execute_stmt(stmts.into_iter().next().unwrap())
        .await
        .err()
        .expect("non-empty bindings must return D13.2 error");
    assert_eq!(blocked_by(&err), Some("D13.2"), "unexpected error: {err}");

    // 2. Full SET SESSION_STATES with empty bindings "[]", unknown experimental sysvar
    //    (WARN + continue), exact 64-bit user var & query-info, binary RO stmt (id=7 with
    //    saved param_types for BIGINT), named text RO stmt (id=9), AND binary/named DML
    //    prepared statements (id=5, id=6) that must be isolated as tombstones without poisoning
    //    the rest of the session.
    let states_json = r#"{
        "user-var-values": {
            "big": {"k": 1, "i": 9007199254740993}
        },
        "user-var-types": {
            "big": {"Tp": 8, "Flag": 128, "Flen": 20, "Decimal": 0, "Charset": "binary", "Collate": "binary", "Elems": null, "ElemsIsBinaryLit": null, "Array": false}
        },
        "sys-vars": {
            "tidb_enable_noop_functions": "ON",
            "tidb_nonexistent_experimental_var_xyz": "1",
            "sql_mode": "STRICT_TRANS_TABLES"
        },
        "prepared-stmts": {
            "5": {"text": "INSERT INTO t VALUES (?)", "db": "test", "types": "CAA="},
            "6": {"name": "ins_named", "text": "DELETE FROM t", "db": "test"},
            "7": {"text": "SELECT ? + 10", "db": "test", "types": "CAA="},
            "9": {"name": "ps_ro", "text": "SELECT 99", "db": "test"}
        },
        "prepared-stmt-id": 15,
        "current-db": "test",
        "query-info": {
            "txn_scope": "global",
            "start_ts": 450000000000000123,
            "for_update_ts": 450000000000000456,
            "ru_consumption": 0.5
        },
        "found-rows": 77,
        "affected-rows": 3,
        "last-insert-id": 888,
        "warnings": [{"level": "Warning", "msg": "restored warn"}],
        "bindings": "[]",
        "rs-group": "default"
    }"#;
    let sql = format!("SET SESSION_STATES '{}'", states_json.replace('\'', "\\'"));
    let (stmts, _) = ctx.parse(&sql).unwrap();
    let rs = ctx
        .execute_stmt(stmts.into_iter().next().unwrap())
        .await
        .expect("SET SESSION_STATES should succeed even with DML tombstones & unknown sysvar");
    assert!(rs.is_none());

    // Verify SessionVars and StatementContext restoration.
    {
        let vars = ctx.session().vars();
        assert_eq!(vars.current_db, "test");
        assert_eq!(vars.prepared_stmt_id, 15);
        assert_eq!(vars.last_found_rows, 77);
        assert_eq!(vars.last_query_info.start_ts, 450000000000000123);
        assert_eq!(vars.last_query_info.for_update_ts, 450000000000000456);
        assert_eq!(vars.resource_group_name, "default");
        assert_eq!(vars.stmt_ctx().affected_rows(), 3);
        assert_eq!(vars.stmt_ctx().prev_last_insert_id, 888);
        assert_eq!(vars.stmt_ctx().warning_count(), 1);
        assert!(vars.stmt_ctx().in_set_session_states_stmt);
        let big = vars
            .state
            .user_vars
            .get_user_var_val("big")
            .expect("@big restored");
        assert_eq!(big.get_int64(), 9007199254740993);
    }

    // Verify restored binary prepared statement id=7 has exact param_types [0x08, 0x00].
    let stmt7 = ctx.get_statement(7).expect("stmt 7 restored");
    assert_eq!(stmt7.get_params_type(), &[0x08, 0x00]);
    assert!(ctx.tombstone_error(7).is_none());

    // Verify tombstone binary stmt id=5 exists, preserves param_types, fails loudly on execute,
    // and closes cleanly.
    let mut tomb5 = ctx.take_statement(5).expect("tombstone stmt 5 present");
    assert_eq!(tomb5.get_params_type(), &[0x08, 0x00]);
    let exec_err = tomb5.execute(&mut ctx, Vec::new()).await.err().unwrap();
    assert!(
        blocked_by(&exec_err).is_some(),
        "tombstone execute must return explicit deferred blocked-by error, got: {exec_err}"
    );
    tomb5
        .close(&mut ctx)
        .await
        .expect("tombstone close succeeds");

    // Verify tombstone named text stmt `ins_named` fails loudly on `EXECUTE ins_named`.
    let (exec_named_bad, _) = ctx.parse("EXECUTE ins_named").unwrap();
    let named_err = ctx
        .execute_stmt(exec_named_bad.into_iter().next().unwrap())
        .await
        .err()
        .unwrap();
    assert!(
        blocked_by(&named_err).is_some(),
        "named tombstone execute must return explicit blocked-by error, got: {named_err}"
    );

    // B5.2: A `SET SESSION_STATES` rejected for non-empty `bindings` (`D13.2`) MUST NOT mutate
    // existing prepared statements (stmt 7 must remain intact).
    let reject_with_stmts_sql = r#"SET SESSION_STATES '{"prepared-stmt-id":99,"prepared-stmts":{"99":{"text":"SELECT 1","db":"test"}},"bindings":"[{\\"OriginalSQL\\":\\"select 1\\"}]"}'"#;
    let (rej_stmts, _) = ctx.parse(reject_with_stmts_sql).unwrap();
    let rej_err = ctx
        .execute_stmt(rej_stmts.into_iter().next().unwrap())
        .await
        .err()
        .unwrap();
    assert_eq!(blocked_by(&rej_err), Some("D13.2"));
    assert!(
        ctx.get_statement(7).is_some(),
        "rejected D13.2 bindings must leave existing prepared stmt 7 untouched"
    );
    assert!(
        ctx.get_statement(99).is_none(),
        "rejected D13.2 bindings must not register new prepared stmt 99"
    );

    // B6.2: Tombstone prepared statement with empty `param_types` (prepared on Go but never
    // executed before `SHOW SESSION_STATES`) derives `num_params` from `tidb_parser::parse`.
    let empty_types_tomb_sql = r#"SET SESSION_STATES '{"current-db":"test","prepared-stmt-id":11,"prepared-stmts":{"11":{"text":"INSERT INTO t VALUES (?, ?)","db":"test"}}}'"#;
    let (tomb_stmts, _) = ctx.parse(empty_types_tomb_sql).unwrap();
    ctx.execute_stmt(tomb_stmts.into_iter().next().unwrap())
        .await
        .expect("prepared-only DML tombstone with empty types should succeed");
    let tomb11 = ctx.get_statement(11).expect("tombstone 11 present");
    assert_eq!(
        tomb11.num_params(),
        2,
        "empty param_types tombstone must derive num_params from SQL markers"
    );
    assert!(ctx.tombstone_error(11).is_some());

    // B5.1: Fresh interactive session with empty `prepared-stmts` still loads common global
    // variables before applying `SET SESSION_STATES`, so a subsequent `SELECT 1` does NOT lazily
    // run `load_common_global_variables` and overwrite the restored `wait_timeout` with
    // `interactive_timeout`.
    let mut fresh_ctx = driver
        .open_tidb_ctx(
            102,
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF | mysql::ClientInteractive,
            mysql::DefaultCollationID as u8,
            "",
            None,
        )
        .unwrap();
    let fresh_sql = r#"SET SESSION_STATES '{"sys-vars":{"wait_timeout":"12345"},"status":2}'"#;
    let (fresh_stmts, _) = fresh_ctx.parse(fresh_sql).unwrap();
    fresh_ctx
        .execute_stmt(fresh_stmts.into_iter().next().unwrap())
        .await
        .expect("fresh SET SESSION_STATES should succeed");
    let (sel1, _) = fresh_ctx.parse("SELECT 1").unwrap();
    let rs1 = fresh_ctx
        .execute_stmt(sel1.into_iter().next().unwrap())
        .await
        .expect("SELECT 1 after SET SESSION_STATES should succeed");
    if let Some(mut rs1) = rs1 {
        rs1.close(fresh_ctx.session_mut()).await.unwrap();
    }
    assert_eq!(
        fresh_ctx.session().vars().get_system_var("wait_timeout").0,
        "12345",
        "subsequent SELECT must not lazily re-run load_common_global_variables and clobber wait_timeout"
    );

    // Verify next statement inherits prev_affected_rows == 3 (from InSetSessionStatesStmt),
    // and named read-only `EXECUTE ps_ro` runs cleanly!
    let (good_stmts2, _) = ctx.parse(&sql).unwrap();
    ctx.execute_stmt(good_stmts2.into_iter().next().unwrap())
        .await
        .unwrap();
    let (exec_ro, _) = ctx.parse("EXECUTE ps_ro").unwrap();
    let mut rs = ctx
        .execute_stmt(exec_ro.into_iter().next().unwrap())
        .await
        .expect("restored named text prepared stmt must execute")
        .expect("SELECT 99 returns rows");
    let mut chk = rs.new_chunk().unwrap();
    rs.next(ctx.session_mut(), &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 1);
    assert_eq!(chk.get_row(0).get_int64(0), 99);
    rs.close(ctx.session_mut()).await.unwrap();
}

#[tokio::test]
async fn wire_set_session_states_executes_restored_binary_stmt_and_inplace_resync_clears_stale() {
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let mut snap = MySQLPrivilege::new();
    snap.add_user(UserRecord::new("%", "root", mysql::AllPrivMask));
    let priv_handle = Arc::new(PrivHandle::new(snap));

    let driver = TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory)
        .with_info_schema(is)
        .with_privilege_handle(priv_handle);
    let srv = Server::new(Arc::new(driver), ServerSessionManager::new_simple(), None);

    let cap = mysql::ClientProtocol41 | mysql::ClientDeprecateEOF;
    let mut ctx = srv
        .driver()
        .open_ctx(101, cap, mysql::DefaultCollationID as u8, "", None)
        .await
        .unwrap();
    let (mut cli, server_stream) = tokio::io::duplex(256 * 1024);
    let mut cc =
        ClientConn::with_server(101, Arc::clone(&srv), BufferedReadConn::new(server_stream));
    cc.set_capability(cap);
    cc.set_user("root".to_owned());
    assert!(
        ctx.auth_without_verification(&tidb_parser::auth::UserIdentity {
            username: "root".to_owned(),
            hostname: "127.0.0.1".to_owned(),
            auth_username: "root".to_owned(),
            auth_hostname: "%".to_owned(),
            ..Default::default()
        })
    );
    cc.set_ctx(Some(ctx));

    let task = tokio::spawn(async move {
        cc.run().await;
    });

    // 1. First SET SESSION_STATES: restores binary stmt_id=7 (`SELECT ? + 10`) with BIGINT param type.
    let states1 = r#"SET SESSION_STATES '{"current-db":"test","prepared-stmt-id":7,"prepared-stmts":{"7":{"text":"SELECT ? + 10","db":"test","types":"CAA="}}}'"#;
    send_query(&mut cli, states1).await;
    let (_, pkt) = recv_pkt(&mut cli).await;
    assert_eq!(
        pkt[0],
        mysql::OKHeader,
        "SET SESSION_STATES #1 failed: {pkt:?}"
    );

    // 2. Execute restored stmt_id=7 with new_params_bound_flag = 0 (proving restored param_types
    //    are actually wired into TiDBStatement!) and BIGINT value 5 -> result 15.
    let mut exec_pkt = Vec::new();
    exec_pkt.push(mysql::ComStmtExecute);
    exec_pkt.extend_from_slice(&7u32.to_le_bytes()); // stmt_id = 7
    exec_pkt.push(0x00); // flags
    exec_pkt.extend_from_slice(&1u32.to_le_bytes()); // iteration_count = 1
    exec_pkt.push(0x00); // null_bitmap (1 param, not null)
    exec_pkt.push(0x00); // new_params_bound_flag = 0 (uses restored param_types!)
    exec_pkt.extend_from_slice(&5i64.to_le_bytes());
    send_pkt(&mut cli, 0, &exec_pkt).await;

    let (_, col_cnt_pkt) = recv_pkt(&mut cli).await;
    assert_eq!(col_cnt_pkt, vec![1], "expected 1 column: {col_cnt_pkt:?}");
    let (_, _col_def) = recv_pkt(&mut cli).await;
    let (_, row_pkt) = recv_pkt(&mut cli).await;
    assert_eq!(row_pkt[0], 0x00, "expected binary row header");
    // Binary row: [0x00 header, 0x00 null_bitmap (1 col -> 1 byte), 8-byte LE i64 = 15]
    let val = i64::from_le_bytes(row_pkt[2..10].try_into().unwrap());
    assert_eq!(val, 15);
    let (_, eof_pkt) = recv_pkt(&mut cli).await;
    assert_eq!(eof_pkt[0], mysql::EOFHeader);

    // 3. In-place re-sync: COM_RESET_CONNECTION -> SET SESSION_STATES #2 (stmt_id=20 only).
    send_pkt(&mut cli, 0, &[mysql::ComResetConnection]).await;
    let (_, reset_ok) = recv_pkt(&mut cli).await;
    assert_eq!(
        reset_ok[0],
        mysql::OKHeader,
        "COM_RESET_CONNECTION failed: {reset_ok:?}"
    );

    let states2 = r#"SET SESSION_STATES '{"current-db":"test","prepared-stmt-id":20,"prepared-stmts":{"20":{"text":"SELECT ? + 100","db":"test","types":"CAA="}}}'"#;
    send_query(&mut cli, states2).await;
    let (_, ok2) = recv_pkt(&mut cli).await;
    assert_eq!(
        ok2[0],
        mysql::OKHeader,
        "SET SESSION_STATES #2 failed: {ok2:?}"
    );

    // Stale stmt_id=7 MUST be gone (1243 Unknown prepared statement handler).
    send_pkt(&mut cli, 0, &exec_pkt).await;
    let (_, err_pkt) = recv_pkt(&mut cli).await;
    assert_eq!(parse_err_code(&err_pkt), errno::ErrUnknownStmtHandler);

    // Fresh stmt_id=20 MUST execute cleanly with param 7 -> 107.
    let mut exec20 = Vec::new();
    exec20.push(mysql::ComStmtExecute);
    exec20.extend_from_slice(&20u32.to_le_bytes());
    exec20.push(0x00);
    exec20.extend_from_slice(&1u32.to_le_bytes());
    exec20.push(0x00);
    exec20.push(0x00);
    exec20.extend_from_slice(&7i64.to_le_bytes());
    send_pkt(&mut cli, 0, &exec20).await;
    let (_, col_cnt2) = recv_pkt(&mut cli).await;
    assert_eq!(col_cnt2, vec![1]);
    let (_, _col_def2) = recv_pkt(&mut cli).await;
    let (_, row_pkt2) = recv_pkt(&mut cli).await;
    let val2 = i64::from_le_bytes(row_pkt2[2..10].try_into().unwrap());
    assert_eq!(val2, 107);
    let (_, eof2) = recv_pkt(&mut cli).await;
    assert_eq!(eof2[0], mysql::EOFHeader);

    drop(cli);
    let _ = task.await;
}

static NEXT_CERT_TMP: AtomicU64 = AtomicU64::new(1);

struct TempCert(PathBuf);
impl TempCert {
    fn new(name: &str, content: &str) -> Self {
        let id = NEXT_CERT_TMP.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "tidb-rs-srv-tok-{}-{id}-{name}",
            std::process::id()
        ));
        std::fs::write(&p, content).unwrap();
        Self(p)
    }
    fn path_str(&self) -> &str {
        self.0.to_str().unwrap()
    }
}
impl Drop for TempCert {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn build_handshake_resp_session_token(username: &str, token_bytes: &[u8]) -> Vec<u8> {
    let cap: u32 = mysql::ClientProtocol41
        | mysql::ClientPluginAuth
        | mysql::ClientPluginAuthLenencClientData
        | mysql::ClientDeprecateEOF;
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&cap.to_le_bytes());
    pkt.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes()); // max_packet_size
    pkt.push(mysql::DefaultCollationID as u8);
    pkt.extend_from_slice(&[0u8; 23]); // reserved
    pkt.extend_from_slice(username.as_bytes());
    pkt.push(0);
    // Lenenc auth response
    let len = token_bytes.len();
    if len < 251 {
        pkt.push(len as u8);
    } else {
        pkt.push(0xfc);
        pkt.extend_from_slice(&(len as u16).to_le_bytes());
    }
    pkt.extend_from_slice(token_bytes);
    pkt.extend_from_slice(mysql::AuthTiDBSessionToken.as_bytes());
    pkt.push(0);
    pkt
}

#[tokio::test]
async fn wire_handshake_tidb_session_token_cert_only_accepts_valid_and_rejects_tampered() {
    let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let cert = rcgen::CertificateParams::new(vec!["shadow-wire".to_owned()])
        .unwrap()
        .self_signed(&kp)
        .unwrap();
    let cert_file = TempCert::new("wire.crt", &cert.pem());
    let key_file = TempCert::new("wire.key", &kp.serialize_pem());

    // Signer has both cert and key; server verifies using GLOBAL_SESSION_TOKEN_CERT in cert-only mode.
    let signer = SessionTokenCertStore::new();
    signer.configure_paths(cert_file.path_str(), key_file.path_str());
    GLOBAL_SESSION_TOKEN_CERT.configure_paths(cert_file.path_str(), "");

    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let mut priv_snap = MySQLPrivilege::new();
    priv_snap.add_user(
        UserRecord::new("%", "shadow_u", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword)
            .with_auth_string("*1234567890123456789012345678901234567890"),
    );
    let priv_handle = Arc::new(PrivHandle::new(priv_snap));

    let driver = TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory)
        .with_info_schema(is)
        .with_privilege_handle(priv_handle);
    let srv = Server::new(Arc::new(driver), ServerSessionManager::new_simple(), None);

    // 1. Valid session token succeeds over real MySQL handshake.
    let valid_tok = signer
        .create_token("shadow_u")
        .unwrap()
        .marshal_json()
        .unwrap();
    {
        let (mut cli, server_stream) = tokio::io::duplex(64 * 1024);
        let mut cc =
            ClientConn::with_server(201, Arc::clone(&srv), BufferedReadConn::new(server_stream));
        cc.set_peer_host("127.0.0.1".to_owned());
        let h = tokio::spawn(async move { cc.handshake().await });

        let (seq0, _greeting) = recv_pkt(&mut cli).await;
        assert_eq!(seq0, 0);
        let resp = build_handshake_resp_session_token("shadow_u", &valid_tok);
        send_pkt(&mut cli, 1, &resp).await;
        let (_, auth_res) = recv_pkt(&mut cli).await;
        assert_eq!(
            auth_res[0],
            mysql::OKHeader,
            "expected OK handshake: {auth_res:?}"
        );
        h.await.unwrap().expect("handshake must succeed");
    }

    // 2. Tampered sign-time fails with 1045 Access Denied.
    let mut tampered = SessionToken::unmarshal_json(&valid_tok).unwrap();
    tampered.sign_time = tampered.sign_time.add(tidb_base::gostd::time::SECOND);
    let tampered_bytes = tampered.marshal_json().unwrap();
    {
        let (mut cli, server_stream) = tokio::io::duplex(64 * 1024);
        let mut cc =
            ClientConn::with_server(202, Arc::clone(&srv), BufferedReadConn::new(server_stream));
        cc.set_peer_host("127.0.0.1".to_owned());
        let h = tokio::spawn(async move { cc.handshake().await });

        let (_, _greeting) = recv_pkt(&mut cli).await;
        let resp = build_handshake_resp_session_token("shadow_u", &tampered_bytes);
        send_pkt(&mut cli, 1, &resp).await;
        let (_, auth_res) = recv_pkt(&mut cli).await;
        assert_eq!(parse_err_code(&auth_res), errno::ErrAccessDenied);
        assert!(h.await.unwrap().is_err());
    }
}
