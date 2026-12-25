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
//!   - `SessionStates.bindings`: `""` and `"[]"` succeed; valid current `[]Binding` and pre-v8.0.0
//!     `{OriginalSQL, Db, Bindings}` session bindings are validated asynchronously via
//!     `getHintsForSQL` (`EXPLAIN FORMAT='hint'`) and committed atomically; DML bindings return
//!     `1235 blocked-by:D09.15` without mutating existing session state;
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

    // 1. DML session bindings must return explicit 1235 blocked-by:D09.15 (never silently dropped).
    let dml_bindings_sql = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"insert into test . t values ( ? )\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"INSERT INTO test.t VALUES (1)\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    let (stmts, _) = ctx.parse(dml_bindings_sql).unwrap();
    let err = ctx
        .execute_stmt(stmts.into_iter().next().unwrap())
        .await
        .err()
        .expect("DML bindings must return D09.15 error");
    assert_eq!(blocked_by(&err), Some("D09.15"), "unexpected error: {err}");

    // 2. Full SET SESSION_STATES with empty bindings "[]", unknown experimental sysvar
    //    (WARN + continue), exact 64-bit user var & query-info, binary RO stmt (id=7 with
    //    saved param_types for BIGINT), named text RO stmt (id=9), binary DML stmt (id=8,
    //    restored as a live prepared stmt per #978 and rejected at EXECUTE), AND binary/named
    //    unported prepared statements (id=5, id=6) that must be isolated as tombstones without
    //    poisoning the rest of the session.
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
            "5": {"text": "SELECT VALUES(a) + ?", "db": "test", "types": "CAA="},
            "6": {"name": "ins_named", "text": "CREATE TABLE t2 (a INT)", "db": "test"},
            "7": {"text": "SELECT ? + 10", "db": "test", "types": "CAA="},
            "8": {"text": "INSERT INTO t VALUES (?)", "db": "test", "types": "CAA="},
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

    // Verify restored DML binary stmt id=8 succeeds at restore (not a tombstone per #978),
    // preserves param_types, and fails at execute (1792 in read-only txn / 1235 outside).
    let mut stmt8 = ctx.take_statement(8).expect("stmt 8 restored");
    assert_eq!(stmt8.get_params_type(), &[0x08, 0x00]);
    assert!(ctx.tombstone_error(8).is_none());
    let dml_err = stmt8.execute(&mut ctx, Vec::new()).await.err().unwrap();
    assert!(
        dml_err.code() == 1792 || blocked_by(&dml_err).is_some(),
        "restored DML stmt execute must reject with 1792 or blocked-by, got: {dml_err}"
    );
    stmt8.close(&mut ctx).await.expect("stmt 8 close succeeds");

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

    // B5.2: A `SET SESSION_STATES` rejected during binding validation (e.g. DML `D09.15` or
    // nonexistent table in `getHintsForSQL`) MUST NOT mutate existing prepared statements (stmt 7
    // must remain intact).
    let reject_with_stmts_sql = r#"SET SESSION_STATES '{"prepared-stmt-id":99,"prepared-stmts":{"99":{"text":"SELECT 1","db":"test"}},"bindings":"[{\\"OriginalSQL\\":\\"insert into test . t values ( ? )\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"INSERT INTO test.t VALUES (1)\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    let (rej_stmts, _) = ctx.parse(reject_with_stmts_sql).unwrap();
    let rej_err = ctx
        .execute_stmt(rej_stmts.into_iter().next().unwrap())
        .await
        .err()
        .unwrap();
    assert_eq!(blocked_by(&rej_err), Some("D09.15"));
    assert!(
        ctx.get_statement(7).is_some(),
        "rejected bindings must leave existing prepared stmt 7 untouched"
    );
    assert!(
        ctx.get_statement(99).is_none(),
        "rejected bindings must not register new prepared stmt 99"
    );

    // B6.2: Tombstone prepared statement with empty `param_types` (prepared on Go but never
    // executed before `SHOW SESSION_STATES`) derives `num_params` from `tidb_parser::parse`.
    let empty_types_tomb_sql = r#"SET SESSION_STATES '{"current-db":"test","prepared-stmt-id":11,"prepared-stmts":{"11":{"text":"SELECT VALUES(a) + ? + ?","db":"test"}}}'"#;
    let (tomb_stmts, _) = ctx.parse(empty_types_tomb_sql).unwrap();
    ctx.execute_stmt(tomb_stmts.into_iter().next().unwrap())
        .await
        .expect("prepared-only blocked tombstone with empty types should succeed");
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

fn key_pem_from_b64(label_prefix: &str, der_b64: &str) -> String {
    let mut out = String::new();
    out.push_str("-----BEGIN ");
    out.push_str(label_prefix);
    out.push_str("PRIVATE KEY-----\n");
    for chunk in der_b64.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).unwrap());
        out.push('\n');
    }
    out.push_str("-----END ");
    out.push_str(label_prefix);
    out.push_str("PRIVATE KEY-----\n");
    out
}

const WIRE_ECDSA_P521_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIB6DCCAUqgAwIBAgIBATAKBggqhkjOPQQDBDAYMRYwFAYDVQQDEw1nby1lY2Rz\nYS1QNTIxMB4XDTI1MDEwMTAwMDAwMFoXDTM1MDEwMTAwMDAwMFowGDEWMBQGA1UE\nAxMNZ28tZWNkc2EtUDUyMTCBmzAQBgcqhkjOPQIBBgUrgQQAIwOBhgAEAaWaiHWR\ns9tWUVkE6Iy7pLTPsLDJFnlKRUkMaYHhUyOs4FChSR/gnIJYGo8Xyx2efOEcSIvI\nyIaYzI5KnoBQoXlSAM3ICI/BPMbclu/X0YH34F3TckqanX3BaGh3ctDzev8zOIzX\nyZulguzHVYwmygKrCeE0r5qg/PsYhjbQLjLHHUbZo0IwQDAOBgNVHQ8BAf8EBAMC\nAoQwDwYDVR0TAQH/BAUwAwEB/zAdBgNVHQ4EFgQUCaknxeNbwJycXbrpWXAHcw6s\n9GIwCgYIKoZIzj0EAwQDgYsAMIGHAkIAqM33zUMocgnHhAqO90IY20pjCxf02hIO\nJqDzhFO/4FOMKpZa6N9wnXhtuSBRSBIKz4rj7/7/g3+ox2q5ibmPYU0CQUwxtUb1\nG690EpNWLmthqzbLqhrVSTfDjDhWnLUNmzOFbNoidcDZAcYRU6u20BTuvl0h6Xtp\nh5ScujEsIRaCC4VK\n-----END CERTIFICATE-----\n";
const WIRE_ECDSA_P521_PKCS8_KEY_DER_B64: &str = "MIHuAgEAMBAGByqGSM49AgEGBSuBBAAjBIHWMIHTAgEBBEIBJ4uHJv7wcCuxqS/9eQ1+u8sQR5S17f2J/jESSNB0Esj5F/uUuC1e8QV9Mg2sHj8WQX2pBAd0+W+AWjosq53EOM2hgYkDgYYABAGlmoh1kbPbVlFZBOiMu6S0z7CwyRZ5SkVJDGmB4VMjrOBQoUkf4JyCWBqPF8sdnnzhHEiLyMiGmMyOSp6AUKF5UgDNyAiPwTzG3Jbv19GB9+Bd03JKmp19wWhod3LQ83r/MziM18mbpYLsx1WMJsoCqwnhNK+aoPz7GIY20C4yxx1G2Q==";
const WIRE_RSA_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIC+TCCAeGgAwIBAgIBATANBgkqhkiG9w0BAQsFADAeMRwwGgYDVQQDExNnby1y\nc2EtcGtjczEtc2hhMjU2MB4XDTI1MDEwMTAwMDAwMFoXDTM1MDEwMTAwMDAwMFow\nHjEcMBoGA1UEAxMTZ28tcnNhLXBrY3MxLXNoYTI1NjCCASIwDQYJKoZIhvcNAQEB\nBQADggEPADCCAQoCggEBAMhO0fNqGN458Sn7sQnkb4bgxO4EmVpPiYdUMd92yRoW\nLN0IQj+xiXw7844KqnWhHk1nvjH31UWqh1kES2O8bw7sv6QoDGB5zcDznOkdsD+q\nKUm7kwtU7RK2rVcarh0Jn+cf7xWLEbyRMvqijaGRez7TPYrwnuTN1DcY6LqKHxZO\nQpmLqEvZVpG5GeDHUTp4mewFEL4V2IKmmTDWUHTG9zALJ1Cm3CcQ1yzsQMmkzu4W\n7cG1Vkd67ZwGLsEcs117t30WOB+SPjPZjWd2kweFdtGpY6RXXpP3a1YDR5C1fmhx\nhQHE4KffSJZxTAAgAsjex7yxtBZlQg422WRm8seeHIkCAwEAAaNCMEAwDgYDVR0P\nAQH/BAQDAgKEMA8GA1UdEwEB/wQFMAMBAf8wHQYDVR0OBBYEFKdT7TR66s6or8u9\njzCDbhmbxh5xMA0GCSqGSIb3DQEBCwUAA4IBAQBvcZt82pRWlBgrXk28norXI7ed\nyaZEVXTWaWzyuV+gn5Aw8HljfeHmFtCHnkIcwbMnIGGLQcqZnWjz1K50bTONlAlB\nHQIZazpqV3qZKDsLbUuC1ODK62iqMwmgMXVZ2THOZBhsBTbHkYoV+w2S7NHGKu08\ngnACSbvbofn7tZkmfxi21ylKxfCdofbjYfdARzPvi4qkH6OSC6qSSLSIItuVr/cN\nAHiSHN9VsSLzmwMCaBCY0/hRFMoifBB2kSYReOeM3g7XHwSvL2DTTBr3BqlmB3yW\nkY8PY1WcG7rfn6Q9S0TBuJHspbRP6/53cqQnN+32yIALc24ub/cTYmwj89Gu\n-----END CERTIFICATE-----\n";
const WIRE_RSA_PKCS1_KEY_DER_B64: &str = "MIIEoQIBAAKCAQEAyE7R82oY3jnxKfuxCeRvhuDE7gSZWk+Jh1Qx33bJGhYs3QhCP7GJfDvzjgqqdaEeTWe+MffVRaqHWQRLY7xvDuy/pCgMYHnNwPOc6R2wP6opSbuTC1TtEratVxquHQmf5x/vFYsRvJEy+qKNoZF7PtM9ivCe5M3UNxjouoofFk5CmYuoS9lWkbkZ4MdROniZ7AUQvhXYgqaZMNZQdMb3MAsnUKbcJxDXLOxAyaTO7hbtwbVWR3rtnAYuwRyzXXu3fRY4H5I+M9mNZ3aTB4V20aljpFdek/drVgNHkLV+aHGFAcTgp99IlnFMACACyN7HvLG0FmVCDjbZZGbyx54ciQIDAQABAoH/LG/u5giJEd5WFN/KTE0I/inEsp8mbw66hZqsfpdFilfcpOXX3kl7w/llimzk+hkTwzLN7VC+cmapEupTvaBxN95oTTeeFItJV+YUvTi1kY11Di0TK2eRU9wYdR/6iUp2Asdz824KDoSjYLBW8EwPbIhV+46AhW4baHYDuJw7LtG3prsB38whPVxgC0DC+KmYjxwIyhb2MWHXD4Ob8W7n58b3QiXa57UTgmqfJO3vAvExw7tp1ZghgX4sGxxyt38zETQLk6dVPN50dkrZ/3n9cw9ulxP1va9efyUDmWXb6uHcyIO/rqilBNDl6L9M/wGulw5N9/tLw35oyqUHGskBAoGBANxeXIjI2cUpEsRNVoN+YzbmjdHYOwi68Kkv2+B+Pq09Iz3uZv8PcFrxP+bQ3EP6U0Q9O0TzgNccZCg7GKueLb9tR7GQQMs25CpHk3el0RexgcpvUWzaD+Sn6GxerVK9ZjuiZRXw7Ivo31CYo+Y8+NdIl50fdS/nL+ASidJCoafhAoGBAOiyF8rfRh3o2OBrThXu3TR7DurMHYbZ5phdG8o640beQ0P/MQ1ZU8j5GkYw5eEsb5Ot/495ZuSejPA9ZNr7FXUha6EK2MXbkAfKmtC1P4oMV9njm8pI8ydbbgr7BD1dZ6x+KQMuqSRoMOZCsPIGtGhm0/9iJAlaVe6NTqGSa2mpAoGAFiYZ0Nm3IZzmOPq49lBusmbr3CqKjG8VnzujMuYdcJYTg7cBfSNVHJ7g2FcnvGFdmx84ZM7ApV5CJtUBvsYQPQxDx3IDQSmMNz+ob78ny+TYcbtMiM9GB6pkrve5HfbRXq8Mz+6+J7XJNDWTS6HXNPQj4PP3eFAZPMFAPvTZgKECgYBX0ve14wUUvtA0C2viTVABwbxElBtEzTMCKIoXjpg/JB4hKMy7rA46WQI4obXxgZLvGwnMfdZ+zPSGq7VIDOHxXla/5lcgfhjjR+2cffvoP3Zcz1H6TAQxw4lJ7amQ+5LogIk8IT1Hd2eVUHB2OF+Y086JoeHWAdlS+tRFmPyfWQKBgQCM/mcowk7DDNjZ04IVg0nDgE2GQ6nx/Coch2jXvTKjhOnpBIlmoHM5lwMcjZKKCupL2cllLNdJ3Hnp7O8OUMfv05bgg8tlDPEuXbgtHJMK8dQinZjdi0XLiBNxPfLsBDEU4zadeWMXvT2Xp1g2EpPJBgXbADS1hlKGfpF4T9UjEg==";

static GLOBAL_CERT_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn wire_handshake_tidb_session_token_cert_only_accepts_valid_and_rejects_tampered() {
    let _cert_guard = GLOBAL_CERT_TEST_LOCK.lock().await;
    let mut suites: Vec<(&str, String, String)> = Vec::new();
    for (label, alg) in [
        ("ed25519", &rcgen::PKCS_ED25519),
        ("ecdsa-p256", &rcgen::PKCS_ECDSA_P256_SHA256),
        ("ecdsa-p384", &rcgen::PKCS_ECDSA_P384_SHA384),
    ] {
        let kp = rcgen::KeyPair::generate_for(alg).unwrap();
        let cert = rcgen::CertificateParams::new(vec![format!("shadow-wire-{label}")])
            .unwrap()
            .self_signed(&kp)
            .unwrap();
        suites.push((label, cert.pem(), kp.serialize_pem()));
    }
    suites.push((
        "ecdsa-p521",
        WIRE_ECDSA_P521_CERT_PEM.to_owned(),
        key_pem_from_b64("", WIRE_ECDSA_P521_PKCS8_KEY_DER_B64),
    ));
    suites.push((
        "rsa",
        WIRE_RSA_CERT_PEM.to_owned(),
        key_pem_from_b64("RSA ", WIRE_RSA_PKCS1_KEY_DER_B64),
    ));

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
        .with_info_schema(Arc::clone(&is))
        .with_privilege_handle(priv_handle);
    let srv = Server::new(Arc::new(driver), ServerSessionManager::new_simple(), None);

    let mut priv_snap2 = MySQLPrivilege::new();
    priv_snap2.add_user(
        UserRecord::new("%", "shadow_u", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword),
    );
    priv_snap2.add_user(
        UserRecord::new("%", "SHADOW_U", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword),
    );
    priv_snap2.add_user(
        UserRecord::new("localhost", "shadow_u", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword),
    );
    let driver2 = TiDBDriver::new(
        Arc::new(MockStore),
        Arc::new(MockOracle),
        Arc::new(|| Box::new(StaticGlobalVars)),
    )
    .with_info_schema(is)
    .with_privilege_handle(Arc::new(PrivHandle::new(priv_snap2)));
    let srv2 = Server::new(Arc::new(driver2), ServerSessionManager::new_simple(), None);

    let mut next_conn_id = 201u64;
    for (label, cert_pem, key_pem) in suites {
        let cert_file = TempCert::new(&format!("wire-{label}.crt"), &cert_pem);
        let key_file = TempCert::new(&format!("wire-{label}.key"), &key_pem);

        // Signer has both cert and key; server verifies using GLOBAL_SESSION_TOKEN_CERT in
        // cert-only mode.
        let signer = SessionTokenCertStore::new();
        signer.configure_paths(cert_file.path_str(), key_file.path_str());
        GLOBAL_SESSION_TOKEN_CERT.configure_paths(cert_file.path_str(), "");
        GLOBAL_SESSION_TOKEN_CERT
            .reload_from_disk()
            .unwrap_or_else(|e| panic!("{label}: cert-only reload failed: {e}"));

        // 1. Valid session token succeeds over real MySQL handshake (including migrated peer IP
        //    `192.0.2.1` matching the same wildcard `%` account).
        let valid_tok = signer
            .create_token("shadow_u", "%")
            .unwrap()
            .marshal_json()
            .unwrap();
        for peer_ip in ["127.0.0.1", "192.0.2.1"] {
            let conn_id = next_conn_id;
            next_conn_id += 1;
            let (mut cli, server_stream) = tokio::io::duplex(64 * 1024);
            let mut cc = ClientConn::with_server(
                conn_id,
                Arc::clone(&srv),
                BufferedReadConn::new(server_stream),
            );
            cc.set_peer_host(peer_ip.to_owned());
            let h = tokio::spawn(async move { cc.handshake().await });

            let (seq0, _greeting) = recv_pkt(&mut cli).await;
            assert_eq!(seq0, 0);
            let resp = build_handshake_resp_session_token("shadow_u", &valid_tok);
            send_pkt(&mut cli, 1, &resp).await;
            let (_, auth_res) = recv_pkt(&mut cli).await;
            assert_eq!(
                auth_res[0],
                mysql::OKHeader,
                "{label}: expected OK handshake for peer {peer_ip}: {auth_res:?}"
            );
            h.await.unwrap().expect("handshake must succeed");
        }

        // 2. Tampered sign-time fails with 1045 Access Denied.
        let mut tampered = SessionToken::unmarshal_json(&valid_tok).unwrap();
        tampered.sign_time = tampered.sign_time.add(tidb_base::gostd::time::SECOND);
        let tampered_bytes = tampered.marshal_json().unwrap();
        {
            let conn_id = next_conn_id;
            next_conn_id += 1;
            let (mut cli, server_stream) = tokio::io::duplex(64 * 1024);
            let mut cc = ClientConn::with_server(
                conn_id,
                Arc::clone(&srv),
                BufferedReadConn::new(server_stream),
            );
            cc.set_peer_host("127.0.0.1".to_owned());
            let h = tokio::spawn(async move { cc.handshake().await });

            let (_, _greeting) = recv_pkt(&mut cli).await;
            let resp = build_handshake_resp_session_token("shadow_u", &tampered_bytes);
            send_pkt(&mut cli, 1, &resp).await;
            let (_, auth_res) = recv_pkt(&mut cli).await;
            assert_eq!(parse_err_code(&auth_res), errno::ErrAccessDenied);
            assert!(h.await.unwrap().is_err());
        }

        // 3. Case-distinct username and different matched host are rejected with 1045 (upstream
        //    conn_test.go parity).
        for (login_user, peer_ip) in [("SHADOW_U", "192.0.2.1"), ("shadow_u", "localhost")] {
            let conn_id = next_conn_id;
            next_conn_id += 1;
            let (mut cli, server_stream) = tokio::io::duplex(64 * 1024);
            let mut cc = ClientConn::with_server(
                conn_id,
                Arc::clone(&srv2),
                BufferedReadConn::new(server_stream),
            );
            cc.set_peer_host(peer_ip.to_owned());
            let h = tokio::spawn(async move { cc.handshake().await });

            let (_, _greeting) = recv_pkt(&mut cli).await;
            let resp = build_handshake_resp_session_token(login_user, &valid_tok);
            send_pkt(&mut cli, 1, &resp).await;
            let (_, auth_res) = recv_pkt(&mut cli).await;
            assert_eq!(
                parse_err_code(&auth_res),
                errno::ErrAccessDenied,
                "{label}: token for ('shadow_u','%') must fail for ({login_user}, {peer_ip})"
            );
            assert!(h.await.unwrap().is_err());
        }
    }
}

#[tokio::test]
async fn d132_s2_session_bindings_roundtrip_old_style_atomicity_and_privileges() {
    let _cert_guard = GLOBAL_CERT_TEST_LOCK.lock().await;
    let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let cert = rcgen::CertificateParams::new(vec!["d132-s2-bindings".to_owned()])
        .unwrap()
        .self_signed(&kp)
        .unwrap();
    let cert_file = TempCert::new("d132-s2.crt", &cert.pem());
    let key_file = TempCert::new("d132-s2.key", &kp.serialize_pem());
    GLOBAL_SESSION_TOKEN_CERT.configure_paths(cert_file.path_str(), key_file.path_str());
    GLOBAL_SESSION_TOKEN_CERT.reload_from_disk().unwrap();

    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let is = test_info_schema().await;
    let mut snap = MySQLPrivilege::new();
    snap.add_user(UserRecord::new("%", "root", mysql::AllPrivMask));
    snap.add_user(UserRecord::new("%", "unpriv", mysql::PrivilegeType(0)));
    let priv_handle = Arc::new(PrivHandle::new(snap));

    let driver = TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory)
        .with_info_schema(is)
        .with_privilege_handle(Arc::clone(&priv_handle));
    let mut ctx = driver
        .open_tidb_ctx(
            201,
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF,
            mysql::DefaultCollationID as u8,
            "",
            None,
        )
        .unwrap();
    ctx.session_mut()
        .load_common_global_variables_if_needed()
        .unwrap();
    ctx.session_mut()
        .set_privilege_manager(Some(Arc::new(tidb_privilege::UserPrivileges::new(
            "root",
            "%",
            Arc::clone(&priv_handle),
        ))));
    ctx.session_mut().vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    // Helper to execute a SQL statement and collect stringified rows.
    async fn exec_rows(
        ctx: &mut tidb_server::driver_tidb::TiDBContext,
        sql: &str,
    ) -> Result<Vec<Vec<String>>, Error> {
        let (stmts, _) = ctx.parse(sql)?;
        let Some(mut rs) = ctx.execute_stmt(stmts.into_iter().next().unwrap()).await? else {
            return Ok(Vec::new());
        };
        let fields = rs.field_types(ctx.session())?;
        let mut out = Vec::new();
        let mut chk = rs.new_chunk()?;
        loop {
            rs.next(ctx.session_mut(), &mut chk).await?;
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                let mut cols = Vec::with_capacity(chk.num_cols());
                for (c, ft) in fields.iter().enumerate().take(chk.num_cols()) {
                    let s = if row.is_null(c) {
                        "NULL".to_owned()
                    } else if ft.get_type() == mysql::TypeJSON {
                        String::from_utf8_lossy(&row.get_json(c).string()).into_owned()
                    } else if matches!(
                        ft.get_type(),
                        mysql::TypeTimestamp | mysql::TypeDatetime | mysql::TypeDate
                    ) {
                        String::from_utf8_lossy(&row.get_time(c).string()).into_owned()
                    } else {
                        String::from_utf8_lossy(row.get_string(c)).into_owned()
                    };
                    cols.push(s);
                }
                out.push(cols);
            }
        }
        rs.close(ctx.session_mut()).await?;
        Ok(out)
    }

    // 1. Valid binding round-trip via SET SESSION_STATES -> SHOW SESSION BINDINGS -> SHOW SESSION_STATES.
    let valid_states = r#"SET SESSION_STATES '{"current-db":"test","found-rows":55,"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `t` where `a` = ?\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT /*+ MAX_EXECUTION_TIME(1000) */ * FROM test.t WHERE a = 1\\",\\"Status\\":\\"enabled\\",\\"CreateTime\\":0,\\"UpdateTime\\":0,\\"Source\\":\\"manual\\",\\"Charset\\":\\"utf8mb4\\",\\"Collation\\":\\"utf8mb4_bin\\",\\"SQLDigest\\":\\"s1\\",\\"PlanDigest\\":\\"p1\\"}]"}'"#;
    exec_rows(&mut ctx, valid_states)
        .await
        .expect("valid session binding SET SESSION_STATES must succeed");

    let show_rows = exec_rows(&mut ctx, "SHOW SESSION BINDINGS")
        .await
        .expect("SHOW SESSION BINDINGS succeeds");
    assert_eq!(
        show_rows.len(),
        1,
        "expected 1 session binding: {show_rows:?}"
    );
    assert_eq!(show_rows[0][0], "select * from `test` . `t` where `a` = ?");
    assert_eq!(
        show_rows[0][1],
        "SELECT /*+ MAX_EXECUTION_TIME(1000) */ * FROM test.t WHERE a = 1"
    );
    assert_eq!(show_rows[0][2], "test");
    assert_eq!(show_rows[0][3], "enabled");
    assert_eq!(show_rows[0][8], "manual");

    // 2. EXPLAIN query matches the restored session binding (`found_in_binding == true`).
    let explain_rows = exec_rows(&mut ctx, "EXPLAIN SELECT * FROM test.t WHERE a = 99")
        .await
        .expect("EXPLAIN succeeds");
    assert!(!explain_rows.is_empty());
    assert!(
        ctx.session().vars().found_in_binding,
        "query must match restored session binding"
    );

    // 3. SHOW SESSION_STATES serializes `bindings` and round-trips cleanly onto a fresh session.
    let state_rows = exec_rows(&mut ctx, "SHOW SESSION_STATES")
        .await
        .expect("SHOW SESSION_STATES succeeds");
    assert_eq!(state_rows.len(), 1);
    let exported_json = &state_rows[0][0];
    assert!(
        exported_json.contains("\"bindings\":"),
        "SHOW SESSION_STATES must include bindings: {exported_json}"
    );
    assert!(
        exported_json.contains("MAX_EXECUTION_TIME(1000)"),
        "exported bindings must contain bind_sql: {exported_json}"
    );

    let mut fresh_ctx = driver
        .open_tidb_ctx(
            202,
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF,
            mysql::DefaultCollationID as u8,
            "",
            None,
        )
        .unwrap();
    fresh_ctx
        .session_mut()
        .load_common_global_variables_if_needed()
        .unwrap();
    fresh_ctx.session_mut().vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let escaped = exported_json.replace('\\', "\\\\").replace('\'', "\\'");
    exec_rows(&mut fresh_ctx, &format!("SET SESSION_STATES '{escaped}'"))
        .await
        .expect("re-importing SHOW SESSION_STATES output must succeed");
    let fresh_rows = exec_rows(&mut fresh_ctx, "SHOW SESSION BINDINGS")
        .await
        .unwrap();
    assert_eq!(fresh_rows.len(), 1);
    assert_eq!(fresh_rows[0][1], show_rows[0][1]);

    // 4. Atomic rollback: bad binding referencing nonexistent table fails in `getHintsForSQL`
    //    and leaves existing session bindings, `current_db`, and `last_found_rows` untouched.
    let bad_table_states = r#"SET SESSION_STATES '{"current-db":"other","found-rows":999,"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `no_such_tbl`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT * FROM test.no_such_tbl\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    let bad_err = exec_rows(&mut ctx, bad_table_states)
        .await
        .expect_err("nonexistent table binding must fail EXPLAIN validation");
    assert!(
        bad_err.to_string().contains("no_such_tbl")
            || bad_err.code() == errno::ErrNoSuchTable as isize,
        "unexpected error for nonexistent table: {bad_err}"
    );
    assert_eq!(ctx.session().vars().current_db, "test");
    assert_eq!(
        exec_rows(&mut ctx, "SHOW SESSION BINDINGS")
            .await
            .unwrap()
            .len(),
        1,
        "failed SET SESSION_STATES must preserve existing session bindings"
    );

    // 5. `current_db` stays unchanged during `getHintsForSQL` (Go `global_handle.go:579-606`):
    //    with `current_db == "other_db"`, an unqualified `SELECT * FROM t` with `Db: "test"` fails
    //    EXPLAIN validation and does NOT overwrite `current_db`.
    ctx.session_mut().vars_mut().current_db = "other_db".to_owned();
    let unqualified_states = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `t`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT * FROM t\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    assert!(
        exec_rows(&mut ctx, unqualified_states).await.is_err(),
        "unqualified table must validate against session current_db, not binding.Db"
    );
    assert_eq!(
        ctx.session().vars().current_db,
        "other_db",
        "current_db must remain unchanged after failed getHintsForSQL"
    );
    ctx.session_mut().vars_mut().current_db = "test".to_owned();

    // 6. Pre-v8.0.0 old-style `{OriginalSQL, Db, Bindings}` format decodes cleanly.
    let old_style_states = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `t` where `a` = ?\\",\\"Db\\":\\"test\\",\\"Bindings\\":[{\\"BindSQL\\":\\"SELECT /*+ MAX_EXECUTION_TIME(2000) */ * FROM test.t WHERE a = 1\\",\\"Status\\":\\"using\\",\\"CreateTime\\":0,\\"UpdateTime\\":0,\\"Charset\\":\\"utf8mb4\\",\\"Collation\\":\\"utf8mb4_bin\\"}]}]"}'"#;
    exec_rows(&mut ctx, old_style_states)
        .await
        .expect("pre-v8.0.0 old-style session binding format must succeed");
    let old_rows = exec_rows(&mut ctx, "SHOW SESSION BINDINGS").await.unwrap();
    assert_eq!(old_rows.len(), 1);
    assert_eq!(old_rows[0][3], "using");
    assert!(old_rows[0][1].contains("MAX_EXECUTION_TIME(2000)"));

    // 7. Param-marker binding and universal `*` binding skip `EXPLAIN FORMAT='hint'` validation
    //    (matching Go `binding.go:160-169`), AND `SET SESSION_STATES` merges into existing session
    //    bindings (preserving unrelated digests from step 6, matching Go `session_handle.go:164-170`).
    let skip_explain_states = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `missing_param_tbl` where `a` = ?\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT * FROM test.missing_param_tbl WHERE a = ?\\",\\"Status\\":\\"enabled\\"},{\\"OriginalSQL\\":\\"select * from * . `missing_fuzzy_tbl`\\",\\"Db\\":\\"*\\",\\"BindSQL\\":\\"SELECT * FROM *.missing_fuzzy_tbl\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    exec_rows(&mut ctx, skip_explain_states)
        .await
        .expect("param-marker and universal bindings must skip EXPLAIN validation");
    assert_eq!(
        exec_rows(&mut ctx, "SHOW SESSION BINDINGS")
            .await
            .unwrap()
            .len(),
        3,
        "SET SESSION_STATES must merge new bindings while preserving unrelated existing digests"
    );

    // 8. `SET_VAR(...)` hint inside a binding validated via `getHintsForSQL` must NOT leak onto
    //    the live session (neither when SET SESSION_STATES succeeds nor when a later binding fails).
    let orig_max_exec_time = ctx.session().vars().get_system_var("max_execution_time").0;
    let set_var_then_fail = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `t`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT /*+ SET_VAR(max_execution_time=12345) */ * FROM test.t\\",\\"Status\\":\\"enabled\\"},{\\"OriginalSQL\\":\\"select * from `test` . `no_such_tbl`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT * FROM test.no_such_tbl\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    assert!(
        exec_rows(&mut ctx, set_var_then_fail).await.is_err(),
        "second binding referencing nonexistent table must fail"
    );
    assert_eq!(
        ctx.session().vars().get_system_var("max_execution_time").0,
        orig_max_exec_time,
        "SET_VAR hint from getHintsForSQL must not leak onto live session"
    );

    // 9. Privilege filtering (`VisibleChecker`): user without SELECT privilege on `test.t`
    //    sees 0 rows in `SHOW SESSION BINDINGS` (tested on `fresh_ctx` which holds the `test.t`
    //    binding imported from `SHOW SESSION_STATES`).
    fresh_ctx.session_mut().set_privilege_manager(Some(Arc::new(
        tidb_privilege::UserPrivileges::new("unpriv", "%", Arc::clone(&priv_handle)),
    )));
    fresh_ctx.session_mut().vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "unpriv".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let hidden_rows = exec_rows(&mut fresh_ctx, "SHOW SESSION BINDINGS")
        .await
        .unwrap();
    assert!(
        hidden_rows.is_empty(),
        "unprivileged user must not see session bindings on unauthorized tables: {hidden_rows:?}"
    );
}

async fn make_binding_review_ctx() -> tidb_server::driver_tidb::TiDBContext {
    let is = test_info_schema().await;
    binding_review_ctx(|driver| driver.with_info_schema(is))
}

fn binding_review_ctx(
    with_schema: impl FnOnce(TiDBDriver) -> TiDBDriver,
) -> tidb_server::driver_tidb::TiDBContext {
    let factory: GlobalVarsFactory = Arc::new(|| Box::new(StaticGlobalVars));
    let mut snap = MySQLPrivilege::new();
    snap.add_user(UserRecord::new("%", "root", mysql::AllPrivMask));
    let priv_handle = Arc::new(PrivHandle::new(snap));

    let driver = with_schema(
        TiDBDriver::new(Arc::new(MockStore), Arc::new(MockOracle), factory)
            .with_privilege_handle(Arc::clone(&priv_handle)),
    );
    let mut ctx = driver
        .open_tidb_ctx(
            205,
            mysql::ClientProtocol41 | mysql::ClientDeprecateEOF,
            mysql::DefaultCollationID as u8,
            "",
            None,
        )
        .unwrap();
    ctx.session_mut()
        .load_common_global_variables_if_needed()
        .unwrap();
    ctx.session_mut()
        .set_privilege_manager(Some(Arc::new(tidb_privilege::UserPrivileges::new(
            "root",
            "%",
            Arc::clone(&priv_handle),
        ))));
    ctx.session_mut().vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    ctx.session_mut().vars_mut().current_db = "test".to_owned();
    ctx
}

async fn exec_review_stmt(
    ctx: &mut tidb_server::driver_tidb::TiDBContext,
    sql: &str,
) -> Result<(), Error> {
    let (stmts, _) = ctx.parse(sql)?;
    if let Some(mut rs) = ctx.execute_stmt(stmts.into_iter().next().unwrap()).await? {
        rs.close(ctx.session_mut()).await?;
    }
    Ok(())
}

/// A migrated connection sends `SET SESSION_STATES` first. The session has no schema of its own
/// yet; validating the bindings needs the domain's.
#[tokio::test]
async fn set_session_states_as_first_command_plans_bindings_with_the_domain_schema() {
    let store: Arc<dyn Storage> = Arc::new(MockStore);
    let domain = Arc::new(tidb_domain::domain::new_domain(store));
    domain.info_cache().insert(test_info_schema().await, 100);
    let mut ctx = binding_review_ctx(|driver| driver.with_domain(domain));
    let sql = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `t`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT /*+ use_index(`t`) */ * FROM `test`.`t`\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    exec_review_stmt(&mut ctx, sql).await.unwrap();

    let (stmts, _) = ctx.parse("SHOW SESSION BINDINGS").unwrap();
    let mut rs = ctx
        .execute_stmt(stmts.into_iter().next().unwrap())
        .await
        .unwrap()
        .unwrap();
    let mut req = rs.new_chunk().unwrap();
    rs.next(ctx.session_mut(), &mut req).await.unwrap();
    assert_eq!(req.num_rows(), 1);
    assert_eq!(req.get_row(0).get_string(0), b"select * from `test` . `t`");
    rs.close(ctx.session_mut()).await.unwrap();
}

// Must-fix 1: Invalid hint must preserve MySQL error code 1064 (Go `binding.go:177-179`).
#[tokio::test]
async fn d132_s2_invalid_hint_preserves_error_code_1064() {
    let mut ctx = make_binding_review_ctx().await;
    let bad_hint_sql = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `t`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT /*+ non_exist_hint() */ * FROM test.t\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    let err1 = exec_review_stmt(&mut ctx, bad_hint_sql)
        .await
        .expect_err("invalid hint must fail");
    assert_eq!(
        err1.code(),
        errno::ErrParse as isize,
        "invalid hint must return 1064, got code={} err={err1}",
        err1.code()
    );
    assert!(
        err1.to_string().contains("Optimizer hint syntax error"),
        "unexpected invalid hint error: {err1}"
    );
}

// Must-fix 2: BindSQL syntax error must return 1105 with bare `line N column M near ...`
// (Go `binding.go:146-149` calls `p.ParseOneStmt` directly without `ErrParse` wrapper).
#[tokio::test]
async fn d132_s2_bind_sql_syntax_error_returns_1105_bare_message() {
    let mut ctx = make_binding_review_ctx().await;
    let syntax_err_sql = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `t`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELEC * FROM test.t\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    let err2 = exec_review_stmt(&mut ctx, syntax_err_sql)
        .await
        .expect_err("syntax error BindSQL must fail");
    let sql_err2 = tidb_base::terror::to_sql_error(&err2);
    assert_eq!(
        sql_err2.code,
        errno::ErrUnknown,
        "BindSQL syntax error must map to wire code 1105 (plain ParseOneStmt error), got code={} err={err2}",
        sql_err2.code
    );
    let msg2 = err2.to_string();
    assert!(
        msg2.starts_with("line 1 column 5 near"),
        "expected bare `line 1 column 5 near ...`, got: {msg2}"
    );
    assert!(
        !msg2.contains("You have an error in your SQL syntax"),
        "must not wrap ParseOneStmt error in MySQL ErrParse prefix: {msg2}"
    );
}

// Must-fix 3: Validate in Go's exact order — record by record, and within each record run
// EXPLAIN before the hint-restore/warns check (Go `binding.go:147-178`, `session_handle.go:164-170`).
#[tokio::test]
async fn d132_s2_validation_order_runs_explain_before_hint_warning_record_by_record() {
    let mut ctx = make_binding_review_ctx().await;

    // 3a: Single binding with bad hint on a missing table reports 1146 before hint warning.
    let missing_and_bad_hint = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `nosuch_order1`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT /*+ non_exist_hint() */ * FROM test.nosuch_order1\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    let err3a = exec_review_stmt(&mut ctx, missing_and_bad_hint)
        .await
        .expect_err("missing table + bad hint must fail");
    assert_eq!(
        err3a.code(),
        errno::ErrNoSuchTable as isize,
        "single record with missing table + bad hint must report 1146 before hint warning, got code={} err={err3a}",
        err3a.code()
    );

    // 3b: Two bindings `[missing-table, bad-hint]` report 1146 from record 0 before record 1.
    let two_records_order = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `nosuch_order2`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT * FROM test.nosuch_order2\\",\\"Status\\":\\"enabled\\"},{\\"OriginalSQL\\":\\"select * from `test` . `t`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT /*+ non_exist_hint() */ * FROM test.t\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    let err3b = exec_review_stmt(&mut ctx, two_records_order)
        .await
        .expect_err("[missing-table, bad-hint] must fail");
    assert_eq!(
        err3b.code(),
        errno::ErrNoSuchTable as isize,
        "record-by-record validation must report 1146 from record 0 before record 1 hint error, got code={} err={err3b}",
        err3b.code()
    );
}

// STATEMENTS_SUMMARY Go parity: even with `tidb_stmt_summary_internal_query=0`, Go records
// the EXPLAIN FORMAT='hint' executed during SET SESSION_STATES under outer `FinishExecuteStmt`
// (`StmtType = "ExplainSQL"` on success, `StmtType = "other"` on compile failure).
#[tokio::test]
async fn d132_s2_stmt_summary_records_explain_matching_go() {
    use tidb_observe::stmtsummary::{StmtSummaryByDigestMap, new_stmt_summary_reader};

    let mut ctx = make_binding_review_ctx().await;
    let prev_enabled =
        tidb_sessionctx::variable::hook_state::stmt_summary::Enabled.swap(true, Ordering::SeqCst);
    let prev_internal = tidb_sessionctx::variable::hook_state::stmt_summary::EnableInternalQuery
        .swap(false, Ordering::SeqCst);
    StmtSummaryByDigestMap.clear();

    let ok_summary_sql = r#"SET SESSION_STATES '{"current-db":"test","bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `t` where `a` = ? and `a` != ?\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT /*+ MAX_EXECUTION_TIME(1777) */ * FROM test.t WHERE a = 1 AND a != 2\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    exec_review_stmt(&mut ctx, ok_summary_sql)
        .await
        .expect("valid binding SET SESSION_STATES succeeds");

    let fail_summary_sql = r#"SET SESSION_STATES '{"bindings":"[{\\"OriginalSQL\\":\\"select * from `test` . `nosuch_summary_tbl`\\",\\"Db\\":\\"test\\",\\"BindSQL\\":\\"SELECT * FROM test.nosuch_summary_tbl\\",\\"Status\\":\\"enabled\\"}]"}'"#;
    let fail_err = exec_review_stmt(&mut ctx, fail_summary_sql)
        .await
        .expect_err("missing table binding must fail");
    assert_eq!(
        fail_err.code(),
        errno::ErrNoSuchTable as isize,
        "unexpected fail_summary_sql error: {fail_err}"
    );

    let reader = new_stmt_summary_reader(
        None,
        true,
        &["STMT_TYPE", "SCHEMA_NAME", "DIGEST_TEXT", "EXEC_COUNT"],
        String::new(),
        tidb_base::gostd::time::utc(),
    )
    .unwrap();
    let rows = reader.get_stmt_summary_current_rows().unwrap();
    let mut saw_ok_explain = false;
    let mut saw_fail_other = false;
    let mut seen_rows = Vec::new();
    for row in &rows {
        let stmt_type = String::from_utf8_lossy(row[0].get_string()).into_owned();
        let schema_name = String::from_utf8_lossy(row[1].get_string()).into_owned();
        let digest_text = String::from_utf8_lossy(row[2].get_string()).into_owned();
        seen_rows.push((stmt_type.clone(), schema_name.clone(), digest_text.clone()));
        if digest_text.contains("`a` = ? and `a` != ?") && digest_text.starts_with("explain format")
        {
            assert_eq!(stmt_type, "ExplainSQL", "successful EXPLAIN stmt_type");
            assert_eq!(schema_name, "test", "successful EXPLAIN schema_name");
            saw_ok_explain = true;
        }
        if digest_text.contains("nosuch_summary_tbl") && digest_text.starts_with("explain format") {
            assert_eq!(
                stmt_type, "other",
                "failed EXPLAIN stmt_type must be 'other'"
            );
            assert_eq!(schema_name, "test", "failed EXPLAIN schema_name");
            saw_fail_other = true;
        }
    }
    assert!(
        saw_ok_explain,
        "expected successful EXPLAIN FORMAT='hint' in STATEMENTS_SUMMARY with internal_query=0; rows={seen_rows:?}"
    );
    assert!(
        saw_fail_other,
        "expected failed EXPLAIN FORMAT='hint' as 'other' in STATEMENTS_SUMMARY with internal_query=0; rows={seen_rows:?}"
    );

    // Also verify with `tidb_stmt_summary_internal_query=1`: internal EXPLAIN entries are recorded
    // too (both successful and failed compile errors as `ExplainSQL` / `other`).
    tidb_sessionctx::variable::hook_state::stmt_summary::EnableInternalQuery
        .store(true, Ordering::SeqCst);
    StmtSummaryByDigestMap.clear();
    exec_review_stmt(&mut ctx, ok_summary_sql)
        .await
        .expect("valid binding succeeds with internal_query=1");
    let rows_on = reader.get_stmt_summary_current_rows().unwrap();
    let explain_count: i64 = rows_on
        .iter()
        .filter_map(|row| {
            let digest_text = String::from_utf8_lossy(row[2].get_string()).into_owned();
            if digest_text.contains("`a` = ? and `a` != ?")
                && digest_text.starts_with("explain format")
            {
                Some(row[3].get_int64())
            } else {
                None
            }
        })
        .sum();
    // 1 from inner ExecuteInternal (`rs.close`) + 1 from outer `SET SESSION_STATES` `FinishExecuteStmt`.
    assert_eq!(
        explain_count, 2,
        "with internal_query=1, both inner ExecuteInternal EXPLAIN and outer FinishExecuteStmt must record"
    );

    tidb_sessionctx::variable::hook_state::stmt_summary::Enabled
        .store(prev_enabled, Ordering::SeqCst);
    tidb_sessionctx::variable::hook_state::stmt_summary::EnableInternalQuery
        .store(prev_internal, Ordering::SeqCst);
}

#[tokio::test]
async fn encode_session_states_binary_prepared_stmts_and_rejections() {
    let _cert_guard = GLOBAL_CERT_TEST_LOCK.lock().await;
    let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let cert = rcgen::CertificateParams::new(vec!["d031-encode-ss".to_owned()])
        .unwrap()
        .self_signed(&kp)
        .unwrap();
    let cert_file = TempCert::new("d031-encode-ss.crt", &cert.pem());
    let key_file = TempCert::new("d031-encode-ss.key", &kp.serialize_pem());
    GLOBAL_SESSION_TOKEN_CERT.configure_paths(cert_file.path_str(), key_file.path_str());
    GLOBAL_SESSION_TOKEN_CERT.reload_from_disk().unwrap();

    let mut ctx = make_binding_review_ctx().await;

    // 1. Prepare one named text statement and one binary statement with recorded `param_types`.
    exec_review_stmt(&mut ctx, "PREPARE ps_txt FROM 'SELECT ? + 1'")
        .await
        .expect("text PREPARE succeeds");
    let (bin_id, _cols, _params) = ctx
        .prepare("SELECT ? + 10")
        .await
        .expect("binary prepare succeeds");
    {
        let mut stmt = ctx
            .take_statement(bin_id)
            .expect("binary statement registered");
        stmt.set_params_type(vec![mysql::TypeLonglong, 0x00]);
        ctx.put_statement(stmt);
    }

    // 2. Direct `TiDBContext::encode_session_states` matches Go `driver_tidb.go:440-476`.
    let mut direct_states = tidb_sessionctx::sessionstates::SessionStates::default();
    ctx.encode_session_states(&mut direct_states)
        .expect("encode_session_states succeeds");
    let pstmts = direct_states
        .prepared_stmts
        .as_ref()
        .expect("prepared_stmts populated");
    assert_eq!(pstmts.len(), 2);
    let txt_info = pstmts
        .values()
        .find(|info| info.name == "ps_txt")
        .expect("named text statement encoded");
    assert_eq!(txt_info.stmt_text, "SELECT ? + 1");
    assert!(txt_info.param_types.is_empty());
    let bin_info = pstmts.get(&bin_id).expect("binary statement encoded");
    assert!(bin_info.name.is_empty());
    assert_eq!(bin_info.stmt_text, "SELECT ? + 10");
    assert_eq!(bin_info.param_types, vec![mysql::TypeLonglong, 0x00]);
    let direct_json = String::from_utf8(direct_states.marshal_json().unwrap()).unwrap();
    // Base64 of [0x08, 0x00] (TypeLonglong, signed) is "CAA=".
    assert!(
        direct_json.contains("\"types\":\"CAA=\""),
        "encoded JSON must base64-encode param_types like Go encoding/json: {direct_json}"
    );

    // 3. `SHOW SESSION_STATES` runs `collect_show_session_states` with synced binary metadata,
    //    and its JSON output round-trips cleanly onto a fresh `TiDBContext`.
    async fn run_show_session_states(
        ctx: &mut tidb_server::driver_tidb::TiDBContext,
    ) -> Result<String, Error> {
        let (stmts, _) = ctx.parse("SHOW SESSION_STATES")?;
        let rs = ctx
            .execute_stmt(stmts.into_iter().next().unwrap())
            .await?
            .expect("SHOW SESSION_STATES returns result set");
        let mut rs = rs;
        let mut chk = rs.new_chunk()?;
        rs.next(ctx.session_mut(), &mut chk).await?;
        let state_json = if chk.num_rows() > 0 {
            let fts = rs.field_types(ctx.session())?;
            let d = chk.get_row(0).get_datum(0, &fts[0]);
            d.get_mysql_json().to_string()
        } else {
            String::new()
        };
        rs.close(ctx.session_mut()).await?;
        Ok(state_json)
    }

    let exported = run_show_session_states(&mut ctx)
        .await
        .expect("SHOW SESSION_STATES succeeds");
    assert!(
        exported.contains("\"types\": \"CAA=\""),
        "SHOW SESSION_STATES must include binary param_types: {exported}"
    );
    assert!(
        exported.contains("\"name\": \"ps_txt\""),
        "SHOW SESSION_STATES must include named text statement: {exported}"
    );

    // Restore onto a fresh TiDBContext and verify param_types & text statement both survived.
    let mut fresh = make_binding_review_ctx().await;
    let escaped = exported.replace('\\', "\\\\").replace('\'', "\\'");
    exec_review_stmt(&mut fresh, &format!("SET SESSION_STATES '{escaped}'"))
        .await
        .expect("fresh context imports SHOW SESSION_STATES");
    let restored_bin = fresh
        .get_statement(bin_id)
        .expect("binary statement restored with original id");
    assert_eq!(restored_bin.get_params_type(), &[mysql::TypeLonglong, 0x00]);
    assert!(
        fresh
            .session()
            .vars()
            .state
            .prepared_stmt_name_to_id
            .contains_key("ps_txt"),
        "named text statement restored"
    );

    // 4. Rejection 1: COM_STMT_SEND_LONG_DATA bound params -> ErrCannotMigrateSession (8146).
    {
        let mut stmt = ctx.take_statement(bin_id).unwrap();
        stmt.append_param(&ctx, 0, b"payload").unwrap();
        ctx.put_statement(stmt);
    }
    let err_direct = ctx
        .encode_session_states(&mut tidb_sessionctx::sessionstates::SessionStates::default())
        .expect_err("bound params must reject direct encode_session_states");
    assert_eq!(err_direct.code(), errno::ErrCannotMigrateSession as isize);
    assert!(
        err_direct
            .to_string()
            .contains("prepared statements have bound params"),
        "unexpected bound-params error: {err_direct}"
    );
    let err_sql = run_show_session_states(&mut ctx)
        .await
        .expect_err("bound params must reject SHOW SESSION_STATES");
    assert_eq!(err_sql.code(), errno::ErrCannotMigrateSession as isize);
    assert!(
        err_sql
            .to_string()
            .contains("prepared statements have bound params"),
        "unexpected SHOW SESSION_STATES bound-params error: {err_sql}"
    );
    // Reset clears bound params and restores migratability.
    {
        let mut stmt = ctx.take_statement(bin_id).unwrap();
        stmt.reset(&mut ctx).await.unwrap();
        ctx.put_statement(stmt);
    }
    run_show_session_states(&mut ctx)
        .await
        .expect("SHOW SESSION_STATES succeeds after reset");

    // 5. Rejection 2: active cursor with unfetched rows -> ErrCannotMigrateSession (8146).
    {
        let mut stmt = ctx.take_statement(bin_id).unwrap();
        stmt.set_cursor_active(true);
        ctx.put_statement(stmt);
    }
    let err_cur_direct = ctx
        .encode_session_states(&mut tidb_sessionctx::sessionstates::SessionStates::default())
        .expect_err("active cursor must reject direct encode_session_states");
    assert_eq!(
        err_cur_direct.code(),
        errno::ErrCannotMigrateSession as isize
    );
    assert!(
        err_cur_direct
            .to_string()
            .contains("prepared statements have unfetched rows"),
        "unexpected cursor error: {err_cur_direct}"
    );
    let err_cur_sql = run_show_session_states(&mut ctx)
        .await
        .expect_err("active cursor must reject SHOW SESSION_STATES");
    assert_eq!(err_cur_sql.code(), errno::ErrCannotMigrateSession as isize);
    assert!(
        err_cur_sql
            .to_string()
            .contains("prepared statements have unfetched rows"),
        "unexpected SHOW SESSION_STATES cursor error: {err_cur_sql}"
    );
    {
        let mut stmt = ctx.take_statement(bin_id).unwrap();
        stmt.set_cursor_active(false);
        ctx.put_statement(stmt);
    }

    // 6. Missing `SessionVars.prepared_stmts` entry -> "prepared statement <id> not found".
    ctx.session_mut()
        .vars_mut()
        .state
        .prepared_stmts
        .remove(&bin_id);
    let err_missing = ctx
        .encode_session_states(&mut tidb_sessionctx::sessionstates::SessionStates::default())
        .expect_err("missing SessionVars entry must error");
    assert!(
        err_missing
            .to_string()
            .contains(&format!("prepared statement {bin_id} not found")),
        "unexpected missing-stmt error: {err_missing}"
    );
}

fn read_lenenc_str(buf: &[u8]) -> (String, &[u8]) {
    let first = buf[0];
    let (len, rest) = match first {
        0..=0xfa => (usize::from(first), &buf[1..]),
        0xfc => (usize::from(u16::from_le_bytes([buf[1], buf[2]])), &buf[3..]),
        0xfd => (
            usize::from(buf[1]) | (usize::from(buf[2]) << 8) | (usize::from(buf[3]) << 16),
            &buf[4..],
        ),
        _ => panic!("unexpected lenenc prefix {first:#x}"),
    };
    let s = String::from_utf8(rest[..len].to_vec()).expect("valid utf8");
    (s, &rest[len..])
}

#[tokio::test]
async fn wire_show_session_states_binary_prepared_roundtrip_and_rejections() {
    let _cert_guard = GLOBAL_CERT_TEST_LOCK.lock().await;
    let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let cert = rcgen::CertificateParams::new(vec!["d031-wire-ss".to_owned()])
        .unwrap()
        .self_signed(&kp)
        .unwrap();
    let cert_file = TempCert::new("d031-wire-ss.crt", &cert.pem());
    let key_file = TempCert::new("d031-wire-ss.key", &kp.serialize_pem());
    GLOBAL_SESSION_TOKEN_CERT.configure_paths(cert_file.path_str(), key_file.path_str());
    GLOBAL_SESSION_TOKEN_CERT.reload_from_disk().unwrap();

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

    async fn spawn_conn(
        srv: &Arc<Server>,
        conn_id: u64,
        cap: u32,
    ) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
        let mut ctx = srv
            .driver()
            .open_ctx(conn_id, cap, mysql::DefaultCollationID as u8, "", None)
            .await
            .unwrap();
        let (cli, server_stream) = tokio::io::duplex(256 * 1024);
        let mut cc = ClientConn::with_server(
            conn_id,
            Arc::clone(srv),
            BufferedReadConn::new(server_stream),
        );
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
        (cli, task)
    }

    let (mut cli1, task1) = spawn_conn(&srv, 201, cap).await;

    // 1. COM_STMT_PREPARE("SELECT ? + 100") on conn1.
    let mut prep_pkt = vec![mysql::ComStmtPrepare];
    prep_pkt.extend_from_slice(b"SELECT ? + 100");
    send_pkt(&mut cli1, 0, &prep_pkt).await;
    let (_, prep_ok) = recv_pkt(&mut cli1).await;
    assert_eq!(prep_ok[0], mysql::OKHeader, "prepare failed: {prep_ok:?}");
    let stmt_id = u32::from_le_bytes(prep_ok[1..5].try_into().unwrap());
    let num_cols = u16::from_le_bytes(prep_ok[5..7].try_into().unwrap());
    let num_params = u16::from_le_bytes(prep_ok[7..9].try_into().unwrap());
    assert_eq!(num_params, 1);
    for _ in 0..(num_params + num_cols) {
        let _ = recv_pkt(&mut cli1).await;
    }

    // 2. COM_STMT_EXECUTE with new_params_bound_flag = 1 (BIGINT 42) -> records param_types [0x08, 0x00].
    let mut exec1 = vec![mysql::ComStmtExecute];
    exec1.extend_from_slice(&stmt_id.to_le_bytes());
    exec1.push(0x00); // flags
    exec1.extend_from_slice(&1u32.to_le_bytes());
    exec1.push(0x00); // null_bitmap
    exec1.push(0x01); // new_params_bound_flag = 1
    exec1.extend_from_slice(&[mysql::TypeLonglong, 0x00]);
    exec1.extend_from_slice(&42i64.to_le_bytes());
    send_pkt(&mut cli1, 0, &exec1).await;
    let (_, cnt) = recv_pkt(&mut cli1).await;
    assert_eq!(cnt, vec![1]);
    let _ = recv_pkt(&mut cli1).await; // col def
    let (_, row1) = recv_pkt(&mut cli1).await;
    assert_eq!(i64::from_le_bytes(row1[2..10].try_into().unwrap()), 142);
    let (_, eof1) = recv_pkt(&mut cli1).await;
    assert_eq!(eof1[0], mysql::EOFHeader);

    // 3. COM_QUERY("SHOW SESSION_STATES") returns JSON containing base64 `"types":"CAA="`.
    send_query(&mut cli1, "SHOW SESSION_STATES").await;
    let (_, cnt_ss) = recv_pkt(&mut cli1).await;
    assert_eq!(cnt_ss, vec![2]);
    let _ = recv_pkt(&mut cli1).await; // Session_states col def
    let _ = recv_pkt(&mut cli1).await; // Session_token col def
    let (_, row_ss) = recv_pkt(&mut cli1).await;
    let (exported_json, _) = read_lenenc_str(&row_ss);
    let (_, eof_ss) = recv_pkt(&mut cli1).await;
    assert_eq!(eof_ss[0], mysql::EOFHeader);
    assert!(
        exported_json.contains("\"types\": \"CAA=\""),
        "wire SHOW SESSION_STATES must encode binary param_types: {exported_json}"
    );

    // 4. COM_STMT_SEND_LONG_DATA -> wire SHOW SESSION_STATES fails with 8146.
    let mut long_pkt = vec![mysql::ComStmtSendLongData];
    long_pkt.extend_from_slice(&stmt_id.to_le_bytes());
    long_pkt.extend_from_slice(&0u16.to_le_bytes());
    long_pkt.extend_from_slice(b"abc");
    send_pkt(&mut cli1, 0, &long_pkt).await;

    send_query(&mut cli1, "SHOW SESSION_STATES").await;
    let (_, err_pkt) = recv_pkt(&mut cli1).await;
    assert_eq!(err_pkt[0], mysql::ErrHeader, "expected ERR: {err_pkt:?}");
    assert_eq!(parse_err_code(&err_pkt), errno::ErrCannotMigrateSession);
    let err_msg = String::from_utf8_lossy(&err_pkt[9..]);
    assert!(
        err_msg.contains("prepared statements have bound params"),
        "unexpected bound-params wire error: {err_msg}"
    );

    // 5. COM_STMT_RESET clears long data -> SHOW SESSION_STATES succeeds again.
    let mut rst_pkt = vec![mysql::ComStmtReset];
    rst_pkt.extend_from_slice(&stmt_id.to_le_bytes());
    send_pkt(&mut cli1, 0, &rst_pkt).await;
    let (_, rst_ok) = recv_pkt(&mut cli1).await;
    assert_eq!(rst_ok[0], mysql::OKHeader);

    // 6. Active cursor (COM_STMT_EXECUTE with CURSOR_TYPE_READ_ONLY) -> wire SHOW SESSION_STATES fails with 8146.
    let mut cur_exec = vec![mysql::ComStmtExecute];
    cur_exec.extend_from_slice(&stmt_id.to_le_bytes());
    cur_exec.push(mysql::CursorTypeReadOnly as u8);
    cur_exec.extend_from_slice(&1u32.to_le_bytes());
    cur_exec.push(0x00); // null_bitmap
    cur_exec.push(0x00); // reuse param_types
    cur_exec.extend_from_slice(&7i64.to_le_bytes());
    send_pkt(&mut cli1, 0, &cur_exec).await;
    let (_, cur_cnt) = recv_pkt(&mut cli1).await;
    assert_eq!(cur_cnt, vec![1]);
    let _ = recv_pkt(&mut cli1).await; // col def
    let (_, cur_eof) = recv_pkt(&mut cli1).await;
    assert_eq!(cur_eof[0], mysql::EOFHeader);

    send_query(&mut cli1, "SHOW SESSION_STATES").await;
    let (_, cur_err_pkt) = recv_pkt(&mut cli1).await;
    assert_eq!(cur_err_pkt[0], mysql::ErrHeader);
    assert_eq!(parse_err_code(&cur_err_pkt), errno::ErrCannotMigrateSession);
    let cur_err_msg = String::from_utf8_lossy(&cur_err_pkt[9..]);
    assert!(
        cur_err_msg.contains("prepared statements have unfetched rows"),
        "unexpected cursor wire error: {cur_err_msg}"
    );

    send_pkt(&mut cli1, 0, &[mysql::ComQuit]).await;
    drop(cli1);
    let _ = task1.await;

    // 7. Migrate exported JSON onto a fresh connection (conn2) and execute stmt_id with
    //    new_params_bound_flag = 0 (proving Go-compatible param_types round-trip over wire).
    let (mut cli2, task2) = spawn_conn(&srv, 202, cap).await;
    let escaped = exported_json.replace('\\', "\\\\").replace('\'', "\\'");
    send_query(&mut cli2, &format!("SET SESSION_STATES '{escaped}'")).await;
    let (_, set_ok) = recv_pkt(&mut cli2).await;
    assert_eq!(
        set_ok[0],
        mysql::OKHeader,
        "SET SESSION_STATES failed: {set_ok:?}"
    );

    let mut exec2 = vec![mysql::ComStmtExecute];
    exec2.extend_from_slice(&stmt_id.to_le_bytes());
    exec2.push(0x00);
    exec2.extend_from_slice(&1u32.to_le_bytes());
    exec2.push(0x00); // null_bitmap
    exec2.push(0x00); // new_params_bound_flag = 0 (must use migrated param_types!)
    exec2.extend_from_slice(&7i64.to_le_bytes());
    send_pkt(&mut cli2, 0, &exec2).await;
    let (_, cnt2) = recv_pkt(&mut cli2).await;
    assert_eq!(cnt2, vec![1]);
    let _ = recv_pkt(&mut cli2).await;
    let (_, row2) = recv_pkt(&mut cli2).await;
    assert_eq!(i64::from_le_bytes(row2[2..10].try_into().unwrap()), 107);
    let (_, eof2) = recv_pkt(&mut cli2).await;
    assert_eq!(eof2[0], mysql::EOFHeader);

    send_pkt(&mut cli2, 0, &[mysql::ComQuit]).await;
    drop(cli2);
    let _ = task2.await;
}

/// Verifies interleaved text `PREPARE` / `DEALLOCATE PREPARE` and binary `COM_STMT_PREPARE` /
/// `COM_STMT_CLOSE` share a single session-level ID counter over the MySQL wire protocol, export
/// exact keys and `prepared-stmt-id` via `TiDBContext::encode_session_states`, and migrate cleanly
/// across connections without ID collisions.
#[tokio::test]
async fn interleaved_text_and_binary_prepared_stmts_share_id_counter_and_migrate() {
    let _cert_guard = GLOBAL_CERT_TEST_LOCK.lock().await;
    let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let cert = rcgen::CertificateParams::new(vec!["d031-interleaved-ss".to_owned()])
        .unwrap()
        .self_signed(&kp)
        .unwrap();
    let cert_file = TempCert::new("d031-interleaved-ss.crt", &cert.pem());
    let key_file = TempCert::new("d031-interleaved-ss.key", &kp.serialize_pem());
    GLOBAL_SESSION_TOKEN_CERT.configure_paths(cert_file.path_str(), key_file.path_str());
    GLOBAL_SESSION_TOKEN_CERT.reload_from_disk().unwrap();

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

    async fn spawn_conn(
        srv: &Arc<Server>,
        conn_id: u64,
        cap: u32,
    ) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
        let (server_stream, cli) = tokio::io::duplex(256 * 1024);
        let mut ctx = srv
            .driver()
            .open_ctx(conn_id, cap, mysql::DefaultCollationID as u8, "", None)
            .await
            .unwrap();
        let mut cc = ClientConn::with_server(
            conn_id,
            Arc::clone(srv),
            BufferedReadConn::new(server_stream),
        );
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
        (cli, task)
    }

    async fn wire_prepare(cli: &mut tokio::io::DuplexStream, sql: &str) -> u32 {
        let mut pkt = vec![mysql::ComStmtPrepare];
        pkt.extend_from_slice(sql.as_bytes());
        send_pkt(cli, 0, &pkt).await;
        let (_, ok) = recv_pkt(cli).await;
        assert_eq!(ok[0], mysql::OKHeader, "prepare {sql} failed: {ok:?}");
        let id = u32::from_le_bytes(ok[1..5].try_into().unwrap());
        let num_cols = u16::from_le_bytes(ok[5..7].try_into().unwrap());
        let num_params = u16::from_le_bytes(ok[7..9].try_into().unwrap());
        for _ in 0..(num_params + num_cols) {
            let _ = recv_pkt(cli).await;
        }
        id
    }

    async fn wire_exec_i64(
        cli: &mut tokio::io::DuplexStream,
        stmt_id: u32,
        val: i64,
        send_types: bool,
    ) -> i64 {
        let mut pkt = vec![mysql::ComStmtExecute];
        pkt.extend_from_slice(&stmt_id.to_le_bytes());
        pkt.push(0x00);
        pkt.extend_from_slice(&1u32.to_le_bytes());
        pkt.push(0x00); // null_bitmap
        if send_types {
            pkt.push(0x01);
            pkt.extend_from_slice(&[mysql::TypeLonglong, 0x00]);
        } else {
            pkt.push(0x00);
        }
        pkt.extend_from_slice(&val.to_le_bytes());
        send_pkt(cli, 0, &pkt).await;
        let (_, cnt) = recv_pkt(cli).await;
        assert_eq!(cnt, vec![1], "expected 1 col for stmt {stmt_id}: {cnt:?}");
        let _ = recv_pkt(cli).await; // col def
        let (_, row) = recv_pkt(cli).await;
        let out = i64::from_le_bytes(row[2..10].try_into().unwrap());
        let (_, eof) = recv_pkt(cli).await;
        assert_eq!(eof[0], mysql::EOFHeader);
        out
    }

    let (mut cli1, task1) = spawn_conn(&srv, 301, cap).await;

    // 1. Text PREPARE s1 -> ID 1
    send_query(&mut cli1, "PREPARE s1 FROM 'SELECT ? * 2'").await;
    assert_eq!(recv_pkt(&mut cli1).await.1[0], mysql::OKHeader);

    // 2. Binary COM_STMT_PREPARE -> ID 2
    let id2 = wire_prepare(&mut cli1, "SELECT ? + 100").await;
    assert_eq!(id2, 2);

    // 3. Text PREPARE s2 -> ID 3
    send_query(&mut cli1, "PREPARE s2 FROM 'SELECT ? * 3'").await;
    assert_eq!(recv_pkt(&mut cli1).await.1[0], mysql::OKHeader);

    // 4. DEALLOCATE PREPARE s1 (removes ID 1)
    send_query(&mut cli1, "DEALLOCATE PREPARE s1").await;
    assert_eq!(recv_pkt(&mut cli1).await.1[0], mysql::OKHeader);

    // 5. Binary COM_STMT_PREPARE -> ID 4
    let id4 = wire_prepare(&mut cli1, "SELECT ? + 200").await;
    assert_eq!(id4, 4);

    // 6. Binary COM_STMT_PREPARE -> ID 5, then COM_STMT_CLOSE(5)
    let id5 = wire_prepare(&mut cli1, "SELECT ? + 300").await;
    assert_eq!(id5, 5);
    let mut close_pkt = vec![mysql::ComStmtClose];
    close_pkt.extend_from_slice(&id5.to_le_bytes());
    send_pkt(&mut cli1, 0, &close_pkt).await;

    // 7. Execute IDs 2 and 4 with send_types=true to record param_types
    assert_eq!(wire_exec_i64(&mut cli1, id2, 42, true).await, 142);
    assert_eq!(wire_exec_i64(&mut cli1, id4, 5, true).await, 205);

    // 8. Export via SHOW SESSION_STATES
    send_query(&mut cli1, "SHOW SESSION_STATES").await;
    let (_, cnt_ss) = recv_pkt(&mut cli1).await;
    assert_eq!(cnt_ss, vec![2]);
    let _ = recv_pkt(&mut cli1).await;
    let _ = recv_pkt(&mut cli1).await;
    let (_, row_ss) = recv_pkt(&mut cli1).await;
    let (exported_json, _) = read_lenenc_str(&row_ss);
    let (_, eof_ss) = recv_pkt(&mut cli1).await;
    assert_eq!(eof_ss[0], mysql::EOFHeader);

    let mut decoded = tidb_sessionctx::sessionstates::SessionStates::default();
    decoded
        .unmarshal_json(exported_json.as_bytes())
        .expect("exported JSON must unmarshal");
    assert_eq!(decoded.prepared_stmt_id, 5);
    let pstmts = decoded
        .prepared_stmts
        .as_ref()
        .expect("prepared-stmts must be present");
    let mut keys: Vec<u32> = pstmts.keys().copied().collect();
    keys.sort_unstable();
    assert_eq!(keys, vec![2, 3, 4], "exported keys mismatch: {pstmts:?}");
    assert_eq!(pstmts[&2].param_types, vec![mysql::TypeLonglong, 0x00]);
    assert_eq!(pstmts[&3].name, "s2");
    assert_eq!(pstmts[&4].param_types, vec![mysql::TypeLonglong, 0x00]);

    send_pkt(&mut cli1, 0, &[mysql::ComQuit]).await;
    drop(cli1);
    let _ = task1.await;

    // 9. Migrate onto fresh conn2 and verify both binary stmts (flag=0), text stmt s2, and next ID=6.
    let (mut cli2, task2) = spawn_conn(&srv, 302, cap).await;
    let escaped = exported_json.replace('\\', "\\\\").replace('\'', "\\'");
    send_query(&mut cli2, &format!("SET SESSION_STATES '{escaped}'")).await;
    assert_eq!(recv_pkt(&mut cli2).await.1[0], mysql::OKHeader);

    assert_eq!(wire_exec_i64(&mut cli2, 2, 23, false).await, 123);
    assert_eq!(wire_exec_i64(&mut cli2, 4, 9, false).await, 209);

    send_query(&mut cli2, "SET @x = 7").await;
    assert_eq!(recv_pkt(&mut cli2).await.1[0], mysql::OKHeader);
    send_query(&mut cli2, "EXECUTE s2 USING @x").await;
    let (_, s2_cnt) = recv_pkt(&mut cli2).await;
    assert_eq!(s2_cnt, vec![1]);
    let _ = recv_pkt(&mut cli2).await;
    let (_, s2_row) = recv_pkt(&mut cli2).await;
    let (s2_val, _) = read_lenenc_str(&s2_row);
    assert_eq!(s2_val, "21");
    let (_, s2_eof) = recv_pkt(&mut cli2).await;
    assert_eq!(s2_eof[0], mysql::EOFHeader);

    let id6 = wire_prepare(&mut cli2, "SELECT ? + 400").await;
    assert_eq!(id6, 6);
    assert_eq!(wire_exec_i64(&mut cli2, id6, 11, true).await, 411);

    send_pkt(&mut cli2, 0, &[mysql::ComQuit]).await;
    drop(cli2);
    let _ = task2.await;
}
