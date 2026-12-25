//! Isolated integration tests for Domain-registered `SHOW [GLOBAL|SESSION] STATUS` providers:
//! - DDL (`server_id`, `ddl_schema_version`) and GC (`tidb_gc_*`) providers (`#1327`)
//! - SQL binding cache (`last_plan_binding_update_time`) provider (`D13.2`)
//!
//! Runs in its own integration test binary so process-global `variable::statusvar` providers
//! registered by `tidb_domain::new_domain` never race with parallel tests in `tidb-session --lib`
//! that also construct `Domain` instances.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use parking_lot::RwLock;
use tidb_base::Error;
use tidb_kv::Context;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, ResultSubset, Retriever,
    Snapshot, Storage, Transaction, TxnOption, ValueEntry,
};
use tidb_kv::version::Version;
use tidb_session::{Dialect, Session};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};
use tidb_types::time::{from_date_checked, new_time};

static STATUS_VAR_LOCK: Mutex<()> = Mutex::new(());

struct DefaultGlobals;

impl GlobalVarAccessor for DefaultGlobals {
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

struct EmptyIter;
impl KvIterator for EmptyIter {
    fn valid(&self) -> bool {
        false
    }
    fn key(&self) -> &Key {
        unreachable!("empty iterator")
    }
    fn value(&self) -> &[u8] {
        unreachable!("empty iterator")
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

struct EmptyCoprResponse;
impl Response for EmptyCoprResponse {
    fn next<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, Option<Box<dyn ResultSubset>>> {
        Box::pin(async { Ok(None) })
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

struct NoopClient;
impl Client for NoopClient {
    fn send(
        &self,
        _: &Context,
        _: &Request,
        _: Option<OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        Box::new(EmptyCoprResponse)
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        false
    }
}

struct EmptySnap;

impl Getter for EmptySnap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}

impl BatchGetter for EmptySnap {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}

impl Retriever for EmptySnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        Box::pin(async { Ok(Box::new(EmptyIter) as Box<dyn KvIterator + 'a>) })
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        Box::pin(async { Ok(Box::new(EmptyIter) as Box<dyn KvIterator + 'a>) })
    }
}

impl Snapshot for EmptySnap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct EmptyTxn(Arc<EmptySnap>);

impl Getter for EmptyTxn {
    fn get<'a>(
        &'a self,
        ctx: &'a Context,
        k: &'a Key,
        opts: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        self.0.get(ctx, k, opts)
    }
}

impl BatchGetter for EmptyTxn {
    fn batch_get<'a>(
        &'a self,
        ctx: &'a Context,
        keys: &'a [Key],
        opts: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        self.0.batch_get(ctx, keys, opts)
    }
}

impl Retriever for EmptyTxn {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.0.iter(k, upper)
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        lower: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.0.iter_reverse(k, lower)
    }
}

impl Transaction for EmptyTxn {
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
        "txn 10".into()
    }
    fn set_option(&mut self, _: isize, _: OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        10
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::clone(&self.0) as Arc<dyn Snapshot>
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

struct MockStore;

impl Storage for MockStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Ok(Box::new(EmptyTxn(Arc::new(EmptySnap))) as Box<dyn Transaction>) })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(EmptySnap)
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(NoopClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock-show-status-providers".into()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(Version { ver: 10 }) })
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

impl Oracle for MockStore {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        Box::pin(async { Ok(10) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        Box::pin(async { Ok(10) })
    }
}

fn new_session(store: &Arc<MockStore>) -> Session {
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(store) as Arc<dyn Storage>,
        Arc::clone(store) as Arc<dyn Oracle>,
    );
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![], vec![], vec![], 1)).unwrap();
    s.set_domain_info_schema(Arc::new(block_on(b.build(1))));
    s.load_common_global_variables_if_needed().unwrap();
    s
}

fn run_status_rows(s: &mut Session, sql: &str) -> Vec<Vec<String>> {
    let opts = s.vars().parse_options(true);
    let stmt = tidb_parser::parse_bytes(sql.as_bytes(), &opts)
        .unwrap()
        .stmts
        .swap_remove(0);
    let mut rs = block_on(s.execute_stmt(stmt, sql)).unwrap().unwrap();
    let mut out = Vec::new();
    let mut chk = rs.new_chunk().unwrap();
    loop {
        block_on(rs.next(s, &mut chk)).unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for r in 0..chk.num_rows() {
            let row = chk.get_row(r);
            out.push(vec![
                String::from_utf8_lossy(row.get_string(0)).into_owned(),
                String::from_utf8_lossy(row.get_string(1)).into_owned(),
            ]);
        }
    }
    block_on(rs.close(s)).unwrap();
    out
}

#[test]
fn show_status_reports_domain_ddl_and_gc_statusvars() {
    let _guard = STATUS_VAR_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let store = Arc::new(MockStore);
    let mut s = new_session(&store);
    let dom = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn Storage>
    ));

    let mut local_info = tidb_domain::ServerInfo::new("127.0.0.1".into(), 4000, 10080);
    local_info.ddl_id = "node-ddl-uuid-1327".to_owned();
    dom.set_info_syncer(tidb_domain::InfoSyncer::new_unregistered(
        local_info, None, None, None,
    ));

    let mut is_builder =
        tidb_infoschema::new_builder(None, None, tidb_infoschema::infoschema_v2::new_data());
    block_on(is_builder.init_with_db_infos(vec![], vec![], vec![], 77)).unwrap();
    dom.info_cache()
        .insert(Arc::new(block_on(is_builder.build(u64::MAX))), 0);

    dom.set_tidb_table(Arc::new(RwLock::new(HashMap::from([
        ("tikv_gc_leader_uuid".to_owned(), "gc-uuid-1327".to_owned()),
        (
            "tikv_gc_leader_desc".to_owned(),
            "host:127.0.0.1, pid:42".to_owned(),
        ),
        (
            "tikv_gc_safe_point".to_owned(),
            "20261224-21:00:00.000 +0000".to_owned(),
        ),
    ]))));

    s.set_domain(Some(Arc::clone(&dom)));

    let sid_rows = run_status_rows(&mut s, "SHOW GLOBAL STATUS LIKE 'server_id'");
    assert_eq!(sid_rows, vec![vec!["server_id", "node-ddl-uuid-1327"]]);

    let ver_rows = run_status_rows(&mut s, "SHOW SESSION STATUS LIKE 'ddl_schema_version'");
    assert_eq!(ver_rows, vec![vec!["ddl_schema_version", "77"]]);

    let mut gc_rows = run_status_rows(&mut s, "SHOW GLOBAL STATUS LIKE 'tidb_gc_%'");
    gc_rows.sort();
    assert_eq!(
        gc_rows,
        vec![
            vec!["tidb_gc_last_run_time", ""],
            vec!["tidb_gc_leader_desc", "host:127.0.0.1, pid:42"],
            vec!["tidb_gc_leader_lease", ""],
            vec!["tidb_gc_leader_uuid", "gc-uuid-1327"],
            vec!["tidb_gc_safe_point", "20261224-21:00:00.000 +0000"],
        ],
        "all five tidb_gc_* keys must appear, with empty strings for absent mysql.tidb rows"
    );

    block_on(dom.close());
    assert!(run_status_rows(&mut s, "SHOW GLOBAL STATUS LIKE 'server_id'").is_empty());
    assert!(run_status_rows(&mut s, "SHOW GLOBAL STATUS LIKE 'tidb_gc_%'").is_empty());
}

#[test]
fn show_status_reports_domain_bind_info_last_update_time() {
    let _guard = STATUS_VAR_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let store = Arc::new(MockStore);
    let mut s = new_session(&store);
    let dom = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn Storage>
    ));
    s.set_domain(Some(Arc::clone(&dom)));

    // Before loading bindings: registered with zero timestamp.
    let before = run_status_rows(&mut s, "SHOW STATUS LIKE 'last_plan_binding_update_time'");
    assert_eq!(
        before,
        vec![vec!["last_plan_binding_update_time", "0000-00-00 00:00:00"]]
    );

    let (ct, ok) = from_date_checked(2026, 3, 2, 12, 34, 56, 0);
    assert!(ok);
    let update_ts = new_time(ct, tidb_base::mysql::TypeTimestamp, 0);
    let row = tidb_domain::BindInfoRow {
        original_sql: "select * from `test` . `t` where `a` = ?".to_owned(),
        bind_sql: "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` = 1".to_owned(),
        default_db: "test".to_owned(),
        status: "enabled".to_owned(),
        create_time: update_ts,
        update_time: update_ts,
        charset: "utf8mb4".to_owned(),
        collation: "utf8mb4_bin".to_owned(),
        source: "manual".to_owned(),
        sql_digest: String::new(),
        plan_digest: String::new(),
    };
    dom.bind_info_cache()
        .store(tidb_domain::BindInfoSnapshot::from_rows(vec![row]));
    dom.bind_info_cache().set_last_update_time(update_ts);

    let expected_ts =
        String::from_utf8_lossy(&dom.bind_info_cache().get_last_update_time().string())
            .into_owned();
    assert_eq!(expected_ts, "2026-03-02 12:34:56");
    let after = run_status_rows(&mut s, "SHOW STATUS LIKE 'last_plan_binding_update_time'");
    assert_eq!(
        after,
        vec![vec![
            "last_plan_binding_update_time".to_owned(),
            expected_ts
        ]]
    );

    block_on(dom.close());
    assert!(run_status_rows(&mut s, "SHOW STATUS LIKE 'last_plan_binding_update_time'").is_empty());
}
