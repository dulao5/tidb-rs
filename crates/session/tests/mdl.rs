//! Integration tests for D06.5 Part 2e `tidb-session` unstubbed MDL APIs:
//! - `session::init_mdl_variable` (reads snapshot `mMetaDataLock` without writing; falls back
//!   to `DefTiDBEnableMDL = true` with `"metadata lock is null"` WARN)
//! - `session::report_metadata_locks` & `remove_lock_ddl_jobs` (long-blocking 1m INFO/DEBUG
//!   logs, restricted-SQL exemption, version threshold `<` vs `>=`, and `R13` autocommit/`EXECUTE`
//!   non-registration)
//! - `SessionVars::live_mdl_slot()` synchronization across transaction start / cleanup.
//!
//! Runs in a dedicated integration binary because it installs a global `MemorySink` and mutates
//! `EnableMDL`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::config::LogConfig;
use tidb_base::mysql::{TypeLonglong, TypeVarchar};
use tidb_infoschema::structure::new_structure;
use tidb_kv::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, ResultSubset, Retriever,
    Snapshot, Storage, Transaction, TxnOption, ValueEntry, new_value_entry,
};
use tidb_kv::version::{Version, new_version};
use tidb_log::sink::MemorySink;
use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_session::session::{init_mdl_variable, report_metadata_locks};
use tidb_session::{Dialect, Session};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessionctx::variable::tidb_defs::DefTiDBEnableMDL;
use tidb_sessionctx::variable::tidb_vars::EnableMDL;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};
use tidb_types::datum::new_int_datum;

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
        unreachable!()
    }
    fn value(&self) -> &[u8] {
        unreachable!()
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

struct MemTxn {
    snap: Arc<Snap>,
    start_ts: u64,
}

impl Getter for MemTxn {
    fn get<'a>(
        &'a self,
        ctx: &'a Context,
        k: &'a Key,
        opts: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        self.snap.get(ctx, k, opts)
    }
}

impl Retriever for MemTxn {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.snap.iter(k, upper)
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.snap.iter_reverse(k, upper)
    }
}

impl BatchGetter for MemTxn {
    fn batch_get<'a>(
        &'a self,
        ctx: &'a Context,
        keys: &'a [Key],
        opts: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        self.snap.batch_get(ctx, keys, opts)
    }
}

impl Transaction for MemTxn {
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
        format!("txn {}", self.start_ts)
    }
    fn set_option(&mut self, _: isize, _: OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        self.start_ts
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::clone(&self.snap) as Arc<dyn Snapshot>
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

struct ConstOracle(u64);
impl Oracle for ConstOracle {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        let ts = self.0;
        Box::pin(async move { Ok(ts) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        let ts = self.0;
        Box::pin(async move { Ok(ts) })
    }
}

struct ReadOnlyMetaStore {
    pairs: RwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
    write_attempts: AtomicUsize,
    allow_read_only_txn: AtomicBool,
}

impl ReadOnlyMetaStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            pairs: RwLock::new(BTreeMap::new()),
            write_attempts: AtomicUsize::new(0),
            allow_read_only_txn: AtomicBool::new(false),
        })
    }

    fn metadata_lock_key() -> Vec<u8> {
        let s = new_structure(Arc::new(Snap(BTreeMap::new())), b"m");
        s.encode_string_data_key(b"metadataLock")
    }
}

struct Snap(BTreeMap<Vec<u8>, Vec<u8>>);

impl Getter for Snap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        let res = match self.0.get(&k.0) {
            Some(v) => Ok(new_value_entry(v.clone(), 0)),
            None => Err(ErrNotExist.clone()),
        };
        Box::pin(async move { res })
    }
}

impl Retriever for Snap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        Box::pin(async move { Ok(Box::new(EmptyIter) as Box<dyn KvIterator + 'a>) })
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        Box::pin(async move { Ok(Box::new(EmptyIter) as Box<dyn KvIterator + 'a>) })
    }
}

impl BatchGetter for Snap {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        let mut out = HashMap::new();
        for k in keys {
            if let Some(v) = self.0.get(&k.0) {
                out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
            }
        }
        Box::pin(async move { Ok(out) })
    }
}

impl Snapshot for Snap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

impl Storage for ReadOnlyMetaStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        if !self.allow_read_only_txn.load(Ordering::SeqCst) {
            self.write_attempts.fetch_add(1, Ordering::SeqCst);
            return Box::pin(async {
                Err(tidb_base::errors::new("read-only store forbids begin()"))
            });
        }
        let snap = Arc::new(Snap(self.pairs.read().clone()));
        Box::pin(async move {
            Ok(Box::new(MemTxn {
                snap,
                start_ts: 100 << 18,
            }) as Box<dyn Transaction>)
        })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(Snap(self.pairs.read().clone()))
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(NoopClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "ro-meta".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(new_version(100 << 18)) })
    }
    fn name(&self) -> String {
        "ro-meta".to_owned()
    }
    fn describe(&self) -> String {
        "ro-meta".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

fn sbtest_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    let col = |id: i64, name: &str, tp: u8, pk: bool| {
        let mut ft = FieldType::new(tp);
        if pk {
            ft.set_flag(tidb_base::mysql::PriKeyFlag);
        }
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };
    let t = TableInfo {
        id: 110,
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![
            col(1, "id", TypeLonglong, true),
            col(2, "k", TypeLonglong, false),
            col(3, "c", TypeVarchar, false),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    futures::executor::block_on(b.init_with_db_infos(vec![db], vec![], vec![], 5)).unwrap();
    Arc::new(futures::executor::block_on(b.build(1)))
}

#[tokio::test]
async fn init_mdl_variable_and_report_metadata_locks_end_to_end() {
    let main_sink = MemorySink::new();
    let cfg = LogConfig {
        level: "debug".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    tidb_log::init_logger_with_sinks(
        &cfg,
        "",
        Arc::clone(&main_sink) as Arc<dyn tidb_log::LogSink>,
        None,
    )
    .unwrap();

    // 1. init_mdl_variable: absent mMetaDataLock -> keeps DefTiDBEnableMDL (true), warns once, never writes.
    let store = ReadOnlyMetaStore::new();
    EnableMDL.store(false, Ordering::SeqCst);
    init_mdl_variable(store.as_ref()).await.unwrap();
    assert_eq!(EnableMDL.load(Ordering::SeqCst), DefTiDBEnableMDL);
    assert_eq!(store.write_attempts.load(Ordering::SeqCst), 0);
    let logs = String::from_utf8(main_sink.take()).unwrap();
    assert!(
        logs.contains("[WARN]") && logs.contains("[\"metadata lock is null\"]"),
        "expected metadata lock is null warn, got:\n{logs}"
    );

    // 2. init_mdl_variable: mMetaDataLock = "0" -> EnableMDL = false; "1" -> EnableMDL = true (no warn).
    store
        .pairs
        .write()
        .insert(ReadOnlyMetaStore::metadata_lock_key(), b"0".to_vec());
    init_mdl_variable(store.as_ref()).await.unwrap();
    assert!(!EnableMDL.load(Ordering::SeqCst));
    assert!(
        String::from_utf8(main_sink.take()).unwrap().is_empty(),
        "present mMetaDataLock must not emit null warning"
    );

    store
        .pairs
        .write()
        .insert(ReadOnlyMetaStore::metadata_lock_key(), b"1".to_vec());
    init_mdl_variable(store.as_ref()).await.unwrap();
    assert!(EnableMDL.load(Ordering::SeqCst));

    // 3. report_metadata_locks / remove_lock_ddl_jobs + long-blocking INFO / DEBUG logs + live_mdl_slot sync.
    store.allow_read_only_txn.store(true, Ordering::SeqCst);
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(100 << 18)),
    );
    s.set_domain_info_schema(sbtest_info_schema());
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().connection_id = 42;

    s.vars_mut()
        .get_related_table_for_mdl()
        .0
        .lock()
        .insert(110, 5);
    s.vars_mut().state.txn_ctx.start_ts = 0;
    s.vars_mut().state.txn_ctx.create_time = Some(SystemTime::now() - Duration::from_secs(120));
    s.vars().sync_live_mdl();

    // Verify live_mdl_slot mirrors active MDL lock.
    {
        let live = s.vars().live_mdl_slot();
        let st = live.lock();
        assert!(!st.in_restricted_sql);
        assert!(st.create_time.is_some());
        assert_eq!(
            st.related_table_for_mdl
                .as_ref()
                .and_then(|m| m.0.lock().get(&110).copied()),
            Some(5)
        );
    }

    let base_jobs: HashMap<i64, i64> = [(1, 6), (2, 5), (3, 6)].into_iter().collect();
    let job_ids: HashMap<i64, String> = [
        (1, "110".to_owned()),
        (2, "109, 110".to_owned()),
        (3, "999".to_owned()),
    ]
    .into_iter()
    .collect();

    // 3a. > 1m & print_log = true -> INFO log, removes overlapping job 1 (5 < 6), keeps job 2 (5 < 5 false) & job 3 (non-overlapping).
    let mut jobs = base_jobs.clone();
    report_metadata_locks(s.vars(), &mut jobs, &job_ids, true);
    assert_eq!(
        jobs,
        HashMap::from([(2, 5), (3, 6)]),
        "only overlapping job with locked_ver < job_ver may be removed"
    );
    let info_logs = String::from_utf8(main_sink.take()).unwrap();
    assert!(
        info_logs.contains("[INFO]")
            && info_logs.contains("[\"old running transaction block DDL\"]")
            && info_logs.contains("[\"table ID\"=110]")
            && info_logs.contains("[jobID=1]")
            && info_logs.contains("[\"connection ID\"=42]")
            && info_logs.contains("[\"elapsed time\"="),
        "expected INFO blocking DDL log, got:\n{info_logs}"
    );

    // 3b. > 1m & print_log = false -> DEBUG log.
    let mut jobs = base_jobs.clone();
    report_metadata_locks(s.vars(), &mut jobs, &job_ids, false);
    assert_eq!(jobs, HashMap::from([(2, 5), (3, 6)]));
    let debug_logs = String::from_utf8(main_sink.take()).unwrap();
    assert!(
        debug_logs.contains("[DEBUG]")
            && !debug_logs.contains("[INFO]")
            && debug_logs.contains("[\"old running transaction block DDL\"]"),
        "expected DEBUG log when print_log=false, got:\n{debug_logs}"
    );

    // 3c. <= 1m & print_log = true -> DEBUG log.
    s.vars_mut().state.txn_ctx.create_time = Some(SystemTime::now() - Duration::from_secs(10));
    let mut jobs = base_jobs.clone();
    report_metadata_locks(s.vars(), &mut jobs, &job_ids, true);
    assert_eq!(jobs, HashMap::from([(2, 5), (3, 6)]));
    let short_logs = String::from_utf8(main_sink.take()).unwrap();
    assert!(
        short_logs.contains("[DEBUG]")
            && !short_logs.contains("[INFO]")
            && short_logs.contains("[\"old running transaction block DDL\"]"),
        "expected DEBUG log when elapsed <= 1m, got:\n{short_logs}"
    );

    // 3d. in_restricted_sql exempts job filtering completely.
    s.vars_mut().in_restricted_sql = true;
    let mut jobs = base_jobs.clone();
    report_metadata_locks(s.vars(), &mut jobs, &job_ids, true);
    assert_eq!(jobs, base_jobs);
    s.vars_mut().in_restricted_sql = false;

    // 3e. cleanup_txn_ctx clears related_table_for_mdl and live_mdl_slot immediately.
    s.vars_mut().cleanup_txn_ctx();
    assert!(
        s.vars()
            .live_mdl_slot()
            .lock()
            .related_table_for_mdl
            .is_none()
    );
    let mut jobs = base_jobs.clone();
    report_metadata_locks(s.vars(), &mut jobs, &job_ids, true);
    assert_eq!(jobs, base_jobs);

    // 4. R13 preservation: autocommit SELECT and PREPARE + EXECUTE do not hold MDL locks across report_metadata_locks.
    let parsed = parse(
        "SELECT c FROM sbtest1 WHERE id = 1",
        &ParseOptions::default(),
    )
    .unwrap();
    let stmt = parsed.stmts.into_iter().next().unwrap();
    let mut rs = s
        .execute_stmt(stmt, "SELECT c FROM sbtest1 WHERE id = 1")
        .await
        .unwrap()
        .expect("result set");
    let mut chk = rs.new_chunk().unwrap();
    rs.next(&mut s, &mut chk).await.unwrap();
    rs.close(&mut s).await.unwrap();
    assert!(
        s.vars()
            .live_mdl_slot()
            .lock()
            .related_table_for_mdl
            .is_none(),
        "R13: autocommit SELECT must not leave related_table_for_mdl populated"
    );

    let prep = s
        .prepare_stmt("SELECT c FROM sbtest1 WHERE id = ?")
        .await
        .unwrap();
    assert!(
        s.vars()
            .live_mdl_slot()
            .lock()
            .related_table_for_mdl
            .is_none(),
        "PREPARE rolls back internal txn ctx cleanly at end"
    );
    let mut rs = s
        .execute_prepared_stmt(prep.stmt_id, vec![new_int_datum(1)])
        .await
        .unwrap()
        .expect("execute result set");
    let mut chk = rs.new_chunk().unwrap();
    rs.next(&mut s, &mut chk).await.unwrap();
    rs.close(&mut s).await.unwrap();
    assert!(
        s.vars()
            .live_mdl_slot()
            .lock()
            .related_table_for_mdl
            .is_none(),
        "R13: EXECUTE must not register MDL locks"
    );
    let mut jobs = base_jobs.clone();
    report_metadata_locks(s.vars(), &mut jobs, &job_ids, true);
    assert_eq!(jobs, base_jobs);
}
