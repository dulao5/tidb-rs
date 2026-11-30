//! Integration tests for D06.5 Part 2e:
//! - Read-only `MinJobIDRefresher` (`mysql.tidb_ddl_job` `tidb-tablecodec` seek, monotonic `max`,
//!   `"get min job ID failed"` INFO log)
//! - `Domain::init` read-only `EnableMDL` initialization from `mMetaDataLock`
//! - `Domain::refresh_mdl_check_table_info` (`mysql.tidb_mdl_info` `tidb-tablecodec` scan +
//!   `pk_is_handle` decoding, `job_id >= min_job_id && version <= domain_schema_ver`)
//! - `Domain::mdl_check_loop`: 50ms tick + `mdl_check_ch` wakeup, `EnableMDL=false` skip,
//!   `"session manager is nil"`, `SessionManager::check_old_running_txn`, `DualStackMdlFilter`,
//!   consumer version parity withhold and release, `job_cache > 1000` clear, exact Go logs,
//!   failure retry, and clean `Domain::close` shutdown.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::config::LogConfig;
use tidb_base::incompatible_metadata::is_incompatible_metadata;
use tidb_base::mysql::{PriKeyFlag, TypeLonglong, TypeString};
use tidb_domain::infosync::{EtcdBackend, EtcdKv, EtcdSession, InfoSyncer, ServerInfo};
use tidb_domain::{
    Domain, DomainInitConfig, GlobalVersionEvent, SchemaSyncer, SystableSource, UpgradeGuard,
    get_min_job_id, new_domain_with_lease, new_domain_with_lease_and_guard,
};
use tidb_infoschema::meta;
use tidb_infoschema::structure::new_structure;
use tidb_kv::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::{Handle, IntHandle, Key};
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
    OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry, new_value_entry,
};
use tidb_kv::version::{Version, new_version};
use tidb_log::sink::MemorySink;
use tidb_model::{ActionCreateTable, ColumnInfo, DBInfo, SchemaDiff, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_sessionctx::context::DomainAccessor;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::tidb_defs::DefTiDBEnableMDL;
use tidb_sessionctx::variable::tidb_vars::EnableMDL;
use tidb_tablecodec::rowcodec::Encoder;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::Datum;
use tokio::sync::{mpsc, watch};

static MDL_TEST_LOCK: LazyLock<tokio::sync::Mutex<()>> =
    LazyLock::new(|| tokio::sync::Mutex::new(()));

struct EnableMdlGuard(bool);

impl EnableMdlGuard {
    fn capture() -> Self {
        Self(EnableMDL.load(Ordering::SeqCst))
    }
}

impl Drop for EnableMdlGuard {
    fn drop(&mut self) {
        EnableMDL.store(self.0, Ordering::SeqCst);
    }
}

const MYSQL_DB_ID: i64 = 1;
const TEST_DB_ID: i64 = 2;
const DDL_JOB_TBL_ID: i64 = 51;
const MDL_INFO_TBL_ID: i64 = 52;

type Pairs = BTreeMap<Vec<u8>, Vec<u8>>;

fn now_ts() -> u64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    ms << 18
}

struct MemSnap {
    pairs: Pairs,
    fail_reads: bool,
}

impl MemSnap {
    fn new(pairs: Pairs) -> Self {
        Self {
            pairs,
            fail_reads: false,
        }
    }
}

impl Getter for MemSnap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        if self.fail_reads {
            return Box::pin(async { Err(tidb_base::errors::new("injected transient KV error")) });
        }
        let r = match self.pairs.get(&k.0) {
            Some(v) => Ok(new_value_entry(v.clone(), 0)),
            None => Err(ErrNotExist.clone()),
        };
        Box::pin(async move { r })
    }
}

struct It {
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    i: usize,
    key: Key,
}

impl KvIterator for It {
    fn valid(&self) -> bool {
        self.i < self.pairs.len()
    }
    fn key(&self) -> &Key {
        &self.key
    }
    fn value(&self) -> &[u8] {
        self.pairs.get(self.i).map_or(&[], |p| p.1.as_slice())
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        self.i += 1;
        self.key = Key(self
            .pairs
            .get(self.i)
            .map(|p| p.0.clone())
            .unwrap_or_default());
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

impl Retriever for MemSnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        if self.fail_reads {
            return Box::pin(async { Err(tidb_base::errors::new("injected transient KV error")) });
        }
        let pairs: Vec<_> = self
            .pairs
            .range(k.0.clone()..)
            .take_while(|(key, _)| upper.0.is_empty() || key.as_slice() < upper.0.as_slice())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let key = Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
        Box::pin(async move { Ok(Box::new(It { pairs, i: 0, key }) as Box<dyn KvIterator + 'a>) })
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unimplemented!()
    }
}

impl BatchGetter for MemSnap {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        if self.fail_reads {
            return Box::pin(async { Err(tidb_base::errors::new("injected transient KV error")) });
        }
        let mut out = HashMap::new();
        for k in keys {
            if let Some(v) = self.pairs.get(&k.0) {
                out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
            }
        }
        Box::pin(async move { Ok(out) })
    }
}

impl Snapshot for MemSnap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct LiveStore {
    pairs: RwLock<Pairs>,
    tso: AtomicU64,
    write_attempts: AtomicUsize,
    fail_reads: AtomicBool,
}

impl LiveStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            pairs: RwLock::new(Pairs::new()),
            tso: AtomicU64::new(now_ts()),
            write_attempts: AtomicUsize::new(0),
            fail_reads: AtomicBool::new(false),
        })
    }

    fn set_snapshot(&self, pairs: Pairs) {
        *self.pairs.write() = pairs;
        self.tso.fetch_add(1 << 18, Ordering::SeqCst);
    }
}

impl Storage for LiveStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        self.write_attempts.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(tidb_base::errors::new("read-only store forbids begin()")) })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(MemSnap {
            pairs: self.pairs.read().clone(),
            fail_reads: self.fail_reads.load(Ordering::Acquire),
        })
    }
    fn get_client(&self) -> Arc<dyn Client> {
        unimplemented!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "live-mdl-store".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        let ts = self.tso.fetch_add(1 << 18, Ordering::SeqCst);
        Box::pin(async move { Ok(new_version(ts)) })
    }
    fn name(&self) -> String {
        "live-mdl-store".to_owned()
    }
    fn describe(&self) -> String {
        "live-mdl-store".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

fn col(id: i64, name: &str, tp: u8, pri_key: bool) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(tp);
    if pri_key {
        ft.set_flag(PriKeyFlag);
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset: (id - 1) as isize,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn ddl_job_table(pk_is_handle: bool) -> TableInfo {
    TableInfo {
        id: DDL_JOB_TBL_ID,
        name: CIStr::new("tidb_ddl_job"),
        columns: Some(vec![col(1, "job_id", TypeLonglong, pk_is_handle)]),
        pk_is_handle,
        state: StatePublic,
        version: 5,
        max_column_id: 1,
        ..Default::default()
    }
}

fn mdl_info_table(pk_is_handle: bool) -> TableInfo {
    TableInfo {
        id: MDL_INFO_TBL_ID,
        name: CIStr::new("tidb_mdl_info"),
        columns: Some(vec![
            col(1, "job_id", TypeLonglong, pk_is_handle),
            col(2, "version", TypeLonglong, false),
            col(3, "table_ids", TypeString, false),
        ]),
        pk_is_handle,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        ..Default::default()
    }
}

fn test_table(id: i64, name: &str) -> TableInfo {
    TableInfo {
        id,
        name: CIStr::new(name),
        columns: Some(vec![col(1, "id", TypeLonglong, true)]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 1,
        ..Default::default()
    }
}

fn encode_ddl_job_row(pk_is_handle: bool, job_id: i64) -> (Vec<u8>, Vec<u8>) {
    let key = tc::encode_row_key_with_handle(DDL_JOB_TBL_ID, &Handle::Int(IntHandle(job_id))).0;
    if pk_is_handle {
        return (key, Vec::new());
    }
    let mut d = Datum::default();
    d.set_int64(job_id);
    let mut enc = Encoder::default();
    enc.enable = true;
    let val = tc::encode_row(None, &[d], &[1], None, Some(&mut enc)).unwrap();
    (key, val)
}

fn encode_mdl_info_row(
    pk_is_handle: bool,
    job_id: i64,
    version: i64,
    table_ids: &str,
) -> (Vec<u8>, Vec<u8>) {
    let key = tc::encode_row_key_with_handle(MDL_INFO_TBL_ID, &Handle::Int(IntHandle(job_id))).0;
    let mut d_job = Datum::default();
    d_job.set_int64(job_id);
    let mut d_ver = Datum::default();
    d_ver.set_int64(version);
    let mut d_tbls = Datum::default();
    d_tbls.set_string(table_ids.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
    let mut enc = Encoder::default();
    enc.enable = true;
    let val = if pk_is_handle {
        tc::encode_row(None, &[d_ver, d_tbls], &[2, 3], None, Some(&mut enc)).unwrap()
    } else {
        tc::encode_row(
            None,
            &[d_job, d_ver, d_tbls],
            &[1, 2, 3],
            None,
            Some(&mut enc),
        )
        .unwrap()
    };
    (key, val)
}

#[allow(clippy::too_many_arguments)]
fn build_pairs(
    schema_version: i64,
    metadata_lock: Option<&[u8]>,
    include_mysql_tables: bool,
    pk_is_handle: bool,
    ddl_job_ids: &[i64],
    mdl_rows: &[(i64, i64, &str)],
    diffs: &[SchemaDiff],
) -> Pairs {
    let s = new_structure(Arc::new(MemSnap::new(Pairs::new())), b"m");
    let mut pairs = Pairs::new();

    if include_mysql_tables {
        let mysql_db = DBInfo {
            id: MYSQL_DB_ID,
            name: CIStr::new("mysql"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            ..Default::default()
        };
        pairs.insert(
            s.encode_hash_data_key(b"DBs", &meta::db_key_of(MYSQL_DB_ID)),
            mysql_db.marshal_json().unwrap().into_bytes(),
        );
        for t in [&ddl_job_table(pk_is_handle), &mdl_info_table(pk_is_handle)] {
            pairs.insert(
                s.encode_hash_data_key(&meta::db_key_of(MYSQL_DB_ID), &meta::table_key_of(t.id)),
                t.marshal_json().unwrap().into_bytes(),
            );
        }
    }

    let test_db = DBInfo {
        id: TEST_DB_ID,
        name: CIStr::new("test"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    pairs.insert(
        s.encode_hash_data_key(b"DBs", &meta::db_key_of(TEST_DB_ID)),
        test_db.marshal_json().unwrap().into_bytes(),
    );
    let t1 = test_table(100, "t1");
    pairs.insert(
        s.encode_hash_data_key(&meta::db_key_of(TEST_DB_ID), &meta::table_key_of(t1.id)),
        t1.marshal_json().unwrap().into_bytes(),
    );

    pairs.insert(
        s.encode_string_data_key(b"SchemaVersionKey"),
        schema_version.to_string().into_bytes(),
    );
    for d in diffs {
        pairs.insert(
            s.encode_string_data_key(format!("Diff:{}", d.version).as_bytes()),
            d.marshal_json().unwrap().into_bytes(),
        );
    }
    if let Some(v) = metadata_lock {
        pairs.insert(s.encode_string_data_key(b"metadataLock"), v.to_vec());
    }
    for &jid in ddl_job_ids {
        let (k, v) = encode_ddl_job_row(pk_is_handle, jid);
        pairs.insert(k, v);
    }
    for &(jid, ver, tbls) in mdl_rows {
        let (k, v) = encode_mdl_info_row(pk_is_handle, jid, ver, tbls);
        pairs.insert(k, v);
    }
    pairs
}

struct MockSyncer {
    updates: Mutex<Vec<(i64, i64)>>,
    fail_updates: AtomicBool,
    done_tx: watch::Sender<bool>,
    global_tx: Mutex<Option<tokio::sync::Notify>>,
}

impl MockSyncer {
    fn new() -> Arc<Self> {
        let (done_tx, _) = watch::channel(false);
        Arc::new(Self {
            updates: Mutex::new(Vec::new()),
            fail_updates: AtomicBool::new(false),
            done_tx,
            global_tx: Mutex::new(Some(tokio::sync::Notify::new())),
        })
    }

    fn job_updates(&self) -> Vec<(i64, i64)> {
        self.updates
            .lock()
            .iter()
            .copied()
            .filter(|&(job_id, _)| job_id != 0)
            .collect()
    }
}

impl SchemaSyncer for MockSyncer {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    fn recv_global_version(&self) -> BoxFuture<'_, GlobalVersionEvent> {
        Box::pin(async move {
            let n = self.global_tx.lock().as_ref().map(|_| ());
            let _ = n;
            std::future::pending::<()>().await;
            unreachable!()
        })
    }
    fn watch_global_schema_ver(&self) {}
    fn update_self_version(&self, job_id: i64, version: i64) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            if job_id != 0 && self.fail_updates.load(Ordering::SeqCst) {
                return Err(tidb_base::errors::new("injected etcd failure"));
            }
            self.updates.lock().push((job_id, version));
            Ok(())
        })
    }
    fn done(&self) -> watch::Receiver<bool> {
        self.done_tx.subscribe()
    }
    fn restart(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async {
            self.done_tx.send_replace(false);
            Ok(())
        })
    }
    fn remove_self_version_path(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    fn revoke_session(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.done_tx.send_replace(true);
        })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[derive(Default)]
struct DummyEtcd {
    next_lease: AtomicU64,
    sessions: Mutex<HashMap<i64, watch::Sender<bool>>>,
}

impl EtcdBackend for DummyEtcd {
    fn endpoints(&self) -> Vec<String> {
        vec!["127.0.0.1:2379".to_owned()]
    }
    fn new_session(&self, _: i64) -> BoxFuture<'_, Result<EtcdSession, Error>> {
        Box::pin(async move {
            let lease_id = (self.next_lease.fetch_add(1, Ordering::SeqCst) + 1) as i64;
            let (tx, rx) = watch::channel(false);
            self.sessions.lock().insert(lease_id, tx);
            Ok(EtcdSession::new(lease_id, rx, None))
        })
    }
    fn put(
        &self,
        _: &str,
        _: &str,
        _: Option<i64>,
        _: Duration,
    ) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    fn put_mono_once(
        &self,
        _: &str,
        _: &str,
        _: Option<i64>,
        _: Duration,
    ) -> BoxFuture<'_, Result<bool, Error>> {
        Box::pin(async { Ok(true) })
    }
    fn get(
        &self,
        _: &str,
        _: bool,
        _: bool,
        _: Duration,
    ) -> BoxFuture<'_, Result<Vec<EtcdKv>, Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn delete(&self, _: &str, _: Duration) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    fn revoke_lease(&self, lease_id: i64, _: Duration) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            if let Some(tx) = self.sessions.lock().remove(&lease_id) {
                tx.send_replace(true);
            }
            Ok(())
        })
    }
    fn watch_key(&self, _: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        Box::pin(async move {
            let (_tx, rx) = mpsc::channel(1);
            Ok(rx)
        })
    }
    fn watch_prefix(&self, _: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        Box::pin(async move {
            let (_tx, rx) = mpsc::channel(1);
            Ok(rx)
        })
    }
}

struct MockSessionManager {
    blocked_tables: Mutex<HashMap<i64, i64>>,
    calls: AtomicUsize,
}

impl MockSessionManager {
    fn new(blocked: impl IntoIterator<Item = (i64, i64)>) -> Arc<Self> {
        Arc::new(Self {
            blocked_tables: Mutex::new(blocked.into_iter().collect()),
            calls: AtomicUsize::new(0),
        })
    }
}

impl SessionManager for MockSessionManager {
    fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        HashMap::new()
    }
    fn get_process_info(&self, _: u64) -> Option<Arc<ProcessInfo>> {
        None
    }
    fn kill(&self, _: u64, _: bool, _: bool, _: bool) {}
    fn kill_all_connections(&self) {}
    fn server_id(&self) -> u64 {
        1
    }
    fn check_old_running_txn(
        &self,
        jobs_ver_map: &mut HashMap<i64, i64>,
        jobs_ids_map: &HashMap<i64, String>,
    ) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let held = self.blocked_tables.lock().clone();
        jobs_ver_map.retain(|&job_id, &mut ver| {
            let ids: Vec<i64> = jobs_ids_map
                .get(&job_id)
                .map(|s| s.split(',').filter_map(|p| p.trim().parse().ok()).collect())
                .unwrap_or_default();
            !ids.iter()
                .any(|tid| held.get(tid).is_some_and(|&held_ver| held_ver < ver))
        });
    }
}

async fn wait_until(cond: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not satisfied before timeout");
}

#[tokio::test]
async fn mdl_loop_refresher_table_info_dual_stack_and_log_parity() {
    let _lock = MDL_TEST_LOCK.lock().await;
    let _enable_guard = EnableMdlGuard::capture();
    let sink = MemorySink::new();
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
        Arc::clone(&sink) as Arc<dyn tidb_log::LogSink>,
        None,
    )
    .unwrap();

    // 1. Domain::init reads snapshot mMetaDataLock without writing KV:
    //    absent -> DefTiDBEnableMDL (true) + WARN "metadata lock is null".
    let store = LiveStore::new();
    let diff1 = SchemaDiff {
        version: 10,
        type_: ActionCreateTable,
        schema_id: TEST_DB_ID,
        table_id: 100,
        ..Default::default()
    };
    store.set_snapshot(build_pairs(
        10,
        None,
        false,
        true,
        &[],
        &[],
        std::slice::from_ref(&diff1),
    ));
    EnableMDL.store(false, Ordering::SeqCst);
    let dom_no_mysql = new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(5),
    );
    dom_no_mysql
        .init(DomainInitConfig::default())
        .await
        .unwrap();
    assert_eq!(EnableMDL.load(Ordering::SeqCst), DefTiDBEnableMDL);
    assert_eq!(store.write_attempts.load(Ordering::SeqCst), 0);
    let init_logs = String::from_utf8(sink.take()).unwrap();
    assert!(
        init_logs.contains("[WARN]") && init_logs.contains("[\"metadata lock is null\"]"),
        "expected metadata lock is null warn, got:\n{init_logs}"
    );

    // 1b. Present mMetaDataLock = "0" sets EnableMDL = false on a fresh Domain with mysql tables.
    store.set_snapshot(build_pairs(
        10,
        Some(b"0"),
        true,
        true,
        &[5, 12],
        &[],
        std::slice::from_ref(&diff1),
    ));
    let dom0 = new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(5),
    );
    dom0.init(DomainInitConfig::default()).await.unwrap();
    assert!(!EnableMDL.load(Ordering::SeqCst));
    sink.take();

    // 2. MinJobIDRefresher monotonic seek & missing table fallback/log.
    let refresher = dom0.min_job_id_refresher();
    assert_eq!(refresher.get_curr_min_job_id(), 0);
    refresher.refresh(store.as_ref(), dom0.info_cache()).await;
    assert_eq!(refresher.get_curr_min_job_id(), 5);

    // Remove job 5 -> advances to 12.
    store.set_snapshot(build_pairs(
        10,
        Some(b"1"),
        true,
        true,
        &[12],
        &[],
        std::slice::from_ref(&diff1),
    ));
    refresher.refresh(store.as_ref(), dom0.info_cache()).await;
    assert_eq!(refresher.get_curr_min_job_id(), 12);

    // All jobs finished (empty tidb_ddl_job) -> never goes backward below 12.
    store.set_snapshot(build_pairs(
        10,
        Some(b"1"),
        true,
        true,
        &[],
        &[],
        std::slice::from_ref(&diff1),
    ));
    refresher.refresh(store.as_ref(), dom0.info_cache()).await;
    assert_eq!(refresher.get_curr_min_job_id(), 12);

    // Also test non-pk_is_handle fallback for both get_min_job_id and refreshMDLCheckTableInfo.
    let dom_fallback = new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(5),
    );
    store.set_snapshot(build_pairs(
        10,
        Some(b"1"),
        true,
        false,
        &[4, 9, 15],
        &[(8, 9, "100"), (11, 10, "100,101"), (12, 11, "102")],
        std::slice::from_ref(&diff1),
    ));
    dom_fallback
        .init(DomainInitConfig::default())
        .await
        .unwrap();
    assert_eq!(
        get_min_job_id(store.as_ref(), dom_fallback.info_cache(), 7)
            .await
            .unwrap(),
        9
    );
    dom_fallback.refresh_mdl_check_table_info().await;
    let fb_info = dom_fallback.mdl_check_table_info();
    assert_eq!(fb_info.newest_ver, 10);
    assert_eq!(
        fb_info.jobs_ver_map,
        HashMap::from([(8, 9), (11, 10)]),
        "must exclude version 11 > domain_schema_ver 10"
    );
    assert_eq!(
        fb_info.jobs_ids_map.get(&11).map(String::as_str),
        Some("100,101")
    );

    // Missing mysql tables log expected INFO ("get min job ID failed") and WARN ("get mdl info from tidb_mdl_info failed").
    sink.take();
    dom_no_mysql
        .min_job_id_refresher()
        .refresh(store.as_ref(), dom_no_mysql.info_cache())
        .await;
    dom_no_mysql.refresh_mdl_check_table_info().await;
    let missing_logs = String::from_utf8(sink.take()).unwrap();
    assert!(
        missing_logs.contains("[INFO]") && missing_logs.contains("[\"get min job ID failed\"]"),
        "expected get min job ID failed INFO log, got:\n{missing_logs}"
    );
    assert!(
        missing_logs.contains("[WARN]")
            && missing_logs.contains("[\"get mdl info from tidb_mdl_info failed\"]"),
        "expected get mdl info from tidb_mdl_info failed WARN log, got:\n{missing_logs}"
    );

    // 3. Domain::start + Domain::mdl_check_loop: dual-stack withhold, release, EnableMDL skip, retry, >1000 cache GC, and logs.
    store.set_snapshot(build_pairs(
        10,
        Some(b"0"), // Start with EnableMDL = false
        true,
        true,
        &[5],
        &[
            (4, 9, "100"),  // < min_job_id (5): ignored
            (6, 10, "100"), // blocked by SessionManager (table 100 @ ver 9)
            (7, 10, "200"), // blocked by DualStackMdlFilter (table 200)
            (8, 10, "300"), // ready immediately once EnableMDL turns true
            (9, 11, "400"), // version 11 > domain_schema_ver 10: ignored
        ],
        std::slice::from_ref(&diff1),
    ));

    let etcd = Arc::new(DummyEtcd::default());
    let info_syncer = InfoSyncer::new_unregistered(
        ServerInfo::new("127.0.0.1".to_owned(), 4000, 10080),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
    );
    let sm = MockSessionManager::new([(100, 9)]);
    info_syncer.set_session_manager(Arc::clone(&sm) as Arc<dyn SessionManager>);

    let syncer = MockSyncer::new();
    let domain: Arc<Domain> = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(10),
    ));
    domain
        .min_job_id_refresher()
        .set_refresh_interval(Duration::from_millis(20));
    domain.set_mdl_check_duration(Duration::from_millis(15));

    let poc_blocked_200 = Arc::new(AtomicBool::new(true));
    let poc_consumer_ver = Arc::new(AtomicU64::new(9)); // PoC lagging at v9 initially
    let blk_flag = Arc::clone(&poc_blocked_200);
    let poc_ver_flag = Arc::clone(&poc_consumer_ver);
    domain.set_dual_stack_mdl_filter(Some(Arc::new(move |jobs_ver_map, jobs_ids_map| {
        let poc_ver = poc_ver_flag.load(Ordering::SeqCst) as i64;
        jobs_ver_map.retain(|&job_id, &mut ver| {
            if ver > poc_ver {
                return false;
            }
            if blk_flag.load(Ordering::SeqCst)
                && jobs_ids_map
                    .get(&job_id)
                    .is_some_and(|s| s.split(',').any(|p| p.trim() == "200"))
            {
                return false;
            }
            true
        });
    })));

    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info_syncer)),
            schema_syncer: Some(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!EnableMDL.load(Ordering::SeqCst));

    domain.start(&tokio::runtime::Handle::current()).unwrap();
    wait_until(|| domain.min_job_id_refresher().get_curr_min_job_id() == 5).await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        syncer.job_updates().is_empty(),
        "EnableMDL=false must skip all MDL job reports"
    );

    // Enable MDL while PoC consumer still lags (poc_ver = 9 < 10) -> all ver=10 jobs withheld!
    EnableMDL.store(true, Ordering::SeqCst);
    domain.notify_mdl_check();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        syncer.job_updates().is_empty(),
        "lagging active PoC consumer (v9 < v10) must withhold all MDL job reports"
    );

    // Bring PoC consumer to v10: now job 8 (table 300) updates immediately, while 6 (SM) and 7 (PoC filter) stay withheld!
    poc_consumer_ver.store(10, Ordering::SeqCst);
    domain.notify_mdl_check();
    wait_until(|| syncer.job_updates() == vec![(8, 10)]).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(syncer.job_updates(), vec![(8, 10)]);

    // Inject transient failure, then clear SessionManager lock on table 100 -> must log WARN and retry until succeeding!
    syncer.fail_updates.store(true, Ordering::SeqCst);
    sm.blocked_tables.lock().clear();
    wait_until(|| {
        String::from_utf8(sink.take())
            .unwrap()
            .contains("mdl gets lock, update self version to owner failed")
    })
    .await;
    assert_eq!(syncer.job_updates(), vec![(8, 10)]);

    syncer.fail_updates.store(false, Ordering::SeqCst);
    wait_until(|| syncer.job_updates() == vec![(8, 10), (6, 10)]).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        syncer.job_updates(),
        vec![(8, 10), (6, 10)],
        "job 7 must stay withheld while PoC filter still holds table 200"
    );

    // Release PoC filter lock on table 200 -> job 7 reports ONCE (and jobs 6, 8 remain cached, never duplicated).
    sink.take();
    poc_blocked_200.store(false, Ordering::SeqCst);
    domain.notify_mdl_check();
    wait_until(|| syncer.job_updates() == vec![(8, 10), (6, 10), (7, 10)]).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(syncer.job_updates(), vec![(8, 10), (6, 10), (7, 10)]);
    let ack_logs = String::from_utf8(sink.take()).unwrap();
    assert!(
        ack_logs.contains("[INFO]")
            && ack_logs.contains("[\"mdl gets lock, update self version to owner\"]")
            && ack_logs.contains("[jobID=7]")
            && ack_logs.contains("[version=10]"),
        "expected exact Go MDL ACK log, got:\n{ack_logs}"
    );

    // 4. jobCache > 1000 clearing: refresh with 1002 jobs -> all 1002 get reported once cleanly.
    let many_jobs: Vec<(i64, i64, &str)> = (1000..2002).map(|jid| (jid, 10, "500")).collect();
    store.set_snapshot(build_pairs(
        11,
        Some(b"1"),
        true,
        true,
        &[5],
        &many_jobs,
        &[
            diff1.clone(),
            SchemaDiff {
                version: 11,
                type_: ActionCreateTable,
                schema_id: TEST_DB_ID,
                table_id: 500,
                ..Default::default()
            },
        ],
    ));
    domain.reload().await.unwrap();
    domain.refresh_mdl_check_table_info().await;
    domain.notify_mdl_check();
    wait_until(|| {
        syncer
            .job_updates()
            .iter()
            .filter(|&&(jid, _)| (1000..2002).contains(&jid))
            .count()
            == 1002
    })
    .await;

    // Close domain cleanly within 2s and verify exit log.
    tokio::time::timeout(Duration::from_secs(2), domain.close())
        .await
        .expect("Domain::close must shut down mdl_check_loop and MinJobIDRefresher promptly");
    let close_logs = String::from_utf8(sink.take()).unwrap();
    assert!(
        close_logs.contains("domain closed"),
        "expected domain closed log, got:\n{close_logs}"
    );

    // 5. Verify "session manager is nil" INFO log when InfoSyncer has no SessionManager.
    let info_no_sm = InfoSyncer::new_unregistered(
        ServerInfo::new("127.0.0.1".to_owned(), 4001, 10081),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
    );
    let syncer2 = MockSyncer::new();
    let store2 = LiveStore::new();
    store2.set_snapshot(build_pairs(
        10,
        Some(b"1"),
        true,
        true,
        &[1],
        &[(1, 10, "100")],
        std::slice::from_ref(&diff1),
    ));
    let dom_no_sm: Arc<Domain> = Arc::new(new_domain_with_lease(
        Arc::clone(&store2) as Arc<dyn Storage>,
        Duration::from_secs(10),
    ));
    dom_no_sm.set_mdl_check_duration(Duration::from_millis(15));
    dom_no_sm
        .init(DomainInitConfig {
            info_syncer: Some(info_no_sm),
            schema_syncer: Some(Arc::clone(&syncer2) as Arc<dyn SchemaSyncer>),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    dom_no_sm.start(&tokio::runtime::Handle::current()).unwrap();
    wait_until(|| syncer2.job_updates() == vec![(1, 10)]).await;
    dom_no_sm.close().await;
    let nil_sm_logs = String::from_utf8(sink.take()).unwrap();
    assert!(
        nil_sm_logs.contains("[INFO]") && nil_sm_logs.contains("[\"session manager is nil\"]"),
        "expected session manager is nil INFO log, got:\n{nil_sm_logs}"
    );
}

fn overwrite_mdl_table_json(pairs: &mut Pairs, json: &str) {
    let s = new_structure(Arc::new(MemSnap::new(Pairs::new())), b"m");
    let key = s.encode_hash_data_key(
        &meta::db_key_of(MYSQL_DB_ID),
        &meta::table_key_of(MDL_INFO_TBL_ID),
    );
    pairs.insert(key, json.as_bytes().to_vec());
}

fn mdl_table_json_with_unknown_non_zero_field() -> String {
    let mut json = mdl_info_table(true).marshal_json().unwrap();
    assert!(json.ends_with('}'));
    json.pop();
    json.push_str(r#","unknown_future_mdl_flag":true}"#);
    json
}

#[tokio::test]
async fn refresh_mdl_check_table_info_triggers_l4_refusal_only_on_schema_incompatibility() {
    let _lock = MDL_TEST_LOCK.lock().await;
    let _enable_guard = EnableMdlGuard::capture();

    let store = LiveStore::new();
    let diff1 = SchemaDiff {
        version: 10,
        type_: ActionCreateTable,
        schema_id: TEST_DB_ID,
        table_id: 100,
        ..Default::default()
    };
    let valid_pairs = build_pairs(
        10,
        Some(b"1"),
        true,
        true,
        &[5],
        &[(6, 10, "100")],
        std::slice::from_ref(&diff1),
    );
    store.set_snapshot(valid_pairs.clone());

    let guard = Arc::new(UpgradeGuard::new());
    let domain = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(5),
        Arc::clone(&guard),
    );
    domain.init(DomainInitConfig::default()).await.unwrap();
    assert!(!domain.is_node_refused());
    assert!(!guard.has_mdl_refusal());

    // 1. Transient KV read errors MUST NOT trigger L4 node refusal (D06.5 §2.4 & §2.5).
    store.fail_reads.store(true, Ordering::Release);
    domain.refresh_mdl_check_table_info().await;
    assert!(!domain.is_node_refused());
    assert!(!guard.has_mdl_refusal());
    domain.check_admission().unwrap();
    store.fail_reads.store(false, Ordering::Release);

    // 2. Incompatible `mysql.tidb_mdl_info` TableInfo.version > 5 in KV MUST trigger SystableSource::Mdl.
    let mut bad_ver_tbl = mdl_info_table(true);
    bad_ver_tbl.version = 6;
    let mut bad_ver_pairs = valid_pairs.clone();
    overwrite_mdl_table_json(&mut bad_ver_pairs, &bad_ver_tbl.marshal_json().unwrap());
    store.set_snapshot(bad_ver_pairs);
    domain.refresh_mdl_check_table_info().await;
    assert!(guard.has_mdl_refusal());
    assert!(domain.is_node_refused());
    let err = domain.check_admission().unwrap_err();
    assert!(is_incompatible_metadata(&err));
    assert!(err.to_string().contains("tidb_mdl_info"), "err={err}");

    // Restoring compatible KV metadata clears Mdl refusal upon Domain::reload().
    store.set_snapshot(valid_pairs.clone());
    domain.reload().await.unwrap();
    assert!(!guard.has_mdl_refusal());
    assert!(!domain.is_node_refused());

    // 3. Unknown non-zero JSON field on `mysql.tidb_mdl_info` in KV MUST trigger SystableSource::Mdl.
    let mut unknown_json_pairs = valid_pairs.clone();
    overwrite_mdl_table_json(
        &mut unknown_json_pairs,
        &mdl_table_json_with_unknown_non_zero_field(),
    );
    store.set_snapshot(unknown_json_pairs);
    domain.refresh_mdl_check_table_info().await;
    assert!(guard.has_mdl_refusal());
    assert!(domain.is_node_refused());

    store.set_snapshot(valid_pairs.clone());
    domain.reload().await.unwrap();
    assert!(!guard.has_mdl_refusal());
    assert!(!domain.is_node_refused());

    // 4. Missing required column (`table_ids`) on `mysql.tidb_mdl_info` MUST trigger SystableSource::Mdl.
    let mut missing_col_tbl = mdl_info_table(true);
    missing_col_tbl.columns = Some(vec![
        col(1, "job_id", TypeLonglong, true),
        col(2, "version", TypeLonglong, false),
    ]);
    let mut missing_col_pairs = valid_pairs.clone();
    overwrite_mdl_table_json(
        &mut missing_col_pairs,
        &missing_col_tbl.marshal_json().unwrap(),
    );
    store.set_snapshot(missing_col_pairs);
    domain.refresh_mdl_check_table_info().await;
    assert!(guard.has_mdl_refusal());
    assert!(domain.is_node_refused());

    store.set_snapshot(valid_pairs);
    domain.reload().await.unwrap();
    assert!(!guard.has_mdl_refusal());
    assert!(!domain.is_node_refused());

    domain.close().await;
}

#[tokio::test]
async fn mdl_check_loop_skips_update_while_refused_and_resumes_after_recovery() {
    let _lock = MDL_TEST_LOCK.lock().await;
    let _enable_guard = EnableMdlGuard::capture();

    let store = LiveStore::new();
    let diff9 = SchemaDiff {
        version: 9,
        type_: ActionCreateTable,
        schema_id: TEST_DB_ID,
        table_id: 100,
        ..Default::default()
    };
    let diff10 = SchemaDiff {
        version: 10,
        type_: ActionCreateTable,
        schema_id: TEST_DB_ID,
        table_id: 101,
        ..Default::default()
    };
    let diff11 = SchemaDiff {
        version: 11,
        type_: ActionCreateTable,
        schema_id: TEST_DB_ID,
        table_id: 102,
        ..Default::default()
    };
    store.set_snapshot(build_pairs(
        9,
        Some(b"1"),
        true,
        true,
        &[5],
        &[],
        std::slice::from_ref(&diff9),
    ));

    let etcd = Arc::new(DummyEtcd::default());
    let info_syncer = InfoSyncer::new_unregistered(
        ServerInfo::new("127.0.0.1".to_owned(), 4002, 10082),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
    );
    let syncer = MockSyncer::new();
    let guard = Arc::new(UpgradeGuard::new());
    let domain: Arc<Domain> = Arc::new(new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(120),
        Arc::clone(&guard),
    ));
    domain
        .min_job_id_refresher()
        .set_refresh_interval(Duration::from_millis(15));
    domain.set_mdl_check_duration(Duration::from_millis(15));

    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info_syncer)),
            schema_syncer: Some(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    domain.start(&tokio::runtime::Handle::current()).unwrap();
    wait_until(|| domain.min_job_id_refresher().get_curr_min_job_id() == 5).await;

    // 1. Trigger L4 SysVar refusal and wait until syncer/info sessions are revoked.
    // Seed a pre-refusal MDL job (99) before revoking and verify revoke clears `mdl_check_table_info`
    // so post-recovery wakeup cannot replay stale pre-refusal jobs to etcd without a lease.
    store.set_snapshot(build_pairs(
        9,
        Some(b"1"),
        true,
        true,
        &[5],
        &[(99, 9, "100")],
        std::slice::from_ref(&diff9),
    ));
    domain.refresh_mdl_check_table_info().await;
    assert!(domain.mdl_check_table_info().jobs_ver_map.contains_key(&99));

    guard.trigger_systable_refusal(
        SystableSource::SysVar,
        "mysql",
        "global_variables",
        1,
        6,
        "injected sysvar mismatch",
    );
    wait_until(|| domain.is_sessions_revoked_by_refusal()).await;
    assert!(
        domain.mdl_check_table_info().jobs_ver_map.is_empty(),
        "revoke_sessions_for_refusal must clear cached mdl_check_table_info"
    );

    // Advance schema to v10 with ONLY job 6 (job 99 finished while deregistered); mdl_check_loop
    // MUST NOT report anything while refused and MUST NOT replay stale job 99 on recovery.
    store.set_snapshot(build_pairs(
        10,
        Some(b"1"),
        true,
        true,
        &[5],
        &[(6, 10, "100")],
        &[diff9.clone(), diff10.clone()],
    ));
    domain.reload().await.unwrap();
    domain.notify_mdl_check();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        syncer.job_updates().is_empty(),
        "mdl_check_loop must not report MDL versions while node is refused: {:?}",
        syncer.job_updates()
    );

    // Clear SysVar refusal -> sessions recover, load_schema_in_loop reloads & refreshes MDL,
    // and mdl_check_loop reports ONLY current job 6 (never stale pre-refusal job 99).
    guard.clear_systable_refusal(SystableSource::SysVar);
    wait_until(|| {
        !domain.is_sessions_revoked_by_refusal() && syncer.job_updates() == vec![(6, 10)]
    })
    .await;

    // 2. Trigger L4 Mdl refusal via refresh_mdl_check_table_info() with broken KV JSON.
    let mut bad_mdl_pairs = build_pairs(
        11,
        Some(b"1"),
        true,
        true,
        &[5],
        &[(6, 10, "100"), (7, 11, "200")],
        &[diff9.clone(), diff10.clone(), diff11.clone()],
    );
    overwrite_mdl_table_json(
        &mut bad_mdl_pairs,
        &mdl_table_json_with_unknown_non_zero_field(),
    );
    store.set_snapshot(bad_mdl_pairs);
    domain.refresh_mdl_check_table_info().await;
    assert!(guard.has_mdl_refusal());
    wait_until(|| domain.is_sessions_revoked_by_refusal()).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(syncer.job_updates(), vec![(6, 10)]);

    // Repair KV `mysql.tidb_mdl_info` -> automatic probe_mdl_schema_only + reload self-heal
    // clears Mdl refusal, restores sessions, refreshes MDL, and reports job 7.
    store.set_snapshot(build_pairs(
        11,
        Some(b"1"),
        true,
        true,
        &[5],
        &[(6, 10, "100"), (7, 11, "200")],
        &[diff9, diff10, diff11],
    ));
    wait_until(|| {
        !guard.has_mdl_refusal()
            && !domain.is_node_refused()
            && !domain.is_sessions_revoked_by_refusal()
            && syncer.job_updates() == vec![(6, 10), (7, 11)]
    })
    .await;

    domain.close().await;
}
