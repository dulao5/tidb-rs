//! Integration tests for D06.5 Part 2d 4-Layer Mixed-Cluster Rolling Upgrade Protection
//! (L1 warn-only baseline/peer, L2 unknown DDL diff + unified strict full reload + dual lease
//! revocation + self-heal recovery, L3 per-table isolation + SIEVE + zero-value tolerance, L4 core
//! system tables vs unrelated `mysql.*` tables).

#[allow(dead_code)]
mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{create_diff, table};
use futures::future::BoxFuture;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::incompatible_metadata::is_incompatible_metadata;
use tidb_base::mysql;
use tidb_domain::infosync::{EtcdBackend, EtcdKv, EtcdSession, InfoSyncer, ServerInfo};
use tidb_domain::{DomainInitConfig, new_domain_with_lease_and_guard, new_etcd_syncer};
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::meta;
use tidb_infoschema::structure::new_structure;
use tidb_kv::kv::{Snapshot, Storage};
use tidb_kv::version::new_version;
use tidb_metrics::{
    UNKNOWN_META_BOOTSTRAP, UNKNOWN_META_DIFF, UNKNOWN_META_PEER, UNKNOWN_META_SYSTABLE,
    UNKNOWN_META_TABLE, unknown_metadata_get,
};
use tidb_model::{
    ActionDropTable, ActionType, ColumnInfo, DBInfo, SchemaDiff, StatePublic, TableInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_sessionctx::context::DomainAccessor;
use tokio::sync::{mpsc, watch};

/// Serializes metric-asserting integration tests inside this binary so global Prometheus gauges
/// never race across concurrent test tasks.
static METRIC_TEST_LOCK: LazyLock<tokio::sync::Mutex<()>> =
    LazyLock::new(|| tokio::sync::Mutex::new(()));

fn now_ts() -> u64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    ms << 18
}

/// Lease-aware in-memory [`EtcdBackend`] tracking leased keys, revocations, and key watchers.
struct LeaseMemEtcd {
    kv: Mutex<BTreeMap<String, (String, Option<i64>)>>,
    next_lease: AtomicI64,
    sessions: Mutex<HashMap<i64, watch::Sender<bool>>>,
    revoked_leases: Mutex<Vec<i64>>,
    watches: Mutex<HashMap<String, Vec<mpsc::Sender<()>>>>,
}

impl LeaseMemEtcd {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            kv: Mutex::new(BTreeMap::new()),
            next_lease: AtomicI64::new(100),
            sessions: Mutex::new(HashMap::new()),
            revoked_leases: Mutex::new(Vec::new()),
            watches: Mutex::new(HashMap::new()),
        })
    }

    fn contains_key(&self, key: &str) -> bool {
        self.kv.lock().contains_key(key)
    }

    fn revoked_leases(&self) -> Vec<i64> {
        self.revoked_leases.lock().clone()
    }

    fn clear_revoked_leases(&self) {
        self.revoked_leases.lock().clear();
    }

    fn put_raw(&self, key: &str, value: &str) {
        self.kv
            .lock()
            .insert(key.to_owned(), (value.to_owned(), None));
        self.notify_watchers(key);
    }

    fn remove_raw(&self, key: &str) {
        self.kv.lock().remove(key);
    }

    fn notify_watchers(&self, key: &str) {
        let mut watches = self.watches.lock();
        if let Some(list) = watches.get_mut(key) {
            list.retain(|tx| tx.try_send(()).is_ok());
        }
    }
}

impl EtcdBackend for LeaseMemEtcd {
    fn endpoints(&self) -> Vec<String> {
        vec!["127.0.0.1:2379".to_owned()]
    }

    fn get(
        &self,
        key: &str,
        prefix: bool,
        _first_create: bool,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<EtcdKv>, Error>> {
        let key = key.to_owned();
        Box::pin(async move {
            let map = self.kv.lock();
            let mut out = Vec::new();
            for (k, (v, _)) in map.iter() {
                if (prefix && k.starts_with(&key)) || (!prefix && k == &key) {
                    out.push(EtcdKv {
                        key: k.as_bytes().to_vec(),
                        value: v.as_bytes().to_vec(),
                    });
                }
            }
            Ok(out)
        })
    }

    fn put(
        &self,
        key: &str,
        value: &str,
        lease: Option<i64>,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<(), Error>> {
        let k = key.to_owned();
        let v = value.to_owned();
        Box::pin(async move {
            if let Some(lid) = lease
                && !self.sessions.lock().contains_key(&lid)
            {
                return Err(tidb_base::errors::new("requested lease not found"));
            }
            self.kv.lock().insert(k.clone(), (v, lease));
            self.notify_watchers(&k);
            Ok(())
        })
    }

    fn put_mono_once(
        &self,
        key: &str,
        value: &str,
        lease: Option<i64>,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<bool, Error>> {
        let k = key.to_owned();
        let v = value.to_owned();
        Box::pin(async move {
            self.put(&k, &v, lease, timeout).await?;
            Ok(true)
        })
    }

    fn delete(&self, key: &str, _timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
        let k = key.to_owned();
        Box::pin(async move {
            self.kv.lock().remove(&k);
            Ok(())
        })
    }

    fn new_session(&self, _ttl_secs: i64) -> BoxFuture<'_, Result<EtcdSession, Error>> {
        Box::pin(async move {
            let lease_id = self.next_lease.fetch_add(1, Ordering::SeqCst);
            let (done_tx, done_rx) = watch::channel(false);
            self.sessions.lock().insert(lease_id, done_tx);
            Ok(EtcdSession::new(lease_id, done_rx, None))
        })
    }

    fn revoke_lease(&self, lease_id: i64, _timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.revoked_leases.lock().push(lease_id);
            if let Some(tx) = self.sessions.lock().remove(&lease_id) {
                tx.send_replace(true);
            }
            self.kv.lock().retain(|_, (_, lid)| *lid != Some(lease_id));
            Ok(())
        })
    }

    fn watch_key(&self, key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        let k = key.to_owned();
        Box::pin(async move {
            let (tx, rx) = mpsc::channel(16);
            self.watches.lock().entry(k).or_default().push(tx);
            Ok(rx)
        })
    }

    fn watch_prefix(&self, prefix: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        self.watch_key(prefix)
    }
}

fn col(id: i64, name: &str, tp: u8) -> Arc<ColumnInfo> {
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset: (id - 1) as isize,
        field_type: FieldType::new(tp),
        state: StatePublic,
        ..Default::default()
    })
}

/// Custom Snapshot backed by public `BTreeMap<Vec<u8>, Vec<u8>>` for arbitrary JSON/mysql DB states.
#[derive(Default)]
struct RawStore {
    states: parking_lot::RwLock<Vec<(u64, Arc<RawSnap>)>>,
}

struct RawSnap(BTreeMap<Vec<u8>, Vec<u8>>);

impl tidb_kv::kv::Getter for RawSnap {
    fn get<'a>(
        &'a self,
        _: &'a tidb_kv::Context,
        k: &'a tidb_kv::key::Key,
        _: &'a [tidb_kv::kv::GetOption],
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
        let r = match self.0.get(&k.0) {
            Some(v) => Ok(tidb_kv::kv::new_value_entry(v.clone(), 0)),
            None => Err(tidb_kv::error::ErrNotExist.clone()),
        };
        Box::pin(async move { r })
    }
}

struct RawIt {
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    i: usize,
    key: tidb_kv::key::Key,
}

impl tidb_kv::kv::Iterator for RawIt {
    fn valid(&self) -> bool {
        self.i < self.pairs.len()
    }
    fn key(&self) -> &tidb_kv::key::Key {
        &self.key
    }
    fn value(&self) -> &[u8] {
        self.pairs.get(self.i).map_or(&[], |p| p.1.as_slice())
    }
    fn next(&mut self) -> tidb_kv::kv::KvFuture<'_, ()> {
        self.i += 1;
        self.key = tidb_kv::key::Key(
            self.pairs
                .get(self.i)
                .map(|p| p.0.clone())
                .unwrap_or_default(),
        );
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

impl tidb_kv::kv::Retriever for RawSnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f tidb_kv::key::Key,
        upper: &'f tidb_kv::key::Key,
    ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        let pairs: Vec<_> = self
            .0
            .range(k.0.clone()..)
            .take_while(|(key, _)| upper.0.is_empty() || key.as_slice() < upper.0.as_slice())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let key = tidb_kv::key::Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
        Box::pin(async move {
            Ok(Box::new(RawIt { pairs, i: 0, key }) as Box<dyn tidb_kv::kv::Iterator + 'a>)
        })
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f tidb_kv::key::Key,
        _: &'f tidb_kv::key::Key,
    ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        unimplemented!()
    }
}

impl tidb_kv::kv::BatchGetter for RawSnap {
    fn batch_get<'a>(
        &'a self,
        _: &'a tidb_kv::Context,
        _: &'a [tidb_kv::key::Key],
        _: &'a [tidb_kv::kv::BatchGetOption],
    ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
        unimplemented!()
    }
}

impl Snapshot for RawSnap {
    fn set_option(&self, _: isize, _: tidb_kv::kv::OptionValue) {}
}

impl Storage for RawStore {
    fn begin<'a>(
        &'a self,
        _: &'a [tidb_kv::kv::TxnOption],
    ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
        unimplemented!()
    }
    fn get_snapshot(&self, ver: tidb_kv::version::Version) -> Arc<dyn Snapshot> {
        let mut snap = Arc::new(RawSnap(BTreeMap::new()));
        for (ts, s) in self.states.read().iter() {
            if *ts <= ver.ver {
                snap = Arc::clone(s);
            }
        }
        snap
    }
    fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
        unimplemented!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        String::new()
    }
    fn current_version<'a>(
        &'a self,
        _: &'a str,
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
        let ts = self.states.read().last().map_or(0, |s| s.0);
        Box::pin(async move { Ok(new_version(ts)) })
    }
    fn name(&self) -> String {
        String::new()
    }
    fn describe(&self) -> String {
        String::new()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

type RawDbFixture<'a> = (i64, &'a str, Vec<(i64, String)>);

fn build_raw_snap(
    version: i64,
    dbs: &[RawDbFixture<'_>],
    diffs: &[SchemaDiff],
    bootstrap_ver: Option<i64>,
) -> Arc<RawSnap> {
    let s = new_structure(Arc::new(RawSnap(BTreeMap::new())), b"m");
    let mut pairs: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for &(db_id, db_name, ref tables) in dbs {
        let db = DBInfo {
            id: db_id,
            name: CIStr::new(db_name),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            ..Default::default()
        };
        pairs.insert(
            s.encode_hash_data_key(b"DBs", &meta::db_key_of(db_id)),
            db.marshal_json().unwrap().into_bytes(),
        );
        for (tid, json_str) in tables {
            pairs.insert(
                s.encode_hash_data_key(&meta::db_key_of(db_id), &meta::table_key_of(*tid)),
                json_str.as_bytes().to_vec(),
            );
        }
    }
    pairs.insert(
        s.encode_string_data_key(b"SchemaVersionKey"),
        version.to_string().into_bytes(),
    );
    if let Some(bv) = bootstrap_ver {
        pairs.insert(
            s.encode_string_data_key(b"BootstrapKey"),
            bv.to_string().into_bytes(),
        );
    }
    for d in diffs {
        pairs.insert(
            s.encode_string_data_key(format!("Diff:{}", d.version).as_bytes()),
            d.marshal_json().unwrap().into_bytes(),
        );
    }
    Arc::new(RawSnap(pairs))
}

fn inject_json_field(json_str: &str, key: &str, raw_val: &str) -> String {
    let trimmed = json_str.trim_end();
    let body = trimmed.strip_suffix('}').expect("valid JSON object");
    format!("{body},\"{key}\":{raw_val}}}")
}

fn systable(id: i64, name: &str, cols: Vec<(i64, &str, u8)>) -> TableInfo {
    TableInfo {
        id,
        name: CIStr::new(name),
        columns: Some(
            cols.into_iter()
                .map(|(cid, n, tp)| col(cid, n, tp))
                .collect(),
        ),
        state: StatePublic,
        version: 5,
        max_column_id: 10,
        ..Default::default()
    }
}

fn make_all_core_mysql_tables() -> Vec<TableInfo> {
    vec![
        systable(
            1,
            "global_variables",
            vec![
                (1, "VARIABLE_NAME", mysql::TypeVarchar),
                (2, "VARIABLE_VALUE", mysql::TypeVarchar),
            ],
        ),
        systable(
            2,
            "tidb",
            vec![
                (1, "VARIABLE_NAME", mysql::TypeVarchar),
                (2, "VARIABLE_VALUE", mysql::TypeVarchar),
            ],
        ),
        systable(
            3,
            "user",
            vec![
                (1, "Host", mysql::TypeVarchar),
                (2, "User", mysql::TypeVarchar),
                (3, "authentication_string", mysql::TypeVarchar),
            ],
        ),
        systable(
            4,
            "db",
            vec![
                (1, "Host", mysql::TypeVarchar),
                (2, "Db", mysql::TypeVarchar),
                (3, "User", mysql::TypeVarchar),
            ],
        ),
        systable(
            5,
            "tables_priv",
            vec![
                (1, "Host", mysql::TypeVarchar),
                (2, "Db", mysql::TypeVarchar),
                (3, "User", mysql::TypeVarchar),
                (4, "Table_name", mysql::TypeVarchar),
                (5, "Table_priv", mysql::TypeSet),
                (6, "Column_priv", mysql::TypeSet),
            ],
        ),
        systable(
            6,
            "columns_priv",
            vec![
                (1, "Host", mysql::TypeVarchar),
                (2, "Db", mysql::TypeVarchar),
                (3, "User", mysql::TypeVarchar),
                (4, "Table_name", mysql::TypeVarchar),
                (5, "Column_name", mysql::TypeVarchar),
                (6, "Column_priv", mysql::TypeSet),
            ],
        ),
        systable(
            7,
            "global_priv",
            vec![
                (1, "Host", mysql::TypeVarchar),
                (2, "User", mysql::TypeVarchar),
                (3, "Priv", mysql::TypeJSON),
            ],
        ),
        systable(
            8,
            "role_edges",
            vec![
                (1, "FROM_HOST", mysql::TypeVarchar),
                (2, "FROM_USER", mysql::TypeVarchar),
                (3, "TO_HOST", mysql::TypeVarchar),
                (4, "TO_USER", mysql::TypeVarchar),
            ],
        ),
        systable(
            9,
            "default_roles",
            vec![
                (1, "HOST", mysql::TypeVarchar),
                (2, "USER", mysql::TypeVarchar),
                (3, "DEFAULT_ROLE_HOST", mysql::TypeVarchar),
                (4, "DEFAULT_ROLE_USER", mysql::TypeVarchar),
            ],
        ),
        systable(
            10,
            "global_grants",
            vec![
                (1, "USER", mysql::TypeVarchar),
                (2, "HOST", mysql::TypeVarchar),
                (3, "PRIV", mysql::TypeVarchar),
                (4, "WITH_GRANT_OPTION", mysql::TypeEnum),
            ],
        ),
        systable(
            11,
            "tidb_mdl_info",
            vec![
                (1, "job_id", mysql::TypeLonglong),
                (2, "version", mysql::TypeLonglong),
                (3, "table_ids", mysql::TypeVarchar),
            ],
        ),
        systable(
            12,
            "stats_meta",
            vec![
                (1, "version", mysql::TypeLonglong),
                (2, "table_id", mysql::TypeLonglong),
            ],
        ),
    ]
}

async fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond() {
        assert!(Instant::now() < deadline, "condition timed out");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn assert_err_1105(err: &Error, expected_substr: &str) {
    assert!(
        is_incompatible_metadata(err),
        "expected incompatible metadata error, got: {err}"
    );
    let sql_err = tidb_base::terror::to_sql_error(err);
    assert_eq!(
        sql_err.code, 1105,
        "expected MySQL error 1105, got: {}",
        sql_err.code
    );
    assert!(
        err.to_string().contains(expected_substr),
        "expected {expected_substr:?} in {err}"
    );
}

#[tokio::test]
async fn l1_bootstrap_and_peer_warnings_never_refuse() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t1 = table(110, "t1");
    let ts1 = now_ts();
    store.states.write().push((
        ts1,
        build_raw_snap(
            1,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[create_diff(1, 110)],
            Some(233),
        ),
    ));

    let etcd = LeaseMemEtcd::new();
    let local_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(10);
    let info = InfoSyncer::new_unregistered(
        local_info,
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
        None,
    );
    let peer_newer = ServerInfo::new("127.0.0.2".into(), 4001, 10081)
        .with_version("8.0.11-TiDB-v8.6.0-alpha".into());
    etcd.put_raw(
        "/tidb/server/info/peer-v860",
        &serde_json::to_string(&peer_newer).unwrap(),
    );

    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = Arc::new(new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::clone(&guard),
    ));
    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();

    // L1 meta BootstrapKey = 233 and peer v8.6.0 set gauges to 1 without blocking queries.
    assert_eq!(unknown_metadata_get(UNKNOWN_META_BOOTSTRAP), 1);
    assert_eq!(unknown_metadata_get(UNKNOWN_META_PEER), 1);
    assert!(!domain.is_node_refused());
    assert!(domain.check_admission().is_ok());

    // Live mysql.tidb tidb_server_version also drives bootstrap gauge cleanly (232 -> 0 -> 235 -> 1).
    domain
        .tidb_table()
        .write()
        .insert("tidb_server_version".into(), "235".into());
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            2,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[create_diff(1, 110)],
            None,
        ),
    ));
    domain.reload().await.unwrap();
    assert_eq!(unknown_metadata_get(UNKNOWN_META_BOOTSTRAP), 1);
    assert!(domain.check_admission().is_ok());

    // Clear newer versions: tidb_server_version <= 232 and peer <= v8.5.9 reset gauges to 0.
    domain
        .tidb_table()
        .write()
        .insert("tidb_server_version".into(), "232".into());
    etcd.remove_raw("/tidb/server/info/peer-v860");
    let peer_same =
        ServerInfo::new("127.0.0.3".into(), 4002, 10082).with_version("8.0.11-TiDB-v8.5.9".into());
    etcd.put_raw(
        "/tidb/server/info/peer-v859",
        &serde_json::to_string(&peer_same).unwrap(),
    );
    let ts3 = ts2 + (1 << 18);
    store.states.write().push((
        ts3,
        build_raw_snap(
            3,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[create_diff(1, 110)],
            Some(232),
        ),
    ));
    domain.reload().await.unwrap();
    let _ = info.get_all_server_info().await.unwrap();
    assert_eq!(unknown_metadata_get(UNKNOWN_META_BOOTSTRAP), 0);
    assert_eq!(unknown_metadata_get(UNKNOWN_META_PEER), 0);
    domain.close().await;
}

#[tokio::test]
async fn l2_unknown_diff_refuses_revokes_both_leases_and_recovers_on_clean_reload() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t1 = table(110, "t1");
    let d1 = create_diff(1, 110);
    let ts1 = now_ts();
    store.states.write().push((
        ts1,
        build_raw_snap(
            1,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            std::slice::from_ref(&d1),
            None,
        ),
    ));

    let etcd = LeaseMemEtcd::new();
    let server_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(21);
    let ddl_id = server_info.ddl_id.clone();
    let info_path = format!("/tidb/server/info/{ddl_id}");
    let syncer_path = format!("/tidb/ddl/all_schema_versions/{ddl_id}");

    let info = InfoSyncer::new_unregistered(
        server_info,
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
        None,
    );
    let syncer = Arc::new(
        new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, ddl_id)
            .with_runtime_handle(tokio::runtime::Handle::current()),
    );

    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = Arc::new(new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(50),
        Arc::clone(&guard),
    ));
    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            schema_syncer: Some(syncer),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    domain.start(&tokio::runtime::Handle::current()).unwrap();

    assert!(etcd.contains_key(&info_path));
    assert!(etcd.contains_key(&syncer_path));
    assert_eq!(unknown_metadata_get(UNKNOWN_META_DIFF), 0);
    assert!(domain.check_admission().is_ok());

    // Push v2 with unknown DDL action type 250 creating a v6 table t_new -> triggers L2 refusal.
    let mut t_new = table(111, "t_new");
    t_new.version = 6;
    let d_unknown = SchemaDiff {
        version: 2,
        type_: ActionType(250),
        schema_id: 2,
        table_id: 111,
        ..Default::default()
    };
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            2,
            &[(
                2,
                "test",
                vec![
                    (110, t1.marshal_json().unwrap()),
                    (111, t_new.marshal_json().unwrap()),
                ],
            )],
            &[d1.clone(), d_unknown.clone()],
            None,
        ),
    ));
    etcd.put_raw("/tidb/ddl/global_schema_version", "2");

    wait_until(Duration::from_secs(2), || {
        domain.is_node_refused()
            && !etcd.contains_key(&info_path)
            && !etcd.contains_key(&syncer_path)
    })
    .await;
    assert_eq!(unknown_metadata_get(UNKNOWN_META_DIFF), 1);
    let admit_err = domain.check_admission().unwrap_err();
    assert_err_1105(&admit_err, "cannot read metadata written by a newer TiDB");
    // Both InfoSyncer and SchemaSyncer etcd leases must have been revoked on refusal.
    assert!(etcd.revoked_leases().len() >= 2);
    etcd.clear_revoked_leases();

    // Cluster drops the incompatible table (state v3) while historical Diff:2 (type=250) stays.
    let d_drop = SchemaDiff {
        version: 3,
        type_: ActionDropTable,
        schema_id: 2,
        table_id: 111,
        ..Default::default()
    };
    let ts3 = ts2 + (1 << 18);
    store.states.write().push((
        ts3,
        build_raw_snap(
            3,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[d1, d_unknown, d_drop],
            None,
        ),
    ));

    // Background tick strict full reload probe recovers automatically and re-registers BOTH leases.
    wait_until(Duration::from_secs(2), || {
        !domain.is_node_refused()
            && etcd.contains_key(&info_path)
            && etcd.contains_key(&syncer_path)
    })
    .await;
    assert_eq!(unknown_metadata_get(UNKNOWN_META_DIFF), 0);
    assert!(domain.check_admission().is_ok());
    assert!(
        domain
            .info_schema()
            .unwrap()
            .table_by_name(Ctx::background(), &CIStr::new("test"), &CIStr::new("t1"))
            .await
            .is_ok()
    );
    domain.close().await;
}

#[tokio::test]
async fn l2_unknown_diff_clean_rollback_and_syncer_restart_and_large_gap_strict_reload() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t1 = table(110, "t1");
    let d1 = create_diff(1, 110);
    let ts1 = now_ts();
    store.states.write().push((
        ts1,
        build_raw_snap(
            1,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            std::slice::from_ref(&d1),
            None,
        ),
    ));

    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::clone(&guard),
    );
    domain.reload().await.unwrap();

    // Case A: Diff:2 has unknown action 251, but KV has only compatible v5 tables (clean rollback).
    let d2_unknown = SchemaDiff {
        version: 2,
        type_: ActionType(251),
        schema_id: 2,
        table_id: 999,
        ..Default::default()
    };
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            2,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[d1, d2_unknown],
            None,
        ),
    ));
    domain.reload().await.unwrap();
    assert!(!domain.is_node_refused());
    assert_eq!(unknown_metadata_get(UNKNOWN_META_DIFF), 0);
    assert_eq!(domain.info_schema().unwrap().schema_meta_version(), 2);

    // Case B: Schema gap >= 10000 runs unified Strict Full Reload (detects L3 bad_tbl without crash).
    let mut bad_tbl = table(112, "bad_tbl");
    bad_tbl.version = 6;
    let ts3 = ts2 + (1 << 18);
    store.states.write().push((
        ts3,
        build_raw_snap(
            10050,
            &[(
                2,
                "test",
                vec![
                    (110, t1.marshal_json().unwrap()),
                    (112, bad_tbl.marshal_json().unwrap()),
                ],
            )],
            &[],
            None,
        ),
    ));
    domain.reload().await.unwrap();
    assert!(!domain.is_node_refused());
    assert_eq!(unknown_metadata_get(UNKNOWN_META_TABLE), 1);
    let err = domain
        .info_schema()
        .unwrap()
        .table_by_name(
            Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("bad_tbl"),
        )
        .await
        .err()
        .expect("bad_tbl should fail with 1105");
    assert_err_1105(&err, "incompatible table metadata");

    // Case C: mark_syncer_restarted forces Strict Full Reload even when needed_schema_version == 10050.
    let ts4 = ts3 + (1 << 18);
    store.states.write().push((
        ts4,
        build_raw_snap(
            10050,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[],
            None,
        ),
    ));
    domain.mark_syncer_restarted();
    domain.reload().await.unwrap();
    assert_eq!(unknown_metadata_get(UNKNOWN_META_TABLE), 0);
    assert!(
        domain
            .info_schema()
            .unwrap()
            .table_by_name(
                Ctx::background(),
                &CIStr::new("test"),
                &CIStr::new("bad_tbl")
            )
            .await
            .is_err()
    );
    domain.close().await;
}

#[tokio::test]
async fn l3_per_table_isolation_sieve_and_zero_value_tolerance() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());

    // Good table carrying unknown zero-value fields (D7 = (a1): tolerated cleanly).
    let t_good = table(110, "t_good");
    let mut t_good_json = t_good.marshal_json().unwrap();
    t_good_json = inject_json_field(&t_good_json, "future_zero_num", "0");
    t_good_json = inject_json_field(&t_good_json, "future_zero_str", "\"\"");
    t_good_json = inject_json_field(&t_good_json, "future_zero_bool", "false");
    t_good_json = inject_json_field(&t_good_json, "future_zero_null", "null");
    t_good_json = inject_json_field(&t_good_json, "future_zero_arr", "[]");
    t_good_json = inject_json_field(&t_good_json, "future_zero_obj", "{}");

    // Bad table with TableInfo.version = 6.
    let mut t_v6 = table(111, "t_v6");
    t_v6.version = 6;
    let t_v6_json = t_v6.marshal_json().unwrap();

    // Bad table with non-zero unknown field.
    let t_nonzero = table(112, "t_nonzero");
    let t_nonzero_json =
        inject_json_field(&t_nonzero.marshal_json().unwrap(), "future_feat", "true");

    // Table initially valid for SIEVE eviction test (id=113).
    let t_lazy = table(113, "t_lazy");
    let t_lazy_json = t_lazy.marshal_json().unwrap();

    let ts1 = now_ts();
    store.states.write().push((
        ts1,
        build_raw_snap(
            1,
            &[(
                2,
                "test",
                vec![
                    (110, t_good_json.clone()),
                    (111, t_v6_json),
                    (112, t_nonzero_json),
                    (113, t_lazy_json),
                ],
            )],
            &[],
            None,
        ),
    ));

    // Tiny SchemaCacheSize forces SIEVE cache miss on t_lazy when evicted.
    let prev_cache_size =
        tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.swap(1, Ordering::SeqCst);
    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::clone(&guard),
    );
    domain.reload().await.unwrap();
    tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.store(prev_cache_size, Ordering::SeqCst);

    // Node must remain healthy and serving good tables.
    assert!(!domain.is_node_refused());
    assert!(domain.check_admission().is_ok());
    assert_eq!(unknown_metadata_get(UNKNOWN_META_TABLE), 2);

    let is = domain.info_schema().unwrap();
    assert!(
        is.table_by_name(
            Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t_good")
        )
        .await
        .is_ok()
    );
    let err_v6 = is
        .table_by_name(Ctx::background(), &CIStr::new("test"), &CIStr::new("t_v6"))
        .await
        .err()
        .expect("t_v6 should fail with 1105");
    assert_err_1105(&err_v6, "t_v6");

    let err_nz = is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t_nonzero"),
        )
        .await
        .err()
        .expect("t_nonzero should fail with 1105");
    assert_err_1105(&err_nz, "future_feat");

    assert_err_1105(&domain.incompatible_table_error_by_id(111).unwrap(), "t_v6");

    // Simulate t_lazy updated in KV with non-zero unknown field while evicted from SIEVE cache.
    let t_lazy_bad_json =
        inject_json_field(&t_lazy.marshal_json().unwrap(), "future_map", "{\"a\":1}");
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            2,
            &[(
                2,
                "test",
                vec![(110, t_good_json.clone()), (113, t_lazy_bad_json)],
            )],
            &[],
            None,
        ),
    ));
    let snap2_is = is.clone_and_update_ts(ts2);
    let lazy_err = snap2_is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t_lazy"),
        )
        .await
        .err()
        .expect("t_lazy should fail with 1105");
    assert_err_1105(&lazy_err, "future_map");
    assert_eq!(unknown_metadata_get(UNKNOWN_META_TABLE), 3);

    // Clean diff drop of bad tables resets count back to 0.
    let ts3 = ts2 + (1 << 18);
    store.states.write().push((
        ts3,
        build_raw_snap(
            3,
            &[(2, "test", vec![(110, t_good_json)])],
            &[
                SchemaDiff {
                    version: 2,
                    type_: ActionDropTable,
                    schema_id: 2,
                    table_id: 111,
                    ..Default::default()
                },
                SchemaDiff {
                    version: 3,
                    type_: ActionDropTable,
                    schema_id: 2,
                    table_id: 112,
                    ..Default::default()
                },
            ],
            None,
        ),
    ));
    // Force full reload gap / tick clearing t_lazy too (v3 only has t_good).
    domain.mark_syncer_restarted();
    domain.reload().await.unwrap();
    assert_eq!(unknown_metadata_get(UNKNOWN_META_TABLE), 0);
    domain.close().await;
}

#[tokio::test]
async fn l4_core_systable_refusal_vs_unrelated_mysql_and_recovery() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t1 = table(110, "t1");
    let all_mysql = make_all_core_mysql_tables();
    let serialize_mysql = |tables: &[TableInfo]| -> Vec<(i64, String)> {
        tables
            .iter()
            .map(|t| (t.id, t.marshal_json().unwrap()))
            .collect()
    };

    let ts1 = now_ts();
    store.states.write().push((
        ts1,
        build_raw_snap(
            1,
            &[
                (1, "mysql", serialize_mysql(&all_mysql)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[create_diff(1, 110)],
            None,
        ),
    ));

    let etcd = LeaseMemEtcd::new();
    let server_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(31);
    let ddl_id = server_info.ddl_id.clone();
    let info_path = format!("/tidb/server/info/{ddl_id}");
    let syncer_path = format!("/tidb/ddl/all_schema_versions/{ddl_id}");
    let info = InfoSyncer::new_unregistered(
        server_info,
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
        None,
    );
    let syncer = Arc::new(
        new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, ddl_id)
            .with_runtime_handle(tokio::runtime::Handle::current()),
    );
    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = Arc::new(new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(50),
        Arc::clone(&guard),
    ));
    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            schema_syncer: Some(syncer),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    domain.start(&tokio::runtime::Handle::current()).unwrap();
    assert_eq!(unknown_metadata_get(UNKNOWN_META_SYSTABLE), 0);
    assert_eq!(unknown_metadata_get(UNKNOWN_META_TABLE), 0);

    // 1. Unrelated `mysql.stats_meta` (version=6) stays L3 table-isolated, NEVER L4 node refusal!
    let mut mysql_stats_v6 = all_mysql.clone();
    mysql_stats_v6.last_mut().unwrap().version = 6;
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            20000,
            &[
                (1, "mysql", serialize_mysql(&mysql_stats_v6)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));
    domain.reload().await.unwrap();
    assert!(!domain.is_node_refused());
    assert_eq!(unknown_metadata_get(UNKNOWN_META_SYSTABLE), 0);
    assert_eq!(unknown_metadata_get(UNKNOWN_META_TABLE), 1);

    // 2. Zero-value unknown field on `mysql.user` is tolerated (no L4 refusal).
    let mut mysql_user_zero = serialize_mysql(&all_mysql);
    mysql_user_zero[2].1 = inject_json_field(&mysql_user_zero[2].1, "future_zero_cfg", "{}");
    let ts3 = ts2 + (1 << 18);
    store.states.write().push((
        ts3,
        build_raw_snap(
            40000,
            &[
                (1, "mysql", mysql_user_zero),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));
    domain.reload().await.unwrap();
    assert!(!domain.is_node_refused());
    assert_eq!(unknown_metadata_get(UNKNOWN_META_SYSTABLE), 0);
    assert_eq!(unknown_metadata_get(UNKNOWN_META_TABLE), 0);

    // 3. Missing required column on `mysql.user` triggers L4 node refusal + dual lease revocation!
    let mut mysql_broken_user = all_mysql.clone();
    mysql_broken_user[2].columns = Some(vec![
        col(1, "Host", mysql::TypeVarchar),
        col(2, "User", mysql::TypeVarchar),
    ]);
    let ts4 = ts3 + (1 << 18);
    store.states.write().push((
        ts4,
        build_raw_snap(
            60000,
            &[
                (1, "mysql", serialize_mysql(&mysql_broken_user)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));
    etcd.put_raw("/tidb/ddl/global_schema_version", "60000");

    wait_until(Duration::from_secs(2), || {
        domain.is_node_refused()
            && !etcd.contains_key(&info_path)
            && !etcd.contains_key(&syncer_path)
    })
    .await;
    assert_eq!(unknown_metadata_get(UNKNOWN_META_SYSTABLE), 1);
    assert_err_1105(
        &domain.check_admission().unwrap_err(),
        "incompatible table metadata",
    );

    // 4. Restore valid `mysql.user`: background probe auto-recovers and re-registers BOTH leases.
    let ts5 = ts4 + (1 << 18);
    store.states.write().push((
        ts5,
        build_raw_snap(
            80000,
            &[
                (1, "mysql", serialize_mysql(&all_mysql)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));
    wait_until(Duration::from_secs(2), || {
        !domain.is_node_refused()
            && etcd.contains_key(&info_path)
            && etcd.contains_key(&syncer_path)
    })
    .await;
    assert_eq!(unknown_metadata_get(UNKNOWN_META_SYSTABLE), 0);
    assert!(domain.check_admission().is_ok());

    // 5. Incompatible column type on `mysql.tidb_mdl_info` triggers L4 refusal, restores cleanly.
    let mut mysql_bad_mdl = all_mysql.clone();
    mysql_bad_mdl[10].columns = Some(vec![
        col(1, "job_id", mysql::TypeVarchar),
        col(2, "version", mysql::TypeLonglong),
        col(3, "table_ids", mysql::TypeVarchar),
    ]);
    let ts6 = ts5 + (1 << 18);
    store.states.write().push((
        ts6,
        build_raw_snap(
            100000,
            &[
                (1, "mysql", serialize_mysql(&mysql_bad_mdl)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));
    assert!(domain.reload().await.is_err());
    assert!(domain.is_node_refused());
    assert_eq!(unknown_metadata_get(UNKNOWN_META_SYSTABLE), 1);

    let ts7 = ts6 + (1 << 18);
    store.states.write().push((
        ts7,
        build_raw_snap(
            120000,
            &[
                (1, "mysql", serialize_mysql(&all_mysql)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));
    wait_until(Duration::from_secs(2), || {
        !domain.is_node_refused()
            && etcd.contains_key(&info_path)
            && etcd.contains_key(&syncer_path)
    })
    .await;
    assert_eq!(unknown_metadata_get(UNKNOWN_META_SYSTABLE), 0);
    domain.close().await;
}
