//! Integration tests for D06.5 Part 2d 4-Layer Mixed-Cluster Rolling Upgrade Protection
//! (L1 warn-only baseline/peer, L2 unknown DDL diff + unified strict full reload + dual lease
//! revocation + self-heal recovery, L3 per-table isolation + SIEVE + zero-value tolerance, L4 core
//! system tables vs unrelated `mysql.*` tables).

#[allow(dead_code)]
mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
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
    UNKNOWN_META_TABLE,
};
use tidb_model::{
    ActionDropTable, ActionType, ColumnInfo, DBInfo, PartitionDefinition, PartitionInfo,
    SchemaDiff, StatePublic, TableInfo,
};
use tidb_parser::model::{CIStr, PartitionTypeRange};
use tidb_parser::types::FieldType;
use tidb_sessionctx::context::DomainAccessor;
use tokio::sync::{mpsc, watch};

/// Serializes metric-asserting and global-config-mutating integration tests inside this binary.
static METRIC_TEST_LOCK: LazyLock<tokio::sync::Mutex<()>> =
    LazyLock::new(|| tokio::sync::Mutex::new(()));

fn gather_unknown_metadata_gauge(kind: &str) -> i64 {
    let prefix = format!(r#"tidbrs_unknown_metadata{{kind="{kind}"}} "#);
    tidb_metrics::gather_text()
        .lines()
        .find_map(|line| {
            line.strip_prefix(&prefix)
                .and_then(|rest| rest.trim().parse::<i64>().ok())
        })
        .unwrap_or(0)
}

fn now_ts() -> u64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    ms << 18
}

/// Lease-aware in-memory [`EtcdBackend`] tracking leased keys, revocations, peer gets, and key watchers.
struct LeaseMemEtcd {
    kv: Mutex<BTreeMap<String, (String, Option<i64>)>>,
    put_keys: Mutex<Vec<String>>,
    next_lease: AtomicI64,
    sessions: Mutex<HashMap<i64, watch::Sender<bool>>>,
    revoked_leases: Mutex<Vec<i64>>,
    watches: Mutex<HashMap<String, Vec<mpsc::Sender<()>>>>,
    peer_info_gets: AtomicUsize,
    pause_next_revoke: AtomicBool,
    revoke_entered: tokio::sync::Notify,
    release_revoke: tokio::sync::Notify,
}

impl LeaseMemEtcd {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            kv: Mutex::new(BTreeMap::new()),
            put_keys: Mutex::new(Vec::new()),
            next_lease: AtomicI64::new(100),
            sessions: Mutex::new(HashMap::new()),
            revoked_leases: Mutex::new(Vec::new()),
            watches: Mutex::new(HashMap::new()),
            peer_info_gets: AtomicUsize::new(0),
            pause_next_revoke: AtomicBool::new(false),
            revoke_entered: tokio::sync::Notify::new(),
            release_revoke: tokio::sync::Notify::new(),
        })
    }

    fn peer_info_get_count(&self) -> usize {
        self.peer_info_gets.load(Ordering::Acquire)
    }

    fn contains_key(&self, key: &str) -> bool {
        self.kv.lock().contains_key(key)
    }

    fn clear_put_keys(&self) {
        self.put_keys.lock().clear();
    }

    fn put_keys(&self) -> Vec<String> {
        self.put_keys.lock().clone()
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
        if key.starts_with("/tidb/server/info") {
            self.peer_info_gets.fetch_add(1, Ordering::AcqRel);
        }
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
            self.put_keys.lock().push(k.clone());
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
            if self.pause_next_revoke.swap(false, Ordering::AcqRel) {
                let n = self.release_revoke.notified();
                tokio::pin!(n);
                n.as_mut().enable();
                self.revoke_entered.notify_waiters();
                n.await;
            }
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

static ENCODED_BOOTSTRAP_KEY: LazyLock<Vec<u8>> = LazyLock::new(|| {
    new_structure(Arc::new(RawSnap::empty()), b"m").encode_string_data_key(b"BootstrapKey")
});

static ENCODED_DBS_HASH_PREFIX: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let s = new_structure(Arc::new(RawSnap::empty()), b"m");
    let a = s.encode_hash_data_key(b"DBs", b"1");
    let b = s.encode_hash_data_key(b"DBs", b"2");
    a.iter()
        .zip(b.iter())
        .take_while(|(x, y)| x == y)
        .map(|(x, _)| *x)
        .collect()
});

#[derive(Default)]
struct RawStoreControl {
    fail_reads: AtomicBool,
    db_list_scans: AtomicUsize,
    bootstrap_gets: AtomicUsize,
}

/// Custom Snapshot backed by public `BTreeMap<Vec<u8>, Vec<u8>>` for arbitrary JSON/mysql DB states.
#[derive(Default)]
struct RawStore {
    states: parking_lot::RwLock<Vec<(u64, Arc<RawSnap>)>>,
    ctrl: Arc<RawStoreControl>,
}

struct RawSnap {
    pairs: BTreeMap<Vec<u8>, Vec<u8>>,
    ctrl: Arc<RawStoreControl>,
}

impl RawSnap {
    fn empty() -> Self {
        Self {
            pairs: BTreeMap::new(),
            ctrl: Arc::new(RawStoreControl::default()),
        }
    }

    fn with_ctrl(self: &Arc<Self>, ctrl: Arc<RawStoreControl>) -> Arc<Self> {
        Arc::new(Self {
            pairs: self.pairs.clone(),
            ctrl,
        })
    }
}

impl tidb_kv::kv::Getter for RawSnap {
    fn get<'a>(
        &'a self,
        _: &'a tidb_kv::Context,
        k: &'a tidb_kv::key::Key,
        _: &'a [tidb_kv::kv::GetOption],
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
        if self.ctrl.fail_reads.load(Ordering::Acquire) {
            return Box::pin(async {
                Err(tidb_base::errors::new("injected transient KV read error"))
            });
        }
        if k.0 == *ENCODED_BOOTSTRAP_KEY {
            self.ctrl.bootstrap_gets.fetch_add(1, Ordering::AcqRel);
        }
        let r = match self.pairs.get(&k.0) {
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
        if self.ctrl.fail_reads.load(Ordering::Acquire) {
            return Box::pin(async {
                Err(tidb_base::errors::new("injected transient KV iter error"))
            });
        }
        if k.0.starts_with(&ENCODED_DBS_HASH_PREFIX) {
            self.ctrl.db_list_scans.fetch_add(1, Ordering::AcqRel);
        }
        let pairs: Vec<_> = self
            .pairs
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
        let mut snap = Arc::new(RawSnap::empty()).with_ctrl(Arc::clone(&self.ctrl));
        for (ts, s) in self.states.read().iter() {
            if *ts <= ver.ver {
                snap = s.with_ctrl(Arc::clone(&self.ctrl));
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
    let s = new_structure(Arc::new(RawSnap::empty()), b"m");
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
    Arc::new(RawSnap {
        pairs,
        ctrl: Arc::new(RawStoreControl::default()),
    })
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
        Duration::from_millis(10),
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_BOOTSTRAP), 1);
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_PEER), 1);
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
    tokio::time::sleep(Duration::from_millis(15)).await;
    domain.reload().await.unwrap();
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_BOOTSTRAP), 1);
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
    tokio::time::sleep(Duration::from_millis(15)).await;
    domain.reload().await.unwrap();
    let _ = info.get_all_server_info().await.unwrap();
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_BOOTSTRAP), 0);
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_PEER), 0);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_DIFF), 0);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_DIFF), 1);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_DIFF), 0);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_DIFF), 0);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 1);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 0);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 2);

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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 3);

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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 0);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_SYSTABLE), 0);
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 0);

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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_SYSTABLE), 0);
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 1);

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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_SYSTABLE), 0);
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 0);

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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_SYSTABLE), 1);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_SYSTABLE), 0);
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_SYSTABLE), 1);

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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_SYSTABLE), 0);
    domain.close().await;
}

#[tokio::test]
async fn l1_checks_are_throttled_to_schema_lease() {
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
            Some(232),
        ),
    ));

    let etcd = LeaseMemEtcd::new();
    let local_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(12);
    let info = InfoSyncer::new_unregistered(
        local_info,
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
        None,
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

    // Domain::init did 1 peer read (`get_all_server_info`) + 1 initial reload (`BootstrapKey`).
    for i in 2..=5 {
        let ts_next = ts1 + (i as u64 * (1 << 18));
        store.states.write().push((
            ts_next,
            build_raw_snap(
                i as i64,
                &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
                &[],
                Some(233),
            ),
        ));
        domain.reload().await.unwrap();
    }
    assert_eq!(store.ctrl.bootstrap_gets.load(Ordering::Acquire), 1);
    assert_eq!(etcd.peer_info_get_count(), 1);
    domain.close().await;
}

#[tokio::test]
async fn exact_1105_messages_match_spec_templates() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());

    let t_ok = table(110, "t_ok");
    let mut t_v6 = table(111, "T_Ver6");
    t_v6.version = 6;
    let t_json_nz = table(112, "T_JsonNz");
    let t_json_nz_raw =
        inject_json_field(&t_json_nz.marshal_json().unwrap(), "future_feat", "true");
    let mut mysql_tables = make_all_core_mysql_tables();
    let serialize_mysql = |tables: &[TableInfo]| -> Vec<(i64, String)> {
        tables
            .iter()
            .map(|t| (t.id, t.marshal_json().unwrap()))
            .collect()
    };

    // 1. L3 templates: `version > 5` and v5 strict-JSON unknown non-zero field on mixed-case names.
    let ts1 = now_ts();
    store.states.write().push((
        ts1,
        build_raw_snap(
            1,
            &[
                (1, "mysql", serialize_mysql(&mysql_tables)),
                (
                    2,
                    "Mixed_DB",
                    vec![
                        (110, t_ok.marshal_json().unwrap()),
                        (111, t_v6.marshal_json().unwrap()),
                        (112, t_json_nz_raw),
                    ],
                ),
            ],
            &[create_diff(1, 110)],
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
    let is = domain.info_schema().unwrap();

    let assert_exact_1105 = |err: &Error, expected: &str| {
        assert!(is_incompatible_metadata(err), "not incompat: {err}");
        let sql = tidb_base::terror::to_sql_error(err);
        assert_eq!(sql.code, 1105);
        assert_eq!(String::from_utf8_lossy(&sql.message), expected);
    };

    let err_v6 = is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("Mixed_DB"),
            &CIStr::new("T_Ver6"),
        )
        .await
        .err()
        .expect("T_Ver6 should return 1105");
    assert_exact_1105(
        &err_v6,
        "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for Mixed_DB.T_Ver6 (version 6)",
    );

    let err_nz = is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("Mixed_DB"),
            &CIStr::new("T_JsonNz"),
        )
        .await
        .err()
        .expect("T_JsonNz should return 1105");
    assert_exact_1105(
        &err_nz,
        "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for Mixed_DB.T_JsonNz: unknown non-zero metadata field(s): future_feat",
    );

    // 2. L2 template: unknown DDL schema diff type 250 with uncompatible table in KV.
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            2,
            &[(2, "Mixed_DB", vec![(111, t_v6.marshal_json().unwrap())])],
            &[SchemaDiff {
                version: 2,
                type_: ActionType(250),
                schema_id: 2,
                table_id: 111,
                ..Default::default()
            }],
            None,
        ),
    ));
    let l2_err = domain.reload().await.err().expect("L2 should refuse");
    assert_exact_1105(
        &l2_err,
        "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: unknown schema diff type 250",
    );

    // 3. L4 templates: `mysql.user` (version 6) and `mysql.tidb_mdl_info` missing required column.
    let guard_l4 = Arc::new(tidb_domain::UpgradeGuard::new());
    let store_l4 = Arc::new(RawStore::default());
    let mut mysql_user_v6 = mysql_tables.clone();
    mysql_user_v6[2].version = 6;
    store_l4.states.write().push((
        ts1,
        build_raw_snap(
            1,
            &[(1, "mysql", serialize_mysql(&mysql_user_v6))],
            &[],
            None,
        ),
    ));
    let domain_l4 = new_domain_with_lease_and_guard(
        Arc::clone(&store_l4) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::clone(&guard_l4),
    );
    let err_user_v6 = domain_l4
        .reload()
        .await
        .err()
        .expect("mysql.user v6 refuses");
    assert_exact_1105(
        &err_user_v6,
        "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for mysql.user (version 6)",
    );

    mysql_tables[10].columns = Some(vec![
        col(1, "job_id", mysql::TypeLonglong),
        col(2, "version", mysql::TypeLonglong),
    ]);
    let guard_mdl = Arc::new(tidb_domain::UpgradeGuard::new());
    let store_mdl = Arc::new(RawStore::default());
    store_mdl.states.write().push((
        ts1,
        build_raw_snap(
            1,
            &[(1, "mysql", serialize_mysql(&mysql_tables))],
            &[],
            None,
        ),
    ));
    let domain_mdl = new_domain_with_lease_and_guard(
        Arc::clone(&store_mdl) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::clone(&guard_mdl),
    );
    let err_mdl_col = domain_mdl
        .reload()
        .await
        .err()
        .expect("mdl missing column refuses");
    assert_exact_1105(
        &err_mdl_col,
        "tidb-rs v8.5.8 cannot read metadata written by a newer TiDB: incompatible table metadata for mysql.tidb_mdl_info: required column 'table_ids' missing",
    );

    domain.close().await;
    domain_l4.close().await;
    domain_mdl.close().await;
}

#[tokio::test]
async fn snapshot_load_isolates_bad_table_and_preserves_live_gauge() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());

    let t_good = table(110, "t_good");
    let mut t_snap_bad = TableInfo {
        id: 111,
        name: CIStr::new("T_SnapBad"),
        columns: Some(vec![col(1, "id", mysql::TypeLonglong)]),
        state: StatePublic,
        version: 6,
        max_column_id: 1,
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`id`".to_owned(),
            enable: true,
            definitions: Some(vec![PartitionDefinition {
                id: 1001,
                name: CIStr::new("p0"),
                less_than: Some(vec!["MAXVALUE".to_owned()]),
                ..Default::default()
            }]),
            num: 1,
            ..Default::default()
        })),
        ..Default::default()
    };
    t_snap_bad.version = 6;
    let mut t_bad1 = table(112, "t_bad1");
    t_bad1.version = 6;
    let mut t_bad2 = table(113, "t_bad2");
    t_bad2.version = 6;

    let ts0 = now_ts();
    let ts1 = ts0 + (1 << 18);
    store.states.write().push((
        ts0,
        build_raw_snap(
            1,
            &[(
                2,
                "test",
                vec![
                    (110, t_good.marshal_json().unwrap()),
                    (111, t_snap_bad.marshal_json().unwrap()),
                ],
            )],
            &[],
            None,
        ),
    ));
    store.states.write().push((
        ts1,
        build_raw_snap(
            2,
            &[(
                2,
                "test",
                vec![
                    (110, t_good.marshal_json().unwrap()),
                    (112, t_bad1.marshal_json().unwrap()),
                    (113, t_bad2.marshal_json().unwrap()),
                ],
            )],
            &[],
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 2);

    // Historical snapshot with unrelated incompatible must-load table `T_SnapBad`:
    // succeeds for unrelated tables, isolates `T_SnapBad` with 1105, and never clobbers live gauge.
    let snap_is = domain
        .get_snapshot_info_schema(ts0)
        .await
        .expect("snapshot load must isolate bad must-load table");
    assert!(
        snap_is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("test"),
                &CIStr::new("t_good")
            )
            .await
            .is_ok()
    );
    let snap_err = snap_is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t_snapbad"),
        )
        .await
        .err()
        .expect("T_SnapBad must return 1105 in snapshot");
    assert_err_1105(
        &snap_err,
        "incompatible table metadata for test.T_SnapBad (version 6)",
    );
    assert_eq!(
        gather_unknown_metadata_gauge(UNKNOWN_META_TABLE),
        2,
        "throwaway snapshot Data must not overwrite live table gauge"
    );
    domain.close().await;
}

#[tokio::test]
async fn force_strict_full_reload_restored_on_transient_error() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t_good = table(110, "t_good");
    let mut t_bad = table(111, "t_bad");
    t_bad.version = 6;

    let ts1 = now_ts();
    store.states.write().push((
        ts1,
        build_raw_snap(
            100,
            &[(2, "test", vec![(110, t_good.marshal_json().unwrap())])],
            &[],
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 0);

    // Same schema version 100 now carries `t_bad`; mark_syncer_restarted requests strict reload,
    // then a transient KV read error interrupts that attempt.
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            100,
            &[(
                2,
                "test",
                vec![
                    (110, t_good.marshal_json().unwrap()),
                    (111, t_bad.marshal_json().unwrap()),
                ],
            )],
            &[],
            None,
        ),
    ));
    domain.mark_syncer_restarted();
    store.ctrl.fail_reads.store(true, Ordering::Release);
    let err = domain.reload().await.err().expect("transient read fails");
    assert!(!is_incompatible_metadata(&err));

    // Next retry after KV recovers MUST still perform strict full reload (not hit cache on v100).
    store.ctrl.fail_reads.store(false, Ordering::Release);
    domain.reload().await.unwrap();
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 1);
    let bad_err = domain
        .info_schema()
        .unwrap()
        .table_by_name(Ctx::background(), &CIStr::new("test"), &CIStr::new("t_bad"))
        .await
        .err()
        .expect("t_bad must be detected after force_strict_full_reload restoration");
    assert_err_1105(&bad_err, "t_bad");
    domain.close().await;
}

#[tokio::test]
async fn domain_init_enters_refused_mode_on_l4_failure_and_recovers() {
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

    let mut bad_mysql = all_mysql.clone();
    bad_mysql[2].version = 6;
    let ts1 = now_ts();
    store.states.write().push((
        ts1,
        build_raw_snap(
            1,
            &[
                (1, "mysql", serialize_mysql(&bad_mysql)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));

    let etcd = LeaseMemEtcd::new();
    let server_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(41);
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
        Duration::from_millis(40),
        Arc::clone(&guard),
    ));

    // Domain::init MUST enter refused mode cleanly on L4 failure instead of returning Err.
    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            schema_syncer: Some(syncer),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .expect("Domain::init must enter refused mode instead of failing startup");
    assert!(domain.is_node_refused());
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_SYSTABLE), 1);
    assert_err_1105(
        &domain.check_admission().unwrap_err(),
        "mysql.user (version 6)",
    );
    assert!(!etcd.contains_key(&info_path));
    assert!(!etcd.contains_key(&syncer_path));

    domain.start(&tokio::runtime::Handle::current()).unwrap();
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            2,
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
    assert!(
        domain
            .info_schema()
            .unwrap()
            .table_by_name(Ctx::background(), &CIStr::new("test"), &CIStr::new("t1"))
            .await
            .is_ok()
    );
    domain.close().await;

    // Non-metadata startup errors (e.g. transient KV error) MUST still fail Domain::init.
    let err_store = Arc::new(RawStore::default());
    err_store.ctrl.fail_reads.store(true, Ordering::Release);
    let err_domain = new_domain_with_lease_and_guard(
        Arc::clone(&err_store) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::new(tidb_domain::UpgradeGuard::new()),
    );
    assert!(
        err_domain
            .init(DomainInitConfig {
                skip_register_to_dashboard: true,
                ..Default::default()
            })
            .await
            .is_err()
    );
    err_domain.close().await;
}

#[tokio::test]
async fn domain_refusal_backoff_and_single_revoke_per_generation() {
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
    let server_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(51);
    let ddl_id = server_info.ddl_id.clone();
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
        Duration::from_millis(80),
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

    // Part A: SysVar-only refusal MUST pause schema probes completely (`needs_schema_recovery_probe() == false`)
    // and revoke etcd leases only ONCE for the refusal generation.
    etcd.clear_revoked_leases();
    let scans_before_sysvar = store.ctrl.db_list_scans.load(Ordering::Acquire);
    guard.trigger_systable_refusal(
        tidb_domain::SystableSource::SysVar,
        "mysql",
        "global_variables",
        1,
        6,
        "",
    );
    wait_until(Duration::from_secs(1), || etcd.revoked_leases().len() == 2).await;
    tokio::time::sleep(Duration::from_millis(260)).await;
    assert_eq!(
        etcd.revoked_leases().len(),
        2,
        "must revoke InfoSyncer + SchemaSyncer once per refusal generation"
    );
    assert_eq!(
        store.ctrl.db_list_scans.load(Ordering::Acquire),
        scans_before_sysvar,
        "SysVar-only refusal must not run strict full schema scans"
    );
    guard.clear_systable_refusal(tidb_domain::SystableSource::SysVar);
    wait_until(Duration::from_secs(1), || {
        !domain.is_node_refused() && etcd.contains_key(&syncer_path)
    })
    .await;

    // Part B: L2 refusal triggers backoff starting at schema_lease (80ms -> 160ms -> 320ms)
    // instead of busy-spinning, and revokes leases only once for that refusal generation.
    let mut t_v6 = table(111, "t_v6");
    t_v6.version = 6;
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
                    (111, t_v6.marshal_json().unwrap()),
                ],
            )],
            &[d1, d_unknown],
            None,
        ),
    ));
    etcd.clear_revoked_leases();
    etcd.put_raw("/tidb/ddl/global_schema_version", "2");
    wait_until(Duration::from_secs(1), || {
        domain.is_node_refused() && etcd.revoked_leases().len() == 2
    })
    .await;

    let scans_at_refusal = store.ctrl.db_list_scans.load(Ordering::Acquire);
    tokio::time::sleep(Duration::from_millis(280)).await;
    let scans_during_refusal = store.ctrl.db_list_scans.load(Ordering::Acquire) - scans_at_refusal;
    assert_eq!(
        etcd.revoked_leases().len(),
        2,
        "active L2 refusal must not repeatedly revoke/delete etcd leases"
    );
    assert!(
        (1..=4).contains(&scans_during_refusal),
        "expected low-frequency exponential backoff probes (1..=4 in 280ms with 80ms lease), got {scans_during_refusal}"
    );
    domain.close().await;
}

#[test]
fn real_v858_all_core_systables_strict_decode_and_schema_validate() {
    let base = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../model/tests/vectors/v8.5.8/real_tableinfo"
    );
    let fixtures = [
        "mysql_global_variables.json",
        "mysql_tidb.json",
        "mysql_user.json",
        "mysql_db.json",
        "mysql_tables_priv.json",
        "mysql_columns_priv.json",
        "mysql_global_priv.json",
        "mysql_role_edges.json",
        "mysql_default_roles.json",
        "mysql_global_grants.json",
        "mysql_tidb_mdl_info.json",
    ];
    for file in fixtures {
        let path = format!("{base}/{file}");
        let raw = std::fs::read(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
        let mut tbl = TableInfo::default();
        let warns = tbl
            .unmarshal_json_strict(&raw)
            .unwrap_or_else(|e| panic!("{file} strict decode failed: {e}"));
        assert!(
            warns.is_empty(),
            "{file} emitted unexpected unknown-zero warnings: {warns:?}"
        );
        tidb_domain::validate_core_systable_schema(&tbl)
            .unwrap_or_else(|e| panic!("{file} schema validation failed: {e}"));
    }
}

#[tokio::test]
async fn domain_init_standalone_server_id_respects_enable_global_kill() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let prev = tidb_base::config::get_global_config().enable_global_kill;
    struct RestoreGlobalKill(bool);
    impl Drop for RestoreGlobalKill {
        fn drop(&mut self) {
            tidb_base::config::update_global_config(|c| c.enable_global_kill = self.0);
        }
    }
    let _restore = RestoreGlobalKill(prev);

    let store = Arc::new(RawStore::default());
    let t1 = table(110, "t1");
    store.states.write().push((
        now_ts(),
        build_raw_snap(
            1,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[],
            None,
        ),
    ));

    tidb_base::config::update_global_config(|c| c.enable_global_kill = false);
    let d_disabled = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::new(tidb_domain::UpgradeGuard::new()),
    );
    d_disabled
        .init(DomainInitConfig {
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(d_disabled.server_id(), 0);
    d_disabled.close().await;

    tidb_base::config::update_global_config(|c| c.enable_global_kill = true);
    let d_enabled = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::new(tidb_domain::UpgradeGuard::new()),
    );
    d_enabled
        .init(DomainInitConfig {
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(d_enabled.server_id(), 1);
    d_enabled.close().await;

    let info = InfoSyncer::new_unregistered(
        ServerInfo::new("127.0.0.1".into(), 4000, 10080),
        None,
        None,
        None,
    );
    let d_with_info = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::new(tidb_domain::UpgradeGuard::new()),
    );
    d_with_info
        .init(DomainInitConfig {
            info_syncer: Some(info),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(d_with_info.server_id(), 0);
    d_with_info.close().await;
}

#[tokio::test]
async fn domain_load_schema_loop_recovers_immediately_when_sysvar_clears_during_blocked_revoke() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t1 = table(110, "t1");
    let t2 = table(111, "t2");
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
    let server_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(61);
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

    // 30s schema_lease (`probe_max` = 60s, tick = 15s): without `enable()` + pre-check
    // `continue`, clearing SysVar while `revoke_lease` is paused would park for up to 60s.
    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = Arc::new(new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(30),
        Arc::clone(&guard),
    ));
    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            schema_syncer: Some(Arc::clone(&syncer) as Arc<dyn tidb_domain::SchemaSyncer>),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    domain.start(&tokio::runtime::Handle::current()).unwrap();
    assert!(domain.schema_validator().is_started());
    assert!(etcd.contains_key(&info_path) && etcd.contains_key(&syncer_path));

    // Pause inside `revoke_lease`, then trigger SysVar refusal.
    let revoke_entered = etcd.revoke_entered.notified();
    tokio::pin!(revoke_entered);
    revoke_entered.as_mut().enable();
    etcd.pause_next_revoke.store(true, Ordering::Release);

    guard.trigger_systable_refusal(
        tidb_domain::SystableSource::SysVar,
        "mysql",
        "global_variables",
        1,
        6,
        "",
    );
    tokio::time::timeout(Duration::from_secs(2), revoke_entered)
        .await
        .expect("Domain loop must enter revoke_lease");

    // Advance store to schema v2 and clear SysVar while `revoke_lease` is still blocked.
    let d2 = create_diff(2, 111);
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
                    (111, t2.marshal_json().unwrap()),
                ],
            )],
            &[d1, d2],
            None,
        ),
    ));
    guard.clear_systable_refusal(tidb_domain::SystableSource::SysVar);
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Release revoke -> Domain loops must wake immediately (well under 15s tick / 60s probe_max),
    // re-register both etcd leases, restart schema_validator, and reload schema v2.
    etcd.release_revoke.notify_waiters();
    wait_until(Duration::from_secs(2), || {
        !domain.is_node_refused()
            && !domain.is_sessions_revoked_by_refusal()
            && domain.schema_validator().is_started()
            && etcd.contains_key(&info_path)
            && etcd.contains_key(&syncer_path)
            && domain
                .info_schema()
                .is_some_and(|is| is.schema_meta_version() == 2)
    })
    .await;

    domain.close().await;
}

#[tokio::test]
async fn domain_info_syncer_keeper_recovers_immediately_when_sysvar_clears_during_blocked_revoke() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t1 = table(110, "t1");
    store.states.write().push((
        now_ts(),
        build_raw_snap(
            1,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[],
            None,
        ),
    ));

    let etcd = LeaseMemEtcd::new();
    let server_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(62);
    let info_path = format!("/tidb/server/info/{}", server_info.ddl_id);
    let info = InfoSyncer::new_unregistered(
        server_info,
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
        None,
    );

    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = Arc::new(new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(30),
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
    // Only `info_syncer_keeper` runs (`schema_syncer` is None).
    domain.start(&tokio::runtime::Handle::current()).unwrap();
    assert!(etcd.contains_key(&info_path));

    let revoke_entered = etcd.revoke_entered.notified();
    tokio::pin!(revoke_entered);
    revoke_entered.as_mut().enable();
    etcd.pause_next_revoke.store(true, Ordering::Release);

    guard.trigger_systable_refusal(
        tidb_domain::SystableSource::SysVar,
        "mysql",
        "global_variables",
        1,
        6,
        "",
    );
    tokio::time::timeout(Duration::from_secs(2), revoke_entered)
        .await
        .expect("info_syncer_keeper must enter revoke_lease");

    guard.clear_systable_refusal(tidb_domain::SystableSource::SysVar);
    tokio::time::sleep(Duration::from_millis(20)).await;
    etcd.release_revoke.notify_waiters();

    wait_until(Duration::from_secs(2), || {
        !domain.is_node_refused() && !*info.done().borrow() && etcd.contains_key(&info_path)
    })
    .await;
    domain.close().await;
}

struct PausingSchemaSyncer {
    inner: Arc<dyn tidb_domain::SchemaSyncer>,
    pause_next_restart: AtomicBool,
    restart_entered: tokio::sync::Notify,
    release_restart: tokio::sync::Notify,
}

impl tidb_domain::SchemaSyncer for PausingSchemaSyncer {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        self.inner.init()
    }
    fn recv_global_version(&self) -> BoxFuture<'_, tidb_domain::GlobalVersionEvent> {
        self.inner.recv_global_version()
    }
    fn watch_global_schema_ver(&self) {
        self.inner.watch_global_schema_ver();
    }
    fn update_self_version(&self, job_id: i64, version: i64) -> BoxFuture<'_, Result<(), Error>> {
        self.inner.update_self_version(job_id, version)
    }
    fn done(&self) -> watch::Receiver<bool> {
        self.inner.done()
    }
    fn restart(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            if self.pause_next_restart.swap(false, Ordering::AcqRel) {
                let n = self.release_restart.notified();
                tokio::pin!(n);
                n.as_mut().enable();
                self.restart_entered.notify_waiters();
                n.await;
            }
            self.inner.restart().await
        })
    }
    fn remove_self_version_path(&self) -> BoxFuture<'_, Result<(), Error>> {
        self.inner.remove_self_version_path()
    }
    fn revoke_session(&self) -> BoxFuture<'_, ()> {
        self.inner.revoke_session()
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        self.inner.close()
    }
}

#[tokio::test]
async fn domain_recover_vs_revoke_race_never_leaves_refused_node_registered() {
    use tidb_domain::SchemaSyncer as _;

    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t1 = table(110, "t1");
    store.states.write().push((
        now_ts(),
        build_raw_snap(
            1,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[create_diff(1, 110)],
            None,
        ),
    ));

    let etcd = LeaseMemEtcd::new();
    let server_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(63);
    let ddl_id = server_info.ddl_id.clone();
    let info_path = format!("/tidb/server/info/{ddl_id}");
    let syncer_path = format!("/tidb/ddl/all_schema_versions/{ddl_id}");
    let info = InfoSyncer::new_unregistered(
        server_info,
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
        None,
    );
    let inner_syncer = Arc::new(
        new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, ddl_id)
            .with_runtime_handle(tokio::runtime::Handle::current()),
    );
    let pausing_syncer = Arc::new(PausingSchemaSyncer {
        inner: inner_syncer,
        pause_next_restart: AtomicBool::new(false),
        restart_entered: tokio::sync::Notify::new(),
        release_restart: tokio::sync::Notify::new(),
    });

    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = Arc::new(new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(30),
        Arc::clone(&guard),
    ));
    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            schema_syncer: Some(Arc::clone(&pausing_syncer) as Arc<dyn tidb_domain::SchemaSyncer>),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    domain.start(&tokio::runtime::Handle::current()).unwrap();

    // Generation 1 refusal: revoke both leases and stop schema_validator.
    guard.trigger_systable_refusal(
        tidb_domain::SystableSource::SysVar,
        "mysql",
        "global_variables",
        1,
        6,
        "",
    );
    wait_until(Duration::from_secs(2), || {
        domain.is_sessions_revoked_by_refusal()
            && !domain.schema_validator().is_started()
            && !etcd.contains_key(&info_path)
            && !etcd.contains_key(&syncer_path)
    })
    .await;

    // Arm pause inside `syncer.restart()`, then clear gen 1 refusal to trigger `recover_sessions_after_refusal`.
    let restart_entered = pausing_syncer.restart_entered.notified();
    tokio::pin!(restart_entered);
    restart_entered.as_mut().enable();
    pausing_syncer
        .pause_next_restart
        .store(true, Ordering::Release);
    guard.clear_systable_refusal(tidb_domain::SystableSource::SysVar);

    tokio::time::timeout(Duration::from_secs(2), restart_entered)
        .await
        .expect("recover_sessions_after_refusal must pause inside syncer.restart()");

    // While `recover_sessions_after_refusal` is paused inside `syncer.restart()`, fire refusal gen N+1
    // AND concurrently call `revoke_sessions_for_refusal()` (as the reload loop would do).
    guard.trigger_systable_refusal(
        tidb_domain::SystableSource::Privilege,
        "mysql",
        "user",
        3,
        6,
        "",
    );
    let rev_domain = Arc::clone(&domain);
    let revoke_handle = tokio::spawn(async move {
        rev_domain.revoke_sessions_for_refusal().await;
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !revoke_handle.is_finished(),
        "concurrent revoke_sessions_for_refusal must wait on session_lifecycle_lock"
    );

    // Release `syncer.restart()`: end-of-recover re-check MUST immediately revoke before releasing
    // the lock so the node never stays refused-yet-registered.
    pausing_syncer.release_restart.notify_waiters();
    tokio::time::timeout(Duration::from_secs(2), revoke_handle)
        .await
        .expect("concurrent revoke must finish")
        .expect("concurrent revoke must not panic");

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(domain.is_node_refused());
    assert!(
        domain.is_sessions_revoked_by_refusal(),
        "sessions_revoked_by_refusal must remain true when refused mid-recover"
    );
    assert!(
        !domain.schema_validator().is_started(),
        "schema_validator must be stopped when refused mid-recover"
    );
    assert!(*pausing_syncer.done().borrow());
    assert!(*info.done().borrow());
    assert!(!etcd.contains_key(&info_path));
    assert!(!etcd.contains_key(&syncer_path));

    domain.close().await;
}

#[tokio::test]
async fn l4_validated_mdl_refusal_clears_only_after_tidb_mdl_info_and_strict_load_succeed() {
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

    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(60),
        Arc::clone(&guard),
    );
    domain.reload().await.unwrap();

    // Activate `SystableSource::Mdl` refusal.
    guard.trigger_systable_refusal(
        tidb_domain::SystableSource::Mdl,
        "mysql",
        "tidb_mdl_info",
        11,
        5,
        "required column 'table_ids' missing",
    );
    assert!(guard.has_mdl_refusal());

    // 1. If `mysql.tidb_mdl_info` is absent from KV (`validated_mdl == false`), even a clean
    // strict full load MUST NOT clear `Mdl`.
    let mysql_without_mdl: Vec<TableInfo> = all_mysql
        .iter()
        .filter(|t| t.name.l != "tidb_mdl_info")
        .cloned()
        .collect();
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            2,
            &[
                (1, "mysql", serialize_mysql(&mysql_without_mdl)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));
    domain.reload().await.unwrap();
    assert!(
        guard.has_mdl_refusal(),
        "Mdl refusal must not clear when mysql.tidb_mdl_info was not validated"
    );

    // 2. If `mysql.tidb_mdl_info` is valid again, but strict full load fails (broken `mysql.user`),
    // `Mdl` MUST still stay refused.
    let mut broken_user = all_mysql.clone();
    broken_user[2].columns = Some(vec![
        col(1, "Host", mysql::TypeVarchar),
        col(2, "User", mysql::TypeVarchar),
    ]);
    let ts3 = ts2 + (1 << 18);
    store.states.write().push((
        ts3,
        build_raw_snap(
            3,
            &[
                (1, "mysql", serialize_mysql(&broken_user)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));
    assert!(domain.reload().await.is_err());
    assert!(guard.has_mdl_refusal());

    // 3. Even once `mysql.user` is repaired in KV, a transient KV failure prevents full strict load,
    // keeping `Mdl` refused.
    let ts4 = ts3 + (1 << 18);
    store.states.write().push((
        ts4,
        build_raw_snap(
            4,
            &[
                (1, "mysql", serialize_mysql(&all_mysql)),
                (2, "test", vec![(110, t1.marshal_json().unwrap())]),
            ],
            &[],
            None,
        ),
    ));
    store.ctrl.fail_reads.store(true, Ordering::Release);
    assert!(domain.reload().await.is_err());
    assert!(guard.has_mdl_refusal());

    // 4. Once BOTH `mysql.tidb_mdl_info` passes `validate_core_systable_schema` AND full strict load
    // succeeds cleanly, `Domain::reload_at` clears `Mdl` (and `Schema`) refusal automatically.
    store.ctrl.fail_reads.store(false, Ordering::Release);
    domain.reload().await.unwrap();
    assert!(!guard.has_mdl_refusal());
    assert!(!domain.is_node_refused());
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_SYSTABLE), 0);

    domain.close().await;
}

#[tokio::test]
async fn force_strict_full_reload_preserved_on_transient_error_during_sysvar_refusal() {
    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t_good = table(110, "t_good");
    let mut t_bad = table(111, "t_bad");
    t_bad.version = 6;

    let ts1 = now_ts();
    store.states.write().push((
        ts1,
        build_raw_snap(
            100,
            &[(2, "test", vec![(110, t_good.marshal_json().unwrap())])],
            &[],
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
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 0);

    // Activate SysVar-only refusal, then call mark_syncer_restarted() and fail transiently.
    guard.trigger_systable_refusal(
        tidb_domain::SystableSource::SysVar,
        "mysql",
        "global_variables",
        1,
        6,
        "",
    );
    let ts2 = ts1 + (1 << 18);
    store.states.write().push((
        ts2,
        build_raw_snap(
            100,
            &[(
                2,
                "test",
                vec![
                    (110, t_good.marshal_json().unwrap()),
                    (111, t_bad.marshal_json().unwrap()),
                ],
            )],
            &[],
            None,
        ),
    ));
    domain.mark_syncer_restarted();
    store.ctrl.fail_reads.store(true, Ordering::Release);
    let err = domain.reload().await.err().expect("transient read fails");
    assert!(!is_incompatible_metadata(&err));

    // Once transient error and SysVar refusal clear, reload at the same version 100 MUST still
    // run strict full reload and isolate `t_bad` (flag was not dropped while refused).
    store.ctrl.fail_reads.store(false, Ordering::Release);
    guard.clear_systable_refusal(tidb_domain::SystableSource::SysVar);
    domain.reload().await.unwrap();
    assert_eq!(gather_unknown_metadata_gauge(UNKNOWN_META_TABLE), 1);
    let bad_err = domain
        .info_schema()
        .unwrap()
        .table_by_name(Ctx::background(), &CIStr::new("test"), &CIStr::new("t_bad"))
        .await
        .err()
        .expect("t_bad must be isolated after force_strict_full_reload survived SysVar refusal");
    assert_err_1105(&bad_err, "t_bad");
    domain.close().await;
}

#[tokio::test]
async fn info_syncer_keeper_skips_republish_while_sessions_revoked_by_refusal() {
    use tidb_domain::SchemaSyncer as _;

    let _lock = METRIC_TEST_LOCK.lock().await;
    let store = Arc::new(RawStore::default());
    let t1 = table(110, "t1");
    store.states.write().push((
        now_ts(),
        build_raw_snap(
            1,
            &[(2, "test", vec![(110, t1.marshal_json().unwrap())])],
            &[create_diff(1, 110)],
            None,
        ),
    ));

    let etcd = LeaseMemEtcd::new();
    let server_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080).with_server_id(64);
    let ddl_id = server_info.ddl_id.clone();
    let info_path = format!("/tidb/server/info/{ddl_id}");
    let syncer_path = format!("/tidb/ddl/all_schema_versions/{ddl_id}");
    let info = InfoSyncer::new_unregistered(
        server_info,
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
        None,
    );
    let inner_syncer = Arc::new(
        new_etcd_syncer(Arc::clone(&etcd) as Arc<dyn EtcdBackend>, ddl_id)
            .with_runtime_handle(tokio::runtime::Handle::current()),
    );
    let pausing_syncer = Arc::new(PausingSchemaSyncer {
        inner: inner_syncer,
        pause_next_restart: AtomicBool::new(false),
        restart_entered: tokio::sync::Notify::new(),
        release_restart: tokio::sync::Notify::new(),
    });

    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    let domain = Arc::new(new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(30),
        Arc::clone(&guard),
    ));
    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            schema_syncer: Some(Arc::clone(&pausing_syncer) as Arc<dyn tidb_domain::SchemaSyncer>),
            skip_register_to_dashboard: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(etcd.contains_key(&info_path));
    assert!(etcd.contains_key(&syncer_path));

    // Start only `info_syncer_keeper` first so we can verify deterministically that it does not
    // race ahead to republish `/tidb/server/info` before `load_schema_in_loop` restores `SchemaSyncer`.
    domain.start_info_syncer_keeper(&tokio::runtime::Handle::current());
    etcd.clear_put_keys();

    guard.trigger_systable_refusal(
        tidb_domain::SystableSource::SysVar,
        "mysql",
        "global_variables",
        1,
        6,
        "",
    );
    wait_until(Duration::from_secs(2), || {
        domain.is_sessions_revoked_by_refusal()
            && *info.done().borrow()
            && *pausing_syncer.done().borrow()
            && !etcd.contains_key(&info_path)
            && !etcd.contains_key(&syncer_path)
    })
    .await;

    // Clear refusal while `sessions_revoked_by_refusal` is still true and `load_schema_in_loop`
    // has not run `recover_sessions_after_refusal` yet. Even across >200ms keeper wait ticks,
    // `/tidb/server/info` MUST NOT be republished ahead of `/tidb/ddl/all_schema_versions`.
    guard.clear_systable_refusal(tidb_domain::SystableSource::SysVar);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(domain.is_sessions_revoked_by_refusal());
    assert!(!etcd.contains_key(&info_path));
    assert!(!etcd.contains_key(&syncer_path));
    assert!(etcd.put_keys().is_empty());

    // Now start `load_schema_in_loop` with `SchemaSyncer::restart()` paused before restoring
    // `/tidb/ddl/all_schema_versions`; `info_syncer_keeper` must stay quiescent until recovery completes.
    let restart_entered = pausing_syncer.restart_entered.notified();
    tokio::pin!(restart_entered);
    restart_entered.as_mut().enable();
    pausing_syncer
        .pause_next_restart
        .store(true, Ordering::Release);
    domain.start_load_schema_loop(&tokio::runtime::Handle::current());
    tokio::time::timeout(Duration::from_secs(2), restart_entered)
        .await
        .expect("recover_sessions_after_refusal must reach SchemaSyncer::restart");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(domain.is_sessions_revoked_by_refusal());
    assert!(!etcd.contains_key(&info_path));
    assert!(!etcd.contains_key(&syncer_path));

    // Release `SchemaSyncer::restart()` -> `recover_sessions_after_refusal` restores `SchemaSyncer`
    // before `InfoSyncer` and wakes `info_syncer_keeper` without hot-looping.
    pausing_syncer.release_restart.notify_waiters();
    wait_until(Duration::from_secs(2), || {
        !domain.is_sessions_revoked_by_refusal()
            && !*info.done().borrow()
            && !*pausing_syncer.done().borrow()
            && etcd.contains_key(&syncer_path)
            && etcd.contains_key(&info_path)
    })
    .await;

    let keys = etcd.put_keys();
    let syncer_pos = keys
        .iter()
        .position(|k| k == &syncer_path)
        .expect("syncer path must be restored after refusal");
    let info_pos = keys
        .iter()
        .position(|k| k == &info_path)
        .expect("info path must be restored after refusal");
    assert!(
        syncer_pos < info_pos,
        "SchemaSyncer ({syncer_path}) must be registered before InfoSyncer ({info_path}); puts={keys:?}"
    );

    domain.close().await;
}
