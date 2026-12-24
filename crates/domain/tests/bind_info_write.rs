//! Control-plane pessimistic write-engine tests for `mysql.bind_info` (`D13.2` Slice 4,
//! `specs/D13.2-sql-binding/spec.md` §1.4 & §5.3 #4).

#[allow(dead_code)]
mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::mysql::{TypeBlob, TypeTimestamp, TypeVarchar};
use tidb_domain::bind_info_write::{
    BINDING_STATUS_DISABLED, BINDING_STATUS_ENABLED, BindInfoStore, BindInfoTxnError,
    BindInfoWriteSchema, BindInfoWriteTxn, GlobalBindingSpec, create_global_binding_in_storage,
    drop_global_binding_in_storage, encode_bind_info_record, encode_sql_index_kv,
    encode_time_index_kv, gc_global_binding_in_storage, set_global_binding_status_in_storage,
    utc_timestamp3_from_system_time,
};
use tidb_domain::{BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK, BindInfoRow, new_domain_with_lease};
use tidb_infoschema::meta;
use tidb_infoschema::structure::new_structure;
use tidb_kv::key::{Handle, IntHandle};
use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
use tidb_kv::version::{Version, new_version};
use tidb_model::{
    ColumnInfo, DBInfo, IndexColumn, IndexInfo, PartitionInfo, StatePublic, TableInfo,
};
use tidb_parser::digest_normalized;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_sessionctx::context::DomainAccessor;
use tidb_tablecodec::tablecodec as tc;
use tokio::sync::Notify;

const MYSQL_DB_ID: i64 = 1;
const BIND_INFO_TID: i64 = 42;

fn bind_info_table_with_prefix(orig_prefix: isize, db_prefix: isize) -> TableInfo {
    let col = |id: i64, name: &str, tp: u8| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: FieldType::new(tp),
            state: StatePublic,
            ..Default::default()
        })
    };
    let sql_index = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("sql_index"),
        table: CIStr::new("bind_info"),
        columns: Some(vec![
            IndexColumn {
                name: CIStr::new("original_sql"),
                offset: 0,
                length: orig_prefix,
                use_changing_type: false,
            },
            IndexColumn {
                name: CIStr::new("default_db"),
                offset: 2,
                length: db_prefix,
                use_changing_type: false,
            },
        ]),
        state: StatePublic,
        ..Default::default()
    });
    let time_index = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("time_index"),
        table: CIStr::new("bind_info"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("update_time"),
            offset: 5,
            length: -1,
            use_changing_type: false,
        }]),
        state: StatePublic,
        ..Default::default()
    });
    TableInfo {
        id: BIND_INFO_TID,
        name: CIStr::new("bind_info"),
        columns: Some(vec![
            col(1, "original_sql", TypeBlob),
            col(2, "bind_sql", TypeBlob),
            col(3, "default_db", TypeBlob),
            col(4, "status", TypeBlob),
            col(5, "create_time", TypeTimestamp),
            col(6, "update_time", TypeTimestamp),
            col(7, "charset", TypeBlob),
            col(8, "collation", TypeBlob),
            col(9, "source", TypeVarchar),
            col(10, "sql_digest", TypeVarchar),
            col(11, "plan_digest", TypeVarchar),
        ]),
        indices: Some(vec![sql_index, time_index]),
        state: StatePublic,
        version: 5,
        max_column_id: 11,
        ..Default::default()
    }
}

fn builtin_lock_row(ts: SystemTime) -> BindInfoRow {
    let t = utc_timestamp3_from_system_time(ts);
    BindInfoRow {
        original_sql: BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK.to_owned(),
        bind_sql: "builtin_pseudo_sql_for_bind_lock".to_owned(),
        default_db: "mysql".to_owned(),
        status: "builtin".to_owned(),
        create_time: t,
        update_time: t,
        charset: String::new(),
        collation: String::new(),
        source: "builtin".to_owned(),
        sql_digest: String::new(),
        plan_digest: String::new(),
    }
}

type VersionMap = BTreeMap<Vec<u8>, Vec<(u64, Option<Vec<u8>>)>>;
type LockMap = HashMap<Vec<u8>, (u64, Arc<Notify>)>;
type LockAcquiredHook = Arc<dyn Fn(u64) + Send + Sync>;

/// In-process MVCC + pessimistic-lock mock implementing both [`BindInfoStore`] and [`Storage`].
struct MockMvccBindStore {
    next_ts: AtomicU64,
    next_txn_id: AtomicU64,
    next_row_id: AtomicI64,
    /// MVCC history: key -> sorted vec of (commit_ts, Option<val>).
    versions: Mutex<VersionMap>,
    /// Active pessimistic locks: key -> (owner_txn_id, notify on release).
    locks: Mutex<LockMap>,
    /// Meta TableInfo JSON for pre-commit schema verification.
    meta_table_json: Mutex<Option<Vec<u8>>>,
    /// Optional hook to mutate `meta_table_json` on the first `verify_table_info_unchanged` call.
    mutate_schema_once: AtomicBool,
    /// Optional hook triggered when a transaction acquires a pessimistic lock on the builtin lock row.
    on_lock_acquired: Mutex<Option<LockAcquiredHook>>,
    /// Optional gate blocking txn_id == 1 right after acquiring `LockBindInfoSQL`.
    hold_txn1_after_lock: Mutex<Option<Arc<Notify>>>,
    /// Counter of transactions currently waiting on a pessimistic lock.
    lock_waiters: AtomicUsize,
    /// Notifies when `lock_waiters` increments.
    waiter_notify: Arc<Notify>,
    /// Counts explicit rollbacks observed.
    rollbacks: AtomicUsize,
}

impl MockMvccBindStore {
    fn new(tbl: &TableInfo, seed_lock_row: bool, seed_time: SystemTime) -> Arc<Self> {
        let empty = BTreeMap::new();
        let s = new_structure(Arc::new(common::MemSnap(empty)), b"m");
        let mysql_db = DBInfo {
            id: MYSQL_DB_ID,
            name: CIStr::new("mysql"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            ..Default::default()
        };
        let tbl_json = tbl.marshal_json().unwrap().into_bytes();
        let mut versions: VersionMap = BTreeMap::new();
        let mut insert_v1 = |k: Vec<u8>, v: Vec<u8>| {
            versions.insert(k, vec![(1, Some(v))]);
        };
        insert_v1(
            s.encode_hash_data_key(b"DBs", &meta::db_key_of(MYSQL_DB_ID)),
            mysql_db.marshal_json().unwrap().into_bytes(),
        );
        insert_v1(
            s.encode_hash_data_key(&meta::db_key_of(MYSQL_DB_ID), &meta::table_key_of(tbl.id)),
            tbl_json.clone(),
        );
        insert_v1(s.encode_string_data_key(b"SchemaVersionKey"), b"1".to_vec());

        if seed_lock_row {
            let schema = BindInfoWriteSchema::resolve(MYSQL_DB_ID, Arc::new(tbl.clone())).unwrap();
            let row = builtin_lock_row(seed_time);
            let (rk, rv) = encode_bind_info_record(&schema, &row, 1).unwrap();
            let (sk, sv) = encode_sql_index_kv(&schema, &row, 1).unwrap();
            let (tk, tv) = encode_time_index_kv(&schema, &row, 1).unwrap();
            insert_v1(rk, rv);
            insert_v1(sk, sv);
            insert_v1(tk, tv);
        }

        Arc::new(Self {
            next_ts: AtomicU64::new(10),
            next_txn_id: AtomicU64::new(0),
            next_row_id: AtomicI64::new(100),
            versions: Mutex::new(versions),
            locks: Mutex::new(HashMap::new()),
            meta_table_json: Mutex::new(Some(tbl_json)),
            mutate_schema_once: AtomicBool::new(false),
            on_lock_acquired: Mutex::new(None),
            hold_txn1_after_lock: Mutex::new(None),
            lock_waiters: AtomicUsize::new(0),
            waiter_notify: Arc::new(Notify::new()),
            rollbacks: AtomicUsize::new(0),
        })
    }

    fn alloc_ts(&self) -> u64 {
        self.next_ts.fetch_add(1, Ordering::SeqCst)
    }

    fn read_at(&self, ts: u64, key: &[u8]) -> Option<Vec<u8>> {
        let map = self.versions.lock();
        let hist = map.get(key)?;
        hist.iter()
            .rev()
            .find(|(cts, _)| *cts <= ts)
            .and_then(|(_, v)| v.clone())
    }

    fn scan_at(&self, ts: u64, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let map = self.versions.lock();
        let mut out = Vec::new();
        for (k, hist) in map.range(start.to_vec()..end.to_vec()) {
            if let Some(v) = hist
                .iter()
                .rev()
                .find(|(cts, _)| *cts <= ts)
                .and_then(|(_, v)| v.clone())
            {
                out.push((k.clone(), v));
            }
        }
        out
    }

    fn latest_pairs(&self) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let ts = self.next_ts.load(Ordering::SeqCst);
        let map = self.versions.lock();
        let mut out = BTreeMap::new();
        for (k, hist) in map.iter() {
            if let Some(v) = hist
                .iter()
                .rev()
                .find(|(cts, _)| *cts <= ts)
                .and_then(|(_, v)| v.clone())
            {
                out.insert(k.clone(), v);
            }
        }
        out
    }

    fn release_locks(&self, txn_id: u64, keys: &[Vec<u8>]) {
        let mut locks = self.locks.lock();
        for k in keys {
            if let Some((owner, _)) = locks.get(k)
                && *owner == txn_id
                && let Some((_, notify)) = locks.remove(k)
            {
                notify.notify_waiters();
            }
        }
    }
}

impl Storage for MockMvccBindStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Err(tidb_base::errors::new("mock store read-only Storage")) })
    }
    fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
        Arc::new(common::MemSnap(self.latest_pairs()))
    }
    fn get_client(&self) -> Arc<dyn Client> {
        unimplemented!("mock bind store has no raw kv::Client")
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock-bind-mvcc".to_owned()
    }
    fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
        let v = self.next_ts.load(Ordering::SeqCst);
        Box::pin(async move { Ok(new_version(v)) })
    }
    fn name(&self) -> String {
        "mock-bind-mvcc".to_owned()
    }
    fn describe(&self) -> String {
        "mock-bind-mvcc".to_owned()
    }
    fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
        0
    }
}

struct MockMvccWriteTxn {
    store: Arc<MockMvccBindStore>,
    txn_id: u64,
    read_ts: u64,
    locked_keys: Vec<Vec<u8>>,
    /// Buffered mutations: key -> Option<val> (None = delete).
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

impl Drop for MockMvccWriteTxn {
    fn drop(&mut self) {
        if !self.locked_keys.is_empty() {
            self.store.release_locks(self.txn_id, &self.locked_keys);
            self.locked_keys.clear();
        }
    }
}

#[async_trait]
impl BindInfoWriteTxn for MockMvccWriteTxn {
    async fn lock_keys(&mut self, keys: Vec<Vec<u8>>) -> Result<(), BindInfoTxnError> {
        for key in keys {
            loop {
                let wait_notify = {
                    let mut locks = self.store.locks.lock();
                    match locks.get(&key) {
                        Some((owner, _)) if *owner == self.txn_id => None,
                        Some((_, notify)) => Some(Arc::clone(notify)),
                        None => {
                            locks.insert(key.clone(), (self.txn_id, Arc::new(Notify::new())));
                            self.locked_keys.push(key.clone());
                            None
                        }
                    }
                };
                if let Some(notify) = wait_notify {
                    self.store.lock_waiters.fetch_add(1, Ordering::SeqCst);
                    self.store.waiter_notify.notify_waiters();
                    notify.notified().await;
                    self.store.lock_waiters.fetch_sub(1, Ordering::SeqCst);
                } else {
                    break;
                }
            }
        }
        let cb = self.store.on_lock_acquired.lock().clone();
        if let Some(cb) = cb {
            cb(self.txn_id);
        }
        if self.txn_id == 1 {
            let gate = self.store.hold_txn1_after_lock.lock().take();
            if let Some(gate) = gate {
                gate.notified().await;
            }
        }
        Ok(())
    }

    async fn refresh_current_read_ts(&mut self) -> Result<(), BindInfoTxnError> {
        self.read_ts = self.store.alloc_ts();
        Ok(())
    }

    async fn current_read_scan(
        &mut self,
        start: Vec<u8>,
        end: Vec<u8>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, BindInfoTxnError> {
        Ok(self.store.scan_at(self.read_ts, &start, &end))
    }

    async fn current_read_get(
        &mut self,
        key: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, BindInfoTxnError> {
        Ok(self.store.read_at(self.read_ts, &key))
    }

    async fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), BindInfoTxnError> {
        self.writes.insert(key, Some(value));
        Ok(())
    }

    async fn insert(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), BindInfoTxnError> {
        self.writes.insert(key, Some(value));
        Ok(())
    }

    async fn delete(&mut self, key: Vec<u8>) -> Result<(), BindInfoTxnError> {
        self.writes.insert(key, None);
        Ok(())
    }

    async fn verify_table_info_unchanged(
        &mut self,
        _db_id: i64,
        _table_id: i64,
        expected_json: &[u8],
    ) -> Result<(), BindInfoTxnError> {
        if self.store.mutate_schema_once.swap(false, Ordering::SeqCst) {
            let mut updated_tbl = bind_info_table_with_prefix(700, 68);
            updated_tbl.comment = "ddl-updated".to_owned();
            *self.store.meta_table_json.lock() =
                Some(updated_tbl.marshal_json().unwrap().into_bytes());
        }
        let cur = self.store.meta_table_json.lock().clone();
        if cur.as_deref() != Some(expected_json) {
            return Err(BindInfoTxnError::Retryable(tidb_base::errors::new(
                "mock TableInfo JSON changed before commit",
            )));
        }
        Ok(())
    }

    async fn commit(mut self: Box<Self>) -> Result<(), BindInfoTxnError> {
        if !self.writes.is_empty() {
            let commit_ts = self.store.alloc_ts();
            let mut versions = self.store.versions.lock();
            for (k, v) in std::mem::take(&mut self.writes) {
                versions.entry(k).or_default().push((commit_ts, v));
            }
        }
        self.store.release_locks(self.txn_id, &self.locked_keys);
        self.locked_keys.clear();
        Ok(())
    }

    async fn rollback(mut self: Box<Self>) {
        self.store.rollbacks.fetch_add(1, Ordering::SeqCst);
        self.writes.clear();
        self.store.release_locks(self.txn_id, &self.locked_keys);
        self.locked_keys.clear();
    }
}

/// Wrapper implementing [`BindInfoStore`] that hands `Arc<MockMvccBindStore>` into transactions.
struct SharedMockBindStore(Arc<MockMvccBindStore>);

#[async_trait]
impl BindInfoStore for SharedMockBindStore {
    async fn load_table_info_raw(
        &self,
        _db_id: i64,
        _table_id: i64,
    ) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.0.meta_table_json.lock().clone())
    }

    async fn begin_pessimistic(&self) -> Result<Box<dyn BindInfoWriteTxn>, BindInfoTxnError> {
        let txn_id = self.0.next_txn_id.fetch_add(1, Ordering::SeqCst) + 1;
        let read_ts = self.0.alloc_ts();
        Ok(Box::new(MockMvccWriteTxn {
            store: Arc::clone(&self.0),
            txn_id,
            read_ts,
            locked_keys: Vec::new(),
            writes: BTreeMap::new(),
        }))
    }

    async fn alloc_row_ids(
        &self,
        _db_id: i64,
        _table_id: i64,
        count: u64,
        _auto_id_cache: i64,
        _table_version: u16,
    ) -> Result<(i64, i64), Error> {
        let min = self.0.next_row_id.fetch_add(count as i64, Ordering::SeqCst);
        Ok((min, min + count as i64))
    }
}

async fn setup_domain(
    orig_prefix: isize,
    db_prefix: isize,
    seed_lock_row: bool,
    seed_time: SystemTime,
) -> (
    Arc<MockMvccBindStore>,
    Arc<dyn BindInfoStore>,
    Arc<tidb_domain::Domain>,
) {
    let tbl = bind_info_table_with_prefix(orig_prefix, db_prefix);
    let raw_store = MockMvccBindStore::new(&tbl, seed_lock_row, seed_time);
    let bind_store: Arc<dyn BindInfoStore> = Arc::new(SharedMockBindStore(Arc::clone(&raw_store)));
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&raw_store) as Arc<dyn Storage>,
        Duration::from_secs(45),
    ));
    domain.set_bind_info_store(Some(Arc::clone(&bind_store)));
    domain.reload().await.expect("initial schema reload");
    domain
        .reload_bind_info()
        .await
        .expect("initial bind_info reload");
    (raw_store, bind_store, domain)
}

#[tokio::test]
async fn concurrent_create_global_binding_serializes_on_lock_row_and_sees_post_lock_commit() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let (raw_store, bind_store, domain) = setup_domain(700, 68, true, t0).await;

    let gate = Arc::new(Notify::new());
    *raw_store.hold_txn1_after_lock.lock() = Some(Arc::clone(&gate));

    let txn1_locked = Arc::new(Notify::new());
    {
        let txn1_locked = Arc::clone(&txn1_locked);
        *raw_store.on_lock_acquired.lock() = Some(Arc::new(move |txn_id| {
            if txn_id == 1 {
                txn1_locked.notify_one();
            }
        }));
    }

    let orig_sql = "select * from `t` where `a` = ?".to_owned();
    let digest = digest_normalized(&orig_sql).string().to_owned();

    let spec_a = GlobalBindingSpec {
        original_sql: orig_sql.clone(),
        bind_sql: "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM t WHERE a = 1".to_owned(),
        default_db: "TestDB".to_owned(),
        status: BINDING_STATUS_ENABLED.to_owned(),
        charset: "utf8mb4".to_owned(),
        collation: "utf8mb4_bin".to_owned(),
        source: "manual".to_owned(),
        sql_digest: digest.clone(),
        plan_digest: String::new(),
    };
    let spec_b = GlobalBindingSpec {
        original_sql: orig_sql.clone(),
        bind_sql: "SELECT /*+ USE_INDEX(t, idx_b) */ * FROM t WHERE a = 1".to_owned(),
        default_db: "testdb".to_owned(),
        status: BINDING_STATUS_ENABLED.to_owned(),
        charset: "utf8mb4".to_owned(),
        collation: "utf8mb4_bin".to_owned(),
        source: "manual".to_owned(),
        sql_digest: digest.clone(),
        plan_digest: String::new(),
    };

    let ic_a = domain.info_cache_arc();
    let bs_a = Arc::clone(&bind_store);
    let t_a = t0 + Duration::from_secs(10);
    let task_a = tokio::spawn(async move {
        create_global_binding_in_storage(&bs_a, &ic_a, &[spec_a], &move || t_a).await
    });

    // Wait until Task A holds the pessimistic lock on LockBindInfoSQL.
    txn1_locked.notified().await;

    // Start Task B while Task A holds the lock; Task B must block on LockBindInfoSQL.
    let ic_b = domain.info_cache_arc();
    let bs_b = Arc::clone(&bind_store);
    let t_b = t0 + Duration::from_secs(20);
    let task_b = tokio::spawn(async move {
        create_global_binding_in_storage(&bs_b, &ic_b, &[spec_b], &move || t_b).await
    });

    // Wait until Task B is genuinely waiting on Task A's lock.
    while raw_store.lock_waiters.load(Ordering::SeqCst) == 0 {
        raw_store.waiter_notify.notified().await;
    }

    // Release Task A; Task A commits, then Task B acquires the lock, refreshes `ts_r`,
    // sees Task A's committed row, soft-deletes it, and inserts its own row.
    gate.notify_one();

    task_a.await.unwrap().expect("task A create");
    task_b.await.unwrap().expect("task B create");

    // Verify storage contents: 1 builtin lock row + 1 soft-deleted A + 1 enabled B, distinct row IDs.
    domain.reload_bind_info().await.unwrap();
    let active = domain.list_global_bindings();
    assert_eq!(
        active.len(),
        1,
        "expected exactly 1 active binding: {active:?}"
    );
    assert_eq!(
        active[0].bind_sql,
        "SELECT /*+ USE_INDEX(t, idx_b) */ * FROM t WHERE a = 1"
    );
    assert_eq!(active[0].default_db, "testdb");

    // Count all record rows in KV (1 builtin + 2 user rows: 1 deleted, 1 enabled).
    let rec_prefix = tc::gen_table_record_prefix(BIND_INFO_TID).0;
    let rec_end = tc::gen_table_record_prefix(BIND_INFO_TID).prefix_next().0;
    let pairs = raw_store.latest_pairs();
    let rec_keys: Vec<&Vec<u8>> = pairs
        .keys()
        .filter(|k| k.as_slice() >= rec_prefix.as_slice() && k.as_slice() < rec_end.as_slice())
        .collect();
    assert_eq!(rec_keys.len(), 3, "1 builtin + 1 deleted + 1 enabled row");
    assert_eq!(raw_store.rollbacks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn byte_exact_record_sql_index_time_index_fresh_and_upgraded_prefix_lengths() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    // Verify sub-millisecond TIMESTAMP(3) truncation matches Go Time.String(fsp=3) (us % 1000 == 0).
    let sub_ms = t0 + Duration::from_nanos(123_456_789);
    let ts3 = utc_timestamp3_from_system_time(sub_ms);
    assert_eq!(
        ts3.microsecond(),
        123_000,
        "sub-ms microseconds must be zeroed"
    );
    let carry_ms = t0 + Duration::from_nanos(999_999_600);
    let ts3_carry = utc_timestamp3_from_system_time(carry_ms);
    assert_eq!(
        ts3_carry.microsecond(),
        0,
        "+500ns carry must roll over cleanly"
    );

    let long_orig = format!(
        "select * from `t` where `a` = '{}' and `b` = ?",
        "x".repeat(900)
    );
    let long_db = "d".repeat(120);
    let digest = digest_normalized(&long_orig).string().to_owned();

    for (orig_prefix, db_prefix) in [(700isize, 68isize), (1024isize, 1024isize)] {
        let (raw_store, bind_store, domain) = setup_domain(orig_prefix, db_prefix, true, t0).await;
        let t1 = t0 + Duration::from_secs(5);
        let spec = GlobalBindingSpec {
            original_sql: long_orig.clone(),
            bind_sql: "SELECT /*+ USE_INDEX(t, idx) */ * FROM t WHERE a = 'x' AND b = 1".to_owned(),
            default_db: long_db.clone(),
            status: BINDING_STATUS_ENABLED.to_owned(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            source: "manual".to_owned(),
            sql_digest: digest.clone(),
            plan_digest: String::new(),
        };
        create_global_binding_in_storage(
            &bind_store,
            &domain.info_cache_arc(),
            &[spec],
            &move || t1,
        )
        .await
        .expect("create binding");

        // Verify sql_index and time_index KVs exist with exact v0 value `b"0"` and valid handles.
        let pairs = raw_store.latest_pairs();
        let sql_idx_prefix = tc::encode_table_index_prefix(BIND_INFO_TID, 1).0;
        let sql_idx_end = tc::encode_table_index_prefix(BIND_INFO_TID, 1)
            .prefix_next()
            .0;
        let sql_idx_kvs: Vec<(&Vec<u8>, &Vec<u8>)> = pairs
            .iter()
            .filter(|(k, _)| {
                k.as_slice() >= sql_idx_prefix.as_slice() && k.as_slice() < sql_idx_end.as_slice()
            })
            .collect();
        // 1 builtin lock row + 1 inserted row
        assert_eq!(sql_idx_kvs.len(), 2, "prefix=({orig_prefix},{db_prefix})");
        for (ik, iv) in &sql_idx_kvs {
            assert_eq!(iv.as_slice(), b"0", "non-unique v0 index value must be '0'");
            let h = tc::decode_index_handle(ik, iv, 2).unwrap();
            assert!(matches!(h, Some(Handle::Int(IntHandle(_)))));
        }

        // Verify the inserted row's sql_index key reflects dynamic prefix truncation:
        // compare byte-for-byte against a row whose (original_sql, default_db) are pre-truncated
        // to (orig_prefix, db_prefix), and check memcomparable key length (~9/8 * (orig+db) + 39).
        let inserted_sql_key = sql_idx_kvs
            .iter()
            .find(|(ik, iv)| {
                matches!(
                    tc::decode_index_handle(ik, iv, 2).unwrap(),
                    Some(Handle::Int(IntHandle(101)))
                )
            })
            .map(|(ik, _)| (*ik).clone())
            .expect("inserted row handle 101 in sql_index");
        let schema = BindInfoWriteSchema::resolve(
            MYSQL_DB_ID,
            Arc::new(bind_info_table_with_prefix(orig_prefix, db_prefix)),
        )
        .unwrap();
        let truncated_row = BindInfoRow {
            original_sql: long_orig[..long_orig.len().min(orig_prefix as usize)].to_owned(),
            bind_sql: String::new(),
            default_db: long_db[..long_db.len().min(db_prefix as usize)].to_owned(),
            status: BINDING_STATUS_ENABLED.to_owned(),
            create_time: utc_timestamp3_from_system_time(t1),
            update_time: utc_timestamp3_from_system_time(t1),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            source: "manual".to_owned(),
            sql_digest: digest.clone(),
            plan_digest: String::new(),
        };
        let (expected_sql_key, expected_sql_val) =
            encode_sql_index_kv(&schema, &truncated_row, 101).unwrap();
        assert_eq!(
            inserted_sql_key, expected_sql_key,
            "sql_index key must match byte-exact ({orig_prefix}, {db_prefix}) prefix truncation"
        );
        assert_eq!(expected_sql_val.as_slice(), b"0");
        if orig_prefix == 700 {
            assert!(
                inserted_sql_key.len() < 950,
                "fresh-cluster (700, 68) memcomparable key len should be ~903: len={}",
                inserted_sql_key.len()
            );
        } else {
            assert!(
                inserted_sql_key.len() > 1100,
                "upgraded-cluster (1024, 1024) memcomparable key len should exceed 1100: len={}",
                inserted_sql_key.len()
            );
        }

        // Now UPDATE status at t2 > t1: old time_index key must be deleted and new one inserted!
        let time_idx_prefix = tc::encode_table_index_prefix(BIND_INFO_TID, 2).0;
        let time_idx_end = tc::encode_table_index_prefix(BIND_INFO_TID, 2)
            .prefix_next()
            .0;
        let before_time_keys: Vec<Vec<u8>> = pairs
            .keys()
            .filter(|k| {
                k.as_slice() >= time_idx_prefix.as_slice() && k.as_slice() < time_idx_end.as_slice()
            })
            .cloned()
            .collect();
        assert_eq!(before_time_keys.len(), 2);

        let t2 = t0 + Duration::from_secs(15);
        let ok = set_global_binding_status_in_storage(
            &bind_store,
            &domain.info_cache_arc(),
            BINDING_STATUS_DISABLED,
            &digest,
            &move || t2,
        )
        .await
        .expect("set disabled");
        assert!(!ok, "Go v8.5.8 go-bug-kept always returns ok = false");

        let after_pairs = raw_store.latest_pairs();
        let after_time_keys: Vec<Vec<u8>> = after_pairs
            .keys()
            .filter(|k| {
                k.as_slice() >= time_idx_prefix.as_slice() && k.as_slice() < time_idx_end.as_slice()
            })
            .cloned()
            .collect();
        assert_eq!(
            after_time_keys.len(),
            2,
            "old time_index entry must be deleted on update (no orphan index keys)"
        );
        assert_ne!(before_time_keys, after_time_keys);

        // Verify Domain::reload_bind_info decodes the RowCodec v1 record cleanly.
        domain.reload_bind_info().await.unwrap();
        let listed = domain.list_global_bindings();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].status, BINDING_STATUS_DISABLED);
        assert_eq!(listed[0].original_sql, long_orig);
        assert_eq!(listed[0].default_db, long_db);
    }
}

#[tokio::test]
async fn fail_closed_when_builtin_lock_row_missing() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let (raw_store, bind_store, domain) = setup_domain(700, 68, false, t0).await;

    let spec = GlobalBindingSpec {
        original_sql: "select * from `t` where `a` = ?".to_owned(),
        bind_sql: "SELECT * FROM t WHERE a = 1".to_owned(),
        default_db: "test".to_owned(),
        status: BINDING_STATUS_ENABLED.to_owned(),
        source: "manual".to_owned(),
        sql_digest: digest_normalized("select * from `t` where `a` = ?")
            .string()
            .to_owned(),
        ..Default::default()
    };
    let err = create_global_binding_in_storage(
        &bind_store,
        &domain.info_cache_arc(),
        &[spec],
        &move || t0 + Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("builtin_pseudo_sql_for_bind_lock"),
        "unexpected error: {err}"
    );
    assert!(
        raw_store.rollbacks.load(Ordering::SeqCst) >= 1,
        "failed txn must roll back"
    );

    // Zero data rows written to mysql.bind_info.
    let tbl_prefix = tc::gen_table_prefix(BIND_INFO_TID).0;
    let tbl_end = tc::gen_table_prefix(BIND_INFO_TID).prefix_next().0;
    let pairs = raw_store.latest_pairs();
    let table_kvs = pairs
        .keys()
        .filter(|k| k.as_slice() >= tbl_prefix.as_slice() && k.as_slice() < tbl_end.as_slice())
        .count();
    assert_eq!(table_kvs, 0);
}

#[tokio::test]
async fn schema_change_pre_commit_rolls_back_and_retries() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let (raw_store, bind_store, domain) = setup_domain(700, 68, true, t0).await;
    raw_store.mutate_schema_once.store(true, Ordering::SeqCst);

    let spec = GlobalBindingSpec {
        original_sql: "select * from `t` where `id` = ?".to_owned(),
        bind_sql: "SELECT /*+ USE_INDEX(t, PRIMARY) */ * FROM t WHERE id = 1".to_owned(),
        default_db: "test".to_owned(),
        status: BINDING_STATUS_ENABLED.to_owned(),
        source: "manual".to_owned(),
        sql_digest: digest_normalized("select * from `t` where `id` = ?")
            .string()
            .to_owned(),
        ..Default::default()
    };
    create_global_binding_in_storage(&bind_store, &domain.info_cache_arc(), &[spec], &move || {
        t0 + Duration::from_secs(5)
    })
    .await
    .expect("retry after pre-commit schema mismatch should succeed");

    assert_eq!(
        raw_store.rollbacks.load(Ordering::SeqCst),
        1,
        "attempt 1 must roll back on schema mismatch before attempt 2 succeeds"
    );
    domain.reload_bind_info().await.unwrap();
    assert_eq!(domain.list_global_bindings().len(), 1);
}

#[tokio::test]
async fn drop_set_status_go_bug_kept_and_owner_gated_gc_10_lease_cutoff() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let (raw_store, bind_store, domain) = setup_domain(700, 68, true, t0).await;
    let lease = Duration::from_secs(3);
    domain.set_bind_info_lease(Some(lease));

    // Default is_bindinfo_owner() must be false per N11 §4.1.
    assert!(!domain.is_bindinfo_owner());

    // Empty sql_digests rejected matching Go DropGlobalBinding.
    let err = domain.drop_global_binding(&[]).await.unwrap_err();
    assert!(err.to_string().contains("sql digest is empty"), "{err}");

    let orig_sql = "select * from `t` where `k` = ?".to_owned();
    let digest = digest_normalized(&orig_sql).string().to_owned();
    let spec = GlobalBindingSpec {
        original_sql: orig_sql,
        bind_sql: "SELECT /*+ USE_INDEX(t, idx_k) */ * FROM t WHERE k = 1".to_owned(),
        default_db: "test".to_owned(),
        status: BINDING_STATUS_ENABLED.to_owned(),
        sql_digest: digest.clone(),
        ..Default::default()
    };
    let t_create = t0 + Duration::from_secs(5);
    create_global_binding_in_storage(&bind_store, &domain.info_cache_arc(), &[spec], &move || {
        t_create
    })
    .await
    .unwrap();

    // Disable -> re-enable, both return Ok(false) (Go v8.5.8 go-bug-kept).
    let t_dis = t0 + Duration::from_secs(10);
    assert!(
        !set_global_binding_status_in_storage(
            &bind_store,
            &domain.info_cache_arc(),
            BINDING_STATUS_DISABLED,
            &digest,
            &move || t_dis,
        )
        .await
        .unwrap()
    );
    let t_en = t0 + Duration::from_secs(15);
    assert!(
        !set_global_binding_status_in_storage(
            &bind_store,
            &domain.info_cache_arc(),
            BINDING_STATUS_ENABLED,
            &digest,
            &move || t_en,
        )
        .await
        .unwrap()
    );

    // Soft-delete at t_drop.
    let t_drop = t0 + Duration::from_secs(20);
    let deleted = drop_global_binding_in_storage(
        &bind_store,
        &domain.info_cache_arc(),
        std::slice::from_ref(&digest),
        &move || t_drop,
    )
    .await
    .unwrap();
    assert_eq!(deleted, 1);

    domain.reload_bind_info().await.unwrap();
    assert!(domain.list_global_bindings().is_empty());

    // Non-owner Domain::gc_global_binding() must be a no-op (returns 0).
    assert_eq!(domain.gc_global_binding().await.unwrap(), 0);

    // Before 10 * lease (9 * 3s = 27s after t_drop): tombstone must NOT be physically deleted.
    let t_before_cutoff = t_drop + lease * 9;
    let gc_early =
        gc_global_binding_in_storage(&bind_store, &domain.info_cache_arc(), lease, &move || {
            t_before_cutoff
        })
        .await
        .unwrap();
    assert_eq!(gc_early, 0);

    // After 10 * lease (11 * 3s = 33s after t_drop): tombstone + sql_index + time_index physically removed!
    let t_after_cutoff = t_drop + lease * 11;
    let gc_done =
        gc_global_binding_in_storage(&bind_store, &domain.info_cache_arc(), lease, &move || {
            t_after_cutoff
        })
        .await
        .unwrap();
    assert_eq!(gc_done, 1);

    // Only the builtin lock row's 3 KVs (record + sql_index + time_index) remain in mysql.bind_info.
    let tbl_prefix = tc::gen_table_prefix(BIND_INFO_TID).0;
    let tbl_end = tc::gen_table_prefix(BIND_INFO_TID).prefix_next().0;
    let pairs = raw_store.latest_pairs();
    let remaining: Vec<&Vec<u8>> = pairs
        .keys()
        .filter(|k| k.as_slice() >= tbl_prefix.as_slice() && k.as_slice() < tbl_end.as_slice())
        .collect();
    assert_eq!(
        remaining.len(),
        3,
        "only builtin lock row's record + sql_index + time_index should remain after GC"
    );

    // Enable owner predicate on Domain and verify Domain::gc_global_binding invokes GC path.
    domain.set_bindinfo_owner_fn(Some(Arc::new(|| true)));
    assert!(domain.is_bindinfo_owner());
    assert_eq!(domain.gc_global_binding().await.unwrap(), 0);
}

#[tokio::test]
async fn invalid_binding_cache_drop_and_flush_closed_loop() {
    let t0 = SystemTime::now() - Duration::from_secs(60);
    let (_raw_store, _bind_store, domain) = setup_domain(700, 68, true, t0).await;

    let orig_sql = "select * from `t` where `z` = ?".to_owned();
    let digest = digest_normalized(&orig_sql).string().to_owned();
    let spec = GlobalBindingSpec {
        original_sql: orig_sql,
        bind_sql: "SELECT /*+ USE_INDEX(t, idx_dropped) */ * FROM t WHERE z = 1".to_owned(),
        default_db: "test".to_owned(),
        status: BINDING_STATUS_ENABLED.to_owned(),
        sql_digest: digest.clone(),
        ..Default::default()
    };
    // Create via Domain API directly (uses SystemTime::now() and reloads cache).
    domain.create_global_binding(&[spec]).await.unwrap();
    let active = domain.list_global_bindings();
    assert_eq!(active.len(), 1);
    let entry = Arc::clone(&active[0]);

    // Enqueue via DomainAccessor (exact path planner/src/optimize.rs calls on binding failure).
    DomainAccessor::add_invalid_global_binding(domain.as_ref(), entry);
    assert_eq!(domain.invalid_global_bindings().len(), 1);

    // Ensure SystemTime::now() advances past create_time's millisecond boundary for `update_time < now`.
    tokio::time::sleep(Duration::from_millis(5)).await;

    // FlushGlobalBindings drains invalid queue, soft-deletes in storage, and reloads cache.
    domain.flush_global_bindings().await.unwrap();
    assert!(domain.invalid_global_bindings().is_empty());
    assert!(
        domain.list_global_bindings().is_empty(),
        "soft-deleted invalid binding must vanish from cache after flush"
    );
}

#[test]
fn schema_validation_rejects_unsupported_shapes() {
    // Clustered PK rejected.
    let mut tbl = bind_info_table_with_prefix(700, 68);
    tbl.is_common_handle = true;
    assert!(BindInfoWriteSchema::resolve(MYSQL_DB_ID, Arc::new(tbl)).is_err());

    // Partitioned table rejected.
    let mut tbl = bind_info_table_with_prefix(700, 68);
    tbl.partition = Some(Box::new(PartitionInfo {
        enable: true,
        ..Default::default()
    }));
    assert!(BindInfoWriteSchema::resolve(MYSQL_DB_ID, Arc::new(tbl)).is_err());

    // Sharded row ID rejected.
    let mut tbl = bind_info_table_with_prefix(700, 68);
    tbl.shard_row_id_bits = 4;
    assert!(BindInfoWriteSchema::resolve(MYSQL_DB_ID, Arc::new(tbl)).is_err());

    // Global secondary index rejected.
    let mut tbl = bind_info_table_with_prefix(700, 68);
    let mut idx0 = (**tbl.indices.as_ref().unwrap().first().unwrap()).clone();
    idx0.global = true;
    tbl.indices.as_mut().unwrap()[0] = Arc::new(idx0);
    assert!(BindInfoWriteSchema::resolve(MYSQL_DB_ID, Arc::new(tbl)).is_err());

    // Unsupported prefix length rejected.
    let tbl = bind_info_table_with_prefix(0, 68);
    assert!(BindInfoWriteSchema::resolve(MYSQL_DB_ID, Arc::new(tbl)).is_err());

    // Unexpected 12th column rejected (fail closed rather than silently omitting it on write).
    let mut tbl = bind_info_table_with_prefix(700, 68);
    tbl.columns.as_mut().unwrap().push(Arc::new(ColumnInfo {
        id: 12,
        name: CIStr::new("extra_col"),
        offset: 11,
        field_type: FieldType::new(TypeVarchar),
        state: StatePublic,
        ..Default::default()
    }));
    assert!(BindInfoWriteSchema::resolve(MYSQL_DB_ID, Arc::new(tbl)).is_err());

    // Unexpected 3rd public index rejected.
    let mut tbl = bind_info_table_with_prefix(700, 68);
    tbl.indices.as_mut().unwrap().push(Arc::new(IndexInfo {
        id: 3,
        name: CIStr::new("extra_idx"),
        table: CIStr::new("bind_info"),
        state: StatePublic,
        ..Default::default()
    }));
    assert!(BindInfoWriteSchema::resolve(MYSQL_DB_ID, Arc::new(tbl)).is_err());
}

#[tokio::test]
async fn d132_s6_capture_table_filter_blacklist_and_generate_binding_sql() {
    use std::collections::BTreeSet;
    use tidb_base::gostd::time::utc;
    use tidb_domain::{
        extract_capture_filter_from_rows, generate_binding_sql, parse_capture_table_filter,
    };
    use tidb_kv::key::{Handle, IntHandle};
    use tidb_observe::stmtsummary::BindableStmt;
    use tidb_parser::{ParseOptions, parse};
    use tidb_tablecodec::tablecodec as tc;
    use tidb_types::datum::new_collation_string_datum;

    // 1. `parse_capture_table_filter`: valid wildcards/regexps/quotes vs invalid patterns.
    let f_all = parse_capture_table_filter("*.*").expect("*.*");
    assert!(f_all.match_table("any_db", "any_tbl"));
    let f_glob = parse_capture_table_filter("db?.t*").expect("db?.t*");
    assert!(f_glob.match_table("db1", "t_orders"));
    assert!(!f_glob.match_table("db10", "t_orders"));
    let f_class = parse_capture_table_filter("db[a-z].t[!0-9]").expect("char class");
    assert!(f_class.match_table("dba", "tx"));
    assert!(!f_class.match_table("dba", "t5"));
    let f_re = parse_capture_table_filter("/^app_/.t").expect("regexp");
    assert!(f_re.match_table("app_prod", "t"));
    assert!(!f_re.match_table("other", "t"));
    let f_bq = parse_capture_table_filter("`db.1`.`t`").expect("backquoted");
    assert!(f_bq.match_table("db.1", "t"));
    let f_dq = parse_capture_table_filter(r#""db.2"."t""#).expect("double-quoted");
    assert!(f_dq.match_table("db.2", "t"));

    for bad in ["!db.t", "@file", "", "db", "db.t.extra", r"\a.t"] {
        assert!(
            parse_capture_table_filter(bad).is_none(),
            "invalid capture table filter `{bad}` must return None"
        );
    }

    // 2. `extract_capture_filter_from_rows`: table, user, max valid frequency, ignore invalid.
    let filter = extract_capture_filter_from_rows(&[
        ("table".to_owned(), "app.blocked*".to_owned()),
        ("user".to_owned(), "BlockedUser".to_owned()),
        ("frequency".to_owned(), "0".to_owned()),
        ("frequency".to_owned(), "not_a_number".to_owned()),
        ("frequency".to_owned(), "3".to_owned()),
        ("frequency".to_owned(), "2".to_owned()),
        ("unknown_type".to_owned(), "foo".to_owned()),
    ]);
    assert_eq!(filter.frequency, 3);
    assert!(filter.users.contains("blockeduser"));
    assert_eq!(filter.tables.len(), 1);
    assert!(!filter.is_empty());

    // 3. `generate_binding_sql`: simple SELECT, hint replacement, CTE, param check, unported DML.
    let parse_one = |sql: &str| {
        parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .pop()
            .unwrap()
    };

    let mut s1 = parse_one("SELECT /*+ ignore_index(t, idx) */ * FROM t WHERE a = 1");
    let got1 = generate_binding_sql(
        &mut s1,
        "use_index(@`sel_1` `app`.`t` `idx_a`)",
        true,
        "app",
    );
    assert_eq!(
        got1,
        "SELECT /*+ use_index(@`sel_1` `app`.`t` `idx_a`)*/ * FROM `app`.`t` WHERE `a` = 1"
    );

    let mut s_cte = parse_one("WITH c AS (SELECT a FROM t) SELECT * FROM c");
    let got_cte = generate_binding_sql(&mut s_cte, "hash_agg()", true, "app");
    assert_eq!(
        got_cte,
        "WITH `c` AS (SELECT `a` FROM `app`.`t`) SELECT /*+ hash_agg()*/ * FROM `c`"
    );

    let mut s_param = parse_one("SELECT * FROM t WHERE a = ?");
    assert_eq!(
        generate_binding_sql(&mut s_param, "use_index(t, idx)", false, "app"),
        ""
    );
    assert_eq!(
        generate_binding_sql(&mut s_param, "use_index(t, idx)", true, "app"),
        "SELECT /*+ use_index(t, idx)*/ * FROM `app`.`t` WHERE `a` = ?"
    );

    let mut s_dml = parse_one("DELETE FROM t WHERE a = 1");
    assert_eq!(
        generate_binding_sql(&mut s_dml, "use_index(t, idx)", true, "app"),
        ""
    );

    let mut s_empty_hint = parse_one("SELECT * FROM t");
    assert_eq!(generate_binding_sql(&mut s_empty_hint, "", true, "app"), "");

    // 4. `Domain::capture_baselines_from` + real KV `mysql.capture_plan_baselines_blacklist`:
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let (raw_store, _bind_store, domain) = setup_domain(700, 68, true, t0).await;

    // Seed `mysql.capture_plan_baselines_blacklist` table meta + 2 blacklist rows in `raw_store`.
    let bl_tbl_id = 109i64;
    let bl_tbl = TableInfo {
        id: bl_tbl_id,
        name: CIStr::new("capture_plan_baselines_blacklist"),
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("filter_type"),
                offset: 0,
                field_type: FieldType::new(TypeVarchar),
                state: StatePublic,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("filter_value"),
                offset: 1,
                field_type: FieldType::new(TypeVarchar),
                state: StatePublic,
                ..Default::default()
            }),
        ]),
        state: StatePublic,
        ..Default::default()
    };
    {
        let empty = BTreeMap::new();
        let s = new_structure(Arc::new(common::MemSnap(empty)), b"m");
        let tbl_key = s.encode_hash_data_key(
            &meta::db_key_of(MYSQL_DB_ID),
            &meta::table_key_of(bl_tbl_id),
        );
        let tbl_json = bl_tbl.marshal_json().unwrap().into_bytes();
        let ver_key = s.encode_string_data_key(b"SchemaVersionKey");

        let encode_bl_row = |handle: i64, ft: &str, fv: &str| {
            let k = tc::encode_row_key_with_handle(bl_tbl_id, &Handle::Int(IntHandle(handle))).0;
            let datums = [
                new_collation_string_datum(ft, "utf8mb4_bin"),
                new_collation_string_datum(fv, "utf8mb4_bin"),
            ];
            let v = tc::encode_row(Some(&utc()), &datums, &[1, 2], None, None).unwrap();
            (k, v)
        };
        let (rk1, rv1) = encode_bl_row(1, "table", "app.t_blacklisted");
        let (rk2, rv2) = encode_bl_row(2, "user", "blocked_u");
        let (rk3, rv3) = encode_bl_row(3, "frequency", "2");

        let mut map = raw_store.versions.lock();
        map.insert(tbl_key, vec![(2, Some(tbl_json))]);
        map.insert(ver_key, vec![(2, Some(b"2".to_vec()))]);
        map.insert(rk1, vec![(2, Some(rv1))]);
        map.insert(rk2, vec![(2, Some(rv2))]);
        map.insert(rk3, vec![(2, Some(rv3))]);
    }
    domain.reload().await.expect("reload with blacklist table");

    let extracted = domain.extract_capture_filter_from_storage().await;
    assert_eq!(extracted.frequency, 2);
    assert!(extracted.users.contains("blocked_u"));
    assert_eq!(extracted.tables.len(), 1);

    let mut u_good = BTreeSet::new();
    u_good.insert("good_u".to_owned());
    let mut u_blocked_only = BTreeSet::new();
    u_blocked_only.insert("blocked_u".to_owned());
    let mut u_mixed = BTreeSet::new();
    u_mixed.insert("blocked_u".to_owned());
    u_mixed.insert("other_u".to_owned());

    let stmts = vec![
        // Eligible SELECT -> captured.
        BindableStmt {
            schema: "app".to_owned(),
            query: "SELECT * FROM t_ok WHERE a = 1".to_owned(),
            plan_hint: "use_index(@`sel_1` `app`.`t_ok` `idx_a`)".to_owned(),
            users: u_good.clone(),
            ..Default::default()
        },
        // Table-blacklisted -> skipped.
        BindableStmt {
            schema: "app".to_owned(),
            query: "SELECT * FROM t_blacklisted WHERE a = 1".to_owned(),
            plan_hint: "use_index(@`sel_1` `app`.`t_blacklisted` `idx_a`)".to_owned(),
            users: u_good.clone(),
            ..Default::default()
        },
        // Only executed by blacklisted user -> skipped.
        BindableStmt {
            schema: "app".to_owned(),
            query: "SELECT * FROM t_user_blocked WHERE a = 1".to_owned(),
            plan_hint: "use_index(@`sel_1` `app`.`t_user_blocked` `idx_a`)".to_owned(),
            users: u_blocked_only,
            ..Default::default()
        },
        // Executed by both blacklisted and non-blacklisted user -> captured!
        BindableStmt {
            schema: "app".to_owned(),
            query: "SELECT * FROM t_mixed_user WHERE a = 1".to_owned(),
            plan_hint: "use_index(@`sel_1` `app`.`t_mixed_user` `idx_a`)".to_owned(),
            users: u_mixed,
            ..Default::default()
        },
        // Unported DML -> safely skipped without error/panic.
        BindableStmt {
            schema: "app".to_owned(),
            query: "DELETE FROM t_ok WHERE a = 1".to_owned(),
            plan_hint: "use_index(@`del_1` `app`.`t_ok` `idx_a`)".to_owned(),
            users: u_good,
            ..Default::default()
        },
    ];

    domain.capture_baselines_from(&stmts, extracted).await;
    domain.reload_bind_info().await.unwrap();
    let captured = domain.list_global_bindings();
    assert_eq!(
        captured.len(),
        2,
        "expected 2 captured bindings, got {captured:?}"
    );
    assert!(
        captured
            .iter()
            .all(|b| b.source == "capture" && b.status == "enabled")
    );
    assert!(captured.iter().any(|b| b.original_sql.contains("t_ok")));
    assert!(
        captured
            .iter()
            .any(|b| b.original_sql.contains("t_mixed_user"))
    );
}

#[tokio::test]
async fn d1329_create_drop_set_binding_propagate_post_write_reload_error() {
    let t0 = SystemTime::now() - Duration::from_secs(60);
    let (_raw_store, _bind_store, domain) = setup_domain(700, 68, true, t0).await;

    // Force `reload_bind_info()` to fail while storage writes succeed (matching Go
    // `global_handle.go:283-287`, which returns the follow-up `LoadFromStorageToCache` error).
    domain.set_require_binding_validator(true);
    domain.set_binding_validator_override(Some(None));
    assert!(
        domain.reload_bind_info().await.is_err(),
        "precondition: reload_bind_info must fail under forced error"
    );

    let orig_sql = "select * from `t` where `k` = ?".to_owned();
    let digest = digest_normalized(&orig_sql).string().to_owned();
    let spec = GlobalBindingSpec {
        original_sql: orig_sql,
        bind_sql: "SELECT /*+ USE_INDEX(t, idx_k) */ * FROM t WHERE k = 1".to_owned(),
        default_db: "test".to_owned(),
        status: BINDING_STATUS_ENABLED.to_owned(),
        sql_digest: digest.clone(),
        ..Default::default()
    };

    // CREATE / SET / DROP propagate the follow-up `reload_bind_info()` error to the client
    // (matching Go `global_handle.go:283-287`), while the committed storage mutation remains
    // durable and becomes visible once reload recovers.
    assert!(
        domain.create_global_binding(&[spec]).await.is_err(),
        "CREATE BINDING must propagate post-write reload error (Go global_handle.go:283-287)"
    );
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        domain
            .set_global_binding_status("disabled", &digest)
            .await
            .is_err(),
        "SET BINDING STATUS must propagate post-write reload error"
    );
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        domain
            .drop_global_binding(std::slice::from_ref(&digest))
            .await
            .is_err(),
        "DROP BINDING must propagate post-write reload error"
    );

    // Once reload recovers, cache reflects the committed state (deleted).
    domain.set_require_binding_validator(false);
    domain.reload_bind_info_full().await.unwrap();
    assert!(domain.list_global_bindings().is_empty());
}
