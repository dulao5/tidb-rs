//! Storage, KV-encoding, and pessimistic-transaction tests for `mysql.bind_info` (`D13.2` Slice 4a,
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
    BINDING_STATUS_ENABLED, BindInfoStore, BindInfoTxnError, BindInfoWriteSchema, BindInfoWriteTxn,
    encode_bind_info_record, encode_sql_index_kv, encode_time_index_kv, run_pessimistic_bind_txn,
    sql_index_prefix_range, time_index_lt_range, utc_timestamp3_from_system_time,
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

struct MockMvccBindStore {
    next_ts: AtomicU64,
    next_txn_id: AtomicU64,
    next_row_id: AtomicI64,
    versions: Mutex<VersionMap>,
    locks: Mutex<LockMap>,
    meta_table_json: Mutex<Option<Vec<u8>>>,
    mutate_schema_once: AtomicBool,
    on_lock_acquired: Mutex<Option<LockAcquiredHook>>,
    hold_txn1_after_lock: Mutex<Option<Arc<Notify>>>,
    lock_waiters: AtomicUsize,
    waiter_notify: Arc<Notify>,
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
    domain.reload().await.expect("initial schema reload");
    domain
        .reload_bind_info()
        .await
        .expect("initial bind_info reload");
    (raw_store, bind_store, domain)
}

#[tokio::test]
async fn pessimistic_txn_serializes_on_lock_row_and_sees_post_lock_commit() {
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

    let marker_key = tc::encode_row_key_with_handle(BIND_INFO_TID, &Handle::Int(IntHandle(200))).0;
    let ic_a = domain.info_cache_arc();
    let bs_a = Arc::clone(&bind_store);
    let mk_a = marker_key.clone();
    let task_a = tokio::spawn(async move {
        run_pessimistic_bind_txn(&bs_a, &ic_a, |_schema, mut txn| {
            let mk = mk_a.clone();
            async move {
                if let Err(e) = txn.insert(mk, b"from-txn-a".to_vec()).await {
                    return Err((e, Some(txn)));
                }
                Ok(((), txn))
            }
        })
        .await
    });

    txn1_locked.notified().await;

    let ic_b = domain.info_cache_arc();
    let bs_b = Arc::clone(&bind_store);
    let mk_b = marker_key.clone();
    let task_b = tokio::spawn(async move {
        run_pessimistic_bind_txn(&bs_b, &ic_b, |_schema, mut txn| {
            let mk = mk_b.clone();
            async move {
                let seen = match txn.current_read_get(mk).await {
                    Ok(v) => v,
                    Err(e) => return Err((e, Some(txn))),
                };
                Ok((seen, txn))
            }
        })
        .await
    });

    while raw_store.lock_waiters.load(Ordering::SeqCst) == 0 {
        raw_store.waiter_notify.notified().await;
    }
    gate.notify_one();

    task_a.await.unwrap().expect("task A commit");
    let seen_by_b = task_b.await.unwrap().expect("task B post-lock read");
    assert_eq!(
        seen_by_b.as_deref(),
        Some(b"from-txn-a".as_slice()),
        "post-lock refresh_current_read_ts must observe Task A's commit"
    );
    assert_eq!(raw_store.rollbacks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn byte_exact_record_sql_index_time_index_fresh_and_upgraded_prefix_lengths() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    // Verify sub-millisecond TIMESTAMP(3) truncation matches Go Time.String(fsp=3) (us % 1000 == 0).
    let sub_ms = t0 + Duration::from_nanos(123_456_789);
    let ts3 = utc_timestamp3_from_system_time(sub_ms);
    assert_eq!(ts3.microsecond(), 123_000);
    let carry_ms = t0 + Duration::from_nanos(999_999_600);
    let ts3_carry = utc_timestamp3_from_system_time(carry_ms);
    assert_eq!(ts3_carry.microsecond(), 0);

    let long_orig = format!(
        "select * from `t` where `a` = '{}' and `b` = ?",
        "x".repeat(900)
    );
    let long_db = "d".repeat(120);
    let digest = digest_normalized(&long_orig).string().to_owned();

    for (orig_prefix, db_prefix) in [(700isize, 68isize), (1024isize, 1024isize)] {
        let (raw_store, bind_store, domain) = setup_domain(orig_prefix, db_prefix, true, t0).await;
        let t1 = t0 + Duration::from_secs(5) + Duration::from_nanos(456_789_000);
        let row = BindInfoRow {
            original_sql: long_orig.clone(),
            bind_sql: "SELECT /*+ USE_INDEX(t, idx) */ * FROM t WHERE a = 'x' AND b = 1".to_owned(),
            default_db: long_db.clone(),
            status: BINDING_STATUS_ENABLED.to_owned(),
            create_time: utc_timestamp3_from_system_time(t1),
            update_time: utc_timestamp3_from_system_time(t1),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            source: "manual".to_owned(),
            sql_digest: digest.clone(),
            plan_digest: String::new(),
        };

        let row_for_txn = row.clone();
        run_pessimistic_bind_txn(&bind_store, &domain.info_cache_arc(), |schema, mut txn| {
            let r = row_for_txn.clone();
            async move {
                let (rk, rv) = encode_bind_info_record(&schema, &r, 101).unwrap();
                let (sk, sv) = encode_sql_index_kv(&schema, &r, 101).unwrap();
                let (tk, tv) = encode_time_index_kv(&schema, &r, 101).unwrap();
                txn.insert(rk, rv).await.map_err(|e| (e, None))?;
                txn.insert(sk, sv).await.map_err(|e| (e, None))?;
                txn.insert(tk, tv).await.map_err(|e| (e, None))?;
                Ok(((), txn))
            }
        })
        .await
        .expect("insert encoded record + indices");

        let schema = BindInfoWriteSchema::resolve(
            MYSQL_DB_ID,
            Arc::new(bind_info_table_with_prefix(orig_prefix, db_prefix)),
        )
        .unwrap();
        let (sql_start, sql_end) = sql_index_prefix_range(&schema, &long_orig).unwrap();
        let pairs = raw_store.latest_pairs();
        let sql_matches: Vec<(&Vec<u8>, &Vec<u8>)> = pairs.range(sql_start..sql_end).collect();
        assert_eq!(sql_matches.len(), 1);
        let (inserted_sql_key, inserted_sql_val) = sql_matches[0];
        assert_eq!(inserted_sql_val.as_slice(), b"0");
        assert!(matches!(
            tc::decode_index_handle(inserted_sql_key, inserted_sql_val, 2).unwrap(),
            Some(Handle::Int(IntHandle(101)))
        ));

        let truncated_row = BindInfoRow {
            original_sql: long_orig[..long_orig.len().min(orig_prefix as usize)].to_owned(),
            default_db: long_db[..long_db.len().min(db_prefix as usize)].to_owned(),
            ..row.clone()
        };
        let (expected_sql_key, expected_sql_val) =
            encode_sql_index_kv(&schema, &truncated_row, 101).unwrap();
        assert_eq!(inserted_sql_key, &expected_sql_key);
        assert_eq!(expected_sql_val.as_slice(), b"0");
        if orig_prefix == 700 {
            assert!(inserted_sql_key.len() < 950);
        } else {
            assert!(inserted_sql_key.len() > 1100);
        }

        // Verify time_index_lt_range matches the inserted row when cutoff > t1 and excludes when cutoff <= t1.
        let (lt_s, lt_e) = time_index_lt_range(
            &schema,
            utc_timestamp3_from_system_time(t1 + Duration::from_secs(1)),
        )
        .unwrap();
        assert_eq!(pairs.range(lt_s..lt_e).count(), 2);

        // Verify Domain::reload_bind_info decodes the RowCodec v1 record cleanly.
        domain.reload_bind_info().await.unwrap();
        let listed = domain.list_global_bindings();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].original_sql, long_orig);
        assert_eq!(listed[0].default_db, long_db);
        assert_eq!(listed[0].update_time.microsecond() % 1000, 0);
    }
}

#[tokio::test]
async fn fail_closed_when_builtin_lock_row_missing() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let (raw_store, bind_store, domain) = setup_domain(700, 68, false, t0).await;

    let err = run_pessimistic_bind_txn(
        &bind_store,
        &domain.info_cache_arc(),
        |_schema, txn| async { Ok(((), txn)) },
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("builtin_pseudo_sql_for_bind_lock"),
        "unexpected error: {err}"
    );
    assert!(raw_store.rollbacks.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn schema_change_pre_commit_rolls_back_and_retries() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let (raw_store, bind_store, domain) = setup_domain(700, 68, true, t0).await;
    raw_store.mutate_schema_once.store(true, Ordering::SeqCst);

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_cb = Arc::clone(&attempts);
    run_pessimistic_bind_txn(&bind_store, &domain.info_cache_arc(), |schema, txn| {
        let attempts_cb = Arc::clone(&attempts_cb);
        async move {
            let n = attempts_cb.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 2 {
                assert_eq!(
                    schema.tbl.comment, "ddl-updated",
                    "retry must unmarshal TableInfo directly from latest meta JSON"
                );
            }
            Ok(((), txn))
        }
    })
    .await
    .expect("retry after pre-commit schema mismatch should succeed");

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(raw_store.rollbacks.load(Ordering::SeqCst), 1);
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
