//! Unit & lifecycle tests for D06.4 part 2 cached tables (`specs/D06.4-table/cached-table-spec.md` §7):
//! - Read-side remote lock state machine (`Load`, `LockForRead`, `RenewReadLease`, local fast path)
//! - ABA failpoint reproduction (Go `TestRenewLeaseABAFailPoint`) without failpoints
//! - Concurrent `renew_lease` + `load_data_from_original_table` interleaving
//! - `ImmutableKvCache` point/range/reverse lookup & load-side size guardrail
//! - InfoSchemaV2 lifecycle: unrelated DDL preserves hot cache, `NOCACHE`/`DROP` cancels tasks,
//!   and SIEVE eviction reloads via `Factory` (`CachedTable::init`).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use tidb_base::{Error, mysql};
use tidb_infoschema::autoid::{Allocators, Requirement};
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_infoschema::meta::{Mutator, new_reader};
use tidb_infoschema::table::{
    CachedTableLockType, ImmutableKvCache, ImmutableKvCacheBuilder, TableCacheMetaRow,
    TableCacheMetaStore, TableCacheMetaTxn, TableCacheRuntime, TableSnapshotLoader,
    table_from_meta,
};
use tidb_infoschema::tables::cache::{CachedTableImpl, lease_from_ts, new_mem_buffer};
use tidb_infoschema::tables::state_remote::{StateRemote, new_state_remote};
use tidb_infoschema::{new_builder, new_data, table_cache_factory};
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter, KvFuture,
    OptionValue, Request, Response, Retriever, Snapshot, Storage, Transaction, TxnOption,
    ValueEntry,
};
use tidb_kv::version::{Version, new_version};
use tidb_model::{
    ActionAlterCacheTable, ActionCreateTable, ColumnInfo, DBInfo, SchemaDiff, StatePublic,
    TableCacheStatusDisable, TableCacheStatusEnable, TableInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

fn ts_ms(ms: u64) -> u64 {
    ms << 18
}

fn make_cached_table_info(id: i64, name: &str, cached: bool) -> Arc<TableInfo> {
    let mut ft = FieldType::default();
    ft.set_type(mysql::TypeLonglong);
    let col = ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    };
    Arc::new(TableInfo {
        id,
        name: CIStr::new(name),
        columns: Some(vec![Arc::new(col)]),
        state: StatePublic,
        table_cache_status_type: if cached {
            TableCacheStatusEnable
        } else {
            TableCacheStatusDisable
        },
        ..Default::default()
    })
}

// ---------------------------------------------------------------------------
// In-memory mock TableCacheMetaStore
// ---------------------------------------------------------------------------

struct MockMetaState {
    rows: HashMap<i64, TableCacheMetaRow>,
    now_ts: u64,
    txn_count: usize,
    commit_count: usize,
    rollback_count: usize,
    fail_commit: Option<String>,
    /// Optional barrier triggered inside `begin_optimistic` before returning the txn.
    before_load_hook:
        Option<Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>>,
}

struct MockMetaStore {
    state: Arc<Mutex<MockMetaState>>,
}

impl MockMetaStore {
    fn new(now_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            state: Arc::new(Mutex::new(MockMetaState {
                rows: HashMap::new(),
                now_ts: ts_ms(now_ms),
                txn_count: 0,
                commit_count: 0,
                rollback_count: 0,
                fail_commit: None,
                before_load_hook: None,
            })),
        })
    }

    fn set_row(&self, tid: i64, row: TableCacheMetaRow) {
        self.state.lock().rows.insert(tid, row);
    }

    fn row(&self, tid: i64) -> Option<TableCacheMetaRow> {
        self.state.lock().rows.get(&tid).copied()
    }

    fn set_now_ms(&self, ms: u64) {
        self.state.lock().now_ts = ts_ms(ms);
    }

    fn txn_count(&self) -> usize {
        self.state.lock().txn_count
    }

    fn rollback_count(&self) -> usize {
        self.state.lock().rollback_count
    }
}

struct MockMetaTxn {
    state: Arc<Mutex<MockMetaState>>,
    start_ts: u64,
    pending: Vec<(i64, TableCacheMetaRow)>,
}

#[async_trait]
impl TableCacheMetaTxn for MockMetaTxn {
    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    async fn load_meta_row(&mut self, tid: i64) -> Result<TableCacheMetaRow, Error> {
        let hook = self.state.lock().before_load_hook.clone();
        if let Some(h) = hook {
            h().await;
        }
        let guard = self.state.lock();
        guard
            .rows
            .get(&tid)
            .copied()
            .ok_or_else(|| tidb_base::errors::new(format!("table_cache_meta tid not exist {tid}")))
    }

    async fn update_meta_row(
        &mut self,
        tid: i64,
        lock_type: CachedTableLockType,
        lease: u64,
        old_read_lease: u64,
    ) -> Result<(), Error> {
        self.pending.push((
            tid,
            TableCacheMetaRow {
                lock_type,
                lease,
                old_read_lease,
            },
        ));
        Ok(())
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        let mut guard = self.state.lock();
        if let Some(msg) = guard.fail_commit.take() {
            return Err(tidb_base::errors::new(msg));
        }
        for (tid, row) in self.pending {
            guard.rows.insert(tid, row);
        }
        guard.commit_count += 1;
        Ok(())
    }

    async fn rollback(self: Box<Self>) -> Result<(), Error> {
        self.state.lock().rollback_count += 1;
        Ok(())
    }
}

#[async_trait]
impl TableCacheMetaStore for MockMetaStore {
    async fn begin_optimistic(&self) -> Result<Box<dyn TableCacheMetaTxn>, Error> {
        let mut guard = self.state.lock();
        guard.txn_count += 1;
        let start_ts = guard.now_ts;
        Ok(Box::new(MockMetaTxn {
            state: Arc::clone(&self.state),
            start_ts,
            pending: Vec::new(),
        }))
    }

    async fn load_meta_row(&self, tid: i64) -> Result<TableCacheMetaRow, Error> {
        let guard = self.state.lock();
        guard
            .rows
            .get(&tid)
            .copied()
            .ok_or_else(|| tidb_base::errors::new(format!("table_cache_meta tid not exist {tid}")))
    }
}

// ---------------------------------------------------------------------------
// Mock TableSnapshotLoader
// ---------------------------------------------------------------------------

struct MockSnapshotLoader {
    pairs: Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
    scan_start_ts: AtomicU64,
    scan_count: AtomicUsize,
    gate_entered: Arc<Notify>,
    gate_release: Arc<Notify>,
    use_gate: AtomicBool,
    cancelled_seen: Arc<AtomicBool>,
    override_max_bytes: Mutex<Option<usize>>,
}

impl MockSnapshotLoader {
    fn new(pairs: Vec<(Vec<u8>, Vec<u8>)>, scan_start_ts: u64) -> Arc<Self> {
        Arc::new(Self {
            pairs: Mutex::new(pairs),
            scan_start_ts: AtomicU64::new(scan_start_ts),
            scan_count: AtomicUsize::new(0),
            gate_entered: Arc::new(Notify::new()),
            gate_release: Arc::new(Notify::new()),
            use_gate: AtomicBool::new(false),
            cancelled_seen: Arc::new(AtomicBool::new(false)),
            override_max_bytes: Mutex::new(None),
        })
    }
}

#[async_trait]
impl TableSnapshotLoader for MockSnapshotLoader {
    async fn scan_table_kv(
        &self,
        _table_id: i64,
        max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<(ImmutableKvCache, u64), Error> {
        self.scan_count.fetch_add(1, Ordering::SeqCst);
        if self.use_gate.load(Ordering::SeqCst) {
            self.gate_entered.notify_waiters();
            tokio::select! {
                _ = self.gate_release.notified() => {}
                _ = cancel.cancelled() => {
                    self.cancelled_seen.store(true, Ordering::SeqCst);
                    return Err(tidb_base::errors::new("cancelled"));
                }
            }
        }
        if cancel.is_cancelled() {
            self.cancelled_seen.store(true, Ordering::SeqCst);
            return Err(tidb_base::errors::new("cancelled"));
        }
        let limit = self.override_max_bytes.lock().unwrap_or(max_bytes);
        let mut b = ImmutableKvCacheBuilder::new(limit);
        let pairs = self.pairs.lock().clone();
        for (k, v) in pairs {
            b.push(&k, &v)?;
        }
        Ok((b.finish(), self.scan_start_ts.load(Ordering::SeqCst)))
    }
}

// ---------------------------------------------------------------------------
// 1. StateRemote state machine tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn state_remote_lock_for_read_transitions_and_local_fast_path() {
    let store = MockMetaStore::new(10_000);
    let tid = 100;
    let mut handle = new_state_remote(Arc::clone(&store) as Arc<dyn TableCacheMetaStore>);

    // Missing row error message matches Go state_remote.go:440.
    let err = handle.load(tid).await.unwrap_err();
    assert!(
        err.to_string()
            .contains(&format!("table_cache_meta tid not exist {tid}")),
        "unexpected err: {err}"
    );

    // NONE -> READ (preserves oldReadLease).
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::None,
            lease: ts_ms(10_500),
            old_read_lease: ts_ms(9_000),
        },
    );
    let ok = handle.lock_for_read(tid, ts_ms(13_000)).await.unwrap();
    assert!(ok);
    let row = store.row(tid).unwrap();
    assert_eq!(row.lock_type, CachedTableLockType::Read);
    assert_eq!(row.lease, ts_ms(13_000));
    assert_eq!(row.old_read_lease, ts_ms(9_000));

    // READ with smaller new_lease -> succeeds, never decreases remote lease.
    let ok = handle.lock_for_read(tid, ts_ms(12_000)).await.unwrap();
    assert!(ok);
    assert_eq!(store.row(tid).unwrap().lease, ts_ms(13_000));

    // Active INTEND -> rejected, updates local cached state.
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::Intend,
            lease: ts_ms(20_000),
            old_read_lease: ts_ms(13_000),
        },
    );
    let txns_before = store.txn_count();
    let ok = handle.lock_for_read(tid, ts_ms(15_000)).await.unwrap();
    assert!(!ok);
    assert_eq!(store.txn_count(), txns_before + 1);
    assert_eq!(handle.local_state().0, CachedTableLockType::Intend);

    // Local fast path: h.lease (20_000) >= new_lease (18_000) and lockType == INTEND -> 0 txns!
    let ok = handle.lock_for_read(tid, ts_ms(18_000)).await.unwrap();
    assert!(!ok);
    assert_eq!(
        store.txn_count(),
        txns_before + 1,
        "local fast path must skip remote txn"
    );

    // Active WRITE -> rejected (new_lease > local 20_000 bypasses fast path).
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::Write,
            lease: ts_ms(25_000),
            old_read_lease: 0,
        },
    );
    let ok = handle.lock_for_read(tid, ts_ms(22_000)).await.unwrap();
    assert!(!ok);
    assert_eq!(handle.local_state().0, CachedTableLockType::Write);

    // Expired orphan WRITE lock (now > remote.lease):
    // - historical read with new_lease <= now -> rejected without write
    store.set_now_ms(30_000);
    let ok = handle.lock_for_read(tid, ts_ms(28_000)).await.unwrap();
    assert!(!ok);
    assert_eq!(
        store.row(tid).unwrap().lock_type,
        CachedTableLockType::Write
    );

    // - live read with new_lease > now -> clears orphan WRITE to READ.
    let ok = handle.lock_for_read(tid, ts_ms(33_000)).await.unwrap();
    assert!(ok);
    let row = store.row(tid).unwrap();
    assert_eq!(row.lock_type, CachedTableLockType::Read);
    assert_eq!(row.lease, ts_ms(33_000));
}

#[tokio::test]
async fn state_remote_renew_read_lease_and_aba_protection() {
    let store = MockMetaStore::new(10_000);
    let tid = 101;
    let mut handle = new_state_remote(Arc::clone(&store) as Arc<dyn TableCacheMetaStore>);

    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::Read,
            lease: ts_ms(13_000),
            old_read_lease: ts_ms(7_000),
        },
    );

    // Normal extend: old_local == remote, new_value > remote.
    let renewed = handle
        .renew_read_lease(tid, ts_ms(13_000), ts_ms(15_000))
        .await
        .unwrap();
    assert_eq!(renewed, ts_ms(15_000));
    assert_eq!(store.row(tid).unwrap().lease, ts_ms(15_000));
    assert_eq!(store.row(tid).unwrap().old_read_lease, ts_ms(7_000));

    // Never decrease: new_value <= remote -> returns remote without lowering it.
    let renewed = handle
        .renew_read_lease(tid, ts_ms(15_000), ts_ms(14_000))
        .await
        .unwrap();
    assert_eq!(renewed, ts_ms(15_000));
    assert_eq!(store.row(tid).unwrap().lease, ts_ms(15_000));

    // Other node advanced remote lease to 18_000, while now (12_000) < old_local (15_000):
    // overlapping immutable window => returns remote lease 18_000.
    store.set_now_ms(12_000);
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::Read,
            lease: ts_ms(18_000),
            old_read_lease: ts_ms(7_000),
        },
    );
    let renewed = handle
        .renew_read_lease(tid, ts_ms(15_000), ts_ms(16_000))
        .await
        .unwrap();
    assert_eq!(renewed, ts_ms(18_000));

    // ABA protection: now (15_000) >= old_local (15_000), remote is READ 22_000 (another writer
    // may have committed WRITE between 15_000 and the new READ) => MUST return 0!
    store.set_now_ms(15_000);
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::Read,
            lease: ts_ms(22_000),
            old_read_lease: ts_ms(7_000),
        },
    );
    let renewed = handle
        .renew_read_lease(tid, ts_ms(15_000), ts_ms(25_000))
        .await
        .unwrap();
    assert_eq!(renewed, 0, "ABA window must reject renewal");

    // Non-READ lock -> returns 0.
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::Intend,
            lease: ts_ms(22_000),
            old_read_lease: ts_ms(15_000),
        },
    );
    assert_eq!(
        handle
            .renew_read_lease(tid, ts_ms(22_000), ts_ms(25_000))
            .await
            .unwrap(),
        0
    );

    // Expired remote READ lease (now >= remote.lease) -> returns 0.
    store.set_now_ms(22_000);
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::Read,
            lease: ts_ms(22_000),
            old_read_lease: 0,
        },
    );
    assert_eq!(
        handle
            .renew_read_lease(tid, ts_ms(22_000), ts_ms(25_000))
            .await
            .unwrap(),
        0
    );

    // Error inside txn rolls back cleanly.
    let rb_before = store.rollback_count();
    let err = handle
        .renew_read_lease(9999, ts_ms(22_000), ts_ms(25_000))
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("table_cache_meta tid not exist 9999")
    );
    assert_eq!(store.rollback_count(), rb_before + 1);
}

// ---------------------------------------------------------------------------
// 2. CachedTableImpl ABA & concurrent load+renew race tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cached_table_aba_failpoint_reproduction() {
    let tid = 200;
    let lease_dur = Duration::from_secs(3);
    let store = MockMetaStore::new(10_000);
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::None,
            lease: 0,
            old_read_lease: 0,
        },
    );
    let loader = MockSnapshotLoader::new(vec![(b"k1".to_vec(), b"v1".to_vec())], ts_ms(10_000));
    let rt = Arc::new(TableCacheRuntime::new(
        Arc::clone(&store) as Arc<dyn TableCacheMetaStore>,
        Arc::clone(&loader) as Arc<dyn TableSnapshotLoader>,
        tokio::runtime::Handle::current(),
        CancellationToken::new(),
    ));

    let tbl_ref = table_from_meta(
        Allocators::default(),
        make_cached_table_info(tid, "ct", true),
    )
    .unwrap();
    let ct = tbl_ref.as_cached_table().unwrap();
    ct.init(Arc::clone(&rt)).unwrap();
    assert!(ct.is_initialized());

    // Cold read miss -> trigger async UpdateLockForRead.
    let (snap, loading) = ct.try_read_from_cache(ts_ms(10_000), lease_dur);
    assert!(snap.is_none() && !loading);
    ct.update_lock_for_read(ts_ms(10_000), lease_dur);

    // Wait until snapshot is loaded (lease = 13_000).
    let ct_impl = tbl_ref.as_any().downcast_ref::<CachedTableImpl>().unwrap();
    for _ in 0..100 {
        if let Some((_, _, _, true)) = ct_impl.cache_state_for_test() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (snap, loading) = ct.try_read_from_cache(ts_ms(10_500), lease_dur);
    assert!(!loading);
    assert_eq!(snap.unwrap().get(b"k1"), Some(b"v1".as_slice()));

    // Install ABA pause hook right before RenewReadLease reads the row.
    let renew_paused = Arc::new(Notify::new());
    let renew_release = Arc::new(Notify::new());
    {
        let p = Arc::clone(&renew_paused);
        let r = Arc::clone(&renew_release);
        store.state.lock().before_load_hook = Some(Arc::new(move || {
            let p = Arc::clone(&p);
            let r = Arc::clone(&r);
            Box::pin(async move {
                p.notify_waiters();
                r.notified().await;
            })
        }));
    }

    // Read at 12_000 ms (distance = 1_000 ms <= 1_500 ms = lease/2) spawns renew_lease.
    // Note: renew_lease txn starts AFTER we advance now_ms to 13_500 in the simulated ABA!
    store.set_now_ms(13_500);
    let (snap, loading) = ct.try_read_from_cache(ts_ms(12_000), lease_dur);
    assert!(!loading);
    assert!(snap.is_some());

    // Wait for renew_lease to pause before loading remote row.
    renew_paused.notified().await;
    // Simulate intervening writer: WRITE -> another node acquires new READ with lease 18_000.
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::Read,
            lease: ts_ms(18_000),
            old_read_lease: ts_ms(13_000),
        },
    );
    store.state.lock().before_load_hook = None;
    renew_release.notify_waiters();

    // Wait briefly for renew_lease to finish.
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Stale local lease MUST NOT have been extended to 18_000!
    let (_, _, local_lease, _) = ct_impl.cache_state_for_test().unwrap();
    assert_eq!(
        local_lease,
        ts_ms(13_000),
        "ABA renew must NOT extend stale cached snapshot"
    );
    // Reading at 13_500 MUST miss so the reader falls back to TiKV and reloads fresh data.
    let (snap, loading) = ct.try_read_from_cache(ts_ms(13_500), lease_dur);
    assert!(snap.is_none() && !loading);
}

#[tokio::test]
async fn cached_table_concurrent_renew_and_load_preserves_both_snapshot_and_lease() {
    let tid = 201;
    let lease_dur = Duration::from_secs(4);
    let store = MockMetaStore::new(10_000);
    store.set_row(
        tid,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::None,
            lease: 0,
            old_read_lease: 0,
        },
    );
    let loader = MockSnapshotLoader::new(
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
        ],
        ts_ms(10_200),
    );
    loader.use_gate.store(true, Ordering::SeqCst);

    let rt = Arc::new(TableCacheRuntime::new(
        Arc::clone(&store) as Arc<dyn TableCacheMetaStore>,
        Arc::clone(&loader) as Arc<dyn TableSnapshotLoader>,
        tokio::runtime::Handle::current(),
        CancellationToken::new(),
    ));

    let tbl_ref = table_from_meta(
        Allocators::default(),
        make_cached_table_info(tid, "ct2", true),
    )
    .unwrap();
    let ct = tbl_ref.as_cached_table().unwrap();
    let ct_impl = tbl_ref.as_any().downcast_ref::<CachedTableImpl>().unwrap();
    ct.init(Arc::clone(&rt)).unwrap();

    let metrics_before = tidb_metrics::load_table_cache_duration_count();
    ct.update_lock_for_read(ts_ms(10_000), lease_dur);

    // Wait until loader is paused mid-scan.
    loader.gate_entered.notified().await;

    // While loading, TryReadFromCache at 12_500 (distance 1_500 <= 2_000 = lease/2) sees loading=true
    // AND triggers renew_lease to 16_500!
    store.set_now_ms(12_500);
    let (snap, loading) = ct.try_read_from_cache(ts_ms(12_500), lease_dur);
    assert!(snap.is_none() && loading);

    // Wait until renew_lease updates local atomic lease to 16_500.
    for _ in 0..100 {
        if let Some((_, _, lease, false)) = ct_impl.cache_state_for_test()
            && lease == ts_ms(16_500)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(ct_impl.cache_state_for_test().unwrap().2, ts_ms(16_500));

    // Now release the loader and verify BOTH the loaded snapshot AND the renewed lease survive!
    loader.gate_release.notify_waiters();
    for _ in 0..100 {
        if let Some((_, _, _, true)) = ct_impl.cache_state_for_test() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (_, start_ts, lease, has_snap) = ct_impl.cache_state_for_test().unwrap();
    assert!(has_snap, "snapshot must be installed");
    assert_eq!(start_ts, ts_ms(10_200));
    assert_eq!(
        lease,
        ts_ms(16_500),
        "renewed lease must not be clobbered by load completion"
    );
    assert!(
        tidb_metrics::load_table_cache_duration_count() > metrics_before,
        "LoadTableCacheDurationHistogram must record load duration"
    );
    assert_eq!(ct_impl.total_size(), 4);
}

#[tokio::test]
async fn immutable_kv_cache_ops_and_size_guardrail() {
    let mut b = new_mem_buffer(64);
    b.push(b"k1", b"v1").unwrap();
    b.push(b"k2", b"v22").unwrap();
    b.push(b"k4", b"v4444").unwrap();
    // Out-of-order key rejected.
    assert!(b.push(b"k3", b"v3").is_err());
    // Duplicate key rejected.
    assert!(b.push(b"k4", b"dup").is_err());
    // Guardrail exceeded rejected.
    assert!(b.push(b"k5", &[b'x'; 64]).is_err());

    let cache = b.finish();
    assert_eq!(cache.len(), 3);
    assert_eq!(cache.raw_kv_bytes(), (2 + 2) + (2 + 3) + (2 + 5));
    assert_eq!(cache.get(b"k1"), Some(b"v1".as_slice()));
    assert_eq!(cache.get(b"k2"), Some(b"v22".as_slice()));
    assert_eq!(cache.get(b"k3"), None);
    assert_eq!(cache.get(b"k4"), Some(b"v4444".as_slice()));

    let range: Vec<_> = cache.iter_range(b"k1", b"k4").collect();
    assert_eq!(
        range,
        vec![
            (b"k1".as_slice(), b"v1".as_slice()),
            (b"k2".as_slice(), b"v22".as_slice())
        ]
    );
    let unbounded: Vec<_> = cache.iter_range(b"k2", b"").collect();
    assert_eq!(unbounded.len(), 2);
    let rev: Vec<_> = cache.iter_reverse(b"k4").collect();
    assert_eq!(
        rev,
        vec![
            (b"k2".as_slice(), b"v22".as_slice()),
            (b"k1".as_slice(), b"v1".as_slice())
        ]
    );

    // Lease helper matches Go oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(dur)).
    assert_eq!(
        lease_from_ts(ts_ms(1_000) | 42, Duration::from_secs(3)),
        ts_ms(4_000)
    );
}

// ---------------------------------------------------------------------------
// 3. InfoSchemaV2 lifecycle: unrelated DDL, NOCACHE drop cancel, SIEVE reload
// ---------------------------------------------------------------------------

struct MemMetaSnapshot {
    kv: Mutex<HashMap<Vec<u8>, Vec<u8>>>,
}

impl MemMetaSnapshot {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            kv: Mutex::new(HashMap::new()),
        })
    }
}

struct KeyVecIter {
    entries: Vec<(Key, Vec<u8>)>,
    pos: usize,
}

impl tidb_kv::kv::Iterator for KeyVecIter {
    fn valid(&self) -> bool {
        self.pos < self.entries.len()
    }
    fn key(&self) -> &Key {
        static EMPTY: Key = Key(Vec::new());
        self.entries.get(self.pos).map_or(&EMPTY, |(k, _)| k)
    }
    fn value(&self) -> &[u8] {
        self.entries
            .get(self.pos)
            .map_or(&[], |(_, v)| v.as_slice())
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        self.pos += 1;
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

impl Getter for MemMetaSnapshot {
    fn get<'a>(
        &'a self,
        _ctx: &'a tidb_kv::Context,
        k: &'a Key,
        _opts: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        let v = self.kv.lock().get(&k.0).cloned();
        Box::pin(async move {
            match v {
                Some(bytes) => Ok(tidb_kv::kv::new_value_entry(bytes, 0)),
                None => Err(tidb_kv::error::ErrNotExist.clone()),
            }
        })
    }
}

impl Retriever for MemMetaSnapshot {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        let mut entries: Vec<(Key, Vec<u8>)> = self
            .kv
            .lock()
            .iter()
            .filter(|(key, _)| {
                key.as_slice() >= k.0.as_slice()
                    && (upper_bound.0.is_empty() || key.as_slice() < upper_bound.0.as_slice())
            })
            .map(|(k, v)| (Key(k.clone()), v.clone()))
            .collect();
        entries.sort_by(|a, b| a.0.0.cmp(&b.0.0));
        Box::pin(async move {
            let it: Box<dyn tidb_kv::kv::Iterator + 'a> = Box::new(KeyVecIter { entries, pos: 0 });
            Ok(it)
        })
    }

    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        lower_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        let mut entries: Vec<(Key, Vec<u8>)> = self
            .kv
            .lock()
            .iter()
            .filter(|(key, _)| {
                (k.0.is_empty() || key.as_slice() < k.0.as_slice())
                    && key.as_slice() >= lower_bound.0.as_slice()
            })
            .map(|(k, v)| (Key(k.clone()), v.clone()))
            .collect();
        entries.sort_by(|a, b| b.0.0.cmp(&a.0.0));
        Box::pin(async move {
            let it: Box<dyn tidb_kv::kv::Iterator + 'a> = Box::new(KeyVecIter { entries, pos: 0 });
            Ok(it)
        })
    }
}

impl BatchGetter for MemMetaSnapshot {
    fn batch_get<'a>(
        &'a self,
        _ctx: &'a tidb_kv::Context,
        keys: &'a [Key],
        _opts: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        let map = self.kv.lock();
        let mut out = HashMap::new();
        for k in keys {
            if let Some(v) = map.get(&k.0) {
                out.insert(k.0.clone(), tidb_kv::kv::new_value_entry(v.clone(), 0));
            }
        }
        Box::pin(async move { Ok(out) })
    }
}

impl Snapshot for MemMetaSnapshot {
    fn set_option(&self, _opt: isize, _val: OptionValue) {}
}

struct DummyClient;
impl Client for DummyClient {
    fn send(
        &self,
        _ctx: &tidb_kv::Context,
        _req: &Request,
        _vars: Option<Box<dyn std::any::Any + Send + Sync>>,
        _opt: &ClientSendOption,
    ) -> Box<dyn Response> {
        unimplemented!()
    }
    fn is_request_type_supported(&self, _req_type: i64, _sub_type: i64) -> bool {
        false
    }
}

struct MemMetaStorage {
    snap: Arc<MemMetaSnapshot>,
}

impl Storage for MemMetaStorage {
    fn begin<'a>(&'a self, _opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Err(tidb_base::errors::new("unused")) })
    }
    fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
        Arc::clone(&self.snap) as Arc<dyn Snapshot>
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(DummyClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mem-meta".to_owned()
    }
    fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(new_version(1)) })
    }
    fn name(&self) -> String {
        "mem-meta".to_owned()
    }
    fn describe(&self) -> String {
        "mem-meta".to_owned()
    }
    fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
        0
    }
}

struct MockRequirement {
    store: Arc<dyn Storage>,
}

impl Requirement for MockRequirement {
    fn store(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.store)
    }
}

/// Helper encoding a `tidb-infoschema` `structure` hash entry (`mDBs` -> `DB:<id>`) into
/// `MemMetaSnapshot` so `Mutator::get_database` succeeds.
fn put_meta_db(snap: &MemMetaSnapshot, db: &DBInfo) {
    let field = tidb_infoschema::meta::db_key_of(db.id);
    let mut enc = Vec::new();
    enc.push(b'm');
    tidb_codec::encode_bytes(&mut enc, b"DBs");
    tidb_codec::encode_uint(&mut enc, b'h' as u64);
    tidb_codec::encode_bytes(&mut enc, &field);
    let json = db.marshal_json().unwrap().into_bytes();
    snap.kv.lock().insert(enc, json);
}

/// Helper encoding a `tidb-infoschema` `structure` hash entry (`mDB:<id>`, `Table:<tid>`) into
/// `MemMetaSnapshot` so `Mutator::get_table` and SIEVE eviction reload can read it back.
fn put_meta_table(snap: &MemMetaSnapshot, db_id: i64, tbl: &TableInfo) {
    let db_key = tidb_infoschema::meta::db_key_of(db_id);
    let field = tidb_infoschema::meta::table_key_of(tbl.id);
    let mut enc = Vec::new();
    enc.push(b'm');
    tidb_codec::encode_bytes(&mut enc, &db_key);
    tidb_codec::encode_uint(&mut enc, b'h' as u64);
    tidb_codec::encode_bytes(&mut enc, &field);
    let json = tbl.marshal_json().unwrap().into_bytes();
    snap.kv.lock().insert(enc, json);
}

#[tokio::test]
async fn infoschema_v2_unrelated_ddl_nocache_cancel_and_sieve_reload() {
    let snap = MemMetaSnapshot::new();
    let req: Arc<dyn Requirement> = Arc::new(MockRequirement {
        store: Arc::new(MemMetaStorage {
            snap: Arc::clone(&snap),
        }),
    });

    let tid_cached = 501;
    let tid_other = 502;
    let db_id = 10;

    let tbl_cached = make_cached_table_info(tid_cached, "hot_cache", true);
    let tbl_other = make_cached_table_info(tid_other, "other_tbl", false);
    put_meta_table(&snap, db_id, &tbl_cached);
    put_meta_table(&snap, db_id, &tbl_other);

    let store = MockMetaStore::new(10_000);
    store.set_row(
        tid_cached,
        TableCacheMetaRow {
            lock_type: CachedTableLockType::None,
            lease: 0,
            old_read_lease: 0,
        },
    );
    let loader = MockSnapshotLoader::new(vec![(b"r1".to_vec(), b"val1".to_vec())], ts_ms(10_000));
    let rt = Arc::new(TableCacheRuntime::new(
        Arc::clone(&store) as Arc<dyn TableCacheMetaStore>,
        Arc::clone(&loader) as Arc<dyn TableSnapshotLoader>,
        tokio::runtime::Handle::current(),
        CancellationToken::new(),
    ));
    let factory = table_cache_factory(Arc::clone(&rt));

    let data = new_data();
    let mut db = DBInfo {
        id: db_id,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    put_meta_db(&snap, &db);
    db.deprecated.tables = Some(vec![Arc::clone(&tbl_cached)]);

    // Version 1: full load with Factory -> cached table is initialized!
    let mut b1 = new_builder(
        Some(Arc::clone(&req)),
        Some(Arc::clone(&factory)),
        Arc::clone(&data),
    );
    b1.init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    let is1 = b1.build(ts_ms(10_000)).await;
    let t1 = is1
        .table_by_name(
            IsCtx::default(),
            &CIStr::new("test"),
            &CIStr::new("hot_cache"),
        )
        .await
        .unwrap();
    assert!(t1.as_cached_table().unwrap().is_initialized());

    // Load hot cache data into t1.
    t1.as_cached_table()
        .unwrap()
        .update_lock_for_read(ts_ms(10_000), Duration::from_secs(5));
    for _ in 0..100 {
        let (s, _) = t1
            .as_cached_table()
            .unwrap()
            .try_read_from_cache(ts_ms(10_100), Duration::from_secs(5));
        if s.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Version 2: unrelated DDL (create other_tbl) -> hot_cache MUST stay the exact same Arc!
    let mut b2 = new_builder(
        Some(Arc::clone(&req)),
        Some(Arc::clone(&factory)),
        Arc::clone(&data),
    );
    b2.init_with_old_info_schema(&is1).unwrap();
    let m: Mutator = new_reader(Arc::clone(&snap) as Arc<dyn Snapshot>);
    b2.apply_diff(
        &m,
        &SchemaDiff {
            version: 2,
            type_: ActionCreateTable,
            schema_id: db_id,
            table_id: tid_other,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let is2 = b2.build(ts_ms(10_200)).await;
    let t2 = is2
        .table_by_name(
            IsCtx::default(),
            &CIStr::new("test"),
            &CIStr::new("hot_cache"),
        )
        .await
        .unwrap();
    assert!(
        Arc::ptr_eq(&t1, &t2),
        "unrelated DDL must preserve the exact Arc<CachedTableImpl> and hot cache"
    );
    let (s, loading) = t2
        .as_cached_table()
        .unwrap()
        .try_read_from_cache(ts_ms(10_200), Duration::from_secs(5));
    assert!(!loading && s.unwrap().get(b"r1") == Some(b"val1".as_slice()));

    // Version 3: ALTER TABLE hot_cache NOCACHE -> replaces cached table with plain TableCommon,
    // and dropping the old table cancels any in-flight loader task!
    loader.use_gate.store(true, Ordering::SeqCst);
    store.set_now_ms(20_000);
    t2.as_cached_table()
        .unwrap()
        .update_lock_for_read(ts_ms(20_000), Duration::from_secs(5));
    loader.gate_entered.notified().await;

    let tbl_nocache = make_cached_table_info(tid_cached, "hot_cache", false);
    put_meta_table(&snap, db_id, &tbl_nocache);
    let mut b3 = new_builder(
        Some(Arc::clone(&req)),
        Some(Arc::clone(&factory)),
        Arc::clone(&data),
    );
    b3.init_with_old_info_schema(&is2).unwrap();
    b3.apply_diff(
        &m,
        &SchemaDiff {
            version: 3,
            type_: ActionAlterCacheTable,
            schema_id: db_id,
            table_id: tid_cached,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let is3 = b3.build(ts_ms(20_100)).await;
    let t3 = is3
        .table_by_name(
            IsCtx::default(),
            &CIStr::new("test"),
            &CIStr::new("hot_cache"),
        )
        .await
        .unwrap();
    assert!(t3.as_cached_table().is_none());

    // Drop old InfoSchema versions & references and GC old version entries so CachedTableImpl
    // drops and cancels the blocked loader task!
    drop(t1);
    drop(t2);
    drop(is1);
    drop(is2);
    data.gc_old_version(3);
    for _ in 0..100 {
        if loader.cancelled_seen.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        loader.cancelled_seen.load(Ordering::SeqCst),
        "dropping old CachedTableImpl after NOCACHE must cancel in-flight background load"
    );

    // SIEVE eviction reload test: load `hot_cache` into `data_small`, then shrink SIEVE capacity
    // to 1 byte via `set_cache_capacity(1)` (`set_capacity_and_wait_evict`) without mutating
    // process-global `SchemaCacheSize`. Verify `table_by_name_resident` misses SIEVE, then
    // `table_by_name` reloads via `load_table_info_once` -> `table_from_meta(..., factory)` and
    // initializes the cached table.
    loader.use_gate.store(false, Ordering::SeqCst);
    let data_small = new_data();
    let tbl_recached = make_cached_table_info(tid_cached, "hot_cache", true);
    put_meta_table(&snap, db_id, &tbl_recached);
    let mut db_small = DBInfo {
        id: db_id,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db_small.deprecated.tables = Some(vec![Arc::clone(&tbl_recached)]);
    let mut b_small = new_builder(
        Some(Arc::clone(&req)),
        Some(Arc::clone(&factory)),
        Arc::clone(&data_small),
    );
    b_small
        .init_with_db_infos(vec![db_small], Vec::new(), Vec::new(), 4)
        .await
        .unwrap();
    let is_small = b_small.build(ts_ms(30_000)).await;
    data_small.set_cache_capacity(1);
    assert!(
        is_small
            .table_by_name_resident(&CIStr::new("test"), &CIStr::new("hot_cache"))
            .unwrap()
            .is_none(),
        "hot_cache must have been evicted from SIEVE before reload check"
    );
    let reloaded = is_small
        .table_by_name(
            IsCtx::default(),
            &CIStr::new("test"),
            &CIStr::new("hot_cache"),
        )
        .await
        .unwrap();
    assert!(
        reloaded.as_cached_table().unwrap().is_initialized(),
        "SIEVE-evicted cached table reloaded via load_table_info_once must be initialized"
    );
}

#[test]
fn immutable_kv_cache_find_index_and_val_at_match_get() {
    let mut builder = ImmutableKvCacheBuilder::new(1024);
    builder.push(b"k1", b"v1").unwrap();
    builder.push(b"k2", b"").unwrap();
    builder.push(b"k4", b"v4444").unwrap();
    let cache = builder.finish();
    assert_eq!(cache.find_index(b"k0"), None);
    assert_eq!(cache.find_index(b"k1"), Some(0));
    assert_eq!(cache.val_at(0), b"v1");
    assert_eq!(cache.find_index(b"k2"), Some(1));
    assert_eq!(cache.val_at(1), b"");
    assert_eq!(cache.find_index(b"k3"), None);
    assert_eq!(cache.find_index(b"k4"), Some(2));
    assert_eq!(cache.val_at(2), b"v4444");
    assert_eq!(cache.find_index(b"k5"), None);
    for k in [b"k0".as_slice(), b"k1", b"k2", b"k3", b"k4", b"k5"] {
        assert_eq!(cache.get(k), cache.find_index(k).map(|i| cache.val_at(i)));
    }
}
