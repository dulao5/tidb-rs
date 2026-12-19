//! Runtime isolation & Domain lifecycle tests for D06.4 part 2 cached tables
//! (`specs/D06.4-table/cached-table-spec.md` §3 & §7):
//! - Under both `Topology::Steal` and `Topology::NoSteal`, slow TiKV/meta ops (200 ms) run on
//!   `ControlRuntime` while `ExecPool` calls to `TryReadFromCache` / `UpdateLockForRead` return
//!   sub-millisecond without blocking `ExecPool`.
//! - During a large table snapshot load on `ControlRuntime`, a concurrent watchdog task on
//!   `ControlRuntime` completes in `< 50 ms` (cooperative yields).
//! - `Domain::close()` cancels `table_cache_shutdown_token`, stopping active cached-table loads.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tidb_base::{Error, mysql};
use tidb_infoschema::autoid::Allocators;
use tidb_infoschema::table::{
    CachedTableLockType, ImmutableKvCache, ImmutableKvCacheBuilder, TableCacheMetaRow,
    TableCacheMetaStore, TableCacheMetaTxn, TableCacheRuntime, TableSnapshotLoader,
    table_from_meta,
};
use tidb_kv::kv::{
    Client, ClientSendOption, KvFuture, Request, Response, Snapshot, Storage, Transaction,
    TxnOption,
};
use tidb_kv::version::{Version, new_version};
use tidb_model::{ColumnInfo, StatePublic, TableCacheStatusEnable, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_runtime::control::DEFAULT_CONTROL_THREAD_NAME;
use tidb_runtime::{ControlRuntime, Runtime, RuntimeConfig, Topology};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

fn ts_ms(ms: u64) -> u64 {
    ms << 18
}

fn make_cached_tbl(tid: i64) -> Arc<TableInfo> {
    let mut ft = FieldType::default();
    ft.set_type(mysql::TypeLonglong);
    Arc::new(TableInfo {
        id: tid,
        name: CIStr::new("ct"),
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })]),
        state: StatePublic,
        table_cache_status_type: TableCacheStatusEnable,
        ..Default::default()
    })
}

struct SlowMetaStore {
    delay: Duration,
    thread_names: parking_lot::Mutex<Vec<String>>,
}

struct SlowMetaTxn {
    delay: Duration,
    start_ts: u64,
}

#[async_trait]
impl TableCacheMetaTxn for SlowMetaTxn {
    fn start_ts(&self) -> u64 {
        self.start_ts
    }
    async fn load_meta_row(&mut self, _tid: i64) -> Result<TableCacheMetaRow, Error> {
        tokio::time::sleep(self.delay).await;
        Ok(TableCacheMetaRow {
            lock_type: CachedTableLockType::None,
            lease: 0,
            old_read_lease: 0,
        })
    }
    async fn update_meta_row(
        &mut self,
        _tid: i64,
        _lock_type: CachedTableLockType,
        _lease: u64,
        _old_read_lease: u64,
    ) -> Result<(), Error> {
        Ok(())
    }
    async fn commit(self: Box<Self>) -> Result<(), Error> {
        Ok(())
    }
    async fn rollback(self: Box<Self>) -> Result<(), Error> {
        Ok(())
    }
}

#[async_trait]
impl TableCacheMetaStore for SlowMetaStore {
    async fn begin_optimistic(&self) -> Result<Box<dyn TableCacheMetaTxn>, Error> {
        let name = std::thread::current().name().unwrap_or("").to_owned();
        self.thread_names.lock().push(name);
        Ok(Box::new(SlowMetaTxn {
            delay: self.delay,
            start_ts: ts_ms(10_000),
        }))
    }
    async fn load_meta_row(&self, _tid: i64) -> Result<TableCacheMetaRow, Error> {
        tokio::time::sleep(self.delay).await;
        Ok(TableCacheMetaRow {
            lock_type: CachedTableLockType::None,
            lease: 0,
            old_read_lease: 0,
        })
    }
}

struct YieldingSlowLoader {
    rows: usize,
    per_batch_delay: Duration,
    started_tx: watch::Sender<bool>,
    finished_tx: watch::Sender<bool>,
    cancelled: Arc<AtomicBool>,
    loader_thread_name: parking_lot::Mutex<Option<String>>,
    yield_count: AtomicUsize,
}

#[async_trait]
impl TableSnapshotLoader for YieldingSlowLoader {
    async fn scan_table_kv(
        &self,
        _table_id: i64,
        max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<(ImmutableKvCache, u64), Error> {
        *self.loader_thread_name.lock() =
            Some(std::thread::current().name().unwrap_or("").to_owned());
        self.started_tx.send_replace(true);
        let mut b = ImmutableKvCacheBuilder::new(max_bytes);
        for i in 0..self.rows {
            if i % 256 == 0 {
                if cancel.is_cancelled() {
                    self.cancelled.store(true, Ordering::SeqCst);
                    return Err(tidb_base::errors::new("cancelled"));
                }
                if i > 0 {
                    self.yield_count.fetch_add(1, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    if !self.per_batch_delay.is_zero() {
                        tokio::select! {
                            _ = tokio::time::sleep(self.per_batch_delay) => {}
                            _ = cancel.cancelled() => {
                                self.cancelled.store(true, Ordering::SeqCst);
                                return Err(tidb_base::errors::new("cancelled"));
                            }
                        }
                    }
                }
            }
            let k = format!("k{i:06}");
            let v = format!("v{i:06}");
            b.push(k.as_bytes(), v.as_bytes())?;
        }
        self.finished_tx.send_replace(true);
        Ok((b.finish(), ts_ms(10_000)))
    }
}

#[test]
fn exec_pool_never_blocks_and_control_runtime_stays_responsive_under_both_topologies() {
    for topology in [Topology::Steal, Topology::NoSteal] {
        let data_rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 2,
            thread_name: "tidb-rs-worker".to_owned(),
            ..RuntimeConfig::default()
        })
        .expect("data Runtime::new");
        let ctrl = ControlRuntime::new().expect("ControlRuntime::new");

        let meta_store = Arc::new(SlowMetaStore {
            delay: Duration::from_millis(200),
            thread_names: parking_lot::Mutex::new(Vec::new()),
        });
        let (started_tx, mut started_rx) = watch::channel(false);
        let (finished_tx, mut finished_rx) = watch::channel(false);
        let loader = Arc::new(YieldingSlowLoader {
            rows: 2048,
            per_batch_delay: Duration::from_millis(5),
            started_tx,
            finished_tx,
            cancelled: Arc::new(AtomicBool::new(false)),
            loader_thread_name: parking_lot::Mutex::new(None),
            yield_count: AtomicUsize::new(0),
        });
        let rt = Arc::new(TableCacheRuntime::new(
            Arc::clone(&meta_store) as Arc<dyn TableCacheMetaStore>,
            Arc::clone(&loader) as Arc<dyn TableSnapshotLoader>,
            ctrl.handle(),
            CancellationToken::new(),
        ));

        let tbl = table_from_meta(Allocators::default(), make_cached_tbl(900)).unwrap();
        tbl.as_cached_table()
            .unwrap()
            .init(Arc::clone(&rt))
            .unwrap();

        // Execute TryReadFromCache + UpdateLockForRead ON ExecPool while meta_store takes 200 ms.
        let tbl_for_exec = Arc::clone(&tbl);
        let pool = data_rt.pool().clone();
        let exec_elapsed = data_rt.block_on(async move {
            pool.spawn_connection("cached-read-probe", async move {
                let start = Instant::now();
                let ct = tbl_for_exec.as_cached_table().unwrap();
                let (snap, loading) = ct.try_read_from_cache(ts_ms(10_000), Duration::from_secs(3));
                assert!(snap.is_none() && !loading);
                ct.update_lock_for_read(ts_ms(10_000), Duration::from_secs(3));
                start.elapsed()
            })
            .await
            .unwrap()
        });
        assert!(
            exec_elapsed < Duration::from_millis(20),
            "topology={topology:?}: ExecPool call must not block on 200 ms meta op (took {exec_elapsed:?})"
        );

        // Once loader starts on ControlRuntime, a concurrent watchdog task on ControlRuntime
        // must complete in < 50 ms. Uses sticky watch channels so multi-threaded ControlRuntime
        // cannot miss notifications.
        let watchdog_elapsed = ctrl.block_on(async {
            started_rx.wait_for(|v| *v).await.unwrap();
            let t0 = Instant::now();
            ctrl.spawn(async move {}).await.unwrap();
            let dt = t0.elapsed();
            finished_rx.wait_for(|v| *v).await.unwrap();
            dt
        });
        assert!(
            watchdog_elapsed < Duration::from_millis(50),
            "topology={topology:?}: ControlRuntime watchdog latency must be < 50 ms (was {watchdog_elapsed:?})"
        );

        // Verify background tasks actually ran on ControlRuntime threads, never ExecPool.
        let meta_threads = meta_store.thread_names.lock().clone();
        assert!(!meta_threads.is_empty());
        for name in meta_threads {
            assert_eq!(name, DEFAULT_CONTROL_THREAD_NAME);
        }
        assert_eq!(
            loader.loader_thread_name.lock().as_deref(),
            Some(DEFAULT_CONTROL_THREAD_NAME)
        );
        assert!(loader.yield_count.load(Ordering::SeqCst) > 0);
    }
}

struct DummyStorage;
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
impl Storage for DummyStorage {
    fn begin<'a>(&'a self, _opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Err(tidb_base::errors::new("unused")) })
    }
    fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
        unimplemented!()
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(DummyClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "dummy".to_owned()
    }
    fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(new_version(1)) })
    }
    fn name(&self) -> String {
        "dummy".to_owned()
    }
    fn describe(&self) -> String {
        "dummy".to_owned()
    }
    fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
        0
    }
}

#[tokio::test]
async fn domain_close_cancels_cached_table_background_tasks() {
    let domain = tidb_domain::new_domain(Arc::new(DummyStorage));
    let meta_store = Arc::new(SlowMetaStore {
        delay: Duration::ZERO,
        thread_names: parking_lot::Mutex::new(Vec::new()),
    });
    let (started_tx, mut started_rx) = watch::channel(false);
    let (finished_tx, _finished_rx) = watch::channel(false);
    let loader = Arc::new(YieldingSlowLoader {
        rows: 100_000,
        per_batch_delay: Duration::from_millis(50),
        started_tx,
        finished_tx,
        cancelled: Arc::new(AtomicBool::new(false)),
        loader_thread_name: parking_lot::Mutex::new(None),
        yield_count: AtomicUsize::new(0),
    });
    let rt = Arc::new(TableCacheRuntime::new(
        Arc::clone(&meta_store) as Arc<dyn TableCacheMetaStore>,
        Arc::clone(&loader) as Arc<dyn TableSnapshotLoader>,
        tokio::runtime::Handle::current(),
        domain.table_cache_shutdown_token(),
    ));
    domain.set_table_cache_runtime(Arc::clone(&rt));

    let tbl = table_from_meta(Allocators::default(), make_cached_tbl(901)).unwrap();
    tbl.as_cached_table()
        .unwrap()
        .init(Arc::clone(&rt))
        .unwrap();
    tbl.as_cached_table()
        .unwrap()
        .update_lock_for_read(ts_ms(10_000), Duration::from_secs(5));
    started_rx.wait_for(|v| *v).await.unwrap();

    // Closing the domain must cancel the background cached-table load promptly.
    domain.close().await;
    for _ in 0..100 {
        if loader.cancelled.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        loader.cancelled.load(Ordering::SeqCst),
        "Domain::close() must cancel in-flight cached-table background loads"
    );
}
