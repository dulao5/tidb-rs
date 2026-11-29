//! Integration tests for D06.5 Part 2c-2 `Domain` runtime helpers:
//! `Init`, `Start`, `Close`, `GetDomain`, `SysProcesses`, `deferFn`,
//! `ExpiredTimeStamp4PC`, `GetScope`, `SetOnClose`, `infoSyncerKeeper`,
//! `topologySyncerKeeper`, `GetSessionCache`, `GetGlobalVar`, and `get_tidb_table_value`.

mod common;

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{MvccStore, create_diff, state, table};
use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::contextutil::ValueStoreContext;
use tidb_domain::infosync::{EtcdBackend, EtcdKv, EtcdSession, InfoSyncer, ServerInfo};
use tidb_domain::{
    DomainInitConfig, GlobalVersionEvent, SchemaSyncer, get_domain, new_domain,
    new_domain_with_lease,
};
use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
use tidb_kv::version::Version;
use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
use tidb_sessionctx::session_mgr::{ProcessInfo, TrackProc};
use tidb_sessionctx::variable::statusvar::DefaultStatusVarScopeFlag;
use tidb_systable::sysvar_cache::SysVarCache;
use tidb_types::fsp::DefaultFsp;
use tidb_types::time::{from_date_checked, new_time};
use tokio::sync::{mpsc, watch};

fn now_ts() -> u64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    ms << 18
}

/// Wrapper around [`MvccStore`] that optionally delays the first `current_version` call to
/// exercise `Domain::init`'s `> lease / 2` second reload branch.
struct SlowFirstVersionStore {
    inner: Arc<MvccStore>,
    first_delay: Duration,
    calls: AtomicUsize,
}

impl SlowFirstVersionStore {
    fn new(inner: Arc<MvccStore>, first_delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner,
            first_delay,
            calls: AtomicUsize::new(0),
        })
    }
}

impl Storage for SlowFirstVersionStore {
    fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        self.inner.begin(opts)
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        self.inner.get_snapshot(ver)
    }
    fn get_client(&self) -> Arc<dyn Client> {
        self.inner.get_client()
    }
    fn close(&self) -> Result<(), Error> {
        self.inner.close()
    }
    fn uuid(&self) -> String {
        self.inner.uuid()
    }
    fn current_version<'a>(&'a self, scope: &'a str) -> KvFuture<'a, Version> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        let delay = if n == 0 {
            self.first_delay
        } else {
            Duration::ZERO
        };
        Box::pin(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            self.inner.current_version(scope).await
        })
    }
    fn name(&self) -> String {
        self.inner.name()
    }
    fn describe(&self) -> String {
        self.inner.describe()
    }
    fn get_min_safe_ts(&self, scope: &str) -> u64 {
        self.inner.get_min_safe_ts(scope)
    }
}

/// Minimal in-memory [`EtcdBackend`] for testing `InfoSyncer` + keepers under `Domain::start`/`close`.
struct MemEtcd {
    kv: Mutex<HashMap<String, String>>,
    next_lease: AtomicUsize,
    session_done_txs: Mutex<Vec<watch::Sender<bool>>>,
}

impl MemEtcd {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            kv: Mutex::new(HashMap::new()),
            next_lease: AtomicUsize::new(1),
            session_done_txs: Mutex::new(Vec::new()),
        })
    }
}

impl EtcdBackend for MemEtcd {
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
            for (k, v) in map.iter() {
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
        _lease: Option<i64>,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<(), Error>> {
        let k = key.to_owned();
        let v = value.to_owned();
        Box::pin(async move {
            self.kv.lock().insert(k, v);
            Ok(())
        })
    }

    fn put_mono_once(
        &self,
        key: &str,
        value: &str,
        _lease: Option<i64>,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<bool, Error>> {
        let k = key.to_owned();
        let v = value.to_owned();
        Box::pin(async move {
            self.kv.lock().insert(k, v);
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
            let lease_id = self.next_lease.fetch_add(1, Ordering::SeqCst) as i64;
            let (done_tx, done_rx) = watch::channel(false);
            self.session_done_txs.lock().push(done_tx);
            Ok(EtcdSession::new(lease_id, done_rx, None))
        })
    }

    fn revoke_lease(&self, _lease_id: i64, _timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }

    fn watch_key(&self, _key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        Box::pin(async move {
            let (_tx, rx) = mpsc::channel(4);
            Ok(rx)
        })
    }

    fn watch_prefix(&self, _prefix: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        Box::pin(async move {
            let (_tx, rx) = mpsc::channel(4);
            Ok(rx)
        })
    }
}

/// Minimal mock [`SchemaSyncer`] for lifecycle and `deferFn` tick tests.
struct SimpleMockSyncer {
    init_calls: AtomicUsize,
    close_calls: AtomicUsize,
    done_tx: watch::Sender<bool>,
}

impl SimpleMockSyncer {
    fn new() -> Arc<Self> {
        let (done_tx, _) = watch::channel(false);
        Arc::new(Self {
            init_calls: AtomicUsize::new(0),
            close_calls: AtomicUsize::new(0),
            done_tx,
        })
    }
}

impl SchemaSyncer for SimpleMockSyncer {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.init_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
    fn recv_global_version(&self) -> BoxFuture<'_, GlobalVersionEvent> {
        Box::pin(std::future::pending())
    }
    fn watch_global_schema_ver(&self) {}
    fn update_self_version(&self, _job_id: i64, _version: i64) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    fn done(&self) -> watch::Receiver<bool> {
        self.done_tx.subscribe()
    }
    fn restart(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    fn remove_self_version_path(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.close_calls.fetch_add(1, Ordering::SeqCst);
        })
    }
}

fn single_table_store() -> Arc<MvccStore> {
    let store = Arc::new(MvccStore::default());
    let t1 = table(110, "t1");
    let ts = now_ts();
    store
        .states
        .write()
        .push((ts, Arc::new(state(1, &[&t1], &[create_diff(1, 110)]))));
    store
}

#[tokio::test]
async fn init_forbids_owner_election_hard_assertion() {
    let store = single_table_store();
    let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);
    let err = domain
        .init(DomainInitConfig {
            enable_owner_election: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("forbids owner election"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn init_and_start_enforce_single_registration_ownership() {
    let store = single_table_store();
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let syncer = SimpleMockSyncer::new();

    // Init rejects external_registration_owner + schema_syncer.
    let err = domain
        .init(DomainInitConfig {
            schema_syncer: Some(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>),
            external_registration_owner: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("single-registration-ownership violation"),
        "unexpected error: {err}"
    );
    assert_eq!(syncer.init_calls.load(Ordering::SeqCst), 0);

    // Init succeeds with external_registration_owner and no syncer/info_syncer.
    domain
        .init(DomainInitConfig {
            external_registration_owner: true,
            ..Default::default()
        })
        .await
        .unwrap();

    // Attaching a syncer afterwards is caught by Domain::start re-assertion.
    domain.set_schema_syncer(syncer as Arc<dyn SchemaSyncer>);
    let err = domain
        .start(&tokio::runtime::Handle::current())
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("single-registration-ownership violation"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn init_reloads_twice_when_initial_reload_exceeds_half_lease() {
    let base = single_table_store();
    let slow_store = SlowFirstVersionStore::new(base, Duration::from_millis(35));
    let domain = new_domain_with_lease(
        Arc::clone(&slow_store) as Arc<dyn Storage>,
        Duration::from_millis(50),
    );
    domain.init(DomainInitConfig::default()).await.unwrap();
    assert!(common::has_table(&domain.info_schema().unwrap(), "t1").await);
    assert_eq!(
        slow_store.calls.load(Ordering::SeqCst),
        2,
        "initial reload > lease/2 must trigger a second reload"
    );
}

#[tokio::test]
async fn init_acquire_server_id_success_and_failure() {
    // 1. Successful acquire_server_id stores server_id and clears lost-PD flag.
    let store = single_table_store();
    let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);
    domain
        .init(DomainInitConfig {
            acquire_server_id: Some(Arc::new(|| Box::pin(async { Ok(42) }))),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(domain.server_id(), 42);
    assert!(!domain.is_lost_connection_to_pd());

    // 2. Failing acquire_server_id logs Go L1475 error and marks lost PD without failing init.
    let domain_fail = new_domain(Arc::clone(&store) as Arc<dyn Storage>);
    domain_fail
        .init(DomainInitConfig {
            acquire_server_id: Some(Arc::new(|| {
                Box::pin(async { Err(tidb_base::errors::new("etcd unavailable")) })
            })),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(domain_fail.server_id(), 0);
    assert!(domain_fail.is_lost_connection_to_pd());
}

#[tokio::test]
async fn start_and_close_invoke_on_close_and_shutdown_keepers() {
    let store = single_table_store();
    let etcd = MemEtcd::new();
    let info = InfoSyncer::new_unregistered(
        ServerInfo::new("127.0.0.1".to_owned(), 4000, 10080),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
    );
    let syncer = SimpleMockSyncer::new();
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(40),
    ));

    let on_close_called = Arc::new(AtomicUsize::new(0));
    {
        let counter = Arc::clone(&on_close_called);
        domain.set_on_close(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
    }

    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            schema_syncer: Some(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>),
            skip_register_to_dashboard: false,
            external_registration_owner: false,
            enable_owner_election: false,
            acquire_server_id: Some(Arc::new(|| Box::pin(async { Ok(7) }))),
        })
        .await
        .unwrap();
    assert!(domain.info_syncer().is_some());
    assert_eq!(syncer.init_calls.load(Ordering::SeqCst), 1);
    assert_eq!(domain.server_id(), 7);

    domain.start(&tokio::runtime::Handle::current()).unwrap();
    // Let keepers enter their select loops.
    tokio::time::sleep(Duration::from_millis(20)).await;

    tokio::time::timeout(Duration::from_secs(2), domain.close())
        .await
        .expect("Domain::close must shut down all keepers promptly");
    assert_eq!(syncer.close_calls.load(Ordering::SeqCst), 1);
    assert_eq!(on_close_called.load(Ordering::SeqCst), 1);
}

struct MockTrackProc {
    conn_id: AtomicU64,
    killer: Arc<SqlKiller>,
    show_id_override: Mutex<Option<u64>>,
    hide_process: AtomicBool,
}

impl MockTrackProc {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            conn_id: AtomicU64::new(0),
            killer: Arc::new(SqlKiller::default()),
            show_id_override: Mutex::new(None),
            hide_process: AtomicBool::new(false),
        })
    }
}

impl TrackProc for MockTrackProc {
    fn set_connection_id(&self, id: u64) {
        self.conn_id.store(id, Ordering::SeqCst);
    }

    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }

    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        if self.hide_process.load(Ordering::SeqCst) {
            return None;
        }
        let id = self
            .show_id_override
            .lock()
            .unwrap_or_else(|| self.conn_id.load(Ordering::SeqCst));
        Some(Arc::new(ProcessInfo {
            id,
            user: "sys".to_owned(),
            ..Default::default()
        }))
    }
}

#[test]
fn sys_processes_track_duplicate_untrack_list_and_kill() {
    let store = single_table_store();
    let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);
    let tracker = domain.sys_proc_tracker();

    let p1 = MockTrackProc::new();
    let p2 = MockTrackProc::new();
    let p3 = MockTrackProc::new();

    // Track p1 under ID 100.
    tracker
        .track(100, Arc::clone(&p1) as Arc<dyn TrackProc>)
        .unwrap();
    assert_eq!(p1.conn_id.load(Ordering::SeqCst), 100);

    // Re-tracking the same Arc under ID 100 succeeds.
    tracker
        .track(100, Arc::clone(&p1) as Arc<dyn TrackProc>)
        .unwrap();

    // Tracking a different proc under the same ID 100 fails with Go's exact error text.
    let err = tracker
        .track(100, Arc::clone(&p2) as Arc<dyn TrackProc>)
        .unwrap_err();
    assert_eq!(err.to_string(), "The ID is in use: 100");

    // Track p2 under 200 (mismatched ShowProcess ID) and p3 under 300 (None ShowProcess).
    tracker
        .track(200, Arc::clone(&p2) as Arc<dyn TrackProc>)
        .unwrap();
    *p2.show_id_override.lock() = Some(999);
    tracker
        .track(300, Arc::clone(&p3) as Arc<dyn TrackProc>)
        .unwrap();
    p3.hide_process.store(true, Ordering::SeqCst);

    let list = tracker.get_sys_process_list();
    assert_eq!(list.len(), 1);
    assert_eq!(list.get(&100).unwrap().id, 100);

    // KillSysProcess sends QueryInterrupted.
    tracker.kill_sys_process(100);
    assert_eq!(p1.killer.signal.load(Ordering::SeqCst), QueryInterrupted);

    // UnTrack clears connection_id, resets killer, and removes from list.
    tracker.untrack(100);
    assert_eq!(p1.conn_id.load(Ordering::SeqCst), 0);
    assert_eq!(p1.killer.signal.load(Ordering::SeqCst), 0);
    assert!(tracker.get_sys_process_list().is_empty());
}

#[tokio::test]
async fn defer_fn_add_and_check_in_load_schema_loop() {
    let store = single_table_store();
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(30),
    ));

    // Direct check: past callback fires, future callback stays queued.
    let fired_now = Arc::new(AtomicBool::new(false));
    let fired_later = Arc::new(AtomicBool::new(false));
    {
        let flag = Arc::clone(&fired_now);
        domain.add_defer_fn(
            Box::new(move || flag.store(true, Ordering::SeqCst)),
            Instant::now() - Duration::from_millis(1),
        );
    }
    {
        let flag = Arc::clone(&fired_later);
        domain.add_defer_fn(
            Box::new(move || flag.store(true, Ordering::SeqCst)),
            Instant::now() + Duration::from_millis(25),
        );
    }
    domain.check_defer_fn();
    assert!(fired_now.load(Ordering::SeqCst));
    assert!(!fired_later.load(Ordering::SeqCst));

    // Start load_schema_in_loop: tick invokes defer_fn.check() and fires the queued callback.
    let syncer = SimpleMockSyncer::new();
    domain.set_schema_syncer(syncer as Arc<dyn SchemaSyncer>);
    domain.start_load_schema_loop(&tokio::runtime::Handle::current());

    let deadline = Instant::now() + Duration::from_secs(1);
    while !fired_later.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "deferFn did not fire on tick");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    domain.close().await;
}

#[test]
fn expired_timestamp_4pc_and_get_scope() {
    let store = single_table_store();
    let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);

    assert!(domain.expired_time_stamp_4pc().is_zero());
    let (core, ok) = from_date_checked(2026, 11, 29, 12, 34, 56, 0);
    assert!(ok);
    let ts = new_time(core, tidb_base::mysql::TypeTimestamp, DefaultFsp);
    domain.set_expired_time_stamp_4pc(ts);
    assert_eq!(domain.expired_time_stamp_4pc(), ts);

    assert_eq!(domain.get_scope("anything"), DefaultStatusVarScopeFlag);
}

struct MockValueStoreCtx {
    domain: Option<Arc<dyn Any + Send + Sync>>,
}

impl ValueStoreContext for MockValueStoreCtx {
    fn set_value(&self, _key: &'static str, _value: Arc<dyn Any + Send + Sync>) {}
    fn value(&self, _key: &'static str) -> Option<Arc<dyn Any + Send + Sync>> {
        None
    }
    fn clear_value(&self, _key: &'static str) {}
    fn get_domain(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        self.domain.as_ref().map(Arc::clone)
    }
}

#[test]
fn get_domain_extracts_domain_from_value_store_context() {
    let store = single_table_store();
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));

    let ctx_some = MockValueStoreCtx {
        domain: Some(Arc::clone(&domain) as Arc<dyn Any + Send + Sync>),
    };
    let extracted = get_domain(&ctx_some).expect("should extract Domain");
    assert!(Arc::ptr_eq(&extracted, &domain));

    let ctx_none = MockValueStoreCtx { domain: None };
    assert!(get_domain(&ctx_none).is_none());

    let ctx_wrong = MockValueStoreCtx {
        domain: Some(Arc::new(42u64)),
    };
    assert!(get_domain(&ctx_wrong).is_none());
}

#[test]
fn get_session_cache_global_var_and_tidb_table_value() {
    let store = single_table_store();
    let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);

    // Before sysvar cache is built, GetSessionCache / GetGlobalVar report not-loaded error.
    assert!(domain.get_session_cache().is_err());
    assert!(domain.get_global_var("autocommit").is_err());
    assert!(domain.get_tidb_table_value("tikv_gc_life_time").is_err());

    let cache = Arc::new(SysVarCache::new());
    let mut rows = HashMap::new();
    rows.insert("max_execution_time".to_owned(), "2048".to_owned());
    cache.rebuild(None, &mut || Ok(rows.clone())).unwrap();
    domain.set_sys_var_cache(cache);

    let session_map = domain.get_session_cache().unwrap();
    assert!(!session_map.is_empty());
    assert_eq!(domain.get_global_var("max_execution_time").unwrap(), "2048");
    assert!(domain.get_global_var("nonexistent_sysvar_xyz").is_err());

    let tidb_tbl = Arc::new(RwLock::new(HashMap::from([(
        "tikv_gc_life_time".to_owned(),
        "10m0s".to_owned(),
    )])));
    domain.set_tidb_table(tidb_tbl);
    assert_eq!(
        domain.get_tidb_table_value("tikv_gc_life_time").unwrap(),
        "10m0s"
    );
    assert!(domain.get_tidb_table_value("missing_key").is_err());
}
