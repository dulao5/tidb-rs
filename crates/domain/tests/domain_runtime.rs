//! Integration tests for D06.5 Part 2c-2 `Domain` runtime helpers:
//! `Init`, `Start`, `Close`, `ServerID`, `IsLostConnectionToPD`, `SetOnClose`,
//! `infoSyncerKeeper`, `topologySyncerKeeper`, `GetSessionCache`, `GetGlobalVar`,
//! and `get_tidb_table_value`.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{MvccStore, create_diff, state, table};
use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_domain::infosync::{EtcdBackend, EtcdKv, EtcdSession, InfoSyncer, ServerInfo};
use tidb_domain::{
    DomainInitConfig, GlobalVersionEvent, SchemaSyncer, new_domain, new_domain_with_lease,
};
use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
use tidb_kv::version::Version;
use tidb_systable::sysvar_cache::SysVarCache;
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
    fn revoke_session(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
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

    let release_called = Arc::new(AtomicUsize::new(0));
    let release_counter = Arc::clone(&release_called);
    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            schema_syncer: Some(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>),
            skip_register_to_dashboard: false,
            external_registration_owner: false,
            enable_owner_election: false,
            acquire_server_id: Some(Arc::new(|| Box::pin(async { Ok(7) }))),
            release_server_id: Some(Arc::new(move || {
                let c = Arc::clone(&release_counter);
                Box::pin(async move {
                    c.fetch_add(1, Ordering::SeqCst);
                })
            })),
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
    assert_eq!(release_called.load(Ordering::SeqCst), 1);
    assert_eq!(syncer.close_calls.load(Ordering::SeqCst), 1);
    assert_eq!(on_close_called.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn close_releases_server_id_before_signaling_exit_and_stopping_keepers() {
    struct DropRecorder(Arc<Mutex<Vec<&'static str>>>);
    impl Drop for DropRecorder {
        fn drop(&mut self) {
            self.0.lock().push("schema_loop_exited");
        }
    }

    struct OrderedSyncer {
        events: Arc<Mutex<Vec<&'static str>>>,
        done_tx: watch::Sender<bool>,
    }

    impl SchemaSyncer for OrderedSyncer {
        fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
            Box::pin(async { Ok(()) })
        }
        fn recv_global_version(&self) -> BoxFuture<'_, GlobalVersionEvent> {
            let guard = DropRecorder(Arc::clone(&self.events));
            Box::pin(async move {
                let _keep = guard;
                std::future::pending::<()>().await;
                unreachable!()
            })
        }
        fn watch_global_schema_ver(&self) {}
        fn update_self_version(
            &self,
            _job_id: i64,
            _version: i64,
        ) -> BoxFuture<'_, Result<(), Error>> {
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
        fn revoke_session(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
        fn close(&self) -> BoxFuture<'_, ()> {
            Box::pin(async move {
                self.events.lock().push("syncer_close");
            })
        }
    }

    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let store = single_table_store();
    let etcd = MemEtcd::new();
    let server_info = ServerInfo::new("127.0.0.1".to_owned(), 4000, 10080);
    let ddl_id = server_info.ddl_id.clone();
    let info = InfoSyncer::new_unregistered(
        server_info,
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
    );
    let (done_tx, _) = watch::channel(false);
    let syncer = Arc::new(OrderedSyncer {
        events: Arc::clone(&events),
        done_tx,
    });
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(5),
    ));

    let events_on_close = Arc::clone(&events);
    domain.set_on_close(move || {
        events_on_close.lock().push("on_close");
    });

    let events_rel = Arc::clone(&events);
    let dom_weak = Arc::downgrade(&domain);
    let server_id_released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let rel_flag = Arc::clone(&server_id_released);
    domain
        .init(DomainInitConfig {
            info_syncer: Some(Arc::clone(&info)),
            schema_syncer: Some(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>),
            skip_register_to_dashboard: false,
            external_registration_owner: false,
            enable_owner_election: false,
            acquire_server_id: Some(Arc::new(|| Box::pin(async { Ok(99) }))),
            release_server_id: Some(Arc::new(move || {
                let events_rel = Arc::clone(&events_rel);
                let dom_weak = dom_weak.clone();
                let rel_flag = Arc::clone(&rel_flag);
                Box::pin(async move {
                    // Sleep briefly so if exit_tx had already fired, `schema_loop_exited` would
                    // run before this completes.
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    events_rel.lock().push("release_server_id");
                    rel_flag.store(true, Ordering::SeqCst);
                    if let Some(d) = dom_weak.upgrade() {
                        d.sync_server_id(0, false);
                    }
                })
            })),
        })
        .await
        .unwrap();
    assert_eq!(domain.server_id(), 99);
    assert!(
        etcd.kv
            .lock()
            .contains_key(&format!("/tidb/server/info/{ddl_id}"))
    );

    domain.start(&tokio::runtime::Handle::current()).unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    domain.close().await;

    assert!(server_id_released.load(Ordering::SeqCst));
    assert_eq!(domain.server_id(), 0);
    assert!(
        !etcd
            .kv
            .lock()
            .contains_key(&format!("/tidb/server/info/{ddl_id}"))
    );
    assert!(
        !etcd
            .kv
            .lock()
            .contains_key("/topology/tidb/127.0.0.1:4000/info")
    );
    let recorded = events.lock().clone();
    assert_eq!(
        recorded,
        vec![
            "release_server_id",
            "schema_loop_exited",
            "syncer_close",
            "on_close"
        ],
        "release_server_id must complete BEFORE signaling exit_tx and shutting down keepers"
    );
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
