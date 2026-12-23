//! Deterministic state-machine tests for `Domain::load_schema_in_loop`,
//! `Domain::must_restart_syncer`, `Domain::must_reload`, `Domain::is_close`,
//! `Domain::get_schema_lease`, and `Domain::is_lease_expired` (D06.5 Part 2c, VS1-17b 20/20).

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{MvccStore, create_diff, state, table};
use futures::future::BoxFuture;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_domain::{
    CheckResult, DEFAULT_SCHEMA_LEASE, GlobalVersionEvent, SchemaSyncer, new_domain,
    new_domain_with_lease,
};
use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
use tidb_kv::version::Version;
use tokio::sync::{mpsc, watch};

/// Returns a TSO encoded from current wall-clock time so `Domain::is_lease_expired()` sees a
/// fresh lease.
fn now_ts() -> u64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    ms << 18
}

/// Wrapper around [`MvccStore`] that can inject transient `current_version` errors.
struct FaultyStore {
    inner: Arc<MvccStore>,
    fail_current_version_remaining: AtomicUsize,
    fail_forever: AtomicBool,
    current_version_calls: AtomicUsize,
}

impl FaultyStore {
    fn new(inner: Arc<MvccStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail_current_version_remaining: AtomicUsize::new(0),
            fail_forever: AtomicBool::new(false),
            current_version_calls: AtomicUsize::new(0),
        })
    }
}

impl Storage for FaultyStore {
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
        self.current_version_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_forever.load(Ordering::SeqCst) {
            return Box::pin(async { Err(tidb_base::errors::new("injected store error")) });
        }
        let rem = self.fail_current_version_remaining.load(Ordering::SeqCst);
        if rem > 0
            && self
                .fail_current_version_remaining
                .compare_exchange(rem, rem - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return Box::pin(async { Err(tidb_base::errors::new("transient store error")) });
        }
        self.inner.current_version(scope)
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

/// Deterministic mock [`SchemaSyncer`] for testing [`Domain::load_schema_in_loop`].
struct MockSchemaSyncer {
    global_tx: mpsc::Sender<GlobalVersionEvent>,
    global_rx: tokio::sync::Mutex<mpsc::Receiver<GlobalVersionEvent>>,
    done_tx: Mutex<watch::Sender<bool>>,
    updated_versions: Mutex<Vec<(i64, i64)>>,
    rewatch_calls: AtomicUsize,
    restart_calls: AtomicUsize,
    close_calls: AtomicUsize,
    fail_restart_remaining: AtomicUsize,
    fail_restart_forever: AtomicBool,
    on_restart: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl MockSchemaSyncer {
    fn new() -> Arc<Self> {
        let (global_tx, global_rx) = mpsc::channel(32);
        let (done_tx, _) = watch::channel(false);
        Arc::new(Self {
            global_tx,
            global_rx: tokio::sync::Mutex::new(global_rx),
            done_tx: Mutex::new(done_tx),
            updated_versions: Mutex::new(Vec::new()),
            rewatch_calls: AtomicUsize::new(0),
            restart_calls: AtomicUsize::new(0),
            close_calls: AtomicUsize::new(0),
            fail_restart_remaining: AtomicUsize::new(0),
            fail_restart_forever: AtomicBool::new(false),
            on_restart: Mutex::new(None),
        })
    }

    fn send_global(&self, ev: GlobalVersionEvent) {
        self.global_tx.try_send(ev).unwrap();
    }

    fn expire_session(&self) {
        self.done_tx.lock().send_replace(true);
    }

    fn updated_versions(&self) -> Vec<(i64, i64)> {
        self.updated_versions.lock().clone()
    }
}

impl SchemaSyncer for MockSchemaSyncer {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }

    fn recv_global_version(&self) -> BoxFuture<'_, GlobalVersionEvent> {
        Box::pin(async move {
            let mut rx = self.global_rx.lock().await;
            match rx.recv().await {
                Some(ev) => ev,
                None => std::future::pending().await,
            }
        })
    }

    fn watch_global_schema_ver(&self) {
        self.rewatch_calls.fetch_add(1, Ordering::SeqCst);
    }

    fn update_self_version(&self, job_id: i64, version: i64) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.updated_versions.lock().push((job_id, version));
            Ok(())
        })
    }

    fn done(&self) -> watch::Receiver<bool> {
        self.done_tx.lock().subscribe()
    }

    fn restart(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.restart_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(cb) = self.on_restart.lock().as_ref().map(Arc::clone) {
                cb();
            }
            if self.fail_restart_forever.load(Ordering::SeqCst) {
                return Err(tidb_base::errors::new("injected permanent restart error"));
            }
            let rem = self.fail_restart_remaining.load(Ordering::SeqCst);
            if rem > 0
                && self
                    .fail_restart_remaining
                    .compare_exchange(rem, rem - 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                return Err(tidb_base::errors::new("injected transient restart error"));
            }
            // Install a fresh, un-triggered session watch channel.
            let (new_tx, _) = watch::channel(false);
            *self.done_tx.lock() = new_tx;
            Ok(())
        })
    }

    fn remove_self_version_path(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }

    fn revoke_session(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.done_tx.lock().send_replace(true);
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.close_calls.fetch_add(1, Ordering::SeqCst);
        })
    }
}

async fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + timeout;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition timed out"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn default_lease_is_45s_and_reload_interval_is_15s() {
    let store = Arc::new(MvccStore::default());
    let t1 = table(110, "t1");
    let ts = now_ts();
    store
        .states
        .write()
        .push((ts, Arc::new(state(1, &[&t1], &[create_diff(1, 110)]))));

    let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);
    assert_eq!(domain.get_schema_lease(), Duration::from_secs(45));
    assert_eq!(domain.get_schema_lease(), DEFAULT_SCHEMA_LEASE);
    assert_eq!(domain.schema_reload_interval(), Duration::from_secs(15));
    assert_eq!(
        domain.schema_reload_interval(),
        tidb_domain::DEFAULT_SCHEMA_RELOAD_INTERVAL
    );
    assert!(domain.schema_syncer().is_none());
    assert!(domain.is_lease_expired());

    domain.reload().await.unwrap();
    assert!(!domain.is_lease_expired());

    // Shorter leases cap reload interval at lease / 2 (floor 1ms).
    let short = new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(10),
    );
    assert_eq!(short.schema_reload_interval(), Duration::from_secs(5));
    let tiny = new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(40),
    );
    assert_eq!(tiny.schema_reload_interval(), Duration::from_millis(20));

    // Closing even before any loop subscribes returns cleanly.
    domain.close().await;
}

#[tokio::test(start_paused = true)]
async fn periodic_tick_reloads_updates_validator_and_reports_self_version() {
    let store = Arc::new(MvccStore::default());
    let t1 = table(110, "t1");
    let ts = now_ts();
    store
        .states
        .write()
        .push((ts, Arc::new(state(1, &[&t1], &[create_diff(1, 110)]))));

    // 40ms lease -> 20ms ticker period.
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(40),
    ));
    let syncer = MockSchemaSyncer::new();
    domain.set_schema_syncer(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>);

    let (reload_tx, mut reload_rx) = mpsc::unbounded_channel();
    domain.set_on_schema_reload(Some(Arc::new(move |ts, ver| {
        let _ = reload_tx.send((ts, ver, tokio::time::Instant::now()));
    })));

    let started = tokio::time::Instant::now();
    domain.start_load_schema_loop(&tokio::runtime::Handle::current());

    // Under `start_paused = true`, awaiting the reload signal lets Tokio's virtual clock
    // advance directly to the first scheduled timer without any `yield_now()` polling loop.
    // Because `MvccStore` and `MockSchemaSyncer` await no timers, `fired_at - started` records
    // the exact virtual timestamp of the reload:
    // - 0ms if `interval`'s immediate first tick was not skipped,
    // - <20ms if the ticker fired early (e.g. period / 2),
    // - >20ms if the ticker fired late (e.g. period * 2),
    // - timeout if the periodic tick never reloaded.
    let (_reload_ts, reloaded_ver, fired_at) =
        tokio::time::timeout(Duration::from_secs(1), reload_rx.recv())
            .await
            .expect("periodic tick did not trigger reload")
            .expect("reload channel closed unexpectedly");
    assert_eq!(
        fired_at - started,
        Duration::from_millis(20),
        "first periodic reload must fire at exactly the 20ms tick"
    );
    assert_eq!(reloaded_ver, 1);
    assert_eq!(domain.info_schema().unwrap().schema_meta_version(), 1);
    assert_eq!(syncer.updated_versions(), vec![(0, 1)]);
    assert!(domain.schema_validator().is_started());

    domain.close().await;
    assert_eq!(syncer.close_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn global_version_watch_triggers_immediate_reload_and_close_triggers_rewatch() {
    let store = Arc::new(MvccStore::default());
    let t1 = table(110, "t1");
    let d1 = create_diff(1, 110);
    let ts1 = now_ts();
    store
        .states
        .write()
        .push((ts1, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));

    // Long lease so the ticker will not fire during the test.
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(60),
    ));
    let syncer = MockSchemaSyncer::new();
    domain.set_schema_syncer(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>);
    domain.reload().await.unwrap();
    assert_eq!(syncer.updated_versions(), vec![(0, 1)]);

    let (reload_tx, mut reload_rx) = mpsc::unbounded_channel();
    domain.set_on_schema_reload(Some(Arc::new(move |ts, ver| {
        let _ = reload_tx.send((ts, ver));
    })));

    domain.start_load_schema_loop(&tokio::runtime::Handle::current());

    // Push version 2 and send global watch notification.
    let t2 = table(111, "t2");
    let d2 = create_diff(2, 111);
    let ts2 = now_ts() + (1 << 18);
    store
        .states
        .write()
        .push((ts2, Arc::new(state(2, &[&t1, &t2], &[d1, d2]))));
    syncer.send_global(GlobalVersionEvent::Updated);

    let (_ts, ver) = tokio::time::timeout(Duration::from_secs(1), reload_rx.recv())
        .await
        .expect("global watch event did not trigger reload")
        .expect("reload channel closed unexpectedly");
    assert_eq!(ver, 2);
    assert_eq!(domain.info_schema().unwrap().schema_meta_version(), 2);
    assert!(common::has_table(&domain.info_schema().unwrap(), "t2").await);
    assert_eq!(syncer.updated_versions(), vec![(0, 1), (0, 2)]);
    assert_eq!(syncer.rewatch_calls.load(Ordering::SeqCst), 0);

    // Watch channel close triggers reload + exactly one rewatch call.
    syncer.send_global(GlobalVersionEvent::Closed);
    let (_ts, ver) = tokio::time::timeout(Duration::from_secs(1), reload_rx.recv())
        .await
        .expect("global watch close did not trigger reload")
        .expect("reload channel closed unexpectedly");
    assert_eq!(ver, 2);
    wait_until(Duration::from_secs(1), || {
        syncer.rewatch_calls.load(Ordering::SeqCst) == 1
    })
    .await;
    // Give the loop a moment to ensure it does not busy-spin on rewatch.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(syncer.rewatch_calls.load(Ordering::SeqCst), 1);

    domain.close().await;
    assert_eq!(syncer.close_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn session_done_stops_validator_retries_restart_and_must_reload_then_resumes() {
    let base_store = Arc::new(MvccStore::default());
    let t1 = table(110, "t1");
    let d1 = create_diff(1, 110);
    let ts1 = now_ts();
    base_store
        .states
        .write()
        .push((ts1, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));
    let store = FaultyStore::new(Arc::clone(&base_store));

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(60),
    ));
    let syncer = MockSchemaSyncer::new();
    domain.set_schema_syncer(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>);
    domain.reload().await.unwrap();

    // Verify SchemaValidator is stopped BEFORE syncer.restart() is called.
    let validator_stopped_during_restart = Arc::new(AtomicBool::new(false));
    {
        let flag = Arc::clone(&validator_stopped_during_restart);
        let validator = Arc::clone(domain.schema_validator());
        *syncer.on_restart.lock() = Some(Arc::new(move || {
            if !validator.is_started() {
                flag.store(true, Ordering::SeqCst);
            }
        }));
    }

    // Inject 1 transient restart failure and 1 transient reload failure during recovery.
    syncer.fail_restart_remaining.store(1, Ordering::SeqCst);
    store
        .fail_current_version_remaining
        .store(1, Ordering::SeqCst);

    // Advance schema to version 2 while session expires.
    let t2 = table(111, "t2");
    let d2 = create_diff(2, 111);
    let ts2 = now_ts() + (1 << 18);
    base_store
        .states
        .write()
        .push((ts2, Arc::new(state(2, &[&t1, &t2], &[d1, d2]))));

    domain.start_load_schema_loop(&tokio::runtime::Handle::current());
    syncer.expire_session();

    // Wait for restart retry (1s) + must_reload retry (200ms) + SchemaValidator.restart().
    wait_until(Duration::from_secs(4), || {
        syncer.restart_calls.load(Ordering::SeqCst) == 2
            && domain.schema_validator().is_started()
            && domain
                .info_schema()
                .is_some_and(|is| is.schema_meta_version() == 2)
    })
    .await;

    assert!(validator_stopped_during_restart.load(Ordering::SeqCst));
    assert_eq!(syncer.updated_versions(), vec![(0, 1), (0, 2)]);
    // Restart recorded loaded version 2, so stale schema version 1 fails check.
    assert_eq!(
        domain
            .schema_validator()
            .check(ts2, 1, Some(&[110]), false)
            .1,
        CheckResult::Fail
    );
    // Ensure no stale-Done busy-spin occurred after restart installed fresh watch receiver.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(syncer.restart_calls.load(Ordering::SeqCst), 2);

    domain.close().await;
}

#[tokio::test(start_paused = true)]
async fn close_exits_must_restart_syncer_and_must_reload_promptly() {
    // 1. Exit promptly while stuck inside must_restart_syncer (1s retry loop).
    {
        let store = Arc::new(MvccStore::default());
        let domain = Arc::new(new_domain_with_lease(
            Arc::clone(&store) as Arc<dyn Storage>,
            Duration::from_secs(60),
        ));
        let syncer = MockSchemaSyncer::new();
        syncer.fail_restart_forever.store(true, Ordering::SeqCst);
        domain.set_schema_syncer(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>);
        domain.start_load_schema_loop(&tokio::runtime::Handle::current());

        syncer.expire_session();
        wait_until(Duration::from_secs(1), || {
            syncer.restart_calls.load(Ordering::SeqCst) >= 1
        })
        .await;

        let started = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_millis(500), domain.close())
            .await
            .expect("close exited must_restart_syncer promptly");
        assert!(started.elapsed() < Duration::from_millis(500));
        assert_eq!(syncer.close_calls.load(Ordering::SeqCst), 1);
    }

    // 2. Exit promptly while stuck inside must_reload (200ms retry loop).
    {
        let base_store = Arc::new(MvccStore::default());
        let store = FaultyStore::new(base_store);
        store.fail_forever.store(true, Ordering::SeqCst);
        let domain = Arc::new(new_domain_with_lease(
            Arc::clone(&store) as Arc<dyn Storage>,
            Duration::from_secs(60),
        ));
        let syncer = MockSchemaSyncer::new();
        domain.set_schema_syncer(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>);
        domain.start_load_schema_loop(&tokio::runtime::Handle::current());

        syncer.expire_session();
        wait_until(Duration::from_secs(1), || {
            store.current_version_calls.load(Ordering::SeqCst) >= 1
        })
        .await;

        let started = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_millis(500), domain.close())
            .await
            .expect("close exited must_reload promptly");
        assert!(started.elapsed() < Duration::from_millis(500));
        assert_eq!(syncer.close_calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn self_version_gate_holds_mdl_off_report_until_ready() {
    use std::sync::atomic::AtomicI64;
    use tidb_sessionctx::variable::tidb_vars::EnableMDL;

    struct MdlGuard(bool);
    impl Drop for MdlGuard {
        fn drop(&mut self) {
            EnableMDL.store(self.0, Ordering::SeqCst);
        }
    }
    let _mdl = MdlGuard(EnableMDL.swap(false, Ordering::SeqCst));

    let store = Arc::new(MvccStore::default());
    let t1 = table(110, "t1");
    let ts1 = now_ts();
    store
        .states
        .write()
        .push((ts1, Arc::new(state(1, &[&t1], &[create_diff(1, 110)]))));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let syncer = MockSchemaSyncer::new();
    domain.set_schema_syncer(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>);

    let allowed_up_to = Arc::new(AtomicI64::new(0));
    let allowed_cb = Arc::clone(&allowed_up_to);
    domain.set_self_version_gate(Some(Arc::new(move |ver| {
        allowed_cb.load(Ordering::SeqCst) >= ver
    })));

    // Reload loads v1 into InfoSchema, but gate returns false -> etcd NOT updated yet.
    domain.reload().await.unwrap();
    assert_eq!(domain.info_schema().unwrap().schema_meta_version(), 1);
    assert!(syncer.updated_versions().is_empty());
    assert!(!domain.report_self_version_if_ready(1).await.unwrap());
    assert!(syncer.updated_versions().is_empty());

    // Once PoC drains below v1, gate returns true -> report_self_version_if_ready writes v1.
    allowed_up_to.store(1, Ordering::SeqCst);
    assert!(domain.report_self_version_if_ready(1).await.unwrap());
    assert_eq!(syncer.updated_versions(), vec![(0, 1)]);
    // Never reports a version newer than Domain's own loaded InfoSchema.
    allowed_up_to.store(2, Ordering::SeqCst);
    assert!(!domain.report_self_version_if_ready(2).await.unwrap());
    assert_eq!(syncer.updated_versions(), vec![(0, 1)]);

    domain.close().await;
}

/// Regression test for D06.5 S2 (follow-up from #1449): whenever the node is unregistered
/// (session expiry, post-stall recovery, or post-refusal recovery) and etcd is unreachable,
/// `Domain::load_schema_in_loop` must perform zero schema reloads and retry etcd reconnect
/// at Go's 1-second `mustRestartSyncer` interval rather than spinning or reloading on ticks.
#[tokio::test]
async fn unregistered_etcd_unreachable_retries_every_1s_without_reloading() {
    use tidb_domain::SystableSource;

    let base_store = Arc::new(MvccStore::default());
    let t1 = table(110, "t1");
    let ts1 = now_ts();
    base_store
        .states
        .write()
        .push((ts1, Arc::new(state(1, &[&t1], &[create_diff(1, 110)]))));
    let store = FaultyStore::new(Arc::clone(&base_store));

    // Short 40ms lease -> 20ms reload ticker and 40ms max_staleness so any accidental
    // periodic reload or fast retry spin shows up immediately.
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(40),
    ));
    domain.set_max_staleness(Duration::from_millis(40));
    let syncer = MockSchemaSyncer::new();
    domain.set_schema_syncer(Arc::clone(&syncer) as Arc<dyn SchemaSyncer>);
    domain.reload().await.unwrap();
    domain.start_load_schema_loop(&tokio::runtime::Handle::current());

    // Helper: assert 0 reloads and ~1s reconnect cadence while `fail_restart_forever` is set,
    // then clear failure and confirm recovery + validator restart.
    async fn assert_1s_retry_no_reload_then_recover(
        store: &FaultyStore,
        syncer: &MockSchemaSyncer,
        domain: &tidb_domain::Domain,
        expected_first: usize,
    ) {
        wait_until(Duration::from_secs(2), || {
            syncer.restart_calls.load(Ordering::SeqCst) >= expected_first
        })
        .await;
        let first_attempt_at = Instant::now();
        let reloads_at_first = store.current_version_calls.load(Ordering::SeqCst);

        // Wait 600ms (30x the 20ms reload tick): must NOT reload and must NOT retry before ~1s.
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(
            store.current_version_calls.load(Ordering::SeqCst),
            reloads_at_first,
            "unregistered loop must not reload schema while etcd is unreachable"
        );
        assert_eq!(
            syncer.restart_calls.load(Ordering::SeqCst),
            expected_first,
            "unregistered loop must wait ~1s between reconnect retries"
        );

        // Wait for the second reconnect attempt (~1s after the first) with still 0 reloads.
        wait_until(Duration::from_secs(2), || {
            syncer.restart_calls.load(Ordering::SeqCst) > expected_first
        })
        .await;
        assert!(
            first_attempt_at.elapsed() >= Duration::from_millis(800),
            "second retry fired too early: {:?}",
            first_attempt_at.elapsed()
        );
        assert_eq!(
            store.current_version_calls.load(Ordering::SeqCst),
            reloads_at_first,
            "unregistered loop must still not reload schema across retry"
        );

        // Etcd recovers -> next 1s retry succeeds and validator restarts.
        syncer.fail_restart_forever.store(false, Ordering::SeqCst);
        wait_until(Duration::from_secs(3), || {
            domain.schema_validator().is_started()
        })
        .await;
    }

    // Case 1: Normal session expiry (`must_restart_syncer`).
    syncer.fail_restart_forever.store(true, Ordering::SeqCst);
    syncer.expire_session();
    assert_1s_retry_no_reload_then_recover(&store, &syncer, &domain, 1).await;

    // Case 2: Post-stall recovery (`recover_sessions_after_stall`).
    let calls_before_stall = syncer.restart_calls.load(Ordering::SeqCst);
    syncer.fail_restart_forever.store(true, Ordering::SeqCst);
    domain.set_stalled(true);
    wait_until(Duration::from_secs(2), || {
        !domain.schema_validator().is_started()
    })
    .await;
    domain.set_stalled(false);
    assert_1s_retry_no_reload_then_recover(&store, &syncer, &domain, calls_before_stall + 1).await;

    // Case 3: Post-refusal recovery (`recover_sessions_after_refusal` / `pending_recovery_retry`).
    let calls_before_refusal = syncer.restart_calls.load(Ordering::SeqCst);
    syncer.fail_restart_forever.store(true, Ordering::SeqCst);
    domain.upgrade_guard().trigger_systable_refusal(
        SystableSource::SysVar,
        "mysql",
        "global_variables",
        1,
        5,
        "injected test refusal",
    );
    wait_until(Duration::from_secs(2), || {
        !domain.schema_validator().is_started() && *syncer.done().borrow()
    })
    .await;
    domain
        .upgrade_guard()
        .clear_systable_refusal(SystableSource::SysVar);
    assert_1s_retry_no_reload_then_recover(&store, &syncer, &domain, calls_before_refusal + 1)
        .await;

    domain.close().await;
}
