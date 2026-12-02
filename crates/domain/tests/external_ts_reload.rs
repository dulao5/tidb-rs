//! Integration tests for `Domain::wait_or_reload_for_external_ts`:
//! - `N` concurrent lagging callers coalesce onto a single detached reload flight.
//! - A caller timeout only drops the caller's notification wait and never cancels
//!   `Domain::reload()` mid-flight (preserving `mark_syncer_restarted()` strict full reload).

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use common::{MvccStore, create_diff, has_table, state, table};
use tidb_base::Error;
use tidb_domain::new_domain;
use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
use tidb_kv::version::Version;

struct DelayedStore {
    inner: Arc<MvccStore>,
    delay: Duration,
    current_version_calls: AtomicUsize,
    panic_next_current_version: AtomicBool,
}

impl Storage for DelayedStore {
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
        let should_panic = self
            .panic_next_current_version
            .swap(false, Ordering::SeqCst);
        let inner = Arc::clone(&self.inner);
        let delay = self.delay;
        let scope = scope.to_owned();
        Box::pin(async move {
            if should_panic {
                panic!("simulated panic inside Domain::reload()");
            }
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            inner.current_version(&scope).await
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

#[tokio::test]
async fn wait_or_reload_for_external_ts_coalesces_concurrent_callers() {
    let inner = Arc::new(MvccStore::default());
    let t1 = table(110, "sbtest1");
    let t2 = table(111, "sbtest2");
    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 111);
    inner
        .states
        .write()
        .push((100, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));

    let store = Arc::new(DelayedStore {
        inner: Arc::clone(&inner),
        delay: Duration::from_millis(50),
        current_version_calls: AtomicUsize::new(0),
        panic_next_current_version: AtomicBool::new(false),
    });
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();
    assert_eq!(domain.synced_ts(), 100);

    // Advance store to ts=250 (v2 adding sbtest2) and launch 8 concurrent lagging callers.
    inner
        .states
        .write()
        .push((250, Arc::new(state(2, &[&t1, &t2], &[d1, d2]))));
    store.current_version_calls.store(0, Ordering::SeqCst);

    let futs: Vec<_> = (0..8)
        .map(|_| {
            let d = Arc::clone(&domain);
            tokio::spawn(async move {
                d.wait_or_reload_for_external_ts(250, Duration::from_secs(2))
                    .await
            })
        })
        .collect();
    for f in futs {
        assert_eq!(f.await.unwrap(), 250);
    }
    assert_eq!(
        store.current_version_calls.load(Ordering::SeqCst),
        1,
        "8 concurrent callers must coalesce onto 1 singleflight reload"
    );
    let is = domain.info_schema().unwrap();
    assert_eq!(is.schema_meta_version(), 2);
    assert!(has_table(&is, "sbtest2").await);
}

#[tokio::test]
async fn wait_or_reload_for_external_ts_timeout_does_not_cancel_reload_or_lose_strict_flag() {
    let inner = Arc::new(MvccStore::default());
    let t1 = table(110, "sbtest1");
    let t2 = table(111, "sbtest2");
    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 111);
    inner
        .states
        .write()
        .push((100, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));

    let store = Arc::new(DelayedStore {
        inner: Arc::clone(&inner),
        delay: Duration::from_millis(120),
        current_version_calls: AtomicUsize::new(0),
        panic_next_current_version: AtomicBool::new(false),
    });
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();

    // Advance store to ts=300 (v2) and arm force_strict_full_reload via mark_syncer_restarted().
    inner
        .states
        .write()
        .push((300, Arc::new(state(2, &[&t1, &t2], &[d1, d2]))));
    store.current_version_calls.store(0, Ordering::SeqCst);
    domain.mark_syncer_restarted();

    // Caller waits only 20ms while reload takes 120ms: caller times out promptly at 100,
    // while the detached reload keeps running in the background.
    let before = domain
        .wait_or_reload_for_external_ts(300, Duration::from_millis(20))
        .await;
    assert_eq!(before, 100);

    // A second caller joining while the detached reload is still running reuses the same flight
    // (no second current_version RPC) and observes completion at ts=300 / v2 with sbtest2.
    let after = domain
        .wait_or_reload_for_external_ts(300, Duration::from_secs(2))
        .await;
    assert_eq!(after, 300);
    let is = domain.info_schema().unwrap();
    assert_eq!(is.schema_meta_version(), 2);
    assert!(has_table(&is, "sbtest2").await);
    assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn wait_or_reload_for_external_ts_clears_flight_on_reload_panic() {
    let inner = Arc::new(MvccStore::default());
    let t1 = table(110, "sbtest1");
    let t2 = table(111, "sbtest2");
    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 111);
    inner
        .states
        .write()
        .push((100, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));

    let store = Arc::new(DelayedStore {
        inner: Arc::clone(&inner),
        delay: Duration::ZERO,
        current_version_calls: AtomicUsize::new(0),
        panic_next_current_version: AtomicBool::new(false),
    });
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();

    // Advance store to ts=400 (v2) and arm a one-shot panic on Flight 1.
    inner
        .states
        .write()
        .push((400, Arc::new(state(2, &[&t1, &t2], &[d1, d2]))));
    store.current_version_calls.store(0, Ordering::SeqCst);
    store
        .panic_next_current_version
        .store(true, Ordering::SeqCst);

    // Flight 1 panics inside the detached task; FlightGuard must clear `external_reload_flight`
    // and wake the waiter cleanly instead of wedging subsequent flights forever.
    let ts_after_panic = domain
        .wait_or_reload_for_external_ts(400, Duration::from_secs(2))
        .await;
    assert_eq!(ts_after_panic, 100);
    assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 1);

    // Flight 2 must observe an empty flight slot, launch a fresh reload, and reach ts=400.
    let ts_recovered = domain
        .wait_or_reload_for_external_ts(400, Duration::from_secs(2))
        .await;
    assert_eq!(ts_recovered, 400);
    assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 2);
    let is = domain.info_schema().unwrap();
    assert!(has_table(&is, "sbtest2").await);
}
