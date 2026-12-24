//! Verifies `tidb_domain_load_schema_duration_seconds{action="total"|"load-diff"|"load-all"}`
//! observation parity with Go `pkg/domain/domain.go:loadInfoSchema`.
//!
//! Kept in its own integration test binary so no other concurrent test in the same process
//! mutates the global Prometheus histograms while asserting exact sample-count deltas.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::{MvccStore, create_diff, has_table, state, table};
use tidb_base::Error;
use tidb_domain::new_domain;
use tidb_infoschema::metrics_vars::metrics_vars;
use tidb_kv::Context;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
    OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry,
};
use tidb_kv::version::Version;
use tidb_model::{ActionCreateTable, SchemaDiff};

/// Storage wrapper that can fail either `get` (meta version probe) or `iter` (full-load scan).
struct FailingStore {
    inner: Arc<MvccStore>,
    fail_get: AtomicBool,
    fail_iter: AtomicBool,
}

struct FailingSnap {
    inner: Arc<dyn Snapshot>,
    fail_get: bool,
    fail_iter: bool,
}

impl Getter for FailingSnap {
    fn get<'a>(
        &'a self,
        ctx: &'a Context,
        k: &'a Key,
        opts: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        if self.fail_get {
            return Box::pin(async { Err(tidb_base::errors::new("injected get failure")) });
        }
        self.inner.get(ctx, k, opts)
    }
}

impl Retriever for FailingSnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        if self.fail_iter {
            return Box::pin(async { Err(tidb_base::errors::new("injected iter failure")) });
        }
        self.inner.iter(k, upper)
    }

    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.inner.iter_reverse(k, upper)
    }
}

impl BatchGetter for FailingSnap {
    fn batch_get<'a>(
        &'a self,
        ctx: &'a Context,
        keys: &'a [Key],
        opts: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        self.inner.batch_get(ctx, keys, opts)
    }
}

impl Snapshot for FailingSnap {
    fn set_option(&self, opt: isize, val: OptionValue) {
        self.inner.set_option(opt, val);
    }
}

impl Storage for FailingStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        unimplemented!()
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        Arc::new(FailingSnap {
            inner: self.inner.get_snapshot(ver),
            fail_get: self.fail_get.load(Ordering::Acquire),
            fail_iter: self.fail_iter.load(Ordering::Acquire),
        })
    }
    fn get_client(&self) -> Arc<dyn Client> {
        unimplemented!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        String::new()
    }
    fn current_version<'a>(&'a self, scope: &'a str) -> KvFuture<'a, Version> {
        self.inner.current_version(scope)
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

fn counts() -> (u64, u64, u64) {
    let m = metrics_vars();
    (
        m.load_schema_duration_total.get_sample_count(),
        m.load_schema_duration_load_diff.get_sample_count(),
        m.load_schema_duration_load_all.get_sample_count(),
    )
}

#[tokio::test]
async fn load_schema_duration_matches_go_semantics() {
    let inner = Arc::new(MvccStore::default());
    let store = Arc::new(FailingStore {
        inner: Arc::clone(&inner),
        fail_get: AtomicBool::new(false),
        fail_iter: AtomicBool::new(false),
    });
    let t1 = table(110, "t1");
    let d1 = create_diff(1, 110);
    inner
        .states
        .write()
        .push((10, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));

    // Zero lease so retryable-error loops do not stall test execution.
    let domain = tidb_domain::new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(10),
    );
    let _ = new_domain(Arc::clone(&inner) as Arc<dyn Storage>); // verify constructor unaffected

    // 1. Initial full load: total +1, load-diff +0, load-all +1.
    let before = counts();
    let r = domain.reload_at(10).await.unwrap();
    assert!(!r.hit_cache && r.changes.is_none());
    assert!(has_table(&r.is, "t1").await);
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (1, 0, 1),
        "initial full load must observe total and load-all only"
    );

    // 2. Cache hit at same schema version: total +1, load-diff +0, load-all +0.
    let before = counts();
    let r = domain.reload_at(15).await.unwrap();
    assert!(r.hit_cache);
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (1, 0, 0),
        "cache hit must observe total only"
    );

    // 3. Diff load success: total +1, load-diff +1, load-all +0.
    let t2 = table(111, "t2");
    let d2 = create_diff(2, 111);
    inner.states.write().push((
        20,
        Arc::new(state(2, &[&t1, &t2], &[d1.clone(), d2.clone()])),
    ));
    let before = counts();
    let r = domain.reload_at(20).await.unwrap();
    assert!(!r.hit_cache && r.changes.is_some());
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (1, 1, 0),
        "diff load success must observe total and load-diff only"
    );

    // 4. Diff load failure falling back to full load (RegenerateSchemaMap): total +1, load-diff +0, load-all +1.
    let d3 = SchemaDiff {
        version: 3,
        type_: ActionCreateTable,
        schema_id: 2,
        table_id: 112,
        regenerate_schema_map: true,
        ..Default::default()
    };
    let t3 = table(112, "t3");
    inner.states.write().push((
        30,
        Arc::new(state(
            3,
            &[&t1, &t2, &t3],
            &[d1.clone(), d2.clone(), d3.clone()],
        )),
    ));
    let before = counts();
    let r = domain.reload_at(30).await.unwrap();
    assert!(!r.hit_cache && r.changes.is_none());
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (1, 0, 1),
        "diff fallback to full load must observe total and load-all (not load-diff)"
    );

    // 5. Snapshot full load (`is_snapshot = true` on a version not in InfoCache):
    //    total +1, load-diff +0, load-all +1, load_schema_total{type="snapshot"} +1.
    let m = tidb_infoschema::metrics_vars::metrics_vars();
    let snap_domain = tidb_domain::new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(10),
    );
    let before = counts();
    let snap_before = m.load_schema_counter_snapshot.get();
    let snap_is = snap_domain.get_snapshot_info_schema(10).await.unwrap();
    assert_eq!(snap_is.schema_meta_version(), 1);
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (1, 0, 1),
        "snapshot full load must observe total and load-all only"
    );
    assert_eq!(
        m.load_schema_counter_snapshot.get() - snap_before,
        1,
        "snapshot cache miss must increment tidb_domain_load_schema_total{{type=\"snapshot\"}}"
    );

    // 5b. Snapshot cache hit (`get_by_snapshot_ts` hits existing entry with non-zero schema_ts):
    //     neither `load_schema_duration` nor `load_schema_total{type="snapshot"}` increments.
    //     (`MemSnap` returns commit_ts=0, so seed an explicit schema_ts=30 entry directly.)
    let hit_domain = new_domain(Arc::clone(&inner) as Arc<dyn Storage>);
    hit_domain.info_cache().insert(Arc::clone(&r.is), 30);
    let before = counts();
    let snap_before = m.load_schema_counter_snapshot.get();
    let hit_is = hit_domain.get_snapshot_info_schema(30).await.unwrap();
    assert_eq!(hit_is.schema_meta_version(), 3);
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (0, 0, 0),
        "snapshot cache hit must not call load_info_schema"
    );
    assert_eq!(
        m.load_schema_counter_snapshot.get() - snap_before,
        0,
        "snapshot cache hit must not increment load_schema_total{{type=\"snapshot\"}}"
    );

    // 6. Early failure on GetSchemaVersionWithNonEmptyDiff: total +1, load-diff +0, load-all +0.
    store.fail_get.store(true, Ordering::Release);
    let before = counts();
    let err = domain.load_info_schema(40, false).await;
    assert!(err.is_err());
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (1, 0, 0),
        "early probe failure must observe total only"
    );
    store.fail_get.store(false, Ordering::Release);

    // 7. Full-load fetch failure (iter error on new version forcing full reload): total +1, load-diff +0, load-all +0.
    let v_big = 3 + tidb_domain::domain::LOAD_SCHEMA_DIFF_VERSION_GAP_THRESHOLD;
    let d_big = create_diff(v_big, 113);
    let t4 = table(113, "t4");
    inner.states.write().push((
        50,
        Arc::new(state(v_big, &[&t1, &t2, &t3, &t4], &[d1, d2, d3, d_big])),
    ));
    store.fail_iter.store(true, Ordering::Release);
    let before = counts();
    let err = domain.load_info_schema(50, false).await;
    assert!(err.is_err());
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (1, 0, 0),
        "full-load fetch failure must observe total only (not load-all)"
    );

    // 8. Snapshot full-load fetch failure via `get_snapshot_info_schema`:
    //    total +1, load-diff +0, load-all +0, load_schema_total{type="snapshot"} +1 (matches Go
    //    `pkg/domain/domain.go:715-717`, which increments snapshot counter unconditionally after
    //    `loadInfoSchema`).
    let before = counts();
    let snap_before = m.load_schema_counter_snapshot.get();
    let err = snap_domain.get_snapshot_info_schema(50).await;
    assert!(err.is_err());
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (1, 0, 0),
        "snapshot full-load fetch failure must observe total only (not load-all)"
    );
    assert_eq!(
        m.load_schema_counter_snapshot.get() - snap_before,
        1,
        "snapshot fetch failure still increments load_schema_total{{type=\"snapshot\"}}"
    );
    store.fail_iter.store(false, Ordering::Release);

    // Ensure non-empty Prometheus text export contains all three action series and snapshot total.
    let encoded = tidb_metrics::gather_text();
    for action in ["total", "load-diff", "load-all"] {
        let needle =
            format!(r#"tidb_domain_load_schema_duration_seconds_count{{action="{action}"}}"#);
        assert!(
            encoded.contains(&needle),
            "missing `{needle}` in Prometheus scrape"
        );
    }
    assert!(
        encoded.contains(r#"tidb_domain_load_schema_total{type="snapshot"}"#),
        "missing snapshot series in Prometheus scrape"
    );
}
