use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tidb_sessionctx::topsql_state;

use super::*;

struct TopSqlToggleGuard {
    _lock: parking_lot::MutexGuard<'static, ()>,
    prev: bool,
}

impl TopSqlToggleGuard {
    fn set(enabled: bool) -> Self {
        let lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
        let prev = topsql_state::top_sql_enabled();
        if enabled {
            topsql_state::enable_top_sql();
        } else {
            topsql_state::disable_top_sql();
        }
        Self { _lock: lock, prev }
    }
}

impl Drop for TopSqlToggleGuard {
    fn drop(&mut self) {
        if self.prev {
            topsql_state::enable_top_sql();
        } else {
            topsql_state::disable_top_sql();
        }
    }
}

struct RecordingCollector {
    maps: Mutex<Vec<StatementStatsMap>>,
}

impl RecordingCollector {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            maps: Mutex::new(Vec::new()),
        })
    }

    fn take_all(&self) -> Vec<StatementStatsMap> {
        std::mem::take(&mut *self.maps.lock())
    }
}

impl Collector for RecordingCollector {
    fn collect_stmt_stats_map(&self, data: StatementStatsMap) {
        self.maps.lock().push(data);
    }
}

#[test]
fn statement_stats_begin_finish_take_and_negative_duration() {
    let stats = StatementStats::new_unregistered();
    assert!(!stats.finished());

    stats.on_execution_begin(b"sql1", b"plan1", 120);
    stats.on_execution_finished(b"sql1", b"plan1", Duration::from_millis(5), 340);
    // Negative duration must be ignored (matches Go `if ns < 0 { return }`).
    stats.on_execution_finished_ns_weighted(b"sql1", b"plan1", -10, 999, 1.0);

    let data = stats.take();
    assert_eq!(data.len(), 1);
    let key = SQLPlanDigest {
        sql_digest: BinaryDigest::from("sql1"),
        plan_digest: BinaryDigest::from("plan1"),
    };
    let item = data.get(&key).expect("sql1/plan1 entry");
    assert_eq!(item.exec_count, 1);
    assert_eq!(item.sum_duration_ns, 5_000_000);
    assert_eq!(item.duration_count, 1);
    assert_eq!(item.network_in_bytes, 120);
    assert_eq!(item.network_out_bytes, 340);

    // Take empties the local map.
    assert!(stats.take().is_empty());

    stats.set_finished();
    assert!(stats.finished());
}

#[test]
fn statement_stats_weighted_extrapolation() {
    let stats = StatementStats::new_unregistered();
    // 25% sampling rate => weight = 4.0.
    stats.on_execution_begin_weighted(b"s1", b"p1", 50, 4.0);
    stats.on_execution_finished_ns_weighted(b"s1", b"p1", 1_250_000, 100, 4.0);
    let counter = stats.create_kv_exec_counter_weighted(b"s1", b"p1", 4.0);
    counter.mark("10.0.0.1:20160");
    counter.mark("10.0.0.1:20160"); // deduped within statement
    counter.mark("10.0.0.2:20160");

    let data = stats.take();
    let item = data
        .get(&SQLPlanDigest {
            sql_digest: BinaryDigest::from("s1"),
            plan_digest: BinaryDigest::from("p1"),
        })
        .expect("entry");
    assert_eq!(item.exec_count, 4);
    assert_eq!(item.network_in_bytes, 200);
    assert_eq!(item.sum_duration_ns, 5_000_000);
    assert_eq!(item.duration_count, 4);
    assert_eq!(item.network_out_bytes, 400);
    assert_eq!(
        item.kv_stats_item.kv_exec_count.get("10.0.0.1:20160"),
        Some(&4)
    );
    assert_eq!(
        item.kv_stats_item.kv_exec_count.get("10.0.0.2:20160"),
        Some(&4)
    );
}

#[test]
fn statement_stats_map_merge() {
    let s1 = StatementStats::new_unregistered();
    let s2 = StatementStats::new_unregistered();

    s1.on_execution_begin(b"sql1", b"plan1", 10);
    s1.on_execution_finished(b"sql1", b"plan1", Duration::from_millis(2), 20);
    s1.create_kv_exec_counter(b"sql1", b"plan1")
        .mark("tikv-1:20160");

    s2.on_execution_begin(b"sql1", b"plan1", 30);
    s2.on_execution_finished(b"sql1", b"plan1", Duration::from_millis(3), 40);
    s2.create_kv_exec_counter(b"sql1", b"plan1")
        .mark("tikv-1:20160");
    s2.create_kv_exec_counter(b"sql1", b"plan1")
        .mark("tikv-2:20160");
    s2.on_execution_begin(b"sql2", b"plan2", 5);

    let mut m1 = s1.take();
    m1.merge(s2.take());

    assert_eq!(m1.len(), 2);
    let item1 = m1
        .get(&SQLPlanDigest {
            sql_digest: BinaryDigest::from("sql1"),
            plan_digest: BinaryDigest::from("plan1"),
        })
        .unwrap();
    assert_eq!(item1.exec_count, 2);
    assert_eq!(item1.sum_duration_ns, 5_000_000);
    assert_eq!(item1.duration_count, 2);
    assert_eq!(item1.network_in_bytes, 40);
    assert_eq!(item1.network_out_bytes, 60);
    assert_eq!(
        item1.kv_stats_item.kv_exec_count.get("tikv-1:20160"),
        Some(&2)
    );
    assert_eq!(
        item1.kv_stats_item.kv_exec_count.get("tikv-2:20160"),
        Some(&1)
    );

    let item2 = m1
        .get(&SQLPlanDigest {
            sql_digest: BinaryDigest::from("sql2"),
            plan_digest: BinaryDigest::from("plan2"),
        })
        .unwrap();
    assert_eq!(item2.exec_count, 1);
    assert_eq!(item2.network_in_bytes, 5);
}

#[test]
fn kv_exec_counter_dedup_and_rpc_interceptor_gate() {
    let _toggle = TopSqlToggleGuard::set(false);
    let stats = StatementStats::new_unregistered();
    let counter = stats.create_kv_exec_counter(b"sql_kv", b"plan_kv");
    let hook = counter.rpc_interceptor();

    // Top SQL OFF: RPCInterceptor must not mark.
    hook.mark("127.0.0.1:20160");
    assert!(stats.take().is_empty());

    // Top SQL ON: RPCInterceptor deduplicates repeated calls to the same store within a stmt.
    topsql_state::enable_top_sql();
    hook.mark("127.0.0.1:20160");
    hook.mark("127.0.0.1:20160");
    hook.mark("127.0.0.1:20161");

    let data = stats.take();
    let item = data
        .get(&SQLPlanDigest {
            sql_digest: BinaryDigest::from("sql_kv"),
            plan_digest: BinaryDigest::from("plan_kv"),
        })
        .expect("kv entry");
    assert_eq!(
        item.kv_stats_item.kv_exec_count.get("127.0.0.1:20160"),
        Some(&1)
    );
    assert_eq!(
        item.kv_stats_item.kv_exec_count.get("127.0.0.1:20161"),
        Some(&1)
    );
}

#[test]
fn aggregator_drains_when_disabled_and_unregisters_finished_without_underflow() {
    let _toggle = TopSqlToggleGuard::set(false);
    let agg = Aggregator::with_interval(Duration::from_millis(20));
    let collector = RecordingCollector::new();
    let collector_dyn: Arc<dyn Collector> = collector.clone();
    agg.register_collector(Arc::clone(&collector_dyn));

    let s1 = StatementStats::new_unregistered();
    let s2 = StatementStats::new_unregistered();
    agg.register(Arc::clone(&s1));
    agg.register(Arc::clone(&s2));
    assert_eq!(agg.stats_len(), 2);

    // Duplicate unregister must not underflow stats_len.
    agg.unregister(&s2);
    agg.unregister(&s2);
    assert_eq!(agg.stats_len(), 1);
    agg.register(Arc::clone(&s2));
    assert_eq!(agg.stats_len(), 2);

    // Disabled: aggregate() drains s1 so buffers don't leak, without forwarding to collector.
    s1.on_execution_begin(b"sql_off", b"plan_off", 42);
    agg.aggregate();
    assert!(s1.take().is_empty(), "disabled aggregate must still drain");
    assert!(
        collector.take_all().is_empty(),
        "disabled aggregate must not forward to collector"
    );

    // Enabled: aggregate() forwards merged data and removes finished sessions.
    topsql_state::enable_top_sql();
    s1.on_execution_begin(b"sql_on", b"plan_on", 10);
    s2.on_execution_begin(b"sql_on", b"plan_on", 20);
    s2.set_finished();
    agg.aggregate();

    assert_eq!(agg.stats_len(), 1, "finished s2 must be unregistered");
    let collected = collector.take_all();
    assert_eq!(collected.len(), 1);
    let item = collected[0]
        .get(&SQLPlanDigest {
            sql_digest: BinaryDigest::from("sql_on"),
            plan_digest: BinaryDigest::from("plan_on"),
        })
        .expect("merged entry");
    assert_eq!(item.exec_count, 2);
    assert_eq!(item.network_in_bytes, 30);

    agg.unregister_collector(&collector_dyn);
    s1.on_execution_begin(b"sql_after_unreg", b"", 1);
    agg.aggregate();
    assert!(collector.take_all().is_empty());
}

#[tokio::test]
async fn aggregator_async_loop_collects_and_closes_cleanly() {
    let _toggle = TopSqlToggleGuard::set(true);
    let agg = Aggregator::with_interval(Duration::from_millis(20));
    let collector = RecordingCollector::new();
    agg.register_collector(collector.clone());

    let stats = StatementStats::new_unregistered();
    agg.register(Arc::clone(&stats));
    assert!(agg.closed());

    agg.start();
    assert!(!agg.closed());
    stats.on_execution_begin(b"sql_loop", b"plan_loop", 77);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if !collector.maps.lock().is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "aggregator loop failed to emit snapshot"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    agg.close_async().await;
    assert!(agg.closed());

    let maps = collector.take_all();
    let total_exec: u64 = maps
        .iter()
        .filter_map(|m| {
            m.get(&SQLPlanDigest {
                sql_digest: BinaryDigest::from("sql_loop"),
                plan_digest: BinaryDigest::from("plan_loop"),
            })
        })
        .map(|i| i.exec_count)
        .sum();
    assert_eq!(total_exec, 1);
}

#[test]
fn aggregator_max_stmt_stats_size_cap() {
    let agg = Aggregator::with_interval(Duration::from_secs(1));

    // At exactly MAX_STMT_STATS_SIZE, Go `aggregator.go:100` (`statsLen > maxStmtStatsSize`)
    // still accepts registration, incrementing to MAX_STMT_STATS_SIZE + 1.
    agg.set_stats_len_for_test(MAX_STMT_STATS_SIZE);
    let accepted = StatementStats::new_unregistered();
    agg.register(Arc::clone(&accepted));
    assert_eq!(agg.stats_len(), MAX_STMT_STATS_SIZE + 1);

    // At MAX_STMT_STATS_SIZE + 1, subsequent registrations are rejected without changing stats_len.
    let rejected = StatementStats::new_unregistered();
    agg.register(Arc::clone(&rejected));
    assert_eq!(agg.stats_len(), MAX_STMT_STATS_SIZE + 1);

    // Only the accepted session is drained by aggregate(); rejected remains untouched.
    accepted.on_execution_begin(b"sql_ok", b"", 1);
    rejected.on_execution_begin(b"sql_drop", b"", 1);
    agg.aggregate();
    assert!(
        accepted.take().is_empty(),
        "accepted session must be drained"
    );
    assert_eq!(
        rejected.take().len(),
        1,
        "rejected session must not be registered or drained"
    );
}
