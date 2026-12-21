use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tidb_sessionctx::topsql_state;

use super::datamodel::*;
use super::datasink::*;
use super::metrics::{init as init_reporter_metrics, reporter_metrics};
use super::reporter::*;
use crate::topsql::collector::{CpuCollectorController, ProcessCpuTimeUpdater, SqlCpuTimeRecord};
use crate::topsql::stmtstats::{
    BinaryDigest, KvStatementStatsItem, SQLPlanDigest, StatementStatsItem, StatementStatsMap,
};

struct TopSqlGlobalsGuard {
    _lock: parking_lot::MutexGuard<'static, ()>,
    prev_enabled: bool,
    prev_max_stmt: i64,
    prev_max_collect: i64,
    prev_interval: i64,
    prev_precision: i64,
}

impl TopSqlGlobalsGuard {
    fn lock() -> Self {
        let lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
        Self {
            _lock: lock,
            prev_enabled: topsql_state::top_sql_enabled(),
            prev_max_stmt: topsql_state::TopSQLMaxStatementCount.load(Ordering::Relaxed),
            prev_max_collect: topsql_state::TopSQLMaxCollect.load(Ordering::Relaxed),
            prev_interval: topsql_state::TopSQLReportIntervalSeconds.load(Ordering::Relaxed),
            prev_precision: topsql_state::TopSQLPrecisionSeconds.load(Ordering::Relaxed),
        }
    }
}

impl Drop for TopSqlGlobalsGuard {
    fn drop(&mut self) {
        if self.prev_enabled {
            topsql_state::enable_top_sql();
        } else {
            topsql_state::disable_top_sql();
        }
        topsql_state::TopSQLMaxStatementCount.store(self.prev_max_stmt, Ordering::Relaxed);
        topsql_state::TopSQLMaxCollect.store(self.prev_max_collect, Ordering::Relaxed);
        topsql_state::TopSQLReportIntervalSeconds.store(self.prev_interval, Ordering::Relaxed);
        topsql_state::TopSQLPrecisionSeconds.store(self.prev_precision, Ordering::Relaxed);
    }
}

struct MockDataSink {
    data: Mutex<Vec<Arc<ReportData>>>,
    closed: AtomicBool,
}

impl MockDataSink {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            data: Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
        })
    }

    fn take_all(&self) -> Vec<Arc<ReportData>> {
        std::mem::take(&mut *self.data.lock())
    }
}

impl DataSink for MockDataSink {
    fn try_send(&self, data: Arc<ReportData>, _deadline: Instant) -> Result<(), String> {
        self.data.lock().push(data);
        Ok(())
    }

    fn on_reporter_closing(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }
}

fn mock_decode_plan() -> PlanBinaryDecodeFunc {
    Arc::new(|s: &str| Ok(format!("[decoded] {s}")))
}

fn mock_compress_plan() -> PlanBinaryCompressFunc {
    Arc::new(|b: &[u8]| format!("[encoded] {}", String::from_utf8_lossy(b)))
}

#[test]
fn ts_item_and_ts_items_sort_and_to_proto() {
    let mut kv = HashMap::new();
    kv.insert("127.0.0.1:20160".to_owned(), 4);
    let item = TsItem {
        timestamp: 1,
        cpu_time_ms: 2,
        stmt_stats: StatementStatsItem {
            exec_count: 3,
            sum_duration_ns: 50_000,
            duration_count: 2,
            network_in_bytes: 11,
            network_out_bytes: 22,
            kv_stats_item: KvStatementStatsItem { kv_exec_count: kv },
        },
    };
    let pb = item.to_proto();
    assert_eq!(pb.get_timestamp_sec(), 1);
    assert_eq!(pb.get_cpu_time_ms(), 2);
    assert_eq!(pb.get_stmt_exec_count(), 3);
    assert_eq!(pb.get_stmt_duration_sum_ns(), 50_000);
    assert_eq!(pb.get_stmt_duration_count(), 2);
    assert_eq!(pb.get_stmt_network_in_bytes(), 11);
    assert_eq!(pb.get_stmt_network_out_bytes(), 22);
    assert_eq!(pb.get_stmt_kv_exec_count().get("127.0.0.1:20160"), Some(&4));

    let mut items = TsItems(Vec::new());
    assert!(items.sorted());
    assert!(items.to_proto().is_empty());

    items = TsItems(vec![
        TsItem {
            timestamp: 2,
            ..zero_ts_item()
        },
        TsItem {
            timestamp: 3,
            ..zero_ts_item()
        },
        TsItem {
            timestamp: 1,
            ..zero_ts_item()
        },
    ]);
    assert!(!items.sorted());
    assert!(items.less(2, 0));
    items.swap(0, 2);
    items.sort_by_ts();
    assert!(items.sorted());
    assert_eq!(items.len(), 3);
    assert_eq!(items.0[0].timestamp, 1);
    assert_eq!(items.0[1].timestamp, 2);
    assert_eq!(items.0[2].timestamp, 3);
    assert_eq!(items.to_proto().len(), 3);
}

#[test]
fn record_sort_append_merge_and_zero_ms_preserved() {
    let _g = TopSqlGlobalsGuard::lock();
    let mut r = new_record(b"SQL-1", b"PLAN-1");
    r.append_cpu_time(1, 0); // 0ms must be preserved
    r.append_stmt_stats_item(
        1,
        StatementStatsItem {
            exec_count: 1,
            sum_duration_ns: 10_000,
            ..Default::default()
        },
    );
    r.append_cpu_time(2, 5);
    r.append_cpu_time(3, 7);
    r.append_stmt_stats_item(
        3,
        StatementStatsItem {
            exec_count: 2,
            sum_duration_ns: 30_000,
            ..Default::default()
        },
    );
    assert_eq!(r.len(), 3);
    assert_eq!(r.total_cpu_time_ms, 12);
    assert_eq!(r.ts_items.0[0].cpu_time_ms, 0);
    assert_eq!(r.ts_items.0[0].stmt_stats.exec_count, 1);
    assert_eq!(r.ts_items.0[2].stmt_stats.exec_count, 2);

    // Swap keeps ts_index consistent.
    assert!(r.less(0, 2));
    r.swap(0, 2);
    assert_eq!(r.ts_index[&1], 2);
    assert_eq!(r.ts_index[&3], 0);
    r.sort_by_ts();
    assert_eq!(r.ts_index[&1], 0);
    assert_eq!(r.ts_index[&2], 1);
    assert_eq!(r.ts_index[&3], 2);

    // Merge with an unsorted second record sorts `r2` and merges overlapping + disjoint timestamps.
    let mut r2 = new_record(b"SQL-1", b"");
    r2.append_cpu_time(6, 6);
    r2.append_cpu_time(2, 4);
    r2.append_cpu_time(4, 4);
    r.merge(&mut r2);
    assert!(r2.ts_items.sorted());
    assert_eq!(r.ts_items.len(), 5);
    assert_eq!(r.ts_index.len(), 5);
    assert_eq!(r.total_cpu_time_ms, 26);
    assert_eq!(r.ts_items.0[1].timestamp, 2);
    assert_eq!(r.ts_items.0[1].cpu_time_ms, 9);

    let pb = r.to_proto();
    assert_eq!(pb.get_sql_digest(), b"SQL-1");
    assert_eq!(pb.get_plan_digest(), b"PLAN-1");
    assert!(pb.get_keyspace_name().is_empty());
    assert_eq!(pb.get_items().len(), 5);
}

#[test]
fn records_and_cpu_records_top_n_and_sort() {
    let mut rs = Records(vec![
        Record {
            total_cpu_time_ms: 1,
            ..Default::default()
        },
        Record {
            total_cpu_time_ms: 3,
            ..Default::default()
        },
        Record {
            total_cpu_time_ms: 2,
            ..Default::default()
        },
    ]);
    assert!(rs.less(1, 0));
    rs.swap(0, 1);
    rs.sort_desc();
    assert_eq!(rs.len(), 3);
    assert_eq!(rs.0[0].total_cpu_time_ms, 3);

    let (top, evicted) = rs.top_n(2);
    assert_eq!(top.len(), 2);
    assert_eq!(evicted.len(), 1);
    assert_eq!(evicted.0[0].total_cpu_time_ms, 1);
    assert_eq!(top.to_proto().len(), 2);

    let mut cpu = CpuRecords(vec![
        SqlCpuTimeRecord {
            sql_digest: b"s1".to_vec(),
            plan_digest: b"p1".to_vec(),
            cpu_time_ms: 1,
        },
        SqlCpuTimeRecord {
            sql_digest: b"s3".to_vec(),
            plan_digest: b"p3".to_vec(),
            cpu_time_ms: 3,
        },
        SqlCpuTimeRecord {
            sql_digest: b"s2".to_vec(),
            plan_digest: b"p2".to_vec(),
            cpu_time_ms: 2,
        },
    ]);
    assert!(cpu.less(1, 0));
    cpu.swap(0, 1);
    cpu.sort_desc();
    assert_eq!(cpu.len(), 3);
    let (top_cpu, evicted_cpu) = cpu.clone().top_n(0);
    assert_eq!(top_cpu.len(), 3);
    assert_eq!(evicted_cpu.len(), 0);
    let (top_cpu, evicted_cpu) = cpu.top_n(2);
    assert_eq!(top_cpu.len(), 2);
    assert_eq!(evicted_cpu.len(), 1);
    assert_eq!(evicted_cpu.0[0].cpu_time_ms, 1);
}

#[test]
fn collecting_eviction_others_zero_ms_and_remove_invalid_plan_order() {
    let _g = TopSqlGlobalsGuard::lock();
    let mut buf = Vec::with_capacity(64);
    assert_eq!(encode_key(&mut buf, b"S", b"P"), b"SP");

    let mut c = new_collecting();
    c.mark_as_evicted(1, b"SQL-1", b"PLAN-1");
    assert!(c.has_evicted(1, b"SQL-1", b"PLAN-1"));
    assert!(!c.has_evicted(1, b"SQL-2", b"PLAN-2"));
    assert!(!c.has_evicted(2, b"SQL-1", b"PLAN-1"));

    // 0ms evicted CPU must NOT create an `others` record (Go datamodel.go:500).
    c.append_others_cpu_time(1, 0);
    assert!(!c.records.contains_key(KEY_OTHERS));

    // Populate multi-plan SQL-1 (kept separate), single-plan + empty-plan SQL-2/SQL-3 (merged),
    // and non-zero `others` (removed before remove_invalid_plan_record and appended last).
    for (sql, plan, tss) in [
        (&b"SQL-1"[..], &b"PLAN-1"[..], vec![1u64, 2, 3, 5]),
        (b"SQL-1", b"PLAN-2", vec![1, 2, 5, 6]),
        (b"SQL-2", b"PLAN-1", vec![1, 2, 3, 5]),
        (b"SQL-2", b"", vec![1, 2, 3, 4, 6]),
        (b"SQL-3", b"", vec![2, 3, 5]),
        (b"SQL-3", b"PLAN-1", vec![1, 2, 3, 4, 6]),
    ] {
        let rec = c.get_or_create_record(sql, plan);
        for ts in tss {
            rec.append_cpu_time(ts, 1);
        }
    }
    c.append_others_cpu_time(1, 10);
    c.append_others_stmt_stats_item(
        1,
        StatementStatsItem {
            exec_count: 5,
            ..Default::default()
        },
    );

    let mut taken = c.take();
    assert!(c.records.is_empty());

    let report_records = taken.get_report_records();
    // 4 SQL records (SQL-1/P1, SQL-1/P2, SQL-2/P1, SQL-3/P1) + 1 others at the very end.
    assert_eq!(report_records.len(), 5);
    let others = report_records.0.last().expect("others last");
    assert!(others.sql_digest.is_empty());
    assert!(others.plan_digest.is_empty());
    assert_eq!(others.total_cpu_time_ms, 10);
    assert_eq!(others.ts_items.0[0].stmt_stats.exec_count, 5);

    let sql2 = report_records
        .0
        .iter()
        .find(|r| r.sql_digest == b"SQL-2")
        .expect("SQL-2 merged");
    assert_eq!(sql2.plan_digest, b"PLAN-1");
    assert_eq!(
        sql2.ts_items
            .0
            .iter()
            .map(|i| (i.timestamp, i.cpu_time_ms))
            .collect::<Vec<_>>(),
        vec![(1, 2), (2, 2), (3, 2), (4, 1), (5, 1), (6, 1)]
    );

    let sql3 = report_records
        .0
        .iter()
        .find(|r| r.sql_digest == b"SQL-3")
        .expect("SQL-3 merged");
    assert_eq!(sql3.plan_digest, b"PLAN-1");
    assert_eq!(
        sql3.ts_items
            .0
            .iter()
            .map(|i| (i.timestamp, i.cpu_time_ms))
            .collect::<Vec<_>>(),
        vec![(1, 1), (2, 2), (3, 2), (4, 1), (5, 1), (6, 1)]
    );
}

#[test]
fn normalized_sql_and_plan_maps_max_collect_metrics_and_to_proto() {
    let _g = TopSqlGlobalsGuard::lock();
    init_reporter_metrics();
    topsql_state::TopSQLMaxCollect.store(2, Ordering::Relaxed);

    let before_sql_ignored = reporter_metrics().ignore_exceed_sql_counter.get();
    let sql_map = new_normalized_sql_map();
    sql_map.register(b"SQL-1", b"select 1", true);
    // Duplicate digest does not double-count length.
    sql_map.register(b"SQL-1", b"select 1", true);
    assert_eq!(sql_map.len(), 1);
    sql_map.register(b"SQL-2", b"select 2", false);
    sql_map.register(b"SQL-3", b"select 3", true);
    assert_eq!(sql_map.len(), 2);
    assert!(sql_map.get(b"SQL-1").is_some_and(|m| m.is_internal));
    assert!(sql_map.get(b"SQL-3").is_none());
    assert_eq!(
        reporter_metrics().ignore_exceed_sql_counter.get(),
        before_sql_ignored + 1
    );

    let taken_sql = sql_map.take();
    assert_eq!(sql_map.len(), 0);
    assert_eq!(taken_sql.len(), 2);
    let sql_protos = taken_sql.to_proto();
    assert_eq!(sql_protos.len(), 2);
    assert!(sql_protos.iter().all(|m| m.keyspace_name.is_empty()));

    let before_plan_ignored = reporter_metrics().ignore_exceed_plan_counter.get();
    let plan_map = new_normalized_plan_map();
    plan_map.register(b"PLAN-1", "small", false);
    plan_map.register(b"PLAN-2", "large-plan", true);
    plan_map.register(b"PLAN-3", "dropped", false);
    assert_eq!(plan_map.len(), 2);
    assert!(plan_map.get(b"PLAN-2").is_some_and(|m| m.is_large));
    assert!(plan_map.get(b"PLAN-3").is_none());
    assert_eq!(
        reporter_metrics().ignore_exceed_plan_counter.get(),
        before_plan_ignored + 1
    );

    let taken_plan = plan_map.take();
    assert_eq!(plan_map.len(), 0);
    let decode = mock_decode_plan();
    let compress = mock_compress_plan();
    let plan_protos = taken_plan.to_proto(&decode, &compress);
    assert_eq!(plan_protos.len(), 2);
    let p1 = plan_protos
        .iter()
        .find(|p| p.get_plan_digest() == b"PLAN-1")
        .expect("PLAN-1");
    assert_eq!(p1.get_normalized_plan(), "[decoded] small");
    assert!(p1.get_encoded_normalized_plan().is_empty());
    let p2 = plan_protos
        .iter()
        .find(|p| p.get_plan_digest() == b"PLAN-2")
        .expect("PLAN-2");
    assert!(p2.get_normalized_plan().is_empty());
    assert_eq!(p2.get_encoded_normalized_plan(), "[encoded] large-plan");

    // Decode error skips that entry cleanly without panicking.
    let err_decode: PlanBinaryDecodeFunc = Arc::new(|_| Err("corrupt plan".to_owned()));
    let only_large = taken_plan.to_proto(&err_decode, &compress);
    assert_eq!(only_large.len(), 1);
    assert_eq!(only_large[0].get_plan_digest(), b"PLAN-2");
}

#[test]
fn default_data_sink_registerer_cap_and_top_sql_toggle() {
    let _g = TopSqlGlobalsGuard::lock();
    topsql_state::disable_top_sql();
    assert!(!topsql_state::top_sql_enabled());

    let closed = Arc::new(AtomicBool::new(false));
    let reg = new_default_data_sink_registerer(Arc::clone(&closed));

    let mut sinks: Vec<Arc<dyn DataSink>> = Vec::new();
    for _ in 0..MAX_DATA_SINKS {
        let s: Arc<dyn DataSink> = MockDataSink::new();
        reg.register(Arc::clone(&s)).expect("within cap");
        assert!(topsql_state::top_sql_enabled());
        sinks.push(s);
    }
    assert_eq!(reg.len(), MAX_DATA_SINKS);

    // 11th sink exceeds cap.
    let overflow: Arc<dyn DataSink> = MockDataSink::new();
    let err = reg.register(overflow).expect_err("must reject 11th sink");
    assert_eq!(err, "too many datasinks");

    // Deregistering all sinks disables Top SQL only when count reaches 0.
    for (idx, s) in sinks.iter().enumerate() {
        reg.deregister(s);
        let expect_enabled = idx + 1 < MAX_DATA_SINKS;
        assert_eq!(topsql_state::top_sql_enabled(), expect_enabled);
    }
    assert!(reg.is_empty());

    // Closed registerer rejects new registrations and ignores deregister.
    let kept: Arc<dyn DataSink> = MockDataSink::new();
    reg.register(Arc::clone(&kept))
        .expect("register before close");
    assert_eq!(reg.snapshot_sinks().len(), 1);
    closed.store(true, Ordering::SeqCst);
    reg.deregister(&kept);
    assert_eq!(reg.len(), 1);
    let after_close: Arc<dyn DataSink> = MockDataSink::new();
    let err = reg.register(after_close).expect_err("closed");
    assert_eq!(err, "DefaultDataSinkRegisterer closed");
    assert_eq!(reg.take_all_sinks().len(), 1);
    assert!(reg.is_empty());

    // ReportData::has_data checks all three fields.
    let empty = ReportData::default();
    assert!(!empty.has_data());
    assert!(
        ReportData {
            data_records: vec![tipb::TopSqlRecord::new()],
            ..Default::default()
        }
        .has_data()
    );
    assert!(
        ReportData {
            sql_metas: vec![SqlMetaItem::default()],
            ..Default::default()
        }
        .has_data()
    );
    assert!(
        ReportData {
            plan_metas: vec![tipb::PlanMeta::new()],
            ..Default::default()
        }
        .has_data()
    );
}

#[test]
fn remote_reporter_cpu_eviction_and_network_bytes_compensation() {
    let _g = TopSqlGlobalsGuard::lock();
    topsql_state::TopSQLMaxStatementCount.store(2, Ordering::Relaxed);
    topsql_state::TopSQLMaxCollect.store(100, Ordering::Relaxed);

    let reporter = new_remote_top_sql_reporter(mock_decode_plan(), mock_compress_plan());
    let sink = MockDataSink::new();
    reporter.register(sink.clone()).expect("register mock sink");

    // Second 10: 4 SQLs by CPU -> Top-2 are sql3 (30ms), sql4 (40ms); sql1 (10ms) & sql2 (20ms)
    // are evicted into `others` (30ms).
    reporter.process_cpu_time_data(
        10,
        vec![
            SqlCpuTimeRecord {
                sql_digest: b"sql1".to_vec(),
                plan_digest: b"p1".to_vec(),
                cpu_time_ms: 10,
            },
            SqlCpuTimeRecord {
                sql_digest: b"sql2".to_vec(),
                plan_digest: b"p2".to_vec(),
                cpu_time_ms: 20,
            },
            SqlCpuTimeRecord {
                sql_digest: b"sql3".to_vec(),
                plan_digest: b"p3".to_vec(),
                cpu_time_ms: 30,
            },
            SqlCpuTimeRecord {
                sql_digest: b"sql4".to_vec(),
                plan_digest: b"p4".to_vec(),
                cpu_time_ms: 40,
            },
        ],
    );

    // Same second 10 stmtstats split across two snapshots (tests same-second merge!).
    // sql1 has massive network bytes (5000) -> rescued by network-byte compensation (> kth=1000).
    // sql2 has tiny network bytes (10) -> stays evicted and merges into `others`.
    let mut s_map_a = StatementStatsMap::new();
    s_map_a.insert(
        SQLPlanDigest {
            sql_digest: BinaryDigest::from("sql1"),
            plan_digest: BinaryDigest::from("p1"),
        },
        StatementStatsItem {
            exec_count: 1,
            network_in_bytes: 2000,
            network_out_bytes: 1000,
            ..Default::default()
        },
    );
    s_map_a.insert(
        SQLPlanDigest {
            sql_digest: BinaryDigest::from("sql2"),
            plan_digest: BinaryDigest::from("p2"),
        },
        StatementStatsItem {
            exec_count: 2,
            network_in_bytes: 5,
            network_out_bytes: 5,
            ..Default::default()
        },
    );
    let mut s_map_b = StatementStatsMap::new();
    s_map_b.insert(
        SQLPlanDigest {
            sql_digest: BinaryDigest::from("sql1"),
            plan_digest: BinaryDigest::from("p1"),
        },
        StatementStatsItem {
            exec_count: 1,
            network_in_bytes: 1000,
            network_out_bytes: 1000,
            ..Default::default()
        },
    );
    s_map_b.insert(
        SQLPlanDigest {
            sql_digest: BinaryDigest::from("sql3"),
            plan_digest: BinaryDigest::from("p3"),
        },
        StatementStatsItem {
            exec_count: 3,
            network_in_bytes: 500,
            network_out_bytes: 500,
            ..Default::default()
        },
    );
    s_map_b.insert(
        SQLPlanDigest {
            sql_digest: BinaryDigest::from("sql4"),
            plan_digest: BinaryDigest::from("p4"),
        },
        StatementStatsItem {
            exec_count: 4,
            network_in_bytes: 100,
            network_out_bytes: 100,
            ..Default::default()
        },
    );

    reporter.push_stmt_stats_for_test(10, s_map_a);
    reporter.push_stmt_stats_for_test(10, s_map_b);
    reporter.process_stmt_stats_data();
    reporter.report_now_for_test();

    let batches = sink.take_all();
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert!(batch.has_data());

    // sql1 rescued with merged exec_count=2, net_in=3000, net_out=2000 (cpu_time_ms=0 because CPU was evicted).
    let rec_sql1 = batch
        .data_records
        .iter()
        .find(|r| r.get_sql_digest() == b"sql1")
        .expect("sql1 rescued by network bytes");
    assert_eq!(rec_sql1.get_items()[0].get_stmt_exec_count(), 2);
    assert_eq!(rec_sql1.get_items()[0].get_stmt_network_in_bytes(), 3000);
    assert_eq!(rec_sql1.get_items()[0].get_stmt_network_out_bytes(), 2000);

    // sql2 stays evicted -> not present individually, counted in `others`.
    assert!(
        batch
            .data_records
            .iter()
            .all(|r| r.get_sql_digest() != b"sql2")
    );
    let others = batch.data_records.last().expect("others record at end");
    assert!(others.get_sql_digest().is_empty());
    assert_eq!(others.get_items()[0].get_cpu_time_ms(), 30);
    assert_eq!(others.get_items()[0].get_stmt_exec_count(), 2);
    assert_eq!(others.get_items()[0].get_stmt_network_in_bytes(), 5);

    // Verify Uint64Slice helpers & find_kth_network_bytes edge cases directly.
    let mut vals = vec![10u64, 50, 30];
    let mut u = Uint64Slice(&mut vals);
    assert_eq!(u.len(), 3);
    assert!(u.less(1, 0));
    u.swap(0, 1);
    assert_eq!(vals[0], 50);

    let mut scratch = Vec::new();
    let mut small_map = StatementStatsMap::new();
    small_map.insert(
        SQLPlanDigest {
            sql_digest: BinaryDigest::from("a"),
            plan_digest: BinaryDigest::from("pa"),
        },
        StatementStatsItem {
            network_in_bytes: 10,
            network_out_bytes: 5,
            ..Default::default()
        },
    );
    assert_eq!(find_kth_network_bytes(&small_map, 0, &mut scratch), 0);
    assert_eq!(find_kth_network_bytes(&small_map, 1, &mut scratch), 0);
}

struct MockUpdater;
impl ProcessCpuTimeUpdater for MockUpdater {
    fn update_process_cpu_time(&self, _conn_id: u64, _sql_id: u64, _cpu_time: Duration) {}
}

struct MockCpuController {
    started: AtomicBool,
    stopped: AtomicBool,
    updater_bound: AtomicBool,
}

impl MockCpuController {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            updater_bound: AtomicBool::new(false),
        })
    }
}

impl CpuCollectorController for MockCpuController {
    fn start(&self) {
        self.started.store(true, Ordering::SeqCst);
    }

    fn start_on(&self, _handle: &tokio::runtime::Handle) {
        self.started.store(true, Ordering::SeqCst);
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
    }

    fn set_process_cpu_updater(&self, updater: Option<Arc<dyn ProcessCpuTimeUpdater>>) {
        self.updater_bound
            .store(updater.is_some(), Ordering::SeqCst);
    }
}

#[test]
fn remote_reporter_channel_full_metrics_and_updater_forwarding() {
    let _g = TopSqlGlobalsGuard::lock();
    init_reporter_metrics();

    let reporter = new_remote_top_sql_reporter(mock_decode_plan(), mock_compress_plan());

    // Bind updater before attaching controller; set_cpu_collector must forward it.
    reporter.bind_process_cpu_time_updater(Some(Arc::new(MockUpdater)));
    let controller = MockCpuController::new();
    reporter.set_cpu_collector(controller.clone());
    assert!(controller.updater_bound.load(Ordering::SeqCst));
    reporter.bind_process_cpu_time_updater(None);
    assert!(!controller.updater_bound.load(Ordering::SeqCst));

    // Calling start() outside a Tokio runtime logs a warning without panicking.
    reporter.start();

    // Fill collect_cpu_time_ch (cap = COLLECT_CHAN_BUFFER_SIZE) and trigger 1 drop.
    let before_cpu_full = reporter_metrics().ignore_collect_channel_full_counter.get();
    for _ in 0..=COLLECT_CHAN_BUFFER_SIZE {
        reporter.collect(vec![SqlCpuTimeRecord {
            sql_digest: b"s".to_vec(),
            plan_digest: b"p".to_vec(),
            cpu_time_ms: 1,
        }]);
    }
    assert_eq!(
        reporter_metrics().ignore_collect_channel_full_counter.get(),
        before_cpu_full + 1
    );

    // Fill collect_stmt_stats_ch (cap = COLLECT_CHAN_BUFFER_SIZE) and trigger 1 drop.
    let before_stmt_full = reporter_metrics()
        .ignore_collect_stmt_channel_full_counter
        .get();
    for _ in 0..=COLLECT_CHAN_BUFFER_SIZE {
        let mut m = StatementStatsMap::new();
        m.insert(
            SQLPlanDigest {
                sql_digest: BinaryDigest::from("s"),
                plan_digest: BinaryDigest::from("p"),
            },
            StatementStatsItem {
                exec_count: 1,
                ..Default::default()
            },
        );
        reporter.collect_stmt_stats_map(m);
    }
    assert_eq!(
        reporter_metrics()
            .ignore_collect_stmt_channel_full_counter
            .get(),
        before_stmt_full + 1
    );

    // Fill report_collected_data_ch (cap = 1) and trigger 1 drop.
    let before_report_full = reporter_metrics().ignore_report_channel_full_counter.get();
    reporter.take_data_and_send_to_report_chan();
    reporter.take_data_and_send_to_report_chan();
    assert_eq!(
        reporter_metrics().ignore_report_channel_full_counter.get(),
        before_report_full + 1
    );

    reporter.close();
    assert!(controller.stopped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn remote_reporter_async_workers_and_closing() {
    let _g = TopSqlGlobalsGuard::lock();
    topsql_state::TopSQLMaxStatementCount.store(10, Ordering::Relaxed);
    topsql_state::TopSQLMaxCollect.store(100, Ordering::Relaxed);
    topsql_state::TopSQLReportIntervalSeconds.store(1, Ordering::Relaxed);

    let reporter = new_remote_top_sql_reporter(mock_decode_plan(), mock_compress_plan());
    reporter.set_report_timeout_for_test(Some(Duration::from_secs(2)));
    let controller = MockCpuController::new();
    reporter.set_cpu_collector(controller.clone());
    let sink = MockDataSink::new();
    reporter.register(sink.clone()).expect("register sink");

    reporter.start_on(&tokio::runtime::Handle::current());
    assert!(controller.started.load(Ordering::SeqCst));
    reporter.register_sql(b"sql_async", b"select ?", false);
    reporter.register_plan(b"plan_async", "Point_Get", false);
    reporter.collect(vec![SqlCpuTimeRecord {
        sql_digest: b"sql_async".to_vec(),
        plan_digest: b"plan_async".to_vec(),
        cpu_time_ms: 42,
    }]);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        if !sink.data.lock().is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "reporter failed to deliver batch to sink"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    reporter.close_async().await;
    assert!(controller.stopped.load(Ordering::SeqCst));
    assert!(
        sink.closed.load(Ordering::SeqCst),
        "close_async must notify registered sinks via on_reporter_closing"
    );

    let batches = sink.take_all();
    assert!(!batches.is_empty());
    let has_sql = batches.iter().any(|b| {
        b.data_records
            .iter()
            .any(|r| r.get_sql_digest() == b"sql_async")
            && b.sql_metas.iter().any(|m| m.normalized_sql == b"select ?")
            && b.plan_metas
                .iter()
                .any(|m| m.get_normalized_plan() == "[decoded] Point_Get")
    });
    assert!(
        has_sql,
        "expected async batch with record, sql meta, plan meta"
    );
}

#[test]
fn normalized_sql_map_concurrent_promotion_and_take_no_duplicates() {
    let _g = TopSqlGlobalsGuard::lock();
    topsql_state::TopSQLMaxCollect.store(5000, Ordering::Relaxed);

    let num_keys = 512usize;
    let keys: Vec<[u8; 32]> = (0..num_keys)
        .map(|i| {
            let mut k = [0u8; 32];
            k[..8].copy_from_slice(&(i as u64).to_le_bytes());
            k[8..16]
                .copy_from_slice(&((i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)).to_le_bytes());
            k
        })
        .collect();
    let hit_shards: std::collections::HashSet<usize> = keys
        .iter()
        .map(|k| super::datamodel::meta_shard_index(k))
        .collect();
    assert_eq!(
        hit_shards.len(),
        super::datamodel::META_MAP_SHARDS,
        "test keys must cover all 64 shards"
    );

    // Phase 1: concurrent registers without take -> exact count across all 64 shards.
    let sql_map = Arc::new(new_normalized_sql_map());
    let threads = 8usize;
    std::thread::scope(|s| {
        for _ in 0..threads {
            let map = Arc::clone(&sql_map);
            let keys_ref = &keys;
            s.spawn(move || {
                for round in 0..10 {
                    for (i, key) in keys_ref.iter().enumerate() {
                        let sql = format!("select {i} /* round {round} */");
                        map.register(key, sql.as_bytes(), i % 2 == 0);
                    }
                }
            });
        }
    });

    assert_eq!(sql_map.len(), num_keys as i64);
    let taken = sql_map.take();
    assert_eq!(sql_map.len(), 0);
    assert_eq!(taken.len(), num_keys as i64);
    let protos = taken.to_proto();
    assert_eq!(protos.len(), num_keys);
    let unique: std::collections::HashSet<Vec<u8>> =
        protos.iter().map(|p| p.sql_digest.clone()).collect();
    assert_eq!(unique.len(), num_keys);

    // Phase 2: truly concurrent register() + take() across threads; every taken snapshot
    // (after writers drain) must produce valid, duplicate-free protobuf entries.
    let done = Arc::new(AtomicBool::new(false));
    let taken_snapshots = Arc::new(Mutex::new(Vec::<NormalizedSqlMap>::new()));
    std::thread::scope(|outer| {
        let map_taker = Arc::clone(&sql_map);
        let done_taker = Arc::clone(&done);
        let snaps_taker = Arc::clone(&taken_snapshots);
        outer.spawn(move || {
            while !done_taker.load(Ordering::Acquire) {
                snaps_taker.lock().push(map_taker.take());
                std::thread::yield_now();
            }
            snaps_taker.lock().push(map_taker.take());
        });

        std::thread::scope(|writers| {
            for tid in 0..threads {
                let map = Arc::clone(&sql_map);
                let keys_ref = &keys;
                writers.spawn(move || {
                    for round in 0..8 {
                        for (i, key) in keys_ref.iter().enumerate() {
                            let sql = format!("select {i} /* t={tid} r={round} */");
                            map.register(key, sql.as_bytes(), i % 2 == 0);
                        }
                    }
                });
            }
        });
        done.store(true, Ordering::Release);
    });

    let mut total_proto_entries = 0usize;
    for snap in taken_snapshots.lock().drain(..) {
        let protos = snap.to_proto();
        let unique: std::collections::HashSet<Vec<u8>> =
            protos.iter().map(|p| p.sql_digest.clone()).collect();
        assert_eq!(
            unique.len(),
            protos.len(),
            "snapshot must have no duplicates"
        );
        assert_eq!(snap.len() as usize, protos.len());
        total_proto_entries += protos.len();
    }
    assert!(total_proto_entries > 0);
}

#[test]
fn record_cpu_time_wrapping_add_matches_go() {
    let mut r = new_record(b"s", b"p");
    r.append_cpu_time(1, u32::MAX);
    r.append_cpu_time(1, 2);
    assert_eq!(r.ts_items.0[0].cpu_time_ms, 1);

    let mut r2 = new_record(b"s", b"p");
    r2.append_cpu_time(1, u32::MAX);
    r.merge(&mut r2);
    assert_eq!(r.ts_items.0[0].cpu_time_ms, 0);
}

#[tokio::test]
async fn remote_reporter_recovers_from_sink_panic_and_continues_reporting() {
    use std::sync::atomic::AtomicUsize;

    let _g = TopSqlGlobalsGuard::lock();
    topsql_state::TopSQLReportIntervalSeconds.store(1, Ordering::Relaxed);

    struct PanicOnceSink {
        calls: AtomicUsize,
        delivered: Mutex<Vec<Arc<ReportData>>>,
    }
    impl DataSink for PanicOnceSink {
        fn try_send(&self, data: Arc<ReportData>, _deadline: Instant) -> Result<(), String> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("injected report_worker sink panic");
            }
            self.delivered.lock().push(data);
            Ok(())
        }
        fn on_reporter_closing(&self) {}
    }

    let reporter = new_remote_top_sql_reporter(mock_decode_plan(), mock_compress_plan());
    let sink = Arc::new(PanicOnceSink {
        calls: AtomicUsize::new(0),
        delivered: Mutex::new(Vec::new()),
    });
    reporter.register(Arc::clone(&sink) as _).unwrap();
    let panics_before = tidb_metrics::panic_total("top-sql");
    reporter.start();

    // First batch triggers the sink panic inside `do_report`; its inner `util.Recover`
    // (`funcInfo="doReport"`) catches it, logs ERROR, bumps `tidb_server_panic_total`, and
    // drops the failing batch while `report_worker` continues running.
    reporter.collect(vec![SqlCpuTimeRecord {
        sql_digest: b"panic-sql".to_vec(),
        plan_digest: b"panic-plan".to_vec(),
        cpu_time_ms: 10,
    }]);
    let deadline = Instant::now() + Duration::from_secs(4);
    while tidb_metrics::panic_total("top-sql") <= panics_before && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        tidb_metrics::panic_total("top-sql") > panics_before,
        "do_report panic must increment tidb_server_panic_total{{type=\"top-sql\"}}"
    );
    assert!(
        !reporter.is_report_worker_finished_for_test(),
        "report_worker must remain alive after an inner do_report panic"
    );

    // Second batch must still be delivered by the same report_worker!
    reporter.collect(vec![SqlCpuTimeRecord {
        sql_digest: b"recovered-sql".to_vec(),
        plan_digest: b"recovered-plan".to_vec(),
        cpu_time_ms: 25,
    }]);
    let deadline = Instant::now() + Duration::from_secs(4);
    while sink.delivered.lock().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let delivered = sink.delivered.lock().clone();
    assert_eq!(delivered.len(), 1);
    assert_eq!(
        delivered[0].data_records[0].get_sql_digest(),
        b"recovered-sql"
    );

    reporter.close_async().await;
}

#[tokio::test]
async fn remote_reporter_worker_level_panic_counts_and_exits_like_go() {
    let _g = TopSqlGlobalsGuard::lock();
    topsql_state::TopSQLReportIntervalSeconds.store(1, Ordering::Relaxed);

    // Inject a panic in `decode_plan`, which executes inside `report_worker` BEFORE `do_report`
    // (matching Go `reporter.go:325`). Worker-level `util.Recover("top-sql", "reportWorker", ...)`
    // must log ERROR, increment `tidb_server_panic_total{type="top-sql"}`, and exit without restart.
    let panicking_decode: PlanBinaryDecodeFunc =
        Arc::new(|_| panic!("injected report_worker decode_plan panic"));
    let reporter = new_remote_top_sql_reporter(panicking_decode, mock_compress_plan());
    let sink = MockDataSink::new();
    reporter.register(Arc::clone(&sink) as _).unwrap();
    let panics_before = tidb_metrics::panic_total("top-sql");
    reporter.start();

    reporter.register_plan(b"panic-plan", "encoded-plan", false);
    reporter.collect(vec![SqlCpuTimeRecord {
        sql_digest: b"worker-panic-sql".to_vec(),
        plan_digest: b"panic-plan".to_vec(),
        cpu_time_ms: 15,
    }]);

    let deadline = Instant::now() + Duration::from_secs(4);
    while !reporter.is_report_worker_finished_for_test() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        reporter.is_report_worker_finished_for_test(),
        "report_worker must exit after a worker-level panic (matching Go util.Recover)"
    );
    assert_eq!(
        tidb_metrics::panic_total("top-sql"),
        panics_before + 1,
        "worker-level panic must increment tidb_server_panic_total{{type=\"top-sql\"}} once"
    );
    assert!(
        sink.take_all().is_empty(),
        "failing batch must not be delivered after worker-level panic"
    );

    reporter.close_async().await;
}
