use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use parking_lot::Mutex;
use tidb_sessionctx::topsql_state;

use super::datamodel::*;
use super::datasink::*;
use super::metrics::{init as init_reporter_metrics, reporter_metrics};
use crate::topsql::collector::SqlCpuTimeRecord;
use crate::topsql::stmtstats::{KvStatementStatsItem, StatementStatsItem};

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
    sql_map.register(b"SQL-1", "select 1".to_owned(), true);
    // Duplicate digest does not double-count length.
    sql_map.register(b"SQL-1", "select 1".to_owned(), true);
    assert_eq!(sql_map.len(), 1);
    sql_map.register(b"SQL-2", "select 2".to_owned(), false);
    sql_map.register(b"SQL-3", "select 3".to_owned(), true);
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
    assert!(sql_protos.iter().all(|m| m.get_keyspace_name().is_empty()));

    let before_plan_ignored = reporter_metrics().ignore_exceed_plan_counter.get();
    let plan_map = new_normalized_plan_map();
    plan_map.register(b"PLAN-1", "small".to_owned(), false);
    plan_map.register(b"PLAN-2", "large-plan".to_owned(), true);
    plan_map.register(b"PLAN-3", "dropped".to_owned(), false);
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
            sql_metas: vec![tipb::SqlMeta::new()],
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
