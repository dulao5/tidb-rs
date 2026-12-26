//! go-file: pkg/util/topsql/topsql.go
//!
//! Top SQL facade, global reporter lifecycle, SQL/Plan metadata registration,
//! and task-tag attachment (`D14.3` Slice T-4b; legacy `SingleTargetDataSink`
//! is wired in Slice T-4c).

pub mod collector;
pub mod reporter;
pub mod stmtstats;

use std::sync::{Arc, LazyLock, Weak};
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use tidb_execdetails::ppcpuusage::SQLCPUUsages;
use tidb_parser::Digest;
use tidb_runtime::topsql_cpu::{self, SmallDigest, StmtCpuSink, TopSqlTagGuard};
use tokio::runtime::Handle;

use crate::plancodec::codec;
use collector::ProcessCpuTimeUpdater;
use reporter::{
    DataSinkRegisterer, RemoteTopSqlReporter, SingleTargetDataSink, TopSqlPubSubService,
    TopSqlReporter, new_remote_top_sql_reporter, new_single_target_data_sink,
    new_top_sql_pub_sub_service,
};

/// Maximum byte length for registered normalized SQL text (Go `MaxSQLTextSize = 4 * 1024`).
pub const MAX_SQL_TEXT_SIZE: usize = 4 * 1024;

/// Maximum byte length for binary normalized plan before snappy+base64 compression
/// (Go `MaxBinaryPlanSize = 2 * 1024`).
pub const MAX_BINARY_PLAN_SIZE: usize = 2 * 1024;

struct GlobalTopSql {
    default_reporter: Arc<RemoteTopSqlReporter>,
    active_reporter: RwLock<Arc<dyn TopSqlReporter>>,
    single_target_data_sink: Arc<SingleTargetDataSink>,
}

static GLOBAL_TOP_SQL: LazyLock<GlobalTopSql> = LazyLock::new(init_global_top_sql);

/// Package init equivalent: initializes the global [`RemoteTopSqlReporter`] (wired to
/// `plancodec::decode_normalized_plan` and `plancodec::compress`) and [`SingleTargetDataSink`].
// go: init L2 (Rust uses LazyLock instead of Go package init)
fn init_global_top_sql() -> GlobalTopSql {
    let decode_plan = Arc::new(|encoded: &str| {
        codec::decode_normalized_plan(encoded)
            .map_err(|e| e.to_string())
            .and_then(|bytes| String::from_utf8(bytes).map_err(|e| e.to_string()))
    });
    let compress_plan = Arc::new(codec::compress);
    let remote_reporter = new_remote_top_sql_reporter(decode_plan, compress_plan);
    let single_target_data_sink =
        new_single_target_data_sink(Arc::clone(&remote_reporter) as Arc<dyn DataSinkRegisterer>);
    let active: Arc<dyn TopSqlReporter> = Arc::clone(&remote_reporter) as _;
    GlobalTopSql {
        default_reporter: remote_reporter,
        active_reporter: RwLock::new(active),
        single_target_data_sink,
    }
}

// glue: returns the currently active global TopSqlReporter
fn active_reporter() -> Arc<dyn TopSqlReporter> {
    Arc::clone(&GLOBAL_TOP_SQL.active_reporter.read())
}

/// SetupTopSQL sets up the Top SQL reporter, legacy single-target sink, and stmtstats aggregator
/// on the current Tokio runtime (`Handle::try_current`). Production callers should prefer
/// [`setup_top_sql_on`] with `ControlRuntime`.
// go: SetupTopSQL L2 (delegates to ControlRuntime-capable setup_top_sql_on when a Tokio runtime is active)
pub fn setup_top_sql(updater: Option<Arc<dyn ProcessCpuTimeUpdater>>) {
    let reporter = active_reporter();
    reporter.bind_process_cpu_time_updater(updater);
    reporter.start();
    GLOBAL_TOP_SQL.single_target_data_sink.start();

    let stmt_collector: Arc<dyn stmtstats::Collector> = reporter;
    stmtstats::register_collector(stmt_collector);
    stmtstats::setup_aggregator();
}

/// Sets up all Top SQL background tasks (`RemoteTopSqlReporter`, `SqlCpuCollector`,
/// `SingleTargetDataSink`, and `stmtstats::Aggregator`) on an explicit Tokio runtime handle
/// (`ControlRuntime`).
// glue: ControlRuntime entrypoint for SetupTopSQL
pub fn setup_top_sql_on(handle: &Handle, updater: Option<Arc<dyn ProcessCpuTimeUpdater>>) {
    let reporter = active_reporter();
    reporter.bind_process_cpu_time_updater(updater);
    reporter.start_on(handle);
    GLOBAL_TOP_SQL.single_target_data_sink.start_on(handle);

    let stmt_collector: Arc<dyn stmtstats::Collector> = reporter;
    stmtstats::register_collector(stmt_collector);
    stmtstats::setup_aggregator_on(handle);
}

/// SetupTopSQLForTest replaces the global [`TopSqlReporter`] for tests and returns the
/// previous reporter so callers can restore it.
// go: SetupTopSQLForTest L1
pub fn setup_top_sql_for_test(r: Arc<dyn TopSqlReporter>) -> Arc<dyn TopSqlReporter> {
    let mut guard = GLOBAL_TOP_SQL.active_reporter.write();
    std::mem::replace(&mut *guard, r)
}

/// Returns the global [`DataSinkRegisterer`] backing the default [`RemoteTopSqlReporter`].
// glue: global DataSinkRegisterer accessor for status-port gRPC wiring
pub fn global_data_sink_registerer() -> Arc<dyn DataSinkRegisterer> {
    Arc::clone(&GLOBAL_TOP_SQL.default_reporter) as Arc<dyn DataSinkRegisterer>
}

/// RegisterPubSubServer creates a [`TopSqlPubSubService`] bound to the global
/// [`DataSinkRegisterer`] for status-port `/tipb.TopSQLPubSub/Subscribe` dispatch.
// go: RegisterPubSubServer L2 (returns TopSqlPubSubService for tidb-server-bin hyper HTTP/2 dispatch instead of registering on grpc.Server)
pub fn register_pub_sub_server() -> TopSqlPubSubService {
    new_top_sql_pub_sub_service(global_data_sink_registerer())
}

/// Close stops the single-target data sink, global Top SQL reporter, and stmtstats aggregator.
// go: Close L1
pub fn close() {
    GLOBAL_TOP_SQL.single_target_data_sink.close();
    active_reporter().close();
    stmtstats::close_aggregator();
}

/// Async counterpart to [`close`] awaiting full background worker shutdown.
// glue: async shutdown helper for server teardown
pub async fn close_async() {
    GLOBAL_TOP_SQL.single_target_data_sink.close_async().await;
    GLOBAL_TOP_SQL.default_reporter.close_async().await;
    stmtstats::close_aggregator_async().await;
}

/// RegisterSQL registers normalized SQL metadata into Top SQL.
// go: RegisterSQL L1
pub fn register_sql(normalized_sql: &str, sql_digest: Option<&Digest>, is_internal: bool) {
    if let Some(digest) = sql_digest {
        link_sql_text_with_digest(digest.bytes(), normalized_sql, is_internal);
    }
}

/// RegisterPlan registers binary normalized plan metadata into Top SQL.
// go: RegisterPlan L1
pub fn register_plan(normalized_plan: &str, plan_digest: Option<&Digest>) {
    if let Some(digest) = plan_digest {
        link_plan_text_with_digest(digest.bytes(), normalized_plan);
    }
}

/// AttachAndRegisterSQLInfo attaches `sql_digest` to the current task's `TopSqlTaskTag`
/// and registers `(sql_digest, normalized_sql, is_internal)` metadata.
// go: AttachAndRegisterSQLInfo L2 (N9 D3 exception #116: task-local TopSqlTaskTag instead of Go pprof.SetGoroutineLabels)
pub fn attach_and_register_sql_info(
    normalized_sql: &str,
    sql_digest: Option<&Digest>,
    is_internal: bool,
) -> TopSqlTagGuard {
    let Some(digest) = sql_digest else {
        return topsql_cpu::attach_sql_digest(SmallDigest::EMPTY);
    };
    if digest.string().is_empty() {
        return topsql_cpu::attach_sql_digest(SmallDigest::EMPTY);
    }
    let guard = topsql_cpu::attach_sql_digest(SmallDigest::from_slice(digest.bytes()));
    link_sql_text_with_digest(digest.bytes(), normalized_sql, is_internal);
    guard
}

/// AttachSQLAndPlanInfo attaches `(sql_digest, plan_digest)` to the current task's
/// `TopSqlTaskTag`.
// go: AttachSQLAndPlanInfo L2 (N9 D3 exception #116: task-local TopSqlTaskTag instead of Go pprof.SetGoroutineLabels)
pub fn attach_sql_and_plan_info(
    sql_digest: Option<&Digest>,
    plan_digest: Option<&Digest>,
) -> TopSqlTagGuard {
    let Some(sql) = sql_digest else {
        return topsql_cpu::attach_sql_digest(SmallDigest::EMPTY);
    };
    if sql.string().is_empty() {
        return topsql_cpu::attach_sql_digest(SmallDigest::EMPTY);
    }
    let plan_small = plan_digest.map_or(SmallDigest::EMPTY, |p| SmallDigest::from_slice(p.bytes()));
    topsql_cpu::attach_sql_and_plan_digest(SmallDigest::from_slice(sql.bytes()), plan_small)
}

/// Weak-reference adapter connecting `tidb-runtime`'s [`StmtCpuSink`] callback to a session's
/// [`SQLCPUUsages`] without ever extending the session's lifetime (spec §3.1).
// glue: shared Weak<SQLCPUUsages> StmtCpuSink adapter for server & executor wiring
pub struct WeakSqlCpuSink {
    usages: Weak<SQLCPUUsages>,
}

impl WeakSqlCpuSink {
    // glue: constructor downgrading Arc<SQLCPUUsages>
    pub fn new(usages: &Arc<SQLCPUUsages>) -> Self {
        Self {
            usages: Arc::downgrade(usages),
        }
    }
}

impl StmtCpuSink for WeakSqlCpuSink {
    // glue: forward TiDB CPU slice into SQLCPUUsages if session is still alive
    fn merge_tidb_cpu_time(&self, sql_id: u64, d: Duration) {
        if let Some(usages) = self.usages.upgrade() {
            usages.merge_tidb_cpu_time(sql_id, d);
        }
    }
}

/// Snapshots the per-statement Top SQL sampling decision from `tidb_top_sql_sample_rate`
/// (`N9` / `#116` & `#122`, spec §4.2).
///
/// Returns `(sampled_for_topsql, sample_weight, account_stmt_cpu)`:
/// - `rate <= 0.0`: `(false, 0.0, false)`
/// - `rate >= 100.0`: `(true, 1.0, true)`
/// - `0.0 < rate < 100.0`: independent random draw `fastrand::f64() * 100.0 < rate`,
///   `weight = 100.0 / rate` when sampled (`0.0` otherwise), and `account_stmt_cpu = true`
///   (owner decision `#122`: statement-level `Tidb_cpu_time` is always accounted when
///   `top_sql_enabled() && sample_rate > 0`).
// glue: shared N9/D14.3 sampling snapshot helper
pub fn sample_top_sql_decision() -> (bool, f64, bool) {
    let rate = tidb_sessionctx::topsql_state::top_sql_sample_rate();
    if rate <= 0.0 {
        (false, 0.0, false)
    } else if rate >= 100.0 {
        (true, 1.0, true)
    } else {
        let sampled = fastrand::f64() * 100.0 < rate;
        let weight = if sampled { 100.0 / rate } else { 0.0 };
        (sampled, weight, true)
    }
}

/// AttachAndRegisterProcessInfo attaches process/statement identity (`conn_id`, `sql_id`,
/// weak `StmtCpuSink`, and snapshotted sampling decision) to the current task's `TopSqlTaskTag`.
// go: AttachAndRegisterProcessInfo L2 (N9 D3 exception #116: task-local TopSqlTaskTag instead of Go pprof.SetGoroutineLabels)
pub fn attach_and_register_process_info(
    conn_id: u64,
    sql_id: u64,
    stmt_cpu_sink: Option<Arc<dyn StmtCpuSink>>,
    sampled_for_topsql: bool,
    sample_weight: f64,
    account_stmt_cpu: bool,
) -> TopSqlTagGuard {
    topsql_cpu::attach_process_info(
        conn_id,
        sql_id,
        stmt_cpu_sink,
        sampled_for_topsql,
        sample_weight,
        account_stmt_cpu,
    )
}

/// MockHighCPULoad burns CPU for `12ms * load` when `sql` matches `sql_prefixes` (excluding
/// `mysql` system table queries other than `global_variables`). Diagnostic/test helper only.
// go: MockHighCPULoad L1
pub fn mock_high_cpu_load(sql: &str, sql_prefixes: &[&str], load: i64) -> bool {
    let lower_sql = sql.to_lowercase();
    if lower_sql.contains("mysql") && !lower_sql.contains("global_variables") {
        return false;
    }
    let matched = sql_prefixes
        .iter()
        .any(|prefix| lower_sql.starts_with(prefix));
    if !matched {
        return false;
    }
    let target =
        Duration::from_millis(12).saturating_mul(u32::try_from(load.max(0)).unwrap_or(u32::MAX));
    let start = Instant::now();
    loop {
        if start.elapsed() > target {
            break;
        }
        for i in 0..1_000_000u32 {
            std::hint::black_box(i);
        }
    }
    true
}

/// Slices `normalized_sql` to at most `MAX_SQL_TEXT_SIZE` (4096) raw bytes matching Go
/// `normalizedSQL[:MaxSQLTextSize]` (`pkg/util/topsql/topsql.go:187`) byte-for-byte.
// go: linkSQLTextWithDigest L1
pub(crate) fn link_sql_text_with_digest(
    sql_digest: &[u8],
    normalized_sql: &str,
    is_internal: bool,
) {
    let raw = normalized_sql.as_bytes();
    let truncated = if raw.len() > MAX_SQL_TEXT_SIZE {
        &raw[..MAX_SQL_TEXT_SIZE]
    } else {
        raw
    };
    active_reporter().register_sql(sql_digest, truncated, is_internal);
}

/// Registers `normalized_binary_plan` with `is_large = len > MAX_BINARY_PLAN_SIZE`.
// go: linkPlanTextWithDigest L1
pub(crate) fn link_plan_text_with_digest(plan_digest: &[u8], normalized_binary_plan: &str) {
    let is_large = normalized_binary_plan.len() > MAX_BINARY_PLAN_SIZE;
    active_reporter().register_plan(plan_digest, normalized_binary_plan, is_large);
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use tidb_parser::new_digest;

    use super::*;
    use crate::topsql::collector::{Collector as CpuCollector, SqlCpuTimeRecord};
    use crate::topsql::reporter::SqlMetaItem;
    use crate::topsql::stmtstats::{Collector as StmtCollector, StatementStatsMap};

    static GLOBAL_TEST_LOCK: Mutex<()> = Mutex::new(());

    type RecordedSql = (Vec<u8>, Vec<u8>, bool);

    #[derive(Default)]
    struct RecordingReporter {
        sqls: Mutex<Vec<RecordedSql>>,
        plans: Mutex<Vec<(Vec<u8>, String, bool)>>,
    }

    impl CpuCollector for RecordingReporter {
        fn collect(&self, _stats: Vec<SqlCpuTimeRecord>) {}
    }

    impl StmtCollector for RecordingReporter {
        fn collect_stmt_stats_map(&self, _data: StatementStatsMap) {}
    }

    impl TopSqlReporter for RecordingReporter {
        fn start(&self) {}

        fn register_sql(&self, sql_digest: &[u8], normalized_sql: &[u8], is_internal: bool) {
            self.sqls.lock().unwrap().push((
                sql_digest.to_vec(),
                normalized_sql.to_vec(),
                is_internal,
            ));
        }

        fn register_plan(&self, plan_digest: &[u8], normalized_plan: &str, is_large: bool) {
            self.plans.lock().unwrap().push((
                plan_digest.to_vec(),
                normalized_plan.to_owned(),
                is_large,
            ));
        }

        fn bind_process_cpu_time_updater(&self, _updater: Option<Arc<dyn ProcessCpuTimeUpdater>>) {}

        fn close(&self) {}
    }

    #[test]
    fn link_sql_text_truncates_exact_4096_bytes_matching_go() {
        let _lock = GLOBAL_TEST_LOCK.lock().unwrap();
        let mock = Arc::new(RecordingReporter::default());
        let prev = setup_top_sql_for_test(Arc::clone(&mock) as _);

        // ASCII > 4096 bytes truncates to exact 4096 bytes.
        let ascii_sql = "a".repeat(MAX_SQL_TEXT_SIZE + 123);
        let d1 = new_digest(b"digest-ascii".to_vec());
        register_sql(&ascii_sql, Some(&d1), false);

        // Multi-byte UTF-8 straddling byte 4096: 4094 ASCII bytes + 3-byte '中' (E4 B8 AD) = 4097 bytes.
        // Matches Go `normalizedSQL[:4096]` byte-for-byte (4094 * b'x' + [0xe4, 0xb8]).
        let mut utf8_sql = "x".repeat(MAX_SQL_TEXT_SIZE - 2);
        utf8_sql.push('中');
        assert_eq!(utf8_sql.len(), MAX_SQL_TEXT_SIZE + 1);
        let d2 = new_digest(b"digest-utf8".to_vec());
        register_sql(&utf8_sql, Some(&d2), true);

        // Plan size boundary: <= 2048 is_large=false, > 2048 is_large=true.
        let small_plan = "p".repeat(MAX_BINARY_PLAN_SIZE);
        let large_plan = "p".repeat(MAX_BINARY_PLAN_SIZE + 1);
        let dp1 = new_digest(b"plan-small".to_vec());
        let dp2 = new_digest(b"plan-large".to_vec());
        register_plan(&small_plan, Some(&dp1));
        register_plan(&large_plan, Some(&dp2));

        // None digest is a no-op.
        register_sql("ignored", None, false);
        register_plan("ignored", None);

        setup_top_sql_for_test(prev);

        let sqls = mock.sqls.lock().unwrap();
        assert_eq!(sqls.len(), 2);
        assert_eq!(sqls[0].1.len(), MAX_SQL_TEXT_SIZE);
        assert!(!sqls[0].2);
        assert_eq!(sqls[1].1.len(), MAX_SQL_TEXT_SIZE);
        assert_eq!(&sqls[1].1[MAX_SQL_TEXT_SIZE - 2..], &[0xe4, 0xb8]);
        assert!(sqls[1].2);

        // Verify raw protobuf wire encoding emits exact 4096-byte field 2 without UTF-8 rejection.
        let wire = SqlMetaItem {
            sql_digest: sqls[1].0.clone(),
            normalized_sql: sqls[1].1.clone(),
            is_internal_sql: sqls[1].2,
            keyspace_name: Vec::new(),
        }
        .write_to_bytes();
        // Field 1: 0x0a + len(11) + "digest-utf8", then Field 2: 0x12 + varint(4096 = 0x80 0x20) + 4096 bytes + Field 3: 0x18 0x01.
        let f2_off = 2 + b"digest-utf8".len();
        assert_eq!(wire[f2_off], 0x12);
        assert_eq!(&wire[f2_off + 1..f2_off + 3], &[0x80, 0x20]);
        assert_eq!(
            &wire[f2_off + 3 + MAX_SQL_TEXT_SIZE - 2..f2_off + 3 + MAX_SQL_TEXT_SIZE],
            &[0xe4, 0xb8]
        );
        assert_eq!(&wire[f2_off + 3 + MAX_SQL_TEXT_SIZE..], &[0x18, 0x01]);

        let plans = mock.plans.lock().unwrap();
        assert_eq!(plans.len(), 2);
        assert!(!plans[0].2);
        assert!(plans[1].2);
    }

    #[test]
    fn mock_high_cpu_load_filters_mysql_tables_except_global_variables() {
        assert!(!mock_high_cpu_load(
            "SELECT * FROM mysql.user",
            &["select"],
            0
        ));
        assert!(!mock_high_cpu_load("SHOW TABLES", &["select"], 0));
        assert!(mock_high_cpu_load(
            "SELECT * FROM mysql.global_variables",
            &["select"],
            0
        ));
    }
}
