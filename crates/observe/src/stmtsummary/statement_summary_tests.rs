// Tests of the statements summary map (after Go `statement_summary_test.go`).

use super::*;
use crate::stmtsummary::OPTS_LOCK;
use tidb_execdetails::clientgo::{ScanDetail, TimeDetail};
use tidb_sessionctx::stmtctx::{TableEntry, new_stmt_ctx};

/// The lazy information of a test statement.
pub(crate) struct TestLazyInfo {
    pub(crate) original_sql: String,
    pub(crate) plan_digest: String,
    pub(crate) encoded_plan: String,
    pub(crate) plan_hint: String,
    /// `GetEncodedPlan` recovered a panic.
    pub(crate) plan_panicked: bool,
    /// What `GetBinaryPlan` returns.
    pub(crate) binary_plan: Result<String, Error>,
}

impl StmtExecLazyInfo for TestLazyInfo {
    fn get_original_sql(&self) -> Result<String, Error> {
        Ok(self.original_sql.clone())
    }
    fn get_encoded_plan(&self) -> (String, String, Option<String>) {
        let e = self.plan_panicked.then(|| "panic".to_owned());
        (self.encoded_plan.clone(), self.plan_hint.clone(), e)
    }
    fn get_binary_plan(&self) -> Result<String, Error> {
        self.binary_plan.clone()
    }
    fn get_plan_digest(&self) -> String {
        self.plan_digest.clone()
    }
}

pub(crate) fn lazy(sql: &str) -> TestLazyInfo {
    TestLazyInfo {
        original_sql: sql.to_string(),
        plan_digest: String::new(),
        encoded_plan: String::new(),
        plan_hint: String::new(),
        plan_panicked: false,
        binary_plan: Ok(String::new()),
    }
}

/// generateAnyExecInfo: a statement with every collected input set.
pub(crate) fn exec_info<'a>(
    sc: &'a StatementContext,
    lazy_info: &'a TestLazyInfo,
) -> StmtExecInfo<'a> {
    let mut exec_detail = ExecDetails {
        backoff_time: 80,
        ..ExecDetails::default()
    };
    exec_detail.details_need_p90.time_detail = TimeDetail {
        process_time: 500,
        wait_time: 50,
        ..TimeDetail::default()
    };
    exec_detail.scan_detail = Some(Box::new(ScanDetail {
        total_keys: 1000,
        processed_keys: 500,
        rocksdb_delete_skipped_count: 100,
        rocksdb_key_skipped_count: 10,
        rocksdb_block_cache_hit_count: 10,
        rocksdb_block_read_count: 10,
        rocksdb_block_read_byte: 1000,
        ..ScanDetail::default()
    }));
    StmtExecInfo {
        schema_name: "schema_name".to_string(),
        charset: "utf8mb4".to_string(),
        collation: "utf8mb4_bin".to_string(),
        normalized_sql: "normalized_sql".to_string(),
        digest: "digest".to_string(),
        prev_sql: String::new(),
        prev_sql_digest: String::new(),
        plan_digest: "plan_digest".to_string(),
        user: "user".to_string(),
        total_latency: 10000,
        parse_latency: 100,
        compile_latency: 1000,
        stmt_ctx: sc,
        cop_tasks: Some(CopTasksSummary {
            num_cop_tasks: 10,
            max_process_address: "127".to_string(),
            max_process_time: 15000,
            tot_process_time: 0,
            max_wait_address: "128".to_string(),
            max_wait_time: 1500,
            tot_wait_time: 0,
        }),
        exec_detail,
        mem_max: 10000,
        disk_max: 20000,
        start_time: gotime::unix(1_600_000_000, 0),
        is_internal: false,
        succeed: true,
        plan_in_cache: false,
        plan_in_binding: false,
        exec_retry_count: 0,
        exec_retry_time: 0,
        stmt_exec_details: StmtExecDetails {
            write_sql_resp_duration: 120,
        },
        result_rows: 10,
        tikv_exec_details: TiKVExecDetails {
            wait_kv_resp_duration: 400,
            wait_pd_resp_duration: 150,
            backoff_duration: 60,
            ..TiKVExecDetails::default()
        },
        cpu_usages: CPUUsages::default(),
        prepared: false,
        resource_group_name: "rg".to_string(),
        ru_details: None,
        plan_cache_unqualified: String::new(),
        lazy_info,
    }
}

pub(crate) fn stmt_ctx() -> StatementContext {
    let mut sc = new_stmt_ctx();
    sc.set_stmt_type("Select".to_string());
    sc.tables = vec![
        TableEntry {
            db: "db1".to_string(),
            table: "TB1".to_string(),
        },
        TableEntry {
            db: "DB2".to_string(),
            table: "tb2".to_string(),
        },
    ];
    sc.append_index_name("tb1:a".to_string());
    sc
}

/// Sets the options to Go's test set-up (`TestSetUp`: refresh interval 1800, history 24) and
/// restores the compiled defaults when dropped.
pub(crate) struct Opts;

impl Opts {
    pub(crate) fn set(refresh: i64, history: i32, max_sql_length: i32) -> Opts {
        Opts::store(refresh, history, max_sql_length);
        Opts
    }

    fn store(refresh: i64, history: i32, max_sql_length: i32) {
        opts::Enabled.store(true, Ordering::SeqCst);
        opts::EnableInternalQuery.store(false, Ordering::SeqCst);
        opts::RefreshInterval.store(refresh, Ordering::SeqCst);
        opts::HistorySize.store(history, Ordering::SeqCst);
        opts::MaxSQLLength.store(max_sql_length, Ordering::SeqCst);
    }
}

impl Drop for Opts {
    fn drop(&mut self) {
        Opts::store(1800, 24, 4096);
    }
}

pub(crate) fn new_map() -> &'static StmtSummaryByDigestMap {
    Box::leak(Box::new(new_stmt_summary_by_digest_map()))
}

fn only_summary(m: &StmtSummaryByDigestMap) -> Arc<StmtSummaryByDigest> {
    let (values, _) = m.snapshot();
    assert_eq!(values.len(), 1);
    Arc::clone(&values[0])
}

#[test]
fn add_statement_sums_the_same_key() {
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    let sc = stmt_ctx();
    let li = lazy("original_sql1");
    let sei = exec_info(&sc, &li);
    let now = 1_600_000_100;
    m.add_statement_at(&sei, now);

    let sc2 = new_stmt_ctx();
    sc2.append_index_name("tb2:b".to_string());
    sc2.set_stmt_type("Insert".to_string());
    let li2 = lazy("original_sql2");
    let mut sei2 = exec_info(&sc2, &li2);
    sei2.total_latency = 20000;
    sei2.compile_latency = 3000;
    sei2.user = "user2".to_string();
    sei2.result_rows = 0;
    sei2.plan_in_cache = true;
    sei2.start_time = gotime::unix(1_600_000_050, 0);
    sei2.cop_tasks.as_mut().unwrap().max_process_time = 25000;
    sei2.cop_tasks.as_mut().unwrap().max_process_address = "129".to_string();
    m.add_statement_at(&sei2, now);

    let summary = only_summary(m);
    let d = summary.inner.lock();
    // The common fields come from the first statement.
    assert_eq!(d.schema_name, "schema_name");
    assert_eq!(d.digest, "digest");
    assert_eq!(d.plan_digest, "plan_digest");
    assert_eq!(d.stmt_type, "Select");
    assert_eq!(d.normalized_sql, b"normalized_sql");
    assert_eq!(d.table_names, "db1.tb1,db2.tb2");
    assert_eq!(d.history.len(), 1);
    let el = &d.history[0];
    assert_eq!(el.begin_time, now / 1800 * 1800);
    let e = el.inner.lock();
    assert_eq!(e.end_time, el.begin_time + 1800);
    assert_eq!(e.sample_sql, b"original_sql1");
    assert_eq!(e.index_names, vec!["tb1:a".to_string()]);
    assert_eq!(e.exec_count, 2);
    assert_eq!(e.sum_latency, 30000);
    assert_eq!(e.max_latency, 20000);
    assert_eq!(e.min_latency, 10000);
    assert_eq!(e.sum_parse_latency, 200);
    assert_eq!(e.sum_compile_latency, 4000);
    assert_eq!(e.max_compile_latency, 3000);
    assert_eq!(e.sum_num_cop_tasks, 20);
    assert_eq!(e.max_cop_process_time, 25000);
    assert_eq!(e.max_cop_process_address, "129");
    assert_eq!(e.max_cop_wait_address, "128");
    assert_eq!(e.sum_process_time, 1000);
    assert_eq!(e.sum_total_keys, 2000);
    assert_eq!(e.max_rocksdb_block_read_byte, 1000);
    assert_eq!(e.sum_backoff_time, 160);
    assert_eq!(e.sum_kv_total, 800);
    assert_eq!(e.sum_pd_total, 300);
    assert_eq!(e.sum_backoff_total, 120);
    assert_eq!(e.sum_write_sql_resp_total, 240);
    assert_eq!(e.commit_count, 0);
    assert_eq!(
        e.auth_users.iter().cloned().collect::<Vec<_>>(),
        vec!["user".to_string(), "user2".to_string()]
    );
    assert_eq!(e.sum_result_rows, 10);
    assert_eq!(e.max_result_rows, 10);
    // A statement without rows resets the minimum to 0.
    assert_eq!(e.min_result_rows, 0);
    // The last statement decides planInCache; hits count every cached one.
    assert!(e.plan_in_cache);
    assert_eq!(e.plan_cache_hits, 1);
    assert_eq!(e.first_seen.unix(), 1_600_000_000);
    assert_eq!(e.last_seen.unix(), 1_600_000_050);
    assert_eq!(e.resource_group_name, "rg");
}

#[test]
fn add_statement_commit_details() {
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    let sc = stmt_ctx();
    let li = lazy("commit");
    let mut sei = exec_info(&sc, &li);
    let mut cd = tidb_execdetails::clientgo::CommitDetails {
        prewrite_time: 10,
        commit_time: 20,
        write_keys: 3,
        prewrite_region_num: 2,
        ..Default::default()
    };
    cd.mu.prewrite_backoff_types = vec!["txnLock".to_string()];
    cd.mu.commit_backoff_types = vec!["regionMiss".to_string(), "txnLock".to_string()];
    sei.exec_detail.commit_detail = Some(Box::new(cd));
    m.add_statement_at(&sei, 1_600_000_100);
    let summary = only_summary(m);
    let d = summary.inner.lock();
    let e = d.history[0].inner.lock();
    assert_eq!(e.commit_count, 1);
    assert_eq!(e.sum_prewrite_time, 10);
    assert_eq!(e.max_commit_time, 20);
    assert_eq!(e.sum_write_keys, 3);
    assert_eq!(e.max_prewrite_region_num, 2);
    assert_eq!(e.sum_backoff_times, 3);
    assert_eq!(
        format_backoff_types(&e.backoff_types).as_deref(),
        Some("txnLock:2,regionMiss:1")
    );
}

/// TestRefreshCurrentSummary / TestSummaryHistory / TestEndTime: a new interval starts a
/// new element, the history keeps `historySize` of them, and the expired one ends at
/// `beginTime + interval`.
#[test]
fn intervals_and_history() {
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(60, 2, 4096);
    let m = new_map();
    let sc = stmt_ctx();
    let li = lazy("q");
    let sei = exec_info(&sc, &li);
    let base = 1_600_000_030; // begin of interval: 1_600_000_020 (multiple of 60)
    m.add_statement_at(&sei, base);
    m.add_statement_at(&sei, base + 20);
    {
        let summary = only_summary(m);
        let d = summary.inner.lock();
        assert_eq!(d.history.len(), 1);
        assert_eq!(d.history[0].begin_time, 1_600_000_020);
        assert_eq!(d.history[0].inner.lock().exec_count, 2);
    }
    m.add_statement_at(&sei, base + 60);
    m.add_statement_at(&sei, base + 120);
    let summary = only_summary(m);
    let d = summary.inner.lock();
    // historySize 2: the oldest interval is dropped.
    assert_eq!(d.history.len(), 2);
    assert_eq!(d.history[0].begin_time, 1_600_000_080);
    assert_eq!(d.history[1].begin_time, 1_600_000_140);
    assert_eq!(d.history[0].inner.lock().end_time, 1_600_000_140);
    assert_eq!(d.history[1].inner.lock().exec_count, 1);
    drop(d);

    // historySize 0 still keeps the current summary.
    opts::HistorySize.store(0, Ordering::SeqCst);
    m.add_statement_at(&sei, base + 180);
    assert_eq!(only_summary(m).inner.lock().history.len(), 1);
}

/// TestMaxStmtCount: the LRU evicts into the `other` summary.
#[test]
fn max_stmt_count_evicts_into_other() {
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    m.set_max_stmt_count(2).unwrap();
    let sc = stmt_ctx();
    let li = lazy("q");
    let now = 1_600_000_100;
    for i in 0..5 {
        let mut sei = exec_info(&sc, &li);
        sei.digest = format!("digest{i}");
        m.add_statement_at(&sei, now);
    }
    let (values, _) = m.snapshot();
    let mut digests: Vec<String> = values
        .iter()
        .map(|v| v.inner.lock().digest.clone())
        .collect();
    digests.sort();
    assert_eq!(digests, vec!["digest3".to_string(), "digest4".to_string()]);
    let other = m.other.back().expect("evicted summary");
    assert_eq!(other.count(), 3);
    assert_eq!(other.other_summary.inner.lock().exec_count, 3);

    // A larger count keeps everything; Clear empties both.
    m.set_max_stmt_count(50).unwrap();
    m.clear();
    assert!(m.snapshot().0.is_empty());
    assert!(m.other.back().is_none());
}

/// TestMaxSQLLength: the normalized and the sample SQL are cut at a byte offset.
#[test]
fn max_sql_length() {
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 10);
    let m = new_map();
    let sc = stmt_ctx();
    let li = lazy("select * from t where a = 1");
    let mut sei = exec_info(&sc, &li);
    sei.normalized_sql = "select * from t where a = ?".to_string();
    m.add_statement_at(&sei, 1_600_000_100);
    let summary = only_summary(m);
    let d = summary.inner.lock();
    assert_eq!(d.normalized_sql, b"select * f(len:27)");
    assert_eq!(d.history[0].inner.lock().sample_sql, b"select * f(len:27)");
    drop(d);

    // A multi-byte character can be cut in the middle (Go slices bytes).
    opts::MaxSQLLength.store(1, Ordering::SeqCst);
    assert_eq!(format_sql("é".as_bytes()), b"\xc3(len:2)".to_vec());
    opts::MaxSQLLength.store(4096, Ordering::SeqCst);
    assert_eq!(format_sql(b"abc"), b"abc".to_vec());
}

/// TestDisableStmtSummary and the internal-query switch.
#[test]
fn disabled_and_internal() {
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    let sc = stmt_ctx();
    let li = lazy("q");
    let mut sei = exec_info(&sc, &li);

    opts::Enabled.store(false, Ordering::SeqCst);
    m.add_statement_at(&sei, 1_600_000_100);
    assert!(m.snapshot().0.is_empty());
    opts::Enabled.store(true, Ordering::SeqCst);

    sei.is_internal = true;
    m.add_statement_at(&sei, 1_600_000_100);
    assert!(m.snapshot().0.is_empty());

    opts::EnableInternalQuery.store(true, Ordering::SeqCst);
    m.add_statement_at(&sei, 1_600_000_100);
    assert_eq!(m.snapshot().0.len(), 1);
    // Go: `isInternal = isInternal && sei.IsInternal` on a new summary (false) stays false,
    // so clearInternal removes nothing.
    assert!(!only_summary(m).is_internal.load(Ordering::SeqCst));
    m.clear_internal();
    assert_eq!(m.snapshot().0.len(), 1);
}

/// TestPointGet: an empty plan digest is taken from the lazy information.
#[test]
fn point_get_plan_digest() {
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    let sc = stmt_ctx();
    let li = TestLazyInfo {
        original_sql: "q".to_string(),
        plan_digest: "lazy_plan_digest".to_string(),
        ..lazy("q")
    };
    let mut sei = exec_info(&sc, &li);
    sei.plan_digest = String::new();
    m.add_statement_at(&sei, 1_600_000_100);
    assert_eq!(only_summary(m).inner.lock().plan_digest, "lazy_plan_digest");
}

/// TestFormatBackoffTypes.
#[test]
fn format_backoff_types_like_go() {
    let mut backoff_map = BTreeMap::new();
    assert_eq!(format_backoff_types(&backoff_map), None);
    backoff_map.insert("txnLock".to_string(), 1);
    assert_eq!(
        format_backoff_types(&backoff_map).as_deref(),
        Some("txnLock:1")
    );
    backoff_map.insert("tikvRPC".to_string(), 2);
    assert_eq!(
        format_backoff_types(&backoff_map).as_deref(),
        Some("tikvRPC:2,txnLock:1")
    );
}

#[test]
fn averages() {
    assert_eq!(avg_int(10, 3), 3);
    assert_eq!(avg_int(10, 0), 0);
    assert_eq!(avg_float(10, 4), 2.5);
    assert_eq!(avg_float(10, 0), 0.0);
}

#[test]
fn digest_key_bytes() {
    let mut k = StmtDigestKey::default();
    k.init("s", "d", "p", "pd", "rg");
    assert_eq!(k.hash(), b"dsppdrg".to_vec());
    k.init("", "x", "", "", "");
    assert_eq!(k.hash(), b"x".to_vec());
}

#[test]
fn sync_readonly_memory_globals_propagates_to_live_stmt_summary_map() {
    use tidb_sessionctx::variable::hook_state::stmt_summary;
    use tidb_sessionctx::variable::session::sync_readonly_memory_globals;

    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = *StmtSummaryByDigestMap;
    struct MapRestore(&'static StmtSummaryByDigestMap);
    impl Drop for MapRestore {
        fn drop(&mut self) {
            self.0.clear();
            let _ = self.0.set_max_stmt_count(3000);
            stmt_summary::Enabled.store(true, Ordering::SeqCst);
            stmt_summary::EnableInternalQuery.store(false, Ordering::SeqCst);
        }
    }
    let _restore = MapRestore(m);
    m.clear();

    // Enable internal queries and populate 3 distinct digests (1 internal, 2 user) + long SQL.
    sync_readonly_memory_globals(|name| match name {
        "tidb_enable_stmt_summary" => Some("ON".to_owned()),
        "tidb_stmt_summary_internal_query" => Some("ON".to_owned()),
        "tidb_stmt_summary_max_stmt_count" => Some("10".to_owned()),
        "tidb_stmt_summary_max_sql_length" => Some("5".to_owned()),
        _ => None,
    });
    assert!(enabled_internal());
    assert_eq!(format_sql(b"SELECT 123456"), b"SELEC(len:13)");

    let sc = stmt_ctx();
    let li = lazy("SELECT 123456");
    for (digest, is_internal) in [("d1", false), ("d2", true), ("d3", false)] {
        let mut sei = exec_info(&sc, &li);
        sei.digest = digest.to_string();
        sei.is_internal = is_internal;
        m.add_statement_at(&sei, 1_600_000_100);
    }
    assert_eq!(m.snapshot().0.len(), 3);

    // Turning internal_query OFF via global sync blocks new internal statements
    // (matching Go v8.5.8: existing entries have `isInternal = false && sei.IsInternal`, so
    // `clearInternal` leaves existing entries intact and new internal statements are ignored).
    sync_readonly_memory_globals(|name| match name {
        "tidb_stmt_summary_internal_query" => Some("OFF".to_owned()),
        "tidb_stmt_summary_max_stmt_count" => Some("10".to_owned()),
        _ => None,
    });
    assert!(!enabled_internal());
    let mut sei_internal = exec_info(&sc, &li);
    sei_internal.digest = "d_internal_after_off".to_string();
    sei_internal.is_internal = true;
    m.add_statement_at(&sei_internal, 1_600_000_100);
    assert_eq!(m.snapshot().0.len(), 3);

    // Shrinking max_stmt_count to 1 via global sync drops the oldest entries (no eviction callback),
    // and inserting a new digest then evicts into `other`.
    sync_readonly_memory_globals(|name| match name {
        "tidb_stmt_summary_max_stmt_count" => Some("1".to_owned()),
        _ => None,
    });
    assert_eq!(m.snapshot().0.len(), 1);
    assert!(m.to_evicted_count_datum().is_empty());

    let mut sei = exec_info(&sc, &li);
    sei.digest = "d4".to_string();
    m.add_statement_at(&sei, 1_600_000_100);
    assert_eq!(m.snapshot().0.len(), 1);
    assert_eq!(m.to_evicted_count_datum().len(), 1);

    // Turning tidb_enable_stmt_summary OFF via global sync clears both map and evicted bucket.
    sync_readonly_memory_globals(|name| match name {
        "tidb_enable_stmt_summary" => Some("OFF".to_owned()),
        _ => None,
    });
    assert!(!enabled());
    assert!(m.snapshot().0.is_empty());
    assert!(m.to_evicted_count_datum().is_empty());
}

#[test]
fn persistent_mode_skips_v1_map_writes() {
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);

    struct ConfigRestore(std::sync::Arc<tidb_base::config::Config>);
    impl Drop for ConfigRestore {
        fn drop(&mut self) {
            tidb_base::config::store_global_config(Arc::clone(&self.0));
            opts::Enabled.store(true, Ordering::SeqCst);
            opts::EnableInternalQuery.store(false, Ordering::SeqCst);
        }
    }
    let prev: Arc<tidb_base::config::Config> = Arc::clone(&tidb_base::config::get_global_config());
    let _restore = ConfigRestore(Arc::clone(&prev));

    opts::Enabled.store(true, Ordering::SeqCst);
    opts::EnableInternalQuery.store(true, Ordering::SeqCst);
    assert!(enabled());
    assert!(enabled_internal());
    assert!(super::super::v2::enabled());
    assert!(super::super::v2::enabled_internal());

    let mut persistent_cfg = (*prev).clone();
    persistent_cfg.instance.stmt_summary_enable_persistent = true;
    tidb_base::config::store_global_config(Arc::new(persistent_cfg));

    // v1 `enabled()` / `enabled_internal()` remain pure L1 checks on the v1 atomics, while
    // the `stmtsummary::v2` dispatch wrappers return `false` and never touch the v1 map.
    assert!(enabled());
    assert!(enabled_internal());
    assert!(!super::super::v2::enabled());
    assert!(!super::super::v2::enabled_internal());

    let sc = stmt_ctx();
    let li = lazy("SELECT /* persistent_v2_no_v1_write */ 1");
    let mut sei = exec_info(&sc, &li);
    sei.digest = "persistent_v2_skip_digest".to_owned();
    super::super::v2::add(&sei);
    let (entries, _) = StmtSummaryByDigestMap.snapshot();
    assert!(
        !entries
            .iter()
            .any(|e| e.inner.lock().digest == "persistent_v2_skip_digest"),
        "v1 global map must not receive writes via v2::add when tidb_stmt_summary_enable_persistent is true"
    );
}

#[test]
fn d132_s6_get_more_than_cnt_bindable_stmt_and_from_cluster() {
    use super::super::{ClusterStmtSummaryRow, get_bindable_stmt_from_cluster};

    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);

    let m = new_stmt_summary_by_digest_map();
    let sc = stmt_ctx();

    // 1. User SELECT executed 2 times -> eligible for cnt = 1, ineligible for cnt = 2.
    let li_sel = lazy("SELECT * FROM t WHERE a = 1");
    let mut sei_sel = exec_info(&sc, &li_sel);
    sei_sel.digest = "d_sel".to_owned();
    sei_sel.plan_digest = "p_sel".to_owned();
    sei_sel.schema_name = "app".to_owned();
    sei_sel.normalized_sql = "select * from `t` where `a` = ?".to_owned();
    sei_sel.user = "alice".to_owned();
    sei_sel.is_internal = false;
    m.add_statement_at(&sei_sel, 1_700_000_000);
    sei_sel.user = "bob".to_owned();
    m.add_statement_at(&sei_sel, 1_700_000_001);

    // 2. Prepared SELECT executed 2 times -> uses normalized_sql rather than sample_sql.
    let li_prep = lazy("SELECT * FROM t2 WHERE b = 9 [arguments: 9]");
    let mut sei_prep = exec_info(&sc, &li_prep);
    sei_prep.digest = "d_prep".to_owned();
    sei_prep.plan_digest = "p_prep".to_owned();
    sei_prep.schema_name = "app".to_owned();
    sei_prep.normalized_sql = "select * from `t2` where `b` = ?".to_owned();
    sei_prep.user = "alice".to_owned();
    sei_prep.prepared = true;
    sei_prep.is_internal = false;
    m.add_statement_at(&sei_prep, 1_700_000_000);
    m.add_statement_at(&sei_prep, 1_700_000_001);

    // 3. Internal query (empty auth_users) executed 3 times -> must be skipped.
    let mut sei_internal = exec_info(&sc, &li_sel);
    sei_internal.digest = "d_int".to_owned();
    sei_internal.plan_digest = "p_int".to_owned();
    sei_internal.user = String::new();
    sei_internal.is_internal = true;
    for ts in 0..3 {
        m.add_statement_at(&sei_internal, 1_700_000_000 + ts);
    }

    // 4. Non-bindable SHOW statement executed 3 times -> must be skipped.
    let sc_show = stmt_ctx();
    sc_show.set_stmt_type("Show".to_owned());
    let li_show = lazy("SHOW TABLES");
    let mut sei_show = exec_info(&sc_show, &li_show);
    sei_show.digest = "d_show".to_owned();
    sei_show.plan_digest = "p_show".to_owned();
    sei_show.user = "alice".to_owned();
    sei_show.is_internal = false;
    for ts in 0..3 {
        m.add_statement_at(&sei_show, 1_700_000_000 + ts);
    }

    let got = m.get_more_than_cnt_bindable_stmt(1);
    assert_eq!(got.len(), 2, "expected only 2 bindable stmts, got {got:?}");
    let sel = got
        .iter()
        .find(|s| s.query == "SELECT * FROM t WHERE a = 1")
        .expect("non-prepared SELECT present");
    assert_eq!(sel.schema, "app");
    assert!(sel.users.contains("alice") && sel.users.contains("bob"));

    let prep = got
        .iter()
        .find(|s| s.query == "select * from `t2` where `b` = ?")
        .expect("prepared SELECT uses normalized_sql");
    assert_eq!(prep.schema, "app");

    // Threshold cnt = 2 excludes statements with exec_count == 2 and 1 history window.
    assert!(m.get_more_than_cnt_bindable_stmt(2).is_empty());

    // 5. `get_bindable_stmt_from_cluster`: skips empty user / non-bindable, strips `[arguments:`.
    let rows = vec![
        ClusterStmtSummaryRow {
            stmt_type: "Select".to_owned(),
            schema_name: "app".to_owned(),
            sample_user: String::new(),
            prepared: 0,
            query_sample_text: "SELECT 1".to_owned(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            plan_hint: "use_index(t, idx)".to_owned(),
        },
        ClusterStmtSummaryRow {
            stmt_type: "Show".to_owned(),
            schema_name: "app".to_owned(),
            sample_user: "root".to_owned(),
            prepared: 0,
            query_sample_text: "SHOW TABLES".to_owned(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            plan_hint: "use_index(t, idx)".to_owned(),
        },
        ClusterStmtSummaryRow {
            stmt_type: "Select".to_owned(),
            schema_name: "app".to_owned(),
            sample_user: "root".to_owned(),
            prepared: 1,
            query_sample_text: "SELECT * FROM t WHERE a = ? [arguments: 42]".to_owned(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            plan_hint: "use_index(@`sel_1` `app`.`t` `idx_a`)".to_owned(),
        },
    ];
    let matched = get_bindable_stmt_from_cluster(&rows).expect("should match 3rd row");
    assert_eq!(matched.schema, "app");
    assert_eq!(matched.query, "SELECT * FROM t WHERE a = ? ");
    assert_eq!(matched.plan_hint, "use_index(@`sel_1` `app`.`t` `idx_a`)");
    assert_eq!(matched.charset, "utf8mb4");
    assert_eq!(matched.collation, "utf8mb4_bin");

    // No valid row returns None.
    assert!(get_bindable_stmt_from_cluster(&rows[..2]).is_none());

    // 6. `v2::get_more_than_cnt_bindable_stmt` returns empty when persistent mode is enabled.
    struct ConfigRestore(std::sync::Arc<tidb_base::config::Config>);
    impl Drop for ConfigRestore {
        fn drop(&mut self) {
            tidb_base::config::store_global_config(Arc::clone(&self.0));
        }
    }
    let prev = Arc::clone(&tidb_base::config::get_global_config());
    let _restore = ConfigRestore(Arc::clone(&prev));
    let mut persistent_cfg = (*prev).clone();
    persistent_cfg.instance.stmt_summary_enable_persistent = true;
    tidb_base::config::store_global_config(Arc::new(persistent_cfg));
    assert!(super::super::v2::get_more_than_cnt_bindable_stmt(0).is_empty());
}

#[test]
fn stmt_ru_summary_add_merge_and_avg_sum_float() {
    use tidb_execdetails::clientgo::RUDetails;

    assert_eq!(avg_sum_float(9.0, 4), 2.25);
    assert_eq!(avg_sum_float(9.0, 0), 0.0);
    assert_eq!(avg_sum_float(9.0, -2), 0.0);

    let mut s1 = StmtRUSummary::default();
    s1.add(None);
    assert_eq!(s1, StmtRUSummary::default());

    let d1 = RUDetails::new_with(1.5, 0.25, 100);
    let d2 = RUDetails::new_with(3.5, 0.10, 50);
    s1.add(Some(&d1));
    s1.add(Some(&d2));
    assert!((s1.sum_rru - 5.0).abs() < 1e-12);
    assert!((s1.max_rru - 3.5).abs() < 1e-12);
    assert!((s1.sum_wru - 0.35).abs() < 1e-12);
    assert!((s1.max_wru - 0.25).abs() < 1e-12);
    assert_eq!(s1.sum_ru_wait_duration, 150);
    assert_eq!(s1.max_ru_wait_duration, 100);

    let mut s2 = StmtRUSummary::default();
    s2.add(Some(&RUDetails::new_with(2.0, 0.5, 250)));
    s1.merge(&s2);
    assert!((s1.sum_rru - 7.0).abs() < 1e-12);
    assert!((s1.max_rru - 3.5).abs() < 1e-12);
    assert!((s1.sum_wru - 0.85).abs() < 1e-12);
    assert!((s1.max_wru - 0.5).abs() < 1e-12);
    assert_eq!(s1.sum_ru_wait_duration, 400);
    assert_eq!(s1.max_ru_wait_duration, 250);
}
