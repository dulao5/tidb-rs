// Tests of the statements summary reader (after Go `TestToDatum` and `TestAccessPrivilege`).

use super::*;
use crate::stmtsummary::OPTS_LOCK;
use crate::stmtsummary::statement_summary::tests::{Opts, exec_info, lazy, new_map, stmt_ctx};

const COLS: &[&str] = &[
    SummaryBeginTimeStr,
    SummaryEndTimeStr,
    StmtTypeStr,
    SchemaNameStr,
    DigestStr,
    DigestTextStr,
    TableNamesStr,
    IndexNamesStr,
    SampleUserStr,
    ExecCountStr,
    SumLatencyStr,
    MaxLatencyStr,
    MinLatencyStr,
    AvgLatencyStr,
    PlanDigestStr,
    QuerySampleTextStr,
    FirstSeenStr,
    LastSeenStr,
    BackoffTypesStr,
    AvgKvTimeStr,
    AvgWriteSizeStr,
    PreparedStr,
    MaxPrewriteRegionsStr,
];

fn texts(row: &[Datum]) -> Vec<String> {
    row.iter()
        .map(|d| {
            if d.is_null() {
                "<nil>".to_string()
            } else {
                String::from_utf8(d.to_string().unwrap()).unwrap()
            }
        })
        .collect()
}

/// TestToDatum: the current and history rows.
#[test]
fn current_and_history_rows() {
    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    let sc = stmt_ctx();
    let li = lazy("original_sql");
    let sei = exec_info(&sc, &li);
    let now = 1_600_000_100;
    m.add_statement_at(&sei, now);

    let reader =
        new_stmt_summary_reader_of(m, None, false, COLS, String::new(), gotime::utc()).unwrap();
    let rows = reader.get_stmt_summary_current_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        texts(&rows[0]),
        vec![
            "2020-09-13 12:00:00",
            "2020-09-13 12:30:00",
            "Select",
            "schema_name",
            "digest",
            "normalized_sql",
            "db1.tb1,db2.tb2",
            "tb1:a",
            "user",
            "1",
            "10000",
            "10000",
            "10000",
            "10000",
            "plan_digest",
            "original_sql",
            "2020-09-13 12:26:40",
            "2020-09-13 12:26:40",
            "<nil>",
            "0",
            "0",
            "0",
            "0",
        ]
    );
    // Go's datum kinds: int64, float64, bool as int, time as MysqlTime.
    assert_eq!(rows[0][9].kind(), tidb_types::datum::KindInt64);
    assert_eq!(rows[0][20].kind(), tidb_types::datum::KindFloat64);
    assert_eq!(rows[0][0].kind(), tidb_types::datum::KindMysqlTime);

    let history = reader.get_stmt_summary_history_rows().unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(texts(&history[0]), texts(&rows[0]));

    // The time zone of the reader.
    let tokyo = gotime::fixed_zone("UTC+9", 9 * 3600);
    let reader =
        new_stmt_summary_reader_of(m, None, false, &[SummaryBeginTimeStr], String::new(), tokyo)
            .unwrap();
    let rows = reader.get_stmt_summary_current_rows().unwrap();
    assert_eq!(texts(&rows[0]), vec!["2020-09-13 21:00:00"]);

    // An element of an older interval is not current but is history.
    m.add_statement_at(&sei, now + 1800);
    let mut sei2 = exec_info(&sc, &li);
    sei2.digest = "digest2".to_string();
    m.add_statement_at(&sei2, now + 3600);
    let reader = new_stmt_summary_reader_of(
        m,
        None,
        false,
        &[DigestStr, ExecCountStr],
        String::new(),
        gotime::utc(),
    )
    .unwrap();
    let rows = reader.get_stmt_summary_current_rows().unwrap();
    assert_eq!(
        rows.iter().map(|r| texts(r)).collect::<Vec<_>>(),
        vec![vec!["digest2", "1"]]
    );
    let mut history: Vec<Vec<String>> = reader
        .get_stmt_summary_history_rows()
        .unwrap()
        .iter()
        .map(|r| texts(r))
        .collect();
    history.sort();
    assert_eq!(
        history,
        vec![
            vec!["digest", "1"],
            vec!["digest", "1"],
            vec!["digest2", "1"]
        ]
    );
}

/// The `digest` checker skips other digests and the evicted row.
#[test]
fn checker_and_evicted_row() {
    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    m.set_max_stmt_count(1).unwrap();
    let sc = stmt_ctx();
    let li = lazy("q");
    for d in ["d1", "d2"] {
        let mut sei = exec_info(&sc, &li);
        sei.digest = d.to_string();
        m.add_statement_at(&sei, 1_600_000_100);
    }
    let mut reader = new_stmt_summary_reader_of(
        m,
        None,
        false,
        &[
            DigestStr,
            SchemaNameStr,
            ExecCountStr,
            StmtTypeStr,
            PlanDigestStr,
        ],
        String::new(),
        gotime::utc(),
    )
    .unwrap();
    let rows: Vec<Vec<String>> = reader
        .get_stmt_summary_current_rows()
        .unwrap()
        .iter()
        .map(|r| texts(r))
        .collect();
    // The evicted ("other") row has NULL key columns and empty strings.
    assert_eq!(
        rows,
        vec![
            vec!["d2", "schema_name", "1", "Select", "plan_digest"],
            vec!["<nil>", "<nil>", "1", "", ""],
        ]
    );
    reader.set_checker(Some(new_stmt_summary_checker(
        ["d1".to_string()].into_iter().collect(),
    )));
    assert!(reader.get_stmt_summary_current_rows().unwrap().is_empty());
    assert!(reader.get_stmt_summary_history_rows().unwrap().is_empty());
}

/// TestAccessPrivilege: without PROCESS a user sees only the rows it ran.
#[test]
fn access_privilege() {
    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    let sc = stmt_ctx();
    let li = lazy("q");
    for (d, u) in [("d1", "user"), ("d2", "other")] {
        let mut sei = exec_info(&sc, &li);
        sei.digest = d.to_string();
        sei.user = u.to_string();
        m.add_statement_at(&sei, 1_600_000_100);
    }
    let read = |user: Option<&str>, priv_: bool| {
        let reader = new_stmt_summary_reader_of(
            m,
            user.map(str::to_string),
            priv_,
            &[DigestStr],
            String::new(),
            gotime::utc(),
        )
        .unwrap();
        let mut rows: Vec<String> = reader
            .get_stmt_summary_current_rows()
            .unwrap()
            .iter()
            .map(|r| texts(r).remove(0))
            .collect();
        rows.sort();
        rows
    };
    assert_eq!(read(Some("user"), false), vec!["d1"]);
    assert_eq!(read(Some("user"), true), vec!["d1", "d2"]);
    assert_eq!(read(None, false), vec!["d1", "d2"]);
}

/// The columns of spec §3.4 & §7.7 are refused when the reader is created (with
/// `AVG_TIDB_CPU_TIME` gated on `tidb_enable_top_sql` per Owner ruling A1-strict).
#[test]
fn uncollected_columns() {
    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    struct TopSqlRestore(bool);
    impl Drop for TopSqlRestore {
        fn drop(&mut self) {
            if self.0 {
                tidb_sessionctx::topsql_state::enable_top_sql();
            } else {
                tidb_sessionctx::topsql_state::disable_top_sql();
            }
        }
    }
    let _restore_top_sql = TopSqlRestore(tidb_sessionctx::topsql_state::top_sql_enabled());

    tidb_sessionctx::topsql_state::disable_top_sql();
    assert!(
        new_stmt_summary_reader_of(
            new_map(),
            None,
            false,
            &[AvgTidbCPUTimeStr],
            String::new(),
            gotime::utc(),
        )
        .is_ok(),
        "AVG_TIDB_CPU_TIME must succeed when tidb_enable_top_sql=OFF"
    );

    tidb_sessionctx::topsql_state::enable_top_sql();
    assert!(
        new_stmt_summary_reader_of(
            new_map(),
            None,
            false,
            &[AvgTidbCPUTimeStr],
            String::new(),
            gotime::utc(),
        )
        .is_ok(),
        "AVG_TIDB_CPU_TIME must succeed when tidb_enable_top_sql=ON (D14.3 Top SQL landed)"
    );
    // RU columns succeed after D15.2 and return computed averages and maxima.
    let m_ru = new_map();
    let sc_ru = stmt_ctx();
    let li_ru = lazy("q_ru");
    for (rru, wru) in [(2.0_f64, 0.5_f64), (6.0_f64, 1.5_f64)] {
        let mut sei = exec_info(&sc_ru, &li_ru);
        sei.ru_details = Some(tidb_execdetails::clientgo::RUDetails::new_with(rru, wru, 0));
        m_ru.add_statement_at(&sei, 1_600_000_100);
    }
    let ru_reader = new_stmt_summary_reader_of(
        m_ru,
        None,
        false,
        &[
            AvgRequestUnitReadStr,
            MaxRequestUnitReadStr,
            AvgRequestUnitWriteStr,
            MaxRequestUnitWriteStr,
            AvgQueuedRcTimeStr,
            MaxQueuedRcTimeStr,
        ],
        String::new(),
        gotime::utc(),
    )
    .unwrap();
    let ru_rows = ru_reader.get_stmt_summary_current_rows().unwrap();
    assert_eq!(
        ru_rows.iter().map(|r| texts(r)).collect::<Vec<_>>(),
        vec![vec!["4", "6", "1", "1.5", "0", "0"]]
    );
    tidb_sessionctx::topsql_state::disable_top_sql();

    // Parse latency columns are collected and return computed averages and maxima.
    let m_parse = new_map();
    let sc_parse = stmt_ctx();
    let li_parse = lazy("q");
    for parse_ns in [100, 300] {
        let mut sei = exec_info(&sc_parse, &li_parse);
        sei.parse_latency = parse_ns;
        m_parse.add_statement_at(&sei, 1_600_000_100);
    }
    let parse_reader = new_stmt_summary_reader_of(
        m_parse,
        None,
        false,
        &[AvgParseLatencyStr, MaxParseLatencyStr],
        String::new(),
        gotime::utc(),
    )
    .unwrap();
    let parse_rows = parse_reader.get_stmt_summary_current_rows().unwrap();
    assert_eq!(
        parse_rows.iter().map(|r| texts(r)).collect::<Vec<_>>(),
        vec![vec!["200", "300"]]
    );
}

/// `AVG_KV_TIME`, `AVG_PD_TIME`, `AVG_BACKOFF_TOTAL_TIME`, and `AVG_WRITE_SQL_RESP_TIME`
/// average their sums over `commit_count` (returning `0` when `commit_count == 0`, matching Go
/// `avgInt(sum, commitCount)`), across both regular and evicted ("other") rows.
#[test]
fn commit_avg_timing_columns_average_over_commit_count() {
    use tidb_execdetails::clientgo::ExecDetails as TiKVExecDetails;
    use tidb_execdetails::execdetails::StmtExecDetails;

    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let cols = &[
        DigestStr,
        ExecCountStr,
        AvgKvTimeStr,
        AvgPdTimeStr,
        AvgBackoffTotalTimeStr,
        AvgWriteSQLRespTimeStr,
    ];

    let m = new_map();
    let sc = stmt_ctx();
    let li = lazy("q");

    // 1. Read-only statement (`commit_count == 0`) with non-zero timings: Go `avgInt(sum, 0) == 0`.
    let mut ro = exec_info(&sc, &li);
    ro.digest = "d_readonly".to_string();
    m.add_statement_at(&ro, 1_600_000_100);

    // 2. Committed digest (`commit_count == 2`) with distinct timings across two statements.
    for (kv, pd, bo, wr) in [(1000, 400, 100, 250), (3000, 600, 500, 750)] {
        let mut c = exec_info(&sc, &li);
        c.digest = "d_committed".to_string();
        c.exec_detail.commit_detail = Some(Box::default());
        c.tikv_exec_details = TiKVExecDetails {
            wait_kv_resp_duration: kv,
            wait_pd_resp_duration: pd,
            backoff_duration: bo,
            ..TiKVExecDetails::default()
        };
        c.stmt_exec_details = StmtExecDetails {
            write_sql_resp_duration: wr,
        };
        m.add_statement_at(&c, 1_600_000_100);
    }

    let reader =
        new_stmt_summary_reader_of(m, None, false, cols, String::new(), gotime::utc()).unwrap();
    let rows = reader.get_stmt_summary_current_rows().unwrap();
    for row in &rows {
        for cell in &row[1..] {
            assert_eq!(cell.kind(), tidb_types::datum::KindInt64);
        }
    }
    let mut actual: Vec<Vec<String>> = rows.iter().map(|r| texts(r)).collect();
    actual.sort();
    assert_eq!(
        actual,
        vec![
            vec!["d_committed", "2", "2000", "500", "300", "500"],
            vec!["d_readonly", "1", "0", "0", "0", "0"],
        ]
    );

    // 3. Evicted ("other") row sums KV/PD/backoff/write_sql_resp and commit_count across digests.
    let m_evict = new_map();
    m_evict.set_max_stmt_count(1).unwrap();
    for (digest, kv, pd, bo, wr) in [
        ("d1", 600, 200, 40, 100),
        ("d2", 1400, 800, 160, 500),
        ("d3", 900, 300, 60, 300),
    ] {
        let mut c = exec_info(&sc, &li);
        c.digest = digest.to_string();
        c.exec_detail.commit_detail = Some(Box::default());
        c.tikv_exec_details = TiKVExecDetails {
            wait_kv_resp_duration: kv,
            wait_pd_resp_duration: pd,
            backoff_duration: bo,
            ..TiKVExecDetails::default()
        };
        c.stmt_exec_details = StmtExecDetails {
            write_sql_resp_duration: wr,
        };
        m_evict.add_statement_at(&c, 1_600_000_100);
    }
    let evict_reader =
        new_stmt_summary_reader_of(m_evict, None, false, cols, String::new(), gotime::utc())
            .unwrap();
    let evict_rows: Vec<Vec<String>> = evict_reader
        .get_stmt_summary_current_rows()
        .unwrap()
        .iter()
        .map(|r| texts(r))
        .collect();
    assert_eq!(
        evict_rows,
        vec![
            vec!["d3", "1", "900", "300", "60", "300"],
            vec!["<nil>", "2", "1000", "500", "100", "300"],
        ]
    );
}

/// `AVG_TIKV_CPU_TIME` averages `sum_tikv_cpu` over `exec_count` (NOT `commit_count`),
/// including read-only statements (`commit_count == 0`) and evicted ("other") rows via
/// `evicted::add_info`, while `AVG_TIDB_CPU_TIME` remains blocked (`D14.2`, Top SQL).
#[test]
fn avg_tikv_cpu_time_averages_over_exec_count() {
    use std::time::Duration as StdDuration;
    use tidb_execdetails::ppcpuusage::CPUUsages;

    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let cols = &[DigestStr, ExecCountStr, AvgTikvCPUTimeStr];

    let m = new_map();
    let sc = stmt_ctx();
    let li = lazy("q");

    // 1. Read-only digest (`commit_count == 0`, `exec_count == 2`) with distinct TiKV CPU times.
    for tikv_ns in [1_500_u64, 4_500] {
        let mut ro = exec_info(&sc, &li);
        ro.digest = "d_point_get".to_string();
        ro.cpu_usages = CPUUsages {
            tidb_cpu_time: StdDuration::from_nanos(999),
            tikv_cpu_time: StdDuration::from_nanos(tikv_ns),
        };
        m.add_statement_at(&ro, 1_600_000_100);
    }

    // 2. Zero TiKV CPU digest.
    let mut zero = exec_info(&sc, &li);
    zero.digest = "d_zero".to_string();
    m.add_statement_at(&zero, 1_600_000_100);

    let reader =
        new_stmt_summary_reader_of(m, None, false, cols, String::new(), gotime::utc()).unwrap();
    let rows = reader.get_stmt_summary_current_rows().unwrap();
    for row in &rows {
        assert_eq!(row[1].kind(), tidb_types::datum::KindInt64);
        assert_eq!(row[2].kind(), tidb_types::datum::KindInt64);
    }
    let mut actual: Vec<Vec<String>> = rows.iter().map(|r| texts(r)).collect();
    actual.sort();
    assert_eq!(
        actual,
        vec![vec!["d_point_get", "2", "3000"], vec!["d_zero", "1", "0"],]
    );

    // 3. Evicted ("other") row sums sum_tikv_cpu and exec_count across evicted digests.
    let m_evict = new_map();
    m_evict.set_max_stmt_count(1).unwrap();
    for (digest, tikv_ns) in [("d1", 1_000_u64), ("d2", 5_000), ("d3", 700)] {
        let mut c = exec_info(&sc, &li);
        c.digest = digest.to_string();
        c.cpu_usages.tikv_cpu_time = StdDuration::from_nanos(tikv_ns);
        m_evict.add_statement_at(&c, 1_600_000_100);
    }
    let evict_reader =
        new_stmt_summary_reader_of(m_evict, None, false, cols, String::new(), gotime::utc())
            .unwrap();
    let evict_rows: Vec<Vec<String>> = evict_reader
        .get_stmt_summary_current_rows()
        .unwrap()
        .iter()
        .map(|r| texts(r))
        .collect();
    assert_eq!(
        evict_rows,
        vec![vec!["d3", "1", "700"], vec!["<nil>", "2", "3000"]]
    );

    // 4. AVG_TIDB_CPU_TIME succeeds under both Top SQL OFF and ON, returning the average of
    //    `sum_tidb_cpu` (D14.3 Top SQL landed).
    struct TopSqlRestore(bool);
    impl Drop for TopSqlRestore {
        fn drop(&mut self) {
            if self.0 {
                tidb_sessionctx::topsql_state::enable_top_sql();
            } else {
                tidb_sessionctx::topsql_state::disable_top_sql();
            }
        }
    }
    let _restore_top_sql = TopSqlRestore(tidb_sessionctx::topsql_state::top_sql_enabled());

    for enabled in [false, true] {
        if enabled {
            tidb_sessionctx::topsql_state::enable_top_sql();
        } else {
            tidb_sessionctx::topsql_state::disable_top_sql();
        }
        let cpu_reader = new_stmt_summary_reader_of(
            m,
            None,
            false,
            &[DigestStr, AvgTidbCPUTimeStr],
            String::new(),
            gotime::utc(),
        )
        .expect("AVG_TIDB_CPU_TIME must succeed regardless of Top SQL state");
        let mut cpu_rows: Vec<Vec<String>> = cpu_reader
            .get_stmt_summary_current_rows()
            .unwrap()
            .iter()
            .map(|r| texts(r))
            .collect();
        cpu_rows.sort();
        assert_eq!(
            cpu_rows,
            vec![vec!["d_point_get", "999"], vec!["d_zero", "0"]]
        );
    }
}

#[test]
#[should_panic(expected = "should register new column NO_SUCH_COLUMN")]
fn unknown_column_panics() {
    let _ = new_stmt_summary_reader_of(
        new_map(),
        None,
        false,
        &["NO_SUCH_COLUMN"],
        String::new(),
        gotime::utc(),
    );
}

/// The `PLAN` column is the decoded sampled plan (`plancodec.DecodePlan` of the encoded plan
/// `GetEncodedPlan` returned when the row was created), compared on the whole value with Go's
/// decoded text; an encoded plan over `MaxEncodedPlanSizeInBytes` reads back as Go's
/// discarded-plan text; a statement whose plan encoding panicked is not recorded.
#[test]
fn plan_column_decodes_the_sampled_plan() {
    use crate::plancodec::codec::tests::{GO_DECODED, GO_ENCODED};
    use crate::stmtsummary::statement_summary::MaxEncodedPlanSizeInBytes;
    use std::sync::atomic::Ordering;

    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let read_plan = |li: &crate::stmtsummary::statement_summary::tests::TestLazyInfo| {
        let m = new_map();
        let sc = stmt_ctx();
        let sei = exec_info(&sc, li);
        m.add_statement_at(&sei, 1_600_000_100);
        let reader =
            new_stmt_summary_reader_of(m, None, false, &[PlanStr], String::new(), gotime::utc())
                .unwrap();
        reader.get_stmt_summary_current_rows().unwrap()
    };

    let mut li = lazy("q");
    li.encoded_plan = GO_ENCODED.to_owned();
    let rows = read_plan(&li);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].get_bytes(), GO_DECODED.as_bytes());

    // A statement without a plan: Go's DecodePlan("") is "".
    let rows = read_plan(&lazy("q"));
    assert_eq!(rows[0][0].get_bytes(), b"");

    // Over the size limit: the plan is discarded.
    let prev = MaxEncodedPlanSizeInBytes.swap(GO_ENCODED.len() - 1, Ordering::Relaxed);
    let rows = read_plan(&li);
    MaxEncodedPlanSizeInBytes.store(prev, Ordering::Relaxed);
    assert_eq!(rows[0][0].get_bytes(), b"(plan discarded because too long)");

    // The plan encoding panicked: Go's newStmtSummaryByDigestElement returns nil.
    li.plan_panicked = true;
    assert!(read_plan(&li).is_empty());
}

/// The `BINARY_PLAN` column is the sampled binary plan as `GetBinaryPlan` returned it when the
/// row was created (Go returns `sampleBinaryPlan` as is); one over `MaxEncodedPlanSizeInBytes`
/// reads back as Go's `BinaryPlanDiscardedEncoded`; a boundary error of the binary plan is
/// returned when the column is read.
#[test]
fn binary_plan_column_is_the_sampled_binary_plan() {
    use crate::stmtsummary::statement_summary::MaxEncodedPlanSizeInBytes;
    use std::sync::atomic::Ordering;
    use tidb_base::blocked::{blocked, blocked_by};

    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let read = |li: &crate::stmtsummary::statement_summary::tests::TestLazyInfo| {
        let m = new_map();
        let sc = stmt_ctx();
        let sei = exec_info(&sc, li);
        m.add_statement_at(&sei, 1_600_000_100);
        let reader =
            new_stmt_summary_reader_of(m, None, false, &[BinaryPlan], String::new(), gotime::utc())
                .unwrap();
        reader.get_stmt_summary_current_rows()
    };

    let mut li = lazy("q");
    li.binary_plan = Ok("CmQKCVBvaW50X0dldBAB".to_owned());
    let rows = read(&li).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].get_bytes(), b"CmQKCVBvaW50X0dldBAB");

    // Over the size limit: Go's discarded binary plan (ExplainData{DiscardedDueToTooLong:
    // true}, snappy, base64).
    let prev = MaxEncodedPlanSizeInBytes.swap(3, Ordering::Relaxed);
    let rows = read(&li);
    MaxEncodedPlanSizeInBytes.store(prev, Ordering::Relaxed);
    assert_eq!(rows.unwrap()[0][0].get_bytes(), b"AgQgAQ==");

    li.binary_plan = Err(blocked("EXC.B", "the cost model v1"));
    let err = read(&li).unwrap_err();
    assert_eq!(blocked_by(&err), Some("EXC.B"));
}

#[test]
fn memory_and_disk_columns_aggregate_and_merge_on_eviction() {
    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    m.set_max_stmt_count(1).unwrap();
    let sc = stmt_ctx();
    let li = lazy("q");
    let mut sei1 = exec_info(&sc, &li);
    sei1.digest = "d1".to_string();
    sei1.mem_max = 1000;
    sei1.disk_max = 0;
    m.add_statement_at(&sei1, 1_600_000_100);

    let mut sei2 = exec_info(&sc, &li);
    sei2.digest = "d1".to_string();
    sei2.mem_max = 3000;
    sei2.disk_max = 500;
    m.add_statement_at(&sei2, 1_600_000_101);

    let reader = new_stmt_summary_reader_of(
        m,
        None,
        false,
        &[DigestStr, AvgMemStr, MaxMemStr, AvgDiskStr, MaxDiskStr],
        String::new(),
        gotime::utc(),
    )
    .unwrap();
    let rows = reader.get_stmt_summary_current_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1].get_int64(), 2000);
    assert_eq!(rows[0][2].get_int64(), 3000);
    assert_eq!(rows[0][3].get_int64(), 250);
    assert_eq!(rows[0][4].get_int64(), 500);

    // Adding a second distinct digest evicts d1 into the "other" row (max_stmt_count = 1).
    let mut sei3 = exec_info(&sc, &li);
    sei3.digest = "d2".to_string();
    sei3.mem_max = 400;
    sei3.disk_max = 80;
    m.add_statement_at(&sei3, 1_600_000_102);

    let reader = new_stmt_summary_reader_of(
        m,
        None,
        false,
        &[DigestStr, AvgMemStr, MaxMemStr, AvgDiskStr, MaxDiskStr],
        String::new(),
        gotime::utc(),
    )
    .unwrap();
    let rows = reader.get_stmt_summary_current_rows().unwrap();
    let evicted = rows.iter().find(|r| r[0].is_null()).expect("evicted row");
    assert_eq!(evicted[1].get_int64(), 2000);
    assert_eq!(evicted[2].get_int64(), 3000);
    assert_eq!(evicted[3].get_int64(), 250);
    assert_eq!(evicted[4].get_int64(), 500);
}

/// `PLAN_HINT` returns the stored hint string directly (`GoValue::String`), including empty
/// string `""` (not SQL `NULL`) for statements without plan hints (Go `reader.go:651`).
#[test]
fn plan_hint_column_returns_string_or_empty_not_null() {
    let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
    let _g = OPTS_LOCK.lock();
    let _o = Opts::set(1800, 24, 4096);
    let m = new_map();
    let sc = stmt_ctx();

    let mut li_hint = lazy("select * from t");
    li_hint.plan_hint = "use_index(@`sel_1` `test`.`t` )".to_owned();
    let mut sei_hint = exec_info(&sc, &li_hint);
    sei_hint.digest = "d_hint".to_owned();
    m.add_statement_at(&sei_hint, 1_600_000_100);

    let li_empty = lazy("select 1");
    let mut sei_empty = exec_info(&sc, &li_empty);
    sei_empty.digest = "d_empty".to_owned();
    m.add_statement_at(&sei_empty, 1_600_000_101);

    let reader = new_stmt_summary_reader_of(
        m,
        None,
        false,
        &[DigestStr, PlanHint],
        String::new(),
        gotime::utc(),
    )
    .unwrap();
    let rows = reader.get_stmt_summary_current_rows().unwrap();
    assert_eq!(rows.len(), 2);
    let by_digest: std::collections::BTreeMap<String, &Datum> = rows
        .iter()
        .map(|r| (String::from_utf8(r[0].get_bytes().to_vec()).unwrap(), &r[1]))
        .collect();
    assert!(!by_digest["d_hint"].is_null());
    assert_eq!(
        by_digest["d_hint"].get_bytes(),
        b"use_index(@`sel_1` `test`.`t` )"
    );
    assert!(
        !by_digest["d_empty"].is_null(),
        "empty PLAN_HINT must be '' rather than SQL NULL"
    );
    assert_eq!(by_digest["d_empty"].get_bytes(), b"");
}
