use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use flate2::Compression;
use flate2::write::GzEncoder;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql;
use tidb_execdetails::execdetails::{RuntimeStats, TpSlowQueryRuntimeStat};
use tidb_infoschema::memtables::{TABLE_NAME_TO_COLUMNS, TableSlowQuery, build_table_meta};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_observe::plancodec::codec::encode_plan_node;
use tidb_observe::plancodec::id::TypeTableReader;
use tidb_parser::auth::UserIdentity;
use tidb_sessionctx::stmtctx::new_stmt_ctx;
use tidb_types::datum::Datum;
use tidb_types::fsp::MaxFsp;
use tidb_types::time::{from_go_time, new_time};

use super::*;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("tidb-rs-{prefix}-{}-{id}", std::process::id()));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn test_exec_ctx() -> ExecCtx {
    ExecCtx::new(Arc::new(new_stmt_ctx()))
}

#[test]
fn parse_time_supports_rfc3339_and_legacy_format() {
    let t1 = parse_time("2024-03-15T10:20:30.123456789+09:00").expect("rfc3339nano");
    let t1_utc = t1.in_loc(&gotime::utc());
    assert_eq!(t1_utc.date(), (2024, 3, 15));
    assert_eq!(t1_utc.clock(), (1, 20, 30));
    assert_eq!(t1_utc.nanosecond(), 123_456_789);

    let t2 = parse_time("2019-04-28-07:24:04.500000 -0700").expect("old format with frac");
    let t2_utc = t2.in_loc(&gotime::utc());
    assert_eq!(t2_utc.date(), (2019, 4, 28));
    assert_eq!(t2_utc.clock(), (14, 24, 4));
    assert_eq!(t2_utc.nanosecond(), 500_000_000);

    let t3 = parse_time("2019-04-28-07:24:04 +0000").expect("old format without frac");
    assert_eq!(t3.in_loc(&gotime::utc()).clock(), (7, 24, 4));

    // Legacy Go `time.Parse` edge cases: 1-digit hour, >9 fractional digits (first 9 kept),
    // `+2400` and `+0060` offsets, and exact Go `ParseError` wording.
    let t4 = parse_time("2020-01-02-3:04:05 +0000").expect("1-digit hour");
    assert_eq!(t4.in_loc(&gotime::utc()).clock(), (3, 4, 5));

    let t5 = parse_time("2020-01-02-03:04:05.123456789999 +0000").expect(">9 frac digits");
    assert_eq!(t5.in_loc(&gotime::utc()).nanosecond(), 123_456_789);

    let t6 = parse_time("2020-01-02-03:04:05 +2400").expect("+2400 offset");
    assert_eq!(t6.in_loc(&gotime::utc()).date(), (2020, 1, 1));
    assert_eq!(t6.in_loc(&gotime::utc()).clock(), (3, 4, 5));

    let t7 = parse_time("2020-01-02-03:04:05 +0060").expect("+0060 offset");
    assert_eq!(t7.in_loc(&gotime::utc()).clock(), (2, 4, 5));

    let err_t = parse_time("2020-01-02T00:00:00").unwrap_err();
    assert_eq!(
        err_t.to_string(),
        r#"string "2020-01-02T00:00:00" doesn't has a prefix that matches format "2006-01-02T15:04:05.999999999Z07:00", err: parsing time "2020-01-02T00:00:00" as "2006-01-02-15:04:05.999999999 -0700": cannot parse "T00:00:00" as "-""#
    );

    let err = parse_time("not-a-timestamp").unwrap_err();
    assert!(
        err.to_string()
            .contains("doesn't has a prefix that matches format"),
        "unexpected error text: {err}"
    );
    assert!(parse_time("2024-02-30-07:24:04 +0000").is_err());
    assert!(parse_time("2020-01-02-03:04:05.123.456 +0000").is_err());
}

#[test]
fn bracket_matching_and_split_by_colon() {
    assert_eq!(find_matched_right_bracket("{a: {b: 1}} rest", 0), Some(10));
    assert_eq!(find_matched_right_bracket("[1, [2, 3]]", 0), Some(10));
    assert_eq!(find_matched_right_bracket("{unclosed", 0), None);
    assert_eq!(find_matched_right_bracket("{a: 1}x", 0), None);

    let (fields, values) = split_by_colon(
        "Query_time: 0.125 Stats: t1:123,t2:456 Backoff_types: [txnLock, tikvRPC] Empty: Next: 42",
    );
    assert_eq!(
        fields,
        vec!["Query_time", "Stats", "Backoff_types", "Empty", "Next"]
    );
    assert_eq!(
        values,
        vec!["0.125", "t1:123,t2:456", "[txnLock, tikvRPC]", "", "42"]
    );

    let (fields, values) = split_by_colon("Key: ");
    assert_eq!(fields, vec!["Key"]);
    assert_eq!(values, vec![""]);

    let (fields, values) = split_by_colon("Bad: {unclosed");
    assert!(fields.is_empty());
    assert!(values.is_empty());

    // Regression (#1344 review): `SET tidb_session_alias='x y:中'` writes `# Session_alias: x y:中`.
    // Go's byte slicing advances `current += 2` into the middle of `中` without panicking, yielding
    // `Session_alias="x"` and stray unknown field `y`.
    let (fields, values) = split_by_colon("Session_alias: x y:中");
    assert_eq!(fields, vec!["Session_alias", "y"]);
    assert_eq!(values[0], "x");
    assert_eq!(values.len(), 2);
}

#[test]
fn user_host_plan_and_task_helpers() {
    assert_eq!(parse_user_or_host_value("root[root] "), "root");
    assert_eq!(
        parse_user_or_host_value(" localhost [127.0.0.1]"),
        "localhost"
    );

    let mut raw = String::new();
    encode_plan_node(
        0,
        "1",
        TypeTableReader,
        1.0,
        "root",
        "data:TableFullScan_5",
        "",
        "",
        "",
        "",
        &mut raw,
    );
    let encoded = tidb_observe::plancodec::codec::compress(raw.as_bytes());
    let wrapped = format!("{SlowLogPlanPrefix}{encoded}{SlowLogPlanSuffix}");
    let decoded = parse_plan(&wrapped);
    assert!(decoded.contains("TableReader_1"), "decoded: {decoded}");
    assert_eq!(parse_plan("short"), "short");

    let blocks = vec![
        vec!["b1".to_owned()],
        vec!["b2".to_owned()],
        vec!["b3".to_owned()],
        vec!["b4".to_owned()],
    ];
    let tasks = decompose_to_slow_log_tasks(blocks, 2);
    assert_eq!(tasks, vec![vec!["b4", "b3", "b2"], vec!["b1"]]);

    assert_eq!(
        get_line_index(
            LogOffset {
                offset: 10,
                length: 0
            },
            0
        ),
        1
    );
    assert_eq!(
        get_line_index(
            LogOffset {
                offset: 10,
                length: 5
            },
            2
        ),
        13
    );
    assert_eq!(calculate_log_size(&["abc".to_owned(), "de".to_owned()]), 5);
}

#[test]
fn all_slow_query_table_columns_have_factories_and_parse_values() {
    let (_, col_defs) = TABLE_NAME_TO_COLUMNS
        .iter()
        .find(|(name, _)| *name == TableSlowQuery)
        .expect("SLOW_QUERY columns");
    let tbl = build_table_meta(TableSlowQuery, col_defs);
    for (idx, col) in tbl.columns.iter().flatten().enumerate() {
        let factory = get_column_value_factory_by_name(&col.name.o, idx)
            .expect("factory lookup")
            .unwrap_or_else(|| panic!("missing factory for SLOW_QUERY column {}", col.name.o));
        // Spot-check that unknown column names return None (e.g. `# Blocked_fields:`).
        assert!(
            get_column_value_factory_by_name("Blocked_fields", 0)
                .unwrap()
                .is_none()
        );
        let _ = factory;
    }

    let tokyo = gotime::fixed_zone("Asia/Tokyo", 9 * 3600);
    let mut row = vec![Datum::default(); 8];

    let f_time = get_column_value_factory_by_name(SlowLogTimeStr, 0)
        .unwrap()
        .unwrap();
    assert!(f_time(&mut row, "2024-06-01T00:00:01.250000Z", &tokyo, None).unwrap());
    assert_eq!(
        row[0].get_mysql_time().string(),
        b"2024-06-01 09:00:01.250000"
    );

    let f_backoff = get_column_value_factory_by_name(SlowLogBackoffDetail, 1)
        .unwrap()
        .unwrap();
    assert!(f_backoff(&mut row, "Cop_backoff_txnLock: 0.05", &tokyo, None).unwrap());
    assert!(f_backoff(&mut row, "Cop_backoff_tikvRPC: 0.02", &tokyo, None).unwrap());
    assert_eq!(
        row[1].get_string(),
        b"Cop_backoff_txnLock: 0.05 Cop_backoff_tikvRPC: 0.02"
    );

    let f_bin_plan = get_column_value_factory_by_name(SlowLogBinaryPlan, 2)
        .unwrap()
        .unwrap();
    assert!(f_bin_plan(&mut row, "tidb_decode_binary_plan('PAYLOAD')", &tokyo, None).unwrap());
    assert_eq!(row[2].get_string(), b"PAYLOAD");

    let f_u64 = get_column_value_factory_by_name(SlowLogConnIDStr, 3)
        .unwrap()
        .unwrap();
    assert!(f_u64(&mut row, "42", &tokyo, None).unwrap());
    assert_eq!(row[3].get_uint64(), 42);
    assert!(f_u64(&mut row, "bad", &tokyo, None).is_err());

    let f_f64 = get_column_value_factory_by_name(SlowLogQueryTimeStr, 4)
        .unwrap()
        .unwrap();
    assert!(f_f64(&mut row, "1.25", &tokyo, None).unwrap());
    assert!((row[4].get_float64() - 1.25).abs() < 1e-9);

    let f_bool = get_column_value_factory_by_name(SlowLogSucc, 5)
        .unwrap()
        .unwrap();
    assert!(f_bool(&mut row, "TRUE", &tokyo, None).unwrap());
    assert_eq!(row[5].get_int64(), 1);
    assert!(f_bool(&mut row, "0", &tokyo, None).unwrap());
    assert_eq!(row[5].get_int64(), 0);

    let f_json = get_column_value_factory_by_name(SlowLogSessionConnectAttrs, 6)
        .unwrap()
        .unwrap();
    assert!(f_json(&mut row, r#"{"_client_name":"mysql"}"#, &tokyo, None).unwrap());
    assert_eq!(
        row[6].get_mysql_json().to_string(),
        r#"{"_client_name": "mysql"}"#
    );

    let f_inst = get_instance_column_value_factory("127.0.0.1:10080".to_owned(), 7);
    f_inst(&mut row);
    assert_eq!(row[7].get_string(), b"127.0.0.1:10080");
    assert!(calculate_datums_size(&[row]) > 0);
}

#[test]
fn checker_privilege_and_time_ranges() {
    let start = new_time(
        from_go_time(&parse_time("2024-06-01T00:00:01Z").unwrap()),
        mysql::TypeDatetime,
        MaxFsp,
    );
    let end = new_time(
        from_go_time(&parse_time("2024-06-01T00:00:10Z").unwrap()),
        mysql::TypeDatetime,
        MaxFsp,
    );
    let checker = SlowLogChecker {
        has_process_priv: false,
        user: Some(UserIdentity {
            username: "alice".to_owned(),
            hostname: "%".to_owned(),
            ..UserIdentity::default()
        }),
        enable_time_check: true,
        time_ranges: vec![SlowLogTimeRange {
            start_time: start,
            end_time: end,
        }],
    };
    assert!(checker.has_privilege("alice"));
    assert!(!checker.has_privilege("bob"));
    assert!(checker.is_time_valid(&start));
    assert!(checker.is_time_valid(&end));
    let outside = new_time(
        from_go_time(&parse_time("2024-06-01T00:00:11Z").unwrap()),
        mysql::TypeDatetime,
        MaxFsp,
    );
    assert!(!checker.is_time_valid(&outside));
}

#[test]
fn read_last_lines_handles_large_crlf_file() {
    let dir = TempDir::new("slow-query-tail");
    let path = dir.path().join("tail.log");
    {
        let mut f = File::create(&path).unwrap();
        for i in 0..200 {
            write!(f, "# line {i:04}: {}\r\n", "x".repeat(40)).unwrap();
        }
        write!(f, "# Time: 2024-05-01T12:00:00Z\r\nselect 1;\r\n").unwrap();
    }
    let mut f = File::open(&path).unwrap();
    let len = f.metadata().unwrap().len() as i64;
    let cancel = CancelFlag::default();
    let killer = SqlKiller::new();
    let (lines, read_bytes) = read_last_lines(&cancel, &killer, &mut f, len).unwrap();
    assert!(read_bytes > 0);
    assert!(
        lines.iter().any(|l| l == "# Time: 2024-05-01T12:00:00Z"),
        "lines: {lines:?}"
    );
}

#[tokio::test]
async fn get_all_files_discovers_sorts_prunes_plain_and_gzip_and_warns_on_malformed() {
    let dir = TempDir::new("slow-query-files");
    let base_path = dir.path().join("tidb-slow.log");
    let gz_old = dir.path().join("tidb-slow-2024-06-01T00-00-00.log.gz");
    let gz_empty = dir.path().join("tidb-slow-empty.log.gz");
    let plain_mid = dir.path().join("tidb-slow-2024-06-01T01-00-00.log");
    let empty_eof = dir.path().join("tidb-slow-empty.log");
    let malformed = dir.path().join("tidb-slow-malformed.log");
    let unrelated = dir.path().join("other.log");

    {
        let f = File::create(&gz_old).unwrap();
        let mut enc = GzEncoder::new(f, Compression::default());
        write!(enc, "# Time: 2024-06-01T00:00:01Z\nselect 1;\n").unwrap();
        enc.finish().unwrap();
    }
    // Empty `.gz` file returns EOF (no warning), matching Go `gzip.NewReader`.
    std::fs::write(&gz_empty, b"").unwrap();
    std::fs::write(
        &plain_mid,
        "# Time: 2024-06-01T01:00:01Z\nselect 2;\n# Time: 2024-06-01T01:30:00Z\nselect 3;\n",
    )
    .unwrap();
    std::fs::write(&base_path, "# Time: 2024-06-01T02:00:01Z\nselect 4;\n").unwrap();
    // <128 lines without `# Time:` hits EOF, which Go ignores without warning.
    std::fs::write(&empty_eof, "no time header here\n").unwrap();
    // >=128 lines without `# Time:` reports "malform slow query file" warning.
    std::fs::write(&malformed, "no time header here\n".repeat(130)).unwrap();
    std::fs::write(&unrelated, "# Time: 2024-06-01T00:00:00Z\nselect 0;\n").unwrap();

    let ctx = test_exec_ctx();
    let stmt_ctx = Arc::new(new_stmt_ctx());
    let stats = Arc::new(SlowQueryRuntimeStats::default());
    let files = get_all_files(
        &ctx,
        &base_path.to_string_lossy(),
        gotime::utc(),
        Arc::clone(&stmt_ctx),
        SlowLogChecker::default(),
        Arc::clone(&stats),
        CancelFlag::default(),
    )
    .await
    .unwrap();
    let names: Vec<_> = files
        .iter()
        .map(|f| f.path().file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        names,
        vec![
            "tidb-slow-2024-06-01T00-00-00.log.gz",
            "tidb-slow-2024-06-01T01-00-00.log",
            "tidb-slow.log",
        ]
    );
    assert_eq!(stats.total_file_num.load(Ordering::Relaxed), 6);
    assert_eq!(stmt_ctx.warning_count(), 1);

    // Prune to [01:15:00, 01:45:00]: drops both gz_old (via next file start 01:00:01) and base_path (02:00:01).
    let start_t = new_time(
        from_go_time(&parse_time("2024-06-01T01:15:00Z").unwrap()),
        mysql::TypeDatetime,
        MaxFsp,
    );
    let end_t = new_time(
        from_go_time(&parse_time("2024-06-01T01:45:00Z").unwrap()),
        mysql::TypeDatetime,
        MaxFsp,
    );
    let checker = SlowLogChecker {
        enable_time_check: true,
        time_ranges: vec![SlowLogTimeRange {
            start_time: start_t,
            end_time: end_t,
        }],
        ..Default::default()
    };
    let pruned = get_all_files(
        &ctx,
        &base_path.to_string_lossy(),
        gotime::utc(),
        Arc::new(new_stmt_ctx()),
        checker,
        Arc::new(SlowQueryRuntimeStats::default()),
        CancelFlag::default(),
    )
    .await
    .unwrap();
    assert_eq!(pruned.len(), 1);
    assert_eq!(
        pruned[0].path().file_name().unwrap().to_string_lossy(),
        "tidb-slow-2024-06-01T01-00-00.log"
    );

    // Verify RuntimeStats String/Merge/Clone/Tp.
    assert_eq!(stats.tp(), TpSlowQueryRuntimeStat);
    let mut merged = SlowQueryRuntimeStats::default();
    merged.merge(stats.clone_stats().as_ref());
    assert_eq!(merged.total_file_num.load(Ordering::Relaxed), 6);
    assert!(merged.string().contains("total_file: 6"));

    // Go v8.5.8 `filepath.Join` cleaning parity (#1345): uncleaned paths such as
    // `/..././tidb-slow.log` or `/.../sub/../sub/tidb-slow.log` clean to a path that does not
    // share the uncleaned prefix and therefore match 0 files, matching Go v8.5.8.
    let sub_dir = dir.path().join("sqrev");
    std::fs::create_dir_all(&sub_dir).unwrap();
    std::fs::write(
        sub_dir.join("tidb-slow.log"),
        "# Time: 2024-06-01T02:00:01Z\nselect 1;\n",
    )
    .unwrap();
    let clean_abs = sub_dir.join("tidb-slow.log").to_string_lossy().into_owned();
    let dot_abs = format!("{}/./tidb-slow.log", sub_dir.display());
    let dotdot_abs = format!("{}/sqrev/../sqrev/tidb-slow.log", dir.path().display());
    for (path, expected_len) in [
        (&clean_abs, 1usize),
        (&dot_abs, 0usize),
        (&dotdot_abs, 0usize),
    ] {
        let matched = get_all_files(
            &ctx,
            path,
            gotime::utc(),
            Arc::new(new_stmt_ctx()),
            SlowLogChecker::default(),
            Arc::new(SlowQueryRuntimeStats::default()),
            CancelFlag::default(),
        )
        .await
        .unwrap();
        assert_eq!(matched.len(), expected_len, "path={path}");
    }
}

#[test]
fn open_log_reader_gz_header_errors_match_go() {
    let dir = TempDir::new("gz_hdr");
    let empty_path = dir.path().join("empty.gz");
    std::fs::write(&empty_path, b"").unwrap();
    let err = open_log_reader(LogFile {
        file: File::open(&empty_path).unwrap(),
        path: empty_path,
        start: MysqlTime::default(),
        compressed: true,
    })
    .err()
    .expect("0-byte .gz must return EOF");
    assert_eq!(err.to_string(), "EOF");

    let short_path = dir.path().join("short.gz");
    std::fs::write(&short_path, b"notgz").unwrap();
    let err = open_log_reader(LogFile {
        file: File::open(&short_path).unwrap(),
        path: short_path,
        start: MysqlTime::default(),
        compressed: true,
    })
    .err()
    .expect("<10-byte non-gzip .gz must return unexpected EOF");
    assert_eq!(err.to_string(), "unexpected EOF");

    let bad_path = dir.path().join("bad.gz");
    std::fs::write(&bad_path, b"not a valid gzip stream header").unwrap();
    let err = open_log_reader(LogFile {
        file: File::open(&bad_path).unwrap(),
        path: bad_path,
        start: MysqlTime::default(),
        compressed: true,
    })
    .err()
    .expect(">=10-byte non-gzip .gz must return gzip: invalid header");
    assert_eq!(err.to_string(), "gzip: invalid header");
}

fn slow_query_table_and_cols(
    names: &[&str],
    cluster: bool,
) -> (Arc<TableInfo>, Vec<Arc<ColumnInfo>>) {
    let tbl_name = if cluster {
        tidb_infoschema::cluster::ClusterTableSlowLog
    } else {
        TableSlowQuery
    };
    let (_, col_defs) = TABLE_NAME_TO_COLUMNS
        .iter()
        .find(|(name, _)| *name == tbl_name)
        .expect("SLOW_QUERY table columns");
    let tbl = Arc::new(build_table_meta(tbl_name, col_defs));
    let cols = names
        .iter()
        .map(|want| {
            Arc::clone(
                tbl.columns
                    .iter()
                    .flatten()
                    .find(|c| c.name.o == *want)
                    .unwrap_or_else(|| panic!("missing column {want}")),
            )
        })
        .collect();
    (tbl, cols)
}

#[tokio::test]
async fn slow_query_retriever_streams_asc_gzip_and_plain_with_instance_warnings_and_mem_tracker() {
    let dir = TempDir::new("slow-query-retriever-asc");
    let gz_old = dir.path().join("tidb-slow-2024-06-01T00-00-00.log.gz");
    let plain_cur = dir.path().join("tidb-slow.log");

    {
        let f = File::create(&gz_old).unwrap();
        let mut enc = GzEncoder::new(f, Compression::default());
        enc.write_all(
            concat!(
                "# Time: 2024-06-01T00:00:01.000000Z\n",
                "# User@Host: root[root] @ localhost [127.0.0.1]\n",
                "# Conn_ID: 7\n",
                "# Query_time: 0.5\n",
                "# DB: appdb\n",
                "# Prev_stmt: select 0\n",
                "# Cop_backoff_txnLock: 0.01\n",
                "# Warnings: [{\"Level\":\"Warning\",\"Code\":1292}]\n",
                "# Session_connect_attrs: {\"_client_name\":\"mysql\"}\n",
                "use appdb;\n",
                "select 1;\n",
            )
            .as_bytes(),
        )
        .unwrap();
        enc.finish().unwrap();
    }
    std::fs::write(
        &plain_cur,
        concat!(
            "# Time: 2024-06-01T00:00:05.000000Z\n",
            "# User@Host: alice[alice] @ 10.0.0.1 [10.0.0.1]\n",
            "# Conn_ID: not_a_uint\n",
            "# Query_time: 1.25\n",
            "select 2;\n",
        ),
    )
    .unwrap();

    let (tbl, cols) = slow_query_table_and_cols(
        &[
            tidb_infoschema::metadef::ClusterTableInstanceColumnName,
            SlowLogTimeStr,
            SlowLogUserStr,
            SlowLogHostStr,
            SlowLogConnIDStr,
            SlowLogDBStr,
            SlowLogPrevStmt,
            SlowLogBackoffDetail,
            SlowLogWarnings,
            SlowLogSessionConnectAttrs,
            SlowLogQuerySQLStr,
        ],
        true,
    );
    let stmt_ctx = Arc::new(new_stmt_ctx());
    let tracker = tidb_memory::tracker::new_tracker(1, -1);
    let session = SlowQuerySessionInput {
        has_process_priv: true,
        user: None,
        tz: gotime::utc(),
        slow_query_file: plain_cur.to_string_lossy().into_owned(),
        concurrency: 2,
        stmt_ctx: Arc::clone(&stmt_ctx),
        instance_addr: Some("127.0.0.1:10080".to_owned()),
        mem_tracker: Some(Arc::clone(&tracker)),
    };
    let mut retriever =
        SlowQueryRetriever::new(tbl, cols, SlowQueryExtractInput::default(), session);
    let ctx = ExecCtx::new(Arc::clone(&stmt_ctx));

    let mut all_rows = Vec::new();
    loop {
        let batch = retriever.retrieve(&ctx).await.unwrap();
        if batch.is_empty() {
            break;
        }
        all_rows.extend(batch);
    }
    retriever.close().await.unwrap();

    assert_eq!(all_rows.len(), 2);
    assert_eq!(all_rows[0][0].get_string(), b"127.0.0.1:10080");
    assert_eq!(all_rows[0][2].get_string(), b"root");
    assert_eq!(all_rows[0][3].get_string(), b"localhost");
    assert_eq!(all_rows[0][4].get_uint64(), 7);
    assert_eq!(all_rows[0][5].get_string(), b"appdb");
    assert_eq!(all_rows[0][6].get_string(), b"select 0");
    assert_eq!(all_rows[0][7].get_string(), b"Cop_backoff_txnLock: 0.01");
    assert_eq!(all_rows[0][10].get_string(), b"select 1;");

    assert_eq!(all_rows[1][0].get_string(), b"127.0.0.1:10080");
    assert_eq!(all_rows[1][2].get_string(), b"alice");
    assert_eq!(all_rows[1][4].get_uint64(), 0); // zero default after bad Conn_ID warning
    assert_eq!(all_rows[1][10].get_string(), b"select 2;");

    assert_eq!(stmt_ctx.warning_count(), 1);
    assert_eq!(tracker.bytes_consumed(), 0);
    let stats = retriever.get_runtime_stats().expect("runtime stats");
    let stats_str = stats.string();
    assert!(stats_str.contains("total_file: 2"), "{stats_str}");
    assert!(stats_str.contains("read_file: 2"), "{stats_str}");
}

#[tokio::test]
async fn slow_query_retriever_desc_reverses_blocks_and_recovers_split_record() {
    let dir = TempDir::new("slow-query-retriever-desc");
    let older = dir.path().join("tidb-slow-2024-06-01T00-00-00.log");
    let newer = dir.path().join("tidb-slow.log");

    // Older file has 2 full records + the header of a 3rd record split across rotation into `newer`.
    std::fs::write(
        &older,
        concat!(
            "# Time: 2024-06-01T00:00:01Z\n",
            "select 1;\n",
            "# Time: 2024-06-01T00:00:02Z\n",
            "select 2;\n",
            "# Time: 2024-06-01T00:00:03Z\n",
            "# DB: splitdb\n",
        ),
    )
    .unwrap();
    // Newer file starts with the continuation SQL line of record 3, followed by record 4.
    std::fs::write(
        &newer,
        concat!(
            "select 3;\n",
            "# Time: 2024-06-01T00:00:04Z\n",
            "select 4;\n",
        ),
    )
    .unwrap();

    let (tbl, cols) = slow_query_table_and_cols(&[SlowLogDBStr, SlowLogQuerySQLStr], false);
    let stmt_ctx = Arc::new(new_stmt_ctx());
    let session = SlowQuerySessionInput {
        has_process_priv: true,
        user: None,
        tz: gotime::utc(),
        slow_query_file: newer.to_string_lossy().into_owned(),
        concurrency: 2,
        stmt_ctx: Arc::clone(&stmt_ctx),
        instance_addr: None,
        mem_tracker: None,
    };
    let extract = SlowQueryExtractInput {
        desc: true,
        ..Default::default()
    };
    let mut retriever = SlowQueryRetriever::new(tbl, cols, extract, session);
    let ctx = ExecCtx::new(Arc::clone(&stmt_ctx));

    let mut sqls = Vec::new();
    let mut split_db = String::new();
    loop {
        let batch = retriever.retrieve(&ctx).await.unwrap();
        if batch.is_empty() {
            break;
        }
        for row in batch {
            let sql = String::from_utf8_lossy(row[1].get_string()).into_owned();
            if sql == "select 3;" {
                split_db = String::from_utf8_lossy(row[0].get_string()).into_owned();
            }
            sqls.push(sql);
        }
    }
    retriever.close().await.unwrap();

    assert_eq!(
        sqls,
        vec!["select 4;", "select 3;", "select 2;", "select 1;"]
    );
    assert_eq!(split_db, "splitdb");
}

#[tokio::test]
async fn slow_query_retriever_enforces_time_filter_when_time_pruned_and_process_priv() {
    let dir = TempDir::new("slow-query-retriever-priv");
    let log_path = dir.path().join("tidb-slow.log");
    std::fs::write(
        &log_path,
        concat!(
            "# Time: 2024-06-01T00:00:01Z\n",
            "# User@Host: alice[alice] @ localhost []\n",
            "select 'early_alice';\n",
            "# Time: 2024-06-01T01:00:00Z\n",
            "# User@Host: alice[alice] @ localhost []\n",
            "select 'in_range_alice';\n",
            "# Time: 2024-06-01T01:05:00Z\n",
            "# User@Host: bob[bob] @ localhost []\n",
            "select 'in_range_bob';\n",
            "# Time: 2024-06-01T02:00:00Z\n",
            "# User@Host: alice[alice] @ localhost []\n",
            "select 'late_alice';\n",
        ),
    )
    .unwrap();

    // Only request `Query` column (`Time` and `User` are pruned — Go issue #34320).
    let (tbl, cols) = slow_query_table_and_cols(&[SlowLogQuerySQLStr], false);
    let stmt_ctx = Arc::new(new_stmt_ctx());
    let session = SlowQuerySessionInput {
        has_process_priv: false,
        user: Some(UserIdentity {
            username: "alice".to_owned(),
            hostname: "%".to_owned(),
            ..UserIdentity::default()
        }),
        tz: gotime::utc(),
        slow_query_file: log_path.to_string_lossy().into_owned(),
        concurrency: 2,
        stmt_ctx: Arc::clone(&stmt_ctx),
        instance_addr: None,
        mem_tracker: None,
    };
    let extract = SlowQueryExtractInput {
        enable: true,
        time_ranges: vec![(
            parse_time("2024-06-01T00:30:00Z").unwrap(),
            parse_time("2024-06-01T01:30:00Z").unwrap(),
        )],
        ..Default::default()
    };
    let mut retriever = SlowQueryRetriever::new(tbl, cols, extract, session);
    let ctx = ExecCtx::new(Arc::clone(&stmt_ctx));

    let mut sqls = Vec::new();
    loop {
        let batch = retriever.retrieve(&ctx).await.unwrap();
        if batch.is_empty() {
            break;
        }
        for row in batch {
            sqls.push(String::from_utf8_lossy(row[0].get_string()).into_owned());
        }
    }
    retriever.close().await.unwrap();
    assert_eq!(sqls, vec!["select 'in_range_alice';"]);
}

#[tokio::test]
async fn slow_query_retriever_respects_sql_killer_cancellation() {
    let dir = TempDir::new("slow-query-retriever-kill");
    let log_path = dir.path().join("tidb-slow.log");
    std::fs::write(&log_path, "# Time: 2024-06-01T00:00:01Z\nselect 1;\n").unwrap();

    let (tbl, cols) = slow_query_table_and_cols(&[SlowLogQuerySQLStr], false);
    let stmt_ctx = Arc::new(new_stmt_ctx());
    let session = SlowQuerySessionInput {
        has_process_priv: true,
        user: None,
        tz: gotime::utc(),
        slow_query_file: log_path.to_string_lossy().into_owned(),
        concurrency: 1,
        stmt_ctx: Arc::clone(&stmt_ctx),
        instance_addr: None,
        mem_tracker: None,
    };
    let mut retriever =
        SlowQueryRetriever::new(tbl, cols, SlowQueryExtractInput::default(), session);
    let ctx = ExecCtx::new(Arc::clone(&stmt_ctx));
    ctx.killer
        .send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
    ctx.cancel.notify();

    let err = retriever
        .retrieve(&ctx)
        .await
        .expect_err("killed query must return ErrQueryInterrupted");
    assert!(
        tidb_base::dbterror::exeerrors::ErrQueryInterrupted.equal(&err),
        "unexpected error: {err}"
    );
    retriever.close().await.unwrap();
}
