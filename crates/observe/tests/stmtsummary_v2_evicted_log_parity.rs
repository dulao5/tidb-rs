//! Whole-line WARN log & on-disk JSONL parity test for Go TiDB v8.5.8 `newStmtEvicted()`
//! `FirstSeen = time.Unix(math.MaxInt64, 0)` wraparound (`dulao5/tidb-rs#1424`, `go-bug-kept`).
//!
//! Dedicated integration test binary because `tidb_log::init_logger_with_sinks` installs the
//! process-global `MemorySink`.

use std::fs;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::config::LogConfig;
use tidb_base::gostd::time as gotime;
use tidb_execdetails::clientgo::ExecDetails as TiKVExecDetails;
use tidb_execdetails::execdetails::{ExecDetails, StmtExecDetails};
use tidb_execdetails::ppcpuusage::CPUUsages;
use tidb_log::sink::{LogSink, MemorySink};
use tidb_observe::stmtsummary::statement_summary::{StmtExecInfo, StmtExecLazyInfo};
use tidb_observe::stmtsummary::v2::StmtSummary;
use tidb_observe::stmtsummary::v2::logger::StmtLogConfig;
use tidb_observe::stmtsummary::v2::record::StmtRecord;
use tidb_sessionctx::stmtctx::{StatementContext, new_stmt_ctx};
use tidb_types::datum::GoValue;

struct StaticLazyInfo {
    sql: String,
    plan_digest: String,
}

impl StmtExecLazyInfo for StaticLazyInfo {
    fn get_original_sql(&self) -> Result<String, Error> {
        Ok(self.sql.clone())
    }

    fn get_encoded_plan(&self) -> (String, String, Option<String>) {
        (String::new(), String::new(), None)
    }

    fn get_binary_plan(&self) -> Result<String, Error> {
        Ok(String::new())
    }

    fn get_plan_digest(&self) -> String {
        self.plan_digest.clone()
    }
}

fn make_exec_info<'a>(
    digest: &str,
    sc: &'a StatementContext,
    lazy: &'a StaticLazyInfo,
) -> StmtExecInfo<'a> {
    StmtExecInfo {
        schema_name: "test".to_owned(),
        charset: "utf8mb4".to_owned(),
        collation: "utf8mb4_bin".to_owned(),
        normalized_sql: format!("select {digest}"),
        digest: digest.to_owned(),
        prev_sql: String::new(),
        prev_sql_digest: String::new(),
        plan_digest: lazy.plan_digest.clone(),
        user: "root".to_owned(),
        total_latency: 1_000_000,
        parse_latency: 10_000,
        compile_latency: 20_000,
        stmt_ctx: sc,
        cop_tasks: None,
        exec_detail: ExecDetails::default(),
        mem_max: 0,
        disk_max: 0,
        start_time: gotime::unix(1_700_000_000, 0),
        is_internal: false,
        succeed: true,
        plan_in_cache: false,
        plan_in_binding: false,
        exec_retry_count: 0,
        exec_retry_time: 0,
        stmt_exec_details: StmtExecDetails::default(),
        result_rows: 1,
        tikv_exec_details: TiKVExecDetails::default(),
        cpu_usages: CPUUsages::default(),
        prepared: false,
        resource_group_name: "default".to_owned(),
        ru_details: None,
        plan_cache_unqualified: String::new(),
        lazy_info: lazy,
    }
}

fn normalize_logger_caller(line: &str) -> String {
    if let Some((head, tail)) = line.split_once("[logger.rs:")
        && let Some((line_no, rest)) = tail.split_once(']')
        && !line_no.is_empty()
        && line_no.bytes().all(|b| b.is_ascii_digit())
    {
        format!("{head}[logger.rs:<LINE>]{rest}")
    } else {
        line.to_owned()
    }
}

#[test]
fn evicted_row_persist_emits_exact_go_warn_and_drops_from_disk() {
    let log_sink = MemorySink::new();
    let log_cfg = LogConfig {
        level: "debug".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    tidb_log::init_logger_with_sinks(
        &log_cfg,
        "",
        Arc::clone(&log_sink) as Arc<dyn LogSink>,
        None,
    )
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let log_path = dir.path().join("tidb-statements.log");
    let stmt_cfg = StmtLogConfig {
        filename: log_path.to_string_lossy().into_owned(),
        file_max_size: 64,
        file_max_days: 3,
        file_max_backups: 0,
    };

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let ss = StmtSummary::new_on(rt.handle(), &stmt_cfg).unwrap();
    ss.set_max_stmt_count(2).unwrap();

    let sc = new_stmt_ctx();
    sc.set_stmt_type("Select".to_owned());

    for digest in ["d1", "d2", "d3"] {
        let lazy = StaticLazyInfo {
            sql: format!("select '{digest}'"),
            plan_digest: format!("plan_{digest}"),
        };
        let info = make_exec_info(digest, &sc, &lazy);
        ss.add(&info);
    }

    // One distinct digest ("d1") was evicted into `window.evicted`.
    let evicted = ss.evicted().expect("evicted row expected");
    assert_eq!(evicted.len(), 3);
    assert!(matches!(evicted[2].get_value(), GoValue::Int64(1)));

    // Close triggers flush -> StmtLogStorage::persist_window -> sync.
    rt.block_on(ss.close_async());

    // 1. On-disk JSONL contains only the 2 active records; the evicted row (digest == "") is dropped.
    let raw_file = fs::read_to_string(&log_path).unwrap();
    let file_lines: Vec<&str> = raw_file.lines().collect();
    assert_eq!(
        file_lines.len(),
        2,
        "expected exactly 2 active records on disk, got: {raw_file}"
    );
    let mut persisted_digests: Vec<String> = file_lines
        .iter()
        .map(|l| serde_json::from_str::<StmtRecord>(l).unwrap().digest)
        .collect();
    persisted_digests.sort();
    assert_eq!(persisted_digests, vec!["d2".to_owned(), "d3".to_owned()]);

    // 2. Main logger emits Go's exact WARN line for the dropped evicted row (`logger.go:76`).
    let log_output = String::from_utf8(log_sink.take()).unwrap();
    let warn_lines: Vec<String> = log_output
        .lines()
        .filter(|l| l.contains("failed to marshal statement summary"))
        .map(normalize_logger_caller)
        .collect();
    assert_eq!(
        warn_lines,
        vec![
            "[WARN] [logger.rs:<LINE>] [\"failed to marshal statement summary\"] [error=\"json: error calling MarshalJSON for type time.Time: Time.MarshalJSON: year outside of range [0,9999]\"]"
        ]
    );

    // 3. When `clear_internal()` empties the LRU while `evicted.count() > 0`, Go skips `persist`
    //    entirely (`stmtsummary.go:325,382`), writing nothing and logging no marshal WARN.
    let log_path_2 = dir.path().join("tidb-statements-empty-lru.log");
    let stmt_cfg_2 = StmtLogConfig {
        filename: log_path_2.to_string_lossy().into_owned(),
        file_max_size: 64,
        file_max_days: 3,
        file_max_backups: 0,
    };
    let ss2 = StmtSummary::new_on(rt.handle(), &stmt_cfg_2).unwrap();
    ss2.set_max_stmt_count(2).unwrap();
    for digest in ["int1", "int2", "int3"] {
        let lazy = StaticLazyInfo {
            sql: format!("select '{digest}'"),
            plan_digest: format!("plan_{digest}"),
        };
        let mut info = make_exec_info(digest, &sc, &lazy);
        info.is_internal = true;
        ss2.add(&info);
    }
    ss2.clear_internal();
    rt.block_on(ss2.close_async());

    let persisted_2 = fs::read_to_string(&log_path_2).unwrap_or_default();
    assert!(
        persisted_2.is_empty(),
        "empty LRU after clear_internal must write nothing, got: {persisted_2}"
    );
    let log_output_2 = String::from_utf8(log_sink.take()).unwrap();
    let warn_lines_2: Vec<&str> = log_output_2
        .lines()
        .filter(|l| l.contains("failed to marshal statement summary"))
        .collect();
    assert!(
        warn_lines_2.is_empty(),
        "empty LRU after clear_internal must not emit marshal WARN, got: {warn_lines_2:?}"
    );
}
