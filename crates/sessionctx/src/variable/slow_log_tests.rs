//! Go `TestSlowLogFormat` (`pkg/sessionctx/variable/session_test.go`) and the
//! `Blocked_fields` line (D14.2 spec §5.4).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use tidb_base::Error;
use tidb_base::gostd::time::{MILLISECOND, SECOND};
use tidb_execdetails::clientgo::{self, RUDetails, ScanDetail, TimeDetail};
use tidb_execdetails::execdetails::{CopTasksDetails, DetailsNeedP90, ExecDetails};
use tidb_parser::auth::UserIdentity;

use super::*;
use crate::stmtctx::{UsedStatsInfo, UsedStatsInfoForTable};
use crate::variable::session::GlobalVarAccessor;
use crate::variable::session_methods::ConnectionInfo;

struct NoGlobals;
impl GlobalVarAccessor for NoGlobals {
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

/// The session variables and the items of Go's `TestSlowLogFormat`.
fn go_test_input() -> (SessionVars, SlowQueryLogItems) {
    let mut se_var = SessionVars::new(Box::new(NoGlobals));
    se_var.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "192.168.0.1".to_owned(),
        ..Default::default()
    });
    se_var.connection_info = Some(ConnectionInfo {
        client_ip: "192.168.0.1".to_owned(),
        ..Default::default()
    });
    se_var.connection_id = 1;
    se_var.session_alias = "aliasabc".to_owned();
    // the output of the logged CurrentDB should be 'test', should be to lower cased.
    se_var.current_db = "TeST".to_owned();
    se_var.in_restricted_sql = true;
    se_var.stmt_ctx_mut().wait_lock_lease_time = std::time::Duration::from_nanos(1);
    let txn_ts: u64 = 406649736972468225;
    let cost_time = SECOND;
    let exec_detail = ExecDetails {
        backoff_time: MILLISECOND,
        request_count: 2,
        scan_detail: Some(Box::new(ScanDetail {
            processed_keys: 20001,
            total_keys: 10000,
            ..Default::default()
        })),
        details_need_p90: DetailsNeedP90 {
            time_detail: TimeDetail {
                process_time: 2 * SECOND,
                wait_time: 60 * SECOND,
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    };
    let tikv_exec_detail = clientgo::ExecDetails {
        wait_kv_resp_duration: 10 * SECOND,
        wait_pd_resp_duration: 11 * SECOND,
        backoff_duration: 12 * SECOND,
        ..Default::default()
    };
    let used_stats1 = UsedStatsInfoForTable {
        name: "t1".to_owned(),
        tbl_info: None,
        version: 123,
        realtime_count: 1000,
        modify_count: 0,
        column_stats_load_status: BTreeMap::from([
            (2, "allEvicted".to_owned()),
            (3, "onlyCmsEvicted".to_owned()),
        ]),
        index_stats_load_status: BTreeMap::from([
            (1, "allLoaded".to_owned()),
            (2, "allLoaded".to_owned()),
        ]),
        col_and_idx_status: None,
    };
    let used_stats2 = UsedStatsInfoForTable {
        name: "t2".to_owned(),
        tbl_info: None,
        version: 0,
        realtime_count: 10000,
        modify_count: 0,
        column_stats_load_status: BTreeMap::from([(2, "unInitialized".to_owned())]),
        index_stats_load_status: BTreeMap::new(),
        col_and_idx_status: None,
    };
    let mut cop_tasks = CopTasksDetails {
        num_cop_tasks: 10,
        avg_process_time: SECOND,
        p90_process_time: 2 * SECOND,
        max_process_address: "10.6.131.78".to_owned(),
        max_process_time: 3 * SECOND,
        avg_wait_time: 10 * MILLISECOND,
        p90_wait_time: 20 * MILLISECOND,
        max_wait_time: 30 * MILLISECOND,
        max_wait_address: "10.6.131.79".to_owned(),
        max_backoff_time: Some(BTreeMap::new()),
        avg_backoff_time: Some(BTreeMap::new()),
        p90_backoff_time: Some(BTreeMap::new()),
        tot_backoff_time: Some(BTreeMap::new()),
        tot_backoff_times: Some(BTreeMap::new()),
        max_backoff_address: Some(BTreeMap::new()),
    };
    for backoff in ["rpcTiKV", "rpcPD", "regionMiss"] {
        let b = backoff.to_owned();
        let ms200 = 200 * MILLISECOND;
        cop_tasks
            .max_backoff_time
            .as_mut()
            .unwrap()
            .insert(b.clone(), ms200);
        cop_tasks
            .max_backoff_address
            .as_mut()
            .unwrap()
            .insert(b.clone(), "127.0.0.1".to_owned());
        cop_tasks
            .avg_backoff_time
            .as_mut()
            .unwrap()
            .insert(b.clone(), ms200);
        cop_tasks
            .p90_backoff_time
            .as_mut()
            .unwrap()
            .insert(b.clone(), ms200);
        cop_tasks
            .tot_backoff_time
            .as_mut()
            .unwrap()
            .insert(b.clone(), ms200);
        cop_tasks.tot_backoff_times.as_mut().unwrap().insert(b, 200);
    }
    let sql = "select * from t;";
    let (_, digest) = tidb_parser::normalize_digest(sql);
    let ru_details = RUDetails::new_with(50.0, 100.56, 134 * MILLISECOND);
    se_var.duration_parse = 10;
    se_var.duration_compile = 10;
    se_var.duration_optimization = 10;
    se_var.duration_wait_ts = 3;
    let used_stats = Arc::new(UsedStatsInfo::default());
    used_stats.record_used_info(1, Arc::new(Mutex::new(used_stats1)));
    used_stats.record_used_info(2, Arc::new(Mutex::new(used_stats2)));
    let log_items = SlowQueryLogItems {
        txn_ts,
        keyspace_name: "keyspace_a".to_owned(),
        keyspace_id: 1,
        sql: sql.to_owned(),
        digest: digest.string().to_owned(),
        time_total: cost_time,
        index_names: "[t1:a,t2:b]".to_owned(),
        cop_tasks: Some(cop_tasks),
        exec_detail: Some(exec_detail),
        kv_exec_detail: Some(tikv_exec_detail),
        mem_max: 2333,
        disk_max: 6666,
        prepared: true,
        plan_from_cache: true,
        plan_from_binding: true,
        has_more_results: true,
        write_sql_resp_total: SECOND,
        result_rows: 12345,
        succ: true,
        rewrite_info: RewritePhaseInfo {
            duration_rewrite: 3,
            duration_preprocess_sub_query: 2,
            preprocess_sub_queries: 2,
        },
        exec_retry_count: 3,
        exec_retry_time: 5 * SECOND + 100 * MILLISECOND,
        is_explicit_txn: true,
        is_write_cache_table: true,
        used_stats: Some(used_stats),
        resource_group_name: "rg1".to_owned(),
        ru_details: Some(ru_details),
        storage_kv: true,
        storage_mpp: false,
        ..Default::default()
    };
    (se_var, log_items)
}

const RESULT_FIELDS: &str = "# Txn_start_ts: 406649736972468225
# Keyspace_name: keyspace_a
# Keyspace_ID: 1
# User@Host: root[root] @ 192.168.0.1 [192.168.0.1]
# Conn_ID: 1
# Session_alias: aliasabc
# Exec_retry_time: 5.1 Exec_retry_count: 3
# Query_time: 1
# Parse_time: 0.00000001
# Compile_time: 0.00000001
# Rewrite_time: 0.000000003 Preproc_subqueries: 2 Preproc_subqueries_time: 0.000000002
# Optimize_time: 0.00000001
# Wait_TS: 0.000000003
# Process_time: 2 Wait_time: 60 Backoff_time: 0.001 Request_count: 2 Process_keys: 20001 Total_keys: 10000
# DB: test
# Index_names: [t1:a,t2:b]
# Is_internal: true
# Digest: e5796985ccafe2f71126ed6c0ac939ffa015a8c0744a24b7aee6d587103fd2f7
# Stats: t1:123[1000;0][ID 1:allLoaded,ID 2:allLoaded][ID 2:allEvicted,ID 3:onlyCmsEvicted],t2:pseudo[10000;0]
# Num_cop_tasks: 10
# Cop_proc_avg: 1 Cop_proc_p90: 2 Cop_proc_max: 3 Cop_proc_addr: 10.6.131.78
# Cop_wait_avg: 0.01 Cop_wait_p90: 0.02 Cop_wait_max: 0.03 Cop_wait_addr: 10.6.131.79
# Cop_backoff_regionMiss_total_times: 200 Cop_backoff_regionMiss_total_time: 0.2 Cop_backoff_regionMiss_max_time: 0.2 Cop_backoff_regionMiss_max_addr: 127.0.0.1 Cop_backoff_regionMiss_avg_time: 0.2 Cop_backoff_regionMiss_p90_time: 0.2
# Cop_backoff_rpcPD_total_times: 200 Cop_backoff_rpcPD_total_time: 0.2 Cop_backoff_rpcPD_max_time: 0.2 Cop_backoff_rpcPD_max_addr: 127.0.0.1 Cop_backoff_rpcPD_avg_time: 0.2 Cop_backoff_rpcPD_p90_time: 0.2
# Cop_backoff_rpcTiKV_total_times: 200 Cop_backoff_rpcTiKV_total_time: 0.2 Cop_backoff_rpcTiKV_max_time: 0.2 Cop_backoff_rpcTiKV_max_addr: 127.0.0.1 Cop_backoff_rpcTiKV_avg_time: 0.2 Cop_backoff_rpcTiKV_p90_time: 0.2
# Mem_max: 2333
# Disk_max: 6666
# Prepared: true
# Plan_from_cache: true
# Plan_from_binding: true
# Has_more_results: true
# KV_total: 10
# PD_total: 11
# Backoff_total: 12
# Write_sql_response_total: 1
# Result_rows: 12345
# Succ: true
# IsExplicitTxn: true
# IsSyncStatsFailed: false
# IsWriteCacheTable: true
# Resource_group: rg1
# Request_unit_read: 50
# Request_unit_write: 100.56
# Time_queued_by_rc: 0.134
# Storage_from_kv: true
# Storage_from_mpp: false";

/// Go `TestSlowLogFormat`: the whole text of the record, with and without `use <db>;`, and
/// with the client's connection attributes.
#[test]
fn slow_log_format_matches_go_text() {
    let (mut se_var, mut log_items) = go_test_input();
    let sql = "select * from t;";
    se_var.current_db_changed = false;
    let log_string = se_var.slow_log_format(&log_items);
    assert_eq!(log_string, format!("{RESULT_FIELDS}\n{sql}"));
    se_var.current_db_changed = true;
    let log_string = se_var.slow_log_format(&log_items);
    assert_eq!(log_string, format!("{RESULT_FIELDS}\nuse test;\n{sql}"));
    assert!(!se_var.current_db_changed);

    // Verify SessionConnectAttrs serialization (json.Encoder sorts map keys); the line comes
    // after Storage_from_mpp, before Prev_stmt and the SQL.
    log_items.session_connect_attrs = Some(HashMap::from([
        ("_client_name".to_owned(), "libmysql".to_owned()),
        ("_os".to_owned(), "Linux".to_owned()),
        ("app_name".to_owned(), "test_svc".to_owned()),
    ]));
    let log_string = se_var.slow_log_format(&log_items);
    assert_eq!(
        log_string,
        format!(
            "{RESULT_FIELDS}\n# Session_connect_attrs: \
             {{\"_client_name\":\"libmysql\",\"_os\":\"Linux\",\"app_name\":\"test_svc\"}}\n{sql}"
        )
    );
    se_var.enable_redact_log = "ON".to_owned();
    assert_eq!(se_var.slow_log_format(&log_items), log_string);
    se_var.enable_redact_log = "OFF".to_owned();

    // Verify reserved truncation metadata key is serialized as expected.
    log_items.session_connect_attrs = Some(HashMap::from([
        ("_truncated".to_owned(), "4".to_owned()),
        ("app_name".to_owned(), "test_svc".to_owned()),
    ]));
    assert_eq!(
        se_var.slow_log_format(&log_items),
        format!(
            "{RESULT_FIELDS}\n# Session_connect_attrs: \
             {{\"_truncated\":\"4\",\"app_name\":\"test_svc\"}}\n{sql}"
        )
    );
}

/// The other branches of `SlowLogFormat`: one cop task (and its backoff line), no stats, no
/// KV details (Go's zeros), warnings (JSON without HTML escaping), `Prev_stmt`, a plan and a
/// SQL text without `;`.
#[test]
fn slow_log_format_single_cop_task_and_warnings() {
    let mut se_var = SessionVars::new(Box::new(NoGlobals));
    let mut cop_tasks = CopTasksDetails {
        num_cop_tasks: 1,
        avg_process_time: 1_000,
        max_process_address: "a:1".to_owned(),
        avg_wait_time: 123_456_789_000,
        max_wait_address: "b:2".to_owned(),
        ..Default::default()
    };
    cop_tasks.tot_backoff_times = Some(BTreeMap::from([("rpc".to_owned(), 3)]));
    cop_tasks.tot_backoff_time = Some(BTreeMap::from([("rpc".to_owned(), 5 * MILLISECOND)]));
    let log_items = SlowQueryLogItems {
        sql: "select <a> & 'b'".to_owned(),
        cop_tasks: Some(cop_tasks),
        warnings: vec![
            JSONSQLWarnForSlowLog {
                level: "Warning".to_owned(),
                message: b"<x> & \"y\"\n\xff".to_vec(),
                is_extra: false,
            },
            JSONSQLWarnForSlowLog {
                level: "Note".to_owned(),
                message: b"extra".to_vec(),
                is_extra: true,
            },
        ],
        plan: "tidb_decode_plan('abc')".to_owned(),
        plan_digest: "pd".to_owned(),
        binary_plan: "tidb_decode_binary_plan('def')".to_owned(),
        prev_stmt: "begin".to_owned(),
        ..Default::default()
    };
    assert_eq!(
        se_var.slow_log_format(&log_items),
        "# Txn_start_ts: 0
# Query_time: 0
# Parse_time: 0
# Compile_time: 0
# Rewrite_time: 0
# Optimize_time: 0
# Wait_TS: 0
# Is_internal: false
# Num_cop_tasks: 1
# Cop_proc_avg: 1e-06 Cop_proc_addr: a:1
# Cop_wait_avg: 123.456789 Cop_wait_addr: b:2
# Cop_backoff_rpc_total_times: 3 Cop_backoff_rpc_total_time: 0.005
# Prepared: false
# Plan_from_cache: false
# Plan_from_binding: false
# Has_more_results: false
# KV_total: 0
# PD_total: 0
# Backoff_total: 0
# Write_sql_response_total: 0
# Result_rows: 0
# Warnings: [{\"Level\":\"Warning\",\"Message\":\"<x> & \\\"y\\\"\\n\\ufffd\"},{\"Level\":\"Note\",\"Message\":\"extra\",\"IsExtra\":true}]
# Succ: false
# IsExplicitTxn: false
# IsSyncStatsFailed: false
# Plan: tidb_decode_plan('abc')
# Plan_digest: pd
# Binary_plan: tidb_decode_binary_plan('def')
# Storage_from_kv: false
# Storage_from_mpp: false
# Prev_stmt: begin
select <a> & 'b';"
    );
}

/// Fields tidb-rs does not collect are not written: they are listed, in Go's output order, in
/// one `# Blocked_fields:` line before `Succ` (D14.2 spec §5.4), also when Go would have
/// written them with a value (`Mem_max`, the RU and CPU fields, `Prev_stmt`, `use <db>;`).
/// An empty list writes no line (the Go test above).
#[test]
fn uncollected_fields_are_listed_not_written() {
    let (mut se_var, mut log_items) = go_test_input();
    log_items.prev_stmt = "begin".to_owned();
    log_items.cpu_usages = tidb_execdetails::ppcpuusage::CPUUsages {
        tidb_cpu_time: std::time::Duration::from_millis(1),
        tikv_cpu_time: std::time::Duration::from_millis(2),
    };
    log_items.sql = String::new();
    log_items.blocked_fields.extend([
        SlowLogQuerySQLStr,
        SlowLogUseDBLine,
        SlowLogPrevStmt,
        SlowLogTikvCPUUsageDuration,
        SlowLogTidbCPUUsageDuration,
        SlowLogWaitRUDuration,
        SlowLogWRU,
        SlowLogRRU,
        SlowLogBackoffTotal,
        SlowLogPDTotal,
        SlowLogKVTotal,
        SlowLogDiskMax,
        SlowLogMemMax,
        SlowLogParseTimeStr,
        SlowLogKeyspaceID,
    ]);
    se_var.current_db_changed = true;
    let want: String = RESULT_FIELDS
        .lines()
        .filter(|l| {
            ![
                "# Keyspace_ID:",
                "# Parse_time:",
                "# Mem_max:",
                "# Disk_max:",
                "# KV_total:",
                "# PD_total:",
                "# Backoff_total:",
                "# Request_unit_read:",
                "# Request_unit_write:",
                "# Time_queued_by_rc:",
            ]
            .iter()
            .any(|p| l.starts_with(p))
        })
        .flat_map(|l| {
            let blocked = (l == "# Succ: true").then_some(
                "# Blocked_fields: Keyspace_ID,Parse_time,Mem_max,Disk_max,KV_total,PD_total,\
                 Backoff_total,Request_unit_read,Request_unit_write,Time_queued_by_rc,\
                 Tidb_cpu_time,Tikv_cpu_time,Prev_stmt,use,Query\n",
            );
            [blocked.unwrap_or(""), l, "\n"]
        })
        .collect();
    assert_eq!(se_var.slow_log_format(&log_items), format!("{want};"));
    assert!(!se_var.current_db_changed);

    // One blocked field: the line lists it alone.
    let (mut se_var, mut log_items) = go_test_input();
    log_items.blocked_fields.insert(SlowLogParseTimeStr);
    let want = format!("{RESULT_FIELDS}\nselect * from t;")
        .replace("# Parse_time: 0.00000001\n", "")
        .replace(
            "# Succ: true\n",
            "# Blocked_fields: Parse_time\n# Succ: true\n",
        );
    assert_eq!(se_var.slow_log_format(&log_items), want);
}

/// The record Go v8.5.8's `information_schema.slow_query` reader reads without an error or a
/// warning: the tracker's govec test `TestSlowQueryReaderIgnoresBlockedFieldsLine`
/// (`govec/domains/slowlog_reader_test.go`, constant `blockedFieldsRecord`) writes this text
/// to a slow log file and reads it back through the reader of a bootstrapped mockstore. The
/// two copies must stay equal.
const GO_READER_FIXTURE: &str = "# Txn_start_ts: 406649736972468225
# Keyspace_name: keyspace_a
# Keyspace_ID: 1
# User@Host: root[root] @ 192.168.0.1 [192.168.0.1]
# Conn_ID: 1
# Session_alias: aliasabc
# Exec_retry_time: 5.1 Exec_retry_count: 3
# Query_time: 1
# Compile_time: 0.00000001
# Rewrite_time: 0.000000003 Preproc_subqueries: 2 Preproc_subqueries_time: 0.000000002
# Optimize_time: 0.00000001
# Wait_TS: 0.000000003
# Process_time: 2 Wait_time: 60 Backoff_time: 0.001 Request_count: 2 Process_keys: 20001 Total_keys: 10000
# DB: test
# Index_names: [t1:a,t2:b]
# Is_internal: true
# Digest: e5796985ccafe2f71126ed6c0ac939ffa015a8c0744a24b7aee6d587103fd2f7
# Stats: t1:123[1000;0][ID 1:allLoaded,ID 2:allLoaded][ID 2:allEvicted,ID 3:onlyCmsEvicted],t2:pseudo[10000;0]
# Num_cop_tasks: 10
# Cop_proc_avg: 1 Cop_proc_p90: 2 Cop_proc_max: 3 Cop_proc_addr: 10.6.131.78
# Cop_wait_avg: 0.01 Cop_wait_p90: 0.02 Cop_wait_max: 0.03 Cop_wait_addr: 10.6.131.79
# Cop_backoff_regionMiss_total_times: 200 Cop_backoff_regionMiss_total_time: 0.2 Cop_backoff_regionMiss_max_time: 0.2 Cop_backoff_regionMiss_max_addr: 127.0.0.1 Cop_backoff_regionMiss_avg_time: 0.2 Cop_backoff_regionMiss_p90_time: 0.2
# Cop_backoff_rpcPD_total_times: 200 Cop_backoff_rpcPD_total_time: 0.2 Cop_backoff_rpcPD_max_time: 0.2 Cop_backoff_rpcPD_max_addr: 127.0.0.1 Cop_backoff_rpcPD_avg_time: 0.2 Cop_backoff_rpcPD_p90_time: 0.2
# Cop_backoff_rpcTiKV_total_times: 200 Cop_backoff_rpcTiKV_total_time: 0.2 Cop_backoff_rpcTiKV_max_time: 0.2 Cop_backoff_rpcTiKV_max_addr: 127.0.0.1 Cop_backoff_rpcTiKV_avg_time: 0.2 Cop_backoff_rpcTiKV_p90_time: 0.2
# Prepared: true
# Plan_from_cache: true
# Plan_from_binding: true
# Has_more_results: true
# Write_sql_response_total: 1
# Result_rows: 12345
# Blocked_fields: Parse_time,Mem_max,Disk_max,KV_total,PD_total,Backoff_total
# Succ: true
# IsExplicitTxn: true
# IsSyncStatsFailed: false
# IsWriteCacheTable: true
# Resource_group: rg1
# Request_unit_read: 50
# Request_unit_write: 100.56
# Time_queued_by_rc: 0.134
# Storage_from_kv: true
# Storage_from_mpp: false
select * from t;";

/// The `# Blocked_fields:` line does not break Go's slow log reader: the record the writer
/// produces with six uncollected fields is, byte for byte, the record the tracker's Go test
/// reads with `information_schema.slow_query` (see [`GO_READER_FIXTURE`]). The Rust reader
/// of the table is not ported; Go's reader is the one a mixed cluster uses.
#[test]
fn slow_query_reader_ignores_blocked_fields_line() {
    let (mut se_var, mut log_items) = go_test_input();
    se_var.current_db_changed = false;
    log_items.blocked_fields.extend([
        SlowLogParseTimeStr,
        SlowLogMemMax,
        SlowLogDiskMax,
        SlowLogKVTotal,
        SlowLogPDTotal,
        SlowLogBackoffTotal,
    ]);
    assert_eq!(se_var.slow_log_format(&log_items), GO_READER_FIXTURE);
}

/// D14.2 spec §5.4: `SET [GLOBAL] tidb_slow_log_rules` naming a field the new stack does not
/// collect (Parse_time, Mem_max, Disk_max, KV_total, PD_total) returns `blocked` (error 1235)
/// and keeps the previous rules; a parse error is still reported first, as Go reports it.
#[test]
fn slow_log_rule_on_uncollected_field_is_rejected() {
    use crate::variable::get_sys_var;
    use crate::variable::slow_log_rules::GlobalSlowLogRules;
    use crate::variable::variable::ScopeGlobal;

    let sv = get_sys_var("tidb_slow_log_rules").unwrap();
    let mut se_var = SessionVars::new(Box::new(NoGlobals));
    se_var
        .set_system_var("tidb_slow_log_rules", "Succ:false")
        .unwrap();
    let session_rules = |se_var: &SessionVars| {
        se_var
            .state
            .slow_log_rules
            .slow_log_rules
            .as_ref()
            .unwrap()
            .raw_rules
            .clone()
    };
    let cases = [
        (
            "Parse_time:1",
            "D05.3",
            "a slow log rule on Parse_time (the parse time is not measured)",
        ),
        (
            "Succ:true,Mem_max:100",
            "D14.2",
            "a slow log rule on Mem_max (the statement memory is not tracked)",
        ),
        (
            "Query_time:1;Disk_max:1",
            "D14.2",
            "a slow log rule on Disk_max (the statement disk use is not tracked)",
        ),
        (
            "KV_total:0.5",
            "D14.2",
            "a slow log rule on KV_total (the KV wait time is not measured)",
        ),
        (
            "pd_total:0.5",
            "D14.2",
            "a slow log rule on PD_total (the PD wait time is not measured)",
        ),
    ];
    for (raw, block, what) in cases {
        let want = format!(
            "[blocked-by:{block}]This version of TiDB doesn't yet support '{what} (blocked-by:{block})'"
        );
        // A SET on tidb-rs (the strict validation) is rejected.
        let err = se_var
            .set_system_var("tidb_slow_log_rules", raw)
            .unwrap_err();
        assert_eq!(tidb_base::blocked::blocked_by(&err), Some(block), "{raw}");
        assert_eq!(err.to_string(), want, "{raw}");
        assert_eq!(err.code(), 1235, "{raw}");
        assert_eq!(session_rules(&se_var), "succ:false");
        // So is a SET GLOBAL of another connection's rules.
        let global = format!("Conn_ID:9,{raw}");
        let (_, res) = sv.validate(&mut se_var, &global, ScopeGlobal);
        let err = res.unwrap_err();
        assert_eq!(tidb_base::blocked::blocked_by(&err), Some(block), "{raw}");
        assert_eq!(err.to_string(), want, "{raw}");
        // A value loaded from the cluster (relaxed validation, then the hook) is accepted as
        // in Go: the statement boundary of the executor stops what such a rule would judge.
        let mut loaded = SessionVars::new(Box::new(NoGlobals));
        loaded
            .set_system_var_with_relaxed_validation("tidb_slow_log_rules", raw)
            .unwrap();
        assert!(
            loaded.state.slow_log_rules.slow_log_rules.is_some(),
            "{raw}"
        );
        let val = sv.validate_with_relaxed_validation(&mut loaded, &global, ScopeGlobal);
        assert_eq!(val, global);
        let global_before = GlobalSlowLogRules.read().raw_rules.clone();
        sv.set_global_from_hook(&mut loaded, &val, false).unwrap();
        assert!(
            GlobalSlowLogRules.read().rules_map.contains_key(&9),
            "{raw}"
        );
        sv.set_global_from_hook(&mut loaded, &global_before, false)
            .unwrap();
    }
    // A rule that does not parse reports the parse error, not the boundary.
    let err = se_var
        .set_system_var("tidb_slow_log_rules", "Mem_max:-5")
        .unwrap_err();
    assert_eq!(tidb_base::blocked::blocked_by(&err), None);
    let (_, res) = sv.validate(&mut se_var, "Conn_ID:9,Mem_max:-5", ScopeGlobal);
    res.unwrap();
    // Collected fields are accepted.
    se_var
        .set_system_var(
            "tidb_slow_log_rules",
            "Query_time:1,Process_keys:2;Plan_digest:abc",
        )
        .unwrap();
    assert_eq!(
        session_rules(&se_var),
        "process_keys:2,query_time:1;plan_digest:abc"
    );
}
