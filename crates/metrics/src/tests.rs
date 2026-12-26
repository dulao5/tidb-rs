use super::*;

/// Serializes tests that assert exact deltas on process-global cache-hit counters.
static SHARED_COUNTER_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn parse_u64_sample(text: &str, prefix: &str) -> u64 {
    text.lines()
        .find_map(|line| line.strip_prefix(prefix)?.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn facts() -> ServerFacts {
    ServerFacts {
        version: "v8.5.8-tidb-rs-test".to_owned(),
        git_hash: "0123456789abcdef".to_owned(),
        maxprocs: 12,
    }
}

/// Every family tidb-rs records itself is exposed with Go's type, label names and buckets
/// once each recording path ran.
#[test]
fn exposition_matches_go_definitions() {
    init(&facts());
    command_started(Duration::from_millis(3), false);
    command_started(Duration::from_millis(3), true);
    token_acquired(Duration::from_nanos(900));
    packet_in(10);
    packet_out(20);
    statement(StmtType::Select);
    parse_duration(Duration::from_micros(30));
    compile_duration_scoped(Duration::from_micros(40), false);
    execute_duration_observer(false).observe(0.0005);
    transaction_ended_scoped(Duration::from_millis(1), false, TxnEnd::Commit, false);
    transaction_ended_scoped(Duration::from_millis(1), true, TxnEnd::Rollback, false);
    transaction_ended_scoped(Duration::from_millis(1), true, TxnEnd::Commit, false);
    transaction_ended_scoped(Duration::from_millis(1), false, TxnEnd::Abort, false);
    transaction_statement_num(3, false, true, false);
    slow_query_process(0.4, false);
    plan_cache_miss_counter(false).inc();
    expensive(ExpensiveExec::Sort);
    slow_query_cop_wait(0.005, 0.002, false);
    slow_query_cop_mvcc_ratio_observe(2.5);
    memory_limit_set(16_000_000_000.0);
    cpu_profile_inc();
    pd_api_execution_observe("GetStores", Duration::from_millis(4));
    pd_api_request_inc("GetStores", "200 OK");
    session_restricted_sql_inc();
    load_privilege_inc(true);
    load_sysvar_cache_inc(true);
    meta_operation_duration(META_GET_SCHEMA_DIFF, true, Duration::from_millis(2));
    index_lookup_push_down_duration_observe(0.01);
    index_lookup_rows_normal_add(10);
    index_lookup_rows_push_down_hit_add(5);
    index_lookup_rows_push_down_miss_add(2);
    index_lookup_push_down_row_number_observe(7.0);
    index_lookup_cop_tasks_add(false, 1);
    index_lookup_cop_tasks_add(true, 2);
    distsql_copr_closest_read_inc("null");
    distsql_copr_resp_body_size_observe("127.0.0.1:20160", 4.0);
    txn_cmd_duration(TxnCmd::Get, false, 0.0007);
    distsql_query(Duration::from_millis(2), true);
    distsql_query_with_labels("dag", "internal", false, Duration::from_millis(3));
    distsql_partial_num(4.0);
    multi_query(2);
    observe_query_rpc_count("general", "", 3.0);
    observe_query_processed_keys("general", "", 128.0);
    critical_error_inc();
    prepared_stmts_set(2);
    server_event_kill();
    server_event_start();
    server_event_stop();
    config_status_set("token-limit", 1000.0);
    config_status_set("max_connections", 0.0);
    internal_sessions_set(3);
    command_finished(0x17, StmtType::Select, Duration::from_millis(1), None);
    token_released();
    command_finished(
        0x03,
        StmtType::General,
        Duration::from_millis(1),
        Some("planner:1146"),
    );
    let text = gather_text();
    let problems = golden::check(&text, golden::TIDB);
    assert!(problems.is_empty(), "{problems:#?}\n{text}");
    // Label values Go uses for the same events.
    for want in [
        r#"tidb_server_query_total{resource_group="default",result="OK",type="StmtExecute"} 1"#,
        r#"tidb_server_query_total{resource_group="default",result="Error",type="Query"} 1"#,
        r#"tidb_server_execute_error_total{db="",resource_group="default",type="planner:1146"} 1"#,
        r#"tidb_server_event_total{type="kill"} 1"#,
        r#"tidb_server_event_total{type="server-start"} 1"#,
        r#"tidb_server_event_total{type="server-stop"} 1"#,
        r#"tidb_config_status{type="token-limit"} 1000"#,
        r#"tidb_config_status{type="max_connections"} 0"#,
        "tidb_server_internal_sessions 3",
        r#"tidb_executor_statement_total{db="",resource_group="default",type="Select"} 1"#,
        r#"tidb_session_transaction_duration_seconds_count{scope="general",txn_mode="optimistic",type="commit"} 1"#,
        r#"tidb_distsql_handle_query_duration_seconds_count{copr_type="paging",sql_type="general",type="dag"} 1"#,
        r#"tidb_distsql_handle_query_duration_seconds_count{copr_type="common",sql_type="internal",type="dag"} 1"#,
        r#"tidb_distsql_partial_num_count 1"#,
        r#"tidb_session_transaction_duration_seconds_count{scope="general",txn_mode="pessimistic",type="rollback"} 1"#,
        r#"tidb_session_transaction_duration_seconds_count{scope="general",txn_mode="pessimistic",type="commit"} 1"#,
        r#"tidb_session_transaction_duration_seconds_count{scope="general",txn_mode="optimistic",type="abort"} 1"#,
        r#"tidb_session_transaction_statement_num_bucket{scope="general",txn_mode="optimistic",type="ok",le="4"} 1"#,
        r#"tidb_session_transaction_statement_num_count{scope="internal",txn_mode="pessimistic",type="error"} 0"#,
        r#"tidb_server_conn_idle_duration_seconds_count{in_txn="0"} 1"#,
        r#"tidb_server_conn_idle_duration_seconds_count{in_txn="1"} 1"#,
        r#"tidb_server_get_token_duration_seconds_bucket{le="1"} 1"#,
        r#"tidb_server_info{hash="0123456789abcdef",version="v8.5.8-tidb-rs-test"}"#,
        "tidb_server_maxprocs 12",
        r#"tidb_server_connections{resource_group="default"} 0"#,
        r#"tidb_server_plan_cache_miss_total{type="prepared"} 1"#,
        r#"tidb_server_slow_query_process_duration_seconds_bucket{sql_type="general",le="0.512"} 1"#,
        r#"tidb_server_slow_query_process_duration_seconds_bucket{sql_type="general",le="0.256"} 0"#,
        r#"tidb_server_slow_query_process_duration_seconds_count{sql_type="internal"} 0"#,
        r#"tidb_server_slow_query_cop_duration_seconds_bucket{sql_type="general",le="0.008"} 1"#,
        r#"tidb_tikvclient_txn_cmd_duration_seconds_bucket{scope="general",type="get",le="0.001"} 1"#,
        r#"tidb_tikvclient_txn_cmd_duration_seconds_count{scope="internal",type="shared_lock_keys"} 0"#,
        r#"tidb_server_slow_query_wait_duration_seconds_bucket{sql_type="general",le="0.002"} 1"#,
        r#"tidb_server_slow_query_wait_duration_seconds_count{sql_type="internal"} 0"#,
        r#"tidb_executor_expensive_total{type="SortExec"} 1"#,
        r#"tidb_server_query_statement_rpc_count_count{db="",sql_type="general"} 1"#,
        r#"tidb_server_query_statement_processed_keys_count{db="",sql_type="general"} 1"#,
        "tidb_server_critical_error_total 1",
        "tidb_server_prepared_stmts 2",
        r#"tidb_server_slow_query_cop_mvcc_ratio_count{sql_type="general"} 1"#,
        "tidb_server_memory_quota_bytes 1.6e+10",
        "tidb_server_cpu_profile_total 1",
        r#"tidb_server_pd_api_execution_duration_seconds_count{type="GetStores"} 1"#,
        r#"tidb_server_pd_api_request_total{result="200 OK",type="GetStores"} 1"#,
        "tidb_session_restricted_sql_total 1",
        r#"tidb_domain_load_privilege_total{type="ok"} 1"#,
        r#"tidb_domain_load_sysvarcache_total{type="ok"} 1"#,
        r#"tidb_meta_operation_duration_seconds_count{result="ok",type="get_schema_diff"} 1"#,
        r#"tidb_executor_index_lookup_execute_duration_seconds_count{type="enable_index_lookup_push_down"} 1"#,
        r#"tidb_executor_index_lookup_rows{type="normal"} 10"#,
        r#"tidb_executor_index_lookup_rows{type="index_lookup_push_down_hit"} 5"#,
        r#"tidb_executor_index_lookup_rows{type="index_lookup_push_down_miss"} 2"#,
        r#"tidb_executor_index_lookup_row_number_count{type="enable_index_lookup_push_down"} 1"#,
        r#"tidb_executor_index_lookup_cop_task_count{type="index_scan_normal"} 1"#,
        r#"tidb_executor_index_lookup_cop_task_count{type="index_scan_with_lookup_push_down"} 2"#,
        r#"tidb_distsql_copr_closest_read{type="null"} 1"#,
        r#"tidb_distsql_copr_resp_size_count{store="127.0.0.1:20160"} 1"#,
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn command_labels_follow_go() {
    assert_eq!(command_label(0x03), "Query");
    assert_eq!(command_label(0x17), "StmtExecute");
    assert_eq!(command_label(0x01), "Quit");
    // Go: strconv.Itoa for unnamed commands.
    assert_eq!(command_label(0x09), "9");
    assert_eq!(command_label(0x1f), "31");
}

/// Go `sieveStatusHookImpl` (`pkg/infoschema/metrics.go`) over the families of
/// `pkg/metrics/infoschema.go:38-58`.
#[test]
fn infoschema_v2_cache_metrics_match_go() {
    let _guard = SHARED_COUNTER_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let m = InfoSchemaV2CacheMetrics::new();
    let hit_before = parse_u64_sample(
        &gather_text(),
        r#"tidb_domain_infoschema_v2_cache{type="hit"} "#,
    );
    m.hit();
    m.hit();
    m.miss();
    m.set_size(2048);
    m.set_limit(1 << 40);

    let text = gather_text();
    let expected_hit = format!(
        r#"tidb_domain_infoschema_v2_cache{{type="hit"}} {}"#,
        hit_before + 2
    );
    for want in [
        "# HELP tidb_domain_infoschema_v2_cache infoschema cache v2 hit, evict and miss number",
        "# TYPE tidb_domain_infoschema_v2_cache counter",
        r#"tidb_domain_infoschema_v2_cache{type="evict"} 0"#,
        expected_hit.as_str(),
        r#"tidb_domain_infoschema_v2_cache{type="miss"} 1"#,
        "# HELP tidb_domain_infoschema_v2_cache_size infoschema cache v2 size",
        "# TYPE tidb_domain_infoschema_v2_cache_size gauge",
        "tidb_domain_infoschema_v2_cache_size 2048",
        "# HELP tidb_domain_infoschema_v2_cache_limit infoschema cache v2 limit",
        "# TYPE tidb_domain_infoschema_v2_cache_limit gauge",
        "tidb_domain_infoschema_v2_cache_limit 1.099511627776e+12",
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn domain_and_schema_lease_metrics_match_go() {
    lease_expire_time_set(1_700_000_045.0);
    load_schema_inc(SCHEMA_VALIDATOR_STOP);
    load_schema_inc(SCHEMA_VALIDATOR_RESTART);
    load_schema_inc(SCHEMA_VALIDATOR_RESET);
    load_schema_inc(SCHEMA_VALIDATOR_CACHE_EMPTY);
    load_schema_inc(SCHEMA_VALIDATOR_CACHE_MISS);
    load_schema_inc(LOAD_SCHEMA_SUCC);
    load_schema_inc(LOAD_SCHEMA_FAILED);
    schema_lease_error_inc(SCHEMA_LEASE_ERROR_CHANGED);
    schema_lease_error_inc(SCHEMA_LEASE_ERROR_OUTDATED);

    let text = gather_text();
    for want in [
        "# HELP tidb_domain_lease_expire_time When the last time the lease is expired, it is in seconds",
        "# TYPE tidb_domain_lease_expire_time gauge",
        "tidb_domain_lease_expire_time 1.700000045e+09",
        "# HELP tidb_domain_load_schema_total Counter of load schema",
        "# TYPE tidb_domain_load_schema_total counter",
        r#"tidb_domain_load_schema_total{type="stop"} 1"#,
        r#"tidb_domain_load_schema_total{type="restart"} 1"#,
        r#"tidb_domain_load_schema_total{type="reset"} 1"#,
        r#"tidb_domain_load_schema_total{type="cache_empty"} 1"#,
        r#"tidb_domain_load_schema_total{type="cache_miss"} 1"#,
        r#"tidb_domain_load_schema_total{type="succ"} 1"#,
        r#"tidb_domain_load_schema_total{type="failed"} 1"#,
        "# HELP tidb_session_schema_lease_error_total Counter of schema lease error",
        "# TYPE tidb_session_schema_lease_error_total counter",
        r#"tidb_session_schema_lease_error_total{type="changed"} 1"#,
        r#"tidb_session_schema_lease_error_total{type="outdated"} 1"#,
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn ddl_syncer_metrics_match_go() {
    assert_eq!(ret_label(true), "ok");
    assert_eq!(ret_label(false), "err");

    let init_ok_before = deploy_syncer_sample_count(SYNCER_INIT, true);
    let restart_err_before = deploy_syncer_sample_count(SYNCER_RESTART, false);
    let clear_ok_before = deploy_syncer_sample_count(SYNCER_CLEAR, true);
    let rewatch_ok_before = deploy_syncer_sample_count(SYNCER_REWATCH, true);
    let self_ok_before = update_self_version_sample_count(true);
    let self_err_before = update_self_version_sample_count(false);

    deploy_syncer_duration(SYNCER_INIT, true, Duration::from_millis(5));
    deploy_syncer_duration(SYNCER_RESTART, false, Duration::from_millis(12));
    deploy_syncer_duration(SYNCER_CLEAR, true, Duration::from_millis(2));
    deploy_syncer_duration(SYNCER_REWATCH, true, Duration::from_millis(3));
    update_self_version_duration(true, Duration::from_millis(4));
    update_self_version_duration(false, Duration::from_millis(9));

    assert_eq!(
        deploy_syncer_sample_count(SYNCER_INIT, true),
        init_ok_before + 1
    );
    assert_eq!(
        deploy_syncer_sample_count(SYNCER_RESTART, false),
        restart_err_before + 1
    );
    assert_eq!(
        deploy_syncer_sample_count(SYNCER_CLEAR, true),
        clear_ok_before + 1
    );
    assert_eq!(
        deploy_syncer_sample_count(SYNCER_REWATCH, true),
        rewatch_ok_before + 1
    );
    assert_eq!(update_self_version_sample_count(true), self_ok_before + 1);
    assert_eq!(update_self_version_sample_count(false), self_err_before + 1);

    let text = gather_text();
    for want in [
        "# HELP tidb_ddl_deploy_syncer_duration_seconds Bucketed histogram of processing time (s) of deploy syncer",
        "# TYPE tidb_ddl_deploy_syncer_duration_seconds histogram",
        r#"tidb_ddl_deploy_syncer_duration_seconds_count{result="ok",type="init"}"#,
        r#"tidb_ddl_deploy_syncer_duration_seconds_count{result="err",type="restart"}"#,
        r#"tidb_ddl_deploy_syncer_duration_seconds_count{result="ok",type="clear"}"#,
        r#"tidb_ddl_deploy_syncer_duration_seconds_count{result="ok",type="rewatch"}"#,
        "# HELP tidb_ddl_update_self_ver_duration_seconds Bucketed histogram of processing time (s) of update self version",
        "# TYPE tidb_ddl_update_self_ver_duration_seconds histogram",
        r#"tidb_ddl_update_self_ver_duration_seconds_count{result="ok"}"#,
        r#"tidb_ddl_update_self_ver_duration_seconds_count{result="err"}"#,
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn unknown_metadata_gauge_has_expected_name_and_kinds() {
    init(&facts());
    unknown_metadata_set(UNKNOWN_META_BOOTSTRAP, 1);
    unknown_metadata_set(UNKNOWN_META_PEER, 1);
    unknown_metadata_set(UNKNOWN_META_DIFF, 0);
    unknown_metadata_set(UNKNOWN_META_TABLE, 3);
    unknown_metadata_set(UNKNOWN_META_SYSTABLE, 1);

    let text = gather_text();
    for want in [
        "# HELP tidbrs_unknown_metadata",
        "# TYPE tidbrs_unknown_metadata gauge",
        r#"tidbrs_unknown_metadata{kind="bootstrap"} 1"#,
        r#"tidbrs_unknown_metadata{kind="peer"} 1"#,
        r#"tidbrs_unknown_metadata{kind="diff"} 0"#,
        r#"tidbrs_unknown_metadata{kind="table"} 3"#,
        r#"tidbrs_unknown_metadata{kind="systable"} 1"#,
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn shadow_metrics_have_expected_names_and_labels() {
    init(&facts());
    shadow_compare("match", Duration::from_millis(2));
    shadow_compare("mismatch_rows", Duration::from_millis(5));
    shadow_unsupported("D09.1");

    let text = gather_text();
    for want in [
        "# TYPE tidbrs_shadow_compare_total counter",
        r#"tidbrs_shadow_compare_total{verdict="match"}"#,
        r#"tidbrs_shadow_compare_total{verdict="mismatch_rows"}"#,
        "# TYPE tidbrs_shadow_unsupported_total counter",
        r#"tidbrs_shadow_unsupported_total{block="D09.1"}"#,
        "# TYPE tidbrs_shadow_compare_duration_seconds histogram",
        "tidbrs_shadow_compare_duration_seconds_count",
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn table_cache_metrics_match_go_names_and_increment() {
    let _guard = SHARED_COUNTER_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let before_reads = read_from_table_cache_total();
    let before_loads = load_table_cache_duration_count();
    read_from_table_cache_inc();
    observe_load_table_cache_duration(0.012);
    assert_eq!(read_from_table_cache_total(), before_reads + 1);
    assert_eq!(load_table_cache_duration_count(), before_loads + 1);

    let text = gather_text();
    for want in [
        "# TYPE tidb_server_read_from_tablecache_total counter",
        "tidb_server_read_from_tablecache_total",
        "# TYPE tidb_server_load_table_cache_seconds histogram",
        "tidb_server_load_table_cache_seconds_count",
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn poc_schema_full_load_counter_is_registered_and_increments() {
    let _guard = SHARED_COUNTER_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    init(&facts());
    let before = poc_schema_full_load_total();
    inc_poc_schema_full_load();
    assert_eq!(poc_schema_full_load_total(), before + 1);
    let text = gather_text();
    for want in [
        "# HELP tidbrs_poc_schema_full_load_total",
        "# TYPE tidbrs_poc_schema_full_load_total counter",
        "tidbrs_poc_schema_full_load_total",
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn topsql_metrics_match_go() {
    topsql::init_topsql_metrics();
    topsql::ignored_counter()
        .with_label_values(&["ignore_exceed_sql"])
        .inc();
    topsql::report_duration_histogram()
        .with_label_values(&["all", topsql::LBL_OK])
        .observe(0.005);
    topsql::report_data_histogram()
        .with_label_values(&["record"])
        .observe(12.0);

    let text = gather_text();
    let problems = golden::check(&text, golden::TOPSQL);
    assert!(problems.is_empty(), "{problems:#?}\n{text}");
    for want in [
        "# HELP tidb_topsql_ignored_total Counter of ignored top-sql metrics (register-sql, register-plan, collect-data and report-data), normally it should be 0.",
        r#"tidb_topsql_ignored_total{type="ignore_exceed_sql"} 1"#,
        "# HELP tidb_topsql_report_duration_seconds Bucket histogram of reporting time (s) to the top-sql agent",
        r#"tidb_topsql_report_duration_seconds_count{result="ok",type="all"} 1"#,
        "# HELP tidb_topsql_report_data_total Bucket histogram of reporting records/sql/plan count to the top-sql agent.",
        r#"tidb_topsql_report_data_total_count{type="record"} 1"#,
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn bindinfo_cache_metrics_match_go_names_and_values() {
    init_bindinfo_metrics();
    let hit_before = binding_cache_hit_total();
    let miss_before = binding_cache_miss_total();
    binding_cache_hit_inc();
    binding_cache_miss_inc();
    binding_cache_mem_usage_set(2048.0);
    binding_cache_mem_limit_set(67_108_864.0);
    binding_cache_num_bindings_set(7.0);

    assert_eq!(binding_cache_hit_total(), hit_before + 1);
    assert_eq!(binding_cache_miss_total(), miss_before + 1);
    assert_eq!(binding_cache_mem_usage(), 2048.0);
    assert_eq!(binding_cache_mem_limit(), 67_108_864.0);
    assert_eq!(binding_cache_num_bindings(), 7.0);

    let text = gather_text();
    for want in [
        "# TYPE tidb_server_binding_cache_hit_total counter",
        "tidb_server_binding_cache_hit_total",
        "# TYPE tidb_server_binding_cache_miss_total counter",
        "tidb_server_binding_cache_miss_total",
        "# TYPE tidb_server_binding_cache_mem_usage gauge",
        "tidb_server_binding_cache_mem_usage 2048",
        "# TYPE tidb_server_binding_cache_mem_limit gauge",
        "tidb_server_binding_cache_mem_limit 6.7108864e+07",
        "# TYPE tidb_server_binding_cache_num_bindings gauge",
        "tidb_server_binding_cache_num_bindings 7",
    ] {
        assert!(text.contains(want), "missing {want}\n{text}");
    }
}

#[test]
fn striped_cache_hit_counters_flush_to_gather_text_and_prometheus_gather() {
    let _guard = SHARED_COUNTER_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());

    // Force registration and materialize children before taking baseline snapshot.
    copr_cache_init_metrics();
    init_stats_metrics();
    let is_m1 = InfoSchemaV2CacheMetrics::new();
    let is_m2 = InfoSchemaV2CacheMetrics::new();
    let before_text = gather_text();

    let table_cache_before = read_from_table_cache_total();
    let plan_non_prep_before = plan_cache_hit_non_prepared_total();
    let plan_prep_before = parse_u64_sample(
        &before_text,
        r#"tidb_server_plan_cache_total{type="prepared"} "#,
    );
    let is_hit_before = parse_u64_sample(
        &before_text,
        r#"tidb_domain_infoschema_v2_cache{type="hit"} "#,
    );
    let copr_hit_before = parse_u64_sample(&before_text, r#"tidb_distsql_copr_cache{type="hit"} "#);
    let stats_hit_before = stats_cache_op_total("hit");

    // Increment from 4 worker threads so multiple per-thread stripes are populated.
    const THREADS: u64 = 4;
    const ITERS: u64 = 250;
    let delta = THREADS * ITERS;
    std::thread::scope(|s| {
        for _ in 0..THREADS {
            let m1 = is_m1.clone();
            let m2 = is_m2.clone();
            s.spawn(move || {
                for i in 0..ITERS {
                    read_from_table_cache_inc();
                    plan_cache_hit_counter(false).inc();
                    plan_cache_hit_counter(true).inc();
                    // Alternate between two InfoSchemaV2CacheMetrics instances to verify they
                    // share the same registered striped hit counter.
                    if i % 2 == 0 {
                        m1.hit();
                    } else {
                        m2.hit();
                    }
                    copr_cache_hit();
                    stats_cache_op_inc("hit");
                }
            });
        }
    });

    // Direct getters must flush and reflect the exact total immediately.
    assert_eq!(read_from_table_cache_total(), table_cache_before + delta);
    assert_eq!(
        plan_cache_hit_non_prepared_total(),
        plan_non_prep_before + delta
    );
    assert_eq!(stats_cache_op_total("hit"), stats_hit_before + delta);

    // Direct `prometheus::gather()` + `gather_text()` must flush all 6 counters with exact names/labels.
    let after_text = encode::encode_text(&prometheus::gather());
    assert_eq!(
        parse_u64_sample(&after_text, "tidb_server_read_from_tablecache_total "),
        table_cache_before + delta
    );
    assert_eq!(
        parse_u64_sample(
            &after_text,
            r#"tidb_server_plan_cache_total{type="prepared"} "#
        ),
        plan_prep_before + delta
    );
    assert_eq!(
        parse_u64_sample(
            &after_text,
            r#"tidb_server_plan_cache_total{type="non-prepared"} "#,
        ),
        plan_non_prep_before + delta
    );
    assert_eq!(
        parse_u64_sample(
            &after_text,
            r#"tidb_domain_infoschema_v2_cache{type="hit"} "#,
        ),
        is_hit_before + delta
    );
    assert_eq!(
        parse_u64_sample(&after_text, r#"tidb_distsql_copr_cache{type="hit"} "#),
        copr_hit_before + delta
    );
    assert_eq!(
        parse_u64_sample(
            &after_text,
            r#"tidb_statistics_stats_cache_op{type="hit"} "#
        ),
        stats_hit_before + delta
    );
}
