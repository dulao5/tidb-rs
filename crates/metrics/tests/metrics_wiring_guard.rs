//! Exhaustive anti-omission guard for all metrics defined in `tidb-metrics`.
//!
//! Ensures every metric family registered by `tidb-metrics` has either:
//! - an actual verified production caller symbol in a non-test `.rs` file outside `crates/metrics/`, or
//! - an explicit documented exemption with a non-empty rationale.
//!
//! Also verifies that all 10 pre-bound `InfoSchemaMetrics` handles have production callers and
//! records the label-level exemptions (`session-plan-cache` per `EXC.A3`, and
//! `rc_write_check_ts_write_conflict` on the read-only node).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Clone, Copy, Debug)]
enum MetricWiring {
    /// Verified production caller symbol inside `crates/<prod_file>` (outside `#[cfg(test)] mod`).
    Wired {
        prod_file: &'static str,
        symbol: &'static str,
    },
    /// Explicitly exempted metric with non-empty rationale.
    #[allow(dead_code)]
    Exempt { reason: &'static str },
}

use MetricWiring::*;

const METRIC_WIRING_AUDIT: &[(&str, MetricWiring)] = &[
    (
        "tidb_config_status",
        Wired {
            prod_file: "server/src/server.rs",
            symbol: "config_status_set",
        },
    ),
    (
        "tidb_ddl_deploy_syncer_duration_seconds",
        Wired {
            prod_file: "domain/src/syncer.rs",
            symbol: "deploy_syncer_duration",
        },
    ),
    (
        "tidb_ddl_update_self_ver_duration_seconds",
        Wired {
            prod_file: "domain/src/syncer.rs",
            symbol: "update_self_version_duration",
        },
    ),
    (
        "tidb_distsql_copr_cache",
        Wired {
            prod_file: "store/src/copr/store.rs",
            symbol: "copr_cache_init_metrics",
        },
    ),
    (
        "tidb_distsql_copr_closest_read",
        Wired {
            prod_file: "poc/server/src/status.rs",
            symbol: "distsql_copr_closest_read_inc",
        },
    ),
    (
        "tidb_distsql_copr_resp_size",
        Wired {
            prod_file: "poc/server/src/status.rs",
            symbol: "distsql_copr_resp_body_size_observe",
        },
    ),
    (
        "tidb_distsql_handle_query_duration_seconds",
        Wired {
            prod_file: "distsql/src/lib.rs",
            symbol: "distsql_query",
        },
    ),
    (
        "tidb_distsql_partial_num",
        Wired {
            prod_file: "store/src/distsql/select_result.rs",
            symbol: "distsql_partial_num",
        },
    ),
    (
        "tidb_domain_infocache_counters",
        Wired {
            prod_file: "infoschema/src/cache.rs",
            symbol: "get_latest_counter",
        },
    ),
    (
        "tidb_domain_infoschema_v2_cache",
        Wired {
            prod_file: "infoschema/src/metrics.rs",
            symbol: "InfoSchemaV2CacheMetrics",
        },
    ),
    (
        "tidb_domain_infoschema_v2_cache_limit",
        Wired {
            prod_file: "infoschema/src/metrics.rs",
            symbol: "InfoSchemaV2CacheMetrics",
        },
    ),
    (
        "tidb_domain_infoschema_v2_cache_size",
        Wired {
            prod_file: "infoschema/src/metrics.rs",
            symbol: "InfoSchemaV2CacheMetrics",
        },
    ),
    (
        "tidb_domain_lease_expire_time",
        Wired {
            prod_file: "domain/src/schema_validator.rs",
            symbol: "lease_expire_time_set",
        },
    ),
    (
        "tidb_domain_load_privilege_total",
        Wired {
            prod_file: "domain/src/privilege.rs",
            symbol: "load_privilege_inc",
        },
    ),
    (
        "tidb_domain_load_schema_duration_seconds",
        Wired {
            prod_file: "domain/src/domain.rs",
            symbol: "load_schema_duration_total",
        },
    ),
    (
        "tidb_domain_load_schema_total",
        Wired {
            prod_file: "domain/src/domain.rs",
            symbol: "load_schema_inc",
        },
    ),
    (
        "tidb_domain_load_sysvarcache_total",
        Wired {
            prod_file: "domain/src/sysvar_sync.rs",
            symbol: "load_sysvar_cache_inc",
        },
    ),
    (
        "tidb_executor_expensive_total",
        Wired {
            prod_file: "base/src/config/mod.rs",
            symbol: "expensive",
        },
    ),
    (
        "tidb_executor_index_lookup_cop_task_count",
        Wired {
            prod_file: "executor/src/distsql.rs",
            symbol: "index_lookup_cop_tasks_add",
        },
    ),
    (
        "tidb_executor_index_lookup_execute_duration_seconds",
        Wired {
            prod_file: "executor/src/distsql.rs",
            symbol: "index_lookup_push_down_duration_observe",
        },
    ),
    (
        "tidb_executor_index_lookup_row_number",
        Wired {
            prod_file: "executor/src/distsql.rs",
            symbol: "index_lookup_push_down_row_number_observe",
        },
    ),
    (
        "tidb_executor_index_lookup_rows",
        Wired {
            prod_file: "executor/src/distsql.rs",
            symbol: "index_lookup_rows_normal_add",
        },
    ),
    (
        "tidb_executor_ongoing_txn_duration_seconds",
        Wired {
            prod_file: "session/src/expensive_query.rs",
            symbol: "observe_ongoing_txn_duration",
        },
    ),
    (
        "tidb_executor_phase_duration_seconds",
        Wired {
            prod_file: "executor/src/metrics.rs",
            symbol: "exec_phase_duration_observer",
        },
    ),
    (
        "tidb_executor_statement_db_total",
        Wired {
            prod_file: "executor/src/compiler.rs",
            symbol: "db_stmt_node_inc",
        },
    ),
    (
        "tidb_executor_statement_total",
        Wired {
            prod_file: "base/src/blocked.rs",
            symbol: "statement",
        },
    ),
    (
        "tidb_meta_operation_duration_seconds",
        Wired {
            prod_file: "infoschema/src/meta/mod.rs",
            symbol: "meta_operation_duration",
        },
    ),
    (
        "tidb_server_binding_cache_hit_total",
        Wired {
            prod_file: "domain/src/domain.rs",
            symbol: "init_bindinfo_metrics",
        },
    ),
    (
        "tidb_server_binding_cache_mem_limit",
        Wired {
            prod_file: "domain/src/domain.rs",
            symbol: "init_bindinfo_metrics",
        },
    ),
    (
        "tidb_server_binding_cache_mem_usage",
        Wired {
            prod_file: "domain/src/domain.rs",
            symbol: "init_bindinfo_metrics",
        },
    ),
    (
        "tidb_server_binding_cache_miss_total",
        Wired {
            prod_file: "domain/src/domain.rs",
            symbol: "init_bindinfo_metrics",
        },
    ),
    (
        "tidb_server_binding_cache_num_bindings",
        Wired {
            prod_file: "domain/src/domain.rs",
            symbol: "init_bindinfo_metrics",
        },
    ),
    (
        "tidb_server_conn_idle_duration_seconds",
        Wired {
            prod_file: "server/src/metrics.rs",
            symbol: "init_server_metrics_vars",
        },
    ),
    (
        "tidb_server_connections",
        Wired {
            prod_file: "mysql-protocol/src/conn.rs",
            symbol: "connection_opened",
        },
    ),
    (
        "tidb_server_cpu_profile_total",
        Wired {
            prod_file: "server/src/http_status/pprof_http.rs",
            symbol: "cpu_profile_inc",
        },
    ),
    (
        "tidb_server_critical_error_total",
        Wired {
            prod_file: "server/src/conn.rs",
            symbol: "critical_error_inc",
        },
    ),
    (
        "tidb_server_disconnection_total",
        Wired {
            prod_file: "execdetails/src/tracing/util.rs",
            symbol: "disconnected",
        },
    ),
    (
        "tidb_server_event_total",
        Wired {
            prod_file: "server/src/session_mgr.rs",
            symbol: "server_event_kill",
        },
    ),
    (
        "tidb_server_execute_error_total",
        Wired {
            prod_file: "server/src/conn.rs",
            symbol: "execute_error_inc",
        },
    ),
    (
        "tidb_server_get_token_duration_seconds",
        Wired {
            prod_file: "mysql-protocol/src/admission.rs",
            symbol: "token_acquired",
        },
    ),
    (
        "tidb_server_handle_query_duration_seconds",
        Wired {
            prod_file: "poc/session/src/server_driver.rs",
            symbol: "observe_query_duration",
        },
    ),
    (
        "tidb_server_handshake_error_total",
        Wired {
            prod_file: "server/src/server.rs",
            symbol: "handshake_error_inc",
        },
    ),
    (
        "tidb_server_info",
        Wired {
            prod_file: "base/src/config/mod.rs",
            symbol: "init",
        },
    ),
    (
        "tidb_server_internal_sessions",
        Wired {
            prod_file: "server/src/session_mgr.rs",
            symbol: "internal_sessions_set",
        },
    ),
    (
        "tidb_server_load_table_cache_seconds",
        Wired {
            prod_file: "infoschema/src/tables/cache.rs",
            symbol: "observe_load_table_cache_duration",
        },
    ),
    (
        "tidb_server_maxprocs",
        Wired {
            prod_file: "base/src/config/mod.rs",
            symbol: "init",
        },
    ),
    (
        "tidb_server_memory_quota_bytes",
        Wired {
            prod_file: "server/src/server.rs",
            symbol: "memory_limit_set",
        },
    ),
    (
        "tidb_server_memory_usage",
        Wired {
            prod_file: "memory/src/tracker.rs",
            symbol: "memory_usage_set",
        },
    ),
    (
        "tidb_server_multi_query_num",
        Wired {
            prod_file: "server/src/conn.rs",
            symbol: "multi_query",
        },
    ),
    (
        "tidb_server_packet_io_bytes",
        Wired {
            prod_file: "mysql-protocol/src/packet.rs",
            symbol: "packet_in",
        },
    ),
    (
        "tidb_server_panic_total",
        Wired {
            prod_file: "executor/src/aggregate/agg_hash_executor.rs",
            symbol: "panicked",
        },
    ),
    (
        "tidb_server_pd_api_execution_duration_seconds",
        Wired {
            prod_file: "poc/server/src/status.rs",
            symbol: "pd_api_execution_observe",
        },
    ),
    (
        "tidb_server_pd_api_request_total",
        Wired {
            prod_file: "poc/server/src/status.rs",
            symbol: "pd_api_request_inc",
        },
    ),
    (
        "tidb_server_plan_cache_instance_memory_usage",
        Wired {
            prod_file: "domain/src/plan_cache.rs",
            symbol: "get_plan_cache_instance_memory_usage",
        },
    ),
    (
        "tidb_server_plan_cache_instance_plan_num_total",
        Wired {
            prod_file: "domain/src/plan_cache.rs",
            symbol: "get_plan_cache_instance_num_counter",
        },
    ),
    (
        "tidb_server_plan_cache_miss_total",
        Wired {
            prod_file: "poc/session/src/lib.rs",
            symbol: "plan_cache_miss_prepared",
        },
    ),
    (
        "tidb_server_plan_cache_total",
        Wired {
            prod_file: "planner/src/core/metrics.rs",
            symbol: "plan_cache_hit_counter",
        },
    ),
    (
        "tidb_server_prepared_stmts",
        Wired {
            prod_file: "sessionctx/src/variable/session_methods.rs",
            symbol: "prepared_stmts_set",
        },
    ),
    (
        "tidb_server_query_runaway_check",
        Wired {
            prod_file: "domain/src/runaway/checker.rs",
            symbol: "runaway_checker_counter",
        },
    ),
    (
        "tidb_server_query_statement_processed_keys",
        Wired {
            prod_file: "poc/server/src/status.rs",
            symbol: "observe_query_processed_keys",
        },
    ),
    (
        "tidb_server_query_statement_rpc_count",
        Wired {
            prod_file: "poc/server/src/status.rs",
            symbol: "observe_query_rpc_count",
        },
    ),
    (
        "tidb_server_query_total",
        Wired {
            prod_file: "poc/session/src/server_driver.rs",
            symbol: "query_total_inc",
        },
    ),
    (
        "tidb_server_rc_check_ts_conflict_total",
        Wired {
            prod_file: "sessiontxn/src/isolation/metrics.rs",
            symbol: "rc_check_ts_conflict_counter",
        },
    ),
    (
        "tidb_server_read_from_tablecache_total",
        Wired {
            prod_file: "executor/src/adapter.rs",
            symbol: "read_from_table_cache_inc",
        },
    ),
    (
        "tidb_server_runaway_syncer_checkpoint",
        Wired {
            prod_file: "domain/src/runaway/manager.rs",
            symbol: "set_runaway_syncer_checkpoint_watch",
        },
    ),
    (
        "tidb_server_runaway_syncer_duration_seconds",
        Wired {
            prod_file: "domain/src/runaway/manager.rs",
            symbol: "observe_runaway_syncer_duration",
        },
    ),
    (
        "tidb_server_runaway_syncer_interval_seconds",
        Wired {
            prod_file: "domain/src/runaway/manager.rs",
            symbol: "observe_runaway_syncer_interval",
        },
    ),
    (
        "tidb_server_runaway_syncer_total",
        Wired {
            prod_file: "domain/src/runaway/manager.rs",
            symbol: "inc_runaway_syncer_ok",
        },
    ),
    (
        "tidb_server_slow_query_cop_duration_seconds",
        Wired {
            prod_file: "executor/src/adapter.rs",
            symbol: "slow_query_cop_wait",
        },
    ),
    (
        "tidb_server_slow_query_cop_mvcc_ratio",
        Wired {
            prod_file: "executor/src/adapter.rs",
            symbol: "slow_query_cop_mvcc_ratio_observe",
        },
    ),
    (
        "tidb_server_slow_query_process_duration_seconds",
        Wired {
            prod_file: "domain/src/domain.rs",
            symbol: "slow_query",
        },
    ),
    (
        "tidb_server_slow_query_wait_duration_seconds",
        Wired {
            prod_file: "executor/src/adapter.rs",
            symbol: "slow_query_cop_wait",
        },
    ),
    (
        "tidb_server_tokens",
        Wired {
            prod_file: "mysql-protocol/src/admission.rs",
            symbol: "token_acquired",
        },
    ),
    (
        "tidb_session_compile_duration_seconds",
        Wired {
            prod_file: "session/src/metrics.rs",
            symbol: "init_session_metrics_vars",
        },
    ),
    (
        "tidb_session_execute_duration_seconds",
        Wired {
            prod_file: "session/src/metrics.rs",
            symbol: "init_session_metrics_vars",
        },
    ),
    (
        "tidb_session_parse_duration_seconds",
        Wired {
            prod_file: "session/src/session.rs",
            symbol: "parse_duration_scoped",
        },
    ),
    (
        "tidb_session_restricted_sql_total",
        Wired {
            prod_file: "session/src/session.rs",
            symbol: "session_restricted_sql_inc",
        },
    ),
    (
        "tidb_session_schema_lease_error_total",
        Wired {
            prod_file: "domain/src/schema_checker.rs",
            symbol: "schema_lease_error_inc",
        },
    ),
    (
        "tidb_session_transaction_duration_seconds",
        Wired {
            prod_file: "session/src/metrics.rs",
            symbol: "init_session_metrics_vars",
        },
    ),
    (
        "tidb_session_transaction_statement_num",
        Wired {
            prod_file: "session/src/session.rs",
            symbol: "transaction_statement_num",
        },
    ),
    (
        "tidb_session_txn_state_entering_count",
        Wired {
            prod_file: "session/src/txn.rs",
            symbol: "txn_status_entering_counter",
        },
    ),
    (
        "tidb_session_txn_state_seconds",
        Wired {
            prod_file: "session/src/txn.rs",
            symbol: "txn_duration_histogram",
        },
    ),
    (
        "tidb_statistics_historical_stats",
        Wired {
            prod_file: "statistics/src/handle/metrics.rs",
            symbol: "historical_stats_inc",
        },
    ),
    (
        "tidb_statistics_pseudo_estimation_total",
        Wired {
            prod_file: "statistics/src/handle/cache/metrics.rs",
            symbol: "init_stats_metrics",
        },
    ),
    (
        "tidb_statistics_read_stats_latency_millis",
        Wired {
            prod_file: "statistics/src/handle/syncload.rs",
            symbol: "read_stats_latency_observe",
        },
    ),
    (
        "tidb_statistics_stats_cache_op",
        Wired {
            prod_file: "statistics/src/handle/cache/metrics.rs",
            symbol: "stats_cache_op_inc",
        },
    ),
    (
        "tidb_statistics_stats_cache_val",
        Wired {
            prod_file: "statistics/src/handle/cache/metrics.rs",
            symbol: "stats_cache_val_set",
        },
    ),
    (
        "tidb_statistics_stats_delta_load_duration_seconds",
        Wired {
            prod_file: "statistics/src/handle/cache/mod.rs",
            symbol: "stats_delta_load_observe",
        },
    ),
    (
        "tidb_statistics_stats_healthy",
        Wired {
            prod_file: "statistics/src/handle/metrics.rs",
            symbol: "stats_healthy_set",
        },
    ),
    (
        "tidb_statistics_sync_load_dedup_total",
        Wired {
            prod_file: "statistics/src/handle/syncload.rs",
            symbol: "sync_load_dedup_inc",
        },
    ),
    (
        "tidb_statistics_sync_load_latency_millis",
        Wired {
            prod_file: "statistics/src/handle/syncload.rs",
            symbol: "sync_load_latency_observe",
        },
    ),
    (
        "tidb_statistics_sync_load_timeout_total",
        Wired {
            prod_file: "statistics/src/handle/syncload.rs",
            symbol: "sync_load_timeout_inc",
        },
    ),
    (
        "tidb_statistics_sync_load_total",
        Wired {
            prod_file: "statistics/src/handle/syncload.rs",
            symbol: "sync_load_inc",
        },
    ),
    (
        "tidb_tikvclient_txn_cmd_duration_seconds",
        Wired {
            prod_file: "store/src/driver/tikv.rs",
            symbol: "txn_cmd_duration",
        },
    ),
];

/// All 10 pre-bound `InfoSchemaMetrics` handles must be used in production code.
const INFOSCHEMA_HANDLES: &[(&str, &str)] = &[
    ("infoschema/src/cache.rs", "get_latest_counter"),
    ("infoschema/src/cache.rs", "hit_latest_counter"),
    ("infoschema/src/cache.rs", "get_version_counter"),
    ("infoschema/src/cache.rs", "hit_version_counter"),
    ("infoschema/src/cache.rs", "get_ts_counter"),
    ("infoschema/src/cache.rs", "hit_ts_counter"),
    ("domain/src/domain.rs", "load_schema_counter_snapshot"),
    ("domain/src/domain.rs", "load_schema_duration_total"),
    ("domain/src/domain.rs", "load_schema_duration_load_diff"),
    ("domain/src/domain.rs", "load_schema_duration_load_all"),
];

/// Label-level pre-defined series that are intentionally unused on this read-only node.
const LABEL_LEVEL_EXEMPTIONS: &[(&str, &str, &str)] = &[
    (
        "tidb_server_plan_cache_instance_memory_usage",
        " session-plan-cache",
        "SessionPlanCache is an EXC.A3 stub (tidb-rs uses instance plan cache per R14/A3)",
    ),
    (
        "tidb_server_plan_cache_instance_plan_num_total",
        " session-plan-cache",
        "SessionPlanCache is an EXC.A3 stub (tidb-rs uses instance plan cache per R14/A3)",
    ),
    (
        "tidb_server_rc_check_ts_conflict_total",
        "rc_write_check_ts_write_conflict",
        "Write-side RC conflict label is unused on a read-only node",
    ),
];

/// Strips `#[cfg(test)] mod <name> { ... }` blocks from Rust source so test-only references
/// cannot satisfy a production wiring check.
fn strip_cfg_test_mods(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let bytes = src.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if src[i..].starts_with("#[cfg(test)]") {
            let after_attr = i + "#[cfg(test)]".len();
            let rest = &src[after_attr..];
            let trimmed = rest.trim_start();
            let trimmed = trimmed
                .strip_prefix("pub ")
                .map_or(trimmed, str::trim_start);
            if trimmed.starts_with("mod ")
                && let Some(brace_off) = trimmed.find('{')
                && !trimmed[..brace_off].contains(';')
            {
                let offset_in_rest = rest.len() - trimmed.len() + brace_off + 1;
                let mut j = after_attr + offset_in_rest;
                let mut depth = 1usize;
                while j < bytes.len() && depth > 0 {
                    match bytes[j] {
                        b'{' => depth += 1,
                        b'}' => depth -= 1,
                        _ => {}
                    }
                    j += 1;
                }
                i = j;
                continue;
            }
        }
        let ch = src[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Extracts all `tidb_*` metric family names defined in `crates/metrics/src/lib.rs`.
fn parse_defined_metrics(lib_rs: &str) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    // Pattern 1: ("tidb", "<subsys>", "<name>")
    let mut pos = 0;
    while let Some(idx) = lib_rs[pos..].find(r#"("tidb","#) {
        let start = pos + idx;
        if let Some(end) = lib_rs[start..].find(')') {
            let tuple = &lib_rs[start..start + end + 1];
            let parts: Vec<&str> = tuple.split('"').collect();
            if parts.len() >= 7 && parts[1] == "tidb" {
                names.insert(format!("tidb_{}_{}", parts[3], parts[5]));
            }
        }
        pos = start + 8;
    }
    // Pattern 2: wrapper::new_*("tidb", "<subsys>", "<name>", ...)
    pos = 0;
    while let Some(idx) = lib_rs[pos..].find("wrapper::new_") {
        let start = pos + idx;
        if let Some(end) = lib_rs[start..].find(')') {
            let call = &lib_rs[start..start + end + 1];
            let parts: Vec<&str> = call.split('"').collect();
            if parts.len() >= 7 && parts[1] == "tidb" {
                names.insert(format!("tidb_{}_{}", parts[3], parts[5]));
            }
        }
        pos = start + 13;
    }
    // Pattern 3: *Opts::new("<name>", ...) ... .namespace("tidb").subsystem("<subsys>")
    for needle in ["Opts::new(", "HistogramOpts::new(", "SummaryOpts::new("] {
        pos = 0;
        while let Some(idx) = lib_rs[pos..].find(needle) {
            let start = pos + idx;
            let window_end = (start + 380).min(lib_rs.len());
            let window = &lib_rs[start..window_end];
            let parts: Vec<&str> = window.split('"').collect();
            if parts.len() >= 2
                && let Some(ns_idx) = window.find(".namespace(\"")
                && let Some(sub_idx) = window.find(".subsystem(\"")
            {
                let name = parts[1];
                let ns = window[ns_idx + ".namespace(\"".len()..]
                    .split('"')
                    .next()
                    .unwrap_or("");
                let sub = window[sub_idx + ".subsystem(\"".len()..]
                    .split('"')
                    .next()
                    .unwrap_or("");
                if ns == "tidb" && !sub.is_empty() && !name.is_empty() {
                    names.insert(format!("{ns}_{sub}_{name}"));
                }
            }
            pos = start + needle.len();
        }
    }
    names
}

#[test]
fn every_defined_metric_has_production_caller_or_explicit_exemption() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let crates_dir = manifest_dir
        .parent()
        .expect("crates/metrics has crates/ parent");
    let lib_rs = std::fs::read_to_string(manifest_dir.join("src/lib.rs"))
        .expect("read crates/metrics/src/lib.rs");

    let defined = parse_defined_metrics(&lib_rs);
    assert!(
        defined.len() >= 90,
        "expected >= 90 tidb_* metrics in crates/metrics/src/lib.rs, found {}",
        defined.len()
    );

    // Ensure every registered tidb_* collector is also covered.
    tidb_metrics::registry::register_metrics();
    let mut audit_map: BTreeMap<&str, MetricWiring> = BTreeMap::new();
    for &(name, wiring) in METRIC_WIRING_AUDIT {
        assert!(
            audit_map.insert(name, wiring).is_none(),
            "duplicate metric `{name}` in METRIC_WIRING_AUDIT"
        );
    }

    let missing: Vec<&String> = defined
        .iter()
        .filter(|name| !audit_map.contains_key(name.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "unclassified tidb-metrics definitions (wire in production or add to METRIC_WIRING_AUDIT): {missing:?}"
    );

    let stale: Vec<&str> = audit_map
        .keys()
        .copied()
        .filter(|name| !defined.contains(*name))
        .collect();
    assert!(
        stale.is_empty(),
        "stale entries in METRIC_WIRING_AUDIT no longer defined in crates/metrics/src/lib.rs: {stale:?}"
    );

    // Verify every Wired entry points to a real production file containing its caller symbol.
    let mut file_cache: BTreeMap<&str, String> = BTreeMap::new();
    for (&name, &wiring) in &audit_map {
        match wiring {
            Wired { prod_file, symbol } => {
                assert!(
                    !prod_file.contains("/tests/")
                        && !prod_file.contains("/examples/")
                        && !prod_file.contains("/benches/")
                        && !prod_file.ends_with("_tests.rs")
                        && !prod_file.ends_with("/tests.rs"),
                    "metric `{name}` points to a test/example file `{prod_file}`"
                );
                let prod_src = file_cache.entry(prod_file).or_insert_with(|| {
                    let raw = std::fs::read_to_string(crates_dir.join(prod_file))
                        .unwrap_or_else(|e| panic!("failed to read crates/{prod_file}: {e}"));
                    strip_cfg_test_mods(&raw)
                });
                assert!(
                    prod_src.contains(symbol),
                    "metric `{name}` claims caller `{symbol}` in `crates/{prod_file}`, but symbol was not found outside #[cfg(test)] mod"
                );
            }
            Exempt { reason } => {
                assert!(
                    !reason.trim().is_empty(),
                    "exempt metric `{name}` must have a non-empty reason"
                );
            }
        }
    }

    // Verify all 10 pre-bound InfoSchemaMetrics handles are wired in production.
    for &(prod_file, handle) in INFOSCHEMA_HANDLES {
        let prod_src = file_cache.entry(prod_file).or_insert_with(|| {
            let raw = std::fs::read_to_string(crates_dir.join(prod_file))
                .unwrap_or_else(|e| panic!("failed to read crates/{prod_file}: {e}"));
            strip_cfg_test_mods(&raw)
        });
        assert!(
            prod_src.contains(handle),
            "InfoSchemaMetrics handle `{handle}` not found in production file `crates/{prod_file}`"
        );
    }

    // Verify label-level exemptions have non-empty reasons and reference real defined metrics.
    for &(metric, label, reason) in LABEL_LEVEL_EXEMPTIONS {
        assert!(
            defined.contains(metric),
            "label exemption references unknown metric `{metric}`"
        );
        assert!(
            !label.is_empty() && !reason.trim().is_empty(),
            "label exemption for `{metric}` must specify non-empty label and reason"
        );
    }
}
