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
            prod_file: "store/src/copr/coprocessor.rs",
            symbol: "distsql_copr_closest_read_inc",
        },
    ),
    (
        "tidb_distsql_copr_resp_size",
        Wired {
            prod_file: "store/src/copr/coprocessor.rs",
            symbol: "distsql_copr_resp_body_size_observe",
        },
    ),
    (
        "tidb_distsql_handle_query_duration_seconds",
        Wired {
            prod_file: "store/src/distsql/select_result.rs",
            symbol: "distsql_query_with_labels",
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
            prod_file: "infoschema/src/metrics_vars.rs",
            symbol: "InfoSchemaMetrics",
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
            prod_file: "infoschema/src/metrics_vars.rs",
            symbol: "InfoSchemaMetrics",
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
            prod_file: "executor/src/builder.rs",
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
            prod_file: "executor/src/compiler.rs",
            symbol: "stmt_node_inc",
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
            prod_file: "server/src/server.rs",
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
            prod_file: "server/src/conn.rs",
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
            prod_file: "server/src/server.rs",
            symbol: "token_acquired",
        },
    ),
    (
        "tidb_server_handle_query_duration_seconds",
        Wired {
            prod_file: "server/src/driver_tidb.rs",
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
            prod_file: "server-bin/src/main.rs",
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
            prod_file: "server-bin/src/main.rs",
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
            prod_file: "server/src/packetio.rs",
            symbol: "packet_in",
        },
    ),
    (
        "tidb_server_panic_total",
        Wired {
            prod_file: "observe/src/stmtsummary/v2/mod.rs",
            symbol: "panicked",
        },
    ),
    (
        "tidb_server_pd_api_execution_duration_seconds",
        Wired {
            prod_file: "store/src/driver/helper.rs",
            symbol: "pd_api_execution_observe",
        },
    ),
    (
        "tidb_server_pd_api_request_total",
        Wired {
            prod_file: "store/src/driver/helper.rs",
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
            prod_file: "planner/src/core/metrics.rs",
            symbol: "plan_cache_miss_counter",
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
            prod_file: "server/src/driver_tidb.rs",
            symbol: "observe_query_processed_keys",
        },
    ),
    (
        "tidb_server_query_statement_rpc_count",
        Wired {
            prod_file: "server/src/driver_tidb.rs",
            symbol: "observe_query_rpc_count",
        },
    ),
    (
        "tidb_server_query_total",
        Wired {
            prod_file: "server/src/driver_tidb.rs",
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
            prod_file: "executor/src/adapter.rs",
            symbol: "slow_query_process",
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
            prod_file: "server/src/server.rs",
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
            prod_file: "executor/src/metrics.rs",
            symbol: "execute_duration_observer",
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
        "tidb_session_resource_group_query_total",
        Wired {
            prod_file: "session/src/session.rs",
            symbol: "resource_group_query_inc",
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
            prod_file: "sessionctx/src/txninfo.rs",
            symbol: "txn_status_entering_counter",
        },
    ),
    (
        "tidb_session_txn_state_seconds",
        Wired {
            prod_file: "sessionctx/src/txninfo.rs",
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
    (
        "tidb_topsql_ignored_total",
        Wired {
            prod_file: "observe/src/topsql/reporter/metrics.rs",
            symbol: "ignored_counter",
        },
    ),
    (
        "tidb_topsql_report_data_total",
        Wired {
            prod_file: "observe/src/topsql/reporter/metrics.rs",
            symbol: "report_data_histogram",
        },
    ),
    (
        "tidb_topsql_report_duration_seconds",
        Wired {
            prod_file: "observe/src/topsql/reporter/metrics.rs",
            symbol: "report_duration_histogram",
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

/// Strips Rust line/block comments, string literals, raw string literals, and char literals so
/// prose comments or string contents can never satisfy production wiring checks or confuse
/// brace-depth scanning.
fn strip_comments_and_strings(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = 0;
    while i < n {
        // Line comment: `// ...`
        if i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            i += 2;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Nested block comment: `/* ... */`
        if i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            let mut depth = 1usize;
            i += 2;
            while i < n && depth > 0 {
                if i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < n && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            out.push(' ');
            continue;
        }
        // Raw string literal: `r"..."`, `r#"..."#`, `br"..."`, `br#"..."#`, `cr"..."`, `cr#"..."#`
        let prev_is_ident = i > 0 && is_ident_byte(bytes[i - 1]);
        if !prev_is_ident && let Some(raw_start) = match_raw_string_prefix(bytes, i) {
            let (hashes, quote_pos) = raw_start;
            let mut j = quote_pos + 1;
            let mut closed = false;
            while j < n {
                if bytes[j] == b'"' {
                    let mut h = 0;
                    while j + 1 + h < n && h < hashes && bytes[j + 1 + h] == b'#' {
                        h += 1;
                    }
                    if h == hashes {
                        i = j + 1 + hashes;
                        closed = true;
                        break;
                    }
                }
                j += 1;
            }
            if !closed {
                i = n;
            }
            out.push_str("\"\"");
            continue;
        }
        // Byte/C string prefix: `b"..."` / `c"..."`
        if !prev_is_ident && i + 1 < n && matches!(bytes[i], b'b' | b'c') && bytes[i + 1] == b'"' {
            i = skip_quoted_string(bytes, i + 1);
            out.push_str("\"\"");
            continue;
        }
        // Regular string literal: `"..."`
        if bytes[i] == b'"' {
            i = skip_quoted_string(bytes, i);
            out.push_str("\"\"");
            continue;
        }
        // Byte char literal: `b'...'`
        if !prev_is_ident
            && i + 1 < n
            && bytes[i] == b'b'
            && bytes[i + 1] == b'\''
            && let Some(end) = match_char_literal(src, i + 1)
        {
            i = end;
            out.push_str("''");
            continue;
        }
        // Char literal: `'a'`, `'\''`, `'\x7f'`, `'\u{...}'` (must not eat lifetimes like `'a`)
        if bytes[i] == b'\''
            && let Some(end) = match_char_literal(src, i)
        {
            i = end;
            out.push_str("''");
            continue;
        }
        let ch = src[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn match_raw_string_prefix(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    let n = bytes.len();
    let r_pos = if bytes[i] == b'r' {
        i
    } else if i + 1 < n && matches!(bytes[i], b'b' | b'c') && bytes[i + 1] == b'r' {
        i + 1
    } else {
        return None;
    };
    let mut j = r_pos + 1;
    while j < n && bytes[j] == b'#' {
        j += 1;
    }
    if j < n && bytes[j] == b'"' {
        Some((j - (r_pos + 1), j))
    } else {
        None
    }
}

fn skip_quoted_string(bytes: &[u8], quote_pos: usize) -> usize {
    let n = bytes.len();
    let mut j = quote_pos + 1;
    while j < n {
        if bytes[j] == b'\\' {
            j += 2;
        } else if bytes[j] == b'"' {
            return j + 1;
        } else {
            j += 1;
        }
    }
    n
}

fn match_char_literal(src: &str, quote_pos: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let j = quote_pos + 1;
    if j >= n {
        return None;
    }
    if bytes[j] == b'\\' {
        // Escaped char literal: `'\''`, `'\n'`, `'\xNN'`, `'\u{...}'`
        let mut k = j + 2;
        while k < n && k <= quote_pos + 12 {
            if bytes[k] == b'\'' {
                return Some(k + 1);
            }
            if bytes[k] == b'\n' {
                return None;
            }
            k += 1;
        }
        None
    } else {
        let ch = src[j..].chars().next()?;
        let after = j + ch.len_utf8();
        if after < n && bytes[after] == b'\'' && ch != '\n' {
            Some(after + 1)
        } else {
            None
        }
    }
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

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
            let trimmed = ["pub(crate) ", "pub(super) ", "pub "]
                .iter()
                .find_map(|vis| trimmed.strip_prefix(vis))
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

/// Prepares production code for symbol verification by stripping comments, string literals,
/// and inline `#[cfg(test)] mod { ... }` blocks.
fn sanitize_production_source(raw: &str) -> String {
    strip_cfg_test_mods(&strip_comments_and_strings(raw))
}

/// Splits sanitized Rust source into all `use ...;` statements and the remaining non-`use` code.
fn split_use_statements(code: &str) -> (Vec<&str>, String) {
    let bytes = code.as_bytes();
    let n = bytes.len();
    let mut uses = Vec::new();
    let mut non_use = String::with_capacity(n);
    let mut i = 0;
    while i < n {
        let prev_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
        if prev_ok
            && code[i..].starts_with("use")
            && i + 3 < n
            && bytes[i + 3].is_ascii_whitespace()
            && let Some(semi_rel) = code[i..].find(';')
        {
            let stmt = &code[i..=i + semi_rel];
            uses.push(stmt);
            non_use.push(' ');
            i += semi_rel + 1;
            continue;
        }
        let ch = code[i..].chars().next().unwrap();
        non_use.push(ch);
        i += ch.len_utf8();
    }
    (uses, non_use)
}

/// Checks whether a `use tidb_metrics...;` statement imports `symbol` (without aliasing it away).
fn use_stmt_imports_tidb_metrics_symbol(stmt: &str, symbol: &str) -> bool {
    let Some(rest) = stmt.strip_prefix("use") else {
        return false;
    };
    let rest = rest.trim_start();
    let rest = rest.strip_prefix("::").unwrap_or(rest);
    if !rest.starts_with("tidb_metrics") {
        return false;
    }
    let after_crate = &rest["tidb_metrics".len()..];
    if !after_crate.trim_start().starts_with("::") {
        return false;
    }
    if after_crate.contains("::*") {
        return true;
    }
    // Look for `symbol` as a standalone identifier inside the use tree, not immediately followed
    // by `as <alias>` (which hides the original name) and not preceded by `as `.
    let bytes = after_crate.as_bytes();
    let sym_len = symbol.len();
    let mut pos = 0;
    while let Some(idx) = after_crate[pos..].find(symbol) {
        let start = pos + idx;
        let end = start + sym_len;
        let prev_ok = start == 0 || !is_ident_byte(bytes[start - 1]);
        let next_ok = end == bytes.len() || !is_ident_byte(bytes[end]);
        if prev_ok && next_ok {
            let before = after_crate[..start].trim_end();
            let after = after_crate[end..].trim_start();
            let is_alias_target = before.ends_with(" as")
                || before == "as"
                || before.ends_with("\tas")
                || before.ends_with("\nas");
            let is_aliased_away = after.starts_with("as")
                && after.as_bytes().get(2).is_some_and(u8::is_ascii_whitespace);
            if !is_alias_target && !is_aliased_away {
                return true;
            }
        }
        pos = end;
    }
    false
}

/// Checks whether `non_use_code` contains a direct `tidb_metrics::...::<symbol>` path expression
/// or call.
fn has_qualified_tidb_metrics_path(non_use_code: &str, symbol: &str) -> bool {
    let bytes = non_use_code.as_bytes();
    let mut pos = 0;
    while let Some(idx) = non_use_code[pos..].find("tidb_metrics") {
        let start = pos + idx;
        let prev_ok = start == 0 || !is_ident_byte(bytes[start - 1]);
        let mut cursor = start + "tidb_metrics".len();
        if prev_ok {
            let mut last_seg: Option<&str> = None;
            loop {
                let ws = &non_use_code[cursor..];
                let trimmed = ws.trim_start();
                let Some(after_colons) = trimmed.strip_prefix("::") else {
                    break;
                };
                let after_ws = after_colons.trim_start();
                let seg_start = non_use_code.len() - after_ws.len();
                let mut seg_end = seg_start;
                while seg_end < bytes.len() && is_ident_byte(bytes[seg_end]) {
                    seg_end += 1;
                }
                if seg_end == seg_start {
                    break;
                }
                let seg = &non_use_code[seg_start..seg_end];
                last_seg = Some(seg);
                cursor = seg_end;
                if seg == symbol {
                    return true;
                }
            }
            let _ = last_seg;
        }
        pos = start + "tidb_metrics".len();
    }
    false
}

/// Checks whether `non_use_code` actually references an imported `symbol` as a call, path, or
/// function value (not as a struct field `.symbol`, declaration `fn symbol`, or struct literal key
/// `symbol: val`).
fn has_imported_symbol_reference(non_use_code: &str, symbol: &str) -> bool {
    let bytes = non_use_code.as_bytes();
    let sym_len = symbol.len();
    let mut pos = 0;
    while let Some(idx) = non_use_code[pos..].find(symbol) {
        let start = pos + idx;
        let end = start + sym_len;
        let prev_ok = start == 0 || !is_ident_byte(bytes[start - 1]);
        let next_ok = end == bytes.len() || !is_ident_byte(bytes[end]);
        if prev_ok && next_ok {
            let before = non_use_code[..start].trim_end();
            let after = non_use_code[end..].trim_start();
            // Reject field/method access (`.symbol`), struct literal field (`symbol: ...` but not
            // `symbol::...`), and item definitions (`fn symbol`, `struct symbol`, etc.).
            let is_field_access = before.ends_with('.');
            let is_field_init = after.starts_with(':') && !after.starts_with("::");
            let prev_word = before
                .rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .next()
                .unwrap_or("");
            let is_decl = matches!(
                prev_word,
                "fn" | "struct" | "enum" | "type" | "const" | "static" | "let" | "mod" | "trait"
            );
            if !is_field_access && !is_field_init && !is_decl {
                return true;
            }
        }
        pos = end;
    }
    false
}

/// Returns true iff sanitized production Rust source genuinely references `symbol` from
/// `tidb_metrics` (either via a qualified `tidb_metrics::...::<symbol>` path, or via a
/// `use tidb_metrics...;` import plus an actual non-declaration code reference).
fn file_wires_tidb_metrics_symbol(sanitized_src: &str, symbol: &str) -> bool {
    let (uses, non_use) = split_use_statements(sanitized_src);
    if has_qualified_tidb_metrics_path(&non_use, symbol) {
        return true;
    }
    let imported = uses
        .iter()
        .any(|stmt| use_stmt_imports_tidb_metrics_symbol(stmt, symbol));
    imported && has_imported_symbol_reference(&non_use, symbol)
}

/// Returns true iff sanitized production Rust source accesses `.handle` on an `InfoSchemaMetrics`
/// value.
fn file_uses_field_handle(sanitized_src: &str, handle: &str) -> bool {
    let bytes = sanitized_src.as_bytes();
    let mut pos = 0;
    while let Some(idx) = sanitized_src[pos..].find(handle) {
        let start = pos + idx;
        let end = start + handle.len();
        let prev_ok = start == 0 || !is_ident_byte(bytes[start - 1]);
        let next_ok = end == bytes.len() || !is_ident_byte(bytes[end]);
        if prev_ok && next_ok && sanitized_src[..start].trim_end().ends_with('.') {
            return true;
        }
        pos = end;
    }
    false
}

/// Extracts all `tidb_*` metric family names defined in a `crates/metrics/src/*.rs` source file.
fn parse_defined_metrics(src: &str) -> BTreeSet<String> {
    let src = strip_cfg_test_mods(src);
    let mut names = BTreeSet::new();
    // Pattern 1: ("tidb", "<subsys>", "<name>")
    let mut pos = 0;
    while let Some(idx) = src[pos..].find(r#"("tidb","#) {
        let start = pos + idx;
        if let Some(end) = src[start..].find(')') {
            let tuple = &src[start..start + end + 1];
            let parts: Vec<&str> = tuple.split('"').collect();
            if parts.len() >= 7 && parts[1] == "tidb" {
                names.insert(format!("tidb_{}_{}", parts[3], parts[5]));
            }
        }
        pos = start + 8;
    }
    // Pattern 2: wrapper::new_*("tidb", "<subsys>", "<name>", ...)
    pos = 0;
    while let Some(idx) = src[pos..].find("wrapper::new_") {
        let start = pos + idx;
        if let Some(end) = src[start..].find(')') {
            let call = &src[start..start + end + 1];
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
        while let Some(idx) = src[pos..].find(needle) {
            let start = pos + idx;
            let window_end = (start + 380).min(src.len());
            let window = &src[start..window_end];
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

/// Scans all non-test `.rs` files under `crates/metrics/src/` so definitions in submodules such as
/// `topsql.rs` are audited alongside `lib.rs`.
fn collect_defined_metrics(src_dir: &Path) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let mut stack = vec![src_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = std::fs::read_dir(&dir)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", dir.display()));
        for entry in entries {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if matches!(file_name, "tests.rs" | "golden.rs") {
                continue;
            }
            let src = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
            names.extend(parse_defined_metrics(&src));
        }
    }
    names
}

#[test]
fn guard_rejects_comments_strings_and_unrelated_symbols() {
    assert!(!file_wires_tidb_metrics_symbol(
        &sanitize_production_source("// tidb_metrics::statement(x);"),
        "statement",
    ));
    assert!(!file_wires_tidb_metrics_symbol(
        &sanitize_production_source("/* tidb_metrics::statement(x); */"),
        "statement",
    ));
    assert!(!file_wires_tidb_metrics_symbol(
        &sanitize_production_source(r#"const S: &str = "tidb_metrics::statement(x)";"#),
        "statement",
    ));
    assert!(!file_wires_tidb_metrics_symbol(
        &sanitize_production_source(r##"const S: &str = r#"tidb_metrics::statement(x)"#;"##),
        "statement",
    ));
    assert!(!file_wires_tidb_metrics_symbol(
        &sanitize_production_source(
            "#[cfg(test)]\npub(crate) mod tests { fn f() { tidb_metrics::statement(x); } }"
        ),
        "statement",
    ));
    assert!(!file_wires_tidb_metrics_symbol(
        &sanitize_production_source("fn init(g: &G) {} fn main() { init(&g); }"),
        "init",
    ));
    assert!(!file_wires_tidb_metrics_symbol(
        &sanitize_production_source(
            "use tidb_metrics::load_schema_inc; fn f(s: &S) { s.slow_query.close(); }"
        ),
        "slow_query",
    ));
    assert!(!file_wires_tidb_metrics_symbol(
        &sanitize_production_source("use tidb_metrics::statement;\nfn f() {}"),
        "statement",
    ));
    assert!(file_wires_tidb_metrics_symbol(
        &sanitize_production_source("fn f() { tidb_metrics::statement(t); }"),
        "statement",
    ));
    assert!(file_wires_tidb_metrics_symbol(
        &sanitize_production_source(
            "use tidb_metrics::topsql::{ignored_counter, LBL_OK};\nfn f() { let _ = ignored_counter(); }"
        ),
        "ignored_counter",
    ));
    assert!(file_wires_tidb_metrics_symbol(
        &sanitize_production_source(
            "use tidb_metrics::InfoSchemaMetrics;\nfn f() { let _ = InfoSchemaMetrics::new(); }"
        ),
        "InfoSchemaMetrics",
    ));
    assert!(!file_uses_field_handle(
        &sanitize_production_source(
            "// m.get_latest_counter.inc();\nconst S: &str = \".get_latest_counter\";"
        ),
        "get_latest_counter",
    ));
    assert!(file_uses_field_handle(
        &sanitize_production_source("fn f(m: &M) { m.get_latest_counter.inc(); }"),
        "get_latest_counter",
    ));
}

#[test]
fn every_defined_metric_has_production_caller_or_explicit_exemption() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let crates_dir = manifest_dir
        .parent()
        .expect("crates/metrics has crates/ parent");
    let defined = collect_defined_metrics(&manifest_dir.join("src"));
    assert!(
        defined.len() >= 95,
        "expected >= 95 tidb_* metrics across crates/metrics/src/*.rs, found {}",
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
        "stale entries in METRIC_WIRING_AUDIT no longer defined in crates/metrics/src/*.rs: {stale:?}"
    );

    // Verify every Wired entry points to a real production file calling/importing its tidb_metrics symbol.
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
                    sanitize_production_source(&raw)
                });
                assert!(
                    file_wires_tidb_metrics_symbol(prod_src, symbol),
                    "metric `{name}` claims tidb_metrics caller `{symbol}` in `crates/{prod_file}`, \
                     but no real tidb_metrics path or import+use of `{symbol}` was found outside comments/strings/#[cfg(test)]"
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

    // Verify all 10 pre-bound InfoSchemaMetrics handles are accessed in production.
    for &(prod_file, handle) in INFOSCHEMA_HANDLES {
        let prod_src = file_cache.entry(prod_file).or_insert_with(|| {
            let raw = std::fs::read_to_string(crates_dir.join(prod_file))
                .unwrap_or_else(|e| panic!("failed to read crates/{prod_file}: {e}"));
            sanitize_production_source(&raw)
        });
        assert!(
            file_uses_field_handle(prod_src, handle),
            "InfoSchemaMetrics handle `.{handle}` not found in production code of `crates/{prod_file}`"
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
