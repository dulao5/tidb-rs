//! go-file: pkg/executor/inspection_summary.go
//!
//! `INFORMATION_SCHEMA.INSPECTION_SUMMARY` retriever (`D12.15` Slice P4).

use tidb_base::{Error, errors};
use tidb_infoschema::metadef::MetricSchemaName;
use tidb_infoschema::metrics_schema::get_metric_table_def;
use tidb_kv::option::InternalTxnMeta;
use tidb_planner::core::memtable_predicate_extractor::InspectionSummaryTableExtractor;
use tidb_planner::util::misc::QueryTimeRange;
use tidb_sessionctx::expropt::{
    RestrictedSqlArg, RestrictedSqlOptions, SQLExecutorRef, format_restricted_sql,
};
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_types::datum::{Datum, new_float64_datum, new_string_datum};

use crate::inspection_result::InspectionFilter;
use crate::metrics_reader::{datum_as_float64, datum_as_string};

/// Sorted `(rule_name, metric_tables)` mapping matching Go `inspectionSummaryRules`
/// (`pkg/executor/inspection_summary.go:42-410`).
///
/// Stored in ascending rule-name order (`[M-MAPORDER]`) so iteration is deterministic while
/// remaining a valid Go map iteration order.
pub(crate) const INSPECTION_SUMMARY_RULES: &[(&str, &[&str])] = &[
    (
        "ddl",
        &[
            "tidb_ddl_add_index_speed",
            "tidb_ddl_batch_add_index_duration",
            "tidb_ddl_deploy_syncer_duration",
            "tidb_ddl_duration",
            "tidb_ddl_meta_opm",
            "tidb_ddl_opm",
            "tidb_ddl_update_self_version_duration",
            "tidb_ddl_waiting_jobs_num",
            "tidb_ddl_worker_duration",
        ],
    ),
    (
        "gc",
        &[
            "tidb_gc_action_result_opm",
            "tidb_gc_config",
            "tidb_gc_delete_range_fail_opm",
            "tidb_gc_delete_range_task_status",
            "tidb_gc_duration",
            "tidb_gc_fail_opm",
            "tidb_gc_push_task_duration",
            "tidb_gc_too_many_locks_opm",
            "tidb_gc_worker_action_opm",
            "tikv_engine_blob_gc_duration",
            "tikv_auto_gc_progress",
            "tikv_auto_gc_safepoint",
            "tikv_auto_gc_working",
            "tikv_gc_fail_tasks",
            "tikv_gc_keys",
            "tikv_gc_skipped_tasks",
            "tikv_gc_speed",
            "tikv_gc_tasks_avg_duration",
            "tikv_gc_tasks_duration",
            "tikv_gc_too_busy",
            "tikv_gc_tasks_ops",
        ],
    ),
    (
        "pd",
        &[
            "pd_scheduler_balance_region",
            "pd_balance_scheduler_status",
            "pd_checker_event_count",
            "pd_client_cmd_duration",
            "pd_client_cmd_ops",
            "pd_cluster_metadata",
            "pd_cluster_status",
            "pd_grpc_completed_commands_duration",
            "pd_grpc_completed_commands_rate",
            "pd_request_rpc_duration",
            "pd_request_rpc_ops",
            "pd_request_rpc_duration_avg",
            "pd_handle_transactions_duration",
            "pd_handle_transactions_rate",
            "pd_hotspot_status",
            "pd_label_distribution",
            "pd_operator_finish_duration",
            "pd_operator_step_finish_duration",
            "pd_peer_round_trip_duration",
            "pd_region_health",
            "pd_region_heartbeat_duration",
            "pd_region_label_isolation_level",
            "pd_region_syncer_status",
            "pd_role",
            "pd_schedule_filter",
            "pd_schedule_operator",
            "pd_schedule_store_limit",
            "pd_scheduler_balance_direction",
            "pd_scheduler_balance_leader",
            "pd_scheduler_config",
            "pd_scheduler_op_influence",
            "pd_scheduler_region_heartbeat",
            "pd_scheduler_status",
            "pd_scheduler_store_status",
            "pd_scheduler_tolerant_resource",
            "pd_server_etcd_state",
            "pd_start_tso_wait_duration",
        ],
    ),
    (
        "query-summary",
        &[
            "tidb_connection_count",
            "tidb_query_duration",
            "tidb_qps_ideal",
            "tidb_qps",
            "tidb_ops_internal",
            "tidb_ops_statement",
            "tidb_failed_query_opm",
            "tidb_slow_query_duration",
            "tidb_slow_query_cop_wait_duration",
            "tidb_slow_query_cop_process_duration",
        ],
    ),
    (
        "raftstore",
        &[
            "tikv_approximate_avg_region_size",
            "tikv_approximate_region_size_histogram",
            "tikv_approximate_region_size",
            "tikv_raftstore_append_log_avg_duration",
            "tikv_raftstore_append_log_duration",
            "tikv_raftstore_commit_log_avg_duration",
            "tikv_raftstore_commit_log_duration",
            "tikv_apply_avg_wait_duration",
            "tikv_raftstore_apply_log_avg_duration",
            "tikv_raftstore_apply_log_duration",
            "tikv_raftstore_apply_wait_duration",
            "tikv_raftstore_process_duration",
            "tikv_raftstore_process_handled",
            "tikv_propose_avg_wait_duration",
            "tikv_raftstore_propose_wait_duration",
            "tikv_raft_dropped_messages",
            "tikv_raft_log_speed",
            "tikv_raft_message_avg_batch_size",
            "tikv_raft_message_batch_size",
            "tikv_raft_proposals_per_ready",
            "tikv_raft_proposals",
            "tikv_raft_sent_messages",
        ],
    ),
    (
        "read-link",
        &[
            "tidb_get_token_duration",
            "tidb_parse_duration",
            "tidb_compile_duration",
            "pd_tso_rpc_duration",
            "pd_tso_wait_duration",
            "tidb_execute_duration",
            "tidb_expensive_executors_ops",
            "tidb_query_using_plan_cache_ops",
            "tidb_distsql_execution_duration",
            "tidb_distsql_partial_num",
            "tidb_distsql_partial_qps",
            "tidb_distsql_partial_scan_key_num",
            "tidb_distsql_qps",
            "tidb_distsql_scan_key_num",
            "tidb_distsql_copr_cache",
            "tidb_region_cache_ops",
            "tidb_batch_client_pending_req_count",
            "tidb_batch_client_unavailable_duration",
            "tidb_batch_client_wait_duration",
            "tidb_kv_backoff_duration",
            "tidb_kv_backoff_ops",
            "tidb_kv_region_error_ops",
            "tidb_kv_request_duration",
            "tidb_kv_request_ops",
            "tidb_kv_snapshot_ops",
            "tidb_kv_txn_ops",
            "tikv_average_grpc_messge_duration",
            "tikv_grpc_avg_req_batch_size",
            "tikv_grpc_avg_resp_batch_size",
            "tikv_grpc_errors",
            "tikv_grpc_message_duration",
            "tikv_grpc_qps",
            "tikv_grpc_req_batch_size",
            "tikv_grpc_resp_batch_size",
            "tidb_cop_duration",
            "tikv_cop_wait_duration",
            "tikv_coprocessor_is_busy",
            "tikv_coprocessor_request_error",
            "tikv_cop_handle_duration",
            "tikv_cop_kv_cursor_operations",
            "tikv_cop_request_duration",
            "tikv_cop_request_durations",
            "tikv_cop_scan_details",
            "tikv_cop_dag_executors_ops",
            "tikv_cop_dag_requests_ops",
            "tikv_cop_scan_keys_num",
            "tikv_cop_requests_ops",
            "tikv_cop_total_response_size_per_seconds",
            "tikv_cop_total_rocksdb_perf_statistics",
            "tikv_channel_full",
            "tikv_engine_avg_get_duration",
            "tikv_engine_avg_seek_duration",
            "tikv_handle_snapshot_duration",
            "tikv_block_all_cache_hit",
            "tikv_block_bloom_prefix_cache_hit",
            "tikv_block_cache_size",
            "tikv_block_data_cache_hit",
            "tikv_block_filter_cache_hit",
            "tikv_block_index_cache_hit",
            "tikv_engine_get_block_cache_operations",
            "tikv_engine_get_cpu_cache_operations",
            "tikv_engine_get_memtable_operations",
            "tikv_per_read_avg_bytes",
            "tikv_per_read_max_bytes",
        ],
    ),
    (
        "rocksdb",
        &[
            "tikv_compaction_duration",
            "tikv_compaction_max_duration",
            "tikv_compaction_operations",
            "tikv_compaction_pending_bytes",
            "tikv_compaction_reason",
            "tikv_write_stall_avg_duration",
            "tikv_write_stall_max_duration",
            "tikv_write_stall_reason",
            "store_available_ratio",
            "store_size_amplification",
            "tikv_engine_avg_get_duration",
            "tikv_engine_avg_seek_duration",
            "tikv_engine_blob_bytes_flow",
            "tikv_engine_blob_file_count",
            "tikv_engine_blob_file_read_duration",
            "tikv_engine_blob_file_size",
            "tikv_engine_blob_file_sync_duration",
            "tikv_engine_blob_file_sync_operations",
            "tikv_engine_blob_file_write_duration",
            "tikv_engine_blob_gc_bytes_flow",
            "tikv_engine_blob_gc_duration",
            "tikv_engine_blob_gc_file",
            "tikv_engine_blob_gc_keys_flow",
            "tikv_engine_blob_get_duration",
            "tikv_engine_blob_key_avg_size",
            "tikv_engine_blob_key_max_size",
            "tikv_engine_blob_seek_duration",
            "tikv_engine_blob_seek_operations",
            "tikv_engine_blob_value_avg_size",
            "tikv_engine_blob_value_max_size",
            "tikv_engine_compaction_flow_bytes",
            "tikv_engine_get_block_cache_operations",
            "tikv_engine_get_cpu_cache_operations",
            "tikv_engine_get_memtable_operations",
            "tikv_engine_live_blob_size",
            "tikv_engine_max_get_duration",
            "tikv_engine_max_seek_duration",
            "tikv_engine_seek_operations",
            "tikv_engine_size",
            "tikv_engine_wal_sync_operations",
            "tikv_engine_write_duration",
            "tikv_engine_write_operations",
            "tikv_engine_write_stall",
        ],
    ),
    (
        "stats",
        &[
            "tidb_statistics_auto_analyze_duration",
            "tidb_statistics_auto_analyze_ops",
            "tidb_statistics_pseudo_estimation_ops",
            "tidb_statistics_stats_inaccuracy_rate",
            "tidb_statistics_update_stats_ops",
        ],
    ),
    (
        "wait-events",
        &[
            "tidb_get_token_duration",
            "tidb_load_schema_duration",
            "tidb_query_duration",
            "tidb_parse_duration",
            "tidb_compile_duration",
            "tidb_execute_duration",
            "tidb_auto_id_request_duration",
            "pd_tso_wait_duration",
            "pd_tso_rpc_duration",
            "tidb_distsql_execution_duration",
            "pd_start_tso_wait_duration",
            "tidb_transaction_local_latch_wait_duration",
            "tidb_transaction_duration",
            "pd_request_rpc_duration",
            "tidb_cop_duration",
            "tidb_batch_client_wait_duration",
            "tidb_batch_client_unavailable_duration",
            "tidb_kv_backoff_duration",
            "tidb_kv_request_duration",
            "pd_client_cmd_duration",
            "tikv_grpc_message_duration",
            "tikv_average_grpc_messge_duration",
            "tikv_channel_full",
            "tikv_scheduler_is_busy",
            "tikv_coprocessor_is_busy",
            "tikv_engine_write_stall",
            "tikv_raftstore_apply_log_avg_duration",
            "tikv_raftstore_apply_log_duration",
            "tikv_raftstore_append_log_avg_duration",
            "tikv_raftstore_append_log_duration",
            "tikv_raftstore_commit_log_avg_duration",
            "tikv_raftstore_commit_log_duration",
            "tikv_raftstore_process_duration",
            "tikv_raftstore_propose_wait_duration",
            "tikv_propose_avg_wait_duration",
            "tikv_raftstore_apply_wait_duration",
            "tikv_apply_avg_wait_duration",
            "tikv_check_split_duration",
            "tikv_storage_async_request_duration",
            "tikv_storage_async_request_avg_duration",
            "tikv_scheduler_command_duration",
            "tikv_scheduler_command_avg_duration",
            "tikv_scheduler_latch_wait_duration",
            "tikv_scheduler_latch_wait_avg_duration",
            "tikv_send_snapshot_duration",
            "tikv_handle_snapshot_duration",
            "tikv_cop_request_durations",
            "tikv_cop_request_duration",
            "tikv_cop_handle_duration",
            "tikv_cop_wait_duration",
            "tikv_engine_max_get_duration",
            "tikv_engine_avg_get_duration",
            "tikv_engine_avg_seek_duration",
            "tikv_engine_write_duration",
            "tikv_wal_sync_max_duration",
            "tikv_wal_sync_duration",
            "tikv_compaction_max_duration",
            "tikv_compaction_duration",
            "tikv_sst_read_max_duration",
            "tikv_sst_read_duration",
            "tikv_write_stall_max_duration",
            "tikv_write_stall_avg_duration",
            "tikv_oldest_snapshots_duration",
            "tikv_ingest_sst_duration",
            "tikv_ingest_sst_avg_duration",
            "tikv_engine_blob_seek_duration",
            "tikv_engine_blob_get_duration",
            "tikv_engine_blob_file_read_duration",
            "tikv_engine_blob_file_write_duration",
            "tikv_engine_blob_file_sync_duration",
            "tikv_lock_manager_waiter_lifetime_avg_duration",
            "tikv_lock_manager_deadlock_detect_duration",
            "tikv_lock_manager_deadlock_detect_avg_duration",
        ],
    ),
    (
        "write-link",
        &[
            "tidb_get_token_duration",
            "tidb_parse_duration",
            "tidb_compile_duration",
            "pd_tso_rpc_duration",
            "pd_tso_wait_duration",
            "tidb_execute_duration",
            "tidb_transaction_duration",
            "tidb_transaction_local_latch_wait_duration",
            "tidb_transaction_ops",
            "tidb_transaction_retry_error_ops",
            "tidb_transaction_retry_num",
            "tidb_transaction_statement_num",
            "tidb_auto_id_qps",
            "tidb_auto_id_request_duration",
            "tidb_region_cache_ops",
            "tidb_kv_backoff_duration",
            "tidb_kv_backoff_ops",
            "tidb_kv_region_error_ops",
            "tidb_kv_request_duration",
            "tidb_kv_request_ops",
            "tidb_kv_snapshot_ops",
            "tidb_kv_txn_ops",
            "tidb_kv_write_num",
            "tidb_kv_write_size",
            "tikv_average_grpc_messge_duration",
            "tikv_grpc_avg_req_batch_size",
            "tikv_grpc_avg_resp_batch_size",
            "tikv_grpc_errors",
            "tikv_grpc_message_duration",
            "tikv_grpc_qps",
            "tikv_grpc_req_batch_size",
            "tikv_grpc_resp_batch_size",
            "tikv_scheduler_command_avg_duration",
            "tikv_scheduler_command_duration",
            "tikv_scheduler_is_busy",
            "tikv_scheduler_keys_read_avg",
            "tikv_scheduler_keys_read",
            "tikv_scheduler_keys_written_avg",
            "tikv_scheduler_keys_written",
            "tikv_scheduler_latch_wait_avg_duration",
            "tikv_scheduler_latch_wait_duration",
            "tikv_scheduler_pending_commands",
            "tikv_scheduler_priority_commands",
            "tikv_scheduler_scan_details",
            "tikv_scheduler_stage",
            "tikv_scheduler_writing_bytes",
            "tikv_propose_avg_wait_duration",
            "tikv_raftstore_propose_wait_duration",
            "tikv_raftstore_append_log_avg_duration",
            "tikv_raftstore_append_log_duration",
            "tikv_raftstore_commit_log_avg_duration",
            "tikv_raftstore_commit_log_duration",
            "tikv_apply_avg_wait_duration",
            "tikv_raftstore_apply_log_avg_duration",
            "tikv_raftstore_apply_log_duration",
            "tikv_raftstore_apply_wait_duration",
            "tikv_engine_wal_sync_operations",
            "tikv_engine_write_duration",
            "tikv_engine_write_operations",
            "tikv_engine_write_stall",
            "tikv_write_stall_avg_duration",
            "tikv_write_stall_max_duration",
            "tikv_write_stall_reason",
        ],
    ),
];

/// `inspectionSummaryRetriever` reads `INFORMATION_SCHEMA.INSPECTION_SUMMARY`
/// (`pkg/executor/inspection_summary.go:33-504`).
pub(crate) struct InspectionSummaryRetriever {
    retrieved: bool,
    extractor: InspectionSummaryTableExtractor,
    time_range: QueryTimeRange,
    restricted_sql: Option<SQLExecutorRef>,
}

impl InspectionSummaryRetriever {
    /// Constructs an [`InspectionSummaryRetriever`].
    // glue: InspectionSummaryRetriever constructor
    pub(crate) fn new(
        extractor: InspectionSummaryTableExtractor,
        time_range: QueryTimeRange,
        restricted_sql: Option<SQLExecutorRef>,
    ) -> Self {
        Self {
            retrieved: false,
            extractor,
            time_range,
            restricted_sql,
        }
    }

    /// Aggregates each metric table under the selected summary rules via internal restricted SQL
    /// (`pkg/executor/inspection_summary.go:412-504`).
    // go: inspectionSummaryRetriever.retrieve L1
    pub(crate) async fn retrieve(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        if self.retrieved || self.extractor.skip_inspection {
            return Ok(Vec::new());
        }
        self.retrieved = true;

        let rules = InspectionFilter {
            set: self.extractor.rules.clone(),
            ..Default::default()
        };
        let names = InspectionFilter {
            set: self.extractor.metric_names.clone(),
            ..Default::default()
        };
        let condition = self.time_range.condition();
        let opts = RestrictedSqlOptions {
            internal_request_source: Some(InternalTxnMeta),
            ignore_warning: false,
            ..Default::default()
        };

        let mut final_rows = Vec::new();
        for &(rule, tables) in INSPECTION_SUMMARY_RULES {
            if !rules.enable(rule) {
                continue;
            }
            for &name in tables {
                if !names.enable(name) {
                    continue;
                }
                let Ok(def) = get_metric_table_def(name) else {
                    if let Some(sc) = stmt_ctx {
                        sc.append_warning(errors::new(format!("metrics table: {name} not found")));
                    }
                    continue;
                };
                let mut cols: Vec<&str> = def.labels.to_vec();
                let mut cond = condition.clone();
                if def.quantile > 0.0 {
                    cols.push("quantile");
                    if !self.extractor.quantiles.is_empty() {
                        let qs: Vec<String> = self
                            .extractor
                            .quantiles
                            .iter()
                            .map(|&q| {
                                if q.is_nan() {
                                    "NaN".to_owned()
                                } else if q.is_infinite() {
                                    if q.is_sign_positive() {
                                        "+Inf".to_owned()
                                    } else {
                                        "-Inf".to_owned()
                                    }
                                } else {
                                    format!("{q:.6}")
                                }
                            })
                            .collect();
                        cond.push_str(" and quantile in (");
                        cond.push_str(&qs.join(","));
                        cond.push(')');
                    } else {
                        cond.push_str(" and quantile=0.99");
                    }
                }
                let template = if !cols.is_empty() {
                    let joined = cols.join("`,`");
                    format!(
                        "select avg(value),min(value),max(value),`{joined}` from %n.%n {cond} group by `{joined}` order by `{joined}`"
                    )
                } else {
                    format!("select avg(value),min(value),max(value) from %n.%n {cond}")
                };
                let args = [
                    RestrictedSqlArg::Str(&MetricSchemaName.l),
                    RestrictedSqlArg::Str(name),
                ];

                let Some(exec) = self.restricted_sql.as_ref() else {
                    return Err(errors::new("restricted SQL executor is not available"));
                };
                let res = exec
                    .exec_restricted_sql_async(&template, &args, opts.clone())
                    .await
                    .map_err(|err| {
                        let rendered = format_restricted_sql(&template, &args)
                            .unwrap_or_else(|_| template.clone());
                        errors::new(format!("execute '{rendered}' failed: {err}"))
                    })?;

                let non_instance_label_index =
                    usize::from(!def.labels.is_empty() && def.labels[0] == "instance");
                // skip avg/min/max
                const SKIP_COLS: usize = 3;
                for row in res.rows {
                    let instance = if non_instance_label_index > 0 {
                        row.get(SKIP_COLS).map(datum_as_string).unwrap_or_default()
                    } else {
                        String::new()
                    };
                    let mut labels = Vec::new();
                    for (i, &label) in def.labels[non_instance_label_index..].iter().enumerate() {
                        // skip avg/min/max/instance
                        let mut val = row
                            .get(SKIP_COLS + non_instance_label_index + i)
                            .map(datum_as_string)
                            .unwrap_or_default();
                        if label == "store" || label == "store_id" {
                            val = format!("store_id:{val}");
                        }
                        labels.push(val);
                    }
                    let quantile_datum = if def.quantile > 0.0 {
                        row.last()
                            .map(datum_as_float64)
                            .map(new_float64_datum)
                            .unwrap_or_else(|| new_float64_datum(0.0))
                    } else {
                        Datum::default()
                    };
                    final_rows.push(vec![
                        new_string_datum(rule.to_owned()),
                        new_string_datum(instance),
                        new_string_datum(name.to_owned()),
                        new_string_datum(labels.join(", ")),
                        quantile_datum,
                        new_float64_datum(row.first().map(datum_as_float64).unwrap_or(0.0)),
                        new_float64_datum(row.get(1).map(datum_as_float64).unwrap_or(0.0)),
                        new_float64_datum(row.get(2).map(datum_as_float64).unwrap_or(0.0)),
                        new_string_datum(def.comment.to_owned()),
                    ]);
                }
            }
        }
        Ok(final_rows)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    use tidb_base::gostd::time as gotime;
    use tidb_sessionctx::expropt::{RestrictedSqlResult, SQLExecutor};

    use super::*;

    type MockReplyFn = Box<dyn Fn(&str) -> Result<Vec<Vec<Datum>>, Error> + Send + Sync>;

    struct MockSqlExec {
        calls: Mutex<Vec<(String, Option<&'static str>)>>,
        reply: MockReplyFn,
    }

    impl SQLExecutor for MockSqlExec {
        fn exec_restricted_sql_async<'a>(
            &'a self,
            sql: &'a str,
            args: &'a [RestrictedSqlArg<'a>],
            opts: RestrictedSqlOptions,
        ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>> {
            let rendered = format_restricted_sql(sql, args).unwrap();
            self.calls
                .lock()
                .unwrap()
                .push((rendered.clone(), opts.internal_request_source));
            let res = (self.reply)(&rendered).map(|rows| RestrictedSqlResult {
                columns: Vec::new(),
                rows,
                warnings: Vec::new(),
            });
            Box::pin(async move { res })
        }
    }

    fn fixed_time_range() -> QueryTimeRange {
        let from = gotime::date(2026, 12, 22, 10, 0, 0, 0, &gotime::utc());
        let to = gotime::date(2026, 12, 22, 10, 30, 0, 0, &gotime::utc());
        QueryTimeRange { from, to }
    }

    #[test]
    fn inspection_summary_rules_sorted_and_complete() {
        assert_eq!(INSPECTION_SUMMARY_RULES.len(), 10);
        for pair in INSPECTION_SUMMARY_RULES.windows(2) {
            assert!(
                pair[0].0 < pair[1].0,
                "INSPECTION_SUMMARY_RULES must be strictly sorted: {:?}",
                (pair[0].0, pair[1].0)
            );
        }
        let counts: Vec<(&str, usize)> = INSPECTION_SUMMARY_RULES
            .iter()
            .map(|&(k, v)| (k, v.len()))
            .collect();
        assert_eq!(
            counts,
            vec![
                ("ddl", 9),
                ("gc", 21),
                ("pd", 37),
                ("query-summary", 10),
                ("raftstore", 22),
                ("read-link", 64),
                ("rocksdb", 43),
                ("stats", 5),
                ("wait-events", 73),
                ("write-link", 63),
            ]
        );
    }

    #[tokio::test]
    async fn inspection_summary_skip_and_no_match_execute_zero_sql() {
        let exec = Arc::new(MockSqlExec {
            calls: Mutex::new(Vec::new()),
            reply: Box::new(|_| panic!("must not execute SQL")),
        });
        let mut ex1 = InspectionSummaryTableExtractor::default();
        ex1.skip_inspection = true;
        let mut r = InspectionSummaryRetriever::new(
            ex1,
            fixed_time_range(),
            Some(Arc::clone(&exec) as SQLExecutorRef),
        );
        assert!(r.retrieve(None).await.unwrap().is_empty());
        assert!(exec.calls.lock().unwrap().is_empty());

        let mut ex2 = InspectionSummaryTableExtractor::default();
        ex2.rules = BTreeSet::from(["nonexistent_rule".to_owned()]);
        let mut r2 = InspectionSummaryRetriever::new(
            ex2,
            fixed_time_range(),
            Some(Arc::clone(&exec) as SQLExecutorRef),
        );
        assert!(r2.retrieve(None).await.unwrap().is_empty());
        assert!(exec.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn inspection_summary_formats_quantile_labels_null_agg_and_errors() {
        // Test quantile metric with `instance` + other label + NULL avg/min/max -> deterministic 0.0.
        let exec = Arc::new(MockSqlExec {
            calls: Mutex::new(Vec::new()),
            reply: Box::new(|sql| {
                if sql.contains("`tidb_query_duration`") {
                    Ok(vec![
                        vec![
                            new_float64_datum(0.125),
                            new_float64_datum(0.05),
                            new_float64_datum(0.5),
                            new_string_datum("127.0.0.1:10080".to_owned()),
                            new_string_datum("Select".to_owned()),
                            new_float64_datum(0.95),
                        ],
                        vec![
                            Datum::default(),
                            Datum::default(),
                            Datum::default(),
                            new_string_datum("127.0.0.1:10081".to_owned()),
                            new_string_datum("Insert".to_owned()),
                            new_float64_datum(0.95),
                        ],
                    ])
                } else {
                    Err(errors::new("boom"))
                }
            }),
        });
        let mut ex = InspectionSummaryTableExtractor::default();
        ex.rules = BTreeSet::from(["query-summary".to_owned()]);
        ex.metric_names = BTreeSet::from(["tidb_query_duration".to_owned()]);
        ex.quantiles = vec![0.95];
        let mut r = InspectionSummaryRetriever::new(
            ex,
            fixed_time_range(),
            Some(Arc::clone(&exec) as SQLExecutorRef),
        );
        let rows = r.retrieve(None).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0].get_bytes(), b"query-summary");
        assert_eq!(rows[0][1].get_bytes(), b"127.0.0.1:10080");
        assert_eq!(rows[0][2].get_bytes(), b"tidb_query_duration");
        assert_eq!(rows[0][3].get_bytes(), b"Select");
        assert!((rows[0][4].get_float64() - 0.95).abs() < 1e-9);
        assert!((rows[0][5].get_float64() - 0.125).abs() < 1e-9);
        assert!((rows[0][6].get_float64() - 0.05).abs() < 1e-9);
        assert!((rows[0][7].get_float64() - 0.5).abs() < 1e-9);
        assert_eq!(rows[1][5].get_float64(), 0.0);
        assert_eq!(rows[1][6].get_float64(), 0.0);
        assert_eq!(rows[1][7].get_float64(), 0.0);

        {
            let calls = exec.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].1, Some(InternalTxnMeta));
            assert!(
                calls[0]
                    .0
                    .contains("from `metrics_schema`.`tidb_query_duration`")
            );
            assert!(calls[0].0.contains("and quantile in (0.950000)"));
        }

        // Error case wraps with `execute '<sql>' failed: <err>`.
        let mut ex_err = InspectionSummaryTableExtractor::default();
        ex_err.rules = BTreeSet::from(["query-summary".to_owned()]);
        ex_err.metric_names = BTreeSet::from(["tidb_qps".to_owned()]);
        let mut r_err = InspectionSummaryRetriever::new(
            ex_err,
            fixed_time_range(),
            Some(Arc::clone(&exec) as SQLExecutorRef),
        );
        let err = r_err.retrieve(None).await.unwrap_err().to_string();
        assert!(
            err.starts_with("execute 'select avg(value),min(value),max(value),`instance`,`type`,`result` from `metrics_schema`.`tidb_qps`")
                && err.ends_with("failed: boom"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn inspection_summary_prefixes_store_label_and_checks_rules_in_metric_map() {
        // Verify a known `store` / `store_id` label table prefixes `store_id:`.
        let store_table = INSPECTION_SUMMARY_RULES
            .iter()
            .flat_map(|&(rule, tbls)| tbls.iter().map(move |&t| (rule, t)))
            .find(|&(_, t)| {
                get_metric_table_def(t)
                    .map(|d| d.labels.contains(&"store") || d.labels.contains(&"store_id"))
                    .unwrap_or(false)
            });
        if let Some((rule, tbl)) = store_table {
            let def = get_metric_table_def(tbl).unwrap();
            let non_inst = usize::from(!def.labels.is_empty() && def.labels[0] == "instance");
            let mock = Arc::new(MockSqlExec {
                calls: Mutex::new(Vec::new()),
                reply: Box::new(move |_| {
                    let mut row = vec![
                        new_float64_datum(1.5),
                        new_float64_datum(1.0),
                        new_float64_datum(2.0),
                    ];
                    for &lbl in def.labels {
                        if lbl == "store" || lbl == "store_id" {
                            row.push(new_string_datum("7".to_owned()));
                        } else {
                            row.push(new_string_datum(format!("v_{lbl}")));
                        }
                    }
                    if def.quantile > 0.0 {
                        row.push(new_float64_datum(0.99));
                    }
                    Ok(vec![row])
                }),
            });
            let mut ex_store = InspectionSummaryTableExtractor::default();
            ex_store.rules = BTreeSet::from([rule.to_owned()]);
            ex_store.metric_names = BTreeSet::from([tbl.to_owned()]);
            let mut r = InspectionSummaryRetriever::new(ex_store, fixed_time_range(), Some(mock));
            let rows = r.retrieve(None).await.unwrap();
            assert_eq!(rows.len(), 1);
            let label_col = String::from_utf8_lossy(rows[0][3].get_bytes());
            assert!(
                label_col.contains("store_id:7"),
                "expected store_id:7 in label column for {tbl} (non_inst={non_inst}), got {label_col}"
            );
        }

        // Verify all tables in INSPECTION_SUMMARY_RULES either exist in METRIC_TABLE_MAP or
        // cleanly warn when missing.
        let stmt_ctx = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let mut missing_in_map = Vec::new();
        for &(_, tbls) in INSPECTION_SUMMARY_RULES {
            for &t in tbls {
                if get_metric_table_def(t).is_err() {
                    missing_in_map.push(t);
                }
            }
        }
        // If any Go summary rule references a metric not in METRIC_TABLE_MAP (e.g.
        // `tikv_average_grpc_messge_duration` typo), querying it appends a warning without error.
        if let Some(&missing) = missing_in_map.first() {
            let rule = INSPECTION_SUMMARY_RULES
                .iter()
                .find(|(_, tbls)| tbls.contains(&missing))
                .unwrap()
                .0;
            let mut ex_miss = InspectionSummaryTableExtractor::default();
            ex_miss.rules = BTreeSet::from([rule.to_owned()]);
            ex_miss.metric_names = BTreeSet::from([missing.to_owned()]);
            let mut r = InspectionSummaryRetriever::new(ex_miss, fixed_time_range(), None);
            let rows = r.retrieve(Some(&stmt_ctx)).await.unwrap();
            assert!(rows.is_empty());
            let warns = stmt_ctx.get_warnings();
            assert_eq!(warns.len(), 1);
            assert!(
                warns[0]
                    .err
                    .to_string()
                    .contains(&format!("metrics table: {missing} not found")),
                "unexpected warning: {}",
                warns[0].err
            );
        }
    }
}
