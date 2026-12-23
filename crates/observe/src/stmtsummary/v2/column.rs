//! go-file: pkg/util/stmtsummary/v2/column.go
//!
//! 108-column value factory table for persistent statements summary v2 (`D14.3` Part 2, Slice V2-1).
//!
//! All columns including `AVG_TIDB_CPU_TIME` and the 6 RU columns (wired in `D15.2`) are collected.

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::BTreeMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, Location};
use tidb_base::mysql;
use tidb_types::datum::GoValue;
use tidb_types::time::{from_go_time, new_time};

use super::record::StmtRecord;
use crate::plancodec::codec::decode_plan;
use crate::stmtsummary::reader::uncollected_err;

// Statements summary table column name.
pub const ClusterTableInstanceColumnNameStr: &str = "INSTANCE";
pub const SummaryBeginTimeStr: &str = "SUMMARY_BEGIN_TIME";
pub const SummaryEndTimeStr: &str = "SUMMARY_END_TIME";
pub const StmtTypeStr: &str = "STMT_TYPE";
pub const SchemaNameStr: &str = "SCHEMA_NAME";
pub const DigestStr: &str = "DIGEST";
pub const DigestTextStr: &str = "DIGEST_TEXT";
pub const TableNamesStr: &str = "TABLE_NAMES";
pub const IndexNamesStr: &str = "INDEX_NAMES";
pub const SampleUserStr: &str = "SAMPLE_USER";
pub const ExecCountStr: &str = "EXEC_COUNT";
pub const SumErrorsStr: &str = "SUM_ERRORS";
pub const SumWarningsStr: &str = "SUM_WARNINGS";
pub const SumLatencyStr: &str = "SUM_LATENCY";
pub const MaxLatencyStr: &str = "MAX_LATENCY";
pub const MinLatencyStr: &str = "MIN_LATENCY";
pub const AvgLatencyStr: &str = "AVG_LATENCY";
pub const AvgParseLatencyStr: &str = "AVG_PARSE_LATENCY";
pub const MaxParseLatencyStr: &str = "MAX_PARSE_LATENCY";
pub const AvgCompileLatencyStr: &str = "AVG_COMPILE_LATENCY";
pub const MaxCompileLatencyStr: &str = "MAX_COMPILE_LATENCY";
pub const SumCopTaskNumStr: &str = "SUM_COP_TASK_NUM";
pub const MaxCopProcessTimeStr: &str = "MAX_COP_PROCESS_TIME";
pub const MaxCopProcessAddressStr: &str = "MAX_COP_PROCESS_ADDRESS";
pub const MaxCopWaitTimeStr: &str = "MAX_COP_WAIT_TIME";
pub const MaxCopWaitAddressStr: &str = "MAX_COP_WAIT_ADDRESS";
pub const AvgProcessTimeStr: &str = "AVG_PROCESS_TIME";
pub const MaxProcessTimeStr: &str = "MAX_PROCESS_TIME";
pub const AvgWaitTimeStr: &str = "AVG_WAIT_TIME";
pub const MaxWaitTimeStr: &str = "MAX_WAIT_TIME";
pub const AvgBackoffTimeStr: &str = "AVG_BACKOFF_TIME";
pub const MaxBackoffTimeStr: &str = "MAX_BACKOFF_TIME";
pub const AvgTotalKeysStr: &str = "AVG_TOTAL_KEYS";
pub const MaxTotalKeysStr: &str = "MAX_TOTAL_KEYS";
pub const AvgProcessedKeysStr: &str = "AVG_PROCESSED_KEYS";
pub const MaxProcessedKeysStr: &str = "MAX_PROCESSED_KEYS";
pub const AvgRocksdbDeleteSkippedCountStr: &str = "AVG_ROCKSDB_DELETE_SKIPPED_COUNT";
pub const MaxRocksdbDeleteSkippedCountStr: &str = "MAX_ROCKSDB_DELETE_SKIPPED_COUNT";
pub const AvgRocksdbKeySkippedCountStr: &str = "AVG_ROCKSDB_KEY_SKIPPED_COUNT";
pub const MaxRocksdbKeySkippedCountStr: &str = "MAX_ROCKSDB_KEY_SKIPPED_COUNT";
pub const AvgRocksdbBlockCacheHitCountStr: &str = "AVG_ROCKSDB_BLOCK_CACHE_HIT_COUNT";
pub const MaxRocksdbBlockCacheHitCountStr: &str = "MAX_ROCKSDB_BLOCK_CACHE_HIT_COUNT";
pub const AvgRocksdbBlockReadCountStr: &str = "AVG_ROCKSDB_BLOCK_READ_COUNT";
pub const MaxRocksdbBlockReadCountStr: &str = "MAX_ROCKSDB_BLOCK_READ_COUNT";
pub const AvgRocksdbBlockReadByteStr: &str = "AVG_ROCKSDB_BLOCK_READ_BYTE";
pub const MaxRocksdbBlockReadByteStr: &str = "MAX_ROCKSDB_BLOCK_READ_BYTE";
pub const AvgPrewriteTimeStr: &str = "AVG_PREWRITE_TIME";
pub const MaxPrewriteTimeStr: &str = "MAX_PREWRITE_TIME";
pub const AvgCommitTimeStr: &str = "AVG_COMMIT_TIME";
pub const MaxCommitTimeStr: &str = "MAX_COMMIT_TIME";
pub const AvgGetCommitTsTimeStr: &str = "AVG_GET_COMMIT_TS_TIME";
pub const MaxGetCommitTsTimeStr: &str = "MAX_GET_COMMIT_TS_TIME";
pub const AvgCommitBackoffTimeStr: &str = "AVG_COMMIT_BACKOFF_TIME";
pub const MaxCommitBackoffTimeStr: &str = "MAX_COMMIT_BACKOFF_TIME";
pub const AvgResolveLockTimeStr: &str = "AVG_RESOLVE_LOCK_TIME";
pub const MaxResolveLockTimeStr: &str = "MAX_RESOLVE_LOCK_TIME";
pub const AvgLocalLatchWaitTimeStr: &str = "AVG_LOCAL_LATCH_WAIT_TIME";
pub const MaxLocalLatchWaitTimeStr: &str = "MAX_LOCAL_LATCH_WAIT_TIME";
pub const AvgWriteKeysStr: &str = "AVG_WRITE_KEYS";
pub const MaxWriteKeysStr: &str = "MAX_WRITE_KEYS";
pub const AvgWriteSizeStr: &str = "AVG_WRITE_SIZE";
pub const MaxWriteSizeStr: &str = "MAX_WRITE_SIZE";
pub const AvgPrewriteRegionsStr: &str = "AVG_PREWRITE_REGIONS";
pub const MaxPrewriteRegionsStr: &str = "MAX_PREWRITE_REGIONS";
pub const AvgTxnRetryStr: &str = "AVG_TXN_RETRY";
pub const MaxTxnRetryStr: &str = "MAX_TXN_RETRY";
pub const SumExecRetryStr: &str = "SUM_EXEC_RETRY";
pub const SumExecRetryTimeStr: &str = "SUM_EXEC_RETRY_TIME";
pub const SumBackoffTimesStr: &str = "SUM_BACKOFF_TIMES";
pub const BackoffTypesStr: &str = "BACKOFF_TYPES";
pub const AvgMemStr: &str = "AVG_MEM";
pub const MaxMemStr: &str = "MAX_MEM";
pub const AvgDiskStr: &str = "AVG_DISK";
pub const MaxDiskStr: &str = "MAX_DISK";
pub const AvgKvTimeStr: &str = "AVG_KV_TIME";
pub const AvgPdTimeStr: &str = "AVG_PD_TIME";
pub const AvgBackoffTotalTimeStr: &str = "AVG_BACKOFF_TOTAL_TIME";
pub const AvgWriteSQLRespTimeStr: &str = "AVG_WRITE_SQL_RESP_TIME";
pub const AvgTidbCPUTimeStr: &str = "AVG_TIDB_CPU_TIME";
pub const AvgTikvCPUTimeStr: &str = "AVG_TIKV_CPU_TIME";
pub const MaxResultRowsStr: &str = "MAX_RESULT_ROWS";
pub const MinResultRowsStr: &str = "MIN_RESULT_ROWS";
pub const AvgResultRowsStr: &str = "AVG_RESULT_ROWS";
pub const PreparedStr: &str = "PREPARED";
pub const AvgAffectedRowsStr: &str = "AVG_AFFECTED_ROWS";
pub const FirstSeenStr: &str = "FIRST_SEEN";
pub const LastSeenStr: &str = "LAST_SEEN";
pub const PlanInCacheStr: &str = "PLAN_IN_CACHE";
pub const PlanCacheHitsStr: &str = "PLAN_CACHE_HITS";
pub const PlanCacheUnqualifiedStr: &str = "PLAN_CACHE_UNQUALIFIED";
pub const PlanCacheUnqualifiedLastReasonStr: &str = "PLAN_CACHE_UNQUALIFIED_LAST_REASON";
pub const PlanInBindingStr: &str = "PLAN_IN_BINDING";
pub const QuerySampleTextStr: &str = "QUERY_SAMPLE_TEXT";
pub const PrevSampleTextStr: &str = "PREV_SAMPLE_TEXT";
pub const PlanDigestStr: &str = "PLAN_DIGEST";
pub const PlanStr: &str = "PLAN";
pub const BinaryPlan: &str = "BINARY_PLAN";
pub const Charset: &str = "CHARSET";
pub const Collation: &str = "COLLATION";
pub const PlanHint: &str = "PLAN_HINT";
pub const AvgRequestUnitRead: &str = "AVG_REQUEST_UNIT_READ";
pub const MaxRequestUnitRead: &str = "MAX_REQUEST_UNIT_READ";
pub const AvgRequestUnitWrite: &str = "AVG_REQUEST_UNIT_WRITE";
pub const MaxRequestUnitWrite: &str = "MAX_REQUEST_UNIT_WRITE";
pub const AvgQueuedRcTimeStr: &str = "AVG_QUEUED_RC_TIME";
pub const MaxQueuedRcTimeStr: &str = "MAX_QUEUED_RC_TIME";
pub const ResourceGroupName: &str = "RESOURCE_GROUP";
pub const StorageKVStr: &str = "STORAGE_KV";
pub const StorageMPPStr: &str = "STORAGE_MPP";

/// Metadata provided by `MemReader` and `stmtParseWorker` to column factories (`columnInfo`).
pub trait ColumnInfo {
    // glue: interface method of columnInfo
    fn get_instance_addr(&self) -> &str;
    // glue: interface method of columnInfo
    fn get_time_location(&self) -> &Arc<Location>;
}

/// Read-only view of a [`StmtRecord`] with explicit `(begin, end)` overrides so `MemReader`
/// never mutates live in-memory records during reads.
#[derive(Clone, Copy)]
pub struct ColumnRecordView<'a> {
    pub record: &'a StmtRecord,
    pub begin: i64,
    pub end: i64,
}

impl<'a> ColumnRecordView<'a> {
    /// Creates a view using the record's own `begin`/`end` timestamps (used by `HistoryReader`).
    // glue: constructor from persisted StmtRecord
    pub fn from_record(record: &'a StmtRecord) -> Self {
        Self {
            record,
            begin: record.begin,
            end: record.end,
        }
    }

    /// Creates a view with explicit window `(begin, end)` timestamps (used by `MemReader`).
    // glue: constructor with window bounds snapshot
    pub fn with_window(record: &'a StmtRecord, begin: i64, end: i64) -> Self {
        Self { record, begin, end }
    }
}

/// Function pointer extracting one column value from a `StmtRecord` view (`columnFactory`).
pub type ColumnFactory = fn(&dyn ColumnInfo, ColumnRecordView<'_>) -> GoValue;

// glue: Go `string` as `GoValue`
fn s(v: &str) -> GoValue {
    GoValue::String(v.as_bytes().to_vec())
}

// glue: timestamp conversion in reader's timezone matching Go `column.go`
fn timestamp(info: &dyn ColumnInfo, t: &gotime::Time) -> GoValue {
    let t = t.in_loc(info.get_time_location());
    GoValue::Time(new_time(from_go_time(&t), mysql::TypeTimestamp, 0))
}

/// Builds the column factory vector for the requested upper-case column names.
///
/// Unknown column names panic identically to Go `makeColumnFactories`.
// go: makeColumnFactories L1
pub fn make_column_factories(columns: &[&str]) -> Result<Vec<ColumnFactory>, Error> {
    let mut factories = Vec::with_capacity(columns.len());
    for &col in columns {
        if let Some(err) = uncollected_err(col) {
            return Err(err);
        }
        let factory = lookup_column_factory(col).unwrap_or_else(|| {
            panic!(
                "should never happen, should register new column {col} into columnValueFactoryMap"
            )
        });
        factories.push(factory);
    }
    Ok(factories)
}

// glue: Go `columnFactoryMap` dispatch table
fn lookup_column_factory(col: &str) -> Option<ColumnFactory> {
    let f: ColumnFactory = match col {
        ClusterTableInstanceColumnNameStr => |info, _| s(info.get_instance_addr()),
        SummaryBeginTimeStr => |info, v| timestamp(info, &gotime::unix(v.begin, 0)),
        SummaryEndTimeStr => |info, v| timestamp(info, &gotime::unix(v.end, 0)),
        StmtTypeStr => |_, v| s(&v.record.stmt_type),
        SchemaNameStr => |_, v| convert_empty_to_nil(&v.record.schema_name),
        DigestStr => |_, v| convert_empty_to_nil(&v.record.digest),
        DigestTextStr => |_, v| s(&v.record.normalized_sql),
        TableNamesStr => |_, v| convert_empty_to_nil(&v.record.table_names),
        IndexNamesStr => |_, v| convert_empty_to_nil(&v.record.index_names.join(",")),
        SampleUserStr => |_, v| {
            let sample_user = v
                .record
                .auth_users
                .keys()
                .next()
                .map(String::as_str)
                .unwrap_or("");
            convert_empty_to_nil(sample_user)
        },
        ExecCountStr => |_, v| GoValue::Int64(v.record.exec_count),
        SumErrorsStr => |_, v| GoValue::Int64(v.record.sum_errors),
        SumWarningsStr => |_, v| GoValue::Int64(v.record.sum_warnings),
        SumLatencyStr => |_, v| GoValue::Int64(v.record.sum_latency),
        MaxLatencyStr => |_, v| GoValue::Int64(v.record.max_latency),
        MinLatencyStr => |_, v| GoValue::Int64(v.record.min_latency),
        AvgLatencyStr => |_, v| GoValue::Int64(avg_int(v.record.sum_latency, v.record.exec_count)),
        AvgParseLatencyStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_parse_latency, v.record.exec_count))
        }
        MaxParseLatencyStr => |_, v| GoValue::Int64(v.record.max_parse_latency),
        AvgCompileLatencyStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_compile_latency, v.record.exec_count))
        }
        MaxCompileLatencyStr => |_, v| GoValue::Int64(v.record.max_compile_latency),
        SumCopTaskNumStr => |_, v| GoValue::Int64(v.record.sum_num_cop_tasks),
        MaxCopProcessTimeStr => |_, v| GoValue::Int64(v.record.max_cop_process_time),
        MaxCopProcessAddressStr => |_, v| convert_empty_to_nil(&v.record.max_cop_process_address),
        MaxCopWaitTimeStr => |_, v| GoValue::Int64(v.record.max_cop_wait_time),
        MaxCopWaitAddressStr => |_, v| convert_empty_to_nil(&v.record.max_cop_wait_address),
        AvgProcessTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_process_time, v.record.exec_count))
        }
        MaxProcessTimeStr => |_, v| GoValue::Int64(v.record.max_process_time),
        AvgWaitTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_wait_time, v.record.exec_count))
        }
        MaxWaitTimeStr => |_, v| GoValue::Int64(v.record.max_wait_time),
        AvgBackoffTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_backoff_time, v.record.exec_count))
        }
        MaxBackoffTimeStr => |_, v| GoValue::Int64(v.record.max_backoff_time),
        AvgTotalKeysStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_total_keys, v.record.exec_count))
        }
        MaxTotalKeysStr => |_, v| GoValue::Int64(v.record.max_total_keys),
        AvgProcessedKeysStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_processed_keys, v.record.exec_count))
        }
        MaxProcessedKeysStr => |_, v| GoValue::Int64(v.record.max_processed_keys),
        AvgRocksdbDeleteSkippedCountStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_rocksdb_delete_skipped_count as i64,
                v.record.exec_count,
            ))
        },
        MaxRocksdbDeleteSkippedCountStr => {
            |_, v| GoValue::Uint64(v.record.max_rocksdb_delete_skipped_count)
        }
        AvgRocksdbKeySkippedCountStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_rocksdb_key_skipped_count as i64,
                v.record.exec_count,
            ))
        },
        MaxRocksdbKeySkippedCountStr => {
            |_, v| GoValue::Uint64(v.record.max_rocksdb_key_skipped_count)
        }
        AvgRocksdbBlockCacheHitCountStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_rocksdb_block_cache_hit_count as i64,
                v.record.exec_count,
            ))
        },
        MaxRocksdbBlockCacheHitCountStr => {
            |_, v| GoValue::Uint64(v.record.max_rocksdb_block_cache_hit_count)
        }
        AvgRocksdbBlockReadCountStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_rocksdb_block_read_count as i64,
                v.record.exec_count,
            ))
        },
        MaxRocksdbBlockReadCountStr => {
            |_, v| GoValue::Uint64(v.record.max_rocksdb_block_read_count)
        }
        AvgRocksdbBlockReadByteStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_rocksdb_block_read_byte as i64,
                v.record.exec_count,
            ))
        },
        MaxRocksdbBlockReadByteStr => |_, v| GoValue::Uint64(v.record.max_rocksdb_block_read_byte),
        AvgPrewriteTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_prewrite_time, v.record.commit_count))
        }
        MaxPrewriteTimeStr => |_, v| GoValue::Int64(v.record.max_prewrite_time),
        AvgCommitTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_commit_time, v.record.commit_count))
        }
        MaxCommitTimeStr => |_, v| GoValue::Int64(v.record.max_commit_time),
        AvgGetCommitTsTimeStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_get_commit_ts_time,
                v.record.commit_count,
            ))
        },
        MaxGetCommitTsTimeStr => |_, v| GoValue::Int64(v.record.max_get_commit_ts_time),
        AvgCommitBackoffTimeStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_commit_backoff_time,
                v.record.commit_count,
            ))
        },
        MaxCommitBackoffTimeStr => |_, v| GoValue::Int64(v.record.max_commit_backoff_time),
        AvgResolveLockTimeStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_resolve_lock_time,
                v.record.commit_count,
            ))
        },
        MaxResolveLockTimeStr => |_, v| GoValue::Int64(v.record.max_resolve_lock_time),
        AvgLocalLatchWaitTimeStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_local_latch_time,
                v.record.commit_count,
            ))
        },
        MaxLocalLatchWaitTimeStr => |_, v| GoValue::Int64(v.record.max_local_latch_time),
        AvgWriteKeysStr => {
            |_, v| GoValue::Float64(avg_float(v.record.sum_write_keys, v.record.commit_count))
        }
        MaxWriteKeysStr => |_, v| GoValue::Int64(v.record.max_write_keys),
        AvgWriteSizeStr => {
            |_, v| GoValue::Float64(avg_float(v.record.sum_write_size, v.record.commit_count))
        }
        MaxWriteSizeStr => |_, v| GoValue::Int64(v.record.max_write_size),
        AvgPrewriteRegionsStr => |_, v| {
            GoValue::Float64(avg_float(
                v.record.sum_prewrite_region_num,
                v.record.commit_count,
            ))
        },
        MaxPrewriteRegionsStr => |_, v| GoValue::Int64(i64::from(v.record.max_prewrite_region_num)),
        AvgTxnRetryStr => {
            |_, v| GoValue::Float64(avg_float(v.record.sum_txn_retry, v.record.commit_count))
        }
        MaxTxnRetryStr => |_, v| GoValue::Int64(v.record.max_txn_retry),
        SumExecRetryStr => |_, v| GoValue::Int64(v.record.exec_retry_count as i64),
        SumExecRetryTimeStr => |_, v| GoValue::Int64(v.record.exec_retry_time),
        SumBackoffTimesStr => |_, v| GoValue::Int64(v.record.sum_backoff_times),
        BackoffTypesStr => |_, v| format_backoff_types(&v.record.backoff_types),
        AvgMemStr => |_, v| GoValue::Int64(avg_int(v.record.sum_mem, v.record.exec_count)),
        MaxMemStr => |_, v| GoValue::Int64(v.record.max_mem),
        AvgDiskStr => |_, v| GoValue::Int64(avg_int(v.record.sum_disk, v.record.exec_count)),
        MaxDiskStr => |_, v| GoValue::Int64(v.record.max_disk),
        AvgKvTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_kv_total, v.record.commit_count))
        }
        AvgPdTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_pd_total, v.record.commit_count))
        }
        AvgBackoffTotalTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_backoff_total, v.record.commit_count))
        }
        AvgWriteSQLRespTimeStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.sum_write_sql_resp_total,
                v.record.commit_count,
            ))
        },
        AvgTidbCPUTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_tidb_cpu, v.record.exec_count))
        }
        AvgTikvCPUTimeStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_tikv_cpu, v.record.exec_count))
        }
        MaxResultRowsStr => |_, v| GoValue::Int64(v.record.max_result_rows),
        MinResultRowsStr => |_, v| GoValue::Int64(v.record.min_result_rows),
        AvgResultRowsStr => {
            |_, v| GoValue::Int64(avg_int(v.record.sum_result_rows, v.record.exec_count))
        }
        PreparedStr => |_, v| GoValue::Bool(v.record.prepared),
        AvgAffectedRowsStr => |_, v| {
            GoValue::Float64(avg_float(
                v.record.sum_affected_rows as i64,
                v.record.exec_count,
            ))
        },
        FirstSeenStr => |info, v| timestamp(info, &v.record.first_seen),
        LastSeenStr => |info, v| timestamp(info, &v.record.last_seen),
        PlanInCacheStr => |_, v| GoValue::Bool(v.record.plan_in_cache),
        PlanCacheHitsStr => |_, v| GoValue::Int64(v.record.plan_cache_hits),
        PlanInBindingStr => |_, v| GoValue::Bool(v.record.plan_in_binding),
        QuerySampleTextStr => |_, v| GoValue::String(v.record.sample_sql.clone()),
        PrevSampleTextStr => |_, v| s(&v.record.prev_sql),
        PlanDigestStr => |_, v| s(&v.record.plan_digest),
        PlanStr => |_, v| {
            let plan = match decode_plan(&v.record.sample_plan) {
                Ok(plan) => plan,
                Err(err) => {
                    tidb_base::log_error!(
                        "decode plan in statement summary failed",
                        "plan" => v.record.sample_plan.as_str(),
                        "query" => v.record.sample_sql.as_slice(),
                        "error" => &err,
                    );
                    Vec::new()
                }
            };
            GoValue::String(plan)
        },
        BinaryPlan => |_, v| s(&v.record.sample_binary_plan),
        Charset => |_, v| s(&v.record.charset),
        Collation => |_, v| s(&v.record.collation),
        PlanHint => |_, v| s(&v.record.plan_hint),
        AvgRequestUnitRead => |_, v| {
            GoValue::Float64(avg_sum_float(
                v.record.ru_summary.sum_rru,
                v.record.exec_count,
            ))
        },
        MaxRequestUnitRead => |_, v| GoValue::Float64(v.record.ru_summary.max_rru),
        AvgRequestUnitWrite => |_, v| {
            GoValue::Float64(avg_sum_float(
                v.record.ru_summary.sum_wru,
                v.record.exec_count,
            ))
        },
        MaxRequestUnitWrite => |_, v| GoValue::Float64(v.record.ru_summary.max_wru),
        AvgQueuedRcTimeStr => |_, v| {
            GoValue::Int64(avg_int(
                v.record.ru_summary.sum_ru_wait_duration,
                v.record.exec_count,
            ))
        },
        MaxQueuedRcTimeStr => |_, v| GoValue::Int64(v.record.ru_summary.max_ru_wait_duration),
        ResourceGroupName => |_, v| s(&v.record.resource_group_name),
        PlanCacheUnqualifiedStr => |_, v| GoValue::Int64(v.record.plan_cache_unqualified_count),
        PlanCacheUnqualifiedLastReasonStr => |_, v| s(&v.record.plan_cache_unqualified_last_reason),
        StorageKVStr => |_, v| GoValue::Bool(v.record.storage_kv),
        StorageMPPStr => |_, v| GoValue::Bool(v.record.storage_mpp),
        _ => return None,
    };
    Some(f)
}

/// Format the backoffType map to a string or nil (`formatBackoffTypes`).
// go: formatBackoffTypes L1
pub fn format_backoff_types(backoff_map: &BTreeMap<String, i64>) -> GoValue {
    if backoff_map.is_empty() {
        return GoValue::Nil;
    }
    let mut items: Vec<(&str, i64)> = backoff_map.iter().map(|(k, &v)| (k.as_str(), v)).collect();
    items.sort_by_key(|a| std::cmp::Reverse(a.1));

    let mut out = String::new();
    for (idx, (ty, cnt)) in items.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(ty);
        out.push(':');
        out.push_str(&cnt.to_string());
    }
    GoValue::String(out.into_bytes())
}

// go: avgInt L1
pub fn avg_int(sum: i64, count: i64) -> i64 {
    if count > 0 { sum / count } else { 0 }
}

// go: avgFloat L1
pub fn avg_float(sum: i64, count: i64) -> f64 {
    if count > 0 {
        (sum as f64) / (count as f64)
    } else {
        0.0
    }
}

// go: avgSumFloat L1
pub fn avg_sum_float(sum: f64, count: i64) -> f64 {
    if count > 0 { sum / (count as f64) } else { 0.0 }
}

// go: convertEmptyToNil L1
pub fn convert_empty_to_nil(val: &str) -> GoValue {
    if val.is_empty() {
        GoValue::Nil
    } else {
        GoValue::String(val.as_bytes().to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stmtsummary::v2::record::test_helpers::{
        generate_stmt_exec_info_for_test, new_test_stmt_ctx,
    };

    struct TestColumnInfo {
        addr: String,
        tz: Arc<Location>,
    }

    impl ColumnInfo for TestColumnInfo {
        fn get_instance_addr(&self) -> &str {
            &self.addr
        }

        fn get_time_location(&self) -> &Arc<Location> {
            &self.tz
        }
    }

    #[test]
    fn column_factories_cover_all_collected_columns_and_block_n10_ru_columns() {
        let collected_cols = [
            ClusterTableInstanceColumnNameStr,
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
            SumErrorsStr,
            SumWarningsStr,
            SumLatencyStr,
            MaxLatencyStr,
            MinLatencyStr,
            AvgLatencyStr,
            AvgParseLatencyStr,
            MaxParseLatencyStr,
            AvgCompileLatencyStr,
            MaxCompileLatencyStr,
            SumCopTaskNumStr,
            MaxCopProcessTimeStr,
            MaxCopProcessAddressStr,
            MaxCopWaitTimeStr,
            MaxCopWaitAddressStr,
            AvgProcessTimeStr,
            MaxProcessTimeStr,
            AvgWaitTimeStr,
            MaxWaitTimeStr,
            AvgBackoffTimeStr,
            MaxBackoffTimeStr,
            AvgTotalKeysStr,
            MaxTotalKeysStr,
            AvgProcessedKeysStr,
            MaxProcessedKeysStr,
            AvgRocksdbDeleteSkippedCountStr,
            MaxRocksdbDeleteSkippedCountStr,
            AvgRocksdbKeySkippedCountStr,
            MaxRocksdbKeySkippedCountStr,
            AvgRocksdbBlockCacheHitCountStr,
            MaxRocksdbBlockCacheHitCountStr,
            AvgRocksdbBlockReadCountStr,
            MaxRocksdbBlockReadCountStr,
            AvgRocksdbBlockReadByteStr,
            MaxRocksdbBlockReadByteStr,
            AvgPrewriteTimeStr,
            MaxPrewriteTimeStr,
            AvgCommitTimeStr,
            MaxCommitTimeStr,
            AvgGetCommitTsTimeStr,
            MaxGetCommitTsTimeStr,
            AvgCommitBackoffTimeStr,
            MaxCommitBackoffTimeStr,
            AvgResolveLockTimeStr,
            MaxResolveLockTimeStr,
            AvgLocalLatchWaitTimeStr,
            MaxLocalLatchWaitTimeStr,
            AvgWriteKeysStr,
            MaxWriteKeysStr,
            AvgWriteSizeStr,
            MaxWriteSizeStr,
            AvgPrewriteRegionsStr,
            MaxPrewriteRegionsStr,
            AvgTxnRetryStr,
            MaxTxnRetryStr,
            SumExecRetryStr,
            SumExecRetryTimeStr,
            SumBackoffTimesStr,
            BackoffTypesStr,
            AvgMemStr,
            MaxMemStr,
            AvgDiskStr,
            MaxDiskStr,
            AvgKvTimeStr,
            AvgPdTimeStr,
            AvgBackoffTotalTimeStr,
            AvgWriteSQLRespTimeStr,
            AvgTidbCPUTimeStr,
            AvgTikvCPUTimeStr,
            MaxResultRowsStr,
            MinResultRowsStr,
            AvgResultRowsStr,
            PreparedStr,
            AvgAffectedRowsStr,
            FirstSeenStr,
            LastSeenStr,
            PlanInCacheStr,
            PlanCacheHitsStr,
            PlanInBindingStr,
            QuerySampleTextStr,
            PrevSampleTextStr,
            PlanDigestStr,
            PlanStr,
            BinaryPlan,
            Charset,
            Collation,
            PlanHint,
            ResourceGroupName,
            PlanCacheUnqualifiedStr,
            PlanCacheUnqualifiedLastReasonStr,
            StorageKVStr,
            StorageMPPStr,
        ];
        // 103 collected (incl. INSTANCE) + 6 N10 RU = 109 (108 base + INSTANCE).
        assert_eq!(collected_cols.len(), 103);

        let factories = make_column_factories(&collected_cols).unwrap();
        let sc = new_test_stmt_ctx();
        let info = generate_stmt_exec_info_for_test("digest_cols", &sc);
        let mut rec = StmtRecord::new(&info);
        rec.add(&info);

        let col_info = TestColumnInfo {
            addr: "127.0.0.1:4000".to_owned(),
            tz: gotime::utc(),
        };
        let view = ColumnRecordView::with_window(&rec, 100, 200);
        let vals: Vec<GoValue> = factories.iter().map(|f| f(&col_info, view)).collect();

        assert!(matches!(&vals[0], GoValue::String(b) if b == b"127.0.0.1:4000"));
        assert!(matches!(&vals[3], GoValue::String(b) if b == b"Select"));
        assert!(matches!(vals[10], GoValue::Int64(1))); // EXEC_COUNT
        assert!(matches!(vals[78], GoValue::Int64(20))); // AVG_TIDB_CPU_TIME
        assert!(matches!(vals[79], GoValue::Int64(10_000))); // AVG_TIKV_CPU_TIME

        // All 6 RU columns are collected after D15.2.
        let ru_cols = [
            AvgRequestUnitRead,
            MaxRequestUnitRead,
            AvgRequestUnitWrite,
            MaxRequestUnitWrite,
            AvgQueuedRcTimeStr,
            MaxQueuedRcTimeStr,
        ];
        let ru_factories = make_column_factories(&ru_cols).unwrap();
        let mut info_with_ru = generate_stmt_exec_info_for_test("digest_ru", &sc);
        info_with_ru.ru_details = Some(tidb_execdetails::clientgo::RUDetails::new_with(
            3.5,
            1.25,
            std::time::Duration::from_millis(4).as_nanos() as i64,
        ));
        let mut ru_rec = StmtRecord::new(&info_with_ru);
        ru_rec.add(&info_with_ru);
        let ru_view = ColumnRecordView::with_window(&ru_rec, 100, 200);
        let ru_vals: Vec<GoValue> = ru_factories.iter().map(|f| f(&col_info, ru_view)).collect();
        assert!(matches!(ru_vals[0], GoValue::Float64(v) if (v - 3.5).abs() < 1e-9));
        assert!(matches!(ru_vals[1], GoValue::Float64(v) if (v - 3.5).abs() < 1e-9));
        assert!(matches!(ru_vals[2], GoValue::Float64(v) if (v - 1.25).abs() < 1e-9));
        assert!(matches!(ru_vals[3], GoValue::Float64(v) if (v - 1.25).abs() < 1e-9));
        assert!(matches!(ru_vals[4], GoValue::Int64(4_000_000)));
        assert!(matches!(ru_vals[5], GoValue::Int64(4_000_000)));
    }

    #[test]
    fn helpers_match_go_semantics() {
        assert_eq!(avg_int(10, 3), 3);
        assert_eq!(avg_int(10, 0), 0);
        assert_eq!(avg_float(10, 4), 2.5);
        assert_eq!(avg_float(10, 0), 0.0);
        assert_eq!(avg_sum_float(3.0, 2), 1.5);
        assert_eq!(avg_sum_float(3.0, 0), 0.0);
        assert!(matches!(convert_empty_to_nil(""), GoValue::Nil));
        assert!(matches!(
            convert_empty_to_nil("abc"),
            GoValue::String(b) if b == b"abc"
        ));

        let mut m = BTreeMap::new();
        assert!(matches!(format_backoff_types(&m), GoValue::Nil));
        m.insert("tikvRPC".to_owned(), 2);
        m.insert("txnLock".to_owned(), 5);
        assert!(matches!(
            format_backoff_types(&m),
            GoValue::String(b) if b == b"txnLock:5,tikvRPC:2"
        ));
    }

    #[test]
    #[should_panic(expected = "should never happen")]
    fn unknown_column_panics_like_go() {
        let _ = make_column_factories(&["NON_EXISTENT_COL"]);
    }
}
