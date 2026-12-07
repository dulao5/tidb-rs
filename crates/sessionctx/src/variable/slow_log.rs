//! go-file: pkg/sessionctx/variable/slow_log.go
//!
//! The slow log record (D14.2, the slow log writer): `SlowQueryLogItems`,
//! `SessionVars.SlowLogFormat`, `writeSlowLogItem`, `kvExecDetailFormat`, the `Setter`s of
//! `SlowLogRuleFieldAccessors` and their `Match`, the warning collection and the threshold
//! matchers. The rule parser is in [`super::slow_log_rules`]; matching a rule set
//! (`Match`, `ShouldWriteSlowLog`) is the executor's (`adapter_slow_log`).
//!
//! Fields tidb-rs cannot collect yet are not written: the record lists them in one
//! `# Blocked_fields: a,b,...` line before `Succ` (owner decision 2026-12-07, D14.2 spec
//! §5.4; tracking issue #878). Go's `slow_query` reader skips an unknown field name, so the
//! file stays readable by Go's tools.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use tidb_base::contextutil::SQLWarn;
use tidb_base::errors;
use tidb_base::gostd::json::append_string_opts;
use tidb_base::gostd::strconv::format_float;
use tidb_base::gostd::time::{Duration, duration_seconds};
use tidb_base::terror;
use tidb_execdetails::clientgo::{self, RUDetails};
use tidb_execdetails::execdetails::{CopTasksDetails, ExecDetails, StmtExecDetails};
use tidb_execdetails::ppcpuusage::CPUUsages;

use super::session::SessionVars;
use super::session_methods::RewritePhaseInfo;
use super::slow_log_rules::Threshold;
use crate::stmtctx::{StatementContext, UsedStatsInfo};

/// SlowLogPlanPrefix is the prefix of the plan value (`ast.TiDBDecodePlan + "('"`).
#[allow(non_upper_case_globals)]
pub const SlowLogPlanPrefix: &str = "tidb_decode_plan('";
/// SlowLogPlanSuffix is the suffix of the plan value.
#[allow(non_upper_case_globals)]
pub const SlowLogPlanSuffix: &str = "')";

/// JSONSQLWarnForSlowLog helps to print the SQLWarn through the slow log in JSON format.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JSONSQLWarnForSlowLog {
    /// Level.
    pub level: String,
    /// Message (Go string bytes).
    pub message: Vec<u8>,
    /// IsExtra means this SQL Warn is expected to be recorded only under some conditions
    /// (like in EXPLAIN) and should haven't been recorded as a warning now, but we recorded
    /// it anyway to help diagnostics.
    pub is_extra: bool,
}

// go: extractMsgFromSQLWarn L1
fn extract_msg_from_sql_warn(sql_warn: &SQLWarn) -> Vec<u8> {
    // CollectWarningsForSlowLog guarantees sqlWarn is not nil.
    let warn = errors::cause(&sql_warn.err);
    if warn.is_normalized() {
        let sql_err = terror::to_sql_error(warn);
        return sql_err.message;
    }
    warn.error()
}

/// CollectWarningsForSlowLog collects warnings from statement context for slow log output.
// go: CollectWarningsForSlowLog L1
pub fn collect_warnings_for_slow_log(stmt_ctx: &StatementContext) -> Vec<JSONSQLWarnForSlowLog> {
    let warnings = stmt_ctx.get_warnings();
    let extra_warnings = stmt_ctx.get_extra_warnings();
    let mut res = Vec::with_capacity(warnings.len() + extra_warnings.len());
    for w in &warnings {
        res.push(JSONSQLWarnForSlowLog {
            level: w.level.to_string(),
            message: extract_msg_from_sql_warn(w),
            is_extra: false,
        });
    }
    for w in &extra_warnings {
        res.push(JSONSQLWarnForSlowLog {
            level: w.level.to_string(),
            message: extract_msg_from_sql_warn(w),
            is_extra: true,
        });
    }
    res
}

/// A value a threshold is compared with (`MatchEqual[T comparable]` / `matchGE[T
/// numericComparable]` instantiate on `int`, `int64`, `uint64`, `float64`, `bool`,
/// `string`). Go's `int` and `int64` are distinct types: a threshold parsed as `int64`
/// never equals an `int` value.
// glue: the type parameter of MatchEqual / matchGE
#[derive(Clone, Debug, PartialEq)]
pub enum MatchValue<'a> {
    /// Go `int`.
    Int(i64),
    /// Go `int64`.
    I64(i64),
    /// Go `uint64`.
    U64(u64),
    /// Go `float64`.
    F64(f64),
    /// Go `bool`.
    Bool(bool),
    /// Go `string`.
    Str(&'a str),
}

/// MatchEqual compares a value `v` with a threshold and returns true if they are equal.
// Note: the type assertion `threshold.(T)` is the variant match; parsed thresholds are
// never Go `int`.
// go: MatchEqual L1
pub fn match_equal(threshold: &Threshold, v: &MatchValue<'_>) -> bool {
    match (threshold, v) {
        (Threshold::I64(t), MatchValue::I64(v)) => v == t,
        (Threshold::U64(t), MatchValue::U64(v)) => v == t,
        (Threshold::F64(t), MatchValue::F64(v)) => v == t,
        (Threshold::Bool(t), MatchValue::Bool(v)) => v == t,
        (Threshold::Str(t), MatchValue::Str(v)) => *v == t.as_str(),
        _ => false,
    }
}

/// matchGE: `v >= threshold` when the threshold has `v`'s type.
// go: matchGE L1
pub fn match_ge(threshold: &Threshold, v: &MatchValue<'_>) -> bool {
    match (threshold, v) {
        (Threshold::I64(t), MatchValue::I64(v)) => v >= t,
        (Threshold::U64(t), MatchValue::U64(v)) => v >= t,
        (Threshold::F64(t), MatchValue::F64(v)) => v >= t,
        _ => false,
    }
}

/// uint64FromNonNegative converts a signed value to uint64 if it is non-negative.
// go: uint64FromNonNegative L1
pub fn uint64_from_non_negative(v: i64) -> Option<u64> {
    if v < 0 {
        return None;
    }
    Some(v as u64)
}

/// matchZero: whether the numeric threshold is zero.
// Note: Go's `int` case is unreachable: parsed thresholds are never `int`.
// go: matchZero L1
pub fn match_zero(threshold: &Threshold) -> bool {
    match threshold {
        Threshold::U64(v) => *v == 0,
        Threshold::I64(v) => *v == 0,
        Threshold::F64(v) => *v == 0.0,
        _ => false,
    }
}

/// ParseString returns the input string as-is.
// go: ParseString L1
pub fn parse_string(v: &str) -> Result<Threshold, tidb_base::Error> {
    Ok(Threshold::Str(v.to_owned()))
}

/// SlowLogRowPrefixStr is slow log row prefix.
#[allow(non_upper_case_globals)]
pub const SlowLogRowPrefixStr: &str = "# ";
/// SlowLogSpaceMarkStr is slow log space mark.
#[allow(non_upper_case_globals)]
pub const SlowLogSpaceMarkStr: &str = ": ";
/// SlowLogTxnStartTSStr is slow log field name.
#[allow(non_upper_case_globals)]
pub const SlowLogTxnStartTSStr: &str = "Txn_start_ts";
/// SlowLogKeyspaceName is slow log field name.
#[allow(non_upper_case_globals)]
pub const SlowLogKeyspaceName: &str = "Keyspace_name";
/// SlowLogKeyspaceID is slow log field name.
#[allow(non_upper_case_globals)]
pub const SlowLogKeyspaceID: &str = "Keyspace_ID";
/// SlowLogUserAndHostStr is the user and host field name, which is compatible with MySQL.
#[allow(non_upper_case_globals)]
pub const SlowLogUserAndHostStr: &str = "User@Host";
/// SlowLogPreprocSubQueriesStr is the number of pre-processed sub-queries.
#[allow(non_upper_case_globals)]
pub const SlowLogPreprocSubQueriesStr: &str = "Preproc_subqueries";
/// SlowLogPreProcSubQueryTimeStr is the total time of pre-processing sub-queries.
#[allow(non_upper_case_globals)]
pub const SlowLogPreProcSubQueryTimeStr: &str = "Preproc_subqueries_time";
/// SlowLogIndexNamesStr is slow log field name.
#[allow(non_upper_case_globals)]
pub const SlowLogIndexNamesStr: &str = "Index_names";
/// SlowLogQuerySQLStr is slow log field name (the `slow_query` table's column of the SQL
/// text; the slow log prints the SQL directly).
#[allow(non_upper_case_globals)]
pub const SlowLogQuerySQLStr: &str = "Query";
/// SlowLogStatsInfoStr is plan stats info.
#[allow(non_upper_case_globals)]
pub const SlowLogStatsInfoStr: &str = "Stats";
/// SlowLogCopProcAvg is the average process time of all cop-tasks.
#[allow(non_upper_case_globals)]
pub const SlowLogCopProcAvg: &str = "Cop_proc_avg";
/// SlowLogCopProcP90 is the p90 process time of all cop-tasks.
#[allow(non_upper_case_globals)]
pub const SlowLogCopProcP90: &str = "Cop_proc_p90";
/// SlowLogCopProcMax is the max process time of all cop-tasks.
#[allow(non_upper_case_globals)]
pub const SlowLogCopProcMax: &str = "Cop_proc_max";
/// SlowLogCopProcAddr is the address of TiKV where the cop-task which cost max process time run.
#[allow(non_upper_case_globals)]
pub const SlowLogCopProcAddr: &str = "Cop_proc_addr";
/// SlowLogCopWaitAvg is the average wait time of all cop-tasks.
#[allow(non_upper_case_globals)]
pub const SlowLogCopWaitAvg: &str = "Cop_wait_avg";
/// SlowLogCopWaitP90 is the p90 wait time of all cop-tasks.
#[allow(non_upper_case_globals)]
pub const SlowLogCopWaitP90: &str = "Cop_wait_p90";
/// SlowLogCopWaitMax is the max wait time of all cop-tasks.
#[allow(non_upper_case_globals)]
pub const SlowLogCopWaitMax: &str = "Cop_wait_max";
/// SlowLogCopWaitAddr is the address of TiKV where the cop-task which cost wait process time run.
#[allow(non_upper_case_globals)]
pub const SlowLogCopWaitAddr: &str = "Cop_wait_addr";
/// SlowLogCopBackoffPrefix contains backoff information.
#[allow(non_upper_case_globals)]
pub const SlowLogCopBackoffPrefix: &str = "Cop_backoff_";
/// SlowLogPrepared is used to indicate whether this sql execute in prepare.
#[allow(non_upper_case_globals)]
pub const SlowLogPrepared: &str = "Prepared";
/// SlowLogPlanFromCache is used to indicate whether this plan is from plan cache.
#[allow(non_upper_case_globals)]
pub const SlowLogPlanFromCache: &str = "Plan_from_cache";
/// SlowLogPlanFromBinding is used to indicate whether this plan is matched with the hints in the binding.
#[allow(non_upper_case_globals)]
pub const SlowLogPlanFromBinding: &str = "Plan_from_binding";
/// SlowLogHasMoreResults is used to indicate whether this sql has more following results.
#[allow(non_upper_case_globals)]
pub const SlowLogHasMoreResults: &str = "Has_more_results";
/// SlowLogPrevStmt is used to show the previous executed statement.
#[allow(non_upper_case_globals)]
pub const SlowLogPrevStmt: &str = "Prev_stmt";
/// SlowLogPlan is used to record the query plan.
#[allow(non_upper_case_globals)]
pub const SlowLogPlan: &str = "Plan";
/// SlowLogBinaryPlan is used to record the binary plan.
#[allow(non_upper_case_globals)]
pub const SlowLogBinaryPlan: &str = "Binary_plan";
/// SlowLogBinaryPlanPrefix is the prefix of the binary plan value
/// (`ast.TiDBDecodeBinaryPlan + "('"`).
#[allow(non_upper_case_globals)]
pub const SlowLogBinaryPlanPrefix: &str = "tidb_decode_binary_plan('";
/// SlowLogBackoffTotal is the total time doing backoff.
#[allow(non_upper_case_globals)]
pub const SlowLogBackoffTotal: &str = "Backoff_total";
/// SlowLogExecRetryTime is the execution retry time.
#[allow(non_upper_case_globals)]
pub const SlowLogExecRetryTime: &str = "Exec_retry_time";
/// SlowLogResultRows is the row count of the SQL result.
#[allow(non_upper_case_globals)]
pub const SlowLogResultRows: &str = "Result_rows";
/// SlowLogWarnings is the warnings generated during executing the statement.
#[allow(non_upper_case_globals)]
pub const SlowLogWarnings: &str = "Warnings";
/// SlowLogIsExplicitTxn is used to indicate whether this sql execute in explicit transaction or not.
#[allow(non_upper_case_globals)]
pub const SlowLogIsExplicitTxn: &str = "IsExplicitTxn";
/// SlowLogIsWriteCacheTable is used to indicate whether writing to the cache table need to wait for the read lock to expire.
#[allow(non_upper_case_globals)]
pub const SlowLogIsWriteCacheTable: &str = "IsWriteCacheTable";
/// SlowLogIsSyncStatsFailed is used to indicate whether any failure happen during sync stats
#[allow(non_upper_case_globals)]
pub const SlowLogIsSyncStatsFailed: &str = "IsSyncStatsFailed";
/// SlowLogRRU is the read request_unit(RU) cost
#[allow(non_upper_case_globals)]
pub const SlowLogRRU: &str = "Request_unit_read";
/// SlowLogWRU is the write request_unit(RU) cost
#[allow(non_upper_case_globals)]
pub const SlowLogWRU: &str = "Request_unit_write";
/// SlowLogWaitRUDuration is the total duration for kv requests to wait available request-units.
#[allow(non_upper_case_globals)]
pub const SlowLogWaitRUDuration: &str = "Time_queued_by_rc";
/// SlowLogTidbCPUUsageDuration is the total tidb cpu usages.
#[allow(non_upper_case_globals)]
pub const SlowLogTidbCPUUsageDuration: &str = "Tidb_cpu_time";
/// SlowLogTikvCPUUsageDuration is the total tikv cpu usages.
#[allow(non_upper_case_globals)]
pub const SlowLogTikvCPUUsageDuration: &str = "Tikv_cpu_time";
/// SlowLogStorageFromKV is used to indicate whether the statement read data from TiKV.
#[allow(non_upper_case_globals)]
pub const SlowLogStorageFromKV: &str = "Storage_from_kv";
/// SlowLogStorageFromMPP is used to indicate whether the statement read data from TiFlash.
#[allow(non_upper_case_globals)]
pub const SlowLogStorageFromMPP: &str = "Storage_from_mpp";
/// SlowLogConnIDStr is slow log field name.
#[allow(non_upper_case_globals)]
pub const SlowLogConnIDStr: &str = "Conn_ID";
/// SlowLogSessAliasStr is the session alias set by user
#[allow(non_upper_case_globals)]
pub const SlowLogSessAliasStr: &str = "Session_alias";
/// SlowLogQueryTimeStr is slow log field name.
#[allow(non_upper_case_globals)]
pub const SlowLogQueryTimeStr: &str = "Query_time";
/// SlowLogParseTimeStr is the parse sql time.
#[allow(non_upper_case_globals)]
pub const SlowLogParseTimeStr: &str = "Parse_time";
/// SlowLogCompileTimeStr is the compile plan time.
#[allow(non_upper_case_globals)]
pub const SlowLogCompileTimeStr: &str = "Compile_time";
/// SlowLogRewriteTimeStr is the rewrite time.
#[allow(non_upper_case_globals)]
pub const SlowLogRewriteTimeStr: &str = "Rewrite_time";
/// SlowLogOptimizeTimeStr is the optimization time.
#[allow(non_upper_case_globals)]
pub const SlowLogOptimizeTimeStr: &str = "Optimize_time";
/// SlowLogWaitTSTimeStr is the time of waiting TS.
#[allow(non_upper_case_globals)]
pub const SlowLogWaitTSTimeStr: &str = "Wait_TS";
/// SlowLogDBStr is slow log field name.
#[allow(non_upper_case_globals)]
pub const SlowLogDBStr: &str = "DB";
/// SlowLogIsInternalStr is slow log field name.
#[allow(non_upper_case_globals)]
pub const SlowLogIsInternalStr: &str = "Is_internal";
/// SlowLogDigestStr is slow log field name.
#[allow(non_upper_case_globals)]
pub const SlowLogDigestStr: &str = "Digest";
/// SlowLogNumCopTasksStr is the number of cop-tasks.
#[allow(non_upper_case_globals)]
pub const SlowLogNumCopTasksStr: &str = "Num_cop_tasks";
/// SlowLogMemMax is the max number bytes of memory used in this statement.
#[allow(non_upper_case_globals)]
pub const SlowLogMemMax: &str = "Mem_max";
/// SlowLogDiskMax is the max number bytes of disk used in this statement.
#[allow(non_upper_case_globals)]
pub const SlowLogDiskMax: &str = "Disk_max";
/// SlowLogKVTotal is the total time waiting for kv.
#[allow(non_upper_case_globals)]
pub const SlowLogKVTotal: &str = "KV_total";
/// SlowLogPDTotal is the total time waiting for pd.
#[allow(non_upper_case_globals)]
pub const SlowLogPDTotal: &str = "PD_total";
/// SlowLogWriteSQLRespTotal is the total time used to write response to client.
#[allow(non_upper_case_globals)]
pub const SlowLogWriteSQLRespTotal: &str = "Write_sql_response_total";
/// SlowLogSucc is used to indicate whether this sql execute successfully.
#[allow(non_upper_case_globals)]
pub const SlowLogSucc: &str = "Succ";
/// SlowLogPlanDigest is used to record the query plan digest.
#[allow(non_upper_case_globals)]
pub const SlowLogPlanDigest: &str = "Plan_digest";
/// SlowLogExecRetryCount is the execution retry count.
#[allow(non_upper_case_globals)]
pub const SlowLogExecRetryCount: &str = "Exec_retry_count";
/// SlowLogResourceGroup is the resource group name that the current session bind.
#[allow(non_upper_case_globals)]
pub const SlowLogResourceGroup: &str = "Resource_group";
/// SlowLogSessionConnectAttrs is the session connection attributes from the client.
#[allow(non_upper_case_globals)]
pub const SlowLogSessionConnectAttrs: &str = "Session_connect_attrs";

/// The field name of the `# Blocked_fields:` line: the fields of this record tidb-rs did not
/// collect and did not write (D14.2 spec §5.4). Not a Go field.
// glue: the Blocked_fields line (owner decision 2026-12-07, D14.2 spec §5.4)
#[allow(non_upper_case_globals)]
pub const SlowLogBlockedFieldsStr: &str = "Blocked_fields";
/// The name of the `use <db>;` line in the `Blocked_fields` list (one token: Go's reader
/// splits the values of a `# ` line at spaces).
// glue: the Blocked_fields line (D14.2 spec §5.4)
#[allow(non_upper_case_globals)]
pub const SlowLogUseDBLine: &str = "use";

/// The fields a record may list in its `Blocked_fields` line, in the order Go writes them
/// (`SlowLogFormat`; `Query` is the SQL text, `use` the `use <db>;` line).
// glue: the Blocked_fields line (D14.2 spec §5.4)
const BLOCKABLE_FIELDS: [&str; 16] = [
    SlowLogKeyspaceID,
    SlowLogParseTimeStr,
    SlowLogMemMax,
    SlowLogDiskMax,
    SlowLogKVTotal,
    SlowLogPDTotal,
    SlowLogBackoffTotal,
    SlowLogBinaryPlan,
    SlowLogRRU,
    SlowLogWRU,
    SlowLogWaitRUDuration,
    SlowLogTidbCPUUsageDuration,
    SlowLogTikvCPUUsageDuration,
    SlowLogPrevStmt,
    SlowLogUseDBLine,
    SlowLogQuerySQLStr,
];

/// SlowQueryLogItems is a collection of items that should be included in the
/// slow query log.
///
/// `blocked_fields` (not in Go) names the fields of this record that tidb-rs did not collect
/// (each one is set where Go reads the value, with its boundary block); `SlowLogFormat` does
/// not write them and lists them in the `Blocked_fields` line.
#[derive(Clone, Debug, Default)]
pub struct SlowQueryLogItems {
    pub txn_ts: u64,
    pub keyspace_name: String,
    pub keyspace_id: u32,
    pub sql: String,
    pub digest: String,
    pub time_total: Duration,
    pub index_names: String,
    pub cop_tasks: Option<CopTasksDetails>,
    pub exec_detail: Option<ExecDetails>,
    pub mem_max: i64,
    pub disk_max: i64,
    pub succ: bool,
    pub prepared: bool,
    pub plan_from_cache: bool,
    pub plan_from_binding: bool,
    pub has_more_results: bool,
    pub prev_stmt: String,
    pub plan: String,
    pub plan_digest: String,
    pub binary_plan: String,
    pub rewrite_info: RewritePhaseInfo,
    pub write_sql_resp_total: Duration,
    pub kv_exec_detail: Option<clientgo::ExecDetails>,
    pub exec_retry_count: u64,
    pub exec_retry_time: Duration,
    pub result_rows: i64,
    pub is_explicit_txn: bool,
    pub is_write_cache_table: bool,
    pub used_stats: Option<Arc<UsedStatsInfo>>,
    pub is_sync_stats_failed: bool,
    pub warnings: Vec<JSONSQLWarnForSlowLog>,
    pub resource_group_name: String,
    pub ru_details: Option<RUDetails>,
    pub cpu_usages: CPUUsages,
    /// query read from TiKV
    pub storage_kv: bool,
    /// query read from TiFlash
    pub storage_mpp: bool,
    /// SessionConnectAttrs holds the client connection attributes (e.g. _client_name, _os).
    pub session_connect_attrs: Option<HashMap<String, String>>,
    /// The fields tidb-rs did not collect (see the type's doc).
    // glue: the Blocked_fields line (D14.2 spec §5.4)
    pub blocked_fields: BTreeSet<&'static str>,
}

/// The values the slow log reads from Go's request context (`ctx.Value(...)`, M-GOCTX):
/// `execdetails.StmtExecDetailKey` (the server's write time of the response) and client-go's
/// `util.ExecDetailsKey`. `None` is a context without the key.
// glue: the GoCtx values of the slow log (M-GOCTX)
#[derive(Clone, Copy, Debug, Default)]
pub struct SlowLogCtx {
    pub stmt_exec_details: Option<StmtExecDetails>,
    pub kv_exec_details: Option<clientgo::ExecDetails>,
}

#[allow(non_upper_case_globals)]
const zeroStr: &str = "0";

/// `strconv.FormatFloat(d.Seconds(), 'f', -1, 64)`.
// glue: the number format of the slow log's durations
fn seconds_str(d: Duration) -> String {
    format_float(duration_seconds(d), b'f', -1, 64)
}

/// `fmt` `%v` of a float64 (`strconv.FormatFloat(f, 'g', -1, 64)`).
// glue: fmt %v of a float64
fn float_v(f: f64) -> String {
    format_float(f, b'g', -1, 64)
}

// go: kvExecDetailFormat L1
fn kv_exec_detail_format(buf: &mut String, kv_exec_detail: Option<&clientgo::ExecDetails>) {
    let Some(kv_exec_detail) = kv_exec_detail else {
        write_slow_log_item(buf, SlowLogKVTotal, zeroStr);
        write_slow_log_item(buf, SlowLogPDTotal, zeroStr);
        write_slow_log_item(buf, SlowLogBackoffTotal, zeroStr);
        return;
    };
    write_slow_log_item(
        buf,
        SlowLogKVTotal,
        &seconds_str(kv_exec_detail.wait_kv_resp_duration),
    );
    write_slow_log_item(
        buf,
        SlowLogPDTotal,
        &seconds_str(kv_exec_detail.wait_pd_resp_duration),
    );
    write_slow_log_item(
        buf,
        SlowLogBackoffTotal,
        &seconds_str(kv_exec_detail.backoff_duration),
    );
}

/// `json.Encoder` with `SetEscapeHTML(false)` of a Go string (bytes that may not be UTF-8:
/// each invalid byte is written as `�`, as Go's encoder does).
// glue: encoding/json.appendString (append_string_opts, escapeHTML = false) over the bytes of a Go string, each invalid byte written as \ufffd
fn append_go_string_no_html(out: &mut String, s: &[u8]) {
    let mut tmp = String::new();
    out.push('"');
    let mut rest = s;
    while !rest.is_empty() {
        let (valid, bad) = match std::str::from_utf8(rest) {
            Ok(v) => (v, 0),
            Err(e) => {
                let (v, after) = rest.split_at(e.valid_up_to());
                (
                    std::str::from_utf8(v).unwrap_or_default(),
                    e.error_len().unwrap_or(after.len()).max(1),
                )
            }
        };
        tmp.clear();
        append_string_opts(&mut tmp, valid, false);
        out.push_str(&tmp[1..tmp.len() - 1]);
        for _ in 0..bad {
            out.push_str("\\ufffd");
        }
        rest = &rest[valid.len() + bad..];
    }
    out.push('"');
}

/// `json.NewEncoder(&buf)` with `SetEscapeHTML(false)`, `Encode(logItems.Warnings)`:
/// `[{"Level":..,"Message":..[,"IsExtra":true]},...]` and a newline.
// glue: encoding/json of []JSONSQLWarnForSlowLog (field order and tags of the Go struct)
fn encode_warnings(buf: &mut String, warnings: &[JSONSQLWarnForSlowLog]) {
    buf.push('[');
    for (i, w) in warnings.iter().enumerate() {
        if i > 0 {
            buf.push(',');
        }
        buf.push_str("{\"Level\":");
        append_string_opts(buf, &w.level, false);
        buf.push_str(",\"Message\":");
        append_go_string_no_html(buf, &w.message);
        if w.is_extra {
            buf.push_str(",\"IsExtra\":true");
        }
        buf.push('}');
    }
    buf.push_str("]\n");
}

/// `json.NewEncoder` with `SetEscapeHTML(false)`, `Encode(map[string]string)`: the keys
/// sorted, and a newline.
// glue: encoding/json of a map[string]string (keys sorted, as Go's encoder does)
fn encode_attrs(buf: &mut String, attrs: &HashMap<String, String>) {
    let mut keys: Vec<&String> = attrs.keys().collect();
    keys.sort();
    buf.push('{');
    for (i, k) in keys.into_iter().enumerate() {
        if i > 0 {
            buf.push(',');
        }
        append_string_opts(buf, k, false);
        buf.push(':');
        append_string_opts(buf, &attrs[k], false);
    }
    buf.push_str("}\n");
}

impl SessionVars {
    /// SlowLogFormat uses for formatting slow log.
    ///
    /// The fields in `logItems.blocked_fields` are not written; they are listed in one
    /// `# Blocked_fields: a,b,...` line before `Succ` (not written when the list is empty).
    ///
    /// The slow log output is like below:
    /// ```text
    /// # Time: 2019-04-28T15:24:04.309074+08:00
    /// # Txn_start_ts: 406315658548871171
    /// # Keyspace_name: keyspace_a
    /// # Keyspace_ID: 1
    /// # User@Host: root[root] @ localhost [127.0.0.1]
    /// # Conn_ID: 6
    /// # Query_time: 4.895492
    /// # Process_time: 0.161 Request_count: 1 Total_keys: 100001 Processed_keys: 100000
    /// # DB: test
    /// # Index_names: [t1.idx1,t2.idx2]
    /// # Is_internal: false
    /// # Digest: 42a1c8aae6f133e934d4bf0147491709a8812ea05ff8819ec522780fe657b772
    /// # Stats: t1:1,t2:2
    /// # Num_cop_tasks: 10
    /// # Cop_process: Avg_time: 1s P90_time: 2s Max_time: 3s Max_addr: 10.6.131.78
    /// # Cop_wait: Avg_time: 10ms P90_time: 20ms Max_time: 30ms Max_Addr: 10.6.131.79
    /// # Memory_max: 4096
    /// # Disk_max: 65535
    /// # Succ: true
    /// # Prev_stmt: begin;
    /// select * from t_slim;
    /// ```
    // go: SessionVars.SlowLogFormat L2 (adds the Blocked_fields line and leaves out the fields listed there, D14.2 spec §5.4)
    pub fn slow_log_format(&mut self, log_items: &SlowQueryLogItems) -> String {
        let blocked = |k: &str| log_items.blocked_fields.contains(k);
        let mut buf = String::with_capacity(1024);

        write_slow_log_item(
            &mut buf,
            SlowLogTxnStartTSStr,
            &log_items.txn_ts.to_string(),
        );
        if !log_items.keyspace_name.is_empty() {
            write_slow_log_item(&mut buf, SlowLogKeyspaceName, &log_items.keyspace_name);
            if !blocked(SlowLogKeyspaceID) {
                write_slow_log_item(
                    &mut buf,
                    SlowLogKeyspaceID,
                    &log_items.keyspace_id.to_string(),
                );
            }
        }

        if let Some(user) = &self.user {
            let mut host_address = user.hostname.as_str();
            if let Some(ci) = &self.connection_info {
                host_address = ci.client_ip.as_str();
            }
            write_slow_log_item(
                &mut buf,
                SlowLogUserAndHostStr,
                &format!(
                    "{}[{}] @ {} [{}]",
                    user.username, user.username, user.hostname, host_address
                ),
            );
        }
        if self.connection_id != 0 {
            write_slow_log_item(&mut buf, SlowLogConnIDStr, &self.connection_id.to_string());
        }
        if !self.session_alias.is_empty() {
            write_slow_log_item(&mut buf, SlowLogSessAliasStr, &self.session_alias);
        }
        if log_items.exec_retry_count > 0 {
            buf.push_str(SlowLogRowPrefixStr);
            buf.push_str(SlowLogExecRetryTime);
            buf.push_str(SlowLogSpaceMarkStr);
            buf.push_str(&seconds_str(log_items.exec_retry_time));
            buf.push(' ');
            buf.push_str(SlowLogExecRetryCount);
            buf.push_str(SlowLogSpaceMarkStr);
            // strconv.Itoa(int(ExecRetryCount)): int is 64-bit.
            buf.push_str(&(log_items.exec_retry_count as i64).to_string());
            buf.push('\n');
        }
        write_slow_log_item(
            &mut buf,
            SlowLogQueryTimeStr,
            &seconds_str(log_items.time_total),
        );
        if !blocked(SlowLogParseTimeStr) {
            write_slow_log_item(
                &mut buf,
                SlowLogParseTimeStr,
                &seconds_str(self.duration_parse),
            );
        }
        write_slow_log_item(
            &mut buf,
            SlowLogCompileTimeStr,
            &seconds_str(self.duration_compile),
        );

        buf.push_str(SlowLogRowPrefixStr);
        buf.push_str(SlowLogRewriteTimeStr);
        buf.push_str(SlowLogSpaceMarkStr);
        buf.push_str(&seconds_str(log_items.rewrite_info.duration_rewrite));
        if log_items.rewrite_info.preprocess_sub_queries > 0 {
            buf.push_str(&format!(
                " {}{}{} {}{}{}",
                SlowLogPreprocSubQueriesStr,
                SlowLogSpaceMarkStr,
                log_items.rewrite_info.preprocess_sub_queries,
                SlowLogPreProcSubQueryTimeStr,
                SlowLogSpaceMarkStr,
                seconds_str(log_items.rewrite_info.duration_preprocess_sub_query)
            ));
        }
        buf.push('\n');

        write_slow_log_item(
            &mut buf,
            SlowLogOptimizeTimeStr,
            &seconds_str(self.duration_optimization),
        );
        write_slow_log_item(
            &mut buf,
            SlowLogWaitTSTimeStr,
            &seconds_str(self.duration_wait_ts),
        );

        if let Some(exec_detail) = &log_items.exec_detail {
            let exec_detail_str = exec_detail.string();
            if !exec_detail_str.is_empty() {
                buf.push_str(SlowLogRowPrefixStr);
                buf.push_str(&exec_detail_str);
                buf.push('\n');
            }
        }

        if !self.current_db.is_empty() {
            write_slow_log_item(&mut buf, SlowLogDBStr, &self.current_db.to_lowercase());
        }
        if !log_items.index_names.is_empty() {
            write_slow_log_item(&mut buf, SlowLogIndexNamesStr, &log_items.index_names);
        }

        write_slow_log_item(
            &mut buf,
            SlowLogIsInternalStr,
            &self.in_restricted_sql.to_string(),
        );
        if !log_items.digest.is_empty() {
            write_slow_log_item(&mut buf, SlowLogDigestStr, &log_items.digest);
        }
        // UsedStatsInfo.Keys() of a nil pointer is empty; the keys are sorted (BTreeMap).
        let keys = log_items
            .used_stats
            .as_ref()
            .map(|u| u.keys())
            .unwrap_or_default();
        if let Some(used_stats) = log_items.used_stats.as_ref().filter(|_| !keys.is_empty()) {
            buf.push_str(SlowLogRowPrefixStr);
            buf.push_str(SlowLogStatsInfoStr);
            buf.push_str(SlowLogSpaceMarkStr);
            let mut first_comma = false;
            for id in keys {
                let Some(used_stats_for_tbl) = used_stats.get_used_info(id) else {
                    continue;
                };
                if first_comma {
                    buf.push(',');
                }
                let mut w: Vec<u8> = Vec::new();
                used_stats_for_tbl
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .write_to_slow_log(&mut w);
                buf.push_str(&String::from_utf8_lossy(&w));
                first_comma = true;
            }
            buf.push('\n');
        }
        if let Some(cop_tasks) = &log_items.cop_tasks {
            write_slow_log_item(
                &mut buf,
                SlowLogNumCopTasksStr,
                &cop_tasks.num_cop_tasks.to_string(),
            );
            if cop_tasks.num_cop_tasks > 0 {
                // make the result stable (BTreeMap keys are sorted)
                let backoffs: Vec<&String> = cop_tasks
                    .tot_backoff_times
                    .as_ref()
                    .map(|m| m.keys().collect())
                    .unwrap_or_default();
                let get_d = |m: &Option<std::collections::BTreeMap<String, Duration>>, k: &str| {
                    m.as_ref().and_then(|m| m.get(k)).copied().unwrap_or(0)
                };
                let tot_times = |k: &str| {
                    cop_tasks
                        .tot_backoff_times
                        .as_ref()
                        .and_then(|m| m.get(k))
                        .copied()
                        .unwrap_or(0)
                };
                if cop_tasks.num_cop_tasks == 1 {
                    buf.push_str(&format!(
                        "{}{}{}{} {}{}{}\n",
                        SlowLogRowPrefixStr,
                        SlowLogCopProcAvg,
                        SlowLogSpaceMarkStr,
                        float_v(duration_seconds(cop_tasks.avg_process_time)),
                        SlowLogCopProcAddr,
                        SlowLogSpaceMarkStr,
                        cop_tasks.max_process_address
                    ));
                    buf.push_str(&format!(
                        "{}{}{}{} {}{}{}\n",
                        SlowLogRowPrefixStr,
                        SlowLogCopWaitAvg,
                        SlowLogSpaceMarkStr,
                        float_v(duration_seconds(cop_tasks.avg_wait_time)),
                        SlowLogCopWaitAddr,
                        SlowLogSpaceMarkStr,
                        cop_tasks.max_wait_address
                    ));
                    for backoff in backoffs {
                        let backoff_prefix = format!("{SlowLogCopBackoffPrefix}{backoff}_");
                        buf.push_str(&format!(
                            "{}{}total_times{}{} {}total_time{}{}\n",
                            SlowLogRowPrefixStr,
                            backoff_prefix,
                            SlowLogSpaceMarkStr,
                            tot_times(backoff),
                            backoff_prefix,
                            SlowLogSpaceMarkStr,
                            float_v(duration_seconds(get_d(
                                &cop_tasks.tot_backoff_time,
                                backoff
                            ))),
                        ));
                    }
                } else {
                    buf.push_str(&format!(
                        "{}{}{}{} {}{}{} {}{}{} {}{}{}\n",
                        SlowLogRowPrefixStr,
                        SlowLogCopProcAvg,
                        SlowLogSpaceMarkStr,
                        float_v(duration_seconds(cop_tasks.avg_process_time)),
                        SlowLogCopProcP90,
                        SlowLogSpaceMarkStr,
                        float_v(duration_seconds(cop_tasks.p90_process_time)),
                        SlowLogCopProcMax,
                        SlowLogSpaceMarkStr,
                        float_v(duration_seconds(cop_tasks.max_process_time)),
                        SlowLogCopProcAddr,
                        SlowLogSpaceMarkStr,
                        cop_tasks.max_process_address
                    ));
                    buf.push_str(&format!(
                        "{}{}{}{} {}{}{} {}{}{} {}{}{}\n",
                        SlowLogRowPrefixStr,
                        SlowLogCopWaitAvg,
                        SlowLogSpaceMarkStr,
                        float_v(duration_seconds(cop_tasks.avg_wait_time)),
                        SlowLogCopWaitP90,
                        SlowLogSpaceMarkStr,
                        float_v(duration_seconds(cop_tasks.p90_wait_time)),
                        SlowLogCopWaitMax,
                        SlowLogSpaceMarkStr,
                        float_v(duration_seconds(cop_tasks.max_wait_time)),
                        SlowLogCopWaitAddr,
                        SlowLogSpaceMarkStr,
                        cop_tasks.max_wait_address
                    ));
                    for backoff in backoffs {
                        let p = format!("{SlowLogCopBackoffPrefix}{backoff}_");
                        let m = SlowLogSpaceMarkStr;
                        let max_addr = cop_tasks
                            .max_backoff_address
                            .as_ref()
                            .and_then(|a| a.get(backoff.as_str()))
                            .cloned()
                            .unwrap_or_default();
                        buf.push_str(&format!(
                            "{SlowLogRowPrefixStr}{p}total_times{m}{} {p}total_time{m}{} \
                             {p}max_time{m}{} {p}max_addr{m}{} {p}avg_time{m}{} \
                             {p}p90_time{m}{}\n",
                            tot_times(backoff),
                            float_v(duration_seconds(get_d(
                                &cop_tasks.tot_backoff_time,
                                backoff
                            ))),
                            float_v(duration_seconds(get_d(
                                &cop_tasks.max_backoff_time,
                                backoff
                            ))),
                            max_addr,
                            float_v(duration_seconds(get_d(
                                &cop_tasks.avg_backoff_time,
                                backoff
                            ))),
                            float_v(duration_seconds(get_d(
                                &cop_tasks.p90_backoff_time,
                                backoff
                            ))),
                        ));
                    }
                }
            }
        }
        if log_items.mem_max > 0 && !blocked(SlowLogMemMax) {
            write_slow_log_item(&mut buf, SlowLogMemMax, &log_items.mem_max.to_string());
        }
        if log_items.disk_max > 0 && !blocked(SlowLogDiskMax) {
            write_slow_log_item(&mut buf, SlowLogDiskMax, &log_items.disk_max.to_string());
        }

        write_slow_log_item(&mut buf, SlowLogPrepared, &log_items.prepared.to_string());
        write_slow_log_item(
            &mut buf,
            SlowLogPlanFromCache,
            &log_items.plan_from_cache.to_string(),
        );
        write_slow_log_item(
            &mut buf,
            SlowLogPlanFromBinding,
            &log_items.plan_from_binding.to_string(),
        );
        write_slow_log_item(
            &mut buf,
            SlowLogHasMoreResults,
            &log_items.has_more_results.to_string(),
        );
        if !blocked(SlowLogKVTotal) {
            kv_exec_detail_format(&mut buf, log_items.kv_exec_detail.as_ref());
        }
        write_slow_log_item(
            &mut buf,
            SlowLogWriteSQLRespTotal,
            &seconds_str(log_items.write_sql_resp_total),
        );
        write_slow_log_item(
            &mut buf,
            SlowLogResultRows,
            &log_items.result_rows.to_string(),
        );
        if !log_items.warnings.is_empty() {
            buf.push_str(SlowLogRowPrefixStr);
            buf.push_str(SlowLogWarnings);
            buf.push_str(SlowLogSpaceMarkStr);
            // Note that the Encode() will append a '\n' so we don't need to add another.
            encode_warnings(&mut buf, &log_items.warnings);
        }
        let blocked_list: Vec<&str> = BLOCKABLE_FIELDS
            .iter()
            .copied()
            .filter(|f| blocked(f))
            .collect();
        if !blocked_list.is_empty() {
            write_slow_log_item(&mut buf, SlowLogBlockedFieldsStr, &blocked_list.join(","));
        }
        write_slow_log_item(&mut buf, SlowLogSucc, &log_items.succ.to_string());
        write_slow_log_item(
            &mut buf,
            SlowLogIsExplicitTxn,
            &log_items.is_explicit_txn.to_string(),
        );
        write_slow_log_item(
            &mut buf,
            SlowLogIsSyncStatsFailed,
            &log_items.is_sync_stats_failed.to_string(),
        );
        if !self.stmt_ctx().wait_lock_lease_time.is_zero() {
            write_slow_log_item(
                &mut buf,
                SlowLogIsWriteCacheTable,
                &log_items.is_write_cache_table.to_string(),
            );
        }
        if !log_items.plan.is_empty() {
            write_slow_log_item(&mut buf, SlowLogPlan, &log_items.plan);
        }
        if !log_items.plan_digest.is_empty() {
            write_slow_log_item(&mut buf, SlowLogPlanDigest, &log_items.plan_digest);
        }
        if !log_items.binary_plan.is_empty() {
            write_slow_log_item(&mut buf, SlowLogBinaryPlan, &log_items.binary_plan);
        }

        if !log_items.resource_group_name.is_empty() {
            write_slow_log_item(
                &mut buf,
                SlowLogResourceGroup,
                &log_items.resource_group_name,
            );
        }
        if let Some(ru_details) = &log_items.ru_details {
            let rru = ru_details.rru();
            if rru > 0.0 && !blocked(SlowLogRRU) {
                write_slow_log_item(&mut buf, SlowLogRRU, &format_float(rru, b'f', -1, 64));
            }
            let wru = ru_details.wru();
            if wru > 0.0 && !blocked(SlowLogWRU) {
                write_slow_log_item(&mut buf, SlowLogWRU, &format_float(wru, b'f', -1, 64));
            }
            let wait_ru_duration = ru_details.ru_wait_duration();
            if wait_ru_duration > 0 && !blocked(SlowLogWaitRUDuration) {
                write_slow_log_item(
                    &mut buf,
                    SlowLogWaitRUDuration,
                    &seconds_str(wait_ru_duration),
                );
            }
        }
        let cpu =
            |d: std::time::Duration| seconds_str(i64::try_from(d.as_nanos()).unwrap_or(i64::MAX));
        if !log_items.cpu_usages.tidb_cpu_time.is_zero() && !blocked(SlowLogTidbCPUUsageDuration) {
            write_slow_log_item(
                &mut buf,
                SlowLogTidbCPUUsageDuration,
                &cpu(log_items.cpu_usages.tidb_cpu_time),
            );
        }
        if !log_items.cpu_usages.tikv_cpu_time.is_zero() && !blocked(SlowLogTikvCPUUsageDuration) {
            write_slow_log_item(
                &mut buf,
                SlowLogTikvCPUUsageDuration,
                &cpu(log_items.cpu_usages.tikv_cpu_time),
            );
        }
        write_slow_log_item(
            &mut buf,
            SlowLogStorageFromKV,
            &log_items.storage_kv.to_string(),
        );
        write_slow_log_item(
            &mut buf,
            SlowLogStorageFromMPP,
            &log_items.storage_mpp.to_string(),
        );
        if let Some(attrs) = log_items
            .session_connect_attrs
            .as_ref()
            .filter(|a| !a.is_empty())
        {
            buf.push_str(SlowLogRowPrefixStr);
            buf.push_str(SlowLogSessionConnectAttrs);
            buf.push_str(SlowLogSpaceMarkStr);
            // Encode already appends \n
            encode_attrs(&mut buf, attrs);
        }
        if !log_items.prev_stmt.is_empty() && !blocked(SlowLogPrevStmt) {
            write_slow_log_item(&mut buf, SlowLogPrevStmt, &log_items.prev_stmt);
        }

        if self.current_db_changed {
            if !blocked(SlowLogUseDBLine) {
                buf.push_str(&format!("use {};\n", self.current_db.to_lowercase()));
            }
            self.current_db_changed = false;
        }

        buf.push_str(&log_items.sql);
        if !log_items.sql.ends_with(';') {
            buf.push(';');
        }

        buf
    }
}

/// writeSlowLogItem writes a slow log item in the form of: "# ${key}:${value}"
// go: writeSlowLogItem L1
pub fn write_slow_log_item(buf: &mut String, key: &str, value: &str) {
    buf.push_str(SlowLogRowPrefixStr);
    buf.push_str(key);
    buf.push_str(SlowLogSpaceMarkStr);
    buf.push_str(value);
    buf.push('\n');
}

/// The `Setter` of a `SlowLogFieldAccessor`: pre-fills a field of the items before matching
/// (or, in `CompleteSlowLogItemsForRules`, before writing).
pub type SlowLogFieldSetter = fn(&SlowLogCtx, &SessionVars, &mut SlowQueryLogItems);

/// The `Setter` of `makeExecDetailAccessor`.
// go: makeExecDetailAccessor L2 (the Setter; Parse is in slow_log_rules, the Match is exec_detail_match)
fn exec_detail_setter(_: &SlowLogCtx, se_vars: &SessionVars, items: &mut SlowQueryLogItems) {
    if items.exec_detail.is_none() {
        items.exec_detail = Some(se_vars.stmt_ctx().get_exec_details());
    }
}

/// The `Setter` of the `Mem_max` accessor (`items.MemMax = seVars.MemTracker.MaxConsumed()`):
/// the statement's memory is not tracked, so the field is listed instead of written as 0.
// glue: the Mem_max accessor's Setter
fn mem_max_setter(_: &SlowLogCtx, _: &SessionVars, items: &mut SlowQueryLogItems) {
    // glue: blocked-by:D14.2 (D15.1 statement tracker gap: SessionVars.MemTracker.MaxConsumed: no statement memory tracker on the new stack)
    items.blocked_fields.insert(SlowLogMemMax);
}

/// The `Setter` of the `Disk_max` accessor (`items.DiskMax = seVars.DiskTracker.MaxConsumed()`):
/// the statement's disk use is not tracked, so the field is listed instead of written as 0.
// glue: the Disk_max accessor's Setter
fn disk_max_setter(_: &SlowLogCtx, _: &SessionVars, items: &mut SlowQueryLogItems) {
    // glue: blocked-by:D14.2 (D15.1 statement tracker gap: SessionVars.DiskTracker.MaxConsumed: no statement disk tracker on the new stack)
    items.blocked_fields.insert(SlowLogDiskMax);
}

/// The `Setter` of `makeKVExecDetailAccessor`.
///
/// client-go's `util.ExecDetails` (the KV / PD wait times and the backoff time) is not
/// collected: the storage client adapter does not measure them, and the server puts no value
/// in the context. Go's server always has one, so the three fields Go always writes are
/// blocked instead of written as zero.
// go: makeKVExecDetailAccessor L2 (the Setter; the Match is kv_exec_detail_match)
fn kv_exec_detail_setter(ctx: &SlowLogCtx, _: &SessionVars, items: &mut SlowQueryLogItems) {
    if items.kv_exec_detail.is_none() {
        match ctx.kv_exec_details {
            Some(d) => items.kv_exec_detail = Some(d),
            None => {
                // glue: blocked-by:D14.2 (D07.2 storage client gap: client-go's util.ExecDetails: the KV / PD wait and backoff times are not measured by the storage client adapter)
                items
                    .blocked_fields
                    .extend([SlowLogKVTotal, SlowLogPDTotal, SlowLogBackoffTotal]);
            }
        }
    }
}

/// The `Setter`s of `SlowLogRuleFieldAccessors` (the accessors without a setter are not
/// listed; `Plan_digest`'s setter is registered by the executor, Go's `init` of
/// `adapter_slow_log.go`). Keys are the lower-cased field names. Go iterates its map in a
/// random order; the setters write disjoint fields, so the order does not matter.
// go-part: SlowLogRuleFieldAccessors L1 (the Setter of each accessor)
pub const SLOW_LOG_RULE_FIELD_SETTERS: &[(&str, SlowLogFieldSetter)] = &[
    ("exec_retry_count", |_, se_vars, items| {
        items.exec_retry_count = se_vars.stmt_ctx().exec_retry_count;
    }),
    ("query_time", |_, se_vars, items| {
        items.time_total = se_vars.get_total_cost_duration();
    }),
    ("rewrite_time", |_, se_vars, items| {
        items.rewrite_info = RewritePhaseInfo {
            duration_rewrite: se_vars.duration_rewrite,
            duration_preprocess_sub_query: se_vars.duration_preprocess_sub_query,
            preprocess_sub_queries: se_vars.preprocess_sub_queries,
        };
    }),
    ("digest", |_, se_vars, items| {
        let (_, digest) = se_vars.stmt_ctx().sql_digest();
        items.digest = digest.string().to_owned();
    }),
    ("num_cop_tasks", |_, se_vars, items| {
        items.cop_tasks = se_vars.stmt_ctx().sync_exec_details.cop_tasks_details();
    }),
    ("mem_max", mem_max_setter),
    ("disk_max", disk_max_setter),
    ("write_sql_response_total", |ctx, _, items| {
        if let Some(stmt_detail) = ctx.stmt_exec_details {
            items.write_sql_resp_total = stmt_detail.write_sql_resp_duration;
        }
    }),
    ("succ", |_, se_vars, items| {
        items.succ = se_vars.stmt_ctx().exec_success;
    }),
    ("resource_group", |_, se_vars, items| {
        items.resource_group_name = se_vars.stmt_ctx().resource_group_name.clone();
    }),
    ("kv_total", kv_exec_detail_setter),
    ("pd_total", kv_exec_detail_setter),
    ("process_time", exec_detail_setter),
    ("backoff_time", exec_detail_setter),
    ("total_keys", exec_detail_setter),
    ("process_keys", exec_detail_setter),
    ("cop_mvcc_read_amplification", exec_detail_setter),
    ("prewrite_time", exec_detail_setter),
    ("commit_time", exec_detail_setter),
    ("write_keys", exec_detail_setter),
    ("write_size", exec_detail_setter),
    ("prewrite_region", exec_detail_setter),
];

/// The `Match` of a `SlowLogFieldAccessor`: whether the field in the items (or the session)
/// meets the threshold.
pub type SlowLogFieldMatcher = fn(&SessionVars, &SlowQueryLogItems, &Threshold) -> bool;

/// The string of a string threshold (`threshold.(string)`): the parser of a string field
/// gives a string; Go panics on another type.
// glue: the type assertion threshold.(string)
fn threshold_string(threshold: &Threshold) -> &str {
    match threshold {
        Threshold::Str(s) => s,
        other => unreachable!("a string field's threshold is a string, got {other:?}"),
    }
}

/// The `Match` of `makeExecDetailAccessor`.
// go-part: makeExecDetailAccessor L1 (the Match)
fn exec_detail_match(
    items: &SlowQueryLogItems,
    threshold: &Threshold,
    m: fn(&ExecDetails, &Threshold) -> bool,
) -> bool {
    match &items.exec_detail {
        None => match_zero(threshold),
        Some(d) => m(d, threshold),
    }
}

/// The `Match` of `makeKVExecDetailAccessor`.
// go-part: makeKVExecDetailAccessor L1 (the Match)
fn kv_exec_detail_match(
    items: &SlowQueryLogItems,
    threshold: &Threshold,
    m: fn(&clientgo::ExecDetails, &Threshold) -> bool,
) -> bool {
    match &items.kv_exec_detail {
        None => match_zero(threshold),
        Some(d) => m(d, threshold),
    }
}

/// `ok && matchGE(threshold, v)` of a signed count converted with `uint64FromNonNegative`.
// glue: the uint64FromNonNegative / matchGE pair of the key and commit accessors
fn match_ge_non_negative(threshold: &Threshold, v: i64) -> bool {
    match uint64_from_non_negative(v) {
        Some(u) => match_ge(threshold, &MatchValue::U64(u)),
        None => false,
    }
}

/// The `Match` of each accessor of `SlowLogRuleFieldAccessors`, keyed by the lower-cased field
/// name (`Plan_digest`'s is registered by the executor, Go's `init` of
/// `adapter_slow_log.go`). Every field the rule parser accepts has one.
// go-part: SlowLogRuleFieldAccessors L1 (the Match of each accessor)
pub const SLOW_LOG_RULE_FIELD_MATCHERS: &[(&str, SlowLogFieldMatcher)] = &[
    ("conn_id", |se_vars, _, threshold| {
        match_ge(threshold, &MatchValue::U64(se_vars.connection_id))
    }),
    ("session_alias", |se_vars, _, threshold| {
        match_equal(threshold, &MatchValue::Str(&se_vars.session_alias))
    }),
    ("db", |se_vars, _, threshold| {
        match_equal(
            &Threshold::Str(tidb_base::gostd::to_lower(threshold_string(threshold))),
            &MatchValue::Str(&tidb_base::gostd::to_lower(&se_vars.current_db)),
        )
    }),
    ("exec_retry_count", |_, items, threshold| {
        match_ge(threshold, &MatchValue::U64(items.exec_retry_count))
    }),
    ("query_time", |_, items, threshold| {
        match_ge(
            threshold,
            &MatchValue::F64(duration_seconds(items.time_total)),
        )
    }),
    ("parse_time", |se_vars, _, threshold| {
        match_ge(
            threshold,
            &MatchValue::F64(duration_seconds(se_vars.duration_parse)),
        )
    }),
    ("compile_time", |se_vars, _, threshold| {
        match_ge(
            threshold,
            &MatchValue::F64(duration_seconds(se_vars.duration_compile)),
        )
    }),
    ("rewrite_time", |_, items, threshold| {
        match_ge(
            threshold,
            &MatchValue::F64(duration_seconds(items.rewrite_info.duration_rewrite)),
        )
    }),
    ("optimize_time", |se_vars, _, threshold| {
        match_ge(
            threshold,
            &MatchValue::F64(duration_seconds(se_vars.duration_optimization)),
        )
    }),
    ("wait_ts", |se_vars, _, threshold| {
        match_ge(
            threshold,
            &MatchValue::F64(duration_seconds(se_vars.duration_wait_ts)),
        )
    }),
    ("is_internal", |se_vars, _, threshold| {
        match_equal(threshold, &MatchValue::Bool(se_vars.in_restricted_sql))
    }),
    ("digest", |_, items, threshold| {
        match_equal(threshold, &MatchValue::Str(&items.digest))
    }),
    ("num_cop_tasks", |_, items, threshold| {
        match &items.cop_tasks {
            None => match_zero(threshold),
            Some(cop_tasks) => match_ge(threshold, &MatchValue::I64(cop_tasks.num_cop_tasks)),
        }
    }),
    ("mem_max", |_, items, threshold| {
        match_ge(threshold, &MatchValue::I64(items.mem_max))
    }),
    ("disk_max", |_, items, threshold| {
        match_ge(threshold, &MatchValue::I64(items.disk_max))
    }),
    ("write_sql_response_total", |_, items, threshold| {
        match_ge(
            threshold,
            &MatchValue::F64(duration_seconds(items.write_sql_resp_total)),
        )
    }),
    ("succ", |_, items, threshold| {
        match_equal(threshold, &MatchValue::Bool(items.succ))
    }),
    ("resource_group", |_, items, threshold| {
        match_equal(
            &Threshold::Str(tidb_base::gostd::to_lower(threshold_string(threshold))),
            &MatchValue::Str(&tidb_base::gostd::to_lower(&items.resource_group_name)),
        )
    }),
    // The following fields are related to util.ExecDetails.
    ("kv_total", |_, items, threshold| {
        kv_exec_detail_match(items, threshold, |d, threshold| {
            match_ge(
                threshold,
                &MatchValue::F64(duration_seconds(d.wait_kv_resp_duration)),
            )
        })
    }),
    ("pd_total", |_, items, threshold| {
        kv_exec_detail_match(items, threshold, |d, threshold| {
            match_ge(
                threshold,
                &MatchValue::F64(duration_seconds(d.wait_pd_resp_duration)),
            )
        })
    }),
    // The following fields are related to execdetails.ExecDetails.
    ("process_time", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| {
            match_ge(
                threshold,
                &MatchValue::F64(duration_seconds(
                    d.details_need_p90.time_detail.process_time,
                )),
            )
        })
    }),
    ("backoff_time", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| {
            match_ge(
                threshold,
                &MatchValue::F64(duration_seconds(d.backoff_time)),
            )
        })
    }),
    ("total_keys", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| match &d.scan_detail {
            None => match_zero(threshold),
            Some(scan) => match_ge_non_negative(threshold, scan.total_keys),
        })
    }),
    ("process_keys", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| match &d.scan_detail {
            None => match_zero(threshold),
            Some(scan) => match_ge_non_negative(threshold, scan.processed_keys),
        })
    }),
    ("cop_mvcc_read_amplification", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| match &d.scan_detail {
            Some(scan) if scan.processed_keys > 0 => match_ge(
                threshold,
                &MatchValue::F64(scan.total_keys as f64 / scan.processed_keys as f64),
            ),
            _ => match_zero(threshold),
        })
    }),
    ("prewrite_time", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| match &d.commit_detail {
            None => match_zero(threshold),
            Some(c) => match_ge(
                threshold,
                &MatchValue::F64(duration_seconds(c.prewrite_time)),
            ),
        })
    }),
    ("commit_time", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| match &d.commit_detail {
            None => match_zero(threshold),
            Some(c) => match_ge(threshold, &MatchValue::F64(duration_seconds(c.commit_time))),
        })
    }),
    ("write_keys", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| match &d.commit_detail {
            None => match_zero(threshold),
            Some(c) => match_ge_non_negative(threshold, c.write_keys),
        })
    }),
    ("write_size", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| match &d.commit_detail {
            None => match_zero(threshold),
            Some(c) => match_ge_non_negative(threshold, c.write_size),
        })
    }),
    ("prewrite_region", |_, items, threshold| {
        exec_detail_match(items, threshold, |d, threshold| match &d.commit_detail {
            None => match_zero(threshold),
            Some(c) => match_ge_non_negative(threshold, i64::from(c.prewrite_region_num)),
        })
    }),
];

/// The `Match` of the accessor of a lower-cased field name
/// (`SlowLogRuleFieldAccessors[field].Match`); `None` for the executor's `plan_digest` and
/// unknown fields.
// glue: lookup in SLOW_LOG_RULE_FIELD_MATCHERS
pub fn slow_log_rule_field_matcher(field: &str) -> Option<SlowLogFieldMatcher> {
    SLOW_LOG_RULE_FIELD_MATCHERS
        .iter()
        .find(|(f, _)| *f == field)
        .map(|(_, m)| *m)
}

/// The `Setter` of the accessor of a lower-cased field name, `None` when the accessor has
/// none (or is the executor's `plan_digest`).
// glue: lookup in SLOW_LOG_RULE_FIELD_SETTERS
pub fn slow_log_rule_field_setter(field: &str) -> Option<SlowLogFieldSetter> {
    SLOW_LOG_RULE_FIELD_SETTERS
        .iter()
        .find(|(f, _)| *f == field)
        .map(|(_, m)| *m)
}

#[cfg(test)]
#[path = "slow_log_tests.rs"]
mod tests;
