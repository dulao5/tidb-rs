//! go-file: pkg/executor/slow_query.go
//!
//! `INFORMATION_SCHEMA.SLOW_QUERY` / `CLUSTER_SLOW_QUERY` local slow-log file discovery,
//! timestamp probing, line/field parsing, column value factories, and runtime statistics
//! (`D14.2 O-3a`, `specs/D14.2-stmtsummary/spec.md` §7.8; 23/41 Go functions in
//! `pkg/executor/slow_query.go`, with the streaming `slowQueryRetriever` and planner/executor
//! wiring following in `O-3b`).

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::any::Any;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::time::Instant;

use flate2::read::GzDecoder;
use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::strconv;
use tidb_base::gostd::time::{self as gotime, Location};
use tidb_base::mysql;
use tidb_execdetails::execdetails::{
    BackoffTimeStr, BackoffTypesStr, CommitBackoffTimeStr, CommitTimeStr, CopTimeStr,
    GetCommitTSTimeStr, LocalLatchWaitTimeStr, LockKeysTimeStr, PreWriteTimeStr, PrewriteRegionStr,
    ProcessKeysStr, ProcessTimeStr, RequestCountStr, ResolveLockTimeStr,
    RocksdbBlockCacheHitCountStr, RocksdbBlockReadByteStr, RocksdbBlockReadCountStr,
    RocksdbDeleteSkippedCountStr, RocksdbKeySkippedCountStr, RuntimeStats, TotalKeysStr,
    TpSlowQueryRuntimeStat, TxnRetryStr, WaitPrewriteBinlogTimeStr, WaitTimeStr, WriteKeysStr,
    WriteSizeStr, format_duration,
};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::{Tracker, format_bytes};
use tidb_observe::plancodec::codec::decode_plan;
use tidb_parser::auth::UserIdentity;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::slow_log::{
    SlowLogBackoffDetail, SlowLogBackoffTotal, SlowLogBinaryPlan, SlowLogBinaryPlanPrefix,
    SlowLogCompileTimeStr, SlowLogCopProcAddr, SlowLogCopProcAvg, SlowLogCopProcMax,
    SlowLogCopProcP90, SlowLogCopWaitAddr, SlowLogCopWaitAvg, SlowLogCopWaitMax, SlowLogCopWaitP90,
    SlowLogDBStr, SlowLogDigestStr, SlowLogDiskMax, SlowLogExecRetryCount, SlowLogExecRetryTime,
    SlowLogHasMoreResults, SlowLogHostStr, SlowLogIndexNamesStr, SlowLogIsExplicitTxn,
    SlowLogIsInternalStr, SlowLogIsWriteCacheTable, SlowLogKVTotal, SlowLogMemMax,
    SlowLogOptimizeTimeStr, SlowLogPDTotal, SlowLogParseTimeStr, SlowLogPlan, SlowLogPlanDigest,
    SlowLogPlanFromBinding, SlowLogPlanFromCache, SlowLogPlanPrefix, SlowLogPlanSuffix,
    SlowLogPreProcSubQueryTimeStr, SlowLogPrepared, SlowLogPreprocSubQueriesStr, SlowLogPrevStmt,
    SlowLogQuerySQLStr, SlowLogQueryTimeStr, SlowLogRRU, SlowLogResourceGroup, SlowLogResultRows,
    SlowLogRewriteTimeStr, SlowLogSessAliasStr, SlowLogSessionConnectAttrs, SlowLogStartPrefixStr,
    SlowLogStatsInfoStr, SlowLogStorageFromKV, SlowLogStorageFromMPP, SlowLogSucc,
    SlowLogTidbCPUUsageDuration, SlowLogTikvCPUUsageDuration, SlowLogTimeStr, SlowLogTxnStartTSStr,
    SlowLogUserStr, SlowLogWRU, SlowLogWaitRUDuration, SlowLogWaitTSTimeStr, SlowLogWarnings,
    SlowLogWriteSQLRespTotal,
};
use tidb_sessionctx::variable::slow_log_rules::{SlowLogConnIDStr, parse_bool_str};
use tidb_sessionctx::variable::tidb_vars::MaxOfMaxAllowedPacket;
use tidb_types::datum::{
    Datum, estimated_mem_usage, new_float64_datum, new_int_datum, new_json_datum, new_string_datum,
    new_time_datum, new_uint_datum,
};
use tidb_types::fsp::MaxFsp;
use tidb_types::json::parse_binary_json_from_string;
use tidb_types::time::{Time as MysqlTime, from_go_time, new_time};

use crate::exec::ExecCtx;
use crate::glue::SessionContext;

/// `logutil.SlowLogTimeFormat` (`time.RFC3339Nano`).
pub const SlowLogTimeFormat: &str = "2006-01-02T15:04:05.999999999Z07:00";

/// `logutil.OldSlowLogTimeFormat` (legacy compatibility format).
pub const OldSlowLogTimeFormat: &str = "2006-01-02-15:04:05.999999999 -0700";

/// ParseSlowLogBatchSize is the batch size of slow-log lines for a worker to parse, exported for testing.
pub const ParseSlowLogBatchSize: usize = 64;

const MAX_READ_CACHE_SIZE: usize = 1024 * 1024 * 64;

/// Extracted time-range / ordering predicates consumed by `SlowQueryRetriever` (`O-3b`).
#[derive(Clone, Debug, Default)]
pub struct SlowQueryExtractInput {
    /// Whether the query is guaranteed empty (`SkipRequest`).
    pub skip_request: bool,
    /// Extracted `(StartTime, EndTime)` intervals.
    pub time_ranges: Vec<(gotime::Time, gotime::Time)>,
    /// Whether time-range filtering and file pruning are active (`Enable`).
    pub enable: bool,
    /// Whether to scan files and blocks in reverse chronological order (`Desc`).
    pub desc: bool,
}

/// Session-side inputs captured before `Executor::open` (N2: `open`/`next` do not hold
/// `SessionContext`).
#[derive(Clone)]
pub struct SlowQuerySessionInput {
    /// Whether the user has `PROCESS` privilege.
    pub has_process_priv: bool,
    /// Authenticated user identity (if any).
    pub user: Option<UserIdentity>,
    /// Session time zone (`SessionVars.Location()`).
    pub tz: Arc<Location>,
    /// Path to the configured slow query log file (`SessionVars.SlowQueryFile`).
    pub slow_query_file: String,
    /// Concurrent parse worker limit (`SessionVars.Concurrency.DistSQLScanConcurrency()`).
    pub concurrency: usize,
    /// Statement context for appending parse/file warnings.
    pub stmt_ctx: Arc<StatementContext>,
    /// Optional `IP:StatusPort` instance address (for `CLUSTER_SLOW_QUERY`).
    pub instance_addr: Option<String>,
    /// Optional memory tracker for accounting buffered log lines and parsed rows.
    pub mem_tracker: Option<Arc<Tracker>>,
}

impl SlowQuerySessionInput {
    /// Capture slow-query inputs from a live [`SessionContext`] during `buildMemTable`.
    // glue: N2 session capture for SlowQueryRetriever
    pub fn from_session(
        sctx: &dyn SessionContext,
        has_process_priv: bool,
        need_instance: bool,
        mem_tracker: Option<Arc<Tracker>>,
    ) -> Result<Self, Error> {
        let vars = sctx.get_session_vars();
        let instance_addr = if need_instance {
            Some(sctx.get_instance_addr()?)
        } else {
            None
        };
        Ok(Self {
            has_process_priv,
            user: vars.user.clone(),
            tz: vars.location(),
            slow_query_file: vars.fields.slow_query_file.clone(),
            concurrency: vars.fields.dist_sql_scan_concurrency.max(1) as usize,
            stmt_ctx: vars.stmt_ctx_arc(),
            instance_addr,
            mem_tracker,
        })
    }
}

/// Column value parser closure for a single `INFORMATION_SCHEMA.SLOW_QUERY` column.
pub type SlowQueryColumnValueFactory = Arc<
    dyn Fn(&mut [Datum], &str, &Arc<Location>, Option<&SlowLogChecker>) -> Result<bool, Error>
        + Send
        + Sync,
>;

/// Column setter closure for `CLUSTER_SLOW_QUERY`'s `INSTANCE` column.
pub type InstanceColumnValueFactory = Arc<dyn Fn(&mut [Datum]) + Send + Sync>;

/// Cancellation flag shared across background file/parse tasks (M-GOCTX).
#[derive(Clone, Default)]
pub struct CancelFlag(Arc<AtomicBool>);

impl CancelFlag {
    /// Signal cancellation.
    // glue: M-GOCTX cancellation trigger
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }

    /// Check whether cancellation has been signalled.
    // glue: M-GOCTX cancellation check
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Privilege and time-range filter for slow-log rows (`slowLogChecker`).
#[derive(Clone, Debug, Default)]
pub struct SlowLogChecker {
    /// Whether the session holds `PROCESS` privilege.
    pub has_process_priv: bool,
    /// Authenticated user identity.
    pub user: Option<UserIdentity>,
    /// Whether time-range filtering is enabled.
    pub enable_time_check: bool,
    /// Allowed `[start_time, end_time]` ranges in session time zone.
    pub time_ranges: Vec<SlowLogTimeRange>,
}

/// Inclusive `[start_time, end_time]` filter window (`timeRange`).
#[derive(Clone, Debug)]
pub struct SlowLogTimeRange {
    pub start_time: MysqlTime,
    pub end_time: MysqlTime,
}

impl SlowLogChecker {
    /// Check whether the current user may view a slow-log record authored by `user_name`.
    // go: slowLogChecker.hasPrivilege L1
    pub fn has_privilege(&self, user_name: &str) -> bool {
        self.has_process_priv
            || self.user.is_none()
            || self
                .user
                .as_ref()
                .is_some_and(|u| user_name == u.username.as_str())
    }

    /// Check whether `t` falls within any configured time range (always true when disabled).
    // go: slowLogChecker.isTimeValid L1
    pub fn is_time_valid(&self, t: &MysqlTime) -> bool {
        for tr in &self.time_ranges {
            if self.enable_time_check
                && t.compare(&tr.start_time) >= 0
                && t.compare(&tr.end_time) <= 0
            {
                return true;
            }
        }
        !self.enable_time_check
    }
}

/// Buffered reader wrapping either a plain file or a gzip stream.
pub enum SlowLogBufReader {
    Plain(BufReader<File>),
    Gzip(BufReader<GzDecoder<File>>),
}

/// Open a buffered reader (plain or gzip) for `lf`.
// glue: open plain or gzip buffered reader for LogFile
pub fn open_log_reader(lf: LogFile) -> Result<SlowLogBufReader, Error> {
    if !lf.compressed {
        Ok(SlowLogBufReader::Plain(BufReader::new(lf.file)))
    } else {
        let dec = GzDecoder::new(lf.file);
        if dec.header().is_none() {
            return Err(errors::new("gzip: invalid header"));
        }
        Ok(SlowLogBufReader::Gzip(BufReader::new(dec)))
    }
}

/// Read one line (stripping trailing `\n` / `\r\n`), returning `Ok(None)` on EOF and
/// enforcing `MaxOfMaxAllowedPacket` (`util.ReadLine`).
// go: getOneLine L1
pub fn get_one_line(reader: &mut SlowLogBufReader) -> Result<Option<Vec<u8>>, Error> {
    let max_line_size = MaxOfMaxAllowedPacket.load(Ordering::Relaxed) as usize;
    match reader {
        SlowLogBufReader::Plain(r) => read_line_limited(r, max_line_size),
        SlowLogBufReader::Gzip(r) => read_line_limited(r, max_line_size),
    }
}

// go-dep: pkg/util/util.go ReadLine L1
fn read_line_limited<R: BufRead>(
    reader: &mut R,
    max_line_size: usize,
) -> Result<Option<Vec<u8>>, Error> {
    let mut buf = Vec::new();
    loop {
        let available = match reader.fill_buf() {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(errors::new(e.to_string())),
        };
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            if buf.ends_with(b"\r") {
                buf.pop();
            }
            return Ok(Some(buf));
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            buf.extend_from_slice(&available[..pos]);
            reader.consume(pos + 1);
            if buf.ends_with(b"\r") {
                buf.pop();
            }
            if buf.len() > max_line_size {
                return Err(errors::errorf(
                    "single line length exceeds limit: %v",
                    &[Arg::from(max_line_size as i64)],
                ));
            }
            return Ok(Some(buf));
        }
        let n = available.len();
        buf.extend_from_slice(available);
        reader.consume(n);
        if buf.len() > max_line_size {
            return Err(errors::errorf(
                "single line length exceeds limit: %v",
                &[Arg::from(max_line_size as i64)],
            ));
        }
    }
}

/// Line offset metadata passed from reader to parse workers (`offset`).
#[derive(Clone, Copy, Debug, Default)]
pub struct LogOffset {
    pub offset: usize,
    pub length: usize,
}

/// Single slow-log record (all lines from `# Time:` through the SQL statement line).
pub type SlowLogBlock = Vec<String>;

/// Reverse `logs` (for `DESC` scan) and group them into `num`-block batches.
// go: decomposeToSlowLogTasks L1
pub fn decompose_to_slow_log_tasks(mut logs: Vec<SlowLogBlock>, num: usize) -> Vec<Vec<String>> {
    if logs.is_empty() {
        return Vec::new();
    }
    logs.reverse();
    let num = num.max(1);
    let mut decomposed: Vec<Vec<String>> = Vec::new();
    let mut log: Vec<String> = Vec::with_capacity(num * logs[0].len());
    for (i, block) in logs.into_iter().enumerate() {
        log.extend(block);
        if i > 0 && i % num == 0 {
            let cap = log.len();
            decomposed.push(std::mem::replace(&mut log, Vec::with_capacity(cap)));
        }
    }
    if !log.is_empty() {
        decomposed.push(log);
    }
    decomposed
}

/// Compute 1-based line number within the file for warning reporting.
// go: getLineIndex L1
pub fn get_line_index(offset: LogOffset, index: usize) -> usize {
    if offset.length <= index {
        index - offset.length + 1
    } else {
        offset.offset + index + 1
    }
}

/// `findMatchedRightBracket` returns the matching `]` or `}` byte index for `line[left_bracket_idx]`,
/// or `None` (`-1` in Go) on mismatch or trailing non-space character.
// go: findMatchedRightBracket L1
pub fn find_matched_right_bracket(line: &str, left_bracket_idx: usize) -> Option<usize> {
    let bytes = line.as_bytes();
    let left_bracket = *bytes.get(left_bracket_idx)?;
    let right_bracket = match left_bracket {
        b'[' => b']',
        b'{' => b'}',
        _ => return None,
    };
    let line_length = bytes.len();
    let mut current = left_bracket_idx;
    let mut left_bracket_cnt: isize = 0;
    while current < line_length {
        let b = bytes[current];
        if b == left_bracket {
            left_bracket_cnt += 1;
            current += 1;
        } else if b == right_bracket {
            left_bracket_cnt -= 1;
            if left_bracket_cnt > 0 {
                current += 1;
            } else if left_bracket_cnt == 0 {
                if current + 1 < line_length && bytes[current + 1] != b' ' {
                    return None;
                }
                return Some(current);
            } else {
                return None;
            }
        } else {
            current += 1;
        }
    }
    None
}

// go: isLetterOrNumeric L1
pub fn is_letter_or_numeric(b: u8) -> bool {
    b.is_ascii_uppercase() || b.is_ascii_lowercase() || b.is_ascii_digit()
}

/// `splitByColon` splits a `# `-stripped slow-log metadata line (`"field: value field: value..."`).
// go: splitByColon L1
pub fn split_by_colon(line: &str) -> (Vec<&str>, Vec<&str>) {
    let mut fields: Vec<&str> = Vec::with_capacity(1);
    let mut values: Vec<&str> = Vec::with_capacity(1);

    let bytes = line.as_bytes();
    let line_length = bytes.len();
    let mut parse_key = true;
    let mut current = 0usize;
    let mut err_msg: Option<&str> = None;

    while current < line_length {
        if parse_key {
            while current < line_length && !is_letter_or_numeric(bytes[current]) {
                current += 1;
            }
            let start = current;
            if current >= line_length {
                break;
            }
            while current < line_length && bytes[current] != b':' {
                current += 1;
            }
            fields.push(&line[start..current]);
            parse_key = false;
            current += 2; // bypass ": "
            if current >= line_length {
                values.push("");
            }
        } else {
            let start = current;
            if current < line_length && (bytes[current] == b'{' || bytes[current] == b'[') {
                let Some(r_brace_idx) = find_matched_right_bracket(line, current) else {
                    err_msg = Some("Braces matched error");
                    break;
                };
                current = r_brace_idx + 1;
            } else {
                while current < line_length && bytes[current] != b' ' {
                    current += 1;
                }
                // Empty value case: "Key: Key:"
                if current > 0 && bytes[current - 1] == b':' {
                    values.push("");
                    current = start;
                    parse_key = true;
                    continue;
                }
            }
            values.push(&line[start..current.min(line_length)]);
            parse_key = true;
        }
    }
    if let Some(err) = err_msg {
        tidb_base::log_warn!(
            "slow query parse slow log error",
            "Error" => err,
            "Log" => line,
        );
        return (Vec::new(), Vec::new());
    }
    if fields.len() != values.len() {
        tidb_base::log_warn!(
            "slow query parse slow log error",
            "field_count" => fields.len(),
            "value_count" => values.len(),
            "Log" => line,
        );
        return (Vec::new(), Vec::new());
    }
    (fields, values)
}

/// Extract the user or host name before any `[...]` suffix (`root[root]` -> `root`).
// go: parseUserOrHostValue L1
pub fn parse_user_or_host_value(value: &str) -> String {
    value.split('[').next().unwrap_or("").trim().to_owned()
}

// glue: Error-formatting wrapper around tidb_base::gostd::strconv::parse_float
fn parse_go_float64(value: &str) -> Result<f64, Error> {
    strconv::parse_float(value).map_err(|is_range| {
        let why = if is_range {
            "value out of range"
        } else {
            "invalid syntax"
        };
        errors::errorf(
            "strconv.ParseFloat: parsing %q: %s",
            &[Arg::from(value.to_owned()), Arg::from(why)],
        )
    })
}

/// Return the value parser closure for a `SLOW_QUERY` column name at `column_idx`.
// go: getColumnValueFactoryByName L1
pub fn get_column_value_factory_by_name(
    col_name: &str,
    column_idx: usize,
) -> Result<Option<SlowQueryColumnValueFactory>, Error> {
    let f: SlowQueryColumnValueFactory = match col_name {
        SlowLogTimeStr => Arc::new(move |row, value, tz, checker| {
            let t = parse_time(value)?;
            let time_value = new_time(from_go_time(&t.in_loc(tz)), mysql::TypeTimestamp, MaxFsp);
            if let Some(checker) = checker
                && !checker.is_time_valid(&time_value)
            {
                return Ok(false);
            }
            row[column_idx] = new_time_datum(time_value);
            Ok(true)
        }),
        SlowLogBackoffDetail => Arc::new(move |row, value, _tz, _checker| {
            let mut backoff_detail =
                String::from_utf8_lossy(row[column_idx].get_string()).into_owned();
            if !backoff_detail.is_empty() {
                backoff_detail.push(' ');
            }
            backoff_detail.push_str(value);
            row[column_idx] = new_string_datum(backoff_detail);
            Ok(true)
        }),
        SlowLogPlan => Arc::new(move |row, value, _tz, _checker| {
            let plan = parse_plan(value);
            row[column_idx] = new_string_datum(plan);
            Ok(true)
        }),
        SlowLogBinaryPlan => Arc::new(move |row, value, _tz, _checker| {
            let trimmed = if value.starts_with(SlowLogBinaryPlanPrefix)
                && value.len() >= SlowLogBinaryPlanPrefix.len() + SlowLogPlanSuffix.len()
            {
                let start = SlowLogBinaryPlanPrefix.len();
                let end = value.len() - SlowLogPlanSuffix.len();
                String::from_utf8_lossy(&value.as_bytes()[start..end]).into_owned()
            } else {
                value.to_owned()
            };
            row[column_idx] = new_string_datum(trimmed);
            Ok(true)
        }),
        SlowLogConnIDStr
        | SlowLogExecRetryCount
        | SlowLogPreprocSubQueriesStr
        | WriteKeysStr
        | WriteSizeStr
        | PrewriteRegionStr
        | TxnRetryStr
        | RequestCountStr
        | TotalKeysStr
        | ProcessKeysStr
        | RocksdbDeleteSkippedCountStr
        | RocksdbKeySkippedCountStr
        | RocksdbBlockCacheHitCountStr
        | RocksdbBlockReadCountStr
        | SlowLogTxnStartTSStr
        | RocksdbBlockReadByteStr => Arc::new(move |row, value, _tz, _checker| {
            let v = strconv::parse_uint10(value.as_bytes())
                .map_err(|e| errors::new(String::from_utf8_lossy(&e).into_owned()))?;
            row[column_idx] = new_uint_datum(v);
            Ok(true)
        }),
        SlowLogExecRetryTime
        | SlowLogQueryTimeStr
        | SlowLogParseTimeStr
        | SlowLogCompileTimeStr
        | SlowLogRewriteTimeStr
        | SlowLogPreProcSubQueryTimeStr
        | SlowLogOptimizeTimeStr
        | SlowLogWaitTSTimeStr
        | PreWriteTimeStr
        | WaitPrewriteBinlogTimeStr
        | CommitTimeStr
        | GetCommitTSTimeStr
        | CommitBackoffTimeStr
        | ResolveLockTimeStr
        | LocalLatchWaitTimeStr
        | CopTimeStr
        | ProcessTimeStr
        | WaitTimeStr
        | BackoffTimeStr
        | LockKeysTimeStr
        | SlowLogCopProcAvg
        | SlowLogCopProcP90
        | SlowLogCopProcMax
        | SlowLogCopWaitAvg
        | SlowLogCopWaitP90
        | SlowLogCopWaitMax
        | SlowLogKVTotal
        | SlowLogPDTotal
        | SlowLogBackoffTotal
        | SlowLogWriteSQLRespTotal
        | SlowLogRRU
        | SlowLogWRU
        | SlowLogWaitRUDuration
        | SlowLogTidbCPUUsageDuration
        | SlowLogTikvCPUUsageDuration => Arc::new(move |row, value, _tz, _checker| {
            let v = parse_go_float64(value)?;
            row[column_idx] = new_float64_datum(v);
            Ok(true)
        }),
        SlowLogUserStr | SlowLogHostStr | BackoffTypesStr | SlowLogDBStr | SlowLogIndexNamesStr
        | SlowLogDigestStr | SlowLogStatsInfoStr | SlowLogCopProcAddr | SlowLogCopWaitAddr
        | SlowLogPlanDigest | SlowLogPrevStmt | SlowLogQuerySQLStr | SlowLogWarnings
        | SlowLogSessAliasStr | SlowLogResourceGroup => {
            Arc::new(move |row, value, _tz, _checker| {
                row[column_idx] = new_string_datum(value.to_owned());
                Ok(true)
            })
        }
        SlowLogMemMax | SlowLogDiskMax | SlowLogResultRows => {
            Arc::new(move |row, value, _tz, _checker| {
                let (v, err) = strconv::parse_int(value.as_bytes(), "ParseInt");
                if let Err(e) = err {
                    return Err(errors::new(String::from_utf8_lossy(&e).into_owned()));
                }
                row[column_idx] = new_int_datum(v);
                Ok(true)
            })
        }
        SlowLogPrepared
        | SlowLogSucc
        | SlowLogPlanFromCache
        | SlowLogPlanFromBinding
        | SlowLogIsInternalStr
        | SlowLogIsExplicitTxn
        | SlowLogIsWriteCacheTable
        | SlowLogHasMoreResults
        | SlowLogStorageFromKV
        | SlowLogStorageFromMPP => Arc::new(move |row, value, _tz, _checker| {
            let v = parse_bool_str(value)?;
            row[column_idx] = new_int_datum(i64::from(v));
            Ok(true)
        }),
        SlowLogSessionConnectAttrs => Arc::new(move |row, value, _tz, _checker| {
            if value.is_empty() {
                return Ok(true);
            }
            let bj = parse_binary_json_from_string(value.as_bytes())?;
            row[column_idx] = new_json_datum(bj);
            Ok(true)
        }),
        _ => return Ok(None),
    };
    Ok(Some(f))
}

/// Build the `INSTANCE` column setter closure for `CLUSTER_SLOW_QUERY`.
// go: getInstanceColumnValueFactory L2 (instance address pre-resolved from SessionContext)
pub fn get_instance_column_value_factory(
    instance_addr: String,
    column_idx: usize,
) -> InstanceColumnValueFactory {
    Arc::new(move |row: &mut [Datum]| {
        row[column_idx] = new_string_datum(instance_addr.clone());
    })
}

/// Decode a `tidb_decode_plan('...')` slow-log plan field via `plancodec::decode_plan`.
// go: parsePlan L1
pub fn parse_plan(plan_string: &str) -> String {
    if plan_string.len() <= SlowLogPlanPrefix.len() + SlowLogPlanSuffix.len() {
        return plan_string.to_owned();
    }
    let start = SlowLogPlanPrefix.len();
    let end = plan_string.len() - SlowLogPlanSuffix.len();
    let inner = String::from_utf8_lossy(&plan_string.as_bytes()[start..end]);
    match decode_plan(inner.as_ref()) {
        Ok(decoded) => String::from_utf8_lossy(&decoded).into_owned(),
        Err(err) => {
            tidb_base::log_error!(
                "decode plan in slow log failed",
                "plan" => inner.as_ref(),
                "error" => &err,
            );
            inner.into_owned()
        }
    }
}

/// `ParseTime` parses a slow-log timestamp in `SlowLogTimeFormat` (`RFC3339Nano`), falling
/// back to `OldSlowLogTimeFormat` (`"2006-01-02-15:04:05.999999999 -0700"`).
// go: ParseTime L1
pub fn parse_time(s: &str) -> Result<gotime::Time, Error> {
    if let Ok(t) = gotime::Time::parse_strict_rfc3339(s) {
        return Ok(t);
    }
    match parse_old_slow_log_time(s) {
        Ok(t) => Ok(t),
        Err(err) => Err(errors::errorf(
            "string \"%v\" doesn't has a prefix that matches format \"%v\", err: %v",
            &[
                Arg::from(s.to_owned()),
                Arg::from(SlowLogTimeFormat),
                Arg::from(err),
            ],
        )),
    }
}

/// Parse legacy `OldSlowLogTimeFormat = "2006-01-02-15:04:05.999999999 -0700"`.
// go-std: time.Parse L2 (OldSlowLogTimeFormat layout only)
fn parse_old_slow_log_time(s: &str) -> Result<gotime::Time, String> {
    let b = s.as_bytes();
    let bad = |msg: &str| format!("parsing time {s:?} as {OldSlowLogTimeFormat:?}: {msg}");
    if b.len() < 25
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'-'
        || b[13] != b':'
        || b[16] != b':'
    {
        return Err(bad("cannot parse"));
    }
    let parse_u = |slice: &[u8], min: i64, max: i64| -> Result<i64, String> {
        let mut v = 0i64;
        for &c in slice {
            if !c.is_ascii_digit() {
                return Err(bad("cannot parse"));
            }
            v = v * 10 + i64::from(c - b'0');
        }
        if v < min || v > max {
            return Err(bad("value out of range"));
        }
        Ok(v)
    };
    let year = parse_u(&b[0..4], 0, 9999)?;
    let month = parse_u(&b[5..7], 1, 12)?;
    let day = parse_u(&b[8..10], 1, 31)?;
    let hour = parse_u(&b[11..13], 0, 23)?;
    let min = parse_u(&b[14..16], 0, 59)?;
    let sec = parse_u(&b[17..19], 0, 59)?;

    let mut rest = &b[19..];
    let mut nsec = 0i64;
    if rest.starts_with(b".") {
        let n = 1 + rest[1..].iter().take_while(|c| c.is_ascii_digit()).count();
        let frac = &rest[1..n];
        if frac.is_empty() || frac.len() > 9 {
            return Err(bad("cannot parse fractional seconds"));
        }
        for &c in frac {
            nsec = nsec * 10 + i64::from(c - b'0');
        }
        for _ in frac.len()..9 {
            nsec *= 10;
        }
        rest = &rest[n..];
    }
    if rest.len() != 6 || rest[0] != b' ' || (rest[1] != b'+' && rest[1] != b'-') {
        return Err(bad("cannot parse timezone"));
    }
    let sign = if rest[1] == b'-' { -1 } else { 1 };
    let zh = parse_u(&rest[2..4], 0, 23)?;
    let zm = parse_u(&rest[4..6], 0, 59)?;
    let loc = gotime::fixed_zone("", (sign * (zh * 3600 + zm * 60)) as i32);
    let t = gotime::date(year, month, day, hour, min, sec, nsec, &loc);
    if t.date() != (year, month, day) {
        return Err(bad("day out of range"));
    }
    Ok(t)
}

/// An opened slow-log file candidate with its probed start timestamp (`logFile`).
pub struct LogFile {
    pub(crate) file: File,
    pub(crate) path: PathBuf,
    pub(crate) start: MysqlTime,
    pub(crate) compressed: bool,
}

impl LogFile {
    /// Duplicate the underlying OS file handle (`try_clone`).
    // glue: handle clone for producer/probe cursor
    pub fn try_clone_handle(&self) -> io::Result<Self> {
        Ok(Self {
            file: self.file.try_clone()?,
            path: self.path.clone(),
            start: self.start,
            compressed: self.compressed,
        })
    }

    /// Return the probed file start timestamp.
    // glue: accessor for LogFile.start
    pub fn start_time(&self) -> MysqlTime {
        self.start
    }

    /// Return the file path.
    // glue: accessor for LogFile.path
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Go `filepath.Dir` / `filepath.Ext` / `filepath.Join` prefix matching helper.
// glue: matches Go filepath.Dir/Ext/Join clean-path semantics for relative paths
fn go_dir_and_prefix(log_file_path: &str) -> (PathBuf, String, bool) {
    let p = Path::new(log_file_path);
    let dir = match p.parent() {
        Some(d) if !d.as_os_str().is_empty() => d.to_path_buf(),
        _ => PathBuf::from("."),
    };
    let is_dot_dir = dir == Path::new(".") && !log_file_path.starts_with("./");
    let ext_len = p.extension().map(|e| e.len() + 1).unwrap_or(0);
    let prefix = log_file_path[..log_file_path.len() - ext_len].to_owned();
    (dir, prefix, is_dot_dir)
}

/// Discover, probe, filter, and sort all slow-log files matching `log_file_path`'s prefix
/// on Tokio's blocking pool (`slowQueryRetriever.getAllFiles`).
// go: slowQueryRetriever.getAllFiles L1 [M-GOCTX]
pub async fn get_all_files(
    ctx: &ExecCtx,
    log_file_path: &str,
    tz: Arc<Location>,
    stmt_ctx: Arc<StatementContext>,
    checker: SlowLogChecker,
    stats: Arc<SlowQueryRuntimeStats>,
    cancel: CancelFlag,
) -> Result<Vec<LogFile>, Error> {
    let log_file_path = log_file_path.to_owned();
    let killer = Arc::clone(&ctx.killer);
    tokio::task::spawn_blocking(move || {
        get_all_files_blocking(
            &log_file_path,
            &tz,
            &stmt_ctx,
            &checker,
            &stats,
            &cancel,
            &killer,
        )
    })
    .await
    .map_err(|e| errors::new(format!("slow_query get_all_files task failed: {e}")))?
}

/// Blocking implementation of `slowQueryRetriever.getAllFiles` run via `spawn_blocking`.
// glue: spawn_blocking worker body for slowQueryRetriever.getAllFiles
fn get_all_files_blocking(
    log_file_path: &str,
    tz: &Arc<Location>,
    stmt_ctx: &StatementContext,
    checker: &SlowLogChecker,
    stats: &SlowQueryRuntimeStats,
    cancel: &CancelFlag,
    killer: &SqlKiller,
) -> Result<Vec<LogFile>, Error> {
    let start_instant = Instant::now();
    let total_file_num = AtomicUsize::new(0);
    struct StatsGuard<'a> {
        stats: &'a SlowQueryRuntimeStats,
        start: Instant,
        total: &'a AtomicUsize,
    }
    impl Drop for StatsGuard<'_> {
        // glue: M-DEFER stats.initialize / totalFileNum update
        fn drop(&mut self) {
            self.stats
                .initialize_ns
                .store(self.start.elapsed().as_nanos() as i64, Ordering::Relaxed);
            self.stats
                .total_file_num
                .store(self.total.load(Ordering::Relaxed) as i64, Ordering::Relaxed);
        }
    }
    let _guard = StatsGuard {
        stats,
        start: start_instant,
        total: &total_file_num,
    };

    let (log_dir, prefix, is_dot_dir) = go_dir_and_prefix(log_file_path);
    let entries = std::fs::read_dir(&log_dir).map_err(|e| errors::new(e.to_string()))?;

    let mut dir_entries: Vec<std::fs::DirEntry> = Vec::new();
    for entry in entries {
        dir_entries.push(entry.map_err(|e| errors::new(e.to_string()))?);
    }
    dir_entries.sort_by_key(|e| e.file_name());

    let handle_err = |err: Error| {
        if err.to_string() != "EOF" {
            stmt_ctx.append_warning(err);
        }
    };

    let mut log_files: Vec<LogFile> = Vec::new();
    for entry in dir_entries {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_dir() {
            continue;
        }
        let file_name = entry.file_name();
        let joined_str = if is_dot_dir {
            file_name.to_string_lossy().into_owned()
        } else {
            log_dir.join(&file_name).to_string_lossy().into_owned()
        };
        if !joined_str.starts_with(&prefix) {
            continue;
        }
        let compressed = joined_str.ends_with(".gz");
        if cancel.is_cancelled() {
            return Err(errors::new("context canceled"));
        }
        killer.handle_signal()?;
        total_file_num.fetch_add(1, Ordering::Relaxed);

        let full_path = log_dir.join(&file_name);
        let mut file = match File::open(&full_path) {
            Ok(f) => f,
            Err(e) => {
                handle_err(errors::new(e.to_string()));
                continue;
            }
        };

        let file_start_time =
            match get_file_start_time(cancel, killer, &mut file, &full_path, compressed) {
                Ok(t) => t,
                Err(e) => {
                    if cancel.is_cancelled() || killer.handle_signal().is_err() {
                        return Err(e);
                    }
                    handle_err(e);
                    continue;
                }
            };
        let start = new_time(
            from_go_time(&file_start_time.in_loc(tz)),
            mysql::TypeDatetime,
            MaxFsp,
        );
        if checker.enable_time_check
            && !checker
                .time_ranges
                .iter()
                .any(|tr| start.compare(&tr.end_time) <= 0)
        {
            continue;
        }

        if !compressed {
            let file_end_time = match get_file_end_time(cancel, killer, &mut file, &full_path) {
                Ok(t) => t,
                Err(e) => {
                    if cancel.is_cancelled() || killer.handle_signal().is_err() {
                        return Err(e);
                    }
                    handle_err(e);
                    continue;
                }
            };
            if checker.enable_time_check {
                let end = new_time(
                    from_go_time(&file_end_time.in_loc(tz)),
                    mysql::TypeDatetime,
                    MaxFsp,
                );
                let in_ranges = checker.time_ranges.iter().any(|tr| {
                    !(start.compare(&tr.end_time) > 0 || end.compare(&tr.start_time) < 0)
                });
                if !in_ranges {
                    continue;
                }
            }
        }

        if let Err(e) = file.seek(SeekFrom::Start(0)) {
            handle_err(errors::new(e.to_string()));
            continue;
        }
        log_files.push(LogFile {
            file,
            path: full_path,
            start,
            compressed,
        });
    }

    log_files.sort_by(|a, b| a.start.compare(&b.start).cmp(&0));

    let len = log_files.len();
    let starts: Vec<MysqlTime> = log_files.iter().map(|f| f.start).collect();
    let mut ret: Vec<LogFile> = Vec::with_capacity(len);
    for (i, file) in log_files.into_iter().enumerate() {
        if i == len - 1 || !file.compressed || !checker.enable_time_check {
            ret.push(file);
            continue;
        }
        let start = starts[i];
        let end = starts[i + 1];
        let in_ranges = checker
            .time_ranges
            .iter()
            .any(|tr| !(start.compare(&tr.end_time) > 0 || end.compare(&tr.start_time) < 0));
        if in_ranges {
            ret.push(file);
        }
    }
    Ok(ret)
}

/// Scan up to the first 128 lines of `file` (plain or `.gz`) to extract its start timestamp.
// go: slowQueryRetriever.getFileStartTime L1 [M-GOCTX]
pub fn get_file_start_time(
    cancel: &CancelFlag,
    killer: &SqlKiller,
    file: &mut File,
    path: &Path,
    compressed: bool,
) -> Result<gotime::Time, Error> {
    file.seek(SeekFrom::Start(0))
        .map_err(|e| errors::new(e.to_string()))?;
    let cloned = file.try_clone().map_err(|e| errors::new(e.to_string()))?;
    let mut reader = open_log_reader(LogFile {
        file: cloned,
        path: path.to_path_buf(),
        start: MysqlTime::default(),
        compressed,
    })?;
    let mut max_num = 128usize;
    loop {
        match get_one_line(&mut reader)? {
            None => return Err(errors::new("EOF")),
            Some(line_bytes) => {
                let line = String::from_utf8_lossy(&line_bytes);
                if let Some(rest) = line.strip_prefix(SlowLogStartPrefixStr) {
                    return parse_time(rest);
                }
                max_num -= 1;
                if max_num == 0 {
                    break;
                }
                if cancel.is_cancelled() {
                    return Err(errors::new("context canceled"));
                }
                killer.handle_signal()?;
            }
        }
    }
    Err(errors::errorf(
        "malform slow query file %v",
        &[Arg::from(path.display().to_string())],
    ))
}

/// Runtime statistics for `SLOW_QUERY` execution (`slowQueryRuntimeStats`).
#[derive(Debug, Default)]
pub struct SlowQueryRuntimeStats {
    pub total_file_num: AtomicI64,
    pub read_file_num: AtomicI64,
    pub read_file_ns: AtomicI64,
    pub initialize_ns: AtomicI64,
    pub read_file_size: AtomicI64,
    pub parse_log_ns: AtomicI64,
    pub concurrent: AtomicI64,
}

impl Clone for SlowQueryRuntimeStats {
    // glue: atomic snapshot clone backing slowQueryRuntimeStats.Clone
    fn clone(&self) -> Self {
        Self {
            total_file_num: AtomicI64::new(self.total_file_num.load(Ordering::Relaxed)),
            read_file_num: AtomicI64::new(self.read_file_num.load(Ordering::Relaxed)),
            read_file_ns: AtomicI64::new(self.read_file_ns.load(Ordering::Relaxed)),
            initialize_ns: AtomicI64::new(self.initialize_ns.load(Ordering::Relaxed)),
            read_file_size: AtomicI64::new(self.read_file_size.load(Ordering::Relaxed)),
            parse_log_ns: AtomicI64::new(self.parse_log_ns.load(Ordering::Relaxed)),
            concurrent: AtomicI64::new(self.concurrent.load(Ordering::Relaxed)),
        }
    }
}

impl RuntimeStats for SlowQueryRuntimeStats {
    /// String implements the RuntimeStats interface.
    // go: slowQueryRuntimeStats.String L1
    fn string(&self) -> String {
        let init = self.initialize_ns.load(Ordering::Relaxed).max(0);
        let read_f = self.read_file_ns.load(Ordering::Relaxed).max(0);
        let parse_l = self.parse_log_ns.load(Ordering::Relaxed).max(0);
        format!(
            "initialize: {}, read_file: {}, parse_log: {{time:{}, concurrency:{}}}, total_file: {}, read_file: {}, read_size: {}",
            format_duration(init),
            format_duration(read_f),
            format_duration(parse_l),
            self.concurrent.load(Ordering::Relaxed),
            self.total_file_num.load(Ordering::Relaxed),
            self.read_file_num.load(Ordering::Relaxed),
            format_bytes(self.read_file_size.load(Ordering::Relaxed)),
        )
    }

    /// Merge implements the RuntimeStats interface.
    // go: slowQueryRuntimeStats.Merge L1
    fn merge(&mut self, other: &dyn RuntimeStats) {
        let Some(tmp) = other.as_any().downcast_ref::<SlowQueryRuntimeStats>() else {
            return;
        };
        self.total_file_num.fetch_add(
            tmp.total_file_num.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.read_file_num
            .fetch_add(tmp.read_file_num.load(Ordering::Relaxed), Ordering::Relaxed);
        self.read_file_ns
            .fetch_add(tmp.read_file_ns.load(Ordering::Relaxed), Ordering::Relaxed);
        self.initialize_ns
            .fetch_add(tmp.initialize_ns.load(Ordering::Relaxed), Ordering::Relaxed);
        self.read_file_size.fetch_add(
            tmp.read_file_size.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.parse_log_ns
            .fetch_add(tmp.parse_log_ns.load(Ordering::Relaxed), Ordering::Relaxed);
    }

    /// Clone implements the RuntimeStats interface.
    // go: slowQueryRuntimeStats.Clone L1
    fn clone_stats(&self) -> Box<dyn RuntimeStats> {
        Box::new(self.clone())
    }

    /// Tp implements the RuntimeStats interface.
    // go: slowQueryRuntimeStats.Tp L1
    fn tp(&self) -> i64 {
        TpSlowQueryRuntimeStat
    }

    // glue: RuntimeStats Any downcast helper
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Scan up to the last 128 lines from the end of an uncompressed file to extract its end time.
// go: slowQueryRetriever.getFileEndTime L1 [M-GOCTX]
pub fn get_file_end_time(
    cancel: &CancelFlag,
    killer: &SqlKiller,
    file: &mut File,
    path: &Path,
) -> Result<gotime::Time, Error> {
    let meta = file.metadata().map_err(|e| errors::new(e.to_string()))?;
    let mut end_cursor = meta.len() as i64;
    let max_line_num = 128usize;
    let mut tried = 0usize;
    loop {
        let (lines, read_bytes) = read_last_lines(cancel, killer, file, end_cursor)?;
        if read_bytes == 0 {
            break;
        }
        end_cursor -= read_bytes as i64;
        for line in lines.iter().rev() {
            if let Some(rest) = line.strip_prefix(SlowLogStartPrefixStr) {
                return parse_time(rest);
            }
        }
        tried += lines.len();
        if tried >= max_line_num {
            break;
        }
        if cancel.is_cancelled() {
            return Err(errors::new("context canceled"));
        }
        killer.handle_signal()?;
    }
    Err(errors::errorf(
        "invalid slow query file %v",
        &[Arg::from(path.display().to_string())],
    ))
}

/// Read lines backwards from `end_cursor` in `file` (`readLastLines`).
// go: readLastLines L1 [M-GOCTX]
pub fn read_last_lines(
    cancel: &CancelFlag,
    killer: &SqlKiller,
    file: &mut File,
    end_cursor: i64,
) -> Result<(Vec<String>, usize), Error> {
    let mut lines: Vec<u8> = Vec::new();
    let mut first_non_newline_pos = 0usize;
    let mut cursor = end_cursor;
    let mut size: i64 = 2048;

    loop {
        if cursor <= 0 {
            break;
        }
        if (size as usize) < MAX_READ_CACHE_SIZE {
            size *= 2;
        }
        if cursor < size {
            size = cursor;
        }
        cursor -= size;

        file.seek(SeekFrom::Start(cursor as u64))
            .map_err(|e| errors::new(e.to_string()))?;
        let mut chars = vec![0u8; size as usize];
        file.read_exact(&mut chars)
            .map_err(|e| errors::new(e.to_string()))?;

        let mut combined = Vec::with_capacity(chars.len() + lines.len());
        combined.extend_from_slice(&chars);
        combined.extend_from_slice(&lines);
        lines = combined;

        if chars.len() >= 2 {
            for i in 0..chars.len() - 1 {
                if (chars[i] == b'\n' || chars[i] == b'\r')
                    && chars[i + 1] != b'\n'
                    && chars[i + 1] != b'\r'
                {
                    first_non_newline_pos = i + 1;
                    break;
                }
            }
        }
        if first_non_newline_pos > 0 {
            break;
        }
        if cancel.is_cancelled() {
            return Err(errors::new("context canceled"));
        }
        killer.handle_signal()?;
    }

    let final_slice = &lines[first_non_newline_pos..];
    let final_len = final_slice.len();
    let final_str = String::from_utf8_lossy(final_slice).replace("\r\n", "\n");
    let split = final_str.split('\n').map(str::to_owned).collect();
    Ok((split, final_len))
}

/// Sum the byte lengths of all lines in a slow-log batch.
// go: calculateLogSize L1
pub fn calculate_log_size(log: &[String]) -> i64 {
    log.iter().map(|l| l.len() as i64).sum()
}

/// Sum the estimated memory usage of all datum rows in a parsed batch.
// go: calculateDatumsSize L1
pub fn calculate_datums_size(rows: &[Vec<Datum>]) -> i64 {
    rows.iter().map(|row| estimated_mem_usage(row, 1)).sum()
}

#[cfg(test)]
#[path = "slow_query_tests.rs"]
mod tests;
