//! go-file: pkg/executor/slow_query.go
//!
//! `INFORMATION_SCHEMA.SLOW_QUERY` / `CLUSTER_SLOW_QUERY` local slow-log file discovery,
//! timestamp probing, line/field parsing, column value factories, runtime statistics, and
//! concurrent streaming [`SlowQueryRetriever`] (`D14.2 O-3a`/`O-3b`,
//! `specs/D14.2-stmtsummary/spec.md` §7.8; 41/41 Go functions in `pkg/executor/slow_query.go`).

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::any::Any;
use std::collections::HashMap;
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
use tidb_infoschema::metadef::ClusterTableInstanceColumnName;
use tidb_infoschema::table::column::get_zero_value;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::{Tracker, format_bytes};
use tidb_model::{ColumnInfo, TableInfo};
use tidb_observe::plancodec::codec::decode_plan;
use tidb_parser::auth::UserIdentity;
use tidb_runtime::cancel::KillCancel;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::slow_log::{
    SlowLogBackoffDetail, SlowLogBackoffTotal, SlowLogBinaryPlan, SlowLogBinaryPlanPrefix,
    SlowLogCompileTimeStr, SlowLogCopBackoffPrefix, SlowLogCopProcAddr, SlowLogCopProcAvg,
    SlowLogCopProcMax, SlowLogCopProcP90, SlowLogCopWaitAddr, SlowLogCopWaitAvg, SlowLogCopWaitMax,
    SlowLogCopWaitP90, SlowLogDBStr, SlowLogDigestStr, SlowLogDiskMax, SlowLogExecRetryCount,
    SlowLogExecRetryTime, SlowLogHasMoreResults, SlowLogHostStr, SlowLogIndexNamesStr,
    SlowLogIsExplicitTxn, SlowLogIsInternalStr, SlowLogIsWriteCacheTable, SlowLogKVTotal,
    SlowLogMemMax, SlowLogOptimizeTimeStr, SlowLogPDTotal, SlowLogParseTimeStr, SlowLogPlan,
    SlowLogPlanDigest, SlowLogPlanFromBinding, SlowLogPlanFromCache, SlowLogPlanPrefix,
    SlowLogPlanSuffix, SlowLogPreProcSubQueryTimeStr, SlowLogPrepared, SlowLogPreprocSubQueriesStr,
    SlowLogPrevStmt, SlowLogPrevStmtPrefix, SlowLogQuerySQLStr, SlowLogQueryTimeStr, SlowLogRRU,
    SlowLogResourceGroup, SlowLogResultRows, SlowLogRewriteTimeStr, SlowLogRowPrefixStr,
    SlowLogSQLSuffixStr, SlowLogSessAliasStr, SlowLogSessionConnectAttrs, SlowLogSpaceMarkStr,
    SlowLogStartPrefixStr, SlowLogStatsInfoStr, SlowLogStorageFromKV, SlowLogStorageFromMPP,
    SlowLogSucc, SlowLogTidbCPUUsageDuration, SlowLogTikvCPUUsageDuration, SlowLogTimeStr,
    SlowLogTxnStartTSStr, SlowLogUserAndHostStr, SlowLogUserStr, SlowLogWRU, SlowLogWaitRUDuration,
    SlowLogWaitTSTimeStr, SlowLogWarnings, SlowLogWriteSQLRespTotal,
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
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};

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
#[derive(Clone)]
pub struct CancelFlag {
    cancelled: Arc<AtomicBool>,
    notify_tx: Arc<watch::Sender<bool>>,
}

impl Default for CancelFlag {
    // glue: M-GOCTX default CancelFlag constructor
    fn default() -> Self {
        let (tx, _) = watch::channel(false);
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            notify_tx: Arc::new(tx),
        }
    }
}

impl CancelFlag {
    /// Signal cancellation.
    // glue: M-GOCTX cancellation trigger
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        let _ = self.notify_tx.send(true);
    }

    /// Check whether cancellation has been signalled.
    // glue: M-GOCTX cancellation check
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Asynchronously wait until [`Self::cancel`] is called.
    // glue: M-GOCTX async cancellation wait for tokio::select!
    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let mut rx = self.notify_tx.subscribe();
        let _ = rx.wait_for(|&v| v).await;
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
        // Match Go `compress/gzip.readHeader`: it calls `io.ReadFull(r, z.buf[:10])` first,
        // so a 0-byte `.gz` yields `io.EOF` (ignored by `handleErr` without warning), a
        // 1..=9-byte `.gz` yields `io.ErrUnexpectedEOF` (`"unexpected EOF"`), and >=10 non-gzip
        // bytes yield `gzip: invalid header`.
        if let Ok(m) = lf.file.metadata() {
            if m.len() == 0 {
                return Err(errors::new("EOF"));
            }
            if m.len() < 10 {
                return Err(errors::new("unexpected EOF"));
            }
        }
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
///
/// Works on raw bytes just like Go's string byte slicing so `current += 2` (bypassing `": "`)
/// cannot panic when a user-controlled field (such as `# Session_alias: x y:中`) places a
/// multi-byte UTF-8 character immediately after a colon.
// go: splitByColon L1
pub fn split_by_colon(line: &str) -> (Vec<String>, Vec<String>) {
    let mut fields: Vec<String> = Vec::with_capacity(1);
    let mut values: Vec<String> = Vec::with_capacity(1);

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
            fields.push(String::from_utf8_lossy(&bytes[start..current]).into_owned());
            parse_key = false;
            current += 2; // bypass ": "
            if current >= line_length {
                values.push(String::new());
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
                    values.push(String::new());
                    current = start;
                    parse_key = true;
                    continue;
                }
            }
            values.push(
                String::from_utf8_lossy(&bytes[start..current.min(line_length)]).into_owned(),
            );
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
            // Unlike Go (which slices unconditionally when prefix matches and panics on short
            // malformed input), guard the combined prefix+suffix length so truncated lines
            // pass through unchanged instead of panicking.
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
    match gotime::Time::parse_old_slow_log_time(s) {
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

    // Go v8.5.8 computes `prefix` from the uncleaned `logFilePath` and compares it against
    // the cleaned `filepath.Join(logDir, entry.Name())` (upstream-pitfall #1345, go-bug-kept:
    // `./dir/tidb-slow.log` and `dir/../dir/tidb-slow.log` clean to `dir/tidb-slow.log` and
    // return 0 files, matching Go v8.5.8).
    let log_dir_str = tidb_base::gostd::path::dir(log_file_path);
    let log_dir = PathBuf::from(&log_dir_str);
    let ext = tidb_base::gostd::path::ext(log_file_path);
    let prefix = &log_file_path[..log_file_path.len() - ext.len()];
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
        let file_name_str = file_name.to_string_lossy();
        let joined_str = tidb_base::gostd::path::join(&[&log_dir_str, file_name_str.as_ref()]);
        if !joined_str.starts_with(prefix) {
            continue;
        }
        let compressed = joined_str.ends_with(".gz");
        if cancel.is_cancelled() {
            return Err(errors::new("context canceled"));
        }
        killer.handle_signal()?;
        total_file_num.fetch_add(1, Ordering::Relaxed);

        let full_path = PathBuf::from(&joined_str);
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

/// Parsed slow-log batch result sent from a worker to the retriever (`parsedSlowLog`).
struct ParsedSlowLog {
    rows: Vec<Vec<Datum>>,
    err: Option<Error>,
}

/// Channel handle for one ordered slow-log parse batch (`slowLogTask`).
struct SlowLogTask {
    result_rx: oneshot::Receiver<ParsedSlowLog>,
}

/// Immutable parse context shared across concurrent worker tasks.
struct SlowQueryShared {
    output_cols: Vec<Arc<ColumnInfo>>,
    column_value_factory_map: HashMap<String, SlowQueryColumnValueFactory>,
    checker: SlowLogChecker,
    tz: Arc<Location>,
    stmt_ctx: Arc<StatementContext>,
    stats: Arc<SlowQueryRuntimeStats>,
    mem_tracker: Option<Arc<Tracker>>,
    concurrency: usize,
    desc: bool,
    cancel: CancelFlag,
    killer: Arc<SqlKiller>,
    kill_cancel: KillCancel,
}

/// Blocking file-cursor state owned exclusively by the producer's `spawn_blocking` calls.
struct FileScanState {
    files: Vec<LogFile>,
    file_idx: usize,
    file_line: usize,
    reader: Option<SlowLogBufReader>,
    stats: Arc<SlowQueryRuntimeStats>,
}

impl FileScanState {
    // glue: constructor transferring discovered LogFiles into the producer scan state
    fn new(files: Vec<LogFile>, stats: Arc<SlowQueryRuntimeStats>) -> Self {
        Self {
            files,
            file_idx: 0,
            file_line: 0,
            reader: None,
            stats,
        }
    }

    /// Advance to the next slow-log file and record `read_file_size` / `read_file_num`.
    // go: slowQueryRetriever.getNextFile L1
    fn get_next_file(&mut self) -> Option<LogFile> {
        if self.file_idx >= self.files.len() {
            return None;
        }
        let lf = &self.files[self.file_idx];
        self.file_idx += 1;
        if let Ok(meta) = lf.file.metadata() {
            self.stats
                .read_file_size
                .fetch_add(meta.len() as i64, Ordering::Relaxed);
            self.stats.read_file_num.fetch_add(1, Ordering::Relaxed);
        }
        lf.try_clone_handle().ok()
    }

    /// Re-open the previous file (`file_idx - 2`) from byte 0 for reverse-scan split-record
    /// continuation (`slowQueryRetriever.getPreviousReader`).
    // go: slowQueryRetriever.getPreviousReader L1
    fn get_previous_reader(&mut self) -> Result<Option<SlowLogBufReader>, Error> {
        if self.file_idx < 2 {
            return Ok(None);
        }
        let prev_idx = self.file_idx - 2;
        let lf = &mut self.files[prev_idx];
        lf.file
            .seek(SeekFrom::Start(0))
            .map_err(|e| errors::new(e.to_string()))?;
        let cloned = lf
            .try_clone_handle()
            .map_err(|e| errors::new(e.to_string()))?;
        open_log_reader(cloned).map(Some)
    }

    /// Open a buffered reader for the next file (`slowQueryRetriever.getNextReader`).
    // go: slowQueryRetriever.getNextReader L1
    fn get_next_reader(&mut self) -> Result<Option<SlowLogBufReader>, Error> {
        let Some(lf) = self.get_next_file() else {
            return Ok(None);
        };
        open_log_reader(lf).map(Some)
    }

    /// Read up to `num` slow-log statements sequentially across files (`slowQueryRetriever.getBatchLog`).
    // go: slowQueryRetriever.getBatchLog L1 [M-GOCTX]
    fn get_batch_log(
        &mut self,
        cancel: &CancelFlag,
        killer: &SqlKiller,
        offset: &mut LogOffset,
        num: usize,
    ) -> Result<Vec<Vec<String>>, Error> {
        let Some(mut reader) = self.reader.take() else {
            return Ok(Vec::new());
        };
        let mut log: Vec<String> = Vec::with_capacity(num);
        let mut out_err: Option<Error> = None;
        let mut reader_exhausted = false;
        'outer: for _ in 0..num {
            loop {
                if cancel.is_cancelled() {
                    self.reader = Some(reader);
                    return Err(errors::new("context canceled"));
                }
                if let Err(e) = killer.handle_signal() {
                    self.reader = Some(reader);
                    return Err(e);
                }
                self.file_line += 1;
                match get_one_line(&mut reader) {
                    Ok(None) => {
                        self.file_line = 0;
                        match self.get_next_reader() {
                            Ok(Some(new_reader)) => {
                                offset.length = log.len();
                                reader = new_reader;
                                continue;
                            }
                            Ok(None) => {
                                reader_exhausted = true;
                                break 'outer;
                            }
                            Err(e) => {
                                reader_exhausted = true;
                                out_err = Some(e);
                                break 'outer;
                            }
                        }
                    }
                    Err(e) => {
                        out_err = Some(e);
                        break 'outer;
                    }
                    Ok(Some(line_bytes)) => {
                        let line = String::from_utf8_lossy(&line_bytes).into_owned();
                        let done = line.ends_with(SlowLogSQLSuffixStr)
                            && !line.starts_with("use")
                            && !line.starts_with(SlowLogRowPrefixStr);
                        log.push(line);
                        if done {
                            break;
                        }
                    }
                }
            }
        }
        if !reader_exhausted {
            self.reader = Some(reader);
        }
        if let Some(err) = out_err {
            return Err(err);
        }
        Ok(vec![log])
    }

    /// Read an entire file's slow-log blocks and decompose them in reverse chronological order
    /// (`slowQueryRetriever.getBatchLogForReversedScan`).
    // go: slowQueryRetriever.getBatchLogForReversedScan L1 [M-GOCTX]
    fn get_batch_log_for_reversed_scan(
        &mut self,
        cancel: &CancelFlag,
        killer: &SqlKiller,
        offset: &mut LogOffset,
        num: usize,
    ) -> Result<Vec<Vec<String>>, Error> {
        let Some(mut reader) = self.reader.take() else {
            return Ok(Vec::new());
        };
        let mut logs: Vec<SlowLogBlock> = Vec::new();
        let mut log: Vec<String> = Vec::new();
        let mut has_start_flag = false;
        let mut scan_previous_file = false;
        let result = loop {
            if cancel.is_cancelled() {
                break Err(errors::new("context canceled"));
            }
            if let Err(e) = killer.handle_signal() {
                break Err(e);
            }
            self.file_line += 1;
            match get_one_line(&mut reader) {
                Ok(None) => {
                    if log.is_empty() {
                        let decomposed = decompose_to_slow_log_tasks(logs, num);
                        offset.length = decomposed.len();
                        break Ok(decomposed);
                    }
                    self.file_line = 0;
                    match self.get_previous_reader() {
                        Ok(Some(prev_reader)) => {
                            reader = prev_reader;
                            scan_previous_file = true;
                            continue;
                        }
                        Ok(None) | Err(_) => {
                            break Ok(decompose_to_slow_log_tasks(logs, num));
                        }
                    }
                }
                Err(e) => break Err(e),
                Ok(Some(line_bytes)) => {
                    let line = String::from_utf8_lossy(&line_bytes).into_owned();
                    if !has_start_flag && line.starts_with(SlowLogStartPrefixStr) {
                        has_start_flag = true;
                    }
                    if has_start_flag {
                        let is_sql_end = line.ends_with(SlowLogSQLSuffixStr)
                            && !line.starts_with("use")
                            && !line.starts_with(SlowLogRowPrefixStr);
                        log.push(line);
                        if is_sql_end {
                            logs.push(std::mem::replace(&mut log, Vec::with_capacity(8)));
                            if scan_previous_file {
                                break Ok(decompose_to_slow_log_tasks(logs, num));
                            }
                            has_start_flag = false;
                        }
                    }
                }
            }
        };
        // Go `defer`: advance `self.reader` to the next (older) file for the next iteration.
        if let Ok(Some(next_reader)) = self.get_next_reader() {
            self.reader = Some(next_reader);
        }
        result
    }
}

impl SlowQueryShared {
    // glue: tracker memory accounting helper shared by parse workers
    fn mem_consume_delta(&self, bytes: i64) {
        if let Some(tracker) = &self.mem_tracker {
            let _ = tracker.consume(bytes);
        }
    }

    /// Parse a single batch of slow-log lines into datum rows (`slowQueryRetriever.parseLog`).
    // go: slowQueryRetriever.parseLog L1 [M-GOCTX]
    fn parse_log(&self, log: Vec<String>, offset: LogOffset) -> Result<Vec<Vec<Datum>>, Error> {
        let start = Instant::now();
        let log_size = calculate_log_size(&log);
        self.mem_consume_delta(log_size);

        struct ParseGuard<'a> {
            shared: &'a SlowQueryShared,
            log_size: i64,
            start: Instant,
        }
        impl Drop for ParseGuard<'_> {
            // glue: M-DEFER release log_size and record parseLog duration
            fn drop(&mut self) {
                self.shared.mem_consume_delta(-self.log_size);
                self.shared
                    .stats
                    .parse_log_ns
                    .fetch_add(self.start.elapsed().as_nanos() as i64, Ordering::Relaxed);
            }
        }
        let _guard = ParseGuard {
            shared: self,
            log_size,
            start,
        };

        let caught =
            tidb_base::panic_guard::catch_unwind_capture(std::panic::AssertUnwindSafe(|| {
                let mut data: Vec<Vec<Datum>> = Vec::new();
                let mut row: Vec<Datum> = Vec::new();
                let mut user = String::new();
                let mut start_flag = false;

                for (index, line) in log.iter().enumerate() {
                    if self.cancel.is_cancelled() {
                        return Err(errors::new("context canceled"));
                    }
                    self.killer.handle_signal()?;
                    let file_line = get_line_index(offset, index);
                    if !start_flag && let Some(rest) = line.strip_prefix(SlowLogStartPrefixStr) {
                        row = vec![Datum::default(); self.output_cols.len()];
                        user.clear();
                        let valid = self.set_column_value(
                            &mut row,
                            &self.tz,
                            SlowLogTimeStr,
                            rest,
                            Some(&self.checker),
                            file_line,
                        );
                        if valid {
                            start_flag = true;
                        }
                        continue;
                    }
                    if start_flag {
                        if let Some(mut body) = line.strip_prefix(SlowLogRowPrefixStr) {
                            let mut valid = true;
                            if let Some(rest) = body.strip_prefix(SlowLogPrevStmtPrefix) {
                                valid = self.set_column_value(
                                    &mut row,
                                    &self.tz,
                                    SlowLogPrevStmt,
                                    rest,
                                    Some(&self.checker),
                                    file_line,
                                );
                            } else if let Some(value) = body
                                .strip_prefix(SlowLogUserAndHostStr)
                                .and_then(|s| s.strip_prefix(SlowLogSpaceMarkStr))
                            {
                                let mut parts = value.splitn(2, '@');
                                let Some(u_raw) = parts.next() else {
                                    continue;
                                };
                                let Some(h_raw) = parts.next() else {
                                    continue;
                                };
                                user = parse_user_or_host_value(u_raw);
                                if !self.checker.has_privilege(&user) {
                                    start_flag = false;
                                    continue;
                                }
                                valid = self.set_column_value(
                                    &mut row,
                                    &self.tz,
                                    SlowLogUserStr,
                                    &user,
                                    Some(&self.checker),
                                    file_line,
                                );
                                if !valid {
                                    start_flag = false;
                                    continue;
                                }
                                let host = parse_user_or_host_value(h_raw);
                                valid = self.set_column_value(
                                    &mut row,
                                    &self.tz,
                                    SlowLogHostStr,
                                    &host,
                                    Some(&self.checker),
                                    file_line,
                                );
                            } else if body.starts_with(SlowLogCopBackoffPrefix) {
                                valid = self.set_column_value(
                                    &mut row,
                                    &self.tz,
                                    SlowLogBackoffDetail,
                                    body,
                                    Some(&self.checker),
                                    file_line,
                                );
                            } else if let Some(rest) = body.strip_prefix(SlowLogWarnings) {
                                body = rest.strip_prefix(SlowLogSpaceMarkStr).unwrap_or("");
                                valid = self.set_column_value(
                                    &mut row,
                                    &self.tz,
                                    SlowLogWarnings,
                                    body,
                                    Some(&self.checker),
                                    file_line,
                                );
                            } else if let Some(rest) = body
                                .strip_prefix(SlowLogSessionConnectAttrs)
                                .and_then(|s| s.strip_prefix(SlowLogSpaceMarkStr))
                            {
                                valid = self.set_column_value(
                                    &mut row,
                                    &self.tz,
                                    SlowLogSessionConnectAttrs,
                                    rest,
                                    Some(&self.checker),
                                    file_line,
                                );
                            } else if let Some(rest) = body
                                .strip_prefix(SlowLogDBStr)
                                .and_then(|s| s.strip_prefix(SlowLogSpaceMarkStr))
                            {
                                valid = self.set_column_value(
                                    &mut row,
                                    &self.tz,
                                    SlowLogDBStr,
                                    rest,
                                    Some(&self.checker),
                                    file_line,
                                );
                            } else {
                                let (fields, values) = split_by_colon(body);
                                for i in 0..fields.len() {
                                    let ok = self.set_column_value(
                                        &mut row,
                                        &self.tz,
                                        &fields[i],
                                        &values[i],
                                        Some(&self.checker),
                                        file_line,
                                    );
                                    if !ok {
                                        start_flag = false;
                                        break;
                                    }
                                }
                            }
                            if !valid {
                                start_flag = false;
                            }
                        } else if line.ends_with(SlowLogSQLSuffixStr) {
                            if line.starts_with("use") {
                                continue;
                            }
                            if !self.checker.has_privilege(&user) {
                                start_flag = false;
                                continue;
                            }
                            let _ = self.set_column_value(
                                &mut row,
                                &self.tz,
                                SlowLogQuerySQLStr,
                                line,
                                Some(&self.checker),
                                file_line,
                            );
                            self.set_default_value(&mut row);
                            self.mem_consume_delta(estimated_mem_usage(&row, 1));
                            data.push(std::mem::take(&mut row));
                            start_flag = false;
                        } else {
                            start_flag = false;
                        }
                    }
                }
                Ok(data)
            }));

        match caught {
            Ok(res) => res,
            Err((payload, captured_bt)) => {
                let err = errors::new(tidb_base::panic_guard::panic_payload_message(&*payload));
                let bt = captured_bt
                    .unwrap_or_else(|| std::backtrace::Backtrace::force_capture().to_string());
                tidb_base::log_warn!(
                    "slow query parse slow log panic",
                    "error" => &err,
                    "stack" => bt.as_str(),
                );
                Err(err)
            }
        }
    }

    /// Populate one column value (or enforce `# Time:` filter even when `Time` is pruned,
    /// Go issue #34320) (`slowQueryRetriever.setColumnValue`).
    // go: slowQueryRetriever.setColumnValue L1
    fn set_column_value(
        &self,
        row: &mut [Datum],
        tz: &Arc<Location>,
        field: &str,
        value: &str,
        checker: Option<&SlowLogChecker>,
        line_num: usize,
    ) -> bool {
        let Some(factory) = self.column_value_factory_map.get(field) else {
            if field == SlowLogTimeStr
                && let Some(checker) = checker
            {
                let t = match parse_time(value) {
                    Ok(t) => t,
                    Err(err) => {
                        let w = errors::errorf(
                            "Parse slow log at line %v, failed field is %v, failed value is %v, error is %v",
                            &[
                                Arg::from(line_num as i64),
                                Arg::from(field.to_owned()),
                                Arg::from(value.to_owned()),
                                Arg::from(err.to_string()),
                            ],
                        );
                        self.stmt_ctx.append_warning(w);
                        return false;
                    }
                };
                let time_value =
                    new_time(from_go_time(&t.in_loc(tz)), mysql::TypeTimestamp, MaxFsp);
                return checker.is_time_valid(&time_value);
            }
            return true;
        };
        match factory(row, value, tz, checker) {
            Ok(valid) => valid,
            Err(err) => {
                let w = errors::errorf(
                    "Parse slow log at line %v, failed field is %v, failed value is %v, error is %v",
                    &[
                        Arg::from(line_num as i64),
                        Arg::from(field.to_owned()),
                        Arg::from(value.to_owned()),
                        Arg::from(err.to_string()),
                    ],
                );
                self.stmt_ctx.append_warning(w);
                true
            }
        }
    }

    /// Fill any unset (`Null`) output columns with their table zero values
    /// (`slowQueryRetriever.setDefaultValue`).
    // go: slowQueryRetriever.setDefaultValue L1
    fn set_default_value(&self, row: &mut [Datum]) {
        for (i, d) in row.iter_mut().enumerate() {
            if !d.is_null() {
                continue;
            }
            *d = get_zero_value(&self.output_cols[i]);
        }
    }
}

/// Non-blocking result handoff matching Go `slowQueryRetriever.sendParsedSlowLogCh`.
// go: slowQueryRetriever.sendParsedSlowLogCh L1
fn send_parsed_slow_log_ch(tx: oneshot::Sender<ParsedSlowLog>, re: ParsedSlowLog) {
    let _ = tx.send(re);
}

/// Streaming retriever for `INFORMATION_SCHEMA.SLOW_QUERY` and `CLUSTER_SLOW_QUERY`
/// (`slowQueryRetriever`, `pkg/executor/slow_query.go:57-269`).
pub struct SlowQueryRetriever {
    table: Arc<TableInfo>,
    output_cols: Vec<Arc<ColumnInfo>>,
    extractor: SlowQueryExtractInput,
    session: SlowQuerySessionInput,
    initialized: bool,
    instance_factory: Option<InstanceColumnValueFactory>,
    stats: Arc<SlowQueryRuntimeStats>,
    last_fetch_size: i64,
    cancel: CancelFlag,
    task_rx: Option<mpsc::Receiver<SlowLogTask>>,
    producer_handle: Option<JoinHandle<()>>,
    pending_files: Vec<LogFile>,
    shared: Option<Arc<SlowQueryShared>>,
}

impl SlowQueryRetriever {
    /// Construct a new `SlowQueryRetriever` from plan metadata and N2 session inputs.
    // glue: constructor for MemTableReaderExec::SlowQuery
    pub fn new(
        table: Arc<TableInfo>,
        output_cols: Vec<Arc<ColumnInfo>>,
        extractor: SlowQueryExtractInput,
        session: SlowQuerySessionInput,
    ) -> Self {
        Self {
            table,
            output_cols,
            extractor,
            session,
            initialized: false,
            instance_factory: None,
            stats: Arc::new(SlowQueryRuntimeStats::default()),
            last_fetch_size: 0,
            cancel: CancelFlag::default(),
            task_rx: None,
            producer_handle: None,
            pending_files: Vec::new(),
            shared: None,
        }
    }

    /// Retrieve the next batch of slow-query rows (`slowQueryRetriever.retrieve`).
    // go: slowQueryRetriever.retrieve L1 [M-GOCTX]
    pub async fn retrieve(&mut self, ctx: &ExecCtx) -> Result<Vec<Vec<Datum>>, Error> {
        let _ = &self.table;
        if !self.initialized {
            self.initialize(ctx).await?;
            self.initialize_async_parsing(ctx);
        }
        self.data_for_slow_log(ctx).await
    }

    /// Build column value factories, checker, and discover/prune matching slow-log files
    /// (`slowQueryRetriever.initialize`).
    // go: slowQueryRetriever.initialize L1 [M-GOCTX]
    async fn initialize(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let mut column_value_factory_map = HashMap::with_capacity(self.output_cols.len());
        for (idx, col) in self.output_cols.iter().enumerate() {
            if col.name.o == ClusterTableInstanceColumnName {
                let addr = self.session.instance_addr.clone().ok_or_else(|| {
                    errors::new("instance address not captured for CLUSTER_SLOW_QUERY")
                })?;
                self.instance_factory = Some(get_instance_column_value_factory(addr, idx));
                continue;
            }
            let factory = get_column_value_factory_by_name(&col.name.o, idx)?;
            let Some(factory) = factory else {
                panic!(
                    "should never happen, should register new column {} into getColumnValueFactoryByName function",
                    col.name.o
                );
            };
            column_value_factory_map.insert(col.name.o.clone(), factory);
        }

        let mut checker = SlowLogChecker {
            has_process_priv: self.session.has_process_priv,
            user: self.session.user.clone(),
            enable_time_check: self.extractor.enable,
            time_ranges: Vec::with_capacity(self.extractor.time_ranges.len()),
        };
        for (s, e) in &self.extractor.time_ranges {
            let start_time = new_time(
                from_go_time(&s.in_loc(&self.session.tz)),
                mysql::TypeDatetime,
                MaxFsp,
            );
            let end_time = new_time(
                from_go_time(&e.in_loc(&self.session.tz)),
                mysql::TypeDatetime,
                MaxFsp,
            );
            checker.time_ranges.push(SlowLogTimeRange {
                start_time,
                end_time,
            });
        }

        self.stats = Arc::new(SlowQueryRuntimeStats::default());
        self.initialized = true;
        let mut files = get_all_files(
            ctx,
            &self.session.slow_query_file,
            Arc::clone(&self.session.tz),
            Arc::clone(&self.session.stmt_ctx),
            checker.clone(),
            Arc::clone(&self.stats),
            self.cancel.clone(),
        )
        .await?;
        if self.extractor.desc {
            files.reverse();
        }
        self.pending_files = files;
        self.shared = Some(Arc::new(SlowQueryShared {
            output_cols: self.output_cols.clone(),
            column_value_factory_map,
            checker,
            tz: Arc::clone(&self.session.tz),
            stmt_ctx: Arc::clone(&self.session.stmt_ctx),
            stats: Arc::clone(&self.stats),
            mem_tracker: self.session.mem_tracker.clone(),
            concurrency: self.session.concurrency.max(1),
            desc: self.extractor.desc,
            cancel: self.cancel.clone(),
            killer: Arc::clone(&ctx.killer),
            kill_cancel: ctx.cancel.clone(),
        }));
        Ok(())
    }

    /// Spawn the background producer task (`slowQueryRetriever.initializeAsyncParsing`).
    // go: slowQueryRetriever.initializeAsyncParsing L1 [M-GOCTX]
    fn initialize_async_parsing(&mut self, ctx: &ExecCtx) {
        let (task_tx, task_rx) = mpsc::channel(1);
        self.task_rx = Some(task_rx);
        let files = std::mem::take(&mut self.pending_files);
        let Some(shared) = self.shared.clone() else {
            return;
        };
        let stats = Arc::clone(&self.stats);
        let fut = async move {
            Self::parse_data_for_slow_log(FileScanState::new(files, stats), shared, task_tx).await;
        };
        // Its parse workers run where it runs: not on the thread of the connection.
        self.producer_handle = Some(match &ctx.pool {
            Some(pool) => pool.spawn("slow log parser", fut),
            None => tokio::spawn(fut),
        });
    }

    /// Producer entry point: open the first reader and drive batch parsing
    /// (`slowQueryRetriever.parseDataForSlowLog`).
    // go: slowQueryRetriever.parseDataForSlowLog L1 [M-GOCTX]
    async fn parse_data_for_slow_log(
        state: FileScanState,
        shared: Arc<SlowQueryShared>,
        task_tx: mpsc::Sender<SlowLogTask>,
    ) {
        let open_res = tokio::task::spawn_blocking(move || {
            let mut state = state;
            let reader = state.get_next_reader().ok().flatten();
            state.reader = reader;
            state
        })
        .await;
        let Ok(state) = open_res else {
            return;
        };
        if state.reader.is_none() {
            return;
        }
        Self::parse_slow_log(state, shared, task_tx, ParseSlowLogBatchSize).await;
    }

    /// Read log batches and fan out up to `concurrency` parallel parse workers while preserving
    /// FIFO output order via `task_tx` (`slowQueryRetriever.parseSlowLog`).
    // go: slowQueryRetriever.parseSlowLog L1 [M-GOCTX]
    async fn parse_slow_log(
        mut state: FileScanState,
        shared: Arc<SlowQueryShared>,
        task_tx: mpsc::Sender<SlowLogTask>,
        log_num: usize,
    ) {
        let concurrency = shared.concurrency.max(1);
        shared
            .stats
            .concurrent
            .store(concurrency as i64, Ordering::Relaxed);
        let sem = Arc::new(Semaphore::new(concurrency));
        let mut workers: JoinSet<()> = JoinSet::new();
        let mut offset = LogOffset::default();

        loop {
            while workers.try_join_next().is_some() {}

            let start_time = Instant::now();
            let desc = shared.desc;
            let cancel_for_io = shared.cancel.clone();
            let killer_for_io = Arc::clone(&shared.killer);
            let mut batch_offset = offset;
            let io_res = tokio::task::spawn_blocking(move || {
                let res = if !desc {
                    state.get_batch_log(&cancel_for_io, &killer_for_io, &mut batch_offset, log_num)
                } else {
                    state.get_batch_log_for_reversed_scan(
                        &cancel_for_io,
                        &killer_for_io,
                        &mut batch_offset,
                        log_num,
                    )
                };
                (state, batch_offset, res)
            })
            .await;

            let (next_state, next_offset, batch_res) = match io_res {
                Ok(v) => v,
                Err(e) => {
                    let (result_tx, result_rx) = oneshot::channel();
                    let err = errors::new(format!("slow_query batch reader panicked: {e}"));
                    send_parsed_slow_log_ch(
                        result_tx,
                        ParsedSlowLog {
                            rows: Vec::new(),
                            err: Some(err),
                        },
                    );
                    let _ = task_tx.send(SlowLogTask { result_rx }).await;
                    break;
                }
            };
            state = next_state;
            offset = next_offset;

            let logs = match batch_res {
                Ok(logs) => logs,
                Err(err) => {
                    let (result_tx, result_rx) = oneshot::channel();
                    let sent = tokio::select! {
                        _ = shared.cancel.cancelled() => false,
                        _ = shared.kill_cancel.cancelled() => false,
                        r = task_tx.send(SlowLogTask { result_rx }) => r.is_ok(),
                    };
                    if sent {
                        send_parsed_slow_log_ch(
                            result_tx,
                            ParsedSlowLog {
                                rows: Vec::new(),
                                err: Some(err),
                            },
                        );
                    }
                    // Go slow_query.go:455-465 continues parsing the partial batch without `break`;
                    // breaking here avoids redundant work while still surfacing the same error first.
                    break;
                }
            };

            if logs.is_empty() || logs[0].is_empty() {
                break;
            }
            shared
                .stats
                .read_file_ns
                .fetch_add(start_time.elapsed().as_nanos() as i64, Ordering::Relaxed);

            let mut aborted = false;
            for log in logs {
                let permit = tokio::select! {
                    _ = shared.cancel.cancelled() => {
                        aborted = true;
                        break;
                    }
                    _ = shared.kill_cancel.cancelled() => {
                        aborted = true;
                        break;
                    }
                    p = Arc::clone(&sem).acquire_owned() => match p {
                        Ok(p) => p,
                        Err(_) => {
                            aborted = true;
                            break;
                        }
                    }
                };
                let (result_tx, result_rx) = oneshot::channel();
                let sent = tokio::select! {
                    _ = shared.cancel.cancelled() => false,
                    _ = shared.kill_cancel.cancelled() => false,
                    r = task_tx.send(SlowLogTask { result_rx }) => r.is_ok(),
                };
                if !sent {
                    drop(permit);
                    aborted = true;
                    break;
                }
                let start = offset;
                let shared_worker = Arc::clone(&shared);
                workers.spawn_blocking(move || {
                    let _permit = permit;
                    let res = shared_worker.parse_log(log, start);
                    let parsed = match res {
                        Ok(rows) => ParsedSlowLog { rows, err: None },
                        Err(err) => ParsedSlowLog {
                            rows: Vec::new(),
                            err: Some(err),
                        },
                    };
                    send_parsed_slow_log_ch(result_tx, parsed);
                });
                offset.offset = state.file_line;
                offset.length = 0;
                if shared.cancel.is_cancelled() || shared.kill_cancel.is_killed() {
                    aborted = true;
                    break;
                }
            }
            if aborted {
                break;
            }
        }

        // Drop `task_tx` first so any consumer sees EOF, then await all worker tasks (Go `wg.Wait()`).
        drop(task_tx);
        while workers.join_next().await.is_some() {}
    }

    /// Consume the next non-empty parsed batch from `task_rx`, applying `INSTANCE` if present
    /// and updating memory tracking (`slowQueryRetriever.dataForSlowLog`).
    // go: slowQueryRetriever.dataForSlowLog L2 (computes last_fetch_size before applying INSTANCE so the memory tracker accounts for the real batch size instead of Go slow_query.go:275-278's slight drift; M-GOCTX)
    async fn data_for_slow_log(&mut self, ctx: &ExecCtx) -> Result<Vec<Vec<Datum>>, Error> {
        self.mem_consume(-self.last_fetch_size);
        self.last_fetch_size = 0;
        let Some(rx) = self.task_rx.as_mut() else {
            return Ok(Vec::new());
        };
        loop {
            let task = tokio::select! {
                biased;
                _ = ctx.cancel.cancelled() => {
                    ctx.killer.handle_signal()?;
                    return Err(errors::new("context canceled"));
                }
                t = rx.recv() => t,
            };
            let Some(task) = task else {
                return Ok(Vec::new());
            };
            let result = tokio::select! {
                biased;
                _ = ctx.cancel.cancelled() => {
                    ctx.killer.handle_signal()?;
                    return Err(errors::new("context canceled"));
                }
                r = task.result_rx => match r {
                    Ok(res) => res,
                    Err(_) => return Ok(Vec::new()),
                },
            };
            if let Some(err) = result.err {
                return Err(err);
            }
            let mut rows = result.rows;
            if rows.is_empty() {
                continue;
            }
            // Compute `last_fetch_size` before populating `INSTANCE` so the release on the next
            // fetch matches the exact bytes consumed by `parse_log` (avoids negative drift).
            self.last_fetch_size = calculate_datums_size(&rows);
            if let Some(inst_factory) = &self.instance_factory {
                for row in &mut rows {
                    inst_factory(row);
                }
            }
            return Ok(rows);
        }
    }

    /// Cancel background workers, wait for them to drain, and close all file handles
    /// (`slowQueryRetriever.close`).
    // go: slowQueryRetriever.close L1 [M-GOCTX]
    pub async fn close(&mut self) -> Result<(), Error> {
        self.cancel.cancel();
        self.task_rx.take();
        if let Some(handle) = self.producer_handle.take() {
            let _ = handle.await;
        }
        self.pending_files.clear();
        Ok(())
    }

    /// Return a snapshot of runtime statistics for `EXPLAIN ANALYZE`
    /// (`slowQueryRetriever.getRuntimeStats`).
    // go: slowQueryRetriever.getRuntimeStats L1
    pub fn get_runtime_stats(&self) -> Option<Box<dyn RuntimeStats>> {
        if !self.initialized {
            return None;
        }
        Some(self.stats.clone_stats())
    }

    /// Account delta bytes against the retriever's memory tracker (`slowQueryRetriever.memConsume`).
    // go: slowQueryRetriever.memConsume L1
    fn mem_consume(&self, bytes: i64) {
        if let Some(tracker) = &self.session.mem_tracker {
            let _ = tracker.consume(bytes);
        }
    }
}

#[cfg(test)]
#[path = "slow_query_tests.rs"]
mod tests;
